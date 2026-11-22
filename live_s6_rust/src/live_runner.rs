//! Single owner of OMS state. Feed, REST and telemetry workers never mutate positions.
use std::{
    collections::{HashMap, VecDeque},
    future::pending,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{anyhow, ensure, Context, Result};
use clap::{ArgAction, Args as ClapArgs};
use serde_json::json;
use tokio::{
    sync::{mpsc, watch},
    task::{JoinHandle, JoinSet},
    time,
};

use crate::{
    clob_auth::{Credentials, OrderType, Side, WireOrder},
    gamma::{self, Kind, Market},
    http_client,
    live_audit::{Audit, MarketRow, OrderRow, Risk},
    live_feeds::{self, token_id, Attachment, Book, Event, FeedTx, Lane, UserEvent},
    live_ledger::{totals, Inventory, PaperDepth, Totals, Tracked},
    notify::Notifier,
    oms::{self, Cancelled, Clob, Failure, OpenOrder, Reconciliation, State, Submitted, Timed},
    strategy_v41::{Action, Config, Order, Resting, Strategy, Tick, Token, Top, SEC, TICK_US},
    unix_us,
};

#[derive(ClapArgs)]
pub struct Args {
    /// Default is paper. Live writes require --paper=false and a dedicated account.
    #[arg(long, default_value_t=true, action=ArgAction::Set)]
    paper: bool,
    #[arg(long, default_value_t = 5.0)]
    base_qty: f64,
    #[arg(long, default_value_t = 8.0)]
    boost_qty: f64,
    #[arg(long, default_value_t = 15.0)]
    max_pos: f64,
    #[arg(long, default_value_t = 0.50)]
    dyn_l1_frac: f64,
    #[arg(long, default_value_t = 0.03)]
    max_spread_open: f64,
    /// Base take-profit offset in pUSD (0.001 to 0.10, inclusive).
    #[arg(long, default_value_t = 0.018)]
    tp_base: f64,
    /// Minimum age in ms before repricing a take-profit by one cent (0 disables).
    #[arg(long, default_value_t = 250, value_parser = clap::value_parser!(u64).range(0..=5000))]
    tp_reprice_ms: u64,
    #[arg(long, default_value_t = 25.0)]
    daily_loss_limit: f64,
    #[arg(long, default_value_t = 4.0)]
    mkt_fee_soft: f64,
    #[arg(long, default_value_t = 6.0)]
    mkt_fee_hard: f64,
    #[arg(long, default_value_t=true, action=ArgAction::Set)]
    enable_regime_gate: bool,
    #[arg(long, default_value_t = 0)]
    duration_sec: u64,
    /// PushPlus digest interval in seconds. Zero disables digests, not alerts.
    #[arg(long, default_value_t = 3600)]
    notify_interval_sec: u64,
    #[arg(long, default_value = "./live_out")]
    out_dir: PathBuf,
}

impl Args {
    fn config(&self) -> Result<Config> {
        ensure!(
            [
                self.base_qty,
                self.boost_qty,
                self.max_pos,
                self.dyn_l1_frac,
                self.max_spread_open,
                self.daily_loss_limit,
                self.mkt_fee_soft,
                self.mkt_fee_hard
            ]
            .iter()
            .all(|x| x.is_finite()),
            "all quantities and risk limits must be finite"
        );
        ensure!(
            self.base_qty >= 5.0
                && self.boost_qty >= self.base_qty
                && self.max_pos >= self.base_qty
                && self.boost_qty <= 1_000_000.0
                && self.max_pos <= 1_000_000.0,
            "require 5 <= base_qty <= boost_qty, and base_qty <= max_pos <= 1000000"
        );
        ensure!(
            (0.0..=1.0).contains(&self.dyn_l1_frac)
                && (0.0..=0.98).contains(&self.max_spread_open)
                && self.daily_loss_limit > 0.0
                && self.mkt_fee_soft > 0.0
                && self.mkt_fee_hard >= self.mkt_fee_soft,
            "invalid spread, depth, fee or daily loss limit"
        );
        ensure!(
            (0.001..=0.10).contains(&self.tp_base),
            "--tp-base must be between 0.001 and 0.10 inclusive"
        );
        Ok(Config {
            base_qty: self.base_qty,
            boost_qty: self.boost_qty,
            max_pos: self.max_pos,
            dyn_l1_frac: self.dyn_l1_frac,
            max_spread_open: self.max_spread_open,
            tp_base: self.tp_base,
            tp_reprice_ms: self.tp_reprice_ms,
            daily_loss_limit: self.daily_loss_limit,
            fee_soft: self.mkt_fee_soft,
            fee_hard: self.mkt_fee_hard,
            regime_gate: self.enable_regime_gate,
        })
    }
}

const R6_US: i64 = 10 * SEC;
const IOC_US: i64 = 2 * SEC;
const DAY: i64 = 86_400 * SEC;
const DATA_CAPACITY: usize = 16_384;

struct Active {
    market: Market,
    top: [Top; 2],
    poly_at: Option<i64>,
    inventory: Inventory, // includes matches already observed
    settled: Option<Inventory>,
    stats: Totals,
    start_shares: [f64; 2],
    initial: bool,
    ready: bool,
    orders: HashMap<String, Tracked>,
    orphans: VecDeque<String>,
    bulk_verify_at: Option<i64>,
    ioc: Option<(String, i64)>,
    poll_at: i64,
    reconcile_at: i64,
    reject_backoff_until: i64,
    epoch: u64,
    last_trade: Option<i64>,
    pending_buy_settle: bool,
    last_rest: i64,
    buy_fee_tol: [f64; 2],
    depth: PaperDepth,
}

impl Active {
    fn new(a: &Attachment, paper: bool, cash: f64) -> Self {
        let top = a.books.each_ref().map(Book::top);
        let mut depth = PaperDepth::default();
        depth.observe(top);
        Self {
            market: a.market.clone(),
            top,
            poly_at: None,
            inventory: Inventory {
                shares: [0.0; 2],
                pusd: cash,
            },
            settled: None,
            stats: Totals::default(),
            start_shares: [0.0; 2],
            initial: !paper,
            ready: paper,
            orders: HashMap::new(),
            orphans: VecDeque::new(),
            bulk_verify_at: None,
            ioc: None,
            poll_at: 0,
            reconcile_at: 0,
            reject_backoff_until: 0,
            epoch: 0,
            last_trade: None,
            pending_buy_settle: false,
            last_rest: 0,
            buy_fee_tol: [0.0; 2],
            depth,
        }
    }
    fn rows(&self) -> Vec<Resting> {
        let mut rows: Vec<_> = self
            .orders
            .iter()
            .filter(|(_, o)| o.order.kind == OrderType::Gtx && o.pending())
            .map(|(id, o)| Resting {
                id: id.clone(),
                order: o.order,
                sent_at: o.at,
                remaining: o.remaining(),
            })
            .collect();
        rows.sort_unstable_by_key(|o| (o.sent_at, o.order.token as usize));
        rows
    }
    fn release_ioc(&mut self, id: &str) {
        if self.ioc.as_ref().is_some_and(|(order, _)| order == id)
            && self.orders.get(id).is_some_and(|o| !o.pending())
        {
            self.ioc = None;
        }
    }
    fn totals(&self) -> Totals {
        totals(self.start_shares, &self.orders)
    }
}

enum WriteReply {
    Submit {
        id: String,
        result: oms::Result<Timed<Submitted>>,
    },
    Cancel {
        id: String,
        result: oms::Result<Timed<Cancelled>>,
    },
    Bulk {
        note: &'static str,
        result: oms::Result<Timed<Cancelled>>,
    },
}
enum ReadReply {
    Recon {
        slot: i64,
        epoch: u64,
        result: oms::Result<Reconciliation>,
    },
    Poll {
        slot: i64,
        id: String,
        result: oms::Result<Option<OpenOrder>>,
    },
}

async fn wait_job<T>(job: &mut Option<JoinHandle<T>>) -> Result<T> {
    match job {
        Some(h) => h.await.context("live worker failed"),
        None => pending().await,
    }
}

enum Wake {
    Data(Event),
    Write(Result<WriteReply>),
    Read(Result<ReadReply>),
    Timer,
}

struct Reports<'a> {
    notifier: &'a Notifier,
    started: time::Instant,
    duration_sec: u64,
    interval_sec: u64,
    last_digest: u64,
    announced_ready: bool,
    fee_slot: Option<i64>,
    stale_since: Option<i64>,
    stale_alerted: bool,
    closed_activity: Totals,
    start_equity: Option<f64>,
    last_digest_equity: Option<f64>,
    last_digest_realized: f64,
    last_digest_trades: usize,
    last_digest_volume: f64,
    last_digest_fees: f64,
}

fn mtm_equity(a: &Active) -> f64 {
    let px = |i: usize| {
        a.top[i]
            .mid()
            .or_else(|| a.top[i].bid.map(|(p, _)| p as f64 / 100.0))
            .unwrap_or(0.5)
    };
    a.inventory.pusd + a.inventory.shares[0] * px(0) + a.inventory.shares[1] * px(1)
}

fn add_activity(total: &mut Totals, market: Totals) {
    total.trades += market.trades;
    total.fak_sent += market.fak_sent;
    total.fak_filled += market.fak_filled;
    total.gtx_sent += market.gtx_sent;
    total.gtx_filled += market.gtx_filled;
    total.volume += market.volume;
    total.fees += market.fees;
    total.realized += market.realized;
}

fn mode_label(paper: bool) -> &'static str {
    if paper {
        "模拟盘"
    } else {
        "微仓实盘"
    }
}

fn inventory_lines(inventory: Option<Inventory>) -> String {
    inventory.map_or_else(
        || "- **pUSD 余额 / Up / Down**：暂无已核对快照".into(),
        |i| {
            format!(
                "- **pUSD 余额**：`{:.4}`\n- **Up / Down**：`{:.4}` / `{:.4}` 份",
                i.pusd, i.shares[0], i.shares[1],
            )
        },
    )
}

const STARTUP_FAILURE: &str = "🚨【V4.1启动失败-需人工处理】";

fn startup_failure(stage: &str, detail: &str) -> (String, String) {
    (
        STARTUP_FAILURE.into(),
        format!(
            "**启动未通过，未进入交易循环。**\n\n- **检查项**：`{stage}`\n- **处理**：{detail}"
        ),
    )
}

struct StopReport<'a> {
    paper: bool,
    why: &'static str,
    fatal: Option<&'static str>,
    cancel_status: &'static str,
    verified: bool,
    lock_released: bool,
    clean: bool,
    audit_ok: bool,
    inventory: Option<Inventory>,
    unresolved_ioc: Option<&'a str>,
    realized: f64,
    out_dir: &'a Path,
}

impl StopReport<'_> {
    fn message(self) -> (String, String) {
        let title = match (self.why, self.clean) {
            ("duration", true) => "🏁【V4.1微仓测试完成】",
            ("ctrl_c" | "sigterm", true) => "🛑【V4.1安全停机】",
            _ => "🚨【紧急停机-需人工处理】",
        };
        let mode = mode_label(self.paper);
        let Self {
            why,
            cancel_status,
            verified,
            lock_released,
            realized,
            ..
        } = self;
        let inventory = inventory_lines(self.inventory);
        let ioc = self.unresolved_ioc.unwrap_or("无");
        let summary_path = self.out_dir.join("live_summary.json");
        let mut content = format!(
            "**{mode} · 停机回执**\n\n\
             - **停止原因**：`{why}`\n\
             - **撤单（cancel_all）**：`{cancel_status}`\n\
             - **挂单已核验（shutdown_orders_verified）**：`{verified}`\n\
             - **会话锁已释放（lock_released）**：`{lock_released}`\n\
             {inventory}\n\
             - **未决 IOC（unresolved_ioc_order_id）**：`{ioc}`\n\
             - **今日已实现盈亏（UTC）**：{realized:+.4} USD\n\n\
             请检查 `{}`（部署目录：`/opt/poly_s6/data/.../live_summary.json`）。",
            summary_path.display(),
        );
        if let Some(fatal) = self.fatal.filter(|&reason| reason != why) {
            content.push_str(&format!("\n\n**另有致命状态**：`{fatal}`。"));
        }
        if !self.audit_ok {
            content.push_str("\n\n**审计写入未确认**：停机回执可能未落盘，请查看服务日志。");
        }
        if !lock_released {
            content.push_str(
                "\n\n**重启前**：检查同目录的 `.session.lock`，并人工核对挂单、成交和余额。",
            );
        }
        (title.into(), content)
    }
}

struct Engine<'a> {
    paper: bool,
    strategy: Strategy,
    cfg: Config,
    risk: Risk,
    active: Option<Active>,
    pending_attach: Option<Arc<Attachment>>,
    user_slot: Option<i64>,
    audit: &'a Audit,
    clob: Clob,
    creds: Option<Arc<Credentials>>,
    write: Option<JoinHandle<WriteReply>>,
    read: Option<JoinHandle<ReadReply>>,
    force_cancel: Option<&'static str>,
    user_buffer: VecDeque<UserEvent>,
    seq: u64,
    paper_cash: f64,
    completed: usize,
    restricted: bool,
    fatal: Option<&'static str>,
    cancel_already_restricted: bool,
    last_offline: [i64; 3],
    events: [u64; 3],
    reports: Option<Reports<'a>>,
}

impl Engine<'_> {
    fn notify_ready(&mut self) {
        let Some(reports) = self.reports.as_mut().filter(|r| !r.announced_ready) else {
            return;
        };
        let Some(a) = self
            .active
            .as_ref()
            .filter(|a| self.paper || a.settled.is_some())
        else {
            return;
        };
        if self.fatal.is_some() {
            return;
        }
        reports.announced_ready = true;
        let eq = mtm_equity(a);
        reports.start_equity = Some(eq);
        reports.last_digest_equity = Some(eq);
        let (title, checkpoint) = if self.paper {
            ("🧪【V4.1模拟盘已启动】", "已接入首场行情。")
        } else {
            ("🟢【V4.1微仓实盘已启动】", "已完成首轮 R6 对账。")
        };
        let Config {
            base_qty,
            boost_qty,
            max_pos,
            dyn_l1_frac,
            max_spread_open,
            daily_loss_limit,
            ..
        } = self.cfg;
        let duration = if reports.duration_sec == 0 {
            "不限时".into()
        } else {
            format!("{} 秒", reports.duration_sec)
        };
        reports.notifier.try_alert(
            None,
            0,
            title.into(),
            format!(
                "**{checkpoint}**\n\n\
             - **当前市场（slug）**：`{}`\n\
             - **起始 pUSD**：`{:.4}`\n\
             - **下单份额（base_qty / boost_qty）**：`{base_qty}` / `{boost_qty}`\n\
             - **最大净仓（max_pos）**：`{max_pos}` 份\n\
             - **L1 深度占比（dyn_l1_frac）**：`{dyn_l1_frac}`\n\
             - **开仓最大价差（max_spread_open）**：`{max_spread_open}`\n\
             - **日亏损上限（daily_loss_limit）**：`{daily_loss_limit}` USD\n\
             - **计划时长（duration_sec）**：{duration}",
                a.market.slug, a.inventory.pusd,
            ),
        );
    }

    fn notify_digest(&mut self) {
        let Some(reports) = self.reports.as_mut().filter(|r| r.interval_sec != 0) else {
            return;
        };
        let elapsed = reports.started.elapsed().as_secs();
        let period = elapsed / reports.interval_sec;
        if period == reports.last_digest {
            return;
        }
        reports.last_digest = period;
        let active = self.active.as_ref();
        let current = active.map_or_else(Totals::default, |a| {
            // The fill cache is refreshed on execution, so count unfilled submissions too.
            let mut t = a.stats;
            t.fak_sent = a
                .orders
                .values()
                .filter(|o| o.order.kind == OrderType::Fak)
                .count();
            t.gtx_sent = a.orders.len() - t.fak_sent;
            t
        });
        let mut session = reports.closed_activity;
        add_activity(&mut session, current);
        let realized = self.risk.realized + current.realized;
        let risk_pnl = self.risk.available_pnl() + current.realized - current.open_cost;
        let known_active = active.filter(|a| self.paper || !a.initial);
        let eq = known_active.map(mtm_equity);
        if reports.start_equity.is_none() {
            reports.start_equity = eq;
            reports.last_digest_equity = eq;
        }
        let hour_realized = session.realized - reports.last_digest_realized;
        let hour_pnl = match (eq, reports.last_digest_equity) {
            (Some(cur), Some(prev)) => cur - prev,
            _ => hour_realized,
        };
        let cum_pnl = match (eq, reports.start_equity) {
            (Some(cur), Some(start)) => cur - start,
            _ => session.realized,
        };
        let hour_trades = session.trades.saturating_sub(reports.last_digest_trades);
        let hour_volume = (session.volume - reports.last_digest_volume).max(0.0);
        let hour_fees = (session.fees - reports.last_digest_fees).max(0.0);
        let bps = if session.volume > 1e-6 {
            cum_pnl / session.volume * 10_000.0
        } else {
            0.0
        };
        if let Some(cur) = eq {
            reports.last_digest_equity = Some(cur);
        }
        reports.last_digest_realized = session.realized;
        reports.last_digest_trades = session.trades;
        reports.last_digest_volume = session.volume;
        reports.last_digest_fees = session.fees;
        let equity_line = match (reports.start_equity, eq) {
            (Some(start), Some(cur)) => {
                format!("- **总权益（MTM）**：`{start:.4}` → `{cur:.4}` USD（累计 **{cum_pnl:+.4} USD** / `{bps:+.1} bps`）")
            }
            _ => format!("- **本次会话已实现盈亏**：**{:+.4} USD**", session.realized),
        };
        let inventory = inventory_lines(known_active.map(|a| a.inventory));
        let mode = mode_label(self.paper);
        let slug = active.map_or("暂无", |a| a.market.slug.as_str());
        let [deribit, poly, user] = self.events;
        let title = format!("📊【V4.1小时盈亏】本小时 {hour_pnl:+.3} | 累计 {cum_pnl:+.3} USD");
        reports.notifier.try_alert(
            None,
            0,
            title,
            format!(
                "**{mode} · 已运行 {:02}:{:02}:{:02}**\n\n\
             **盈亏概览**\n\n\
             - **本小时净盈亏（MTM / 已实现）**：**{hour_pnl:+.4}** / `{hour_realized:+.4}` USD\n\
             {equity_line}\n\
             - **今日已实现盈亏（UTC）**：{realized:+.4} USD\n\
             - **风控盈亏**：{risk_pnl:+.4} USD\n\
             {inventory}\n\
             - **仓位档位（regime_scale）**：`{:.1}`\n\n\
             **交易统计（本小时 / 累计含当前场）**\n\n\
             - **当前市场（slug）**：`{slug}`（已完成 15 分钟市场：**{} 场**）\n\
             - **成交笔数**：{hour_trades} / **{}**（总成交笔数：{}）\n\
             - **FAK（发送 / 成交）**：{} / {}\n\
             - **GTX（发送 / 成交）**：{} / {}\n\
             - **成交额（USD）**：{hour_volume:.4} / {:.4}\n\
             - **估算手续费（USD）**：{hour_fees:.4} / {:.4}\n\n\
             **行情与回报计数**\n\n\
             - `deribit_quotes`：{deribit} | `poly_book_updates`：{poly} | `user_updates`：{user}",
                elapsed / 3600,
                elapsed / 60 % 60,
                elapsed % 60,
                self.strategy.regime_scale,
                self.completed,
                session.trades,
                session.trades,
                session.fak_sent,
                session.fak_filled,
                session.gtx_sent,
                session.gtx_filled,
                session.volume,
                session.fees,
            ),
        );
    }

    fn notify_feed_and_http(&mut self, now: i64, action: Option<&Action>) {
        let Some(reports) = self.reports.as_mut() else {
            return;
        };
        let slug = self
            .active
            .as_ref()
            .map_or("暂无", |a| a.market.slug.as_str());
        if matches!(action, Some(Action::CancelAll("R5_http_pause"))) {
            reports.notifier.try_alert(Some("R5"), 600, "⚠️【R5接口延迟/异常暂停】".into(),
                format!("- **触发**：`R5_http_pause`\n- **当前市场**：`{slug}`\n- **动作**：暂停下单 30 秒，触发撤单。"));
        }
        let stale = self
            .active
            .as_ref()
            .and_then(|a| self.strategy.stale_feed_reason(now, a.poly_at));
        match stale {
            Some(reason) => {
                let since = *reports.stale_since.get_or_insert(now);
                // Only alert after startup warm-up AND a genuinely sustained >= 15s outage
                // (never on a 30-100ms 15m slot rollover attach).
                if !reports.stale_alerted
                    && reports.started.elapsed() >= Duration::from_secs(10)
                    && now - since >= 15 * SEC
                {
                    reports.stale_alerted = true;
                    let secs = (now - since) / SEC;
                    reports.notifier.try_alert(
                        Some("R4"),
                        600,
                        "⚠️【行情持续断流】".into(),
                        format!(
                            "- **触发**：`{reason}`（已持续 `{secs}` 秒）\n\
                             - **当前市场**：`{slug}`\n\
                             - **动作**：行情恢复并通过健康检查前，不开新仓。"
                        ),
                    );
                }
            }
            None => {
                reports.stale_since = None;
                reports.stale_alerted = false;
            }
        }
    }

    fn log(
        &self,
        ts: i64,
        id: &str,
        order: Option<Order>,
        fill: Option<f64>,
        status: &str,
        rtt: Option<f64>,
        note: &str,
    ) -> Result<()> {
        let a = self.active.as_ref();
        let i = a.map(|a| a.inventory).unwrap_or_default();
        let (bid, ask) = a.map(|a| a.top[0]).unwrap_or_default().l1();
        let s = self.strategy.signal;
        self.audit.order(OrderRow {
            ts_us: ts,
            mode: if self.paper { "paper" } else { "live" },
            slug: a.map_or("", |a| a.market.slug.as_str()),
            order_id: id,
            role: order.map_or("", |o| o.role.name()),
            token: order.map_or("", |o| o.token.name()),
            side: order.map_or("", |o| o.side.name()),
            order_type: order.map_or("", |o| o.kind.wire()),
            price: order.map(Order::price),
            req_qty: order.map(Order::qty),
            filled_qty: fill,
            status,
            http_rtt_ms: rtt,
            sig_500: s.map(|x| x.s500),
            fair_up: s.map(|x| x.fair),
            up_bid: bid.map(|(p, _)| p),
            up_ask: ask.map(|(p, _)| p),
            up_bid_qty: bid.map(|(_, q)| q),
            up_ask_qty: ask.map(|(_, q)| q),
            net_pos_after: i.shares[0] - i.shares[1],
            pusd_balance: i.pusd,
            note,
        })
    }

    fn close_market(&mut self, now: i64) -> Result<()> {
        let Some(a) = self.active.take() else {
            return Ok(());
        };
        let t = a.totals();
        let last = now >= a.market.end_ts_s * SEC;
        self.audit.market(MarketRow {
            slot_s: a.market.slot_s,
            slug: &a.market.slug,
            trades: t.trades,
            fak_sent: t.fak_sent,
            fak_filled: t.fak_filled,
            gtx_sent: t.gtx_sent,
            gtx_filled: t.gtx_filled,
            traded_usd: t.volume,
            est_fee_usd: t.fees,
            realized_pnl_usd: t.realized,
            end_up_shares: a.inventory.shares[0],
            end_down_shares: a.inventory.shares[1],
            regime_scale: self.strategy.regime_scale,
        })?;
        if let Some(reports) = &mut self.reports {
            add_activity(&mut reports.closed_activity, t);
        }
        self.risk
            .change_day((now.min(a.market.end_ts_s * SEC - 1)).div_euclid(DAY));
        self.risk.realized += t.realized;
        let risk_cost = t.open_cost.max(0.0);
        if last {
            self.risk.expiry_cost += risk_cost;
            self.risk.carry = None;
            let previous_scale = self.strategy.regime_scale;
            self.strategy.close_market(t.realized, t.volume);
            let scale = self.strategy.regime_scale;
            if let Some(reports) = self.reports.as_ref().filter(|_| scale != previous_scale) {
                reports.notifier.try_alert(None, 0, "⚠️【Regime仓位档位切换】".into(),
                    format!("- **已结束市场**：`{}`\n- **regime_scale**：`{previous_scale:.1}` → `{scale:.1}`", a.market.slug));
            }
            if self.risk.completed.len() == 32 {
                self.risk.completed.remove(0);
            }
            self.risk.completed.push((t.realized, t.volume));
            self.completed += 1;
        } else if !a.initial {
            self.risk.carry = Some((a.market.slot_s, risk_cost));
        }
        self.paper_cash = a.inventory.pusd;
        Ok(())
    }

    fn apply_attach(&mut self, now: i64) -> Result<()> {
        if self.write.is_some() || self.force_cancel.is_some() {
            return Ok(());
        }
        if let Some(a) = self.active.as_ref() {
            let end = a.market.end_ts_s * SEC;
            if now < end {
                return Ok(());
            }
            if !self.paper && a.orders.values().any(Tracked::pending) {
                if now - end > 5 * SEC {
                    self.fatal = Some("unresolved_orders_at_rollover");
                }
                return Ok(());
            }
            self.close_market(now)?;
        }
        if let Some(a) = self
            .pending_attach
            .take()
            .filter(|a| (a.market.slot_s * SEC..a.market.end_ts_s * SEC).contains(&now))
        {
            if let Some((slot, cost)) = self.risk.carry {
                if slot != a.market.slot_s || self.paper {
                    self.risk.expiry_cost += cost;
                    self.risk.carry = None;
                }
            }
            self.active = Some(Active::new(&a, self.paper, self.paper_cash));
            self.log(
                now,
                "",
                None,
                None,
                "attach",
                None,
                "REST seed for both token books",
            )?;
            if self.paper {
                self.notify_ready();
            }
        }
        Ok(())
    }

    fn book_event(&mut self, event: Event, at: i64) -> Result<()> {
        match event {
            Event::Restricted => self.restricted = true,
            Event::Deribit { at, mid, imbalance } => {
                if at >= self.last_offline[Lane::Deribit as usize] {
                    self.events[0] += 1;
                    self.strategy.deribit(at, mid, imbalance);
                }
            }
            Event::DeribitAlive { at } => {
                if at >= self.last_offline[Lane::Deribit as usize] {
                    self.strategy.deribit_heartbeat(at);
                }
            }
            Event::Poly {
                at,
                slot,
                top,
                ready,
            } => {
                if let Some(a) = self.active.as_mut().filter(|a| a.market.slot_s == slot) {
                    if at >= self.last_offline[Lane::Market as usize] {
                        self.events[1] += 1;
                        // Never clear signal history or impose a 5s blackout on a 1ms
                        // multi-frame WS delta; let the 2s R4 staleness guard trip only if
                        // the book stays genuinely unready.
                        if ready {
                            a.top = top;
                            a.poly_at = Some(at);
                            a.depth.observe(top);
                        }
                    }
                }
            }
            Event::PolyAlive { at, slot } => {
                if let Some(a) = self.active.as_mut().filter(|a| {
                    a.market.slot_s == slot
                        && at >= self.last_offline[Lane::Market as usize]
                        && a.poly_at.is_some()
                }) {
                    a.poly_at = Some(at);
                }
            }
            Event::UserOnline(slot, stamp) => {
                if stamp >= self.last_offline[Lane::User as usize] {
                    self.user_slot = Some(slot);
                    if let Some(a) = self.active.as_mut().filter(|a| a.market.slot_s == slot) {
                        a.reconcile_at = 0;
                    }
                }
            }
            Event::Offline(lane, stamp) => {
                self.last_offline[lane as usize] = stamp;
                match lane {
                    Lane::Deribit => self.strategy.deribit_offline(stamp),
                    Lane::Market => {
                        self.strategy.invalidate_feeds();
                        if let Some(a) = self.active.as_mut() {
                            a.poly_at = None;
                        }
                    }
                    Lane::User => {
                        let online = self.user_slot.take().is_some();
                        if let Some(a) = self.active.as_mut() {
                            if online || a.orders.values().any(Tracked::pending) {
                                self.force_cancel = Some("user_ws_offline");
                            }
                            a.ready = false;
                            a.reconcile_at = 0;
                            a.epoch += 1;
                        }
                    }
                }
            }
            Event::User(e) => {
                self.events[2] += 1;
                self.user_event(e, at)?;
            }
        }
        Ok(())
    }

    fn user_event(&mut self, e: UserEvent, now: i64) -> Result<()> {
        let id = match &e {
            UserEvent::Order { id, .. } | UserEvent::Trade { id, .. } => id.clone(),
        };
        let Some(a) = self.active.as_mut() else {
            return Ok(());
        };
        let Some(o) = a.orders.get_mut(&id) else {
            if self.write.is_some() && self.user_buffer.len() < 1024 {
                self.user_buffer.push_back(e);
            }
            return Ok(());
        };
        let label = match e {
            UserEvent::Order { matched, state, .. } => {
                if let Some(s) = state {
                    o.update(s, matched);
                } else {
                    o.match_total(matched);
                }
                "user_order"
            }
            UserEvent::Trade {
                trade_id,
                shares,
                price,
                failed,
                ..
            } => {
                if failed {
                    self.fatal = Some("trade_settlement_failed");
                    return self.log(
                        now,
                        &id,
                        None,
                        None,
                        "trade_failed",
                        None,
                        "manual reconciliation required",
                    );
                }
                o.trade(trade_id, shares, price);
                "user_trade"
            }
        };
        self.account(&id, now, label)?;
        if let Some(a) = self.active.as_mut() {
            a.release_ioc(&id);
        }
        Ok(())
    }

    fn account(&mut self, id: &str, now: i64, note: &str) -> Result<()> {
        let Some(a) = self.active.as_mut() else {
            return Ok(());
        };
        let Some(o) = a.orders.get_mut(id) else {
            return Ok(());
        };
        let previous = o.accounted;
        let shares = o.refresh();
        let net_shares = o.accounted.net_shares - previous.net_shares;
        let quote = o.accounted.quote - previous.quote;
        let fee = o.accounted.fee - previous.fee;
        let order = o.order;
        if shares.abs() < 1e-9 && net_shares.abs() < 1e-9 && quote.abs() < 1e-9 && fee.abs() < 1e-9
        {
            return Ok(());
        }
        a.inventory.apply(order, net_shares, quote, fee);
        a.stats = a.totals();
        if let Some(reports) = self
            .reports
            .as_mut()
            .filter(|r| r.fee_slot != Some(a.market.slot_s) && a.stats.fees >= self.cfg.fee_hard)
        {
            reports.fee_slot = Some(a.market.slot_s);
            reports.notifier.try_alert(Some("R1"), 600, "⚠️【R1单场费率硬熔断】".into(),
                format!("- **当前市场**：`{}`\n- **单场估算手续费**：{:.4} USD（硬阈值 {:.4} USD）\n- **动作**：触发单场开仓限制。",
                    a.market.slug, a.stats.fees, self.cfg.fee_hard));
        }
        a.epoch += 1;
        if !self.paper && shares > 0.0 {
            a.last_trade = Some(now);
            a.reconcile_at = now + 200_000;
            if order.side == Side::Buy {
                a.pending_buy_settle = true;
                if order.kind == OrderType::Fak {
                    a.buy_fee_tol[order.token as usize] += shares * 0.06 + 0.01;
                }
            }
            if a.pending_buy_settle || a.orders.values().any(|o| o.verify) {
                a.ready = false;
            }
        }
        if a.inventory.shares.iter().any(|v| *v < -1e-6) {
            self.fatal = Some("inventory_became_negative");
        }
        self.log(
            now,
            id,
            Some(order),
            Some(shares),
            "fill_evidence",
            None,
            note,
        )
    }

    fn reconcile_job(&mut self, now: i64) {
        let Some(a) = self.active.as_mut() else {
            return;
        };
        if self.paper || self.read.is_some() || self.write.is_some() || self.force_cancel.is_some()
        {
            return;
        }
        let slot = a.market.slot_s;
        if let Some((id, deadline)) = &a.ioc {
            if now >= *deadline {
                return;
            }
            if now >= a.poll_at {
                a.poll_at = now + 100_000;
                let (clob, id) = (self.clob.clone(), id.clone());
                let timeout = Duration::from_micros((*deadline - now) as u64);
                self.read = Some(tokio::spawn(async move {
                    let result = time::timeout(timeout, clob.lookup(&id))
                        .await
                        .unwrap_or(Err(Failure::Unconfirmed));
                    ReadReply::Poll { slot, id, result }
                }));
            }
            return;
        }
        if now >= a.reconcile_at {
            a.reconcile_at = now + R6_US;
            let (clob, market, epoch) = (self.clob.clone(), a.market.clone(), a.epoch);
            let outstanding: Vec<_> = a
                .orders
                .iter()
                .filter(|(_, x)| x.pending())
                .map(|(id, _)| id.clone())
                .collect();
            self.read = Some(tokio::spawn(async move {
                let result = time::timeout(
                    Duration::from_secs(5),
                    clob.reconcile(&market, &outstanding),
                )
                .await
                .unwrap_or(Err(Failure::Unconfirmed));
                ReadReply::Recon {
                    slot,
                    epoch,
                    result,
                }
            }));
        }
    }

    fn rest_order(&mut self, o: OpenOrder, now: i64) -> Result<()> {
        let Some(a) = self.active.as_mut() else {
            return Ok(());
        };
        if let Some(local) = a.orders.get_mut(&o.id) {
            let order = local.order;
            if o.market != a.market.condition_id
                || o.token_id != token_id(&a.market, order.token)
                || o.side != order.side
                || (order.kind == OrderType::Gtx
                    && ((o.price - order.price()).abs() > 1e-9
                        || (o.original_size - order.qty()).abs() > 1e-6))
            {
                self.fatal = Some("local_exchange_order_mismatch");
                return Ok(());
            }
            local.update(o.state, o.matched);
            self.account(&o.id, now, "rest_order")?;
            if let Some(a) = self.active.as_mut() {
                a.release_ioc(&o.id);
            }
        }
        Ok(())
    }

    fn read_reply(&mut self, reply: ReadReply, now: i64) -> Result<()> {
        match reply {
            ReadReply::Poll { slot, id, result } => {
                if matches!(result, Err(Failure::Restricted)) {
                    self.restricted = true;
                }
                if self.active.as_ref().is_some_and(|a| {
                    a.market.slot_s == slot && a.ioc.as_ref().is_some_and(|(x, _)| *x == id)
                }) {
                    if let Ok(Some(o)) = result {
                        self.rest_order(o, now)?;
                    }
                }
            }
            ReadReply::Recon {
                slot,
                epoch,
                result,
            } => {
                if matches!(result, Err(Failure::Restricted)) {
                    self.restricted = true;
                }
                let Some(a) = self.active.as_mut().filter(|a| a.market.slot_s == slot) else {
                    return Ok(());
                };
                if a.epoch != epoch || self.write.is_some() {
                    a.reconcile_at = now + 100_000;
                    return Ok(());
                }
                let r = match result {
                    Ok(r) => r,
                    Err(e) => {
                        a.ready = false;
                        a.reconcile_at = now + SEC;
                        return self.log(
                            now,
                            "",
                            None,
                            None,
                            "reconcile_failed",
                            None,
                            &e.to_string(),
                        );
                    }
                };
                if let Some(since) = a.bulk_verify_at {
                    if r.open
                        .iter()
                        .any(|o| !o.state.terminal() && a.orders.contains_key(&o.id))
                    {
                        if now - since < 3 * SEC {
                            // Polymarket /data/orders read replica can lag cancel-all by ~100-500ms.
                            a.ready = false;
                            a.reconcile_at = now + 350_000;
                            return Ok(());
                        }
                        self.fatal = Some("bulk_cancel_order_still_open");
                        a.ready = false;
                        return self.log(
                            now,
                            "",
                            None,
                            None,
                            "bulk_reconcile_open",
                            None,
                            "orders still open after cancel-all",
                        );
                    }
                }
                a.bulk_verify_at = None;
                let orphan: Vec<_> = r
                    .open
                    .iter()
                    .filter(|o| !a.orders.contains_key(&o.id) && !o.state.terminal())
                    .map(|o| o.id.clone())
                    .collect();
                let mut seen = std::collections::HashSet::new();
                for row in r.open.into_iter().chain(r.looked_up) {
                    seen.insert(row.id.clone());
                    self.rest_order(row, now)?;
                }
                if let Some(a) = self.active.as_mut() {
                    // If CLOB already pruned a confirmed-canceled order from /data/order/{id}
                    // after read-replica catchup (>= 500ms) and it is absent from /data/orders, clear verify.
                    for (id, o) in &mut a.orders {
                        if o.verify
                            && o.state == Some(State::Canceled)
                            && now - o.verify_at >= 500_000
                            && !seen.contains(id)
                        {
                            o.verify = false;
                        }
                    }
                }
                self.reconcile_balances(now, r.pusd, r.balances, orphan)?;
                self.notify_ready();
            }
        }
        Ok(())
    }

    fn reconcile_balances(
        &mut self,
        now: i64,
        pusd: f64,
        balances: [f64; 2],
        orphan: Vec<String>,
    ) -> Result<()> {
        let a = self
            .active
            .as_mut()
            .context("missing active market for reconciliation")?;
        if !orphan.is_empty() {
            let count = orphan.len();
            eprintln!(
                "R6: discovered {} unknown order(s); canceling before further submissions",
                count
            );
            a.orphans.extend(orphan);
            if let Some(reports) = &self.reports {
                reports.notifier.try_alert(
                    Some("R6"),
                    300,
                    "⚠️【R6发现孤儿挂单】".into(),
                    format!(
                        "- **当前市场**：`{}`\n- **未知挂单**：{count} 笔，已加入撤单队列。",
                        a.market.slug
                    ),
                );
            }
        }
        let actual = Inventory {
            shares: balances,
            pusd,
        };
        a.last_rest = now;
        a.settled = Some(actual);
        if a.initial {
            a.start_shares = actual.shares;
            a.inventory = actual;
            a.buy_fee_tol = [0.0; 2];
            a.stats = a.totals();
            a.initial = false;
            if self
                .risk
                .carry
                .is_some_and(|(slot, _)| slot == a.market.slot_s)
            {
                self.risk.carry = None;
            }
        } else if !a.inventory.balances_match_tol(actual, a.buy_fee_tol) {
            let recent_trade = |window| a.last_trade.is_some_and(|t| now - t <= window);
            a.reconcile_at = now
                + if recent_trade(5 * SEC) {
                    150_000
                } else {
                    500_000
                };
            // A recently matched sell can leave excess settled shares. Keep the
            // lower local position and cap spendable cash at both ledgers in tick().
            let sell_settling = !a.pending_buy_settle
                && actual.shares[0] + 1e-6 >= a.inventory.shares[0]
                && actual.shares[1] + 1e-6 >= a.inventory.shares[1]
                && recent_trade(10 * SEC)
                && a.orphans.is_empty()
                && !a.orders.values().any(|o| o.verify);
            a.ready = sell_settling && self.user_slot == Some(a.market.slot_s);
            if !sell_settling
                && a.orphans.is_empty()
                && a.last_trade.is_none_or(|t| now - t > 35 * SEC)
            {
                self.fatal = Some("R6_inventory_mismatch");
            }
            return self.log(
                now,
                "",
                None,
                None,
                "reconcile_inventory_pending",
                None,
                if sell_settling {
                    "recent sell settling; keeping local position"
                } else {
                    "no submits while settled balance disagrees"
                },
            );
        } else {
            a.inventory = actual;
            a.buy_fee_tol = [0.0; 2];
        }
        a.pending_buy_settle = false;
        a.ready = self.user_slot == Some(a.market.slot_s)
            && !a.orders.values().any(|x| x.verify)
            && a.orphans.is_empty();
        if !a.ready {
            a.reconcile_at = now + SEC;
        }
        self.log(
            now,
            "",
            None,
            None,
            "reconciled",
            None,
            "exchange balances and open orders",
        )
    }

    fn write_reply(&mut self, reply: WriteReply, now: i64) -> Result<()> {
        match reply {
            WriteReply::Submit { id, result } => {
                let a = self.active.as_mut().context("submit without market")?;
                let order = a
                    .orders
                    .get(&id)
                    .context("submit without reservation")?
                    .order;
                let r = match result {
                    Ok(r) => r,
                    Err(e) => {
                        if e == Failure::Restricted {
                            self.restricted = true;
                        }
                        if e == Failure::OrderReject("insufficient_balance") {
                            // The matching engine's balance cache can lag settlement reads.
                            a.reject_backoff_until = now + 300_000;
                        }
                        let o = a.orders.get_mut(&id).expect("reserved");
                        let rejected = matches!(
                            e,
                            Failure::Rejected
                                | Failure::OrderReject(_)
                                | Failure::Http(400 | 401 | 422)
                                | Failure::Local
                        );
                        if rejected && o.state.is_none() && o.accounted.shares == 0.0 {
                            o.update(State::Unmatched, 0.0);
                            a.release_ioc(&id);
                        } else {
                            a.ready = false;
                            if a.ioc.is_none() {
                                a.ioc = Some((id.clone(), now + IOC_US));
                            }
                        }
                        self.user_buffer.clear();
                        return self.log(
                            now,
                            &id,
                            Some(order),
                            None,
                            if rejected {
                                "rejected"
                            } else {
                                "submit_unknown"
                            },
                            None,
                            &e.to_string(),
                        );
                    }
                };
                let ack = r.value;
                let canonical = ack.id;
                if canonical != id {
                    let row = a.orders.remove(&id).expect("reserved");
                    if a.orders.insert(canonical.clone(), row).is_some() {
                        self.fatal = Some("order_id_collision");
                    }
                    if let Some((pending, _)) = a.ioc.as_mut() {
                        if *pending == id {
                            *pending = canonical.clone();
                        }
                    }
                }
                let row = a.orders.get_mut(&canonical).expect("reserved");
                row.post(ack.state, ack.shares, ack.quote);
                if row.pending() && (ack.state == State::Delayed || order.kind == OrderType::Fak) {
                    row.verify = true;
                    row.verify_at = now;
                    if let Some((_, deadline)) = a.ioc.as_mut() {
                        *deadline = now + IOC_US;
                    } else {
                        a.ioc = Some((canonical.clone(), now + IOC_US));
                    }
                    a.poll_at = now;
                }
                self.account(&canonical, now, "post_ack")?;
                if let Some(a) = self.active.as_mut() {
                    a.release_ioc(&canonical);
                }
                self.log(
                    now,
                    &canonical,
                    Some(order),
                    Some(ack.shares),
                    ack.state.name(),
                    Some(r.rtt_ms),
                    "POST /order",
                )?;
                for e in std::mem::take(&mut self.user_buffer) {
                    self.user_event(e, now)?;
                }
            }
            WriteReply::Cancel { id, result } => {
                if matches!(result, Err(Failure::Restricted)) {
                    self.restricted = true;
                }
                let a = self.active.as_mut().context("cancel without market")?;
                let (confirmed, rtt) = match &result {
                    Ok(r) => (
                        r.value.canceled.iter().any(|x| x.eq_ignore_ascii_case(&id)),
                        Some(r.rtt_ms),
                    ),
                    Err(_) => (false, None),
                };
                let mut order = None;
                let mut fast_cancel = false;
                if let Some(o) = a.orders.get_mut(&id) {
                    order = Some(o.order);
                    fast_cancel = confirmed
                        && self.user_slot == Some(a.market.slot_s)
                        && o.accounted.shares == 0.0;
                    if confirmed && (fast_cancel || !o.state.is_some_and(State::terminal)) {
                        o.state = Some(State::Canceled);
                    }
                    // A match can race with DELETE; verify unless the fast path applies.
                    o.verify = !fast_cancel;
                    if o.verify {
                        o.verify_at = now;
                    }
                } else if !confirmed {
                    self.force_cancel = Some("orphan_cancel_unconfirmed");
                }
                if !fast_cancel {
                    a.ready = false;
                    a.reconcile_at = now + 150_000;
                }
                self.log(
                    now,
                    &id,
                    order,
                    None,
                    if confirmed {
                        "cancel_ack"
                    } else {
                        "cancel_unconfirmed"
                    },
                    rtt,
                    if fast_cancel {
                        "DELETE /order; no observed fills"
                    } else {
                        "DELETE /order; reconcile"
                    },
                )?;
            }
            WriteReply::Bulk { note, result } => {
                let (rtt, confirmed) = match result {
                    Ok(r) => {
                        if let Some(a) = self.active.as_mut() {
                            for id in &r.value.canceled {
                                if let Some(o) = a.orders.get_mut(&id.to_ascii_lowercase()) {
                                    o.state = Some(State::Canceled);
                                    o.verify = true;
                                    o.verify_at = now;
                                }
                            }
                            a.bulk_verify_at = Some(now);
                            a.orphans.clear();
                            a.ready = false;
                            a.reconcile_at = now + 400_000;
                        }
                        (Some(r.rtt_ms), r.value.not_canceled.is_empty())
                    }
                    Err(Failure::Restricted) => {
                        self.cancel_already_restricted = true;
                        self.restricted = true;
                        (None, false)
                    }
                    Err(_) => (None, false),
                };
                self.log(
                    now,
                    "",
                    None,
                    None,
                    if confirmed {
                        "cancel_all_ack"
                    } else {
                        "cancel_all_unconfirmed"
                    },
                    rtt,
                    note,
                )?;
                if !confirmed {
                    self.fatal = Some("cancel_all_unconfirmed");
                }
            }
        }
        Ok(())
    }

    fn cancel_all(&mut self, now: i64, reason: &'static str) -> Result<()> {
        if self.paper {
            if let Some(a) = self.active.as_mut() {
                a.ioc = None;
                for row in a.orders.values_mut().filter(|o| o.pending()) {
                    row.update(State::Canceled, 0.0);
                }
            }
            return self.log(now, "", None, None, "cancel_all", None, reason);
        }
        let c = self.clob.clone();
        if let Some(a) = self.active.as_mut() {
            a.epoch += 1;
            a.ready = false;
            a.reconcile_at = now;
        }
        self.write = Some(tokio::spawn(async move {
            WriteReply::Bulk {
                note: reason,
                result: c.cancel_all().await,
            }
        }));
        Ok(())
    }

    fn cancel(&mut self, now: i64, id: String) -> Result<()> {
        if self.paper {
            if let Some(a) = self.active.as_mut() {
                if let Some(o) = a.orders.get_mut(&id) {
                    o.update(State::Canceled, 0.0);
                    let order = o.order;
                    return self.log(
                        now,
                        &id,
                        Some(order),
                        None,
                        "canceled",
                        None,
                        "paper cancel",
                    );
                }
            }
            return Ok(());
        }
        if let Some(a) = self.active.as_mut() {
            a.epoch += 1;
        }
        let c = self.clob.clone();
        self.write = Some(tokio::spawn(async move {
            let result = c.cancel(&id).await;
            WriteReply::Cancel { id, result }
        }));
        Ok(())
    }

    fn submit(&mut self, now: i64, order: Order) -> Result<()> {
        let a = self.active.as_mut().context("no active market")?;
        let (maker_amount, taker_amount) = order
            .amounts()
            .context("strategy emitted invalid V2 amounts")?;
        self.seq += 1;
        let mut row = Tracked::new(order, now, self.seq);
        if self.paper {
            let id = format!("paper-{}-{}", a.market.slot_s, self.seq);
            if order.kind == OrderType::Gtx {
                let top = a.top[order.token as usize];
                let crosses = if order.side == Side::Buy {
                    top.ask.is_some_and(|(p, _)| p <= order.price_c)
                } else {
                    top.bid.is_some_and(|(p, _)| p >= order.price_c)
                };
                row.update(
                    if crosses {
                        State::Unmatched
                    } else {
                        State::Live
                    },
                    0.0,
                );
            } else {
                a.ioc = Some((id.clone(), now + 180_000));
            }
            a.orders.insert(id.clone(), row);
            return self.log(now, &id, Some(order), None, "submitted", None, "paper");
        }
        let c = self.clob.clone();
        let signed = self
            .creds
            .as_ref()
            .context("missing credentials")?
            .sign_order(
                WireOrder {
                    token_id: token_id(&a.market, order.token),
                    order_type: order.kind,
                    side: order.side,
                    neg_risk: a.market.neg_risk,
                    maker_amount,
                    taker_amount,
                },
                now / 1_000,
            )?;
        let id = signed.order_id.clone();
        a.orders.insert(id.clone(), row);
        a.epoch += 1;
        if order.kind == OrderType::Fak {
            a.ioc = Some((id.clone(), now + IOC_US));
        }
        self.log(
            now,
            &id,
            Some(order),
            None,
            "sent",
            None,
            "single-shot POST /order",
        )?;
        self.write = Some(tokio::spawn(async move {
            let result = c.submit(&signed, order.side).await;
            WriteReply::Submit { id, result }
        }));
        Ok(())
    }

    fn paper_fills(&mut self, now: i64) -> Result<()> {
        let Some(a) = self.active.as_mut() else {
            return Ok(());
        };
        let mut priced = vec![];
        let mut unmatched = None;
        let fresh =
            a.poly_at.is_some_and(|at| now - at <= 2 * SEC) && now < a.market.end_ts_s * SEC;
        if let Some((id, _)) = a.ioc.take_if(|(_, at)| now >= *at) {
            let o = a.orders.get_mut(&id).expect("paper IOC tracked");
            let fill = fresh
                .then(|| a.depth.execute(o.order, o.remaining()))
                .flatten();
            if let Some(f) = fill {
                o.post(State::Matched, f.shares, f.quote);
                priced.push(id);
            } else {
                o.update(State::Unmatched, 0.0);
                unmatched = Some((id, o.order));
            }
        }
        if fresh {
            let mut keys: Vec<_> = a
                .orders
                .iter()
                .filter(|(_, o)| o.order.kind == OrderType::Gtx && o.pending())
                .map(|(id, o)| (o.seq, id.clone()))
                .collect();
            keys.sort_unstable();
            for (_, id) in keys {
                let o = a.orders.get_mut(&id).expect("paper GTX tracked");
                let remaining = o.remaining();
                if let Some(f) = a.depth.execute(o.order, remaining) {
                    let cumulative = o.accounted.shares + f.shares;
                    o.post(
                        if f.shares + 1e-9 >= remaining {
                            State::Matched
                        } else {
                            State::Live
                        },
                        cumulative,
                        o.accounted.quote + f.quote,
                    );
                    priced.push(id);
                }
            }
        }
        for id in priced {
            self.account(&id, now, "paper L1 execution")?;
        }
        if let Some((id, o)) = unmatched {
            self.log(
                now,
                &id,
                Some(o),
                Some(0.0),
                "unmatched",
                None,
                "paper hold completed",
            )?;
        }
        Ok(())
    }

    /// Coalesce queued inputs before acting. Heartbeats alone only update freshness.
    fn evaluate(
        &mut self,
        wake: Wake,
        data: &mut mpsc::Receiver<Event>,
        now: impl Fn() -> i64,
    ) -> Result<Option<&'static str>> {
        let is_decision_input = |event: &Event| {
            matches!(
                event,
                Event::Deribit { .. } | Event::Poly { .. } | Event::User(_)
            )
        };
        let mut evaluate = true;
        match wake {
            Wake::Data(event) => {
                evaluate = is_decision_input(&event);
                self.book_event(event, now())?;
            }
            Wake::Write(reply) => {
                self.write = None;
                self.write_reply(reply?, now())?;
            }
            Wake::Read(reply) => {
                self.read = None;
                self.read_reply(reply?, now())?;
            }
            Wake::Timer => {}
        }
        for _ in 0..DATA_CAPACITY {
            let Ok(event) = data.try_recv() else { break };
            evaluate |= is_decision_input(&event);
            self.book_event(event, now())?;
        }
        if evaluate {
            self.tick(now())
        } else {
            Ok(None)
        }
    }

    fn tick(&mut self, now: i64) -> Result<Option<&'static str>> {
        if self.restricted || self.clob.restricted() {
            return Ok(Some("R8_restricted"));
        }
        if let Some(reason) = self.fatal {
            return Ok(Some(reason));
        }
        self.apply_attach(now)?;
        if let Some(reason) = self.fatal {
            return Ok(Some(reason));
        }
        self.risk.change_day(now.div_euclid(DAY));
        if self.paper {
            self.paper_fills(now)?;
        }
        let action;
        let mut timeout_id = None;
        if let Some(a) = &self.active {
            let t = a.stats;
            let resting = a.rows();
            let live_ready = self.user_slot == Some(a.market.slot_s)
                && a.orphans.is_empty()
                && self.write.is_none()
                && self.force_cancel.is_none()
                && now - a.last_rest < 2 * R6_US;
            let input = Tick {
                now,
                slot_s: a.market.slot_s,
                end_s: a.market.end_ts_s,
                poly_at: a.poly_at,
                top: a.top,
                balances: a.inventory.shares,
                pusd: if self.paper {
                    a.inventory.pusd
                } else {
                    a.settled
                        .map_or(a.inventory.pusd, |s| a.inventory.pusd.min(s.pusd))
                },
                fees: t.fees,
                daily_pnl: self.risk.available_pnl() + t.realized - t.open_cost,
                resting: &resting,
                in_flight_ioc: a.ioc.is_some(),
                can_submit: a.ready && now >= a.reject_backoff_until && (self.paper || live_ready),
                restricted: false,
            };
            action = self.strategy.tick(&input);
            if !self.paper && self.write.is_none() {
                if let Some((id, _)) = &a.ioc.as_ref().filter(|(_, at)| now >= *at) {
                    timeout_id = Some(id.clone());
                }
                // An unconfirmed single cancel should not park the engine forever.
                if a.orders
                    .values()
                    .any(|o| o.verify && now - o.verify_at > 15 * SEC)
                {
                    return Ok(Some("unresolved_order"));
                }
            }
        } else {
            if self.risk.available_pnl() <= -self.cfg.daily_loss_limit {
                return Ok(Some("R7_daily_loss"));
            }
            action = self.strategy.take_http_pause();
        }

        if let Some(Action::HaltKillSwitch(reason)) = action {
            return Ok(Some(reason));
        }
        self.notify_feed_and_http(now, action.as_ref());
        if let Some(id) = timeout_id {
            self.log(
                now,
                &id,
                None,
                None,
                "ioc_timeout",
                None,
                "2s: stop writes; reconcile unresolved order",
            )?;
            return Ok(Some("ioc_outcome_unknown"));
        }
        if let Some(Action::CancelAll(reason)) = action {
            self.force_cancel = Some(reason);
        }
        if self.write.is_none() {
            if let Some(reason) = self.force_cancel.take() {
                self.cancel_all(now, reason)?;
            } else if let Some(id) = self.active.as_mut().and_then(|a| a.orphans.pop_front()) {
                self.cancel(now, id)?;
            } else {
                match action {
                    Some(Action::CancelOrder(id)) => {
                        if self
                            .active
                            .as_ref()
                            .and_then(|a| a.orders.get(&id))
                            .is_some_and(|o| !o.verify && !o.state.is_some_and(State::terminal))
                        {
                            self.cancel(now, id)?;
                        }
                    }
                    Some(Action::SubmitFak(o) | Action::SubmitGtx(o)) => self.submit(now, o)?,
                    _ => {}
                }
            }
        }
        self.reconcile_job(now);
        Ok(None)
    }
}

async fn discover(client: reqwest::Client, clob: Clob, tx: watch::Sender<Option<Arc<Attachment>>>) {
    let mut attached = None;
    let mut last_warn = None;
    loop {
        let slot = Kind::Btc15m.slot(unix_us() / SEC);
        if attached != Some(slot) {
            let result = async {
                let m = gamma::discover(&client, Kind::Btc15m, slot)
                    .await
                    .map_err(|_| "Gamma discovery unavailable")?;
                let (u, d) = tokio::try_join!(clob.book(&m.up_token), clob.book(&m.down_token))
                    .map_err(|_| "CLOB book unavailable")?;
                let up = Book::from_rest(&u, &m, Token::Up)
                    .ok_or("invalid Up book or unsupported tick size")?;
                let down = Book::from_rest(&d, &m, Token::Down)
                    .ok_or("invalid Down book or unsupported tick size")?;
                Ok::<_, &'static str>(Attachment {
                    market: m,
                    books: [up, down],
                })
            }
            .await;
            match result {
                Ok(a) if Kind::Btc15m.slot(unix_us() / SEC) == slot => {
                    tx.send_replace(Some(Arc::new(a)));
                    attached = Some(slot);
                }
                Err(e) if last_warn != Some((slot, e)) => {
                    eprintln!("BTC 15m slot {slot}: {e}");
                    last_warn = Some((slot, e));
                }
                _ => {}
            }
            if clob.restricted() {
                return;
            }
        }
        time::sleep(Duration::from_millis(350)).await;
    }
}

#[cfg(unix)]
async fn terminate() -> Result<()> {
    let mut s = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    s.recv().await.context("SIGTERM handler closed")?;
    Ok(())
}
#[cfg(not(unix))]
async fn terminate() -> Result<()> {
    pending().await
}

fn reason_for_cancel(result: &oms::Result<Timed<Cancelled>>) -> &'static str {
    match result {
        Ok(r) if r.value.not_canceled.is_empty() => "acknowledged",
        Ok(_) => "not_canceled",
        Err(Failure::Restricted) => "restricted",
        Err(Failure::Unconfirmed) => "timed_out",
        Err(_) => "unconfirmed",
    }
}

async fn shutdown_clob(e: &mut Engine<'_>) -> (&'static str, Option<f64>, Result<bool>) {
    if e.paper {
        return ("paper", None, Ok(true));
    }
    if e.cancel_already_restricted {
        return ("restricted", None, Ok(false));
    }
    let deadline = time::Instant::now() + Duration::from_secs(2);
    let reply = time::timeout_at(deadline, e.clob.cancel_all())
        .await
        .unwrap_or(Err(Failure::Unconfirmed));
    let status = reason_for_cancel(&reply);
    let rtt = reply.ok().map(|r| r.rtt_ms);
    if status != "acknowledged" {
        return (status, rtt, Ok(false));
    }
    // Check open orders and matched sizes within the same two-second shutdown
    // budget if a cancel could have raced an execution.
    let Some(a) = e.active.as_ref() else {
        return (status, rtt, Ok(true));
    };
    let ids: Vec<_> = a
        .orders
        .iter()
        .filter(|(_, o)| o.pending())
        .map(|(id, _)| id.clone())
        .collect();
    let unsettled = a
        .settled
        .is_some_and(|i| !a.inventory.balances_match_tol(i, a.buy_fee_tol));
    if ids.is_empty() && !unsettled {
        return (status, rtt, Ok(true));
    }
    if e.clob.restricted() || e.restricted {
        return (status, rtt, Ok(false));
    }
    let market = a.market.clone();
    let Ok(Ok(snapshot)) = time::timeout_at(deadline, e.clob.reconcile(&market, &ids)).await else {
        return (status, rtt, Ok(false));
    };
    if snapshot.open.iter().any(|o| !o.state.terminal()) {
        return (status, rtt, Ok(false));
    }
    let now = unix_us();
    for row in snapshot.open.into_iter().chain(snapshot.looked_up) {
        if let Err(err) = e.rest_order(row, now) {
            return (status, rtt, Err(err));
        }
    }
    if let Err(err) = e.reconcile_balances(now, snapshot.pusd, snapshot.balances, Vec::new()) {
        return (status, rtt, Err(err));
    }
    let verified = e.active.as_ref().is_some_and(|a| {
        a.ioc.is_none()
            && !a.orders.values().any(Tracked::pending)
            && a.settled
                .is_some_and(|i| a.inventory.balances_match_tol(i, a.buy_fee_tol))
    });
    (status, rtt, Ok(verified))
}

pub async fn run(args: Args) -> Result<()> {
    let cfg = args.config()?;
    let deadline = if args.duration_sec == 0 {
        None
    } else {
        Some(
            time::Instant::now()
                .checked_add(Duration::from_secs(args.duration_sec))
                .context("duration exceeds timer range")?,
        )
    };
    let notifier = Notifier::from_env();
    let creds = if args.paper {
        None
    } else {
        match Credentials::from_env() {
            Ok(creds) => Some(Arc::new(creds)),
            Err(err) => {
                notifier
                    .finish(Some(startup_failure(
                        "Credentials::from_env",
                        &err.to_string(),
                    )))
                    .await;
                return Err(err);
            }
        }
    };
    let write_http = http_client(Duration::from_secs(2))?;
    let read_http = http_client(Duration::from_secs(2))?;
    let (audit, mut risk) = match Audit::start(args.out_dir.clone(), args.paper) {
        Ok(start) => start,
        Err(err) => {
            if !args.paper {
                notifier.finish(Some(startup_failure("Audit::start", "检查输出目录、审计状态和 `.session.lock`；如会话锁仍在，核对账户后再重启。"))).await;
            }
            return Err(err);
        }
    };
    let started = unix_us();
    risk.change_day(started.div_euclid(DAY));
    let (health_tx, mut health) = mpsc::unbounded_channel();
    let clob = Clob::with_clients(
        write_http,
        read_http.clone(),
        creds.clone(),
        Some(health_tx),
    );
    let mut strategy = Strategy::new(cfg);
    for &(p, v) in &risk.completed {
        strategy.close_market(p, v);
    }
    if cfg.regime_gate {
        // The in-band bps interval needs the prior state, not just the last 32 rows.
        if let Some(scale) = risk.regime_scale {
            strategy.regime_scale = scale;
        }
    }
    let mut e = Engine {
        paper: args.paper,
        strategy,
        cfg,
        risk,
        active: None,
        pending_attach: None,
        user_slot: None,
        audit: &audit,
        clob: clob.clone(),
        creds: creds.clone(),
        write: None,
        read: None,
        force_cancel: None,
        user_buffer: VecDeque::new(),
        seq: 0,
        paper_cash: 1000.0,
        completed: 0,
        restricted: false,
        fatal: None,
        cancel_already_restricted: false,
        last_offline: [0; 3],
        events: [0; 3],
        reports: notifier.enabled().then(|| Reports {
            notifier: &notifier,
            started: time::Instant::now(),
            duration_sec: args.duration_sec,
            interval_sec: args.notify_interval_sec,
            last_digest: 0,
            announced_ready: false,
            fee_slot: None,
            stale_since: None,
            stale_alerted: false,
            closed_activity: Totals::default(),
            start_equity: None,
            last_digest_equity: None,
            last_digest_realized: 0.0,
            last_digest_trades: 0,
            last_digest_volume: 0.0,
            last_digest_fees: 0.0,
        }),
    };

    let (market_tx, mut markets) = watch::channel(None);
    let (data, mut data_rx) = mpsc::channel(DATA_CAPACITY);
    let (control, mut control_rx) = mpsc::unbounded_channel();
    let tx = FeedTx {
        data,
        control,
        restricted: Arc::default(),
    };
    let mut tasks = JoinSet::new();
    let tick_epoch = time::Instant::now()
        + Duration::from_micros((TICK_US - unix_us().rem_euclid(TICK_US) + TICK_US / 2) as u64);
    let mut tick = time::interval_at(tick_epoch, Duration::from_micros(TICK_US as u64));
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut flush = time::interval(Duration::from_secs(1));
    flush.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let exit = async {
        tokio::select! {
            r = tokio::signal::ctrl_c() => r.map(|()|"ctrl_c").context("Ctrl+C handler failed"),
            r = terminate() => r.map(|()|"sigterm"),
            _ = async { if let Some(t) = deadline { time::sleep_until(t).await; } else { pending::<()>().await; } } => Ok("duration"),
        }
    };
    tokio::pin!(exit);
    let result: Result<&'static str> = async {
        if !args.paper {
            tokio::select! {
                exit = &mut exit => return exit,
                r = clob.closed_only() => match r {
                    Ok(()) => {}
                    Err(err) => {
                        if notifier.enabled() {
                            let detail = if err == Failure::Restricted {
                                "R8_restricted：账户受限，请检查交易权限和未结挂单。".into()
                            } else {
                                format!("检查 CLOB 接口和账号权限。失败类型：`{err}`。")
                            };
                            let (title, content) = startup_failure("clob.closed_only()", &detail);
                            notifier.try_startup_failure(title, content);
                        }
                        if err == Failure::Restricted {
                            return Ok("R8_restricted");
                        }
                        return Err(err).context("CLOB closed-only check failed");
                    }
                }
            }
            // The explicitly enabled session assumes exclusive custody of account orders.
            e.cancel_all(unix_us(), "live_startup")?;
            tokio::select! {
                exit = &mut exit => return exit,
                r = wait_job(&mut e.write) => {
                    e.write = None;
                    e.write_reply(r?,unix_us())?;
                }
            }
            if e.restricted {
                return Ok("R8_restricted");
            }
            if let Some(fatal) = e.fatal {
                return Ok(fatal);
            }
        }
        tasks.spawn(discover(read_http, clob.clone(), market_tx));
        tasks.spawn(live_feeds::run(
            Lane::Deribit,
            tx.clone(),
            markets.clone(),
            None,
        ));
        tasks.spawn(live_feeds::run(
            Lane::Market,
            tx.clone(),
            markets.clone(),
            None,
        ));
        if creds.is_some() {
            tasks.spawn(live_feeds::run(
                Lane::User,
                tx.clone(),
                markets.clone(),
                creds,
            ));
        }
        loop {
            tokio::select! {
                biased;
                stop = &mut exit => return stop,
                Some(event) = control_rx.recv() => {
                    e.book_event(event,unix_us())?;
                    if e.restricted { return Ok("R8_restricted"); }
                }
                Some(h) = health.recv() => {
                    if h.restricted { return Ok("R8_restricted"); }
                    e.strategy.observe_http(unix_us(), h.failed, h.rtt_ms);
                }
                rr = wait_job(&mut e.write) => {
                    if let Some(why) = e.evaluate(Wake::Write(rr), &mut data_rx, unix_us)? { return Ok(why); }
                }
                rr = wait_job(&mut e.read) => {
                    if let Some(why) = e.evaluate(Wake::Read(rr), &mut data_rx, unix_us)? { return Ok(why); }
                }
                changed = markets.changed() => {
                    changed.context("market discovery stopped")?;
                    e.pending_attach = markets.borrow_and_update().clone();
                    e.apply_attach(unix_us())?;
                }
                _ = tick.tick() => {
                    if let Some(why) = e.evaluate(Wake::Timer, &mut data_rx, unix_us)? { return Ok(why); }
                    e.notify_digest();
                }
                _ = flush.tick() => audit.flush()?,
                Some(event) = data_rx.recv() => {
                    if let Some(why) = e.evaluate(Wake::Data(event), &mut data_rx, unix_us)? { return Ok(why); }
                }
                Some(done) = tasks.join_next() => {
                    done.context("feed task panicked")?;
                    if clob.restricted() { return Ok("R8_restricted"); }
                    return Err(anyhow!("feed task exited unexpectedly"));
                }
            }
        }
    }
    .await;

    // Stop new writes and drain the one possibly in flight, then cancel account-wide.
    if let Some(h) = e.read.take() {
        h.abort();
    }
    let mut ledger_error = None;
    if let Some(mut work) = e.write.take() {
        match time::timeout(Duration::from_secs(2), &mut work).await {
            Ok(Ok(reply)) => ledger_error = e.write_reply(reply, unix_us()).err(),
            _ => {
                work.abort();
                ledger_error = Some(anyhow!("in-flight write did not finalize"));
            }
        }
    }
    let (status, cancel_rtt, cleanup) = shutdown_clob(&mut e).await;
    let verified = match cleanup {
        Ok(ok) => ok,
        Err(err) => {
            ledger_error = Some(err);
            false
        }
    };
    if let Err(err) = e.log(
        unix_us(),
        "",
        None,
        None,
        "shutdown_cancel_all",
        cancel_rtt,
        status,
    ) {
        ledger_error = Some(err);
    }
    tasks.shutdown().await;
    while let Ok(event) = data_rx.try_recv() {
        if let Event::User(user) = event {
            if let Err(err) = e.user_event(user, unix_us()) {
                ledger_error = Some(err);
            }
        }
    }
    let stop = unix_us();
    let why = if clob.restricted() || e.restricted {
        "R8_restricted"
    } else {
        result.as_ref().copied().unwrap_or("engine_error")
    };
    let pending_execution = e.active.as_ref().is_some_and(|a| {
        a.ioc.is_some()
            || a.orders.values().any(|o| o.pending())
            || a.settled
                .is_some_and(|i| !a.inventory.balances_match_tol(i, a.buy_fee_tol))
    });
    let eos = e.active.as_ref().map(|a| json!({
        "slug": a.market.slug, "up_shares":a.inventory.shares[0],
        "down_shares":a.inventory.shares[1], "pusd_balance":a.inventory.pusd,
        "last_settled_balances":a.settled.map(|x|json!({"up_shares":x.shares[0],"down_shares":x.shares[1],"pusd_balance":x.pusd})),
        "unresolved_ioc_order_id":a.ioc.as_ref().map(|(id,_)|id),
    }));
    let stop_inventory = e
        .active
        .as_ref()
        .filter(|a| args.paper || !a.initial)
        .map(|a| a.inventory);
    let unresolved_ioc = e
        .active
        .as_ref()
        .and_then(|a| a.ioc.as_ref())
        .map(|(id, _)| id.clone());
    let market_finish = e.close_market(stop);
    if cfg.regime_gate {
        e.risk.regime_scale = Some(e.strategy.regime_scale);
    }
    let clean = args.paper
        || (status == "acknowledged"
            && verified
            && !pending_execution
            && ledger_error.is_none()
            && market_finish.is_ok()
            && result.is_ok()
            && e.fatal.is_none()
            && !matches!(
                why,
                "R6_inventory_mismatch"
                    | "trade_settlement_failed"
                    | "inventory_became_negative"
                    | "unresolved_orders_at_rollover"
                    | "unresolved_order"
                    | "local_exchange_order_mismatch"
                    | "bulk_cancel_order_still_open"
            ));
    let summary = json!({
        "mode": if args.paper {"paper"} else {"live"}, "started_ts_us":started, "stopped_ts_us":stop,
        "stop_reason":why,"cancel_all":status,"completed_markets":e.completed,"active_at_stop":eos,
        "shutdown_orders_verified":verified,
        "feed_events":{"deribit_quotes":e.events[0],"poly_book_updates":e.events[1],"user_updates":e.events[2]},
        "realized_pnl_today_usd":e.risk.realized, "risk_pnl_today_usd":e.risk.available_pnl(),
        "regime_scale":e.strategy.regime_scale, "lock_released":clean,
    });
    let fatal = e.fatal;
    let realized = e.risk.realized;
    let risk = e.risk;
    let flush_result = audit.finish(summary, risk, clean).await;
    let audit_ok = flush_result.is_ok();
    let lock_released = clean && audit_ok;
    let final_message = notifier.enabled().then(|| {
        StopReport {
            paper: args.paper,
            why,
            fatal,
            cancel_status: status,
            verified,
            lock_released,
            clean: lock_released
                && fatal.is_none()
                && ledger_error.is_none()
                && market_finish.is_ok()
                && result.is_ok(),
            audit_ok,
            inventory: stop_inventory,
            unresolved_ioc: unresolved_ioc.as_deref(),
            realized,
            out_dir: &args.out_dir,
        }
        .message()
    });
    notifier.finish(final_message).await;
    println!(
        "live-trade: {why}; cancel-all: {status}; telemetry: {}",
        args.out_dir.display()
    );
    flush_result?;
    market_finish?;
    if let Some(err) = ledger_error {
        return Err(err);
    }
    result?;
    ensure!(clean || why == "R8_restricted",
        "account state requires reconciliation before restarting; see live_summary.json and .session.lock");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::notify::tests::{accepted_message, recording_notifier};
    use crate::strategy_v41::Role;
    use clap::Parser;

    fn fixture(paper: bool) -> (Audit, Config, Attachment) {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path =
            PathBuf::from("target").join(format!("live-engine-test-{paper}-{}-{n}", unix_us()));
        let (audit, _) = Audit::start(path, paper).unwrap();
        let cfg = Config {
            base_qty: 5.0,
            boost_qty: 8.0,
            max_pos: 15.0,
            dyn_l1_frac: 0.5,
            max_spread_open: 0.03,
            tp_base: 0.018,
            tp_reprice_ms: 250,
            daily_loss_limit: 25.0,
            fee_soft: 4.0,
            fee_hard: 6.0,
            regime_gate: true,
        };
        let market = Market {
            kind: Kind::Btc15m,
            slot_s: 0,
            slug: "slot".into(),
            condition_id: "condition".into(),
            up_token: "11".into(),
            down_token: "22".into(),
            neg_risk: false,
            tick_size: 0.01,
            min_size: 5.0,
            end_ts_s: 900,
        };
        let books = std::array::from_fn(|i| {
            Book::from_rest(
                &json!({"market":"condition","asset_id":if i==0 {"11"} else {"22"},
            "neg_risk":false,"tick_size":"0.01","min_order_size":"5","timestamp":"100",
            "bids":[{"price":"0.50","size":"20.0"}],"asks":[{"price":"0.51","size":"12.0"}]}),
                &market,
                Token::ALL[i],
            )
            .unwrap()
        });
        (audit, cfg, Attachment { market, books })
    }

    fn make_engine<'a>(audit: &'a Audit, cfg: Config, a: &Attachment, paper: bool) -> Engine<'a> {
        Engine {
            paper,
            strategy: Strategy::new(cfg),
            cfg,
            risk: Risk::default(),
            active: Some(Active::new(a, paper, 100.0)),
            pending_attach: None,
            user_slot: Some(0),
            audit,
            clob: Clob::new(http_client(Duration::from_secs(1)).unwrap(), None, None),
            creds: None,
            write: None,
            read: None,
            force_cancel: None,
            user_buffer: VecDeque::new(),
            seq: 0,
            paper_cash: 100.0,
            completed: 0,
            restricted: false,
            fatal: None,
            cancel_already_restricted: false,
            last_offline: [0; 3],
            events: [0; 3],
            reports: None,
        }
    }

    fn order(kind: OrderType) -> Order {
        Order {
            token: Token::Up,
            side: Side::Buy,
            role: Role::Snipe,
            kind,
            price_c: 51,
            size_h: 500,
        }
    }

    fn take_profit() -> Order {
        Order {
            side: Side::Sell,
            role: Role::TakeProfit,
            ..order(OrderType::Gtx)
        }
    }

    fn warm_strategy(e: &mut Engine<'_>, now: i64) {
        e.active.as_mut().unwrap().reconcile_at = now + R6_US;
        for at in (now - 5 * SEC..=now).step_by(TICK_US as usize) {
            e.active.as_mut().unwrap().poly_at = Some(at);
            e.strategy.deribit(at, 90_000.0, 0.0);
            assert_eq!(e.tick(at).unwrap(), None);
        }
        assert!(e.strategy.signal.is_some());
    }

    fn recon_reply(epoch: u64, pusd: f64, balances: [f64; 2]) -> ReadReply {
        ReadReply::Recon {
            slot: 0,
            epoch,
            result: Ok(Reconciliation {
                pusd,
                balances,
                open: vec![],
                looked_up: vec![],
            }),
        }
    }

    fn deribit(at: i64, mid: f64) -> Event {
        Event::Deribit {
            at,
            mid,
            imbalance: 0.0,
        }
    }

    #[test]
    fn live_trade_tp_base_validates_price_offset() {
        let config = |flag| {
            let cli = crate::Cli::try_parse_from(
                ["poly_s6_probe", "live-trade"].into_iter().chain(flag),
            )?;
            let crate::Command::LiveTrade(args) = cli.command else {
                unreachable!();
            };
            args.config()
        };
        assert_eq!(config(None).unwrap().tp_base, 0.018);
        for (flag, expected) in [("--tp-base=0.001", 0.001), ("--tp-base=0.10", 0.10)] {
            assert_eq!(config(Some(flag)).unwrap().tp_base, expected);
        }
        for flag in [
            "--tp-base=0.0009",
            "--tp-base=0.1001",
            "--tp-base=NaN",
            "--tp-base=inf",
        ] {
            let err = config(Some(flag))
                .err()
                .expect("invalid take-profit offset");
            assert!(err.to_string().contains("--tp-base must be between"));
        }
    }

    #[test]
    fn live_trade_tp_reprice_ms_validates_dwell() {
        let config = |flag| {
            let cli = crate::Cli::try_parse_from(
                ["poly_s6_probe", "live-trade"].into_iter().chain(flag),
            )?;
            let crate::Command::LiveTrade(args) = cli.command else {
                unreachable!()
            };
            args.config()
        };
        assert_eq!(config(None).unwrap().tp_reprice_ms, 250);
        for (input, expected) in [("--tp-reprice-ms=0", 0), ("--tp-reprice-ms=5000", 5000)] {
            assert_eq!(config(Some(input)).unwrap().tp_reprice_ms, expected);
        }
        for flag in [
            "--tp-reprice-ms=5001",
            "--tp-reprice-ms=-1",
            "--tp-reprice-ms=1.5",
        ] {
            assert!(config(Some(flag))
                .err()
                .unwrap()
                .to_string()
                .contains("--tp-reprice-ms"));
        }
    }

    #[tokio::test]
    async fn poly_alive_requires_a_ready_book_in_the_active_slot_since_disconnect() {
        let (audit, cfg, attachment) = fixture(true);
        let mut e = make_engine(&audit, cfg, &attachment, true);
        let t = 10 * SEC;
        let top = e.active.as_ref().unwrap().top;
        e.book_event(Event::PolyAlive { at: t, slot: 0 }, t)
            .unwrap();
        e.book_event(
            Event::Poly {
                at: t,
                slot: 0,
                top,
                ready: false,
            },
            t,
        )
        .unwrap();
        e.book_event(Event::PolyAlive { at: t, slot: 0 }, t)
            .unwrap();
        assert_eq!(e.active.as_ref().unwrap().poly_at, None);
        e.book_event(
            Event::Poly {
                at: t,
                slot: 0,
                top,
                ready: true,
            },
            t,
        )
        .unwrap();
        e.book_event(
            Event::PolyAlive {
                at: t + SEC,
                slot: 900,
            },
            t + SEC,
        )
        .unwrap();
        assert_eq!(e.active.as_ref().unwrap().poly_at, Some(t));
        e.book_event(
            Event::PolyAlive {
                at: t + SEC,
                slot: 0,
            },
            t + SEC,
        )
        .unwrap();
        let a = e.active.as_ref().unwrap();
        assert_eq!((a.poly_at, a.top), (Some(t + SEC), top));
        e.strategy.deribit(t, 90_000.0, 0.0);
        assert_eq!(
            e.strategy.stale_feed_reason(t + 2 * SEC + 1, a.poly_at),
            None
        );

        let offline = t + 2 * SEC;
        e.book_event(Event::Offline(Lane::Market, offline), offline)
            .unwrap();
        e.book_event(
            Event::PolyAlive {
                at: offline + 1,
                slot: 0,
            },
            offline + 1,
        )
        .unwrap();
        assert_eq!(e.active.as_ref().unwrap().poly_at, None);
        e.book_event(
            Event::Poly {
                at: offline,
                slot: 0,
                top,
                ready: true,
            },
            offline,
        )
        .unwrap();
        e.book_event(
            Event::PolyAlive {
                at: offline - 1,
                slot: 0,
            },
            offline + 1,
        )
        .unwrap();
        assert_eq!(e.active.as_ref().unwrap().poly_at, Some(offline));
        e.book_event(
            Event::PolyAlive {
                at: offline + 1,
                slot: 0,
            },
            offline + 1,
        )
        .unwrap();
        assert_eq!(e.active.as_ref().unwrap().poly_at, Some(offline + 1));
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn data_wake_coalesces_quotes_and_evaluates_without_waiting_for_the_timer() {
        let (audit, cfg, attachment) = fixture(true);
        let mut e = make_engine(&audit, cfg, &attachment, true);
        let t = 15 * SEC;
        warm_strategy(&mut e, t);
        let (tx, mut rx) = mpsc::channel(16);
        tx.try_send(deribit(t + 1_000, 90_000.0))
            .unwrap_or_else(|_| panic!("queue quote"));
        assert_eq!(
            e.evaluate(Wake::Data(deribit(t + 1_000, 90_100.0)), &mut rx, || t
                + 1_000)
                .unwrap(),
            None
        );
        assert!(
            e.active.as_ref().unwrap().orders.is_empty(),
            "must not act on the superseded quote"
        );
        assert!(rx.try_recv().is_err());

        let at = t + 2_000;
        tx.try_send(deribit(at, 90_100.0))
            .unwrap_or_else(|_| panic!("queue quote"));
        assert_eq!(
            e.evaluate(Wake::Data(Event::PolyAlive { at, slot: 0 }), &mut rx, || at)
                .unwrap(),
            None
        );
        let first = e.active.as_ref().unwrap().orders.values().next().unwrap();
        assert_eq!((first.order.role, first.at), (Role::Snipe, at));

        e.fatal = Some("test_stop");
        assert_eq!(
            e.evaluate(Wake::Data(Event::DeribitAlive { at }), &mut rx, || at)
                .unwrap(),
            None
        );
        assert_eq!(
            e.evaluate(Wake::Timer, &mut rx, || at).unwrap(),
            Some("test_stop")
        );
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn user_fill_is_a_decision_input_even_without_new_quotes() {
        let (audit, cfg, attachment) = fixture(true);
        let mut e = make_engine(&audit, cfg, &attachment, true);
        let t = 15 * SEC;
        warm_strategy(&mut e, t);
        e.active
            .as_mut()
            .unwrap()
            .orders
            .insert("buy".into(), Tracked::new(order(OrderType::Fak), t, 0));
        let (_tx, mut rx) = mpsc::channel(16);
        e.evaluate(
            Wake::Data(Event::User(UserEvent::Order {
                id: "buy".into(),
                matched: 5.0,
                state: Some(State::Matched),
            })),
            &mut rx,
            || t + 1_000,
        )
        .unwrap();
        let a = e.active.as_ref().unwrap();
        assert_eq!(a.inventory.shares, [5.0, 0.0]);
        let tp = a
            .orders
            .values()
            .find(|o| o.order.role == Role::TakeProfit)
            .unwrap();
        assert_eq!(tp.at, t + 1_000);
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    fn cancel_reply(id: &str, confirmed: bool) -> WriteReply {
        let (canceled, not_canceled) = if confirmed {
            (vec![id.into()], Default::default())
        } else {
            (
                Vec::new(),
                [(id.into(), json!("already matched"))]
                    .into_iter()
                    .collect(),
            )
        };
        WriteReply::Cancel {
            id: id.into(),
            result: Ok(Timed {
                value: Cancelled {
                    canceled,
                    not_canceled,
                },
                rtt_ms: 35.0,
            }),
        }
    }

    #[tokio::test]
    async fn confirmed_zero_fill_cancel_releases_order_and_still_accounts_late_user_fill() {
        let (audit, cfg, attachment) = fixture(false);
        let mut e = make_engine(&audit, cfg, &attachment, false);
        let now = 10 * SEC;
        let id = "maker";
        e.reconcile_balances(now, 100.0, [5.0, 0.0], Vec::new())
            .unwrap();
        let a = e.active.as_mut().unwrap();
        a.reconcile_at = now + R6_US;
        let mut o = Tracked::new(take_profit(), now - SEC, 0);
        o.update(State::Live, 0.0);
        a.orders.insert(id.into(), o);

        e.write_reply(cancel_reply(id, true), now).unwrap();
        let a = e.active.as_ref().unwrap();
        assert!(a.ready);
        assert_eq!(a.reconcile_at, now + R6_US);
        assert_eq!(a.orders[id].state, Some(State::Canceled));
        assert!(!a.orders[id].verify);
        assert!(a.rows().is_empty());

        let fill_at = now + 10_000;
        e.user_event(
            UserEvent::Trade {
                id: id.into(),
                trade_id: "racing-fill".into(),
                shares: 1.0,
                price: 0.51,
                failed: false,
            },
            fill_at,
        )
        .unwrap();
        let a = e.active.as_ref().unwrap();
        assert_eq!(a.orders[id].accounted.shares, 1.0);
        assert_eq!(a.inventory.shares, [4.0, 0.0]);
        assert!(a.ready);
        assert_eq!(a.reconcile_at, fill_at + 200_000);
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn other_cancel_replies_keep_conservative_reconciliation() {
        for (name, confirmed, user_slot, tracked, filled) in [
            ("unconfirmed", false, Some(0), true, false),
            ("partial fill", true, Some(0), true, true),
            ("offline", true, None, true, false),
            ("wrong slot", true, Some(900), true, false),
            ("orphan", true, Some(0), false, false),
            ("unconfirmed orphan", false, Some(0), false, false),
        ] {
            let (audit, cfg, attachment) = fixture(false);
            let mut e = make_engine(&audit, cfg, &attachment, false);
            let now = 10 * SEC;
            let id = "maker";
            e.reconcile_balances(now - SEC, 100.0, [5.0, 0.0], Vec::new())
                .unwrap();
            if tracked {
                let mut o = Tracked::new(take_profit(), now - SEC, 0);
                o.update(State::Live, 0.0);
                if filled {
                    o.match_total(1.0);
                    o.refresh();
                }
                e.active.as_mut().unwrap().orders.insert(id.into(), o);
            }
            let a = e.active.as_mut().unwrap();
            assert!(a.ready);
            a.reconcile_at = now + R6_US;
            e.user_slot = user_slot;

            e.write_reply(cancel_reply(id, confirmed), now).unwrap();
            let a = e.active.as_ref().unwrap();
            assert!(!a.ready, "{name}");
            assert_eq!(a.reconcile_at, now + 150_000, "{name}");
            if tracked {
                assert!(a.orders[id].verify, "{name}");
                assert_eq!(a.orders[id].verify_at, now, "{name}");
            }
            assert_eq!(
                e.force_cancel,
                (!tracked && !confirmed).then_some("orphan_cancel_unconfirmed")
            );
            audit
                .finish(json!({}), Risk::default(), true)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn routine_read_does_not_block_cancel_ack_replacement_and_stale_reads_cannot_apply() {
        let (audit, cfg, attachment) = fixture(false);
        let mut e = make_engine(&audit, cfg, &attachment, false);
        // The engine can sign locally, but the fixture CLOB has no HTTP credentials.
        e.creds = Some(Arc::new(Credentials::fixture(0)));
        let t = 15 * SEC;
        warm_strategy(&mut e, t);
        e.reconcile_balances(t - R6_US, 100.0, [5.0, 0.0], vec![])
            .unwrap();
        let a = e.active.as_mut().unwrap();
        a.reconcile_at = t;
        let id = format!("0x{}", "11".repeat(32));
        let mut old = Tracked::new(take_profit(), t - SEC, 0);
        old.update(State::Live, 0.0);
        a.orders.insert(id.clone(), old);
        let read_epoch = a.epoch;
        e.reconcile_job(t);
        assert!(e.read.is_some());
        assert_eq!(e.active.as_ref().unwrap().reconcile_at, t + R6_US);
        assert_eq!(e.tick(t).unwrap(), None);
        // Await the stub's local result but keep its slot occupied until the injected ack.
        assert!(matches!(
            wait_job(&mut e.write).await.unwrap(),
            WriteReply::Cancel {
                result: Err(Failure::Local),
                ..
            }
        ));

        let (tx, mut rx) = mpsc::channel(16);
        let ack = t + 1_000;
        tx.try_send(Event::PolyAlive { at: ack, slot: 0 })
            .unwrap_or_else(|_| panic!("queue heartbeat"));
        assert_eq!(
            e.evaluate(Wake::Write(Ok(cancel_reply(&id, true))), &mut rx, || ack)
                .unwrap(),
            None
        );
        assert!(e.read.is_some());
        let a = e.active.as_ref().unwrap();
        assert_eq!(a.poly_at, Some(ack));
        assert!(a.ready);
        assert_eq!(a.orders[&id].state, Some(State::Canceled));
        let replacement = a
            .orders
            .values()
            .find(|o| o.at == ack)
            .expect("submitted in the ack wake");
        assert_eq!(
            (replacement.order.role, replacement.order.price_c),
            (Role::TakeProfit, 52)
        );

        // The write guard rejects even a matching epoch while the replacement is in flight.
        let current_epoch = a.epoch;
        e.read_reply(recon_reply(current_epoch, 0.0, [0.0; 2]), ack + 1)
            .unwrap();
        assert!(matches!(
            e.write.take().unwrap().await.unwrap(),
            WriteReply::Submit {
                result: Err(Failure::Local),
                ..
            }
        ));
        // Once the write is done, its epoch still invalidates the original routine read.
        e.read_reply(recon_reply(read_epoch, 0.0, [0.0; 2]), ack + 2)
            .unwrap();
        let a = e.active.as_ref().unwrap();
        assert_eq!((a.inventory.pusd, a.inventory.shares), (100.0, [5.0, 0.0]));
        assert_eq!(a.reconcile_at, ack + 100_002);
        assert!(a.ready);
        e.read.take().unwrap().await.unwrap();
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn buy_settlement_retries_fast_then_read_reply_submits_tp_using_queued_book() {
        let (audit, cfg, attachment) = fixture(false);
        let mut e = make_engine(&audit, cfg, &attachment, false);
        e.creds = Some(Arc::new(Credentials::fixture(0)));
        let t = 15 * SEC;
        warm_strategy(&mut e, t);
        e.reconcile_balances(t, 100.0, [0.0; 2], vec![]).unwrap();
        let fill_at = t + 1_000;
        e.active
            .as_mut()
            .unwrap()
            .orders
            .insert("buy".into(), Tracked::new(order(OrderType::Fak), t, 0));
        e.user_event(
            UserEvent::Order {
                id: "buy".into(),
                matched: 5.0,
                state: Some(State::Matched),
            },
            fill_at,
        )
        .unwrap();
        let a = e.active.as_ref().unwrap();
        assert_eq!(
            (a.last_trade, a.reconcile_at),
            (Some(fill_at), fill_at + 200_000)
        );
        assert!(a.pending_buy_settle && !a.ready);
        let epoch = a.epoch;
        let (tx, mut rx) = mpsc::channel(16);
        let poll_at = fill_at + 200_000;
        assert_eq!(
            e.evaluate(
                Wake::Read(Ok(recon_reply(epoch, 100.0, [0.0; 2]))),
                &mut rx,
                || poll_at
            )
            .unwrap(),
            None
        );
        let a = e.active.as_ref().unwrap();
        assert_eq!(a.reconcile_at, poll_at + 150_000);
        assert_eq!(a.inventory.shares, [5.0, 0.0]);
        assert!(a.pending_buy_settle && !a.ready && e.write.is_none());
        let settled_at = a.reconcile_at;
        let new_top = [
            Top {
                bid: Some((49, 20.0)),
                ask: Some((50, 12.0)),
                ..Top::default()
            },
            a.top[1],
        ];
        tx.try_send(Event::Poly {
            at: settled_at,
            slot: 0,
            top: new_top,
            ready: true,
        })
        .unwrap_or_else(|_| panic!("queue book"));
        e.read = Some(tokio::spawn(async move {
            recon_reply(epoch, 97.39, [5.0, 0.0])
        }));
        let reply = wait_job(&mut e.read).await;
        assert_eq!(
            e.evaluate(Wake::Read(reply), &mut rx, || settled_at)
                .unwrap(),
            None
        );
        assert!(e.read.is_none());
        let a = e.active.as_ref().unwrap();
        assert!(!a.pending_buy_settle && a.ready);
        assert_eq!(a.buy_fee_tol, [0.0; 2]);
        let tp = a
            .orders
            .values()
            .find(|o| o.order.role == Role::TakeProfit)
            .expect("first TP in the reconciliation wake");
        assert_eq!((tp.at, tp.order.price_c), (settled_at, 50));
        assert!(matches!(
            e.write.take().unwrap().await.unwrap(),
            WriteReply::Submit {
                result: Err(Failure::Local),
                ..
            }
        ));
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn recent_sell_keeps_ordering_enabled_but_cannot_reuse_shares_or_unsettled_cash() {
        let (audit, cfg, attachment) = fixture(false);
        let mut e = make_engine(&audit, cfg, &attachment, false);
        e.creds = Some(Arc::new(Credentials::fixture(0)));
        let t = 15 * SEC;
        warm_strategy(&mut e, t);
        e.reconcile_balances(t, 4.0, [5.0, 0.0], vec![]).unwrap();
        let mut tp = Tracked::new(take_profit(), t, 0);
        tp.update(State::Matched, 5.0);
        e.active.as_mut().unwrap().orders.insert("sell".into(), tp);
        let fill_at = t + 1_000;
        e.account("sell", fill_at, "fixture").unwrap();
        let a = e.active.as_ref().unwrap();
        assert!(a.ready && !a.pending_buy_settle);
        assert_eq!(
            (a.last_trade, a.reconcile_at),
            (Some(fill_at), fill_at + 200_000)
        );
        assert_eq!((a.inventory.pusd, a.inventory.shares), (6.55, [0.0; 2]));

        let poll_at = a.reconcile_at;
        e.reconcile_balances(poll_at, 4.0, [5.0, 0.0], vec![])
            .unwrap();
        let a = e.active.as_ref().unwrap();
        assert!(a.ready);
        assert_eq!((a.inventory.pusd, a.inventory.shares), (6.55, [0.0; 2]));
        assert_eq!(a.reconcile_at, poll_at + 150_000);
        let (_tx, mut rx) = mpsc::channel(16);
        assert_eq!(
            e.evaluate(Wake::Data(deribit(poll_at, 90_100.0)), &mut rx, || poll_at)
                .unwrap(),
            None
        );
        assert!(
            e.write.is_none(),
            "pUSD proceeds are unavailable until settlement"
        );

        let settled_at = poll_at + 150_000;
        let epoch = e.active.as_ref().unwrap().epoch;
        e.evaluate(
            Wake::Read(Ok(recon_reply(epoch, 6.55, [0.0; 2]))),
            &mut rx,
            || settled_at,
        )
        .unwrap();
        assert!(matches!(
            e.write.take().unwrap().await.unwrap(),
            WriteReply::Submit {
                result: Err(Failure::Local),
                ..
            }
        ));
        let a = e.active.as_ref().unwrap();
        let buy = a
            .orders
            .values()
            .find(|o| o.order.side == Side::Buy)
            .unwrap();
        assert_eq!((buy.at, buy.order.role), (settled_at, Role::Snipe));
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn sell_grace_respects_all_safety_gates_and_35s_fatal_boundary() {
        let (audit, cfg, attachment) = fixture(false);
        let mut e = make_engine(&audit, cfg, &attachment, false);
        let t = 15 * SEC;
        e.reconcile_balances(t, 100.0, [5.0, 1.0], vec![]).unwrap();
        for (name, shares, since, retry, ready, fatal) in [
            ("pending buy", [6.0, 1.0], 1_000, 150_000, false, false),
            ("share deficit", [6.0, 0.9], 1_000, 150_000, false, false),
            ("orphan", [6.0, 1.0], 1_000, 150_000, false, false),
            ("verify", [6.0, 1.0], 1_000, 150_000, false, false),
            ("wrong slot", [6.0, 1.0], 1_000, 150_000, false, false),
            ("5s", [6.0, 1.0], 5 * SEC, 150_000, true, false),
            ("after 5s", [6.0, 1.0], 5 * SEC + 1, 500_000, true, false),
            ("10s", [6.0, 1.0], 10 * SEC, 500_000, true, false),
            ("after 10s", [6.0, 1.0], 10 * SEC + 1, 500_000, false, false),
            ("35s", [6.0, 1.0], 35 * SEC, 500_000, false, false),
            ("after 35s", [6.0, 1.0], 35 * SEC + 1, 500_000, false, true),
        ] {
            let a = e.active.as_mut().unwrap();
            a.last_trade = Some(t);
            a.pending_buy_settle = name == "pending buy";
            a.orders.clear();
            a.orphans.clear();
            if name == "verify" {
                a.orders
                    .insert("unknown".into(), Tracked::new(take_profit(), t, 0));
            }
            let orphans = if name == "orphan" {
                vec!["orphan".into()]
            } else {
                vec![]
            };
            e.user_slot = Some(if name == "wrong slot" { 900 } else { 0 });
            let at = t + since;
            e.reconcile_balances(at, 80.0, shares, orphans).unwrap();
            let a = e.active.as_ref().unwrap();
            assert_eq!((a.ready, a.reconcile_at), (ready, at + retry), "{name}");
            assert_eq!(
                (a.inventory.pusd, a.inventory.shares),
                (100.0, [5.0, 1.0]),
                "{name}"
            );
            assert_eq!(e.fatal, fatal.then_some("R6_inventory_mismatch"), "{name}");
        }
        assert_eq!(
            e.tick(t + 35 * SEC + 1).unwrap(),
            Some("R6_inventory_mismatch")
        );
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn insufficient_balance_blocks_live_submits_for_exactly_300ms() {
        let (audit, cfg, attachment) = fixture(false);
        let mut e = make_engine(&audit, cfg, &attachment, false);
        // Allow signing for the tick-path assertion. The test CLOB has no credentials,
        // so its submit returns Failure::Local before touching the network.
        e.creds = Some(Arc::new(Credentials::fixture(0)));
        let start = 10 * SEC;
        let now = start + 5 * SEC;
        e.active.as_mut().unwrap().reconcile_at = start + R6_US;
        for at in (start..=now).step_by(TICK_US as usize) {
            e.active.as_mut().unwrap().poly_at = Some(at);
            e.strategy.deribit(at, 90_000.0, 0.0);
            assert_eq!(e.tick(at).unwrap(), None);
        }
        e.reconcile_balances(now, 100.0, [5.0, 0.0], Vec::new())
            .unwrap();
        for (id, reason, expected_deadline) in [
            ("cross", "post_only_cross", 0),
            ("balance", "insufficient_balance", now + 300_000),
        ] {
            e.active
                .as_mut()
                .unwrap()
                .orders
                .insert(id.into(), Tracked::new(take_profit(), now, 0));
            e.write_reply(
                WriteReply::Submit {
                    id: id.into(),
                    result: Err(Failure::OrderReject(reason)),
                },
                now,
            )
            .unwrap();
            let a = e.active.as_ref().unwrap();
            assert_eq!(a.reject_backoff_until, expected_deadline);
            assert_eq!(a.orders[id].state, Some(State::Unmatched));
            assert!(a.ready);
        }
        e.reconcile_balances(now + 100_000, 100.0, [5.0, 0.0], Vec::new())
            .unwrap();
        assert_eq!(e.tick(now + 299_999).unwrap(), None);
        assert!(e.write.is_none());
        assert_eq!(e.tick(now + 300_000).unwrap(), None);
        let reply = e
            .write
            .take()
            .expect("take-profit submit resumed")
            .await
            .unwrap();
        assert!(matches!(
            reply,
            WriteReply::Submit {
                result: Err(Failure::Local),
                ..
            }
        ));
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    fn reports_for(notifier: &Notifier, interval_sec: u64) -> Reports<'_> {
        Reports {
            notifier,
            started: time::Instant::now(),
            duration_sec: 86_400,
            interval_sec,
            last_digest: 0,
            announced_ready: false,
            fee_slot: None,
            stale_since: None,
            stale_alerted: false,
            closed_activity: Totals::default(),
            start_equity: None,
            last_digest_equity: None,
            last_digest_realized: 0.0,
            last_digest_trades: 0,
            last_digest_volume: 0.0,
            last_digest_fees: 0.0,
        }
    }

    #[tokio::test]
    async fn live_readiness_uses_first_r6_balance_and_reports_orphans_even_without_digests() {
        let (audit, cfg, attachment) = fixture(false);
        let (notifier, listener) = recording_notifier().await;
        let mut e = make_engine(&audit, cfg, &attachment, false);
        e.reports = Some(reports_for(&notifier, 0));
        e.notify_ready();
        assert!(!e.reports.as_ref().unwrap().announced_ready);
        let open = OpenOrder {
            id: "unknown-open-order".into(),
            market: "condition".into(),
            token_id: "11".into(),
            side: Side::Buy,
            original_size: 5.0,
            matched: 0.0,
            price: 0.51,
            state: State::Live,
        };
        e.read_reply(
            ReadReply::Recon {
                slot: 0,
                epoch: 0,
                result: Ok(Reconciliation {
                    pusd: 42.375,
                    balances: [1.0, 0.0],
                    open: vec![open],
                    looked_up: vec![],
                }),
            },
            SEC,
        )
        .unwrap();
        assert!(e.reports.as_ref().unwrap().announced_ready);
        assert_eq!(e.active.as_ref().unwrap().orphans.len(), 1);
        assert!(!e.active.as_ref().unwrap().ready);
        e.notify_ready();
        e.notify_digest();

        let peer = async {
            let (title, orphan) = accepted_message(&listener).await;
            assert_eq!(title, "⚠️【R6发现孤儿挂单】");
            assert!(orphan.contains("1 笔，已加入撤单队列"));
            let (title, ready) = accepted_message(&listener).await;
            assert_eq!(title, "🟢【V4.1微仓实盘已启动】");
            for field in [
                "42.3750",
                "`slot`",
                "86400 秒",
                "base_qty / boost_qty",
                "max_pos",
                "dyn_l1_frac",
                "max_spread_open",
                "daily_loss_limit",
            ] {
                assert!(ready.contains(field));
            }
        };
        tokio::join!(notifier.finish(None), peer);
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn paper_digest_includes_closed_activity_and_current_unfilled_submissions() {
        let (audit, cfg, attachment) = fixture(true);
        let (notifier, listener) = recording_notifier().await;
        let mut e = make_engine(&audit, cfg, &attachment, true);
        e.reports = Some(reports_for(&notifier, 10));
        e.active = None;
        let mut attachment = Arc::new(attachment);
        e.pending_attach = Some(attachment.clone());
        let start = SEC;
        e.apply_attach(start).unwrap();
        e.active.as_mut().unwrap().poly_at = Some(start);
        e.submit(start, order(OrderType::Fak)).unwrap();
        e.paper_fills(start + 180_000).unwrap();
        e.close_market(900 * SEC).unwrap();
        assert!(e.active.is_none());
        let second = Arc::get_mut(&mut attachment).unwrap();
        second.market.slot_s = 900;
        second.market.end_ts_s = 1800;
        second.market.slug = "second-slot".into();
        e.pending_attach = Some(attachment);
        e.apply_attach(901 * SEC).unwrap();
        e.submit(902 * SEC, order(OrderType::Fak)).unwrap();
        e.submit(902 * SEC, order(OrderType::Gtx)).unwrap();
        e.notify_digest(); // Before the first period.
        e.reports.as_mut().unwrap().started -= Duration::from_secs(11);
        e.notify_digest();
        e.notify_digest(); // Still in the same period.

        let peer = async {
            let (title, ready) = accepted_message(&listener).await;
            assert_eq!(title, "🧪【V4.1模拟盘已启动】");
            assert!(ready.contains("100.0000"));
            let (title, digest) = accepted_message(&listener).await;
            assert!(title.starts_with("📊【V4.1小时盈亏】"));
            for expected in [
                "`second-slot`",
                "已完成 15 分钟市场：**1 场**",
                "总成交笔数：1",
                "FAK（发送 / 成交）**：2 / 1",
                "GTX（发送 / 成交）**：1 / 0",
                "2.5500",
                "本小时净盈亏",
                "总权益（MTM）",
                "今日已实现盈亏",
                "风控盈亏",
                "pUSD 余额",
                "Up / Down",
                "deribit_quotes",
                "poly_book_updates",
                "user_updates",
            ] {
                assert!(digest.contains(expected), "missing {expected} in {digest}");
            }
        };
        tokio::join!(notifier.finish(None), peer);
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn risk_notices_follow_fee_pause_feed_grace_and_regime_events() {
        let (audit, mut cfg, attachment) = fixture(true);
        cfg.fee_hard = 0.05;
        let (notifier, listener) = recording_notifier().await;
        let mut e = make_engine(&audit, cfg, &attachment, true);
        e.reports = Some(reports_for(&notifier, 0));
        let start = SEC;
        e.active.as_mut().unwrap().poly_at = Some(start);
        e.submit(start, order(OrderType::Fak)).unwrap();
        e.paper_fills(start + 180_000).unwrap();

        let pause = 5 * SEC;
        for _ in 0..5 {
            e.strategy.observe_http(pause, true, 10.0);
        }
        assert!(e.tick(pause).unwrap().is_none());
        assert!(e.tick(pause + TICK_US).unwrap().is_none()); // R4 starts during grace.
        assert!(!e.reports.as_ref().unwrap().stale_alerted);
        e.reports.as_mut().unwrap().started -= Duration::from_secs(11);
        // Transient stale (< 15s, e.g. rollover) must NOT fire a sustained-outage alert.
        assert!(e.tick(11 * SEC).unwrap().is_none());
        assert!(!e.reports.as_ref().unwrap().stale_alerted);
        // Sustained stale (>= 15s continuous) DOES fire the alert.
        assert!(e.tick(pause + 15 * SEC).unwrap().is_none());
        assert!(e.reports.as_ref().unwrap().stale_alerted);

        for _ in 0..31 {
            e.strategy.close_market(-1.0, 10.0);
        }
        e.close_market(900 * SEC).unwrap();
        assert_eq!(e.strategy.regime_scale, 0.2);

        let peer = async {
            for (expected_title, expected_content) in [
                ("⚠️【R1单场费率硬熔断】", "硬阈值 0.0500 USD"),
                ("⚠️【R5接口延迟/异常暂停】", "R5_http_pause"),
                ("⚠️【行情持续断流】", "R4_stale_both"),
                ("⚠️【Regime仓位档位切换】", "`1.0` → `0.2`"),
            ] {
                let (title, content) = accepted_message(&listener).await;
                assert_eq!(title, expected_title);
                assert!(content.contains(expected_content));
            }
        };
        tokio::join!(notifier.finish(None), peer);
        audit
            .finish(json!({}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[test]
    fn shutdown_notice_distinguishes_clean_exits_and_manual_intervention() {
        let report = |why, clean, fatal| {
            StopReport {
                paper: false,
                why,
                fatal,
                cancel_status: if clean {
                    "acknowledged"
                } else {
                    "not_canceled"
                },
                verified: clean,
                lock_released: clean,
                clean,
                audit_ok: true,
                inventory: Some(Inventory {
                    pusd: 12.75,
                    shares: [2.0, 3.0],
                }),
                unresolved_ioc: (!clean).then_some("unresolved-order"),
                realized: -0.55,
                out_dir: Path::new("/opt/poly_s6/data/micro-live"),
            }
            .message()
        };
        assert_eq!(report("duration", true, None).0, "🏁【V4.1微仓测试完成】");
        for why in ["ctrl_c", "sigterm"] {
            assert_eq!(report(why, true, None).0, "🛑【V4.1安全停机】");
        }
        for why in ["R7_daily_loss", "R8_restricted"] {
            assert_eq!(report(why, true, None).0, "🚨【紧急停机-需人工处理】");
        }
        let (title, body) = report("duration", false, Some("trade_settlement_failed"));
        assert_eq!(title, "🚨【紧急停机-需人工处理】");
        for expected in [
            "`duration`",
            "`trade_settlement_failed`",
            "`not_canceled`",
            "shutdown_orders_verified）**：`false`",
            "lock_released）**：`false`",
            "12.7500",
            "2.0000",
            "3.0000",
            "unresolved-order",
            "-0.5500 USD",
            "/opt/poly_s6/data/.../live_summary.json",
            ".session.lock",
        ] {
            assert!(body.contains(expected), "missing {expected} in {body}");
        }
        let summary = Path::new("/opt/poly_s6/data/micro-live").join("live_summary.json");
        assert!(body.contains(summary.to_string_lossy().as_ref()));
    }

    #[tokio::test]
    async fn paper_fak_uses_hold_and_the_same_fill_ledger() {
        let (audit, cfg, a) = fixture(true);
        let mut e = make_engine(&audit, cfg, &a, true);
        let t = 10 * SEC;
        e.active.as_mut().unwrap().poly_at = Some(t);
        e.submit(t, order(OrderType::Fak)).unwrap();
        e.paper_fills(t + 179_999).unwrap();
        assert!(e.active.as_ref().unwrap().ioc.is_some());
        assert_eq!(e.active.as_ref().unwrap().inventory.shares, [0.0; 2]);
        e.paper_fills(t + 180_000).unwrap();
        let a = e.active.as_ref().unwrap();
        assert!(a.ioc.is_none());
        // Verified live on Polymarket CLOB V2 (pUSD): BUY FAK delivers full 5.0 shares and charges fee in pUSD
        assert_eq!(a.inventory.shares, [5.0, 0.0]);
        assert!((a.stats.volume - 2.55).abs() < 1e-12);
        let (status, _, confirmed) = shutdown_clob(&mut e).await;
        assert_eq!(status, "paper");
        assert!(confirmed.unwrap());
        audit
            .finish(json!({"mode":"paper"}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn delayed_ioc_stays_reserved_until_match_or_two_second_timeout() {
        let (audit, cfg, a) = fixture(false);
        let mut e = make_engine(&audit, cfg, &a, false);
        let t = 10 * SEC;
        let id = format!("0x{}", "12".repeat(32));
        let active = e.active.as_mut().unwrap();
        active.initial = false;
        active.ready = true;
        active
            .orders
            .insert(id.clone(), Tracked::new(order(OrderType::Fak), t, 0));
        active.ioc = Some((id.clone(), t + IOC_US));
        let post = Submitted {
            id: id.clone(),
            state: State::Delayed,
            shares: 0.0,
            quote: 0.0,
        };
        e.write_reply(
            WriteReply::Submit {
                id: id.clone(),
                result: Ok(Timed {
                    value: post,
                    rtt_ms: 30.0,
                }),
            },
            t + 30_000,
        )
        .unwrap();
        assert_eq!(
            e.active.as_ref().unwrap().ioc,
            Some((id.clone(), t + 30_000 + IOC_US))
        );
        // Matches and fills remain guarded against duplicate user/REST evidence.
        e.user_event(
            UserEvent::Order {
                id: id.clone(),
                matched: 2.0,
                state: Some(State::Matched),
            },
            t + 40_000,
        )
        .unwrap();
        e.user_event(
            UserEvent::Trade {
                id: id.clone(),
                trade_id: "id1".into(),
                shares: 2.0,
                price: 0.5,
                failed: false,
            },
            t + 41_000,
        )
        .unwrap();
        assert!(e.active.as_ref().unwrap().ioc.is_none());
        // Verified live on Polymarket CLOB V2 (pUSD): BUY FAK delivers full 2.0 shares; fee charged in pUSD
        assert_eq!(e.active.as_ref().unwrap().inventory.shares, [2.0, 0.0]);
        assert!(!e.active.as_ref().unwrap().ready);
        // On-chain settlement (full 2.0 shares or minor fee rounding) is accepted cleanly
        e.reconcile_balances(t + 4_000_000, 98.975, [2.0, 0.0], Vec::new())
            .unwrap();
        assert_eq!(e.active.as_ref().unwrap().inventory.shares, [2.0, 0.0]);
        assert!(e.active.as_ref().unwrap().ready);

        let id = format!("0x{}", "13".repeat(32));
        let active = e.active.as_mut().unwrap();
        active
            .orders
            .insert(id.clone(), Tracked::new(order(OrderType::Fak), t, 1));
        active.ioc = Some((id, t + IOC_US));
        assert_eq!(e.tick(t + IOC_US).unwrap(), Some("ioc_outcome_unknown"));
        assert!(e.active.as_ref().unwrap().ioc.is_some());
        audit
            .finish(json!({"mode":"live-test"}), Risk::default(), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn r6_updates_actual_balances_and_queues_orphans_without_replaying_matches() {
        let (audit, cfg, a) = fixture(false);
        let mut e = make_engine(&audit, cfg, &a, false);
        let t = 10 * SEC;
        e.reconcile_balances(t, 100.0, [0.0; 2], Vec::new())
            .unwrap();
        let id = format!("0x{}", "11".repeat(32));
        let orphan = format!("0x{}", "22".repeat(32));
        let current = e.active.as_mut().unwrap();
        let mut local = Tracked::new(order(OrderType::Gtx), t, 1);
        local.update(State::Live, 0.0);
        current.orders.insert(id.clone(), local);
        let open = |id: String| OpenOrder {
            id,
            market: "condition".into(),
            token_id: "11".into(),
            side: Side::Buy,
            original_size: 5.0,
            matched: 1.25,
            price: 0.51,
            state: State::Live,
        };
        let r = Reconciliation {
            pusd: 99.37,
            balances: [1.25, 0.0],
            open: vec![open(id), open(orphan.clone())],
            looked_up: vec![],
        };
        e.read_reply(
            ReadReply::Recon {
                slot: 0,
                epoch: 0,
                result: Ok(r),
            },
            t + 100_000,
        )
        .unwrap();
        let current = e.active.as_ref().unwrap();
        assert_eq!(current.orphans.front(), Some(&orphan));
        assert_eq!(current.inventory.shares, [1.25, 0.0]);
        assert_eq!(current.inventory.pusd, 99.37);
        assert!(!current.ready);
        assert_eq!(current.stats.trades, 1);
        let r = Reconciliation {
            pusd: 100.0,
            balances: [0.0; 2],
            open: vec![],
            looked_up: vec![],
        };
        e.read_reply(
            ReadReply::Recon {
                slot: 0,
                epoch: 0,
                result: Ok(r),
            },
            t + 200_000,
        )
        .unwrap();
        assert_eq!(e.active.as_ref().unwrap().inventory.shares, [1.25, 0.0]);
        audit
            .finish(json!({"mode":"live-test"}), Risk::default(), true)
            .await
            .unwrap();
    }
}
