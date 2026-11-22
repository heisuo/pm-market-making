//! Append-only CSV telemetry; disk writes are owned by a blocking worker, not the feed or strategy.
use std::{
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{anyhow, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{sync::mpsc, task::JoinHandle};

use crate::write_json;

#[derive(Serialize)]
pub struct OrderRow<'a> {
    pub ts_us: i64,
    pub mode: &'a str,
    pub slug: &'a str,
    pub order_id: &'a str,
    pub role: &'a str,
    pub token: &'a str,
    pub side: &'a str,
    pub order_type: &'a str,
    pub price: Option<f64>,
    pub req_qty: Option<f64>,
    pub filled_qty: Option<f64>,
    pub status: &'a str,
    pub http_rtt_ms: Option<f64>,
    pub sig_500: Option<f64>,
    pub fair_up: Option<f64>,
    pub up_bid: Option<f64>,
    pub up_ask: Option<f64>,
    pub up_bid_qty: Option<f64>,
    pub up_ask_qty: Option<f64>,
    pub net_pos_after: f64,
    pub pusd_balance: f64,
    pub note: &'a str,
}

const ORDER_COLUMNS: &[&str] = &[
    "ts_us",
    "mode",
    "slug",
    "order_id",
    "role",
    "token",
    "side",
    "order_type",
    "price",
    "req_qty",
    "filled_qty",
    "status",
    "http_rtt_ms",
    "sig_500",
    "fair_up",
    "up_bid",
    "up_ask",
    "up_bid_qty",
    "up_ask_qty",
    "net_pos_after",
    "pusd_balance",
    "note",
];

#[derive(Serialize)]
pub struct MarketRow<'a> {
    pub slot_s: i64,
    pub slug: &'a str,
    pub trades: usize,
    pub fak_sent: usize,
    pub fak_filled: usize,
    pub gtx_sent: usize,
    pub gtx_filled: usize,
    pub traded_usd: f64,
    pub est_fee_usd: f64,
    pub realized_pnl_usd: f64,
    pub end_up_shares: f64,
    pub end_down_shares: f64,
    pub regime_scale: f64,
}

const MARKET_COLUMNS: &[&str] = &[
    "slot_s",
    "slug",
    "trades",
    "fak_sent",
    "fak_filled",
    "gtx_sent",
    "gtx_filled",
    "traded_usd",
    "est_fee_usd",
    "realized_pnl_usd",
    "end_up_shares",
    "end_down_shares",
    "regime_scale",
];

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Risk {
    pub day: i64,
    pub realized: f64,
    pub expiry_cost: f64,
    pub carry: Option<(i64, f64)>,
    pub completed: Vec<(f64, f64)>,
    pub regime_scale: Option<f64>,
}

impl Risk {
    pub fn change_day(&mut self, day: i64) {
        if self.day != day {
            self.day = day;
            self.realized = 0.0;
            self.expiry_cost = 0.0;
        }
    }
    pub fn available_pnl(&self) -> f64 {
        self.realized - self.expiry_cost - self.carry.map_or(0.0, |(_, cost)| cost)
    }
}

enum Row {
    Order(Vec<u8>),
    Market(Vec<u8>),
    Flush,
    Finish {
        summary: Value,
        risk: Risk,
        clean: bool,
    },
}

pub struct Audit {
    tx: mpsc::Sender<Row>,
    worker: JoinHandle<Result<()>>,
}

fn csv(path: &Path, columns: &[&str]) -> Result<File> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(path)?;
    if file.metadata()?.len() == 0 {
        use std::io::Write;
        writeln!(file, "{}", columns.join(","))?;
    }
    Ok(file)
}

impl Audit {
    pub fn start(dir: PathBuf, paper: bool) -> Result<(Self, Risk)> {
        use std::io::{BufWriter, Write};
        fs::create_dir_all(&dir)?;
        let lock = dir.join(".session.lock");
        let risk_path = dir.join(if paper {
            "paper_risk_state.json"
        } else {
            "live_risk_state.json"
        });
        let mut lock_file = OpenOptions::new().write(true).create_new(true).open(&lock)
            .context("existing or inaccessible session lock; verify no engine is running and reconcile the account before reuse")?;
        let init = (|| -> Result<_> {
            writeln!(
                lock_file,
                "pid={} mode={}",
                std::process::id(),
                if paper { "paper" } else { "live" }
            )?;
            lock_file.sync_data()?;
            let risk = match File::open(&risk_path) {
                Ok(f) => {
                    serde_json::from_reader::<_, Risk>(f).context("invalid persisted risk state")?
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Risk::default(),
                Err(e) => return Err(e.into()),
            };
            ensure!(
                risk.completed.len() <= 32
                    && risk.expiry_cost >= 0.0
                    && risk.regime_scale.is_none_or(|s| s == 0.2 || s == 1.0),
                "invalid persisted risk state"
            );
            let orders = csv(&dir.join("live_orders.csv"), ORDER_COLUMNS)?;
            let markets = csv(&dir.join("live_markets.csv"), MARKET_COLUMNS)?;
            Ok((risk, orders, markets))
        })();
        drop(lock_file);
        let (risk, orders, markets) = match init {
            Ok(r) => r,
            Err(e) => {
                let _ = fs::remove_file(lock);
                return Err(e);
            }
        };
        let (tx, mut rx) = mpsc::channel(4096);
        let worker = tokio::task::spawn_blocking(move || {
            let mut orders = BufWriter::with_capacity(64 * 1024, orders);
            let mut markets = BufWriter::with_capacity(16 * 1024, markets);
            while let Some(row) = rx.blocking_recv() {
                match row {
                    Row::Order(b) => orders.write_all(&b)?,
                    Row::Market(b) => markets.write_all(&b)?,
                    Row::Flush => {
                        orders.flush()?;
                        markets.flush()?;
                    }
                    Row::Finish {
                        summary,
                        risk,
                        clean,
                    } => {
                        orders.flush()?;
                        markets.flush()?;
                        orders.get_ref().sync_data()?;
                        markets.get_ref().sync_data()?;
                        let tmp = risk_path.with_extension("json.tmp");
                        write_json(&tmp, &risk)?;
                        OpenOptions::new().write(true).open(&tmp)?.sync_all()?;
                        fs::rename(&tmp, &risk_path)?;
                        write_json(&dir.join("live_summary.json"), &summary)?;
                        if clean {
                            fs::remove_file(lock)?;
                        }
                        return Ok(());
                    }
                }
            }
            Err(anyhow!("audit channel closed before finalization"))
        });
        Ok((Self { tx, worker }, risk))
    }

    fn send(&self, row: Row) -> Result<()> {
        self.tx
            .try_send(row)
            .map_err(|_| anyhow!("telemetry worker unavailable or backlogged"))
    }

    pub fn order(&self, row: OrderRow<'_>) -> Result<()> {
        self.send(Row::Order(encode(row)?))
    }
    pub fn market(&self, row: MarketRow<'_>) -> Result<()> {
        self.send(Row::Market(encode(row)?))
    }
    pub fn flush(&self) -> Result<()> {
        self.send(Row::Flush)
    }

    pub async fn finish(self, summary: Value, risk: Risk, clean: bool) -> Result<()> {
        let delivery = tokio::time::timeout(
            Duration::from_secs(2),
            self.tx.send(Row::Finish {
                summary,
                risk,
                clean,
            }),
        )
        .await;
        drop(self.tx);
        self.worker.await.context("telemetry worker failed")??;
        ensure!(
            matches!(delivery, Ok(Ok(()))),
            "telemetry finalization not delivered"
        );
        Ok(())
    }
}

fn encode(row: impl Serialize) -> Result<Vec<u8>> {
    let mut csv = csv::WriterBuilder::new()
        .has_headers(false)
        .from_writer(vec![]);
    csv.serialize(row)?;
    Ok(csv.into_inner().map_err(|e| e.into_error())?)
}
