//! Dedicated WebSocket tasks; only compact book tops and wallet evidence cross task boundaries.
use std::{
    collections::BTreeMap,
    fmt,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use anyhow::{anyhow, bail, ensure, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
    time,
};
use tokio_tungstenite::{
    connect_async_tls_with_config, tungstenite::Message, MaybeTlsStream, WebSocketStream,
};

use crate::{
    clob_auth::Credentials,
    gamma::Market,
    oms::{number, order_id, State},
    strategy_v41::{Token, Top},
    unix_us,
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const MARKET_WS: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
const USER_WS: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/user";
const DERIBIT: &str = "wss://www.deribit.com/ws/api/v2";
const MARKET_BOOK_RESYNC: Duration = Duration::from_millis(600);
const MARKET_PROBE: Duration = Duration::from_millis(900);

#[derive(Debug)]
struct MarketBookResync;

impl fmt::Display for MarketBookResync {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "market book unready for {}ms; resyncing",
            MARKET_BOOK_RESYNC.as_millis()
        )
    }
}
impl std::error::Error for MarketBookResync {}

#[derive(Clone, Default)]
struct Ladder {
    cents: BTreeMap<i32, f64>,
    fractional: BTreeMap<i32, f64>,
}
impl Ladder {
    fn set(&mut self, px: i32, qty: f64) -> bool {
        let (map, key) = if px % 100 == 0 {
            (&mut self.cents, px / 100)
        } else {
            (&mut self.fractional, px)
        };
        if qty == 0.0 {
            map.remove(&key).is_some()
        } else {
            map.insert(key, qty).is_some()
        }
    }
    fn best(&self, bid: bool) -> Option<(i32, f64)> {
        let best = |map: &BTreeMap<i32, f64>, scale| {
            let r = if bid {
                map.last_key_value()
            } else {
                map.first_key_value()
            };
            r.map(|(&px, &qty)| (px * scale, qty))
        };
        let levels = [best(&self.cents, 100), best(&self.fractional, 1)];
        if bid {
            levels.into_iter().flatten().max_by_key(|(px, _)| *px)
        } else {
            levels.into_iter().flatten().min_by_key(|(px, _)| *px)
        }
    }
    fn prune_above(&mut self, max_px: i32) {
        self.cents.retain(|&k, _| k * 100 <= max_px);
        self.fractional.retain(|&k, _| k <= max_px);
    }
    fn prune_below(&mut self, min_px: i32) {
        self.cents.retain(|&k, _| k * 100 >= min_px);
        self.fractional.retain(|&k, _| k >= min_px);
    }
}

#[derive(Clone, Default)]
pub struct Book {
    bids: Ladder,
    asks: Ladder,
    ts: i64,
    have_snapshot: bool,
    agrees: bool,
    unsupported_grid: bool,
}

pub struct Attachment {
    pub market: Market,
    pub books: [Book; 2],
}
pub type Markets = watch::Receiver<Option<Arc<Attachment>>>;

fn timestamp(v: &Value) -> i64 {
    v.as_i64().or_else(|| v.as_str()?.parse().ok()).unwrap_or(0)
}

fn price(v: &Value) -> Option<i32> {
    let bps = 10_000.0 * number(v)?;
    ((0.0..=10_000.0).contains(&bps) && (bps - bps.round()).abs() < 1e-8)
        .then(|| bps.round() as i32)
}

fn levels(v: &Value) -> Option<Ladder> {
    let mut m = Ladder::default();
    for row in v.as_array()? {
        let p = price(&row["price"])?;
        let q = number(&row["size"])?;
        if !(1..10_000).contains(&p) || (q > 0.0 && m.set(p, q)) {
            return None;
        }
    }
    Some(m)
}

impl Book {
    pub fn from_rest(v: &Value, m: &Market, token: Token) -> Option<Self> {
        let tick = price(&v["tick_size"])?;
        if v["asset_id"] != token_id(m, token)
            || v["market"] != m.condition_id
            || v["neg_risk"].as_bool() != Some(m.neg_risk)
            || tick <= 0
            || 100 % tick != 0
            || !number(&v["min_order_size"]).is_some_and(|q| q > 0.0 && q <= 5.0)
        {
            return None;
        }
        let mut b = Self::default();
        let ts = timestamp(&v["timestamp"]);
        (ts > 0 && b.snapshot(v, ts)).then_some(b)
    }

    fn snapshot(&mut self, v: &Value, ts: i64) -> bool {
        let (Some(bids), Some(asks)) = (levels(&v["bids"]), levels(&v["asks"])) else {
            self.have_snapshot = false;
            return false;
        };
        self.bids = bids;
        self.asks = asks;
        self.ts = ts;
        self.have_snapshot = true;
        self.agrees = true;
        true
    }

    pub fn top(&self) -> Top {
        let exact_bid = self.bids.best(true);
        let exact_ask = self.asks.best(false);
        let bid = exact_bid
            .map(|(p, q)| ((p / 100).min(99), q))
            .filter(|(p, _)| *p >= 1);
        let ask = exact_ask
            .map(|(p, q)| ((p + 99) / 100, q))
            .filter(|(p, _)| *p <= 99);
        Top {
            bid,
            ask,
            exact_bid,
            exact_ask,
        }
    }

    fn bba(&mut self, v: &Value) {
        let parse_bound = |key: &str, sentinel: i32| {
            v.get(key).map(|p| {
                if p.is_null() || p.as_str() == Some("") {
                    Some(sentinel)
                } else {
                    price(p)
                }
            })
        };
        if let Some(Some(bb)) = parse_bound("best_bid", 0) {
            self.bids.prune_above(bb);
        }
        if let Some(Some(ba)) = parse_bound("best_ask", 10_000) {
            self.asks.prune_below(ba);
        }
        let top = self.top();
        self.agrees = [
            ("best_bid", top.exact_bid, 0),
            ("best_ask", top.exact_ask, 10_000),
        ]
        .iter()
        .all(|(key, local, sentinel)| {
            parse_bound(key, *sentinel)
                .is_none_or(|parsed| parsed == Some(local.map_or(*sentinel, |(px, _)| px)))
        });
    }

    fn delta(&mut self, v: &Value) {
        let map = match v["side"].as_str() {
            Some("BUY") => &mut self.bids,
            Some("SELL") => &mut self.asks,
            _ => {
                self.have_snapshot = false;
                return;
            }
        };
        if let Some((p, q)) = price(&v["price"])
            .filter(|p| (1..10_000).contains(p))
            .zip(number(&v["size"]))
        {
            map.set(p, q);
        } else {
            self.have_snapshot = false;
        }
    }

    fn ready(&self) -> bool {
        let t = self.top();
        self.have_snapshot
            && self.agrees
            && !self.unsupported_grid
            && !t
                .exact_bid
                .zip(t.exact_ask)
                .is_some_and(|((b, _), (a, _))| b >= a)
    }
}
pub fn token_id(m: &Market, token: Token) -> &str {
    match token {
        Token::Up => &m.up_token,
        Token::Down => &m.down_token,
    }
}

fn token_of(m: &Market, id: &Value) -> Option<Token> {
    Token::ALL.into_iter().find(|&t| id == token_id(m, t))
}

fn update_books(m: &Market, books: &mut [Book; 2], v: &Value) -> bool {
    if let Some(rows) = v.as_array() {
        return rows
            .iter()
            .fold(false, |any, row| update_books(m, books, row) || any);
    }
    let ts = timestamp(&v["timestamp"]);
    if ts == 0 {
        return false;
    }
    if v["event_type"] == "price_change" {
        let Some(changes) = v["price_changes"].as_array() else {
            return false;
        };
        let mut tops = [None; 2];
        let mut changed = false;
        for row in changes {
            if let Some(i) = token_of(m, &row["asset_id"]).map(|t| t as usize) {
                if ts >= books[i].ts {
                    books[i].delta(row);
                    changed = true;
                    if row.get("best_bid").is_some() || row.get("best_ask").is_some() {
                        tops[i] = Some(row);
                    }
                    books[i].ts = ts;
                }
            }
        }
        for i in 0..2 {
            if let Some(row) = tops[i] {
                books[i].bba(row);
            }
        }
        return changed;
    }
    let Some(t) = token_of(m, &v["asset_id"]) else {
        return false;
    };
    let b = &mut books[t as usize];
    if ts < b.ts {
        return false;
    }
    match v["event_type"].as_str() {
        Some("book") => {
            b.snapshot(v, ts);
        }
        Some("best_bid_ask") => {
            if v.get("best_bid").is_none() || v.get("best_ask").is_none() {
                return false;
            }
            b.bba(v);
        }
        Some("tick_size_change") => {
            b.unsupported_grid = !price(&v["new_tick_size"]).is_some_and(|t| t > 0 && 100 % t == 0);
        }
        _ => return false,
    }
    true
}

#[derive(Debug)]
pub enum UserEvent {
    Order {
        id: String,
        matched: f64,
        state: Option<State>,
    },
    Trade {
        id: String,
        trade_id: String,
        shares: f64,
        price: f64,
        failed: bool,
    },
}

fn user_event(v: &Value, f: &mut impl FnMut(UserEvent)) {
    if let Some(rows) = v.as_array() {
        for row in rows {
            user_event(row, f);
        }
        return;
    }
    let id = |v: &Value| v.as_str().and_then(order_id);
    match v["event_type"].as_str() {
        Some("order") => {
            if let Some((id, matched)) = id(&v["id"]).zip(number(&v["size_matched"])) {
                f(UserEvent::Order {
                    id,
                    matched,
                    state: State::from_user(v),
                });
            }
        }
        Some("trade") => {
            // Trade lifecycle notifications repeat the same id from MATCHED to CONFIRMED.
            let Some(state @ ("MATCHED" | "MINED" | "CONFIRMED" | "FAILED")) = v["status"].as_str()
            else {
                return;
            };
            let Some(key) = v["id"].as_str().filter(|s| !s.is_empty() && s.len() <= 128) else {
                return;
            };
            let mut emit = |key_order: &Value, q: &Value, p: &Value| {
                if let Some(((id, shares), price)) = id(key_order).zip(number(q)).zip(number(p)) {
                    if shares > 0.0 && 0.0 < price && price < 1.0 {
                        f(UserEvent::Trade {
                            id,
                            trade_id: key.to_owned(),
                            shares,
                            price,
                            failed: state == "FAILED",
                        });
                    }
                }
            };
            emit(&v["taker_order_id"], &v["size"], &v["price"]);
            if let Some(rows) = v["maker_orders"].as_array() {
                for row in rows {
                    emit(&row["order_id"], &row["matched_amount"], &row["price"]);
                }
            }
        }
        _ => {}
    }
}

#[derive(Clone, Copy)]
pub enum Lane {
    Deribit,
    Market,
    User,
}

pub enum Event {
    Deribit {
        at: i64,
        mid: f64,
        imbalance: f64,
    },
    DeribitAlive {
        at: i64,
    },
    Poly {
        at: i64,
        slot: i64,
        top: [Top; 2],
        ready: bool,
    },
    PolyAlive {
        at: i64,
        slot: i64,
    },
    User(UserEvent),
    UserOnline(i64, i64),
    Offline(Lane, i64),
    Restricted,
}

#[derive(Clone)]
pub struct FeedTx {
    pub data: mpsc::Sender<Event>,
    pub control: mpsc::UnboundedSender<Event>,
    pub restricted: Arc<AtomicBool>,
}

impl FeedTx {
    fn restrict(&self) {
        self.restricted.store(true, Ordering::Release);
        let _ = self.control.send(Event::Restricted);
    }

    fn emit(&self, e: Event) -> Result<()> {
        // A lost delta/fill is a disconnect, never a silent drop followed by trading.
        self.data
            .try_send(e)
            .map_err(|_| anyhow!("feed queue unavailable"))
    }
}

async fn socket(url: &str, lane: Lane, tx: &FeedTx) -> Result<Socket> {
    let conn = time::timeout(
        Duration::from_secs(8),
        connect_async_tls_with_config(url, None, true, None),
    )
    .await?;
    match conn {
        Ok((s, _)) => Ok(s),
        Err(tokio_tungstenite::tungstenite::Error::Http(r))
            if matches!(lane, Lane::User | Lane::Market) && r.status().as_u16() == 403 =>
        {
            tx.restrict();
            bail!("CLOB WebSocket restricted");
        }
        Err(_) => bail!("WebSocket connect failed"),
    }
}

async fn text(socket: &mut Socket, payload: String) -> Result<()> {
    time::timeout(
        Duration::from_secs(3),
        socket.send(Message::Text(payload.into())),
    )
    .await?
    .map_err(|_| anyhow!("WebSocket write failed"))
}

async fn read(
    socket: &mut Socket,
    frame: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
) -> Result<Option<Value>> {
    match frame
        .ok_or_else(|| anyhow!("stream ended"))?
        .map_err(|_| anyhow!("WebSocket read failed"))?
    {
        Message::Text(s) if s.as_str() == "PONG" || s.as_str() == "pong" => Ok(None),
        Message::Text(s) => Ok(serde_json::from_str(&s).ok()),
        Message::Binary(b) => Ok(serde_json::from_slice(&b).ok()),
        Message::Ping(_) => {
            time::timeout(Duration::from_secs(3), socket.flush()).await??;
            Ok(None)
        }
        Message::Close(_) => bail!("stream closed"),
        _ => Ok(None),
    }
}

async fn deribit(tx: &FeedTx) -> Result<()> {
    let mut s = socket(DERIBIT, Lane::Deribit, tx).await?;
    for (id, method, params) in [
        (
            1,
            "public/subscribe",
            json!({"channels":["quote.BTC-PERPETUAL"]}),
        ),
        (99, "public/set_heartbeat", json!({"interval":15})),
    ] {
        text(
            &mut s,
            json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}).to_string(),
        )
        .await?;
    }
    let mut probe = time::interval(Duration::from_millis(1_500));
    probe.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut last_rx = Instant::now();
    loop {
        let frame = tokio::select! {
            _ = probe.tick() => {
                if last_rx.elapsed() >= Duration::from_millis(1_200) {
                    text(
                        &mut s,
                        json!({"jsonrpc":"2.0","id":101,"method":"public/test","params":{}}).to_string(),
                    )
                    .await?;
                }
                if last_rx.elapsed() >= Duration::from_secs(10) {
                    bail!("Deribit stream silent for 10s");
                }
                continue;
            }
            f = time::timeout(Duration::from_secs(15), s.next()) => f?,
        };
        let at = unix_us();
        last_rx = Instant::now();
        let Some(v) = read(&mut s, frame).await? else {
            continue;
        };
        ensure!(v.get("error").is_none(), "Deribit rejected subscription");
        if v["id"] == 101 && v.get("result").is_some() {
            tx.emit(Event::DeribitAlive { at })?;
            continue;
        }
        if v["method"] == "heartbeat" && v["params"]["type"] == "test_request" {
            text(
                &mut s,
                json!({"jsonrpc":"2.0","id":100,"method":"public/test","params":{}}).to_string(),
            )
            .await?;
        }
        if v["method"] == "subscription" && v["params"]["channel"] == "quote.BTC-PERPETUAL" {
            let d = &v["params"]["data"];
            let (Some(b), Some(a), Some(bq), Some(aq)) = (
                number(&d["best_bid_price"]),
                number(&d["best_ask_price"]),
                number(&d["best_bid_amount"]),
                number(&d["best_ask_amount"]),
            ) else {
                continue;
            };
            if b > 0.0 && b <= a {
                let imbalance = if bq + aq > 0.0 {
                    (bq - aq) / (bq + aq)
                } else {
                    0.0
                };
                tx.emit(Event::Deribit {
                    at,
                    mid: (b + a) * 0.5,
                    imbalance,
                })?;
            }
        }
    }
}

fn subscribed(m: &Market, user: bool) -> Value {
    if user {
        json!([m.condition_id])
    } else {
        json!([m.up_token, m.down_token])
    }
}

async fn poly(
    tx: &FeedTx,
    markets: &mut Markets,
    creds: Option<&Credentials>,
    initial: Arc<Attachment>,
    use_seed: bool,
) -> Result<()> {
    let user = creds.is_some();
    let lane = if user { Lane::User } else { Lane::Market };
    let s = socket(if user { USER_WS } else { MARKET_WS }, lane, tx).await?;
    poly_connected(s, tx, markets, creds, initial, use_seed).await
}

async fn poly_connected(
    mut s: Socket,
    tx: &FeedTx,
    markets: &mut Markets,
    creds: Option<&Credentials>,
    initial: Arc<Attachment>,
    use_seed: bool,
) -> Result<()> {
    let user = creds.is_some();
    let mut confirmed_slot = None;
    if let Some(c) = creds {
        text(
            &mut s,
            c.user_subscription(&initial.market.condition_id)
                .to_string(),
        )
        .await?;
        text(&mut s, "PING".into()).await?;
    } else {
        text(
            &mut s,
            json!({"type":"market","assets_ids":subscribed(&initial.market,false),
            "custom_feature_enabled":true})
            .to_string(),
        )
        .await?;
    }
    let mut active = initial;
    let mut books = if use_seed {
        active.books.clone()
    } else {
        std::array::from_fn(|_| Book::default())
    };
    let ping_period = if user {
        Duration::from_secs(10)
    } else {
        MARKET_PROBE
    };
    let ping = time::sleep(ping_period);
    tokio::pin!(ping);
    let mut unready_since = None;
    let idle = time::sleep(Duration::from_secs(35));
    tokio::pin!(idle);
    loop {
        tokio::select! {
            update = markets.changed() => {
                update?;
                let next = markets.borrow_and_update().clone();
                if let Some(next) = next.filter(|m| m.market.slot_s != active.market.slot_s) {
                    let list = if user { "markets" } else { "assets_ids" };
                    text(&mut s,json!({"operation":"subscribe",(list):subscribed(&next.market,user),
                        "custom_feature_enabled":true}).to_string()).await?;
                    text(&mut s,json!({"operation":"unsubscribe",(list):subscribed(&active.market,user)}).to_string()).await?;
                    active = next;
                    books = active.books.clone();
                    unready_since = None;
                    if user {
                        text(&mut s,"PING".into()).await?;
                    } else {
                        ping.as_mut().reset(time::Instant::now() + MARKET_PROBE);
                    }
                }
            }
            _ = &mut ping => {
                // Polymarket /ws/market and /ws/user both accept plain text PING -> PONG.
                text(&mut s,"PING".into()).await?;
                ping.as_mut().reset(time::Instant::now() + ping_period);
            }
            _ = &mut idle => bail!("stream idle"),
            _ = async {
                if let Some(since) = unready_since {
                    time::sleep_until(since + MARKET_BOOK_RESYNC).await;
                }
            }, if unready_since.is_some() => return Err(MarketBookResync.into()),
            frame = s.next() => {
                let at = unix_us();
                idle.as_mut().reset(time::Instant::now()+Duration::from_secs(35));
                let pong = matches!(&frame,Some(Ok(Message::Text(msg))) if msg.eq_ignore_ascii_case("PONG"));
                if pong {
                    if user {
                        if confirmed_slot != Some(active.market.slot_s) {
                            confirmed_slot = Some(active.market.slot_s);
                            tx.emit(Event::UserOnline(active.market.slot_s,at))?;
                        }
                    } else {
                        ping.as_mut().reset(time::Instant::now() + MARKET_PROBE);
                        if books.iter().all(Book::ready) {
                            tx.emit(Event::PolyAlive { at, slot: active.market.slot_s })?;
                        }
                    }
                    continue;
                }
                let Some(v) = read(&mut s,frame).await? else { continue; };
                if user {
                    if let Some(e) = v.get("error") {
                        if crate::oms::restricted_message(e) { tx.restrict(); }
                        bail!("user feed subscription failed");
                    }
                    let mut outcome = Ok(());
                    user_event(&v,&mut |e| {
                        if confirmed_slot != Some(active.market.slot_s) {
                            confirmed_slot = Some(active.market.slot_s);
                            outcome = tx.emit(Event::UserOnline(active.market.slot_s,at));
                        }
                        if outcome.is_ok() { outcome = tx.emit(Event::User(e)); }
                    });
                    outcome?;
                } else if update_books(&active.market,&mut books,&v) {
                    let ready = books.iter().all(Book::ready);
                    if ready {
                        unready_since = None;
                        ping.as_mut().reset(time::Instant::now() + MARKET_PROBE);
                    } else {
                        unready_since.get_or_insert_with(time::Instant::now);
                    }
                    tx.emit(Event::Poly { at, slot: active.market.slot_s,
                        top: [books[0].top(),books[1].top()], ready })?;
                }
            }
        }
    }
}

pub async fn run(lane: Lane, tx: FeedTx, mut markets: Markets, creds: Option<Arc<Credentials>>) {
    let mut backoff = Duration::from_millis(250);
    let mut connected_slot = None;
    loop {
        let started = Instant::now();
        let result = match lane {
            Lane::Deribit => deribit(&tx).await,
            Lane::Market | Lane::User => {
                let current = markets.borrow_and_update().clone();
                let Some(m) = current else {
                    if markets.changed().await.is_err() {
                        return;
                    }
                    continue;
                };
                let seed = connected_slot != Some(m.market.slot_s);
                connected_slot = Some(m.market.slot_s);
                poly(&tx, &mut markets, creds.as_deref(), m, seed).await
            }
        };
        let Err(error) = result else { return };
        if tx.restricted.load(Ordering::Acquire) {
            return;
        }
        if started.elapsed() > Duration::from_secs(5) {
            backoff = Duration::from_millis(250);
        }
        if error.is::<MarketBookResync>() {
            // Reconnect immediately but let the last good book age normally under R4.
            // Socket failures still use the Offline event and normal reconnect backoff.
            continue;
        }
        if tx.control.send(Event::Offline(lane, unix_us())).is_err() {
            return;
        }
        time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(15));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gamma::Kind;

    fn market() -> Market {
        Market {
            kind: Kind::Btc15m,
            slot_s: 0,
            slug: "btc-updown-15m-0".into(),
            condition_id: "cond".into(),
            up_token: "11".into(),
            down_token: "22".into(),
            neg_risk: false,
            tick_size: 0.01,
            min_size: 5.0,
            end_ts_s: 900,
        }
    }

    fn seed(id: &str) -> Value {
        json!({"market":"cond","asset_id":id,"neg_risk":false,"tick_size":"0.01",
            "min_order_size":"5","timestamp":"100","bids":[{"price":"0.48","size":"12.41"},{"price":"0.46","size":"31"}],
            "asks":[{"price":"0.50","size":"29.1"},{"price":"0.51","size":"100"}]})
    }

    #[test]
    fn both_books_seed_apply_absolute_depth_and_fail_closed_on_unknown_bba() {
        let m = market();
        let mut books = [
            Book::from_rest(&seed("11"), &m, Token::Up).unwrap(),
            Book::from_rest(&seed("22"), &m, Token::Down).unwrap(),
        ];
        assert!(Book::from_rest(&seed("22"), &m, Token::Up).is_none());
        let initial = books[0].top();
        assert_eq!(initial.ask, Some((50, 29.1)));
        assert!(update_books(
            &m,
            &mut books,
            &json!({"event_type":"price_change","timestamp":"105","price_changes":[
            {"asset_id":"11","side":"BUY","price":"0.48","size":"0","best_bid":"0.46","best_ask":"0.50"},
            {"asset_id":"22","side":"SELL","price":"0.50","size":"4.75","best_bid":"0.48","best_ask":"0.50"},
            {"asset_id":"old","side":"SELL","price":"0.50","size":"899999"}]})
        ));
        assert_eq!(books[0].top().bid, Some((46, 31.0)));
        assert_eq!(books[1].top().ask, Some((50, 4.75)));
        assert!(books.iter().all(Book::ready));
        assert!(!update_books(
            &m,
            &mut books,
            &json!({"event_type":"best_bid_ask","asset_id":"11","timestamp":"101",
            "best_bid":"0.48","best_ask":"0.50"})
        ));
        assert!(update_books(
            &m,
            &mut books,
            &json!({"event_type":"best_bid_ask","asset_id":"11","timestamp":"106",
            "best_bid":"0.49","best_ask":"0.50"})
        ));
        assert!(!books[0].ready());
        assert_eq!(books[0].top().bid, Some((46, 31.0)));
        // A depth update still applies despite the newer BBA.
        assert!(update_books(
            &m,
            &mut books,
            &json!({"event_type":"price_change","timestamp":"105","price_changes":[
            {"asset_id":"11","side":"BUY","price":"0.49","size":"14.56","best_bid":"0.49","best_ask":"0.50"}]})
        ));
        assert!(books[0].ready());
        assert_eq!(books[0].top().bid, Some((49, 14.56)));
    }

    #[test]
    fn fractional_l1_retains_depth_and_uses_safe_cent_limits() {
        let m = market();
        let mut books: [Book; 2] = Default::default();
        let u = json!({"event_type":"book","asset_id":"11","timestamp":"110",
            "bids":[{"price":"0.978","size":"8.125"},{"price":"0.97","size":"3"}],
            "asks":[{"price":"0.981","size":"10.25"},{"price":"0.99","size":"30"}]});
        let d = json!({"event_type":"book","asset_id":"22","timestamp":"110","bids":[],"asks":[]});
        assert!(update_books(&m, &mut books, &json!([u, d])));
        let top = books[0].top();
        assert_eq!(top.bid, Some((97, 8.125)));
        assert_eq!(top.ask, Some((99, 10.25)));
        assert_eq!(top.l1(), (Some((0.978, 8.125)), Some((0.981, 10.25))));
        assert!(books.iter().all(Book::ready));
    }

    #[test]
    fn user_order_and_trade_emit_valid_numeric_evidence_only() {
        let taker = format!("0x{}", "11".repeat(32));
        let maker = format!("0x{}", "22".repeat(32));
        let v = json!([
            {"event_type":"order","id":maker,"size_matched":"2.35","type":"CANCELLATION","status":"LIVE"},
            {"event_type":"trade","id":"trade-1","taker_order_id":taker,"status":"MATCHED","size":"5",
                "price":"0.52","maker_orders":[{"order_id":maker,"matched_amount":"2.35","price":"0.52"}]},
            {"event_type":"trade","id":"trade-1","taker_order_id":taker,"status":"FAILED","size":"5","price":"0.52"},
            {"event_type":"order","id":"../invalid","size_matched":"5","status":"MATCHED"}
        ]);
        let mut rows = vec![];
        user_event(&v, &mut |e| rows.push(e));
        assert_eq!(rows.len(), 4);
        assert!(
            matches!(&rows[0],UserEvent::Order{id,matched:2.35,state:Some(State::Canceled)} if id==&maker)
        );
        assert!(
            matches!(&rows[1],UserEvent::Trade{id,trade_id,shares:5.0,failed:false,..} if id==&taker && trade_id=="trade-1")
        );
        assert!(matches!(&rows[2],UserEvent::Trade{id,shares:2.35,failed:false,..} if id==&maker));
        assert!(matches!(&rows[3], UserEvent::Trade { failed: true, .. }));
    }

    async fn heartbeat_socket(
        books: [Book; 2],
        creds: Option<Credentials>,
    ) -> (
        WebSocketStream<TcpStream>,
        mpsc::Receiver<Event>,
        watch::Sender<Option<Arc<Attachment>>>,
        tokio::task::JoinHandle<Result<()>>,
    ) {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let (peer, conn) = tokio::join!(
            async {
                let (tcp, _) = listener.accept().await.unwrap();
                tokio_tungstenite::accept_async(tcp).await.unwrap()
            },
            connect_async_tls_with_config(format!("ws://{addr}"), None, true, None)
        );
        let (socket, _) = conn.unwrap();
        let first = Arc::new(Attachment {
            market: market(),
            books,
        });
        let (data, rx) = mpsc::channel(16);
        let (control, _ctrl) = mpsc::unbounded_channel();
        let tx = FeedTx {
            data,
            control,
            restricted: Arc::default(),
        };
        let (desired, mut watch) = watch::channel(Some(first.clone()));
        let reader = tokio::spawn(async move {
            poly_connected(socket, &tx, &mut watch, creds.as_ref(), first, true).await
        });
        (peer, rx, desired, reader)
    }

    #[tokio::test]
    async fn quiet_market_sends_plain_text_probe_and_ready_books_emit_poly_alive() {
        time::timeout(Duration::from_secs(4), async {
            let m = market();
            let books = Token::ALL.map(|t| Book::from_rest(&seed(token_id(&m, t)), &m, t).unwrap());
            let start = time::Instant::now();
            let (mut peer, mut rx, _desired, reader) = heartbeat_socket(books, None).await;
            let sub: Value =
                serde_json::from_slice(&peer.next().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(sub["assets_ids"], json!(["11", "22"]));
            // A batched book frame suppresses the first scheduled silence probe.
            let frame = json!([{"event_type":"best_bid_ask","asset_id":"11","timestamp":"101",
                "best_bid":"0.48","best_ask":"0.50"}]);
            time::sleep(Duration::from_millis(650)).await;
            peer.send(Message::Text(frame.to_string().into()))
                .await
                .unwrap();
            assert!(matches!(
                rx.recv().await,
                Some(Event::Poly { ready: true, .. })
            ));
            assert!(time::timeout(Duration::from_millis(500), peer.next())
                .await
                .is_err());
            assert_eq!(
                peer.next().await.unwrap().unwrap(),
                Message::Text("PING".into())
            );
            assert!(start.elapsed() >= Duration::from_millis(900));
            assert!(
                rx.try_recv().is_err(),
                "PING alone must not refresh freshness"
            );
            time::sleep(Duration::from_millis(550)).await;
            peer.send(Message::Text("PONG".into())).await.unwrap();
            assert!(matches!(rx.recv().await, Some(Event::PolyAlive { at, slot: 0 }) if at > 0));
            assert!(time::timeout(Duration::from_millis(500), peer.next())
                .await
                .is_err());
            peer.close(None).await.unwrap();
            assert!(reader.await.unwrap().is_err());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn market_pong_does_not_certify_any_unready_book() {
        time::timeout(Duration::from_secs(4), async {
            let m = market();
            let up = Book::from_rest(&seed("11"), &m, Token::Up).unwrap();
            let down = Book::from_rest(&seed("22"), &m, Token::Down).unwrap();
            let mut crossed = down.clone();
            crossed.bids.set(5_000, 10.0);
            for invalid in [
                Book::default(),
                Book {
                    agrees: false,
                    ..down.clone()
                },
                Book {
                    unsupported_grid: true,
                    ..down.clone()
                },
                crossed,
            ] {
                let (mut peer, mut rx, _desired, reader) =
                    heartbeat_socket([up.clone(), invalid], None).await;
                peer.next().await.unwrap().unwrap(); // subscription
                peer.send(Message::Text("PONG".into())).await.unwrap();
                // In-order barrier: if the invalid PONG emitted anything, it would arrive first.
                let mut update = seed("11");
                update["event_type"] = json!("book");
                peer.send(Message::Text(update.to_string().into()))
                    .await
                    .unwrap();
                assert!(matches!(
                    rx.recv().await,
                    Some(Event::Poly { ready: false, .. })
                ));
                peer.close(None).await.unwrap();
                assert!(reader.await.unwrap().is_err());
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn user_pong_confirms_subscription_without_market_heartbeat_or_900ms_probe() {
        time::timeout(Duration::from_secs(4), async {
            let m = market();
            let books = Token::ALL.map(|t| Book::from_rest(&seed(token_id(&m, t)), &m, t).unwrap());
            let (mut peer, mut rx, _desired, reader) =
                heartbeat_socket(books, Some(Credentials::fixture(3))).await;
            let sub: Value =
                serde_json::from_slice(&peer.next().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(sub["markets"], json!(["cond"]));
            assert_eq!(
                peer.next().await.unwrap().unwrap(),
                Message::Text("PING".into())
            );
            peer.send(Message::Text("PONG".into())).await.unwrap();
            assert!(matches!(rx.recv().await, Some(Event::UserOnline(0, _))));
            assert!(time::timeout(Duration::from_millis(1_100), peer.next())
                .await
                .is_err());
            assert!(rx.try_recv().is_err());
            peer.close(None).await.unwrap();
            assert!(reader.await.unwrap().is_err());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn market_socket_resyncs_after_600ms_even_without_another_delta() {
        time::timeout(Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut sock = tokio_tungstenite::accept_async(tcp).await.unwrap();
                sock.next().await.unwrap().unwrap(); // subscribe
                let mismatch = json!({"event_type":"best_bid_ask","asset_id":"11","timestamp":"101",
                    "best_bid":"0.49","best_ask":"0.50"});
                let sent_at = time::Instant::now();
                sock.send(Message::Text(mismatch.to_string().into()))
                    .await
                    .unwrap();
                // Stay connected without sending any more book frames.
                let _ = sock.next().await;
                sent_at
            });
            let (socket, _) =
                connect_async_tls_with_config(format!("ws://{addr}"), None, true, None)
                    .await
                    .unwrap();
            let m = market();
            let first = Arc::new(Attachment {
                books: [
                    Book::from_rest(&seed("11"), &m, Token::Up).unwrap(),
                    Book::from_rest(&seed("22"), &m, Token::Down).unwrap(),
                ],
                market: m,
            });
            let (data, mut rx) = mpsc::channel(16);
            let (control, _ctrl) = mpsc::unbounded_channel();
            let tx = FeedTx {
                data,
                control,
                restricted: Arc::default(),
            };
            let (_desired, mut watch) = watch::channel(Some(first.clone()));
            let reader = tokio::spawn(async move {
                poly_connected(socket, &tx, &mut watch, None, first, true).await
            });
            assert!(matches!(
                rx.recv().await,
                Some(Event::Poly { ready: false, .. })
            ));
            let err = time::timeout(Duration::from_secs(2), reader)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            let resync_at = time::Instant::now();
            assert!(err.is::<MarketBookResync>());
            assert!(resync_at - peer.await.unwrap() >= Duration::from_millis(600));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn market_socket_rolls_both_tokens_to_new_slot_on_one_connection() {
        time::timeout(Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut sock = tokio_tungstenite::accept_async(tcp).await.unwrap();
                let parse = |v: Message| serde_json::from_slice::<Value>(&v.into_data()).unwrap();
                let first = parse(sock.next().await.unwrap().unwrap());
                assert_eq!(first["assets_ids"], json!(["11", "22"]));
                let event = |ids: [&str; 2]| {
                    json!(ids.map(|id| json!({"event_type":"book",
                    "asset_id":id,"timestamp":"101","bids":[{"price":"0.48","size":"13.5"}],
                    "asks":[{"price":"0.51","size":"28.1"}]})))
                };
                sock.send(Message::Text(event(["11", "22"]).to_string().into()))
                    .await
                    .unwrap();
                let add = parse(sock.next().await.unwrap().unwrap());
                let remove = parse(sock.next().await.unwrap().unwrap());
                assert_eq!(add["operation"], "subscribe");
                assert_eq!(add["assets_ids"], json!(["33", "44"]));
                assert_eq!(remove["operation"], "unsubscribe");
                assert_eq!(remove["assets_ids"], json!(["11", "22"]));
                // An in-flight event from the old slot must not taint the new books.
                sock.send(Message::Text(event(["11", "22"]).to_string().into()))
                    .await
                    .unwrap();
                sock.send(Message::Text(event(["33", "44"]).to_string().into()))
                    .await
                    .unwrap();
            });
            let (socket, _) =
                connect_async_tls_with_config(format!("ws://{addr}"), None, true, None)
                    .await
                    .unwrap();
            let m = market();
            let first = Arc::new(Attachment {
                market: m.clone(),
                books: Default::default(),
            });
            let next = Arc::new(Attachment {
                market: Market {
                    slot_s: 900,
                    end_ts_s: 1800,
                    up_token: "33".into(),
                    down_token: "44".into(),
                    ..m
                },
                books: Default::default(),
            });
            let (data, mut rx) = mpsc::channel(16);
            let (control, _ctrl) = mpsc::unbounded_channel();
            let tx = FeedTx {
                data,
                control,
                restricted: Arc::default(),
            };
            let (desired, mut watch) = watch::channel(Some(first.clone()));
            let reader = tokio::spawn(async move {
                poly_connected(socket, &tx, &mut watch, None, first, true).await
            });
            assert!(matches!(
                rx.recv().await,
                Some(Event::Poly {
                    slot: 0,
                    ready: true,
                    ..
                })
            ));
            desired.send_replace(Some(next));
            assert!(
                matches!(rx.recv().await,Some(Event::Poly{slot:900,ready:true,top,..})
                if top[0].bid==Some((48,13.5)) && top[1].ask==Some((51,28.1)))
            );
            peer.await.unwrap();
            let err = reader.await.unwrap().unwrap_err();
            assert!(!err.is::<MarketBookResync>());
        })
        .await
        .unwrap();
    }
}
