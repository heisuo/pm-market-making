use std::{
    cmp::Ordering,
    collections::{BTreeMap, BinaryHeap, HashMap, VecDeque},
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use anyhow::{anyhow, bail, ensure, Context, Result};
use chrono::DateTime;
use clap::{ArgAction, Args as ClapArgs};
use futures_util::{future::join_all, SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
    task::JoinSet,
    time::{self, MissedTickBehavior},
};
use tokio_tungstenite::{
    connect_async_tls_with_config, tungstenite::Message, MaybeTlsStream, WebSocketStream,
};

use crate::{
    gamma::{self, Kind, Market},
    http_client,
    shadow_v41::{Engine, Jump, Reference, Signal, JUMP_FOLLOW_US, MARKOUT_MS},
    stats, unix_us, write_json,
};

const SEC: i64 = 1_000_000;
const CAPACITY: usize = 16_384;
const REORDER_US: i64 = 25_000;
const IDLE: Duration = Duration::from_secs(45);
const POLY_WS: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

#[derive(ClapArgs)]
pub struct Args {
    #[arg(long, default_value_t = 1_800)]
    duration_sec: u64,
    #[arg(long, default_value = "./probe_out")]
    out_dir: PathBuf,
    /// Save raw ticks. Use --record-ticks=false to omit ticks.csv.
    #[arg(long, default_value_t = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    record_ticks: bool,
    /// Subscribe to all five markets. Use --stress-markets=false for BTC 15m only.
    #[arg(long, default_value_t = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    stress_markets: bool,
}

#[derive(Clone, Copy)]
struct Clock {
    start: Instant,
    epoch_us: i64,
}

impl Clock {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            epoch_us: unix_us(),
        }
    }
    fn now(self) -> i64 {
        self.epoch_us
            .saturating_add(self.start.elapsed().as_micros() as i64)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Feed {
    Deribit,
    Coinbase,
    Spot,
    FuturesBook,
    FuturesTrade,
    Poly,
}

impl Feed {
    const ALL: [Self; 6] = [
        Self::Deribit,
        Self::Coinbase,
        Self::Spot,
        Self::FuturesBook,
        Self::FuturesTrade,
        Self::Poly,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Deribit => "deribit",
            Self::Coinbase => "coinbase",
            Self::Spot => "binance_spot",
            Self::FuturesBook => "binance_futures_public",
            Self::FuturesTrade => "binance_futures_market",
            Self::Poly => "polymarket",
        }
    }

    fn addr(self) -> &'static str {
        match self {
            Self::Deribit => "wss://www.deribit.com/ws/api/v2",
            Self::Coinbase => "wss://ws-feed.exchange.coinbase.com",
            Self::Spot => {
                "wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker/btcusdt@aggTrade"
            }
            Self::FuturesBook => {
                "wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker"
            }
            Self::FuturesTrade => {
                "wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade"
            }
            Self::Poly => POLY_WS,
        }
    }

    fn reference(self) -> Option<Reference> {
        match self {
            Self::Deribit => Some(Reference::Deribit),
            Self::Coinbase => Some(Reference::Coinbase),
            Self::Spot => Some(Reference::BinanceSpot),
            Self::FuturesBook => Some(Reference::BinanceFutures),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Venue {
    DeribitQuote,
    DeribitTrade,
    CoinbaseTicker,
    BinanceSpotBbo,
    BinanceSpotTrade,
    BinanceFutBbo,
    BinanceFutTrade,
    PolyBba,
    PolyPc,
    PolyBook,
    PolyTrade,
}

impl Venue {
    const ALL: [Self; 11] = [
        Self::DeribitQuote,
        Self::DeribitTrade,
        Self::CoinbaseTicker,
        Self::BinanceSpotBbo,
        Self::BinanceSpotTrade,
        Self::BinanceFutBbo,
        Self::BinanceFutTrade,
        Self::PolyBba,
        Self::PolyPc,
        Self::PolyBook,
        Self::PolyTrade,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::DeribitQuote => "deribit_quote",
            Self::DeribitTrade => "deribit_trade",
            Self::CoinbaseTicker => "coinbase_ticker",
            Self::BinanceSpotBbo => "binance_spot_bbo",
            Self::BinanceSpotTrade => "binance_spot_trade",
            Self::BinanceFutBbo => "binance_fut_bbo",
            Self::BinanceFutTrade => "binance_fut_trade",
            Self::PolyBba => "poly_bba",
            Self::PolyPc => "poly_pc",
            Self::PolyBook => "poly_book",
            Self::PolyTrade => "poly_trade",
        }
    }

    fn feed(self) -> Feed {
        match self {
            Self::DeribitQuote | Self::DeribitTrade => Feed::Deribit,
            Self::CoinbaseTicker => Feed::Coinbase,
            Self::BinanceSpotBbo | Self::BinanceSpotTrade => Feed::Spot,
            Self::BinanceFutBbo => Feed::FuturesBook,
            Self::BinanceFutTrade => Feed::FuturesTrade,
            _ => Feed::Poly,
        }
    }

    fn reference(self) -> Option<Reference> {
        match self {
            Self::DeribitQuote
            | Self::CoinbaseTicker
            | Self::BinanceSpotBbo
            | Self::BinanceFutBbo => self.feed().reference(),
            _ => None,
        }
    }
}

struct Token {
    asset_id: Arc<str>,
    symbol: String,
}

struct Tick {
    recv_ts_us: i64,
    exch_ts_us: i64,
    txn_ts_us: i64,
    venue: Venue,
    token: Option<Arc<Token>>,
    bid: Option<f64>,
    ask: Option<f64>,
    last_px: Option<f64>,
    qty: Option<f64>,
    side: &'static str,
    book_update: bool,
}

impl Tick {
    fn new(venue: Venue, recv_ts_us: i64, exch_ts_us: i64) -> Self {
        Self {
            recv_ts_us,
            exch_ts_us,
            txn_ts_us: 0,
            venue,
            token: None,
            bid: None,
            ask: None,
            last_px: None,
            qty: None,
            side: "",
            book_update: false,
        }
    }

    fn symbol(&self) -> &str {
        if let Some(token) = &self.token {
            return &token.symbol;
        }
        match self.venue.feed() {
            Feed::Deribit => "BTC-PERPETUAL",
            Feed::Coinbase => "BTC-USD",
            Feed::Spot | Feed::FuturesBook | Feed::FuturesTrade => "BTCUSDT",
            Feed::Poly => "",
        }
    }

    fn paired_quote(&self) -> Option<(f64, f64)> {
        self.bid.zip(self.ask).filter(|&(b, a)| b > 0.0 && b <= a)
    }
}

enum Event {
    Tick(Tick),
    PolyMarkets(Arc<Vec<Market>>),
    Offline(Feed),
}

struct EventAt {
    at: i64,
    event: Event,
}

#[derive(Default)]
struct LaneCounters {
    attempts: AtomicU64,
    connects: AtomicU64,
    disconnects: AtomicU64,
    frames: AtomicU64,
    bad_json: AtomicU64,
    last_error: Mutex<Option<String>>,
}

#[derive(Default)]
struct Counters {
    lanes: [LaneCounters; 6],
    dropped: [AtomicU64; 11],
    max_backlog: AtomicU64,
}

#[derive(Clone)]
struct Publisher {
    clock: Clock,
    tx: mpsc::Sender<EventAt>,
    controls: mpsc::UnboundedSender<EventAt>,
    counters: Arc<Counters>,
}

impl Publisher {
    fn tick(&self, at: i64, tick: Tick) {
        let venue = tick.venue;
        match self.tx.try_send(EventAt {
            at,
            event: Event::Tick(tick),
        }) {
            Ok(()) => {
                self.counters
                    .max_backlog
                    .fetch_max((CAPACITY - self.tx.capacity()) as u64, Relaxed);
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.counters.dropped[venue as usize].fetch_add(1, Relaxed);
                self.counters
                    .max_backlog
                    .fetch_max(CAPACITY as u64, Relaxed);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }

    fn control(&self, event: Event) -> Result<()> {
        self.controls
            .send(EventAt {
                at: self.clock.now(),
                event,
            })
            .map_err(|_| anyhow!("aggregator stopped"))?;
        Ok(())
    }
}

fn val(v: &Value) -> Option<f64> {
    let n = v.as_f64().or_else(|| v.as_str()?.parse().ok())?;
    n.is_finite().then_some(n)
}

fn stamp_ms(v: &Value) -> i64 {
    v.as_i64()
        .or_else(|| v.as_str()?.parse::<i64>().ok())
        .and_then(|n| n.checked_mul(1_000))
        .filter(|t| *t > 0)
        .unwrap_or_default()
}

fn side(v: &Value) -> &'static str {
    match v.as_str() {
        Some("buy" | "BUY") => "buy",
        Some("sell" | "SELL") => "sell",
        _ => "",
    }
}

fn bbo(tick: &mut Tick, v: &Value, bid: &str, ask: &str) {
    tick.bid = val(&v[bid]);
    tick.ask = val(&v[ask]);
}

fn trade(tick: &mut Tick, v: &Value, px: &str, qty: &str, sign: &str) {
    tick.last_px = val(&v[px]);
    tick.qty = val(&v[qty]);
    tick.side = side(&v[sign]);
}

fn parse_public(feed: Feed, recv: i64, v: &Value, emit: &mut impl FnMut(Tick)) {
    match feed {
        Feed::Deribit if v["method"] == "subscription" => {
            let p = &v["params"];
            let d = &p["data"];
            match p["channel"].as_str() {
                Some("quote.BTC-PERPETUAL") => {
                    let mut t = Tick::new(Venue::DeribitQuote, recv, stamp_ms(&d["timestamp"]));
                    bbo(&mut t, d, "best_bid_price", "best_ask_price");
                    if t.paired_quote().is_some() {
                        emit(t);
                    }
                }
                Some("trades.BTC-PERPETUAL.100ms") => {
                    if let Some(items) = d.as_array() {
                        for item in items {
                            let mut t =
                                Tick::new(Venue::DeribitTrade, recv, stamp_ms(&item["timestamp"]));
                            trade(&mut t, item, "price", "amount", "direction");
                            if t.last_px.is_some() {
                                emit(t);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        Feed::Coinbase if v["type"] == "ticker" => {
            let ts = v["time"]
                .as_str()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map_or(0, |d| d.timestamp_micros());
            let mut t = Tick::new(Venue::CoinbaseTicker, recv, ts);
            bbo(&mut t, v, "best_bid", "best_ask");
            trade(&mut t, v, "price", "last_size", "side");
            if t.paired_quote().is_some() || t.last_px.is_some() {
                emit(t);
            }
        }
        Feed::Spot | Feed::FuturesBook | Feed::FuturesTrade => {
            let d = &v["data"];
            let venue = match (feed, v["stream"].as_str()) {
                (Feed::Spot, Some("btcusdt@bookTicker")) => Venue::BinanceSpotBbo,
                (Feed::Spot, Some("btcusdt@aggTrade")) => Venue::BinanceSpotTrade,
                (Feed::FuturesBook, Some("btcusdt@bookTicker")) => Venue::BinanceFutBbo,
                (Feed::FuturesTrade, Some("btcusdt@aggTrade")) => Venue::BinanceFutTrade,
                _ => return,
            };
            let ts = if venue == Venue::BinanceSpotBbo {
                0
            } else {
                stamp_ms(&d["E"])
            };
            let mut t = Tick::new(venue, recv, ts);
            t.txn_ts_us = stamp_ms(&d["T"]);
            if matches!(venue, Venue::BinanceSpotBbo | Venue::BinanceFutBbo) {
                bbo(&mut t, d, "b", "a");
                if t.paired_quote().is_some() {
                    emit(t);
                }
            } else {
                trade(&mut t, d, "p", "q", "");
                t.side = d["m"]
                    .as_bool()
                    .map_or("", |m| if m { "sell" } else { "buy" });
                if t.last_px.is_some() {
                    emit(t);
                }
            }
        }
        _ => {}
    }
}

type TokenMap = HashMap<Arc<str>, Arc<Token>>;

fn book_prices(levels: &Value) -> impl Iterator<Item = f64> + '_ {
    levels
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| val(&v["price"]))
        .filter(|p| *p >= 0.0 && *p <= 1.0)
}

fn parse_poly(recv: i64, event: &Value, tokens: &TokenMap, emit: &mut impl FnMut(Tick)) {
    if let Some(events) = event.as_array() {
        for item in events {
            parse_poly(recv, item, tokens, emit);
        }
        return;
    }
    let ts = stamp_ms(&event["timestamp"]);
    let make = |v: &Value, venue| {
        let token = tokens.get(v["asset_id"].as_str()?)?.clone();
        let mut t = Tick::new(venue, recv, ts);
        t.token = Some(token);
        Some(t)
    };
    match event["event_type"].as_str() {
        Some("best_bid_ask") => {
            if let Some(mut t) = make(event, Venue::PolyBba) {
                bbo(&mut t, event, "best_bid", "best_ask");
                t.book_update = true;
                emit(t);
            }
        }
        Some("price_change") => {
            if let Some(changes) = event["price_changes"].as_array() {
                for v in changes {
                    if let Some(mut t) = make(v, Venue::PolyPc) {
                        bbo(&mut t, v, "best_bid", "best_ask");
                        trade(&mut t, v, "price", "size", "side");
                        t.book_update = v.get("best_bid").is_some() || v.get("best_ask").is_some();
                        emit(t);
                    }
                }
            }
        }
        Some("book") => {
            if let Some(mut t) = make(event, Venue::PolyBook) {
                t.bid = book_prices(&event["bids"]).max_by(f64::total_cmp);
                t.ask = book_prices(&event["asks"]).min_by(f64::total_cmp);
                t.book_update = true;
                emit(t);
            }
        }
        Some("last_trade_price") => {
            if let Some(mut t) = make(event, Venue::PolyTrade) {
                trade(&mut t, event, "price", "size", "side");
                if t.last_px.is_some() {
                    emit(t);
                }
            }
        }
        _ => {}
    }
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn send_json(socket: &mut Socket, v: Value) -> Result<()> {
    socket.send(Message::Text(v.to_string().into())).await?;
    Ok(())
}

async fn connect(feed: Feed, p: &Publisher) -> Result<Socket> {
    let lane = &p.counters.lanes[feed as usize];
    lane.attempts.fetch_add(1, Relaxed);
    let (socket, _) = time::timeout(
        Duration::from_secs(8),
        connect_async_tls_with_config(feed.addr(), None, true, None),
    )
    .await??;
    lane.connects.fetch_add(1, Relaxed);
    Ok(socket)
}

fn interval(period: Duration) -> time::Interval {
    let mut timer = time::interval(period);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    timer
}

async fn read_public(feed: Feed, p: &Publisher, socket: &mut Socket) -> Result<()> {
    match feed {
        Feed::Deribit => {
            send_json(
                socket,
                json!({"jsonrpc":"2.0","id":1,"method":"public/subscribe","params":{
                "channels":["quote.BTC-PERPETUAL","trades.BTC-PERPETUAL.100ms"]}}),
            )
            .await?;
            send_json(socket, json!({"jsonrpc":"2.0","id":99,"method":"public/set_heartbeat","params":{"interval":15}})).await?;
        }
        Feed::Coinbase => {
            send_json(
                socket,
                json!({"type":"subscribe","product_ids":["BTC-USD"],"channels":["ticker"]}),
            )
            .await?
        }
        _ => {}
    }
    let lane = &p.counters.lanes[feed as usize];
    loop {
        let frame = time::timeout(IDLE, socket.next())
            .await?
            .context("peer closed stream")??;
        let recv = unix_us();
        let at = p.clock.now();
        lane.frames.fetch_add(1, Relaxed);
        match frame {
            Message::Text(_) | Message::Binary(_) => {
                let v = match serde_json::from_slice::<Value>(&frame.into_data()) {
                    Ok(v) => v,
                    Err(_) => {
                        lane.bad_json.fetch_add(1, Relaxed);
                        continue;
                    }
                };
                if feed == Feed::Deribit
                    && v["method"] == "heartbeat"
                    && v["params"]["type"] == "test_request"
                {
                    send_json(
                        socket,
                        json!({"jsonrpc":"2.0","id":100,"method":"public/test","params":{}}),
                    )
                    .await?;
                } else if (feed == Feed::Deribit && v.get("error").is_some())
                    || v["type"] == "error"
                {
                    bail!("venue rejected subscription or heartbeat: {v}");
                }
                parse_public(feed, recv, &v, &mut |tick| p.tick(at, tick));
            }
            Message::Ping(_) => socket.flush().await?, // Tungstenite queues the matching Pong.
            Message::Close(_) => bail!("peer sent WebSocket close"),
            _ => {}
        }
    }
}

fn token_map(markets: &[Market]) -> TokenMap {
    markets
        .iter()
        .flat_map(|m| {
            [(&m.up_token, "Up"), (&m.down_token, "Down")]
                .into_iter()
                .map(move |(id, outcome)| {
                    let asset_id: Arc<str> = id.as_str().into();
                    (
                        asset_id.clone(),
                        Arc::new(Token {
                            asset_id,
                            symbol: format!("{}:{outcome}", m.slug),
                        }),
                    )
                })
        })
        .collect()
}

fn active_markets(markets: &Arc<Vec<Market>>, at_us: i64) -> Arc<Vec<Market>> {
    let now_s = at_us / SEC;
    let active = |m: &Market| m.kind.slot(now_s) == m.slot_s && now_s < m.end_ts_s;
    if markets.iter().all(active) {
        markets.clone()
    } else {
        Arc::new(markets.iter().filter(|m| active(m)).cloned().collect())
    }
}

async fn read_poly(
    p: &Publisher,
    socket: &mut Socket,
    desired: &mut watch::Receiver<Arc<Vec<Market>>>,
) -> Result<()> {
    let initial = active_markets(&desired.borrow_and_update(), p.clock.now());
    ensure!(!initial.is_empty(), "no active Polymarket tokens");
    let mut tokens = token_map(&initial);
    let mut subscribed = tokens.clone();
    let ids = |tokens: &TokenMap| {
        let mut keys: Vec<_> = tokens.keys().cloned().collect();
        keys.sort_unstable();
        keys
    };
    send_json(
        socket,
        json!({"type":"market","assets_ids":ids(&tokens),"custom_feature_enabled":true}),
    )
    .await?;
    p.control(Event::PolyMarkets(initial))?;

    let mut ping = interval(Duration::from_secs(10));
    ping.tick().await;
    let idle = time::sleep(IDLE);
    tokio::pin!(idle);
    let lane = &p.counters.lanes[Feed::Poly as usize];
    loop {
        tokio::select! {
            msg = socket.next() => {
                let frame = msg.context("peer closed Polymarket stream")??;
                let recv = unix_us();
                let at = p.clock.now();
                lane.frames.fetch_add(1, Relaxed);
                idle.as_mut().reset(time::Instant::now() + IDLE);
                match frame {
                    Message::Text(_) | Message::Binary(_) => {
                        let data = frame.into_data();
                        if data.as_ref() == b"PONG" || data.as_ref() == b"pong" { continue; }
                        if let Ok(v) = serde_json::from_slice::<Value>(&data) {
                            parse_poly(recv, &v, &tokens, &mut |tick| p.tick(at, tick));
                        } else { lane.bad_json.fetch_add(1, Relaxed); }
                    }
                    Message::Ping(_) => socket.flush().await?,
                    Message::Close(_) => bail!("Polymarket sent WebSocket close"),
                    _ => {}
                }
            }
            update = desired.changed() => {
                update.context("Gamma discovery stopped")?;
                let next = active_markets(&desired.borrow_and_update(), p.clock.now());
                let new = token_map(&next);
                if !new.is_empty() {
                    let remove: Vec<_> = ids(&subscribed).into_iter().filter(|k| !new.contains_key(k)).collect();
                    let add: Vec<_> = ids(&new).into_iter().filter(|k| !subscribed.contains_key(k)).collect();
                    // Keep the socket subscribed while Gamma has no replacement yet.
                    if !add.is_empty() {
                        send_json(socket, json!({"operation":"subscribe","assets_ids":add,"custom_feature_enabled":true})).await?;
                    }
                    if !remove.is_empty() {
                        send_json(socket, json!({"operation":"unsubscribe","assets_ids":remove})).await?;
                    }
                    subscribed = new.clone();
                }
                tokens = new;
                p.control(Event::PolyMarkets(next))?;
            }
            _ = ping.tick() => socket.send(Message::Text("PING".into())).await?,
            _ = &mut idle => bail!("Polymarket WebSocket idle for {} seconds", IDLE.as_secs()),
        }
    }
}

#[derive(Clone, Copy)]
struct Stop {
    at: i64,
    reason: &'static str,
}
type Shutdown = watch::Receiver<Option<Stop>>;

async fn run_feed(
    feed: Feed,
    p: Publisher,
    mut stop: Shutdown,
    mut desired: watch::Receiver<Arc<Vec<Market>>>,
) {
    let mut backoff = Duration::from_millis(250);
    let mut failures = 0u64;
    let lane = &p.counters.lanes[feed as usize];
    loop {
        if feed == Feed::Poly {
            loop {
                if !active_markets(&desired.borrow_and_update(), p.clock.now()).is_empty() {
                    break;
                }
                tokio::select! {
                    _ = stop.changed() => return,
                    update = desired.changed() => if update.is_err() { return; },
                }
            }
        }
        let before = lane.connects.load(Relaxed);
        let started = Instant::now();
        let outcome = tokio::select! {
            biased;
            _ = stop.changed() => return,
            r = async {
                let mut socket = connect(feed, &p).await?;
                if feed == Feed::Poly { read_poly(&p, &mut socket, &mut desired).await }
                else { read_public(feed, &p, &mut socket).await }
            } => r,
        };
        if lane.connects.load(Relaxed) != before {
            lane.disconnects.fetch_add(1, Relaxed);
            if p.control(Event::Offline(feed)).is_err() {
                return;
            }
        }
        if started.elapsed() >= Duration::from_secs(5) {
            backoff = Duration::from_millis(250);
            failures = 0;
        }
        failures += 1;
        if let Err(error) = outcome {
            let summary = format!("{error:#}");
            *lane.last_error.lock().expect("feed error mutex poisoned") = Some(summary.clone());
            if failures <= 3 || failures.is_power_of_two() {
                eprintln!(
                    "{}: {summary}; retry in {} ms",
                    feed.name(),
                    backoff.as_millis()
                );
            }
        }
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = time::sleep(backoff) => {},
        }
        backoff = (backoff * 2).min(Duration::from_secs(15));
    }
}

async fn discover_markets(
    clock: Clock,
    kinds: &[Kind],
    tx: watch::Sender<Arc<Vec<Market>>>,
    client: reqwest::Client,
) {
    let mut found = BTreeMap::<Kind, Market>::new();
    let mut attempts = BTreeMap::<Kind, (i64, Instant)>::new();
    let mut current = Vec::new();
    loop {
        let now_s = clock.now() / SEC;
        found.retain(|kind, m| kind.slot(now_s) == m.slot_s);
        publish_markets(&tx, &found, &mut current);
        let missing: Vec<_> = kinds
            .iter()
            .filter(|k| !found.contains_key(k))
            .map(|k| (*k, k.slot(now_s)))
            .collect();
        for &(kind, slot) in &missing {
            if attempts.get(&kind).is_none_or(|(s, _)| *s != slot) {
                attempts.insert(kind, (slot, Instant::now()));
            }
        }
        let results = join_all(missing.iter().map(|&(k, slot)| {
            let client = &client;
            async move { (k, slot, gamma::discover(client, k, slot).await) }
        }))
        .await;
        let now_s = clock.now() / SEC;
        for (kind, slot, result) in results {
            if kind.slot(now_s) != slot {
                continue;
            }
            match result {
                Ok(m) => {
                    found.insert(kind, m);
                }
                Err(e) => {
                    let age = attempts[&kind].1.elapsed();
                    if age < Duration::from_secs(1)
                        || (age >= Duration::from_secs(8) && age < Duration::from_secs(11))
                    {
                        eprintln!("Gamma {kind:?} slot {slot}: {e:#}");
                    }
                }
            }
        }
        found.retain(|kind, m| kind.slot(now_s) == m.slot_s);
        publish_markets(&tx, &found, &mut current);
        let retry = missing.iter().any(|(k, s)| {
            !found.contains_key(k)
                && (k.slot(now_s) != *s || attempts[k].1.elapsed() < Duration::from_secs(10))
        });
        time::sleep(if retry {
            Duration::from_millis(350)
        } else {
            Duration::from_secs(5)
        })
        .await;
    }
}

fn publish_markets(
    tx: &watch::Sender<Arc<Vec<Market>>>,
    found: &BTreeMap<Kind, Market>,
    current: &mut Vec<Market>,
) {
    if found.len() != current.len() || !found.values().eq(current.iter()) {
        *current = found.values().cloned().collect();
        tx.send_replace(Arc::new(current.clone()));
    }
}

struct Queued {
    at: i64,
    serial: u64,
    event: Event,
}

impl PartialEq for Queued {
    fn eq(&self, other: &Self) -> bool {
        (self.at, self.order(), self.serial) == (other.at, other.order(), other.serial)
    }
}
impl Eq for Queued {}
impl PartialOrd for Queued {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Queued {
    fn cmp(&self, other: &Self) -> Ordering {
        (other.at, other.order(), other.serial).cmp(&(self.at, self.order(), self.serial))
    }
}

impl Queued {
    fn order(&self) -> u8 {
        match self.event {
            Event::PolyMarkets(_) => 0,
            Event::Tick(_) => 1,
            Event::Offline(_) => 2,
        }
    }
}

#[derive(Default)]
struct ChannelStats {
    events: u64,
    negative: u64,
    samples: Vec<i64>,
    txn_samples: Vec<i64>,
    origin_to_event: Vec<i64>,
}

#[derive(Clone, Default)]
struct MarkStats {
    observed: u64,
    positive: u64,
    sum: f64,
}

#[derive(Default)]
struct SignalStats {
    count: u64,
    markouts: [MarkStats; 5],
}

#[derive(Default)]
struct JumpStats {
    count: u64,
    baselines: [u64; 4],
    lags: [Vec<i64>; 4],
}

struct Recorder {
    engine: Engine,
    ticks: Option<csv::Writer<File>>,
    signals: csv::Writer<File>,
    jumps: csv::Writer<File>,
    channels: [ChannelStats; 11],
    lead: JumpStats,
    shadow: BTreeMap<(&'static str, bool), SignalStats>,
    poly_rate_window: VecDeque<i64>,
    poly_count: u64,
    poly_peak: usize,
    poly_active_tokens: usize,
    poly_peak_tokens: usize,
    last_slots: BTreeMap<Kind, i64>,
    rollovers: BTreeMap<Kind, u64>,
    poly_market_events: BTreeMap<String, u64>,
    late_ticks: u64,
    late_controls: u64,
    start: i64,
    watermark: i64,
}

impl Recorder {
    fn create(dir: &Path, record_raw: bool, start: i64) -> Result<Self> {
        let csv = |name: &str, header: &[&str]| -> Result<csv::Writer<File>> {
            let path = dir.join(name);
            let mut w = csv::WriterBuilder::new()
                .buffer_capacity(256 * 1024)
                .from_writer(
                    File::create(&path).with_context(|| format!("creating {}", path.display()))?,
                );
            w.write_record(header)?;
            Ok(w)
        };
        let ticks = if record_raw {
            Some(csv(
                "ticks.csv",
                &[
                    "recv_ts_us",
                    "exch_ts_us",
                    "venue",
                    "symbol",
                    "bid",
                    "ask",
                    "last_px",
                    "qty",
                    "side",
                ],
            )?)
        } else {
            None
        };
        let signals = csv(
            "shadow_signals.csv",
            &[
                "signal_ts_us",
                "kind",
                "side",
                "asset_id",
                "slot_start_s",
                "joined_mid_slot",
                "strike",
                "lighthouse",
                "poly_bid",
                "poly_ask",
                "poly_mid",
                "tau_s",
                "realized_sigma_1s",
                "eff_sigma",
                "sigma_samples",
                "p_fair",
                "delta_scaled",
                "fair_edge",
                "d_fair_500",
                "d_fair_250",
                "d_poly_500",
                "sig",
                "markout_180ms",
                "markout_500ms",
                "markout_1000ms",
                "markout_2000ms",
                "markout_5000ms",
            ],
        )?;
        let jumps = csv(
            "lead_lag.csv",
            &[
                "jump_ts_us",
                "deribit_delta_bps",
                "deribit_mid",
                "poly_asset_id",
                "coinbase_base",
                "binance_spot_base",
                "binance_fut_base",
                "poly_base",
                "coinbase_lag_ms",
                "binance_spot_lag_ms",
                "binance_fut_lag_ms",
                "poly_lag_ms",
            ],
        )?;
        Ok(Self {
            engine: Engine::new(start),
            ticks,
            signals,
            jumps,
            channels: std::array::from_fn(|_| ChannelStats::default()),
            lead: JumpStats::default(),
            shadow: BTreeMap::new(),
            poly_rate_window: VecDeque::new(),
            poly_count: 0,
            poly_peak: 0,
            poly_active_tokens: 0,
            poly_peak_tokens: 0,
            last_slots: BTreeMap::new(),
            rollovers: BTreeMap::new(),
            poly_market_events: BTreeMap::new(),
            late_ticks: 0,
            late_controls: 0,
            start,
            watermark: start,
        })
    }

    fn advance(&mut self, to: i64) {
        debug_assert!(to >= self.watermark);
        self.engine.advance(to);
        self.watermark = to;
    }

    fn apply(&mut self, row: Queued) -> Result<()> {
        let late = row.at < self.watermark;
        if !late {
            self.advance(row.at);
        }
        match row.event {
            Event::PolyMarkets(markets) => {
                if late {
                    self.late_controls += 1;
                }
                self.poly_active_tokens = markets.len() * 2;
                self.poly_peak_tokens = self.poly_peak_tokens.max(self.poly_active_tokens);
                for m in markets.iter() {
                    if self
                        .last_slots
                        .insert(m.kind, m.slot_s)
                        .is_some_and(|prior| prior != m.slot_s)
                    {
                        *self.rollovers.entry(m.kind).or_default() += 1;
                        println!("Polymarket rollover: {}", m.slug);
                    }
                }
                self.engine.set_primary(
                    markets
                        .iter()
                        .find(|m| m.kind == Kind::Btc15m)
                        .map(|m| (Arc::from(m.up_token.as_str()), m.slot_s)),
                );
            }
            Event::Offline(feed) => {
                if late {
                    self.late_controls += 1;
                }
                if feed == Feed::Poly {
                    self.poly_active_tokens = 0;
                    self.engine.set_primary(None);
                } else if let Some(source) = feed.reference() {
                    self.engine.reference(source, None);
                }
            }
            Event::Tick(t) => self.tick(row.at, t, late)?,
        }
        Ok(())
    }

    fn tick(&mut self, at: i64, t: Tick, late: bool) -> Result<()> {
        if let Some(out) = &mut self.ticks {
            out.serialize((
                t.recv_ts_us,
                t.exch_ts_us,
                t.venue.name(),
                t.symbol(),
                t.bid,
                t.ask,
                t.last_px,
                t.qty,
                t.side,
            ))?;
        }
        let stats = &mut self.channels[t.venue as usize];
        stats.events += 1;
        if t.exch_ts_us > 0 {
            let lag = t.recv_ts_us - t.exch_ts_us;
            stats.samples.push(lag);
            stats.negative += u64::from(lag < 0);
        }
        if t.txn_ts_us > 0 {
            stats.txn_samples.push(t.recv_ts_us - t.txn_ts_us);
            if t.exch_ts_us > 0 {
                stats.origin_to_event.push(t.exch_ts_us - t.txn_ts_us);
            }
        }
        if let Some(token) = &t.token {
            self.poly_count += 1;
            // Symbols own the slot identity; one map entry per market outcome.
            let entry = if let Some(n) = self.poly_market_events.get_mut(&token.symbol) {
                n
            } else {
                self.poly_market_events
                    .entry(token.symbol.clone())
                    .or_default()
            };
            *entry += 1;
            if !late {
                while self
                    .poly_rate_window
                    .front()
                    .is_some_and(|ts| at - *ts >= SEC)
                {
                    self.poly_rate_window.pop_front();
                }
                self.poly_rate_window.push_back(at);
                self.poly_peak = self.poly_peak.max(self.poly_rate_window.len());
            }
        }
        if late {
            self.late_ticks += 1;
            return Ok(());
        }
        if let Some(source) = t.venue.reference() {
            if let Some((bid, ask)) = t.paired_quote() {
                self.engine.reference(source, Some((bid + ask) / 2.0));
            }
        }
        if let Some(token) = t.token.as_ref().filter(|_| t.book_update) {
            // 0 and 1 can denote an empty side in incremental CLOB messages.
            let pair = t.paired_quote().filter(|&(_, ask)| ask < 1.0);
            self.engine.poly_quote(&token.asset_id, pair);
        }
        Ok(())
    }

    fn signal_row(&mut self, s: Signal) -> Result<()> {
        let mut fields = vec![
            s.signal_ts_us.to_string(),
            s.kind.name().into(),
            s.side.into(),
            s.asset_id.to_string(),
            s.slot_start_s.to_string(),
            s.joined_mid_slot.to_string(),
            s.strike.to_string(),
            s.lighthouse.to_string(),
            s.poly_bid.to_string(),
            s.poly_ask.to_string(),
            s.poly_mid.to_string(),
            s.tau_s.to_string(),
            s.realized_sigma_1s.to_string(),
            s.eff_sigma.to_string(),
            s.sigma_samples.to_string(),
            s.p_fair.to_string(),
            s.delta_scaled.to_string(),
            s.fair_edge.to_string(),
            s.d_fair_500.to_string(),
            s.d_fair_250.to_string(),
            s.d_poly_500.to_string(),
            s.sig.to_string(),
        ];
        let group = self
            .shadow
            .entry((s.kind.name(), s.joined_mid_slot))
            .or_default();
        group.count += 1;
        for (i, value) in s.markouts.into_iter().enumerate() {
            fields.push(value.map_or_else(String::new, |v| v.to_string()));
            if let Some(v) = value {
                let m = &mut group.markouts[i];
                m.observed += 1;
                m.positive += u64::from(v > 0.0);
                m.sum += v;
            }
        }
        self.signals.write_record(fields)?;
        Ok(())
    }

    fn jump_row(&mut self, jump: Jump) -> Result<()> {
        let mut fields = vec![
            jump.jump_ts_us.to_string(),
            jump.deribit_delta_bps.to_string(),
            jump.deribit_mid.to_string(),
            jump.poly_asset_id.as_deref().unwrap_or("").to_owned(),
        ];
        self.lead.count += 1;
        for (i, base) in jump.baseline.into_iter().enumerate() {
            self.lead.baselines[i] += u64::from(base.is_some());
            fields.push(base.map_or_else(String::new, |b| b.to_string()));
        }
        for (i, lag) in jump.lag_us.into_iter().enumerate() {
            fields.push(lag.map_or_else(String::new, |v| format!("{:.3}", v as f64 / 1_000.0)));
            if let Some(v) = lag {
                self.lead.lags[i].push(v);
            }
        }
        self.jumps.write_record(fields)?;
        Ok(())
    }

    fn drain_shadow(&mut self) -> Result<()> {
        for signal in std::mem::take(&mut self.engine.completed_signals) {
            self.signal_row(signal)?;
        }
        for jump in std::mem::take(&mut self.engine.completed_jumps) {
            self.jump_row(jump)?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.drain_shadow()?;
        if let Some(ticks) = &mut self.ticks {
            ticks.flush()?;
        }
        self.signals.flush()?;
        self.jumps.flush()?;
        Ok(())
    }

    fn progress(&self, counters: &Counters) {
        let events: u64 = self.channels.iter().map(|c| c.events).sum();
        let drops: u64 = counters.dropped.iter().map(|n| n.load(Relaxed)).sum();
        println!("{:.0}s | {events} events | Poly {} events, {} tokens, peak {}/s | {} queue drops | {} shadow events, {} jumps",
            (self.watermark - self.start) as f64 / SEC as f64,
            self.poly_count, self.poly_active_tokens, self.poly_peak, drops,
            self.shadow.values().map(|s| s.count).sum::<u64>(), self.lead.count);
    }

    fn report(&mut self, stop: Stop, counters: &Counters) -> Value {
        let elapsed = (stop.at - self.start) as f64 / SEC as f64;
        let feed_stats: BTreeMap<_, _> = Feed::ALL.into_iter().map(|f| {
            let c = &counters.lanes[f as usize];
            (f.name(), json!({
                "connect_attempts": c.attempts.load(Relaxed), "connections": c.connects.load(Relaxed),
                "reconnects": c.connects.load(Relaxed).saturating_sub(1), "disconnects": c.disconnects.load(Relaxed),
                "frames": c.frames.load(Relaxed), "malformed_json_frames": c.bad_json.load(Relaxed),
                "last_error": *c.last_error.lock().expect("feed error mutex poisoned"),
            }))
        }).collect();

        println!(
            "{:<20} {:>8} {:>8} {:>8} {:>6} {:>5} {:>5} | {:>8} {:>8} {:>8} {:>8} {:>8} {:>8}",
            "venue",
            "events",
            "ts count",
            "ev/s",
            "neg",
            "recon",
            "drops",
            "p10 ms",
            "p50",
            "p90",
            "p95",
            "p99",
            "max"
        );
        let venue_stats: BTreeMap<_, _> = Venue::ALL.into_iter().map(|v| {
            let s = &mut self.channels[v as usize];
            let dropped = counters.dropped[v as usize].load(Relaxed);
            let reconnects = counters.lanes[v.feed() as usize].connects.load(Relaxed).saturating_sub(1);
            let ev_s = if elapsed > 0.0 { s.events as f64 / elapsed } else { 0.0 };
            let one_way = stats::summarize(&mut s.samples, 1_000.0);
            print!("{:<20} {:>8} {:>8} {:>8.1} {:>6} {:>5} {:>5} |",
                v.name(), s.events, s.samples.len(), ev_s, s.negative, reconnects, dropped);
            if let Some(d) = one_way {
                for n in [d.p10, d.p50, d.p90, d.p95, d.p99, d.max] { print!(" {n:>8.3}"); }
            } else { print!(" no timestamp samples"); }
            println!();
            (v.name(), json!({
                "events": s.events, "timestamp_count": s.samples.len(), "messages_per_second": ev_s,
                "negative_latency_count": s.negative, "one_way_latency_ms": one_way,
                "transaction_timestamp_count": s.txn_samples.len(),
                "receive_minus_transaction_ms": stats::summarize(&mut s.txn_samples, 1_000.0),
                "event_minus_transaction_ms": stats::summarize(&mut s.origin_to_event, 1_000.0),
                "reconnects": reconnects, "disconnects": counters.lanes[v.feed() as usize].disconnects.load(Relaxed),
                "dropped_channel_count": dropped,
            }))
        }).collect();

        let follow: BTreeMap<_, _> = [
            "coinbase_ticker",
            "binance_spot_bbo",
            "binance_fut_bbo",
            "btc_15m_up",
        ]
        .into_iter()
        .enumerate()
        .map(|(i, venue)| {
            let lags = &mut self.lead.lags[i];
            (
                venue,
                json!({
                    "baseline_count": self.lead.baselines[i], "response_count": lags.len(),
                    "lag_ms": stats::summarize(lags, 1_000.0),
                }),
            )
        })
        .collect();
        let shadow: Vec<_> = self.shadow.iter().map(|(&(kind, joined_mid_slot), s)| {
            json!({"kind": kind, "joined_mid_slot": joined_mid_slot, "count": s.count,
                "markouts": MARKOUT_MS.into_iter().zip(s.markouts.iter()).map(|(h, m)| json!({
                    "horizon_ms": h, "observed": m.observed, "missing": s.count - m.observed,
                    "positive": m.positive, "mean": (m.observed > 0).then(|| m.sum / m.observed as f64),
                })).collect::<Vec<_>>()})
        }).collect();
        let any_drops = counters.dropped.iter().any(|n| n.load(Relaxed) > 0);
        let missing_feeds: Vec<_> = Feed::ALL
            .into_iter()
            .filter(|&f| {
                !Venue::ALL
                    .into_iter()
                    .any(|v| v.feed() == f && self.channels[v as usize].events > 0)
            })
            .map(Feed::name)
            .collect();
        if !missing_feeds.is_empty() {
            println!("Feeds with no recorded data: {}", missing_feeds.join(", "));
        }
        json!({
            "stop_reason": stop.reason, "started_ts_us": self.start, "stopped_ts_us": stop.at, "duration_sec": elapsed,
            "records_ticks": self.ticks.is_some(),
            "ingress": {
                "capacity": CAPACITY, "max_queue_backlog_observed": counters.max_backlog.load(Relaxed),
                "ordering_delay_us": REORDER_US, "late_ticks_excluded_from_shadow": self.late_ticks,
                "late_controls": self.late_controls, "any_channel_drops": any_drops,
            },
            "venues": venue_stats, "ws_connections": feed_stats,
            "feeds_without_data": missing_feeds,
            "polymarket": {
                "total_messages": self.poly_count, "peak_events_per_rolling_second": self.poly_peak,
                "max_queue_backlog": counters.max_backlog.load(Relaxed), "peak_subscribed_tokens": self.poly_peak_tokens,
                "rollovers_by_market": self.rollovers, "rollover_transitions": self.rollovers.values().sum::<u64>(),
                "events_by_market_outcome": self.poly_market_events,
                "reconnects": counters.lanes[Feed::Poly as usize].connects.load(Relaxed).saturating_sub(1),
                "disconnects": counters.lanes[Feed::Poly as usize].disconnects.load(Relaxed),
            },
            "lead_lag": {"deribit_jumps": self.lead.count, "follow_window_ms": JUMP_FOLLOW_US / 1_000, "followers": follow},
            "shadow_v4_1": {
                "signal_count": self.shadow.values().map(|s| s.count).sum::<u64>(), "by_signal_kind_and_slot_basis": shadow,
                "btc_15m_openings": self.engine.openings,
                "final_lighthouse": self.engine.lighthouse(stop.at), "final_realized_sigma_1s": self.engine.realized_sigma(),
                "final_eff_sigma": self.engine.effective_sigma(),
            },
        })
    }
}

async fn aggregate(
    mut recorder: Recorder,
    mut rx: mpsc::Receiver<EventAt>,
    mut controls: mpsc::UnboundedReceiver<EventAt>,
    stop: Shutdown,
    clock: Clock,
    deadline: i64,
    counters: Arc<Counters>,
    out_dir: PathBuf,
) -> Result<()> {
    let mut heap = BinaryHeap::<Queued>::new();
    let mut serial = 0;
    let mut flush_at = clock.epoch_us + SEC;
    let mut status_at = clock.epoch_us + 60 * SEC;
    let mut ticker = interval(Duration::from_millis(10));
    let (mut ticks_open, mut controls_open) = (true, true);
    while ticks_open || controls_open {
        tokio::select! {
            _ = ticker.tick() => {
                let cut = (*stop.borrow()).map_or(deadline, |s| s.at);
                let cutoff = (clock.now() - REORDER_US).min(cut).max(recorder.watermark);
                while heap.peek().is_some_and(|q| q.at <= cutoff) {
                    recorder.apply(heap.pop().expect("peek found a row"))?;
                }
                recorder.advance(cutoff);
                if cutoff >= flush_at {
                    recorder.flush()?;
                    flush_at = cutoff + SEC;
                }
                if cutoff >= status_at {
                    recorder.progress(&counters);
                    status_at = cutoff + 60 * SEC;
                }
            }
            event = rx.recv(), if ticks_open => {
                match event {
                    Some(row) if row.at <= deadline => {
                        heap.push(Queued { at: row.at, serial, event: row.event });
                        serial += 1;
                    }
                    Some(_) => {}
                    None => ticks_open = false,
                }
            }
            event = controls.recv(), if controls_open => {
                match event {
                    Some(row) if row.at <= deadline => {
                        heap.push(Queued { at: row.at, serial, event: row.event });
                        serial += 1;
                    }
                    Some(_) => {}
                    None => controls_open = false,
                }
            }
        }
    }
    let stop = (*stop.borrow()).context("feed channel closed without a shutdown request")?;
    while let Some(row) = heap.pop() {
        if row.at <= stop.at {
            recorder.apply(row)?;
        }
    }
    recorder.engine.finish(stop.at);
    let flush_result = recorder.flush().context("flushing probe CSVs");
    let summary = recorder.report(stop, &counters);
    let json_result = write_json(&out_dir.join("summary.json"), &summary);
    flush_result?;
    json_result?;
    recorder.progress(&counters);
    Ok(())
}

pub async fn run(args: Args) -> Result<()> {
    let client = http_client(Duration::from_secs(2))?;
    let duration = Duration::from_secs(args.duration_sec);
    let dur_us =
        i64::try_from(duration.as_micros()).context("--duration-sec exceeds the clock range")?;
    fs::create_dir_all(&args.out_dir)
        .with_context(|| format!("creating {}", args.out_dir.display()))?;
    let clock = Clock::new();
    let deadline = clock
        .epoch_us
        .checked_add(dur_us)
        .context("--duration-sec exceeds the clock range")?;
    let timer = clock
        .start
        .checked_add(duration)
        .context("--duration-sec exceeds the timer range")?;
    let counters = Arc::new(Counters::default());
    let recorder = Recorder::create(&args.out_dir, args.record_ticks, clock.epoch_us)?;
    let (tx, rx) = mpsc::channel(CAPACITY);
    // Sparse connection/subscription events must not block a reader when ticks saturate the data queue.
    let (control_tx, control_rx) = mpsc::unbounded_channel();
    let (shutdown, stop) = watch::channel(None);
    let (market_tx, market_rx) = watch::channel(Arc::new(Vec::new()));
    let mut agg = tokio::spawn(aggregate(
        recorder,
        rx,
        control_rx,
        stop.clone(),
        clock,
        deadline,
        counters.clone(),
        args.out_dir.clone(),
    ));
    let mut feeds = JoinSet::new();
    if args.duration_sec > 0 {
        let kinds = if args.stress_markets {
            &Kind::STRESS[..]
        } else {
            &Kind::STRESS[..1]
        };
        let mut discover_stop = stop.clone();
        feeds.spawn(async move {
            tokio::select! {
                biased;
                _ = discover_stop.changed() => {},
                _ = discover_markets(clock, kinds, market_tx, client) => {},
            }
        });
        for feed in Feed::ALL {
            feeds.spawn(run_feed(
                feed,
                Publisher {
                    clock,
                    tx: tx.clone(),
                    controls: control_tx.clone(),
                    counters: counters.clone(),
                },
                stop.clone(),
                market_rx.clone(),
            ));
        }
    }

    println!(
        "Probing for up to {} seconds; output: {}",
        args.duration_sec,
        args.out_dir.display()
    );
    // Keep the root sender alive until shutdown is published, even for a zero-length run.
    let ctrl_error;
    let reason = tokio::select! {
        biased;
        signal = tokio::signal::ctrl_c() => {
            ctrl_error = signal.err();
            if ctrl_error.is_some() { "signal_error" } else { "ctrl_c" }
        }
        _ = time::sleep_until(time::Instant::from_std(timer)) => {
            ctrl_error = None;
            "duration"
        }
        r = &mut agg => {
            shutdown.send_replace(Some(Stop { at: clock.now().min(deadline), reason: "recorder_error" }));
            feeds.shutdown().await;
            return r.context("probe aggregator task failed")?;
        }
    };
    let cut = if reason == "duration" {
        deadline
    } else {
        clock.now().min(deadline)
    };
    shutdown.send_replace(Some(Stop { at: cut, reason }));
    drop(tx);
    drop(control_tx);
    let mut feed_failure = None;
    while let Some(result) = feeds.join_next().await {
        if let Err(err) = result {
            feed_failure = Some(err);
        }
    }
    agg.await.context("probe aggregator task failed")??;
    if let Some(err) = ctrl_error {
        return Err(err).context("registering Ctrl+C");
    }
    if let Some(err) = feed_failure {
        return Err(err).context("probe feed task failed");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn market(kind: Kind, id: &str, down: &str) -> Market {
        Market {
            kind,
            slot_s: 0,
            slug: format!("{kind:?}-0"),
            condition_id: "0x123".into(),
            up_token: id.into(),
            down_token: down.into(),
            neg_risk: false,
            tick_size: 0.01,
            min_size: 5.0,
            end_ts_s: kind.period(),
        }
    }

    #[tokio::test]
    async fn poly_socket_subscribes_and_switches_tokens_without_reconnecting() {
        let demo = async {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
                let read = |m: Message| serde_json::from_slice::<Value>(&m.into_data()).unwrap();
                let first = read(ws.next().await.unwrap().unwrap());
                assert_eq!(first["type"], "market");
                assert_eq!(first["assets_ids"], json!(["1", "2"]));
                let emit = |token: &str| {
                    Message::Text(
                        json!({"event_type":"best_bid_ask",
                    "asset_id": token, "best_bid":"0.40", "best_ask":"0.42", "timestamp":"1"})
                        .to_string()
                        .into(),
                    )
                };
                ws.send(emit("1")).await.unwrap();
                let add = read(ws.next().await.unwrap().unwrap());
                let remove = read(ws.next().await.unwrap().unwrap());
                assert_eq!(add["operation"], "subscribe");
                assert_eq!(add["assets_ids"], json!(["3", "4"]));
                assert_eq!(remove["operation"], "unsubscribe");
                assert_eq!(remove["assets_ids"], json!(["1", "2"]));
                ws.send(emit("1")).await.unwrap(); // an in-flight old-token event
                ws.send(emit("3")).await.unwrap();
            });
            let (mut ws, _) =
                connect_async_tls_with_config(format!("ws://{addr}"), None, true, None)
                    .await
                    .unwrap();
            assert!(matches!(ws.get_ref(), MaybeTlsStream::Plain(tcp) if tcp.nodelay().unwrap()));
            let (tx, mut rx) = mpsc::channel(CAPACITY);
            let (controls, mut control_rx) = mpsc::unbounded_channel();
            let (market_tx, mut desired) =
                watch::channel(Arc::new(vec![market(Kind::Btc15m, "1", "2")]));
            let p = Publisher {
                clock: Clock {
                    start: Instant::now(),
                    epoch_us: SEC,
                },
                tx,
                controls,
                counters: Arc::new(Counters::default()),
            };
            let reader = tokio::spawn(async move { read_poly(&p, &mut ws, &mut desired).await });
            assert!(
                matches!(control_rx.recv().await.unwrap().event, Event::PolyMarkets(m) if m[0].up_token == "1")
            );
            assert!(
                matches!(rx.recv().await.unwrap().event, Event::Tick(t) if t.token.as_ref().unwrap().asset_id.as_ref() == "1")
            );
            market_tx.send_replace(Arc::new(vec![market(Kind::Eth15m, "3", "4")]));
            assert!(
                matches!(control_rx.recv().await.unwrap().event, Event::PolyMarkets(m) if m[0].up_token == "3")
            );
            assert!(
                matches!(rx.recv().await.unwrap().event, Event::Tick(t) if t.token.as_ref().unwrap().asset_id.as_ref() == "3")
            );
            peer.await.unwrap();
            assert!(reader.await.unwrap().is_err()); // peer is intentionally closed
        };
        time::timeout(Duration::from_secs(5), demo).await.unwrap();
    }

    #[tokio::test]
    async fn recorder_drains_to_cutoff_and_writes_causal_markouts() {
        let clock = Clock {
            start: Instant::now(),
            epoch_us: SEC,
        };
        let out = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("probe-test-{}-{}", std::process::id(), unix_us()));
        fs::create_dir_all(&out).unwrap();
        let recorder = Recorder::create(&out, true, clock.epoch_us).unwrap();
        let markets = Arc::new(vec![market(Kind::Btc15m, "1", "2")]);
        let tokens = token_map(&markets);
        let token = tokens.get("1").unwrap().clone();
        let (tx, rx) = mpsc::channel(CAPACITY);
        let (controls, control_rx) = mpsc::unbounded_channel();
        let (_stx, stop) = watch::channel(Some(Stop {
            at: 2 * SEC,
            reason: "ctrl_c",
        }));
        controls
            .send(EventAt {
                at: SEC,
                event: Event::PolyMarkets(markets),
            })
            .unwrap();
        for (at, venue, bid, ask) in [
            (SEC, Venue::DeribitQuote, 99.0, 101.0),
            (SEC, Venue::PolyBook, 0.39, 0.41),
            (1_500_000, Venue::DeribitQuote, 99.10, 101.10),
            (1_600_000, Venue::PolyPc, 0.42, 0.44),
            (2_100_000, Venue::PolyPc, 0.49, 0.51), // stamped after the stop
        ] {
            let mut t = Tick::new(venue, at, at - 1);
            t.bid = Some(bid);
            t.ask = Some(ask);
            if venue.feed() == Feed::Poly {
                t.token = Some(token.clone());
                t.book_update = true;
            }
            tx.try_send(EventAt {
                at,
                event: Event::Tick(t),
            })
            .unwrap();
        }
        drop(tx);
        drop(controls);
        aggregate(
            recorder,
            rx,
            control_rx,
            stop,
            clock,
            3 * SEC,
            Arc::default(),
            out.clone(),
        )
        .await
        .unwrap();
        let report: Value =
            serde_json::from_reader(File::open(out.join("summary.json")).unwrap()).unwrap();
        assert_eq!(report["stop_reason"], "ctrl_c");
        assert_eq!(report["duration_sec"], 1.0);
        assert_eq!(report["polymarket"]["total_messages"], 2);
        assert_eq!(report["shadow_v4_1"]["signal_count"], 2);
        let rows: Vec<_> = csv::Reader::from_path(out.join("shadow_signals.csv"))
            .unwrap()
            .records()
            .map(Result::unwrap)
            .collect();
        assert_eq!(rows.len(), 2);
        for r in rows {
            assert!((r[22].parse::<f64>().unwrap() - 0.03).abs() < 1e-10);
            assert!((r[23].parse::<f64>().unwrap() - 0.03).abs() < 1e-10);
            assert_eq!(&r[24], "");
        }
        for path in [
            "ticks.csv",
            "shadow_signals.csv",
            "lead_lag.csv",
            "summary.json",
        ] {
            fs::remove_file(out.join(path)).unwrap();
        }
        fs::remove_dir(out).unwrap();
    }

    #[test]
    fn handles_binance_timestamp_asymmetry_and_coinbase_microseconds() {
        let mut ticks = Vec::new();
        for (feed, input) in [
            (
                Feed::Spot,
                json!({"stream":"btcusdt@bookTicker","data":{"b":"100","a":"101","E":123}}),
            ),
            (
                Feed::Spot,
                json!({"stream":"btcusdt@aggTrade","data":{"p":"100","q":"0.3","m":true,"E":123,"T":120}}),
            ),
            (
                Feed::FuturesBook,
                json!({"stream":"btcusdt@bookTicker","data":{"b":"100","a":"101","E":123,"T":120}}),
            ),
            (
                Feed::FuturesTrade,
                json!({"stream":"btcusdt@aggTrade","data":{"p":"100","q":"0.3","m":false,"E":123,"T":120}}),
            ),
            (
                Feed::Coinbase,
                json!({"type":"ticker","time":"1970-01-01T00:00:01.123456Z","best_bid":"100","best_ask":"102"}),
            ),
        ] {
            parse_public(feed, 999, &input, &mut |t| ticks.push(t));
        }
        assert_eq!(ticks.len(), 5);
        assert_eq!(
            (ticks[0].exch_ts_us, ticks[0].paired_quote()),
            (0, Some((100.0, 101.0)))
        );
        assert_eq!(
            (ticks[1].exch_ts_us, ticks[1].txn_ts_us, ticks[1].side),
            (123_000, 120_000, "sell")
        );
        assert_eq!(
            (ticks[2].exch_ts_us, ticks[2].txn_ts_us),
            (123_000, 120_000)
        );
        assert_eq!(
            (ticks[3].venue, ticks[3].side),
            (Venue::BinanceFutTrade, "buy")
        );
        assert_eq!(ticks[4].exch_ts_us, 1_123_456);
    }

    #[test]
    fn handles_deribit_quote_and_multiple_trades() {
        let mut ticks = Vec::new();
        parse_public(
            Feed::Deribit,
            123,
            &json!({"method":"subscription","params":{"channel":"quote.BTC-PERPETUAL",
            "data":{"timestamp":100,"best_bid_price":100.0,"best_ask_price":101.0}}}),
            &mut |t| ticks.push(t),
        );
        parse_public(
            Feed::Deribit,
            124,
            &json!({"method":"subscription","params":{"channel":"trades.BTC-PERPETUAL.100ms",
            "data":[{"timestamp":100,"price": 100.0,"amount":10,"direction":"buy"},{"timestamp":101,"price": 101.0,"amount":11,"direction":"sell"}]}}),
            &mut |t| ticks.push(t),
        );
        assert_eq!(ticks.len(), 3);
        assert_eq!(ticks[0].paired_quote(), Some((100.0, 101.0)));
        assert_eq!(
            (ticks[2].recv_ts_us, ticks[2].exch_ts_us, ticks[2].side),
            (124, 101_000, "sell")
        );
    }

    #[test]
    fn poly_snapshots_and_deltas_keep_token_identity_and_empty_sides() {
        let token = Arc::new(Token {
            asset_id: Arc::from("1"),
            symbol: "market:Up".into(),
        });
        let tokens = HashMap::from([(token.asset_id.clone(), token)]);
        let mut ticks = Vec::new();
        let book = json!({"event_type":"book","asset_id":"1","timestamp":"123",
            "bids":[{"price":"0.2"},{"price":"0.4"}],"asks":[{"price":"0.9"},{"price":"0.6"}]});
        let empty = json!({"event_type":"book","asset_id":"1","timestamp":"124","bids":[],"asks":[{"price":"0.6"}]});
        parse_poly(200, &book, &tokens, &mut |t| ticks.push(t));
        parse_poly(201, &json!([book, empty]), &tokens, &mut |t| ticks.push(t));
        parse_poly(
            202,
            &json!({"event_type":"price_change","timestamp":"125","price_changes":[
            {"asset_id":"1","best_bid":"0.41","best_ask":"0.60","price":"0.41","size":"5","side":"BUY"},
            {"asset_id":"unsubscribed","best_bid":"0.41","best_ask":"0.60"}]}),
            &tokens,
            &mut |t| ticks.push(t),
        );
        parse_poly(
            203,
            &json!({"event_type":"best_bid_ask","timestamp":"126","asset_id":"1","best_bid":"0.42","best_ask":"0.6"}),
            &tokens,
            &mut |t| ticks.push(t),
        );
        parse_poly(
            204,
            &json!({"event_type":"last_trade_price","timestamp":"127","asset_id":"1","price":"0.43","size":"5","side":"SELL"}),
            &tokens,
            &mut |t| ticks.push(t),
        );
        assert_eq!(ticks.len(), 6);
        assert_eq!(ticks[0].paired_quote(), Some((0.4, 0.6)));
        assert_eq!(ticks[1].paired_quote(), ticks[0].paired_quote());
        assert!(ticks[2].book_update && ticks[2].paired_quote().is_none());
        assert_eq!(
            (
                ticks[3].symbol(),
                ticks[3].exch_ts_us,
                ticks[3].venue,
                ticks[3].side
            ),
            ("market:Up", 125_000, Venue::PolyPc, "buy")
        );
        assert_eq!(ticks[4].venue, Venue::PolyBba);
        assert!(!ticks[5].book_update && ticks[5].venue == Venue::PolyTrade);
    }

    #[test]
    fn reorders_feed_races_and_preserves_fifo_for_same_frame_time() {
        let rows = [(100, 0), (102, 1), (99, 2), (102, 3)];
        let mut heap = BinaryHeap::new();
        for (at, serial) in rows {
            heap.push(Queued {
                at,
                serial,
                event: Event::Offline(Feed::Poly),
            });
        }
        let out: Vec<_> = std::iter::from_fn(|| heap.pop())
            .map(|q| (q.at, q.serial))
            .collect();
        assert_eq!(out, [(99, 2), (100, 0), (102, 1), (102, 3)]);
    }
}
