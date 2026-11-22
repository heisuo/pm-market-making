//! Deterministic V4.1 decisions. Inputs are receive-time observations; no network or wall clock.
use std::collections::VecDeque;

use crate::{
    clob_auth::{OrderType, Side},
    shadow_v41::norm_inv,
};

pub const SEC: i64 = 1_000_000;
pub const TICK_US: i64 = 50_000;
const VOL_US: i64 = 5 * SEC;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Token {
    Up = 0,
    Down = 1,
}
impl Token {
    pub const ALL: [Self; 2] = [Self::Up, Self::Down];
    pub fn name(self) -> &'static str {
        match self {
            Self::Up => "Up",
            Self::Down => "Down",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Entry,
    TakeProfit,
    Snipe,
    Dust,
    Unwind,
}
impl Role {
    pub fn name(self) -> &'static str {
        match self {
            Self::Entry => "entry",
            Self::TakeProfit => "take_profit",
            Self::Snipe => "snipe",
            Self::Dust => "dust",
            Self::Unwind => "unwind",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Order {
    pub token: Token,
    pub side: Side,
    pub role: Role,
    pub kind: OrderType,
    pub price_c: i32,
    pub size_h: u64,
}

impl Order {
    pub fn price(self) -> f64 {
        self.price_c as f64 / 100.0
    }
    pub fn qty(self) -> f64 {
        self.size_h as f64 / 100.0
    }
    pub fn amounts(self) -> Option<(u64, u64)> {
        if !(1..=99).contains(&self.price_c) {
            return None;
        }
        let min = if self.kind == OrderType::Fak && self.side == Side::Sell {
            100
        } else {
            500
        };
        if self.size_h < min {
            return None;
        }
        let shares = self.size_h.checked_mul(10_000)?;
        let quote = self.size_h.checked_mul(self.price_c as u64 * 100)?;
        if self.kind == OrderType::Fak && self.side == Side::Buy && quote < 1_000_000 {
            return None;
        }
        Some(if self.side == Side::Buy {
            (quote, shares)
        } else {
            (shares, quote)
        })
    }

    fn bearish(self) -> bool {
        (self.token == Token::Up) == (self.side == Side::Sell)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    SubmitFak(Order),
    SubmitGtx(Order),
    CancelOrder(String),
    CancelAll(&'static str),
    HaltKillSwitch(&'static str),
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Top {
    /// Executable whole-cent limits; depth always refers to the exact raw L1.
    pub bid: Option<(i32, f64)>,
    pub ask: Option<(i32, f64)>,
    pub exact_bid: Option<(i32, f64)>, // units of 0.0001 pUSD
    pub exact_ask: Option<(i32, f64)>,
}
impl Top {
    fn raw_bid(self) -> Option<(i32, f64)> {
        self.exact_bid
            .or_else(|| self.bid.map(|(p, q)| (p * 100, q)))
    }
    fn raw_ask(self) -> Option<(i32, f64)> {
        self.exact_ask
            .or_else(|| self.ask.map(|(p, q)| (p * 100, q)))
    }
    pub fn l1(self) -> (Option<(f64, f64)>, Option<(f64, f64)>) {
        let convert = |(p, q): (i32, f64)| (p as f64 / 10_000.0, q);
        (self.raw_bid().map(convert), self.raw_ask().map(convert))
    }
    pub fn mid(self) -> Option<f64> {
        let (b, a) = (self.raw_bid()?.0, self.raw_ask()?.0);
        (b < a).then_some((b + a) as f64 / 20_000.0)
    }
    fn spread(self) -> Option<f64> {
        let (b, a) = (self.raw_bid()?.0, self.raw_ask()?.0);
        (b < a).then_some((a - b) as f64 / 10_000.0)
    }
}
#[derive(Clone, Copy)]
pub struct Config {
    pub base_qty: f64,
    pub boost_qty: f64,
    pub max_pos: f64,
    pub dyn_l1_frac: f64,
    pub max_spread_open: f64,
    pub tp_base: f64,
    pub tp_reprice_ms: u64,
    pub daily_loss_limit: f64,
    pub fee_soft: f64,
    pub fee_hard: f64,
    pub regime_gate: bool,
}

#[derive(Clone, Debug)]
pub struct Resting {
    pub id: String,
    pub order: Order,
    pub sent_at: i64,
    pub remaining: f64,
}

pub struct Tick<'a> {
    pub now: i64,
    pub slot_s: i64,
    pub end_s: i64,
    pub poly_at: Option<i64>,
    pub top: [Top; 2],
    pub balances: [f64; 2],
    pub pusd: f64,
    pub fees: f64,
    pub daily_pnl: f64,
    pub resting: &'a [Resting],
    pub in_flight_ioc: bool,
    pub can_submit: bool,
    pub restricted: bool,
}

impl Tick<'_> {
    pub fn net(&self) -> f64 {
        self.balances[0] - self.balances[1]
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Signal {
    pub s250: f64,
    pub s500: f64,
    pub s1000: f64,
    pub drift: f64,
    pub fair: f64,
    pub mid: f64,
}

#[derive(Default)]
struct Vol {
    next: Option<i64>,
    prev: Option<f64>,
    squares: VecDeque<(i64, f64)>,
    sum: f64,
}

impl Vol {
    fn advance(&mut self, at: i64, quote: Option<Quote>) {
        let mut next = *self
            .next
            .get_or_insert(at.div_euclid(VOL_US) * VOL_US + VOL_US);
        if next + 180 * VOL_US < at {
            self.prev = None;
            self.squares.clear();
            self.sum = 0.0;
            next = at.div_euclid(VOL_US) * VOL_US;
        }
        while next <= at {
            let price = quote.filter(|q| q.fresh(next)).map(|q| q.mid);
            if let (Some(a), Some(b)) = (self.prev, price) {
                let squared = (b / a).ln().powi(2);
                self.sum += squared;
                self.squares.push_back((next, squared));
            }
            self.prev = price;
            next += VOL_US;
        }
        self.next = Some(next);
        while self
            .squares
            .front()
            .is_some_and(|(t, _)| *t <= at - 180 * VOL_US)
        {
            self.sum -= self.squares.pop_front().expect("front exists").1;
        }
        if self.squares.is_empty() {
            self.sum = 0.0;
        }
    }

    fn sigma(&self) -> f64 {
        0.00028_f64.max(5.5 * (self.sum.max(0.0) / (self.squares.len().max(1) as f64 * 5.0)).sqrt())
    }
}

#[derive(Clone, Copy)]
struct Quote {
    at: i64,
    mid: f64,
    imb: f64,
}
impl Quote {
    fn fresh(self, at: i64) -> bool {
        (0..=3_500_000).contains(&(at - self.at))
    }
}

pub fn fee(price: f64) -> f64 {
    0.05 * price * (1.0 - price)
}

fn size_floor(qty: f64) -> u64 {
    // Add less than a millionth of a base unit solely for binary-float error
    // when reading exact hundredths from decimal venue quantities.
    (qty * 100.0 + 1e-9).floor().max(0.0) as u64
}

pub struct Strategy {
    cfg: Config,
    quote: Option<Quote>,
    vol: Vol,
    history: VecDeque<(i64, f64, f64)>,
    pub signal: Option<Signal>,
    slot: Option<i64>,
    healthy_since: Option<i64>,
    last_poly_seen: Option<i64>,
    paused_until: i64,
    shield_until: [i64; 2], // bullish, bearish
    last_snipe: i64,
    last_unwind: i64,
    last_dust: i64,
    bad_http: u8,
    r5_cancel: bool,
    last_bulk: Option<&'static str>,
    unwind_done_cancel: bool,
    oversize_cancel: bool,
    regime: VecDeque<(f64, f64)>,
    pub regime_scale: f64,
}

impl Strategy {
    pub fn new(cfg: Config) -> Self {
        Self {
            cfg,
            quote: None,
            vol: Vol::default(),
            history: VecDeque::with_capacity(161),
            signal: None,
            slot: None,
            healthy_since: None,
            last_poly_seen: None,
            paused_until: 0,
            shield_until: [0; 2],
            last_snipe: -10 * SEC,
            last_unwind: -10 * SEC,
            last_dust: -10 * SEC,
            bad_http: 0,
            r5_cancel: false,
            last_bulk: None,
            unwind_done_cancel: false,
            oversize_cancel: false,
            regime: VecDeque::new(),
            regime_scale: 1.0,
        }
    }

    pub fn deribit(&mut self, at: i64, mid: f64, imb: f64) {
        if !mid.is_finite()
            || mid <= 0.0
            || !imb.is_finite()
            || self.quote.is_some_and(|q| at < q.at)
        {
            return;
        }
        if self.quote.is_some_and(|q| !q.fresh(at)) {
            self.invalidate_feeds();
        }
        self.vol.advance(at - 1, self.quote);
        self.quote = Some(Quote { at, mid, imb });
    }

    pub fn deribit_heartbeat(&mut self, at: i64) {
        if let Some(q) = self.quote.as_mut() {
            if at >= q.at && at - q.at <= 3_500_000 {
                q.at = at;
            }
        }
    }

    pub fn invalidate_feeds(&mut self) {
        self.healthy_since = None;
        self.history.clear();
        self.signal = None;
    }

    pub fn deribit_offline(&mut self, at: i64) {
        self.vol.advance(at, self.quote);
        self.quote = None;
        self.invalidate_feeds();
    }

    pub fn observe_http(&mut self, at: i64, failed: bool, rtt_ms: f64) {
        if failed || rtt_ms > 250.0 {
            self.bad_http += 1;
            if self.bad_http == 5 {
                self.bad_http = 0;
                if at >= self.paused_until {
                    self.paused_until = at + 30 * SEC;
                    self.r5_cancel = true;
                }
            }
        } else {
            self.bad_http = 0;
        }
    }

    pub fn take_http_pause(&mut self) -> Option<Action> {
        if std::mem::take(&mut self.r5_cancel) {
            self.last_bulk = Some("R5_http_pause");
            Some(Action::CancelAll("R5_http_pause"))
        } else {
            None
        }
    }

    pub fn close_market(&mut self, pnl: f64, volume: f64) {
        if !self.cfg.regime_gate {
            return;
        }
        if self.regime.len() == 32 {
            self.regime.pop_front();
        }
        self.regime.push_back((pnl, volume));
        if self.regime.len() == 32 {
            let (p, v) = self
                .regime
                .iter()
                .fold((0.0, 0.0), |(p, v), (dp, dv)| (p + dp, v + dv));
            let bps = p / v.max(1.0) * 10_000.0;
            if self.regime_scale == 1.0 {
                if bps < -30.0 || p / 32.0 < -0.10 * (self.cfg.base_qty / 20.0) {
                    self.regime_scale = 0.2;
                }
            } else if bps > 100.0 {
                self.regime_scale = 1.0;
            }
        }
    }

    fn ago(&self, now: i64, lag_us: i64) -> Option<(f64, f64)> {
        let target = now - lag_us;
        // The closest point must be one of the two neighbors of the target.
        let split = self.history.partition_point(|&(ts, _, _)| ts <= target);
        let past = split
            .checked_sub(1)
            .and_then(|i| self.history.get(i))
            .filter(|&&(ts, _, _)| ts >= target - 250_000);
        let future = self
            .history
            .get(split)
            .filter(|&&(ts, _, _)| ts <= target + 15_000);
        match (past, future) {
            (Some(a), Some(b)) if b.0 - target < target - a.0 => Some(b),
            (a, b) => a.or(b),
        }
        .map(|&(_, d, m)| (d, m))
    }

    fn signal(&mut self, now: i64, rem: f64, mid: Option<f64>) -> Option<Signal> {
        if self.history.back().is_some_and(|&(ts, _, _)| now < ts) {
            return self.signal;
        }
        let (Some(q), Some(mid)) = (self.quote.filter(|q| q.fresh(now)), mid) else {
            self.history.clear();
            return None;
        };
        if self
            .history
            .back()
            .is_some_and(|&(ts, _, _)| now - ts > 500_000)
        {
            self.history.clear();
        }
        while self
            .history
            .front()
            .is_some_and(|&(ts, _, _)| now - ts > 1_600_000)
        {
            self.history.pop_front();
        }
        if self
            .history
            .back()
            .is_none_or(|&(ts, _, _)| now - ts >= 10_000)
        {
            self.history.push_back((now, q.mid, mid));
        }
        let (db250, _) = self.ago(now, 5 * TICK_US)?;
        let (db500, old_mid) = self.ago(now, 10 * TICK_US)?;
        let (db1000, _) = self.ago(now, 20 * TICK_US)?;
        let z = norm_inv(mid.clamp(0.05, 0.95));
        let delta = (-0.5 * z * z).exp()
            / (std::f64::consts::TAU.sqrt() * self.vol.sigma() * rem.max(10.0).sqrt());
        let [s250, s500, s1000] = [db250, db500, db1000].map(|old| delta * (q.mid / old).ln());
        let drift = mid - old_mid;
        let fair = (mid + 1.15 * s500 + 0.45 * s250 + 0.65 * drift).clamp(0.01, 0.99);
        Some(Signal {
            s250,
            s500,
            s1000,
            drift,
            fair,
            mid,
        })
    }

    fn bulk(&mut self, reason: &'static str) -> Option<Action> {
        let changed = self.last_bulk != Some(reason);
        self.last_bulk = Some(reason);
        changed.then_some(Action::CancelAll(reason))
    }

    fn fresh_poly_at(now: i64, poly_at: Option<i64>) -> Option<i64> {
        poly_at.filter(|at| (0..=2 * SEC).contains(&(now - *at)))
    }

    fn stale_reason(&self, now: i64, fresh_poly: bool) -> Option<&'static str> {
        match (self.quote.is_some_and(|q| q.fresh(now)), fresh_poly) {
            (false, false) => Some("R4_stale_both"),
            (false, true) => Some("R4_stale_deribit"),
            (true, false) => Some("R4_stale_poly"),
            (true, true) => None,
        }
    }

    /// Inspect the R4 condition without consuming its one-shot cancel action.
    pub fn stale_feed_reason(&self, now: i64, poly_at: Option<i64>) -> Option<&'static str> {
        self.stale_reason(now, Self::fresh_poly_at(now, poly_at).is_some())
    }

    pub fn tick(&mut self, t: &Tick<'_>) -> Option<Action> {
        self.vol.advance(t.now, self.quote);
        if self.slot != Some(t.slot_s) {
            self.slot = Some(t.slot_s);
            self.invalidate_feeds();
            self.shield_until = [0; 2];
            self.last_snipe = -10 * SEC;
            self.last_dust = -10 * SEC;
            self.last_unwind = -10 * SEC;
            self.unwind_done_cancel = false;
            self.oversize_cancel = false;
            self.last_bulk = None;
            self.last_poly_seen = None;
        }
        if t.restricted {
            return Some(Action::HaltKillSwitch("R8_restricted"));
        }
        if t.daily_pnl <= -self.cfg.daily_loss_limit {
            return Some(Action::HaltKillSwitch("R7_daily_loss"));
        }
        let fresh_poly = Self::fresh_poly_at(t.now, t.poly_at);
        if let Some(at) = fresh_poly {
            if self.last_poly_seen.is_some_and(|old| at - old > 2 * SEC) {
                self.invalidate_feeds();
            }
            self.last_poly_seen = Some(at);
        }
        let stale = self.stale_reason(t.now, fresh_poly.is_some());
        if stale.is_some() {
            self.invalidate_feeds();
        }
        if let Some(cancel) = self.take_http_pause() {
            return Some(cancel);
        }
        let rem = (t.end_s * SEC - t.now) as f64 / SEC as f64;
        // During the first 3s warmup of a newly attached 15m slot, waiting ~50ms for the
        // first Market WS delta is normal; emit one slot_guard instead of false R4_stale_poly.
        if t.now - t.slot_s * SEC < 3 * SEC
            && self.last_poly_seen.is_none()
            && stale == Some("R4_stale_poly")
        {
            return self.bulk("slot_guard");
        }
        if let Some(reason) = stale {
            return self.bulk(reason);
        }
        let since = *self.healthy_since.get_or_insert(t.now);
        if t.now - t.slot_s * SEC < 3 * SEC || rem <= 2.0 {
            return self.bulk("slot_guard");
        }
        self.signal = self.signal(t.now, rem, t.top[0].mid());
        if t.now < self.paused_until || t.now - since < 5 * SEC {
            return None;
        }
        self.last_bulk = None;
        if t.net().abs() > self.cfg.max_pos + 1e-6 {
            if !self.oversize_cancel {
                self.oversize_cancel = true;
                return Some(Action::CancelAll("R3_max_pos"));
            }
            if t.can_submit && !t.in_flight_ioc && t.now - self.last_unwind >= 500_000 {
                let token = if t.net() > 0.0 {
                    Token::Up
                } else {
                    Token::Down
                };
                if let Some((bid, _)) = t.top[token as usize].bid {
                    let slip = if rem <= 5.0 { 3 } else { 1 };
                    if let Some(o) = self.sell(
                        t,
                        token,
                        OrderType::Fak,
                        Role::Unwind,
                        (bid - slip).max(1),
                        (t.net().abs() - self.cfg.max_pos).max(1.0),
                    ) {
                        self.last_unwind = t.now;
                        return Some(Action::SubmitFak(o));
                    }
                }
            }
            return None;
        }
        self.oversize_cancel = false;
        if rem <= 20.0 {
            if !self.unwind_done_cancel {
                self.unwind_done_cancel = true;
                return Some(Action::CancelAll("R2_unwind"));
            }
            if t.can_submit && !t.in_flight_ioc && t.now - self.last_unwind >= 500_000 {
                for token in Token::ALL {
                    if let Some((bid, _)) = t.top[token as usize].bid {
                        let slip = if rem <= 5.0 { 3 } else { 1 };
                        if let Some(o) = self.sell(
                            t,
                            token,
                            OrderType::Fak,
                            Role::Unwind,
                            (bid - slip).max(1),
                            f64::INFINITY,
                        ) {
                            self.last_unwind = t.now;
                            return Some(Action::SubmitFak(o));
                        }
                    }
                }
            }
            return None;
        }
        self.decide(t, rem)
    }

    fn sell(
        &self,
        t: &Tick<'_>,
        token: Token,
        kind: OrderType,
        role: Role,
        price_c: i32,
        target: f64,
    ) -> Option<Order> {
        let direction = if token == Token::Up { 1.0 } else { -1.0 };
        let net_headroom = self.cfg.max_pos + direction * t.net();
        let size_h = size_floor(t.balances[token as usize].min(target).min(net_headroom));
        let o = Order {
            token,
            side: Side::Sell,
            kind,
            role,
            price_c,
            size_h,
        };
        o.amounts().map(|_| o)
    }

    fn buy(
        &self,
        t: &Tick<'_>,
        token: Token,
        kind: OrderType,
        role: Role,
        price_c: i32,
        target: f64,
    ) -> Option<Order> {
        if !(1..=99).contains(&price_c) {
            return None;
        }
        // Include all outstanding same-direction buys in the position bound.
        // Opposite fills cannot be assumed to occur before this one.
        let current = if token == Token::Up {
            t.net()
        } else {
            -t.net()
        };
        let reserve = t
            .resting
            .iter()
            .filter(|r| r.order.token == token && r.order.side == Side::Buy)
            .map(|r| r.remaining)
            .sum::<f64>();
        let reserve_quote: f64 = t
            .resting
            .iter()
            .filter(|r| r.order.side == Side::Buy)
            .map(|r| r.remaining * r.order.price())
            .sum();
        let limit = self.cfg.max_pos - current - reserve;
        let top = t.top[token as usize];
        let qty_l1 = if self.cfg.dyn_l1_frac > 0.0 {
            if kind == OrderType::Fak {
                top.ask
            } else {
                top.bid
            }
            .map_or(0.0, |(_, q)| (q * self.cfg.dyn_l1_frac).floor())
        } else {
            f64::INFINITY
        };
        let mut size_h = size_floor(target.min(qty_l1).min(limit));
        if size_h < 500 {
            return None;
        }
        if kind == OrderType::Fak && size_h * (price_c as u64) < 10_000 {
            let min = 10_000_u64.div_ceil(price_c as u64).div_ceil(100) * 100;
            if min > size_floor(limit.min(qty_l1)) {
                return None;
            }
            size_h = min;
        }
        let o = Order {
            token,
            side: Side::Buy,
            role,
            kind,
            price_c,
            size_h,
        };
        let (quote, _) = o.amounts()?;
        (t.pusd - reserve_quote >= quote as f64 / 1_000_000.0 + 2.0).then_some(o)
    }

    fn decide(&mut self, t: &Tick<'_>, rem: f64) -> Option<Action> {
        let now = t.now;
        let hard = t.fees >= self.cfg.fee_hard;
        let soft = t.fees >= self.cfg.fee_soft;
        let sig = self.signal;
        let danger = sig.map_or([false; 2], |s| {
            [
                s.s250 < -0.0018 || s.s500 < -0.0032 || s.drift < -0.0075,
                s.s250 > 0.0018 || s.s500 > 0.0032 || s.drift > 0.0075,
            ]
        });
        for (until, dangerous) in self.shield_until.iter_mut().zip(danger) {
            if dangerous {
                *until = now + 700_000;
            }
        }
        for r in t.resting {
            let idx = usize::from(r.order.bearish());
            if danger[idx] {
                return Some(Action::CancelOrder(r.id.clone()));
            }
            if r.order.role == Role::Entry {
                let dir = if r.order.token == Token::Up {
                    1.0
                } else {
                    -1.0
                };
                let active = sig.is_some_and(|s| {
                    (0.12..=0.88).contains(&s.mid)
                        && dir * s.s500 >= 0.0075
                        && dir * s.s250 > 0.0
                        && self.quote.is_some_and(|q| dir * q.imb > -0.10)
                });
                if !active || now - r.sent_at >= 450_000 || hard || rem <= 75.0 {
                    return Some(Action::CancelOrder(r.id.clone()));
                }
            }
        }
        let s = sig?;
        if t.in_flight_ioc || !t.can_submit {
            return None;
        }
        let imbalance = self.quote?.imb;
        let exposure = (0.12..=0.88).contains(&s.mid) && rem > 75.0 && !hard;
        let bullish = s.s500 > 0.0;
        let (opening, reducing, sign) = if bullish {
            (Token::Up, Token::Down, 1.0)
        } else {
            (Token::Down, Token::Up, -1.0)
        };
        let r_index = reducing as usize;
        let open_index = opening as usize;
        let f = |token| {
            if token == Token::Up {
                s.fair
            } else {
                1.0 - s.fair
            }
        };
        let resting = |token| t.resting.iter().find(|r| r.order.token == token);
        let send = |o: Order| {
            if let Some(r) = resting(o.token) {
                if o.kind == OrderType::Fak
                    || r.order.side != o.side
                    || r.order.price_c != o.price_c
                {
                    Some(Action::CancelOrder(r.id.clone()))
                } else {
                    None
                }
            } else if o.kind == OrderType::Fak {
                Some(Action::SubmitFak(o))
            } else {
                Some(Action::SubmitGtx(o))
            }
        };
        let target = |qty: f64| (qty * if soft { 0.5 } else { 1.0 } * self.regime_scale).max(5.0);
        if exposure
            && s.s500.abs() >= 0.0105
            && sign * s.s250 > 0.0
            && sign * s.s1000 > 0.0
            && sign * imbalance > -0.15
            && now - self.last_snipe >= if soft { 4 * SEC } else { 1_200_000 }
        {
            let q = target(if s.s500.abs() >= 0.0189 {
                self.cfg.boost_qty
            } else {
                self.cfg.base_qty
            });
            let mut order = None;
            if t.balances[r_index] >= 1.0 {
                if let Some((bid, _)) = t.top[r_index].bid {
                    let px = bid as f64 / 100.0;
                    if px - f(reducing) - fee(px) >= 0.0039 {
                        order = self.sell(t, reducing, OrderType::Fak, Role::Snipe, bid, q);
                    }
                }
            } else if let Some((ask, _)) = t.top[open_index].ask {
                let px = ask as f64 / 100.0;
                if ask <= 88
                    && t.top[open_index]
                        .spread()
                        .is_some_and(|spread| spread <= self.cfg.max_spread_open)
                    && f(opening) - px - fee(px) >= 0.0065
                {
                    order = self.buy(t, opening, OrderType::Fak, Role::Snipe, ask, q);
                }
            }
            if let Some(action) = order.and_then(send) {
                if matches!(action, Action::SubmitFak(_)) {
                    self.last_snipe = now;
                }
                return Some(action);
            }
        }

        let p = s.mid.clamp(0.05, 0.95);
        let q = (t.net() / self.cfg.max_pos).clamp(-1.5, 1.5);
        let skew = (4.0 * p * (1.0 - p)).max(0.25) * (0.030 * q + 0.025 * q.signum() * q * q);
        let tp = self.cfg.tp_base * (rem / 240.0).clamp(0.35, 1.0);
        for token in Token::ALL {
            let i = token as usize;
            let Some((bid, _)) = t.top[i].bid else {
                continue;
            };
            let reversal = if token == Token::Up {
                s.s500 < -0.004
            } else {
                s.s500 > 0.004
            };
            if (1.0..5.0).contains(&t.balances[i]) && reversal && now - self.last_dust >= 500_000 {
                if let Some(action) = self
                    .sell(t, token, OrderType::Fak, Role::Dust, bid, f64::INFINITY)
                    .and_then(send)
                {
                    if matches!(action, Action::SubmitFak(_)) {
                        self.last_dust = now;
                    }
                    return Some(action);
                }
            }
            if bid >= 99 || now < self.shield_until[usize::from(token == Token::Up)] {
                continue;
            }
            let raw = if reversal {
                (bid + 1).min(99)
            } else {
                let desired = f(token) + tp + if token == Token::Up { -skew } else { skew };
                ((desired * 100.0 - 1e-10).ceil() as i32)
                    .max(bid + 1)
                    .min(99)
            };
            if let Some(o) = self.sell(
                t,
                token,
                OrderType::Gtx,
                Role::TakeProfit,
                raw,
                f64::INFINITY,
            ) {
                if !reversal
                    && resting(token).is_some_and(|r| {
                        r.order.role == Role::TakeProfit
                            && r.order.side == o.side
                            && (r.order.price_c - o.price_c).abs() == 1
                            && now - r.sent_at < self.cfg.tp_reprice_ms as i64 * 1_000
                    })
                {
                    continue;
                }
                if let Some(action) = send(o) {
                    return Some(action);
                }
            }
        }
        if exposure
            && s.s500.abs() >= 0.0075
            && sign * s.s250 > 0.0
            && sign * imbalance > -0.10
            && now >= self.shield_until[usize::from(!bullish)]
            && sign * t.net() < self.cfg.max_pos - 0.5 * self.cfg.base_qty
            && t.balances[r_index] < 1.0
        {
            let book = t.top[open_index];
            if let (Some((bid, _)), Some((ask, _))) = (book.bid, book.ask) {
                return self
                    .buy(
                        t,
                        opening,
                        OrderType::Gtx,
                        Role::Entry,
                        bid.min(ask - 1),
                        target(self.cfg.base_qty),
                    )
                    .and_then(send);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> Config {
        Config {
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
        }
    }
    fn top(bid: i32, ask: i32, q: f64) -> Top {
        Top {
            bid: Some((bid, q)),
            ask: Some((ask, q)),
            ..Top::default()
        }
    }
    fn input(at: i64) -> Tick<'static> {
        Tick {
            now: at,
            slot_s: 0,
            end_s: 900,
            poly_at: Some(at),
            top: [top(49, 52, 14.7), top(48, 51, 14.7)],
            balances: [0.0; 2],
            pusd: 100.0,
            fees: 0.0,
            daily_pnl: 0.0,
            resting: &[],
            in_flight_ioc: false,
            can_submit: true,
            restricted: false,
        }
    }
    fn signal(s: &mut Strategy, at: i64, strength: f64) {
        s.deribit(at, 90_000.0, 0.0);
        s.signal = Some(Signal {
            s250: strength * 0.5,
            s500: strength,
            s1000: strength * 2.0,
            drift: 0.0,
            fair: 0.5 + strength.signum() * 0.15,
            mid: 0.50,
        });
    }
    fn command(action: Option<Action>) -> Order {
        match action {
            Some(Action::SubmitFak(o) | Action::SubmitGtx(o)) => o,
            x => panic!("wanted order, got {x:?}"),
        }
    }

    #[test]
    fn integer_amounts_check_price_sizes_and_dollar_floor() {
        let mut o = Order {
            token: Token::Up,
            side: Side::Buy,
            role: Role::Entry,
            kind: OrderType::Gtx,
            price_c: 37,
            size_h: 513,
        };
        assert_eq!(o.amounts(), Some((1_898_100, 5_130_000)));
        o.side = Side::Sell;
        assert_eq!(o.amounts(), Some((5_130_000, 1_898_100)));
        o.size_h = 499;
        assert_eq!(o.amounts(), None);
        o.kind = OrderType::Fak;
        o.size_h = 100;
        assert_eq!(o.amounts(), Some((1_000_000, 370_000)));
        o.size_h = 99;
        assert_eq!(o.amounts(), None);
        o.side = Side::Buy;
        o.price_c = 19;
        o.size_h = 500;
        assert_eq!(o.amounts(), None);
        o.size_h = 527;
        assert_eq!(o.amounts(), Some((1_001_300, 5_270_000)));
        o.price_c = 100;
        assert_eq!(o.amounts(), None);
    }

    #[test]
    fn vol_samples_only_causal_five_second_returns_and_expires_them() {
        let mut s = Strategy::new(cfg());
        s.deribit(4_900_000, 100.0, 0.0);
        s.vol.advance(5 * SEC, s.quote);
        s.deribit(9_900_000, 100.1, 0.0);
        assert_eq!(s.vol.sigma(), 0.00028);
        s.vol.advance(10 * SEC, s.quote);
        let sigma = 5.5 * 1.001_f64.ln() / 5.0_f64.sqrt();
        assert!((s.vol.sigma() - sigma).abs() < 1e-12);
        s.deribit(19_900_000, 120.0, 0.0);
        s.vol.advance(20 * SEC, s.quote);
        assert_eq!(s.vol.squares.len(), 1);
        s.vol.advance(910 * SEC, s.quote);
        assert_eq!(s.vol.sigma(), 0.00028);
    }

    #[test]
    fn ring_uses_same_slot_50ms_samples_and_exact_lookback() {
        let mut s = Strategy::new(cfg());
        for i in 0..=20 {
            let now = 10 * SEC + i * TICK_US;
            s.deribit(now, 100.0 + (i as f64) * 0.001, 0.0);
            let t = input(now);
            s.tick(&t);
        }
        let x = s.signal.unwrap();
        let mid = 0.505;
        let z = norm_inv(mid);
        let delta =
            (-0.5 * z * z).exp() / (std::f64::consts::TAU.sqrt() * 0.00028 * 889_f64.sqrt());
        assert_eq!(
            x.s250.to_bits(),
            (delta * (100.020 / 100.015_f64).ln()).to_bits()
        );
        assert_eq!(
            x.s500.to_bits(),
            (delta * (100.020 / 100.010_f64).ln()).to_bits()
        );
        assert_eq!(
            x.s1000.to_bits(),
            (delta * (100.020 / 100.0_f64).ln()).to_bits()
        );
        assert_eq!(x.drift, 0.0);
        assert!((x.fair - (mid + 1.15 * x.s500 + 0.45 * x.s250)).abs() < 1e-12);
        let mut t = input(11 * SEC + TICK_US);
        t.slot_s = 11;
        s.tick(&t);
        assert!(s.signal.is_none());
    }

    #[test]
    fn live_signal_recomputes_within_sampling_interval_and_keeps_history_bounded() {
        let mut s = Strategy::new(cfg());
        let now = 12 * SEC;
        for at in (now - SEC..=now).step_by(TICK_US as usize) {
            s.deribit(at, 100.0, 0.0);
            s.tick(&input(at));
        }
        assert_eq!(s.signal.unwrap().s500, 0.0);
        for (elapsed, px, poly, samples) in [
            (0, 100.1, 0.51, 21),
            (9_999, 100.2, 0.52, 21),
            (10_000, 100.3, 0.53, 22),
        ] {
            let at = now + elapsed;
            s.deribit(at, px, 0.0);
            let mut t = input(at);
            t.top[0] = top((poly * 100.0) as i32 - 1, (poly * 100.0) as i32 + 1, 20.0);
            s.tick(&t);
            let x = s.signal.unwrap();
            assert_eq!(x.mid, poly);
            assert!((x.drift - (poly - 0.505)).abs() < 1e-12);
            let rem = (t.end_s * SEC - at) as f64 / SEC as f64;
            let z = norm_inv(poly);
            let delta =
                (-0.5 * z * z).exp() / (std::f64::consts::TAU.sqrt() * s.vol.sigma() * rem.sqrt());
            let expected = delta * (px / 100.0_f64).ln();
            assert_eq!([x.s250, x.s500, x.s1000], [expected; 3]);
            assert_eq!(
                x.fair,
                (poly + 1.15 * expected + 0.45 * expected + 0.65 * x.drift).clamp(0.01, 0.99)
            );
            assert_eq!(s.history.len(), samples);
        }
        assert_eq!(
            s.signal(now + 9_999, 888.0, Some(0.4)).unwrap().fair,
            s.signal.unwrap().fair
        );
        assert_eq!(s.history.back().unwrap().0, now + 10_000);
        for at in (now + 20_000..=now + 2 * SEC).step_by(10_000) {
            s.signal(at, 888.0, Some(0.5));
        }
        assert_eq!(s.history.len(), 161);
        assert_eq!(s.history.front().unwrap().0, now + 400_000);
        assert!(s
            .signal(now + 2 * SEC + 500_001, 888.0, Some(0.5))
            .is_none());
        assert_eq!(s.history.len(), 1);
        assert!(s.signal(now + 2 * SEC + 510_001, 888.0, None).is_none());
        assert!(s.history.is_empty());
        s.signal(now + 3 * SEC, 888.0, Some(0.5));
        assert_eq!(s.history.len(), 1);
        assert!(s.signal(now + 4 * SEC, 888.0, Some(0.5)).is_none());
        assert!(s.history.is_empty());
    }

    #[test]
    fn jittered_history_uses_nearest_at_all_three_lags_and_respects_the_window() {
        let now = 12 * SEC;
        for jitter in [-15_000, -5_000, 1_000, 5_000, 15_000] {
            let mut s = Strategy::new(cfg());
            for i in 0..20 {
                let offset = if [0, 10, 15].contains(&i) { jitter } else { 0 };
                let at = now - SEC + i * TICK_US + offset;
                s.deribit(at, 100.0 + i as f64, 0.0);
                assert!(s.signal(at, 888.0, Some(0.5)).is_none());
            }
            for (lag, expected) in [(250_000, 115.0), (500_000, 110.0), (SEC, 100.0)] {
                assert_eq!(s.ago(now, lag), Some((expected, 0.5)), "{jitter}");
            }
        }
        let mut s = Strategy::new(cfg());
        let target = now - SEC;
        s.history = [(target - 250_001, 1.0, 0.5), (target + 15_001, 2.0, 0.5)].into();
        s.deribit(now, 100.0, 0.0);
        assert!(s.ago(now, SEC).is_none());
        assert!(s.signal(now, 888.0, Some(0.5)).is_none());
        s.history = [(target - 250_000, 1.0, 0.5), (target + 15_001, 2.0, 0.5)].into();
        assert_eq!(s.ago(now, SEC), Some((1.0, 0.5)));
        s.history = [(target - 5_000, 1.0, 0.5), (target + 5_000, 2.0, 0.5)].into();
        assert_eq!(s.ago(now, SEC), Some((1.0, 0.5)));
        s.history = [(target - 5_000, 1.0, 0.5), (target + 4_999, 2.0, 0.5)].into();
        assert_eq!(s.ago(now, SEC), Some((2.0, 0.5)));
    }

    #[test]
    fn max3c_dyn_l1_r3_and_minimum_notional_apply_to_openings() {
        let mut s = Strategy::new(cfg());
        let mut t = input(10 * SEC);
        signal(&mut s, t.now, 0.025);
        let o = command(s.decide(&t, 400.0));
        assert_eq!((o.side, o.size_h, o.price_c), (Side::Buy, 700, 52));
        for (b, a, q, held, cash) in [
            (48, 52, 30.0, 0.0, 100.0),
            (49, 52, 9.99, 0.0, 100.0),
            (49, 52, 30.0, 10.01, 100.0),
            (49, 52, 30.0, 0.0, 4.0),
        ] {
            t.now += 2 * SEC;
            signal(&mut s, t.now, 0.025);
            t.top[0] = top(b, a, q);
            t.balances = [held, 0.0];
            t.pusd = cash;
            let action = s.decide(&t, 400.0);
            assert!(!matches!(
                action,
                Some(Action::SubmitFak(Order {
                    side: Side::Buy,
                    ..
                }))
            ));
        }
        t.top[0] = top(15, 18, 30.0);
        t.balances = [0.0; 2];
        t.pusd = 100.0;
        assert_eq!(
            s.buy(&t, Token::Up, OrderType::Fak, Role::Snipe, 18, 5.0)
                .unwrap()
                .size_h,
            600
        );
        t.balances[0] = 9.25;
        assert!(s
            .buy(&t, Token::Up, OrderType::Fak, Role::Snipe, 18, 5.0)
            .is_none());
    }

    #[test]
    fn reducing_snipe_and_dust_are_symmetric_zero_short_and_ignore_max3c() {
        for (sign, token) in [(1.0, Token::Down), (-1.0, Token::Up)] {
            let mut s = Strategy::new(cfg());
            let mut t = input(10 * SEC);
            t.balances[token as usize] = 2.79;
            t.top[token as usize] = top(49, 76, 20.0);
            signal(&mut s, t.now, sign * 0.023);
            let o = command(s.decide(&t, 400.0));
            assert_eq!(
                (o.token, o.side, o.kind, o.size_h),
                (token, Side::Sell, OrderType::Fak, 279)
            );
            t.now += 2 * SEC;
            signal(&mut s, t.now, sign * 0.005);
            let o = command(s.decide(&t, 400.0));
            assert_eq!(
                (o.token, o.role, o.kind, o.size_h),
                (token, Role::Dust, OrderType::Fak, 279)
            );
            t.now += 2 * SEC;
            signal(&mut s, t.now, 0.0);
            assert!(s.decide(&t, 400.0).is_none());
            t.balances[token as usize] = 0.99;
            assert!(s
                .sell(&t, token, OrderType::Fak, Role::Dust, 49, 10.0)
                .is_none());
        }
    }

    #[test]
    fn fee_breakers_ttl_and_shield_have_exact_priority_and_boundaries() {
        let mut s = Strategy::new(cfg());
        let mut t = input(10 * SEC);
        signal(&mut s, t.now, 0.019);
        t.top[0] = top(49, 52, 40.0);
        t.fees = 4.0;
        assert_eq!(command(s.decide(&t, 400.0)).size_h, 500);
        t.now += 4 * SEC - 1;
        assert_eq!(command(s.decide(&t, 400.0)).role, Role::Entry);
        t.now += 1;
        assert_eq!(command(s.decide(&t, 400.0)).size_h, 500);
        t.fees = 6.0;
        t.now += 4 * SEC;
        assert_eq!(s.decide(&t, 400.0), None);
        t.balances[1] = 5.0;
        // Isolate the fee gate from the independent directional shield.
        t.now += 700_000;
        signal(&mut s, t.now, 0.0);
        assert_eq!(command(s.decide(&t, 400.0)).role, Role::TakeProfit);
        t.fees = 0.0;
        t.balances = [0.0; 2];
        signal(&mut s, t.now, 0.019);
        let mk = Order {
            token: Token::Down,
            side: Side::Buy,
            role: Role::Entry,
            kind: OrderType::Gtx,
            price_c: 48,
            size_h: 500,
        };
        let row = Resting {
            id: "maker".into(),
            order: mk,
            sent_at: t.now - 100_000,
            remaining: 5.0,
        };
        let rows = [row];
        t.resting = &rows;
        assert_eq!(
            s.decide(&t, 400.0),
            Some(Action::CancelOrder("maker".into()))
        );
        assert_eq!(s.shield_until[1], t.now + 700_000);
        t.resting = &[];
        signal(&mut s, t.now, -0.008);
        assert_eq!(s.decide(&t, 400.0), None);
        t.now += 700_000;
        assert_eq!(command(s.decide(&t, 400.0)).token, Token::Down);

        let rows = [Resting {
            sent_at: t.now - 449_999,
            ..rows[0].clone()
        }];
        t.resting = &rows;
        signal(&mut s, t.now, -0.008);
        assert_eq!(s.decide(&t, 400.0), None);
        t.now += 1;
        assert_eq!(
            s.decide(&t, 400.0),
            Some(Action::CancelOrder("maker".into()))
        );
    }

    #[test]
    fn danger_shields_take_profit_without_a_resting_order() {
        for (strength, token, idx) in [(0.005, Token::Up, 1), (-0.005, Token::Down, 0)] {
            let mut s = Strategy::new(cfg());
            let mut t = input(10 * SEC);
            t.balances[token as usize] = 5.0;
            signal(&mut s, t.now, strength);
            assert_eq!(s.decide(&t, 400.0), None);
            let until = t.now + 700_000;
            assert_eq!(s.shield_until[idx], until);
            assert_eq!(s.shield_until[1 - idx], 0);

            t.now = until - 1;
            signal(&mut s, t.now, 0.0);
            assert_eq!(s.decide(&t, 400.0), None);
            t.now = until;
            let o = command(s.decide(&t, 400.0));
            assert_eq!((o.token, o.role), (token, Role::TakeProfit));
        }
    }

    #[test]
    fn take_profit_uses_configured_base_and_time_scaling() {
        for (tp_base, rem, expected_price) in
            [(0.018, 240.0, 52), (0.08, 240.0, 58), (0.08, 120.0, 54)]
        {
            let mut s = Strategy::new(Config { tp_base, ..cfg() });
            let mut t = input(10 * SEC);
            t.balances = [5.0; 2]; // zero net inventory skew
            signal(&mut s, t.now, 0.0);
            s.signal.as_mut().unwrap().fair = 0.50;
            let o = command(s.decide(&t, rem));
            assert_eq!(
                (o.token, o.role, o.price_c),
                (Token::Up, Role::TakeProfit, expected_price)
            );
        }
    }

    #[test]
    fn entry_cancels_on_directional_fade_before_ttl_even_when_submits_are_blocked() {
        for (dir, token) in [(1.0, Token::Up), (-1.0, Token::Down)] {
            let mut t = input(10 * SEC);
            let rows = [Resting {
                id: "entry".into(),
                order: Order {
                    token,
                    side: Side::Buy,
                    role: Role::Entry,
                    kind: OrderType::Gtx,
                    price_c: 49,
                    size_h: 500,
                },
                sent_at: t.now - 1_000,
                remaining: 5.0,
            }];
            t.resting = &rows;
            t.can_submit = false;
            for fade in [
                "none", "mid", "s500", "s250", "imb", "quote", "fees", "time", "active",
            ] {
                let mut s = Strategy::new(cfg());
                signal(&mut s, t.now, dir * 0.0075);
                t.fees = if fade == "fees" { s.cfg.fee_hard } else { 0.0 };
                let rem = if fade == "time" { 75.0 } else { 400.0 };
                let signal = s.signal.as_mut().unwrap();
                match fade {
                    "none" => s.signal = None,
                    "mid" => signal.mid = 0.11999,
                    "s500" => signal.s500 = dir * 0.007499,
                    "s250" => signal.s250 = 0.0,
                    "imb" => s.quote.as_mut().unwrap().imb = dir * -0.10,
                    "quote" => s.quote = None,
                    _ => {}
                }
                assert_eq!(
                    s.decide(&t, rem),
                    (fade != "active").then(|| Action::CancelOrder("entry".into())),
                    "{token:?}: {fade}"
                );
            }
        }
    }

    #[test]
    fn strong_signal_falls_back_to_maker_entry_when_snipe_is_ineligible() {
        for (dir, token) in [(1.0, Token::Up), (-1.0, Token::Down)] {
            for block in ["cooldown", "spread", "edge"] {
                let mut s = Strategy::new(cfg());
                let mut t = input(10 * SEC);
                signal(&mut s, t.now, dir * 0.0105);
                match block {
                    "cooldown" => s.last_snipe = t.now - 1_199_999,
                    "spread" => t.top[token as usize] = top(48, 52, 40.0),
                    "edge" => s.signal.as_mut().unwrap().fair = 0.5,
                    _ => unreachable!(),
                }
                let o = command(s.decide(&t, 400.0));
                assert_eq!(
                    (o.role, o.kind, o.token),
                    (Role::Entry, OrderType::Gtx, token),
                    "{block}"
                );
            }
        }
    }

    #[test]
    fn take_profit_clamps_to_99_and_skips_gtx_on_a_99_bid() {
        let mut s = Strategy::new(cfg());
        let mut t = input(10 * SEC);
        t.balances[0] = 5.0;
        signal(&mut s, t.now, 0.0);
        let sig = s.signal.as_mut().unwrap();
        sig.mid = 0.985;
        sig.fair = 0.99;
        t.top[0] = top(98, 99, 20.0);
        let o = command(s.decide(&t, 400.0));
        assert_eq!(
            (o.role, o.price_c, o.amounts()),
            (Role::TakeProfit, 99, Some((5_000_000, 4_950_000)))
        );
        t.top[0] = Top {
            bid: Some((99, 20.0)),
            exact_ask: Some((9_950, 20.0)),
            ..Top::default()
        };
        assert_eq!(s.decide(&t, 400.0), None);
        t.balances[0] = 2.0;
        signal(&mut s, t.now, -0.005);
        assert_eq!(command(s.decide(&t, 400.0)).role, Role::Dust);
    }

    #[test]
    fn take_profit_dwell_applies_only_to_a_one_cent_nonreversal_reprice() {
        for (ms, age, price, role, strength, drift, cancel) in [
            (250, 249_999, 51, Role::TakeProfit, 0.0, 0.0, false),
            (250, 250_000, 51, Role::TakeProfit, 0.0, 0.0, true),
            (5000, 4_999_999, 53, Role::TakeProfit, 0.0, 0.0, false),
            (0, 0, 51, Role::TakeProfit, 0.0, 0.0, true),
            (250, 1, 52, Role::TakeProfit, 0.0, 0.0, false),
            (250, 1, 50, Role::TakeProfit, 0.0, 0.0, true),
            (250, 1, 51, Role::Unwind, 0.0, 0.0, true),
            // Reversal and danger bypass the dwell independently.
            (250, 1, 51, Role::TakeProfit, -0.005, 0.0, true),
            (250, 1, 51, Role::TakeProfit, 0.0, 0.008, true),
        ] {
            let mut s = Strategy::new(Config {
                tp_reprice_ms: ms,
                ..cfg()
            });
            let mut t = input(10 * SEC);
            t.balances = [5.0; 2];
            t.top[1] = Top::default();
            signal(&mut s, t.now, strength);
            let sig = s.signal.as_mut().unwrap();
            sig.fair = 0.50;
            sig.drift = drift;
            let rows = [Resting {
                id: "tp".into(),
                order: Order {
                    token: Token::Up,
                    side: Side::Sell,
                    kind: OrderType::Gtx,
                    role,
                    price_c: price,
                    size_h: 500,
                },
                sent_at: t.now - age,
                remaining: 5.0,
            }];
            t.resting = &rows;
            assert_eq!(
                s.decide(&t, 400.0),
                cancel.then(|| Action::CancelOrder("tp".into())),
                "{ms}ms, age {age}us, {price}c, {role:?}, strength {strength}, drift {drift}"
            );
        }
    }

    #[test]
    fn hard_unwind_has_500ms_interval_and_three_cent_slip_in_last_five_seconds() {
        let mut s = Strategy::new(cfg());
        s.slot = Some(0);
        s.healthy_since = Some(870 * SEC);
        let mut t = input(880 * SEC);
        t.balances = [2.79, 5.5];
        s.deribit(t.now, 90_000.0, 0.0);
        assert_eq!(s.tick(&t), Some(Action::CancelAll("R2_unwind")));
        let o = command(s.tick(&t));
        assert_eq!(
            (o.token, o.side, o.price_c, o.size_h),
            (Token::Up, Side::Sell, 48, 279)
        );
        t.now += 499_999;
        assert_eq!(s.tick(&t), None);
        t.now = 895 * SEC;
        t.poly_at = Some(t.now);
        t.balances[0] = 0.5;
        // A fresh heartbeat sequence maintained the same healthy period.
        s.quote = Some(Quote {
            at: t.now,
            mid: 90_000.0,
            imb: 0.0,
        });
        s.last_poly_seen = Some(t.now - 50_000);
        let o = command(s.tick(&t));
        assert_eq!(
            (o.token, o.side, o.price_c, o.size_h),
            (Token::Down, Side::Sell, 45, 550)
        );
        t.now = 898 * SEC;
        t.poly_at = Some(t.now);
        s.quote = Some(Quote {
            at: t.now,
            mid: 90_000.0,
            imb: 0.0,
        });
        assert_eq!(s.tick(&t), Some(Action::CancelAll("slot_guard")));
    }

    #[test]
    fn stale_cancels_once_then_recovery_requires_five_continuous_seconds() {
        let mut s = Strategy::new(cfg());
        let mut t = input(880 * SEC);
        t.balances = [2.0, 0.0];
        assert_eq!(s.tick(&t), Some(Action::CancelAll("R4_stale_deribit")));
        assert_eq!(s.tick(&t), None);
        for i in 0..100 {
            t.now = 880 * SEC + i * TICK_US;
            t.poly_at = Some(t.now);
            s.deribit(t.now, 90_000.0, 0.0);
            assert_eq!(s.tick(&t), None);
        }
        t.now = 885 * SEC;
        t.poly_at = Some(t.now);
        s.deribit(t.now, 90_000.0, 0.0);
        assert_eq!(s.tick(&t), Some(Action::CancelAll("R2_unwind")));
        // Heartbeat keeps quiet market fresh without wiping history
        t.now += 2_000_000;
        t.poly_at = Some(t.now);
        s.deribit_heartbeat(t.now);
        assert_ne!(s.tick(&t), Some(Action::CancelAll("R4_stale_deribit")));
        // Genuine silence beyond 3.5s still trips R4_stale_deribit
        t.now += 3_500_001;
        t.poly_at = Some(t.now);
        assert_eq!(s.tick(&t), Some(Action::CancelAll("R4_stale_deribit")));
    }

    #[test]
    fn r5_counts_consecutive_failures_and_r8_precedes_r7() {
        let mut s = Strategy::new(cfg());
        let mut t = input(10 * SEC);
        for _ in 0..4 {
            s.observe_http(t.now, true, 10.0);
        }
        s.observe_http(t.now, false, 250.0);
        for _ in 0..5 {
            s.observe_http(t.now, false, 250.1);
        }
        assert_eq!(s.paused_until, 40 * SEC);
        assert_eq!(s.tick(&t), Some(Action::CancelAll("R5_http_pause")));
        t.daily_pnl = -25.0;
        assert_eq!(s.tick(&t), Some(Action::HaltKillSwitch("R7_daily_loss")));
        t.restricted = true;
        assert_eq!(s.tick(&t), Some(Action::HaltKillSwitch("R8_restricted")));
    }

    #[test]
    fn regime_uses_only_the_last_32_closed_markets() {
        let mut s = Strategy::new(cfg());
        for _ in 0..31 {
            s.close_market(-0.03, 10.0);
        }
        assert_eq!(s.regime_scale, 1.0);
        s.close_market(-0.04, 10.0);
        assert_eq!(s.regime_scale, 0.2);
        s.close_market(5.0, 10.0);
        assert_eq!(s.regime_scale, 1.0);
        assert_eq!(s.regime.len(), 32);
    }
}
