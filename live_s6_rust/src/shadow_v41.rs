//! Event-time shadow state. All times are receive-clock microseconds, not exchange timestamps.
use std::{collections::VecDeque, sync::Arc};

use serde::Serialize;

const SEC: i64 = 1_000_000;
const MS: i64 = 1_000;
const LIGHT_TTL: i64 = SEC;
const FLOOR_SIGMA: f64 = 0.00028;
const VOL_SECONDS: i64 = 900;
const HISTORY_US: i64 = 2 * SEC;
const FAIR_MOVE_CAP: f64 = 0.08;
const JUMP_WINDOW: i64 = 250 * MS;
const JUMP_DEBOUNCE: i64 = 2 * SEC;
pub const JUMP_FOLLOW_US: i64 = 5 * SEC;
pub const MARKOUT_MS: [i64; 5] = [180, 500, 1_000, 2_000, 5_000];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reference {
    Deribit = 0,
    Coinbase = 1,
    BinanceSpot = 2,
    BinanceFutures = 3,
}

#[derive(Default)]
struct History(VecDeque<(i64, Option<f64>)>);

impl History {
    fn push(&mut self, at: i64, value: Option<f64>) {
        self.0.push_back((at, value));
        while self.0.get(1).is_some_and(|(t, _)| *t <= at - HISTORY_US) {
            self.0.pop_front();
        }
    }

    fn asof(&self, at: i64, ttl: i64) -> Option<f64> {
        let upper = self.0.partition_point(|(t, _)| *t <= at);
        let (ts, value) = self.0.get(upper.checked_sub(1)?)?;
        if at - ts <= ttl {
            *value
        } else {
            None
        }
    }
}

#[derive(Default)]
struct RollingVol {
    previous: Option<f64>,
    squares: VecDeque<(i64, f64)>,
    sum_sq: f64,
}

impl RollingVol {
    fn sample(&mut self, at: i64, price: Option<f64>) {
        if let (Some(p), Some(prev)) = (price, self.previous) {
            let square = (p / prev).ln().powi(2);
            self.sum_sq += square;
            self.squares.push_back((at, square));
        }
        self.previous = price;
        while self
            .squares
            .front()
            .is_some_and(|(t, _)| *t <= at - VOL_SECONDS * SEC)
        {
            self.sum_sq -= self.squares.pop_front().expect("front exists").1;
        }
        if self.squares.is_empty() {
            self.sum_sq = 0.0;
        }
    }

    fn realized(&self) -> f64 {
        if self.squares.is_empty() {
            0.0
        } else {
            (self.sum_sq.max(0.0) / self.squares.len() as f64).sqrt()
        }
    }

    fn effective(&self) -> f64 {
        FLOOR_SIGMA.max(5.5 * self.realized())
    }
}

#[cfg(test)]
fn phi_cdf(x: f64) -> f64 {
    0.5 * libm::erfc(-x * std::f64::consts::FRAC_1_SQRT_2)
}

pub(crate) fn norm_inv(p: f64) -> f64 {
    const A: [f64; 6] = [
        -3.969_683_028_665_376e1,
        2.209_460_984_245_205e2,
        -2.759_285_104_469_687e2,
        1.383_577_518_672_690e2,
        -3.066_479_806_614_716e1,
        2.506_628_277_459_239e0,
    ];
    const B: [f64; 5] = [
        -5.447_609_879_822_406e1,
        1.615_858_368_580_409e2,
        -1.556_989_798_598_866e2,
        6.680_131_188_771_972e1,
        -1.328_068_155_288_572e1,
    ];
    const C: [f64; 6] = [
        -7.784_894_002_430_293e-3,
        -3.223_964_580_411_365e-1,
        -2.400_758_277_161_838e0,
        -2.549_732_539_343_734e0,
        4.374_664_141_464_968e0,
        2.938_163_982_698_783e0,
    ];
    const D: [f64; 4] = [
        7.784_695_709_041_462e-3,
        3.224_671_290_700_398e-1,
        2.445_134_137_142_996e0,
        3.754_408_661_907_416e0,
    ];
    let p = p.clamp(1e-9, 1.0 - 1e-9);
    const P_LOW: f64 = 0.02425;
    const P_HIGH: f64 = 1.0 - P_LOW;
    if p < P_LOW {
        let q = (-2.0 * p.ln()).sqrt();
        (((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    } else if p > P_HIGH {
        let q = (-2.0 * (1.0 - p).ln()).sqrt();
        -(((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    } else {
        let q = p - 0.5;
        let r = q * q;
        (((((A[0] * r + A[1]) * r + A[2]) * r + A[3]) * r + A[4]) * r + A[5]) * q
            / (((((B[0] * r + B[1]) * r + B[2]) * r + B[3]) * r + B[4]) * r + 1.0)
    }
}

/// Local implied binary-option sensitivity dP / d(ln S) = phi(Phi^-1(p)) / (sigma * sqrt(tau)).
/// Matches `leadlag_mm_v3.py` exactly and is immune to cross-exchange strike/basis mismatch.
fn local_binary_delta(poly_mid: f64, sigma: f64, tau: f64) -> f64 {
    let p_clip = poly_mid.clamp(0.04, 0.96);
    let d = norm_inv(p_clip);
    let phi = (-0.5 * d * d).exp() / std::f64::consts::TAU.sqrt();
    phi / (sigma * tau.max(20.0).sqrt())
}

fn relative_move(new: f64, old: f64) -> f64 {
    new / old - 1.0
}

fn slot(at: i64) -> i64 {
    at.div_euclid(VOL_SECONDS * SEC) * VOL_SECONDS * SEC
}

#[derive(Clone, Copy)]
struct Strike {
    price: f64,
    joined_mid_slot: bool,
}

#[derive(Serialize)]
pub struct Opening {
    slot_start_s: i64,
    strike_ts_us: i64,
    strike_price: f64,
    joined_mid_slot: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalKind {
    MakerEntry,
    TakerSnipe,
}

impl SignalKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::MakerEntry => "maker_entry",
            Self::TakerSnipe => "taker_snipe",
        }
    }

    fn cooldown(self) -> i64 {
        match self {
            Self::MakerEntry => 700 * MS,
            Self::TakerSnipe => 1_200 * MS,
        }
    }
}

#[derive(Serialize)]
pub struct Signal {
    pub signal_ts_us: i64,
    pub kind: SignalKind,
    pub side: &'static str,
    pub asset_id: Arc<str>,
    pub slot_start_s: i64,
    pub joined_mid_slot: bool,
    pub strike: f64,
    pub lighthouse: f64,
    pub poly_bid: f64,
    pub poly_ask: f64,
    pub poly_mid: f64,
    pub tau_s: f64,
    pub realized_sigma_1s: f64,
    pub eff_sigma: f64,
    pub sigma_samples: usize,
    pub p_fair: f64,
    pub delta_scaled: f64,
    pub fair_edge: f64,
    pub d_fair_500: f64,
    pub d_fair_250: f64,
    pub d_poly_500: f64,
    pub sig: f64,
    pub markouts: [Option<f64>; 5],
    #[serde(skip)]
    next_mark: usize,
    #[serde(skip)]
    direction: f64,
}

#[derive(Serialize)]
pub struct Jump {
    pub jump_ts_us: i64,
    pub deribit_delta_bps: f64,
    pub deribit_mid: f64,
    pub poly_asset_id: Option<Arc<str>>,
    pub baseline: [Option<f64>; 4],
    pub lag_us: [Option<i64>; 4],
}

struct Book {
    token: Arc<str>,
    bid_ask: Option<(f64, f64)>,
    mids: History,
}

impl Book {
    fn midpoint(&self) -> Option<f64> {
        self.bid_ask.map(|(b, a)| (b + a) / 2.0)
    }
}

pub struct Engine {
    at: i64,
    next_sample: i64,
    slot: i64,
    strike: Option<Strike>,
    sources: [History; 4],
    vol: RollingVol,
    book: Option<Book>,
    last_signal: [Option<i64>; 2],
    last_jump: Option<i64>,
    last_deribit_disconnect: Option<i64>,
    pending_signals: Vec<Signal>,
    pending_jumps: Vec<Jump>,
    pub completed_signals: Vec<Signal>,
    pub completed_jumps: Vec<Jump>,
    pub openings: Vec<Opening>,
}

impl Engine {
    pub fn new(start: i64) -> Self {
        let slot = slot(start);
        Self {
            at: start,
            next_sample: (start.div_euclid(SEC) + 1) * SEC,
            slot,
            strike: None,
            sources: std::array::from_fn(|_| History::default()),
            vol: RollingVol::default(),
            book: None,
            last_signal: [None; 2],
            last_jump: None,
            last_deribit_disconnect: None,
            pending_signals: Vec::new(),
            pending_jumps: Vec::new(),
            completed_signals: Vec::new(),
            completed_jumps: Vec::new(),
            openings: Vec::new(),
        }
    }

    pub fn lighthouse(&self, at: i64) -> Option<f64> {
        let d = self.sources[Reference::Deribit as usize].asof(at, LIGHT_TTL);
        let c = self.sources[Reference::Coinbase as usize].asof(at, LIGHT_TTL);
        match (d, c) {
            (Some(d), Some(c)) => Some(0.80 * d + 0.20 * c),
            (single, other) => single.or(other),
        }
    }

    pub fn realized_sigma(&self) -> f64 {
        self.vol.realized()
    }

    pub fn effective_sigma(&self) -> f64 {
        self.vol.effective()
    }

    /// Resolve deadlines with the last known book, before a new observation at the
    /// same time. At expiry the old book is invalid even if Gamma has not rolled yet.
    pub fn advance(&mut self, to: i64) {
        debug_assert!(to >= self.at);
        while self.next_sample <= to {
            let ts = self.next_sample;
            let light = self.lighthouse(ts);
            self.vol.sample(ts, light);
            if ts == self.slot + VOL_SECONDS * SEC {
                self.resolve_marks(ts - 1);
                self.slot = ts;
                self.strike = None;
                if let Some(price) = light {
                    self.latch_strike(ts, price);
                }
                self.book = None;
                self.last_signal = [None; 2];
            }
            self.next_sample += SEC;
        }
        self.resolve_marks(to);
        let mut i = 0;
        while i < self.pending_jumps.len() {
            if to > self.pending_jumps[i].jump_ts_us + JUMP_FOLLOW_US {
                self.completed_jumps.push(self.pending_jumps.remove(i));
            } else {
                i += 1;
            }
        }
        self.at = to;
    }

    fn resolve_marks(&mut self, until: i64) {
        let book = self.book.as_ref();
        let mut i = 0;
        while i < self.pending_signals.len() {
            let signal = &mut self.pending_signals[i];
            while let Some(horizon) = MARKOUT_MS.get(signal.next_mark) {
                if signal.signal_ts_us + horizon * MS > until {
                    break;
                }
                signal.markouts[signal.next_mark] = book
                    .filter(|b| b.token == signal.asset_id)
                    .and_then(Book::midpoint)
                    .map(|mid| signal.direction * (mid - signal.poly_mid));
                signal.next_mark += 1;
            }
            if signal.next_mark == MARKOUT_MS.len() {
                self.completed_signals.push(self.pending_signals.remove(i));
            } else {
                i += 1;
            }
        }
    }

    pub fn set_primary(&mut self, token: Option<(Arc<str>, i64)>) {
        match token {
            Some((token, slot_s)) if slot_s * SEC == self.slot => {
                if self.book.as_ref().is_none_or(|b| b.token != token) {
                    self.book = Some(Book {
                        token,
                        bid_ask: None,
                        mids: History::default(),
                    });
                }
            }
            _ => self.book = None,
        }
    }

    fn latch_strike(&mut self, at: i64, price: f64) {
        let joined_mid_slot = at != self.slot;
        self.strike = Some(Strike {
            price,
            joined_mid_slot,
        });
        self.openings.push(Opening {
            slot_start_s: self.slot / SEC,
            strike_ts_us: at,
            strike_price: price,
            joined_mid_slot,
        });
    }

    pub fn reference(&mut self, reference: Reference, mid: Option<f64>) {
        let at = self.at;
        let mid = mid.filter(|m| m.is_finite() && *m > 0.0);
        let history = &mut self.sources[reference as usize];
        if reference == Reference::Deribit && mid.is_none() {
            self.last_deribit_disconnect = Some(at);
        }
        let prior = (reference == Reference::Deribit
            && self
                .last_deribit_disconnect
                .is_none_or(|t| t <= at - JUMP_WINDOW))
        .then(|| history.asof(at - JUMP_WINDOW, LIGHT_TTL))
        .flatten();
        history.push(at, mid);
        if let (Some(mid), Some(prior)) = (mid, prior) {
            let bps = relative_move(mid, prior) * 10_000.0;
            if bps.abs() + 1e-9 >= 4.0 && self.last_jump.is_none_or(|t| at - t >= JUMP_DEBOUNCE) {
                self.last_jump = Some(at);
                self.pending_jumps.push(Jump {
                    jump_ts_us: at,
                    deribit_delta_bps: bps,
                    deribit_mid: mid,
                    poly_asset_id: self.book.as_ref().map(|b| b.token.clone()),
                    baseline: [
                        self.sources[Reference::Coinbase as usize].asof(at, LIGHT_TTL),
                        self.sources[Reference::BinanceSpot as usize].asof(at, 45 * SEC),
                        self.sources[Reference::BinanceFutures as usize].asof(at, 45 * SEC),
                        self.book.as_ref().and_then(Book::midpoint),
                    ],
                    lag_us: [None; 4],
                });
            }
        }

        if reference != Reference::Deribit {
            if let Some(mid) = mid {
                self.follow(reference as usize - 1, mid, None);
            }
        }
        if matches!(reference, Reference::Deribit | Reference::Coinbase) && mid.is_some() {
            if let Some(light) = self.lighthouse(at) {
                if self.strike.is_none() {
                    self.latch_strike(at, light);
                }
                self.evaluate(light);
            }
        }
    }

    pub fn poly_quote(&mut self, token: &str, bid_ask: Option<(f64, f64)>) {
        let Some(book) = self.book.as_mut().filter(|b| b.token.as_ref() == token) else {
            return;
        };
        book.bid_ask = bid_ask
            .filter(|(b, a)| b.is_finite() && a.is_finite() && *b >= 0.0 && b <= a && *a <= 1.0);
        let mid = book.midpoint();
        book.mids.push(self.at, mid);
        if let Some(mid) = mid {
            self.follow(3, mid, Some(token));
            if let Some(light) = self.lighthouse(self.at) {
                self.evaluate(light);
            }
        }
    }

    fn follow(&mut self, index: usize, mid: f64, asset_id: Option<&str>) {
        for jump in &mut self.pending_jumps {
            if jump.lag_us[index].is_some()
                || (index == 3 && jump.poly_asset_id.as_deref() != asset_id)
            {
                continue;
            }
            if let Some(baseline) = jump.baseline[index] {
                let (change, min) = if index == 3 {
                    (mid - baseline, 0.01)
                } else {
                    (relative_move(mid, baseline), 0.0002)
                };
                if jump.deribit_delta_bps.signum() * change + 1e-12 >= min {
                    jump.lag_us[index] = Some(self.at - jump.jump_ts_us);
                }
            }
        }
    }

    fn blended_log_return(&self, at: i64, lookback: i64) -> Option<f64> {
        let leg = |r: Reference| -> Option<f64> {
            let h = &self.sources[r as usize];
            let now = h.asof(at, LIGHT_TTL)?;
            let old = h.asof(at - lookback, LIGHT_TTL)?;
            Some((now / old).ln())
        };
        match (leg(Reference::Deribit), leg(Reference::Coinbase)) {
            (Some(db), Some(cb)) => Some(0.80 * db + 0.20 * cb),
            (single, other) => single.or(other),
        }
    }

    fn evaluate(&mut self, light: f64) {
        let at = self.at;
        let (Some(book), Some(strike)) = (&self.book, self.strike) else {
            return;
        };
        let (Some(mid), Some((bid, ask))) = (book.midpoint(), book.bid_ask) else {
            return;
        };
        if !(0.08..=0.92).contains(&mid) {
            return;
        }
        let tau = (self.slot + VOL_SECONDS * SEC - at) as f64 / SEC as f64;
        if tau <= 75.0 {
            return;
        }
        // Same-slot momentum: do not borrow the previous market's opening path.
        if at - self.slot < 500 * MS {
            return;
        }
        let (Some(r500), Some(r250), Some(p500)) = (
            self.blended_log_return(at, 500 * MS),
            self.blended_log_return(at, 250 * MS),
            book.mids.asof(at - 500 * MS, i64::MAX),
        ) else {
            return;
        };
        let eff = self.vol.effective();
        let delta = local_binary_delta(mid, eff, tau);
        let d_fair_500 = (delta * r500).clamp(-FAIR_MOVE_CAP, FAIR_MOVE_CAP);
        let d_fair_250 = (delta * r250).clamp(-FAIR_MOVE_CAP, FAIR_MOVE_CAP);
        let d_poly_500 = mid - p500;
        // Exact V4.1 lead-lag formula from leadlag_mm_v3.py (anchored to current Poly mid, +0.65 Poly drift).
        let sig = 1.15 * d_fair_500 + 0.45 * d_fair_250 + 0.65 * d_poly_500;
        let p_fair = (mid + sig).clamp(0.01, 0.99);
        let edge = p_fair - mid;
        for (i, kind, eligible) in [
            (0, SignalKind::MakerEntry, sig.abs() >= 0.0075),
            (
                1,
                SignalKind::TakerSnipe,
                sig.abs() >= 0.0105 && d_fair_500.abs() >= 0.0050 && tau > 75.0,
            ),
        ] {
            if !eligible || self.last_signal[i].is_some_and(|t| at - t < kind.cooldown()) {
                continue;
            }
            self.last_signal[i] = Some(at);
            self.pending_signals.push(Signal {
                signal_ts_us: at,
                kind,
                side: if sig > 0.0 { "buy_up" } else { "sell_up" },
                asset_id: book.token.clone(),
                slot_start_s: self.slot / SEC,
                joined_mid_slot: strike.joined_mid_slot,
                strike: strike.price,
                lighthouse: light,
                poly_bid: bid,
                poly_ask: ask,
                poly_mid: mid,
                tau_s: tau,
                realized_sigma_1s: self.vol.realized(),
                eff_sigma: eff,
                sigma_samples: self.vol.squares.len(),
                p_fair,
                delta_scaled: delta,
                fair_edge: edge,
                d_fair_500,
                d_fair_250,
                d_poly_500,
                sig,
                markouts: [None; 5],
                next_mark: 0,
                direction: sig.signum(),
            });
        }
    }

    pub fn finish(&mut self, at: i64) {
        self.advance(at);
        self.completed_signals.append(&mut self.pending_signals);
        self.completed_jumps.append(&mut self.pending_jumps);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(a: f64, b: f64) {
        assert!((a - b).abs() < 1e-10, "{a} != {b}");
    }
    fn quote(e: &mut Engine, at: i64, source: Reference, p: f64) {
        e.advance(at);
        e.reference(source, Some(p));
    }

    #[test]
    fn normal_model_matches_known_points_and_log_delta() {
        for (x, y) in [
            (0.0, 0.5),
            (1.0, 0.841_344_746_068_542_9),
            (-2.0, 0.022_750_131_948_179_2),
        ] {
            close(phi_cdf(x), y);
            assert!((norm_inv(y) - x).abs() < 1e-8);
        }
        let delta = local_binary_delta(0.5, 0.00028, 90.0);
        let expected = 1.0 / (std::f64::consts::TAU.sqrt() * 0.00028 * 90.0_f64.sqrt());
        close(delta, expected);
    }

    #[test]
    fn exact_one_second_failover_boundary_and_recovery() {
        let mut e = Engine::new(0);
        quote(&mut e, 10, Reference::Deribit, 100.0);
        assert_eq!(e.lighthouse(10), Some(100.0));
        quote(&mut e, 20, Reference::Coinbase, 200.0);
        close(e.lighthouse(SEC + 10).unwrap(), 120.0);
        assert_eq!(e.lighthouse(SEC + 11), Some(200.0));
        assert_eq!(e.lighthouse(SEC + 21), None);
        quote(&mut e, SEC + 15, Reference::Deribit, 125.0);
        close(e.lighthouse(SEC + 15).unwrap(), 140.0);
        assert_eq!(e.lighthouse(SEC + 21), Some(125.0));
    }

    #[test]
    fn adaptive_sigma_is_causal_and_does_not_bridge_missing_seconds() {
        let mut e = Engine::new(0);
        quote(&mut e, SEC - 1, Reference::Deribit, 100.0);
        quote(&mut e, 2 * SEC - 1, Reference::Deribit, 100.1);
        assert_eq!(e.effective_sigma(), FLOOR_SIGMA);
        e.advance(2 * SEC);
        close(e.realized_sigma(), 1.001_f64.ln());
        close(e.effective_sigma(), 5.5 * 1.001_f64.ln());
        quote(&mut e, 4 * SEC - 1, Reference::Deribit, 110.0);
        e.advance(4 * SEC);
        assert_eq!(e.vol.squares.len(), 1);
        e.advance(902 * SEC - 1);
        assert_eq!(e.vol.squares.len(), 1);
        e.advance(902 * SEC);
        assert_eq!(e.vol.squares.len(), 0);
        assert_eq!(e.effective_sigma(), FLOOR_SIGMA);
    }

    #[test]
    fn jumps_use_t0_quotes_signed_thresholds_and_independent_follower_times() {
        let mut e = Engine::new(1 * SEC);
        for r in [
            Reference::Deribit,
            Reference::Coinbase,
            Reference::BinanceSpot,
            Reference::BinanceFutures,
        ] {
            quote(&mut e, 1 * SEC, r, 100.0);
        }
        e.set_primary(Some(("11".into(), 0)));
        e.poly_quote("11", Some((0.49, 0.51)));
        quote(&mut e, 1_250 * MS, Reference::Deribit, 100.04);
        quote(&mut e, 1_255 * MS, Reference::Coinbase, 99.97);
        quote(&mut e, 1_270 * MS, Reference::Coinbase, 100.02);
        quote(&mut e, 1_290 * MS, Reference::BinanceFutures, 100.03);
        e.advance(1_315 * MS);
        e.poly_quote("other", Some((0.6, 0.7)));
        e.poly_quote("11", Some((0.50, 0.52)));
        quote(&mut e, 1_600 * MS, Reference::Deribit, 100.20);
        e.finish(7 * SEC);
        assert_eq!(e.completed_jumps.len(), 1);
        assert_eq!(
            e.completed_jumps[0].lag_us,
            [Some(20_000), None, Some(40_000), Some(65_000)]
        );
    }

    #[test]
    fn markouts_use_only_the_book_known_at_each_horizon_and_censor_after_stop() {
        let mut e = Engine::new(SEC);
        quote(&mut e, SEC, Reference::Deribit, 100.0);
        e.set_primary(Some(("11".into(), 0)));
        e.poly_quote("11", Some((0.39, 0.41)));
        // A +5 bps Deribit jump shifts local V4.1 fair value above both Maker (0.75c) & Taker (1.05c) thresholds.
        quote(&mut e, 1_500 * MS, Reference::Deribit, 100.05);
        assert_eq!(e.pending_signals.len(), 2);
        assert!(e.pending_signals.iter().all(|s| s.joined_mid_slot));
        e.advance(1_681 * MS);
        e.poly_quote("11", Some((0.42, 0.44)));
        assert_eq!(e.pending_signals.len(), 2); // both still cooling down
        e.finish(2_600 * MS);
        for signal in &e.completed_signals {
            assert_eq!(signal.markouts[0], Some(0.0));
            close(signal.markouts[1].unwrap(), 0.03);
            close(signal.markouts[2].unwrap(), 0.03);
            assert_eq!(&signal.markouts[3..], &[None, None]);
        }
    }

    #[test]
    fn strike_is_fixed_at_rollover_before_discovery_and_old_marks_are_not_reused() {
        let mut e = Engine::new(820 * SEC);
        quote(&mut e, 820 * SEC, Reference::Deribit, 100.0);
        e.set_primary(Some(("old".into(), 0)));
        e.poly_quote("old", Some((0.49, 0.51)));
        // Fire before 75s gamma cutoff (tau = 79.5s), then verify rollover clears old book and latches new strike cleanly.
        quote(&mut e, 820_500 * MS, Reference::Deribit, 100.05);
        assert_eq!(e.pending_signals.len(), 2);
        // Simulate another late quote at 899s before rollover to verify exact boundary strike latch.
        quote(&mut e, 899 * SEC, Reference::Deribit, 101.0);
        e.advance(900 * SEC);
        let strike = e.strike.unwrap();
        assert_eq!(strike.price, 101.0);
        assert!(!strike.joined_mid_slot);
        assert!(e.book.is_none());
        e.set_primary(Some(("new".into(), 900)));
        e.poly_quote("new", Some((0.5, 0.6)));
        e.finish(906 * SEC);
        assert_eq!(e.completed_signals.len(), 2);
    }
}
