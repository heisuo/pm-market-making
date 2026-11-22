//! Match evidence is idempotent across POST, cumulative order updates and trade lifecycle updates.
use std::collections::HashMap;

use crate::{
    clob_auth::{OrderType, Side},
    oms::State,
    strategy_v41::{fee, Order, Token, Top},
};

const EPS: f64 = 0.000_001;

#[derive(Clone, Copy, Default, Debug)]
pub struct Fill {
    pub shares: f64,
    pub net_shares: f64,
    pub quote: f64,
    pub fee: f64,
}

impl Fill {
    fn at(order: Order, shares: f64, price: f64) -> Self {
        let quote = shares * price;
        let fee_usd = if order.kind == OrderType::Fak {
            shares * fee(price)
        } else {
            0.0
        };
        // Verified live on Polymarket CLOB V2 (pUSD): taker fees are settled in pUSD
        // on both BUY (quote + fee) and SELL (quote - fee), delivering full shares.
        Self {
            shares,
            net_shares: shares,
            quote,
            fee: fee_usd,
        }
    }
    fn plus(self, b: Self) -> Self {
        Self {
            shares: self.shares + b.shares,
            net_shares: self.net_shares + b.net_shares,
            quote: self.quote + b.quote,
            fee: self.fee + b.fee,
        }
    }
}

pub struct Tracked {
    pub order: Order,
    pub at: i64,
    pub state: Option<State>,
    pub verify: bool,
    pub verify_at: i64,
    pub seq: u64,
    pub accounted: Fill,
    cumulative: f64,
    post: Fill,
    trades: HashMap<String, Fill>,
}

impl Tracked {
    pub fn new(order: Order, at: i64, seq: u64) -> Self {
        Self {
            order,
            at,
            state: None,
            seq,
            verify: true,
            verify_at: at,
            accounted: Fill::default(),
            cumulative: 0.0,
            post: Fill::default(),
            trades: HashMap::new(),
        }
    }

    pub fn pending(&self) -> bool {
        self.verify || self.state.is_none_or(|s| !s.terminal())
    }
    pub fn remaining(&self) -> f64 {
        (self.order.qty() - self.accounted.shares).max(0.0)
    }

    pub fn post(&mut self, state: State, shares: f64, quote: f64) {
        if shares > 0.0 {
            self.post = Fill::at(self.order, shares, quote / shares);
        }
        self.update(state, shares);
    }

    pub fn update(&mut self, state: State, matched: f64) {
        self.cumulative = self.cumulative.max(matched);
        if !self.state.is_some_and(State::terminal) || state.terminal() {
            self.state = Some(state);
        }
        self.verify = self.state == Some(State::Delayed);
    }

    pub fn match_total(&mut self, matched: f64) {
        self.cumulative = self.cumulative.max(matched);
    }

    pub fn trade(&mut self, id: String, shares: f64, price: f64) {
        self.trades
            .entry(id)
            .or_insert_with(|| Fill::at(self.order, shares, price));
    }

    pub fn refresh(&mut self) -> f64 {
        let ws = self
            .trades
            .values()
            .copied()
            .fold(Fill::default(), Fill::plus);
        let exact = if ws.shares > 0.0 && ws.shares + EPS >= self.post.shares {
            ws
        } else {
            self.post
        };
        let total = self.cumulative.max(exact.shares);
        // Missing execution prices are conservatively valued at the limit.
        let estimated = Fill::at(
            self.order,
            (total - exact.shares).max(0.0),
            self.order.price(),
        );
        let new = exact.plus(estimated);
        let delta = new.shares - self.accounted.shares;
        self.accounted = new;
        delta
    }
}

#[derive(Clone, Copy, Default)]
pub struct Inventory {
    pub shares: [f64; 2],
    pub pusd: f64,
}

impl Inventory {
    pub fn apply(&mut self, order: Order, net_shares: f64, quote: f64, fee: f64) {
        if order.side == Side::Buy {
            self.shares[order.token as usize] += net_shares;
            self.pusd -= quote + fee;
        } else {
            self.shares[order.token as usize] -= net_shares;
            self.pusd += quote - fee;
        }
    }

    pub fn balances_match_tol(self, other: Self, tol: [f64; 2]) -> bool {
        self.shares
            .into_iter()
            .zip(other.shares)
            .zip(tol)
            .all(|((a, b), t)| (a - b).abs() <= EPS.max(t))
    }
}

#[derive(Clone, Copy, Default)]
pub struct Totals {
    pub trades: usize,
    pub fak_sent: usize,
    pub fak_filled: usize,
    pub gtx_sent: usize,
    pub gtx_filled: usize,
    pub volume: f64,
    pub fees: f64,
    pub realized: f64,
    pub open_cost: f64,
}

pub fn totals(start: [f64; 2], orders: &HashMap<String, Tracked>) -> Totals {
    let mut orders: Vec<_> = orders.values().collect();
    orders.sort_unstable_by_key(|row| row.seq);
    let mut basis_qty = start;
    // A pre-existing share with no durable basis is valued at its maximum cost.
    let mut basis_cost = start;
    let mut t = Totals::default();
    for row in orders {
        let o = row.order;
        let f = row.accounted;
        match o.kind {
            OrderType::Fak => {
                t.fak_sent += 1;
                t.fak_filled += usize::from(f.shares > 0.0);
            }
            OrderType::Gtx => {
                t.gtx_sent += 1;
                t.gtx_filled += usize::from(f.shares > 0.0);
            }
            OrderType::Fok => unreachable!("probe-only order type"),
        }
        if f.shares <= 0.0 {
            continue;
        }
        t.trades += 1;
        t.volume += f.quote;
        t.fees += f.fee;
        let i = o.token as usize;
        if o.side == Side::Buy {
            basis_qty[i] += f.net_shares;
            basis_cost[i] += f.quote + f.fee;
        } else {
            let cost = if basis_qty[i] > 0.0 {
                basis_cost[i] / basis_qty[i]
            } else {
                1.0
            };
            let used = f.net_shares.min(basis_qty[i]);
            let released = cost * used;
            t.realized += f.quote - f.fee - released - (f.net_shares - used);
            basis_qty[i] -= used;
            basis_cost[i] = (basis_cost[i] - released).max(0.0);
        }
    }
    t.open_cost = basis_cost.iter().sum();
    t
}

/// Paper depth is consumed once at the observed L1, not once per 50 ms tick.
#[derive(Default)]
pub struct PaperDepth {
    levels: [[Option<(i32, f64)>; 2]; 2],
    used: [[f64; 2]; 2],
}

impl PaperDepth {
    pub fn observe(&mut self, top: [Top; 2]) {
        for tok in Token::ALL {
            let i = tok as usize;
            let (bid, ask) = top[i].l1();
            for (j, level) in [ask, bid]
                .map(|x| x.map(|(p, q)| ((p * 10_000.0).round() as i32, q)))
                .into_iter()
                .enumerate()
            {
                if self.levels[i][j] != level {
                    self.used[i][j] = 0.0;
                }
                self.levels[i][j] = level;
            }
        }
    }

    pub fn execute(&mut self, order: Order, remaining: f64) -> Option<Fill> {
        let i = order.token as usize;
        let j = usize::from(order.side == Side::Sell);
        let (p, q) = self.levels[i][j]?;
        if (order.side == Side::Buy && p > order.price_c * 100)
            || (order.side == Side::Sell && p < order.price_c * 100)
        {
            return None;
        }
        let shares = remaining.min((q - self.used[i][j]).max(0.0));
        if shares <= 0.0 {
            return None;
        }
        self.used[i][j] += shares;
        // When the opposite quote crosses a resting maker order, execute at its limit.
        let px = if order.kind == OrderType::Gtx {
            order.price()
        } else {
            f64::from(p) / 10_000.0
        };
        Some(Fill::at(order, shares, px))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strategy_v41::Role;

    fn buy() -> Order {
        Order {
            token: Token::Up,
            side: Side::Buy,
            kind: OrderType::Fak,
            role: Role::Snipe,
            price_c: 52,
            size_h: 500,
        }
    }

    #[test]
    fn post_user_order_and_repeated_trade_only_count_shares_once() {
        let mut t = Tracked::new(buy(), 0, 0);
        t.post(State::Delayed, 0.0, 0.0);
        assert!(t.pending());
        t.match_total(2.2);
        assert_eq!(t.refresh(), 2.2);
        t.trade("one".into(), 2.2, 0.51);
        t.trade("one".into(), 2.2, 0.51);
        assert_eq!(t.refresh(), 0.0);
        assert_eq!(t.accounted.quote, 2.2 * 0.51);
        t.post(State::Matched, 2.2, 2.2 * 0.51);
        assert_eq!(t.refresh(), 0.0);
        assert!(!t.pending());
    }

    #[test]
    fn paper_waits_for_executable_price_and_does_not_reuse_depth() {
        let mut d = PaperDepth::default();
        let up = Top {
            bid: Some((51, 20.0)),
            ask: Some((53, 1.5)),
            ..Top::default()
        };
        d.observe([up, Top::default()]);
        assert!(d.execute(buy(), 5.0).is_none());
        let executable = [
            Top {
                ask: Some((52, 1.5)),
                ..up
            },
            Top::default(),
        ];
        d.observe(executable);
        assert_eq!(d.execute(buy(), 5.0).unwrap().shares, 1.5);
        d.observe(executable);
        assert!(d.execute(buy(), 5.0).is_none());
    }
}
