# V4.1 Live Engine Latency & Backtest-Parity Fix Plan

**Target Crate**: `live_s6_rust` (`poly_s6_probe`)
**Date**: 2026-11-23
**Status**: Approved for Codex implementation
**Evidence Base**: Code audit of `strategy_v41.rs`, `live_runner.rs`, `live_feeds.rs`, `oms.rs`, `main.rs` cross-checked against `scripts/ablate_live_exec_v42.py`, `scripts/run_v41_adaptive_6m.py`, and live `live_24h_v2` production telemetry on Ireland 9950X.

---

## Executive Summary

Live telemetry from `live_24h_v2` (~35 minutes, 555 order-audit rows) exposed 5 concrete latency/blackout regressions and 5 strategy/backtest divergences:

1. **False `R4_stale_poly` blackouts (8 times in 35 min)**: Market WS has no active heartbeat (`PolyAlive`), so any 2.0s quiet orderbook (especially at `0.80–0.96`) fires `DELETE /cancel-all`, wipes signal history, and imposes a 5-second trading blackout.
2. **20–50ms artificial timer lag**: Main loop only evaluates `e.tick()` on a 50ms interval; incoming Deribit/Poly events wait an average of +25ms, `cancel_ack` waits an average of +20ms (`p50=19.8ms`, up to `42.8ms`) before submitting the replacement order, and `strategy_v41.rs` caches stale signals for `25ms`.
3. **1.1s–3.4s post-fill freeze**: Every fill (even closing SELLs with $297 free pUSD) forces `a.ready = false` and polls on-chain settlement at `350ms + 500ms + 500ms` (`Fill -> reconciled p50=1443ms`, `Snipe BUY -> first TP p50=1303ms, max=3428ms`).
4. **Periodic 80–150ms R6 submission blackout every 10s**: `live_ready` checks `self.read.is_none()`, blocking all order writes during routine 10s read-only reconciles even though `a.epoch != epoch` already guards concurrent writes.
5. **HTTP/2 idle/contention RTT spikes (`p90=283–308ms, max=1739ms`)**: No HTTP/2 keep-alive pings and a single shared `reqwest::Client` pool for both background GETs and hot order writes.
6. **Backtest divergences in `strategy_v41.rs`**:
   - Resting `Role::Entry` orders are NOT cancelled when the medium entry signal fades (left naked for 450ms vs immediate cancel in backtest).
   - `TakeProfit` `raw` lacks `.min(99)` clamp and `bid >= 99` guard (fails `amounts()` at `raw == 100` when deep ITM).
   - `ago(lag_us)` uses strict `ts <= target` on jittery 50ms ticks, shifting ~50% of lookbacks to `300 / 550 / 1050ms` (+50ms bias).
   - `TakeProfit` reprices on every 1¢ jitter without dwell (83 TP orders for 3 trades = ~28 cancel/replaces per trade), burning queue priority and spiking API RTT.
   - Maker `Entry` artificially caps `|s500| < 0.0105` instead of `>= 0.0075` when Snipe did not fire.

---

## Detailed Fix Specifications

### Fix 1: Market WS Active Heartbeat (`Event::PolyAlive`) — Eliminate False `R4_stale_poly`
**Files**: `src/live_feeds.rs`, `src/live_runner.rs`

1. Add `Event::PolyAlive { at: i64, slot: i64 }` to `live_feeds::Event`.
2. In `live_feeds::poly_connected`:
   - Track `last_market_rx = time::Instant::now()` (updated whenever a `price_change` / `book` / `best_bid_ask` or `PONG` frame arrives on Market WS).
   - For Market WS (`!user`), run an active silence probe interval every `900ms` (`MissedTickBehavior::Skip`): if `last_market_rx.elapsed() >= Duration::from_millis(900)`, send plain text `"PING"` (Polymarket `/ws/market` replies `"PONG"`). Keep the existing 10s keepalive ping for User WS (`user == true`).
   - When `!user && pong`: **ONLY IF `books.iter().all(Book::ready)`**, emit `Event::PolyAlive { at, slot: active.market.slot_s }`.
   - Never emit `PolyAlive` if either book is unready, lacks a snapshot, disagrees on BBA, is crossed, or has an unsupported tick grid.
3. In `live_runner.rs::book_event`:
   - Handle `Event::PolyAlive { at, slot }`: if `active.market.slot_s == slot`, `at >= self.last_offline[Lane::Market as usize]`, and `a.poly_at.is_some()` (meaning at least one real ready book update was already observed in this slot), refresh `a.poly_at = Some(at)`.
   - Never refresh `a.poly_at` if `a.poly_at.is_none()` (preserves initial attach / disconnect fail-closed semantics).

### Fix 2: Event-Driven Immediate Evaluation + Zero-Wait Post-Reply Re-Evaluation
**Files**: `src/live_runner.rs`, `src/strategy_v41.rs`

1. **In `strategy_v41.rs::signal()`**:
   - Decouple **history recording** from **live signal calculation**:
     - If `self.quote` is missing/stale or `mid` is `None`, clear `history` and return `None`.
     - If `history.back()` has `now < last_ts`, return `self.signal` (ignore out-of-order clock).
     - If `history.back()` has `now - last_ts > 500_000`, clear `history`.
     - Prune `history` entries older than `1_600_000` us.
     - Push `(now, q.mid, mid)` into `history` if `history.is_empty()` OR `now - last_ts >= 10_000` (10ms spacing; max ~160 entries in 1.6s, negligible memory/CPU).
     - **NEVER return early with cached `self.signal` on `< 25_000` us!** Always compute fresh `s250`, `s500`, `s1000`, `drift`, `fair` from the CURRENT live `q.mid` and `mid` against `ago(...)`.
2. **In `strategy_v41.rs::ago()` (Nearest-Neighbor Lookback)**:
   - For `target = now - lag_us`, search `history` for the entry within `[target - 250_000, target + 15_000]` that **minimizes `(ts - target).abs()`**, breaking ties in favor of `ts <= target`.
   - Verify mathematically:
     - Exact 50ms test grids (`0, 50, ..., 1000ms`): `target = 750ms` hits `ts = 750ms` with distance `0` (identical to existing unit tests!).
     - Jittered live ticks (`751.5ms` vs `750ms`): distance `1.5ms <= 15ms` selects `751.5ms` instead of jumping back to `700ms` (+50ms bias eliminated!).
     - Warm-up safety: if history only spans `< 985ms`, `ago(1000ms)` returns `None`, so no premature signal fires.
3. **In `live_runner.rs` main `tokio::select!` loop**:
   - Add helper `fn drain_data_and_tick(...)` (or inline clean flow):
     - On `Some(event) = data_rx.recv()`: apply `e.book_event(event, now)?`, drain any already-queued messages from `data_rx.try_recv()` (up to 16_384, coalescing burst frames before acting), and if any drained event was `Deribit`, `Poly`, or `User` (not pure heartbeat-only), immediately call `if let Some(why) = e.tick(unix_us())? { return Ok(why); }`.
     - On `rr = wait_job(&mut e.write)`: set `e.write = None; e.write_reply(rr?, unix_us())?;`, drain `data_rx.try_recv()`, and immediately call `if let Some(why) = e.tick(unix_us())? { return Ok(why); }` so `cancel_ack -> replacement submit` has **0ms timer wait**!
     - On `rr = wait_job(&mut e.read)`: set `e.read = None; e.read_reply(rr?, unix_us())?;`, drain `data_rx.try_recv()`, and immediately call `if let Some(why) = e.tick(unix_us())? { return Ok(why); }` so `reconciled -> first TakeProfit submit` has **0ms timer wait**!
   - Keep the 50ms `tick.tick()` interval as the fallback heartbeat timer (handles TTL expiries, 20s unwind boundary, R4 staleness timeouts, periodic R6 reconcile scheduling, paper IOC 180ms hold, and hourly digests).

### Fix 3: Unblock Routine 10s R6 Reconcile & Optimize Post-Fill Settlement Polling
**Files**: `src/live_runner.rs`, `src/oms.rs`

1. **Routine R6 non-blocking reads (`live_runner.rs::tick`)**:
   - Remove `&& self.read.is_none()` from `live_ready`.
   - Keep all safety gates: `a.ready`, `self.user_slot == Some(a.market.slot_s)`, `a.orphans.is_empty()`, `self.write.is_none()`, `self.force_cancel.is_none()`, `now - a.last_rest < 2 * R6_US`, `now >= a.reject_backoff_until`.
   - Existing `a.epoch != epoch || self.write.is_some()` check in `read_reply(ReadReply::Recon)` already guarantees stale in-flight reads are discarded safely if a write occurs concurrently.
   - Note: `reconcile_job()` still guards `if self.read.is_some() || self.write.is_some()` so at most one background reconcile runs at a time.
2. **Parallel `lookup(id)` in `oms.rs::reconcile`**:
   - Replace the sequential `for id in ... { self.lookup(id).await? }` loop with `futures_util::future::try_join_all(...)` so multi-order lookups finish in 1 RTT instead of N RTTs.
3. **Faster BUY settlement polling + Non-blocking SELL settlement (`live_runner.rs`)**:
   - Track `last_buy_fill: Option<i64>` and `last_sell_fill: Option<i64>` (or `pending_buy_settle: bool`) on `Active`.
   - On `account()` when `!self.paper && shares > 0.0`:
     - Always set `a.last_trade = Some(now)` and `a.reconcile_at = now + 200_000` (down from `350_000`).
     - If `order.side == Side::Buy`: set `a.pending_buy_settle = true` and `a.ready = false` (must wait for Polygon ERC-1155 tokens to settle before selling).
     - If `order.side == Side::Sell`: **do NOT set `a.ready = false`** if `!a.pending_buy_settle` and `!a.orders.values().any(|o| o.verify)`! Local `a.inventory.shares` has already been decremented, and we cap spendable cash passed into `Tick.pusd` to `a.settled.map_or(a.inventory.pusd, |s| a.inventory.pusd.min(s.pusd))` so unsettled sell proceeds can NEVER be overspent!
   - On `reconcile_balances()`:
     - When `balances_match_tol(actual, a.buy_fee_tol)` succeeds: clear `a.pending_buy_settle = false`, sync `a.inventory = actual`, clear `a.buy_fee_tol`, and set `a.ready` normally.
     - When `!balances_match_tol(actual, a.buy_fee_tol)`:
       - Retry fast during active settlement: `let retry_us = if a.last_trade.is_some_and(|t| now - t <= 5 * SEC) { 150_000 } else { 500_000 }; a.reconcile_at = now + retry_us;`
       - If `!a.pending_buy_settle` AND `actual.shares[0] + 1e-6 >= a.inventory.shares[0]` AND `actual.shares[1] + 1e-6 >= a.inventory.shares[1]` AND `a.last_trade.is_some_and(|t| now - t <= 10 * SEC)` AND `a.orphans.is_empty()` AND `!a.orders.values().any(|o| o.verify)`:
         - This is purely a recent SELL awaiting on-chain settlement (on-chain shares haven't dropped yet, local shares are already conservatively lower). Keep `a.inventory` untouched (never re-credit sold shares!), keep `a.ready = self.user_slot == Some(a.market.slot_s)`, and let fast 150ms reconcile finish in the background!
       - Otherwise (BUY settlement pending, or unexpected discrepancy, or `> 10s`): set `a.ready = false` as before, and still trip fatal `R6_inventory_mismatch` if `a.last_trade.is_none_or(|t| now - t > 35 * SEC)`.
     - Always pass `pusd: a.settled.map_or(a.inventory.pusd, |s| a.inventory.pusd.min(s.pusd))` into `Tick` in live mode (`!self.paper`), so unsettled sell proceeds are never spent prematurely.

### Fix 4: Dedicated Write HTTP Client + HTTP/2 Keep-Alive
**Files**: `src/main.rs`, `src/oms.rs`, `src/live_runner.rs`

1. In `main.rs::http_client(timeout)`:
   - Add:
     - `.tcp_keepalive(Some(Duration::from_secs(15)))`
     - `.http2_keep_alive_interval(Some(Duration::from_secs(10)))`
     - `.http2_keep_alive_timeout(Duration::from_secs(5))`
     - `.http2_keep_alive_while_idle(true)`
2. In `oms.rs::Clob`:
   - Hold separate `write_client: Client` and `read_client: Client`.
   - Keep `Clob::new(client, creds, health)` backward-compatible (uses `client.clone()` for both) and add `Clob::with_clients(write_client, read_client, creds, health)`.
   - Route `submit`, `cancel`, `cancel_all` through `write_client`; route `book`, `closed_only`, `lookup`, `balance`, `open_orders` through `read_client`.
3. In `live_runner.rs::run`:
   - Build two distinct `http_client(Duration::from_secs(2))?` instances (`write_http` and `read_http`), pass both to `Clob::with_clients`, and pass `read_http` to `discover(...)`.

### Fix 5: Strategy Parity & Take-Profit Anti-Thrash in `strategy_v41.rs`
**Files**: `src/strategy_v41.rs`, `src/live_runner.rs`

1. **Immediate cancel of `Role::Entry` when medium entry signal fades**:
   - In `strategy_v41.rs::decide()`, for any resting order `r` with `r.order.role == Role::Entry`:
     - In addition to `now - r.sent_at >= 450_000 || hard || rem <= 75.0`, compute whether the directional entry signal still holds:
       - `let dir = if r.order.token == Token::Up { 1.0 } else { -1.0 };`
       - Entry signal is active iff `sig` is `Some(s)` AND `(0.12..=0.88).contains(&s.mid)` AND `dir * s.s500 >= 0.0075` AND `dir * s.s250 > 0.0` AND `self.quote.is_some_and(|q| dir * q.imb > -0.10)`.
       - If `!entry_signal_active`, return `Some(Action::CancelOrder(r.id.clone()))` immediately!
2. **`TakeProfit` price clamping (`<= 99`) & `bid >= 99` guard**:
   - In `strategy_v41.rs::decide()` TakeProfit loop:
     - If `bid >= 99`, `continue;` (cannot place post-only sell above `0.99`; avoids `raw == 100` or `post_only_cross`).
     - Clamp `raw`:
       ```rust
       let raw = if reversal {
           (bid + 1).min(99)
       } else {
           let desired = f(token) + tp + if token == Token::Up { -skew } else { skew };
           ((desired * 100.0 - 1e-10).ceil() as i32).max(bid + 1).min(99)
       };
       ```
3. **Align Maker `Entry` upper bound with backtest**:
   - Change `(0.0075..0.0105).contains(&s.s500.abs())` to `s.s500.abs() >= 0.0075` (matching `ablate_live_exec_v42.py:530` when Snipe is in cooldown or filtered by `Max3c`/edge).
4. **`TakeProfit` 1¢ jitter anti-thrash dwell (`--tp-reprice-ms`, default `250`)**:
   - Add `pub tp_reprice_ms: u64` to `Config` and `--tp-reprice-ms` (default `250`, valid `0..=5000`) to `live_runner::Args`.
   - In `decide()` when checking a resting `Role::TakeProfit` order of the same token and side:
     - If `r.order.price_c == o.price_c` -> keep (no action).
     - If `(r.order.price_c - o.price_c).abs() == 1` AND `!reversal` AND `now - r.sent_at < (self.cfg.tp_reprice_ms as i64) * 1_000` -> keep resting order in queue (do NOT cancel/replace)!
     - Otherwise (price moved `>= 2¢`, OR `reversal` is true, OR dwell elapsed) -> cancel and reprice immediately!
     - Note: `danger` shield cancels at the top of `decide()` run BEFORE this and ALWAYS cancel immediately with 0ms dwell!

---

## Safety & Non-Regression Invariants

1. **Zero new Cargo dependencies** — `Cargo.lock` must stay unchanged (`cargo test --locked` and `cargo build --release --locked` must pass).
2. **Zero compiler warnings** — `RUSTFLAGS="-D warnings" cargo test --locked` must pass cleanly.
3. **Zero live network calls or live trades** during development and tests.
4. **Preserve all R1–R8 kill switches, `.session.lock` semantics, `POLY_1271` signing, and PushPlus alert contracts.**
5. **Required new/updated tests**:
   - `live_feeds`: Market WS `PONG` emits `PolyAlive` ONLY when both books are `ready`, does NOT emit `PolyAlive` when a book is unready, and `PolyAlive` refreshes `a.poly_at` ONLY after initial ready book observation.
   - `strategy_v41`:
     - Event-driven sub-25ms Deribit updates immediately recompute fresh `Signal` (never returns stale cached signal).
     - `ago()` with ±5ms–15ms timer jitter matches exact 250/500/1000ms lookback without jumping +50ms backward.
     - `Role::Entry` cancels immediately when `s500` fades below `0.0075`, `s250 <= 0`, or `imb <= -0.10`; still honors 450ms TTL when signal stays active.
     - `TakeProfit` clamps `raw` to `99` when `bid == 98` and `desired > 0.99`, and skips GTX when `bid == 99`.
     - Maker `Entry` fires for `|s500| >= 0.0105` when Snipe is blocked by cooldown or `Max3c` spread.
     - `TakeProfit` 1¢ non-reversal jitter respects `tp_reprice_ms` dwell, while `>= 2¢` move, `reversal`, and `danger` cancel immediately with 0ms dwell.
   - `live_runner`:
     - Routine 10s R6 `self.read.is_some()` does NOT block `live_ready` / order submission while `a.ready == true`.
     - BUY fill sets `a.ready = false` with `200ms` initial reconcile and `150ms` pending retry; SELL fill keeps `a.ready == true`, caps spendable `pusd` at `min(local, settled)`, never re-credits sold shares during pre-settlement reconcile, and still trips `R6_inventory_mismatch` after 35s.
     - `--tp-reprice-ms` CLI validation (`0..=5000`).
   - `oms`: `Clob::with_clients` routes writes to `write_client` and reads to `read_client`, and parallel `lookup` works cleanly.

---

## Execution & Verification Steps

1. Hand this plan directly to Codex (`gpt-6.2-astra` / `xhigh`) scoped to `live_s6_rust/`.
2. Codex implements Fixes 1–5 + tests and runs:
   - `RUSTFLAGS="-D warnings" cargo test --locked`
   - `cargo build --release --locked`
3. Write concise summary of changes & test results to `live_s6_rust/codex_latency_parity_report.md`.
4. After Codex finishes, inspect `git diff`, verify on Ireland Linux (`cargo test --locked` + `cargo build --release --locked`), and decide with user whether to hot-roll `poly-v41-live.service` & push to GitHub.
