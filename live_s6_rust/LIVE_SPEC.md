# `poly_s6_probe` — Production Live-Trading Extension Specification (`live-trade` + `POLY_1271`)

## 1. Objective
Extend the existing Rust crate `poly_s6_probe` inside `C:\heisuo\project\AI_design\hft-market-making\live_s6_rust` to add a **production-grade, micro-live-ready V4.1 trading engine** (`live-trade` subcommand) plus native **`SignatureTypeV2::POLY_1271` (`signature_type = 3`)** order signing (used by Polymarket's 2026 Deposit Smart Wallets), while preserving all existing subcommands (`bench-rest`, `bench-sign`, `probe-ws`, `auth-probe`) and keeping 0 compiler warnings (`RUSTFLAGS="-D warnings"`) and pure `rustls` (zero OpenSSL).

---

## 2. Mandatory Upgrade 1: Polymarket CLOB V2 `POLY_1271` (`signature_type = 3`) Signing

Exact verified constants from Polymarket's official `py_clob_client_v2`:
- `DOMAIN_TYPE_HASH = 0x8b73c3c69bb8fe3d512ecc4cf759cc79239f7b179b0ffacaa9a75d522b39400f`
- `CTF_EXCHANGE_V2_DOMAIN_NAME = "Polymarket CTF Exchange"`
- `CTF_EXCHANGE_V2_DOMAIN_VERSION = "2"`
- `exchange_v2 (neg_risk=false) = 0xE111180000d2663C0091e4f400237545B87B996B`
- `neg_risk_exchange_v2 (neg_risk=true) = 0xe2222d279d744050d28e00520010520000310F59`
- `ORDER_TYPE_STRING = "Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)"` (`len = 186 = 0x00ba`)
- `ORDER_TYPE_HASH = 0xbb86318a2138f5fa8ae32fbe8e659f8fcf13cc6ae4014a707893055433818589`
- `SOLADY_TYPE_HASH = 0x6ba028565cb324c2aa02bb714b9816d0bddd557a2f33bb36cf13272a4256bd42`
- `DEPOSIT_WALLET_NAME_HASH = 0xd682b529a17cda19aa275f3a050608f9e9401fadd1b0d233d81519972295828b`
- `DEPOSIT_WALLET_VERSION_HASH = 0xc89efdaa54c0f20c7adf612882df0950f5a951637e0307cdcb4c672f298b8bc6`
- `DEPOSIT_WALLET_DOMAIN_SALT = [0u8; 32]`

Exact algorithm for `signatureType == 3 (POLY_1271)`:
1. In `OrderV2`: **both `maker` AND `signer` equal the smart-wallet `funder` address** (NOT the EOA!). HTTP L2 header `poly_address` STILL uses the checksummed **EOA** address derived from `POLY_PRIVATE_KEY`!
2. Compute `contents_hash = struct_v2(&order)` (12-word keccak256).
3. Compute `typed_data_sign_struct_hash = keccak_words([SOLADY_TYPE_HASH, contents_hash, DEPOSIT_WALLET_NAME_HASH, DEPOSIT_WALLET_VERSION_HASH, uint(137), address_word(order.signer), DEPOSIT_WALLET_DOMAIN_SALT])`.
4. Compute `digest = keccak256("\x19\x01" || app_domain_separator || typed_data_sign_struct_hash)`.
5. Sign `digest` with the EOA `SigningKey` -> `inner_sig` (65 bytes: `r || s || v`, `v = 27 + recid`).
6. Assemble final 317-byte `POLY_1271` signature:
   `inner_sig (65B) || app_domain_separator (32B) || contents_hash (32B) || ORDER_TYPE_STRING.as_bytes() (186B) || (ORDER_TYPE_STRING.len() as u16).to_be_bytes() (2B)` -> `"0x" + hex`.

### Official Golden Test Vectors (MUST pass exact byte-for-byte unit test!):
Parameters: `private_key = uint(1)` (dummy test key only), `maker = signer = 0x1111111111111111111111111111111111111111`, `salt = 123456789`, `tokenId = "57896044618658097711785492504343953926634992332820282019728792003956564820091"`, `makerAmount = 50000`, `takerAmount = 5000000`, `side = 0 (BUY)`, `signatureType = 3`, `timestamp = 1795342000000`, `metadata = [0;32]`, `builder = [0;32]`:
- `neg_risk = false` (`0xE111180000d2663C0091e4f400237545B87B996B`):
  `0x9b90be46ce957d87c671aa3cf23bb7bfb2b253e02273e68e5ad3179fd1f9920b2a50b27cb84d0bdeb8fe3708da16325d25a5d0cf8d479d2282af742f920279c31c3264e159346253e26a64e00b69032db0e7d32f94628de3e6eecb50304d7af3d21858f45666d35139dfda3dbd3675f7d28ccd71eeb40d53193135fa1b69d780a44f726465722875696e743235362073616c742c61646472657373206d616b65722c61646472657373207369676e65722c75696e7432353620746f6b656e49642c75696e74323536206d616b6572416d6f756e742c75696e743235362074616b6572416d6f756e742c75696e743820736964652c75696e7438207369676e6174757265547970652c75696e743235362074696d657374616d702c62797465733332206d657461646174612c62797465733332206275696c6465722900ba`
- `neg_risk = true` (`0xe2222d279d744050d28e00520010520000310F59`):
  `0xf59ff9dd911271eb05c43c99aa56839494aefe7960cbd7b9df87b84a4c23048958a81e7a6209df8f7433f01d45340edb8734c286c999d77875f77b1242e9bf831c9b858f53327b0bd13af8ec14cfb35234fb9eb7b0504d1a4e61f433840d30e81a1858f45666d35139dfda3dbd3675f7d28ccd71eeb40d53193135fa1b69d780a44f726465722875696e743235362073616c742c61646472657373206d616b65722c61646472657373207369676e65722c75696e7432353620746f6b656e49642c75696e74323536206d616b6572416d6f756e742c75696e743235362074616b6572416d6f756e742c75696e743820736964652c75696e7438207369676e6174757265547970652c75696e743235362074696d657374616d702c62797465733332206d657461646174612c62797465733332206275696c6465722900ba`

Also update `auth_probe.rs` so `POLY_SIGNATURE_TYPE` supports `0..=3` (default `0`; `1/2/3` require `POLY_FUNDER`), using `POLY_1271` signing when `signature_type == 3` (remember: for `signature_type == 3`, `order.core.maker = funder` AND `order.core.signer = funder`, while L2 HTTP header `poly_address` STILL uses the checksummed EOA address derived from `POLY_PRIVATE_KEY`!). Also add `--skip-website-geoblock` (default `false`) to `auth-probe` so live verification can run directly against `clob.polymarket.com` (which enforces its own authoritative API access check and returns HTTP 403 if restricted) even when the website-only `/api/geoblock` endpoint differs.

### Verified Live CLOB V2 Authenticated REST Schemas (Exact!):
IMPORTANT: For ALL L2 HMAC signatures, sign `timestamp + METHOD + path_without_query_string + body` (query params are NEVER included in the HMAC path!).
- `POST /order` -> HMAC path `"/order"`, body = compact JSON order payload. Response: `{"success": bool, "orderID": "0x...", "status": "live"|"matched"|"delayed"|"unmatched", "makingAmount": "...", "takingAmount": "...", "errorMsg": "..."}`.
- `DELETE /order` -> HMAC path `"/order"`, body = `{"orderID":"0x..."}`. Response: `{"canceled": ["0x..."], "not_canceled": {...}}`.
- `DELETE /cancel-all` -> HMAC path `"/cancel-all"`, body = `""`.
- `GET /balance-allowance` -> HMAC path `"/balance-allowance"`, body = `""`, query params `signature_type=<u8>&asset_type=COLLATERAL` OR `signature_type=<u8>&asset_type=CONDITIONAL&token_id=<decimal_token_id>`.
  Response: `{"balance": "298797259", "allowances": {...}}` where `balance` is an integer string in **micro units (`1e6`)** (`298797259` -> `298.797259 pUSD` or shares!).
- `GET /data/orders` -> HMAC path `"/data/orders"`, body = `""`, query params `next_cursor=MA==` (optionally `&market=<condition_id>`).
  Response is paginated JSON object: `{"data": [ {"id": "0x...", "market": "...", "asset_id": "...", "side": "BUY"|"SELL", "original_size": "...", "size_matched": "...", "price": "...", "status": "LIVE"|...}, ... ], "next_cursor": "LTE="}` (`"LTE="` means end of pages).
- `GET /auth/ban-status/closed-only` -> HMAC path `"/auth/ban-status/closed-only"`, body = `""`.
  Response: `{"closed_only": false}`. In `--paper=false` mode, check this on startup: if `closed_only == true`, trigger R8 and exit cleanly without placing any order!

---

## 3. Mandatory Upgrade 2: Exact Integer Order Amount Math (Zero Float Precision Errors)
For `btc-updown-15m` (`tick_size = 0.01`, `RoundConfig(price=2, size=2, amount=4)`):
- Represent price in integer cents `price_c` (`1..=99`) and share quantity in integer hundredths `size_h` (`1..`, e.g., `500` = `5.00` shares).
- `shares_micro = size_h * 10_000` (since `1 share = 1_000_000` base units).
- `quote_micro = size_h * price_c * 100` (exact 4-decimal quote amount in `1e6` base units, ALWAYS integer!).
- For **`BUY`**: `makerAmount = quote_micro`, `takerAmount = shares_micro`, `side = "BUY"` (`0`).
  - Enforce Polymarket rules: `size_h >= 500` (`>= 5.00` shares) AND for `FAK` BUY orders `quote_micro >= 1_000_000` (`>= 1.00 pUSD`; if `size_h * price_c * 100 < 1_000_000`, bump `size_h` up to `ceil(10_000 / price_c)` rounded to `100` or skip if exceeding max_pos!).
- For **`SELL`**: `makerAmount = shares_micro`, `takerAmount = quote_micro`, `side = "SELL"` (`1`).
  - Note: resting `GTC` (`postOnly: true`) SELL requires `size_h >= 500` (`>= 5.00` shares); `FAK` SELL is allowed for `100 <= size_h` (`>= 1.00` shares, e.g. cleaning up partial fills!).
- Wire JSON for `POST /order` (verified live):
  ```json
  {
    "order": {
      "salt": 1495937640641,
      "maker": "0x...",
      "signer": "0x...",
      "tokenId": "...",
      "makerAmount": "...",
      "takerAmount": "...",
      "side": "BUY",
      "expiration": "0",
      "signatureType": 3,
      "timestamp": "1795342022197",
      "metadata": "0x0000000000000000000000000000000000000000000000000000000000000000",
      "builder": "0x0000000000000000000000000000000000000000000000000000000000000000",
      "signature": "0x..."
    },
    "owner": "<POLY_API_KEY>",
    "orderType": "GTC",
    "deferExec": false,
    "postOnly": true
  }
  ```
  For `FAK` Taker orders: `"orderType": "FAK"`, `"postOnly": false`, `"deferExec": false`.

---

## 4. Mandatory Upgrade 3: Production `live-trade` Subcommand (`strategy_v41.rs`, `oms.rs`, `live_runner.rs`)

### 4.1 CLI Interface (`live-trade`)
```
poly_s6_probe live-trade
  --paper <bool>               (default: true! MUST explicitly pass --paper=false for live orders)
  --base-qty <f64>             (default: 5.0 shares — Stage 2 micro-live safe default)
  --boost-qty <f64>            (default: 8.0 shares)
  --max-pos <f64>              (default: 15.0 shares)
  --dyn-l1-frac <f64>          (default: 0.50 — DynL1_50%: caps each entry to floor(0.50 * L1_qty), set 0.0 to disable)
  --max-spread-open <f64>      (default: 0.03 — frozen Max3c open/increase IOC cap; exempted on position-reducing IOC)
  --daily-loss-limit <f64>     (default: 25.0 USD — R7 hard kill switch)
  --mkt-fee-soft <f64>         (default: 4.0 USD — R1 soft CB -> 4s cooldown + 0.5x size)
  --mkt-fee-hard <f64>         (default: 6.0 USD — R1 hard CB -> unwind-only)
  --enable-regime-gate <bool>  (default: true — 32-market / 8h causal rolling regime gate)
  --duration-sec <u64>         (default: 0 — 0 means run continuously until Ctrl+C / SIGTERM or Kill Switch)
  --out-dir <PathBuf>          (default: ./live_out)
```
Note: Cleanly remove any unused `libm` dependency warning in `Cargo.toml` (only keep `libm` if used, or move to `[dev-dependencies]` if only used in tests — zero warnings under `RUSTFLAGS="-D warnings"`!).

### 4.2 Dedicated Async Feeds (Zero-Blocking Architecture)
1. **Deribit L1 WS (`wss://www.deribit.com/ws/api/v2`)** — **SINGLE external price lighthouse**:
   - Subscribe `["quote.BTC-PERPETUAL"]` + `set_heartbeat` (interval 15s) + respond to `test_request`.
   - Extract `mid = 0.5 * (best_bid_price + best_ask_price)` AND L1 imbalance `imb = (best_bid_amount - best_ask_amount) / (best_bid_amount + best_ask_amount)` (`0.0` if sum <= 0).
   - Stamp `recv_ts_us`, push to strategy channel. Auto-reconnect with exponential backoff (`250ms..15s`).
2. **Polymarket Market WS (`wss://ws-subscriptions-clob.polymarket.com/ws/market`)**:
   - Auto-discover live `btc-updown-15m-{slot}` via `gamma.rs` (subscribe BOTH `up_token` and `down_token`!).
   - Maintain **exact real-time L2 book maps** (`BTreeMap<i32, f64>` price_cents -> size) per token (`up` and `down`) from `book` snapshots + `price_change` deltas (`size == 0` removes level) + `best_bid_ask` sanity updates!
   - This gives **exact real L1 resting quantity** (`up_bid_qty`, `up_ask_qty`, `down_bid_qty`, `down_ask_qty`) required for `DynL1_50%`!
   - Also keep `10s` `"PING"` heartbeat and seamless dynamic `subscribe`/`unsubscribe` rollover across 15m slot boundaries!
3. **Polymarket User WS (`wss://ws-subscriptions-clob.polymarket.com/ws/user`)** (enabled when `--paper=false`):
   - Subscribe on connect with `{"auth":{"apiKey":...,"secret":...,"passphrase":...},"markets":[active_condition_id],"type":"USER"}` and update on 15m rollover.
   - Send `{}` heartbeat every 10s.
   - Parse `order` and `trade` events to update live order status (`LIVE`, `MATCHED`, `CANCELLED`) and `size_matched` immediately!
4. **10-Second REST Reconciliation Task (`R6`, enabled when `--paper=false`)**:
   - Every 10s calls:
     - `GET /balance-allowance?asset_type=COLLATERAL&signature_type={st}` -> true `pUSD` balance
     - `GET /balance-allowance?asset_type=CONDITIONAL&token_id={up_token}&signature_type={st}` -> true `up_shares`
     - `GET /balance-allowance?asset_type=CONDITIONAL&token_id={down_token}&signature_type={st}` -> true `down_shares`
     - `GET /data/orders?market={condition_id}` -> check live open orders on exchange; if any unknown orphan order exists, immediately `DELETE /order` it and log a warning!
   - Overwrites local inventory (`up_shares`, `down_shares`, `pusd_balance`) with exchange truth so local state can NEVER drift!

### 4.3 Exact V4.1 Strategy Core (`strategy_v41.rs`) — Pure Deterministic State Machine
Implement the strategy core as a pure, unit-testable state machine driven on a **50ms tick** (matching our verified backtest `run_v41_adaptive_6m.py` & `backtest_true_capacity_deribit38d.py`!) emitting `Action` enums (`SubmitFak`, `SubmitGtx`, `CancelOrder`, `CancelAll`, `HaltKillSwitch`):
1. **Causal 5-Second Dynamic Volatility**:
   - Sample Deribit `mid` every **5 seconds** (`5_000_000 us`), keep a rolling deque of up to **180 squared log returns** (15 minutes), compute `sigma_1s = sqrt(mean(r5^2) / 5.0)`, and `eff_sigma = 0.00028_f64.max(5.5 * sigma_1s)`.
2. **Causal 50ms Ring Buffer & Local Binary Delta**:
   - Maintain 50ms ring buffer (last 32 steps = 1.6s) of `deribit_mid` and `poly_up_mid`.
   - `r_250 = ln(db_now / db_5steps_ago)`, `r_500 = ln(db_now / db_10steps_ago)`, `r_1000 = ln(db_now / db_20steps_ago)`.
   - `dp_poly_500 = up_mid - up_mid_10steps_ago`.
   - `p_clip = up_mid.clamp(0.05, 0.95)`, `delta_bin = phi(norm_inv(p_clip)) / (eff_sigma * rem_sec.max(10.0).sqrt())`.
   - `sig_250 = delta_bin * r_250`, `sig_500 = delta_bin * r_500`, `sig_1000 = delta_bin * r_1000`.
   - `fair_up = (up_mid + 1.15 * sig_500 + 0.45 * sig_250 + 0.65 * dp_poly_500).clamp(0.01, 0.99)`.
3. **Dual-Token Zero-Short Inventory Mapping (`up_shares`, `down_shares`, `net_pos = up_shares - down_shares`)**:
   - **Never sell shares you don't own!**
   - **Action mapping**:
     - **Want Bullish (`+Δ`)**:
       - If `down_shares >= 1.0` -> **SELL `Down`** token (up to `floor(down_shares * 100) / 100`, reducing risk!).
         - Note: for resting `GTX` SELL on `Down`, requires `qty >= 5.0` shares; if `1.0 <= down_shares < 5.0`, do NOT submit a rejected `<5`-share GTC — let reversal/unwind `FAK` SELL clean it up (or if `down_bid >= target_down_ask`, send `FAK` SELL `Down`!).
       - Else -> **BUY `Up`** token (`qty >= 5.0`, and for `FAK` BUY `qty * up_ask >= 1.00 pUSD`).
     - **Want Bearish (`-Δ`)**:
       - If `up_shares >= 1.0` -> **SELL `Up`** token (up to `floor(up_shares * 100) / 100`, reducing risk!).
         - Same sub-5-share GTC guard: only send `GTX` SELL when `qty >= 5.0`; use `FAK` SELL for `<5`-share cleanup when crossing or unwinding!
       - Else -> **BUY `Down`** token (`qty >= 5.0`, and for `FAK` BUY `qty * down_ask >= 1.00 pUSD`).
4. **Priority Order of Decisions on Every 50ms Tick**:
   - **Guard 0 — Kill Switches R4 / R5 / R7 / R8**:
     - If Deribit stale `> 1.5s` OR Poly WS stale `> 2.0s` -> `CancelAll`, reset healthy timer, skip new entries until both feeds are continuously fresh for `5.0s`.
     - If `5` consecutive HTTP RTT `> 250ms` or transport errors (R5) -> `CancelAll`, pause `30s`.
     - If slot elapsed `< 3.0s` (warmup) or `rem_sec <= 2.0s` -> `CancelAll`, skip.
   - **Priority 1 — R2 Hard Unwind (`rem_sec <= 20.0s`)**:
     - `CancelAll` resting orders.
     - Every `500ms`, if `up_shares >= 1.0`: `FAK` SELL `Up` at `max(0.01, up_bid - slip)` (`slip = 0.01`, or `0.03` if `rem_sec <= 5.0s`); else if `down_shares >= 1.0`: `FAK` SELL `Down` at `max(0.01, down_bid - slip)`. Exempt from `max_spread_open`!
   - **Priority 2 — Dual-Source Cancel Shield & 450ms Maker Entry TTL**:
     - `ask_danger = sig_250 > 0.0018 || sig_500 > 0.0032 || dp_poly_500 > 0.0075` (threatens bearish resting quotes: SELL `Up` or BUY `Down` -> cancel them + `700ms` pause).
     - `bid_danger = sig_250 < -0.0018 || sig_500 < -0.0032 || dp_poly_500 < -0.0075` (threatens bullish resting quotes: BUY `Up` or SELL `Down` -> cancel them + `700ms` pause).
     - Any resting entry `GTX` order alive `>= 450ms` -> cancel immediately!
   - **Priority 3 — High-Conviction `FAK` Taker Snipe** (`rem_sec > 75.0s`, `0.12 <= up_mid <= 0.88`, `!cb_hard`, `!in_flight_ioc`, cooldown `1.2s` or `4.0s` under soft CB):
     - Fee curve: `fee(p) = 0.05 * p * (1.0 - p)`.
     - **Bullish trigger**: `sig_500 >= 0.0105 && sig_250 > 0.0 && sig_1000 > 0.0 && imb > -0.15`:
       - If reducing (`down_shares >= 1.0`): `exec_px = down_bid`, `fair_down = 1.0 - fair_up`, `edge = exec_px - fair_down - fee(exec_px)`, threshold `0.0039` (exempt from `max_spread_open`!), `qty = floor(down_shares * 100)/100` (capped at target size).
       - Else opening (`BUY Up`): require `up_spread <= max_spread_open` (**Max3c!**), `up_ask <= 0.88`, `edge = fair_up - up_ask - fee(up_ask) >= 0.0065`, target `qty = (boost_qty if sig_500 >= 0.0189 else base_qty) * cb_scale * regime_scale`; if `dyn_l1_frac > 0.0`, apply `qty = qty.min((up_ask_qty * dyn_l1_frac).floor())`, cap by `max_pos - net_pos`, enforce `qty >= 5.0` AND `qty * up_ask >= 1.00 pUSD` AND `pusd_balance >= qty * up_ask + 2.0`!
     - **Bearish trigger**: exact symmetric mirror (if `up_shares >= 1.0` -> SELL `Up`, else BUY `Down` with `down_spread <= max_spread_open`, `down_ask <= 0.88`, `fair_down - down_ask - fee(down_ask) >= 0.0065`)!
   - **Priority 4 — 0%-Fee `GTX (postOnly)` Dynamic Take-Profit Exit** (when `up_shares >= 5.0` or `down_shares >= 5.0`, `rem_sec > 20.0s`):
     - Compute `bin_var_w = (4.0 * p_clip * (1.0 - p_clip)).max(0.25)`, `q_norm = (net_pos / max_pos).clamp(-1.5, 1.5)`, `skew = bin_var_w * (0.030 * q_norm + 0.025 * q_norm.signum() * q_norm * q_norm)`, `tp_dyn = 0.018 * (rem_sec / 240.0).clamp(0.35, 1.0)`.
     - If `up_shares >= 5.0` (and not `ask_paused`): `t_ask = if sig_500 < -0.004 { up_bid + 0.01 } else { (fair_up + tp_dyn - skew).max(up_bid + 0.01) }`, ceil to `0.01`, post `GTX` SELL `Up` (re-quote only if price changed `>= 0.009`).
     - If `down_shares >= 5.0` (and not `bid_paused`): `t_ask_down = if sig_500 > 0.004 { down_bid + 0.01 } else { ((1.0 - fair_up) + tp_dyn + skew).max(down_bid + 0.01) }`, ceil to `0.01`, post `GTX` SELL `Down`.
     - If `1.0 <= up_shares < 5.0` and `sig_500 < -0.004` (reversal with sub-5-share dust): clean up via `FAK` SELL `Up` at `up_bid`. Symmetric for `down_shares`.
   - **Priority 5 — 0%-Fee `GTX (postOnly)` Medium-Signal Entry** (`0.0075 <= |sig_500| < 0.0105`, `rem_sec > 75.0s`, `0.12 <= up_mid <= 0.88`, `!cb_hard`, `450ms` TTL):
     - Bullish (`sig_500 >= 0.0075`, `sig_250 > 0`, `imb > -0.10`, not `bid_paused`, `net_pos < max_pos - 0.5*base_qty`): post `GTX` BUY `Up` at `min(up_ask - 0.01, up_bid)` (`qty >= 5.0`, subject to `dyn_l1_frac` and balance check).
     - Bearish (`sig_500 <= -0.0075`, `sig_250 < 0`, `imb < 0.10`, not `ask_paused`, `net_pos > -max_pos + 0.5*base_qty`): post `GTX` BUY `Down` at `min(down_ask - 0.01, down_bid)`.
5. **Causal 8h (32-Market) Rolling Regime Gate (`bps`-based for scale-invariance!)**:
   - After each 15m market closes, record its realized `net_pnl` & `traded_usd`.
   - Once `>= 32` markets observed, compute rolling 32-market `bps = sum(pnl) / sum(vol).max(1.0) * 10_000`:
     - If full (`scale=1.0`) and rolling `bps < -30.0` (or mean pnl `< -0.10 * (base_qty / 20.0)`) -> drop to probe mode (`regime_scale = 0.20`, floored at `5` shares min order size!).
     - If probe and rolling `bps > +100.0` -> return to `1.0`.
6. **Paper Mode (`--paper=true`) vs Live Mode (`--paper=false`)**:
   - In `--paper=true`, the **exact same** strategy loop, feeds, book maintenance, signal math, and order decisions run — simulated fills execute against the live Polymarket L1 book with `180ms` simulated Taker Hold and log to `live_orders.csv` & `live_markets.csv` without calling authenticated `POST /order`!
   - In `--paper=false`, calls real CLOB V2 `POST /order`, `DELETE /order`, `DELETE /cancel-all` using persistent HTTP/2 `reqwest` client (`TCP_NODELAY`), **NEVER** calls `polymarket.com/api/geoblock` as a hard blocker (only calls `clob.polymarket.com` directly, enforcing **Kill Switch R8**: any `HTTP 403` / `"restricted"` / `"close-only"` from `clob.polymarket.com` triggers ZERO retry, immediate `DELETE /cancel-all`, and clean halt!).
   - On `Ctrl+C` / `SIGTERM` or `--duration-sec` expiry: **ALWAYS calls `DELETE /cancel-all` first**, waits up to 2s, flushes `live_orders.csv`, `live_markets.csv`, and `live_summary.json`, and exits cleanly!

---

## 5. Verification Requirements (Mandatory Before Finishing!)
1. Remove any unused-dependency warning (`libm` in `Cargo.toml` -> `[dev-dependencies]` if only used in tests, or clean up).
2. Add comprehensive unit tests verifying:
   - **Exact byte-for-byte match** of `POLY_1271` signatures against BOTH official `py_clob_client_v2` golden vectors above (`neg_risk = false` AND `neg_risk = true`)!
   - Exact integer `makerAmount` / `takerAmount` rounding for BUY and SELL (`GTC` & `FAK`), including `$1` minimum notional protection.
   - Dual-token zero-short inventory mapping (`up_shares` / `down_shares` -> never sells unowned tokens; reducing positions exempt from `Max3c`; sub-5-share partial fills never emit invalid `<5` GTC!).
   - Causal 5-second dynamic volatility (`eff_sigma`), `Max3c` open-only enforcement, `DynL1_50%` sizing, shield cancels, 450ms TTL, 20s/5s hard unwind, and R4/R7/R8 kill switches!
3. Run `RUSTFLAGS="-D warnings" cargo test --locked` and `RUSTFLAGS="-D warnings" cargo build --release --locked` locally with **0 errors and 0 warnings**!
