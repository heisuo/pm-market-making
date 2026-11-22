# `poly_s6_probe` — Polymarket S6 Live Phase-0 Latency Probe, Shadow V4.1 & Ready-to-Run Auth Scaffold (Rust)

## 1. Objective
Build a production-grade, zero-warning, low-latency Rust CLI crate (`poly_s6_probe`, Rust edition 2021) for Phase-0 server acceptance testing (`T1–T5a` + live multi-venue S6 V4.1 shadow verification) and ready-to-run authenticated live testing (`T5b` / `T6`) on a 4-core AMD Ryzen 9 9950X Ubuntu 24.04 server in Dublin, Ireland (`eu-west-1` neighbor to Polymarket AWS `eu-west-2` London).

## 2. Hard Technical Requirements
- **Pure-Rust TLS everywhere**: Use `rustls` (`reqwest` with `rustls-tls` + `http2`, `tokio-tungstenite` with `rustls-tls-webpki-roots`) so builds succeed cleanly on BOTH Windows MSVC and Linux x86_64 without OpenSSL headaches.
- **Zero-blocking hot path**:
  - Enable `TCP_NODELAY` on all WebSocket TCP sockets (connect via `tokio::net::TcpStream::connect`, call `set_nodelay(true)`, then `tokio_tungstenite::client_async_tls_with_config` or standard connector with `Connector::Rustls` + `disable_nagle = true` in `connect_async_tls_with_config`).
  - Every exchange WebSocket runs in its **own dedicated Tokio task** reading frames directly off the socket, immediately stamping `recv_ts_us` (`SystemTime::now().duration_since(UNIX_EPOCH).as_micros() as i64`) **before** JSON parsing, then sending compact structs over a bounded `tokio::sync::mpsc::channel(16384)` to the aggregator/recorder/shadow engine task.
  - File I/O uses buffered writers (`BufWriter` flushed periodically every 1s) on the aggregator task or dedicated writer task so socket readers NEVER stall (`0` slow-consumer disconnects).
- **No secrets hardcoded anywhere**: Read credentials strictly from environment variables (`POLY_PRIVATE_KEY`, `POLY_API_KEY`, `POLY_API_SECRET`, `POLY_API_PASSPHRASE`, `POLY_FUNDER`, `POLY_SIGNATURE_TYPE`) ONLY inside `auth-probe`. Never log secret values.
- **Deterministic CLI via `clap` (derive)** with 4 subcommands:
  1. `bench-rest` (**T5a**)
  2. `bench-sign` (**T5a-sign**)
  3. `probe-ws` (**T2 + T3 + T4 + Live Shadow V4.1**)
  4. `auth-probe` (**T5b / T6**, scaffold ready for user credentials)

---

## 3. Subcommand Specifications

### 3.1 `gamma.rs` — Live Market Auto-Discovery
Polymarket 15-minute and 5-minute crypto Up/Down markets use deterministic Unix-aligned slugs:
- 15m slot start: `slot15 = (now_unix_s / 900) * 900`
  - Slugs: `btc-updown-15m-{slot15}`, `eth-updown-15m-{slot15}`, `sol-updown-15m-{slot15}`, `xrp-updown-15m-{slot15}`
- 5m slot start: `slot5 = (now_unix_s / 300) * 300`
  - Slug: `btc-updown-5m-{slot5}`
- Endpoint: `GET https://gamma-api.polymarket.com/events/slug/{slug}`
- JSON response structure (verified live):
  ```json
  {
    "slug": "btc-updown-15m-1795311000",
    "title": "...",
    "markets": [{
      "id": "...",
      "conditionId": "0x...",
      "clobTokenIds": "[\"<up_token_id>\", \"<down_token_id>\"]",
      "outcomes": "[\"Up\", \"Down\"]",
      "negRisk": false,
      "orderPriceMinTickSize": 0.01,
      "orderMinSize": 5,
      "endDate": "2026-11-22T01:45:00Z"
    }]
  }
  ```
- Note: `clobTokenIds` and `outcomes` are **JSON-encoded strings** inside the market object (handle both stringified JSON arrays and native JSON arrays defensively!). Map `"Up"` -> `up_token_id`, `"Down"` -> `down_token_id`.

---

### 3.2 `bench-rest` (T5a: Polymarket CLOB HTTP/2 Keep-Alive Latency + Compliance Check)
CLI flags:
- `--requests <usize>` (default `200`)
- `--interval-ms <u64>` (default `150`, avoids burst rate limits while testing warm keep-alive)
- `--out <PathBuf>` (optional JSON report path)

Behavior:
1. Check `GET https://polymarket.com/api/geoblock` and record raw JSON (`blocked`, `ip`, `country`, `region`).
2. Probe unauthenticated `POST https://clob.polymarket.com/order` with `{}` and record HTTP status (`401` vs `403`) + `cf-ray` header + body snippet.
3. Discover currently active `btc-updown-15m` `up_token_id` via `gamma.rs`.
4. Build a single persistent `reqwest::Client` with HTTP/2 adaptive window, `tcp_nodelay(true)`, `pool_max_idle_per_host(4)`, `pool_idle_timeout(90s)`.
5. Warm up 5 requests (excluded from warm stats, cold first-request RTT logged separately).
6. Run `--requests` sequential warm requests for EACH endpoint:
   - `GET https://clob.polymarket.com/time` (minimal origin RTT)
   - `GET https://clob.polymarket.com/book?token_id={up_token_id}` (real active orderbook origin RTT)
   - `GET https://clob.polymarket.com/tick-size?token_id={up_token_id}`
   - `GET https://clob.polymarket.com/fee-rate?token_id={up_token_id}` (note: also capture response body — tells us live fee rate bps!)
7. Measure exact latency in microseconds (`Instant::now()`), track HTTP status counts (200, 403, 429, other), `cf-ray` POP suffix (e.g. `DUB`, `LHR`), and compute **Min, P10, P50, P90, P95, P99, Max** in milliseconds.
8. Print a clean summary table to stdout AND write structured JSON to `--out` if specified.

---

### 3.3 `bench-sign` (T5a-sign: Polymarket CTF Exchange EIP-712 Local Signing Benchmark)
CLI flags:
- `--iterations <usize>` (default `10000`)
- `--out <PathBuf>` (optional JSON report path)

Behavior:
1. Implement **exact** Polymarket CTF Exchange EIP-712 `Order` signing using `k256` (`ecdsa::SigningKey`, `sign_prehash_recoverable`) + `tiny-keccak` (`Keccak::v256`) — zero slow runtime ABI reflection!
2. Exact EIP-712 domain (precomputed `domain_separator` once at startup):
   - `EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)`
   - `name = "Polymarket CTF Exchange"`
   - `version = "1"`
   - `chainId = 137` (Polygon mainnet)
   - `verifyingContract = 0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E` (standard binary CTF Exchange; also support NegRisk `0xC5d563A36AE78145C45a50134d48A1215220f80a` via parameter)
3. Exact EIP-712 `Order` typehash:
   - `Order(uint256 salt,address maker,address signer,address taker,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint256 expiration,uint256 nonce,uint256 feeRateBps,uint8 side,uint8 signatureType)`
4. Exact struct hash + EIP-712 digest: `keccak256("\x19\x01" || domain_separator || struct_hash)`.
5. Generate deterministic test key (NOT a real wallet!), verify signature recovers back to signer Ethereum address (self-test assertion!), warm up 500 sigs, then benchmark `--iterations` iterations where each iteration varies `salt` & `makerAmount`, computes struct hash + digest + recoverable secp256k1 signature `(r, s, v)` (65 bytes, `v = 27 + recid`), and records per-iteration microseconds!
6. Report Min, P50, P90, P95, P99, Max in microseconds (and ms), throughput (sigs/sec), and write JSON to `--out`.

---

### 3.4 `probe-ws` (T2 + T3 + T4 + Live Shadow V4.1 Multi-Venue Engine)
CLI flags:
- `--duration-sec <u64>` (default `1800`, e.g. 30 minutes)
- `--out-dir <PathBuf>` (default `./probe_out`)
- `--record-ticks` (bool flag, default `true` — writes compact CSV `ticks.csv` with every parsed L1/trade event)
- `--stress-markets` (bool flag, default `true` — subscribes to all 5 active markets `btc-15m`, `eth-15m`, `sol-15m`, `xrp-15m`, `btc-5m` = 10 tokens to test T4 multi-book throughput & rollover!)

Concurrent WebSocket Feeds (each in its own dedicated Tokio task with auto-reconnect + exponential backoff + reconnect counter):
1. **Deribit** (`wss://www.deribit.com/ws/api/v2`):
   - Subscribe: `{"jsonrpc":"2.0","id":1,"method":"public/subscribe","params":{"channels":["quote.BTC-PERPETUAL","trades.BTC-PERPETUAL.100ms"]}}`
   - Heartbeat: send `{"jsonrpc":"2.0","id":99,"method":"public/set_heartbeat","params":{"interval":15}}` and respond to `test_request` with `{"jsonrpc":"2.0","id":100,"method":"public/test","params":{}}`.
   - Parse:
     - `quote.BTC-PERPETUAL`: `exch_ts_us = data.timestamp * 1000`, `bid = best_bid_price`, `ask = best_ask_price`, `mid = (bid+ask)/2`, `venue = "deribit_quote"`.
     - `trades.BTC-PERPETUAL.100ms`: array of trades, each has `timestamp * 1000`, `price`, `amount`, `direction`, `venue = "deribit_trade"`.
2. **Coinbase Exchange** (`wss://ws-feed.exchange.coinbase.com`):
   - Subscribe: `{"type":"subscribe","product_ids":["BTC-USD"],"channels":["ticker"]}`
   - Parse `type == "ticker"`: parse RFC3339/ISO8601 `time` (microsecond precision via `chrono::DateTime::parse_from_rfc3339`) -> `exch_ts_us`, `best_bid`, `best_ask`, `price`, `last_size`, `side`, `venue = "coinbase_ticker"`.
3. **Binance Spot** (`wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker/btcusdt@aggTrade`):
   - Parse combined stream `{"stream": "...", "data": {...}}`:
     - `btcusdt@bookTicker`: NOTE Spot `bookTicker` has NO `E` timestamp! Set `exch_ts_us = 0` (exclude from one-way latency stats, still use `b`, `a` for real-time L1 mid price & cross-venue arrival comparison!), `venue = "binance_spot_bbo"`.
     - `btcusdt@aggTrade`: HAS `E` (event time ms) and `T` (trade time ms). Record `exch_ts_us = E * 1000` (and track `T` too), `price = p`, `qty = q`, `side = if m { "sell" } else { "buy" }`, `venue = "binance_spot_trade"`.
4. **Binance Futures** (`wss://fstream.binance.com/stream?streams=btcusdt@bookTicker/btcusdt@aggTrade`):
   - Parse combined stream:
     - `btcusdt@bookTicker`: HAS `E` (event time ms) and `T` (transaction time ms)! Record `exch_ts_us = E * 1000`, `bid = b`, `ask = a`, `venue = "binance_fut_bbo"`.
     - `btcusdt@aggTrade`: Record `exch_ts_us = E * 1000`, `price = p`, `qty = q`, `venue = "binance_fut_trade"`.
5. **Polymarket Market WS** (`wss://ws-subscriptions-clob.polymarket.com/ws/market`):
   - Auto-discover active tokens via `gamma.rs`. Also detect 15m (`t % 900 == 0`) & 5m (`t % 300 == 0`) rollovers cleanly! Every 5 seconds check if the current 15m or 5m slot changed; when a new slot begins, discover the new tokens (retrying quickly for up to 10s if needed) and re-subscribe / reconnect cleanly so the probe seamlessly tracks multiple consecutive `btc-15m` markets!
   - Subscribe payload: `{"type":"market","assets_ids":[...],"custom_feature_enabled":true}`.
   - Keepalive: send text `"PING"` every 10 seconds (ignore `"PONG"` responses).
   - Parse events (note: `book` messages can arrive either as a single JSON object OR a JSON array `[...]` of book snapshots — handle BOTH!):
     - `best_bid_ask`: `asset_id`, `best_bid`, `best_ask`, `timestamp` (ms string -> `* 1000`), `venue = "poly_bba"`.
     - `price_change`: `timestamp` (ms string -> `* 1000`), iterate `price_changes[]` (`asset_id`, `best_bid`, `best_ask`, `price`, `size`, `side`), `venue = "poly_pc"`.
     - `book`: `asset_id`, `timestamp` (ms string -> `* 1000`), extract best bid (max price in `bids`) and best ask (min price in `asks`), `venue = "poly_book"`.
     - `last_trade_price`: `asset_id`, `price`, `size`, `side`, `timestamp`, `venue = "poly_trade"`.
   - Maintain live `btc-15m` `Up` token top-of-book (`poly_bid`, `poly_ask`, `poly_mid`, `end_ts_s`, `strike_price` = BTC Lighthouse price at market open or first observed tick of that slot).

#### What `probe-ws` Computes & Logs
1. **Per-Venue T2 One-Way Latency Stats (`recv_ts_us - exch_ts_us` in ms)**:
   - For every venue/channel with `exch_ts_us > 0` (`deribit_quote`, `deribit_trade`, `coinbase_ticker`, `binance_spot_trade`, `binance_fut_bbo`, `binance_fut_trade`, `poly_bba`, `poly_pc`, `poly_book`, `poly_trade`):
   - Count, msgs/sec, P10, P50, P90, P95, P99, Max, reconnect count, dropped channel count.
   - Note: print negative-latency count too (sanity check for NTP offset!).
2. **T4 Polymarket Multi-Market Throughput & Stability**:
   - Peak 1-second message rate across all subscribed Polymarket tokens, total messages received, max mpsc channel backlog, disconnect/reconnect count, rollover transitions observed.
3. **T3 Live S6 Multi-Venue Lead-Lag & Shadow V4.1 Engine (`shadow_v41.rs`)**:
   - Maintain live **S6 `L4` Lighthouse** BTC price:
     - `p_light = 0.80 * deribit_l1_mid + 0.20 * coinbase_l1_mid` (with seamless single-venue failover if one side is stale `> 1000ms` or not yet received, and Binance reference tracked in parallel!).
   - Track **Jump-Triggered Live Arrival Lead-Lag**:
     - Whenever `|delta_bps|` of `deribit_l1_mid` over a `250ms` window exceeds `4.0 bps` (debounce `2000ms`), record the jump timestamp `t0` and measure the exact millisecond delay until:
       - `coinbase_l1_mid` moves in the same direction by `>= 2.0 bps`
       - `binance_spot_bbo` moves in the same direction by `>= 2.0 bps`
       - `binance_fut_bbo` moves in the same direction by `>= 2.0 bps`
       - `btc-15m Up` Polymarket `mid` moves in the expected direction by `>= 0.01` (`1¢`)!
   - Run **Shadow V4.1 Signal & Virtual Markout Evaluator** on live `btc-15m`:
     - Maintain rolling 1-second sampled Lighthouse returns over the last 900s (15 min) to compute causal `realized_sigma_1s(t)` and `eff_sigma(t) = max(0.00028, 5.5 * realized_sigma_1s(t))`.
     - Compute live BSM digital option fair value `p_fair = Phi(ln(S / K) / (eff_sigma * sqrt(tau)))` (where `K` is the exact Lighthouse BTC price at slot start `slot15`, or captured on first tick if joined mid-slot; mark `joined_mid_slot` boolean explicitly so mid-slot markets are clearly separated from full-slot markets!).
     - Compute live V4.1 composite signal (`alpha_light_500 = 1.15`, `alpha_light_250 = 0.45`, `alpha_poly_500 = 0.65`, `sig = p_fair - poly_mid + ...`), detect virtual **Maker Entry signals** (`|sig| >= 0.0075`, cooldown `700ms`) and virtual **Taker Snipe signals** (`|sig| >= 0.0105` & `edge >= 0.0065`, cooldown `1200ms`, `tau > 75s`), and track their **real live Polymarket mid markout** at `+180ms`, `+500ms`, `+1000ms`, `+2000ms`, `+5000ms`!
     - Also log every virtual signal & its realized markouts to `shadow_signals.csv`.
4. **Compact Raw Tick Recording (`ticks.csv`)**:
   - Columns: `recv_ts_us,exch_ts_us,venue,symbol,bid,ask,last_px,qty,side`
   - Buffered writes, capped cleanly to the run duration (`--duration-sec`), plus periodic 60-second console summaries and a final comprehensive `summary.json` written to `--out-dir/summary.json`.

---

### 3.5 `auth-probe` (T5b & T6 Ready-to-Run Authenticated Execution Scaffold)
CLI flags:
- `--dry-run` (default `true` — signs order locally & validates L2 HMAC header construction without submitting!)
- `--submit-safe-cancel` (T5b: submits 1 real `0.01` BUY GTC `postOnly: true` limit order of size `5` shares on active `btc-15m` Up token, measures submit RTT, immediately cancels it, measures cancel RTT; repeats `--count` times, default `5`)
- `--ioc-5share` (T6: optional explicit opt-in flag to test 1 real 5-share FOK/FAK/IOC market/crossing order to measure real Taker Hold matching latency)
- `--count <usize>` (default `5`)

Behavior:
- Reads `POLY_PRIVATE_KEY`, `POLY_API_KEY`, `POLY_API_SECRET`, `POLY_API_PASSPHRASE`, optional `POLY_FUNDER`, optional `POLY_SIGNATURE_TYPE` (default `0` EOA; `1` PolyProxy; `2` GnosisSafe) from env vars.
- Implements exact Polymarket L2 HMAC-SHA256 header signing:
  - `message = format!("{timestamp}{method}{request_path}{body}")`
  - Decode `POLY_API_SECRET` from URL-safe base64 (handle both standard & URL-safe base64 with/without padding defensively!), compute HMAC-SHA256, encode result as URL-safe base64 (`URL_SAFE`).
  - Set headers: `POLY_ADDRESS`, `POLY_SIGNATURE`, `POLY_TIMESTAMP`, `POLY_API_KEY`, `POLY_PASSPHRASE`.
- Uses the exact EIP-712 signer from `sign_bench.rs` to sign the order struct for `POST /order` (`orderType: "GTC"`, `postOnly: true` for T5b) and `DELETE /order` for immediate cancel.
- Clearly prints HTTP status code & full error body if geo-blocked (`403`) vs accepted (`200`), so when the user wakes up and runs `auth-probe --dry-run=false --submit-safe-cancel`, they get an instant, definitive `IE` CLOB compliance + T5b RTT verdict!

---

## 4. Code Quality & Verification Requirements
- Clean modular structure under `src/`:
  - `main.rs`, `gamma.rs`, `stats.rs`, `rest_bench.rs`, `sign_bench.rs`, `ws_probe.rs`, `shadow_v41.rs`, `auth_probe.rs`.
- Include unit tests (`cargo test`) verifying:
  1. EIP-712 domain separator, struct hash, signing, and public-key recovery to the expected Ethereum address.
  2. L2 HMAC-SHA256 URL-safe base64 header computation against a known vector.
  3. Percentile calculation (`P10/P50/P90/P95/P99`) and Gamma JSON parsing (both stringified and native `clobTokenIds`).
  4. Shadow V4.1 `Phi(x)` normal CDF accuracy, causal adaptive `eff_sigma`, and `L4` Lighthouse failover logic.
- Must pass `cargo test` and `cargo build --release` with **0 compiler warnings** and **0 errors**.
