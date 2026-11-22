# poly_s6_probe

A Rust CLI for Polymarket Phase-0 measurements and a read-only live S6 V4.1 shadow run. HTTP uses a persistent rustls client with HTTP/2 negotiation. Public WebSockets use rustls, one Tokio task per connection, and TCP_NODELAY. OpenSSL is not required.

## Build and run

```sh
cargo test --locked
cargo build --release --locked

./target/release/poly_s6_probe bench-sign --iterations 10000 --out sign.json
./target/release/poly_s6_probe bench-rest --requests 200 --interval-ms 150 --out rest.json
./target/release/poly_s6_probe probe-ws --duration-sec 1800 --out-dir probe-dublin
./target/release/poly_s6_probe auth-probe
```

On Windows, use `.\target\release\poly_s6_probe.exe`. Use a fresh output directory for each WS run; the probe replaces files it writes. Use `--record-ticks=false` to omit raw recording, or `--stress-markets=false` to subscribe to only BTC 15m. The signing benchmark uses the legacy V1 CTF Exchange as specified; `--neg-risk` switches to its legacy Neg Risk domain.

## Read the probe outputs

- **`summary.json`**: timestamp coverage, one-way latency, transport errors, missing feeds, queue drops, token throughput and market rollovers. Check host time synchronization before interpreting one-way latency. Binance Spot bookTicker has no exchange time; other Binance event and transaction clocks are summarized separately.
- **`ticks.csv`**: parsed public messages. Polymarket symbols use `<market-slug>:Up` or `<market-slug>:Down`.
- **`shadow_signals.csv`**: virtual entries and direction-signed midpoint changes at 180/500/1000/2000/5000 ms. A blank is a missing or censored mark; an unchanged valid midpoint is zero. Signals and the summary keep mid-slot strikes separate from observed opens.
- **`lead_lag.csv`**: same-direction responses to Deribit jumps against the last available quote at trigger time. The response window is five seconds. A blank lag means no qualifying observation by expiry or shutdown; the baseline columns distinguish unavailable inputs.

The engine uses the two-source Lighthouse until a leg is older than 1000 ms; then it uses the other leg. Each one-second sample uses quotes available at the sample boundary. The volatility estimate is the RMS of valid consecutive log returns, with no return across a missing sample. At a BTC 15m boundary it fixes the as-of Lighthouse as the shadow strike, or uses the first available quote and marks it as mid-slot. Fair momentum uses the current digital log-price sensitivity times the 250/500 ms Lighthouse return, clipped to +/-0.025 per term. Markouts are virtual midpoint moves, before fees, and stop using an expired or disconnected book.

Both duration expiry and Ctrl+C drain the queue through the stop time and flush the files. Tick overflow and late events are counted; late events remain in the raw data and are excluded from causal calculations. On Binance USD-M futures the [current WebSocket routing](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/Important-WebSocket-Change-Notice) requires separate `/public` book and `/market` trade connections.

## Authenticated readiness

Set `POLY_PRIVATE_KEY`, `POLY_API_KEY`, `POLY_API_SECRET` and `POLY_API_PASSPHRASE` in the process environment. `POLY_SIGNATURE_TYPE` defaults to `0` (EOA); types `1` (PolyProxy) and `2` (GnosisSafe) also require `POLY_FUNDER`. Dry run is the default and signs locally after public market discovery.

```sh
poly_s6_probe auth-probe --dry-run=false --submit-safe-cancel --count 1
poly_s6_probe auth-probe --dry-run=false --ioc-5share
```

These are real orders. The first mode places a post-only 0.01 GTC BUY for five shares, cancels by order ID, and checks the matched size before proceeding. A resting order can fill before cancellation. The second sends one five-share FOK BUY with the observed best ask as its limit and polls the order to confirm matched quantity. Its timing is time to first match evidence including network RTT, not an exchange-internal match timestamp. Both modes require a successful geographic-access preflight. Neither retries an ambiguous write; reconcile the reported order ID before submitting again.

Production auth uses [Polymarket CLOB V2 signing](https://docs.polymarket.com/v2-migration) with the same local hashing, secp256k1 and L2 HMAC primitives as the tests. CLOB V1-signed orders are no longer accepted in production.
