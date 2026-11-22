# poly_s6_probe

A Rust CLI for Polymarket Phase-0 measurements, S6 V4.1 shadowing, and BTC 15-minute paper or live trading. HTTP uses a persistent rustls client with HTTP/2 negotiation. WebSockets use rustls, one Tokio task per connection, and TCP_NODELAY. OpenSSL is not required.

## Build and run

```sh
cargo test --locked
cargo build --release --locked

./target/release/poly_s6_probe bench-sign --iterations 10000 --out sign.json
./target/release/poly_s6_probe bench-rest --requests 200 --interval-ms 150 --out rest.json
./target/release/poly_s6_probe probe-ws --duration-sec 1800 --out-dir probe-dublin
./target/release/poly_s6_probe auth-probe
./target/release/poly_s6_probe live-trade --duration-sec 900 --out-dir paper-dublin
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

Set `POLY_PRIVATE_KEY`, `POLY_API_KEY`, `POLY_API_SECRET` and `POLY_API_PASSPHRASE` in the process environment. `POLY_SIGNATURE_TYPE` defaults to `0` (EOA); types `1` (PolyProxy), `2` (GnosisSafe), and `3` (POLY_1271 deposit wallet) also require `POLY_FUNDER`. Type 3 uses the funder for both order addresses and the signing EOA for L2 authentication. Dry run is the default and signs locally after public market discovery.

```sh
poly_s6_probe auth-probe --dry-run=false --submit-safe-cancel --count 1
poly_s6_probe auth-probe --dry-run=false --ioc-5share
```

These are real orders. The first mode places a post-only 0.01 GTC BUY for five shares, cancels by order ID, and checks the matched size before proceeding. A resting order can fill before cancellation. The second sends one five-share FOK BUY with the observed best ask as its limit and checks matched quantity. Its timing is time to first match evidence including network RTT. Both modes check CLOB closed-only status. Where the [frontend policy differs from the API policy](https://docs.polymarket.com/api-reference/geoblock), add `--skip-website-geoblock` to use the CLOB checks directly. Neither mode retries an ambiguous write; reconcile the reported order ID before submitting again.

Production auth uses [Polymarket CLOB V2 signing](https://docs.polymarket.com/v2-migration) with the same local hashing, secp256k1 and L2 HMAC primitives as the tests. CLOB V1-signed orders are no longer accepted in production.

## Live V4.1

`live-trade` defaults to paper, without credentials. Paper uses the same Deribit and two-token Polymarket books and strategy as live. It applies a 180 ms hold to FAK orders and simulates maker fills only when the opposite L1 crosses the resting limit; it does not model queue position.

Start live only after verifying the wallet's collateral and approvals and running a one-order authenticated probe from the deployment host. Use a dedicated account: the engine cancels **all account orders** at startup, on applicable risk events, and on exit. Keep one live process per account and reuse its live output directory to carry the UTC-day risk and rolling regime state forward.

```sh
poly_s6_probe live-trade --paper=false --duration-sec 900 --out-dir micro-live
```

`--tp-reprice-ms` sets the minimum order age before a one-cent take-profit reprice (default 250 ms, range 0–5000; 0 disables). Larger moves and safety cancels are immediate.

- `live_orders.csv` records order actions, match evidence, RTT, signal, exact L1 prices and quantities, and inventory. `live_markets.csv` records activity and realized trading P&L, including a partial market row when the process stops mid-slot.
- `live_summary.json` records the stop reason, cancel-all outcome, and last inventory. A cancel acknowledgement does not settle matched trades. P&L uses estimated strategy fees and conservatively values unpriced executions at their limits. The daily risk limit counts remaining inventory cost at risk; it does not credit unverified settlement or redemption.
- A remaining `.session.lock` means the process did not certify clean shutdown. Before removing it, confirm the process is stopped, reconcile reported IDs and account balances, cancel any outstanding orders, and check the saved daily risk state. Use a service supervisor, synchronized clock, and separate operator access to cancel orders if the host is unavailable.

### PushPlus App alerts

Set `PUSHPLUS_TOKEN` in the process environment and run `poly_s6_probe notify-test`. Confirm receipt in the App; the CLI confirmation means PushPlus accepted the request. `PUSHPLUS_CHANNEL` defaults to `app`. Without a token, `live-trade` does not contact PushPlus.

`live-trade` sends Chinese Markdown startup, risk, and shutdown notices plus hourly digests. Use `--notify-interval-sec 0` to turn off digests only. The digest's order and volume totals cover this session, including the current market; today's P&L follows the engine's UTC risk day.

For a systemd crash alert, point the trading unit's `OnFailure=` at a separate oneshot service. Give that service the token through a protected `EnvironmentFile=` and set `ExecStart=` to the installed binary followed by `notify-test --title "🚨【V4.1进程异常退出】" --message "请检查服务日志、live_summary.json 和 .session.lock，并人工核对账户。"`. The helper does not need trading credentials.
