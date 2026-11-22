Implemented all five V4.1 fixes: Market WebSocket heartbeat, immediate evaluation on feed events and REST replies, non-blocking R6 reconciliation with settlement safeguards, separate HTTP read/write clients, and strategy parity with take-profit repricing controls.

- `cargo test --locked`: **82 passed**
- `cargo build --release --locked`: **passed**
- Both ran offline with `RUSTFLAGS="-D warnings"` and zero compiler warnings.

Documented `--tp-reprice-ms` in the README and recorded the results in [the verification report](codex_latency_parity_report.md). `Cargo.toml` and `Cargo.lock` are unchanged. No live requests, trades, or deployment were performed.