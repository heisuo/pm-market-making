Implemented `live-trade` and CLOB V2 `POLY_1271` signing. Paper mode remains the default; real orders require `--paper=false`. Existing subcommands remain available, and `auth-probe` now supports signature types `0..=3` and `--skip-website-geoblock`.

Both 636-character signing vectors matched byte-for-byte. With `RUSTFLAGS="-D warnings"`, **all 46 tests passed** and `cargo build --release --locked` completed with **zero warnings**. The runtime dependency graph contains rustls and no OpenSSL or `native-tls`.

The release binary’s paper smoke test warmed both token books from REST, processed 48 Deribit quotes and 4,200 Polymarket book updates, and flushed all three telemetry files on duration expiry. [Smoke summary](target/live-release-paper-1795343926173/live_summary.json)

No authenticated exchange writes or real-money fills were tested. Before enabling live trading, run the one-order authenticated submit/cancel probe from the deployment host with a dedicated account. The [README](README.md#live-v41) covers the account-wide cancel behavior and recovery procedure.