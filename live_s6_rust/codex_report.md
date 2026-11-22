Implemented `poly_s6_probe` entirely inside `live_s6_rust`. All four subcommands are available. The WebSocket probe records live ticks, evaluates V4.1 shadow signals and cross-venue lead-lag, and flushes its reports on duration expiry or Ctrl+C.

**Verified:** 20 tests passed on both Windows MSVC and Ubuntu x86_64. The Windows debug build and both release builds completed with **0 compiler warnings and 0 errors**. Both targets use rustls without OpenSSL.

The 25-second live smoke run recorded **17,202 ticks with zero queue drops**. Polymarket REST and WebSocket returned HTTP 451 from this host, so successful CLOB latency, live rollover, and live Polymarket markouts still need verification from Dublin. The auth dry run passed; no real orders were submitted or canceled.

`bench-sign` preserves the specified V1 signing benchmark. Live `auth-probe` uses [CLOB V2 signing](https://docs.polymarket.com/v2-migration), which production requires. See [README.md](README.md) for commands and [codex_report.md](codex_report.md) for verification evidence.