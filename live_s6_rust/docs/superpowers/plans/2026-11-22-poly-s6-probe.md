# poly_s6_probe implementation plan

**Goal:** Deliver the four Rust 2021 commands and the local Windows build from SPEC.md.
**Architecture:** Share HTTP transport, Gamma discovery and distributions. Run one reader per WebSocket connection, merge stamped events on a bounded queue, and keep the shadow engine deterministic over that event clock. Live auth shares the benchmark signing primitives without sending legacy orders.
**Tech stack:** Tokio, reqwest and tokio-tungstenite with rustls, serde, clap, k256, Keccak, HMAC-SHA256.
**Spec:** SPEC.md in this directory (standalone, no Git branch).

1. Add Cargo/CLI and common transport, stats and discovery. Verify percentile interpolation, outcome mapping and Unix slot identities.
2. Add the V1 order benchmark and V2 authenticated request construction with independent known vectors. Require explicit live execution modes, and confirm cancellation by ID before another submit.
3. Add direct per-connection readers and rollovers, then wire the causal lighthouse, volatility, signals, markouts and jump tracker to the recorder. Test parsing, clocks, stale inputs, expiry, rollovers and shutdown.
4. Run warning-denying test, debug build and release build in this directory. Smoke-test commands without authenticating or trading, and document observed coverage.
