Implemented all four fixes. **All 64 tests passed**—the original 57 plus 7 new regression tests—and the locked release build succeeded with `RUSTFLAGS="-D warnings"`. Both commands finished with zero compiler warnings.

- **Strategy:** Each danger signal now sets its 700 ms shield before checking resting orders. `live-trade --tp-base` defaults to `0.018` and accepts `0.001` through `0.10`, inclusive.
- **Cancels:** A confirmed cancel with no observed fills and User WS online for the active market no longer forces reconciliation. All other cancels keep the conservative path. The regular R6 schedule and late-fill accounting remain intact.
- **Balance rejects:** `insufficient_balance` pauses new submissions for exactly 300 ms without blocking cancels.
- **Market feed:** An unready book triggers a reconnect after 600 ms, even without another delta. A planned resync no longer clears the last good quote; the 2-second R4 stale guard still applies if no fresh book arrives.

PushPlus code was unchanged and its tests passed, including the fixture that intentionally logs a shutdown timeout. The local binary is `target\release\poly_s6_probe.exe`. Nothing was deployed, and live latency was not measured.