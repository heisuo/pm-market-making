# CLOB V2 Live Trade Implementation Plan

> **For agentic workers:** Implement this plan task-by-task using the project's normal workflow. Steps use checkboxes.

**Goal:** Run the frozen BTC 15m V4.1 strategy in paper or explicitly enabled live mode with V2 wallet signing.
**Architecture:** One deterministic strategy, one order and inventory owner, and dedicated feed and REST tasks. Serialize writes; use order IDs and cumulative evidence to reconcile ambiguous execution, not write retries.
**Tech Stack:** Rust 2021, Tokio, reqwest with rustls, k256, serde.
**Spec:** `LIVE_SPEC.md`. Target: `main`, `live_s6_rust`.

## Global Constraints
- Keep paper the default, preserve existing CLI entry points, and do not send real-money orders as part of local verification.
- Use integer V2 amounts and path-only HMAC; no secret-bearing diagnostics.
- Treat matches, balance observations and settlement as distinct evidence.

## Work and acceptance
- [x] Add ERC-7739 fixture tests for both domains; share auth and V2 wire encoding with the probe. Verify independent fixture constants and exact envelopes.
- [x] Implement fail-closed REST parsing and order ownership. Exercise decimal fills, pagination, unknown outcomes, and no-retry restriction behavior against local fixtures.
- [x] Implement strategy and fill ledger. Test volatility, signal/size gates, unwind, kill switches and duplicate/delayed fill evidence.
- [x] Wire both live books, User WS, paper fills, R6, and graceful shutdown. Smoke-test the default CLI without sending writes and verify telemetry.
- [x] Verify both required locked Cargo invocations with warnings denied and inspect the dependency features for TLS.

