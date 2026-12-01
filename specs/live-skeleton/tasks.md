# Implementation Plan

- [x] 1. Scaffold Lighter runtime with public and optional private streams.
- [x] 2. Add deterministic pair, order-attempt, and fill accounting state.
- [x] 3. Add durable JSONL journal, restart replay, and process ownership guard.
- [x] 4. Add startup and scheduled REST reconciliation with fail-closed readiness.
- [x] 5. Keep live order execution explicitly disabled by default.
- [ ] 6. Add complete cursor-based fill-history reconciliation before live trading.
- [ ] 7. Add replay/backtest adapter using the same account event engine.
