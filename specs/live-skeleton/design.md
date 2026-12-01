# Technical Design

## Runtime layout

    Lighter LOB / trades ------> StockMm event loop
    Private orders / positions -> StockMm event loop
    Health / REST timers ------> StockMm event loop
                                   |        |
                                   v        v
                           JSONL journal  LighterExecution
                                           (disabled)

One StockMm handler owns mutable maps and normalizes Lighter callbacks into
MarketEvent and AccountEvent values. Engine::apply_market and
Engine::apply(AccountEvent) are deterministic transitions; live callbacks and
future recorded-data replay use these same functions. The engine does not share
mutable strategy state through locks. The journal uses an OS advisory file lock
to prevent two processes writing the same account ledger.

## Pair lifecycle

Every logical pair has one stable PairId. Each side tracks fill quantity,
notional, fee, and all order attempt IDs. Replacements attach to the existing
leg. Exchange execution IDs deduplicate fills. Fills arriving before order
identity recovery stay pending until order reconciliation links them.

Realized pair PnL is zero until both legs reach target quantity. Unmatched
inventory is tracked independently. Raw fee ticks are retained. A completed
pair's net PnL is reported unknown if any fee is nonzero until a validated
fee-tick to quote-currency conversion is added.

Private readiness also requires accountLimits to report zero maker and taker
fee ticks. This is a risk guard, not a fee conversion.

## Recovery

Startup loads and replays the journal, validates Lighter market metadata, and,
when private streams are enabled, reads open orders, recent fills, and
positions. The first observed position is journaled as the account baseline.
Subsequent expected position is baseline plus net pair exposure. Any mismatch
or unknown open order keeps readiness false. A scheduled REST reconciliation
repeats these checks.

Lighter's get_fills wrapper returns at most the latest 100 records. Position
cross-checking catches missed fills that change net exposure, but offsetting
missed executions can evade a net position check. Production recovery therefore
needs complete cursor-based fill bootstrap through LighterCli or verified
history coverage before live order submission is enabled.

## Live and replay boundary

The deterministic Engine::apply(AccountEvent) transition is independent of
wall time and network I/O. LighterExecution and the EnvBuilder handler are live
adapters. A future backtest adapter can feed recorded normalized events and
simulated execution events into the same engine. No quoting policy is included.
