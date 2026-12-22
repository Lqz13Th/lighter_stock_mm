# Lighter Stock MM

Training project for an event-driven Lighter stock-perpetual market maker built
on Extrema Infra 0.7.0 and perp_dex 0.2.2. Live submission remains disabled by
default, but the first three-layer quote controller is implemented behind the
existing safety flag.

## Current skeleton

- One StockMm event handler owns market books, pair/order/fill state, position
  reconciliation, and readiness.
- Engine::apply_market(MarketEvent) and Engine::apply(AccountEvent) are
  deterministic transitions shared by the live adapter and future replay.
  Pairs use decimal accounting, persistent bid/ask legs, order-attempt history,
  execution deduplication, completed-pair PnL, and unmatched exposure.
- An append-only JSONL account journal is synced before any event is committed
  into memory. A process lock prevents two writers to the same account journal.
- Startup validates market scales/metadata. Optional private streams and a
  scheduled REST reconciliation compare the journal with open orders, recent
  fills, and positions. Unknown orders or inventory differences fail closed.
- Lighter WebSocket keepalives are sent while events flow and from the health
  scheduler.
- The LighterExecution boundary rejects requests while live trading is off.
- When private streams are enabled, account limits must confirm zero maker and
  taker fee ticks before readiness is granted.
- With `live_order_submission = true`, the controller maintains one pair at
  each configured tick spread (2/6/10 ticks by default). A round starts again
  only after all three pairs complete. If any layer reaches the 15-minute
  timeout, all resting orders are canceled, unmatched exposure is closed with
  reduce-only market orders, and the controller waits one minute before
  starting the next round.

## Run

Copy strategy_config.toml.example to strategy_config.toml; configure a market
ID such as @110. Public metadata and WebSocket access are required. Private
account environment variables are required only when private_streams is enabled:

    $env:LIGHTER_ACCOUNT_INDEX = "..."
    $env:LIGHTER_API_KEY_INDEX = "..."
    $env:LIGHTER_API_PRIVATE_KEY = "..."
    cargo run

Credentials are environment variables and should never be placed in the
strategy config or journal. `live_order_submission` defaults to false; enable
it only after reviewing the timeout and close behavior.

## US100 Dynamic

Run `cargo run -- us100_dynamic_40.toml.example` to connect to the public
streams with the 40/min replay configuration. The separate journal keeps these
executors isolated from the fixed-spread controller's state. Copy the example
before enabling private streams or live submission. The mode expects zero
starting US100 inventory and a zero-fee Lighter Standard account.

The example uses $20 per entry with three levels per side at
0.1875, 0.375, and 0.75 times NATR. The refresh timer for unfilled entries is
40 seconds. A working entry already at the rounded
price takes priority over a new entry on the same side. The take-profit
target is two market ticks from entry VWAP, rounded outward to the market
tick. The strategy waits to post that exact limit when it would take
liquidity. The stop setting is 60 ticks and
the executor times out five minutes after creation.

Entry admission and resting-entry cancellation share a two-tick distance
buffer plus adverse Lighter BBO movement, measured over a 200 ms lookback
and projected over 330.332 ms.

Public trades form 3-minute candles. The first quote needs at least 50
completed bars. Existing positions can still be managed during warm-up.
The strategy keeps orders in the exposure calculation until private order
data confirms they are terminal.

One rolling allowance covers both creates and cancels at a maximum of 40
order requests per minute. Fresh entries and routine refreshes leave eight
requests available to risk cancels and exits. A terminal under-minimum
residual stops fresh quoting, cancels the strategy's outstanding orders,
then reduces the reconciled US100 net position with a reduce-only IOC. If
an order submission's outcome is unknown, new submissions wait for exchange
reconciliation.

## Important recovery limit

perp_dex::LighterCli::get_fills currently returns only the newest 100 fills.
The skeleton compares these with the journal and checks signed account
positions, but an offsetting pair of missed fills can leave the net position
unchanged. Complete cursor-based fill recovery is still required before
enabling live order submission.

Lighter execution records contain raw fee ticks. The skeleton preserves them
and marks a completed pair's net PnL unknown if fee ticks are nonzero, because
the fee currency conversion has not yet been verified.

The next phase will add a replay/backtest adapter that feeds recorded market
and simulated execution events into the same deterministic account engine.

## Controller design note

The planned two-pair campaign lifecycle, inventory limit, tau pause, EWMA
volatility buffer, inventory skew, and post-only validation rules are documented
in [`specs/live-skeleton/campaign-inventory-volatility-model.md`](specs/live-skeleton/campaign-inventory-volatility-model.md).
That document is a strategy design specification; it does not enable live
submission or change the current `core.rs` adapter boundary.

The [offline campaign backtest](backtest/README.md) documents the 1,000q US100 baseline and how to reproduce the A/B replay and charts.
