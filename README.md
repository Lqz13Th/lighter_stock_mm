# Lighter Stock MM

Training project for an event-driven Lighter stock-perpetual market maker built
on Extrema Infra 0.7.0 and perp_dex 0.2.2. It is a live runtime skeleton only;
there is no quoting policy and order submission is disabled by default.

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

## Run

Copy strategy_config.toml.example to strategy_config.toml; configure a market
ID such as @110. Public metadata and WebSocket access are required. Private
account environment variables are required only when private_streams is enabled:

    $env:LIGHTER_ACCOUNT_INDEX = "..."
    $env:LIGHTER_API_KEY_INDEX = "..."
    $env:LIGHTER_API_PRIVATE_KEY = "..."
    cargo run

Credentials are environment variables and should never be placed in the
strategy config or journal. live_order_submission defaults to false.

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
