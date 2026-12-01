# Requirements

## Introduction

Create an event-driven live architecture skeleton for a Lighter stock perpetual
market maker. This is the training project for a later shared live and backtest
strategy engine. It does not implement a quote policy.

## Requirements

### Requirement 1 — Event-owned market and account state

**User Story:** As a strategy author, I need one event loop to own all book,
order, pair, fill, position, and readiness state.

#### Acceptance Criteria

1. When Lighter book events arrive, the strategy shall update per-instrument
   state and mark sequence gaps stale.
2. When private order, position, or fill events arrive, the strategy shall
   reconcile those events through the same state owner.
3. The strategy shall not use Mutex or RwLock for mutable strategy state.

### Requirement 2 — Explicit pair accounting

**User Story:** As an operator, I need performance reported for completed
bid/ask pairs.

#### Acceptance Criteria

1. When a pair is created, the engine shall persist a stable pair ID, instrument,
   target quantity, and independent bid and ask legs.
2. When an order is replaced, the new order attempt shall remain attached to
   the same pair leg and preserve prior partial fills.
3. When a deduplicated execution arrives, the engine shall update the matching
   pair leg and compute realized pair PnL only after both legs complete.
4. When only one leg fills, the pair shall report zero realized pair PnL and
   report unmatched exposure separately.

### Requirement 3 — Durable journal and restart recovery

**User Story:** As an operator, I need restart recovery to identify unresolved
orders and exposure before strategy decisions resume.

#### Acceptance Criteria

1. Before an order intent is sent, the strategy shall append and sync the
   planned order to a durable account journal.
2. At startup and on scheduled reconciliation, the strategy shall compare
   journaled orders and fills with Lighter REST orders, fills, and positions.
3. When reconciliation detects unknown orders, missing fills, or position
   differences, the strategy shall remain fail-closed.
4. The journal shall enforce one process owner per account file.
5. When private mode is enabled, the strategy shall require zero maker and
   taker fee ticks before reporting itself ready.

### Requirement 4 — Live execution boundary

**User Story:** As a developer, I need to test subscriptions and recovery
without accidentally trading.

#### Acceptance Criteria

1. The runtime shall connect to public market streams and optionally private
   order, position, and fill streams.
2. The execution boundary shall reject live placement and cancellation while
   live submission is disabled.
3. No quote generation or market-making rule shall be included in this
   skeleton.

### Requirement 5 — Future backtest reuse

**User Story:** As a researcher, I need pair accounting and event transitions
to be reusable by a replay engine.

#### Acceptance Criteria

1. When an account event is applied, the engine shall use a deterministic,
   serializable state transition independent of wall-clock or network access.
2. Pair accounting shall use decimal quantities and prices.
3. Live adapters and future replay adapters shall feed the same normalized
   state transition interface.
