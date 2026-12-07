# Campaign, inventory, and volatility model

This document defines the next quote-controller model for the Lighter stock
perpetual market maker. It is a design contract for the strategy layer; it does
not change the current runtime or add a quote policy to `core.rs`.

## State owned by the event loop

The `StockMm` event handler remains the only owner of mutable strategy state.
It keeps:

- the current BBO and the latest volatility estimate;
- the current signed unmatched inventory `U` (positive means long);
- the active campaign and its two logical pairs;
- each pair's bid and ask order attempts, fills, and exchange execution IDs;
- the last accepted fill IDs, so a replayed private event cannot create a
  second campaign;
- the last campaign start time and the next time at which inventory permits a
  new campaign.

Adapters only normalize public and private callbacks into events. They do not
mutate campaign state or create orders directly.

## Campaign lifecycle

1. When the controller is flat and ready, it starts one campaign containing two
   pairs. The default layer offsets are `[0, 2]` ticks.
2. Each pair owns one bid and one ask leg. A one-sided fill leaves the original
   pair and its sibling order alive; the controller does not recreate every
   configured layer and does not cancel the opposite leg merely because one
   leg filled.
3. A fill updates `U`, the pair leg, and the deduplication set in one event-loop
   transition. An execution ID already in that set is ignored.
4. After two same-direction fills in the current campaign, the controller may
   schedule exactly one new two-pair campaign. The same rule applies to two ask
   fills. The new campaign is subject to tau, inventory, BBO, volatility, and
   exchange readiness checks.
5. Existing resting orders are left at their submitted prices while they are
   valid. Repricing is reserved for a new campaign so that a controller update
   does not silently give up queue priority.
6. A campaign completes when both legs of its pairs reach their target
   quantities. A completed pair contributes realized PnL only after both legs
   are complete; a one-sided leg remains unmatched inventory.
7. Cancellation, timeout, restart recovery, or a fail-closed readiness result
   must reconcile open orders, fills, and signed position before another
   campaign is allowed.

This is Option B from the design discussion: two same-direction fills trigger
one replacement campaign. A single fill never causes exponential pair growth.

## Inventory limits

Let:

```text
U = signed unmatched inventory
B = quantity of pending bid orders
A = quantity of pending ask orders
Qmax = configured absolute inventory limit
q = quantity of one logical pair
```

The worst-case exposure if every pending order on one side fills is:

```text
worst_long  = U + B
worst_short = U - A
```

For a two-pair campaign, the number of additional campaigns permitted by
inventory is:

```text
n_long  = floor((Qmax - U - B) / (2 * q))
n_short = floor((Qmax + U - A) / (2 * q))
n_new   = max(0, min(n_long, n_short))
```

The controller must evaluate the numerator before converting to an unsigned
quantity. A negative result means that no new campaign is allowed. This check
is independent of any exchange open-order or rate limit; an exchange limit is a
separate adapter constraint.

For example, with `Qmax = 100q`, two initial bids filled, and no asks filled,
`U = 2q`. The inventory limit alone permits 49 more two-pair campaigns, but
tau, order availability, and exchange limits will normally reduce that number.

## Inventory pause (tau)

Tau delays a new campaign after inventory accumulates. It does not cancel or
reprice existing valid orders.

```text
tau(U) = tau_max * min(abs(U) / Qsoft, 1)^p
```

Initial parameters for a `Qmax = 100q` account are:

```text
Qsoft   = 100q
tau_max = 300 seconds
p       = 1
```

This gives `0s` at `0q`, `75s` at `25q`, `150s` at `50q`, `225s` at `75q`, and
`300s` at `100q`. If the inventory limit or pending-order worst case is already
violated, the controller remains paused regardless of tau.

## Volatility and inventory-adjusted quotes

The volatility buffer is computed from an EWMA of mid-price returns and
converted to integer ticks. It is applied only when creating a new campaign:

```text
vol_buffer_ticks = ceil(EWMA_volatility / tick_size)
inventory_skew_ticks = max_skew_ticks * U / Qmax

bid = best_bid - layer_offset - vol_buffer_ticks - inventory_skew_ticks
ask = best_ask + layer_offset + vol_buffer_ticks - inventory_skew_ticks
```

Positive `U` shifts both quotes down: bids become less aggressive and asks
become easier to sell. Negative `U` shifts both quotes up. The skew is signed;
the controller must not apply `abs(U)` when calculating quote prices.

The first campaign can use `vol_buffer_ticks = 0` when the EWMA is not warmed
up. A volatility spike widens only future quotes. Existing orders retain their
queue position until a normal lifecycle action cancels them.

## Worked quote table

The following table is an integer-tick example for review, not a production
parameter recommendation:

```text
tick size          = 0.01
best bid / ask     = 100.00 / 100.05
layer offsets      = 0 and 2 ticks (0.00 and 0.02)
volatility buffer  = 0 ticks
Qmax               = 100q
max_skew_ticks     = 2 ticks at |U| = Qmax
inventory skew     = 2 * U / 100 ticks
```

Prices below show the raw decimal result before exchange tick snapping. The
controller then rounds each price toward a safe post-only price and validates
the result.

| `U` | skew (ticks) | layer | bid | ask |
|---:|---:|---:|---:|---:|
| 0q | 0.00 | 0 | 100.000 | 100.050 |
| 0q | 0.00 | 2 | 99.980 | 100.070 |
| 5q | 0.10 | 0 | 99.999 | 100.049 |
| 5q | 0.10 | 2 | 99.979 | 100.069 |
| 10q | 0.20 | 0 | 99.998 | 100.048 |
| 10q | 0.20 | 2 | 99.978 | 100.068 |
| 20q | 0.40 | 0 | 99.996 | 100.046 |
| 20q | 0.40 | 2 | 99.976 | 100.066 |
| 50q | 1.00 | 0 | 99.990 | 100.040 |
| 50q | 1.00 | 2 | 99.970 | 100.060 |
| 100q | 2.00 | 0 | 99.980 | 100.030 |
| 100q | 2.00 | 2 | 99.960 | 100.050 |

At positive inventory the ask moves toward the bid and the bid moves away from
the market. The opposite sign of `U` mirrors the table around the BBO. With a
one-tick BBO spread or a larger skew, the inner quote can become invalid; that
quote must be skipped or clamped rather than submitted through post-only.

## Tick snapping and post-only validity

All arithmetic is performed in integer ticks where possible. After applying the
volatility and inventory terms, each candidate is snapped to the instrument's
tick size and checked against the current BBO:

```text
bid < best_ask
ask > best_bid
bid < ask
```

The controller also rejects duplicate prices on the same side, duplicate order
intent IDs, non-positive sizes, and prices outside the instrument metadata
range. A bid that would cross the ask is moved down by at least one tick; an
ask that would cross the bid is moved up by at least one tick. If the required
clamp would collide with an existing same-side layer, that layer is omitted and
the omission is journaled.

The controller must not silently turn an invalid post-only quote into a taker
order. If no valid quote remains, it waits for a fresh BBO or a new campaign
decision.

## Validation before implementation

The implementation should add deterministic unit tests for:

1. inventory limits at `U = 0, 2, 50, 100q` and both signs;
2. tau at the five points in the table above;
3. symmetric quotes for `U` and `-U`;
4. volatility widening without modifying existing order attempts;
5. crossed, duplicate, and tick-snapped prices;
6. duplicate execution events and the two-same-direction-fill campaign rule;
7. fail-closed behavior when reconciliation reports an unknown order or
   position mismatch.

The quote controller belongs in the strategy/base layer. `core.rs` remains the
Extrema Infra trait and adapter boundary only.
