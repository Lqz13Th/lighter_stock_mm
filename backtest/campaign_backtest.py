"""Small event-driven backtest for the two-pair campaign model.

The simulator deliberately keeps the first version small:

* every campaign starts with two pairs at the configured layer offsets;
* a one-sided fill leaves its sibling order resting;
* two filled legs on the same side schedule one new campaign after tau;
* a completed pair is replaced at the same layer;
* inventory only moves the quote that would increase risk farther away;
* volatility widens both sides of new quotes;
* existing orders are never repriced.

This is a research simulator. It is not an exchange matching-engine model.
"""
from __future__ import annotations

import argparse
import json
import math
from bisect import bisect_left, bisect_right, insort
from collections import deque
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal

import pandas as pd

from event_backtest import Event, InstrumentConfig, load_events

SizeMode = Literal["flat", "down", "up", "skew"]


@dataclass(frozen=True)
class AvellanedaStoikovConfig:
    gamma: float = 0.0005
    kappa: float = 1.5
    horizon_seconds: float = 10.0
    variance_ewma_alpha: float = 0.05


@dataclass
class CampaignConfig:
    tick_size: float = 1.0
    order_size: float = 1.0
    layer_offsets_ticks: tuple[int, ...] = (0, 2)
    max_inventory: float = 10.0
    inventory_skew_scale: float = 5.0
    inventory_skew_max_ticks: int = 2
    tau_soft_inventory: float = 5.0
    tau_max_sec: float = 300.0
    tau_power: float = 1.0
    volatility_enabled: bool = True
    volatility_ewma_alpha: float = 0.2
    volatility_multiplier: float = 2.0
    volatility_max_buffer_ticks: int = 10
    maker_fee_bps: float = 0.0
    max_live_orders: int | None = None
    inventory_skew_at_cap_ticks: int | None = None
    avellaneda_stoikov: AvellanedaStoikovConfig | None = None
    ascending_layer_sizes: bool = False
    inventory_size_multiplier: float | None = None
    size_mode: SizeMode | None = None
    minimum_base_spread_ticks: int = 0


@dataclass
class SimOrder:
    order_id: int
    campaign_id: int
    pair_id: int
    side: str
    price: float
    remaining: float
    created_ns: int
    queue_ahead: float = 0.0


@dataclass
class Fill:
    ts_ns: int
    order_id: int
    campaign_id: int
    pair_id: int
    side: str
    price: float
    qty: float
    fee: float


@dataclass
class PairState:
    campaign_id: int
    pair_id: int
    offset_ticks: int
    bid_id: int
    ask_id: int
    bid_quantity: float
    ask_quantity: float
    bid_filled: float = 0.0
    ask_filled: float = 0.0
    replacement_scheduled: bool = False

    def complete(self) -> bool:
        return (self.bid_filled + 1e-12 >= self.bid_quantity
                and self.ask_filled + 1e-12 >= self.ask_quantity)


@dataclass
class CampaignState:
    campaign_id: int
    pair_ids: list[int]
    successor_scheduled: bool = False


class CampaignBacktester:
    def __init__(self, cfg: CampaignConfig):
        if cfg.tick_size <= 0 or cfg.order_size <= 0:
            raise ValueError("tick_size and order_size must be positive")
        if cfg.max_inventory < cfg.order_size:
            raise ValueError("max_inventory must be at least one order_size")
        if not cfg.layer_offsets_ticks:
            raise ValueError("at least one layer is required")
        if cfg.minimum_base_spread_ticks < 0:
            raise ValueError("minimum base spread must be nonnegative")
        if cfg.size_mode and (cfg.ascending_layer_sizes or cfg.inventory_size_multiplier is not None):
            raise ValueError("size_mode requires a fixed base size on all layers")
        self.cfg = cfg
        layer_count = len(cfg.layer_offsets_ticks)
        self.layer_sizes = tuple(
            cfg.order_size * (i + 1 if cfg.ascending_layer_sizes else 1)
            for i in range(layer_count)
        )
        self.base_size_by_offset = dict(zip(cfg.layer_offsets_ticks, self.layer_sizes, strict=True))
        total_q = layer_count * (layer_count + 1) // 2 if cfg.ascending_layer_sizes else layer_count
        self.campaign_quantity = total_q * cfg.order_size
        self.orders: dict[int, SimOrder] = {}
        self.live_orders: dict[int, SimOrder] = {}
        self.live_prices: dict[str, list[tuple[float, int]]] = {"bid": [], "ask": []}
        self.live_quantity = {"bid": 0.0, "ask": 0.0}
        self.pairs: dict[int, PairState] = {}
        self.campaigns: dict[int, CampaignState] = {}
        self.pending: list[tuple[int, str, int | None]] = []
        self.next_pending_check_ns: int | None = None
        self.filled_pair_ids: set[int] = set()
        self.fills: list[Fill] = []
        self.equity: list[dict] = []
        self.inventory = 0.0
        self.cash = 0.0
        self.next_order_id = 1
        self.next_pair_id = 1
        self.next_campaign_id = 1
        self.last_mid: float | None = None
        self.vol_var = 0.0
        self.mid_history: deque[tuple[int, float]] = deque(maxlen=2048)
        self.as_variance_sample: tuple[int, float] | None = None
        self.as_variance_per_second = 0.0
        self.campaign_triggers = 0
        self.campaigns_created = 0
        self.quotes_created = 0
        self.rejected_campaigns = 0
        self.rejected_pairs = 0
        self.risk_cancels = 0

    def _round_down(self, price: float) -> float:
        return math.floor(price / self.cfg.tick_size + 1e-9) * self.cfg.tick_size

    def _round_up(self, price: float) -> float:
        return math.ceil(price / self.cfg.tick_size - 1e-9) * self.cfg.tick_size

    def _update_volatility(self, ts_ns: int, mid: float) -> None:
        if self.last_mid and mid > 0 and self.last_mid > 0:
            ret = math.log(mid / self.last_mid)
            alpha = self.cfg.volatility_ewma_alpha
            self.vol_var = alpha * ret * ret + (1.0 - alpha) * self.vol_var
        self.last_mid = mid
        self.mid_history.append((ts_ns, mid))
        if self.cfg.avellaneda_stoikov is not None:
            self._update_as_variance(ts_ns, mid)

    def _update_as_variance(self, ts_ns: int, mid: float) -> None:
        if self.as_variance_sample is not None:
            last_ns, last_mid = self.as_variance_sample
            seconds = (ts_ns - last_ns) / 1e9
            if seconds < 1:
                return
            movement = (mid - last_mid) / self.cfg.tick_size
            alpha = self.cfg.avellaneda_stoikov.variance_ewma_alpha
            self.as_variance_per_second = (
                alpha * movement ** 2 / seconds + (1.0 - alpha) * self.as_variance_per_second
            )
        self.as_variance_sample = ts_ns, mid

    def _vol_buffer_ticks(self, mid: float) -> int:
        if not self.cfg.volatility_enabled or mid <= 0:
            return 0
        sigma_price = mid * math.sqrt(max(self.vol_var, 0.0))
        raw = self.cfg.volatility_multiplier * sigma_price / self.cfg.tick_size
        return min(self.cfg.volatility_max_buffer_ticks, max(0, math.ceil(raw)))

    def _inventory_skew_ticks(self) -> int:
        inventory = abs(self.inventory)
        scale = max(self.cfg.inventory_skew_scale, self.cfg.order_size)
        base_skew = self.cfg.inventory_skew_max_ticks
        cap = self.cfg.max_inventory
        skew_at_cap = self.cfg.inventory_skew_at_cap_ticks
        if skew_at_cap is None or inventory <= scale or cap <= scale:
            return round(base_skew * min(inventory / scale, 1.0))

        progress = min((inventory - scale) / (cap - scale), 1.0)
        return round(base_skew + (skew_at_cap - base_skew) * progress)

    def _tau_ns(self) -> int:
        soft = max(self.cfg.tau_soft_inventory, self.cfg.order_size)
        ratio = min(abs(self.inventory) / soft, 1.0)
        return int(self.cfg.tau_max_sec * (ratio ** self.cfg.tau_power) * 1e9)

    def _active_orders(self) -> list[SimOrder]:
        return list(self.live_orders.values())

    def _price_key(self, order: SimOrder) -> tuple[float, int]:
        return (-order.price if order.side == "bid" else order.price, order.order_id)

    def _reduce_live_order(self, order: SimOrder, quantity: float) -> None:
        order.remaining -= quantity
        self.live_quantity[order.side] -= quantity
        if order.remaining <= 1e-12:
            self.live_orders.pop(order.order_id)
            prices = self.live_prices[order.side]
            prices.pop(bisect_left(prices, self._price_key(order)))
            self.live_quantity[order.side] -= order.remaining
            if not prices:
                self.live_quantity[order.side] = 0.0

    def _pending_exposure(self) -> tuple[float, float]:
        bids = sum(o.remaining for o in self._active_orders() if o.side == "bid")
        asks = sum(o.remaining for o in self._active_orders() if o.side == "ask")
        return bids, asks

    def _inventory_size_scale(self) -> float:
        multiplier = self.cfg.inventory_size_multiplier
        if multiplier is None:
            return 1.0
        return multiplier * max(0.0, 1.0 - abs(self.inventory) / self.cfg.max_inventory)

    def _size_scales(self) -> tuple[float, float]:
        mode = self.cfg.size_mode
        if mode is None:
            scale = self._inventory_size_scale()
            return scale, scale
        if mode == "flat":
            return 1.0, 1.0
        adjustment = 0.1 * min(1.0, abs(self.inventory) / self.cfg.max_inventory)
        if mode == "down":
            return 1.0 - adjustment, 1.0 - adjustment
        if mode == "up":
            return 1.0 + adjustment, 1.0 + adjustment
        if self.inventory > 0:
            adjustment = -adjustment
        return 1.0 + adjustment, 1.0 - adjustment

    def _can_add_pairs(self, count: int, bid_qty: float, ask_qty: float) -> bool:
        if min(bid_qty, ask_qty) <= 1e-12:
            return False
        limit = self.cfg.max_live_orders
        if limit is not None and len(self._active_orders()) + 2 * count > limit:
            return False
        pending_bid, pending_ask = self._pending_exposure()
        return (
            self.inventory + pending_bid + bid_qty <= self.cfg.max_inventory + 1e-12
            and self.inventory - pending_ask - ask_qty >= -self.cfg.max_inventory - 1e-12
        )

    def _quote_prices(self, best_bid: float, best_ask: float, offset: int) -> tuple[float, float] | None:
        if self.cfg.avellaneda_stoikov is not None:
            return self._as_quote_prices(best_bid, best_ask, offset)

        mid = (best_bid + best_ask) / 2.0
        vol = self._vol_buffer_ticks(mid)
        skew = self._inventory_skew_ticks()
        # Only move the side that would increase inventory farther away.
        bid_extra = skew if self.inventory > 0 else 0
        ask_extra = skew if self.inventory < 0 else 0
        if self.cfg.minimum_base_spread_ticks:
            spread_ticks = round((self._round_up(best_ask) - self._round_down(best_bid)) / self.cfg.tick_size)
            padding = max(0, self.cfg.minimum_base_spread_ticks - spread_ticks)
            bid_extra += padding // 2
            ask_extra += padding - padding // 2
        bid = self._round_down(best_bid - (offset + vol + bid_extra) * self.cfg.tick_size)
        ask = self._round_up(best_ask + (offset + vol + ask_extra) * self.cfg.tick_size)
        # Post-only safety: do not cross the observed BBO.
        if bid >= best_ask:
            bid = self._round_down(best_ask - self.cfg.tick_size)
        if ask <= best_bid:
            ask = self._round_up(best_bid + self.cfg.tick_size)
        if bid <= 0 or ask <= bid:
            return None
        return bid, ask

    def _as_quote_prices(self, best_bid: float, best_ask: float, offset: int) -> tuple[float, float] | None:
        config = self.cfg.avellaneda_stoikov
        tick = self.cfg.tick_size
        mid_ticks = (best_bid + best_ask) / (2 * tick)
        inventory_q = self.inventory / self.cfg.order_size
        risk = config.gamma * self.as_variance_per_second * config.horizon_seconds
        reservation = mid_ticks - inventory_q * risk
        half_spread = risk / 2 + math.log1p(config.gamma / config.kappa) / config.gamma

        # Clamp the inner pair before applying layer offsets to keep prices distinct.
        inner_bid = min(self._round_down((reservation - half_spread) * tick),
                        self._round_down(best_ask - tick))
        inner_ask = max(self._round_up((reservation + half_spread) * tick),
                        self._round_up(best_bid + tick))
        bid, ask = inner_bid - offset * tick, inner_ask + offset * tick
        if bid <= 0 or ask <= bid:
            return None
        return bid, ask

    def _new_order(self, campaign_id: int, pair_id: int, side: str, price: float, ts_ns: int, qty: float, queue: float) -> int:
        order_id = self.next_order_id
        self.next_order_id += 1
        order = SimOrder(order_id, campaign_id, pair_id, side, price, qty, ts_ns, queue)
        self.orders[order_id] = order
        if qty > 1e-12:
            self.live_orders[order_id] = order
            insort(self.live_prices[side], self._price_key(order))
            self.live_quantity[side] += qty
        self.quotes_created += 1
        return order_id

    def _create_pair(self, ts_ns: int, campaign_id: int, offset: int, prices: tuple[float, float],
                     bid_qty: float, ask_qty: float) -> int:
        pair_id = self.next_pair_id
        self.next_pair_id += 1
        bid, ask = prices
        bid_id = self._new_order(campaign_id, pair_id, "bid", bid, ts_ns, bid_qty, 0.0)
        ask_id = self._new_order(campaign_id, pair_id, "ask", ask, ts_ns, ask_qty, 0.0)
        self.pairs[pair_id] = PairState(campaign_id, pair_id, offset, bid_id, ask_id, bid_qty, ask_qty)
        return pair_id

    def _create_campaign(self, ts_ns: int, best_bid: float, best_ask: float) -> bool:
        offsets = self.cfg.layer_offsets_ticks
        bid_scale, ask_scale = self._size_scales()
        if min(self.layer_sizes) * min(bid_scale, ask_scale) <= 1e-12 or not self._can_add_pairs(
            len(offsets), self.campaign_quantity * bid_scale, self.campaign_quantity * ask_scale,
        ):
            self.rejected_campaigns += 1
            return False
        quotes = []
        for offset in offsets:
            prices = self._quote_prices(best_bid, best_ask, offset)
            if prices is None:
                self.rejected_campaigns += 1
                return False
            quotes.append((offset, prices))

        campaign_id = self.next_campaign_id
        self.next_campaign_id += 1
        pair_ids = [
            self._create_pair(ts_ns, campaign_id, offset, prices, qty * bid_scale, qty * ask_scale)
            for (offset, prices), qty in zip(quotes, self.layer_sizes, strict=True)
        ]
        self.campaigns[campaign_id] = CampaignState(campaign_id, pair_ids)
        self.campaigns_created += 1
        return True

    def _schedule(self, due_ns: int, action: str, pair_id: int | None = None) -> None:
        self.pending.append((due_ns, action, pair_id))
        self.pending.sort(key=lambda x: x[0])
        if self.next_pending_check_ns is None or due_ns < self.next_pending_check_ns:
            self.next_pending_check_ns = due_ns

    def _process_pending(self, ts_ns: int, best_bid: float, best_ask: float) -> None:
        if self.next_pending_check_ns is None or self.next_pending_check_ns > ts_ns:
            return
        remaining = []
        next_check = None
        risk_blocked = set()
        bid_scale, ask_scale = self._size_scales()
        for intent in self.pending:
            due_ns, action, pair_id = intent
            if due_ns > ts_ns:
                remaining.append(intent)
                if next_check is None:
                    next_check = due_ns
                continue
            if action == "campaign":
                capacity = len(self.layer_sizes), self.campaign_quantity * bid_scale, self.campaign_quantity * ask_scale
            else:
                assert pair_id is not None
                capacity = 1, *self._replacement_sizes(self.pairs[pair_id], bid_scale)
            if capacity in risk_blocked or not self._can_add_pairs(*capacity):
                # Placements consume headroom. Try risk-blocked intents again after a fill.
                risk_blocked.add(capacity)
                remaining.append(intent)
                if action == "campaign":
                    self.rejected_campaigns += 1
                else:
                    self.rejected_pairs += 1
                continue
            if action == "campaign":
                created = self._create_campaign(ts_ns, best_bid, best_ask)
            else:
                assert pair_id is not None
                created = self._replace_pair(ts_ns, pair_id, best_bid, best_ask)
            if not created:
                remaining.append(intent)
                # An invalid quote can become valid on the next book update.
                next_check = ts_ns
        self.pending = remaining
        self.next_pending_check_ns = next_check

    def _replacement_sizes(self, pair: PairState, scale: float) -> tuple[float, float]:
        if self.cfg.inventory_size_multiplier is None:
            return pair.bid_quantity, pair.ask_quantity
        qty = self.base_size_by_offset[pair.offset_ticks] * scale
        return qty, qty

    def _replace_pair(self, ts_ns: int, pair_id: int, best_bid: float, best_ask: float) -> bool:
        pair = self.pairs[pair_id]
        bid_qty, ask_qty = self._replacement_sizes(pair, self._inventory_size_scale())
        prices = self._quote_prices(best_bid, best_ask, pair.offset_ticks)
        if prices is None or not self._can_add_pairs(1, bid_qty, ask_qty):
            self.rejected_pairs += 1
            return False
        current_pairs = self.campaigns[pair.campaign_id].pair_ids
        slot = current_pairs.index(pair_id)
        current_pairs[slot] = self._create_pair(ts_ns, pair.campaign_id, pair.offset_ticks, prices, bid_qty, ask_qty)
        return True

    def _handle_fill(self, order: SimOrder, qty: float, ts_ns: int) -> None:
        fee = order.price * qty * self.cfg.maker_fee_bps / 10_000.0
        if order.side == "bid":
            self.inventory += qty
            self.cash -= order.price * qty + fee
        else:
            self.inventory -= qty
            self.cash += order.price * qty - fee
        self._reduce_live_order(order, qty)
        self.fills.append(Fill(ts_ns, order.order_id, order.campaign_id, order.pair_id, order.side, order.price, qty, fee))
        pair = self.pairs[order.pair_id]
        self.filled_pair_ids.add(pair.pair_id)
        if order.side == "bid":
            pair.bid_filled += qty
        else:
            pair.ask_filled += qty
        self._enforce_inventory_limit()
        if self.pending:
            self.next_pending_check_ns = self.pending[0][0]

    def _enforce_inventory_limit(self) -> None:
        """Cancel already-quoted same-direction risk after a fill.

        A campaign admission check cannot protect against several already-live
        bids filling in one trade burst. The live strategy would cancel those
        orders through its risk controller; the backtest models that safety
        action explicitly so reported inventory cannot silently exceed the
        configured hard limit.
        """
        # Recompute exposure in order ID order near the cap to preserve the
        # original floating-point decisions at the admission tolerance.
        if self.inventory == 0:
            return
        side = "bid" if self.inventory > 0 else "ask"
        if abs(self.inventory) + self.live_quantity[side] < self.cfg.max_inventory - 1e-7:
            return
        if self.inventory > 0:
            pending_bid, _ = self._pending_exposure()
            allowed = max(0.0, self.cfg.max_inventory - self.inventory)
            excess = max(0.0, pending_bid - allowed)
            if excess <= 1e-12:
                return
            candidates = sorted(
                (o for o in self._active_orders() if o.side == "bid"),
                key=lambda o: o.price,
                reverse=True,
            )
        elif self.inventory < 0:
            _, pending_ask = self._pending_exposure()
            allowed = max(0.0, self.cfg.max_inventory + self.inventory)
            excess = max(0.0, pending_ask - allowed)
            if excess <= 1e-12:
                return
            candidates = sorted(
                (o for o in self._active_orders() if o.side == "ask"),
                key=lambda o: o.price,
            )
        for order in candidates:
            if excess <= 1e-12:
                break
            canceled = min(order.remaining, excess)
            self._reduce_live_order(order, canceled)
            excess -= canceled
            self.risk_cancels += 1

    def _fill_trade(self, event: Event) -> None:
        if event.price is None or event.qty <= 0 or event.aggressor not in ("buy", "sell"):
            return
        remaining_trade = event.qty
        side = "bid" if event.aggressor == "sell" else "ask"
        price_limit = -event.price if side == "bid" else event.price
        prices = self.live_prices[side]
        stop = bisect_right(prices, (price_limit, self.next_order_id))
        # Preserve the existing simulator's order ID priority across prices.
        candidates = sorted(order_id for _, order_id in prices[:stop])
        for order_id in candidates:
            if remaining_trade <= 1e-12:
                break
            order = self.live_orders.get(order_id)
            if order is None:
                continue
            if order.queue_ahead > 0:
                consumed = min(order.queue_ahead, remaining_trade)
                order.queue_ahead -= consumed
                remaining_trade -= consumed
                continue
            qty = min(order.remaining, remaining_trade)
            self._handle_fill(order, qty, event.ts_ns)
            remaining_trade -= qty

    def _detect_triggers(self, ts_ns: int) -> None:
        filled_pairs = [self.pairs[pair_id] for pair_id in sorted(self.filled_pair_ids)]
        self.filled_pair_ids.clear()
        for campaign_id in sorted({pair.campaign_id for pair in filled_pairs}):
            campaign = self.campaigns[campaign_id]
            if campaign.successor_scheduled:
                continue
            pairs = [self.pairs[pair_id] for pair_id in campaign.pair_ids]
            if all(pair.bid_filled + 1e-12 >= pair.bid_quantity for pair in pairs) or all(
                pair.ask_filled + 1e-12 >= pair.ask_quantity for pair in pairs
            ):
                campaign.successor_scheduled = True
                self.campaign_triggers += 1
                self._schedule(ts_ns + self._tau_ns(), "campaign")
        for pair in filled_pairs:
            if pair.replacement_scheduled:
                continue
            if pair.complete():
                pair.replacement_scheduled = True
                self._schedule(ts_ns, "replacement", pair.pair_id)

    def run(self, events: list[Event]) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
        if not events:
            raise ValueError("no events")
        book: Event | None = None
        for event in events:
            if event.kind == "book":
                if event.bid is None or event.ask is None or event.bid <= 0 or event.ask <= 0:
                    continue
                book = event
                mid = (event.bid + event.ask) / 2.0
                self._update_volatility(event.ts_ns, mid)
                self._process_pending(event.ts_ns, event.bid, event.ask)
                if not self.campaigns:
                    self._create_campaign(event.ts_ns, event.bid, event.ask)
            elif event.kind == "trade":
                self._fill_trade(event)
                self._detect_triggers(event.ts_ns)
            if book is not None:
                mid = (book.bid + book.ask) / 2.0
                self.equity.append({
                    "ts_ns": event.ts_ns,
                    "mid": mid,
                    "inventory": self.inventory,
                    "cash": self.cash,
                    "equity": self.cash + self.inventory * mid,
                    "active_orders": len(self._active_orders()),
                    "vol_buffer_ticks": self._vol_buffer_ticks(mid),
                })
        equity = pd.DataFrame(self.equity)
        fills = pd.DataFrame([asdict(x) for x in self.fills])
        if equity.empty:
            raise ValueError("no book events")
        equity["pnl"] = equity["equity"]
        equity["drawdown"] = equity["equity"] - equity["equity"].cummax()
        summary = {
            "events": len(events),
            "fills": len(fills),
            "filled_qty": float(fills["qty"].sum()) if not fills.empty else 0.0,
            "fees": float(fills["fee"].sum()) if not fills.empty else 0.0,
            "final_pnl": float(equity["pnl"].iloc[-1]),
            "max_drawdown": float(equity["drawdown"].min()),
            "max_abs_inventory": float(equity["inventory"].abs().max()),
            "campaigns_created": self.campaigns_created,
            "campaign_triggers": self.campaign_triggers,
            "quotes_created": self.quotes_created,
            "rejected_campaigns": self.rejected_campaigns,
            "rejected_pairs": self.rejected_pairs,
            "risk_cancels": self.risk_cancels,
            "parameters": asdict(self.cfg),
        }
        return equity, fills, summary


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--output-dir", type=Path, default=Path("campaign_results"))
    parser.add_argument("--venue", choices=["lighter", "hyperliquid"], default="lighter")
    parser.add_argument("--symbol", default="181")
    parser.add_argument("--tick-size", type=float, default=1.0)
    parser.add_argument("--order-size", type=float, default=0.01)
    parser.add_argument("--max-inventory", type=float, default=0.10)
    parser.add_argument("--tau-max-sec", type=float, default=300.0)
    parser.add_argument("--tau-soft-inventory", type=float, default=0.05)
    parser.add_argument("--volatility-multiplier", type=float, default=2.0)
    parser.add_argument("--maker-fee-bps", type=float, default=0.0)
    args = parser.parse_args()

    name = f"{args.venue}:{args.symbol}"
    cfg = InstrumentConfig(name, args.venue, args.symbol, args.tick_size, args.order_size, args.max_inventory, 1e12)
    events = load_events(args.data_dir, cfg)
    strategy = CampaignBacktester(CampaignConfig(
        tick_size=args.tick_size,
        order_size=args.order_size,
        max_inventory=args.max_inventory,
        tau_max_sec=args.tau_max_sec,
        tau_soft_inventory=args.tau_soft_inventory,
        volatility_multiplier=args.volatility_multiplier,
        maker_fee_bps=args.maker_fee_bps,
    ))
    equity, fills, summary = strategy.run(events)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    equity.to_csv(args.output_dir / "equity.csv", index=False)
    fills.to_csv(args.output_dir / "fills.csv", index=False)
    (args.output_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
