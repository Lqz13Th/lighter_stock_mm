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
from collections import deque
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd

from event_backtest import Event, InstrumentConfig, load_events


@dataclass
class CampaignConfig:
    tick_size: float = 1.0
    order_size: float = 1.0
    layer_offsets_ticks: tuple[int, int] = (0, 2)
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
    bid_filled: float = 0.0
    ask_filled: float = 0.0
    replacement_scheduled: bool = False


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
        self.cfg = cfg
        self.orders: dict[int, SimOrder] = {}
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

    def _vol_buffer_ticks(self, mid: float) -> int:
        if not self.cfg.volatility_enabled or mid <= 0:
            return 0
        sigma_price = mid * math.sqrt(max(self.vol_var, 0.0))
        raw = self.cfg.volatility_multiplier * sigma_price / self.cfg.tick_size
        return min(self.cfg.volatility_max_buffer_ticks, max(0, math.ceil(raw)))

    def _inventory_skew_ticks(self) -> int:
        scale = max(self.cfg.inventory_skew_scale, self.cfg.order_size)
        ratio = min(abs(self.inventory) / scale, 1.0)
        return int(round(ratio * self.cfg.inventory_skew_max_ticks))

    def _tau_ns(self) -> int:
        soft = max(self.cfg.tau_soft_inventory, self.cfg.order_size)
        ratio = min(abs(self.inventory) / soft, 1.0)
        return int(self.cfg.tau_max_sec * (ratio ** self.cfg.tau_power) * 1e9)

    def _active_orders(self) -> list[SimOrder]:
        return [o for o in self.orders.values() if o.remaining > 1e-12]

    def _pending_exposure(self) -> tuple[float, float]:
        bids = sum(o.remaining for o in self._active_orders() if o.side == "bid")
        asks = sum(o.remaining for o in self._active_orders() if o.side == "ask")
        return bids, asks

    def _can_add_pairs(self, count: int) -> bool:
        limit = self.cfg.max_live_orders
        if limit is not None and len(self._active_orders()) + 2 * count > limit:
            return False
        pending_bid, pending_ask = self._pending_exposure()
        qty = count * self.cfg.order_size
        return (
            self.inventory + pending_bid + qty <= self.cfg.max_inventory + 1e-12
            and self.inventory - pending_ask - qty >= -self.cfg.max_inventory - 1e-12
        )

    def _quote_prices(self, best_bid: float, best_ask: float, offset: int) -> tuple[float, float] | None:
        mid = (best_bid + best_ask) / 2.0
        vol = self._vol_buffer_ticks(mid)
        skew = self._inventory_skew_ticks()
        # Only move the side that would increase inventory farther away.
        bid_extra = skew if self.inventory > 0 else 0
        ask_extra = skew if self.inventory < 0 else 0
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

    def _new_order(self, campaign_id: int, pair_id: int, side: str, price: float, ts_ns: int, qty: float, queue: float) -> int:
        order_id = self.next_order_id
        self.next_order_id += 1
        self.orders[order_id] = SimOrder(order_id, campaign_id, pair_id, side, price, qty, ts_ns, queue)
        self.quotes_created += 1
        return order_id

    def _create_pair(self, ts_ns: int, campaign_id: int, offset: int, prices: tuple[float, float]) -> int:
        pair_id = self.next_pair_id
        self.next_pair_id += 1
        bid, ask = prices
        bid_id = self._new_order(campaign_id, pair_id, "bid", bid, ts_ns, self.cfg.order_size, 0.0)
        ask_id = self._new_order(campaign_id, pair_id, "ask", ask, ts_ns, self.cfg.order_size, 0.0)
        self.pairs[pair_id] = PairState(campaign_id, pair_id, offset, bid_id, ask_id)
        return pair_id

    def _create_campaign(self, ts_ns: int, best_bid: float, best_ask: float) -> bool:
        offsets = self.cfg.layer_offsets_ticks
        if not self._can_add_pairs(len(offsets)):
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
            self._create_pair(ts_ns, campaign_id, offset, prices)
            for offset, prices in quotes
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
        risk_blocked_at = len(self.cfg.layer_offsets_ticks) + 1
        for intent in self.pending:
            due_ns, action, pair_id = intent
            if due_ns > ts_ns:
                remaining.append(intent)
                if next_check is None:
                    next_check = due_ns
                continue
            count = len(self.cfg.layer_offsets_ticks) if action == "campaign" else 1
            if count >= risk_blocked_at or not self._can_add_pairs(count):
                # Placements consume headroom. Try risk-blocked intents again after a fill.
                risk_blocked_at = min(risk_blocked_at, count)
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

    def _replace_pair(self, ts_ns: int, pair_id: int, best_bid: float, best_ask: float) -> bool:
        pair = self.pairs[pair_id]
        prices = self._quote_prices(best_bid, best_ask, pair.offset_ticks)
        if prices is None or not self._can_add_pairs(1):
            self.rejected_pairs += 1
            return False
        current_pairs = self.campaigns[pair.campaign_id].pair_ids
        slot = current_pairs.index(pair_id)
        current_pairs[slot] = self._create_pair(ts_ns, pair.campaign_id, pair.offset_ticks, prices)
        return True

    def _handle_fill(self, order: SimOrder, qty: float, ts_ns: int) -> None:
        fee = order.price * qty * self.cfg.maker_fee_bps / 10_000.0
        if order.side == "bid":
            self.inventory += qty
            self.cash -= order.price * qty + fee
        else:
            self.inventory -= qty
            self.cash += order.price * qty - fee
        order.remaining -= qty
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
        if self.inventory > 0:
            pending_bid, _ = self._pending_exposure()
            allowed = max(0.0, self.cfg.max_inventory - self.inventory)
            excess = max(0.0, pending_bid - allowed)
            candidates = sorted(
                (o for o in self._active_orders() if o.side == "bid"),
                key=lambda o: o.price,
                reverse=True,
            )
        elif self.inventory < 0:
            _, pending_ask = self._pending_exposure()
            allowed = max(0.0, self.cfg.max_inventory + self.inventory)
            excess = max(0.0, pending_ask - allowed)
            candidates = sorted(
                (o for o in self._active_orders() if o.side == "ask"),
                key=lambda o: o.price,
            )
        else:
            return
        for order in candidates:
            if excess <= 1e-12:
                break
            canceled = min(order.remaining, excess)
            order.remaining -= canceled
            excess -= canceled
            self.risk_cancels += 1

    def _fill_trade(self, event: Event) -> None:
        if event.price is None or event.qty <= 0 or event.aggressor not in ("buy", "sell"):
            return
        remaining_trade = event.qty
        for order in sorted(self._active_orders(), key=lambda x: x.order_id):
            if remaining_trade <= 1e-12:
                break
            if order.remaining <= 1e-12:
                continue
            matches = ((order.side == "bid" and event.aggressor == "sell" and event.price <= order.price)
                       or (order.side == "ask" and event.aggressor == "buy" and event.price >= order.price))
            if not matches:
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
        fully_filled = self.cfg.order_size - 1e-12
        for campaign_id in sorted({pair.campaign_id for pair in filled_pairs}):
            campaign = self.campaigns[campaign_id]
            if campaign.successor_scheduled:
                continue
            pairs = [self.pairs[pair_id] for pair_id in campaign.pair_ids]
            if all(pair.bid_filled >= fully_filled for pair in pairs) or all(
                pair.ask_filled >= fully_filled for pair in pairs
            ):
                campaign.successor_scheduled = True
                self.campaign_triggers += 1
                self._schedule(ts_ns + self._tau_ns(), "campaign")
        for pair in filled_pairs:
            if pair.replacement_scheduled:
                continue
            if pair.bid_filled >= fully_filled and pair.ask_filled >= fully_filled:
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
