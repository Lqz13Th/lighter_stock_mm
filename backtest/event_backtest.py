"""Event-driven market-making backtest for mm_recorder samples.

The engine intentionally exposes its execution assumptions: quote latency,
cancellation latency, queue-ahead fraction, maker fee, tick size, and limits.
It is a research baseline, not an exchange simulator.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
from collections import deque
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Iterable

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import zstandard as zstd


@dataclass(frozen=True)
class Event:
    ts_ns: int
    kind: str  # book or trade
    venue: str
    symbol: str
    bid: float | None = None
    ask: float | None = None
    bid_qty: float = 0.0
    ask_qty: float = 0.0
    price: float | None = None
    qty: float = 0.0
    aggressor: str | None = None  # buy or sell


@dataclass
class Order:
    order_id: int
    side: str
    price: float
    remaining: float
    submitted_ns: int
    active_ns: int
    cancel_ns: int | None = None
    queue_ahead: float = 0.0


@dataclass
class Fill:
    ts_ns: int
    order_id: int
    side: str
    price: float
    qty: float
    fee: float


@dataclass
class InstrumentConfig:
    name: str
    venue: str
    source_symbol: str
    tick_size: float
    order_size: float = 1.0
    max_inventory: float = 10.0
    max_notional: float = 100_000.0


DEFAULT_INSTRUMENTS = [
    InstrumentConfig("NVDA-HL", "hyperliquid", "xyz:NVDA", 0.01, 1.0, 10.0, 10_000),
    InstrumentConfig("SP500-HL", "hyperliquid", "xyz:SP500", 0.1, 0.1, 2.0, 20_000),
    InstrumentConfig("XYZ100-HL", "hyperliquid", "xyz:XYZ100", 1.0, 0.01, 1.0, 50_000),
    InstrumentConfig("US100-Lighter", "lighter", "181", 1.0, 0.01, 1.0, 50_000),
]


def _jsonl_zst(path: Path) -> Iterable[tuple[dict, dict]]:
    with path.open("rb") as raw, zstd.ZstdDecompressor().stream_reader(raw) as reader:
        buf = b""
        while True:
            chunk = reader.read(1 << 20)
            if not chunk:
                break
            buf += chunk
            lines = buf.split(b"\n")
            buf = lines.pop()
            for line in lines:
                if not line.strip():
                    continue
                header, payload = line.split(b"\t", 1)
                yield json.loads(header), json.loads(payload)
        if buf.strip():
            header, payload = buf.split(b"\t", 1)
            yield json.loads(header), json.loads(payload)


def load_hyperliquid(paths: list[Path], symbol: str) -> list[Event]:
    events: list[Event] = []
    for path in paths:
      for header, payload in _jsonl_zst(path):
        if header.get("kind") != "frame":
            continue
        channel = payload.get("channel")
        data = payload.get("data")
        ts = int(header["t_ns"])
        if channel == "bbo" and isinstance(data, dict) and data.get("coin") == symbol:
            bbo = data.get("bbo") or []
            if len(bbo) >= 2:
                events.append(Event(ts, "book", "hyperliquid", symbol,
                                    float(bbo[0]["px"]), float(bbo[1]["px"]),
                                    float(bbo[0].get("sz", 0)), float(bbo[1].get("sz", 0))))
        elif channel == "trades" and isinstance(data, list):
            for trade in data:
                if trade.get("coin") != symbol:
                    continue
                # Hyperliquid A prints at the bid (sell aggressor); B prints at the ask.
                side = "sell" if trade.get("side") == "A" else "buy"
                events.append(Event(ts, "trade", "hyperliquid", symbol,
                                    price=float(trade["px"]), qty=float(trade["sz"]),
                                    aggressor=side))
    return sorted(events, key=lambda e: (e.ts_ns, 0 if e.kind == "book" else 1))


def load_lighter(paths: list[Path], market_id: str) -> list[Event]:
    events: list[Event] = []
    wanted = str(market_id)
    for path in paths:
      for header, payload in _jsonl_zst(path):
        if header.get("kind") != "frame":
            continue
        channel = str(payload.get("channel", ""))
        if not channel.endswith(":" + wanted):
            continue
        ts = int(header["t_ns"])
        if channel.startswith("ticker:"):
            ticker = payload.get("ticker") or {}
            if "a" in ticker and "b" in ticker:
                events.append(Event(ts, "book", "lighter", wanted,
                                    float(ticker["b"]["price"]), float(ticker["a"]["price"]),
                                    float(ticker["b"].get("size", 0)), float(ticker["a"].get("size", 0))))
        elif channel.startswith("trade:"):
            for trade in payload.get("trades") or []:
                # If the maker is the ask, the taker bought; otherwise the taker sold.
                side = "buy" if trade.get("is_maker_ask") else "sell"
                events.append(Event(ts, "trade", "lighter", wanted,
                                    price=float(trade["price"]), qty=float(trade["size"]),
                                    aggressor=side))
    return sorted(events, key=lambda e: (e.ts_ns, 0 if e.kind == "book" else 1))


def load_events(data_dir: Path, cfg: InstrumentConfig) -> list[Event]:
    fixed_name = "hyperliquid.jsonl.zst" if cfg.venue == "hyperliquid" else "lighter.jsonl.zst"
    fixed = data_dir / fixed_name
    if fixed.exists():
        paths = [fixed]
    else:
        prefix = "hyperliquid." if cfg.venue == "hyperliquid" else "lighter."
        paths = sorted(data_dir.rglob(f"{prefix}*.jsonl.zst"))
    if not paths:
        raise FileNotFoundError(f"no {cfg.venue} recorder files under {data_dir}")
    if cfg.venue == "hyperliquid":
        return load_hyperliquid(paths, cfg.source_symbol)
    return load_lighter(paths, cfg.source_symbol)


class MarketMaker:
    def __init__(self, cfg: InstrumentConfig, variant: str, *, refresh_ms: int = 1_000,
                 quote_latency_ms: int = 100, cancel_latency_ms: int = 100,
                 queue_ahead_fraction: float = 0.25, maker_fee_bps: float = 0.5,
                 levels: int = 3, level_spacing_bps: float = 5.0,
                 base_half_spread_bps: float = 5.0, skew_bps_at_limit: float = 20.0,
                 size_multiplier: float = 1.25,
                 volatility_enabled: bool = False,
                 volatility_sample_seconds: int = 60,
                 volatility_weights: tuple[float, float, float, float] = (0.4, 0.3, 0.2, 0.1),
                 volatility_spread_multiplier: float = 0.5,
                 min_half_spread_bps: float = 0.0,
                 max_half_spread_bps: float = 100.0):
        self.cfg = cfg
        self.variant = variant
        self.refresh_ns = refresh_ms * 1_000_000
        self.quote_latency_ns = quote_latency_ms * 1_000_000
        self.cancel_latency_ns = cancel_latency_ms * 1_000_000
        self.queue_ahead_fraction = queue_ahead_fraction
        self.maker_fee_bps = maker_fee_bps
        self.levels = levels
        self.level_spacing_bps = level_spacing_bps
        self.base_half_spread_bps = base_half_spread_bps
        self.skew_bps_at_limit = skew_bps_at_limit
        self.size_multiplier = size_multiplier
        self.volatility_enabled = volatility_enabled
        self.volatility_sample_ns = max(1, volatility_sample_seconds) * 1_000_000_000
        self.volatility_weights = volatility_weights
        self.volatility_spread_multiplier = volatility_spread_multiplier
        self.min_half_spread_bps = min_half_spread_bps
        self.max_half_spread_bps = max_half_spread_bps
        self._vol_samples: deque[tuple[int, float]] = deque(maxlen=10_100)
        self._next_vol_sample_ns: int | None = None
        self.last_volatility_bps = 0.0
        self.cash = 0.0
        self.inventory = 0.0
        self.orders: list[Order] = []
        self.fills: list[Fill] = []
        self.equity: list[dict] = []
        self._next_order_id = 1
        self._last_quote_ns: int | None = None
        self.book: Event | None = None
        self.rejects = 0

    def _round_price(self, price: float) -> float:
        return round(round(price / self.cfg.tick_size) * self.cfg.tick_size, 10)

    def _update_volatility(self, ts: int, mid: float) -> None:
        if not self.volatility_enabled or mid <= 0:
            return
        if self._next_vol_sample_ns is None:
            self._next_vol_sample_ns = ts
        if ts < self._next_vol_sample_ns:
            return
        if self._vol_samples and mid == self._vol_samples[-1][1]:
            self._next_vol_sample_ns = ts + self.volatility_sample_ns
            return
        self._vol_samples.append((ts, mid))
        self._next_vol_sample_ns = ts + self.volatility_sample_ns

    def _volatility_signal_bps(self, ts: int) -> float:
        """Blend causal realized volatility into a 10-minute bps horizon."""
        if not self.volatility_enabled or len(self._vol_samples) < 3:
            return 0.0
        windows_minutes = (10, 240, 2_880, 10_080)
        values: list[float] = []
        for window_minutes in windows_minutes:
            cutoff = ts - window_minutes * 60 * 1_000_000_000
            points = [(t, m) for t, m in self._vol_samples if t >= cutoff]
            if len(points) < 3:
                values.append(0.0)
                continue
            coverage_minutes = (points[-1][0] - points[0][0]) / 60_000_000_000
            if coverage_minutes < window_minutes * 0.8:
                values.append(0.0)
                continue
            squared = 0.0
            for (_, prev), (_, cur) in zip(points, points[1:]):
                if prev > 0 and cur > 0:
                    r = math.log(cur / prev)
                    squared += r * r
            # Normalize every window to an equivalent 10-minute realized move.
            values.append(math.sqrt(squared * 10.0 / window_minutes) * 10_000)
        weight_sum = sum(self.volatility_weights)
        signal = (sum(w * v for w, v in zip(self.volatility_weights, values)) / weight_sum
                  if weight_sum > 0 else 0.0)
        self.last_volatility_bps = signal
        return signal

    def _effective_orders(self, ts: int) -> list[Order]:
        return [o for o in self.orders if o.remaining > 1e-12 and o.active_ns <= ts and (o.cancel_ns is None or ts < o.cancel_ns)]

    def _place_quote(self, ts: int) -> None:
        if not self.book:
            return
        mid = (self.book.bid + self.book.ask) / 2
        if mid <= 0:
            return
        self._update_volatility(ts, mid)
        vol_add_bps = self._volatility_signal_bps(ts) * self.volatility_spread_multiplier
        effective_half_spread = min(
            self.max_half_spread_bps,
            max(self.min_half_spread_bps, self.base_half_spread_bps + vol_add_bps),
        )
        # Existing orders become cancellable after the configured delay.
        for order in self._effective_orders(ts):
            order.cancel_ns = ts + self.cancel_latency_ns

        max_inv = max(self.cfg.max_inventory, self.cfg.order_size)
        inv_ratio = max(-1.0, min(1.0, self.inventory / max_inv))
        if self.variant == "A":
            distances = [effective_half_spread + i * self.level_spacing_bps for i in range(self.levels)]
            sizes = [self.cfg.order_size * (self.size_multiplier ** i) for i in range(self.levels)]
            reservation = mid
        else:
            distances = [effective_half_spread]
            sizes = [self.cfg.order_size]
            reservation = mid * (1 - inv_ratio * self.skew_bps_at_limit / 10_000)

        effective = self._effective_orders(ts)
        reserved_buy = sum(o.remaining for o in effective if o.side == "buy")
        reserved_sell = sum(o.remaining for o in effective if o.side == "sell")

        for level, (distance_bps, size) in enumerate(zip(distances, sizes)):
            half = mid * distance_bps / 10_000
            bid = self._round_price(reservation - half)
            ask = self._round_price(reservation + half)
            if bid <= 0 or ask <= bid:
                continue
            # Include still-live orders awaiting cancellation in exposure limits.
            buy_queue = (self.book.bid_qty * self.queue_ahead_fraction
                         if abs(bid - self.book.bid) <= self.cfg.tick_size * 0.5 else 0.0)
            sell_queue = (self.book.ask_qty * self.queue_ahead_fraction
                          if abs(ask - self.book.ask) <= self.cfg.tick_size * 0.5 else 0.0)
            if (self.inventory + reserved_buy + size <= self.cfg.max_inventory
                    and abs(self.inventory + reserved_buy + size) * mid <= self.cfg.max_notional):
                self.orders.append(Order(self._next_order_id, "buy", bid, size, ts,
                                         ts + self.quote_latency_ns,
                                         queue_ahead=buy_queue))
                self._next_order_id += 1
                reserved_buy += size
            else:
                self.rejects += 1
            if (self.inventory - reserved_sell - size >= -self.cfg.max_inventory
                    and abs(self.inventory - reserved_sell - size) * mid <= self.cfg.max_notional):
                self.orders.append(Order(self._next_order_id, "sell", ask, size, ts,
                                         ts + self.quote_latency_ns,
                                         queue_ahead=sell_queue))
                self._next_order_id += 1
                reserved_sell += size
            else:
                self.rejects += 1
        self._last_quote_ns = ts

    def _fill_trade(self, event: Event) -> None:
        if event.price is None or event.qty <= 0 or event.aggressor not in ("buy", "sell"):
            return
        remaining_trade = event.qty
        for order in self._effective_orders(event.ts_ns):
            if remaining_trade <= 1e-12:
                break
            matches = ((order.side == "buy" and event.aggressor == "sell" and event.price <= order.price) or
                       (order.side == "sell" and event.aggressor == "buy" and event.price >= order.price))
            if not matches:
                continue
            if order.queue_ahead > 0:
                consumed = min(order.queue_ahead, remaining_trade)
                order.queue_ahead -= consumed
                remaining_trade -= consumed
                if remaining_trade <= 1e-12:
                    break
            qty = min(order.remaining, remaining_trade)
            if qty <= 1e-12:
                continue
            fee = order.price * qty * self.maker_fee_bps / 10_000
            if order.side == "buy":
                self.inventory += qty
                self.cash -= order.price * qty + fee
            else:
                self.inventory -= qty
                self.cash += order.price * qty - fee
            order.remaining -= qty
            remaining_trade -= qty
            self.fills.append(Fill(event.ts_ns, order.order_id, order.side, order.price, qty, fee))

    def run(self, events: list[Event]) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
        if not events:
            raise ValueError(f"no events for {self.cfg.name}")
        last_mid = None
        for event in events:
            if event.kind == "book":
                self.book = event
                last_mid = (event.bid + event.ask) / 2
                if self._last_quote_ns is None or event.ts_ns - self._last_quote_ns >= self.refresh_ns:
                    self._place_quote(event.ts_ns)
            else:
                self._fill_trade(event)
            if last_mid is not None:
                self.equity.append({
                    "ts_ns": event.ts_ns,
                    "mid": last_mid,
                    "inventory": self.inventory,
                    "cash": self.cash,
                    "equity": self.cash + self.inventory * last_mid,
                })
        fills = pd.DataFrame([asdict(f) for f in self.fills])
        equity = pd.DataFrame(self.equity)
        if equity.empty:
            raise ValueError(f"no valid book events for {self.cfg.name}")
        equity["pnl"] = equity["equity"]
        peak = equity["equity"].cummax()
        equity["drawdown"] = equity["equity"] - peak
        total_volume = float(fills["qty"].sum()) if not fills.empty else 0.0
        warnings = []
        duration_hours = (events[-1].ts_ns - events[0].ts_ns) / 3.6e12
        if duration_hours < 24:
            warnings.append("sample_duration_under_24h")
        if not fills.empty and len(fills) < 20:
            warnings.append("low_fill_count")
        if fills.empty:
            warnings.append("no_fills")
        summary = {
            "instrument": self.cfg.name,
            "venue": self.cfg.venue,
            "symbol": self.cfg.source_symbol,
            "variant": self.variant,
            "events": len(events),
            "books": sum(e.kind == "book" for e in events),
            "trades": sum(e.kind == "trade" for e in events),
            "start": dt.datetime.fromtimestamp(events[0].ts_ns / 1e9, dt.timezone.utc).isoformat(),
            "end": dt.datetime.fromtimestamp(events[-1].ts_ns / 1e9, dt.timezone.utc).isoformat(),
            "duration_hours": duration_hours,
            "fills": len(fills),
            "filled_qty": total_volume,
            "fees": float(fills["fee"].sum()) if not fills.empty else 0.0,
            "final_pnl": float(equity["pnl"].iloc[-1]),
            "max_drawdown": float(equity["drawdown"].min()),
            "max_inventory": float(equity["inventory"].abs().max()),
            "rejects": self.rejects,
            "warnings": warnings,
            "assumptions": {
                "refresh_ms": self.refresh_ns // 1_000_000,
                "quote_latency_ms": self.quote_latency_ns // 1_000_000,
                "cancel_latency_ms": self.cancel_latency_ns // 1_000_000,
                "queue_ahead_fraction": self.queue_ahead_fraction,
                "maker_fee_bps": self.maker_fee_bps,
                "variant_A_levels": self.levels,
                "size_multiplier": self.size_multiplier,
                "volatility_enabled": self.volatility_enabled,
                "volatility_weights": self.volatility_weights,
                "volatility_spread_multiplier": self.volatility_spread_multiplier,
            },
        }
        return equity, fills, summary


def run_all(data_dir: Path, output_dir: Path) -> pd.DataFrame:
    output_dir.mkdir(parents=True, exist_ok=True)
    summaries = []
    curves: list[tuple[str, pd.DataFrame]] = []
    instrument_curves: dict[str, list[tuple[str, pd.DataFrame]]] = {}
    by_variant: dict[str, list[pd.DataFrame]] = {"A": [], "B": []}
    portfolio_curves: dict[str, pd.DataFrame] = {}
    for cfg in DEFAULT_INSTRUMENTS:
        events = load_events(data_dir, cfg)
        if not events:
            print(f"SKIP {cfg.name}: no events")
            continue
        for variant in ("A", "B"):
            engine = MarketMaker(cfg, variant)
            equity, fills, summary = engine.run(events)
            stem = f"{cfg.name.lower()}_v{variant}"
            equity.to_csv(output_dir / f"{stem}_equity.csv", index=False)
            fills.to_csv(output_dir / f"{stem}_fills.csv", index=False)
            summaries.append(summary)
            curves.append((stem, equity))
            instrument_curves.setdefault(cfg.name, []).append((variant, equity))
            by_variant[variant].append(equity)
            print(f"{stem}: pnl={summary['final_pnl']:.4f} fills={summary['fills']} max_dd={summary['max_drawdown']:.4f}")
    # Combine instruments on the union of event timestamps, carrying each
    # instrument's last marked value forward. This is portfolio accounting,
    # not an assumption that the feeds share one matching event clock.
    for variant, curves_for_variant in by_variant.items():
        if not curves_for_variant:
            continue
        index = sorted({int(ts) for curve in curves_for_variant for ts in curve["ts_ns"]})
        portfolio = pd.DataFrame(index=index)
        portfolio.index.name = "ts_ns"
        portfolio["equity"] = 0.0
        portfolio["inventory"] = 0.0
        for curve in curves_for_variant:
            one = (curve.groupby("ts_ns", as_index=True)[["equity", "inventory"]]
                   .last().reindex(index).ffill().fillna(0.0))
            portfolio["equity"] += one["equity"]
            portfolio["inventory"] += one["inventory"]
        portfolio["pnl"] = portfolio["equity"]
        portfolio["drawdown"] = portfolio["equity"] - portfolio["equity"].cummax()
        portfolio = portfolio.reset_index()
        portfolio_curves[variant] = portfolio
        portfolio.to_csv(output_dir / f"portfolio_v{variant}_equity.csv", index=False)
        warnings = ["sample_duration_under_24h"]
        summaries.append({
            "instrument": "PORTFOLIO",
            "venue": "multi",
            "symbol": "NVDA,SP500,XYZ100,US100",
            "variant": variant,
            "events": int(len(portfolio)),
            "books": None,
            "trades": None,
            "start": dt.datetime.fromtimestamp(index[0] / 1e9, dt.timezone.utc).isoformat(),
            "end": dt.datetime.fromtimestamp(index[-1] / 1e9, dt.timezone.utc).isoformat(),
            "duration_hours": (index[-1] - index[0]) / 3.6e12,
            "fills": int(sum(s["fills"] for s in summaries if s.get("variant") == variant and s.get("instrument") != "PORTFOLIO")),
            "filled_qty": None,
            "fees": float(sum(s["fees"] for s in summaries if s.get("variant") == variant and s.get("instrument") != "PORTFOLIO")),
            "final_pnl": float(portfolio["pnl"].iloc[-1]),
            "max_drawdown": float(portfolio["drawdown"].min()),
            "max_inventory": float(portfolio["inventory"].abs().max()),
            "rejects": int(sum(s["rejects"] for s in summaries if s.get("variant") == variant and s.get("instrument") != "PORTFOLIO")),
            "warnings": warnings,
            "assumptions": {"portfolio_marking": "last_value_forward_fill"},
        })
    # Separate instrument plots make sparse fills and inventory differences
    # visible without the multi-instrument chart hiding them.
    for instrument, variant_curves in instrument_curves.items():
        fig, axes = plt.subplots(2, 1, figsize=(13, 8), sharex=True)
        for variant, curve in variant_curves:
            x = pd.to_datetime(curve["ts_ns"], unit="ns", utc=True)
            axes[0].plot(x, curve["pnl"], label=f"Version {variant}", linewidth=1.2)
            axes[1].plot(x, curve["inventory"], label=f"Version {variant}", linewidth=1.2)
        axes[0].set_title(f"{instrument}: PnL")
        axes[0].set_ylabel("Quote-currency PnL")
        axes[1].set_title(f"{instrument}: Inventory")
        axes[1].set_ylabel("Contracts")
        axes[1].set_xlabel("UTC")
        for ax in axes:
            ax.grid(alpha=0.25)
            ax.legend()
        fig.tight_layout()
        safe = instrument.lower().replace(" ", "_").replace(":", "_")
        fig.savefig(output_dir / f"{safe}_comparison.png", dpi=150)
        plt.close(fig)
    if portfolio_curves:
        fig, axes = plt.subplots(2, 1, figsize=(13, 8), sharex=True)
        for variant, curve in portfolio_curves.items():
            x = pd.to_datetime(curve["ts_ns"], unit="ns", utc=True)
            axes[0].plot(x, curve["pnl"], label=f"Version {variant}", linewidth=1.2)
            axes[1].plot(x, curve["inventory"], label=f"Version {variant}", linewidth=1.2)
        axes[0].set_title("Portfolio: PnL")
        axes[0].set_ylabel("Quote-currency PnL")
        axes[1].set_title("Portfolio: Inventory")
        axes[1].set_ylabel("Contracts")
        axes[1].set_xlabel("UTC")
        for ax in axes:
            ax.grid(alpha=0.25)
            ax.legend()
        fig.tight_layout()
        fig.savefig(output_dir / "portfolio_comparison.png", dpi=150)
        plt.close(fig)
    summary_df = pd.DataFrame(summaries)
    summary_df.to_json(output_dir / "summary.json", orient="records", indent=2)
    summary_df.to_csv(output_dir / "summary.csv", index=False)
    details = [
        "# Detailed event-driven backtest report",
        "",
        "The run uses 1-second quote refresh, 100 ms quote/cancel latency, 25% visible queue ahead, 0.5 bps maker fee, tick rounding, and inventory/notional limits.",
        "",
    ]
    for row in summaries:
        details += [
            f"## {row['instrument']} — Version {row['variant']}",
            "",
            f"- Events: {row['events']} ({row['books']} books, {row['trades']} trades)" if row.get("books") is not None else f"- Portfolio timestamps: {row['events']}",
            f"- Time range: `{row['start']}` to `{row['end']}` ({row['duration_hours']:.3f} hours)",
            f"- Fills: {row['fills']} / filled quantity: `{row.get('filled_qty')}`",
            f"- Fees: `{row['fees']:.6f}`",
            f"- Final PnL: `{row['final_pnl']:.6f}`",
            f"- Maximum drawdown: `{row['max_drawdown']:.6f}`",
            f"- Maximum absolute inventory: `{row['max_inventory']:.6f}`",
            f"- Quote rejects: `{row['rejects']}`",
            f"- Warnings: `{', '.join(row.get('warnings') or []) or 'none'}`",
            "",
        ]
    (output_dir / "details.md").write_text("\n".join(details), encoding="utf-8")
    if curves:
        fig, axes = plt.subplots(2, 1, figsize=(14, 9), sharex=False)
        for stem, curve in curves:
            x = pd.to_datetime(curve["ts_ns"], unit="ns", utc=True)
            axes[0].plot(x, curve["pnl"], label=stem, linewidth=1)
            axes[1].plot(x, curve["inventory"], label=stem, linewidth=1)
        axes[0].set_title("Event-driven market-making PnL")
        axes[0].set_ylabel("PnL (quote currency)")
        axes[1].set_title("Inventory")
        axes[1].set_ylabel("Contracts")
        axes[1].set_xlabel("UTC")
        for ax in axes:
            ax.grid(alpha=0.25)
            ax.legend(fontsize=7, ncol=2)
        fig.tight_layout()
        fig.savefig(output_dir / "report.png", dpi=150)
        plt.close(fig)
    return summary_df


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--output-dir", type=Path, default=Path("event_results"))
    args = parser.parse_args()
    summary = run_all(args.data_dir, args.output_dir)
    print("\nSummary:")
    print(summary[["instrument", "variant", "events", "fills", "filled_qty", "fees", "final_pnl", "max_drawdown"]].to_string(index=False))


if __name__ == "__main__":
    main()
