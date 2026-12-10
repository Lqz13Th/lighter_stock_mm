"""Bounded, stateful replay of the full A2 recorder archive.

The existing event_backtest.py is intentionally simple and loads one sample
into memory.  This runner keeps the market-maker state across one-hour
partitions, but discards raw events and per-event equity after each partition.
It therefore exercises the complete closed archive without requiring the
decompressed archive to fit in RAM.

The full-data pass uses Hyperliquid BBO/trades and Lighter order_book/trades.
The archive also contains Hyperliquid L2 snapshots/diffs; those are reported
as an explicit fidelity upgrade rather than being silently treated as BBO.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
from dataclasses import asdict
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

from event_backtest import (
    DEFAULT_INSTRUMENTS,
    Event,
    InstrumentConfig,
    MarketMaker,
    _jsonl_zst,
)


def _partition_paths(partition: Path, prefix: str) -> list[Path]:
    return sorted(partition.glob(f"{prefix}.*.jsonl.zst"))


def load_hyperliquid_multi(paths: list[Path], symbols: set[str]) -> dict[str, list[Event]]:
    out = {symbol: [] for symbol in symbols}
    for path in paths:
        for header, payload in _jsonl_zst(path):
            if header.get("kind") != "frame":
                continue
            ts = int(header["t_ns"])
            channel = payload.get("channel")
            data = payload.get("data")
            if channel == "bbo" and isinstance(data, dict):
                symbol = data.get("coin")
                if symbol not in out:
                    continue
                bbo = data.get("bbo") or []
                if len(bbo) >= 2:
                    out[symbol].append(Event(
                        ts, "book", "hyperliquid", symbol,
                        float(bbo[0]["px"]), float(bbo[1]["px"]),
                        float(bbo[0].get("sz", 0)), float(bbo[1].get("sz", 0)),
                    ))
            elif channel == "trades" and isinstance(data, list):
                for trade in data:
                    symbol = trade.get("coin")
                    if symbol not in out:
                        continue
                    # Hyperliquid A prints at the bid (sell aggressor); B at ask.
                    side = "sell" if trade.get("side") == "A" else "buy"
                    out[symbol].append(Event(
                        ts, "trade", "hyperliquid", symbol,
                        price=float(trade["px"]), qty=float(trade["sz"]),
                        aggressor=side,
                    ))
    for symbol in out:
        out[symbol].sort(key=lambda e: (e.ts_ns, 0 if e.kind == "book" else 1))
    return out


def load_lighter_multi(paths: list[Path], market_ids: set[str]) -> dict[str, list[Event]]:
    out = {str(market_id): [] for market_id in market_ids}
    for path in paths:
        for header, payload in _jsonl_zst(path):
            if header.get("kind") != "frame":
                continue
            channel = str(payload.get("channel", ""))
            market_id = channel.rsplit(":", 1)[-1] if ":" in channel else ""
            if market_id not in out:
                continue
            ts = int(header["t_ns"])
            if channel.startswith("ticker:"):
                ticker = payload.get("ticker") or {}
                if "a" in ticker and "b" in ticker:
                    out[market_id].append(Event(
                        ts, "book", "lighter", market_id,
                        float(ticker["b"]["price"]), float(ticker["a"]["price"]),
                        float(ticker["b"].get("size", 0)), float(ticker["a"].get("size", 0)),
                    ))
            elif channel.startswith("order_book:"):
                # Current Lighter recorder frames use order_book snapshots;
                # older frames used ticker. Both provide a valid top of book.
                order_book = payload.get("order_book") or {}
                bids = order_book.get("bids") or []
                asks = order_book.get("asks") or []
                if bids and asks:
                    out[market_id].append(Event(
                        ts, "book", "lighter", market_id,
                        float(bids[0]["price"]), float(asks[0]["price"]),
                        float(bids[0].get("size", 0)), float(asks[0].get("size", 0)),
                    ))
            elif channel.startswith("trade:"):
                for trade in payload.get("trades") or []:
                    # If the maker is the ask, the taker bought; otherwise sold.
                    side = "buy" if trade.get("is_maker_ask") else "sell"
                    out[market_id].append(Event(
                        ts, "trade", "lighter", market_id,
                        price=float(trade["price"]), qty=float(trade["size"]),
                        aggressor=side,
                    ))
    for market_id in out:
        out[market_id].sort(key=lambda e: (e.ts_ns, 0 if e.kind == "book" else 1))
    return out


class StreamingMarketMaker(MarketMaker):
    """MarketMaker with bounded segment processing and cumulative metrics."""

    def __init__(self, cfg: InstrumentConfig, variant: str, *, sample_seconds: int = 10, **kwargs):
        super().__init__(cfg, variant, **kwargs)
        self.sample_ns = sample_seconds * 1_000_000_000
        self.next_sample_ns: int | None = None
        self.current_mid: float | None = None
        self.start_ns: int | None = None
        self.end_ns: int | None = None
        self.event_count = 0
        self.book_count = 0
        self.trade_count = 0
        self.fill_count = 0
        self.filled_qty = 0.0
        self.fees_total = 0.0
        self.max_inventory_seen = 0.0
        self.equity_peak = 0.0
        self.max_drawdown_seen = 0.0
        self.last_curve_rows: list[dict] = []

    def process_segment(self, events: list[Event]) -> tuple[pd.DataFrame, pd.DataFrame]:
        if not events:
            return pd.DataFrame(), pd.DataFrame()
        self.last_curve_rows = []
        fill_start = len(self.fills)
        segment_rows: list[dict] = []
        for event in events:
            self.event_count += 1
            self.end_ns = event.ts_ns
            if self.start_ns is None:
                self.start_ns = event.ts_ns
            if event.kind == "book":
                self.book_count += 1
                self.book = event
                self.current_mid = (event.bid + event.ask) / 2
                if self.next_sample_ns is None:
                    self.next_sample_ns = event.ts_ns
                if self._last_quote_ns is None or event.ts_ns - self._last_quote_ns >= self.refresh_ns:
                    self.orders = [
                        o for o in self.orders
                        if o.remaining > 1e-12 and (o.cancel_ns is None or o.cancel_ns > event.ts_ns)
                    ]
                    self._place_quote(event.ts_ns)
            else:
                self.trade_count += 1
                self._fill_trade(event)
            if self.current_mid is None:
                continue
            equity = self.cash + self.inventory * self.current_mid
            self.max_inventory_seen = max(self.max_inventory_seen, abs(self.inventory))
            self.equity_peak = max(self.equity_peak, equity)
            self.max_drawdown_seen = min(self.max_drawdown_seen, equity - self.equity_peak)
            row = {
                "ts_ns": event.ts_ns,
                "mid": self.current_mid,
                "inventory": self.inventory,
                "cash": self.cash,
                "equity": equity,
                "pnl": equity,
                "drawdown": equity - self.equity_peak,
            }
            segment_rows.append(row)
            if self.next_sample_ns is None or event.ts_ns >= self.next_sample_ns:
                self.last_curve_rows.append(row.copy())
                self.next_sample_ns = event.ts_ns + self.sample_ns
        fills = pd.DataFrame([asdict(f) for f in self.fills[fill_start:]])
        if not fills.empty:
            self.fill_count += len(fills)
            self.filled_qty += float(fills["qty"].sum())
            self.fees_total += float(fills["fee"].sum())
        self.fills.clear()
        return pd.DataFrame(segment_rows), fills

    def summary(self) -> dict:
        if self.start_ns is None or self.end_ns is None or self.current_mid is None:
            raise ValueError(f"no valid book events for {self.cfg.name}")
        final_equity = self.cash + self.inventory * self.current_mid
        duration_hours = (self.end_ns - self.start_ns) / 3.6e12
        warnings: list[str] = []
        if duration_hours < 24:
            warnings.append("duration_under_24h")
        if self.fill_count < 20:
            warnings.append("low_fill_count")
        if self.fill_count == 0:
            warnings.append("no_fills")
        return {
            "instrument": self.cfg.name,
            "venue": self.cfg.venue,
            "symbol": self.cfg.source_symbol,
            "variant": self.variant,
            "events": self.event_count,
            "books": self.book_count,
            "trades": self.trade_count,
            "start": dt.datetime.fromtimestamp(self.start_ns / 1e9, dt.timezone.utc).isoformat(),
            "end": dt.datetime.fromtimestamp(self.end_ns / 1e9, dt.timezone.utc).isoformat(),
            "duration_hours": duration_hours,
            "fills": self.fill_count,
            "filled_qty": self.filled_qty,
            "fees": self.fees_total,
            "final_pnl": final_equity,
            "max_drawdown": self.max_drawdown_seen,
            "max_inventory": self.max_inventory_seen,
            "rejects": self.rejects,
            "warnings": warnings,
            "assumptions": {
                "refresh_ms": self.refresh_ns // 1_000_000,
                "quote_latency_ms": self.quote_latency_ns // 1_000_000,
                "cancel_latency_ms": self.cancel_latency_ns // 1_000_000,
                "queue_ahead_fraction": self.queue_ahead_fraction,
                "maker_fee_bps": self.maker_fee_bps,
                "variant_A_levels": self.levels,
                "source_depth": "Hyperliquid BBO/trades and Lighter order_book/trades; Hyperliquid L2 diffs not reconstructed",
            },
        }


def _write_append(path: Path, frame: pd.DataFrame, columns: list[str]) -> None:
    if frame.empty:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(path, mode="a", header=not path.exists(), index=False, columns=columns)


def _safe_name(name: str) -> str:
    return name.lower().replace(" ", "_").replace(":", "_")


def run_archive(data_dir: Path, output_dir: Path, *, max_hours: int | None = None,
                sample_seconds: int = 10, lighter_maker_fee_bps: float = 0.0,
                lighter_half_spread_bps: float = 1.0,
                lighter_level_spacing_bps: float = 2.0,
                lighter_refresh_ms: int = 2_000,
                lighter_quote_latency_ms: int = 0,
                lighter_cancel_latency_ms: int = 300) -> pd.DataFrame:
    partitions = sorted(data_dir.glob("date=*/hour=*"), key=lambda p: p.as_posix())
    if max_hours is not None:
        partitions = partitions[:max_hours]
    if not partitions:
        raise FileNotFoundError(f"no date/hour partitions under {data_dir}")
    output_dir.mkdir(parents=True, exist_ok=True)
    for old in output_dir.glob("fills/*.csv"):
        old.unlink()
    for old in output_dir.glob("curves/*.csv"):
        old.unlink()

    makers = {}
    for cfg in DEFAULT_INSTRUMENTS:
        venue_kwargs = {}
        if cfg.venue == "lighter":
            venue_kwargs = {
                "maker_fee_bps": lighter_maker_fee_bps,
                "base_half_spread_bps": lighter_half_spread_bps,
                "level_spacing_bps": lighter_level_spacing_bps,
                "refresh_ms": lighter_refresh_ms,
                "quote_latency_ms": lighter_quote_latency_ms,
                "cancel_latency_ms": lighter_cancel_latency_ms,
            }
        for variant in ("A", "B"):
            makers[(cfg.name, variant)] = StreamingMarketMaker(
                cfg, variant, sample_seconds=sample_seconds, **venue_kwargs
            )
    cfg_by_name = {cfg.name: cfg for cfg in DEFAULT_INSTRUMENTS}
    symbols = {cfg.source_symbol for cfg in DEFAULT_INSTRUMENTS if cfg.venue == "hyperliquid"}
    market_ids = {cfg.source_symbol for cfg in DEFAULT_INSTRUMENTS if cfg.venue == "lighter"}
    hourly: list[dict] = []

    for i, partition in enumerate(partitions, 1):
        print(f"[{i}/{len(partitions)}] {partition}", flush=True)
        hl = load_hyperliquid_multi(_partition_paths(partition, "hyperliquid"), symbols)
        li = load_lighter_multi(_partition_paths(partition, "lighter"), market_ids)
        data_by_name = {
            "NVDA-HL": hl.get("xyz:NVDA", []),
            "SP500-HL": hl.get("xyz:SP500", []),
            "XYZ100-HL": hl.get("xyz:XYZ100", []),
            "US100-Lighter": li.get("181", []),
        }
        date_hour = partition.relative_to(data_dir).as_posix().replace("/", "_")
        for name, cfg in cfg_by_name.items():
            events = data_by_name[name]
            for variant in ("A", "B"):
                maker = makers[(name, variant)]
                before = maker.fill_count
                equity, fills = maker.process_segment(events)
                curve_segment = pd.DataFrame(maker.last_curve_rows)
                if not curve_segment.empty:
                    _write_append(
                        output_dir / "curves" / f"{_safe_name(name)}_v{variant}_curve.csv",
                        curve_segment,
                        ["ts_ns", "mid", "inventory", "cash", "equity", "pnl", "drawdown"],
                    )
                if not fills.empty:
                    _write_append(
                        output_dir / "fills" / f"{_safe_name(name)}_v{variant}_fills.csv",
                        fills,
                        ["ts_ns", "order_id", "side", "price", "qty", "fee"],
                    )
                hourly.append({
                    "partition": date_hour,
                    "instrument": name,
                    "variant": variant,
                    "events": len(events),
                    "books": sum(e.kind == "book" for e in events),
                    "trades": sum(e.kind == "trade" for e in events),
                    "fills": maker.fill_count - before,
                    "filled_qty": float(fills["qty"].sum()) if not fills.empty else 0.0,
                    "final_pnl": float(equity["pnl"].iloc[-1]) if not equity.empty else None,
                    "max_inventory": float(equity["inventory"].abs().max()) if not equity.empty else None,
                })
        print("  " + ", ".join(
            f"{name}: {len(data_by_name[name])} events" for name in data_by_name
        ), flush=True)

    summaries = [maker.summary() for maker in makers.values()]
    summary_df = pd.DataFrame(summaries)
    # Portfolio curves are built from the sampled end-of-partition state. The
    # per-instrument curves are kept separate in the same output directory.
    portfolio_rows = []
    for variant in ("A", "B"):
        frames = []
        for cfg in DEFAULT_INSTRUMENTS:
            path = output_dir / "curves" / f"{_safe_name(cfg.name)}_v{variant}_curve.csv"
            if path.exists():
                frame = pd.read_csv(path)
                frame = frame[["ts_ns", "equity", "inventory"]].rename(
                    columns={"equity": f"equity_{cfg.name}", "inventory": f"inventory_{cfg.name}"}
                ).set_index("ts_ns")
                frames.append(frame)
        if not frames:
            continue
        portfolio = pd.concat(frames, axis=1).sort_index().ffill().fillna(0.0)
        equity_cols = [c for c in portfolio.columns if c.startswith("equity_")]
        inv_cols = [c for c in portfolio.columns if c.startswith("inventory_")]
        portfolio["equity"] = portfolio[equity_cols].sum(axis=1)
        portfolio["inventory"] = portfolio[inv_cols].sum(axis=1)
        portfolio["pnl"] = portfolio["equity"]
        portfolio["drawdown"] = portfolio["equity"] - portfolio["equity"].cummax()
        portfolio = portfolio.reset_index()
        portfolio.to_csv(output_dir / f"portfolio_v{variant}_curve.csv", index=False)
        portfolio_rows.append({
            "instrument": "PORTFOLIO",
            "venue": "multi",
            "symbol": "NVDA,SP500,XYZ100,US100",
            "variant": variant,
            "events": len(portfolio),
            "books": None,
            "trades": None,
            "start": dt.datetime.fromtimestamp(int(portfolio["ts_ns"].iloc[0]) / 1e9, dt.timezone.utc).isoformat(),
            "end": dt.datetime.fromtimestamp(int(portfolio["ts_ns"].iloc[-1]) / 1e9, dt.timezone.utc).isoformat(),
            "duration_hours": (int(portfolio["ts_ns"].iloc[-1]) - int(portfolio["ts_ns"].iloc[0])) / 3.6e12,
            "fills": int(summary_df.loc[summary_df["variant"] == variant, "fills"].sum()),
            "filled_qty": None,
            "fees": float(summary_df.loc[summary_df["variant"] == variant, "fees"].sum()),
            "final_pnl": float(portfolio["pnl"].iloc[-1]),
            "max_drawdown": float(portfolio["drawdown"].min()),
            "max_inventory": float(portfolio["inventory"].abs().max()),
            "rejects": int(summary_df.loc[summary_df["variant"] == variant, "rejects"].sum()),
            "warnings": ["portfolio_marked_from_10s_samples"],
            "assumptions": {"portfolio_marking": "sum of separate instrument books"},
        })
    if portfolio_rows:
        summary_df = pd.concat([summary_df, pd.DataFrame(portfolio_rows)], ignore_index=True)
    hourly_df = pd.DataFrame(hourly)
    hourly_df.to_csv(output_dir / "hourly_metrics.csv", index=False)
    # Convert cumulative end-of-hour equity into daily PnL deltas so a single
    # regime or venue can be inspected without mistaking a cumulative mark for
    # an independent daily return.
    daily_source = hourly_df.copy()
    daily_source["date"] = daily_source["partition"].str.extract(r"date=([^_]+)")
    daily_source = daily_source.sort_values(["instrument", "variant", "partition"])
    daily_source["prior_pnl"] = daily_source.groupby(["instrument", "variant"])["final_pnl"].shift(1).fillna(0.0)
    daily_source["pnl_delta"] = daily_source["final_pnl"].fillna(0.0) - daily_source["prior_pnl"]
    daily_df = (daily_source.groupby(["date", "instrument", "variant"], as_index=False)
                .agg(events=("events", "sum"), books=("books", "sum"), trades=("trades", "sum"),
                     fills=("fills", "sum"), filled_qty=("filled_qty", "sum"), pnl=("pnl_delta", "sum"),
                     max_inventory=("max_inventory", "max"), end_pnl=("final_pnl", "last")))
    daily_df.to_csv(output_dir / "daily_metrics.csv", index=False)
    summary_df.to_csv(output_dir / "summary.csv", index=False)
    summary_df.to_json(output_dir / "summary.json", orient="records", indent=2)

    # Compact visual output from the sampled curves.
    for cfg in DEFAULT_INSTRUMENTS:
        fig, axes = plt.subplots(2, 1, figsize=(13, 8), sharex=True)
        for variant in ("A", "B"):
            path = output_dir / "curves" / f"{_safe_name(cfg.name)}_v{variant}_curve.csv"
            if not path.exists():
                continue
            curve = pd.read_csv(path)
            x = pd.to_datetime(curve["ts_ns"], unit="ns", utc=True)
            axes[0].plot(x, curve["pnl"], label=f"Version {variant}", linewidth=1.0)
            axes[1].plot(x, curve["inventory"], label=f"Version {variant}", linewidth=1.0)
        axes[0].set_title(f"{cfg.name}: full A2 archive PnL")
        axes[1].set_title(f"{cfg.name}: inventory")
        axes[0].set_ylabel("PnL")
        axes[1].set_ylabel("Contracts")
        axes[1].set_xlabel("UTC")
        for ax in axes:
            ax.grid(alpha=0.25)
            ax.legend()
        fig.tight_layout()
        fig.savefig(output_dir / f"{_safe_name(cfg.name)}_comparison.png", dpi=150)
        plt.close(fig)
    for variant in ("A", "B"):
        path = output_dir / f"portfolio_v{variant}_curve.csv"
        if not path.exists():
            continue
        curve = pd.read_csv(path)
        fig, axes = plt.subplots(2, 1, figsize=(13, 8), sharex=True)
        x = pd.to_datetime(curve["ts_ns"], unit="ns", utc=True)
        axes[0].plot(x, curve["pnl"], linewidth=1.0, label=f"Version {variant}")
        axes[1].plot(x, curve["inventory"], linewidth=1.0, label=f"Version {variant}")
        axes[0].set_title(f"Portfolio full A2 archive PnL — Version {variant}")
        axes[1].set_title("Portfolio inventory")
        for ax in axes:
            ax.grid(alpha=0.25)
            ax.legend()
        fig.tight_layout()
        fig.savefig(output_dir / f"portfolio_v{variant}_curve.png", dpi=150)
        plt.close(fig)

    report = [
        "# Full A2 archive market-making backtest",
        "",
        f"Partitions processed: **{len(partitions)}** ({partitions[0].parent.name}/{partitions[0].name} through {partitions[-1].parent.name}/{partitions[-1].name}).",
        "",
        "This run uses Hyperliquid BBO plus trades and Lighter order_book plus trades. Lighter is modeled with the Standard-account policy (0 maker fee, 0 ms maker latency, 300 ms cancel/modify latency, and a 2-second quote refresh to stay below the 40 transaction requests/minute limit). The archive's Hyperliquid L2 snapshots/diffs are present but are not reconstructed in this baseline, so queue-ahead remains a visible-top-of-book approximation.",
        "",
        "Each one-hour partition is parsed and discarded after the stateful engine processes it. Version A is the three-level ladder; Version B is the single inventory-skewed pair.",
        "",
        "See `summary.csv` for final metrics, `daily_metrics.csv` and `hourly_metrics.csv` for regime-by-regime results, `fills/` for fills, `curves/` for sampled equity/inventory, and the PNG files for separate instrument/portfolio plots.",
    ]
    (output_dir / "README.md").write_text("\n".join(report), encoding="utf-8")
    return summary_df


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--max-hours", type=int, default=None)
    parser.add_argument("--sample-seconds", type=int, default=10)
    parser.add_argument("--lighter-maker-fee-bps", type=float, default=0.0)
    parser.add_argument("--lighter-half-spread-bps", type=float, default=1.0)
    parser.add_argument("--lighter-level-spacing-bps", type=float, default=2.0)
    parser.add_argument("--lighter-refresh-ms", type=int, default=2_000)
    parser.add_argument("--lighter-quote-latency-ms", type=int, default=0)
    parser.add_argument("--lighter-cancel-latency-ms", type=int, default=300)
    args = parser.parse_args()
    summary = run_archive(
        args.data_dir, args.output_dir, max_hours=args.max_hours,
        sample_seconds=args.sample_seconds,
        lighter_maker_fee_bps=args.lighter_maker_fee_bps,
        lighter_half_spread_bps=args.lighter_half_spread_bps,
        lighter_level_spacing_bps=args.lighter_level_spacing_bps,
        lighter_refresh_ms=args.lighter_refresh_ms,
        lighter_quote_latency_ms=args.lighter_quote_latency_ms,
        lighter_cancel_latency_ms=args.lighter_cancel_latency_ms,
    )
    print("\nSummary:")
    print(summary[["instrument", "variant", "events", "fills", "filled_qty", "fees", "final_pnl", "max_drawdown"]].to_string(index=False))


if __name__ == "__main__":
    main()
