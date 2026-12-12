"""Stateful full-archive replay for the two campaign variants.

The one-hour campaign runner loads a complete event list. This runner keeps
the same CampaignBacktester state across one-hour archive partitions and only
stores sampled equity rows, so the A/B tau comparison can cover the full
recorder archive without retaining all raw events in memory.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
from dataclasses import asdict, replace
from pathlib import Path

import pandas as pd
import zstandard as zstd

from campaign_backtest import AvellanedaStoikovConfig, CampaignBacktester, CampaignConfig, SizeMode
from event_backtest import Event
from full_archive_backtest import _partition_paths


Q = 0.01
DEFAULT_MAX_INVENTORY_Q = 1000


class LighterBookState:
    """Reconstruct a Lighter order_book stream from nonce-based updates."""

    def __init__(self) -> None:
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.nonce: int | None = None
        self.initialized = False

    def apply(self, order_book: dict) -> tuple[float, float, float, float] | None:
        begin = int(order_book.get("begin_nonce", 0) or 0)
        nonce = int(order_book.get("nonce", 0) or 0)
        if begin == 0:
            self.bids.clear()
            self.asks.clear()
            self.initialized = True
        elif not self.initialized or self.nonce is None or begin != self.nonce:
            # A missed update invalidates the local book. Wait for the next
            # snapshot instead of treating a delta as a complete BBO.
            self.bids.clear()
            self.asks.clear()
            self.nonce = None
            self.initialized = False
            return None
        for side, book in (("bids", self.bids), ("asks", self.asks)):
            for level in order_book.get(side, []) or []:
                price = float(level["price"])
                size = float(level["size"])
                if size <= 0:
                    book.pop(price, None)
                else:
                    book[price] = size
        self.nonce = nonce
        if not self.bids or not self.asks:
            return None
        bid = max(self.bids)
        ask = min(self.asks)
        return bid, ask, self.bids[bid], self.asks[ask]


def load_lighter_multi_tolerant(
    paths: list[Path],
    market_ids: set[str],
    book_states: dict[str, LighterBookState],
) -> tuple[dict[str, list], int]:
    """Load Lighter frames while counting malformed JSON records.

    A few late archive partitions contain truncated JSON payloads. One bad
    frame should not discard the rest of the hour, but the count is returned
    and reported so the comparison remains auditable.
    """
    out = {str(market_id): [] for market_id in market_ids}
    malformed = 0
    for path in paths:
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
                    try:
                        header_raw, payload_raw = line.split(b"\t", 1)
                        header, payload = json.loads(header_raw), json.loads(payload_raw)
                    except (ValueError, json.JSONDecodeError):
                        malformed += 1
                        continue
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
                            out[market_id].append(Event(ts, "book", "lighter", market_id,
                                                        float(ticker["b"]["price"]), float(ticker["a"]["price"]),
                                                        float(ticker["b"].get("size", 0)), float(ticker["a"].get("size", 0))))
                    elif channel.startswith("order_book:"):
                        order_book = payload.get("order_book") or {}
                        bbo = book_states[market_id].apply(order_book)
                        if bbo is not None:
                            bid, ask, bid_size, ask_size = bbo
                            out[market_id].append(Event(ts, "book", "lighter", market_id,
                                                        bid, ask, bid_size, ask_size))
                    elif channel.startswith("trade:"):
                        for trade in payload.get("trades") or []:
                            side = "buy" if trade.get("is_maker_ask") else "sell"
                            out[market_id].append(Event(ts, "trade", "lighter", market_id,
                                                        price=float(trade["price"]), qty=float(trade["size"]),
                                                        aggressor=side))
            if buf.strip():
                try:
                    header_raw, payload_raw = buf.split(b"\t", 1)
                    header, payload = json.loads(header_raw), json.loads(payload_raw)
                except (ValueError, json.JSONDecodeError):
                    malformed += 1
                    continue
                if header.get("kind") == "frame":
                    channel = str(payload.get("channel", ""))
                    market_id = channel.rsplit(":", 1)[-1] if ":" in channel else ""
                    if market_id in out and channel.startswith("trade:"):
                        for trade in payload.get("trades") or []:
                            out[market_id].append(Event(int(header["t_ns"]), "trade", "lighter", market_id,
                                                        price=float(trade["price"]), qty=float(trade["size"]),
                                                        aggressor="buy" if trade.get("is_maker_ask") else "sell"))
    for market_id in out:
        out[market_id].sort(key=lambda e: (e.ts_ns, 0 if e.kind == "book" else 1))
    return out, malformed


class StreamingCampaign:
    def __init__(self, config: CampaignConfig, sample_seconds: int = 10):
        self.engine = CampaignBacktester(config)
        self.sample_ns = max(1, sample_seconds) * 1_000_000_000
        self.current_book = None
        self.next_sample_ns: int | None = None
        self.event_count = 0
        self.book_count = 0
        self.trade_count = 0
        self.max_abs_inventory_seen = 0.0
        self.peak_equity: float | None = None
        self.max_drawdown = 0.0
        self.last_equity: float | None = None
        self.last_mark_ns: int | None = None
        self.realized_pnl = 0.0
        self.realized_pairs: set[int] = set()
        self.pair_cashflows: dict[int, float] = {}
        self.fills_recorded = 0
        self.max_projected_inventory = 0.0
        self.last_quote_ts_ns: int | None = None

    def _record_completed_pairs(self) -> None:
        changed_pairs = set()
        for fill in self.engine.fills[self.fills_recorded:]:
            cashflow = fill.price * fill.qty * (1 if fill.side == "ask" else -1) - fill.fee
            self.pair_cashflows[fill.pair_id] = self.pair_cashflows.get(fill.pair_id, 0.0) + cashflow
            changed_pairs.add(fill.pair_id)
        self.fills_recorded = len(self.engine.fills)
        for pair_id in sorted(changed_pairs):
            pair = self.engine.pairs[pair_id]
            if pair.complete():
                cashflow = self.pair_cashflows.pop(pair_id)
                if pair.bid_quantity != pair.ask_quantity:
                    bid = self.engine.orders[pair.bid_id].price
                    ask = self.engine.orders[pair.ask_id].price
                    fee_fraction = self.engine.cfg.maker_fee_bps / 10_000
                    matched = min(pair.bid_filled, pair.ask_filled)
                    cashflow = matched * (ask - bid - (bid + ask) * fee_fraction)
                self.realized_pnl += cashflow
                self.realized_pairs.add(pair_id)

    def _mark(self, ts_ns: int, *, terminal: bool = False) -> None:
        if self.current_book is None:
            return
        mid = (self.current_book.bid + self.current_book.ask) / 2.0
        equity = self.engine.cash + self.engine.inventory * mid
        self.last_equity = equity
        self.last_mark_ns = ts_ns
        self.max_abs_inventory_seen = max(self.max_abs_inventory_seen, abs(self.engine.inventory))
        if self.peak_equity is None or equity > self.peak_equity:
            self.peak_equity = equity
        drawdown = equity - self.peak_equity
        self.max_drawdown = min(self.max_drawdown, drawdown)
        if self.next_sample_ns is None:
            self.next_sample_ns = ts_ns
        if terminal or ts_ns >= self.next_sample_ns:
            row = {
                "ts_ns": ts_ns,
                "mid": mid,
                "inventory": self.engine.inventory,
                "cash": self.engine.cash,
                "equity": equity,
                "active_orders": len(self.engine._active_orders()),
                "vol_buffer_ticks": self.engine._vol_buffer_ticks(mid),
                "pnl": equity,
                "realized_pnl": self.realized_pnl,
                "drawdown": drawdown,
            }
            if self.engine.equity and self.engine.equity[-1]["ts_ns"] == ts_ns:
                self.engine.equity[-1] = row
            else:
                self.engine.equity.append(row)
            self.next_sample_ns = ts_ns + self.sample_ns

    def process(self, events) -> None:
        for event in events:
            self.event_count += 1
            quotes_before = self.engine.quotes_created
            fills_before = len(self.engine.fills)
            if event.kind == "book":
                if event.bid is None or event.ask is None or event.bid <= 0 or event.ask <= 0:
                    continue
                self.book_count += 1
                self.current_book = event
                mid = (event.bid + event.ask) / 2.0
                self.engine._update_volatility(event.ts_ns, mid)
                self.engine._process_pending(event.ts_ns, event.bid, event.ask)
                if not self.engine.campaigns:
                    self.engine._create_campaign(event.ts_ns, event.bid, event.ask)
            elif event.kind == "trade":
                self.trade_count += 1
                self.engine._fill_trade(event)
                self.engine._detect_triggers(event.ts_ns)
                if len(self.engine.fills) != fills_before:
                    self._record_completed_pairs()
            if self.engine.quotes_created != quotes_before:
                self.last_quote_ts_ns = event.ts_ns
            if self.engine.quotes_created != quotes_before or len(self.engine.fills) != fills_before:
                pending_bid, pending_ask = self.engine._pending_exposure()
                self.max_projected_inventory = max(
                    self.max_projected_inventory,
                    self.engine.inventory + pending_bid,
                    -self.engine.inventory + pending_ask,
                )
            self._mark(event.ts_ns)

    def finalize(self) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
        if self.last_mark_ns is None or self.last_equity is None:
            raise ValueError("archive segment contained no usable book events")
        # Always retain the terminal state, even when the last event falls
        # before the next regular sampling boundary.
        self._mark(self.last_mark_ns, terminal=True)
        equity = pd.DataFrame(self.engine.equity)
        fills = pd.DataFrame([asdict(x) for x in self.engine.fills])
        summary = {
            "events": self.event_count,
            "books": self.book_count,
            "trades": self.trade_count,
            "start": int(equity["ts_ns"].iloc[0]),
            "end": int(equity["ts_ns"].iloc[-1]),
            "duration_hours": (int(equity["ts_ns"].iloc[-1]) - int(equity["ts_ns"].iloc[0])) / 3.6e12,
            "fills": len(fills),
            "filled_qty": float(fills["qty"].sum()) if not fills.empty else 0.0,
            "fees": float(fills["fee"].sum()) if not fills.empty else 0.0,
            "final_pnl": float(self.last_equity),
            "final_realized_pnl": float(self.realized_pnl),
            "max_drawdown": float(self.max_drawdown),
            "max_abs_inventory": float(self.max_abs_inventory_seen),
            "max_projected_inventory": self.max_projected_inventory,
            "ending_inventory": self.engine.inventory,
            "ending_live_orders": len(self.engine._active_orders()),
            "ending_pending_intents": len(self.engine.pending),
            "completed_pairs": len(self.realized_pairs),
            "last_fill_ts_ns": self.engine.fills[-1].ts_ns if self.engine.fills else None,
            "last_quote_ts_ns": self.last_quote_ts_ns,
            "campaigns_created": self.engine.campaigns_created,
            "campaign_triggers": self.engine.campaign_triggers,
            "quotes_created": self.engine.quotes_created,
            "rejected_campaigns": self.engine.rejected_campaigns,
            "rejected_pairs": self.engine.rejected_pairs,
            "risk_cancels": self.engine.risk_cancels,
            "parameters": asdict(self.engine.cfg),
        }
        return equity, fills, summary


def make_config(tau_max_sec: float, max_inventory_q: int = DEFAULT_MAX_INVENTORY_Q) -> CampaignConfig:
    max_inventory = max_inventory_q * Q
    return CampaignConfig(
        tick_size=1.0,
        order_size=Q,
        max_inventory=max_inventory,
        inventory_skew_scale=5 * Q,
        inventory_skew_max_ticks=2,
        tau_soft_inventory=max_inventory,
        tau_max_sec=tau_max_sec,
        tau_power=1.0,
        volatility_enabled=False,
        volatility_ewma_alpha=0.2,
        volatility_multiplier=2.0,
        volatility_max_buffer_ticks=10,
        maker_fee_bps=0.0,
    )


def run_archive(
    data_dir: Path, output_dir: Path, max_hours: int | None, sample_seconds: int,
    start_hour: dt.datetime | None = None, max_inventory_q: int = DEFAULT_MAX_INVENTORY_Q,
    tau_values: list[float] | None = None, compare_skew_at_cap_ticks: int | None = None,
    compare_no_skew: bool = False,
    compare_as: bool = False,
    compare_first_layer: bool = False,
    first_layer_offset_ticks: int = 0,
    compare_layers: list[tuple[int, ...]] | None = None,
    ascending_layer_sizes: bool = False,
    inventory_size_multiplier: float | None = None,
    size_modes: list[SizeMode] | None = None,
    layer_offsets: tuple[int, ...] | None = None,
    skew_at_cap_ticks: int | None = None,
    no_price_skew: bool = False,
    minimum_base_spread_ticks: int = 0,
) -> None:
    partitions = sorted(data_dir.glob("date=*/hour=*"), key=lambda p: p.as_posix())
    if start_hour is not None:
        first_partition = data_dir / f"date={start_hour:%Y-%m-%d}" / f"hour={start_hour:%H}"
        partitions = [partition for partition in partitions if partition >= first_partition]
    if max_hours is not None:
        partitions = partitions[:max_hours]
    if not partitions:
        raise FileNotFoundError(f"no date/hour partitions under {data_dir}")
    output_dir.mkdir(parents=True, exist_ok=True)
    configs = {
        "A_tau300": make_config(300.0, max_inventory_q),
        "B_tau0": make_config(0.0, max_inventory_q),
    }
    if tau_values is not None:
        configs = {f"tau{tau:g}": make_config(tau, max_inventory_q) for tau in tau_values}
    if layer_offsets is not None:
        configs = {name: replace(config, layer_offsets_ticks=layer_offsets) for name, config in configs.items()}
    if minimum_base_spread_ticks:
        configs = {
            name: replace(config, minimum_base_spread_ticks=minimum_base_spread_ticks)
            for name, config in configs.items()
        }
    if skew_at_cap_ticks is not None:
        configs = {
            name: replace(config, inventory_skew_at_cap_ticks=skew_at_cap_ticks)
            for name, config in configs.items()
        }
    if no_price_skew:
        configs = {
            name: replace(config, inventory_skew_max_ticks=0, inventory_skew_at_cap_ticks=None)
            for name, config in configs.items()
        }
    comparisons = {}
    if compare_skew_at_cap_ticks is not None:
        comparisons.update({
            f"{name}_skew{compare_skew_at_cap_ticks}": replace(
                config, inventory_skew_max_ticks=2, inventory_skew_at_cap_ticks=compare_skew_at_cap_ticks,
            )
            for name, config in configs.items()
        })
    if compare_no_skew:
        comparisons.update({
            f"{name}_skew0": replace(config, inventory_skew_max_ticks=0, inventory_skew_at_cap_ticks=None)
            for name, config in configs.items()
        })
    if compare_as:
        comparisons.update({
            f"{name}_as": replace(config, avellaneda_stoikov=AvellanedaStoikovConfig())
            for name, config in configs.items()
        })
    configs.update(comparisons)
    if compare_first_layer:
        configs.update({
            f"{name}_first_layer": replace(
                config, layer_offsets_ticks=(config.layer_offsets_ticks[0] + first_layer_offset_ticks,),
            )
            for name, config in configs.items()
        })
    if compare_layers is not None:
        configs.update({
            f"{name}_layers{'_'.join(map(str, layers))}": replace(config, layer_offsets_ticks=layers)
            for layers in compare_layers
            for name, config in configs.items()
        })
    if ascending_layer_sizes or inventory_size_multiplier is not None:
        configs = {
            name: replace(config, ascending_layer_sizes=ascending_layer_sizes,
                          inventory_size_multiplier=inventory_size_multiplier)
            for name, config in configs.items()
        }
    if size_modes:
        configs = {
            f"{name}_size_{mode}": replace(config, size_mode=mode)
            for mode in size_modes
            for name, config in configs.items()
        }
    runners = {name: StreamingCampaign(cfg, sample_seconds) for name, cfg in configs.items()}
    market_ids = {"181"}
    malformed_total = 0
    malformed_partitions: list[dict] = []
    book_states = {market_id: LighterBookState() for market_id in market_ids}
    for index, partition in enumerate(partitions, 1):
        paths = _partition_paths(partition, "lighter")
        loaded, malformed = load_lighter_multi_tolerant(paths, market_ids, book_states)
        events = loaded.get("181", [])
        malformed_total += malformed
        if malformed:
            malformed_partitions.append({"partition": partition.as_posix(), "malformed_records": malformed})
        for runner in runners.values():
            runner.process(events)
        suffix = f" malformed={malformed}" if malformed else ""
        print(f"[{index}/{len(partitions)}] {partition} events={len(events)}{suffix}", flush=True)

    rows = []
    for name, runner in runners.items():
        equity, fills, summary = runner.finalize()
        summary["variant"] = name
        summary["start"] = dt.datetime.fromtimestamp(summary["start"] / 1e9, dt.timezone.utc).isoformat()
        summary["end"] = dt.datetime.fromtimestamp(summary["end"] / 1e9, dt.timezone.utc).isoformat()
        out = output_dir / name
        out.mkdir(parents=True, exist_ok=True)
        equity.to_csv(out / "equity.csv", index=False)
        fills.to_csv(out / "fills.csv", index=False)
        if compare_first_layer or size_modes:
            pd.DataFrame(
                ((pair.pair_id, pair.offset_ticks, pair.bid_quantity, pair.ask_quantity)
                 for pair in runner.engine.pairs.values()),
                columns=["pair_id", "layer_offset_ticks", "bid_quantity", "ask_quantity"],
            ).to_csv(out / "pair_layers.csv", index=False)
        series = equity[["ts_ns", "mid", "inventory", "realized_pnl"]].rename(
            columns={"ts_ns": "timestamp_us", "realized_pnl": "pnl"}
        )
        series["timestamp_us"] = (series["timestamp_us"] // 1_000).astype("int64")
        series.to_json(out / "series.json", orient="records")
        (out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        rows.append(summary)
    summary_df = pd.DataFrame(rows)
    summary_df.to_csv(output_dir / "summary.csv", index=False)
    summary_df.to_json(output_dir / "summary.json", orient="records", indent=2)
    (output_dir / "data_quality.json").write_text(json.dumps({
        "partitions": len(partitions),
        "malformed_records_skipped": malformed_total,
        "malformed_partitions": malformed_partitions,
    }, indent=2), encoding="utf-8")
    (output_dir / "README.md").write_text(
        f"# {max_inventory_q}q campaign replay comparison\n\n"
        f"Partitions: {len(partitions)}; sample interval: {sample_seconds}s.\n\n"
        + "\n".join(
            f"- {name}: tau max {config.tau_max_sec:g}s, layers {config.layer_offsets_ticks}, "
            f"size mode {config.size_mode or 'default'}, " + (
                "Avellaneda–Stoikov pricing."
                if config.avellaneda_stoikov is not None else
                f"skew at cap {config.inventory_skew_at_cap_ticks or config.inventory_skew_max_ticks} ticks."
            )
            for name, config in configs.items()
        ) + "\n\n"
        "Tau scales linearly to the hard inventory limit. Volatility buffering is disabled.\n"
        f"Base leg sizing: {'1q, 2q, 3q, and so on by layer' if ascending_layer_sizes else '1q per layer'}.\n"
        + (f"Multiply new leg sizes by {inventory_size_multiplier:g} × remaining inventory fraction.\n"
           if inventory_size_multiplier is not None else "") +
        "Lighter order_book updates are reconstructed with begin_nonce/nonce before BBO extraction.\n\n"
        f"Malformed JSON records skipped: {malformed_total}. See `data_quality.json`.\n",
        encoding="utf-8",
    )
    print(summary_df[["variant", "events", "fills", "filled_qty", "final_pnl", "max_drawdown", "max_abs_inventory", "campaigns_created"]].to_string(index=False))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--start-hour", type=lambda value: dt.datetime.strptime(value, "%Y-%m-%dT%H"),
                        help="First archive hour in UTC as YYYY-MM-DDTHH")
    parser.add_argument("--max-hours", type=int, default=None)
    parser.add_argument("--sample-seconds", type=int, default=10)
    parser.add_argument("--max-inventory-q", type=int, default=DEFAULT_MAX_INVENTORY_Q,
                        help="Hard inventory limit and tau saturation point in order sizes.")
    parser.add_argument("--tau-max-sec", type=float, nargs="+",
                        help="Maximum campaign delays to replay in seconds. Defaults to 300 and 0.")
    parser.add_argument("--compare-skew-at-cap-ticks", type=int,
                        help="Add a run for each delay with skew rising to this value at the hard cap.")
    base_price_skew = parser.add_mutually_exclusive_group()
    base_price_skew.add_argument("--skew-at-cap-ticks", type=int,
                                 help="Use this inventory price skew at the hard cap for the base runs.")
    base_price_skew.add_argument("--no-price-skew", action="store_true",
                                 help="Disable inventory price skew for the base runs.")
    parser.add_argument("--compare-no-skew", action="store_true",
                        help="Add a run for each delay with inventory skew disabled.")
    parser.add_argument("--compare-as", action="store_true",
                        help="Add a run for each delay with Avellaneda–Stoikov quote pricing.")
    parser.add_argument("--compare-first-layer", action="store_true",
                        help="Compare each configuration with its first quote layer alone.")
    parser.add_argument("--first-layer-offset-ticks", type=int, default=0,
                        help="Extra ticks per side for the first-layer-only variants.")
    parser.add_argument("--compare-layers", type=int, nargs="+", action="append",
                        help="Add variants using these offsets in ticks per side. Repeat for more sets.")
    parser.add_argument("--layers", type=int, nargs="+",
                        help="Set the base layer offsets in ticks per side.")
    parser.add_argument("--minimum-base-spread-ticks", type=int, default=0,
                        help="Minimum total width of the BBO-based first pair before inventory skew and Vol.")
    parser.add_argument("--ascending-layer-sizes", action="store_true",
                        help="Size each layer at 1q, 2q, 3q, and so on per leg.")
    parser.add_argument("--inventory-size-multiplier", type=float,
                        help="Multiply new leg sizes by this factor times (1 - abs(inventory) / cap).")
    parser.add_argument("--size-modes", nargs="+", choices=("flat", "down", "up", "skew"),
                        help="Run fixed-base sizing modes with up to 10%% inventory-based adjustment.")
    args = parser.parse_args()
    if args.max_inventory_q < 1:
        parser.error("--max-inventory-q must be positive")
    if args.minimum_base_spread_ticks < 0:
        parser.error("--minimum-base-spread-ticks must be nonnegative")
    if args.tau_max_sec and any(not math.isfinite(tau) or tau < 0 for tau in args.tau_max_sec):
        parser.error("--tau-max-sec values must be finite and nonnegative")
    if args.compare_skew_at_cap_ticks is not None and args.compare_skew_at_cap_ticks < 2:
        parser.error("--compare-skew-at-cap-ticks must be at least the 2-tick baseline skew")
    if args.skew_at_cap_ticks is not None and args.skew_at_cap_ticks < 2:
        parser.error("--skew-at-cap-ticks must be at least the 2-tick baseline skew")
    if args.first_layer_offset_ticks < 0 or (args.first_layer_offset_ticks and not args.compare_first_layer):
        parser.error("--first-layer-offset-ticks must be nonnegative and requires --compare-first-layer")
    if args.inventory_size_multiplier is not None and (
        not math.isfinite(args.inventory_size_multiplier) or args.inventory_size_multiplier <= 0
    ):
        parser.error("--inventory-size-multiplier must be finite and positive")
    if args.size_modes and (args.ascending_layer_sizes or args.inventory_size_multiplier is not None):
        parser.error("--size-modes requires the fixed 1q base size on all layers")
    layer_sets = [tuple(offsets) for offsets in args.compare_layers] if args.compare_layers else None
    layer_offsets = tuple(args.layers) if args.layers else None
    for layers in ([layer_offsets] if layer_offsets is not None else []) + (layer_sets or []):
        if layers[0] < 0 or any(a >= b for a, b in zip(layers, layers[1:])):
            parser.error("layer offsets must be nonnegative and strictly increasing")
    run_archive(args.data_dir, args.output_dir, args.max_hours, args.sample_seconds,
                args.start_hour, args.max_inventory_q, args.tau_max_sec, args.compare_skew_at_cap_ticks,
                args.compare_no_skew, args.compare_as, args.compare_first_layer,
                args.first_layer_offset_ticks, layer_sets, args.ascending_layer_sizes,
                args.inventory_size_multiplier, args.size_modes, layer_offsets, args.skew_at_cap_ticks,
                args.no_price_skew, args.minimum_base_spread_ticks)


if __name__ == "__main__":
    main()
