#!/usr/bin/env python3
"""Plot realized pair PnL, inventory, and price from a stock-MM journal.

The journal contains executions and quote intents, but not a complete BBO
time series. Without --mark-csv, the price panel therefore uses the latest
execution price as a carried-forward mark. Supply a CSV with timestamp_us (or
timestamp) and price columns for a true market mark.

Example:
    python scripts/plot_inventory_pnl.py data/account.jsonl \
        --start 2026-12-05T11:48:52+08:00 \
        --x-axis trade --output inventory_pnl_trade.png

    python scripts/plot_inventory_pnl.py data/account.jsonl \
        --start 2026-12-05T11:48:52+08:00 \
        --x-axis time --max-points 2000 --output inventory_pnl_time.png
"""

from __future__ import annotations

import argparse
import csv
import json
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Iterable


ZERO = Decimal("0")
EPSILON = Decimal("1e-12")


@dataclass
class Pair:
    pair_id: int
    created_us: int
    target: Decimal
    spread_ticks: int
    bid_qty: Decimal = ZERO
    ask_qty: Decimal = ZERO
    bid_notional: Decimal = ZERO
    ask_notional: Decimal = ZERO
    bid_fee: Decimal = ZERO
    ask_fee: Decimal = ZERO

    def complete(self) -> bool:
        return abs(self.bid_qty - self.target) <= EPSILON and abs(self.ask_qty - self.target) <= EPSILON

    def exposure(self) -> Decimal:
        return self.bid_qty - self.ask_qty

    def realized_pnl(self) -> Decimal:
        return self.ask_notional - self.bid_notional - self.bid_fee - self.ask_fee


@dataclass
class Point:
    timestamp_us: int
    price: Decimal | None
    inventory: Decimal
    realized_pnl: Decimal
    pair_id: int | None = None


def decimal(value: object) -> Decimal:
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as error:
        raise ValueError(f"invalid decimal value: {value!r}") from error


def parse_timestamp(value: str) -> int:
    text = value.strip()
    if text.isdigit():
        number = int(text)
        return number if number > 10**14 else number * 1_000_000
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1_000_000)


def load_mark_csv(path: Path) -> list[tuple[int, Decimal]]:
    rows: list[tuple[int, Decimal]] = []
    with path.open(newline="", encoding="utf-8-sig") as handle:
        for row in csv.DictReader(handle):
            raw_time = row.get("timestamp_us") or row.get("timestamp") or row.get("time")
            raw_price = row.get("price") or row.get("mid") or row.get("mark")
            if not raw_time or not raw_price:
                raise ValueError("mark CSV needs timestamp_us (or timestamp/time) and price (or mid/mark) columns")
            rows.append((parse_timestamp(raw_time), decimal(raw_price)))
    return sorted(rows)


def iter_events(path: Path) -> Iterable[dict]:
    with path.open(encoding="utf-8-sig") as handle:
        for line_number, line in enumerate(handle, 1):
            if not line.strip():
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(f"invalid JSON at {path}:{line_number}") from error


def build_series(path: Path, start_us: int | None) -> tuple[list[Point], dict[str, object]]:
    pairs: dict[int, Pair] = {}
    orders: dict[int, tuple[int, str]] = {}
    seen_fills: set[tuple[str, str, str]] = set()
    points: list[Point] = []
    cumulative_pnl = ZERO
    latest_price: Decimal | None = None
    inventory = ZERO
    completed_ids: set[int] = set()
    planned_orders = 0
    filled_orders: set[int] = set()

    for event in iter_events(path):
        if "PairCreated" in event:
            item = event["PairCreated"]
            created_us = int(item["timestamp_us"])
            if start_us is not None and created_us < start_us:
                continue
            pair_id = int(item["id"])
            pairs[pair_id] = Pair(
                pair_id=pair_id,
                created_us=created_us,
                target=decimal(item["quantity"]),
                spread_ticks=int(item.get("spread_bps", 0)),
            )
            continue

        if "OrderPlanned" in event:
            item = event["OrderPlanned"]
            pair_id = int(item["pair_id"])
            if pair_id in pairs:
                orders[int(item["client_id"])] = (pair_id, item["side"])
                planned_orders += 1
            continue

        if "Fill" not in event:
            continue
        item = event["Fill"]
        client_id = item.get("client_id")
        if client_id is None or int(client_id) not in orders:
            continue
        client_id = int(client_id)
        pair_id, side = orders[client_id]
        execution_key = (str(item["instrument"]), str(item["execution_id"]), side)
        if execution_key in seen_fills:
            continue
        seen_fills.add(execution_key)
        pair = pairs[pair_id]
        quantity = decimal(item["quantity"])
        price = decimal(item["price"])
        fee = decimal(item.get("fee_quote", 0))
        notional = quantity * price
        latest_price = price
        if side == "Bid":
            pair.bid_qty += quantity
            pair.bid_notional += notional
            pair.bid_fee += fee
            inventory += quantity
        else:
            pair.ask_qty += quantity
            pair.ask_notional += notional
            pair.ask_fee += fee
            inventory -= quantity
        filled_orders.add(client_id)

        if pair.complete() and pair_id not in completed_ids:
            completed_ids.add(pair_id)
            cumulative_pnl += pair.realized_pnl()
        points.append(Point(int(item["timestamp_us"]), latest_price, inventory, cumulative_pnl, pair_id))

    completed = [pairs[pair_id] for pair_id in completed_ids]
    summary = {
        "pairs_created": len(pairs),
        "completed_pairs": len(completed),
        "bid_filled_pairs": sum(abs(pair.bid_qty - pair.target) <= EPSILON for pair in pairs.values()),
        "ask_filled_pairs": sum(abs(pair.ask_qty - pair.target) <= EPSILON for pair in pairs.values()),
        "planned_orders": planned_orders,
        "filled_orders": len(filled_orders),
        "realized_pnl": str(cumulative_pnl),
        "inventory": str(inventory),
    }
    return points, summary


def apply_marks(points: list[Point], marks: list[tuple[int, Decimal]] | None) -> list[Point]:
    if not marks:
        return points
    result: list[Point] = []
    mark_index = 0
    current: Decimal | None = None
    for point in points:
        while mark_index < len(marks) and marks[mark_index][0] <= point.timestamp_us:
            current = marks[mark_index][1]
            mark_index += 1
        result.append(Point(point.timestamp_us, current, point.inventory, point.realized_pnl, point.pair_id))
    return result


def compress_points(points: list[Point], max_points: int) -> list[Point]:
    """Keep the last state in each bucket while preserving the endpoints."""
    if max_points < 2 or len(points) <= max_points:
        return points
    bucket_count = max_points
    result: list[Point] = []
    for bucket in range(bucket_count):
        start = bucket * len(points) // bucket_count
        end = (bucket + 1) * len(points) // bucket_count
        if end > start:
            result.append(points[end - 1])
    return result


def plot(points: list[Point], output: Path, title: str, x_axis: str, max_points: int) -> None:
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt

    visible = compress_points([point for point in points if point.price is not None], max_points)
    if not visible:
        raise ValueError("no price points available; provide --mark-csv or ensure the journal has fills")
    times = [datetime.fromtimestamp(point.timestamp_us / 1_000_000, tz=timezone.utc).astimezone() for point in visible]
    x_values = list(range(1, len(visible) + 1)) if x_axis == "trade" else times
    prices = [float(point.price) for point in visible]
    inventories = [float(point.inventory) for point in visible]
    pnls = [float(point.realized_pnl) for point in visible]

    # The first two panels use time on the x-axis. The scatter panel uses
    # price on the x-axis, so it must have an independent x-axis.
    fig, axes = plt.subplots(3, 1, figsize=(14, 11), constrained_layout=True)
    fig.suptitle(title)

    axes[0].plot(x_values, pnls, color="seagreen", linewidth=1.8)
    axes[0].axhline(0, color="black", linewidth=0.7, alpha=0.5)
    axes[0].set_ylabel("Realized PnL")
    axes[0].grid(alpha=0.25)

    price_axis = axes[1]
    inventory_axis = price_axis.twinx()
    price_axis.plot(x_values, prices, color="steelblue", linewidth=1.5, label="mark price")
    inventory_axis.step(x_values, inventories, where="post", color="darkorange", linewidth=1.4, label="inventory")
    price_axis.set_ylabel("Price", color="steelblue")
    inventory_axis.set_ylabel("Inventory (base units)", color="darkorange")
    price_axis.grid(alpha=0.25)

    scatter = axes[2].scatter(prices, inventories, c=range(len(visible)), cmap="viridis", s=18)
    axes[2].axhline(0, color="black", linewidth=0.7, alpha=0.5)
    axes[2].set_xlabel("Mark price")
    axes[2].set_ylabel("Inventory (base units)")
    axes[2].set_title("Inventory versus price; color progresses through time")
    axes[2].grid(alpha=0.25)
    fig.colorbar(scatter, ax=axes[2], label="event order")

    if x_axis == "time":
        axes[0].xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
        axes[1].xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
        axes[1].set_xlabel("Time")
    else:
        axes[1].set_xlabel("Trade / fill number")
    output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output, dpi=150)
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("journal", type=Path)
    parser.add_argument("--start", help="ISO-8601 timestamp or epoch timestamp; filter by PairCreated time")
    parser.add_argument("--mark-csv", type=Path, help="CSV with timestamp_us/timestamp and price/mid columns")
    parser.add_argument("--output", type=Path, default=Path("inventory_pnl.png"))
    parser.add_argument("--summary-json", type=Path)
    parser.add_argument("--x-axis", choices=("trade", "time"), default="trade")
    parser.add_argument("--max-points", type=int, default=2000, help="maximum points plotted; time/trade data is bucketed when larger")
    args = parser.parse_args()

    start_us = parse_timestamp(args.start) if args.start else None
    points, summary = build_series(args.journal, start_us)
    marks = load_mark_csv(args.mark_csv) if args.mark_csv else None
    points = apply_marks(points, marks)
    plot(points, args.output, "Lighter stock MM: realized PnL, inventory, and price", args.x_axis, args.max_points)
    if args.summary_json:
        args.summary_json.parent.mkdir(parents=True, exist_ok=True)
        args.summary_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2))
    print(f"plot={args.output}")


if __name__ == "__main__":
    main()
