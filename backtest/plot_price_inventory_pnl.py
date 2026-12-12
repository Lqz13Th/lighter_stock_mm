#!/usr/bin/env python3
"""Plot the full replay relationship between mid price, inventory and PnL.

The input series comes from replays of the recorded Lighter book and trades.
The full DataFrame is used for statistics and the display can be downsampled.
With equity and fills CSVs, the chart marks the remaining FIFO lots at mid
and retains completed-pair PnL for strategy analysis.
Replay plots use the saved inventory cap to normalize both inventory axes.
"""
from __future__ import annotations

import argparse
import json
from collections import deque
from pathlib import Path

import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.ticker import PercentFormatter


def sampled(frame: pd.DataFrame, limit: int) -> pd.DataFrame:
    if len(frame) <= limit:
        return frame
    positions = np.linspace(0, len(frame) - 1, limit, dtype=int)
    return frame.iloc[np.unique(positions)]


def fifo_pnl_series(equity: pd.DataFrame, fills: pd.DataFrame) -> pd.DataFrame:
    """Mark FIFO closed PnL and open-lot PnL at each replay equity sample."""
    trades = iter(fills.sort_values("ts_ns", kind="stable").itertuples(index=False))
    fill = next(trades, None)
    lots: deque[list[float]] = deque()  # signed quantity, entry price, remaining entry fee
    realized = 0.0
    cash = 0.0
    inventory = 0.0
    rows = []

    for sample in equity.itertuples(index=False):
        while fill is not None and fill.ts_ns <= sample.ts_ns:
            # A book and a batch of fills can share a timestamp. The sample
            # may precede some or all of those fills in the recorder's order.
            if (fill.ts_ns == sample.ts_ns and abs(cash - sample.cash) < 1e-7
                    and abs(inventory - sample.inventory) < 1e-10):
                break
            signed_qty = fill.qty if fill.side == "bid" else -fill.qty
            price = fill.price
            fill_fee = fill.fee
            fill = next(trades, None)
            cash -= signed_qty * price + fill_fee
            inventory += signed_qty
            remaining = abs(signed_qty)

            while remaining > 1e-12 and lots and lots[0][0] * signed_qty < 0:
                lot = lots[0]
                matched = min(remaining, abs(lot[0]))
                opening_fee = lot[2] * matched / abs(lot[0])
                closing_fee = fill_fee * matched / abs(signed_qty)
                realized += (price - lot[1]) * matched * (1.0 if lot[0] > 0 else -1.0)
                realized -= opening_fee + closing_fee
                lot[0] += matched if lot[0] < 0 else -matched
                lot[2] -= opening_fee
                remaining -= matched
                if abs(lot[0]) <= 1e-12:
                    lots.popleft()

            if remaining > 1e-12:
                opening_fee = fill_fee * remaining / abs(signed_qty)
                lots.append([remaining if signed_qty > 0 else -remaining, price, opening_fee])

        if abs(cash - sample.cash) >= 1e-7 or abs(inventory - sample.inventory) >= 1e-10:
            raise ValueError(f"Fills do not reconcile to replay cash and inventory at {sample.ts_ns}")
        unrealized = sum(qty * (sample.mid - entry) - entry_fee for qty, entry, entry_fee in lots)
        rows.append((realized, unrealized))

    if fill is not None:
        raise ValueError("Fills extend past the final equity sample")
    return pd.DataFrame(rows, columns=["fifo_realized_pnl", "fifo_unrealized_pnl"])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("series", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--summary", type=Path)
    parser.add_argument("--equity", type=Path, help="Matching replay equity.csv for open-pair PnL")
    parser.add_argument("--fills", type=Path, help="Matching replay fills.csv for FIFO PnL")
    parser.add_argument("--inventory-cap", type=float,
                        help="Inventory cap in position units. Defaults to the replay summary cap.")
    parser.add_argument("--pnl-percent", action="store_true",
                        help="Plot PnL as a percentage of inventory cap times starting mid.")
    parser.add_argument("--title", default="Lighter US100 campaign replay")
    parser.add_argument("--max-line-points", type=int, default=5000)
    parser.add_argument("--max-scatter-points", type=int, default=8000)
    args = parser.parse_args()
    if args.fills and not args.equity:
        parser.error("--fills requires --equity")

    frame = pd.read_json(args.series, convert_dates=False)
    required = {"timestamp_us", "mid", "inventory", "pnl"}
    missing = required.difference(frame.columns)
    if missing:
        raise ValueError(f"series is missing columns: {sorted(missing)}")
    frame = frame.sort_values("timestamp_us").dropna(subset=sorted(required)).reset_index(drop=True)
    if frame.empty:
        raise ValueError("series contains no usable rows")

    if args.equity:
        equity = pd.read_csv(args.equity).sort_values("ts_ns").reset_index(drop=True)
        same_timestamps = np.array_equal(equity["ts_ns"] // 1_000, frame["timestamp_us"])
        if not same_timestamps or not np.allclose(
            equity[["realized_pnl", "inventory", "mid"]], frame[["pnl", "inventory", "mid"]], rtol=0, atol=1e-8,
        ):
            raise ValueError("equity.csv and the plot series must come from the same replay")
        frame["unrealized_pnl"] = equity["equity"] - equity["realized_pnl"]
        if args.fills:
            fills = pd.read_csv(args.fills)
            fifo = fifo_pnl_series(equity, fills)
            frame = pd.concat([frame.reset_index(drop=True), fifo], axis=1)
            account_pnl = equity["equity"].reset_index(drop=True)
            # FIFO lots and replay cash accumulate in different orders. Allow one
            # microdollar for rounding across long replays with many fills.
            if not np.allclose(
                frame["fifo_realized_pnl"] + frame["fifo_unrealized_pnl"],
                account_pnl,
                rtol=0,
                atol=1e-6,
            ):
                raise ValueError("FIFO realized and unrealized PnL do not reconcile to account equity")
            frame["account_pnl"] = account_pnl

    inventory_cap = args.inventory_cap
    replay_summary = args.series.with_name("summary.json")
    if inventory_cap is None and replay_summary.is_file():
        parameters = json.loads(replay_summary.read_text(encoding="utf-8")).get("parameters", {})
        inventory_cap = parameters.get("max_inventory")
    inventory_column = "inventory"
    inventory_label = "Inventory (position units)"
    if inventory_cap is not None:
        if not np.isfinite(inventory_cap) or inventory_cap <= 0:
            parser.error("inventory cap must be finite and positive")
        frame["inventory_fraction"] = frame["inventory"] / inventory_cap
        inventory_column = "inventory_fraction"
        inventory_label = "Inventory / cap"

    pnl_scale = 1.0
    if args.pnl_percent:
        if inventory_cap is None:
            parser.error("--pnl-percent requires an inventory cap")
        pnl_scale = inventory_cap * float(frame["mid"].iloc[0])
        if not np.isfinite(pnl_scale) or pnl_scale <= 0:
            parser.error("starting cap notional must be finite and positive")

    frame["time"] = pd.to_datetime(frame["timestamp_us"], unit="us", utc=True)
    line = sampled(frame, args.max_line_points)
    scatter = sampled(frame, args.max_scatter_points)
    pnl_panels = [("pnl", "Realized PnL from completed pairs", "tab:green")]
    if args.equity and args.fills:
        pnl_panels = [
            ("fifo_realized_pnl", "Realized PnL on closed FIFO inventory", "tab:green"),
            ("fifo_unrealized_pnl", "Unrealized PnL on open FIFO inventory at mid", "tab:red"),
            ("account_pnl", "Total account PnL marked at mid", "tab:blue"),
        ]
    elif args.equity:
        pnl_panels.append(("unrealized_pnl", "Unrealized PnL from open pairs marked at mid", "tab:red"))
    pnl_panel_count = len(pnl_panels)

    fig, axes = plt.subplots(
        pnl_panel_count + 2,
        1,
        figsize=(16, 12 + 3 * (pnl_panel_count - 1)),
        sharex=False,
        gridspec_kw={"height_ratios": [1] * pnl_panel_count + [1.25, 1.05]},
    )
    title = args.title
    if args.pnl_percent:
        title += f"\nStarting cap notional ${pnl_scale:,.0f}"
    fig.suptitle(title, fontsize=15)

    for axis, (column, title, color) in zip(axes, pnl_panels):
        axis.plot(line["time"], line[column] / pnl_scale, color=color, linewidth=1.25)
        axis.axhline(0.0, color="black", linewidth=0.8, alpha=0.55)
        if args.pnl_percent:
            axis.yaxis.set_major_formatter(PercentFormatter(xmax=1, decimals=2))
            axis.set_ylabel("PnL / cap notional")
            if column == "account_pnl":
                title += f" | Final {frame[column].iloc[-1] / pnl_scale:+.3%}"
        else:
            axis.set_ylabel("PnL (USD)")
        axis.set_title(title)
        axis.grid(alpha=0.25)

    if args.fills:
        axes[0].set_title("Realized PnL")
        axes[0].lines[0].set_label("Closed FIFO inventory")
        axes[0].plot(line["time"], line["pnl"] / pnl_scale, "--", color="tab:purple", label="Completed pairs")
        axes[0].legend(loc="upper left")

    price_axis, scatter_axis = axes[-2:]
    inventory_axis = price_axis.twinx()
    price_axis.plot(line["time"], line["mid"], color="tab:blue", linewidth=1.05, label="mid price")
    inventory_axis.step(line["time"], line[inventory_column], where="post", color="tab:orange", linewidth=1.05, label="inventory")
    price_axis.set_ylabel("US100 mid", color="tab:blue")
    inventory_axis.set_ylabel(inventory_label, color="tab:orange")
    price_axis.set_title("Price and inventory on a synchronized time axis")
    price_axis.grid(alpha=0.25)
    handles = [
        plt.Line2D([], [], color="tab:blue", label="mid price"),
        plt.Line2D([], [], color="tab:orange", label="inventory"),
    ]
    price_axis.legend(handles=handles, loc="upper left")

    color_values = np.linspace(0.0, 1.0, len(scatter))
    points = scatter_axis.scatter(
        scatter["mid"],
        scatter[inventory_column],
        c=color_values,
        cmap="viridis",
        s=7,
        alpha=0.45,
        linewidths=0,
    )
    scatter_axis.axhline(0.0, color="black", linewidth=0.8, alpha=0.55)
    scatter_axis.set_xlabel("US100 mid price")
    scatter_axis.set_ylabel(inventory_label)
    scatter_axis.set_title("Inventory versus price; color progresses from start to end")
    scatter_axis.grid(alpha=0.25)
    fig.colorbar(points, ax=scatter_axis, pad=0.01, label="time progression")
    if inventory_cap is not None:
        for axis in (inventory_axis, scatter_axis):
            axis.set_ylim(-1, 1)
            axis.set_yticks([-1, -0.5, 0, 0.5, 1])

    for axis in axes[:-1]:
        axis.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d\n%H:%M", tz=frame["time"].dt.tz))
    scatter_axis.xaxis.set_major_locator(plt.MaxNLocator(7))

    start = frame["time"].iloc[0].isoformat()
    end = frame["time"].iloc[-1].isoformat()
    summary = {
        "source": str(args.series),
        "rows_used_for_statistics": int(len(frame)),
        "rows_plotted_line": int(len(line)),
        "rows_plotted_scatter": int(len(scatter)),
        "start": start,
        "end": end,
        "mid_min": float(frame["mid"].min()),
        "mid_max": float(frame["mid"].max()),
        "inventory_min": float(frame["inventory"].min()),
        "inventory_max": float(frame["inventory"].max()),
        "final_realized_pnl": float(frame["pnl"].iloc[-1]),
        "pnl_min": float(frame["pnl"].min()),
        "pnl_max": float(frame["pnl"].max()),
    }
    if inventory_cap is not None:
        summary.update({
            "inventory_cap": inventory_cap,
            "inventory_fraction_min": float(frame["inventory_fraction"].min()),
            "inventory_fraction_max": float(frame["inventory_fraction"].max()),
            "final_inventory_fraction": float(frame["inventory_fraction"].iloc[-1]),
        })
    if args.equity:
        summary.update({
            "final_unrealized_pnl": float(frame["unrealized_pnl"].iloc[-1]),
            "unrealized_pnl_min": float(frame["unrealized_pnl"].min()),
            "unrealized_pnl_max": float(frame["unrealized_pnl"].max()),
        })
    if args.fills:
        turnover = float((fills["qty"] * fills["price"]).sum())
        summary.update({
            "final_fifo_realized_pnl": float(frame["fifo_realized_pnl"].iloc[-1]),
            "final_fifo_unrealized_pnl": float(frame["fifo_unrealized_pnl"].iloc[-1]),
            "final_account_pnl": float(frame["account_pnl"].iloc[-1]),
            "turnover_both_sides": turnover,
            "account_pnl_bps_of_turnover": float(frame["account_pnl"].iloc[-1] / turnover * 10_000) if turnover else 0.0,
        })
    if args.pnl_percent:
        summary["starting_cap_notional_usd"] = pnl_scale
        for column, _, _ in pnl_panels:
            summary[f"final_{column}_pct_of_cap_notional"] = float(frame[column].iloc[-1] / pnl_scale * 100)

    fig.tight_layout(rect=(0, 0, 1, 0.97))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.output, dpi=160)
    plt.close(fig)
    if args.summary:
        args.summary.parent.mkdir(parents=True, exist_ok=True)
        args.summary.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    print(f"plot={args.output}")


if __name__ == "__main__":
    main()
