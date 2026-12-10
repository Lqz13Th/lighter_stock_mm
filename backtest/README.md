# Lighter US100 campaign replay

The Python replay simulates campaign quotes against recorded Lighter books and trades. It runs independently of the live Rust order path. Public trade events drive simulated fills. The model assumes zero queue ahead and uses zero maker fees for this baseline.

The baseline uses Lighter market `181`, 1 price point per tick, two layers at `[0, 2]` ticks, and `1q = 0.01` US100 per leg. One `1000q` setting controls both the hard inventory cap and the point where A's linear campaign delay reaches 300 seconds. B's delay is zero. The volatility buffer is disabled in both variants. Inventory skew adds up to two ticks to the side that increases exposure and reaches its maximum by 5q.

Run these commands from the repository root with Python 3.12. Supply the path to the local recorder archive containing `date=YYYY-MM-DD/hour=HH/lighter.*.jsonl.zst` files.

```powershell
python -m pip install -r backtest/requirements.txt
python -m pytest -q backtest

$archive = 'C:\path\to\mm_recorder_data'
$out = 'backtest/results/us100_1000q_no_vol'
python backtest/full_campaign_backtest.py --data-dir $archive --output-dir $out --start-hour 2026-11-25T19 --max-hours 9 --max-inventory-q 1000

foreach ($variant in 'A_tau300', 'B_tau0') {
    $run = Join-Path $out $variant
    python backtest/plot_price_inventory_pnl.py "$run/series.json" --equity "$run/equity.csv" --fills "$run/fills.csv" --output "$run/price_inventory_fifo_pnl.png" --summary "$run/fifo_pnl_summary.json" --title "US100 1000q Vol off $variant"
}
```

The archive window starts at 19:00 UTC on November 25, 2026 and ends just before 04:00 UTC on November 26. The comparison processed 698,701 normalized events. PnL includes open inventory marked at mid. Turnover sums executed buy and sell notional. Both inventory plots use net inventory divided by the cap recorded in the replay summary.

| Variant | Peak absolute inventory | Total PnL at mid | PnL / turnover |
| --- | ---: | ---: | ---: |
| A, inventory-based delay | 403.32q | −$465.65 | −2.23 bp |
| B, zero delay | 551.85q | −$774.48 | −3.14 bp |
