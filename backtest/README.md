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

## Avellaneda–Stoikov quote comparison

For the same nine-hour window, run the 100q comparison with the current skew, the 2-to-8-tick ramp, and Avellaneda–Stoikov pricing at each delay.

```powershell
python backtest/full_campaign_backtest.py --data-dir $archive --output-dir backtest/results/us100_100q_as_comparison --start-hour 2026-11-25T19 --max-hours 9 --max-inventory-q 100 --tau-max-sec 0 300 1500 --compare-skew-at-cap-ticks 8 --compare-as
```

The AS variant uses a fixed 10-second horizon, risk aversion `gamma = 0.0005`, and an assumed fill intensity decay `kappa = 1.5` per tick. A causal EWMA of squared mid moves in ticks, divided by elapsed seconds, estimates variance with weight `0.05` on each update. Updates are at least one second apart. The reservation price shifts by `-inventory_q * gamma * variance_per_second * horizon_seconds`. The half-spread is `gamma * variance_per_second * horizon_seconds / 2 + log(1 + gamma / kappa) / gamma`.

The inner quotes are rounded and clamped to passive prices before applying layer offsets. AS pricing uses its own variance estimate. The campaign volatility buffer is disabled throughout. The replay uses the same order lifecycle, risk checks, and trade-driven simulated fills for each variant. Use `--pnl-percent` with the plotter to report PnL as a share of starting cap notional.

## Three-pair campaign comparison

`--compare-layers 0 2 4` adds a three-pair variant at each configured tau. The numbers are offsets per side from the BBO before inventory skew. Each order remains 1q. A successor requires all three bids or all three asks to fill, and the capacity check reserves room for three new pairs.

```powershell
python backtest/full_campaign_backtest.py --data-dir $archive --output-dir backtest/results/us100_1000q_three_layers --start-hour 2026-11-25T19 --max-hours 9 --max-inventory-q 1000 --tau-max-sec 0 300 --compare-layers 0 2 4
```

Add `--ascending-layer-sizes` to use `1q, 2q, 3q, …` per side across the layers. A six-pair campaign requires 21q of additional capacity in each direction after accounting for resting orders. Replacements preserve the original layer size, and fills must reach each leg's full quantity to complete a pair or advance the campaign.

Add `--inventory-size-multiplier 1.1` to multiply both legs of each new pair by `1.1 × (1 − abs(net inventory) / cap)`. The factor is evaluated at placement for campaigns and replacement pairs. At half the cap, the first two layers use 0.55q and 1.10q per leg. The replay allows fractional sizes. Outstanding orders retain their original quantities and count toward the hard cap separately.

With a 1q base on every layer, `--size-modes down up skew` runs three separate inventory sizing comparisons. The adjustment is `0.10 × abs(net inventory) / cap`, bounded at 10%. `down` subtracts it from both size multipliers, `up` adds it to both, and `skew` adds it to the side that reduces inventory and subtracts it from the other. Each campaign fixes these sizes at creation for both initial orders and its replacements. For unequal legs, completed-pair PnL counts the matched quantity after both legs finish. The net residual stays in the account inventory and FIFO accounting.

## Configure the base replay

Use `--layers` to select the base campaign offsets. For example, `--layers 0 2` starts the first pair at the BBO and places the second pair 2 ticks farther away on each side. `--minimum-base-spread-ticks 10` sets a 10-tick minimum total width for the first pair before inventory price skew. Wider market spreads retain their width, and each deeper layer adds its offset on both sides.

`--skew-at-cap-ticks 8` sets the base price skew to ramp from 2 ticks at 5q to 8 ticks at the cap. Use `--no-price-skew` to set the price offset to zero or `--compare-no-skew` to add a control with zero price skew. Both options can use `--size-modes skew` for inventory-aware quantities or `--size-modes flat` for fixed 1q legs.

```powershell
python backtest/full_campaign_backtest.py --data-dir $archive --output-dir backtest/results/us100_100q_4h --max-inventory-q 100 --tau-max-sec 14400 --layers 0 2 --no-price-skew --size-modes flat skew
```
