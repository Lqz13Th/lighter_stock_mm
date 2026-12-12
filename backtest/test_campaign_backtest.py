import pytest

from campaign_backtest import AvellanedaStoikovConfig, CampaignBacktester, CampaignConfig
from event_backtest import Event
from full_campaign_backtest import LighterBookState, StreamingCampaign, make_config


def test_long_inventory_moves_only_bid_away():
    engine = CampaignBacktester(CampaignConfig(
        tick_size=1.0,
        order_size=1.0,
        max_inventory=10.0,
        inventory_skew_scale=5.0,
        inventory_skew_max_ticks=2,
    ))
    engine.inventory = 5.0
    assert engine._quote_prices(100.0, 101.0, 0) == (98.0, 101.0)


def test_short_inventory_moves_only_ask_away():
    engine = CampaignBacktester(CampaignConfig(
        tick_size=1.0,
        order_size=1.0,
        max_inventory=10.0,
        inventory_skew_scale=5.0,
        inventory_skew_max_ticks=2,
    ))
    engine.inventory = -5.0
    assert engine._quote_prices(100.0, 101.0, 0) == (100.0, 103.0)


def test_minimum_base_spread_is_the_total_width_before_layers_and_skew():
    cfg = make_config(1500)
    cfg.minimum_base_spread_ticks = 10
    cfg.inventory_skew_at_cap_ticks = 8
    engine = CampaignBacktester(cfg)
    assert engine._quote_prices(25709.0, 25712.0, 0) == (25706.0, 25716.0)
    assert engine._quote_prices(25709.0, 25712.0, 2) == (25704.0, 25718.0)
    assert engine._quote_prices(25709.0, 25712.0, 4) == (25702.0, 25720.0)
    assert engine._quote_prices(25700.0, 25714.0, 0) == (25700.0, 25714.0)
    engine.inventory = cfg.max_inventory / 2
    assert engine._quote_prices(25709.0, 25712.0, 0) == (25701.0, 25716.0)


def test_tau_is_monotone_in_inventory():
    engine = CampaignBacktester(CampaignConfig(
        order_size=1.0,
        max_inventory=10.0,
        tau_soft_inventory=5.0,
        tau_max_sec=300.0,
    ))
    values = []
    for inventory in (0.0, 1.0, 2.0, 5.0, 10.0):
        engine.inventory = inventory
        values.append(engine._tau_ns())
    assert values == sorted(values)
    assert values[0] == 0
    assert values[-1] == 300_000_000_000


def test_as_quote_leans_toward_flat_and_keeps_layers_post_only():
    config = make_config(0, 100)
    config.avellaneda_stoikov = AvellanedaStoikovConfig()
    engine = CampaignBacktester(config)
    engine.as_variance_per_second = 16.0
    assert engine._quote_prices(26000, 26001, 0) == (25999, 26002)
    engine.inventory = -0.5
    assert engine._quote_prices(26000, 26001, 0) == (26000, 26006)
    assert engine._quote_prices(26000, 26001, 2) == (25998, 26008)
    engine.inventory = 0.5
    assert engine._quote_prices(26000, 26001, 0) == (25995, 26001)
    assert engine._quote_prices(26000, 26001, 2) == (25993, 26003)


@pytest.mark.parametrize("cap_q", [100, 1000])
def test_skew_ramp_uses_configured_cap_and_widens_only_the_risk_side(cap_q):
    cfg = make_config(0, cap_q)
    cfg.inventory_skew_at_cap_ticks = 8
    engine = CampaignBacktester(cfg)
    engine.inventory = 5 * cfg.order_size
    assert engine._inventory_skew_ticks() == 2
    engine.inventory = -cfg.max_inventory / 2
    assert engine._quote_prices(26000, 26001, 2) == (25998, 26008)
    engine.inventory = cfg.max_inventory
    assert engine._quote_prices(26000, 26001, 0) == (25992, 26001)


def test_archive_default_scales_tau_to_1000q_hard_limit():
    cfg = make_config(300.0)
    engine = CampaignBacktester(cfg)
    assert cfg.max_inventory == cfg.tau_soft_inventory == 10.0
    values = []
    for inventory_q in (0, 50, 100, 500, 1000):
        engine.inventory = inventory_q * cfg.order_size
        values.append(engine._tau_ns() / 1e9)
    assert values == [0.0, 15.0, 30.0, 150.0, 300.0]


def test_lighter_order_book_reconstructs_bbo_from_nonce_deltas():
    book = LighterBookState()
    snapshot = book.apply({
        "begin_nonce": 0,
        "nonce": 10,
        "bids": [{"price": "100", "size": "2"}, {"price": "99", "size": "4"}],
        "asks": [{"price": "101", "size": "3"}, {"price": "102", "size": "5"}],
    })
    assert snapshot == (100.0, 101.0, 2.0, 3.0)

    delta = book.apply({
        "begin_nonce": 10,
        "nonce": 11,
        "bids": [{"price": "100", "size": "0"}, {"price": "99.5", "size": "1"}],
        "asks": [],
    })
    assert delta == (99.5, 101.0, 1.0, 3.0)


def test_lighter_order_book_waits_for_snapshot_after_nonce_gap():
    book = LighterBookState()
    book.apply({
        "begin_nonce": 0,
        "nonce": 10,
        "bids": [{"price": "100", "size": "2"}],
        "asks": [{"price": "101", "size": "3"}],
    })
    assert book.apply({
        "begin_nonce": 12,
        "nonce": 13,
        "bids": [{"price": "99", "size": "2"}],
        "asks": [],
    }) is None
    assert book.apply({
        "begin_nonce": 0,
        "nonce": 14,
        "bids": [{"price": "98", "size": "1"}],
        "asks": [{"price": "99", "size": "1"}],
    }) == (98.0, 99.0, 1.0, 1.0)


def test_hard_inventory_limit_cancels_live_same_side_quotes():
    engine = CampaignBacktester(CampaignConfig(
        tick_size=1.0,
        order_size=1.0,
        max_inventory=1.0,
        volatility_enabled=False,
        max_live_orders=20,
    ))
    engine.inventory = 1.0
    engine._new_order(1, 1, "bid", 100.0, 0, 1.0, 0.0)
    engine._enforce_inventory_limit()
    assert not engine._active_orders()
    assert engine.risk_cancels == 1


def fill_leg(engine, pair_id, side, qty, ts_ns):
    pair = engine.pairs[pair_id]
    order_id = pair.bid_id if side == "bid" else pair.ask_id
    engine._handle_fill(engine.orders[order_id], qty, ts_ns)
    engine._detect_triggers(ts_ns)


def test_price_index_keeps_order_id_fill_priority_between_eligible_prices():
    engine = CampaignBacktester(CampaignConfig(volatility_enabled=False))
    assert engine._create_campaign(0, 100, 101)
    assert engine._create_campaign(1, 101, 102)
    older = engine.pairs[engine.campaigns[1].pair_ids[0]].bid_id
    newer = engine.pairs[engine.campaigns[2].pair_ids[0]].bid_id
    trade = Event(2, "trade", "lighter", "181", price=100, qty=1, aggressor="sell")
    engine._fill_trade(trade)
    assert [fill.order_id for fill in engine.fills] == [older]
    engine._fill_trade(trade)
    assert [fill.order_id for fill in engine.fills] == [older, newer]


@pytest.mark.parametrize("side, opposite", [("bid", "ask"), ("ask", "bid")])
def test_campaign_schedules_one_successor_on_two_complete_same_side_legs(side, opposite):
    engine = CampaignBacktester(CampaignConfig(tau_soft_inventory=10.0))
    assert engine._create_campaign(0, 100.0, 101.0)
    first, second = engine.campaigns[1].pair_ids
    fill_leg(engine, first, side, 1.0, 1)
    fill_leg(engine, second, side, 0.5, 2)
    assert not engine.pending
    fill_leg(engine, second, side, 0.5, 3)
    due = 3 + 60_000_000_000
    assert engine.pending == [(due, "campaign", None)]
    for pair_id in (first, second):
        pair = engine.pairs[pair_id]
        sibling_id = pair.ask_id if side == "bid" else pair.bid_id
        assert engine.orders[sibling_id].remaining == 1.0
        fill_leg(engine, pair_id, opposite, 1.0, 4)
    assert engine.campaign_triggers == 1
    assert sum(action == "campaign" for _, action, _ in engine.pending) == 1


@pytest.mark.parametrize("side", ["bid", "ask"])
def test_three_layer_campaign_waits_for_all_three_legs_on_one_side(side):
    engine = CampaignBacktester(CampaignConfig(layer_offsets_ticks=(0, 2, 4), tau_max_sec=0))
    assert engine._create_campaign(0, 100, 101)
    first, second, third = engine.campaigns[1].pair_ids
    fill_leg(engine, first, side, 1, 1)
    fill_leg(engine, second, side, 1, 2)
    assert not engine.pending
    fill_leg(engine, third, side, 1, 3)
    assert engine.pending == [(3, "campaign", None)]


def test_ascending_layers_use_actual_quantity_for_capacity_triggers_and_pair_pnl():
    cfg = CampaignConfig(
        max_inventory=6, layer_offsets_ticks=(0, 2, 4), ascending_layer_sizes=True,
        tau_max_sec=0, volatility_enabled=False,
    )
    runner = StreamingCampaign(cfg)
    engine = runner.engine
    engine.inventory = 1
    assert not engine._create_campaign(0, 100, 101)
    engine.inventory = 0
    assert engine._create_campaign(0, 100, 101)
    first, second, third = engine.campaigns[1].pair_ids
    assert [engine.pairs[i].bid_quantity for i in (first, second, third)] == [1, 2, 3]
    assert engine._pending_exposure() == (6, 6)
    fill_leg(engine, first, "bid", 1, 1)
    fill_leg(engine, second, "bid", 2, 2)
    fill_leg(engine, third, "bid", 2, 3)
    fill_leg(engine, third, "ask", 1, 4)
    runner._record_completed_pairs()
    assert not engine.pending and not runner.realized_pairs
    fill_leg(engine, third, "bid", 1, 5)
    assert engine.pending == [(5, "campaign", None)]
    fill_leg(engine, third, "ask", 2, 6)
    runner._record_completed_pairs()
    assert runner.realized_pairs == {third}
    assert runner.realized_pnl == 27
    engine._process_pending(7, 100, 101)
    replacement = engine.campaigns[1].pair_ids[2]
    assert replacement != third and engine.pairs[replacement].bid_quantity == 3
    assert engine.campaigns_created == 1


def test_inventory_scaled_campaign_and_replacement_use_current_headroom_fraction():
    engine = CampaignBacktester(CampaignConfig(
        max_inventory=10, layer_offsets_ticks=(0, 2), ascending_layer_sizes=True,
        inventory_size_multiplier=1.1, volatility_enabled=False,
    ))
    engine.inventory = 10
    assert not engine._create_campaign(0, 100, 101)
    engine.inventory = 5
    assert engine._create_campaign(0, 100, 101)
    first, second = engine.campaigns[1].pair_ids
    first_qty, second_qty = (engine.pairs[i].bid_quantity for i in (first, second))
    assert (first_qty, second_qty) == pytest.approx((0.55, 1.1))
    fill_leg(engine, second, "bid", second_qty, 1)
    fill_leg(engine, second, "ask", second_qty, 2)
    fill_leg(engine, first, "bid", first_qty, 3)
    engine._process_pending(4, 100, 101)
    replacement = engine.pairs[engine.campaigns[1].pair_ids[1]]
    assert replacement.pair_id != second
    assert replacement.bid_quantity == pytest.approx(0.979)


@pytest.mark.parametrize("mode, bid, ask", [("down", .95, .95), ("up", 1.05, 1.05), ("skew", 1.05, .95)])
def test_size_modes_set_the_same_targets_on_each_campaign_layer(mode, bid, ask):
    engine = CampaignBacktester(CampaignConfig(max_inventory=10, size_mode=mode))
    engine.inventory = -5
    assert engine._create_campaign(0, 100, 101)
    for pair in engine.pairs.values():
        assert (pair.bid_quantity, pair.ask_quantity) == pytest.approx((bid, ask))


def test_skewed_pair_uses_separate_fill_targets_and_realizes_only_matched_size():
    runner = StreamingCampaign(CampaignConfig(
        max_inventory=10, size_mode="skew", volatility_enabled=False, tau_max_sec=0,
    ))
    engine = runner.engine
    engine.inventory = 5
    assert engine._create_campaign(0, 100, 101)
    first, second = engine.campaigns[1].pair_ids
    assert (engine.pairs[first].bid_quantity, engine.pairs[first].ask_quantity) == pytest.approx((.95, 1.05))
    assert not engine._can_add_pairs(1, 4, 1)
    assert engine._can_add_pairs(1, 1, 4)
    for pair_id in (first, second):
        fill_leg(engine, pair_id, "ask", 1, 1)
    fill_leg(engine, first, "bid", .95, 2)
    runner._record_completed_pairs()
    assert not engine.pending and runner.realized_pnl == 0
    fill_leg(engine, first, "ask", .05, 3)
    runner._record_completed_pairs()
    assert runner.realized_pairs == {first}
    assert runner.realized_pnl == pytest.approx(.95 * 3)
    fill_leg(engine, second, "ask", .05, 4)
    assert (4, "campaign", None) in engine.pending
    engine._process_pending(5, 100, 101)
    replacement = engine.pairs[engine.campaigns[1].pair_ids[0]]
    assert replacement.pair_id != first
    assert (replacement.bid_quantity, replacement.ask_quantity) == pytest.approx((.95, 1.05))


def test_replacement_is_tracked_in_its_original_layer_and_completed_pair_stays_in_history():
    engine = CampaignBacktester(CampaignConfig())
    assert engine._create_campaign(0, 100.0, 101.0)
    first, second = engine.campaigns[1].pair_ids
    fill_leg(engine, first, "bid", 1.0, 1)
    fill_leg(engine, second, "ask", 1.0, 2)
    assert not engine.pending
    # Complete the first pair with its ask. Both tracked asks are now done.
    fill_leg(engine, first, "ask", 1.0, 3)
    assert engine.campaign_triggers == 1
    engine._process_pending(4, 101.0, 102.0)
    replacement, unchanged = engine.campaigns[1].pair_ids
    assert replacement != first
    assert unchanged == second
    assert engine.pairs[replacement].offset_ticks == engine.pairs[first].offset_ticks
    assert engine.pairs[first].bid_filled == engine.pairs[first].ask_filled == 1.0
    assert engine.orders[engine.pairs[replacement].bid_id].remaining == 1.0
    fill_leg(engine, replacement, "ask", 1.0, 5)
    fill_leg(engine, second, "bid", 1.0, 6)
    assert engine.campaign_triggers == 1


def test_incomplete_campaign_uses_replacement_fill_instead_of_stale_original_fill():
    engine = CampaignBacktester(CampaignConfig(tau_max_sec=0.0))
    assert engine._create_campaign(0, 100.0, 101.0)
    first, second = engine.campaigns[1].pair_ids
    fill_leg(engine, first, "bid", 1.0, 1)
    fill_leg(engine, first, "ask", 1.0, 2)
    engine._process_pending(3, 100.0, 101.0)
    replacement = engine.campaigns[1].pair_ids[0]
    fill_leg(engine, second, "bid", 1.0, 4)
    assert engine.campaign_triggers == 0
    fill_leg(engine, replacement, "bid", 1.0, 5)
    assert engine.pending == [(5, "campaign", None)]


def test_pending_campaign_and_replacements_retry_without_exceeding_100q():
    engine = CampaignBacktester(make_config(0.0, 100))
    q = engine.cfg.order_size
    assert engine.cfg.max_live_orders is None
    for _ in range(50):
        assert engine._create_campaign(0, 100.0, 101.0)
    assert len(engine._active_orders()) == 200
    first, second = engine.campaigns[1].pair_ids
    for pair_id in (first, second):
        fill_leg(engine, pair_id, "bid", q, 1)
    # A full campaign needs 2q of headroom on both sides. Preserve the intent.
    engine._process_pending(2, 100.0, 101.0)
    assert engine.campaigns_created == 50
    assert engine.pending == [(1, "campaign", None)]
    assert engine.rejected_campaigns == 1
    engine._process_pending(3, 101.0, 102.0)
    assert engine.rejected_campaigns == 1
    for pair_id in (first, second):
        fill_leg(engine, pair_id, "ask", q, 3)
    engine._process_pending(4, 100.0, 101.0)
    assert engine.campaigns_created == 51
    assert engine.pending == [(3, "replacement", first), (3, "replacement", second)]
    assert engine._pending_exposure() == pytest.approx((1.0, 1.0))
    assert engine.risk_cancels == 0

    next_pair = engine.campaigns[2].pair_ids[0]
    fill_leg(engine, next_pair, "bid", q, 5)
    fill_leg(engine, next_pair, "ask", q, 6)
    engine._process_pending(7, 100.0, 101.0)
    assert engine.campaigns[1].pair_ids[0] != first
    assert engine.pending == [(3, "replacement", second), (6, "replacement", next_pair)]
    assert engine._pending_exposure() == pytest.approx((1.0, 1.0))
    assert engine.risk_cancels == 0


def test_terminal_sample_records_actual_fill_and_net_pair_pnl():
    runner = StreamingCampaign(CampaignConfig(maker_fee_bps=1.0))
    runner.process([
        Event(1, "book", "lighter", "181", bid=100.0, ask=101.0),
        Event(2, "trade", "lighter", "181", price=100.0, qty=1.0, aggressor="sell"),
        Event(3, "trade", "lighter", "181", price=101.0, qty=1.0, aggressor="buy"),
    ])
    equity, _, summary = runner.finalize()
    assert equity["ts_ns"].tolist() == [1, 3]
    assert equity["realized_pnl"].iloc[-1] == pytest.approx(1.0 - 0.0201)
    assert summary["completed_pairs"] == 1
    assert summary["last_fill_ts_ns"] == 3
