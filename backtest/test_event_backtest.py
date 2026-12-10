import pandas as pd

from event_backtest import Event, InstrumentConfig, MarketMaker


def test_trade_before_activation_does_not_fill_and_partial_fill_is_side_aware():
    cfg = InstrumentConfig("T", "test", "T", 0.01, order_size=1.0, max_inventory=10, max_notional=10_000)
    events = [
        Event(0, "book", "test", "T", bid=99.99, ask=100.01, bid_qty=10, ask_qty=10),
        Event(50_000_000, "trade", "test", "T", price=99.95, qty=1.0, aggressor="sell"),
        Event(1_000_000_000, "book", "test", "T", bid=99.99, ask=100.01, bid_qty=10, ask_qty=10),
        Event(1_100_000_000, "trade", "test", "T", price=99.95, qty=0.4, aggressor="sell"),
        Event(1_200_000_000, "trade", "test", "T", price=99.95, qty=0.2, aggressor="buy"),
    ]
    engine = MarketMaker(cfg, "B", quote_latency_ms=100, cancel_latency_ms=100, queue_ahead_fraction=0)
    equity, fills, summary = engine.run(events)
    assert len(fills) == 1
    assert fills.iloc[0]["qty"] == 0.4
    assert fills.iloc[0]["side"] == "buy"
    assert summary["filled_qty"] == 0.4
    assert all(order.queue_ahead == 0 for order in engine.orders)


def test_inventory_limit_rejects_quote():
    cfg = InstrumentConfig("T", "test", "T", 0.01, order_size=1.0, max_inventory=0.3, max_notional=10_000)
    events = [Event(0, "book", "test", "T", bid=99.99, ask=100.01, bid_qty=10, ask_qty=10),
              Event(1_000_000_000, "book", "test", "T", bid=99.99, ask=100.01, bid_qty=10, ask_qty=10)]
    engine = MarketMaker(cfg, "A", quote_latency_ms=0, cancel_latency_ms=0, queue_ahead_fraction=0)
    _, fills, summary = engine.run(events)
    assert fills.empty
    assert summary["rejects"] > 0


def test_report_has_monotonic_equity_timestamps():
    cfg = InstrumentConfig("T", "test", "T", 0.01)
    events = [Event(0, "book", "test", "T", bid=99.99, ask=100.01, bid_qty=10, ask_qty=10),
              Event(1_000_000_000, "book", "test", "T", bid=99.99, ask=100.01, bid_qty=10, ask_qty=10)]
    equity, _, _ = MarketMaker(cfg, "B", quote_latency_ms=0).run(events)
    assert equity["ts_ns"].is_monotonic_increasing
    assert pd.notna(equity["equity"]).all()


def test_ladder_pending_exposure_is_limited():
    cfg = InstrumentConfig("T", "test", "T", 0.01, order_size=1.0, max_inventory=1.0, max_notional=10_000)
    events = [Event(0, "book", "test", "T", bid=99.99, ask=100.01, bid_qty=10, ask_qty=10)]
    engine = MarketMaker(cfg, "A", quote_latency_ms=0, cancel_latency_ms=0, queue_ahead_fraction=0, levels=3)
    _, fills, summary = engine.run(events)
    assert fills.empty
    assert sum(order.side == "buy" for order in engine.orders) == 1
    assert sum(order.side == "sell" for order in engine.orders) == 1
    assert summary["rejects"] == 4
