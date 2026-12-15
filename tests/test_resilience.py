"""Unit tests for FlowWindow (O(1) sliding windows) and the unified dispatcher."""

from __future__ import annotations

from binance_orderflow import FlowWindow, TradeEvent


def _event(ts_ms: int, price: float, qty: float, buy: bool) -> TradeEvent:
    return TradeEvent(trade_time_ms=ts_ms, price=price, qty=qty, taker_buy=buy)


def test_flow_window_prunes_old_events_and_sums():
    window = FlowWindow(60_000)
    window.add(_event(1_000, 10.0, 1.0, True))
    window.add(_event(2_000, 10.0, 1.0, False))
    assert window.buy == 10.0 and window.sell == 10.0
    assert window.delta == 0.0
    assert window.total == 20.0
    # advance past the window
    window.add(_event(70_000, 10.0, 2.0, True))
    assert window.buy == 20.0
    assert window.sell == 0.0
    assert window.total == 20.0


def test_flow_window_first_price():
    window = FlowWindow(60_000)
    assert window.first_price() is None
    window.add(_event(1_000, 11.0, 1.0, True))
    window.add(_event(2_000, 12.0, 1.0, True))
    assert window.first_price() == 11.0


def test_flow_window_amortized_constant():
    """Adding 20k events should stay linear (no repeated full scans)."""
    import time
    window = FlowWindow(60_000)
    start = time.perf_counter()
    for i in range(20_000):
        window.add(_event(i * 10, 10.0, 1.0, i % 2 == 0))
    elapsed = time.perf_counter() - start
    assert elapsed < 1.0
    assert window.total > 0


def test_shared_dispatcher_is_singleton():
    from telegram_dispatcher import reset_shared_dispatcher, shared_dispatcher

    class Cfg:
        telegram_bot_token = "x"
        telegram_chat_id = "y"
        telegram_proxy_url = ""

    reset_shared_dispatcher()
    a = shared_dispatcher(Cfg())
    b = shared_dispatcher(Cfg())
    assert a is b
    reset_shared_dispatcher()
