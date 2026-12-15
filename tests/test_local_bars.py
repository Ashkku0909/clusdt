"""Unit tests for the Phase 1 zero-REST core (LocalBarAggregator + indicators)."""

from __future__ import annotations

import time

from local_bars import (
    Bar,
    LocalBarAggregator,
    adx_from_bars,
    atr_from_bars,
    cvd_usd_from_bars,
    sma_from_bars,
    vwap_bands_from_bars,
)


def _make_bars(n: int, base: float = 100.0, step: float = 1.0) -> list[Bar]:
    """Monotonic up-trend bars: open=i, close=i+step, high/low ±0.5."""
    bars = []
    for i in range(n):
        o = base + i * step
        c = o + step
        bars.append(Bar(t=i * 3_600_000, o=o, h=c + 0.5, l=o - 0.5, c=c, v=10.0, qv=o * 10, tbv=6.0))
    return bars


def test_vwap_bands_constant_price():
    bars = [Bar(t=i, o=100, h=100, l=100, c=100, v=5) for i in range(20)]
    vwap, sigma = vwap_bands_from_bars(bars, 20)
    assert abs(vwap - 100.0) < 1e-9
    assert sigma == 0.0


def test_vwap_bands_equal_weight_matches_range():
    # symmetric prices around the mean → sigma should equal the weighted std
    bars = []
    for i in range(20):
        p = 100.0 + (2.0 if i % 2 else -2.0)
        bars.append(Bar(t=i, o=p, h=p, l=p, c=p, v=1.0))
    vwap, sigma = vwap_bands_from_bars(bars, 20)
    assert abs(vwap - 100.0) < 1e-9
    assert abs(sigma - 2.0) < 1e-9


def test_sma_and_atr():
    bars = _make_bars(30)
    assert sma_from_bars(bars, 5) == sum(b.c for b in bars[-5:]) / 5
    atr = atr_from_bars(bars, 14)
    assert atr > 0


def test_adx_trend_detection():
    bars = _make_bars(60)
    adx, plus_di, minus_di = adx_from_bars(bars, 14)
    assert adx > 0
    assert plus_di > minus_di  # pure uptrend


def test_cvd_uses_taker_buy_and_close():
    bars = [Bar(t=0, o=10, h=10, l=10, c=10, v=10, tbv=10)]
    assert cvd_usd_from_bars(bars, 5) == (2 * 10 - 10) * 10  # +100
    bars = [Bar(t=0, o=10, h=10, l=10, c=10, v=10, tbv=0)]
    assert cvd_usd_from_bars(bars, 5) == (0 - 10) * 10  # -100


def test_on_trade_rolls_bars_and_closes_on_bucket_change():
    agg = LocalBarAggregator("TESTUSDT")
    # two trades in minute 0, one in minute 1
    agg.on_trade(1_000, 10.0, 1.0, True)
    agg.on_trade(2_000, 11.0, 2.0, False)
    assert agg.closed_count("1m") == 0
    agg.on_trade(61_000, 12.0, 1.0, True)
    assert agg.closed_count("1m") == 1
    bar = agg.last_closed("1m")
    assert (bar.o, bar.h, bar.l, bar.c) == (10.0, 11.0, 10.0, 11.0)
    assert bar.v == 3.0
    assert bar.tbv == 1.0
    # forming bar holds the minute-1 trade
    assert agg.forming("1m").c == 12.0


def test_dirty_flag_only_on_bar_close():
    agg = LocalBarAggregator("TESTUSDT")
    agg.on_trade(1_000, 10.0, 1.0, True)
    assert agg.take_dirty() == set()  # first tick just opens a bucket
    agg.on_trade(61_000, 11.0, 1.0, True)
    assert "1m" in agg.take_dirty()
    assert agg.take_dirty() == set()


def test_seed_load_and_ready():
    agg = LocalBarAggregator("TESTUSDT")
    rows = [[i * 14_400_000, 1, 2, 0.5, 1.5, 100, 1000, 60] for i in range(40)]
    loaded = agg.load_seed({"4h": rows})
    assert loaded == 40
    assert agg.ready(min_4h=30)
    assert agg.atr("4h", 14) > 0


def test_roundtrip_dump_load():
    agg = LocalBarAggregator("TESTUSDT")
    rows = [[i * 14_400_000, 1, 2, 0.5, 1.5, 100, 1000, 60] for i in range(30)]
    agg.load_seed({"4h": rows})
    dumped = agg.dump()
    assert "4h" in dumped and len(dumped["4h"]) == 30
    agg2 = LocalBarAggregator("TESTUSDT")
    assert agg2.load_seed(dumped) == 30


def test_on_trade_is_constant_time_wrt_history():
    """on_trade must not iterate the series (O(1) hot path)."""
    agg = LocalBarAggregator("TESTUSDT")
    agg.load_seed({"4h": [[i * 14_400_000, 1, 2, 0.5, 1.5, 100, 1000, 60] for i in range(500)]})
    start = time.perf_counter()
    for i in range(5000):
        agg.on_trade(1_000_000_000 + i * 10, 100.0 + (i % 7), 0.01, i % 2 == 0)
    elapsed = time.perf_counter() - start
    # 5000 ticks across 4 intervals should be well under a second on any machine
    assert elapsed < 1.0
