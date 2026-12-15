"""Phase 2.5 + Phase 3 regression tests.

Covers:
  * Tier-1 degraded grade ceiling (strong setup can still reach Grade A)
  * Split Trend vs Fade grading profiles
  * Anchored UTC daily / PDH-PDL / 4H swing levels
  * Rolling Z-score adaptive flow thresholds (O(1), cold-start fallback)
  * Passive limit retest zones for sweep / momentum
  * Bounded non-blocking dispatch outbox
  * 5-second cross-symbol candidate aggregation + split cooldown buckets
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from datetime import datetime, timezone

from binance_orderflow import OrderflowEngine, OrderflowSignal
from config import load_config
from detectors import DetectionInputs, Level, WindowStats, detect_momentum, detect_sweep
from flow_stats import RollingZScore
from local_bars import LocalBarAggregator
from market_context import FrameContext, MarketContext, grade_signal
from risk_and_grade import asset_bucket, plan_levels
from runtime import BucketGate, CandidateAggregator


# --------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------- #
def _frame(interval: str, trend: str, adx: float = 20.0, cvd: float = 1_000_000.0) -> FrameContext:
    return FrameContext(interval, adx, 20.0, 18.0, 1.0, cvd, 0.0, trend)


def _ctx(trend_1h: str = "up", trend_4h: str = "up", trend_1d: str = "up",
         adx: float = 20.0, cvd: float = 1_000_000.0, oi: str = "neutral") -> MarketContext:
    return MarketContext(
        symbol="BTCUSDT",
        price=100.0,
        funding_rate=0.0,
        oi_now_usd=1e9,
        oi_change_15m_pct=0.0,
        oi_change_1h_pct=0.0,
        oi_matrix=oi,
        oi_matrix_label="OI",
        frames={
            "1h": _frame("1h", trend_1h, adx, cvd),
            "4h": _frame("4h", trend_4h, adx, cvd),
            "1d": _frame("1d", trend_1d, adx, cvd),
        },
    )


def _inputs(**overrides) -> DetectionInputs:
    base = dict(
        price=100.0,
        atr=1.0,
        taker_buy=True,
        notional=1000.0,
        qty=10.0,
        high_24h=105.0,
        low_24h=95.0,
        levels=(Level("high", 105.0, "日內高"), Level("low", 95.0, "日內低")),
        sweep=WindowStats(buy=1000.0, sell=1000.0, buy_qty=10.0, sell_qty=10.0),
        momentum=WindowStats(buy=1000.0, sell=1000.0, buy_qty=10.0, sell_qty=10.0),
        divergence=WindowStats(),
        block_usd=5_000.0,
        window_usd=20_000.0,
        momentum_usd=15_000.0,
        absorption_usd=30_000.0,
        divergence_usd=25_000.0,
        momentum_share=0.6,
        absorption_range_pct=0.3,
        divergence_price_pct=0.8,
        proximity_pct=0.5,
        breakout_cushion_atr=0.3,
        enable_absorption=False,
        enable_divergence=False,
        enable_momentum=False,
        enable_vwap=False,
        enable_sweep=False,
    )
    base.update(overrides)
    return DetectionInputs(**base)


# --------------------------------------------------------------------- #
# 1) Tier-1 degraded score ceiling
# --------------------------------------------------------------------- #
def test_tier1_degraded_strong_setup_reaches_grade_a():
    """Strong, fully aligned momentum must clear 82 even with degraded=True and a 8h-old REST stamp."""
    ctx = _ctx(adx=28.0)
    score, grade, reasons = grade_signal(
        ctx, "long", "momentum", context_age=8 * 3600, degraded=True
    )
    # 55 base + 12 (1h) + 12 (4h) + 10 (CVD) + 6 (momentum) + 5 (ADX>=25)
    assert score == 100
    assert grade == "A"
    assert any("降級模式" in r for r in reasons)


def test_tier1_degraded_mediocre_setup_stays_below_a():
    """Only the 1h trend aligns and ADX is non-trending → must stay below the A threshold."""
    ctx = _ctx(trend_1h="up", trend_4h="range", trend_1d="range", adx=20.0)
    score, grade, _ = grade_signal(
        ctx, "long", "sweep", context_age=8 * 3600, degraded=True
    )
    # 55 base + 12 (1h) + 10 (CVD); sweep has no kind bonus, no ADX bonus
    assert score == 77
    assert grade == "B"
    assert score < 82


def test_degraded_skips_stale_context_age_penalties():
    ctx = _ctx(adx=28.0)
    score_deg, _, _ = grade_signal(ctx, "long", "momentum", context_age=8 * 3600, degraded=True)
    score_live, _, reasons = grade_signal(ctx, "long", "momentum", context_age=8 * 3600, degraded=False)
    assert score_deg == 100  # no −10 / −15 age penalty when degraded
    assert score_live == 100 - 10 - 15
    assert sum("上下文" in r or "逾 6 小時" in r for r in reasons) == 2


# --------------------------------------------------------------------- #
# 2) Split Trend vs Fade grading
# --------------------------------------------------------------------- #
def test_trend_profile_keeps_counter_trend_veto():
    ctx = _ctx(trend_1h="up", trend_4h="down", trend_1d="down", adx=30.0)
    score, grade, reasons = grade_signal(ctx, "long", "momentum")
    assert grade == "C"
    assert "1d+4h 逆勢否決" in reasons


def test_fade_profile_has_no_counter_trend_veto():
    ctx = _ctx(trend_1h="up", trend_4h="down", trend_1d="down", adx=30.0)
    score, grade, reasons = grade_signal(ctx, "long", "vwap")
    assert "1d+4h 逆勢否決" not in reasons
    assert grade != "C"  # 55 + 12 (1h) − 12 (4h) + 10 (CVD) + 5 (ADX) = 70
    assert score == 70
    assert grade == "B"


def test_fade_profile_removes_adx_chop_penalty():
    chop = _ctx(trend_1h="range", trend_4h="range", trend_1d="range", adx=12.0)
    trend = _ctx(trend_1h="range", trend_4h="range", trend_1d="range", adx=28.0)
    score_chop, _, _ = grade_signal(chop, "long", "absorption")
    score_trend, _, _ = grade_signal(trend, "long", "absorption")
    # fade: no penalty at ADX<18; gains +5 at ADX>=25 → difference is exactly 5
    assert score_trend - score_chop == 5


def test_trend_profile_keeps_adx_chop_penalty():
    chop = _ctx(trend_1h="range", trend_4h="range", trend_1d="range", adx=12.0)
    trend = _ctx(trend_1h="range", trend_4h="range", trend_1d="range", adx=28.0)
    score_chop, _, reasons = grade_signal(chop, "long", "momentum")
    score_trend, _, _ = grade_signal(trend, "long", "momentum")
    # trend: −20 at ADX<18, +5 at ADX>=25 → difference is 25
    assert score_trend - score_chop == 25
    assert any("震盪" in r for r in reasons)


# --------------------------------------------------------------------- #
# 3) Anchored structural levels
# --------------------------------------------------------------------- #
def _bar(t: int, h: float, low: float, c: float = 100.0) -> list[float]:
    return [t, c, h, low, c, 1.0, 100.0, 0.5]


def test_anchored_daily_levels_use_utc_day_and_pdh_pdl():
    bars = LocalBarAggregator("BTCUSDT")
    day = 86_400_000
    t0 = 1_700_000_000_000 - (1_700_000_000_000 % day)
    bars.load_seed({
        "1d": [
            _bar(t0, 110.0, 90.0),          # yesterday
            _bar(t0 + day, 105.0, 95.0),    # last closed day → PDH/PDL
        ],
    })
    # tick into the next UTC day so a fresh forming daily bar is created
    bars.on_trade(t0 + 2 * day + 1000, 102.0, 1.0, True)
    levels = bars.daily_levels()
    assert levels["pdh"] == 105.0
    assert levels["pdl"] == 95.0
    assert levels["daily_high"] == 102.0
    assert levels["daily_low"] == 102.0


def test_swing_pivots_find_confirmed_4h_fractal():
    bars = LocalBarAggregator("BTCUSDT")
    h4 = 14_400_000
    rows = []
    for i in range(12):
        high, low = 100.0 + i, 99.0 + i
        rows.append(_bar(i * h4, high, low))
    # confirmed fractal: bar 6 is the highest high, bar 7 the lowest low
    rows[6][2] = 200.0
    rows[7][3] = 50.0
    bars.load_seed({"4h": rows})
    swing_high, swing_low = bars.swing_pivots(lookback=24, wing=2)
    assert swing_high == 200.0
    assert swing_low == 50.0


# --------------------------------------------------------------------- #
# 4) Rolling Z-score adaptive flow thresholds
# --------------------------------------------------------------------- #
def test_rolling_zscore_cold_start_returns_none():
    stat = RollingZScore(maxlen=120, min_samples=20)
    for _ in range(19):
        stat.observe(1000.0)
    assert not stat.ready()
    assert stat.z(5000.0) is None
    assert stat.threshold(3.0, floor=100.0) is None


def test_rolling_zscore_threshold_adapts_and_respects_floor():
    stat = RollingZScore(maxlen=120, min_samples=20)
    for i in range(20):
        stat.observe(1000.0 + (i % 5) * 100.0)
    assert stat.ready()
    thr = stat.threshold(3.0, floor=100.0)
    assert thr is not None
    mean, std = stat.mean(), stat.std()
    assert abs(thr - max(100.0, mean + 3.0 * std)) < 1e-6
    # spikes must sit above the threshold, baseline samples below it
    assert stat.z(mean + 4.0 * std) > 3.0
    assert stat.z(mean) == 0.0
    # floor dominates when z*std is tiny
    assert stat.threshold(1.0, floor=1e9) == 1e9


def test_rolling_zscore_stays_o1_and_bounded():
    stat = RollingZScore(maxlen=50, min_samples=20)
    for i in range(10_000):
        stat.observe(float(i % 17))
    assert stat.count() == 50
    assert stat.mean() > 0


# --------------------------------------------------------------------- #
# 5) Detectors with anchored levels + passive retest plans
# --------------------------------------------------------------------- #
def test_sweep_needs_anchored_level_and_uses_it_as_entry_anchor():
    sweep = WindowStats(buy=9_000.0, sell=1_000.0, buy_qty=90.0, sell_qty=10.0)
    hit = _inputs(price=95.2, levels=(Level("low", 95.0, "前日低"),), sweep=sweep,
                  block_usd=1_000_000.0, window_usd=8_000.0, enable_sweep=True,
                  taker_buy=True, notional=500.0)
    cands, suppressed = detect_sweep(hit)
    assert not suppressed
    assert len(cands) == 1
    assert cands[0].direction == "long"
    assert cands[0].level_price == 95.0
    assert "前日低" in cands[0].level_text

    miss = _inputs(price=100.0, levels=(Level("low", 95.0, "前日低"),), sweep=sweep,
                   enable_sweep=True, window_usd=8_000.0, taker_buy=True)
    cands_m, suppressed_m = detect_sweep(miss)
    assert not cands_m
    assert suppressed_m == 1  # suppressed_sr: flow fired but no anchored level nearby


def test_momentum_breakout_anchors_to_high_24h():
    mom = WindowStats(buy=50_000.0, sell=5_000.0, buy_qty=500.0, sell_qty=50.0)
    inp = _inputs(price=105.2, high_24h=105.0, momentum=mom, momentum_usd=15_000.0,
                  enable_momentum=True)
    cands, sup = detect_momentum(inp)
    assert sup == 0 and len(cands) == 1
    assert cands[0].kind == "momentum" and cands[0].direction == "long"
    assert cands[0].level_price == 105.0


def test_passive_retest_zone_for_sweep_and_momentum():
    for kind in ("sweep", "momentum"):
        plan, reject = plan_levels(
            kind=kind, direction="long", price=101.0, atr=1.0, level_price=100.0,
            atr_mult=1.0, tp1_mult=1.5, tp2_mult=2.5, tp3_mult=4.0,
            min_tp1_pct=0.55, min_sl_pct=0.65, passive=True,
        )
        assert reject == "" and plan is not None
        assert plan.entry_mode == "limit"
        assert plan.entry_price == 100.0, "limit must be anchored to the broken level"
        assert plan.entry_low == 99.9 and abs(plan.entry_high - 100.1) < 1e-9  # ±0.10×ATR
        assert plan.validity_note == "20 分鐘內有效"
        assert plan.stop_units == "ATR"
        assert plan.stop_loss < plan.entry_price < plan.tp1 < plan.tp2 < plan.tp3

    # passive disabled → market bracket (unchanged behaviour)
    market, reject = plan_levels(
        kind="sweep", direction="long", price=100.1, atr=1.0, level_price=100.0,
        atr_mult=1.0, tp1_mult=1.5, tp2_mult=2.5, tp3_mult=4.0,
        min_tp1_pct=0.55, min_sl_pct=0.65, passive=False,
    )
    assert reject == "" and market is not None
    assert market.entry_mode == "market"
    assert market.entry_price == 100.1

    # far from the level → sweep without a passive plan is suppressed
    far, reject_far = plan_levels(
        kind="sweep", direction="long", price=101.0, atr=1.0, level_price=100.0,
        atr_mult=1.0, tp1_mult=1.5, tp2_mult=2.5, tp3_mult=4.0,
        min_tp1_pct=0.55, min_sl_pct=0.65, passive=False,
    )
    assert far is None and reject_far == "entry"


# --------------------------------------------------------------------- #
# 6) Non-blocking bounded dispatch outbox
# --------------------------------------------------------------------- #
def _signal(score: int = 80) -> OrderflowSignal:
    return OrderflowSignal(
        symbol="BTCUSDT", direction="long", entry_price=100.0, stop_loss=98.0, atr=1.0,
        atr_mult=1.0, nature="test", notional=1e6, qty=1.0, trigger="single_block",
        level_kind="low", level_price=99.0, level_text="測試", grade="A", score=score,
        trade_time=datetime.now(timezone.utc),
    )


def test_dispatch_outbox_is_bounded_and_drops_oldest():
    async def scenario():
        engine = OrderflowEngine(load_config(), symbol="BTCUSDT", dry_run=True)
        engine._outbox = asyncio.Queue(maxsize=4)
        start = time.perf_counter()
        for i in range(6):  # 6 > capacity 4 → oldest two dropped
            engine._enqueue_dispatch(_signal(score=70 + i))
        elapsed = time.perf_counter() - start
        assert elapsed < 0.01, "enqueue must never await dispatch"
        assert engine._outbox_dropped == 2
        assert engine._outbox.qsize() == 4
        kept = [engine._outbox.get_nowait().score for _ in range(4)]
        assert kept == [72, 73, 74, 75], "newest signals survive overflow"

    asyncio.run(scenario())


def test_dispatch_worker_delivers_off_the_producer_path():
    async def scenario():
        engine = OrderflowEngine(load_config(), symbol="BTCUSDT", dry_run=True)
        engine._outbox = asyncio.Queue(maxsize=4)
        delivered: list[int] = []

        async def slow_dispatch(sig: OrderflowSignal) -> None:
            await asyncio.sleep(0.02)
            delivered.append(sig.score)

        engine._dispatch = slow_dispatch  # type: ignore[assignment]
        worker = asyncio.create_task(engine._dispatch_worker())
        start = time.perf_counter()
        engine._enqueue_dispatch(_signal(80))
        engine._enqueue_dispatch(_signal(81))
        assert time.perf_counter() - start < 0.01
        await asyncio.sleep(0.1)
        worker.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await worker
        assert delivered == [80, 81], "worker drains FIFO, off the WS read loop"

    asyncio.run(scenario())


# --------------------------------------------------------------------- #
# 7) 5-second cross-symbol dedup + split cooldown buckets
# --------------------------------------------------------------------- #
def test_candidate_aggregator_dispatches_only_highest_score():
    agg = CandidateAggregator(window_sec=0.01)
    sent: list[OrderflowSignal] = []

    def enq(sig: OrderflowSignal) -> None:
        sent.append(sig)

    agg.submit(74, _signal(74), enq)
    agg.submit(91, _signal(91), enq)
    agg.submit(80, _signal(80), enq)
    assert agg.pending_count() == 3
    best = agg.flush()
    assert best is not None and best[2].score == 91
    assert agg.dropped == 2
    assert agg.pending_count() == 0
    agg.flush()  # draining an empty buffer is a no-op
    assert best[3] is enq  # flush returns the winning enqueue callback


def test_candidate_aggregator_async_loop_dispatches_winner():
    async def scenario():
        agg = CandidateAggregator(window_sec=0.01)
        sent: list[int] = []
        agg.submit(70, _signal(70), lambda s: sent.append(s.score))
        agg.submit(88, _signal(88), lambda s: sent.append(s.score))
        agg.ensure_started()
        await asyncio.sleep(0.05)
        assert agg._task is not None
        agg._task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await agg._task
        assert sent == [88]
        assert agg.dispatched == 1

    asyncio.run(scenario())


def test_bucket_gate_splits_crypto_and_commodities():
    gate = BucketGate(min_gap_sec=300.0)
    assert asset_bucket("BTCUSDT") == "crypto"
    assert asset_bucket("ETHUSDT") == "crypto"
    assert asset_bucket("XAUUSDT") == "commodities"
    assert asset_bucket("CLUSDT") == "commodities"

    assert gate.allow("crypto", 1000.0)
    gate.mark("crypto", 1000.0)
    assert not gate.allow("crypto", 1100.0)
    assert gate.remaining("crypto", 1100.0) == 200.0
    # a gold setup must NOT be blocked by a BTC alert
    assert gate.allow("commodities", 1100.0)
    gate.mark("commodities", 1100.0)
    assert not gate.allow("commodities", 1200.0)
    assert gate.allow("crypto", 1300.0)
