"""Unit tests for the 3-tier degradation ladder and split grading."""

from __future__ import annotations

import time

from binance_orderflow import OrderflowEngine, SEED_STALE_DAYS
from config import load_config
from market_context import FrameContext, MarketContext, grade_signal


def _engine_with_bars(symbol: str = "BTCUSDT") -> OrderflowEngine:
    cfg = load_config()
    engine = OrderflowEngine(cfg, symbol=symbol, dry_run=True)
    # 40 synthetic 4h bars + 60 1h bars so `ready()` is true without seed file
    rows4h = [[i * 14_400_000, 100, 101, 99, 100.5, 10, 1000, 6] for i in range(40)]
    rows1h = [[i * 3_600_000, 100, 101, 99, 100.5, 10, 1000, 6] for i in range(60)]
    engine.bars.load_seed({"4h": rows4h, "1h": rows1h})
    engine._local_bars_seeded = True
    return engine


def test_tier2_when_no_bars():
    cfg = load_config()
    engine = OrderflowEngine(cfg, symbol="BTCUSDT", dry_run=True)
    assert engine.degradation_tier() == 2
    assert engine._effective_min_grade() == "A"


def test_tier1_when_bars_but_flow_meta_missing():
    engine = _engine_with_bars()
    engine._flow_meta_at = 0.0
    assert engine.degradation_tier() == 1


def test_tier1_when_rest_blocked():
    engine = _engine_with_bars()
    engine._flow_meta_at = time.time()  # fresh
    assert engine.degradation_tier() == 0
    engine.gate.block_for(600)
    assert engine.degradation_tier() == 1


def test_tier0_healthy():
    engine = _engine_with_bars()
    engine._flow_meta_at = time.time()
    assert engine.degradation_tier() == 0
    assert engine._effective_min_grade() == engine.min_grade


def test_seed_staleness_escalates_grade():
    engine = _engine_with_bars()
    engine._flow_meta_at = time.time()
    engine._seed_age_days = SEED_STALE_DAYS + 1
    assert engine._effective_min_grade() == "A"


def _ctx(oi_matrix: str = "long_buildup", funding: float = 0.0) -> MarketContext:
    frames = {
        "1h": FrameContext("1h", 20.0, 20.0, 18.0, 1.0, 1_000_000, 0.0, "range"),
        "4h": FrameContext("4h", 20.0, 20.0, 18.0, 1.0, 1_000_000, 0.0, "range"),
        "1d": FrameContext("1d", 20.0, 20.0, 18.0, 1.0, 1_000_000, 0.0, "range"),
    }
    return MarketContext(
        symbol="BTCUSDT",
        price=100.0,
        funding_rate=funding,
        oi_now_usd=1e9,
        oi_change_15m_pct=0.1,
        oi_change_1h_pct=0.5,
        oi_matrix=oi_matrix,
        oi_matrix_label="多頭增倉",
        frames=frames,
    )


def test_degraded_grading_ignores_oi_bonus():
    ctx = _ctx(oi_matrix="long_buildup", funding=0.0)
    score_full, _, _ = grade_signal(ctx, "long", "momentum")
    score_deg, _, reasons_deg = grade_signal(ctx, "long", "momentum", degraded=True)
    assert score_deg == score_full - 10  # OI +10 removed
    assert any("降級模式" in r for r in reasons_deg)


def test_degraded_grading_ignores_funding_penalty():
    ctx = _ctx(oi_matrix="neutral", funding=0.002)
    score_full, _, _ = grade_signal(ctx, "long", "momentum")
    score_deg, _, _ = grade_signal(ctx, "long", "momentum", degraded=True)
    assert score_deg == score_full + 10  # funding −10 removed


def test_degraded_grading_is_deterministic():
    ctx = _ctx(oi_matrix="short_buildup", funding=-0.002)
    a = grade_signal(ctx, "short", "sweep", degraded=True)
    b = grade_signal(ctx, "short", "sweep", degraded=True)
    assert a == b
