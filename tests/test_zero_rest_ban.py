"""Simulated 48h REST ban: the zero-REST core must keep producing context and grading.

This is the regression test for the 2026-12-15 outage (context 34–59h stale →
every candidate dropped).
"""

from __future__ import annotations

import json
import time
from pathlib import Path

from binance_orderflow import BASELINE_SEED_PATH, OrderflowEngine, TradeEvent
from config import load_config


def _engine_from_seed(symbol: str = "BTCUSDT") -> OrderflowEngine:
    cfg = load_config()
    engine = OrderflowEngine(cfg, symbol=symbol, dry_run=True)
    engine._load_baseline()
    return engine


def test_seed_contains_bar_history():
    assert BASELINE_SEED_PATH.exists()
    raw = json.loads(Path(BASELINE_SEED_PATH).read_text(encoding="utf-8"))
    assert "BTCUSDT" in raw
    bars = raw["BTCUSDT"].get("bars") or {}
    assert len(bars.get("4h", [])) >= 40, "seed must carry 4h bars for SMA/VWAP"
    assert len(bars.get("1h", [])) >= 30
    assert len(bars.get("1d", [])) >= 30


def test_48h_ban_keeps_context_and_indicators_alive():
    engine = _engine_from_seed()
    # Simulate a long 418 ban: REST blocked for 48h, no REST context ever fetched.
    engine.gate.block_for(48 * 3600)
    engine.context = None
    engine._flow_meta_at = 0.0

    assert engine.degradation_tier() == 1, "bars are healthy → Tier 1, not Tier 2"
    assert engine.atr and engine.atr > 0
    assert engine.vwap > 0 and engine.vwap_sigma > 0

    ctx, _age = engine._effective_context()
    assert ctx is not None, "synthetic context must exist during a REST ban"
    assert set(ctx.frames) >= {"1h", "4h", "1d"}

    # Feed ticks at a sample of prices around the last price.
    base = engine.snapshot.last_price
    now_ms = int(time.time() * 1000)
    for i in range(200):
        price = base * (1.0 + (i % 21 - 10) * 0.0005)
        event = TradeEvent(trade_time_ms=now_ms + i * 50, price=price, qty=0.01, taker_buy=i % 2 == 0)
        engine.process_trade(event)

    assert engine.stats["suppressed_context"] == 0, "REST ban must not suppress on context"
    assert engine._effective_min_grade() == "A", "degraded tier escalates the grade gate"


def test_synthetic_context_is_labelled_and_neutral():
    engine = _engine_from_seed()
    engine.context = None
    engine._restore_cached_context = lambda: None  # no disk/seed context at all
    engine._flow_meta_at = 0.0
    ctx, age = engine._effective_context()
    assert ctx is not None
    assert ctx.oi_matrix == "neutral"
    assert ctx.funding_rate == 0.0
    assert age == 0.0
