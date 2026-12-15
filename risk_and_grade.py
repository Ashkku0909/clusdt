"""Entry / stop / take-profit math, asset-class distance floors, and the
split grading profiles (trend vs fade).

Pure functions only — no engine state, no I/O. Imported by
`binance_orderflow.py` (engine) and safe for the Phase 4 replay backtester.
"""

from __future__ import annotations

from dataclasses import dataclass

# --------------------------------------------------------------------- #
# Asset classes & distance floors
# --------------------------------------------------------------------- #
METAL_SYMBOLS = frozenset({"XAUUSDT", "XAGUSDT"})
ALT_SYMBOLS = frozenset({"CLUSDT", "SOLUSDT", "XRPUSDT", "LINKUSDT", "ENAUSDT"})

# Crypto bucket vs Commodities bucket for the global cooldown gate.
CRYPTO_SYMBOLS = frozenset({"BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "BNBUSDT"})
COMMODITY_SYMBOLS = frozenset({"XAUUSDT", "XAGUSDT", "CLUSDT"})


def asset_class(symbol: str) -> str:
    code = (symbol or "").upper()
    if code in METAL_SYMBOLS:
        return "metals"
    if code in ALT_SYMBOLS:
        return "alts"
    return "majors"


def asset_bucket(symbol: str) -> str:
    """Global-cooldown bucket: crypto vs commodities (independent gaps)."""
    code = (symbol or "").upper()
    if code in COMMODITY_SYMBOLS:
        return "commodities"
    return "crypto"


@dataclass(slots=True, frozen=True)
class DistanceFloors:
    min_tp1_pct: float
    min_sl_pct: float


def distance_floors(
    symbol: str,
    *,
    metals: tuple[float, float] = (0.55, 0.65),
    majors: tuple[float, float] = (0.85, 1.00),
    alts: tuple[float, float] = (1.20, 1.40),
) -> DistanceFloors:
    cls = asset_class(symbol)
    tp1, sl = {"metals": metals, "majors": majors, "alts": alts}[cls]
    return DistanceFloors(min_tp1_pct=tp1, min_sl_pct=sl)


# --------------------------------------------------------------------- #
# Grading profiles
# --------------------------------------------------------------------- #
# Trend-following set: momentum & sweep reward trend alignment + ADX and keep
# the counter-trend hard veto.
# Mean-reversion / fade set: vwap, absorption, divergence do NOT get the
# ADX<18 chop penalty and do NOT get the 1d+4h counter-trend veto
# (vwap keeps its own 4H SMA200 alignment filter at the detector level).
TREND_KINDS = frozenset({"momentum", "sweep"})
FADE_KINDS = frozenset({"vwap", "absorption", "divergence"})


def grading_profile(kind: str) -> str:
    return "trend" if kind in TREND_KINDS else "fade"


# --------------------------------------------------------------------- #
# Entry / SL / TP plan
# --------------------------------------------------------------------- #
@dataclass(slots=True, frozen=True)
class LevelPlan:
    entry_low: float
    entry_high: float
    entry_price: float      # reference used for %/R maths (limit price or spot)
    stop_loss: float
    tp1: float
    tp2: float
    tp3: float
    entry_mode: str         # "market" | "limit"
    spot_price: float
    validity_note: str = ""
    stop_units: str = "ATR"  # "ATR" or "σ" (card label)


def plan_levels(
    *,
    kind: str,
    direction: str,
    price: float,
    atr: float,
    level_price: float,
    atr_mult: float,
    tp1_mult: float,
    tp2_mult: float,
    tp3_mult: float,
    min_tp1_pct: float,
    min_sl_pct: float,
    passive: bool = False,
    vwap: float = 0.0,
    vwap_sigma: float = 0.0,
    vwap_sigma_entry: float = 2.8,
    vwap_sigma_stop: float = 1.0,
) -> tuple[LevelPlan | None, str]:
    """Return (plan, reject_reason). `reject_reason` is "" on success.

    reject_reason ∈ {"tp", "entry", "invalid"}.
    """
    long_side = direction == "long"
    if atr <= 0 and kind != "vwap":
        return None, "invalid"

    # ---------------- VWAP σ band (limit order) ----------------
    if kind == "vwap":
        if vwap <= 0 or vwap_sigma <= 0 or level_price <= 0:
            return None, "invalid"
        limit_price = level_price
        stop_dist = max(vwap_sigma_stop * vwap_sigma, min_sl_pct / 100.0 * limit_price)
        tp1 = vwap
        tp2 = vwap + vwap_sigma if long_side else vwap - vwap_sigma
        tp3 = (
            vwap + vwap_sigma_entry * vwap_sigma
            if long_side
            else vwap - vwap_sigma_entry * vwap_sigma
        )
        tp1_dist_pct = abs(tp1 - limit_price) / limit_price * 100.0
        if tp1_dist_pct < min_tp1_pct:
            return None, "tp"
        if tp1_dist_pct > 12.0:
            return None, "tp"
        stop_loss = limit_price - stop_dist if long_side else limit_price + stop_dist
        pad = 0.10 * vwap_sigma
        return LevelPlan(
            entry_low=limit_price - pad,
            entry_high=limit_price + pad,
            entry_price=limit_price,
            stop_loss=stop_loss,
            tp1=tp1,
            tp2=tp2,
            tp3=tp3,
            entry_mode="limit",
            spot_price=price,
            validity_note="截至下一根 4H K 收盤",
            stop_units="σ",
        ), ""

    # ---------------- Passive limit retest (sweep / momentum) ----------------
    if passive and kind in ("sweep", "momentum"):
        if level_price <= 0:
            return None, "invalid"
        limit_price = level_price
        # retest zone around the broken pivot / level
        pad = 0.10 * atr
        entry_low, entry_high = limit_price - pad, limit_price + pad
        stop_dist = max(atr_mult * atr, min_sl_pct / 100.0 * limit_price)
        tp1_dist = max(tp1_mult * atr, min_tp1_pct / 100.0 * limit_price)
        tp2_dist = max(tp2_mult * atr, tp1_dist * 2.0)
        tp3_dist = max(tp3_mult * atr, tp1_dist * (tp3_mult / max(tp1_mult, 0.1)))
        if tp1_dist / limit_price * 100.0 > 8.0:
            return None, "tp"
        if long_side:
            stop_loss = limit_price - stop_dist
            tp1, tp2, tp3 = limit_price + tp1_dist, limit_price + tp2_dist, limit_price + tp3_dist
        else:
            stop_loss = limit_price + stop_dist
            tp1, tp2, tp3 = limit_price - tp1_dist, limit_price - tp2_dist, limit_price - tp3_dist
        return LevelPlan(
            entry_low=entry_low,
            entry_high=entry_high,
            entry_price=limit_price,
            stop_loss=stop_loss,
            tp1=tp1,
            tp2=tp2,
            tp3=tp3,
            entry_mode="limit",
            spot_price=price,
            validity_note="20 分鐘內有效",
            stop_units="ATR",
        ), ""

    # ---------------- Default market-bracket logic ----------------
    max_offset = 0.25 * atr
    if kind == "momentum":
        pull, push = 0.20, 0.05
    else:
        pull, push = 0.15, 0.10
    if long_side:
        entry_low, entry_high = price - pull * atr, price + push * atr
        if level_price > 0 and 0 <= (price - level_price) <= max_offset:
            entry_low = min(entry_low, level_price)
            entry_high = max(entry_high, level_price)
        if kind != "momentum" and level_price > 0 and (price - level_price) > max_offset:
            return None, "entry"
    else:
        entry_low, entry_high = price - push * atr, price + pull * atr
        if level_price > 0 and 0 <= (level_price - price) <= max_offset:
            entry_low = min(entry_low, level_price)
            entry_high = max(entry_high, level_price)
        if kind != "momentum" and level_price > 0 and (level_price - price) > max_offset:
            return None, "entry"

    stop_dist = max(atr_mult * atr, min_sl_pct / 100.0 * price)
    tp1_dist = max(tp1_mult * atr, min_tp1_pct / 100.0 * price)
    tp2_dist = max(tp2_mult * atr, tp1_dist * 2.0)
    tp3_dist = max(tp3_mult * atr, tp1_dist * (tp3_mult / max(tp1_mult, 0.1)))
    if tp1_dist / price * 100.0 > 8.0:
        return None, "tp"
    if long_side:
        stop_loss = min(price - stop_dist, entry_low - 0.30 * atr)
        tp1, tp2, tp3 = price + tp1_dist, price + tp2_dist, price + tp3_dist
    else:
        stop_loss = max(price + stop_dist, entry_high + 0.30 * atr)
        tp1, tp2, tp3 = price - tp1_dist, price - tp2_dist, price - tp3_dist
    return LevelPlan(
        entry_low=entry_low,
        entry_high=entry_high,
        entry_price=price,
        stop_loss=stop_loss,
        tp1=tp1,
        tp2=tp2,
        tp3=tp3,
        entry_mode="market",
        spot_price=price,
        validity_note="",
        stop_units="ATR",
    ), ""
