"""Pure, stateless signal detectors for the 5 kinds (sweep / momentum /
absorption / divergence / vwap).

Everything here is a pure function of `DetectionInputs` — no engine state, no
I/O, no clocks. That makes the exact live logic importable by the Phase 4
tick-replay backtester (`backtest_flow.py`) with zero duplication.

Levels are passed in as anchored `Level` objects (UTC daily high/low, PDH/PDL,
4H swing pivots) instead of a drifting rolling-24h high/low.
"""

from __future__ import annotations

from dataclasses import dataclass, field

NATURE_SWEEP = "連續市價吃單 (主動做市主力)"
NATURE_DEFENSE = "關鍵位強勢防守"


@dataclass(slots=True, frozen=True)
class SignalCandidate:
    """偵測器產出的候選訊號（尚未通過冷卻／間隔過濾）。"""

    kind: str
    direction: str
    nature: str
    notional: float
    qty: float
    trigger: str
    level_kind: str
    level_price: float
    level_text: str
    flow_share: float = 0.0
    flow_window: str = ""
    entry_mode: str = "market"


@dataclass(slots=True, frozen=True)
class WindowStats:
    """Snapshot of one FlowWindow (buy/sell notional + quantities + first price)."""

    buy: float = 0.0
    sell: float = 0.0
    buy_qty: float = 0.0
    sell_qty: float = 0.0
    first_price: float | None = None

    @property
    def total(self) -> float:
        return self.buy + self.sell

    @property
    def delta(self) -> float:
        return self.buy - self.sell


@dataclass(slots=True, frozen=True)
class Level:
    """An anchored structural level."""

    kind: str   # "high" / "low"
    price: float
    label: str = ""  # e.g. "日內高", "前日高", "4H 擺動高"


@dataclass(slots=True, frozen=True)
class DetectionInputs:
    price: float
    atr: float
    taker_buy: bool
    notional: float
    qty: float
    high_24h: float
    low_24h: float
    levels: tuple[Level, ...]
    sweep: WindowStats
    momentum: WindowStats
    divergence: WindowStats
    # dynamic thresholds (z-score / volume calibrated by the caller)
    block_usd: float
    window_usd: float
    momentum_usd: float
    absorption_usd: float
    divergence_usd: float
    momentum_share: float
    absorption_range_pct: float
    divergence_price_pct: float
    proximity_pct: float
    breakout_cushion_atr: float
    # vwap
    vwap: float = 0.0
    vwap_sigma: float = 0.0
    vwap_trend: float = 0.0
    vwap_sigma_entry: float = 2.8
    vwap_approach_sigma: float = 0.35
    enable_sweep: bool = True
    enable_momentum: bool = True
    enable_absorption: bool = True
    enable_divergence: bool = True
    enable_vwap: bool = True


@dataclass(slots=True)
class DetectionResult:
    candidates: list[SignalCandidate] = field(default_factory=list)
    suppressed_sr: int = 0
    suppressed_cushion: int = 0


# --------------------------------------------------------------------- #
def _level_text(level_kind: str, direction: str, level_price: float, entry_price: float) -> str:
    """關鍵位置文字（依進場價相對關鍵位的實際位置選詞，避免語意矛盾）。"""
    if level_kind == "high" and direction == "long":
        verb = "突破" if entry_price >= level_price else "測試"
        return f"{verb}前高阻力位 ${level_price:,.2f}"
    if level_kind == "low" and direction == "short":
        verb = "跌破" if entry_price <= level_price else "測試"
        return f"{verb}前低支撐位 ${level_price:,.2f}"
    if level_kind == "high":
        return f"防禦前高阻力位 ${level_price:,.2f}"
    return f"測試前低支撐位 ${level_price:,.2f}"


def _nearest(levels: tuple[Level, ...], price: float, proximity_pct: float, kind: str) -> Level | None:
    best: Level | None = None
    best_d = float("inf")
    for level in levels:
        if level.kind != kind or level.price <= 0:
            continue
        dist = abs(level.price - price) / level.price * 100.0
        if dist <= proximity_pct and dist < best_d:
            best, best_d = level, dist
    return best


def _in_zone(levels: tuple[Level, ...], price: float, kind: str, zone_pct: float, atr_band: float) -> Level | None:
    """Near a level either in % terms or within `atr_band` (used by divergence)."""
    best: Level | None = None
    best_d = float("inf")
    for level in levels:
        if level.kind != kind or level.price <= 0:
            continue
        abs_dist = abs(level.price - price)
        dist_pct = abs_dist / level.price * 100.0
        if dist_pct <= zone_pct or (atr_band > 0 and abs_dist <= atr_band):
            if dist_pct < best_d:
                best, best_d = level, dist_pct
    return best


def _level_suffix(level: Level) -> str:
    return f"（{level.label}）" if level.label else ""


# --------------------------------------------------------------------- #
# 1) Absorption — 5m total huge but price did not move, at a level, not broken
# --------------------------------------------------------------------- #
def detect_absorption(inp: DetectionInputs) -> tuple[list[SignalCandidate], int]:
    near_low = _nearest(inp.levels, inp.price, inp.proximity_pct, "low")
    near_high = _nearest(inp.levels, inp.price, inp.proximity_pct, "high")
    if not (near_low or near_high):
        return [], 0
    first_300 = inp.momentum.first_price
    move_300 = abs(inp.price - first_300) / first_300 * 100.0 if first_300 else float("inf")
    if inp.momentum.total < inp.absorption_usd or move_300 > inp.absorption_range_pct:
        return [], 0
    buy_dominant = inp.momentum.buy >= inp.momentum.sell
    out: list[SignalCandidate] = []
    if near_low is not None and inp.price > near_low.price and not buy_dominant:
        direction, level = "long", near_low
    elif near_high is not None and inp.price < near_high.price and buy_dominant:
        direction, level = "short", near_high
    else:
        return [], 0
    level_kind = level.kind
    share = (
        max(inp.momentum.buy, inp.momentum.sell) / inp.momentum.total
        if inp.momentum.total > 0
        else 0.0
    )
    out.append(
        SignalCandidate(
            kind="absorption",
            direction=direction,
            nature="關鍵位巨量吸收（掃單被接走）",
            notional=inp.momentum.total,
            qty=inp.momentum.buy_qty + inp.momentum.sell_qty,
            trigger="absorption",
            level_kind=level_kind,
            level_price=level.price,
            level_text=_level_text(level_kind, direction, level.price, inp.price) + _level_suffix(level),
            flow_share=share,
            flow_window="過去 5 分鐘",
        )
    )
    return out, 0


# --------------------------------------------------------------------- #
# 2) Divergence — 15m delta against price, near a 24h extreme zone
# --------------------------------------------------------------------- #
def detect_divergence(inp: DetectionInputs) -> tuple[list[SignalCandidate], int]:
    first_900 = inp.divergence.first_price
    delta_900 = inp.divergence.delta
    if not first_900 or abs(delta_900) < inp.divergence_usd:
        return [], 0
    div_share = (
        max(inp.divergence.buy, inp.divergence.sell) / inp.divergence.total
        if inp.divergence.total > 0
        else 0.0
    )
    move_900 = (inp.price - first_900) / first_900 * 100.0
    out: list[SignalCandidate] = []
    suppressed = 0
    atr_band = 0.5 * (inp.atr or 0.0)
    if delta_900 <= -inp.divergence_usd and move_900 >= inp.divergence_price_pct:
        level = _in_zone(inp.levels, inp.price, "high", 0.6, atr_band)
        if level is None:
            suppressed += 1
        else:
            out.append(
                SignalCandidate(
                    kind="divergence",
                    direction="short",
                    nature="量價背離（價漲量賣、疑似派發）",
                    notional=abs(delta_900),
                    qty=inp.divergence.sell_qty,
                    trigger="divergence",
                    level_kind="high",
                    level_price=level.price,
                    level_text=f"高位區 ${level.price:,.2f}{_level_suffix(level)}",
                    flow_share=div_share,
                    flow_window="過去 15 分鐘",
                )
            )
    elif delta_900 >= inp.divergence_usd and move_900 <= -inp.divergence_price_pct:
        level = _in_zone(inp.levels, inp.price, "low", 0.6, atr_band)
        if level is None:
            suppressed += 1
        else:
            out.append(
                SignalCandidate(
                    kind="divergence",
                    direction="long",
                    nature="量價背離（價跌量買、疑似吸籌）",
                    notional=abs(delta_900),
                    qty=inp.divergence.buy_qty,
                    trigger="divergence",
                    level_kind="low",
                    level_price=level.price,
                    level_text=f"低位區 ${level.price:,.2f}{_level_suffix(level)}",
                    flow_share=div_share,
                    flow_window="過去 15 分鐘",
                )
            )
    return out, suppressed


# --------------------------------------------------------------------- #
# 3) Momentum breakout — new 24h high/low with dominant one-sided flow
# --------------------------------------------------------------------- #
def detect_momentum(inp: DetectionInputs) -> tuple[list[SignalCandidate], int]:
    if inp.momentum.total <= 0:
        return [], 0
    delta_300 = inp.momentum.delta
    buy_share = inp.momentum.buy / inp.momentum.total
    cushion = inp.breakout_cushion_atr * inp.atr
    out: list[SignalCandidate] = []
    if delta_300 >= inp.momentum_usd and buy_share >= inp.momentum_share and inp.price >= inp.high_24h:
        if inp.high_24h > 0 and (inp.price - inp.high_24h) > cushion:
            return [], 1
        out.append(
            SignalCandidate(
                kind="momentum",
                direction="long",
                nature="動能突破（主動買壓制）",
                notional=inp.momentum.buy,
                qty=inp.momentum.buy_qty,
                trigger="momentum",
                level_kind="high",
                level_price=inp.high_24h,
                level_text=f"突破 24h 高點 ${inp.high_24h:,.2f}（新高效應）",
                flow_share=buy_share,
                flow_window="過去 5 分鐘",
            )
        )
    elif -delta_300 >= inp.momentum_usd and (1.0 - buy_share) >= inp.momentum_share and inp.price <= inp.low_24h:
        if inp.low_24h > 0 and (inp.low_24h - inp.price) > cushion:
            return [], 1
        out.append(
            SignalCandidate(
                kind="momentum",
                direction="short",
                nature="動能突破（主動賣壓制）",
                notional=inp.momentum.sell,
                qty=inp.momentum.sell_qty,
                trigger="momentum",
                level_kind="low",
                level_price=inp.low_24h,
                level_text=f"跌破 24h 低點 ${inp.low_24h:,.2f}（新低效應）",
                flow_share=1.0 - buy_share,
                flow_window="過去 5 分鐘",
            )
        )
    return out, 0


# --------------------------------------------------------------------- #
# 4) VWAP ± σ mean reversion (limit order at the band, trend-aligned)
# --------------------------------------------------------------------- #
def detect_vwap(inp: DetectionInputs) -> list[SignalCandidate]:
    if inp.vwap <= 0 or inp.vwap_sigma <= 0 or inp.vwap_trend <= 0:
        return []
    sigma = inp.vwap_sigma
    lower = inp.vwap - inp.vwap_sigma_entry * sigma
    upper = inp.vwap + inp.vwap_sigma_entry * sigma
    approach = inp.vwap_approach_sigma * sigma
    long_ok = inp.price > inp.vwap_trend and lower <= inp.price <= lower + approach
    short_ok = inp.price < inp.vwap_trend and upper - approach <= inp.price <= upper
    if not (long_ok or short_ok):
        return []
    direction = "long" if long_ok else "short"
    band = lower if long_ok else upper
    distance_atr = abs(inp.price - band) / inp.atr if inp.atr else 0.0
    return [
        SignalCandidate(
            kind="vwap",
            direction=direction,
            nature="VWAP σ 帶回歸（順勢回調，掛單成交）",
            notional=inp.momentum.total,
            qty=inp.momentum.buy_qty + inp.momentum.sell_qty,
            trigger="vwap",
            level_kind="low" if long_ok else "high",
            level_price=band,
            level_text=(
                f"VWAP ${inp.vwap:,.2f} 之 {inp.vwap_sigma_entry:g}σ "
                f"{'下' if long_ok else '上'}軌 ${band:,.2f}"
                f"（距現價 {distance_atr:.2f}×ATR）"
            ),
            flow_share=0.0,
            flow_window="4h VWAP σ",
            entry_mode="limit",
        )
    ]


# --------------------------------------------------------------------- #
# 5) Sweep — single block or 60s same-side flow at an anchored level
# --------------------------------------------------------------------- #
def detect_sweep(inp: DetectionInputs) -> tuple[list[SignalCandidate], int]:
    single_hit = inp.notional >= inp.block_usd
    side_flow = inp.sweep.buy if inp.taker_buy else inp.sweep.sell
    window_hit = side_flow >= inp.window_usd
    if not (single_hit or window_hit):
        return [], 0
    near_low = _nearest(inp.levels, inp.price, inp.proximity_pct, "low")
    near_high = _nearest(inp.levels, inp.price, inp.proximity_pct, "high")
    if not (near_low or near_high):
        return [], 1
    if near_low is not None and near_high is not None:
        level = (
            near_low
            if abs(inp.price - near_low.price) / near_low.price <= abs(inp.price - near_high.price) / near_high.price
            else near_high
        )
    else:
        level = near_low or near_high
    assert level is not None
    level_kind = level.kind
    direction = "long" if inp.taker_buy else "short"
    nature = (
        NATURE_DEFENSE
        if (direction == "long" and level_kind == "low") or (direction == "short" and level_kind == "high")
        else NATURE_SWEEP
    )
    if window_hit:
        notional_out = side_flow
        qty_out = inp.sweep.buy_qty if inp.taker_buy else inp.sweep.sell_qty
    else:
        notional_out = inp.notional
        qty_out = inp.qty
    share = side_flow / inp.sweep.total if window_hit and inp.sweep.total > 0 else 1.0
    return [
        SignalCandidate(
            kind="sweep",
            direction=direction,
            nature=nature,
            notional=notional_out,
            qty=qty_out,
            trigger="window_flow" if window_hit else "single_block",
            level_kind=level_kind,
            level_price=level.price,
            level_text=_level_text(level_kind, direction, level.price, inp.price) + _level_suffix(level),
            flow_share=share,
            flow_window="過去 60 秒",
        )
    ], 0


# --------------------------------------------------------------------- #
def detect_all(inp: DetectionInputs) -> DetectionResult:
    """Run all enabled detectors in the live order (absorption → … → sweep)."""
    result = DetectionResult()
    if inp.enable_absorption:
        cands, sup = detect_absorption(inp)
        result.candidates.extend(cands)
        result.suppressed_sr += sup
    if inp.enable_divergence:
        cands, sup = detect_divergence(inp)
        result.candidates.extend(cands)
        result.suppressed_sr += sup
    if inp.enable_momentum:
        cands, sup = detect_momentum(inp)
        result.candidates.extend(cands)
        result.suppressed_cushion += sup
    if inp.enable_vwap:
        result.candidates.extend(detect_vwap(inp))
    if inp.enable_sweep:
        cands, sup = detect_sweep(inp)
        result.candidates.extend(cands)
        result.suppressed_sr += sup
    return result
