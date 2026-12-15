"""WS-native OHLCV / CVD bar aggregator — the zero-REST core.

Design goals (Render free tier: 0.1 vCPU, 512MB, 418-banned REST):
  * `on_trade()` is O(1): four interval buckets, integer arithmetic only.
  * Bars for 1m/1h/4h/1d are rolled in memory straight from `@trade` ticks.
  * All indicator math (ATR/ADX/VWAP σ/SMA/CVD) is derived from those bars,
    never from REST klines, so a 72h REST ban cannot starve the engine.
  * The aggregator can be seeded from the committed `baseline_seed.json`
    (key `bars`) so a cold start already has a usable lookback window.

Only the *closed* bars are exposed to indicator code — the currently forming
bar lives in `_current` and is never used for signals (no look-ahead).
"""

from __future__ import annotations

import math
from collections import deque
from typing import Iterable, Sequence

INTERVALS: tuple[str, ...] = ("1m", "1h", "4h", "1d")
INTERVAL_MS: dict[str, int] = {
    "1m": 60_000,
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
}
# Keep enough history for SMA200 on 4h and ADX(14) on 1d without wasting RAM.
MAX_BARS: dict[str, int] = {
    "1m": 240,
    "1h": 240,
    "4h": 260,
    "1d": 90,
}


class Bar:
    """One OHLCV bar. `t` = bucket open time in epoch ms."""

    __slots__ = ("t", "o", "h", "l", "c", "v", "qv", "tbv")

    def __init__(self, t: int, o: float, h: float, l: float, c: float,
                 v: float = 0.0, qv: float = 0.0, tbv: float = 0.0) -> None:
        self.t = t
        self.o = o
        self.h = h
        self.l = l
        self.c = c
        self.v = v          # base-asset volume
        self.qv = qv        # quote (USD) volume
        self.tbv = tbv      # taker-buy base volume

    def as_row(self) -> list[float]:
        r = lambda x: round(x, 8)  # noqa: E731 - compact seed rows
        return [self.t, r(self.o), r(self.h), r(self.l), r(self.c),
                r(self.v), r(self.qv), r(self.tbv)]

    def __repr__(self) -> str:  # pragma: no cover - debug aid
        return f"Bar({self.t}, o={self.o}, h={self.h}, l={self.l}, c={self.c}, v={self.v})"


# --------------------------------------------------------------------- #
# Pure indicator math (stateless, unit-testable)
# --------------------------------------------------------------------- #
def _wilder_smooth(seq: Sequence[float], period: int) -> list[float]:
    """Wilder smoothing seed = sum of first `period` values, then recursive."""
    if len(seq) < period:
        return []
    smoothed = [float(sum(seq[:period]))]
    for value in seq[period:]:
        smoothed.append(smoothed[-1] - smoothed[-1] / period + value)
    return smoothed


def atr_from_bars(bars: Sequence[Bar], period: int = 14) -> float:
    """ATR using Wilder's smoothing (matches `market_context.compute_atr_simple`)."""
    if len(bars) < period + 1:
        return 0.0
    trs: list[float] = []
    prev_close = bars[0].c
    for bar in bars[1:]:
        trs.append(max(bar.h - bar.l, abs(bar.h - prev_close), abs(bar.l - prev_close)))
        prev_close = bar.c
    if len(trs) < period:
        return 0.0
    atr = sum(trs[:period]) / period
    for tr in trs[period:]:
        atr += (tr - atr) / period
    return atr


def adx_from_bars(bars: Sequence[Bar], period: int = 14) -> tuple[float, float, float]:
    """ADX(14) → (adx, plus_di, minus_di). Returns zeros when history is short."""
    if len(bars) < period * 2 + 1:
        return 0.0, 0.0, 0.0
    trs: list[float] = []
    plus_dm: list[float] = []
    minus_dm: list[float] = []
    for index in range(1, len(bars)):
        high, low, prev_close = bars[index].h, bars[index].l, bars[index - 1].c
        up_move = high - bars[index - 1].h
        down_move = bars[index - 1].l - low
        plus_dm.append(up_move if up_move > down_move and up_move > 0 else 0.0)
        minus_dm.append(down_move if down_move > up_move and down_move > 0 else 0.0)
        trs.append(max(high - low, abs(high - prev_close), abs(low - prev_close)))

    tr_s = _wilder_smooth(trs, period)
    plus_s = _wilder_smooth(plus_dm, period)
    minus_s = _wilder_smooth(minus_dm, period)
    if not tr_s:
        return 0.0, 0.0, 0.0
    plus_di = [100.0 * p / t if t else 0.0 for p, t in zip(plus_s, tr_s)]
    minus_di = [100.0 * m / t if t else 0.0 for m, t in zip(minus_s, tr_s)]
    dx = [100.0 * abs(p - m) / (p + m) if (p + m) else 0.0 for p, m in zip(plus_di, minus_di)]
    if len(dx) < period:
        return 0.0, 0.0, 0.0
    adx = sum(dx[:period]) / period
    for value in dx[period:]:
        adx = (adx * (period - 1) + value) / period
    return adx, plus_di[-1], minus_di[-1]


def vwap_bands_from_bars(bars: Sequence[Bar], window: int = 20) -> tuple[float, float]:
    """Rolling VWAP + volume-weighted σ over the last `window` closed bars."""
    if window < 2 or len(bars) < window:
        return 0.0, 0.0
    segment = bars[-window:]
    total = sum(bar.v for bar in segment)
    if total <= 0:
        return 0.0, 0.0
    typical = [(bar.h + bar.l + bar.c) / 3.0 for bar in segment]
    vwap = sum(tp * bar.v for tp, bar in zip(typical, segment)) / total
    var = sum(bar.v * (tp - vwap) ** 2 for tp, bar in zip(typical, segment)) / total
    return vwap, math.sqrt(max(var, 0.0))


def sma_from_bars(bars: Sequence[Bar], period: int) -> float:
    if period < 1 or len(bars) < period:
        return 0.0
    return sum(bar.c for bar in bars[-period:]) / period


def cvd_usd_from_bars(bars: Sequence[Bar], lookback: int = 20) -> float:
    """Σ (2·takerBuy − volume) × close over the last `lookback` bars (USD)."""
    total = 0.0
    for bar in bars[-lookback:]:
        total += (2.0 * bar.tbv - bar.v) * bar.c
    return total


# --------------------------------------------------------------------- #
# Aggregator
# --------------------------------------------------------------------- #
class LocalBarAggregator:
    """Rolls `@trade` ticks into 1m/1h/4h/1d bars in O(1) per tick.

    Seeded from `baseline_seed.json["bars"]` (see `dump_baseline_seed`), then
    updated live. `closed(interval)` never includes the still-forming bar.
    """

    __slots__ = ("symbol", "_series", "_current", "_dirty", "_last_trade_ms", "_closed_count")

    def __init__(self, symbol: str) -> None:
        self.symbol = symbol
        self._series: dict[str, deque[Bar]] = {
            interval: deque(maxlen=MAX_BARS[interval]) for interval in INTERVALS
        }
        self._current: dict[str, Bar | None] = {interval: None for interval in INTERVALS}
        self._dirty: set[str] = set()
        self._last_trade_ms = 0
        self._closed_count = 0

    # --- seeding ------------------------------------------------------ #
    def load_seed(self, bars: dict[str, Iterable[Sequence[float]]]) -> int:
        """Load closed bars from the committed seed. Rows: [t,o,h,l,c,v,qv,tbv]."""
        loaded = 0
        for interval, rows in (bars or {}).items():
            if interval not in self._series:
                continue
            series = self._series[interval]
            for row in rows:
                if len(row) < 8:
                    continue
                try:
                    bar = Bar(int(row[0]), float(row[1]), float(row[2]), float(row[3]),
                              float(row[4]), float(row[5]), float(row[6]), float(row[7]))
                except (TypeError, ValueError):
                    continue
                series.append(bar)
                loaded += 1
            if series:
                self._last_trade_ms = max(self._last_trade_ms, series[-1].t)
                self._dirty.add(interval)
        return loaded

    # --- live updates ------------------------------------------------- #
    def on_trade(self, ts_ms: int, price: float, qty: float, is_buy: bool) -> None:
        """Consume one trade. O(1): no iteration, no allocation beyond first tick."""
        notional = price * qty
        self._last_trade_ms = ts_ms if ts_ms > self._last_trade_ms else self._last_trade_ms
        for interval in INTERVALS:
            bucket = ts_ms - (ts_ms % INTERVAL_MS[interval])
            cur = self._current[interval]
            if cur is None or cur.t != bucket:
                if cur is not None:
                    self._series[interval].append(cur)
                    self._dirty.add(interval)
                    self._closed_count += 1
                cur = Bar(bucket, price, price, price, price)
                self._current[interval] = cur
            if price > cur.h:
                cur.h = price
            if price < cur.l:
                cur.l = price
            cur.c = price
            cur.v += qty
            cur.qv += notional
            if is_buy:
                cur.tbv += qty

    # --- read helpers ------------------------------------------------- #
    def closed(self, interval: str) -> list[Bar]:
        return list(self._series[interval])

    def closed_count(self, interval: str) -> int:
        return len(self._series[interval])

    def last_closed(self, interval: str) -> Bar | None:
        series = self._series[interval]
        return series[-1] if series else None

    def forming(self, interval: str) -> Bar | None:
        return self._current[interval]

    def take_dirty(self) -> set[str]:
        """Return and clear the set of intervals that closed a bar since last call."""
        dirty, self._dirty = self._dirty, set()
        return dirty

    # --- anchored structural levels ----------------------------------- #
    def daily_levels(self) -> dict[str, float]:
        """Anchored UTC daily high/low + previous-day high/low (PDH/PDL)."""
        closed = self._series["1d"]
        forming = self._current.get("1d")
        out = {"daily_high": 0.0, "daily_low": 0.0, "pdh": 0.0, "pdl": 0.0}
        if closed:
            out["pdh"] = closed[-1].h
            out["pdl"] = closed[-1].l
        if forming is not None:
            out["daily_high"], out["daily_low"] = forming.h, forming.l
        elif closed:
            out["daily_high"], out["daily_low"] = closed[-1].h, closed[-1].l
        return out

    def swing_pivots(self, lookback: int = 24, wing: int = 2) -> tuple[float, float]:
        """Most recent confirmed 4H fractal pivots (high, low) within `lookback` bars."""
        bars = list(self._series["4h"])[-lookback:]
        if len(bars) < wing * 2 + 1:
            return 0.0, 0.0
        pivot_high = 0.0
        pivot_low = 0.0
        for i in range(len(bars) - 1 - wing, wing - 1, -1):
            b = bars[i]
            if all(b.h > bars[j].h for j in range(i - wing, i + wing + 1) if j != i):
                pivot_high = b.h
                break
        for i in range(len(bars) - 1 - wing, wing - 1, -1):
            b = bars[i]
            if all(b.l < bars[j].l for j in range(i - wing, i + wing + 1) if j != i):
                pivot_low = b.l
                break
        if pivot_high <= 0.0:
            pivot_high = max(b.h for b in bars)
        if pivot_low <= 0.0:
            pivot_low = min(b.l for b in bars)
        return pivot_high, pivot_low

    def anchored_levels(self) -> dict[str, float]:
        """All anchored levels in one call (daily / PDH-PDL / 4H swing pivots)."""
        levels = dict(self.daily_levels())
        swing_high, swing_low = self.swing_pivots()
        levels["swing_high"] = swing_high
        levels["swing_low"] = swing_low
        return levels

    def marks(self) -> dict[str, int]:
        """Lightweight checkpoint for persistence."""
        return {interval: (self._series[interval][-1].t if self._series[interval] else 0)
                for interval in INTERVALS}

    def dump(self) -> dict[str, list[list[float]]]:
        """Serialise closed bars to the seed row format (compact, for disk/seed)."""
        out: dict[str, list[list[float]]] = {}
        for interval in INTERVALS:
            if interval == "1m":
                continue  # 1m bars are cheap to rebuild; skip to keep seeds small
            rows = [bar.as_row() for bar in self._series[interval]]
            if rows:
                out[interval] = rows
        # include the forming bar so a restart doesn't lose up to one bucket of volume
        for interval in ("1h", "4h", "1d"):
            cur = self._current.get(interval)
            if cur is not None and cur.v > 0:
                out.setdefault(interval, []).append(cur.as_row())
        return out

    # --- indicator convenience ---------------------------------------- #
    def atr(self, interval: str, period: int = 14) -> float:
        return atr_from_bars(list(self._series[interval]), period)

    def adx(self, interval: str, period: int = 14) -> tuple[float, float, float]:
        return adx_from_bars(list(self._series[interval]), period)

    def vwap_bands(self, interval: str = "4h", window: int = 20) -> tuple[float, float]:
        return vwap_bands_from_bars(list(self._series[interval]), window)

    def sma(self, interval: str, period: int) -> float:
        return sma_from_bars(list(self._series[interval]), period)

    def cvd(self, interval: str, lookback: int = 20) -> float:
        return cvd_usd_from_bars(list(self._series[interval]), lookback)

    def ready(self, min_4h: int = 30) -> bool:
        """True when there is enough closed history to compute 4h indicators."""
        return self.closed_count("4h") >= min_4h

    def range_24h(self) -> tuple[float, float, float]:
        """(low, high, quote_volume) over the last 24 hourly bars + the forming bar."""
        hours = list(self._series["1h"])[-24:]
        forming = self._current["1h"]
        if forming is not None:
            hours = hours[1:] + [forming] if len(hours) >= 24 else hours + [forming]
        if not hours:
            return 0.0, 0.0, 0.0
        low = min(bar.l for bar in hours)
        high = max(bar.h for bar in hours)
        qv = sum(bar.qv for bar in hours)
        return low, high, qv

    def synth_snapshot(self, symbol: str):
        """Build a `MarketSnapshot`-compatible tuple from local bars (24h from 1h bars)."""
        low, high, qv = self.range_24h()
        last = self._current["1h"].c if self._current["1h"] else (
            self._series["1h"][-1].c if self._series["1h"] else 0.0
        )
        if low <= 0 or high <= 0 or last <= 0:
            return None
        return {
            "last_price": last,
            "low_24h": low,
            "high_24h": high,
            "quote_volume_24h": qv,
        }
