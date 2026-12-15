"""Rolling flow statistics for adaptive (Z-score) flow thresholds.

Static 24h-volume multipliers do not adapt to session (Asia vs US) or asset
class (crypto vs metals/oil). We keep an O(1) incremental mean/σ of the same
window's flow and trigger when current flow is `z` standard deviations above
the trailing mean, with a floor.

Cold start (fewer than `min_samples`) → caller falls back to the
volume-calibrated thresholds.
"""

from __future__ import annotations

from collections import deque


class RollingZScore:
    """Incremental mean/σ over a bounded sample window (O(1) per observe)."""

    __slots__ = ("_maxlen", "_min_samples", "_samples", "_sum", "_sumsq")

    def __init__(self, maxlen: int = 120, min_samples: int = 20) -> None:
        self._maxlen = max(2, int(maxlen))
        self._min_samples = max(2, int(min_samples))
        self._samples: deque[float] = deque(maxlen=self._maxlen)
        self._sum = 0.0
        self._sumsq = 0.0

    def observe(self, value: float) -> None:
        if self._samples and len(self._samples) == self._maxlen:
            old = self._samples[0]
            self._sum -= old
            self._sumsq -= old * old
        self._samples.append(value)
        self._sum += value
        self._sumsq += value * value

    def count(self) -> int:
        return len(self._samples)

    def ready(self) -> bool:
        return len(self._samples) >= self._min_samples

    def mean(self) -> float:
        n = len(self._samples)
        return self._sum / n if n else 0.0

    def std(self) -> float:
        n = len(self._samples)
        if n < 2:
            return 0.0
        mean = self._sum / n
        var = self._sumsq / n - mean * mean
        return var ** 0.5 if var > 0 else 0.0

    def z(self, value: float) -> float | None:
        if not self.ready():
            return None
        std = self.std()
        if std <= 0:
            return None
        return (value - self.mean()) / std

    def threshold(self, z_mult: float, floor: float) -> float | None:
        """`mean + z_mult*std`, bounded below by `floor`; None when not ready."""
        if not self.ready():
            return None
        std = self.std()
        if std <= 0:
            return None
        return max(floor, self.mean() + z_mult * std)
