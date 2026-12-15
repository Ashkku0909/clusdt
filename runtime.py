"""Shared runtime primitives: REST circuit breaker, alert budget, context healer,
atomic JSON writes.

Extracted from `binance_orderflow.py` (Phase 2 modular refactor). Everything here
is process-wide and must stay free of any dependency on the engine class
(`ContextHealer` talks to engines through duck-typing only).
"""

from __future__ import annotations

import json
import logging
import os
import re
import tempfile
import threading
import time
from collections import deque
from pathlib import Path
from typing import TYPE_CHECKING, Deque

if TYPE_CHECKING:  # pragma: no cover
    from binance_orderflow import OrderflowEngine

log = logging.getLogger(__name__)


# --------------------------------------------------------------------- #
# Atomic JSON persistence (Render free tier: disk can vanish mid-write)
# --------------------------------------------------------------------- #
def atomic_write_text(path: Path, text: str) -> None:
    """Write text atomically: temp file in same dir, fsync, os.replace."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def atomic_write_json(path: Path, payload, *, indent: int | None = None,
                      ensure_ascii: bool = False) -> None:
    atomic_write_text(path, json.dumps(payload, ensure_ascii=ensure_ascii, indent=indent))


# --------------------------------------------------------------------- #
# REST circuit breaker
# --------------------------------------------------------------------- #
class RestGate:
    """跨標的共享 REST 熔斷：任一標的遇到 418/429，全體暫停到封鎖結束。"""

    def __init__(self, default_ban_sec: float = 600.0) -> None:
        self._lock = threading.Lock()
        self._blocked_until = 0.0
        self._last_ban_at = 0.0
        self.default_ban_sec = default_ban_sec

    def blocked(self) -> bool:
        with self._lock:
            return time.monotonic() < self._blocked_until

    def remaining(self) -> float:
        with self._lock:
            return max(0.0, self._blocked_until - time.monotonic())

    def block_for(self, seconds: float) -> None:
        with self._lock:
            self._blocked_until = max(
                self._blocked_until, time.monotonic() + max(60.0, float(seconds))
            )
            self._last_ban_at = time.monotonic()

    def recent_ban(self, within_sec: float = 7200.0) -> bool:
        with self._lock:
            return self._last_ban_at > 0 and (time.monotonic() - self._last_ban_at) <= within_sec


def parse_ban_seconds(exc: Exception, default: float = 600.0) -> float | None:
    """從 418/429 錯誤訊息解析「banned until <epoch ms>」，回傳需要暫停的秒數。"""
    message = str(exc)
    lowered = message.lower()
    if ("418" not in message and "429" not in message and "banned" not in lowered
            and "too many requests" not in lowered):
        return None
    match = re.search(r"banned until (\d{10,})", message)
    if match:
        try:
            until = int(match.group(1)) / 1000.0
            return max(60.0, min(6 * 3600.0, until - time.time() + 30.0))
        except (TypeError, ValueError):
            pass
    return default


# --------------------------------------------------------------------- #
# Global alert budget
# --------------------------------------------------------------------- #
class AlertBudget:
    """全域警報預算（所有標的共用；防止多標的同時刷頻）。"""

    def __init__(self, max_per_hour: int) -> None:
        self.max_per_hour = max(0, int(max_per_hour))
        self._sent: Deque[float] = deque()
        self._lock = threading.Lock()

    def allow(self, clock: float) -> bool:
        """在 1 小時滾動窗內保留一個名額；超過上限回傳 False（0 = 不限）。"""
        if self.max_per_hour <= 0:
            return True
        with self._lock:
            while self._sent and clock - self._sent[0] > 3600.0:
                self._sent.popleft()
            if len(self._sent) >= self.max_per_hour:
                return False
            self._sent.append(clock)
            return True


# --------------------------------------------------------------------- #
# Context healer (single-flight repair queue)
# --------------------------------------------------------------------- #
class ContextHealer:
    """單飛上下文修復佇列：一次只修一個標的，避免 418 解封後全體同時打 REST。"""

    def __init__(self, interval_sec: float = 8.0) -> None:
        self.interval_sec = max(2.0, float(interval_sec))
        self._lock = threading.Lock()
        self._pending: dict[str, "OrderflowEngine"] = {}
        self._next_at = 0.0
        self._started = False
        self.repaired = 0

    def configure(self, interval_sec: float) -> None:
        self.interval_sec = max(2.0, float(interval_sec))

    def request(self, engine: "OrderflowEngine") -> None:
        with self._lock:
            self._pending.setdefault(engine.symbol, engine)
            if self._started:
                return
            self._started = True
        threading.Thread(target=self._loop, name="context-healer", daemon=True).start()

    def size(self) -> int:
        with self._lock:
            return len(self._pending)

    def pending_symbols(self) -> list[str]:
        with self._lock:
            return list(self._pending)

    def _loop(self) -> None:
        while True:
            time.sleep(1.0)
            try:
                self.step()
            except Exception:  # noqa: BLE001 - 背景執行緒不可中斷
                log.debug("上下文修復迴圈例外", exc_info=True)

    def step(self) -> None:
        """處理佇列中的下一個標的（若已到間隔時間）。"""
        now = time.monotonic()
        if now < self._next_at:
            return
        with self._lock:
            if not self._pending:
                return
            symbol = next(iter(self._pending))
            engine = self._pending.pop(symbol)
        if engine.gate.blocked():
            self._next_at = now + 15.0
            self.request(engine)
            return
        self._next_at = now + self.interval_sec
        engine._refresh_context(force=True)
        if engine.context is None:
            self.request(engine)
        else:
            self.repaired += 1


CONTEXT_HEALER = ContextHealer()


# --------------------------------------------------------------------- #
# Split global cooldown (crypto vs commodities)
# --------------------------------------------------------------------- #
class BucketGate:
    """Independent global min-gap per asset bucket (crypto / commodities).

    Correlated crypto majors firing together should suppress each other, but a
    gold setup should never be blocked by a BTC setup.
    """

    def __init__(self, min_gap_sec: float) -> None:
        self.min_gap_sec = float(min_gap_sec)
        self._lock = threading.Lock()
        self._last: dict[str, float] = {}

    def allow(self, bucket: str, clock: float) -> bool:
        with self._lock:
            return (clock - self._last.get(bucket, -1.0e9)) >= self.min_gap_sec

    def mark(self, bucket: str, clock: float) -> None:
        with self._lock:
            self._last[bucket] = max(self._last.get(bucket, -1.0e9), clock)

    def remaining(self, bucket: str, clock: float) -> float:
        with self._lock:
            return max(0.0, self.min_gap_sec - (clock - self._last.get(bucket, -1.0e9)))


# --------------------------------------------------------------------- #
# 5-second cross-symbol candidate aggregation buffer
# --------------------------------------------------------------------- #
class CandidateAggregator:
    """Hold candidates for `window_sec`, then dispatch only the best-scored one.

    When correlated symbols (e.g. BTC + ETH + SOL) fire within the same burst,
    subscribers should get a single highest-conviction card, not three.
    """

    def __init__(self, window_sec: float = 5.0) -> None:
        self.window_sec = float(window_sec)
        self._lock = threading.Lock()
        self._pending: list[tuple[int, float, object, object]] = []
        self._task = None
        self.dispatched = 0
        self.dropped = 0

    def submit(self, score: int, signal, enqueue_fn) -> None:
        with self._lock:
            self._pending.append((int(score), time.monotonic(), signal, enqueue_fn))

    def flush(self):
        """Take the highest-scored pending candidate; drop the rest."""
        with self._lock:
            if not self._pending:
                return None
            best = max(self._pending, key=lambda row: row[0])
            self.dropped += len(self._pending) - 1
            self._pending.clear()
        return best

    async def _run(self) -> None:
        import asyncio

        while True:
            await asyncio.sleep(self.window_sec)
            best = self.flush()
            if best is not None:
                _, _, signal, enqueue_fn = best
                try:
                    enqueue_fn(signal)
                    self.dispatched += 1
                except Exception:  # noqa: BLE001 - aggregator loop must not die
                    log.exception("候選聚合器派發失敗")

    def ensure_started(self) -> None:
        import asyncio

        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run())

    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)


CANDIDATE_AGGREGATOR = CandidateAggregator(window_sec=5.0)
