"""Lightweight rolling statistics. The pipeline computes these per tick, so they're hot."""
from collections import deque
from typing import Deque, Optional


class RollingStats:
    """Mean, min, max, stddev over a bounded window. O(1) amortized except for stddev which is O(N).

    Tip: don't call stddev() every tick — call it on the throttled stats-refresh path (e.g. 10Hz).
    """

    __slots__ = ("_w", "_sum", "_n")

    def __init__(self, maxlen: int = 1000):
        self._w: Deque[float] = deque(maxlen=maxlen)
        self._sum = 0.0
        self._n = 0

    def push(self, x: float) -> None:
        if len(self._w) == self._w.maxlen:
            self._sum -= self._w[0]
            self._n -= 1
        self._w.append(x)
        self._sum += x
        self._n += 1

    def mean(self) -> Optional[float]:
        return self._sum / self._n if self._n else None

    def min(self) -> Optional[float]:
        return min(self._w) if self._w else None

    def max(self) -> Optional[float]:
        return max(self._w) if self._w else None

    def count(self) -> int:
        return self._n

    def stddev(self) -> Optional[float]:
        if self._n < 2:
            return None
        m = self.mean()
        return (sum((x - m) ** 2 for x in self._w) / (self._n - 1)) ** 0.5

    def latest(self) -> Optional[float]:
        return self._w[-1] if self._w else None


def estimate_volatility_per_ms(price_window: Deque[tuple[float, float]]) -> float:
    """Given a deque of (timestamp_seconds, price), estimate stddev of price moves per ms.
    Returns 0 if window too small."""
    if len(price_window) < 10:
        return 0.0
    diffs = []
    items = list(price_window)
    for (t1, p1), (t2, p2) in zip(items, items[1:]):
        dt_ms = (t2 - t1) * 1000
        if dt_ms > 0:
            diffs.append(abs(p2 - p1) / (dt_ms ** 0.5))  # scale by sqrt(time) — Brownian
    if not diffs:
        return 0.0
    return sum(diffs) / len(diffs)
