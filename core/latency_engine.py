"""Feed-delay measurement (which broker is faster) and execution-latency tracking."""
import asyncio
import logging
from collections import deque
from typing import Optional

from storage.models import Tick, LatencySample
from utils.math_utils import RollingStats

log = logging.getLogger(__name__)


class LatencyEngine:
    """For each broker, maintain a rolling window of recent ticks (local_timestamp_ns).
    On every tick from broker X, find the most-recent prior tick from broker Y and record the delta.
    Average delta over the window tells us who's leading.
    """

    WINDOW = 500
    MIN_SAMPLES_FOR_CLASSIFICATION = 100
    SIGNIFICANCE_MS = 5.0  # difference below this is "tie"

    def __init__(self):
        self._recent: dict[str, deque] = {}                # broker → deque[(local_ns, bid, ask)]
        self._delays: dict[tuple[str, str], RollingStats] = {}  # (from, to) → stats of (from - to) in ms
        self._exec: dict[str, RollingStats] = {}           # broker → execution_ms rolling
        self._lat_sample_cb = None

    def set_latency_callback(self, cb):
        """cb(LatencySample) called once per second per broker for storage."""
        self._lat_sample_cb = cb

    def on_tick(self, tick: Tick):
        rec = self._recent.setdefault(tick.broker, deque(maxlen=self.WINDOW))
        rec.append((tick.local_timestamp_ns, tick.bid, tick.ask))

        # For each other broker, compute "how far behind was the other broker when this tick arrived"
        for other_broker, other_rec in self._recent.items():
            if other_broker == tick.broker or not other_rec:
                continue
            other_last_ns = other_rec[-1][0]
            delay_ms = (tick.local_timestamp_ns - other_last_ns) / 1e6
            # positive => `tick.broker` is ahead of `other_broker`
            stats = self._delays.setdefault((tick.broker, other_broker), RollingStats(self.WINDOW))
            stats.push(delay_ms)

    def feed_classification(self) -> tuple[Optional[str], Optional[str], float, float]:
        """Returns (fast_broker, slow_broker, avg_delay_ms, confidence_0_1).
        Uses the bidirectional delay measurement to be robust.
        """
        brokers = list(self._recent.keys())
        if len(brokers) < 2:
            return (None, None, 0.0, 0.0)
        a, b = brokers[0], brokers[1]
        s_ab = self._delays.get((a, b)); s_ba = self._delays.get((b, a))
        if not s_ab or not s_ba or s_ab.count() < self.MIN_SAMPLES_FOR_CLASSIFICATION:
            return (None, None, 0.0, 0.0)
        # avg delay of (a vs b) — positive means a tends to arrive later than b's last tick,
        # i.e. b is faster. So `mean_ab > 0` and `mean_ba < 0` → b is fast.
        mean_ab = s_ab.mean() or 0.0
        mean_ba = s_ba.mean() or 0.0
        # if a leads, mean_ab should be negative (a's ticks come before b's)
        combined = mean_ba - mean_ab  # positive => a is faster
        if abs(combined) < self.SIGNIFICANCE_MS:
            return (None, None, abs(combined), 0.3)
        if combined > 0:
            fast, slow = a, b
        else:
            fast, slow = b, a
        # confidence: ratio of |diff| to stddev of one side
        sd = (s_ab.stddev() or 1.0)
        conf = min(1.0, abs(combined) / max(sd, 1.0))
        return (fast, slow, abs(combined), conf)

    def record_execution(self, broker: str, execution_ms: float):
        s = self._exec.setdefault(broker, RollingStats(200))
        s.push(execution_ms)

    def execution_stats(self, broker: str) -> tuple[Optional[float], Optional[float], Optional[float]]:
        s = self._exec.get(broker)
        if not s or s.count() == 0:
            return (None, None, None)
        return (s.mean(), s.min(), s.max())

    async def emit_periodic_samples(self, interval_sec: float = 1.0):
        """Background task: every interval, emit a LatencySample per broker for storage."""
        import time
        while True:
            await asyncio.sleep(interval_sec)
            if not self._lat_sample_cb:
                continue
            now = time.time()
            for broker in self._recent:
                # feed delay relative to whoever is "the other broker"
                others = [b for b in self._recent if b != broker]
                delay = None
                if others:
                    s = self._delays.get((broker, others[0]))
                    if s and s.count():
                        delay = s.mean()
                exec_mean = self._exec.get(broker).mean() if broker in self._exec else None
                try:
                    self._lat_sample_cb(LatencySample(
                        broker=broker, timestamp=now,
                        ping_ms=None, execution_ms=exec_mean, feed_delay_ms=delay))
                except Exception:
                    log.exception("lat_sample_cb failed")
