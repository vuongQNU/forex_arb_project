"""Gap engine. On every new tick from either broker, compute Gap BUY / Gap SELL
against the most recent tick from the other broker. Forwards to signal callback.

The MinGap/MaxGap formula in references/formulas.md is:
    TotalCost   = Spread + Commission + Slippage
    SafetyBuffer = LatencyRisk + VolatilityRisk
    MinGap = TotalCost + SafetyBuffer
    MaxGap = TotalCost + SafetyBuffer + ExtremeGapLimit
"""
import logging
from typing import Awaitable, Callable, Optional

from storage.models import Tick, GapSnapshot

log = logging.getLogger("gap")


class GapEngine:
    def __init__(self, cost_cfg, safety_cfg):
        self.cost_cfg = cost_cfg
        self.safety_cfg = safety_cfg
        self._last: dict[str, Tick] = {}  # broker name → latest tick
        self._fast_broker: Optional[str] = None
        self._slow_broker: Optional[str] = None
        self._current_latency_ms: float = 0.0
        self._signal_cb: Optional[Callable[[GapSnapshot], Awaitable[None]]] = None
        self._gap_cb: Optional[Callable[[GapSnapshot], None]] = None

    def set_callbacks(self, signal_cb, gap_cb):
        """signal_cb: async fn called only for VALID status. gap_cb: sync fn called for every gap (for storage)."""
        self._signal_cb = signal_cb
        self._gap_cb = gap_cb

    def set_feed_classification(self, fast: Optional[str], slow: Optional[str], latency_ms: float):
        self._fast_broker = fast
        self._slow_broker = slow
        self._current_latency_ms = latency_ms

    async def on_tick(self, tick: Tick):
        self._last[tick.broker] = tick
        if len(self._last) < 2:
            return
        if self._fast_broker is None or self._slow_broker is None:
            # not yet classified; pick deterministic order so we still compute & store
            names = sorted(self._last.keys())
            fast, slow = names[0], names[1]
        else:
            fast, slow = self._fast_broker, self._slow_broker

        tf = self._last.get(fast); ts = self._last.get(slow)
        if tf is None or ts is None:
            return

        # Compute in points. Spreads are already in points; bid/ask differences need to be too.
        # The cleanest way: convert all bid/ask to points using a reference point size.
        # For XAUUSD with point=0.01, multiply by 100.
        # We assume both brokers use the same point size for the same symbol. If not, you
        # need to normalize per broker — left as TODO in mt5_broker (it knows _point).
        # For now, use simple price-difference math and rely on caller to provide spread in points.
        # We approximate: 1 point = 0.01 for XAUUSD-class assets.
        SCALE = 100.0  # 1 / 0.01

        gap_buy_points = (tf.bid - ts.ask) * SCALE
        gap_sell_points = (ts.bid - tf.ask) * SCALE

        total_cost = tf.spread + ts.spread + self.cost_cfg.commission_points + self.cost_cfg.slippage_points
        safety = self.safety_cfg.latency_risk_points + self.safety_cfg.volatility_risk_points
        min_gap = total_cost + safety
        max_gap = min_gap + self.safety_cfg.extreme_gap_points

        # Classify
        if gap_buy_points > max_gap or gap_sell_points > max_gap:
            status = "EXTREME"
        elif gap_buy_points > min_gap:
            status = "VALID_BUY"
        elif gap_sell_points > min_gap:
            status = "VALID_SELL"
        else:
            status = "INVALID"

        snap = GapSnapshot(
            timestamp=tick.local_timestamp,
            symbol=tick.symbol,
            fast_broker=fast,
            slow_broker=slow,
            bid_fast=tf.bid, ask_fast=tf.ask,
            bid_slow=ts.bid, ask_slow=ts.ask,
            spread_fast=tf.spread, spread_slow=ts.spread,
            gap_buy=gap_buy_points,
            gap_sell=gap_sell_points,
            min_gap=min_gap,
            max_gap=max_gap,
            status=status,
            latency_ms=self._current_latency_ms,
        )

        # gap_cb (storage): every snapshot
        if self._gap_cb is not None:
            try: self._gap_cb(snap)
            except Exception:
                log.exception("gap_cb failed")

        # gap.log gets every snapshot too — this is the dataset for tuning thresholds
        log.info("%s gap_buy=%+.0f gap_sell=%+.0f min=%.0f max=%.0f sp_f=%.0f sp_s=%.0f lat=%.0fms %s",
                 snap.status, snap.gap_buy, snap.gap_sell, snap.min_gap, snap.max_gap,
                 snap.spread_fast, snap.spread_slow, snap.latency_ms, "")

        # signal_cb: only valid signals
        if status in ("VALID_BUY", "VALID_SELL") and self._signal_cb is not None:
            try: await self._signal_cb(snap)
            except Exception:
                log.exception("signal_cb failed")

    def latest_snapshot_view(self) -> dict:
        """For the dashboard."""
        return {
            "brokers": {name: {"bid": t.bid, "ask": t.ask, "spread": t.spread} for name, t in self._last.items()},
            "fast": self._fast_broker, "slow": self._slow_broker,
            "latency_ms": self._current_latency_ms,
        }
