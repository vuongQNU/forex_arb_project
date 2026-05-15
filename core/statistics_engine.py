"""Rolling stats for the dashboard and feed-speed reports."""
from collections import defaultdict
from typing import Optional

from storage.models import Tick, GapSnapshot
from utils.math_utils import RollingStats


class StatisticsEngine:
    """One stats bundle per broker, plus a global gap-history bundle."""

    def __init__(self, window: int = 1000):
        self.window = window
        self.spread: dict[str, RollingStats] = defaultdict(lambda: RollingStats(window))
        self.bid:    dict[str, RollingStats] = defaultdict(lambda: RollingStats(window))
        self.ask:    dict[str, RollingStats] = defaultdict(lambda: RollingStats(window))
        self.tick_count: dict[str, int] = defaultdict(int)
        self.gap_buy = RollingStats(window)
        self.gap_sell = RollingStats(window)
        self.signal_count_valid = 0
        self.signal_count_extreme = 0

    def on_tick(self, t: Tick):
        self.spread[t.broker].push(t.spread)
        self.bid[t.broker].push(t.bid)
        self.ask[t.broker].push(t.ask)
        self.tick_count[t.broker] += 1

    def on_gap(self, g: GapSnapshot):
        self.gap_buy.push(g.gap_buy)
        self.gap_sell.push(g.gap_sell)
        if g.status.startswith("VALID"):
            self.signal_count_valid += 1
        elif g.status == "EXTREME":
            self.signal_count_extreme += 1

    def snapshot(self) -> dict:
        def _bundle(s: RollingStats) -> dict:
            return {"mean": s.mean(), "min": s.min(), "max": s.max(), "n": s.count()}
        return {
            "spread": {b: _bundle(s) for b, s in self.spread.items()},
            "tick_count": dict(self.tick_count),
            "gap_buy": _bundle(self.gap_buy),
            "gap_sell": _bundle(self.gap_sell),
            "signal_count_valid": self.signal_count_valid,
            "signal_count_extreme": self.signal_count_extreme,
        }
