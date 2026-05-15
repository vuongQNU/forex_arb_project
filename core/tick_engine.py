"""Tick router: takes ticks off the bridge and fans out to all consumers.

Also runs the periodic feed-classification update.
"""
import asyncio
import logging
from typing import Callable

from storage.models import Tick

log = logging.getLogger(__name__)


class TickRouter:
    def __init__(self, gap_engine, latency_engine, stats_engine,
                 on_tick_storage: Callable[[Tick], None]):
        self.gap = gap_engine
        self.lat = latency_engine
        self.stats = stats_engine
        self.on_tick_storage = on_tick_storage

    async def handle_tick(self, tick: Tick):
        # Order matters: latency engine first so feed classification uses freshest data,
        # then gap engine which reads classification via set_feed_classification updates.
        self.lat.on_tick(tick)
        self.stats.on_tick(tick)
        try:
            self.on_tick_storage(tick)
        except Exception:
            log.exception("storage callback failed")
        await self.gap.on_tick(tick)


async def feed_classifier_loop(latency_engine, gap_engine, interval_sec: int,
                               broker_names: list[str]):
    """Every interval seconds: reclassify fast/slow broker."""
    while True:
        await asyncio.sleep(interval_sec)
        fast, slow, delay_ms, _ = latency_engine.feed_classification()
        if fast and slow:
            gap_engine.set_feed_classification(fast, slow, delay_ms)
