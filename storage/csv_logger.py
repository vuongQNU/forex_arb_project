"""Append-only CSV logger with daily rotation.

One file per (kind, date). Files are line-buffered so a crash loses at most the in-flight line.
"""
import csv
import logging
import os
from datetime import datetime, timezone
from typing import TextIO

from storage.models import Tick, GapSnapshot, LatencySample, OrderResult

log = logging.getLogger(__name__)


class CSVLogger:
    HEADERS = {
        "tick":    ["timestamp", "local_timestamp", "broker", "symbol", "bid", "ask", "spread"],
        "gap":     ["timestamp", "symbol", "fast_broker", "slow_broker",
                    "bid_fast", "ask_fast", "bid_slow", "ask_slow",
                    "spread_fast", "spread_slow",
                    "gap_buy", "gap_sell", "min_gap", "max_gap", "latency_ms", "status"],
        "latency": ["timestamp", "broker", "ping_ms", "execution_ms", "feed_delay_ms"],
        "trade":   ["timestamp", "ticket", "broker", "side", "volume",
                    "requested_price", "fill_price", "slippage_points",
                    "send_time", "fill_time", "execution_ms", "retcode", "comment"],
    }

    DIRS = {"tick": "ticks", "gap": "gaps", "latency": "latency", "trade": "trades"}

    def __init__(self, base_dir: str):
        self.base = base_dir
        self._files: dict[str, tuple[TextIO, csv.writer, str]] = {}

    def write_tick(self, t: Tick):
        self._writer(f"tick:{t.broker}", "tick").writerow(
            [t.timestamp, t.local_timestamp, t.broker, t.symbol, t.bid, t.ask, t.spread])

    def write_gap(self, g: GapSnapshot):
        self._writer("gap:all", "gap").writerow(
            [g.timestamp, g.symbol, g.fast_broker, g.slow_broker,
             g.bid_fast, g.ask_fast, g.bid_slow, g.ask_slow,
             g.spread_fast, g.spread_slow,
             g.gap_buy, g.gap_sell, g.min_gap, g.max_gap, g.latency_ms, g.status])

    def write_latency(self, l: LatencySample):
        self._writer(f"latency:{l.broker}", "latency").writerow(
            [l.timestamp, l.broker, l.ping_ms, l.execution_ms, l.feed_delay_ms])

    def write_trade(self, o: OrderResult, ts: float):
        self._writer(f"trade:{o.broker}", "trade").writerow(
            [ts, o.ticket, o.broker, o.side, o.volume,
             o.requested_price, o.fill_price, o.slippage_points,
             o.send_time, o.fill_time, o.execution_ms, o.retcode, o.comment])

    def _writer(self, key: str, kind: str) -> csv.writer:
        today = datetime.now(timezone.utc).strftime("%Y%m%d")
        existing = self._files.get(key)
        if existing and existing[2] == today:
            return existing[1]
        if existing:
            try: existing[0].close()
            except Exception: pass
        # filename: ticks-20260514-BrokerA.csv
        suffix = key.split(":", 1)[1] if ":" in key else "all"
        sub = self.DIRS[kind]
        os.makedirs(os.path.join(self.base, sub), exist_ok=True)
        prefix = sub  # ticks/gaps/latency/trades
        if kind == "gap" or suffix == "all":
            fname = f"{prefix}-{today}.csv"
        else:
            fname = f"{prefix}-{today}-{suffix}.csv"
        path = os.path.join(self.base, sub, fname)
        new_file = not os.path.exists(path)
        fp = open(path, "a", newline="", buffering=1, encoding="utf-8")
        w = csv.writer(fp)
        if new_file:
            w.writerow(self.HEADERS[kind])
        self._files[key] = (fp, w, today)
        return w

    def close(self):
        for fp, _, _ in self._files.values():
            try: fp.close()
            except Exception: pass
        self._files.clear()
