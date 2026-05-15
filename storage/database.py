"""SQLite store. Writes are queued and committed in batches by a background task.

Retention policy: each table keeps only the most recent MAX_ROWS_* rows.
A background cleanup task trims old rows every CLEANUP_INTERVAL_SEC seconds.
Trades are never deleted (precious execution records).
"""
import asyncio
import logging
import aiosqlite

from storage.models import Tick, GapSnapshot, LatencySample, OrderResult

log = logging.getLogger(__name__)

DDL = [
    """CREATE TABLE IF NOT EXISTS ticks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        broker TEXT NOT NULL, symbol TEXT NOT NULL,
        bid REAL NOT NULL, ask REAL NOT NULL, spread REAL NOT NULL,
        timestamp REAL NOT NULL, local_timestamp REAL NOT NULL
    )""",
    "CREATE INDEX IF NOT EXISTS idx_ticks_ts ON ticks(local_timestamp)",
    "CREATE INDEX IF NOT EXISTS idx_ticks_broker_ts ON ticks(broker, local_timestamp)",
    """CREATE TABLE IF NOT EXISTS gaps (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        gap_buy REAL NOT NULL, gap_sell REAL NOT NULL,
        min_gap REAL NOT NULL, max_gap REAL NOT NULL,
        fast_broker TEXT NOT NULL, slow_broker TEXT NOT NULL,
        status TEXT NOT NULL, timestamp REAL NOT NULL
    )""",
    "CREATE INDEX IF NOT EXISTS idx_gaps_ts ON gaps(timestamp)",
    "CREATE INDEX IF NOT EXISTS idx_gaps_status ON gaps(status)",
    """CREATE TABLE IF NOT EXISTS latency (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        broker TEXT NOT NULL, ping REAL, execution_ms REAL,
        feed_delay_ms REAL, timestamp REAL NOT NULL
    )""",
    "CREATE INDEX IF NOT EXISTS idx_latency_ts ON latency(timestamp)",
    """CREATE TABLE IF NOT EXISTS trades (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ticket INTEGER, broker TEXT NOT NULL, side TEXT NOT NULL, volume REAL NOT NULL,
        requested_price REAL, fill_price REAL, slippage_points REAL,
        send_time REAL, fill_time REAL, execution_ms REAL,
        retcode INTEGER, comment TEXT, timestamp REAL NOT NULL
    )""",
]


class Database:
    BATCH = 500
    FLUSH_INTERVAL = 0.1

    # Rolling retention: how many rows to keep per table
    # Set 0 to disable trimming for that table.
    MAX_ROWS_TICKS   = 100       # keep only 100 most recent ticks (automatic cleanup)
    MAX_ROWS_GAPS    = 1000      # keep 1000 recent gaps for analysis
    MAX_ROWS_LATENCY = 1000      # 1 sample/sec → ~15 minutes
    MAX_ROWS_TRADES  = 50        # keep only the 50 most recent trade records

    # How often to run the cleanup pass (seconds)
    CLEANUP_INTERVAL_SEC = 60    # cleanup every 60 seconds (was 120)

    def __init__(self, path: str):
        self.path = path
        self.conn: aiosqlite.Connection | None = None
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=100_000)
        self._writer_task: asyncio.Task | None = None
        self._cleanup_task: asyncio.Task | None = None
        self._closed = False

    async def start(self):
        self.conn = await aiosqlite.connect(self.path)
        await self.conn.execute("PRAGMA journal_mode=WAL")
        await self.conn.execute("PRAGMA synchronous=NORMAL")
        await self.conn.execute("PRAGMA auto_vacuum=INCREMENTAL")
        for stmt in DDL:
            await self.conn.execute(stmt)
        await self.conn.commit()
        self._writer_task  = asyncio.create_task(self._writer_loop())
        self._cleanup_task = asyncio.create_task(self._cleanup_loop())
        log.info("database started: %s", self.path)

    async def close(self):
        self._closed = True
        if self._cleanup_task:
            self._cleanup_task.cancel()
            try: await self._cleanup_task
            except asyncio.CancelledError: pass
        if self._writer_task:
            await self._queue.put(("__shutdown__", None))
            try: await asyncio.wait_for(self._writer_task, timeout=5.0)
            except asyncio.TimeoutError: self._writer_task.cancel()
        if self.conn:
            await self.conn.commit()
            await self.conn.close()

    # --- public API: non-blocking enqueue from anywhere ---
    def write_tick(self, t: Tick):                      self._enqueue("tick", t)
    def write_gap(self, g: GapSnapshot):                self._enqueue("gap", g)
    def write_latency(self, l: LatencySample):          self._enqueue("latency", l)
    def write_trade(self, o: OrderResult, ts: float):   self._enqueue("trade", (o, ts))

    def _enqueue(self, kind, payload):
        if self._closed: return
        try:
            self._queue.put_nowait((kind, payload))
        except asyncio.QueueFull:
            log.warning("db queue full, dropping %s", kind)

    # ------------------------------------------------------------------
    # Writer loop (batched inserts)
    # ------------------------------------------------------------------

    async def _writer_loop(self):
        batch_ticks, batch_gaps, batch_lat, batch_trades = [], [], [], []
        while True:
            try:
                kind, payload = await asyncio.wait_for(self._queue.get(), timeout=self.FLUSH_INTERVAL)
            except asyncio.TimeoutError:
                kind = None
            if kind == "__shutdown__":
                await self._flush(batch_ticks, batch_gaps, batch_lat, batch_trades)
                return
            if kind == "tick":    batch_ticks.append(payload)
            elif kind == "gap":   batch_gaps.append(payload)
            elif kind == "latency": batch_lat.append(payload)
            elif kind == "trade": batch_trades.append(payload)
            total = len(batch_ticks) + len(batch_gaps) + len(batch_lat) + len(batch_trades)
            if kind is None or total >= self.BATCH:
                await self._flush(batch_ticks, batch_gaps, batch_lat, batch_trades)
                batch_ticks.clear(); batch_gaps.clear(); batch_lat.clear(); batch_trades.clear()

    async def _flush(self, ticks, gaps, lats, trades):
        if not (ticks or gaps or lats or trades): return
        try:
            if ticks:
                await self.conn.executemany(
                    "INSERT INTO ticks(broker,symbol,bid,ask,spread,timestamp,local_timestamp) VALUES(?,?,?,?,?,?,?)",
                    [(t.broker, t.symbol, t.bid, t.ask, t.spread, t.timestamp, t.local_timestamp) for t in ticks])
            if gaps:
                await self.conn.executemany(
                    "INSERT INTO gaps(gap_buy,gap_sell,min_gap,max_gap,fast_broker,slow_broker,status,timestamp) VALUES(?,?,?,?,?,?,?,?)",
                    [(g.gap_buy, g.gap_sell, g.min_gap, g.max_gap, g.fast_broker, g.slow_broker, g.status, g.timestamp) for g in gaps])
            if lats:
                await self.conn.executemany(
                    "INSERT INTO latency(broker,ping,execution_ms,feed_delay_ms,timestamp) VALUES(?,?,?,?,?)",
                    [(l.broker, l.ping_ms, l.execution_ms, l.feed_delay_ms, l.timestamp) for l in lats])
            if trades:
                await self.conn.executemany(
                    "INSERT INTO trades(ticket,broker,side,volume,requested_price,fill_price,slippage_points,"
                    "send_time,fill_time,execution_ms,retcode,comment,timestamp) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    [(o.ticket, o.broker, o.side, o.volume, o.requested_price, o.fill_price, o.slippage_points,
                      o.send_time, o.fill_time, o.execution_ms, o.retcode, o.comment, ts) for o, ts in trades])
            await self.conn.commit()
        except Exception as e:
            log.exception("db flush failed: %s", e)

    # ------------------------------------------------------------------
    # Cleanup loop (rolling retention)
    # ------------------------------------------------------------------

    async def _cleanup_loop(self):
        """Periodically trim each table to MAX_ROWS_* and reclaim disk space."""
        while True:
            try:
                await asyncio.sleep(self.CLEANUP_INTERVAL_SEC)
                await self._trim_all()
            except asyncio.CancelledError:
                return
            except Exception:
                log.exception("db cleanup failed")

    async def _trim_all(self):
        specs = [
            ("ticks",   self.MAX_ROWS_TICKS),
            ("gaps",    self.MAX_ROWS_GAPS),
            ("latency", self.MAX_ROWS_LATENCY),
            ("trades",  self.MAX_ROWS_TRADES),
        ]
        total_deleted = 0
        for table, max_rows in specs:
            if max_rows <= 0:
                continue
            deleted = await self._trim_table(table, max_rows)
            total_deleted += deleted

        if total_deleted > 0:
            # Reclaim freed pages (non-blocking incremental vacuum)
            await self.conn.execute("PRAGMA incremental_vacuum(1000)")
            await self.conn.commit()
            log.info("db cleanup: deleted %d rows total", total_deleted)

    async def _trim_table(self, table: str, max_rows: int) -> int:
        """
        Delete the oldest rows so that at most max_rows remain.
        Uses the PK index for maximum efficiency:
          DELETE FROM t WHERE id < (SELECT MIN(id) FROM (SELECT id FROM t ORDER BY id DESC LIMIT ?))
        Returns number of rows deleted.
        """
        # First check if trimming is actually needed (avoid no-op DELETEs)
        cur = await self.conn.execute(f"SELECT COUNT(*) FROM {table}")
        row = await cur.fetchone()
        count = row[0] if row else 0
        if count <= max_rows:
            return 0

        # Find the cutoff id: min id among the top max_rows most recent rows
        cur = await self.conn.execute(
            f"SELECT MIN(id) FROM (SELECT id FROM {table} ORDER BY id DESC LIMIT ?)",
            (max_rows,)
        )
        row = await cur.fetchone()
        cutoff_id = row[0] if row and row[0] is not None else None
        if cutoff_id is None:
            return 0

        await self.conn.execute(f"DELETE FROM {table} WHERE id < ?", (cutoff_id,))
        deleted = count - max_rows
        log.debug("db trim %s: deleted %d rows, kept %d", table, deleted, max_rows)
        return deleted
