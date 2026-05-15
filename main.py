"""Entrypoint. Spawns one subprocess per broker, runs the asyncio pipeline."""
import asyncio
import logging
import multiprocessing as mp
import signal as signalmod
import sys

from config import load_config
from brokers import get_broker_runner
from core.dashboard import Dashboard
from core.execution_engine import ExecutionEngine
from core.gap_engine import GapEngine
from core.latency_engine import LatencyEngine
from core.signal_engine import SignalEngine, format_broker_status, format_warning
from core.statistics_engine import StatisticsEngine
from core.telegram_engine import TelegramEngine
from core.tick_engine import TickRouter, feed_classifier_loop
from storage.database import Database
from storage.models import Tick
from utils.logger import setup_logging
from utils.time_sync import check_ntp

log = logging.getLogger(__name__)


async def main_async(cfg, mp_queue: mp.Queue, cmd_queues: dict[str, mp.Queue]):
    setup_logging(cfg.log_dir)
    log.info("=== Forex Latency Arbitrage starting ===")
    log.info("symbol=%s brokers=%s execution=%s",
             cfg.symbol, [b.name for b in cfg.brokers], cfg.enable_execution)

    # NTP check — block startup if clock offset is measurably too large
    ok, offset = check_ntp(tolerance_sec=0.5)
    if not ok:
        if offset is not None and abs(offset) > 0.5:
            log.critical(
                "NTP clock offset %.3fs exceeds 0.5s limit. "
                "Feed-latency measurements will be wrong. "
                "Fix the system clock and restart.",
                offset,
            )
            sys.exit(1)
        else:
            log.warning(
                "NTP server unreachable (offset unknown); "
                "feed-delay measurements may be inaccurate"
            )
    else:
        log.info("NTP clock offset: %.3fs (OK)", offset)

    db = Database(cfg.db_path)
    await db.start()

    tg = TelegramEngine(cfg.telegram.token, cfg.telegram.chat_id)
    await tg.start()

    stats = StatisticsEngine(window=cfg.rolling_window)
    latency = LatencyEngine()
    latency.set_latency_callback(db.write_latency)

    gaps = GapEngine(cost_cfg=cfg.cost, safety_cfg=cfg.safety)
    signals = SignalEngine(tg, cooldown_sec=cfg.telegram.signal_cooldown_sec)

    broker_a_name = cfg.brokers[0].name
    broker_b_name = cfg.brokers[1].name

    executor = ExecutionEngine(
        arb=cfg.arb,
        broker_a=broker_a_name,
        broker_b=broker_b_name,
        cmd_queues=cmd_queues,
        signals=signals,
        db=db,
    )

    def on_gap(snap):
        db.write_gap(snap)
        stats.on_gap(snap)
        executor.on_gap(snap)

    gaps.set_callbacks(signal_cb=signals.evaluate, gap_cb=on_gap)

    def on_tick_storage(t: Tick):
        db.write_tick(t)

    router = TickRouter(gaps, latency, stats, on_tick_storage)
    dashboard = Dashboard(gaps, latency, stats, hz=cfg.dashboard_hz)

    # ----------------------------------------------------------------
    # Bridge: mp.Queue → asyncio event loop
    # ----------------------------------------------------------------
    async def bridge():
        loop = asyncio.get_event_loop()
        while True:
            try:
                msg = await loop.run_in_executor(None, mp_queue.get, True, 1.0)
            except Exception:
                continue
            if msg is None:
                continue
            kind, payload = msg

            if kind == "tick":
                await router.handle_tick(payload)

            elif kind == "position_update":
                executor.on_position_update(payload)

            elif kind == "symbol_meta":
                executor.on_symbol_meta(payload["broker"], payload["pt_value_per_lot"])
                log.info("[%s] symbol_meta point=%.5f pt_val_per_lot=%.6f",
                         payload["broker"], payload["point"], payload["pt_value_per_lot"])

            elif kind == "order_result":
                executor.on_order_result(payload)

            elif kind == "close_result":
                executor.on_close_result(payload)

            elif kind == "warning":
                log.warning("[%s] %s", payload.get("broker"), payload.get("msg"))
                tg.send_nowait(
                    format_warning("Broker", f"{payload.get('broker')}: {payload.get('msg')}"),
                    priority=0,
                )

            elif kind == "error":
                log.error("[%s] %s", payload.get("broker"), payload.get("msg"))
                tg.send_nowait(
                    format_warning("Broker error", f"{payload.get('broker')}: {payload.get('msg')}"),
                    priority=0,
                )

            elif kind == "status":
                log.info("[%s] %s", payload.get("broker"), payload.get("msg"))
                tg.send_nowait(
                    format_broker_status(payload.get("broker", ""), payload.get("msg", "")),
                    priority=0,
                )
                # Notify execution engine of broker status changes
                if "connected" in payload.get("msg", "").lower():
                    executor.on_broker_status(payload.get("broker", ""), "connected")
                elif "error" in payload.get("msg", "").lower():
                    executor.on_broker_status(payload.get("broker", ""), "error")

    broker_names = [b.name for b in cfg.brokers]

    tasks = [
        asyncio.create_task(bridge(), name="bridge"),
        asyncio.create_task(latency.emit_periodic_samples(1.0), name="latency_emitter"),
        asyncio.create_task(
            feed_classifier_loop(latency, gaps,
                                 cfg.telegram.feed_report_interval_sec,
                                 broker_names),
            name="feed_classifier",
        ),
        asyncio.create_task(dashboard.run(), name="dashboard"),
    ]

    stop = asyncio.Event()
    def _sig(*_): stop.set()
    try:
        loop = asyncio.get_event_loop()
        loop.add_signal_handler(signalmod.SIGINT, _sig)
        loop.add_signal_handler(signalmod.SIGTERM, _sig)
    except NotImplementedError:
        signalmod.signal(signalmod.SIGINT, lambda *_: stop.set())

    await stop.wait()
    log.info("shutdown requested; stopping...")
    dashboard.stop()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await tg.stop()
    await db.close()
    log.info("=== shutdown complete ===")


def main():
    cfg = load_config()
    if not cfg.brokers or len(cfg.brokers) < 2:
        print("ERROR: configure at least 2 brokers in .env", file=sys.stderr)
        sys.exit(1)

    mp_queue: mp.Queue = mp.Queue(maxsize=cfg.tick_queue_max)

    cmd_queues: dict[str, mp.Queue] = {
        b.name: mp.Queue(maxsize=256) for b in cfg.brokers
    }

    procs = []
    for broker_cfg in cfg.brokers:
        runner = get_broker_runner(broker_cfg.kind)
        cmd_q = cmd_queues[broker_cfg.name]
        p = mp.Process(
            target=runner,
            args=(broker_cfg, mp_queue, cmd_q),
            name=f"broker-{broker_cfg.name}",
            daemon=True,
        )
        p.start()
        procs.append(p)
        print(f"[main] spawned subprocess for {broker_cfg.name} "
              f"(kind={broker_cfg.kind}, pid={p.pid})")

    try:
        asyncio.run(main_async(cfg, mp_queue, cmd_queues))
    finally:
        for p in procs:
            try:
                p.terminate()
                p.join(timeout=2)
            except Exception:
                pass


if __name__ == "__main__":
    mp.freeze_support()
    main()
