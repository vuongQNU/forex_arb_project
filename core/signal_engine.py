"""Signal engine. Receives VALID gap snapshots from gap_engine, applies debouncing,
formats and dispatches to Telegram, and forwards to the (optional) executor.
"""
import logging
import time

from storage.models import GapSnapshot, OrderResult

log = logging.getLogger("trade")


class SignalEngine:
    def __init__(self, telegram, cooldown_sec: float = 5.0, grow_threshold: float = 0.5):
        self.telegram = telegram
        self.cooldown_sec = cooldown_sec
        self.grow_threshold = grow_threshold
        self._last_signal_time: dict[str, float] = {}   # status → ts
        self._last_signal_gap: dict[str, float] = {}    # status → gap value

    def on_order_open(self, result: OrderResult) -> None:
        self.telegram.send_nowait(format_order_open(result), priority=0)
        log.info("ORDER_OPEN broker=%s side=%s price=%.2f slip=%.0fpts exec=%.0fms ticket=#%s",
                 result.broker, result.side, result.fill_price, result.slippage_points,
                 result.execution_ms, result.ticket)

    def on_order_close(self, result: OrderResult) -> None:
        self.telegram.send_nowait(format_order_close(result), priority=0)
        log.info("ORDER_CLOSE broker=%s side=%s price=%.2f slip=%.0fpts exec=%.0fms ticket=#%s",
                 result.broker, result.side, result.fill_price, result.slippage_points,
                 result.execution_ms, result.ticket)

    async def evaluate(self, snap: GapSnapshot):
        now = time.time()
        last_t = self._last_signal_time.get(snap.status, 0.0)
        last_g = self._last_signal_gap.get(snap.status, 0.0)
        relevant_gap = snap.gap_buy if snap.status == "VALID_BUY" else snap.gap_sell
        # Allow re-fire if cooldown elapsed OR gap grew by > grow_threshold
        cooldown_ok = now - last_t >= self.cooldown_sec
        grew = last_g > 0 and (relevant_gap - last_g) / last_g >= self.grow_threshold
        if not (cooldown_ok or grew):
            return
        self._last_signal_time[snap.status] = now
        self._last_signal_gap[snap.status] = relevant_gap

        msg = format_gap_signal(snap)
        self.telegram.send_nowait(msg, priority=1)
        log.info("SIGNAL %s gap=%+.0f min=%.0f lat=%.0fms fast=%s slow=%s",
                 snap.status, relevant_gap, snap.min_gap, snap.latency_ms,
                 snap.fast_broker, snap.slow_broker)


def format_gap_signal(snap: GapSnapshot) -> str:
    return (
        f"<b>[ARBITRAGE SIGNAL]</b>\n\n"
        f"Symbol: <code>{snap.symbol}</code>\n"
        f"Fast: <code>{snap.fast_broker}</code> | Slow: <code>{snap.slow_broker}</code>\n\n"
        f"Gap BUY:  <b>{snap.gap_buy:+.0f}</b> pts\n"
        f"Gap SELL: <b>{snap.gap_sell:+.0f}</b> pts\n\n"
        f"MinGap: {snap.min_gap:.0f} | MaxGap: {snap.max_gap:.0f}\n"
        f"Spread {snap.fast_broker}: {snap.spread_fast:.0f} | Spread {snap.slow_broker}: {snap.spread_slow:.0f}\n"
        f"Feed delay: {snap.latency_ms:.0f}ms\n\n"
        f"Status: <b>{snap.status}</b>"
    )


def format_feed_report(fast: str, slow: str, delay_ms: float, conf: float,
                       broker_a: str, avg_a: float, broker_b: str, avg_b: float) -> str:
    return (
        f"<b>[FEED SPEED]</b>\n\n"
        f"{broker_a}: avg delay {avg_a:+.0f}ms\n"
        f"{broker_b}: avg delay {avg_b:+.0f}ms\n\n"
        f"Fast: <b>{fast or '?'}</b>\n"
        f"Slow: <b>{slow or '?'}</b>\n"
        f"Lead: {delay_ms:.0f}ms | Confidence: {conf:.0%}"
    )


def format_broker_status(broker: str, msg: str) -> str:
    return f"<b>[SYSTEM]</b> {broker}\n{msg}"


def format_order_open(result: OrderResult) -> str:
    return (
        f"<b>[ORDER OPEN]</b>\n\n"
        f"Broker: <code>{result.broker}</code>\n"
        f"Side: <b>{result.side}</b>\n"
        f"Volume: {result.volume}\n"
        f"Price: {result.fill_price:.2f} (req {result.requested_price:.2f})\n"
        f"Slippage: {result.slippage_points:.0f} pts\n"
        f"Exec: {result.execution_ms:.0f} ms\n"
        f"Ticket: #{result.ticket}"
    )


def format_order_close(result: OrderResult) -> str:
    return (
        f"<b>[ORDER CLOSE]</b>\n\n"
        f"Broker: <code>{result.broker}</code>\n"
        f"Side: <b>{result.side}</b>\n"
        f"Volume: {result.volume}\n"
        f"Price: {result.fill_price:.2f}\n"
        f"Slippage: {result.slippage_points:.0f} pts\n"
        f"Exec: {result.execution_ms:.0f} ms\n"
        f"Ticket: #{result.ticket}"
    )


def format_warning(kind: str, detail: str) -> str:
    return f"<b>[WARNING] {kind}</b>\n\n{detail}"
