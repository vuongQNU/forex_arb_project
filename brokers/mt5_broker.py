"""MetaTrader 5 broker. Runs in a subprocess (see runtime.md for why).

This file is imported ONLY in the broker subprocess. The main process should never `import MetaTrader5`.
"""
import time
from typing import Optional

from brokers.base_broker import BaseBroker
from storage.models import Tick, OrderResult, PositionUpdate


# How often to push a PositionUpdate while a position is open (nanoseconds)
_PL_REPORT_NS = 100_000_000   # 100 ms


class MT5Broker(BaseBroker):
    """Wraps MetaTrader5 Python API. One instance per broker subprocess."""

    def __init__(self, cfg, out_queue, cmd_queue=None):
        super().__init__(cfg, out_queue, cmd_queue)
        self._mt5 = None
        self._point: float = 0.01
        self._pt_value_per_lot: float = 0.0     # USD per point per lot (filled on connect)
        self._last_time_msc: int = 0
        self._last_bid: float = 0.0
        self._last_ask: float = 0.0
        self._last_pl_report_ns: int = 0

    # ------------------------------------------------------------------
    # Connect / Disconnect
    # ------------------------------------------------------------------

    def connect(self) -> bool:
        import MetaTrader5 as mt5
        self._mt5 = mt5

        init_kwargs = {}
        if self.cfg.terminal_path:
            init_kwargs["path"] = self.cfg.terminal_path
        if self.cfg.login:
            init_kwargs["login"] = self.cfg.login
            init_kwargs["password"] = self.cfg.password
            init_kwargs["server"] = self.cfg.server

        if not mt5.initialize(**init_kwargs):
            self._emit_event("error", f"{self.name} mt5.initialize failed: {mt5.last_error()}")
            return False

        if not mt5.symbol_select(self.symbol, True):
            self._emit_event("error", f"{self.name} symbol_select({self.symbol}) failed: {mt5.last_error()}")
            mt5.shutdown(); self._mt5 = None
            return False

        info = mt5.symbol_info(self.symbol)
        if info is None:
            self._emit_event("error", f"{self.name} symbol_info({self.symbol}) returned None")
            mt5.shutdown(); self._mt5 = None
            return False

        self._point = info.point
        self._last_time_msc = 0
        self._last_bid = 0.0
        self._last_ask = 0.0

        # Compute USD value of 1 point per lot (needed by execution engine for cost calc)
        tick_val = info.trade_tick_value
        tick_sz = info.trade_tick_size
        if tick_val > 0 and tick_sz > 0 and self._point > 0:
            self._pt_value_per_lot = tick_val * (self._point / tick_sz)
        else:
            self._pt_value_per_lot = 0.0

        # Report symbol metadata once so main process can compute commissions in USD
        self.out.put(("symbol_meta", {
            "broker": self.name,
            "point": self._point,
            "pt_value_per_lot": self._pt_value_per_lot,
        }))
        return True

    def disconnect(self) -> None:
        if self._mt5 is not None:
            try:
                self._mt5.shutdown()
            except Exception:
                pass
            self._mt5 = None

    # ------------------------------------------------------------------
    # Tick polling
    # ------------------------------------------------------------------

    def poll_once(self) -> Optional[Tick]:
        if self._mt5 is None:
            return None
        t = self._mt5.symbol_info_tick(self.symbol)
        if t is None:
            return None
        if t.time_msc <= self._last_time_msc:
            # Timestamp not advanced — still emit position update at interval
            # This allows price changes at same timestamp to be captured
            self._maybe_emit_pl()
            return None
        
        # Check for duplicate price (same bid/ask) to avoid noise
        if t.bid == self._last_bid and t.ask == self._last_ask:
            # Price unchanged but timestamp advanced — filter out
            self._maybe_emit_pl()
            return None
        self._last_time_msc = t.time_msc
        self._last_bid = t.bid
        self._last_ask = t.ask
        now_ns = time.time_ns()
        spread = round((t.ask - t.bid) / self._point) if self._point > 0 else 0

        self._maybe_emit_pl()
        return Tick(
            broker=self.name,
            symbol=self.symbol,
            bid=t.bid,
            ask=t.ask,
            spread=spread,
            timestamp=t.time_msc / 1000.0,
            local_timestamp=now_ns / 1e9,
            local_timestamp_ns=now_ns,
        )

    def _maybe_emit_pl(self) -> None:
        """Push a PositionUpdate at most every 100 ms."""
        now_ns = time.monotonic_ns()
        if now_ns - self._last_pl_report_ns < _PL_REPORT_NS:
            return
        self._last_pl_report_ns = now_ns
        self._emit_position_update()

    def _emit_position_update(self) -> None:
        if self._mt5 is None:
            return
        count = 0
        floating_pl = 0.0
        magic = getattr(self.cfg, "magic", 990090)
        for i in range(self._mt5.positions_total()):
            pos = self._mt5.position_get(index=i)
            if pos is None:
                continue
            if pos.magic != magic:
                continue
            if pos.symbol != self.symbol:
                continue
            count += 1
            floating_pl += pos.profit + pos.swap
        self.out.put(("position_update", PositionUpdate(
            broker=self.name,
            timestamp_ns=time.time_ns(),
            count=count,
            floating_pl=floating_pl,
        )))

    # ------------------------------------------------------------------
    # Latency
    # ------------------------------------------------------------------

    def get_ping(self) -> Optional[float]:
        if self._mt5 is None:
            return None
        info = self._mt5.terminal_info()
        if info is None:
            return None
        return getattr(info, "ping_last", None) and info.ping_last / 1000.0

    # ------------------------------------------------------------------
    # Order execution
    # ------------------------------------------------------------------

    def send_order(self, side: str, volume: float) -> OrderResult:
        if self._mt5 is None:
            raise RuntimeError(f"{self.name} not connected")
        mt5 = self._mt5
        magic = getattr(self.cfg, "magic", 990090)
        slippage = getattr(self.cfg, "slippage_order_pts", 15)

        tick = mt5.symbol_info_tick(self.symbol)
        if tick is None:
            raise RuntimeError(f"{self.name} no tick available for order")

        price = tick.ask if side.upper() == "BUY" else tick.bid
        order_type = mt5.ORDER_TYPE_BUY if side.upper() == "BUY" else mt5.ORDER_TYPE_SELL

        request = {
            "action":       mt5.TRADE_ACTION_DEAL,
            "symbol":       self.symbol,
            "volume":       volume,
            "type":         order_type,
            "price":        price,
            "deviation":    slippage,
            "magic":        magic,
            "type_filling": mt5.ORDER_FILLING_IOC,
            "type_time":    mt5.ORDER_TIME_GTC,
            "comment":      "",
        }
        send_ns = time.time_ns()
        result = mt5.order_send(request)
        fill_ns = time.time_ns()

        if result is None:
            raise RuntimeError(f"{self.name} order_send returned None: {mt5.last_error()}")

        # Treat anything other than DONE / DONE_PARTIAL as a failure
        _DONE = (mt5.TRADE_RETCODE_DONE, mt5.TRADE_RETCODE_DONE_PARTIAL)
        if result.retcode not in _DONE:
            raise RuntimeError(
                f"{self.name} order rejected: retcode={result.retcode} "
                f"comment={getattr(result, 'comment', '')}"
            )

        slippage_pts = round(abs((result.price or price) - price) / self._point) if self._point > 0 else 0
        return OrderResult(
            ticket=getattr(result, "order", 0),
            broker=self.name,
            side=side,
            volume=volume,
            requested_price=price,
            fill_price=result.price or 0.0,
            slippage_points=slippage_pts,
            send_time=send_ns / 1e9,
            fill_time=fill_ns / 1e9,
            execution_ms=(fill_ns - send_ns) / 1e6,
            retcode=result.retcode,
            comment=getattr(result, "comment", "") or "",
        )

    def close_all_positions(self, reason: str = "") -> tuple[int, float]:
        """Close all positions with our magic on this symbol. Returns (closed_count, realized_pl)."""
        if self._mt5 is None:
            return 0, 0.0
        mt5 = self._mt5
        magic = getattr(self.cfg, "magic", 990090)
        slippage = getattr(self.cfg, "slippage_order_pts", 15)

        closed = 0
        realized = 0.0
        for i in range(mt5.positions_total() - 1, -1, -1):
            pos = mt5.position_get(index=i)
            if pos is None:
                continue
            if pos.magic != magic:
                continue
            if pos.symbol != self.symbol:
                continue

            pl = pos.profit + pos.swap
            close_type = mt5.ORDER_TYPE_SELL if pos.type == mt5.POSITION_TYPE_BUY else mt5.ORDER_TYPE_BUY
            tick = mt5.symbol_info_tick(self.symbol)
            if tick is None:
                continue
            close_price = tick.bid if pos.type == mt5.POSITION_TYPE_BUY else tick.ask

            req = {
                "action":       mt5.TRADE_ACTION_DEAL,
                "symbol":       self.symbol,
                "volume":       pos.volume,
                "type":         close_type,
                "position":     pos.ticket,
                "price":        close_price,
                "deviation":    slippage,
                "magic":        magic,
                "type_filling": mt5.ORDER_FILLING_IOC,
                "type_time":    mt5.ORDER_TIME_GTC,
                "comment":      "",
            }
            send_ns = time.time_ns()
            res = mt5.order_send(req)
            fill_ns = time.time_ns()

            if res is not None and res.retcode in (
                mt5.TRADE_RETCODE_DONE, mt5.TRADE_RETCODE_DONE_PARTIAL
            ):
                slippage_pts = round(abs((res.price or close_price) - close_price) / self._point) if self._point > 0 else 0
                closed += 1
                realized += pl
                result = OrderResult(
                    ticket=pos.ticket,
                    broker=self.name,
                    side="SELL" if pos.type == mt5.POSITION_TYPE_BUY else "BUY",
                    volume=pos.volume,
                    requested_price=close_price,
                    fill_price=res.price or 0.0,
                    slippage_points=slippage_pts,
                    send_time=send_ns / 1e9,
                    fill_time=fill_ns / 1e9,
                    execution_ms=(fill_ns - send_ns) / 1e6,
                    retcode=res.retcode,
                    comment=getattr(res, "comment", "") or "",
                )
                self.out.put(("close_result", result))
            else:
                rc = res.retcode if res else "None"
                self._emit_event("error", f"{self.name} close failed ticket={pos.ticket} rc={rc}")

        # Force immediate position update after close
        self._emit_position_update()
        return closed, realized

    # ------------------------------------------------------------------
    # Command handler (called from _poll_loop in base_broker)
    # ------------------------------------------------------------------

    def _handle_cmd(self, cmd: dict) -> None:
        action = cmd.get("cmd")
        if action == "open":
            try:
                log.info("[%s] Sending order: side=%s volume=%.2f", self.name, cmd["side"], cmd["volume"])
                result = self.send_order(cmd["side"], cmd["volume"])
                log.info("[%s] Order sent successfully: ticket=#%s", self.name, result.ticket)
                self.out.put(("order_result", result))
                self._emit_position_update()
            except Exception as e:
                log.error("[%s] Order send failed: %s", self.name, str(e))
                self._emit_event("error", f"{self.name} open order failed: {e}")
                # Emit a failure result so ExecutionEngine can trigger retry/unwind
                self.out.put(("order_result", OrderResult(
                    ticket=0, broker=self.name, side=cmd.get("side", ""),
                    volume=cmd.get("volume", 0.0),
                    requested_price=0.0, fill_price=0.0, slippage_points=0,
                    send_time=time.time(), fill_time=time.time(),
                    execution_ms=0.0, retcode=-1, comment=str(e)[:200],
                )))
        elif action == "close":
            reason = cmd.get("reason", "")
            log.info("[%s] Closing all positions: reason=%s", self.name, reason)
            count, pl = self.close_all_positions(reason)
            log.info("[%s] Closed %d positions, realized PL=%.4f$", self.name, count, pl)
            self._emit_event("status", f"{self.name} closed {count} positions pl={pl:.4f} reason={reason}")
        else:
            self._emit_event("warning", f"{self.name} unknown cmd: {action}")


def run_mt5_broker(broker_cfg, queue, cmd_queue=None):
    """Entry point for `multiprocessing.Process`."""
    broker = MT5Broker(broker_cfg, queue, cmd_queue)
    broker.run()
