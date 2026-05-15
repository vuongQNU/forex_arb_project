"""Execution engine — Python port of v9.mq5 strategy.

Strategy (Cost-Edge Latency Arbitrage):
  Edge_Sell_A = (Bid_A - Ask_B) / point
  Edge_Sell_B = (Bid_B - Ask_A) / point
  TotalCost   = SpreadA + SpreadB + CommissionPts + 2*SlippagePts + SafetyBuffer

  Entry:  Edge > TotalCost + EntryThreshold  AND  Edge <= MaxEdge
  Exit 1: TotalProfit_USD >= TargetProfitUSD
  Exit 2: cur_edge <= EdgeConvergePts  AND  (profit >= 0  if require_profit_on_conv)

  HD_SELL_A: SELL broker-A, BUY broker-B
  HD_SELL_B: SELL broker-B, BUY broker-A

Leg-failure protection:
  - On open: both legs tracked as PENDING.
  - If a leg result arrives with ticket=0 (failure): retry up to MAX_LEG_RETRIES.
  - If all retries exhausted: enter UNWIND mode — close the good leg when its P/L >= 0.
"""
import logging
import time
import multiprocessing as mp
from typing import Optional

from config import ArbitrageConfig
from storage.models import GapSnapshot, OrderResult, PositionUpdate, HedgeState

log = logging.getLogger("trade")

# MT5 success retcodes (defined here so main process doesn't import MetaTrader5)
_MT5_DONE = (10009, 10010)   # TRADE_RETCODE_DONE, TRADE_RETCODE_DONE_PARTIAL


def _order_success(result: OrderResult) -> bool:
    """True if the order was actually accepted/filled by the broker."""
    return result.ticket > 0 and result.retcode in _MT5_DONE


class ExecutionEngine:
    """
    Lives in the main async process.
    Receives every GapSnapshot, evaluates entry/exit, and dispatches
    open/close commands to broker subprocesses via their cmd_queues.
    """

    MAX_LEG_RETRIES = 1  # Reduced from 2 to prevent retry spam

    def __init__(
        self,
        arb: ArbitrageConfig,
        broker_a: str,
        broker_b: str,
        cmd_queues: dict[str, mp.Queue],
        signals,            # SignalEngine — for Telegram notifications
        db,                 # Database
    ):
        self._arb = arb
        self._broker_a = broker_a
        self._broker_b = broker_b
        self._cmds = cmd_queues
        self._signals = signals
        self._db = db

        self._hedge: Optional[HedgeState] = None
        self._pl: dict[str, float] = {broker_a: 0.0, broker_b: 0.0}
        self._pt_val: dict[str, float] = {}
        self._last_close_ns: int = 0
        self._last_entry_attempt_ns: int = 0  # Track last entry attempt to prevent spam
        self._last_pl_update_a: int = 0  # Track last position update from broker A
        self._last_pl_update_b: int = 0  # Track last position update from broker B
        self._last_tick_a: int = 0  # Track last tick timestamp from broker A
        self._last_tick_b: int = 0  # Track last tick timestamp from broker B
        self._broker_connected: dict[str, bool] = {broker_a: False, broker_b: False}  # Track broker connection status
        self._trade_count: int = 0
        self._wins: int = 0
        self._realized_session: float = 0.0

        # Leg-state tracking (reset each new trade cycle)
        self._pending_legs: set[str] = set()       # awaiting order confirmation
        self._open_legs: set[str] = set()           # confirmed filled
        self._pending_sides: dict[str, str] = {}    # broker → "BUY"/"SELL"
        self._pending_volume: float = 0.0
        self._retry_counts: dict[str, int] = {}
        self._unwind_broker: Optional[str] = None   # good leg held in unwind mode

    # ------------------------------------------------------------------
    # Leg state helpers
    # ------------------------------------------------------------------

    def _reset_leg_state(self) -> None:
        self._pending_legs.clear()
        self._open_legs.clear()
        self._pending_sides.clear()
        self._pending_volume = 0.0
        self._retry_counts.clear()
        self._unwind_broker = None

    # ------------------------------------------------------------------
    # Public callbacks
    # ------------------------------------------------------------------

    def on_gap(self, snap: GapSnapshot) -> None:
        if not self._arb.enabled:
            return
        if self._unwind_broker is not None:
            self._evaluate_unwind()
        elif self._hedge is not None and not self._pending_legs:
            # Both legs confirmed open — evaluate normal exit
            self._evaluate_exit(snap)
        elif not self._hedge:
            self._evaluate_entry(snap)
        # If _pending_legs non-empty: waiting for confirmations — do nothing

    def on_position_update(self, update: PositionUpdate) -> None:
        self._pl[update.broker] = update.floating_pl
        if update.broker == self._broker_a:
            self._last_pl_update_a = time.monotonic_ns()
        elif update.broker == self._broker_b:
            self._last_pl_update_b = time.monotonic_ns()
        if self._hedge is not None:
            self._hedge.pl_a = self._pl[self._broker_a]
            self._hedge.pl_b = self._pl[self._broker_b]

    def on_symbol_meta(self, broker: str, pt_val: float) -> None:
        self._pt_val[broker] = pt_val

    def on_order_result(self, result: OrderResult) -> None:
        """Called when a broker subprocess reports an order result (success OR failure)."""
        success = _order_success(result)
        log.info("ORDER_RESULT broker=%s retcode=%d ticket=#%s fill=%.5f %s",
                 result.broker, result.retcode, result.ticket, result.fill_price,
                 "OK" if success else "FAILED")

        if result.broker not in self._pending_legs:
            # Unexpected or duplicate result — still log to db if it's a real fill
            if success:
                self._signals.on_order_open(result)
                self._db.write_trade(result, result.fill_time)
            return

        self._pending_legs.discard(result.broker)

        if success:
            self._open_legs.add(result.broker)
            self._signals.on_order_open(result)
            self._db.write_trade(result, result.fill_time)
            if not self._pending_legs:
                log.info("BOTH LEGS CONFIRMED — hedge is fully open")
        else:
            self._handle_leg_failure(result.broker)

    def on_broker_status(self, broker: str, status: str) -> None:
        """Called when broker status changes (connected/disconnected)."""
        if status == "connected":
            self._broker_connected[broker] = True
            log.info("Broker %s confirmed connected", broker)
        elif status == "error":
            self._broker_connected[broker] = False
            log.warning("Broker %s reported error", broker)

    # ------------------------------------------------------------------
    # Leg failure: retry then unwind
    # ------------------------------------------------------------------

    def _handle_leg_failure(self, broker: str) -> None:
        retry = self._retry_counts.get(broker, 0)
        if retry < self.MAX_LEG_RETRIES:
            self._retry_counts[broker] = retry + 1
            side = self._pending_sides.get(broker, "BUY")
            log.warning("Leg FAILED on %s — retry %d/%d (side=%s)",
                        broker, retry + 1, self.MAX_LEG_RETRIES, side)
            self._pending_legs.add(broker)  # wait for next confirmation
            self._cmds[broker].put_nowait(
                {"cmd": "open", "side": side, "volume": self._pending_volume}
            )
            return

        # All retries exhausted
        good_legs = list(self._open_legs)
        if not good_legs:
            # Both legs failed — nothing to unwind
            log.error("ALL LEGS FAILED — clearing hedge state (broker=%s)", broker)
            msg = (f"⚠️ <b>[FAILED ENTRY]</b>\n\n"
                   f"<code>{broker}</code> failed after {self.MAX_LEG_RETRIES + 1} attempts.\n"
                   f"Hedge cancelled. Waiting for next opportunity.")
            self._signals.telegram.send_nowait(msg, priority=0)
            self._hedge = None
            self._reset_leg_state()
            self._last_close_ns = time.monotonic_ns()  # Add cooldown after fail
            return

        good_broker = good_legs[0]
        self._unwind_broker = good_broker
        log.error("UNWIND MODE: %s exhausted retries — holding %s until P/L ≥ 0",
                  broker, good_broker)
        msg = (f"⚠️ <b>[UNWIND MODE]</b>\n\n"
               f"<code>{broker}</code> failed to open after {self.MAX_LEG_RETRIES} retries.\n"
               f"Holding <code>{good_broker}</code> — will close when P/L ≥ 0.")
        self._signals.telegram.send_nowait(msg, priority=0)

    def _evaluate_unwind(self) -> None:
        """Close the surviving leg as soon as its floating P/L turns non-negative."""
        assert self._unwind_broker is not None
        good_pl = self._pl.get(self._unwind_broker, 0.0)
        if good_pl >= 0.0:
            log.info("UNWIND: closing %s (pl=%.4f$)", self._unwind_broker, good_pl)
            self._cmds[self._unwind_broker].put_nowait(
                {"cmd": "close", "reason": "unwind_leg_recovery"}
            )
            self._realized_session += good_pl
            if good_pl > 0:
                self._wins += 1
            log.info("STATS trade#%d wins=%d/%d realized=%.4f$",
                     self._trade_count, self._wins, self._trade_count, self._realized_session)
            self._hedge = None
            self._reset_leg_state()
            self._last_close_ns = time.monotonic_ns()

    # ------------------------------------------------------------------
    # Cost / edge helpers
    # ------------------------------------------------------------------

    def _compute_cost_pts(self, snap: GapSnapshot) -> float:
        commission_pts = 0.0
        pt_val = self._pt_val.get(self._broker_a, 0.0)
        if pt_val > 0 and self._arb.lot_size > 0 and self._arb.commission_usd_per_leg > 0:
            commission_pts = 2.0 * self._arb.commission_usd_per_leg / (pt_val * self._arb.lot_size)

        sp_a = snap.spread_fast if snap.fast_broker == self._broker_a else snap.spread_slow
        sp_b = snap.spread_slow if snap.fast_broker == self._broker_a else snap.spread_fast

        return (sp_a + sp_b
                + commission_pts
                + 2.0 * self._arb.slippage_pts
                + self._arb.safety_buffer_pts)

    def _points_to_usd(self, pts: float) -> float:
        pt_val = self._pt_val.get(self._broker_a, 0.0)
        if pt_val <= 0:
            return 0.0
        return pts * pt_val * self._arb.lot_size

    def _get_cur_edge(self, snap: GapSnapshot) -> float:
        assert self._hedge is not None
        if self._hedge.direction == "HD_SELL_A":
            return snap.gap_buy if snap.fast_broker == self._broker_a else snap.gap_sell
        else:
            return snap.gap_buy if snap.fast_broker == self._broker_b else snap.gap_sell

    # ------------------------------------------------------------------
    # Entry evaluation
    # ------------------------------------------------------------------

    def _evaluate_entry(self, snap: GapSnapshot) -> None:
        # Skip if hedge already open or pending confirmation
        if self._hedge is not None or self._pending_legs:
            return

        # Skip if still in cooldown after last close
        cooldown_ns = self._arb.cooldown_ms * 1_000_000
        if time.monotonic_ns() - self._last_close_ns < cooldown_ns:
            return

        # Skip if attempted entry too recently (prevent signal spam retry)
        entry_spam_cooldown_ns = 5_000_000_000  # 5 seconds
        if time.monotonic_ns() - self._last_entry_attempt_ns < entry_spam_cooldown_ns:
            return

        # Check if both brokers have fresh symbol metadata (connected and ready)
        if self._broker_a not in self._pt_val or self._broker_b not in self._pt_val:
            log.debug("Skipping entry: missing symbol metadata for %s or %s",
                     self._broker_a, self._broker_b)
            return

        # Check if we have recent position updates from both brokers (within 5 seconds)
        now = time.monotonic_ns()
        last_pl_a = getattr(self, '_last_pl_update_a', 0)
        last_pl_b = getattr(self, '_last_pl_update_b', 0)
        if now - last_pl_a > 5_000_000_000 or now - last_pl_b > 5_000_000_000:  # 5 seconds
            log.debug("Skipping entry: stale position data from %s or %s",
                     self._broker_a if now - last_pl_a > 5_000_000_000 else "",
                     self._broker_b if now - last_pl_b > 5_000_000_000 else "")
            return

        # Check broker connection status
        if not self._broker_connected.get(self._broker_a, False) or not self._broker_connected.get(self._broker_b, False):
            log.debug("Skipping entry: broker not connected - %s: %s, %s: %s",
                     self._broker_a, self._broker_connected.get(self._broker_a, False),
                     self._broker_b, self._broker_connected.get(self._broker_b, False))
            return

        # Additional check: ensure both brokers have sent position updates recently
        if last_pl_a == 0 or last_pl_b == 0:
            log.debug("Skipping entry: no position data received from %s or %s yet",
                     self._broker_a if last_pl_a == 0 else "",
                     self._broker_b if last_pl_b == 0 else "")
            return

        cost = self._compute_cost_pts(snap)
        need = cost + self._arb.entry_threshold_pts

        direction = ""
        edge = 0.0

        if snap.fast_broker == self._broker_a:
            edge_a, edge_b = snap.gap_buy, snap.gap_sell
        else:
            edge_a, edge_b = snap.gap_sell, snap.gap_buy

        if edge_a > need and edge_a <= self._arb.max_edge_pts:
            direction, edge = "HD_SELL_A", edge_a
        elif edge_b > need and edge_b <= self._arb.max_edge_pts:
            direction, edge = "HD_SELL_B", edge_b

        if not direction:
            return

        # Record entry attempt to prevent spam
        self._last_entry_attempt_ns = time.monotonic_ns()

        side_a = "SELL" if direction == "HD_SELL_A" else "BUY"
        side_b = "BUY"  if direction == "HD_SELL_A" else "SELL"
        cost_usd = self._points_to_usd(cost)
        vol = self._arb.lot_size

        # Track legs before firing — execution confirmation required
        self._reset_leg_state()
        self._pending_legs = {self._broker_a, self._broker_b}
        self._pending_sides = {self._broker_a: side_a, self._broker_b: side_b}
        self._pending_volume = vol

        log.info("ENTRY %s edge=%.1fpt cost=%.1fpt need=%.1fpt cost_usd=%.4f$ — sending to both brokers",
                 direction, edge, cost, need, cost_usd)

        self._cmds[self._broker_a].put_nowait({"cmd": "open", "side": side_a, "volume": vol})
        self._cmds[self._broker_b].put_nowait({"cmd": "open", "side": side_b, "volume": vol})

        # Create hedge immediately for P/L tracking via position_updates
        self._hedge = HedgeState(
            direction=direction,
            open_time_ns=time.monotonic_ns(),
            open_edge_pts=edge,
            open_cost_pts=cost,
            cost_usd_at_open=cost_usd,
            pl_a=0.0,
            pl_b=0.0,
        )
        self._trade_count += 1

        log.info("ENTRY %s edge=%.1fpt cost=%.1fpt need=%.1fpt cost_usd=%.4f$ — awaiting confirmations",
                 direction, edge, cost, need, cost_usd)

    # ------------------------------------------------------------------
    # Exit evaluation
    # ------------------------------------------------------------------

    def _evaluate_exit(self, snap: GapSnapshot) -> None:
        assert self._hedge is not None
        total_profit = self._hedge.total_profit

        if self._arb.target_profit_usd > 0 and total_profit >= self._arb.target_profit_usd:
            self._close_hedge("target_profit", total_profit)
            return

        if self._arb.close_on_convergence:
            cur_edge = self._get_cur_edge(snap)
            if abs(cur_edge) <= self._arb.edge_converge_pts:
                if not self._arb.require_profit_on_conv or total_profit >= 0:
                    self._close_hedge("edge_converged", total_profit)
                    return

    def _close_hedge(self, reason: str, total_profit: float) -> None:
        assert self._hedge is not None
        hold_ms = (time.monotonic_ns() - self._hedge.open_time_ns) / 1_000_000

        log.info("EXIT %s reason=%s entry_edge=%.1fpt held=%.0fms total_profit=%.4f$",
                 self._hedge.direction, reason, self._hedge.open_edge_pts,
                 hold_ms, total_profit)

        self._cmds[self._broker_a].put_nowait({"cmd": "close", "reason": reason})
        self._cmds[self._broker_b].put_nowait({"cmd": "close", "reason": reason})

        self._realized_session += total_profit
        if total_profit > 0:
            self._wins += 1

        log.info("STATS trade#%d wins=%d/%d realized_session=%.4f$",
                 self._trade_count, self._wins, self._trade_count, self._realized_session)

        self._hedge = None
        self._reset_leg_state()
        self._last_close_ns = time.monotonic_ns()

    # ------------------------------------------------------------------
    # Diagnostics
    # ------------------------------------------------------------------

    def summary(self) -> dict:
        return {
            "trade_count": self._trade_count,
            "wins": self._wins,
            "realized_session": self._realized_session,
            "pending_legs": list(self._pending_legs),
            "unwind_broker": self._unwind_broker,
            "hedge": {
                "direction": self._hedge.direction,
                "edge_at_open": self._hedge.open_edge_pts,
                "total_profit": self._hedge.total_profit,
            } if self._hedge else None,
        }
