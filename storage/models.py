"""Dataclasses passed between pipeline stages. Keep small and immutable."""
from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True, slots=True)
class Tick:
    broker: str
    symbol: str
    bid: float
    ask: float
    spread: float            # points (broker.point-normalized)
    timestamp: float         # broker server time, UTC seconds (float, ms precision)
    local_timestamp: float   # our wall clock, UTC seconds
    local_timestamp_ns: int  # our wall clock, nanoseconds (for fine-grained delta)


@dataclass(frozen=True, slots=True)
class GapSnapshot:
    timestamp: float
    symbol: str
    fast_broker: str
    slow_broker: str
    bid_fast: float
    ask_fast: float
    bid_slow: float
    ask_slow: float
    spread_fast: float
    spread_slow: float
    gap_buy: float           # points
    gap_sell: float          # points
    min_gap: float
    max_gap: float
    status: str              # "VALID_BUY" | "VALID_SELL" | "INVALID" | "EXTREME"
    latency_ms: float        # current feed delay


@dataclass(frozen=True, slots=True)
class LatencySample:
    broker: str
    timestamp: float
    ping_ms: Optional[float] = None
    execution_ms: Optional[float] = None
    feed_delay_ms: Optional[float] = None


@dataclass(frozen=True, slots=True)
class OrderResult:
    ticket: int
    broker: str
    side: str
    volume: float
    requested_price: float
    fill_price: float
    slippage_points: float
    send_time: float
    fill_time: float
    execution_ms: float
    retcode: int
    comment: str


@dataclass(frozen=True, slots=True)
class PositionUpdate:
    """Floating P/L snapshot from a broker subprocess."""
    broker: str
    timestamp_ns: int
    count: int          # number of open positions with our magic
    floating_pl: float  # sum of profit + swap


@dataclass(slots=True)
class HedgeState:
    """Mutable state for the currently open hedge pair."""
    direction: str          # "HD_SELL_A" | "HD_SELL_B"
    open_time_ns: int
    open_edge_pts: float
    open_cost_pts: float
    cost_usd_at_open: float
    pl_a: float             # latest floating P/L from broker A
    pl_b: float             # latest floating P/L from broker B

    @property
    def total_profit(self) -> float:
        return self.pl_a + self.pl_b - self.cost_usd_at_open
