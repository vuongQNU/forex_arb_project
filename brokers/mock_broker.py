"""Mock broker that produces plausible XAUUSD ticks. Used for development on Mac/Linux
where MT5 isn't available, and for end-to-end tests."""
import random
import time
from typing import Optional

from brokers.base_broker import BaseBroker
from storage.models import Tick, OrderResult


class MockBroker(BaseBroker):
    """Random-walk price feed with configurable delay and spread.

    Tick rate ~ every 50–150 ms. Two MockBrokers running together will diverge slightly
    (correlated random walks) so the gap detection has something to do.
    """

    # Shared state across all MockBroker instances in the same process so they drift together
    _shared_mid = 3350.00
    _shared_last_update = 0.0

    def __init__(self, cfg, out_queue, cmd_queue=None):
        super().__init__(cfg, out_queue, cmd_queue)
        self._mid = MockBroker._shared_mid
        self._last_emit = 0.0
        self._next_interval = self._random_interval()

    def connect(self) -> bool:
        return True

    def disconnect(self) -> None:
        pass

    def poll_once(self) -> Optional[Tick]:
        now = time.time()
        if now - self._last_emit < self._next_interval:
            return None
        # advance shared mid
        if now - MockBroker._shared_last_update > 0.05:
            MockBroker._shared_mid += random.gauss(0, 0.05)
            MockBroker._shared_last_update = now
        # this broker lags behind shared by 0–80ms randomly to simulate feed delay
        lag = random.uniform(0, 0.08)
        time.sleep(lag * 0.1)  # tiny real delay to keep CPU sane; don't actually sleep the full lag
        self._mid = MockBroker._shared_mid + random.gauss(0, 0.01)
        spread_points = random.randint(10, 25)
        spread_price = spread_points * 0.01
        bid = round(self._mid - spread_price / 2, 2)
        ask = round(self._mid + spread_price / 2, 2)
        now_ns = time.time_ns()
        self._last_emit = now
        self._next_interval = self._random_interval()
        return Tick(
            broker=self.name,
            symbol=self.symbol,
            bid=bid,
            ask=ask,
            spread=spread_points,
            timestamp=now - lag,
            local_timestamp=now_ns / 1e9,
            local_timestamp_ns=now_ns,
        )

    def get_ping(self) -> Optional[float]:
        return random.uniform(5, 25)

    def send_order(self, side: str, volume: float) -> OrderResult:
        # simulate 30–100ms execution with small slippage
        send_ns = time.time_ns()
        time.sleep(random.uniform(0.030, 0.100))
        fill_ns = time.time_ns()
        price = self._mid + (0.05 if side.upper() == "BUY" else -0.05)
        return OrderResult(
            ticket=random.randint(1_000_000, 9_999_999),
            broker=self.name, side=side, volume=volume,
            requested_price=price, fill_price=price + random.uniform(-0.02, 0.02),
            slippage_points=random.randint(0, 5),
            send_time=send_ns / 1e9, fill_time=fill_ns / 1e9,
            execution_ms=(fill_ns - send_ns) / 1e6,
            retcode=10009, comment="mock_fill",
        )

    @staticmethod
    def _random_interval() -> float:
        return random.uniform(0.05, 0.15)


def run_mock_broker(broker_cfg, queue, cmd_queue=None):
    broker = MockBroker(broker_cfg, queue, cmd_queue)
    broker.run()
