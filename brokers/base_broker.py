"""Broker abstraction. Each concrete broker runs in its own subprocess and emits ticks via mp.Queue."""
from abc import ABC, abstractmethod
from typing import Optional
import multiprocessing as mp
import queue

from storage.models import Tick, OrderResult


class BaseBroker(ABC):
    """Lives in its own subprocess. The main process never imports MT5; only the broker subprocess does."""

    def __init__(self, cfg, out_queue: mp.Queue, cmd_queue: Optional[mp.Queue] = None):
        self.cfg = cfg
        self.out = out_queue
        self.cmd = cmd_queue    # commands from main process (open/close)
        self.name = cfg.name
        self.symbol = cfg.symbol
        self._stop = False

    @abstractmethod
    def connect(self) -> bool: ...

    @abstractmethod
    def disconnect(self) -> None: ...

    def reconnect(self) -> bool:
        self.disconnect()
        return self.connect()

    @abstractmethod
    def poll_once(self) -> Optional[Tick]:
        """Return the latest tick if it's newer than the last one we emitted, else None."""

    def get_spread(self, tick: Tick) -> float:
        return tick.spread

    @abstractmethod
    def get_ping(self) -> Optional[float]:
        """Round-trip to broker server in milliseconds, if the API exposes it."""

    def send_order(self, side: str, volume: float) -> OrderResult:
        raise NotImplementedError(f"{self.name} does not implement send_order (execution disabled)")

    # --- subprocess entrypoint ---

    def run(self):
        """Top-level loop run in the broker subprocess."""
        import time, traceback
        backoff = 1.0
        while not self._stop:
            try:
                if not self.connect():
                    self._emit_event("error", f"connect failed for {self.name}; retry in {backoff:.0f}s")
                    time.sleep(backoff)
                    backoff = min(backoff * 2, 30.0)
                    continue
                backoff = 1.0
                self._emit_event("status", f"{self.name} connected")
                self._poll_loop()
            except KeyboardInterrupt:
                self._emit_event("status", f"{self.name} stopped")
                self._stop = True
                break
            except Exception as e:
                self._emit_event("error", f"{self.name} crash: {e}\n{traceback.format_exc()}")
                try:
                    self.disconnect()
                except Exception:
                    pass
                time.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    def _handle_cmd(self, cmd: dict) -> None:
        """Override in subclasses to handle open/close commands."""

    def _poll_loop(self):
        import time
        from threading import Event
        _pause = Event()
        _STALE_SECS = 10.0           # thêm thời gian trước khi reconnect
        _last_tick_mono = time.monotonic()

        while not self._stop:
            # Drain all pending commands before polling (non-blocking)
            if self.cmd is not None:
                while True:
                    try:
                        self._handle_cmd(self.cmd.get_nowait())
                    except queue.Empty:
                        break

            tick = self.poll_once()
            if tick is not None:
                _last_tick_mono = time.monotonic()
                self.out.put(("tick", tick))
                continue  # no sleep — stay hot for the next tick

            # No new tick: check staleness
            if time.monotonic() - _last_tick_mono > _STALE_SECS:
                self._emit_event(
                    "warning",
                    f"{self.name} no new ticks for {_STALE_SECS:.0f}s, reconnecting",
                )
                if not self.reconnect():
                    raise RuntimeError(f"{self.name} reconnect failed")
                _last_tick_mono = time.monotonic()
                continue

            # 5ms OS-cooperative wait (interruptible, lower CPU than busy-sleep)
            _pause.wait(timeout=0.005)

    def stop(self):
        self._stop = True

    def _emit_event(self, kind: str, msg: str):
        try:
            self.out.put((kind, {"broker": self.name, "msg": msg}))
        except Exception:
            pass
