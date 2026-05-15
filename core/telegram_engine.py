"""Async, non-blocking Telegram sender. The pipeline calls send_nowait(); the sender task drains."""
import asyncio
import heapq
import logging
import time
from typing import Optional

log = logging.getLogger(__name__)


class TelegramEngine:
    """Priority queue of messages, drained by a single background task.
    Priorities: 0=critical (warnings), 1=signal, 2=heartbeat. Lower = sent sooner."""

    def __init__(self, token: str, chat_id: int, max_queue: int = 1000):
        self.token = token
        self.chat_id = chat_id
        self.max_queue = max_queue
        self._heap: list[tuple[int, float, str]] = []
        self._cond = asyncio.Condition()
        self._task: Optional[asyncio.Task] = None
        self._bot = None
        self._enabled = bool(token and chat_id)

    async def start(self):
        if not self._enabled:
            log.warning("Telegram disabled (token or chat_id missing). Messages will be dropped.")
            return
        try:
            from telegram import Bot
            self._bot = Bot(token=self.token)
        except Exception as e:
            log.error("Failed to construct Telegram Bot: %s", e)
            self._enabled = False
            return
        self._task = asyncio.create_task(self._loop())

    async def stop(self):
        if self._task:
            self._task.cancel()
            try: await self._task
            except asyncio.CancelledError: pass

    def send_nowait(self, message: str, priority: int = 1):
        if not self._enabled:
            log.info("(telegram disabled) %s", message.splitlines()[0])
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        loop.call_soon_threadsafe(self._push_nowait, priority, message)

    def _push_nowait(self, priority: int, message: str):
        if len(self._heap) >= self.max_queue:
            # drop a heartbeat if there's one in the heap, else drop this if it's a heartbeat
            for i, (p, _, _) in enumerate(self._heap):
                if p >= 2:
                    self._heap.pop(i); heapq.heapify(self._heap); break
            else:
                if priority >= 2:
                    return
                # last resort: drop oldest
                heapq.heappop(self._heap)
        heapq.heappush(self._heap, (priority, time.time(), message))
        # wake the sender
        asyncio.create_task(self._notify())

    async def _notify(self):
        async with self._cond:
            self._cond.notify()

    async def _loop(self):
        while True:
            async with self._cond:
                while not self._heap:
                    await self._cond.wait()
                _, _, msg = heapq.heappop(self._heap)
            await self._send_one(msg)

    async def _send_one(self, message: str, attempt: int = 0):
        try:
            from telegram.error import RetryAfter, TelegramError
        except ImportError:
            return
        try:
            await self._bot.send_message(
                chat_id=self.chat_id, text=message,
                parse_mode="HTML", disable_web_page_preview=True)
        except RetryAfter as e:
            await asyncio.sleep(getattr(e, "retry_after", 5) + 0.5)
            if attempt < 3:
                await self._send_one(message, attempt + 1)
        except TelegramError as e:
            log.warning("telegram send failed: %s", e)
        except Exception as e:
            log.warning("telegram send unexpected: %s", e)
