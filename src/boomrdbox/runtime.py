"""Own process handlers and disposable resources for one recording or replay."""

from __future__ import annotations

import signal
import threading
from contextlib import ExitStack, contextmanager
from typing import TYPE_CHECKING

from loguru import logger

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from types import FrameType

    import redis

    from boomrdbox.models import RedisConf


class StreamRuntime:
    """Bound the lifetime of a streaming command, including partial startup."""

    def __init__(self, client_factory: Callable[[RedisConf], redis.Redis[bytes]]) -> None:
        """Store the factory without opening a connection."""
        self._client_factory = client_factory
        self._running = False
        self._stop_event = threading.Event()
        self._client: redis.Redis[bytes] | None = None

    def _stop(self) -> None:
        self._running = False
        self._stop_event.set()

    def _handle_signal(self, _signum: int, _frame: FrameType | None) -> None:
        if not self._running:
            raise KeyboardInterrupt
        logger.info("Shutdown signal received, stopping...")
        self._stop()

    @contextmanager
    def _session(self) -> Iterator[ExitStack]:
        self._running = True
        self._stop_event.clear()
        with ExitStack() as stack:
            try:
                for sig in (signal.SIGINT, signal.SIGTERM):
                    original = signal.signal(sig, self._handle_signal)
                    stack.callback(signal.signal, sig, original)
                yield stack
            finally:
                self._stop()
                self._client = None
