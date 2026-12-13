"""Application layer: Redis stream player."""

from __future__ import annotations

import queue
import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import msgpack
from loguru import logger
from tqdm import tqdm

from boomrdbox.instances import load_allowed_play_hosts
from boomrdbox.io import (
    RecordReader,
    create_redis,
)
from boomrdbox.models import (
    MessageID,
    PlayConf,
    StreamRecord,
    UnsafePlayTargetError,
)
from boomrdbox.runtime import StreamRuntime

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import ExitStack

    import redis as redis_lib

    from boomrdbox.models import RedisConf


def validate_play_target(host: str, allowed_hosts: list[str]) -> None:
    """Raise UnsafePlayTargetError if the host is not in the whitelist."""
    if host not in allowed_hosts:
        allowed = ", ".join(repr(h) for h in allowed_hosts)
        msg = (
            f"Play command refused: host {host!r} is not in the allowed"
            f" hosts list [{allowed}]. Configure allowed hosts via"
            f" 'boomrdbox setup play-hosts add <hostname>'."
        )
        raise UnsafePlayTargetError(msg)


def _format_utc_ms(ms: int) -> str:
    dt = datetime.fromtimestamp(ms / 1000, tz=UTC)
    return dt.strftime("%d-%m-%Y %H:%M:%S")


@dataclass(frozen=True)
class _BatchMeta:
    """Metadata about stream time boundaries for progress tracking."""

    first_ms: int
    last_ms: int


@dataclass(frozen=True)
class _PreparedRecord:
    """A record with pre-computed XADD fields ready for replay."""

    stream_name: str
    message_id: MessageID
    xadd_fields: dict[str, str | bytes]


class Player(StreamRuntime):
    """Replays recorded Redis stream messages."""

    def __init__(
        self,
        conf: PlayConf,
        *,
        client_factory: Callable[[RedisConf], redis_lib.Redis[bytes]] | None = None,
        wait: Callable[[float], bool] | None = None,
    ) -> None:
        """Initialize with player configuration."""
        super().__init__(client_factory or create_redis)
        self._wait = wait or self._stop_event.wait
        self._conf = conf
        self._exclude_streams: set[str] = set(conf.exclude_streams)
        self._rename_streams: dict[str, str] = dict(conf.rename_streams)
        self._progress: tqdm[Any] | None = None
        logger.debug(
            f"Player config: input={conf.input},"
            f" speed={conf.speed},"
            f" max_delay={conf.max_delay},"
            f" batch_size={conf.batch_size},"
            f" prefetch={conf.prefetch}",
        )

    def _prepare_fields(
        self,
        record: StreamRecord,
    ) -> dict[str, str | bytes]:
        """Prepare XADD fields from a record."""
        xadd_fields: dict[str, str | bytes] = {}
        for k, v in record.fields.items():
            key = k if isinstance(k, str) else str(k)
            xadd_fields[key] = v if isinstance(v, (str, bytes)) else str(v)
        return xadd_fields

    def _enqueue(
        self,
        q: queue.Queue[tuple[list[_PreparedRecord], _BatchMeta] | None],
        item: tuple[list[_PreparedRecord], _BatchMeta] | None,
    ) -> None:
        """Avoid a stranded producer if the consumer exits with a full queue."""
        while not self._stop_event.is_set():
            try:
                q.put(item, timeout=0.1)
            except queue.Full:
                continue
            return

    def _producer_loop(
        self,
        q: queue.Queue[tuple[list[_PreparedRecord], _BatchMeta] | None],
        reader: RecordReader,
    ) -> None:
        """Read records from file, prepare batches, and enqueue them."""
        batch_size = self._conf.batch_size
        try:
            batch: list[StreamRecord] = []
            first_ms: int | None = None
            last_ms = 0
            for record in reader:
                if self._stop_event.is_set():
                    break
                if record.stream_name in self._exclude_streams:
                    continue
                batch.append(record)

                if len(batch) >= batch_size:
                    batch.sort(key=lambda r: r.message_id)
                    prepared = [
                        _PreparedRecord(
                            stream_name=self._rename_streams.get(r.stream_name, r.stream_name),
                            message_id=r.message_id,
                            xadd_fields=self._prepare_fields(r),
                        )
                        for r in batch
                    ]
                    if first_ms is None:
                        first_ms = batch[0].message_id.ms
                    last_ms = max(last_ms, batch[-1].message_id.ms)
                    self._enqueue(q, (prepared, _BatchMeta(first_ms=first_ms, last_ms=last_ms)))
                    batch = []

            if batch and not self._stop_event.is_set():
                batch.sort(key=lambda r: r.message_id)
                prepared = [
                    _PreparedRecord(
                        stream_name=self._rename_streams.get(r.stream_name, r.stream_name),
                        message_id=r.message_id,
                        xadd_fields=self._prepare_fields(r),
                    )
                    for r in batch
                ]
                if first_ms is None:
                    first_ms = batch[0].message_id.ms
                last_ms = max(last_ms, batch[-1].message_id.ms)
                self._enqueue(q, (prepared, _BatchMeta(first_ms=first_ms, last_ms=last_ms)))
        except (msgpack.UnpackValueError, OSError, KeyError, TypeError):
            logger.exception("Producer thread error")
        finally:
            self._enqueue(q, None)

    def run(self) -> None:
        """Run the player, replaying all records from the file."""
        allowed_hosts = load_allowed_play_hosts()
        validate_play_target(self._conf.redis.host, allowed_hosts)

        with self._session() as stack:
            self._play(stack)

    def _play(self, stack: ExitStack) -> None:
        self._client = self._client_factory(self._conf.redis)
        stack.callback(self._client.close)
        self._client.ping()
        logger.info(
            f"Connected to Redis at {self._conf.redis.host}:{self._conf.redis.port}",
        )
        reader = RecordReader(self._conf.input)
        if self._exclude_streams:
            excluded = ", ".join(sorted(self._exclude_streams))
            logger.info(f"Excluding streams: {excluded}")
        if self._rename_streams:
            renames = ", ".join(f"{k} -> {v}" for k, v in self._rename_streams.items())
            logger.info(f"Renaming streams: {renames}")

        self._progress = tqdm(
            total=0,
            desc="Playing",
            bar_format="{desc}: {postfix} [{bar:30}] {percentage:3.0f}%",
            disable=False,
        )
        stack.callback(self._progress.close)
        self._progress.set_postfix_str("--.--.---- --:--:-- / --.--.---- --:--:--")

        q: queue.Queue[tuple[list[_PreparedRecord], _BatchMeta] | None] = queue.Queue(
            maxsize=self._conf.prefetch,
        )
        producer = threading.Thread(
            target=self._producer_loop,
            args=(q, reader),
            daemon=True,
        )
        producer.start()
        stack.callback(producer.join, timeout=5.0)

        prev_msg_id: MessageID | None = None
        replayed = 0

        while self._running:
            try:
                item = q.get(timeout=0.5)
            except queue.Empty:
                continue

            if item is None:
                break

            batch, meta = item
            self._replay_batch(batch, prev_msg_id)
            if batch:
                prev_msg_id = batch[-1].message_id
            replayed += len(batch)

            current_ms = batch[-1].message_id.ms if batch else meta.first_ms
            elapsed_ms = current_ms - meta.first_ms
            total_ms = meta.last_ms - meta.first_ms
            self._progress.n = elapsed_ms
            self._progress.total = max(total_ms, 1)
            self._progress.set_postfix_str(f"{_format_utc_ms(current_ms)} / {_format_utc_ms(meta.last_ms)}")
            self._progress.refresh()

        logger.info(f"Playback complete: {replayed} messages replayed")

    def _flush_pipeline(
        self,
        pipe: redis_lib.client.Pipeline[bytes],
        pipe_meta: list[tuple[str, dict[str, str | bytes]]],
    ) -> None:
        """Execute a pipeline and log any per-command failures."""
        results = pipe.execute(raise_on_error=False)
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                stream_name, xadd_fields = pipe_meta[i]
                field_keys = list(xadd_fields.keys())
                logger.error(
                    f"Failed to XADD to {stream_name} (fields: {field_keys}): {result}",
                )

    def _replay_batch(
        self,
        batch: list[_PreparedRecord],
        prev_msg_id: MessageID | None,
    ) -> None:
        """Replay a batch of prepared records with timing."""
        assert self._client is not None  # noqa: S101
        client = self._client
        speed = self._conf.speed
        max_delay = self._conf.max_delay

        logger.debug(f"Replaying batch of {len(batch)} records")

        local_prev_id = prev_msg_id

        pipe = client.pipeline(transaction=False)
        pipe_count = 0
        pipe_meta: list[tuple[str, dict[str, str | bytes]]] = []

        for record in batch:
            if not self._running:
                break

            if local_prev_id is not None:
                delta_ms = record.message_id.ms - local_prev_id.ms
                if delta_ms > 0:
                    delay = min((delta_ms / 1000.0) / speed, max_delay)
                    logger.debug(
                        f"Delay {delay:.3f}s (delta_ms={delta_ms}, speed={speed:.1f})",
                    )
                    if delay > 0:
                        # Flush pending commands before sleeping
                        if pipe_count > 0:
                            self._flush_pipeline(pipe, pipe_meta)
                            pipe = client.pipeline(transaction=False)
                            pipe_count = 0
                            pipe_meta = []

                        if self._wait(delay):
                            break

            pipe.xadd(record.stream_name, record.xadd_fields, id="*")
            pipe_meta.append((record.stream_name, record.xadd_fields))
            pipe_count += 1

            local_prev_id = record.message_id

        # Flush remaining commands
        if pipe_count > 0:
            self._flush_pipeline(pipe, pipe_meta)
