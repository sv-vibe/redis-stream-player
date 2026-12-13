"""Application layer: Redis stream recorder."""

from __future__ import annotations

import threading
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import redis as redis_lib
from loguru import logger
from tqdm import tqdm

from boomrdbox.instances import get_instance
from boomrdbox.io import (
    RecordWriter,
    create_redis,
    create_tunneled_redis,
    parse_stream_configs,
)
from boomrdbox.models import MessageID, RecordConf, StreamRecord
from boomrdbox.runtime import StreamRuntime

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import ExitStack

    from boomrdbox.models import RedisConf


class Recorder(StreamRuntime):
    """Records Redis stream messages to a msgpack file."""

    def __init__(
        self,
        conf: RecordConf,
        *,
        client_factory: Callable[[RedisConf], redis_lib.Redis[bytes]] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Initialize with recorder configuration."""
        super().__init__(client_factory or create_redis)
        self._clock = clock
        self._conf = conf
        self._stream_configs = parse_stream_configs(list(conf.streams.streams))
        self._rotate_flag = threading.Event()
        self._sub_thread: threading.Thread | None = None
        self._progress: tqdm[Any] | None = None
        logger.debug(
            f"Recorder: output={conf.output},"
            f" batch={conf.batch_size},"
            f" duration={conf.max_duration},"
            f" size_mb={conf.max_size_mb}",
        )

    def _subscribe_rotation(self, client: redis_lib.Redis[bytes]) -> None:
        """Watch for rotation signals via Redis SUBSCRIBE."""
        rotate_key = self._conf.rotate_key
        if not rotate_key:
            return

        def _listener() -> None:
            while self._running:
                try:
                    with client.pubsub() as pubsub:
                        pubsub.subscribe(rotate_key)
                        while self._running:
                            message = pubsub.get_message(timeout=0.25)
                            if message and message["type"] == "message":
                                self._rotate_flag.set()
                except redis_lib.exceptions.RedisError:
                    if not self._running:
                        break
                    logger.warning("SUBSCRIBE connection lost, reconnecting...")
                    self._stop_event.wait(timeout=1.0)

        self._sub_thread = threading.Thread(
            target=_listener,
            daemon=True,
            name="rotation-listener",
        )
        self._sub_thread.start()
        logger.debug(f"Rotation subscription thread started on key={rotate_key}")

    def run(self) -> None:
        """Run the recording loop until signal or limits reached."""
        with self._session() as stack:
            self._record(stack)

    def _record(self, stack: ExitStack) -> None:
        if self._conf.instance is not None:
            inst = get_instance(self._conf.instance)
            if inst is None:
                msg = (
                    f"Read instance {self._conf.instance!r} not found in config."
                    " Run 'boomrdbox setup list' to see configured instances."
                )
                raise ValueError(msg)
            self._client, tunnel = create_tunneled_redis(inst)
            if tunnel is not None:
                stack.callback(tunnel.stop)
            logger.info(f"Using read instance {self._conf.instance!r}")
        else:
            self._client = self._client_factory(self._conf.redis)
        stack.callback(self._client.close)
        self._client.ping()
        host = self._conf.redis.host
        port = self._conf.redis.port
        if self._conf.instance is None:
            logger.info(f"Connected to Redis at {host}:{port}")

        stream_keys = {sc.key: sc for sc in self._stream_configs}
        if not stream_keys:
            logger.error("No streams configured")
            return

        logger.info(f"Recording streams: {', '.join(stream_keys)}")

        last_ids = self._starting_cursors(self._client, stream_keys)

        self._rotate_flag.clear()
        self._subscribe_rotation(self._client)
        if self._sub_thread is not None:
            stack.callback(self._sub_thread.join, timeout=5.0)
        start_time = self._clock()

        with RecordWriter(self._conf.output) as writer:
            self._progress = tqdm(
                desc="Recording",
                unit=" msgs",
                disable=not self._conf.verbose,
            )

            try:
                self._record_loop(
                    writer,
                    stream_keys,
                    last_ids,
                    start_time,
                )
            finally:
                self._progress.close()
                self._progress = None

        total_elapsed = self._clock() - start_time
        logger.info(
            f"Recording complete: {writer.count} messages in {total_elapsed:.1f}s, file: {writer.path}",
        )

    def _starting_cursors(self, client: redis_lib.Redis[bytes], stream_keys: dict[str, Any]) -> dict[str, str]:
        """Resolve concrete per-stream positions before the recording loop."""
        last_ids = dict.fromkeys(stream_keys, "0-0")
        if not self._conf.from_beginning:
            # Snapshot all tails together. Reusing "$" after a different stream
            # wakes XREAD can skip messages that arrived between reads.
            with client.pipeline(transaction=True) as pipe:
                for key in stream_keys:
                    pipe.xrevrange(key, count=1)
                tails = pipe.execute()
            for key, entries in zip(stream_keys, tails, strict=True):
                if entries:
                    last_ids[key] = str(MessageID.parse(entries[0][0]))
        return last_ids

    def _check_limits(
        self,
        writer: RecordWriter,
        start_time: float,
    ) -> bool:
        """Check whether recording limits have been reached.

        Returns True if recording should stop.
        """
        max_duration = self._conf.max_duration
        if max_duration is not None:
            elapsed = self._clock() - start_time
            if elapsed >= max_duration:
                logger.info(f"Max duration {max_duration:.1f}s reached")
                return True

        max_size_bytes = int(self._conf.max_size_mb * 1024 * 1024) if self._conf.max_size_mb is not None else None
        if max_size_bytes is not None and writer.size >= max_size_bytes:
            logger.info("Max file size reached, stopping")
            return True

        return False

    def _maybe_rotate(self, writer: RecordWriter) -> None:
        """Rotate the output file if a rotation signal was received."""
        if self._rotate_flag.is_set():
            self._rotate_flag.clear()
            new_path = writer.rotate()
            logger.info(f"Rotated to {new_path}")

    def _record_loop(
        self,
        writer: RecordWriter,
        stream_keys: dict[str, Any],
        last_ids: dict[str, str],
        start_time: float,
    ) -> None:
        """Core XREAD recording loop."""
        assert self._client is not None  # noqa: S101
        client = self._client
        assert self._progress is not None  # noqa: S101
        progress = self._progress
        warned_streams: set[str] = set()
        last_status_time = start_time
        status_interval = 60.0
        start_wall = datetime.now(tz=UTC)

        while self._running:
            if self._check_limits(writer, start_time):
                break

            self._maybe_rotate(writer)

            now = self._clock()
            if now - last_status_time >= status_interval:
                elapsed = now - start_time
                elapsed_min = int(elapsed // 60)
                elapsed_sec = int(elapsed % 60)
                current_wall = datetime.now(tz=UTC)
                logger.info(
                    f"Status: {writer.count} messages collected,"
                    f" started {start_wall:%H:%M:%S},"
                    f" now {current_wall:%H:%M:%S},"
                    f" elapsed {elapsed_min}m{elapsed_sec:02d}s",
                )
                last_status_time = now

            streams_arg = {k: last_ids[k] for k in stream_keys if k in last_ids}
            if not streams_arg:
                break

            try:
                result = client.xread(
                    streams=streams_arg,
                    count=self._conf.batch_size,
                    block=1000,
                )
            except (redis_lib.exceptions.RedisError, OSError):
                if not self._running:
                    break
                logger.exception("XREAD error")
                self._stop_event.wait(timeout=1.0)
                continue

            if result is None:
                continue

            stream_summary = ", ".join(
                f"{s[0].decode() if isinstance(s[0], bytes) else s[0]}={len(s[1])}" for s in result
            )
            logger.debug(f"XREAD returned {len(result)} stream(s): {stream_summary}")

            batch_count = self._process_xread_result(
                result,
                stream_keys,
                warned_streams,
                last_ids,
                writer,
            )

            if batch_count > 0:
                progress.update(batch_count)

    def _process_xread_result(
        self,
        result: list[tuple[bytes, list[tuple[bytes, dict[bytes, bytes]]]]],
        stream_keys: dict[str, Any],
        warned_streams: set[str],
        last_ids: dict[str, str],
        writer: RecordWriter,
    ) -> int:
        """Process XREAD result and write records."""
        batch_count = 0
        for stream_data in result:
            stream_name_bytes, messages = stream_data
            try:
                stream_name = (
                    stream_name_bytes.decode() if isinstance(stream_name_bytes, bytes) else str(stream_name_bytes)
                )
            except (UnicodeDecodeError, AttributeError):
                logger.exception(f"Failed to decode stream name: {stream_name_bytes!r}")
                continue

            if stream_name not in stream_keys:
                if stream_name not in warned_streams:
                    logger.warning(f"Unexpected stream {stream_name}")
                    warned_streams.add(stream_name)
                continue

            for msg_id_bytes, fields_raw in messages:
                try:
                    msg_id_str = msg_id_bytes.decode() if isinstance(msg_id_bytes, bytes) else str(msg_id_bytes)
                except (UnicodeDecodeError, AttributeError):
                    logger.exception(f"Failed to decode message ID: {msg_id_bytes!r}")
                    continue

                fields: dict[str, object] = {}
                try:
                    for k, v in fields_raw.items():
                        key_str = k.decode() if isinstance(k, bytes) else str(k)
                        try:
                            fields[key_str] = v.decode() if isinstance(v, bytes) else v
                        except UnicodeDecodeError:
                            fields[key_str] = v
                except (UnicodeDecodeError, AttributeError):
                    logger.exception(
                        f"Failed to decode fields for {stream_name}/{msg_id_str}",
                    )
                    continue

                mid = MessageID.parse(msg_id_str)
                record = StreamRecord(
                    stream_name=stream_name,
                    message_id=mid,
                    fields=fields,
                )
                writer.write(record)
                batch_count += 1
                last_ids[stream_name] = msg_id_str

        return batch_count
