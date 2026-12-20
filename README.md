# boomrdbox

**English** · [Русский](./README.ru.md) · [Latviešu](./README.lv.md)

Record Redis Streams in a MessagePack file and replay them with the original timing or a different speed. Install with pip or uv.

```bash
pip install boomrdbox
```

```bash
uv pip install boomrdbox
```

## Record and inspect

Start a recording and inspect it after stopping. To include existing entries, use `from_beginning=true`. The remaining examples limit duration and size or select a rotation key.

```bash
boomrdbox record output=recording.msgpack
```

```bash
boomrdbox info input=recording.msgpack
```

```bash
boomrdbox record output=recording.msgpack from_beginning=true
```

```bash
boomrdbox record max_duration=60 max_size_mb=100
```

```bash
boomrdbox record rotate_key=boomrdbox:rotate
```

## Replay safely

**Playback writes to Redis.** Use a separate test instance. Only `redis` is allowed by default. Check the destination and allowed hosts before playback. Named recording connections do not grant permission to write.

```
UnsafePlayTargetError: Play command refused: host 'prod-redis' is not in the allowed hosts list ['redis'].
```

```bash
boomrdbox setup play-hosts list                 # посмотреть текущий список
boomrdbox setup play-hosts add redis-dev        # добавить хост
boomrdbox setup play-hosts remove redis-dev     # удалить хост
```

Play at normal or double speed, omit a stream or change its destination name.

```bash
boomrdbox play input=recording.msgpack
```

```bash
boomrdbox play input=recording.msgpack speed=2.0 max_delay=10
```

```bash
boomrdbox play input=recording.msgpack 'exclude_streams=[sensor:camera]'
```

```bash
boomrdbox play input=recording.msgpack 'rename_streams={sensor:imu: sensor:imu_replay}'
```

## Convert and trim

Export Parquet or CSV. Trim by ID, detect the start automatically or use the interactive editor. Use Tab to select a boundary, arrows to adjust it, Enter to write and Esc to cancel.

```bash
boomrdbox convert input=recording.msgpack output=data.parquet format=parquet
boomrdbox convert input=recording.msgpack output=data.csv format=csv
```

```bash
boomrdbox truncate input=recording.msgpack output=slice.msgpack \
    from_id=1709312000000-0 to_id=1709312010000-0
```

```bash
boomrdbox truncate input=recording.msgpack output=trimmed.msgpack auto_start=true
```

```bash
boomrdbox truncate input=recording.msgpack output=slice.msgpack interactive=true
```

## Connections and streams

These are alternative examples for named sources, SSH, environment variables, stream selection and verbose logging. `setup remove` removes the saved connection.

```bash
boomrdbox setup add staging --host 10.0.0.5 --port 6379 --db 0
```

```bash
boomrdbox setup add prod --host redis-internal --port 6379 \
    --ssh-host bastion.corp.net --ssh-port 22 --ssh-user deploy --ssh-key ~/.ssh/id_ed25519
```

```bash
boomrdbox setup add prod --interactive
```

```bash
boomrdbox setup list
boomrdbox setup remove staging
```

```bash
boomrdbox record instance=prod output=recording.msgpack
```

```bash
boomrdbox record redis=prod                # использовать пресет prod
boomrdbox record redis.host=10.0.0.5 redis.port=6380
```

```bash
REDIS_HOST=10.0.0.5 REDIS_PORT=6380 boomrdbox record
REDIS_PASSWORD=secret boomrdbox play input=recording.msgpack
```

```bash
boomrdbox record streams=events            # использовать пресет events
boomrdbox record 'streams.streams=[{key: mystream}]'
```

```bash
boomrdbox record verbose=true
boomrdbox play input=recording.msgpack verbose=true
```

## Docker Compose

```bash
docker compose up -d    # запускает Redis на порту 6389 и RedisInsight на порту 5540
```

```bash
boomrdbox record redis.port=6389
```

```bash
bash integration/integration_test.sh              # запуск с автоочисткой
bash integration/integration_test.sh --keep-redis  # оставить Redis для инспекции
```

## Development

```bash
git clone git@github.com:<org>/boomrdbox.git
cd boomrdbox
uv sync --dev

uv run pytest
uv run ruff check .
uv run mypy .
uv run lint-imports && uv run vulture
```
