# Replay captured timing with fresh Redis IDs

The recorded ID supplies timing and ordering within a batch. Write each retained record with `XADD` and an automatically assigned ID so a replay can append to a nonempty target while reusing the source time gaps at the selected speed.

A producer filters and renames streams, prepares records and feeds bounded prefetch batches. Batch-local sorting and pipelined writes trade global order and exact per-record timing for throughput. `max_delay` caps long waits. Per-command Redis errors can be logged while processing continues. [Producer, pacing and pipeline](../../src/boomrdbox/player.py) · [Batch, filter and rename tests](../../tests/test_player.py) · [Real Redis round trips](../../tests/test_integration.py)

The stream model represents IDs as milliseconds plus sequence and remains independent of Redis and file I/O. Both truncate and play use that order, so a sequence suffix distinguishes two records captured in one millisecond. [MessageID and StreamRecord](../../src/boomrdbox/models.py) · [Domain cases](../../tests/test_models.py) · [Layer contracts](../../pyproject.toml)
