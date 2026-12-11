# Append one self-contained record per Redis message

A capture can span several streams and end during a write. Persist independent MessagePack arrays so capture can append, rotate, and recover the complete prefix with the same reader used by replay and offline tools.

`record` tracks XREAD cursors per stream, optionally from the beginning. It flushes each record and syncs on rotation or close. A rotation-channel message starts a timestamped file, while time and size limits stop capture. Each array carries stream name, source message ID and fields. The reader tolerates an incomplete tail and skips malformed record shapes. [Capture loop](../../src/boomrdbox/recorder.py) · [Record reader/writer](../../src/boomrdbox/io.py) · [File compatibility](../../tests/test_io.py) · [Capture and rotation](../../tests/test_recorder.py)

`info` derives per-stream counts and time ranges. `truncate` retains an inclusive message-ID range, optionally starting where all streams have begun, with a Textual timeline for interactive selection. `convert` materializes the field union with message metadata for Parquet or CSV. Memory use for conversion therefore grows with the capture. [Offline operations](../../src/boomrdbox/tools.py) · [Interactive timeline](../../src/boomrdbox/tui.py) · [Range and conversion cases](../../tests/test_tools.py) · [Timeline cases](../../tests/test_tui.py)
