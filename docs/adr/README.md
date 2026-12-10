# Redis recording and playback decisions

These decisions describe `main` at `025a0a0f613c95e8bce6c68a8455f4cdf10deb00`. These records supersede the former decision list in the [previous DOCS.md](https://github.com/sv-vibe/redis-stream-player/blob/025a0a0f613c95e8bce6c68a8455f4cdf10deb00/DOCS.md#decisions). The operational reference retains the recording layout, configuration keys and command syntax.

- [0001 · Append one self-contained record per Redis message](0001-append-independent-stream-records.md)
- [0002 · Configure read instances and playback destinations separately](0002-separate-capture-and-play-destinations.md)
- [0003 · Replay captured timing with fresh Redis IDs](0003-replay-timing-with-new-ids.md)

[Current verification plan](../current-plan.md)
