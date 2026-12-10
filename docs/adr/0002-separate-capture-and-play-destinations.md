# Configure read instances and playback destinations separately

An operator may need to record over an SSH tunnel to a production instance and replay into a disposable Redis. Keep named read connections separate from an explicit hostname allowlist checked before playback opens a client.

`setup` manages named Redis and optional SSH settings, including an interactive add form, and independently adds, removes or lists play hosts in user TOML. `setup` uses argparse for these persistent choices. Hydra supplies presets and overrides for `record`, `play`, `info`, `convert` and `truncate`. CLI connection overrides take precedence over Redis environment settings and preset defaults. [Command dispatch and setup](../../src/boomrdbox/cli.py) · [Config composition](../../src/boomrdbox/_config.py) · [Persistent settings](../../src/boomrdbox/instances.py) · [Persistence tests](../../tests/test_instances.py) · [CLI tests](../../tests/test_cli.py)

An absent or unusable play-host list defaults to the `redis` hostname. An explicit write destination must match a list entry, including when a read instance can reach the same server. This makes play authorization independent of stored capture credentials. [Destination check](../../src/boomrdbox/player.py) · [Allowed and refused hosts](../../tests/test_player.py)
