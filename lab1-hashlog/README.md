# lab1-hashlog

A Bitcask-style key/value store: an append-only log on disk, a full key index in RAM.
Every read is one hash lookup plus one disk seek; every write is one append.

- `src/lib.rs` — the engine (record format, replay, compaction)
- `src/db.rs` — the database layer: owns the log path, reports stats
- `src/bin/hashlog-cli.rs` — interactive console
- `src/bin/hashlog-server.rs` — HTTP API (std only, no framework)
- `examples/metrics.rs` — write/space amplification and the fsync gap

## Record format

```
| key_len: u32 le | value_len: u32 le | key bytes | value bytes |
```

`value_len == u32::MAX` marks a tombstone, and the record carries no value bytes.
Startup replays the log front to back to rebuild the index; a later record for a
key wins, a tombstone removes it.

## Console

```sh
cargo run -p lab1-hashlog --bin hashlog-cli -- data/mydb.log
```

```
hashlog> set greeting hello world
OK
hashlog> get greeting
hello world
hashlog> keys
greeting
(1 keys)
hashlog> compact
compacted 68 -> 39 bytes (42.6% reclaimed)
```

Commands: `set` `get` `del` `keys [prefix]` `stats` `compact` `sync` `help` `quit`.
Keys cannot contain spaces here (the value is the rest of the line); the HTTP API
has no such restriction.

One-shot mode, for scripting:

```sh
cargo run -p lab1-hashlog --bin hashlog-cli -- data/mydb.log set foo bar
cargo run -p lab1-hashlog --bin hashlog-cli -- data/mydb.log get foo
```

## HTTP API

```sh
cargo run -p lab1-hashlog --bin hashlog-server -- data/mydb.log 127.0.0.1:7878
```

| Method | Route | Behaviour |
| --- | --- | --- |
| `GET` | `/kv/<key>` | value as raw bytes, `404` if absent |
| `PUT` \| `POST` | `/kv/<key>` | request body becomes the value, `204` |
| `DELETE` | `/kv/<key>` | appends a tombstone, `204` (`404` if it was absent) |
| `GET` | `/keys` | live keys as a JSON array |
| `GET` | `/stats` | live key count and file size |
| `POST` | `/compact` | rewrite the log with live records only |
| `POST` | `/sync` | fsync the log |

```sh
curl -X PUT localhost:7878/kv/foo -d 'bar'
curl localhost:7878/kv/foo                      # bar
curl -X PUT localhost:7878/kv/user%3A42 -d '{"name":"ada"}'
curl localhost:7878/stats
curl -X POST localhost:7878/compact
```

Keys are percent-decoded, so any byte string is addressable.
Values are opaque bytes — JSON, protobuf, a JPEG, whatever the client sends.

## Concurrency, honestly

Reads are shared, writes are exclusive:

| operation | lock | why |
| --- | --- | --- |
| `GET`, `/keys`, `/stats`, `/sync` | read side | `&self` — no mutation, no cursor |
| `PUT`, `DELETE`, `/compact` | write side | one log, one tail, one order |

The read path is `&self` because the engine uses **positional reads** —
`pread(2)` via `read_exact_at`, which takes the offset as an argument rather
than leaning on the file's seek cursor. Nothing is mutated, nothing is shared
but the fd, so N threads can be at N different offsets in the same log at once.
The earlier `seek` + `read_exact` pair could not do this: the cursor is shared
mutable state, which forced `get(&mut self)` and made every read exclusive.
[tests/concurrency.rs](tests/concurrency.rs) pins the property down — those tests
do not compile against a `&mut self` read.

Serializing *writes* is not a compromise. There is one append-only log with one
tail, so every write must be ordered against every other write; that is the data
structure, not the lock. Concurrency in a Bitcask-shaped store is a read-side property.

What is still on the table: a reader holds the read lock for the duration of its
`pread` syscall, so a write blocks until in-flight reads drain. The next step is
to stop holding a store-wide lock across I/O at all — lock the index only long
enough to copy out a `u64` offset, release it, then read the file holding nothing.
That is how real Bitcask does it, and it needs the data files split from the index.

## Durability

Writes land in the page cache, not on the platter, until `POST /sync` (or `sync`
in the console). `examples/metrics.rs` measures what that costs:

```sh
cargo run -p lab1-hashlog --example metrics
```

## Known limits

These are the next labs' problems, listed so they are not mistaken for oversights:

- the whole key set must fit in RAM
- no range scans — a hash index cannot answer "keys between x and y" (lab 2)
- compaction is manual and stops the world
- no per-record checksum, so a torn write is detected as garbage lengths, not as corruption
- a crash mid-record leaves a partial tail that replay will choke on
