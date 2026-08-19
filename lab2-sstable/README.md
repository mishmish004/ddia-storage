# lab2-sstable

A sorted-string-table store: writes land in an in-memory **memtable**, which is
flushed to immutable **sorted segment files** on disk. Reads check the memtable,
then segments newest-to-oldest, using a *sparse* index plus a short scan.

- `src/lib.rs` — the engine (record format, segments, sparse index, compaction)
- `src/db.rs` — the database layer: owns the store directory, reports stats
- `src/bin/sstable-cli.rs` — interactive console
- `src/bin/sstable-server.rs` — HTTP API (std only, no framework)
- `examples/walcost.rs` — what fsync-per-write actually costs

## What this buys over lab 1

Lab 1 held **every** live key in RAM, so the key set had to fit in memory. Because
a segment here is sorted by key, we only keep one key in every `SPARSE_STRIDE`
(16) — to find a key we binary-search the sparse index for the closest key at or
below it, then scan forward a bounded number of records.

The index shrinks by ~16x. The cost is a short sequential scan instead of a single
direct seek, and reads may have to consult several segments instead of one file.

## The write-ahead log

A memtable is RAM, and RAM does not survive a crash. So every write is appended
to `wal.log` **before** it is applied to the memtable. The log is the durable
record; the memtable is a fast index over it.

On open the store replays the log back into the memtable, so it recovers exactly
the writes it acknowledged. On flush the memtable becomes a segment and the log
is reset — but strictly *after* the segment is fsynced. Crash in that window and
replay just rebuilds the memtable and flushes it again: a duplicate segment with
identical contents, correctly shadowed by id. Wasted space, never a wrong answer.

That ordering is the entire discipline. Reset the log first and a crash loses
everything between.

### What flush means now

Before the WAL, `flush` was how data became durable. It isn't any more — the log
already did that. `flush` is now a **space** operation: it earns the right to
discard the log, not to save the data. That also means `sync` no longer has to
mutate anything, so it went back to `&self` and can ride the read side of an
`RwLock` again, exactly as in lab 1.

### Durability policy

`WalSync::OnFlush` (the default) hands the bytes to the kernel and moves on.
`WalSync::EveryWrite` fsyncs each one. The difference is what you are defending
against — and it is not subtle:

```
20000 writes each

wal, kernel-buffered (default)        109049 writes/sec     183.40ms total
wal, fsync every write                   522 writes/sec       38.28s total
```

Buffered logging already survives a **process** crash: a panic, a kill, a
segfault. The bytes are out of the process and in the kernel's page cache. Only a
**power** cut or kernel panic can still take them, and that is the gap the second
row pays 209x to close. Most engines ship the first row for that reason.

### Torn tails

A crash can land mid-append, leaving a partial record at the end of the log. That
is expected, not corruption: the write was never acknowledged, so dropping it is
correct. Replay stops at the last record that is entirely present and truncates
the rest, so the fragment cannot be mistaken for a real record later.

This catches a *short* tail, which is what a torn append actually produces. It
cannot catch a tail whose bytes are garbage but plausibly sized — only a
per-record checksum can, and this lab does not have one.

## Record format

```
| key_len: u32 le | value_len: u32 le | key bytes | value bytes |
```

Same layout as lab 1, and `value_len == u32::MAX` still marks a tombstone. The
difference is ordering: records within a segment ascend by key, which is what
makes the sparse index and the early-exit scan possible.

The log uses the same layout, so one pair of read/write helpers serves both.

Segments are named `000001.seg`, `000002.seg`, … A higher id is newer and shadows
everything below it. On open the store adopts the segments already in the
directory and rebuilds each sparse index with one sequential pass — reading
headers and keys, skipping value bytes, retaining every 16th key.

## Console

```sh
cargo run -p lab2-sstable --bin sstable-cli -- data/mysst
cargo run -p lab2-sstable --bin sstable-cli -- --limit 4 data/mysst   # flush often
cargo run -p lab2-sstable --bin sstable-cli -- --fsync data/mysst     # power-safe, slow
```

```
sstable> set greeting hello world
OK
sstable> get greeting
hello world
sstable> stats
live keys  : 1
segments   : 0
memtable   : 1 / 1024 entries
sstable> flush
OK (1 segments)
sstable> compact
compacted 4 segments, 77 -> 44 bytes (42.9% reclaimed)
```

Commands: `set` `get` `del` `keys [prefix]` `stats` `flush` `compact` `sync` `help` `quit`.

`--limit N` sets the memtable flush threshold; a small value is the easiest way
to watch segments accumulate. `--fsync` selects `WalSync::EveryWrite`.

## Server

```sh
cargo run -p lab2-sstable --bin sstable-server -- data/mysst 127.0.0.1:7879 [limit]
```

```
GET    /kv/<key>   read a value      (404 if absent)
PUT    /kv/<key>   write body as the value
DELETE /kv/<key>   write a tombstone
GET    /keys       list live keys as JSON
GET    /stats      live keys, segment count, memtable fill
POST   /flush      roll the memtable into a new segment
POST   /compact    merge all segments, drop dead records
POST   /sync       fsync the write-ahead log
```

The store sits behind an `RwLock`. Reads take the shared side — segment lookups
are positional reads (`pread`) with no cursor to contend on, so any number of
GETs run concurrently.

`/sync` rides the read lock, exactly as in lab 1. Before the WAL it could not:
making the store durable meant flushing the memtable into a segment, a mutation,
so it took the write lock and shut every reader out. The log bought that route
back. `/flush` and `/compact` still take the write lock.

`sstable-server <dir> <addr> [limit] [anything]` — a fourth argument opts into
fsync-per-write.

## Compaction

`compact` merges every segment into one, dropping tombstones and shadowed values.
Dropping tombstones is only sound because this is a *full* compaction: a partial
merge that discarded a tombstone could let an older segment's value for that key
come back from the dead.

The merged segment is fully written and fsynced *before* any old file is unlinked.
A crash in between leaves the old segments in place, and since the merged one
carries a higher id it still shadows them — the reader gets the right answer
either way, just with wasted space until the next compaction.

## Known limits

- **No per-record checksum.** Replay detects a short tail but not a plausibly
  sized garbage one. A CRC per record is the real answer.
- **Compaction materialises the merged view in memory**, costing RAM proportional
  to the live key set. A real LSM streams a k-way merge across segment iterators,
  never holding more than one record per segment — that is lab 3's problem.
- **No bloom filter.** A read for an absent key scans every segment before giving
  up, which is the worst case this design has.
- **`keys` and `stats` fold every segment**, so they are operator tools, not hot paths.

## Tests

```sh
cargo test -p lab2-sstable
```

- `tests/conformance.rs` — the shared suite at four memtable limits, including one
  that forces a flush every 4 writes and one run after a compaction. Running the
  suite only at the default limit proves very little: everything stays in the
  memtable and a plain `BTreeMap` would pass.
- `tests/durability.rs` — flush, reopen, segment shadowing, tombstone survival,
  compaction, and binary keys across the sparse-index stride.
- `tests/concurrency.rs` — concurrent readers against many segments, against a
  flushing writer, and against a running compaction.
- `tests/wal.rs` — crash recovery: dropping a store without flushing, replaying
  deletes so they do not resurrect, a deliberately torn log tail, and recovery
  that spans both segments and log. Disable replay and 7 of these 10 fail.
