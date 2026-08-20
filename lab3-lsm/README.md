# lab3-lsm

A log-structured merge tree: a memtable in front, immutable sorted tables behind,
and — the part lab 2 did not have — a **shape** for those tables. Files are
organised into levels, each level ten times the size of the one above it, and
below L0 the tables on a level hold disjoint key ranges.

- `src/lib.rs` — the tree: levels, reads, flush, compaction, recovery
- `src/table.rs` — the on-disk table (`.sst`) and the record format
- `src/bloom.rs` — Bloom filters: "definitely absent?", answered from RAM
- `src/merge.rs` — the streaming k-way merge
- `src/wal.rs` — the write-ahead log
- `src/manifest.rs` — which tables exist, and on which level
- `src/crc.rs` — CRC-32, per record
- `src/db.rs` — the database layer: owns the store directory, reports stats
- `src/bin/lsm-cli.rs` — interactive console
- `src/bin/lsm-server.rs` — HTTP API (std only, no framework)
- `examples/readcost.rs` — what levels and filters are worth on the read path

Architectural decisions — locks, ownership, memory segmentation, and everything
that was deliberately *not* built — are in [`../decision.md`](../decision.md).

## What this buys over lab 2

Lab 2 had both halves of an LSM already, and it worked. What it lacked was
structure, and two things followed from that:

- a read for an absent key had to consult **every** segment before it could say
  "no", so read cost grew with the number of flushes;
- the only way to shrink the pile was `compact`, which merged everything into one
  file and materialised the merged view in a `BTreeMap` to do it — so compacting
  a store cost RAM proportional to the store.

Both are fixed here, and the read side is measurable:

```
40000 keys written, 20000 lookups for keys that do not exist

flat pile, no filters (lab 2)              50 tables    49.94 read/lookup       4319 lookups/sec
levelled, no filters                        3 tables     3.00 read/lookup      63716 lookups/sec
levelled + bloom filters (lab 3)            3 tables     0.03 read/lookup    4154670 lookups/sec
```

(`cargo run -p lab3-lsm --release --example readcost`. Keys are written in
scattered order, because ascending writes would hand each flushed table a neat
disjoint slice of the key space and flatter the flat pile unfairly.)

## The shape

```
  memtable      BTreeMap, absorbing writes, bounded by BYTES
     |  flush
     v
  L0    [t7] [t8] [t9] [t10]      ranges may overlap; searched newest-first
     |  compaction merges all of L0 with the overlapping part of L1
     v
  L1    [a-f] [g-m] [n-s] [t-z]   disjoint ranges, sorted: at most ONE table
     |                            can hold a given key
     v
  L2    ...                       10x the size budget of L1
```

L0 is the exception on purpose: tables arrive there straight from the memtable,
in time order, so their ranges overlap and a read has to check all of them. That
is why L0 is budgeted in **files** (`l0_trigger`) while every level below it is
budgeted in **bytes** — L0's cost to a reader is per file.

Every level below L0 holds tables with disjoint ranges, kept sorted, so a read
binary-searches for the one table that could hold the key. Read cost stops
growing with the data and starts growing with the number of levels.

**Lower level number means newer.** That single rule settles every precedence
question: memtable beats L0, L0 beats L1, and within L0 a higher table id beats
a lower one.

## The read path

1. **memtable** — a hit wins outright, including when the hit is a tombstone
2. **L0**, newest id first — for each table: key range check, then Bloom filter,
   then a sparse-index lookup and a bounded scan
3. **L1 and below** — binary search the level for the single table whose range
   contains the key; same two rejections, same lookup

The first table that *mentions* the key ends the search — including when what it
found is a tombstone. Stopping early is what makes a newer write shadow an older
one.

The two rejections before any I/O are worth naming separately, because they fail
for different reasons. The **range check** is free and rejects keys outside a
table's `[min, max]`. The **Bloom filter** is a few KB of RAM per table and
rejects keys inside the range that the table has never held. `metrics` counts
both, plus the false positives the filter costs.

## The table file

```
| record | record | ... | record |   data:   sorted, ascending by key
| bloom filter bytes | k          |   filter: "definitely absent?", from RAM
| (klen | key | offset) * n       |   index:  one key per 16 records
| footer (40 bytes, fixed)        |   footer: where the other three sections are
```

Lab 2's segment was a bare run of records, and its sparse index lived only in
RAM — so *opening* a segment meant reading every header and key in it. Here the
index is in the file. Opening reads the footer, the index and the filter (a few
KB) and never touches the data section: open cost is proportional to the **number
of tables**, not their size.

The index always includes the final record, so `max_key` is exact rather than
approximate — a range check that were merely approximate would send readers into
files that cannot hold their key. And because an entry names where the *next* one
starts, a lookup's scan is bounded by construction: at most one stride, never
"scan until you pass the key".

### Record format

```
| crc: u32 le | key_len: u32 le | value_len: u32 le | key bytes | value bytes |
```

Labs 1 and 2 used the same layout without the CRC, and `value_len == u32::MAX`
still marks a tombstone. The checksum covers the lengths as well as the payload —
checksumming only the payload would leave the header, the part that tells a
reader how many bytes to trust, unprotected.

This closes lab 2's headline known limit. Its replay could detect a *short* tail
and no more; a tail that was the right length and the wrong bytes replayed as if
it were real. `tests/wal.rs` writes exactly that tail and checks it does not.

## The manifest

Labs 1 and 2 needed no metadata file: a segment's name told you everything, since
a higher id was simply newer. Levels break that. A table's level is not a property
of its bytes, and compaction replaces a *set* of tables with a different set —
a change that has to be atomic, which a directory of files cannot express.

So the shape lives in one small file, replaced the only way POSIX offers to
replace something atomically:

1. write `MANIFEST.tmp`
2. fsync it — or the rename could publish a name whose contents are still in the
   page cache
3. `rename` it over `MANIFEST` — the atomic instant; this is the commit
4. fsync the **directory**, so the rename itself is durable

Step 4 is the one everybody forgets: fsyncing a file does not make its *name*
durable, because the directory entry lives in the parent.

Everything else follows. A `.sst` that exists but is not in the manifest is
garbage from a compaction that died before committing, and is **swept on open**.
A table in the manifest that does not exist is real data loss, and is an
**error** — opening anyway would mean quietly serving a store that forgot a level.

The manifest deliberately holds only `(level, id)`. Key ranges and sizes are
already in each table's footer, and a second copy is a second thing that can
disagree with the first.

## Compaction

`compact` runs whatever the tree currently wants, until no level is over budget:

- **L0 → L1** when L0 holds `l0_trigger` files. *All* of L0 goes in, because its
  tables overlap — leaving one behind would leave a table whose range overlaps
  the output, breaking the disjointness L1 depends on.
- **Ln → Ln+1** when a level exceeds its byte budget. One table is enough, since
  the level is already disjoint. Which one rotates round-robin, so an over-budget
  level gets rewritten evenly instead of the same table being merged forever.

Either way the inputs also include every table one level down whose range
overlaps, and the output replaces exactly that union — which is what keeps the
lower level disjoint. Output is cut into `target_file_bytes` files; the stream is
sorted with each key appearing once, so every cut lands between two keys.

### Tombstones

A tombstone may only be discarded when nothing below could still hold an older
value for that key — which is exactly the condition "this merge lands in the
deepest level that has data". Get it wrong and a deleted key comes back from the
dead, which is the nastiest bug this design can have: the store keeps serving
reads, the tests keep passing, and one day a deleted key is there again.
`tests/compaction.rs` spends most of its length on this.

`compact full` collapses every level into one and drops all tombstones — sound
for the same reason lab 2's full merge was, since nothing is left underneath.

### It streams

The merge is a binary heap holding one record per input: pop the smallest key,
refill from the input it came from. Memory is proportional to the number of
inputs, not the number of records — which is the promise lab 2's README made on
lab 3's behalf. Inputs are ordered newest-first and equal keys pop in that order,
so the newest version wins and the rest are drained and discarded.

## Console

```sh
cargo run -p lab3-lsm --bin lsm-cli -- data/mylsm
cargo run -p lab3-lsm --bin lsm-cli -- --tiny data/mylsm        # levels form in seconds
cargo run -p lab3-lsm --bin lsm-cli -- --no-compact data/mylsm  # watch L0 pile up
cargo run -p lab3-lsm --bin lsm-cli -- --fsync data/mylsm       # power-safe, slow
```

```
lsm> set greeting hello world
OK
lsm> fill 4000
OK (30 tables, depth 3)
lsm> fill 4000
OK (39 tables, depth 3)
lsm> levels
level  tables      bytes      budget    entries       RAM
L0          0        0 B    3 files          0       0 B
L1          2   13.6 KiB   16.0 KiB        217     960 B
L2          7   59.3 KiB   64.0 KiB        945    4.1 KiB
L3         30  250.6 KiB  256.0 KiB       3993   17.3 KiB
lsm> stats
path        : data/mylsm
live keys   : 4001
records     : 5158 (1.3x space amplification)
tables      : 39 over 4 level(s)
memtable    : 3 entries, 291 B / 4.0 KiB
wal         : 183 B (survives a process crash, not a power cut)
disk        : 323.5 KiB
index + bloom in RAM : 22.3 KiB
flushes     : 186
compactions : 171
lsm> compact full
full compaction: 40 tables -> 30, 323.8 KiB -> 251.1 KiB (22.5% reclaimed), 1157 records dropped
lsm> levels
level  tables      bytes      budget    entries       RAM
L0          0        0 B    3 files          0       0 B
L3         30  251.1 KiB  256.0 KiB       4001   17.4 KiB
```

Two `fill 4000` runs write the same 4000 keys twice, so 1157 shadowed records
were still sitting in the tree when the full compaction ran — the difference
between `live keys` and `records` is the store's space amplification, and
`compact full` is what turns it back into disk space.

Commands: `set` `get` `del` `keys [prefix]` `fill <n>` `stats` `levels` `metrics`
`flush` `compact` `compact full` `sync` `help` `quit`.

`--tiny` shrinks every threshold by three orders of magnitude, which is the only
practical way to watch a level fill and drain without writing a gigabyte first.

One-shot mode, for scripting:

```sh
cargo run -p lab3-lsm --bin lsm-cli -- data/mylsm set foo bar
cargo run -p lab3-lsm --bin lsm-cli -- data/mylsm get foo
```

## Server

```sh
cargo run -p lab3-lsm --bin lsm-server -- data/mylsm 127.0.0.1:7880
```

| Method | Route | Behaviour |
| --- | --- | --- |
| `GET` | `/kv/<key>` | value as raw bytes, `404` if absent |
| `PUT` \| `POST` | `/kv/<key>` | request body becomes the value, `204` |
| `DELETE` | `/kv/<key>` | tombstone, `204` (or `404` if it was already absent) |
| `GET` | `/keys` | live keys as JSON |
| `GET` | `/stats` | live keys, tables, memtable fill, RAM held |
| `GET` | `/levels` | the shape of the tree, level by level |
| `GET` | `/metrics` | what the read path has been costing |
| `POST` | `/flush` | roll the memtable into a new L0 table |
| `POST` | `/compact` | run whatever compactions the tree wants |
| `POST` | `/compact/full` | collapse every level into one |
| `POST` | `/sync` | fsync the write-ahead log |

Flags come before the positional arguments: `--tiny`, `--fsync`, `--no-bloom`.

One `RwLock` around the whole store, as in labs 1 and 2. Reads take the shared
side and run concurrently — every read on every path is a positional read
(`pread`) with no cursor to contend on. `/sync` rides the **read** lock, as it
has since the write-ahead log arrived in lab 2: the durable copy already exists,
so making it stick is an fsync and not a mutation.

`/flush` and `/compact` take the write lock, and that is the honest weak point:
while a compaction runs, every reader waits. See
[`../decision.md`](../decision.md) for what a background compactor would take.

## Known limits

- **Compaction runs on the caller's thread, inside the write lock.** A large
  merge stalls every reader for its whole duration. This is the biggest gap
  between this lab and a production engine, and `decision.md` sets out exactly
  what closing it would cost.
- **No block cache and no block structure.** A table is a flat run of records,
  and caching is left entirely to the OS page cache. Real engines cut the data
  into ~4 KB blocks with their own cache, which also lets them checksum and
  compress per block instead of per record.
- **No snapshots or sequence numbers.** A read sees whatever the tree holds at
  the instant it takes the lock. Without per-record sequence numbers there is no
  way to ask for a consistent view across several reads.
- **No range scans in the public API.** The machinery exists — `for_each_live`
  is a full merged scan — but there is no `scan(from, to)` bounded iterator.
- **The manifest is rewritten in full** on every structural change, rather than
  appended to as an edit log. A few hundred bytes here; not free at a million
  tables.
- **`keys`, `key_count` and `stats` merge every table**, so they are operator
  tools, not hot paths.

## Tests

```sh
cargo test -p lab3-lsm
```

- `tests/conformance.rs` — the shared suite at six configurations: everything in
  memory, tiny thresholds that force several levels, 1 KiB output files, filters
  disabled, after a full compaction, and with compaction switched off entirely.
  Running the suite only at default settings proves very little — everything
  stays in the memtable and a plain `BTreeMap` would pass.
- `tests/durability.rs` — flush, reopen, level shape surviving a restart, table
  shadowing, tombstone survival, the orphan sweep, a manifest naming a missing
  table, a flipped byte in a table, and binary keys.
- `tests/compaction.rs` — the L0 trigger, level disjointness under interleaved
  writes, a deleted key that must not come back, a tombstone that must not be
  dropped too early, space reclaimed by a full compaction, and the Bloom filters
  keeping absent reads off the disk.
- `tests/wal.rs` — crash recovery: dropping a store without flushing, replaying
  deletes so they do not resurrect, a short torn tail, a plausibly sized garbage
  tail caught by the checksum, corruption mid-log, and recovery spanning both
  tables and log.
- `tests/concurrency.rs` — concurrent readers across the whole tree, against a
  flushing and compacting writer, against a running compaction, and a check that
  the atomic read counters do not lose increments under contention.
- unit tests in `src/crc.rs` and `src/bloom.rs` — the published CRC-32 check
  value, and the Bloom filter's one inviolable property: no false negatives.
