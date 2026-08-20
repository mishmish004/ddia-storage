# Architectural decisions

Every non-obvious choice in this repository, why it was made, what it costs, and
what was rejected to make it.

- **§0–§9** — lab 3 (`lab3-lsm`), the LSM tree, where the design first has enough
  moving parts to need a document. The lineage from labs 1 and 2 runs through it.
- **§10–§14** — lab 4 (`lab4-btree`), the B-tree: update in place, and the point
  at which the concurrency story inverts.
- **§15–§19** — lab 5 (`lab5-column`), the column store: the only engine here
  that is not answering "give me the row with this key".
- **§20** — all five side by side.

The reference for the *shape* of these engines is Kleppmann, **Designing
Data-Intensive Applications**, Chapter 3 ("Storage and Retrieval") — hash indexes
and Bitcask, SSTables and LSM-trees, memtables, compaction strategies, Bloom
filters, B-trees and their write-ahead log, and column-oriented storage. Where a
decision follows DDIA it says so; where it departs, it says why.

---

## 0. The lineage, and the debts each lab left

| lab | design | what it could not do |
| --- | --- | --- |
| 1 `hashlog` | Bitcask: append-only log, **every** key in a RAM hash index | key set must fit in RAM; one seek per read; compaction rewrites the world |
| 2 `sstable` | memtable + sorted immutable segments + sparse index + WAL | absent-key reads scan every segment; compaction materialises the merged view in RAM; opening a segment rescans it; no checksums |
| 3 `lsm` | levels, Bloom filters, streaming k-way merge, persisted index, manifest, CRCs | compaction is synchronous and holds the write lock; no block cache; no snapshots |
| 4 `btree` | fixed-size pages, updated in place; buffer pool; a WAL of whole page images | reads serialise on the buffer pool; deletes never rebalance; pages carry no checksum |
| 5 `column` | typed columns, per-column encodings, zone maps, materialized aggregates | a point lookup decodes a whole column block; merges are full rewrites |

Lab 2's README named three of its own limits and said the third — "a real LSM
streams a k-way merge across segment iterators… that is lab 3's problem" —
explicitly. Lab 3 pays all three: [§1.5](#15-streaming-k-way-merge),
[§1.3](#13-bloom-filters-per-table), [§2.4](#24-crc-32-per-record).

Labs 1–4 all answer the same question and differ only in how. Lab 5 changes the
question, and every decision in §15–§19 follows from that.

---

## 1. Data layout

### 1.1 Leveled compaction, not size-tiered

**Decision.** Tables are organised into levels. L0 takes flushed memtables
directly; each level below holds tables with **disjoint** key ranges and a byte
budget `level_ratio` (10) times the level above it. Compaction merges a slice of
level *n* with the overlapping tables of level *n+1*.

**Why.** DDIA presents two families. *Size-tiered* merges same-size files into a
bigger one (HBase, Cassandra by default); *leveled* keeps each level
range-partitioned (LevelDB, RocksDB, and the reason LevelDB is named that). The
difference that decides it here is the read path: under size-tiering a key can be
in any file in a tier, so a read fans out; under leveling, **one** table per level
can hold a given key, so a read is a binary search per level. This series is about
making the read path legible, and leveling is the shape where read cost is
`O(levels)` — logarithmic in the data — instead of `O(files)`.

**Costs.** Higher write amplification: a record is rewritten once per level it
passes through, roughly `ratio` times per level in the worst case. Size-tiering
writes less and reads worse. That trade — read amplification against write
amplification against space amplification, pick two — is the whole subject.

**Rejected.** Size-tiered (worse reads, and lab 2 already showed what an
unstructured pile costs); a single sorted run with in-place updates (that is a
B-tree, and it is lab 4's job to be the other side of this argument).

### 1.2 L0 overlaps, and is budgeted in *files* not bytes

**Decision.** L0 tables may overlap arbitrarily and are searched newest-id-first.
L0 is compacted when it holds `l0_trigger` (4) **files**, not when it exceeds a
byte budget. When it is compacted, *all* of L0 goes in.

**Why.** A flush must be cheap and unconditional — it exists so the write-ahead
log can be discarded, and it must not have to wait for a merge. Writing the
memtable straight out means consecutive tables overlap in key range. Their cost
to a reader is therefore **per file**, not per byte: four small overlapping tables
cost four lookups just like four large ones. Budget the thing that costs.

All of L0 goes in because leaving one behind would leave a table whose range
overlaps the compaction's output — and the output lands in L1, which is required
to be disjoint. The invariant would break silently: reads keep working, they just
start returning whichever of two candidate tables the binary search lands on.

### 1.3 Bloom filters per table

**Decision.** Each table carries a Bloom filter over its keys, 10 bits per key,
6 probes, stored in the file and loaded into RAM when the table opens. A read
checks the key range first (free), then the filter, before touching the data.

**Why.** DDIA: "the LSM-tree algorithm can be slow when looking up keys that do
not exist… storage engines often use additional Bloom filters." That is exactly
lab 2's worst case, and it is not a rare one — every insert-if-absent, every
cache miss, every `404` is an absent-key read. Measured
(`examples/readcost.rs`, 40k keys, 20k absent lookups):

```
flat pile, no filters (lab 2)              50 tables    49.94 read/lookup       4319 lookups/sec
levelled, no filters                        3 tables     3.00 read/lookup      63716 lookups/sec
levelled + bloom filters (lab 3)            3 tables     0.03 read/lookup    4154670 lookups/sec
```

**The contract, and why it is asymmetric.** A filter may say "maybe" about a key
it has never seen — a false positive, costing one wasted lookup. It may **never**
say "absent" about a key it holds; a false negative is a lost value and the read
path would simply be wrong. Every design choice in `bloom.rs` bends that way: an
empty or disabled filter answers "maybe", a filter that fails to decode answers
"maybe", `bits_per_key = 0` answers "maybe".

**Sub-decisions.**
- *One hash, not six.* Kirsch–Mitzenmacher: `h_i = h1 + i·h2` has asymptotically
  the same false-positive rate as k independent hashes. We take LevelDB's version
  — one 64-bit FNV-1a hash split into a start and a stride. Six real hashes per
  lookup would cost more than the disk read being avoided.
- *k is stored inside the filter*, as a trailing byte, so a table written under
  one `bits_per_key` setting still reads correctly after the setting changes. The
  filter describes itself.
- *A 64-bit floor on the bit array*, because a filter of a handful of bits is
  nearly all ones and answers "maybe" to everything. The memory is irrelevant;
  the wasted reads are not.

### 1.4 The table's index lives *in the table*

**Decision.** A `.sst` is `data | bloom | sparse index | 40-byte footer`. Opening
reads the footer, the index and the filter, and never touches the data section.

**Why.** Lab 2 kept the sparse index only in RAM, so opening a segment meant
reading every header and key in it — open cost proportional to bytes on disk. An
LSM holding dozens of tables cannot pay that per start. Persisting it makes open
cost proportional to the **number** of tables.

**Sub-decisions.**
- *The last record is always in the index*, even off-stride, so `max_key` is
  exact. An approximate range check would send readers into files that cannot
  hold their key — a correctness-adjacent bug that only shows up as slowness.
- *An index entry names where the next entry starts*, so a lookup's scan is
  bounded by construction (at most one stride), not by "scan until you pass the
  key". This is the one place lab 3's scan is strictly tighter than lab 2's.
- *Stride 16*, unchanged from lab 2, so the two labs' RAM figures compare.
- *The footer is fixed-size and last*, because a reader has to find it without
  already knowing anything about the file. Its magic (`LSM1`) makes a future
  format change a loud error instead of a confident misreading.

### 1.5 Streaming k-way merge

**Decision.** Compaction merges through a `BinaryHeap` holding **one record per
input**. Inputs are ordered newest-first; equal keys pop in that order, so the
newest wins and the rest are drained.

**Why.** Lab 2 built the merged view in a `BTreeMap` first: compaction cost RAM
proportional to the store, which fails exactly when the store outgrows RAM —
the condition a storage engine exists to handle. The heap costs `O(k)` records
and `O(log k)` per record.

**Caveat.** "Newest first" is the entire correctness of the merge. Get the
precedence backwards and compaction resurrects everything the store ever deleted,
silently. `tests/compaction.rs` is mostly about this one failure.

### 1.6 Tombstones, and exactly when one may be dropped

**Decision.** A delete writes a record with `value_len == u32::MAX` and no value
bytes. A tombstone is discarded by a compaction **only** when the merge lands in
the deepest level that holds data.

**Why.** Tables are immutable, so a delete cannot edit anything; it can only add
a newer record that shadows the old one. That shadow is only safe to *remove*
when there is nothing below that could still hold an older value for the key.
"Merging into the bottom-most non-empty level" is precisely that condition.

`compact full` drops all tombstones because there is, by construction, nothing
underneath afterwards — the same argument lab 2 used for its full merge.

**Cost.** A store that deletes heavily carries its tombstones until they reach
the bottom, so `records` can exceed `live_keys` for a long time. `stats` reports
the ratio as space amplification rather than hiding it.

**Encoding.** `u32::MAX` as the length costs no extra bytes: a real value can
never be that long, so the length field doubles as the flag. Inherited unchanged
from labs 1 and 2, because the record format is the one thing the three engines
share and it is worth being able to read all three with the same eyes.

### 1.7 The memtable is bounded by bytes, not entries

**Decision.** Flush at `memtable_bytes`, estimated as
`key + value + 48` per entry, with overwrites adjusting rather than adding.

**Why.** Lab 2 counted entries. A thousand 4-byte values and a thousand 4 MB
values are not the same amount of memory, and memory is the thing being budgeted.
DDIA says the same in passing: flush "when the memtable gets bigger than some
threshold — typically a few megabytes."

**Caveat.** The 48 bytes is an estimate of two `Vec` headers plus an entry's
share of a `BTreeMap` node. It only has to be roughly right; its job is to stop a
million tiny keys from being counted as almost no memory at all. It is *not*
`size_of` anything, and a `BTreeMap` will not honour it exactly.

**Overwrite accounting matters.** Counting an overwrite as an addition would make
one hot key flush the memtable over and over, turning a workload with excellent
locality into the worst case.

---

## 2. Durability and ordering

Everything in this section is about **order**. Not one of these steps is
expensive; getting them in the wrong sequence is what loses data.

### 2.1 Write-ahead log before memtable

Unchanged from lab 2, and the reason it exists: a memtable is RAM. Every write is
appended to `wal.log` *before* it is applied, so there is no instant at which the
store has acknowledged a write the log does not describe. If the append fails,
the memtable has not been touched and the store still matches the log exactly.

### 2.2 Flush ordering

```
1. write the table file, fsync it
2. commit the manifest (atomic rename + directory fsync)
3. only then reset the log
```

- Crash after 1 → the table is an orphan, swept on open; the log still has the
  records.
- Crash after 2 → the records are in both the table and the log; replay puts them
  back in the memtable, where they shadow identical copies below. Wasted work,
  never a wrong answer.
- Reset the log first and a crash between the reset and the fsync loses
  everything in between.

### 2.3 Compaction ordering

```
1. write every output table, fsync each
2. commit the manifest (which stops naming the inputs)
3. only then unlink the input files
```

The manifest rename is the commit. Before it, the outputs are garbage and the
inputs are the truth; after it, the reverse. There is no third state, which is
the whole reason the manifest exists ([§3.1](#31-the-manifest-holds-only-what-the-files-cannot)).

### 2.4 CRC-32 per record

**Decision.** Every record — in a table and in the log — carries a CRC-32 (IEEE)
over its lengths *and* payload. It is verified on every read. A mismatch is an
`io::Error`, never a value.

**Why.** This closes lab 2's headline known limit. Its replay could detect a
*short* tail; a tail that was the right length and the wrong bytes replayed as if
it were real. Checksumming the lengths as well as the payload matters because the
header is the field that tells a reader how many bytes to trust — the last one you
want unprotected.

**Rejected: per-block checksums.** Real engines checksum ~4 KB blocks, which is
cheaper and pairs with compression. That requires a block-structured table
([§7](#7-rejected-and-deferred)), which this lab does not have. Per-record is the coarsest thing that works without one.

**Caveat.** A CRC detects corruption; it does not repair it. There is no
redundancy here, so a rotted byte in a table makes that record unreadable — by
design, since serving it would be worse.

### 2.5 The recovery policy for damage

| situation | policy | why |
| --- | --- | --- |
| short or checksum-failing tail in the log | truncate from there, keep the prefix | the write was never acknowledged; dropping it is correct, and truncating stops the fragment being mistaken for a record later |
| corruption **mid**-log | keep the prefix, drop the rest | once we cannot trust where a record ends, we cannot trust where the next one begins |
| `.sst` not named by the manifest | delete it on open | a compaction or flush that died before committing |
| table named by the manifest but missing | **refuse to open** | this is data loss, not garbage; a store that quietly forgot a level is worse than one that says so |
| checksum failure in a table | error on that read | the rest of the store still works |

### 2.6 fsync the directory, not just the file

A rename or an unlink changes the **parent** directory, and fsyncing a file does
not make its *name* durable. `manifest::sync_dir` opens the directory and fsyncs
it after every rename and after compaction's unlinks. On non-Unix this degrades
to a no-op, which is honest but not equivalent — Windows wants `ReplaceFile` or a
transaction, and this repo does not pretend otherwise.

### 2.7 `WalSync::OnFlush` is the default

Kernel-buffered logging already survives a **process** crash — panic, kill,
segfault — because the bytes are out of the process and in the page cache. Only a
power cut or kernel panic can still take them, and `EveryWrite` pays a disk round
trip per write to close that gap. Lab 2 measured the difference at ~209x. Most
engines ship the buffered default for that reason; `--fsync` is one flag away.

---

## 3. Metadata

### 3.1 The manifest holds only what the files cannot

**Decision.** `MANIFEST` is `magic | crc | count | (level, id)*`, replaced by
tmp-write → fsync → `rename` → directory fsync.

**Why a manifest at all.** Labs 1 and 2 needed none: a segment's id *was* its
recency, so the directory listing was the metadata. Levels break that twice — a
table's level is not a property of its bytes, and compaction replaces a *set* of
tables with a different set. Nothing in a filesystem makes "create three files and
delete four" a single event. `rename(2)` is atomic, so one syscall commits an
arbitrarily complicated reshaping of the tree.

**Why so little in it.** Key ranges, entry counts and sizes are already in each
table's footer. A second copy is a second thing that can disagree with the first,
and there is no third place to break the tie.

**Rejected: an append-only edit log** (what LevelDB and RocksDB actually do), where
committing a compaction is one small append rather than a rewrite of the whole
list. At this scale the rewrite is a few hundred bytes; at a million tables it
would not be. Deferred, not dismissed.

**Rejected: encoding the level in the filename** (`L2-000007.sst`). Cheap, but it
makes a compaction a multi-file rename with no atomic commit point — which is the
exact problem the manifest exists to solve.

### 3.2 Table ids are monotonic and never reused while live

`{id:010}.sst`, allocated from a counter seeded at `max(manifest ids) + 1`. Within
L0 the id **is** the recency order, which is what makes "iterate L0 backwards"
correct. Ids of swept orphans are reused, which is harmless — the file is gone.

---

## 4. Concurrency, locks, and ownership

This is the section the code's type signatures are really about.

### 4.1 There is exactly one lock, and it is not in the engine

**Decision.** The engine contains no lock. `Lsm` and `Db` are plain owned values:
writes take `&mut self`, reads take `&self`. The **server** wraps the whole store
in one `Arc<RwLock<Db>>`.

**Why.** Rust's `&`/`&mut` split already *is* a reader-writer lock, checked at
compile time. Expressing the concurrency rule in the type signatures means the
lock discipline cannot be got wrong at the call site: you cannot call `set`
through an `RwLockReadGuard`, and the compiler says so. Putting a lock inside the
engine as well would mean two locks describing the same invariant, and the inner
one would be dead weight for every single-threaded user (the CLI, every test).

**The protocol the types encode.**

| method | receiver | lock side | note |
| --- | --- | --- | --- |
| `get`, `keys`, `stats`, `levels`, `metrics` | `&self` | read | any number at once |
| `sync` | `&self` | **read** | the WAL already holds the durable copy, so this is an fsync, not a mutation — the property lab 2's log bought back |
| `set`, `delete`, `flush`, `compact`, `full_compact` | `&mut self` | write | exclusive |

`sync` being on the read side is worth dwelling on: in lab 1 and pre-WAL lab 2 it
had to flush the memtable first, which is a mutation, so making the store durable
locked every reader out. The write-ahead log turned durability into an fsync.

### 4.2 Reads take `&self` only because every read is positional

`pread` (`read_exact_at` on Unix, `seek_read` on Windows) takes the offset as an
argument. A `Seek` + `Read` pair would need `&mut File`, and the file cursor would
be shared mutable state that concurrent readers yank out from under each other.
That single choice — inherited from lab 1 — is what makes the whole read path
`&self`, and therefore what makes `RwLock` worth using at all.

### 4.3 Metrics are atomics: interior mutability, deliberately scoped

`get` counts what it did, and `get` takes `&self`. So `Metrics` is a struct of
`AtomicU64`, mutated through a shared reference.

`shared/src/lib.rs` predicted this, in a comment written two labs earlier:

> an engine that wants to mutate on read (a block cache, a bloom filter counter)
> now needs interior mutability — a Mutex or an atomic around just that piece —
> instead of taking the whole store exclusively. That is the correct trade. The
> read path is the hot path.

`Ordering::Relaxed` throughout: nothing is ordered *against* these numbers, and
no reader makes a decision based on them. They are diagnostics, and paying for
`SeqCst` on the hot path to make diagnostics precisely ordered would be exactly
backwards. `tests/concurrency.rs` checks they do not lose increments under eight
concurrent readers.

`snapshot()` returns a plain-integer copy rather than a `&Metrics`, so a caller
that wants to print the numbers does not have to keep the lock guard alive while
it formats them.

### 4.4 Poisoning is ignored, and it is safe to ignore *here*

Both `readers()` and `writer()` do `unwrap_or_else(|poisoned| poisoned.into_inner())`.
A handler that panicked mid-request poisoned the lock, but it cannot have left
the tree in a state that answers a read wrongly. A table joins the read path only
after it is written, fsynced, and named by a committed manifest; and the
in-memory level vectors are rearranged in one uninterrupted stretch, with the I/O
either before it (writing the outputs) or after it (committing the manifest,
unlinking the inputs).

The states a panic can leave are therefore *redundant*, never contradictory:

- panic after a flush installed its table but before the log was reset → the same
  records live in both the L0 table and the memtable, and the memtable shadows
  the identical copies below;
- panic after the level vectors were rearranged but before the old files were
  unlinked → orphans on disk that no longer answer any read, swept on the next
  open.

This is a claim about *this* code, not a general licence. If a future change
splits a level rearrangement across a fallible step, this line becomes a bug.

### 4.5 Compaction runs on the caller's thread, inside the write lock

**This is the known cost of the design, stated plainly:** while a compaction
runs, every reader waits.

**Why accept it.** The alternative is a background compactor, and a background
compactor is not one thread — it is a different ownership model. Specifically it
needs:

1. **An immutable version of the level structure**, refcounted (`Arc<Version>`),
   because a reader must be able to keep reading the tables it started with while
   the compactor installs a different set. Today a reader borrows `&Table` out of
   the lock guard, and that borrow ends with the guard.
2. **Refcounted table lifetimes**, so a file is unlinked only when the last
   reader using it has finished. On POSIX an open file descriptor keeps working
   after `unlink`, which papers over this; **on Windows it does not**, and the
   delete fails outright. Portable code has to count.
3. **A small lock for the version pointer plus a separate compaction mutex**, so
   at most one compaction runs at a time and installing its result is a pointer
   swap rather than a data move.
4. **A rate limiter**, because an unthrottled background compactor competing with
   foreground writes for the same disk is a well-known way to make tail latency
   worse than the stalls it was meant to remove.

That is LevelDB's `VersionSet`, and it is a lab of its own. Building it here would
bury the thing lab 3 is actually about — the shape of the tree — under lifetime
plumbing. The honest trade is: **synchronous compaction, documented, with the
metrics to see it**, rather than a half-built background compactor whose
refcounting is subtly wrong.

**Mitigation that is in place.** `target_file_bytes` bounds how much one
compaction rewrites, and a level-*n* compaction takes a single table plus its
overlap rather than the whole level. So the stall is bounded by file size, not by
store size. `compact full` is the exception and is an explicit operator action.

### 4.6 A thread per connection

The server spawns a thread per connection, as labs 1 and 2 did. At this scale it
is fine, and it keeps the interesting part — the lock protocol — free of an async
executor and its own ownership rules.

---

## 5. Ownership caveats

Things the borrow checker either forced, or notably failed to catch.

### 5.1 `Table` owns its `File`; `Lsm` owns every `Table`

There is exactly one owner of every open file: `Lsm.levels[n][i]`. Dropping a
`Table` closes the descriptor. Compaction removes tables from the vector *before*
unlinking their paths, so the descriptor is closed first — not required on POSIX,
required on Windows, and clearer either way.

### 5.2 The compaction borrow split

`compact_level` needs `&self` (to read the input tables and the directory path)
and then `&mut self` (to install the results). Those cannot overlap, so the merge
lives in a block that produces **owned** `Table` values:

```rust
let outputs: Vec<Table> = {
    let iters = /* borrows &self.levels */;
    …
    built                       // owned Tables; no borrow of self survives
};
// the immutable borrow ends here
self.levels[level + 1].extend(outputs);
```

Two consequences worth naming:

- `next_id` is copied into a local, advanced inside the block, and written back
  after. Mutating `self.next_id` inside the block would need `&mut self` while
  `&self` is live. This is fine but it is a **manual invariant**: if the block
  returns early with `?`, the ids it consumed are never recorded, and the next
  compaction reuses them — safe only because the files those ids named were never
  committed to the manifest, so the reuse overwrites garbage.
- The outputs are real, fsynced, reopened files before the borrow ends. That is
  not incidental: it is what makes "the merge produced a value that does not
  borrow the store" true.

### 5.3 Indices are a borrow the compiler cannot check

`pick_upper`, `range_of` and `overlapping` return `Vec<usize>` — positions in
`self.levels[n]`. Those positions are only valid while nothing mutates the vector,
and a `usize` carries no lifetime, so nothing enforces it. The code converts
indices to **ids and paths** before the first mutation, and installs by
`retain(|t| !id_set.contains(&t.id()))` rather than by index. Removing by index
after another removal has shifted the vector is the classic version of this bug.

If you add code between "choose inputs" and "install outputs", it must not touch
`self.levels`. The compiler will not tell you.

### 5.4 Records come back owned, and that is a real cost

`read_record_at` allocates a fresh `Vec` for every key and value it reads. A
zero-copy design would `mmap` the table and hand out `&[u8]` slices into it —
faster, and much harder to own: every borrowed slice is tied to the mapping's
lifetime, so a table cannot be unmapped while any reader holds a record, which
drags in the same refcounted-version machinery as
[§4.5](#45-compaction-runs-on-the-callers-thread-inside-the-write-lock). Also,
`mmap` turns a read error into a `SIGBUS` rather than an `io::Result`. Owned
copies are the price of a read path that returns errors instead of crashing.

### 5.5 The scan API is a callback, because a lock guard cannot be outlived

`for_each_live(|key, value| …)` takes a closure instead of returning
`impl Iterator`. Internally an iterator exists — `MergeIter<'a>` borrows the
tables — but a *public* iterator would borrow `&self`, and at the server that
`&self` comes from a temporary `RwLockReadGuard`:

```rust
readers(db).keys()          // guard is dropped at the end of this statement
```

An iterator returned from there would outlive its guard and not compile; every
caller would have to bind the guard to a local first, which is exactly the kind
of subtlety that turns into a held-lock-for-too-long bug. A callback runs to
completion inside the borrow, and `keys()` returns an owned `Vec`. The cost is
`O(live keys)` in the caller's vector, which is why `keys` is documented as an
operator tool.

### 5.6 `Db::delete` reads before it writes

`delete` returns whether the key was live, so the HTTP layer can answer `404`.
That means a read on the write path — and a tombstone is otherwise a **blind
write** that needs to look at nothing. Inherited from labs 1 and 2 for API
consistency; a throughput-oriented engine would drop the boolean and the read
with it.

### 5.7 `Option<TableWriter>` and the take/finish dance

Output files are cut mid-stream, so the active writer is an `Option`.
`finish(self)` consumes the writer (it must — it seals and reopens the file), so
cutting a file is `writer.take().unwrap().finish()?`. `writer.insert(w)` returns
the `&mut` to the freshly created writer without a second lookup. Both are
consequences of `finish` taking `self`, which it does so that a sealed table
cannot be written to again.

---

## 6. Memory segmentation

Every consumer of RAM, what bounds it, and what it costs. The figures are for
**1,000,000 live keys of 16 bytes** with default options.

| segment | bounded by | 1M-key figure | notes |
| --- | --- | --- | --- |
| **memtable** | `memtable_bytes` (1 MiB) | 1 MiB | hard bound; a flush is what enforces it |
| **write-ahead log** | nothing in RAM | 0 | bytes go to the kernel; on disk it is bounded by the memtable, since a flush truncates it |
| **sparse indexes** | keys / `SPARSE_STRIDE` (16) | ~3.0 MB | `key + 8 + 24` bytes per entry, one entry per 16 records |
| **Bloom filters** | `bloom_bits_per_key` (10) | 1.25 MB | 1.25 bytes per key, flat |
| **merge heap** | number of compaction inputs | one record each | this is the number lab 2 could not bound |
| **table writer** | `target_file_bytes` per output | index + 8 B/key of hashes + 64 KiB buffer | the hashes are the only per-key accumulation left in a write path |
| **read buffer** | one record per lookup | key + value | freed at the end of the call |
| **`keys()` / `key_count()`** | live key count | caller's `Vec` | operator tool, not a hot path |
| **block cache** | — | 0 | delegated entirely to the OS page cache ([§6.2](#62-there-is-no-block-cache-on-purpose)) |

Total steady-state RAM for 1M keys: **~5 MB**, of which 4.25 MB is index and
filter. Lab 1's design, holding every key in a hash index, would need **~72 MB**
for the same key set — and would fail outright once the key set exceeded RAM,
which is the ceiling this whole series exists to lift.

### 6.1 Which segment grows with what

- **memtable** grows with the *write rate between flushes*. Bounded, and the
  bound is enforced by the flush itself.
- **indexes and filters** grow with the *live key count*, at 1/16th and 1.25
  bytes respectively. This is the only unbounded-in-principle consumer: a store
  with a billion keys wants ~4 GB of index and filter. Real engines fix this by
  caching index blocks instead of pinning them
  ([§6.2](#62-there-is-no-block-cache-on-purpose)); this lab pins them and says so.
- **compaction** grows with the *number of inputs*, not their size. This is the
  guarantee lab 2 could not make and the reason `merge.rs` exists.
- **the WAL** does not grow in RAM at all, and on disk it tracks the memtable
  rather than the history — `tests/wal.rs` asserts exactly that.

### 6.2 There is no block cache, on purpose

**Decision.** Table data is read with `pread` straight from the file. Caching is
left to the OS page cache.

**Why.** A block cache is a *third* copy of the same policy (after the memtable
and the page cache), and getting it right means block-structured tables, an
eviction policy, and — because a cache hit mutates cache state on a `&self` read
— a lock or a sharded structure on the read path. That is a lab's worth of work
whose lesson is about caching, not about LSM shape.

**Cost.** No control over what stays hot, an extra copy through the page cache,
and no way to cache *decompressed* blocks (there is no compression either).
Deferred together with the block format itself
([§7](#7-rejected-and-deferred)).

---

## 7. Rejected and deferred

| thing | why not, for now |
| --- | --- |
| background compaction thread | needs refcounted immutable versions; see [§4.5](#45-compaction-runs-on-the-callers-thread-inside-the-write-lock) |
| block-structured tables + block cache + compression | a lab of its own; would also move checksums from per-record to per-block |
| sequence numbers, snapshots, MVCC | a read sees the tree at lock-acquisition time; consistent multi-read views need a sequence number per record and a snapshot list |
| parallel sub-compactions | pointless before compaction leaves the caller's thread |
| manifest as an append-only edit log | rewriting is a few hundred bytes at this scale; the *shape* of the commit (atomic rename) is the lesson |
| `mmap` for zero-copy reads | ownership drags in refcounted mappings, and turns I/O errors into `SIGBUS` |
| a separate value log (WiscKey) | large values would stop being rewritten on every compaction, but it adds a second GC problem |
| bounded range scans in the public API | the merge machinery is there (`for_each_live`); a `scan(from, to)` is a small, real gap |
| external crates | the whole repo is std-only, so the CRC and the Bloom filter are ~60 lines each and are worth reading |

---

## 8. Invariants

If any of these breaks, the store is wrong rather than slow. Most are checked by
`Lsm::check_levels`, which runs after every structural change and on open.

1. **Lower level number is newer.** memtable > L0 > L1 > … Within L0, higher id
   is newer.
2. **Levels 1 and below are disjoint and sorted by key**, so binary search names
   at most one candidate table per level.
3. **A read stops at the first table that mentions the key**, tombstone included.
4. **A tombstone is dropped only at the bottom of the tree.**
5. **A record is durable before anything that depended on it is discarded** —
   table fsynced before the log is reset; manifest committed before inputs are
   unlinked.
6. **The manifest is the sole authority on which tables exist.** A file it does
   not name is garbage; a table it names that is missing is an error.
7. **A record that fails its checksum is never served.**
8. **A Bloom filter never produces a false negative.**
9. **Table records ascend strictly** — the sparse index, the bounded scan and the
   merge all depend on it (`debug_assert` in `TableWriter::add`).

---

## 9. What lab 3 predicted about lab 4, and what happened

This section was written before lab 4 existed. It is kept as it was, with the
outcome noted, because a prediction is only worth anything if you check it.

- **Write amplification** here is "rewrite a record once per level"; a B-tree's is
  "rewrite a whole page per write, plus the WAL". Different constants, same
  triangle.
  *Measured: **493x** for lab 4 at 4 KiB pages and 31-byte records — a whole page
  image into the log and a whole page into the tree, per write.*
- **Read amplification** here is `O(levels)` lookups plus a filter check; a
  B-tree's is one traversal, which is why it wins on point reads and loses on
  writes.
  *Measured: lab 4 does **1.0 disk reads per lookup** with 128 KiB of buffer pool
  and 0.0 with 8 MiB, against lab 3's 0.03 tables read per absent-key lookup. Both
  are cheap; they are cheap for entirely different reasons.*
- **The lock story inverts.** An LSM's shared structure changes rarely (only at
  flush and compaction), so one coarse `RwLock` is defensible. A B-tree mutates
  pages on the write path, so it needs latch coupling — fine-grained, per-page,
  ordered — and "one lock around everything" stops being a serious answer.
  *Confirmed, and worse than predicted. It is not the write path that forces it:
  a B-tree **read** mutates the buffer pool, so reads cannot run in parallel
  either. See [§11](#11-the-lock-story-inverts-and-reads-are-why).*
- **Space amplification** here is tombstones and shadowed records; a B-tree's is
  fragmentation and half-empty pages.
  *Confirmed: after deleting 90% of the keys, lab 4 holds the same number of
  pages at under 30% fill. `rebuild` is the answer, and it is a full rewrite.*

---
---

# Lab 4 — the B-tree

## 10. Pages, and everything that follows from them

### 10.1 A file of fixed-size pages, rewritten whole

**Decision.** The data file is an array of `page_size` pages (4 KiB by default).
A node is read, decoded, changed, encoded and written back **whole**.

**Why.** This is the fork in the road DDIA draws in Chapter 3, and taking the
other branch is the entire point of the lab. Labs 1–3 never overwrote a byte, so
they needed compaction to reclaim space and a merge to answer a read. This one
overwrites the page, so a read is one traversal and there is nothing to compact.

4 KiB because that is the page size of the machines these engines run on: it is
the smallest unit the operating system will move anyway, so anything smaller pays
for a whole page and uses part of it.

**Costs, all of them measured in `examples/pagecost.rs`:** ~493x write
amplification, half-empty pages under monotonic keys, and the torn-page problem
([§13](#13-durability-page-images-torn-pages-and-two-gaps)).

**Fixed at creation.** Every offset in the file is a multiple of the page size,
so reopening at a different one would read halfway into pages. The size is
written into the meta page and a mismatch is an error, not a conversion — the
same position SQLite takes.

### 10.2 One header for both node types

Leaf and internal nodes share a 16-byte header, and the 8-byte slot at `8..16`
means the next leaf for a leaf and the leftmost child for an internal node. So a
page can be identified and bounds-checked before anything decides what it is,
which is what keeps the decoder's error paths uniform.

### 10.3 Split by bytes, and the copy/move asymmetry

**Split by bytes, not by entry count.** Halving by count leaves one side over the
page limit whenever entries are unevenly sized — which is the normal case, since
keys and values are arbitrary bytes.

**A leaf copies its separator up; an internal node moves it.** A leaf still holds
the key it hands the parent (the parent needs it to route). An internal node's
middle key stops being a separator at that level and becomes one a level higher.
Copy where you should move and every boundary key becomes unreachable — the tree
stays structurally valid and quietly loses one key per split.
`tests/page.rs`-style unit tests in `src/page.rs` assert both rules directly, and
`tests/structure.rs` has a 3000-key test whose only job is to catch the leaf case.

### 10.4 An entry must fit in **half** a page

Not a whole page. A split divides a node's bytes in two, so an entry larger than
half a page could produce a "half" that still does not fit, and the split would
have to recurse forever. At 4 KiB that caps a key plus value at about 2 KiB, and
the store refuses anything larger with a named limit in the error.

**Rejected: overflow pages** (what every real engine does — spill the tail of a
large value into a chain of pages and store a pointer). It is the right answer
and it is a self-contained feature; refusing loudly is the honest placeholder.

### 10.5 Deletes never rebalance

**Decision.** A delete removes the entry from its leaf and stops. Pages are never
merged, never freed, and there is no free list.

**Why.** Deletion is where a concurrent B-tree's hardest bugs live: merging two
nodes changes their parent, can cascade to the root, and is exactly the operation
a concurrent reader must never observe halfway. Skipping it makes deletion a
purely local, single-page change — which is also why `delete` here costs no read
amplification at all.

**This is a real position, not an oversight.** Postgres does not merge index
pages either; it reclaims only entirely empty ones, and offers `REINDEX` for the
rest. Deleting 90% of the keys leaves the same page count at under 30% fill, and
`tests/structure.rs` asserts precisely that, so the cost is visible rather than
implied.

**The answer is `rebuild`** ([§10.6](#106-rebuild-is-a-bulk-load-not-a-compaction)).

### 10.6 `rebuild` is a bulk load, not a compaction

Stream every live key out of the leaf chain, fill fresh pages to `fill_factor`,
build each level above from the pages the level below produced, fsync, and
`rename` over the old file. Atomic in exactly the way lab 3's manifest was: a
crash leaves either the old tree or the new one.

Nothing splits during a bulk load, because the input arrives sorted. That is why
loading an index is a separate code path in every real database, and why it is so
much cheaper than the inserts that built the tree in the first place.

**Worth noticing:** lab 3 *had* to compact — without it, reads got slower
forever. A B-tree never needs this to stay correct, or even fast for point reads.
It needs it to get space back.

---

## 11. The lock story inverts, and *reads* are why

Lab 3's [§4.1](#41-there-is-exactly-one-lock-and-it-is-not-in-the-engine) argued
that the engine should contain no lock at all, because `&`/`&mut` already is a
reader-writer lock checked at compile time. That argument does not survive
contact with a B-tree, and the reason is not the one [§9](#9-what-lab-3-predicted-about-lab-4-and-what-happened)
predicted.

### 11.1 A read mutates the cache it reads

A lookup walks root → internal → … → leaf, and the root is on the path of *every*
read. Fetching it from disk each time is absurd, so it lives in a buffer pool —
and a cache **mutates when you read it**: it records the hit, promotes the entry,
and on a miss it loads a page and evicts another.

So `Pool::node` takes `&mut self` *on the read path*, and `BTree` holds
`Mutex<Pool>`. `get` still takes `&self` — the trait requires it and the server
still wants it — but underneath, readers take turns.

**Lab 3's reads genuinely ran in parallel. Lab 4's do not.**
`tests/concurrency.rs` says so in its module comment rather than implying
otherwise: it proves the answers are *correct* under concurrency and states
plainly that it cannot prove they are parallel.

### 11.2 The `RwLock` still earns its place

It keeps readers out while a writer is splitting pages, and it lets `/sync` ride
the read side. What it no longer buys is read scaling. Keeping it is right;
claiming it makes reads concurrent would not be.

### 11.3 What latch coupling would take

The real answer is not a different lock at the top, it is **per-page latches**
acquired hand over hand down the tree ("crabbing"): latch the child, then release
the parent. Doing that here needs, at minimum:

1. **A latch per frame**, not one for the pool — so two descents in different
   subtrees never meet.
2. **Pin counts**, so eviction cannot take a page some descent is standing on.
   Today that is handled by exempting the page just touched, which only works
   because one thread is inside the pool at a time.
3. **A latch ordering**, always parent → child, or two descents deadlock. Writers
   additionally need the "safe node" rule: a node that cannot split (or merge)
   under this operation lets every ancestor's latch go early.
4. **Or the B-link trick** (Lehman & Yao): give every node a right-link to its
   sibling, so a reader that arrives at a node *after* it split can follow the
   link sideways instead of holding the parent to find out. This is what makes
   real B-trees read-concurrent without latching ancestors at all, and it changes
   the page format, the split protocol and the search loop together.

That is a lab of its own, and it is the honest reason this one has a mutex.

### 11.4 Two eviction rules, both load-bearing

- **Dirty pages are never evicted.** A dirty page's only copy of the change is in
  RAM until the transaction commits; evicting it would discard an acknowledged
  write. The pool may therefore exceed its nominal capacity — bounded by what one
  operation dirties, which is the tree height plus a split's pages.
- **The page just touched is never evicted**, so a descent cannot lose the node it
  is standing on, however small the pool.

### 11.5 A bug worth recording: eviction on *install*

The first version evicted only on a cache **miss**. A run of splits allocates
pages without ever missing, so the pool grew without bound — a store with a
capacity of 8 was found holding 1457 pages, with zero evictions, reporting a 100%
hit rate. The cache had silently become "every page ever touched", which is the
one thing a buffer pool exists to prevent.

The fix is one line (evict after installing too), but the lesson is the reachable
one: **a cache with a capacity is only a cache if every path that adds to it also
enforces the capacity.**

### 11.6 Counters live inside the pool, and need no atomics

Lab 3 needed `AtomicU64` because its read path held no lock at all
([§4.3](#43-metrics-are-atomics-interior-mutability-deliberately-scoped)). Here
every read already holds the pool's mutex, so the counters ride a lock that was
being paid for anyway. `PoolStats::lookups` is incremented by `BTree::get`
through the guard, and `Metrics::reads` is filled from it.

Adding atomics on top would be paying twice for the same guarantee. The rule that
generalises: **put the counter behind the synchronisation the operation already
needs — not behind a second one.**

### 11.7 Poisoning, again

Both the server's guards and `BTree::pool` use
`unwrap_or_else(|poisoned| poisoned.into_inner())`. Safe *here* because pages
reach the file only at commit, after the whole change is in the log: a panic
leaves an orphaned dirty page in RAM, which is discarded with the pool, or an
un-checkpointed log, which replay handles.

---

## 12. Ownership caveats (lab 4)

### 12.1 Disjoint field borrows, and the helper that cannot exist

`set` needs three things at once: the pool, the meta page, and the metrics.

```rust
let pool = self.pool.get_mut().unwrap_or_else(|p| p.into_inner());
let meta = &mut self.meta;
let metrics = &mut self.metrics;
insert(pool, meta, metrics, page_size, root, key, value)?;
```

Three mutable borrows of three **different fields** — which the compiler allows.
A tidy-looking `fn pool_mut(&mut self) -> &mut Pool` would borrow *all* of
`self`, and none of the rest would compile. This is the most common way a Rust
refactor that "only extracts a helper" breaks a working function, and it is worth
recognising before it happens rather than after.

### 12.2 `Mutex::get_mut` on the write path

The same pool is reached two ways depending on what the caller holds:

- `&self` (reads) → `self.pool.lock()`, a real lock.
- `&mut self` (writes) → `self.pool.get_mut()`, **no locking at all**, because
  `&mut self` already proves no one else can be looking.

The type system is not decorating the synchronisation here; it is deciding it.

### 12.3 Tree algorithms are free functions, not methods

`insert` takes `pool: &mut Pool, meta: &mut Meta, …` rather than `&mut self`.
Recursion through `&mut self` while a pool guard is alive does not compile, and a
method could not borrow the three fields separately anyway ([§12.1](#121-disjoint-field-borrows-and-the-helper-that-cannot-exist)).

### 12.4 Ending a borrow before recursing

Every descent extracts what it needs and lets the borrow die before the next
call:

```rust
let child = match pool.node(page)? {          // borrow starts
    Node::Leaf(_) => None,
    Node::Internal(internal) => Some(internal.child_for(key)),
};                                            // borrow ends
let split = insert(pool, …, child, …)?;       // pool is free again
```

Written the obvious way — hold the node, recurse, then use the node — it does not
compile, and the fix is not a clone but a smaller borrow.

### 12.5 Where a clone *was* the answer

`check_subtree` does `pool.node(page)?.clone()`. The invariant checker recurses
into children while needing the parent's key list, and the borrow cannot be
narrowed the way a descent's can. Cloning a node per level is real cost, paid
only by an operator tool that already walks every page.

### 12.6 Nodes are parsed, not viewed

`Node::decode` produces `Vec<(Vec<u8>, Vec<u8>)>` — owned keys and values, one
allocation each. Real engines use **slotted pages**: the page stays a byte
buffer, a slot array holds offsets, and a binary search compares bytes in place
with no allocation at all.

Parsing is clearer, and it is why the code reads like a tree rather than like
pointer arithmetic. It costs an allocation per entry per fetch, and it makes the
in-memory footprint of a page **larger** than the page —
[§14](#14-memory-segmentation-lab-4) says by how much.

### 12.7 `sync` takes `&self` because `File::set_len` does

A checkpoint fsyncs the data file and truncates the log. Both `sync_all` and
`set_len` take `&File`, so nothing Rust owns is mutated, so `sync` keeps the
`&self` signature the whole series has used and rides the read side of the
server's lock. The durability operation is not a mutation — the type system
happens to agree.

---

## 13. Durability: page images, torn pages, and two gaps

### 13.1 The log holds whole pages

A page write is **not atomic**. 4 KiB spans several sectors; a crash can persist
some and not others, leaving a page half old and half new — in the *middle* of
the file, holding rows written long ago. Nothing in the page says which half is
which, and no record-level log can repair it, because the damage is not to the
record being written but to the ones that shared the page.

So before a page is written in place, the whole page as it should end up is
appended to the log. Recovery replays those images and a torn page is overwritten
by a complete one. Postgres calls this full-page writes; it is most of why its
WAL is so much bigger than the rows it protects.

`tests/durability.rs` tears a page with a positional write and checks the log
puts it back.

### 13.2 The commit record makes a multi-page change atomic

A split touches three pages plus the meta page. Replaying two of the four leaves
a tree no invariant holds for. So images are buffered during replay and applied
**only** on reaching a commit record; a transaction with no commit record applies
nothing at all.

### 13.3 Ordering, and one order that surprises

```
1. append every dirty page image to the log
2. commit record  (fsync here under WalSync::EveryCommit)
3. write the pages into the data file, in place
```

and at checkpoint:

```
1. fsync the data file
2. only then truncate the log
```

The surprising one is at **open**: replay the log *before* reading the meta page.
Reading it first would take the pre-crash root and then have the log overwrite
the tree underneath it — a correct tree with a stale pointer into it.

### 13.4 Gap: pages carry no checksum

The log is checksummed per record; the pages are not. A page that rots on disk
*after* its log record has been discarded by a checkpoint will be decoded as
whatever the bytes say. `tests/durability.rs` covers the honest version of this:
tearing a page after a checkpoint must be an *error*, not a confident wrong
answer — but that only holds because a garbage page usually fails to decode, not
because anything verified it.

A per-page checksum costs 4 bytes and one pass, and is the obvious next step.
Postgres has exactly this, off by default for the same "it costs something"
reason, which is not a great reason.

### 13.5 Gap: the entry size limit, again

[§10.4](#104-an-entry-must-fit-in-half-a-page). It is a durability-adjacent
limit because the alternative — overflow pages — brings its own crash-safety
questions (a chain of pages must be committed together, which is exactly what the
commit record already does).

---

## 14. Memory segmentation (lab 4)

The buffer pool is the entire budget. That is the cleanest thing about a B-tree's
memory profile and the reason DBAs tune one number.

| segment | bounded by | default | notes |
| --- | --- | --- | --- |
| **buffer pool** | `page_size × pool_pages` | 1 MiB (256 × 4 KiB) | the whole budget |
| **dirty overflow** | pages one operation dirties | ~`height + 3` pages | dirty pages cannot be evicted ([§11.4](#114-two-eviction-rules-both-load-bearing)) |
| **meta page** | one struct | ~40 bytes | root, height, page count, live keys |
| **write-ahead log** | nothing in RAM | 0 | images go straight to the file |
| **bulk loader** (`rebuild` only) | one entry per page, per level | ~`pages/fanout` | the separators of the level being built |
| **read buffer** | one page per fetch | `page_size` | freed at the end of the call |

### 14.1 The reported number understates the real one

`Pool::heap_bytes` reports `frames × page_size`, which is what the pages would
occupy **on disk**. In RAM they are parsed `Node`s: a leaf is a
`Vec<(Vec<u8>, Vec<u8>)>`, so every key and every value is its own allocation
with its own header. For small entries the in-memory node can be several times
the page it came from.

This is the direct cost of [§12.6](#126-nodes-are-parsed-not-viewed), it is
stated here rather than hidden, and it is what slotted pages fix.

### 14.2 What grows with what

- **The pool** does not grow with the data at all — that is the point. A 10 GB
  tree and a 10 MB tree can both run in 1 MiB of pool; they differ in hit rate,
  and the cliff-plateau-cliff shape of that curve is measured in
  `examples/pagecost.rs`.
- **Nothing else grows with the data either**, except the file. There is no index
  in RAM, no filter, no per-table structure — the tree *is* the index, and it
  lives on disk. That is the sharpest contrast with lab 3, which pins ~4.25 MB of
  sparse index and Bloom filters per million keys.
- **`rebuild`** is the one operation whose memory scales with the store, and only
  by one entry per page per level.

---
---

# Lab 5 — the column store

## 15. A schema, and why this lab needs one

### 15.1 The engine has to know what it is storing

Labs 1–4 store opaque bytes and never look inside. That is the right interface
for a key/value store, and it is exactly what a column store cannot have: to
store a column of integers *as* a column of integers — one contiguous run of
8-byte values, run-length encoded where they repeat — the engine has to know they
are integers.

So lab 5 has a schema, declared at creation and written to disk. This is the
first real departure from the rest of the series, and every other decision here
depends on it.

### 15.2 Two types is enough

`Int` (fixed width: a column is an array, and min/max/sum are precomputable) and
`Text` (variable width: needs lengths, and the interesting compression is
dictionary encoding). Floats, dates and decimals are more of the same shape.

### 15.3 Nulls are a bitmap, not a sentinel

One validity bitmap per column block. A sentinel steals a value from the domain
(*which* integer means "no integer"?) and, worse, cannot be skipped — a bitmap
lets a scan test 64 rows for null with one word. Arrow and Parquet both do it
this way.

Nulls satisfy no comparison, which is SQL's rule and, more usefully, the only
rule under which `x < 5` and `x >= 5` are not both true for a row with no `x`.
`tests/queries.rs` checks every operator against a null row.

### 15.4 The schema file is text

`SCHEMA` holds `city:text,temp:int`. A person may have to read it at three in the
morning, and a person cannot read a binary manifest. It is a handful of bytes
written once; the argument for packing it does not survive the argument for
`cat`.

**Opening with a different schema is an error.** Column blocks do not say what
they hold — the schema does. Two schemas over one set of blocks is not a
recoverable state; it is integers decoded as text, confidently.

---

## 16. Layout: row groups, columns, and a directory

### 16.1 The segment

```
| key block            |  every key, sorted, plain: this defines row order
| deleted bitmap       |  one bit per row
| column 0 block       |  encoded independently
| ...                  |
| directory            |  per column: where, how encoded, and what is known
| footer (76 bytes)    |
```

### 16.2 The directory is where the skipping lives

Loaded once when the segment opens, and it holds everything needed to *avoid*
reading a column:

- **zone map** (min/max) — `temp > 40` dismisses a segment whose max is 21;
- **dictionary**, for low-cardinality columns — exact rejection for equality
  ([§17.2](#172-a-dictionary-is-an-exact-index-a-bloom-filter-is-not));
- **materialized aggregate** (count, sum, min, max) — DDIA's data cube at
  row-group granularity, computed while the writer had the column in its hands.

### 16.3 Keys get lab 2's sparse index

A plain sorted key block plus one index entry every 32 rows, in the directory.
A point lookup binary-searches the sparse index and scans a bounded window; it
does not decode the key column. The ends of that index double as a zone map for
keys, which is what lets a lookup skip most segments outright.

The same trick as labs 2 and 3, applied to one column. Nothing about being a
column store made it unnecessary.

### 16.4 The materialized-aggregate fast path, and its asterisk

`aggregate(col, None)` uses a segment's precomputed sum **only if every row of
that segment is still live** — nothing deleted, nothing shadowed by a newer
segment. That check is cheap because the plan already knows: it is a count
comparison per segment.

The asterisk is honest and measured: establishing "nothing is shadowed" is a
question about *keys*, so the key columns are read even when no data column is.
`examples/columncost.rs` prints both numbers side by side (0 B of columns,
1.2 MiB of keys) rather than claiming the query read nothing. A store that never
overwrote anything — which most analytic stores are — would not need even that.

### 16.5 Shadowing must be resolved before filtering

The subtle one, and the reason `scan` has the shape it has.

If row `k` is in segment 5 (newest) with `temp = 10` and in segment 2 with
`temp = 99`, then `where temp > 50` must match **nothing**: the newest version
loses the filter. Skip segment 5 early because its zone map dislikes the
predicate, and segment 2's superseded copy sails through and gets returned.

So the order is fixed: **plan first from key columns, then filter.** Zone-map and
dictionary skipping still apply — but to segments *after* the plan has decided
which rows they still own, which is where the saving actually is (the data
columns) rather than where the correctness is (the keys).

---

## 17. Encodings

### 17.1 Encode three ways, keep the smallest

Plain, run-length and dictionary, per column per row group, chosen by measuring.

**Why not a heuristic.** Cardinality ratios and run-length estimates are wrong
exactly on the cases they did not anticipate. Encoding three times costs
milliseconds per row group, once, against a file read many times. Measuring beats
guessing whenever you can afford to measure — and here you can.

Two bail-outs keep it cheap: run-length gives up if every row is its own run, and
the dictionary gives up once distinct values pass a quarter of the rows (which
also bounds its `O(n × distinct)` construction).

### 17.2 A dictionary is an exact index; a Bloom filter is not

If `cairo` is not in this segment's dictionary, no row here has `cairo` —
certainly, with no false positives, from a few hundred bytes already in memory.
Lab 3's Bloom filter answered the same shape of question probabilistically and
had to be careful about it.

`tests/queries.rs` isolates the difference deliberately: it queries a value that
sorts *inside* the zone map's `[berlin, lagos]` range, so the zone map cannot
reject it and only the dictionary can. (The first version of that test passed for
the wrong reason — every segment held one city, so min == max and the zone map did
the work. Fixing the fixture was the point.)

### 17.3 Dictionary rather than bitmap encoding

DDIA presents **bitmap encoding** — one bitmap per distinct value, optionally
run-length encoded — as the canonical column compression, and it is excellent:
`WHERE x IN (a, b)` becomes a bitwise OR of two bitmaps.

Dictionary encoding was chosen because it degrades gracefully as cardinality
rises (bitmaps multiply: *n* distinct values means *n* bitmaps), it gives the same
exact-membership test for free, and one encoding covers both text and integers.
The bitmap's real superpower — evaluating predicates without decoding, in bitwise
operations — needs a vectorised execution layer to exploit, which is a lab about
query engines rather than storage.

### 17.4 Sort order is a compression decision

Measured, on identical values with an identical encoder:

```
clustered       4.5 MiB        47.60 bytes/row   city/status: rle, rle
shuffled        5.3 MiB        55.60 bytes/row   city/status: dict, dict
```

Cluster the labels and the encoder picks run-length; shuffle them and it falls
back to a dictionary at 15% more space. DDIA gives *sort order in column storage*
a section of its own for exactly this reason, and adds the trick this lab does
not implement: store the same data **several times in different sort orders**, and
let the query pick the copy that suits it. That is a replication decision as much
as a storage one.

Segments here are always sorted by key, because merges and point lookups need
that order. A production analytic store would let you choose.

### 17.5 Merged row groups are bigger on purpose

`merge_row_group_rows` (64k) against `row_group_rows` (8k). A merge has no
latency pressure, and bigger groups compress better (longer runs, denser
dictionaries) and skip better (fewer, wider zone maps). Parquet writers make the
same trade, which is why their row groups are measured in hundreds of megabytes.

### 17.6 A bug worth recording: the compaction storm

The first trigger was "compact when the segment count reaches N". But a merge of
a store with more rows than one row group *necessarily* produces several
segments — so it fired again the instant it finished. A 5000-row store did **75
compactions** and still held 78 segments.

The fix has two halves: count flushes *since the last merge*, and write merged
output into bigger row groups. Same store: 19 compactions, 12 segments, and 24%
less disk. The general rule: **a trigger that measures the state a fix produces
will fire forever.**

---

## 18. Durability and corruption (lab 5)

### 18.1 The log is row-oriented, and that is not an inconsistency

Segments are columnar; the log is rows, one record per write. A log is written
once and read once, sequentially, in full, on recovery — and rows are exactly
right for that. Columns pay off when a small part of the data is read many times,
which is the segments' job. **Layout follows access, and the two have different
access.**

Recovery discipline is lab 2's, unchanged: append to the log before the buffer,
and reset the log only after the segment it produced is fsynced. A crash between
replays the rows and flushes them again as a newer segment with identical
contents — wasted space, never a wrong answer.

### 18.2 Corruption in a column store does not look like corruption

This is the one genuinely new failure mode in the lab.

A flipped bit inside a **run length** does not fail to decode. It produces a
column of the wrong *length*, which silently shifts every value after it against
the rows of every other column. The store keeps answering; the answers are
someone else's data. In a row store, corrupting a row damages that row.

So every column block carries a CRC-32, verified before decoding, and
`decode_run_length` additionally refuses run lengths that do not add up to the
block's row count. `src/encoding.rs` has a unit test that corrupts a run length
and asserts an error rather than a shifted column.

### 18.3 Gap: the key block is checksummed only on full reads

The key block decides which row each key names, so corruption there misaligns
every column against the keys. It has a checksum in the footer, verified whenever
the block is read in full (`keys()`, which every scan and every merge uses).

A **point lookup** reads only a bounded window through the sparse index, and does
not verify it — verifying would mean reading the whole block, which is what the
sparse index exists to avoid. The real fix is per-window checksums (Parquet
checksums per page for exactly this reason). This is a known gap, not a
conclusion.

### 18.4 Full-rewrite merges

`compact` merges every segment into fresh ones. Sound for lab 2's reason —
nothing is left underneath for a dropped tombstone to resurrect — but it is
O(rows) each time, so total merge work is quadratic in the number of merges. A
real system tiers or levels its merges, which is exactly what lab 3 is about, and
lab 5 does not repeat it.

**And a columnar merge cannot stream the way lab 3's could.** Lab 3 held one
*record* per input because a record was self-contained. To read row 40 of a
column block you decode the block, so this holds one decoded row group per input.
That is a property of the layout, not of the implementation.

---

## 19. Concurrency, ownership, and memory (lab 5)

### 19.1 Back to the lab 1–3 model

Every read is a positional read (`pread`) into a fresh buffer. Nothing shared is
mutated, `get`/`scan`/`aggregate` all take `&self`, and readers genuinely run in
parallel behind the server's `RwLock` — the opposite of lab 4.

This matters more here than anywhere else in the series: **an analytic query is
long.** A scan that held an exclusive lock would stop the world for its duration.
A B-tree's lookups are microseconds and serialising them is survivable; a
ten-second scan is not.

### 19.2 Atomics again, for the same reason as lab 3

No lock on the read path means a counter needs its own interior mutability, so
the metrics are `AtomicU64` with `Relaxed` ordering. Lab 4 could use plain
integers because its reads already held the pool's mutex
([§11.6](#116-counters-live-inside-the-pool-and-need-no-atomics)). Three engines,
three different right answers to the same question, each following from where the
read path's synchronisation already was.

### 19.3 Ownership: the plan is a borrow-free description of work

`plan()` returns `BTreeMap<Vec<u8>, Source>` where `Source` is an *index* — a
segment number and a row number — not a reference. Everything downstream
(`scan`, `aggregate`, `group_by`, `materialise`) works from those indices and
takes fresh borrows of the segment it is about to read.

Same shape as lab 3's compaction indices
([§5.3](#53-indices-are-a-borrow-the-compiler-cannot-check)), and the same
caveat: nothing enforces that the plan still describes the store. It is valid
because every consumer is a `&self` method that cannot mutate anything between
building the plan and using it — a fact about the signatures, not about the
indices.

### 19.4 `QueryResult` owns its values

A scan returns owned `Value`s, not slices into decoded columns. It has to: the
decoded columns are locals of the scan, and the result outlives them. This is the
same "a lock guard cannot be outlived" pressure as lab 3's
[§5.5](#55-the-scan-api-is-a-callback-because-a-lock-guard-cannot-be-outlived),
one level up — and it is why `limit` is applied inside the engine rather than by
the caller.

### 19.5 Memory segmentation

| segment | bounded by | notes |
| --- | --- | --- |
| **write buffer** | `row_group_rows` | rows, in row form, waiting to become columns |
| **write-ahead log** | nothing in RAM | bounded on disk by the buffer |
| **segment metadata** | per segment: sparse key index (1/32 of keys), deleted bitmap (rows/8 bits), resident dictionaries (≤256 values) | the always-resident cost |
| **plan** | live keys | one entry per key: `BTreeMap<key, Source>` |
| **column decode** | one column block | `row_group_rows` values, freed after use |
| **scan result** | matched rows × projected columns | the caller's, and `limit` bounds it |
| **group-by** | distinct groups | standard hash-aggregation bound |
| **merge** | one decoded row group **per input segment** | [§18.4](#184-full-rewrite-merges) |

**What grows with the data:** the plan and the segment metadata. The plan is the
larger of the two and it is per-query, which is the honest weak point — a scan of
a billion-row store builds a billion-entry map before it reads a column. A
production engine avoids this by never shadowing (append-only fact tables) or by
resolving versions per row group rather than globally.

**What does not:** everything on the read path proper. Decoding is one column
block at a time, and the projection decides how many of those there are.

---

## 20. The five engines, side by side

| | 1 hashlog | 2 sstable | 3 lsm | 4 btree | 5 column |
| --- | --- | --- | --- | --- | --- |
| on disk | append-only log | sorted segments | levelled tables | fixed pages | columnar row groups |
| in RAM | **every key** | sparse index | sparse index + filters | buffer pool | segment metadata |
| point read | 1 hash + 1 seek | scan every segment | levels + Bloom | 1 traversal | decode a column block |
| ordered scan | sort it yourself | merge segments | k-way merge | walk the leaf chain | key block, in order |
| write | append | append + WAL | append + WAL | rewrite a page + page-image WAL | buffer, then bulk transpose |
| write amplification | ~1x | ~2x | ~2x per level | **~493x** | ~2x, then merges |
| space reclaimed by | compaction | compaction | levelled compaction | `rebuild` | merges |
| durability gap closed | — | WAL | + checksums, manifest | + torn pages | + per-block checksums |
| concurrent reads | yes | yes | yes | **no** (buffer pool) | yes |
| counters need | atomics | atomics | atomics | plain (pool lock) | atomics |
| the thing it is worst at | RAM per key | absent-key reads | write amplification | writes, and read concurrency | point lookups |

The row that matters most is the last one. Every engine here is excellent at
something and embarrassing at something else, and in each case the embarrassment
is not a bug — it is the same decision that produced the excellence, seen from the
other side.
