# Architectural decisions

Every non-obvious choice in this repository, why it was made, what it costs, and
what was rejected to make it. Written for lab 3 (`lab3-lsm`), which is where the
design finally has enough moving parts to need a document, but the lineage from
labs 1 and 2 is part of the argument throughout.

The reference for the *shape* of these engines is Kleppmann, **Designing
Data-Intensive Applications**, Chapter 3 ("Storage and Retrieval") — hash indexes
and Bitcask, SSTables and LSM-trees, memtables, compaction strategies, Bloom
filters, and the write-ahead log. Where a decision follows DDIA it says so; where
it departs, it says why.

---

## 0. The lineage, and the debts each lab left

| lab | design | what it could not do |
| --- | --- | --- |
| 1 `hashlog` | Bitcask: append-only log, **every** key in a RAM hash index | key set must fit in RAM; one seek per read; compaction rewrites the world |
| 2 `sstable` | memtable + sorted immutable segments + sparse index + WAL | absent-key reads scan every segment; compaction materialises the merged view in RAM; opening a segment rescans it; no checksums |
| 3 `lsm` | levels, Bloom filters, streaming k-way merge, persisted index, manifest, CRCs | compaction is synchronous and holds the write lock; no block cache; no snapshots |

Lab 2's README named three of its own limits and said the third — "a real LSM
streams a k-way merge across segment iterators… that is lab 3's problem" —
explicitly. Lab 3 pays all three: [§1.5](#15-streaming-k-way-merge),
[§1.3](#13-bloom-filters-per-table), [§2.4](#24-crc-32-per-record).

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

## 9. Where this leaves lab 4

Lab 4 (`lab4-btree`) is the other side of DDIA's central storage argument:
log-structured versus update-in-place. The debts it inherits, and the contrasts
worth drawing:

- **Write amplification** here is "rewrite a record once per level"; a B-tree's is
  "rewrite a whole page per write, plus the WAL". Different constants, same
  triangle.
- **Read amplification** here is `O(levels)` lookups plus a filter check; a
  B-tree's is one traversal, which is why it wins on point reads and loses on
  writes.
- **The lock story inverts.** An LSM's shared structure changes rarely (only at
  flush and compaction), so one coarse `RwLock` is defensible. A B-tree mutates
  pages on the write path, so it needs latch coupling — fine-grained, per-page,
  ordered — and "one lock around everything" stops being a serious answer.
- **Space amplification** here is tombstones and shadowed records; a B-tree's is
  fragmentation and half-empty pages.
