# lab4-btree

A B-tree: fixed-size **pages**, updated **in place**. This is the other half of
DDIA's central storage argument — labs 1–3 never overwrote a byte and let
compaction tidy up afterwards; this one overwrites the page and has nothing to
compact.

- `src/lib.rs` — the tree: descent, splits, the meta page, recovery, bulk rebuild
- `src/page.rs` — the page format, leaf and internal nodes, splitting
- `src/pool.rs` — the buffer pool, and why reads here need a lock
- `src/wal.rs` — the write-ahead log, logging whole **page images**
- `src/crc.rs` — CRC-32, carried over from lab 3
- `src/db.rs` — the database layer: owns the store directory, reports stats
- `src/bin/btree-cli.rs` — interactive console
- `src/bin/btree-server.rs` — HTTP API (std only, no framework)
- `examples/pagecost.rs` — write amplification, and the buffer-pool curve

Architectural decisions — locks, ownership, memory segmentation, and everything
deliberately left out — are in [`../decision.md`](../decision.md) §10–§14.

## The shape

```
                   [ page 0: meta ]   root, height, page count, live keys

                       (root, internal)
                     keys:  [ m ]
                  children: [ 3 ][ 4 ]
                       /            \
       (leaf 3)  a..l              (leaf 4)  m..z
       a=1 c=2 f=3      ------>    m=4 q=5 z=6
                     next pointer
```

An internal node with *n* keys has *n + 1* children; key `i` separates child `i`
from child `i + 1`. Leaves are chained left to right, so an ordered scan is a
pointer chase rather than a merge.

Every leaf sits at exactly the same depth, and it stays that way because the tree
**grows from the root**: a node that overflows splits and pushes a separator up,
and when the root itself splits, a new root is made above it and every leaf gets
one step further away at the same instant.

## What this buys over lab 3

| | lab 3 (LSM) | lab 4 (B-tree) |
| --- | --- | --- |
| point read | memtable, then L0, then one table per level, with Bloom filters | one traversal, `height` pages, mostly cached |
| ordered scan | k-way merge across every level | walk the leaf chain |
| live key count | merge the whole store | a counter in the meta page |
| a delete | append a tombstone; read first if you want to know it existed | remove from the leaf; the leaf already tells you |
| write cost | append a record, amortised through compactions | rewrite a page, and log a whole page image first |
| space | tombstones and shadowed records until compaction | half-empty pages until `rebuild` |
| concurrent reads | genuinely parallel | serialised on the buffer pool |

The last two rows are the ones that cost something, and both are measured below.

## Write amplification

```
30000 keys, 4 KiB pages

ascending keys          493.3x amplification     51% page fill    616 splits     18847 writes/sec
scattered keys          491.7x amplification     60% page fill    514 splits     14073 writes/sec
```

(`cargo run -p lab4-btree --release --example pagecost`)

493x. A 31-byte record costs a 4 KiB page image in the log **and** a 4 KiB page
rewrite in the tree. That is not a flaw in this implementation — it is what
update-in-place means, and it is the reason log-structured engines exist.

The page-fill numbers run the opposite way to most intuitions. **Ascending** keys
are the worse case: every insert lands in the rightmost leaf, splits it down the
middle, and never touches the left half again, so the tree fills with permanently
half-empty pages. Postgres and InnoDB special-case exactly this, splitting a
rightmost page 90/10 instead of 50/50, because monotonic keys (timestamps,
autoincrement ids) are so common. This lab does not, and the 51% is what that
costs.

## The buffer pool

```
     8 pages ( 32.0 KiB)  height 3, 512 leaves   1.78 disk reads/lookup   40.6% hit      68561 lookups/sec
    32 pages (128.0 KiB)  height 3, 512 leaves   1.00 disk reads/lookup   66.7% hit     107422 lookups/sec
   128 pages (512.0 KiB)  height 3, 512 leaves   1.00 disk reads/lookup   66.7% hit      91711 lookups/sec
   512 pages (  2.0 MiB)  height 3, 512 leaves   0.16 disk reads/lookup   94.8% hit     261410 lookups/sec
  2048 pages (  8.0 MiB)  height 3, 512 leaves   0.00 disk reads/lookup  100.0% hit    1119704 lookups/sec
```

A cliff, a plateau, a second cliff. The top of the tree is a handful of pages and
pins itself in cache almost immediately, which takes the cost to one disk read
per lookup — the leaf — with 128 KiB of memory. Nothing then improves until the
pool is big enough for all 512 leaves, at which point everything improves at
once. This is what "give the database more RAM" actually looks like.

### …and why it needs a lock

A B-tree read walks the pool, and **walking the pool mutates it**: the hit is
recorded, the entry is promoted, a miss loads a page and evicts another. So the
pool sits behind a `Mutex` and readers take turns.

That is the exact inversion of lab 3, whose reads were `pread` calls into fresh
buffers and genuinely ran in parallel. `tests/concurrency.rs` here proves the
answers are *correct* under concurrency, and says plainly that it cannot prove
they are parallel. Fixing it means per-page latches acquired hand over hand down
the tree — see [`../decision.md`](../decision.md) §11.

Two eviction rules, both load-bearing:

- **dirty pages are never evicted** — a dirty page's only copy of the change is
  in RAM until the transaction commits;
- **the page just touched is never evicted** — so a descent cannot lose the node
  it is standing on, however small the pool.

## The write-ahead log logs pages, not records

Labs 2 and 3 logged "key K now has value V". That works for an append-only
engine: a crash damages the tail, and a damaged tail is a write nobody was
promised.

A page write is **not atomic**. A 4 KiB page spans several sectors, and a crash
can persist some and not others, leaving a page that is half old and half new —
in the *middle* of the file, holding rows written long ago. Nothing in the page
says which half is which, and no record-level log can repair it.

So this log holds **full page images**: before a page is written in place, the
whole page as it should end up is appended to the log. Recovery replays those
images, and a torn page is simply overwritten by a complete one. Postgres calls
this full-page writes; it is most of why its WAL is so much larger than the rows
it protects.

```
| crc u32 | kind u8 | page id u64 | len u32 | payload |

  kind 1  page image
  kind 2  commit
```

The commit record makes a multi-page change atomic. A split touches three pages
plus the meta page; replaying two of the four would leave a tree no invariant
holds for. Images are buffered during replay and applied **only** on reaching a
commit record.

`tests/durability.rs` tears a page with a positional write and checks the log
puts it back — and checks that tearing one *after* a checkpoint is reported as an
error rather than served.

## Deletes do not rebalance

A delete removes the entry from its leaf and stops there. Pages are never merged
and never freed, so deleting 90% of the keys leaves the same number of pages,
mostly empty.

That is a real position, not an oversight: **Postgres does not merge index pages
either.** The cost is space, the benefit is that deletion cannot restructure the
tree — which is where a concurrent B-tree's hardest bugs live. The answer to the
space is `rebuild`, which is this lab's `REINDEX`: stream every live key out of
the leaf chain, bulk-load a fresh tree packed to `fill_factor`, fsync it, and
`rename` it over the old one. Atomic, in the same way lab 3's manifest was.

Bulk loading is worth reading on its own: nothing splits, because the input
arrives sorted. It fills a page, closes it, and builds the level above from the
pages the level below produced.

## Limits worth knowing

- **An entry must fit in half a page.** Not a whole one: a split divides a node's
  bytes in two, so an entry larger than half a page could produce a "half" that
  still does not fit. At the 4 KiB default that caps a key + value at about 2 KiB,
  and the store refuses anything larger with a clear error. Real engines spill
  into overflow pages instead.
- **Pages carry no checksum**, only the log does. A page that rots on disk after
  its log record is discarded will be decoded as whatever the bytes say. Adding a
  per-page checksum is the obvious next step and costs 4 bytes a page.
- **One `Mutex` for the whole buffer pool**, so reads serialise. See above.
- **No free list.** `rebuild` is the only thing that reclaims space.
- **The page size is fixed at creation** and reopening at a different size is an
  error — every offset in the file is a multiple of it.

## Console

```sh
cargo run -p lab4-btree --bin btree-cli -- data/mytree
cargo run -p lab4-btree --bin btree-cli -- --tiny data/mytree     # splits in seconds
cargo run -p lab4-btree --bin btree-cli -- --pool 8 data/mytree   # watch the cache miss
```

```
btree> fill 5000
OK (height 5, 1458 pages)
btree> tree
height 5, 1250 leaves, 207 internal nodes
5000 keys in 1458 pages of 256 B = 58.2% full
4.0 keys per leaf, so a lookup reads 5 pages
btree> metrics
reads / writes / deletes : 0 / 5000 / 0
splits                   : 1452 (4 at the root)
commits / checkpoints    : 5000 / 0
pool hits / misses       : 55264 / 2908 (95.0%)
pool evictions           : 4356
pages read / written     : 2908 / 12906
bytes to data / to wal   : 3.2 MiB / 3.4 MiB
user bytes written       : 122.1 KiB
write amplification      : 55.3x
btree> rebuild
rebuilt 5000 keys: 1458 -> 929 pages, 364.5 KiB -> 232.2 KiB (36.3% reclaimed)
btree> check
OK (every invariant holds)
```

Commands: `set` `get` `del` `keys [prefix]` `fill <n>` `stats` `tree` `metrics`
`check` `rebuild` `sync` `help` `quit`.

## Server

```sh
cargo run -p lab4-btree --bin btree-server -- data/mytree 127.0.0.1:7881
```

| Method | Route | Behaviour |
| --- | --- | --- |
| `GET` | `/kv/<key>` | value as raw bytes, `404` if absent |
| `PUT` \| `POST` | `/kv/<key>` | request body becomes the value, `204` |
| `DELETE` | `/kv/<key>` | remove the key, `204` (or `404` if absent) |
| `GET` | `/keys` | walk the leaf chain, in order, as JSON |
| `GET` | `/stats` | keys, height, pages, fill, pool hit rate |
| `GET` | `/tree` | the shape of the tree |
| `GET` | `/metrics` | pool, splits, bytes written |
| `GET` | `/check` | verify every invariant the read path needs |
| `POST` | `/rebuild` | pack the tree back down |
| `POST` | `/sync` | checkpoint: fsync the data, discard the log |

Flags before the positional arguments: `--tiny`, `--fsync`.

## Tests

```sh
cargo test -p lab4-btree
```

- `tests/conformance.rs` — the shared suite at the default page size, at 256-byte
  pages (which builds a tree several levels deep), with a 4-page pool that evicts
  on almost every descent, after a rebuild, and with fsync on every commit.
- `tests/structure.rs` — height growing one level at a time and only at the root,
  every leaf at the same depth, ascending and descending insert orders, the leaf
  chain in order, the boundary key a bad split would lose, overwrites not
  counting as inserts, deletes leaving pages behind, and rebuild packing them.
- `tests/durability.rs` — reopen, a crash with a full log, **a torn page repaired
  by replay**, a torn page after a checkpoint reported as an error, an
  uncommitted tail that must not replay, a corrupt log record, and a page-size
  mismatch refused.
- `tests/concurrency.rs` — concurrent readers getting correct answers, readers
  against a splitting writer, readers against a rebuild that replaces the file
  under them, and the pool's counters adding up.
- unit tests in `src/page.rs` — encode/decode round trips, and the two split
  rules: a leaf **copies** its separator up, an internal node **moves** it.
