# lab5-column

A column store: rows go in, **columns** come out. The last engine in the series,
and the only one that is not really a key/value store at all.

- `src/lib.rs` — the engine: the write buffer, scans, aggregates, group-by, merges
- `src/schema.rs` — typed columns, rows, and the row encoding the log uses
- `src/encoding.rs` — plain, run-length and dictionary encodings; zone maps;
  materialized aggregates
- `src/segment.rs` — the segment file: one row group, stored column by column
- `src/wal.rs` — the write-ahead log (row-oriented, on purpose)
- `src/crc.rs` — CRC-32, carried over from labs 3 and 4
- `src/db.rs` — the database layer: owns the store directory, reports stats
- `src/bin/column-cli.rs` — interactive console with `scan`, `sum`, `groupby`
- `src/bin/column-server.rs` — HTTP API (std only, no framework)
- `examples/columncost.rs` — what columnar layout, sort order and metadata buy

Architectural decisions — locks, ownership, memory segmentation, and everything
deliberately left out — are in [`../decision.md`](../decision.md) §15–§19.

## Why this engine is different

Labs 1–4 are all **OLTP** engines. They store things very differently — a log, a
pile of sorted segments, a tree of levels, a tree of pages — but they answer the
same question: *give me the row with this key.*

DDIA, Chapter 3, on what analytics asks instead:

> "A data warehouse query usually only accesses 4 or 5 columns at one time
> (`SELECT *` queries are rarely needed for analytics). […] The idea behind
> column-oriented storage is simple: don't store all the values from one row
> together, but store all the values from each column together instead."

```
  rows in                             a segment on disk
  ---------                           ------------------------------------
  (k1, berlin, 21)                    | key block:  k1 k2 k3 k4 ...       |
  (k2, berlin, 22)   --- flush --->   | city:  [dict: berlin,lagos][0,0,1] |
  (k3, lagos,  30)                    | temp:  [plain: 21,22,30,19]        |
  (k4, berlin, 19)                    | directory: min/max, sum, dict      |
```

## What it buys

```
100000 rows, 10 columns

-- a query reads only the columns it names --
  2 columns of 10    416.1 KiB read    1329741 rows/sec
  all 10 columns       3.2 MiB read     911559 rows/sec
                    7.9x less data moved for the narrow query

-- sort order decides what compresses --
  layout          on disk    bytes/row  encodings
  clustered       4.5 MiB        47.60  city/status: rle, rle
  shuffled        5.3 MiB        55.60  city/status: dict, dict

-- some queries read no columns at all --
  sum(temp)                   =    2949600         0 B of columns,   1.2 MiB of keys     52.3ms
  sum(temp) where city=berlin =     589600   272.5 KiB of columns,   1.2 MiB of keys     61.1ms
```

(`cargo run -p lab5-column --release --example columncost`)

Three claims, three measurements:

1. **A query reads only the columns it names.** Ten columns on disk, two in the
   query, 7.9x less data moved.
2. **Sort order decides compression.** Identical values, identical encoder: when
   the labels are clustered the encoder picks run-length and the store is 15%
   smaller than when they are shuffled and it falls back to a dictionary. A sort
   key is a compression decision as much as an access-path one.
3. **Some queries read nothing.** `sum(temp)` is answered from the segment
   directory, where the writer left it. The key columns are still read — see the
   asterisk below.

## Encodings

Each column of each row group is encoded three ways and the smallest wins:

| encoding | layout | wins on |
| --- | --- | --- |
| `plain` | the values, end to end | high-cardinality columns where nothing repeats |
| `rle` | `(value, run length)` pairs | sorted or clustered columns |
| `dict` | distinct values once, then an index per row | low-cardinality text — most dimensions |

Encoding a column three times and measuring costs a few milliseconds per row
group, once, against a file that will be read many times. Measuring beats
guessing whenever you can afford to measure.

DDIA describes **bitmap encoding** — one bitmap per distinct value — as the
canonical column compression. Dictionary encoding is its close relative and
degrades better as cardinality rises; [`../decision.md`](../decision.md) §17 has
the argument.

### A dictionary is also an index, and an exact one

If a query asks `city = 'cairo'` and this segment's dictionary does not contain
`cairo`, then no row here matches — and we know that from a few hundred bytes of
dictionary that were already in memory, without touching the indices.

Lab 3's Bloom filter answered the same shape of question probabilistically, with
false positives it had to be careful about. This one has none: the dictionary
*is* the set of values present. `tests/queries.rs` isolates the difference by
picking a value (`cairo`) that sorts *inside* the zone map's `[berlin, lagos]`
range, so only the dictionary can reject it.

## Skipping work

In order of cost, each step applying only to what the last one let through:

1. **the zone map** — every column's min and max are in the directory, so
   `temp > 950` dismisses a segment whose maximum is 49;
2. **the dictionary** — exact rejection for equality, as above;
3. **the projection** — only the columns the query names are decoded;
4. **vectorized decode** — a column at a time, one type per loop, no per-row
   dispatch.

`metrics` counts every one of these, and the tests assert on them: it is not
enough for a query to be *right*, it has to have skipped what it claimed to skip.

### Materialized aggregates

Each column's count, sum, min and max are computed once, while the writer has the
column in its hands, and stored in the directory. An unfiltered `sum` over a
segment whose rows are all still live never reads the column — DDIA's data cube,
at row-group granularity.

**The asterisk**: before trusting a precomputed sum, the engine must know none of
that segment's rows have been superseded or deleted by a newer segment. That is a
question about *keys*, so the key columns are read even when no data column is. A
store that never overwrote anything — which is what most analytic stores actually
are — would not need even that.

## Writing to a column store

A column cannot be written until every value in it is known, so writes cannot go
straight to columns. DDIA prescribes the fix and this lab follows it:

> "all writes first go to an in-memory store, where they are added to a sorted
> structure and prepared for writing to disk. […] When enough writes have
> accumulated they are merged with the column files on disk and written to new
> files in bulk."

So: a write-ahead log, a sorted in-memory buffer, and a flush that transposes a
whole row group into columns at once. The recovery discipline is lab 2's,
unchanged — the segment is fsynced *before* the log is reset.

The log itself is **row-oriented**, which is not an inconsistency: a log is
written once and read once, sequentially, in full, on recovery, and rows are
exactly right for that. Layout follows access, and the log's access is not the
segments'.

### Merging

`compact` merges every segment into fresh ones, dropping tombstones and shadowed
rows — and, just as importantly, **re-encoding** what is left. Merged data is
sorted and larger, so runs get longer and dictionaries denser: a compaction
usually shrinks the store by more than the dead rows it dropped.
`tests/durability.rs` checks exactly that, on data with no dead rows at all.

Merged row groups are deliberately **bigger** than the write path's
(`merge_row_group_rows`, default 64k rows against 8k): a merge has no latency
pressure, and bigger groups both compress better and give fewer, wider zone maps
to consult. Parquet writers make the same trade.

Two honest limits. The merge is a **full rewrite** of the store, so it is O(rows)
each time and the total work is quadratic in the number of merges — a real system
tiers or levels its merges, which is exactly what lab 3 is about. And a columnar
merge cannot stream the way lab 3's could: lab 3 held one *record* per input
because a record was self-contained, but to read row 40 of a column block you
decode the block, so this holds one decoded row group per input.

## Console

```sh
cargo run -p lab5-column --bin column-cli -- --schema city:text,temp:int data/mycol
cargo run -p lab5-column --bin column-cli -- --tiny data/mycol   # segments in seconds
cargo run -p lab5-column --bin column-cli -- data/mycol          # schema read from disk
```

```
column> load 2000
OK (2000 live rows, 0 segments)
column> compact
merged 1 segments into 1: 2000 -> 2000 rows, 55.7 KiB -> 55.7 KiB (0.0% reclaimed)
column> columns
seg  column            type  encoding  bytes  bytes/row  distinct  min..max
  2  city              text  dict       8305       4.15         5  berlin..tokyo
  2  temp              int   dict       8659       4.33        50  0..49
  2  sensor            int   dict       8659       4.33        50  0..49
column> sum temp
sum = 49000   (from segment metadata, no columns read)
column> groupby city sum temp
berlin  9000
cairo  10600
lagos  9400
quito  10200
tokyo  9800
(5 groups)
```

Commands: `insert` `set` `get` `del` `scan` `sum|count|min|max` `groupby` `keys`
`load <n>` `schema` `columns` `stats` `metrics` `flush` `compact` `sync` `quit`.

The schema is needed only when creating a store; afterwards it is read from the
`SCHEMA` file, and passing a different one is an error.

## Server

```sh
cargo run -p lab5-column --bin column-server -- --schema city:text,temp:int data/mycol 127.0.0.1:7882
```

| Method | Route | Behaviour |
| --- | --- | --- |
| `GET` | `/rows/<key>` | the whole row as JSON, `404` if absent |
| `PUT` \| `POST` | `/rows/<key>` | body is `col=value&col=value` |
| `DELETE` | `/rows/<key>` | write a tombstone |
| `GET` | `/kv/<key>` | the key/value view: first column, raw bytes |
| `GET` | `/scan` | `?columns=a,b&where=a=x&limit=n` |
| `GET` | `/agg` | `?fn=sum&column=temp&where=city=berlin` |
| `GET` | `/groupby` | `?by=city&fn=sum&column=temp` |
| `GET` | `/schema` `/columns` `/keys` `/stats` `/metrics` | introspection |
| `POST` | `/flush` `/compact` `/sync` | maintenance |

```
$ curl 'localhost:7882/agg?fn=sum&column=temp'
{"fn":"sum","column":"temp","value":5670,"count":300,"from_metadata":true}

$ curl 'localhost:7882/columns'
[{"segment":5,"column":"city","type":"text","encoding":"rle","bytes":55,"rows":256,
  "bytes_per_row":0.21,"distinct":null,"min":"berlin","max":"berlin"}, ...]
```

Reads take the shared side of one `RwLock` and genuinely run in parallel — every
read is a positional read into a fresh buffer, the lab 1–3 model rather than lab
4's, whose reads had to queue on a buffer pool. That matters more here than
anywhere else in the series: an analytic query is *long*, and a scan holding an
exclusive lock would stop the world for its duration.

## Limits worth knowing

- **A point lookup decodes a whole column block per column.** Finding the row is
  cheap (a sparse key index and a bounded scan); reassembling it is not. The
  shared conformance suite passes, and is meant to feel a little absurd.
- **One filter clause.** Real engines compile expression trees and push down what
  they can. One clause shows every mechanism without an evaluator in the way.
- **A full-rewrite merge**, as above.
- **The key block is checksummed only when read in full.** A point lookup's
  bounded window is not covered.
- **No column statistics beyond min/max/sum/count** — no histograms, so there is
  no selectivity estimation and therefore no query planner worth the name.
- **Two types.** Int and Text is enough to show fixed-width and variable-width
  encoding; floats, dates and decimals are more of the same.

## Tests

```sh
cargo test -p lab5-column
```

- `tests/conformance.rs` — the shared suite in the buffer, across segments, with
  compaction off, after a compaction, and against a wider schema where the
  key/value view leaves most columns null.
- `tests/queries.rs` — projection reading one column per segment rather than
  three, filters, zone-map skipping, **dictionary skipping isolated from the zone
  map**, aggregates answered from metadata, aggregates falling back when a row is
  shadowed, group-by, limits, and nulls satisfying no comparison.
- `tests/durability.rs` — reopen, a crash with a full log, deletes that must not
  resurrect, a torn log tail caught by its checksum, a schema mismatch refused,
  compaction preserving every answer, compaction improving compression, and a
  corrupt column block reported rather than served.
- `tests/concurrency.rs` — concurrent point reads, concurrent scans and
  aggregates agreeing, readers against a flushing writer, readers against a
  compaction, and the atomic counters adding up.
- unit tests in `src/encoding.rs` and `src/schema.rs` — each encoding chosen and
  round-tripped, nulls surviving all three, zone maps and dictionaries rejecting
  correctly, and a corrupt run length caught rather than silently shifting a
  column against its neighbours.
