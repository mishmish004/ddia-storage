//! A column store: the fifth and last engine, and the only one that is not
//! primarily a key/value store at all.
//!
//! Labs 1-4 were all **OLTP** engines. They differ enormously in how they store
//! things - a log, sorted segments, a tree of levels, a tree of pages - but they
//! answer the same question: *give me the row with this key*. Whole rows, one at
//! a time, keyed.
//!
//! Analytics asks the opposite question. DDIA, Chapter 3:
//!
//! > "A data warehouse query usually only accesses 4 or 5 columns at one time
//! > (`SELECT *` queries are rarely needed for analytics). […] In most OLTP
//! > databases, storage is laid out in a row-oriented fashion: all the values
//! > from one row of a table are stored next to each other. […] The idea behind
//! > column-oriented storage is simple: don't store all the values from one row
//! > together, but store all the values from each column together instead."
//!
//! So this engine stores columns, and everything else follows from that.
//!
//! ```text
//!   rows in                             segments on disk
//!   ---------                           -----------------------------------
//!   (k1, berlin, 21)                    | key block: k1 k2 k3 k4 ...       |
//!   (k2, berlin, 22)   --- flush --->   | city:  [dict: berlin,lagos][0,0,1]|
//!   (k3, lagos,  30)                    | temp:  [plain: 21,22,30,...]      |
//!   (k4, berlin, 19)                    | directory: min/max, sum, dict     |
//! ```
//!
//! # What the layout buys
//!
//! * **A query reads only the columns it names.** `sum(temp) where city = 'x'`
//!   touches two columns out of however many the schema has. In a row store the
//!   disk moves every byte of every row regardless.
//! * **Columns compress, because a column is one type from one domain.** Run
//!   length for anything sorted or clustered, a dictionary for anything with few
//!   distinct values. `examples/columncost.rs` measures both.
//! * **A dictionary is also an index**, and an exact one: if `cairo` is not in
//!   this segment's dictionary, no row here has it. Lab 3's Bloom filter gave a
//!   probabilistic version of the same answer; this one has no false positives.
//! * **Some queries need no data at all.** Each column's min, max, count and sum
//!   are computed once at write time and kept in the segment directory, so
//!   `sum(temp)` over an untouched segment is answered from metadata. DDIA calls
//!   this a materialized aggregate.
//!
//! # What it costs
//!
//! * **A point lookup decodes a whole column block** to reach one row. A column
//!   store is not a key/value store, and this is precisely why. The shared
//!   conformance suite still passes - correctness is not the issue - but every
//!   `get` is doing work a B-tree would find absurd.
//! * **Writes must be buffered into row groups**, because a column cannot be
//!   written until every value in it is known. DDIA prescribes the fix and this
//!   lab follows it: an LSM-style in-memory store in front, bulk-merged into new
//!   column files behind.
//! * **A row is spread across N blocks.** Reassembling one means touching all of
//!   them, and corruption in one silently misaligns it against the rest - which
//!   is why every block carries a checksum.

use shared::KvStore;
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as Atomic};

pub mod crc;
pub mod db;
pub mod encoding;
pub mod schema;
pub mod segment;
pub mod wal;

pub use encoding::{Compare, Encoding};
pub use schema::{Column, ColumnKind, Row, Schema, Value};
pub use wal::WalSync;

use schema::{bad, decode_row, encode_row};
use segment::Segment;
use wal::Wal;

/// The schema file, written once at creation, in text.
const SCHEMA_NAME: &str = "SCHEMA";

#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// Rows buffered before a flush writes a segment. This is the **row group**
    /// size, and it is the central tuning knob of any columnar format: bigger
    /// groups compress better and skip better, smaller groups make a point
    /// lookup decode less.
    pub row_group_rows: usize,
    /// Flushes since the last merge before another one is triggered. Reads
    /// consult every segment, so this is what bounds read cost - the same job
    /// lab 2's compaction did.
    ///
    /// Counted *since the last compaction* rather than as a total segment count,
    /// which matters: a merge of a store with more rows than one row group
    /// necessarily produces several segments, so a total-count trigger would fire
    /// again the instant it finished, forever.
    pub compact_trigger: usize,
    /// Rows per row group in **merged** output. Larger than the write path's,
    /// deliberately: a merge has no latency pressure and bigger groups compress
    /// better (longer runs, denser dictionaries) and skip better (fewer, wider
    /// zone maps to consult). Parquet writers make the same trade, which is why
    /// their row groups are measured in hundreds of megabytes.
    pub merge_row_group_rows: usize,
    pub wal_sync: WalSync,
    pub auto_compact: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            row_group_rows: 8192,
            compact_trigger: 8,
            merge_row_group_rows: 65_536,
            wal_sync: WalSync::default(),
            auto_compact: true,
        }
    }
}

impl Options {
    /// Small row groups, so a few hundred rows produce several segments.
    pub fn tiny() -> Self {
        Options {
            row_group_rows: 64,
            compact_trigger: 4,
            merge_row_group_rows: 512,
            ..Options::default()
        }
    }
}

/// Counters. `AtomicU64` for the same reason as lab 3: the read path takes
/// `&self` and holds no lock, so a counter needs interior mutability around just
/// that piece. (Lab 4 could use plain integers, because its reads already held
/// the buffer pool's mutex.)
#[derive(Debug, Default)]
pub struct Metrics {
    pub reads: AtomicU64,
    pub buffer_hits: AtomicU64,
    /// Segments a point lookup skipped on the key zone map alone.
    pub key_range_skips: AtomicU64,
    pub scans: AtomicU64,
    pub rows_scanned: AtomicU64,
    /// Column blocks read and decoded - the expensive operation.
    pub columns_decoded: AtomicU64,
    pub column_bytes_read: AtomicU64,
    pub key_bytes_read: AtomicU64,
    /// Segments a filter dismissed using min/max alone.
    pub zone_map_skips: AtomicU64,
    /// Segments an equality filter dismissed using the dictionary alone.
    pub dictionary_skips: AtomicU64,
    /// Aggregates answered entirely from the segment directory.
    pub summary_aggregates: AtomicU64,
    /// Aggregates that had to decode a column.
    pub scanned_aggregates: AtomicU64,
    pub flushes: AtomicU64,
    pub compactions: AtomicU64,
    pub rows_merged: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MetricsSnapshot {
    pub reads: u64,
    pub buffer_hits: u64,
    pub key_range_skips: u64,
    pub scans: u64,
    pub rows_scanned: u64,
    pub columns_decoded: u64,
    pub column_bytes_read: u64,
    pub key_bytes_read: u64,
    pub zone_map_skips: u64,
    pub dictionary_skips: u64,
    pub summary_aggregates: u64,
    pub scanned_aggregates: u64,
    pub flushes: u64,
    pub compactions: u64,
    pub rows_merged: u64,
}

impl Metrics {
    pub fn snapshot(&self) -> MetricsSnapshot {
        let get = |counter: &AtomicU64| counter.load(Atomic::Relaxed);
        MetricsSnapshot {
            reads: get(&self.reads),
            buffer_hits: get(&self.buffer_hits),
            key_range_skips: get(&self.key_range_skips),
            scans: get(&self.scans),
            rows_scanned: get(&self.rows_scanned),
            columns_decoded: get(&self.columns_decoded),
            column_bytes_read: get(&self.column_bytes_read),
            key_bytes_read: get(&self.key_bytes_read),
            zone_map_skips: get(&self.zone_map_skips),
            dictionary_skips: get(&self.dictionary_skips),
            summary_aggregates: get(&self.summary_aggregates),
            scanned_aggregates: get(&self.scanned_aggregates),
            flushes: get(&self.flushes),
            compactions: get(&self.compactions),
            rows_merged: get(&self.rows_merged),
        }
    }
}

/// A single-clause predicate: `column op value`.
///
/// Real engines compile an expression tree and push whichever conjuncts they can
/// down to the storage layer. One clause is enough to show every mechanism that
/// matters - zone maps, dictionary filtering, and reading only the columns the
/// query mentions - without an expression evaluator getting in the way.
#[derive(Clone, Debug)]
pub struct Filter {
    pub column: usize,
    pub op: Compare,
    pub value: Value,
}

/// What to read, and which rows.
#[derive(Clone, Debug, Default)]
pub struct Query {
    /// Column indexes to return. **Empty means no columns**, which is a real and
    /// useful query: `count(*) where ...` needs none of them.
    pub projection: Vec<usize>,
    pub filter: Option<Filter>,
    pub limit: Option<usize>,
}

#[derive(Clone, Debug, Default)]
pub struct QueryResult {
    pub keys: Vec<Vec<u8>>,
    /// One row of projected values per key, in the projection's order.
    pub rows: Vec<Vec<Value>>,
    /// Rows that passed the filter, before any limit.
    pub matched: usize,
    /// Rows the filter had to look at.
    pub examined: usize,
    /// Segments dismissed without reading a column.
    pub segments_skipped: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Aggregate {
    Count,
    Sum,
    Min,
    Max,
}

impl Aggregate {
    pub fn parse(name: &str) -> Option<Aggregate> {
        match name.to_ascii_lowercase().as_str() {
            "count" => Some(Aggregate::Count),
            "sum" => Some(Aggregate::Sum),
            "min" => Some(Aggregate::Min),
            "max" => Some(Aggregate::Max),
            _ => None,
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Aggregate::Count => "count",
            Aggregate::Sum => "sum",
            Aggregate::Min => "min",
            Aggregate::Max => "max",
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct AggResult {
    pub count: u64,
    pub sum: i128,
    pub min: Option<Value>,
    pub max: Option<Value>,
    /// True if no column data was read - the answer came from the directory.
    pub from_metadata: bool,
}

impl AggResult {
    fn absorb(&mut self, value: &Value) {
        if value.is_null() {
            return;
        }
        self.count += 1;
        if let Some(n) = value.as_int() {
            self.sum += n as i128;
        }
        match &self.min {
            Some(min) if min <= value => {}
            _ => self.min = Some(value.clone()),
        }
        match &self.max {
            Some(max) if max >= value => {}
            _ => self.max = Some(value.clone()),
        }
    }

    fn merge(&mut self, other: &AggResult) {
        self.count += other.count;
        self.sum += other.sum;
        if let Some(min) = &other.min
            && self.min.as_ref().is_none_or(|current| min < current)
        {
            self.min = Some(min.clone());
        }
        if let Some(max) = &other.max
            && self.max.as_ref().is_none_or(|current| max > current)
        {
            self.max = Some(max.clone());
        }
    }

    pub fn value(&self, aggregate: Aggregate) -> Value {
        match aggregate {
            Aggregate::Count => Value::Int(self.count as i64),
            // Saturating rather than wrapping: an aggregate that silently wraps
            // is the kind of bug that gets discovered in a board meeting.
            Aggregate::Sum => Value::Int(self.sum.clamp(i64::MIN as i128, i64::MAX as i128) as i64),
            Aggregate::Min => self.min.clone().unwrap_or(Value::Null),
            Aggregate::Max => self.max.clone().unwrap_or(Value::Null),
        }
    }
}

/// Where the newest version of a key lives.
#[derive(Clone, Debug)]
enum Source {
    /// Still in the write buffer, never yet written to a column.
    Buffer(Row),
    /// Row `row` of `segments[segment]`.
    Stored { segment: usize, row: usize },
    /// A tombstone shadowing everything older. Kept in the plan rather than
    /// dropped, because dropping it would let an older segment's copy through.
    Deleted,
}

/// Per-segment view of what a query has to read.
#[derive(Clone, Debug, Default)]
struct SegmentPlan {
    /// `(key index in the result, row in the segment)`.
    rows: Vec<(usize, usize)>,
}

pub struct ColumnStore {
    dir: PathBuf,
    opts: Options,
    schema: Schema,
    /// The write buffer, sorted by key. A column store's version of a memtable,
    /// and for the same reason: columns cannot be written a row at a time.
    buffer: BTreeMap<Vec<u8>, Option<Row>>,
    /// Oldest first, newest last. Reads walk this backwards.
    segments: Vec<Segment>,
    next_id: u64,
    /// Flushes since the last merge. See [`Options::compact_trigger`].
    flushes_since_compaction: usize,
    wal: Wal,
    metrics: Metrics,
}

impl ColumnStore {
    /// Open a store, creating it with `schema` if it does not exist.
    ///
    /// A schema is not a suggestion: it is written to disk at creation and every
    /// later open is checked against it. Two different schemas over one set of
    /// column blocks is not a recoverable state - the blocks do not say what
    /// they hold.
    pub fn open(dir: &Path, schema: Schema, opts: Options) -> io::Result<ColumnStore> {
        std::fs::create_dir_all(dir)?;
        let schema_path = dir.join(SCHEMA_NAME);

        let schema = match schema::read_schema(&schema_path)? {
            Some(existing) => {
                if existing != schema {
                    return Err(bad(&format!(
                        "store holds schema `{}`, opened with `{}`",
                        existing.to_spec(),
                        schema.to_spec()
                    )));
                }
                existing
            }
            None => {
                schema::write_schema(&schema_path, &schema)?;
                schema
            }
        };

        // Adopt the segments a previous run left behind, in id order. A higher
        // id is newer and shadows everything below it - lab 2's rule, unchanged.
        let mut ids: Vec<u64> = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            if let Some(id) = segment::segment_id(&entry?.path()) {
                ids.push(id);
            }
        }
        ids.sort_unstable();

        let mut segments = Vec::with_capacity(ids.len());
        for id in &ids {
            segments.push(Segment::open(dir, *id, &schema)?);
        }
        let next_id = ids.last().map_or(1, |id| id + 1);

        let mut wal = Wal::open(dir, opts.wal_sync)?;
        let recovered = wal.replay()?;

        let mut store = ColumnStore {
            dir: dir.to_path_buf(),
            opts,
            schema,
            buffer: BTreeMap::new(),
            segments,
            next_id,
            flushes_since_compaction: 0,
            wal,
            metrics: Metrics::default(),
        };

        // In order: the log may hold several writes to one key, and the last one
        // is the truth.
        for (key, row) in recovered {
            let row = match row {
                Some(bytes) => Some(decode_row(&bytes)?),
                None => None,
            };
            store.buffer.insert(key, row);
        }
        Ok(store)
    }

    /// Open with the one-text-column schema a key/value store implies.
    pub fn open_kv(dir: &Path, opts: Options) -> io::Result<ColumnStore> {
        ColumnStore::open(dir, Schema::kv(), opts)
    }

    // -- inspection ---------------------------------------------------------

    pub fn path(&self) -> &Path {
        &self.dir
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn options(&self) -> &Options {
        &self.opts
    }

    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    pub fn buffered_rows(&self) -> usize {
        self.buffer.len()
    }

    pub fn segments(&self) -> &[Segment] {
        &self.segments
    }

    pub fn wal_bytes(&self) -> io::Result<u64> {
        self.wal.bytes()
    }

    pub fn wal_path(&self) -> &Path {
        self.wal.path()
    }

    pub fn wal_sync(&self) -> WalSync {
        self.wal.sync_policy()
    }

    pub fn disk_bytes(&self) -> u64 {
        self.segments.iter().map(Segment::file_bytes).sum()
    }

    /// RAM the open segments cost: sparse key indexes, deleted bitmaps, and the
    /// resident dictionaries.
    pub fn heap_bytes(&self) -> usize {
        self.segments.iter().map(Segment::heap_bytes).sum()
    }

    /// Rows physically stored, live or shadowed.
    pub fn stored_rows(&self) -> usize {
        self.segments.iter().map(Segment::rows).sum()
    }

    // -- the plan -----------------------------------------------------------

    /// Work out, for every key in the store, where its newest version lives.
    ///
    /// This runs before any data column is touched, and it has to: shadowing is
    /// resolved by **key**, and a filter applies to the row that wins. Skip a
    /// segment early because its zone map dislikes the filter, and an older
    /// segment's superseded copy of the same key would sail through.
    ///
    /// Only key columns are read here, which is the cheap part of a segment.
    fn plan(&self) -> io::Result<BTreeMap<Vec<u8>, Source>> {
        let mut plan: BTreeMap<Vec<u8>, Source> = BTreeMap::new();
        let mut key_bytes = 0u64;

        // The buffer is newest, so it goes in first and nothing overwrites it.
        for (key, row) in &self.buffer {
            let source = match row {
                Some(row) => Source::Buffer(row.clone()),
                None => Source::Deleted,
            };
            plan.insert(key.clone(), source);
        }

        for (index, segment) in self.segments.iter().enumerate().rev() {
            let keys = segment.keys(&mut key_bytes)?;
            for (row, key) in keys.into_iter().enumerate() {
                let source = if segment.is_deleted(row) {
                    Source::Deleted
                } else {
                    Source::Stored { segment: index, row }
                };
                plan.entry(key).or_insert(source);
            }
        }

        self.metrics.key_bytes_read.fetch_add(key_bytes, Atomic::Relaxed);
        Ok(plan)
    }

    /// Live keys, sorted.
    pub fn keys(&self) -> io::Result<Vec<Vec<u8>>> {
        Ok(self
            .plan()?
            .into_iter()
            .filter(|(_, source)| !matches!(source, Source::Deleted))
            .map(|(key, _)| key)
            .collect())
    }

    pub fn row_count(&self) -> io::Result<usize> {
        Ok(self.plan()?.values().filter(|s| !matches!(s, Source::Deleted)).count())
    }

    // -- point reads --------------------------------------------------------

    /// The whole row for a key, or `None`.
    ///
    /// Note what this costs: finding the row is cheap (a sparse index and a
    /// bounded scan of the key block), but *reading* it means decoding one
    /// column block per column in the projection. Reassembling a row is the
    /// operation a columnar layout is worst at, and no amount of cleverness
    /// changes that - it is the price of the layout.
    pub fn get_row(&self, key: &[u8]) -> io::Result<Option<Row>> {
        self.metrics.reads.fetch_add(1, Atomic::Relaxed);

        if let Some(row) = self.buffer.get(key) {
            self.metrics.buffer_hits.fetch_add(1, Atomic::Relaxed);
            return Ok(row.clone());
        }

        let mut key_bytes = 0u64;
        for segment in self.segments.iter().rev() {
            if !segment.in_key_range(key) {
                self.metrics.key_range_skips.fetch_add(1, Atomic::Relaxed);
                continue;
            }
            let Some(row) = segment.find(key, &mut key_bytes)? else { continue };
            self.metrics.key_bytes_read.fetch_add(key_bytes, Atomic::Relaxed);

            // Found in the newest segment that mentions it. A tombstone stops
            // the search here, exactly as in labs 2 and 3.
            if segment.is_deleted(row) {
                return Ok(None);
            }
            let mut values = Vec::with_capacity(self.schema.len());
            for index in 0..self.schema.len() {
                let column = self.decode_column(segment, index)?;
                values.push(column[row].clone());
            }
            return Ok(Some(values));
        }
        self.metrics.key_bytes_read.fetch_add(key_bytes, Atomic::Relaxed);
        Ok(None)
    }

    fn decode_column(&self, segment: &Segment, index: usize) -> io::Result<Vec<Value>> {
        let mut bytes = 0u64;
        let values = segment.column(index, &mut bytes)?;
        self.metrics.columns_decoded.fetch_add(1, Atomic::Relaxed);
        self.metrics.column_bytes_read.fetch_add(bytes, Atomic::Relaxed);
        Ok(values)
    }

    // -- scans --------------------------------------------------------------

    /// Read the projected columns of every row matching the filter.
    ///
    /// The order of operations is the whole lesson:
    ///
    /// 1. build the plan from key columns, so shadowing is settled first;
    /// 2. per segment, ask the directory whether any row *could* match - the
    ///    zone map, and the dictionary for equality - and skip the segment
    ///    entirely if not;
    /// 3. decode the filter column for the surviving segments, and only for
    ///    them;
    /// 4. decode the projected columns, and only those.
    ///
    /// A schema with fifty columns and a query that names two reads two.
    pub fn scan(&self, query: &Query) -> io::Result<QueryResult> {
        self.metrics.scans.fetch_add(1, Atomic::Relaxed);
        let plan = self.plan()?;

        let mut result = QueryResult::default();
        let mut per_segment: Vec<SegmentPlan> = (0..self.segments.len())
            .map(|_| SegmentPlan::default())
            .collect();
        let mut buffer_rows: Vec<(usize, Row)> = Vec::new();
        let mut keys: Vec<Vec<u8>> = Vec::new();

        for (key, source) in &plan {
            match source {
                Source::Deleted => {}
                Source::Buffer(row) => {
                    buffer_rows.push((keys.len(), row.clone()));
                    keys.push(key.clone());
                }
                Source::Stored { segment, row } => {
                    per_segment[*segment].rows.push((keys.len(), *row));
                    keys.push(key.clone());
                }
            }
        }

        // `matches[i]` is Some(values) once row i is known to match.
        let mut matched: Vec<Option<Vec<Value>>> = vec![None; keys.len()];
        let mut examined = 0usize;

        for (index, segment_plan) in per_segment.iter().enumerate() {
            if segment_plan.rows.is_empty() {
                continue;
            }
            let segment = &self.segments[index];

            // Step 2: can this segment be dismissed without reading a column?
            if let Some(filter) = &query.filter {
                let meta = segment.column_meta(filter.column);
                if !meta.may_satisfy(filter.op, &filter.value) {
                    if filter.op == Compare::Eq && meta.dictionary.is_some() {
                        self.metrics.dictionary_skips.fetch_add(1, Atomic::Relaxed);
                    } else {
                        self.metrics.zone_map_skips.fetch_add(1, Atomic::Relaxed);
                    }
                    result.segments_skipped += 1;
                    continue;
                }
            }

            // Step 3: the filter column, once for the whole segment.
            let keep: Vec<(usize, usize)> = match &query.filter {
                Some(filter) => {
                    let column = self.decode_column(segment, filter.column)?;
                    segment_plan
                        .rows
                        .iter()
                        .filter(|(_, row)| {
                            examined += 1;
                            filter.op.test(&column[*row], &filter.value)
                        })
                        .copied()
                        .collect()
                }
                None => {
                    examined += segment_plan.rows.len();
                    segment_plan.rows.clone()
                }
            };
            if keep.is_empty() {
                continue;
            }

            // Step 4: the projection, once for the whole segment.
            let mut projected: Vec<Vec<Value>> = Vec::with_capacity(query.projection.len());
            for column in &query.projection {
                projected.push(self.decode_column(segment, *column)?);
            }
            for (slot, row) in keep {
                matched[slot] =
                    Some(projected.iter().map(|column| column[row].clone()).collect());
            }
        }

        // The buffer has no columns and no directory: its rows are just tested.
        for (slot, row) in buffer_rows {
            examined += 1;
            let passes = match &query.filter {
                Some(filter) => filter.op.test(&row[filter.column], &filter.value),
                None => true,
            };
            if passes {
                matched[slot] =
                    Some(query.projection.iter().map(|c| row[*c].clone()).collect());
            }
        }

        for (slot, values) in matched.into_iter().enumerate() {
            let Some(values) = values else { continue };
            result.matched += 1;
            if query.limit.is_none_or(|limit| result.keys.len() < limit) {
                result.keys.push(keys[slot].clone());
                result.rows.push(values);
            }
        }
        result.examined = examined;
        self.metrics.rows_scanned.fetch_add(examined as u64, Atomic::Relaxed);
        Ok(result)
    }

    /// Aggregate one column, optionally filtered.
    ///
    /// The fast path is the interesting one. If every row of a segment is live -
    /// nothing deleted, nothing shadowed by a newer segment - and there is no
    /// filter, then the count, sum, min and max the *writer* computed are still
    /// exactly right, and the column is never read. DDIA's materialized
    /// aggregate, earned at write time.
    ///
    /// Checking "every row is live" is cheap because the plan already knows: it
    /// is a count comparison per segment.
    pub fn aggregate(&self, column: usize, filter: Option<&Filter>) -> io::Result<AggResult> {
        let plan = self.plan()?;
        let mut live_per_segment = vec![0usize; self.segments.len()];
        let mut rows_per_segment: Vec<Vec<usize>> =
            (0..self.segments.len()).map(|_| Vec::new()).collect();
        let mut buffer_rows: Vec<&Row> = Vec::new();

        for source in plan.values() {
            match source {
                Source::Deleted => {}
                Source::Buffer(row) => buffer_rows.push(row),
                Source::Stored { segment, row } => {
                    live_per_segment[*segment] += 1;
                    rows_per_segment[*segment].push(*row);
                }
            }
        }

        let mut total = AggResult { from_metadata: true, ..AggResult::default() };

        for (index, segment) in self.segments.iter().enumerate() {
            if rows_per_segment[index].is_empty() {
                continue;
            }
            let meta = segment.column_meta(column);

            // The whole segment is live and unfiltered: use what the writer left.
            if filter.is_none() && live_per_segment[index] == segment.rows() {
                self.metrics.summary_aggregates.fetch_add(1, Atomic::Relaxed);
                total.merge(&AggResult {
                    count: meta.summary.present,
                    sum: meta.summary.sum,
                    min: meta.summary.min.clone(),
                    max: meta.summary.max.clone(),
                    from_metadata: true,
                });
                continue;
            }

            if let Some(filter) = filter {
                let filter_meta = segment.column_meta(filter.column);
                if !filter_meta.may_satisfy(filter.op, &filter.value) {
                    self.metrics.zone_map_skips.fetch_add(1, Atomic::Relaxed);
                    continue;
                }
            }

            self.metrics.scanned_aggregates.fetch_add(1, Atomic::Relaxed);
            total.from_metadata = false;
            let values = self.decode_column(segment, column)?;
            let filter_values = match filter {
                Some(filter) if filter.column != column => {
                    Some(self.decode_column(segment, filter.column)?)
                }
                _ => None,
            };

            for row in &rows_per_segment[index] {
                if let Some(filter) = filter {
                    let candidate = match &filter_values {
                        Some(column) => &column[*row],
                        None => &values[*row],
                    };
                    if !filter.op.test(candidate, &filter.value) {
                        continue;
                    }
                }
                total.absorb(&values[*row]);
            }
        }

        for row in buffer_rows {
            if let Some(filter) = filter
                && !filter.op.test(&row[filter.column], &filter.value)
            {
                continue;
            }
            total.from_metadata = false;
            total.absorb(&row[column]);
        }
        Ok(total)
    }

    /// `SELECT by, agg(column) FROM … GROUP BY by`.
    ///
    /// Two columns decoded per segment and a map of accumulators - the whole of
    /// a group-by, once the data is already columnar. Memory is one accumulator
    /// per distinct group, which is the standard hash-aggregation bound.
    pub fn group_by(
        &self,
        by: usize,
        column: usize,
        filter: Option<&Filter>,
    ) -> io::Result<Vec<(Value, AggResult)>> {
        let plan = self.plan()?;
        let mut groups: BTreeMap<Value, AggResult> = BTreeMap::new();
        let mut rows_per_segment: Vec<Vec<usize>> =
            (0..self.segments.len()).map(|_| Vec::new()).collect();
        let mut buffer_rows: Vec<&Row> = Vec::new();

        for source in plan.values() {
            match source {
                Source::Deleted => {}
                Source::Buffer(row) => buffer_rows.push(row),
                Source::Stored { segment, row } => rows_per_segment[*segment].push(*row),
            }
        }

        for (index, segment) in self.segments.iter().enumerate() {
            if rows_per_segment[index].is_empty() {
                continue;
            }
            if let Some(filter) = filter {
                let meta = segment.column_meta(filter.column);
                if !meta.may_satisfy(filter.op, &filter.value) {
                    self.metrics.zone_map_skips.fetch_add(1, Atomic::Relaxed);
                    continue;
                }
            }

            let by_values = self.decode_column(segment, by)?;
            let values = if column == by {
                by_values.clone()
            } else {
                self.decode_column(segment, column)?
            };
            let filter_values = match filter {
                Some(filter) if filter.column != by && filter.column != column => {
                    Some(self.decode_column(segment, filter.column)?)
                }
                _ => None,
            };

            for row in &rows_per_segment[index] {
                if let Some(filter) = filter {
                    let candidate = match &filter_values {
                        Some(column) => &column[*row],
                        None if filter.column == by => &by_values[*row],
                        None => &values[*row],
                    };
                    if !filter.op.test(candidate, &filter.value) {
                        continue;
                    }
                }
                groups.entry(by_values[*row].clone()).or_default().absorb(&values[*row]);
            }
        }

        for row in buffer_rows {
            if let Some(filter) = filter
                && !filter.op.test(&row[filter.column], &filter.value)
            {
                continue;
            }
            groups.entry(row[by].clone()).or_default().absorb(&row[column]);
        }

        Ok(groups.into_iter().collect())
    }

    // -- writes -------------------------------------------------------------

    pub fn insert(&mut self, key: &[u8], row: Row) -> io::Result<()> {
        self.schema.validate(&row)?;
        // Log first, buffer second: if the append fails we have not modified the
        // buffer, so the store still matches the log exactly.
        let encoded = encode_row(&row);
        self.wal.append(key, Some(&encoded))?;
        self.buffer.insert(key.to_vec(), Some(row));
        self.maybe_flush()
    }

    pub fn remove(&mut self, key: &[u8]) -> io::Result<()> {
        self.wal.append(key, None)?;
        self.buffer.insert(key.to_vec(), None);
        self.maybe_flush()
    }

    fn maybe_flush(&mut self) -> io::Result<()> {
        if self.buffer.len() >= self.opts.row_group_rows {
            self.flush()?;
        }
        Ok(())
    }

    /// Turn the write buffer into a segment: the moment rows become columns.
    ///
    /// The ordering discipline is lab 2's, unchanged. The segment is written and
    /// fsynced *before* the log is reset. A crash in between replays the rows
    /// into the buffer and flushes them again as a newer segment with identical
    /// contents - wasted space, never a wrong answer.
    pub fn flush(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }

        let rows: Vec<(Vec<u8>, Option<Row>)> =
            self.buffer.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let segment = segment::write_segment(&self.dir, self.next_id, &self.schema, &rows)?;
        self.next_id += 1;
        self.segments.push(segment);

        self.wal.reset()?;
        self.buffer.clear();
        self.flushes_since_compaction += 1;
        self.metrics.flushes.fetch_add(1, Atomic::Relaxed);

        if self.opts.auto_compact && self.flushes_since_compaction >= self.opts.compact_trigger {
            self.compact()?;
        }
        Ok(())
    }

    /// Merge every segment into fresh ones, dropping tombstones and shadowed
    /// rows.
    ///
    /// This is lab 2's full compaction, and it is sound for the same reason:
    /// nothing is left underneath for a dropped tombstone to resurrect. What is
    /// different is the *memory*. Lab 3 could stream a k-way merge holding one
    /// record per input, because a record was self-contained. A column block is
    /// not: to read row 40 of a segment you decode the block that row 40 lives
    /// in. So a columnar merge works a row group at a time, and its memory is
    /// one decoded row group per input.
    ///
    /// Re-encoding is the point, not a side effect. Merged data is sorted by key
    /// and larger, so runs get longer and dictionaries get denser: a compaction
    /// usually *shrinks* the store by more than the dead rows it dropped.
    pub fn compact(&mut self) -> io::Result<CompactReport> {
        self.flush()?;
        if self.segments.is_empty() {
            return Ok(CompactReport::default());
        }

        let before = self.disk_bytes();
        let segments_before = self.segments.len();
        let rows_before = self.stored_rows();

        let live = self.materialise()?;
        let stale: Vec<PathBuf> = self.segments.iter().map(|s| s.path().to_path_buf()).collect();

        let mut fresh = Vec::new();
        for chunk in live.chunks(self.opts.merge_row_group_rows.max(1)) {
            let rows: Vec<(Vec<u8>, Option<Row>)> =
                chunk.iter().map(|(k, r)| (k.clone(), Some(r.clone()))).collect();
            fresh.push(segment::write_segment(&self.dir, self.next_id, &self.schema, &rows)?);
            self.next_id += 1;
        }

        // The new segments are durable before any old file is unlinked. A crash
        // in between leaves both, and since the merged ones carry higher ids
        // they still shadow the old - the reader gets the right answer either
        // way, just with wasted space.
        self.segments = fresh;
        for path in stale {
            std::fs::remove_file(path)?;
        }

        self.flushes_since_compaction = 0;
        self.metrics.compactions.fetch_add(1, Atomic::Relaxed);
        self.metrics.rows_merged.fetch_add(rows_before as u64, Atomic::Relaxed);

        Ok(CompactReport {
            segments_before,
            segments_after: self.segments.len(),
            rows_before,
            rows_after: self.stored_rows(),
            bytes_before: before,
            bytes_after: self.disk_bytes(),
        })
    }

    /// Every live row, in key order, as rows again.
    ///
    /// The transpose back. Costs one decoded row group per segment, which is the
    /// memory bound compaction inherits.
    #[allow(clippy::type_complexity)]
    fn materialise(&self) -> io::Result<Vec<(Vec<u8>, Row)>> {
        let plan = self.plan()?;
        let mut decoded: Vec<Option<Vec<Vec<Value>>>> = (0..self.segments.len()).map(|_| None).collect();
        let mut live = Vec::with_capacity(plan.len());

        for (key, source) in &plan {
            match source {
                Source::Deleted => {}
                Source::Buffer(row) => live.push((key.clone(), row.clone())),
                Source::Stored { segment, row } => {
                    if decoded[*segment].is_none() {
                        let mut columns = Vec::with_capacity(self.schema.len());
                        for index in 0..self.schema.len() {
                            columns.push(self.decode_column(&self.segments[*segment], index)?);
                        }
                        decoded[*segment] = Some(columns);
                    }
                    let columns = decoded[*segment].as_ref().expect("just decoded");
                    live.push((key.clone(), columns.iter().map(|c| c[*row].clone()).collect()));
                }
            }
        }
        Ok(live)
    }

    /// Force everything acknowledged so far onto the platter.
    ///
    /// `&self`, as since lab 2: the durable copy is already in the log, so this
    /// is an fsync rather than a flush.
    pub fn sync(&self) -> io::Result<()> {
        self.wal.sync()?;
        for segment in &self.segments {
            segment.sync()?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct CompactReport {
    pub segments_before: usize,
    pub segments_after: usize,
    pub rows_before: usize,
    pub rows_after: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
}

impl CompactReport {
    pub fn reclaimed_ratio(&self) -> f64 {
        if self.bytes_before == 0 {
            0.0
        } else {
            1.0 - (self.bytes_after as f64 / self.bytes_before as f64)
        }
    }
}

/// The key/value view of a column store.
///
/// A single text column called `value`, so the shared conformance suite runs
/// against this engine like any other. It passes - and it is meant to feel a
/// little absurd, because every `get` decodes a column block to reach one row.
/// That gap between "correct" and "appropriate" is the point of running it.
impl KvStore for ColumnStore {
    fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        let mut row = vec![Value::Null; self.schema.len()];
        if self.schema.kind(0) != ColumnKind::Text {
            return Err(bad("the key/value view needs a text column first in the schema"));
        }
        row[0] = Value::Text(value.to_vec());
        self.insert(key, row)
    }

    fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        Ok(self.get_row(key)?.map(|row| match &row[0] {
            Value::Text(bytes) => bytes.clone(),
            Value::Null => Vec::new(),
            other => other.to_string().into_bytes(),
        }))
    }

    fn delete(&mut self, key: &[u8]) -> io::Result<()> {
        self.remove(key)
    }
}
