//! A log-structured merge tree: the third storage engine in the series.
//!
//! Lab 2 had the two halves of an LSM already - a memtable in front, immutable
//! sorted files behind - and it worked. What it did not have was a *structure*.
//! Every flushed segment landed in one flat pile, and:
//!
//!   * a read for an absent key had to consult **every** segment before it could
//!     say "no", so read cost grew with the number of flushes;
//!   * the only way to shrink the pile was `compact`, which merged *everything*
//!     into one file and had to materialise the merged view in RAM to do it -
//!     so compacting a store cost RAM proportional to the store.
//!
//! This lab fixes both, and the fix is the same one every real LSM uses: give
//! the files a shape.
//!
//! # The shape
//!
//! ```text
//!   memtable      BTreeMap, absorbing writes, bounded by bytes
//!      |  flush
//!      v
//!   L0    [t7] [t8] [t9] [t10]      ranges may overlap; searched newest-first
//!      |  compaction merges all of L0 with the overlapping part of L1
//!      v
//!   L1    [a-f] [g-m] [n-s] [t-z]   disjoint ranges, sorted: at most ONE table
//!      |                            can hold a given key
//!      v
//!   L2    ...                       10x the size budget of L1
//! ```
//!
//! L0 is the exception, and it is the exception on purpose: tables arrive there
//! straight from the memtable, in time order, so their key ranges overlap and a
//! read has to check all of them. Every level below it holds tables with
//! **disjoint** key ranges kept sorted, so a read binary-searches for the single
//! table that could hold the key and looks in that one. Read cost stops growing
//! with the data and starts growing with the number of *levels*, which is
//! logarithmic in it.
//!
//! Lower level number means newer. That one rule decides every question about
//! precedence: the memtable beats L0, L0 beats L1, and within L0 a higher table
//! id beats a lower one.
//!
//! # What each piece buys
//!
//! | piece | what it fixes |
//! | --- | --- |
//! | levels | a read consults O(levels) tables, not O(flushes) |
//! | [`bloom`] filters | an absent key is usually rejected in RAM, with no I/O |
//! | [`merge`] iterator | compaction streams; RAM is O(inputs), not O(store) |
//! | persisted table index | opening a table reads a footer, not the whole file |
//! | [`crc`] checksums | a torn or rotted record is detected, not served |
//! | [`manifest`] | a compaction commits atomically, or not at all |
//!
//! # What has deliberately *not* changed
//!
//! The concurrency model. Writes take `&mut self`, reads take `&self`, and the
//! only lock in the system is the `RwLock` the server puts around the whole
//! store - exactly as in labs 1 and 2. Compaction runs on the caller's thread,
//! inside the write lock. That is a real limitation with a real cost, and
//! `decision.md` explains both why it is the right call for this lab and what
//! precisely would have to change to lift it.

use shared::KvStore;
use std::collections::{BTreeMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as Atomic};

pub mod bloom;
pub mod crc;
pub mod db;
pub mod manifest;
pub mod merge;
pub mod table;
pub mod wal;

use manifest::TableRef;
use merge::MergeIter;
use table::{SPARSE_STRIDE, Table, TableIter, TableWriter};
use wal::Wal;
pub use wal::WalSync;

/// How deep the tree can get. Seven levels at a 10x ratio covers a memtable's
/// worth of data times ten million - past the point where the next bottleneck
/// is something else entirely.
pub const MAX_LEVELS: usize = 7;

/// Charged per memtable entry on top of the key and value bytes: two `Vec`
/// headers and this entry's share of a `BTreeMap` node. It is an estimate, and
/// it only has to be *roughly* right - its job is to stop a million tiny keys
/// from being counted as almost no memory at all.
const MEMTABLE_ENTRY_OVERHEAD: usize = 48;

/// Everything tunable about the tree.
///
/// The defaults are sized for a real store. Tests and the CLI shrink them by two
/// or three orders of magnitude, which is the only practical way to watch a
/// level fill up without writing a gigabyte first.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// Memtable size, in bytes, that triggers a flush. Bytes rather than lab 2's
    /// entry count: a thousand 4-byte values and a thousand 4 MB values are not
    /// the same amount of memory, and it is memory we are budgeting.
    pub memtable_bytes: usize,
    /// L0 tables that trigger a compaction. L0 is the only level counted in
    /// files rather than bytes, because its cost to a reader is per *file*: its
    /// ranges overlap, so every one of them has to be checked.
    pub l0_trigger: usize,
    /// Byte budget for L1. Each level below gets `level_ratio` times more.
    pub l1_bytes: u64,
    /// Size multiplier between adjacent levels.
    pub level_ratio: u64,
    /// Compaction cuts a new output file once this much data is written, so one
    /// compaction never has to rewrite one enormous file.
    pub target_file_bytes: u64,
    /// Bloom filter bits per key. 10 gives roughly a 1% false-positive rate;
    /// 0 disables filters entirely, which is how the read-cost example shows
    /// what they are worth.
    pub bloom_bits_per_key: usize,
    /// How hard the write-ahead log tries to be on the platter.
    pub wal_sync: WalSync,
    /// Run scheduled compactions automatically after each flush. Off is useful
    /// for tests that want to see L0 pile up.
    pub auto_compact: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            memtable_bytes: 1 << 20, // 1 MiB
            l0_trigger: 4,
            l1_bytes: 8 << 20, // 8 MiB
            level_ratio: 10,
            target_file_bytes: 2 << 20, // 2 MiB
            bloom_bits_per_key: 10,
            wal_sync: WalSync::default(),
            auto_compact: true,
        }
    }
}

impl Options {
    /// Small enough that a few hundred writes produce several levels. Used by
    /// the tests and by `--tiny` on the CLI.
    pub fn tiny() -> Self {
        Options {
            memtable_bytes: 4 * 1024,
            l0_trigger: 3,
            l1_bytes: 16 * 1024,
            level_ratio: 4,
            target_file_bytes: 8 * 1024,
            ..Options::default()
        }
    }
}

/// Counters the read path maintains.
///
/// These are `AtomicU64` for a reason worth naming. `get` takes `&self` so that
/// N threads can read at once behind an `RwLock` - and a counter is a mutation.
/// `shared`'s own commentary predicted exactly this: *"an engine that wants to
/// mutate on read (a block cache, a bloom filter counter) now needs interior
/// mutability - a Mutex or an atomic around just that piece - instead of taking
/// the whole store exclusively."* This is that piece, and `Relaxed` ordering is
/// right because nothing else is ordered against these numbers.
#[derive(Debug, Default)]
pub struct Metrics {
    pub reads: AtomicU64,
    pub memtable_hits: AtomicU64,
    /// Tables skipped because the key fell outside their key range - free.
    pub range_skips: AtomicU64,
    /// Tables skipped because the Bloom filter said "definitely absent" - free.
    pub bloom_skips: AtomicU64,
    /// Tables actually read from disk.
    pub table_reads: AtomicU64,
    /// Reads where the filter said "maybe" and the table did not have the key -
    /// the wasted lookups a Bloom filter's false-positive rate costs.
    pub bloom_false_positives: AtomicU64,
    pub flushes: AtomicU64,
    pub compactions: AtomicU64,
    /// Records read by compaction from its inputs.
    pub records_merged: AtomicU64,
    /// Records compaction discarded: shadowed values, and tombstones it was
    /// allowed to drop.
    pub records_dropped: AtomicU64,
}

/// A plain-integer copy of [`Metrics`], for printing.
#[derive(Clone, Copy, Debug, Default)]
pub struct MetricsSnapshot {
    pub reads: u64,
    pub memtable_hits: u64,
    pub range_skips: u64,
    pub bloom_skips: u64,
    pub table_reads: u64,
    pub bloom_false_positives: u64,
    pub flushes: u64,
    pub compactions: u64,
    pub records_merged: u64,
    pub records_dropped: u64,
}

impl Metrics {
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            reads: self.reads.load(Atomic::Relaxed),
            memtable_hits: self.memtable_hits.load(Atomic::Relaxed),
            range_skips: self.range_skips.load(Atomic::Relaxed),
            bloom_skips: self.bloom_skips.load(Atomic::Relaxed),
            table_reads: self.table_reads.load(Atomic::Relaxed),
            bloom_false_positives: self.bloom_false_positives.load(Atomic::Relaxed),
            flushes: self.flushes.load(Atomic::Relaxed),
            compactions: self.compactions.load(Atomic::Relaxed),
            records_merged: self.records_merged.load(Atomic::Relaxed),
            records_dropped: self.records_dropped.load(Atomic::Relaxed),
        }
    }
}

/// What one level looks like right now.
#[derive(Clone, Debug)]
pub struct LevelInfo {
    pub level: usize,
    pub tables: usize,
    pub bytes: u64,
    pub entries: u64,
    /// The budget this level is compacted against. `None` for L0, which is
    /// counted in files, and for the bottom level, which has no budget.
    pub max_bytes: Option<u64>,
    /// RAM the level's indexes and filters occupy.
    pub heap_bytes: usize,
}

/// What one compaction did.
#[derive(Clone, Debug)]
pub struct CompactionReport {
    pub level: usize,
    pub inputs: usize,
    pub outputs: usize,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub records_in: u64,
    pub records_out: u64,
    /// Whether this merge was allowed to discard tombstones.
    pub dropped_tombstones: bool,
}

pub struct Lsm {
    dir: PathBuf,
    opts: Options,
    /// The memtable. `None` as the value is a tombstone, which must shadow the
    /// levels below - which is why this is not a `BTreeMap<Vec<u8>, Vec<u8>>`.
    memtable: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    memtable_bytes: usize,
    /// `levels[0]` is L0, ordered by id ascending (read backwards, newest first).
    /// `levels[n]` for n >= 1 is ordered by key, with disjoint ranges.
    levels: Vec<Vec<Table>>,
    /// Where the next round-robin compaction of each level should start. Not
    /// persisted: after a restart a level begins compacting from its first table
    /// again, which wastes nothing but a little fairness.
    compact_cursor: Vec<Vec<u8>>,
    next_id: u64,
    wal: Wal,
    metrics: Metrics,
}

impl Lsm {
    /// Open (or create) a store in `dir` with default options.
    pub fn open(dir: &Path) -> io::Result<Lsm> {
        Lsm::with_options(dir, Options::default())
    }

    /// Open (or create) a store in `dir`.
    ///
    /// Recovery happens here, in a fixed order:
    ///
    /// 1. read the manifest - the authority on which tables exist and where
    /// 2. open each one, which reads its footer, index and filter
    /// 3. delete every `.sst` the manifest does not name; those are the outputs
    ///    of a compaction that crashed before it committed
    /// 4. replay the write-ahead log back into the memtable
    ///
    /// Step 3 is safe *because* of step 1's atomicity: a table is either in the
    /// committed manifest or it is garbage, and there is no third state.
    pub fn with_options(dir: &Path, opts: Options) -> io::Result<Lsm> {
        std::fs::create_dir_all(dir)?;

        let refs = manifest::load(dir)?;
        let mut levels: Vec<Vec<Table>> = (0..MAX_LEVELS).map(|_| Vec::new()).collect();
        let mut known: HashSet<u64> = HashSet::new();
        let mut next_id = 1u64;

        for entry in &refs {
            if entry.level >= MAX_LEVELS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("manifest names level {}, beyond MAX_LEVELS", entry.level),
                ));
            }
            // A table the manifest names but the directory does not have is not
            // recoverable garbage - it is data loss, and saying so is better
            // than opening a store that quietly forgot a level.
            let table = Table::open(dir, entry.id)?;
            next_id = next_id.max(entry.id + 1);
            known.insert(entry.id);
            levels[entry.level].push(table);
        }

        // Orphan sweep: files from a compaction or flush that never committed.
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            if let Some(id) = table::table_id(&path)
                && !known.contains(&id)
            {
                std::fs::remove_file(&path)?;
            }
        }

        levels[0].sort_by_key(|t| t.id());
        for level in levels.iter_mut().skip(1) {
            level.sort_by(|a, b| a.min_key().cmp(b.min_key()));
        }

        let mut wal = Wal::open(dir, opts.wal_sync)?;
        let recovered = wal.replay()?;

        let mut store = Lsm {
            dir: dir.to_path_buf(),
            opts,
            memtable: BTreeMap::new(),
            memtable_bytes: 0,
            levels,
            compact_cursor: (0..MAX_LEVELS).map(|_| Vec::new()).collect(),
            next_id,
            wal,
            metrics: Metrics::default(),
        };

        // In order: the log may hold several writes to one key, and the last one
        // is the truth.
        for (key, value) in recovered {
            store.remember(key, value);
        }
        store.check_levels()?;
        Ok(store)
    }

    // -- inspection ---------------------------------------------------------

    pub fn path(&self) -> &Path {
        &self.dir
    }

    pub fn options(&self) -> &Options {
        &self.opts
    }

    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    pub fn memtable_len(&self) -> usize {
        self.memtable.len()
    }

    pub fn memtable_bytes(&self) -> usize {
        self.memtable_bytes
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

    pub fn table_count(&self) -> usize {
        self.levels.iter().map(Vec::len).sum()
    }

    /// Tables on one level. `level` beyond the tree's depth is 0, not an error.
    pub fn tables_on(&self, level: usize) -> usize {
        self.levels.get(level).map_or(0, Vec::len)
    }

    /// The deepest level holding anything, or 0 for an empty tree.
    pub fn depth(&self) -> usize {
        (0..MAX_LEVELS)
            .rev()
            .find(|&l| !self.levels[l].is_empty())
            .unwrap_or(0)
    }

    pub fn disk_bytes(&self) -> u64 {
        self.levels.iter().flatten().map(Table::file_bytes).sum()
    }

    /// RAM the open tables cost: sparse indexes plus Bloom filters. This is the
    /// number lab 1's design blew through - it had to hold every key.
    pub fn index_bytes(&self) -> usize {
        self.levels.iter().flatten().map(Table::heap_bytes).sum()
    }

    pub fn levels(&self) -> Vec<LevelInfo> {
        (0..MAX_LEVELS)
            .map(|level| LevelInfo {
                level,
                tables: self.levels[level].len(),
                bytes: self.level_bytes(level),
                entries: self.levels[level].iter().map(Table::entries).sum(),
                max_bytes: self.max_bytes(level),
                heap_bytes: self.levels[level].iter().map(Table::heap_bytes).sum(),
            })
            .collect()
    }

    fn level_bytes(&self, level: usize) -> u64 {
        self.levels[level].iter().map(Table::file_bytes).sum()
    }

    /// The byte budget for a level, or `None` for a level that has none.
    ///
    /// L0 is measured in files. The bottom level has no budget by definition -
    /// there is nowhere below it to push data to, so it is allowed to be as big
    /// as the data is.
    fn max_bytes(&self, level: usize) -> Option<u64> {
        if level == 0 || level >= MAX_LEVELS - 1 {
            return None;
        }
        Some(
            self.opts
                .l1_bytes
                .saturating_mul(self.opts.level_ratio.pow(level as u32 - 1)),
        )
    }

    // -- reads --------------------------------------------------------------

    /// Newest first: L0 by descending id, then each level in key order. This is
    /// the precedence order every merge and scan has to respect.
    fn tables_newest_first(&self) -> Vec<&Table> {
        let mut tables: Vec<&Table> = self.levels[0].iter().rev().collect();
        for level in self.levels.iter().skip(1) {
            tables.extend(level.iter());
        }
        tables
    }

    /// Look in one table, counting what it cost. `None` means "not here, keep
    /// looking"; `Some(None)` is a tombstone and stops the search.
    fn probe(&self, table: &Table, key: &[u8]) -> io::Result<Option<Option<Vec<u8>>>> {
        // Two rejections that cost no I/O at all, in increasing order of price.
        if !table.in_range(key) {
            self.metrics.range_skips.fetch_add(1, Atomic::Relaxed);
            return Ok(None);
        }
        if !table.bloom_may_contain(key) {
            self.metrics.bloom_skips.fetch_add(1, Atomic::Relaxed);
            return Ok(None);
        }

        self.metrics.table_reads.fetch_add(1, Atomic::Relaxed);
        let found = table.get(key)?;
        if found.is_none() {
            // The filter said "maybe" and it was wrong. Harmless, but this is
            // the counter that tells you whether bits-per-key is set too low.
            self.metrics
                .bloom_false_positives
                .fetch_add(1, Atomic::Relaxed);
        }
        Ok(found)
    }

    // -- writes -------------------------------------------------------------

    /// Apply a write to the memtable and keep the byte estimate honest.
    /// The caller has already logged it.
    fn remember(&mut self, key: Vec<u8>, value: Option<Vec<u8>>) {
        let key_bytes = key.len();
        let value_bytes = value.as_ref().map_or(0, Vec::len);

        match self.memtable.insert(key, value) {
            // An overwrite replaces an entry rather than adding one: the key and
            // the per-entry overhead were already counted, and only the value's
            // size changes. Counting an overwrite as an addition would make a
            // hot key flush the memtable far too eagerly.
            Some(previous) => {
                let previous_bytes = previous.map_or(0, |v| v.len());
                self.memtable_bytes =
                    self.memtable_bytes.saturating_sub(previous_bytes) + value_bytes;
            }
            None => self.memtable_bytes += key_bytes + value_bytes + MEMTABLE_ENTRY_OVERHEAD,
        }
    }

    fn maybe_flush(&mut self) -> io::Result<()> {
        if self.memtable_bytes >= self.opts.memtable_bytes {
            self.flush()?;
        }
        Ok(())
    }

    /// Write the memtable out as a new L0 table.
    ///
    /// Since lab 2 this has been a *space* operation, not a durability one - the
    /// write-ahead log already holds these records. What it buys is the right to
    /// discard the log, which is why the order below is not negotiable:
    ///
    /// 1. write the table and fsync it
    /// 2. commit the manifest (atomic rename)
    /// 3. only then reset the log
    ///
    /// Crash after 1: the table is an orphan, deleted on open; the log still has
    /// the records. Crash after 2: the records are in both the table and the log,
    /// and replay puts them back in the memtable where they shadow the identical
    /// copies below. Wasted work, never a wrong answer. Do it in the other order
    /// and a crash between the reset and the fsync loses everything in between.
    pub fn flush(&mut self) -> io::Result<()> {
        if self.memtable.is_empty() {
            return Ok(());
        }

        let id = self.next_id;
        let mut writer = TableWriter::new(&self.dir, id, self.opts.bloom_bits_per_key)?;
        for (key, value) in &self.memtable {
            writer.add(key, value.as_deref())?;
        }
        let table = writer
            .finish()?
            .expect("a non-empty memtable must produce a table");

        self.next_id += 1;
        self.levels[0].push(table);
        self.write_manifest()?;

        self.wal.reset()?;
        self.memtable.clear();
        self.memtable_bytes = 0;
        self.metrics.flushes.fetch_add(1, Atomic::Relaxed);

        if self.opts.auto_compact {
            self.compact_scheduled()?;
        }
        Ok(())
    }

    /// Force everything acknowledged so far onto the platter.
    ///
    /// Takes `&self`, as it has since lab 2: the durable copy is already in the
    /// log, so making it stick is an fsync rather than a flush, and it can ride
    /// the read side of an `RwLock` without blocking a single reader.
    pub fn sync(&self) -> io::Result<()> {
        self.wal.sync()?;
        for table in self.levels.iter().flatten() {
            table.sync()?;
        }
        Ok(())
    }

    // -- compaction ---------------------------------------------------------

    /// Flush, then run every compaction the tree currently wants.
    pub fn compact(&mut self) -> io::Result<Vec<CompactionReport>> {
        self.flush()?;
        self.compact_scheduled()
    }

    /// Run scheduled compactions until no level is over budget.
    ///
    /// This terminates: each round moves data strictly downwards, each level's
    /// budget is `level_ratio` times the one above it, and the bottom level has
    /// no budget at all.
    fn compact_scheduled(&mut self) -> io::Result<Vec<CompactionReport>> {
        let mut reports = Vec::new();
        while let Some(level) = self.pick_level() {
            reports.push(self.compact_level(level)?);
        }
        Ok(reports)
    }

    /// Which level, if any, is out of budget. L0 by file count, the rest by bytes.
    fn pick_level(&self) -> Option<usize> {
        if self.levels[0].len() >= self.opts.l0_trigger {
            return Some(0);
        }
        for level in 1..MAX_LEVELS - 1 {
            if let Some(budget) = self.max_bytes(level)
                && self.level_bytes(level) > budget
            {
                return Some(level);
            }
        }
        None
    }

    /// Merge one level into the next.
    ///
    /// From L0 the inputs are *all* of L0, because its tables overlap: leaving
    /// one behind would leave a table whose range overlaps the output, breaking
    /// the disjointness the level below depends on. From any other level a
    /// single table is enough, since they are already disjoint.
    ///
    /// Either way the inputs also include every table in the level below whose
    /// range overlaps, and the output replaces exactly that union - which is
    /// what keeps the lower level disjoint.
    pub fn compact_level(&mut self, level: usize) -> io::Result<CompactionReport> {
        assert!(
            level + 1 < MAX_LEVELS,
            "the bottom level has nowhere to compact into"
        );

        let upper = self.pick_upper(level);
        if upper.is_empty() {
            return Ok(CompactionReport {
                level,
                inputs: 0,
                outputs: 0,
                bytes_in: 0,
                bytes_out: 0,
                records_in: 0,
                records_out: 0,
                dropped_tombstones: false,
            });
        }

        let (range_min, range_max) = self.range_of(level, &upper);
        let lower = self.overlapping(level + 1, &range_min, &range_max);

        // A tombstone may only be discarded when nothing below could still hold
        // an older value for that key. Merging into the deepest level with data
        // is exactly that condition. Get this wrong and a deleted key comes back
        // from the dead - the nastiest bug this design can have.
        let drop_tombstones = self.levels[level + 2..].iter().all(Vec::is_empty);

        let bytes_in: u64 = upper
            .iter()
            .map(|&i| self.levels[level][i].file_bytes())
            .chain(
                lower
                    .iter()
                    .map(|&i| self.levels[level + 1][i].file_bytes()),
            )
            .sum();

        let mut next_id = self.next_id;
        let mut records_out = 0u64;
        let mut records_in = 0u64;

        // This block borrows `self` immutably (the tables it reads, the
        // directory it writes into) and must end before the results can be
        // installed, which needs `&mut self`. Owning the outputs - real, fsynced
        // `Table` values with no borrow of `self` left in them - is what lets
        // the borrow close cleanly. See `decision.md`.
        let outputs: Vec<Table> = {
            // Newest first: this level's tables (L0 by descending id), then the
            // level below. Precedence is the entire correctness of the merge.
            let mut iters: Vec<TableIter<'_>> = Vec::new();
            for &i in upper.iter().rev() {
                iters.push(self.levels[level][i].iter());
            }
            for &i in &lower {
                iters.push(self.levels[level + 1][i].iter());
            }

            let mut merge = MergeIter::new(iters)?;
            let mut built: Vec<Table> = Vec::new();
            let mut writer: Option<TableWriter> = None;

            while let Some((key, value)) = merge.next_record()? {
                if value.is_none() && drop_tombstones {
                    continue;
                }

                let active = match writer {
                    Some(ref mut w) => w,
                    None => {
                        let w = TableWriter::new(&self.dir, next_id, self.opts.bloom_bits_per_key)?;
                        next_id += 1;
                        writer.insert(w)
                    }
                };
                active.add(&key, value.as_deref())?;
                records_out += 1;

                // Cut the output into files of a bounded size. The stream is
                // sorted and each key appears once, so every cut lands between
                // two keys and the outputs stay disjoint.
                if active.data_bytes() >= self.opts.target_file_bytes
                    && let Some(finished) = writer.take().unwrap().finish()?
                {
                    built.push(finished);
                }
            }

            if let Some(w) = writer
                && let Some(finished) = w.finish()?
            {
                built.push(finished);
            }

            records_in = merge.consumed();
            built
        };

        let bytes_out: u64 = outputs.iter().map(Table::file_bytes).sum();
        let outputs_count = outputs.len();
        let inputs_count = upper.len() + lower.len();

        // Remember where to resume, so the next compaction of this level picks
        // up after this key range rather than grinding the same one forever.
        self.compact_cursor[level] = range_max.clone();

        // Install. The old files are unlinked only *after* the manifest that
        // stops naming them is durable.
        let stale: Vec<PathBuf> = upper
            .iter()
            .map(|&i| self.levels[level][i].path().to_path_buf())
            .chain(
                lower
                    .iter()
                    .map(|&i| self.levels[level + 1][i].path().to_path_buf()),
            )
            .collect();

        let upper_set: HashSet<u64> = upper.iter().map(|&i| self.levels[level][i].id()).collect();
        let lower_set: HashSet<u64> = lower
            .iter()
            .map(|&i| self.levels[level + 1][i].id())
            .collect();

        self.levels[level].retain(|t| !upper_set.contains(&t.id()));
        self.levels[level + 1].retain(|t| !lower_set.contains(&t.id()));
        self.levels[level + 1].extend(outputs);
        self.levels[level + 1].sort_by(|a, b| a.min_key().cmp(b.min_key()));
        self.next_id = next_id;

        self.write_manifest()?;
        for path in stale {
            std::fs::remove_file(&path)?;
        }
        // The unlinks are a space reclaim, not a correctness step - the manifest
        // already stopped naming those files - but making them durable keeps a
        // crash from resurrecting them as orphans to sweep later.
        manifest::sync_dir(&self.dir)?;

        self.metrics.compactions.fetch_add(1, Atomic::Relaxed);
        self.metrics
            .records_merged
            .fetch_add(records_in, Atomic::Relaxed);
        self.metrics
            .records_dropped
            .fetch_add(records_in.saturating_sub(records_out), Atomic::Relaxed);
        self.check_levels()?;

        Ok(CompactionReport {
            level,
            inputs: inputs_count,
            outputs: outputs_count,
            bytes_in,
            bytes_out,
            records_in,
            records_out,
            dropped_tombstones: drop_tombstones,
        })
    }

    /// Collapse the whole tree into one level, dropping every tombstone.
    ///
    /// This is lab 2's `compact` - the blunt one - except that it streams
    /// instead of building the merged view in RAM first. Dropping *all*
    /// tombstones is sound here for the same reason it was there: nothing is
    /// left underneath for a resurrected value to come back from.
    pub fn full_compact(&mut self) -> io::Result<CompactionReport> {
        self.flush()?;
        if self.table_count() == 0 {
            return Ok(CompactionReport {
                level: 0,
                inputs: 0,
                outputs: 0,
                bytes_in: 0,
                bytes_out: 0,
                records_in: 0,
                records_out: 0,
                dropped_tombstones: true,
            });
        }

        let target = self.depth().max(1);
        let bytes_in = self.disk_bytes();
        let inputs_count = self.table_count();
        let mut next_id = self.next_id;
        let mut records_out = 0u64;
        let records_in;

        let outputs: Vec<Table> = {
            let iters: Vec<TableIter<'_>> = self
                .tables_newest_first()
                .into_iter()
                .map(Table::iter)
                .collect();
            let mut merge = MergeIter::new(iters)?;
            let mut built: Vec<Table> = Vec::new();
            let mut writer: Option<TableWriter> = None;

            while let Some((key, value)) = merge.next_record()? {
                let Some(value) = value else { continue };
                let active = match writer {
                    Some(ref mut w) => w,
                    None => {
                        let w = TableWriter::new(&self.dir, next_id, self.opts.bloom_bits_per_key)?;
                        next_id += 1;
                        writer.insert(w)
                    }
                };
                active.add(&key, Some(&value))?;
                records_out += 1;
                if active.data_bytes() >= self.opts.target_file_bytes
                    && let Some(finished) = writer.take().unwrap().finish()?
                {
                    built.push(finished);
                }
            }
            if let Some(w) = writer
                && let Some(finished) = w.finish()?
            {
                built.push(finished);
            }
            records_in = merge.consumed();
            built
        };

        let bytes_out: u64 = outputs.iter().map(Table::file_bytes).sum();
        let outputs_count = outputs.len();

        let stale: Vec<PathBuf> = self
            .levels
            .iter()
            .flatten()
            .map(|t| t.path().to_path_buf())
            .collect();
        for level in self.levels.iter_mut() {
            level.clear();
        }
        self.levels[target] = outputs;
        self.levels[target].sort_by(|a, b| a.min_key().cmp(b.min_key()));
        self.next_id = next_id;

        self.write_manifest()?;
        for path in stale {
            std::fs::remove_file(&path)?;
        }
        manifest::sync_dir(&self.dir)?;

        self.metrics.compactions.fetch_add(1, Atomic::Relaxed);
        self.metrics
            .records_merged
            .fetch_add(records_in, Atomic::Relaxed);
        self.metrics
            .records_dropped
            .fetch_add(records_in.saturating_sub(records_out), Atomic::Relaxed);
        self.check_levels()?;

        Ok(CompactionReport {
            level: target,
            inputs: inputs_count,
            outputs: outputs_count,
            bytes_in,
            bytes_out,
            records_in,
            records_out,
            dropped_tombstones: true,
        })
    }

    /// Which tables of `level` to compact. All of L0; one table, round-robin,
    /// from anywhere else.
    fn pick_upper(&self, level: usize) -> Vec<usize> {
        if level == 0 {
            return (0..self.levels[0].len()).collect();
        }
        if self.levels[level].is_empty() {
            return Vec::new();
        }
        // Resume after the range the last compaction of this level handled, so
        // a level that is over budget gets rewritten evenly instead of the same
        // table being merged again and again.
        let cursor = &self.compact_cursor[level];
        let start = self.levels[level]
            .iter()
            .position(|t| t.min_key() > cursor.as_slice())
            .unwrap_or(0);
        vec![start]
    }

    fn range_of(&self, level: usize, chosen: &[usize]) -> (Vec<u8>, Vec<u8>) {
        let mut min = self.levels[level][chosen[0]].min_key().to_vec();
        let mut max = self.levels[level][chosen[0]].max_key().to_vec();
        for &i in &chosen[1..] {
            let table = &self.levels[level][i];
            if table.min_key() < min.as_slice() {
                min = table.min_key().to_vec();
            }
            if table.max_key() > max.as_slice() {
                max = table.max_key().to_vec();
            }
        }
        (min, max)
    }

    fn overlapping(&self, level: usize, min: &[u8], max: &[u8]) -> Vec<usize> {
        self.levels[level]
            .iter()
            .enumerate()
            .filter(|(_, t)| t.max_key() >= min && t.min_key() <= max)
            .map(|(i, _)| i)
            .collect()
    }

    fn write_manifest(&self) -> io::Result<()> {
        let refs: Vec<TableRef> = self
            .levels
            .iter()
            .enumerate()
            .flat_map(|(level, tables)| tables.iter().map(move |t| TableRef { level, id: t.id() }))
            .collect();
        manifest::store(&self.dir, &refs)
    }

    /// The invariant every read depends on: below L0, one key can live in at
    /// most one table per level. Checked after every structural change, because
    /// a violation is silent - reads keep working, they just start returning
    /// whichever of two answers the binary search happens to land on.
    pub fn check_levels(&self) -> io::Result<()> {
        for level in 1..MAX_LEVELS {
            for pair in self.levels[level].windows(2) {
                if pair[0].max_key() >= pair[1].min_key() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "level {level} tables {} and {} overlap",
                            pair[0].id(),
                            pair[1].id()
                        ),
                    ));
                }
            }
        }
        for pair in self.levels[0].windows(2) {
            if pair[0].id() >= pair[1].id() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "L0 is not ordered by id, so newest-first reads are wrong",
                ));
            }
        }
        Ok(())
    }

    // -- scans --------------------------------------------------------------

    /// Every live key/value, in key order, streamed.
    ///
    /// A two-way merge of the memtable against a k-way merge of every table.
    /// The memtable wins ties because it is newer. Nothing is materialised
    /// except what the caller chooses to keep.
    pub fn for_each_live(&self, mut visit: impl FnMut(&[u8], &[u8])) -> io::Result<()> {
        let tables = self.tables_newest_first();
        let iters: Vec<TableIter<'_>> = tables.iter().map(|t| t.iter()).collect();
        let mut merge = MergeIter::new(iters)?;

        let mut from_tables = merge.next_record()?;
        let mut from_memtable = self.memtable.iter().peekable();

        loop {
            use std::cmp::Ordering;
            let order = match (from_tables.as_ref(), from_memtable.peek()) {
                (None, None) => break,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some((table_key, _)), Some((memtable_key, _))) => {
                    table_key.as_slice().cmp(memtable_key.as_slice())
                }
            };

            match order {
                Ordering::Less => {
                    let (key, value) = from_tables.take().unwrap();
                    if let Some(value) = value {
                        visit(&key, &value);
                    }
                    from_tables = merge.next_record()?;
                }
                Ordering::Greater => {
                    let (key, value) = from_memtable.next().unwrap();
                    if let Some(value) = value {
                        visit(key, value);
                    }
                }
                // Same key in both: the memtable is newer, and the table's copy
                // is consumed so it cannot be visited twice.
                Ordering::Equal => {
                    let (key, value) = from_memtable.next().unwrap();
                    if let Some(value) = value {
                        visit(key, value);
                    }
                    from_tables = merge.next_record()?;
                }
            }
        }
        Ok(())
    }

    /// Live keys, sorted. Reads every table, so this is an operator tool, not a
    /// hot path.
    pub fn keys(&self) -> io::Result<Vec<Vec<u8>>> {
        let mut keys = Vec::new();
        self.for_each_live(|key, _| keys.push(key.to_vec()))?;
        Ok(keys)
    }

    pub fn key_count(&self) -> io::Result<usize> {
        let mut count = 0;
        self.for_each_live(|_, _| count += 1)?;
        Ok(count)
    }

    /// Records physically present across all tables, live or not. Against
    /// `key_count` this is the store's space amplification.
    pub fn record_count(&self) -> u64 {
        self.levels
            .iter()
            .flatten()
            .map(Table::entries)
            .sum::<u64>()
            + self.memtable.len() as u64
    }
}

impl KvStore for Lsm {
    fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        // Log first, memtable second. If the append fails we have not touched
        // the memtable, so the store still matches the log exactly.
        self.wal.append(key, Some(value))?;
        self.remember(key.to_vec(), Some(value.to_vec()));
        self.maybe_flush()
    }

    fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.metrics.reads.fetch_add(1, Atomic::Relaxed);

        // The memtable is the newest writer, so it wins outright - including
        // when what it holds is a tombstone. Falling through on a tombstone
        // would un-delete an older value.
        if let Some(hit) = self.memtable.get(key) {
            self.metrics.memtable_hits.fetch_add(1, Atomic::Relaxed);
            return Ok(hit.clone());
        }

        // L0 overlaps, so every table has to be checked - newest first.
        for table in self.levels[0].iter().rev() {
            if let Some(found) = self.probe(table, key)? {
                return Ok(found);
            }
        }

        // Below L0 the ranges are disjoint, so a binary search names the only
        // table on this level that could hold the key. This is the whole payoff
        // of leveling: one candidate per level instead of all of them.
        for level in self.levels.iter().skip(1) {
            let candidate = level.partition_point(|t| t.max_key() < key);
            if let Some(table) = level.get(candidate)
                && let Some(found) = self.probe(table, key)?
            {
                return Ok(found);
            }
        }
        Ok(None)
    }

    fn delete(&mut self, key: &[u8]) -> io::Result<()> {
        // A delete is a write. Tables are immutable, so we record the intent and
        // let the read path and compaction honour it.
        self.wal.append(key, None)?;
        self.remember(key.to_vec(), None);
        self.maybe_flush()
    }
}

/// The stride the tables were built with, exposed so tests can reason about
/// scan bounds.
pub const fn sparse_stride() -> usize {
    SPARSE_STRIDE
}
