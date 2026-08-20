//! A B-tree: the fourth storage engine in the series, and the other half of the
//! argument.
//!
//! Labs 1-3 were all **log-structured**: never overwrite, always append, and let
//! a background merge tidy up afterwards. This one is the opposite tradition -
//! **update in place**. It is the design behind every relational database's
//! index, and DDIA sets the two against each other directly in Chapter 3:
//!
//! > "As a rule of thumb, LSM-trees are typically faster for writes, whereas
//! > B-trees are thought to be faster for reads."
//!
//! Everything below follows from one decision: the file is a sequence of
//! fixed-size **pages**, and a page is rewritten whole.
//!
//! ```text
//!                        [ page 0: meta ]  root, height, page count, live keys
//!
//!                            (root, internal)
//!                          keys:  [ m ]
//!                       children: [ 3 ][ 4 ]
//!                            /            \
//!            (leaf 3)  a..l              (leaf 4)  m..z
//!            a=1 c=2 f=3      ------>    m=4 q=5 z=6
//!                          next pointer
//! ```
//!
//! # What that buys, and what it costs
//!
//! **A read is one traversal.** No merge across levels, no Bloom filter, no
//! "check the next file". `height` page reads, and every one above the leaf is
//! almost certainly in the buffer pool. Lab 3 needed levels, filters and a
//! sparse index to get the read path down to something comparable; here it falls
//! out of the structure.
//!
//! **An ordered scan is a pointer chase.** Leaves are chained left to right, so
//! `keys()` walks them in order. Lab 3 needed a k-way merge across every table
//! in every level to produce the same output.
//!
//! **The live key count is exact and free.** A B-tree knows whether an insert
//! replaced something, so it can keep a counter. Lab 3 could not answer "how
//! many keys are there" without merging the entire store.
//!
//! **A write rewrites a whole page** - and logs a whole page image first, so the
//! true cost of storing 20 bytes is upwards of 8 KiB. That is the price of
//! update-in-place, and `examples/pagecost.rs` measures it.
//!
//! **A page write is not atomic**, so a crash can tear one. See [`wal`].
//!
//! **Reads mutate the buffer pool**, so they cannot run concurrently the way
//! lab 3's could. See [`pool`], and `decision.md` §11.

use shared::KvStore;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

pub mod crc;
pub mod db;
pub mod page;
pub mod pool;
pub mod wal;

use crc::crc32;
use page::{Internal, Leaf, NO_PAGE, Node, PageId};
use pool::{Pool, PoolStats};
pub use wal::WalSync;
use wal::Wal;

/// The default page size, and the one nearly every database on earth uses. It is
/// not a coincidence: 4 KiB is the page size of the machines these engines run
/// on, so a page is the smallest thing the operating system will move anyway.
pub const DEFAULT_PAGE_SIZE: usize = 4096;

/// Below this a page cannot hold a useful number of entries, and a tree of
/// almost-empty pages is just a linked list with extra steps.
pub const MIN_PAGE_SIZE: usize = 128;

const MAGIC: u32 = 0x4254_5231; // "BTR1"
const VERSION: u32 = 1;

/// The meta page is page 0, so page 0 is never a node - which is what lets
/// [`NO_PAGE`] be 0 as well.
const META_PAGE: PageId = 0;

/// The data file, inside the store directory.
const DATA_NAME: &str = "tree.db";

#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// Fixed at creation. A store's page size is baked into every offset in its
    /// file, so reopening with a different one is an error, not a conversion.
    pub page_size: usize,
    /// Buffer pool capacity, in pages. This is the engine's whole RAM budget:
    /// `page_size * pool_pages`, plus change.
    pub pool_pages: usize,
    pub wal_sync: WalSync,
    /// How full `rebuild` packs a page. 1.0 packs tightest and leaves no room
    /// for a later insert to land without splitting; the classic default is
    /// somewhere around 0.9.
    pub fill_factor: f64,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            page_size: DEFAULT_PAGE_SIZE,
            pool_pages: 256, // 1 MiB of pages
            wal_sync: WalSync::default(),
            fill_factor: 0.9,
        }
    }
}

impl Options {
    /// Small pages and a small pool, so a few hundred keys build a real tree
    /// with real splits and real evictions. Used by the tests and `--tiny`.
    pub fn tiny() -> Self {
        Options { page_size: 256, pool_pages: 8, ..Options::default() }
    }
}

/// Page 0. Everything needed to find and describe the tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Meta {
    root: PageId,
    /// Pages allocated so far, including the meta page. The next page id.
    page_count: u64,
    height: u32,
    /// Live keys. Exact, because an update-in-place tree always knows whether an
    /// insert replaced something.
    entries: u64,
}

impl Meta {
    fn encode(&self, page_size: usize) -> Vec<u8> {
        let mut page = vec![0u8; page_size];
        page[0..4].copy_from_slice(&MAGIC.to_le_bytes());
        page[4..8].copy_from_slice(&VERSION.to_le_bytes());
        page[8..12].copy_from_slice(&(page_size as u32).to_le_bytes());
        page[12..20].copy_from_slice(&self.root.to_le_bytes());
        page[20..28].copy_from_slice(&self.page_count.to_le_bytes());
        page[28..32].copy_from_slice(&self.height.to_le_bytes());
        page[32..40].copy_from_slice(&self.entries.to_le_bytes());
        let checksum = crc32(&page[0..40]);
        page[40..44].copy_from_slice(&checksum.to_le_bytes());
        page
    }

    fn decode(page: &[u8]) -> io::Result<(Meta, usize)> {
        if page.len() < 44 {
            return Err(bad("meta page is too short"));
        }
        if u32::from_le_bytes(page[0..4].try_into().unwrap()) != MAGIC {
            return Err(bad("not a BTR1 store"));
        }
        if u32::from_le_bytes(page[4..8].try_into().unwrap()) != VERSION {
            return Err(bad("unsupported store version"));
        }
        let stored = u32::from_le_bytes(page[40..44].try_into().unwrap());
        if crc32(&page[0..40]) != stored {
            return Err(bad("meta page checksum mismatch"));
        }
        let page_size = u32::from_le_bytes(page[8..12].try_into().unwrap()) as usize;
        let meta = Meta {
            root: u64::from_le_bytes(page[12..20].try_into().unwrap()),
            page_count: u64::from_le_bytes(page[20..28].try_into().unwrap()),
            height: u32::from_le_bytes(page[28..32].try_into().unwrap()),
            entries: u64::from_le_bytes(page[32..40].try_into().unwrap()),
        };
        Ok((meta, page_size))
    }
}

/// Counters an operator can look at.
#[derive(Clone, Copy, Debug, Default)]
pub struct Metrics {
    /// Filled from the pool's counter, not tracked here - `get` takes `&self`.
    pub reads: u64,
    pub writes: u64,
    pub deletes: u64,
    /// Node splits. Each one is a new page, and a rewrite of the parent.
    pub splits: u64,
    /// Splits that grew the tree by a level.
    pub root_splits: u64,
    pub commits: u64,
    pub checkpoints: u64,
    /// Bytes appended to the write-ahead log since open. Against `user_bytes`,
    /// this is most of the write amplification.
    pub wal_bytes: u64,
    /// Key and value bytes handed to `set`, since open.
    pub user_bytes: u64,
    pub pool: PoolStats,
}

/// The shape of the tree, for `stats` and the CLI.
#[derive(Clone, Copy, Debug, Default)]
pub struct TreeShape {
    pub height: u32,
    pub pages: u64,
    pub leaves: u64,
    pub internals: u64,
    pub entries: u64,
    /// Mean fraction of a page in use across every node. After a long run of
    /// random inserts this settles near the classic ~69%.
    pub fill: f64,
}

pub struct BTree {
    dir: PathBuf,
    opts: Options,
    /// The pool is behind a `Mutex` because reading a page mutates the cache.
    /// This is the single most consequential line in the lab: it is why `get`
    /// can take `&self` while still populating a cache, and why concurrent
    /// readers serialise here. See `pool` and `decision.md` §11.
    pool: Mutex<Pool>,
    meta: Meta,
    meta_dirty: bool,
    wal: Wal,
    metrics: Metrics,
}

impl BTree {
    pub fn open(dir: &Path) -> io::Result<BTree> {
        BTree::with_options(dir, Options::default())
    }

    /// Open (or create) a store in `dir`.
    ///
    /// Recovery order:
    ///
    /// 1. replay the write-ahead log over the data file - every page image from
    ///    a committed transaction, in order, so a torn page is overwritten by a
    ///    whole one
    /// 2. fsync the data file, then discard the log
    /// 3. only now read the meta page and trust what it says
    ///
    /// Reading the meta page *before* replay would read the pre-crash root and
    /// then have the log overwrite it - the tree would be correct and the
    /// pointer into it stale.
    pub fn with_options(dir: &Path, opts: Options) -> io::Result<BTree> {
        if opts.page_size < MIN_PAGE_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("page size {} is below the minimum {MIN_PAGE_SIZE}", opts.page_size),
            ));
        }
        std::fs::create_dir_all(dir)?;

        let data_path = dir.join(DATA_NAME);
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&data_path)?;

        let wal = Wal::open(dir, opts.wal_sync)?;
        let recovered = wal.replay()?;
        if !recovered.is_empty() {
            for (id, image) in &recovered {
                pool::pwrite_all(&file, image, id * opts.page_size as u64)?;
            }
            // The replayed pages must be durable before the log that holds them
            // is discarded - the same rule flush obeyed in labs 2 and 3.
            file.sync_all()?;
            wal.reset()?;
        }

        let mut pool = Pool::new(file, opts.page_size, opts.pool_pages);
        let file_len = pool.file_bytes()?;

        let meta = if file_len == 0 {
            // A fresh store: meta page, and one empty leaf to be the root. A
            // tree is never empty of *pages* - an empty root leaf is still a
            // tree, which keeps every other path free of a "no root" case.
            let meta = Meta { root: 1, page_count: 2, height: 1, entries: 0 };
            pool.write_raw(META_PAGE, &meta.encode(opts.page_size))?;
            pool.write_raw(1, &Node::Leaf(Leaf::default()).encode(opts.page_size)?)?;
            pool.sync()?;
            meta
        } else {
            let mut page = vec![0u8; opts.page_size];
            pool::pread_exact(pool.file_ref(), &mut page, 0)?;
            let (meta, stored_page_size) = Meta::decode(&page)?;
            if stored_page_size != opts.page_size {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "store was created with {stored_page_size}-byte pages, \
                         opened with {}",
                        opts.page_size
                    ),
                ));
            }
            meta
        };

        Ok(BTree {
            dir: dir.to_path_buf(),
            opts,
            pool: Mutex::new(pool),
            meta,
            meta_dirty: false,
            wal,
            metrics: Metrics::default(),
        })
    }

    // -- inspection ---------------------------------------------------------

    pub fn path(&self) -> &Path {
        &self.dir
    }

    pub fn options(&self) -> &Options {
        &self.opts
    }

    /// Live keys. `O(1)`: the tree counts as it goes, because it always knows
    /// whether an insert replaced an existing key. Lab 3 had to merge the whole
    /// store to answer this.
    pub fn key_count(&self) -> u64 {
        self.meta.entries
    }

    pub fn height(&self) -> u32 {
        self.meta.height
    }

    pub fn page_count(&self) -> u64 {
        self.meta.page_count
    }

    pub fn disk_bytes(&self) -> io::Result<u64> {
        self.pool().file_bytes()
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

    pub fn metrics(&self) -> Metrics {
        let mut metrics = self.metrics;
        metrics.pool = self.pool().stats();
        // Reads are counted under the pool's lock rather than in a field of
        // `self`, because `get` takes `&self`. See `PoolStats::lookups`.
        metrics.reads = metrics.pool.lookups;
        metrics.wal_bytes = self.wal.written();
        metrics
    }

    /// RAM the engine holds: the buffer pool, and nothing else of any size.
    pub fn heap_bytes(&self) -> usize {
        self.pool().heap_bytes()
    }

    /// Pages resident in the buffer pool right now.
    pub fn cached_pages(&self) -> usize {
        self.pool().cached_pages()
    }

    /// A guard on the pool. Poisoning is ignored for the same reason as in the
    /// servers: a panicked operation cannot have left a *page* half-written,
    /// because pages reach the file only at commit.
    fn pool(&self) -> MutexGuard<'_, Pool> {
        self.pool.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    // -- reads --------------------------------------------------------------

    /// Walk the leaf chain, in key order, from the leftmost leaf.
    ///
    /// The B-tree's quiet advantage: sorted iteration with no merge. The whole
    /// of lab 3's `merge.rs` exists to produce what a `next` pointer gives here.
    pub fn for_each(&self, mut visit: impl FnMut(&[u8], &[u8]) -> io::Result<()>) -> io::Result<()> {
        let mut pool = self.pool();
        let mut page = self.meta.root;

        // Down the left spine to the first leaf.
        loop {
            match pool.node(page)? {
                Node::Leaf(_) => break,
                Node::Internal(internal) => page = internal.children[0],
            }
        }

        while page != NO_PAGE {
            let (entries, next) = {
                let leaf = pool.node(page)?.as_leaf()?;
                (leaf.entries.clone(), leaf.next)
            };
            for (key, value) in &entries {
                visit(key, value)?;
            }
            page = next;
        }
        Ok(())
    }

    pub fn keys(&self) -> io::Result<Vec<Vec<u8>>> {
        let mut keys = Vec::new();
        self.for_each(|key, _| {
            keys.push(key.to_vec());
            Ok(())
        })?;
        Ok(keys)
    }

    /// Measure the tree by walking every page. An operator tool - it is the one
    /// thing here that costs a full traversal.
    pub fn shape(&self) -> io::Result<TreeShape> {
        let mut pool = self.pool();
        let mut shape = TreeShape {
            height: self.meta.height,
            pages: self.meta.page_count,
            entries: self.meta.entries,
            ..TreeShape::default()
        };

        let mut used = 0usize;
        let mut nodes = 0usize;
        let mut stack = vec![self.meta.root];
        while let Some(page) = stack.pop() {
            let node = pool.node(page)?;
            used += node.encoded_len();
            nodes += 1;
            match node {
                Node::Leaf(_) => shape.leaves += 1,
                Node::Internal(internal) => {
                    shape.internals += 1;
                    stack.extend(internal.children.iter().copied());
                }
            }
        }
        shape.fill = if nodes == 0 {
            0.0
        } else {
            used as f64 / (nodes * self.opts.page_size) as f64
        };
        Ok(shape)
    }

    /// Check every invariant the read path depends on.
    ///
    /// Cheap to run and worth running: a B-tree that has lost an invariant does
    /// not crash, it just starts failing to find keys that are right there.
    pub fn check_tree(&self) -> io::Result<()> {
        let mut pool = self.pool();
        let leaves = check_subtree(&mut pool, self.meta.root, None, None, 1, self.meta.height)?;

        // Every leaf must be on the chain, in the same order the tree puts them.
        let mut page = leftmost(&mut pool, self.meta.root)?;
        let mut chained = 0u64;
        let mut previous: Option<Vec<u8>> = None;
        while page != NO_PAGE {
            let (first, last, next) = {
                let leaf = pool.node(page)?.as_leaf()?;
                (
                    leaf.entries.first().map(|(k, _)| k.clone()),
                    leaf.entries.last().map(|(k, _)| k.clone()),
                    leaf.next,
                )
            };
            if let (Some(previous), Some(first)) = (previous.as_ref(), first.as_ref())
                && previous >= first
            {
                return Err(bad("the leaf chain is out of order"));
            }
            if last.is_some() {
                previous = last;
            }
            chained += 1;
            page = next;
        }
        if chained != leaves {
            return Err(bad(&format!(
                "{leaves} leaves in the tree but {chained} on the chain"
            )));
        }
        Ok(())
    }

    // -- writes -------------------------------------------------------------

    /// The largest entry a page can take.
    ///
    /// Half a page, not a whole one, and the halving is load-bearing: a split
    /// divides a node's bytes in two, so a single entry larger than half a page
    /// could leave a "half" that still does not fit, and the split would have to
    /// recurse forever. Real engines take the other route and spill oversized
    /// values into overflow pages; this one refuses, loudly. See `decision.md`
    /// §13.
    pub fn max_entry_bytes(&self) -> usize {
        (self.opts.page_size - page::HEADER) / 2
    }

    fn commit(&mut self) -> io::Result<()> {
        let page_size = self.opts.page_size;
        let pool = self.pool.get_mut().unwrap_or_else(|poisoned| poisoned.into_inner());
        let dirty = pool.take_dirty();
        if dirty.is_empty() && !self.meta_dirty {
            return Ok(());
        }

        // Write-ahead: every page image reaches the log before any of them
        // reaches its home. Reverse these two loops and a crash between them
        // leaves a page nothing can reconstruct.
        for id in &dirty {
            let image = pool.image(*id)?;
            self.wal.log_page(*id, &image)?;
        }
        let meta_image = self.meta.encode(page_size);
        if self.meta_dirty {
            self.wal.log_page(META_PAGE, &meta_image)?;
        }
        self.wal.commit()?;

        for id in &dirty {
            pool.write_page(*id)?;
        }
        if self.meta_dirty {
            pool.write_raw(META_PAGE, &meta_image)?;
            self.meta_dirty = false;
        }
        self.metrics.commits += 1;
        Ok(())
    }

    /// Force everything committed so far onto the platter, then discard the log.
    ///
    /// This is a **checkpoint**: after it, the data file alone describes the
    /// store and the log has nothing left to say. The order is the same
    /// discipline as every other lab - make the durable copy durable *first*,
    /// discard the log second.
    ///
    /// `&self`, like every `sync` in the series. Nothing here mutates anything
    /// Rust owns: `sync_all` and `set_len` both take `&File`.
    pub fn sync(&self) -> io::Result<()> {
        self.pool().sync()?;
        self.wal.reset()
    }

    /// Rewrite the whole tree, packed to `fill_factor`, in one sequential pass.
    ///
    /// This is the B-tree's analogue of compaction, and the comparison is
    /// instructive. Lab 3 *had* to compact: without it, reads got slower
    /// forever. A B-tree never needs this to stay correct or fast for point
    /// reads - it needs it because deletes leave half-empty pages behind and
    /// nothing ever merges them ([`BTree::delete`]). Postgres takes the same
    /// position: it does not merge index pages, it offers `REINDEX`.
    ///
    /// The rebuild is atomic in the same way lab 3's manifest was: build beside
    /// the old file, fsync, `rename` over it, fsync the directory. A crash
    /// leaves either the old tree or the new one.
    pub fn rebuild(&mut self) -> io::Result<RebuildReport> {
        self.sync()?;
        let before_pages = self.meta.page_count;
        let before_bytes = self.disk_bytes()?;

        let tmp = self.dir.join("tree.rebuild");
        let mut builder = BulkLoader::new(&tmp, self.opts)?;
        self.for_each(|key, value| builder.push(key, value))?;
        let meta = builder.finish()?;

        std::fs::rename(&tmp, self.dir.join(DATA_NAME))?;
        sync_dir(&self.dir)?;

        // The pool describes a file that no longer exists. Not stale - gone.
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.dir.join(DATA_NAME))?;
        let mut pool = Pool::new(file, self.opts.page_size, self.opts.pool_pages);
        pool.clear();
        self.pool = Mutex::new(pool);
        self.meta = meta;
        self.meta_dirty = false;
        self.wal.reset()?;

        Ok(RebuildReport {
            pages_before: before_pages,
            pages_after: meta.page_count,
            bytes_before: before_bytes,
            bytes_after: self.disk_bytes()?,
            entries: meta.entries,
        })
    }
}

/// What a rebuild reclaimed.
#[derive(Clone, Copy, Debug)]
pub struct RebuildReport {
    pub pages_before: u64,
    pub pages_after: u64,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub entries: u64,
}

impl RebuildReport {
    pub fn reclaimed_ratio(&self) -> f64 {
        if self.bytes_before == 0 {
            0.0
        } else {
            1.0 - (self.bytes_after as f64 / self.bytes_before as f64)
        }
    }
}

impl KvStore for BTree {
    fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        let entry = 8 + key.len() + value.len();
        if entry > self.max_entry_bytes() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "entry of {entry} bytes exceeds {} - a B-tree entry must fit in half a page",
                    self.max_entry_bytes()
                ),
            ));
        }

        self.metrics.writes += 1;
        self.metrics.user_bytes += (key.len() + value.len()) as u64;

        let page_size = self.opts.page_size;
        let root = self.meta.root;
        // Disjoint field borrows: `pool` borrows `self.pool`, `meta` borrows
        // `self.meta`, and `metrics` borrows `self.metrics`. One `&mut self`
        // helper returning the pool would borrow all of it and none of this
        // would compile - see `decision.md` §12.
        let pool = self.pool.get_mut().unwrap_or_else(|poisoned| poisoned.into_inner());
        let meta = &mut self.meta;
        let metrics = &mut self.metrics;

        let (split, replaced) = insert(pool, meta, metrics, page_size, root, key, value)?;

        if let Some((separator, right)) = split {
            // The root split. This is the only way a B-tree gets taller, and it
            // grows from the top: every leaf stays exactly as far from the root
            // as every other leaf, which is what "balanced" means here.
            let new_root = Node::Internal(Internal {
                keys: vec![separator],
                children: vec![meta.root, right],
            });
            let id = allocate(pool, meta, new_root);
            meta.root = id;
            meta.height += 1;
            metrics.root_splits += 1;
        }
        if !replaced {
            meta.entries += 1;
        }
        self.meta_dirty = true;
        self.commit()
    }

    fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        // `&self`, and yet the pool underneath is mutated on every call. The
        // `Mutex` is what makes that sound, and serialising here is what it
        // costs.
        let mut pool = self.pool();
        pool.record_lookup();
        let mut page = self.meta.root;
        loop {
            let descend = match pool.node(page)? {
                Node::Leaf(leaf) => return Ok(leaf.get(key).map(<[u8]>::to_vec)),
                Node::Internal(internal) => internal.child_for(key),
            };
            page = descend;
        }
    }

    /// Remove the key. **No rebalancing** - see the note on `rebuild`.
    fn delete(&mut self, key: &[u8]) -> io::Result<()> {
        self.metrics.deletes += 1;
        let root = self.meta.root;
        let pool = self.pool.get_mut().unwrap_or_else(|poisoned| poisoned.into_inner());
        let meta = &mut self.meta;

        let mut page = root;
        let removed = loop {
            let descend = match pool.node(page)? {
                Node::Leaf(_) => break pool.node_mut(page)?.as_leaf_mut()?.remove(key),
                Node::Internal(internal) => internal.child_for(key),
            };
            page = descend;
        };

        if removed {
            meta.entries -= 1;
            self.meta_dirty = true;
        }
        // A delete that removed nothing still commits, and commits nothing: the
        // dirty set is empty, so `commit` returns immediately. Deleting an
        // absent key writes not one byte.
        self.commit()
    }
}

/// What a node hands its parent when it splits: the separator key, and the page
/// id of the new right-hand node.
type Split = Option<(Vec<u8>, PageId)>;

/// Insert into the subtree at `page`, splitting on the way back up.
///
/// A free function taking `&mut Pool` rather than a method on `BTree`, because
/// recursion through `&mut self` while the pool guard is alive does not compile -
/// and because the pieces it needs (pool, meta, metrics) are three disjoint
/// fields, which a method could not borrow separately.
fn insert(
    pool: &mut Pool,
    meta: &mut Meta,
    metrics: &mut Metrics,
    page_size: usize,
    page: PageId,
    key: &[u8],
    value: &[u8],
) -> io::Result<(Split, bool)> {
    // Decide where to go *before* recursing, so the borrow of the pool ends
    // here rather than spanning the recursive call.
    let child = match pool.node(page)? {
        Node::Leaf(_) => None,
        Node::Internal(internal) => Some(internal.child_for(key)),
    };

    let replaced = match child {
        None => pool.node_mut(page)?.as_leaf_mut()?.insert(key, value),
        Some(child) => {
            let (split, replaced) = insert(pool, meta, metrics, page_size, child, key, value)?;
            if let Some((separator, right)) = split {
                pool.node_mut(page)?.as_internal_mut()?.insert_separator(separator, right);
            }
            replaced
        }
    };

    // One check, both node types: did this node outgrow its page?
    if pool.node(page)?.encoded_len() > page_size {
        let (separator, right) = pool.node_mut(page)?.split();
        let right_id = allocate(pool, meta, right);

        // A leaf that split has a new right neighbour, and the chain has to
        // learn about it before anything walks it. The right half already
        // inherited the old `next` when it was created.
        if pool.node(page)?.is_leaf() {
            pool.node_mut(page)?.as_leaf_mut()?.next = right_id;
        }
        metrics.splits += 1;
        return Ok((Some((separator, right_id)), replaced));
    }
    Ok((None, replaced))
}

/// Hand out the next page id and put the node in the pool, dirty.
///
/// Pages are never freed. A B-tree that merges half-empty nodes needs a free
/// list and a lot of care about concurrent readers; this one leaves the space in
/// place and offers `rebuild`, which is the position Postgres takes on its
/// indexes too.
fn allocate(pool: &mut Pool, meta: &mut Meta, node: Node) -> PageId {
    let id = meta.page_count;
    meta.page_count += 1;
    pool.install(id, node);
    id
}

fn leftmost(pool: &mut Pool, root: PageId) -> io::Result<PageId> {
    let mut page = root;
    loop {
        match pool.node(page)? {
            Node::Leaf(_) => return Ok(page),
            Node::Internal(internal) => page = internal.children[0],
        }
    }
}

/// Recursively verify one subtree, returning how many leaves it holds.
fn check_subtree(
    pool: &mut Pool,
    page: PageId,
    low: Option<&[u8]>,
    high: Option<&[u8]>,
    depth: u32,
    height: u32,
) -> io::Result<u64> {
    let node = pool.node(page)?.clone();
    match node {
        Node::Leaf(leaf) => {
            // Every leaf at the same depth. This is the invariant that makes a
            // B-tree's read cost the same for every key.
            if depth != height {
                return Err(bad(&format!(
                    "leaf {page} is at depth {depth}, but the tree is {height} tall"
                )));
            }
            for pair in leaf.entries.windows(2) {
                if pair[0].0 >= pair[1].0 {
                    return Err(bad(&format!("leaf {page} is not sorted")));
                }
            }
            if let (Some(low), Some((first, _))) = (low, leaf.entries.first())
                && first.as_slice() < low
            {
                return Err(bad(&format!("leaf {page} holds a key below its separator")));
            }
            if let (Some(high), Some((last, _))) = (high, leaf.entries.last())
                && last.as_slice() >= high
            {
                return Err(bad(&format!("leaf {page} holds a key above its separator")));
            }
            Ok(1)
        }
        Node::Internal(internal) => {
            if internal.keys.len() + 1 != internal.children.len() {
                return Err(bad(&format!("internal {page} has a child count mismatch")));
            }
            for pair in internal.keys.windows(2) {
                if pair[0] >= pair[1] {
                    return Err(bad(&format!("internal {page} separators are not sorted")));
                }
            }
            let mut leaves = 0;
            for (i, child) in internal.children.iter().enumerate() {
                let child_low = if i == 0 { low } else { Some(internal.keys[i - 1].as_slice()) };
                let child_high =
                    if i == internal.keys.len() { high } else { Some(internal.keys[i].as_slice()) };
                leaves += check_subtree(pool, *child, child_low, child_high, depth + 1, height)?;
            }
            Ok(leaves)
        }
    }
}

/// Builds a fresh, densely packed tree from sorted input, bottom up.
///
/// Nothing here splits: input arrives in order, so each page is filled and
/// closed, and the level above is built from the pages the level below produced.
/// This is why a rebuild is so much cheaper than the inserts that built the tree
/// in the first place - and why bulk-loading an index is a separate code path in
/// every real database.
struct BulkLoader {
    file: std::fs::File,
    opts: Options,
    fill: usize,
    next_id: PageId,
    /// The leaf being filled, and the id it will be written to.
    leaf: Leaf,
    leaf_id: PageId,
    leaf_first: Option<Vec<u8>>,
    /// `(first key, page id)` for each finished page, per level. Level 0 is the
    /// leaves. This is the loader's whole memory cost: one entry per page.
    levels: Vec<Vec<(Vec<u8>, PageId)>>,
    entries: u64,
}

impl BulkLoader {
    fn new(path: &Path, opts: Options) -> io::Result<BulkLoader> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        Ok(BulkLoader {
            file,
            opts,
            fill: ((opts.page_size as f64) * opts.fill_factor) as usize,
            // Page 0 is meta, page 1 is the first leaf.
            next_id: 2,
            leaf: Leaf::default(),
            leaf_id: 1,
            leaf_first: None,
            levels: vec![Vec::new()],
            entries: 0,
        })
    }

    fn push(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        let entry = 8 + key.len() + value.len();
        if !self.leaf.entries.is_empty() && self.leaf.encoded_len() + entry > self.fill {
            let next = self.next_id;
            self.close_leaf(next)?;
        }
        if self.leaf.entries.is_empty() {
            self.leaf_first = Some(key.to_vec());
        }
        self.leaf.entries.push((key.to_vec(), value.to_vec()));
        self.entries += 1;
        Ok(())
    }

    /// Write the current leaf, pointing it at the leaf that will follow.
    fn close_leaf(&mut self, next: PageId) -> io::Result<()> {
        self.leaf.next = next;
        let image = Node::Leaf(std::mem::take(&mut self.leaf)).encode(self.opts.page_size)?;
        pool::pwrite_all(&self.file, &image, self.leaf_id * self.opts.page_size as u64)?;
        let first = self.leaf_first.take().unwrap_or_default();
        self.levels[0].push((first, self.leaf_id));
        self.leaf_id = if next == NO_PAGE { self.next_id } else { next };
        if next != NO_PAGE {
            self.next_id += 1;
        }
        Ok(())
    }

    fn finish(mut self) -> io::Result<Meta> {
        // The last leaf ends the chain.
        if !self.leaf.entries.is_empty() || self.levels[0].is_empty() {
            self.close_leaf(NO_PAGE)?;
        }

        let mut height = 1u32;
        let mut level = 0usize;
        // Fold each level into the one above until a single page is left: that
        // page is the root, and the number of folds is the height.
        while self.levels[level].len() > 1 {
            let mut parents: Vec<(Vec<u8>, PageId)> = Vec::new();
            let mut node = Internal::default();
            let mut first: Option<Vec<u8>> = None;

            let children = std::mem::take(&mut self.levels[level]);
            for (key, id) in children {
                let cost = 4 + key.len() + 8;
                if !node.children.is_empty() && node.encoded_len() + cost > self.fill {
                    let page = self.write_internal(std::mem::take(&mut node))?;
                    parents.push((first.take().unwrap_or_default(), page));
                }
                if node.children.is_empty() {
                    first = Some(key.clone());
                    node.children.push(id);
                } else {
                    // The first key of a child is the separator to its left.
                    node.keys.push(key);
                    node.children.push(id);
                }
            }
            if !node.children.is_empty() {
                let page = self.write_internal(node)?;
                parents.push((first.take().unwrap_or_default(), page));
            }

            self.levels.push(parents);
            level += 1;
            height += 1;
        }

        let root = self.levels[level].first().map(|(_, id)| *id).unwrap_or(1);
        let meta = Meta { root, page_count: self.next_id, height, entries: self.entries };
        pool::pwrite_all(&self.file, &meta.encode(self.opts.page_size), 0)?;
        self.file.sync_all()?;
        Ok(meta)
    }

    fn write_internal(&mut self, node: Internal) -> io::Result<PageId> {
        let id = self.next_id;
        self.next_id += 1;
        let image = Node::Internal(node).encode(self.opts.page_size)?;
        pool::pwrite_all(&self.file, &image, id * self.opts.page_size as u64)?;
        Ok(id)
    }
}

/// fsync a directory, so a rename inside it is durable. Same reasoning as lab 3.
fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_string())
}
