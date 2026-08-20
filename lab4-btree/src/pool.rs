//! The buffer pool: pages cached in RAM, and the reason this lab's lock story
//! is the opposite of lab 3's.
//!
//! Lab 3's read path touched no shared mutable state at all. Every read was a
//! `pread` into a fresh buffer, so `get` took `&self`, and any number of threads
//! could be inside the tables at once behind an `RwLock`.
//!
//! A B-tree cannot work that way, and the reason is the tree itself. A lookup
//! walks root -> internal -> ... -> leaf, and the root is on the path of *every*
//! read. Fetching it from disk each time would be absurd, so it lives in a
//! cache - and a cache **mutates when you read it**: it records the hit, it
//! promotes the entry, and on a miss it loads a page and evicts another. The
//! read path is now a writer.
//!
//! So the pool sits behind a `Mutex` ([`crate::BTree`]), and reads serialise on
//! it. That is a real cost, honestly taken: `decision.md` §11 says what a
//! production engine does instead (per-page latches, acquired hand over hand
//! down the tree) and why that is a bigger change than it looks.
//!
//! Two rules govern eviction, and both matter:
//!
//!   * **dirty pages are never evicted.** A dirty page's only copy of the
//!     change is here in RAM until the transaction commits; evicting it would
//!     discard a write the caller believes happened.
//!   * **the page just touched is never evicted**, so a descent cannot lose the
//!     node it is standing on, however small the pool is.
//!
//! Together they mean the pool can exceed its nominal capacity, but only by the
//! pages one operation has dirtied - which is bounded by the height of the tree
//! plus the pages one split touches.

use crate::page::{Node, PageId};
use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::io;

struct Frame {
    node: Node,
    dirty: bool,
    /// Logical clock value of the last touch. LRU without a linked list: at this
    /// scale a scan of the frames is cheaper than maintaining one.
    used: u64,
}

/// What the pool has been doing. Kept here rather than in atomics because every
/// path that touches them already holds the pool's lock - which is exactly the
/// difference from lab 3, where the read path held nothing and the counters had
/// to be `AtomicU64`.
#[derive(Clone, Copy, Debug, Default)]
pub struct PoolStats {
    /// Lookups that walked the tree. Counted here, rather than in `BTree`,
    /// because `get` takes `&self` and cannot touch a plain field - but it does
    /// already hold this mutex, so the counter rides a lock that was being paid
    /// for anyway. Lab 3 had no lock on its read path and needed an `AtomicU64`
    /// for exactly this.
    pub lookups: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    /// Pages actually read from the file.
    pub page_reads: u64,
    /// Pages actually written to the file.
    pub page_writes: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
}

impl PoolStats {
    pub fn hit_rate(&self) -> f64 {
        let total = self.hits + self.misses;
        if total == 0 { 0.0 } else { self.hits as f64 / total as f64 }
    }
}

pub struct Pool {
    file: File,
    page_size: usize,
    capacity: usize,
    frames: HashMap<PageId, Frame>,
    /// Pages changed since the last commit. The transaction's write set.
    dirty: BTreeSet<PageId>,
    clock: u64,
    stats: PoolStats,
}

impl Pool {
    pub fn new(file: File, page_size: usize, capacity: usize) -> Pool {
        Pool {
            file,
            page_size,
            // A pool of one page cannot hold a parent and a child at the same
            // time, which every descent needs. Clamp rather than deadlock on a
            // silly configuration.
            capacity: capacity.max(4),
            frames: HashMap::new(),
            dirty: BTreeSet::new(),
            clock: 0,
            stats: PoolStats::default(),
        }
    }

    pub fn stats(&self) -> PoolStats {
        self.stats
    }

    /// Count one tree traversal. See [`PoolStats::lookups`].
    pub fn record_lookup(&mut self) {
        self.stats.lookups += 1;
    }

    pub fn cached_pages(&self) -> usize {
        self.frames.len()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn page_size(&self) -> usize {
        self.page_size
    }

    pub fn dirty_pages(&self) -> usize {
        self.dirty.len()
    }

    /// Bytes the cached pages occupy - the pool's share of the memory budget.
    pub fn heap_bytes(&self) -> usize {
        self.frames.len() * self.page_size
    }

    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    /// Borrow a page for reading, loading it if it is not cached.
    ///
    /// `&mut self` even though this is the read path: a cache hit is a
    /// mutation. This signature is the whole argument of the module docs.
    pub fn node(&mut self, id: PageId) -> io::Result<&Node> {
        self.fetch(id)?;
        Ok(&self.frames[&id].node)
    }

    /// Borrow a page for writing. Marks it dirty, which both keeps it out of the
    /// eviction candidates and puts it in the next commit's write set.
    pub fn node_mut(&mut self, id: PageId) -> io::Result<&mut Node> {
        self.fetch(id)?;
        self.dirty.insert(id);
        let frame = self.frames.get_mut(&id).expect("just fetched");
        frame.dirty = true;
        Ok(&mut frame.node)
    }

    /// Install a freshly created page. No disk read: the page does not exist on
    /// disk yet, and reading it would either fail or return zeroes.
    ///
    /// This evicts too, and it has to. A run of splits allocates pages without
    /// ever missing the cache, so a pool that only evicted on a miss would grow
    /// without bound - the cache would silently become "every page ever
    /// touched", which is exactly the thing a buffer pool exists to prevent.
    pub fn install(&mut self, id: PageId, node: Node) {
        let used = self.tick();
        self.frames.insert(id, Frame { node, dirty: true, used });
        self.dirty.insert(id);
        self.evict(id);
    }

    fn fetch(&mut self, id: PageId) -> io::Result<()> {
        if self.frames.contains_key(&id) {
            self.stats.hits += 1;
            let used = self.tick();
            self.frames.get_mut(&id).expect("checked").used = used;
            return Ok(());
        }

        self.stats.misses += 1;
        let node = self.read_page(id)?;
        let used = self.tick();
        self.frames.insert(id, Frame { node, dirty: false, used });
        // Evict *after* inserting, exempting the page we came for, so a descent
        // can never lose the node it is standing on.
        self.evict(id);
        Ok(())
    }

    fn read_page(&mut self, id: PageId) -> io::Result<Node> {
        let mut page = vec![0u8; self.page_size];
        pread_exact(&self.file, &mut page, id * self.page_size as u64)?;
        self.stats.page_reads += 1;
        self.stats.bytes_read += self.page_size as u64;
        Node::decode(&page)
    }

    /// Drop the least recently used clean page until we are back at capacity.
    fn evict(&mut self, exempt: PageId) {
        while self.frames.len() > self.capacity {
            let victim = self
                .frames
                .iter()
                .filter(|(id, frame)| **id != exempt && !frame.dirty)
                .min_by_key(|(_, frame)| frame.used)
                .map(|(id, _)| *id);

            // Everything left is dirty or exempt. Growing past capacity is the
            // right answer: the alternative is losing an uncommitted write.
            let Some(victim) = victim else { break };
            self.frames.remove(&victim);
            self.stats.evictions += 1;
        }
    }

    /// The page image a node would encode to - what the write-ahead log records.
    pub fn image(&self, id: PageId) -> io::Result<Vec<u8>> {
        let frame = self
            .frames
            .get(&id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "page not cached"))?;
        frame.node.encode(self.page_size)
    }

    /// The set of pages changed since the last commit, cleared as it is handed
    /// over. The caller now owns the obligation to write them.
    pub fn take_dirty(&mut self) -> Vec<PageId> {
        let dirty: Vec<PageId> = self.dirty.iter().copied().collect();
        self.dirty.clear();
        for id in &dirty {
            if let Some(frame) = self.frames.get_mut(id) {
                frame.dirty = false;
            }
        }
        dirty
    }

    /// Write a cached page into the file, in place.
    ///
    /// "In place" is the whole point and the whole hazard: this overwrites the
    /// only copy. If the machine dies halfway through, the page is neither the
    /// old one nor the new one, and no amount of re-reading it will say which
    /// bytes are which. That is what the write-ahead log's full page images are
    /// for.
    pub fn write_page(&mut self, id: PageId) -> io::Result<()> {
        let image = self.image(id)?;
        self.write_raw(id, &image)
    }

    pub fn write_raw(&mut self, id: PageId, image: &[u8]) -> io::Result<()> {
        pwrite_all(&self.file, image, id * self.page_size as u64)?;
        self.stats.page_writes += 1;
        self.stats.bytes_written += image.len() as u64;
        Ok(())
    }

    /// Force the data file to the platter. `&self`: an fsync mutates nothing we
    /// own, so this can ride the read side of a lock.
    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }

    pub fn file_bytes(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    /// Forget every cached page. Used after the file underneath has been
    /// replaced wholesale, which is the one time a cache is not merely stale but
    /// describing a file that no longer exists.
    pub fn clear(&mut self) {
        self.frames.clear();
        self.dirty.clear();
    }
}

/// Positional read, so the file cursor is never shared state.
#[cfg(unix)]
pub fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(unix)]
pub fn pwrite_all(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, offset)
}

#[cfg(windows)]
pub fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        match file.seek_read(&mut buf[done..], offset + done as u64) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "file ended mid-page",
                ));
            }
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(windows)]
pub fn pwrite_all(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        match file.seek_write(&buf[done..], offset + done as u64) {
            Ok(0) => return Err(io::Error::other("wrote zero bytes")),
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

impl Pool {
    /// The data file, for the one caller that needs to read a page the pool does
    /// not cache: the meta page, which is not a node.
    pub fn file_ref(&self) -> &File {
        &self.file
    }
}
