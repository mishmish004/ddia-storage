//! A thin "database" wrapper around the raw B-tree engine.
//!
//! Same split as labs 1-3: the engine knows about pages, splits and offsets;
//! this layer is what a *user* talks to. The numbers it reports are the ones
//! that are specific to an update-in-place engine - the height of the tree, how
//! full its pages are, and how well the buffer pool is doing, which is the
//! single most important operational number a B-tree has.

use crate::{BTree, Metrics, Options, RebuildReport, TreeShape, WalSync};
use shared::KvStore;
use std::io;
use std::path::{Path, PathBuf};

pub struct Db {
    store: BTree,
    path: PathBuf,
}

pub struct Stats {
    pub path: PathBuf,
    /// Exact, and free: the tree counts as it goes.
    pub live_keys: u64,
    pub height: u32,
    pub pages: u64,
    pub leaves: u64,
    pub internals: u64,
    /// Mean fraction of each page actually in use.
    pub fill: f64,
    pub page_size: usize,
    pub disk_bytes: u64,
    pub wal_bytes: u64,
    pub wal_sync: WalSync,
    /// Pages cached, and the ceiling on that.
    pub cached_pages: usize,
    pub pool_pages: usize,
    pub pool_bytes: usize,
    pub hit_rate: f64,
}

impl Db {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with(path, Options::default())
    }

    pub fn open_with(path: impl AsRef<Path>, options: Options) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let store = BTree::with_options(&path, options)?;
        Ok(Db { store, path })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn options(&self) -> &Options {
        self.store.options()
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.store.set(key, value)
    }

    /// `&self` - but note what that hides here. The buffer pool underneath is
    /// mutated by every read, so this serialises on the pool's mutex even when
    /// several threads hold the read side of the server's lock. Lab 3's `get`
    /// really did run in parallel; this one only *type-checks* as if it does.
    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.store.get(key)
    }

    /// Returns whether the key was actually there.
    ///
    /// Unlike lab 3, this costs nothing extra: the tree has to find the leaf
    /// anyway, and removing from it reports whether anything went. An LSM had to
    /// do a full read *before* the write to answer the same question.
    pub fn delete(&mut self, key: &[u8]) -> io::Result<bool> {
        let before = self.store.key_count();
        self.store.delete(key)?;
        Ok(self.store.key_count() != before)
    }

    pub fn keys(&self) -> io::Result<Vec<Vec<u8>>> {
        self.store.keys()
    }

    pub fn shape(&self) -> io::Result<TreeShape> {
        self.store.shape()
    }

    pub fn metrics(&self) -> Metrics {
        self.store.metrics()
    }

    pub fn check(&self) -> io::Result<()> {
        self.store.check_tree()
    }

    pub fn stats(&self) -> io::Result<Stats> {
        let shape = self.store.shape()?;
        let metrics = self.store.metrics();
        Ok(Stats {
            path: self.path.clone(),
            live_keys: self.store.key_count(),
            height: shape.height,
            pages: shape.pages,
            leaves: shape.leaves,
            internals: shape.internals,
            fill: shape.fill,
            page_size: self.store.options().page_size,
            disk_bytes: self.store.disk_bytes()?,
            wal_bytes: self.store.wal_bytes()?,
            wal_sync: self.store.wal_sync(),
            cached_pages: self.store.cached_pages(),
            pool_pages: self.store.options().pool_pages,
            pool_bytes: self.store.heap_bytes(),
            hit_rate: metrics.pool.hit_rate(),
        })
    }

    /// Checkpoint: fsync the data file, then discard the log.
    pub fn sync(&self) -> io::Result<()> {
        self.store.sync()
    }

    /// Rewrite the tree, packed. The B-tree's answer to compaction.
    pub fn rebuild(&mut self) -> io::Result<RebuildReport> {
        self.store.rebuild()
    }
}

/// Render arbitrary bytes for a human: UTF-8 if it is UTF-8, hex otherwise.
pub fn render(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(s) if s.chars().all(|c| !c.is_control()) => s.to_string(),
        _ => {
            let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            format!("0x{hex}")
        }
    }
}

/// Bytes, for an operator's eyes.
pub fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}
