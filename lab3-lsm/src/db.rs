//! A thin "database" wrapper around the raw LSM engine.
//!
//! Same split as labs 1 and 2: the engine knows about offsets, tables, levels
//! and bytes; this layer is what a *user* talks to. It remembers where the store
//! lives and reports the numbers an operator actually wants - which for a tree
//! means the shape of the levels and what the read path is costing, not just how
//! many bytes are on disk.

use crate::{CompactionReport, LevelInfo, Lsm, MetricsSnapshot, Options, WalSync};
use shared::KvStore;
use std::io;
use std::path::{Path, PathBuf};

pub struct Db {
    store: Lsm,
    path: PathBuf,
}

pub struct Stats {
    pub path: PathBuf,
    pub live_keys: usize,
    /// Records physically present, live or shadowed. Against `live_keys` this is
    /// the store's space amplification.
    pub records: u64,
    pub disk_bytes: u64,
    pub tables: usize,
    pub depth: usize,
    pub memtable: usize,
    pub memtable_bytes: usize,
    pub memtable_limit: usize,
    /// RAM the open tables cost: sparse indexes plus Bloom filters.
    pub index_bytes: usize,
    pub wal_bytes: u64,
    pub wal_sync: WalSync,
}

impl Db {
    /// Open (or create) a store directory with default options.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with(path, Options::default())
    }

    pub fn open_with(path: impl AsRef<Path>, options: Options) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let store = Lsm::with_options(&path, options)?;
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

    /// `&self`, so N readers can be inside this at once behind an `RwLock`.
    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.store.get(key)
    }

    /// Returns whether the key was actually live before the tombstone landed.
    ///
    /// Note what this costs: a read before the write, so a "delete" is really a
    /// get-then-append. An engine that did not have to report this could skip
    /// the read entirely - a tombstone is a blind write.
    pub fn delete(&mut self, key: &[u8]) -> io::Result<bool> {
        let existed = self.store.get(key)?.is_some();
        self.store.delete(key)?;
        Ok(existed)
    }

    pub fn keys(&self) -> io::Result<Vec<Vec<u8>>> {
        self.store.keys()
    }

    pub fn levels(&self) -> Vec<LevelInfo> {
        self.store.levels()
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        self.store.metrics().snapshot()
    }

    pub fn stats(&self) -> io::Result<Stats> {
        Ok(Stats {
            path: self.path.clone(),
            live_keys: self.store.key_count()?,
            records: self.store.record_count(),
            disk_bytes: self.store.disk_bytes(),
            tables: self.store.table_count(),
            depth: self.store.depth(),
            memtable: self.store.memtable_len(),
            memtable_bytes: self.store.memtable_bytes(),
            memtable_limit: self.store.options().memtable_bytes,
            index_bytes: self.store.index_bytes(),
            wal_bytes: self.store.wal_bytes()?,
            wal_sync: self.store.wal_sync(),
        })
    }

    /// `&self`, as since lab 2: the write-ahead log already holds the durable
    /// copy, so this is an fsync rather than a flush, and it can ride the read
    /// side of an `RwLock` without blocking a single reader.
    pub fn sync(&self) -> io::Result<()> {
        self.store.sync()
    }

    /// Roll the memtable into a new L0 table (and run whatever compactions that
    /// triggers, unless `auto_compact` is off).
    pub fn flush(&mut self) -> io::Result<()> {
        self.store.flush()
    }

    /// Flush, then run every compaction the tree currently wants.
    pub fn compact(&mut self) -> io::Result<Vec<CompactionReport>> {
        self.store.compact()
    }

    /// Collapse every level into one, dropping all tombstones.
    pub fn full_compact(&mut self) -> io::Result<CompactionReport> {
        self.store.full_compact()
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
