//! A thin "database" wrapper around the raw SSTable engine.
//!
//! Same split as lab 1: the engine knows about offsets, segments and bytes; this
//! layer is what a *user* talks to. It remembers where the store lives and
//! reports the numbers an operator actually wants - including the two that are
//! specific to an LSM-shaped engine, segment count and memtable occupancy.

use crate::{DEFAULT_BUFFER_LIMIT, SSTable, WalSync};
use shared::KvStore;
use std::io;
use std::path::{Path, PathBuf};

pub struct Db {
    store: SSTable,
    path: PathBuf,
}

/// What a compaction actually bought us.
pub struct CompactReport {
    pub before: u64,
    pub after: u64,
    pub segments_before: usize,
}

impl CompactReport {
    /// Fraction of the segments that was dead weight, 0.0..=1.0.
    pub fn reclaimed_ratio(&self) -> f64 {
        if self.before == 0 {
            0.0
        } else {
            1.0 - (self.after as f64 / self.before as f64)
        }
    }
}

pub struct Stats {
    pub path: PathBuf,
    pub live_keys: usize,
    pub disk_bytes: u64,
    pub segments: usize,
    pub memtable: usize,
    pub buffer_limit: usize,
    /// Bytes of write-ahead log backing the current memtable.
    pub wal_bytes: u64,
    pub wal_sync: WalSync,
}

impl Db {
    /// Open (or create) a store directory, adopting any segments already there.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with_limit(path, DEFAULT_BUFFER_LIMIT)
    }

    /// As [`Db::open`], but sets the memtable flush threshold in entries.
    pub fn open_with_limit(path: impl AsRef<Path>, limit: usize) -> io::Result<Self> {
        Self::open_with(path, limit, WalSync::default())
    }

    /// As [`Db::open_with_limit`], but also chooses the WAL fsync policy.
    pub fn open_with(
        path: impl AsRef<Path>,
        limit: usize,
        wal_sync: WalSync,
    ) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let store = SSTable::with_sync(&path, limit, wal_sync)?;
        Ok(Db { store, path })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.store.set(key, value)
    }

    /// `&self`, so N readers can be inside this at once behind an RwLock.
    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.store.get(key)
    }

    /// Returns whether the key was actually live before the tombstone landed.
    pub fn delete(&mut self, key: &[u8]) -> io::Result<bool> {
        let existed = self.store.get(key)?.is_some();
        self.store.delete(key)?;
        Ok(existed)
    }

    pub fn keys(&self) -> io::Result<Vec<Vec<u8>>> {
        self.store.keys()
    }

    pub fn stats(&self) -> io::Result<Stats> {
        Ok(Stats {
            path: self.path.clone(),
            live_keys: self.store.key_count()?,
            disk_bytes: self.store.disk_bytes()?,
            segments: self.store.segment_count(),
            memtable: self.store.memtable_len(),
            buffer_limit: self.store.buffer_limit(),
            wal_bytes: self.store.wal_bytes()?,
            wal_sync: self.store.wal_sync(),
        })
    }

    /// `&self`, like lab 1's. The WAL already holds the durable copy, so making
    /// it stick is an fsync rather than a flush - which means this can ride the
    /// read side of an `RwLock` and not block concurrent readers.
    pub fn sync(&self) -> io::Result<()> {
        self.store.sync()
    }

    /// Roll the memtable into a segment without merging anything.
    pub fn flush(&mut self) -> io::Result<()> {
        self.store.flush()
    }

    pub fn compact(&mut self) -> io::Result<CompactReport> {
        let before = self.store.disk_bytes()?;
        let segments_before = self.store.segment_count();
        self.store.compact()?;
        let after = self.store.disk_bytes()?;
        Ok(CompactReport { before, after, segments_before })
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
