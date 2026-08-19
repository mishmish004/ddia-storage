//! A thin "database" wrapper around the raw HashLog engine.
//!
//! The engine itself is deliberately dumb: it knows about offsets and bytes.
//! This layer is what a *user* talks to - it remembers where the log file lives
//! (so `compact` doesn't need the caller to hand the path back), and it reports
//! the numbers an operator actually wants to see.

use crate::HashLog;
use shared::KvStore;
use std::io;
use std::path::{Path, PathBuf};

pub struct Db {
    store: HashLog,
    path: PathBuf,
}

/// What a compaction actually bought us.
pub struct CompactReport {
    pub before: u64,
    pub after: u64,
}

impl CompactReport {
    /// Fraction of the file that was dead weight, 0.0..=1.0.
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
}

impl Db {
    /// Open (or create) a log at `path` and replay it into the in-memory index.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let store = HashLog::new(&path)?;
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

    pub fn keys(&self) -> Vec<Vec<u8>> {
        let mut keys = self.store.keys();
        keys.sort();
        keys
    }

    pub fn stats(&self) -> io::Result<Stats> {
        Ok(Stats {
            path: self.path.clone(),
            live_keys: self.store.key_count(),
            disk_bytes: self.store.disk_bytes()?,
        })
    }

    pub fn sync(&self) -> io::Result<()> {
        self.store.sync()
    }

    pub fn compact(&mut self) -> io::Result<CompactReport> {
        let before = self.store.disk_bytes()?;
        let path = self.path.clone();
        self.store.compact(&path)?;
        let after = self.store.disk_bytes()?;
        Ok(CompactReport { before, after })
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
