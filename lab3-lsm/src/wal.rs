//! The write-ahead log, carried over from lab 2 and given a checksum.
//!
//! The contract is unchanged and is the whole point: a write is appended to the
//! log *before* it is applied to the memtable, so there is no instant at which
//! the store has acknowledged a write the log does not describe. On open the log
//! is replayed back into the memtable; on flush, once the table file is fsynced
//! and the manifest names it, the log is reset.
//!
//! What changed is replay. Lab 2 could detect a *short* tail - a header claiming
//! more bytes than the file holds - and no more. Records here carry a CRC, so a
//! tail that is the right length but the wrong bytes is caught too, which is the
//! failure a torn sector or a half-flushed page actually produces. In both cases
//! the answer is the same: stop, truncate, and keep everything before it. The
//! torn write was never acknowledged, so dropping it is correct - and truncating
//! it means it cannot be mistaken for a record on the next open.

use crate::table::{Record, read_record_at, write_record};
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

/// How hard the log tries to be on the platter.
///
/// The distinction is what you are defending against. Without an fsync the
/// records are already out of this process and in the kernel's page cache, so a
/// **process** crash - a panic, a kill, a segfault - loses nothing. Only a
/// **power** cut or a kernel panic can still take them. `EveryWrite` closes that
/// last gap and pays a real disk round trip per write to do it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum WalSync {
    /// fsync the log on every write. Survives power loss. Costs a disk round trip.
    EveryWrite,
    /// Hand the bytes to the kernel and move on. Survives a process crash, not a
    /// power cut. This is the default, and it is what most engines ship with.
    #[default]
    OnFlush,
}

pub const WAL_NAME: &str = "wal.log";

pub struct Wal {
    file: File,
    path: PathBuf,
    sync: WalSync,
}

impl Wal {
    pub fn open(dir: &Path, sync: WalSync) -> io::Result<Wal> {
        let path = dir.join(WAL_NAME);
        let file = OpenOptions::new().read(true).append(true).create(true).open(&path)?;
        Ok(Wal { file, path, sync })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn sync_policy(&self) -> WalSync {
        self.sync
    }

    pub fn bytes(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    /// Append one record. Under `EveryWrite` this returns only once the platter
    /// has it; under `OnFlush` only once the kernel has it.
    pub fn append(&mut self, key: &[u8], value: Option<&[u8]>) -> io::Result<()> {
        write_record(&mut self.file, key, value)?;
        if self.sync == WalSync::EveryWrite {
            self.file.sync_all()?;
        }
        Ok(())
    }

    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }

    /// Replay every intact record, in order, and truncate anything torn.
    ///
    /// Order matters as much as content: the same key may appear many times, and
    /// the last one is the truth. Returning a `Vec` rather than a map keeps that
    /// decision with the caller, whose memtable already knows how to apply
    /// writes in order.
    pub fn replay(&mut self) -> io::Result<Vec<Record>> {
        let len = self.file.metadata()?.len();
        let mut records = Vec::new();
        let mut offset = 0u64;

        while offset < len {
            match read_record_at(&self.file, offset, len) {
                Ok((key, value, record_length)) => {
                    records.push((key, value));
                    offset += record_length;
                }
                // A short tail, or a tail whose checksum does not match. Either
                // way this record and everything after it never happened.
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData
                    ) =>
                {
                    break;
                }
                Err(e) => return Err(e),
            }
        }

        if offset < len {
            self.file.set_len(offset)?;
            self.file.sync_all()?;
        }
        Ok(records)
    }

    /// Truncate the log. Only ever called once its records are durable elsewhere.
    pub fn reset(&mut self) -> io::Result<()> {
        self.file.set_len(0)?;
        // The truncation itself has to reach the disk, or a crash could resurrect
        // the old bytes and replay records that have already been flushed.
        self.file.sync_all()
    }
}
