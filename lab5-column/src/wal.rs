//! The write-ahead log - row-oriented, in a column store, on purpose.
//!
//! Every write is appended here before it reaches the in-memory buffer, exactly
//! as in labs 2 and 3: the log is the durable record, the buffer is a fast index
//! over it, and a flush may discard the log only once the segment it produced is
//! fsynced.
//!
//! What is worth noticing is the shape. A segment is columnar; the log is
//! **rows**, one record per write, each holding a whole row's values end to end.
//! That is not an inconsistency, it is the same reasoning that produced the
//! columns. A log is written once and read once, sequentially, in full, on
//! recovery - and for that access pattern rows are exactly right. Columns pay
//! off when a small part of the data is read many times, which is the segments'
//! job. Layout follows access, and the two have different access.
//!
//! ```text
//! | crc u32 | klen u32 | vlen u32 (or TOMBSTONE) | key | encoded row |
//! ```
//!
//! The same record format as lab 3, with the row encoding from `schema.rs` in
//! the value slot.

use crate::crc::{Crc32, crc32};
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const TOMBSTONE: u32 = u32::MAX;
const HEADER: u64 = 12;

pub const WAL_NAME: &str = "wal.log";

/// How hard the log tries to be on the platter. Same trade as every lab since 2.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum WalSync {
    /// fsync on every write. Survives power loss; costs a disk round trip.
    EveryWrite,
    /// Hand the bytes to the kernel and move on. Survives a process crash, not a
    /// power cut.
    #[default]
    OnFlush,
}

pub struct Wal {
    file: File,
    path: PathBuf,
    sync: WalSync,
    written: u64,
}

impl Wal {
    pub fn open(dir: &Path, sync: WalSync) -> io::Result<Wal> {
        let path = dir.join(WAL_NAME);
        let file = OpenOptions::new().read(true).append(true).create(true).open(&path)?;
        Ok(Wal { file, path, sync, written: 0 })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn sync_policy(&self) -> WalSync {
        self.sync
    }

    pub fn written(&self) -> u64 {
        self.written
    }

    pub fn bytes(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    pub fn append(&mut self, key: &[u8], row: Option<&[u8]>) -> io::Result<()> {
        let key_length = key.len() as u32;
        let row_length = row.map_or(TOMBSTONE, |r| r.len() as u32);

        let mut crc = Crc32::new();
        crc.update(&key_length.to_le_bytes());
        crc.update(&row_length.to_le_bytes());
        crc.update(key);
        if let Some(row) = row {
            crc.update(row);
        }

        self.file.write_all(&crc.finish().to_le_bytes())?;
        self.file.write_all(&key_length.to_le_bytes())?;
        self.file.write_all(&row_length.to_le_bytes())?;
        self.file.write_all(key)?;
        if let Some(row) = row {
            self.file.write_all(row)?;
        }
        self.written += HEADER + key.len() as u64 + row.map_or(0, <[u8]>::len) as u64;

        if self.sync == WalSync::EveryWrite {
            self.file.sync_all()?;
        }
        Ok(())
    }

    /// Replay every intact record, in order, truncating anything torn.
    ///
    /// Order matters as much as content: the same key may appear many times and
    /// the last one is the truth.
    #[allow(clippy::type_complexity)]
    pub fn replay(&mut self) -> io::Result<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
        let bytes = std::fs::read(&self.path)?;
        let mut records = Vec::new();
        let mut at = 0usize;

        while at + HEADER as usize <= bytes.len() {
            let stored_crc = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
            let key_length =
                u32::from_le_bytes(bytes[at + 4..at + 8].try_into().unwrap()) as usize;
            let row_length = u32::from_le_bytes(bytes[at + 8..at + 12].try_into().unwrap());
            let payload_length =
                key_length + if row_length == TOMBSTONE { 0 } else { row_length as usize };

            let start = at + HEADER as usize;
            if start + payload_length > bytes.len() {
                break; // torn tail: the record is not all here
            }
            if crc32(&bytes[at + 4..start + payload_length]) != stored_crc {
                break; // present, but not the bytes we wrote
            }

            let key = bytes[start..start + key_length].to_vec();
            let row = if row_length == TOMBSTONE {
                None
            } else {
                Some(bytes[start + key_length..start + payload_length].to_vec())
            };
            records.push((key, row));
            at = start + payload_length;
        }

        if at < bytes.len() {
            self.file.set_len(at as u64)?;
            self.file.sync_all()?;
        }
        Ok(records)
    }

    /// Discard the log. Only ever called once its records are durable elsewhere.
    pub fn reset(&mut self) -> io::Result<()> {
        self.file.set_len(0)?;
        self.file.sync_all()
    }

    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }
}
