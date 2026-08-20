//! The write-ahead log, third time around - and this time it logs **pages**.
//!
//! Labs 2 and 3 logged records: "key K now has value V". That works because
//! those engines only ever *append*, so a crash can damage at most the tail, and
//! a damaged tail is a write that was never acknowledged.
//!
//! A B-tree overwrites pages in place, and a page write is **not atomic**. A
//! 4 KiB page may be several sectors; the drive may persist some and not others.
//! A crash in that window leaves a page that is half old and half new - the
//! *torn page* problem. Nothing in the page says which half is which, and no
//! record-level log can repair it, because the damage is not to the record that
//! was being written but to the ones that happened to share the page.
//!
//! So the log holds **full page images**: before a page is written in place, the
//! whole page as it should end up is appended here. Recovery replays those
//! images over the data file, and a torn page is simply overwritten with a
//! complete one. This is what Postgres calls full-page writes, and it is the
//! reason its WAL is so much bigger than the rows it protects.
//!
//! DDIA, Chapter 3, on B-trees: *"in order to make the database resilient to
//! crashes, it is common for B-tree implementations to include an additional
//! data structure on disk: a write-ahead log… every B-tree modification must be
//! written to it before it can be applied to the pages of the tree itself."*
//! That ordering is the whole contract, and `BTree::commit` is where it is kept.
//!
//! # Records
//!
//! ```text
//! | crc u32 | kind u8 | page id u64 | len u32 | payload |
//!
//!   kind 1  page image  - payload is one full page
//!   kind 2  commit      - no payload; everything logged before it is durable
//!                         as a unit
//! ```
//!
//! The commit record is what makes a multi-page change atomic. A split touches
//! three pages (the node, its new sibling, the parent) and possibly the meta
//! page; replaying two of the four would leave a tree that no invariant holds
//! for. Images are buffered during replay and applied **only** when a commit
//! record is reached, so a torn transaction applies nothing at all.

use crate::crc::{Crc32, crc32};
use crate::page::PageId;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const KIND_PAGE: u8 = 1;
const KIND_COMMIT: u8 = 2;
const HEADER: usize = 17;

/// How hard the log tries to be on the platter.
///
/// Same trade as labs 2 and 3, one level up: `EveryCommit` means a committed
/// write survives a power cut, `OnCheckpoint` means it survives a process crash
/// (the bytes are in the kernel's page cache) but not the loss of power.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum WalSync {
    /// fsync at every commit. Survives power loss; costs a disk round trip per
    /// write.
    EveryCommit,
    /// Hand the bytes to the kernel and move on.
    #[default]
    OnCheckpoint,
}

pub const WAL_NAME: &str = "wal.log";

pub struct Wal {
    file: File,
    path: PathBuf,
    sync: WalSync,
    /// Cumulative since this store was opened, and deliberately *not* reset by a
    /// checkpoint - it is the numerator of write amplification, which is the
    /// number `examples/pagecost.rs` is about.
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

    /// Bytes appended since the store was opened.
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Bytes the log occupies right now - which a checkpoint returns to zero.
    pub fn bytes(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    /// Log one page image. Must happen before the page is written in place.
    pub fn log_page(&mut self, id: PageId, image: &[u8]) -> io::Result<()> {
        self.write_record(KIND_PAGE, id, image)
    }

    /// Close the transaction. Everything logged since the last commit becomes
    /// replayable as a unit; nothing before this record is.
    pub fn commit(&mut self) -> io::Result<()> {
        self.write_record(KIND_COMMIT, 0, &[])?;
        if self.sync == WalSync::EveryCommit {
            self.file.sync_all()?;
        }
        Ok(())
    }

    fn write_record(&mut self, kind: u8, id: PageId, payload: &[u8]) -> io::Result<()> {
        let mut header = [0u8; HEADER - 4];
        header[0] = kind;
        header[1..9].copy_from_slice(&id.to_le_bytes());
        header[9..13].copy_from_slice(&(payload.len() as u32).to_le_bytes());

        let mut crc = Crc32::new();
        crc.update(&header);
        crc.update(payload);

        self.file.write_all(&crc.finish().to_le_bytes())?;
        self.file.write_all(&header)?;
        self.file.write_all(payload)?;
        self.written += (HEADER + payload.len()) as u64;
        Ok(())
    }

    /// Every page image belonging to a **committed** transaction, in log order.
    ///
    /// Images from a transaction with no commit record after it are dropped: the
    /// caller never learned that write succeeded, and applying half of a split
    /// would corrupt the tree in a way no later operation could detect.
    pub fn replay(&self) -> io::Result<Vec<(PageId, Vec<u8>)>> {
        let bytes = std::fs::read(&self.path)?;
        let mut committed: Vec<(PageId, Vec<u8>)> = Vec::new();
        let mut pending: Vec<(PageId, Vec<u8>)> = Vec::new();
        let mut at = 0usize;

        while at + HEADER <= bytes.len() {
            let stored_crc = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
            let kind = bytes[at + 4];
            let id = u64::from_le_bytes(bytes[at + 5..at + 13].try_into().unwrap());
            let len =
                u32::from_le_bytes(bytes[at + 13..at + 17].try_into().unwrap()) as usize;

            if at + HEADER + len > bytes.len() {
                break; // torn tail: the record is not all here
            }
            let payload = &bytes[at + HEADER..at + HEADER + len];
            if crc32(&[&bytes[at + 4..at + HEADER], payload].concat()) != stored_crc {
                break; // the bytes are present but not the ones we wrote
            }

            match kind {
                KIND_PAGE => pending.push((id, payload.to_vec())),
                // The commit record is the instant the transaction becomes real.
                KIND_COMMIT => committed.append(&mut pending),
                _ => break,
            }
            at += HEADER + len;
        }

        // `pending` is deliberately dropped: a transaction with no commit record
        // is one the caller never got an answer for.
        Ok(committed)
    }

    /// Discard the log. Only ever called once the data file it protects is
    /// durable - a checkpoint, in the textbook sense.
    ///
    /// `&self`, because `File::set_len` takes `&self`: truncating a file is not
    /// a mutation of anything Rust owns. That is what lets `BTree::sync` keep
    /// the `&self` signature the whole series has used, and ride the read side
    /// of the server's lock.
    pub fn reset(&self) -> io::Result<()> {
        self.file.set_len(0)?;
        self.file.sync_all()
    }

    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }
}
