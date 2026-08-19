//! An SSTable / memtable engine: the second storage engine in the series.
//!
//! Lab 1 kept *every* live key in RAM and paid one seek per read. That ceiling is
//! RAM: the index grows with the key count, so the key set must fit in memory.
//! An SSTable trades that ceiling away by keeping its records **sorted by key**
//! on disk.
//!
//! Two moving parts:
//!
//!   * the **memtable** - a `BTreeMap` absorbing writes in memory, kept sorted
//!     for free by the map itself.
//!   * **segments** - once the memtable passes `buffer_limit` entries it is
//!     flushed to a new immutable, sorted, append-only file. Segments are never
//!     edited afterwards; they are only merged away by `compact`.
//!
//! Because a segment is sorted, we no longer need every key in RAM. We keep a
//! *sparse* index - one key in every `SPARSE_STRIDE` - and to find a key we
//! binary-search the sparse index for the closest key at or below it, then scan
//! forward a bounded number of records. That is the whole point of the design:
//! the in-memory index shrinks by a factor of `SPARSE_STRIDE`, and the cost is a
//! short sequential scan instead of a single direct seek.
//!
//! Reads consult the memtable first, then segments newest-to-oldest, and stop at
//! the first segment that mentions the key - including when what it finds is a
//! tombstone. Newer writes shadow older ones; stopping early is what makes that true.
//!
//! # The write-ahead log
//!
//! A memtable is RAM, and RAM does not survive a crash. So every write is first
//! appended to a **write-ahead log** (`wal.log`) and only then applied to the
//! memtable. The log is the durable record; the memtable is a fast index over it.
//!
//! On open we replay the WAL back into the memtable, so a store recovers exactly
//! the writes it acknowledged. On flush the memtable becomes a segment and the
//! WAL is reset - but only *after* the segment is fsynced, never before. Crash in
//! that window and replay simply rebuilds the memtable and flushes it again.
//!
//! What the WAL buys is not just safety: because the durable copy already exists
//! before `flush` runs, `sync` no longer has to push the memtable to disk. It is
//! back to `&self`, and so it can ride the read side of an `RwLock` again.

use shared::KvStore;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

pub mod db;

/// A value length of `u32::MAX` marks a deletion. Real values can never be this
/// long (a 4 GiB value would not fit the memtable anyway), so the length field
/// doubles as the tombstone flag and costs no extra bytes.
const TOMBSTONE: u32 = u32::MAX;

/// One sparse-index entry per this many records. Bigger = less RAM, longer scans.
const SPARSE_STRIDE: usize = 16;

/// Memtable entries before an automatic flush, when the caller does not say.
pub const DEFAULT_BUFFER_LIMIT: usize = 1024;

/// The write-ahead log, relative to the store directory.
const WAL_NAME: &str = "wal.log";

/// How hard the write-ahead log tries to be on the platter.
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

pub struct SSTable {
    dir: PathBuf,
    /// The memtable. `None` as the value is a tombstone that must shadow older
    /// segments, which is why this is not simply `BTreeMap<Vec<u8>, Vec<u8>>`.
    buffer: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    buffer_limit: usize,
    /// Oldest first, newest last. Reads walk this backwards.
    segments: Vec<Segment>,
    /// The durable copy of everything currently in `buffer`.
    wal: File,
    wal_path: PathBuf,
    wal_sync: WalSync,
}

struct Segment {
    id: usize,
    path: PathBuf,
    file: File,
    /// `(key, offset)` every `SPARSE_STRIDE` records, ascending by key.
    sparse: Vec<(Vec<u8>, u64)>,
    len: u64,
}

impl SSTable {
    /// Open (or create) a store in `dir`, adopting any segments already there.
    ///
    /// `limit` is the memtable size, in entries, that triggers a flush.
    pub fn new(dir: &Path, limit: usize) -> io::Result<Self> {
        Self::with_sync(dir, limit, WalSync::default())
    }

    /// As [`SSTable::new`], but chooses how aggressively the WAL is fsynced.
    pub fn with_sync(dir: &Path, limit: usize, wal_sync: WalSync) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;

        // Recover: adopt the segments a previous run left behind, in id order.
        // Without this the store would restart at id 1 and write straight over
        // (or worse, into) the previous run's segment.
        let mut ids: Vec<usize> = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) != Some("seg") {
                continue;
            }
            if let Some(id) = path.file_stem().and_then(|s| s.to_str()).and_then(|s| s.parse().ok())
            {
                ids.push(id);
            }
        }
        ids.sort_unstable();

        let mut segments = Vec::with_capacity(ids.len());
        for id in ids {
            segments.push(Segment::open(dir, id)?);
        }

        let wal_path = dir.join(WAL_NAME);
        let wal = OpenOptions::new().read(true).append(true).create(true).open(&wal_path)?;

        let mut store = SSTable {
            dir: dir.to_path_buf(),
            buffer: BTreeMap::new(),
            // A limit of 0 would flush a fresh single-entry segment on every
            // write; clamp it so the store is always usable.
            buffer_limit: limit.max(1),
            segments,
            wal,
            wal_path,
            wal_sync,
        };
        // Rebuild the memtable from the log the previous run left behind. This
        // is the step that makes an unflushed write survive a crash.
        store.replay_wal()?;
        Ok(store)
    }

    /// Open with [`DEFAULT_BUFFER_LIMIT`].
    pub fn open(dir: &Path) -> io::Result<Self> {
        Self::new(dir, DEFAULT_BUFFER_LIMIT)
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Entries sitting in the memtable, not yet on disk.
    pub fn memtable_len(&self) -> usize {
        self.buffer.len()
    }

    pub fn buffer_limit(&self) -> usize {
        self.buffer_limit
    }

    pub fn wal_sync(&self) -> WalSync {
        self.wal_sync
    }

    /// Where the write-ahead log lives. Exposed so tests can corrupt it on purpose.
    pub fn wal_path(&self) -> &Path {
        &self.wal_path
    }

    /// Bytes of write-ahead log backing the current memtable.
    pub fn wal_bytes(&self) -> io::Result<u64> {
        Ok(self.wal.metadata()?.len())
    }

    /// Bytes the segments occupy right now - shadowed records and tombstones included.
    pub fn disk_bytes(&self) -> io::Result<u64> {
        let mut total = 0;
        for segment in &self.segments {
            total += segment.file.metadata()?.len();
        }
        Ok(total)
    }

    /// Force everything acknowledged so far onto the platter.
    ///
    /// Takes `&self`, like lab 1's. Before the WAL existed this had to flush the
    /// memtable first - a mutation - so it needed the write lock. Now the durable
    /// copy is already in the log, and making it stick is just an fsync. That is
    /// the WAL paying for itself a second time: readers no longer block on it.
    pub fn sync(&self) -> io::Result<()> {
        self.wal.sync_all()?;
        for segment in &self.segments {
            segment.file.sync_all()?;
        }
        Ok(())
    }

    /// Force the memtable to disk as a new segment, whatever its size.
    ///
    /// This is a space optimisation, not a durability one - the WAL already holds
    /// these records. What it buys is the right to *discard* the WAL, which is why
    /// the reset below must come strictly after the segment is fsynced.
    pub fn flush(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }

        let id = self.next_id();
        let path = segment_path(&self.dir, id);
        let mut out = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;

        let mut sparse = Vec::new();
        let mut offset = 0u64;
        for (i, (key, maybe_value)) in self.buffer.iter().enumerate() {
            // Record the offset *before* writing, so the entry points at the
            // start of the record it names.
            if i.is_multiple_of(SPARSE_STRIDE) {
                sparse.push((key.clone(), offset));
            }
            offset += write_record(&mut out, key, maybe_value.as_deref())?;
        }

        // Durability barrier. Until this returns, the WAL is the only durable
        // copy of these records - so it may not be discarded before this line.
        out.sync_all()?;

        self.segments.push(Segment { id, path, file: out, sparse, len: offset });
        self.buffer.clear();

        // Now the segment is the durable copy and the log has done its job.
        // A crash between the fsync above and this reset just means replay
        // rebuilds a memtable we already flushed, and flushes it again - a
        // duplicate segment with identical contents, shadowed correctly by id.
        // Wasted space, never a wrong answer.
        self.reset_wal()?;
        Ok(())
    }

    /// Merge every segment into one, dropping tombstones and shadowed values.
    ///
    /// Dropping tombstones is only sound because this is a *full* compaction. A
    /// partial merge that discarded a tombstone could let an older segment's
    /// value for that key come back from the dead.
    pub fn compact(&mut self) -> io::Result<()> {
        self.flush()?;
        if self.segments.is_empty() {
            return Ok(());
        }

        // Materialising the merged view costs memory proportional to the live
        // key set. A real LSM streams a k-way merge across segment iterators
        // instead, never holding more than one record per segment - that is
        // lab 3's problem.
        let view = self.live_view()?;

        let id = self.next_id();
        let path = segment_path(&self.dir, id);
        let mut out = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;

        let mut sparse = Vec::new();
        let mut offset = 0u64;
        for (i, (key, value)) in view.iter().filter(|(_, v)| v.is_some()).enumerate() {
            if i.is_multiple_of(SPARSE_STRIDE) {
                sparse.push((key.clone(), offset));
            }
            offset += write_record(&mut out, key, value.as_deref())?;
        }
        out.sync_all()?;

        // Order matters: the merged segment is durable before any old file is
        // unlinked. A crash in between leaves the old segments in place, and
        // since the merged one carries a higher id it still shadows them - the
        // reader sees the right answer either way, just with wasted space.
        let stale: Vec<PathBuf> = self.segments.iter().map(|s| s.path.clone()).collect();
        self.segments = vec![Segment { id, path, file: out, sparse, len: offset }];
        for path in stale {
            std::fs::remove_file(path)?;
        }
        Ok(())
    }

    /// Live keys, sorted. Scans every segment, so this is an operator tool, not
    /// a hot path.
    pub fn keys(&self) -> io::Result<Vec<Vec<u8>>> {
        Ok(self
            .live_view()?
            .into_iter()
            .filter_map(|(k, v)| v.map(|_| k))
            .collect())
    }

    pub fn key_count(&self) -> io::Result<usize> {
        Ok(self.live_view()?.values().filter(|v| v.is_some()).count())
    }

    /// Fold every segment oldest-to-newest, then the memtable, so later writes
    /// overwrite earlier ones. Tombstones are kept as `None` - callers decide
    /// whether an absent key matters to them.
    fn live_view(&self) -> io::Result<BTreeMap<Vec<u8>, Option<Vec<u8>>>> {
        let mut view = BTreeMap::new();
        for segment in &self.segments {
            let mut offset = 0u64;
            while offset < segment.len {
                let (key, value, record_len) = read_record_at(&segment.file, offset)?;
                view.insert(key, value);
                offset += record_len;
            }
        }
        for (key, value) in &self.buffer {
            view.insert(key.clone(), value.clone());
        }
        Ok(view)
    }

    fn next_id(&self) -> usize {
        self.segments.last().map_or(1, |s| s.id + 1)
    }

    /// Append one record to the log, ahead of touching the memtable.
    ///
    /// "Write-ahead" is the whole contract: the durable record exists before the
    /// in-memory one does, so there is no instant at which we have acknowledged a
    /// write that the log does not describe.
    fn append_wal(&mut self, key: &[u8], value: Option<&[u8]>) -> io::Result<()> {
        write_record(&mut self.wal, key, value)?;
        if self.wal_sync == WalSync::EveryWrite {
            self.wal.sync_all()?;
        }
        Ok(())
    }

    /// Truncate the log. Only safe once its records live somewhere else durable.
    fn reset_wal(&mut self) -> io::Result<()> {
        self.wal.set_len(0)?;
        // The truncation itself has to reach the disk, or a crash could resurrect
        // the old bytes and replay records that were already flushed.
        self.wal.sync_all()
    }

    /// Rebuild the memtable from the log, tolerating a torn tail.
    ///
    /// A crash can land mid-`write_all`, leaving a partial record at the end of
    /// the file. That is expected, not corruption: the write was never
    /// acknowledged, so dropping it is correct. We replay up to the last record
    /// that is entirely present and truncate the remainder, which also stops the
    /// fragment from being mistaken for a real record later.
    ///
    /// This catches a *short* tail, which is the failure a torn append actually
    /// produces. It cannot catch a tail whose bytes are garbage but plausibly
    /// sized - only a per-record checksum can do that. See the README.
    fn replay_wal(&mut self) -> io::Result<()> {
        let len = self.wal.metadata()?.len();
        let mut offset = 0u64;

        while offset < len {
            match read_record_at(&self.wal, offset) {
                Ok((key, value, record_len)) if offset + record_len <= len => {
                    self.buffer.insert(key, value);
                    offset += record_len;
                }
                // Either the read ran off the end of the file or the header
                // claims more bytes than are there. Either way the tail is torn.
                _ => break,
            }
        }

        if offset < len {
            self.wal.set_len(offset)?;
            self.wal.sync_all()?;
        }
        Ok(())
    }

    fn maybe_flush(&mut self) -> io::Result<()> {
        if self.buffer.len() >= self.buffer_limit {
            self.flush()?;
        }
        Ok(())
    }
}

impl Segment {
    /// Adopt an existing segment file, rebuilding its sparse index by scanning.
    ///
    /// The scan reads headers and keys but skips over value bytes, and retains
    /// only every `SPARSE_STRIDE`-th key - so opening a segment costs one
    /// sequential pass but leaves RAM sparse, which is the property lab 1 lacked.
    fn open(dir: &Path, id: usize) -> io::Result<Self> {
        let path = segment_path(dir, id);
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        let len = file.metadata()?.len();

        let mut sparse = Vec::new();
        let mut offset = 0u64;
        let mut i = 0usize;
        while offset < len {
            let (key, record_len) = read_key_at(&file, offset)?;
            if i.is_multiple_of(SPARSE_STRIDE) {
                sparse.push((key, offset));
            }
            offset += record_len;
            i += 1;
        }

        Ok(Segment { id, path, file, sparse, len })
    }

    /// `None` - this segment does not mention the key at all, keep looking.
    /// `Some(None)` - a tombstone: the key is deleted, stop looking.
    /// `Some(Some(v))` - a live value, stop looking.
    fn get(&self, key: &[u8]) -> io::Result<Option<Option<Vec<u8>>>> {
        // Greatest sparse entry whose key is <= the one we want. Index 0 means
        // the target sorts before every key in this segment.
        let mut offset = match self.sparse.partition_point(|(k, _)| k.as_slice() <= key) {
            0 => return Ok(None),
            i => self.sparse[i - 1].1,
        };

        while offset < self.len {
            let (found, value, record_len) = read_record_at(&self.file, offset)?;
            match found.as_slice().cmp(key) {
                Ordering::Equal => return Ok(Some(value)),
                // Records ascend, so once we are past the key it is not here.
                // This is the bound that keeps the scan short.
                Ordering::Greater => return Ok(None),
                Ordering::Less => offset += record_len,
            }
        }
        Ok(None)
    }
}

impl KvStore for SSTable {
    fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        // Log first, then memtable. If this errors we have not modified the
        // memtable, so the store still matches the log.
        self.append_wal(key, Some(value))?;
        self.buffer.insert(key.to_vec(), Some(value.to_vec()));
        self.maybe_flush()
    }

    fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        // The memtable is the newest writer, so it wins outright. A tombstone
        // here returns `None` immediately rather than falling through to the
        // segments - otherwise a delete would un-delete an older value.
        if let Some(hit) = self.buffer.get(key) {
            return Ok(hit.clone());
        }
        for segment in self.segments.iter().rev() {
            if let Some(found) = segment.get(key)? {
                return Ok(found);
            }
        }
        Ok(None)
    }

    fn delete(&mut self, key: &[u8]) -> io::Result<()> {
        // A delete is a write, so it is logged like one. We cannot edit an
        // immutable segment, so we record the intent and let the read path and
        // compaction honour it.
        self.append_wal(key, None)?;
        self.buffer.insert(key.to_vec(), None);
        self.maybe_flush()
    }
}

fn segment_path(dir: &Path, id: usize) -> PathBuf {
    dir.join(format!("{id:06}.seg"))
}

/// Layout: `klen: u32 | vlen: u32 (or TOMBSTONE) | key | value`, little-endian.
/// Returns the bytes written so the caller can track offsets without a seek.
fn write_record(out: &mut File, key: &[u8], value: Option<&[u8]>) -> io::Result<u64> {
    out.write_all(&(key.len() as u32).to_le_bytes())?;
    match value {
        Some(v) => {
            out.write_all(&(v.len() as u32).to_le_bytes())?;
            out.write_all(key)?;
            out.write_all(v)?;
            Ok(8 + key.len() as u64 + v.len() as u64)
        }
        None => {
            out.write_all(&TOMBSTONE.to_le_bytes())?;
            out.write_all(key)?;
            Ok(8 + key.len() as u64)
        }
    }
}

/// Read just the header and key, and compute the record length - the value bytes
/// are never touched. Used when scanning past records we do not want.
fn read_key_at(file: &File, offset: u64) -> io::Result<(Vec<u8>, u64)> {
    let mut header = [0u8; 8];
    pread_exact(file, &mut header, offset)?;
    let key_length = u32::from_le_bytes(header[0..4].try_into().unwrap());
    let value_length = u32::from_le_bytes(header[4..8].try_into().unwrap());

    let mut key = vec![0u8; key_length as usize];
    pread_exact(file, &mut key, offset + 8)?;

    let record_len = if value_length == TOMBSTONE {
        8 + key_length as u64
    } else {
        8 + key_length as u64 + value_length as u64
    };
    Ok((key, record_len))
}

/// Full record: key, value (`None` for a tombstone), and the record's length.
fn read_record_at(file: &File, offset: u64) -> io::Result<(Vec<u8>, Option<Vec<u8>>, u64)> {
    let mut header = [0u8; 8];
    pread_exact(file, &mut header, offset)?;
    let key_length = u32::from_le_bytes(header[0..4].try_into().unwrap());
    let value_length = u32::from_le_bytes(header[4..8].try_into().unwrap());

    let mut key = vec![0u8; key_length as usize];
    pread_exact(file, &mut key, offset + 8)?;

    if value_length == TOMBSTONE {
        return Ok((key, None, 8 + key_length as u64));
    }
    let mut value = vec![0u8; value_length as usize];
    pread_exact(file, &mut value, offset + 8 + key_length as u64)?;
    Ok((key, Some(value), 8 + key_length as u64 + value_length as u64))
}

/// Positional read: fill `buf` from `offset`, leaving the file cursor untouched.
///
/// This is what lets `get` take `&self`. A `Seek`+`Read` pair would need `&mut`,
/// and the cursor would be shared state that concurrent readers yank out from
/// under each other.
#[cfg(unix)]
fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        match file.seek_read(&mut buf[done..], offset + done as u64) {
            Ok(0) => {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "segment ended mid-record"));
            }
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
