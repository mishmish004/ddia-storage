//! The on-disk table file (`.sst`) and the record format shared with the log.
//!
//! Lab 2's segment was a bare run of sorted records: the sparse index lived only
//! in RAM, so *opening* a segment meant reading every header and every key in it.
//! Open cost was proportional to the bytes on disk. An LSM that keeps a dozen
//! tables per level cannot pay that on every start.
//!
//! So the index moves into the file. A table is written once, in one pass, and
//! carries everything a reader needs to use it:
//!
//! ```text
//! | record | record | ... | record |   data:  sorted, ascending by key
//! | bloom filter bytes | k          |   filter: "definitely absent?" in RAM
//! | (klen | key | offset) * n       |   index:  one key per SPARSE_STRIDE
//! | footer (40 bytes, fixed)        |   footer: where the other three sections are
//! ```
//!
//! Opening reads the footer, then the index and the filter - a few kilobytes -
//! and never touches the data section. Open cost is now proportional to the
//! *number* of tables, not their size.
//!
//! # Record format
//!
//! ```text
//! | crc: u32 le | klen: u32 le | vlen: u32 le | key bytes | value bytes |
//! ```
//!
//! Labs 1 and 2 used the same layout without the CRC, and `vlen == u32::MAX`
//! still marks a tombstone. The CRC covers everything after itself, and it is
//! checked on every read - in a table and in the write-ahead log alike.

use crate::bloom::Bloom;
use crate::crc::{Crc32, crc32};
use std::cmp::Ordering;
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

/// One record as the engine passes it around: a key, and either a value or a
/// tombstone. The `Option` is the tombstone, and it travels with the record
/// everywhere - through the log, through the merge, into the memtable - because
/// "this key was deleted" is a fact that has to be stored, not an absence.
pub type Record = (Vec<u8>, Option<Vec<u8>>);

/// A value length of `u32::MAX` marks a deletion. A real value can never be this
/// long, so the length field doubles as the tombstone flag for free.
pub const TOMBSTONE: u32 = u32::MAX;

/// `crc | klen | vlen`.
const HEADER: u64 = 12;

/// One index entry per this many records. Bigger = less RAM, longer scans.
/// The scan is bounded by construction: an entry names where the *next* one
/// starts, so a lookup never reads past its own stride.
pub const SPARSE_STRIDE: usize = 16;

/// `data_len | bloom_len | index_len | entries | index_count | magic`.
const FOOTER: u64 = 40;

/// "LSM1" - a version marker, so a future format change is a clear error rather
/// than a confident misreading of someone else's bytes.
const MAGIC: u32 = 0x4C53_4D31;

// ---------------------------------------------------------------------------
// records
// ---------------------------------------------------------------------------

/// Append one record. Returns its length, so callers track offsets without a seek.
pub fn write_record(out: &mut impl Write, key: &[u8], value: Option<&[u8]>) -> io::Result<u64> {
    let key_length = key.len() as u32;
    let value_length = value.map_or(TOMBSTONE, |v| v.len() as u32);

    // The checksum covers the lengths as well as the payload. Checksumming only
    // the payload would leave the header - the part that tells a reader how many
    // bytes to trust - unprotected, which is the field you least want corrupted.
    let mut crc = Crc32::new();
    crc.update(&key_length.to_le_bytes());
    crc.update(&value_length.to_le_bytes());
    crc.update(key);
    if let Some(v) = value {
        crc.update(v);
    }

    out.write_all(&crc.finish().to_le_bytes())?;
    out.write_all(&key_length.to_le_bytes())?;
    out.write_all(&value_length.to_le_bytes())?;
    out.write_all(key)?;
    if let Some(v) = value {
        out.write_all(v)?;
    }

    Ok(HEADER + key_length as u64 + value.map_or(0, |v| v.len() as u64))
}

/// Read the record at `offset`, verifying its checksum.
///
/// `limit` is the end of the region the caller believes holds records. It is not
/// a nicety: without it, a corrupt header claiming a 4 GiB value would have us
/// allocate 4 GiB before discovering the file is 200 bytes long. Bounds first,
/// allocation second.
pub fn read_record_at(
    file: &File,
    offset: u64,
    limit: u64,
) -> io::Result<(Vec<u8>, Option<Vec<u8>>, u64)> {
    if offset + HEADER > limit {
        return Err(torn("record header runs past the end of the data"));
    }

    let mut header = [0u8; HEADER as usize];
    pread_exact(file, &mut header, offset)?;
    let stored_crc = u32::from_le_bytes(header[0..4].try_into().unwrap());
    let key_length = u32::from_le_bytes(header[4..8].try_into().unwrap());
    let value_length = u32::from_le_bytes(header[8..12].try_into().unwrap());

    let payload_length = key_length as u64
        + if value_length == TOMBSTONE { 0 } else { value_length as u64 };
    let record_length = HEADER + payload_length;
    if offset + record_length > limit {
        return Err(torn("record body runs past the end of the data"));
    }

    let mut payload = vec![0u8; payload_length as usize];
    pread_exact(file, &mut payload, offset + HEADER)?;

    // Verify before interpreting. A record that does not match its checksum is
    // not a record; handing its bytes back would be worse than returning nothing.
    let mut crc = Crc32::new();
    crc.update(&header[4..12]);
    crc.update(&payload);
    if crc.finish() != stored_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("checksum mismatch at offset {offset}"),
        ));
    }

    let key = payload[..key_length as usize].to_vec();
    let value = if value_length == TOMBSTONE {
        None
    } else {
        Some(payload[key_length as usize..].to_vec())
    };
    Ok((key, value, record_length))
}

fn torn(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, what.to_string())
}

// ---------------------------------------------------------------------------
// writing
// ---------------------------------------------------------------------------

/// Builds one table, streaming: records go straight out to disk as they arrive,
/// and the only things held in RAM are the sparse index and one 8-byte hash per
/// key for the Bloom filter.
///
/// This is the constraint that makes compaction cheap. Lab 2's `compact`
/// materialised the whole merged view in a `BTreeMap` first, so compacting a
/// store needed RAM proportional to the store. Nothing here grows with the value
/// bytes at all.
pub struct TableWriter {
    id: u64,
    path: PathBuf,
    dir: PathBuf,
    out: BufWriter<File>,
    offset: u64,
    count: u64,
    index: Vec<(Vec<u8>, u64)>,
    key_hashes: Vec<u64>,
    bits_per_key: usize,
    last_key: Option<Vec<u8>>,
    /// Length of the most recent record, so `finish` can name the last record's
    /// offset without seeking backwards through the file it just wrote.
    last_record_len: u64,
}

impl TableWriter {
    pub fn new(dir: &Path, id: u64, bits_per_key: usize) -> io::Result<Self> {
        let path = table_path(dir, id);
        let file = OpenOptions::new().write(true).create(true).truncate(true).open(&path)?;
        Ok(TableWriter {
            id,
            path,
            dir: dir.to_path_buf(),
            // Records are small and there are many of them; without buffering
            // this would be one `write` syscall per field.
            out: BufWriter::with_capacity(64 * 1024, file),
            offset: 0,
            count: 0,
            index: Vec::new(),
            key_hashes: Vec::new(),
            bits_per_key,
            last_key: None,
            last_record_len: 0,
        })
    }

    /// Append a record. Keys must arrive strictly ascending - both callers (a
    /// `BTreeMap` drain and a merge iterator) guarantee that, and the whole
    /// format depends on it.
    pub fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> io::Result<()> {
        debug_assert!(
            self.last_key.as_deref().is_none_or(|last| last < key),
            "table records must be written in ascending key order"
        );

        // The offset is recorded before the write, so the entry points at the
        // start of the record it names.
        if (self.count as usize).is_multiple_of(SPARSE_STRIDE) {
            self.index.push((key.to_vec(), self.offset));
        }
        self.key_hashes.push(crate::bloom::hash_key(key));

        self.last_record_len = write_record(&mut self.out, key, value)?;
        self.offset += self.last_record_len;
        self.count += 1;
        self.last_key = Some(key.to_vec());
        Ok(())
    }

    /// Data bytes written so far. Compaction watches this to decide when to cut
    /// the output into another file.
    pub fn data_bytes(&self) -> u64 {
        self.offset
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Seal the file and reopen it as a readable [`Table`].
    ///
    /// `None` means nothing was ever added - which happens for real during a
    /// bottom-level compaction whose every input was a tombstone. The empty file
    /// is removed rather than left to be adopted as a zero-record table.
    pub fn finish(mut self) -> io::Result<Option<Table>> {
        if self.count == 0 {
            drop(self.out);
            std::fs::remove_file(&self.path)?;
            return Ok(None);
        }

        // Force the final key into the index even if it is not on a stride
        // boundary, so `max_key` is exact rather than approximate. A range check
        // that is merely approximate would send readers into files that cannot
        // hold their key.
        if let Some(last) = self.last_key.clone()
            && self.index.last().map(|(k, _)| k != &last).unwrap_or(true)
        {
            // The offset of the final record: where we were before writing it.
            let last_offset = self.offset - self.last_record_len;
            self.index.push((last, last_offset));
        }

        let data_len = self.offset;

        let bloom = Bloom::build(&self.key_hashes, self.bits_per_key).encode();
        self.out.write_all(&bloom)?;

        let mut index_len = 0u64;
        for (key, offset) in &self.index {
            self.out.write_all(&(key.len() as u32).to_le_bytes())?;
            self.out.write_all(key)?;
            self.out.write_all(&offset.to_le_bytes())?;
            index_len += 4 + key.len() as u64 + 8;
        }

        let mut footer = Vec::with_capacity(FOOTER as usize);
        footer.extend_from_slice(&data_len.to_le_bytes());
        footer.extend_from_slice(&(bloom.len() as u64).to_le_bytes());
        footer.extend_from_slice(&index_len.to_le_bytes());
        footer.extend_from_slice(&self.count.to_le_bytes());
        footer.extend_from_slice(&(self.index.len() as u32).to_le_bytes());
        footer.extend_from_slice(&MAGIC.to_le_bytes());
        self.out.write_all(&footer)?;

        // Push the buffer through to the file, *then* to the platter. Skipping
        // the first step would fsync a file that is still missing its tail.
        self.out.flush()?;
        let file = self.out.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
        drop(file);

        // Reopen through the normal path, which parses the footer we just wrote.
        // Doing it this way means every table in the system - freshly built or
        // recovered from a previous run - went through exactly one code path.
        Table::open(&self.dir, self.id).map(Some)
    }
}

// ---------------------------------------------------------------------------
// reading
// ---------------------------------------------------------------------------

/// An immutable, sorted table file, open and indexed.
pub struct Table {
    id: u64,
    path: PathBuf,
    file: File,
    /// Where the data section ends and the filter begins. Every read is bounded
    /// by this, so a lookup can never wander into the index and mistake it for
    /// a record.
    data_len: u64,
    entries: u64,
    file_bytes: u64,
    /// `(key, offset)`, ascending. First entry is the minimum key; the last is
    /// the maximum, because the writer forces the final record in.
    index: Vec<(Vec<u8>, u64)>,
    bloom: Bloom,
    bloom_bytes: usize,
}

impl Table {
    pub fn open(dir: &Path, id: u64) -> io::Result<Table> {
        let path = table_path(dir, id);
        let file = OpenOptions::new().read(true).open(&path)?;
        let file_bytes = file.metadata()?.len();
        if file_bytes < FOOTER {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "table shorter than its footer"));
        }

        let mut footer = [0u8; FOOTER as usize];
        pread_exact(&file, &mut footer, file_bytes - FOOTER)?;
        let magic = u32::from_le_bytes(footer[36..40].try_into().unwrap());
        if magic != MAGIC {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "not an LSM1 table"));
        }
        let data_len = u64::from_le_bytes(footer[0..8].try_into().unwrap());
        let bloom_len = u64::from_le_bytes(footer[8..16].try_into().unwrap());
        let index_len = u64::from_le_bytes(footer[16..24].try_into().unwrap());
        let entries = u64::from_le_bytes(footer[24..32].try_into().unwrap());
        let index_count = u32::from_le_bytes(footer[32..36].try_into().unwrap()) as usize;

        // The four sections must account for exactly the file we have. If they
        // do not, something truncated or overwrote it, and guessing is worse
        // than refusing.
        if data_len + bloom_len + index_len + FOOTER != file_bytes {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "table sections do not add up"));
        }

        let mut bloom_bytes = vec![0u8; bloom_len as usize];
        pread_exact(&file, &mut bloom_bytes, data_len)?;
        let bloom_heap = bloom_bytes.len();
        let bloom = Bloom::decode(bloom_bytes);

        let mut raw_index = vec![0u8; index_len as usize];
        pread_exact(&file, &mut raw_index, data_len + bloom_len)?;

        let mut index = Vec::with_capacity(index_count);
        let mut cursor = 0usize;
        for _ in 0..index_count {
            if cursor + 4 > raw_index.len() {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated table index"));
            }
            let key_length =
                u32::from_le_bytes(raw_index[cursor..cursor + 4].try_into().unwrap()) as usize;
            cursor += 4;
            if cursor + key_length + 8 > raw_index.len() {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated table index"));
            }
            let key = raw_index[cursor..cursor + key_length].to_vec();
            cursor += key_length;
            let offset =
                u64::from_le_bytes(raw_index[cursor..cursor + 8].try_into().unwrap());
            cursor += 8;
            index.push((key, offset));
        }

        if index.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "table has no index entries"));
        }

        Ok(Table {
            id,
            path,
            file,
            data_len,
            entries,
            file_bytes,
            index,
            bloom,
            bloom_bytes: bloom_heap,
        })
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn entries(&self) -> u64 {
        self.entries
    }

    pub fn file_bytes(&self) -> u64 {
        self.file_bytes
    }

    pub fn min_key(&self) -> &[u8] {
        &self.index[0].0
    }

    pub fn max_key(&self) -> &[u8] {
        &self.index[self.index.len() - 1].0
    }

    /// RAM this table costs while open: the sparse index plus the filter.
    pub fn heap_bytes(&self) -> usize {
        let index: usize = self.index.iter().map(|(k, _)| k.len() + 8 + 24).sum();
        index + self.bloom.heap_bytes()
    }

    pub fn index_entries(&self) -> usize {
        self.index.len()
    }

    pub fn bloom_bytes(&self) -> usize {
        self.bloom_bytes
    }

    /// Could this table hold the key? Two free rejections before any I/O: the
    /// key range from the index, then the Bloom filter. Both live in RAM.
    pub fn may_contain(&self, key: &[u8]) -> bool {
        self.in_range(key) && self.bloom.may_contain(key)
    }

    pub fn in_range(&self, key: &[u8]) -> bool {
        self.min_key() <= key && key <= self.max_key()
    }

    pub fn bloom_may_contain(&self, key: &[u8]) -> bool {
        self.bloom.may_contain(key)
    }

    /// `None` - not in this table, keep looking in older ones.
    /// `Some(None)` - a tombstone: deleted, stop looking.
    /// `Some(Some(v))` - a live value, stop looking.
    ///
    /// Takes `&self` because the read is positional (`pread`). That is what lets
    /// N threads be inside one table at once.
    pub fn get(&self, key: &[u8]) -> io::Result<Option<Option<Vec<u8>>>> {
        // The greatest index entry whose key is <= the one we want. Index 0
        // means the key sorts before everything in the file.
        let slot = match self.index.partition_point(|(k, _)| k.as_slice() <= key) {
            0 => return Ok(None),
            i => i - 1,
        };

        let mut offset = self.index[slot].1;
        // The next entry bounds the scan. This is the difference between "scan
        // until you pass the key" and "scan at most SPARSE_STRIDE records": the
        // index tells us exactly where to give up.
        let end = self.index.get(slot + 1).map_or(self.data_len, |(_, o)| *o);

        while offset < end {
            let (found, value, record_length) = read_record_at(&self.file, offset, self.data_len)?;
            match found.as_slice().cmp(key) {
                Ordering::Equal => return Ok(Some(value)),
                // Records ascend, so once we are past the key it is not here.
                Ordering::Greater => return Ok(None),
                Ordering::Less => offset += record_length,
            }
        }
        Ok(None)
    }

    /// A cursor over every record, in key order. Used by compaction and by the
    /// operator-facing scans.
    pub fn iter(&self) -> TableIter<'_> {
        TableIter { file: &self.file, offset: 0, data_len: self.data_len }
    }

    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }
}

/// A sequential reader over one table's data section.
///
/// Holds exactly one record at a time - the property that makes a k-way merge
/// cost O(inputs) memory instead of O(bytes).
pub struct TableIter<'a> {
    file: &'a File,
    offset: u64,
    data_len: u64,
}

impl TableIter<'_> {
    pub fn next_record(&mut self) -> io::Result<Option<Record>> {
        if self.offset >= self.data_len {
            return Ok(None);
        }
        let (key, value, length) = read_record_at(self.file, self.offset, self.data_len)?;
        self.offset += length;
        Ok(Some((key, value)))
    }
}

pub fn table_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:010}.sst"))
}

/// Parse a table id back out of a file name, or `None` if this is not a table.
pub fn table_id(path: &Path) -> Option<u64> {
    if path.extension().and_then(|e| e.to_str()) != Some("sst") {
        return None;
    }
    path.file_stem().and_then(|s| s.to_str()).and_then(|s| s.parse().ok())
}

/// Positional read: fill `buf` from `offset`, leaving the file cursor untouched.
///
/// This is what lets every read path here take `&self`. A `Seek`+`Read` pair
/// would need `&mut`, and the cursor would be shared state that concurrent
/// readers yank out from under each other.
#[cfg(unix)]
pub fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
pub fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        match file.seek_read(&mut buf[done..], offset + done as u64) {
            Ok(0) => return Err(torn("file ended mid-record")),
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Checksum of a whole file's bytes - used by the manifest, which is small
/// enough to verify in one go.
pub fn checksum(bytes: &[u8]) -> u32 {
    crc32(bytes)
}
