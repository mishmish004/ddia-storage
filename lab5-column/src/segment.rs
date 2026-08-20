//! The segment file: one row group, stored **column by column**.
//!
//! This is the whole idea, in one file layout. Labs 1-4 stored records or rows:
//! everything about one key, contiguous. A query that wanted one field still
//! read all of them, because the disk does not do fields, it does blocks.
//!
//! DDIA: *"the idea behind column-oriented storage is simple: don't store all
//! the values from one row together, but store all the values from each column
//! together instead. If each column is stored in a separate file, a query only
//! needs to read and parse those columns that are used in that query, which can
//! save a lot of work."*
//!
//! ```text
//! | key block            |  every key, sorted, plain: this is the row order
//! | deleted bitmap       |  one bit per row
//! | column 0 block       |  encoded independently - see `encoding.rs`
//! | column 1 block       |
//! | ...                  |
//! | directory            |  per column: where it is, how it is encoded, and
//! |                      |  what is known about it without reading it
//! | footer (72 bytes)    |
//! ```
//!
//! # The directory is the interesting part
//!
//! Everything a query needs to *avoid* reading a column lives in the directory,
//! which is loaded once when the segment is opened:
//!
//!   * the **zone map** - min and max - so `temp > 40` can dismiss a segment
//!     whose maximum is 21 without reading a byte of it;
//!   * the **dictionary**, for low-cardinality columns, so `city = 'cairo'` can
//!     be answered *exactly* - not probabilistically, as lab 3's Bloom filter
//!     answered it - by looking for `cairo` among a few hundred distinct values;
//!   * the **materialized aggregate** - count, sum, min, max - so
//!     `sum(temp)` over a whole segment needs no column data at all. DDIA
//!     describes this as a data cube or materialized aggregate; here it is free,
//!     because the writer computed it while it had the column in its hands.
//!
//! # Keys
//!
//! Keys get their own plain, sorted block plus a sparse index in the directory -
//! one key every [`KEY_STRIDE`] rows, exactly as lab 2 and lab 3 indexed their
//! segments. A point lookup binary-searches the sparse index and scans a bounded
//! window; it does not decode the key column.
//!
//! That sparse index is also a zone map for keys, which is what makes a point
//! lookup skip most segments outright.

use crate::crc::crc32;
use crate::encoding::{ColumnBlock, ColumnSummary, Compare, Encoding};
use crate::schema::{ColumnKind, Row, Schema, Value, bad, kind_from_tag, kind_tag};
use std::cmp::Ordering;
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

/// One sparse key-index entry per this many rows.
pub const KEY_STRIDE: usize = 32;

/// A dictionary is kept in the directory (and so in RAM) only if it is this
/// small. Past it, the memory stops being worth the segment skipping.
const MAX_RESIDENT_DICTIONARY: usize = 256;

const MAGIC: u32 = 0x434F_4C31; // "COL1"
const VERSION: u32 = 1;
const FOOTER: u64 = 76;

/// What the directory records about one column.
pub struct ColumnMeta {
    pub kind: ColumnKind,
    pub encoding: Encoding,
    pub offset: u64,
    pub len: u64,
    pub checksum: u32,
    pub summary: ColumnSummary,
    /// Present for a dictionary-encoded column small enough to keep resident.
    pub dictionary: Option<Vec<Value>>,
}

impl ColumnMeta {
    /// Could this column hold a row equal to `value`? Zone map, then dictionary.
    pub fn may_contain(&self, value: &Value) -> bool {
        if let (Some(min), Some(max)) = (&self.summary.min, &self.summary.max)
            && (value < min || value > max)
        {
            return false;
        }
        match &self.dictionary {
            Some(dictionary) => dictionary.iter().any(|candidate| candidate == value),
            None => true,
        }
    }

    pub fn may_satisfy(&self, op: Compare, value: &Value) -> bool {
        let (Some(min), Some(max)) = (&self.summary.min, &self.summary.max) else {
            return true;
        };
        match op {
            Compare::Eq => self.may_contain(value),
            Compare::Ne => true,
            Compare::Lt => min < value,
            Compare::Le => min <= value,
            Compare::Gt => max > value,
            Compare::Ge => max >= value,
        }
    }
}

pub struct Segment {
    id: u64,
    path: PathBuf,
    file: File,
    rows: usize,
    file_bytes: u64,
    key_offset: u64,
    key_len: u64,
    key_checksum: u32,
    /// `(key, byte offset, row)` every `KEY_STRIDE` rows, plus the last row.
    sparse: Vec<(Vec<u8>, u64, usize)>,
    /// One bit per row. Loaded at open: it is `rows / 8` bytes and every read
    /// path needs it.
    deleted: Vec<u8>,
    columns: Vec<ColumnMeta>,
}

impl Segment {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn file_bytes(&self) -> u64 {
        self.file_bytes
    }

    pub fn column_meta(&self, index: usize) -> &ColumnMeta {
        &self.columns[index]
    }

    pub fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }

    /// Bytes of RAM this segment costs while open: the sparse index, the deleted
    /// bitmap, and any resident dictionaries.
    pub fn heap_bytes(&self) -> usize {
        let sparse: usize = self.sparse.iter().map(|(k, _, _)| k.len() + 40).sum();
        let dictionaries: usize = self
            .columns
            .iter()
            .filter_map(|c| c.dictionary.as_ref())
            .map(|d| d.iter().map(value_size).sum::<usize>())
            .sum();
        sparse + self.deleted.len() + dictionaries
    }

    pub fn is_deleted(&self, row: usize) -> bool {
        self.deleted.get(row / 8).is_some_and(|byte| byte & (1 << (row % 8)) != 0)
    }

    pub fn deleted_rows(&self) -> usize {
        (0..self.rows).filter(|row| self.is_deleted(*row)).count()
    }

    pub fn min_key(&self) -> &[u8] {
        &self.sparse[0].0
    }

    pub fn max_key(&self) -> &[u8] {
        &self.sparse[self.sparse.len() - 1].0
    }

    /// Could this segment hold `key`? The sparse index's ends are a zone map.
    pub fn in_key_range(&self, key: &[u8]) -> bool {
        !self.sparse.is_empty() && self.min_key() <= key && key <= self.max_key()
    }

    /// Find a key's row, without decoding the key column.
    ///
    /// Binary search the sparse index, then scan a bounded window of the key
    /// block. The same trick as lab 2 and lab 3, applied to one column.
    pub fn find(&self, key: &[u8], read_bytes: &mut u64) -> io::Result<Option<usize>> {
        if !self.in_key_range(key) {
            return Ok(None);
        }
        let slot = match self.sparse.partition_point(|(k, _, _)| k.as_slice() <= key) {
            0 => return Ok(None),
            i => i - 1,
        };
        let (_, start, first_row) = &self.sparse[slot];
        let end = self
            .sparse
            .get(slot + 1)
            .map(|(_, offset, _)| *offset)
            .unwrap_or(self.key_len);

        let mut window = vec![0u8; (end - start) as usize];
        pread_exact(&self.file, &mut window, self.key_offset + start)?;
        *read_bytes += window.len() as u64;

        let mut at = 0usize;
        let mut row = *first_row;
        while at + 4 <= window.len() {
            let len = u32::from_le_bytes(window[at..at + 4].try_into().unwrap()) as usize;
            at += 4;
            if at + len > window.len() {
                break;
            }
            match window[at..at + len].cmp(key) {
                Ordering::Equal => return Ok(Some(row)),
                // Keys ascend, so once we are past it, it is not here.
                Ordering::Greater => return Ok(None),
                Ordering::Less => {}
            }
            at += len;
            row += 1;
        }
        Ok(None)
    }

    /// Every key in the segment, in row order. Used to work out which segment
    /// owns which key before anything reads a data column.
    pub fn keys(&self, read_bytes: &mut u64) -> io::Result<Vec<Vec<u8>>> {
        let mut block = vec![0u8; self.key_len as usize];
        pread_exact(&self.file, &mut block, self.key_offset)?;
        *read_bytes += block.len() as u64;

        // The key block decides which row each key names, so corruption here
        // does not damage one value - it misaligns every column against the
        // keys. Checked whenever the block is read in full; a point lookup's
        // bounded window is not covered, which `decision.md` §18 spells out.
        if crc32(&block) != self.key_checksum {
            return Err(bad(&format!("checksum mismatch in the key block of segment {}", self.id)));
        }

        let mut keys = Vec::with_capacity(self.rows);
        let mut at = 0usize;
        for _ in 0..self.rows {
            if at + 4 > block.len() {
                return Err(bad("key block ended early"));
            }
            let len = u32::from_le_bytes(block[at..at + 4].try_into().unwrap()) as usize;
            at += 4;
            if at + len > block.len() {
                return Err(bad("key ran past the end of the key block"));
            }
            keys.push(block[at..at + len].to_vec());
            at += len;
        }
        Ok(keys)
    }

    /// Read and decode one column. **This is the only expensive read there is**,
    /// and the entire design exists to call it as few times as possible.
    pub fn column(&self, index: usize, read_bytes: &mut u64) -> io::Result<Vec<Value>> {
        let meta = &self.columns[index];
        let mut block = vec![0u8; meta.len as usize];
        pread_exact(&self.file, &mut block, meta.offset)?;
        *read_bytes += block.len() as u64;

        // Verify before decoding. A flipped bit inside a run length does not
        // fail to decode - it produces a column of the wrong length, silently
        // shifting every row against every other column.
        if crc32(&block) != meta.checksum {
            return Err(bad(&format!(
                "checksum mismatch in column {index} of segment {}",
                self.id
            )));
        }
        ColumnBlock::decode(&block, meta.kind)
    }

    pub fn open(dir: &Path, id: u64, schema: &Schema) -> io::Result<Segment> {
        let path = segment_path(dir, id);
        let file = OpenOptions::new().read(true).open(&path)?;
        let file_bytes = file.metadata()?.len();
        if file_bytes < FOOTER {
            return Err(bad("segment is shorter than its footer"));
        }

        let mut footer = [0u8; FOOTER as usize];
        pread_exact(&file, &mut footer, file_bytes - FOOTER)?;
        if u32::from_le_bytes(footer[0..4].try_into().unwrap()) != MAGIC {
            return Err(bad("not a COL1 segment"));
        }
        if u32::from_le_bytes(footer[4..8].try_into().unwrap()) != VERSION {
            return Err(bad("unsupported segment version"));
        }
        if crc32(&footer[0..72]) != u32::from_le_bytes(footer[72..76].try_into().unwrap()) {
            return Err(bad("segment footer checksum mismatch"));
        }

        let rows = u64::from_le_bytes(footer[8..16].try_into().unwrap()) as usize;
        let column_count = u32::from_le_bytes(footer[16..20].try_into().unwrap()) as usize;
        let key_offset = u64::from_le_bytes(footer[20..28].try_into().unwrap());
        let key_len = u64::from_le_bytes(footer[28..36].try_into().unwrap());
        let deleted_offset = u64::from_le_bytes(footer[36..44].try_into().unwrap());
        let deleted_len = u64::from_le_bytes(footer[44..52].try_into().unwrap());
        let directory_offset = u64::from_le_bytes(footer[52..60].try_into().unwrap());
        let directory_len = u64::from_le_bytes(footer[60..68].try_into().unwrap());
        let key_checksum = u32::from_le_bytes(footer[68..72].try_into().unwrap());

        if column_count != schema.len() {
            return Err(bad(&format!(
                "segment has {column_count} columns, the schema has {}",
                schema.len()
            )));
        }

        let mut deleted = vec![0u8; deleted_len as usize];
        pread_exact(&file, &mut deleted, deleted_offset)?;

        let mut directory = vec![0u8; directory_len as usize];
        pread_exact(&file, &mut directory, directory_offset)?;
        let (sparse, columns) = decode_directory(&directory, column_count)?;

        for (index, meta) in columns.iter().enumerate() {
            if meta.kind != schema.kind(index) {
                return Err(bad(&format!(
                    "column {index} is {} on disk, {} in the schema",
                    meta.kind.name(),
                    schema.kind(index).name()
                )));
            }
        }

        Ok(Segment {
            id,
            path,
            file,
            rows,
            file_bytes,
            key_offset,
            key_len,
            key_checksum,
            sparse,
            deleted,
            columns,
        })
    }

    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }
}

/// Write one row group out as a segment.
///
/// Takes the whole row group at once, because a column cannot be written until
/// every value in it is known - which is the fundamental awkwardness of columnar
/// storage and the reason writes are buffered in rows first. DDIA is explicit
/// about the workaround: *"all writes first go to an in-memory store… when
/// enough writes have accumulated they are merged with the column files on disk
/// and written to new files in bulk."* That is exactly `flush`.
pub fn write_segment(
    dir: &Path,
    id: u64,
    schema: &Schema,
    rows: &[(Vec<u8>, Option<Row>)],
) -> io::Result<Segment> {
    let path = segment_path(dir, id);
    let file = OpenOptions::new().write(true).create(true).truncate(true).open(&path)?;
    let mut out = BufWriter::with_capacity(64 * 1024, file);
    let mut at = 0u64;

    // Keys first: plain, sorted, with a sparse index built as we go.
    let key_offset = at;
    let mut sparse: Vec<(Vec<u8>, u64, usize)> = Vec::new();
    let mut key_block = Vec::new();
    for (row, (key, _)) in rows.iter().enumerate() {
        if row.is_multiple_of(KEY_STRIDE) {
            sparse.push((key.clone(), at - key_offset, row));
        }
        key_block.extend_from_slice(&(key.len() as u32).to_le_bytes());
        key_block.extend_from_slice(key);
        at += 4 + key.len() as u64;
    }
    let key_checksum = crc32(&key_block);
    out.write_all(&key_block)?;
    // Force the last key in, so `max_key` is exact rather than approximate.
    if let Some((last, _)) = rows.last()
        && sparse.last().map(|(k, _, _)| k != last).unwrap_or(true)
    {
        let (offset, row) = last_key_position(rows);
        sparse.push((last.clone(), offset, row));
    }
    let key_len = at - key_offset;

    // The deleted bitmap. A tombstone here is a row that exists, in order, with
    // its keys still indexed - it just does not count. Keeping the row means the
    // delete can shadow an older segment, exactly as lab 3's tombstones did.
    let deleted_offset = at;
    let mut deleted = vec![0u8; rows.len().div_ceil(8)];
    for (row, (_, value)) in rows.iter().enumerate() {
        if value.is_none() {
            deleted[row / 8] |= 1 << (row % 8);
        }
    }
    out.write_all(&deleted)?;
    at += deleted.len() as u64;

    // Now transpose: for each column, gather its value from every row, encode
    // the lot, and write it as one block.
    let mut columns = Vec::with_capacity(schema.len());
    for (index, column) in schema.columns.iter().enumerate() {
        let values: Vec<Value> = rows
            .iter()
            .map(|(_, row)| match row {
                Some(row) => row[index].clone(),
                // A deleted row still occupies a slot in every column, so that
                // row N means the same thing in all of them.
                None => Value::Null,
            })
            .collect();

        let block = ColumnBlock::encode(&values, column.kind)?;
        let dictionary = block
            .dictionary
            .as_ref()
            .filter(|d| d.len() <= MAX_RESIDENT_DICTIONARY)
            .cloned();

        out.write_all(block.bytes())?;
        columns.push(ColumnMeta {
            kind: column.kind,
            encoding: block.encoding,
            offset: at,
            len: block.len() as u64,
            checksum: block.checksum(),
            summary: block.summary.clone(),
            dictionary,
        });
        at += block.len() as u64;
    }

    let directory_offset = at;
    let directory = encode_directory(&sparse, &columns);
    out.write_all(&directory)?;

    let mut footer = Vec::with_capacity(FOOTER as usize);
    footer.extend_from_slice(&MAGIC.to_le_bytes());
    footer.extend_from_slice(&VERSION.to_le_bytes());
    footer.extend_from_slice(&(rows.len() as u64).to_le_bytes());
    footer.extend_from_slice(&(schema.len() as u32).to_le_bytes());
    footer.extend_from_slice(&key_offset.to_le_bytes());
    footer.extend_from_slice(&key_len.to_le_bytes());
    footer.extend_from_slice(&deleted_offset.to_le_bytes());
    footer.extend_from_slice(&(deleted.len() as u64).to_le_bytes());
    footer.extend_from_slice(&directory_offset.to_le_bytes());
    footer.extend_from_slice(&(directory.len() as u64).to_le_bytes());
    footer.extend_from_slice(&key_checksum.to_le_bytes());
    let checksum = crc32(&footer);
    footer.extend_from_slice(&checksum.to_le_bytes());
    out.write_all(&footer)?;

    // Push the buffer to the file, then the file to the platter, in that order.
    out.flush()?;
    let file = out.into_inner().map_err(|e| e.into_error())?;
    file.sync_all()?;
    drop(file);

    // Reopen through the normal path, so every segment in the system - fresh or
    // recovered - went through exactly one parser.
    Segment::open(dir, id, schema)
}

fn last_key_position(rows: &[(Vec<u8>, Option<Row>)]) -> (u64, usize) {
    let mut offset = 0u64;
    for (_, (key, _)) in rows.iter().enumerate().take(rows.len() - 1) {
        offset += 4 + key.len() as u64;
    }
    (offset, rows.len() - 1)
}

fn encode_directory(sparse: &[(Vec<u8>, u64, usize)], columns: &[ColumnMeta]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(sparse.len() as u32).to_le_bytes());
    for (key, offset, row) in sparse {
        out.extend_from_slice(&(key.len() as u32).to_le_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(&offset.to_le_bytes());
        out.extend_from_slice(&(*row as u64).to_le_bytes());
    }

    for meta in columns {
        out.push(kind_tag(meta.kind));
        out.push(encoding_tag(meta.encoding));
        out.extend_from_slice(&meta.offset.to_le_bytes());
        out.extend_from_slice(&meta.len.to_le_bytes());
        out.extend_from_slice(&meta.checksum.to_le_bytes());
        out.extend_from_slice(&meta.summary.present.to_le_bytes());
        out.extend_from_slice(&meta.summary.sum.to_le_bytes());
        write_optional(&mut out, meta.summary.min.as_ref(), meta.kind);
        write_optional(&mut out, meta.summary.max.as_ref(), meta.kind);
        match &meta.dictionary {
            Some(dictionary) => {
                out.extend_from_slice(&(dictionary.len() as u32).to_le_bytes());
                for value in dictionary {
                    write_optional(&mut out, Some(value), meta.kind);
                }
            }
            None => out.extend_from_slice(&u32::MAX.to_le_bytes()),
        }
    }
    out
}

#[allow(clippy::type_complexity)]
fn decode_directory(
    bytes: &[u8],
    column_count: usize,
) -> io::Result<(Vec<(Vec<u8>, u64, usize)>, Vec<ColumnMeta>)> {
    let mut at = 0usize;
    let count = read_u32(bytes, &mut at)? as usize;
    let mut sparse = Vec::with_capacity(count);
    for _ in 0..count {
        let key_len = read_u32(bytes, &mut at)? as usize;
        let key = take(bytes, &mut at, key_len)?.to_vec();
        let offset = read_u64(bytes, &mut at)?;
        let row = read_u64(bytes, &mut at)? as usize;
        sparse.push((key, offset, row));
    }

    let mut columns = Vec::with_capacity(column_count);
    for _ in 0..column_count {
        let kind = kind_from_tag(*take(bytes, &mut at, 1)?.first().unwrap())?;
        let encoding = encoding_from_tag(*take(bytes, &mut at, 1)?.first().unwrap())?;
        let offset = read_u64(bytes, &mut at)?;
        let len = read_u64(bytes, &mut at)?;
        let checksum = read_u32(bytes, &mut at)?;
        let present = read_u64(bytes, &mut at)?;
        let sum = read_i128(bytes, &mut at)?;
        let min = read_optional(bytes, &mut at, kind)?;
        let max = read_optional(bytes, &mut at, kind)?;
        let dictionary_len = read_u32(bytes, &mut at)?;
        let dictionary = if dictionary_len == u32::MAX {
            None
        } else {
            let mut values = Vec::with_capacity(dictionary_len as usize);
            for _ in 0..dictionary_len {
                values.push(
                    read_optional(bytes, &mut at, kind)?
                        .ok_or_else(|| bad("dictionary entry is missing"))?,
                );
            }
            Some(values)
        };
        columns.push(ColumnMeta {
            kind,
            encoding,
            offset,
            len,
            checksum,
            summary: ColumnSummary { present, min, max, sum },
            dictionary,
        });
    }
    Ok((sparse, columns))
}

fn write_optional(out: &mut Vec<u8>, value: Option<&Value>, kind: ColumnKind) {
    match value {
        None | Some(Value::Null) => out.push(0),
        Some(value) => {
            out.push(1);
            match kind {
                ColumnKind::Int => {
                    out.extend_from_slice(&value.as_int().unwrap_or(0).to_le_bytes())
                }
                ColumnKind::Text => {
                    let bytes = value.as_bytes().unwrap_or(&[]);
                    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                    out.extend_from_slice(bytes);
                }
            }
        }
    }
}

fn read_optional(bytes: &[u8], at: &mut usize, kind: ColumnKind) -> io::Result<Option<Value>> {
    let tag = *take(bytes, at, 1)?.first().unwrap();
    if tag == 0 {
        return Ok(None);
    }
    Ok(Some(match kind {
        ColumnKind::Int => {
            Value::Int(i64::from_le_bytes(take(bytes, at, 8)?.try_into().unwrap()))
        }
        ColumnKind::Text => {
            let len = read_u32(bytes, at)? as usize;
            Value::Text(take(bytes, at, len)?.to_vec())
        }
    }))
}

fn take<'a>(bytes: &'a [u8], at: &mut usize, len: usize) -> io::Result<&'a [u8]> {
    if *at + len > bytes.len() {
        return Err(bad("segment directory ended early"));
    }
    let slice = &bytes[*at..*at + len];
    *at += len;
    Ok(slice)
}

fn read_u32(bytes: &[u8], at: &mut usize) -> io::Result<u32> {
    Ok(u32::from_le_bytes(take(bytes, at, 4)?.try_into().unwrap()))
}

fn read_u64(bytes: &[u8], at: &mut usize) -> io::Result<u64> {
    Ok(u64::from_le_bytes(take(bytes, at, 8)?.try_into().unwrap()))
}

fn read_i128(bytes: &[u8], at: &mut usize) -> io::Result<i128> {
    Ok(i128::from_le_bytes(take(bytes, at, 16)?.try_into().unwrap()))
}

fn encoding_tag(encoding: Encoding) -> u8 {
    match encoding {
        Encoding::Plain => 1,
        Encoding::RunLength => 2,
        Encoding::Dictionary => 3,
    }
}

fn encoding_from_tag(tag: u8) -> io::Result<Encoding> {
    match tag {
        1 => Ok(Encoding::Plain),
        2 => Ok(Encoding::RunLength),
        3 => Ok(Encoding::Dictionary),
        other => Err(bad(&format!("unknown encoding {other}"))),
    }
}

fn value_size(value: &Value) -> usize {
    match value {
        Value::Null => 8,
        Value::Int(_) => 16,
        Value::Text(bytes) => bytes.len() + 24,
    }
}

pub fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:06}.col"))
}

pub fn segment_id(path: &Path) -> Option<u64> {
    if path.extension().and_then(|e| e.to_str()) != Some("col") {
        return None;
    }
    path.file_stem().and_then(|s| s.to_str()).and_then(|s| s.parse().ok())
}

/// Positional read: the same reason as every other lab. It is what lets the read
/// path take `&self`.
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
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "segment ended mid-block",
                ));
            }
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
