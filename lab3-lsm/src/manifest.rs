//! The manifest: which table files exist, and what level each one is on.
//!
//! Labs 1 and 2 needed nothing like this. A lab 2 segment's name told you
//! everything about it - a higher id was newer, full stop - so the directory
//! listing *was* the metadata.
//!
//! Levels break that. A table's level is not a property of its bytes, and it
//! changes when compaction moves it. Worse, compaction replaces a set of tables
//! with a different set, and that swap has to be **atomic**: a crash halfway
//! through must leave the store looking either entirely like the old shape or
//! entirely like the new one. A directory of files cannot express that; nothing
//! makes "create three files and delete four others" a single event.
//!
//! So the shape of the tree lives in one small file, and it is replaced the only
//! way a POSIX filesystem offers to replace something atomically: write a
//! temporary file, fsync it, `rename` it over the old name, fsync the directory.
//! `rename(2)` is atomic - a reader sees the old file or the new one, never a
//! blend - and that single syscall is what makes an arbitrarily complicated
//! compaction commit in one instant.
//!
//! Everything else follows from that. A table file that exists but is not in the
//! manifest is garbage from a crashed compaction, and is deleted on open. A
//! table in the manifest that does not exist is real corruption, and is an error.
//!
//! # What is deliberately *not* here
//!
//! Key ranges, entry counts, sizes: all of it is already in each table's own
//! footer, and duplicating it here would create a second copy that can disagree
//! with the first. The manifest holds the one fact the files cannot hold about
//! themselves - which level they are on - and nothing more.
//!
//! Real engines (LevelDB, RocksDB) make the manifest an append-only *log* of
//! edits rather than a full rewrite, so committing a compaction costs one small
//! append instead of a rewrite of the whole table list. At this scale the
//! rewrite is a few hundred bytes; see `decision.md`.

use crate::table::checksum;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const MANIFEST_NAME: &str = "MANIFEST";
const MANIFEST_TMP: &str = "MANIFEST.tmp";
const MAGIC: u32 = 0x4C534D4D; // "LSMM"

/// One table's placement: which file, and which level it belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableRef {
    pub level: usize,
    pub id: u64,
}

pub fn path(dir: &Path) -> PathBuf {
    dir.join(MANIFEST_NAME)
}

/// Read the table list. A missing manifest means a store that has never
/// flushed - not an error.
pub fn load(dir: &Path) -> io::Result<Vec<TableRef>> {
    let bytes = match std::fs::read(path(dir)) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };

    if bytes.len() < 12 {
        return Err(bad("manifest is too short to hold a header"));
    }
    if u32::from_le_bytes(bytes[0..4].try_into().unwrap()) != MAGIC {
        return Err(bad("manifest magic does not match"));
    }
    let stored_crc = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if checksum(&bytes[8..]) != stored_crc {
        // A rename is atomic, so a *torn* manifest should be impossible; this
        // firing means the bytes rotted underneath us, and continuing would
        // mean trusting a table list we cannot vouch for.
        return Err(bad("manifest checksum mismatch"));
    }

    let count = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let mut tables = Vec::with_capacity(count);
    let mut cursor = 12usize;
    for _ in 0..count {
        if cursor + 12 > bytes.len() {
            return Err(bad("manifest ended mid-entry"));
        }
        let level = u32::from_le_bytes(bytes[cursor..cursor + 4].try_into().unwrap()) as usize;
        let id = u64::from_le_bytes(bytes[cursor + 4..cursor + 12].try_into().unwrap());
        tables.push(TableRef { level, id });
        cursor += 12;
    }
    Ok(tables)
}

/// Replace the manifest atomically.
///
/// The four steps are not interchangeable:
///
/// 1. write the new list to `MANIFEST.tmp`
/// 2. fsync it - or `rename` could publish a name whose contents are still in
///    the page cache, and a power cut would leave an empty, valid-looking file
/// 3. `rename` it over `MANIFEST` - the atomic instant; this is the commit
/// 4. fsync the *directory*, so the rename itself is durable
///
/// Step 4 is the one everybody forgets. On Linux, fsyncing a file does not make
/// its **name** durable; the directory entry lives in the parent, and only an
/// fsync of the parent guarantees the new name survives a power cut.
pub fn store(dir: &Path, tables: &[TableRef]) -> io::Result<()> {
    let mut body = Vec::with_capacity(12 + tables.len() * 12);
    body.extend_from_slice(&(tables.len() as u32).to_le_bytes());
    for table in tables {
        body.extend_from_slice(&(table.level as u32).to_le_bytes());
        body.extend_from_slice(&table.id.to_le_bytes());
    }

    let mut bytes = Vec::with_capacity(8 + body.len());
    bytes.extend_from_slice(&MAGIC.to_le_bytes());
    bytes.extend_from_slice(&checksum(&body).to_le_bytes());
    bytes.extend_from_slice(&body);

    let tmp = dir.join(MANIFEST_TMP);
    {
        let mut file = OpenOptions::new().write(true).create(true).truncate(true).open(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp, path(dir))?;
    sync_dir(dir)
}

/// fsync a directory, making a rename or an unlink inside it durable.
///
/// Only Unix lets you open a directory as a file. On Windows the equivalent
/// guarantee is not available this way, and `ReplaceFile`/transactional APIs are
/// the answer; we degrade to "the rename happened, and will be durable whenever
/// the filesystem gets round to it", which is what most portable code does.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_string())
}
