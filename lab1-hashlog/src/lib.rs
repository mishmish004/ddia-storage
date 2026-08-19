//We will try implementing a bitcask type database here (a lot of writes but there are not too many distinct keys)
//Our data storage only consits of appending to a file.
//Bitcask offeres high-performance reads and writes, subject to the req that all keys fit in the available RAM
//Since the hash map is kept completely in memory, the values can use more space than available memory, since they can be loaded from the disk with just one disk seek
//Now we write the code for a hashlog type data-structure

use std::collections::HashMap;
//The standard implementation of a hashmap data structure to store the keys so that we can use the fast-retrival of the keys stored in the RAM
use shared::KvStore;
use std::fs::rename;
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

pub mod db;
//Widely used
#[derive(Debug)]
pub struct HashLog {
    file: File,
    index: HashMap<Vec<u8>, u64>,
}
const TOMBSTONE: u32 = u32::MAX;
impl HashLog {
    pub fn compact(&mut self, path: &Path) -> std::io::Result<()> {
        let tmp_path = path.with_extension("compacting");
        let live_keys: Vec<Vec<u8>> = self.index.keys().cloned().collect();
        let mut new_index: HashMap<Vec<u8>, u64> = HashMap::new();
        {
            let mut out = OpenOptions::new()
                .read(true)
                .append(true)
                .create(true)
                .truncate(false)
                .open(&tmp_path)?;

            out.set_len(0)?;
            for key in &live_keys {
                let old_offset = self.index[key];
                let (k, value) = self.read_record_at(old_offset)?;
                let v = value.expect("indexed key had a tombstone - invariant broken");
                let new_offset = out.seek(SeekFrom::End((0)))?;
                out.write_all(&(k.len() as u32).to_le_bytes())?;
                out.write_all(&(v.len() as u32).to_le_bytes())?;
                out.write_all(&k)?;
                out.write_all(&v)?;

                new_index.insert(k, new_offset);
            }
        }
        rename(&tmp_path, path)?;

        // Reopen the (now compacted) file as our live file, swap in new index.
        self.file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        self.index = new_index;

        Ok(())
    }
    pub fn new(dir: &Path) -> std::io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(dir)?;

        let mut log = HashLog {
            file,
            index: HashMap::new(),
        };
        log.replay()?;
        Ok(log)
    }

    /// How many live keys the index is holding in RAM right now.
    pub fn key_count(&self) -> usize {
        self.index.len()
    }

    /// Snapshot of the live keys. Order is whatever the HashMap feels like.
    pub fn keys(&self) -> Vec<Vec<u8>> {
        self.index.keys().cloned().collect()
    }

    /// Bytes the log occupies on disk right now - dead records included.
    pub fn disk_bytes(&self) -> std::io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    /// Force the page cache to the platter. This is the expensive truth
    /// the metrics example measures; we make it an explicit call, not a per-write tax.
    pub fn sync(&self) -> std::io::Result<()> {
        self.file.sync_all()
    }

    /// Rebuild the in-memory index by scanning the whole log front to back.
    fn replay(&mut self) -> std::io::Result<()> {
        let mut offset = 0u64;
        let file_len = self.file.metadata()?.len();

        while offset < file_len {
            // peek the header to learn record length and whether it's a tombstone
            let mut header = [0u8; 8];
            pread_exact(&self.file, &mut header, offset)?;
            let key_length = u32::from_le_bytes(header[0..4].try_into().unwrap());
            let value_length = u32::from_le_bytes(header[4..8].try_into().unwrap());

            let mut key = vec![0u8; key_length as usize];
            pread_exact(&self.file, &mut key, offset + 8)?;

            // No cursor to nurse, so there are no value bytes to skip past -
            // we just do the arithmetic and jump to the next header.
            let record_len = if value_length == TOMBSTONE {
                self.index.remove(&key);
                8 + key_length as u64 // header + key, no value
            } else {
                self.index.insert(key, offset);
                8 + key_length as u64 + value_length as u64 // header + key + value
            };

            offset += record_len;
        }
        Ok(())
    }
    //the below function does the following: builds the byte layout in memory, writes to the file, and then returns the offset it lands in

    fn append_record(&mut self, key: &[u8], value: Option<&[u8]>) -> std::io::Result<u64> {
        let offset = self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(&(key.len() as u32).to_le_bytes())?;
        match value {
            Some(v) => {
                self.file.write_all(&(v.len() as u32).to_le_bytes())?;
                self.file.write_all(key)?;
                self.file.write_all(v)?;
            }
            None => {
                self.file.write_all(&TOMBSTONE.to_le_bytes())?;
                self.file.write_all(key)?;
            }
        }
        Ok(offset)
    }
    /// Given an offset, reconstruct the key and value - without touching the file cursor.
    ///
    /// `pread` takes the offset as an argument instead of leaning on shared seek
    /// state, so this needs only `&self`. That is the whole reason many readers can
    /// hit one log at once: there is no cursor for them to yank out from under each other.
    fn read_record_at(&self, offset: u64) -> std::io::Result<(Vec<u8>, Option<Vec<u8>>)> {
        //[0..4] holds the key length and [4..8] the value length, matching append_record
        let mut header = [0u8; 8];
        pread_exact(&self.file, &mut header, offset)?;
        let key_length = u32::from_le_bytes(header[0..4].try_into().unwrap());
        let value_length = u32::from_le_bytes(header[4..8].try_into().unwrap());

        let mut key = vec![0u8; key_length as usize];
        pread_exact(&self.file, &mut key, offset + 8)?;
        if value_length == TOMBSTONE {
            return Ok((key, None));
        }
        let mut value = vec![0u8; value_length as usize];
        pread_exact(&self.file, &mut value, offset + 8 + key_length as u64)?;

        Ok((key, Some(value)))
    }
}

/// Positional read: fill `buf` from `offset`, leaving the file cursor where it was.
/// `pread(2)` on Unix, `seek_read` on Windows.
#[cfg(unix)]
fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    // seek_read is a short read away from read_exact_at, so we loop it ourselves.
    let mut done = 0usize;
    while done < buf.len() {
        match file.seek_read(&mut buf[done..], offset + done as u64) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "log ended mid-record",
                ));
            }
            Ok(n) => done += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
impl KvStore for HashLog {
    fn set(&mut self, key: &[u8], value: &[u8]) -> std::io::Result<()> {
        let offset = self.append_record(key, Some(value))?;
        self.index.insert(key.to_vec(), offset);
        Ok(())
    }

    fn get(&self, key: &[u8]) -> std::io::Result<Option<Vec<u8>>> {
        let offset = match self.index.get(key) {
            Some(offset) => *offset,
            None => return Ok(None),
        };
        let (_key, value) = self.read_record_at(offset)?;
        Ok(value)
    }

    fn delete(&mut self, key: &[u8]) -> std::io::Result<()> {
        self.append_record(key, None)?;
        self.index.remove(key);
        Ok(())
    }
}
