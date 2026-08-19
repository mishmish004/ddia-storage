//We will try implementing a bitcask type database here (a lot of writes but there are not too many distinct keys)
//Our data storage only consits of appending to a file.
//Bitcask offeres high-performance reads and writes, subject to the req that all keys fit in the available RAM
//Since the hash map is kept completely in memory, the values can use more space than available memory, since they can be loaded from the disk with just one disk seek
//Now we write the code for a hashlog type data-structure

use std::collections::BTreeMap;
//The standard implementation of a hashmap data structure to store the keys so that we can use the fast-retrival of the keys stored in the RAM
use shared::KvStore;
use std::fs::rename;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::path::PathBuf;

//Widely used
pub struct SSTable {
    dir: std::path::PathBuf,
    buffer: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    buffer_limit: usize,
    segments: Vec<Segment>,
}
struct Segment {
    file: std::fs::File,
    sparse: Vec<(Vec<u8>, u64)>,
}

const TOMBSTONE: u32 = u32::MAX;
impl SSTable {
    pub fn new(dir: &std::path::Path, limit: usize) -> std::io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        Ok(SSTable {
            dir: dir.to_path_buf(),
            buffer: BTreeMap::new(),
            buffer_limit: usize::MAX,
            segments: Vec::new(),
        })
    }

    /// Rebuild the in-memory index by scanning the whole log front to back.
    fn flush(&mut self) -> std::io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }

        let mut id = self.segments.len() + 1;
        let mut filename = self.dir.clone();
        filename.push(format!("{id:06}.seg"));

        let mut buffer_out = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(filename)?;
        let mut sparse_vector: Vec<(Vec<u8>, u64)> = Vec::new();
        let mut offset = 0_u64;
        let mut i = 0;
        for (key, maybe_value) in &self.buffer {
            if i % 16 == 0 {
                sparse_vector.push((key.clone(), offset));
            }
            buffer_out.write_all(&(key.len() as u32).to_le_bytes())?;
            match maybe_value {
                Some(v) => {
                    buffer_out.write_all(&(v.len() as u32).to_le_bytes())?;
                    buffer_out.write_all(key)?;
                    buffer_out.write_all(v)?;
                    offset += 8 + key.len() as u64 + v.len() as u64;
                }
                None => {
                    buffer_out.write_all(&TOMBSTONE.to_le_bytes())?;
                    buffer_out.write_all(key)?;
                    offset += 8 + key.len() as u64;
                }
            }
            i += 1;
        }

        self.segments.push(Segment {
            file: buffer_out.try_clone()?,
            sparse: sparse_vector,
        });
        drop(buffer_out);
        self.buffer.clear();

        Ok(())
    }
}
impl KvStore for SSTable {
    fn set(&mut self, key: &[u8], value: &[u8]) -> std::io::Result<()> {
        self.buffer.insert(key.to_vec(), Some(value.to_vec()));
        Ok(())
    }

    fn get(&self, key: &[u8]) -> std::io::Result<Option<Vec<u8>>> {
        //we get access to the SSTable
        match self.buffer.get(key) {
            Some(Some(v)) => Ok(Some(v.clone())),
            Some(None) => Ok(None),
            None => Ok(None),
        }

        //The key wew got is a double option
        //to handle the double option we have to use 2 match statements
    }

    fn delete(&mut self, key: &[u8]) -> std::io::Result<()> {
        self.buffer.insert(key.to_vec(), None);
        Ok(())
    }
}
