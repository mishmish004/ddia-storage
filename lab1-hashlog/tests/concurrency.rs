//! Proof that reads are actually shared, not just nominally.
//!
//! Every `get` below happens while holding only the read side of the RwLock, so
//! several threads are inside the log at the same time, seeking to different
//! offsets. Under the old `get(&mut self)` signature this file would not compile:
//! you cannot call a `&mut` method through an RwLockReadGuard.

use lab1_hashlog::db::Db;
use std::sync::{Arc, RwLock};
use std::thread;

const KEYS: u32 = 500;
const READERS: u32 = 8;

#[test]
fn concurrent_readers_share_one_log() {
    let path = std::env::temp_dir().join("hashlog_concurrent_readers.log");
    let _ = std::fs::remove_file(&path);

    let db = Arc::new(RwLock::new(Db::open(&path).unwrap()));
    {
        let mut writer = db.write().unwrap();
        for i in 0..KEYS {
            writer
                .set(format!("key{i}").as_bytes(), format!("val{i}").as_bytes())
                .unwrap();
        }
    }

    let readers: Vec<_> = (0..READERS)
        .map(|r| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                // Walk the key space from a different starting point per thread, so the
                // threads are genuinely reading different offsets at the same instant.
                for n in 0..KEYS {
                    let i = (n + r * 37) % KEYS;
                    let got = db.read().unwrap().get(format!("key{i}").as_bytes()).unwrap();
                    assert_eq!(got, Some(format!("val{i}").into_bytes()));
                }
            })
        })
        .collect();

    for reader in readers {
        reader.join().unwrap();
    }
}

/// Readers interleaved with a writer: the log must never hand back a torn record.
#[test]
fn readers_survive_a_concurrent_writer() {
    let path = std::env::temp_dir().join("hashlog_reader_writer.log");
    let _ = std::fs::remove_file(&path);

    let db = Arc::new(RwLock::new(Db::open(&path).unwrap()));
    db.write().unwrap().set(b"stable", b"unchanging").unwrap();

    let writer = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            for i in 0..KEYS {
                db.write()
                    .unwrap()
                    .set(format!("hot{i}").as_bytes(), format!("v{i}").as_bytes())
                    .unwrap();
            }
        })
    };

    let readers: Vec<_> = (0..READERS)
        .map(|_| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for _ in 0..KEYS {
                    let got = db.read().unwrap().get(b"stable").unwrap();
                    assert_eq!(got, Some(b"unchanging".to_vec()));
                }
            })
        })
        .collect();

    writer.join().unwrap();
    for reader in readers {
        reader.join().unwrap();
    }

    assert_eq!(db.read().unwrap().stats().unwrap().live_keys, KEYS as usize + 1);
}
