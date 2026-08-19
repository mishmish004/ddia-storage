//! Proof that reads are actually shared, not just nominally.
//!
//! Every `get` below happens while holding only the read side of the RwLock, so
//! several threads are inside the segments at once, reading different offsets.
//! This only compiles because segment lookups use positional reads (`pread`) and
//! so take `&self` - a `Seek`+`Read` pair would need `&mut`, and you cannot call
//! a `&mut` method through an `RwLockReadGuard`.

use lab2_sstable::db::Db;
use std::sync::{Arc, RwLock};
use std::thread;

const KEYS: u32 = 500;
const READERS: u32 = 8;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab2_concurrency_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn concurrent_readers_share_many_segments() {
    // Limit 16 spreads the key space over ~30 segments, so a read has to walk
    // several files newest-to-oldest while other threads are doing the same.
    let db = Arc::new(RwLock::new(Db::open_with_limit(scratch("readers"), 16).unwrap()));
    {
        let mut writer = db.write().unwrap();
        for i in 0..KEYS {
            writer.set(format!("key{i}").as_bytes(), format!("val{i}").as_bytes()).unwrap();
        }
        writer.flush().unwrap();
    }

    let readers: Vec<_> = (0..READERS)
        .map(|r| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                // Walk the key space from a different starting point per thread, so
                // the threads genuinely read different offsets at the same instant.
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

/// Readers interleaved with a writer whose `set` calls keep tripping the flush
/// threshold. New segments appear under the readers; none may see a torn record.
#[test]
fn readers_survive_a_flushing_writer() {
    let db = Arc::new(RwLock::new(Db::open_with_limit(scratch("writer"), 8).unwrap()));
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

/// Compaction swaps every segment out from under the read path. A reader that
/// grabs the lock afterwards must see the merged segment, never a deleted file.
#[test]
fn readers_survive_a_compaction() {
    let db = Arc::new(RwLock::new(Db::open_with_limit(scratch("compact"), 8).unwrap()));
    {
        let mut writer = db.write().unwrap();
        for i in 0..KEYS {
            writer.set(format!("key{i}").as_bytes(), format!("val{i}").as_bytes()).unwrap();
        }
        writer.flush().unwrap();
    }

    let compactor = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            for _ in 0..3 {
                db.write().unwrap().compact().unwrap();
            }
        })
    };

    let readers: Vec<_> = (0..READERS)
        .map(|r| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for n in 0..KEYS {
                    let i = (n + r * 37) % KEYS;
                    let got = db.read().unwrap().get(format!("key{i}").as_bytes()).unwrap();
                    assert_eq!(got, Some(format!("val{i}").into_bytes()), "key{i} lost mid-compaction");
                }
            })
        })
        .collect();

    compactor.join().unwrap();
    for reader in readers {
        reader.join().unwrap();
    }
}
