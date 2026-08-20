//! Proof that reads are actually shared, not just nominally.
//!
//! Every `get` below happens while holding only the read side of an `RwLock`, so
//! several threads are inside the tables at once, reading different offsets.
//! This only compiles because every read is a positional read (`pread`) and so
//! takes `&self` - a `Seek`+`Read` pair would need `&mut`, and you cannot call a
//! `&mut` method through an `RwLockReadGuard`.
//!
//! The metrics counters are the interesting wrinkle. `get` mutates them, and
//! `get` takes `&self`, so they are `AtomicU64` - interior mutability around
//! exactly the piece that needs it, rather than taking the whole store
//! exclusively. The last test checks they actually add up under contention.

use lab3_lsm::db::Db;
use lab3_lsm::Options;
use std::sync::{Arc, RwLock};
use std::thread;

const KEYS: u32 = 500;
const READERS: u32 = 8;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab3_concurrency_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open(name: &str) -> Arc<RwLock<Db>> {
    Arc::new(RwLock::new(Db::open_with(scratch(name), Options::tiny()).unwrap()))
}

#[test]
fn concurrent_readers_share_the_whole_tree() {
    let db = open("readers");
    {
        let mut writer = db.write().unwrap();
        for i in 0..KEYS {
            writer.set(format!("key{i:04}").as_bytes(), format!("val{i}").as_bytes()).unwrap();
        }
        writer.flush().unwrap();
        assert!(writer.stats().unwrap().tables > 1, "want a tree with several tables");
    }

    let readers: Vec<_> = (0..READERS)
        .map(|r| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                // Each thread walks the key space from a different starting
                // point, so they genuinely read different offsets at the same
                // instant rather than following each other through the cache.
                for n in 0..KEYS {
                    let i = (n + r * 37) % KEYS;
                    let got = db.read().unwrap().get(format!("key{i:04}").as_bytes()).unwrap();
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
/// threshold - and, through it, compaction. Tables appear and vanish under the
/// readers; none may see a torn record or a missing key.
#[test]
fn readers_survive_a_flushing_compacting_writer() {
    let db = open("writer");
    db.write().unwrap().set(b"stable", b"unchanging").unwrap();

    let writer = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            for i in 0..KEYS {
                db.write()
                    .unwrap()
                    .set(format!("hot{i:04}").as_bytes(), format!("v{i}").as_bytes())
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

/// A full compaction deletes every table file and replaces it. A reader that
/// takes the lock afterwards must see the merged tables, never a deleted file.
#[test]
fn readers_survive_a_compaction() {
    let db = open("compact");
    {
        let mut writer = db.write().unwrap();
        for i in 0..KEYS {
            writer.set(format!("key{i:04}").as_bytes(), format!("val{i}").as_bytes()).unwrap();
        }
        writer.flush().unwrap();
    }

    let compactor = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            for _ in 0..3 {
                db.write().unwrap().full_compact().unwrap();
            }
        })
    };

    let readers: Vec<_> = (0..READERS)
        .map(|r| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for n in 0..KEYS {
                    let i = (n + r * 37) % KEYS;
                    let got = db.read().unwrap().get(format!("key{i:04}").as_bytes()).unwrap();
                    assert_eq!(
                        got,
                        Some(format!("val{i}").into_bytes()),
                        "key{i:04} lost mid-compaction"
                    );
                }
            })
        })
        .collect();

    compactor.join().unwrap();
    for reader in readers {
        reader.join().unwrap();
    }
}

/// The counters are mutated through `&self` from many threads at once. If they
/// were a plain `u64` behind a shared reference this would not compile; if they
/// were non-atomic and we cheated, this would lose increments.
#[test]
fn read_counters_add_up_under_contention() {
    let db = open("metrics");
    {
        let mut writer = db.write().unwrap();
        for i in 0..KEYS {
            writer.set(format!("key{i:04}").as_bytes(), b"v").unwrap();
        }
        writer.flush().unwrap();
    }

    let readers: Vec<_> = (0..READERS)
        .map(|_| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for i in 0..KEYS {
                    db.read().unwrap().get(format!("key{i:04}").as_bytes()).unwrap();
                }
            })
        })
        .collect();
    for reader in readers {
        reader.join().unwrap();
    }

    let metrics = db.read().unwrap().metrics();
    // Writes do not read, so this is exactly the reads the threads performed.
    assert_eq!(
        metrics.reads,
        (KEYS * READERS) as u64,
        "increments were lost, or counted twice"
    );
    assert_eq!(metrics.memtable_hits, 0, "everything was flushed; these came off disk");
}
