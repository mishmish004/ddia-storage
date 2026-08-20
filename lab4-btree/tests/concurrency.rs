//! Concurrency, and the honest finding that reads here do **not** run in
//! parallel.
//!
//! Lab 3's `tests/concurrency.rs` proved something real: eight threads inside
//! the tables at once, each reading a different offset, because every read was a
//! `pread` into a fresh buffer and touched no shared state.
//!
//! This lab cannot make that claim, and the tests say so rather than pretending
//! otherwise. A B-tree read walks the buffer pool, and walking the pool mutates
//! it - the hit is recorded, the entry is promoted, a miss loads a page and
//! evicts another. So the pool is behind a `Mutex`, and readers take turns.
//!
//! What is still worth proving is that the taking of turns is *correct*: that
//! concurrent readers get right answers, that a writer swapping pages underneath
//! them is never visible half-done, and that a rebuild - which replaces the file
//! itself - does not leave a reader holding a page from a file that no longer
//! exists.

use lab4_btree::db::Db;
use lab4_btree::Options;
use std::sync::{Arc, RwLock};
use std::thread;

const KEYS: u32 = 400;
const READERS: u32 = 8;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab4_concurrency_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open(name: &str) -> Arc<RwLock<Db>> {
    Arc::new(RwLock::new(Db::open_with(scratch(name), Options::tiny()).unwrap()))
}

#[test]
fn concurrent_readers_get_correct_answers() {
    let db = open("readers");
    {
        let mut writer = db.write().unwrap();
        for i in 0..KEYS {
            writer.set(format!("key{i:04}").as_bytes(), format!("val{i}").as_bytes()).unwrap();
        }
        writer.sync().unwrap();
        // A pool of 8 pages against a tree of dozens: the threads below will be
        // evicting each other's pages constantly.
        assert!(writer.stats().unwrap().pages > 8);
    }

    let readers: Vec<_> = (0..READERS)
        .map(|r| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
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
    db.read().unwrap().check().unwrap();
}

/// Readers interleaved with a writer that is splitting pages under them. A split
/// rewrites three pages; no reader may ever observe a state where a key has left
/// one page and not yet arrived in the other.
#[test]
fn readers_survive_a_splitting_writer() {
    let db = open("splits");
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

    let guard = db.read().unwrap();
    assert_eq!(guard.stats().unwrap().live_keys, KEYS as u64 + 1);
    guard.check().unwrap();
}

/// A rebuild renames a whole new file over the old one and throws the buffer
/// pool away. A reader that takes the lock afterwards must see the new file,
/// never a cached page from the file that was just unlinked.
#[test]
fn readers_survive_a_rebuild() {
    let db = open("rebuild");
    {
        let mut writer = db.write().unwrap();
        for i in 0..KEYS {
            writer.set(format!("key{i:04}").as_bytes(), format!("val{i}").as_bytes()).unwrap();
        }
    }

    let rebuilder = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            for _ in 0..3 {
                db.write().unwrap().rebuild().unwrap();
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
                        "key{i:04} lost mid-rebuild"
                    );
                }
            })
        })
        .collect();

    rebuilder.join().unwrap();
    for reader in readers {
        reader.join().unwrap();
    }
    db.read().unwrap().check().unwrap();
}

/// The counters live *inside* the pool, protected by the same mutex the reads
/// take. Lab 3 needed `AtomicU64` because its read path held no lock at all;
/// here there is already a lock in the way, and adding atomics on top would be
/// paying twice for the same guarantee.
#[test]
fn read_counters_add_up_under_contention() {
    let db = open("metrics");
    {
        let mut writer = db.write().unwrap();
        for i in 0..KEYS {
            writer.set(format!("key{i:04}").as_bytes(), b"v").unwrap();
        }
    }
    let before = db.read().unwrap().metrics().pool;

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

    let after = db.read().unwrap().metrics().pool;
    let lookups = (KEYS * READERS) as u64;
    let touched = (after.hits + after.misses) - (before.hits + before.misses);
    // Every lookup touched at least one page (the root) and at most `height`.
    assert!(touched >= lookups, "pool accounting lost {} touches", lookups - touched);
}
