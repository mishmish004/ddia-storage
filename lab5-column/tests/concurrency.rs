//! Concurrency, back on lab 3's terms.
//!
//! Lab 4's reads had to queue on a buffer pool, because walking a B-tree mutates
//! the cache it walks. This engine goes back to the lab 1-3 model: every read is
//! a positional read (`pread`) into a fresh buffer, nothing shared is mutated,
//! and `get`/`scan`/`aggregate` all take `&self`. So readers really do run at
//! once behind an `RwLock`.
//!
//! The counters are `AtomicU64` for exactly that reason - there is no lock on
//! the read path to hang them off, which is the trade `shared/src/lib.rs`
//! described two labs before it came up.

use lab5_column::db::Db;
use lab5_column::{Compare, Filter, Options, Query, Schema, Value};
use std::sync::{Arc, RwLock};
use std::thread;

const ROWS: u32 = 400;
const READERS: u32 = 8;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab5_concurrency_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn text(value: &str) -> Value {
    Value::Text(value.as_bytes().to_vec())
}

fn open(name: &str) -> Arc<RwLock<Db>> {
    let schema = Schema::parse("city:text,temp:int").unwrap();
    let options = Options { row_group_rows: 32, auto_compact: false, ..Options::tiny() };
    Arc::new(RwLock::new(Db::open(scratch(name), schema, options).unwrap()))
}

fn fill(db: &Arc<RwLock<Db>>) {
    let mut writer = db.write().unwrap();
    for i in 0..ROWS {
        writer
            .insert(
                format!("r{i:04}").as_bytes(),
                vec![
                    text(["berlin", "lagos"][(i % 2) as usize]),
                    Value::Int((i % 50) as i64),
                ],
            )
            .unwrap();
    }
    writer.flush().unwrap();
}

#[test]
fn concurrent_readers_share_every_segment() {
    let db = open("readers");
    fill(&db);
    assert!(db.read().unwrap().stats().unwrap().segments > 1);

    let readers: Vec<_> = (0..READERS)
        .map(|r| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for n in 0..ROWS {
                    let i = (n + r * 37) % ROWS;
                    let row = db
                        .read()
                        .unwrap()
                        .get_row(format!("r{i:04}").as_bytes())
                        .unwrap()
                        .unwrap();
                    assert_eq!(row[1], Value::Int((i % 50) as i64));
                }
            })
        })
        .collect();
    for reader in readers {
        reader.join().unwrap();
    }
}

/// Scans and aggregates are reads too, and they touch far more of the store than
/// a point lookup does.
#[test]
fn concurrent_scans_and_aggregates_agree() {
    let db = open("scans");
    fill(&db);
    let expected: i128 = (0..ROWS as i128).map(|i| i % 50).sum();

    let workers: Vec<_> = (0..READERS)
        .map(|worker| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for _ in 0..10 {
                    let guard = db.read().unwrap();
                    if worker % 2 == 0 {
                        let total = guard.aggregate(1, None).unwrap();
                        assert_eq!(total.sum, expected);
                    } else {
                        let filter =
                            Filter { column: 0, op: Compare::Eq, value: text("lagos") };
                        let result = guard
                            .scan(&Query {
                                projection: vec![1],
                                filter: Some(filter),
                                limit: None,
                            })
                            .unwrap();
                        assert_eq!(result.matched, (ROWS / 2) as usize);
                    }
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }
}

/// Readers interleaved with a writer whose inserts keep tripping the flush
/// threshold. New segments appear under the readers; none may see a half-written
/// one, because a segment joins the read path only after it is fsynced.
#[test]
fn readers_survive_a_flushing_writer() {
    let db = open("writer");
    db.write().unwrap().insert(b"stable", vec![text("tokyo"), Value::Int(7)]).unwrap();

    let writer = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            for i in 0..ROWS {
                db.write()
                    .unwrap()
                    .insert(
                        format!("hot{i:04}").as_bytes(),
                        vec![text("quito"), Value::Int(i as i64)],
                    )
                    .unwrap();
            }
        })
    };

    let readers: Vec<_> = (0..READERS)
        .map(|_| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for _ in 0..ROWS {
                    let row = db.read().unwrap().get_row(b"stable").unwrap().unwrap();
                    assert_eq!(row[1], Value::Int(7));
                }
            })
        })
        .collect();

    writer.join().unwrap();
    for reader in readers {
        reader.join().unwrap();
    }
    assert_eq!(db.read().unwrap().stats().unwrap().live_rows, ROWS as usize + 1);
}

/// A compaction replaces every segment file. A reader that takes the lock
/// afterwards must see the merged ones, never a deleted file.
#[test]
fn readers_survive_a_compaction() {
    let db = open("compact");
    fill(&db);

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
                for n in 0..ROWS {
                    let i = (n + r * 37) % ROWS;
                    let row = db
                        .read()
                        .unwrap()
                        .get_row(format!("r{i:04}").as_bytes())
                        .unwrap();
                    assert!(row.is_some(), "r{i:04} lost mid-compaction");
                }
            })
        })
        .collect();

    compactor.join().unwrap();
    for reader in readers {
        reader.join().unwrap();
    }
}

#[test]
fn read_counters_add_up_under_contention() {
    let db = open("metrics");
    fill(&db);
    let before = db.read().unwrap().metrics().reads;

    let readers: Vec<_> = (0..READERS)
        .map(|_| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for i in 0..ROWS {
                    db.read().unwrap().get_row(format!("r{i:04}").as_bytes()).unwrap();
                }
            })
        })
        .collect();
    for reader in readers {
        reader.join().unwrap();
    }

    let after = db.read().unwrap().metrics().reads;
    assert_eq!(
        after - before,
        (ROWS * READERS) as u64,
        "increments were lost, or counted twice"
    );
}
