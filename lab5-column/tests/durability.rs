//! Reopen, recovery, compaction, and corruption.
//!
//! The recovery story is lab 2's, and deliberately so: a write-ahead log in
//! front, immutable segments behind, and a flush that may discard the log only
//! once the segment it produced is fsynced. What is new is what corruption looks
//! like in a columnar file - see the last two tests.

use lab5_column::{ColumnStore, Options, Schema, Value, WalSync};
use shared::KvStore;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab5_durability_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn schema() -> Schema {
    Schema::parse("city:text,temp:int").unwrap()
}

fn text(value: &str) -> Value {
    Value::Text(value.as_bytes().to_vec())
}

#[test]
fn rows_survive_a_reopen() {
    let dir = scratch("reopen");
    {
        let mut store = ColumnStore::open(&dir, schema(), Options::tiny()).unwrap();
        for i in 0..500u32 {
            store
                .insert(
                    format!("r{i:04}").as_bytes(),
                    vec![text("berlin"), Value::Int(i as i64)],
                )
                .unwrap();
        }
        store.sync().unwrap();
    }

    let store = ColumnStore::open(&dir, schema(), Options::tiny()).unwrap();
    assert_eq!(store.row_count().unwrap(), 500);
    for i in [0u32, 199, 499] {
        let row = store.get_row(format!("r{i:04}").as_bytes()).unwrap().unwrap();
        assert_eq!(row[1], Value::Int(i as i64));
    }
}

#[test]
fn unflushed_rows_survive_a_crash() {
    let dir = scratch("crash");
    {
        let mut store = ColumnStore::open(&dir, schema(), Options::default()).unwrap();
        store.insert(b"a", vec![text("berlin"), Value::Int(1)]).unwrap();
        store.insert(b"b", vec![text("lagos"), Value::Int(2)]).unwrap();
        // No flush, no sync - the process simply vanishes with a full log.
        assert_eq!(store.segment_count(), 0);
    }

    let store = ColumnStore::open(&dir, schema(), Options::default()).unwrap();
    assert_eq!(store.buffered_rows(), 2, "the log should have rebuilt the buffer");
    assert_eq!(store.get_row(b"b").unwrap().unwrap()[1], Value::Int(2));
}

#[test]
fn unflushed_deletes_survive_a_crash() {
    let dir = scratch("crash_delete");
    {
        let mut store = ColumnStore::open(&dir, schema(), Options::default()).unwrap();
        store.insert(b"a", vec![text("berlin"), Value::Int(1)]).unwrap();
        store.flush().unwrap();
        store.remove(b"a").unwrap(); // only in the log
    }
    // A delete that is not replayed is a resurrected row.
    let store = ColumnStore::open(&dir, schema(), Options::default()).unwrap();
    assert_eq!(store.get_row(b"a").unwrap(), None);
}

#[test]
fn a_flush_discards_the_log() {
    let dir = scratch("discard");
    let mut store = ColumnStore::open(&dir, schema(), Options::default()).unwrap();
    store.insert(b"a", vec![text("berlin"), Value::Int(1)]).unwrap();
    assert!(store.wal_bytes().unwrap() > 0);

    store.flush().unwrap();
    assert_eq!(store.wal_bytes().unwrap(), 0, "a flushed log should be reset");
    assert_eq!(store.get_row(b"a").unwrap().unwrap()[0], text("berlin"));
}

#[test]
fn a_torn_log_tail_is_dropped() {
    use std::io::Write;
    let dir = scratch("torn");
    {
        let mut store = ColumnStore::open(&dir, schema(), Options::default()).unwrap();
        store.insert(b"good", vec![text("berlin"), Value::Int(1)]).unwrap();
        store.sync().unwrap();
    }
    {
        // A record with a plausible header and the wrong bytes: only the
        // checksum can catch this.
        let mut wal =
            std::fs::OpenOptions::new().append(true).open(dir.join("wal.log")).unwrap();
        wal.write_all(&0xDEAD_BEEFu32.to_le_bytes()).unwrap();
        wal.write_all(&4u32.to_le_bytes()).unwrap();
        wal.write_all(&4u32.to_le_bytes()).unwrap();
        wal.write_all(b"bogusrow").unwrap();
        wal.sync_all().unwrap();
    }

    let store = ColumnStore::open(&dir, schema(), Options::default()).unwrap();
    assert_eq!(store.buffered_rows(), 1);
    assert_eq!(store.get_row(b"bogu").unwrap(), None);
    assert_eq!(store.get_row(b"good").unwrap().unwrap()[1], Value::Int(1));
}

#[test]
fn reopening_with_a_different_schema_is_refused() {
    let dir = scratch("schema");
    {
        let mut store = ColumnStore::open(&dir, schema(), Options::default()).unwrap();
        store.insert(b"a", vec![text("berlin"), Value::Int(1)]).unwrap();
        store.flush().unwrap();
    }
    // Column blocks do not say what they hold; the schema does. Opening with a
    // different one would decode integers as text and mean it.
    let other = Schema::parse("city:text,temp:text").unwrap();
    assert!(ColumnStore::open(&dir, other, Options::default()).is_err());
}

#[test]
fn compaction_shrinks_the_store_and_keeps_every_answer() {
    let dir = scratch("compact");
    let options = Options { row_group_rows: 64, auto_compact: false, ..Options::tiny() };
    let mut store = ColumnStore::open(&dir, schema(), options).unwrap();

    // Ten writes to each of 200 keys: 2000 stored rows, 200 live ones.
    for round in 0..10u32 {
        for i in 0..200u32 {
            store
                .insert(
                    format!("r{i:04}").as_bytes(),
                    vec![text("berlin"), Value::Int((round * 1000 + i) as i64)],
                )
                .unwrap();
        }
    }
    store.flush().unwrap();
    assert!(store.stored_rows() > 1500);

    let report = store.compact().unwrap();
    assert_eq!(report.rows_after, 200, "only the live rows should remain");
    assert!(report.bytes_after < report.bytes_before);
    assert!(report.segments_after < report.segments_before);

    // Every answer is the newest round's.
    for i in [0u32, 100, 199] {
        let row = store.get_row(format!("r{i:04}").as_bytes()).unwrap().unwrap();
        assert_eq!(row[1], Value::Int((9 * 1000 + i) as i64));
    }
    // ...and it survives a reopen.
    let reopened = ColumnStore::open(&dir, schema(), options).unwrap();
    assert_eq!(reopened.row_count().unwrap(), 200);
}

#[test]
fn compaction_improves_compression() {
    // Merging sorts and enlarges the data, so runs get longer and dictionaries
    // denser. A compaction usually shrinks a column store by more than the dead
    // rows it dropped.
    let dir = scratch("recompress");
    let options = Options { row_group_rows: 32, auto_compact: false, ..Options::tiny() };
    let mut store = ColumnStore::open(&dir, schema(), options).unwrap();
    for i in 0..2000u32 {
        store
            .insert(
                format!("r{i:05}").as_bytes(),
                vec![text("berlin"), Value::Int(7)],
            )
            .unwrap();
    }
    store.flush().unwrap();
    let before = store.disk_bytes();
    let segments_before = store.segment_count();
    drop(store);

    // Reopen with a bigger row group and merge into it. This is what a real
    // merge does - small groups arrive from the write path, big ones are written
    // by compaction - and it is where the re-encoding pays: longer runs, denser
    // dictionaries, and one segment's worth of directory instead of sixty.
    let mut store = ColumnStore::open(
        &dir,
        schema(),
        Options { row_group_rows: 4096, auto_compact: false, ..Options::tiny() },
    )
    .unwrap();
    let report = store.compact().unwrap();

    // No dead rows at all - every row is live and unique. Any saving is
    // re-encoding, not garbage collection.
    assert_eq!(report.rows_before, report.rows_after);
    assert!(report.segments_after < segments_before);
    assert!(
        report.bytes_after < before,
        "re-encoding should have paid for itself: {before} -> {}",
        report.bytes_after
    );
}

#[test]
fn a_corrupt_column_block_is_reported_not_served() {
    let dir = scratch("corrupt");
    {
        let mut store = ColumnStore::open(&dir, schema(), Options::default()).unwrap();
        for i in 0..100u32 {
            store
                .insert(
                    format!("r{i:03}").as_bytes(),
                    vec![text("berlin"), Value::Int(i as i64)],
                )
                .unwrap();
        }
        store.flush().unwrap();
    }

    // Flip a byte in the middle of the file - somewhere in a column block. In a
    // row store this damages one row; here it can shift a whole column against
    // every other one, which is why each block carries a checksum.
    let path = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|e| e == "col"))
        .unwrap();
    let mut bytes = std::fs::read(&path).unwrap();
    // Aim at a real column block rather than guessing an offset: the directory
    // says exactly where the temperature column starts.
    let at = {
        let store = ColumnStore::open(&dir, schema(), Options::default()).unwrap();
        store.segments()[0].column_meta(1).offset as usize
    };
    bytes[at + 6] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();

    let store = ColumnStore::open(&dir, schema(), Options::default()).unwrap();
    let result = store.get_row(b"r050");
    assert!(result.is_err(), "a checksum mismatch must be an error, not a row: {result:?}");
}

#[test]
fn empty_stores_and_empty_queries_behave() {
    let store = ColumnStore::open(&scratch("empty"), schema(), Options::default()).unwrap();
    assert_eq!(store.row_count().unwrap(), 0);
    assert_eq!(store.keys().unwrap().len(), 0);
    assert_eq!(store.get_row(b"nothing").unwrap(), None);
    let result = store.aggregate(1, None).unwrap();
    assert_eq!(result.count, 0);
    assert_eq!(result.sum, 0);
    assert_eq!(result.min, None);
}

#[test]
fn fsync_per_write_recovers_the_same_rows() {
    let dir = scratch("fsync");
    let options = Options { wal_sync: WalSync::EveryWrite, ..Options::default() };
    {
        let mut store = ColumnStore::open(&dir, schema(), options).unwrap();
        for i in 0..64u32 {
            store
                .insert(format!("r{i:02}").as_bytes(), vec![text("lagos"), Value::Int(i as i64)])
                .unwrap();
        }
    }
    let store = ColumnStore::open(&dir, schema(), options).unwrap();
    assert_eq!(store.row_count().unwrap(), 64);
}

#[test]
fn the_kv_view_and_the_row_view_agree() {
    let dir = scratch("kv_view");
    let mut store = ColumnStore::open_kv(&dir, Options::tiny()).unwrap();
    store.set(b"k", b"v").unwrap();
    store.flush().unwrap();

    assert_eq!(store.get(b"k").unwrap(), Some(b"v".to_vec()));
    assert_eq!(store.get_row(b"k").unwrap().unwrap()[0], Value::Text(b"v".to_vec()));
}
