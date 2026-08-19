//! Crash-recovery coverage for the write-ahead log.
//!
//! Dropping an `SSTable` without flushing models a process that died: the
//! memtable is gone, and only what reached the log can come back. Before the WAL
//! existed every test in here would lose data.

use lab2_sstable::{SSTable, WalSync};
use shared::KvStore;
use std::fs::OpenOptions;
use std::io::Write;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab2_wal_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn unflushed_writes_survive_a_crash() {
    let dir = scratch("unflushed");
    {
        let mut store = SSTable::new(&dir, usize::MAX).unwrap();
        store.set(b"k1", b"v1").unwrap();
        store.set(b"k2", b"v2").unwrap();
        // No flush, no sync, no clean shutdown - the process simply vanishes.
        assert_eq!(store.segment_count(), 0, "nothing should have reached a segment");
    }

    let store = SSTable::new(&dir, usize::MAX).unwrap();
    assert_eq!(store.get(b"k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(store.get(b"k2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(store.memtable_len(), 2, "records should be back in the memtable");
}

#[test]
fn unflushed_deletes_survive_a_crash() {
    let dir = scratch("deletes");
    {
        let mut store = SSTable::new(&dir, usize::MAX).unwrap();
        store.set(b"k", b"v").unwrap();
        store.flush().unwrap(); // the value is in a segment
        store.delete(b"k").unwrap(); // the tombstone is only in the WAL
    }

    // A delete that is not replayed is a resurrected value - the nastiest way
    // for a WAL to be wrong.
    let store = SSTable::new(&dir, usize::MAX).unwrap();
    assert_eq!(store.get(b"k").unwrap(), None, "the delete came back undone");
}

#[test]
fn overwrites_replay_in_order() {
    let dir = scratch("order");
    {
        let mut store = SSTable::new(&dir, usize::MAX).unwrap();
        store.set(b"k", b"first").unwrap();
        store.set(b"k", b"second").unwrap();
        store.set(b"k", b"third").unwrap();
    }
    let store = SSTable::new(&dir, usize::MAX).unwrap();
    assert_eq!(store.get(b"k").unwrap(), Some(b"third".to_vec()));
}

#[test]
fn flush_discards_the_log() {
    let dir = scratch("discard");
    let mut store = SSTable::new(&dir, usize::MAX).unwrap();
    store.set(b"k", b"v").unwrap();
    assert!(store.wal_bytes().unwrap() > 0, "the write should be logged");

    store.flush().unwrap();
    assert_eq!(store.wal_bytes().unwrap(), 0, "a flushed log should be reset");

    // and the data is still there, now from the segment
    assert_eq!(store.get(b"k").unwrap(), Some(b"v".to_vec()));
}

#[test]
fn log_does_not_grow_without_bound() {
    let dir = scratch("bounded");
    let mut store = SSTable::new(&dir, 8).unwrap();
    for i in 0..500u32 {
        store.set(format!("k{i:04}").as_bytes(), b"value").unwrap();
    }
    // Each flush truncates, so the log tracks the memtable, not the history.
    assert!(
        store.wal_bytes().unwrap() < 8 * 64,
        "wal grew to {} bytes with a limit of 8 entries",
        store.wal_bytes().unwrap()
    );
}

#[test]
fn torn_tail_is_dropped_not_fatal() {
    let dir = scratch("torn");
    {
        let mut store = SSTable::new(&dir, usize::MAX).unwrap();
        store.set(b"good1", b"v1").unwrap();
        store.set(b"good2", b"v2").unwrap();
        store.sync().unwrap();
    }

    // Simulate a crash partway through a third append: a header claiming a big
    // record, with almost none of it actually written.
    {
        let wal = SSTable::new(&dir, usize::MAX).unwrap().wal_path().to_path_buf();
        let mut f = OpenOptions::new().append(true).open(&wal).unwrap();
        f.write_all(&(9999u32).to_le_bytes()).unwrap(); // key_len
        f.write_all(&(9999u32).to_le_bytes()).unwrap(); // value_len
        f.write_all(b"trunc").unwrap(); // ...and then the power went out
        f.sync_all().unwrap();
    }

    // Opening must succeed, keep the complete records, and drop the fragment.
    let store = SSTable::new(&dir, usize::MAX).unwrap();
    assert_eq!(store.get(b"good1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(store.get(b"good2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(store.memtable_len(), 2, "the torn record should not have replayed");

    // The fragment is truncated away, so it cannot confuse a later replay.
    let store2 = SSTable::new(&dir, usize::MAX).unwrap();
    assert_eq!(store2.memtable_len(), 2);
}

#[test]
fn empty_log_opens_cleanly() {
    let dir = scratch("empty");
    let store = SSTable::new(&dir, usize::MAX).unwrap();
    assert_eq!(store.memtable_len(), 0);
    assert_eq!(store.wal_bytes().unwrap(), 0);
}

#[test]
fn fsync_policy_recovers_the_same_data() {
    let dir = scratch("fsync");
    {
        let mut store = SSTable::with_sync(&dir, usize::MAX, WalSync::EveryWrite).unwrap();
        for i in 0..64u32 {
            store.set(format!("k{i}").as_bytes(), format!("v{i}").as_bytes()).unwrap();
        }
    }
    let store = SSTable::with_sync(&dir, usize::MAX, WalSync::EveryWrite).unwrap();
    for i in 0..64u32 {
        assert_eq!(
            store.get(format!("k{i}").as_bytes()).unwrap(),
            Some(format!("v{i}").into_bytes())
        );
    }
}

#[test]
fn recovery_mixes_segments_and_log() {
    let dir = scratch("mixed");
    {
        let mut store = SSTable::new(&dir, 4).unwrap();
        // 10 writes at limit 4 leaves 2 segments plus 2 entries still in the log.
        for i in 0..10u32 {
            store.set(format!("k{i}").as_bytes(), format!("v{i}").as_bytes()).unwrap();
        }
        assert!(store.segment_count() > 0 && store.memtable_len() > 0);
    }
    let store = SSTable::new(&dir, 4).unwrap();
    for i in 0..10u32 {
        assert_eq!(
            store.get(format!("k{i}").as_bytes()).unwrap(),
            Some(format!("v{i}").into_bytes()),
            "k{i} lost across the segment/log boundary"
        );
    }
}

#[test]
fn binary_payloads_round_trip_through_the_log() {
    let dir = scratch("binary");
    {
        let mut store = SSTable::new(&dir, usize::MAX).unwrap();
        store.set(&[0u8, 255, 1], &[]).unwrap(); // empty value
        store.set(b"tomb", b"x").unwrap();
        store.delete(b"tomb").unwrap();
        store.set(&[0xff, 0xfe], &[0, 0, 0, 42]).unwrap();
    }
    let store = SSTable::new(&dir, usize::MAX).unwrap();
    assert_eq!(store.get(&[0u8, 255, 1]).unwrap(), Some(Vec::new()));
    assert_eq!(store.get(b"tomb").unwrap(), None);
    assert_eq!(store.get(&[0xff, 0xfe]).unwrap(), Some(vec![0, 0, 0, 42]));
}
