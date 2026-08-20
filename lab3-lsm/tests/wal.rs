//! Crash recovery, and the checksum lab 2 did not have.
//!
//! Dropping an `Lsm` without flushing models a process that died: the memtable
//! is gone, and only what reached the log can come back.
//!
//! The last two tests are the new ones. Lab 2's replay could only notice a
//! *short* tail; a tail that was the right length and the wrong bytes replayed
//! as if it were real. With a CRC per record, it does not.

use lab3_lsm::{Lsm, Options, WalSync};
use shared::KvStore;
use std::fs::OpenOptions;
use std::io::Write;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab3_wal_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn roomy() -> Options {
    // A memtable nothing will ever fill, so a flush only happens when asked for.
    Options { memtable_bytes: usize::MAX, ..Options::default() }
}

#[test]
fn unflushed_writes_survive_a_crash() {
    let dir = scratch("unflushed");
    {
        let mut store = Lsm::with_options(&dir, roomy()).unwrap();
        store.set(b"k1", b"v1").unwrap();
        store.set(b"k2", b"v2").unwrap();
        // No flush, no sync, no clean shutdown - the process simply vanishes.
        assert_eq!(store.table_count(), 0, "nothing should have reached a table");
    }

    let store = Lsm::with_options(&dir, roomy()).unwrap();
    assert_eq!(store.get(b"k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(store.get(b"k2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(store.memtable_len(), 2, "records should be back in the memtable");
}

#[test]
fn unflushed_deletes_survive_a_crash() {
    let dir = scratch("deletes");
    {
        let mut store = Lsm::with_options(&dir, roomy()).unwrap();
        store.set(b"k", b"v").unwrap();
        store.flush().unwrap(); // the value is in a table
        store.delete(b"k").unwrap(); // the tombstone is only in the log
    }

    // A delete that is not replayed is a resurrected value - the nastiest way
    // for a write-ahead log to be wrong.
    let store = Lsm::with_options(&dir, roomy()).unwrap();
    assert_eq!(store.get(b"k").unwrap(), None, "the delete came back undone");
}

#[test]
fn overwrites_replay_in_order() {
    let dir = scratch("order");
    {
        let mut store = Lsm::with_options(&dir, roomy()).unwrap();
        store.set(b"k", b"first").unwrap();
        store.set(b"k", b"second").unwrap();
        store.set(b"k", b"third").unwrap();
    }
    let store = Lsm::with_options(&dir, roomy()).unwrap();
    assert_eq!(store.get(b"k").unwrap(), Some(b"third".to_vec()));
}

#[test]
fn flush_discards_the_log() {
    let dir = scratch("discard");
    let mut store = Lsm::with_options(&dir, roomy()).unwrap();
    store.set(b"k", b"v").unwrap();
    assert!(store.wal_bytes().unwrap() > 0, "the write should be logged");

    store.flush().unwrap();
    assert_eq!(store.wal_bytes().unwrap(), 0, "a flushed log should be reset");
    assert_eq!(store.get(b"k").unwrap(), Some(b"v".to_vec()));
}

#[test]
fn the_log_tracks_the_memtable_not_the_history() {
    let dir = scratch("bounded");
    let options = Options { memtable_bytes: 2 * 1024, ..Options::default() };
    let mut store = Lsm::with_options(&dir, options).unwrap();
    for i in 0..5000u32 {
        store.set(format!("k{i:05}").as_bytes(), b"value").unwrap();
    }
    // Each flush truncates the log, so its size is bounded by the memtable's -
    // not by everything ever written.
    assert!(
        store.wal_bytes().unwrap() < 8 * 1024,
        "the log grew to {} bytes behind a 2 KiB memtable",
        store.wal_bytes().unwrap()
    );
}

#[test]
fn a_short_tail_is_dropped_not_fatal() {
    let dir = scratch("short_tail");
    {
        let mut store = Lsm::with_options(&dir, roomy()).unwrap();
        store.set(b"good1", b"v1").unwrap();
        store.set(b"good2", b"v2").unwrap();
        store.sync().unwrap();
    }

    // A crash partway through a third append: a header claiming a big record,
    // with almost none of it actually written.
    {
        let wal = dir.join("wal.log");
        let mut file = OpenOptions::new().append(true).open(&wal).unwrap();
        file.write_all(&0u32.to_le_bytes()).unwrap(); // crc
        file.write_all(&9999u32.to_le_bytes()).unwrap(); // key_len
        file.write_all(&9999u32.to_le_bytes()).unwrap(); // value_len
        file.write_all(b"trunc").unwrap(); // ...and then the power went out
        file.sync_all().unwrap();
    }

    let store = Lsm::with_options(&dir, roomy()).unwrap();
    assert_eq!(store.get(b"good1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(store.get(b"good2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(store.memtable_len(), 2, "the torn record should not have replayed");
    // Two records of 12 header bytes + 5 key + 2 value = 38, and nothing else.
    assert_eq!(store.wal_bytes().unwrap(), 38, "the fragment should have been truncated away");
}

#[test]
fn a_plausibly_sized_garbage_tail_is_caught_by_the_checksum() {
    let dir = scratch("garbage_tail");
    {
        let mut store = Lsm::with_options(&dir, roomy()).unwrap();
        store.set(b"good1", b"v1").unwrap();
        store.sync().unwrap();
    }

    // This is the tail lab 2 could not detect: every length is honest, the whole
    // record is present, and the bytes are simply not what was written. Only the
    // checksum can tell.
    {
        let wal = dir.join("wal.log");
        let mut file = OpenOptions::new().append(true).open(&wal).unwrap();
        file.write_all(&0xDEAD_BEEFu32.to_le_bytes()).unwrap(); // a crc that is not the crc
        file.write_all(&5u32.to_le_bytes()).unwrap();
        file.write_all(&2u32.to_le_bytes()).unwrap();
        file.write_all(b"bogus").unwrap();
        file.write_all(b"xx").unwrap();
        file.sync_all().unwrap();
    }

    let store = Lsm::with_options(&dir, roomy()).unwrap();
    assert_eq!(store.memtable_len(), 1, "a record failing its checksum must not replay");
    assert_eq!(store.get(b"bogus").unwrap(), None);
    assert_eq!(store.get(b"good1").unwrap(), Some(b"v1".to_vec()));
}

#[test]
fn corruption_in_the_middle_of_the_log_truncates_the_rest() {
    let dir = scratch("mid_corrupt");
    {
        let mut store = Lsm::with_options(&dir, roomy()).unwrap();
        for i in 0..10u32 {
            store.set(format!("k{i}").as_bytes(), b"value").unwrap();
        }
        store.sync().unwrap();
    }

    // Flip a byte inside the fifth record or so. Everything after it is dropped:
    // once we cannot trust where a record ends, we cannot trust where the next
    // one begins, so the log is only good up to the damage.
    {
        let wal = dir.join("wal.log");
        let mut bytes = std::fs::read(&wal).unwrap();
        let midpoint = bytes.len() / 2;
        bytes[midpoint] ^= 0xFF;
        std::fs::write(&wal, &bytes).unwrap();
    }

    let store = Lsm::with_options(&dir, roomy()).unwrap();
    let recovered = store.memtable_len();
    assert!(recovered > 0 && recovered < 10, "expected a prefix of the log, got {recovered}");
    assert_eq!(store.get(b"k0").unwrap(), Some(b"value".to_vec()));
}

#[test]
fn empty_log_opens_cleanly() {
    let store = Lsm::with_options(&scratch("empty"), roomy()).unwrap();
    assert_eq!(store.memtable_len(), 0);
    assert_eq!(store.wal_bytes().unwrap(), 0);
    assert_eq!(store.table_count(), 0);
}

#[test]
fn fsync_policy_recovers_the_same_data() {
    let dir = scratch("fsync");
    let options = Options { wal_sync: WalSync::EveryWrite, ..roomy() };
    {
        let mut store = Lsm::with_options(&dir, options).unwrap();
        for i in 0..64u32 {
            store.set(format!("k{i}").as_bytes(), format!("v{i}").as_bytes()).unwrap();
        }
    }
    let store = Lsm::with_options(&dir, options).unwrap();
    for i in 0..64u32 {
        assert_eq!(
            store.get(format!("k{i}").as_bytes()).unwrap(),
            Some(format!("v{i}").into_bytes())
        );
    }
}

#[test]
fn recovery_mixes_tables_and_log() {
    let dir = scratch("mixed");
    let options = Options { memtable_bytes: 512, ..Options::tiny() };
    {
        let mut store = Lsm::with_options(&dir, options).unwrap();
        for i in 0..200u32 {
            store.set(format!("k{i:04}").as_bytes(), format!("v{i}").as_bytes()).unwrap();
        }
        assert!(store.table_count() > 0 && store.memtable_len() > 0);
    }
    let store = Lsm::with_options(&dir, options).unwrap();
    for i in 0..200u32 {
        assert_eq!(
            store.get(format!("k{i:04}").as_bytes()).unwrap(),
            Some(format!("v{i}").into_bytes()),
            "k{i:04} was lost across the table/log boundary"
        );
    }
}

#[test]
fn binary_payloads_round_trip_through_the_log() {
    let dir = scratch("binary");
    {
        let mut store = Lsm::with_options(&dir, roomy()).unwrap();
        store.set(&[0u8, 255, 1], &[]).unwrap(); // empty value
        store.set(b"tomb", b"x").unwrap();
        store.delete(b"tomb").unwrap();
        store.set(&[0xff, 0xfe], &[0, 0, 0, 42]).unwrap();
    }
    let store = Lsm::with_options(&dir, roomy()).unwrap();
    assert_eq!(store.get(&[0u8, 255, 1]).unwrap(), Some(Vec::new()));
    assert_eq!(store.get(b"tomb").unwrap(), None);
    assert_eq!(store.get(&[0xff, 0xfe]).unwrap(), Some(vec![0, 0, 0, 42]));
}
