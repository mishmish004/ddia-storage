//! Reopen coverage: what survives when the process goes away.
//!
//! The shared suite never drops the store, so an engine that kept everything in
//! a `BTreeMap` would satisfy it completely. Every test here either forces data
//! onto the disk or reopens from it, which is where correctness actually lives.

use lab3_lsm::{Lsm, Options};
use shared::KvStore;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab3_durability_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn tiny() -> Options {
    Options::tiny()
}

#[test]
fn value_survives_a_flush() {
    let mut store = Lsm::with_options(&scratch("flush"), tiny()).unwrap();
    store.set(b"k1", b"v1").unwrap();
    store.flush().unwrap();
    assert_eq!(store.memtable_len(), 0, "flush should have drained the memtable");
    assert_eq!(store.get(b"k1").unwrap(), Some(b"v1".to_vec()));
}

#[test]
fn data_survives_reopen() {
    let dir = scratch("reopen");
    {
        let mut store = Lsm::with_options(&dir, tiny()).unwrap();
        for i in 0..500u32 {
            store.set(format!("key{i:04}").as_bytes(), format!("val{i}").as_bytes()).unwrap();
        }
        store.sync().unwrap();
    }

    let store = Lsm::with_options(&dir, tiny()).unwrap();
    for i in 0..500u32 {
        assert_eq!(
            store.get(format!("key{i:04}").as_bytes()).unwrap(),
            Some(format!("val{i}").into_bytes()),
            "key{i:04} did not survive reopen"
        );
    }
}

#[test]
fn reopen_restores_the_level_shape() {
    let dir = scratch("shape");
    let (depth, tables) = {
        let mut store = Lsm::with_options(&dir, tiny()).unwrap();
        for i in 0..800u32 {
            store.set(format!("k{i:04}").as_bytes(), b"some value or other").unwrap();
        }
        store.flush().unwrap();
        (store.depth(), store.table_count())
    };
    assert!(depth >= 1, "expected data below L0");

    // The manifest, not the file names, is what remembers which level a table
    // is on. Without it this would come back as a flat pile of L0 tables.
    let store = Lsm::with_options(&dir, tiny()).unwrap();
    assert_eq!(store.depth(), depth, "levels did not survive reopen");
    assert_eq!(store.table_count(), tables);
    store.check_levels().unwrap();
}

#[test]
fn reopen_does_not_reuse_a_live_table_id() {
    let dir = scratch("ids");
    {
        let mut store = Lsm::with_options(&dir, tiny()).unwrap();
        store.set(b"first", b"1").unwrap();
        store.flush().unwrap();
    }
    {
        let mut store = Lsm::with_options(&dir, tiny()).unwrap();
        store.set(b"second", b"2").unwrap();
        store.flush().unwrap();
    }

    let store = Lsm::with_options(&dir, tiny()).unwrap();
    assert_eq!(store.get(b"first").unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get(b"second").unwrap(), Some(b"2".to_vec()));
    assert_eq!(store.tables_on(0), 2, "the second run wrote over the first run's table");
}

#[test]
fn newer_table_shadows_older() {
    let dir = scratch("shadow");
    let options = Options { auto_compact: false, ..tiny() };
    let mut store = Lsm::with_options(&dir, options).unwrap();
    store.set(b"k", b"old").unwrap();
    store.flush().unwrap();
    store.set(b"k", b"new").unwrap();
    store.flush().unwrap();

    assert_eq!(store.tables_on(0), 2, "both writes should be in separate L0 tables");
    assert_eq!(store.get(b"k").unwrap(), Some(b"new".to_vec()));
}

#[test]
fn tombstone_in_a_table_shadows_an_older_value() {
    let dir = scratch("tombstone");
    let options = Options { auto_compact: false, ..tiny() };
    let mut store = Lsm::with_options(&dir, options).unwrap();
    store.set(b"k", b"v").unwrap();
    store.flush().unwrap();
    store.delete(b"k").unwrap();
    store.flush().unwrap();

    assert_eq!(store.get(b"k").unwrap(), None, "the tombstone did not shadow the older table");
    let reopened = Lsm::with_options(&dir, options).unwrap();
    assert_eq!(reopened.get(b"k").unwrap(), None, "the tombstone did not survive reopen");
}

#[test]
fn an_orphan_table_is_swept_on_open() {
    let dir = scratch("orphan");
    {
        let mut store = Lsm::with_options(&dir, tiny()).unwrap();
        store.set(b"k", b"v").unwrap();
        store.flush().unwrap();
    }

    // A compaction that wrote its output and died before committing the
    // manifest leaves a file exactly like this one.
    let orphan = dir.join("0000009999.sst");
    std::fs::write(&orphan, b"not even a valid table").unwrap();

    let store = Lsm::with_options(&dir, tiny()).unwrap();
    assert!(!orphan.exists(), "an uncommitted table should be swept away on open");
    assert_eq!(store.get(b"k").unwrap(), Some(b"v".to_vec()));
}

#[test]
fn a_manifest_naming_a_missing_table_is_an_error() {
    let dir = scratch("missing");
    {
        let mut store = Lsm::with_options(&dir, tiny()).unwrap();
        store.set(b"k", b"v").unwrap();
        store.flush().unwrap();
    }

    // Delete a committed table behind the store's back. This is real data loss,
    // and opening anyway - quietly serving a store that forgot a level - would
    // be far worse than refusing.
    let table = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|e| e == "sst"))
        .expect("a table should exist");
    std::fs::remove_file(&table).unwrap();

    assert!(Lsm::with_options(&dir, tiny()).is_err(), "a missing committed table must not open");
}

#[test]
fn a_corrupt_record_is_reported_not_served() {
    let dir = scratch("corrupt");
    {
        let mut store = Lsm::with_options(&dir, tiny()).unwrap();
        store.set(b"key-one", b"the original value").unwrap();
        store.flush().unwrap();
    }

    // Flip a byte in the middle of the data section: a value that is the right
    // length and the wrong bytes. Lab 2 had no way to notice this.
    let table = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|e| e == "sst"))
        .unwrap();
    let mut bytes = std::fs::read(&table).unwrap();
    bytes[20] ^= 0xFF;
    std::fs::write(&table, &bytes).unwrap();

    let store = Lsm::with_options(&dir, tiny()).unwrap();
    let result = store.get(b"key-one");
    assert!(result.is_err(), "a checksum mismatch must be an error, not a value: {result:?}");
}

#[test]
fn binary_keys_survive_the_whole_tree() {
    let dir = scratch("binary");
    {
        let mut store = Lsm::with_options(&dir, tiny()).unwrap();
        for i in 0..=255u8 {
            store.set(&[0u8, 255, i], &[i, 254, i]).unwrap();
        }
        store.flush().unwrap();
    }
    let store = Lsm::with_options(&dir, tiny()).unwrap();
    for i in 0..=255u8 {
        assert_eq!(store.get(&[0u8, 255, i]).unwrap(), Some(vec![i, 254, i]));
    }
    assert_eq!(store.get(&[0u8, 254, 0]).unwrap(), None);
}

#[test]
fn keys_lists_live_keys_across_the_tree() {
    let dir = scratch("keys");
    let mut store = Lsm::with_options(&dir, tiny()).unwrap();
    for i in 0..300u32 {
        store.set(format!("k{i:03}").as_bytes(), b"v").unwrap();
    }
    for i in 0..150u32 {
        store.delete(format!("k{i:03}").as_bytes()).unwrap();
    }
    store.flush().unwrap();

    let keys = store.keys().unwrap();
    assert_eq!(keys.len(), 150, "deleted keys must not be listed");
    assert_eq!(keys[0], b"k150".to_vec());
    assert_eq!(store.key_count().unwrap(), 150);

    // Sorted, globally, across every level - not merely within a table.
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(keys, sorted);
}
