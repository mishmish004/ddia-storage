//! Reopen coverage: the gap that let the original engine pass its tests while
//! losing every flushed write.
//!
//! The shared suite never drops the store, so a memtable-only implementation
//! satisfies it completely. Every test here either forces a flush or reopens
//! from disk, which is where correctness actually lives.

use lab2_sstable::SSTable;
use shared::KvStore;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab2_durability_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn value_survives_a_flush() {
    let mut store = SSTable::new(&scratch("flush"), usize::MAX).unwrap();
    store.set(b"k1", b"v1").unwrap();
    store.flush().unwrap();
    assert_eq!(store.get(b"k1").unwrap(), Some(b"v1".to_vec()));
}

#[test]
fn buffer_limit_actually_triggers_flushes() {
    let dir = scratch("limit");
    let mut store = SSTable::new(&dir, 4).unwrap();
    for i in 0..100u32 {
        store.set(format!("k{i:03}").as_bytes(), b"v").unwrap();
    }
    assert!(store.segment_count() > 0, "limit=4 with 100 writes produced no segments");
    assert!(store.memtable_len() < 4, "memtable should have been drained");
}

#[test]
fn data_survives_reopen() {
    let dir = scratch("reopen");
    {
        let mut store = SSTable::new(&dir, 4).unwrap();
        for i in 0..50u32 {
            store.set(format!("key{i}").as_bytes(), format!("val{i}").as_bytes()).unwrap();
        }
        store.sync().unwrap();
    }

    let store = SSTable::new(&dir, 4).unwrap();
    for i in 0..50u32 {
        assert_eq!(
            store.get(format!("key{i}").as_bytes()).unwrap(),
            Some(format!("val{i}").into_bytes()),
            "key{i} did not survive reopen"
        );
    }
}

#[test]
fn reopen_does_not_clobber_existing_segments() {
    let dir = scratch("no_clobber");
    {
        let mut store = SSTable::new(&dir, 1).unwrap();
        store.set(b"first", b"1").unwrap();
        store.sync().unwrap();
    }
    // A second run must allocate fresh segment ids, not append into 000001.seg.
    {
        let mut store = SSTable::new(&dir, 1).unwrap();
        store.set(b"second", b"2").unwrap();
        store.sync().unwrap();
    }

    let store = SSTable::new(&dir, 1).unwrap();
    assert_eq!(store.get(b"first").unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get(b"second").unwrap(), Some(b"2".to_vec()));
}

#[test]
fn newer_segment_shadows_older() {
    let dir = scratch("shadow");
    let mut store = SSTable::new(&dir, usize::MAX).unwrap();
    store.set(b"k", b"old").unwrap();
    store.flush().unwrap();
    store.set(b"k", b"new").unwrap();
    store.flush().unwrap();
    assert_eq!(store.get(b"k").unwrap(), Some(b"new".to_vec()));
}

#[test]
fn tombstone_in_segment_shadows_older_value() {
    let dir = scratch("tombstone");
    let mut store = SSTable::new(&dir, usize::MAX).unwrap();
    store.set(b"k", b"v").unwrap();
    store.flush().unwrap();
    store.delete(b"k").unwrap();
    store.flush().unwrap();

    // The delete must win from disk, not just from the memtable.
    assert_eq!(store.get(b"k").unwrap(), None, "tombstone did not shadow the older segment");
    let reopened = SSTable::new(&dir, usize::MAX).unwrap();
    assert_eq!(reopened.get(b"k").unwrap(), None, "tombstone did not survive reopen");
}

#[test]
fn compaction_preserves_deletes_and_reclaims_space() {
    let dir = scratch("compact");
    let mut store = SSTable::new(&dir, 8).unwrap();
    for i in 0..200u32 {
        store.set(format!("k{i:03}").as_bytes(), b"original").unwrap();
    }
    for i in 0..200u32 {
        store.set(format!("k{i:03}").as_bytes(), b"rewritten-much-longer-value").unwrap();
    }
    for i in 0..100u32 {
        store.delete(format!("k{i:03}").as_bytes()).unwrap();
    }
    store.flush().unwrap();

    let before = store.disk_bytes().unwrap();
    store.compact().unwrap();
    let after = store.disk_bytes().unwrap();

    assert_eq!(store.segment_count(), 1, "full compaction should leave one segment");
    assert!(after < before, "compaction reclaimed nothing: {before} -> {after}");

    for i in 0..100u32 {
        assert_eq!(store.get(format!("k{i:03}").as_bytes()).unwrap(), None, "k{i:03} came back");
    }
    for i in 100..200u32 {
        assert_eq!(
            store.get(format!("k{i:03}").as_bytes()).unwrap(),
            Some(b"rewritten-much-longer-value".to_vec())
        );
    }

    // and the merged segment is what a fresh process sees
    let reopened = SSTable::new(&dir, 8).unwrap();
    assert_eq!(reopened.get(b"k000").unwrap(), None);
    assert_eq!(reopened.get(b"k150").unwrap(), Some(b"rewritten-much-longer-value".to_vec()));
}

#[test]
fn keys_lists_live_keys_across_segments() {
    let dir = scratch("keys");
    let mut store = SSTable::new(&dir, 2).unwrap();
    store.set(b"a", b"1").unwrap();
    store.set(b"b", b"2").unwrap();
    store.set(b"c", b"3").unwrap();
    store.delete(b"b").unwrap();
    store.flush().unwrap();

    let keys = store.keys().unwrap();
    assert_eq!(keys, vec![b"a".to_vec(), b"c".to_vec()], "deleted key must not be listed");
    assert_eq!(store.key_count().unwrap(), 2);
}

#[test]
fn binary_keys_survive_the_sparse_index() {
    let dir = scratch("binary");
    let mut store = SSTable::new(&dir, 3).unwrap();
    // Byte-ordered keys that are not valid UTF-8, spanning the stride boundary.
    for i in 0..64u8 {
        store.set(&[0u8, 255, i], &[i, 254]).unwrap();
    }
    store.flush().unwrap();
    let reopened = SSTable::new(&dir, 3).unwrap();
    for i in 0..64u8 {
        assert_eq!(reopened.get(&[0u8, 255, i]).unwrap(), Some(vec![i, 254]));
    }
    assert_eq!(reopened.get(&[0u8, 255, 200]).unwrap(), None);
}
