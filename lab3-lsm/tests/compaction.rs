//! The tree's structural rules, and the one bug they exist to prevent.
//!
//! A resurrected value is the nastiest failure an LSM can have: the store keeps
//! serving reads, the tests keep passing, and one day a key you deleted comes
//! back because a compaction dropped its tombstone while an older copy of the
//! value was still sitting on a level below. Most of this file is about that.

use lab3_lsm::{Lsm, MAX_LEVELS, Options};
use shared::KvStore;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab3_compaction_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn l0_is_drained_by_the_trigger() {
    let options = Options { l0_trigger: 3, ..Options::tiny() };
    let mut store = Lsm::with_options(&scratch("trigger"), options).unwrap();
    for i in 0..600u32 {
        store.set(format!("k{i:04}").as_bytes(), b"value").unwrap();
    }
    store.flush().unwrap();

    assert!(store.tables_on(0) < options.l0_trigger, "L0 grew past its trigger");
    assert!(store.tables_on(1) > 0, "nothing reached L1");
}

#[test]
fn levels_below_l0_never_overlap() {
    let options = Options { target_file_bytes: 1024, ..Options::tiny() };
    let mut store = Lsm::with_options(&scratch("disjoint"), options).unwrap();

    // Interleaved key order, so a naive compaction would produce overlapping
    // outputs unless the merge really is sorted.
    for round in 0..6u32 {
        for i in 0..200u32 {
            let key = format!("k{:04}", (i * 7 + round) % 1000);
            store.set(key.as_bytes(), format!("r{round}").as_bytes()).unwrap();
        }
        store.flush().unwrap();
        store.check_levels().unwrap();
    }
    store.compact().unwrap();
    store.check_levels().unwrap();
}

#[test]
fn a_deleted_key_does_not_come_back() {
    let options = Options { target_file_bytes: 2048, ..Options::tiny() };
    let dir = scratch("resurrection");
    let mut store = Lsm::with_options(&dir, options).unwrap();

    // Push a value down to a deep level first, so its tombstone will later have
    // to travel past several levels to catch up with it.
    for i in 0..2000u32 {
        store.set(format!("k{i:05}").as_bytes(), b"the original value").unwrap();
    }
    store.compact().unwrap();
    assert!(store.depth() >= 1);

    for i in 0..1000u32 {
        store.delete(format!("k{i:05}").as_bytes()).unwrap();
    }
    store.compact().unwrap();

    for i in 0..1000u32 {
        assert_eq!(
            store.get(format!("k{i:05}").as_bytes()).unwrap(),
            None,
            "k{i:05} came back from the dead"
        );
    }
    for i in 1000..2000u32 {
        assert_eq!(
            store.get(format!("k{i:05}").as_bytes()).unwrap(),
            Some(b"the original value".to_vec())
        );
    }

    // ...and it stays dead across a restart, which is when a lost tombstone
    // usually shows itself.
    let reopened = Lsm::with_options(&dir, options).unwrap();
    assert_eq!(reopened.get(b"k00000").unwrap(), None);
    assert_eq!(reopened.key_count().unwrap(), 1000);
}

#[test]
fn a_tombstone_is_kept_while_anything_below_could_hold_the_key() {
    let dir = scratch("keep_tombstone");
    let options = Options { target_file_bytes: 1024, ..Options::tiny() };
    let mut store = Lsm::with_options(&dir, options).unwrap();

    // Fill several levels so that a compaction from L0 into L1 is *not* the
    // bottom of the tree.
    for i in 0..4000u32 {
        store.set(format!("k{i:05}").as_bytes(), b"payload payload payload").unwrap();
    }
    store.compact().unwrap();
    let deep = store.depth();
    assert!(deep >= 2, "expected a tree at least 3 levels deep, got depth {deep}");

    store.delete(b"k00000").unwrap();
    store.flush().unwrap();
    assert_eq!(store.get(b"k00000").unwrap(), None);

    // Every compaction from here on must still return None, no matter how many
    // times the tombstone is rewritten on its way down.
    for _ in 0..3 {
        store.compact().unwrap();
        assert_eq!(store.get(b"k00000").unwrap(), None, "the tombstone was dropped too early");
    }
}

#[test]
fn full_compaction_reclaims_the_dead_weight() {
    let dir = scratch("reclaim");
    let mut store = Lsm::with_options(&dir, Options::tiny()).unwrap();

    for i in 0..1000u32 {
        store.set(format!("k{i:04}").as_bytes(), b"original").unwrap();
    }
    for i in 0..1000u32 {
        store.set(format!("k{i:04}").as_bytes(), b"rewritten, and rather longer").unwrap();
    }
    for i in 0..500u32 {
        store.delete(format!("k{i:04}").as_bytes()).unwrap();
    }
    store.flush().unwrap();

    let before = store.disk_bytes();
    let report = store.full_compact().unwrap();
    let after = store.disk_bytes();

    assert!(after < before, "full compaction reclaimed nothing: {before} -> {after}");
    assert!(report.records_out < report.records_in);
    assert!(report.dropped_tombstones);
    assert_eq!(store.key_count().unwrap(), 500);

    // Every tombstone is gone, because there is nothing left underneath for a
    // resurrected value to come back from.
    assert_eq!(store.record_count(), 500);
}

#[test]
fn compaction_streams_rather_than_materialising() {
    // The claim lab 2 could not make: compacting a store costs memory
    // proportional to the number of *inputs*, not the number of records. There
    // is no direct way to assert "did not allocate", so this asserts the shape
    // that makes it true - a merge over many inputs, each contributing a stream,
    // producing a store far larger than any single buffer in the process.
    let options = Options { memtable_bytes: 8 * 1024, target_file_bytes: 4 * 1024, ..Options::tiny() };
    let mut store = Lsm::with_options(&scratch("streaming"), options).unwrap();

    let value = vec![b'x'; 200];
    for i in 0..5000u32 {
        store.set(format!("k{i:06}").as_bytes(), &value).unwrap();
    }
    store.compact().unwrap();

    assert!(store.disk_bytes() > 500_000, "expected a store larger than any single buffer");
    assert!(store.table_count() > 4, "expected the data spread over many tables");
    assert_eq!(store.key_count().unwrap(), 5000);
}

#[test]
fn the_tree_stays_shallower_than_its_depth_limit() {
    let options = Options { level_ratio: 2, l1_bytes: 4 * 1024, ..Options::tiny() };
    let mut store = Lsm::with_options(&scratch("depth"), options).unwrap();
    for i in 0..6000u32 {
        store.set(format!("k{i:06}").as_bytes(), b"value").unwrap();
    }
    store.compact().unwrap();
    assert!(store.depth() < MAX_LEVELS, "the tree grew past MAX_LEVELS");
    store.check_levels().unwrap();
}

#[test]
fn overwrites_collapse_to_the_newest() {
    let mut store = Lsm::with_options(&scratch("overwrite"), Options::tiny()).unwrap();
    for round in 0..20u32 {
        for i in 0..100u32 {
            store.set(format!("k{i:03}").as_bytes(), format!("round{round}").as_bytes()).unwrap();
        }
        store.flush().unwrap();
    }
    store.full_compact().unwrap();

    for i in 0..100u32 {
        assert_eq!(
            store.get(format!("k{i:03}").as_bytes()).unwrap(),
            Some(b"round19".to_vec()),
            "k{i:03} kept an older round"
        );
    }
    // 20 rounds x 100 keys written, 100 keys left.
    assert_eq!(store.record_count(), 100);
}

#[test]
fn bloom_filters_keep_absent_reads_off_the_disk() {
    let options = Options { auto_compact: false, ..Options::tiny() };
    let mut store = Lsm::with_options(&scratch("bloom"), options).unwrap();
    // Only the even keys exist. The odd ones we look up later fall *between*
    // them, so every table's key range contains them and the cheap range check
    // cannot reject a single one. Whatever savings show up are the filter's.
    for i in (0..4000u32).step_by(2) {
        store.set(format!("key{i:05}").as_bytes(), b"v").unwrap();
    }
    store.flush().unwrap();
    assert!(store.tables_on(0) > 1, "want several L0 tables, all of which must be checked");

    for i in (1..4000u32).step_by(2) {
        assert_eq!(store.get(format!("key{i:05}").as_bytes()).unwrap(), None);
    }

    let metrics = store.metrics().snapshot();
    assert!(
        metrics.bloom_skips > 10 * metrics.table_reads,
        "filters skipped {} tables but {} were still read",
        metrics.bloom_skips,
        metrics.table_reads
    );
    // The false positives are the filter being wrong, which is allowed - it just
    // has to be rare. Every table read here was one.
    assert_eq!(metrics.table_reads, metrics.bloom_false_positives);
}
