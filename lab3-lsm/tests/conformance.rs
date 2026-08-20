//! The shared suite, run at settings that actually force the tree to be a tree.
//!
//! Running it once at the default options proves very little: everything stays
//! in the memtable and a plain `BTreeMap` would pass. The tiny options below are
//! the point - they make the suite flush repeatedly, pile up L0, trigger
//! compactions, and push data down through several levels, so every answer has
//! to come back out of a table file that has been rewritten more than once.

use lab3_lsm::{Lsm, Options};
use shared::run_suite;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab3_conformance_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn passes_shared_suite_in_memory() {
    // A memtable big enough to hold everything: no table ever gets written.
    let options = Options { memtable_bytes: usize::MAX, ..Options::default() };
    let mut store = Lsm::with_options(&scratch("mem"), options).unwrap();
    run_suite(&mut store);
}

#[test]
fn passes_shared_suite_across_levels() {
    let mut store = Lsm::with_options(&scratch("levels"), Options::tiny()).unwrap();
    run_suite(&mut store);
    // The suite writes ~1000 keys; at a 4 KiB memtable that has to have left L0.
    assert!(store.depth() >= 1, "the suite should have pushed data below L0");
}

#[test]
fn passes_shared_suite_with_tiny_tables() {
    // Files cut every 1 KiB, so a level holds many small tables and the
    // disjointness bookkeeping is exercised on every compaction.
    let options = Options {
        memtable_bytes: 2 * 1024,
        target_file_bytes: 1024,
        l1_bytes: 8 * 1024,
        level_ratio: 3,
        l0_trigger: 2,
        ..Options::default()
    };
    let mut store = Lsm::with_options(&scratch("small_files"), options).unwrap();
    run_suite(&mut store);
    store.check_levels().unwrap();
}

#[test]
fn passes_shared_suite_without_bloom_filters() {
    // Filters must be a pure optimisation: turning them off may cost reads, and
    // may not change a single answer.
    let options = Options { bloom_bits_per_key: 0, ..Options::tiny() };
    let mut store = Lsm::with_options(&scratch("no_bloom"), options).unwrap();
    run_suite(&mut store);
}

#[test]
fn passes_shared_suite_after_full_compaction() {
    let dir = scratch("compacted");
    let mut store = Lsm::with_options(&dir, Options::tiny()).unwrap();
    run_suite(&mut store);
    store.full_compact().unwrap();
    // Compaction must not change a single answer.
    run_suite(&mut store);
}

#[test]
fn passes_shared_suite_with_compaction_disabled() {
    // Nothing ever leaves L0, so every read walks the whole pile. Slow, and
    // exactly as correct.
    let options = Options { auto_compact: false, ..Options::tiny() };
    let mut store = Lsm::with_options(&scratch("no_compact"), options).unwrap();
    run_suite(&mut store);
    assert!(store.tables_on(0) > 1, "expected L0 to pile up with compaction off");
}
