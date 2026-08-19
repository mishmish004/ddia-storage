//! The shared suite, run at memtable limits that actually force segments.
//!
//! Running it once at the default limit proves very little: everything stays in
//! the memtable and a `BTreeMap` would pass. The small limits below are the
//! point - they make the suite cross the flush boundary repeatedly, so reads
//! have to come back out of segment files.

use lab2_sstable::SSTable;
use shared::run_suite;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab2_conformance_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn passes_shared_suite_in_memory() {
    let mut store = SSTable::new(&scratch("mem"), usize::MAX).unwrap();
    run_suite(&mut store);
}

#[test]
fn passes_shared_suite_across_segments() {
    // Limit 4 turns the suite's 1000-key loop into 250+ segments.
    let mut store = SSTable::new(&scratch("segments"), 4).unwrap();
    run_suite(&mut store);
}

#[test]
fn passes_shared_suite_at_stride_boundary() {
    // 16 is SPARSE_STRIDE: every segment gets exactly one sparse entry, so the
    // scan-forward path runs at its longest.
    let mut store = SSTable::new(&scratch("stride"), 16).unwrap();
    run_suite(&mut store);
}

#[test]
fn passes_shared_suite_after_compaction() {
    let dir = scratch("compacted");
    let mut store = SSTable::new(&dir, 8).unwrap();
    run_suite(&mut store);
    store.compact().unwrap();
    // Compaction must not change a single answer.
    run_suite(&mut store);
}
