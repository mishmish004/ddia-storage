//! The shared suite, run against a column store.
//!
//! It passes, and it is meant to feel a little absurd. Every `get` here decodes
//! a whole column block to reach one row; every `set` buffers a row that will
//! later be transposed. A column store is not a key/value store, and running the
//! same suite that lab 1's hash log passed is the clearest way to see the
//! difference between *correct* and *appropriate*.
//!
//! The settings below matter for the same reason they did in labs 2-4: at the
//! default row group size the suite never leaves the write buffer, and a plain
//! `BTreeMap` would pass.

use lab5_column::{ColumnStore, Options, Schema};
use shared::run_suite;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab5_conformance_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn passes_shared_suite_in_the_write_buffer() {
    let options = Options { row_group_rows: usize::MAX, ..Options::default() };
    let mut store = ColumnStore::open_kv(&scratch("buffer"), options).unwrap();
    run_suite(&mut store);
}

#[test]
fn passes_shared_suite_across_segments() {
    // 16-row groups turn the suite's 1000-key loop into 60-odd segments, which
    // then compact into a handful.
    let options = Options { row_group_rows: 16, compact_trigger: 8, ..Options::default() };
    let mut store = ColumnStore::open_kv(&scratch("segments"), options).unwrap();
    run_suite(&mut store);
    assert!(store.segment_count() > 0, "the suite should have written segments");
}

#[test]
fn passes_shared_suite_without_compaction() {
    // Every segment survives, so a read walks the whole pile newest-first.
    let options = Options { row_group_rows: 16, auto_compact: false, ..Options::default() };
    let mut store = ColumnStore::open_kv(&scratch("no_compact"), options).unwrap();
    run_suite(&mut store);
    assert!(store.segment_count() > 10, "expected segments to pile up");
}

#[test]
fn passes_shared_suite_after_a_compaction() {
    let mut store = ColumnStore::open_kv(&scratch("compacted"), Options::tiny()).unwrap();
    run_suite(&mut store);
    store.compact().unwrap();
    // Compaction must not change a single answer.
    run_suite(&mut store);
}

#[test]
fn passes_shared_suite_with_a_wider_schema() {
    // The key/value view writes column 0 and leaves the rest null. Those nulls
    // have to survive encoding, flushing, compaction and reading back.
    let schema = Schema::parse("value:text,count:int,label:text").unwrap();
    let mut store = ColumnStore::open(&scratch("wide"), schema, Options::tiny()).unwrap();
    run_suite(&mut store);
}
