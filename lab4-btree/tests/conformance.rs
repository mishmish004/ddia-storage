//! The shared suite, run at page sizes that force the tree to actually be a tree.
//!
//! At the default 4 KiB page the suite's 1000 keys fit in a handful of pages and
//! barely split. The small pages below are the point: at 128 bytes a page holds
//! three or four entries, so the suite builds a tree several levels deep, splits
//! constantly, and evicts pages out of a pool far too small to hold it.

use lab4_btree::{BTree, Options};
use shared::run_suite;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab4_conformance_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn passes_shared_suite_at_the_default_page_size() {
    let mut store = BTree::open(&scratch("default")).unwrap();
    run_suite(&mut store);
    store.check_tree().unwrap();
}

#[test]
fn passes_shared_suite_with_tiny_pages() {
    let mut store = BTree::with_options(&scratch("tiny"), Options::tiny()).unwrap();
    run_suite(&mut store);
    store.check_tree().unwrap();
    assert!(store.height() > 2, "256-byte pages should build a deep tree, got {}", store.height());
}

#[test]
fn passes_shared_suite_with_a_pool_far_too_small() {
    // Four pages of cache for a tree of hundreds. Every descent evicts
    // something; nothing may be lost by it.
    let options = Options { page_size: 128, pool_pages: 4, ..Options::default() };
    let mut store = BTree::with_options(&scratch("starved"), options).unwrap();
    run_suite(&mut store);
    store.check_tree().unwrap();
}

#[test]
fn passes_shared_suite_after_a_rebuild() {
    let dir = scratch("rebuilt");
    let mut store = BTree::with_options(&dir, Options::tiny()).unwrap();
    run_suite(&mut store);
    store.rebuild().unwrap();
    store.check_tree().unwrap();
    // A rebuild must not change a single answer.
    run_suite(&mut store);
    store.check_tree().unwrap();
}

#[test]
fn passes_shared_suite_with_fsync_on_every_commit() {
    let options = Options {
        page_size: 256,
        wal_sync: lab4_btree::WalSync::EveryCommit,
        ..Options::default()
    };
    let mut store = BTree::with_options(&scratch("fsync"), options).unwrap();
    run_suite(&mut store);
}
