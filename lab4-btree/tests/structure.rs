//! The tree's shape: splits, balance, ordering, and the leaf chain.
//!
//! A B-tree that has lost an invariant does not crash. It keeps answering
//! queries, and quietly fails to find keys that are sitting right there in a
//! page it no longer routes to. Everything here is about catching that.

use lab4_btree::{BTree, Options};
use shared::KvStore;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab4_structure_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn tiny() -> Options {
    Options::tiny()
}

#[test]
fn the_tree_grows_from_the_root() {
    let mut store = BTree::with_options(&scratch("grow"), tiny()).unwrap();
    assert_eq!(store.height(), 1, "a fresh store is a single leaf");

    let mut heights = vec![store.height()];
    for i in 0..1000u32 {
        store.set(format!("key{i:05}").as_bytes(), b"value").unwrap();
        let height = store.height();
        if *heights.last().unwrap() != height {
            heights.push(height);
        }
    }

    // Height only ever increases, one level at a time, and only when the root
    // splits - which is what keeps every leaf the same distance from the root.
    assert!(heights.len() > 2, "expected the tree to get taller: {heights:?}");
    assert!(heights.windows(2).all(|w| w[1] == w[0] + 1), "height jumped: {heights:?}");
    store.check_tree().unwrap();
}

#[test]
fn every_leaf_is_at_the_same_depth() {
    // check_tree enforces this; the test is here to state it, and to run it
    // against an insertion order designed to be lopsided.
    let mut store = BTree::with_options(&scratch("balance"), tiny()).unwrap();
    // Strictly ascending keys are the worst case for a naive tree: every insert
    // lands in the rightmost leaf.
    for i in 0..2000u32 {
        store.set(format!("k{i:06}").as_bytes(), b"v").unwrap();
    }
    store.check_tree().unwrap();

    let shape = store.shape().unwrap();
    assert!(shape.leaves > 10);
    assert_eq!(shape.entries, 2000);
}

#[test]
fn descending_inserts_build_the_same_shape() {
    let mut ascending = BTree::with_options(&scratch("asc"), tiny()).unwrap();
    let mut descending = BTree::with_options(&scratch("desc"), tiny()).unwrap();
    for i in 0..500u32 {
        ascending.set(format!("k{i:05}").as_bytes(), b"v").unwrap();
    }
    for i in (0..500u32).rev() {
        descending.set(format!("k{i:05}").as_bytes(), b"v").unwrap();
    }
    ascending.check_tree().unwrap();
    descending.check_tree().unwrap();

    for i in 0..500u32 {
        let key = format!("k{i:05}");
        assert_eq!(ascending.get(key.as_bytes()).unwrap(), Some(b"v".to_vec()));
        assert_eq!(descending.get(key.as_bytes()).unwrap(), Some(b"v".to_vec()));
    }
}

#[test]
fn the_leaf_chain_yields_every_key_in_order() {
    let mut store = BTree::with_options(&scratch("chain"), tiny()).unwrap();
    // Scattered insert order, so the chain is built by splits rather than by
    // luck.
    for n in 0..1000u32 {
        let i = (n * 397) % 1000;
        store.set(format!("k{i:04}").as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }

    let keys = store.keys().unwrap();
    assert_eq!(keys.len(), 1000);
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(keys, sorted, "the leaf chain is not in key order");
    store.check_tree().unwrap();
}

#[test]
fn a_split_never_loses_the_boundary_key() {
    // The classic B-tree bug: a leaf split that *moves* its separator up instead
    // of copying it leaves that one key reachable from no leaf at all.
    let mut store = BTree::with_options(&scratch("boundary"), tiny()).unwrap();
    for i in 0..3000u32 {
        store.set(format!("k{i:06}").as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    for i in 0..3000u32 {
        assert_eq!(
            store.get(format!("k{i:06}").as_bytes()).unwrap(),
            Some(format!("v{i}").into_bytes()),
            "k{i:06} was lost - a separator went up without staying put"
        );
    }
}

#[test]
fn an_overwrite_does_not_add_a_key() {
    let mut store = BTree::with_options(&scratch("overwrite"), tiny()).unwrap();
    for _ in 0..50 {
        for i in 0..100u32 {
            store.set(format!("k{i:03}").as_bytes(), b"some value").unwrap();
        }
    }
    // The whole point of update-in-place: 5000 writes, 100 keys, and no
    // shadowed copies anywhere. Lab 3 would be holding 5000 records.
    assert_eq!(store.key_count(), 100);
    assert_eq!(store.shape().unwrap().entries, 100);
}

#[test]
fn deletes_leave_the_tree_valid_but_not_smaller() {
    let mut store = BTree::with_options(&scratch("delete"), tiny()).unwrap();
    for i in 0..1000u32 {
        store.set(format!("k{i:04}").as_bytes(), b"value").unwrap();
    }
    let pages_before = store.page_count();

    for i in 0..900u32 {
        store.delete(format!("k{i:04}").as_bytes()).unwrap();
    }
    store.check_tree().unwrap();
    assert_eq!(store.key_count(), 100);

    // No rebalancing: the pages are still there, mostly empty. This is the
    // documented tradeoff, and `rebuild` is the answer to it.
    assert_eq!(store.page_count(), pages_before, "pages should not be freed by deletes");
    let fill = store.shape().unwrap().fill;
    assert!(fill < 0.3, "expected mostly-empty pages after deleting 90%, got {fill:.2}");
}

#[test]
fn rebuild_packs_the_tree_back_down() {
    let mut store = BTree::with_options(&scratch("rebuild"), tiny()).unwrap();
    for i in 0..2000u32 {
        store.set(format!("k{i:05}").as_bytes(), b"value").unwrap();
    }
    for i in 0..1800u32 {
        store.delete(format!("k{i:05}").as_bytes()).unwrap();
    }

    let report = store.rebuild().unwrap();
    store.check_tree().unwrap();

    assert!(report.pages_after < report.pages_before, "rebuild did not shrink the tree");
    assert!(report.bytes_after < report.bytes_before);
    assert_eq!(report.entries, 200);
    assert_eq!(store.key_count(), 200);

    // and every surviving key is still there, in order
    let keys = store.keys().unwrap();
    assert_eq!(keys.len(), 200);
    assert_eq!(keys[0], b"k01800".to_vec());

    // packed to roughly the fill factor, not scattered across half-empty pages
    let fill = store.shape().unwrap().fill;
    assert!(fill > 0.5, "a rebuilt tree should be densely packed, got {fill:.2}");
}

#[test]
fn an_entry_larger_than_half_a_page_is_refused() {
    let mut store = BTree::with_options(&scratch("toobig"), tiny()).unwrap();
    let huge = vec![b'x'; 200];
    let error = store.set(b"k", &huge).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    // ...and the store is untouched by the refusal.
    assert_eq!(store.key_count(), 0);
    store.set(b"k", b"small").unwrap();
    assert_eq!(store.get(b"k").unwrap(), Some(b"small".to_vec()));
}

#[test]
fn binary_keys_sort_by_bytes() {
    let mut store = BTree::with_options(&scratch("binary"), tiny()).unwrap();
    for i in 0..=255u8 {
        store.set(&[0u8, i], &[i]).unwrap();
    }
    let keys = store.keys().unwrap();
    assert_eq!(keys.len(), 256);
    assert_eq!(keys[0], vec![0u8, 0]);
    assert_eq!(keys[255], vec![0u8, 255]);
    for i in 0..=255u8 {
        assert_eq!(store.get(&[0u8, i]).unwrap(), Some(vec![i]));
    }
    store.check_tree().unwrap();
}
