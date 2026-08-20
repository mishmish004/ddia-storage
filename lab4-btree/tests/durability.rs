//! Crash recovery, and the failure mode that is new in this lab: the torn page.
//!
//! Labs 1-3 appended. The worst a crash could do was leave a partial record at
//! the end of a file, and the fix was to drop it - the write had never been
//! acknowledged. A B-tree overwrites pages in place, so a crash can leave a page
//! that is half old and half new, in the *middle* of the file, holding data that
//! was acknowledged long ago. Nothing in the page says which half is which.
//!
//! That is what the write-ahead log's full page images are for, and most of this
//! file is about proving they work.

use lab4_btree::{BTree, Options, WalSync};
use shared::KvStore;
use std::fs::OpenOptions;
use std::io::Write;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab4_durability_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn tiny() -> Options {
    Options::tiny()
}

/// Overwrite a page in the data file with garbage - a torn write, in the crudest
/// possible form. Unix-only: it needs positional writes to hit one page without
/// disturbing the rest.
#[cfg(unix)]
fn tear_page(dir: &std::path::Path, page: u64, page_size: usize) {
    use std::os::unix::fs::FileExt;
    let file = OpenOptions::new().write(true).open(dir.join("tree.db")).unwrap();
    let garbage = vec![0xA5u8; page_size];
    file.write_all_at(&garbage, page * page_size as u64).unwrap();
    file.sync_all().unwrap();
}

#[test]
fn data_survives_reopen() {
    let dir = scratch("reopen");
    {
        let mut store = BTree::with_options(&dir, tiny()).unwrap();
        for i in 0..500u32 {
            store.set(format!("k{i:04}").as_bytes(), format!("v{i}").as_bytes()).unwrap();
        }
        store.sync().unwrap();
    }

    let store = BTree::with_options(&dir, tiny()).unwrap();
    assert_eq!(store.key_count(), 500);
    for i in 0..500u32 {
        assert_eq!(
            store.get(format!("k{i:04}").as_bytes()).unwrap(),
            Some(format!("v{i}").into_bytes()),
            "k{i:04} did not survive reopen"
        );
    }
    store.check_tree().unwrap();
}

#[test]
fn committed_writes_survive_a_crash_without_a_checkpoint() {
    let dir = scratch("nocheckpoint");
    {
        let mut store = BTree::with_options(&dir, tiny()).unwrap();
        for i in 0..200u32 {
            store.set(format!("k{i:04}").as_bytes(), b"value").unwrap();
        }
        // No sync, no checkpoint, no clean shutdown - the process vanishes with
        // a full write-ahead log.
        assert!(store.wal_bytes().unwrap() > 0);
    }

    let store = BTree::with_options(&dir, tiny()).unwrap();
    assert_eq!(store.key_count(), 200);
    // Recovery replayed the log and then discarded it.
    assert_eq!(store.wal_bytes().unwrap(), 0, "recovery should have checkpointed the log");
    store.check_tree().unwrap();
}

#[cfg(unix)]
#[test]
fn a_torn_page_is_repaired_by_the_log() {
    let dir = scratch("torn");
    let options = tiny();
    {
        let mut store = BTree::with_options(&dir, options).unwrap();
        for i in 0..200u32 {
            store.set(format!("k{i:04}").as_bytes(), format!("v{i}").as_bytes()).unwrap();
        }
        // Committed, but not checkpointed: the log still holds every page image.
    }

    // The machine died mid-write and left one page as rubble.
    tear_page(&dir, 1, options.page_size);

    let store = BTree::with_options(&dir, options).unwrap();
    store.check_tree().unwrap();
    for i in 0..200u32 {
        assert_eq!(
            store.get(format!("k{i:04}").as_bytes()).unwrap(),
            Some(format!("v{i}").into_bytes()),
            "k{i:04} was lost to a torn page the log should have repaired"
        );
    }
}

#[cfg(unix)]
#[test]
fn a_torn_page_after_a_checkpoint_is_unrecoverable_and_says_so() {
    // The other side of the same coin, and worth stating plainly: a checkpoint
    // discards the log, so from then on the data file is the only copy. Tearing
    // a page after that is real corruption, and the store must report it rather
    // than serve whatever the bytes happen to decode to.
    let dir = scratch("torn_after");
    let options = tiny();
    {
        let mut store = BTree::with_options(&dir, options).unwrap();
        for i in 0..200u32 {
            store.set(format!("k{i:04}").as_bytes(), b"value").unwrap();
        }
        store.sync().unwrap();
        assert_eq!(store.wal_bytes().unwrap(), 0);
    }

    tear_page(&dir, 1, options.page_size);

    let store = BTree::with_options(&dir, options).unwrap();
    // Page 1 is garbage: either opening the tree or walking it must fail. What
    // must *not* happen is a confident wrong answer.
    let walked = store.check_tree().and_then(|()| store.keys());
    assert!(walked.is_err(), "a torn page with no log behind it must be an error");
}

#[test]
fn an_uncommitted_tail_is_not_replayed() {
    let dir = scratch("uncommitted");
    let options = tiny();
    {
        let mut store = BTree::with_options(&dir, options).unwrap();
        store.set(b"good", b"1").unwrap();
    }

    // A transaction that logged a page image and then died before its commit
    // record. Replaying it would apply half of someone's split.
    {
        let mut wal = OpenOptions::new().append(true).open(dir.join("wal.log")).unwrap();
        let mut record = Vec::new();
        let payload = vec![0x77u8; options.page_size];
        let mut header = [0u8; 13];
        header[0] = 1; // page image
        header[1..9].copy_from_slice(&1u64.to_le_bytes()); // page 1: the root leaf
        header[9..13].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        // A valid checksum - the record is not corrupt, it is merely uncommitted.
        let crc = lab4_btree::crc::crc32(&[&header[..], &payload[..]].concat());
        record.extend_from_slice(&crc.to_le_bytes());
        record.extend_from_slice(&header);
        record.extend_from_slice(&payload);
        wal.write_all(&record).unwrap();
        wal.sync_all().unwrap();
    }

    let store = BTree::with_options(&dir, options).unwrap();
    assert_eq!(store.get(b"good").unwrap(), Some(b"1".to_vec()), "an uncommitted page was applied");
    store.check_tree().unwrap();
}

#[test]
fn a_corrupt_log_record_stops_replay_there() {
    let dir = scratch("corrupt_log");
    let options = tiny();
    {
        let mut store = BTree::with_options(&dir, options).unwrap();
        store.set(b"good", b"1").unwrap();
    }
    {
        // Garbage with a checksum that cannot match.
        let mut wal = OpenOptions::new().append(true).open(dir.join("wal.log")).unwrap();
        wal.write_all(&[0xFFu8; 64]).unwrap();
        wal.sync_all().unwrap();
    }

    let store = BTree::with_options(&dir, options).unwrap();
    assert_eq!(store.get(b"good").unwrap(), Some(b"1".to_vec()));
    store.check_tree().unwrap();
}

#[test]
fn reopening_with_a_different_page_size_is_refused() {
    let dir = scratch("pagesize");
    {
        let mut store =
            BTree::with_options(&dir, Options { page_size: 256, ..Options::default() }).unwrap();
        store.set(b"k", b"v").unwrap();
        store.sync().unwrap();
    }
    // Every offset in the file is a multiple of the page size it was created
    // with. Reopening at another size would read halfway into pages.
    let reopened = BTree::with_options(&dir, Options { page_size: 512, ..Options::default() });
    let error = match reopened {
        Ok(_) => panic!("a page size mismatch must be refused"),
        Err(e) => e,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
}

#[test]
fn fsync_per_commit_recovers_the_same_data() {
    let dir = scratch("fsync");
    let options = Options { wal_sync: WalSync::EveryCommit, ..tiny() };
    {
        let mut store = BTree::with_options(&dir, options).unwrap();
        for i in 0..100u32 {
            store.set(format!("k{i:03}").as_bytes(), format!("v{i}").as_bytes()).unwrap();
        }
    }
    let store = BTree::with_options(&dir, options).unwrap();
    for i in 0..100u32 {
        assert_eq!(
            store.get(format!("k{i:03}").as_bytes()).unwrap(),
            Some(format!("v{i}").into_bytes())
        );
    }
}

#[test]
fn deletes_survive_a_crash() {
    let dir = scratch("deletes");
    {
        let mut store = BTree::with_options(&dir, tiny()).unwrap();
        for i in 0..100u32 {
            store.set(format!("k{i:03}").as_bytes(), b"v").unwrap();
        }
        store.sync().unwrap();
        for i in 0..50u32 {
            store.delete(format!("k{i:03}").as_bytes()).unwrap();
        }
        // The deletes are committed to the log but not checkpointed.
    }

    let store = BTree::with_options(&dir, tiny()).unwrap();
    assert_eq!(store.key_count(), 50, "the deletes came back undone");
    assert_eq!(store.get(b"k000").unwrap(), None);
    assert_eq!(store.get(b"k099").unwrap(), Some(b"v".to_vec()));
}

#[test]
fn an_empty_store_opens_cleanly() {
    let store = BTree::with_options(&scratch("empty"), tiny()).unwrap();
    assert_eq!(store.key_count(), 0);
    assert_eq!(store.height(), 1);
    assert_eq!(store.keys().unwrap().len(), 0);
    assert_eq!(store.get(b"anything").unwrap(), None);
    store.check_tree().unwrap();
}
