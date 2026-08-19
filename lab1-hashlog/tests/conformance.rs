use lab1_hashlog::HashLog;
use shared::KvStore;
use shared::run_suite;
//importing the required packages, including the hashLog data structure and the shared run_suite

#[test]
fn passes_shared_suite() {
    let path = std::env::temp_dir().join("hashlog_conformance.log");
    let _ = std::fs::remove_file(&path); // clean slate
    let mut store = HashLog::new(&path).unwrap();
    run_suite(&mut store);
}

#[test]
fn survives_reopen() {
    let path = std::env::temp_dir().join("hashlog_reopen.log");
    let _ = std::fs::remove_file(&path);

    // First session: write two keys, delete one.
    {
        let mut store = HashLog::new(&path).unwrap();
        store.set(b"keep", b"alive").unwrap();
        store.set(b"gone", b"deleteme").unwrap();
        store.delete(b"gone").unwrap();
    } // store dropped here — file closed, index discarded

    // Second session: brand-new HashLog, index rebuilt only from disk via replay.
    {
        let mut store = HashLog::new(&path).unwrap();
        assert_eq!(store.get(b"keep").unwrap(), Some(b"alive".to_vec()));
        // The crucial assertion: the deleted key must STAY deleted across reopen.
        assert_eq!(store.get(b"gone").unwrap(), None);
    }
}
