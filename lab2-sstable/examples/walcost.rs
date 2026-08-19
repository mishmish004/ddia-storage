//! What does the write-ahead log actually cost?
//!
//!   cargo run -p lab2-sstable --release --example walcost
//!
//! Same writes, two durability policies. The gap is the price of insisting the
//! platter agrees with us on every single write.

use lab2_sstable::{SSTable, WalSync};
use shared::KvStore;
use std::time::Instant;

const WRITES: u32 = 20_000;

fn bench(label: &str, dir: &str, sync: WalSync) {
    let path = std::env::temp_dir().join(dir);
    let _ = std::fs::remove_dir_all(&path);

    let mut store = SSTable::with_sync(&path, 1024, sync).unwrap();
    let start = Instant::now();
    for i in 0..WRITES {
        store.set(format!("key{i:07}").as_bytes(), b"a reasonably sized value").unwrap();
    }
    store.flush().unwrap();
    let elapsed = start.elapsed();

    println!(
        "{label:<34} {:>9.0} writes/sec   {:>10.2?} total",
        WRITES as f64 / elapsed.as_secs_f64(),
        elapsed
    );
}

fn main() {
    println!("{WRITES} writes each\n");
    bench("wal, kernel-buffered (default)", "walcost_buffered", WalSync::OnFlush);
    bench("wal, fsync every write", "walcost_fsync", WalSync::EveryWrite);
    println!(
        "\nBuffered logging survives a process crash: the bytes are already in the\n\
         kernel's page cache, so a panic or a kill loses nothing. Only a power cut\n\
         or kernel panic can still take them - which is exactly the gap the second\n\
         row pays to close."
    );
}
