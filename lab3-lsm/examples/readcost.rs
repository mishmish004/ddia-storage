//! What do the levels and the Bloom filters actually buy?
//!
//!   cargo run -p lab3-lsm --release --example readcost
//!
//! Three stores, the same writes, the same lookups for keys that are **not**
//! there - the worst case any LSM has, because an absent key cannot be answered
//! until every place it could have been has been ruled out.
//!
//!   1. compaction off, no filters - lab 2's shape: one flat pile of tables
//!   2. compaction on, no filters  - the levels alone
//!   3. compaction on, filters on  - what this lab actually ships
//!
//! The number to watch is tables read per lookup: how many files the reader had
//! to open and scan to say "no". Everything else follows from it.

use lab3_lsm::{Lsm, Options};
use shared::KvStore;
use std::time::Instant;

const WRITES: u32 = 40_000;
const LOOKUPS: u32 = 20_000;

fn bench(label: &str, dir: &str, options: Options) {
    let path = std::env::temp_dir().join(dir);
    let _ = std::fs::remove_dir_all(&path);

    let mut store = Lsm::with_options(&path, options).unwrap();

    // Two things about this loop matter, and both are about being fair to the
    // shapes we are comparing.
    //
    // Only the **even** keys are written. The odd ones looked up below fall
    // between them, so they sit inside every table's key range and the free
    // min/max check cannot reject any of them - whatever savings appear are the
    // Bloom filter's, not the range check's.
    //
    // And the keys are written in **scattered** order. Writing them ascending
    // would hand each flushed table a neat disjoint slice of the key space, so
    // even a flat pile could be searched by range alone - which is not what a
    // flat pile costs on a real workload, where a memtable's worth of writes
    // touches keys from all over.
    for n in 0..WRITES {
        let scattered = (n as u64).wrapping_mul(15_485_863) % WRITES as u64;
        let key = scattered * 2;
        store.set(format!("key{key:07}").as_bytes(), b"a reasonably sized value").unwrap();
    }
    store.flush().unwrap();

    let start = Instant::now();
    for i in (1..LOOKUPS * 2).step_by(2) {
        assert_eq!(store.get(format!("key{i:07}").as_bytes()).unwrap(), None);
    }
    let elapsed = start.elapsed();

    let metrics = store.metrics().snapshot();
    let lookups = LOOKUPS as f64;
    println!(
        "{label:<38} {:>6} tables  {:>7.2} read/lookup  {:>9.0} lookups/sec",
        store.table_count(),
        metrics.table_reads as f64 / lookups,
        lookups / elapsed.as_secs_f64()
    );
}

fn main() {
    println!("{WRITES} keys written, {LOOKUPS} lookups for keys that do not exist\n");

    let flat = Options {
        auto_compact: false,
        bloom_bits_per_key: 0,
        memtable_bytes: 64 * 1024,
        ..Options::default()
    };
    bench("flat pile, no filters (lab 2)", "readcost_flat", flat);

    let levels = Options { auto_compact: true, ..flat };
    bench("levelled, no filters", "readcost_levels", levels);

    let filtered = Options { bloom_bits_per_key: 10, ..levels };
    bench("levelled + bloom filters (lab 3)", "readcost_bloom", filtered);

    println!(
        "\nRow 1 is lab 2's shape: every flushed table has to be ruled out one at a\n\
         time, so the cost of saying \"no\" grows with the number of flushes.\n\
         Row 2 gives the tables a shape - below L0 their ranges are disjoint, so a\n\
         binary search names the single table per level that could hold the key.\n\
         Row 3 asks a few kilobytes of RAM per table whether the key could be there\n\
         at all, and about 99 times in 100 the answer is a definite no and the file\n\
         is never opened."
    );
}
