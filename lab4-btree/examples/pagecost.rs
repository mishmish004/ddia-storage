//! What does a page cost?
//!
//!   cargo run -p lab4-btree --release --example pagecost
//!
//! Two experiments, both about the consequences of the one decision this engine
//! makes: the file is a sequence of fixed-size pages, and a page is rewritten
//! whole.
//!
//!   1. **Write amplification.** Every write logs a full page image and then
//!      rewrites a full page. Storing 30 bytes costs kilobytes. Insertion order
//!      changes the answer, because it changes how often pages split.
//!
//!   2. **The buffer pool.** A B-tree's read cost is `height` page reads, and
//!      almost all of them hit the cache - as long as the cache is big enough to
//!      hold the upper levels of the tree. This measures where "big enough"
//!      turns out to be, which is a much smaller number than people expect.

use lab4_btree::{BTree, Options};
use shared::KvStore;
use std::time::Instant;

const KEYS: u32 = 30_000;

fn scratch(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(name);
    let _ = std::fs::remove_dir_all(&path);
    path
}

/// A cheap full-period shuffle: multiply by something coprime with the range.
fn scattered(n: u32, range: u32) -> u32 {
    ((n as u64 * 15_485_863) % range as u64) as u32
}

fn amplification(label: &str, dir: &str, order: impl Fn(u32) -> u32) {
    let options = Options { page_size: 4096, pool_pages: 256, ..Options::default() };
    let mut store = BTree::with_options(&scratch(dir), options).unwrap();

    let start = Instant::now();
    for n in 0..KEYS {
        let i = order(n);
        store.set(format!("key{i:07}").as_bytes(), b"a reasonably sized value").unwrap();
    }
    store.sync().unwrap();
    let elapsed = start.elapsed();

    let metrics = store.metrics();
    let shape = store.shape().unwrap();
    let written = metrics.pool.bytes_written + metrics.wal_bytes;
    println!(
        "{label:<22} {:>6.1}x amplification  {:>5.0}% page fill  {:>5} splits  {:>8.0} writes/sec",
        written as f64 / metrics.user_bytes as f64,
        100.0 * shape.fill,
        metrics.splits,
        KEYS as f64 / elapsed.as_secs_f64()
    );
}

fn pool_curve(pages: usize) {
    let options = Options { page_size: 4096, pool_pages: pages, ..Options::default() };
    let dir = scratch(&format!("pagecost_pool_{pages}"));
    let mut store = BTree::with_options(&dir, options).unwrap();
    for n in 0..KEYS {
        let i = scattered(n, KEYS);
        store.set(format!("key{i:07}").as_bytes(), b"a reasonably sized value").unwrap();
    }
    store.sync().unwrap();

    // Reopen so the pool starts cold and the measurement is only about reads.
    let store = BTree::with_options(&dir, options).unwrap();
    let shape = store.shape().unwrap();
    let before = store.metrics().pool;
    let start = Instant::now();
    for n in 0..KEYS {
        let i = scattered(n, KEYS);
        store.get(format!("key{i:07}").as_bytes()).unwrap();
    }
    let elapsed = start.elapsed();
    let after = store.metrics().pool;

    let reads = after.page_reads - before.page_reads;
    println!(
        "{pages:>6} pages ({:>9})  height {}, {} leaves  {:>5.2} disk reads/lookup  {:>5.1}% hit  {:>9.0} lookups/sec",
        lab4_btree::db::human_bytes((pages * 4096) as u64),
        shape.height,
        shape.leaves,
        reads as f64 / KEYS as f64,
        100.0 * (after.hits - before.hits) as f64
            / ((after.hits + after.misses) - (before.hits + before.misses)) as f64,
        KEYS as f64 / elapsed.as_secs_f64()
    );
}

fn main() {
    println!("{KEYS} keys, 4 KiB pages\n");

    println!("-- write amplification: bytes on disk per byte of key and value --");
    amplification("ascending keys", "pagecost_seq", |n| n);
    amplification("scattered keys", "pagecost_rand", |n| scattered(n, KEYS));
    println!(
        "\nThe fill numbers are the interesting half, and they run the opposite way\n\
         to most people's intuition. **Ascending** keys are the *worse* case here:\n\
         every insert lands in the rightmost leaf, splits it down the middle, and\n\
         then never touches the left half again - so the tree fills with pages\n\
         that are permanently half empty. Scattered inserts spread the splits\n\
         around and later inserts land back in the gaps, which is why they settle\n\
         higher, near the classic ~69% utilisation.\n\
         \n\
         Real engines special-case exactly this: Postgres and InnoDB detect a\n\
         rightmost-page split and cut it 90/10 instead of 50/50, precisely because\n\
         monotonic keys - timestamps, autoincrement ids - are so common. This lab\n\
         does not, and the 51% above is what that costs.\n\
         \n\
         The amplification is enormous either way, and it is not a bug: every\n\
         write pays for a whole page twice, once into the log and once into the\n\
         tree, no matter how few bytes changed.\n"
    );

    println!("-- the buffer pool: point reads, cold cache, scattered keys --");
    for pages in [8usize, 32, 128, 512, 2048] {
        pool_curve(pages);
    }
    println!(
        "\nEvery lookup touches `height` pages, and the top of the tree is a handful\n\
         of them - so those pin themselves in cache almost at once and the curve\n\
         drops to one disk read per lookup (the leaf) with very little memory.\n\
         After that nothing improves until the pool is big enough for the leaves\n\
         too, and then it improves all at once. That shape - a cliff, a plateau,\n\
         a second cliff - is what a B-tree's memory budget actually looks like,\n\
         and it is why 'give the database more RAM' is such uneven advice."
    );
}
