use lab1_hashlog::HashLog;
use shared::KvStore;
use std::fs::OpenOptions;
use std::io::Write;
use std::time::Instant;

fn main() -> std::io::Result<()> {
    let path = std::env::temp_dir().join("hashlog_metrics_log");
    let _ = std::fs::remove_file(&path);
    println!("Lab 1 Metrics - BITCASK");

    println!("WA:-");
    let mut store = HashLog::new(&path)?;
    let mut user_bytes = 0u64;
    for i in 0..1000_u32 {
        let k = format!("key{i:04}");
        let v = format!("value{i:04}");
        user_bytes += (k.len() + v.len()) as u64;
        store.set(k.as_bytes(), v.as_bytes())?;
    }
    let file_bytes = std::fs::metadata(&path)?.len();
    println!("[1] WRITE AMPLIFICATION (1000 fresh keys)");
    println!("    user bytes asked   : {user_bytes}");
    println!("    file bytes on disk : {file_bytes}");
    println!(
        "    WA = {:.2}x   <- overhead is just the 8-byte header per record\n",
        file_bytes as f64 / user_bytes as f64
    );

    println!("SA");
    for i in 0..1000_u32 {
        store.set(b"hot", format!("v{i}").as_bytes())?;
    }
    let before = std::fs::metadata(&path)?.len();
    store.compact(&path)?;
    let after = std::fs::metadata(&path)?.len();
    println!("[2] SPACE AMPLIFICATION (overwrote 'hot' 1000x, then compacted)");
    println!("    file before compact : {before} bytes  <- 999 dead 'hot' records rotting");
    println!("    file after  compact : {after} bytes");
    println!(
        "    reclaimed {:.1}% of the file\n",
        100.0 * (1.0 - after as f64 / before as f64)
    );

    println!("The fsync gap");
    let temp = std::env::temp_dir().join("fsync_gap_demo.log");
    let _ = std::fs::remove_file(&temp);
    let mut f = OpenOptions::new().append(true).create(true).open(&temp)?;
    let payload = [b'x'; 100];
    let n = 200_u32;
    let t = Instant::now();
    for _ in 0..n {
        f.write_all(&payload)?;
    }
    let buffered = t.elapsed();

    let t = Instant::now();
    for _ in 0..n {
        f.write_all(&payload)?;
        f.sync_all()?;
    }
    let synced = t.elapsed();

    println!("[3] THE FSYNC GAP ({n} writes each way)");
    println!(
        "    buffered (the lie)    : {:>10.1?} total, {:>8.2} us/write",
        buffered,
        buffered.as_micros() as f64 / n as f64
    );
    println!(
        "    fsync'd  (the truth)  : {:>10.1?} total, {:>8.2} us/write",
        synced,
        synced.as_micros() as f64 / n as f64
    );
    println!(
        "    fsync costs {:.0}x more  <- this is why Bitcask syncs periodically, not per-write\n",
        synced.as_nanos() as f64 / buffered.as_nanos().max(1) as f64
    );

    println!(
        "HashLog scorecard: WA ~1x | RA = 1 | SA bounded by compaction | durability = page-cache luck"
    );
    Ok(())
}
