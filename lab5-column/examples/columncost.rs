//! What does storing columns actually buy?
//!
//!   cargo run -p lab5-column --release --example columncost
//!
//! Three measurements, each isolating one claim from DDIA's chapter on
//! column-oriented storage:
//!
//!   1. **A query reads only the columns it names.** Ten columns on disk, two in
//!      the query, and the bytes read say so.
//!   2. **Sort order decides compression.** The same values, clustered or
//!      shuffled, encoded by the same encoder, at wildly different sizes.
//!   3. **Some queries read nothing at all.** Min, max, count and sum are
//!      computed when the column is written, so an unfiltered aggregate is
//!      answered from the segment directory.

use lab5_column::db::human_bytes;
use lab5_column::{
    Aggregate, ColumnStore, Compare, Filter, Options, Query, Schema, Value,
};
use std::time::Instant;

const ROWS: u32 = 100_000;

fn scratch(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(name);
    let _ = std::fs::remove_dir_all(&path);
    path
}

/// Ten columns: two low-cardinality labels and eight measurements. A fact table
/// in miniature.
fn wide_schema() -> Schema {
    Schema::parse(
        "city:text,status:text,temp:int,humidity:int,pressure:int,wind:int,\
         dust:int,noise:int,light:int,battery:int",
    )
    .unwrap()
}

fn build(dir: &str, clustered: bool) -> ColumnStore {
    let options = Options { row_group_rows: 8192, merge_row_group_rows: 65_536, ..Options::default() };
    let mut store = ColumnStore::open(&scratch(dir), wide_schema(), options).unwrap();

    let cities = ["berlin", "lagos", "tokyo", "quito", "cairo"];
    let statuses = ["ok", "warn", "fail"];
    for i in 0..ROWS {
        // Clustered: the label changes every few thousand rows, so a column is
        // long runs of one value. Shuffled: it changes every row.
        let city = if clustered {
            cities[(i / 20_000) as usize % cities.len()]
        } else {
            cities[(i as usize * 7) % cities.len()]
        };
        let status = if clustered {
            statuses[(i / 33_000) as usize % statuses.len()]
        } else {
            statuses[(i as usize * 11) % statuses.len()]
        };

        store
            .insert(
                format!("r{i:08}").as_bytes(),
                vec![
                    Value::Text(city.as_bytes().to_vec()),
                    Value::Text(status.as_bytes().to_vec()),
                    Value::Int((i % 60) as i64),
                    Value::Int((i % 100) as i64),
                    Value::Int(1000 + (i % 30) as i64),
                    Value::Int((i % 25) as i64),
                    Value::Int((i % 7) as i64),
                    Value::Int((i % 90) as i64),
                    Value::Int((i % 1000) as i64),
                    Value::Int(100 - (i % 100) as i64),
                ],
            )
            .unwrap();
    }
    store.flush().unwrap();
    store.compact().unwrap();
    store
}

fn main() {
    println!("{ROWS} rows, 10 columns\n");

    let store = build("columncost_clustered", true);
    let shuffled = build("columncost_shuffled", false);

    // -- 1. only the columns the query names ------------------------------
    println!("-- a query reads only the columns it names --");
    let two = measure_scan(&store, &[0, 2]);
    let all = measure_scan(&store, &(0..10).collect::<Vec<_>>());
    println!("  2 columns of 10   {:>10} read   {:>8.0} rows/sec", human_bytes(two.0), two.1);
    println!("  all 10 columns    {:>10} read   {:>8.0} rows/sec", human_bytes(all.0), all.1);
    println!(
        "                    {:.1}x less data moved for the narrow query\n",
        all.0 as f64 / two.0.max(1) as f64
    );

    // -- 2. sort order decides compression --------------------------------
    println!("-- sort order decides what compresses --");
    println!("  {:<12} {:>10} {:>12}  encodings", "layout", "on disk", "bytes/row");
    for (label, store) in [("clustered", &store), ("shuffled", &shuffled)] {
        let bytes = store.disk_bytes();
        let encodings: Vec<String> = store.segments()[0]
            .columns()
            .iter()
            .take(2)
            .map(|meta| meta.encoding.name().to_string())
            .collect();
        println!(
            "  {label:<12} {:>10} {:>12.2}  city/status: {}",
            human_bytes(bytes),
            bytes as f64 / ROWS as f64,
            encodings.join(", ")
        );
    }
    println!(
        "\n  Same values, same encoder, different order. A column store's sort key\n\
           is a compression decision as much as an access-path one, which is why\n\
           DDIA gives sort order in column storage a section of its own.\n"
    );

    // -- 3. aggregates answered from metadata ------------------------------
    println!("-- some queries read no columns at all --");
    let before = store.metrics().snapshot();
    let start = Instant::now();
    let total = store.aggregate(2, None).unwrap();
    let metadata_time = start.elapsed();
    let after = store.metrics().snapshot();
    println!(
        "  sum(temp)                   = {:>10}   {:>9} of columns, {:>9} of keys   {:>8.1?}",
        total.value(Aggregate::Sum).to_string(),
        human_bytes(after.column_bytes_read - before.column_bytes_read),
        human_bytes(after.key_bytes_read - before.key_bytes_read),
        metadata_time
    );

    let before = store.metrics().snapshot();
    let start = Instant::now();
    let filter = Filter {
        column: 0,
        op: Compare::Eq,
        value: Value::Text(b"berlin".to_vec()),
    };
    let filtered = store.aggregate(2, Some(&filter)).unwrap();
    let scan_time = start.elapsed();
    let after = store.metrics().snapshot();
    println!(
        "  sum(temp) where city=berlin = {:>10}   {:>9} of columns, {:>9} of keys   {:>8.1?}",
        filtered.value(Aggregate::Sum).to_string(),
        human_bytes(after.column_bytes_read - before.column_bytes_read),
        human_bytes(after.key_bytes_read - before.key_bytes_read),
        scan_time
    );
    println!(
        "\n  The first answer was computed once, when the column was written, and\n\
           kept in the segment directory - DDIA's materialized aggregate. Not one\n\
           byte of the temperature column was read to produce it.\n\
           \n\
           The key bytes are the honest asterisk. Before trusting a precomputed\n\
           sum, the engine has to know that none of that segment's rows have been\n\
           superseded or deleted by a newer one - and that is a question about\n\
           keys. So the key columns are read even when no data column is. A store\n\
           that never overwrote anything, which is what most analytic stores\n\
           actually are, would not need even that."
    );
}

/// Returns `(column bytes read, rows per second)`.
fn measure_scan(store: &ColumnStore, projection: &[usize]) -> (u64, f64) {
    let before = store.metrics().snapshot();
    let start = Instant::now();
    let result = store
        .scan(&Query { projection: projection.to_vec(), filter: None, limit: Some(1) })
        .unwrap();
    let elapsed = start.elapsed();
    let after = store.metrics().snapshot();
    (
        after.column_bytes_read - before.column_bytes_read,
        result.matched as f64 / elapsed.as_secs_f64(),
    )
}
