//! What a column store is actually for: reading a few columns out of many.
//!
//! Every test here is about one of three things - the answers being right, the
//! storage layer skipping work it can prove is unnecessary, and the metadata in
//! the segment directory answering queries with no column reads at all.

use lab5_column::{Aggregate, ColumnStore, Compare, Filter, Options, Query, Schema, Value};

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("lab5_queries_{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

const CITIES: [&str; 4] = ["berlin", "lagos", "tokyo", "quito"];

/// A store of readings: city, temperature, and a unique sensor id.
fn readings(name: &str, rows: u32, options: Options) -> ColumnStore {
    let schema = Schema::parse("city:text,temp:int,sensor:int").unwrap();
    let mut store = ColumnStore::open(&scratch(name), schema, options).unwrap();
    for i in 0..rows {
        store
            .insert(
                format!("r{i:06}").as_bytes(),
                vec![
                    Value::Text(CITIES[(i % 4) as usize].as_bytes().to_vec()),
                    Value::Int((i % 50) as i64),
                    Value::Int(i as i64),
                ],
            )
            .unwrap();
    }
    store.flush().unwrap();
    store
}

fn text(value: &str) -> Value {
    Value::Text(value.as_bytes().to_vec())
}

#[test]
fn a_scan_reads_only_the_columns_it_names() {
    let store = readings("projection", 2000, Options::tiny());
    let before = store.metrics().snapshot();

    // One column of three.
    let query = Query { projection: vec![1], filter: None, limit: None };
    let result = store.scan(&query).unwrap();
    assert_eq!(result.matched, 2000);
    assert_eq!(result.rows[0].len(), 1);

    let after = store.metrics().snapshot();
    let segments = store.segment_count() as u64;
    assert_eq!(
        after.columns_decoded - before.columns_decoded,
        segments,
        "one column per segment, not three"
    );
}

#[test]
fn a_filter_returns_the_right_rows() {
    let store = readings("filter", 400, Options::tiny());
    let filter = Filter { column: 0, op: Compare::Eq, value: text("lagos") };
    let query = Query { projection: vec![0, 1], filter: Some(filter), limit: None };
    let result = store.scan(&query).unwrap();

    assert_eq!(result.matched, 100, "one row in four is lagos");
    assert!(result.rows.iter().all(|row| row[0] == text("lagos")));
    // Keys come back in key order, always.
    let mut sorted = result.keys.clone();
    sorted.sort();
    assert_eq!(result.keys, sorted);
}

#[test]
fn a_zone_map_skips_segments_a_range_cannot_match() {
    let schema = Schema::parse("city:text,temp:int,sensor:int").unwrap();
    let mut store =
        ColumnStore::open(&scratch("zone"), schema, Options { row_group_rows: 100, auto_compact: false, ..Options::tiny() })
            .unwrap();
    // Temperature climbs with the key, so each segment holds a narrow band and
    // its min/max can dismiss most queries outright.
    for i in 0..1000u32 {
        store
            .insert(
                format!("r{i:06}").as_bytes(),
                vec![text("berlin"), Value::Int(i as i64), Value::Int(i as i64)],
            )
            .unwrap();
    }
    store.flush().unwrap();
    assert!(store.segment_count() >= 10);

    let before = store.metrics().snapshot();
    let filter = Filter { column: 1, op: Compare::Gt, value: Value::Int(950) };
    let result = store.scan(&Query { projection: vec![1], filter: Some(filter), limit: None }).unwrap();

    assert_eq!(result.matched, 49);
    assert!(result.segments_skipped >= 9, "only one segment can hold temp > 950");
    let after = store.metrics().snapshot();
    assert!(after.zone_map_skips > before.zone_map_skips);
}

#[test]
fn a_dictionary_skips_segments_exactly() {
    let schema = Schema::parse("city:text,temp:int,sensor:int").unwrap();
    let mut store = ColumnStore::open(
        &scratch("dict"),
        schema,
        Options { row_group_rows: 100, auto_compact: false, ..Options::tiny() },
    )
    .unwrap();
    // Every segment holds *both* berlin and lagos, so its key range spans
    // "cairo" and the zone map cannot reject it. Only the dictionary can - which
    // is exactly what this test is about.
    for i in 0..800u32 {
        let city = CITIES[(i % 2) as usize];
        store
            .insert(
                format!("r{i:06}").as_bytes(),
                vec![text(city), Value::Int(20), Value::Int(i as i64)],
            )
            .unwrap();
    }
    store.flush().unwrap();

    let before = store.metrics().snapshot();
    // "cairo" sorts between "berlin" and "lagos", so a zone map cannot reject a
    // berlin/lagos segment. A dictionary can, and with certainty.
    let filter = Filter { column: 0, op: Compare::Eq, value: text("cairo") };
    let result = store.scan(&Query { projection: vec![0], filter: Some(filter), limit: None }).unwrap();

    assert_eq!(result.matched, 0);
    assert_eq!(result.segments_skipped, store.segment_count(), "no segment holds cairo");
    let after = store.metrics().snapshot();
    assert!(
        after.dictionary_skips > before.dictionary_skips,
        "the dictionary should have done the skipping"
    );
    // Not one column block was read.
    assert_eq!(after.columns_decoded, before.columns_decoded);
}

#[test]
fn an_unfiltered_aggregate_is_answered_from_metadata() {
    let store = readings("summary", 1000, Options { row_group_rows: 200, ..Options::tiny() });
    let before = store.metrics().snapshot();

    let result = store.aggregate(2, None).unwrap();
    assert_eq!(result.count, 1000);
    // 0 + 1 + ... + 999
    assert_eq!(result.sum, 499_500);
    assert_eq!(result.min, Some(Value::Int(0)));
    assert_eq!(result.max, Some(Value::Int(999)));
    assert!(result.from_metadata, "an untouched store should not read a column");

    let after = store.metrics().snapshot();
    assert_eq!(
        after.columns_decoded, before.columns_decoded,
        "sum(sensor) read a column it did not need to"
    );
    assert!(after.summary_aggregates > before.summary_aggregates);
}

#[test]
fn an_aggregate_falls_back_when_rows_are_shadowed() {
    let mut store = readings("shadowed", 200, Options { row_group_rows: 100, auto_compact: false, ..Options::tiny() });
    // Overwrite one row: its segment is no longer entirely live, so its
    // precomputed sum is no longer the truth about the live rows.
    store
        .insert(b"r000000", vec![text("berlin"), Value::Int(0), Value::Int(-5)])
        .unwrap();
    store.flush().unwrap();

    let result = store.aggregate(2, None).unwrap();
    assert!(!result.from_metadata, "a shadowed row must force a real scan");
    // 0..199 summed, with the shadowed 0 replaced by -5.
    assert_eq!(result.sum, (1..200i128).sum::<i128>() + -5);
    assert_eq!(result.count, 200);
}

#[test]
fn a_filtered_aggregate_reads_both_columns_once() {
    let store = readings("filtered_agg", 400, Options::tiny());
    let filter = Filter { column: 0, op: Compare::Eq, value: text("tokyo") };
    let result = store.aggregate(1, Some(&filter)).unwrap();

    assert_eq!(result.count, 100);
    assert!(!result.from_metadata);
    let expected: i128 = (0..400i128).filter(|i| i % 4 == 2).map(|i| i % 50).sum();
    assert_eq!(result.sum, expected);
}

#[test]
fn group_by_splits_an_aggregate_by_column() {
    let store = readings("groupby", 400, Options::tiny());
    let groups = store.group_by(0, 1, None).unwrap();

    assert_eq!(groups.len(), 4, "four cities");
    // Sorted by group value, because the accumulator is a BTreeMap.
    assert_eq!(groups[0].0, text("berlin"));
    for (_, result) in &groups {
        assert_eq!(result.count, 100);
    }
    let total: i128 = groups.iter().map(|(_, r)| r.sum).sum();
    assert_eq!(total, store.aggregate(1, None).unwrap().sum);
}

#[test]
fn deletes_and_overwrites_are_invisible_to_queries() {
    let mut store = readings("shadow", 400, Options::tiny());
    for i in 0..100u32 {
        store.remove(format!("r{i:06}").as_bytes()).unwrap();
    }
    store.insert(b"r000200", vec![text("berlin"), Value::Int(999), Value::Int(7)]).unwrap();
    store.flush().unwrap();

    assert_eq!(store.row_count().unwrap(), 300);

    let result = store.scan(&Query { projection: vec![1], filter: None, limit: None }).unwrap();
    assert_eq!(result.matched, 300, "deleted rows must not be scanned");

    let hot = store
        .scan(&Query {
            projection: vec![1],
            filter: Some(Filter { column: 1, op: Compare::Eq, value: Value::Int(999) }),
            limit: None,
        })
        .unwrap();
    assert_eq!(hot.matched, 1, "the overwritten row should win, once");
    assert_eq!(hot.keys[0], b"r000200".to_vec());

    // ...and the old version must not come back after a compaction.
    store.compact().unwrap();
    assert_eq!(store.row_count().unwrap(), 300);
    assert_eq!(store.get_row(b"r000000").unwrap(), None);
    let row = store.get_row(b"r000200").unwrap().unwrap();
    assert_eq!(row[1], Value::Int(999));
}

#[test]
fn a_limit_stops_early_but_still_counts() {
    let store = readings("limit", 400, Options::tiny());
    let result = store
        .scan(&Query { projection: vec![0], filter: None, limit: Some(10) })
        .unwrap();
    assert_eq!(result.keys.len(), 10);
    assert_eq!(result.matched, 400, "matched is the true count, before the limit");
}

#[test]
fn nulls_do_not_satisfy_comparisons() {
    let schema = Schema::parse("city:text,temp:int").unwrap();
    let mut store = ColumnStore::open(&scratch("nulls"), schema, Options::tiny()).unwrap();
    store.insert(b"a", vec![text("berlin"), Value::Int(10)]).unwrap();
    store.insert(b"b", vec![text("lagos"), Value::Null]).unwrap();
    store.flush().unwrap();

    for op in [Compare::Lt, Compare::Gt, Compare::Le, Compare::Ge, Compare::Eq] {
        let filter = Filter { column: 1, op, value: Value::Int(5) };
        let result = store.scan(&Query { projection: vec![0], filter: Some(filter), limit: None }).unwrap();
        assert!(
            result.keys.iter().all(|k| k != b"b"),
            "a null row satisfied {op:?}, which would make x<5 and x>=5 both true"
        );
    }

    // ...and a null is not counted by an aggregate either.
    let result = store.aggregate(1, None).unwrap();
    assert_eq!(result.count, 1);
    assert_eq!(result.sum, 10);
}

#[test]
fn aggregate_names_parse() {
    assert_eq!(Aggregate::parse("sum"), Some(Aggregate::Sum));
    assert_eq!(Aggregate::parse("COUNT"), Some(Aggregate::Count));
    assert_eq!(Aggregate::parse("median"), None);
}
