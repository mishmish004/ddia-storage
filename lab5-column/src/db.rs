//! A thin "database" wrapper around the raw column store.
//!
//! Same split as labs 1-4: the engine knows about blocks, encodings and row
//! groups; this layer is what a *user* talks to. Its numbers are the ones an
//! analytics operator actually asks for - how well each column compressed, and
//! how much of the last query the storage layer managed to avoid reading.

use crate::encoding::Compare;
use crate::schema::Schema;
use crate::{
    AggResult, Aggregate, ColumnStore, CompactReport, Filter, MetricsSnapshot, Options, Query,
    QueryResult, Row, Value, WalSync,
};
use shared::KvStore;
use std::io;
use std::path::{Path, PathBuf};

pub struct Db {
    store: ColumnStore,
    path: PathBuf,
}

pub struct Stats {
    pub path: PathBuf,
    pub schema: String,
    pub live_rows: usize,
    /// Rows physically present, live or shadowed.
    pub stored_rows: usize,
    pub buffered_rows: usize,
    pub row_group_rows: usize,
    pub segments: usize,
    pub disk_bytes: u64,
    /// RAM the open segments cost: key indexes, deleted bitmaps, dictionaries.
    pub heap_bytes: usize,
    pub wal_bytes: u64,
    pub wal_sync: WalSync,
}

/// How one column of one segment turned out.
pub struct ColumnStats {
    pub segment: u64,
    pub name: String,
    pub kind: &'static str,
    pub encoding: &'static str,
    pub bytes: u64,
    pub rows: usize,
    /// Bytes per row for this column, as stored.
    pub bytes_per_row: f64,
    pub distinct: Option<usize>,
    pub min: Option<Value>,
    pub max: Option<Value>,
}

impl Db {
    /// Open (or create) a store with a schema written as `name:int,city:text`.
    pub fn open(path: impl AsRef<Path>, schema: Schema, options: Options) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let store = ColumnStore::open(&path, schema, options)?;
        Ok(Db { store, path })
    }

    /// Open (or create) with the one-text-column schema a key/value store implies.
    pub fn open_kv(path: impl AsRef<Path>, options: Options) -> io::Result<Self> {
        Db::open(path, Schema::kv(), options)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn schema(&self) -> &Schema {
        self.store.schema()
    }

    pub fn options(&self) -> &Options {
        self.store.options()
    }

    pub fn insert(&mut self, key: &[u8], row: Row) -> io::Result<()> {
        self.store.insert(key, row)
    }

    pub fn get_row(&self, key: &[u8]) -> io::Result<Option<Row>> {
        self.store.get_row(key)
    }

    /// Returns whether the key was actually live before the tombstone landed.
    pub fn delete(&mut self, key: &[u8]) -> io::Result<bool> {
        let existed = self.store.get_row(key)?.is_some();
        self.store.remove(key)?;
        Ok(existed)
    }

    /// The key/value view: value goes in the first column.
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.store.set(key, value)
    }

    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.store.get(key)
    }

    pub fn keys(&self) -> io::Result<Vec<Vec<u8>>> {
        self.store.keys()
    }

    pub fn scan(&self, query: &Query) -> io::Result<QueryResult> {
        self.store.scan(query)
    }

    pub fn aggregate(&self, column: usize, filter: Option<&Filter>) -> io::Result<AggResult> {
        self.store.aggregate(column, filter)
    }

    pub fn group_by(
        &self,
        by: usize,
        column: usize,
        filter: Option<&Filter>,
    ) -> io::Result<Vec<(Value, AggResult)>> {
        self.store.group_by(by, column, filter)
    }

    /// Parse `city=berlin` or `temp>=20` against the schema.
    ///
    /// Longest operator first, so `>=` is not read as `>` followed by a value
    /// that starts with `=`.
    pub fn parse_filter(&self, text: &str) -> io::Result<Filter> {
        for symbol in ["!=", "<>", ">=", "<=", "=", ">", "<"] {
            if let Some((name, raw)) = text.split_once(symbol) {
                let name = name.trim();
                let index = self.store.schema().index_of(name).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("no column `{name}` in this schema"),
                    )
                })?;
                let op = Compare::parse(symbol).expect("symbol from the list above");
                let value = Value::parse(raw.trim(), self.store.schema().kind(index))?;
                return Ok(Filter { column: index, op, value });
            }
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("`{text}` is not a filter - try city=berlin or temp>=20"),
        ))
    }

    /// Resolve column names to indexes; an empty list means every column.
    pub fn projection(&self, names: &[String]) -> io::Result<Vec<usize>> {
        if names.is_empty() {
            return Ok((0..self.store.schema().len()).collect());
        }
        names
            .iter()
            .map(|name| {
                self.store.schema().index_of(name).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("no column `{name}` in this schema"),
                    )
                })
            })
            .collect()
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        self.store.metrics().snapshot()
    }

    pub fn stats(&self) -> io::Result<Stats> {
        Ok(Stats {
            path: self.path.clone(),
            schema: self.store.schema().to_spec(),
            live_rows: self.store.row_count()?,
            stored_rows: self.store.stored_rows(),
            buffered_rows: self.store.buffered_rows(),
            row_group_rows: self.store.options().row_group_rows,
            segments: self.store.segment_count(),
            disk_bytes: self.store.disk_bytes(),
            heap_bytes: self.store.heap_bytes(),
            wal_bytes: self.store.wal_bytes()?,
            wal_sync: self.store.wal_sync(),
        })
    }

    /// Per column, per segment: which encoding won, and what it cost.
    pub fn column_stats(&self) -> Vec<ColumnStats> {
        let schema = self.store.schema();
        let mut stats = Vec::new();
        for segment in self.store.segments() {
            for (index, meta) in segment.columns().iter().enumerate() {
                stats.push(ColumnStats {
                    segment: segment.id(),
                    name: schema.columns[index].name.clone(),
                    kind: meta.kind.name(),
                    encoding: meta.encoding.name(),
                    bytes: meta.len,
                    rows: segment.rows(),
                    bytes_per_row: meta.len as f64 / segment.rows().max(1) as f64,
                    distinct: meta.dictionary.as_ref().map(Vec::len),
                    min: meta.summary.min.clone(),
                    max: meta.summary.max.clone(),
                });
            }
        }
        stats
    }

    pub fn sync(&self) -> io::Result<()> {
        self.store.sync()
    }

    /// Turn the write buffer into a segment: rows become columns here.
    pub fn flush(&mut self) -> io::Result<()> {
        self.store.flush()
    }

    /// Merge every segment, dropping tombstones and shadowed rows - and, just as
    /// importantly, re-encoding what is left.
    pub fn compact(&mut self) -> io::Result<CompactReport> {
        self.store.compact()
    }
}

/// Render a value for a human.
pub fn render(value: &Value) -> String {
    value.to_string()
}

/// Render arbitrary bytes: UTF-8 if it is UTF-8, hex otherwise.
pub fn render_key(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(s) if s.chars().all(|c| !c.is_control()) => s.to_string(),
        _ => {
            let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            format!("0x{hex}")
        }
    }
}

pub fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// The name of an aggregate, for output.
pub fn aggregate_name(aggregate: Aggregate) -> &'static str {
    aggregate.name()
}
