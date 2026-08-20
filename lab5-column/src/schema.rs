//! Typed columns, and the rows that pass through on their way to becoming them.
//!
//! Labs 1-4 stored opaque bytes: a key and a value, and the engine never looked
//! inside either. That is the right interface for a key/value store, and it is
//! exactly what a column store cannot do. To store a column of integers *as* a
//! column of integers - one contiguous run of 8-byte values, run-length encoded
//! where they repeat - the engine has to know that they are integers.
//!
//! So this lab has a schema, and that is the first real departure from the rest
//! of the series. DDIA's analytic chapter assumes one throughout: a fact table
//! with a hundred columns, of which a query reads three.
//!
//! Two types, which is enough to show every idea:
//!
//!   * `Int` - a 64-bit signed integer. Fixed width, so a column is an array,
//!     and min/max/sum can be precomputed for it.
//!   * `Text` - arbitrary bytes. Variable width, so a column needs lengths, and
//!     the interesting compression is dictionary encoding.
//!
//! Nulls are represented once, in a validity bitmap per column block, rather
//! than as a sentinel value per type. A sentinel steals a value from the domain
//! (which integer means "no integer"?) and, worse, it cannot be skipped: a
//! bitmap lets a scan test 64 rows for null with one word.

use std::fmt;
use std::io;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnKind {
    Int,
    Text,
}

impl ColumnKind {
    pub fn name(&self) -> &'static str {
        match self {
            ColumnKind::Int => "int",
            ColumnKind::Text => "text",
        }
    }

    fn tag(&self) -> u8 {
        match self {
            ColumnKind::Int => 1,
            ColumnKind::Text => 2,
        }
    }

    fn from_tag(tag: u8) -> io::Result<ColumnKind> {
        match tag {
            1 => Ok(ColumnKind::Int),
            2 => Ok(ColumnKind::Text),
            other => Err(bad(&format!("unknown column type {other}"))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub kind: ColumnKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Schema {
    pub columns: Vec<Column>,
}

impl Schema {
    /// The schema a plain key/value store implies: one text column, called
    /// `value`. This is what makes the shared conformance suite runnable against
    /// a column store at all - `set(k, v)` becomes a one-column row.
    pub fn kv() -> Schema {
        Schema { columns: vec![Column { name: "value".into(), kind: ColumnKind::Text }] }
    }

    /// Parse `name:int,city:text`. Deliberately a human-readable format, because
    /// unlike lab 3's manifest this file is something a person writes.
    pub fn parse(spec: &str) -> io::Result<Schema> {
        let mut columns = Vec::new();
        for part in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let (name, kind) = part
                .split_once(':')
                .ok_or_else(|| bad(&format!("column `{part}` needs a type, as name:int")))?;
            let kind = match kind.trim().to_ascii_lowercase().as_str() {
                "int" | "i64" => ColumnKind::Int,
                "text" | "str" | "string" | "bytes" => ColumnKind::Text,
                other => return Err(bad(&format!("unknown type `{other}`, want int or text"))),
            };
            let name = name.trim().to_string();
            if name.is_empty() {
                return Err(bad("a column needs a name"));
            }
            if columns.iter().any(|c: &Column| c.name == name) {
                return Err(bad(&format!("duplicate column `{name}`")));
            }
            columns.push(Column { name, kind });
        }
        if columns.is_empty() {
            return Err(bad("a schema needs at least one column"));
        }
        Ok(Schema { columns })
    }

    pub fn to_spec(&self) -> String {
        self.columns
            .iter()
            .map(|c| format!("{}:{}", c.name, c.kind.name()))
            .collect::<Vec<_>>()
            .join(",")
    }

    pub fn len(&self) -> usize {
        self.columns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    pub fn kind(&self, index: usize) -> ColumnKind {
        self.columns[index].kind
    }

    /// Check a row against the schema before it goes anywhere near the log.
    ///
    /// A row that reaches a segment with the wrong arity or the wrong types
    /// cannot be repaired later: by then it is spread across N column blocks,
    /// each of which believes it holds one value per row.
    pub fn validate(&self, row: &[Value]) -> io::Result<()> {
        if row.len() != self.columns.len() {
            return Err(bad(&format!(
                "row has {} values, schema has {} columns",
                row.len(),
                self.columns.len()
            )));
        }
        for (value, column) in row.iter().zip(&self.columns) {
            let ok = matches!(
                (value, column.kind),
                (Value::Null, _) | (Value::Int(_), ColumnKind::Int) | (Value::Text(_), ColumnKind::Text)
            );
            if !ok {
                return Err(bad(&format!(
                    "column `{}` is {}, got {}",
                    column.name,
                    column.kind.name(),
                    value.type_name()
                )));
            }
        }
        Ok(())
    }

    /// Build a row from `name=value` pairs, filling anything unmentioned with
    /// null. The CLI and the HTTP layer both speak this.
    pub fn row_from_pairs(&self, pairs: &[(String, String)]) -> io::Result<Vec<Value>> {
        let mut row = vec![Value::Null; self.columns.len()];
        for (name, raw) in pairs {
            let index = self
                .index_of(name)
                .ok_or_else(|| bad(&format!("no column `{name}` in this schema")))?;
            row[index] = Value::parse(raw, self.columns[index].kind)?;
        }
        Ok(row)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum Value {
    #[default]
    Null,
    Int(i64),
    Text(Vec<u8>),
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Null => "null",
            Value::Int(_) => "int",
            Value::Text(_) => "text",
        }
    }

    pub fn parse(raw: &str, kind: ColumnKind) -> io::Result<Value> {
        if raw.is_empty() || raw == "null" {
            return Ok(Value::Null);
        }
        match kind {
            ColumnKind::Int => raw
                .parse::<i64>()
                .map(Value::Int)
                .map_err(|_| bad(&format!("`{raw}` is not an integer"))),
            ColumnKind::Text => Ok(Value::Text(raw.as_bytes().to_vec())),
        }
    }

    pub fn as_int(&self) -> Option<i64> {
        match self {
            Value::Int(n) => Some(*n),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Text(bytes) => Some(bytes),
            _ => None,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => write!(f, "null"),
            Value::Int(n) => write!(f, "{n}"),
            Value::Text(bytes) => match std::str::from_utf8(bytes) {
                Ok(s) if s.chars().all(|c| !c.is_control()) => write!(f, "{s}"),
                _ => {
                    write!(f, "0x")?;
                    for byte in bytes {
                        write!(f, "{byte:02x}")?;
                    }
                    Ok(())
                }
            },
        }
    }
}

/// A row on its way in: still row-shaped, because that is how it arrives and how
/// the write-ahead log records it. It stops being row-shaped at the flush.
pub type Row = Vec<Value>;

/// Serialise a row for the log: `| count u32 | (tag u8, payload)* |`.
///
/// Note that the log is **row-oriented** while the segments are
/// column-oriented, and that is not an inconsistency. A log is written once and
/// read only on recovery, in order, in full - which is precisely the access
/// pattern rows are good at. Columns pay off when you read a slice of the data
/// many times, which is the segments' job, not the log's.
pub fn encode_row(row: &[Value]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(row.len() as u32).to_le_bytes());
    for value in row {
        match value {
            Value::Null => out.push(0),
            Value::Int(n) => {
                out.push(1);
                out.extend_from_slice(&n.to_le_bytes());
            }
            Value::Text(bytes) => {
                out.push(2);
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(bytes);
            }
        }
    }
    out
}

pub fn decode_row(bytes: &[u8]) -> io::Result<Row> {
    if bytes.len() < 4 {
        return Err(bad("row is too short to hold a count"));
    }
    let count = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    let mut row = Vec::with_capacity(count);
    let mut at = 4usize;
    for _ in 0..count {
        if at >= bytes.len() {
            return Err(bad("row ended early"));
        }
        let tag = bytes[at];
        at += 1;
        match tag {
            0 => row.push(Value::Null),
            1 => {
                if at + 8 > bytes.len() {
                    return Err(bad("int ran past the end of the row"));
                }
                row.push(Value::Int(i64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())));
                at += 8;
            }
            2 => {
                if at + 4 > bytes.len() {
                    return Err(bad("text length ran past the end of the row"));
                }
                let len = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
                at += 4;
                if at + len > bytes.len() {
                    return Err(bad("text ran past the end of the row"));
                }
                row.push(Value::Text(bytes[at..at + len].to_vec()));
                at += len;
            }
            other => return Err(bad(&format!("unknown value tag {other}"))),
        }
    }
    Ok(row)
}

/// Write the schema out as text, next to the data.
///
/// A person may have to read this file at three in the morning, and a person
/// cannot read a binary manifest. It is a handful of bytes written once at
/// creation; the argument for packing it is not worth the argument against
/// being able to `cat` it.
pub fn write_schema(path: &std::path::Path, schema: &Schema) -> io::Result<()> {
    std::fs::write(path, format!("{}\n", schema.to_spec()))
}

pub fn read_schema(path: &std::path::Path) -> io::Result<Option<Schema>> {
    match std::fs::read_to_string(path) {
        Ok(text) => Schema::parse(text.trim()).map(Some),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub(crate) fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_string())
}

/// A column's on-disk type tag, exposed for the segment writer.
pub(crate) fn kind_tag(kind: ColumnKind) -> u8 {
    kind.tag()
}

pub(crate) fn kind_from_tag(tag: u8) -> io::Result<ColumnKind> {
    ColumnKind::from_tag(tag)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_schema_round_trips_through_its_text_form() {
        let schema = Schema::parse("city:text,temp:int,readings:int").unwrap();
        assert_eq!(schema.len(), 3);
        assert_eq!(schema.index_of("temp"), Some(1));
        assert_eq!(Schema::parse(&schema.to_spec()).unwrap(), schema);
    }

    #[test]
    fn a_row_round_trips_through_the_log_format() {
        let row = vec![Value::Text(b"berlin".to_vec()), Value::Int(-40), Value::Null];
        assert_eq!(decode_row(&encode_row(&row)).unwrap(), row);
    }

    #[test]
    fn a_row_of_the_wrong_shape_is_refused() {
        let schema = Schema::parse("city:text,temp:int").unwrap();
        assert!(schema.validate(&[Value::Text(b"berlin".to_vec())]).is_err());
        assert!(schema.validate(&[Value::Int(1), Value::Int(2)]).is_err());
        assert!(schema.validate(&[Value::Text(b"b".to_vec()), Value::Int(2)]).is_ok());
        // Null is allowed in any column - that is what makes it null.
        assert!(schema.validate(&[Value::Null, Value::Null]).is_ok());
    }
}
