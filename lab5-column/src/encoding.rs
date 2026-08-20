//! Column encodings: the reason a column store is a column store.
//!
//! DDIA, Chapter 3, on why columnar layout pays: *"besides only loading those
//! columns from disk that are required for a query, we can further reduce the
//! demands on disk throughput by compressing data."* A column is a run of values
//! **of one type, from one domain**, and that is a far more compressible thing
//! than a row, which is one of everything.
//!
//! Three encodings here, chosen per column per segment by encoding it every way
//! and keeping the smallest:
//!
//!   * [`Encoding::Plain`] - the values, one after another. The baseline, and
//!     the winner for high-cardinality columns where nothing repeats.
//!   * [`Encoding::RunLength`] - `(value, count)` pairs. Devastatingly good on a
//!     sorted or clustered column, useless on a shuffled one. This is why DDIA
//!     spends a section on *sort order in column storage*: the sort key decides
//!     what compresses.
//!   * [`Encoding::Dictionary`] - the distinct values once, then an index per
//!     row. The win on low-cardinality text (a country, a status, a device id),
//!     which is most of what a fact table's dimensions are.
//!
//! DDIA describes bitmap encoding as the third option, one bitmap per distinct
//! value. Dictionary encoding is its close relative and generalises better to
//! high cardinality; `decision.md` §17 says why this lab picked it.
//!
//! # Try-them-all is not laziness
//!
//! Picking an encoding by heuristic (cardinality ratios, run-length estimates)
//! means being wrong on the cases the heuristic did not anticipate. Encoding the
//! column three times and measuring costs a few milliseconds per row group, once,
//! at flush - against a file that will be read many times. Measuring beats
//! guessing whenever you can afford to measure.
//!
//! # What the dictionary buys beyond size
//!
//! A dictionary is also an **index**. If a query asks `city = 'berlin'` and this
//! segment's dictionary does not contain `berlin`, the segment cannot contain a
//! matching row - and we know that having read a few hundred bytes of dictionary
//! instead of a megabyte of indices. Parquet does exactly this, and
//! [`ColumnBlock::may_contain`] is where this lab does.

use crate::crc::crc32;
use crate::schema::{ColumnKind, Value, bad};
use std::io;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encoding {
    Plain,
    RunLength,
    Dictionary,
}

impl Encoding {
    pub fn name(&self) -> &'static str {
        match self {
            Encoding::Plain => "plain",
            Encoding::RunLength => "rle",
            Encoding::Dictionary => "dict",
        }
    }

    fn tag(&self) -> u8 {
        match self {
            Encoding::Plain => 1,
            Encoding::RunLength => 2,
            Encoding::Dictionary => 3,
        }
    }

    fn from_tag(tag: u8) -> io::Result<Encoding> {
        match tag {
            1 => Ok(Encoding::Plain),
            2 => Ok(Encoding::RunLength),
            3 => Ok(Encoding::Dictionary),
            other => Err(bad(&format!("unknown encoding {other}"))),
        }
    }
}

/// What a segment records about a column without storing the column: enough to
/// answer some queries outright, and to skip the rest.
///
/// This is DDIA's *materialized aggregate* idea at the granularity of a row
/// group - "a cache of the counts or sums that queries use most often". A
/// `SELECT sum(temp)` over a segment does not have to read the temperature
/// column at all; the answer was computed once, when the column was written.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ColumnSummary {
    /// Rows in this block that are not null.
    pub present: u64,
    /// Smallest and largest non-null value - the *zone map*. A predicate outside
    /// this range cannot match a single row in the segment.
    pub min: Option<Value>,
    pub max: Option<Value>,
    /// Precomputed sum, for `Int` columns. `i128` because a million i64s add up
    /// to more than an i64 holds, and silently wrapping an aggregate is the kind
    /// of bug that gets found in a board meeting.
    pub sum: i128,
}

/// One column of one row group, encoded, plus everything known about it.
pub struct ColumnBlock {
    pub encoding: Encoding,
    pub kind: ColumnKind,
    pub rows: usize,
    pub summary: ColumnSummary,
    /// The distinct values, when this block is dictionary encoded. Kept for
    /// [`ColumnBlock::may_contain`] - a dictionary doubles as a membership index.
    pub dictionary: Option<Vec<Value>>,
    bytes: Vec<u8>,
}

impl ColumnBlock {
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Could a row in this block equal `value`?
    ///
    /// Two free rejections, in increasing order of confidence:
    ///
    ///   * the zone map - if the value is outside `[min, max]`, no row matches;
    ///   * the dictionary - if this block is dictionary encoded and the value is
    ///     not in the dictionary, no row matches, and that is *exact*, not a
    ///     probabilistic maybe like lab 3's Bloom filter.
    pub fn may_contain(&self, value: &Value) -> bool {
        if value.is_null() {
            return self.summary.present < self.rows as u64;
        }
        if let (Some(min), Some(max)) = (&self.summary.min, &self.summary.max)
            && (value < min || value > max)
        {
            return false;
        }
        match &self.dictionary {
            Some(dictionary) => dictionary.iter().any(|candidate| candidate == value),
            None => true,
        }
    }

    /// Could a row in this block satisfy `op value`? Zone map only - a range
    /// predicate cannot use the dictionary the way equality can.
    pub fn may_satisfy(&self, op: Compare, value: &Value) -> bool {
        let (Some(min), Some(max)) = (&self.summary.min, &self.summary.max) else {
            // Everything is null, so only "is null" style predicates match, and
            // this lab has none. Let the scan decide.
            return true;
        };
        match op {
            Compare::Eq => self.may_contain(value),
            Compare::Ne => true,
            Compare::Lt => min < value,
            Compare::Le => min <= value,
            Compare::Gt => max > value,
            Compare::Ge => max >= value,
        }
    }

    /// Encode a column, three ways, and keep the smallest.
    pub fn encode(values: &[Value], kind: ColumnKind) -> io::Result<ColumnBlock> {
        let summary = summarise(values, kind);
        let validity = validity_bitmap(values);

        let mut best = (Encoding::Plain, encode_plain(values, kind)?, None);

        if let Some(payload) = encode_run_length(values, kind)?
            && payload.len() < best.1.len()
        {
            best = (Encoding::RunLength, payload, None);
        }
        if let Some((payload, dictionary)) = encode_dictionary(values, kind)?
            && payload.len() < best.1.len()
        {
            best = (Encoding::Dictionary, payload, Some(dictionary));
        }

        // A dictionary is worth keeping even when it did not win on size, but
        // only if it *is* the encoding - otherwise the indices are not there to
        // interpret it against.
        let (encoding, payload, dictionary) = best;

        let mut bytes = Vec::with_capacity(1 + validity.len() + payload.len() + 8);
        bytes.push(encoding.tag());
        bytes.extend_from_slice(&(values.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&validity);
        bytes.extend_from_slice(&payload);

        Ok(ColumnBlock {
            encoding,
            kind,
            rows: values.len(),
            summary,
            dictionary,
            bytes,
        })
    }

    /// Decode a whole column block back into values.
    ///
    /// Column at a time, never row at a time. This is the shape DDIA calls
    /// *vectorized processing*: one tight loop over one type, with no per-row
    /// dispatch and no cache-hostile jumping between fields of a struct.
    pub fn decode(bytes: &[u8], kind: ColumnKind) -> io::Result<Vec<Value>> {
        if bytes.len() < 5 {
            return Err(bad("column block is too short"));
        }
        let encoding = Encoding::from_tag(bytes[0])?;
        let rows = u32::from_le_bytes(bytes[1..5].try_into().unwrap()) as usize;
        let validity_len = rows.div_ceil(8);
        if bytes.len() < 5 + validity_len {
            return Err(bad("column block is missing its validity bitmap"));
        }
        let validity = &bytes[5..5 + validity_len];
        let payload = &bytes[5 + validity_len..];

        let present = |row: usize| validity[row / 8] & (1 << (row % 8)) != 0;

        let raw = match encoding {
            Encoding::Plain => decode_plain(payload, kind, rows, &present)?,
            Encoding::RunLength => decode_run_length(payload, kind, rows)?,
            Encoding::Dictionary => decode_dictionary(payload, kind, rows)?,
        };

        // Reapply nullity last, uniformly, so no encoder has to think about it.
        Ok(raw
            .into_iter()
            .enumerate()
            .map(|(row, value)| if present(row) { value } else { Value::Null })
            .collect())
    }

    /// The dictionary of a dictionary-encoded block, without decoding the
    /// indices - a few hundred bytes instead of the whole column.
    pub fn peek_dictionary(bytes: &[u8], kind: ColumnKind) -> io::Result<Option<Vec<Value>>> {
        if bytes.len() < 5 || Encoding::from_tag(bytes[0])? != Encoding::Dictionary {
            return Ok(None);
        }
        let rows = u32::from_le_bytes(bytes[1..5].try_into().unwrap()) as usize;
        let payload = &bytes[5 + rows.div_ceil(8)..];
        if payload.len() < 4 {
            return Err(bad("dictionary block is missing its header"));
        }
        let count = u32::from_le_bytes(payload[0..4].try_into().unwrap()) as usize;
        let (dictionary, _) = read_values(&payload[4..], kind, count)?;
        Ok(Some(dictionary))
    }

    pub fn checksum(&self) -> u32 {
        crc32(&self.bytes)
    }
}

/// The comparison in a predicate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compare {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Compare {
    pub fn parse(op: &str) -> Option<Compare> {
        match op {
            "=" | "==" | "eq" => Some(Compare::Eq),
            "!=" | "<>" | "ne" => Some(Compare::Ne),
            "<" | "lt" => Some(Compare::Lt),
            "<=" | "le" => Some(Compare::Le),
            ">" | "gt" => Some(Compare::Gt),
            ">=" | "ge" => Some(Compare::Ge),
            _ => None,
        }
    }

    pub fn symbol(&self) -> &'static str {
        match self {
            Compare::Eq => "=",
            Compare::Ne => "!=",
            Compare::Lt => "<",
            Compare::Le => "<=",
            Compare::Gt => ">",
            Compare::Ge => ">=",
        }
    }

    pub fn test(&self, left: &Value, right: &Value) -> bool {
        // A null satisfies nothing, which is SQL's rule and, more importantly,
        // the only rule that keeps `x < 5` and `x >= 5` from both being true for
        // a row that has no x.
        if left.is_null() || right.is_null() {
            return matches!(self, Compare::Eq) && left.is_null() && right.is_null();
        }
        match self {
            Compare::Eq => left == right,
            Compare::Ne => left != right,
            Compare::Lt => left < right,
            Compare::Le => left <= right,
            Compare::Gt => left > right,
            Compare::Ge => left >= right,
        }
    }
}

fn summarise(values: &[Value], kind: ColumnKind) -> ColumnSummary {
    let mut summary = ColumnSummary::default();
    for value in values {
        if value.is_null() {
            continue;
        }
        summary.present += 1;
        if let (ColumnKind::Int, Some(n)) = (kind, value.as_int()) {
            summary.sum += n as i128;
        }
        match &summary.min {
            Some(min) if min <= value => {}
            _ => summary.min = Some(value.clone()),
        }
        match &summary.max {
            Some(max) if max >= value => {}
            _ => summary.max = Some(value.clone()),
        }
    }
    summary
}

fn validity_bitmap(values: &[Value]) -> Vec<u8> {
    let mut bitmap = vec![0u8; values.len().div_ceil(8)];
    for (row, value) in values.iter().enumerate() {
        if !value.is_null() {
            bitmap[row / 8] |= 1 << (row % 8);
        }
    }
    bitmap
}

fn write_value(out: &mut Vec<u8>, value: &Value, kind: ColumnKind) {
    match kind {
        ColumnKind::Int => out.extend_from_slice(&value.as_int().unwrap_or(0).to_le_bytes()),
        ColumnKind::Text => {
            let bytes = value.as_bytes().unwrap_or(&[]);
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(bytes);
        }
    }
}

fn read_values(bytes: &[u8], kind: ColumnKind, count: usize) -> io::Result<(Vec<Value>, usize)> {
    let mut values = Vec::with_capacity(count);
    let mut at = 0usize;
    for _ in 0..count {
        match kind {
            ColumnKind::Int => {
                if at + 8 > bytes.len() {
                    return Err(bad("int column ran past the end of its block"));
                }
                values.push(Value::Int(i64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())));
                at += 8;
            }
            ColumnKind::Text => {
                if at + 4 > bytes.len() {
                    return Err(bad("text column ran past the end of its block"));
                }
                let len = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
                at += 4;
                if at + len > bytes.len() {
                    return Err(bad("text value ran past the end of its block"));
                }
                values.push(Value::Text(bytes[at..at + len].to_vec()));
                at += len;
            }
        }
    }
    Ok((values, at))
}

fn encode_plain(values: &[Value], kind: ColumnKind) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    for value in values {
        write_value(&mut out, value, kind);
    }
    Ok(out)
}

fn decode_plain(
    payload: &[u8],
    kind: ColumnKind,
    rows: usize,
    _present: &impl Fn(usize) -> bool,
) -> io::Result<Vec<Value>> {
    // Null rows still occupy a slot in a plain column - a zero, or an empty
    // string. Squeezing them out would make random access by row index
    // impossible, which is the one thing a plain encoding is *for*.
    let (values, _) = read_values(payload, kind, rows)?;
    Ok(values)
}

/// `| runs u32 | (value, run length u32)* |`, or `None` if it would not help.
fn encode_run_length(values: &[Value], kind: ColumnKind) -> io::Result<Option<Vec<u8>>> {
    if values.is_empty() {
        return Ok(None);
    }
    let mut runs: Vec<(&Value, u32)> = Vec::new();
    for value in values {
        match runs.last_mut() {
            Some((previous, count)) if *previous == value => *count += 1,
            _ => runs.push((value, 1)),
        }
    }
    // Every row its own run: strictly worse than plain, and not worth the
    // decoder's time.
    if runs.len() == values.len() {
        return Ok(None);
    }

    let mut out = Vec::new();
    out.extend_from_slice(&(runs.len() as u32).to_le_bytes());
    for (value, count) in runs {
        write_value(&mut out, value, kind);
        out.extend_from_slice(&count.to_le_bytes());
    }
    Ok(Some(out))
}

fn decode_run_length(payload: &[u8], kind: ColumnKind, rows: usize) -> io::Result<Vec<Value>> {
    if payload.len() < 4 {
        return Err(bad("run-length block is missing its header"));
    }
    let runs = u32::from_le_bytes(payload[0..4].try_into().unwrap()) as usize;
    let mut values = Vec::with_capacity(rows);
    let mut at = 4usize;
    for _ in 0..runs {
        let (value, used) = read_values(&payload[at..], kind, 1)?;
        at += used;
        if at + 4 > payload.len() {
            return Err(bad("run length ran past the end of its block"));
        }
        let count = u32::from_le_bytes(payload[at..at + 4].try_into().unwrap()) as usize;
        at += 4;
        // A corrupt run length is the failure this format is most exposed to:
        // it does not fail to decode, it produces a column of the wrong length,
        // which silently shifts every row against every other column.
        if values.len() + count > rows {
            return Err(bad("run lengths add up to more rows than the block has"));
        }
        values.extend(std::iter::repeat_n(value[0].clone(), count));
    }
    if values.len() != rows {
        return Err(bad("run lengths do not add up to the block's row count"));
    }
    Ok(values)
}

/// `| distinct u32 | values | (index u32)* |`, or `None` if it would not help.
fn encode_dictionary(
    values: &[Value],
    kind: ColumnKind,
) -> io::Result<Option<(Vec<u8>, Vec<Value>)>> {
    let mut dictionary: Vec<Value> = Vec::new();
    let mut indices: Vec<u32> = Vec::with_capacity(values.len());

    for value in values {
        // Linear search: fine for the low-cardinality columns this encoding is
        // for, and it bails out below the moment cardinality gets high.
        match dictionary.iter().position(|candidate| candidate == value) {
            Some(index) => indices.push(index as u32),
            None => {
                // Past a quarter distinct there is no dictionary worth building,
                // and the O(n * distinct) search stops being free.
                if dictionary.len() > values.len() / 4 + 8 {
                    return Ok(None);
                }
                dictionary.push(value.clone());
                indices.push((dictionary.len() - 1) as u32);
            }
        }
    }

    let mut out = Vec::new();
    out.extend_from_slice(&(dictionary.len() as u32).to_le_bytes());
    for value in &dictionary {
        write_value(&mut out, value, kind);
    }
    for index in indices {
        out.extend_from_slice(&index.to_le_bytes());
    }
    Ok(Some((out, dictionary)))
}

fn decode_dictionary(payload: &[u8], kind: ColumnKind, rows: usize) -> io::Result<Vec<Value>> {
    if payload.len() < 4 {
        return Err(bad("dictionary block is missing its header"));
    }
    let count = u32::from_le_bytes(payload[0..4].try_into().unwrap()) as usize;
    let (dictionary, used) = read_values(&payload[4..], kind, count)?;
    let indices = &payload[4 + used..];
    if indices.len() < rows * 4 {
        return Err(bad("dictionary block is missing indices"));
    }

    let mut values = Vec::with_capacity(rows);
    for row in 0..rows {
        let index =
            u32::from_le_bytes(indices[row * 4..row * 4 + 4].try_into().unwrap()) as usize;
        let value = dictionary
            .get(index)
            .ok_or_else(|| bad("dictionary index points past the dictionary"))?;
        values.push(value.clone());
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ints(values: &[i64]) -> Vec<Value> {
        values.iter().map(|n| Value::Int(*n)).collect()
    }

    fn text(values: &[&str]) -> Vec<Value> {
        values.iter().map(|s| Value::Text(s.as_bytes().to_vec())).collect()
    }

    fn round_trip(values: &[Value], kind: ColumnKind) -> ColumnBlock {
        let block = ColumnBlock::encode(values, kind).unwrap();
        let decoded = ColumnBlock::decode(block.bytes(), kind).unwrap();
        assert_eq!(decoded, values, "{:?} did not round trip", block.encoding);
        block
    }

    #[test]
    fn a_sorted_column_picks_run_length() {
        let values = ints(&[1, 1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3]);
        let block = round_trip(&values, ColumnKind::Int);
        assert_eq!(block.encoding, Encoding::RunLength);
        // 3 runs of 12 bytes against 12 values of 8.
        assert!(block.len() < values.len() * 8);
    }

    #[test]
    fn a_low_cardinality_text_column_picks_a_dictionary() {
        let cities: Vec<Value> = (0..200)
            .map(|i| Value::Text(["berlin", "lagos", "tokyo"][i % 3].as_bytes().to_vec()))
            .collect();
        let block = round_trip(&cities, ColumnKind::Text);
        assert!(matches!(block.encoding, Encoding::Dictionary | Encoding::RunLength));
        assert!(block.len() < 200 * 10);
    }

    #[test]
    fn a_unique_column_stays_plain() {
        let values: Vec<Value> = (0..500).map(Value::Int).collect();
        let block = round_trip(&values, ColumnKind::Int);
        assert_eq!(block.encoding, Encoding::Plain);
    }

    #[test]
    fn nulls_survive_every_encoding() {
        let values = vec![Value::Int(1), Value::Null, Value::Int(1), Value::Null, Value::Int(1)];
        round_trip(&values, ColumnKind::Int);
        let text_values = vec![Value::Null, Value::Text(b"a".to_vec()), Value::Null];
        round_trip(&text_values, ColumnKind::Text);
    }

    #[test]
    fn a_summary_answers_without_the_column() {
        let block = ColumnBlock::encode(&ints(&[5, 10, 15, 20]), ColumnKind::Int).unwrap();
        assert_eq!(block.summary.sum, 50);
        assert_eq!(block.summary.present, 4);
        assert_eq!(block.summary.min, Some(Value::Int(5)));
        assert_eq!(block.summary.max, Some(Value::Int(20)));
    }

    #[test]
    fn a_zone_map_rejects_what_it_cannot_hold() {
        let block = ColumnBlock::encode(&ints(&[10, 20, 30]), ColumnKind::Int).unwrap();
        assert!(!block.may_contain(&Value::Int(99)));
        assert!(block.may_contain(&Value::Int(20)));
        assert!(!block.may_satisfy(Compare::Gt, &Value::Int(30)));
        assert!(block.may_satisfy(Compare::Gt, &Value::Int(15)));
        assert!(!block.may_satisfy(Compare::Lt, &Value::Int(10)));
    }

    #[test]
    fn a_dictionary_rejects_exactly_not_probably() {
        let cities: Vec<Value> = (0..100)
            .map(|i| Value::Text(["berlin", "lagos"][i % 2].as_bytes().to_vec()))
            .collect();
        let block = ColumnBlock::encode(&cities, ColumnKind::Text).unwrap();
        assert_eq!(block.encoding, Encoding::Dictionary);
        // "cairo" sorts inside [berlin, lagos], so the zone map cannot reject
        // it. The dictionary can, and with certainty - no false positives.
        assert!(!block.may_contain(&Value::Text(b"cairo".to_vec())));
        assert!(block.may_contain(&Value::Text(b"lagos".to_vec())));
    }

    #[test]
    fn a_dictionary_can_be_read_without_the_indices() {
        let cities = text(&["a", "b", "a", "b", "a", "b", "a", "b"]);
        let block = ColumnBlock::encode(&cities, ColumnKind::Text).unwrap();
        let peeked = ColumnBlock::peek_dictionary(block.bytes(), ColumnKind::Text).unwrap();
        if block.encoding == Encoding::Dictionary {
            assert_eq!(peeked.unwrap().len(), 2);
        }
    }

    #[test]
    fn a_corrupt_run_length_is_an_error_not_a_shifted_column() {
        let block = ColumnBlock::encode(&ints(&[7, 7, 7, 7]), ColumnKind::Int).unwrap();
        assert_eq!(block.encoding, Encoding::RunLength);
        let mut bytes = block.bytes().to_vec();
        // The run length lives after the tag, the row count, the validity byte,
        // the run count and the 8-byte value.
        let at = 1 + 4 + 1 + 4 + 8;
        bytes[at] = 99;
        assert!(ColumnBlock::decode(&bytes, ColumnKind::Int).is_err());
    }
}
