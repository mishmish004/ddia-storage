//! Interactive console for the column store.
//!
//!   cargo run -p lab5-column --bin column-cli -- --schema city:text,temp:int data/mycol
//!   cargo run -p lab5-column --bin column-cli -- data/mycol           (schema from disk)
//!   cargo run -p lab5-column --bin column-cli -- --tiny data/mycol    (segments in seconds)
//!
//! The schema is needed only when creating a store; afterwards it is read from
//! the `SCHEMA` file, and passing a different one is an error.
//!
//! This is the one lab whose console is not a key/value console. `scan`, `sum`
//! and `groupby` are the commands that matter - `get` is here mostly to show how
//! ill-suited a column store is to being asked for one row.

use lab5_column::db::{human_bytes, render, render_key, Db};
use lab5_column::{Aggregate, Filter, Options, Query, Schema, Value, WalSync};
use std::io::{self, BufRead, Write};

const DEFAULT_PATH: &str = "column.db";

fn main() -> io::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();

    if matches!(args.first().map(String::as_str), Some("-h" | "--help")) {
        print_usage();
        return Ok(());
    }

    let mut options = Options::default();
    let mut schema: Option<Schema> = None;
    loop {
        match args.first().map(String::as_str) {
            Some("--tiny") => {
                args.remove(0);
                options = Options { wal_sync: options.wal_sync, ..Options::tiny() };
            }
            Some("--fsync") => {
                args.remove(0);
                options.wal_sync = WalSync::EveryWrite;
            }
            Some("--no-compact") => {
                args.remove(0);
                options.auto_compact = false;
            }
            Some("--rows") => {
                args.remove(0);
                if args.is_empty() {
                    eprintln!("ERR --rows needs a value");
                    return Ok(());
                }
                let raw = args.remove(0);
                match raw.parse() {
                    Ok(n) => options.row_group_rows = n,
                    Err(_) => {
                        eprintln!("ERR --rows expects a number, got `{raw}`");
                        return Ok(());
                    }
                }
            }
            Some("--schema") => {
                args.remove(0);
                if args.is_empty() {
                    eprintln!("ERR --schema needs a spec, e.g. city:text,temp:int");
                    return Ok(());
                }
                let spec = args.remove(0);
                match Schema::parse(&spec) {
                    Ok(parsed) => schema = Some(parsed),
                    Err(e) => {
                        eprintln!("ERR {e}");
                        return Ok(());
                    }
                }
            }
            _ => break,
        }
    }

    let (path, command) = match args.split_first() {
        Some((path, rest)) => (path.clone(), rest.to_vec()),
        None => (DEFAULT_PATH.to_string(), Vec::new()),
    };

    // No schema given: use whatever the store already has, or fall back to the
    // key/value shape for a fresh one.
    let schema = match schema {
        Some(schema) => schema,
        None => match lab5_column::schema::read_schema(&std::path::Path::new(&path).join("SCHEMA"))? {
            Some(existing) => existing,
            None => Schema::kv(),
        },
    };

    let mut db = Db::open(&path, schema, options)?;

    if !command.is_empty() {
        let line = command.join(" ");
        let mut out = io::stdout().lock();
        dispatch(&mut db, &line, &mut out)?;
        return db.sync();
    }

    repl(&mut db)
}

enum Flow {
    Continue,
    Quit,
}

fn repl(db: &mut Db) -> io::Result<()> {
    let stats = db.stats()?;
    println!(
        "column {} [{}]",
        stats.path.display(),
        stats.schema
    );
    println!(
        "{} live rows in {} segments ({}), {} buffered, row groups of {}",
        stats.live_rows,
        stats.segments,
        human_bytes(stats.disk_bytes),
        stats.buffered_rows,
        stats.row_group_rows
    );
    println!("type `help` for commands, `quit` to exit");

    let stdin = io::stdin();
    let mut lines = stdin.lock().lines();
    loop {
        print!("column> ");
        io::stdout().flush()?;

        let Some(line) = lines.next() else {
            println!();
            return db.sync();
        };
        let line = line?;

        let mut out = io::stdout().lock();
        match dispatch(db, &line, &mut out)? {
            Flow::Continue => {}
            Flow::Quit => {
                drop(out);
                return db.sync();
            }
        }
    }
}

fn dispatch(db: &mut Db, line: &str, out: &mut impl Write) -> io::Result<Flow> {
    let line = line.trim();
    if line.is_empty() {
        return Ok(Flow::Continue);
    }
    let (verb, rest) = split_once_ws(line);

    match verb.to_ascii_lowercase().as_str() {
        // `insert <key> col=value col=value ...`
        "insert" | "put" => {
            let (key, pairs) = split_once_ws(rest);
            if key.is_empty() {
                writeln!(out, "ERR usage: insert <key> <col>=<value> ...")?;
                return Ok(Flow::Continue);
            }
            let pairs: Vec<(String, String)> = pairs
                .split_whitespace()
                .filter_map(|pair| pair.split_once('='))
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect();
            match db.schema().row_from_pairs(&pairs) {
                Ok(row) => {
                    db.insert(key.as_bytes(), row)?;
                    writeln!(out, "OK")?;
                }
                Err(e) => writeln!(out, "ERR {e}")?,
            }
        }
        "set" => {
            let (key, value) = split_once_ws(rest);
            if key.is_empty() {
                writeln!(out, "ERR usage: set <key> <value>")?;
                return Ok(Flow::Continue);
            }
            match db.set(key.as_bytes(), value.as_bytes()) {
                Ok(()) => writeln!(out, "OK")?,
                Err(e) => writeln!(out, "ERR {e}")?,
            }
        }
        "get" => {
            if rest.is_empty() {
                writeln!(out, "ERR usage: get <key>")?;
                return Ok(Flow::Continue);
            }
            match db.get_row(rest.as_bytes())? {
                Some(row) => {
                    let rendered: Vec<String> = db
                        .schema()
                        .columns
                        .iter()
                        .zip(&row)
                        .map(|(column, value)| format!("{}={}", column.name, render(value)))
                        .collect();
                    writeln!(out, "{}", rendered.join(" "))?;
                }
                None => writeln!(out, "(nil)")?,
            }
        }
        "del" | "delete" | "rm" => {
            if rest.is_empty() {
                writeln!(out, "ERR usage: del <key>")?;
                return Ok(Flow::Continue);
            }
            let existed = db.delete(rest.as_bytes())?;
            writeln!(out, "{}", if existed { "OK" } else { "OK (key was absent)" })?;
        }
        // `scan [col,col] [where col=value] [limit n]`
        "scan" | "select" => match parse_query(db, rest) {
            Ok((query, names)) => {
                let result = db.scan(&query)?;
                writeln!(out, "key  {}", names.join("  "))?;
                for (key, row) in result.keys.iter().zip(&result.rows) {
                    let values: Vec<String> = row.iter().map(render).collect();
                    writeln!(out, "{}  {}", render_key(key), values.join("  "))?;
                }
                writeln!(
                    out,
                    "({} rows matched, {} examined, {} segments skipped)",
                    result.matched, result.examined, result.segments_skipped
                )?;
            }
            Err(e) => writeln!(out, "ERR {e}")?,
        },
        // `sum <col> [where ...]`, and friends
        "sum" | "count" | "min" | "max" => {
            let aggregate = Aggregate::parse(verb).expect("matched above");
            match parse_aggregate(db, rest, aggregate) {
                Ok((column, filter)) => {
                    let result = db.aggregate(column, filter.as_ref())?;
                    writeln!(
                        out,
                        "{} = {}{}",
                        aggregate.name(),
                        render(&result.value(aggregate)),
                        if result.from_metadata { "   (from segment metadata, no columns read)" } else { "" }
                    )?;
                }
                Err(e) => writeln!(out, "ERR {e}")?,
            }
        }
        // `groupby <col> <agg> <col> [where ...]`
        "groupby" | "group" => {
            let parts: Vec<&str> = rest.splitn(4, char::is_whitespace).collect();
            if parts.len() < 3 {
                writeln!(out, "ERR usage: groupby <column> <sum|count|min|max> <column> [where ...]")?;
                return Ok(Flow::Continue);
            }
            let Some(by) = db.schema().index_of(parts[0]) else {
                writeln!(out, "ERR no column `{}`", parts[0])?;
                return Ok(Flow::Continue);
            };
            let Some(aggregate) = Aggregate::parse(parts[1]) else {
                writeln!(out, "ERR `{}` is not an aggregate", parts[1])?;
                return Ok(Flow::Continue);
            };
            let Some(column) = db.schema().index_of(parts[2]) else {
                writeln!(out, "ERR no column `{}`", parts[2])?;
                return Ok(Flow::Continue);
            };
            let filter = match parts.get(3) {
                Some(rest) => match parse_where(db, rest) {
                    Ok(filter) => filter,
                    Err(e) => {
                        writeln!(out, "ERR {e}")?;
                        return Ok(Flow::Continue);
                    }
                },
                None => None,
            };

            let groups = db.group_by(by, column, filter.as_ref())?;
            for (value, result) in &groups {
                writeln!(out, "{}  {}", render(value), render(&result.value(aggregate)))?;
            }
            writeln!(out, "({} groups)", groups.len())?;
        }
        "keys" => {
            let keys = db.keys()?;
            for key in keys.iter().take(200) {
                writeln!(out, "{}", render_key(key))?;
            }
            if keys.len() > 200 {
                writeln!(out, "... and {} more", keys.len() - 200)?;
            }
            writeln!(out, "({} keys)", keys.len())?;
        }
        "load" => {
            // Demo data: enough rows, with enough repetition, that the encodings
            // have something to chew on.
            let count: u32 = match rest.trim().parse() {
                Ok(n) => n,
                Err(_) => {
                    writeln!(out, "ERR usage: load <count>")?;
                    return Ok(Flow::Continue);
                }
            };
            let cities = ["berlin", "lagos", "tokyo", "quito", "cairo"];
            let schema = db.schema().clone();
            for i in 0..count {
                let mut row = vec![Value::Null; schema.len()];
                for (index, column) in schema.columns.iter().enumerate() {
                    row[index] = match column.kind {
                        lab5_column::ColumnKind::Text => Value::Text(
                            cities[(i as usize + index) % cities.len()].as_bytes().to_vec(),
                        ),
                        lab5_column::ColumnKind::Int => Value::Int((i % 50) as i64),
                    };
                }
                db.insert(format!("row{i:07}").as_bytes(), row)?;
            }
            let stats = db.stats()?;
            writeln!(out, "OK ({} live rows, {} segments)", stats.live_rows, stats.segments)?;
        }
        "schema" => {
            for (index, column) in db.schema().columns.iter().enumerate() {
                writeln!(out, "{index}  {:<16} {}", column.name, column.kind.name())?;
            }
        }
        "columns" | "segments" => {
            writeln!(out, "seg  column            type  encoding  bytes  bytes/row  distinct  min..max")?;
            for stat in db.column_stats() {
                writeln!(
                    out,
                    "{:>3}  {:<16}  {:<4}  {:<8}  {:>5}  {:>9.2}  {:>8}  {}..{}",
                    stat.segment,
                    stat.name,
                    stat.kind,
                    stat.encoding,
                    stat.bytes,
                    stat.bytes_per_row,
                    stat.distinct.map(|d| d.to_string()).unwrap_or_else(|| "-".into()),
                    stat.min.as_ref().map(render).unwrap_or_else(|| "-".into()),
                    stat.max.as_ref().map(render).unwrap_or_else(|| "-".into()),
                )?;
            }
        }
        "stats" => {
            let stats = db.stats()?;
            let metrics = db.metrics();
            writeln!(out, "path        : {}", stats.path.display())?;
            writeln!(out, "schema      : {}", stats.schema)?;
            writeln!(out, "live rows   : {}", stats.live_rows)?;
            writeln!(
                out,
                "stored rows : {} ({:.1}x space amplification)",
                stats.stored_rows,
                stats.stored_rows as f64 / stats.live_rows.max(1) as f64
            )?;
            writeln!(out, "buffered    : {} / {}", stats.buffered_rows, stats.row_group_rows)?;
            writeln!(out, "segments    : {}", stats.segments)?;
            writeln!(out, "disk        : {}", human_bytes(stats.disk_bytes))?;
            writeln!(
                out,
                "bytes/row   : {:.1}",
                stats.disk_bytes as f64 / stats.stored_rows.max(1) as f64
            )?;
            writeln!(out, "metadata RAM: {}", human_bytes(stats.heap_bytes as u64))?;
            writeln!(out, "wal         : {}", human_bytes(stats.wal_bytes))?;
            writeln!(out, "flushes     : {}", metrics.flushes)?;
            writeln!(out, "compactions : {}", metrics.compactions)?;
        }
        "metrics" => {
            let m = db.metrics();
            writeln!(out, "point reads             : {} ({} from the buffer)", m.reads, m.buffer_hits)?;
            writeln!(out, "scans                   : {} ({} rows examined)", m.scans, m.rows_scanned)?;
            writeln!(out, "column blocks decoded   : {}", m.columns_decoded)?;
            writeln!(out, "column bytes read       : {}", human_bytes(m.column_bytes_read))?;
            writeln!(out, "key bytes read          : {}", human_bytes(m.key_bytes_read))?;
            writeln!(out, "segments skipped (zone) : {}", m.zone_map_skips)?;
            writeln!(out, "segments skipped (dict) : {}", m.dictionary_skips)?;
            writeln!(out, "aggregates from metadata: {}", m.summary_aggregates)?;
            writeln!(out, "aggregates that scanned : {}", m.scanned_aggregates)?;
        }
        "flush" => {
            db.flush()?;
            let stats = db.stats()?;
            writeln!(out, "OK ({} segments)", stats.segments)?;
        }
        "compact" => {
            let report = db.compact()?;
            writeln!(
                out,
                "merged {} segments into {}: {} -> {} rows, {} -> {} ({:.1}% reclaimed)",
                report.segments_before,
                report.segments_after,
                report.rows_before,
                report.rows_after,
                human_bytes(report.bytes_before),
                human_bytes(report.bytes_after),
                100.0 * report.reclaimed_ratio()
            )?;
        }
        "sync" | "fsync" => {
            db.sync()?;
            writeln!(out, "OK (durable)")?;
        }
        "help" | "?" => print_help(out)?,
        "quit" | "exit" => return Ok(Flow::Quit),
        other => writeln!(out, "ERR unknown command `{other}` - try `help`")?,
    }
    Ok(Flow::Continue)
}

/// `[col,col] [where col=value] [limit n]`
fn parse_query(db: &Db, rest: &str) -> io::Result<(Query, Vec<String>)> {
    let mut projection_names: Vec<String> = Vec::new();
    let mut filter_text: Option<String> = None;
    let mut limit: Option<usize> = None;

    let mut words = rest.split_whitespace().peekable();
    if let Some(first) = words.peek()
        && !first.eq_ignore_ascii_case("where")
        && !first.eq_ignore_ascii_case("limit")
    {
        projection_names = words
            .next()
            .unwrap()
            .split(',')
            .filter(|s| !s.is_empty() && *s != "*")
            .map(str::to_string)
            .collect();
    }
    while let Some(word) = words.next() {
        if word.eq_ignore_ascii_case("where") {
            filter_text = words.next().map(str::to_string);
        } else if word.eq_ignore_ascii_case("limit") {
            limit = words.next().and_then(|n| n.parse().ok());
        }
    }

    let projection = db.projection(&projection_names)?;
    let names: Vec<String> = projection
        .iter()
        .map(|index| db.schema().columns[*index].name.clone())
        .collect();
    let filter = match filter_text {
        Some(text) => Some(db.parse_filter(&text)?),
        None => None,
    };
    Ok((Query { projection, filter, limit }, names))
}

/// `<column> [where col=value]`
fn parse_aggregate(
    db: &Db,
    rest: &str,
    aggregate: Aggregate,
) -> io::Result<(usize, Option<Filter>)> {
    let (name, tail) = split_once_ws(rest);
    let column = if name.is_empty() || name.eq_ignore_ascii_case("where") {
        if aggregate != Aggregate::Count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("usage: {} <column> [where <col>=<value>]", aggregate.name()),
            ));
        }
        // `count where ...` counts rows, so any column will do - use the first.
        0
    } else {
        db.schema().index_of(name).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, format!("no column `{name}`"))
        })?
    };
    let filter_text = if name.eq_ignore_ascii_case("where") { rest } else { tail };
    Ok((column, parse_where(db, filter_text)?))
}

fn parse_where(db: &Db, text: &str) -> io::Result<Option<Filter>> {
    let text = text.trim();
    let text = text.strip_prefix("where").unwrap_or(text).trim();
    if text.is_empty() {
        return Ok(None);
    }
    db.parse_filter(text).map(Some)
}

fn split_once_ws(s: &str) -> (&str, &str) {
    match s.find(char::is_whitespace) {
        Some(i) => (&s[..i], s[i..].trim_start()),
        None => (s, ""),
    }
}

fn print_help(out: &mut impl Write) -> io::Result<()> {
    writeln!(out, "insert <key> <col>=<v> ...     add or replace a row")?;
    writeln!(out, "set <key> <value>              the key/value view (first column)")?;
    writeln!(out, "get <key>                      one row: decodes a block per column")?;
    writeln!(out, "del <key>                      write a tombstone")?;
    writeln!(out, "scan [cols] [where c=v] [limit n]   read only the columns named")?;
    writeln!(out, "sum|count|min|max <col> [where c=v] aggregate one column")?;
    writeln!(out, "groupby <col> <agg> <col> [where c=v]")?;
    writeln!(out, "keys                           live keys, in order")?;
    writeln!(out, "load <count>                   generate demo rows")?;
    writeln!(out, "schema                         the columns and their types")?;
    writeln!(out, "columns                        per segment: encoding, size, min/max")?;
    writeln!(out, "stats                          rows, segments, bytes per row")?;
    writeln!(out, "metrics                        what the queries actually read")?;
    writeln!(out, "flush                          turn the write buffer into a segment")?;
    writeln!(out, "compact                        merge segments and re-encode")?;
    writeln!(out, "sync                           fsync the write-ahead log")?;
    writeln!(out, "quit                           exit (syncs first)")?;
    Ok(())
}

fn print_usage() {
    let defaults = Options::default();
    println!("usage: column-cli [FLAGS] [STORE_DIR] [COMMAND ...]");
    println!("  no COMMAND        -> interactive console");
    println!("  --schema SPEC     -> e.g. city:text,temp:int (only needed at creation)");
    println!("  --tiny            -> small row groups, so segments appear in seconds");
    println!("  --rows N          -> rows per row group");
    println!("  --no-compact      -> never merge segments automatically");
    println!("  --fsync           -> fsync the log on every write");
    println!("default STORE_DIR : {DEFAULT_PATH}");
    println!("default row group : {} rows", defaults.row_group_rows);
}
