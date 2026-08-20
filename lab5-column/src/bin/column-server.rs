//! A tiny HTTP front end for the column store - std only, no framework.
//!
//!   cargo run -p lab5-column --bin column-server -- --schema city:text,temp:int data/mycol 127.0.0.1:7882
//!
//!   curl -X POST 'localhost:7882/rows/r1' -d 'city=berlin&temp=21'
//!   curl          localhost:7882/rows/r1
//!   curl          'localhost:7882/scan?columns=city,temp&where=city=berlin&limit=20'
//!   curl          'localhost:7882/agg?fn=sum&column=temp'
//!   curl          'localhost:7882/groupby?by=city&fn=sum&column=temp'
//!   curl          localhost:7882/columns
//!   curl -X POST  localhost:7882/compact
//!
//! # The lock
//!
//! One `RwLock` around the store, and here the shared side means what it says.
//! Reads are positional (`pread`) into fresh buffers and mutate nothing shared,
//! so scans and aggregates genuinely run in parallel - the lab 1-3 model, not
//! lab 4's, whose reads had to queue on a buffer pool.
//!
//! Which matters more here than anywhere else in the series: an analytic query
//! is *long*. A scan holding an exclusive lock would be a scan that stops the
//! world for the duration.

use lab5_column::db::{human_bytes, render, render_key, Db};
use lab5_column::{Aggregate, Options, Query, Schema, Value, WalSync};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread;

const DEFAULT_PATH: &str = "column.db";
const DEFAULT_ADDR: &str = "127.0.0.1:7882";
const MAX_BODY: usize = 16 * 1024 * 1024;

fn main() -> io::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();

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
            Some("--schema") => {
                args.remove(0);
                let spec = args.first().cloned().unwrap_or_default();
                if !args.is_empty() {
                    args.remove(0);
                }
                schema = Some(Schema::parse(&spec)?);
            }
            _ => break,
        }
    }

    let path = args.first().cloned().unwrap_or_else(|| DEFAULT_PATH.to_string());
    let addr = args.get(1).cloned().unwrap_or_else(|| DEFAULT_ADDR.to_string());

    let schema = match schema {
        Some(schema) => schema,
        None => lab5_column::schema::read_schema(&std::path::Path::new(&path).join("SCHEMA"))?
            .unwrap_or_else(Schema::kv),
    };

    let db = Db::open(&path, schema, options)?;
    let stats = db.stats()?;
    let db = Arc::new(RwLock::new(db));

    let listener = TcpListener::bind(&addr)?;
    println!("column serving {} on http://{}", stats.path.display(), addr);
    println!("  schema [{}]", stats.schema);
    println!(
        "  {} live rows in {} segments ({}), row groups of {}",
        stats.live_rows,
        stats.segments,
        human_bytes(stats.disk_bytes),
        stats.row_group_rows
    );

    for stream in listener.incoming() {
        let stream = match stream {
            Ok(s) => s,
            Err(e) => {
                eprintln!("accept failed: {e}");
                continue;
            }
        };
        let db = Arc::clone(&db);
        thread::spawn(move || {
            if let Err(e) = handle(stream, db) {
                eprintln!("connection error: {e}");
            }
        });
    }
    Ok(())
}

struct Request {
    method: String,
    path: String,
    query: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Request {
    fn param(&self, name: &str) -> Option<&str> {
        self.query.iter().find(|(key, _)| key == name).map(|(_, value)| value.as_str())
    }
}

struct Response {
    status: &'static str,
    content_type: &'static str,
    body: Vec<u8>,
}

impl Response {
    fn text(status: &'static str, body: impl Into<String>) -> Self {
        Response {
            status,
            content_type: "text/plain; charset=utf-8",
            body: body.into().into_bytes(),
        }
    }
    fn json(status: &'static str, body: String) -> Self {
        Response { status, content_type: "application/json", body: body.into_bytes() }
    }
    fn empty(status: &'static str) -> Self {
        Response { status, content_type: "text/plain; charset=utf-8", body: Vec::new() }
    }
}

fn handle(stream: TcpStream, db: Arc<RwLock<Db>>) -> io::Result<()> {
    let mut writer = stream.try_clone()?;
    let mut reader = BufReader::new(stream);

    let response = match read_request(&mut reader) {
        Ok(Some(request)) => route(&request, &db),
        Ok(None) => return Ok(()),
        Err(e) => Response::text("400 Bad Request", format!("{e}\n")),
    };

    write!(
        writer,
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        response.status,
        response.content_type,
        response.body.len()
    )?;
    writer.write_all(&response.body)?;
    writer.flush()
}

fn read_request(reader: &mut BufReader<TcpStream>) -> io::Result<Option<Request>> {
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        return Ok(None);
    }

    let mut parts = line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "empty request line"))?
        .to_string();
    let target = parts
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing request target"))?
        .to_string();

    let mut content_length = 0usize;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 {
            break;
        }
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value
                .trim()
                .parse()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad Content-Length"))?;
        }
    }

    if content_length > MAX_BODY {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "body too large"));
    }
    let mut body = vec![0u8; content_length];
    reader.read_exact(&mut body)?;

    let (path, raw_query) = target.split_once('?').unwrap_or((target.as_str(), ""));
    Ok(Some(Request {
        method,
        path: path.split('#').next().unwrap_or(path).to_string(),
        query: parse_pairs(raw_query),
        body,
    }))
}

/// `a=1&b=2` into pairs, percent-decoded.
///
/// Split on the **first** `=` only, so `where=temp>=20` survives - the value of
/// a `where` parameter contains an `=` of its own more often than not.
fn parse_pairs(raw: &str) -> Vec<(String, String)> {
    raw.split('&')
        .filter(|part| !part.is_empty())
        .map(|part| match part.split_once('=') {
            Some((key, value)) => (decode_string(key), decode_string(value)),
            None => (decode_string(part), String::new()),
        })
        .collect()
}

/// Shared side of the lock: many at once, and they really do run at once.
fn readers(db: &RwLock<Db>) -> RwLockReadGuard<'_, Db> {
    // A handler that panicked mid-request poisoned the lock, but it cannot have
    // left a segment half-visible: a segment joins the read path only after it
    // is fully written and fsynced.
    db.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn writer(db: &RwLock<Db>) -> RwLockWriteGuard<'_, Db> {
    db.write().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn route(request: &Request, db: &Arc<RwLock<Db>>) -> Response {
    let result = match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/") => Ok(Response::text("200 OK", usage())),

        // rows ------------------------------------------------------------
        ("GET" | "HEAD", path) if path.starts_with("/rows/") => match decode(&path[6..]) {
            Some(key) if !key.is_empty() => {
                let guard = readers(db);
                guard.get_row(&key).map(|found| match found {
                    Some(row) => {
                        let fields: Vec<String> = guard
                            .schema()
                            .columns
                            .iter()
                            .zip(&row)
                            .map(|(column, value)| {
                                format!("\"{}\":{}", escape(&column.name), json_value(value))
                            })
                            .collect();
                        Response::json("200 OK", format!("{{{}}}\n", fields.join(",")))
                    }
                    None => Response::text("404 Not Found", "(nil)\n"),
                })
            }
            _ => Ok(Response::text("400 Bad Request", "bad key\n")),
        },

        // `city=berlin&temp=21` in the body.
        ("PUT" | "POST", path) if path.starts_with("/rows/") => match decode(&path[6..]) {
            Some(key) if !key.is_empty() => {
                let pairs = parse_pairs(&String::from_utf8_lossy(&request.body));
                let mut guard = writer(db);
                match guard.schema().row_from_pairs(&pairs) {
                    Ok(row) => guard.insert(&key, row).map(|()| Response::empty("204 No Content")),
                    Err(e) => Ok(Response::text("400 Bad Request", format!("{e}\n"))),
                }
            }
            _ => Ok(Response::text("400 Bad Request", "bad key\n")),
        },

        ("DELETE", path) if path.starts_with("/rows/") => match decode(&path[6..]) {
            Some(key) if !key.is_empty() => writer(db).delete(&key).map(|existed| {
                if existed {
                    Response::empty("204 No Content")
                } else {
                    Response::text("404 Not Found", "(nil)\n")
                }
            }),
            _ => Ok(Response::text("400 Bad Request", "bad key\n")),
        },

        // the key/value view ----------------------------------------------
        ("GET", path) if path.starts_with("/kv/") => match decode(&path[4..]) {
            Some(key) if !key.is_empty() => readers(db).get(&key).map(|found| match found {
                Some(value) => Response {
                    status: "200 OK",
                    content_type: "application/octet-stream",
                    body: value,
                },
                None => Response::text("404 Not Found", "(nil)\n"),
            }),
            _ => Ok(Response::text("400 Bad Request", "bad key\n")),
        },
        ("PUT" | "POST", path) if path.starts_with("/kv/") => match decode(&path[4..]) {
            Some(key) if !key.is_empty() => {
                writer(db).set(&key, &request.body).map(|()| Response::empty("204 No Content"))
            }
            _ => Ok(Response::text("400 Bad Request", "bad key\n")),
        },

        // queries ----------------------------------------------------------
        ("GET", "/scan") => {
            let guard = readers(db);
            let names: Vec<String> = request
                .param("columns")
                .unwrap_or("")
                .split(',')
                .filter(|s| !s.is_empty() && *s != "*")
                .map(str::to_string)
                .collect();
            (|| -> io::Result<Response> {
                let projection = guard.projection(&names)?;
                let filter = match request.param("where") {
                    Some(text) => Some(guard.parse_filter(text)?),
                    None => None,
                };
                let limit = request.param("limit").and_then(|n| n.parse().ok());
                let result = guard.scan(&Query { projection: projection.clone(), filter, limit })?;

                let rows: Vec<String> = result
                    .keys
                    .iter()
                    .zip(&result.rows)
                    .map(|(key, row)| {
                        let fields: Vec<String> = projection
                            .iter()
                            .zip(row)
                            .map(|(index, value)| {
                                format!(
                                    "\"{}\":{}",
                                    escape(&guard.schema().columns[*index].name),
                                    json_value(value)
                                )
                            })
                            .collect();
                        format!("{{\"key\":\"{}\",{}}}", escape(&render_key(key)), fields.join(","))
                    })
                    .collect();
                Ok(Response::json(
                    "200 OK",
                    format!(
                        "{{\"matched\":{},\"examined\":{},\"segments_skipped\":{},\"rows\":[{}]}}\n",
                        result.matched,
                        result.examined,
                        result.segments_skipped,
                        rows.join(",")
                    ),
                ))
            })()
        }

        ("GET", "/agg") => {
            let guard = readers(db);
            (|| -> io::Result<Response> {
                let aggregate = request
                    .param("fn")
                    .and_then(Aggregate::parse)
                    .unwrap_or(Aggregate::Count);
                let name = request.param("column").unwrap_or_default();
                let column = guard.schema().index_of(name).unwrap_or(0);
                let filter = match request.param("where") {
                    Some(text) => Some(guard.parse_filter(text)?),
                    None => None,
                };
                let result = guard.aggregate(column, filter.as_ref())?;
                Ok(Response::json(
                    "200 OK",
                    format!(
                        "{{\"fn\":\"{}\",\"column\":\"{}\",\"value\":{},\"count\":{},\"from_metadata\":{}}}\n",
                        aggregate.name(),
                        escape(name),
                        json_value(&result.value(aggregate)),
                        result.count,
                        result.from_metadata
                    ),
                ))
            })()
        }

        ("GET", "/groupby") => {
            let guard = readers(db);
            (|| -> io::Result<Response> {
                let aggregate = request
                    .param("fn")
                    .and_then(Aggregate::parse)
                    .unwrap_or(Aggregate::Count);
                let by = guard
                    .schema()
                    .index_of(request.param("by").unwrap_or_default())
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "`by` is not a column")
                    })?;
                let column = guard
                    .schema()
                    .index_of(request.param("column").unwrap_or_default())
                    .unwrap_or(by);
                let filter = match request.param("where") {
                    Some(text) => Some(guard.parse_filter(text)?),
                    None => None,
                };
                let groups = guard.group_by(by, column, filter.as_ref())?;
                let body: Vec<String> = groups
                    .iter()
                    .map(|(value, result)| {
                        format!(
                            "{{\"group\":{},\"value\":{},\"count\":{}}}",
                            json_value(value),
                            json_value(&result.value(aggregate)),
                            result.count
                        )
                    })
                    .collect();
                Ok(Response::json("200 OK", format!("[{}]\n", body.join(","))))
            })()
        }

        // introspection ----------------------------------------------------
        ("GET", "/schema") => {
            let guard = readers(db);
            let body: Vec<String> = guard
                .schema()
                .columns
                .iter()
                .enumerate()
                .map(|(index, column)| {
                    format!(
                        "{{\"index\":{index},\"name\":\"{}\",\"type\":\"{}\"}}",
                        escape(&column.name),
                        column.kind.name()
                    )
                })
                .collect();
            Ok(Response::json("200 OK", format!("[{}]\n", body.join(","))))
        }

        // Which encoding each column got, and what it cost - the number this
        // whole engine exists to make small.
        ("GET", "/columns") => {
            let guard = readers(db);
            let body: Vec<String> = guard
                .column_stats()
                .iter()
                .map(|stat| {
                    format!(
                        "{{\"segment\":{},\"column\":\"{}\",\"type\":\"{}\",\"encoding\":\"{}\",\
                         \"bytes\":{},\"rows\":{},\"bytes_per_row\":{:.2},\"distinct\":{},\
                         \"min\":\"{}\",\"max\":\"{}\"}}",
                        stat.segment,
                        escape(&stat.name),
                        stat.kind,
                        stat.encoding,
                        stat.bytes,
                        stat.rows,
                        stat.bytes_per_row,
                        stat.distinct.map(|d| d.to_string()).unwrap_or_else(|| "null".into()),
                        escape(&stat.min.as_ref().map(render).unwrap_or_default()),
                        escape(&stat.max.as_ref().map(render).unwrap_or_default()),
                    )
                })
                .collect();
            Ok(Response::json("200 OK", format!("[{}]\n", body.join(","))))
        }

        ("GET", "/stats") => readers(db).stats().map(|s| {
            Response::json(
                "200 OK",
                format!(
                    "{{\"path\":\"{}\",\"schema\":\"{}\",\"live_rows\":{},\"stored_rows\":{},\
                     \"buffered_rows\":{},\"row_group_rows\":{},\"segments\":{},\"disk_bytes\":{},\
                     \"heap_bytes\":{},\"wal_bytes\":{},\"wal_sync\":\"{:?}\"}}\n",
                    escape(&s.path.display().to_string()),
                    escape(&s.schema),
                    s.live_rows,
                    s.stored_rows,
                    s.buffered_rows,
                    s.row_group_rows,
                    s.segments,
                    s.disk_bytes,
                    s.heap_bytes,
                    s.wal_bytes,
                    s.wal_sync
                ),
            )
        }),

        ("GET", "/metrics") => {
            let m = readers(db).metrics();
            Ok(Response::json(
                "200 OK",
                format!(
                    "{{\"reads\":{},\"buffer_hits\":{},\"scans\":{},\"rows_scanned\":{},\
                     \"columns_decoded\":{},\"column_bytes_read\":{},\"key_bytes_read\":{},\
                     \"zone_map_skips\":{},\"dictionary_skips\":{},\"summary_aggregates\":{},\
                     \"scanned_aggregates\":{},\"flushes\":{},\"compactions\":{}}}\n",
                    m.reads,
                    m.buffer_hits,
                    m.scans,
                    m.rows_scanned,
                    m.columns_decoded,
                    m.column_bytes_read,
                    m.key_bytes_read,
                    m.zone_map_skips,
                    m.dictionary_skips,
                    m.summary_aggregates,
                    m.scanned_aggregates,
                    m.flushes,
                    m.compactions
                ),
            ))
        }

        ("GET", "/keys") => readers(db).keys().map(|keys| {
            let body = keys
                .iter()
                .map(|k| format!("\"{}\"", escape(&render_key(k))))
                .collect::<Vec<_>>()
                .join(",");
            Response::json("200 OK", format!("[{body}]\n"))
        }),

        // maintenance -------------------------------------------------------
        ("POST", "/flush") => writer(db).flush().map(|()| Response::empty("204 No Content")),

        ("POST", "/compact") => writer(db).compact().map(|r| {
            Response::json(
                "200 OK",
                format!(
                    "{{\"segments_before\":{},\"segments_after\":{},\"rows_before\":{},\
                     \"rows_after\":{},\"bytes_before\":{},\"bytes_after\":{},\"reclaimed\":{:.4}}}\n",
                    r.segments_before,
                    r.segments_after,
                    r.rows_before,
                    r.rows_after,
                    r.bytes_before,
                    r.bytes_after,
                    r.reclaimed_ratio()
                ),
            )
        }),

        ("POST", "/sync") => readers(db).sync().map(|()| Response::empty("204 No Content")),

        _ => Ok(Response::text("404 Not Found", "no such route\n")),
    };

    result.unwrap_or_else(|e| Response::text("500 Internal Server Error", format!("{e}\n")))
}

fn json_value(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Int(n) => n.to_string(),
        Value::Text(_) => format!("\"{}\"", escape(&render(value))),
    }
}

fn decode(s: &str) -> Option<Vec<u8>> {
    let raw = s.as_bytes();
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0;
    while i < raw.len() {
        match raw[i] {
            b'%' => {
                let hex = raw.get(i + 1..i + 3)?;
                let hex = std::str::from_utf8(hex).ok()?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    Some(out)
}

fn decode_string(s: &str) -> String {
    decode(s).map(|bytes| String::from_utf8_lossy(&bytes).into_owned()).unwrap_or_default()
}

fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn usage() -> String {
    [
        "column - a column-oriented store over HTTP",
        "",
        "GET    /rows/<key>   the whole row as JSON       (404 if absent)",
        "PUT    /rows/<key>   body is col=value&col=value",
        "DELETE /rows/<key>   write a tombstone",
        "GET    /kv/<key>     the key/value view: first column, raw bytes",
        "GET    /scan         ?columns=a,b&where=a=x&limit=n",
        "GET    /agg          ?fn=sum&column=temp&where=city=berlin",
        "GET    /groupby      ?by=city&fn=sum&column=temp",
        "GET    /schema       the columns and their types",
        "GET    /columns      per segment: encoding, size, min/max",
        "GET    /keys         live keys, in order",
        "GET    /stats        rows, segments, bytes",
        "GET    /metrics      what the queries actually read",
        "POST   /flush        turn the write buffer into a segment",
        "POST   /compact      merge segments and re-encode",
        "POST   /sync         fsync the write-ahead log",
        "",
    ]
    .join("\n")
}
