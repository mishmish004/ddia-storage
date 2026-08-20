//! A tiny HTTP front end for the LSM engine - std only, no framework.
//!
//!   cargo run -p lab3-lsm --bin lsm-server -- data/mylsm 127.0.0.1:7880
//!
//!   curl -X PUT    localhost:7880/kv/foo -d 'bar'
//!   curl           localhost:7880/kv/foo
//!   curl -X DELETE localhost:7880/kv/foo
//!   curl           localhost:7880/keys
//!   curl           localhost:7880/levels
//!   curl           localhost:7880/metrics
//!   curl -X POST   localhost:7880/flush
//!   curl -X POST   localhost:7880/compact
//!   curl -X POST   localhost:7880/compact/full
//!
//! # The lock
//!
//! One `RwLock` around the whole store, exactly as in labs 1 and 2. Reads take
//! the shared side and run concurrently: a lookup walks the memtable, then L0,
//! then one table per level, and every one of those is a positional read with no
//! cursor to contend on.
//!
//! `/sync` rides the *read* lock, as it has since lab 2 gave us a write-ahead
//! log: the durable copy already exists, so making it stick is an fsync and not
//! a mutation.
//!
//! `/flush` and `/compact` take the write lock, and this is the honest weak
//! point of the design. Compaction can rewrite a large slice of the tree, and
//! for as long as it runs *every* reader is locked out. A production engine runs
//! compaction on a background thread against a refcounted snapshot of the level
//! structure, so readers never wait for it. `decision.md` sets out exactly what
//! that would take here, and why this lab does not do it.

use lab3_lsm::db::{Db, human_bytes};
use lab3_lsm::{Options, WalSync};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread;

const DEFAULT_PATH: &str = "lsm.db";
const DEFAULT_ADDR: &str = "127.0.0.1:7880";
const MAX_BODY: usize = 16 * 1024 * 1024;

fn main() -> io::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();

    let mut options = Options::default();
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
            Some("--no-bloom") => {
                args.remove(0);
                options.bloom_bits_per_key = 0;
            }
            _ => break,
        }
    }

    let path = args.first().cloned().unwrap_or_else(|| DEFAULT_PATH.to_string());
    let addr = args.get(1).cloned().unwrap_or_else(|| DEFAULT_ADDR.to_string());

    let db = Db::open_with(&path, options)?;
    let stats = db.stats()?;
    let db = Arc::new(RwLock::new(db));

    let listener = TcpListener::bind(&addr)?;
    println!("lsm serving {} on http://{}", stats.path.display(), addr);
    println!(
        "  {} live keys, {} tables over {} level(s), {} on disk",
        stats.live_keys,
        stats.tables,
        stats.depth + 1,
        human_bytes(stats.disk_bytes)
    );
    println!(
        "  memtable flushes at {}, wal {} ({:?})",
        human_bytes(stats.memtable_limit as u64),
        human_bytes(stats.wal_bytes),
        stats.wal_sync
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
        // A thread per connection. Fine at this scale, and it keeps the lock
        // story - which is the interesting part - free of an executor.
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
    target: String,
    body: Vec<u8>,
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
    fn bytes(body: Vec<u8>) -> Self {
        Response { status: "200 OK", content_type: "application/octet-stream", body }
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
        Ok(None) => return Ok(()), // client hung up before sending anything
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

    Ok(Some(Request { method, target, body }))
}

/// Shared side of the lock: many at once.
fn readers(db: &RwLock<Db>) -> RwLockReadGuard<'_, Db> {
    // A handler that panicked mid-request poisoned the lock, but it cannot have
    // left the tree half-changed: a table joins the read path only after it is
    // written, fsynced and named by a committed manifest. Keep serving.
    db.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Exclusive side of the lock: one at a time, and it excludes readers too.
fn writer(db: &RwLock<Db>) -> RwLockWriteGuard<'_, Db> {
    db.write().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn route(request: &Request, db: &Arc<RwLock<Db>>) -> Response {
    let path = request.target.split(['?', '#']).next().unwrap_or("/");

    let result = match (request.method.as_str(), path) {
        ("GET", "/") => Ok(Response::text("200 OK", usage())),

        // read side ------------------------------------------------------
        ("GET" | "HEAD", p) if p.starts_with("/kv/") => match decode(&p[4..]) {
            Some(key) if !key.is_empty() => readers(db).get(&key).map(|found| match found {
                Some(value) => Response::bytes(value),
                None => Response::text("404 Not Found", "(nil)\n"),
            }),
            _ => Ok(Response::text("400 Bad Request", "bad key\n")),
        },

        // write side -----------------------------------------------------
        // A set can fill the memtable, which flushes a table, which can trigger
        // a compaction - so even the plain write path may rewrite a level here.
        ("PUT" | "POST", p) if p.starts_with("/kv/") => match decode(&p[4..]) {
            Some(key) if !key.is_empty() => {
                writer(db).set(&key, &request.body).map(|()| Response::empty("204 No Content"))
            }
            _ => Ok(Response::text("400 Bad Request", "bad key\n")),
        },

        ("DELETE", p) if p.starts_with("/kv/") => match decode(&p[4..]) {
            Some(key) if !key.is_empty() => writer(db).delete(&key).map(|existed| {
                if existed {
                    Response::empty("204 No Content")
                } else {
                    Response::text("404 Not Found", "(nil)\n")
                }
            }),
            _ => Ok(Response::text("400 Bad Request", "bad key\n")),
        },

        // `keys` merges every table, so it is a read but not a cheap one.
        ("GET", "/keys") => readers(db).keys().map(|keys| {
            let body = keys
                .iter()
                .map(|k| format!("\"{}\"", escape(&String::from_utf8_lossy(k))))
                .collect::<Vec<_>>()
                .join(",");
            Response::json("200 OK", format!("[{body}]\n"))
        }),

        ("GET", "/stats") => readers(db).stats().map(|s| {
            Response::json(
                "200 OK",
                format!(
                    "{{\"path\":\"{}\",\"live_keys\":{},\"records\":{},\"tables\":{},\"depth\":{},\
                     \"memtable\":{},\"memtable_bytes\":{},\"memtable_limit\":{},\
                     \"index_bytes\":{},\"wal_bytes\":{},\"wal_sync\":\"{:?}\",\"disk_bytes\":{}}}\n",
                    escape(&s.path.display().to_string()),
                    s.live_keys,
                    s.records,
                    s.tables,
                    s.depth,
                    s.memtable,
                    s.memtable_bytes,
                    s.memtable_limit,
                    s.index_bytes,
                    s.wal_bytes,
                    s.wal_sync,
                    s.disk_bytes
                ),
            )
        }),

        // The shape of the tree - the one view labs 1 and 2 had nothing to show.
        ("GET", "/levels") => {
            let guard = readers(db);
            let body = guard
                .levels()
                .iter()
                .filter(|l| l.tables > 0 || l.level == 0)
                .map(|l| {
                    format!(
                        "{{\"level\":{},\"tables\":{},\"bytes\":{},\"entries\":{},\"max_bytes\":{},\"heap_bytes\":{}}}",
                        l.level,
                        l.tables,
                        l.bytes,
                        l.entries,
                        l.max_bytes.map_or("null".to_string(), |b| b.to_string()),
                        l.heap_bytes
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            Ok(Response::json("200 OK", format!("[{body}]\n")))
        }

        ("GET", "/metrics") => {
            let m = readers(db).metrics();
            Ok(Response::json(
                "200 OK",
                format!(
                    "{{\"reads\":{},\"memtable_hits\":{},\"range_skips\":{},\"bloom_skips\":{},\
                     \"table_reads\":{},\"bloom_false_positives\":{},\"flushes\":{},\
                     \"compactions\":{},\"records_merged\":{},\"records_dropped\":{}}}\n",
                    m.reads,
                    m.memtable_hits,
                    m.range_skips,
                    m.bloom_skips,
                    m.table_reads,
                    m.bloom_false_positives,
                    m.flushes,
                    m.compactions,
                    m.records_merged,
                    m.records_dropped
                ),
            ))
        }

        // Rolls the memtable into a new L0 table so the log can be discarded.
        // A space operation, not a durability one - exclusive.
        ("POST", "/flush") => writer(db).flush().map(|()| Response::empty("204 No Content")),

        // Rewrites whole levels under the readers - exclusive, and for as long
        // as it runs nobody reads. This is the cost named at the top of the file.
        ("POST", "/compact") => writer(db).compact().map(|reports| {
            let body = reports
                .iter()
                .map(|r| {
                    format!(
                        "{{\"level\":{},\"inputs\":{},\"outputs\":{},\"bytes_in\":{},\"bytes_out\":{},\"records_in\":{},\"records_out\":{},\"dropped_tombstones\":{}}}",
                        r.level, r.inputs, r.outputs, r.bytes_in, r.bytes_out, r.records_in, r.records_out, r.dropped_tombstones
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            Response::json("200 OK", format!("[{body}]\n"))
        }),

        ("POST", "/compact/full") => writer(db).full_compact().map(|r| {
            Response::json(
                "200 OK",
                format!(
                    "{{\"level\":{},\"inputs\":{},\"outputs\":{},\"bytes_in\":{},\"bytes_out\":{},\"records_in\":{},\"records_out\":{}}}\n",
                    r.level, r.inputs, r.outputs, r.bytes_in, r.bytes_out, r.records_in, r.records_out
                ),
            )
        }),

        // Just an fsync of the log, so it rides the read side and lets other
        // reads through - the property the write-ahead log handed back to us.
        ("POST", "/sync") => readers(db).sync().map(|()| Response::empty("204 No Content")),

        _ => Ok(Response::text("404 Not Found", "no such route\n")),
    };

    result.unwrap_or_else(|e| Response::text("500 Internal Server Error", format!("{e}\n")))
}

/// Percent-decode a URL path segment into raw key bytes.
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
        "lsm - a log-structured merge tree over HTTP",
        "",
        "GET    /kv/<key>      read a value      (404 if absent)",
        "PUT    /kv/<key>      write body as the value",
        "DELETE /kv/<key>      write a tombstone",
        "GET    /keys          list live keys as JSON",
        "GET    /stats         live keys, tables, memtable fill, RAM held",
        "GET    /levels        the shape of the tree, level by level",
        "GET    /metrics       what the read path has been costing",
        "POST   /flush         roll the memtable into a new L0 table",
        "POST   /compact       run whatever compactions the tree wants",
        "POST   /compact/full  collapse every level into one, dropping all tombstones",
        "POST   /sync          fsync the write-ahead log",
        "",
    ]
    .join("\n")
}
