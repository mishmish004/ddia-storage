//! A tiny HTTP front end for the SSTable engine - std only, no framework.
//!
//!   cargo run -p lab2-sstable --bin sstable-server -- data/mysst 127.0.0.1:7879
//!
//!   curl -X PUT  localhost:7879/kv/foo -d 'bar'
//!   curl         localhost:7879/kv/foo
//!   curl -X DELETE localhost:7879/kv/foo
//!   curl         localhost:7879/keys
//!   curl -X POST localhost:7879/flush
//!   curl -X POST localhost:7879/compact
//!   curl         localhost:7879/stats
//!
//! The store lives behind an RwLock and reads take the shared side, exactly as
//! in lab 1: segment lookups are positional reads with no cursor to contend on,
//! so any number of GETs run at once.
//!
//! `/sync` rides the read lock, exactly as in lab 1. Before the write-ahead log
//! existed it could not: making the store durable meant first flushing the
//! memtable into a segment, which is a mutation, so it had to take the write lock
//! and lock every reader out. The WAL is what bought the route back - the durable
//! copy already exists, so `/sync` is only an fsync.
//!
//! `/flush` still takes the write lock, but it is now a *space* operation rather
//! than a durability one: it lets the log be discarded, not the data be saved.

use lab2_sstable::db::Db;
use lab2_sstable::{DEFAULT_BUFFER_LIMIT, WalSync};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread;

const DEFAULT_PATH: &str = "sstable.db";
const DEFAULT_ADDR: &str = "127.0.0.1:7879";
const MAX_BODY: usize = 16 * 1024 * 1024;

fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    let path = args.next().unwrap_or_else(|| DEFAULT_PATH.to_string());
    let addr = args.next().unwrap_or_else(|| DEFAULT_ADDR.to_string());
    let limit = args.next().and_then(|n| n.parse().ok()).unwrap_or(DEFAULT_BUFFER_LIMIT);
    // Any fourth argument at all opts into fsync-per-write.
    let wal_sync = if args.next().is_some() { WalSync::EveryWrite } else { WalSync::default() };

    let db = Db::open_with(&path, limit, wal_sync)?;
    let stats = db.stats()?;
    let db = Arc::new(RwLock::new(db));

    let listener = TcpListener::bind(&addr)?;
    println!("sstable serving {} on http://{}", stats.path.display(), addr);
    println!(
        "  {} live keys, {} segments, {} bytes on disk (flush every {} entries)",
        stats.live_keys, stats.segments, stats.disk_bytes, stats.buffer_limit
    );
    println!("  wal {} bytes, {:?}", stats.wal_bytes, stats.wal_sync);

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
    // left a segment half-visible - a segment only joins the read path after it
    // is fully written and fsynced. Keep serving.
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
        // A set can trip the memtable limit and flush a segment, so even the
        // plain write path may touch the disk here.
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

        // `keys` folds every segment, so it is a read but not a cheap one.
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
                    "{{\"path\":\"{}\",\"live_keys\":{},\"segments\":{},\"memtable\":{},\"buffer_limit\":{},\"wal_bytes\":{},\"wal_sync\":\"{:?}\",\"disk_bytes\":{}}}\n",
                    escape(&s.path.display().to_string()),
                    s.live_keys,
                    s.segments,
                    s.memtable,
                    s.buffer_limit,
                    s.wal_bytes,
                    s.wal_sync,
                    s.disk_bytes
                ),
            )
        }),

        // Rolls the memtable into a new segment so the WAL can be discarded.
        // A space operation now, not a durability one - exclusive.
        ("POST", "/flush") => writer(db).flush().map(|()| Response::empty("204 No Content")),

        // rewrites every segment into one and swaps them under the reader - exclusive.
        ("POST", "/compact") => writer(db).compact().map(|r| {
            Response::json(
                "200 OK",
                format!(
                    "{{\"segments_before\":{},\"before\":{},\"after\":{},\"reclaimed\":{:.4}}}\n",
                    r.segments_before,
                    r.before,
                    r.after,
                    r.reclaimed_ratio()
                ),
            )
        }),

        // Just an fsync of the log, so it rides the read side and lets other
        // reads through - the property the WAL handed back to us.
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
        "sstable - a sorted-segment key/value store over HTTP",
        "",
        "GET    /kv/<key>   read a value      (404 if absent)",
        "PUT    /kv/<key>   write body as the value",
        "DELETE /kv/<key>   write a tombstone",
        "GET    /keys       list live keys as JSON",
        "GET    /stats      live keys, segment count, memtable fill",
        "POST   /flush      roll the memtable into a new segment",
        "POST   /compact    merge all segments, drop dead records",
        "POST   /sync       fsync the write-ahead log",
        "",
    ]
    .join("\n")
}
