//! A tiny HTTP front end for the B-tree engine - std only, no framework.
//!
//!   cargo run -p lab4-btree --bin btree-server -- data/mytree 127.0.0.1:7881
//!
//!   curl -X PUT    localhost:7881/kv/foo -d 'bar'
//!   curl           localhost:7881/kv/foo
//!   curl -X DELETE localhost:7881/kv/foo
//!   curl           localhost:7881/keys
//!   curl           localhost:7881/tree
//!   curl           localhost:7881/metrics
//!   curl -X POST   localhost:7881/rebuild
//!   curl -X POST   localhost:7881/sync
//!
//! # The lock, and why it buys less here than it did in lab 3
//!
//! The store sits behind one `RwLock`, as in every lab so far, and reads take
//! the shared side. But underneath, a B-tree read walks the buffer pool, and
//! walking the pool **mutates** it - so the engine holds a `Mutex` around the
//! pool and the readers take turns on it.
//!
//! The `RwLock` still does real work: it keeps readers out while a writer is
//! splitting pages, and it lets `/sync` run without blocking anyone. What it no
//! longer does is let reads run in parallel. Lab 3's `/kv/<key>` genuinely
//! scaled with cores; this one does not, and pretending otherwise would be the
//! kind of thing that reads fine in a diagram and disappoints in production.
//!
//! The fix is not a different lock here - it is per-page latching inside the
//! engine, acquired hand over hand down the tree. See `decision.md` §11.

use lab4_btree::db::{human_bytes, Db};
use lab4_btree::{Options, WalSync};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread;

const DEFAULT_PATH: &str = "btree.db";
const DEFAULT_ADDR: &str = "127.0.0.1:7881";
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
                options.wal_sync = WalSync::EveryCommit;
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
    println!("btree serving {} on http://{}", stats.path.display(), addr);
    println!(
        "  {} live keys, height {}, {} pages of {} B, {} on disk",
        stats.live_keys,
        stats.height,
        stats.pages,
        stats.page_size,
        human_bytes(stats.disk_bytes)
    );
    println!(
        "  buffer pool {} pages ({}), wal {} ({:?})",
        stats.pool_pages,
        human_bytes(stats.pool_bytes as u64),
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

    Ok(Some(Request { method, target, body }))
}

/// Shared side: many at once - though they will queue on the buffer pool.
fn readers(db: &RwLock<Db>) -> RwLockReadGuard<'_, Db> {
    // A handler that panicked mid-request poisoned the lock, but it cannot have
    // left a page half-written: pages reach the file only at commit, after the
    // whole change is in the log. Keep serving.
    db.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Exclusive side: one at a time, and it excludes readers too.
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
        // An update rewrites a whole page, and may split it - so even a
        // one-byte change can touch three pages and grow the tree.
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

        // Walks the leaf chain: ordered output with no merge, which is the one
        // thing this engine gives away for free.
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
                    "{{\"path\":\"{}\",\"live_keys\":{},\"height\":{},\"pages\":{},\"leaves\":{},\
                     \"internals\":{},\"fill\":{:.4},\"page_size\":{},\"disk_bytes\":{},\
                     \"wal_bytes\":{},\"wal_sync\":\"{:?}\",\"cached_pages\":{},\"pool_pages\":{},\
                     \"hit_rate\":{:.4}}}\n",
                    escape(&s.path.display().to_string()),
                    s.live_keys,
                    s.height,
                    s.pages,
                    s.leaves,
                    s.internals,
                    s.fill,
                    s.page_size,
                    s.disk_bytes,
                    s.wal_bytes,
                    s.wal_sync,
                    s.cached_pages,
                    s.pool_pages,
                    s.hit_rate
                ),
            )
        }),

        ("GET", "/tree") => readers(db).stats().map(|s| {
            Response::json(
                "200 OK",
                format!(
                    "{{\"height\":{},\"leaves\":{},\"internals\":{},\"entries\":{},\"fill\":{:.4},\
                     \"pages_per_lookup\":{}}}\n",
                    s.height, s.leaves, s.internals, s.live_keys, s.fill, s.height
                ),
            )
        }),

        ("GET", "/metrics") => {
            let m = readers(db).metrics();
            Ok(Response::json(
                "200 OK",
                format!(
                    "{{\"reads\":{},\"writes\":{},\"deletes\":{},\"splits\":{},\"root_splits\":{},\
                     \"commits\":{},\"pool_hits\":{},\"pool_misses\":{},\"evictions\":{},\
                     \"page_reads\":{},\"page_writes\":{},\"data_bytes\":{},\"wal_bytes\":{},\
                     \"user_bytes\":{}}}\n",
                    m.reads,
                    m.writes,
                    m.deletes,
                    m.splits,
                    m.root_splits,
                    m.commits,
                    m.pool.hits,
                    m.pool.misses,
                    m.pool.evictions,
                    m.pool.page_reads,
                    m.pool.page_writes,
                    m.pool.bytes_written,
                    m.wal_bytes,
                    m.user_bytes
                ),
            ))
        }

        // Verifies the invariants a broken tree would otherwise hide.
        ("GET", "/check") => match readers(db).check() {
            Ok(()) => Ok(Response::text("200 OK", "OK\n")),
            Err(e) => Ok(Response::text("500 Internal Server Error", format!("BROKEN: {e}\n"))),
        },

        // Rewrites the whole file and renames it into place - exclusive.
        ("POST", "/rebuild") => writer(db).rebuild().map(|r| {
            Response::json(
                "200 OK",
                format!(
                    "{{\"entries\":{},\"pages_before\":{},\"pages_after\":{},\"bytes_before\":{},\
                     \"bytes_after\":{},\"reclaimed\":{:.4}}}\n",
                    r.entries,
                    r.pages_before,
                    r.pages_after,
                    r.bytes_before,
                    r.bytes_after,
                    r.reclaimed_ratio()
                ),
            )
        }),

        // A checkpoint: fsync the data file, then discard the log. Rides the
        // read lock, as every `sync` in the series has since lab 2.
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
        "btree - a page-based, update-in-place key/value store over HTTP",
        "",
        "GET    /kv/<key>   read a value      (404 if absent)",
        "PUT    /kv/<key>   write body as the value",
        "DELETE /kv/<key>   remove the key",
        "GET    /keys       walk the leaf chain, in order, as JSON",
        "GET    /stats      keys, height, pages, fill, pool hit rate",
        "GET    /tree       the shape of the tree",
        "GET    /metrics    pool, splits, and bytes written",
        "GET    /check      verify every invariant the read path needs",
        "POST   /rebuild    pack the tree back down",
        "POST   /sync       checkpoint: fsync the data, discard the log",
        "",
    ]
    .join("\n")
}
