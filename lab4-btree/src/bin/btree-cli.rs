//! Interactive console for the B-tree engine.
//!
//!   cargo run -p lab4-btree --bin btree-cli -- data/mytree
//!   cargo run -p lab4-btree --bin btree-cli -- data/mytree get foo   (one-shot)
//!   cargo run -p lab4-btree --bin btree-cli -- --tiny data/mytree    (splits in seconds)
//!
//! The path is a directory holding `tree.db` and `wal.log`. `--tiny` uses
//! 256-byte pages and an 8-page buffer pool, which is the quickest way to watch
//! a tree get taller and a cache start missing.
//!
//! Keys may not contain spaces (the line parser splits on the first two);
//! values may, since the value is "the rest of the line".

use lab4_btree::db::{Db, human_bytes, render};
use lab4_btree::{Options, WalSync};
use std::io::{self, BufRead, Write};

const DEFAULT_PATH: &str = "btree.db";

fn main() -> io::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();

    if matches!(args.first().map(String::as_str), Some("-h" | "--help")) {
        print_usage();
        return Ok(());
    }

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
            Some("--page") => {
                args.remove(0);
                match take_number(&mut args, "--page") {
                    Ok(n) => options.page_size = n,
                    Err(message) => {
                        eprintln!("{message}");
                        return Ok(());
                    }
                }
            }
            Some("--pool") => {
                args.remove(0);
                match take_number(&mut args, "--pool") {
                    Ok(n) => options.pool_pages = n,
                    Err(message) => {
                        eprintln!("{message}");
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

    let mut db = Db::open_with(&path, options)?;

    if !command.is_empty() {
        let line = command.join(" ");
        let mut out = io::stdout().lock();
        dispatch(&mut db, &line, &mut out)?;
        // The write is already committed to the log; this is the checkpoint that
        // lets the log be discarded.
        return db.sync();
    }

    repl(&mut db)
}

fn take_number(args: &mut Vec<String>, flag: &str) -> Result<usize, String> {
    if args.is_empty() {
        return Err(format!("ERR {flag} needs a value"));
    }
    let raw = args.remove(0);
    raw.parse().map_err(|_| format!("ERR {flag} expects a number, got `{raw}`"))
}

enum Flow {
    Continue,
    Quit,
}

fn repl(db: &mut Db) -> io::Result<()> {
    let stats = db.stats()?;
    println!(
        "btree {} ({} live keys, height {}, {} pages of {} B, {} on disk)",
        stats.path.display(),
        stats.live_keys,
        stats.height,
        stats.pages,
        stats.page_size,
        human_bytes(stats.disk_bytes)
    );
    println!(
        "buffer pool {} / {} pages, wal {} ({})",
        stats.cached_pages,
        stats.pool_pages,
        human_bytes(stats.wal_bytes),
        describe(stats.wal_sync)
    );
    println!("type `help` for commands, `quit` to exit");

    let stdin = io::stdin();
    let mut lines = stdin.lock().lines();
    loop {
        print!("btree> ");
        io::stdout().flush()?;

        let Some(line) = lines.next() else {
            println!();
            return db.sync(); // EOF (ctrl-D) - checkpoint before leaving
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
        "set" | "put" => {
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
            match db.get(rest.as_bytes())? {
                Some(value) => writeln!(out, "{}", render(&value))?,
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
        "keys" => {
            let keys = db.keys()?;
            let filtered: Vec<_> = keys
                .iter()
                .filter(|k| rest.is_empty() || String::from_utf8_lossy(k).starts_with(rest))
                .collect();
            for key in &filtered {
                writeln!(out, "{}", render(key))?;
            }
            writeln!(out, "({} keys)", filtered.len())?;
        }
        "fill" => {
            let count: u32 = match rest.trim().parse() {
                Ok(n) => n,
                Err(_) => {
                    writeln!(out, "ERR usage: fill <count>")?;
                    return Ok(Flow::Continue);
                }
            };
            for i in 0..count {
                db.set(format!("fill{i:07}").as_bytes(), b"a modest value")?;
            }
            let stats = db.stats()?;
            writeln!(out, "OK (height {}, {} pages)", stats.height, stats.pages)?;
        }
        "stats" => {
            let stats = db.stats()?;
            let metrics = db.metrics();
            writeln!(out, "path        : {}", stats.path.display())?;
            writeln!(out, "live keys   : {} (exact, and free)", stats.live_keys)?;
            writeln!(out, "height      : {}", stats.height)?;
            writeln!(
                out,
                "pages       : {} ({} leaf, {} internal) of {} B",
                stats.pages, stats.leaves, stats.internals, stats.page_size
            )?;
            writeln!(out, "page fill   : {:.1}%", 100.0 * stats.fill)?;
            writeln!(out, "disk        : {}", human_bytes(stats.disk_bytes))?;
            writeln!(
                out,
                "wal         : {} ({})",
                human_bytes(stats.wal_bytes),
                describe(stats.wal_sync)
            )?;
            writeln!(
                out,
                "buffer pool : {} / {} pages ({}), {:.1}% hit rate",
                stats.cached_pages,
                stats.pool_pages,
                human_bytes(stats.pool_bytes as u64),
                100.0 * stats.hit_rate
            )?;
            writeln!(out, "splits      : {} ({} grew the tree)", metrics.splits, metrics.root_splits)?;
        }
        "tree" => {
            let stats = db.stats()?;
            writeln!(out, "height {}, {} leaves, {} internal nodes", stats.height, stats.leaves, stats.internals)?;
            writeln!(
                out,
                "{} keys in {} pages of {} B = {:.1}% full",
                stats.live_keys,
                stats.pages,
                stats.page_size,
                100.0 * stats.fill
            )?;
            let per_leaf = if stats.leaves == 0 { 0.0 } else { stats.live_keys as f64 / stats.leaves as f64 };
            writeln!(out, "{per_leaf:.1} keys per leaf, so a lookup reads {} pages", stats.height)?;
        }
        "metrics" => {
            let m = db.metrics();
            writeln!(out, "reads / writes / deletes : {} / {} / {}", m.reads, m.writes, m.deletes)?;
            writeln!(out, "splits                   : {} ({} at the root)", m.splits, m.root_splits)?;
            writeln!(out, "commits / checkpoints    : {} / {}", m.commits, m.checkpoints)?;
            writeln!(out, "pool hits / misses       : {} / {} ({:.1}%)", m.pool.hits, m.pool.misses, 100.0 * m.pool.hit_rate())?;
            writeln!(out, "pool evictions           : {}", m.pool.evictions)?;
            writeln!(out, "pages read / written     : {} / {}", m.pool.page_reads, m.pool.page_writes)?;
            writeln!(out, "bytes to data / to wal   : {} / {}", human_bytes(m.pool.bytes_written), human_bytes(m.wal_bytes))?;
            writeln!(out, "user bytes written       : {}", human_bytes(m.user_bytes))?;
            if m.user_bytes > 0 {
                writeln!(
                    out,
                    "write amplification      : {:.1}x",
                    (m.pool.bytes_written + m.wal_bytes) as f64 / m.user_bytes as f64
                )?;
            }
        }
        "check" => match db.check() {
            Ok(()) => writeln!(out, "OK (every invariant holds)")?,
            Err(e) => writeln!(out, "BROKEN: {e}")?,
        },
        "rebuild" | "compact" => {
            let report = db.rebuild()?;
            writeln!(
                out,
                "rebuilt {} keys: {} -> {} pages, {} -> {} ({:.1}% reclaimed)",
                report.entries,
                report.pages_before,
                report.pages_after,
                human_bytes(report.bytes_before),
                human_bytes(report.bytes_after),
                100.0 * report.reclaimed_ratio()
            )?;
        }
        "sync" | "checkpoint" => {
            db.sync()?;
            writeln!(out, "OK (data durable, log discarded)")?;
        }
        "help" | "?" => print_help(out)?,
        "quit" | "exit" => return Ok(Flow::Quit),
        other => writeln!(out, "ERR unknown command `{other}` - try `help`")?,
    }
    Ok(Flow::Continue)
}

/// Split on the first run of whitespace; the tail keeps its internal spaces.
fn split_once_ws(s: &str) -> (&str, &str) {
    match s.find(char::is_whitespace) {
        Some(i) => (&s[..i], s[i..].trim_start()),
        None => (s, ""),
    }
}

fn print_help(out: &mut impl Write) -> io::Result<()> {
    writeln!(out, "set <key> <value>   update the leaf in place")?;
    writeln!(out, "get <key>           one traversal, root to leaf")?;
    writeln!(out, "del <key>           remove from the leaf (no rebalancing)")?;
    writeln!(out, "keys [prefix]       walk the leaf chain in order")?;
    writeln!(out, "fill <count>        write <count> keys, to make the tree split")?;
    writeln!(out, "stats               keys, height, pages, fill, pool hit rate")?;
    writeln!(out, "tree                the shape, in one paragraph")?;
    writeln!(out, "metrics             pool, splits, and write amplification")?;
    writeln!(out, "check               verify every invariant the read path needs")?;
    writeln!(out, "rebuild             pack the tree back down (the B-tree's compaction)")?;
    writeln!(out, "sync                checkpoint: fsync the data, discard the log")?;
    writeln!(out, "quit                exit (checkpoints first)")?;
    Ok(())
}

/// How much a crash can take from us, in words rather than an enum name.
fn describe(sync: WalSync) -> &'static str {
    match sync {
        WalSync::EveryCommit => "fsync per commit; survives power loss",
        WalSync::OnCheckpoint => "survives a process crash, not a power cut",
    }
}

fn print_usage() {
    let defaults = Options::default();
    println!("usage: btree-cli [FLAGS] [STORE_DIR] [COMMAND ...]");
    println!("  no COMMAND   -> interactive console");
    println!("  COMMAND      -> run once and exit, e.g. `btree-cli db set foo bar`");
    println!("  --tiny       -> 256-byte pages, 8-page pool: splits and misses in seconds");
    println!("  --page N     -> page size in bytes (fixed at creation)");
    println!("  --pool N     -> buffer pool capacity, in pages");
    println!("  --fsync      -> fsync the log on every commit (slower, power-safe)");
    println!("default STORE_DIR: {DEFAULT_PATH}");
    println!("default page size: {} B", defaults.page_size);
    println!("default pool     : {} pages", defaults.pool_pages);
}
