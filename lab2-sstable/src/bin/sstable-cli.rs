//! Interactive console for the SSTable engine.
//!
//!   cargo run -p lab2-sstable --bin sstable-cli -- data/mysst
//!   cargo run -p lab2-sstable --bin sstable-cli -- data/mysst get foo   (one-shot)
//!   cargo run -p lab2-sstable --bin sstable-cli -- --limit 4 data/mysst
//!
//! The path is a *directory* of segment files, not a single log - that is the
//! shape difference from lab 1. `--limit` sets how many memtable entries trigger
//! a flush; a small value is the easiest way to watch segments pile up.
//!
//! Keys may not contain spaces (the line parser splits on the first two);
//! values may, since the value is "the rest of the line".

use lab2_sstable::db::{Db, render};
use lab2_sstable::{DEFAULT_BUFFER_LIMIT, WalSync};
use std::io::{self, BufRead, Write};

const DEFAULT_PATH: &str = "sstable.db";

fn main() -> io::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();

    if matches!(args.first().map(String::as_str), Some("-h" | "--help")) {
        print_usage();
        return Ok(());
    }

    // Optional flags, consumed before the positional arguments.
    let mut limit = DEFAULT_BUFFER_LIMIT;
    let mut wal_sync = WalSync::default();
    if matches!(args.first().map(String::as_str), Some("--fsync")) {
        args.remove(0);
        wal_sync = WalSync::EveryWrite;
    }
    if matches!(args.first().map(String::as_str), Some("--limit" | "-n")) {
        args.remove(0);
        if args.is_empty() {
            eprintln!("ERR --limit needs a value");
            return Ok(());
        }
        let raw = args.remove(0);
        limit = match raw.parse() {
            Ok(n) => n,
            Err(_) => {
                eprintln!("ERR --limit expects a number, got `{raw}`");
                return Ok(());
            }
        };
    }

    // First remaining arg is the store directory, everything after it is an
    // optional one-shot command.
    let (path, command) = match args.split_first() {
        Some((path, rest)) => (path.clone(), rest.to_vec()),
        None => (DEFAULT_PATH.to_string(), Vec::new()),
    };

    let mut db = Db::open_with(&path, limit, wal_sync)?;

    if !command.is_empty() {
        let line = command.join(" ");
        let mut out = io::stdout().lock();
        dispatch(&mut db, &line, &mut out)?;
        // The write is already in the WAL, so this is an fsync, not a flush -
        // the memtable can die with the process and replay will rebuild it.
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
        "sstable {} ({} live keys, {} segments, {} bytes on disk)",
        stats.path.display(),
        stats.live_keys,
        stats.segments,
        stats.disk_bytes
    );
    println!(
        "memtable flushes every {} entries, wal {} bytes ({})",
        stats.buffer_limit,
        stats.wal_bytes,
        describe(stats.wal_sync)
    );
    println!("type `help` for commands, `quit` to exit");

    let stdin = io::stdin();
    let mut lines = stdin.lock().lines();
    loop {
        print!("sstable> ");
        io::stdout().flush()?;

        let Some(line) = lines.next() else {
            println!();
            return db.sync(); // EOF (ctrl-D) - make the log durable before leaving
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
            db.set(key.as_bytes(), value.as_bytes())?;
            writeln!(out, "OK")?;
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
        "stats" => {
            let stats = db.stats()?;
            writeln!(out, "path       : {}", stats.path.display())?;
            writeln!(out, "live keys  : {}", stats.live_keys)?;
            writeln!(out, "segments   : {}", stats.segments)?;
            writeln!(out, "memtable   : {} / {} entries", stats.memtable, stats.buffer_limit)?;
            writeln!(out, "wal bytes  : {} ({})", stats.wal_bytes, describe(stats.wal_sync))?;
            writeln!(out, "disk bytes : {}", stats.disk_bytes)?;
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
                "compacted {} segments, {} -> {} bytes ({:.1}% reclaimed)",
                report.segments_before,
                report.before,
                report.after,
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

/// Split on the first run of whitespace; the tail keeps its internal spaces.
fn split_once_ws(s: &str) -> (&str, &str) {
    match s.find(char::is_whitespace) {
        Some(i) => (&s[..i], s[i..].trim_start()),
        None => (s, ""),
    }
}

fn print_help(out: &mut impl Write) -> io::Result<()> {
    writeln!(out, "set <key> <value>   write into the memtable")?;
    writeln!(out, "get <key>           memtable, then segments newest-first")?;
    writeln!(out, "del <key>           write a tombstone")?;
    writeln!(out, "keys [prefix]       list live keys")?;
    writeln!(out, "stats               live keys, segment count, memtable fill")?;
    writeln!(out, "flush               roll the memtable into a new segment")?;
    writeln!(out, "compact             merge all segments, drop dead records")?;
    writeln!(out, "sync                fsync the write-ahead log (the expensive truth)")?;
    writeln!(out, "quit                exit (syncs first)")?;
    Ok(())
}

/// How much a crash can take from us, in words rather than an enum name.
fn describe(sync: WalSync) -> &'static str {
    match sync {
        WalSync::EveryWrite => "fsync per write; survives power loss",
        WalSync::OnFlush => "survives a process crash, not a power cut",
    }
}

fn print_usage() {
    println!("usage: sstable-cli [--fsync] [--limit N] [STORE_DIR] [COMMAND ...]");
    println!("  no COMMAND  -> interactive console");
    println!("  COMMAND     -> run once and exit, e.g. `sstable-cli db set foo bar`");
    println!("  --limit N   -> flush the memtable every N entries");
    println!("  --fsync     -> fsync the WAL on every write (slower, power-safe)");
    println!("default STORE_DIR: {DEFAULT_PATH}");
    println!("default limit    : {DEFAULT_BUFFER_LIMIT}");
}
