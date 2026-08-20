//! Interactive console for the LSM engine.
//!
//!   cargo run -p lab3-lsm --bin lsm-cli -- data/mylsm
//!   cargo run -p lab3-lsm --bin lsm-cli -- data/mylsm get foo      (one-shot)
//!   cargo run -p lab3-lsm --bin lsm-cli -- --tiny data/mylsm       (watch levels form)
//!
//! The path is a *directory*: table files, a write-ahead log, and a MANIFEST.
//! Same shape as lab 2, with one more file in it - and that file is what makes
//! the levels survive a restart.
//!
//! `--tiny` shrinks every threshold by three orders of magnitude, which is the
//! only practical way to watch a level fill up and drain without writing a
//! gigabyte first. `levels` then shows the tree actually moving.
//!
//! Keys may not contain spaces (the line parser splits on the first two);
//! values may, since the value is "the rest of the line".

use lab3_lsm::db::{Db, human_bytes, render};
use lab3_lsm::{Options, WalSync};
use std::io::{self, BufRead, Write};

const DEFAULT_PATH: &str = "lsm.db";

fn main() -> io::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();

    if matches!(args.first().map(String::as_str), Some("-h" | "--help")) {
        print_usage();
        return Ok(());
    }

    // Optional flags, consumed before the positional arguments.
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
            Some("--no-compact") => {
                args.remove(0);
                options.auto_compact = false;
            }
            Some("--no-bloom") => {
                args.remove(0);
                options.bloom_bits_per_key = 0;
            }
            Some("--memtable" | "-m") => {
                args.remove(0);
                let Some(raw) = args.first().cloned() else {
                    eprintln!("ERR --memtable needs a value (in bytes)");
                    return Ok(());
                };
                args.remove(0);
                match raw.parse() {
                    Ok(n) => options.memtable_bytes = n,
                    Err(_) => {
                        eprintln!("ERR --memtable expects a number of bytes, got `{raw}`");
                        return Ok(());
                    }
                }
            }
            _ => break,
        }
    }

    // First remaining arg is the store directory, everything after it is an
    // optional one-shot command.
    let (path, command) = match args.split_first() {
        Some((path, rest)) => (path.clone(), rest.to_vec()),
        None => (DEFAULT_PATH.to_string(), Vec::new()),
    };

    let mut db = Db::open_with(&path, options)?;

    if !command.is_empty() {
        let line = command.join(" ");
        let mut out = io::stdout().lock();
        dispatch(&mut db, &line, &mut out)?;
        // The write is already in the log, so this is an fsync, not a flush -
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
        "lsm {} ({} live keys, {} tables, depth {}, {} on disk)",
        stats.path.display(),
        stats.live_keys,
        stats.tables,
        stats.depth,
        human_bytes(stats.disk_bytes)
    );
    println!(
        "memtable {} / {}, wal {} ({})",
        human_bytes(stats.memtable_bytes as u64),
        human_bytes(stats.memtable_limit as u64),
        human_bytes(stats.wal_bytes),
        describe(stats.wal_sync)
    );
    println!("type `help` for commands, `quit` to exit");

    let stdin = io::stdin();
    let mut lines = stdin.lock().lines();
    loop {
        print!("lsm> ");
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
        "fill" => {
            // A convenience for the console: N writes, so the levels have
            // something to do. Nothing the engine knows about.
            let count: u32 = match rest.trim().parse() {
                Ok(n) => n,
                Err(_) => {
                    writeln!(out, "ERR usage: fill <count>")?;
                    return Ok(Flow::Continue);
                }
            };
            for i in 0..count {
                db.set(
                    format!("fill{i:07}").as_bytes(),
                    b"a reasonably sized value, as values go",
                )?;
            }
            let stats = db.stats()?;
            writeln!(out, "OK ({} tables, depth {})", stats.tables, stats.depth)?;
        }
        "stats" => {
            let stats = db.stats()?;
            let metrics = db.metrics();
            writeln!(out, "path        : {}", stats.path.display())?;
            writeln!(out, "live keys   : {}", stats.live_keys)?;
            writeln!(
                out,
                "records     : {} ({:.1}x space amplification)",
                stats.records,
                stats.records as f64 / stats.live_keys.max(1) as f64
            )?;
            writeln!(out, "tables      : {} over {} level(s)", stats.tables, stats.depth + 1)?;
            writeln!(
                out,
                "memtable    : {} entries, {} / {}",
                stats.memtable,
                human_bytes(stats.memtable_bytes as u64),
                human_bytes(stats.memtable_limit as u64)
            )?;
            writeln!(
                out,
                "wal         : {} ({})",
                human_bytes(stats.wal_bytes),
                describe(stats.wal_sync)
            )?;
            writeln!(out, "disk        : {}", human_bytes(stats.disk_bytes))?;
            writeln!(
                out,
                "index + bloom in RAM : {}",
                human_bytes(stats.index_bytes as u64)
            )?;
            writeln!(out, "flushes     : {}", metrics.flushes)?;
            writeln!(out, "compactions : {}", metrics.compactions)?;
        }
        "levels" => {
            writeln!(out, "level  tables      bytes      budget    entries       RAM")?;
            for level in db.levels() {
                if level.tables == 0 && level.level > 0 {
                    continue;
                }
                let budget = match level.max_bytes {
                    Some(b) => human_bytes(b),
                    None if level.level == 0 => {
                        format!("{} files", db.options().l0_trigger)
                    }
                    None => "-".to_string(),
                };
                writeln!(
                    out,
                    "L{:<5} {:>6} {:>10} {:>10} {:>10} {:>9}",
                    level.level,
                    level.tables,
                    human_bytes(level.bytes),
                    budget,
                    level.entries,
                    human_bytes(level.heap_bytes as u64)
                )?;
            }
        }
        "metrics" => {
            let m = db.metrics();
            writeln!(out, "reads                 : {}", m.reads)?;
            writeln!(out, "  served by memtable  : {}", m.memtable_hits)?;
            writeln!(out, "  tables skipped by range : {}", m.range_skips)?;
            writeln!(out, "  tables skipped by bloom : {}", m.bloom_skips)?;
            writeln!(out, "  tables actually read    : {}", m.table_reads)?;
            writeln!(out, "  bloom false positives   : {}", m.bloom_false_positives)?;
            writeln!(out, "flushes               : {}", m.flushes)?;
            writeln!(out, "compactions           : {}", m.compactions)?;
            writeln!(out, "records merged        : {}", m.records_merged)?;
            writeln!(out, "records dropped       : {}", m.records_dropped)?;
        }
        "flush" => {
            db.flush()?;
            let stats = db.stats()?;
            writeln!(out, "OK ({} tables, depth {})", stats.tables, stats.depth)?;
        }
        "compact" => {
            if rest.trim() == "full" {
                let report = db.full_compact()?;
                writeln!(
                    out,
                    "full compaction: {} tables -> {}, {} -> {} ({:.1}% reclaimed), {} records dropped",
                    report.inputs,
                    report.outputs,
                    human_bytes(report.bytes_in),
                    human_bytes(report.bytes_out),
                    100.0 * reclaimed(&report),
                    report.records_in - report.records_out
                )?;
            } else {
                let reports = db.compact()?;
                if reports.is_empty() {
                    writeln!(out, "OK (nothing was over budget)")?;
                }
                for report in &reports {
                    writeln!(
                        out,
                        "L{} -> L{}: {} tables -> {}, {} -> {}, {} records dropped{}",
                        report.level,
                        report.level + 1,
                        report.inputs,
                        report.outputs,
                        human_bytes(report.bytes_in),
                        human_bytes(report.bytes_out),
                        report.records_in - report.records_out,
                        if report.dropped_tombstones { " (tombstones too)" } else { "" }
                    )?;
                }
            }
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

fn reclaimed(report: &lab3_lsm::CompactionReport) -> f64 {
    if report.bytes_in == 0 {
        0.0
    } else {
        1.0 - (report.bytes_out as f64 / report.bytes_in as f64)
    }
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
    writeln!(out, "get <key>           memtable, then L0 newest-first, then one table per level")?;
    writeln!(out, "del <key>           write a tombstone")?;
    writeln!(out, "keys [prefix]       list live keys")?;
    writeln!(out, "fill <count>        write <count> keys, to give the levels something to do")?;
    writeln!(out, "stats               live keys, tables, memtable fill, RAM held")?;
    writeln!(out, "levels              the shape of the tree, level by level")?;
    writeln!(out, "metrics             what the read path has been costing")?;
    writeln!(out, "flush               roll the memtable into a new L0 table")?;
    writeln!(out, "compact             run whatever compactions the tree wants")?;
    writeln!(out, "compact full        collapse every level into one, dropping all tombstones")?;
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
    let defaults = Options::default();
    println!("usage: lsm-cli [FLAGS] [STORE_DIR] [COMMAND ...]");
    println!("  no COMMAND     -> interactive console");
    println!("  COMMAND        -> run once and exit, e.g. `lsm-cli db set foo bar`");
    println!("  --tiny         -> shrink every threshold, so levels form in seconds");
    println!("  --memtable N   -> flush the memtable at N bytes");
    println!("  --fsync        -> fsync the WAL on every write (slower, power-safe)");
    println!("  --no-compact   -> never compact automatically; watch L0 pile up");
    println!("  --no-bloom     -> build tables without Bloom filters");
    println!("default STORE_DIR: {DEFAULT_PATH}");
    println!("default memtable : {} bytes", defaults.memtable_bytes);
    println!("default L0 trigger: {} tables", defaults.l0_trigger);
}
