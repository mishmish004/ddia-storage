//! Interactive console for the Bitcask-style HashLog.
//!
//!   cargo run -p lab1-hashlog --bin hashlog-cli -- data/mydb.log
//!   cargo run -p lab1-hashlog --bin hashlog-cli -- data/mydb.log get foo   (one-shot)
//!
//! Keys may not contain spaces (the line parser splits on the first two);
//! values may, since the value is "the rest of the line".

use lab1_hashlog::db::{Db, render};
use std::io::{self, BufRead, Write};

const DEFAULT_PATH: &str = "hashlog.db";

fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();

    if matches!(args.first().map(String::as_str), Some("-h" | "--help")) {
        print_usage();
        return Ok(());
    }

    // First arg is the log path, everything after it is an optional one-shot command.
    let (path, command) = match args.split_first() {
        Some((path, rest)) => (path.clone(), rest.to_vec()),
        None => (DEFAULT_PATH.to_string(), Vec::new()),
    };

    let mut db = Db::open(&path)?;

    if !command.is_empty() {
        let line = command.join(" ");
        let mut out = io::stdout().lock();
        return match dispatch(&mut db, &line, &mut out)? {
            Flow::Continue => Ok(()),
            Flow::Quit => Ok(()),
        };
    }

    repl(&mut db)
}

enum Flow {
    Continue,
    Quit,
}

fn repl(db: &mut Db) -> io::Result<()> {
    let stats = db.stats()?;
    println!("hashlog {} ({} live keys, {} bytes on disk)", stats.path.display(), stats.live_keys, stats.disk_bytes);
    println!("type `help` for commands, `quit` to exit");

    let stdin = io::stdin();
    let mut lines = stdin.lock().lines();
    loop {
        print!("hashlog> ");
        io::stdout().flush()?;

        let Some(line) = lines.next() else {
            println!();
            return Ok(()); // EOF (ctrl-D)
        };
        let line = line?;

        let mut out = io::stdout().lock();
        match dispatch(db, &line, &mut out)? {
            Flow::Continue => {}
            Flow::Quit => return Ok(()),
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
            let keys = db.keys();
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
            writeln!(out, "disk bytes : {}", stats.disk_bytes)?;
        }
        "compact" => {
            let report = db.compact()?;
            writeln!(
                out,
                "compacted {} -> {} bytes ({:.1}% reclaimed)",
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
    writeln!(out, "set <key> <value>   append a record, update the index")?;
    writeln!(out, "get <key>           one index lookup + one disk seek")?;
    writeln!(out, "del <key>           append a tombstone, drop from index")?;
    writeln!(out, "keys [prefix]       list live keys")?;
    writeln!(out, "stats               live key count and file size")?;
    writeln!(out, "compact             rewrite the log with live records only")?;
    writeln!(out, "sync                fsync the log (the expensive truth)")?;
    writeln!(out, "quit                exit")?;
    Ok(())
}

fn print_usage() {
    println!("usage: hashlog-cli [LOG_PATH] [COMMAND ...]");
    println!("  no COMMAND  -> interactive console");
    println!("  COMMAND     -> run once and exit, e.g. `hashlog-cli db.log set foo bar`");
    println!("default LOG_PATH: {DEFAULT_PATH}");
}
