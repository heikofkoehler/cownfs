//! churnfs-snapshot: manage filesystem snapshots.
//!
//!   churnfs-snapshot create <image> <name>   - create a snapshot
//!   churnfs-snapshot list <image>            - list snapshots
//!   churnfs-snapshot delete <image> <id>     - delete a snapshot
//!   churnfs-snapshot info <image> <id>       - show snapshot details
//!
//! With --admin it asks a server that is running, for a volume in a bucket:
//!
//!   churnfs-snapshot create --admin <host:port> [<volume>] <name>
//!   churnfs-snapshot list --admin <host:port> [<volume>]
//!   churnfs-snapshot delete --admin <host:port> [<volume>] <id>
//!
//! Snapshots are cheap CoW root copies. They pin data blocks until deleted.

use std::env;
use std::io::{Read, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, SnapOrigin};
use churnfs_nfs::admin_client::{decode, encode, post, read_token};
use churnfs_nfs::cli;

const USAGE: &str = "usage:
  churnfs-snapshot create <image> <name>
  churnfs-snapshot list <image>
  churnfs-snapshot delete <image> <id>
  churnfs-snapshot info <image> <id>
of a volume in a bucket, through the admin port of any node:
  churnfs-snapshot create --admin <host:port> [--token-file <file>] [--id <32 hex digits>] [<volume>] <name>
  churnfs-snapshot list --admin <host:port> [--token-file <file>] [<volume>]
  churnfs-snapshot delete --admin <host:port> [--token-file <file>] [<volume>] <id>
<volume> is a name in the namespace or a uuid. Leave it out if the server has only one.";

/// A call that may have been lost is sent again for so long, and each time the
/// answer may take so long: longer than the nodes take among themselves.
const REPEAT: Duration = Duration::from_secs(120);
const ANSWER: Duration = Duration::from_secs(30);

fn usage() -> ! {
    eprintln!("{USAGE}");
    std::process::exit(1);
}

fn do_create(image: &Path, name: &str) -> Result<(), String> {
    let mut fs = Fs::open(image).map_err(|e| format!("open: {e}"))?;
    let id = fs
        .snapshot_make(name.as_bytes(), &SnapOrigin::default())
        .map_err(|e| format!("create: {e}"))?
        .id;
    fs.commit().map_err(|e| format!("commit: {e}"))?;
    println!("Snapshot '{name}' created with id {id}");
    Ok(())
}

fn do_list(image: &Path) -> Result<(), String> {
    let fs = Fs::open(image).map_err(|e| format!("open: {e}"))?;
    let snaps = fs.snapshot_list().map_err(|e| format!("list: {e}"))?;
    if snaps.is_empty() {
        println!("No snapshots.");
    } else {
        println!("ID\tName");
        for (id, name) in snaps {
            let name_str = String::from_utf8_lossy(&name);
            println!("{id}\t{name_str}");
        }
    }
    Ok(())
}

fn do_delete(image: &Path, id: u64) -> Result<(), String> {
    let mut fs = Fs::open(image).map_err(|e| format!("open: {e}"))?;
    fs.snapshot_delete(id).map_err(|e| format!("delete: {e}"))?;
    fs.commit().map_err(|e| format!("commit: {e}"))?;
    println!("Snapshot {id} deleted.");
    Ok(())
}

fn do_info(image: &Path, id: u64) -> Result<(), String> {
    let fs = Fs::open(image).map_err(|e| format!("open: {e}"))?;
    let snaps = fs.snapshot_list().map_err(|e| format!("list: {e}"))?;
    for (sid, name) in snaps {
        if sid == id {
            let name_str = String::from_utf8_lossy(&name);
            println!("ID: {sid}");
            println!("Name: {name_str}");
            // TODO: show creation time, size, etc. when available.
            return Ok(());
        }
    }
    Err(format!("snapshot {id} not found"))
}

/// The admin port that is asked.
struct Admin {
    addr: String,
    token: Option<String>,
    volume: Option<String>,
}

impl Admin {
    /// The answer to a call, which is sent again until there is one: it does the
    /// same however often it arrives.
    fn call(&self, what: &str, params: &[(&str, &str)]) -> Result<String, String> {
        let volume = self.volume.iter().map(|v| ("volume", v.as_str()));
        let query: Vec<String> = volume
            .chain(params.iter().copied())
            .map(|(key, value)| format!("{key}={}", encode(value.as_bytes())))
            .collect();
        let path = format!("/snapshot/{what}?{}", query.join("&"));
        let (end, mut said) = (Instant::now() + REPEAT, String::new());
        loop {
            let until = Instant::now() + ANSWER;
            let why = match post(&self.addr, &path, self.token.as_deref(), false, until) {
                Ok((200, text)) => return Ok(text),
                Ok((503, text)) => text.trim_end().to_string(),
                Ok((status, text)) => return Err(format!("{} ({status})", text.trim_end())),
                Err(e) => format!("{}: {e}", self.addr),
            };
            if Instant::now() >= end {
                return Err(why);
            }
            if why != said {
                eprintln!("{why}; trying again");
                said = why;
            }
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    fn create(&self, name: &str, id: &str) -> Result<(), String> {
        // Whoever stops this can send the same call again.
        eprintln!("--id {id}");
        let text = self.call("create", &[("name", name), ("id", id)])?;
        let id = value(&text, "snapshot")?;
        say(&format!("Snapshot '{name}' created with id {id}\n"))
    }

    fn delete(&self, id: u64) -> Result<(), String> {
        let text = self.call("delete", &[("snapshot", &id.to_string())])?;
        match value(&text, "deleted")? {
            "1" => say(&format!("Snapshot {id} deleted.\n")),
            _ => say(&format!("Snapshot {id} was deleted before.\n")),
        }
    }

    fn list(&self) -> Result<(), String> {
        say("ID\tName\tMade by\tMade (seconds since 1970)\tForks\n")?;
        let mut after = "0".to_string();
        loop {
            let text = self.call("list", &[("after", &after)])?;
            let mut more = None;
            for line in text.lines() {
                if let Some(last) = line.strip_prefix("more ") {
                    more = Some(last.to_string());
                    continue;
                }
                let fields: Vec<&str> = line.split('\t').collect();
                let [id, name, by, _uid, made, _expiry, forks] = fields[..] else {
                    return Err(format!("an answer of another version: {line}"));
                };
                let plain = decode(name).and_then(|n| String::from_utf8(n).ok());
                // Nothing that a terminal would act on.
                let plain = plain.filter(|n| !n.chars().any(char::is_control));
                let name = plain.unwrap_or_else(|| name.to_string());
                say(&format!("{id}\t{name}\t{by}\t{made}\t{forks}\n"))?;
            }
            match more {
                Some(last) => after = last,
                None => return Ok(()),
            }
        }
    }
}

/// Print `text`. An error if nobody reads it any more.
fn say(text: &str) -> Result<(), String> {
    let done = std::io::stdout().write_all(text.as_bytes());
    done.map_err(|e| format!("output: {e}"))
}

/// What follows `key` in an answer.
fn value<'a>(text: &'a str, key: &str) -> Result<&'a str, String> {
    let of = |line: &'a str| line.strip_prefix(key)?.strip_prefix(' ');
    let found = text.lines().find_map(of);
    found.ok_or_else(|| format!("an answer of another version: {text}"))
}

fn new_id() -> Result<String, String> {
    let mut id = [0; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut id))
        .map_err(|e| format!("/dev/urandom: {e}"))?;
    Ok(format!("{:032x}", u128::from_be_bytes(id)))
}

/// The forms with --admin.
fn ask(what: &str, args: &[String]) -> Result<(), String> {
    let mut o = cli::Options::parse(args, &["--admin", "--token-file", "--id"], &[], &[], &[]);
    let addr = o.address("--admin");
    if let Some(e) = o.errors.first() {
        eprintln!("error: {e}\n{USAGE}");
        std::process::exit(1);
    }
    let (Some(addr), true) = (addr, what == "create" || !o.has("--id")) else {
        usage();
    };
    let token = o.value("--token-file").map(|f| read_token(&f)).transpose();
    let token = token.map_err(|e| format!("--token-file: {e}"))?;
    let (volume, last) = match (what, &o.rest[..]) {
        ("list", []) => (None, None),
        ("list", [volume]) => (Some(volume.clone()), None),
        ("create" | "delete", [last]) => (None, Some(last)),
        ("create" | "delete", [volume, last]) => (Some(volume.clone()), Some(last)),
        _ => usage(),
    };
    let admin = Admin {
        addr,
        token,
        volume,
    };
    match (what, last) {
        ("create", Some(name)) => admin.create(name, &o.value("--id").map_or_else(new_id, Ok)?),
        ("delete", Some(id)) => admin.delete(id.parse().unwrap_or_else(|_| usage())),
        _ => admin.list(),
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    cli::help(args.get(1..2).unwrap_or_default(), USAGE);
    if args.iter().skip(2).any(|a| a == "--admin") {
        if let Err(e) = ask(&args[1], &args[2..]) {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
        return;
    }
    // A name may start with '-'.
    let named = args.get(1).is_some_and(|a| a == "create");
    let checked = if named { 3 } else { args.len() };
    cli::no_flags(&args[1..args.len().min(checked)], USAGE);
    if args.len() < 3 {
        usage();
    }
    let result = match args[1].as_str() {
        "create" if args.len() == 4 => do_create(Path::new(&args[2]), &args[3]),
        "list" if args.len() == 3 => do_list(Path::new(&args[2])),
        "delete" if args.len() == 4 => {
            let id: u64 = args[3].parse().unwrap_or_else(|_| usage());
            do_delete(Path::new(&args[2]), id)
        }
        "info" if args.len() == 4 => {
            let id: u64 = args[3].parse().unwrap_or_else(|_| usage());
            do_info(Path::new(&args[2]), id)
        }
        _ => usage(),
    };
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
