//! The project was once called cownfs. This file holds what must survive
//! the rename, and what must not pass silently.
//!
//! The old name stays in every tag that is stored or sent. A tag is data,
//! not a name: a program that writes or expects another one cannot open the
//! existing volumes, backups and logs, and cannot talk to a node of the
//! version before. So do not "finish the rename" here; the literals below
//! are what is on disk.

#[path = "common/mod.rs"]
mod common;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::block::{BlockDevice, FileDevice};
use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4;
use churnfs_object::liveness::Heartbeat;
use churnfs_object::namespace::{Control, Namespace};
use churnfs_object::pins::Pin;
use churnfs_object::{Bucket, EtcdConfig, MemObjectStore, VolumeKeys};
use common::Ops;

fn tmp(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("churnfs-p81-{}-{name}", std::process::id()));
    let _ = std::fs::remove_file(&p);
    p
}

/// An image with one file; returns its path.
fn image(name: &str) -> PathBuf {
    let img = tmp(name);
    let mut fs = Fs::format(&img, 1024).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, b"data").unwrap();
    fs.commit().unwrap();
    img
}

fn remove(img: &std::path::Path) {
    let _ = std::fs::remove_file(img);
    let _ = std::fs::remove_file(format!("{}.lock", img.display()));
}

// -- stored and sent tags ----------------------------------------------------

#[test]
fn image_tags() {
    let img = image("tags.img");
    {
        let dev = FileDevice::open(&img).unwrap();
        let head = |b: u64| {
            let mut block = [0u8; churnfs_core::BLOCK_SIZE];
            dev.read_block(b, &mut block).unwrap();
            block[..8].to_vec()
        };
        assert_eq!(head(0), b"cownfs01", "superblock slot 0");
        assert_eq!(head(1), b"cownfs01", "superblock slot 1");
        assert_eq!(head(2), b"COWLEASE", "lease block");
        let (sb, _) = churnfs_core::superblock::open(&dev).unwrap();
        let sidecar = sb.bitmap_start + 2 * sb.bitmap_blocks;
        assert_eq!(head(sidecar), b"cowbmcrc", "bitmap checksums");
    }

    // An old and a new program exclude each other through this file.
    let lock = PathBuf::from(format!("{}.lock", img.display()));
    std::fs::remove_file(&lock).unwrap();
    let fs = Fs::open(&img).unwrap();
    assert!(lock.is_file(), "no {}", lock.display());
    drop(fs);
    remove(&img);
}

#[test]
fn object_volume_tags() {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) =
        churnfs_object::create_volume(Arc::clone(&bucket), "r", "v", "n", 1 << 16).unwrap();
    // A segment with many blocks, of which few stay in use.
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, &[7; 100 * 4096]).unwrap();
    fs.commit().unwrap();
    fs.write(ino, 0, &[8; 90 * 4096]).unwrap();
    for i in 0..4 {
        fs.create(ROOT_INO, format!("g{i}").as_bytes(), 0o644, 0, 0)
            .unwrap();
        fs.commit().unwrap();
    }
    let head = |key: &str| bucket.get(key).unwrap().unwrap()[..8].to_vec();

    let keys = VolumeKeys::new("r", "v").unwrap();
    let manifests = bucket.list_after(&keys.manifest_dir(), None).unwrap();
    assert!(!manifests.is_empty());
    for m in &manifests {
        assert_eq!(head(m), b"cowmfst1", "{m}");
    }
    // Compaction also runs in the background: the copy may exist already or
    // be on its way. The original stays until its delete delay is over.
    let deadline = Instant::now() + Duration::from_secs(20);
    let segments = loop {
        sink.compact().unwrap();
        let mut segments = bucket.list_after(&keys.seg_root(), None).unwrap();
        let copies = bucket.list_after(&keys.copy_root(), None).unwrap();
        if !copies.is_empty() {
            segments.extend(copies);
            break segments;
        }
        assert!(Instant::now() < deadline, "no compacted copy: {segments:?}");
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut seen = [false; 2];
    for s in &segments {
        let compacted = keys.parse_copy(s).is_some();
        let tag: &[u8] = if compacted { b"cowsps01" } else { b"cowseg01" };
        // The tag is in the trailer, at the end.
        let raw = bucket.get(s).unwrap().unwrap();
        assert!(raw.windows(8).any(|w| w == tag), "{s}: no segment trailer");
        seen[compacted as usize] = true;
    }
    assert_eq!(seen, [true; 2], "both kinds of segment in {segments:?}");
    drop((fs, sink));
}

#[test]
fn text_record_tags() {
    let beat = Heartbeat {
        node: "n".into(),
        session: 1,
        seq: 2,
        stopped: false,
        volumes: None,
        guarded: false,
    };
    assert_eq!(beat.encode(), b"cowhb1 n 0000000000000001 2 live\n");
    let beat = Heartbeat {
        volumes: Some(vec!["v".into(), "w".into()]),
        guarded: true,
        ..beat
    };
    let guarded = b"cowhb1 n 0000000000000001 2 live vols=v,w guarded\n";
    assert_eq!(beat.encode(), guarded);
    let pin = Pin {
        node: "n".into(),
        generation: 7,
        expires_secs: 9,
    };
    assert_eq!(pin.encode(), b"cowpin1 n 7 9\n");
    let ns = Namespace {
        generation: 3,
        junctions: vec![],
    };
    assert_eq!(ns.encode(), b"cowns1 3\n");
    let ctl = Control {
        generation: 4,
        controller: "n".into(),
        assignments: BTreeMap::new(),
    };
    assert_eq!(ctl.encode(), b"cowctl1 4 n\n");
}

#[test]
fn nfs_state_tags() {
    assert_eq!(&churnfs_nfs::cluster::encode_state(&[])[..4], b"CWST");
    let wal = tmp("tags.wal");
    let (mut w, _) = churnfs_nfs::state_wal::StateWal::open(&wal).unwrap();
    w.write_header(1, 1).unwrap();
    assert_eq!(&std::fs::read(&wal).unwrap()[..5], b"CWAL\x01");
    let _ = std::fs::remove_file(&wal);
}

#[test]
fn backup_tag() {
    let img = image("backup.img");
    let bak = tmp("backup.bak");
    let out = Command::new(env!("CARGO_BIN_EXE_churnfs-backup"))
        .arg("create")
        .args([&img, &bak])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let raw = std::fs::read(&bak).unwrap();
    let tag = u64::from_le_bytes(raw[..8].try_into().unwrap());
    assert_eq!(&tag.to_be_bytes(), b"COWNBUKP");
    let _ = std::fs::remove_file(&bak);
    remove(&img);
}

#[test]
fn replication_tag() {
    let img = image("repl.img");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut child = Command::new(env!("CARGO_BIN_EXE_churnfs-replicate"))
        .arg("send")
        .arg(&img)
        .arg(addr)
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let (mut s, _) = listener.accept().unwrap();
    let mut tag = [0u8; 4];
    s.read_exact(&mut tag).unwrap();
    drop(s);
    let _ = child.wait();
    assert_eq!(&tag, b"COWR");
    remove(&img);
}

/// What a client with a mount keeps across the upgrade.
#[test]
fn names_a_client_keeps() {
    // Another tag in a filehandle would make every open file stale.
    assert_eq!(&nfs4::FH_MAGIC.to_be_bytes(), b"COWF");
    assert_eq!(&nfs4::NS_FH_MAGIC.to_be_bytes(), b"CWNS");
    // The namespace root's handle holds this hash of the cluster's root.
    let id = churnfs_nfs::server::ns_uuid_for("prod");
    let hex: String = id.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(hex, "85729c0e3537be145e7bfca0b5f0e041");

    // EXCHANGE_ID: server owner and server scope.
    let srv = common::spawn_server(4096);
    let mut ops = Ops::new();
    ops.exchange_id(&[1; 8], b"client");
    let mut s = TcpStream::connect(srv.addr).unwrap();
    let mut call = Vec::new();
    // xid, CALL, RPC 2, NFS, v4, COMPOUND, AUTH_NONE twice, no tag, minor 0.
    for v in [9u32, 0, 2, 100003, 4, 1, 0, 0, 0, 0, 0, 0] {
        call.extend_from_slice(&v.to_be_bytes());
    }
    call.extend_from_slice(&ops.finish());
    s.write_all(&(0x8000_0000 | call.len() as u32).to_be_bytes())
        .unwrap();
    s.write_all(&call).unwrap();
    let mut len = [0u8; 4];
    s.read_exact(&mut len).unwrap();
    let mut reply = vec![0u8; (u32::from_be_bytes(len) & 0x7fff_ffff) as usize];
    s.read_exact(&mut reply).unwrap();
    drop(s);
    let name = b"\0\0\0\x06cownfs\0\0";
    assert!(
        reply.ends_with(&[&name[..], &name[..]].concat()),
        "{reply:?}"
    );
}

// -- old settings are refused ------------------------------------------------

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[test]
fn every_program_refuses_old_variables() {
    for bin in [
        env!("CARGO_BIN_EXE_churnfs-backup"),
        env!("CARGO_BIN_EXE_churnfs-cluster"),
        env!("CARGO_BIN_EXE_churnfs-ds"),
        env!("CARGO_BIN_EXE_churnfs-replicate"),
        env!("CARGO_BIN_EXE_churnfs-server"),
        env!("CARGO_BIN_EXE_churnfs-shard"),
        env!("CARGO_BIN_EXE_churnfs-snapshot"),
        env!("CARGO_BIN_EXE_churnfs-xattr"),
        &workspace_bin("churnfs-mkfs"),
        &workspace_bin("churnfs-fsck"),
    ] {
        // No arguments: the check comes before the usage text.
        let out = Command::new(bin)
            .env("COWNFS_ETCD", "http://etcd:2379")
            .output()
            .unwrap();
        let err = stderr(&out);
        assert_eq!(out.status.code(), Some(2), "{bin}: {err}");
        assert!(
            err.contains("COWNFS_ETCD is now called CHURNFS_ETCD"),
            "{bin}: {err}"
        );
        assert!(!err.contains("usage"), "{bin}: {err}");
    }
}

fn workspace_bin(name: &str) -> String {
    let exe = std::env::current_exe().expect("current test exe");
    exe.ancestors()
        .skip(1)
        .map(|d| d.join(name))
        .find(|p| p.is_file())
        .unwrap_or_else(|| panic!("{name} not found; run `cargo build --workspace --bins` first"))
        .display()
        .to_string()
}

fn unb64(s: &str) -> Vec<u8> {
    const ABC: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let (mut out, mut acc, mut bits) = (vec![], 0u32, 0);
    for c in s.trim_end_matches('=').bytes() {
        acc = acc << 6 | ABC.iter().position(|&a| a == c).unwrap() as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    out
}

/// An etcd that holds `keys` and only says whether a range is empty.
fn fake_etcd(keys: &'static [&'static str]) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let mut r = BufReader::new(s.unwrap());
            let (mut line, mut len) = (String::new(), 0usize);
            while r.read_line(&mut line).unwrap() > 2 {
                if let Some(n) = line.strip_prefix("Content-Length: ") {
                    len = n.trim().parse().unwrap();
                }
                line.clear();
            }
            let mut body = vec![0u8; len];
            r.read_exact(&mut body).unwrap();
            let body = String::from_utf8(body).unwrap();
            let field = |name: &str| {
                let (_, v) = body.split_once(&format!("\"{name}\":\"")).unwrap();
                unb64(v.split_once('"').unwrap().0)
            };
            let (from, to) = (field("key"), field("range_end"));
            let hit = keys
                .iter()
                .any(|k| *from <= *k.as_bytes() && *k.as_bytes() < *to);
            let reply = if hit {
                r#"{"kvs":[{"key":"eA=="}]}"#
            } else {
                "{}"
            };
            write!(
                r.get_mut(),
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{reply}",
                reply.len()
            )
            .unwrap();
        }
    });
    format!("http://{addr}")
}

/// Run `bin` with its logs in the etcd at `etcd` and no store; its output
/// (fsck reports on stdout). It must fail either way.
fn run_with_etcd(etcd: &str, bin: &str, args: &[&str]) -> String {
    let out = Command::new(bin)
        .args(args)
        .env("CHURNFS_ETCD", etcd)
        .env_remove("CHURNFS_ETCD_PREFIX")
        .env("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
        .env("AWS_ACCESS_KEY_ID", "k")
        .env("AWS_SECRET_ACCESS_KEY", "s")
        .output()
        .unwrap();
    let text = stderr(&out) + &String::from_utf8_lossy(&out.stdout);
    assert!(!out.status.success(), "{bin} {args:?}: {text}");
    text
}

/// The program refuses, and says that the old logs are under `dir`.
fn assert_refused(etcd: &str, bin: &str, args: &[&str], dir: &str) {
    let text = run_with_etcd(etcd, bin, args);
    assert!(
        text.contains("Set CHURNFS_ETCD_PREFIX=cownfs")
            && text.contains(&format!("holds logs under {dir} and none")),
        "{bin} {args:?}: {text}"
    );
    // The e2e scripts take these words for success.
    assert!(!text.contains("already exists"), "{text}");
}

#[test]
fn old_etcd_prefix_is_refused() {
    let etcd = fake_etcd(&["cownfs/r/vol/v/manifest/1"]);
    let server = env!("CARGO_BIN_EXE_churnfs-server");
    for (bin, args) in [
        (server, vec!["s3://b/r/v"]),
        (server, vec!["--cluster", "--node-id", "n1", "s3://b/r"]),
        (&workspace_bin("churnfs-mkfs"), vec!["s3://b/r/v"]),
        (&workspace_bin("churnfs-fsck"), vec!["s3://b/r/v"]),
    ] {
        assert_refused(&etcd, bin, &args, "cownfs/");
    }
}

/// Other clusters on this etcd, and other volumes of this one, already use
/// the new prefix; the logs these programs open are still the old ones.
#[test]
fn old_logs_beside_new_ones_are_refused() {
    let server = env!("CARGO_BIN_EXE_churnfs-server");
    let (mkfs, fsck) = (workspace_bin("churnfs-mkfs"), workspace_bin("churnfs-fsck"));

    // No key root: the volume's directory is all that tells clusters apart.
    let etcd = fake_etcd(&[
        "cownfs/cluster/ctl/1",
        "cownfs/cluster/ns/1",
        "cownfs/vol/v/manifest/1",
        "churnfs/other/vol/v/manifest/1",
    ]);
    let dir = "cownfs/vol/v/manifest/";
    assert_refused(&etcd, server, &["s3://b/v"], dir);
    assert_refused(&etcd, server, &["--read-only", "s3://b/v"], dir);
    assert_refused(&etcd, &mkfs, &["s3://b/v"], dir);
    assert_refused(&etcd, &fsck, &["s3://b/v"], dir);
    let dir = "cownfs/cluster/ns/";
    let cluster = |root| ["--cluster", "--node-id", "n1", root];
    assert_refused(&etcd, server, &cluster("s3://b"), dir);
    assert_refused(&etcd, &mkfs, &["s3://b/w", "--junction", "w"], dir);

    // A sibling volume was made under the new prefix.
    let etcd = fake_etcd(&[
        "cownfs/r/cluster/ctl/1",
        "cownfs/r/vol/v1/manifest/1",
        "churnfs/r/cluster/ns/1",
        "churnfs/r/vol/v2/manifest/1",
    ]);
    let dir = "cownfs/r/vol/v1/manifest/";
    assert_refused(&etcd, server, &["s3://b/r/v1"], dir);
    assert_refused(&etcd, &mkfs, &["s3://b/r/v1"], dir);
    assert_refused(&etcd, &fsck, &["s3://b/r/v1"], dir);
    let split = ["s3://b/r/v3", "--split-from", "v1", "--path", "/d"];
    assert_refused(&etcd, &mkfs, &split, dir);
    let dir = "cownfs/r/cluster/ctl/";
    assert_refused(&etcd, server, &cluster("s3://b/r"), dir);
    // The sibling itself, and a volume that never was, get past the check.
    for vol in ["s3://b/r/v2", "s3://b/r/v3"] {
        let text = run_with_etcd(&etcd, &fsck, &[vol]);
        assert!(!text.contains("CHURNFS_ETCD_PREFIX"), "{vol}: {text}");
    }
}

#[test]
fn new_etcd_prefix_is_accepted() {
    let check = |held: &'static [&'static str], old: Option<&str>| {
        let mut cfg = EtcdConfig::from_endpoint(&fake_etcd(held), "churnfs").unwrap();
        cfg.old_prefix = old.map(str::to_string);
        cfg.refuse_old_logs("")
    };
    let old = Some("cownfs");
    check(&[], old).unwrap();
    check(&["churnfs/r/1"], old).unwrap();
    check(&["cownfs/r/1", "churnfs/r/1"], old).unwrap();
    assert!(check(&["cownfs/r/1"], old).is_err());
    // The operator chose the prefix.
    check(&["cownfs/r/1"], None).unwrap();
}
