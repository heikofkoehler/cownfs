//! The fixed tags of everything that is stored or sent. A tag is data, not a
//! name: a program that writes or expects another one cannot open the
//! existing volumes, backups and logs, and cannot talk to the other nodes.
//! So the literals here change only together with the format.
//!
//! And what the programs do with a file that has another tag: they say so,
//! and leave it as it is.

#[path = "common/mod.rs"]
mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::block::{BlockDevice, FileDevice};
use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4;
use churnfs_object::keys::test_id;
use churnfs_object::liveness::{Claim, SessionObject, SessionState};
use churnfs_object::namespace::{Control, Namespace};
use churnfs_object::pins::Pin;
use churnfs_object::{Bucket, MemObjectStore, VolumeKeys};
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
    common::close_image(fs, &img);
    img
}

fn remove(img: &Path) {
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
        assert_eq!(head(0), b"churnfs1", "superblock slot 0");
        assert_eq!(head(1), b"churnfs1", "superblock slot 1");
        assert_eq!(head(2), b"COWLEASE", "lease block");
        let (sb, _) = churnfs_core::superblock::open(&dev).unwrap();
        let sidecar = sb.bitmap_start + 2 * sb.bitmap_blocks;
        assert_eq!(head(sidecar), b"cowbmcrc", "bitmap checksums");
    }

    // Two programs exclude each other through this file.
    let lock = PathBuf::from(format!("{}.lock", img.display()));
    assert!(!lock.exists(), "close_image removes it");
    let fs = Fs::open(&img).unwrap();
    assert!(lock.is_file(), "no {}", lock.display());
    drop(fs);
    remove(&img);
}

#[test]
fn object_volume_tags() {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) =
        churnfs_object::create_volume(Arc::clone(&bucket), "r", test_id("v"), "n", 1 << 16)
            .unwrap();
    sink.set_gc_policy(churnfs_object::GcPolicy {
        merge_after: Duration::ZERO,
        ..Default::default()
    });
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

    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let manifests = bucket.list_after(&keys.manifest_dir(), None).unwrap();
    assert!(!manifests.is_empty());
    for m in &manifests {
        assert_eq!(head(m), b"cowmfst1", "{m}");
        let version = &bucket.get(m).unwrap().unwrap()[8..12];
        assert_eq!(version, [5, 0, 0, 0], "{m}");
    }
    let pages = bucket.list_after(&keys.page_root(), None).unwrap();
    assert!(!pages.is_empty());
    for p in &pages {
        assert_eq!(head(p), b"cowtbl01", "{p}");
    }
    // Compaction also runs in the background: the pack may exist already or
    // be on its way. The original stays until its delete delay is over.
    let deadline = Instant::now() + Duration::from_secs(20);
    let segments = loop {
        sink.compact().unwrap();
        let mut segments = bucket.list_after(&keys.seg_root(), None).unwrap();
        let packs = bucket.list_after(&keys.cpack_root(), None).unwrap();
        if !packs.is_empty() {
            segments.extend(packs);
            break segments;
        }
        assert!(Instant::now() < deadline, "no compacted pack: {segments:?}");
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut seen = [false; 2];
    for s in &segments {
        let compacted = keys.parse_pack(s).is_some();
        let tag: &[u8] = if compacted { b"cowsps01" } else { b"cowseg01" };
        // The tag is in the trailer, at the end.
        let raw = bucket.get(s).unwrap().unwrap();
        assert!(raw.windows(8).any(|w| w == tag), "{s}: no segment trailer");
        if compacted {
            let index = &raw[raw.len() - 32..];
            assert_eq!(&index[..8], b"cowpidx1", "{s}: no index");
        }
        seen[compacted as usize] = true;
    }
    assert_eq!(seen, [true; 2], "both kinds of segment in {segments:?}");
    drop((fs, sink));
}

#[test]
fn text_record_tags() {
    let beat = SessionObject {
        volumes: vec!["v".into(), "w".into()],
        ..SessionObject::new("n", 1, 2, SessionState::Live)
    };
    let live = b"cowses1 n 0000000000000001 2 live vols=v,w\n";
    assert_eq!(beat.encode(), live);
    let broken = SessionObject {
        seq: 0,
        state: SessionState::Broken,
        volumes: vec![],
        by: Some(("m".into(), 26)),
        ..beat.clone()
    };
    let text = b"cowses1 n 0000000000000001 0 broken vols= by=m:000000000000001a\n";
    assert_eq!(broken.encode(), text);
    let stopped = SessionObject {
        state: SessionState::Stopped,
        ..beat.clone()
    };
    let text = b"cowses1 n 0000000000000001 2 stopped vols=v,w\n";
    assert_eq!(stopped.encode(), text);
    // Later versions may add fields, but not a state: nobody may take a state
    // that he does not know for the end of the session.
    let more = b"cowses1 n 0000000000000001 2 live vols=v,w load=7 x\n";
    let read = SessionObject::decode(more).unwrap();
    assert_eq!(read.more, ["load=7", "x"]);
    assert_eq!(
        SessionObject {
            more: vec![],
            ..read
        },
        beat
    );
    assert!(SessionObject::decode(b"cowses1 n 0000000000000001 2 paused vols=\n").is_err());
    let claim = Claim {
        node: "n".into(),
        session: 1,
    };
    assert_eq!(claim.encode(), b"conode1 n 0000000000000001\n");
    let pin = Pin {
        node: "n".into(),
        generation: 7,
        expires_secs: 9,
    };
    assert_eq!(pin.encode(), b"cowpin1 n 7 9\n");
    let ns = Namespace {
        generation: 3,
        ..Namespace::default()
    };
    assert_eq!(ns.encode(), b"cowns2 3\n");
    let ctl = Control {
        generation: 4,
        controller: "n".into(),
        assignments: [(test_id("v"), "n2".to_string())].into(),
        moving: [test_id("v")].into(),
    };
    let v = "76000000000000000000000000000000";
    let text = format!("cowctl1 4 n\na {v} n2\nm {v}\n");
    assert_eq!(ctl.encode(), text.as_bytes());
}

/// A name outside a cluster, in use and given back.
#[test]
fn name_tags() {
    use churnfs_object::names::{claim, release};
    let store = MemObjectStore::new();
    let said = || String::from_utf8(store.get("r/names/a").unwrap().unwrap()).unwrap();
    claim(&store, "r", "a", test_id("v")).unwrap();
    assert_eq!(said(), "cowname1 76000000000000000000000000000000\n");
    release(&store, "r", "a", test_id("v")).unwrap();
    assert_eq!(
        said(),
        "cowname1 free was=76000000000000000000000000000000\n"
    );
}

#[test]
fn nfs_state_tags() {
    let moved = churnfs_nfs::state::VolumeState {
        grace_due: true,
        generations: vec![0x0102030405060708],
        records: Vec::new(),
    };
    assert_eq!(
        churnfs_nfs::cluster::encode_state(&moved),
        b"CWST\x07\x01\x01\x01\x02\x03\x04\x05\x06\x07\x08\0\0\0\0"
    );
    let wal = tmp("tags.wal");
    let (mut w, _) = churnfs_nfs::state_wal::StateWal::open(&wal).unwrap();
    w.write_header(1, 1).unwrap();
    assert_eq!(&std::fs::read(&wal).unwrap()[..5], b"CWAL\x07");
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
    assert_eq!(&tag.to_be_bytes(), b"CHURNBKP");
    // The parser has the tag a second time.
    churnfs_nfs::backup_parse::parse_backup_stream(&raw).unwrap();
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

/// What a client with a mount keeps across a restart of the server.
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
    let name = b"\0\0\0\x07churnfs\0";
    assert!(
        reply.ends_with(&[&name[..], &name[..]].concat()),
        "{reply:?}"
    );
}

// -- files with another tag are refused ---------------------------------------

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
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

/// Run `bin`, which must fail; what it prints.
fn fails(bin: &str, args: &[&Path]) -> String {
    let out = Command::new(bin).args(args).output().unwrap();
    let text = stderr(&out) + &String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(1), "{bin} {args:?}: {text}");
    text
}

#[test]
fn image_with_another_tag_is_refused() {
    let img = image("other.img");
    let bak = tmp("other-image.bak");
    let mut raw = std::fs::read(&img).unwrap();
    for slot in 0..2 {
        raw[slot * churnfs_core::BLOCK_SIZE..][..8].copy_from_slice(b"otherfs1");
    }
    std::fs::write(&img, &raw).unwrap();

    let server = env!("CARGO_BIN_EXE_churnfs-server");
    let addr = Path::new("127.0.0.1:0");
    let fsck = workspace_bin("churnfs-fsck");
    let backup = env!("CARGO_BIN_EXE_churnfs-backup");
    for (bin, args) in [
        (server, vec![&*img, addr]),
        (server, vec![Path::new("--read-only"), &img, addr]),
        (&fsck, vec![&img]),
        (&fsck, vec![Path::new("--reclaim"), &img]),
        (backup, vec![Path::new("create"), &img, &bak]),
    ] {
        let text = fails(bin, &args);
        let want = r#"starts with "otherfs1" instead of "churnfs1""#;
        assert!(text.contains(want), "{bin} {args:?}: {text}");
    }
    let text = fails(&workspace_bin("churnfs-mkfs"), &[&img]);
    assert!(text.contains("already exists"), "{text}");

    assert!(raw == std::fs::read(&img).unwrap(), "the image was changed");
    assert!(!bak.exists());
    remove(&img);
}

/// An image whose blocks were never written, or with a damaged slot of ours,
/// is not taken for another format.
#[test]
fn damaged_image_is_not_another_format() {
    let img = image("damaged.img");
    let mut raw = std::fs::read(&img).unwrap();
    let error = |raw: &[u8]| {
        std::fs::write(&img, raw).unwrap();
        common::forget_lock(&img); // of the last attempt
        Fs::open(&img).err().unwrap().to_string()
    };
    for slot in 0..2 {
        raw[slot * churnfs_core::BLOCK_SIZE + 100] ^= 1;
    }
    assert!(error(&raw).contains("no valid superblock slot"));
    raw[..8].copy_from_slice(b"otherfs1");
    assert!(error(&raw).contains("no valid superblock slot"));
    raw[..2 * churnfs_core::BLOCK_SIZE].fill(0);
    assert!(error(&raw).contains("no valid superblock slot"));
    remove(&img);
}

#[test]
fn backup_with_another_tag_is_refused() {
    let img = image("other-target.img");
    let bak = tmp("other.bak");
    let new = tmp("other-restored.img");
    let backup = env!("CARGO_BIN_EXE_churnfs-backup");
    let out = Command::new(backup)
        .arg("create")
        .args([&img, &bak])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let mut raw = std::fs::read(&bak).unwrap();
    raw[..8].copy_from_slice(&u64::from_be_bytes(*b"OTHERBKP").to_le_bytes());
    std::fs::write(&bak, &raw).unwrap();

    let before = std::fs::read(&img).unwrap();
    for args in [
        vec![Path::new("verify"), &bak],
        vec![Path::new("list"), &bak],
        vec![Path::new("restore"), &bak, &new],
        vec![Path::new("restore-inc"), &img, &bak],
    ] {
        let text = fails(backup, &args);
        let want = r#"its tag is "OTHERBKP" instead of "CHURNBKP""#;
        assert!(text.contains(want), "{args:?}: {text}");
    }
    assert!(!new.exists());
    assert!(
        before == std::fs::read(&img).unwrap(),
        "the image was changed"
    );
    let _ = std::fs::remove_file(&bak);
    remove(&img);
}
