//! A storage error in the middle of a change stops the real server with
//! status 4, and a restart finds the state before the change. Damage that
//! stays makes it exit each time; with --read-only it keeps serving. A full
//! disk is no such error.

mod common;

use std::collections::BTreeSet;
use std::net::{SocketAddr, TcpStream};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4::{FATTR4_SIZE, NFS4ERR_NOSPC};
use common::{av_u64, free_port, NfsClient, Ops};

const BLOCK: usize = 4096;

/// Kills the server if the test panics.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The files whose blocks `block` lists if it is a leaf of the extent tree:
/// a 32-byte header, then per entry the inode, the place in the file, the
/// block (8 bytes each), a length and a checksum (4 bytes each).
fn extent_leaf(block: &[u8]) -> Option<BTreeSet<u64>> {
    if block[0..2] != 0xB72Eu16.to_le_bytes() || block[2] != 1 {
        return None;
    }
    let count = u32::from_le_bytes(block[12..16].try_into().unwrap()) as usize;
    let u64_at = |at: usize| u64::from_le_bytes(block[at..at + 8].try_into().unwrap());
    let mut inos = BTreeSet::new();
    for i in 0..count {
        let at = 32 + i * 32;
        // Every file has one block, its first, and the length is 1.
        if at + 32 > BLOCK || u64_at(at + 8) != 0 || block[at + 24..at + 28] != [1, 0, 0, 0] {
            return None;
        }
        inos.insert(u64_at(at));
    }
    Some(inos)
}

fn start(img: &Path, args: &[&str]) -> (Server, SocketAddr) {
    let port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let server = Server(
        Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
            .args(args)
            .arg(img)
            .arg(addr.to_string())
            .args(["--grace-period-secs", "0"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let start = Instant::now();
    while TcpStream::connect(addr).is_err() {
        assert!(start.elapsed() < Duration::from_secs(10), "no server");
        std::thread::sleep(Duration::from_millis(20));
    }
    (server, addr)
}

/// Rename f010 to `to`; the status, or an error if the server closed the
/// connection without a reply.
fn rename(addr: SocketAddr, uuid: [u8; 16], to: &str) -> std::thread::Result<u32> {
    let to = to.to_string();
    std::thread::spawn(move || {
        let mut c = NfsClient::connect(&addr);
        let mut ops = Ops::new();
        ops.putfh(&uuid, ROOT_INO);
        ops.savefh();
        ops.rename(b"f010", to.as_bytes());
        c.call(b"rename", ops).0
    })
    .join()
}

#[test]
fn server_exits_when_a_rename_fails_halfway() {
    let img = std::env::temp_dir().join(format!("churnfs-p74-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);
    let mut fs = Fs::format(&img, 4096).unwrap();
    let mut inos = Vec::new();
    for i in 0..300 {
        let name = format!("f{i:03}");
        let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
        fs.write(ino, 0, name.as_bytes()).unwrap();
        inos.push(ino);
    }
    fs.commit().unwrap();
    let uuid = fs.uuid();
    drop(fs);
    let source = inos[10];

    // Damage a leaf of the extent tree and rename a file over one in it. The
    // name goes first, then the blocks.
    let raw = std::fs::read(&img).unwrap();
    let (at, victims) = raw
        .chunks(BLOCK)
        .enumerate()
        .filter_map(|(b, block)| Some((b * BLOCK, extent_leaf(block)?)))
        .find(|(_, l)| l.contains(&inos[200]) || l.contains(&inos[201]))
        .expect("the victim's leaf");
    assert!(!victims.contains(&source));
    let victim = inos.iter().position(|i| victims.contains(i)).unwrap();
    let victim = format!("f{victim:03}");
    let file = std::fs::OpenOptions::new().write(true).open(&img).unwrap();
    file.write_all_at(&[0xff; 100], at as u64 + 40).unwrap();

    // A client resends the rename after each restart.
    for _ in 0..2 {
        let (mut server, addr) = start(&img, &[]);
        let reply = rename(addr, uuid, &victim);
        assert!(reply.is_err(), "the server answered: {reply:?}");
        let start = Instant::now();
        let status = loop {
            if let Some(s) = server.0.try_wait().unwrap() {
                break s;
            }
            assert!(start.elapsed() < Duration::from_secs(10), "still running");
            std::thread::sleep(Duration::from_millis(20));
        };
        let mut err = String::new();
        std::io::Read::read_to_string(server.0.stderr.as_mut().unwrap(), &mut err).unwrap();
        assert_eq!(status.code(), Some(4), "{err}");
        assert!(err.contains("a change failed halfway"), "{err}");
        assert!(err.contains("churnfs-fsck"), "{err}");
    }
    let (mut server, addr) = start(&img, &["--read-only"]);
    let reply = rename(addr, uuid, &victim);
    assert!(reply.is_ok_and(|status| status != 0));
    assert!(server.0.try_wait().unwrap().is_none(), "the server stopped");
    drop(server);

    // With the block back, both files are as they were.
    file.write_all_at(&raw[at..at + BLOCK], at as u64).unwrap();
    let fs = Fs::open(&img).unwrap();
    fs.check().unwrap();
    for name in ["f010", &victim] {
        let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().unwrap();
        assert_eq!(fs.read(ino, 0, 9).unwrap(), name.as_bytes());
    }
    drop(fs);
    let _ = std::fs::remove_file(&img);
    let _ = std::fs::remove_file(img.with_extension("img.lock"));
}

/// Truncating a large file is how one gets space back. On a full disk it
/// may take several requests, but none may stop the server.
#[test]
fn a_truncate_on_a_full_disk_does_not_stop_the_server() {
    let img = std::env::temp_dir().join(format!("churnfs-p74-full-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);
    let mut fs = Fs::format(&img, 16_384).unwrap();
    let f = fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap();
    let g = fs.create(ROOT_INO, b"g", 0o666, 0, 0).unwrap();
    let mib = vec![7; 1 << 20];
    for i in 0..24 {
        fs.write(f, i << 20, &mib).unwrap();
    }
    fs.commit().unwrap();
    let mut end = 0;
    for _ in 0..4 {
        for len in [1 << 20, BLOCK] {
            while fs.write(g, end, &mib[..len]).is_ok() {
                end += len as u64;
            }
        }
        fs.commit().unwrap();
    }
    let uuid = fs.uuid();
    drop(fs);

    let (mut server, addr) = start(&img, &[]);
    let mut c = NfsClient::connect(&addr);
    let begin = Instant::now();
    let mut refused = 0;
    loop {
        let mut ops = Ops::new();
        ops.putfh(&uuid, f);
        ops.setattr(&[(FATTR4_SIZE, av_u64(0))]);
        match c.call(b"truncate", ops).0 {
            0 => break,
            status => assert_eq!(status, NFS4ERR_NOSPC),
        }
        refused += 1;
        assert!(begin.elapsed() < Duration::from_secs(60), "{refused} tries");
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(refused > 0, "the disk was not full");
    assert!(server.0.try_wait().unwrap().is_none(), "the server stopped");
    drop(server);
    Fs::open(&img).unwrap().check().unwrap();
    let _ = std::fs::remove_file(&img);
    let _ = std::fs::remove_file(img.with_extension("img.lock"));
}
