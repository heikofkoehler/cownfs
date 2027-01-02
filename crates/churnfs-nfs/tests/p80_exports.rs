//! P80: `--export` rules (PS-04): who may connect, who may only read, and
//! whose root is not root. Status codes are the literal numbers of
//! RFC 7530 §13.1.

#[path = "common/mod.rs"]
mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::JoinHandle;
use std::time::Duration;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::exports::ExportRule;
use churnfs_nfs::nfs4::*;
use churnfs_nfs::rpc;
use churnfs_nfs::server::{serve_concurrent_until, serve_listener_until, Shared};
use churnfs_nfs::xdr::Writer;
use common::{
    av_string, av_u32, establish_client, free_port, spawn_concurrent_server, NfsClient, Ops, Reply,
    TestServer,
};

const OK: u32 = 0;
const PERM: u32 = 1;
const ACCESS: u32 = 13;
const ROFS: u32 = 30;
const DQUOT: u32 = 69;
const NOBODY: u32 = 65534;

/// A second NFS port of `srv`, under export rules. Drop its clients first.
/// The first `concurrent` one that is dropped stops `srv` and all its ports.
struct Port {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Port {
    fn new(srv: &TestServer, rules: &[&str]) -> Port {
        Port::on(listen("127.0.0.1").unwrap(), srv, rules, true)
    }

    /// `concurrent`: the server with one thread per connection, or the one
    /// that serves one connection at a time.
    fn on(listener: TcpListener, srv: &TestServer, rules: &[&str], concurrent: bool) -> Port {
        let addr = SocketAddr::from(([127, 0, 0, 1], listener.local_addr().unwrap().port()));
        let mut shared = Shared::clone(&srv.shared);
        shared.exports = Arc::new(
            rules
                .iter()
                .map(|r| ExportRule::parse(r).unwrap())
                .collect(),
        );
        // For LAYOUTGET; nothing connects to it.
        shared.ds_addr = Some("127.0.0.1:1".into());
        let stop = Arc::new(AtomicBool::new(false));
        let stop2 = Arc::clone(&stop);
        let thread = std::thread::spawn(move || {
            if concurrent {
                serve_concurrent_until(listener, shared, stop2).unwrap();
            } else {
                serve_listener_until(listener, &shared, &stop2).unwrap();
            }
        });
        Port {
            addr,
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for Port {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.thread.take().unwrap().join();
    }
}

fn listen(host: &str) -> std::io::Result<TcpListener> {
    let bind = || TcpListener::bind((host, free_port()));
    bind().or_else(|_| bind())
}

/// Whether the server answers a NULL call. False: it closed the connection.
fn answers(addr: SocketAddr) -> bool {
    let mut w = Writer::new();
    // xid, CALL, RPC version, program, version, NULL, no credentials
    for v in [1, 0, 2, rpc::NFS_PROGRAM, rpc::NFS_VERSION, 0, 0, 0, 0, 0] {
        w.u32(v);
    }
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    // The server may have closed the connection already.
    let _ = s.write_all(&rpc::frame_record(&w.into_bytes()));
    match s.read(&mut [0; 64]) {
        Ok(n) => n > 0,
        Err(e) => {
            use std::io::ErrorKind::{TimedOut, WouldBlock};
            assert!(!matches!(e.kind(), TimedOut | WouldBlock), "left open");
            false
        }
    }
}

/// A file made in the engine, past all checks.
fn file(srv: &TestServer, name: &str, mode: u32, uid: u32, gid: u32) -> u64 {
    let slot = srv.shared.slot();
    let mut fs = slot.fs.write().unwrap();
    let ino = fs
        .create(ROOT_INO, name.as_bytes(), mode, uid, gid)
        .unwrap();
    fs.write(ino, 0, b"data").unwrap();
    ino
}

fn owner(srv: &TestServer, ino: u64) -> (u32, u32) {
    let inode = srv.shared.slot().fs.read().unwrap().getattr(ino).unwrap();
    (inode.uid, inode.gid)
}

/// PUTFH, SAVEFH and `op`: the status, and the last reply.
fn call(c: &mut NfsClient, srv: &TestServer, ino: u64, op: impl FnOnce(&mut Ops)) -> (u32, Reply) {
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ino);
    ops.savefh();
    op(&mut ops);
    let (status, mut res) = c.call(b"p80", ops);
    assert!(res.len() > 2, "{res:?}");
    (status, res.pop().unwrap())
}

#[test]
fn only_listed_addresses_may_connect() {
    for concurrent in [true, false] {
        let srv = spawn_concurrent_server(1024);
        let port = |rules: &[&str]| Port::on(listen("127.0.0.1").unwrap(), &srv, rules, concurrent);
        let others = port(&["10.0.0.0/8", "::/0"]);
        for _ in 0..3 {
            assert!(!answers(others.addr), "concurrent: {concurrent}");
        }
        let listed = port(&["10.0.0.0/8", "127.0.0.1/32"]);
        assert!(answers(listed.addr));
        let all = port(&[]);
        assert!(answers(all.addr));
    }
}

/// On an IPv6 listener an IPv4 client shows up as ::ffff:127.0.0.1.
#[test]
fn ipv4_clients_of_an_ipv6_listener_match_ipv4_rules() {
    let srv = spawn_concurrent_server(1024);
    for (rule, admitted) in [("127.0.0.1/32", true), ("::/0", false)] {
        let listener = match listen("::") {
            Ok(l) => l,
            Err(e) => return eprintln!("skipped, no IPv6 here: {e}"),
        };
        let port = Port::on(listener, &srv, &[rule], true);
        assert_eq!(answers(port.addr), admitted, "{rule}");
    }
}

/// Every operation that changes something or prepares a change, and COMMIT.
fn changes(id: u64) -> Vec<(&'static str, u64, Box<dyn FnOnce(&mut Ops)>)> {
    let nocreate = move |o: &mut Ops, owner: &[u8], flags| o.open_nocreate(id, owner, flags, b"f");
    let file = 0; // stands for the file's inode
    vec![
        ("CREATE", ROOT_INO, Box::new(|o| o.create_dir(b"d", 0o755))),
        ("WRITE", file, Box::new(|o| o.write(0, FILE_SYNC4, b"DATA"))),
        (
            "SETATTR",
            file,
            Box::new(|o| o.setattr(&[(FATTR4_MODE, av_u32(0o600))])),
        ),
        ("COMMIT", file, Box::new(|o| o.commit())),
        (
            "OPEN create",
            ROOT_INO,
            Box::new(move |o| o.open_create(id, b"o1", 1, b"new", 0o644)),
        ),
        (
            "OPEN write",
            ROOT_INO,
            Box::new(move |o| nocreate(o, b"o2", 2)),
        ),
        (
            "OPEN deny read",
            ROOT_INO,
            Box::new(move |o| nocreate(o, b"o3", 1 | 1 << 4)),
        ),
        ("LINK", file, Box::new(|o| link_into_root(o, b"l"))),
        ("RENAME", ROOT_INO, Box::new(|o| o.rename(b"f", b"g"))),
        ("REMOVE", ROOT_INO, Box::new(|o| o.remove(b"g"))),
    ]
}

/// LINK the saved file into the root directory.
fn link_into_root(o: &mut Ops, name: &[u8]) {
    o.putrootfh();
    o.link(name);
}

fn session(c: &mut NfsClient) -> [u8; 16] {
    let mut ops = Ops::new();
    ops.exchange_id(&[0x42; 8], b"p80");
    let id = match c.check_ok(b"exchange_id", ops)[0] {
        Reply::ClientId(id) => id,
        ref r => panic!("{r:?}"),
    };
    let mut ops = Ops::new();
    ops.create_session(id, 1, 8);
    match c.check_ok(b"create_session", ops)[0] {
        Reply::Session(sid) => sid,
        ref r => panic!("{r:?}"),
    }
}

#[test]
fn a_read_only_client_reads_and_changes_nothing() {
    let (ro, rw) = ("127.0.0.1/32:ro", "127.0.0.0/8:rw");
    // The first match wins.
    for (rules, want) in [([ro, rw], ROFS), ([rw, ro], OK)] {
        let srv = spawn_concurrent_server(1024);
        let f = file(&srv, "f", 0o644, 0, 0);
        let port = Port::new(&srv, &rules);
        let mut c = NfsClient::connect(&port.addr);
        let id = establish_client(&mut c, b"p80");
        let writable = want == OK;

        let (_, reply) = call(&mut c, &srv, f, |o| o.access(0x3f));
        let Reply::Access { granted, .. } = reply else {
            panic!("{reply:?}");
        };
        let write_bits = ACCESS4_MODIFY | ACCESS4_EXTEND;
        assert_eq!(granted & write_bits, if writable { write_bits } else { 0 });
        assert_ne!(granted & ACCESS4_READ, 0);

        assert_eq!(call(&mut c, &srv, ROOT_INO, |o| o.lookup(b"f")).0, OK);
        assert_eq!(c.readdir_all(&srv.uuid, ROOT_INO, 4096, &[]).len(), 1);
        let open = call(&mut c, &srv, ROOT_INO, |o| {
            o.open_nocreate(id, b"reader", 1, b"f")
        });
        assert_eq!(open.0, OK);
        assert_eq!(c.read_all(&srv.uuid, f, 4), b"data");

        let sid = session(&mut c);
        let mut ops = Ops::new();
        ops.sequence(&sid, 1, 0, true);
        ops.putfh(&srv.uuid, f);
        ops.layoutget(0, 4096);
        assert_eq!(c.call(b"layoutget", ops).0, want, "LAYOUTGET");

        // The reader above would be in the way of "deny read".
        let Reply::Open { stateid } = open.1 else {
            panic!("{open:?}");
        };
        assert_eq!(call(&mut c, &srv, f, |o| o.close(2, &stateid)).0, OK);
        for (name, ino, op) in changes(id) {
            let ino = if ino == 0 { f } else { ino };
            assert_eq!(call(&mut c, &srv, ino, op).0, want, "{name} {rules:?}");
        }
        if !writable {
            // A reclaim for writing is no way around it.
            let reclaim = |o: &mut Ops| o.open_reclaim(id, b"o4", 3);
            assert_eq!(call(&mut c, &srv, f, reclaim).0, ROFS);
            assert_eq!(
                srv.shared.slot().fs.read().unwrap().read(f, 0, 9).unwrap(),
                b"data"
            );
            assert_eq!(c.readdir_all(&srv.uuid, ROOT_INO, 4096, &[]).len(), 1);
        }
    }
}

#[test]
fn squashed_root_is_nobody() {
    for (n, squash) in [(0, true), (1, false)] {
        let srv = spawn_concurrent_server(1024);
        srv.shared
            .slot()
            .fs
            .write()
            .unwrap()
            .set_quota(NOBODY, 10)
            .unwrap();
        let secret = file(&srv, "secret", 0o600, 0, 0);
        let group = file(&srv, "group", 0o640, 0, 0);
        let user = file(&srv, "user", 0o640, 1000, 3000);

        let rule = ["127.0.0.1/32,no_root_squash", "127.0.0.1/32,root_squash"][squash as usize];
        let port = Port::new(&srv, &[rule]);
        let mut c = NfsClient::connect(&port.addr);
        let id = establish_client(&mut c, b"p80");
        let refused = if squash { ACCESS } else { OK };
        let mut read = |cred: (u32, u32, &[u32]), ino| {
            c.set_cred(cred.0, cred.1, cred.2);
            call(&mut c, &srv, ino, |o| o.read(0, 10)).0
        };
        assert_eq!(read((0, 0, &[0]), secret), refused, "{rule}");
        // Group 0 is root's too, wherever it stands.
        assert_eq!(read((1000, 1000, &[5, 0]), group), refused, "{rule}");
        assert_eq!(read((1000, 0, &[]), group), refused, "{rule}");
        // Other ids stay what they are.
        assert_eq!(read((1000, 1000, &[]), user), OK, "{rule}");
        assert_eq!(read((1001, 1001, &[3000]), user), OK, "{rule}");
        assert_eq!(read((1001, 1001, &[]), user), ACCESS, "{rule}");

        c.set_cred(0, 0, &[0]);
        let name = format!("new{n}");
        let ino = common::create_file(&mut c, &srv.uuid, id, ROOT_INO, name.as_bytes(), 0o644);
        let (_, dir) = call(&mut c, &srv, ROOT_INO, |o| {
            o.create_dir(format!("dir{n}").as_bytes(), 0o755);
            o.getfh();
        });
        let Reply::Fh(dir) = dir else {
            panic!("{dir:?}");
        };
        let owned = if squash { (NOBODY, NOBODY) } else { (0, 0) };
        assert_eq!(owner(&srv, ino), owned, "{rule}");
        assert_eq!(owner(&srv, dir.inode), owned, "{rule}");
        // The quota is nobody's.
        let status = call(&mut c, &srv, ino, |o| {
            o.write(0, FILE_SYNC4, &[1; 50 * 4096])
        })
        .0;
        assert_eq!(status, if squash { DQUOT } else { OK }, "{rule}");
        // Only a real root may give its file away.
        let status = call(&mut c, &srv, ino, |o| {
            o.setattr(&[(FATTR4_OWNER, av_string(b"1000"))])
        })
        .0;
        assert_eq!(status, if squash { PERM } else { OK }, "{rule}");
    }
}

// -- the server program ----------------------------------------------------

/// churnfs-server on a fresh image.
struct Server {
    addr: SocketAddr,
    uuid: [u8; 16],
    child: Child,
    stderr: mpsc::Receiver<String>,
    img: PathBuf,
}

impl Server {
    fn start(name: &str, host: &str, rules: &[&str]) -> Server {
        let img = std::env::temp_dir().join(format!("p80-{}-{name}.img", std::process::id()));
        let _ = std::fs::remove_file(&img);
        let mut fs = Fs::format(&img, 1024).expect("format");
        fs.commit().expect("commit");
        let uuid = common::close_image(fs, &img);
        let port = free_port();
        let mut child = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
            .args(["--grace-period-secs", "0"])
            .args(rules.iter().flat_map(|r| ["--export", r]))
            .args([img.to_str().unwrap(), &format!("{host}:{port}")])
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn churnfs-server");
        let lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let (tx, stderr) = mpsc::channel();
        std::thread::spawn(move || lines.map_while(Result::ok).for_each(|l| drop(tx.send(l))));
        let srv = Server {
            addr: SocketAddr::from(([127, 0, 0, 1], port)),
            uuid,
            child,
            stderr,
            img,
        };
        let up = (0..500).any(|_| {
            std::thread::sleep(Duration::from_millis(20));
            TcpStream::connect(srv.addr).is_ok()
        });
        assert!(up, "{name}: the server does not listen");
        srv
    }

    /// Stop the server and return what it wrote to stderr.
    fn stop(mut self) -> String {
        let _ = self.child.kill();
        self.stderr.iter().collect::<Vec<_>>().join("\n")
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.img);
    }
}

#[test]
fn a_bad_rule_stops_the_start() {
    let img = "/nonexistent/cow.img";
    for (args, why) in [
        (vec![img, "--export"], "needs a value"),
        (vec!["--export", "10.0.0.5", img], "no prefix length"),
        (vec!["--export", "10.0.0.5/24", img], "bits set"),
        (
            vec!["--export", "10.0.0.5/32", "--export", "10.0.0.0/8:rx", img],
            "':rx' is not",
        ),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
            .args(&args)
            .output()
            .expect("spawn churnfs-server");
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {err}");
        assert!(err.contains("error: --export: "), "{args:?}: {err}");
        assert!(err.contains(why), "{args:?}: {err}");
    }
}

#[test]
fn the_start_says_who_may_connect() {
    // An answer means that the start-up lines are out.
    let start = |name, host, rules: &[&str]| {
        let srv = Server::start(name, host, rules);
        assert!(answers(srv.addr));
        srv.stop()
    };
    let err = start("open", "0.0.0.0", &[]);
    assert!(err.contains("warning: no --export"), "{err}");
    let err = start("local", "127.0.0.1", &[]);
    assert!(!err.contains("warning"), "{err}");
    let err = start("squash", "0.0.0.0", &["0.0.0.0/0:rw,root_squash"]);
    assert!(err.contains("export: 0.0.0.0/0:rw,root_squash"), "{err}");
    assert!(!err.contains("warning"), "{err}");
    let err = start("root", "0.0.0.0", &["0.0.0.0/0"]);
    assert!(err.contains("warning: client root is root for"), "{err}");
}

#[test]
fn the_rules_reach_the_connections() {
    for (name, rules, want) in [
        ("ro", ["127.0.0.1/32:ro", "127.0.0.0/8"], ROFS),
        ("rw", ["127.0.0.0/8", "127.0.0.1/32:ro"], OK),
    ] {
        let srv = Server::start(name, "127.0.0.1", &rules);
        let mut c = NfsClient::connect(&srv.addr);
        let mut ops = Ops::new();
        ops.putfh(&srv.uuid, ROOT_INO);
        ops.create_dir(b"d", 0o755);
        assert_eq!(c.call(b"p80", ops).0, want, "{rules:?}");
    }

    let srv = Server::start("refused", "127.0.0.1", &["10.0.0.0/8"]);
    assert!(!answers(srv.addr));
    let err = srv.stop();
    assert!(err.contains("no export rule for this client"), "{err}");
    assert!(err.contains("\"client\":\"127.0.0.1\""), "{err}");
}
