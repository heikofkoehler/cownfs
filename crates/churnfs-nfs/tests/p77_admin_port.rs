//! The admin port: where it listens, who may POST, and that a connection
//! which sends nothing does not hold up the others.

#[path = "common/mod.rs"]
mod common;

use common::*;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use churnfs_nfs::server::{serve_metrics_until, Shared};

/// An admin port served in this process, with a /move handler that counts
/// its calls.
struct Admin {
    port: u16,
    calls: Arc<AtomicU32>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    _srv: TestServer,
}

impl Admin {
    fn start(host: &str, setup: impl FnOnce(&mut Shared)) -> Admin {
        let srv = spawn_concurrent_server(256);
        let calls = Arc::new(AtomicU32::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let mut shared = Shared::clone(&srv.shared);
        let count = Arc::clone(&calls);
        shared.admin_move = Some(Arc::new(move |vol: &str, to: &str| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(format!("{vol} to {to}"))
        }));
        setup(&mut shared);
        let port = free_port();
        let (addr, stop2) = (format!("{host}:{port}"), Arc::clone(&stop));
        let thread = std::thread::spawn(move || {
            serve_metrics_until(&addr, &shared, &stop2).expect("serve the admin port");
        });
        Admin {
            port,
            calls,
            stop,
            thread: Some(thread),
            _srv: srv,
        }
    }

    fn calls(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Drop for Admin {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.thread.take().unwrap().join();
    }
}

fn connect(port: u16) -> TcpStream {
    let start = Instant::now();
    loop {
        match TcpStream::connect(("127.0.0.1", port)) {
            Ok(s) => return s,
            Err(e) if start.elapsed() > Duration::from_secs(10) => panic!("port {port}: {e}"),
            Err(_) => std::thread::sleep(Duration::from_millis(20)),
        }
    }
}

/// Send `method path` with extra `headers` (each ending in CRLF); returns
/// the whole answer.
fn request(port: u16, method_path: &str, headers: &str) -> String {
    let mut s = connect(port);
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.write_all(format!("{method_path} HTTP/1.1\r\nHost: x\r\n{headers}\r\n").as_bytes())
        .unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    out
}

#[track_caller]
fn assert_status(reply: &str, status: u32) {
    assert!(
        reply.starts_with(&format!("HTTP/1.1 {status} ")),
        "want {status}: {reply}"
    );
}

/// Wait up to `limit` for the server to close `s` without an answer.
/// Every second, `each` may send something.
fn closed_within(mut s: TcpStream, limit: Duration, each: impl Fn(&mut TcpStream)) -> bool {
    use std::io::ErrorKind::{TimedOut, WouldBlock};
    let start = Instant::now();
    s.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    while start.elapsed() < limit {
        each(&mut s);
        match s.read(&mut [0u8; 64]) {
            Ok(0) => return true,
            Ok(_) => panic!("got an answer"),
            Err(e) if matches!(e.kind(), TimedOut | WouldBlock) => {}
            Err(_) => return true, // reset
        }
    }
    false
}

const MOVE: &str = "POST /move?volume=v&to=n";

#[test]
fn post_is_refused_on_a_public_address() {
    let admin = Admin::start("0.0.0.0", |_| {});
    assert_status(&request(admin.port, MOVE, ""), 403);
    assert_eq!(admin.calls(), 0);
    assert_status(&request(admin.port, "GET /healthz", ""), 200);
}

#[test]
fn post_works_on_loopback() {
    let admin = Admin::start("127.0.0.1", |_| {});
    let reply = request(admin.port, MOVE, "");
    assert_status(&reply, 200);
    assert!(reply.ends_with("v to n\n"), "{reply}");
    assert_eq!(admin.calls(), 1);
}

/// The calls for snapshots need what /move needs, and a volume in a bucket.
#[test]
fn an_image_has_no_snapshots_by_a_call() {
    const LIST: &str = "POST /snapshot/list";
    let admin = Admin::start("0.0.0.0", |_| {});
    assert_status(&request(admin.port, LIST, ""), 403);
    let admin = Admin::start("127.0.0.1", |_| {});
    for (call, status) in [
        (LIST, 409),
        ("POST /snapshot/delete?snapshot=1", 409),
        ("POST /snapshot/list?volume=name", 404),
        ("POST /snapshot/list?x=1", 400),
        ("POST /snapshot/list?after=\u{fc}", 400),
        ("GET /snapshot/list", 404),
    ] {
        assert_status(&request(admin.port, call, ""), status);
    }
}

#[test]
fn idle_connections_do_not_block_others() {
    let admin = Admin::start("127.0.0.1", |_| {});
    let idle = connect(admin.port);
    std::thread::sleep(Duration::from_millis(100));

    let mut s = connect(admin.port);
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    s.write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
        .unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    assert_status(&out, 200);

    let slow = connect(admin.port);
    let limit = Duration::from_secs(8);
    std::thread::scope(|scope| {
        let idle = scope.spawn(|| closed_within(idle, limit, |_| {}));
        let slow = scope.spawn(|| {
            closed_within(slow, limit, |s| {
                let _ = s.write_all(b"G");
            })
        });
        assert!(idle.join().unwrap(), "idle connection still open");
        assert!(slow.join().unwrap(), "slow connection still open");
    });
}

#[test]
fn connections_and_requests_are_limited() {
    let admin = Admin::start("127.0.0.1", |_| {});
    let idle: Vec<_> = (0..64).map(|_| connect(admin.port)).collect();
    let quick = Duration::from_secs(2);
    assert!(closed_within(connect(admin.port), quick, |_| {}));
    drop(idle);

    // The slots are free again once the server saw them close.
    let start = Instant::now();
    while !request(admin.port, "GET /healthz", "").starts_with("HTTP/1.1 200 ") {
        assert!(start.elapsed() < quick, "slots are not freed");
        std::thread::sleep(Duration::from_millis(20));
    }

    let mut big = connect(admin.port);
    big.write_all(&[b'x'; 8192]).unwrap();
    assert!(closed_within(big, quick, |_| {}));
}

mod token {
    use super::*;

    #[test]
    fn post_needs_the_token_if_there_is_one() {
        for host in ["127.0.0.1", "0.0.0.0"] {
            let admin = Admin::start(host, |s| s.admin_token = Some("s3cret".into()));
            for bad in [
                "",
                "Authorization: Bearer wrong!\r\n",
                "Authorization: Bearer s3cre\r\n",
                "Authorization: Bearer s3cret2\r\n",
                "Authorization: Bearer\r\n",
                "Authorization: Basic s3cret\r\n",
                "X-Authorization: Bearer s3cret\r\n",
                "Authorization: Bearer no\r\nAuthorization: Bearer s3cret\r\n",
            ] {
                let reply = request(admin.port, MOVE, bad);
                assert_status(&reply, 401);
                assert!(reply.contains("\r\nWWW-Authenticate: Bearer\r\n"));
            }
            // In the body it does not count.
            assert_status(
                &request(admin.port, MOVE, "\r\nAuthorization: Bearer s3cret\r\n"),
                401,
            );
            assert_eq!(admin.calls(), 0);

            let good = "Authorization: Bearer s3cret\r\n";
            assert_status(&request(admin.port, MOVE, good), 200);
            assert_status(
                &request(admin.port, MOVE, "authorization: bearer s3cret\r\n"),
                200,
            );
            assert_eq!(admin.calls(), 2);
            assert_status(&request(admin.port, "POST /nothing", good), 404);
            assert_status(&request(admin.port, "GET /metrics", ""), 200);
        }
    }

    #[test]
    fn the_token_may_come_in_a_later_segment() {
        let admin = Admin::start("127.0.0.1", |s| s.admin_token = Some("s3cret".into()));
        let mut s = connect(admin.port);
        s.write_all(format!("{MOVE} HTTP/1.1\r\n").as_bytes())
            .unwrap();
        std::thread::sleep(Duration::from_millis(300));
        s.write_all(b"Authorization: Bearer s3cret\r\n\r\n")
            .unwrap();
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        assert_status(&out, 200);
        assert_eq!(admin.calls(), 1);
    }
}

// -- the server program ----------------------------------------------------

/// A temporary file that is removed at the end.
struct Temp(PathBuf);

impl Temp {
    fn new(name: &str) -> Temp {
        let name = format!("p77-{}-{name}", std::process::id());
        Temp(std::env::temp_dir().join(name))
    }

    fn with(name: &str, content: &str) -> Temp {
        let t = Temp::new(name);
        std::fs::write(&t.0, content).unwrap();
        t
    }

    fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// churnfs-server on a fresh image, serving NFS on 0.0.0.0:`port`.
struct Server {
    port: u16,
    child: Child,
    stderr: mpsc::Receiver<String>,
    _img: Temp,
}

impl Server {
    fn start(name: &str, args: &[&str]) -> Server {
        let img = Temp::new(name);
        let _ = std::fs::remove_file(&img.0);
        let mut fs = churnfs_core::engine::Fs::format(&img.0, 1024).expect("format");
        fs.commit().expect("commit");
        common::close_image(fs, &img.0);
        let port = free_port();
        let mut child = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
            .args(args)
            .args([img.path(), &format!("0.0.0.0:{port}")])
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn churnfs-server");
        let lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let (tx, stderr) = mpsc::channel();
        std::thread::spawn(move || lines.map_while(Result::ok).for_each(|l| drop(tx.send(l))));
        Server {
            port,
            child,
            stderr,
            _img: img,
        }
    }

    /// The first line on stderr that contains `text`.
    fn wait_line(&self, text: &str) -> String {
        let mut seen = Vec::new();
        loop {
            match self.stderr.recv_timeout(Duration::from_secs(20)) {
                Ok(line) if line.contains(text) => return line,
                Ok(line) => seen.push(line),
                Err(e) => panic!("no '{text}' on stderr ({e}): {seen:?}"),
            }
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn default_address_is_loopback() {
    let srv = Server::start("default.img", &[]);
    let admin = srv.port + 1000;
    assert_eq!(
        srv.wait_line("metrics on"),
        format!("metrics on http://127.0.0.1:{admin}/metrics")
    );
    assert_status(&request(admin, "GET /healthz", ""), 200);
}

#[test]
fn failed_admin_bind_is_reported() {
    let port = free_port();
    let _held = TcpListener::bind(("127.0.0.1", port)).unwrap();
    let addr = format!("127.0.0.1:{port}");
    let srv = Server::start("bind.img", &["--admin-addr", &addr]);
    srv.wait_line(&format!("admin port {addr}: "));
    connect(srv.port); // NFS is served all the same
}

#[test]
fn token_file_is_used() {
    let token = Temp::with("token", "  s3cret\n");
    let srv = Server::start("token.img", &["--admin-token-file", token.path()]);
    srv.wait_line("metrics on");
    let admin = srv.port + 1000;
    let handoff = "POST /handoff?to=n";
    assert_status(&request(admin, handoff, ""), 401);
    // Past the check; an image file has no handoff.
    let good = "Authorization: Bearer s3cret\r\n";
    assert_status(&request(admin, handoff, good), 404);
}

#[test]
fn bad_token_file_stops_the_start() {
    let empty = Temp::with("empty", " \n");
    let spaces = Temp::with("spaces", "s3cret word\n");
    let missing = Temp::new("missing");
    let img = "/nonexistent/cow.img";
    let cases: [&[&str]; 4] = [
        &[img, "--admin-token-file"],
        &["--admin-token-file", missing.path(), img],
        &["--admin-token-file", empty.path(), img],
        &["--admin-token-file", spaces.path(), img],
    ];
    for args in cases {
        let out = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
            .args(args)
            .output()
            .expect("spawn churnfs-server");
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {err}");
        assert!(
            err.contains("error: --admin-token-file: "),
            "{args:?}: {err}"
        );
        assert!(!err.contains("s3cret"), "token shown: {err}");
    }
}
