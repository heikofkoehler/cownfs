//! P89: a server that stops is quick about it, and what it confirmed is
//! stored (docs/architecture.md, "Stopping a server").

#[path = "common/mod.rs"]
mod common;

use std::collections::HashSet;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_core::volume::INODE_STEP;
use churnfs_nfs::cluster::{placeholder_fs, ClusterAgent, ClusterConfig};
use churnfs_nfs::nfs4::{FILE_SYNC4, NFS4_OK};
use churnfs_nfs::rpc;
use churnfs_nfs::server::{serve_concurrent_until, ConnStats, ServerError, Shared, PARKED};
use churnfs_nfs::xdr::Writer;
use churnfs_object::namespace::NamespaceLog;
use churnfs_object::{
    create_volume, open_volume_read_only, Bucket, BucketOp, CreateError, FaultBucket, GcPolicy,
    LivenessPolicy, Manifest, MemObjectStore, VolumeKeys,
};
use common::{NfsClient, Ops};

/// Far less than the 30 s that a connection may take to end.
const SOON: Duration = Duration::from_secs(5);

/// A server that the test stops, and then sees how that went.
struct Server {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: JoinHandle<Result<(), ServerError>>,
}

impl Server {
    fn start(shared: Shared) -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let s = Arc::clone(&stop);
        let thread = std::thread::spawn(move || serve_concurrent_until(listener, shared, s));
        Server { addr, stop, thread }
    }

    /// Wait until the server has stopped.
    fn end(self) -> Result<(), ServerError> {
        self.thread.join().expect("the server panicked")
    }
}

// -- connections -------------------------------------------------------------

struct Kill(Child);

impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A server process of an image that answers.
fn serve_image(img: &Path) -> (Kill, SocketAddr) {
    let addr: SocketAddr = format!("127.0.0.1:{}", common::free_port())
        .parse()
        .unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
        .args(["--grace-period-secs", "0"])
        .arg(img)
        .arg(addr.to_string())
        .spawn()
        .unwrap();
    let server = Kill(child);
    let begin = Instant::now();
    while TcpStream::connect(addr).is_err() {
        assert!(begin.elapsed() < Duration::from_secs(20), "no server");
        std::thread::sleep(Duration::from_millis(50));
    }
    (server, addr)
}

/// Ask the process to stop, and wait until it has.
fn end_process(mut server: Kill) {
    let begin = Instant::now();
    let pid = server.0.id().to_string();
    let _ = Command::new("kill").args(["-TERM", &pid]).status();
    let status = loop {
        if let Some(s) = server.0.try_wait().unwrap() {
            break s;
        }
        assert!(begin.elapsed() < SOON, "the server still runs");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(status.code(), Some(0));
}

/// A server that is killed may have given out handles of files that it never
/// stored. After a clean stop the numbers go on without a gap.
#[test]
fn an_image_skips_file_numbers_after_a_kill() {
    let img = std::env::temp_dir().join(format!("p89-numbers-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);
    drop(Fs::format(&img, 4096).unwrap());
    let next = |name: &[u8]| {
        let mut fs = Fs::open(&img).unwrap();
        let ino = fs.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
        fs.commit().unwrap();
        ino
    };
    let first = next(b"a");
    let (server, _) = serve_image(&img);
    end_process(server);
    assert_eq!(next(b"b"), first + 1);
    let (server, _) = serve_image(&img);
    drop(server); // it is killed
    assert_eq!(next(b"c"), first + 2 + INODE_STEP);
    let _ = std::fs::remove_file(&img);
}

/// Clients that have mounted a volume and do nothing, or that sent half of a
/// request, do not delay the end of the process.
#[test]
fn an_idle_client_does_not_delay_the_stop() {
    let img = std::env::temp_dir().join(format!("p89-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);
    drop(Fs::format(&img, 4096).unwrap());
    let (server, addr) = serve_image(&img);
    let mut idle: Vec<_> = (0..3).map(|_| NfsClient::connect(&addr)).collect();
    idle.iter_mut().for_each(|c| c.rpc_null());
    let mut half = TcpStream::connect(addr).unwrap();
    half.write_all(&[0x80, 0, 0, 100, 1, 2, 3]).unwrap();

    end_process(server);
    drop(idle);
    let _ = std::fs::remove_file(&img);
}

/// The bytes of a COMPOUND call.
fn call(xid: u32, ops: Ops) -> Vec<u8> {
    let mut w = Writer::new();
    for v in [
        xid,
        0,
        2,
        rpc::NFS_PROGRAM,
        rpc::NFS_VERSION,
        rpc::PROC_COMPOUND,
    ] {
        w.u32(v);
    }
    let mut cred = Writer::new();
    cred.u32(0);
    cred.string(b"test");
    [0, 0, 0].iter().for_each(|&v| cred.u32(v)); // root, no groups
    w.u32(1); // AUTH_SYS
    w.opaque(&cred.into_bytes());
    w.u32(0);
    w.u32(0);
    w.string(b"");
    w.u32(0);
    w.raw(&ops.finish());
    rpc::frame_record(&w.into_bytes())
}

/// What a client was told.
#[derive(Default)]
struct Told {
    /// Directories that were made and never removed.
    there: Vec<String>,
    /// Directories that were removed.
    gone: Vec<String>,
    /// The numbers written to the file of this client, each at its place.
    written: Vec<u64>,
}

/// Wait until the server has taken `n` connections. One that it has not taken
/// when it stops is reset, which is no loss: it has run no request of it.
fn wait_connected(connections: &ConnStats, n: usize) {
    let begin = Instant::now();
    while connections.active() < n {
        assert!(begin.elapsed() < 4 * SOON, "no connection");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Send request after request, many in one piece, until the server closes the
/// connection. It must do that between two replies, and without a reset.
fn stream_requests(addr: SocketAddr, uuid: [u8; 16], file: u64, w: usize) -> Told {
    const BATCH: u64 = 32;
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let mut told = Told::default();
    let mut buf = Vec::new();
    for batch in 0.. {
        let mut out = Vec::new();
        for n in batch * BATCH..(batch + 1) * BATCH {
            let mut ops = Ops::new();
            match n % 4 {
                0 | 1 => {
                    ops.putfh(&uuid, ROOT_INO);
                    ops.create_dir(format!("d{w}-{n}").as_bytes(), 0o755);
                }
                2 => {
                    ops.putfh(&uuid, ROOT_INO);
                    ops.remove(format!("d{w}-{}", n - 1).as_bytes());
                }
                _ => {
                    ops.putfh(&uuid, file);
                    let stable = if n % 32 == 31 { FILE_SYNC4 } else { 0 };
                    ops.write(n * 8, stable, &n.to_be_bytes());
                }
            }
            out.extend(call(n as u32, ops));
        }
        s.write_all(&out).expect("the server closed too early");
        // In any order.
        let mut open: HashSet<u64> = (batch * BATCH..(batch + 1) * BATCH).collect();
        while !open.is_empty() {
            let size = |b: &[u8]| {
                let head = b.get(..4)?.try_into().unwrap();
                Some(4 + (u32::from_be_bytes(head) & 0x7fff_ffff) as usize)
            };
            while size(&buf).is_none_or(|len| buf.len() < len) {
                let mut part = [0; 65536];
                let got = s.read(&mut part).expect("the last replies are lost");
                if got == 0 {
                    assert!(buf.is_empty(), "half a reply");
                    return told;
                }
                buf.extend_from_slice(&part[..got]);
            }
            let reply: Vec<u8> = buf.drain(..size(&buf).unwrap()).collect();
            let word = |at: usize| u32::from_be_bytes(reply[at..at + 4].try_into().unwrap());
            let n = u64::from(word(4));
            assert!(open.remove(&n), "a reply to nothing: {n}");
            // Behind xid, type, status, verifier (2 words) and accept status.
            if word(28) != NFS4_OK {
                continue;
            }
            match n % 4 {
                0 => told.there.push(format!("d{w}-{n}")),
                1 => {}
                2 => told.gone.push(format!("d{w}-{}", n - 1)),
                // An UNSTABLE write is only a promise until a COMMIT.
                _ if n % 32 == 31 => told.written.push(n),
                _ => {}
            }
        }
    }
    unreachable!()
}

/// Clients send without a pause, several requests at a time, while the server
/// stops. It stops soon, and everything it confirmed is there afterwards.
#[test]
fn a_client_that_streams_through_the_stop() {
    let mut confirmed = 0;
    for round in 0..20u64 {
        let store = Arc::new(MemObjectStore::new());
        let (mut fs, sink) = create_volume(store.clone(), "r", "v", "n1", 1 << 18).unwrap();
        let uuid = fs.uuid();
        let mut file = |w| {
            let name = format!("f{w}");
            fs.create(ROOT_INO, name.as_bytes(), 0o666, 0, 0).unwrap()
        };
        let files: Vec<u64> = (0..4).map(&mut file).collect();
        let shared = Shared::new_volume(fs, sink);
        shared.set_txg_interval_ms(5);
        let connections = Arc::clone(&shared.connections);
        let server = Server::start(shared);
        let addr = server.addr;
        let clients: Vec<_> = files
            .iter()
            .enumerate()
            .map(|(w, &file)| std::thread::spawn(move || stream_requests(addr, uuid, file, w)))
            .collect();
        wait_connected(&connections, files.len());
        std::thread::sleep(Duration::from_millis(100 + round * 7));
        let begin = Instant::now();
        server.stop.store(true, SeqCst);
        server.end().unwrap();
        assert!(begin.elapsed() < SOON, "{:?}", begin.elapsed());
        assert_eq!(connections.active(), 0);

        let (fs, _) = open_volume_read_only(store, "r", "v", None).unwrap();
        fs.check().unwrap();
        for (c, file) in clients.into_iter().zip(files) {
            let told = c.join().unwrap();
            for (names, there) in [(&told.there, true), (&told.gone, false)] {
                for name in names {
                    let found = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
                    assert_eq!(found.is_some(), there, "round {round}: {name}");
                }
            }
            for n in &told.written {
                assert_eq!(fs.read(file, n * 8, 8).unwrap(), n.to_be_bytes());
            }
            confirmed += told.there.len() + told.gone.len() + told.written.len();
        }
    }
    assert!(confirmed > 1000, "only {confirmed} changes");
}

/// A write that waits for its commit when the stop begins gets its reply.
#[test]
fn a_write_that_waits_for_its_commit_is_answered() {
    let store = Arc::new(MemObjectStore::new());
    let net = Arc::new(FaultBucket::new(store.clone()));
    let (mut fs, sink) = create_volume(net.clone(), "r", "v", "n1", 1 << 18).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap();
    fs.commit().unwrap();
    let uuid = fs.uuid();
    let server = Server::start(Shared::new_volume(fs, sink));
    let mut c = NfsClient::connect(&server.addr);
    net.set_delay(BucketOp::PutCreate, Duration::from_millis(700));
    let mut ops = Ops::new();
    ops.putfh(&uuid, ino);
    ops.write(0, FILE_SYNC4, b"data");
    c.send_raw(b"write", 0, ops.finish());
    std::thread::sleep(Duration::from_millis(200));
    server.stop.store(true, SeqCst);
    let (status, _) = c.receive().expect("closed without a reply");
    assert_eq!(status, NFS4_OK);
    assert!(c.receive().is_none(), "the connection stays open");
    server.end().unwrap();
    let (fs, _) = open_volume_read_only(store, "r", "v", None).unwrap();
    assert_eq!(fs.read(ino, 0, 4).unwrap(), b"data");
}

/// Many requests of one connection wait for a commit when the stop begins. All
/// get their reply before the connection ends. If the commit never ends, none
/// does, and the server stops in time.
#[test]
fn replies_that_wait_are_sent_before_the_end() {
    for away in [false, true] {
        let store = Arc::new(MemObjectStore::new());
        let net = Arc::new(FaultBucket::new(store.clone()));
        let (mut fs, sink) = create_volume(net.clone(), "r", "v", "n1", 1 << 18).unwrap();
        let ino = fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap();
        fs.commit().unwrap();
        let uuid = fs.uuid();
        let mut shared = Shared::new_volume(fs, sink);
        shared.drain_limit = Duration::from_secs(if away { 1 } else { 30 });
        shared.last_commit_limit = Duration::from_secs(1);
        let connections = Arc::clone(&shared.connections);
        let server = Server::start(shared);
        net.set_delay(BucketOp::PutCreate, Duration::from_millis(700));
        net.set_down(away);
        let mut c = NfsClient::connect(&server.addr);
        for i in 0..20 {
            let mut ops = Ops::new();
            ops.putfh(&uuid, ino);
            ops.write(i * 8, FILE_SYNC4, &i.to_be_bytes());
            c.send_raw(b"write", 0, ops.finish());
        }
        let begin = Instant::now();
        while connections.waiting() < 20 {
            assert!(begin.elapsed() < SOON, "they do not wait");
            std::thread::sleep(Duration::from_millis(1));
        }
        let begin = Instant::now();
        server.stop.store(true, SeqCst);
        let mut replies = 0;
        while let Some((_, status, _)) = c.receive_any() {
            assert_eq!(status, NFS4_OK);
            replies += 1;
        }
        assert_eq!(replies, if away { 0 } else { 20 });
        assert_eq!(server.end().is_err(), away);
        assert!(begin.elapsed() < SOON, "{:?}", begin.elapsed());
        assert_eq!((connections.active(), connections.waiting()), (0, 0));
        if !away {
            let (fs, _) = open_volume_read_only(store, "r", "v", None).unwrap();
            for i in 0..20u64 {
                assert_eq!(fs.read(ino, i * 8, 8).unwrap(), i.to_be_bytes());
            }
        }
    }
}

/// The same request on two connections, and the first one still runs when the
/// stop begins. Both get the reply, or neither does if the store is away.
#[test]
fn a_repeated_request_does_not_delay_the_stop() {
    for away in [false, true] {
        let store = Arc::new(MemObjectStore::new());
        let net = Arc::new(FaultBucket::new(store.clone()));
        let (mut fs, sink) = create_volume(net.clone(), "r", "v", "n1", 1 << 18).unwrap();
        let ino = fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap();
        fs.commit().unwrap();
        let uuid = fs.uuid();
        let mut shared = Shared::new_volume(fs, sink);
        shared.drain_limit = Duration::from_secs(if away { 1 } else { 30 });
        shared.last_commit_limit = Duration::from_secs(1);
        let server = Server::start(shared);
        net.set_delay(BucketOp::PutCreate, Duration::from_millis(700));
        net.set_down(away);
        let mut ops = Ops::new();
        ops.putfh(&uuid, ino);
        ops.write(0, FILE_SYNC4, b"data");
        let call = call(1, ops);
        let mut both: Vec<_> = (0..2)
            .map(|_| {
                let mut s = TcpStream::connect(server.addr).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
                s.write_all(&call).unwrap();
                // The server must have read it before the stop.
                std::thread::sleep(Duration::from_millis(300));
                s
            })
            .collect();
        let begin = Instant::now();
        server.stop.store(true, SeqCst);
        assert_eq!(server.end().is_err(), away);
        assert!(begin.elapsed() < 3 * SOON, "{:?}", begin.elapsed());
        for s in &mut both {
            let mut got = Vec::new();
            s.read_to_end(&mut got).unwrap();
            assert_eq!(got.is_empty(), away, "{got:?}");
        }
        net.heal();
        let (fs, _) = open_volume_read_only(store, "r", "v", None).unwrap();
        assert_eq!(fs.read(ino, 0, 4).unwrap().starts_with(b"data"), !away);
    }
}

/// If no connection can be accepted any more, what was confirmed is stored
/// all the same, and the caller learns of the error.
#[test]
fn a_broken_listener_loses_nothing() {
    let store = Arc::new(MemObjectStore::new());
    let (fs, sink) = create_volume(store.clone(), "r", "v", "n1", 1 << 18).unwrap();
    let uuid = fs.uuid();
    let shared = Shared::new_volume(fs, sink);
    // The last commit is the only one, and no reply waits for it.
    shared.set_txg_interval_ms(PARKED);
    shared.set_metadata_sync(false);
    std::thread::sleep(Duration::from_millis(300));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (addr, fd) = (listener.local_addr().unwrap(), listener.as_raw_fd());
    let stop = Arc::new(AtomicBool::new(false));
    let server = std::thread::spawn(move || serve_concurrent_until(listener, shared, stop));
    let mut c = NfsClient::connect(&addr);
    let mut ops = Ops::new();
    ops.putfh(&uuid, ROOT_INO);
    ops.create_dir(b"d", 0o755);
    c.check_ok(b"mkdir", ops);

    let null = std::fs::File::open("/dev/null").unwrap();
    // SAFETY: both are open. The number stays open, so the listener's drop
    // closes what is behind it then.
    assert!(unsafe { libc::dup2(null.as_raw_fd(), fd) } >= 0);
    let begin = Instant::now();
    assert!(server.join().unwrap().is_err());
    assert!(begin.elapsed() < SOON);
    let (fs, _) = open_volume_read_only(store, "r", "v", None).unwrap();
    assert!(fs.lookup(ROOT_INO, b"d").unwrap().is_some());
}

// -- cluster -----------------------------------------------------------------

const ROOT: &str = "c";

/// A node that has to wait for another one to go still takes this long.
const STALE: Duration = Duration::from_secs(8);

struct Node {
    agent: Arc<ClusterAgent>,
    shared: Shared,
}

impl Node {
    fn new(
        bucket: &Arc<dyn Bucket>,
        name: &str,
        address_of: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> Node {
        let mut shared = Shared::new(placeholder_fs());
        let cfg = ClusterConfig {
            bucket: Arc::clone(bucket),
            liveness_bucket: None,
            root: ROOT.into(),
            node: name.into(),
            liveness: LivenessPolicy {
                interval: Duration::from_millis(50),
                stale_after: STALE,
                margin: Duration::from_millis(200),
            },
            gc: Some(GcPolicy::eager()),
            grace: Duration::ZERO,
            address_of: Arc::new(address_of),
        };
        let agent = ClusterAgent::new(cfg, &mut shared, |_| {}).unwrap();
        Node { agent, shared }
    }

    fn plain(bucket: &Arc<dyn Bucket>, name: &str) -> Node {
        Node::new(bucket, name, |n| format!("addr-{n}"))
    }

    fn owns(&self, vol: &str) -> bool {
        self.agent.owned_volume().as_deref() == Some(vol)
    }
}

fn cluster(bucket: &Arc<dyn Bucket>, volumes: &[(&str, &str)]) -> Vec<[u8; 16]> {
    let ns = NamespaceLog::new(Arc::clone(bucket), ROOT).unwrap();
    let mut uuids = Vec::new();
    for (name, vol) in volumes {
        let (fs, _) = create_volume(Arc::clone(bucket), ROOT, vol, "mkfs", 1 << 16).unwrap();
        uuids.push(fs.uuid());
        ns.add(bucket, ROOT, name, vol).unwrap();
    }
    uuids
}

/// Run rounds on `nodes` until `done`.
fn rounds(nodes: &[&Node], limit: Duration, what: &str, done: impl Fn() -> bool) {
    let begin = Instant::now();
    while !done() {
        assert!(begin.elapsed() < limit, "timed out: {what}");
        for n in nodes {
            let _ = n.agent.round();
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A request outlasts the time that connections have to end, and changes
/// something after the last commit. The client must not be told that it is
/// done.
#[test]
fn a_leftover_request_confirms_nothing() {
    let store = Arc::new(MemObjectStore::new());
    let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
    let uuids = cluster(&bucket, &[("a", "va"), ("b", "vb")]);
    // The request waits where n1 looks for the address of the other node,
    // until the server has stopped.
    let (asked, wait_asked) = mpsc::channel();
    let (go, wait_go) = mpsc::channel::<()>();
    let (asked, wait_go) = (Mutex::new(asked), Mutex::new(wait_go));
    let mut n1 = Node::new(&bucket, "n1", move |n| {
        let _ = asked.lock().unwrap().send(());
        let _ = wait_go.lock().unwrap().recv();
        format!("addr-{n}")
    });
    let n2 = Node::plain(&bucket, "n2");
    let both = [&n1, &n2];
    rounds(&both, Duration::from_secs(20), "both placed", || {
        n1.agent.owned_volume().is_some() && n2.agent.owned_volume().is_some()
    });
    both.iter().for_each(|n| n.agent.round().unwrap());
    let own = usize::from(n1.owns("vb"));
    let names: [&[u8]; 2] = [b"a", b"b"];

    n1.shared.drain_limit = Duration::ZERO;
    let server = Server::start(n1.shared.clone());
    let mut c = NfsClient::connect(&server.addr);
    let mut ops = Ops::new();
    ops.putfh(&uuids[own], ROOT_INO);
    ops.create_dir(b"before", 0o755);
    ops.putrootfh();
    ops.lookup(names[1 - own]);
    ops.putfh(&uuids[own], ROOT_INO);
    ops.create_dir(b"after", 0o755);
    c.send_raw(b"leftover", 0, ops.finish());
    wait_asked.recv_timeout(Duration::from_secs(20)).unwrap();
    server.stop.store(true, SeqCst);
    server.end().unwrap();
    drop(go);
    let reply = c.receive();

    let vol = ["va", "vb"][own];
    let (fs, _) = open_volume_read_only(store, ROOT, vol, None).unwrap();
    let there = |name: &[u8]| fs.lookup(ROOT_INO, name).unwrap().is_some();
    assert!(there(b"before"), "the test did not get to its point");
    assert!(!there(b"after"), "the test did not get to its point");
    assert!(reply.is_none(), "confirmed, but lost: {reply:?}");
    // It got as far as the second change: memory has it.
    let slot = n1.shared.slot();
    let begin = Instant::now();
    while slot
        .fs
        .read()
        .unwrap()
        .lookup(ROOT_INO, b"after")
        .unwrap()
        .is_none()
    {
        assert!(begin.elapsed() < SOON, "the second change was never made");
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = n1.agent.lease().stop();
    let _ = n2.agent.lease().stop();
}

/// A store that holds the next create of a manifest until it is told to go on.
struct Held {
    inner: MemObjectStore,
    hold: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

impl Bucket for Held {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        if key.contains("/manifest/") {
            if let Some((held, go)) = self.hold.lock().unwrap().take() {
                let _ = held.send(());
                let _ = go.recv();
            }
        }
        self.inner.put_create(key, data)
    }
    fn get(&self, key: &str) -> std::io::Result<Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> std::io::Result<Option<Vec<u8>>> {
        self.inner.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> std::io::Result<Vec<String>> {
        self.inner.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> std::io::Result<()> {
        self.inner.delete(key)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> std::io::Result<()> {
        self.inner.put(key, data)
    }
}

/// A node stops while it takes a volume over, and the manifest that says so is
/// stored after its last heartbeat. It does not serve the volume, and another
/// node need not wait for it.
#[test]
fn a_takeover_during_the_stop_is_not_served() {
    let store = Arc::new(Held {
        inner: MemObjectStore::new(),
        hold: Mutex::new(None),
    });
    let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
    cluster(&bucket, &[("a", "va")]);
    let head = VolumeKeys::new(ROOT, "va").unwrap().manifest(2);
    let n1 = Node::plain(&bucket, "n1");
    let server = Server::start(n1.shared.clone());
    let (held, wait_held) = mpsc::channel();
    let (go, wait_go) = mpsc::channel();
    *store.hold.lock().unwrap() = Some((held, wait_go));
    let agent = n1.agent.spawn();
    wait_held.recv_timeout(SOON).expect("no takeover");
    server.stop.store(true, SeqCst);
    server.end().unwrap();
    n1.agent.lease().stop().unwrap();
    assert!(bucket.get(&head).unwrap().is_none());
    drop(go);
    agent.join().unwrap();
    let begin = Instant::now();
    while bucket.get(&head).unwrap().is_none() {
        assert!(begin.elapsed() < SOON, "no manifest");
        std::thread::sleep(Duration::from_millis(5));
    }
    let taken = Manifest::decode(&bucket.get(&head).unwrap().unwrap()).unwrap();
    assert_eq!(taken.owner, "n1");

    let n2 = Node::plain(&bucket, "n2");
    rounds(&[&n2], SOON, "n2 waits for n1", || n2.owns("va"));
    assert!(n1.agent.owned_volume().is_none() && n1.shared.slots.all().is_empty());
    n2.agent.lease().stop().unwrap();
}

/// A volume moves to another node while its owner stops. Whatever comes
/// first, the other node has it soon, with everything that was confirmed.
#[test]
fn a_move_during_the_stop_loses_nothing() {
    for round in 0..12u64 {
        let store = Arc::new(MemObjectStore::new());
        let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
        let uuid = cluster(&bucket, &[("a", "va")])[0];
        let n1 = Node::plain(&bucket, "n1");
        rounds(&[&n1], SOON, "n1 has va", || n1.owns("va"));
        let n2 = Node::plain(&bucket, "n2");
        n2.agent.round().unwrap();
        let slot = n1.shared.slot();
        let file = {
            let mut fs = slot.fs.write().unwrap();
            fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap()
        };
        n1.shared.set_txg_interval_ms(5);
        let connections = Arc::clone(&n1.shared.connections);
        let server = Server::start(n1.shared.clone());
        let addr = server.addr;
        let client = std::thread::spawn(move || stream_requests(addr, uuid, file, 0));
        wait_connected(&connections, 1);
        std::thread::sleep(Duration::from_millis(50));

        n1.agent.request_move("va", "n2").unwrap();
        let agent = Arc::clone(&n1.agent);
        let mover = std::thread::spawn(move || agent.round());
        std::thread::sleep(Duration::from_millis(round * 2));
        server.stop.store(true, SeqCst);
        server.end().unwrap();
        n1.agent.lease().stop().unwrap();
        let _ = mover.join().unwrap();
        let told = client.join().unwrap();

        rounds(&[&n2], SOON, "n2 waits for n1", || n2.owns("va"));
        assert!(!slot.serving());
        let slot = n2.shared.slot();
        let fs = slot.fs.read().unwrap();
        fs.check().unwrap();
        for (names, there) in [(&told.there, true), (&told.gone, false)] {
            for name in names {
                let found = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
                assert_eq!(found.is_some(), there, "round {round}: {name}");
            }
        }
        for n in &told.written {
            assert_eq!(fs.read(file, n * 8, 8).unwrap(), n.to_be_bytes());
        }
        drop(fs);
        n2.agent.lease().stop().unwrap();
    }
}
