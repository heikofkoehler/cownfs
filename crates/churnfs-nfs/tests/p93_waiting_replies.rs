//! P93: a request that waits for a commit does not block its connection
//! (item 3.25), and no reply is sent before what it says is true.

#[path = "common/mod.rs"]
mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::process::Command;
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_nfs::nfs4::{
    FATTR4_SIZE, FILE_SYNC4, NFS4ERR_DELAY, NFS4ERR_DENIED, NFS4ERR_IO, NFS4_OK, UNSTABLE4,
    WRITE_LT,
};
use churnfs_nfs::server::Shared;
use churnfs_nfs::state::StateLogRecord;
use churnfs_object::keys::test_id;
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, BucketOp, Fault, FaultBucket, GcPolicy,
    MemObjectStore, ObjectVolume,
};
use common::{establish_client, establish_client_verifier, NfsClient, Ops, Reply, TestServer};

/// Nothing here takes this long unless it hangs.
const TIMEOUT: Duration = Duration::from_secs(30);
const MS: Duration = Duration::from_millis(1);
const MB: usize = 1 << 20;

/// A server of a volume with the files f0, f1, ..., over a store that can be
/// slow or fail.
struct Rig {
    store: Arc<MemObjectStore>,
    net: Arc<FaultBucket>,
    sink: Arc<ObjectVolume>,
    srv: TestServer,
    inos: Vec<u64>,
}

impl Rig {
    fn new(n: usize) -> Rig {
        let store = Arc::new(MemObjectStore::new());
        let net = Arc::new(FaultBucket::new(store.clone()));
        let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 18).unwrap();
        // No commits for the housekeeping of the volume.
        sink.set_gc_policy(GcPolicy {
            idle_commit_interval: Duration::from_secs(3600),
            orphan_scan_interval: Duration::from_secs(3600),
            compact_live_percent: 0,
            ..sink.gc_policy()
        });
        let file = |i| {
            let name = format!("f{i}");
            fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap()
        };
        let inos = (0..n).map(file).collect();
        fs.commit().unwrap();
        sink.wait_gc();
        let uuid = fs.uuid();
        let shared = Shared::new_volume(fs, sink.clone());
        shared.set_txg_interval_ms(10);
        let srv = common::spawn_shared(shared, uuid);
        // Until the thread has seen the interval.
        std::thread::sleep(MS * 250);
        Rig {
            store,
            net,
            sink,
            srv,
            inos,
        }
    }

    fn client(&self) -> NfsClient {
        let c = NfsClient::connect(&self.srv.addr);
        c.set_reply_timeout(TIMEOUT);
        c
    }

    /// A PUTFH to continue.
    fn at(&self, ino: u64) -> Ops {
        at(&self.srv.uuid, ino)
    }

    fn write(&self, i: usize, offset: u64, data: &[u8]) -> Ops {
        let mut ops = self.at(self.inos[i]);
        ops.write(offset, FILE_SYNC4, data);
        ops
    }

    fn size_of(&self, i: usize) -> Ops {
        let mut ops = self.at(self.inos[i]);
        ops.getattr(&[FATTR4_SIZE]);
        ops
    }

    /// Each of the two objects of a commit takes `each`.
    fn slow(&self, each: Duration) {
        self.net.set_delay(BucketOp::PutCreate, each);
    }

    fn ran(&self, op: &str) -> u64 {
        number(&self.srv, &format!("churnfs_op_total{{op=\"{op}\"}}"))
    }

    fn waiting(&self) -> u64 {
        number(&self.srv, "churnfs_replies_waiting")
    }

    /// What the store has now.
    fn stored(&self) -> Fs {
        let (fs, _) = open_volume_read_only(self.store.clone(), "r", test_id("v"), None).unwrap();
        fs.check().unwrap();
        fs
    }
}

/// A value of the metrics, 0 if there is none.
fn number(srv: &TestServer, name: &str) -> u64 {
    let s = &srv.shared;
    let text = s.metrics.render(&s.connections, &s.throttle);
    let line = |l: &str| l.strip_prefix(name)?.trim().parse().ok();
    text.lines().find_map(line).unwrap_or(0)
}

fn at(uuid: &[u8; 16], ino: u64) -> Ops {
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops
}

fn until(what: &str, done: impl Fn() -> bool) {
    let begin = Instant::now();
    while !done() {
        assert!(begin.elapsed() < TIMEOUT, "{what}");
        std::thread::sleep(MS * 2);
    }
}

fn renew(id: u64) -> Ops {
    let mut ops = Ops::new();
    ops.renew(id);
    ops
}

/// Open f`i`.
fn open(c: &mut NfsClient, r: &Rig, id: u64, i: usize) -> [u8; 16] {
    let mut ops = r.at(ROOT_INO);
    ops.open_nocreate(id, b"owner", 3, format!("f{i}").as_bytes());
    match c.check_ok(b"open", ops)[1] {
        Reply::Open { stateid } => stateid,
        ref r => panic!("{r:?}"),
    }
}

fn lock(r: &Rig, id: u64, i: usize, open: &[u8; 16]) -> Ops {
    let mut ops = r.at(r.inos[i]);
    ops.lock_new(2, id, WRITE_LT, 0, u64::MAX, open, b"lock");
    ops
}

// -- what gets better --------------------------------------------------------

/// A client sends its RENEW behind writes, and the commits are slow. The lease
/// stays, and with it the lock.
#[test]
fn a_renew_does_not_wait_behind_writes() {
    let r = Rig::new(1);
    let lease = Duration::from_secs(6);
    r.srv.shared.state.set_lease(lease);
    let (mut one, mut two) = (r.client(), r.client());
    let id = establish_client(&mut one, b"one");
    let held = open(&mut one, &r, id, 0);
    one.check_ok(b"lock", lock(&r, id, 0, &held));
    std::thread::sleep(lease / 2);

    r.slow(MS * 900);
    let writes: Vec<u32> = (0..5)
        .map(|i| one.send(b"write", 0, r.write(0, i * 8, &[i as u8; 8]).finish()))
        .collect();
    let (sent, xid) = (Instant::now(), one.send(b"renew", 0, renew(id).finish()));
    let (mut renewed, mut written) = (None, 0);
    let client = std::thread::spawn(move || {
        for _ in 0..6 {
            let (got, status, _) = one.receive_any().expect("closed");
            assert_eq!(status, NFS4_OK);
            if got == xid {
                renewed = Some(sent.elapsed());
            } else {
                assert!(writes.contains(&got));
                written += 1;
            }
        }
        assert_eq!(written, 5);
        renewed.expect("no reply to RENEW")
    });
    // The lease has ended if the RENEW did not count.
    std::thread::sleep(lease / 2 + MS * 700);
    let id = establish_client_verifier(&mut two, &[7; 8], b"two");
    let held = open(&mut two, &r, id, 0);
    let (status, _) = two.call(b"lock", lock(&r, id, 0, &held));
    assert_eq!(status, NFS4ERR_DENIED, "the lock is lost");
    let took = client.join().unwrap();
    assert!(took < MS * 1000, "RENEW took {took:?}");
}

/// The reply that is ready first comes first, and each is the one to its
/// request.
#[test]
fn a_read_overtakes_a_write() {
    let r = Rig::new(2);
    r.slow(MS * 300);
    let mut c = r.client();
    let write = c.send(b"write", 0, r.write(0, 0, b"data").finish());
    let read = c.send(b"getattr", 0, r.size_of(1).finish());
    let (xid, status, replies) = c.receive_any().unwrap();
    assert_eq!((xid, status), (read, NFS4_OK), "{replies:?}");
    assert!(matches!(replies[1], Reply::Attrs(_)));
    let (xid, status, replies) = c.receive_any().unwrap();
    assert_eq!((xid, status), (write, NFS4_OK), "{replies:?}");
    let Reply::Written { count, committed } = replies[1] else {
        panic!("{replies:?}")
    };
    assert_eq!((count, committed), (4, FILE_SYNC4));
    assert_eq!(r.stored().read(r.inos[0], 0, 4).unwrap(), b"data");
}

/// One connection fills a commit as well as many do.
#[test]
fn writes_of_one_connection_share_commits() {
    let r = Rig::new(1);
    r.slow(MS * 100);
    let commits = || r.srv.shared.slot().fs.read().unwrap().generation();
    let before = commits();
    let mut c = r.client();
    for i in 0..50 {
        c.send(b"write", 0, r.write(0, i * 8, b"88888888").finish());
    }
    for _ in 0..50 {
        assert_eq!(c.receive_any().unwrap().1, NFS4_OK);
    }
    let commits = commits() - before;
    assert!(commits <= 3, "{commits} commits");
}

/// The client loses its connection while a change waits for its commit, and
/// comes back after a long time. It gets the reply of the first run.
#[test]
fn a_change_goes_on_without_its_client() {
    let r = Rig::new(3);
    // No commit ends before the client is back.
    r.slow(Duration::from_secs(5));
    let calls: Vec<(&str, Vec<u8>)> = [("REMOVE", 1), ("RENAME", 2)]
        .into_iter()
        .map(|(op, i)| {
            let name = format!("f{i}");
            let mut ops = r.at(ROOT_INO);
            if op == "REMOVE" {
                ops.remove(name.as_bytes());
            } else {
                ops.savefh();
                ops.rename(name.as_bytes(), b"new");
            }
            ops.putfh(&r.srv.uuid, r.inos[0]);
            ops.commit();
            (op, ops.finish())
        })
        .collect();
    let first: Vec<NfsClient> = calls
        .iter()
        .zip(1..)
        .map(|((op, call), xid)| {
            let mut c = r.client();
            c.send_with_xid(b"change", 0, call.clone(), xid);
            until(op, || r.ran(op) == 1);
            c
        })
        .collect();
    drop(first);
    std::thread::sleep(Duration::from_secs(8));
    for ((op, call), xid) in calls.iter().zip(1..) {
        let (status, replies) = r.client().call_with_xid(b"change", call.clone(), xid);
        assert_eq!(status, NFS4_OK, "{op}: {replies:?}");
        assert_eq!(r.ran(op), 1, "{op} ran again");
    }
    let fs = r.stored();
    let has = |name: &[u8]| fs.lookup(ROOT_INO, name).unwrap().is_some();
    assert!(has(b"new") && !has(b"f1") && !has(b"f2"));
}

/// A client that sends a request again on another connection can use that one
/// for other requests while the first run still waits.
#[test]
fn a_repeated_request_does_not_block_its_connection() {
    let r = Rig::new(2);
    r.slow(MS * 400);
    let call = r.write(0, 0, b"data").finish();
    let (mut one, mut two) = (r.client(), r.client());
    one.send_with_xid(b"write", 0, call.clone(), 1);
    std::thread::sleep(MS * 100);
    two.send_with_xid(b"write", 0, call, 1);
    let other = two.send(b"getattr", 0, r.size_of(1).finish());
    assert_eq!(two.receive_any().unwrap().0, other);
    for c in [&mut one, &mut two] {
        let (xid, status, _) = c.receive_any().unwrap();
        assert_eq!((xid, status), (1, NFS4_OK));
    }
    assert_eq!(r.ran("WRITE"), 1);
}

// -- limits ------------------------------------------------------------------

/// So many requests of one connection may wait. The next one is not begun.
#[test]
fn a_connection_has_so_many_places() {
    let r = Rig::new(1);
    r.slow(MS * 1500);
    let mut c = r.client();
    for i in 0..70 {
        c.send(b"write", 0, r.write(0, i * 8, &[i as u8; 8]).finish());
    }
    until("64 replies wait", || r.waiting() == 64);
    std::thread::sleep(MS * 300);
    let replies = r.client().check_ok(b"size", r.size_of(0));
    let Reply::Attrs(attrs) = &replies[1] else {
        panic!("{replies:?}")
    };
    assert_eq!(common::attr_u64(attrs, FATTR4_SIZE), 64 * 8);
    r.net.heal();
    for _ in 0..70 {
        assert_eq!(c.receive_any().unwrap().1, NFS4_OK);
    }
    until("no reply waits", || r.waiting() == 0);
    assert_eq!(number(&r.srv, "churnfs_replies_waited_inline_total"), 0);
    let fs = r.stored();
    for i in 0..70 {
        assert_eq!(fs.read(r.inos[0], i * 8, 8).unwrap(), [i as u8; 8]);
    }
}

/// A synced write, and then a read of 1 MB in the same request: the result of
/// that waits in memory.
fn write_and_read(r: &Rig) -> Vec<u8> {
    let mut ops = r.write(0, 0, b"data");
    ops.putfh(&r.srv.uuid, r.inos[1]);
    ops.read(0, MB as u32);
    ops.finish()
}

fn big_file(r: &Rig) {
    let slot = r.srv.shared.slot();
    let mut fs = slot.fs.write().unwrap();
    fs.write(r.inos[1], 0, &vec![9; MB]).unwrap();
}

#[test]
fn large_results_need_fewer_places() {
    let r = Rig::new(2);
    big_file(&r);
    r.slow(MS * 1000);
    let mut c = r.client();
    for _ in 0..8 {
        c.send(b"big", 0, write_and_read(&r));
    }
    until("4 replies wait", || r.waiting() == 4);
    std::thread::sleep(MS * 300);
    assert_eq!(r.waiting(), 4);
    r.net.heal();
    for _ in 0..8 {
        let (_, status, replies) = c.receive_any().unwrap();
        assert_eq!(status, NFS4_OK);
        assert!(matches!(&replies[3], Reply::Read { data, .. } if *data == [9; MB]));
    }
}

/// Clients that take no replies cost others nothing, and get all of theirs
/// once they read.
#[test]
fn a_client_that_does_not_read() {
    let r = Rig::new(3);
    big_file(&r);
    // At least one for each thread that settles replies.
    let mut lazy: Vec<NfsClient> = (0..8).map(|_| r.client()).collect();
    for c in &mut lazy {
        (0..20).for_each(|_| {
            c.send(b"big", 0, write_and_read(&r));
        });
    }
    until("nobody is stuck", || r.waiting() >= 8);
    std::thread::sleep(MS * 1000);
    assert!(r.waiting() >= 8, "the clients took all");
    r.slow(MS * 100);
    for _ in 0..16 {
        let mut c = r.client();
        let id = establish_client(&mut c, b"busy");
        let begin = Instant::now();
        let write = c.send(b"write", 0, r.write(2, 0, b"data").finish());
        let renewed = c.send(b"renew", 0, renew(id).finish());
        let (xid, status, _) = c.receive_any().unwrap();
        assert_eq!((xid, status), (renewed, NFS4_OK));
        let took = begin.elapsed();
        assert!(took < MS * 100, "RENEW took {took:?}");
        assert_eq!(c.receive_any().unwrap().0, write);
        let took = begin.elapsed();
        assert!(took < MS * 2000, "WRITE took {took:?}");
    }
    r.net.heal();
    for c in &mut lazy {
        for _ in 0..20 {
            assert_eq!(c.receive_any().unwrap().1, NFS4_OK);
        }
    }
    until("no reply waits", || r.waiting() == 0);
}

// -- no reply before its time ------------------------------------------------

#[derive(Debug, Clone)]
enum Done {
    /// This number is at its place in the file of the client.
    Written(u64),
    /// This name is in the root.
    Made(String),
    Gone(String),
}

/// Send changes whose replies say that they are durable, up to 24 at a time, until the server
/// is gone. Returns those that were confirmed.
fn load(addr: SocketAddr, uuid: [u8; 16], file: u64, w: usize) -> Vec<Done> {
    let mut c = NfsClient::connect(&addr);
    let (mut sent, mut done) = (HashMap::new(), Vec::new());
    for n in 0u64.. {
        let (ops, what) = match (n * 7 + w as u64) % 5 {
            0 | 1 => {
                let mut ops = at(&uuid, file);
                ops.write(n * 8, FILE_SYNC4, &n.to_be_bytes());
                (ops, Done::Written(n))
            }
            2 => {
                let mut ops = at(&uuid, file);
                ops.write(n * 8, UNSTABLE4, &n.to_be_bytes());
                ops.commit();
                (ops, Done::Written(n))
            }
            3 => {
                let name = format!("d{w}-{n}");
                let mut ops = at(&uuid, ROOT_INO);
                ops.create_dir(name.as_bytes(), 0o755);
                (ops, Done::Made(name))
            }
            _ => {
                let name = format!("t{w}-{n}");
                let mut ops = at(&uuid, ROOT_INO);
                ops.create_symlink(name.as_bytes(), b"x");
                ops.putfh(&uuid, ROOT_INO);
                ops.remove(name.as_bytes());
                (ops, Done::Gone(name))
            }
        };
        let sending = std::panic::AssertUnwindSafe(|| c.send(b"load", 0, ops.finish()));
        // The server may be gone.
        let Ok(xid) = std::panic::catch_unwind(sending) else {
            return done;
        };
        sent.insert(xid, what);
        while sent.len() >= 24 {
            let Some((xid, status, _)) = c.receive_any() else {
                return done;
            };
            let what = sent.remove(&xid).expect("a reply to nothing");
            if status == NFS4_OK {
                done.push(what);
            }
        }
    }
    done
}

fn check(fs: &Fs, file: u64, done: &[Done]) {
    for d in done {
        let has = |name: &str| fs.lookup(ROOT_INO, name.as_bytes()).unwrap().is_some();
        let there = match d {
            Done::Written(n) => fs.read(file, n * 8, 8).unwrap() == n.to_be_bytes(),
            Done::Made(name) => has(name),
            Done::Gone(name) => !has(name),
        };
        assert!(there, "confirmed, but lost: {d:?}");
    }
}

/// From one moment on nothing reaches the store. What was confirmed until then
/// and later is there.
#[test]
fn a_lost_node_loses_nothing_confirmed() {
    let mut all = 0;
    for round in 0..10 {
        let r = Rig::new(4);
        r.slow(MS * 3);
        let uuid = r.srv.uuid;
        let clients: Vec<_> = (0..4)
            .map(|w| {
                let (addr, file) = (r.srv.addr, r.inos[w]);
                std::thread::spawn(move || load(addr, uuid, file, w))
            })
            .collect();
        std::thread::sleep(MS * (300 + round * 13));
        r.net.set_down(true);
        std::thread::sleep(MS * 200);
        // The next owner. It ends the service of the first one.
        let (fs, _) = open_volume(r.store.clone(), "r", test_id("v"), "n2").unwrap();
        fs.check().unwrap();
        r.net.heal();
        let Rig { srv, inos, .. } = r;
        drop(srv);
        for (c, file) in clients.into_iter().zip(inos) {
            let done = c.join().unwrap();
            check(&fs, file, &done);
            all += done.len();
        }
    }
    assert!(all > 1000, "only {all} changes");
}

/// The same with a process that is killed, and a volume in a file.
#[test]
fn a_killed_server_loses_nothing_confirmed() {
    let img = std::env::temp_dir().join(format!("p93-{}.img", std::process::id()));
    let mut all = 0;
    for round in 0..5 {
        let _ = std::fs::remove_file(&img);
        let mut fs = Fs::format(&img, 1 << 16).unwrap();
        let mut file = |w| {
            let name = format!("f{w}");
            fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap()
        };
        let files: Vec<u64> = (0..4).map(&mut file).collect();
        fs.commit().unwrap();
        let uuid = common::close_image(fs, &img);
        let addr: SocketAddr = format!("127.0.0.1:{}", common::free_port())
            .parse()
            .unwrap();
        let mut server = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
            .args(["--grace-period-secs", "0"])
            .arg(&img)
            .arg(addr.to_string())
            .spawn()
            .unwrap();
        until("no server", || std::net::TcpStream::connect(addr).is_ok());
        let clients: Vec<_> = files
            .iter()
            .enumerate()
            .map(|(w, &file)| std::thread::spawn(move || load(addr, uuid, file, w)))
            .collect();
        std::thread::sleep(MS * (700 + round * 31));
        server.kill().unwrap();
        server.wait().unwrap();
        let fs = Fs::open(&img).unwrap();
        fs.check().unwrap();
        for (c, file) in clients.into_iter().zip(files) {
            let done = c.join().unwrap();
            check(&fs, file, &done);
            all += done.len();
        }
        common::close_image(fs, &img);
    }
    let _ = std::fs::remove_file(&img);
    assert!(all > 200, "only {all} changes");
}

/// The volume moves while 25 changes wait for their commit: 20 writes and new
/// directories of one client, and 5 new files that another one opens. Each is
/// refused or is with the next owner. The new owner may not know an open that
/// waited, so the connection of that client may close instead.
#[test]
fn a_move_with_waiting_replies() {
    for (gate, early) in [(false, true), (true, true), (true, false)] {
        let r = Rig::new(1);
        r.slow(MS * 200);
        let (mut c, mut opener) = (r.client(), r.client());
        let id = establish_client(&mut opener, b"opener");
        let mut sent = HashMap::new();
        let mut send = |from: u64, c: &mut NfsClient, opener: &mut NfsClient| {
            for i in from..from + 20 {
                let ops = if i % 2 == 0 {
                    r.write(0, i * 8, &(i + 1).to_be_bytes())
                } else {
                    let mut ops = r.at(ROOT_INO);
                    ops.create_dir(format!("d{i}").as_bytes(), 0o755);
                    ops
                };
                sent.insert(c.send(b"change", 0, ops.finish()), i);
            }
            for i in from..from + 5 {
                let mut ops = r.at(ROOT_INO);
                let name = format!("o{i}");
                ops.open_create(id, b"owner", 3, name.as_bytes(), 0o644);
                opener.send_with_xid(b"open", 0, ops.finish(), i as u32);
            }
        };
        send(0, &mut c, &mut opener);
        // An operation counts as run once its commit is there. On a slow machine
        // the first ones have theirs before the last ones came: then all get it.
        // No sum of the two: for a moment a reply counts in both.
        let ran = || r.ran("WRITE") + r.ran("CREATE") + r.ran("OPEN");
        until("they wait", || r.waiting() == 25 || ran() == 25);
        let slot = r.srv.shared.slot();
        let last;
        {
            let mut fs = slot.fs.write().unwrap();
            if early {
                fs.commit().unwrap();
            }
            // These wait for the lock.
            send(20, &mut c, &mut opener);
            if gate {
                slot.close_gate();
            }
            // Without the commit before, one may be under way. If its manifest
            // is, the move is refused until that is stored, which needs no lock.
            // If only its data is, it may be the last one, and what it does not
            // contain is lost.
            until("the move begins", || match r.sink.begin_handoff("n2") {
                Ok(()) => true,
                Err(e) => {
                    let why = e.to_string();
                    assert!(!early && why.contains("is not settled"), "{why}");
                    false
                }
            });
            last = fs.commit();
            let lost = matches!(last, Err(FsError::Fenced));
            assert!(last.is_ok() || (lost && !early), "{last:?}");
            assert!(r.sink.handed_off());
        }
        let receive = |c: &mut NfsClient, n| {
            let mut replies = Vec::new();
            for _ in 0..n {
                let Some((xid, status, _)) = c.receive_any() else {
                    break;
                };
                assert!([NFS4_OK, NFS4ERR_DELAY].contains(&status), "{status}");
                if status == NFS4_OK {
                    replies.push(xid);
                }
            }
            replies
        };
        let (changed, opened) = (receive(&mut c, 40), receive(&mut opener, 10));
        let (fs, _) = open_volume(r.store.clone(), "r", test_id("v"), "n2").unwrap();
        let has = |name: String| fs.lookup(ROOT_INO, name.as_bytes()).unwrap().is_some();
        for xid in &changed {
            let i = sent[xid];
            let there = if i % 2 == 0 {
                fs.read(r.inos[0], i * 8, 8).unwrap() == (i + 1).to_be_bytes()
            } else {
                has(format!("d{i}"))
            };
            assert!(there, "{gate} {early} {i}");
        }
        for i in opened {
            assert!(has(format!("o{i}")), "{gate} {early} open {i}");
        }
        let all = last.is_err() || changed.len() >= 20;
        assert!(all, "{gate} {early} {}", changed.len());
    }
}

/// Another node takes the volume while changes wait for their commit. None is
/// confirmed: a request with one change is refused, and one that changed
/// something before gets no reply.
#[test]
fn a_lost_volume_confirms_nothing() {
    let r = Rig::new(1);
    r.slow(MS * 700);
    let id = establish_client(&mut r.client(), b"c");
    let mut calls = [
        r.write(0, 0, b"data"),
        r.at(ROOT_INO),
        r.at(ROOT_INO),
        r.at(ROOT_INO),
    ];
    calls[1].create_dir(b"d", 0o755);
    calls[2].open_create(id, b"owner", 3, b"new", 0o644);
    calls[3].create_dir(b"d1", 0o755);
    calls[3].putfh(&r.srv.uuid, ROOT_INO);
    calls[3].create_dir(b"d2", 0o755);
    let mut clients = calls.map(|ops| {
        let mut c = r.client();
        c.send(b"change", 0, ops.finish());
        c
    });
    until("all wait", || r.waiting() == 4);
    let (other, _) = open_volume(r.store.clone(), "r", test_id("v"), "n2").unwrap();
    for c in &mut clients[..3] {
        let (_, status, replies) = c.receive_any().expect("closed");
        assert_eq!((status, replies.len()), (NFS4ERR_DELAY, 1), "{replies:?}");
    }
    assert!(clients[3].receive_any().is_none());
    // A client that does not ask again would never close what it opened.
    let records = r.srv.shared.state.export_records();
    let open = |r: &StateLogRecord| matches!(r, StateLogRecord::Open { .. });
    assert!(!records.iter().any(open), "{records:?}");
    for name in ["d", "new", "d1", "d2"] {
        let found = other.lookup(ROOT_INO, name.as_bytes()).unwrap();
        assert!(found.is_none(), "{name}");
    }
}

/// A broken store: the error is that of the change, and what came before it
/// counts. Nothing after it has run.
#[test]
fn a_failed_commit_is_the_error_of_its_operation() {
    let r = Rig::new(2);
    // Only the commits that somebody waits for.
    r.srv.shared.set_txg_interval_ms(3_600_000);
    std::thread::sleep(MS * 250);
    let broken = || {
        let op = BucketOp::PutCreate;
        // As often as a commit is tried.
        (1..=3).for_each(|n| r.net.fail_nth(op, "/seg/", n, Fault::Broken));
    };
    let mut c = r.client();
    let mut ops = r.at(r.inos[0]);
    ops.write(0, UNSTABLE4, b"one");
    ops.write(8, FILE_SYNC4, b"two");
    ops.getattr(&[FATTR4_SIZE]);
    ops.getfh();
    broken();
    let (status, replies) = c.call(b"reads", ops);
    assert_eq!(status, NFS4ERR_IO, "{replies:?}");
    let status: Vec<u32> = replies.iter().map(Reply::status).collect();
    assert_eq!(status, [NFS4_OK, NFS4_OK, NFS4ERR_IO]);

    for before in [false, true] {
        let mut ops = r.at(r.inos[0]);
        if before {
            ops.write(0, UNSTABLE4, b"one");
        }
        ops.write(8, FILE_SYNC4, b"two");
        ops.putfh(&r.srv.uuid, ROOT_INO);
        ops.remove(b"f1");
        broken();
        let (status, replies) = c.call(b"remove", ops);
        assert_eq!(status, NFS4ERR_IO, "{replies:?}");
        assert_eq!(replies.len(), 2 + before as usize, "{replies:?}");
    }
    assert_eq!(r.ran("REMOVE"), 0);
    let mut ops = r.at(ROOT_INO);
    ops.lookup(b"f1");
    c.check_ok(b"lookup", ops);
}

/// A node that has lost its session closes the gate of a volume perhaps before
/// the volume is marked as fenced. A change that waits is not confirmed then,
/// since the next owner does not have it. Only `false` shows that the gate is
/// asked: with `true` the ticket of the change decides first.
#[test]
fn a_closed_gate_does_not_confirm_a_change() {
    for sync in [false, true] {
        let r = Rig::new(1);
        r.srv.shared.set_metadata_sync(sync);
        let mut c = r.client();
        let mut ops = r.at(ROOT_INO);
        ops.create_dir(b"d", 0o755);
        let slot = r.srv.shared.slot();
        let fs = slot.fs.write().unwrap();
        c.send(b"mkdir", 0, ops.finish());
        std::thread::sleep(MS * 200);
        // Before the change runs, so that no commit of it can come first.
        let (next, _) = open_volume(r.store.clone(), "r", test_id("v"), "n2").unwrap();
        r.sink.set_stale_bound(Some(Duration::ZERO));
        // The next commit finds out that the volume is lost, but not soon.
        r.slow(MS * 3000);
        drop(fs);
        if sync {
            // It counts as run only once it is stored.
            until("it waits", || r.waiting() == 1);
        } else {
            until("CREATE", || r.ran("CREATE") == 1);
        }
        slot.close_gate();
        assert!(!r.sink.is_fenced());
        // A change that waits for its own commit can still be refused.
        let want = sync.then_some(NFS4ERR_DELAY);
        assert_eq!(c.receive_any().map(|(_, status, _)| status), want);
        assert!(r.sink.is_fenced());
        assert!(next.lookup(ROOT_INO, b"d").unwrap().is_none());
    }
}

/// The node does not know whether it still has the volume. A change that is not
/// durable waits for that, and its connection serves other requests.
#[test]
fn a_change_waits_for_the_ownership() {
    let r = Rig::new(1);
    r.srv.shared.set_metadata_sync(false);
    let mut c = r.client();
    let id = establish_client(&mut c, b"c");
    let mut ops = r.at(ROOT_INO);
    ops.create_dir(b"d", 0o755);
    // The CREATE has to run while the gate is still open: hold the lock.
    let slot = r.srv.shared.slot();
    let fs = slot.fs.read().unwrap();
    let made = c.send(b"mkdir", 0, ops.finish());
    std::thread::sleep(MS * 200);
    r.sink.set_stale_bound(Some(Duration::ZERO));
    drop(fs);
    until("CREATE", || r.ran("CREATE") == 1);
    let (tx, rx) = mpsc::channel();
    let client = std::thread::spawn(move || {
        for _ in 0..30 {
            let xid = c.send(b"renew", 0, renew(id).finish());
            let begin = Instant::now();
            assert_eq!(c.receive_any().unwrap().0, xid, "the change is confirmed");
            assert!(begin.elapsed() < MS * 500);
            std::thread::sleep(MS * 100);
        }
        tx.send(()).unwrap();
        let (xid, status, _) = c.receive_any().unwrap();
        assert_eq!((xid, status), (made, NFS4_OK));
    });
    let served = rx.recv_timeout(TIMEOUT);
    r.sink.set_stale_bound(None);
    client.join().unwrap();
    served.unwrap();
}
