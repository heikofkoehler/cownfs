//! P99: replies from the log of this node (item 3.37, docs/architecture.md,
//! "What a reply stands for"). The store is in memory and the disk is one of
//! the test. In most tests no commit runs unless the test makes it, so a reply
//! can only come from the log.
//!
//! No test here starts a node again on its log, but the one that repeats the log
//! itself. p99_log_replay.rs does that, and with the program and a real directory
//! p70_object_volume_server.rs.

#[path = "common/mod.rs"]
mod common;
#[path = "../../churnfs-object/tests/halfway_common/mod.rs"]
mod halfway;
#[path = "common/log_disk.rs"]
mod log_disk;

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, LogPosition, ROOT_INO};
use churnfs_nfs::cluster::placeholder_fs;
use churnfs_nfs::local_log::{Durability, Limits, LocalReplies};
use churnfs_nfs::nfs4::{
    DATA_SYNC4, FATTR4_SIZE, FILE_SYNC4, NFS4ERR_DELAY, NFS4ERR_IO, NFS4_OK, UNSTABLE4,
};
use churnfs_nfs::server::{serve_concurrent_until, serve_metrics_until, Shared, PARKED};
use churnfs_nfs::slot::VolumeSlot;
use churnfs_object::keys::test_id;
use churnfs_object::liveness::{acquire_volume, LivenessPolicy, NodeLease};
use churnfs_object::local_log::sim::SimDisk;
use churnfs_object::local_log::{Found, LastBeat, LogDir, LogOptions};
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, BucketOp, FaultBucket, GcPolicy,
    Manifest, MemObjectStore, NodeLog, ObjectVolume, VolumeId,
};
use common::{establish_client, NfsClient, Ops, Reply, TestServer};
use log_disk::LogDisk;

/// Nothing here takes this long unless it hangs.
const TIMEOUT: Duration = Duration::from_secs(60);
const MS: Duration = Duration::from_millis(1);
const HOUR: Duration = Duration::from_secs(3600);
/// Commits run if somebody asks for one, and never by the clock.
const ON_DEMAND: u64 = 3_600_000;

/// Nothing ends by time.
fn patient() -> Limits {
    Limits {
        unsaved: HOUR,
        slow: HOUR,
        quiet: HOUR,
    }
}

/// A volume that is served at the level `local`, with the file f.
struct Rig {
    store: Arc<MemObjectStore>,
    net: Arc<FaultBucket>,
    sink: Arc<ObjectVolume>,
    local: Arc<LocalReplies>,
    srv: TestServer,
    f: u64,
}

/// What a client gets for one request, or None if the connection was closed.
struct Asked(mpsc::Receiver<Option<u32>>);

impl Asked {
    fn is_silent(&self) {
        let got = self.0.recv_timeout(MS * 200);
        assert_eq!(got, Err(mpsc::RecvTimeoutError::Timeout), "a reply");
    }

    fn status(&self) -> Option<u32> {
        self.0.recv_timeout(TIMEOUT).expect("no reply")
    }

    fn is_ok(&self) {
        assert_eq!(self.status(), Some(NFS4_OK));
    }
}

fn until(what: &str, done: impl Fn() -> bool) {
    let begin = Instant::now();
    while !done() {
        assert!(begin.elapsed() < TIMEOUT, "{what}");
        std::thread::sleep(MS * 2);
    }
}

/// The log of a node on `disk`, and who uses it for replies.
fn node(disk: &LogDisk, limits: Limits) -> Arc<LocalReplies> {
    let local = LocalReplies::new(Durability::Local, limits);
    local.use_log(NodeLog::of(disk.log(local.clone())), "/the/disk");
    local
}

/// What the server would print about its level.
fn levels(local: &Arc<LocalReplies>) -> mpsc::Receiver<String> {
    let (tx, rx) = mpsc::channel();
    local.watch(move |level| drop(tx.send(level.to_string())));
    rx
}

/// Nothing more is printed, and the thread that would do it has ended.
fn no_more(levels: &mpsc::Receiver<String>) {
    let next = levels.recv_timeout(TIMEOUT);
    assert_eq!(next, Err(mpsc::RecvTimeoutError::Disconnected));
}

fn no_housekeeping(sink: &ObjectVolume) {
    sink.set_gc_policy(GcPolicy {
        idle_commit_interval: HOUR,
        orphan_scan_interval: HOUR,
        compact_live_percent: 0,
        ..sink.gc_policy()
    });
}

/// As a node does it, whatever the mark says.
fn take_over(store: &Arc<MemObjectStore>, node: &str) -> (Fs, Arc<ObjectVolume>, Arc<NodeLease>) {
    let bucket = Arc::clone(store) as Arc<dyn Bucket>;
    let policy = LivenessPolicy {
        interval: MS * 100,
        stale_after: MS * 800,
        margin: MS * 400,
    };
    let lease = NodeLease::start(bucket.clone(), "r", node, policy).unwrap();
    let (fs, sink, _) = acquire_volume(&bucket, "r", test_id("v"), &lease, |_| {}).unwrap();
    (fs, sink, lease)
}

/// A server of `fs` with this commit interval from the first moment on.
fn shared(fs: Fs, sink: &Arc<ObjectVolume>, local: &Arc<LocalReplies>, interval: u64) -> Shared {
    let mut shared = Shared::new(placeholder_fs());
    shared.slots.remove(&shared.slot().uuid());
    shared.set_txg_interval_ms(interval);
    // A test may leave while the store is away.
    shared.last_commit_limit = Duration::from_secs(3);
    shared.set_local_replies(Arc::clone(local));
    let slot = shared.make_slot(fs, Some(Arc::clone(sink)));
    assert!(shared.slots.insert(slot).is_ok());
    shared
}

impl Rig {
    fn new(local: &Arc<LocalReplies>, interval: u64) -> Rig {
        Rig::named("v", local, interval)
    }

    /// Volumes of one log need names of their own.
    fn named(name: &str, local: &Arc<LocalReplies>, interval: u64) -> Rig {
        let store = Arc::new(MemObjectStore::new());
        let net = Arc::new(FaultBucket::new(store.clone()));
        let (mut fs, sink) = create_volume(net.clone(), "r", test_id(name), "n1", 1 << 18).unwrap();
        no_housekeeping(&sink);
        let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
        let uuid = fs.uuid();
        let srv = common::spawn_shared(shared(fs, &sink, local, interval), uuid);
        Rig {
            store,
            net,
            sink,
            local: Arc::clone(local),
            srv,
            f,
        }
    }

    /// The newest manifest has the mark.
    fn marked(disk: &LogDisk, limits: Limits, interval: u64) -> Rig {
        let r = Rig::new(&node(disk, limits), interval);
        r.mark();
        r
    }

    fn mark(&self) {
        let slot = self.slot();
        let mut fs = slot.fs.write().unwrap();
        fs.write(self.f, 0, b"mark").unwrap();
        fs.commit().unwrap();
        drop(fs);
        self.sink.wait_gc();
        assert!(self.sink.mark_holds() && self.newest().log.is_some());
    }

    fn slot(&self) -> Arc<VolumeSlot> {
        self.srv.shared.slot()
    }

    fn commit(&self) {
        self.slot().fs.write().unwrap().commit().unwrap();
    }

    fn at(&self, ino: u64) -> Ops {
        let mut ops = Ops::new();
        ops.putfh(&self.srv.uuid, ino);
        ops
    }

    fn mkdir(&self, name: &str) -> Ops {
        let mut ops = self.at(ROOT_INO);
        ops.create_dir(name.as_bytes(), 0o755);
        ops
    }

    fn write(&self, data: &[u8]) -> Ops {
        let mut ops = self.at(self.f);
        ops.write(0, FILE_SYNC4, data);
        ops
    }

    fn client(&self) -> NfsClient {
        let c = NfsClient::connect(&self.srv.addr);
        c.set_reply_timeout(TIMEOUT);
        c
    }

    /// On a connection of its own.
    fn ask(&self, ops: Ops) -> Asked {
        let mut c = self.client();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            c.send(b"ask", 0, ops.finish());
            let _ = tx.send(c.receive_any().map(|(_, status, _)| status));
        });
        Asked(rx)
    }

    /// Requests to the store so far.
    fn requests(&self) -> u64 {
        use BucketOp::{Delete, DeleteMany, Get, GetRange, Head, List, Put, PutCreate, PutIfMatch};
        let ops = [
            Delete, DeleteMany, Get, GetRange, Head, List, Put, PutCreate, PutIfMatch,
        ];
        ops.map(|op| self.net.calls(op)).iter().sum()
    }

    /// Replies that came from the log.
    fn by_log(&self) -> u64 {
        self.local.confirmed()[0]
    }

    fn by_bucket(&self) -> u64 {
        self.local.confirmed()[1]
    }

    fn refused(&self, why: &str) -> u64 {
        let all = self.local.refused();
        all.iter().find(|(w, _)| *w == why).unwrap().1
    }

    /// As everybody else sees the volume.
    fn stored(&self) -> (Fs, Manifest) {
        open_volume_read_only(self.store.clone(), "r", VolumeId(self.srv.uuid), None).unwrap()
    }

    fn newest(&self) -> Manifest {
        self.stored().1
    }

    fn has(&self, name: &str) -> bool {
        let found = self.stored().0.lookup(ROOT_INO, name.as_bytes());
        found.unwrap().is_some()
    }
}

fn admin(r: &Rig, path: &str) -> String {
    admin_call(&r.srv.shared, &format!("GET {path}"))
}

/// The answer of an admin port that serves one request.
fn admin_call(shared: &Shared, request: &str) -> String {
    use std::io::{Read, Write};
    let addr = format!("127.0.0.1:{}", common::free_port());
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| serve_metrics_until(&addr, shared, &stop));
        let begin = Instant::now();
        let mut s = loop {
            match std::net::TcpStream::connect(&addr) {
                Ok(s) => break s,
                Err(e) => assert!(begin.elapsed() < TIMEOUT, "{e}"),
            }
            std::thread::sleep(MS);
        };
        write!(s, "{request} HTTP/1.1\r\n\r\n").unwrap();
        let mut text = String::new();
        s.read_to_string(&mut text).unwrap();
        stop.store(true, SeqCst);
        text
    })
}

// -- which operations, and what they cost ------------------------------------

/// Every change that a client waits for is confirmed by a sync of the log, and
/// the store is not asked at all.
#[test]
fn the_log_confirms_every_change() {
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, patient(), PARKED);
    let mut c = r.client();
    let id = establish_client(&mut c, b"c");
    let (before, requests) = (r.newest().generation, r.requests());

    let mut all = vec![
        r.mkdir("d"),
        r.write(b"file sync"),
        r.at(r.f),
        r.at(r.f),
        r.at(r.f),
        r.at(r.f),
        r.at(ROOT_INO),
        r.at(ROOT_INO),
        r.at(ROOT_INO),
    ];
    all[2].write(8, DATA_SYNC4, b"data sync");
    all[3].write(16, UNSTABLE4, b"unstable");
    all[3].commit();
    all[4].setattr(&[(FATTR4_SIZE, common::av_u64(5))]);
    all[5].savefh();
    all[5].putfh(&r.srv.uuid, ROOT_INO);
    all[5].link(b"g");
    all[6].savefh();
    all[6].rename(b"g", b"h");
    all[7].remove(b"d");
    all[8].open_create(id, b"owner", 3, b"new", 0o644);
    let n = all.len() as u64;
    for (i, ops) in all.into_iter().enumerate() {
        let syncs = disk.syncs().1;
        c.check_ok(b"change", ops);
        assert!(disk.syncs().1 > syncs, "{i}: no sync");
        assert_eq!(r.by_log(), i as u64 + 1);
    }
    assert_eq!((r.by_bucket(), r.requests()), (0, requests));

    // Two changes in one request, and nothing that changes something.
    let mut ops = r.mkdir("e");
    ops.putfh(&r.srv.uuid, ROOT_INO);
    ops.create_dir(b"e2", 0o755);
    c.check_ok(b"two", ops);
    let syncs = disk.syncs();
    let mut ops = r.at(r.f);
    ops.write(32, UNSTABLE4, b"more");
    ops.getattr(&[FATTR4_SIZE]);
    c.check_ok(b"nobody waits", ops);
    assert_eq!((r.by_log(), disk.syncs()), (n + 1, syncs));
    assert_eq!((r.newest().generation, r.requests()), (before, requests));

    // Nothing was lost on the way.
    r.commit();
    assert!(r.has("h") && r.has("new") && r.has("e2") && !r.has("d"));
    assert_eq!(r.local.waiting(), 0);
}

/// A client that waits for the log wakes nobody who commits: that is done by the
/// clock, for many changes at once.
#[test]
fn the_log_asks_for_no_commit() {
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, patient(), ON_DEMAND);
    let before = (r.newest().generation, r.requests());
    let mut c = r.client();
    for i in 0..50 {
        c.check_ok(b"mkdir", r.mkdir(&format!("d{i}")));
    }
    assert_eq!(r.local.confirmed(), [50, 0]);
    assert_eq!((r.newest().generation, r.requests()), before);
}

/// The same at the level `s3`, whether or not there is a log: only the commit
/// confirms, and no manifest has a mark.
#[test]
fn at_s3_only_a_commit_confirms() {
    let disk = LogDisk::new();
    let with_log = LocalReplies::new(Durability::S3, patient());
    with_log.use_log(NodeLog::of(disk.log(with_log.clone())), "/the/disk");
    let without = LocalReplies::new(Durability::Local, patient());
    without.no_log("this test has none", false);
    for local in [with_log, without] {
        let r = Rig::new(&local, PARKED);
        assert!(!local.in_use() && r.sink.log().is_none());
        let waits = [r.ask(r.mkdir("d")), r.ask(r.write(b"data"))];
        waits.iter().for_each(Asked::is_silent);
        r.commit();
        waits.iter().for_each(Asked::is_ok);
        assert_eq!((local.confirmed(), disk.syncs().0), ([0, 2], 0));
        assert_eq!(r.newest().log, None);
    }
}

/// No reply before the sync has ended.
#[test]
fn a_reply_waits_for_the_sync() {
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, patient(), PARKED);
    disk.hold();
    let waits = [r.ask(r.mkdir("d")), r.ask(r.write(b"data"))];
    until("a sync", || disk.syncs().0 > 0);
    waits.iter().for_each(Asked::is_silent);
    assert_eq!((r.local.waiting(), r.by_log()), (1, 0));
    disk.let_go();
    waits.iter().for_each(Asked::is_ok);
    assert_eq!((r.local.waiting(), r.by_log()), (0, 2));
}

/// The numbers of the log, while its disk is slow and the bucket is away.
#[test]
fn the_numbers_of_the_log() {
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, patient(), PARKED);
    let value = |text: &str, name: &str| -> f64 {
        let line = text
            .lines()
            .find_map(|l| l.strip_prefix(&format!("{name} ")));
        line.unwrap_or_else(|| panic!("no {name}: {text}"))
            .parse()
            .unwrap()
    };
    let id = test_id("v");
    let age = &*format!("churnfs_volume_unsaved_seconds{{volume=\"{id}\"}}");
    let bytes = &*format!("churnfs_volume_unsaved_bytes{{volume=\"{id}\"}}");
    let before = admin(&r, "/metrics");
    assert_eq!((value(&before, age), value(&before, bytes)), (0.0, 0.0));
    r.ask(r.mkdir("d")).is_ok();
    disk.hold();
    let asked = r.ask(r.write(b"data"));
    until("a sync", || {
        let (begun, ended) = disk.syncs();
        begun > ended
    });
    std::thread::sleep(MS * 20);
    let text = admin(&r, "/metrics");
    for (name, want) in [
        ("churnfs_log_in_use", 1.0),
        ("churnfs_replies_confirmed_total{by=\"log\"}", 1.0),
        ("churnfs_replies_confirmed_total{by=\"bucket\"}", 0.0),
        ("churnfs_log_segments", 1.0),
    ] {
        assert_eq!(value(&text, name), want, "{name}");
    }
    for name in [
        "churnfs_log_syncs_total",
        "churnfs_log_changes_total",
        "churnfs_log_sync_running_seconds",
        "churnfs_log_bytes{kind=\"disk\"}",
        age,
        bytes,
    ] {
        assert!(value(&text, name) > 0.0, "{name}: {text}");
    }
    let status = admin(&r, "/status");
    assert!(
        status.contains("\nchurnfs_durability local, log in /the/disk\n"),
        "{status}"
    );
    assert!(admin(&r, "/healthz").ends_with("\r\n\r\nok\n"));
    disk.let_go();
    asked.is_ok();
    r.commit();
    let after = admin(&r, "/metrics");
    assert_eq!((value(&after, age), value(&after, bytes)), (0.0, 0.0));
}

/// Clients of 25 volumes wait while a sync is under way. One more, or two, has
/// the changes of all.
#[test]
fn one_sync_for_all_volumes() {
    let disk = LogDisk::new();
    let local = node(&disk, patient());
    let all: Vec<Rig> = (0..25)
        .map(|n| Rig::named(&format!("v{n}"), &local, PARKED))
        .collect();
    all.iter().for_each(Rig::mark);
    disk.hold();
    let waits: Vec<Asked> = all.iter().map(|r| r.ask(r.mkdir("d"))).collect();
    until("all wait", || local.waiting() == 25);
    until("the sync", || disk.syncs().0 == 1);
    disk.let_go();
    waits.iter().for_each(Asked::is_ok);
    assert!(disk.syncs().0 <= 3, "{:?}", disk.syncs());
    assert_eq!((local.waiting(), local.confirmed()), (0, [25, 0]));
}

/// An open volume that nobody uses costs no seat, no sync and no request.
#[test]
fn volumes_at_rest_cost_nothing() {
    let disk = LogDisk::new();
    let local = node(&disk, patient());
    let store = Arc::new(MemObjectStore::new());
    let net = Arc::new(FaultBucket::new(store));
    let mut servers = Vec::new();
    // Each has two descriptors, and a process on Linux has 1,024.
    for i in 0..200 {
        let vol = format!("v{i}");
        let (mut fs, sink) = create_volume(net.clone(), "r", test_id(&vol), "n1", 1 << 18).unwrap();
        no_housekeeping(&sink);
        fs.commit().unwrap();
        sink.wait_gc();
        let server = shared(fs, &sink, &local, ON_DEMAND);
        assert!(sink.log().is_some());
        servers.push(server);
    }
    let calls = || [BucketOp::Get, BucketOp::List, BucketOp::PutCreate].map(|op| net.calls(op));
    let before = calls();
    // The threads look twice meanwhile.
    std::thread::sleep(MS * 2500);
    assert_eq!((calls(), disk.syncs().0), (before, 0));
    assert_eq!((local.waiting(), local.confirmed()), (0, [0, 0]));
    assert_eq!(local.status().unwrap().0.volumes, 0);
}

// -- what the log must not confirm -------------------------------------------

/// Until a manifest has the mark, a takeover would not know that changes may be
/// missing.
#[test]
fn the_first_change_waits_for_the_mark() {
    let disk = LogDisk::new();
    let r = Rig::new(&node(&disk, patient()), PARKED);
    let first = r.ask(r.mkdir("d"));
    until("the log has it", || disk.syncs().1 > 0);
    first.is_silent();
    assert_eq!(r.newest().log, None);
    r.commit();
    first.is_ok();
    assert_eq!(r.newest().log.unwrap().seq, 1);
    assert_eq!(r.local.confirmed(), [0, 1]);
    r.ask(r.mkdir("e")).is_ok();
    assert_eq!(r.local.confirmed(), [1, 1]);
}

/// A change without a record: it and all behind it wait for a commit.
#[test]
fn a_change_beside_the_log_stops_it() {
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, patient(), PARKED);
    let slot = r.slot();
    let set = slot.fs.write().unwrap().setxattr(r.f, b"user.a", b"1");
    set.unwrap();
    let waits = [r.ask(r.mkdir("d")), r.ask(r.write(b"data"))];
    until("both wait", || {
        slot.fs.read().unwrap().last_seq() >= Some(4)
    });
    waits.iter().for_each(Asked::is_silent);
    r.commit();
    waits.iter().for_each(Asked::is_ok);
    assert_eq!(r.by_log(), 0);
    r.ask(r.mkdir("e")).is_ok();
    assert_eq!(r.by_log(), 1);
}

/// The log has the change, but the node does not know whether it still has the
/// volume: another node may have it, without this change. Once the reply waits
/// beside its connection, and once the request waits in the middle.
#[test]
fn the_ownership_is_asked_after_the_sync() {
    for inline in [false, true] {
        for taken in [false, true] {
            let disk = LogDisk::new();
            let r = Rig::marked(&disk, patient(), PARKED);
            let mut ops = r.write(b"data");
            if inline {
                // The CREATE begins only once the WRITE is confirmed.
                ops.putfh(&r.srv.uuid, ROOT_INO);
                ops.create_dir(b"d", 0o755);
            }
            disk.hold();
            let asked = r.ask(ops);
            until("it waits for the log", || r.local.waiting() == 1);
            r.sink.set_stale_bound(Some(Duration::ZERO));
            disk.let_go();
            let seqs = Some(2 + u64::from(inline));
            let slot = r.slot();
            until("it ran", || slot.fs.read().unwrap().last_seq() == seqs);
            let coord = slot.fs.read().unwrap().txg();
            until("the log has it", || Some(coord.logged_to()) == seqs);
            asked.is_silent();
            if !taken {
                r.sink.set_stale_bound(None);
                asked.is_ok();
                continue;
            }
            let (other, _next, _lease) = take_over(&r.store, "n2");
            assert!(other.lookup(ROOT_INO, b"d").unwrap().is_none());
            assert!(slot.fs.write().unwrap().commit().is_err());
            assert!(r.sink.is_fenced());
            // One change alone is refused; after two nobody can say what counts.
            let want = (!inline).then_some(NFS4ERR_DELAY);
            assert_eq!(asked.status(), want, "inline: {inline}");
        }
    }
}

/// A request of an NFSv4.1 session waits on its own thread: a WRITE within the
/// operation, a CREATE at the end. The log answers it too, and a commit if the log does
/// not.
#[test]
fn a_request_of_a_session_waits_for_the_log() {
    for (slow, names) in [(false, false), (false, true), (true, false), (true, true)] {
        let limits = Limits {
            slow: if slow { MS * 100 } else { HOUR },
            ..patient()
        };
        let disk = LogDisk::new();
        let r = Rig::marked(&disk, limits, if slow { ON_DEMAND } else { PARKED });
        let mut c = r.client();
        let mut ops = Ops::new();
        ops.exchange_id(&[1; 8], b"c");
        let Reply::ClientId(id) = c.check_ok(b"client", ops)[0] else {
            panic!("no client");
        };
        let mut ops = Ops::new();
        ops.create_session(id, 1, 1);
        let Reply::Session(id) = c.check_ok(b"session", ops)[0] else {
            panic!("no session");
        };
        let mut ops = Ops::new();
        ops.sequence(&id, 1, 0, true);
        ops.putfh(&r.srv.uuid, if names { ROOT_INO } else { r.f });
        match names {
            true => ops.create_dir(b"d", 0o755),
            false => ops.write(0, FILE_SYNC4, b"data"),
        }
        disk.hold();
        let asked = r.ask(ops);
        if !slow {
            until("it waits for the log", || r.local.waiting() == 1);
            asked.is_silent();
            disk.let_go();
        }
        asked.is_ok();
        assert_eq!(r.by_log(), u64::from(!slow));
        disk.let_go();
    }
}

/// The store is away. What a takeover could lose stays small: the log confirms
/// until the oldest change is too old, and again once the store is back.
#[test]
fn the_log_confirms_only_for_a_time() {
    let limits = Limits {
        unsaved: Duration::from_secs(3),
        ..patient()
    };
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, limits, PARKED);
    r.net.set_down(true);
    r.ask(r.mkdir("d")).is_ok();
    let log = r.sink.log().unwrap();
    until("it is old", || !log.younger_than(limits.unsaved));
    let late = r.ask(r.mkdir("e"));
    until("the log has it", || {
        let coord = r.slot().fs.read().unwrap().txg();
        coord.logged_to() == 3
    });
    late.is_silent();
    assert_eq!(r.by_log(), 1);
    r.net.set_down(false);
    r.commit();
    late.is_ok();
    r.ask(r.mkdir("g")).is_ok();
    assert_eq!(r.by_log(), 2);
}

/// The log confirms a change, and then its client is quiet. Nobody asks for a
/// commit, the interval is an hour, and still the change gets into the bucket.
#[test]
fn a_confirmed_change_does_not_wait_for_the_next_one() {
    let limits = Limits {
        unsaved: Duration::from_secs(3),
        ..patient()
    };
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, limits, ON_DEMAND);
    let asked = r.ask(r.mkdir("d"));
    asked.is_ok();
    until("the bucket has it", || r.has("d"));
    // That was no commit to clear the mark.
    assert!(r.newest().log.is_some());
    // And no more of them while nothing changes.
    let last = r.newest().generation;
    std::thread::sleep(limits.unsaved + MS * 1500);
    assert_eq!(r.newest().generation, last);
}

/// The server must not go on once a change has failed halfway, and confirms
/// nothing more, whatever the log has: here a change that waits only for the node
/// to know that it has the volume.
#[test]
fn nothing_is_confirmed_after_a_change_that_ended_halfway() {
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, patient(), PARKED);
    let slot = r.slot();
    let second = halfway::prepare(&mut slot.fs.write().unwrap());
    r.ask(r.mkdir("d")).is_ok();
    disk.hold();
    let asked = r.ask(r.mkdir("e"));
    until("it waits for the log", || r.local.waiting() == 1);
    r.sink.set_stale_bound(Some(Duration::ZERO));
    disk.let_go();
    let coord = slot.fs.read().unwrap().txg();
    let last = slot.fs.read().unwrap().last_seq();
    until("the log has it", || Some(coord.logged_to()) == last);
    asked.is_silent();
    halfway::fail(&mut slot.fs.write().unwrap(), second);
    r.sink.set_stale_bound(None);
    // DELAY if the reply was looked at between the two.
    let status = asked.status();
    assert!(
        matches!(status, Some(NFS4ERR_IO | NFS4ERR_DELAY)),
        "{status:?}"
    );
}

// -- when the log does not answer --------------------------------------------

/// The disk hangs, or the thread that writes the log is gone without a word. A
/// commit answers, which nobody would have made for an hour.
#[test]
fn a_commit_answers_if_the_log_does_not() {
    for dead in [false, true] {
        let limits = Limits {
            slow: MS * 100,
            ..patient()
        };
        let disk = LogDisk::new();
        let r = Rig::marked(&disk, limits, ON_DEMAND);
        match dead {
            true => disk.panic(),
            false => disk.hold(),
        }
        let waits = [r.ask(r.mkdir("d")), r.ask(r.write(b"data"))];
        waits.iter().for_each(Asked::is_ok);
        assert!(r.has("d"));
        assert_eq!(r.by_log(), 0);
        // In the middle of a request too.
        let mut ops = r.write(b"more");
        ops.putfh(&r.srv.uuid, ROOT_INO);
        ops.create_dir(b"e", 0o755);
        r.ask(ops).is_ok();
        assert!(r.has("e"));
        disk.let_go();
    }
}

/// Only the first who wait for a disk that hangs lose the second. The others have a
/// commit at once, until the disk answers again.
#[test]
fn a_disk_that_hangs_costs_one_wait() {
    let slow = Limits::default().slow;
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, Limits { slow, ..patient() }, ON_DEMAND);
    let levels = levels(&r.local);
    let used = levels.recv_timeout(TIMEOUT).unwrap();
    assert!(admin(&r, "/healthz").ends_with("\r\n\r\nok\n"));
    disk.hold();
    let times = [0; 6].map(|_| {
        let begin = Instant::now();
        r.ask(r.mkdir(&format!("d{}", r.by_bucket()))).is_ok();
        begin.elapsed()
    });
    // One is enough: each would wait so long if it had asked for no commit.
    assert!(times[0] >= slow, "{times:?}");
    assert!(times[1..].iter().any(|t| *t < slow), "{times:?}");
    assert_eq!(r.by_log(), 0);
    let health = admin(&r, "/healthz");
    assert!(health.starts_with("HTTP/1.1 200 "), "{health}");
    let want = "ok\nthe disk of the local log does not answer\n";
    assert!(health.ends_with(want), "{health}");
    let status = admin(&r, "/status");
    let want = format!("\nchurnfs_durability {used}, but its disk does not answer: ");
    assert!(status.contains(&want), "{status}");
    // That is no change of the level, so nothing is printed.
    let printed = levels.recv_timeout(MS * 2500);
    assert_eq!(printed, Err(mpsc::RecvTimeoutError::Timeout));

    disk.let_go();
    until("the disk answers", || r.local.trouble().is_none());
    until("the log confirms again", || {
        r.ask(r.mkdir(&format!("d{}", r.by_bucket()))).is_ok();
        r.by_log() > 0
    });
    assert!(r.local.close(TIMEOUT));
    no_more(&levels);
}

/// No space for the log: commits answer. Later there is some.
#[test]
fn a_full_disk_only_costs_time() {
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, patient(), ON_DEMAND);
    // The log has one segment of 2 MiB, and perhaps a second one is made already.
    disk.set_full(true);
    let data = vec![7; 64 << 10];
    let mut c = r.client();
    for i in 0.. {
        assert!(i < 400, "the log is not full");
        let mut ops = r.at(r.f);
        ops.write(0, FILE_SYNC4, &data);
        c.check_ok(b"write", ops);
        if r.refused("full") > 0 {
            break;
        }
    }
    assert!(r.by_bucket() > 0 && r.local.in_use());
    disk.set_full(false);
    let begin = Instant::now();
    let before = r.by_log();
    for i in 0.. {
        assert!(begin.elapsed() < TIMEOUT, "the log is not used again");
        c.check_ok(b"mkdir", r.mkdir(&format!("d{i}")));
        if r.by_log() > before {
            break;
        }
        std::thread::sleep(MS * 50);
    }
}

/// A sync fails. Nobody knows what the disk has, so the log is not used any more
/// until the next start: commits answer, and the mark goes.
#[test]
fn a_broken_disk_ends_the_level_local() {
    let disk = LogDisk::new();
    let local = node(&disk, patient());
    let all = ["v1", "v2"].map(|name| Rig::named(name, &local, ON_DEMAND));
    all.iter().for_each(Rig::mark);
    let levels = levels(&local);
    assert_eq!(
        levels.recv_timeout(TIMEOUT).unwrap(),
        "local, log in /the/disk"
    );
    disk.break_down();
    let ask = |r: &Rig| [r.ask(r.mkdir("d")), r.ask(r.write(b"data"))];
    for a in all.iter().flat_map(ask) {
        a.is_ok();
    }
    assert_eq!(local.confirmed(), [0, 4]);
    assert!(!local.in_use() && local.waiting() == 0);
    let text = local.describe();
    assert!(
        text.starts_with("s3, because the disk of the log failed: "),
        "{text}"
    );
    // Once, although all four waited for it.
    assert_eq!(levels.recv_timeout(TIMEOUT).unwrap(), text);
    no_more(&levels);
    let (samples, health) = (admin(&all[0], "/metrics"), admin(&all[0], "/healthz"));
    assert!(samples.contains("\nchurnfs_log_in_use 0\n"), "{samples}");
    let given_up = "\nchurnfs_log_refused_total{why=\"given_up\"} ";
    let n = samples
        .split(given_up)
        .nth(1)
        .and_then(|s| s.lines().next());
    assert!(n.is_some_and(|n| n != "0"), "{samples}");
    assert!(health.starts_with("HTTP/1.1 200 ") && health.contains("\r\n\r\nok\n"));
    assert!(health.contains("\nthe local log is not in use: the disk of the log failed: "));
    for r in &all {
        until("the mark is gone", || !r.sink.is_marked());
        let last = r.newest().generation;
        r.ask(r.mkdir("e")).is_ok();
        assert!(r.has("d") && r.has("e"));
        assert!(r.newest().generation > last && r.newest().log.is_none());
    }
    assert_eq!(local.confirmed(), [0, 6]);
    // A volume that is opened now does without.
    let late = Rig::new(&local, ON_DEMAND);
    late.ask(late.mkdir("d")).is_ok();
    assert!(late.sink.log().is_none() && late.newest().log.is_none());
    assert!(!local.close(TIMEOUT));
}

/// The disk fails while no client waits for the log. The server says it all the same.
#[test]
fn a_disk_that_fails_in_silence_is_told() {
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, patient(), PARKED);
    let levels = levels(&r.local);
    let used = levels.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(used, "local, log in /the/disk");
    disk.break_down();
    // Data that nobody waits for, until the log writes it on its own.
    let data = vec![1; 64 << 10];
    let mut c = r.client();
    let begin = Instant::now();
    let told = loop {
        let mut ops = r.at(r.f);
        ops.write(0, UNSTABLE4, &data);
        c.check_ok(b"data", ops);
        if let Ok(told) = levels.recv_timeout(MS * 20) {
            break told;
        }
        assert!(begin.elapsed() < TIMEOUT, "nothing is told");
    };
    let want = "s3, because the disk of the log failed: ";
    assert!(told.starts_with(want), "{told}");
    no_more(&levels);
    assert_eq!(r.local.confirmed(), [0, 0]);
    assert!(admin(&r, "/status").contains("\nchurnfs_durability s3, because "));
}

/// The log is ready some time after the volume is served.
#[test]
fn a_log_that_comes_late_is_used() {
    let disk = LogDisk::new();
    let local = LocalReplies::new(Durability::Local, patient());
    let r = Rig::new(&local, ON_DEMAND);
    let not_yet = "s3, because the log is not ready yet: changes wait for the bucket";
    assert_eq!(local.describe(), not_yet);
    let levels = levels(&local);
    r.ask(r.mkdir("a")).is_ok();
    // That is not the last word, so nothing is printed.
    let printed = levels.recv_timeout(MS * 1500);
    assert_eq!(printed, Err(mpsc::RecvTimeoutError::Timeout));
    assert!(r.newest().log.is_none());
    local.use_log(NodeLog::of(disk.log(local.clone())), "/the/disk");
    // This one finds it. The next one is the first that the log gets, and it
    // sets the mark.
    r.ask(r.mkdir("b")).is_ok();
    assert!(r.sink.log().is_some() && r.newest().log.is_none());
    r.ask(r.mkdir("c")).is_ok();
    assert_eq!(r.newest().log.unwrap().seq, 1);
    assert_eq!(local.confirmed(), [0, 3]);
    r.ask(r.mkdir("d")).is_ok();
    assert_eq!(local.confirmed(), [1, 3]);
    let used = levels.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(used, "local, log in /the/disk");
    // The end of the log at a stop is no news.
    assert!(local.close(TIMEOUT));
    no_more(&levels);
}

/// The level is printed once if there is no log, also if that turns out late.
#[test]
fn a_level_without_a_log_is_told_once() {
    let asked = LocalReplies::new(Durability::S3, patient());
    let told = levels(&asked);
    assert_eq!(told.recv_timeout(TIMEOUT).unwrap(), "s3, as asked");
    no_more(&told);
    for late in [false, true] {
        let local = LocalReplies::new(Durability::Local, patient());
        let no_log = || local.no_log("this test has none", false);
        if !late {
            no_log();
        }
        let told = levels(&local);
        if late {
            no_log();
        }
        let want = "s3, because this test has none: changes wait for the bucket";
        assert_eq!(told.recv_timeout(TIMEOUT).unwrap(), want);
        no_more(&told);
    }
}

/// The bucket has the change, but the commit is not finished here yet. The log
/// has forgotten the volume by then, and answers all the same.
#[test]
fn a_change_that_is_stored_already_is_confirmed() {
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, patient(), PARKED);
    let slot = r.slot();
    let prepared = {
        slot.fs.write().unwrap().write(r.f, 0, b"other").unwrap();
        let fs = slot.fs.read().unwrap();
        let p = fs.prepare_sync().unwrap().unwrap();
        fs.commit_handle(&p).unwrap().write().unwrap();
        p
    };
    assert_eq!(r.sink.log().unwrap().stored_to(), 2);
    let syncs = disk.syncs().0;
    let mut ops = r.at(r.f);
    ops.commit();
    r.ask(ops).is_ok();
    assert_eq!((r.by_log(), disk.syncs().0), (1, syncs));
    slot.fs.write().unwrap().finish_sync(prepared).unwrap();
}

// -- clearing the mark -------------------------------------------------------

/// One commit without a mark after a time without changes, and then no more.
#[test]
fn a_quiet_volume_loses_its_mark() {
    let limits = Limits {
        quiet: MS * 500,
        ..patient()
    };
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, limits, ON_DEMAND);
    for round in 0..2 {
        let last = r.newest().generation;
        until("the mark is gone", || !r.sink.is_marked());
        assert_eq!(r.newest().generation, last + 1);
        std::thread::sleep(MS * 2500);
        assert_eq!(r.newest().generation, last + 1);
        // Who changes nothing brings it not back.
        let mut ops = r.at(r.f);
        ops.commit();
        r.ask(ops).is_ok();
        assert!(!r.sink.is_marked());
        r.ask(r.mkdir(&format!("d{round}"))).is_ok();
        assert!(r.newest().log.is_some(), "the next change sets it");
    }
    assert_eq!(r.by_log(), 0);
}

/// Changes come just when the mark is to be cleared. Each is confirmed, and a
/// takeover at any time has it or says that something may be missing.
#[test]
fn a_change_while_the_mark_goes() {
    let limits = Limits {
        quiet: MS * 20,
        ..patient()
    };
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, limits, 20);
    let mut c = r.client();
    for i in 0..150u64 {
        let name = format!("d{i}");
        c.check_ok(b"mkdir", r.mkdir(&name));
        // Newest first: the manifest may change meanwhile, but only to have more.
        let (fs, newest) = r.stored();
        let there = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().is_some();
        assert!(there || newest.log.is_some(), "{name} is lost in silence");
        std::thread::sleep(MS * (i % 45) as u32);
    }
    let [by_log, by_bucket] = r.local.confirmed();
    assert_eq!(by_log + by_bucket, 150);
    until("the mark is gone", || !r.sink.is_marked());
    assert!(r.has("d149"));
}

/// A server that stops leaves no mark, whether it has a change to store or the
/// mark is all that is left. The next owner reports no loss.
#[test]
fn a_clean_stop_leaves_no_mark() {
    for change in [false, true] {
        let disk = LogDisk::new();
        let local = node(&disk, patient());
        let store = Arc::new(MemObjectStore::new());
        let (mut fs, sink) =
            create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 18).unwrap();
        no_housekeeping(&sink);
        let uuid = fs.uuid();
        fs.commit().unwrap();
        let shared = shared(fs, &sink, &local, PARKED);
        let slot = shared.slot();
        {
            let mut fs = slot.fs.write().unwrap();
            fs.mkdir(ROOT_INO, b"a", 0o755, 0, 0).unwrap();
            fs.commit().unwrap();
            assert!(sink.is_marked());
        }
        let listener = common::bind_free();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let s = Arc::clone(&stop);
        let server = std::thread::spawn(move || serve_concurrent_until(listener, shared, s));
        let mut c = NfsClient::connect(&addr);
        if change {
            let mut ops = Ops::new();
            ops.putfh(&uuid, ROOT_INO);
            ops.create_dir(b"d", 0o755);
            c.check_ok(b"mkdir", ops);
            assert_eq!(local.confirmed(), [1, 0]);
        } else {
            c.rpc_null();
        }
        stop.store(true, SeqCst);
        server.join().unwrap().unwrap();
        assert!(local.close(TIMEOUT));
        drop(slot);
        let (fs, next) = open_volume(store, "r", test_id("v"), "n2").unwrap();
        assert_eq!(fs.lookup(ROOT_INO, b"d").unwrap().is_some(), change);
        assert_eq!((next.last_manifest().log, next.loss()), (None, None));
    }
}

/// The store does not answer while the server stops: it says that the changes
/// are in the log, and ends with an error.
#[test]
fn a_stop_without_the_store_is_an_error() {
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, patient(), PARKED);
    let mut shared = Shared::clone(&r.srv.shared);
    shared.last_commit_limit = MS * 500;
    let stop = Arc::new(AtomicBool::new(false));
    let (s, listener) = (Arc::clone(&stop), common::bind_free());
    let server = std::thread::spawn(move || serve_concurrent_until(listener, shared, s));
    r.ask(r.mkdir("d")).is_ok();
    r.net.set_down(true);
    stop.store(true, SeqCst);
    assert!(server.join().unwrap().is_err());
    // What comes now is not confirmed, although the log would have it.
    let late = r.ask(r.mkdir("e")).status();
    assert!(late != Some(NFS4_OK), "{late:?}");
    assert!(r.local.close(TIMEOUT) && !r.has("d") && r.newest().log.is_some());
    r.net.set_down(false);
}

/// A planned move right after a change: the last manifest has the change and no
/// mark.
#[test]
fn a_planned_move_leaves_no_mark() {
    for change in [false, true] {
        let disk = LogDisk::new();
        let r = Rig::marked(&disk, patient(), PARKED);
        if change {
            r.ask(r.mkdir("d")).is_ok();
            assert_eq!(r.by_log(), 1);
        }
        {
            let slot = r.slot();
            let mut fs = slot.fs.write().unwrap();
            fs.commit().unwrap();
            slot.close_gate();
            r.sink.begin_handoff("n2").unwrap();
            fs.commit().unwrap();
        }
        assert!(r.newest().log.is_none());
        let (fs, next) = open_volume(r.store.clone(), "r", test_id("v"), "n2").unwrap();
        assert_eq!(fs.lookup(ROOT_INO, b"d").unwrap().is_some(), change);
        assert_eq!(next.loss(), None);
        assert!(r.ask(r.mkdir("e")).status() != Some(NFS4_OK));
    }
}

// -- the promise -------------------------------------------------------------

/// The call that makes a snapshot is answered by the bucket, at every level. So the
/// next owner has it, with what the log alone had confirmed before, although this
/// node and its disk are gone right after the answer.
#[test]
fn a_snapshot_is_there_without_the_log() {
    let disk = LogDisk::new();
    let r = Rig::marked(&disk, patient(), ON_DEMAND);
    r.ask(r.mkdir("d")).is_ok();
    assert!(r.by_log() == 1 && !r.has("d"));
    r.net.set_down(true);
    let shared = Shared::clone(&r.srv.shared);
    let (tx, answer) = mpsc::channel();
    std::thread::spawn(move || {
        let call = format!("POST /snapshot/create?name=s&id={:032x}", 1);
        let text = loop {
            let text = admin_call(&shared, &call);
            if !text.starts_with("HTTP/1.1 503 ") {
                break text;
            }
        };
        let _ = tx.send(text);
    });
    let slot = r.slot();
    let snaps = || slot.fs.read().unwrap().snapshot_list().unwrap().len();
    until("it is made", || snaps() == 1);
    let early = answer.recv_timeout(MS * 200);
    assert_eq!(early, Err(mpsc::RecvTimeoutError::Timeout));
    r.net.set_down(false);
    let text = answer.recv_timeout(TIMEOUT).unwrap();
    assert!(text.starts_with("HTTP/1.1 200 "), "{text}");
    r.net.set_down(true);

    let (fs, _sink, _lease) = take_over(&r.store, "n2");
    let all = fs.snapshot_list().unwrap();
    assert!(all.len() == 1 && all[0].1 == b"s");
    assert!(fs.lookup(ROOT_INO, b"d").unwrap().is_some());
}

/// Clients make changes, some commits are stored, and the process dies. The
/// next start, which the test plays, repeats the log: everything that was
/// confirmed is there.
#[test]
fn what_was_confirmed_survives_a_crash() {
    let disk = SimDisk::new(1);
    let options = LogOptions {
        size: 256 << 20,
        may_vanish: true,
    };
    let open = |last: Option<LastBeat>, local: &Arc<LocalReplies>| {
        let dir = LogDir::on(Arc::new(disk.clone()), &options).unwrap();
        dir.recover(last, local.clone()).unwrap()
    };
    let local = LocalReplies::new(Durability::Local, Limits::default());
    let log = Arc::new(open(None, &local).0);
    local.use_log(NodeLog::of(Arc::clone(&log)), "/the/disk");
    let r = Rig::new(&local, 30);
    let store = r.store.clone();
    let dead = Arc::new(AtomicBool::new(false));
    let clients: Vec<_> = (0..4)
        .map(|w| {
            let (mut c, uuid, dead) = (r.client(), r.srv.uuid, Arc::clone(&dead));
            std::thread::spawn(move || {
                let mut told = Vec::new();
                for i in 0.. {
                    // One to four in a request, with one reply for all.
                    let names = (0..1 + i % 4).map(|n| format!("d{w}-{i}-{n}"));
                    let names: Vec<String> = names.collect();
                    let mut ops = Ops::new();
                    for name in &names {
                        ops.putfh(&uuid, ROOT_INO);
                        ops.create_dir(name.as_bytes(), 0o755);
                    }
                    let (status, _) = c.call(b"mkdir", ops);
                    // What comes after the crash is no reply.
                    if dead.load(SeqCst) {
                        break;
                    }
                    assert_eq!(status, NFS4_OK);
                    told.extend(names);
                }
                told
            })
        })
        .collect();
    until("changes", || r.by_log() > 200);
    // No commit arrives from here on, and the log goes on alone.
    r.net.set_down(true);
    let before = r.by_log();
    until("more changes", || r.by_log() > before + 50);
    dead.store(true, SeqCst);
    let told: Vec<String> = clients
        .into_iter()
        .flat_map(|c| c.join().unwrap())
        .collect();
    let beat = LastBeat {
        log: log.id(),
        synced: log.synced(),
        crc: 0,
    };
    let newest = r.newest();
    let (volume, id) = (r.srv.uuid, log.id());
    let mark = newest.log.expect("a mark");
    assert_eq!((mark.log, mark.epoch), (id, newest.epoch));
    // The server has nothing to send any more, and the disk loses what was not
    // synced.
    drop((r, log, local));
    disk.power_cut();

    let next = LocalReplies::new(Durability::Local, Limits::default());
    let (log, found) = open(Some(beat), &next);
    let of_volume = |f: &&Found| f.volume == volume && f.epoch == mark.epoch;
    let f = found.volumes.iter().find(of_volume).expect("records");
    // By another name: this one has no log, and a node without its log is refused.
    let (mut fs, _sink, _lease) = take_over(&store, "n2");
    let there = |fs: &Fs| {
        let has = |n: &&String| fs.lookup(ROOT_INO, n.as_bytes()).unwrap().is_some();
        told.iter().filter(has).count()
    };
    assert!(there(&fs) + 50 <= told.len(), "the bucket had it all");
    let from = LogPosition {
        seq: mark.seq,
        change: mark.change,
    };
    fs.begin_replay(from).unwrap();
    let mut each = |seq, record: &[u8]| fs.replay(seq, record).is_ok();
    log.read(volume, f.log, f.epoch, from.seq + 1, &mut each)
        .unwrap();
    assert!(fs.end_replay().unwrap() >= 50);
    assert_eq!(there(&fs), told.len());
}
