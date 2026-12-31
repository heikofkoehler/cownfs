//! P88: an outage of the object store causes delays, but no errors and no
//! lost locks (docs/architecture.md, "When the store does not answer").

#[path = "common/mod.rs"]
mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{
    FATTR4_CHANGE, FATTR4_SIZE, FILE_SYNC4, NFS4ERR_DELAY, NFS4ERR_DENIED, NFS4ERR_IO,
    NFS4ERR_NOENT, NFS4_OK, UNSTABLE4, WRITE_LT,
};
use churnfs_nfs::server::{serve_concurrent_until, Shared};
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, BucketOp, Fault, FaultBucket,
    GcPolicy, MemObjectStore, ObjectVolume,
};
use common::{establish_client, NfsClient, Ops, Reply, TestServer};

/// Nothing here takes this long unless it hangs.
const TIMEOUT: Duration = Duration::from_secs(20);
const SEGMENT: &str = "/seg/";
const MANIFEST: &str = "/manifest/";
const LEN: usize = 3 * 4096;

/// A server of a volume with the files f0, f1, ... (LEN bytes, each with its
/// number) and the snapshot "s", over a store that can fail. Nothing of the
/// volume is cached.
struct Rig {
    store: Arc<MemObjectStore>,
    net: Arc<FaultBucket>,
    sink: Arc<ObjectVolume>,
    srv: TestServer,
    inos: Vec<u64>,
    /// Changes that stopped halfway.
    halves: Arc<AtomicUsize>,
}

impl Rig {
    fn new(n: usize) -> Rig {
        Self::with(n, true)
    }

    fn with(n: usize, cold: bool) -> Rig {
        let store = Arc::new(MemObjectStore::new());
        let (mut fs, sink) = create_volume(store.clone(), "r", "v", "n1", 1 << 18).unwrap();
        let mut inos = Vec::new();
        for i in 0..n {
            let name = format!("f{i}");
            let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
            fs.write(ino, 0, &[i as u8; LEN]).unwrap();
            inos.push(ino);
        }
        fs.snapshot_create(b"s").unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
        drop((fs, sink));

        let net = Arc::new(FaultBucket::new(store.clone()));
        let (fs, sink) = open_volume(net.clone(), "r", "v", "n1").unwrap();
        sink.set_gc_policy(GcPolicy {
            idle_commit_interval: Duration::from_secs(3600),
            compact_live_percent: 0,
            ..sink.gc_policy()
        });
        sink.wait_gc();
        if cold {
            sink.device().set_cache_segments(0);
            fs.set_node_cache_cap(1);
        }
        let uuid = fs.uuid();
        let shared = Shared::new_volume(fs, sink.clone());
        shared.set_txg_interval_ms(10);
        let halves = Arc::new(AtomicUsize::new(0));
        let h = halves.clone();
        shared.set_on_half_applied(Arc::new(move |_: &str| {
            h.fetch_add(1, SeqCst);
        }));
        Rig {
            store,
            net,
            sink,
            srv: common::spawn_shared(shared, uuid),
            inos,
            halves,
        }
    }

    fn client(&self) -> NfsClient {
        let c = NfsClient::connect(&self.srv.addr);
        c.set_reply_timeout(Duration::from_secs(300));
        c
    }

    /// A PUTFH of `ino` to continue.
    fn at(&self, ino: u64) -> Ops {
        at(&self.srv.uuid, ino)
    }

    fn write(&self, i: usize, data: &[u8]) -> Ops {
        let mut ops = self.at(self.inos[i]);
        ops.write(0, FILE_SYNC4, data);
        ops
    }

    fn read(&self, i: usize) -> Ops {
        let mut ops = self.at(self.inos[i]);
        ops.read(0, LEN as u32);
        ops
    }

    /// Run `call` on a thread and a connection of its own.
    fn start<T: Send + 'static>(
        &self,
        call: impl FnOnce(&mut NfsClient) -> T + Send + 'static,
    ) -> mpsc::Receiver<T> {
        let mut c = self.client();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(call(&mut c));
        });
        rx
    }

    /// Forget the nodes read so far.
    fn forget(&self) {
        let slot = self.srv.shared.slot();
        slot.fs.read().unwrap().set_node_cache_cap(1);
    }

    /// Stop the server and check what is stored.
    fn stop(self) -> churnfs_core::engine::Fs {
        self.net.heal();
        drop(self.srv);
        assert_eq!(self.halves.load(SeqCst), 0, "a change stopped halfway");
        let (fs, _) = open_volume_read_only(self.store, "r", "v", None).unwrap();
        fs.check().unwrap();
        fs
    }
}

fn at(uuid: &[u8; 16], ino: u64) -> Ops {
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops
}

/// Send `ops` again on NFS4ERR_DELAY, as the Linux client does.
fn patient(c: &mut NfsClient, ops: impl Fn() -> Ops) -> (u32, Vec<Reply>) {
    loop {
        let (status, replies) = c.call(b"patient", ops());
        if status != NFS4ERR_DELAY {
            return (status, replies);
        }
        assert_eq!(replies.len(), 1, "the client counts what ran: {replies:?}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn data(replies: &[Reply]) -> &[u8] {
    match replies.last() {
        Some(Reply::Read { data, .. }) => data,
        r => panic!("no data: {r:?}"),
    }
}

fn get<T>(rx: &mpsc::Receiver<T>, limit: Duration, what: &str) -> T {
    rx.recv_timeout(limit)
        .unwrap_or_else(|_| panic!("no answer: {what}"))
}

/// Open f`i` and lock all of it.
fn lock(c: &mut NfsClient, r: &Rig, id: u64, i: usize) -> [u8; 16] {
    let mut ops = r.at(ROOT_INO);
    ops.open_nocreate(id, b"owner", 3, format!("f{i}").as_bytes());
    let res = c.check_ok(b"open", ops);
    let Reply::Open { stateid } = res[1] else {
        panic!("{res:?}");
    };
    stateid
}

fn try_lock(c: &mut NfsClient, r: &Rig, id: u64, i: usize, open: &[u8; 16]) -> u32 {
    let mut ops = r.at(r.inos[i]);
    ops.lock_new(id, WRITE_LT, 0, u64::MAX, open, b"lock");
    c.call(b"lock", ops).0
}

// -- the rule ----------------------------------------------------------------

/// The store is away for `outage`, longer than the lease. Every request ends
/// well, every change is there once, and the lock stays with its holder.
fn nobody_notices(outage: Duration, lease: Duration) {
    let r = Rig::new(6);
    r.srv.shared.state.set_lease(lease);
    let uuid = r.srv.uuid;
    let (mut one, mut two) = (r.client(), r.client());
    let id1 = establish_client(&mut one, b"one");
    let id2 = establish_client(&mut two, b"two");
    let open1 = lock(&mut one, &r, id1, 0);
    let open2 = lock(&mut two, &r, id2, 0);
    assert_eq!(try_lock(&mut one, &r, id1, 0, &open1), NFS4_OK);

    r.net.set_down(true);
    let begin = Instant::now();
    let mut waiting = Vec::new();
    let mut send = |what: &'static str, ops: Box<dyn Fn() -> Ops + Send>| {
        waiting.push((what, r.start(move |c| patient(c, ops))));
    };
    let inos = r.inos.clone();
    let i1 = inos[1];
    send(
        "WRITE",
        Box::new(move || {
            let mut ops = at(&uuid, i1);
            ops.write(0, FILE_SYNC4, b"synced");
            ops
        }),
    );
    let i2 = inos[2];
    send(
        "COMMIT",
        Box::new(move || {
            let mut ops = at(&uuid, i2);
            ops.write(0, UNSTABLE4, b"committed");
            ops.commit();
            ops
        }),
    );
    let root = move || at(&uuid, ROOT_INO);
    send(
        "CREATE",
        Box::new(move || {
            let mut ops = root();
            ops.create_dir(b"d", 0o755);
            ops
        }),
    );
    send(
        "REMOVE",
        Box::new(move || {
            let mut ops = root();
            ops.remove(b"f3");
            ops
        }),
    );
    send(
        "RENAME",
        Box::new(move || {
            let mut ops = root();
            ops.savefh();
            ops.rename(b"f4", b"g4");
            ops
        }),
    );
    let i5 = inos[5];
    send(
        "READ",
        Box::new(move || {
            let mut ops = at(&uuid, i5);
            ops.read(0, LEN as u32);
            ops
        }),
    );
    // The first client has one connection: behind this WRITE its RENEW
    // waits.
    let mut ops = r.at(inos[0]);
    ops.write(0, FILE_SYNC4, b"locked");
    one.send_raw(b"behind", 0, ops.finish());

    let over = Arc::new(AtomicBool::new(false));
    let healer = {
        let (net, over) = (r.net.clone(), over.clone());
        std::thread::spawn(move || {
            std::thread::sleep(outage);
            over.store(true, SeqCst);
            net.set_down(false);
        })
    };
    // The second client wants the lock all the time. A new client makes the
    // server look for leases that ended.
    let mut other = r.client();
    while !over.load(SeqCst) || begin.elapsed() < outage + lease / 2 {
        let status = try_lock(&mut two, &r, id2, 0, &open2);
        assert!(
            [NFS4ERR_DENIED, NFS4ERR_DELAY].contains(&status),
            "status {status} after {:?}",
            begin.elapsed()
        );
        establish_client(&mut other, b"other");
        std::thread::sleep(Duration::from_millis(50));
    }
    healer.join().unwrap();
    let limit = TIMEOUT;
    let (status, replies) = one.receive().expect("the connection stays");
    assert_eq!(status, NFS4_OK, "{replies:?}");
    let mut renew = Ops::new();
    renew.renew(id1);
    one.check_ok(b"renew", renew);
    for (what, rx) in &waiting {
        let (status, replies) = get(rx, limit, what);
        assert_eq!(status, NFS4_OK, "{what}: {replies:?}");
        if *what == "READ" {
            assert_eq!(data(&replies), [5; LEN]);
        }
    }
    assert_eq!(try_lock(&mut two, &r, id2, 0, &open2), NFS4ERR_DENIED);

    drop((one, two, other));
    let fs = r.stop();
    let has = |name: &str| fs.lookup(ROOT_INO, name.as_bytes()).unwrap().is_some();
    assert!(has("d") && has("g4") && !has("f3") && !has("f4"));
    assert_eq!(fs.read(inos[0], 0, 6).unwrap(), b"locked");
    assert_eq!(fs.read(inos[1], 0, 6).unwrap(), b"synced");
    assert_eq!(fs.read(inos[2], 0, 9).unwrap(), b"committed");
}

#[test]
fn an_outage_is_a_delay() {
    nobody_notices(Duration::from_secs(5), Duration::from_secs(1));
}

#[test]
#[ignore = "takes two minutes"]
fn an_outage_of_two_minutes_is_a_delay() {
    nobody_notices(Duration::from_secs(120), Duration::from_secs(10));
}

/// Without an outage the lease of a client that is gone ends as always, also
/// while others write.
#[test]
fn a_dead_client_loses_its_lock() {
    let r = Rig::new(2);
    let lease = Duration::from_secs(1);
    r.srv.shared.state.set_lease(lease);
    let (mut one, mut two) = (r.client(), r.client());
    let id1 = establish_client(&mut one, b"one");
    let id2 = establish_client(&mut two, b"two");
    let open1 = lock(&mut one, &r, id1, 0);
    let open2 = lock(&mut two, &r, id2, 0);
    assert_eq!(try_lock(&mut one, &r, id1, 0, &open1), NFS4_OK);
    drop(one);
    let mut other = r.client();
    let begin = Instant::now();
    while try_lock(&mut two, &r, id2, 0, &open2) != NFS4_OK {
        // A new client makes the server look for leases that ended.
        establish_client(&mut other, b"other");
        assert!(begin.elapsed() < lease * 3, "the lock is still held");
        let mut renew = Ops::new();
        renew.renew(id2);
        two.check_ok(b"renew", renew);
        assert_eq!(two.call(b"write", r.write(1, b"x")).0, NFS4_OK);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(begin.elapsed() > lease / 2);
}

// -- commits -----------------------------------------------------------------

#[test]
fn a_commit_is_repeated_until_it_works() {
    let r = Rig::new(1);
    for n in 1..=5 {
        r.net
            .fail_nth(BucketOp::PutCreate, MANIFEST, n, Fault::Before);
    }
    let (status, _) = r.client().call(b"write", r.write(0, b"data"));
    assert_eq!(status, NFS4_OK);
    let ino = r.inos[0];
    assert_eq!(r.stop().read(ino, 0, 4).unwrap(), b"data");
}

/// The store has the commit, but its reply was lost and nothing answers for
/// a while. It is found then, not made again.
#[test]
fn a_lost_reply_and_an_outage_make_one_generation() {
    let r = Rig::new(1);
    let before = r.sink.last_manifest().generation;
    r.net
        .fail_nth(BucketOp::PutCreate, MANIFEST, 1, Fault::After);
    r.net.fail_nth(BucketOp::Get, MANIFEST, 1, Fault::Before);
    let ops = r.write(0, b"data");
    let answer = r.start(move |c| c.call(b"write", ops).0);
    let stored = format!("r/vol/v/manifest/{:020}", before + 1);
    let begin = Instant::now();
    while r.store.get(&stored).unwrap().is_none() {
        assert!(begin.elapsed() < TIMEOUT);
        std::thread::sleep(Duration::from_millis(1));
    }
    r.net.set_down(true);
    assert!(answer.recv_timeout(Duration::from_secs(1)).is_err());
    r.net.heal();
    assert_eq!(get(&answer, TIMEOUT, "WRITE"), NFS4_OK);
    assert_eq!(r.sink.last_manifest().generation, before + 1);
    let ino = r.inos[0];
    assert_eq!(r.stop().read(ino, 0, 4).unwrap(), b"data");
}

/// Another node takes the volume over during the outage.
#[test]
fn a_new_owner_ends_the_wait() {
    let r = Rig::with(2, false);
    let copy = MemObjectStore::new();
    for k in r.store.object_keys() {
        copy.put(&k, r.store.get(&k).unwrap().unwrap()).unwrap();
    }
    let (other, sink) = open_volume(Arc::new(copy), "r", "v", "n2").unwrap();
    let taken = sink.last_manifest();
    drop(other);

    r.net.set_down(true);
    let write = r.write(0, b"lost");
    let write = r.start(move |c| c.call(b"write", write));
    let mut commit = r.at(r.inos[1]);
    commit.commit();
    let commit = r.start(move |c| c.call(b"commit", commit));
    assert!(write.recv_timeout(Duration::from_millis(1500)).is_err());
    let key = format!("r/vol/v/manifest/{:020}", taken.generation);
    r.store.put_create(&key, taken.encode()).unwrap();
    r.net.set_down(false);
    // The commit is tried again after at most 3.2 s, then 2 s.
    for answer in [write, commit] {
        let (status, replies) = get(&answer, Duration::from_secs(6), "after the takeover");
        assert_eq!((status, replies.len()), (NFS4ERR_DELAY, 1), "{replies:?}");
    }
    assert_eq!(r.halves.load(SeqCst), 0);
}

// -- reads -------------------------------------------------------------------

/// A READ is not kept waiting, and the DELAY is not what a repeated request
/// gets later.
#[test]
fn a_read_in_an_outage_is_delayed() {
    let r = Rig::new(1);
    let mut c = r.client();
    r.net.set_down(true);
    let (status, replies) = c.call_with_xid(b"read", r.read(0).finish(), 77);
    assert_eq!((status, replies.len()), (NFS4ERR_DELAY, 1), "{replies:?}");
    r.net.heal();
    let (status, replies) = c.call_with_xid(b"read", r.read(0).finish(), 77);
    assert_eq!(status, NFS4_OK);
    assert_eq!(data(&replies), [0; LEN]);
}

/// Any one GET of a request fails: the answer is NFS4ERR_DELAY for the first
/// operation, or the right one. Not a stale handle, a missing entry or a
/// handle without a generation.
#[test]
fn a_look_up_never_gives_a_wrong_answer() {
    let r = Rig::new(3);
    let uuid = r.srv.uuid;
    let mut c = r.client();
    let requests: [(&str, Box<dyn Fn() -> Ops>); 6] = [
        (
            "GETATTR",
            Box::new(|| {
                let mut ops = r.at(r.inos[1]);
                ops.getattr(&[FATTR4_SIZE, FATTR4_CHANGE]);
                ops.getfh();
                ops
            }),
        ),
        (
            "LOOKUP",
            Box::new(|| {
                let mut ops = Ops::new();
                ops.putrootfh();
                ops.lookup(b"f2");
                ops.getfh();
                ops
            }),
        ),
        (
            "a snapshot",
            Box::new(|| {
                let mut ops = at(&uuid, ROOT_INO);
                ops.lookup(b".snapshots");
                ops.lookup(b"s");
                ops.lookup(b"f2");
                ops.getattr(&[FATTR4_SIZE]);
                ops
            }),
        ),
        (
            "READDIR",
            Box::new(|| {
                let mut ops = at(&uuid, ROOT_INO);
                ops.readdir(0, 8192, &[FATTR4_SIZE]);
                ops
            }),
        ),
        (
            "the snapshots",
            Box::new(|| {
                let mut ops = at(&uuid, ROOT_INO);
                ops.lookup(b".snapshots");
                ops.readdir(0, 8192, &[FATTR4_SIZE]);
                ops
            }),
        ),
        ("READ", Box::new(|| r.read(2))),
    ];
    for (what, ops) in &requests {
        let want = format!("{:?}", c.check_ok(b"want", ops()));
        let mut delayed = 0;
        for n in 1.. {
            let before = r.net.calls(BucketOp::Get);
            r.forget();
            r.net.fail_nth(BucketOp::Get, SEGMENT, n, Fault::Before);
            let (status, replies) = c.call(b"look", ops());
            let made = (r.net.calls(BucketOp::Get) - before) as usize;
            r.net.heal();
            if status == NFS4ERR_DELAY {
                assert_eq!(replies.len(), 1, "{what}, GET {n}: {replies:?}");
                delayed += 1;
            } else {
                assert_eq!(format!("{replies:?}"), want, "{what}, GET {n}");
            }
            if made < n {
                break;
            }
        }
        assert!(delayed > 0, "{what} made no GET");
    }
}

/// An OPEN that failed for the store would count for the sequence number of
/// its owner. It waits, or nothing of it runs.
#[test]
fn an_open_can_be_repeated() {
    let r = Rig::new(1);
    let mut c = r.client();
    let id = establish_client(&mut c, b"c");
    for n in 1.. {
        let before = r.net.calls(BucketOp::Get);
        r.forget();
        r.net.fail_nth(BucketOp::Get, SEGMENT, n, Fault::Before);
        let owner = format!("owner {n}");
        let (status, replies) = patient(&mut c, || {
            let mut ops = r.at(ROOT_INO);
            ops.open_nocreate(id, owner.as_bytes(), 1, b"f0");
            ops.getfh();
            ops
        });
        assert_eq!(status, NFS4_OK, "GET {n}: {replies:?}");
        let made = (r.net.calls(BucketOp::Get) - before) as usize;
        r.net.heal();
        if made < n {
            assert!(n > 2);
            break;
        }
    }
}

/// Damaged data does not get better: an error at once.
#[test]
fn damage_is_an_error() {
    let r = Rig::new(1);
    let mut c = r.client();
    let mut damaged = 0;
    for key in r.store.object_keys() {
        if key.contains(SEGMENT) {
            let mut raw = r.store.get(&key).unwrap().unwrap();
            let at = raw.len() / 2;
            raw[at] ^= 0xff;
            r.store.put(&key, raw).unwrap();
            damaged += 1;
        }
    }
    assert!(damaged > 0);
    let begin = Instant::now();
    let (status, _) = c.call(b"read", r.read(0));
    assert_eq!(status, NFS4ERR_IO);
    assert!(begin.elapsed() < Duration::from_secs(1));
}

// -- ownership ---------------------------------------------------------------

/// While a READ hangs, the node can no longer be sure that it owns the
/// volume. What it read may be old.
#[test]
fn a_read_that_hung_is_not_answered_without_the_volume() {
    let r = Rig::new(1);
    let ops = r.read(0);
    r.net.set_delay(BucketOp::Get, Duration::from_millis(300));
    let answer = r.start(move |c| c.call(b"read", ops));
    std::thread::sleep(Duration::from_millis(200));
    r.sink.set_stale_bound(Some(Duration::ZERO));
    let (status, replies) = get(&answer, TIMEOUT, "READ");
    assert_eq!((status, replies.len()), (NFS4ERR_DELAY, 1), "{replies:?}");
    r.net.heal();
    r.sink.set_stale_bound(None);
    let (_, replies) = r.client().call(b"read", r.read(0));
    assert_eq!(data(&replies), [0; LEN]);
}

/// The same for a change: it may be lost, so the answer waits until the node
/// knows.
#[test]
fn a_change_is_answered_once_the_node_has_the_volume() {
    let r = Rig::new(1);
    let mut ops = r.at(ROOT_INO);
    ops.create_dir(b"d", 0o755);
    r.net.set_delay(BucketOp::Get, Duration::from_millis(300));
    let answer = r.start(move |c| c.call(b"mkdir", ops).0);
    std::thread::sleep(Duration::from_millis(200));
    r.sink.set_stale_bound(Some(Duration::ZERO));
    r.net.heal();
    assert!(answer.recv_timeout(Duration::from_millis(1500)).is_err());
    r.sink.set_stale_bound(None);
    assert_eq!(get(&answer, TIMEOUT, "CREATE"), NFS4_OK);
}

// -- the end of a wait -------------------------------------------------------

/// Nobody waits for a client that closed its connection.
#[test]
fn a_closed_connection_ends_the_wait() {
    let r = Rig::new(1);
    r.net.set_delay(BucketOp::PutCreate, Duration::from_secs(5));
    let mut c = r.client();
    c.send_raw(b"write", 0, r.write(0, b"data").finish());
    let active = || r.srv.shared.connections.active();
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(active(), 1);
    drop(c);
    let begin = Instant::now();
    while active() > 0 {
        assert!(begin.elapsed() < Duration::from_secs(2), "still waiting");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A server that stops in an outage ends in time, says that something is
/// lost, and answers nothing it cannot keep.
#[test]
fn a_shutdown_in_an_outage_ends() {
    let store = Arc::new(MemObjectStore::new());
    let net = Arc::new(FaultBucket::new(store.clone()));
    let (fs, sink) = create_volume(net.clone(), "r", "v", "n1", 1 << 18).unwrap();
    let mut shared = Shared::new_volume(fs, sink);
    shared.last_commit_limit = Duration::from_secs(1);
    let slot = shared.slot();
    net.set_down(true);
    let mut fs = slot.fs.write().unwrap();
    fs.create(ROOT_INO, b"lost", 0o644, 0, 0).unwrap();
    drop(fs);
    let listener = std::net::TcpListener::bind(("127.0.0.1", common::free_port())).unwrap();
    let begin = Instant::now();
    let served = serve_concurrent_until(listener, shared, Arc::new(AtomicBool::new(true)));
    assert!(served.is_err(), "the lost change was not reported");
    let took = begin.elapsed();
    assert!(took < Duration::from_secs(5), "{took:?}");
    let (fs, _) = open_volume_read_only(store, "r", "v", None).unwrap();
    assert!(fs.lookup(ROOT_INO, b"lost").unwrap().is_none());
}

/// What waits is counted for the operator.
#[test]
fn waits_are_counted() {
    let r = Rig::with(1, false);
    let health = r.srv.shared.state.health().clone();
    assert_eq!(health.waits(), 0);
    r.net.set_down(true);
    let ops = r.write(0, b"data");
    let answer = r.start(move |c| c.call(b"write", ops).0);
    let begin = Instant::now();
    // The commit and the WRITE.
    while health.waits() < 2 {
        assert!(begin.elapsed() < TIMEOUT);
        std::thread::sleep(Duration::from_millis(10));
    }
    r.net.heal();
    assert_eq!(get(&answer, TIMEOUT, "WRITE"), NFS4_OK);
    while health.waits() > 0 {
        assert!(begin.elapsed() < TIMEOUT);
        std::thread::sleep(Duration::from_millis(10));
    }
    let mut ops = r.at(ROOT_INO);
    ops.lookup(b"nothing");
    assert_eq!(r.client().call(b"lookup", ops).0, NFS4ERR_NOENT);
}
