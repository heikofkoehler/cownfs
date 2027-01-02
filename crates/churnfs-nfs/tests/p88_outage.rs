//! P88: an outage of the object store causes delays, but no errors and no
//! lost locks (docs/architecture.md, "When the store does not answer"). An
//! object that is missing is no outage, and an error.

#[path = "common/mod.rs"]
mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::checksum::checksum32;
use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_core::txg::Synced;
use churnfs_nfs::nfs4::{
    FATTR4_CHANGE, FATTR4_RDATTR_ERROR, FATTR4_SIZE, FILE_SYNC4, NFS4ERR_DELAY, NFS4ERR_DENIED,
    NFS4ERR_EXIST, NFS4ERR_IO, NFS4ERR_NOENT, NFS4_OK, UNSTABLE4, WRITE_LT,
};
use churnfs_nfs::server::{serve_concurrent_until, Shared};
use churnfs_object::keys::test_id;
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, BucketOp, Fault, FaultBucket,
    GcPolicy, MemObjectStore, ObjectVolume,
};
use common::{establish_client, NfsClient, Ops, Reply, TestServer};

/// Nothing here takes this long unless it hangs.
const TIMEOUT: Duration = Duration::from_secs(20);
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
        let (mut fs, sink) =
            create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 18).unwrap();
        let mut inos = Vec::new();
        for i in 0..n {
            let name = format!("f{i}");
            let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
            fs.write(ino, 0, &[i as u8; LEN]).unwrap();
            inos.push(ino);
        }
        fs.snapshot_create(b"s").unwrap();
        // What is above is in a pack with the segment of the next file.
        fs.debug_close_segment();
        fs.create(ROOT_INO, b"last", 0o644, 0, 0).unwrap();
        fs.commit().unwrap();
        assert!(sink.stats().packs > 0);
        sink.wait_gc();
        drop((fs, sink));

        let net = Arc::new(FaultBucket::new(store.clone()));
        let (fs, sink) = open_volume(net.clone(), "r", test_id("v"), "n1").unwrap();
        sink.set_gc_policy(GcPolicy {
            idle_commit_interval: Duration::from_secs(3600),
            compact_live_percent: 0,
            ..sink.gc_policy()
        });
        sink.wait_gc();
        if cold {
            sink.device().set_cache_segments(0);
            fs.set_node_cache_cap(1);
        } else {
            // Reads everything.
            fs.check().unwrap();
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

    /// The keys of the objects with blocks.
    fn objects(&self) -> Vec<String> {
        let mut all = self.store.object_keys();
        all.retain(|k| k.contains("/seg/") || k.contains("/pack/"));
        all
    }

    /// Delete an object, and return its content.
    fn take(&self, key: &str) -> Vec<u8> {
        let raw = self.store.get(key).unwrap().unwrap();
        self.store.delete(key).unwrap();
        raw
    }

    /// What an operator sees of missing objects.
    fn missing_reads(&self) -> u64 {
        let mut text = String::new();
        churnfs_nfs::metrics::render_waits(self.srv.shared.state.health(), &mut text);
        let name = "\nchurnfs_missing_object_reads_total ";
        let (_, n) = text.split_once(name).expect("the metric");
        n.trim().parse::<u64>().unwrap()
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
        let (fs, _) = open_volume_read_only(self.store, "r", test_id("v"), None).unwrap();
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
    let name = format!("f{i}");
    ops.open_nocreate(id, name.as_bytes(), 3, name.as_bytes());
    let res = c.check_ok(b"open", ops);
    let Reply::Open { stateid } = res[1] else {
        panic!("{res:?}");
    };
    stateid
}

fn try_lock(c: &mut NfsClient, r: &Rig, id: u64, i: usize, open: &[u8; 16]) -> u32 {
    let mut ops = r.at(r.inos[i]);
    ops.lock_new(2, id, WRITE_LT, 0, u64::MAX, open, b"lock");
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
    // The first client has one connection, and sends no RENEW while this
    // WRITE waits.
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

/// Commits that take longer than the lease are no outage. Others write all
/// the time, and the lock of a dead client is still freed.
fn slow_commits(interval_ms: u64, put: Duration) {
    let r = Rig::with(5, false);
    r.srv.shared.set_txg_interval_ms(interval_ms);
    r.net.set_delay(BucketOp::PutCreate, put);
    let (mut one, mut two) = (r.client(), r.client());
    let id1 = establish_client(&mut one, b"one");
    let id2 = establish_client(&mut two, b"two");
    let open1 = lock(&mut one, &r, id1, 0);
    let open2 = lock(&mut two, &r, id2, 0);
    let end = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (2..5)
        .map(|i| {
            let (uuid, ino, end) = (r.srv.uuid, r.inos[i], end.clone());
            r.start(move |c| {
                let mut n = 0;
                while !end.load(SeqCst) {
                    let mut ops = at(&uuid, ino);
                    ops.write(0, FILE_SYNC4, b"x");
                    c.check_ok(b"write", ops);
                    n += 1;
                }
                n
            })
        })
        .collect();
    // Now all of them wait for a commit.
    std::thread::sleep(Duration::from_millis(2500));
    r.srv.shared.state.set_lease(Duration::from_secs(1));
    let mut renew = Ops::new();
    renew.renew(id2);
    two.check_ok(b"renew", renew);
    assert_eq!(try_lock(&mut one, &r, id1, 0, &open1), NFS4_OK);
    drop(one);
    let mut other = r.client();
    let begin = Instant::now();
    while try_lock(&mut two, &r, id2, 0, &open2) != NFS4_OK {
        establish_client(&mut other, b"other");
        assert!(begin.elapsed() < TIMEOUT, "the lock is still held");
        let mut renew = Ops::new();
        renew.renew(id2);
        two.check_ok(b"renew", renew);
        std::thread::sleep(Duration::from_millis(20));
    }
    let took = begin.elapsed();
    assert!(took < Duration::from_secs(3), "{took:?}");
    end.store(true, SeqCst);
    for w in writers {
        assert!(get(&w, TIMEOUT, "WRITE") > 0);
    }
}

#[test]
fn rare_commits_keep_no_lease() {
    slow_commits(2500, Duration::ZERO);
}

#[test]
fn slow_commits_keep_no_lease() {
    slow_commits(100, Duration::from_millis(700));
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
    let stored = format!("r/vol/{}/manifest/{:020}", test_id("v"), before + 1);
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

/// An owner may give out a limited number of files between two commits. Then a
/// client that makes one waits for the commit, however long that takes, and
/// sees no error.
#[test]
fn a_new_file_waits_for_a_number() {
    let r = Rig::with(1, false);
    let use_all = || {
        let slot = r.srv.shared.slot();
        let mut fs = slot.fs.write().unwrap();
        fs.debug_use_numbers(u64::MAX).unwrap()
    };
    let (root, uuid) = (ROOT_INO, r.srv.uuid);
    let make = move |name: &'static [u8]| {
        let mut ops = at(&uuid, root);
        ops.create_dir(name, 0o755);
        ops
    };
    let patient = move |c: &mut NfsClient, name| loop {
        let (status, replies) = c.call(b"create", make(name));
        assert!(matches!(replies[0], Reply::Ok), "{replies:?}");
        if status != NFS4ERR_DELAY {
            return status;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    // The next commit is under way at once.
    use_all();
    assert_eq!(patient(&mut r.client(), b"one"), NFS4_OK);

    r.net.set_down(true);
    use_all();
    let mut c = r.client();
    assert_eq!(c.call(b"two", make(b"two")).0, NFS4ERR_DELAY);
    let answer = r.start(move |c| patient(c, b"two"));
    assert!(answer.recv_timeout(Duration::from_secs(1)).is_err());
    r.net.heal();
    assert_eq!(get(&answer, TIMEOUT, "CREATE"), NFS4_OK);
    drop(c);
    let fs = r.stop();
    for name in [b"one", b"two"] {
        assert!(fs.lookup(ROOT_INO, name).unwrap().is_some());
    }
}

/// Another node takes the volume over during the outage.
#[test]
fn a_new_owner_ends_the_wait() {
    let r = Rig::with(2, false);
    let copy = MemObjectStore::new();
    for k in r.store.object_keys() {
        copy.put(&k, r.store.get(&k).unwrap().unwrap()).unwrap();
    }
    let (other, sink) = open_volume(Arc::new(copy), "r", test_id("v"), "n2").unwrap();
    let taken = sink.last_manifest();
    drop(other);

    r.net.set_down(true);
    let write = r.write(0, b"lost");
    let write = r.start(move |c| c.call(b"write", write));
    let mut commit = r.at(r.inos[1]);
    commit.commit();
    let commit = r.start(move |c| c.call(b"commit", commit));
    assert!(write.recv_timeout(Duration::from_millis(1500)).is_err());
    let key = format!("r/vol/{}/manifest/{:020}", test_id("v"), taken.generation);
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
/// handle without a generation. If the object is not there, it is NFS4ERR_IO.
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
        for (fault, error) in [(Fault::Before, NFS4ERR_DELAY), (Fault::Missing, NFS4ERR_IO)] {
            let mut failed = 0;
            for n in 1.. {
                let before = r.net.calls(BucketOp::SegmentRead);
                r.forget();
                r.net.fail_nth(BucketOp::SegmentRead, "", n, fault);
                let (status, replies) = c.call(b"look", ops());
                let made = (r.net.calls(BucketOp::SegmentRead) - before) as usize;
                r.net.heal();
                if status == error {
                    let first = replies.len() == 1;
                    assert!(first || error == NFS4ERR_IO, "{what}, GET {n}: {replies:?}");
                    failed += 1;
                } else {
                    assert_eq!(format!("{replies:?}"), want, "{what}, GET {n}, {fault:?}");
                }
                if made < n {
                    break;
                }
            }
            assert!(failed > 0, "{what} made no GET");
        }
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
        let before = r.net.calls(BucketOp::SegmentRead);
        r.forget();
        r.net.fail_nth(BucketOp::SegmentRead, "", n, Fault::Before);
        let owner = format!("owner {n}");
        let (status, replies) = patient(&mut c, || {
            let mut ops = r.at(ROOT_INO);
            ops.open_nocreate(id, owner.as_bytes(), 1, b"f0");
            ops.getfh();
            ops
        });
        assert_eq!(status, NFS4_OK, "GET {n}: {replies:?}");
        let made = (r.net.calls(BucketOp::SegmentRead) - before) as usize;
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
        if ["/seg/", "/pack/"].iter().any(|dir| key.contains(dir)) {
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

/// A block that the engine takes for one without a checksum.
fn with_checksum_0() -> Vec<u8> {
    let mut block = vec![0x5A; 4096];
    // CRC32C backwards over four bytes, from the state that gives 0.
    let mut state = !0u32;
    for _ in 0..32 {
        state = match state >> 31 {
            1 => (state ^ 0x82F6_3B78) << 1 | 1,
            _ => state << 1,
        };
    }
    state ^= !checksum32(&block[..4092]);
    block[4092..].copy_from_slice(&state.to_le_bytes());
    assert_eq!(checksum32(&block), 0);
    block
}

/// Write so much that the next data begins a segment of its own. What fills that
/// is in an object of its own, and the nodes are in another one.
fn fill_up(fs: &mut Fs) {
    fs.debug_close_segment();
    let other = fs.create(ROOT_INO, b"other", 0o644, 0, 0).unwrap();
    fs.write(other, 0, &[1; 8 * 4096]).unwrap();
}

/// A file whose object is missing cannot be read, at once. It never reads as
/// zeros, all else goes on, and the operator sees it.
#[test]
fn a_missing_object_is_an_error() {
    let r = Rig::new(2);
    let mut c = r.client();
    let big = with_checksum_0().repeat(512);
    let key = {
        let slot = r.srv.shared.slot();
        let mut fs = slot.fs.write().unwrap();
        fill_up(&mut fs);
        fs.write(r.inos[0], 0, &big).unwrap();
        fs.commit().unwrap();
        let last = fs.create(ROOT_INO, b"new", 0o644, 0, 0).unwrap();
        fs.write(last, 0, b"new").unwrap();
        fs.commit().unwrap();
        let block = fs.debug_extent_blocks(r.inos[0]).unwrap()[50];
        let name = format!("/{:016x}", block / 512);
        let found = r.objects().into_iter().find(|k| k.ends_with(&name));
        found.expect("it has an object of its own")
    };
    assert_eq!(data(&c.check_ok(b"read", r.read(0))), &big[..LEN]);
    let raw = r.take(&key);
    let metric = || r.missing_reads();
    assert_eq!(metric(), 0);
    for round in 1..=3 {
        assert_eq!(c.call(b"read", r.read(0)).0, NFS4ERR_IO);
        assert_eq!(metric(), round);
    }
    // It has to read the rest of the block.
    let part = |data: &[u8]| {
        let mut ops = r.at(r.inos[0]);
        ops.write(4096 + 5, FILE_SYNC4, data);
        ops
    };
    assert_eq!(c.call(b"write", part(b"part")).0, NFS4ERR_IO);
    // The same connection, and the same volume.
    assert_eq!(data(&c.check_ok(b"read", r.read(1))), [1; LEN]);
    c.check_ok(b"write", r.write(1, &[9; LEN]));
    assert_eq!(data(&c.check_ok(b"read", r.read(1))), [9; LEN]);

    r.store.put(&key, raw).unwrap();
    assert_eq!(data(&c.check_ok(b"read", r.read(0))), &big[..LEN]);
    c.check_ok(b"write", part(b"part"));
    let n = metric();
    c.check_ok(b"read", r.read(0));
    assert_eq!(metric(), n);
    r.stop();
}

/// A sequential reader gets all that is there. What the server reads ahead is
/// not asked for, so nobody gets an error for it.
#[test]
fn a_missing_object_ahead_of_a_reader() {
    const PART: usize = 32 * 4096;
    let r = Rig::new(1);
    let mut c = r.client();
    let block = |i: usize| vec![(i % 255) as u8 + 1; 4096];
    let content: Vec<u8> = (0..2 * 512).flat_map(block).collect();
    let (half, key) = {
        let slot = r.srv.shared.slot();
        let mut fs = slot.fs.write().unwrap();
        let half = content.len() / 2;
        // Each half fills a segment.
        fill_up(&mut fs);
        fs.write(r.inos[0], 0, &content).unwrap();
        fs.commit().unwrap();
        let block = fs.debug_extent_blocks(r.inos[0]).unwrap()[512 + 50];
        let name = format!("/{:016x}", block / 512);
        let found = r.objects().into_iter().find(|k| k.ends_with(&name));
        (half, found.expect("it has an object of its own"))
    };
    let raw = r.take(&key);
    let read = |at: usize| {
        let mut ops = r.at(r.inos[0]);
        ops.read(at as u64, PART as u32);
        ops
    };
    for at in (0..half).step_by(PART) {
        let replies = c.check_ok(b"read", read(at));
        assert_eq!(data(&replies), &content[at..at + PART], "at {at}");
    }
    assert_eq!(r.missing_reads(), 0);
    assert_eq!(c.call(b"read", read(half)).0, NFS4ERR_IO);
    assert_eq!(r.missing_reads(), 1);
    r.store.put(&key, raw).unwrap();
    for at in (half..content.len()).step_by(PART) {
        let replies = c.check_ok(b"read", read(at));
        assert_eq!(data(&replies), &content[at..at + PART], "at {at}");
    }
    r.stop();
}

/// No commit is possible without the pages of the segment table. Whoever waits
/// for one gets an error, the operator sees which object it is, and a client
/// that only writes is not told to try again for ever.
#[test]
fn a_commit_without_its_segment_table() {
    let r = Rig::with(2, false);
    let mut c = r.client();
    let uuid = r.srv.uuid;
    r.sink.set_gc_policy(GcPolicy {
        merge_after: Duration::ZERO,
        ..r.sink.gc_policy()
    });
    // The changes of the table go into pages.
    c.check_ok(b"write", r.write(0, &[7; LEN]));
    c.check_ok(b"write", r.write(0, &[8; LEN]));
    r.sink.device().set_cache_segments(0);
    let mut keys = r.store.object_keys();
    keys.retain(|k| k.contains("/page/"));
    assert!(!keys.is_empty());
    let pages: Vec<_> = keys.iter().map(|k| (k, r.take(k))).collect();

    for round in 1..=3 {
        assert_eq!(c.call(b"write", r.write(0, &[9; LEN])).0, NFS4ERR_IO);
        // Once for a commit that is given up, not for each of its three tries.
        let given_up = r.missing_reads();
        assert!(given_up >= round && given_up * 3 <= r.sink.stats().commit_errors);
    }
    let coord = {
        let slot = r.srv.shared.slot();
        let fs = slot.fs.read().unwrap();
        fs.set_dirty_backpressure_threshold(1 << 20);
        fs.txg()
    };
    // The error that is reported names the page.
    let id = coord.mark_dirty();
    let error = loop {
        match coord.wait_for(id, TIMEOUT) {
            Synced::Failed(e) => break e,
            other => panic!("{other:?}"),
        }
    };
    assert!(keys.iter().any(|k| error.contains(k.as_str())), "{error}");

    let unstable = |n: u64| {
        let mut ops = r.at(r.inos[1]);
        ops.write(n << 16, UNSTABLE4, &[n as u8; 1 << 16]);
        ops
    };
    let begin = Instant::now();
    let mut written = 0;
    loop {
        match c.call(b"write", unstable(written)).0 {
            NFS4_OK => written += 1,
            NFS4ERR_IO => break,
            error => assert_eq!(error, NFS4ERR_DELAY),
        }
        assert!(written < 1000, "no limit");
        assert!(begin.elapsed() < TIMEOUT, "told to try again for ever");
    }
    assert!(written >= 10, "{written}");
    let mkdir = |root: bool| {
        let mut ops = Ops::new();
        match root {
            true => ops.putrootfh(),
            false => ops.putfh(&uuid, ROOT_INO),
        }
        ops.create_dir(b"d", 0o755);
        ops
    };
    assert!(r.srv.shared.slot().commits_fail());
    for root in [false, true] {
        let (status, replies) = c.call(b"mkdir", mkdir(root));
        // Nothing of it ran.
        assert_eq!((status, replies.len()), (NFS4ERR_IO, 1), "{replies:?}");
    }
    // In a session the error is not for SEQUENCE, which counts.
    let sid = session(&mut c);
    for n in 1..=2 {
        let mut ops = Ops::new();
        ops.sequence(&sid, n, 0, true);
        ops.putfh(&uuid, ROOT_INO);
        ops.create_dir(b"d", 0o755);
        let (status, replies) = c.call(b"session", ops);
        assert_eq!((status, replies.len()), (NFS4ERR_IO, 2), "{replies:?}");
    }
    // What needs no commit goes on.
    assert_eq!(data(&c.check_ok(b"read", r.read(0))), [9; LEN]);

    // An outage is one also now: wait.
    r.net.set_down(true);
    let begin = Instant::now();
    while c.call(b"write", unstable(written)).0 != NFS4ERR_DELAY {
        assert!(begin.elapsed() < TIMEOUT, "an outage is an error");
        std::thread::sleep(Duration::from_millis(20));
    }
    r.net.heal();

    for (key, raw) in pages {
        r.store.put(key, raw).unwrap();
    }
    let begin = Instant::now();
    while c.call(b"write", r.write(0, &[10; LEN])).0 != NFS4_OK {
        assert!(begin.elapsed() < TIMEOUT, "the commits still fail");
        std::thread::sleep(Duration::from_millis(20));
    }
    // That is over: a commit that is only slow is no error again. The answer
    // can be out a moment before the thread notes it.
    while r.srv.shared.slot().commits_fail() {
        assert!(begin.elapsed() < TIMEOUT, "the old error stays");
        std::thread::sleep(Duration::from_millis(20));
    }
    let (status, _) = patient(&mut c, || mkdir(false));
    assert_eq!(status, NFS4_OK);
    let inos = r.inos.clone();
    let fs = r.stop();
    assert_eq!(fs.read(inos[0], 0, LEN).unwrap(), [10; LEN]);
    // What was confirmed without a commit is not lost either.
    for n in 0..written {
        let part = fs.read(inos[1], n << 16, 1 << 16).unwrap();
        assert!(part == [n as u8; 1 << 16], "part {n}");
    }
}

/// A new session of NFSv4.1.
fn session(c: &mut NfsClient) -> [u8; 16] {
    let mut ops = Ops::new();
    ops.exchange_id(&[1; 8], b"session");
    let Reply::ClientId(id) = c.check_ok(b"exchange", ops)[0] else {
        panic!("no client ID");
    };
    let mut ops = Ops::new();
    ops.create_session(id, 1, 1);
    match c.check_ok(b"create", ops)[0] {
        Reply::Session(sid) => sid,
        ref r => panic!("{r:?}"),
    }
}

/// The attributes of some entries cannot be read. All names are listed: one
/// left out would look like a file that was deleted.
#[test]
fn a_listing_names_what_cannot_be_read() {
    let r = Rig::new(200);
    let mut c = r.client();
    let (bad, good) = (60, 199);
    let key = {
        let slot = r.srv.shared.slot();
        let mut fs = slot.fs.write().unwrap();
        fs.commit().unwrap();
        let before = r.objects();
        fs.write(r.inos[bad], 0, b"x").unwrap();
        fs.commit().unwrap();
        let mut new = r.objects();
        new.retain(|k| !before.contains(k));
        // The way to the other files is in a newer object now.
        fs.write(r.inos[good], 0, b"x").unwrap();
        fs.commit().unwrap();
        assert_eq!(new.len(), 1, "{new:?}");
        new.remove(0)
    };
    let list = |attrs: &[u32]| {
        let mut ops = r.at(ROOT_INO);
        ops.readdir(0, 1 << 20, attrs);
        ops
    };
    let names = |replies: &[Reply]| match replies.last() {
        Some(Reply::Dir { entries, eof: true }) => entries
            .iter()
            .map(|e| (e.name.clone(), e.attrs.clone()))
            .collect::<Vec<_>>(),
        r => panic!("{r:?}"),
    };
    let attrs = [FATTR4_SIZE, FATTR4_RDATTR_ERROR];
    let before = names(&c.check_ok(b"readdir", list(&attrs)));
    assert!(before.len() >= 200);

    let raw = r.take(&key);
    let after = names(&c.check_ok(b"readdir", list(&attrs)));
    assert_eq!(after.len(), before.len());
    let mut failed = Vec::new();
    for (old, new) in before.iter().zip(&after) {
        assert_eq!(old.0, new.0);
        if old != new {
            let error = common::av_u32(NFS4ERR_IO);
            assert_eq!(new.1, [(FATTR4_RDATTR_ERROR, error)]);
            failed.push(String::from_utf8(new.0.clone()).unwrap());
        }
    }
    assert!(failed.contains(&format!("f{bad}")), "{failed:?}");
    assert!(failed.len() < 100, "{failed:?}");
    // Nobody could tell which one it is.
    let (status, _) = c.call(b"readdir", list(&[FATTR4_SIZE]));
    assert_eq!(status, NFS4ERR_IO);

    let look_up = |i: usize| {
        let mut ops = r.at(ROOT_INO);
        ops.lookup(format!("f{i}").as_bytes());
        ops.getattr(&[FATTR4_SIZE]);
        ops
    };
    assert_eq!(c.call(b"lookup", look_up(bad)).0, NFS4ERR_IO);
    c.check_ok(b"lookup", look_up(good));
    r.store.put(&key, raw).unwrap();
    assert_eq!(names(&c.check_ok(b"readdir", list(&attrs))), before);
    r.stop();
}

// -- ownership ---------------------------------------------------------------

/// While a READ hangs, the node can no longer be sure that it owns the
/// volume. What it read may be old.
#[test]
fn a_read_that_hung_is_not_answered_without_the_volume() {
    let r = Rig::new(1);
    let ops = r.read(0);
    r.net
        .set_delay(BucketOp::SegmentRead, Duration::from_millis(300));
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

/// The same for a change that is not durable: it may be lost, so the answer
/// waits until the node knows.
#[test]
fn a_change_is_answered_once_the_node_has_the_volume() {
    let r = Rig::new(1);
    r.srv.shared.set_metadata_sync(false);
    let mut ops = r.at(ROOT_INO);
    ops.create_dir(b"d", 0o755);
    r.net
        .set_delay(BucketOp::SegmentRead, Duration::from_millis(300));
    let answer = r.start(move |c| c.call(b"mkdir", ops).0);
    std::thread::sleep(Duration::from_millis(200));
    r.sink.set_stale_bound(Some(Duration::ZERO));
    r.net.heal();
    assert!(answer.recv_timeout(Duration::from_millis(1500)).is_err());
    r.sink.set_stale_bound(None);
    assert_eq!(get(&answer, TIMEOUT, "CREATE"), NFS4_OK);
}

// -- the end of a wait -------------------------------------------------------

/// A closed connection ends at once, whatever its requests wait for. A change
/// goes on, since the client may come back and ask for its reply. A COMMIT
/// would run again then, so nobody waits for it.
#[test]
fn a_closed_connection_ends_at_once() {
    let r = Rig::new(1);
    let held = Duration::from_secs(5);
    let waiting = || r.srv.shared.connections.waiting();
    let until = |what: &str, limit: Duration, done: &dyn Fn() -> bool| {
        let begin = Instant::now();
        while !done() {
            assert!(begin.elapsed() < limit, "{what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    r.net.set_delay(BucketOp::PutCreate, held);
    let mut c = r.client();
    c.send_raw(b"write", 0, r.write(0, b"data").finish());
    let mut commit = r.at(r.inos[0]);
    commit.commit();
    c.send_raw(b"commit", 0, commit.finish());
    until("both wait", held / 2, &|| waiting() == 2);
    drop(c);
    let second = Duration::from_secs(1);
    let active = || r.srv.shared.connections.active();
    until("the connection is open", second, &|| active() == 0);
    until("the COMMIT still waits", 3 * second, &|| waiting() == 1);
    until("the change was given up", TIMEOUT, &|| waiting() == 0);
    r.net.heal();
    let (_, replies) = r.client().call(b"read", r.read(0));
    assert!(data(&replies).starts_with(b"data"));
}

/// A server that stops in an outage ends in time, says that something is
/// lost, and answers nothing it cannot keep.
#[test]
fn a_shutdown_in_an_outage_ends() {
    let store = Arc::new(MemObjectStore::new());
    let net = Arc::new(FaultBucket::new(store.clone()));
    let (fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 18).unwrap();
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
    let (fs, _) = open_volume_read_only(store, "r", test_id("v"), None).unwrap();
    assert!(fs.lookup(ROOT_INO, b"lost").unwrap().is_none());
}

// -- planned moves -----------------------------------------------------------

/// What `admin_handoff` of churnfs-server does under the write lock, and with
/// `gate` what `ClusterAgent::hand_off` does. `before` runs under it first.
fn move_to(srv: &TestServer, sink: &ObjectVolume, to: &str, gate: bool, before: impl FnOnce()) {
    let slot = srv.shared.slot();
    let mut fs = slot.fs.write().unwrap();
    before();
    fs.commit().unwrap();
    if gate {
        slot.close_gate();
    }
    sink.begin_handoff(to).unwrap();
    fs.commit().unwrap();
    assert!(sink.handed_off());
}

/// Changes that wait for the lock during the move run after its last commit.
/// The new owner would not have them, so they are refused.
#[test]
fn a_change_that_waits_during_a_move_is_refused() {
    for gate in [false, true] {
        let r = Rig::with(3, false);
        let root = || r.at(ROOT_INO);
        let mut mkdir = root();
        mkdir.create_dir(b"d", 0o755);
        let mut remove = root();
        remove.remove(b"f0");
        let mut again = root();
        again.create_dir(b"f0", 0o755);
        let mut setattr = r.at(r.inos[1]);
        setattr.setattr(&[(FATTR4_SIZE, common::av_u64(1))]);
        let mut unstable = r.at(r.inos[2]);
        unstable.write(0, UNSTABLE4, b"late");
        let requests = [
            ("CREATE", mkdir),
            ("REMOVE", remove),
            ("CREATE of what there is", again),
            ("SETATTR", setattr),
            ("WRITE", unstable),
            ("WRITE with FILE_SYNC", r.write(2, b"late")),
        ];
        let mut waiting = Vec::new();
        move_to(&r.srv, &r.sink, "n2", gate, || {
            for (what, ops) in requests {
                waiting.push((what, r.start(move |c| c.call(b"late", ops))));
            }
            std::thread::sleep(Duration::from_millis(500));
        });
        for (what, answer) in &waiting {
            let (status, replies) = get(answer, TIMEOUT, what);
            let got = (status, replies.len());
            assert_eq!(got, (NFS4ERR_DELAY, 1), "{what}: {replies:?}");
        }
        let inos = r.inos.clone();
        let fs = r.stop();
        assert!(fs.lookup(ROOT_INO, b"d").unwrap().is_none());
        assert!(fs.lookup(ROOT_INO, b"f0").unwrap().is_some());
        assert_eq!(fs.getattr(inos[1]).unwrap().size, LEN as u64);
        assert_eq!(fs.read(inos[2], 0, 4).unwrap(), [2; 4]);
    }
}

/// Clients make directories while the volume moves from node to node. Each
/// one that was confirmed is there, and none is reported as made before.
#[test]
fn busy_clients_lose_nothing_in_a_move() {
    let store = Arc::new(MemObjectStore::new());
    drop(create_volume(store.clone(), "r", test_id("v"), "n0", 1 << 18).unwrap());
    let serve = |node: usize| {
        let (fs, sink) =
            open_volume(store.clone(), "r", test_id("v"), &format!("n{node}")).unwrap();
        let uuid = fs.uuid();
        let shared = Shared::new_volume(fs, sink.clone());
        shared.set_txg_interval_ms(10);
        (common::spawn_shared(shared, uuid), sink)
    };
    let mut nodes = vec![serve(0)];
    let uuid = nodes[0].0.uuid;
    let owner = Mutex::new(nodes[0].0.addr);
    let end = AtomicBool::new(false);
    let made: Vec<String> = std::thread::scope(|s| {
        let client = |id: usize| {
            let (owner, end) = (&owner, &end);
            move || {
                let connect = || NfsClient::connect(&owner.lock().unwrap());
                let (mut c, mut made, mut unknown) = (connect(), Vec::new(), false);
                while !end.load(SeqCst) {
                    let name = format!("{id}-{}", made.len());
                    let mut ops = at(&uuid, ROOT_INO);
                    ops.create_dir(name.as_bytes(), 0o755);
                    match c.try_call(b"mkdir", ops).map(|r| r.0) {
                        Some(NFS4_OK) => {}
                        Some(NFS4ERR_EXIST) if unknown => {}
                        Some(NFS4ERR_DELAY) => {
                            std::thread::sleep(Duration::from_millis(5));
                            c = connect();
                            continue;
                        }
                        None => {
                            c = connect();
                            unknown = true;
                            continue;
                        }
                        status => panic!("{name}: {status:?}"),
                    }
                    made.push(name);
                    unknown = false;
                }
                made
            }
        };
        let clients: Vec<_> = (0..8).map(|id| s.spawn(client(id))).collect();
        for n in 1..=5 {
            std::thread::sleep(Duration::from_millis(200));
            let (srv, sink) = &nodes[n - 1];
            move_to(srv, sink, &format!("n{n}"), n % 2 == 0, || ());
            nodes.push(serve(n));
            *owner.lock().unwrap() = nodes[n].0.addr;
        }
        std::thread::sleep(Duration::from_millis(200));
        end.store(true, SeqCst);
        clients
            .into_iter()
            .flat_map(|c| c.join().unwrap())
            .collect()
    });
    drop(nodes);
    let (fs, _) = open_volume_read_only(store, "r", test_id("v"), None).unwrap();
    fs.check().unwrap();
    assert!(made.len() > 100, "{}", made.len());
    let there = |name: &&String| fs.lookup(ROOT_INO, name.as_bytes()).unwrap().is_none();
    let lost: Vec<_> = made.iter().filter(there).collect();
    assert!(
        lost.is_empty(),
        "{} of {} lost: {lost:?}",
        lost.len(),
        made.len()
    );
}

/// Opens and locks are handed over as they are when the gate closes. One that
/// was made later is not confirmed: the new owner may not know it.
#[test]
fn a_lock_after_the_gate_closed_is_not_confirmed() {
    let r = Rig::new(2);
    let mut c = r.client();
    let id = establish_client(&mut c, b"c");
    for close in [false, true] {
        let i = close as usize;
        let open = lock(&mut c, &r, id, i);
        r.forget();
        let mut ops = r.at(r.inos[i]);
        ops.lock_new(2, id, WRITE_LT, 0, u64::MAX, &open, b"lock");
        ops.read(0, LEN as u32);
        r.net
            .set_delay(BucketOp::SegmentRead, Duration::from_millis(300));
        c.send_raw(b"lock", 0, ops.finish());
        std::thread::sleep(Duration::from_millis(150));
        if close {
            r.srv.shared.slot().close_gate();
        }
        let reply = c.receive();
        assert_eq!(reply.is_none(), close, "{reply:?}");
        r.net.heal();
    }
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
