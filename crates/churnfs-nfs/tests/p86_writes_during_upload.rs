//! P86: requests go on while a commit of an object volume is uploaded, and
//! what they change does not get into that commit.
//!
//! The store of these tests can hold a create back at a gate, so that the
//! upload lasts as long as the test wants. What a crash would leave is read
//! from the store with a read-only open while the server still runs.

#[path = "common/mod.rs"]
mod common;
#[path = "../../churnfs-object/tests/halfway_common/mod.rs"]
mod halfway;

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::cluster::{placeholder_fs, ClusterAgent, ClusterConfig};
use churnfs_nfs::nfs4::{FATTR4_MODE, FATTR4_SIZE, NFS4ERR_DELAY, UNSTABLE4};
use churnfs_nfs::server::{Shared, PARKED};
use churnfs_nfs::snapshot_sched::SnapshotPolicy;
use churnfs_object::keys::test_id;
use churnfs_object::namespace::NamespaceLog;
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, CreateError, ETag, GcPolicy,
    LivenessPolicy, MemObjectStore, ObjectVolume,
};
use common::{NfsClient, Ops, Reply, TestServer};

/// Nothing here takes this long unless it hangs.
const TIMEOUT: Duration = Duration::from_secs(10);
const SEGMENT: &str = "/seg/";
const MANIFEST: &str = "/manifest/";

/// Is `key` of this kind? Segments are also in packs.
fn is_of(key: &str, part: &str) -> bool {
    key.contains(part) || (part == SEGMENT && key.contains("/pack/"))
}

// -- a store with a gate ----------------------------------------------------

#[derive(Default)]
struct Gate {
    /// Creates of this kind wait, see [`is_of`].
    closed: Option<&'static str>,
    /// Waiting creates that may still go, and whether they succeed.
    passes: Vec<bool>,
    waiting: usize,
    /// Every create that got to the store or was made to fail.
    creates: Vec<(String, Vec<u8>)>,
}

#[derive(Default)]
struct GatedStore {
    inner: MemObjectStore,
    gate: Mutex<Gate>,
    changed: Condvar,
    /// Creates take up to this long (microseconds), at random.
    jitter: AtomicU64,
    /// Creates take this long (milliseconds).
    delay: AtomicU64,
}

impl GatedStore {
    fn close(&self, part: &'static str) {
        self.gate.lock().unwrap().closed = Some(part);
    }

    fn open(&self) {
        self.gate.lock().unwrap().closed = None;
        self.changed.notify_all();
    }

    /// Let one create through the closed gate; it fails unless `ok`.
    fn pass_one(&self, ok: bool) {
        self.gate.lock().unwrap().passes.push(ok);
        self.changed.notify_all();
    }

    /// Wait until a create stands at the gate.
    fn wait_for_upload(&self) {
        let g = self.gate.lock().unwrap();
        let (_g, t) = self
            .changed
            .wait_timeout_while(g, TIMEOUT, |g| g.waiting == 0 || !g.passes.is_empty())
            .unwrap();
        assert!(!t.timed_out(), "no upload arrived at the gate");
    }

    fn creates(&self, part: &str) -> Vec<(String, Vec<u8>)> {
        let g = self.gate.lock().unwrap();
        let hits = g.creates.iter().filter(|(k, _)| is_of(k, part));
        hits.cloned().collect()
    }
}

/// A small random number: x64 multiply of a counter.
fn random(below: u64) -> u64 {
    static N: AtomicU64 = AtomicU64::new(1);
    let x = N
        .fetch_add(1, SeqCst)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .rotate_left(29);
    x.wrapping_mul(0xBF58_476D_1CE4_E5B9) % below
}

impl Bucket for GatedStore {
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        let jitter = self.jitter.load(SeqCst);
        if jitter > 0 {
            std::thread::sleep(Duration::from_micros(random(jitter)));
        }
        std::thread::sleep(Duration::from_millis(self.delay.load(SeqCst)));
        let mut g = self.gate.lock().unwrap();
        let mut ok = true;
        if g.closed.is_some_and(|part| is_of(key, part)) {
            g.waiting += 1;
            self.changed.notify_all();
            g = self
                .changed
                .wait_while(g, |g| {
                    g.closed.is_some_and(|part| is_of(key, part)) && g.passes.is_empty()
                })
                .unwrap();
            ok = g.passes.pop().unwrap_or(true);
            g.waiting -= 1;
            self.changed.notify_all();
        }
        g.creates.push((key.to_string(), data.clone()));
        drop(g);
        if !ok {
            return Err(io::Error::other("injected").into());
        }
        self.inner.put_create_etag(key, data)
    }
    churnfs_object::pass_on!(
        inner: get get_range list_after delete head list_meta get_if_changed put_etag put_if_match
    );
}

// -- the server under test --------------------------------------------------

struct Rig {
    store: Arc<GatedStore>,
    sink: Arc<ObjectVolume>,
    srv: TestServer,
    /// Of the files f0, f1, ...
    inos: Vec<u64>,
}

impl Rig {
    /// Serve a volume with `n` empty, committed files.
    fn new(n: usize) -> Rig {
        let store = Arc::new(GatedStore::default());
        let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
        let (mut fs, sink) = create_volume(bucket, "r", test_id("v"), "n1", 1 << 18).unwrap();
        // No commits but those the test causes, and no compaction: its
        // copies would stand at the gate for segments.
        sink.set_gc_policy(GcPolicy {
            idle_commit_interval: Duration::from_secs(3600),
            compact_live_percent: 0,
            ..sink.gc_policy()
        });
        sink.wait_gc();
        let inos = (0..n)
            .map(|i| {
                let name = format!("f{i}");
                fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap()
            })
            .collect();
        fs.commit().unwrap();
        let srv = common::spawn_server_with(fs);
        srv.shared.set_txg_interval_ms(10);
        Rig {
            store,
            sink,
            srv,
            inos,
        }
    }

    fn client(&self) -> NfsClient {
        NfsClient::connect(&self.srv.addr)
    }

    /// Make `f` one change, so that one commit takes all of it in, and wait
    /// until that commit stands at the gate. Returns its generation.
    fn staged(&self, part: &'static str, f: impl FnOnce(&mut Fs)) -> u64 {
        self.store.close(part);
        f(&mut self.srv.shared.slot().fs.write().unwrap());
        self.store.wait_for_upload();
        self.sink.last_manifest().generation + 1
    }

    /// The volume at `gen` (None: the newest), as a crash would leave it.
    fn stored(&self, gen: Option<u64>) -> Fs {
        let bucket = Arc::clone(&self.store) as Arc<dyn Bucket>;
        let (fs, _) = open_volume_read_only(bucket, "r", test_id("v"), gen).unwrap();
        fs.check().unwrap();
        fs
    }
}

/// Run `f` on a thread of its own.
fn start<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> mpsc::Receiver<T> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < TIMEOUT, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn write_status(c: &mut NfsClient, uuid: &[u8; 16], ino: u64, data: &[u8]) -> u32 {
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.write(0, UNSTABLE4, data);
    c.call(b"write", ops).0
}

fn commit_status(c: &mut NfsClient, uuid: &[u8; 16], ino: u64) -> u32 {
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.commit();
    c.call(b"commit", ops).0
}

fn mkdir_status(c: &mut NfsClient, uuid: &[u8; 16], name: &[u8]) -> u32 {
    let mut ops = Ops::new();
    ops.putfh(uuid, ROOT_INO);
    ops.create_dir(name, 0o755);
    c.call(b"mkdir", ops).0
}

fn exists(fs: &Fs, name: &str) -> bool {
    fs.lookup(ROOT_INO, name.as_bytes()).unwrap().is_some()
}

// -- requests during an upload ----------------------------------------------

/// While the upload stands still, every kind of request is answered.
fn requests_go_on(part: &'static str) {
    let r = Rig::new(2);
    // So that one client can go on with its next change.
    r.srv.shared.set_metadata_sync(false);
    let (a, b) = (r.inos[0], r.inos[1]);
    r.staged(part, |fs| {
        fs.write(a, 0, b"staged").unwrap();
    });

    let (addr, uuid) = (r.srv.addr, r.srv.uuid);
    let answers = start(move || {
        let mut c = NfsClient::connect(&addr);
        assert_eq!(c.read_all(&uuid, a, 6), b"staged");
        assert_eq!(mkdir_status(&mut c, &uuid, b"d"), 0);
        assert_eq!(write_status(&mut c, &uuid, b, b"later"), 0);
        assert_eq!(write_status(&mut c, &uuid, a, b"again!"), 0);
        c.getattr(&uuid, a, &[FATTR4_SIZE]).unwrap();
        (c.read_all(&uuid, a, 6), c.read_all(&uuid, b, 5))
    });
    let got = answers.recv_timeout(TIMEOUT);
    // Before the check: a server that hangs could not be shut down.
    r.store.open();
    let (a, b) = got.expect("requests waited for the upload");
    assert_eq!((&a[..], &b[..]), (&b"again!"[..], &b"later"[..]));
}

#[test]
fn requests_go_on_while_segments_are_uploaded() {
    requests_go_on(SEGMENT);
}

#[test]
fn requests_go_on_while_the_manifest_is_created() {
    requests_go_on(MANIFEST);
}

/// A snapshot of the scheduler is stored by a commit like any other: while
/// that stands still, clients are answered, and the scheduler is not.
#[test]
fn requests_go_on_while_a_scheduled_snapshot_is_committed() {
    let r = Rig::new(2);
    let (a, b) = (r.inos[0], r.inos[1]);
    let slot = r.srv.shared.slot();
    slot.fs.write().unwrap().write(a, 0, b"old").unwrap();
    let mut c = r.client();
    assert_eq!(commit_status(&mut c, &r.srv.uuid, a), 0);

    r.store.close(MANIFEST);
    let pass = start(move || {
        let policy = SnapshotPolicy::parse("hourly:3").unwrap();
        policy.run_on(&slot, std::time::SystemTime::now())
    });
    r.store.wait_for_upload();
    let (addr, uuid) = (r.srv.addr, r.srv.uuid);
    let answers = start(move || {
        let mut c = NfsClient::connect(&addr);
        assert_eq!(write_status(&mut c, &uuid, a, b"new"), 0);
        assert_eq!(write_status(&mut c, &uuid, b, b"more"), 0);
        c.getattr(&uuid, b, &[FATTR4_SIZE]).unwrap();
        c.read_all(&uuid, a, 3)
    });
    let got = answers.recv_timeout(TIMEOUT);
    let early = pass.recv_timeout(Duration::from_millis(100));
    // Before the checks: a server that hangs could not be shut down.
    r.store.open();
    assert_eq!(got.expect("requests waited for the commit"), b"new");
    assert!(early.is_err(), "done before the commit: {early:?}");
    let events = pass.recv_timeout(TIMEOUT).expect("the pass ends").unwrap();
    assert_eq!(events.len(), 1);
    // It is stored, and without what came later.
    let fs = r.stored(None);
    let (id, _) = fs.snapshot_list().unwrap()[0];
    assert_eq!(fs.snapshot_read(id, a, 0, 9).unwrap(), b"old");
    assert_eq!(fs.snapshot_read(id, b, 0, 9).unwrap(), b"");
}

/// While the upload stands still, what clients change in the trees is limited
/// like written data. A refused request has not run, and goes through later.
#[test]
fn metadata_changes_are_limited_during_an_upload() {
    let r = Rig::new(2);
    // So that one client can go on with its next change.
    r.srv.shared.set_metadata_sync(false);
    let (a, uuid) = (r.inos[0], r.srv.uuid);
    r.staged(SEGMENT, |fs| {
        fs.write(a, 0, b"staged").unwrap();
    });
    let limit = 64 * 4096;
    let slot = r.srv.shared.slot();
    let dirty = || slot.fs.read().unwrap().dirty_bytes();
    let fs = slot.fs.read().unwrap();
    fs.set_dirty_backpressure_threshold(limit);
    drop(fs);

    let mut c = r.client();
    let id = common::establish_client(&mut c, b"full");
    let mkdir = |c: &mut common::NfsClient, n: u32| {
        let mut ops = Ops::new();
        ops.putfh(&uuid, ROOT_INO);
        ops.create_dir(format!("d{n}").as_bytes(), 0o755);
        c.call_with_xid(b"mkdir", ops.finish(), 1_000_000 + n).0
    };
    let mut made = 0;
    let status = loop {
        match mkdir(&mut c, made) {
            0 => made += 1,
            e => break e,
        }
        assert!(made < 100_000, "no limit: {} bytes", dirty());
    };
    assert_eq!(status, NFS4ERR_DELAY);
    assert!(made > 0 && dirty() > limit && dirty() < 2 * limit);

    let in_root = || {
        let mut ops = Ops::new();
        ops.putfh(&uuid, ROOT_INO);
        ops
    };
    let requests = || {
        let mut all = [(); 7].map(|_| in_root());
        all[0].open_create(id, b"o", 3, b"new", 0o644);
        all[1].remove(b"d0");
        all[2].savefh();
        all[2].rename(b"d1", b"e1");
        all[3].setattr(&[(FATTR4_MODE, common::av_u32(0o700))]);
        all[4].create_symlink(b"link", b"d2");
        // The volume is reached from the root.
        all[5] = Ops::new();
        all[5].putrootfh();
        all[5].create_dir(b"by-root", 0o755);
        all[6] = Ops::new();
        all[6].putfh(&uuid, a);
        all[6].savefh();
        all[6].putfh(&uuid, ROOT_INO);
        all[6].link(b"hard");
        all
    };
    let before = dirty();
    for (i, ops) in requests().into_iter().enumerate() {
        let (status, replies) = c.call(b"refused", ops);
        // One result: not even the filehandle was taken.
        assert_eq!((status, replies.len()), (NFS4ERR_DELAY, 1), "{i}");
    }
    assert_eq!(write_status(&mut c, &uuid, a, b"no"), NFS4ERR_DELAY);
    assert_eq!(dirty(), before);
    // Refused requests do not push out the reply to one that ran.
    for i in 1..40 {
        assert_eq!(mkdir(&mut c, made + i), NFS4ERR_DELAY);
    }
    assert_eq!(mkdir(&mut c, made - 1), 0);
    // The first one, 7 others, a WRITE and 39 more.
    let refused = r.srv.shared.throttle.throttled()[4];
    assert_eq!(refused, ("uncommitted", 48));
    // What changes nothing is answered.
    let mut ops = in_root();
    ops.open_nocreate(id, b"o", 1, b"f0");
    c.check_ok(b"open", ops);
    assert_eq!(c.read_all(&uuid, a, 6), b"staged");

    r.store.open();
    for (i, ops) in requests().into_iter().enumerate() {
        // The same bytes each time: a refused OPEN has not used its number.
        let (ops, mut xid) = (ops.finish(), 2_000_000 + 100_000 * i as u32);
        wait_until("room for changes", || {
            xid += 1;
            c.call_with_xid(b"retry", ops.clone(), xid).0 == 0
        });
    }
    let mut ops = Ops::new();
    ops.putfh(&uuid, a);
    ops.commit();
    c.check_ok(b"commit", ops);
    let fs = r.stored(None);
    for name in ["new", "e1", "link", "by-root", "hard"] {
        assert!(exists(&fs, name), "{name}");
    }
    assert!(!exists(&fs, "d0") && !exists(&fs, "d1"));
    assert!(exists(&fs, &format!("d{}", made - 1)));
}

/// A COMMIT that arrives during an upload is not answered by that commit,
/// but by the next one, which has its data.
#[test]
fn commit_during_an_upload_waits_for_the_next_commit() {
    let r = Rig::new(2);
    let (a, b) = (r.inos[0], r.inos[1]);
    let first = r.staged(MANIFEST, |fs| {
        fs.write(a, 0, b"staged").unwrap();
    });

    let coord = r.srv.shared.slot().fs.read().unwrap().txg();
    let before = coord.current();
    let (addr, uuid) = (r.srv.addr, r.srv.uuid);
    let answer = start(move || {
        let mut c = NfsClient::connect(&addr);
        assert_eq!(write_status(&mut c, &uuid, b, b"later"), 0);
        commit_status(&mut c, &uuid, b)
    });
    wait_until("the COMMIT takes its ticket", || coord.current() > before);
    r.store.pass_one(true);
    r.store.wait_for_upload();
    assert_eq!(r.sink.last_manifest().generation, first);
    assert_eq!(r.stored(None).read(b, 0, 5).unwrap(), b"");
    assert!(
        answer.recv_timeout(Duration::from_millis(300)).is_err(),
        "answered before a commit with its data"
    );

    r.store.open();
    assert_eq!(answer.recv_timeout(TIMEOUT), Ok(0));
    assert_eq!(r.stored(None).read(b, 0, 5).unwrap(), b"later");
}

/// Overwrite, truncate and remove what the staged commit holds: it is
/// stored as it was staged, and the next commit has the changes.
fn changes_stay_out(part: &'static str) {
    const LEN: usize = 5 * 4096;
    let r = Rig::new(3);
    // So that one client can go on with its next change.
    r.srv.shared.set_metadata_sync(false);
    let (a, b, c) = (r.inos[0], r.inos[1], r.inos[2]);
    let gen = r.staged(part, |fs| {
        for ino in [a, b, c] {
            fs.write(ino, 0, &[1; LEN]).unwrap();
        }
    });
    let (addr, uuid) = (r.srv.addr, r.srv.uuid);
    let changed = start(move || {
        let mut cl = NfsClient::connect(&addr);
        assert_eq!(write_status(&mut cl, &uuid, a, &[2; LEN]), 0);
        let mut ops = Ops::new();
        ops.putfh(&uuid, b);
        ops.setattr(&[(FATTR4_SIZE, common::av_u64(100))]);
        cl.check_ok(b"truncate", ops);
        let mut ops = Ops::new();
        ops.putfh(&uuid, ROOT_INO);
        ops.remove(b"f2");
        cl.check_ok(b"remove", ops);
        assert_eq!(mkdir_status(&mut cl, &uuid, b"d"), 0);
    });
    let changed = changed.recv_timeout(TIMEOUT);
    r.store.open();
    changed.expect("changes waited for the upload");
    assert_eq!(commit_status(&mut r.client(), &uuid, a), 0);

    let old = r.stored(Some(gen));
    for ino in [a, b, c] {
        assert_eq!(old.read(ino, 0, LEN + 1).unwrap(), vec![1; LEN]);
    }
    assert!(exists(&old, "f2") && !exists(&old, "d"));
    let new = r.stored(None);
    assert_eq!(new.read(a, 0, LEN + 1).unwrap(), vec![2; LEN]);
    assert_eq!(new.read(b, 0, LEN).unwrap(), vec![1; 100]);
    assert!(!exists(&new, "f2") && exists(&new, "d"));
    r.srv.shared.slot().fs.read().unwrap().check().unwrap();
}

#[test]
fn changes_during_a_segment_upload_stay_out_of_the_commit() {
    changes_stay_out(SEGMENT);
}

#[test]
fn changes_during_the_manifest_create_stay_out_of_the_commit() {
    changes_stay_out(MANIFEST);
}

// -- uploads that fail ------------------------------------------------------

/// The first try fails and requests go on; the second sends the same bytes.
/// A COMMIT that waits through this is answered once its data is stored.
fn failed_upload_is_repeated(part: &'static str) {
    let r = Rig::new(2);
    let (a, b) = (r.inos[0], r.inos[1]);
    let sent = r.store.creates("").len();
    let gen = r.staged(part, |fs| {
        fs.write(a, 0, b"staged").unwrap();
    });
    let coord = r.srv.shared.slot().fs.read().unwrap().txg();
    let before = coord.current();
    let (addr, uuid) = (r.srv.addr, r.srv.uuid);
    let answer = start(move || {
        let mut c = NfsClient::connect(&addr);
        assert_eq!(write_status(&mut c, &uuid, b, b"later"), 0);
        commit_status(&mut c, &uuid, b)
    });
    wait_until("the COMMIT takes its ticket", || coord.current() > before);
    r.store.pass_one(false);
    r.store.wait_for_upload();
    let mut c = r.client();
    assert_eq!(write_status(&mut c, &uuid, a, b"newer!"), 0);
    r.store.open();
    assert_eq!(answer.recv_timeout(TIMEOUT), Ok(0));
    assert_eq!(commit_status(&mut c, &uuid, a), 0);

    let old = r.stored(Some(gen));
    assert_eq!(old.read(a, 0, 6).unwrap(), b"staged");
    assert_eq!(old.read(b, 0, 5).unwrap(), b"");
    let new = r.stored(None);
    assert_eq!(new.read(a, 0, 6).unwrap(), b"newer!");
    assert_eq!(new.read(b, 0, 5).unwrap(), b"later");
    // Every create of one key had the same content, and one was repeated.
    let mut first: HashMap<String, Vec<u8>> = HashMap::new();
    let mut repeated = 0;
    for (key, data) in r.store.creates("").drain(..).skip(sent) {
        match first.get(&key) {
            Some(d) => {
                assert!(*d == data, "{key} was sent again with other content");
                repeated += 1;
            }
            None => drop(first.insert(key, data)),
        }
    }
    assert_eq!(repeated, 1);
}

#[test]
fn failed_segment_upload_is_repeated_as_staged() {
    failed_upload_is_repeated(SEGMENT);
}

#[test]
fn failed_manifest_create_is_repeated_as_staged() {
    failed_upload_is_repeated(MANIFEST);
}

/// Another node takes the volume over during the upload: nobody gets an OK
/// for what is not stored, and the next change is refused.
fn fenced_during_an_upload(part: &'static str) {
    let r = Rig::new(2);
    let (a, b) = (r.inos[0], r.inos[1]);
    r.staged(part, |fs| {
        fs.write(a, 0, b"staged").unwrap();
    });
    let slot = r.srv.shared.slot();
    let coord = slot.fs.read().unwrap().txg();
    let before = coord.current();
    let (addr, uuid) = (r.srv.addr, r.srv.uuid);
    let answer = start(move || {
        let mut c = NfsClient::connect(&addr);
        assert_eq!(write_status(&mut c, &uuid, b, b"later"), 0);
        commit_status(&mut c, &uuid, b)
    });
    wait_until("the COMMIT takes its ticket", || coord.current() > before);

    // The new owner's own creates go past the gate.
    let copy = MemObjectStore::new();
    for k in r.store.inner.object_keys() {
        copy.put(&k, r.store.inner.get(&k).unwrap().unwrap())
            .unwrap();
    }
    let (other, sink) = open_volume(Arc::new(copy), "r", test_id("v"), "n2").unwrap();
    let taken = sink.last_manifest();
    let key = format!("r/vol/{}/manifest/{:020}", test_id("v"), taken.generation);
    r.store.inner.put_create(&key, taken.encode()).unwrap();
    drop(other);

    let synced = coord.synced();
    r.store.open();
    wait_until("the owner learns that it was replaced", || {
        slot.fs.read().unwrap().is_fenced()
    });
    assert_ne!(mkdir_status(&mut r.client(), &uuid, b"d"), 0);
    assert_ne!(answer.recv_timeout(TIMEOUT).expect("COMMIT hangs"), 0);
    assert_eq!(coord.synced(), synced);
    let stored = r.stored(None);
    assert_eq!(stored.read(a, 0, 6).unwrap(), b"");
    assert!(!exists(&stored, "d"));
}

#[test]
fn fenced_during_a_segment_upload() {
    fenced_during_an_upload(SEGMENT);
}

#[test]
fn fenced_during_the_manifest_create() {
    fenced_during_an_upload(MANIFEST);
}

/// A change that fails halfway during the upload does not harm the staged
/// commit, which is older. Nothing newer is written.
#[test]
fn half_applied_change_during_an_upload() {
    let r = Rig::new(1);
    let a = r.inos[0];
    let slot = r.srv.shared.slot();
    let snapshot = halfway::prepare(&mut slot.fs.write().unwrap());
    let ticket = AtomicU64::new(0);
    let gen = r.staged(MANIFEST, |fs| {
        fs.write(a, 0, b"staged").unwrap();
        ticket.store(fs.mark_txg_dirty(), SeqCst);
    });
    let coord = slot.fs.read().unwrap().txg();
    let failed = start(move || {
        halfway::fail(&mut slot.fs.write().unwrap(), snapshot);
    });
    assert_eq!(failed.recv_timeout(TIMEOUT), Ok(()));
    assert_ne!(mkdir_status(&mut r.client(), &r.srv.uuid, b"d"), 0);
    r.store.open();
    wait_until("the staged commit is finished", || {
        coord.synced() >= ticket.load(SeqCst)
    });
    assert_ne!(commit_status(&mut r.client(), &r.srv.uuid, a), 0);
    std::thread::sleep(Duration::from_millis(100)); // several cycles
    assert_eq!(r.sink.last_manifest().generation, gen);
    let stored = r.stored(None);
    assert_eq!(stored.read(a, 0, 6).unwrap(), b"staged");
    assert_eq!(stored.snapshot_list().unwrap().len(), 2);
}

// -- together with commits under the write lock -----------------------------

/// Shutdown, the snapshot scheduler and a move commit under the write lock.
/// They wait for the running upload, send nothing twice, and their own
/// commit follows.
#[test]
fn direct_commit_during_an_upload() {
    let r = Rig::new(1);
    let a = r.inos[0];
    let sent = r.store.creates("").len();
    let gen = r.staged(MANIFEST, |fs| {
        fs.write(a, 0, b"staged").unwrap();
    });
    let slot = r.srv.shared.slot();
    let direct = start(move || {
        let mut fs = slot.fs.write().unwrap();
        fs.write(a, 0, b"direct").unwrap();
        fs.commit().map_err(|e| format!("{e:?}"))
    });
    assert!(direct.recv_timeout(Duration::from_millis(100)).is_err());
    r.store.open();
    assert_eq!(direct.recv_timeout(TIMEOUT), Ok(Ok(())));
    assert_eq!(r.sink.last_manifest().generation, gen + 1);
    assert_eq!(r.stored(Some(gen)).read(a, 0, 6).unwrap(), b"staged");
    assert_eq!(r.stored(None).read(a, 0, 6).unwrap(), b"direct");
    // Two commits: a segment and a manifest each. The background thread's
    // cycles find nothing more to do.
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(r.store.creates("").len(), sent + 4);
}

/// Write file after file and COMMIT each one until `stop`, or until the
/// server says no. It closes the connection for an OPEN that comes too late to
/// move with the volume. Returns the acknowledged ones.
fn write_until(
    addr: SocketAddr,
    uuid: [u8; 16],
    who: usize,
    stop: &AtomicBool,
    written: &AtomicU64,
) -> Vec<String> {
    let mut c = NfsClient::connect(&addr);
    let clientid = common::establish_client(&mut c, format!("w{who}").as_bytes());
    let mut acknowledged = Vec::new();
    for i in 0.. {
        if stop.load(SeqCst) {
            break;
        }
        let name = format!("w{who}-{i}");
        let mut ops = Ops::new();
        ops.putfh(&uuid, ROOT_INO);
        ops.open_create(clientid, b"owner", 3, name.as_bytes(), 0o644);
        ops.getfh();
        ops.write(0, UNSTABLE4, name.as_bytes());
        // Now and then remove an older file, so that blocks are freed.
        let Some((0, res)) = c.try_call(b"create", ops) else {
            break;
        };
        let Reply::Fh(fh) = &res[2] else {
            panic!("{res:?}")
        };
        if commit_status(&mut c, &uuid, fh.inode) != 0 {
            break;
        }
        acknowledged.push(name);
        written.fetch_add(1, SeqCst);
        if i % 3 == 2 {
            let old = acknowledged.remove(random(acknowledged.len() as u64) as usize);
            let mut ops = Ops::new();
            ops.putfh(&uuid, ROOT_INO);
            ops.remove(old.as_bytes());
            if c.call(b"remove", ops).0 != 0 {
                break; // removed or not: nobody said so
            }
        }
    }
    acknowledged
}

fn assert_all_there(fs: &Fs, names: &[String]) {
    for name in names {
        let found = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
        let (ino, _) = found.unwrap_or_else(|| panic!("{name}: acknowledged but lost"));
        assert_eq!(
            fs.read(ino, 0, 100).unwrap(),
            name.as_bytes(),
            "{name}: acknowledged but damaged"
        );
    }
    fs.check().unwrap();
}

/// Let the commits of `volume` and their garbage collection come to rest.
/// The policy deletes at once, and a reader without a pin would lose
/// segments that are replaced while it reads.
fn settle(shared: &Shared, volume: &ObjectVolume) {
    shared.set_txg_interval_ms(PARKED);
    let mut gen = 0;
    wait_until("commits come to rest", || {
        let last = std::mem::replace(&mut gen, volume.last_manifest().generation);
        std::thread::sleep(Duration::from_millis(200));
        last == gen
    });
    volume.wait_gc();
}

/// Background uploads of random length against writers, commits under the
/// write lock and snapshots, with garbage collection and compaction at every
/// commit.
#[test]
fn uploads_race_with_direct_commits_and_snapshots() {
    const WRITERS: usize = 4;
    let r = Rig::new(0);
    r.sink.set_gc_policy(GcPolicy {
        compact_live_percent: 50,
        compact_after: 0,
        ..GcPolicy::eager()
    });
    r.srv.shared.set_txg_interval_ms(1);
    r.store.jitter.store(5000, SeqCst);
    let stop = AtomicBool::new(false);
    let acknowledged: Vec<String> = std::thread::scope(|s| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                let (addr, uuid, stop) = (r.srv.addr, r.srv.uuid, &stop);
                s.spawn(move || write_until(addr, uuid, w, stop, &AtomicU64::new(0)))
            })
            .collect();
        let slot = r.srv.shared.slot();
        for round in 0..200 {
            {
                let mut fs = slot.fs.write().unwrap();
                let id = (round % 2 == 0)
                    .then(|| fs.snapshot_create(format!("s{round}").as_bytes()).unwrap());
                fs.commit().unwrap();
                if let Some(id) = id {
                    fs.snapshot_delete(id).unwrap();
                }
            }
            std::thread::sleep(Duration::from_micros(random(3000)));
        }
        stop.store(true, SeqCst);
        writers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect()
    });
    assert!(acknowledged.len() >= WRITERS, "{acknowledged:?}");
    // What a crash now would leave, and what the server has.
    settle(&r.srv.shared, &r.sink);
    assert_all_there(&r.stored(None), &acknowledged);
    assert_all_there(&r.srv.shared.slot().fs.read().unwrap(), &acknowledged);
}

/// A planned move in the middle of writes and uploads: the new owner has
/// everything the old one acknowledged.
#[test]
fn planned_move_during_uploads_loses_nothing() {
    for round in 0..8 {
        let store = Arc::new(GatedStore::default());
        store.jitter.store(5000, SeqCst);
        let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
        let (fs, _) =
            create_volume(Arc::clone(&bucket), "c", test_id("va"), "mkfs", 1 << 18).unwrap();
        let uuid = fs.uuid();
        drop(fs);
        let ns = NamespaceLog::new(Arc::clone(&bucket), "c").unwrap();
        ns.add(&bucket, "c", "a", test_id("va")).unwrap();
        let node = |name: &str| {
            let mut shared = Shared::new(placeholder_fs());
            let cfg = ClusterConfig {
                bucket: Arc::clone(&bucket),
                liveness_bucket: None,
                root: "c".into(),
                node: name.into(),
                liveness: LivenessPolicy {
                    interval: Duration::from_millis(50),
                    stale_after: Duration::from_secs(2),
                    margin: Duration::from_millis(200),
                },
                gc: Some(GcPolicy::eager()),
                grace: Duration::ZERO,
                address_of: Arc::new(|n: &str| format!("addr-{n}")),
            };
            let agent = ClusterAgent::new(cfg, &mut shared, |_| {}).unwrap();
            shared.set_txg_interval_ms(1);
            (agent, shared)
        };
        let (n1, shared) = node("n1");
        wait_until("n1 has the volume", || {
            n1.round().unwrap();
            n1.owned_volume().is_some()
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let (served, end) = (shared.clone(), Arc::clone(&stop));
        std::thread::spawn(move || {
            let _ = churnfs_nfs::server::serve_concurrent_until(listener, served, end);
        });
        let (n2, shared2) = node("n2");
        n2.round().unwrap();

        let written = &AtomicU64::new(0);
        let acknowledged: Vec<String> = std::thread::scope(|s| {
            let writers: Vec<_> = (0..3)
                .map(|w| {
                    let stop = &stop;
                    s.spawn(move || write_until(addr, uuid, w, stop, written))
                })
                .collect();
            // A slow machine has written nothing after any fixed time.
            wait_until("a file is written", || written.load(SeqCst) > 0);
            std::thread::sleep(Duration::from_millis(30 + random(30)));
            n1.request_move("a", "n2").unwrap();
            wait_until("the volume moves to n2", || {
                let _ = n1.round();
                n2.round().unwrap();
                n2.owned_volume() == Some(test_id("va"))
            });
            writers
                .into_iter()
                .flat_map(|w| w.join().unwrap())
                .collect()
        });
        stop.store(true, SeqCst);
        assert!(!acknowledged.is_empty(), "round {round}: nothing written");
        settle(&shared2, shared2.slot().volume().unwrap());
        let (fs, _) = open_volume_read_only(Arc::clone(&bucket), "c", test_id("va"), None).unwrap();
        assert_all_there(&fs, &acknowledged);
        let _ = (n1.lease().stop(), n2.lease().stop());
    }
}

// -- group commit -----------------------------------------------------------

/// COMMITs and manifests while `clients` connections write and COMMIT.
fn commit_load(clients: usize) -> (usize, usize) {
    let r = Rig::new(clients);
    r.store.delay.store(100, SeqCst);
    let before = r.store.creates(MANIFEST).len();
    let end = Instant::now() + Duration::from_secs(4);
    let commits = std::thread::scope(|s| {
        let clients: Vec<_> = r
            .inos
            .iter()
            .map(|&ino| {
                let (addr, uuid) = (r.srv.addr, r.srv.uuid);
                s.spawn(move || {
                    let mut c = NfsClient::connect(&addr);
                    let mut n = 0;
                    while Instant::now() < end {
                        assert_eq!(write_status(&mut c, &uuid, ino, &[n as u8; 512]), 0);
                        assert_eq!(commit_status(&mut c, &uuid, ino), 0);
                        n += 1;
                    }
                    n
                })
            })
            .collect();
        clients.into_iter().map(|c| c.join().unwrap()).sum()
    });
    (commits, r.store.creates(MANIFEST).len() - before)
}

/// With 100 ms per PUT, more clients make larger commits, not more of them.
#[test]
fn more_clients_share_commits() {
    let (few, few_manifests) = commit_load(4);
    let (many, many_manifests) = commit_load(64);
    println!("4 clients: {few} COMMITs in {few_manifests}; 64: {many} in {many_manifests}");
    assert!(many_manifests * 2 <= few_manifests * 3);
    assert!(many * few_manifests >= 8 * few * many_manifests);
}
