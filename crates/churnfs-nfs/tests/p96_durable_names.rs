//! P96: the reply to a change of names or attributes comes after the commit
//! that has the change (item 3.27).
//!
//! What a crash would leave is read from the store with a read-only open while
//! the server still runs.

#[path = "common/mod.rs"]
mod common;

use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::{FaultPoint, Fs, FsError, ROOT_INO};
use churnfs_nfs::nfs4::{
    FATTR4_MODE, FATTR4_SIZE, FATTR4_TIME_MODIFY_SET, FILE_SYNC4, GUARDED4, NFS4ERR_EXIST,
    NFS4ERR_IO, NFS4ERR_SHARE_DENIED, NFS4_OK, OPEN4_CREATE, UNCHECKED4, WRITE_LT,
};
use churnfs_nfs::server::Shared;
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, BucketOp, CreateError, FaultBucket,
    GcPolicy, MemObjectStore, ObjectVolume,
};
use common::{av_time, av_u32, av_u64, establish_client, NfsClient, Ops, Reply, TestServer};

/// Nothing here takes this long unless it hangs.
const TIMEOUT: Duration = Duration::from_secs(20);
const MS: Duration = Duration::from_millis(1);
const MANIFEST: &str = "/manifest/";
/// Long enough to see that something does not happen.
const A_WHILE: Duration = Duration::from_millis(200);
/// Only the commits that somebody waits for.
const NEVER: u64 = 3_600_000;
/// The requests of a running volume.
const CALLS: [BucketOp; 7] = [
    BucketOp::PutCreate,
    BucketOp::Put,
    BucketOp::Get,
    BucketOp::GetRange,
    BucketOp::List,
    BucketOp::Delete,
    BucketOp::DeleteMany,
];

// -- the store of one node --------------------------------------------------

#[derive(Default)]
struct Gate {
    /// New manifests wait.
    closed: bool,
    /// So many may go through the closed gate.
    passes: usize,
    waiting: usize,
    /// No write reaches the store any more.
    cut: bool,
}

/// What one node sees of the store.
struct Net {
    store: Arc<MemObjectStore>,
    gate: Mutex<Gate>,
    changed: Condvar,
}

impl Net {
    fn new(store: &Arc<MemObjectStore>) -> Arc<Net> {
        Arc::new(Net {
            store: Arc::clone(store),
            gate: Mutex::default(),
            changed: Condvar::new(),
        })
    }

    fn set(&self, f: impl FnOnce(&mut Gate)) {
        f(&mut self.gate.lock().unwrap());
        self.changed.notify_all();
    }

    fn close(&self) {
        self.set(|g| g.closed = true);
    }

    fn open(&self) {
        self.set(|g| g.closed = false);
    }

    /// The node is gone: what waits at the gate fails too.
    fn cut(&self) {
        self.set(|g| (g.cut, g.closed) = (true, false));
    }

    /// Wait until a manifest stands at the closed gate.
    fn wait_for_commit(&self) {
        let g = self.gate.lock().unwrap();
        let none = |g: &mut Gate| g.waiting == 0 || g.passes > 0;
        let (_g, t) = self.changed.wait_timeout_while(g, TIMEOUT, none).unwrap();
        assert!(!t.timed_out(), "no commit");
    }
}

impl Bucket for Net {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        let mut g = self.gate.lock().unwrap();
        if g.closed && key.contains(MANIFEST) {
            g.waiting += 1;
            self.changed.notify_all();
            let held = |g: &mut Gate| g.closed && g.passes == 0;
            g = self.changed.wait_while(g, held).unwrap();
            g.waiting -= 1;
            g.passes = g.passes.saturating_sub(1);
            self.changed.notify_all();
        }
        let cut = g.cut;
        drop(g);
        if cut {
            return Err(io::Error::other("the node is gone").into());
        }
        self.store.put_create(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.store.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.store.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.store.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.store.delete(key)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.store.put(key, data)
    }
}

// -- the server under test --------------------------------------------------

struct Rig {
    store: Arc<MemObjectStore>,
    net: Arc<Net>,
    srv: TestServer,
}

impl Rig {
    /// Serve a new volume with the files f0, f1, ... of 8 bytes.
    fn new(files: usize) -> Rig {
        let store = Arc::new(MemObjectStore::new());
        let net = Net::new(&store);
        let (mut fs, sink) = create_volume(net.clone(), "r", "v", "n0", 1 << 18).unwrap();
        for i in 0..files {
            let name = format!("f{i}");
            let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
            fs.write(ino, 0, b"8 bytes!").unwrap();
        }
        fs.commit().unwrap();
        Rig::serve(store, net, fs, sink)
    }

    /// For tests that count commits: the first one may be planned already, with
    /// the default interval. Wait until it is over.
    fn quiet(files: usize) -> Rig {
        let r = Rig::new(files);
        std::thread::sleep(MS * 250);
        r
    }

    /// The node is gone, and another one takes the volume.
    fn next(self, node: &str) -> Rig {
        self.net.cut();
        let Rig { store, srv, .. } = self;
        let net = Net::new(&store);
        let (fs, sink) = open_volume(net.clone(), "r", "v", node).unwrap();
        fs.check().unwrap();
        drop(srv);
        Rig::serve(store, net, fs, sink)
    }

    fn serve(store: Arc<MemObjectStore>, net: Arc<Net>, fs: Fs, sink: Arc<ObjectVolume>) -> Rig {
        // No commits for the housekeeping of the volume.
        sink.set_gc_policy(GcPolicy {
            idle_commit_interval: Duration::from_secs(3600),
            orphan_scan_interval: Duration::from_secs(3600),
            compact_live_percent: 0,
            ..sink.gc_policy()
        });
        sink.wait_gc();
        let uuid = fs.uuid();
        let shared = Shared::new_volume(fs, sink);
        shared.set_txg_interval_ms(NEVER);
        Rig {
            store,
            net,
            srv: common::spawn_shared(shared, uuid),
        }
    }

    fn client(&self) -> NfsClient {
        let c = NfsClient::connect(&self.srv.addr);
        c.set_reply_timeout(TIMEOUT);
        c
    }

    /// In the root directory.
    fn root(&self) -> Ops {
        self.at(ROOT_INO)
    }

    fn at(&self, ino: u64) -> Ops {
        let mut ops = Ops::new();
        ops.putfh(&self.srv.uuid, ino);
        ops
    }

    fn mkdir(&self, name: &str) -> Ops {
        let mut ops = self.root();
        ops.create_dir(name.as_bytes(), 0o755);
        ops
    }

    fn create(&self, id: u64, name: &str) -> Ops {
        let mut ops = self.root();
        ops.open_create(id, b"owner", 3, name.as_bytes(), 0o644);
        ops
    }

    fn ino(&self, name: &str) -> u64 {
        let slot = self.srv.shared.slot();
        let fs = slot.fs.read().unwrap();
        entry(&fs, name).expect(name)
    }

    /// What a crash would leave now.
    fn stored(&self) -> Fs {
        let (fs, _) = open_volume_read_only(self.store.clone(), "r", "v", None).unwrap();
        fs.check().unwrap();
        fs
    }

    fn commits(&self) -> usize {
        let keys = self.store.object_keys();
        keys.iter().filter(|k| k.contains(MANIFEST)).count()
    }

    fn puts(&self) -> usize {
        self.store.object_count()
    }

    fn metric(&self, name: &str) -> u64 {
        let s = &self.srv.shared;
        let text = s.metrics.render(&s.connections, &s.throttle);
        let line = |l: &str| l.strip_prefix(name)?.trim().parse().ok();
        text.lines().find_map(line).unwrap_or(0)
    }

    fn until_waiting(&self, n: u64) {
        let begin = Instant::now();
        while self.metric("churnfs_replies_waiting") != n {
            assert!(begin.elapsed() < TIMEOUT, "{n} replies do not wait");
            std::thread::sleep(MS);
        }
    }
}

fn entry(fs: &Fs, name: &str) -> Option<u64> {
    let found = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
    found.map(|(ino, _)| ino)
}

/// The names in the root with all that SETATTR, LINK and RENAME change.
fn listing(fs: &Fs) -> Result<Vec<String>, FsError> {
    let one = |(name, ino, _): (Vec<u8>, u64, u8)| {
        let i = fs.getattr(ino)?;
        let name = String::from_utf8(name).unwrap();
        Ok(format!(
            "{name}: {ino} mode {:o} size {} links {} mtime {}",
            i.mode, i.size, i.nlink, i.mtime
        ))
    };
    fs.readdir(ROOT_INO)?.into_iter().map(one).collect()
}

fn size(bytes: u64) -> [(u32, Vec<u8>); 1] {
    [(FATTR4_SIZE, av_u64(bytes))]
}

// -- what a reply says ------------------------------------------------------

type Look = Box<dyn Fn(&Fs) -> bool>;

/// When the reply is there, so is the change, whatever made it.
#[test]
fn reply_means_stored() {
    let r = Rig::new(4);
    let mut c = r.client();
    let id = establish_client(&mut c, b"c");
    let there = |name: &'static str| -> Look { Box::new(move |fs| entry(fs, name).is_some()) };
    let mut cases: Vec<(&str, Ops, Look)> = Vec::new();
    cases.push(("CREATE dir", r.mkdir("dir"), there("dir")));
    let mut ops = r.root();
    ops.create_symlink(b"link", b"target");
    cases.push(("CREATE link", ops, there("link")));
    let modes = [("UNCHECKED", UNCHECKED4), ("GUARDED", GUARDED4)];
    for (name, how) in modes {
        let mut ops = r.root();
        let mode = [(FATTR4_MODE, av_u32(0o600))];
        let name_ = name.as_bytes();
        ops.open(id, b"owner", 3, OPEN4_CREATE, how, &mode, 0, name_);
        cases.push((name, ops, there(name)));
    }
    let mut ops = r.root();
    ops.open_exclusive(id, b"owner", 3, b"EXCLUSIVE", &[3; 8]);
    cases.push(("EXCLUSIVE", ops, there("EXCLUSIVE")));
    let mut ops = r.root();
    ops.open(
        id,
        b"owner",
        3,
        OPEN4_CREATE,
        UNCHECKED4,
        &size(0),
        0,
        b"f0",
    );
    let f0 = r.ino("f0");
    let empty = Box::new(move |fs: &Fs| fs.getattr(f0).unwrap().size == 0);
    cases.push(("truncating OPEN", ops, empty));
    let f1 = r.ino("f1");
    let attrs: [(&str, _, Look); 3] = [
        (
            "SETATTR mode",
            (FATTR4_MODE, av_u32(0o711)),
            Box::new(move |fs| fs.getattr(f1).unwrap().mode & 0o777 == 0o711),
        ),
        (
            "SETATTR size",
            (FATTR4_SIZE, av_u64(5)),
            Box::new(move |fs| fs.getattr(f1).unwrap().size == 5),
        ),
        (
            "SETATTR time",
            (
                FATTR4_TIME_MODIFY_SET,
                [av_u32(1), av_time(12_345)].concat(),
            ),
            Box::new(move |fs| fs.getattr(f1).unwrap().mtime == 12_345),
        ),
    ];
    for (what, attr, look) in attrs {
        let mut ops = r.at(f1);
        ops.setattr(&[attr]);
        cases.push((what, ops, look));
    }
    let mut ops = r.at(f1);
    ops.savefh();
    ops.putfh(&r.srv.uuid, ROOT_INO);
    ops.link(b"second");
    cases.push(("LINK", ops, there("second")));
    let mut ops = r.root();
    ops.savefh();
    ops.rename(b"f2", b"new");
    let moved = |fs: &Fs| entry(fs, "new").is_some() && entry(fs, "f2").is_none();
    cases.push(("RENAME", ops, Box::new(moved)));
    let mut ops = r.root();
    ops.remove(b"f3");
    let gone = |fs: &Fs| entry(fs, "f3").is_none();
    cases.push(("REMOVE", ops, Box::new(gone)));

    let mut lost = Vec::new();
    for (what, ops, look) in cases {
        c.check_ok(what.as_bytes(), ops);
        if !look(&r.stored()) {
            lost.push(what);
        }
    }
    assert!(lost.is_empty(), "confirmed, but not stored: {lost:?}");
}

/// The commit stands still: no reply, but the connection serves others, and
/// they see the change.
#[test]
fn no_reply_before_the_commit() {
    let r = Rig::new(0);
    let mut c = r.client();
    r.net.close();
    let made = c.send(b"mkdir", 0, r.mkdir("d").finish());
    r.net.wait_for_commit();
    r.until_waiting(1);
    let mut ops = r.root();
    ops.lookup(b"d");
    let looked = c.send(b"lookup", 0, ops.finish());
    let (xid, status, _) = c.receive_any().unwrap();
    assert_eq!((xid, status), (looked, NFS4_OK));
    std::thread::sleep(A_WHILE);
    assert_eq!(r.metric("churnfs_replies_waiting"), 1);
    assert!(entry(&r.stored(), "d").is_none());
    r.net.open();
    let (xid, status, _) = c.receive_any().unwrap();
    assert_eq!((xid, status), (made, NFS4_OK));
    assert!(entry(&r.stored(), "d").is_some());
}

/// 200 changes, each followed by the loss of the node. The next owner has all
/// that the last reply stood for.
#[test]
fn a_crash_after_the_reply() {
    let mut r = Rig::new(4);
    for n in 0..200u64 {
        let mut c = r.client();
        let id = establish_client(&mut c, b"c");
        let (f0, new) = (r.ino("f0"), format!("n{n}"));
        let new = new.as_bytes();
        let ops = match n % 8 {
            0 => r.mkdir(&format!("n{n}")),
            1 => r.create(id, &format!("n{n}")),
            2 => {
                let mut ops = r.at(f0);
                ops.setattr(&[(FATTR4_MODE, av_u32(0o600 | (n as u32 & 0o77)))]);
                ops
            }
            3 => {
                let mut ops = r.at(f0);
                ops.setattr(&size(n + 1));
                ops
            }
            4 => {
                let mut ops = r.at(f0);
                ops.savefh();
                ops.putfh(&r.srv.uuid, ROOT_INO);
                ops.link(new);
                ops
            }
            5 => {
                // The link replaces a file.
                let mut ops = r.root();
                ops.savefh();
                let from = format!("n{}", n - 1);
                ops.rename(from.as_bytes(), format!("n{}", n - 4).as_bytes());
                ops
            }
            6 => {
                let mut ops = r.root();
                ops.remove(format!("n{}", n - 5).as_bytes());
                ops
            }
            _ => {
                let mut ops = r.root();
                ops.open(id, b"o", 3, OPEN4_CREATE, UNCHECKED4, &size(0), 0, b"f0");
                ops
            }
        };
        c.check_ok(format!("change {n}").as_bytes(), ops);
        let told = listing(&r.srv.shared.slot().fs.read().unwrap()).unwrap();
        drop(c);
        r = r.next(&format!("n{}", n + 1));
        let now = listing(&r.srv.shared.slot().fs.read().unwrap()).unwrap();
        assert_eq!(now, told, "change {n} was confirmed");
    }
}

/// A commit that fails is the error of the OPEN. Nobody knows that open then,
/// so it denies nothing to others. One that its client has stays.
#[test]
fn an_error_takes_the_open_back() {
    let srv = common::spawn_concurrent_server(4096);
    let (mut one, mut two) = (NfsClient::connect(&srv.addr), NfsClient::connect(&srv.addr));
    let (a, b) = (
        establish_client(&mut one, b"one"),
        establish_client(&mut two, b"two"),
    );
    let root = || {
        let mut ops = Ops::new();
        ops.putfh(&srv.uuid, ROOT_INO);
        ops
    };
    let create = |id, flags, name: &[u8]| {
        let mut ops = root();
        ops.open_create(id, b"owner", flags, name, 0o644);
        ops
    };
    const ALL: u32 = 3 | 3 << 4;

    srv.arm_fault(FaultPoint::AfterFlush);
    let (status, replies) = one.call(b"open", create(a, 3, b"new"));
    assert_eq!((status, replies.len()), (NFS4ERR_IO, 2), "{replies:?}");
    two.check_ok(b"open", create(b, ALL, b"new"));

    // The second open of the same owner joins the first one.
    one.check_ok(b"open", create(a, 3, b"old"));
    srv.arm_fault(FaultPoint::AfterFlush);
    let mut ops = root();
    ops.create_dir(b"d", 0o755);
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.open_create(a, b"owner", 3, b"old", 0o644);
    let (status, _) = one.call(b"open", ops);
    assert_eq!(status, NFS4ERR_IO);
    let (status, _) = two.call(b"open", create(b, ALL, b"old"));
    assert_eq!(status, NFS4ERR_SHARE_DENIED);
}

/// An OPEN that waits for its commit comes again on another connection. Both
/// get the same answer, and only after the commit. If that fails, both get an
/// error, and the client has what it had before: with the old state ID and the
/// old modes, and the same number is good, as is the next one.
#[test]
fn a_repeated_open_waits_with_the_first() {
    for (fails, next) in [(false, 3), (true, 2), (true, 3)] {
        let r = Rig::quiet(1);
        let (mut one, mut two) = (r.client(), r.client());
        let id = establish_client(&mut one, b"c");
        let open = |ops: &mut Ops, n, flags| {
            ops.open_step(n, id, b"o", flags, OPEN4_CREATE, UNCHECKED4, &[], 0, b"f0");
        };
        let mut ops = r.root();
        open(&mut ops, 1, 1);
        let Reply::Open { stateid: held } = one.check_ok(b"open", ops)[1] else {
            panic!("no open")
        };
        // Joins it. For reading and writing, and nobody else may write.
        r.net.close();
        let mut first = r.mkdir("d");
        first.putfh(&r.srv.uuid, ROOT_INO);
        open(&mut first, 2, 3 | 2 << 4);
        one.send(b"open", 0, first.finish());
        r.net.wait_for_commit();
        let mut again = r.root();
        open(&mut again, 2, 3 | 2 << 4);
        two.send(b"again", 0, again.finish());
        r.until_waiting(2);
        match fails {
            true => r.net.cut(),
            false => r.net.open(),
        }
        let mut ids = Vec::new();
        for c in [&mut one, &mut two] {
            match c.receive_any() {
                Some((_, NFS4_OK, mut replies)) => ids.push(replies.pop()),
                Some((_, status, _)) => assert!(fails, "{status}"),
                None => assert!(fails, "no reply"),
            }
        }
        let state = &r.srv.shared.state;
        let key = r.srv.shared.slot().key(r.ino("f0"));
        let opens = state.opens_of(&key.volume);
        let (seqid, access, deny) = match fails {
            false => (1, 3, 2),
            true => (0, 1, 0),
        };
        assert_eq!(opens.len(), 1);
        let o = &opens[0];
        let found = (o.stateid.seqid, o.share_access, o.share_deny);
        assert_eq!(found, (seqid, access, deny), "fails: {fails}");
        assert_eq!(o.stateid.other, held[4..]);
        if !fails {
            let sid = [&1u32.to_be_bytes(), &held[4..]].concat();
            let want = Reply::Open {
                stateid: sid.try_into().unwrap(),
            };
            let want = format!("{:?}", Some(want));
            let got: Vec<_> = ids.iter().map(|r| format!("{r:?}")).collect();
            assert_eq!(got, [want.clone(), want]);
        }
        assert!(!fails || ids.is_empty(), "{ids:?}");
        state.close(&o.stateid, next).unwrap();
    }
}

// -- changes, opens and commits that meet -----------------------------------

/// A change that is made while a commit is uploaded is not in that commit, and
/// its reply does not come with it.
#[test]
fn a_change_during_an_upload_waits_for_the_next_commit() {
    let r = Rig::new(0);
    let (mut one, mut two) = (r.client(), r.client());
    r.net.close();
    one.send(b"mkdir", 0, r.mkdir("a").finish());
    r.net.wait_for_commit();
    two.send(b"mkdir", 0, r.mkdir("b").finish());
    r.until_waiting(2);
    r.net.set(|g| g.passes = 1);
    assert_eq!(one.receive_any().unwrap().1, NFS4_OK);
    r.net.wait_for_commit();
    let fs = r.stored();
    assert!(entry(&fs, "a").is_some() && entry(&fs, "b").is_none());
    std::thread::sleep(A_WHILE);
    assert_eq!(r.metric("churnfs_replies_waiting"), 1);
    r.net.open();
    assert_eq!(two.receive_any().unwrap().1, NFS4_OK);
    assert!(entry(&r.stored(), "b").is_some());
}

/// An OPEN with CREATE that finds the file of another client waits for the
/// commit that has it, and causes none.
#[test]
fn an_open_finds_a_create_in_flight() {
    let r = Rig::quiet(0);
    let (mut one, mut two) = (r.client(), r.client());
    let a = establish_client(&mut one, b"one");
    let b = establish_client(&mut two, b"two");
    let before = r.commits();
    r.net.close();
    one.send(b"open", 0, r.create(a, "f").finish());
    r.net.wait_for_commit();
    two.send(b"open", 0, r.create(b, "f").finish());
    r.until_waiting(2);
    std::thread::sleep(A_WHILE);
    assert_eq!(r.metric("churnfs_replies_waiting"), 2);
    r.net.open();
    for c in [&mut one, &mut two] {
        assert_eq!(c.receive_any().unwrap().1, NFS4_OK);
    }
    std::thread::sleep(A_WHILE);
    assert_eq!(r.commits() - before, 1);
}

/// An OPEN with CREATE of a file that is stored needs no commit, also if other
/// changes were made and stored before.
#[test]
fn open_of_a_stored_file_costs_nothing() {
    let r = Rig::quiet(1);
    let mut c = r.client();
    let id = establish_client(&mut c, b"c");
    c.check_ok(b"mkdir", r.mkdir("d"));
    let before = r.puts();
    for _ in 0..100 {
        c.check_ok(b"open", r.create(id, "f0"));
    }
    std::thread::sleep(A_WHILE);
    assert_eq!(r.puts(), before);
}

/// The changes of one request share a commit. An error of a later one does not
/// confirm the earlier ones early.
#[test]
fn one_commit_for_a_compound() {
    let r = Rig::quiet(0);
    let mut c = r.client();
    let before = r.commits();
    let mut ops = r.mkdir("d");
    ops.create_dir(b"e", 0o755);
    ops.setattr(&[(FATTR4_MODE, av_u32(0o700))]);
    ops.getattr(&[FATTR4_MODE]);
    c.check_ok(b"three", ops);
    assert_eq!(r.commits() - before, 1);
    let (ino, fs) = (r.ino("d"), r.stored());
    let (e, _) = fs.lookup(ino, b"e").unwrap().unwrap();
    assert_eq!(fs.getattr(e).unwrap().mode & 0o777, 0o700);

    r.net.close();
    let mut ops = r.mkdir("x");
    ops.putfh(&r.srv.uuid, ROOT_INO);
    ops.create_dir(b"x", 0o755);
    c.send(b"twice", 0, ops.finish());
    r.net.wait_for_commit();
    std::thread::sleep(A_WHILE);
    assert_eq!(r.metric("churnfs_replies_waiting"), 1);
    r.net.open();
    let (_, status, replies) = c.receive_any().unwrap();
    assert_eq!((status, replies.len()), (NFS4ERR_EXIST, 4), "{replies:?}");
    assert!(entry(&r.stored(), "x").is_some());
}

/// While one client waits, another one opens and locks the same and other
/// files, reads and writes.
#[test]
fn others_are_not_held_up() {
    let r = Rig::new(1);
    let (mut one, mut two) = (r.client(), r.client());
    let a = establish_client(&mut one, b"one");
    let b = establish_client(&mut two, b"two");
    r.net.close();
    one.send(b"open", 0, r.create(a, "new").finish());
    r.net.wait_for_commit();
    two.set_reply_timeout(Duration::from_secs(5));
    for name in ["new", "f0"] {
        let mut ops = r.root();
        ops.open_nocreate(b, name.as_bytes(), 3, name.as_bytes());
        let Reply::Open { stateid } = two.check_ok(b"open", ops)[1] else {
            panic!("no open")
        };
        let mut ops = r.at(r.ino(name));
        ops.lock_new(2, b, WRITE_LT, 0, u64::MAX, &stateid, name.as_bytes());
        ops.write(0, 0, b"data");
        ops.read(0, 4);
        two.check_ok(b"lock and write", ops);
    }
    r.net.open();
    assert_eq!(one.receive_any().unwrap().1, NFS4_OK);
}

/// Without the waiting: the reply comes at once, and a COMMIT of any file
/// stores the change.
#[test]
fn off_is_the_old_way() {
    let r = Rig::quiet(1);
    r.srv.shared.set_metadata_sync(false);
    let mut c = r.client();
    let id = establish_client(&mut c, b"c");
    let before = r.puts();
    c.check_ok(b"mkdir", r.mkdir("d"));
    c.check_ok(b"open", r.create(id, "new"));
    std::thread::sleep(A_WHILE);
    assert_eq!(r.puts(), before);
    let mut ops = r.at(r.ino("f0"));
    ops.write(0, FILE_SYNC4, b"data");
    c.check_ok(b"write", ops);
    let fs = r.stored();
    assert!(entry(&fs, "d").is_some() && entry(&fs, "new").is_some());
}

// -- an exclusive create that is sent again ---------------------------------

/// The same exclusive create from a new connection while the first one waits,
/// and from a new owner after a crash before and after the commit. Each time
/// it succeeds, and there is one file.
#[test]
fn exclusive_create_again() {
    for (crash, stored) in [(false, false), (true, false), (true, true)] {
        let what = format!("crash {crash}, stored {stored}");
        let mut r = Rig::new(0);
        let call = |r: &Rig, c: &mut NfsClient, verifier| {
            let id = establish_client(c, b"c");
            let mut ops = r.root();
            ops.open_exclusive(id, b"owner", 3, b"f", &[verifier; 8]);
            ops.getfh();
            c.send(b"open", 0, ops.finish());
        };
        let mut first = r.client();
        r.net.close();
        call(&r, &mut first, 1);
        r.net.wait_for_commit();
        let ino = r.ino("f");
        if stored {
            r.net.open();
            assert_eq!(first.receive_any().unwrap().1, NFS4_OK);
        }
        if crash {
            drop(first);
            r = r.next("n1");
            let found = entry(&r.srv.shared.slot().fs.read().unwrap(), "f");
            assert_eq!(found, stored.then_some(ino), "{what}");
        }
        let mut again = r.client();
        call(&r, &mut again, 1);
        if !crash {
            r.until_waiting(2);
            std::thread::sleep(A_WHILE);
            assert_eq!(r.metric("churnfs_replies_waiting"), 2);
            r.net.open();
        }
        let (_, status, replies) = again.receive_any().unwrap();
        assert_eq!(status, NFS4_OK, "{what}: {replies:?}");
        let Reply::Fh(fh) = &replies[2] else {
            panic!("{replies:?}")
        };
        let fs = r.stored();
        assert_eq!(entry(&fs, "f"), Some(fh.inode), "{what}");
        assert_eq!(listing(&fs).unwrap().len(), 1, "{what}");
        // Another client's create is no repetition.
        call(&r, &mut again, 2);
        assert_eq!(again.receive_any().unwrap().1, NFS4ERR_EXIST, "{what}");
    }
}

// -- what it costs ----------------------------------------------------------

/// One way to use the server: files only made, or as tar makes them, with
/// 4 KiB of data, a COMMIT, a mode and a time.
fn use_it(c: &mut NfsClient, uuid: &[u8; 16], id: u64, name: &str, tar: bool) {
    let at = |ino| {
        let mut ops = Ops::new();
        ops.putfh(uuid, ino);
        ops
    };
    let mut ops = at(ROOT_INO);
    ops.open_create(id, name.as_bytes(), 3, name.as_bytes(), 0o600);
    ops.getfh();
    let replies = c.check_ok(b"open", ops);
    let (Reply::Open { stateid }, Reply::Fh(fh)) = (&replies[1], &replies[2]) else {
        panic!("{replies:?}")
    };
    let ino = fh.inode;
    if tar {
        let mut ops = at(ino);
        ops.write(0, 0, &[7; 4096]);
        ops.commit();
        c.check_ok(b"write", ops);
        let time = [av_u32(1), av_time(12_345)].concat();
        let mut ops = at(ino);
        ops.setattr(&[(FATTR4_MODE, av_u32(0o644)), (FATTR4_TIME_MODIFY_SET, time)]);
        c.check_ok(b"setattr", ops);
    }
    let mut ops = at(ino);
    ops.close(2, stateid);
    c.check_ok(b"close", ops);
}

/// Prints a table: files, commits and requests to the store per second.
#[test]
#[ignore = "a measurement; CHURNFS_MEASURE_SECS per line, default 5"]
fn measure() {
    let secs = std::env::var("CHURNFS_MEASURE_SECS").map_or(5, |s| s.parse().unwrap());
    let limit = Duration::from_secs(secs);
    println!("store delay clients work sync   files/s  ms/file commits/s requests/s");
    let img = std::env::temp_dir().join(format!("p96-{}.img", std::process::id()));
    for delay in [None, Some(0), Some(20), Some(100)] {
        for (clients, tar, on) in [1, 64, 1000]
            .into_iter()
            .flat_map(|c| [(c, false), (c, true)])
            .flat_map(|(c, tar)| [(c, tar, true), (c, tar, false)])
        {
            let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
            let shared = match delay {
                None => {
                    let _ = std::fs::remove_file(&img);
                    Shared::new(Fs::format(&img, 1 << 20).unwrap())
                }
                Some(_) => {
                    let (fs, sink) = create_volume(net.clone(), "r", "v", "n0", 1 << 20).unwrap();
                    Shared::new_volume(fs, sink)
                }
            };
            shared.set_metadata_sync(on);
            let uuid = shared.slot().fs.read().unwrap().uuid();
            let srv = common::spawn_shared(shared, uuid);
            let start = std::sync::Barrier::new(clients + 1);
            let calls = || CALLS.iter().map(|&op| net.calls(op)).sum::<u64>();
            let commits = || srv.shared.slot().fs.read().unwrap().generation();
            let (files, before, took) = std::thread::scope(|s| {
                let one = |w: usize| {
                    // Not all at once, for a short backlog of the listener.
                    let mut c = NfsClient::connect(&srv.addr);
                    c.set_reply_timeout(Duration::from_secs(120));
                    let id = establish_client(&mut c, format!("c{w}").as_bytes());
                    let start = &start;
                    s.spawn(move || {
                        start.wait();
                        let (begin, mut n) = (Instant::now(), 0u64);
                        while begin.elapsed() < limit {
                            use_it(&mut c, &uuid, id, &format!("w{w}-{n}"), tar);
                            n += 1;
                        }
                        n
                    })
                };
                let all: Vec<_> = (0..clients).map(one).collect();
                let each = Duration::from_millis(delay.unwrap_or(0));
                CALLS.iter().for_each(|&op| net.set_delay(op, each));
                let (before, begin) = ((commits(), calls()), Instant::now());
                start.wait();
                let files: u64 = all.into_iter().map(|t| t.join().unwrap()).sum();
                (files, before, begin.elapsed().as_secs_f64())
            });
            println!(
                "{:>5} {:5} {clients:7} {:>4} {:>4} {:9.1} {:8.2} {:9.1} {:10.1}",
                if delay.is_none() { "image" } else { "s3" },
                delay.unwrap_or(0),
                if tar { "tar" } else { "make" },
                if on { "on" } else { "off" },
                files as f64 / took,
                took * 1e3 * clients as f64 / files as f64,
                (commits() - before.0) as f64 / took,
                (calls() - before.1) as f64 / took,
            );
            net.heal();
        }
    }
    let _ = std::fs::remove_file(&img);
}
