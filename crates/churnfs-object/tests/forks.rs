//! The first use of a fork (`branch.rs`): what it costs, and what comes of it if
//! it ends anywhere, if others do the same, and if the name goes meanwhile.

mod common;

use std::collections::BTreeSet;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Barrier, Mutex};
use std::time::Duration;

use churnfs_core::engine::{entry_key, ForkExpiry, ForkLevel, Fs, FsError, NewFork, ROOT_INO};
use churnfs_object::branch::first_use_as;
use churnfs_object::keys::test_id;
use churnfs_object::liveness::{break_session, read_session};
use churnfs_object::manifest::TreeRoot;
use churnfs_object::{
    create_volume, first_use, open_volume, Asked, Bucket, BucketOp, CreateError, ETag, Fault,
    FaultBucket, Fetched, FirstUse, ForkPath, GcPolicy, LivenessPolicy, ManifestLog,
    MemObjectStore, NodeLease, ObjectMeta, ObjectVolume, ReplaceError, VolumeId, VolumeKeys,
};
use common::forks::{enlarge, enter, first, new_fork, said, session};
use common::{copy_of, on_each_store};

const B: usize = 4096;
/// So that a test which is wrong ends.
const LIMIT: Duration = Duration::from_secs(120);

type Open = (Fs, Arc<ObjectVolume>);
type Store = Arc<dyn Bucket>;

fn keys(root: &str, vol: VolumeId) -> VolumeKeys {
    VolumeKeys::new(root, vol).unwrap()
}

fn log_of(store: &Store, root: &str, vol: VolumeId) -> ManifestLog {
    ManifestLog::in_bucket(store.clone(), &keys(root, vol))
}

fn generations(store: &Store, root: &str, vol: VolumeId) -> Vec<u64> {
    log_of(store, root, vol).generations(0).unwrap()
}

fn all_keys(store: &Store) -> Vec<String> {
    store.list_after("", None).unwrap()
}

fn write(fs: &mut Fs, name: &str, data: &[u8]) {
    let ino = match fs.lookup(ROOT_INO, name.as_bytes()).unwrap() {
        Some((ino, _)) => ino,
        None => fs.create(ROOT_INO, name.as_bytes(), 0o644, 7, 0).unwrap(),
    };
    fs.write(ino, 0, data).unwrap();
}

fn read(fs: &Fs, name: &str) -> Vec<u8> {
    let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().expect(name);
    fs.read(ino, 0, 2000 * B).unwrap()
}

fn commit_eagerly((fs, volume): &mut Open, times: usize) {
    for _ in 0..times {
        fs.mark_txg_dirty();
        fs.commit().unwrap();
        volume.wait_gc();
    }
}

/// What is in the snapshot of [`parent`].
fn content() -> Vec<u8> {
    (0..20 * B).map(|i| (i / B + i % 7) as u8 + 1).collect()
}

/// The volume `p` with a snapshot that has the file `a`, and went on since.
fn parent(store: &Store, root: &str) -> (Open, u64) {
    let made = create_volume(store.clone(), root, test_id("p"), "n0", 1 << 20);
    let (mut fs, volume) = made.unwrap();
    volume.set_gc_policy(GcPolicy::eager());
    write(&mut fs, "a", &content());
    let snap = fs.snapshot_create(b"s").unwrap();
    write(&mut fs, "a", b"later");
    fs.commit().unwrap();
    ((fs, volume), snap)
}

fn nobody(f: &ForkPath) -> Result<Asked, FsError> {
    panic!("{f:?} is in the bucket");
}

/// A first use by a node that has a session of its own.
fn try_first(store: &Store, root: &str, f: &ForkPath) -> Result<FirstUse, FsError> {
    first_use_as(store, root, f, ("n1", session()), &mut nobody)
}

fn use_it(store: &Store, root: &str, f: &ForkPath) -> &'static str {
    said(&try_first(store, root, f).unwrap())
}

/// The fork has what the snapshot has, can be written, and is the same for the
/// next owner.
fn assert_works(store: &Store, root: &str, f: &ForkPath, (mut fs, volume): Open) {
    assert!(read(&fs, "a") == content());
    write(&mut fs, "own", b"own");
    fs.commit().unwrap();
    drop((fs, volume));
    let (fs, _) = open_volume(store.clone(), root, f.fork, "n9").unwrap();
    assert!(read(&fs, "a") == content() && read(&fs, "own") == b"own");
    fs.check().unwrap();
}

// -- a store that says what it does ------------------------------------------

type Action = Box<dyn FnOnce() + Send>;

struct Armed {
    op: BucketOp,
    key_part: String,
    after: bool,
    /// Matching calls left, this one included.
    left: usize,
    run: Action,
}

/// One call, with the numbers of its begin and its end among all those of calls.
#[derive(Clone)]
struct Seen {
    op: BucketOp,
    key: String,
    begin: u64,
    end: u64,
}

/// Runs an action before or after a chosen call, and notes all of them.
struct Hooked {
    inner: Store,
    armed: Mutex<Vec<Armed>>,
    clock: AtomicU64,
    seen: Mutex<Vec<Seen>>,
    /// Of every call, so that calls that could be side by side are.
    takes: Duration,
}

impl Hooked {
    fn new(inner: &Store) -> Arc<Self> {
        Self::slow(inner, Duration::ZERO)
    }

    fn slow(inner: &Store, takes: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner: inner.clone(),
            armed: Mutex::default(),
            clock: AtomicU64::new(0),
            seen: Mutex::default(),
            takes,
        })
    }

    /// Run `run` before the `nth` call of `op` for a key with `key_part`.
    fn before(
        &self,
        op: BucketOp,
        key_part: &str,
        nth: usize,
        run: impl FnOnce() + Send + 'static,
    ) {
        self.arm(op, key_part, nth, false, Box::new(run));
    }

    /// The same when the store has answered and the caller does not know yet.
    fn after(&self, op: BucketOp, key_part: &str, nth: usize, run: impl FnOnce() + Send + 'static) {
        self.arm(op, key_part, nth, true, Box::new(run));
    }

    fn arm(&self, op: BucketOp, key_part: &str, left: usize, after: bool, run: Action) {
        let key_part = key_part.to_string();
        self.armed.lock().unwrap().push(Armed {
            op,
            key_part,
            after,
            left,
            run,
        });
    }

    fn all_ran(&self) -> bool {
        self.armed.lock().unwrap().is_empty()
    }

    fn act(&self, op: BucketOp, key: &str, after: bool) {
        let mut due = Vec::new();
        let mut armed = self.armed.lock().unwrap();
        let mut i = 0;
        while i < armed.len() {
            let a = &mut armed[i];
            if a.op == op && a.after == after && key.contains(&a.key_part) {
                a.left -= 1;
                if a.left == 0 {
                    due.push(armed.remove(i).run);
                    continue;
                }
            }
            i += 1;
        }
        drop(armed);
        due.into_iter().for_each(|run| run());
    }

    fn through<T>(&self, op: BucketOp, key: &str, call: impl FnOnce() -> T) -> T {
        let begin = self.clock.fetch_add(1, SeqCst);
        self.act(op, key, false);
        if !self.takes.is_zero() {
            std::thread::sleep(self.takes);
        }
        let answer = call();
        self.act(op, key, true);
        let end = self.clock.fetch_add(1, SeqCst);
        let key = key.to_string();
        self.seen.lock().unwrap().push(Seen {
            op,
            key,
            begin,
            end,
        });
        answer
    }

    /// The calls since the last time.
    fn take(&self) -> Vec<Seen> {
        std::mem::take(&mut *self.seen.lock().unwrap())
    }

    fn count(&self, op: BucketOp, key_part: &str) -> usize {
        let seen = self.seen.lock().unwrap();
        let is = |s: &&Seen| s.op == op && s.key.contains(key_part);
        seen.iter().filter(is).count()
    }
}

/// How many of these calls came one after another, at most.
fn chain(mut calls: Vec<Seen>) -> usize {
    calls.sort_by_key(|c| c.end);
    let mut longest: Vec<usize> = Vec::new();
    for (i, c) in calls.iter().enumerate() {
        let before = (calls[..i].iter().zip(&longest)).filter(|(b, _)| b.end < c.begin);
        longest.push(1 + before.map(|(_, n)| *n).max().unwrap_or(0));
    }
    longest.into_iter().max().unwrap_or(0)
}

impl Bucket for Hooked {
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.through(BucketOp::Get, key, || self.inner.get(key))
    }
    fn get_range(&self, key: &str, at: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.through(BucketOp::GetRange, key, || {
            self.inner.get_range(key, at, len)
        })
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.through(BucketOp::List, dir, || self.inner.list_after(dir, after))
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.through(BucketOp::Delete, key, || self.inner.delete(key))
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.through(BucketOp::Head, key, || self.inner.head(key))
    }
    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        self.through(BucketOp::List, dir, || self.inner.list_meta(dir, after))
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.through(BucketOp::Get, key, || self.inner.get_if_changed(key, known))
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.through(BucketOp::PutCreate, key, || {
            self.inner.put_create_etag(key, data)
        })
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.through(BucketOp::Put, key, || self.inner.put_etag(key, data))
    }
    fn put_if_match(&self, key: &str, data: Vec<u8>, old: &ETag) -> Result<ETag, ReplaceError> {
        self.through(BucketOp::PutIfMatch, key, || {
            self.inner.put_if_match(key, data, old)
        })
    }
}

fn mem() -> Store {
    Arc::new(MemObjectStore::new())
}

// -- the way from a name to a volume -----------------------------------------

#[test]
fn a_name_becomes_a_volume() {
    on_each_store("forks-first-use", |connect, root| {
        let store = connect();
        let (mut p, snap) = parent(&store, root);
        // Another one, so that the slot is not the only one.
        enter(&mut p.0, test_id("p"), snap, test_id("other"));
        let f = enter(&mut p.0, test_id("p"), snap, test_id("b"));
        let (slot, _) =
            (p.0.fork_named(snap, test_id("b").to_string().as_bytes())
                .unwrap())
            .unwrap();
        assert_eq!(slot, f.entry);

        let store = connect();
        let node = session();
        let made = first_use_as(&store, root, &f, ("n1", node), &mut nobody).unwrap();
        let FirstUse::Opened(fs, volume) = made else {
            panic!("{}", said(&made));
        };
        let m = volume.last_manifest();
        assert_eq!((m.generation, m.session, m.owner.as_str()), (1, node, "n1"));
        let l = m.lineage.as_ref().unwrap();
        assert_eq!((l.entry, l.ancestors.len()), (f.entry, 1));
        assert_eq!(l.ancestors[0].volume, test_id("p").0);
        assert!(m.log.is_none() && m.loss.is_none());
        assert_eq!(m.snaps.forks, 0);
        assert!(read(&fs, "a") == content());
        // Reading is no reason to write.
        assert_eq!(generations(&store, root, f.fork), [1]);
        assert_works(&store, root, &f, (fs, volume));
        assert_eq!(use_it(&connect(), root, &f), "exists");
    });
}

/// Each range of blocks is from its own volume, and the entry is always the one in
/// the volume right above.
#[test]
fn a_fork_of_a_fork() {
    let store = mem();
    let (mut p, snap) = parent(&store, "r");
    let f = enter(&mut p.0, test_id("p"), snap, test_id("b"));
    let mut b = first(&store, "r", &f);
    write(&mut b.0, "b", b"of b");
    let snap = b.0.snapshot_create(b"s").unwrap();
    let g = enter(&mut b.0, test_id("b"), snap, test_id("c"));
    // Its own parent does not know it, and that one has no such entry.
    let wrong = ForkPath {
        parent: test_id("p"),
        ..g
    };
    let asked = first_use_as(&store, "r", &wrong, ("n", 1), &mut |_| Ok(Asked::LastWord));
    assert_eq!(said(&asked.unwrap()), "no such fork");
    let c = first(&store, "r", &g);
    let m = c.1.last_manifest();
    let of: Vec<[u8; 16]> = m.ancestors().iter().map(|a| a.volume).collect();
    assert_eq!(of, [test_id("p").0, test_id("b").0]);
    assert_eq!(m.lineage.unwrap().entry, g.entry);
    assert_eq!(read(&c.0, "b"), b"of b");
    assert_works(&store, "r", &g, c);
}

// -- requests ----------------------------------------------------------------

/// The longest chain of requests of `f`, without those for pages of the table of
/// the parent, and the one with them. Calls that could be side by side are not
/// always, so this tries until it finds no more than `most`.
fn requests(store: &Store, most: usize, mut f: impl FnMut(&Store, &Hooked)) -> (usize, usize) {
    let mut best = (usize::MAX, 0);
    for _ in 0..50 {
        let slow = Hooked::slow(store, Duration::from_millis(3));
        f(&(slow.clone() as Store), &slow);
        let mut calls = slow.take();
        let all = chain(calls.clone());
        calls.retain(|c| !c.key.contains("/page/"));
        best = best.min((chain(calls), all));
        if best.0 <= most {
            return best;
        }
    }
    panic!("{} requests one after another, not {most}", best.0);
}

/// A parent of 1 GiB and of 1 TiB, and more and more names in the snapshot.
#[test]
fn requests_of_a_first_use() {
    let (of_p, number) = (test_id("p"), AtomicU64::new(0));
    let next = || test_id(&format!("u{}", number.fetch_add(1, SeqCst)));
    for segments in [512, 512 << 10] {
        let store = mem();
        let made = create_volume(store.clone(), "r", of_p, "n0", 1 << 40);
        let (mut fs, volume) = made.unwrap();
        write(&mut fs, "a", &content());
        fs.commit().unwrap();
        drop((fs, volume));
        enlarge(&store, "r", of_p, segments);
        let (mut fs, volume) = open_volume(store.clone(), "r", of_p, "n0").unwrap();
        let snap = fs.snapshot_create(b"s").unwrap();
        let mut names = 0;
        for (upto, more) in [(1, 0), (1_000, 0), (20_000, 2)] {
            while names < upto {
                let uuid = VolumeId((names as u128 + 1).to_be_bytes());
                let name = format!("fork{names}");
                fs.fork_add(snap, &new_fork(name.as_bytes(), uuid)).unwrap();
                names += 1;
            }
            let id = next();
            let f = enter(&mut fs, of_p, snap, id);
            volume.wait_gc();

            // Nothing is known, up to the first byte of a file. Each try is that of
            // another fork.
            let mut left = vec![f];
            let (chain, all) = requests(&store, 12 + more, |store, _| {
                let f = match left.pop() {
                    Some(f) => f,
                    None => enter(&mut fs, of_p, snap, next()),
                };
                let (b, _volume) = first(store, "r", &f);
                assert!(read(&b, "a") == content());
            });
            println!("{segments} segments, {upto} names: first {chain}, {all} with pages");

            // One was made here, and is open. The next one is known already, and the
            // parent does not commit meanwhile.
            let (chain, all) = requests(&store, 5 + more, |store, calls| {
                let open = first(store, "r", &enter(&mut fs, of_p, snap, next()));
                let f = enter(&mut fs, of_p, snap, next());
                let g = enter(&mut fs, of_p, snap, next());
                drop(first(store, "r", &f));
                calls.take();
                drop(first(store, "r", &g));
                drop(open);
            });
            println!("{segments} segments, {upto} names: next {chain}, {all} with pages");

            // The same right after its name was committed: what is new of the tree
            // is read before the decision too.
            let (chain, all) = requests(&store, 9 + more, |store, calls| {
                let open = first(store, "r", &enter(&mut fs, of_p, snap, next()));
                let f = enter(&mut fs, of_p, snap, next());
                calls.take();
                drop(first(store, "r", &f));
                drop(open);
            });
            println!("{segments} segments, {upto} names: a new one {chain}, {all} with pages");
        }
    }
}

// -- it ends anywhere --------------------------------------------------------

/// Whichever request fails, before or after it took effect: the next one who wants
/// the fork gets it, with what is in the snapshot.
#[test]
fn a_crash_at_every_request() {
    on_each_store("forks-crash", |connect, root| {
        let store = connect();
        let (mut p, snap) = parent(&store, root);
        let (mut number, mut ended) = (0, BTreeSet::new());
        for op in [
            BucketOp::List,
            BucketOp::Get,
            BucketOp::GetRange,
            BucketOp::PutCreate,
        ] {
            for fault in [Fault::Broken, Fault::After] {
                for n in 1.. {
                    number += 1;
                    let f = enter(&mut p.0, test_id("p"), snap, test_id(&format!("c{number}")));
                    let net = Arc::new(FaultBucket::new(connect()));
                    net.fail_nth(op, "", n, fault);
                    let done = try_first(&(net.clone() as Store), root, &f);
                    let hit = net.calls(op) >= n as u64;
                    let what = format!("{op:?} {n}, {fault:?}");
                    match &done {
                        Ok(FirstUse::Opened(..)) => {}
                        Ok(other) => panic!("{what}: {}", said(other)),
                        Err(e) => assert!(hit, "{what}: {e}"),
                    }
                    drop(done);
                    net.heal();
                    let found = generations(&store, root, f.fork);
                    assert!([&[][..], &[1]].contains(&&found[..]), "{what}: {found:?}");

                    let store = connect();
                    let again = try_first(&store, root, &f).unwrap();
                    ended.insert(said(&again));
                    let open = match again {
                        FirstUse::Opened(fs, volume) => (fs, volume),
                        FirstUse::Exists => open_volume(store.clone(), root, f.fork, "n2").unwrap(),
                        other => panic!("{what}: {}", said(&other)),
                    };
                    assert_eq!(found.is_empty(), open.1.last_manifest().generation == 1);
                    assert_works(&store, root, &f, open);
                    if !hit {
                        break;
                    }
                }
            }
        }
        assert_eq!(ended, BTreeSet::from(["opened", "exists"]));
    });
}

/// The reply to the create of the decision is lost, or there was one already.
#[test]
fn what_the_decision_says_counts() {
    let inner = Arc::new(MemObjectStore::new());
    let store: Store = inner.clone();
    let (mut p, snap) = parent(&store, "r");
    let f = enter(&mut p.0, test_id("p"), snap, test_id("b"));
    drop(p);
    let key = keys("r", test_id("p")).fork_decision(f.entry, f.fork);
    for text in [None, Some("used"), Some("dropped"), Some("Used"), Some("")] {
        for fault in [None, Some(Fault::Broken), Some(Fault::After)] {
            let store: Store = Arc::new(copy_of(&inner));
            if let Some(text) = text {
                store.put_create(&key, text.into()).unwrap();
            }
            let net = Arc::new(FaultBucket::new(store.clone()));
            if let Some(fault) = fault {
                net.fail_nth(BucketOp::PutCreate, "/forks/", 1, fault);
            }
            let done = try_first(&(net as Store), "r", &f);
            let what = format!("{text:?}, {fault:?}");
            let (opened, made) = (matches!(done, Ok(FirstUse::Opened(..))), |store| {
                generations(store, "r", f.fork) == [1]
            });
            assert_eq!(opened, made(&store), "{what}");
            match (text, fault, &done) {
                // It is not there, and we do not know whether it will be.
                (None, Some(Fault::Broken), Err(_)) => {}
                (None | Some("used"), _, Ok(FirstUse::Opened(..))) => {}
                (Some("dropped"), _, Ok(FirstUse::Dropped)) => {}
                (Some("Used" | ""), _, Err(e)) => {
                    assert!(e.to_string().contains(&key), "{what}: {e}")
                }
                (_, _, Ok(u)) => panic!("{what}: {}", said(u)),
                (_, _, Err(e)) => panic!("{what}: {e}"),
            }
            if let Some(text) = text {
                assert_eq!(store.get(&key).unwrap().unwrap(), text.as_bytes());
            }
        }
    }
}

// -- others do the same ------------------------------------------------------

/// One node stops before any of its requests, another one runs up to any of its
/// own, then the first one goes on to its end, and then the other one.
#[test]
fn two_nodes_at_once() {
    let inner = Arc::new(MemObjectStore::new());
    let store: Store = inner.clone();
    let (mut p, snap) = parent(&store, "r");
    let f = enter(&mut p.0, test_id("p"), snap, test_id("b"));
    drop(p);
    let (mut both, mut by_second) = (0, 0);
    let ops = [
        BucketOp::List,
        BucketOp::Get,
        BucketOp::GetRange,
        BucketOp::PutCreate,
    ];
    let mut places: Vec<(BucketOp, usize)> = Vec::new();
    {
        let calls = Hooked::new(&(Arc::new(copy_of(&inner)) as Store));
        drop(first(&(calls.clone() as Store), "r", &f));
        for op in ops {
            places.extend((1..=calls.count(op, "")).map(|n| (op, n)));
        }
    }
    assert!(places.len() >= 8, "{places:?}");
    for &(op, n) in &places {
        for &(other_op, other_n) in &places {
            let store: Store = Arc::new(copy_of(&inner));
            let (a, b) = (Hooked::new(&store), Hooked::new(&store));
            let (reached, wait_reached) = mpsc::channel::<()>();
            let (go, wait_go) = mpsc::channel::<()>();
            let arrived = reached.clone();
            b.before(other_op, "", other_n, move || {
                arrived.send(()).unwrap();
                // Or the first one has ended.
                _ = wait_go.recv();
            });
            let second: Arc<Mutex<Option<std::thread::JoinHandle<_>>>> = Arc::default();
            let handle = second.clone();
            a.before(op, "", n, move || {
                let other = std::thread::spawn(move || {
                    let done = try_first(&(b as Store), "r", &f).unwrap();
                    // It may have needed fewer calls than alone.
                    _ = reached.send(());
                    done
                });
                wait_reached.recv_timeout(LIMIT).unwrap();
                *handle.lock().unwrap() = Some(other);
            });
            let one = try_first(&(a as Store), "r", &f).unwrap();
            drop(go);
            let other = second.lock().unwrap().take().expect("not reached");
            let two = other.join().unwrap();
            let what = format!("{op:?} {n}, {other_op:?} {other_n}");
            let mut said_by = [said(&one), said(&two)];
            by_second += usize::from(said_by[1] == "opened");
            said_by.sort();
            assert_eq!(said_by, ["exists", "opened"], "{what}");
            both += 1;
            let ((FirstUse::Opened(fs, volume), _) | (_, FirstUse::Opened(fs, volume))) =
                (one, two)
            else {
                unreachable!();
            };
            assert_eq!(generations(&store, "r", f.fork), [1], "{what}");
            assert!(read(&fs, "a") == content());
            drop((fs, volume));
        }
    }
    assert!(by_second > 0 && by_second < both, "{by_second} of {both}");
}

fn lease(store: &Store, node: &str) -> Arc<NodeLease> {
    NodeLease::start(store.clone(), "r", node, LivenessPolicy::default()).unwrap()
}

/// Two threads of one process would store the same manifest, and both take it for
/// their own.
#[test]
fn two_threads_of_one_process() {
    let store = mem();
    let (mut p, snap) = parent(&store, "r");
    let lease = lease(&store, "n1");
    for i in 0..40 {
        let f = enter(&mut p.0, test_id("p"), snap, test_id(&format!("t{i}")));
        // Both would come to that point.
        let slow: Store = Hooked::slow(&store, Duration::from_millis(1));
        let at_once = Barrier::new(2);
        let done = std::thread::scope(|s| {
            let one = || {
                at_once.wait();
                first_use(&slow, "r", &f, &lease, &mut nobody).unwrap()
            };
            let both = [s.spawn(one), s.spawn(one)];
            both.map(|t| t.join().unwrap())
        });
        let mut what = done.each_ref().map(said);
        what.sort();
        assert_eq!(what, ["exists", "opened"], "{i}");
    }
}

/// Many forks of one parent share the reads of it. 16 threads make one each, and
/// the first look at the parent after that waits until all have: so the next one is
/// enough for the others.
#[test]
fn many_first_uses_share_the_reads_of_the_parent() {
    const AT_ONCE: usize = 16;
    const ROUNDS: usize = 63;
    let inner = mem();
    let (mut p, snap) = parent(&inner, "r");
    let paths: Vec<ForkPath> = (0..AT_ONCE * ROUNDS + 1)
        .map(|i| {
            let fork = test_id(&format!("m{i}"));
            let name = fork.to_string();
            let new = new_fork(name.as_bytes(), fork);
            let entry = p.0.fork_add(snap, &new).unwrap().key;
            ForkPath {
                fork,
                parent: test_id("p"),
                entry,
            }
        })
        .collect();
    p.0.commit().unwrap();
    let calls = Hooked::new(&inner);
    let store: Store = calls.clone();
    // Keeps what is known of the parent.
    let _open = first(&store, "r", &paths[0]);
    calls.take();
    let p_log = keys("r", test_id("p")).manifest_dir();
    for round in paths[1..].chunks(AT_ONCE) {
        let (made, all_made) = mpsc::channel();
        for f in round {
            let (key, made) = (keys("r", f.fork).manifest(1), made.clone());
            calls.after(BucketOp::PutCreate, &key, 1, move || made.send(()).unwrap());
        }
        calls.before(BucketOp::List, &p_log, 1, move || {
            (0..AT_ONCE).for_each(|_| all_made.recv_timeout(LIMIT).unwrap());
        });
        std::thread::scope(|s| {
            for f in round {
                let store = &store;
                s.spawn(move || {
                    let (mut fs, _volume) = first(store, "r", f);
                    assert!(read(&fs, "a") == content());
                    write(&mut fs, "own", b"own");
                    fs.commit().unwrap();
                });
            }
        });
        assert!(calls.all_ran());
    }
    let looks = calls.count(BucketOp::List, &p_log);
    println!(
        "{} first uses, {looks} looks at the parent",
        AT_ONCE * ROUNDS
    );
    assert!(looks < AT_ONCE * ROUNDS / 2, "{looks}");
    for f in paths.iter().step_by(97).skip(1) {
        let (fs, _) = open_volume(inner.clone(), "r", f.fork, "n2").unwrap();
        assert!(read(&fs, "a") == content() && read(&fs, "own") == b"own");
    }
}

// -- the name goes meanwhile -------------------------------------------------

/// Another first use reads the parent, and its answer is from before the name went.
/// Who made its manifest after that must not go by it.
#[test]
fn an_older_answer_is_not_enough() {
    let inner = mem();
    let (mut p, snap) = parent(&inner, "r");
    let [f, g] = ["b", "c"].map(|v| enter(&mut p.0, test_id("p"), snap, test_id(v)));
    let calls = Hooked::new(&inner);
    let store: Store = calls.clone();
    // Both are known from now on.
    let h = enter(&mut p.0, test_id("p"), snap, test_id("d"));
    let _open = first(&store, "r", &h);

    let (answered, wait_answered) = mpsc::channel();
    let (made, wait_made) = mpsc::channel::<()>();
    let p_log = keys("r", test_id("p")).manifest_dir();
    calls.after(BucketOp::List, &p_log, 1, move || {
        answered.send(()).unwrap();
        wait_made.recv_timeout(LIMIT).unwrap();
    });
    let first_of_g = keys("r", g.fork).manifest(1);
    calls.after(BucketOp::PutCreate, &first_of_g, 1, move || {
        made.send(()).unwrap();
    });
    std::thread::scope(|s| {
        let other = s.spawn(|| use_it(&store, "r", &f));
        wait_answered.recv_timeout(LIMIT).unwrap();
        assert!(p.0.fork_remove(g.entry, &g.fork.0).unwrap());
        p.0.commit().unwrap();
        assert_eq!(use_it(&store, "r", &g), "no such fork");
        assert_eq!(other.join().unwrap(), "opened");
    });
    assert!(calls.all_ran());
}

/// What happens while a first use stands still.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Meanwhile {
    /// Another node makes the volume, goes on, and trims its first manifest.
    Made,
    /// The name is removed.
    Removed,
    /// And its slot gets another one.
    Replaced,
}

#[test]
fn who_stood_still_does_not_serve_what_has_changed() {
    let inner = Arc::new(MemObjectStore::new());
    let store: Store = inner.clone();
    let (mut p, snap) = parent(&store, "r");
    let f = enter(&mut p.0, test_id("p"), snap, test_id("b"));
    drop(p);
    let of_b = keys("r", f.fork);
    let p_log = keys("r", f.parent).manifest_dir();
    // Before the decision, before manifest 1, and before the look at the parent and
    // the one at the own log that follow.
    let places = [
        (BucketOp::PutCreate, "/forks/".to_string(), 1),
        (BucketOp::PutCreate, of_b.manifest(1), 1),
        (BucketOp::List, p_log, 2),
        (BucketOp::List, of_b.manifest_dir(), 2),
    ];
    use Meanwhile::*;
    for (i, (op, part, nth)) in places.iter().enumerate() {
        for what in [Made, Removed, Replaced] {
            let store: Store = Arc::new(copy_of(&inner));
            let calls = Hooked::new(&store);
            let others = store.clone();
            calls.before(*op, part, *nth, move || {
                if what == Made {
                    let mut b = match try_first(&others, "r", &f).unwrap() {
                        FirstUse::Opened(fs, volume) => (fs, volume),
                        // The one who stands still has made it.
                        FirstUse::Exists => open_volume(others.clone(), "r", f.fork, "n2").unwrap(),
                        other => panic!("{}", said(&other)),
                    };
                    // Where the one who stands still may go on, its next number must
                    // be there. Else only the age of what is trimmed helps.
                    let keep_manifests = if i == 2 { 100 } else { 4 };
                    b.1.set_gc_policy(GcPolicy {
                        keep_manifests,
                        ..GcPolicy::eager()
                    });
                    write(&mut b.0, "b", b"of the other");
                    commit_eagerly(&mut b, 12);
                    let left = generations(&others, "r", f.fork);
                    assert_eq!(left[0] > 1, i != 2, "{left:?}");
                    return;
                }
                let (mut fs, _) = open_volume(others, "r", f.parent, "n0").unwrap();
                assert!(fs.fork_remove(f.entry, &f.fork.0).unwrap());
                if what == Replaced {
                    // It begins its search in the same slot.
                    let name = f.fork.to_string();
                    let new = new_fork(name.as_bytes(), test_id("another"));
                    assert_eq!(
                        fs.fork_add(f.entry >> 23 & (1 << 39) - 1, &new)
                            .unwrap()
                            .key,
                        f.entry
                    );
                }
                fs.commit().unwrap();
            });
            let done = try_first(&(calls.clone() as Store), "r", &f).unwrap();
            assert!(calls.all_ran(), "{i} {what:?}");
            // The two looks after manifest 1 are side by side, so the other one may
            // be over. Then it is as if all this came after the first use: whoever
            // made the volume their own goes on, and our next commit fails.
            let over = match done {
                FirstUse::Opened(mut fs, _) => {
                    if what == Made {
                        write(&mut fs, "b", b"ours");
                        assert!(matches!(fs.commit(), Err(FsError::Fenced)), "{i}");
                    }
                    i == if what == Made { 2 } else { 3 }
                }
                FirstUse::Exists => what == Made,
                FirstUse::NoSuchFork => what != Made,
                _ => false,
            };
            assert!(over, "{i} {what:?}");
            let open = open_volume(store.clone(), "r", f.fork, "n3");
            match what {
                Made => assert_eq!(read(&open.unwrap().0, "b"), b"of the other"),
                _ => assert!(matches!(open.map(drop), Err(FsError::NotFound))),
            }
        }
    }
}

/// It is opened like any volume from its second manifest on. Before that its first
/// use may have ended before it knew whether the name was still there.
#[test]
fn an_open_at_the_first_manifest_looks_for_the_name() {
    let inner = Arc::new(MemObjectStore::new());
    let (mut p, snap) = parent(&(inner.clone() as Store), "r");
    let f = enter(&mut p.0, test_id("p"), snap, test_id("b"));
    drop((p, first(&(inner.clone() as Store), "r", &f)));
    let another = new_fork(b"x", test_id("another"));
    type Change = fn(&Store, &ForkPath, &NewFork);
    let change = |f: fn(&mut Fs, &ForkPath, &NewFork)| {
        move |store: &Store, path: &ForkPath, new: &NewFork| {
            let (mut fs, _) = open_volume(store.clone(), "r", path.parent, "n0").unwrap();
            f(&mut fs, path, new);
            fs.commit().unwrap();
        }
    };
    let removed = change(|fs, f, _| assert!(fs.fork_remove(f.entry, &f.fork.0).unwrap()));
    let replaced = change(|fs, f, new| {
        let name = f.fork.to_string();
        let new = NewFork {
            name: name.as_bytes(),
            ..*new
        };
        assert!(fs.fork_remove(f.entry, &f.fork.0).unwrap());
        let snap = fs.snapshot_page(0, 1).unwrap()[0].id;
        assert_eq!(fs.fork_add(snap, &new).unwrap().key, f.entry);
    });
    let gone: Change = |store, f, _| {
        for key in all_keys(store) {
            if key.contains(&f.parent.to_string()) {
                store.delete(&key).unwrap();
            }
        }
    };
    let cases: [(&str, Option<&dyn Fn(&Store, &ForkPath, &NewFork)>); 4] = [
        ("there", None),
        ("removed", Some(&removed)),
        ("replaced", Some(&replaced)),
        ("no parent", Some(&gone)),
    ];
    for (what, change) in cases {
        let store: Store = Arc::new(copy_of(&inner));
        if let Some(change) = change {
            change(&store, &f, &another);
        }
        let opened = open_volume(store.clone(), "r", f.fork, "n2");
        let Some(change) = change else {
            drop(opened.unwrap());
            assert_eq!(generations(&store, "r", f.fork), [1, 2]);
            continue;
        };
        let e = opened.map(drop).unwrap_err();
        assert!(matches!(e, FsError::NotFound), "{what}: {e:?}");
        assert_eq!(generations(&store, "r", f.fork), [1], "{what}");

        // It was opened once before that.
        let store: Store = Arc::new(copy_of(&inner));
        drop(open_volume(store.clone(), "r", f.fork, "n2").unwrap());
        change(&store, &f, &another);
        let calls = Hooked::new(&store);
        drop(open_volume(calls.clone(), "r", f.fork, "n2").unwrap());
        assert_eq!(calls.count(BucketOp::List, &f.parent.to_string()), 0);
    }
}

/// The parent goes on and deletes the objects that the manifest names which the
/// first use has just read.
#[test]
fn the_parent_compacts_meanwhile() {
    // In step 2 and in the look after manifest 1.
    for nth in [1, 2] {
        let inner = mem();
        let (mut p, snap) = parent(&inner, "r");
        p.1.set_gc_policy(GcPolicy {
            compact_live_percent: 90,
            ..GcPolicy::eager()
        });
        let f = enter(&mut p.0, test_id("p"), snap, test_id("b"));
        commit_eagerly(&mut p, 6);
        let calls = Hooked::new(&inner);
        let store: Store = calls.clone();
        let p = Arc::new(Mutex::new(p));
        // Changes the tree of snapshots, and leaves nothing of what it was.
        let go_on = {
            let p = p.clone();
            move || {
                let p = &mut *p.lock().unwrap();
                let n = session();
                for i in 0..60 {
                    let other = test_id(&format!("x{n}-{i}"));
                    enter(&mut p.0, test_id("p"), snap, other);
                }
                for _ in 0..12 {
                    p.1.compact().unwrap();
                    commit_eagerly(p, 3);
                }
            }
        };
        if nth == 2 {
            // Or the tree is the one that was read already.
            let first_of_b = keys("r", f.fork).manifest(1);
            calls.before(BucketOp::PutCreate, &first_of_b, 1, go_on.clone());
        }
        let manifests = keys("r", test_id("p")).manifest_dir();
        calls.after(BucketOp::Get, &manifests, nth, go_on);
        let (fs, volume) = first(&store, "r", &f);
        assert!(calls.all_ran(), "{nth}");
        // The read that found nothing was followed by another one.
        assert!(calls.count(BucketOp::Get, &manifests) > nth, "{nth}");
        drop((fs, volume));
    }
}

// -- the name is not there, or not right -------------------------------------

/// Only the owner of the parent knows of a name that it has not committed.
#[test]
fn a_name_that_is_not_in_the_bucket() {
    #[derive(Clone, Copy, PartialEq, Debug)]
    enum Does {
        Commits,
        SaysSo,
        LastWord,
        Later,
        Fails,
        /// Its commit is between our read and its answer.
        Before,
    }
    use Does::*;
    for (does, want) in [
        (Commits, "opened"),
        (SaysSo, "no such fork"),
        (LastWord, "no such fork"),
        (Later, "later"),
        (Fails, ""),
        (Before, "opened"),
    ] {
        for known in [false, true] {
            let store = mem();
            let (mut p, snap) = parent(&store, "r");
            let other = enter(&mut p.0, test_id("p"), snap, test_id("o"));
            let _open = known.then(|| first(&store, "r", &other));
            let name = test_id("b").to_string();
            let new = new_fork(name.as_bytes(), test_id("b"));
            let entry = p.0.fork_add(snap, &new).unwrap().key;
            let f = ForkPath {
                fork: test_id("b"),
                parent: test_id("p"),
                entry,
            };
            let before = all_keys(&store);
            let mut asked = 0;
            let done = first_use_as(&store, "r", &f, ("n1", session()), &mut |of| {
                assert_eq!(*of, f);
                asked += 1;
                if [Commits, Before].contains(&does) {
                    p.0.commit().unwrap();
                }
                match does {
                    Commits | SaysSo => Ok(Asked::Committed),
                    LastWord | Before => Ok(Asked::LastWord),
                    Later => Ok(Asked::Later),
                    Fails => Err(FsError::NoSpace),
                }
            });
            assert_eq!(asked, 1);
            match done {
                Ok(done) => assert_eq!(said(&done), want, "{does:?}"),
                Err(e) => assert!(does == Fails && matches!(e, FsError::NoSpace), "{e:?}"),
            }
            if want != "opened" {
                assert_eq!(all_keys(&store), before, "{does:?}");
            }
        }
    }
    // Nobody has ever heard of the parent.
    let store = mem();
    let f = ForkPath {
        fork: test_id("b"),
        parent: test_id("p"),
        entry: entry_key(1, 1),
    };
    let done = first_use_as(&store, "r", &f, ("n1", 1), &mut |_| Ok(Asked::LastWord));
    assert_eq!(said(&done.unwrap()), "no such fork");
    assert!(all_keys(&store).is_empty());
}

/// Before the first object is written.
#[test]
fn what_cannot_be_used_is_refused_first() {
    let store = mem();
    let (mut p, snap) = parent(&store, "r");
    let refused = |f: &ForkPath, session, want: &str| {
        let before = all_keys(&store);
        let done = first_use_as(&store, "r", f, ("n1", session), &mut nobody);
        let e = done.map(|u| said(&u)).unwrap_err();
        assert!(e.to_string().contains(want), "{e}");
        assert_eq!(all_keys(&store), before, "{want}");
        e
    };
    let mut special = |vol: &str, change: &dyn Fn(&mut NewFork)| {
        let mut new = new_fork(vol.as_bytes(), test_id(vol));
        change(&mut new);
        let entry = p.0.fork_add(snap, &new).unwrap().key;
        p.0.commit().unwrap();
        p.1.wait_gc();
        ForkPath {
            fork: test_id(vol),
            parent: test_id("p"),
            entry,
        }
    };
    let plain = special("plain", &|_| {});
    for (vol, change, item) in [
        (
            "at",
            (&|n: &mut NewFork| n.expiry = ForkExpiry::At(5)) as &dyn Fn(&mut NewFork),
            "V4.12",
        ),
        (
            "unused",
            &|n: &mut NewFork| n.expiry = ForkExpiry::Unused(5),
            "V4.12",
        ),
        (
            "local",
            &|n: &mut NewFork| n.level = ForkLevel::Local,
            "5.20",
        ),
        ("s3", &|n: &mut NewFork| n.level = ForkLevel::S3, "5.20"),
    ] {
        let e = refused(&special(vol, change), session(), item);
        assert!(matches!(e, FsError::IncompatibleFeature(_)), "{e:?}");
    }
    refused(&plain, 0, "session");
    drop(p);

    // A tree that this build does not know.
    let log = log_of(&store, "r", test_id("p"));
    let good = log.head(0).unwrap().unwrap();
    let mut m = good.next();
    let root = TreeRoot {
        block: 1000,
        gen: 1,
        len: 1,
        live_nodes: 1,
    };
    m.roots.more.push((900, root));
    let key = keys("r", test_id("p")).manifest(m.generation);
    store.put_create(&key, m.encode()).unwrap();
    refused(&plain, session(), "");
    store.delete(&key).unwrap();
    assert_eq!(use_it(&store, "r", &plain), "opened");
}

/// The manifest has 16 places for the volumes that a branch reads from.
#[test]
fn a_chain_of_forks_ends() {
    let store = mem();
    let (mut of, mut snap) = parent(&store, "r");
    for depth in 1..=17 {
        let id = of.1.vol_id();
        let f = enter(&mut of.0, id, snap, test_id(&format!("d{depth}")));
        if depth == 17 {
            let before = all_keys(&store);
            let e = try_first(&store, "r", &f).map(|u| said(&u)).unwrap_err();
            assert!(e.to_string().contains("16 others"), "{e}");
            assert_eq!(all_keys(&store), before);
            break;
        }
        of = first(&store, "r", &f);
        assert!(read(&of.0, "a") == content(), "{depth}");
        snap = of.0.snapshot_create(b"s").unwrap();
    }
}

// -- with a session ----------------------------------------------------------

/// What the session object must say about the volume, whatever comes of it.
#[test]
fn a_session_knows_what_it_may_have() {
    let inner = mem();
    let (mut p, snap) = parent(&inner, "r");
    let mut path = |vol: &str| enter(&mut p.0, test_id("p"), snap, test_id(vol));
    let net = Arc::new(FaultBucket::new(inner.clone()));
    let store: Store = net.clone();
    let lease = lease(&inner, "n1");
    let use_with = |f: &ForkPath, lease: &NodeLease| {
        first_use(&store, "r", f, lease, &mut |_| Ok(Asked::LastWord))
    };

    let f = path("good");
    let open = use_with(&f, &lease).unwrap();
    let FirstUse::Opened(fs, volume) = &open else {
        panic!("{}", said(&open));
    };
    assert_eq!(volume.last_manifest().session, lease.session());
    assert!(read(fs, "a") == content() && lease.left().is_empty());
    assert_eq!(said(&use_with(&f, &lease).unwrap()), "exists");
    assert!(lease.left().is_empty());

    // Nothing of these has reached the store.
    net.fail_nth(BucketOp::PutCreate, "/forks/", 1, Fault::Broken);
    assert!(use_with(&path("undecided"), &lease).is_err());
    assert!(lease.left().is_empty());
    // And of these it may have.
    let manifest = |f: &ForkPath| keys("r", f.fork).manifest(1);
    for (vol, fault) in [("lost", Fault::After), ("refused", Fault::Broken)] {
        let f = path(vol);
        net.fail_nth(BucketOp::PutCreate, &manifest(&f), 1, fault);
        // Or it would find out at once.
        net.fail_nth(BucketOp::Get, &manifest(&f), 1, Fault::Broken);
        assert!(use_with(&f, &lease).is_err());
        assert!(lease.left().contains(&f.fork), "{vol}");
        let again = said(&use_with(&f, &lease).unwrap());
        assert_eq!(again, if vol == "lost" { "exists" } else { "opened" });
    }
    // The look after the manifest fails.
    let f = path("unsure");
    let dir = keys("r", f.fork).manifest_dir();
    net.fail_nth(BucketOp::List, &dir, 2, Fault::Broken);
    assert!(use_with(&f, &lease).is_err());
    assert!(lease.left().contains(&f.fork));

    // A session that has ended makes nothing.
    let f = path("late");
    drop(open);
    lease.stop_clean().unwrap();
    let e = use_with(&f, &lease).map(|u| said(&u));
    assert!(e.is_err(), "{e:?}");
    assert!(generations(&inner, "r", f.fork).is_empty());
}

/// It is replaced between the decision and manifest 1.
#[test]
fn a_manifest_names_only_a_session_that_goes_on() {
    let inner = mem();
    let (mut p, snap) = parent(&inner, "r");
    let f = enter(&mut p.0, test_id("p"), snap, test_id("b"));
    let lease = lease(&inner, "n1");
    let calls = Hooked::new(&inner);
    let ending = lease.clone();
    calls.after(BucketOp::PutCreate, "/forks/", 1, move || {
        ending.stop().unwrap();
    });
    let store: Store = calls.clone();
    let done = first_use(&store, "r", &f, &lease, &mut nobody);
    let e = done.map(|u| said(&u));
    assert!(e.is_err() && calls.all_ran(), "{e:?}");
    assert!(generations(&inner, "r", f.fork).is_empty());
    // Anybody else may.
    assert_eq!(use_it(&inner, "r", &f), "opened");
}

/// Another node ends the session and takes the fork over after the last look at its
/// log.
#[test]
fn a_volume_of_a_session_that_has_ended_is_not_handed_out() {
    let inner = mem();
    let (mut p, snap) = parent(&inner, "r");
    let f = enter(&mut p.0, test_id("p"), snap, test_id("b"));
    let ours = lease(&inner, "n1");
    let calls = Hooked::new(&inner);
    let (others, ending) = (inner.clone(), ours.clone());
    let dir = keys("r", f.fork).manifest_dir();
    calls.after(BucketOp::List, &dir, 2, move || {
        let (node, session) = (ending.node(), ending.session());
        let (object, seen) = read_session(&*others, "r", node, session).unwrap().unwrap();
        let watched = (object.as_ref(), &seen);
        break_session(&*others, "r", node, session, watched, ("n2", 1)).unwrap();
        let (mut fs, _volume) = open_volume(others, "r", f.fork, "n2").unwrap();
        write(&mut fs, "b", b"of the other");
        fs.commit().unwrap();
        // It finds out with its next beat.
        ending.round();
        assert!(ending.is_replaced());
    });
    let store: Store = calls.clone();
    let done = first_use(&store, "r", &f, &ours, &mut nobody);
    let e = done.map(|u| said(&u));
    assert!(e.is_err() && calls.all_ran(), "{e:?}");
    let (fs, _) = open_volume(inner, "r", f.fork, "n3").unwrap();
    assert_eq!(read(&fs, "b"), b"of the other");
}
