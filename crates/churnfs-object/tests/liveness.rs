//! Plan step 3a: sessions and the stale-read bound. An owner serves only while
//! its beats are stored; a taker waits until the owner's session has been still
//! for T + margin and breaks it, and by then the owner has stopped serving; an
//! owner that stopped cleanly, or whose session somebody else has broken, needs
//! no wait; an owner learns from its next beat that its session is over; two
//! takers race and one wins.
//! One process per node ID: a second one is refused, and a restarted one
//! waits until the first has surely ended.

mod common;

use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_object::bucket::{CreateError, ETag, Fetched, ObjectMeta, ReplaceError};
use churnfs_object::keys::test_id;
use churnfs_object::liveness::{
    acquire_volume, break_session, read_claim, read_session, Claim, Free, LivenessPolicy,
    NodeLease, SessionObject, SessionState,
};
use churnfs_object::manifest::LogMark;
use churnfs_object::namespace::{Control, ControlLog, Controller, MembersTable};
use churnfs_object::{
    create_volume, force_volume, open_volume, open_volume_at, Bucket, ClusterKeys, FaultBucket,
    Loss, ManifestLog, MemObjectStore, VolumeKeys,
};
use common::on_each_store;

const SIZE: u64 = 1 << 20;

fn policy() -> LivenessPolicy {
    LivenessPolicy {
        interval: Duration::from_millis(40),
        stale_after: Duration::from_millis(300),
        margin: Duration::from_millis(150),
    }
}

fn wait_for(what: &str, limit: Duration, mut cond: impl FnMut() -> bool) {
    let start = Instant::now();
    while !cond() {
        assert!(start.elapsed() < limit, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A commit that is not empty: it shows that the owner served.
fn change(fs: &mut Fs) {
    let ino = match fs.lookup(ROOT_INO, b"f").unwrap() {
        Some((ino, _)) => ino,
        None => fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap(),
    };
    fs.write(ino, 0, b"x").unwrap();
    fs.commit().unwrap();
}

/// The object of the session of `lease`.
fn session_of(store: &Arc<dyn Bucket>, lease: &NodeLease) -> SessionObject {
    let found = read_session(store.as_ref(), "r", lease.node(), lease.session()).unwrap();
    found.expect("no session object").0.unwrap()
}

/// The session that has the ID of `node`.
fn claim_of(store: &Arc<dyn Bucket>, root: &str, node: &str) -> u64 {
    let claim = read_claim(store.as_ref(), root, node).unwrap();
    claim.expect("no claim").0.unwrap().session
}

/// A fresh volume created by "mkfs", which has no session.
fn new_volume(store: &Arc<dyn Bucket>) {
    let (mut fs, _) = create_volume(store.clone(), "r", test_id("v"), "mkfs", SIZE).unwrap();
    fs.commit().unwrap();
}

#[test]
fn owner_serves_only_while_rounds_succeed() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let net = Arc::new(FaultBucket::new(store.clone()));
    let bucket: Arc<dyn Bucket> = net.clone();
    let lease = NodeLease::start(bucket.clone(), "r", "a", policy()).unwrap();
    let (_fs, sink, why) = acquire_volume(&bucket, "r", test_id("v"), &lease, |_| {}).unwrap();
    assert_eq!(why, Free::NoSession, "mkfs has none");
    assert!(sink.serving());

    // Cut off from the store: it stops serving within T.
    net.set_down(true);
    let cut_at = Instant::now();
    wait_for("serving to stop", Duration::from_secs(5), || {
        !sink.serving()
    });
    assert!(cut_at.elapsed() <= policy().stale_after + policy().interval * 2);
    assert!(!sink.is_fenced(), "unconfirmed is not fenced");

    // Back, and nobody took over: it serves again.
    net.set_down(false);
    wait_for("serving to resume", Duration::from_secs(5), || {
        sink.serving()
    });
}

#[test]
fn taker_waits_until_the_owner_stopped_serving() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs_a, sink_a, _) =
        acquire_volume(&store, "r", test_id("v"), &lease_a, |_| {}).unwrap();
    let ino = fs_a.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs_a.write(ino, 0, b"from a").unwrap();
    fs_a.commit().unwrap();

    let (tx, rx) = mpsc::channel();
    let (s, old) = (store.clone(), sink_a.clone());
    let taker = std::thread::spawn(move || {
        let lease_b = NodeLease::start(s.clone(), "r", "b", policy()).unwrap();
        let (fs, sink, why) = acquire_volume(&s, "r", test_id("v"), &lease_b, |_| {}).unwrap();
        let _ = tx.send((Instant::now(), old.serving()));
        (fs, sink, why, lease_b)
    });
    // While a beats, b keeps waiting.
    assert!(
        rx.recv_timeout(policy().takeover_wait() * 4).is_err(),
        "took over from a live owner"
    );
    assert!(sink_a.serving());

    // a hangs (no more rounds, no clean stop).
    drop(lease_a);
    let hung_at = Instant::now();
    let (took_at, both) = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("b took over");
    let (fs_b, sink_b, why, _lease_b) = taker.join().unwrap();
    // The bound: a stopped serving before b took over.
    assert!(!both, "old owner still serving after takeover");
    assert_eq!(why, Free::Broken);
    // Counted from a's last beat, usually one interval before. (More on
    // a busy machine.)
    assert!(took_at - hung_at >= policy().takeover_wait() / 2);
    assert!(sink_b.serving());
    assert_eq!(fs_b.read(ino, 0, 6).unwrap(), b"from a");

    // a's next commit is fenced.
    fs_a.write(ino, 0, b"late").unwrap();
    assert!(matches!(fs_a.commit(), Err(FsError::Fenced)));
    assert!(sink_a.is_fenced());
}

#[test]
fn clean_stop_and_restart_need_no_wait() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs_a, _sink_a, _) =
        acquire_volume(&store, "r", test_id("v"), &lease_a, |_| {}).unwrap();
    fs_a.commit().unwrap();
    wait_for("a beat", Duration::from_secs(5), || {
        session_of(&store, &lease_a).volumes == [test_id("v").to_string()]
    });
    let first = session_of(&store, &lease_a);
    assert_eq!(first.state, SessionState::Live);
    assert_eq!(claim_of(&store, "r", "a"), lease_a.session());

    // a stops cleanly and starts again: no wait.
    drop(fs_a);
    lease_a.stop_clean().unwrap();
    assert_eq!(session_of(&store, &lease_a).state, SessionState::Stopped);
    let start = Instant::now();
    let lease_a2 = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs_a2, sink_a2, why) =
        acquire_volume(&store, "r", test_id("v"), &lease_a2, |_| {}).unwrap();
    assert_eq!(why, Free::Stopped);
    assert!(sink_a2.was_here(), "with another session");
    assert!(start.elapsed() < policy().takeover_wait());
    assert_eq!(claim_of(&store, "r", "a"), lease_a2.session());

    // a stops cleanly: b need not wait.
    fs_a2.commit().unwrap();
    drop(fs_a2);
    lease_a2.stop().unwrap();
    let start = Instant::now();
    let lease_b = NodeLease::start(store.clone(), "r", "b", policy()).unwrap();
    let (_fs_b, sink_b, why) = acquire_volume(&store, "r", test_id("v"), &lease_b, |_| {}).unwrap();
    assert_eq!(why, Free::Unclean, "it promised nothing");
    assert!(start.elapsed() < policy().takeover_wait());
    assert!(sink_b.serving());
}

/// A crashed node waits before it has its ID again, and then has its volume
/// at once.
#[test]
fn crash_restart_waits() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs_a, sink_a, _) =
        acquire_volume(&store, "r", test_id("v"), &lease_a, |_| {}).unwrap();
    fs_a.commit().unwrap();
    lease_a.round();
    let last = Instant::now();
    drop(lease_a);
    let lease = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    assert!(last.elapsed() >= policy().takeover_wait() - policy().interval);
    assert!(!sink_a.serving(), "the process before still serves");
    let start = Instant::now();
    let (_fs, sink, why) = acquire_volume(&store, "r", test_id("v"), &lease, |_| {}).unwrap();
    assert_eq!(why, Free::Broken);
    assert!(start.elapsed() < policy().takeover_wait());
    assert!(sink.serving());
    assert_eq!(sink.last_manifest().session, lease.session());
}

/// A second process with the ID of a running node.
#[test]
fn duplicate_node_id_is_refused() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let first = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs, sink, _) = acquire_volume(&store, "r", test_id("v"), &first, |_| {}).unwrap();
    let second = NodeLease::start(store.clone(), "r", "a", policy());
    let e = second.err().expect("two processes run as one node");
    assert_eq!(e.kind(), std::io::ErrorKind::AlreadyExists);
    assert!(
        e.to_string()
            .contains("node id a is in use by another process"),
        "{e}"
    );
    // The first one has noticed nothing.
    first.round();
    assert!(!first.is_replaced() && sink.serving());
    assert_eq!(claim_of(&store, "r", "a"), first.session());
    assert_eq!(session_of(&store, &first).state, SessionState::Live);
    fs.commit().unwrap();
}

/// Two processes with one node ID start at the same moment: a new node, and
/// one that has crashed.
#[test]
fn two_starts_at_once_one_survives() {
    // Long enough that a busy machine does not make the winner look dead.
    let policy = LivenessPolicy {
        interval: Duration::from_millis(40),
        stale_after: Duration::from_millis(1500),
        margin: Duration::from_millis(500),
    };
    let both = |store: &Arc<dyn Bucket>, root: &str| {
        let go = std::sync::Barrier::new(2);
        let mut won: Vec<_> = std::thread::scope(|s| {
            let start = || {
                go.wait();
                NodeLease::start(store.clone(), root, "a", policy.clone())
            };
            let (x, y) = (s.spawn(start), s.spawn(start));
            [x.join().unwrap(), y.join().unwrap()]
                .into_iter()
                .filter_map(Result::ok)
                .collect()
        });
        assert_eq!(won.len(), 1, "{root}: survivors");
        let won = won.pop().unwrap();
        won.round();
        assert!(!won.is_replaced());
        assert_eq!(claim_of(store, root, "a"), won.session());
        won
    };
    on_each_store("twostarts", |connect, root| {
        let store = connect();
        std::thread::scope(|s| {
            for i in 0..50 {
                let (both, store) = (&both, &store);
                s.spawn(move || {
                    let root = format!("{root}/{i}");
                    drop(both(store, &root)); // crashes
                    both(store, &root);
                });
            }
        });
    });
}

/// Somebody deletes the session object of a running node. That ends it: nobody
/// waits, and the node finds out with its next beat.
#[test]
fn deleted_session() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    // Its rounds come only when the test says so.
    let by_hand = LivenessPolicy {
        interval: Duration::from_secs(3600),
        ..policy()
    };
    for node in ["b", "a"] {
        let lease_a = NodeLease::start(store.clone(), "r", "a", by_hand.clone()).unwrap();
        let (mut fs, sink_a, _) =
            acquire_volume(&store, "r", test_id("v"), &lease_a, |_| {}).unwrap();
        change(&mut fs);
        let keys = ClusterKeys::new("r").unwrap();
        let key = keys.session("a", lease_a.session()).unwrap();
        store.delete(&key).unwrap();
        let deleted = Instant::now();
        let lease = NodeLease::start(store.clone(), "r", node, policy()).unwrap();
        let (mut fs, _sink, why) =
            acquire_volume(&store, "r", test_id("v"), &lease, |_| {}).unwrap();
        assert_eq!(why, Free::Missing);
        assert!(deleted.elapsed() < policy().takeover_wait());
        // Not in a later round than this one.
        lease_a.round();
        assert!(lease_a.is_replaced() && sink_a.is_fenced());
        assert!(store.get(&key).unwrap().is_none(), "created again");
        let e = acquire_volume(&store, "r", test_id("v"), &lease_a, |_| {}).err();
        let e = e.unwrap().to_string();
        assert!(e.contains("was ended by another process"), "{e}");
        change(&mut fs);
        drop(fs);
        lease.stop().unwrap();
    }
}

/// A controller deletes the object of a session that ended, though its process
/// still has a beat under way that creates it. That confirms nothing.
#[test]
fn a_session_is_not_created_twice() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let lease = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let keys = ClusterKeys::new("r").unwrap();
    let key = keys.session("a", lease.session()).unwrap();
    let first = store.get(&key).unwrap().unwrap();
    lease.stop().unwrap();
    store.delete(&key).unwrap();
    store.put_create(&key, first).unwrap();
    lease.round();
    std::thread::sleep(policy().stale_after / 2);
    new_volume(&store);
    assert!(acquire_volume(&store, "r", test_id("v"), &lease, |_| {}).is_err());
    // The next process sees a session that does not beat.
    let start = Instant::now();
    NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    assert!(start.elapsed() >= policy().takeover_wait() - policy().interval);
}

/// What the log of node `a` was synced to, by its session 7.
const SYNCED: &str = "synced=0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b:9:4096:0000001f";
const PROOF: &str = "run=00000000000000ab lock=b-1:16:17";

/// `text` without the two words that differ in each process and each beat.
fn without_run(text: &str) -> String {
    let random = |w: &&str| w.starts_with("run=") || w.starts_with("beat=");
    let words = || text.trim_end().split(' ');
    assert_eq!(words().filter(random).count(), 2, "{text}");
    let rest: Vec<&str> = words().filter(|w| !random(w)).collect();
    rest.join(" ") + "\n"
}

/// Node `a` had session 7, with these words about its log.
fn last_session(store: &Arc<dyn Bucket>, state: &str, words: &str) {
    let keys = ClusterKeys::new("r").unwrap();
    let text = format!("cowses1 a 0000000000000007 5 {state} vols=v {words}\n");
    store
        .put(&keys.session("a", 7).unwrap(), text.into())
        .unwrap();
    let claim = Claim {
        node: "a".into(),
        session: 7,
    };
    store.put(&keys.node("a").unwrap(), claim.encode()).unwrap();
}

/// The object of `session` of node `a`, as it is stored.
fn text_of(store: &Arc<dyn Bucket>, session: u64) -> String {
    let key = ClusterKeys::new("r").unwrap().session("a", session);
    String::from_utf8(store.get(&key.unwrap()).unwrap().unwrap()).unwrap()
}

/// This build does not use a log. The next one that does finds out from the
/// session before it how far the log was, whatever ran in between.
#[test]
fn a_session_repeats_how_far_the_log_was() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    last_session(&store, "live", &format!("{PROOF} {SYNCED} load=7"));
    let repeats = |lease: &NodeLease, state| {
        let text = without_run(&text_of(&store, lease.session()));
        let (start, end) = (format!("cowses1 a {:016x} ", lease.session()), SYNCED);
        assert!(text.starts_with(&start), "{text}");
        assert!(
            text.ends_with(&format!(" {state} vols= {end} unclean\n")),
            "{text}"
        );
    };
    let first = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    // Whoever breaks a session keeps its words, also those it does not know.
    let by = format!("by=a:{:016x}", first.session());
    let broken =
        format!("cowses1 a 0000000000000007 0 broken vols= {by} {PROOF} {SYNCED} load=7\n");
    assert_eq!(text_of(&store, 7), broken);
    repeats(&first, "live");
    first.stop().unwrap();
    repeats(&first, "stopped");
    let second = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    repeats(&second, "live");
    drop(second); // crashes
    let third = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    repeats(&third, "live");
    drop(third);

    // Another node was faster.
    last_session(&store, "live", &format!("{PROOF} {SYNCED}"));
    let found = read_session(store.as_ref(), "r", "a", 7).unwrap().unwrap();
    let watched = (found.0.as_ref(), &found.1);
    break_session(store.as_ref(), "r", "a", 7, watched, ("b", 1)).unwrap();
    let start = Instant::now();
    let fourth = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    assert!(start.elapsed() < policy().takeover_wait());
    repeats(&fourth, "live");
}

#[test]
fn without_a_log_a_session_says_no_more_than_before() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    for (state, words) in [
        ("stopped", format!("{PROOF} {SYNCED}")),
        ("stopped", PROOF.to_string()),
        ("stopped", String::new()),
        ("live", format!("{PROOF} unclean load=7")),
        // Nobody knows what this says.
        ("live", "synced=0b:9".to_string()),
    ] {
        last_session(&store, state, &words);
        let lease = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
        lease.stop_clean().unwrap();
        let (text, session) = (text_of(&store, lease.session()), lease.session());
        let text = without_run(&text);
        let seq = session_of(&store, &lease).seq;
        let want = format!("cowses1 a {session:016x} {seq} stopped vols=\n");
        assert_eq!(text, want, "after {state} {words}");
    }
}

/// Whoever breaks a session keeps what it said of the log. If one of them did
/// not, a whole log would count as an old copy.
#[test]
fn everybody_who_breaks_a_session_keeps_its_words() {
    type Breaks = fn(&Arc<dyn Bucket>, u64, &NodeLease);
    /// Rounds of the controller on node b, until session `old` of node a has ended.
    fn rounds(store: &Arc<dyn Bucket>, old: u64, b: &NodeLease) {
        let ctl = ControlLog::new(store.clone(), "r").unwrap();
        let members = MembersTable::new(store.clone(), "r").unwrap();
        let mut c = Controller::new(store.clone(), "r", (b.node(), b.session()), policy());
        wait_for("the end of the session", Duration::from_secs(60), || {
            members.refresh().unwrap();
            let head = ctl.head().unwrap();
            c.round(&ctl, &members, head, &Arc::default(), &mut |_| {})
                .unwrap();
            !text_of(store, old).contains(" live ")
        });
    }
    let breakers: [(&str, Breaks); 4] = [
        ("a taker", |store, _, b| {
            let (_, _, why) = acquire_volume(store, "r", test_id("v"), b, |_| {}).unwrap();
            assert_eq!(why, Free::Broken);
        }),
        ("an operator", |store, _, b| {
            force_volume(store, "r", test_id("v"), b, false).unwrap();
        }),
        ("the controller", rounds),
        ("a node whose controller is silent", |store, old, b| {
            let ctl = ControlLog::new(store.clone(), "r").unwrap();
            let first = Control {
                generation: 1,
                controller: "a".into(),
                ..Control::default()
            };
            assert!(ctl.append(&first).unwrap());
            rounds(store, old, b);
            assert_eq!(ctl.head().unwrap().unwrap().controller, "b");
        }),
    ];
    for (who, breaks) in breakers {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        new_volume(&store);
        // No beat after the first, so that only the object below counts.
        let quiet = LivenessPolicy {
            interval: Duration::from_secs(3600),
            ..policy()
        };
        let a = NodeLease::start(store.clone(), "r", "a", quiet).unwrap();
        drop(acquire_volume(&store, "r", test_id("v"), &a, |_| {}).unwrap());
        let old = a.session();
        drop(a);
        let id = format!("cowses1 a {old:016x}");
        let beat = "beat=00000000000000cd";
        let (run, lock) = PROOF.split_once(' ').unwrap();
        let text = format!("{id} 99 live vols=v {run} {beat} {lock} {SYNCED} unclean load=7\n");
        let key = ClusterKeys::new("r").unwrap().session("a", old);
        store.put(&key.unwrap(), text.into()).unwrap();
        let b = NodeLease::start(store.clone(), "r", "b", policy()).unwrap();
        breaks(&store, old, &b);
        let by = format!("by=b:{:016x}", b.session());
        let want = format!("{id} 0 broken vols= {by} {PROOF} {SYNCED} unclean load=7\n");
        assert_eq!(text_of(&store, old), want, "broken by {who}");
    }
}

/// Runs `before` ahead of each request, with the key if that replaces an object.
struct Hooked<F> {
    inner: Arc<dyn Bucket>,
    before: F,
}

impl<F: Fn(Option<&str>)> Hooked<F> {
    fn next(&self, replaces: Option<&str>) -> &dyn Bucket {
        (self.before)(replaces);
        self.inner.as_ref()
    }
}

impl<F: Fn(Option<&str>) + Send + Sync> Bucket for Hooked<F> {
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.next(None).get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.next(None).get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.next(None).list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.next(None).delete(key)
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.next(None).head(key)
    }
    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        self.next(None).list_meta(dir, after)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.next(None).get_if_changed(key, known)
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.next(None).put_create_etag(key, data)
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.next(None).put_etag(key, data)
    }
    fn put_if_match(&self, key: &str, data: Vec<u8>, old: &ETag) -> Result<ETag, ReplaceError> {
        self.next(Some(key)).put_if_match(key, data, old)
    }
}

/// A process can die between any two of its requests. The session that the
/// claim names says how far the log was all the same.
#[test]
fn a_death_at_the_start_does_not_forget_the_log() {
    // It was broken already, so that the number of requests is always the same.
    let setup = || {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        last_session(&store, "broken", &format!("{PROOF} {SYNCED}"));
        store
    };
    let run = |store: &Arc<dyn Bucket>, left: usize| {
        let to_go = Arc::new(AtomicUsize::new(left));
        let count = to_go.clone();
        let bucket = Arc::new(Hooked {
            inner: store.clone(),
            before: move |_: Option<&str>| {
                let n = count.fetch_sub(1, Ordering::SeqCst);
                assert!(n > 0, "the process dies");
            },
        });
        let quiet = LivenessPolicy {
            interval: Duration::from_secs(3600),
            ..policy()
        };
        let start = || NodeLease::start(bucket.clone(), "r", "a", quiet).map(drop);
        let done = catch_unwind(AssertUnwindSafe(start));
        (done.is_ok(), left - to_go.load(Ordering::SeqCst).min(left))
    };
    let (done, requests) = run(&setup(), 1000);
    assert!(done && requests == 5, "{requests} requests");
    let mut moved = 0;
    for left in 0..=requests {
        let store = setup();
        assert_eq!(run(&store, left).0, left == requests);
        let session = claim_of(&store, "r", "a");
        moved += usize::from(session != 7);
        assert!(text_of(&store, session).contains(SYNCED), "after {left}");
    }
    assert!(moved > 0);
}

/// The old session beats once more, and another node breaks it, just before this
/// process would. What is stored then counts, and not what was read before.
#[test]
fn the_last_word_of_a_session_counts() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    last_session(&store, "live", &format!("{PROOF} {SYNCED}"));
    let later = SYNCED.replace(":9:", ":10:");
    let (inner, words) = (store.clone(), format!("{PROOF} {later}"));
    let old = ClusterKeys::new("r").unwrap().session("a", 7).unwrap();
    let bucket = Arc::new(Hooked {
        inner: store.clone(),
        before: move |replaces: Option<&str>| {
            if replaces == Some(old.as_str()) {
                last_session(&inner, "broken", &words);
            }
        },
    });
    let lease = NodeLease::start(bucket, "r", "a", policy()).unwrap();
    let text = text_of(&store, lease.session());
    assert!(text.ends_with(&format!(" {later} unclean\n")), "{text}");
}

/// A tool wrote the newest manifest. It never serves, and did not ask the
/// process that had the volume before.
#[test]
fn session_zero() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let start = Instant::now();
    let lease = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs, old, why) = acquire_volume(&store, "r", test_id("v"), &lease, |_| {}).unwrap();
    assert_eq!(why, Free::NoSession);
    change(&mut fs);
    drop(fs);
    // A tool that used the name of this node.
    let tool = || {
        let (mut fs, sink) = open_volume(store.clone(), "r", test_id("v"), "a").unwrap();
        change(&mut fs);
        assert_eq!(sink.last_manifest().session, 0);
    };
    tool();
    let (_fs, sink, why) = acquire_volume(&store, "r", test_id("v"), &lease, |_| {}).unwrap();
    assert_eq!(why, Free::Ours);
    assert_eq!(sink.last_manifest().session, lease.session());
    assert!(start.elapsed() < policy().takeover_wait());

    // Another node has to wait for the process that may still serve.
    tool();
    assert!(old.serving() && sink.serving());
    let lease_b = NodeLease::start(store.clone(), "r", "b", policy()).unwrap();
    drop(lease);
    let (_fs, _, why) = acquire_volume(&store, "r", test_id("v"), &lease_b, |_| {}).unwrap();
    assert_eq!(why, Free::Broken);
    assert!(!old.serving() && !sink.serving());
}

/// The owner restarts but is not given its volume back (the controller
/// placed it elsewhere while it was down): its new process has broken the old
/// session, so the new assignee need not wait.
#[test]
fn owner_restarted_without_the_volume_frees_it() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs_a, sink_a, _) =
        acquire_volume(&store, "r", test_id("v"), &lease_a, |_| {}).unwrap();
    fs_a.commit().unwrap();
    drop((fs_a, sink_a));
    drop(lease_a);
    // a's new process beats, holding nothing.
    let _lease_a2 = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let start = Instant::now();
    let lease_b = NodeLease::start(store.clone(), "r", "b", policy()).unwrap();
    let (_fs_b, sink_b, why) = acquire_volume(&store, "r", test_id("v"), &lease_b, |_| {}).unwrap();
    assert_eq!(why, Free::Broken);
    assert!(start.elapsed() < policy().takeover_wait());
    assert!(sink_b.serving());
}

/// An operator forces b in without waiting. a is idle (no commit), and learns
/// it from its next beat. All its volumes are gone then.
#[test]
fn round_finds_a_forced_takeover() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (_fs_a, sink_a, _) = acquire_volume(&store, "r", test_id("v"), &lease_a, |_| {}).unwrap();
    let lease_b = NodeLease::start(store.clone(), "r", "b", policy()).unwrap();
    let start = Instant::now();
    let (mut fs_b, sink_b) = force_volume(&store, "r", test_id("v"), &lease_b, false).unwrap();
    assert!(start.elapsed() < policy().stale_after / 2, "it waited");
    assert!(sink_b.serving());
    wait_for("a to learn it lost", Duration::from_secs(5), || {
        sink_a.is_fenced()
    });
    assert!(!sink_a.serving() && lease_a.is_replaced());
    let broken = session_of(&store, &lease_a);
    assert_eq!(broken.state, SessionState::Broken);
    assert_eq!(broken.by, Some(("b".to_string(), lease_b.session())));
    change(&mut fs_b);
    // Our own, and one that nobody has: nothing to break.
    assert!(force_volume(&store, "r", test_id("v"), &lease_b, false).is_ok());
    assert!(!lease_b.is_replaced());
    assert!(matches!(
        force_volume(&store, "r", test_id("no-such-volume"), &lease_b, false),
        Err(FsError::NotFound)
    ));
}

/// The newest manifest of the volume gets the mark of a log, as if its owner had
/// confirmed changes from it. `time`: what the bucket has is from then.
fn mark(store: &Arc<dyn Bucket>, time: u64) -> LogMark {
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let log = ManifestLog::in_bucket(store.clone(), &keys);
    let head = log.head(0).unwrap().unwrap();
    let mut next = head.next();
    let mark = LogMark {
        log: [7; 16],
        epoch: head.epoch,
        seq: 3,
        change: head.change_counter,
        time,
    };
    next.log = Some(mark);
    log.commit(&head, &next).unwrap();
    mark
}

/// Every object of the store.
fn everything(store: &MemObjectStore) -> Vec<(String, Vec<u8>)> {
    let all = store.object_keys().into_iter();
    all.map(|k| (k.clone(), store.get(&k).unwrap().unwrap()))
        .collect()
}

/// A taker cannot see what the log of the owner before it has. So it says that
/// changes may be lost, and that stays until a grace period has ended.
#[test]
fn a_takeover_from_a_node_with_a_log_is_a_loss() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let take = |node: &str| {
        let lease = NodeLease::start(store.clone(), "r", node, policy()).unwrap();
        let (fs, sink, _) = acquire_volume(&store, "r", test_id("v"), &lease, |_| {}).unwrap();
        (fs, sink, lease)
    };
    let (mut fs, sink, lease) = take("a");
    change(&mut fs);
    assert_eq!(sink.last_manifest().loss, None);
    drop((fs, sink));
    lease.stop().unwrap();
    let was = mark(&store, 1_700_000_000);

    let (mut fs, sink, lease) = take("b");
    let m = sink.last_manifest();
    assert_eq!(m.log, None);
    let first = m.loss.unwrap();
    let want = Loss {
        open: true,
        at: first.at,
        kept: was.time,
        log: was.log,
        epoch: was.epoch,
        seq: was.seq,
        node: "a".into(),
    };
    assert_eq!(first, want);
    assert!(first.at > was.time);
    // A commit and a move keep it.
    change(&mut fs);
    assert_eq!(sink.last_manifest().loss, Some(first.clone()));
    sink.begin_handoff("c").unwrap();
    fs.commit().unwrap();
    assert!(sink.handed_off());
    drop((fs, sink));
    lease.stop().unwrap();
    let (fs, sink, lease) = take("c");
    assert_eq!(sink.last_manifest().loss, Some(first));
    drop((fs, sink));
    lease.stop().unwrap();
    // Another loss before a grace period has ended: the earlier time counts.
    mark(&store, 1_700_000_500);
    let (fs, sink, lease) = take("d");
    let second = sink.last_manifest().loss.unwrap();
    assert_eq!((second.kept, &*second.node), (was.time, "c"));
    drop((fs, sink));
    lease.stop().unwrap();
    mark(&store, 1_600_000_000);
    let (_fs, sink, _lease) = take("e");
    let third = sink.last_manifest().loss.unwrap();
    assert_eq!((third.kept, &*third.node), (1_600_000_000, "d"));
}

/// Only the server of another node decides that changes in a log are lost, or
/// an operator who says so.
#[test]
fn tools_do_not_lose_what_is_in_a_log() {
    let mem = Arc::new(MemObjectStore::new());
    let store: Arc<dyn Bucket> = mem.clone();
    new_volume(&store);
    let by_hand = LivenessPolicy {
        interval: Duration::from_secs(3600),
        ..policy()
    };
    let owner = NodeLease::start(store.clone(), "r", "a", by_hand.clone()).unwrap();
    let (mut fs, _sink, _) = acquire_volume(&store, "r", test_id("v"), &owner, |_| {}).unwrap();
    change(&mut fs);
    mark(&store, 1_700_000_000);
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let head = ManifestLog::in_bucket(store.clone(), &keys).head(0);
    let gen = head.unwrap().unwrap().generation;
    let lease = NodeLease::start(store.clone(), "r", "b", by_hand).unwrap();
    let before = everything(&mem);
    for node in ["a", "b"] {
        for e in [
            open_volume(store.clone(), "r", test_id("v"), node).err(),
            open_volume_at(store.clone(), "r", test_id("v"), node, gen).err(),
            force_volume(&store, "r", test_id("v"), &lease, false).err(),
        ] {
            let e = e.expect("the log was ignored").to_string();
            let text = ": the log of node a may hold changes up to now that are not in \
                        the bucket (kept in the bucket: up to 2023-11-14 22:13:20 UTC). Start \
                        the server on a";
            assert!(e.contains(&format!("volume {}{text}", test_id("v"))), "{e}");
        }
    }
    assert!(everything(&mem) == before, "something was written");
    let (_fs, sink) = force_volume(&store, "r", test_id("v"), &lease, true).unwrap();
    assert_eq!(sink.last_manifest().loss.unwrap().node, "a");
    assert_eq!(session_of(&store, &owner).state, SessionState::Broken);
}

/// The node was started without the log that has its last changes. That log would
/// never fit again after a takeover without them.
#[test]
fn a_node_does_not_take_over_its_own_log() {
    let mem = Arc::new(MemObjectStore::new());
    let store: Arc<dyn Bucket> = mem.clone();
    new_volume(&store);
    let first = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs, sink, _) = acquire_volume(&store, "r", test_id("v"), &first, |_| {}).unwrap();
    change(&mut fs);
    // Without the claim the next process does not look at the session.
    drop((fs, sink, first));
    let claim = ClusterKeys::new("r").unwrap().node("a").unwrap();
    store.delete(&claim).unwrap();
    mark(&store, 1_700_000_000);
    let lease = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let but_ours = || {
        let ours = format!("{:016x}", lease.session());
        let mut all = everything(&mem);
        all.retain(|(key, _)| !key.contains(&ours));
        all
    };
    let before = but_ours();
    let mut notes = Vec::new();
    let got = acquire_volume(&store, "r", test_id("v"), &lease, |n| {
        notes.push(n.to_string())
    });
    let e = got.err().expect("the log was ignored").to_string();
    let v = test_id("v");
    let text = format!(
        "volume {v}: this node confirmed changes after 2023-11-14 22:13:20 UTC that are only in \
         its log 07070707070707070707070707070707, and that log cannot be used: this process was \
         started without a log. Either\n\
         - mount or repair the disk and start again: nothing is lost;\n\
         - start with --accept-log-loss: those changes are lost;\n\
         - stop this node, and another one takes the volumes: those changes are lost."
    );
    assert!(e.contains(&text), "{e}");
    // Once: a store in trouble would be tried for ever.
    let wait = format!("volume {v} is owned by 'a': waiting for its session to end");
    assert_eq!(notes, [wait]);
    assert!(but_ours() == before, "something was written");

    let other = NodeLease::start(store.clone(), "r", "b", policy()).unwrap();
    let (_fs, sink, _) = acquire_volume(&store, "r", test_id("v"), &other, |_| {}).unwrap();
    assert_eq!(sink.last_manifest().loss.unwrap().node, "a");
}

/// A volume that is added after the session was lost is never served.
#[test]
fn a_lost_session_serves_no_new_volume() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let keys = ClusterKeys::new("r").unwrap();
    let key = keys.session("a", lease.session()).unwrap();
    store.delete(&key).unwrap();
    lease.round();
    assert!(lease.is_replaced());
    let (_fs, sink) = open_volume(store.clone(), "r", test_id("v"), "a").unwrap();
    assert!(sink.serving());
    lease.add_volume(&sink);
    assert!(!sink.serving() && sink.is_fenced());
    assert_eq!(lease.take_lost(), [test_id("v")]);
}

/// Somebody else took one volume, and the session goes on. The lease names that
/// volume once. Also if it was lost before it got the lease.
#[test]
fn a_lease_names_the_volumes_it_lost() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (v, w) = (test_id("v"), test_id("w"));
    for id in [v, w] {
        create_volume(store.clone(), "r", id, "mkfs", SIZE).unwrap();
    }
    let lease = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs_v, sink_v, _) = acquire_volume(&store, "r", v, &lease, |_| {}).unwrap();
    let (_fs_w, sink_w, _) = acquire_volume(&store, "r", w, &lease, |_| {}).unwrap();
    assert!(!sink_v.was_here(), "of mkfs");
    assert!(lease.take_lost().is_empty());
    // A tool opens it, which is a takeover.
    open_volume(store.clone(), "r", v, "tool").unwrap();
    fs_v.create(ROOT_INO, b"late", 0o644, 0, 0).unwrap();
    assert!(matches!(fs_v.commit(), Err(FsError::Fenced)));
    assert!(matches!(fs_v.commit(), Err(FsError::Fenced)));
    assert_eq!(lease.take_lost(), [v]);
    assert!(lease.take_lost().is_empty());
    assert!(sink_w.serving());
    lease.add_volume(&sink_v);
    assert_eq!(lease.take_lost(), [v]);
}

/// Beats that take almost as long as they may, and every second one is lost:
/// the session goes on, and nobody takes the volume.
#[test]
fn slow_and_lost_beats_are_enough() {
    use churnfs_object::{BucketOp, Fault};
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let policy = LivenessPolicy {
        interval: Duration::from_millis(200),
        stale_after: Duration::from_millis(2000),
        margin: Duration::from_millis(1000),
    };
    let net = Arc::new(FaultBucket::new(store.clone()));
    let bucket: Arc<dyn Bucket> = net.clone();
    let lease = NodeLease::start(bucket.clone(), "r", "a", policy.clone()).unwrap();
    let (_fs, sink, _) = acquire_volume(&bucket, "r", test_id("v"), &lease, |_| {}).unwrap();
    let limit = policy.stale_after / 5;
    net.set_delay(BucketOp::PutIfMatch, limit - Duration::from_millis(10));
    // One does not reach the store. Of another the answer is lost: the next one
    // is refused, and sent once more. So that is 5 requests for 4 rounds.
    let cycles = 5;
    for n in 0..cycles {
        net.fail_nth(BucketOp::PutIfMatch, "/session/", 5 * n + 1, Fault::Before);
        net.fail_nth(BucketOp::PutIfMatch, "/session/", 5 * n + 3, Fault::After);
    }
    let taken = std::sync::atomic::AtomicBool::new(false);
    let calls = net.calls(BucketOp::PutIfMatch);
    std::thread::scope(|s| {
        let s2 = store.clone();
        let (taken, policy) = (&taken, &policy);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stopped = stop.clone();
        s.spawn(move || {
            use churnfs_object::acquire_volume_unless;
            let b = NodeLease::start(s2.clone(), "r", "b", policy.clone()).unwrap();
            let give_up = || stopped.load(std::sync::atomic::Ordering::SeqCst);
            let got = acquire_volume_unless(&s2, "r", test_id("v"), &b, |_| {}, give_up);
            taken.store(got.unwrap().is_some(), std::sync::atomic::Ordering::SeqCst);
        });
        let mut served = true;
        while net.calls(BucketOp::PutIfMatch) < calls + 5 * cycles as u64 {
            served &= sink.serving();
            std::thread::sleep(Duration::from_millis(5));
        }
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(served, "stopped serving");
    });
    assert!(!taken.into_inner() && !lease.is_replaced());
}

/// Nobody reaches the store for twice as long as a session may be silent.
/// Afterwards all have what they had.
#[test]
fn an_outage_for_all_ends_no_session() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let net = Arc::new(FaultBucket::new(store.clone()));
    let bucket: Arc<dyn Bucket> = net.clone();
    let policy = LivenessPolicy {
        interval: Duration::from_millis(100),
        stale_after: Duration::from_millis(1000),
        margin: Duration::from_millis(500),
    };
    let start = |node: &str| NodeLease::start(bucket.clone(), "r", node, policy.clone()).unwrap();
    let (a, b) = (start("a"), start("b"));
    let (mut fs, sink, _) = acquire_volume(&bucket, "r", test_id("v"), &a, |_| {}).unwrap();
    change(&mut fs);
    let generation = sink.last_manifest().generation;
    let (tx, rx) = mpsc::channel();
    let (waits, standby) = (bucket.clone(), b.clone());
    std::thread::spawn(move || {
        let got = acquire_volume(&waits, "r", test_id("v"), &standby, |_| {});
        let _ = tx.send(got.map(|(_, _, why)| why));
    });
    std::thread::sleep(policy.interval * 3);
    net.set_down(true);
    std::thread::sleep(policy.takeover_wait() * 2);
    assert!(!sink.serving());
    net.set_down(false);
    wait_for("serving to resume", Duration::from_secs(5), || {
        sink.serving()
    });
    assert!(rx.recv_timeout(policy.takeover_wait()).is_err(), "taken");
    assert!(!a.is_replaced() && !b.is_replaced());
    change(&mut fs);
    assert_eq!(sink.last_manifest().generation, generation + 1);
    a.stop().unwrap();
    let why = rx.recv_timeout(Duration::from_secs(10)).unwrap().unwrap();
    assert_eq!(why, Free::Unclean);
}

/// One beat per round confirms a thousand volumes, as it does one.
#[test]
fn requests_of_a_round_do_not_grow_with_the_volumes() {
    use churnfs_object::BucketOp;
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let net = Arc::new(FaultBucket::new(store));
    let bucket: Arc<dyn Bucket> = net.clone();
    let by_hand = LivenessPolicy {
        interval: Duration::from_secs(3600),
        ..policy()
    };
    let lease = NodeLease::start(bucket.clone(), "r", "a", by_hand).unwrap();
    let all = [
        BucketOp::Put,
        BucketOp::PutCreate,
        BucketOp::PutIfMatch,
        BucketOp::Get,
        BucketOp::GetRange,
        BucketOp::Head,
        BucketOp::List,
        BucketOp::Delete,
    ];
    let calls = || all.map(|op| net.calls(op));
    let mut open = Vec::new();
    for count in [1, 1000] {
        while open.len() < count {
            let vol = format!("v{}", open.len());
            let (fs, sink) = create_volume(bucket.clone(), "r", test_id(&vol), "a", SIZE).unwrap();
            sink.wait_gc();
            lease.add_volume(&sink);
            open.push((fs, sink));
        }
        std::thread::sleep(policy().stale_after);
        assert!(open.iter().all(|(_, v)| !v.serving()));
        let before = calls();
        lease.round();
        let after = calls();
        assert!(open.iter().all(|(_, v)| v.serving()));
        let sent: Vec<u64> = after.iter().zip(before).map(|(a, b)| a - b).collect();
        assert_eq!(sent, [0, 0, 1, 0, 0, 0, 0, 0], "{count} volumes");
    }
}

#[test]
fn two_takers_one_wins() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (_fs_a, _sink_a, _) = acquire_volume(&store, "r", test_id("v"), &lease_a, |_| {}).unwrap();

    let (tx, rx) = mpsc::channel();
    let takers: Vec<_> = ["b", "c"]
        .into_iter()
        .map(|n| {
            let s = store.clone();
            let tx = tx.clone();
            std::thread::spawn(move || {
                let lease = NodeLease::start(s.clone(), "r", n, policy()).unwrap();
                let (fs, sink, _) = acquire_volume(&s, "r", test_id("v"), &lease, |_| {}).unwrap();
                tx.send(n).unwrap();
                // Keep owning (and beating) until the test ends.
                std::thread::sleep(policy().takeover_wait() * 6);
                drop((fs, sink, lease));
            })
        })
        .collect();
    drop(lease_a);
    let winner = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("someone took over");
    // The loser now waits for the winner, which is alive.
    assert!(
        rx.recv_timeout(policy().takeover_wait() * 3).is_err(),
        "both took over"
    );
    let head = churnfs_object::ManifestLog::in_bucket(
        store.clone(),
        &churnfs_object::VolumeKeys::new("r", test_id("v")).unwrap(),
    )
    .head(0)
    .unwrap()
    .unwrap();
    assert_eq!(head.owner, winner);
    // After the winner lets go, the loser takes over.
    let loser = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("loser took over");
    assert_ne!(loser, winner);
    for t in takers {
        t.join().unwrap();
    }
}

/// Plan step 3b: a planned move. The owner stops serving, commits a
/// last manifest naming its successor, and the waiting successor takes
/// over at once instead of after T + margin.
#[test]
fn planned_move_needs_no_wait() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs_a, sink_a, _) =
        acquire_volume(&store, "r", test_id("v"), &lease_a, |_| {}).unwrap();
    let ino = fs_a.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs_a.write(ino, 0, b"moved").unwrap();

    let (tx, rx) = mpsc::channel();
    let s = store.clone();
    let taker = std::thread::spawn(move || {
        let lease_b = NodeLease::start(s.clone(), "r", "b", policy()).unwrap();
        let got = acquire_volume(&s, "r", test_id("v"), &lease_b, |_| {}).unwrap();
        tx.send(Instant::now()).unwrap();
        (got, lease_b)
    });
    assert!(rx.recv_timeout(policy().takeover_wait() * 2).is_err());

    assert!(sink_a.begin_handoff("a").is_err(), "not to itself");
    sink_a.begin_handoff("b").unwrap();
    assert!(!sink_a.serving(), "stops serving before the last commit");
    let moved_at = Instant::now();
    fs_a.commit().unwrap();
    assert!(sink_a.handed_off());
    assert_eq!(sink_a.last_manifest().successor.as_deref(), Some("b"));

    let took_at = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("b took over");
    assert!(
        took_at - moved_at < policy().takeover_wait(),
        "successor waited"
    );
    let ((fs_b, sink_b, why), _lease_b) = taker.join().unwrap();
    assert_eq!(why, Free::Successor);
    assert!(sink_b.serving() && !sink_b.was_here());
    assert_eq!(sink_b.last_manifest().successor, None);
    assert_eq!(fs_b.read(ino, 0, 5).unwrap(), b"moved");

    // Nothing more from a.
    let late = fs_a.write(ino, 0, b"late!");
    assert!(matches!(late, Err(FsError::Fenced)));
    assert!(!sink_a.serving());
}
