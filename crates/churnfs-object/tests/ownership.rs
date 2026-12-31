//! Who may answer for a volume while it changes hands: the races between an
//! owner's liveness rounds, late requests, and takeovers.
//!
//! The rule in every test: when a node starts to serve a volume, no earlier
//! owner still does.

mod common;
mod ownership_common;
#[path = "scale_common/mod.rs"]
#[allow(dead_code)]
mod scale_common;

use std::io;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_object::liveness::{acquire_volume, acquire_volume_unless, Free, Heartbeat, NodeLease};
use churnfs_object::{
    create_volume, open_volume, open_volume_as, Bucket, BucketOp, ClusterKeys, CreateError, ETag,
    Fault, FaultBucket, Fetched, GcPolicy, ManifestLog, MemObjectStore, ObjectMeta, ObjectVolume,
    ReplaceError, VolumeKeys,
};
use common::on_each_store;
use ownership_common::{by_hand, is_write, overlaps, policy, run_order, Call, Gate, HOUR};

const SIZE: u64 = 1 << 20;
const LONG: Duration = Duration::from_secs(20);

/// Run `f` on every store, and on one in memory without `If-Match`.
fn with_and_without_if_match(test: &str, f: impl Fn(&(dyn Fn() -> Arc<dyn Bucket> + Sync), &str)) {
    on_each_store(test, &f);
    let store: Arc<dyn Bucket> = Arc::new(NoIfMatch(Arc::new(MemObjectStore::new())));
    f(&|| store.clone(), &format!("{test}-no-if-match"));
}

type Owner = (Fs, Arc<ObjectVolume>, Free);

fn new_volume(store: &Arc<dyn Bucket>, root: &str) {
    let (mut fs, _) = create_volume(store.clone(), root, "v", "mkfs", SIZE).unwrap();
    fs.commit().unwrap();
}

fn log(store: &Arc<dyn Bucket>, root: &str) -> ManifestLog {
    ManifestLog::in_bucket(store.clone(), &VolumeKeys::new(root, "v").unwrap())
}

fn acquire(store: &Arc<dyn Bucket>, root: &str, lease: &NodeLease) -> Owner {
    acquire_volume(store, root, "v", lease, |_| {}).unwrap()
}

/// `node` takes the volume over from `old` in a thread and keeps it until the
/// handle is dropped.
struct Taker {
    /// Last: did `old` still serve at that moment?
    taken: mpsc::Receiver<(Owner, Arc<NodeLease>, bool)>,
}

fn taker(store: &Arc<dyn Bucket>, root: &str, node: &str, old: &Arc<ObjectVolume>) -> Taker {
    let (tx, taken) = mpsc::channel();
    let (store, root, node) = (store.clone(), root.to_string(), node.to_string());
    let old = old.clone();
    std::thread::spawn(move || {
        let lease = NodeLease::start(store.clone(), &root, &node, policy()).unwrap();
        let got = acquire(&store, &root, &lease);
        let _ = tx.send((got, lease, old.serving()));
    });
    Taker { taken }
}

impl Taker {
    /// Wait for the takeover; the old owner must have stopped serving by then.
    fn wait(&self) -> (Owner, Arc<NodeLease>) {
        let (got, lease, both) = self.taken.recv_timeout(LONG).expect("nobody took over");
        assert!(!both, "two owners serve; taken as {:?}", got.2);
        (got, lease)
    }
}

fn change(fs: &mut Fs, i: usize) {
    let name = format!("f{i}");
    fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
}

/// Do the rounds of its lease confirm the volume? Not "is it served without
/// a gap": under load a real store can take longer than `T` to answer.
fn is_confirmed(v: &ObjectVolume) -> bool {
    let end = Instant::now() + LONG;
    while !v.serving() && !v.is_fenced() && Instant::now() < end {
        std::thread::sleep(Duration::from_millis(5));
    }
    v.serving()
}

/// The same for a lease whose rounds the test runs. Another round is allowed
/// only after one that took so long that its answer did not count any more.
fn confirms(lease: &NodeLease, v: &ObjectVolume) -> bool {
    for _ in 0..5 {
        let start = Instant::now();
        lease.round();
        if v.serving() {
            return true;
        }
        if v.is_fenced() || start.elapsed() < policy().stale_after {
            return false;
        }
    }
    false
}

/// An owner rightly stopped serving, because the store took longer than the
/// short times of these tests allow. The attempt shows nothing.
struct TooSlow;

/// Repeat `attempt`, each time on a root of its own, until the store is quick
/// enough. What must never happen, however slow the store is, panics in
/// `attempt`.
fn unless_slow(root: &str, attempt: impl Fn(&str) -> Result<(), TooSlow>) {
    let done = (1..=5).any(|n| attempt(&format!("{root}/try{n}")).is_ok());
    assert!(done, "too slow in every attempt");
}

/// The window the design describes. The taker has read the heartbeat of a
/// paused owner for the last time. The owner wakes up and looks at the log,
/// which is still its own. Now the takeover manifest is created, and then
/// the owner's round succeeds.
#[test]
fn owner_wakes_up_during_the_takeover() {
    on_each_store("wakeup", |connect, root| {
        let seen = run_order(&connect(), root, "QPPQPPQ", "q", &|_| {});
        assert_eq!(seen, None);
    });
}

#[test]
fn no_order_of_a_round_and_a_takeover_lets_both_serve() {
    with_and_without_if_match("orders", |connect, root| {
        // The taker is another node, or the owner's own node restarted.
        for node in ["q", "p"] {
            let seen = overlaps(&connect(), &format!("{root}/{node}"), node, &|_| {});
            assert!(
                seen.is_empty(),
                "{} of 35 with {node}:\n{}",
                seen.len(),
                seen.join("\n")
            );
        }
    });
}

/// Make every write of a heartbeat that `run` sends fail, and return those
/// writes: they are still under way.
fn hold_beats(gate: &Gate, run: impl FnOnce() + Send) -> Vec<Call> {
    gate.hold(|op, key| is_write(op) && key.contains("/nodes/"));
    let mut late = Vec::new();
    std::thread::scope(|s| {
        let run = s.spawn(run);
        while !run.is_finished() {
            if let Some(call) = gate.next(Duration::from_millis(10)) {
                gate.fail(&call);
                late.push(call);
            }
        }
        run.join().unwrap();
    });
    gate.open();
    assert!(!late.is_empty());
    late
}

fn beat_of(store: &Arc<dyn Bucket>, root: &str, node: &str) -> Heartbeat {
    let key = ClusterKeys::new(root).unwrap().node(node).unwrap();
    Heartbeat::decode(&store.get(&key).unwrap().unwrap()).unwrap()
}

/// A heartbeat from before the node held the volume does not list it. It
/// ran out of time then and reaches the store only now.
#[test]
fn late_heartbeat_without_the_volume_frees_nothing() {
    let attempt = |store: Arc<dyn Bucket>, root: &str| {
        new_volume(&store, root);
        let gate = Gate::new(store.clone());
        let lease = NodeLease::start(gate.clone(), root, "p", by_hand()).unwrap();
        let late = hold_beats(&gate, || lease.round());
        // When the last round of p ended, and whether one ever took too long.
        let mut last = Instant::now();
        let mut slow = false;
        let (_fs, p, _) = acquire(&store, root, &lease);

        let q = taker(&store, root, "q", &p);
        std::thread::sleep(policy().interval * 3);
        late.iter().for_each(|call| gate.deliver(call));
        let end = Instant::now() + policy().takeover_wait() * 2;
        while Instant::now() < end {
            let taken = q.taken.recv_timeout(policy().interval * 2);
            slow |= last.elapsed() >= policy().stale_after;
            if let Ok(((_, _, why), _, both)) = taken {
                assert!(
                    slow && why == Free::Stale && !both,
                    "taken as {why:?}; the owner still serves: {both}"
                );
                return Err(TooSlow);
            }
            lease.round();
            slow |= last.elapsed() >= policy().stale_after;
            last = Instant::now();
        }
        let serving = p.serving();
        assert!(serving || slow);
        drop(lease);
        let ((_, _, why), _) = q.wait();
        assert_eq!(why, Free::Stale);
        if serving {
            Ok(())
        } else {
            Err(TooSlow)
        }
    };
    with_and_without_if_match("latebeat", |connect, root| {
        unless_slow(root, |root| attempt(connect(), root));
    });
}

/// The last heartbeat of a node's previous process says `stopped` and
/// arrives when its new process already serves the volume.
#[test]
fn late_stop_does_not_stop_the_next_process() {
    with_and_without_if_match("latestop", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let gate = Gate::new(store.clone());
        let old = NodeLease::start(gate.clone(), root, "p", by_hand()).unwrap();
        let (mut fs, _, _) = acquire(&store, root, &old);
        change(&mut fs, 0);
        drop(fs);
        let late = hold_beats(&gate, || assert!(old.stop().is_err()));

        let lease = NodeLease::start(store.clone(), root, "p", policy()).unwrap();
        let has_if_match = beat_of(&store, root, "p").guarded;
        let (_fs, p, why) = acquire(&store, root, &lease);
        assert_eq!(why, Free::Replaced);
        for call in &late {
            gate.deliver(call);
        }
        let confirmed = confirms(&lease, &p);
        if has_if_match {
            assert!(confirmed);
        } else {
            // The late write is there: the new process cannot tell who runs.
            assert!(beat_of(&store, root, "p").stopped);
            assert!(lease.is_replaced() && !p.serving());
        }
        // Nor does the old process say so once more, now that it could.
        let _ = old.stop();
        drop(lease);
        let start = Instant::now();
        let ((_, _, why), _) = taker(&store, root, "q", &p).wait();
        let want = [Free::Replaced, Free::Stale][usize::from(has_if_match)];
        assert_eq!(why, want);
        assert!(has_if_match || start.elapsed() >= policy().takeover_wait());
    });
}

/// The same, and the new process does not get to write again. The heartbeat
/// says that an earlier session of the owner has stopped. That says nothing
/// about the one that has the volume.
#[test]
fn late_stop_of_an_earlier_session_frees_nothing() {
    with_and_without_if_match("earlierstop", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let old = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        old.stop().unwrap();
        let key = ClusterKeys::new(root).unwrap().node("p").unwrap();
        let stopped = store.get(&key).unwrap().unwrap();
        assert!(!beat_of(&store, root, "p").guarded);
        let lease = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        let (mut fs, p, _) = acquire(&store, root, &lease);
        change(&mut fs, 0);
        let start = Instant::now();
        store.put(&key, stopped).unwrap();
        let ((_, _, why), _) = taker(&store, root, "q", &p).wait();
        assert_eq!(why, Free::Replaced);
        assert!(start.elapsed() >= policy().takeover_wait());
    });
}

/// A beat of a process that has ended reaches the store after the node's next
/// process has started.
#[test]
fn late_beat_after_a_restart() {
    with_and_without_if_match("restartbeat", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let gate = Gate::new(store.clone());
        let old = NodeLease::start(gate.clone(), root, "p", by_hand()).unwrap();
        let (mut fs, p0, _) = acquire(&store, root, &old);
        change(&mut fs, 0);
        let late = hold_beats(&gate, || old.round());

        let lease = NodeLease::start(store.clone(), root, "p", policy()).unwrap();
        assert!(!p0.serving());
        let has_if_match = beat_of(&store, root, "p").guarded;
        let (mut fs, p, _) = acquire(&store, root, &lease);
        change(&mut fs, 1);
        late.iter().for_each(|call| gate.deliver(call));
        let there = beat_of(&store, root, "p").session;
        if has_if_match {
            assert_eq!(there, lease.session(), "the late beat was accepted");
            lease.round();
            assert!(is_confirmed(&p));
        } else {
            assert_eq!(there, old.session());
            lease.round();
            assert!(lease.is_replaced() && p.is_fenced());
        }
        old.round();
        assert!(!p0.serving());
        drop(lease);
        let ((_, _, why), _) = taker(&store, root, "q", &p).wait();
        let want = [Free::Replaced, Free::Stale][usize::from(has_if_match)];
        assert_eq!(why, want);
    });
}

/// The store took a beat, but the reply was lost. The process must neither
/// take its own beat for that of another process, nor count it.
#[test]
fn lost_reply_of_a_beat() {
    with_and_without_if_match("lostreply", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let net = Arc::new(FaultBucket::new(store.clone()));
        let lease = NodeLease::start(net.clone(), root, "p", by_hand()).unwrap();
        let (_fs, p, _) = acquire(&store, root, &lease);
        std::thread::sleep(by_hand().stale_after * 3 / 2);
        for op in [BucketOp::Put, BucketOp::PutIfMatch] {
            net.fail_nth(op, "/nodes/", 1, Fault::After);
        }
        let before = beat_of(&store, root, "p").seq;
        lease.round();
        // (NoIfMatch refuses the conditional one, which counts as well.)
        let landed = beat_of(&store, root, "p").seq;
        assert!(landed > before);
        assert!(!p.serving() && !lease.is_replaced());
        net.heal();
        assert!(confirms(&lease, &p) && !lease.is_replaced());
        assert!(beat_of(&store, root, "p").seq > landed);
        // The reply of the last beat may be lost as well.
        for op in [BucketOp::Put, BucketOp::PutIfMatch] {
            net.fail_nth(op, "/nodes/", 1, Fault::After);
        }
        lease.stop().unwrap();
        assert!(beat_of(&store, root, "p").stopped);
    });
}

/// The beat whose reply was lost was seen by a taker for all of `W`. The owner
/// then finds it, and must send another one before it confirms anything: the
/// taker has no other way to learn that the owner is back.
#[test]
fn found_beat_confirms_nothing() {
    on_each_store("foundbeat", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let p_gate = Gate::new(store.clone());
        let lease = NodeLease::start(p_gate.clone(), root, "p", by_hand()).unwrap();
        let (mut fs, p, _) = acquire(&store, root, &lease);
        change(&mut fs, 0);
        p.wait_gc();
        p_gate.hold(|op, _| is_write(op));
        std::thread::scope(|s| {
            s.spawn(|| lease.round());
            let call = p_gate.next(LONG).unwrap();
            p_gate.serve(&call);
            p_gate.fail(&call);
        });
        p_gate.open();

        // Q has judged P and is about to write its takeover manifest.
        let q_gate = Gate::new(store.clone());
        q_gate.hold(|op, key| op == BucketOp::PutCreate && key.contains("/manifest/"));
        let q_store: Arc<dyn Bucket> = q_gate.clone();
        let q = taker(&q_store, root, "q", &p);
        let create = q_gate.next(LONG).unwrap();
        assert!(!p.serving());
        assert!(confirms(&lease, &p), "nobody has taken it yet");
        q_gate.pass(&create);
        q_gate.open();
        q.wait();
    });
}

/// A process stands still between the start of its round and its beat. The
/// node's next process starts and takes the volume meanwhile.
#[test]
fn paused_process() {
    with_and_without_if_match("paused", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let gate = Gate::new(store.clone());
        let old = NodeLease::start(gate.clone(), root, "p", by_hand()).unwrap();
        let (mut fs0, p0, _) = acquire(&store, root, &old);
        change(&mut fs0, 0);
        assert!(confirms(&old, &p0));
        gate.hold(|_, key| key.contains("/nodes/"));
        let (got, serving) = std::thread::scope(|s| {
            s.spawn(|| old.round());
            gate.next(LONG).unwrap();
            let q = taker(&store, root, "p", &p0);
            let got = q.taken.recv_timeout(LONG);
            let serving = p0.serving();
            gate.open();
            (got, serving)
        });
        let ((mut fs, p, why), lease, both) = got.expect("nobody took over");
        assert!(!both && !serving, "two owners serve");
        assert_eq!(why, Free::Replaced);
        assert!(!p0.serving(), "serves after it was replaced");
        change(&mut fs, 1);
        old.round();
        assert!(old.is_replaced() && p0.is_fenced() && !p0.serving());
        assert!(is_confirmed(&p) && !lease.is_replaced());
        // It cannot commit, nor take anything over.
        fs0.create(ROOT_INO, b"late", 0o644, 0, 0).unwrap();
        assert!(matches!(fs0.commit(), Err(FsError::Fenced)));
        assert!(acquire_volume(&store, root, "v", &old, |_| {}).is_err());
    });
}

/// The owner stops and its node's next process takes the volume, all while a
/// taker looks: it has read the heartbeat of the first process. That one
/// says nothing about the process that has the volume now.
#[test]
fn restart_during_a_look() {
    on_each_store("lookrestart", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let old = NodeLease::start(store.clone(), root, "p", policy()).unwrap();
        let (mut fs, p0, _) = acquire(&store, root, &old);
        change(&mut fs, 0);
        drop(fs);
        let end = Instant::now() + LONG;
        while !beat_of(&store, root, "p").guarded {
            assert!(Instant::now() < end, "never guarded");
            std::thread::sleep(policy().interval);
        }
        let gate = Gate::new(store.clone());
        gate.hold(|op, key| op == BucketOp::Get && key.ends_with("/nodes/p"));
        let q_store: Arc<dyn Bucket> = gate.clone();
        let q = taker(&q_store, root, "q", &p0);
        let read = gate.next(LONG).unwrap();
        gate.serve(&read);
        old.stop().unwrap();
        let lease = NodeLease::start(store.clone(), root, "p", policy()).unwrap();
        let (mut fs, p, why) = acquire(&store, root, &lease);
        assert_eq!(why, Free::Replaced);
        change(&mut fs, 1);
        gate.open();
        let early = q.taken.recv_timeout(policy().takeover_wait() * 2);
        assert!(early.is_err(), "taken from a running owner");
        assert!(is_confirmed(&p));
        drop(lease);
        q.wait();
        assert!(!p.serving(), "two owners serve");
    });
}

/// It wakes up and commits just before the next process takes the volume. That
/// commit counts, and the takeover follows it.
#[test]
fn paused_process_commits_first() {
    on_each_store("pausedcommit", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let old = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        let (mut fs, p0, _) = acquire(&store, root, &old);
        change(&mut fs, 0);
        p0.wait_gc();
        let gate = Gate::new(store.clone());
        gate.hold(|op, key| op == BucketOp::PutCreate && key.contains("/manifest/"));
        let q_store: Arc<dyn Bucket> = gate.clone();
        let q = taker(&q_store, root, "p", &p0);
        let create = gate.next(LONG).unwrap();
        change(&mut fs, 1);
        gate.pass(&create);
        gate.open();
        let ((fs2, p, _), _lease) = q.wait();
        assert!(
            fs2.lookup(ROOT_INO, b"f1").unwrap().is_some(),
            "lost a commit"
        );
        assert!(p.last_manifest().generation > p0.last_manifest().generation);
        fs.create(ROOT_INO, b"f2", 0o644, 0, 0).unwrap();
        assert!(matches!(fs.commit(), Err(FsError::Fenced)));
    });
}

/// Two processes of one node take the same generation in the same second.
#[test]
fn two_takeovers_of_one_name() {
    on_each_store("samename", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let gen = log(&store, root).head(0).unwrap().unwrap().generation;
        // Until both were in one second, so that the time does not tell the
        // manifests apart.
        for i in 0.. {
            let second = || {
                let now = std::time::SystemTime::now();
                now.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
            };
            let (gen, t) = (gen + i, second());
            let open = |s| open_volume_as(store.clone(), root, "v", "p", s, Some(gen)).map(|_| ());
            let (a, b) = (open(1), open(2));
            a.unwrap();
            assert!(matches!(b, Err(FsError::Fenced)), "both own the volume");
            // A repeated write of one takeover is no second one.
            if t == second() {
                let again = open(1);
                assert!(t != second() || again.is_ok(), "{again:?}");
                break;
            }
        }
    });
}

/// Another owner went on, and our generation was trimmed. Then a late
/// request created it again.
#[test]
fn own_generation_trimmed_and_created_again() {
    on_each_store("recreated", |connect, root| {
        for same in [false, true] {
            let root = &format!("{root}/{same}");
            let store = connect();
            let age = Duration::from_millis(400);
            let gc = GcPolicy {
                manifest_min_age: age,
                orphan_scan_interval: HOUR,
                ..GcPolicy::eager()
            };
            let (mut fs, p) = create_volume(store.clone(), root, "v", "p", SIZE).unwrap();
            p.set_gc_policy(gc.clone());
            change(&mut fs, 0);
            assert!(p.check_head().unwrap());
            let ours = p.last_manifest();
            let key = VolumeKeys::new(root, "v")
                .unwrap()
                .manifest(ours.generation);
            let bytes = store.get(&key).unwrap().unwrap();

            let (mut fs, q) = open_volume(store.clone(), root, "v", "q").unwrap();
            q.set_gc_policy(gc);
            for i in 1..8 {
                change(&mut fs, i);
            }
            std::thread::sleep(age);
            assert!(q.trim_manifests().unwrap() > 0);
            assert!(store.get(&key).unwrap().is_none());
            let again = if same {
                bytes
            } else {
                let mut other = ours.clone();
                other.next_inode += 1;
                other.encode()
            };
            store.put_create(&key, again).unwrap();
            assert!(
                !p.check_head().unwrap(),
                "believes to be the owner; same bytes: {same}"
            );
        }
    });
}

/// Our commit landed, its reply was lost, and another node followed it.
#[test]
fn own_commit_with_a_lost_reply_and_a_successor() {
    on_each_store("followed", |connect, root| {
        let store = connect();
        let net = Arc::new(FaultBucket::new(store.clone()));
        let (mut fs, p) = create_volume(net.clone(), root, "v", "p", SIZE).unwrap();
        change(&mut fs, 0);
        p.wait_gc();
        fs.create(ROOT_INO, b"b", 0o644, 0, 0).unwrap();
        net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::After);
        net.fail_nth(BucketOp::Get, "/manifest/", 1, Fault::Before);
        assert!(fs.commit().is_err());
        // So far only our own commit is there.
        assert!(p.check_head().unwrap());
        let (_fs2, _q) = open_volume(store.clone(), root, "v", "q").unwrap();
        assert!(!p.check_head().unwrap(), "believes to be the owner");
        // The commit is in the volume, so it still counts.
        fs.commit().unwrap();
        assert!(!p.check_head().unwrap());
        fs.create(ROOT_INO, b"c", 0o644, 0, 0).unwrap();
        assert!(matches!(fs.commit(), Err(FsError::Fenced)));
    });
}

/// Our commit did not land, and another process took its generation, even one
/// of this node with the same epoch.
#[test]
fn own_commit_lost_and_another_in_its_place() {
    on_each_store("replaced", |connect, root| {
        for same_epoch in [false, true] {
            let root = &format!("{root}/{same_epoch}");
            let store = connect();
            let net = Arc::new(FaultBucket::new(store.clone()));
            let (mut fs, p) = create_volume(net.clone(), root, "v", "p", SIZE).unwrap();
            change(&mut fs, 0);
            p.wait_gc();
            fs.create(ROOT_INO, b"b", 0o644, 0, 0).unwrap();
            net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::Before);
            assert!(fs.commit().is_err());
            assert!(p.check_head().unwrap());
            let last = p.last_manifest();
            if same_epoch {
                log(&store, root).commit(&last, &last.next()).unwrap();
            } else {
                log(&store, root).take_over("q").unwrap();
            }
            assert!(!p.check_head().unwrap(), "believes to be the owner");
            assert!(matches!(fs.commit(), Err(FsError::Fenced)));
        }
    });
}

/// The store takes long to answer a commit. The rounds go on meanwhile.
#[test]
fn slow_commit_does_not_stop_the_rounds() {
    on_each_store("slowput", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let gate = Gate::new(store.clone());
        let data: Arc<dyn Bucket> = gate.clone();
        let lease = NodeLease::start(store.clone(), root, "p", policy()).unwrap();
        let (mut fs, p, _) = acquire(&data, root, &lease);
        change(&mut fs, 0);
        gate.hold(|op, key| op == BucketOp::PutCreate && key.contains("/manifest/"));
        std::thread::scope(|s| {
            let commit = s.spawn(|| change(&mut fs, 1));
            let put = gate.next(LONG).unwrap();
            // What was confirmed before does not count any more.
            let still_confirmed = || {
                std::thread::sleep(policy().stale_after * 3 / 2);
                is_confirmed(&p)
            };
            // Before and after the manifest is there.
            let before = still_confirmed();
            gate.serve(&put);
            let after = before && still_confirmed();
            gate.open();
            commit.join().unwrap();
            assert!(before && after, "stopped serving: {before} {after}");
        });
        assert!(is_confirmed(&p));
    });
}

/// Only the handle for heartbeats and checks fails.
#[test]
fn outage_of_the_liveness_handle_only() {
    on_each_store("handle", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let net = Arc::new(FaultBucket::new(connect()));
        let lease = NodeLease::start(net.clone(), root, "p", policy()).unwrap();
        let (mut fs, p, _) = acquire(&store, root, &lease);
        // The limit of one call.
        let limit = policy().stale_after / 5;
        for reads_only in [false, true] {
            for op in [BucketOp::Get, BucketOp::Head, BucketOp::List] {
                net.set_delay(op, limit);
            }
            if reads_only {
                // The heartbeat still goes out, but nothing is confirmed.
                for op in [BucketOp::Get, BucketOp::Head, BucketOp::List] {
                    for n in 1..=100 {
                        net.fail_nth(op, "", n, Fault::Before);
                    }
                }
            } else {
                net.set_delay(BucketOp::PutIfMatch, limit);
                net.set_down(true);
            }
            let cut = Instant::now();
            // Again, if a call that still reached the store held one up.
            let is_quick = |_| {
                let start = Instant::now();
                lease.round();
                start.elapsed() < limit * 10
            };
            assert!((0..5).any(is_quick), "{:?}", cut.elapsed());
            while p.serving() {
                assert!(cut.elapsed() < policy().stale_after * 2);
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(!p.is_fenced());
            change(&mut fs, usize::from(reads_only));
            net.heal();
            let healed = Instant::now();
            while !p.serving() {
                assert!(healed.elapsed() < LONG, "does not serve again");
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    });
}

/// The proof that two nodes never serve at once needs the heartbeat before the
/// checks: a round whose heartbeat failed must not confirm anything.
#[test]
fn round_without_a_heartbeat_confirms_nothing() {
    on_each_store("nobeat", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let net = Arc::new(FaultBucket::new(store.clone()));
        let lease = NodeLease::start(net.clone(), root, "p", by_hand()).unwrap();
        let (_fs, p, _) = acquire(&store, root, &lease);
        std::thread::sleep(by_hand().stale_after * 3 / 2);
        net.fail_nth(BucketOp::PutIfMatch, "", 1, Fault::Before);
        lease.round();
        assert!(!p.serving(), "confirmed without a heartbeat");
        assert!(confirms(&lease, &p));
    });
}

/// The way to the store for heartbeats and checks when the link is slow:
/// reading a whole manifest there runs out of time, in every try.
struct SlowLink(Arc<dyn Bucket>);

impl SlowLink {
    fn check(&self, key: &str) -> io::Result<()> {
        if key.contains("/manifest/") && self.0.head(key)?.is_some() {
            std::thread::sleep(policy().stale_after / 5);
            return Err(io::Error::new(io::ErrorKind::TimedOut, "slow link"));
        }
        Ok(())
    }
}

impl Bucket for SlowLink {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.0.put_create(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.check(key)?;
        self.0.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.0.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.0.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.0.delete(key)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.0.put(key, data)
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.0.head(key)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.check(key)?;
        self.0.get_if_changed(key, known)
    }
    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        self.0.put_if_match(key, data, expected)
    }
}

/// A manifest can be too large to be read within the limit of one request of
/// a check. The volume is served all the same, after a takeover and after a
/// commit whose reply was lost.
#[test]
fn checks_of_a_manifest_that_takes_long_to_read() {
    on_each_store("slowlink", |connect, root| {
        // Also with a store that did not tell the ETag of the takeover.
        for etags in [true, false] {
            let root = &format!("{root}/{etags}");
            let store = connect();
            new_volume(&store, root);
            let net = Arc::new(FaultBucket::new(store.clone()));
            let data: Arc<dyn Bucket> = if etags {
                net.clone()
            } else {
                Arc::new(NoTags(net.clone()))
            };
            let slow: Arc<dyn Bucket> = Arc::new(SlowLink(store.clone()));
            let lease = NodeLease::start(slow, root, "p", policy()).unwrap();
            let (mut fs, p, _) = acquire(&data, root, &lease);
            assert!(is_confirmed(&p), "not served after the takeover");
            p.wait_gc();

            // The commit lands, and nobody tells us.
            fs.create(ROOT_INO, b"a", 0o644, 0, 0).unwrap();
            net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::After);
            // More than one: a round can come first.
            for n in 1..=5 {
                net.fail_nth(BucketOp::Get, "/manifest/", n, Fault::Before);
            }
            assert!(fs.commit().is_err());
            // What was confirmed before does not count any more.
            std::thread::sleep(policy().stale_after * 3 / 2);
            assert!(is_confirmed(&p), "not served after a lost reply");
            fs.commit().unwrap();
            assert!(is_confirmed(&p));
        }
    });
}

/// Nor does a replaced owner have to read the manifest of the new one.
#[test]
fn replaced_owner_on_a_slow_link_is_fenced() {
    on_each_store("slowfence", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let slow: Arc<dyn Bucket> = Arc::new(SlowLink(store.clone()));
        let lease = NodeLease::start(slow, root, "p", by_hand()).unwrap();
        let (mut fs, p, _) = acquire(&store, root, &lease);
        change(&mut fs, 0);
        let (_fs2, _q) = open_volume(store.clone(), root, "v", "q").unwrap();
        lease.round();
        assert!(p.is_fenced(), "does not notice the new owner");
    });
}

/// Q commits its takeover manifest and is gone before it serves. The owner
/// before it, P, may have confirmed itself just before and still serve,
/// whoever comes next.
#[test]
fn taker_dies_before_it_serves() {
    #[derive(Debug, Clone, Copy)]
    enum Next {
        /// Q starts again and is given the volume.
        SameNode,
        /// The same after a clean stop, so nobody waits for Q itself.
        SameNodeAfterStop,
        /// Q stopped cleanly.
        AfterStop,
        /// Q starts again without the volume.
        AfterRestart,
        /// Q does not come back.
        AfterCrash,
    }
    use Next::*;
    let attempt = |store: &Arc<dyn Bucket>, root: &str, next: Next| {
        new_volume(store, root);
        let lease = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        let (mut fs, p, _) = acquire(store, root, &lease);
        change(&mut fs, 0);
        let gen = p.last_manifest().generation;
        let q = NodeLease::start(store.clone(), root, "q", by_hand()).unwrap();
        if matches!(next, SameNodeAfterStop) {
            // Its last heartbeat then says `guarded`.
            std::thread::sleep(policy().takeover_wait());
        }
        let start = Instant::now();
        lease.round();
        drop(open_volume_as(store.clone(), root, "v", "q", q.session(), Some(gen)).unwrap());
        if !p.serving() {
            assert!(start.elapsed() >= policy().stale_after, "{next:?}");
            return Err(TooSlow);
        }
        let mut again = None;
        let node = match next {
            SameNode => "q",
            SameNodeAfterStop => {
                q.stop().unwrap();
                "q"
            }
            AfterStop => {
                q.stop().unwrap();
                "r"
            }
            AfterRestart => {
                let l = NodeLease::start(store.clone(), root, "q", policy());
                again = Some(l.unwrap());
                "r"
            }
            AfterCrash => "r",
        };
        let ((fs, sink, why), _lease) = taker(store, root, node, &p).wait();
        let want = match next {
            SameNode | SameNodeAfterStop | AfterRestart => Free::Replaced,
            AfterStop => Free::Stopped,
            AfterCrash => Free::Stale,
        };
        assert_eq!(why, want, "{next:?}");
        assert!(is_confirmed(&sink));
        assert!(fs.lookup(ROOT_INO, b"f0").unwrap().is_some());
        drop(again);
        Ok(())
    };
    on_each_store("died", |connect, root| {
        let store = connect();
        std::thread::scope(|s| {
            for next in [
                SameNode,
                SameNodeAfterStop,
                AfterStop,
                AfterRestart,
                AfterCrash,
            ] {
                let (store, root) = (&store, format!("{root}/{next:?}"));
                s.spawn(move || unless_slow(&root, |root| attempt(store, root, next)));
            }
        });
    });
}

/// The one that died was another process under the ID of the owner before it.
/// The store does not let that happen as long as it has `If-Match`; the name
/// alone must still not be taken for proof that nobody else served.
#[test]
fn an_earlier_owner_is_known_by_its_session() {
    on_each_store("earlier", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let lease = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        let (mut fs, p, _) = acquire(&store, root, &lease);
        change(&mut fs, 0);
        std::thread::sleep(policy().takeover_wait());
        assert!(confirms(&lease, &p) && beat_of(&store, root, "p").guarded);
        drop(open_volume_as(store.clone(), root, "v", "p", 1, None).unwrap());
        taker(&store, root, "q", &p).wait();
    });
}

/// The same, and its heartbeat says that a process before the earlier owner
/// has stopped. That says nothing about the earlier owner.
#[test]
fn an_earlier_owner_is_not_settled_by_the_stop_of_another_session() {
    let attempt = |store: Arc<dyn Bucket>, root: &str| {
        new_volume(&store, root);
        let first = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        first.stop().unwrap();
        let key = ClusterKeys::new(root).unwrap().node("p").unwrap();
        let stopped = store.get(&key).unwrap().unwrap();
        let lease = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        let (mut fs, p, _) = acquire(&store, root, &lease);
        change(&mut fs, 0);
        // Q takes it and is gone before it serves.
        let q = NodeLease::start(store.clone(), root, "q", by_hand()).unwrap();
        lease.round();
        drop(open_volume_as(store.clone(), root, "v", "q", q.session(), None).unwrap());
        q.stop().unwrap();
        store.put(&key, stopped.clone()).unwrap();
        let start = Instant::now();
        if !p.serving() {
            return Err(TooSlow);
        }
        let ((_, _, why), _) = taker(&store, root, "r", &p).wait();
        assert_eq!(why, Free::Stopped);
        assert!(start.elapsed() >= policy().takeover_wait());
        Ok(())
    };
    on_each_store("notsettled", |connect, root| {
        unless_slow(root, |root| attempt(connect(), root));
    });
}

/// A standby outlives trouble with the store, and can still be called off.
#[test]
fn standby_survives_store_errors() {
    on_each_store("standby", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let lease = NodeLease::start(store.clone(), root, "p", policy()).unwrap();
        let (mut fs, p, _) = acquire(&store, root, &lease);
        change(&mut fs, 0);

        let net = Arc::new(FaultBucket::new(connect()));
        let data: Arc<dyn Bucket> = net.clone();
        let q = NodeLease::start(store.clone(), root, "q", policy()).unwrap();
        for n in 1..=5 {
            net.fail_nth(BucketOp::List, "/manifest", n, Fault::Before);
        }
        let mut asked = 0;
        let mut notes = Vec::new();
        let got = acquire_volume_unless(
            &data,
            root,
            "v",
            &q,
            |m| notes.push(m.to_string()),
            || {
                asked += 1;
                asked == 5
            },
        );
        assert!(matches!(got, Ok(None)), "failed: {:?}", got.err());
        let trouble = notes.iter().filter(|m| m.contains("trying again")).count();
        assert_eq!((notes.len(), trouble), (1, 1), "{notes:?}");

        for n in 1..=5 {
            net.fail_nth(BucketOp::List, "/manifest", n, Fault::Before);
        }
        drop(lease);
        let (_, _, why) = acquire(&data, root, &q);
        assert_eq!(why, Free::Stale);
        assert!(!p.serving());
        // What does not pass is still reported.
        let got = acquire_volume(&data, root, "no-such-volume", &q, |_| {});
        assert!(matches!(got, Err(FsError::NotFound)));
    });
}

/// The create of our next manifest is held up while another owner takes the
/// volume, commits on and trims that generation. Then the create succeeds.
#[test]
fn pause_during_the_manifest_put() {
    on_each_store("pausedput", |connect, root| {
        let store = connect();
        let gate = Gate::new(connect());
        let age = Duration::from_secs(2);
        let gc = GcPolicy {
            manifest_min_age: age,
            orphan_scan_interval: HOUR,
            ..GcPolicy::eager()
        };
        let (mut fs, p) = create_volume(gate.clone(), root, "v", "p", SIZE).unwrap();
        p.set_gc_policy(gc.clone());
        change(&mut fs, 0);
        p.wait_gc();
        fs.create(ROOT_INO, b"lost", 0o644, 0, 0).unwrap();
        gate.hold(|op, key| op == BucketOp::PutCreate && key.contains("/manifest/"));
        std::thread::scope(|s| {
            let commit = s.spawn(|| fs.commit());
            let put = gate.next(LONG).unwrap();
            let (mut fs2, q) = open_volume(store.clone(), root, "v", "q").unwrap();
            q.set_gc_policy(gc);
            for i in 1..8 {
                change(&mut fs2, i);
            }
            std::thread::sleep(age);
            assert!(q.trim_manifests().unwrap() > 0);
            assert!(store.get(&put.key).unwrap().is_none());
            gate.serve(&put);
            assert!(store.get(&put.key).unwrap().is_some());
            gate.open();
            let r = commit.join().unwrap();
            assert!(
                matches!(r, Err(FsError::Fenced)),
                "acknowledged a commit that nobody will read: {r:?}"
            );
        });
        assert!(p.is_fenced());
        assert_eq!(log(&store, root).head(0).unwrap().unwrap().owner, "q");
    });
}

/// An idle volume does not download its manifest again and again.
#[test]
fn idle_rounds_read_no_manifest() {
    let cluster = scale_common::Cluster::new("r", Duration::ZERO);
    let store = cluster.store();
    new_volume(&store, "r");
    let log = log(&store, "r");
    let head = log.head(0).unwrap().unwrap();
    let mut big = head.next();
    big.quota_usage = (0..90_000).map(|uid| (uid, 0)).collect();
    log.commit(&head, &big).unwrap();
    let size = big.encode().len() as u64;
    assert!(size > 1 << 20, "{size}");

    let node: Arc<dyn Bucket> = cluster.node("p");
    let lease = NodeLease::start(node.clone(), "r", "p", by_hand()).unwrap();
    let (mut fs, p) = open_volume(node.clone(), "r", "v", "p").unwrap();
    p.wait_gc();
    cluster.counts().reset();
    lease.add_volume(&p);
    assert!(p.serving());
    let first = cluster.counts().total(|_| true).bytes_down;
    assert_eq!(first, 0, "the first round after a takeover");
    let rounds = || {
        p.wait_gc();
        cluster.counts().reset();
        for _ in 0..100 {
            lease.round();
        }
        let down = cluster.counts().total(|_| true).bytes_down;
        assert!(p.serving());
        println!("{}", cluster.counts().table());
        down
    };
    let after_takeover = rounds();
    change(&mut fs, 0);
    let after_commit = rounds();
    assert_eq!((after_takeover, after_commit), (0, 0));
}

/// Checks that meet commits at every point never say that the volume is
/// lost: with a listing in every check, and without.
#[test]
fn checks_during_commits() {
    for gc in [GcPolicy::eager(), GcPolicy::default()] {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, p) = create_volume(store.clone(), "r", "v", "p", SIZE).unwrap();
        p.set_gc_policy(gc);
        change(&mut fs, 0);
        let done = AtomicBool::new(false);
        std::thread::scope(|s| {
            let check = s.spawn(|| {
                let (mut ours, mut unknown) = (0, 0);
                while !done.load(SeqCst) || ours < 1000 {
                    match p.check_head() {
                        Ok(true) => ours += 1,
                        Ok(false) => panic!("lost at {}", p.last_manifest().generation),
                        Err(_) => unknown += 1,
                    }
                    // Without a pause the commits hardly get the lock of
                    // the store in memory.
                    std::thread::sleep(Duration::from_micros(10));
                }
                (ours, unknown)
            });
            for i in 1..=1000 {
                change(&mut fs, i);
            }
            done.store(true, SeqCst);
            println!("(ours, unknown): {:?}", check.join().unwrap());
        });
        assert!(p.check_head().unwrap());
    }
}

/// A store that tells the ETag when asked for it, but not after a write.
struct NoTags(Arc<dyn Bucket>);

impl Bucket for NoTags {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.0.put_create(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.0.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.0.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.0.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.0.delete(key)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.0.put(key, data)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.0.get_if_changed(key, known)
    }
}

/// A store with ETags that refuses `If-Match`, as an S3 store used with
/// `CHURNFS_S3_CONDITIONAL=0`.
struct NoIfMatch(Arc<dyn Bucket>);

impl Bucket for NoIfMatch {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.0.put_create(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.0.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.0.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.0.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.0.delete(key)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.0.put(key, data)
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.0.head(key)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.0.get_if_changed(key, known)
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.0.put_create_etag(key, data)
    }
}

/// A store that knows only the required calls: no ETags, no `If-Match`.
struct Plain(Arc<dyn Bucket>);

impl Bucket for Plain {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.0.put_create(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.0.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.0.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.0.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.0.delete(key)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.0.put(key, data)
    }
}

#[test]
fn store_with_only_the_required_calls() {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let store: Arc<dyn Bucket> = Arc::new(Plain(net.clone()));
    new_volume(&store, "r");
    let lease = NodeLease::start(store.clone(), "r", "p", by_hand()).unwrap();
    let (mut fs, p, _) = acquire(&store, "r", &lease);
    change(&mut fs, 0);
    p.wait_gc();
    // A commit whose reply is lost is recognised without ETags too.
    net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::After);
    change(&mut fs, 1);
    lease.round();
    assert!(p.serving());
    let (_fs2, q) = open_volume(store.clone(), "r", "v", "q").unwrap();
    lease.round();
    assert!(p.is_fenced() && q.check_head().unwrap());
    lease.stop().unwrap();
    let key = ClusterKeys::new("r").unwrap().node("p").unwrap();
    let raw = store.get(&key).unwrap().unwrap();
    assert!(Heartbeat::decode(&raw).unwrap().stopped);
}

/// The heartbeat object survives a stop only as `stopped`.
#[test]
fn a_clean_stop_is_written() {
    on_each_store("stop", |connect, root| {
        let store = connect();
        let lease = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        lease.stop().unwrap();
        let key = ClusterKeys::new(root).unwrap().node("p").unwrap();
        let raw = store.get(&key).unwrap().unwrap();
        let beat = Heartbeat::decode(&raw).unwrap();
        assert!(beat.stopped);
        assert_eq!(beat.session, lease.session());
    });
}
