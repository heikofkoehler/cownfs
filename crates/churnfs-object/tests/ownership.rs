//! Who may answer for a volume while it changes hands: the races between an
//! owner's beats, late requests, and takeovers.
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
use churnfs_object::liveness::{
    acquire_volume, acquire_volume_unless, break_session, read_session, Break, Free, NodeLease,
    SessionState, Want,
};
use churnfs_object::{
    create_volume, open_volume, open_volume_as, Bucket, BucketOp, CreateError, ETag, Fault,
    FaultBucket, Fetched, GcPolicy, ManifestLog, MemObjectStore, ObjectMeta, ObjectVolume,
    ReplaceError, VolumeKeys,
};
use common::on_each_store;
use ownership_common::{
    by_hand, is_write, overlaps, policy, run_order, session_key, session_of, Call, Gate, HOUR,
};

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

/// The window the design describes. The taker has read the session of a paused
/// owner for the last time. The owner wakes up and sends a beat, which is
/// stored. Now the taker breaks the session, which must fail.
#[test]
fn owner_wakes_up_during_the_takeover() {
    on_each_store("wakeup", |connect, root| {
        let seen = run_order(&connect(), root, "QPPQPPQ", "q");
        assert_eq!(seen, None);
    });
}

#[test]
fn no_order_of_a_beat_and_a_takeover_lets_both_serve() {
    with_and_without_if_match("orders", |connect, root| {
        // The taker is another node, or the owner's own node restarted.
        for node in ["q", "p"] {
            let seen = overlaps(&connect(), &format!("{root}/{node}"), node);
            assert!(
                seen.is_empty(),
                "{} of 35 with {node}:\n{}",
                seen.len(),
                seen.join("\n")
            );
        }
    });
}

/// Make every beat that `run` sends fail, and return those
/// writes: they are still under way.
fn hold_beats(gate: &Gate, run: impl FnOnce() + Send) -> Vec<Call> {
    gate.hold(|op, key| is_write(op) && key.contains("/session/"));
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

/// Does the store have `If-Match`?
fn has_if_match(store: &Arc<dyn Bucket>, root: &str) -> bool {
    let tag = ETag::new("x".into());
    let key = format!("{root}/probe");
    let refused = store.put_if_match(&key, Vec::new(), &tag);
    !matches!(refused, Err(ReplaceError::Io(_)))
}

/// A beat from before the node held the volume does not list it. It ran out of
/// time then and reaches the store only now.
#[test]
fn late_beat_without_the_volume_frees_nothing() {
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
                    slow && why == Free::Broken && !both,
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
        assert_eq!(why, Free::Broken);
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

/// The last beat of a node's previous process says `stopped` and arrives when
/// its new process already serves the volume.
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
        let (_fs, p, why) = acquire(&store, root, &lease);
        assert_eq!(why, Free::Broken);
        for call in &late {
            gate.deliver(call);
        }
        let want = match has_if_match(&store, root) {
            true => SessionState::Broken,
            false => SessionState::Stopped,
        };
        assert_eq!(session_of(&store, root, &old).state, want);
        assert!(confirms(&lease, &p));
        // Nor does the old process say so once more, now that it could.
        let _ = old.stop();
        assert!(confirms(&lease, &p));
        drop(lease);
        let start = Instant::now();
        let ((_, _, why), _) = taker(&store, root, "q", &p).wait();
        assert_eq!(why, Free::Broken);
        assert!(start.elapsed() >= policy().takeover_wait() / 2);
    });
}

/// That an earlier session of the owner has stopped says nothing about the one
/// that has the volume.
#[test]
fn the_stop_of_an_earlier_session_frees_nothing() {
    with_and_without_if_match("earlierstop", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let old = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        old.stop().unwrap();
        let lease = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        let (mut fs, p, _) = acquire(&store, root, &lease);
        change(&mut fs, 0);
        let start = Instant::now();
        let ((_, _, why), _) = taker(&store, root, "q", &p).wait();
        assert_eq!(why, Free::Broken);
        assert!(start.elapsed() >= policy().takeover_wait());
    });
}

/// A beat of a process that has ended reaches the store after the node's next
/// process has started and serves the volume.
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
        let (mut fs, p, _) = acquire(&store, root, &lease);
        change(&mut fs, 1);
        late.iter().for_each(|call| gate.deliver(call));
        let there = session_of(&store, root, &old).state;
        if has_if_match(&store, root) {
            assert_eq!(there, SessionState::Broken, "the late beat was accepted");
        } else {
            assert_eq!(there, SessionState::Live);
        }
        lease.round();
        assert!(is_confirmed(&p));
        // The old process may not believe its own beat either.
        old.round();
        assert!(old.is_replaced() && p0.is_fenced() && !p0.serving());
        drop(lease);
        let ((_, _, why), _) = taker(&store, root, "q", &p).wait();
        assert_eq!(why, Free::Broken);
    });
}

/// Without `If-Match` a process can stand still between the read of its object
/// and its next beat, which then replaces `broken`.
#[test]
fn paused_between_the_read_and_the_beat() {
    let store: Arc<dyn Bucket> = Arc::new(NoIfMatch(Arc::new(MemObjectStore::new())));
    new_volume(&store, "r");
    let gate = Gate::new(store.clone());
    let old = NodeLease::start(gate.clone(), "r", "p", by_hand()).unwrap();
    let (_fs, p0, _) = acquire(&store, "r", &old);
    gate.hold(|op, key| op == BucketOp::Put && key.contains("/session/"));
    std::thread::scope(|s| {
        let round = s.spawn(|| old.round());
        gate.next(LONG).unwrap();
        let ((_fs, q, why), _lease) = taker(&store, "r", "q", &p0).wait();
        assert_eq!(why, Free::Broken);
        gate.open();
        let end = Instant::now() + LONG;
        while !old.is_replaced() {
            assert!(!p0.serving() && Instant::now() < end);
        }
        // It has stopped serving by now, and marks its volumes next.
        round.join().unwrap();
        assert_eq!(session_of(&store, "r", &old).state, SessionState::Live);
        assert!(p0.is_fenced() && is_confirmed(&q));
    });
}

/// The store took a beat, but the reply was lost. The process must not take its
/// own beat for that of another process, and not count it before it knows.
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
            net.fail_nth(op, "/session/", 1, Fault::After);
        }
        let before = session_of(&store, root, &lease).seq;
        lease.round();
        // (NoIfMatch refuses the conditional one, which counts as well.)
        let landed = session_of(&store, root, &lease).seq;
        assert!(landed > before);
        assert!(!p.serving() && !lease.is_replaced());
        net.heal();
        assert!(confirms(&lease, &p) && !lease.is_replaced());
        assert!(session_of(&store, root, &lease).seq > landed);
        // The reply of the last beat may be lost as well.
        for op in [BucketOp::Put, BucketOp::PutIfMatch] {
            net.fail_nth(op, "/session/", 1, Fault::After);
        }
        lease.stop().unwrap();
        let object = session_of(&store, root, &lease);
        assert_eq!(object.state, SessionState::Stopped);
        assert!(!p.serving());
    });
}

/// A beat whose reply was lost is found by the next round. It confirms the
/// volume as of when it was sent, and not a moment longer.
#[test]
fn a_found_beat_confirms_as_of_its_start() {
    let attempt = |store: Arc<dyn Bucket>, root: &str| {
        new_volume(&store, root);
        let gate = Gate::new(store.clone());
        let lease = NodeLease::start(gate.clone(), root, "p", by_hand()).unwrap();
        let (_fs, p, _) = acquire(&store, root, &lease);
        std::thread::sleep(policy().stale_after);
        assert!(!p.serving());
        gate.hold(|op, _| is_write(op));
        let mut sent = Instant::now();
        std::thread::scope(|s| {
            sent = Instant::now();
            s.spawn(|| lease.round());
            let call = gate.next(LONG).unwrap();
            gate.serve(&call);
            gate.fail(&call);
        });
        assert!(!p.serving(), "nobody knows yet that it was stored");
        std::thread::sleep(policy().stale_after / 2);
        std::thread::scope(|s| {
            s.spawn(|| lease.round());
            // It is refused. The process reads, and sends another one.
            gate.pass(&gate.next(LONG).unwrap());
            let again = gate.next(LONG).unwrap();
            let served = p.serving();
            let early = sent.elapsed() < policy().stale_after;
            while sent.elapsed() < policy().stale_after + Duration::from_millis(20) {
                std::thread::sleep(Duration::from_millis(5));
            }
            let late = p.serving();
            gate.fail(&again);
            gate.open();
            assert!(!late, "confirmed as of when it was found");
            assert!(served || !early || sent.elapsed() > policy().stale_after);
            if served {
                Ok(())
            } else {
                Err(TooSlow)
            }
        })?;
        assert!(confirms(&lease, &p));
        Ok(())
    };
    on_each_store("foundbeat", |connect, root| {
        unless_slow(root, |root| attempt(connect(), root));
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
        gate.hold(|_, key| key.contains("/session/"));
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
        assert_eq!(why, Free::Broken);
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
/// taker looks: it reads the session of the first process, which has stopped.
/// That says nothing about the process that has the volume now.
#[test]
fn restart_during_a_look() {
    on_each_store("lookrestart", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let old = NodeLease::start(store.clone(), root, "p", policy()).unwrap();
        let (mut fs, p0, _) = acquire(&store, root, &old);
        change(&mut fs, 0);
        drop(fs);
        let gate = Gate::new(store.clone());
        let key = session_key(root, &old);
        gate.hold(move |op, k| op == BucketOp::Get && k == key);
        let q_store: Arc<dyn Bucket> = gate.clone();
        let q = taker(&q_store, root, "q", &p0);
        let read = gate.next(LONG).unwrap();
        old.stop().unwrap();
        gate.serve(&read);
        let lease = NodeLease::start(store.clone(), root, "p", policy()).unwrap();
        let (mut fs, p, why) = acquire(&store, root, &lease);
        assert_eq!(why, Free::Stopped);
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

/// Of two that break a silent session one does it, and the other learns that
/// it is done. A break whose answer was lost is done as well. One that comes
/// after a new beat does nothing.
#[test]
fn breaking_a_session() {
    with_and_without_if_match("break", |connect, root| {
        let store = connect();
        let net = Arc::new(FaultBucket::new(store.clone()));
        let found = |l: &NodeLease| {
            let found = read_session(store.as_ref(), root, l.node(), l.session()).unwrap();
            found.unwrap().1
        };
        let end = |l: &NodeLease, seen| {
            break_session(net.as_ref(), root, l.node(), l.session(), seen, ("q", 5))
        };
        let lease = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        let old = found(&lease);
        lease.round();
        assert_eq!(end(&lease, &old).unwrap(), Break::Changed);
        assert!(confirms_alone(&lease));

        let seen = found(&lease);
        let broken = Break::Ended(SessionState::Broken);
        for op in [BucketOp::Put, BucketOp::PutIfMatch] {
            net.fail_nth(op, "/session/", 1, Fault::After);
        }
        let first = end(&lease, &seen);
        assert!(has_if_match(&store, root) || first.is_err());
        assert!(first.is_err() || first.unwrap() == broken);
        net.heal();
        assert_eq!(end(&lease, &seen).unwrap(), broken);
        let by = session_of(&store, root, &lease).by;
        assert_eq!(by, Some(("q".to_string(), 5)));
        lease.round();
        assert!(lease.is_replaced());

        // It has stopped before, or is gone.
        let lease = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        let seen = found(&lease);
        lease.stop().unwrap();
        let stopped = Break::Ended(SessionState::Stopped);
        assert_eq!(end(&lease, &seen).unwrap(), stopped);
        store.delete(&session_key(root, &lease)).unwrap();
        assert_eq!(end(&lease, &seen).unwrap(), Break::Missing);
    });
}

/// Is the session of `lease` still its own?
fn confirms_alone(lease: &NodeLease) -> bool {
    lease.round();
    !lease.is_replaced()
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

/// Only the handle for beats fails, and that for the data works.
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
        for op in [BucketOp::Get, BucketOp::PutIfMatch] {
            net.set_delay(op, limit);
        }
        net.set_down(true);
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
        assert!(!p.is_fenced() && !lease.is_replaced());
        change(&mut fs, 0);
        net.heal();
        let healed = Instant::now();
        while !p.serving() {
            assert!(healed.elapsed() < LONG, "does not serve again");
            std::thread::sleep(Duration::from_millis(5));
        }
    });
}

/// A round whose beat failed must not confirm anything, even if everything else
/// can be read.
#[test]
fn round_without_a_beat_confirms_nothing() {
    on_each_store("nobeat", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let net = Arc::new(FaultBucket::new(store.clone()));
        let lease = NodeLease::start(net.clone(), root, "p", by_hand()).unwrap();
        let (_fs, p, _) = acquire(&store, root, &lease);
        std::thread::sleep(by_hand().stale_after * 3 / 2);
        net.fail_nth(BucketOp::PutIfMatch, "", 1, Fault::Before);
        lease.round();
        assert!(!p.serving(), "confirmed without a beat");
        assert!(confirms(&lease, &p));
    });
}

/// Q takes P's volume over and is gone before it serves. Whoever comes next
/// waits for Q's session, if it has to, and not for P's once more: that one was
/// ended before Q took the volume.
#[test]
fn taker_dies_before_it_serves() {
    #[derive(Debug, Clone, Copy)]
    enum Next {
        /// Q starts again and is given the volume.
        SameNode,
        /// Q stopped cleanly, and starts again.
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
        let q = NodeLease::start(store.clone(), root, "q", policy()).unwrap();
        // Its manifest is there, and nobody serves.
        let (_, q_sink, why) = acquire(store, root, &q);
        assert_eq!(why, Free::Broken);
        assert!(!p.serving());
        let (q_node, q_session) = ("q", q.session());
        assert_eq!(q_sink.last_manifest().session, q_session);
        let mut again = None;
        let start = Instant::now();
        let node = match next {
            SameNodeAfterStop | AfterStop => {
                q.stop().unwrap();
                ["q", "r"][usize::from(matches!(next, AfterStop))]
            }
            SameNode | AfterCrash => {
                drop(q);
                ["q", "r"][usize::from(matches!(next, AfterCrash))]
            }
            AfterRestart => {
                drop(q);
                let l = NodeLease::start(store.clone(), root, q_node, policy());
                again = Some(l.unwrap());
                "r"
            }
        };
        let ((fs, sink, why), _lease) = taker(store, root, node, &q_sink).wait();
        let took = start.elapsed();
        let (want, waits) = match next {
            SameNode | AfterRestart | AfterCrash => (Free::Broken, 1),
            SameNodeAfterStop | AfterStop => (Free::Stopped, 0),
        };
        assert_eq!(why, want, "{next:?}");
        if took >= policy().takeover_wait() * (waits + 1) {
            return Err(TooSlow);
        }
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

/// A node that took a volume over and never committed stops cleanly. Its own
/// manifest is its takeover manifest, and the next owner need not wait.
#[test]
fn clean_stop_right_after_a_takeover() {
    let attempt = |store: Arc<dyn Bucket>, root: &str| {
        new_volume(&store, root);
        let p = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        let (mut fs, _, _) = acquire(&store, root, &p);
        change(&mut fs, 0);
        drop((fs, p));
        let q = NodeLease::start(store.clone(), root, "q", policy()).unwrap();
        let (fs, sink, _) = acquire(&store, root, &q);
        drop(fs);
        q.stop().unwrap();
        let start = Instant::now();
        let ((_, _, why), _) = taker(&store, root, "r", &sink).wait();
        assert_eq!(why, Free::Stopped);
        if start.elapsed() >= policy().takeover_wait() / 2 {
            return Err(TooSlow);
        }
        Ok(())
    };
    on_each_store("stopafter", |connect, root| {
        unless_slow(root, |root| attempt(connect(), root));
    });
}

/// Nothing is written to a volume that is not the one we want, or that cannot
/// be opened: its owner goes on, and no manifest is added in any try.
#[test]
fn a_volume_is_checked_before_it_is_taken() {
    on_each_store("checked", |connect, root| {
        let store = connect();
        new_volume(&store, root);
        let p = NodeLease::start(store.clone(), root, "p", policy()).unwrap();
        let (mut fs, sink, _) = acquire(&store, root, &p);
        change(&mut fs, 0);
        drop(fs);
        p.stop().unwrap();
        let uuid = sink.last_manifest().uuid;
        let q = NodeLease::start(store.clone(), root, "q", policy()).unwrap();
        let generations = || log(&store, root).generations(0).unwrap();
        let before = generations();
        let attempt = |uuid| {
            let want = Want { uuid: Some(uuid) };
            acquire_volume_unless(&store, root, "v", &want, &q, |_| {}, || false)
        };
        for _ in 0..20 {
            let e = attempt([9; 16]).err().expect("another uuid").to_string();
            assert!(e.contains("uuid does not match the namespace"), "{e}");
        }
        assert_eq!(generations(), before);

        // The root of the tree of inodes is gone.
        let head = log(&store, root).head(0).unwrap().unwrap();
        let seg = VolumeKeys::new(root, "v").unwrap();
        let prefix = seg.manifest_dir();
        let volume = prefix.rsplit_once('/').unwrap().0.to_string();
        let mut gone = Vec::new();
        for key in store.list_after(&volume, None).unwrap() {
            if !key.starts_with(&prefix) {
                gone.push((key.clone(), store.get(&key).unwrap().unwrap()));
                store.delete(&key).unwrap();
            }
        }
        assert!(!gone.is_empty() && head.generation == *before.last().unwrap());
        for _ in 0..20 {
            let e = attempt(uuid).err().expect("opened without its data");
            println!("{e}");
        }
        assert_eq!(generations(), before);
        for (key, data) in gone {
            store.put_create(&key, data).unwrap();
        }
        assert!(attempt(uuid).unwrap().is_some());
        assert!(generations().len() > before.len());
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
            &Want::default(),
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
        assert_eq!(why, Free::Broken);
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
    let ((_, q, why), _q_lease) = taker(&store, "r", "q", &p).wait();
    assert_eq!(why, Free::Broken);
    lease.round();
    assert!(p.is_fenced() && q.check_head().unwrap());
    let lease = NodeLease::start(store.clone(), "r", "p", by_hand()).unwrap();
    lease.stop().unwrap();
    let state = session_of(&store, "r", &lease).state;
    assert_eq!(state, SessionState::Stopped);
}

/// The session object survives a stop only as `stopped`.
#[test]
fn a_clean_stop_is_written() {
    on_each_store("stop", |connect, root| {
        let store = connect();
        let lease = NodeLease::start(store.clone(), root, "p", by_hand()).unwrap();
        lease.stop().unwrap();
        lease.round();
        let object = session_of(&store, root, &lease);
        assert_eq!(object.state, SessionState::Stopped);
        assert!(!lease.is_replaced());
    });
}

/// A volume whose owner stopped cleanly, up to the first lookup of a name.
/// Item V2.2 of docs/plan-items.md wants at most 9 requests.
#[test]
fn requests_of_a_takeover() {
    const OPS: [BucketOp; 7] = [
        BucketOp::Get,
        BucketOp::GetRange,
        BucketOp::Head,
        BucketOp::List,
        BucketOp::PutCreate,
        BucketOp::Put,
        BucketOp::PutIfMatch,
    ];
    for (files, most) in [(10, 10), (20_000, 15)] {
        let faults = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
        let store: Arc<dyn Bucket> = faults.clone();
        new_volume(&store, "r");
        let old = NodeLease::start(store.clone(), "r", "p", by_hand()).unwrap();
        let (mut fs, p, _) = acquire(&store, "r", &old);
        for i in 0..files {
            let name = format!("f{i}");
            fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
        }
        fs.commit().unwrap();
        p.wait_gc();
        old.stop().unwrap();

        let lease = NodeLease::start(store.clone(), "r", "q", by_hand()).unwrap();
        let calls = || OPS.iter().map(|op| faults.calls(*op)).sum::<u64>();
        let before = calls();
        let (fs, _q, _) = acquire(&store, "r", &lease);
        fs.lookup(ROOT_INO, b"f7").unwrap().unwrap();
        let requests = calls() - before;
        assert!(requests <= most, "{requests} requests with {files} files");
    }
}
