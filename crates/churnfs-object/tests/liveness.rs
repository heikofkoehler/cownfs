//! Plan step 3a: heartbeats and the stale-read bound. An owner serves
//! only while its liveness rounds succeed; a taker waits until the
//! owner's heartbeat has been still for T + margin, and by then the
//! owner has stopped serving; a cleanly stopped owner, an owner that
//! never beat and an owner whose node runs a new process need no wait; a
//! fenced owner learns it from its next round; two takers race and one wins.
//! One process per node ID: a second one is refused, and a restarted one
//! waits until the first has surely ended.

mod common;

use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_object::liveness::{
    acquire_volume, read_heartbeat, Free, Heartbeat, LivenessPolicy, NodeLease,
};
use churnfs_object::{
    create_volume, open_volume, Bucket, ClusterKeys, FaultBucket, MemObjectStore,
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

/// The heartbeat of `node`.
fn beat_of(store: &Arc<dyn Bucket>, node: &str) -> Heartbeat {
    let raw = read_heartbeat(store.as_ref(), "r", node).unwrap();
    Heartbeat::decode(&raw.expect("no heartbeat")).unwrap()
}

/// A fresh volume created by "mkfs" (no heartbeat), owned by node `a`.
fn new_volume(store: &Arc<dyn Bucket>) {
    let (mut fs, _) = create_volume(store.clone(), "r", "v", "mkfs", SIZE).unwrap();
    fs.commit().unwrap();
}

#[test]
fn owner_serves_only_while_rounds_succeed() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let net = Arc::new(FaultBucket::new(store.clone()));
    let bucket: Arc<dyn Bucket> = net.clone();
    let lease = NodeLease::start(bucket.clone(), "r", "a", policy()).unwrap();
    let (_fs, sink, why) = acquire_volume(&bucket, "r", "v", &lease, |_| {}).unwrap();
    assert_eq!(why, Free::NoHeartbeat, "mkfs never beat");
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
    let (mut fs_a, sink_a, _) = acquire_volume(&store, "r", "v", &lease_a, |_| {}).unwrap();
    let ino = fs_a.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs_a.write(ino, 0, b"from a").unwrap();
    fs_a.commit().unwrap();

    let (tx, rx) = mpsc::channel();
    let (s, old) = (store.clone(), sink_a.clone());
    let taker = std::thread::spawn(move || {
        let lease_b = NodeLease::start(s.clone(), "r", "b", policy()).unwrap();
        let (fs, sink, why) = acquire_volume(&s, "r", "v", &lease_b, |_| {}).unwrap();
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
    assert_eq!(why, Free::Stale);
    // Counted from a's last heartbeat, usually one interval before. (More on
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
    let (mut fs_a, _sink_a, _) = acquire_volume(&store, "r", "v", &lease_a, |_| {}).unwrap();
    fs_a.commit().unwrap();
    // It created its heartbeat, so it cannot know at first whether another
    // process ran before it.
    assert!(!beat_of(&store, "a").guarded);
    wait_for("a guarded heartbeat", Duration::from_secs(5), || {
        beat_of(&store, "a").guarded
    });

    // a stops cleanly and starts again: no wait.
    drop(fs_a);
    lease_a.stop().unwrap();
    let start = Instant::now();
    let lease_a2 = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs_a2, _, why) = acquire_volume(&store, "r", "v", &lease_a2, |_| {}).unwrap();
    assert_eq!(why, Free::Replaced);
    assert!(start.elapsed() < policy().takeover_wait());

    // a stops cleanly: b need not wait.
    fs_a2.commit().unwrap();
    drop(fs_a2);
    lease_a2.stop().unwrap();
    let start = Instant::now();
    let lease_b = NodeLease::start(store.clone(), "r", "b", policy()).unwrap();
    let (_fs_b, sink_b, why) = acquire_volume(&store, "r", "v", &lease_b, |_| {}).unwrap();
    assert_eq!(why, Free::Stopped);
    assert!(start.elapsed() < policy().takeover_wait());
    assert!(sink_b.serving());
}

/// A crashed node waits before it beats again, and then has its volume at
/// once.
#[test]
fn crash_restart_waits() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs_a, sink_a, _) = acquire_volume(&store, "r", "v", &lease_a, |_| {}).unwrap();
    fs_a.commit().unwrap();
    lease_a.round();
    let last = Instant::now();
    drop(lease_a);
    let lease = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    assert!(last.elapsed() >= policy().takeover_wait() - policy().interval);
    assert!(!sink_a.serving(), "the process before still serves");
    assert!(beat_of(&store, "a").guarded);
    let start = Instant::now();
    let (_fs, sink, why) = acquire_volume(&store, "r", "v", &lease, |_| {}).unwrap();
    assert_eq!(why, Free::Replaced);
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
    let (mut fs, sink, _) = acquire_volume(&store, "r", "v", &first, |_| {}).unwrap();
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
    let beat = beat_of(&store, "a");
    assert_eq!((beat.session, beat.stopped), (first.session(), false));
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
        let raw = read_heartbeat(store.as_ref(), root, "a").unwrap().unwrap();
        assert_eq!(Heartbeat::decode(&raw).unwrap().session, won.session());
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

/// Somebody deletes the heartbeat of a running node.
#[test]
fn deleted_heartbeat() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let key = ClusterKeys::new("r").unwrap().node("a").unwrap();
    new_volume(&store);
    // Its rounds come only when the test says so.
    let by_hand = LivenessPolicy {
        interval: Duration::from_secs(3600),
        ..policy()
    };
    let wait = policy().takeover_wait();
    let start = || {
        let lease = NodeLease::start(store.clone(), "r", "a", by_hand.clone()).unwrap();
        let (mut fs, sink, _) = acquire_volume(&store, "r", "v", &lease, |_| {}).unwrap();
        change(&mut fs);
        store.delete(&key).unwrap();
        (lease, sink)
    };

    // The owner serves for the rest of `T`, so a taker waits.
    let (lease_a, sink_a) = start();
    let deleted = Instant::now();
    let lease_b = NodeLease::start(store.clone(), "r", "b", policy()).unwrap();
    let (mut fs, _sink, why) = acquire_volume(&store, "r", "v", &lease_b, |_| {}).unwrap();
    assert_eq!(why, Free::NoHeartbeat);
    assert!(deleted.elapsed() >= wait);
    assert!(!sink_a.serving());
    lease_a.round();
    assert!(lease_a.is_replaced() && sink_a.is_fenced());
    let e = acquire_volume(&store, "r", "v", &lease_a, |_| {}).err();
    assert!(e.unwrap().to_string().contains("is in use"));
    change(&mut fs);
    drop(fs);
    lease_b.stop().unwrap();

    // A new process of the node starts at once. Nobody may take that for the
    // end of the one before, not even after the new one has stopped.
    for stops in [false, true] {
        let (lease_a, sink_a) = start();
        let deleted = Instant::now();
        let new_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
        assert!(deleted.elapsed() < wait && !beat_of(&store, "a").guarded);
        if stops {
            new_a.stop().unwrap();
        }
        let lease_b = NodeLease::start(store.clone(), "r", "b", policy()).unwrap();
        let (mut fs, _sink, why) = acquire_volume(&store, "r", "v", &lease_b, |_| {}).unwrap();
        assert_eq!(why, Free::Replaced, "stops: {stops}");
        assert!(deleted.elapsed() >= wait, "stops: {stops}");
        assert!(!sink_a.serving());
        lease_a.round();
        assert!(lease_a.is_replaced());
        lease_a.stop().unwrap();
        change(&mut fs);
        drop(fs);
        lease_b.stop().unwrap();
        drop(new_a);
    }
}

/// A tool wrote the newest manifest. Nobody serves the volume.
#[test]
fn session_zero() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let start = Instant::now();
    let lease = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs, _, why) = acquire_volume(&store, "r", "v", &lease, |_| {}).unwrap();
    assert_eq!(why, Free::NoHeartbeat);
    change(&mut fs);
    drop(fs);
    // A tool that used the name of this node.
    let (mut fs, sink) = open_volume(store.clone(), "r", "v", "a").unwrap();
    change(&mut fs);
    assert_eq!(sink.last_manifest().session, 0);
    drop((fs, sink));
    let (_fs, sink, why) = acquire_volume(&store, "r", "v", &lease, |_| {}).unwrap();
    assert_eq!(why, Free::Ours);
    assert_eq!(sink.last_manifest().session, lease.session());
    assert!(start.elapsed() < policy().takeover_wait());
}

/// The owner restarts but is not given its volume back (the controller
/// placed it elsewhere while it was down): its live heartbeat names a new
/// process, so the new assignee need not wait for it to stop.
#[test]
fn owner_restarted_without_the_volume_frees_it() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs_a, sink_a, _) = acquire_volume(&store, "r", "v", &lease_a, |_| {}).unwrap();
    fs_a.commit().unwrap();
    drop((fs_a, sink_a));
    drop(lease_a);
    // a's new process beats, holding nothing.
    let _lease_a2 = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let start = Instant::now();
    let lease_b = NodeLease::start(store.clone(), "r", "b", policy()).unwrap();
    let (_fs_b, sink_b, why) = acquire_volume(&store, "r", "v", &lease_b, |_| {}).unwrap();
    assert_eq!(why, Free::Replaced);
    assert!(start.elapsed() < policy().takeover_wait());
    assert!(sink_b.serving());
}

#[test]
fn round_finds_a_forced_takeover() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (_fs_a, sink_a, _) = acquire_volume(&store, "r", "v", &lease_a, |_| {}).unwrap();
    // An operator forces b in without waiting; a is idle (no commit).
    let (_fs_b, _) = open_volume(store.clone(), "r", "v", "b").unwrap();
    wait_for("a to learn it lost", Duration::from_secs(5), || {
        sink_a.is_fenced()
    });
    assert!(!sink_a.serving());
}

#[test]
fn two_takers_one_wins() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    new_volume(&store);
    let lease_a = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (_fs_a, _sink_a, _) = acquire_volume(&store, "r", "v", &lease_a, |_| {}).unwrap();

    let (tx, rx) = mpsc::channel();
    let takers: Vec<_> = ["b", "c"]
        .into_iter()
        .map(|n| {
            let s = store.clone();
            let tx = tx.clone();
            std::thread::spawn(move || {
                let lease = NodeLease::start(s.clone(), "r", n, policy()).unwrap();
                let (fs, sink, _) = acquire_volume(&s, "r", "v", &lease, |_| {}).unwrap();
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
        &churnfs_object::VolumeKeys::new("r", "v").unwrap(),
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
    let (mut fs_a, sink_a, _) = acquire_volume(&store, "r", "v", &lease_a, |_| {}).unwrap();
    let ino = fs_a.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs_a.write(ino, 0, b"moved").unwrap();

    let (tx, rx) = mpsc::channel();
    let s = store.clone();
    let taker = std::thread::spawn(move || {
        let lease_b = NodeLease::start(s.clone(), "r", "b", policy()).unwrap();
        let got = acquire_volume(&s, "r", "v", &lease_b, |_| {}).unwrap();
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
    assert!(sink_b.serving());
    assert_eq!(sink_b.last_manifest().successor, None);
    assert_eq!(fs_b.read(ino, 0, 5).unwrap(), b"moved");

    // Nothing more from a.
    fs_a.write(ino, 0, b"late!").unwrap();
    assert!(matches!(fs_a.commit(), Err(FsError::Fenced)));
    assert!(!sink_a.serving());
}
