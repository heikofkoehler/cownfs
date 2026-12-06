//! Plan step 3a: heartbeats and the stale-read bound. An owner serves
//! only while its liveness rounds succeed; a taker waits until the
//! owner's heartbeat has been still for T + margin, and by then the
//! owner has stopped serving; a cleanly stopped owner, an owner that
//! never beat, a restart of the owner itself and an owner restarted
//! without the volume need no wait; a fenced
//! owner learns it from its next round; two takers race and one wins.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cownfs_core::engine::{FsError, ROOT_INO};
use cownfs_object::liveness::{acquire_volume, Free, LivenessPolicy, NodeLease};
use cownfs_object::{create_volume, open_volume, Bucket, CreateError, MemObjectStore};

const SIZE: u64 = 1 << 20;

fn policy() -> LivenessPolicy {
    LivenessPolicy {
        interval: Duration::from_millis(40),
        stale_after: Duration::from_millis(300),
        margin: Duration::from_millis(150),
    }
}

/// A store this node can be cut off from.
struct Cuttable {
    inner: Arc<dyn Bucket>,
    cut: AtomicBool,
}

impl Cuttable {
    fn check(&self) -> io::Result<()> {
        if self.cut.load(Ordering::SeqCst) {
            Err(io::Error::other("partitioned"))
        } else {
            Ok(())
        }
    }
}

impl Bucket for Cuttable {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.check().map_err(CreateError::Io)?;
        self.inner.put_create(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.check()?;
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.check()?;
        self.inner.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.check()?;
        self.inner.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.check()?;
        self.inner.delete(key)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.check()?;
        self.inner.put(key, data)
    }
}

fn wait_for(what: &str, limit: Duration, mut cond: impl FnMut() -> bool) {
    let start = Instant::now();
    while !cond() {
        assert!(start.elapsed() < limit, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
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
    let net = Arc::new(Cuttable {
        inner: store.clone(),
        cut: AtomicBool::new(false),
    });
    let bucket: Arc<dyn Bucket> = net.clone();
    let lease = NodeLease::start(bucket.clone(), "r", "a", policy()).unwrap();
    let (_fs, sink, why) = acquire_volume(&bucket, "r", "v", &lease, |_| {}).unwrap();
    assert_eq!(why, Free::NoHeartbeat, "mkfs never beat");
    assert!(sink.serving());

    // Cut off from the store: it stops serving within T.
    net.cut.store(true, Ordering::SeqCst);
    let cut_at = Instant::now();
    wait_for("serving to stop", Duration::from_secs(5), || {
        !sink.serving()
    });
    assert!(cut_at.elapsed() <= policy().stale_after + policy().interval * 2);
    assert!(!sink.is_fenced(), "unconfirmed is not fenced");

    // Back, and nobody took over: it serves again.
    net.cut.store(false, Ordering::SeqCst);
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
    let s = store.clone();
    let taker = std::thread::spawn(move || {
        let lease_b = NodeLease::start(s.clone(), "r", "b", policy()).unwrap();
        let (fs, sink, why) = acquire_volume(&s, "r", "v", &lease_b, |_| {}).unwrap();
        tx.send(Instant::now()).unwrap();
        (fs, sink, why, lease_b)
    });
    // While a beats, b keeps waiting.
    assert!(
        rx.recv_timeout(policy().takeover_wait() * 4).is_err(),
        "took over from a live owner"
    );
    assert!(sink_a.serving());

    // a hangs (no more rounds, no clean stop).
    let hung_at = Instant::now();
    drop(lease_a);
    let took_at = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("b took over");
    let (fs_b, sink_b, why, _lease_b) = taker.join().unwrap();
    assert_eq!(why, Free::Stale);
    // Counted from a's last heartbeat, at most one interval before.
    assert!(took_at - hung_at >= policy().takeover_wait() - policy().interval);
    // The bound: a stopped serving before b took over.
    assert!(!sink_a.serving(), "old owner still serving after takeover");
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

    // a restarts (a new process, the old one died): no wait.
    drop(fs_a);
    drop(lease_a);
    let start = Instant::now();
    let lease_a2 = NodeLease::start(store.clone(), "r", "a", policy()).unwrap();
    let (mut fs_a2, _, why) = acquire_volume(&store, "r", "v", &lease_a2, |_| {}).unwrap();
    assert_eq!(why, Free::Ours);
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

/// The owner restarts but is not given its volume back (the controller
/// placed it elsewhere while it was down): its live heartbeat no longer
/// lists the volume, so the new assignee need not wait for it to stop.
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
    assert_eq!(why, Free::NotHeld);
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
    let head = cownfs_object::ManifestLog::in_bucket(
        store.clone(),
        &cownfs_object::VolumeKeys::new("r", "v").unwrap(),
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
