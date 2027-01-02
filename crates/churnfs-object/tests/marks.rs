//! The mark in the manifest that the log of the node may hold more changes of
//! the volume, and what a takeover may have lost: which commit sets and clears
//! them, and when the log may confirm a change. Here the test is the server.

use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use churnfs_core::engine::{FaultPoint, Fs, FsError, ROOT_INO};
use churnfs_object::keys::test_id;
use churnfs_object::liveness::{acquire_volume, LivenessPolicy, NodeLease};
use churnfs_object::local_log::sim::SimDisk;
use churnfs_object::local_log::{LocalLog, LogDir, LogNotify, LogOptions, Outcome, VolumeId};
use churnfs_object::manifest::LogMark;
use churnfs_object::{
    create_volume, open_volume_read_only, Bucket, BucketOp, Fault, FaultBucket, Manifest,
    MemObjectStore, NodeLog, ObjectVolume,
};

struct Nobody;

impl LogNotify for Nobody {
    fn logged(&self, _: VolumeId, _: u64, _: Outcome) {}
}

/// The log of the node, for the volumes of all tests here: the simulated disk
/// takes much memory.
fn log() -> Arc<LocalLog> {
    static LOG: OnceLock<Arc<NodeLog>> = OnceLock::new();
    let node = LOG.get_or_init(|| {
        let options = LogOptions {
            size: 256 << 20,
            may_vanish: true,
        };
        let dir = LogDir::on(Arc::new(SimDisk::new(1)), &options).unwrap();
        NodeLog::of(Arc::new(dir.recover(None, Arc::new(Nobody)).unwrap().0))
    });
    node.ready().unwrap()
}

struct Volume {
    net: Arc<FaultBucket>,
    fs: Fs,
    sink: Arc<ObjectVolume>,
    files: u32,
}

impl Volume {
    /// A volume of node n1 that gives its changes to the log.
    fn new() -> Volume {
        let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
        // All of them are in one log, which tells them apart by their uuid.
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let id = test_id(&format!("v{}", NEXT.fetch_add(1, SeqCst)));
        let (mut fs, sink) = create_volume(net.clone(), "r", id, "n1", 1 << 20).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
        sink.attach_log(&mut fs, log()).unwrap();
        let files = 0;
        Volume {
            net,
            fs,
            sink,
            files,
        }
    }

    /// A change, which the log has when this returns.
    fn change(&mut self) {
        self.files += 1;
        let name = format!("f{}", self.files);
        let fs = &mut self.fs;
        fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
        let seq = fs.last_seq().unwrap();
        loop {
            match log().want(self.fs.uuid(), self.newest().epoch, seq) {
                Some(Outcome::SafeTo(n)) => {
                    assert!(n >= seq);
                    return;
                }
                None => std::thread::sleep(Duration::from_millis(1)),
                other => panic!("{other:?}"),
            }
        }
    }

    /// As everybody else sees it.
    fn newest(&self) -> Manifest {
        let bucket = Arc::clone(&self.net) as Arc<dyn Bucket>;
        open_volume_read_only(bucket, "r", self.sink.vol_id(), None)
            .unwrap()
            .1
    }

    /// The mark that a commit made now would have.
    fn mark(&self) -> LogMark {
        LogMark {
            log: log().id(),
            epoch: self.newest().epoch,
            seq: self.fs.last_seq().unwrap(),
            change: self.fs.change_counter(),
            time: 0,
        }
    }

    fn marked(&self) -> Option<LogMark> {
        self.newest().log.map(|m| LogMark { time: 0, ..m })
    }

    /// The next manifest does not get there, or gets there without an answer.
    fn lose_manifest(&self, arrives: bool) {
        self.sink.wait_gc();
        let fault = [Fault::Before, Fault::After][usize::from(arrives)];
        self.net
            .fail_nth(BucketOp::PutCreate, "/manifest/", 1, fault);
        // Nor can it look what became of it.
        self.net
            .fail_nth(BucketOp::Get, "/manifest/", 1, Fault::Before);
    }

    fn commit(&mut self) {
        self.net.heal();
        self.fs.commit().unwrap();
        self.sink.wait_gc();
    }

    /// Commits until the volume is at rest. Returns how many that were.
    fn rest(&mut self) -> u64 {
        let first = self.newest().generation;
        let mut last = first;
        loop {
            self.commit();
            let now = self.newest().generation;
            if now == last {
                return now - first;
            }
            last = now;
        }
    }
}

fn now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    since.as_secs()
}

#[test]
fn a_commit_with_a_change_sets_the_mark() {
    for (arrives, twice) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut v = Volume::new();
        assert!(v.sink.attach_log(&mut v.fs, log()).is_err(), "twice");
        assert!(!v.sink.mark_holds());
        v.change();
        assert!(!v.sink.mark_holds(), "the newest manifest has no mark");
        let before = now();
        let first = v.mark();
        v.lose_manifest(arrives);
        v.fs.commit().unwrap_err();
        assert!(!v.sink.mark_holds(), "nobody knows that it is stored");
        v.net.heal();
        assert_eq!(v.marked(), arrives.then_some(first));
        if twice {
            // Changes after the stage are not in it.
            v.change();
        }
        v.commit();
        assert!(v.sink.mark_holds());
        assert_eq!(v.marked(), Some(v.mark()));
        let time = v.newest().log.unwrap().time;
        assert!((before..=now()).contains(&time));

        // From here on each manifest that may be the newest has one.
        v.change();
        let second = v.mark();
        v.lose_manifest(arrives);
        v.fs.commit().unwrap_err();
        assert!(v.sink.mark_holds());
        v.net.heal();
        assert_eq!(v.marked() == Some(second), arrives);
        v.commit();
        assert!(v.sink.mark_holds());
        assert_eq!(v.marked(), Some(second));
    }
}

/// A change that has no record. The log confirms nothing behind it until it has
/// heard of a commit.
#[test]
fn the_log_hears_of_commits() {
    let mut v = Volume::new();
    v.change();
    assert_eq!(v.sink.last_barrier(), 0);
    v.fs.setxattr(ROOT_INO, b"user.a", b"1").unwrap();
    v.fs.create(ROOT_INO, b"g", 0o644, 0, 0).unwrap();
    let (volume, epoch) = (v.fs.uuid(), v.newest().epoch);
    let seq = v.fs.last_seq().unwrap();
    assert_eq!(v.sink.last_barrier(), seq - 1);
    let known = log().want(volume, epoch, seq);
    assert!(matches!(known, Some(Outcome::Refused(_))), "{known:?}");
    v.commit();
    v.change();
}

/// A volume that is only read has no mark, whatever the housekeeping commits.
/// After a crash its clients would lose their locks for nothing.
#[test]
fn without_a_change_there_is_no_mark() {
    let mut v = Volume::new();
    let before = v.newest().generation;
    for _ in 0..3 {
        v.fs.mark_txg_dirty();
        v.commit();
    }
    assert!(v.newest().generation >= before + 3);
    assert_eq!(v.newest().log, None);
    assert!(!v.sink.mark_holds());
    v.change();
    v.commit();
    assert_eq!(v.marked(), Some(v.mark()));
    assert!(v.sink.mark_holds());
}

/// A commit is on its way while it is decided to clear the mark. It lacks a
/// change that was confirmed, so it must keep the mark.
#[test]
fn only_a_commit_with_every_change_clears_the_mark() {
    for again in [false, true] {
        let mut v = Volume::new();
        v.change();
        v.commit();
        v.change();
        let old = v.mark();
        v.fs.snapshot_work().unwrap();
        let p = v.fs.prepare_sync().unwrap().unwrap();
        v.change();
        assert!(v.sink.mark_holds(), "the last change can be confirmed");
        v.sink.unmark(&v.fs);
        assert!(!v.sink.mark_holds());
        if again {
            v.sink.mark_again();
            assert!(v.sink.mark_holds());
        }
        v.fs.commit_handle(&p).unwrap().write().unwrap();
        assert!(v.fs.finish_sync(p).unwrap());
        assert_eq!(v.marked(), Some(old));
        assert_eq!(v.sink.mark_holds(), again);
        v.commit();
        assert_eq!(v.marked(), again.then(|| v.mark()));
        assert_eq!(v.sink.mark_holds(), again);
        // Nothing is left to do.
        v.rest();
        assert_eq!(v.rest(), 0);
    }
}

/// Nobody changes the volume any more: one commit clears the mark.
#[test]
fn a_volume_at_rest_loses_its_mark_with_one_commit() {
    let mut v = Volume::new();
    v.change();
    v.rest();
    assert!(v.sink.mark_holds());
    v.sink.unmark(&v.fs);
    assert_eq!(v.rest(), 1);
    assert_eq!(v.newest().log, None);
    assert!(!v.sink.mark_holds());
    // Changes meanwhile set no mark before somebody says so.
    v.change();
    v.commit();
    assert_eq!(v.newest().log, None);
    v.sink.mark_again();
    assert!(!v.sink.mark_holds());
    v.change();
    v.commit();
    assert!(v.sink.mark_holds());
}

/// A commit without the mark may be stored, and then there is work again. The
/// log must wait for the commit after it.
#[test]
fn nothing_is_confirmed_while_the_mark_may_be_gone() {
    for arrives in [false, true] {
        let mut v = Volume::new();
        v.change();
        v.commit();
        v.sink.unmark(&v.fs);
        v.lose_manifest(arrives);
        v.fs.commit().unwrap_err();
        v.sink.mark_again();
        v.net.heal();
        assert_eq!(v.newest().log.is_none(), arrives);
        assert!(!v.sink.mark_holds());
        v.change();
        assert!(!v.sink.mark_holds());
        v.commit();
        assert!(v.sink.mark_holds());
        assert_eq!(v.marked(), Some(v.mark()));
    }
}

/// What was confirmed while the commit was uploaded is not in it, so the time
/// in the mark is from before.
#[test]
fn the_time_in_the_mark_is_that_of_the_stage() {
    let mut v = Volume::new();
    v.change();
    v.fs.snapshot_work().unwrap();
    let p = v.fs.prepare_sync().unwrap().unwrap();
    let staged = p.volume_commit().unwrap().staged_secs;
    assert!(staged <= now());
    while now() < staged + 2 {
        std::thread::sleep(Duration::from_millis(50));
    }
    v.fs.commit_handle(&p).unwrap().write().unwrap();
    assert_eq!(v.newest().log.unwrap().time, staged);
}

/// A move: the commit that names the next owner has everything, and no mark.
#[test]
fn a_moved_volume_has_no_mark() {
    let mut v = Volume::new();
    v.change();
    v.commit();
    assert!(v.sink.mark_holds());
    v.sink.begin_handoff("n2").unwrap();
    assert!(!v.sink.serving());
    v.fs.commit().unwrap();
    assert!(v.sink.handed_off());
    assert_eq!(v.newest().log, None);
    assert!(!v.sink.mark_holds());
}

/// After a takeover that may have lost changes: the end of the grace period is
/// noted by one commit, also if nothing else has changed.
#[test]
fn the_end_of_a_loss_is_one_commit() {
    let policy = LivenessPolicy {
        interval: Duration::from_secs(3600),
        ..LivenessPolicy::default()
    };
    for lost_answer in [false, true] {
        let mut v = Volume::new();
        assert_eq!(v.sink.loss(), None);
        // There is none, so there is nothing to commit.
        v.sink.end_loss();
        v.rest();
        v.change();
        v.commit();
        let kept = v.newest().log.unwrap().time;
        let bucket = v.net.clone() as Arc<dyn Bucket>;
        let lease = NodeLease::start(bucket.clone(), "r", "n2", policy.clone()).unwrap();
        let (fs, sink, _) = acquire_volume(&bucket, "r", v.sink.vol_id(), &lease, |_| {}).unwrap();
        sink.wait_gc();
        (v.fs, v.sink) = (fs, sink);
        let loss = v.sink.loss().unwrap();
        assert_eq!((loss.open, loss.kept, &*loss.node), (true, kept, "n1"));
        v.rest();
        assert_eq!(v.sink.loss(), Some(loss.clone()));

        if lost_answer {
            // The one that is on its way was planned before.
            v.fs.create(ROOT_INO, b"g", 0o644, 0, 0).unwrap();
            v.lose_manifest(true);
            v.fs.commit().unwrap_err();
        }
        let before = v.newest().generation;
        v.sink.end_loss();
        assert!(v.sink.loss().unwrap().open);
        v.net.heal();
        v.fs.commit().unwrap();
        v.sink.wait_gc();
        if lost_answer {
            v.rest();
        }
        let mut closed = loss;
        closed.open = false;
        assert_eq!(v.sink.loss(), Some(closed.clone()));
        assert_eq!(v.newest().loss, Some(closed));
        assert_eq!(v.newest().generation, before + 1);
        assert_eq!(v.rest(), 0);
    }
}

/// A log is for volumes in the bucket.
#[test]
fn a_volume_that_is_only_read_gets_no_log() {
    let v = Volume::new();
    let bucket = v.net.clone() as Arc<dyn Bucket>;
    let (mut fs, _) = open_volume_read_only(bucket, "r", v.sink.vol_id(), None).unwrap();
    let e = v.sink.attach_log(&mut fs, log()).unwrap_err();
    assert!(matches!(e, FsError::Invalid(_) | FsError::ReadOnly), "{e}");
}

/// The age of the oldest change that the bucket does not have, whatever fails
/// and however often. The log must not confirm for longer than some time.
#[test]
fn the_oldest_unsaved_change_counts() {
    let mut v = Volume::new();
    let log = Arc::clone(v.sink.log().unwrap());
    assert_eq!(log.key(), (v.fs.uuid(), v.newest().epoch));
    let none = || log.waiting() == (Duration::ZERO, 0) && log.younger_than(Duration::ZERO);
    assert!(none());
    let change = |v: &mut Volume| {
        std::thread::sleep(Duration::from_millis(30));
        let from = Instant::now();
        v.change();
        (from, Instant::now())
    };
    // Was the oldest one made then? The two clocks are not read at once.
    let oldest = |(from, to): (Instant, Instant)| {
        let least = to.elapsed();
        let (age, bytes) = log.waiting();
        let most = from.elapsed() + Duration::from_millis(10);
        assert!(least <= age && age <= most, "{least:?} {age:?} {most:?}");
        assert!(bytes > 0 && !log.younger_than(least));
        assert!(log.younger_than(Duration::from_secs(600)));
    };
    let first = change(&mut v);
    oldest(first);
    v.fs.set_fault_point(FaultPoint::AfterBitmap);
    v.fs.commit().unwrap_err();
    v.fs.clear_fault_point();
    change(&mut v);
    oldest(first);

    // Two changes are in this commit, whose fate is unknown for a while.
    let p = v.fs.prepare_sync().unwrap().unwrap();
    let third = change(&mut v);
    oldest(first);
    v.lose_manifest(true);
    v.fs.commit_handle(&p).unwrap().write().unwrap_err();
    oldest(first);
    v.net.heal();
    v.fs.commit_handle(&p).unwrap().write().unwrap();
    v.fs.finish_sync(p).unwrap();
    oldest(third);
    assert_eq!(log.stored_to(), v.fs.last_seq().unwrap() - 1);

    v.commit();
    assert!(none());
    // What the log does not get waits as well.
    v.fs.setxattr(ROOT_INO, b"user.a", b"1").unwrap();
    assert!(!log.younger_than(Duration::ZERO));
    v.commit();
    assert!(none());
}
