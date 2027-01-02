//! A failed segment GET in the middle of a change on an object volume:
//! see the shared module.

#[path = "../../churnfs-core/tests/half_applied_common/mod.rs"]
mod common;

use std::sync::Arc;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_object::keys::test_id;
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, BucketOp, Fault, FaultBucket,
    MemObjectStore,
};
use common::{Rig, Seen};

struct Volume {
    base: Arc<MemObjectStore>,
    net: Arc<FaultBucket>,
    calls_before: std::cell::Cell<u64>,
    fault: Fault,
}

impl Volume {
    fn new() -> Self {
        Self::with(common::populate)
    }

    fn with(populate: fn(&mut Fs)) -> Self {
        let base = Arc::new(MemObjectStore::new());
        let (mut fs, sink) = create_volume(base.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap();
        populate(&mut fs);
        // The roots of the trees are in a pack, and the rest mostly is not.
        for name in [b"one", b"two"] {
            let ino = fs.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
            fs.write(ino, 0, b"data").unwrap();
            fs.debug_close_segment();
        }
        fs.commit().unwrap();
        assert!(sink.stats().packs > 0);
        sink.wait_gc();
        Volume {
            net: Arc::new(FaultBucket::new(base.clone())),
            base,
            calls_before: Default::default(),
            fault: Fault::Broken,
        }
    }
}

impl Rig for Volume {
    fn open(&mut self) -> Fs {
        let copy = MemObjectStore::new();
        for k in self.base.object_keys() {
            copy.put(&k, self.base.get(&k).unwrap().unwrap()).unwrap();
        }
        self.net = Arc::new(FaultBucket::new(Arc::new(copy)));
        let (mut fs, sink) = open_volume(self.net.clone(), "r", test_id("v"), "n1").unwrap();
        common::set_quotas(&mut fs);
        sink.wait_gc();
        // Every node and block read is a request.
        fs.set_node_cache_cap(1);
        sink.device().set_cache_segments(0);
        fs
    }

    fn arm(&self, n: usize) {
        self.calls_before.set(self.net.calls(BucketOp::SegmentRead));
        self.net.fail_nth(BucketOp::SegmentRead, "", n, self.fault);
    }

    fn calls(&self) -> usize {
        (self.net.calls(BucketOp::SegmentRead) - self.calls_before.get()) as usize
    }

    fn reopen(&self) -> Fs {
        open_volume_read_only(self.net.clone(), "r", test_id("v"), None)
            .unwrap()
            .0
    }
}

fn check(name: &str, seen: Seen) {
    assert!(seen.harmless > 0, "{name}: {seen:?}");
    assert!(seen.failed > 0, "{name}: {seen:?}");
    assert_eq!(seen.succeeded, 0, "{name}: a failed read went unnoticed");
}

/// The acceptance test of plan milestone M1.
#[test]
fn rename_over_a_file_with_every_get_failing() {
    let seen = common::sweep(&mut Volume::new(), "rename", common::rename_over_file);
    check("rename", seen);
}

fn sweep_part(part: usize) {
    let mut v = Volume::new();
    for (name, op) in common::part(part, 4) {
        let seen = common::sweep(&mut v, name, *op);
        if name.starts_with("snapshot") {
            // They read everything before their first step.
            assert!(seen.harmless > 0, "{name}: {seen:?}");
            assert_eq!((seen.failed, seen.succeeded), (0, 0), "{name}: {seen:?}");
        } else {
            check(name, seen);
        }
    }
}

/// A batch of the deletion of a snapshot. Whatever it cannot read, the commit
/// that it belongs to goes on, and it does not end half done.
#[test]
fn the_deletion_of_a_snapshot_with_every_get_failing() {
    let populate = |fs: &mut Fs| {
        common::populate(fs);
        for i in 0..200u64 {
            let big = common::ino(fs, common::BIG).unwrap();
            fs.write(big, i * 37 % 200 * 4096, &[i as u8; 10]).unwrap();
        }
    };
    let mut v = Volume::with(populate);
    let open = |v: &Volume| open_volume(v.net.clone(), "r", test_id("v"), "n2").unwrap();
    let mut stopped = 0;
    for n in 1.. {
        // The first commit has no batch.
        let mut fs = v.open();
        fs.snapshot_delete(1).unwrap();
        fs.sync_txg().unwrap();
        drop(fs);
        let (mut fs, sink) = open(&v);
        sink.wait_gc();
        fs.set_node_cache_cap(1);
        sink.device().set_cache_segments(0);
        v.arm(n);
        while fs.snapshot_work().unwrap() {
            // What fails in a stage is done again.
            if fs.sync_txg().is_err() {
                fs.sync_txg().unwrap();
            }
        }
        let enough = v.calls() < n;
        v.net.heal();
        fs.commit().unwrap();
        fs.check().unwrap();
        drop(fs);
        let (mut fs, _sink) = open(&v);
        assert_eq!(fs.snapshot_list().unwrap(), []);
        stopped += fs.has_snapshot_work() as usize;
        while fs.snapshot_work().unwrap() {
            fs.commit().unwrap();
        }
        fs.commit().unwrap();
        fs.check().unwrap();
        if enough {
            break;
        }
    }
    assert!(stopped > 0);
}

#[test]
fn every_change_with_every_get_failing_0() {
    sweep_part(0);
}

#[test]
fn every_change_with_every_get_failing_1() {
    sweep_part(1);
}

#[test]
fn every_change_with_every_get_failing_2() {
    sweep_part(2);
}

#[test]
fn every_change_with_every_get_failing_3() {
    sweep_part(3);
}

/// The store does not answer once, at each GET in turn: the change waits
/// and is complete. Only a look-up before it can fail.
fn waits(name: &str, op: common::Op) {
    let mut v = Volume::new();
    v.fault = Fault::Before;
    let seen = common::sweep(&mut v, name, op);
    assert_eq!(seen.failed, 0, "{name}: {seen:?}");
    assert!(seen.succeeded > 0, "{name}: {seen:?}");
}

#[test]
fn a_rename_waits_for_the_store() {
    waits("rename", common::rename_over_file);
}

#[test]
fn an_unlink_waits_for_the_store() {
    let (name, op) = common::OPS
        .iter()
        .find(|(name, _)| *name == "unlink a file of many blocks")
        .unwrap();
    waits(name, *op);
}

/// A file whose extents fill many tree nodes.
#[test]
fn unlink_of_many_extents_with_gets_failing() {
    let mut v = Volume::with(common::populate_many_extents);
    check(
        "unlink",
        common::sweep_many_extents(&mut v, 0, |fs, op| op(fs)),
    );
}

#[test]
fn truncate_of_many_extents_with_gets_failing() {
    let mut v = Volume::with(common::populate_many_extents);
    check(
        "truncate",
        common::sweep_many_extents(&mut v, 1, |fs, op| op(fs)),
    );
}

/// Without the lock while it waits, a change reads all before its first step.
/// So a failed read never leaves it half done.
fn never_half_done(part: usize) {
    let mut v = Volume::new();
    for (name, op) in common::file_ops().skip(part).step_by(3) {
        let seen = common::sweep(&mut v, name, |fs| common::unlocked(fs, *op));
        assert!(seen.harmless > 0, "{name}: {seen:?}");
        assert_eq!((seen.failed, seen.succeeded), (0, 0), "{name}: {seen:?}");
    }
}

#[test]
fn a_change_without_the_lock_is_never_half_done_0() {
    never_half_done(0);
}

#[test]
fn a_change_without_the_lock_is_never_half_done_1() {
    never_half_done(1);
}

#[test]
fn a_change_without_the_lock_is_never_half_done_2() {
    never_half_done(2);
    let mut v = Volume::new();
    let rename = |fs: &mut Fs| common::unlocked(fs, common::rename_over_file);
    let seen = common::sweep(&mut v, "rename", rename);
    assert_eq!((seen.failed, seen.succeeded), (0, 0), "{seen:?}");
}

#[test]
fn a_delete_of_many_extents_is_never_half_done() {
    let mut v = Volume::with(common::populate_many_extents);
    for (i, _) in common::MANY_EXTENTS.iter().enumerate() {
        let seen = common::sweep_many_extents(&mut v, i, common::unlocked);
        assert!(seen.harmless > 0, "{seen:?}");
        assert_eq!((seen.failed, seen.succeeded), (0, 0), "{seen:?}");
    }
}

#[test]
fn a_change_that_takes_a_run_apart_is_never_half_done() {
    let mut v = Volume::with(common::populate_runs);
    for (name, op) in common::RUN_OPS {
        let seen = common::sweep(&mut v, name, |fs| common::unlocked(fs, *op));
        assert!(seen.harmless > 0, "{name}: {seen:?}");
        assert_eq!((seen.failed, seen.succeeded), (0, 0), "{name}: {seen:?}");
    }
}
