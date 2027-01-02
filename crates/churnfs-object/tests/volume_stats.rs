//! The numbers of a volume for the metrics: they count failed commits and
//! failed garbage collection, and are there while the store hangs.

mod ownership_common;

use std::sync::{mpsc, Arc};
use std::time::Duration;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_object::keys::test_id;
use churnfs_object::{
    create_volume, gc, open_volume, Bucket, BucketOp, Fault, FaultBucket, GcPolicy, MemObjectStore,
    ObjectVolume, VolumeKeys,
};
use ownership_common::{Gate, HOUR};

fn change(fs: &mut Fs, name: &str) -> Result<(), churnfs_core::engine::FsError> {
    fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0)?;
    fs.commit()
}

fn errors(v: &ObjectVolume, step: &str) -> u64 {
    v.stats().gc_errors[gc::STEPS.iter().position(|s| *s == step).unwrap()]
}

#[test]
fn failed_garbage_collection_is_counted() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _) = create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap();
    change(&mut fs, "a").unwrap();
    drop(fs);
    // What the first owner left behind.
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let orphan = keys.segment(1, 0x999);
    store.put_create(&orphan, vec![7; 100]).unwrap();

    let net = Arc::new(FaultBucket::new(store.clone()));
    let (mut fs, v) = open_volume(net.clone(), "r", test_id("v"), "n2").unwrap();
    v.set_gc_policy(GcPolicy::eager());
    let before = v.stats();
    assert_eq!((before.commits, before.gc_runs), (0, 0));
    assert_eq!(before.gc_errors, [0; 5]);

    // The search for orphans fails, the commit does not.
    net.fail_nth(BucketOp::List, "/seg/", 1, Fault::Before);
    change(&mut fs, "b").unwrap();
    v.wait_gc();
    let s = v.stats();
    assert_eq!(errors(&v, "orphans"), 1);
    assert_eq!((s.commits, s.commit_errors, s.gc_runs), (1, 0, 1));
    assert!(store.get(&orphan).unwrap().is_some());

    // The next pass does it.
    change(&mut fs, "c").unwrap();
    v.wait_gc();
    assert_eq!(errors(&v, "orphans"), 1);
    assert_eq!(v.stats().gc_runs, 2);
    assert!(store.get(&orphan).unwrap().is_none());

    // An object that is not deleted stays on the list. No more passes, which would
    // repeat it.
    v.set_gc_policy(GcPolicy {
        orphan_scan_interval: HOUR,
        ..GcPolicy::eager()
    });
    net.fail_nth(BucketOp::DeleteMany, "/page/", 1, Fault::Before);
    for i in 0.. {
        assert!(i < 50, "nothing was deleted");
        change(&mut fs, &format!("d{i}")).unwrap();
        v.wait_gc();
        if errors(&v, "delete") > 0 {
            break;
        }
    }
    assert_eq!((errors(&v, "delete"), v.stats().commit_errors), (1, 0));
    assert!(v.stats().deletes_pending > 0);
    for _ in 0..12 {
        fs.commit().unwrap();
        v.wait_gc();
    }
    let s = v.stats();
    assert_eq!(
        (s.deletes_pending, s.dead_segments, s.table_changes),
        (0, 0, 0)
    );
    assert_eq!(errors(&v, "delete"), 1);
    fs.check().unwrap();
}

/// A commit can fail at the upload of the data or at the manifest.
#[test]
fn failed_commits_are_counted() {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, v) = create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap();
    v.set_gc_policy(GcPolicy {
        orphan_scan_interval: HOUR,
        ..v.gc_policy()
    });
    v.wait_gc();
    let counts = |v: &ObjectVolume| (v.stats().commits, v.stats().commit_errors);
    assert_eq!(counts(&v), (1, 0));
    // Both the create and the look for a lost reply fail.
    net.fail_nth(BucketOp::PutCreate, "/seg/", 1, Fault::Before);
    assert!(change(&mut fs, "a").is_err());
    assert_eq!(counts(&v), (1, 1));
    assert!(v.stats().uploads_pending > 0 && v.stats().buffered_bytes > 0);
    net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::Before);
    assert!(fs.commit().is_err());
    assert_eq!(counts(&v), (1, 2));
    assert_eq!(v.stats().uploads_pending, 0);
    fs.commit().unwrap();
    assert_eq!(counts(&v), (2, 2));
}

/// While a manifest is on its way for as long as it takes.
#[test]
fn the_numbers_do_not_wait_for_the_store() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let gate = Gate::new(store.clone());
    let (mut fs, v) = create_volume(gate.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap();
    change(&mut fs, "a").unwrap();
    v.wait_gc();
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let size = |gen| store.get(&keys.manifest(gen)).unwrap().unwrap().len() as u64;
    let before = v.stats();
    assert_eq!(before.manifest_bytes, size(before.generation));
    assert!(before.serving && before.since_confirmed.is_none());

    gate.hold(|op, key| op == BucketOp::PutCreate && key.contains("/manifest/"));
    std::thread::scope(|s| {
        s.spawn(|| change(&mut fs, "b").unwrap());
        let put = gate.next(Duration::from_secs(20)).expect("a manifest");
        let (tx, rx) = mpsc::channel();
        let v = Arc::clone(&v);
        std::thread::spawn(move || tx.send(v.stats()));
        let during = rx.recv_timeout(Duration::from_secs(10));
        gate.pass(&put);
        gate.open();
        let during = during.expect("the numbers waited for the store");
        assert_eq!(during.generation, before.generation);
        assert_eq!(during.commits, before.commits);
    });
    v.wait_gc();
    let after = v.stats();
    assert_eq!(after.generation, before.generation + 1);
    assert_eq!(after.commits, before.commits + 1);
    assert_eq!(after.manifest_bytes, size(after.generation));

    // With a bound on stale reads, the age counts from the start until the
    // first round.
    v.set_stale_bound(Some(HOUR));
    let s = v.stats();
    assert!(!s.serving && s.since_confirmed.is_some_and(|d| d < HOUR));
}
