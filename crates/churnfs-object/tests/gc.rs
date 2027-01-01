//! Plan step 2a: garbage collection of object volumes. Dead segments
//! are deleted after the generation window and the delay, also if their
//! owner is gone, orphans of killed commits disappear, old
//! manifests are trimmed without letting a stalled owner back in, and
//! snapshots keep their segments.
//!
//! Tests marked "on each store" also run against S3/RustFS when one is
//! reachable (see `common`).

mod common;
mod table_common;

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, CreateError, GcPolicy,
    MemObjectStore, ObjectVolume, VolumeKeys,
};
use common::on_each_store;
use table_common::Table;

const SIZE: u64 = 1 << 20;
const SEG: usize = 512 * 4096;

fn pattern(len: usize, salt: u8) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 ^ salt).collect()
}

fn segments(bucket: &dyn Bucket, root: &str, vol: &str) -> usize {
    let keys = VolumeKeys::new(root, vol).unwrap();
    bucket.list_after(&keys.seg_root(), None).unwrap().len()
}

fn manifests(bucket: &dyn Bucket, root: &str, vol: &str) -> usize {
    let keys = VolumeKeys::new(root, vol).unwrap();
    bucket.list_after(&keys.manifest_dir(), None).unwrap().len()
}

fn table(bucket: &dyn Bucket, root: &str, sink: &ObjectVolume) -> Table {
    let keys = VolumeKeys::new(root, "v").unwrap();
    Table::read(bucket, &keys, &sink.last_manifest())
}

/// No live segment is missing and nothing is unaccounted for.
fn assert_clean(bucket: Arc<dyn Bucket>, root: &str, vol: &str, sink: &ObjectVolume) {
    let keys = VolumeKeys::new(root, vol).unwrap();
    let a = churnfs_object::gc::audit_segments(&bucket, &keys, &sink.last_manifest()).unwrap();
    assert!(
        a.missing.is_empty(),
        "missing live segments {:?}",
        a.missing
    );
    assert!(
        a.unreferenced.is_empty(),
        "garbage left: {:?}",
        a.unreferenced
    );
}

/// Commit until GC has nothing left to do (idle commits included).
fn settle(fs: &mut Fs, sink: &ObjectVolume) {
    for _ in 0..12 {
        fs.commit().unwrap();
        sink.wait_gc();
    }
}

#[test]
fn dead_segments_are_deleted_on_each_store() {
    on_each_store("gc-dead", |bucket, root| {
        let (mut fs, sink) = create_volume(bucket(), root, "v", "n1", SIZE).unwrap();
        sink.set_gc_policy(GcPolicy::eager());
        let files: Vec<(u64, Vec<u8>)> = (0..3u8)
            .map(|i| {
                let ino = fs.create(ROOT_INO, &[b'f', b'0' + i], 0o644, 0, 0).unwrap();
                let data = pattern(SEG * 2 + 1000, i);
                fs.write(ino, 0, &data).unwrap();
                fs.commit().unwrap();
                (ino, data)
            })
            .collect();
        let before = segments(bucket().as_ref(), root, "v");
        assert!(before >= 6, "{before} segments");

        fs.unlink(ROOT_INO, b"f0").unwrap();
        fs.unlink(ROOT_INO, b"f1").unwrap();
        settle(&mut fs, &sink);
        let after = segments(bucket().as_ref(), root, "v");
        assert!(
            after + 4 <= before,
            "dead segments were not deleted: {before} -> {after}"
        );
        let now = table(bucket().as_ref(), root, &sink);
        assert_eq!(now.undeleted(bucket().as_ref()), [""; 0]);
        let (ino, data) = &files[2];
        assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
        fs.check().unwrap();
        assert_clean(bucket(), root, "v", &sink);
        drop(fs);

        let (fs, _) = open_volume(bucket(), root, "v", "n2").unwrap();
        assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
        fs.check().unwrap();
    });
}

/// With a long delay nothing is deleted, and an idle volume stops
/// committing once only the delay is left to wait for.
#[test]
fn gc_waits_for_the_delay() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", "v", "n1", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy {
        min_delay: Duration::from_secs(3600),
        ..GcPolicy::eager()
    });
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, &pattern(SEG * 3, 1)).unwrap();
    fs.commit().unwrap();
    let keys = VolumeKeys::new("r", "v").unwrap();
    let before = store.list_after(&keys.seg_root(), None).unwrap();
    fs.unlink(ROOT_INO, b"f").unwrap();
    settle(&mut fs, &sink);
    let after = store.list_after(&keys.seg_root(), None).unwrap();
    for k in &before {
        assert!(after.contains(k), "{k} deleted before the delay");
    }
    let dead = table(store.as_ref(), "r", &sink).dead();
    assert!(dead.len() >= 3, "{dead:?}");
    let gen = sink.last_manifest().generation;
    settle(&mut fs, &sink);
    assert_eq!(sink.last_manifest().generation, gen, "no idle commits");
}

/// A bucket whose deletes can be switched off (a crash before the
/// deletes ran, or a store refusing them).
struct NoDeletes {
    inner: Arc<dyn Bucket>,
    refuse: AtomicBool,
}

impl Bucket for NoDeletes {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.inner.put_create(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.inner.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.inner.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        if self.refuse.load(Ordering::SeqCst) {
            return Err(io::Error::other("deletes refused"));
        }
        self.inner.delete(key)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.inner.put(key, data)
    }
}

/// What may be deleted is in the committed table, and a new owner goes on
/// with it.
#[test]
fn garbage_survives_the_owner() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let flaky = Arc::new(NoDeletes {
        inner: store.clone(),
        refuse: AtomicBool::new(true),
    });
    let (mut fs, sink) = create_volume(flaky.clone(), "r", "v", "n1", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, &pattern(SEG * 3, 1)).unwrap();
    fs.commit().unwrap();
    fs.unlink(ROOT_INO, b"f").unwrap();
    settle(&mut fs, &sink);
    let garbage = table(store.as_ref(), "r", &sink).garbage();
    assert!(garbage.len() >= 3, "{garbage:?}");
    for k in &garbage {
        assert!(store.get(k).unwrap().is_some(), "{k} already gone");
    }
    drop(fs);

    let (mut fs, sink) = open_volume(store.clone(), "r", "v", "n2").unwrap();
    sink.set_gc_policy(GcPolicy {
        min_delay: Duration::from_secs(3600),
        ..GcPolicy::eager()
    });
    settle(&mut fs, &sink);
    // They are old enough, but this owner cannot know it.
    for k in &garbage {
        assert!(store.get(k).unwrap().is_some(), "{k} deleted too early");
    }
    sink.set_gc_policy(GcPolicy::eager());
    sink.collect();
    for k in &garbage {
        assert!(store.get(k).unwrap().is_none(), "{k} not deleted");
    }
    settle(&mut fs, &sink);
    let now = table(store.as_ref(), "r", &sink);
    assert_eq!(now.undeleted(store.as_ref()), [""; 0]);
    fs.check().unwrap();
}

/// Segments a killed owner uploaded but never committed are deleted by
/// the next owner after the delay; segments of a newer owner are not.
#[test]
fn orphans_of_a_killed_commit_on_each_store() {
    on_each_store("gc-orphan", |bucket, root| {
        let (mut fs, sink) = create_volume(bucket(), root, "v", "n1", SIZE).unwrap();
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        let data = pattern(SEG + 10, 3);
        fs.write(ino, 0, &data).unwrap();
        fs.commit().unwrap();
        let m = sink.last_manifest();
        drop(fs);

        // The killed owner's uploads past its last commit, and a key of
        // an owner newer than the next one.
        let keys = VolumeKeys::new(root, "v").unwrap();
        let first_free = m.next_block / m.segment_blocks as u64;
        let orphan_a = keys.segment(m.epoch, first_free);
        let orphan_b = keys.segment(m.epoch, first_free + 1);
        let newer = keys.segment(m.epoch + 9, first_free + 7);
        for k in [&orphan_a, &orphan_b, &newer] {
            bucket().put_create(k, vec![7; 4096]).unwrap();
        }

        let (fs, sink) = open_volume(bucket(), root, "v", "n2").unwrap();
        sink.set_gc_policy(GcPolicy {
            min_delay: Duration::from_secs(3600),
            ..GcPolicy::eager()
        });
        assert_eq!(sink.sweep_orphans().unwrap(), 0, "too early");
        sink.set_gc_policy(GcPolicy::eager());
        assert_eq!(sink.sweep_orphans().unwrap(), 2);
        assert!(bucket().get(&orphan_a).unwrap().is_none());
        assert!(bucket().get(&orphan_b).unwrap().is_none());
        assert!(bucket().get(&newer).unwrap().is_some(), "newer epoch kept");
        assert_eq!(fs.read(ino, 0, data.len()).unwrap(), data);
        fs.check().unwrap();
        bucket().delete(&newer).unwrap();
        assert_clean(bucket(), root, "v", &sink);
    });
}

/// Old manifests are trimmed behind the head; the volume still opens,
/// at every remaining generation.
#[test]
fn old_manifests_are_trimmed() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", "v", "n1", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    for i in 0..30u8 {
        fs.write(ino, 0, &[i; 100]).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
    }
    sink.trim_manifests().unwrap();
    let n = manifests(store.as_ref(), "r", "v");
    assert!(n <= 6, "{n} manifests left");
    let head = sink.last_manifest().generation;
    drop(fs);
    let (fs, _) = open_volume_read_only(store.clone(), "r", "v", Some(head - 2)).unwrap();
    fs.check().unwrap();
    let (fs, _) = open_volume(store.clone(), "r", "v", "n2").unwrap();
    assert_eq!(fs.read(ino, 0, 100).unwrap(), vec![29; 100]);
}

/// A stalled owner whose next generation was committed by its successor
/// and trimmed since can create that generation again; it must notice
/// that its previous one is gone and count itself fenced.
#[test]
fn stalled_owner_cannot_reuse_a_trimmed_generation() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut a, sink_a) = create_volume(store.clone(), "r", "v", "a", SIZE).unwrap();
    let ino = a.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    a.commit().unwrap();
    let a_gen = sink_a.last_manifest().generation;

    let (mut b, sink_b) = open_volume(store.clone(), "r", "v", "b").unwrap();
    sink_b.set_gc_policy(GcPolicy::eager());
    for i in 0..20u8 {
        b.write(ino, 0, &[i; 10]).unwrap();
        b.commit().unwrap();
        sink_b.wait_gc();
    }
    sink_b.trim_manifests().unwrap();
    let keys = VolumeKeys::new("r", "v").unwrap();
    assert!(store.get(&keys.manifest(a_gen + 1)).unwrap().is_none());

    // a resumes "after a long pause" (min age 0: every commit checks).
    sink_a.set_gc_policy(GcPolicy::eager());
    a.write(ino, 0, b"stale").unwrap();
    assert!(matches!(a.commit(), Err(FsError::Fenced)));
    drop((a, b));
    let (fs, m) = open_volume_read_only(store, "r", "v", None).unwrap();
    assert_eq!(m.owner, "b");
    assert_eq!(fs.read(ino, 0, 10).unwrap(), vec![19; 10]);
}

/// Blocks a snapshot still references keep their segments; deleting
/// the snapshot frees them.
#[test]
fn snapshots_keep_their_segments() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", "v", "n1", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let data = pattern(SEG * 3, 5);
    fs.write(ino, 0, &data).unwrap();
    fs.commit().unwrap();
    let snap = fs.snapshot_create(b"s").unwrap();
    fs.unlink(ROOT_INO, b"f").unwrap();
    settle(&mut fs, &sink);
    let with_snap = segments(store.as_ref(), "r", "v");
    assert_eq!(fs.snapshot_read(snap, ino, 0, data.len()).unwrap(), data);
    let now = table(store.as_ref(), "r", &sink);
    assert_eq!(now.undeleted(store.as_ref()), [""; 0]);

    fs.snapshot_delete(snap).unwrap();
    settle(&mut fs, &sink);
    let without = segments(store.as_ref(), "r", "v");
    assert!(
        without + 3 <= with_snap,
        "snapshot segments not freed: {with_snap} -> {without}"
    );
    assert_clean(store.clone(), "r", "v", &sink);
}
