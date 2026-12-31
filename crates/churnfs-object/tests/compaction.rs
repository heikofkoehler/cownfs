//! Plan step 2c: compaction of sparse segments. A segment with few live
//! blocks is rewritten as a smaller sparse copy, the manifest points at
//! the copy, the old object is retired and later deleted, block numbers
//! and trees stay as they were, a copy no commit names is cleaned up as
//! an orphan by the next owner, and a pinned reader keeps reading.

mod common;

use std::sync::{Arc, Mutex};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_object::{
    create_volume, open_replica, open_volume, Bucket, GcPolicy, MemObjectStore, ObjectVolume,
    VolumeKeys,
};
use common::on_each_store;

const SIZE: u64 = 1 << 20;
const SEG: usize = 512 * 4096;
const CHUNK: usize = 64 * 4096;

fn pattern(len: usize, salt: u8) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 ^ salt).collect()
}

fn settle(fs: &mut Fs, sink: &ObjectVolume) {
    for _ in 0..12 {
        fs.commit().unwrap();
        sink.wait_gc();
    }
}

fn compacting() -> GcPolicy {
    GcPolicy {
        compact_live_percent: 60,
        ..GcPolicy::eager()
    }
}

/// Files whose blocks interleave chunk by chunk, so deleting some of
/// them leaves every sealed segment partly live.
fn interleaved(fs: &mut Fs, names: &[&[u8]], len: usize) -> Vec<(u64, Vec<u8>)> {
    let files: Vec<(u64, Vec<u8>)> = names
        .iter()
        .enumerate()
        .map(|(i, n)| {
            let ino = fs.create(ROOT_INO, n, 0o644, 0, 0).unwrap();
            (ino, pattern(len, i as u8 + 1))
        })
        .collect();
    for off in (0..len).step_by(CHUNK) {
        for (ino, data) in &files {
            let end = (off + CHUNK).min(len);
            fs.write(*ino, off as u64, &data[off..end]).unwrap();
            fs.commit().unwrap();
        }
    }
    files
}

fn assert_clean(bucket: &dyn Bucket, root: &str, vol: &str, sink: &ObjectVolume) {
    let keys = VolumeKeys::new(root, vol).unwrap();
    let a = churnfs_object::gc::audit_segments(bucket, &keys, &sink.last_manifest()).unwrap();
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

fn object_len(bucket: &dyn Bucket, key: &str) -> usize {
    bucket.get(key).unwrap().expect(key).len()
}

#[test]
fn sparse_segments_are_compacted_on_each_store() {
    on_each_store("compact", |bucket, root| {
        let (mut fs, sink) = create_volume(bucket(), root, "v", "n1", SIZE).unwrap();
        sink.set_gc_policy(GcPolicy::eager());
        let files = interleaved(&mut fs, &[b"a", b"b"], SEG * 2);
        fs.unlink(ROOT_INO, b"a").unwrap();
        settle(&mut fs, &sink);

        sink.set_gc_policy(compacting());
        let n = sink.compact().unwrap();
        assert!(n >= 2, "{n} segments compacted");
        fs.commit().unwrap();
        let m = sink.last_manifest();
        assert_eq!(m.overrides.len(), n, "{:?}", m.overrides);
        assert_eq!(m.retired.len(), n, "{:?}", m.retired);
        for o in &m.overrides {
            let len = object_len(bucket().as_ref(), &o.key);
            assert!(len < SEG * 3 / 4, "{} is {len} bytes", o.key);
        }
        let (ino, data) = &files[1];
        assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
        fs.check().unwrap();

        // The old objects go after the window; the copies stay.
        settle(&mut fs, &sink);
        let m = sink.last_manifest();
        assert!(m.retired.is_empty(), "{:?}", m.retired);
        assert!(m.gc_intent.keys.is_empty(), "{:?}", m.gc_intent);
        assert_eq!(m.overrides.len(), n);
        assert_clean(bucket().as_ref(), root, "v", &sink);
        drop(fs);

        // A new owner reads through the overrides.
        let (fs, _) = open_volume(bucket(), root, "v", "n2").unwrap();
        assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
        fs.check().unwrap();
    });
}

/// A compacted segment that thins out again is compacted again; the
/// first copy is retired and deleted like any old object. Overwriting a
/// chunk (copy-on-write) kills its old blocks: every other chunk, then
/// every fourth, leaves each data segment half, then a quarter, live.
#[test]
fn compacted_segments_compact_again() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", "v", "n1", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let mut data = pattern(SEG * 4, 1);
    fs.write(ino, 0, &data).unwrap();
    fs.commit().unwrap();
    let mut overwrite = |fs: &mut Fs, pick: fn(usize) -> bool, salt: u8| {
        for (i, off) in (0..data.len()).step_by(CHUNK).enumerate() {
            if pick(i) {
                let new = pattern(CHUNK, salt ^ i as u8);
                data[off..off + CHUNK].copy_from_slice(&new);
                fs.write(ino, off as u64, &new).unwrap();
            }
        }
        fs.commit().unwrap();
    };
    overwrite(&mut fs, |i| i % 2 == 1, 0x40);
    settle(&mut fs, &sink);
    sink.set_gc_policy(compacting());
    assert!(sink.compact().unwrap() >= 4);
    fs.commit().unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let first = sink.last_manifest().overrides;

    // Chunks 0, 4, 8, ...: half of what each copy holds.
    overwrite(&mut fs, |i| i % 4 == 0, 0x80);
    settle(&mut fs, &sink);
    sink.set_gc_policy(compacting());
    assert!(sink.compact().unwrap() > 0);
    fs.commit().unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let second = sink.last_manifest().overrides;
    let moved: Vec<_> = first
        .iter()
        .filter(|o| second.iter().any(|p| p.segno == o.segno && p.key != o.key))
        .collect();
    assert!(!moved.is_empty(), "{first:?} -> {second:?}");
    for o in &moved {
        let new = second.iter().find(|p| p.segno == o.segno).unwrap();
        assert!(object_len(store.as_ref(), &new.key) < object_len(store.as_ref(), &o.key));
    }

    settle(&mut fs, &sink);
    for o in &moved {
        assert_eq!(store.get(&o.key).unwrap(), None, "{} not deleted", o.key);
    }
    let data = data.clone();
    assert_eq!(fs.read(ino, 0, data.len()).unwrap(), data);
    fs.check().unwrap();
    assert_clean(store.as_ref(), "r", "v", &sink);
    drop(fs);
    let (fs, _) = open_volume(store, "r", "v", "n2").unwrap();
    assert_eq!(fs.read(ino, 0, data.len()).unwrap(), data);
    fs.check().unwrap();
}

/// The owner dies between writing a copy and committing it: the next
/// owner's orphan sweep deletes the copy and keeps the original.
#[test]
fn uncommitted_copy_is_an_orphan_on_each_store() {
    on_each_store("compact-orphan", |bucket, root| {
        let (mut fs, sink) = create_volume(bucket(), root, "v", "n1", SIZE).unwrap();
        sink.set_gc_policy(GcPolicy::eager());
        let files = interleaved(&mut fs, &[b"a", b"b"], SEG * 2);
        fs.unlink(ROOT_INO, b"a").unwrap();
        settle(&mut fs, &sink);
        sink.set_gc_policy(compacting());
        assert!(sink.compact().unwrap() > 0);
        // Housekeeping after the create commit may have compacted a segment
        // before the policy above turned that off. A copy the last manifest
        // names is committed, not an orphan.
        let committed = sink.last_manifest().overrides;
        let keys = VolumeKeys::new(root, "v").unwrap();
        let copies: Vec<String> = bucket()
            .list_after(&keys.copy_root(), None)
            .unwrap()
            .into_iter()
            .filter(|k| committed.iter().all(|o| o.key != *k))
            .collect();
        assert!(!copies.is_empty());
        drop(fs);
        drop(sink);

        let (fs, sink) = open_volume(bucket(), root, "v", "n2").unwrap();
        sink.set_gc_policy(GcPolicy::eager());
        assert_eq!(sink.last_manifest().overrides, committed);
        assert!(sink.sweep_orphans().unwrap() >= copies.len() as u64);
        for k in &copies {
            assert_eq!(bucket().get(k).unwrap(), None, "{k} left behind");
        }
        let (ino, data) = &files[1];
        assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
        fs.check().unwrap();
        assert_clean(bucket().as_ref(), root, "v", &sink);
    });
}

/// A replica pinned before the compaction keeps reading the old
/// objects, and reads the copies once it moves on.
#[test]
fn pinned_replica_reads_across_a_compaction() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", "v", "owner", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let files = interleaved(&mut fs, &[b"a", b"b"], SEG * 2);
    fs.unlink(ROOT_INO, b"a").unwrap();
    settle(&mut fs, &sink);

    let (rfs, replica) = open_replica(store.clone(), "r", "v", "replica-1").unwrap();
    let rfs = Arc::new(Mutex::new(rfs));
    sink.set_gc_policy(compacting());
    assert!(sink.compact().unwrap() > 0);
    settle(&mut fs, &sink);
    assert!(
        !sink.last_manifest().retired.is_empty(),
        "the pin holds the old objects"
    );
    let (ino, data) = &files[1];
    assert_eq!(
        &rfs.lock().unwrap().read(*ino, 0, data.len()).unwrap(),
        data
    );

    let target = Arc::clone(&rfs);
    replica
        .refresh(move |new| *target.lock().unwrap() = new)
        .unwrap();
    // As the next housekeeping pass does.
    sink.look_at_pins().unwrap();
    settle(&mut fs, &sink);
    assert!(sink.last_manifest().retired.is_empty());
    assert_eq!(
        &rfs.lock().unwrap().read(*ino, 0, data.len()).unwrap(),
        data
    );
    assert_clean(store.as_ref(), "r", "v", &sink);
}

/// A compaction that read the manifest just before a commit applied the
/// same copy queues it again; the next commit must drop the duplicate
/// without deleting the copy the manifest now names. (The GC thread and
/// post-commit housekeeping used to compact at once and hit this.)
#[test]
fn a_copy_queued_twice_is_not_deleted() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", "v", "n1", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let files = interleaved(&mut fs, &[b"a", b"b"], SEG * 2);
    fs.unlink(ROOT_INO, b"a").unwrap();
    settle(&mut fs, &sink);

    sink.set_gc_policy(compacting());
    let stale = sink.last_manifest().generation;
    let n = sink.compact().unwrap();
    assert!(n >= 1, "{n} segments compacted");
    fs.commit().unwrap();
    let applied = sink.last_manifest().overrides;
    assert_eq!(applied.len(), n);
    // The same copies again, from the generation before they applied.
    assert_eq!(sink.compact_as_of(stale).unwrap(), n);
    sink.set_gc_policy(GcPolicy::eager());
    settle(&mut fs, &sink);
    assert_eq!(sink.last_manifest().overrides, applied);
    for o in &applied {
        assert!(store.get(&o.key).unwrap().is_some(), "{} deleted", o.key);
    }
    assert_clean(store.as_ref(), "r", "v", &sink);
    drop(fs);
    let (fs, _) = open_volume(store.clone(), "r", "v", "n2").unwrap();
    let (ino, data) = &files[1];
    assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
    fs.check().unwrap();
}
