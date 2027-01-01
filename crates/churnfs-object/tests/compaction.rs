//! Plan step 2c: compaction of sparse segments. A segment with few live
//! blocks is rewritten as a smaller sparse copy, the segment table points at
//! the copy, the old object is retired and later deleted, block numbers
//! and trees stay as they were, a copy no commit names is cleaned up as
//! an orphan by the next owner, and a pinned reader keeps reading.

mod common;
mod table_common;

use std::sync::{Arc, Mutex};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_object::{
    create_volume, open_replica, open_volume, Bucket, GcPolicy, MemObjectStore, ObjectVolume,
    VolumeKeys,
};
use common::on_each_store;
use table_common::Table;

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
        }
        fs.commit().unwrap();
    }
    files
}

fn table(bucket: &dyn Bucket, root: &str, sink: &ObjectVolume) -> Table {
    let keys = VolumeKeys::new(root, "v").unwrap();
    Table::read(bucket, &keys, &sink.last_manifest())
}

/// The segments that are in a copy, with its key.
fn copies(bucket: &dyn Bucket, root: &str, sink: &ObjectVolume) -> Vec<(u64, String)> {
    table(bucket, root, sink).copies()
}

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
        let now = table(bucket().as_ref(), root, &sink);
        assert_eq!(now.copies().len(), n, "{:?}", now.copies());
        assert_eq!(now.old_places().len(), n, "{:?}", now.old_places());
        for (_, key) in now.copies() {
            let len = object_len(bucket().as_ref(), &key);
            assert!(len < SEG * 3 / 4, "{key} is {len} bytes");
        }
        let (ino, data) = &files[1];
        assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
        fs.check().unwrap();

        // The old objects go after the window; the copies stay.
        settle(&mut fs, &sink);
        let now = table(bucket().as_ref(), root, &sink);
        assert_eq!(now.undeleted(bucket().as_ref()), [""; 0]);
        assert_eq!(now.copies().len(), n);
        assert_clean(bucket(), root, "v", &sink);
        drop(fs);

        // A new owner reads the copies.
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
    let first = copies(store.as_ref(), "r", &sink);

    // Chunks 0, 4, 8, ...: half of what each copy holds.
    overwrite(&mut fs, |i| i % 4 == 0, 0x80);
    settle(&mut fs, &sink);
    sink.set_gc_policy(compacting());
    assert!(sink.compact().unwrap() > 0);
    fs.commit().unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let second = copies(store.as_ref(), "r", &sink);
    let mut moved = Vec::new();
    for (segno, old) in &first {
        let new = second.iter().find(|(s, new)| s == segno && new != old);
        if let Some((_, new)) = new {
            assert!(object_len(store.as_ref(), new) < object_len(store.as_ref(), old));
            moved.push(old);
        }
    }
    assert!(!moved.is_empty(), "{first:?} -> {second:?}");

    settle(&mut fs, &sink);
    for key in &moved {
        assert_eq!(store.get(key).unwrap(), None, "{key} not deleted");
    }
    let data = data.clone();
    assert_eq!(fs.read(ino, 0, data.len()).unwrap(), data);
    fs.check().unwrap();
    assert_clean(store.clone(), "r", "v", &sink);
    drop(fs);
    let (fs, _) = open_volume(store, "r", "v", "n2").unwrap();
    assert_eq!(fs.read(ino, 0, data.len()).unwrap(), data);
    fs.check().unwrap();
}

/// The owner dies between writing a copy and committing it: the next
/// owner's orphan sweep finds the copy, its commits delete it, and the
/// original stays.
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
        let committed = copies(bucket().as_ref(), root, &sink);
        let keys = VolumeKeys::new(root, "v").unwrap();
        let lost: Vec<String> = bucket()
            .list_after(&keys.copy_root(), None)
            .unwrap()
            .into_iter()
            .filter(|k| committed.iter().all(|(_, c)| c != k))
            .collect();
        assert!(!lost.is_empty());
        drop(fs);
        drop(sink);

        let (mut fs, sink) = open_volume(bucket(), root, "v", "n2").unwrap();
        sink.set_gc_policy(GcPolicy::eager());
        assert_eq!(copies(bucket().as_ref(), root, &sink), committed);
        assert!(sink.sweep_orphans().unwrap() >= lost.len() as u64);
        settle(&mut fs, &sink);
        for k in &lost {
            assert_eq!(bucket().get(k).unwrap(), None, "{k} left behind");
        }
        let (ino, data) = &files[1];
        assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
        fs.check().unwrap();
        assert_clean(bucket(), root, "v", &sink);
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
    let old = table(store.as_ref(), "r", &sink).old_places();
    assert!(!old.is_empty(), "the pin holds the old objects");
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
    let now = table(store.as_ref(), "r", &sink);
    assert_eq!(now.undeleted(store.as_ref()), [""; 0]);
    assert_eq!(
        &rfs.lock().unwrap().read(*ino, 0, data.len()).unwrap(),
        data
    );
    assert_clean(store.clone(), "r", "v", &sink);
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
    let applied = copies(store.as_ref(), "r", &sink);
    assert_eq!(applied.len(), n);
    // The same copies again, from the generation before they applied.
    assert_eq!(sink.compact_as_of(stale).unwrap(), n);
    sink.set_gc_policy(GcPolicy::eager());
    settle(&mut fs, &sink);
    assert_eq!(copies(store.as_ref(), "r", &sink), applied);
    for (_, key) in &applied {
        assert!(store.get(key).unwrap().is_some(), "{key} deleted");
    }
    assert_clean(store.clone(), "r", "v", &sink);
    drop(fs);
    let (fs, _) = open_volume(store.clone(), "r", "v", "n2").unwrap();
    let (ino, data) = &files[1];
    assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
    fs.check().unwrap();
}
