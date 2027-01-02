//! Tree nodes and file data are in separate segments: a walk over the trees of
//! a volume reads little else, and a commit makes no more objects than if they
//! were in one.

mod common;

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_object::gc::{audit_segments, STEPS};
use churnfs_object::keys::test_id;
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, BucketOp, CreateError, ETag, Fault,
    FaultBucket, GcPolicy, MemObjectStore, ObjectVolume, VolumeKeys,
};
use common::live_map::assert_live_map;

const B: usize = 4096;
const MB: usize = 1 << 20;

/// Counts requests for segments, in whatever object, and their bytes.
#[derive(Default)]
struct Count {
    inner: MemObjectStore,
    read: Mutex<(u64, u64)>,
    created: Mutex<(u64, u64)>,
}

fn has_segments(key: &str) -> bool {
    ["/seg/", "/pack/", "/cpack/"]
        .iter()
        .any(|d| key.contains(d))
}

impl Count {
    fn note(n: &Mutex<(u64, u64)>, key: &str, bytes: usize) {
        if has_segments(key) {
            let mut n = n.lock().unwrap();
            *n = (n.0 + 1, n.1 + bytes as u64);
        }
    }
}

fn take(n: &Mutex<(u64, u64)>) -> (u64, u64) {
    std::mem::take(&mut n.lock().unwrap())
}

impl Bucket for Count {
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        Self::note(&self.created, key, data.len());
        self.inner.put_create_etag(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let r = self.inner.get(key)?;
        Self::note(&self.read, key, r.as_ref().map_or(0, |d| d.len()));
        Ok(r)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        let r = self.inner.get_range(key, start, len)?;
        Self::note(&self.read, key, r.as_ref().map_or(0, |d| d.len()));
        Ok(r)
    }
    churnfs_object::pass_on!(
        inner: list_after delete head get_if_changed put_etag list_meta put_if_match
    );
}

/// A new volume that does nothing by itself.
fn volume(store: Arc<dyn Bucket>) -> (Fs, Arc<ObjectVolume>) {
    let (fs, v) = create_volume(store, "r", test_id("v"), "n", 1 << 24).unwrap();
    v.wait_gc();
    v.set_gc_policy(GcPolicy {
        orphan_scan_interval: Duration::from_secs(3600),
        ..GcPolicy::eager()
    });
    (fs, v)
}

fn write(fs: &mut Fs, name: &str, at: usize, data: &[u8]) {
    let ino = match fs.lookup(ROOT_INO, name.as_bytes()).unwrap() {
        Some((ino, _)) => ino,
        None => fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap(),
    };
    fs.write(ino, at as u64, data).unwrap();
}

/// What a check of all trees reads in a volume that is not in any cache, in
/// requests and in parts of 100 of the bytes of the volume.
fn walk(files: usize, blocks: usize, per_commit: usize) -> (u64, u64) {
    let store = Arc::new(Count::default());
    let (mut fs, v) = volume(store.clone());
    take(&store.created);
    let mut written = 0;
    for i in 0..files {
        for (n, part) in vec![i as u8; blocks * B].chunks(MB).enumerate() {
            write(&mut fs, &format!("file-{i}"), n * MB, part);
            written += part.len() / B;
            if written >= per_commit {
                fs.commit().unwrap();
                written = 0;
            }
        }
    }
    fs.commit().unwrap();
    drop((fs, v));
    let (objects, all) = take(&store.created);
    let (fs, _) = open_volume_read_only(store.clone(), "r", test_id("v"), None).unwrap();
    take(&store.read);
    fs.check().unwrap();
    let (gets, bytes) = take(&store.read);
    println!("{files} x {blocks} blocks: {objects} objects, {all} bytes; {gets} GETs, {bytes}");
    (gets, bytes * 100 / all)
}

#[test]
fn a_walk_reads_no_data_of_large_files() {
    let commits = 2 * 32 / 8;
    let (gets, part) = walk(2, 32 * MB / B, 8 * MB / B);
    assert!(part < 10, "{part}% of all bytes");
    assert!(gets <= 2 * commits + 2, "{gets} requests");
}

#[test]
fn a_walk_reads_little_data_of_small_files() {
    let (_, part) = walk(2000, 2, 1000);
    assert!(part < 25, "{part}% of all bytes");
    let (_, part) = walk(200, 100, 100);
    assert!(part < 20, "{part}% of all bytes");
}

/// As many as the blocks that it gives out fill segments.
#[test]
fn a_commit_makes_as_few_objects_as_with_one_segment() {
    let store = Arc::new(Count::default());
    let (mut fs, v) = volume(store.clone());
    for (i, blocks) in [1, 8, 9, 64, 100, 400, 500, 504, 512, 513, 1000, 1500]
        .into_iter()
        .enumerate()
    {
        write(&mut fs, &format!("f{i}"), 0, &vec![1; blocks * B]);
        take(&store.created);
        fs.commit().unwrap();
        let (generation, delta) = fs.volume_space().unwrap().changes().0.unwrap();
        assert_eq!(generation, v.last_manifest().generation);
        let given: u64 = delta.added.iter().map(|a| a.held as u64).sum();
        assert!(given > blocks as u64);
        let (objects, _) = take(&store.created);
        assert_eq!(objects, given.div_ceil(512), "{blocks} blocks of data");
    }
}

/// The smallest commits have one segment each, in an object of its own.
#[test]
fn a_tiny_commit_makes_one_segment() {
    const COMMITS: u64 = 1000;
    let store = Arc::new(Count::default());
    let (mut fs, v) = volume(store.clone());
    take(&store.created);
    let before = v.last_manifest().next_block;
    for i in 0..COMMITS {
        write(&mut fs, &format!("f{i}"), 0, &[i as u8; B]);
        fs.commit().unwrap();
    }
    v.wait_gc();
    assert_eq!(take(&store.created).0, COMMITS);
    let m = v.last_manifest();
    assert_eq!(m.next_block - before, COMMITS * 512);
    assert_eq!(m.table.packs(), 0);
}

fn assert_clean(store: &Arc<dyn Bucket>) {
    assert_live_map(store.clone(), "r", "v");
    let (_, m) = open_volume_read_only(store.clone(), "r", test_id("v"), None).unwrap();
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let a = audit_segments(store, &keys, &m).unwrap();
    assert_eq!((a.missing, a.unreferenced), (vec![], vec![]));
    assert_eq!(a.wrong_packs, [""; 0]);
}

/// Segments that the table has and whose object is not there.
fn without_object(store: &dyn Bucket, v: &ObjectVolume) -> Vec<u64> {
    let (m, keys) = (
        v.last_manifest(),
        VolumeKeys::new("r", test_id("v")).unwrap(),
    );
    let mut found = Vec::new();
    for segno in 0..m.next_block / 512 {
        let e = m.table.get(v.device().as_ref(), segno).unwrap();
        if let Some(e) = e.filter(|e| e.dead.is_none() && !e.live.is_none()) {
            let key = keys.location(segno, &e.at);
            if store.head(&key).unwrap().is_none() {
                found.push(segno);
            }
        }
    }
    found
}

/// Nodes and data that one commit gives out and frees are never written. A whole
/// segment of them has no object, and that is no damage.
#[test]
fn a_segment_that_nobody_wrote_is_not_missing() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, v) = volume(store.clone());
    write(&mut fs, "kept", 0, &[1; 20 * B]);
    fs.commit().unwrap();
    let name = |i| format!("f{i}");
    // Enough that segments in the middle have nothing that stays.
    const FILES: usize = 20_000;
    (0..FILES).for_each(|i| write(&mut fs, &name(i), 0, &[2; B]));
    (0..FILES).for_each(|i| fs.unlink(ROOT_INO, name(i).as_bytes()).unwrap());
    fs.commit().unwrap();
    v.wait_gc();
    let unwritten = without_object(store.as_ref(), &v);
    assert!(!unwritten.is_empty());
    assert_clean(&store);

    // One that is needed is still reported, and it alone.
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let (ino, _) = fs.lookup(ROOT_INO, b"kept").unwrap().unwrap();
    let m = v.last_manifest();
    let block = *fs.debug_extent_blocks(ino).unwrap().last().unwrap();
    let e = m.table.get(v.device().as_ref(), block / 512).unwrap();
    let key = keys.location(block / 512, &e.unwrap().at);
    let object = store.get(&key).unwrap().unwrap();
    store.delete(&key).unwrap();
    let a = audit_segments(&store, &keys, &m).unwrap();
    assert!(a.missing.contains(&(block / 512)), "{:?}", a.missing);
    assert!(unwritten.iter().all(|s| !a.missing.contains(s)));
    store.put(&key, object).unwrap();

    // They go like all others.
    for _ in 0..4 {
        fs.mark_txg_dirty();
        fs.commit().unwrap();
        v.wait_gc();
        assert_clean(&store);
    }
    assert!(without_object(store.as_ref(), &v).is_empty());
}

/// Nor is it for the compaction, which would like to move a short one.
#[test]
fn the_compaction_does_not_miss_a_segment_that_nobody_wrote() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, v) = volume(store.clone());
    write(&mut fs, "kept", 0, &[1; B]);
    fs.commit().unwrap();
    // Nodes that are new, in a segment without the others.
    write(&mut fs, "other", 0, &[]);
    fs.debug_close_segment();
    let name = |i| format!("f{i}");
    (0..500).for_each(|i| write(&mut fs, &name(i), 0, &[]));
    fs.debug_close_segment();
    (0..500).for_each(|i| fs.unlink(ROOT_INO, name(i).as_bytes()).unwrap());
    fs.commit().unwrap();
    v.wait_gc();
    assert!(!without_object(store.as_ref(), &v).is_empty());
    assert_clean(&store);
    v.set_gc_policy(GcPolicy {
        compact_live_percent: 50,
        merge_objects: 2,
        ..GcPolicy::eager()
    });
    v.compact().unwrap();
    let step = STEPS.iter().position(|s| *s == "compact").unwrap();
    assert_eq!(v.stats().gc_errors[step], 0);
}

/// A snapshot between two writes of one commit closes both segments. The next
/// owner finds the right blocks on both sides of it, or nothing of it if the
/// manifest did not arrive.
#[test]
fn a_snapshot_inside_a_commit() {
    for crash in [false, true] {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let net = Arc::new(FaultBucket::new(store.clone()));
        let (mut fs, v) = volume(net.clone());
        write(&mut fs, "f", 0, &[1; 600 * B]);
        fs.commit().unwrap();
        // Half of it before the snapshot, and more than that after it.
        write(&mut fs, "f", 0, &[2; 300 * B]);
        fs.snapshot_create(b"s").unwrap();
        write(&mut fs, "f", 200 * B, &[3; 300 * B]);
        write(&mut fs, "g", 0, &[4; 2 * B]);
        if crash {
            net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::Before);
            net.fail_nth(BucketOp::Get, "/manifest/", 1, Fault::Before);
            fs.commit().unwrap_err();
        } else {
            fs.commit().unwrap();
        }
        drop((fs, v));
        net.heal();

        let (mut fs, v) = open_volume(net.clone(), "r", test_id("v"), "n2").unwrap();
        v.wait_gc();
        v.set_gc_policy(GcPolicy::eager());
        assert_live_map(store.clone(), "r", "v");
        let (ino, _) = fs.lookup(ROOT_INO, b"f").unwrap().unwrap();
        let file = |parts: &[(u8, usize)]| -> Vec<u8> {
            let parts = parts.iter().map(|(salt, blocks)| vec![*salt; blocks * B]);
            parts.collect::<Vec<_>>().concat()
        };
        let snaps = fs.snapshot_list().unwrap();
        let now = match crash {
            true => file(&[(1, 600)]),
            false => file(&[(2, 200), (3, 300), (1, 100)]),
        };
        assert_eq!(snaps.len(), usize::from(!crash));
        assert!(fs.read(ino, 0, 601 * B).unwrap() == now);
        for (id, _) in snaps {
            let old = fs.snapshot_read(id, ino, 0, 601 * B).unwrap();
            assert!(old == file(&[(2, 300), (1, 300)]));
            fs.snapshot_delete(id).unwrap();
        }
        while fs.snapshot_work().unwrap() {
            fs.commit().unwrap();
        }
        for _ in 0..12 {
            fs.commit().unwrap();
            v.wait_gc();
        }
        v.sweep_orphans().unwrap();
        assert!(fs.read(ino, 0, 601 * B).unwrap() == now);
        fs.check().unwrap();
        assert_clean(&store);
    }
}
