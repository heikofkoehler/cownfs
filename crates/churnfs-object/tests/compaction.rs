//! Compaction of sparse segments (item 5.5). The live blocks of segments with
//! few of them go into a pack, the segment table points at it, the old objects
//! are deleted later, block numbers and trees stay as they were, a pack that no
//! commit names is cleaned up by the next owner, and a pinned reader keeps
//! reading.

mod common;
mod table_common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_object::gc::STEPS;
use churnfs_object::keys::test_id;
use churnfs_object::segment::{encode_index, encode_segment};
use churnfs_object::segtable::{Location, ObjectName};
use churnfs_object::{
    create_volume, open_replica, open_volume, open_volume_read_only, Bucket, BucketOp, Fault,
    FaultBucket, GcPolicy, MemObjectStore, ObjectVolume, VolumeKeys,
};
use common::live_map::assert_live_map;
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
    let keys = VolumeKeys::new(root, test_id("v")).unwrap();
    Table::read(bucket, &keys, &sink.last_manifest())
}

/// The segments that were moved, with the key of their pack and their bytes.
fn moved(bucket: &dyn Bucket, root: &str, sink: &ObjectVolume) -> Vec<(u64, String, u32)> {
    table(bucket, root, sink).moved()
}

/// Compare the table with the trees, and compact.
fn compact(bucket: Arc<dyn Bucket>, root: &str, sink: &ObjectVolume) -> usize {
    assert_live_map(bucket, root, "v");
    sink.compact().unwrap()
}

fn assert_clean(bucket: Arc<dyn Bucket>, root: &str, vol: &str, sink: &ObjectVolume) {
    let keys = VolumeKeys::new(root, test_id(vol)).unwrap();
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

#[test]
fn sparse_segments_are_compacted_on_each_store() {
    on_each_store("compact", |bucket, root| {
        let (mut fs, sink) = create_volume(bucket(), root, test_id("v"), "n1", SIZE).unwrap();
        sink.set_gc_policy(GcPolicy::eager());
        let files = interleaved(&mut fs, &[b"a", b"b"], SEG * 2);
        fs.unlink(ROOT_INO, b"a").unwrap();
        settle(&mut fs, &sink);

        sink.set_gc_policy(compacting());
        let n = compact(bucket(), root, &sink);
        assert!(n >= 2, "{n} segments compacted");
        fs.commit().unwrap();
        let now = table(bucket().as_ref(), root, &sink);
        assert_eq!(now.moved().len(), n, "{:?}", now.moved());
        let mut sum = 0;
        for (segno, key, len) in now.moved() {
            assert_eq!(key, now.moved()[0].1, "all are in one pack");
            assert!((len as usize) < SEG * 3 / 4, "{segno} has {len} bytes");
            sum += len as usize;
        }
        let pack = bucket().get(&now.moved()[0].1).unwrap().unwrap();
        // And the index.
        assert_eq!(pack.len(), sum + 12 * n + 32);
        let (ino, data) = &files[1];
        assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
        fs.check().unwrap();

        // The old objects go after the window; the pack stays.
        settle(&mut fs, &sink);
        let now = table(bucket().as_ref(), root, &sink);
        assert_eq!(now.undeleted(bucket().as_ref()), [""; 0]);
        assert_eq!(now.moved().len(), n);
        assert_clean(bucket(), root, "v", &sink);
        drop(fs);

        // A new owner reads the pack.
        let (fs, _) = open_volume(bucket(), root, test_id("v"), "n2").unwrap();
        assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
        fs.check().unwrap();
    });
}

/// A moved segment that thins out again is moved again, and the first pack is
/// deleted when nothing is left in it. Overwriting a
/// chunk (copy-on-write) kills its old blocks: every other chunk, then
/// every fourth, leaves each data segment half, then a quarter, live.
#[test]
fn compacted_segments_compact_again() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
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
    assert!(compact(store.clone(), "r", &sink) >= 4);
    fs.commit().unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let first = moved(store.as_ref(), "r", &sink);

    // Chunks 0, 4, 8, ...: half of what is left of each.
    overwrite(&mut fs, |i| i % 4 == 0, 0x80);
    settle(&mut fs, &sink);
    sink.set_gc_policy(compacting());
    assert!(compact(store.clone(), "r", &sink) >= 4);
    fs.commit().unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let second = moved(store.as_ref(), "r", &sink);
    let now = |segno| second.iter().find(|s| s.0 == segno).unwrap();
    let (left, went): (Vec<_>, Vec<_>) = first.iter().partition(|s| now(s.0) == *s);
    assert!(went.len() >= 4, "{first:?} -> {second:?}");
    for (segno, _, len) in went {
        assert!(now(*segno).2 < *len, "{first:?} -> {second:?}");
    }

    // The pack is almost empty then. The next pass takes the rest.
    settle(&mut fs, &sink);
    let old = &first[0].1;
    assert!(!left.is_empty() && store.get(old).unwrap().is_some());
    sink.set_gc_policy(compacting());
    assert_eq!(compact(store.clone(), "r", &sink), left.len());
    settle(&mut fs, &sink);
    assert_eq!(store.get(old).unwrap(), None, "{old} not deleted");
    let data = data.clone();
    assert_eq!(fs.read(ino, 0, data.len()).unwrap(), data);
    fs.check().unwrap();
    assert_clean(store.clone(), "r", "v", &sink);
    drop(fs);
    let (fs, _) = open_volume(store, "r", test_id("v"), "n2").unwrap();
    assert_eq!(fs.read(ino, 0, data.len()).unwrap(), data);
    fs.check().unwrap();
}

/// The owner dies between the upload of a pack and the commit: the next
/// owner's search finds the pack, its commits delete it, and the originals
/// stay.
#[test]
fn uncommitted_pack_is_an_orphan_on_each_store() {
    on_each_store("compact-orphan", |bucket, root| {
        let (mut fs, sink) = create_volume(bucket(), root, test_id("v"), "n1", SIZE).unwrap();
        sink.set_gc_policy(GcPolicy::eager());
        let files = interleaved(&mut fs, &[b"a", b"b"], SEG * 2);
        fs.unlink(ROOT_INO, b"a").unwrap();
        settle(&mut fs, &sink);
        sink.set_gc_policy(compacting());
        assert!(compact(bucket(), root, &sink) > 0);
        let keys = VolumeKeys::new(root, test_id("v")).unwrap();
        let lost = bucket().list_after(&keys.cpack_root(), None).unwrap();
        assert_eq!(lost.len(), 1);
        drop(fs);
        drop(sink);

        let (mut fs, sink) = open_volume(bucket(), root, test_id("v"), "n2").unwrap();
        sink.set_gc_policy(GcPolicy::eager());
        assert_eq!(moved(bucket().as_ref(), root, &sink), []);
        assert_eq!(sink.sweep_orphans().unwrap(), 1);
        assert!(bucket().get(&lost[0]).unwrap().is_some(), "not at once");
        settle(&mut fs, &sink);
        assert_eq!(bucket().get(&lost[0]).unwrap(), None, "left behind");
        let (ino, data) = &files[1];
        assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
        fs.check().unwrap();
        assert_clean(bucket(), root, "v", &sink);
    });
}

/// A replica pinned before the compaction keeps reading the old
/// objects, and reads the pack once it moves on.
#[test]
fn pinned_replica_reads_across_a_compaction() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "owner", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let files = interleaved(&mut fs, &[b"a", b"b"], SEG * 2);
    fs.unlink(ROOT_INO, b"a").unwrap();
    settle(&mut fs, &sink);

    let (rfs, replica) = open_replica(store.clone(), "r", test_id("v"), "replica-1").unwrap();
    let rfs = Arc::new(Mutex::new(rfs));
    sink.set_gc_policy(compacting());
    assert!(compact(store.clone(), "r", &sink) > 0);
    settle(&mut fs, &sink);
    let old = table(store.as_ref(), "r", &sink).old_places();
    assert!(!old.is_empty(), "the pin holds the old objects");
    let (ino, data) = &files[1];
    assert_eq!(
        &rfs.lock().unwrap().read(*ino, 0, data.len()).unwrap(),
        data
    );

    // Half of what is left changes, and a second compaction moves the rest
    // once more. The replica is still at the generation before both.
    let (ino, before) = (*ino, data);
    let mut data = before.clone();
    for off in (0..data.len()).step_by(2 * CHUNK) {
        data[off..off + CHUNK].fill(0xEE);
        fs.write(ino, off as u64, &data[off..off + CHUNK]).unwrap();
    }
    sink.set_gc_policy(GcPolicy::eager());
    settle(&mut fs, &sink);
    let first = moved(store.as_ref(), "r", &sink);
    sink.set_gc_policy(compacting());
    assert!(compact(store.clone(), "r", &sink) > 0);
    settle(&mut fs, &sink);
    assert_ne!(moved(store.as_ref(), "r", &sink), first);
    let old = rfs.lock().unwrap().read(ino, 0, data.len()).unwrap();
    assert!(old == *before);

    let target = Arc::clone(&rfs);
    replica
        .refresh(move |new| *target.lock().unwrap() = new)
        .unwrap();
    // As the next housekeeping pass does.
    sink.look_at_pins().unwrap();
    settle(&mut fs, &sink);
    let now = table(store.as_ref(), "r", &sink);
    assert_eq!(now.undeleted(store.as_ref()), [""; 0]);
    let new = rfs.lock().unwrap().read(ino, 0, data.len()).unwrap();
    assert!(new == data);
    assert_clean(store.clone(), "r", "v", &sink);
}

/// A compaction that read the manifest just before a commit moved the same
/// segments makes a second pack of them; the next commit must drop that one
/// without deleting the pack the manifest now names.
#[test]
fn a_segment_moved_twice_stays_at_the_first_place() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let files = interleaved(&mut fs, &[b"a", b"b"], SEG * 2);
    fs.unlink(ROOT_INO, b"a").unwrap();
    settle(&mut fs, &sink);

    sink.set_gc_policy(compacting());
    let stale = sink.last_manifest().generation;
    let n = compact(store.clone(), "r", &sink);
    assert!(n >= 1, "{n} segments compacted");
    fs.commit().unwrap();
    let applied = moved(store.as_ref(), "r", &sink);
    assert_eq!(applied.len(), n);
    // The same segments again, from the generation before they moved.
    assert_eq!(sink.compact_as_of(stale).unwrap(), n);
    sink.set_gc_policy(GcPolicy::eager());
    settle(&mut fs, &sink);
    assert_eq!(moved(store.as_ref(), "r", &sink), applied);
    assert_clean(store.clone(), "r", "v", &sink);
    drop(fs);
    let (fs, _) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    let (ino, data) = &files[1];
    assert_eq!(&fs.read(*ino, 0, data.len()).unwrap(), data);
    fs.check().unwrap();
}

const B: usize = 4096;

/// Blocks that say which file and which version they are of.
fn blocks(n: usize, salt: u8) -> Vec<u8> {
    let block = |i| {
        let mut b = vec![salt; B];
        b[0] = i as u8;
        b
    };
    (0..n).flat_map(block).collect()
}

fn write(fs: &mut Fs, name: &str, n: usize, salt: u8) {
    let found = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
    let ino = match found {
        Some((ino, _)) => ino,
        None => fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap(),
    };
    fs.write(ino, 0, &blocks(n, salt)).unwrap();
}

/// All files of the root.
fn read_all(fs: &Fs) -> BTreeMap<String, Vec<u8>> {
    let names = ["a", "b", "c", "d", "gone", "late", "other"];
    let read = |name: &&str| {
        let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap()?;
        Some((name.to_string(), fs.read(ino, 0, 400 * B).unwrap()))
    };
    names.iter().filter_map(read).collect()
}

/// A volume with three sparse segments and nothing else to do. That of `a`
/// has an object of its own, the others are in packs of commits.
fn three_sparse(bucket: Arc<dyn Bucket>) -> (Fs, Arc<ObjectVolume>) {
    let (mut fs, sink) = create_volume(bucket, "r", test_id("v"), "n1", SIZE).unwrap();
    sink.wait_gc();
    sink.set_gc_policy(GcPolicy::eager());
    // Too much for the segment of the tree nodes to fit beside it.
    write(&mut fs, "a", 510, 1);
    fs.commit().unwrap();
    write(&mut fs, "b", 90, 2);
    fs.commit().unwrap();
    // More short segments in one commit.
    write(&mut fs, "c", 40, 3);
    fs.debug_close_segment();
    write(&mut fs, "d", 30, 4);
    fs.commit().unwrap();
    for name in ["a", "b", "c"] {
        write(&mut fs, name, 30, 9);
        let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().unwrap();
        fs.truncate(ino, 35 * B as u64).unwrap();
    }
    fs.commit().unwrap();
    settle(&mut fs, &sink);
    (fs, sink)
}

/// The segment of the last block of a file.
fn segment_of(fs: &Fs, name: &str) -> u64 {
    let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().unwrap();
    fs.debug_extent_blocks(ino).unwrap().last().unwrap() / 512
}

/// Where the compaction can move a segment out of: one in a pack leaves the
/// others behind, and the pack goes when the last one left.
#[test]
fn a_sparse_segment_leaves_its_pack() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = three_sparse(store.clone());
    let files = read_all(&fs);
    let pack_of = |name: &str, fs: &Fs| -> Option<ObjectName> {
        let t = table(store.as_ref(), "r", &sink);
        match t.segments[&segment_of(fs, name)].at {
            Location::Pack { name, .. } => Some(name),
            _ => None,
        }
    };
    let pack = pack_of("c", &fs).expect("in a pack");
    assert!(!pack.of_compaction() && pack_of("d", &fs) == Some(pack));
    let key = VolumeKeys::new("r", test_id("v")).unwrap().pack(&pack);

    sink.set_gc_policy(compacting());
    assert!(compact(store.clone(), "r", &sink) >= 3);
    sink.set_gc_policy(GcPolicy::eager());
    settle(&mut fs, &sink);
    assert!(pack_of("c", &fs).unwrap().of_compaction());
    assert_eq!(pack_of("d", &fs), Some(pack), "it was full of live blocks");
    assert!(store.get(&key).unwrap().is_some());

    // Now half of the other one goes.
    write(&mut fs, "d", 25, 5);
    settle(&mut fs, &sink);
    let files = BTreeMap::from_iter(files.into_iter().map(|(name, mut f)| {
        if name == "d" {
            f[..25 * B].copy_from_slice(&blocks(25, 5));
        }
        (name, f)
    }));
    sink.set_gc_policy(compacting());
    assert!(compact(store.clone(), "r", &sink) >= 1);
    sink.set_gc_policy(GcPolicy::eager());
    settle(&mut fs, &sink);
    assert!(store.get(&key).unwrap().is_none(), "nothing is in it");
    assert!(read_all(&fs) == files);
    assert_clean(store.clone(), "r", "v", &sink);
    assert_live_map(store, "r", "v");
}

/// Changes of the volume between the generation that a compaction reads and
/// the commit that takes its pack. Whatever can move does, and the rest stays
/// where it is.
#[test]
fn changes_while_a_pack_is_made() {
    type Step = fn(&mut Fs, &ObjectVolume);
    let free: Step = |fs, _| {
        let (ino, _) = fs.lookup(ROOT_INO, b"a").unwrap().unwrap();
        fs.write(ino, 32 * B as u64, &blocks(2, 77)).unwrap();
    };
    let kill: Step = |fs, _| {
        for name in ["a", "b", "c"] {
            fs.unlink(ROOT_INO, name.as_bytes()).unwrap();
        }
    };
    let snapshot: Step = |fs, _| {
        fs.snapshot_create(b"s").unwrap();
        write(fs, "a", 35, 78);
    };
    let unsnap: Step = |fs, _| {
        let id = fs.snapshot_list().unwrap()[0].0;
        fs.snapshot_delete(id).unwrap();
    };
    let nothing: Step = |_, _| ();
    // (before the generation, between it and the commit)
    for (i, (before, between)) in [
        (nothing, free),
        (nothing, kill),
        (nothing, snapshot),
        (snapshot, unsnap),
        (snapshot, kill),
    ]
    .into_iter()
    .enumerate()
    {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, sink) = three_sparse(store.clone());
        let old_a = segment_of(&fs, "a");
        // What the old generation needs must stay for the late pass.
        let keep = |compact_live_percent| GcPolicy {
            min_delay: Duration::from_secs(3600),
            manifest_min_age: Duration::from_secs(3600),
            compact_live_percent,
            ..GcPolicy::eager()
        };
        sink.set_gc_policy(keep(0));
        before(&mut fs, &sink);
        settle(&mut fs, &sink);
        let gen = sink.last_manifest().generation;
        between(&mut fs, &sink);
        settle(&mut fs, &sink);
        let files = read_all(&fs);
        sink.set_gc_policy(keep(60));
        assert!(sink.compact_as_of(gen).unwrap() >= 3, "case {i}");
        fs.commit().unwrap();
        let now = table(store.as_ref(), "r", &sink);
        let expect = match i {
            // The segments of the files died, or that of the old `a`.
            1 => now.moved().len() < 3,
            3 => now.moved().len() >= 2 && now.moved().iter().all(|m| m.0 != old_a),
            _ => now.moved().len() >= 3,
        };
        assert!(expect, "case {i}: {:?}", now.moved());
        assert_live_map(store.clone(), "r", "v");
        assert!(read_all(&fs) == files, "case {i}");
        sink.set_gc_policy(GcPolicy::eager());
        settle(&mut fs, &sink);
        assert!(read_all(&fs) == files, "case {i}");
        assert_clean(store.clone(), "r", "v", &sink);
        drop((fs, sink));
        let (fs, _) = open_volume(store, "r", test_id("v"), "n2").unwrap();
        assert!(read_all(&fs) == files, "case {i}");
        fs.check().unwrap();
    }
}

/// What happens after a request failed.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Then {
    /// The owner lives and goes on.
    GoOn,
    /// Another one takes over.
    TakeOver,
    /// Two, one after the other, and the first does nothing. The old owner
    /// uploads another pack when it has lost the volume.
    Twice,
}

/// Each request of a pass, and of the commit after it, fails once: before it
/// took effect, or after it, or with a reply that says nothing. Nothing is
/// lost, and nothing stays for ever.
#[test]
fn a_fault_at_every_request_of_a_pass() {
    let ops = [BucketOp::Get, BucketOp::GetRange, BucketOp::PutCreate];
    let mut hit = BTreeMap::new();
    for then in [Then::GoOn, Then::TakeOver, Then::Twice] {
        for op in ops {
            for fault in [Fault::Before, Fault::After, Fault::Broken] {
                for n in 1.. {
                    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
                    let net = Arc::new(FaultBucket::new(store.clone()));
                    let (fs, sink) = three_sparse(net.clone());
                    // As a new owner, without anything in the cache.
                    drop((fs, sink));
                    let (mut fs, sink) = open_volume(net.clone(), "r", test_id("v"), "n2").unwrap();
                    sink.wait_gc();
                    sink.set_gc_policy(compacting());
                    write(&mut fs, "other", 1, 1);
                    let files = read_all(&fs);
                    sink.device().set_cache_segments(0);
                    let first = net.calls(op);
                    net.fail_nth(op, "", n, fault);
                    let done = sink.compact();
                    let committed = fs.commit();
                    sink.wait_gc();
                    if net.calls(op) - first < n as u64 {
                        // There are not that many.
                        assert!(done.is_ok() && committed.is_ok());
                        break;
                    }
                    *hit.entry((op as usize, then as usize)).or_insert(0) += 1;
                    net.heal();
                    let what = format!("{op:?} {n} {fault:?}, {then:?}");
                    let (mut fs, sink) = match then {
                        Then::GoOn => (fs, sink),
                        _ => {
                            let next =
                                || open_volume(store.clone(), "r", test_id("v"), "n3").unwrap();
                            if then == Then::Twice {
                                drop(next());
                                sink.compact().unwrap();
                            }
                            drop((fs, sink));
                            next()
                        }
                    };
                    sink.wait_gc();
                    sink.set_gc_policy(GcPolicy::eager());
                    assert_live_map(store.clone(), "r", "v");
                    let now = read_all(&fs);
                    let same = |name: &str| now.get(name) == files.get(name);
                    assert!(["a", "b", "c", "d"].into_iter().all(same), "{what}");
                    sink.sweep_orphans().unwrap();
                    settle(&mut fs, &sink);
                    sink.sweep_orphans().unwrap();
                    settle(&mut fs, &sink);
                    assert!(read_all(&fs) == now, "{what}");
                    assert_live_map(store.clone(), "r", "v");
                    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
                    let m = sink.last_manifest();
                    let a = churnfs_object::gc::audit_segments(&store, &keys, &m).unwrap();
                    assert_eq!((a.missing, a.unreferenced), (vec![], vec![]), "{what}");
                    assert_eq!((a.pending, a.wrong_packs), (0, vec![]), "{what}");
                }
            }
        }
    }
    println!("{hit:?}");
    assert_eq!(hit.len(), 9, "each kind of request failed: {hit:?}");
}

/// A pack that a lost owner left is not deleted at once: a reader may have
/// pinned a generation that used it. It is found by what is in it.
#[test]
fn a_pack_found_late_is_kept_for_a_reader() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = three_sparse(store.clone());
    sink.set_gc_policy(compacting());
    let n = compact(store.clone(), "r", &sink);
    assert!(n >= 3);
    fs.commit().unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    // Nothing that is in it dies from now on.
    fs.snapshot_create(b"s").unwrap();
    fs.commit().unwrap();
    let pinned = sink.last_manifest().generation;
    let files = read_all(&fs);
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let hour = Duration::from_secs(3600);
    churnfs_object::pins::write_pin(store.as_ref(), &keys, "reader", pinned, hour).unwrap();
    let used = moved(store.as_ref(), "r", &sink)[0].1.clone();
    drop((fs, sink));

    // The next owner replaces it before it searches: it is small, and is put
    // together with others.
    let (mut fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    sink.wait_gc();
    sink.set_gc_policy(GcPolicy {
        min_delay: hour,
        merge_objects: 2,
        ..compacting()
    });
    for i in 0..8 {
        write(&mut fs, "other", 1, i);
        fs.commit().unwrap();
        sink.wait_gc();
        sink.compact().unwrap();
    }
    let now = moved(store.as_ref(), "r", &sink);
    assert!(now.iter().all(|m| m.1 != used), "{now:?}");
    sink.set_gc_policy(GcPolicy::eager());
    sink.sweep_orphans().unwrap();
    settle(&mut fs, &sink);
    assert!(store.get(&used).unwrap().is_some(), "the reader needs it");
    let (reader, _) =
        open_volume_read_only(store.clone(), "r", test_id("v"), Some(pinned)).unwrap();
    assert!(read_all(&reader) == files);
    reader.check().unwrap();
    drop(reader);

    churnfs_object::pins::remove_pin(store.as_ref(), &keys, "reader").unwrap();
    sink.look_at_pins().unwrap();
    settle(&mut fs, &sink);
    assert!(store.get(&used).unwrap().is_none());
    assert_clean(store, "r", "v", &sink);
}

/// An object that is damaged, or gone, is reported and left alone, and the
/// others move.
#[test]
fn a_damaged_object_is_left_alone() {
    let compact_step = STEPS.iter().position(|s| *s == "compact").unwrap();
    for gone in [false, true] {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, sink) = three_sparse(store.clone());
        let segno = segment_of(&fs, "a");
        let key = VolumeKeys::new("r", test_id("v"))
            .unwrap()
            .segment(1, segno);
        let good = store.get(&key).unwrap().unwrap();
        let mut bad = good.clone();
        bad[100] ^= 1;
        match gone {
            true => store.delete(&key).unwrap(),
            false => store.put(&key, bad.clone()).unwrap(),
        }
        sink.set_gc_policy(compacting());
        assert!(sink.compact().unwrap() >= 2);
        assert_eq!(sink.stats().gc_errors[compact_step], 1);
        sink.set_gc_policy(GcPolicy::eager());
        settle(&mut fs, &sink);
        // Not one error a minute for ever.
        assert_eq!(sink.stats().gc_errors[compact_step], 1);
        let moved = moved(store.as_ref(), "r", &sink);
        assert!(moved.iter().all(|m| m.0 != segno), "{moved:?}");
        let t = table(store.as_ref(), "r", &sink);
        assert_eq!(t.segments[&segno].at, Location::Own { epoch: 1 });
        // Nobody made it worse.
        assert!(store.get(&key).unwrap() == (!gone).then_some(bad));
        store.put(&key, good).unwrap();
        sink.device().set_cache_segments(0);
        fs.check().unwrap();
        assert!(read_all(&fs)["a"].len() == 35 * B);
    }
}

/// Only the index says what is in a pack. One without it stays, others are
/// moved all the same, and nothing that can be read is lost.
#[test]
fn a_pack_with_a_damaged_index_is_left_alone_on_each_store() {
    let compact_step = STEPS.iter().position(|s| *s == "compact").unwrap();
    on_each_store("compact-index", |bucket, base| {
        for cut in [false, true] {
            let (store, root) = (bucket(), &format!("{base}/{cut}"));
            let (mut fs, sink) =
                create_volume(store.clone(), root, test_id("v"), "n1", SIZE).unwrap();
            sink.wait_gc();
            sink.set_gc_policy(GcPolicy::eager());
            // Two packs, and then one segment of each in use.
            for names in [["a", "b", "c"], ["d", "late", "other"]] {
                for name in names {
                    write(&mut fs, name, 8, 1);
                    fs.debug_close_segment();
                }
                fs.commit().unwrap();
            }
            let packs = (store.list_after(
                &VolumeKeys::new(root, test_id("v")).unwrap().pack_root(),
                None,
            ))
            .unwrap();
            assert_eq!(packs.len(), 2);
            for name in ["a", "b", "d", "late"] {
                write(&mut fs, name, 8, 2);
            }
            settle(&mut fs, &sink);
            let files = read_all(&fs);
            let good = store.get(&packs[0]).unwrap().unwrap();
            let mut bad = good.clone();
            match cut {
                true => bad.truncate(good.len() - 40),
                false => bad[good.len() - 40] ^= 1,
            }
            store.put(&packs[0], bad.clone()).unwrap();

            // First the sparse segments leave the packs, then the last ones.
            let passes = |fs: &mut Fs| {
                for _ in 0..2 {
                    sink.set_gc_policy(compacting());
                    compact(store.clone(), root, &sink);
                    sink.set_gc_policy(GcPolicy::eager());
                    settle(fs, &sink);
                }
            };
            passes(&mut fs);
            // Once for each pass that has something new to look at.
            assert_eq!(sink.stats().gc_errors[compact_step], 2);
            assert!(store.get(&packs[0]).unwrap() == Some(bad));
            assert_eq!(store.get(&packs[1]).unwrap(), None);
            sink.device().set_cache_segments(0);
            assert!(read_all(&fs) == files);
            fs.check().unwrap();

            // A later pass moves it, if it can.
            store.put(&packs[0], good).unwrap();
            write(&mut fs, "gone", 1, 1);
            settle(&mut fs, &sink);
            passes(&mut fs);
            assert_eq!(store.get(&packs[0]).unwrap(), None);
            assert!(read_all(&fs).len() == files.len() + 1);
            assert_clean(store.clone(), root, "v", &sink);
        }
    });
}

/// An orphan whose index cannot be read says nothing, so it stays for fsck.
#[test]
fn a_pack_that_cannot_be_read_is_left_for_fsck() {
    let segment = encode_segment(1 << 30, 1, &[5; B]);
    let index = encode_index(1, [(1 << 30, segment.len() as u32)].into_iter());
    let mut damaged = [segment, index].concat();
    let at = damaged.len() - 33;
    damaged[at] ^= 1;
    for object in [vec![7; 100], damaged] {
        an_unreadable_orphan_stays(object);
    }
}

fn an_unreadable_orphan_stays(object: Vec<u8>) {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, sink) = three_sparse(store.clone());
    let m = sink.last_manifest();
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let (epoch, gen, n) = (m.epoch as u32, m.generation, ObjectName::COMPACTION + 9);
    let key = keys.pack(&ObjectName { epoch, gen, n });
    store.put_create(&key, object).unwrap();
    drop((fs, sink));
    let (mut fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    sink.wait_gc();
    sink.set_gc_policy(GcPolicy::eager());
    assert_eq!(sink.sweep_orphans().unwrap(), 0);
    assert_eq!(sink.stats().gc_errors[0], 1);
    settle(&mut fs, &sink);
    assert!(store.get(&key).unwrap().is_some());
    let m = sink.last_manifest();
    let a = churnfs_object::gc::audit_segments(&store, &keys, &m).unwrap();
    assert_eq!(a.unreferenced, [key]);
}
