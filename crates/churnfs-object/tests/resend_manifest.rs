//! A manifest create with an unknown outcome: until it is settled, the
//! owner sends exactly the same manifest again, so that it recognizes its
//! own and does not fence itself. Other bytes at that generation still
//! mean another owner won.
//!
//! What a crash would leave is checked with a read-only open of the store.

mod table_common;

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_object::keys::test_id;
use churnfs_object::segtable::Retired;
use churnfs_object::{
    create_volume, open_volume, open_volume_at, open_volume_read_only, Bucket, BucketOp, Fault,
    FaultBucket, GcPolicy, Manifest, ManifestLog, MemObjectStore, ObjectVolume, VolumeKeys,
};
use table_common::Table;

const SIZE: u64 = 1 << 20;
const SEG: usize = 512 * 4096;
const CHUNK: usize = 64 * 4096;

fn create(fs: &mut Fs, name: &str) -> u64 {
    fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap()
}

fn exists(fs: &Fs, name: &str) -> bool {
    fs.lookup(ROOT_INO, name.as_bytes()).unwrap().is_some()
}

/// A volume old enough that every commit leaves a segment dead, and writes
/// pages of the table.
fn aged_volume() -> (Arc<FaultBucket>, Fs, Arc<ObjectVolume>) {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy {
        merge_after: Duration::ZERO,
        ..GcPolicy::default()
    });
    for i in 0..5 {
        create(&mut fs, &format!("old{i}"));
        fs.commit().unwrap();
    }
    // Background calls would use up faults armed for the test's own.
    sink.wait_gc();
    (net, fs, sink)
}

/// The next manifest create takes effect, but neither its reply nor the
/// read-back arrives.
fn lose_manifest(net: &FaultBucket) {
    net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::After);
    net.fail_nth(BucketOp::Get, "/manifest/", 1, Fault::Before);
}

/// The next manifest create never arrives, and the read-back fails too.
fn drop_manifest(net: &FaultBucket) {
    net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::Before);
    net.fail_nth(BucketOp::Get, "/manifest/", 1, Fault::Before);
}

fn manifest(net: &Arc<FaultBucket>, gen: u64) -> Option<Manifest> {
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    ManifestLog::in_bucket(net.clone(), &keys).get(gen).unwrap()
}

fn table(net: &Arc<FaultBucket>, m: &Manifest) -> Table {
    Table::read(
        net.as_ref(),
        &VolumeKeys::new("r", test_id("v")).unwrap(),
        m,
    )
}

/// The last committed generation, as another node would see it.
fn stored(net: &Arc<FaultBucket>) -> (Fs, Manifest) {
    let (fs, m) = open_volume_read_only(net.clone(), "r", test_id("v"), None).unwrap();
    fs.check().unwrap();
    (fs, m)
}

/// Every live segment is there, and the head is `sink`'s last commit.
fn assert_sound(net: &Arc<FaultBucket>, sink: &ObjectVolume) {
    sink.wait_gc();
    let (_, m) = stored(net);
    assert_eq!(m, sink.last_manifest());
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let a = churnfs_object::gc::audit_segments(&(net.clone() as _), &keys, &m).unwrap();
    assert!(a.missing.is_empty(), "missing segments {:?}", a.missing);
}

fn next_second() {
    std::thread::sleep(Duration::from_millis(1100));
}

/// The manifest records when an object was replaced, in seconds, and so does
/// the page with a segment that died.
#[test]
fn retry_in_a_later_second() {
    let (net, mut fs, sink) = aged_volume();
    create(&mut fs, "b");
    lose_manifest(&net);
    assert!(fs.commit().is_err());
    let gen = fs.generation() + 1;
    let landed = manifest(&net, gen).expect("the create took effect");
    let timed = |(_, r): (u64, &Retired)| r.gen == gen && r.secs > 0;
    assert!(
        landed.table.tail_records().any(timed),
        "nothing in this manifest depends on the time"
    );
    let pages = table(&net, &landed).pages;

    next_second();
    create(&mut fs, "c");
    let r = fs.commit();
    assert!(r.is_ok(), "{r:?}, fenced: {}", sink.is_fenced());
    assert!(!sink.is_fenced());
    assert_eq!(table(&net, &landed).pages, pages);
    assert_eq!(manifest(&net, gen), Some(landed));
    let (ro, head) = stored(&net);
    assert!(exists(&ro, "b") && exists(&ro, "c"));
    for g in 1..=head.generation {
        assert!(manifest(&net, g).is_some(), "no generation {g}");
    }
    assert_sound(&net, &sink);
}

/// Both queues of freed blocks are in the manifest. The retry finds its own
/// one, and every block is still released once.
#[test]
fn retry_with_full_queues_of_freed_blocks() {
    let (net, mut fs, sink) = aged_volume();
    let files: Vec<u64> = (0..3).map(|i| create(&mut fs, &format!("f{i}"))).collect();
    // Every other block, so that the ranges are many.
    let overwrite = |fs: &mut Fs, with: u8| {
        for &f in &files {
            for i in (0..60).step_by(2) {
                fs.write(f, i * 4096, &[with; 4096]).unwrap();
            }
        }
    };
    for round in 0..6u8 {
        overwrite(&mut fs, 2 * round);
        fs.commit().unwrap();
        overwrite(&mut fs, 2 * round + 1);
        lose_manifest(&net);
        assert!(fs.commit().is_err());
        let landed = manifest(&net, fs.generation() + 1).expect("the create took effect");
        if round > 0 {
            let blocks = |q: &Vec<Range<u64>>| q.iter().cloned().flatten().count();
            assert!(landed.deferred_free.iter().all(|q| blocks(q) >= 90));
        }
        create(&mut fs, &format!("meanwhile{round}"));
        let r = fs.commit();
        assert!(r.is_ok(), "{r:?}, fenced: {}", sink.is_fenced());
        assert_eq!(manifest(&net, landed.generation), Some(landed));
        fs.check().unwrap();
    }
    for _ in 0..4 {
        fs.commit().unwrap();
    }
    assert_sound(&net, &sink);
}

/// A background delete that finishes between the attempts takes its object
/// out of the next table, but not out of the manifest already sent.
#[test]
fn delete_confirmed_between_attempts() {
    let (net, mut fs, sink) = aged_volume();
    sink.set_gc_policy(GcPolicy::eager());
    net.set_delay(BucketOp::DeleteMany, Duration::from_millis(300));
    create(&mut fs, "b");
    fs.commit().unwrap();
    let before = sink.last_manifest();
    let waiting = table(&net, &before).garbage();
    assert!(!waiting.is_empty());

    create(&mut fs, "c");
    lose_manifest(&net);
    assert!(fs.commit().is_err());
    let landed = manifest(&net, fs.generation() + 1).expect("the create took effect");
    let named = table(&net, &landed).garbage();
    assert!(waiting.iter().all(|k| named.contains(k)));
    net.set_delay(BucketOp::DeleteMany, Duration::ZERO);
    sink.wait_gc();
    let gone = |k: &&String| net.get(k).unwrap().is_none();
    let deleted: Vec<&String> = waiting.iter().filter(gone).collect();
    assert!(!deleted.is_empty());

    let r = fs.commit();
    assert!(r.is_ok(), "{r:?}, fenced: {}", sink.is_fenced());
    assert_eq!(manifest(&net, landed.generation), Some(landed));
    // What is deleted leaves in a later commit.
    for name in ["d", "e", "f"] {
        create(&mut fs, name);
        fs.commit().unwrap();
        sink.wait_gc();
    }
    let named = table(&net, &sink.last_manifest()).garbage();
    assert!(deleted.iter().all(|k| !named.contains(k)), "{named:?}");
    assert!(exists(&stored(&net).0, "c"));
    assert_sound(&net, &sink);
}

/// A pack queued after the attempt waits for the next commit, and has none of
/// the segments that the pending manifest already moves.
#[test]
fn compaction_queued_between_attempts() {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    // Two files that share every segment; without one, each is half live.
    let data: Vec<u8> = (0..SEG * 2).map(|i| (i % 251) as u8).collect();
    let (a, b) = (create(&mut fs, "a"), create(&mut fs, "b"));
    for off in (0..data.len()).step_by(CHUNK) {
        for ino in [a, b] {
            fs.write(ino, off as u64, &data[off..off + CHUNK]).unwrap();
        }
        fs.commit().unwrap();
    }
    fs.unlink(ROOT_INO, b"a").unwrap();
    for _ in 0..12 {
        fs.commit().unwrap();
        sink.wait_gc();
    }

    // Some segments go into the manifest whose outcome is unknown. Nothing
    // compacts in the background: no commit succeeds until the policy is
    // eager again.
    let compacting = |bytes| GcPolicy {
        compact_live_percent: 60,
        compact_pack_bytes: bytes,
        ..GcPolicy::eager()
    };
    sink.set_gc_policy(compacting(3 << 19));
    let n = sink.compact().unwrap();
    assert!(n >= 1);
    create(&mut fs, "c");
    lose_manifest(&net);
    assert!(fs.commit().is_err());
    let moved = |m: Manifest| table(&net, &m).moved();
    let first = moved(manifest(&net, fs.generation() + 1).unwrap());
    assert_eq!(first.len(), n);
    sink.set_gc_policy(compacting(8 << 20));
    assert!(sink.compact().unwrap() >= 1);
    sink.set_gc_policy(GcPolicy::eager());

    let r = fs.sync_txg();
    assert!(r.is_ok(), "{r:?}, fenced: {}", sink.is_fenced());
    assert_eq!(moved(sink.last_manifest()), first);
    create(&mut fs, "d");
    fs.commit().unwrap();
    let all = moved(sink.last_manifest());
    let kept = first.iter().all(|s| all.contains(s));
    assert!(all.len() > n && kept, "{all:?}");

    for _ in 0..6 {
        fs.commit().unwrap();
        sink.wait_gc();
    }
    assert_eq!(moved(sink.last_manifest()), all);
    for (_, key, _) in &all {
        assert!(net.get(key).unwrap().is_some(), "{key} deleted");
    }
    assert_sound(&net, &sink);
    let (ro, _) = stored(&net);
    assert!(ro.read(b, 0, data.len()).unwrap() == data);
}

/// The create succeeded, but the check that a stalled owner makes after
/// it could not read the previous generation.
#[test]
fn stalled_owner_check_read_fails() {
    let (net, mut fs, sink) = aged_volume();
    // With no minimum age every commit checks.
    sink.set_gc_policy(GcPolicy {
        manifest_min_age: Duration::ZERO,
        ..GcPolicy::default()
    });
    create(&mut fs, "b");
    net.fail_nth(BucketOp::Get, "/manifest/", 1, Fault::Before);
    assert!(fs.commit().is_err());
    assert!(manifest(&net, fs.generation() + 1).is_some());

    next_second();
    create(&mut fs, "c");
    let r = fs.commit();
    assert!(r.is_ok(), "{r:?}, fenced: {}", sink.is_fenced());
    let (ro, _) = stored(&net);
    assert!(exists(&ro, "b") && exists(&ro, "c"));
    assert_sound(&net, &sink);
}

/// The successor may own the volume as soon as the manifest naming it may
/// be in the log: the move cannot be called off, only completed.
#[test]
fn handoff_with_unknown_outcome() {
    let (net, mut fs, sink) = aged_volume();
    create(&mut fs, "b");
    fs.commit().unwrap();
    sink.begin_handoff("n2").unwrap();
    lose_manifest(&net);
    assert!(fs.commit().is_err());
    assert!(!sink.cancel_handoff());
    assert!(!sink.serving(), "n2 may be serving already");
    // The commit on its way is the last one: it would not have the change.
    let late = |fs: &mut Fs| fs.create(ROOT_INO, b"late", 0o644, 0, 0);
    assert!(matches!(late(&mut fs), Err(FsError::Fenced)));

    next_second();
    let r = fs.sync_txg();
    assert!(r.is_ok(), "{r:?}, fenced: {}", sink.is_fenced());
    assert!(sink.handed_off() && !sink.is_fenced());
    assert!(matches!(late(&mut fs), Err(FsError::Fenced)));
    let last = sink.last_manifest();
    assert_eq!(last.successor.as_deref(), Some("n2"));
    assert_eq!(stored(&net).1, last);
    let (fs2, sink2) = open_volume(net.clone(), "r", test_id("v"), "n2").unwrap();
    assert!(exists(&fs2, "b"));
    assert!(sink2.serving() && !sink.serving());
}

/// A move that fails before its manifest was sent can be called off.
#[test]
fn handoff_that_failed_before_the_manifest() {
    let (net, mut fs, sink) = aged_volume();
    create(&mut fs, "b");
    sink.begin_handoff("n2").unwrap();
    net.fail_nth(BucketOp::PutCreate, "/seg/", 1, Fault::Before);
    assert!(fs.commit().is_err());
    assert!(sink.cancel_handoff());
    assert!(sink.serving());

    create(&mut fs, "c");
    fs.commit().unwrap();
    assert_eq!(sink.last_manifest().successor, None);
    let (ro, _) = stored(&net);
    assert!(exists(&ro, "b") && exists(&ro, "c"));
    sink.begin_handoff("n3").unwrap();
    fs.commit().unwrap();
    assert!(sink.handed_off());
    assert_eq!(stored(&net).1.successor.as_deref(), Some("n3"));
}

/// The commit after an unsettled one could not name the successor.
#[test]
fn begin_handoff_is_refused_while_a_commit_is_unsettled() {
    let (net, mut fs, sink) = aged_volume();
    create(&mut fs, "b");
    lose_manifest(&net);
    assert!(fs.commit().is_err());
    assert!(sink.begin_handoff("n2").is_err());
    assert!(sink.serving());

    fs.commit().unwrap();
    assert_eq!(sink.last_manifest().successor, None);
    sink.begin_handoff("n2").unwrap();
    fs.commit().unwrap();
    assert!(sink.handed_off());
}

/// The simplest case: a young volume, and a retry at once.
#[test]
fn unknown_outcome_does_not_self_fence() {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    sink.wait_gc();
    create(&mut fs, "a");
    lose_manifest(&net);
    assert!(fs.commit().is_err());
    create(&mut fs, "b");
    let r = fs.commit();
    assert!(r.is_ok(), "{r:?}, fenced: {}", sink.is_fenced());
    assert!(exists(&stored(&net).0, "b"));
}

#[test]
fn another_owner_won() {
    let (net, mut fs, sink) = aged_volume();
    create(&mut fs, "b");
    let ticket = fs.mark_txg_dirty();
    drop_manifest(&net);
    assert!(fs.commit().is_err());
    assert!(!sink.is_fenced(), "nobody else is known to have won");

    let (fs2, sink2) = open_volume(net.clone(), "r", test_id("v"), "n2").unwrap();
    for _ in 0..2 {
        assert!(matches!(fs.commit(), Err(FsError::Fenced)));
    }
    assert!(sink.is_fenced() && !sink.serving());
    assert!(fs.txg().synced() < ticket);
    assert!(!exists(&fs2, "b"));
    assert_eq!(stored(&net).1, sink2.last_manifest());
}

/// Our manifest landed and another node took over from it: the changes
/// are in the volume, so they are acknowledged. The next ones are not.
#[test]
fn landed_then_taken_over() {
    let (net, mut fs, sink) = aged_volume();
    create(&mut fs, "b");
    let ticket = fs.mark_txg_dirty();
    lose_manifest(&net);
    assert!(fs.commit().is_err());
    let (fs2, _sink2) = open_volume(net.clone(), "r", test_id("v"), "n2").unwrap();
    assert!(exists(&fs2, "b"));

    assert!(fs.sync_txg().unwrap());
    fs.txg().wait(ticket).unwrap();
    create(&mut fs, "c");
    assert!(matches!(fs.commit(), Err(FsError::Fenced)));
    assert!(sink.is_fenced());
    assert!(!exists(&stored(&net).0, "c"));
}

/// Two processes with one node id take over from the same head. Their
/// takeover manifests are equal, so both succeed and share an epoch. Only
/// one of them may commit after that. The other already fails on its
/// first segment, whose key the two share, so it gets a store error and
/// does not learn that it was replaced.
#[test]
fn two_takeovers_with_one_node_id() {
    for ambiguous in [false, true] {
        let (net, fs, _sink) = aged_volume();
        let head = fs.generation();
        drop(fs);
        let open = || open_volume_at(net.clone(), "r", test_id("v"), "n2", head).unwrap();
        let ((mut fs1, sink1), (mut fs2, sink2)) = (open(), open());
        assert_eq!(sink1.last_manifest(), sink2.last_manifest());
        create(&mut fs1, "one");
        create(&mut fs2, "two");
        let ticket = fs2.mark_txg_dirty();
        if ambiguous {
            drop_manifest(&net);
            assert!(fs1.commit().is_err());
        } else {
            fs1.commit().unwrap();
        }
        assert!(fs2.commit().is_err(), "both committed");
        fs1.commit().unwrap();
        assert!(fs2.commit().is_err());
        assert!(fs2.txg().synced() < ticket);
        let (ro, m) = stored(&net);
        assert!(exists(&ro, "one") && !exists(&ro, "two"));
        assert_eq!(m, sink1.last_manifest());
    }
}
