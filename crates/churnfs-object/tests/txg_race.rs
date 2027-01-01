//! At most one commit is in flight between its phases (stage, write,
//! finish), and it commits exactly what was staged. Object volumes; the
//! image twin is churnfs-core/tests/txg_race.rs.
//!
//! What a crash would leave is checked with a read-only open of the store.

use std::ops::Range;
use std::sync::{Arc, RwLock};

use churnfs_core::block::FaultInjector;
use churnfs_core::engine::{FaultPoint, Fs, FsError, ROOT_INO};
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, BucketOp, FaultBucket, GcPolicy,
    MemObjectStore, ObjectVolume,
};

/// A volume with one committed file.
fn volume() -> (Arc<MemObjectStore>, Fs, Arc<ObjectVolume>) {
    let store = Arc::new(MemObjectStore::new());
    let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
    let (mut fs, sink) = create_volume(bucket, "r", "v", "n1", 1 << 16).unwrap();
    create(&mut fs, "a");
    fs.commit().unwrap();
    (store, fs, sink)
}

fn create(fs: &mut Fs, name: &str) -> u64 {
    fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap()
}

/// The last committed generation, as another node would see it.
fn stored(store: &Arc<MemObjectStore>) -> Fs {
    let bucket = Arc::clone(store) as Arc<dyn Bucket>;
    let (fs, _) = open_volume_read_only(bucket, "r", "v", None).unwrap();
    fs.check().unwrap();
    fs
}

fn exists(fs: &Fs, name: &str) -> bool {
    fs.lookup(ROOT_INO, name.as_bytes()).unwrap().is_some()
}

/// One background cycle; true if it committed a generation.
fn cycle(fs: &mut Fs) -> bool {
    fs.commit_async().unwrap();
    fs.sync_txg().unwrap()
}

#[test]
fn v1_commit_during_upload_is_not_lost() {
    let (store, mut fs, _sink) = volume();
    create(&mut fs, "b");
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    create(&mut fs, "c");
    let id = fs.commit_async().unwrap();
    fs.write_sync(&p).unwrap();
    fs.finish_sync(p).unwrap();
    while cycle(&mut fs) {}
    fs.txg().wait(id).unwrap();
    assert!(exists(&stored(&store), "c"), "acknowledged but lost");
}

#[test]
fn v2_failed_stage_is_not_acknowledged() {
    for point in [FaultPoint::AfterFlush, FaultPoint::AfterBitmap] {
        let (store, mut fs, _sink) = volume();
        create(&mut fs, "c");
        fs.set_fault_point(point);
        assert!(fs.commit_async().is_err());
        let id = fs.commit_async().unwrap(); // the client retries
        cycle(&mut fs);
        fs.txg().wait(id).unwrap();
        assert!(
            exists(&stored(&store), "c"),
            "{point:?}: acknowledged but lost"
        );
    }
}

#[test]
fn v3_direct_commit_between_phases_does_not_self_fence() {
    let (store, mut fs, _sink) = volume();
    create(&mut fs, "b");
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    create(&mut fs, "c");
    fs.commit().unwrap();
    let r = fs.write_sync(&p);
    assert!(r.is_ok(), "{r:?}, fenced: {}", fs.is_fenced());
    assert!(exists(&stored(&store), "c"));
}

#[test]
fn v4_concurrent_stages_all_succeed() {
    let (store, fs, _sink) = volume();
    let fs = RwLock::new(fs);
    let mut errors = Vec::new();
    for round in 0..300 {
        for i in 0..20 {
            create(&mut fs.write().unwrap(), &format!("x{round}-{i}"));
        }
        std::thread::scope(|s| {
            let stages: Vec<_> = (0..4)
                .map(|_| s.spawn(|| fs.read().unwrap().commit_async()))
                .collect();
            errors.extend(stages.into_iter().filter_map(|t| t.join().unwrap().err()));
        });
        // Complete the commit, so that the next round stages again.
        fs.write().unwrap().sync_txg().unwrap();
    }
    assert!(errors.is_empty(), "{} errors: {errors:?}", errors.len());
    assert!(exists(&stored(&store), "x299-19"));
}

#[test]
fn v5_write_during_a_retried_commit() {
    let (store, mut fs, _sink) = volume();
    let ino = create(&mut fs, "c");
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    store.fail_creates_after(0);
    assert!(fs.write_sync(&p).is_err());
    store.heal_creates();
    fs.commit_async().unwrap();
    fs.write(ino, 0, b"one").unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    // Must not go to a block that the commit has sealed.
    fs.write(ino, 0, b"two").unwrap();
    fs.write_sync(&p).unwrap();
    fs.finish_sync(p).unwrap();
    fs.commit().unwrap();
    assert_eq!(stored(&store).read(ino, 0, 3).unwrap(), b"two");
}

#[test]
fn v7_direct_commit_after_background_write() {
    let (store, mut fs, _sink) = volume();
    create(&mut fs, "b");
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    fs.write_sync(&p).unwrap();
    create(&mut fs, "c");
    // Shutdown and handoff can take the write lock before the finish.
    fs.commit().unwrap();
    assert!(!fs.finish_sync(p).unwrap());
    assert!(exists(&stored(&store), "c"));
}

/// A failed upload is retried with what was staged, not with later changes.
#[test]
fn retry_writes_the_staged_state() {
    let (store, mut fs, _sink) = volume();
    let ino = create(&mut fs, "b");
    fs.write(ino, 0, b"staged").unwrap();
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    store.fail_creates_after(0);
    assert!(fs.write_sync(&p).is_err());
    store.heal_creates();

    fs.write(ino, 0, b"later!").unwrap();
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    fs.write_sync(&p).unwrap();
    assert!(fs.finish_sync(p).unwrap());
    assert_eq!(stored(&store).read(ino, 0, 6).unwrap(), b"staged");
    fs.commit().unwrap();
    assert_eq!(stored(&store).read(ino, 0, 6).unwrap(), b"later!");
}

/// The order both handoff callers use: commit, name the successor, commit.
/// Without the first commit, one left by a failed upload would name the
/// successor, and the newer changes would be refused.
#[test]
fn handoff_after_a_failed_upload_keeps_newer_changes() {
    for (newer_file, ticket) in [(true, true), (true, false), (false, true), (false, false)] {
        let (store, mut fs, sink) = volume();
        create(&mut fs, "b");
        let p = fs.prepare_sync().unwrap().unwrap();
        store.fail_creates_after(0);
        assert!(fs.write_sync(&p).is_err());
        store.heal_creates();
        if newer_file {
            create(&mut fs, "c");
        }
        let ticket = ticket.then(|| fs.mark_txg_dirty());

        fs.commit().unwrap();
        let gen = sink.last_manifest().generation + 1;
        assert!(sink.last_manifest().successor.is_none());
        sink.begin_handoff("n2").unwrap();
        fs.commit().unwrap();
        assert!(sink.handed_off());
        let last = sink.last_manifest();
        assert_eq!(last.successor.as_deref(), Some("n2"));
        assert_eq!(last.generation, gen, "exactly one commit after the first");
        if let Some(id) = ticket {
            fs.txg().wait(id).unwrap();
        }
        let stored = stored(&store);
        assert!(exists(&stored, "b"));
        assert_eq!(exists(&stored, "c"), newer_file);
    }
}

#[test]
fn fenced_owner_never_acknowledges() {
    let (store, mut fs, _sink) = volume();
    create(&mut fs, "b");
    let ticket = fs.mark_txg_dirty();
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    let _other = open_volume(store, "r", "v", "n2").unwrap();
    for _ in 0..2 {
        assert!(matches!(fs.write_sync(&p), Err(FsError::Fenced)));
        assert!(matches!(fs.prepare_sync(), Err(FsError::Fenced)));
        assert!(matches!(fs.commit_async(), Err(FsError::Fenced)));
        assert!(matches!(fs.commit(), Err(FsError::Fenced)));
    }
    assert!(fs.txg().synced() < ticket);
}

/// Garbage collection makes an idle volume commit with nothing flushed and
/// no waiter. If that commit fails, the next cycle must still make it.
#[test]
fn failed_gc_only_commit_is_retried() {
    let (store, mut fs, sink) = volume();
    let ino = create(&mut fs, "b");
    fs.write(ino, 0, &[1; 64 * 1024]).unwrap();
    fs.commit().unwrap();
    fs.unlink(ROOT_INO, b"b").unwrap();
    fs.commit().unwrap();
    sink.wait_gc();
    sink.set_gc_policy(GcPolicy::eager());
    let gen = fs.generation();

    store.fail_creates_after(0);
    assert!(fs.sync_txg().is_err(), "expected a GC-only commit");
    store.heal_creates();
    assert_eq!(fs.generation(), gen);
    assert!(cycle(&mut fs));
    assert_eq!(fs.generation(), gen + 1);
    stored(&store);
}

/// The staged generation still uses a block freed after the stage, so the
/// next manifest must list it as freed by that manifest's own generation.
#[test]
fn v8_free_after_stage_is_deferred_two_generations() {
    let (store, mut fs, sink) = volume();
    let ino = create(&mut fs, "b");
    fs.write(ino, 0, &[7; 4096]).unwrap();
    fs.commit().unwrap();
    while cycle(&mut fs) {}
    create(&mut fs, "c");
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    let (staged, _) = fs.deferred_queue_depth();
    let blk = fs.debug_extent_blocks(ino).unwrap()[0];
    fs.write(ino, 0, &[8; 4096]).unwrap();
    let (all, _) = fs.deferred_queue_depth();
    assert!(all > staged);
    fs.write_sync(&p).unwrap();
    fs.finish_sync(p).unwrap();
    assert_eq!(fs.deferred_queue_depth(), (all - staged, staged));
    stored(&store);

    fs.commit().unwrap();
    let [newest, older] = sink.last_manifest().deferred_free;
    let has = |q: &[Range<u64>]| q.iter().any(|r| r.contains(&blk));
    assert!(has(&newest), "{blk} not in {newest:?}");
    assert!(!has(&older), "{blk} in {older:?}");
    stored(&store);
}

#[test]
fn bytes_written_during_a_failed_commit_stay_counted() {
    let (store, mut fs, _sink) = volume();
    let ino = create(&mut fs, "b");
    fs.write(ino, 0, &[1; 10 * 4096]).unwrap();
    let staged = fs.dirty_bytes();
    assert!(staged > 10 * 4096);
    store.fail_creates_after(0);
    assert!(fs.sync_txg().is_err());
    assert_eq!(fs.dirty_bytes(), staged);
    store.heal_creates();
    fs.write(ino, 0, &[2; 3 * 4096]).unwrap();
    let later = fs.dirty_bytes() - staged;
    assert!(later > 3 * 4096);
    assert!(fs.sync_txg().unwrap()); // the same commit
    assert_eq!(fs.dirty_bytes(), later);
    fs.commit().unwrap();
    assert_eq!(fs.dirty_bytes(), 0);
}

/// The server writes a commit through its handle, without the lock around
/// the `Fs`. A direct commit may come first and do all of it.
#[test]
fn handle_of_a_commit_that_was_made_directly_sends_nothing() {
    let store = Arc::new(MemObjectStore::new());
    let net = Arc::new(FaultBucket::new(store.clone()));
    let (mut fs, sink) = create_volume(net.clone(), "r", "v", "n1", 1 << 16).unwrap();
    create(&mut fs, "a");
    let p = fs.prepare_sync().unwrap().unwrap();
    let handle = fs.commit_handle(&p).unwrap();
    create(&mut fs, "b");
    fs.commit().unwrap();
    // The volume may even have moved on to another node.
    sink.begin_handoff("n2").unwrap();
    fs.commit().unwrap();
    assert!(sink.handed_off());
    let creates = net.calls(BucketOp::PutCreate);
    handle.write().unwrap();
    assert_eq!(net.calls(BucketOp::PutCreate), creates);
    assert!(!fs.finish_sync(p).unwrap());
    assert!(!fs.is_fenced());
    let stored = stored(&store);
    assert!(exists(&stored, "a") && exists(&stored, "b"));
}

#[test]
fn direct_commit_after_a_handle_failed() {
    let (store, mut fs, _sink) = volume();
    create(&mut fs, "b");
    let p = fs.prepare_sync().unwrap().unwrap();
    let handle = fs.commit_handle(&p).unwrap();
    assert!(fs.finish_sync(Arc::clone(&p)).is_err(), "not written");
    store.fail_creates_after(0);
    assert!(handle.write().is_err());
    store.heal_creates();
    assert!(fs.finish_sync(Arc::clone(&p)).is_err(), "not written");
    create(&mut fs, "c");
    let gen = fs.generation();
    fs.commit().unwrap();
    assert_eq!(fs.generation(), gen + 2);
    handle.write().unwrap();
    assert!(!fs.finish_sync(p).unwrap());
    let stored = stored(&store);
    assert!(exists(&stored, "b") && exists(&stored, "c"));
}

/// The handle makes the checks that the `Fs` makes.
#[test]
fn handle_refuses_what_the_fs_refuses() {
    // A change failed halfway before the write began.
    let (store, mut fs, sink) = volume();
    let ino = create(&mut fs, "b");
    fs.write(ino, 4096, &[1; 4096]).unwrap();
    fs.commit().unwrap();
    create(&mut fs, "c");
    let p = fs.prepare_sync().unwrap().unwrap();
    let handle = fs.commit_handle(&p).unwrap();
    let mut faults = FaultInjector::new();
    faults.fail_reads = true;
    fs.set_device_faults(faults);
    // Writes the first block, then fails to read the second.
    assert!(fs.write(ino, 0, &[2; 4096 + 5]).is_err());
    fs.clear_device_faults();
    let gen = sink.last_manifest().generation;
    assert!(matches!(handle.write(), Err(FsError::HalfApplied(_))));
    assert_eq!(sink.last_manifest().generation, gen);
    assert!(!exists(&stored(&store), "c"));

    // Another node took the volume over: the `Fs` learns it too.
    let (store, mut fs, _sink) = volume();
    create(&mut fs, "b");
    let p = fs.prepare_sync().unwrap().unwrap();
    let handle = fs.commit_handle(&p).unwrap();
    let _other = open_volume(store, "r", "v", "n2").unwrap();
    for _ in 0..2 {
        assert!(matches!(handle.write(), Err(FsError::Fenced)));
        assert!(fs.is_fenced());
    }
    assert!(matches!(fs.unlink(ROOT_INO, b"b"), Err(FsError::Fenced)));

    // A commit that another `Fs` staged.
    let (_, other, _sink) = volume();
    let handle = other.commit_handle(&p).unwrap();
    assert!(matches!(handle.write(), Err(FsError::Invalid(_))));
}
