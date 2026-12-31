//! At most one commit is in flight between its phases (stage, write,
//! finish), and it commits exactly what was staged. File images; the
//! object-volume twin is churnfs-object/tests/txg_race.rs.
//!
//! "Crash" means: drop the Fs without another commit and reopen the image.

use churnfs_core::engine::{FaultPoint, Fs, FsError, SetAttrs, ROOT_INO};
use std::path::{Path, PathBuf};

/// A temp image path that cleans up after itself, also when a test fails.
struct Image(PathBuf);

impl Image {
    /// Formatted, with 200 committed files.
    fn new(name: &str) -> Image {
        let path =
            std::env::temp_dir().join(format!("churnfs-txgrace-{name}-{}.img", std::process::id()));
        let img = Image(path);
        img.remove();
        let mut fs = Fs::format(&img.0, 4096).unwrap();
        create_many(&mut fs, "s");
        fs.commit().unwrap();
        img
    }

    fn open(&self) -> Fs {
        Fs::open(&self.0).expect("open after crash")
    }

    fn remove(&self) {
        let lock = format!("{}.lock", self.0.display());
        for p in [self.0.as_path(), Path::new(&lock)] {
            let _ = std::fs::remove_file(p);
        }
    }
}

impl Drop for Image {
    fn drop(&mut self) {
        self.remove();
    }
}

fn create(fs: &mut Fs, name: &str) -> u64 {
    fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap()
}

fn create_many(fs: &mut Fs, prefix: &str) {
    for i in 0..200 {
        create(fs, &format!("{prefix}{i}"));
    }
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
fn i1_commit_during_upload_is_not_lost() {
    let img = Image::new("i1");
    let mut fs = img.open();
    create(&mut fs, "b");
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    assert!(fs.commit_handle(&p).is_none(), "the write needs the Fs");
    create(&mut fs, "c");
    let id = fs.commit_async().unwrap();
    fs.write_sync(&p).unwrap();
    fs.finish_sync(p).unwrap();
    while cycle(&mut fs) {}
    fs.txg().wait(id).unwrap();
    drop(fs);
    assert!(exists(&img.open(), "c"), "acknowledged but lost");
}

#[test]
fn i2_write_between_stage_and_prepare_keeps_image_consistent() {
    let img = Image::new("i2");
    let mut fs = img.open();
    create(&mut fs, "b");
    fs.commit_async().unwrap();
    create_many(&mut fs, "c");
    let p = fs.prepare_sync().unwrap().unwrap();
    fs.write_sync(&p).unwrap();
    fs.finish_sync(p).unwrap();
    drop(fs);
    img.open().check().expect("check after crash");
}

#[test]
fn i3_commit_during_write_keeps_bitmap() {
    let img = Image::new("i3");
    let mut fs = img.open();
    create(&mut fs, "b");
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    create_many(&mut fs, "c");
    fs.commit_async().unwrap();
    fs.write_sync(&p).unwrap();
    fs.finish_sync(p).unwrap();
    drop(fs);
    img.open().check().expect("check after crash");
}

#[test]
fn i4_direct_commit_between_phases_is_not_undone() {
    let img = Image::new("i4");
    let mut fs = img.open();
    create(&mut fs, "b");
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    create(&mut fs, "c");
    fs.commit().unwrap();
    fs.write_sync(&p).unwrap();
    fs.finish_sync(p).unwrap();
    drop(fs);
    assert!(exists(&img.open(), "c"), "commit() undone");
}

#[test]
fn i5_failed_stage_is_staged_again() {
    // AfterFlush stands for an I/O error before the bitmap write.
    for point in [FaultPoint::AfterFlush, FaultPoint::AfterBitmap] {
        let img = Image::new("i5");
        let mut fs = img.open();
        create_many(&mut fs, "c");
        let id = fs.mark_txg_dirty(); // FILE_SYNC
        fs.set_fault_point(point);
        assert!(fs.commit_async().is_err());
        fs.commit_async().unwrap();
        assert!(fs.sync_txg().unwrap());
        fs.txg().wait(id).unwrap();
        drop(fs);
        let fs = img.open();
        fs.check().expect("check after crash");
        assert!(exists(&fs, "c199"), "{point:?}: acknowledged but lost");
    }
}

/// The same without a ticket before the failure: the trees are clean
/// afterwards, and only the failure says that there is something to commit.
#[test]
fn failed_stage_is_not_acknowledged_by_an_empty_cycle() {
    for point in [FaultPoint::AfterFlush, FaultPoint::AfterBitmap] {
        let img = Image::new("empty-cycle");
        let mut fs = img.open();
        create(&mut fs, "c");
        fs.set_fault_point(point);
        assert!(fs.commit_async().is_err());
        let id = fs.commit_async().unwrap();
        cycle(&mut fs);
        fs.txg().wait(id).unwrap();
        drop(fs);
        assert!(exists(&img.open(), "c"), "{point:?}: acknowledged but lost");
    }
}

/// A failed write is retried with what was staged, not with later changes.
#[test]
fn retry_writes_the_staged_state() {
    let img = Image::new("retry");
    let mut fs = img.open();
    let ino = create(&mut fs, "b");
    fs.write(ino, 0, b"staged").unwrap();
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    fs.set_fault_point(FaultPoint::AfterSync);
    assert!(fs.write_sync(&p).is_err());

    fs.write(ino, 0, b"later!").unwrap();
    create_many(&mut fs, "c");
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    fs.write_sync(&p).unwrap();
    assert!(fs.finish_sync(p).unwrap());
    drop(fs);

    let fs = img.open();
    assert_eq!(fs.read(ino, 0, 6).unwrap(), b"staged");
    assert!(!exists(&fs, "c0"));
    fs.check().unwrap();
}

#[test]
fn quota_table_matches_the_commit() {
    let img = Image::new("quota");
    let mut fs = img.open();
    let ino = fs.create(ROOT_INO, b"q", 0o644, 1000, 1000).unwrap();
    fs.write(ino, 0, &[1; 4096]).unwrap();
    let committed = fs.quota_usage(1000);
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    fs.write(ino, 0, &[2; 10 * 4096]).unwrap();
    assert_ne!(fs.quota_usage(1000), committed);
    fs.write_sync(&p).unwrap();
    fs.finish_sync(p).unwrap();
    drop(fs);
    assert_eq!(img.open().quota_usage(1000), committed);
}

#[test]
fn finish_of_a_completed_commit_is_a_no_op() {
    let img = Image::new("late-finish");
    let mut fs = img.open();
    let ino = create(&mut fs, "b");
    fs.write(ino, 0, b"one").unwrap();
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    fs.write_sync(&p).unwrap();
    assert!(fs.finish_sync(p.clone()).unwrap());

    fs.write(ino, 0, b"two").unwrap(); // frees a block
    let state = |fs: &Fs| (fs.generation(), fs.sync_count(), fs.deferred_queue_depth());
    let before = state(&fs);
    assert!(!fs.finish_sync(p).unwrap());
    assert_eq!(state(&fs), before);
}

/// Cluster mode swaps the served Fs, so a commit can meet the wrong one.
#[test]
fn commit_of_another_fs_is_refused() {
    let (img_a, img_b) = (Image::new("other-a"), Image::new("other-b"));
    let (mut a, mut b) = (img_a.open(), img_b.open());
    create(&mut a, "a");
    a.commit_async().unwrap();
    let p = a.prepare_sync().unwrap().unwrap();
    let gen = b.generation();
    assert!(matches!(b.write_sync(&p), Err(FsError::Invalid(_))));
    assert!(!b.finish_sync(p).unwrap());
    assert_eq!(b.generation(), gen);
    drop(b);
    assert!(!exists(&img_b.open(), "a"));
}

/// It writes the slot that the commit in flight owns.
#[test]
fn apply_incremental_is_refused_during_a_commit() {
    let img = Image::new("apply");
    let mut fs = img.open();
    create(&mut fs, "b");
    fs.commit_async().unwrap();
    let roots = fs.roots();
    let r = fs.apply_incremental(&roots, &roots, [1; 4], 1000, 1, &[]);
    assert!(matches!(r, Err(FsError::Invalid(_))), "{r:?}");
    assert!(fs.sync_txg().unwrap());
    fs.check().unwrap();
}

/// Create "b" with one committed data block and drain the deferred frees.
/// Then stage a commit, and return it with the inode of "b".
fn stage_after_drain(fs: &mut Fs) -> (u64, std::sync::Arc<churnfs_core::engine::PreparedCommit>) {
    let ino = create(fs, "b");
    fs.write(ino, 0, &[7; 4096]).unwrap();
    fs.commit().unwrap();
    while cycle(fs) {}
    create(fs, "c");
    fs.commit_async().unwrap();
    (ino, fs.prepare_sync().unwrap().unwrap())
}

/// The staged generation still uses a block freed after the stage.
#[test]
fn i6_free_after_stage_is_deferred_two_generations() {
    let img = Image::new("i6");
    let mut fs = img.open();
    let (ino, p) = stage_after_drain(&mut fs);
    let (staged, _) = fs.deferred_queue_depth();
    fs.write(ino, 0, &[8; 4096]).unwrap();
    let (all, _) = fs.deferred_queue_depth();
    assert!(all > staged);
    fs.write_sync(&p).unwrap();
    fs.finish_sync(p).unwrap();
    assert_eq!(fs.deferred_queue_depth(), (all - staged, staged));
    fs.commit().unwrap();
    fs.check().unwrap();
}

#[test]
fn bytes_written_after_staging_stay_counted() {
    let img = Image::new("dirty-bytes");
    let mut fs = img.open();
    let ino = create(&mut fs, "b");
    fs.write(ino, 0, &[1; 10 * 4096]).unwrap();
    fs.commit_async().unwrap();
    let p = fs.prepare_sync().unwrap().unwrap();
    let staged = fs.dirty_bytes();
    assert!(staged >= 10 * 4096);
    fs.write(ino, 0, &[2; 3 * 4096]).unwrap();
    let later = fs.dirty_bytes() - staged;
    assert!(later >= 3 * 4096);
    fs.write_sync(&p).unwrap();
    fs.finish_sync(p).unwrap();
    assert_eq!(fs.dirty_bytes(), later);
    fs.commit().unwrap();
    assert_eq!(fs.dirty_bytes(), 0);
}

/// A changed tree node counts as one block, once per commit, and not any
/// more when it is freed.
#[test]
fn changed_metadata_is_counted() {
    let img = Image::new("dirty-nodes");
    let mut fs = img.open();
    fs.commit().unwrap();
    assert_eq!(fs.dirty_bytes(), 0);
    let mut last = 0;
    for i in 0..2000 {
        fs.mkdir(ROOT_INO, format!("d{i}").as_bytes(), 0o755, 0, 0)
            .unwrap();
        let now = fs.dirty_bytes();
        assert!(now >= last && now % 4096 == 0, "{last} {now}");
        last = now;
    }
    // The nodes themselves are the least that is in memory.
    let created = last / 4096;
    assert!((100..2000).contains(&created), "{created} nodes");
    // The same nodes are changed again.
    fs.setattr(
        ROOT_INO,
        &SetAttrs {
            mode: Some(0o700),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(fs.dirty_bytes(), last);
    for i in 0..2000 {
        fs.rmdir(ROOT_INO, format!("d{i}").as_bytes()).unwrap();
    }
    let left = fs.dirty_bytes();
    assert!(left < last / 10, "{left} of {last}");
    fs.commit().unwrap();
    assert_eq!(fs.dirty_bytes(), 0);

    // Removing what is committed changes nodes too.
    let ino = create(&mut fs, "f");
    fs.commit().unwrap();
    fs.getattr(ino).unwrap();
    assert_eq!(fs.dirty_bytes(), 0);
    fs.unlink(ROOT_INO, b"f").unwrap();
    assert!(fs.dirty_bytes() >= 2 * 4096);
    fs.commit().unwrap();
    assert_eq!(fs.dirty_bytes(), 0);
    fs.check().unwrap();
}

#[test]
fn bytes_written_during_a_failed_commit_stay_counted() {
    let img = Image::new("dirty-bytes-retry");
    let mut fs = img.open();
    let ino = create(&mut fs, "b");
    fs.write(ino, 0, &[1; 10 * 4096]).unwrap();
    // A failed stage commits nothing, so it must not change the count.
    let staged = fs.dirty_bytes();
    assert!(staged >= 10 * 4096);
    fs.set_fault_point(FaultPoint::AfterBitmap);
    assert!(fs.commit_async().is_err());
    assert_eq!(fs.dirty_bytes(), staged);
    fs.set_fault_point(FaultPoint::AfterSync);
    assert!(fs.sync_txg().is_err());
    fs.write(ino, 0, &[2; 3 * 4096]).unwrap();
    let later = fs.dirty_bytes() - staged;
    assert!(later >= 3 * 4096);
    assert!(fs.sync_txg().unwrap()); // the same commit
    assert_eq!(fs.dirty_bytes(), later);
    fs.commit().unwrap();
    assert_eq!(fs.dirty_bytes(), 0);
}
