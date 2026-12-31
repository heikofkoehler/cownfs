//! A commit with nothing new to flush (an idle NFS COMMIT forces one with
//! `mark_txg_dirty`) still flips the superblock slot of an image. The
//! bitmap area of that slot must be current: with an older generation's
//! bitmap, a reopen sees live blocks as free and reuses them.

use churnfs_core::engine::{Fs, ROOT_INO};

#[test]
fn empty_commit_writes_the_bitmap() {
    let img = std::env::temp_dir().join(format!("churnfs-empty-commit-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);

    // Straight after format, before any other commit.
    let mut fs = Fs::format(&img, 4096).unwrap();
    fs.mark_txg_dirty();
    fs.commit().unwrap();
    drop(fs);
    let mut fs = Fs::open(&img).unwrap();
    fs.check().unwrap();

    let a = fs.create(ROOT_INO, b"a", 0o644, 0, 0).unwrap();
    let b = fs.create(ROOT_INO, b"b", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    let old = vec![0xaa; 64 * 1024];
    fs.write(a, 0, &old).unwrap();
    fs.commit().unwrap();

    // Nothing new: only the dirty mark forces this commit.
    fs.mark_txg_dirty();
    fs.commit().unwrap();
    drop(fs);

    // Writes after the reopen must not take blocks of "a".
    let mut fs = Fs::open(&img).unwrap();
    fs.write(b, 0, &vec![0xbb; 64 * 1024]).unwrap();
    fs.commit().unwrap();
    assert!(
        fs.read(a, 0, old.len()).unwrap() == old,
        "live data was overwritten"
    );
    fs.check().unwrap();

    drop(fs);
    let _ = std::fs::remove_file(&img);
    let _ = std::fs::remove_file(format!("{}.lock", img.display()));
}

/// A write that lands after an empty stage goes into that commit. Its
/// blocks are then committed and must not be overwritten in place.
#[test]
fn write_after_empty_stage_is_committed_once() {
    let img = std::env::temp_dir().join(format!("churnfs-empty-stage-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);
    let mut fs = Fs::format(&img, 4096).unwrap();
    let a = fs.create(ROOT_INO, b"a", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();

    fs.mark_txg_dirty();
    fs.commit_async().unwrap();
    fs.write(a, 0, b"committed").unwrap();
    let prepared = fs.prepare_sync().unwrap().unwrap();
    fs.write_sync(&prepared).unwrap();
    fs.finish_sync(prepared).unwrap();

    // Lost in the crash, and must leave the committed data alone.
    fs.write(a, 0, b"discarded").unwrap();
    drop(fs);

    let fs = Fs::open(&img).unwrap();
    assert_eq!(fs.read(a, 0, 9).unwrap(), b"committed");
    fs.check().unwrap();

    drop(fs);
    let _ = std::fs::remove_file(&img);
    let _ = std::fs::remove_file(format!("{}.lock", img.display()));
}
