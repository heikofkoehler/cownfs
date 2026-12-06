//! Snapshots must survive a close/reopen of the image.
//!
//! Regression: refcounts of committed nodes are not rewritten on disk, so a
//! snapshot's pin on a committed tree root existed only in memory. After a
//! reopen, the live tree's next copy-on-write dropped the shared root to
//! refcount 0 and freed it; once the deferred free matured (a few commits)
//! the block was reused and reading the snapshot failed with
//! `Corrupt { what: "stale NodeId generation" }` (or returned wrong data).

use cownfs_core::engine::{Fs, ROOT_INO};
use std::path::PathBuf;

fn tmp_img(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!(
        "cownfs-snap-reopen-{tag}-{}-{}.img",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&p);
    p
}

fn write_file(fs: &mut Fs, name: &[u8], data: &[u8]) {
    let _ = fs.unlink(ROOT_INO, name);
    let ino = fs.create(ROOT_INO, name, 0o644, 0, 0).expect("create");
    fs.write(ino, 0, data).expect("write");
    fs.commit().expect("commit");
}

/// Read `name` from the snapshot's root directory.
fn snap_file(fs: &Fs, snap: u64, name: &[u8]) -> Vec<u8> {
    let (ino, _) = fs
        .snapshot_lookup(snap, ROOT_INO, name)
        .expect("snapshot lookup")
        .expect("file present in snapshot");
    fs.snapshot_read(snap, ino, 0, 1 << 16)
        .expect("snapshot read")
}

/// Snapshot, reopen, then enough commits for the deferred frees to mature
/// and blocks to be reused; the snapshot must read back unchanged.
#[test]
fn snapshot_survives_reopen_and_commits() {
    for commits in [1, 3, 8] {
        let img = tmp_img(&format!("c{commits}"));
        let s0 = {
            let mut fs = Fs::format(&img, 4096).unwrap();
            fs.commit().unwrap();
            write_file(&mut fs, b"alpha", b"alpha-v1");
            write_file(&mut fs, b"beta", b"beta-v1");
            let s0 = fs.snapshot_create(b"s0").unwrap();
            fs.commit().unwrap();
            s0
        };
        {
            let mut fs = Fs::open(&img).unwrap();
            write_file(&mut fs, b"alpha", b"alpha-v2-longer");
            fs.unlink(ROOT_INO, b"beta").unwrap();
            fs.commit().unwrap();
            for i in 0..commits {
                write_file(&mut fs, format!("f{i}").as_bytes(), b"x");
            }
        }
        // Cold cache: everything comes from disk.
        let mut fs = Fs::open(&img).unwrap();
        assert_eq!(
            snap_file(&fs, s0, b"alpha"),
            b"alpha-v1",
            "commits={commits}"
        );
        assert_eq!(snap_file(&fs, s0, b"beta"), b"beta-v1", "commits={commits}");
        assert_eq!(fs.snapshot_readdir(s0, ROOT_INO).unwrap().len(), 2);
        // Incremental-backup diff walks the snapshot's trees too.
        let old = fs.snapshot_roots(s0).unwrap();
        fs.diff_roots(&old).expect("diff against snapshot");
        fs.check().expect("fsck after reopen");
        drop(fs);
        let _ = std::fs::remove_file(&img);
    }
}

/// Sharing must also be right after the live tree has already CoW-copied
/// away from the snapshot before the close: then the stale counts are on
/// interior nodes, not just the pinned root.
#[test]
fn snapshot_survives_cow_before_and_after_reopen() {
    let img = tmp_img("cow");
    let mut fs = Fs::format(&img, 8192).unwrap();
    fs.commit().unwrap();
    // Enough files for multi-level trees.
    for i in 0..300u32 {
        let ino = fs
            .create(ROOT_INO, format!("n{i:04}").as_bytes(), 0o644, 0, 0)
            .unwrap();
        fs.write(ino, 0, format!("v1-{i}").as_bytes()).unwrap();
    }
    fs.commit().unwrap();
    let s0 = fs.snapshot_create(b"s0").unwrap();
    fs.commit().unwrap();
    // CoW one corner of the tree in this session (the path to it stops
    // being shared; the rest of the tree stays shared with s0)...
    for i in 0..12u32 {
        write_file(&mut fs, format!("n{i:04}").as_bytes(), b"v2");
    }
    drop(fs);
    // ...and more after the reopen, then delete the snapshot.
    let mut fs = Fs::open(&img).unwrap();
    for i in (3..300u32).step_by(5) {
        write_file(&mut fs, format!("n{i:04}").as_bytes(), b"v3");
    }
    for i in 0..300u32 {
        let want = format!("v1-{i}");
        assert_eq!(
            snap_file(&fs, s0, format!("n{i:04}").as_bytes()),
            want.as_bytes()
        );
    }
    fs.check().expect("fsck with snapshot");
    fs.snapshot_delete(s0).unwrap();
    fs.commit().unwrap();
    fs.check().expect("fsck after snapshot delete");
    drop(fs);
    let fs = Fs::open(&img).unwrap();
    fs.check().expect("fsck after reopen");
    drop(fs);
    let _ = std::fs::remove_file(&img);
}
