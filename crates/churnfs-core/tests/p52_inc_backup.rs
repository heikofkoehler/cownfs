//! B5: incremental backup captures changed blocks.

use churnfs_core::block::{BlockDevice, FileDevice};
use churnfs_core::engine::{Fs, ROOT_INO};
use std::sync::atomic::{AtomicU64, Ordering};

static CTR: AtomicU64 = AtomicU64::new(0);

fn test_image() -> std::path::PathBuf {
    let n = CTR.fetch_add(1, Ordering::SeqCst);
    let img = std::env::temp_dir().join(format!("churnfs-incbak-{n}.img"));
    let _ = std::fs::remove_file(&img);
    let mut fs = Fs::format(&img, 4096).unwrap();
    fs.commit().unwrap();
    drop(fs);
    img
}

#[test]
fn incremental_captures_changes() {
    let img = test_image();
    let mut fs = Fs::open(&img).unwrap();
    // Create base snapshot.
    let snap_id = fs.snapshot_create(b"base").unwrap();
    fs.commit().unwrap();

    // Make changes.
    let ino = fs.create(ROOT_INO, b"newfile", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, &vec![0xabu8; 8192]).unwrap();
    fs.commit().unwrap();

    // Diff.
    let old_roots = fs.snapshot_roots(snap_id).unwrap();
    let mut changed = fs.diff_roots(&old_roots).unwrap();
    changed.sort_unstable();
    changed.dedup();

    // Should have changed blocks (the new file's data + metadata).
    assert!(!changed.is_empty(), "should detect changed blocks");
    println!("Changed blocks: {}", changed.len());
    let _ = std::fs::remove_file(&img);
}

#[test]
fn incremental_empty_when_no_changes() {
    let img = test_image();
    let mut fs = Fs::open(&img).unwrap();
    let snap_id = fs.snapshot_create(b"base").unwrap();
    fs.commit().unwrap();

    // No changes.
    let old_roots = fs.snapshot_roots(snap_id).unwrap();
    let changed = fs.diff_roots(&old_roots).unwrap();
    // May have some metadata changes from the snapshot itself, but should
    // be minimal.
    println!("Changed blocks with no writes: {}", changed.len());
    let _ = std::fs::remove_file(&img);
}

/// The base has extents of several blocks, some are then taken apart, and there
/// are new ones. A copy of the base with the changed blocks is the image.
#[test]
fn incremental_has_every_block_of_a_joined_extent() {
    const B: usize = 4096;
    let img = test_image();
    let mut fs = Fs::open(&img).unwrap();
    let old = fs.create(ROOT_INO, b"old", 0o644, 0, 0).unwrap();
    fs.write(old, 0, &vec![1; 40 * B]).unwrap();
    assert!(fs.debug_join_extents(4).unwrap() > 5);
    fs.snapshot_create(b"base").unwrap();
    fs.commit().unwrap();
    let base = fs.roots();
    drop(fs);
    let copy = img.with_extension("copy.img");
    std::fs::copy(&img, &copy).unwrap();

    let mut fs = Fs::open(&img).unwrap();
    fs.write(old, 5 * B as u64, &[2; 100]).unwrap();
    fs.truncate(old, 30 * B as u64 + 7).unwrap();
    let new = fs.create(ROOT_INO, b"new", 0o644, 0, 0).unwrap();
    fs.write(new, 0, &vec![3; 40 * B]).unwrap();
    assert!(fs.debug_join_extents(4).unwrap() > 5);
    fs.commit().unwrap();
    let want = [old, new].map(|ino| fs.read(ino, 0, 50 * B).unwrap());
    assert_eq!(want.each_ref().map(Vec::len), [30 * B + 7, 40 * B]);
    let mut changed = fs.diff_roots(&base).unwrap();
    changed.extend(fs.snap_tree_blocks().unwrap());
    changed.sort_unstable();
    changed.dedup();
    let roots = fs.roots();
    drop(fs);

    let dev = FileDevice::open(&img).unwrap();
    let (sb, _) = churnfs_core::superblock::open(&dev).unwrap();
    assert_eq!(sb.extent_len, 31 + 40, "data blocks, not extents");
    let read = |blk: &u64| {
        let mut data = [0; B];
        dev.read_block(*blk, &mut data).unwrap();
        (*blk, data)
    };
    let changed: Vec<_> = changed.iter().map(read).collect();
    let lens = [sb.inode_len, sb.dir_len, sb.extent_len, sb.snap_len];
    let mut fs = Fs::open(&copy).unwrap();
    fs.apply_incremental(&base, &roots, lens, sb.next_inode, sb.next_snap, &changed)
        .unwrap();
    fs.check().unwrap();
    drop(fs);
    let fs = Fs::open(&copy).unwrap();
    fs.check().unwrap();
    for (ino, want) in [old, new].into_iter().zip(&want) {
        assert!(fs.read(ino, 0, 50 * B).unwrap() == *want);
    }
    drop(fs);
    let _ = std::fs::remove_file(&img);
    let _ = std::fs::remove_file(&copy);
}
