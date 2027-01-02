//! A change that fails after its first step. No operation on a volume has one:
//! they read everything before it. So the failure is made.

use churnfs_core::engine::{Fs, ROOT_INO};

/// Call this first. It makes two snapshots and a commit.
pub fn prepare(fs: &mut Fs) -> u64 {
    let ino = fs.create(ROOT_INO, b"between", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, b"before").unwrap();
    fs.snapshot_create(b"first").unwrap();
    fs.write(ino, 0, b"between").unwrap();
    let second = fs.snapshot_create(b"second").unwrap();
    fs.commit().unwrap();
    second
}

/// Fail halfway. The snapshots are as before.
pub fn fail(fs: &mut Fs, second: u64) {
    let snaps = fs.snapshot_list().unwrap();
    assert_eq!(snaps.len(), 2);
    assert_eq!(snaps[1].0, second);
    assert!(fs.debug_fail_halfway().is_err());
    assert!(fs.check_writable().is_err(), "it did not begin");
}
