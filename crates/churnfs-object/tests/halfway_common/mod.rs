//! A change that fails after its first step. Files and directories have none:
//! they read everything before it. Deleting a snapshot reads the other ones
//! after it has removed its own record.

use churnfs_core::block::FaultInjector;
use churnfs_core::engine::{Fs, ROOT_INO};

/// Call this first. It makes two snapshots and a commit.
pub fn prepare(fs: &mut Fs) -> u64 {
    fs.snapshot_create(b"first").unwrap();
    let ino = fs.create(ROOT_INO, b"between", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, b"between").unwrap();
    let second = fs.snapshot_create(b"second").unwrap();
    fs.commit().unwrap();
    second
}

/// Delete the snapshot `second`, and fail to read the first one.
pub fn fail(fs: &mut Fs, second: u64) {
    // Only what is read before the first step is in memory.
    fs.set_node_cache_cap(1);
    let (ino, _) = fs
        .snapshot_lookup(second, ROOT_INO, b"between")
        .unwrap()
        .unwrap();
    assert_eq!(fs.snapshot_read(second, ino, 0, 7).unwrap(), b"between");
    assert_eq!(fs.snapshot_list().unwrap().len(), 2);
    let mut faults = FaultInjector::new();
    faults.fail_reads = true;
    fs.set_device_faults(faults);
    assert!(fs.snapshot_delete(second).is_err());
    assert!(fs.check_writable().is_err(), "it did not begin");
    fs.clear_device_faults();
}
