//! A change that fails after its first step. Files and directories have none:
//! they read everything before it. Deleting a snapshot reads the tree nodes
//! that only this snapshot has after it has removed its record.

use churnfs_core::block::FaultInjector;
use churnfs_core::engine::{Fs, ROOT_INO};

/// Call this first. It makes two snapshots and a commit.
pub fn prepare(fs: &mut Fs) -> u64 {
    let ino = fs.create(ROOT_INO, b"between", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, b"before").unwrap();
    fs.snapshot_create(b"first").unwrap();
    fs.write(ino, 0, b"between").unwrap();
    // Several nodes of inodes that only the second snapshot has.
    let names = (0..100).map(|i| format!("only-{i}"));
    for name in names.clone() {
        let name = name.as_bytes();
        fs.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
    }
    let second = fs.snapshot_create(b"second").unwrap();
    for name in names {
        fs.unlink(ROOT_INO, name.as_bytes()).unwrap();
    }
    fs.commit().unwrap();
    second
}

/// Delete the snapshot `second`, and fail to read its inodes.
pub fn fail(fs: &mut Fs, second: u64) {
    // Only what is read before the first step is in memory.
    fs.set_node_cache_cap(1);
    fs.set_node_cache_cap(1000);
    let snaps = fs.snapshot_list().unwrap();
    assert_eq!(snaps.len(), 2);
    for (id, want) in snaps.iter().zip([&b"before"[..], b"between"]) {
        let found = fs.snapshot_lookup(id.0, ROOT_INO, b"between");
        let (ino, _) = found.unwrap().unwrap();
        assert_eq!(fs.snapshot_read(id.0, ino, 0, 7).unwrap(), want);
        fs.read(ino, 0, 7).unwrap();
    }
    let mut faults = FaultInjector::new();
    faults.fail_reads = true;
    fs.set_device_faults(faults);
    assert!(fs.snapshot_delete(second).is_err());
    assert!(fs.check_writable().is_err(), "it did not begin");
    fs.clear_device_faults();
}
