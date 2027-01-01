//! P92: a change that waits for the object store stops nobody else
//! (docs/architecture.md, "Reads and the lock").

#[path = "common/mod.rs"]
mod common;

#[path = "common/cold.rs"]
mod cold;

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{FATTR4_MODE, FATTR4_SIZE, NFS4_OK, OPEN4_CREATE, UNCHECKED4, UNSTABLE4};
use churnfs_object::BucketOp;
use cold::{Rig, LEN, SLOW, SOON, TIMEOUT};
use common::{av_u32, av_u64, establish_client, Ops};

fn counter(r: &Rig, name: &str) -> u64 {
    let shared = &r.srv.shared;
    let text = shared.metrics.render(&shared.connections, &shared.throttle);
    let line = text.lines().find(|l| l.starts_with(name)).expect(name);
    line.split(' ').nth(1).unwrap().parse().unwrap()
}

/// What is in the volume afterwards, with nothing slow any more.
type Check = fn(&Rig);

fn find(r: &Rig, dir: u64, name: &[u8]) -> Option<u64> {
    let slot = r.srv.shared.slot();
    let fs = slot.fs.read().unwrap();
    fs.lookup(dir, name).unwrap().map(|(ino, _)| ino)
}

fn data(r: &Rig) -> Vec<u8> {
    let slot = r.srv.shared.slot();
    let fs = slot.fs.read().unwrap();
    fs.read(r.file.0, 0, 1 << 20).unwrap()
}

/// Each GET takes long. While the change waits for its first one, and for a
/// later one, others work on cached files.
fn a_cold_change_stops_nobody(what: &str, ops: impl FnOnce(&Rig) -> Ops, check: Check) {
    let r = Rig::new();
    let ops = ops(&r);
    r.net.set_delay(BucketOp::Get, SLOW);
    let before = r.gets();
    let answer = r.start(ops);
    r.wait_for_get(before);
    r.nobody_waits(what);
    // The next level of a tree, or the next tree.
    r.wait_for_get(r.gets());
    r.nobody_waits(what);
    assert!(answer.try_recv().is_err(), "{what} was not slow");
    r.net.heal();
    let (status, replies) = answer.recv_timeout(TIMEOUT).expect(what);
    assert_eq!(status, NFS4_OK, "{what}: {replies:?}");
    check(&r);
    let slot = r.srv.shared.slot();
    slot.fs.read().unwrap().check().unwrap();
    assert!(counter(&r, "churnfs_changes_again_total") > 1);
    assert_eq!(counter(&r, "churnfs_changes_under_lock_total"), 0);
}

#[test]
fn a_cold_write() {
    a_cold_change_stops_nobody(
        "WRITE",
        |r| {
            let mut ops = r.at(r.file.0);
            ops.write(4096, UNSTABLE4, &[9; 4096]);
            ops
        },
        |r| {
            let data = data(r);
            assert_eq!(data[4096..8192], [9; 4096]);
            assert_eq!((data[4095], data[8192], data.len()), (7, 7, LEN));
        },
    );
}

#[test]
fn a_cold_write_of_a_part_of_a_block() {
    a_cold_change_stops_nobody(
        "WRITE of a part",
        |r| {
            let mut ops = r.at(r.file.0);
            ops.write(100, UNSTABLE4, &[9; 5000]);
            ops
        },
        |r| {
            let data = data(r);
            assert_eq!(data[100..5100], [9; 5000]);
            assert_eq!((data[99], data[5100], data.len()), (7, 7, LEN));
        },
    );
}

#[test]
fn a_cold_chmod() {
    a_cold_change_stops_nobody(
        "SETATTR",
        |r| {
            let mut ops = r.at(r.file.0);
            ops.setattr(&[(FATTR4_MODE, av_u32(0o600))]);
            ops
        },
        |r| {
            let slot = r.srv.shared.slot();
            let fs = slot.fs.read().unwrap();
            assert_eq!(fs.getattr(r.file.0).unwrap().mode, 0o600);
        },
    );
}

#[test]
fn a_cold_truncate() {
    a_cold_change_stops_nobody(
        "SETATTR of the size",
        |r| {
            let mut ops = r.at(r.file.0);
            ops.setattr(&[(FATTR4_SIZE, av_u64(5000))]);
            ops
        },
        |r| assert_eq!(data(r), [7; 5000]),
    );
}

fn open(r: &Rig, name: &[u8]) -> Ops {
    let clientid = establish_client(&mut r.client(), b"opener");
    let mut ops = r.at(r.dir.0);
    let size = [(FATTR4_SIZE, av_u64(0))];
    let (read_write, by_name) = (3, 0);
    ops.open(
        clientid,
        b"o",
        read_write,
        OPEN4_CREATE,
        UNCHECKED4,
        &size,
        by_name,
        name,
    );
    ops
}

#[test]
fn a_cold_open_that_creates() {
    a_cold_change_stops_nobody(
        "OPEN that creates",
        |r| open(r, b"new"),
        |r| assert!(find(r, r.dir.0, b"new").is_some()),
    );
}

#[test]
fn a_cold_open_that_truncates() {
    a_cold_change_stops_nobody(
        "OPEN that truncates",
        |r| open(r, b"f500"),
        |r| assert!(data(r).is_empty()),
    );
}

#[test]
fn a_cold_mkdir() {
    a_cold_change_stops_nobody(
        "CREATE of a directory",
        |r| {
            let mut ops = r.at(r.dir.0);
            ops.create_dir(b"new", 0o755);
            ops
        },
        |r| assert!(find(r, r.dir.0, b"new").is_some()),
    );
}

#[test]
fn a_cold_symlink() {
    a_cold_change_stops_nobody(
        "CREATE of a symlink",
        |r| {
            let mut ops = r.at(r.dir.0);
            ops.create_symlink(b"new", b"target");
            ops
        },
        |r| assert!(find(r, r.dir.0, b"new").is_some()),
    );
}

#[test]
fn a_cold_link() {
    a_cold_change_stops_nobody(
        "LINK",
        |r| {
            let mut ops = r.at(r.file.0);
            ops.savefh();
            ops.putfh(&r.srv.uuid, r.dir.0);
            ops.link(b"new");
            ops
        },
        |r| assert_eq!(find(r, r.dir.0, b"new"), Some(r.file.0)),
    );
}

#[test]
fn a_cold_remove() {
    a_cold_change_stops_nobody(
        "REMOVE",
        |r| {
            let mut ops = r.at(r.dir.0);
            ops.remove(b"f500");
            ops
        },
        |r| assert!(find(r, r.dir.0, b"f500").is_none()),
    );
}

#[test]
fn a_cold_remove_of_a_directory() {
    a_cold_change_stops_nobody(
        "REMOVE of a directory",
        |r| {
            let mut ops = r.at(ROOT_INO);
            ops.remove(b"empty");
            ops
        },
        |r| assert!(find(r, ROOT_INO, b"empty").is_none()),
    );
}

fn rename(r: &Rig, to: &[u8]) -> Ops {
    let mut ops = r.at(r.dir.0);
    ops.savefh();
    ops.rename(b"f500", to);
    ops
}

#[test]
fn a_cold_rename() {
    a_cold_change_stops_nobody(
        "RENAME",
        |r| rename(r, b"new"),
        |r| {
            assert_eq!(find(r, r.dir.0, b"new"), Some(r.file.0));
            assert!(find(r, r.dir.0, b"f500").is_none());
        },
    );
}

#[test]
fn a_cold_rename_over_a_file() {
    a_cold_change_stops_nobody(
        "RENAME over a file",
        |r| rename(r, b"f900"),
        |r| {
            assert_eq!(find(r, r.dir.0, b"f900"), Some(r.file.0));
            assert!(find(r, r.dir.0, b"f500").is_none());
        },
    );
}

/// In an outage a change waits, and the others work on. It is made when the
/// store is back.
#[test]
fn a_change_waits_for_the_store_without_the_lock() {
    let r = Rig::new();
    r.net.set_down(true);
    let before = r.gets();
    let mut ops = r.at(r.dir.0);
    ops.remove(b"f500");
    let answer = r.start(ops);
    r.wait_for_get(before);
    r.nobody_waits("REMOVE in an outage");
    std::thread::sleep(SOON);
    r.nobody_waits("REMOVE in an outage");
    assert!(answer.try_recv().is_err(), "it did not wait");
    r.net.heal();
    let (status, replies) = answer.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(status, NFS4_OK, "{replies:?}");
    assert!(find(&r, r.dir.0, b"f500").is_none());
}
