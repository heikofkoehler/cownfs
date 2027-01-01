//! P91: a request that waits for the object store to read stops nobody else
//! (docs/architecture.md, "Reads and the lock").

#[path = "common/mod.rs"]
mod common;

#[path = "common/cold.rs"]
mod cold;

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{FileHandle, FATTR4_SIZE, NFS4ERR_DELAY, NFS4_OK, UNSTABLE4};
use churnfs_nfs::xdr::Writer;
use churnfs_object::{BucketOp, Fault};
use cold::{Rig, COLD, LEN, SLOW, SOON, TIMEOUT};
use common::{Ops, Reply};

fn a_cold_read_stops_nobody(what: &str, ops: impl FnOnce(&Rig) -> Ops) {
    let r = Rig::new();
    let ops = ops(&r);
    r.net.set_delay(BucketOp::Get, SLOW);
    let before = r.gets();
    let answer = r.start(ops);
    r.wait_for_get(before);
    r.nobody_waits(what);
    assert!(answer.try_recv().is_err(), "{what} was not slow");
    r.net.heal();
    let (status, replies) = answer.recv_timeout(TIMEOUT).expect(what);
    assert_eq!(status, NFS4_OK, "{what}: {replies:?}");
    match (what, replies.last().unwrap()) {
        ("READ", Reply::Read { data, .. }) => assert_eq!(data, &[7; LEN]),
        ("READLINK", Reply::Link(to)) => assert_eq!(to, b"target"),
        ("READDIR", Reply::Dir { entries, .. }) => assert!(entries.len() > 10),
        ("READ" | "READLINK" | "READDIR", r) => panic!("{what}: {r:?}"),
        _ => {}
    }
}

#[test]
fn a_cold_read_data() {
    a_cold_read_stops_nobody("READ", |r| {
        let mut ops = r.at(r.file.0);
        ops.read(0, LEN as u32);
        ops
    });
}

#[test]
fn a_cold_readdir() {
    a_cold_read_stops_nobody("READDIR", |r| {
        let mut ops = r.at(r.dir.0);
        ops.readdir(0, 8192, &[FATTR4_SIZE]);
        ops
    });
}

#[test]
fn a_cold_lookup() {
    a_cold_read_stops_nobody("LOOKUP", |r| {
        let mut ops = r.at(r.dir.0);
        ops.lookup(b"f500");
        ops
    });
}

#[test]
fn a_cold_getattr() {
    a_cold_read_stops_nobody("GETATTR", |r| {
        let mut ops = r.at(r.file.0);
        ops.getattr(&[FATTR4_SIZE]);
        ops
    });
}

#[test]
fn a_cold_readlink() {
    a_cold_read_stops_nobody("READLINK", |r| {
        let mut ops = r.at(r.link.0);
        ops.readlink();
        ops
    });
}

#[test]
fn a_cold_access() {
    a_cold_read_stops_nobody("ACCESS", |r| {
        let mut ops = r.at(r.file.0);
        ops.access(1);
        ops
    });
}

/// A handle with a generation is compared with the inode.
#[test]
fn a_cold_putfh() {
    a_cold_read_stops_nobody("PUTFH", |r| {
        assert_ne!(r.file.1, 0);
        let mut fh = Writer::new();
        FileHandle {
            fs_uuid: r.srv.uuid,
            inode: r.file.0,
            gen: r.file.1,
        }
        .encode(&mut fh);
        let mut ops = Ops::new();
        ops.putfh_raw(fh.bytes());
        ops
    });
}

#[test]
fn a_cold_read_data_in_a_snapshot() {
    a_cold_read_stops_nobody("READ", |r| {
        let mut ops = r.at(ROOT_INO);
        for name in [&b".snapshots"[..], b"s", b"cold", b"f500"] {
            ops.lookup(name);
        }
        ops.read(0, LEN as u32);
        ops
    });
}

#[test]
fn a_cold_readdir_in_a_snapshot() {
    a_cold_read_stops_nobody("READDIR", |r| {
        let mut ops = r.at(ROOT_INO);
        for name in [&b".snapshots"[..], b"s", b"cold"] {
            ops.lookup(name);
        }
        ops.readdir(0, 8192, &[FATTR4_SIZE]);
        ops
    });
}

/// After a change a request cannot end with NFS4ERR_DELAY. It waits for the
/// store, and the others work on.
#[test]
fn a_read_after_a_change_waits_without_the_lock() {
    let r = Rig::new();
    let mut ops = r.at(r.warm);
    ops.write(0, UNSTABLE4, &[3; 4096]);
    ops.putfh(&r.srv.uuid, r.file.0);
    ops.read(0, LEN as u32);
    r.net.set_down(true);
    let before = r.gets();
    let answer = r.start(ops);
    r.wait_for_get(before);
    r.nobody_waits("READ after a change");
    std::thread::sleep(SOON);
    r.nobody_waits("READ after a change");
    assert!(answer.try_recv().is_err(), "it did not wait");
    // One that only reads is told to come again.
    let mut ops = r.at(r.file.0);
    ops.getattr(&[FATTR4_SIZE]);
    assert_eq!(r.client().call(b"read", ops).0, NFS4ERR_DELAY);
    r.net.heal();
    let (status, replies) = answer.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(status, NFS4_OK, "{replies:?}");
    let Some(Reply::Read { data, .. }) = replies.last() else {
        panic!("{replies:?}");
    };
    assert_eq!(data, &[7; LEN]);
}

/// A listing for which a GET fails is no listing, never a shorter one.
#[test]
fn a_listing_is_whole_or_an_error() {
    let r = Rig::new();
    let mut c = r.client();
    let list = || {
        let mut ops = r.at(r.dir.0);
        ops.readdir(0, 1 << 20, &[FATTR4_SIZE]);
        ops
    };
    let forget = || {
        let slot = r.srv.shared.slot();
        slot.fs.read().unwrap().set_node_cache_cap(1);
        slot.fs.read().unwrap().set_node_cache_cap(100_000);
    };
    let (mut delayed, mut n) = (0, 1);
    loop {
        forget();
        let before = r.gets();
        r.net.fail_nth(BucketOp::Get, "/seg/", n, Fault::Before);
        let (status, replies) = c.call(b"list", list());
        let made = (r.gets() - before) as usize;
        r.net.heal();
        if status == NFS4ERR_DELAY {
            delayed += 1;
        } else {
            let Some(Reply::Dir { entries, eof, .. }) = replies.last() else {
                panic!("{status} {replies:?}");
            };
            assert_eq!((entries.len(), *eof), (COLD + 1, true), "GET {n}");
        }
        if made < n {
            break;
        }
        n += 5;
    }
    assert!(delayed > 3, "{delayed}");
}
