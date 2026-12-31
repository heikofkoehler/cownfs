//! P67: compounds the Linux kernel NFSv4.0 client sends, captured from the
//! Compose e2e suite (`e2e/`). Each test covers a server bug that the
//! userspace test client never triggered:
//!
//! - CREATE must leave the current FH at the new object (§16.4.4). Linux
//!   sends PUTFH, CREATE, GETFH, GETATTR; when the FH stayed at the parent,
//!   the client aliased the new dir to its parent and mkdir failed ELOOP.
//! - OPEN(UNCHECKED4) carries SIZE=0 in createattrs for `O_CREAT|O_TRUNC`
//!   (every `echo > file`); it was rejected with NFS4ERR_INVAL.
//! - OPEN(EXCLUSIVE4) for `O_CREAT|O_EXCL` (`cp`, many editors) returned
//!   NFS4ERR_NOTSUPP (ENOTSUPP 524 in userspace).
//! - SETATTR with time_access_set/time_modify_set (`touch`, and the client's
//!   follow-up after an EXCLUSIVE4 create) failed to decode.

#[path = "common/mod.rs"]
mod common;

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::*;
use common::{
    attr_time, attr_u32, attr_u64, av_u64, establish_client, spawn_server, NfsClient, Ops, Reply,
};

fn fh_of(r: &Reply) -> u64 {
    match r {
        Reply::Fh(fh) => fh.inode,
        r => panic!("expected Fh, got {r:?}"),
    }
}

fn attrs_of(r: &Reply) -> &[(u32, Vec<u8>)] {
    match r {
        Reply::Attrs(a) => a,
        r => panic!("expected Attrs, got {r:?}"),
    }
}

fn settime_server() -> Vec<u8> {
    SET_TO_SERVER_TIME4.to_be_bytes().to_vec()
}

fn settime_client(secs: i64) -> Vec<u8> {
    let mut v = SET_TO_CLIENT_TIME4.to_be_bytes().to_vec();
    v.extend_from_slice(&secs.to_be_bytes());
    v.extend_from_slice(&0u32.to_be_bytes());
    v
}

/// Linux mkdir: PUTFH, CREATE(NF4DIR), GETFH, GETATTR. GETFH/GETATTR must
/// describe the new directory, and a second CREATE in the same compound
/// lands inside it.
#[test]
fn create_dir_sets_current_fh_to_new_dir() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);

    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.create_dir(b"d1", 0o755);
    ops.getfh();
    ops.getattr(&[FATTR4_TYPE, FATTR4_FILEID, FATTR4_MODE]);
    ops.create_dir(b"d2", 0o700);
    ops.getfh();
    let res = c.check_ok(b"linux-mkdir", ops);

    let d1 = fh_of(&res[2]);
    assert_ne!(d1, ROOT_INO, "GETFH after CREATE returned the parent");
    let a = attrs_of(&res[3]);
    assert_eq!(attr_u32(a, FATTR4_TYPE), NF4DIR);
    assert_eq!(attr_u64(a, FATTR4_FILEID), d1);
    assert_eq!(attr_u32(a, FATTR4_MODE) & 0o7777, 0o755);
    let d2 = fh_of(&res[5]);
    assert_ne!(d2, d1);

    // d2 is inside d1, not the root.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.lookup(b"d1");
    ops.lookup(b"d2");
    ops.getfh();
    let res = c.check_ok(b"lookup-nested", ops);
    assert_eq!(fh_of(&res[3]), d2);
}

#[test]
fn create_symlink_sets_current_fh_to_new_link() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);

    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.create_symlink(b"ln", b"target");
    ops.getfh();
    ops.getattr(&[FATTR4_TYPE]);
    let res = c.check_ok(b"linux-symlink", ops);
    assert_ne!(fh_of(&res[2]), ROOT_INO);
    assert_eq!(attr_u32(attrs_of(&res[3]), FATTR4_TYPE), NF4LNK);
}

/// `echo hi > f`: OPEN(CREATE, UNCHECKED4, {SIZE=0, MODE}). Then again on
/// the existing, non-empty file: SIZE=0 truncates it.
#[test]
fn open_unchecked_with_size_zero_creates_and_truncates() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let clientid = establish_client(&mut c, b"p67-trunc");
    let createattrs = [
        (FATTR4_SIZE, av_u64(0)),
        (FATTR4_MODE, common::av_u32(0o644)),
    ];

    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.open(
        clientid,
        b"o",
        2,
        OPEN4_CREATE,
        UNCHECKED4,
        &createattrs,
        0,
        b"f",
    );
    ops.getfh();
    ops.write(0, FILE_SYNC4, b"hello world");
    let res = c.check_ok(b"o_creat_trunc-new", ops);
    let ino = fh_of(&res[2]);

    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.open(
        clientid,
        b"o",
        2,
        OPEN4_CREATE,
        UNCHECKED4,
        &createattrs,
        0,
        b"f",
    );
    ops.getfh();
    ops.getattr(&[FATTR4_SIZE]);
    let res = c.check_ok(b"o_creat_trunc-existing", ops);
    assert_eq!(fh_of(&res[2]), ino);
    assert_eq!(attr_u64(attrs_of(&res[3]), FATTR4_SIZE), 0);
}

/// CREATE has no use for SIZE: it stays INVAL there (pynfs CR11).
#[test]
fn create_dir_with_size_is_inval() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.create_raw_attrs(NF4DIR, b"bad", &[(FATTR4_SIZE, av_u64(0))]);
    let (overall, res) = c.call(b"create-size", ops);
    assert_eq!(overall, NFS4ERR_INVAL, "{res:?}");
}

/// `cp`/O_EXCL: EXCLUSIVE4 creates, a retransmit with the same verifier
/// succeeds on the same file, a different verifier is NFS4ERR_EXIST, and
/// the client's follow-up SETATTR replaces the verifier-holding times.
#[test]
fn open_exclusive4_create_retransmit_and_conflict() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let clientid = establish_client(&mut c, b"p67-excl");
    let verf = [1, 2, 3, 4, 5, 6, 7, 8];

    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.open_exclusive(clientid, b"own", 3, b"excl", &verf);
    ops.getfh();
    let res = c.check_ok(b"excl-create", ops);
    let ino = fh_of(&res[2]);

    // Retransmit (same verifier): same file, success.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.open_exclusive(clientid, b"own", 3, b"excl", &verf);
    ops.getfh();
    let res = c.check_ok(b"excl-retransmit", ops);
    assert_eq!(fh_of(&res[2]), ino);

    // A different creator: EXIST.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.open_exclusive(clientid, b"own", 3, b"excl", &[9; 8]);
    let (overall, res) = c.call(b"excl-conflict", ops);
    assert_eq!(overall, NFS4ERR_EXIST, "{res:?}");

    // Client follow-up SETATTR (mode + server times), as Linux sends it.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ino);
    ops.setattr(&[
        (FATTR4_MODE, common::av_u32(0o640)),
        (FATTR4_TIME_ACCESS_SET, settime_server()),
        (FATTR4_TIME_MODIFY_SET, settime_server()),
    ]);
    ops.getattr(&[FATTR4_MODE, FATTR4_TIME_MODIFY]);
    let res = c.check_ok(b"excl-setattr", ops);
    let a = attrs_of(&res[2]);
    assert_eq!(attr_u32(a, FATTR4_MODE) & 0o7777, 0o640);
    assert!(
        attr_time(a, FATTR4_TIME_MODIFY).0 > 1_000_000_000,
        "mtime still holds the verifier"
    );
}

/// `touch -d`: SETATTR time_modify_set with a client time.
#[test]
fn setattr_time_modify_set_client_time() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);

    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.create_dir(b"t", 0o755);
    ops.setattr(&[(FATTR4_TIME_MODIFY_SET, settime_client(1_234_567_890))]);
    ops.getattr(&[FATTR4_TIME_MODIFY]);
    let res = c.check_ok(b"touch-d", ops);
    assert_eq!(
        attr_time(attrs_of(&res[3]), FATTR4_TIME_MODIFY).0,
        1_234_567_890
    );
}
