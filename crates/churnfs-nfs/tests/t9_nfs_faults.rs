//! T9: NFS fault tests — wire-level fault injection.
//!
//! Arms deterministic fault points on the running server and verifies:
//! - the NFS op fails with NFS4ERR_IO (simulated disk failure),
//! - the server stays up and serves subsequent requests,
//! - a retry after the (one-shot) fault succeeds and data is intact.

#[path = "common/mod.rs"]
mod common;

use churnfs_core::engine::{FaultPoint, ROOT_INO};
use churnfs_nfs::nfs4::{self, FILE_SYNC4, NFS4ERR_IO};
use common::{NfsClient, Ops, TestServer};

/// Create file `name` in root via OPEN_CREATE + GETFH and FILE_SYNC-write `data`.
/// `fault` hits the WRITE. Returns its overall compound status.
fn write_file(
    srv: &TestServer,
    c: &mut NfsClient,
    clientid: u64,
    name: &[u8],
    data: &[u8],
    fault: Option<FaultPoint>,
) -> u32 {
    let uuid = &srv.uuid;
    let ino = common::create_file(c, uuid, clientid, ROOT_INO, name, 0o644);
    if let Some(point) = fault {
        srv.arm_fault(point);
    }
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.write(0, FILE_SYNC4, data);
    let (overall, _) = c.call(b"write", ops);
    overall
}

#[test]
fn fault_after_flush_returns_io_and_server_survives() {
    let srv = common::spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let clientid = common::establish_client_verifier(&mut c, &[1, 2, 3, 4, 5, 6, 7, 8], b"t9");

    let fault = Some(FaultPoint::AfterFlush);
    let overall = write_file(&srv, &mut c, clientid, b"f", b"hello", fault);
    assert_eq!(
        overall, NFS4ERR_IO,
        "faulted WRITE should return NFS4ERR_IO"
    );

    // Server still alive: GETATTR works.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.getattr(&[nfs4::FATTR4_TYPE]);
    c.check_ok(b"alive", ops);

    // Retry (fault is one-shot) succeeds and data is intact.
    let overall = write_file(&srv, &mut c, clientid, b"g", b"hello", None);
    assert_eq!(overall, nfs4::NFS4_OK, "retry after fault should succeed");
    // LOOKUP sets cfh; READ directly.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.lookup(b"g");
    ops.read(0, 5);
    let replies = c.check_ok(b"read-back", ops);
    match &replies[2] {
        common::Reply::Read { data, .. } => assert_eq!(data, b"hello"),
        r => panic!("read: unexpected reply {r:?}"),
    }
}

#[test]
fn fault_after_bitmap_returns_io() {
    let srv = common::spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let clientid = common::establish_client_verifier(&mut c, &[1, 2, 3, 4, 5, 6, 7, 8], b"t9");

    let fault = Some(FaultPoint::AfterBitmap);
    let overall = write_file(&srv, &mut c, clientid, b"f", b"world", fault);
    assert_eq!(
        overall, NFS4ERR_IO,
        "faulted WRITE should return NFS4ERR_IO"
    );

    // Server still alive and retry succeeds.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.getattr(&[nfs4::FATTR4_TYPE]);
    c.check_ok(b"alive", ops);
    let overall = write_file(&srv, &mut c, clientid, b"g", b"world", None);
    assert_eq!(overall, nfs4::NFS4_OK, "retry after fault should succeed");
}
