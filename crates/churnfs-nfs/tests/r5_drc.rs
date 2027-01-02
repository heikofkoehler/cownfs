//! R5: duplicate request cache — retransmitted RPCs (same xid) get the
//! cached reply instead of re-executing non-idempotent ops, on the same
//! connection or a new one.

#[path = "common/mod.rs"]
mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{
    self, FILE_SYNC4, GUARDED4, NFS4ERR_ACCESS, NFS4ERR_DELAY, NFS4ERR_EXIST, NFS4_OK,
    OPEN4_CREATE, UNSTABLE4,
};
use churnfs_nfs::rpc;
use churnfs_nfs::server::Shared;
use churnfs_nfs::xdr::Writer;
use churnfs_object::keys::test_id;
use churnfs_object::{create_volume, BucketOp, FaultBucket, MemObjectStore, ObjectVolume};
use common::{establish_client, NfsClient, Ops, TestServer};

/// Nothing here takes this long unless it hangs.
const LIMIT: Duration = Duration::from_secs(20);

#[test]
fn duplicate_create_with_same_xid_returns_cached_ok() {
    let srv = common::spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);

    // Build PUTFH + CREATE(dir "d").
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.create_dir(b"d", 0o755);
    let raw = ops.finish();

    let xid = 0x12345678;
    let (overall1, _) = c.call_with_xid(b"create1", raw.clone(), xid);
    assert_eq!(overall1, nfs4::NFS4_OK, "first CREATE should succeed");

    // Retransmit the identical RPC (same xid): DRC must return the cached
    // OK instead of re-executing CREATE (which would yield EXIST).
    let (overall2, _) = c.call_with_xid(b"create1", raw.clone(), xid);
    assert_eq!(
        overall2,
        nfs4::NFS4_OK,
        "retransmit with same xid should hit DRC"
    );

    // Sanity: the same CREATE with a fresh xid really does fail with EXIST,
    // proving the cached OK came from the DRC and not idempotence.
    let (overall3, _) = c.call(b"create2", {
        let mut ops = Ops::new();
        ops.putfh(&srv.uuid, ROOT_INO);
        ops.create_dir(b"d", 0o755);
        ops
    });
    assert_eq!(overall3, NFS4ERR_EXIST, "fresh xid CREATE should get EXIST");

    // The directory exists exactly once.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.lookup(b"d");
    ops.getattr(&[nfs4::FATTR4_TYPE]);
    let replies = c.check_ok(b"verify", ops);
    assert!(matches!(replies[1], common::Reply::Ok));
}

#[test]
fn duplicate_write_with_same_xid_does_not_double_apply() {
    let srv = common::spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let clientid = common::establish_client_verifier(&mut c, &[9, 9, 9, 9, 9, 9, 9, 9], b"r5");
    let ino = common::create_file(&mut c, &srv.uuid, clientid, ROOT_INO, b"f", 0o644);

    // UNSTABLE write of 4 bytes at offset 0.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ino);
    ops.write(0, nfs4::UNSTABLE4, b"abcd");
    let raw = ops.finish();

    let xid = 0x87654321;
    let (o1, _) = c.call_with_xid(b"w1", raw.clone(), xid);
    assert_eq!(o1, nfs4::NFS4_OK);
    // Retransmit: cached reply, op not re-executed.
    let (o2, r2) = c.call_with_xid(b"w1", raw.clone(), xid);
    assert_eq!(o2, nfs4::NFS4_OK);

    // If the write had executed twice, the second (non-cached) execution
    // would still be fine (idempotent at same offset), so verify the
    // replies are byte-identical, which only the DRC guarantees.
    let (_, r1_again) = c.call_with_xid(b"w1", raw.clone(), xid);
    assert_eq!(
        format!("{r2:?}"),
        format!("{r1_again:?}"),
        "DRC replies must be identical"
    );

    // Data is exactly "abcd" (4 bytes, not 8).
    let data = c.read_all(&srv.uuid, ino, 4);
    assert_eq!(data, b"abcd");
}

// -- a new connection --------------------------------------------------------

/// A caller, as AUTH_SYS describes it.
#[derive(Clone, Copy)]
struct User {
    stamp: u32,
    machine: &'static [u8],
    uid: u32,
    gid: u32,
    group: u32,
}

const ROOT: User = User {
    stamp: 0,
    machine: b"host",
    uid: 0,
    gid: 0,
    group: 0,
};

/// The bytes of a COMPOUND, to send them more than once.
fn compound(xid: u32, user: User, ops: Ops) -> Vec<u8> {
    let mut w = Writer::new();
    let program = [rpc::NFS_PROGRAM, rpc::NFS_VERSION, rpc::PROC_COMPOUND];
    [xid, 0, 2].iter().for_each(|&v| w.u32(v)); // CALL, RPC version
    program.iter().for_each(|&v| w.u32(v));
    let mut cred = Writer::new();
    cred.u32(user.stamp);
    cred.string(user.machine);
    let ids = [user.uid, user.gid, 1, user.group];
    ids.iter().for_each(|&v| cred.u32(v));
    w.u32(1); // AUTH_SYS
    w.opaque(&cred.into_bytes());
    w.u32(0); // no verifier
    w.u32(0);
    w.string(b"r5");
    w.u32(0); // minor version
    w.raw(&ops.finish());
    rpc::frame_record(&w.into_bytes())
}

fn send(srv: &TestServer, call: &[u8]) -> TcpStream {
    let mut s = TcpStream::connect(srv.addr).unwrap();
    s.set_read_timeout(Some(LIMIT)).unwrap();
    s.write_all(call).unwrap();
    s
}

/// The next reply with its record mark. None: the connection was closed.
fn reply(s: &mut TcpStream) -> Option<Vec<u8>> {
    let mut all = vec![0; 4];
    match s.read(&mut all[..1]) {
        Ok(0) => return None,
        n => assert_eq!(n.expect("no answer"), 1),
    }
    s.read_exact(&mut all[1..]).unwrap();
    let len = u32::from_be_bytes(all[..4].try_into().unwrap()) & 0x7fff_ffff;
    all.resize(4 + len as usize, 0);
    s.read_exact(&mut all[4..]).unwrap();
    Some(all)
}

/// The status of a COMPOUND: behind the record mark, xid, type, accepted,
/// verifier (2 words) and accept status.
fn status(reply: &[u8]) -> u32 {
    u32::from_be_bytes(reply[28..32].try_into().unwrap())
}

/// Send on a new connection and wait for the answer.
fn ask(srv: &TestServer, call: &[u8]) -> Vec<u8> {
    reply(&mut send(srv, call)).expect("closed without a reply")
}

/// How often the operation has run.
fn ran(srv: &TestServer, op: &str) -> u64 {
    let s = &srv.shared;
    let text = s.metrics.render(&s.connections, &s.throttle);
    let name = format!("churnfs_op_total{{op=\"{op}\"}} ");
    let line = text.lines().find_map(|l| l.strip_prefix(&name));
    line.map_or(0, |n| n.parse().unwrap())
}

fn until(what: &str, done: impl Fn() -> bool) {
    let begin = Instant::now();
    while !done() {
        assert!(begin.elapsed() < LIMIT, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn in_root(srv: &TestServer) -> Ops {
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops
}

fn mkdir(srv: &TestServer, name: &[u8]) -> Ops {
    let mut ops = in_root(srv);
    ops.create_dir(name, 0o755);
    ops
}

/// The client loses the connection before it has the reply, and sends the
/// same bytes on a new one.
#[test]
fn a_resent_change_over_a_new_connection() {
    let srv = common::spawn_concurrent_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"r5");
    let file = common::create_file(&mut c, &srv.uuid, id, ROOT_INO, b"f", 0o644);
    c.check_ok(b"mkdir", mkdir(&srv, b"old"));
    c.check_ok(b"mkdir", mkdir(&srv, b"gone"));

    let mut remove = in_root(&srv);
    remove.remove(b"gone");
    let mut rename = in_root(&srv);
    rename.savefh();
    rename.rename(b"old", b"new");
    let mut link = Ops::new();
    link.putfh(&srv.uuid, file);
    link.savefh();
    link.putfh(&srv.uuid, ROOT_INO);
    link.link(b"g");
    let mut open = in_root(&srv);
    let mode = [(nfs4::FATTR4_MODE, common::av_u32(0o644))];
    open.open(id, b"o", 3, OPEN4_CREATE, GUARDED4, &mode, 0, b"made");
    let calls = [
        ("REMOVE", remove),
        ("RENAME", rename),
        ("CREATE", mkdir(&srv, b"d")),
        ("LINK", link),
        ("OPEN", open),
    ];
    for (i, (op, ops)) in calls.into_iter().enumerate() {
        let before = ran(&srv, op);
        let call = compound(100 + i as u32, ROOT, ops);
        let first = send(&srv, &call);
        until(op, || ran(&srv, op) > before);
        drop(first);
        let first = ask(&srv, &call);
        assert_eq!(status(&first), NFS4_OK, "{op}");
        assert_eq!(ran(&srv, op), before + 1, "{op}");
        // With another xid it is a new request, and fails. But an OPEN is
        // known by the number of its owner too.
        let mut new = call.clone();
        new[4..8].copy_from_slice(&(200 + i as u32).to_be_bytes());
        let again = ask(&srv, &new);
        // The record mark and the xid come before the rest.
        assert_eq!(again[8..] == first[8..], op == "OPEN", "{op}");
        assert_eq!(status(&again) == NFS4_OK, op == "OPEN", "{op}");
    }
}

/// A server of a volume with the file f, over a store that can fail.
struct Rig {
    net: Arc<FaultBucket>,
    sink: Arc<ObjectVolume>,
    srv: TestServer,
    file: u64,
}

fn rig() -> Rig {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 18).unwrap();
    let file = fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap();
    fs.commit().unwrap();
    let uuid = fs.uuid();
    let shared = Shared::new_volume(fs, sink.clone());
    shared.set_txg_interval_ms(10);
    let srv = common::spawn_shared(shared, uuid);
    Rig {
        net,
        sink,
        srv,
        file,
    }
}

impl Rig {
    fn write(&self, xid: u32, data: &[u8]) -> Vec<u8> {
        let mut ops = Ops::new();
        ops.putfh(&self.srv.uuid, self.file);
        ops.write(0, FILE_SYNC4, data);
        compound(xid, ROOT, ops)
    }
}

/// The first one waits for its commit when the second one arrives.
#[test]
fn a_request_that_still_runs_is_not_run_again() {
    let r = rig();
    r.net
        .set_delay(BucketOp::PutCreate, Duration::from_millis(1500));
    let call = r.write(1, b"data");
    let mut first = send(&r.srv, &call);
    std::thread::sleep(Duration::from_millis(300));
    let mut second = send(&r.srv, &call);
    let (a, b) = (reply(&mut first).unwrap(), reply(&mut second).unwrap());
    assert_eq!(status(&a), NFS4_OK);
    assert_eq!(a, b);
    assert_eq!(ran(&r.srv, "WRITE"), 1);

    // The same if the first connection is gone.
    let call = r.write(2, b"more");
    let first = send(&r.srv, &call);
    std::thread::sleep(Duration::from_millis(300));
    drop(first);
    assert_eq!(status(&ask(&r.srv, &call)), NFS4_OK);
    assert_eq!(ran(&r.srv, "WRITE"), 2);
    r.net.heal();
}

/// The client comes back while its change waits, because the node does not
/// know whether it still has the volume. It gets the result of the first run,
/// however long that takes.
#[test]
fn a_client_that_comes_back_gets_the_first_result() {
    let r = rig();
    let call = compound(1, ROOT, mkdir(&r.srv, b"d"));
    // The CREATE has to run while the gate is still open: hold the lock.
    let slot = r.srv.shared.slot();
    let fs = slot.fs.read().unwrap();
    let first = send(&r.srv, &call);
    std::thread::sleep(Duration::from_millis(300));
    r.sink.set_stale_bound(Some(Duration::ZERO));
    drop(fs);
    until("CREATE", || ran(&r.srv, "CREATE") == 1);
    drop(first);
    let mut second = send(&r.srv, &call);
    std::thread::sleep(Duration::from_secs(6));
    r.sink.set_stale_bound(None);
    assert_eq!(status(&reply(&mut second).unwrap()), NFS4_OK);
    assert_eq!(ran(&r.srv, "CREATE"), 1);
}

/// Who sends the same bytes as somebody else, with the same xid, does not get
/// the reply of the other one. The stamp does not make another user.
#[test]
fn a_reply_is_for_its_user_on_any_connection() {
    let srv = common::spawn_concurrent_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    c.check_ok(b"mkdir", mkdir(&srv, b"private"));
    let mut own = in_root(&srv);
    own.lookup(b"private");
    own.setattr(&[
        (nfs4::FATTR4_MODE, common::av_u32(0o700)),
        (nfs4::FATTR4_OWNER, common::av_string(b"1000")),
    ]);
    c.check_ok(b"chown", own);
    let owner = User {
        uid: 1000,
        gid: 1000,
        group: 1000,
        ..ROOT
    };
    let call = |user| {
        let mut ops = in_root(&srv);
        ops.lookup(b"private");
        ops.create_dir(b"d", 0o755);
        compound(7, user, ops)
    };
    let first = ask(&srv, &call(owner));
    assert_eq!(status(&first), NFS4_OK);
    let stranger = User { uid: 1001, ..owner };
    assert_eq!(status(&ask(&srv, &call(stranger))), NFS4ERR_ACCESS);
    for other in [
        User { gid: 1, ..owner },
        User { group: 1, ..owner },
        User {
            machine: b"tsoh",
            ..owner
        },
    ] {
        let got = ask(&srv, &call(other));
        assert_eq!(status(&got), NFS4ERR_EXIST, "the reply of another user");
    }
    let again = User { stamp: 99, ..owner };
    assert_eq!(ask(&srv, &call(again)), first);
    assert_eq!(ask(&srv, &call(owner)), first);
}

/// The same xid with another request, even if only its last byte differs.
#[test]
fn another_request_with_the_same_xid_runs() {
    let r = rig();
    let mut data = vec![7u8; 1 << 20];
    assert_eq!(status(&ask(&r.srv, &r.write(1, &data))), NFS4_OK);
    *data.last_mut().unwrap() = 8;
    assert_eq!(status(&ask(&r.srv, &r.write(1, &data))), NFS4_OK);
    assert_eq!(ran(&r.srv, "WRITE"), 2);
    let slot = r.srv.shared.slot();
    let fs = slot.fs.read().unwrap();
    assert_eq!(fs.read(r.file, (1 << 20) - 2, 2).unwrap(), [7, 8]);
}

/// NFS4ERR_DELAY says that nothing ran, so the same bytes run later.
#[test]
fn a_refused_request_is_not_remembered() {
    let r = rig();
    let call = compound(1, ROOT, mkdir(&r.srv, b"d"));
    r.sink.set_stale_bound(Some(Duration::ZERO));
    assert_eq!(status(&ask(&r.srv, &call)), NFS4ERR_DELAY);
    r.sink.set_stale_bound(None);
    assert_eq!(status(&ask(&r.srv, &call)), NFS4_OK);
    assert_eq!(ran(&r.srv, "CREATE"), 1);
}

/// The client is gone for a part of an outage. Its write goes on without it,
/// and is not run again.
#[test]
fn a_request_goes_on_without_its_client() {
    let r = rig();
    r.net.set_down(true);
    let call = r.write(1, b"data");
    let first = send(&r.srv, &call);
    std::thread::sleep(Duration::from_millis(300));
    drop(first);
    until("still waiting", || r.srv.shared.connections.active() == 0);
    std::thread::sleep(Duration::from_secs(1));
    let mut second = send(&r.srv, &call);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(ran(&r.srv, "WRITE"), 0);
    r.net.set_down(false);
    assert_eq!(status(&reply(&mut second).unwrap()), NFS4_OK);
    assert_eq!(ran(&r.srv, "WRITE"), 1);
}

/// An old reply to a COMMIT could confirm what was written after it.
#[test]
fn a_repeated_commit_commits() {
    let r = rig();
    let commit = || {
        let mut ops = Ops::new();
        ops.putfh(&r.srv.uuid, r.file);
        ops.commit();
        compound(1, ROOT, ops)
    };
    assert_eq!(status(&ask(&r.srv, &commit())), NFS4_OK);
    let mut ops = Ops::new();
    ops.putfh(&r.srv.uuid, r.file);
    ops.write(0, UNSTABLE4, b"later");
    let later = compound(2, ROOT, ops);
    assert_eq!(status(&ask(&r.srv, &later)), NFS4_OK);
    let before = r.sink.stats().generation;
    assert_eq!(status(&ask(&r.srv, &commit())), NFS4_OK);
    assert!(r.sink.stats().generation > before);
    assert_eq!(ran(&r.srv, "COMMIT"), 2);
}

/// NFSv4.1: the slot table finds a request that is done. One that still runs
/// is found here.
#[test]
fn a_sequenced_request_runs_once_on_two_connections() {
    let r = rig();
    let mut c = NfsClient::connect(&r.srv.addr);
    let mut ops = Ops::new();
    ops.exchange_id(&[5; 8], b"r5");
    let common::Reply::ClientId(id) = c.check_ok(b"id", ops)[0] else {
        panic!("no client id")
    };
    let mut ops = Ops::new();
    ops.create_session(id, 1, 1);
    let common::Reply::Session(sid) = c.check_ok(b"session", ops)[0] else {
        panic!("no session")
    };
    r.net
        .set_delay(BucketOp::PutCreate, Duration::from_millis(1000));
    let mut ops = Ops::new();
    ops.sequence(&sid, 1, 0, true);
    ops.putfh(&r.srv.uuid, r.file);
    ops.write(0, FILE_SYNC4, b"data");
    let call = compound(1, ROOT, ops);
    let mut first = send(&r.srv, &call);
    std::thread::sleep(Duration::from_millis(200));
    let mut second = send(&r.srv, &call);
    let (a, b) = (reply(&mut first).unwrap(), reply(&mut second).unwrap());
    r.net.heal();
    assert_eq!(status(&a), NFS4_OK);
    assert_eq!(a, b);
    assert_eq!(ran(&r.srv, "WRITE"), 1);
}
