//! P11 gate: NFSv4 state edge cases over the wire.
//!
//! OPEN/CLOSE seqid replay, share-reservation conflicts between two
//! clientids, LOCK conflict detection and release, lease renewal, and
//! client reincarnation. All clientids share one TCP connection: the
//! server serves connections one at a time.

#[path = "common/mod.rs"]
mod common;

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::*;
use common::{establish_client, establish_client_verifier, spawn_server, NfsClient, Ops, Reply};

fn open_stateid(r: &Reply) -> [u8; 16] {
    match r {
        Reply::Open { stateid } => *stateid,
        r => panic!("expected Open reply, got {r:?}"),
    }
}

fn lock_stateid(r: &Reply) -> [u8; 16] {
    match r {
        Reply::Lock { stateid } => *stateid,
        r => panic!("expected Lock reply, got {r:?}"),
    }
}

/// OPEN (no create) `name` under root with the given owner/flags; returns the
/// reply for the OPEN op.
fn open_file(
    c: &mut NfsClient,
    uuid: &[u8; 16],
    clientid: u64,
    owner: &[u8],
    flags: u32,
    name: &[u8],
) -> Reply {
    let mut ops = Ops::new();
    ops.putfh(uuid, ROOT_INO);
    ops.open_nocreate(clientid, owner, flags, name);
    let res = c.check_ok(b"open", ops);
    match res.into_iter().nth(1) {
        Some(r) => r,
        None => panic!("open produced no reply"),
    }
}

#[test]
fn open_two_owners_two_stateids() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"p11");
    let f = common::create_file(&mut c, &srv.uuid, id, ROOT_INO, b"f", 0o644);
    let _ = f;

    let s1 = open_stateid(&open_file(&mut c, &srv.uuid, id, b"o1", 3, b"f"));
    let s2 = open_stateid(&open_file(&mut c, &srv.uuid, id, b"o2", 3, b"f"));
    assert_ne!(s1, s2, "distinct owners need distinct stateids");

    for s in [s1, s2] {
        let mut ops = Ops::new();
        ops.close(2, &s);
        c.check_ok(b"close", ops);
    }

    // Reopening with a recycled owner mints a fresh stateid, and its numbers
    // go on.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.open_step(3, id, b"o1", 3, OPEN4_NOCREATE, 0, &[], 0, b"f");
    let s3 = open_stateid(&c.check_ok(b"open", ops)[1]);
    assert_ne!(s1, s3);
    let mut ops = Ops::new();
    ops.close(4, &s3);
    c.check_ok(b"close3", ops);
}

#[test]
fn close_replay_and_bad_seqid() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"p11");
    common::create_file(&mut c, &srv.uuid, id, ROOT_INO, b"f", 0o644);
    let s = open_stateid(&open_file(&mut c, &srv.uuid, id, b"o", 3, b"f"));

    // The seqid of the OPEN (1) is no CLOSE that comes again.
    let mut ops = Ops::new();
    ops.close(1, &s);
    let (overall, res) = c.call(b"close-used-seqid", ops);
    assert_eq!(overall, NFS4ERR_BAD_SEQID);
    assert!(matches!(res[0], Reply::Err(NFS4ERR_BAD_SEQID)));

    // The real CLOSE (seqid 2), and its repetition.
    for _ in 0..2 {
        let mut ops = Ops::new();
        ops.close(2, &s);
        c.check_ok(b"close", ops);
    }

    // The stateid is gone: another step with it is EXPIRED.
    let mut ops = Ops::new();
    ops.close(3, &s);
    let (overall, res) = c.call(b"close-after", ops);
    assert_eq!(overall, NFS4ERR_EXPIRED);
    assert!(matches!(res[0], Reply::Err(NFS4ERR_EXPIRED)));

    // That did not count, as no owner was found. A number that is further
    // ahead is refused.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.open_step(3, id, b"o", 3, OPEN4_NOCREATE, 0, &[], 0, b"f");
    let s2 = open_stateid(&c.check_ok(b"open", ops)[1]);
    for (n, want) in [(5, NFS4ERR_BAD_SEQID), (4, NFS4_OK)] {
        let mut ops = Ops::new();
        ops.close(n, &s2);
        assert_eq!(c.call(b"close-ahead", ops).0, want, "{n}");
    }
}

#[test]
fn share_deny_conflict_between_clients() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let ida = establish_client(&mut c, b"ca");
    let idb = establish_client(&mut c, b"cb");
    common::make_file(&mut c, &srv.uuid, ida, b"f", 0o644);

    // A opens read/write but denies writers.
    let deny_write = 3 | (2 << 4);
    let sa = open_stateid(&open_file(
        &mut c, &srv.uuid, ida, b"owner", deny_write, b"f",
    ));

    // B wants write access -> DENIED.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.open_nocreate(idb, b"ob", 2, b"f");
    let (overall, res) = c.call(b"open-deny-write", ops);
    assert_eq!(overall, NFS4ERR_SHARE_DENIED);
    assert!(matches!(res[1], Reply::Err(NFS4ERR_SHARE_DENIED)));

    // B wants read-only access -> allowed.
    let sb = open_stateid(&open_file(&mut c, &srv.uuid, idb, b"ob", 1, b"f"));

    let mut ops = Ops::new();
    ops.close(2, &sa);
    c.check_ok(b"close-a", ops);
    // Its second step that succeeded, but the third one.
    let mut ops = Ops::new();
    ops.close(3, &sb);
    c.check_ok(b"close-b", ops);
}

#[test]
fn open_with_unconfirmed_client_is_stale() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"owner");
    common::create_file(&mut c, &srv.uuid, id, ROOT_INO, b"f", 0o644);

    // Register a second client but never confirm it.
    let (pending, _) = common::register_client(&mut c, &[1u8; 8], b"unconfirmed");
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.open_nocreate(pending, b"o", 3, b"f");
    let (overall, res) = c.call(b"open-unconfirmed", ops);
    assert_eq!(overall, NFS4ERR_STALE_CLIENTID);
    assert!(matches!(res[1], Reply::Err(NFS4ERR_STALE_CLIENTID)));
}

#[test]
fn lock_conflict_and_unlock() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let ida = establish_client(&mut c, b"ca");
    let idb = establish_client(&mut c, b"cb");
    common::create_file(&mut c, &srv.uuid, ida, ROOT_INO, b"f", 0o644);
    let sa = open_stateid(&open_file(&mut c, &srv.uuid, ida, b"oa", 3, b"f"));
    let sb = open_stateid(&open_file(&mut c, &srv.uuid, idb, b"ob", 3, b"f"));
    // cfh is per-COMPOUND: PUTFH+LOOKUP before LOCK.

    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.lookup(b"f");
    ops.lock_new(2, ida, WRITE_LT, 0, 100, &sa, b"la");
    let res = c.check_ok(b"lock-a", ops);
    let sla = lock_stateid(&res[2]);

    // Overlapping WRITE from another owner -> DENIED.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.lookup(b"f");
    ops.lock_new(2, idb, WRITE_LT, 50, 100, &sb, b"lb");
    let (overall, res) = c.call(b"lock-conflict", ops);
    assert_eq!(overall, NFS4ERR_DENIED);
    assert!(matches!(res[2], Reply::LockDenied { .. }));

    // Disjoint range is fine.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.lookup(b"f");
    ops.lock_new(3, idb, WRITE_LT, 200, 100, &sb, b"lb");
    let res = c.check_ok(b"lock-b", ops);
    let slb = lock_stateid(&res[2]);

    for (sid, off, len) in [(sla, 0, 100), (slb, 200, 100)] {
        let mut ops = Ops::new();
        ops.locku(WRITE_LT, 1, &sid, off, len);
        c.check_ok(b"locku", ops);
    }

    // After unlock, B can take the range A held.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.lookup(b"f");
    ops.lock_new(4, idb, WRITE_LT, 0, 100, &sb, b"lb2");
    c.check_ok(b"relock", ops);
}

#[test]
fn read_locks_do_not_conflict() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let ida = establish_client(&mut c, b"ca");
    let idb = establish_client(&mut c, b"cb");
    common::create_file(&mut c, &srv.uuid, ida, ROOT_INO, b"f", 0o644);
    let sa = open_stateid(&open_file(&mut c, &srv.uuid, ida, b"oa", 3, b"f"));
    let sb = open_stateid(&open_file(&mut c, &srv.uuid, idb, b"ob", 3, b"f"));

    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.lookup(b"f");
    ops.lock_new(2, ida, READ_LT, 0, 100, &sa, b"la");
    let res = c.check_ok(b"read-lock-a", ops);
    let sla = lock_stateid(&res[2]);

    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.lookup(b"f");
    ops.lock_new(2, idb, READ_LT, 50, 100, &sb, b"lb");
    let res = c.check_ok(b"read-lock-b", ops);
    let slb = lock_stateid(&res[2]);

    for (sid, off, len) in [(sla, 0, 100), (slb, 50, 100)] {
        let mut ops = Ops::new();
        ops.locku(READ_LT, 1, &sid, off, len);
        c.check_ok(b"locku", ops);
    }
}

/// Two clients A and B (one connection) that both have file "f" open.
struct LockPair {
    // Declared before `srv`: the client must disconnect first.
    c: NfsClient,
    srv: common::TestServer,
    ida: u64,
    idb: u64,
    sa: [u8; 16],
    sb: [u8; 16],
    /// The steps of the open owners so far: the OPEN and each LOCK, which has
    /// a new lock owner.
    steps: [u32; 2],
}

impl LockPair {
    fn new() -> Self {
        let srv = spawn_server(4096);
        let mut c = NfsClient::connect(&srv.addr);
        let ida = establish_client(&mut c, b"ca");
        let idb = establish_client(&mut c, b"cb");
        common::create_file(&mut c, &srv.uuid, ida, ROOT_INO, b"f", 0o644);
        let sa = open_stateid(&open_file(&mut c, &srv.uuid, ida, b"oa", 3, b"f"));
        let sb = open_stateid(&open_file(&mut c, &srv.uuid, idb, b"ob", 3, b"f"));
        LockPair {
            c,
            srv,
            ida,
            idb,
            sa,
            sb,
            steps: [1; 2],
        }
    }

    /// LOCK "f"; returns the overall status and the LOCK reply.
    fn lock(
        &mut self,
        id: u64,
        sid: [u8; 16],
        owner: &[u8],
        locktype: u32,
        offset: u64,
        length: u64,
    ) -> (u32, Reply) {
        let step = &mut self.steps[(id == self.idb) as usize];
        *step += 1;
        let mut ops = Ops::new();
        ops.putfh(&self.srv.uuid, ROOT_INO);
        ops.lookup(b"f");
        ops.lock_new(*step, id, locktype, offset, length, &sid, owner);
        let (overall, mut res) = self.c.call(b"lock", ops);
        (overall, res.remove(2))
    }

    fn lock_a(&mut self, locktype: u32, offset: u64, length: u64) -> (u32, Reply) {
        self.lock(self.ida, self.sa, b"la", locktype, offset, length)
    }

    fn lock_b(&mut self, locktype: u32, offset: u64, length: u64) -> (u32, Reply) {
        self.lock(self.idb, self.sb, b"lb", locktype, offset, length)
    }

    fn unlock(&mut self, granted: &Reply, locktype: u32, offset: u64, length: u64) {
        let mut ops = Ops::new();
        ops.locku(locktype, 1, &lock_stateid(granted), offset, length);
        self.c.check_ok(b"locku", ops);
    }
}

/// The blocking types READW_LT(3) and WRITEW_LT(4), which Linux sends for
/// F_SETLKW and flock, conflict exactly like READ_LT(1) and WRITE_LT(2).
#[test]
fn blocking_lock_types_conflict() {
    let mut p = LockPair::new();
    let mut wrong = Vec::new();
    for a in 1..=4 {
        for b in 1..=4 {
            let (st, ra) = p.lock_a(a, 0, 100);
            assert_eq!(st, 0, "A type {a}");
            let (st, rb) = p.lock_b(b, 50, 100);
            let is_write = |t| t == 2 || t == 4;
            if is_write(a) || is_write(b) {
                let as_expected = st == 10010
                    && matches!(
                        &rb,
                        Reply::LockDenied {
                            offset: 0,
                            length: 100,
                            locktype,
                            clientid,
                            owner,
                        } if *locktype == if is_write(a) { 2 } else { 1 }
                            && *clientid == p.ida
                            && owner == b"la"
                    );
                if !as_expected {
                    wrong.push(format!("A {a}, B {b}: status {st}, {rb:?}"));
                }
            } else if st != 0 {
                wrong.push(format!("A {a}, B {b}: read locks conflict, status {st}"));
            }
            if st == 0 {
                p.unlock(&rb, b, 50, 100);
            }
            p.unlock(&ra, a, 0, 100);
        }
    }
    assert!(wrong.is_empty(), "wrong replies:\n{}", wrong.join("\n"));
}

/// A lock owner has several ranges, and others get exactly what is free: also
/// after it has unlocked the middle of one, and with another type in a part.
#[test]
fn an_owner_has_several_ranges() {
    let mut p = LockPair::new();
    // What B can lock of the first 40 bytes: `w` to write, `r` to read.
    let free = |p: &mut LockPair| -> String {
        let mut free = String::new();
        for at in 0..40 {
            free.push('-');
            for (kind, name) in [(READ_LT, 'r'), (WRITE_LT, 'w')] {
                let (st, got) = p.lock_b(kind, at, 1);
                if st == 0 {
                    (free.pop(), free.push(name));
                    p.unlock(&got, kind, at, 1);
                } else {
                    assert_eq!(st, NFS4ERR_DENIED);
                }
            }
        }
        free
    };
    let (_, first) = p.lock_a(WRITE_LT, 0, 10);
    let (_, both) = p.lock_a(WRITE_LT, 20, 10);
    let (first, both) = (lock_stateid(&first), lock_stateid(&both));
    assert_eq!(free(&mut p), "----------wwwwwwwwww----------wwwwwwwwww");
    // One state ID for the file, with a number that goes up.
    assert_eq!((first[3], both[3], &first[4..]), (0, 1, &both[4..]));
    let (_, read) = p.lock_a(READ_LT, 24, 2);
    assert_eq!(free(&mut p), "----------wwwwwwwwww----rr----wwwwwwwwww");
    p.unlock(&read, WRITE_LT, 5, 17);
    assert_eq!(free(&mut p), "-----wwwwwwwwwwwwwwwww--rr----wwwwwwwwww");
    let (_, last) = p.lock_a(WRITE_LT, 30, u64::MAX);
    assert_eq!(free(&mut p), "-----wwwwwwwwwwwwwwwww--rr--------------");
    p.unlock(&last, WRITE_LT, 0, u64::MAX);
    assert_eq!(free(&mut p), "w".repeat(40));
}

/// How a client waits for a blocking lock: it repeats the LOCK until the
/// holder has unlocked.
#[test]
fn denied_lock_succeeds_after_unlock() {
    let mut p = LockPair::new();
    let (st, ra) = p.lock_a(WRITEW_LT, 0, 100);
    assert_eq!(st, 0);
    let (st, _) = p.lock_b(WRITEW_LT, 0, 100);
    assert_eq!(st, 10010);
    p.unlock(&ra, WRITEW_LT, 0, 100);
    let (st, _) = p.lock_b(WRITEW_LT, 0, 100);
    assert_eq!(st, 0);
}

#[test]
fn lock_arguments_are_validated() {
    let mut p = LockPair::new();
    for (locktype, offset, length) in [
        (0, 0, 100),
        (5, 0, 100),
        (WRITE_LT, 0, 0),
        (WRITE_LT, u64::MAX - 10, 20),
    ] {
        let (st, _) = p.lock_a(locktype, offset, length);
        assert_eq!(st, 22, "type {locktype}, offset {offset}, length {length}");
    }
    // Length u64::MAX means to end of file, from any offset.
    let (st, locked) = p.lock_a(WRITE_LT, 5, u64::MAX);
    assert_eq!(st, 0);
    for (offset, length) in [(5, 0), (u64::MAX - 10, 20)] {
        let mut ops = Ops::new();
        ops.locku(WRITE_LT, 1, &lock_stateid(&locked), offset, length);
        let (st, _) = p.c.call(b"locku", ops);
        assert_eq!(st, 22, "LOCKU, offset {offset}, length {length}");
    }
    let (st, r) = p.lock_b(READ_LT, 1 << 40, 1);
    assert_eq!(st, 10010);
    assert!(
        matches!(
            r,
            Reply::LockDenied {
                offset: 5,
                length: u64::MAX,
                ..
            }
        ),
        "{r:?}"
    );
}

#[test]
fn renew_and_client_reincarnation() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);

    let mut ops = Ops::new();
    ops.renew(424242);
    let (overall, res) = c.call(b"renew-unknown", ops);
    assert_eq!(overall, NFS4ERR_STALE_CLIENTID);
    assert!(matches!(res[0], Reply::Err(NFS4ERR_STALE_CLIENTID)));

    let v1 = [0x11u8; 8];
    let v2 = [0x22u8; 8];
    let id = establish_client_verifier(&mut c, &v1, b"cc");

    let mut ops = Ops::new();
    ops.renew(id);
    c.check_ok(b"renew", ops);

    // Same name, new verifier: a new clientid, which only the verifier of
    // the reply confirms. The old one is good until then.
    let (new_id, confirm) = common::register_client(&mut c, &v2, b"cc");
    assert_ne!(new_id, id);
    let mut ops = Ops::new();
    ops.renew(id);
    c.check_ok(b"renew-old", ops);
    let mut ops = Ops::new();
    ops.confirm(new_id, &v2);
    let (overall, res) = c.call(b"confirm-old", ops);
    assert_eq!(overall, NFS4ERR_STALE_CLIENTID);
    assert!(matches!(res[0], Reply::Err(NFS4ERR_STALE_CLIENTID)));

    let mut ops = Ops::new();
    ops.confirm(new_id, &confirm);
    c.check_ok(b"confirm-new", ops);
    let mut ops = Ops::new();
    ops.renew(id);
    let (overall, _) = c.call(b"renew-old", ops);
    assert_eq!(overall, NFS4ERR_EXPIRED);
}
