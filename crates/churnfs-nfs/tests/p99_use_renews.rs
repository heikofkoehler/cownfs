//! P99: a request that names an open, a lock or a client renews the lease of
//! that client, and while the reply waits the lease does not end (item 4.9).
//!
//! No test waits for a lease: `end_lease` ends it, and `reap_expired` removes
//! the clients whose lease is over.

#[path = "common/mod.rs"]
mod common;

use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{
    StateId, FATTR4_SIZE, FILE_SYNC4, NFS4ERR_BAD_SEQID, NFS4ERR_DENIED, NFS4ERR_LOCKS_HELD,
    NFS4ERR_OLD_STATEID, NFS4_OK, UNSTABLE4, WRITE_LT,
};
use churnfs_nfs::server::PARKED;
use churnfs_nfs::slot::FileKey;
use churnfs_nfs::state::StateManager;
use common::{av_u64, establish_client, NfsClient, Ops, Reply, TestServer};

/// Nothing here takes this long unless it hangs.
const TIMEOUT: Duration = Duration::from_secs(60);

fn until(what: &str, done: impl Fn() -> bool) {
    let begin = Instant::now();
    while !done() {
        assert!(begin.elapsed() < TIMEOUT, "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// The same state ID with the number before this one.
fn old(id: &[u8; 16]) -> [u8; 16] {
    let number = u32::from_be_bytes(id[..4].try_into().unwrap());
    let mut old = *id;
    old[..4].copy_from_slice(&number.wrapping_sub(1).to_be_bytes());
    old
}

/// A server with the files f0, f1, ...
struct Rig {
    srv: TestServer,
    inos: Vec<u64>,
}

/// A client that has an open of f`i`, and a lock if it got one.
struct Holder {
    c: NfsClient,
    id: u64,
    i: usize,
    open: [u8; 16],
    lock: Option<[u8; 16]>,
}

impl Rig {
    fn new(files: usize) -> Rig {
        let srv = common::spawn_concurrent_server(4096);
        let slot = srv.shared.slot();
        let mut fs = slot.fs.write().unwrap();
        let file = |i| {
            let name = format!("f{i}");
            fs.create(ROOT_INO, name.as_bytes(), 0o666, 0, 0).unwrap()
        };
        let inos = (0..files).map(file).collect();
        fs.commit().unwrap();
        drop(fs);
        Rig { srv, inos }
    }

    fn state(&self) -> &StateManager {
        &self.srv.shared.state
    }

    fn client(&self) -> NfsClient {
        let c = NfsClient::connect(&self.srv.addr);
        c.set_reply_timeout(TIMEOUT);
        c
    }

    /// A PUTFH to continue.
    fn at(&self, ino: u64) -> Ops {
        let mut ops = Ops::new();
        ops.putfh(&self.srv.uuid, ino);
        ops
    }

    /// A new client with f`i` open.
    fn opener(&self, name: &str, i: usize) -> Holder {
        let mut c = self.client();
        let id = establish_client(&mut c, name.as_bytes());
        let mut ops = self.at(ROOT_INO);
        ops.open_nocreate(id, b"owner", 3, format!("f{i}").as_bytes());
        let open = match c.check_ok(b"open", ops)[1] {
            Reply::Open { stateid } => stateid,
            ref r => panic!("{r:?}"),
        };
        Holder {
            c,
            id,
            i,
            open,
            lock: None,
        }
    }

    /// A new client with f`i` open and locked. The next step of its open owner
    /// has the number 3, and that of its lock owner 1.
    fn holder(&self, name: &str, i: usize) -> Holder {
        let mut h = self.opener(name, i);
        let (status, replies) = self.try_lock(&mut h);
        let Reply::Lock { stateid } = replies[1] else {
            panic!("{status}: {replies:?}")
        };
        h.lock = Some(stateid);
        h
    }

    fn try_lock(&self, h: &mut Holder) -> (u32, Vec<Reply>) {
        let mut ops = self.at(self.inos[h.i]);
        ops.lock_new(2, h.id, WRITE_LT, 0, u64::MAX, &h.open, b"lock");
        h.c.call(b"lock", ops)
    }

    /// Whether this client still has what it holds once all leases that are over
    /// have ended.
    fn lives(&self, id: u64) -> bool {
        self.state().reap_expired();
        self.state().client_has_state(id)
    }

    /// From now on only [`Self::commit`] commits.
    fn park(&self) {
        self.srv.shared.set_txg_interval_ms(PARKED);
        // Until the thread has seen it, which looks ten times a second.
        std::thread::sleep(Duration::from_secs(1));
    }

    fn commit(&self) {
        let slot = self.srv.shared.slot();
        slot.fs.write().unwrap().commit().unwrap();
    }

    fn waiting(&self) -> usize {
        self.srv.shared.connections.waiting()
    }
}

/// Each operation with a state ID renews the lease of the client that the ID
/// belongs to, and one with a client ID that of this client, also if it fails.
#[test]
fn each_use_renews() {
    type Call = fn(&Rig, &Holder) -> Ops;
    fn at(r: &Rig, h: &Holder, op: impl Fn(&mut Ops)) -> Ops {
        let mut ops = r.at(r.inos[h.i]);
        op(&mut ops);
        ops
    }
    fn lock(h: &Holder) -> [u8; 16] {
        h.lock.unwrap()
    }
    fn size() -> [(u32, Vec<u8>); 1] {
        [(FATTR4_SIZE, av_u64(4))]
    }
    let calls: [(&str, u32, Call); 12] = [
        ("READ with an open", NFS4_OK, |r, h| {
            at(r, h, |ops| ops.read_as(&h.open, 0, 4))
        }),
        ("READ with a lock", NFS4_OK, |r, h| {
            at(r, h, |ops| ops.read_as(&lock(h), 0, 4))
        }),
        ("WRITE with an open", NFS4_OK, |r, h| {
            at(r, h, |ops| ops.write_as(&h.open, 0, UNSTABLE4, b"data"))
        }),
        ("WRITE with a lock", NFS4_OK, |r, h| {
            at(r, h, |ops| ops.write_as(&lock(h), 0, UNSTABLE4, b"data"))
        }),
        ("SETATTR with an open", NFS4_OK, |r, h| {
            at(r, h, |ops| ops.setattr_as(&h.open, &size()))
        }),
        ("SETATTR with a lock", NFS4_OK, |r, h| {
            at(r, h, |ops| ops.setattr_as(&lock(h), &size()))
        }),
        ("CLOSE that fails", NFS4ERR_OLD_STATEID, |r, h| {
            at(r, h, |ops| ops.close(3, &old(&h.open)))
        }),
        ("CLOSE with a wrong number", NFS4ERR_BAD_SEQID, |r, h| {
            at(r, h, |ops| ops.close(99, &h.open))
        }),
        ("OPEN_DOWNGRADE that fails", NFS4ERR_OLD_STATEID, |r, h| {
            at(r, h, |ops| ops.open_downgrade(&old(&h.open), 3, 1, 0))
        }),
        ("LOCKU that fails", NFS4ERR_OLD_STATEID, |r, h| {
            at(r, h, |ops| ops.locku(WRITE_LT, 1, &old(&lock(h)), 0, 1))
        }),
        ("LOCKT", NFS4_OK, |r, h| {
            at(r, h, |ops| ops.lockt(WRITE_LT, 0, 1, h.id, b"lock"))
        }),
        (
            "RELEASE_LOCKOWNER that fails",
            NFS4ERR_LOCKS_HELD,
            |r, h| at(r, h, |ops| ops.release_lockowner(h.id, b"lock")),
        ),
    ];
    let last = calls.len();
    let r = Rig::new(last + 1);
    let mut lost = Vec::new();
    for (i, (what, status, call)) in calls.into_iter().enumerate() {
        let mut h = r.holder(&format!("holder {i}"), i);
        let mut other = r.opener(&format!("other {i}"), i);
        r.state().end_lease(h.id);
        let ops = call(&r, &h);
        assert_eq!(h.c.call(b"use", ops).0, status, "{what}");
        if !r.lives(h.id) {
            lost.push(what);
            continue;
        }
        assert_eq!(r.try_lock(&mut other).0, NFS4ERR_DENIED, "{what}");
        assert_eq!(r.state().uses_of(h.id), 0, "{what}");
    }
    // And a LOCKT that is refused: this client has nothing but an open.
    let (_holder, mut h) = (r.holder("the last", last), r.opener("asks", last));
    r.state().end_lease(h.id);
    let mut ops = r.at(r.inos[last]);
    ops.lockt(WRITE_LT, 0, 1, h.id, b"lock");
    assert_eq!(h.c.call(b"use", ops).0, NFS4ERR_DENIED);
    if !r.lives(h.id) {
        lost.push("LOCKT that is refused");
    }
    assert!(lost.is_empty(), "these did not renew: {lost:?}");
}

/// What names no open and no lock of a client here renews nothing. It is not
/// refused either, until item 6.4 does that.
#[test]
fn other_ids_renew_nothing() {
    let r = Rig::new(1);
    let bytes = |id: &StateId| {
        let mut all = [0; 16];
        all[..4].copy_from_slice(&id.seqid.to_be_bytes());
        all[4..].copy_from_slice(&id.other);
        all
    };
    let of_another = {
        let sm = StateManager::new();
        let (id, confirm) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
        sm.confirm(id, confirm, 0).unwrap();
        let file = FileKey::live(r.srv.uuid, r.inos[0]);
        let open = sm.open(1, id, b"o".to_vec(), file, 3, 0, false).unwrap();
        bytes(&open.stateid)
    };
    let expired = {
        let h = r.holder("expired", 0);
        r.state().end_lease(h.id);
        assert!(!r.lives(h.id));
        [h.open, h.lock.unwrap()]
    };
    let ids = [
        ("all 0", [0; 16]),
        ("all 1", [0xff; 16]),
        ("made up", *b"0123456789abcdef"),
        ("of another server", of_another),
        ("an open of an expired client", expired[0]),
        ("a lock of an expired client", expired[1]),
    ];
    for (i, (what, id)) in ids.into_iter().enumerate() {
        let mut h = r.opener(&format!("idle {i}"), 0);
        r.state().end_lease(h.id);
        let mut ops = r.at(r.inos[0]);
        ops.read_as(&id, 0, 4);
        ops.write_as(&id, 0, UNSTABLE4, b"data");
        ops.setattr_as(&id, &[(FATTR4_SIZE, av_u64(4))]);
        h.c.check_ok(what.as_bytes(), ops);
        assert!(!r.lives(h.id), "{what}");
    }
}

/// While the reply to `h` waits for a commit, `h` keeps its state and others
/// do not. `waits`: the request was sent and does so.
fn a_waiting_request_keeps_its_client(r: &Rig, mut h: Holder, mut rival: Option<Holder>) {
    let idle = r.opener("idle", 0);
    r.state().end_lease(h.id);
    r.state().end_lease(idle.id);
    assert!(r.lives(h.id), "the client that waits");
    assert!(!r.lives(idle.id), "a client that does nothing");
    assert_eq!(r.state().uses_of(h.id), 1);
    if let Some(rival) = &mut rival {
        assert_eq!(r.try_lock(rival).0, NFS4ERR_DENIED);
    }

    r.commit();
    let (_, status, replies) = h.c.receive_any().unwrap();
    assert_eq!(status, NFS4_OK, "{replies:?}");
    assert_eq!(r.state().uses_of(h.id), 0);
    assert!(r.lives(h.id), "no lease after the reply");
    r.state().end_lease(h.id);
    assert!(!r.lives(h.id), "the client never expires");
}

#[test]
fn a_waiting_write_keeps_its_client() {
    let r = Rig::new(1);
    let (mut h, rival) = (r.holder("writer", 0), r.opener("rival", 0));
    r.park();
    let mut ops = r.at(r.inos[0]);
    ops.write_as(&h.open, 0, FILE_SYNC4, b"data");
    h.c.send(b"write", 0, ops.finish());
    until("the WRITE waits", || r.waiting() == 1);
    a_waiting_request_keeps_its_client(&r, h, Some(rival));
}

/// The OPEN itself is through when its reply waits.
#[test]
fn a_waiting_open_keeps_its_client() {
    let r = Rig::new(1);
    let mut h = r.opener("opener", 0);
    r.park();
    let mut ops = r.at(ROOT_INO);
    ops.open_create(h.id, b"another", 3, b"new", 0o644);
    h.c.send(b"open", 0, ops.finish());
    until("the OPEN waits", || r.waiting() == 1);
    a_waiting_request_keeps_its_client(&r, h, None);
}

/// A second change in the same COMPOUND waits for the first one before it
/// begins.
#[test]
fn a_write_that_waits_within_its_request_keeps_its_client() {
    let r = Rig::new(1);
    let (mut h, rival) = (r.holder("writer", 0), r.opener("rival", 0));
    r.park();
    let mut ops = r.at(r.inos[0]);
    ops.write_as(&h.open, 0, FILE_SYNC4, b"data");
    ops.write(4, UNSTABLE4, b"more");
    h.c.send(b"write", 0, ops.finish());
    let inline = || {
        let s = &r.srv.shared;
        let text = s.metrics.render(&s.connections, &s.throttle);
        text.contains("\nchurnfs_replies_waited_inline_total 1\n")
    };
    until("the second WRITE waits", inline);
    a_waiting_request_keeps_its_client(&r, h, Some(rival));
}

/// The client is gone while its WRITE waits. It is kept until the commit, and
/// then for one lease.
#[test]
fn a_closed_connection_ends_the_use_with_the_commit() {
    let r = Rig::new(1);
    let mut h = r.holder("writer", 0);
    r.park();
    let mut ops = r.at(r.inos[0]);
    ops.write_as(&h.open, 0, FILE_SYNC4, b"data");
    h.c.send(b"write", 0, ops.finish());
    until("the WRITE waits", || r.waiting() == 1);
    drop(h.c);
    r.state().end_lease(h.id);
    assert!(r.lives(h.id));
    r.commit();
    until("the use ends", || r.state().uses_of(h.id) == 0);
    assert!(r.lives(h.id));
    r.state().end_lease(h.id);
    assert!(!r.lives(h.id));
}
