//! P100: LOCKT says what a LOCK would get, and RELEASE_LOCKOWNER ends a lock
//! owner that has nothing locked (item 4.8).
//!
//! Expected numbers are literal, as in p22_constants.

#[path = "common/mod.rs"]
mod common;

use churnfs_core::engine::ROOT_INO;
use common::{establish_client, NfsClient, Ops, Reply, TestServer};

const OK: u32 = 0;
const ISDIR: u32 = 21;
const INVAL: u32 = 22;
const DENIED: u32 = 10010;
const EXPIRED: u32 = 10011;
const NOFILEHANDLE: u32 = 10020;
const STALE_CLIENTID: u32 = 10022;
const LOCKS_HELD: u32 = 10037;

const READ: u32 = 1;
const WRITE: u32 = 2;
const READW: u32 = 3;
const WRITEW: u32 = 4;
const ALL: u64 = u64::MAX;

type Sid = [u8; 16];

/// A server with the file "f", the directory "d" and the link "l", and the same
/// in the snapshot "s". Two clients have the file open, by an owner whose next
/// step is the second.
struct Rig {
    // Before the server: the connection ends first.
    c: NfsClient,
    srv: TestServer,
    ids: [u64; 2],
    opens: [Sid; 2],
}

impl Rig {
    fn new() -> Rig {
        let srv = common::spawn_concurrent_server(4096);
        {
            let slot = srv.shared.slot();
            let mut fs = slot.fs.write().unwrap();
            fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap();
            fs.mkdir(ROOT_INO, b"d", 0o777, 0, 0).unwrap();
            fs.symlink(ROOT_INO, b"l", b"f", 0, 0).unwrap();
            fs.commit().unwrap();
            fs.snapshot_create(b"s").unwrap();
            fs.commit().unwrap();
        }
        let mut c = NfsClient::connect(&srv.addr);
        let ids = [&b"a"[..], b"b"].map(|name| establish_client(&mut c, name));
        let opens = ids.map(|id| {
            let mut ops = Ops::new();
            ops.putrootfh();
            ops.open_nocreate(id, b"owner", 3, b"f");
            match c.check_ok(b"open", ops)[1] {
                Reply::Open { stateid } => stateid,
                ref r => panic!("{r:?}"),
            }
        });
        Rig { c, srv, ids, opens }
    }

    /// The reply to an operation on the file at this path.
    fn at(&mut self, path: &[&str], op: impl FnOnce(&mut Ops)) -> Reply {
        let mut ops = Ops::new();
        ops.putrootfh();
        path.iter().for_each(|name| ops.lookup(name.as_bytes()));
        op(&mut ops);
        let (_, mut replies) = self.c.call(b"p100", ops);
        assert_eq!(replies.len(), path.len() + 2, "{replies:?}");
        replies.pop().unwrap()
    }

    /// LOCKT of owner "l" of a client.
    fn ask(&mut self, client: usize, locktype: u32, offset: u64, length: u64) -> Reply {
        let id = self.ids[client];
        self.at(&["f"], |o| o.lockt(locktype, offset, length, id, b"l"))
    }

    /// LOCK of a new owner. `n`: the step of its open owner.
    fn lock(&mut self, n: u32, client: usize, locktype: u32, at: (u64, u64)) -> Reply {
        let (id, open) = (self.ids[client], self.opens[client]);
        self.at(&["f"], |o| {
            o.lock_new(n, id, locktype, at.0, at.1, &open, b"l")
        })
    }

    fn release(&mut self, id: u64, owner: &[u8]) -> u32 {
        let mut ops = Ops::new();
        ops.release_lockowner(id, owner);
        let (status, replies) = self.c.call(b"release", ops);
        assert_eq!(replies.len(), 1);
        status
    }
}

fn sid(reply: Reply) -> Sid {
    match reply {
        Reply::Lock { stateid } => stateid,
        r => panic!("{r:?}"),
    }
}

/// LOCKT gets what a LOCK of the same owner gets, and leaves nothing behind.
#[test]
fn lockt_answers_as_a_lock_would() {
    let mut r = Rig::new();
    sid(r.lock(2, 0, WRITE, (10, 10)));
    let id = sid(r.lock(3, 0, READ, (30, 10)));
    let before = r.srv.shared.state.log_next_seq();
    // What the other client asks for: type, range, and the lock in its way.
    let (of_write, of_read) = ((10, 10, WRITE), (30, 10, READ));
    let asks = [
        (READ, 0, 10, None),
        (WRITE, 20, 10, None),
        (WRITE, 40, ALL, None),
        (READ, 30, 10, None),
        (READW, 35, ALL, None),
        (READ, 19, 1, Some(of_write)),
        (READW, 0, 11, Some(of_write)),
        (WRITE, 0, ALL, Some(of_write)),
        (WRITE, 39, 1, Some(of_read)),
        (WRITEW, 20, 11, Some(of_read)),
    ];
    for (locktype, offset, length, conflict) in asks {
        let what = format!("{locktype} at {offset}, {length}");
        let asked = r.ask(1, locktype, offset, length);
        let Some((offset, length, locktype)) = conflict else {
            assert_eq!(asked.status(), OK, "{what}");
            continue;
        };
        let Reply::LockDenied {
            offset: o,
            length: l,
            locktype: t,
            clientid,
            owner,
        } = asked
        else {
            panic!("{what}: {asked:?}")
        };
        assert_eq!((o, l, t), (offset, length, locktype), "{what}");
        assert_eq!((clientid, &owner[..]), (r.ids[0], &b"l"[..]), "{what}");
    }
    // The own locks are in nobody's way; the same name of another client is, and
    // another owner of this one.
    assert_eq!(r.ask(0, WRITE, 0, ALL).status(), OK);
    let me = r.ids[0];
    let other = r.at(&["f"], |o| o.lockt(READ, 10, 1, me, b"m"));
    assert_eq!(other.status(), DENIED);
    assert_eq!(r.srv.shared.state.log_next_seq(), before);
    // A LOCK gets the same answer, to the byte.
    let asked = format!("{:?}", r.ask(1, WRITE, 0, ALL));
    assert_eq!(format!("{:?}", r.lock(2, 1, WRITE, (0, ALL))), asked);
    let unlocked = r.at(&["f"], |o| o.locku(WRITE, 1, &id, 0, ALL));
    assert_eq!(unlocked.status(), OK);
    assert_eq!(r.ask(1, WRITE, 0, ALL).status(), OK);
}

#[test]
fn lockt_with_bad_arguments() {
    let mut r = Rig::new();
    let id = r.ids[0];
    for (locktype, offset, length) in [
        (0, 0, 1),
        (5, 0, 1),
        (READ, 0, 0),
        (WRITE, 5, 0),
        (READ, ALL, 2),
        (WRITE, 2, ALL - 1),
    ] {
        let got = r.ask(0, locktype, offset, length).status();
        assert_eq!(got, INVAL, "{locktype} at {offset}, {length}");
    }
    assert_eq!(r.ask(0, WRITE, 2, ALL - 2).status(), OK);
    for (path, status) in [
        (&["d"][..], ISDIR),
        (&[], ISDIR),
        (&[".snapshots"], ISDIR),
        (&[".snapshots", "s"], ISDIR),
        (&["l"], INVAL),
        (&[".snapshots", "s", "l"], INVAL),
        // Nobody can have a lock there.
        (&[".snapshots", "s", "f"], OK),
    ] {
        let got = r.at(path, |o| o.lockt(READ, 0, 1, id, b"l"));
        assert_eq!(got.status(), status, "{path:?}");
    }
    let mut ops = Ops::new();
    ops.lockt(READ, 0, 1, id, b"l");
    assert_eq!(r.c.call(b"no file", ops).0, NOFILEHANDLE);
    let got = r.at(&["f"], |o| o.lockt(READ, 0, 1, 0, b"l"));
    assert_eq!(got.status(), STALE_CLIENTID);
}

/// The lock of a client that has expired is in nobody's way, also if nobody has
/// removed it yet.
#[test]
fn lockt_and_an_expired_client() {
    let mut r = Rig::new();
    sid(r.lock(2, 0, WRITE, (0, ALL)));
    assert_eq!(r.ask(1, READ, 0, 1).status(), DENIED);
    r.srv.shared.state.end_lease(r.ids[0]);
    assert_eq!(r.ask(1, READ, 0, 1).status(), OK);
    assert_eq!(r.ask(0, READ, 0, 1).status(), EXPIRED);
    let id = r.ids[0];
    assert_eq!(r.release(id, b"l"), EXPIRED);
}

/// An owner goes if it has no range, and with it the state ID of its lock.
#[test]
fn a_released_owner_is_gone() {
    let mut r = Rig::new();
    let [id, other] = r.ids;
    let lock = sid(r.lock(2, 0, WRITE, (0, 9)));
    assert_eq!(r.release(id, b"l"), LOCKS_HELD);
    // The same name of another client, which has none.
    assert_eq!(r.release(other, b"l"), OK);
    assert_eq!(r.ask(1, READ, 0, 1).status(), DENIED);
    let unlocked = sid(match r.at(&["f"], |o| o.locku(WRITE, 1, &lock, 0, 9)) {
        Reply::Ok => panic!("no state ID"),
        reply => reply,
    });
    assert_eq!(r.release(id, b"l"), OK);
    assert_eq!(r.release(id, b"l"), OK);
    assert_eq!(r.release(id, b"never seen"), OK);
    assert_eq!(r.release(0, b"l"), STALE_CLIENTID);
    let late = r.at(&["f"], |o| o.lock_owned(2, WRITE, 0, 9, &unlocked, false));
    assert_eq!(late.status(), EXPIRED);
    // The name can be used again, for a new lock.
    let again = sid(r.lock(3, 0, WRITE, (0, 9)));
    assert_ne!(again[4..], lock[4..]);
    assert_eq!(r.release(id, b"l"), LOCKS_HELD);
}

/// A release that comes again late gets the first reply: meanwhile the client can
/// have begun to use the name again.
#[test]
fn a_repeated_release_does_nothing() {
    let mut r = Rig::new();
    let id = r.ids[0];
    let lock = sid(r.lock(2, 0, WRITE, (0, 9)));
    r.at(&["f"], |o| o.locku(WRITE, 1, &lock, 0, 9));
    let release = || {
        let mut ops = Ops::new();
        ops.release_lockowner(id, b"l");
        ops.finish()
    };
    assert_eq!(r.c.call_with_xid(b"release", release(), 77_000).0, OK);
    let lock = sid(r.lock(3, 0, WRITE, (0, 9)));
    r.at(&["f"], |o| o.locku(WRITE, 1, &lock, 0, 9));
    assert_eq!(r.c.call_with_xid(b"release", release(), 77_000).0, OK);
    let volume = r.srv.uuid;
    assert_eq!(r.srv.shared.state.locks_of(&volume).len(), 1);

    // A LOCKT changes nothing, so it runs again.
    let ask = |r: &mut Rig| {
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.lookup(b"f");
        ops.lockt(READ, 0, 1, id, b"l");
        r.c.call_with_xid(b"lockt", ops.finish(), 77_001).0
    };
    assert_eq!(ask(&mut r), OK);
    sid(r.lock(2, 1, WRITE, (0, 9)));
    assert_eq!(ask(&mut r), DENIED);
}
