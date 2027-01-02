//! Opens over the wire: one record for each file of an owner, one sequence
//! number for each owner, repeated requests, and share modes between two
//! owners of one client. And the names that nobody may use.

#[path = "common/mod.rs"]
mod common;

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::*;
use common::{establish_client, spawn_server, NfsClient, Ops, Reply, TestServer};

type Sid = [u8; 16];

const READ: u32 = 1;
const WRITE: u32 = 2;
const BOTH: u32 = 3;
/// In the flags of `Ops::open`.
const DENY_WRITE: u32 = 2 << 4;

/// A client, and the files "a" and "b" with four bytes each.
struct Rig {
    // Before the server: the connection ends first.
    c: NfsClient,
    srv: TestServer,
    ida: u64,
    probes: u32,
}

impl Rig {
    fn new() -> Rig {
        let srv = spawn_server(4096);
        let mut c = NfsClient::connect(&srv.addr);
        let ida = establish_client(&mut c, b"c");
        for name in [b"a", b"b"] {
            let ino = common::make_file(&mut c, &srv.uuid, ida, name, 0o666);
            let mut ops = Ops::new();
            ops.putfh(&srv.uuid, ino);
            ops.write(0, 2, b"data");
            c.check_ok(b"write", ops);
        }
        Rig {
            c,
            srv,
            ida,
            probes: 0,
        }
    }

    fn call(&mut self, op: impl FnOnce(&mut Ops)) -> (u32, Reply) {
        let mut ops = Ops::new();
        op(&mut ops);
        let (status, mut res) = self.c.call(b"p97", ops);
        (status, res.pop().unwrap())
    }

    fn open(&mut self, id: u64, owner: &str, n: u32, flags: u32, name: &str) -> Result<Sid, u32> {
        let reply = self.call(|o| {
            o.putrootfh();
            let (owner, name) = (owner.as_bytes(), name.as_bytes());
            o.open_step(n, id, owner, flags, OPEN4_NOCREATE, 0, &[], 0, name);
        });
        match reply {
            (NFS4_OK, Reply::Open { stateid }) => Ok(stateid),
            (status, _) => Err(status),
        }
    }

    /// OPEN that empties the file.
    fn truncate(&mut self, id: u64, owner: &str, n: u32, name: &str) -> u32 {
        let size = [(FATTR4_SIZE, common::av_u64(0))];
        self.call(|o| {
            o.putrootfh();
            let (owner, name) = (owner.as_bytes(), name.as_bytes());
            o.open_step(
                n,
                id,
                owner,
                WRITE,
                OPEN4_CREATE,
                UNCHECKED4,
                &size,
                0,
                name,
            );
        })
        .0
    }

    fn size(&mut self, name: &str) -> u64 {
        let reply = self.call(|o| {
            o.putrootfh();
            o.lookup(name.as_bytes());
            o.getattr(&[FATTR4_SIZE]);
        });
        match reply.1 {
            Reply::Attrs(attrs) => common::attr_u64(&attrs, FATTR4_SIZE),
            r => panic!("{r:?}"),
        }
    }

    fn close(&mut self, n: u32, sid: &Sid) -> u32 {
        self.call(|o| o.close(n, sid)).0
    }

    fn downgrade(&mut self, n: u32, sid: &Sid, access: u32) -> Result<Sid, u32> {
        match self.call(|o| o.open_downgrade(sid, n, access, 0)) {
            (NFS4_OK, Reply::Open { stateid }) => Ok(stateid),
            (status, _) => Err(status),
        }
    }

    /// A new connection has no cached replies: a request that comes again is
    /// decided by the open state.
    fn connect_again(&mut self) {
        self.c = NfsClient::connect(&self.srv.addr);
    }

    /// Whether anybody has the file open for writing.
    fn has_writer(&mut self, name: &str) -> bool {
        let id = establish_client(&mut self.c, b"probe");
        self.probes += 1;
        let owner = format!("p{}", self.probes);
        match self.open(id, &owner, 1, READ | DENY_WRITE, name) {
            Ok(sid) => {
                assert_eq!(self.close(2, &sid), NFS4_OK);
                false
            }
            Err(status) => {
                assert_eq!(status, NFS4ERR_SHARE_DENIED);
                true
            }
        }
    }

    /// LOCK of one byte at `at` of the file "a" by a new lock owner.
    fn lock(&mut self, n: u32, open: &Sid, at: u64, owner: &str) -> Result<Sid, u32> {
        self.lock_new(n, self.ida, "a", open, WRITE_LT, at, owner)
    }

    /// The same of a client, a file and a type.
    #[allow(clippy::too_many_arguments)]
    fn lock_new(
        &mut self,
        n: u32,
        id: u64,
        name: &str,
        open: &Sid,
        kind: u32,
        at: u64,
        owner: &str,
    ) -> Result<Sid, u32> {
        lock_reply(self.call(|o| {
            o.putrootfh();
            o.lookup(name.as_bytes());
            o.lock_new(n, id, kind, at, 1, open, owner.as_bytes());
        }))
    }

    /// LOCK of ten bytes of the file "a" with the state ID of the lock.
    fn lock_more(&mut self, n: u32, lock: &Sid, kind: u32, at: u64) -> Result<Sid, u32> {
        lock_reply(self.call(|o| {
            o.putrootfh();
            o.lookup(b"a");
            o.lock_owned(n, kind, at, 10, lock, false);
        }))
    }

    fn unlock(&mut self, n: u32, lock: &Sid, at: u64, length: u64) -> Result<Sid, u32> {
        lock_reply(self.call(|o| o.locku(WRITE_LT, n, lock, at, length)))
    }

    /// The reply of an operation in the root, for the user 1000.
    fn as_user(&mut self, op: impl FnOnce(&mut Ops)) -> (u32, Reply) {
        self.c.set_cred(1000, 1000, &[]);
        let reply = self.call(|o| {
            o.putrootfh();
            op(o);
        });
        self.c.set_cred(0, 0, &[]);
        reply
    }
}

fn lock_reply(reply: (u32, Reply)) -> Result<Sid, u32> {
    match reply {
        (NFS4_OK, Reply::Lock { stateid }) => Ok(stateid),
        (status, _) => Err(status),
    }
}

/// The state ID whose number is this much further.
fn later(sid: &Sid, by: u32) -> Sid {
    let n = u32::from_be_bytes(sid[..4].try_into().unwrap());
    let mut sid = *sid;
    sid[..4].copy_from_slice(&n.wrapping_add(by).to_be_bytes());
    sid
}

/// As Linux does it: one owner for all files of a user, one number for all its
/// steps.
#[test]
fn one_owner_opens_two_files() {
    let mut r = Rig::new();
    let a = r.open(r.ida, "o", 1, BOTH, "a").unwrap();
    let b = r.open(r.ida, "o", 2, BOTH, "b").unwrap();
    assert!(r.has_writer("a") && r.has_writer("b"));
    assert_eq!(r.close(3, &a), NFS4_OK);
    assert!(!r.has_writer("a") && r.has_writer("b"));
    assert_eq!(r.close(4, &b), NFS4_OK);
    assert!(!r.has_writer("b"));
}

/// An OPEN that fails counts for the client: the next CLOSE must work.
#[test]
fn a_close_after_a_failed_open() {
    let mut r = Rig::new();
    let a = r.open(r.ida, "o", 1, BOTH, "a").unwrap();
    assert_eq!(r.open(r.ida, "o", 2, READ, "none"), Err(NFS4ERR_NOENT));
    assert_eq!(r.close(3, &a), NFS4_OK);
    assert!(!r.has_writer("a"));
}

/// An open is in the way of every other one, also of the same client and of the
/// same owner (RFC 7530 §9.9).
#[test]
fn another_owner_of_the_client_meets_the_share_modes() {
    let mut r = Rig::new();
    let held = r.open(r.ida, "o1", 1, BOTH | DENY_WRITE, "a").unwrap();
    assert_eq!(r.truncate(r.ida, "o2", 1, "a"), NFS4ERR_SHARE_DENIED);
    assert_eq!(r.size("a"), 4, "a refused OPEN has emptied the file");
    assert_eq!(
        r.open(r.ida, "o2", 2, WRITE, "a"),
        Err(NFS4ERR_SHARE_DENIED)
    );
    r.open(r.ida, "o2", 3, READ, "a").unwrap();
    assert_eq!(r.truncate(r.ida, "o1", 2, "a"), NFS4ERR_SHARE_DENIED);
    assert_eq!(r.size("a"), 4);
    assert_eq!(r.close(3, &held), NFS4_OK);
    assert_eq!(r.truncate(r.ida, "o2", 4, "a"), NFS4_OK);
}

/// The reply was lost and the client sends the request again on a new
/// connection.
#[test]
fn a_repeated_step_gets_the_answer_of_the_first() {
    let mut r = Rig::new();
    r.open(r.ida, "o", 1, READ, "a").unwrap();
    let open = r.open(r.ida, "o", 2, BOTH, "a").unwrap();
    let down = r.downgrade(3, &open, READ).unwrap();
    assert_ne!(open, down);
    r.connect_again();
    assert_eq!(r.downgrade(3, &open, READ), Ok(down));
    assert!(!r.has_writer("a"));
    for _ in 0..3 {
        assert_eq!(r.close(4, &down), NFS4_OK);
        r.connect_again();
    }
    // Once the owner has gone on, nobody can wait for that answer.
    let open = r.open(r.ida, "o", 5, BOTH, "a").unwrap();
    for n in [4, 6] {
        assert_eq!(r.close(n, &down), NFS4ERR_EXPIRED);
    }
    assert_eq!(r.close(6, &open), NFS4_OK);
}

/// The same for OPEN, which must not happen twice: the second answer is the
/// first one, the file is not emptied again, and one CLOSE closes it.
#[test]
fn a_repeated_open_opens_once() {
    let mut r = Rig::new();
    let (id, size) = (r.ida, [(FATTR4_SIZE, common::av_u64(0))]);
    let truncate = |r: &mut Rig, n| {
        let reply = r.call(|o| {
            o.putrootfh();
            o.open_step(n, id, b"o", 3, OPEN4_CREATE, UNCHECKED4, &size, 0, b"a");
            o.getfh();
        });
        assert_eq!(reply.0, NFS4_OK);
        let Reply::Fh(fh) = reply.1 else {
            panic!("{reply:?}")
        };
        (fh, r.c.changes[0])
    };
    let first = truncate(&mut r, 1);
    let mut ops = Ops::new();
    ops.putfh(&r.srv.uuid, first.0.inode);
    ops.write(0, 2, b"new data");
    r.c.check_ok(b"write", ops);
    r.connect_again();
    assert_eq!(truncate(&mut r, 1), first);
    assert_eq!(r.size("a"), 8, "emptied twice");

    // A file that the OPEN has made: no error because it is there now.
    let mut made = Vec::new();
    for _ in 0..3 {
        let reply = r.call(|o| {
            o.putrootfh();
            o.open_step(1, id, b"o2", 3, OPEN4_CREATE, GUARDED4, &[], 0, b"made");
        });
        let Reply::Open { stateid } = reply.1 else {
            panic!("{reply:?}")
        };
        made.push((stateid, r.c.changes[0]));
        r.connect_again();
    }
    assert!(made[0] == made[1] && made[0] == made[2]);
    assert!(r.has_writer("made"));
    assert_eq!(r.close(2, &made[0].0), NFS4_OK);
    assert!(!r.has_writer("made"));
}

/// The number of the last OPEN with anything else in the request is no
/// repetition.
#[test]
fn a_used_number_opens_nothing() {
    let mut r = Rig::new();
    let first = r.open(r.ida, "o", 7, READ, "a").unwrap();
    let id = r.ida;
    for (flags, name) in [(READ, "b"), (BOTH, "a"), (READ | DENY_WRITE, "a")] {
        assert_eq!(r.open(id, "o", 7, flags, name), Err(NFS4ERR_BAD_SEQID));
    }
    assert_eq!(r.truncate(id, "o", 7, "a"), NFS4ERR_BAD_SEQID);
    assert_eq!(r.size("a"), 4);
    // The same by another user.
    let open = |o: &mut Ops| o.open_step(7, id, b"o", READ, OPEN4_NOCREATE, 0, &[], 0, b"a");
    assert_eq!(r.as_user(open).0, NFS4ERR_BAD_SEQID);
    // In another directory.
    r.c.check_ok(b"mkdir", {
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.create_dir(b"d", 0o777);
        ops
    });
    let (status, _) = r.call(|o| {
        o.putrootfh();
        o.lookup(b"d");
        open(o);
    });
    assert_eq!(status, NFS4ERR_BAD_SEQID);
    for n in [6, 9, 7u32.wrapping_sub(1 << 31)] {
        assert_eq!(r.open(id, "o", n, READ, "b"), Err(NFS4ERR_BAD_SEQID));
    }
    // Nothing of that counted.
    assert_eq!(r.open(id, "o", 7, READ, "a"), Ok(first));
    let b = r.open(id, "o", 8, BOTH, "b").unwrap();
    assert_eq!(r.close(9, &first), NFS4_OK);
    assert_eq!(r.close(10, &b), NFS4_OK);
}

/// Clients do not agree on whether a step counts that has failed (RFC 7530
/// §9.1.7): with each error both the same number and the next one must work.
#[test]
fn after_an_error_both_numbers_are_good() {
    let mut r = Rig::new();
    let id = r.ida;
    let other = establish_client(&mut r.c, b"other");
    for name in ["denied", "private"] {
        let mode = if name == "private" { 0o600 } else { 0o666 };
        common::make_file(&mut r.c, &r.srv.uuid, id, name.as_bytes(), mode);
    }
    r.open(other, "holder", 1, BOTH | 3 << 4, "denied").unwrap();
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.create_dir(b"dir", 0o777);
    r.c.check_ok(b"mkdir", ops);
    let locked = r.open(id, "locker", 1, BOTH, "a").unwrap();
    r.lock(2, &locked, 9, "locker").unwrap();

    type Step = fn(&mut Rig, &str, u32, &[Sid; 2]) -> u32;
    fn create(r: &mut Rig, owner: &str, n: u32, how: u32, access: u32, name: &[u8]) -> u32 {
        let (id, size) = (r.ida, [(FATTR4_SIZE, common::av_u64(0))]);
        let attrs = if how == UNCHECKED4 { &size[..] } else { &[] };
        let owner = owner.as_bytes();
        r.call(|o| {
            o.putrootfh();
            o.open_step(n, id, owner, access, OPEN4_CREATE, how, attrs, 0, name);
        })
        .0
    }
    fn plain(r: &mut Rig, owner: &str, n: u32, name: &str) -> u32 {
        r.open(r.ida, owner, n, READ, name).unwrap_err()
    }
    let steps: Vec<(&str, u32, Step)> = vec![
        ("OPEN of nothing", NFS4ERR_NOENT, |r, o, n, _| {
            plain(r, o, n, "none")
        }),
        ("OPEN that is denied", NFS4ERR_SHARE_DENIED, |r, o, n, _| {
            plain(r, o, n, "denied")
        }),
        ("guarded OPEN", NFS4ERR_EXIST, |r, o, n, _| {
            create(r, o, n, GUARDED4, BOTH, b"a")
        }),
        ("OPEN of a taken name", NFS4ERR_EXIST, |r, o, n, _| {
            create(r, o, n, UNCHECKED4, BOTH, b".snapshots")
        }),
        ("OPEN of a directory", NFS4ERR_ISDIR, |r, o, n, _| {
            create(r, o, n, UNCHECKED4, BOTH, b"dir")
        }),
        ("OPEN that empties for READ", NFS4ERR_INVAL, |r, o, n, _| {
            create(r, o, n, UNCHECKED4, READ, b"a")
        }),
        ("OPEN without the right", NFS4ERR_ACCESS, |r, o, n, _| {
            let (id, o) = (r.ida, o.as_bytes());
            let open = |ops: &mut Ops| {
                ops.open_step(n, id, o, READ, OPEN4_NOCREATE, 0, &[], 0, b"private")
            };
            r.as_user(open).0
        }),
        (
            "OPEN without a directory",
            NFS4ERR_NOFILEHANDLE,
            |r, o, n, _| {
                let (id, o) = (r.ida, o.as_bytes());
                r.call(|ops| ops.open_step(n, id, o, READ, OPEN4_NOCREATE, 0, &[], 0, b"a"))
                    .0
            },
        ),
        ("OPEN in the grace period", NFS4ERR_GRACE, |r, o, n, _| {
            r.srv.shared.enter_grace_period();
            let status = plain(r, o, n, "b");
            r.srv.shared.exit_grace_period();
            status
        }),
        ("CLOSE of an old ID", NFS4ERR_OLD_STATEID, |r, _, n, s| {
            r.close(n, &s[0])
        }),
        ("CLOSE of a later ID", NFS4ERR_BAD_STATEID, |r, _, n, s| {
            let mut later = s[1];
            later[..4].copy_from_slice(&9u32.to_be_bytes());
            r.close(n, &later)
        }),
        ("OPEN_DOWNGRADE to more", NFS4ERR_INVAL, |r, _, n, s| {
            r.call(|o| o.open_downgrade(&s[1], n, 3, 2)).0
        }),
        (
            "OPEN_DOWNGRADE of an old ID",
            NFS4ERR_OLD_STATEID,
            |r, _, n, s| r.downgrade(n, &s[0], READ).unwrap_err(),
        ),
        ("LOCK that is denied", NFS4ERR_DENIED, |r, o, n, s| {
            r.lock(n, &s[1], 9, o).unwrap_err()
        }),
    ];
    let mut k = 0;
    for (what, want, step) in &steps {
        for counts in [0, 1] {
            k += 1;
            let owner = format!("o{k}");
            let first = r.open(id, &owner, 1, READ, "a").unwrap();
            let held = [first, r.open(id, &owner, 2, BOTH, "a").unwrap()];
            // It fails, and again with the same number: nothing else happened.
            for _ in 0..2 {
                assert_eq!(step(&mut r, &owner, 3, &held), *want, "{what}");
            }
            let n = 3 + counts;
            let b = r.open(id, &owner, n, READ, "b");
            let b = b.unwrap_or_else(|e| panic!("{what}, then {n}: {e}"));
            assert_eq!(r.close(n + 1, &held[1]), NFS4_OK, "{what}");
            assert_eq!(r.close(n + 2, &b), NFS4_OK, "{what}");
        }
    }
    assert_eq!(r.close(3, &locked), NFS4_OK);
    assert!(!r.has_writer("a") && !r.has_writer("b"));
}

/// An OPEN that finds no space makes no file and leaves no open.
#[test]
fn an_open_on_a_full_disk() {
    let srv = spawn_server(256);
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"c");
    let big = common::make_file(&mut c, &srv.uuid, id, b"big", 0o666);
    let mut left = 1 << 20;
    for at in (0u64..).step_by(4096) {
        let mut ops = Ops::new();
        ops.putfh(&srv.uuid, big);
        ops.write(at, 2, &[1; 4096]);
        if c.call(b"fill", ops).0 == 28 {
            break;
        }
        left -= 4096;
        assert!(left > 0, "the disk does not get full");
    }
    let mut call = |op: &dyn Fn(&mut Ops)| {
        let mut ops = Ops::new();
        ops.putrootfh();
        op(&mut ops);
        c.call(b"full", ops).0
    };
    let create = |owner: &'static [u8], n, name: String| {
        move |o: &mut Ops| {
            let how = (OPEN4_CREATE, GUARDED4);
            o.open_step(n, id, owner, 3, how.0, how.1, &[], 0, name.as_bytes())
        }
    };
    let mut made = 0;
    let refused = loop {
        let name = format!("{:0200}", made);
        match call(&create(b"o", made + 1, name.clone())) {
            NFS4_OK => made += 1,
            status => {
                assert_eq!(status, 28); // NOSPC
                break name;
            }
        }
        assert!(made < 10_000, "no error");
    };
    assert_eq!(call(&|o| o.lookup(refused.as_bytes())), NFS4ERR_NOENT);
    assert_eq!(srv.shared.state.opens_of(&srv.uuid).len(), made as usize);
    for n in [made + 1, made + 2] {
        let open = |o: &mut Ops| o.open_step(n, id, b"o", 3, 0, 0, &[], 0, b"big");
        assert_eq!(call(&open), NFS4_OK, "{n}");
    }
}

/// A LOCK with a new lock owner is a step of the open owner.
#[test]
fn a_lock_has_a_number_of_the_open_owner() {
    let mut r = Rig::new();
    let open = r.open(r.ida, "o", 1, BOTH, "a").unwrap();
    for n in [0, 1, 3, 9] {
        assert_eq!(r.lock(n, &open, 0, "l"), Err(NFS4ERR_BAD_SEQID), "{n}");
    }
    let lock = r.lock(2, &open, 0, "l").unwrap();
    r.connect_again();
    assert_eq!(r.lock(2, &open, 0, "l"), Ok(lock));
    assert_eq!(r.lock(2, &open, 1, "l"), Err(NFS4ERR_BAD_SEQID));
    assert_eq!(r.close(2, &open), NFS4ERR_BAD_SEQID);
    assert_eq!(r.close(3, &open), NFS4_OK);
}

/// LOCK with the state ID of the lock, and LOCKU, are steps of the lock owner. A
/// repeated one gets the first answer, and one that failed runs again.
#[test]
fn a_lock_owner_has_numbers_of_its_own() {
    let mut r = Rig::new();
    let other = establish_client(&mut r.c, b"other");
    let theirs = r.open(other, "o", 1, BOTH, "a").unwrap();
    let held = r.lock_new(2, other, "a", &theirs, WRITE_LT, 25, "l");
    held.unwrap();
    let open = r.open(r.ida, "o", 1, BOTH, "a").unwrap();
    let first = r.lock(2, &open, 0, "l").unwrap();
    let second = r.lock_more(1, &first, WRITE_LT, 10).unwrap();
    assert_eq!(second, later(&first, 1));
    r.connect_again();
    assert_eq!(r.lock_more(1, &first, WRITE_LT, 10), Ok(second));
    // Another request, and numbers of no step.
    let used = Err(NFS4ERR_BAD_SEQID);
    assert_eq!(r.lock_more(1, &first, WRITE_LT, 11), used);
    assert_eq!(r.lock_more(1, &first, READ_LT, 10), used);
    assert_eq!(r.unlock(1, &first, 10, 10), used);
    for n in [0, 3, 9] {
        assert_eq!(r.lock_more(n, &second, WRITE_LT, 40), used, "{n}");
        assert_eq!(r.unlock(n, &second, 0, 1), used, "{n}");
    }
    for _ in 0..3 {
        let denied = r.lock_more(2, &second, WRITE_LT, 20);
        assert_eq!(denied, Err(NFS4ERR_DENIED));
        r.connect_again();
    }
    let third = r.unlock(3, &second, 0, 1).unwrap();
    assert_eq!(third, later(&first, 2));
    r.connect_again();
    assert_eq!(r.unlock(3, &second, 0, 1), Ok(third));
    for (sid, want) in [
        (second, NFS4ERR_OLD_STATEID),
        (later(&third, 1), NFS4ERR_BAD_STATEID),
    ] {
        assert_eq!(r.lock_more(4, &sid, WRITE_LT, 40), Err(want));
        assert_eq!(r.unlock(4, &sid, 10, 10), Err(want));
    }
    // With no bytes left the lock is still there.
    let empty = r.unlock(4, &third, 0, u64::MAX).unwrap();
    let again = r.lock_more(5, &empty, WRITE_LT, 0).unwrap();
    assert_eq!(again, later(&first, 4));
    assert_eq!(r.close(3, &open), NFS4_OK);
    let gone = r.lock_more(6, &again, WRITE_LT, 0);
    assert_eq!(gone, Err(NFS4ERR_EXPIRED));
}

/// A LOCK names an open of its client and its file, which has the mode.
#[test]
fn a_lock_fits_its_open() {
    let mut r = Rig::new();
    let (id, other) = (r.ida, establish_client(&mut r.c, b"other"));
    let open = r.open(id, "o", 1, READ, "a").unwrap();
    let writes = r.open(id, "w", 1, WRITE, "a").unwrap();
    let lock = |r: &mut Rig, n, id, name, open: &Sid, kind| {
        r.lock_new(n, id, name, open, kind, 0, "l").map(drop)
    };
    for (id, name, kind, want) in [
        (other, "a", READ_LT, NFS4ERR_BAD_STATEID),
        (12345, "a", READ_LT, NFS4ERR_STALE_CLIENTID),
        (id, "b", READ_LT, NFS4ERR_BAD_STATEID),
        (id, "a", WRITE_LT, NFS4ERR_OPENMODE),
        (id, "a", WRITEW_LT, NFS4ERR_OPENMODE),
    ] {
        assert_eq!(lock(&mut r, 2, id, name, &open, kind), Err(want), "{name}");
    }
    let to_read = lock(&mut r, 2, id, "a", &writes, READ_LT);
    assert_eq!(to_read, Err(NFS4ERR_OPENMODE));
    assert!(r.srv.shared.state.locks_of(&r.srv.uuid).is_empty());
    let held = r.lock_new(2, id, "a", &open, READ_LT, 0, "l").unwrap();
    let more = r.lock_more(1, &held, WRITE_LT, 20);
    assert_eq!(more, Err(NFS4ERR_OPENMODE));
    r.lock_more(1, &held, READ_LT, 20).unwrap();
    // The same owner with the other open, which its lock goes with from now on.
    let held = r.lock_new(2, id, "a", &writes, WRITE_LT, 0, "l").unwrap();
    r.lock_more(1, &held, WRITE_LT, 20).unwrap();
    assert_eq!(
        r.lock_more(2, &later(&held, 1), READ_LT, 40),
        Err(NFS4ERR_OPENMODE)
    );
}

/// A program ends with two ranges locked and the client does not unlock them:
/// the CLOSE does, for this open only.
#[test]
fn a_close_frees_what_is_locked() {
    let mut r = Rig::new();
    let other = establish_client(&mut r.c, b"other");
    let theirs = r.open(other, "o", 1, BOTH, "a").unwrap();
    let open = r.open(r.ida, "o", 1, BOTH, "a").unwrap();
    let second = r.open(r.ida, "o2", 1, BOTH, "a").unwrap();
    let lock = r.lock(2, &open, 0, "l").unwrap();
    r.lock_more(1, &lock, WRITE_LT, 10).unwrap();
    r.lock(2, &second, 30, "l2").unwrap();
    let want = |r: &mut Rig, n, at| {
        let owner = format!("l{at}");
        r.lock_new(n, other, "a", &theirs, WRITE_LT, at, &owner)
    };
    for at in [0, 15, 30] {
        assert_eq!(want(&mut r, 2, at), Err(NFS4ERR_DENIED));
    }
    assert_eq!(r.close(3, &open), NFS4_OK);
    want(&mut r, 2, 0).unwrap();
    want(&mut r, 3, 15).unwrap();
    assert_eq!(want(&mut r, 4, 30), Err(NFS4ERR_DENIED));
    assert_eq!(r.close(3, &second), NFS4_OK);
    want(&mut r, 4, 30).unwrap();
}

/// Two ranges that a client has reclaimed are its own after the grace period.
#[test]
fn reclaimed_ranges_count_after_the_grace_period() {
    let mut r = Rig::new();
    let (id, uuid) = (r.ida, r.srv.uuid);
    let other = establish_client(&mut r.c, b"other");
    let state = std::sync::Arc::clone(&r.srv.shared.state);
    (r.srv.shared).enter_grace_period_for(std::time::Duration::from_secs(3600));
    let (_, reply) = r.call(|o| {
        o.putrootfh();
        o.lookup(b"a");
        o.open_reclaim(id, b"o", BOTH);
    });
    let Reply::Open { stateid: open } = reply else {
        panic!("{reply:?}")
    };
    let first = lock_reply(r.call(|o| {
        o.putrootfh();
        o.lookup(b"a");
        o.lock_new_reclaim(2, id, WRITE_LT, 0, 10, &open, b"l", true);
    }));
    let second = lock_reply(r.call(|o| {
        o.putrootfh();
        o.lookup(b"a");
        o.lock_owned(1, WRITE_LT, 20, 10, &first.unwrap(), true);
    }));
    let second = second.unwrap();
    assert_eq!(r.lock_more(2, &second, WRITE_LT, 40), Err(NFS4ERR_GRACE));
    r.srv.shared.exit_grace_period();
    let theirs = r.open(other, "o", 1, BOTH, "a").unwrap();
    for (n, at, free) in [(2, 9, false), (3, 12, true), (4, 29, false), (5, 30, true)] {
        let got = r.lock_new(n, other, "a", &theirs, WRITE_LT, at, "l");
        assert_eq!(got.is_ok(), free, "{at}: {got:?}");
    }
    assert_eq!(state.locks_of(&uuid).len(), 4);
}

/// OPEN_DOWNGRADE goes back to modes that were opened, and to no others.
#[test]
fn a_downgrade_names_what_was_opened() {
    let mut r = Rig::new();
    r.open(r.ida, "o", 1, READ, "a").unwrap();
    let sid = r.open(r.ida, "o", 2, BOTH, "a").unwrap();
    assert_eq!(r.downgrade(3, &sid, WRITE), Err(NFS4ERR_INVAL));
    assert!(r.has_writer("a"));
    let down = r.downgrade(3, &sid, READ).unwrap();
    assert!(!r.has_writer("a"));
    assert_eq!(r.downgrade(4, &down, BOTH), Err(NFS4ERR_INVAL));
    assert_eq!(r.close(4, &down), NFS4_OK);
}

/// Nobody can make `.snapshots` in any directory, or `.branches` in the root of
/// a volume, by any way. Who has such an entry already can get rid of it.
#[test]
fn the_names_of_the_server_are_taken() {
    let mut r = Rig::new();
    let (id, uuid) = (r.ida, r.srv.uuid);
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.create_dir(b"d", 0o777);
    ops.getfh();
    let Reply::Fh(d) = r.c.check_ok(b"mkdir", ops).pop().unwrap() else {
        panic!("no filehandle")
    };
    let mut k = 0;
    let mut ways = |r: &mut Rig, dir: u64, name: &[u8]| -> Vec<u32> {
        k += 1;
        let from = format!("from{k}");
        common::make_file(&mut r.c, &uuid, id, from.as_bytes(), 0o666);
        let mut all = vec![
            r.call(|o| {
                o.putfh(&uuid, dir);
                o.create_dir(name, 0o755);
            })
            .0,
        ];
        // A way that works must leave the name to the next one.
        let remove = |r: &mut Rig, status| {
            if status == NFS4_OK {
                let (status, _) = r.call(|o| {
                    o.putfh(&uuid, dir);
                    o.remove(name);
                });
                assert_eq!(status, NFS4_OK);
            }
        };
        remove(r, all[0]);
        for how in [UNCHECKED4, GUARDED4, EXCLUSIVE4] {
            let owner = format!("{k} {how}");
            let (status, _) = r.call(|o| {
                o.putfh(&uuid, dir);
                match how {
                    EXCLUSIVE4 => o.open_exclusive(id, owner.as_bytes(), 3, name, &[7; 8]),
                    _ => o.open(id, owner.as_bytes(), 3, OPEN4_CREATE, how, &[], 0, name),
                }
            });
            remove(r, status);
            all.push(status);
        }
        for rename in [false, true] {
            let (status, _) = r.call(|o| {
                o.putrootfh();
                if !rename {
                    o.lookup(from.as_bytes());
                }
                o.savefh();
                o.putfh(&uuid, dir);
                match rename {
                    true => o.rename(from.as_bytes(), name),
                    false => o.link(name),
                }
            });
            remove(r, status);
            all.push(status);
        }
        all
    };
    for (dir, name) in [
        (ROOT_INO, &b".snapshots"[..]),
        (ROOT_INO, b".branches"),
        (d.inode, b".snapshots"),
    ] {
        assert_eq!(ways(&mut r, dir, name), [NFS4ERR_EXIST; 6], "{name:?}");
    }
    assert_eq!(ways(&mut r, d.inode, b".branches"), [NFS4_OK; 6]);

    // As an older version could have made them.
    {
        let slot = r.srv.shared.slot();
        let mut fs = slot.fs.write().unwrap();
        fs.create(ROOT_INO, b".snapshots", 0o666, 0, 0).unwrap();
        fs.mkdir(ROOT_INO, b".branches", 0o777, 0, 0).unwrap();
    }
    assert_eq!(ways(&mut r, ROOT_INO, b".snapshots"), [NFS4ERR_EXIST; 6]);
    let (status, _) = r.call(|o| {
        o.putrootfh();
        o.savefh();
        o.rename(b".snapshots", b"old");
        o.remove(b".branches");
    });
    assert_eq!(status, NFS4_OK);
    assert_eq!(r.size("old"), 0);
}

/// The number of another step is no repetition: the file stays open, and the
/// client is told.
#[test]
fn a_used_number_closes_nothing() {
    let mut r = Rig::new();
    let a = r.open(r.ida, "o", 5, BOTH, "a").unwrap();
    for n in [5, 4, 1, 0, 5u32.wrapping_sub(1 << 31) + 1] {
        assert_eq!(r.close(n, &a), NFS4ERR_BAD_SEQID, "{n}");
        assert_eq!(r.downgrade(n, &a, READ), Err(NFS4ERR_BAD_SEQID), "{n}");
        assert!(r.has_writer("a"));
    }
    let b = r.open(r.ida, "o", 6, BOTH, "b").unwrap();
    assert_eq!(r.close(7, &a), NFS4_OK);
    // That of the CLOSE of another file.
    assert_eq!(r.close(7, &b), NFS4ERR_BAD_SEQID);
    assert!(r.has_writer("b"));
    assert_eq!(r.close(8, &b), NFS4_OK);
}

/// A state ID of before the last change, and one that was never given out.
#[test]
fn an_old_and_a_future_state_id() {
    let mut r = Rig::new();
    let first = r.open(r.ida, "o", 1, READ, "a").unwrap();
    let second = r.open(r.ida, "o", 2, WRITE, "a").unwrap();
    assert_eq!(first[4..], second[4..]);
    assert_eq!(r.close(3, &first), 10024); // OLD_STATEID
    let mut future = second;
    future[..4].copy_from_slice(&9u32.to_be_bytes());
    assert_eq!(r.close(3, &future), NFS4ERR_BAD_STATEID);
    assert!(r.has_writer("a"));
    assert_eq!(r.close(3, &second), NFS4_OK);
}
