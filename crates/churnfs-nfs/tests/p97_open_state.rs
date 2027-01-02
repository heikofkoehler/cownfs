//! Opens over the wire: one record for each file of an owner, one sequence
//! number for each owner, repeated requests, and share modes between two
//! owners of one client.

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
}

impl Rig {
    fn new() -> Rig {
        let srv = spawn_server(4096);
        let mut c = NfsClient::connect(&srv.addr);
        let ida = establish_client(&mut c, b"c");
        for name in [b"a", b"b"] {
            let ino = common::create_file(&mut c, &srv.uuid, ida, ROOT_INO, name, 0o666);
            let mut ops = Ops::new();
            ops.putfh(&srv.uuid, ino);
            ops.write(0, 2, b"data");
            c.check_ok(b"write", ops);
        }
        // What made the files is closed.
        let mut r = Rig { c, srv, ida };
        for (n, name) in [(2, "a"), (4, "b")] {
            let sid = r.open(r.ida, "owner", n, READ, name).unwrap();
            assert_eq!(r.close(n + 1, &sid), NFS4_OK);
        }
        r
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

    /// Whether A or B has the file open for writing.
    fn has_writer(&mut self, name: &str) -> bool {
        let id = establish_client(&mut self.c, b"probe");
        match self.open(id, "p", 1, READ | DENY_WRITE, name) {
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

/// An OPEN that fails counts for the client, and the server does not see it
/// yet: the next CLOSE must work all the same.
#[test]
fn a_close_after_a_failed_open() {
    let mut r = Rig::new();
    let a = r.open(r.ida, "o", 1, BOTH, "a").unwrap();
    assert_eq!(r.open(r.ida, "o", 2, READ, "none"), Err(NFS4ERR_NOENT));
    assert_eq!(r.close(3, &a), NFS4_OK);
    assert!(!r.has_writer("a"));
}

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
    // It does not keep itself out.
    assert_eq!(r.truncate(r.ida, "o1", 2, "a"), NFS4_OK);
    assert_eq!(r.size("a"), 0);
    let mut held = held;
    held[..4].copy_from_slice(&1u32.to_be_bytes());
    assert_eq!(r.close(3, &held), NFS4_OK);
    assert_eq!(r.truncate(r.ida, "o2", 4, "a"), NFS4_OK);
}

/// The reply was lost and the client sends the request again on a new
/// connection.
#[test]
fn a_repeated_step_gets_the_answer_of_the_first() {
    let mut r = Rig::new();
    let open = r.open(r.ida, "o", 1, BOTH, "a").unwrap();
    let down = r.downgrade(2, &open, READ).unwrap();
    assert_ne!(open, down);
    r.connect_again();
    assert_eq!(r.downgrade(2, &open, READ), Ok(down));
    assert!(!r.has_writer("a"));
    for _ in 0..3 {
        assert_eq!(r.close(3, &down), NFS4_OK);
        r.connect_again();
    }
    // Once the owner has gone on, nobody can wait for that answer.
    let open = r.open(r.ida, "o", 4, BOTH, "a").unwrap();
    for n in [3, 5] {
        assert_eq!(r.close(n, &down), NFS4ERR_EXPIRED);
    }
    assert_eq!(r.close(5, &open), NFS4_OK);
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
