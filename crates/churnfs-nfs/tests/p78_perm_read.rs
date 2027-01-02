//! P78: mode bits decide who may look at what (PS-02): ACCESS, LOOKUP,
//! LOOKUPP, READDIR, OPEN of existing files and READ. Status codes are the
//! literal numbers of RFC 7530 §13.1, and the expected rights are written
//! out here, not computed by the code under test.

#[path = "common/mod.rs"]
mod common;

use std::io::{Read, Write};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4::*;
use churnfs_nfs::rpc;
use churnfs_nfs::xdr::{Reader, Writer};
use common::{
    av_u32, av_u64, establish_client, has_attr, spawn_concurrent_server, spawn_read_only_server,
    NfsClient, Ops, Reply, TestServer,
};

const OK: u32 = 0;
const NOENT: u32 = 2;
const ACCESS: u32 = 13;
const NOTDIR: u32 = 20;
const INVAL: u32 = 22;
const ROFS: u32 = 30;
const GRACE: u32 = 10013;
const STALE_CLIENTID: u32 = 10022;
const SEQ_FALSE_RETRY: u32 = 10076;

/// uid, gid and supplementary groups of a caller. Fixtures are 1000:3000.
type Who = (u32, u32, &'static [u32]);
const OWNER: Who = (1000, 1000, &[]);
const MEMBER: Who = (1001, 1001, &[3000]);
const STRANGER: Who = (1002, 1002, &[]);
const ROOT: Who = (0, 0, &[]);

/// An object by inode number, live or in a snapshot.
#[derive(Clone, Copy)]
enum At {
    Live(u64),
    Snap(u32, u64),
}
use At::*;

struct T {
    c: NfsClient,
    id: u64,
    srv: TestServer,
    opens: u32,
}

impl T {
    fn new() -> T {
        let srv = spawn_concurrent_server(4096);
        let mut c = NfsClient::connect(&srv.addr);
        let id = establish_client(&mut c, b"p78");
        T {
            c,
            id,
            srv,
            opens: 0,
        }
    }

    /// Prepare something in the engine, past all checks.
    fn setup<R>(&self, f: impl FnOnce(&mut Fs) -> R) -> R {
        f(&mut self.srv.shared.slot().fs.write().unwrap())
    }

    /// A file of 1000:3000 with some data.
    fn file(&self, dir: u64, name: &str, mode: u32) -> u64 {
        self.setup(|fs| {
            let ino = fs.create(dir, name.as_bytes(), mode, 1000, 3000).unwrap();
            fs.write(ino, 0, b"data").unwrap();
            ino
        })
    }

    /// A directory of 1000:3000.
    fn dir(&self, name: &str, mode: u32) -> u64 {
        self.setup(|fs| {
            fs.mkdir(ROOT_INO, name.as_bytes(), mode, 1000, 3000)
                .unwrap()
        })
    }

    fn snapshot(&self) -> u32 {
        self.setup(|fs| {
            fs.commit().unwrap();
            let id = fs.snapshot_create(b"snap").unwrap();
            fs.commit().unwrap();
            id as u32
        })
    }

    /// PUTFH and `op` as `who`: status and the last reply.
    fn call(&mut self, who: Who, at: At, op: impl FnOnce(&mut Ops)) -> (u32, Reply) {
        self.c.set_cred(who.0, who.1, who.2);
        self.send(at, op)
    }

    fn send(&mut self, at: At, op: impl FnOnce(&mut Ops)) -> (u32, Reply) {
        let mut ops = Ops::new();
        match at {
            Live(ino) => ops.putfh(&self.srv.uuid, ino),
            Snap(snap_id, inode) => {
                let mut w = Writer::new();
                SnapFileHandle {
                    fs_uuid: self.srv.uuid,
                    snap_id,
                    inode,
                }
                .encode(&mut w);
                ops.putfh_raw(&w.into_bytes());
            }
        }
        op(&mut ops);
        let (status, mut res) = self.c.call(b"p78", ops);
        assert!(res.len() > 1, "PUTFH failed: {res:?}");
        (status, res.pop().unwrap())
    }

    fn access(&mut self, who: Who, at: At) -> (u32, u32) {
        match self.call(who, at, |o| o.access(0x3f)).1 {
            Reply::Access { supported, granted } => (supported, granted),
            r => panic!("{r:?}"),
        }
    }

    fn lookup(&mut self, who: Who, at: At, name: &str) -> u32 {
        self.call(who, at, |o| o.lookup(name.as_bytes())).0
    }

    /// READ without any OPEN.
    fn read(&mut self, who: Who, at: At) -> u32 {
        let (status, reply) = self.call(who, at, |o| o.read(0, 100));
        if status == OK {
            assert!(
                matches!(&reply, Reply::Read { data, .. } if data == b"data"),
                "{reply:?}"
            );
        }
        status
    }

    /// OPEN of an existing file; flags as in `Ops::open`.
    fn open(&mut self, who: Who, dir: At, name: &str, flags: u32) -> u32 {
        let (id, owner) = (self.id, self.owner());
        self.call(who, dir, |o| {
            o.open_nocreate(id, &owner, flags, name.as_bytes())
        })
        .0
    }

    /// A new open owner, so that no OPEN is a replay of another.
    fn owner(&mut self) -> Vec<u8> {
        self.opens += 1;
        format!("o{}", self.opens).into_bytes()
    }

    /// OPEN with CREATE for reading and writing, and the file's inode.
    fn create(&mut self, who: Who, dir: u64, name: &str, mode: u32) -> Result<u64, u32> {
        let (id, owner) = (self.id, self.owner());
        let (status, reply) = self.call(who, Live(dir), |o| {
            o.open_create(id, &owner, 3, name.as_bytes(), mode);
            o.getfh();
        });
        match reply {
            Reply::Fh(fh) => Ok(fh.inode),
            _ => Err(status),
        }
    }

    fn exclusive(&mut self, who: Who, name: &str) -> u32 {
        let (id, owner) = (self.id, self.owner());
        self.call(who, Live(ROOT_INO), |o| {
            o.open_exclusive(id, &owner, 3, name.as_bytes(), &[7; 8])
        })
        .0
    }

    fn data(&self, ino: u64) -> Vec<u8> {
        self.setup(|fs| fs.read(ino, 0, 100).unwrap())
    }
}

/// Send `ops` with AUTH_NONE. Returns the COMPOUND reply as words, from the
/// overall status on.
fn raw_reply(addr: std::net::SocketAddr, ops: Ops) -> Vec<u32> {
    let mut w = Writer::new();
    for v in [1, 0, 2, rpc::NFS_PROGRAM, rpc::NFS_VERSION, 1] {
        w.u32(v); // xid, CALL, RPC version, program, version, COMPOUND
    }
    for _ in 0..4 {
        w.u32(0); // AUTH_NONE credential and verifier
    }
    w.string(b"");
    w.u32(0); // minor version
    w.raw(&ops.finish());
    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(std::time::Duration::from_secs(15)))
        .unwrap();
    s.write_all(&rpc::frame_record(&w.into_bytes())).unwrap();
    let mut len = [0; 4];
    s.read_exact(&mut len).unwrap();
    let mut reply = vec![0; (u32::from_be_bytes(len) & 0x7fff_ffff) as usize];
    s.read_exact(&mut reply).unwrap();
    let mut r = Reader::new(&reply);
    let words: Vec<u32> = std::iter::from_fn(|| r.u32().ok()).collect();
    words[6..].to_vec() // after the RPC header
}

#[test]
fn files_follow_their_mode() {
    let mut t = T::new();
    // ACCESS bits: READ 1, MODIFY and EXTEND 0xc, EXECUTE 0x20.
    const NO: u32 = ACCESS;
    #[rustfmt::skip]
    let table: [(u32, Who, u32, u32, u32, u32); 24] = [
        // mode, caller, ACCESS, OPEN read, OPEN write, READ by handle
        (0o600, OWNER,    0x0d, OK, OK, OK),
        (0o600, MEMBER,   0x00, NO, NO, NO),
        (0o600, STRANGER, 0x00, NO, NO, NO),
        (0o600, ROOT,     0x0d, OK, OK, OK),
        (0o640, OWNER,    0x0d, OK, OK, OK),
        (0o640, MEMBER,   0x01, OK, NO, OK),
        (0o640, STRANGER, 0x00, NO, NO, NO),
        (0o640, ROOT,     0x0d, OK, OK, OK),
        (0o644, OWNER,    0x0d, OK, OK, OK),
        (0o644, MEMBER,   0x01, OK, NO, OK),
        (0o644, STRANGER, 0x01, OK, NO, OK),
        (0o644, ROOT,     0x0d, OK, OK, OK),
        (0o400, OWNER,    0x01, OK, NO, OK),
        (0o400, MEMBER,   0x00, NO, NO, NO),
        (0o400, STRANGER, 0x00, NO, NO, NO),
        (0o400, ROOT,     0x0d, OK, OK, OK),
        // A program that can only be executed: a client reads it to run
        // it, and learns from ACCESS that a plain read is not allowed.
        (0o111, OWNER,    0x20, OK, NO, OK),
        (0o111, MEMBER,   0x20, OK, NO, OK),
        (0o111, STRANGER, 0x20, OK, NO, OK),
        (0o111, ROOT,     0x2d, OK, OK, OK),
        // READ allows the owner whatever the mode, OPEN does not.
        (0o000, OWNER,    0x00, NO, NO, OK),
        (0o000, MEMBER,   0x00, NO, NO, NO),
        (0o000, STRANGER, 0x00, NO, NO, NO),
        (0o000, ROOT,     0x0d, OK, OK, OK),
    ];
    for (mode, who, access, open_r, open_w, read) in table {
        let name = format!("f{mode:o}-{}", who.0);
        let what = format!("{name} (mode {mode:o})");
        let ino = t.file(ROOT_INO, &name, mode);
        assert_eq!(t.access(who, Live(ino)), (0x2d, access), "ACCESS {what}");
        let root = Live(ROOT_INO);
        assert_eq!(t.open(who, root, &name, 1), open_r, "OPEN read {what}");
        assert_eq!(t.open(who, root, &name, 2), open_w, "OPEN write {what}");
        assert_eq!(t.read(who, Live(ino)), read, "READ {what}");
    }
    // Keeping others from reading needs the right to write.
    t.file(ROOT_INO, "deny", 0o644);
    assert_eq!(t.open(STRANGER, Live(ROOT_INO), "deny", 1 | 1 << 4), ACCESS);
}

#[test]
fn directories_follow_their_mode() {
    let mut t = T::new();
    // READ 1, LOOKUP and EXECUTE 0x22, MODIFY, EXTEND and DELETE 0x1c.
    for (mode, who, access, lookup, readdir) in [
        (0o700, OWNER, 0x3f, OK, OK),
        (0o700, MEMBER, 0x00, ACCESS, ACCESS),
        (0o700, STRANGER, 0x00, ACCESS, ACCESS),
        (0o700, ROOT, 0x3f, OK, OK),
        (0o711, OWNER, 0x3f, OK, OK),
        (0o711, STRANGER, 0x22, OK, ACCESS),
        (0o711, ROOT, 0x3f, OK, OK),
        (0o744, STRANGER, 0x01, ACCESS, OK),
        (0o000, ROOT, 0x3f, OK, OK),
    ] {
        let name = format!("d{mode:o}-{}", who.0);
        let dir = t.dir(&name, mode);
        t.file(dir, "f", 0o644);
        let dir = Live(dir);
        assert_eq!(t.access(who, dir), (0x3f, access), "ACCESS {name}");
        for child in ["f", ".", "..", ".snapshots"] {
            assert_eq!(t.lookup(who, dir, child), lookup, "LOOKUP {name}/{child}");
        }
        // Whether a name exists is not for everyone to know either.
        let missing = if lookup == OK { NOENT } else { lookup };
        assert_eq!(t.lookup(who, dir, "no"), missing, "LOOKUP {name}/no");
        assert_eq!(t.open(who, dir, "no", 1), missing, "OPEN {name}/no");
        assert_eq!(t.open(who, dir, "f", 1), lookup, "OPEN {name}/f");
        assert_eq!(t.call(who, dir, |o| o.lookupp()).0, lookup, "LOOKUPP");
        let want = [FATTR4_RDATTR_ERROR];
        let got = t.call(who, dir, |o| o.readdir(0, 8192, &want)).0;
        assert_eq!(got, readdir, "READDIR {name}");
    }
}

/// What is not a directory answers as before, whoever asks.
#[test]
fn lookups_in_a_file_are_notdir() {
    let mut t = T::new();
    let f = Live(t.file(ROOT_INO, "f", 0o600));
    for who in [STRANGER, ROOT] {
        assert_eq!(t.lookup(who, f, "."), OK);
        for name in ["..", ".snapshots", "x"] {
            assert_eq!(t.lookup(who, f, name), NOTDIR, "{name}");
        }
        assert_eq!(t.call(who, f, |o| o.lookupp()).0, NOTDIR);
        assert_eq!(t.call(who, f, |o| o.readdir(0, 8192, &[])).0, NOTDIR);
        assert_eq!(t.open(who, f, "x", 1), NOTDIR);
    }
}

/// r without x on a directory shows names and nothing else.
#[test]
fn readdir_without_search_shows_names_only() {
    let mut t = T::new();
    let dir = t.dir("d", 0o744);
    t.file(dir, "a", 0o644);
    t.file(dir, "b", 0o644);
    let snap = t.snapshot();
    let plain = [FATTR4_SIZE, FATTR4_FILEHANDLE];
    let with_error = [FATTR4_SIZE, FATTR4_RDATTR_ERROR, FATTR4_FILEHANDLE];
    for at in [Live(dir), Snap(snap, dir)] {
        assert_eq!(
            t.call(STRANGER, at, |o| o.readdir(0, 8192, &plain)).0,
            ACCESS
        );
        for (who, want) in [
            (STRANGER, vec![(FATTR4_RDATTR_ERROR, av_u32(ACCESS))]),
            (OWNER, vec![]),
        ] {
            let (_, reply) = t.call(who, at, |o| o.readdir(0, 8192, &with_error));
            let Reply::Dir { entries, eof: true } = reply else {
                panic!("{reply:?}")
            };
            let mut names: Vec<_> = entries.iter().map(|e| e.name.as_slice()).collect();
            names.sort();
            assert_eq!(names, [b"a", b"b"]);
            for e in entries {
                if who == STRANGER {
                    assert_eq!(e.attrs, want);
                } else {
                    assert!(has_attr(&e.attrs, FATTR4_FILEHANDLE), "{e:?}");
                }
            }
        }
    }
}

/// Linux asks only for attributes the server says it supports. Without
/// rdattr_error the listing above would fail for it as a whole.
#[test]
fn rdattr_error_is_a_supported_attribute() {
    let mut t = T::new();
    let want = [FATTR4_SUPPORTED_ATTRS, FATTR4_RDATTR_ERROR];
    let (_, reply) = t.call(ROOT, Live(ROOT_INO), |o| o.getattr(&want));
    let Reply::Attrs(attrs) = reply else {
        panic!("{reply:?}")
    };
    // bitmap4: number of words, then the words; attribute 11 is in the first.
    let words = u32::from_be_bytes(attrs[0].1[4..8].try_into().unwrap());
    assert_eq!((attrs[0].0, words >> 11 & 1), (0, 1), "{attrs:?}");
    assert_eq!(attrs[1], (11, av_u32(OK)));
}

/// READLINK (27) needs no right on the link, and works on links only.
#[test]
fn anyone_may_read_a_link() {
    let mut t = T::new();
    let link = t.setup(|fs| {
        fs.symlink(ROOT_INO, b"l", b"some/where", 1000, 3000)
            .unwrap()
    });
    let f = t.file(ROOT_INO, "f", 0o644);
    let snap = t.snapshot();
    assert_eq!(OP_READLINK, 27);
    for who in [OWNER, STRANGER, ROOT] {
        for at in [Live(link), Snap(snap, link)] {
            let (status, reply) = t.call(who, at, |o| o.readlink());
            assert_eq!(status, OK);
            assert!(matches!(&reply, Reply::Link(l) if l == b"some/where"));
        }
        for not_a_link in [f, ROOT_INO] {
            assert_eq!(t.call(who, Live(not_a_link), |o| o.readlink()).0, INVAL);
        }
    }
}

/// Every page of a long directory takes the lock and checks again.
#[test]
fn long_directories_can_be_listed() {
    let mut t = T::new();
    let dir = t.dir("d", 0o700);
    t.setup(|fs| {
        for i in 0..400 {
            fs.create(dir, format!("f{i:03}").as_bytes(), 0o600, 1000, 3000)
                .unwrap();
        }
    });
    let uuid = t.srv.uuid;
    t.c.set_cred(1000, 1000, &[]);
    for maxcount in [2048, 1 << 20] {
        let all = t.c.readdir_all(&uuid, dir, maxcount, &[FATTR4_SIZE]);
        assert_eq!(all.len(), 400);
    }
}

#[test]
fn snapshots_follow_the_mode_they_saved() {
    let mut t = T::new();
    let dir = t.dir("d", 0o700);
    let inner = t.file(dir, "f", 0o644);
    let secret = t.file(ROOT_INO, "secret", 0o600);
    let snap = t.snapshot();
    // The live objects may be opened up later; the snapshot keeps its modes.
    t.setup(|fs| {
        for ino in [dir, secret] {
            let open = churnfs_core::engine::SetAttrs {
                mode: Some(0o777),
                ..Default::default()
            };
            fs.setattr(ino, &open).unwrap();
        }
    });
    assert_eq!(t.read(STRANGER, Live(secret)), OK);
    for (who, want, dir_bits, file_bits) in [
        (STRANGER, ACCESS, 0, 0),
        (OWNER, OK, 0x23, 0x01),
        (ROOT, OK, 0x23, 0x01),
    ] {
        let (root, d) = (Snap(snap, ROOT_INO), Snap(snap, dir));
        assert_eq!(t.lookup(who, root, "secret"), OK);
        assert_eq!(t.access(who, d), (0x3f, dir_bits));
        assert_eq!(t.access(who, Snap(snap, secret)), (0x2d, file_bits));
        assert_eq!(t.read(who, Snap(snap, secret)), want);
        assert_eq!(t.open(who, root, "secret", 1), want);
        for name in ["f", ".", ".."] {
            assert_eq!(t.lookup(who, d, name), want, "{name}");
        }
        assert_eq!(t.call(who, d, |o| o.lookupp()).0, want);
        assert_eq!(t.call(who, d, |o| o.readdir(0, 8192, &[])).0, want);
        assert_eq!(t.open(who, d, "f", 1), want);
        // A handle works without its path, as everywhere in NFS.
        assert_eq!(t.read(who, Snap(snap, inner)), OK);
    }
}

/// The file that holds the xattrs cannot be reached by name.
#[test]
fn xattr_file_is_hidden() {
    let mut t = T::new();
    let f = t.file(ROOT_INO, "f", 0o644);
    t.setup(|fs| fs.setxattr(f, b"user.tag", b"value").unwrap());
    let sub = t.dir("sub", 0o777);
    let snap = t.snapshot();
    for who in [ROOT, STRANGER] {
        for root in [Live(ROOT_INO), Snap(snap, ROOT_INO)] {
            assert_eq!(t.lookup(who, root, ".xattrs"), NOENT);
            assert_eq!(t.open(who, root, ".xattrs", 1), NOENT);
        }
        assert_eq!(t.create(who, ROOT_INO, ".xattrs", 0o644), Err(ACCESS));
        // The name means nothing elsewhere.
        assert!(t.create(who, sub, ".xattrs", 0o666).is_ok());
    }
    t.setup(|fs| {
        let value = fs.getxattr(f, b"user.tag").unwrap();
        assert_eq!(value.as_deref(), Some(&b"value"[..]));
    });
}

#[test]
fn truncating_by_open_needs_write() {
    let mut t = T::new();
    let f = t.file(ROOT_INO, "f", 0o644);
    let truncate = |t: &mut T, who| {
        let (id, owner) = (t.id, t.owner());
        let attrs = [(FATTR4_SIZE, av_u64(0))];
        t.call(who, Live(ROOT_INO), |o| {
            o.open(id, &owner, 3, OPEN4_CREATE, UNCHECKED4, &attrs, 0, b"f")
        })
        .0
    };
    assert_eq!(truncate(&mut t, STRANGER), ACCESS);
    assert_eq!(t.data(f), b"data");
    assert_eq!(truncate(&mut t, OWNER), OK);
    assert_eq!(t.data(f), b"");
}

/// O_CREAT with a mode that would not let the creator open the file again:
/// git writes its objects this way.
#[test]
fn creators_keep_access_to_read_only_files() {
    let mut t = T::new();
    for mode in [0o444, 0o000] {
        let f = t.create(OWNER, ROOT_INO, &format!("{mode:o}"), mode);
        let f = Live(f.unwrap());
        let write = |o: &mut Ops| {
            o.write(0, UNSTABLE4, b"data");
            o.commit();
        };
        assert_eq!(t.call(OWNER, f, write).0, OK);
        assert_eq!(t.read(OWNER, f), OK);
        // A client may use another connection, and a stateid of zeros.
        let mut second = NfsClient::connect(&t.srv.addr);
        std::mem::swap(&mut t.c, &mut second);
        assert_eq!(t.call(OWNER, f, write).0, OK);
        assert_eq!(t.read(OWNER, f), OK);
        let others = if mode == 0 { ACCESS } else { OK };
        assert_eq!(t.read(STRANGER, f), others);
        // The next OPEN is judged by the mode, for the owner too.
        assert_eq!(
            t.open(OWNER, Live(ROOT_INO), &format!("{mode:o}"), 3),
            ACCESS
        );
    }
}

/// An OPEN refused for the client or the grace period leaves no trace, so
/// that repeating it creates the file: its mode would refuse the creator.
#[test]
fn a_refused_open_creates_and_truncates_nothing() {
    let mut t = T::new();
    let f = t.file(ROOT_INO, "f", 0o644);
    let id = t.id;
    for (mode, name) in [(0o444, "r"), (0o000, "none")] {
        for want in [STALE_CLIENTID, GRACE] {
            if want == GRACE {
                let long = std::time::Duration::from_secs(60);
                t.srv.shared.enter_grace_period_for(long);
            } else {
                t.id = id + 1000;
            }
            assert_eq!(t.create(OWNER, ROOT_INO, name, mode), Err(want));
            assert_eq!(t.exclusive(OWNER, "x"), want);
            let (client, owner) = (t.id, t.owner());
            let truncate = |o: &mut Ops| {
                let size = [(FATTR4_SIZE, av_u64(0))];
                o.open(client, &owner, 3, OPEN4_CREATE, UNCHECKED4, &size, 0, b"f")
            };
            assert_eq!(t.call(OWNER, Live(ROOT_INO), truncate).0, want);
            assert_eq!(t.data(f), b"data");
            for name in [name, "x"] {
                assert_eq!(t.lookup(OWNER, Live(ROOT_INO), name), NOENT);
            }
            t.id = id;
            t.srv.shared.exit_grace_period();
        }
        assert!(t.create(OWNER, ROOT_INO, name, mode).is_ok(), "{name}");
    }
}

#[test]
fn only_the_creator_can_replay_an_exclusive_create() {
    let mut t = T::new();
    assert_eq!(t.exclusive(OWNER, "x"), OK);
    assert_eq!(t.exclusive(STRANGER, "x"), ACCESS);
    assert_eq!(t.exclusive(OWNER, "x"), OK);
}

/// After a server restart the owner gets back even a file it could not open
/// again; nobody else does.
#[test]
fn reclaim_checks_the_caller() {
    let mut t = T::new();
    let read_only = Live(t.file(ROOT_INO, "ro", 0o444));
    let secret = Live(t.file(ROOT_INO, "secret", 0o600));
    t.srv
        .shared
        .enter_grace_period_for(std::time::Duration::from_secs(60));
    let id = t.id;
    for (who, file, flags, want) in [
        (STRANGER, read_only, 3, ACCESS),
        (STRANGER, secret, 1, ACCESS),
        (STRANGER, read_only, 1, OK),
        (OWNER, read_only, 3, OK),
    ] {
        let owner = t.owner();
        let got = t.call(who, file, |o| o.open_reclaim(id, &owner, flags)).0;
        assert_eq!(got, want, "uid {} access {flags}", who.0);
    }
}

#[test]
fn auth_none_has_no_special_rights() {
    let mut t = T::new();
    let f = t.setup(|fs| fs.create(ROOT_INO, b"f", 0o600, 0, 0).unwrap());
    t.c.set_auth_none();
    assert_eq!(t.send(Live(f), |o| o.read(0, 100)).0, ACCESS);
    let id = t.id;
    let open = |o: &mut Ops| o.open_nocreate(id, b"none", 1, b"f");
    assert_eq!(t.send(Live(ROOT_INO), open).0, ACCESS);
}

#[test]
fn read_only_servers_grant_no_changes() {
    let srv = spawn_read_only_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.access(0x3f);
    let res = c.check_ok(b"access", ops);
    assert!(
        matches!(
            res[1],
            Reply::Access {
                supported: 0x3f,
                granted: 0x23
            }
        ),
        "{res:?}"
    );
    // The refusal of SETATTR ends with an empty attrsset.
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.setattr(&[(FATTR4_MODE, av_u32(0o700))]);
    assert_eq!(
        raw_reply(srv.addr, ops),
        [ROFS, 0, 2, OP_PUTFH, 0, OP_SETATTR, ROFS, 0]
    );
}

/// Linux takes a file as created only if `before` and `after` differ, and
/// then does not hold the mode against the creator.
#[test]
fn open_tells_whether_it_created_the_file() {
    let t = T::new();
    let changed = |createmode: u32, name: &[u8], owner: &[u8]| {
        let mut ops = Ops::new();
        ops.putfh(&t.srv.uuid, ROOT_INO);
        if createmode == EXCLUSIVE4 {
            ops.open_exclusive(t.id, owner, 3, name, &[7; 8]);
        } else {
            let attrs = [(FATTR4_MODE, av_u32(0o666))];
            ops.open(t.id, owner, 3, OPEN4_CREATE, createmode, &attrs, 0, name);
        }
        let r = raw_reply(t.srv.addr, ops);
        // Status, tag, count, PUTFH, OPEN, stateid (4), atomic, before (2),
        // after (2).
        assert_eq!(r[..7], [0, 0, 2, OP_PUTFH, 0, OP_OPEN, 0]);
        r[12..14] != r[14..16]
    };
    assert!(changed(UNCHECKED4, b"u", b"1"));
    assert!(!changed(UNCHECKED4, b"u", b"2"));
    assert!(changed(GUARDED4, b"g", b"3"));
    assert!(changed(EXCLUSIVE4, b"e", b"4"));
    // Linux does not look at the values for O_EXCL.
    assert!(!changed(EXCLUSIVE4, b"e", b"5"), "replay");
}

/// A client sends the calls of all its users over one connection.
#[test]
fn each_call_is_judged_by_its_own_caller() {
    let mut t = T::new();
    let f = Live(t.file(ROOT_INO, "f", 0o600));
    for (who, want) in [
        (OWNER, OK),
        (STRANGER, ACCESS),
        (ROOT, OK),
        (STRANGER, ACCESS),
        (OWNER, OK),
    ] {
        assert_eq!(t.read(who, f), want);
    }
}

/// A cached reply is only for the caller it was made for.
#[test]
fn replies_are_not_replayed_to_others() {
    let mut t = T::new();
    let f = t.file(ROOT_INO, "f", 0o600);
    let uuid = t.srv.uuid;
    let is_data = |r: &Reply| matches!(r, Reply::Read { data, .. } if data == b"data");

    // By xid, on one connection.
    let read = || {
        let mut ops = Ops::new();
        ops.putfh(&uuid, f);
        ops.read(0, 100);
        ops.finish()
    };
    for (who, want) in [(OWNER, OK), (STRANGER, ACCESS), (OWNER, OK)] {
        t.c.set_cred(who.0, who.1, who.2);
        let (status, res) = t.c.call_with_xid(b"p78", read(), 0x7800);
        assert_eq!(status, want, "uid {}", who.0);
        assert_eq!(is_data(&res[1]), want == OK);
    }

    // By session slot, from any connection.
    t.c.set_cred(OWNER.0, OWNER.1, OWNER.2);
    let mut ops = Ops::new();
    ops.exchange_id(&[0x78; 8], b"p78");
    let Reply::ClientId(client) = t.c.check_ok(b"exchange_id", ops)[0] else {
        panic!("no client id")
    };
    let mut ops = Ops::new();
    ops.create_session(client, 1, 1);
    let Reply::Session(sid) = t.c.check_ok(b"create_session", ops)[0] else {
        panic!("no session")
    };
    for (who, want) in [(OWNER, OK), (STRANGER, SEQ_FALSE_RETRY), (OWNER, OK)] {
        let mut c = NfsClient::connect(&t.srv.addr);
        c.set_cred(who.0, who.1, who.2);
        let mut ops = Ops::new();
        ops.sequence(&sid, 1, 0, true);
        ops.putfh(&uuid, f);
        ops.read(0, 100);
        let (status, res) = c.call(b"p78", ops);
        assert_eq!(status, want, "uid {}", who.0);
        assert_eq!(res.iter().any(is_data), want == OK);
    }
}
