//! P76: new files belong to the caller (PS-01), in every create path.
//! Status codes are the literal numbers of RFC 7530 §13.1.

#[path = "common/mod.rs"]
mod common;

use std::io::{Read, Write};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4::*;
use churnfs_nfs::rpc;
use churnfs_nfs::xdr::{Reader, Writer};
use common::{
    attr_string, attr_time, attr_u32, av_string, av_u32, create_file, establish_client,
    spawn_server, spawn_server_with_quotas, NfsClient, Ops, Reply, TestServer,
};

const PERM: u32 = 1;
const NOENT: u32 = 2;
const DQUOT: u32 = 69;
const BADOWNER: u32 = 10039;

const NAMES: [&str; 6] = ["alice", "alice@example.com", "", "-2", "+5", "4294967295"];

/// Every way to create an object.
#[derive(Debug, Clone, Copy, PartialEq)]
enum How {
    Unchecked,
    Guarded,
    Exclusive,
    Dir,
    Symlink,
}
use How::*;

struct T {
    c: NfsClient,
    id: u64,
    srv: TestServer,
}

impl T {
    fn new(srv: TestServer) -> T {
        let mut c = NfsClient::connect(&srv.addr);
        let id = establish_client(&mut c, b"p76");
        T { c, id, srv }
    }

    /// Create `name` in `dir` with `attrs` (and a mode, where one applies).
    fn create(
        &mut self,
        how: How,
        dir: u64,
        name: &str,
        attrs: &[(u32, Vec<u8>)],
    ) -> Result<u64, u32> {
        // A directory needs x for anything to be created in it.
        let mode = if how == Dir { 0o755 } else { 0o644 };
        let mut with_mode = vec![(FATTR4_MODE, av_u32(mode))];
        with_mode.extend_from_slice(attrs);
        let n = name.as_bytes();
        let mut ops = Ops::new();
        ops.putfh(&self.srv.uuid, dir);
        match how {
            Unchecked | Guarded => {
                let kind = if how == Guarded { GUARDED4 } else { UNCHECKED4 };
                ops.open(self.id, b"o", 3, OPEN4_CREATE, kind, &with_mode, 0, n);
            }
            Exclusive => {
                assert!(attrs.is_empty(), "EXCLUSIVE4 carries no attributes");
                ops.open_exclusive(self.id, b"o", 3, n, &[7; 8]);
            }
            Dir => ops.create_raw_attrs(NF4DIR, n, &with_mode),
            Symlink => ops.create_symlink_attrs(n, b"target", attrs),
        }
        ops.getfh();
        let (status, res) = self.c.call(b"create", ops);
        match res.last() {
            Some(Reply::Fh(fh)) if status == 0 => Ok(fh.inode),
            _ => Err(status),
        }
    }

    /// Owner, group and mode.
    fn owner(&mut self, ino: u64) -> (String, String, u32) {
        let want = [FATTR4_OWNER, FATTR4_OWNER_GROUP, FATTR4_MODE];
        let a = self.c.getattr(&self.srv.uuid, ino, &want).unwrap();
        (
            attr_string(&a, FATTR4_OWNER),
            attr_string(&a, FATTR4_OWNER_GROUP),
            attr_u32(&a, FATTR4_MODE) & 0o7777,
        )
    }

    fn assert_owner(&mut self, ino: u64, uid: u32, gid: u32, what: &str) {
        let (u, g, _) = self.owner(ino);
        assert_eq!((u, g), (uid.to_string(), gid.to_string()), "{what}");
    }

    fn assert_missing(&mut self, name: &str) {
        let r = self.c.lookup_fh(&self.srv.uuid, ROOT_INO, name.as_bytes());
        assert_eq!(r.err(), Some(NOENT), "{name} was created");
    }

    fn setattr(&mut self, ino: u64, attrs: &[(u32, Vec<u8>)]) -> u32 {
        let mut ops = Ops::new();
        ops.putfh(&self.srv.uuid, ino);
        ops.setattr(attrs);
        self.c.call(b"setattr", ops).0
    }

    fn write_blocks(&mut self, ino: u64, blocks: usize) -> u32 {
        let mut ops = Ops::new();
        ops.putfh(&self.srv.uuid, ino);
        ops.write(0, FILE_SYNC4, &vec![1; blocks * 4096]);
        self.c.call(b"write", ops).0
    }

    /// A user with uid 1000, gid 1000 and group 2000.
    fn as_user(&mut self) {
        self.c.set_cred(1000, 1000, &[2000]);
    }
}

fn owner(s: &str) -> (u32, Vec<u8>) {
    (FATTR4_OWNER, av_string(s.as_bytes()))
}

fn group(s: &str) -> (u32, Vec<u8>) {
    (FATTR4_OWNER_GROUP, av_string(s.as_bytes()))
}

#[test]
fn new_objects_belong_to_the_caller() {
    let mut t = T::new(spawn_server(4096));
    t.as_user();
    for how in [Unchecked, Guarded, Exclusive, Dir, Symlink] {
        let ino = t.create(how, ROOT_INO, &format!("{how:?}"), &[]).unwrap();
        t.assert_owner(ino, 1000, 1000, &format!("{how:?}"));
    }
}

/// After EXCLUSIVE4 the client sets mode and times, as Linux does.
#[test]
fn exclusive_follow_up_keeps_the_owner() {
    let mut t = T::new(spawn_server(4096));
    t.as_user();
    let ino = t.create(Exclusive, ROOT_INO, "x", &[]).unwrap();
    let now = av_u32(SET_TO_SERVER_TIME4);
    let status = t.setattr(
        ino,
        &[
            (FATTR4_MODE, av_u32(0o640)),
            (FATTR4_TIME_ACCESS_SET, now.clone()),
            (FATTR4_TIME_MODIFY_SET, now),
        ],
    );
    assert_eq!(status, 0);
    assert_eq!(t.owner(ino), ("1000".into(), "1000".into(), 0o640));
    let a = t.c.getattr(&t.srv.uuid, ino, &[FATTR4_TIME_MODIFY]);
    assert!(attr_time(&a.unwrap(), FATTR4_TIME_MODIFY).0 > 1_000_000_000);
}

#[test]
fn setgid_directory_passes_on_its_group() {
    let mut t = T::new(spawn_server(4096));
    let shared = t.create(Dir, ROOT_INO, "shared", &[]).unwrap();
    let set = [group("3000"), (FATTR4_MODE, av_u32(0o2777))];
    assert_eq!(t.setattr(shared, &set), 0);
    let plain = t.create(Dir, ROOT_INO, "plain", &[]).unwrap();
    let set = [group("3000"), (FATTR4_MODE, av_u32(0o777))];
    assert_eq!(t.setattr(plain, &set), 0);

    t.as_user();
    for how in [Unchecked, Guarded, Exclusive, Dir, Symlink] {
        let name = format!("{how:?}");
        let ino = t.create(how, shared, &name, &[]).unwrap();
        t.assert_owner(ino, 1000, 3000, &name);
        let inherits = t.owner(ino).2 & 0o2000 != 0;
        assert_eq!(inherits, how == Dir, "setgid bit of {name}");
        if how == Dir {
            let sub = t.create(Dir, ino, "sub", &[]).unwrap();
            assert_eq!(t.owner(sub), ("1000".into(), "3000".into(), 0o2755));
        }

        let ino = t.create(how, plain, &name, &[]).unwrap();
        t.assert_owner(ino, 1000, 1000, &name);
        assert_eq!(t.owner(ino).2 & 0o2000, 0, "setgid bit of {name}");
    }
}

#[test]
fn auth_none_is_nobody() {
    let mut t = T::new(spawn_server(4096));
    t.c.set_auth_none();
    for how in [Unchecked, Exclusive, Dir, Symlink] {
        let ino = t.create(how, ROOT_INO, &format!("{how:?}"), &[]).unwrap();
        t.assert_owner(ino, 65534, 65534, &format!("{how:?}"));
    }
}

/// An owner or group that is not a decimal id is refused, not made root.
#[test]
fn owner_names_are_refused() {
    let mut t = T::new(spawn_server(4096));
    t.as_user();
    let target = t.create(Unchecked, ROOT_INO, "target", &[]).unwrap();
    let before = t.owner(target);
    // Root gets no exception.
    for uid in [1000, 0] {
        t.c.set_cred(uid, uid, &[]);
        for s in NAMES {
            for attr in [owner(s), group(s)] {
                for how in [Unchecked, Guarded, Dir, Symlink] {
                    let r = t.create(how, ROOT_INO, "new", &[attr.clone()]);
                    assert_eq!(r, Err(BADOWNER), "{how:?} {s:?}");
                    t.assert_missing("new");
                }
                let set = [(FATTR4_MODE, av_u32(0o600)), attr];
                assert_eq!(t.setattr(target, &set), BADOWNER, "SETATTR {s:?}");
                assert_eq!(t.owner(target), before, "SETATTR {s:?} changed it");
            }
        }
    }
}

/// SETATTR4res carries attrsset on error too; Linux reports EIO without it.
#[test]
fn refused_setattr_carries_an_empty_attrsset() {
    let srv = spawn_server(4096);
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.setattr(&[owner("alice")]);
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
    let mut s = std::net::TcpStream::connect(srv.addr).unwrap();
    s.set_read_timeout(Some(std::time::Duration::from_secs(15)))
        .unwrap();
    s.write_all(&rpc::frame_record(&w.into_bytes())).unwrap();
    let mut len = [0; 4];
    s.read_exact(&mut len).unwrap();
    let mut reply = vec![0; (u32::from_be_bytes(len) & 0x7fff_ffff) as usize];
    s.read_exact(&mut reply).unwrap();
    let mut r = Reader::new(&reply);
    let words: Vec<u32> = std::iter::from_fn(|| r.u32().ok()).collect();
    // RPC header (6), then status, empty tag, two results: PUTFH and
    // SETATTR with an empty bitmap.
    assert_eq!(
        words[6..],
        [BADOWNER, 0, 2, OP_PUTFH, 0, OP_SETATTR, BADOWNER, 0]
    );
}

#[test]
fn users_cannot_create_for_others() {
    let mut t = T::new(spawn_server(4096));
    // A caller may name the parent's group, so make that one neither 0 nor
    // a group of the caller.
    assert_eq!(t.setattr(ROOT_INO, &[group("3000")]), 0);
    t.as_user();
    for how in [Unchecked, Guarded, Dir, Symlink] {
        for attr in [owner("2000"), owner("0"), group("4000"), group("0")] {
            let r = t.create(how, ROOT_INO, "new", &[attr]);
            assert_eq!(r, Err(PERM), "{how:?}");
            t.assert_missing("new");
        }
        for (i, (attr, gid)) in [
            (owner("1000"), 1000),
            (group("1000"), 1000),
            (group("2000"), 2000), // supplementary group
            (group("3000"), 3000), // the parent's group
        ]
        .into_iter()
        .enumerate()
        {
            let name = format!("{how:?}{i}");
            let ino = t.create(how, ROOT_INO, &name, &[attr]).unwrap();
            t.assert_owner(ino, 1000, gid, &name);
        }
    }
    // Root may create for anyone.
    t.c.set_cred(0, 0, &[]);
    for how in [Unchecked, Guarded, Dir, Symlink] {
        let name = format!("root-{how:?}");
        let attrs = [owner("1000"), group("4000")];
        let ino = t.create(how, ROOT_INO, &name, &attrs).unwrap();
        t.assert_owner(ino, 1000, 4000, &name);
    }
}

/// An owner may "change" the owner to the value it already has.
#[test]
fn setattr_with_the_same_owner_works() {
    let mut t = T::new(spawn_server(4096));
    t.c.set_cred(0, 0, &[]);
    let attrs = [owner("1000"), group("1000")];
    let ino = t.create(Unchecked, ROOT_INO, "f", &attrs).unwrap();
    t.as_user();
    assert_eq!(t.setattr(ino, &[owner("1000")]), 0);
    t.assert_owner(ino, 1000, 1000, "same owner");
    assert_eq!(t.setattr(ino, &[owner("1000"), group("2000")]), 0);
    t.assert_owner(ino, 1000, 2000, "same owner, new group");
}

/// Owner attributes do not apply to a file that exists.
#[test]
fn open_of_an_existing_file_ignores_the_owner() {
    let mut t = T::new(spawn_server(4096));
    let ino = t.create(Unchecked, ROOT_INO, "f", &[]).unwrap();
    // The user must be allowed to open it.
    assert_eq!(t.setattr(ino, &[(FATTR4_MODE, av_u32(0o666))]), 0);
    let before = t.owner(ino);
    t.as_user();
    for s in ["alice", "2000", "1000"] {
        let r = t.create(Unchecked, ROOT_INO, "f", &[owner(s), group(s)]);
        assert_eq!(r, Ok(ino), "{s}");
        assert_eq!(t.owner(ino), before, "{s}");
    }
}

/// A client sends the calls of all its users over one connection.
#[test]
fn each_call_has_its_own_caller() {
    let mut t = T::new(spawn_server(4096));
    for (i, uid) in [1000, 1001, 0, 1000].into_iter().enumerate() {
        t.c.set_cred(uid, uid, &[]);
        let ino = t.create(Unchecked, ROOT_INO, &format!("{i}"), &[]).unwrap();
        t.assert_owner(ino, uid, uid, &format!("call {i}"));
    }
}

#[test]
fn quota_is_charged_to_the_caller() {
    let img = std::env::temp_dir().join(format!("churnfs-p76-quota-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);
    let mut fs = Fs::format(&img, 2048).unwrap();
    fs.commit().unwrap();
    drop(fs);
    {
        let mut t = T::new(spawn_server_with_quotas(&img, &[(1000, 10)]));
        for (uid, want) in [(1000, DQUOT), (1001, 0)] {
            t.c.set_cred(uid, uid, &[]);
            let name = format!("u{uid}");
            let ino = create_file(
                &mut t.c,
                &t.srv.uuid,
                t.id,
                ROOT_INO,
                name.as_bytes(),
                0o644,
            );
            assert_eq!(t.write_blocks(ino, 20), want, "uid {uid}");
        }
    }
    let _ = std::fs::remove_file(&img);
}
