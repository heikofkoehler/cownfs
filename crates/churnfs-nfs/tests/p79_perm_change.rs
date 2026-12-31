//! P79: mode bits, ownership and the sticky bit decide who may change what
//! (PS-03): create, remove, rename, link, write, SETATTR and layouts. Status
//! codes are the literal numbers of RFC 7530 §13.1. Every refusal must leave
//! the whole tree as it was.

#[path = "common/mod.rs"]
mod common;

use std::io::{Read, Write};
use std::sync::atomic::{AtomicU64, Ordering};

use churnfs_core::engine::{Fs, Inode, FTYPE_DIR, ROOT_INO};
use churnfs_nfs::nfs4::*;
use churnfs_nfs::rpc;
use churnfs_nfs::xdr::{Reader, Writer};
use common::{
    av_string, av_time, av_u32, av_u64, establish_client, free_port, spawn_concurrent_server,
    spawn_layout_server, NfsClient, Ops, Reply, TestServer,
};

const OK: u32 = 0;
const PERM: u32 = 1;
const NOENT: u32 = 2;
const ACCESS: u32 = 13;
const EXIST: u32 = 17;
const NOTDIR: u32 = 20;
const ISDIR: u32 = 21;
const NOTSUPP: u32 = 10004;
const DELAY: u32 = 10008;

/// uid, gid and supplementary groups of a caller. Fixtures are 1000:3000,
/// and their owner is not in group 3000.
type Who = (u32, u32, &'static [u32]);
const OWNER: Who = (1000, 1000, &[2000]);
const MEMBER: Who = (1001, 1001, &[3000]);
const STRANGER: Who = (1002, 1002, &[]);
const ROOT: Who = (0, 0, &[]);

type Attrs = Vec<(u32, Vec<u8>)>;

struct T {
    c: NfsClient,
    id: u64,
    srv: TestServer,
    opens: u32,
}

impl T {
    fn new() -> T {
        T::on(spawn_concurrent_server(4096))
    }

    fn on(srv: TestServer) -> T {
        let mut c = NfsClient::connect(&srv.addr);
        let id = establish_client(&mut c, b"p79");
        T {
            c,
            id,
            srv,
            opens: 0,
        }
    }

    /// Use the engine directly, past all checks.
    fn fs<R>(&self, f: impl FnOnce(&mut Fs) -> R) -> R {
        f(&mut self.srv.shared.slot().fs.write().unwrap())
    }

    /// A file of 1000:3000 with some data.
    fn file(&self, dir: u64, name: &str, mode: u32) -> u64 {
        self.file_of(1000, dir, name, mode)
    }

    fn file_of(&self, uid: u32, dir: u64, name: &str, mode: u32) -> u64 {
        self.fs(|fs| {
            let ino = fs.create(dir, name.as_bytes(), mode, uid, 3000).unwrap();
            fs.write(ino, 0, b"data").unwrap();
            ino
        })
    }

    fn dir_of(&self, uid: u32, parent: u64, name: &str, mode: u32) -> u64 {
        self.fs(|fs| fs.mkdir(parent, name.as_bytes(), mode, uid, 3000).unwrap())
    }

    /// A directory of 1000:3000.
    fn dir(&self, name: &str, mode: u32) -> u64 {
        self.dir_of(1000, ROOT_INO, name, mode)
    }

    fn inode(&self, ino: u64) -> Inode {
        self.fs(|fs| fs.getattr(ino).unwrap())
    }

    fn mode(&self, ino: u64) -> u32 {
        self.inode(ino).mode
    }

    fn data(&self, ino: u64) -> Vec<u8> {
        self.fs(|fs| fs.read(ino, 0, 100).unwrap())
    }

    /// Names, attributes and data of everything.
    fn tree(&self) -> String {
        fn walk(fs: &Fs, dir: u64, out: &mut String) {
            *out += &format!("{dir} {:?}\n", fs.getattr(dir).unwrap());
            for (name, ino, typ) in fs.readdir(dir).unwrap() {
                *out += &format!("{} in {dir}: ", String::from_utf8_lossy(&name));
                if typ == FTYPE_DIR {
                    walk(fs, ino, out);
                } else {
                    let data = fs.read(ino, 0, 100).unwrap();
                    *out += &format!("{ino} {:?} {data:?}\n", fs.getattr(ino).unwrap());
                }
            }
        }
        self.fs(|fs| {
            let mut out = String::new();
            walk(fs, ROOT_INO, &mut out);
            out
        })
    }

    /// PUTFH and `op` as `who`: the status. If it is an error, nothing may
    /// have changed.
    fn call(&mut self, who: Who, ino: u64, op: impl FnOnce(&mut Ops)) -> u32 {
        let before = self.tree();
        self.c.set_cred(who.0, who.1, who.2);
        let mut ops = Ops::new();
        ops.putfh(&self.srv.uuid, ino);
        op(&mut ops);
        let (status, _) = self.c.call(b"p79", ops);
        if status != OK {
            assert_eq!(self.tree(), before, "refused with {status}, but changed");
        }
        status
    }

    /// OPEN with CREATE for reading and writing.
    fn open(&mut self, who: Who, dir: u64, name: &str, how: u32, attrs: &[(u32, Vec<u8>)]) -> u32 {
        self.opens += 1;
        let (id, owner) = (self.id, format!("o{}", self.opens));
        let (owner, name) = (owner.as_bytes(), name.as_bytes());
        self.call(who, dir, |o| {
            if how == EXCLUSIVE4 {
                o.open_exclusive(id, owner, 3, name, &[7; 8]);
            } else {
                o.open(id, owner, 3, OPEN4_CREATE, how, attrs, 0, name);
            }
        })
    }

    fn remove(&mut self, who: Who, dir: u64, name: &str) -> u32 {
        self.call(who, dir, |o| o.remove(name.as_bytes()))
    }

    fn mkdir(&mut self, who: Who, dir: u64, name: &str, mode: u32) -> u32 {
        self.call(who, dir, |o| o.create_dir(name.as_bytes(), mode))
    }

    fn rename(&mut self, who: Who, from: (u64, &str), to: (u64, &str)) -> u32 {
        let uuid = self.srv.uuid;
        self.call(who, from.0, |o| {
            o.savefh();
            o.putfh(&uuid, to.0);
            o.rename(from.1.as_bytes(), to.1.as_bytes());
        })
    }

    fn link(&mut self, who: Who, file: u64, to: (u64, &str)) -> u32 {
        let uuid = self.srv.uuid;
        self.call(who, file, |o| {
            o.savefh();
            o.putfh(&uuid, to.0);
            o.link(to.1.as_bytes());
        })
    }

    fn write(&mut self, who: Who, ino: u64, data: &[u8]) -> u32 {
        self.call(who, ino, |o| o.write(0, FILE_SYNC4, data))
    }

    fn setattr(&mut self, who: Who, ino: u64, attrs: &[(u32, Vec<u8>)]) -> u32 {
        self.call(who, ino, |o| o.setattr(attrs))
    }

    fn find(&self, dir: u64, name: &str) -> Option<u64> {
        self.fs(|fs| fs.lookup(dir, name.as_bytes()).unwrap().map(|e| e.0))
    }
}

fn mode(m: u32) -> (u32, Vec<u8>) {
    (FATTR4_MODE, av_u32(m))
}

fn size(n: u64) -> (u32, Vec<u8>) {
    (FATTR4_SIZE, av_u64(n))
}

fn owner(uid: u32) -> (u32, Vec<u8>) {
    (FATTR4_OWNER, av_string(uid.to_string().as_bytes()))
}

fn group(gid: u32) -> (u32, Vec<u8>) {
    (FATTR4_OWNER_GROUP, av_string(gid.to_string().as_bytes()))
}

/// Both times, from the server's clock.
fn server_times() -> Attrs {
    let now = av_u32(SET_TO_SERVER_TIME4);
    vec![
        (FATTR4_TIME_ACCESS_SET, now.clone()),
        (FATTR4_TIME_MODIFY_SET, now),
    ]
}

/// Both times, from the client.
fn client_times(secs: i64) -> Attrs {
    let mut t = av_u32(SET_TO_CLIENT_TIME4);
    t.extend(av_time(secs));
    vec![
        (FATTR4_TIME_ACCESS_SET, t.clone()),
        (FATTR4_TIME_MODIFY_SET, t),
    ]
}

/// Changing a directory needs w and x on it.
#[test]
fn directories_belong_to_those_who_may_write() {
    let mut t = T::new();
    let mine = t.dir_of(1002, ROOT_INO, "mine", 0o777);
    // Rights of the stranger: r-x, -w- and --x. None of them is enough.
    for (i, bits) in [0o755, 0o752, 0o751].into_iter().enumerate() {
        let d = t.dir(&format!("d{i}"), bits);
        let f = t.file(d, "f", 0o666);
        t.dir_of(1000, d, "sub", 0o777);
        let own = format!("own{i}");
        t.file_of(1002, mine, &own, 0o666);
        let own_ino = t.find(mine, &own).unwrap();
        for (who, want) in [(STRANGER, ACCESS), (OWNER, OK)] {
            let what = format!("uid {} mode {bits:o}", who.0);
            for how in [UNCHECKED4, GUARDED4, EXCLUSIVE4] {
                let got = t.open(who, d, &format!("new{how}"), how, &[mode(0o644)]);
                assert_eq!(got, want, "OPEN {how} {what}");
            }
            assert_eq!(t.mkdir(who, d, "newdir", 0o755), want, "mkdir {what}");
            let got = t.call(who, d, |o| o.create_symlink(b"newlink", b"target"));
            assert_eq!(got, want, "symlink {what}");
            assert_eq!(t.link(who, own_ino, (d, "hard")), want, "link {what}");
            assert_eq!(t.rename(who, (d, "f"), (d, "g")), want, "rename {what}");
            // Out of the directory and into it.
            let out = format!("out{i}");
            let name = if want == OK { "g" } else { "f" };
            assert_eq!(t.rename(who, (d, name), (mine, &out)), want, "out {what}");
            assert_eq!(t.rename(who, (mine, &own), (d, "in")), want, "in {what}");
            assert_eq!(t.remove(who, d, "sub"), want, "rmdir {what}");
            // The refused calls left "f" there; the owner's moved it out.
            let left = if want == OK { "in" } else { "f" };
            assert_eq!(t.remove(who, d, left), want, "unlink {what}");
        }
        assert_eq!(t.data(f), b"data");
        // Which names exist is not told: ACCESS comes before NOENT.
        assert_eq!(t.remove(STRANGER, d, "no"), ACCESS);
        assert_eq!(t.rename(STRANGER, (d, "no"), (d, "x")), ACCESS);
        assert_eq!(t.remove(OWNER, d, "no"), NOENT);
    }
}

/// `mkdir -p` and O_EXCL depend on EXIST for names that are there.
#[test]
fn existing_names_are_reported_first() {
    let mut t = T::new();
    let d = t.dir("d", 0o755);
    t.dir_of(1000, d, "sub", 0o755);
    assert_eq!(t.mkdir(STRANGER, d, "sub", 0o755), EXIST);
    assert_eq!(t.open(STRANGER, d, "sub", GUARDED4, &[]), EXIST);
    // Unless the caller may not even search the directory.
    let closed = t.dir("closed", 0o700);
    t.dir_of(1000, closed, "sub", 0o755);
    assert_eq!(t.mkdir(STRANGER, closed, "sub", 0o755), ACCESS);
}

#[test]
fn only_directories_have_entries() {
    let mut t = T::new();
    let f = t.file(ROOT_INO, "f", 0o666);
    t.file(ROOT_INO, "g", 0o666);
    for who in [OWNER, ROOT] {
        assert_eq!(t.mkdir(who, f, "x", 0o755), NOTDIR);
        assert_eq!(t.open(who, f, "x", UNCHECKED4, &[]), NOTDIR);
        assert_eq!(t.remove(who, f, "x"), NOTDIR);
        assert_eq!(t.link(who, f, (f, "x")), NOTDIR);
        assert_eq!(t.rename(who, (ROOT_INO, "g"), (f, "x")), NOTDIR);
        assert_eq!(t.rename(who, (f, "x"), (ROOT_INO, "y")), NOTDIR);
    }
}

/// WRITE and SETATTR of the size, by filehandle and without any OPEN.
#[test]
fn data_belongs_to_those_who_may_write() {
    let mut t = T::new();
    for (i, (who, bits, want)) in [
        (STRANGER, 0o644, ACCESS),
        (MEMBER, 0o644, ACCESS),
        (MEMBER, 0o664, OK),
        (MEMBER, 0o606, ACCESS), // others may, the group may not
        (STRANGER, 0o602, OK),
        (OWNER, 0o444, OK),
        (OWNER, 0o000, OK),
        (ROOT, 0o000, OK),
    ]
    .into_iter()
    .enumerate()
    {
        let f = t.file(ROOT_INO, &format!("f{i}"), bits);
        let what = format!("uid {} mode {bits:o}", who.0);
        assert_eq!(t.write(who, f, b"DA"), want, "WRITE {what}");
        assert_eq!(t.write(who, f, b""), want, "empty WRITE {what}");
        assert_eq!(t.setattr(who, f, &[size(2)]), want, "SETATTR {what}");
        let left: &[u8] = if want == OK { b"DA" } else { b"data" };
        assert_eq!(t.data(f), left, "{what}");
    }
}

/// git writes its objects into files of mode 0444. An exclusive create puts
/// the mode in place with a SETATTR.
#[test]
fn creators_keep_writing_read_only_files() {
    let mut t = T::new();
    for bits in [0o444, 0o000] {
        for how in [UNCHECKED4, EXCLUSIVE4] {
            let name = format!("{bits:o}-{how}");
            assert_eq!(t.open(OWNER, ROOT_INO, &name, how, &[mode(bits)]), OK);
            let f = t.find(ROOT_INO, &name).unwrap();
            if how == EXCLUSIVE4 {
                let mut attrs = server_times();
                attrs.push(mode(bits));
                assert_eq!(t.setattr(OWNER, f, &attrs), OK);
            }
            assert_eq!(t.mode(f), bits);
            assert_eq!(t.write(OWNER, f, b"one"), OK);
            let mut second = NfsClient::connect(&t.srv.addr);
            std::mem::swap(&mut t.c, &mut second);
            assert_eq!(t.write(OWNER, f, b"two"), OK);
            assert_eq!(t.call(OWNER, f, |o| o.commit()), OK);
            assert_eq!(t.data(f), b"two");
        }
    }
}

#[test]
fn the_sticky_bit_protects_entries() {
    let mut t = T::new();
    // The directory belongs to 1001, the entries to 1000.
    let tmp = t.dir_of(1001, ROOT_INO, "tmp", 0o1777);
    let other = t.dir_of(1001, ROOT_INO, "other", 0o777);
    for (i, (who, want)) in [(STRANGER, PERM), (OWNER, OK), (MEMBER, OK), (ROOT, OK)]
        .into_iter()
        .enumerate()
    {
        let what = format!("uid {}", who.0);
        for name in ["a", "b", "c", "d"] {
            if t.find(tmp, name).is_none() {
                t.file(tmp, name, 0o666);
            }
        }
        if t.find(tmp, "sub").is_none() {
            t.dir_of(1000, tmp, "sub", 0o777);
        }
        assert_eq!(t.remove(who, tmp, "a"), want, "REMOVE {what}");
        assert_eq!(t.remove(who, tmp, "sub"), want, "rmdir {what}");
        assert_eq!(t.rename(who, (tmp, "b"), (tmp, "b2")), want, "{what}");
        let out = format!("out{i}");
        assert_eq!(t.rename(who, (tmp, "c"), (other, &out)), want, "{what}");
        // Everyone may add entries, but not replace those of others.
        let own = format!("own{i}");
        assert_eq!(t.open(who, tmp, &own, UNCHECKED4, &[]), OK);
        assert_eq!(t.rename(who, (tmp, &own), (tmp, "d")), want, "over {what}");
        let own2 = format!("own2-{i}");
        assert_eq!(t.open(who, tmp, &own2, UNCHECKED4, &[]), OK);
        assert_eq!(t.remove(who, tmp, &own2), OK, "own file {what}");
    }
}

/// Moving a directory changes its "..", which needs w on it.
#[test]
fn moving_a_directory_needs_write_on_it() {
    let mut t = T::new();
    let a = t.dir("a", 0o777);
    let b = t.dir("b", 0o777);
    t.dir_of(1000, a, "sub", 0o755);
    assert_eq!(t.rename(STRANGER, (a, "sub"), (b, "sub")), ACCESS);
    assert_eq!(t.rename(STRANGER, (a, "sub"), (a, "new")), OK);
    assert_eq!(t.rename(OWNER, (a, "new"), (b, "sub")), OK);
}

#[test]
fn setattr_follows_the_owner() {
    let mut t = T::new();
    #[rustfmt::skip]
    let table: [(&str, Attrs, [u32; 4]); 15] = [
        // Owner, member of the file's group, stranger, root; mode 0664.
        ("chmod", vec![mode(0o600)], [OK, PERM, PERM, OK]),
        ("truncate", vec![size(1)], [OK, OK, ACCESS, OK]),
        ("server times", server_times(), [OK, OK, ACCESS, OK]),
        ("client times", client_times(5), [OK, PERM, PERM, OK]),
        ("mtime attribute", vec![(FATTR4_TIME_MODIFY, av_time(5))], [OK, PERM, PERM, OK]),
        ("own uid", vec![owner(1000)], [OK, PERM, PERM, OK]),
        ("other uid", vec![owner(1002)], [PERM, PERM, PERM, OK]),
        ("root's uid", vec![owner(0)], [PERM, PERM, PERM, OK]),
        ("same group", vec![group(3000)], [OK, PERM, PERM, OK]),
        ("own group", vec![group(1000)], [OK, PERM, PERM, OK]),
        ("own uid, supplementary group", vec![owner(1000), group(2000)], [OK, PERM, PERM, OK]),
        ("foreign group", vec![group(4000)], [PERM, PERM, PERM, OK]),
        // One refused attribute, and nothing is set.
        ("size and mode", vec![size(1), mode(0o600)], [OK, PERM, ACCESS, OK]),
        ("mode and foreign group", vec![mode(0o600), group(4000)], [PERM, PERM, PERM, OK]),
        ("size and other uid", vec![size(1), owner(1002)], [PERM, PERM, ACCESS, OK]),
    ];
    for (what, attrs, want) in table {
        for (who, want) in [OWNER, MEMBER, STRANGER, ROOT].into_iter().zip(want) {
            let name = format!("{what}-{}", who.0);
            let f = t.file(ROOT_INO, &name, 0o664);
            assert_eq!(t.setattr(who, f, &attrs), want, "{what} by uid {}", who.0);
        }
    }
}

/// A SETATTR without attributes changes nothing, the times included.
#[test]
fn an_empty_setattr_leaves_the_times_alone() {
    let mut t = T::new();
    let f = t.file(ROOT_INO, "f", 0o644);
    assert_eq!(t.setattr(ROOT, f, &client_times(1000)), OK);
    // ctime cannot be set, so let the clock (whole seconds) move on.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let before = t.tree();
    for who in [STRANGER, OWNER] {
        assert_eq!(t.setattr(who, f, &[]), OK);
        assert_eq!(t.tree(), before);
    }
}

/// chmod, chown and a new atime are no change of the content; a new size is.
#[test]
fn only_the_content_moves_the_modification_time() {
    let mut t = T::new();
    let atime = client_times(1000).remove(0);
    for (what, attrs, kept) in [
        ("chmod", vec![mode(0o600)], true),
        ("chown", vec![owner(1002), group(4000)], true),
        ("atime", vec![atime], true),
        ("size", vec![size(1)], false),
    ] {
        let f = t.file(ROOT_INO, what, 0o644);
        assert_eq!(t.setattr(ROOT, f, &client_times(1000)), OK);
        assert_eq!(t.setattr(ROOT, f, &attrs), OK);
        assert_eq!(t.inode(f).mtime == 1000, kept, "{what}");
    }
}

/// A program must not stay setuid or setgid when its content or its owner
/// changes.
#[test]
fn setuid_and_setgid_do_not_survive_changes() {
    let mut t = T::new();
    let mut n = 0;
    let mut file = |t: &T, bits| {
        n += 1;
        let name = format!("f{n}");
        (t.file(ROOT_INO, &name, bits), name)
    };
    for who in [STRANGER, OWNER, ROOT] {
        let left = if who == ROOT { 0o6777 } else { 0o777 };
        let (f, _) = file(&t, 0o6777);
        assert_eq!(t.write(who, f, b""), OK);
        assert_eq!(t.mode(f), 0o6777, "empty WRITE by {who:?}");
        assert_eq!(t.write(who, f, b"x"), OK);
        assert_eq!(t.mode(f), left, "WRITE by {who:?}");
        let (f, _) = file(&t, 0o6777);
        assert_eq!(t.setattr(who, f, &[size(0)]), OK);
        assert_eq!(t.mode(f), left, "SETATTR by {who:?}");
        let (f, name) = file(&t, 0o6777);
        assert_eq!(t.open(who, ROOT_INO, &name, UNCHECKED4, &[size(0)]), OK);
        assert_eq!((t.mode(f), t.data(f)), (left, vec![]), "OPEN by {who:?}");
    }
    // chown and chgrp clear them for root too, but not on directories.
    for (who, attrs) in [
        (ROOT, vec![owner(1002)]),
        (ROOT, vec![group(4000)]),
        (ROOT, vec![owner(1000)]),
        (OWNER, vec![group(2000)]),
    ] {
        let (f, _) = file(&t, 0o6777);
        assert_eq!(t.setattr(who, f, &attrs), OK);
        assert_eq!(t.mode(f), 0o777, "{attrs:?} by {who:?}");
    }
    let d = t.dir("d", 0o2775);
    assert_eq!(t.setattr(ROOT, d, &[owner(1001), group(3000)]), OK);
    assert_eq!(t.mode(d), 0o2775);
    // Only members of the group may make a file setgid for it.
    let (f, _) = file(&t, 0o644);
    assert_eq!(t.setattr(OWNER, f, &[mode(0o2755)]), OK);
    assert_eq!(t.mode(f), 0o755);
    assert_eq!(t.setattr(OWNER, f, &[group(2000)]), OK);
    assert_eq!(t.setattr(OWNER, f, &[mode(0o2755)]), OK);
    assert_eq!(t.mode(f), 0o2755);
}

/// A setgid directory gives new files its group, but not the right to run
/// as that group.
#[test]
fn creating_a_setgid_file_needs_the_group() {
    let mut t = T::new();
    let d = t.dir("d", 0o2777);
    for (who, want) in [(STRANGER, 0o755), (MEMBER, 0o2755), (ROOT, 0o2755)] {
        let name = format!("{}", who.0);
        assert_eq!(t.open(who, d, &name, UNCHECKED4, &[mode(0o2755)]), OK);
        let i = t.inode(t.find(d, &name).unwrap());
        assert_eq!((i.gid, i.mode), (3000, want), "{who:?}");
        // A new directory inherits the bit whoever makes it.
        let sub = format!("sub{name}");
        assert_eq!(t.mkdir(who, d, &sub, 0o755), OK);
        assert_eq!(t.mode(t.find(d, &sub).unwrap()), 0o2755);
    }
}

/// The file that holds the xattrs cannot be changed by name, by root either.
#[test]
fn the_xattr_file_is_out_of_reach() {
    let mut t = T::new();
    let f = t.file(ROOT_INO, "f", 0o666);
    t.fs(|fs| fs.setxattr(f, b"user.tag", b"value").unwrap());
    let x = ".xattrs";
    for who in [ROOT, STRANGER] {
        assert_eq!(t.remove(who, ROOT_INO, x), NOENT);
        assert_eq!(t.rename(who, (ROOT_INO, x), (ROOT_INO, "y")), NOENT);
        assert_eq!(t.rename(who, (ROOT_INO, "f"), (ROOT_INO, x)), ACCESS);
        assert_eq!(t.link(who, f, (ROOT_INO, x)), ACCESS);
        assert_eq!(t.mkdir(who, ROOT_INO, x, 0o755), ACCESS);
        assert_eq!(t.open(who, ROOT_INO, x, UNCHECKED4, &[size(0)]), ACCESS);
    }
    let value = t.fs(|fs| fs.getxattr(f, b"user.tag").unwrap());
    assert_eq!(value.as_deref(), Some(&b"value"[..]));
}

/// A client renames a file that is removed while open, goes on using it, and
/// removes it at the end.
#[test]
fn removed_but_open_files_stay_usable() {
    let mut t = T::new();
    let d = t.dir("d", 0o1755);
    assert_eq!(t.open(OWNER, d, "f", UNCHECKED4, &[mode(0o400)]), OK);
    let f = t.find(d, "f").unwrap();
    assert_eq!(t.rename(OWNER, (d, "f"), (d, ".nfs1")), OK);
    assert_eq!(t.write(OWNER, f, b"still here"), OK);
    assert_eq!(t.call(OWNER, f, |o| o.read(0, 100)), OK);
    assert_eq!(t.data(f), b"still here");
    assert_eq!(t.remove(OWNER, d, ".nfs1"), OK);
}

/// A refused SETATTR ends with an empty attrsset, whatever the reason; Linux
/// reports EIO without it. Sent with AUTH_NONE, that is as nobody.
#[test]
fn refused_setattr_carries_an_empty_attrsset() {
    let t = T::new();
    let f = t.file(ROOT_INO, "f", 0o644);
    let open_dir = t.dir("d", 0o777);
    for (ino, attr, want) in [
        (f, mode(0o777), PERM),
        (f, size(0), ACCESS),
        (f, (FATTR4_TYPE, av_u32(1)), NOTSUPP),
        (open_dir, size(0), ISDIR), // refused by the engine
    ] {
        let mut ops = Ops::new();
        ops.putfh(&t.srv.uuid, ino);
        ops.setattr(&[attr]);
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
        let mut s = std::net::TcpStream::connect(t.srv.addr).unwrap();
        s.set_read_timeout(Some(std::time::Duration::from_secs(15)))
            .unwrap();
        s.write_all(&rpc::frame_record(&w.into_bytes())).unwrap();
        let mut len = [0; 4];
        s.read_exact(&mut len).unwrap();
        let mut reply = vec![0; (u32::from_be_bytes(len) & 0x7fff_ffff) as usize];
        s.read_exact(&mut reply).unwrap();
        let mut r = Reader::new(&reply);
        let words: Vec<u32> = std::iter::from_fn(|| r.u32().ok()).collect();
        // RPC header (6), then status, empty tag, two results.
        assert_eq!(
            words[6..],
            [want, 0, 2, OP_PUTFH, 0, OP_SETATTR, want, 0],
            "status {want}"
        );
    }
}

/// The check and the change see the same directory: after the reply to a
/// chmod, no create may still go by the old mode.
#[test]
fn a_new_mode_holds_for_every_later_call() {
    let mut t = T::new();
    let d = t.dir("d", 0o777);
    let uuid = t.srv.uuid;
    // Odd while the directory is known to be closed; even while it is open
    // or a chmod is on its way.
    let phase = AtomicU64::new(0);
    std::thread::scope(|s| {
        let chmods = s.spawn(|| {
            let mut c = NfsClient::connect(&t.srv.addr);
            // 800 operations: a client may send 1000 at once.
            for _ in 0..200 {
                for bits in [0o755, 0o777] {
                    if bits == 0o777 {
                        phase.fetch_add(1, Ordering::SeqCst);
                    }
                    let mut ops = Ops::new();
                    ops.putfh(&uuid, d);
                    ops.setattr(&[mode(bits)]);
                    c.check_ok(b"chmod", ops);
                    if bits == 0o755 {
                        phase.fetch_add(1, Ordering::SeqCst);
                        std::thread::sleep(std::time::Duration::from_micros(500));
                    }
                }
            }
        });
        t.c.set_cred(1002, 1002, &[]);
        let (mut closed, mut i) = (0, 0);
        // Also ends if a chmod fails; the scope then reports the panic.
        while !chmods.is_finished() {
            let before = phase.load(Ordering::SeqCst);
            let mut ops = Ops::new();
            ops.putfh(&uuid, d);
            ops.create_dir(format!("n{i}").as_bytes(), 0o755);
            let (status, _) = t.c.call(b"mkdir", ops);
            i += 1;
            if status == DELAY {
                // The server limits the rate of each client.
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            }
            if before % 2 == 1 && phase.load(Ordering::SeqCst) == before {
                assert_eq!(status, ACCESS, "phase {before}");
                closed += 1;
            } else {
                assert!(status == OK || status == ACCESS, "{status}");
            }
        }
        assert!(closed > 10, "only {closed} calls met a closed directory");
    });
}

/// A data server that is stopped when the test ends.
struct Ds(std::process::Child, std::path::PathBuf, String);

impl Ds {
    fn start() -> Ds {
        let dir = std::env::temp_dir().join(format!("churnfs-p79-ds-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let addr = format!("127.0.0.1:{}", free_port());
        let child = std::process::Command::new(env!("CARGO_BIN_EXE_churnfs-ds"))
            .args([dir.join("ds.bin").to_str().unwrap(), &addr])
            .spawn()
            .unwrap();
        for _ in 0..100 {
            if std::net::TcpStream::connect(&addr).is_ok() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        Ds(child, dir, addr)
    }

    /// Write one block, returning the checksum.
    fn write(&self, block: u64, data: &[u8; 4096]) -> u64 {
        let mut s = std::net::TcpStream::connect(&self.2).unwrap();
        let mut msg = Vec::new();
        msg.extend(0x4453_3031u32.to_be_bytes());
        msg.extend(1u32.to_be_bytes());
        msg.push(2); // WRITE
        msg.extend(block.to_be_bytes());
        msg.extend(data);
        s.write_all(&msg).unwrap();
        let mut reply = [0; 12];
        s.read_exact(&mut reply).unwrap();
        assert_eq!(reply[..4], [0; 4]);
        u64::from_be_bytes(reply[4..].try_into().unwrap())
    }
}

impl Drop for Ds {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
        let _ = std::fs::remove_dir_all(&self.1);
    }
}

#[test]
fn layouts_are_for_those_who_may_write() {
    let ds = Ds::start();
    let mut t = T::on(spawn_layout_server(4096, &ds.2));
    let d = t.dir("d", 0o755);
    let f = t.file(d, "f", 0o4744);
    let mut ops = Ops::new();
    ops.exchange_id(&[0x42; 8], b"p79-layout");
    let Reply::ClientId(id) = t.c.check_ok(b"exchange", ops)[0] else {
        panic!()
    };
    let mut ops = Ops::new();
    ops.create_session(id, 1, 8);
    let Reply::Session(sid) = t.c.check_ok(b"session", ops)[0] else {
        panic!()
    };
    let mut seq = 0;
    let mut call = |t: &mut T, who: Who, ino, op: &dyn Fn(&mut Ops)| {
        seq += 1;
        t.c.set_cred(who.0, who.1, who.2);
        let mut ops = Ops::new();
        ops.sequence(&sid, seq, 0, true);
        ops.putfh(&t.srv.uuid, ino);
        op(&mut ops);
        let (status, mut res) = t.c.call(b"layout", ops);
        (status, res.pop().unwrap())
    };
    let get = |o: &mut Ops| o.layoutget(0, 4096);
    assert_eq!(call(&mut t, STRANGER, f, &get).0, ACCESS);
    let (_, reply) = call(&mut t, OWNER, f, &get);
    let Reply::Layout { first_block_id, .. } = reply else {
        panic!("{reply:?}")
    };
    let sum = ds.write(first_block_id, &[b'L'; 4096]);
    let commit = |o: &mut Ops| o.layoutcommit(0, 4096, &[(first_block_id, sum)], Some(4096));
    let before = t.tree();
    assert_eq!(call(&mut t, STRANGER, f, &commit).0, ACCESS);
    // A refused REMOVE must not take the layout away from its holder.
    assert_eq!(call(&mut t, STRANGER, d, &|o| o.remove(b"f")).0, ACCESS);
    assert_eq!(t.tree(), before);
    assert_eq!(call(&mut t, OWNER, f, &commit).0, OK);
    assert_eq!(t.data(f), [b'L'; 100]);
    assert_eq!(t.mode(f), 0o744, "setuid after a layout commit");
}
