//! P83: files end at 1 PiB. A request for more gets NFS4ERR_FBIG and
//! changes nothing; everything up to there works, and quickly. Status codes
//! are the literal numbers of RFC 7530 §13.1.

#[path = "common/mod.rs"]
mod common;

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::*;
use common::{
    attr_u32, attr_u64, av_u32, av_u64, create_file, establish_client, spawn_concurrent_server,
    spawn_layout_server, NfsClient, Ops, Reply, TestServer,
};

const OK: u32 = 0;
const NOENT: u32 = 2;
const EXIST: u32 = 17;
const FBIG: u32 = 27;
const MAX: u64 = 1 << 50;

struct T {
    c: NfsClient,
    id: u64,
    opens: u32,
    srv: TestServer,
}

impl T {
    fn new() -> T {
        let srv = spawn_concurrent_server(4096);
        let mut c = NfsClient::connect(&srv.addr);
        let id = establish_client(&mut c, b"p83");
        T {
            c,
            id,
            opens: 0,
            srv,
        }
    }

    /// A file holding "data".
    fn file(&mut self, name: &str, mode: u32) -> u64 {
        let ino = create_file(
            &mut self.c,
            &self.srv.uuid,
            self.id,
            ROOT_INO,
            name.as_bytes(),
            mode,
        );
        assert_eq!(self.write(ino, 0, b"data"), OK);
        ino
    }

    /// PUTFH and `op`: status and the last reply.
    fn call(&mut self, ino: u64, op: impl FnOnce(&mut Ops)) -> (u32, Reply) {
        let mut ops = Ops::new();
        ops.putfh(&self.srv.uuid, ino);
        op(&mut ops);
        let (status, mut res) = self.c.call(b"p83", ops);
        assert!(res.len() > 1, "PUTFH failed: {res:?}");
        (status, res.pop().unwrap())
    }

    fn write(&mut self, ino: u64, offset: u64, data: &[u8]) -> u32 {
        self.call(ino, |o| o.write(offset, UNSTABLE4, data)).0
    }

    fn setattr(&mut self, ino: u64, attrs: &[(u32, Vec<u8>)]) -> u32 {
        self.call(ino, |o| o.setattr(attrs)).0
    }

    /// OPEN with CREATE for writing and a size.
    fn open(&mut self, how: u32, name: &str, size: u64) -> u32 {
        self.opens += 1;
        let (id, owner) = (self.id, format!("o{}", self.opens));
        let attrs = [(FATTR4_SIZE, av_u64(size)), (FATTR4_MODE, av_u32(0o644))];
        let name = name.as_bytes();
        self.call(ROOT_INO, |o| {
            o.open(id, owner.as_bytes(), 3, OPEN4_CREATE, how, &attrs, 0, name)
        })
        .0
    }

    fn read(&mut self, ino: u64, offset: u64) -> (Vec<u8>, bool) {
        match self.call(ino, |o| o.read(offset, 100)) {
            (OK, Reply::Read { data, eof }) => (data, eof),
            r => panic!("{r:?}"),
        }
    }

    fn size_and_mode(&mut self, ino: u64) -> (u64, u32) {
        let want = [FATTR4_SIZE, FATTR4_MODE];
        let a = self.c.getattr(&self.srv.uuid, ino, &want).unwrap();
        (attr_u64(&a, FATTR4_SIZE), attr_u32(&a, FATTR4_MODE))
    }

    fn lookup(&mut self, name: &str) -> Result<u64, u32> {
        let r = self.c.lookup_fh(&self.srv.uuid, ROOT_INO, name.as_bytes());
        r.map(|fh| fh.inode)
    }
}

#[test]
fn write_up_to_the_limit() {
    let mut t = T::new();
    let f = t.file("f", 0o644);
    for (offset, data) in [
        (MAX - 1, &b"ab"[..]),
        (MAX, b"a"),
        (u64::MAX - 10, &[1; 100]),
        (u64::MAX, b"a"),
    ] {
        assert_eq!(t.write(f, offset, data), FBIG, "{offset}");
    }
    assert_eq!(t.size_and_mode(f), (4, 0o644));
    assert_eq!(t.read(f, 0), (b"data".to_vec(), true));

    assert_eq!(t.write(f, MAX - 2, b"ab"), OK);
    assert_eq!(t.size_and_mode(f).0, MAX);
    assert_eq!(t.read(f, MAX - 3), (b"\0ab".to_vec(), true));
    assert_eq!(t.call(ROOT_INO, |o| o.remove(b"f")).0, OK);
    assert_eq!(t.lookup("f"), Err(NOENT));
}

#[test]
fn read_at_any_offset() {
    let mut t = T::new();
    let f = t.file("f", 0o644);
    for offset in [4, MAX, u64::MAX - 1, u64::MAX] {
        assert_eq!(t.read(f, offset), (vec![], true), "{offset}");
    }
}

#[test]
fn setattr_up_to_the_limit() {
    let mut t = T::new();
    let f = t.file("f", 0o644);
    for size in [MAX + 1, u64::MAX] {
        let attrs = [(FATTR4_SIZE, av_u64(size)), (FATTR4_MODE, av_u32(0o600))];
        assert_eq!(t.setattr(f, &attrs), FBIG);
        assert_eq!(t.size_and_mode(f), (4, 0o644));
    }
    for size in [MAX, 2] {
        assert_eq!(t.setattr(f, &[(FATTR4_SIZE, av_u64(size))]), OK);
        assert_eq!(t.size_and_mode(f).0, size);
    }
    assert_eq!(t.read(f, 0), (b"da".to_vec(), true));
}

#[test]
fn open_with_a_size_up_to_the_limit() {
    let mut t = T::new();
    for how in [UNCHECKED4, GUARDED4] {
        assert_eq!(t.open(how, "new", MAX + 1), FBIG);
        assert_eq!(t.lookup("new"), Err(NOENT), "a file was left behind");
    }
    let f = t.file("old", 0o644);
    // Of a file that exists an OPEN sets no size but 0.
    assert_eq!(t.open(UNCHECKED4, "old", MAX + 1), OK);
    assert_eq!(t.open(GUARDED4, "old", MAX + 1), EXIST);
    assert_eq!(t.read(f, 0), (b"data".to_vec(), true));

    assert_eq!(t.open(GUARDED4, "new", MAX), OK);
    let new = t.lookup("new").unwrap();
    assert_eq!(t.size_and_mode(new).0, MAX);
    assert_eq!(t.open(UNCHECKED4, "new", 0), OK);
    assert_eq!(t.size_and_mode(new).0, 0);
}

/// A write by anyone but root takes the setuid bit away, but not one that
/// is refused.
#[test]
fn a_refused_write_keeps_the_setuid_bit() {
    let mut t = T::new();
    let f = t.file("f", 0o666);
    assert_eq!(t.setattr(f, &[(FATTR4_MODE, av_u32(0o4666))]), OK);
    t.c.set_cred(1000, 1000, &[]);
    assert_eq!(t.write(f, MAX, b"x"), FBIG);
    assert_eq!(t.size_and_mode(f), (4, 0o4666));
    assert_eq!(t.write(f, 0, b"x"), OK);
    assert_eq!(t.size_and_mode(f), (4, 0o666));
}

/// Clients refuse larger files by themselves, by this attribute.
#[test]
fn the_limit_is_advertised() {
    let mut t = T::new();
    let a =
        t.c.getattr(&t.srv.uuid, ROOT_INO, &[FATTR4_MAXFILESIZE])
            .unwrap();
    assert_eq!(attr_u64(&a, FATTR4_MAXFILESIZE), MAX);
}

/// Nothing here gets as far as the data server, so there is none.
#[test]
fn layoutcommit_up_to_the_limit() {
    let srv = spawn_layout_server(4096, "127.0.0.1:1");
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"p83");
    let f = create_file(&mut c, &srv.uuid, id, ROOT_INO, b"f", 0o644);
    let mut ops = Ops::new();
    ops.exchange_id(&[0x42; 8], b"p83-layout");
    let id = match c.check_ok(b"exch", ops)[0] {
        Reply::ClientId(id) => id,
        ref r => panic!("{r:?}"),
    };
    let mut ops = Ops::new();
    ops.create_session(id, 1, 8);
    let sid = match c.check_ok(b"cs", ops)[0] {
        Reply::Session(sid) => sid,
        ref r => panic!("{r:?}"),
    };
    let mut seq = 0;
    let mut call = |op: &dyn Fn(&mut Ops)| {
        seq += 1;
        let mut ops = Ops::new();
        ops.sequence(&sid, seq, 0, true);
        ops.putfh(&srv.uuid, f);
        op(&mut ops);
        c.call(b"p83", ops).0
    };
    assert_eq!(call(&|o| o.layoutget(0, 4096)), OK);
    assert_eq!(call(&|o| o.layoutcommit(MAX, 4096, &[(1, 1)], None)), FBIG);
    assert_eq!(
        call(&|o| o.layoutcommit(u64::MAX - 10, 4096, &[(1, 1)], None)),
        FBIG
    );
    assert_eq!(
        call(&|o| o.layoutcommit(0, 4096, &[(1, 1)], Some(MAX + 1))),
        FBIG
    );
    assert_eq!(call(&|o| o.layoutcommit(0, 0, &[], Some(MAX))), OK);
}
