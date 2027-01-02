//! Operations the server does not know, does not support or cannot decode:
//! those before it run, it fails with an error of its own, those behind it
//! do not run, and the connection goes on.
//!
//! Expected numbers are literal, as in p22_constants.

#[path = "common/mod.rs"]
mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use churnfs_core::engine::{Fs, FTYPE_SYMLINK, ROOT_INO};
use churnfs_nfs::cluster::{placeholder_fs, ClusterAgent, ClusterConfig};
use churnfs_nfs::rpc;
use churnfs_nfs::server::Shared;
use churnfs_nfs::xdr::{Reader, Writer};
use churnfs_object::keys::test_id;
use churnfs_object::{create_volume, Bucket, LivenessPolicy, MemObjectStore};
use common::{
    av_u32, establish_client, spawn_concurrent_server, spawn_read_only_server, spawn_shared,
    NfsClient, Ops, Reply,
};

const OK: u32 = 0;
const INVAL: u32 = 22;
const ISDIR: u32 = 21;
const BADHANDLE: u32 = 10001;
const NOTSUPP: u32 = 10004;
const RESOURCE: u32 = 10018;
const MINOR: u32 = 10021;
const STALE_CLIENTID: u32 = 10022;
const ATTRNOTSUPP: u32 = 10032;
const BADXDR: u32 = 10036;
const ILLEGAL: u32 = 10044;
const LAYOUTTYPE: u32 = 10062;

const PUTROOTFH: u32 = 24;
const GETFH: u32 = 10;
const CREATE: u32 = 6;

/// Defined in NFSv4.0, but not implemented.
const UNSUPPORTED: [u32; 7] = [7, 8, 17, 19, 20, 23, 37];

/// What came back: overall status, tag, and number and status of each result.
#[derive(Debug, PartialEq)]
struct Answer {
    status: u32,
    tag: Vec<u8>,
    ops: Vec<(u32, u32)>,
}

/// A connection on which every byte behind the RPC header can be chosen.
struct Wire {
    s: TcpStream,
    xid: u32,
}

impl Wire {
    fn connect(addr: &SocketAddr) -> Wire {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        Wire { s, xid: 100 }
    }

    /// The reply to `params`, as root, without its RPC header.
    fn raw(&mut self, xid: u32, proc: u32, params: &[u8]) -> Vec<u8> {
        let mut w = Writer::new();
        for v in [xid, 0, 2, rpc::NFS_PROGRAM, rpc::NFS_VERSION, proc] {
            w.u32(v);
        }
        let mut cred = Writer::new();
        cred.u32(0);
        cred.string(b"test");
        for v in [0, 0, 0] {
            cred.u32(v); // uid, gid, groups
        }
        w.u32(1); // AUTH_SYS
        w.opaque(&cred.into_bytes());
        w.u32(0);
        w.u32(0);
        w.raw(params);
        self.s
            .write_all(&rpc::frame_record(&w.into_bytes()))
            .unwrap();
        let mut head = [0; 4];
        self.s.read_exact(&mut head).expect("a reply");
        let mut record = vec![0; (u32::from_be_bytes(head) & 0x7fff_ffff) as usize];
        self.s.read_exact(&mut record).unwrap();
        let mut r = Reader::new(&record);
        // xid, REPLY, accepted, AUTH_NONE, no verifier, SUCCESS
        let got: Vec<u32> = (0..6).map(|_| r.u32().unwrap()).collect();
        assert_eq!(got, [xid, 1, 0, 0, 0, 0]);
        record[24..].to_vec()
    }

    fn params(&mut self, params: &[u8]) -> Answer {
        self.xid += 1;
        answer(&self.raw(self.xid, 1, params))
    }

    fn call(&mut self, body: &[u8]) -> Answer {
        self.params(&compound(0, body))
    }

    /// The connection and the server still work.
    fn alive(&mut self) {
        self.xid += 1;
        assert!(self.raw(self.xid, 0, &[]).is_empty(), "NULL");
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.getattr(&[1]);
        assert_eq!(self.call(&ops.finish()).status, OK);
    }

    fn exists(&mut self, name: &[u8]) -> bool {
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.lookup(name);
        match self.call(&ops.finish()).status {
            OK => true,
            2 => false,
            s => panic!("LOOKUP: {s}"),
        }
    }
}

const TAG: &[u8] = b"the-tag";

/// `body`: number of operations and the operations.
fn compound(minor: u32, body: &[u8]) -> Vec<u8> {
    let mut w = Writer::new();
    w.string(TAG);
    w.u32(minor);
    w.raw(body);
    w.into_bytes()
}

fn answer(reply: &[u8]) -> Answer {
    let mut r = Reader::new(reply);
    let status = r.u32().unwrap();
    let tag = r.string().unwrap().to_vec();
    let n = r.u32().unwrap();
    let mut ops = Vec::new();
    for i in 0..n {
        let (op, st) = (r.u32().unwrap(), r.u32().unwrap());
        ops.push((op, st));
        match (op, st) {
            (GETFH, OK) => {
                r.opaque().unwrap();
            }
            (CREATE, OK) => {
                // change_info4 and the attributes set
                r.opaque_fixed(20).unwrap();
                for _ in 0..r.u32().unwrap() {
                    r.u32().unwrap();
                }
            }
            // SETATTR4res has its bitmap with an error too.
            (34, 1..) => assert_eq!(r.u32().unwrap(), 0, "bitmap of a failed SETATTR"),
            (_, 1..) | (22 | PUTROOTFH | 15, OK) => {}
            // The last one, with a result that is of no interest here.
            _ => {
                assert_eq!(i + 1, n);
                return Answer { status, tag, ops };
            }
        }
    }
    r.end().expect("nothing behind the results");
    Answer { status, tag, ops }
}

/// All of it was refused, nothing ran.
fn refused(status: u32) -> Answer {
    Answer {
        status,
        tag: TAG.to_vec(),
        ops: Vec::new(),
    }
}

/// PUTROOTFH and `second` ran, then `op` failed.
fn failed(second: u32, op: u32, status: u32) -> Answer {
    Answer {
        status,
        tag: TAG.to_vec(),
        ops: vec![(PUTROOTFH, OK), (second, OK), (op, status)],
    }
}

/// `n` operations: those of `ops`, then the bytes of one or more others.
fn with_raw(n: u32, ops: Ops, raw: &[u8]) -> Vec<u8> {
    let mut body = ops.finish();
    body[..4].copy_from_slice(&n.to_be_bytes());
    body.extend_from_slice(raw);
    body
}

/// The bytes of the only operation in `ops`, number included.
fn bytes(fill: impl FnOnce(&mut Ops)) -> Vec<u8> {
    let mut ops = Ops::new();
    fill(&mut ops);
    ops.finish().split_off(4)
}

fn words(words: &[u32]) -> Vec<u8> {
    words.iter().flat_map(|w| w.to_be_bytes()).collect()
}

/// Every number, defined or not, with 8 bytes behind it that mean nothing.
fn every_number(addr: &SocketAddr) {
    let mut c = Wire::connect(addr);
    for op in (0..=64).chain([ILLEGAL, u32::MAX]) {
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.getfh();
        let raw = words(&[op, 0xeeee_eeee, 0xeeee_eeee]);
        let got = c.call(&with_raw(3, ops, &raw));
        match op {
            // Complete without the 8 bytes (ACCESS without the last 4), so
            // the request goes on behind its end.
            3 | 10 | 16 | 24 | 27 | 31 | 32 | ILLEGAL => assert_eq!(got, refused(BADXDR), "{op}"),
            // A client ID nobody has.
            30 | 57 => {
                assert_eq!(got.ops[..2], [(PUTROOTFH, OK), (GETFH, OK)]);
                assert_eq!((got.ops.len(), got.ops[2].0), (3, op));
            }
            50 => assert_eq!(got, failed(GETFH, op, LAYOUTTYPE)),
            _ if UNSUPPORTED.contains(&op) => assert_eq!(got, failed(GETFH, op, NOTSUPP), "{op}"),
            0..=2 | 40 | 41 | 45..=48 | 52 | 54..=56 | 58.. => {
                assert_eq!(got, failed(GETFH, ILLEGAL, ILLEGAL), "{op}")
            }
            _ => assert_eq!(got, failed(GETFH, op, BADXDR), "{op}"),
        }
        c.alive();
    }
}

#[test]
fn every_operation_number_is_answered() {
    every_number(&spawn_concurrent_server(4096).addr);
}

#[test]
fn a_read_only_server_answers_the_same() {
    every_number(&spawn_read_only_server(4096).addr);
}

#[test]
fn the_namespace_root_answers_the_same() {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    create_volume(Arc::clone(&bucket), "c", test_id("va"), "mkfs", 4096).unwrap();
    let mut shared = Shared::new(placeholder_fs());
    let config = ClusterConfig {
        bucket,
        liveness_bucket: None,
        root: "c".into(),
        node: "n1".into(),
        liveness: LivenessPolicy {
            interval: Duration::from_millis(50),
            stale_after: Duration::from_millis(400),
            margin: Duration::from_millis(200),
        },
        gc: None,
        grace: Duration::ZERO,
        address_of: Arc::new(|n: &str| n.to_string()),
    };
    let agent = ClusterAgent::new(config, &mut shared, |_| {}).unwrap();
    // It reads the junctions.
    agent.round().unwrap();
    let srv = spawn_shared(shared, [0; 16]);
    every_number(&srv.addr);
    // It is a directory, and what names no file is for the whole server.
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.getfh();
    let mut c = Wire::connect(&srv.addr);
    let asked = bytes(|o| o.lockt(2, 0, 9, 1, b"owner"));
    let got = c.call(&with_raw(3, ops, &asked));
    assert_eq!(got, failed(GETFH, 13, ISDIR));
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.getfh();
    let released = bytes(|o| o.release_lockowner(1, b"owner"));
    let got = c.call(&with_raw(3, ops, &released));
    assert_eq!(got, failed(GETFH, 39, STALE_CLIENTID));
    let _ = agent.lease().stop();
}

/// One valid encoding of every operation that has arguments.
fn valid_operations() -> Vec<Vec<u8>> {
    let (id, sid) = ([7; 16], [9; 16]);
    let attrs = [(33, av_u32(0o600)), (36, common::av_string(b"1000"))];
    vec![
        bytes(|o| o.access(1)),
        bytes(|o| o.close(1, &id)),
        bytes(|o| o.commit()),
        bytes(|o| o.create_raw_attrs(2, b"later", &attrs)),
        bytes(|o| o.create_symlink(b"later", b"target")),
        bytes(|o| o.getattr(&[1, 33])),
        bytes(|o| o.link(b"later")),
        bytes(|o| o.lock_new(2, 1, 2, 0, 9, &id, b"owner")),
        words(&[12, 2, 0, 0, 0, 0, 9, 0, 1, 7, 7, 7, 7]), // LOCK of a known owner
        bytes(|o| o.lockt(2, 0, 9, 1, b"owner")),
        bytes(|o| o.locku(2, 1, &id, 0, 9)),
        bytes(|o| o.lookup(b"name")),
        bytes(|o| o.open(1, b"owner", 3, 1, 0, &attrs, 0, b"later")),
        bytes(|o| o.open_exclusive(1, b"owner", 3, b"later", &[5; 8])),
        bytes(|o| o.open_nocreate(1, b"owner", 1, b"later")),
        bytes(|o| o.open_reclaim(1, b"owner", 1)),
        bytes(|o| o.open_downgrade(&id, 1, 1, 0)),
        bytes(|o| o.putfh(&id, 1)),
        bytes(|o| o.read(0, 9)),
        bytes(|o| o.readdir(0, 4096, &[1, 33])),
        bytes(|o| o.release_lockowner(1, b"owner")),
        bytes(|o| o.remove(b"later")),
        bytes(|o| o.rename(b"later", b"last")),
        bytes(|o| o.renew(1)),
        bytes(|o| o.secinfo(b"name")),
        bytes(|o| o.setattr(&attrs)),
        bytes(|o| o.setclientid(&[1; 8], b"client")),
        bytes(|o| o.confirm(1, &[1; 8])),
        bytes(|o| o.write(0, 2, b"data!")),
        bytes(|o| o.exchange_id(&[1; 8], b"client")),
        bytes(|o| o.create_session(1, 1, 8)),
        bytes(|o| o.destroy_session(&sid)),
        bytes(|o| o.sequence(&sid, 1, 0, true)),
        words(&[57, 0, 1]), // DESTROY_CLIENTID
        bytes(|o| o.layoutget(0, 4096)),
        bytes(|o| o.layoutcommit(0, 4096, &[(1, 2)], Some(9))),
        bytes(|o| o.layoutreturn(0, 4096)),
    ]
}

#[test]
fn truncated_arguments_fail_only_their_operation() {
    let srv = spawn_concurrent_server(65536);
    let mut c = Wire::connect(&srv.addr);
    let mut made = Vec::new();
    for (i, op) in valid_operations().iter().enumerate() {
        let number = u32::from_be_bytes(op[..4].try_into().unwrap());
        for len in 0..op.len() {
            // Without a number there is nothing to name.
            let number = if len < 4 { ILLEGAL } else { number };
            let name = format!("{i}-{len}").into_bytes();
            let mut ops = Ops::new();
            ops.putrootfh();
            ops.create_dir(&name, 0o755);
            let got = c.call(&with_raw(3, ops, &op[..len]));
            assert_eq!(got, failed(CREATE, number, BADXDR), "{number} at {len}");
            made.push(name);
        }
        c.alive();
    }
    for name in made.iter().step_by(20) {
        assert!(c.exists(name));
    }
    assert!(!c.exists(b"later"));
}

/// Wrong operations of every kind, and the result each must have.
fn bad_operations() -> Vec<(Vec<u8>, u32, u32)> {
    let handle = |b: &[u8]| {
        let mut w = Writer::new();
        w.opaque(b);
        bytes(|o| o.putfh_raw(&w.into_bytes()))
    };
    // OPEN up to the open type; then what `rest` says.
    let open = |rest: &[u32]| {
        let mut op = words(&[18, 1, 3, 0, 0, 1, 4, 0x6f6f_6f6f]);
        op.extend(words(rest));
        op
    };
    let name = [4, 0x6e6e_6e6e];
    let mut bad = vec![
        (words(&[999]), ILLEGAL, ILLEGAL),
        (words(&[0]), ILLEGAL, ILLEGAL),
        (words(&[ILLEGAL]), ILLEGAL, ILLEGAL),
        // The open type, how to create, and the claim.
        (open(&[2, 0, name[0], name[1]]), 18, BADXDR),
        (open(&[1, 3, 0, 0, 0, name[0], name[1]]), 18, BADXDR),
        (open(&[0, 4, name[0], name[1]]), 18, BADXDR),
        (open(&[0, 2, 1, 1, 1, 1, name[0], name[1]]), 18, NOTSUPP),
        (open(&[0, 3, name[0], name[1]]), 18, NOTSUPP),
        // Layouts of blocks, and EXCHANGE_ID with state protection.
        (words(&[50, 3, 2]), 50, LAYOUTTYPE),
        (
            words(&[49, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 3, 0]),
            49,
            LAYOUTTYPE,
        ),
        (words(&[51, 0, 3, 2]), 51, LAYOUTTYPE),
        (words(&[42, 1, 1, 0, 0, 1]), 42, NOTSUPP),
        // A known attribute without its value.
        (words(&[34, 0, 0, 0, 0, 1, 16, 0]), 34, BADXDR),
    ];
    bad.extend(UNSUPPORTED.map(|n| (words(&[n]), n, NOTSUPP)));
    for len in [0, 31, 33, 128] {
        bad.push((handle(&vec![0x43; len]), 22, BADHANDLE));
    }
    bad.push((handle(&[0xff; 32]), 22, BADHANDLE));
    // ACL, a gap, the last of the second word, and words of NFSv4.1.
    for attr in [12, 13, 34, 63, 64, 95, 255] {
        let value = [(attr, av_u32(0))];
        let op = bytes(|o| o.setattr(&value));
        bad.push((op, 34, ATTRNOTSUPP));
        let op = bytes(|o| o.create_raw_attrs(2, b"bad", &value));
        bad.push((op, 6, ATTRNOTSUPP));
        let op = bytes(|o| o.open(1, b"o", 3, 1, 0, &value, 0, b"bad"));
        bad.push((op, 18, ATTRNOTSUPP));
    }
    bad
}

#[test]
fn nothing_behind_a_bad_operation_runs() {
    let srv = spawn_concurrent_server(4096);
    let mut c = Wire::connect(&srv.addr);
    for (i, (op, number, status)) in bad_operations().into_iter().enumerate() {
        let before = format!("before{i}").into_bytes();
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.create_dir(&before, 0o755);
        let mut raw = op;
        raw.extend(bytes(|o| o.create_dir(b"behind", 0o755)));
        let got = c.call(&with_raw(4, ops, &raw));
        assert_eq!(got, failed(CREATE, number, status), "case {i}");
        assert!(c.exists(&before), "case {i}");
        assert!(!c.exists(b"behind") && !c.exists(b"bad"), "case {i}");
    }
    c.alive();
}

#[test]
fn a_bad_request_is_refused_as_a_whole() {
    let srv = spawn_concurrent_server(4096);
    let mut c = Wire::connect(&srv.addr);
    let create = || {
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.create_dir(b"no", 0o755);
        ops
    };
    for minor in [1, 2, u32::MAX] {
        let got = c.params(&compound(minor, &create().finish()));
        assert_eq!(got, refused(MINOR), "{minor}");
        // An operation of that version is not looked at.
        let got = c.params(&compound(minor, &words(&[1, 58])));
        assert_eq!(got, refused(MINOR), "{minor}");
    }
    let many = |n| {
        let mut ops = create();
        for _ in 2..n {
            ops.putrootfh();
        }
        ops.finish()
    };
    assert_eq!(c.call(&many(65)), refused(RESOURCE));
    assert_eq!(c.call(&words(&[u32::MAX])), refused(RESOURCE));
    assert_eq!(c.call(&with_raw(2, create(), &[0; 4])), refused(BADXDR));
    // No minor version, no number of operations.
    let head = compound(0, &[]);
    assert_eq!(c.params(&head), refused(BADXDR));
    assert_eq!(c.params(&head[..head.len() - 4]), refused(BADXDR));
    // The tag cannot be read, so there is none to send back.
    for params in [&[][..], &words(&[9, 1])] {
        let none = Answer {
            tag: Vec::new(),
            ..refused(BADXDR)
        };
        assert_eq!(c.params(params), none);
    }
    assert!(!c.exists(b"no"));
    assert_eq!(c.call(&many(64)).status, OK);
    assert!(c.exists(b"no"));
    c.alive();
}

/// The first request made the directory: a repeated one must not hear EXIST.
#[test]
fn a_repeated_request_gets_the_first_reply() {
    let srv = spawn_concurrent_server(4096);
    let mut c = Wire::connect(&srv.addr);
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.create_dir(b"once", 0o755);
    let request = compound(0, &with_raw(3, ops, &words(&[17])));
    let first = c.raw(5000, 1, &request);
    assert_eq!(answer(&first), failed(CREATE, 17, NOTSUPP));
    assert_eq!(c.raw(5000, 1, &request), first);

    // One that changed nothing takes no place among the kept replies, which
    // shows if another request comes with its number.
    let bad = compound(0, &words(&[1, 17]));
    assert_eq!(answer(&c.raw(5001, 1, &bad)).ops, [(17, NOTSUPP)]);
    let good = compound(0, &words(&[1, PUTROOTFH]));
    assert_eq!(answer(&c.raw(5001, 1, &good)).ops, [(PUTROOTFH, OK)]);
}

/// The session's slot is used up by a request whose second operation is bad,
/// but not if SEQUENCE itself cannot be read.
#[test]
fn a_bad_operation_in_a_session() {
    let srv = spawn_concurrent_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let mut ops = Ops::new();
    ops.exchange_id(&[1; 8], b"client");
    let id = match c.check_ok(b"exchange", ops)[0] {
        Reply::ClientId(id) => id,
        ref r => panic!("{r:?}"),
    };
    let mut ops = Ops::new();
    ops.create_session(id, 1, 8);
    let sid = match c.check_ok(b"session", ops)[0] {
        Reply::Session(sid) => sid,
        ref r => panic!("{r:?}"),
    };
    let sequence = |n| bytes(|o| o.sequence(&sid, n, 0, true));
    let cut = with_raw(1, Ops::new(), &sequence(1)[..20]);
    let (status, res) = c.call_raw(b"cut", 0, cut);
    assert_eq!((status, res.len()), (BADXDR, 1));
    let mut raw = sequence(1);
    raw.extend(words(&[58]));
    for _ in 0..2 {
        // The second time from the slot.
        let (status, res) = c.call_raw(b"bad", 0, with_raw(2, Ops::new(), &raw));
        assert_eq!((status, res.len()), (ILLEGAL, 2));
        assert_eq!((res[0].status(), res[1].status()), (OK, ILLEGAL));
    }
    let mut ops = Ops::new();
    ops.sequence(&sid, 2, 0, true);
    ops.putrootfh();
    c.check_ok(b"next", ops);
}

#[test]
fn only_files_can_be_read() {
    let n = std::process::id();
    let img = std::env::temp_dir().join(format!("churnfs-p90-{n}.img"));
    let _ = std::fs::remove_file(&img);
    let mut fs = Fs::format(&img, 1024).unwrap();
    let link = fs.symlink(ROOT_INO, b"link", b"target", 0, 0).unwrap();
    assert_eq!(fs.getattr(link).unwrap().ftype, FTYPE_SYMLINK);
    // Its mode would keep the caller below out: the type counts first.
    fs.mkdir(ROOT_INO, b"dir", 0, 0, 0).unwrap();
    fs.create(ROOT_INO, b"file", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    fs.snapshot_create(b"s").unwrap();
    fs.commit().unwrap();
    drop(fs);
    let srv = common::spawn_server_on(&img);
    let mut c = NfsClient::connect(&srv.addr);
    c.set_cred(1000, 1000, &[]);
    for path in [&[][..], &[&b".snapshots"[..], b"s"]] {
        let mut read = |name: &[u8], link: bool| {
            let mut ops = Ops::new();
            ops.putrootfh();
            path.iter().for_each(|dir| ops.lookup(dir));
            ops.lookup(name);
            match link {
                true => ops.readlink(),
                false => ops.read(0, 64),
            }
            let (status, mut res) = c.call(b"read", ops);
            (status, res.pop().unwrap())
        };
        assert_eq!(read(b"link", false).0, INVAL);
        assert_eq!(read(b"dir", false).0, ISDIR);
        assert_eq!(read(b"file", false).0, OK);
        let (status, link) = read(b"link", true);
        assert!(matches!(link, Reply::Link(t) if t == b"target"), "{status}");
    }
    // The root of a volume and the list of snapshots are directories too.
    for name in [None, Some(b".snapshots")] {
        let mut ops = Ops::new();
        ops.putrootfh();
        name.iter().for_each(|n| ops.lookup(&n[..]));
        ops.read(0, 64);
        assert_eq!(c.call(b"read-dir", ops).0, ISDIR);
    }
    drop((c, srv));
    let _ = std::fs::remove_file(&img);
}

/// The new checks do not refuse what clients do send.
#[test]
fn good_requests_still_run() {
    let srv = spawn_concurrent_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"p90");
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.open_exclusive(id, b"o", 3, b"x", &[5; 8]);
    ops.setattr(&[(33, av_u32(0o600))]);
    ops.savefh();
    ops.restorefh();
    ops.getattr(&[1, 33]);
    c.check_ok(b"exclusive", ops);
}
