//! The volume of an operation is the one its filehandle is in. An operation
//! that needs a filehandle and comes without one gets an NFS error, in every
//! mode: the server has no volume to run it on, and must not panic.

#[path = "common/mod.rs"]
mod common;

use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Once};
use std::time::Duration;

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::cluster::{placeholder_fs, ClusterAgent, ClusterConfig};
use churnfs_nfs::nfs4;
use churnfs_nfs::server::Shared;
use churnfs_object::keys::test_id;
use churnfs_object::namespace::NamespaceLog;
use churnfs_object::{create_volume, Bucket, LivenessPolicy, MemObjectStore};
use common::{NfsClient, Ops};

/// RFC 7530 §13.1.
const NOFILEHANDLE: u32 = 10020;

/// Panics in any thread of this program, also those that serve.
static PANICS: AtomicUsize = AtomicUsize::new(0);

fn count_panics() {
    static HOOK: Once = Once::new();
    HOOK.call_once(|| {
        let default = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            PANICS.fetch_add(1, SeqCst);
            default(info);
        }));
    });
}

type Case = (&'static str, fn(&mut Ops));

/// Operations that work on the current filehandle.
const CASES: &[Case] = &[
    ("ACCESS", |o| o.access(1)),
    ("COMMIT", |o| o.commit()),
    ("CREATE", |o| o.create_dir(b"d", 0o755)),
    ("GETATTR", |o| o.getattr(&[nfs4::FATTR4_TYPE])),
    ("GETFH", |o| o.getfh()),
    ("LINK", |o| o.link(b"l")),
    ("LOCK", |o| o.lock_new(2, 1, 2, 0, 10, &[0; 16], b"l")),
    ("LOOKUP", |o| o.lookup(b"x")),
    ("LOOKUP ..", |o| o.lookup(b"..")),
    ("LOOKUPP", |o| o.lookupp()),
    ("OPEN", |o| o.open_nocreate(1, b"o", 1, b"x")),
    ("OPEN create", |o| o.open_create(1, b"o", 3, b"x", 0o644)),
    ("OPEN reclaim", |o| o.open_reclaim(1, b"o", 1)),
    ("READ", |o| o.read(0, 10)),
    ("READDIR", |o| o.readdir(0, 4096, &[])),
    ("READLINK", |o| o.readlink()),
    ("REMOVE", |o| o.remove(b"x")),
    ("RENAME", |o| o.rename(b"x", b"y")),
    ("SETATTR", |o| {
        o.setattr(&[(nfs4::FATTR4_MODE, common::av_u32(0o600))])
    }),
    ("WRITE", |o| o.write(0, nfs4::FILE_SYNC4, b"data")),
];

/// These find their file by a stateid, or have no saved filehandle.
const OTHER_ERRORS: &[Case] = &[
    ("CLOSE", |o| o.close(1, &[7; 16])),
    ("LOCKU", |o| o.locku(2, 1, &[7; 16], 0, 10)),
    ("OPEN_DOWNGRADE", |o| o.open_downgrade(&[7; 16], 1, 1, 0)),
    ("RESTOREFH", |o| o.restorefh()),
];

/// SAVEFH saves nothing and SECINFO tells its one flavor; both have always
/// succeeded.
const SUCCEED: &[Case] = &[("SAVEFH", |o| o.savefh()), ("SECINFO", |o| o.secinfo(b"x"))];

/// Send every case first in a COMPOUND, all on one connection.
fn without_a_filehandle(addr: &SocketAddr) {
    count_panics();
    let before = PANICS.load(SeqCst);
    let mut c = NfsClient::connect(addr);
    let mut send = |(name, case): &Case, before: fn(&mut Ops)| {
        let mut ops = Ops::new();
        before(&mut ops);
        case(&mut ops);
        let (status, _) = c.call(name.as_bytes(), ops);
        status
    };
    let mut wrong = Vec::new();
    for case in CASES {
        // SAVEFH without a handle must not make one appear either.
        for before in [|_: &mut Ops| {}, |o: &mut Ops| o.savefh()] {
            let status = send(case, before);
            if status != NOFILEHANDLE {
                wrong.push((case.0, status));
            }
        }
    }
    assert!(wrong.is_empty(), "not NOFILEHANDLE: {wrong:?}");
    for case in OTHER_ERRORS {
        assert_ne!(send(case, |_| {}), nfs4::NFS4_OK, "{}", case.0);
    }
    for case in SUCCEED {
        assert_eq!(send(case, |_| {}), nfs4::NFS4_OK, "{}", case.0);
    }
    assert_eq!(PANICS.load(SeqCst), before, "a thread panicked");
}

#[test]
fn no_filehandle_single_volume() {
    let srv = common::spawn_concurrent_server(1024);
    without_a_filehandle(&srv.addr);
    let mut c = NfsClient::connect(&srv.addr);
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.commit();
    c.check_ok(b"commit", ops);
}

struct Node {
    addr: SocketAddr,
    agent: Arc<ClusterAgent>,
    stop: Arc<AtomicBool>,
}

fn node(bucket: &Arc<dyn Bucket>, placeholder: churnfs_core::engine::Fs) -> Node {
    let mut shared = Shared::new(placeholder);
    let cfg = ClusterConfig {
        bucket: Arc::clone(bucket),
        liveness_bucket: None,
        root: "c".into(),
        node: "n1".into(),
        liveness: LivenessPolicy::default(),
        gc: None,
        grace: Duration::ZERO,
        address_of: Arc::new(|n: &str| n.to_string()),
    };
    let agent = ClusterAgent::new(cfg, &mut shared, |_| {}).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let s = Arc::clone(&stop);
    std::thread::spawn(move || {
        let _ = churnfs_nfs::server::serve_listener_until(listener, &shared, &s);
    });
    Node { addr, agent, stop }
}

/// Before the node has a volume, and after. The filesystem the server starts
/// with is never served.
#[test]
fn no_filehandle_cluster() {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, _sink) = create_volume(Arc::clone(&bucket), "c", test_id("va"), "mkfs", 4096).unwrap();
    let uuid = fs.uuid();
    drop(fs);
    let ns = NamespaceLog::new(Arc::clone(&bucket), "c").unwrap();
    ns.add(&bucket, "c", "a", test_id("va")).unwrap();
    let fs = placeholder_fs();
    let placeholder = fs.uuid();
    let n = node(&bucket, fs);

    let getattr = |uuid: &[u8; 16]| {
        let mut c = NfsClient::connect(&n.addr);
        let mut ops = Ops::new();
        ops.putfh(uuid, ROOT_INO);
        ops.getattr(&[nfs4::FATTR4_TYPE]);
        c.call(b"getattr", ops).0
    };
    // It has not read yet which volumes there are.
    assert_eq!(getattr(&placeholder), nfs4::NFS4ERR_DELAY);
    without_a_filehandle(&n.addr);
    while n.agent.owned_volume().is_none() {
        n.agent.round().unwrap();
    }
    assert_eq!(getattr(&uuid), nfs4::NFS4_OK);
    assert_eq!(getattr(&placeholder), nfs4::NFS4ERR_STALE);
    without_a_filehandle(&n.addr);
    n.stop.store(true, SeqCst);
    let _ = n.agent.lease().stop();
}
