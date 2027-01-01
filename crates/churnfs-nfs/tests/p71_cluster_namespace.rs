//! Plan phase 4: the cluster namespace, in-process on a memory bucket.
//!
//! Nodes are `Shared` servers on ephemeral ports, each with a
//! `ClusterAgent` whose rounds the test drives. Every node serves the
//! same namespace root; the junction of the volume a node owns leads
//! into it, any other junction is referred to its owner
//! (`NFS4ERR_MOVED` + `fs_locations`). A planned move hands a volume to
//! another node, and a whole-cluster restart brings every volume back.

#[path = "common/mod.rs"]
mod common;

use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::cluster::{placeholder_fs, AgentEvent, ClusterAgent, ClusterConfig};
use churnfs_nfs::nfs4;
use churnfs_nfs::server::{Shared, PARKED};
use churnfs_object::liveness::Heartbeat;
use churnfs_object::namespace::NamespaceLog;
use churnfs_object::{
    create_volume, Bucket, ClusterKeys, CreateError, FaultBucket, LivenessPolicy, MemObjectStore,
    VolumeKeys,
};
use common::{establish_client, NfsClient, Ops, Reply};

const ROOT: &str = "c";

fn policy() -> LivenessPolicy {
    LivenessPolicy {
        interval: Duration::from_millis(50),
        stale_after: Duration::from_millis(400),
        margin: Duration::from_millis(200),
    }
}

struct Node {
    name: String,
    addr: SocketAddr,
    agent: Arc<ClusterAgent>,
    shared: Shared,
    events: Arc<Mutex<Vec<AgentEvent>>>,
    stop: Arc<AtomicBool>,
}

fn config(bucket: &Arc<dyn Bucket>, name: &str) -> ClusterConfig {
    ClusterConfig {
        bucket: Arc::clone(bucket),
        liveness_bucket: None,
        root: ROOT.into(),
        node: name.into(),
        liveness: policy(),
        gc: Some(churnfs_object::GcPolicy::eager()),
        grace: Duration::ZERO,
        address_of: Arc::new(|n: &str| format!("addr-{n}")),
    }
}

impl Node {
    fn start(bucket: &Arc<dyn Bucket>, name: &str) -> Node {
        Node::start_with(bucket, name, |_| {})
    }

    fn start_with(bucket: &Arc<dyn Bucket>, name: &str, setup: impl FnOnce(&mut Shared)) -> Node {
        Node::start_as(config(bucket, name), setup)
    }

    fn start_as(cfg: ClusterConfig, setup: impl FnOnce(&mut Shared)) -> Node {
        let name = cfg.node.clone();
        let mut shared = Shared::new(placeholder_fs());
        setup(&mut shared);
        let events = Arc::new(Mutex::new(Vec::new()));
        let ev = Arc::clone(&events);
        let agent = ClusterAgent::new(cfg, &mut shared, move |e| ev.lock().unwrap().push(e))
            .expect("start node");
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let s = Arc::clone(&stop);
        let served = shared.clone();
        std::thread::spawn(move || {
            let _ = churnfs_nfs::server::serve_listener_until(listener, &served, &s);
        });
        Node {
            name,
            addr,
            agent,
            shared,
            events,
            stop,
        }
    }

    fn released(&self) -> bool {
        self.events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, AgentEvent::Released { .. }))
    }

    fn fenced(&self) -> bool {
        self.events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, AgentEvent::Fenced { .. }))
    }

    fn replaced(&self) -> usize {
        let events = self.events.lock().unwrap();
        let replaced = |e: &&AgentEvent| matches!(e, AgentEvent::Replaced);
        events.iter().filter(replaced).count()
    }

    fn noted(&self, text: &str) -> bool {
        self.events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, AgentEvent::Note(m) if m.contains(text)))
    }

    /// Stop cleanly, as a server process does on SIGTERM.
    fn stop(self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = self.agent.lease().stop();
    }
}

/// Run rounds on every node until `done` holds.
fn rounds(nodes: &[&Node], what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        for n in nodes {
            n.agent.round().expect("round");
        }
        std::thread::sleep(policy().interval);
    }
}

fn setup() -> (Arc<dyn Bucket>, [u8; 16], [u8; 16]) {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let mut uuids = Vec::new();
    for v in ["va", "vb"] {
        let (fs, _sink) = create_volume(Arc::clone(&bucket), ROOT, v, "mkfs", 4096).unwrap();
        uuids.push(fs.uuid());
    }
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", "va").unwrap();
    ns.add(&bucket, ROOT, "b", "vb").unwrap();
    (bucket, uuids[0], uuids[1])
}

fn fsid(attrs: &[(u32, Vec<u8>)]) -> Vec<u8> {
    common::attr_raw(attrs, nfs4::FATTR4_FSID).to_vec()
}

fn locations(attrs: &[(u32, Vec<u8>)]) -> Vec<(String, String)> {
    common::cluster::decode_fs_locations(common::attr_raw(attrs, nfs4::FATTR4_FS_LOCATIONS))
}

fn write_file(addr: &SocketAddr, uuid: &[u8; 16], name: &[u8], data: &[u8]) {
    let mut c = NfsClient::connect(addr);
    let clientid = establish_client(&mut c, b"writer");
    let ino = common::create_file(&mut c, uuid, clientid, ROOT_INO, name, 0o644);
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.write(0, nfs4::FILE_SYNC4, data);
    c.check_ok(b"write", ops);
}

fn read_file(addr: &SocketAddr, uuid: &[u8; 16], name: &[u8]) -> Vec<u8> {
    let mut c = NfsClient::connect(addr);
    let fh = c.lookup_fh(uuid, ROOT_INO, name).expect("lookup");
    c.read_all(uuid, fh.inode, 1 << 16)
}

/// The server's exit hook is set before the node has a volume; it must hold
/// for the volume the node acquires later.
#[test]
fn half_applied_hook_survives_the_takeover() {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _sink) = create_volume(Arc::clone(&bucket), ROOT, "va", "mkfs", 4096).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 4096, &[1; 4096]).unwrap();
    fs.commit().unwrap();
    drop(fs);
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", "va").unwrap();
    let n1 = Node::start(&bucket, "n1");
    let failed = Arc::new(Mutex::new(Vec::new()));
    let f = Arc::clone(&failed);
    n1.shared.set_on_half_applied(Arc::new(move |e: &str| {
        f.lock().unwrap().push(e.to_string())
    }));
    rounds(&[&n1], "va placed", || n1.agent.owned_volume().is_some());

    let slot = n1.shared.slot();
    let mut fs = slot.fs.write().unwrap();
    // Have every tree cached, so that only file data is still read.
    assert_eq!(fs.read(ino, 4096, 1).unwrap(), [1]);
    assert!(fs.snapshot_list().unwrap().is_empty());
    let mut faults = churnfs_core::block::FaultInjector::new();
    faults.fail_reads = true;
    fs.set_device_faults(faults);
    // Writes the first block, then fails to read the second.
    assert!(fs.write(ino, 0, &[2; 4096 + 5]).is_err());
    drop(fs);
    assert_eq!(failed.lock().unwrap().len(), 1);
    n1.stop();
}

#[test]
fn namespace_root_referrals_move_and_restart() {
    let (bucket, ua, ub) = setup();
    let n1 = Node::start(&bucket, "n1");
    let n2 = Node::start(&bucket, "n2");
    rounds(&[&n1, &n2], "both volumes placed", || {
        n1.agent.owned_volume().is_some() && n2.agent.owned_volume().is_some()
    });
    // One more round: each node learns where the other's volume went.
    rounds(&[&n1, &n2], "settle", || true);
    n1.agent.round().unwrap();
    n2.agent.round().unwrap();
    // Sorted placement: va on n1, vb on n2.
    assert_eq!(n1.agent.owned_volume().as_deref(), Some("va"));
    assert_eq!(n2.agent.owned_volume().as_deref(), Some("vb"));

    // The root lists both junctions, each its own filesystem.
    let mut c = NfsClient::connect(&n1.addr);
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.getattr(&[nfs4::FATTR4_TYPE, nfs4::FATTR4_FSID]);
    ops.readdir(
        0,
        8192,
        &[
            nfs4::FATTR4_TYPE,
            nfs4::FATTR4_FSID,
            nfs4::FATTR4_RDATTR_ERROR,
            nfs4::FATTR4_FILEID,
        ],
    );
    let res = c.check_ok(b"root", ops);
    let root_fsid = match &res[1] {
        Reply::Attrs(a) => {
            assert_eq!(common::attr_u32(a, nfs4::FATTR4_TYPE), nfs4::NF4DIR);
            fsid(a)
        }
        r => panic!("{r:?}"),
    };
    match &res[2] {
        Reply::Dir { entries, eof } => {
            assert!(eof);
            let names: Vec<&[u8]> = entries.iter().map(|e| e.name.as_slice()).collect();
            assert_eq!(names, [b"a".as_slice(), b"b".as_slice()]);
            assert_eq!(fsid(&entries[0].attrs), ua.to_vec());
            assert_ne!(fsid(&entries[0].attrs), root_fsid);
            assert!(common::has_attr(&entries[0].attrs, nfs4::FATTR4_FILEID));
            // b is served elsewhere: an absent filesystem, no fileid or
            // handle, so the client looks it up and is referred.
            let b = &entries[1].attrs;
            assert_eq!(
                common::attr_u32(b, nfs4::FATTR4_RDATTR_ERROR),
                nfs4::NFS4ERR_MOVED
            );
            assert!(!common::has_attr(b, nfs4::FATTR4_FILEID));
            assert!(!common::has_attr(b, nfs4::FATTR4_TYPE));
            assert_eq!(fsid(b), ub.to_vec());
        }
        r => panic!("{r:?}"),
    }

    // Own junction: into the volume.
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.lookup(b"a");
    ops.getattr(&[nfs4::FATTR4_FSID]);
    ops.getfh();
    let res = c.check_ok(b"own", ops);
    match (&res[2], &res[3]) {
        (Reply::Attrs(a), Reply::Fh(fh)) => {
            assert_eq!(fsid(a), ua.to_vec());
            assert_eq!(fh.fs_uuid, ua);
            assert_eq!(fh.inode, ROOT_INO);
        }
        r => panic!("{r:?}"),
    }
    // LOOKUPP out of the volume root is the namespace root.
    let mut ops = Ops::new();
    ops.putfh(&ua, ROOT_INO);
    ops.lookupp();
    ops.getattr(&[nfs4::FATTR4_FSID]);
    let res = c.check_ok(b"lookupp", ops);
    match &res[2] {
        Reply::Attrs(a) => assert_eq!(fsid(a), root_fsid),
        r => panic!("{r:?}"),
    }

    // Another node's junction: LOOKUP succeeds, the filehandle is MOVED,
    // fs_locations names the owner.
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.lookup(b"b");
    ops.getfh();
    let (_, res) = c.call(b"other", ops);
    assert_eq!(res[1].status(), nfs4::NFS4_OK);
    assert_eq!(res[2].status(), nfs4::NFS4ERR_MOVED);
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.lookup(b"b");
    ops.getattr(&[
        nfs4::FATTR4_FSID,
        nfs4::FATTR4_FS_LOCATIONS,
        nfs4::FATTR4_MOUNTED_ON_FILEID,
    ]);
    let res = c.check_ok(b"fs_locations", ops);
    match &res[2] {
        Reply::Attrs(a) => {
            assert_eq!(fsid(a), ub.to_vec());
            assert_eq!(
                locations(a),
                vec![("addr-n2".to_string(), "/b".to_string())]
            );
        }
        r => panic!("{r:?}"),
    }
    drop(c);

    // A handle of a volume the node does not serve is referred too.
    write_file(&n1.addr, &ua, b"hello", b"from n1");
    let mut c2 = NfsClient::connect(&n2.addr);
    let mut ops = Ops::new();
    ops.putfh(&ua, ROOT_INO);
    ops.getattr(&[nfs4::FATTR4_TYPE]);
    let (_, res) = c2.call(b"foreign fh", ops);
    assert_eq!(res[0].status(), nfs4::NFS4_OK);
    assert_eq!(res[1].status(), nfs4::NFS4ERR_MOVED);
    drop(c2);

    // Planned move: va from n1 to a third node, which takes it at once.
    let n3 = Node::start(&bucket, "n3");
    n3.agent.round().unwrap();
    // A client holds a file of va open across the move (plan 5b).
    let mut holder = NfsClient::connect(&n1.addr);
    let held_client = establish_client(&mut holder, b"holder");
    let mut ops = Ops::new();
    ops.putfh(&ua, ROOT_INO);
    ops.open_create(held_client, b"held-owner", 3, b"held", 0o644);
    ops.getfh();
    let res = holder.check_ok(b"open held", ops);
    let (held_sid, held_ino) = match (&res[1], &res[2]) {
        (Reply::Open { stateid }, Reply::Fh(fh)) => (*stateid, fh.inode),
        r => panic!("{r:?}"),
    };
    drop(holder);
    // It is registered at the third node too, under the same name.
    let mut holder = NfsClient::connect(&n3.addr);
    let own_client = establish_client(&mut holder, b"holder");
    assert_ne!(own_client, held_client);
    drop(holder);
    let moved = Instant::now();
    n1.agent.request_move("va", "n3").unwrap();
    rounds(&[&n1, &n2, &n3], "va moved to n3", || {
        n1.released() && n3.agent.owned_volume().as_deref() == Some("va")
    });
    assert!(
        moved.elapsed() < policy().takeover_wait() * 3,
        "a planned move does not wait for T + margin: {:?}",
        moved.elapsed()
    );
    assert_eq!(read_file(&n3.addr, &ua, b"hello"), b"from n1");
    // The state moved along: n3 knows the client and its open.
    let mut holder = NfsClient::connect(&n3.addr);
    let mut ops = Ops::new();
    ops.renew(held_client);
    ops.renew(own_client);
    holder.check_ok(b"renew both clients", ops);
    let mut ops = Ops::new();
    ops.putfh(&ua, held_ino);
    ops.close(1, &held_sid);
    holder.check_ok(b"close moved open", ops);
    drop(holder);
    assert!(
        n3.events.lock().unwrap().iter().any(
            |e| matches!(e, AgentEvent::Note(m) if m.contains("state records, no grace period"))
        ),
        "n3 took the state over"
    );
    // n1 (done) now refers a to n3.
    let mut c = NfsClient::connect(&n2.addr);
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.lookup(b"a");
    ops.getattr(&[nfs4::FATTR4_FS_LOCATIONS]);
    let res = c.check_ok(b"moved", ops);
    match &res[2] {
        Reply::Attrs(a) => assert_eq!(locations(a)[0].0, "addr-n3"),
        r => panic!("{r:?}"),
    }
    drop(c);

    // Whole-cluster restart, in a different order: every volume comes
    // back with its data.
    n1.stop();
    n2.stop();
    n3.stop();
    let m3 = Node::start(&bucket, "n3");
    let m2 = Node::start(&bucket, "n2");
    rounds(&[&m3, &m2], "both volumes back", || {
        m3.agent.owned_volume().is_some() && m2.agent.owned_volume().is_some()
    });
    let (va_node, vb_node) = if m3.agent.owned_volume().as_deref() == Some("va") {
        (&m3, &m2)
    } else {
        (&m2, &m3)
    };
    assert_eq!(read_file(&va_node.addr, &ua, b"hello"), b"from n1");
    write_file(&vb_node.addr, &ub, b"after", b"restart");
    assert_eq!(read_file(&vb_node.addr, &ub, b"after"), b"restart");
    let _ = (va_node.name.clone(), vb_node.name.clone());
    m2.stop();
    m3.stop();
}

/// The owner dies. The one that takes over tells its clients that their IDs
/// are stale, and not that their leases are over, so that they reclaim.
#[test]
fn clients_reclaim_after_a_takeover() {
    let (bucket, ua, _) = setup();
    let start = |bucket: &Arc<dyn Bucket>, name| {
        let grace = Duration::from_secs(60);
        Node::start_as(
            ClusterConfig {
                grace,
                ..config(bucket, name)
            },
            |_| {},
        )
    };
    let net = Arc::new(FaultBucket::new(Arc::clone(&bucket)));
    let n1 = start(&(Arc::clone(&net) as Arc<dyn Bucket>), "n1");
    rounds(&[&n1], "va placed", || n1.agent.owned_volume().is_some());
    assert_eq!(n1.agent.owned_volume().as_deref(), Some("va"));
    n1.shared.exit_grace_period();
    let other = start(&bucket, "other");
    rounds(&[&n1, &other], "vb placed", || {
        other.agent.owned_volume().is_some()
    });
    let mut c = NfsClient::connect(&n1.addr);
    let old = establish_client(&mut c, b"c");
    let ino = common::create_file(&mut c, &ua, old, ROOT_INO, b"f", 0o644);
    let mut ops = Ops::new();
    ops.putfh(&ua, ROOT_INO);
    ops.open_nocreate(old, b"o", 3, b"f");
    let Reply::Open { stateid } = c.check_ok(b"open", ops)[1] else {
        panic!("no open");
    };
    drop(c);
    // Its commit holds f too.
    write_file(&n1.addr, &ua, b"g", b"durable");

    net.set_down(true);
    let n2 = start(&bucket, "n2");
    rounds(&[&other, &n2], "va taken over", || {
        n2.agent.owned_volume().as_deref() == Some("va")
    });
    assert!(!n2.noted("no grace period"));
    let mut c = NfsClient::connect(&n2.addr);
    assert_ne!(establish_client(&mut c, b"d"), old);
    let status = |c: &mut NfsClient, op: &dyn Fn(&mut Ops)| {
        let mut ops = Ops::new();
        ops.putfh(&ua, ino);
        op(&mut ops);
        c.call(b"old", ops).0
    };
    assert_eq!(
        status(&mut c, &|o| o.renew(old)),
        nfs4::NFS4ERR_STALE_CLIENTID
    );
    assert_eq!(status(&mut c, &|o| o.close(2, &stateid)), 10023); // STALE_STATEID
    let new = establish_client(&mut c, b"c");
    assert_eq!(
        status(&mut c, &|o| o.open_reclaim(new, b"o", 3)),
        nfs4::NFS4_OK
    );
    for n in [n1, n2, other] {
        n.stop();
    }
}

/// A second process with the ID of a node of the cluster does not join. If the
/// store lets another process take the ID all the same, the node says so and
/// is done, whether it owns a volume or not.
#[test]
fn a_node_id_belongs_to_one_process() {
    let (bucket, _, _) = setup();
    let n1 = Node::start(&bucket, "n1");
    let n2 = Node::start(&bucket, "n2");
    rounds(&[&n1, &n2], "both volumes placed", || {
        n1.agent.owned_volume().is_some() && n2.agent.owned_volume().is_some()
    });
    // A spare one.
    let n3 = Node::start(&bucket, "n3");
    n3.agent.round().unwrap();
    let mut shared = Shared::new(placeholder_fs());
    let second = ClusterAgent::new(config(&bucket, "n1"), &mut shared, |_| {});
    let e = second.err().expect("two processes run as n1");
    assert!(e.to_string().contains("in use by another process"), "{e}");
    n1.agent.round().unwrap();
    assert_eq!(n1.replaced(), 0);
    assert!(n1.agent.owned_volume().is_some());

    for n in [&n2, &n3] {
        let key = ClusterKeys::new(ROOT).unwrap().node(&n.name).unwrap();
        let other = Heartbeat {
            node: n.name.clone(),
            session: 1,
            seq: 1,
            stopped: false,
            volumes: Some(vec![]),
            guarded: false,
        };
        bucket.put(&key, other.encode()).unwrap();
        rounds(&[n], "to notice", || n.replaced() > 0);
        n.agent.round().unwrap();
        assert_eq!((n.replaced(), n.fenced()), (1, false), "{}", n.name);
        assert!(n.agent.lease().is_replaced());
        assert!(n.shared.slots.only().is_none(), "{} serves", n.name);
    }
    for n in [n1, n2, n3] {
        n.stop();
    }
}

/// RENAME and LINK whose saved and current handles are in different
/// filesystems are refused, and nothing changes in the owned volume.
#[test]
fn rename_and_link_across_volumes_are_refused() {
    let (bucket, ua, ub) = setup();
    let n1 = Node::start(&bucket, "n1");
    rounds(&[&n1], "va placed", || n1.agent.owned_volume().is_some());
    // One more round: the node knows both junctions.
    n1.agent.round().unwrap();
    assert_eq!(n1.agent.owned_volume().as_deref(), Some("va"));
    write_file(&n1.addr, &ua, b"x", b"data");

    // Handles for the saved and the current directory; None is the
    // namespace root.
    type Dir = Option<[u8; 16]>;
    let put = |ops: &mut Ops, dir: Dir| match dir {
        Some(uuid) => ops.putfh(&uuid, ROOT_INO),
        None => ops.putrootfh(),
    };
    let (own, foreign, root) = (Some(ua), Some(ub), None);
    let mut c = NfsClient::connect(&n1.addr);
    // The expected statuses are the numbers of RFC 7530 §13.1:
    // 18 XDEV, 30 ROFS, 10019 MOVED.
    for (what, saved, current, want) in [
        ("foreign to own", foreign, own, 18),
        ("own to foreign", own, foreign, 18),
        ("root to own", root, own, 18),
        ("own to root", own, root, 18),
        ("foreign to root", foreign, root, 18),
        ("within foreign", foreign, foreign, 10019),
        ("within root", root, root, 30),
    ] {
        for link in [false, true] {
            let mut ops = Ops::new();
            put(&mut ops, saved);
            ops.savefh();
            put(&mut ops, current);
            if link {
                ops.link(b"y");
            } else {
                ops.rename(b"x", b"y");
            }
            let (status, res) = c.call(b"cross", ops);
            assert_eq!(status, want, "{what}, link: {link}");
            assert_eq!(res.len(), 4, "{what}, link: {link}");
            c.lookup_fh(&ua, ROOT_INO, b"x").expect("x is still there");
            assert_eq!(c.lookup_fh(&ua, ROOT_INO, b"y").unwrap_err(), 2);
        }
    }

    // Within the owned volume a rename works.
    let mut ops = Ops::new();
    ops.putfh(&ua, ROOT_INO);
    ops.savefh();
    ops.rename(b"x", b"y");
    c.check_ok(b"own rename", ops);
    c.lookup_fh(&ua, ROOT_INO, b"y").expect("renamed");
    drop(c);
    n1.stop();
}

/// Export rules hold in cluster mode too, also for the volume that is
/// swapped in after the start.
#[test]
fn export_rules_apply_to_the_owned_volume() {
    let (bucket, ua, _) = setup();
    let node = |name, rule: &str| {
        let rule = churnfs_nfs::exports::ExportRule::parse(rule).unwrap();
        Node::start_with(&bucket, name, |s| s.exports = Arc::new(vec![rule]))
    };
    let mkdir = |n: &Node, name: &[u8]| {
        let mut c = NfsClient::connect(&n.addr);
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.readdir(0, 8192, &[nfs4::FATTR4_FSID]);
        c.check_ok(b"list the namespace", ops);
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.lookup(b"a");
        ops.create_dir(name, 0o755);
        ops.getattr(&[nfs4::FATTR4_OWNER]);
        c.call(b"mkdir", ops)
    };

    let n1 = node("n1", "127.0.0.1/32:ro,root_squash");
    rounds(&[&n1], "va placed", || n1.agent.owned_volume().is_some());
    n1.agent.round().unwrap();
    assert_eq!(n1.agent.owned_volume().as_deref(), Some("va"));
    assert_eq!(mkdir(&n1, b"d").0, 30); // ROFS
    n1.stop();

    let n1 = node("n1", "127.0.0.1/32:rw,root_squash");
    rounds(&[&n1], "va back", || n1.agent.owned_volume().is_some());
    n1.agent.round().unwrap();
    let mut c = NfsClient::connect(&n1.addr);
    assert_eq!(c.lookup_fh(&ua, ROOT_INO, b"d").unwrap_err(), 2);
    drop(c);
    let (status, res) = mkdir(&n1, b"d");
    assert_eq!(status, 0);
    match &res[3] {
        Reply::Attrs(a) => assert_eq!(common::attr_string(a, nfs4::FATTR4_OWNER), "65534"),
        r => panic!("{r:?}"),
    }
    n1.stop();
}

/// A planned move that starts while a failed upload waits for its retry
/// moves everything, and the old owner is released. The older commit must
/// not be the one that names the successor.
fn move_after_a_failed_upload(newer_file: bool) {
    let store = Arc::new(MemObjectStore::new());
    let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
    let (fs, _sink) = create_volume(Arc::clone(&bucket), ROOT, "va", "mkfs", 4096).unwrap();
    let uuid = fs.uuid();
    drop(fs);
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", "va").unwrap();
    let n1 = Node::start(&bucket, "n1");
    // The test plays the background sync thread; stop that one.
    n1.shared.set_txg_interval_ms(PARKED);
    std::thread::sleep(Duration::from_millis(300));
    rounds(&[&n1], "va placed", || n1.agent.owned_volume().is_some());
    let n2 = Node::start(&bucket, "n2");
    n2.agent.round().unwrap();
    n1.agent.request_move("va", "n2").unwrap();

    let create = |name: &[u8]| {
        let slot = n1.shared.slot();
        let mut fs = slot.fs.write().unwrap();
        let ino = fs.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
        fs.write(ino, 0, name).unwrap();
    };
    create(b"early");
    store.fail_creates_after(0);
    {
        let slot = n1.shared.slot();
        let fs = slot.fs.read().unwrap();
        let p = fs.prepare_sync().unwrap().unwrap();
        assert!(fs.write_sync(&p).is_err());
    }
    if newer_file {
        create(b"late");
    } else {
        // Only a client that waits for its COMMIT.
        n1.shared.slot().fs.read().unwrap().mark_txg_dirty();
    }

    // The store is still down: no move, and n1 goes on serving.
    n1.agent.round().unwrap();
    assert!(n1.noted("hand off va to n2"), "no move was tried");
    assert!(!n1.released());
    assert_eq!(read_file(&n1.addr, &uuid, b"early"), b"early");

    store.heal_creates();
    rounds(&[&n1, &n2], "va moved to n2", || {
        n1.released() && n2.agent.owned_volume().as_deref() == Some("va")
    });
    assert_eq!(read_file(&n2.addr, &uuid, b"early"), b"early");
    if newer_file {
        assert_eq!(read_file(&n2.addr, &uuid, b"late"), b"late");
    }
    // The client state was stored under the generation n2 looks at.
    assert!(n2.noted("state records, no grace period"));
    n1.stop();
    n2.stop();
}

#[test]
fn move_after_a_failed_upload_keeps_newer_changes() {
    move_after_a_failed_upload(true);
}

#[test]
fn move_after_a_failed_upload_with_a_waiting_commit() {
    move_after_a_failed_upload(false);
}

/// A store that loses the reply to the next create of a manifest of `va`
/// that names a successor, and then fails every read of that manifest
/// and every further create of it until healed. The rounds read
/// manifests too, so counting calls would not hit the right one.
struct LostHandoff {
    inner: MemObjectStore,
    dir: String,
    armed: AtomicBool,
    lost: Mutex<Option<String>>,
}

impl LostHandoff {
    fn check(&self, key: &str) -> std::io::Result<()> {
        if self.lost.lock().unwrap().as_deref() == Some(key) {
            return Err(std::io::Error::other("unreachable"));
        }
        Ok(())
    }

    fn heal(&self) {
        *self.lost.lock().unwrap() = None;
    }
}

impl Bucket for LostHandoff {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.check(key)?;
        let lose = key.starts_with(&self.dir)
            && churnfs_object::Manifest::decode(&data).is_ok_and(|m| m.successor.is_some())
            && self.armed.swap(false, SeqCst);
        self.inner.put_create(key, data)?;
        if lose {
            *self.lost.lock().unwrap() = Some(key.to_string());
            return Err(std::io::Error::other("reply lost").into());
        }
        Ok(())
    }
    fn get(&self, key: &str) -> std::io::Result<Option<Vec<u8>>> {
        self.check(key)?;
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> std::io::Result<Option<Vec<u8>>> {
        self.inner.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> std::io::Result<Vec<String>> {
        self.inner.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> std::io::Result<()> {
        self.inner.delete(key)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> std::io::Result<()> {
        self.inner.put(key, data)
    }
}

/// The outcome of a move's last commit is unknown: the old owner does not
/// serve again, and once it learns the outcome it is released, not fenced.
/// Either the background sync or the agent's next round finds out.
fn move_with_an_unknown_outcome(background: bool) {
    let keys = VolumeKeys::new(ROOT, "va").unwrap();
    let store = Arc::new(LostHandoff {
        inner: MemObjectStore::new(),
        dir: keys.manifest_dir(),
        armed: AtomicBool::new(false),
        lost: Mutex::new(None),
    });
    let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
    let (fs, _sink) = create_volume(Arc::clone(&bucket), ROOT, "va", "mkfs", 4096).unwrap();
    let uuid = fs.uuid();
    drop(fs);
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", "va").unwrap();
    let n1 = Node::start(&bucket, "n1");
    if !background {
        n1.shared.set_txg_interval_ms(PARKED);
        std::thread::sleep(Duration::from_millis(300));
    }
    rounds(&[&n1], "va placed", || n1.agent.owned_volume().is_some());
    let n2 = Node::start(&bucket, "n2");
    n2.agent.round().unwrap();
    {
        let slot = n1.shared.slot();
        let mut fs = slot.fs.write().unwrap();
        for i in 0..4 {
            let ino = fs
                .create(ROOT_INO, format!("f{i}").as_bytes(), 0o644, 0, 0)
                .unwrap();
            fs.write(ino, 0, b"moved").unwrap();
            fs.commit().unwrap();
        }
    }

    n1.agent.request_move("va", "n2").unwrap();
    store.armed.store(true, SeqCst);
    // The round also reads the manifest that cannot be read now.
    let _ = n1.agent.round();
    assert!(n1.noted("hand off va to n2"), "no move was tried");
    assert!(store.lost.lock().unwrap().is_some());
    assert!(!n1.released() && !n1.fenced());
    let root_status = || {
        let mut c = NfsClient::connect(&n1.addr);
        let mut ops = Ops::new();
        ops.putfh(&uuid, ROOT_INO);
        ops.getattr(&[nfs4::FATTR4_TYPE]);
        c.call(b"root of va", ops).1.last().unwrap().status()
    };
    assert_ne!(root_status(), nfs4::NFS4_OK, "n2 may be serving already");

    // The manifest records times in seconds: retry in a later one.
    std::thread::sleep(Duration::from_millis(1100));
    store.heal();
    if background {
        // Several sync intervals: the commit lands before the next round.
        std::thread::sleep(Duration::from_millis(500));
    }
    rounds(&[&n1, &n2], "va moved to n2", || {
        assert!(!n1.fenced(), "n1 fenced itself");
        n1.released() && n2.agent.owned_volume().as_deref() == Some("va")
    });
    assert!(n1
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| matches!(e, AgentEvent::Released { volume, to } if volume == "va" && to == "n2")));
    assert_eq!(read_file(&n2.addr, &uuid, b"f3"), b"moved");
    assert!(n2.noted("state records, no grace period"));
    n1.stop();
    n2.stop();
}

#[test]
fn move_with_an_unknown_outcome_settled_by_a_round() {
    move_with_an_unknown_outcome(false);
}

#[test]
fn move_with_an_unknown_outcome_settled_in_the_background() {
    move_with_an_unknown_outcome(true);
}
