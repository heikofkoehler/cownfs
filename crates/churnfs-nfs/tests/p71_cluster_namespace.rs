//! Plan phase 4: the cluster namespace, in-process on a memory bucket.
//!
//! Nodes are `Shared` servers on ephemeral ports, each with a
//! `ClusterAgent` whose rounds the test drives. Every node serves the
//! same namespace root; the junction of the volume a node owns leads
//! into it, any other junction is referred to its owner
//! (`NFS4ERR_MOVED` + `fs_locations`). A planned move hands a volume to
//! another node, and a whole-cluster restart brings every volume back. The
//! nodes have no log, so they run at the level `s3`.

#[path = "common/mod.rs"]
mod common;
#[path = "../../churnfs-object/tests/halfway_common/mod.rs"]
mod halfway;
#[path = "common/nodes.rs"]
mod nodes;

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::cluster::{placeholder_fs, AgentEvent, ClusterAgent, ClusterConfig};
use churnfs_nfs::nfs4;
use churnfs_nfs::server::{Shared, PARKED};
use churnfs_object::keys::test_id;
use churnfs_object::liveness::{break_session, read_session, Break, SessionState};
use churnfs_object::manifest::LogMark;
use churnfs_object::namespace::NamespaceLog;
use churnfs_object::{
    create_volume, AcceptLoss, Bucket, CreateError, ETag, Fetched, Manifest, ManifestLog,
    MemObjectStore, ObjectMeta, VolumeKeys,
};
use common::{establish_client, NfsClient, Ops, Reply};
use nodes::{config, locations, policy, read_file, rounds, setup, write_file, Node, ROOT};

fn fsid(attrs: &[(u32, Vec<u8>)]) -> Vec<u8> {
    common::attr_raw(attrs, nfs4::FATTR4_FSID).to_vec()
}

/// The server's exit hook is set before the node has a volume; it must hold
/// for the volume the node acquires later.
#[test]
fn half_applied_hook_survives_the_takeover() {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _sink) =
        create_volume(Arc::clone(&bucket), ROOT, test_id("va"), "mkfs", 4096).unwrap();
    let snapshot = halfway::prepare(&mut fs);
    drop(fs);
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", test_id("va")).unwrap();
    let n1 = Node::start(&bucket, "n1");
    let failed = Arc::new(Mutex::new(Vec::new()));
    let f = Arc::clone(&failed);
    n1.shared.set_on_half_applied(Arc::new(move |e: &str| {
        f.lock().unwrap().push(e.to_string())
    }));
    rounds(&[&n1], "va placed", || n1.agent.owned_volume().is_some());

    let slot = n1.shared.slot();
    let mut fs = slot.fs.write().unwrap();
    halfway::fail(&mut fs, snapshot);
    drop(fs);
    assert_eq!(failed.lock().unwrap().len(), 1);
    n1.stop();
}

/// As if the last owner had a log that may hold more.
fn mark(log: &ManifestLog) -> Manifest {
    let head = log.head(0).unwrap().unwrap();
    let mut marked = head.next();
    marked.log = Some(LogMark {
        log: [7; 16],
        epoch: head.epoch,
        seq: 1,
        change: head.change_counter,
        time: 1_700_000_000,
    });
    log.commit(&head, &marked).unwrap();
    marked
}

/// What the admin port of a node says.
fn admin(node: &Node, path: &str) -> String {
    use std::io::{Read, Write};
    let (addr, stop) = (common::free_port(), AtomicBool::new(false));
    let addr = format!("127.0.0.1:{addr}");
    let mut text = String::new();
    std::thread::scope(|s| {
        s.spawn(|| churnfs_nfs::server::serve_metrics_until(&addr, &node.shared, &stop));
        let end = Instant::now() + Duration::from_secs(60);
        let mut conn = loop {
            match std::net::TcpStream::connect(&addr) {
                Ok(conn) => break conn,
                Err(e) => assert!(Instant::now() < end, "{e}"),
            }
        };
        write!(conn, "GET {path} HTTP/1.1\r\n\r\n").unwrap();
        conn.read_to_string(&mut text).unwrap();
        stop.store(true, SeqCst);
    });
    text
}

/// This node has confirmed changes of the volume that are only in its log, and it
/// was started without that. It says so once and leaves the volume to another one.
/// The operator can find all of it, here and on the other node.
#[test]
fn a_node_says_once_that_its_log_is_away() {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    drop(create_volume(Arc::clone(&bucket), ROOT, test_id("va"), "n1", 4096).unwrap());
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", test_id("va")).unwrap();
    let keys = VolumeKeys::new(ROOT, test_id("va")).unwrap();
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    let marked = mark(&log);

    let n1 = Node::start(&bucket, "n1");
    let mut said = Vec::new();
    let mut until = None;
    // It tries again after one interval, two, four and so on.
    while until.is_none_or(|t| Instant::now() < t) {
        if let Err(e) = n1.agent.round() {
            said.push(e.to_string());
            until.get_or_insert(Instant::now() + policy().interval * 20);
        }
        std::thread::sleep(policy().interval / 4);
    }
    assert!(said[0].contains("mount or repair the disk"), "{said:?}");
    assert_eq!(said.len(), 1, "{said:?}");
    assert_eq!(log.head(0).unwrap().unwrap(), marked, "taken all the same");
    let text = admin(&n1, "/status");
    let refused = format!(
        "\nrefused {}: this process was started without a log\n",
        test_id("va")
    );
    assert!(text.contains(&refused), "{text}");
    let text = admin(&n1, "/metrics");
    assert!(
        text.contains("\nchurnfs_log_replays_refused_total 1\n")
            && text.contains("\nchurnfs_volume_losses_total 0\n"),
        "{text}"
    );

    // The loss is open until the grace period is over.
    let grace = Duration::from_secs(3600);
    let n2 = Node::start_as(
        ClusterConfig {
            grace,
            ..config(&bucket, "n2")
        },
        |_| {},
    );
    n1.agent
        .request_move(&test_id("va").to_string(), "n2")
        .unwrap();
    rounds(&[&n1, &n2], "va on n2", || {
        n2.agent.owned_volume().is_some()
    });
    let loss = log.head(0).unwrap().unwrap().loss.unwrap();
    assert_eq!((loss.open, &*loss.node), (true, "n1"));
    let text = admin(&n2, "/metrics");
    assert!(text.contains("\nchurnfs_volume_losses_total 1\n"), "{text}");
    let text = admin(&n2, "/status");
    let kept = "kept \"2023-11-14 22:13:20 UTC\", node n1, open 1\n";
    let loss = format!("\nloss {}: at \"", test_id("va"));
    assert!(text.contains(&loss) && text.contains(kept), "{text}");
    n1.stop();
    n2.stop();
}

/// The operator gives the log up, and says for which volume: by its junction.
#[test]
fn a_node_gives_up_what_it_is_told_to() {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    drop(create_volume(Arc::clone(&bucket), ROOT, test_id("va"), "n1", 4096).unwrap());
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", test_id("va")).unwrap();
    let keys = VolumeKeys::new(ROOT, test_id("va")).unwrap();
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    let marked = mark(&log);
    let start = |vol: &str| {
        let accept = AcceptLoss {
            all: false,
            volumes: vec![vol.into()],
        };
        Node::accepting(config(&bucket, "n1"), accept)
    };
    let end = Instant::now() + Duration::from_secs(60);
    let n1 = start("b");
    let said = loop {
        match n1.agent.round() {
            Err(e) => break e.to_string(),
            Ok(()) => assert!(Instant::now() < end),
        }
    };
    assert!(said.contains("start with --accept-log-loss"), "{said}");
    assert_eq!(log.head(0).unwrap().unwrap(), marked);
    n1.stop();

    let n1 = start("a");
    rounds(&[&n1], "va on n1", || n1.agent.owned_volume().is_some());
    assert!(log.head(0).unwrap().unwrap().loss.is_some());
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
    assert_eq!(n1.agent.owned_volume(), Some(test_id("va")));
    assert_eq!(n2.agent.owned_volume(), Some(test_id("vb")));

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
    let held_change = holder.changes[0];
    // An error of the namespace comes before that of the OPEN, and the step
    // may count or not.
    for (name, refused, next) in [(b"x0", 2, 2), (b"x1", 2, 3)] {
        let open = |o: &mut Ops, n| {
            let create = (nfs4::OPEN4_CREATE, nfs4::UNCHECKED4);
            o.open_step(n, held_client, name, 3, create.0, create.1, &[], 0, name);
        };
        let mut ops = Ops::new();
        ops.putfh(&ua, ROOT_INO);
        open(&mut ops, 1);
        let Reply::Open { stateid } = holder.check_ok(b"open", ops)[1] else {
            panic!("no open");
        };
        for (volume, want) in [(Some(ub), nfs4::NFS4ERR_MOVED), (None, nfs4::NFS4ERR_ISDIR)] {
            let mut ops = Ops::new();
            match volume {
                Some(uuid) => ops.putfh(&uuid, ROOT_INO),
                None => ops.putrootfh(),
            }
            open(&mut ops, refused);
            assert_eq!(holder.call(b"refused", ops).0, want);
        }
        let mut ops = Ops::new();
        ops.putfh(&ua, ROOT_INO);
        ops.close(next, &stateid);
        holder.check_ok(b"close", ops);
    }
    drop(holder);
    // It is registered at the third node too, under the same name.
    let mut holder = NfsClient::connect(&n3.addr);
    let own_client = establish_client(&mut holder, b"holder");
    assert_ne!(own_client, held_client);
    drop(holder);
    let moved = Instant::now();
    n1.agent
        .request_move(&test_id("va").to_string(), "n3")
        .unwrap();
    rounds(&[&n1, &n2, &n3], "va moved to n3", || {
        n1.released() && n3.agent.owned_volume() == Some(test_id("va"))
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
    // The reply to the last OPEN was lost in the move.
    let mut ops = Ops::new();
    ops.putfh(&ua, ROOT_INO);
    let create = (nfs4::OPEN4_CREATE, nfs4::UNCHECKED4);
    let mode = [(nfs4::FATTR4_MODE, common::av_u32(0o644))];
    let owner = b"held-owner";
    ops.open_step(
        1,
        held_client,
        owner,
        3,
        create.0,
        create.1,
        &mode,
        0,
        b"held",
    );
    let Reply::Open { stateid } = holder.check_ok(b"repeated open", ops)[1] else {
        panic!("no open");
    };
    assert_eq!((stateid, holder.changes[0]), (held_sid, held_change));
    let mut ops = Ops::new();
    ops.putfh(&ua, held_ino);
    ops.close(2, &held_sid);
    holder.check_ok(b"close moved open", ops);
    drop(holder);
    assert!(
        n3.noted("state records, no grace period"),
        "n3 took the state over"
    );
    // n2 now refers a to n3. It may remember n1 for a moment.
    let mut c = NfsClient::connect(&n2.addr);
    rounds(&[], "n2 names n3", || {
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.lookup(b"a");
        ops.getattr(&[nfs4::FATTR4_FS_LOCATIONS]);
        match &c.check_ok(b"moved", ops)[2] {
            Reply::Attrs(a) => locations(a)[0].0 == "addr-n3",
            r => panic!("{r:?}"),
        }
    });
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
    let (va_node, vb_node) = if m3.agent.owned_volume() == Some(test_id("va")) {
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

/// A planned move takes the locks along: two ranges, and a file whose lock has
/// no range any more. Their owner goes on with its state IDs and numbers, and
/// repeats a LOCK whose reply was lost in the move.
#[test]
fn locks_move_with_their_volume() {
    let (bucket, ua, _) = setup();
    let (n1, n2) = (Node::start(&bucket, "n1"), Node::start(&bucket, "n2"));
    rounds(&[&n1, &n2], "both volumes placed", || {
        n1.agent.owned_volume().is_some() && n2.agent.owned_volume().is_some()
    });
    assert_eq!(n1.agent.owned_volume(), Some(test_id("va")));
    let n3 = Node::start(&bucket, "n3");
    n3.agent.round().unwrap();

    type Sid = [u8; 16];
    let lock = |c: &mut NfsClient, ino, op: &dyn Fn(&mut Ops)| -> Result<Sid, u32> {
        let mut ops = Ops::new();
        ops.putfh(&ua, ino);
        op(&mut ops);
        match c.call(b"lock", ops) {
            (_, res) => match res.last().unwrap() {
                Reply::Lock { stateid } => Ok(*stateid),
                r => Err(r.status()),
            },
        }
    };
    let open = |c: &mut NfsClient, n, id, name: &[u8]| {
        let mut ops = Ops::new();
        ops.putfh(&ua, ROOT_INO);
        ops.open_step(n, id, b"o", 3, nfs4::OPEN4_NOCREATE, 0, &[], 0, name);
        ops.getfh();
        match &c.check_ok(b"open", ops)[1..] {
            [Reply::Open { stateid }, Reply::Fh(fh)] => (*stateid, fh.inode),
            r => panic!("{r:?}"),
        }
    };
    let next = |sid: &Sid| {
        let mut sid = *sid;
        sid[3] += 1;
        sid
    };
    const W: u32 = nfs4::WRITE_LT;
    write_file(&n1.addr, &ua, b"f", b"data");
    write_file(&n1.addr, &ua, b"g", b"data");
    let mut c = NfsClient::connect(&n1.addr);
    let id = establish_client(&mut c, b"c");
    let (f, in_f) = open(&mut c, 1, id, b"f");
    let (g, in_g) = open(&mut c, 2, id, b"g");
    let one = lock(&mut c, in_f, &|o| o.lock_new(3, id, W, 0, 10, &f, b"lf")).unwrap();
    let two = lock(&mut c, in_f, &|o| o.lock_owned(1, W, 20, 10, &one, false)).unwrap();
    let idle = lock(&mut c, in_g, &|o| o.lock_new(4, id, W, 0, 10, &g, b"lg")).unwrap();
    let idle = lock(&mut c, in_g, &|o| o.locku(W, 1, &idle, 0, u64::MAX)).unwrap();
    drop(c);

    n1.agent
        .request_move(&test_id("va").to_string(), "n3")
        .unwrap();
    rounds(&[&n1, &n2, &n3], "va moved to n3", || {
        n1.released() && n3.agent.owned_volume() == Some(test_id("va"))
    });
    assert!(n3.noted("state records, no grace period"));
    let mut c = NfsClient::connect(&n3.addr);
    // The client has not heard of `two`.
    let again = lock(&mut c, in_f, &|o| o.lock_owned(1, W, 20, 10, &one, false));
    assert_eq!(again, Ok(next(&two)));
    let less = lock(&mut c, in_f, &|o| o.locku(W, 2, &next(&two), 25, 5)).unwrap();
    assert_eq!(less, next(&next(&two)));
    let used = lock(&mut c, in_g, &|o| o.lock_owned(2, W, 5, 5, &idle, false));
    assert_eq!(used, Ok(next(&idle)));

    let other = establish_client(&mut c, b"other");
    let (f2, _) = open(&mut c, 1, other, b"f");
    let (g2, _) = open(&mut c, 2, other, b"g");
    let mut n = 2;
    for (file, sid, at, free) in [
        (in_f, &f2, 9, false),
        (in_f, &f2, 24, false),
        (in_f, &f2, 25, true),
        (in_g, &g2, 4, true),
        (in_g, &g2, 5, false),
    ] {
        n += 1;
        let got = lock(&mut c, file, &|o| {
            o.lock_new(n, other, W, at, 1, sid, &file.to_be_bytes())
        });
        let want = if free {
            None
        } else {
            Some(nfs4::NFS4ERR_DENIED)
        };
        assert_eq!(got.err(), want, "{at}");
    }
    drop(c);
    for n in [n1, n2, n3] {
        n.stop();
    }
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
    let net = Arc::new(churnfs_object::FaultBucket::new(Arc::clone(&bucket)));
    let n1 = start(&(Arc::clone(&net) as Arc<dyn Bucket>), "n1");
    rounds(&[&n1], "va placed", || n1.agent.owned_volume().is_some());
    assert_eq!(n1.agent.owned_volume(), Some(test_id("va")));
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
        n2.agent.owned_volume() == Some(test_id("va"))
    });
    assert!(!n2.noted("no grace period"));
    let mut c = NfsClient::connect(&n2.addr);
    let here = establish_client(&mut c, b"d");
    assert_ne!(here, old);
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
    // STALE_STATEID says that the server started again. Node n2 did not, for a
    // client that is known there: EXPIRED, and its other files go on.
    assert_eq!(status(&mut c, &|o| o.close(2, &stateid)), 10011);
    let mut ops = Ops::new();
    ops.putfh(&ua, ino);
    ops.open_reclaim(here, b"o", 1);
    let Reply::Open { stateid: of_here } = c.check_ok(b"open", ops)[1] else {
        panic!("no open");
    };
    // Who registered on another connection is not known on this one, until it
    // names something it has here.
    drop(c);
    let mut c = NfsClient::connect(&n2.addr);
    assert_eq!(status(&mut c, &|o| o.close(2, &stateid)), 10023);
    assert_eq!(status(&mut c, &|o| o.read_as(&of_here, 0, 1)), 0);
    assert_eq!(status(&mut c, &|o| o.close(2, &stateid)), 10011);
    drop(c);
    let mut c = NfsClient::connect(&n2.addr);
    assert_eq!(status(&mut c, &|o| o.close(2, &stateid)), 10023);
    let new = establish_client(&mut c, b"c");
    assert_eq!(
        status(&mut c, &|o| o.open_reclaim(new, b"o", 3)),
        nfs4::NFS4_OK
    );
    for n in [n1, n2, other] {
        n.stop();
    }
}

/// A move between nodes of two versions, which write the state of clients
/// differently: the new owner says so, and the clients reclaim.
#[test]
fn clients_reclaim_after_a_move_from_another_version() {
    let (bucket, ua, _) = setup();
    let start = |name| {
        let grace = Duration::from_secs(60);
        let config = ClusterConfig {
            grace,
            ..config(&bucket, name)
        };
        Node::start_as(config, |_| {})
    };
    let (n1, n2) = (start("n1"), start("n2"));
    rounds(&[&n1, &n2], "both volumes placed", || {
        n1.agent.owned_volume().is_some() && n2.agent.owned_volume().is_some()
    });
    assert_eq!(n1.agent.owned_volume(), Some(test_id("va")));
    n1.shared.exit_grace_period();
    let mut c = NfsClient::connect(&n1.addr);
    let old = establish_client(&mut c, b"c");
    let ino = common::create_file(&mut c, &ua, old, ROOT_INO, b"f", 0o644);
    drop(c);
    let n3 = start("n3");
    n3.agent.round().unwrap();
    for unknown in ["va", &test_id("vx").to_string()] {
        let e = n1.agent.request_move(unknown, "n3").unwrap_err();
        assert_eq!(e, format!("no volume {unknown} in the namespace"));
    }
    n1.agent.request_move("a", "n3").unwrap();
    rounds(&[&n1], "va released", || n1.released());

    let dir = format!("{ROOT}/vol/{}/state", test_id("va"));
    let states = bucket.list_after(&dir, None).unwrap();
    assert_eq!(states.len(), 1, "{states:?}");
    let key = format!("{dir}/{}", states[0].rsplit('/').next().unwrap());
    assert!(bucket.get(&key).unwrap().unwrap().starts_with(b"CWST\x07"));
    // No records, as version 1 has it.
    bucket.put(&key, b"CWST\0\0\0\0".to_vec()).unwrap();

    rounds(&[&n3], "va moved to n3", || {
        n3.agent.owned_volume() == Some(test_id("va"))
    });
    assert!(n3.noted("open state of version 1, this build reads 7); clients reclaim"));
    assert!(!n3.noted("no grace period"));
    let mut c = NfsClient::connect(&n3.addr);
    let new = establish_client(&mut c, b"c");
    assert_ne!(new, old);
    let mut ops = Ops::new();
    ops.putfh(&ua, ino);
    ops.open_reclaim(new, b"owner", 3);
    c.check_ok(b"reclaim", ops);
    for n in [n1, n2, n3] {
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
        // Somebody took it for dead.
        let (name, session) = (&n.name, n.agent.lease().session());
        loop {
            let found = read_session(bucket.as_ref(), ROOT, name, session).unwrap();
            let (object, version) = found.unwrap();
            let watched = (object.as_ref(), &version);
            let by = ("n9", 1);
            let done = break_session(bucket.as_ref(), ROOT, name, session, watched, by);
            if done.unwrap() == Break::Ended(SessionState::Broken) {
                break;
            }
        }
        rounds(&[n], "to notice", || n.replaced() > 0);
        n.agent.round().unwrap();
        assert_eq!((n.replaced(), n.fenced()), (1, false), "{}", n.name);
        assert!(n.agent.lease().is_replaced());
        assert!(n.shared.slots.is_empty(), "{} serves", n.name);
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
    // MOVED needs a node that has vb.
    let n2 = Node::start(&bucket, "n2");
    rounds(&[&n1, &n2], "vb placed", || {
        n2.agent.owned_volume().is_some()
    });
    // One more round: the node knows both junctions.
    n1.agent.round().unwrap();
    assert_eq!(n1.agent.owned_volume(), Some(test_id("va")));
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
    n2.stop();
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
    assert_eq!(n1.agent.owned_volume(), Some(test_id("va")));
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
    let (fs, _sink) =
        create_volume(Arc::clone(&bucket), ROOT, test_id("va"), "mkfs", 4096).unwrap();
    let uuid = fs.uuid();
    drop(fs);
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", test_id("va")).unwrap();
    let n1 = Node::start(&bucket, "n1");
    // The test plays the background sync thread; stop that one.
    n1.shared.set_txg_interval_ms(PARKED);
    std::thread::sleep(Duration::from_millis(300));
    rounds(&[&n1], "va placed", || n1.agent.owned_volume().is_some());
    let n2 = Node::start(&bucket, "n2");
    n2.agent.round().unwrap();
    n1.agent.request_move("a", "n2").unwrap();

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
    assert!(
        n1.noted(&format!("hand off {} to n2", test_id("va"))),
        "no move was tried"
    );
    assert!(!n1.released());
    assert_eq!(read_file(&n1.addr, &uuid, b"early"), b"early");

    store.heal_creates();
    rounds(&[&n1, &n2], "va moved to n2", || {
        n1.released() && n2.agent.owned_volume() == Some(test_id("va"))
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
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.check(key)?;
        let lose = key.starts_with(&self.dir)
            && churnfs_object::Manifest::decode(&data).is_ok_and(|m| m.successor.is_some())
            && self.armed.swap(false, SeqCst);
        let tag = self.inner.put_create_etag(key, data)?;
        if lose {
            *self.lost.lock().unwrap() = Some(key.to_string());
            return Err(std::io::Error::other("reply lost").into());
        }
        Ok(tag)
    }
    fn get(&self, key: &str) -> std::io::Result<Option<Vec<u8>>> {
        self.check(key)?;
        self.inner.get(key)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> std::io::Result<Fetched> {
        self.check(key)?;
        self.inner.get_if_changed(key, known)
    }
    fn head(&self, key: &str) -> std::io::Result<Option<ObjectMeta>> {
        self.check(key)?;
        self.inner.head(key)
    }
    churnfs_object::pass_on!(
        inner: get_range list_after delete list_meta put_etag put_if_match
    );
}

/// The outcome of a move's last commit is unknown: the old owner does not
/// serve again, and once it learns the outcome it is released, not fenced.
/// Either the background sync or the agent's next round finds out.
fn move_with_an_unknown_outcome(background: bool) {
    let keys = VolumeKeys::new(ROOT, test_id("va")).unwrap();
    let store = Arc::new(LostHandoff {
        inner: MemObjectStore::new(),
        dir: keys.manifest_dir(),
        armed: AtomicBool::new(false),
        lost: Mutex::new(None),
    });
    let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
    let (fs, _sink) =
        create_volume(Arc::clone(&bucket), ROOT, test_id("va"), "mkfs", 4096).unwrap();
    let uuid = fs.uuid();
    drop(fs);
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", test_id("va")).unwrap();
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

    n1.agent.request_move("a", "n2").unwrap();
    store.armed.store(true, SeqCst);
    // The round also reads the manifest that cannot be read now.
    let _ = n1.agent.round();
    assert!(
        n1.noted(&format!("hand off {} to n2", test_id("va"))),
        "no move was tried"
    );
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
        n1.released() && n2.agent.owned_volume() == Some(test_id("va"))
    });
    assert!(n1
        .saw(|e| matches!(e, AgentEvent::Released { volume, to } if *volume == test_id("va") && to == "n2")));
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

/// One node that serves both volumes of [`setup`].
fn both_on_one_node() -> (Arc<dyn Bucket>, Node, [[u8; 16]; 2]) {
    let (bucket, va, vb) = setup();
    let n1 = Node::start_with(&bucket, "n1", |s| s.set_max_volumes(2));
    rounds(&[&n1], "both placed", || n1.shared.slots.len() == 2);
    (bucket, n1, [va, vb])
}

/// A file of `uuid` that the client has open, with its first bytes.
fn open_file(c: &mut NfsClient, client: u64, uuid: &[u8; 16], data: &[u8]) -> (u64, [u8; 16]) {
    let mut ops = Ops::new();
    ops.putfh(uuid, ROOT_INO);
    ops.open_create(client, uuid, 3, b"f", 0o644);
    ops.getfh();
    let res = c.check_ok(b"open", ops);
    let [_, Reply::Open { stateid }, Reply::Fh(fh)] = &res[..] else {
        panic!("{res:?}")
    };
    let (ino, id) = (fh.inode, *stateid);
    assert_eq!(write_as(c, uuid, ino, &id, data), nfs4::NFS4_OK);
    (ino, id)
}

fn write_as(c: &mut NfsClient, uuid: &[u8; 16], ino: u64, id: &[u8; 16], data: &[u8]) -> u32 {
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.write_as(id, 0, nfs4::FILE_SYNC4, data);
    c.call(b"write", ops).0
}

/// Two volumes of one node have files with the same number, and a client has both
/// open. It gets the data of each, and no lock in one for its open of the other.
/// When one is lost, the other one goes on.
#[test]
fn two_volumes_of_a_node_are_apart() {
    let (bucket, n1, [va, vb]) = both_on_one_node();
    let mut c = NfsClient::connect(&n1.addr);
    let client = establish_client(&mut c, b"c");
    let (ino, in_a) = open_file(&mut c, client, &va, b"of a");
    let (same, in_b) = open_file(&mut c, client, &vb, b"of b");
    assert_eq!(ino, same);
    assert_eq!(c.read_all(&va, ino, 4), b"of a");
    assert_eq!(c.read_all(&vb, ino, 4), b"of b");

    // (READ, WRITE and CLOSE do not compare the file of the state ID.)
    let mut lock = |uuid, id, seqid| {
        let mut ops = Ops::new();
        ops.putfh(uuid, ino);
        ops.lock_new(seqid, client, nfs4::WRITE_LT, 0, 10, id, b"l");
        c.call(b"lock", ops).0
    };
    assert_eq!(lock(&vb, &in_a, 2), nfs4::NFS4ERR_BAD_STATEID);
    assert_eq!(lock(&va, &in_b, 2), nfs4::NFS4ERR_BAD_STATEID);

    // Somebody else opens the first one, and the node learns it from a commit.
    churnfs_object::open_volume(bucket, ROOT, test_id("va"), "tool").unwrap();
    let slot = n1.shared.slots.get(&va).unwrap();
    {
        let mut fs = slot.fs.write().unwrap();
        fs.create(ROOT_INO, b"late", 0o644, 0, 0).unwrap();
        assert!(fs.commit().is_err());
    }
    let read = |c: &mut NfsClient, uuid| {
        let mut ops = Ops::new();
        ops.putfh(uuid, ino);
        ops.read(0, 4);
        c.call(b"read", ops).0
    };
    assert_eq!(read(&mut c, &va), nfs4::NFS4ERR_DELAY);
    assert_eq!(write_as(&mut c, &vb, ino, &in_b, b"or b"), nfs4::NFS4_OK);
    assert_eq!(c.read_all(&vb, ino, 4), b"or b");
    n1.agent.round().unwrap();
    assert!(n1.fenced() && n1.agent.is_done());
    assert_eq!(read(&mut c, &va), nfs4::NFS4ERR_DELAY);
    assert_eq!(write_as(&mut c, &vb, ino, &in_b, b"on b"), nfs4::NFS4_OK);
    n1.stop();
}

/// Names do not go from one volume to another, also if both are served here.
#[test]
fn rename_and_link_stay_in_a_volume() {
    let (_bucket, n1, [va, vb]) = both_on_one_node();
    write_file(&n1.addr, &va, b"f", b"of a");
    let mut c = NfsClient::connect(&n1.addr);
    let ino = c.lookup_fh(&va, ROOT_INO, b"f").unwrap().inode;
    let mut ops = Ops::new();
    ops.putfh(&va, ROOT_INO);
    ops.savefh();
    ops.putfh(&vb, ROOT_INO);
    ops.rename(b"f", b"g");
    assert_eq!(c.call(b"rename", ops).0, nfs4::NFS4ERR_XDEV);
    let mut ops = Ops::new();
    ops.putfh(&va, ino);
    ops.savefh();
    ops.putfh(&vb, ROOT_INO);
    ops.link(b"g");
    assert_eq!(c.call(b"link", ops).0, nfs4::NFS4ERR_XDEV);
    assert_eq!(c.read_all(&va, ino, 4), b"of a");
    let gone = c.lookup_fh(&vb, ROOT_INO, b"g");
    assert_eq!(gone.err(), Some(nfs4::NFS4ERR_NOENT));
    n1.stop();
}
