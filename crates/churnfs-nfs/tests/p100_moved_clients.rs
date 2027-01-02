//! What a client hears that follows a volume to another node, and what a
//! volume does whose owner comes back (4.23). The Linux client takes some
//! answers for the end: its mount then gives I/O errors for good, or hangs,
//! though everything is well again. Each test holds a request that the kernel
//! sent, or a state the cluster was in, when that happened.
//!
//! In-process nodes on one memory store; the test drives their rounds.

#[path = "common/mod.rs"]
mod common;
#[path = "common/nodes.rs"]
mod nodes;

use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::cluster::ClusterConfig;
use churnfs_nfs::nfs4::{
    self, NFS4ERR_DELAY, NFS4ERR_LEASE_MOVED, NFS4ERR_MOVED, NFS4ERR_NOENT, NFS4ERR_STALE_CLIENTID,
    NFS4_OK,
};
use churnfs_object::keys::test_id;
use churnfs_object::namespace::{ControlLog, NamespaceLog};
use churnfs_object::{
    create_volume, Bucket, BucketOp, ClusterKeys, Fault, FaultBucket, MemObjectStore,
};
use common::{attr_raw, attr_u64, establish_client, NfsClient, Ops, Reply};
use nodes::{config, locations, rounds, Node, ROOT};

/// A bucket with one volume, `va` at the junction `a`, and its uuid.
fn one_volume() -> (Arc<dyn Bucket>, [u8; 16]) {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, _sink) =
        create_volume(Arc::clone(&bucket), ROOT, test_id("va"), "mkfs", 4096).unwrap();
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", test_id("va")).unwrap();
    (bucket, fs.uuid())
}

fn owns(n: &Node) -> bool {
    n.agent.owned_volume() == Some(test_id("va"))
}

/// n1 serves va, n2 is a spare.
fn two_nodes(bucket: &Arc<dyn Bucket>) -> (Node, Node) {
    let n1 = Node::start(bucket, "n1");
    rounds(&[&n1], "va placed", || owns(&n1));
    let n2 = Node::start(bucket, "n2");
    n2.agent.round().unwrap();
    n1.agent.round().unwrap();
    (n1, n2)
}

fn status(c: &mut NfsClient, ask: impl FnOnce(&mut Ops)) -> u32 {
    let mut ops = Ops::new();
    ask(&mut ops);
    c.call(b"status", ops).0
}

/// The question of a client that got MOVED for a handle of `uuid`: the addresses
/// it is sent to with the path there, or the error. With `renew`, as Linux asks
/// it.
fn places(
    c: &mut NfsClient,
    uuid: &[u8; 16],
    renew: Option<u64>,
) -> Result<Vec<(String, String)>, u32> {
    let mut ops = Ops::new();
    ops.putfh(uuid, ROOT_INO);
    ops.getattr(&[nfs4::FATTR4_FSID, nfs4::FATTR4_FS_LOCATIONS]);
    if let Some(id) = renew {
        ops.renew(id);
    }
    let (status, res) = c.call(b"place", ops);
    if status != NFS4_OK {
        return Err(status);
    }
    match &res[1] {
        Reply::Attrs(a) => Ok(locations(a)),
        r => panic!("{r:?}"),
    }
}

/// The first of them.
fn place(c: &mut NfsClient, uuid: &[u8; 16], renew: Option<u64>) -> Result<String, u32> {
    places(c, uuid, renew).map(|p| p[0].0.clone())
}

/// What a client with a handle of `uuid` gets for any other request.
fn by_handle(c: &mut NfsClient, uuid: &[u8; 16]) -> u32 {
    status(c, |o| {
        o.putfh(uuid, ROOT_INO);
        o.getattr(&[nfs4::FATTR4_TYPE]);
    })
}

/// The same for one that looks the junction up.
fn by_name(c: &mut NfsClient) -> u32 {
    status(c, |o| {
        o.putrootfh();
        o.lookup(b"a");
        o.getattr(&[nfs4::FATTR4_FS_LOCATIONS]);
    })
}

fn at(node: &str) -> Result<String, u32> {
    Ok(format!("addr-{node}"))
}

/// Linux renews its lease in the request for the new place, and takes an error
/// there for the end of the move. The old owner is another process by then.
#[test]
fn the_question_for_a_new_place_is_answered_at_once() {
    let (bucket, va) = one_volume();
    let (n1, n2) = two_nodes(&bucket);
    let mut c = NfsClient::connect(&n1.addr);
    let id = establish_client(&mut c, b"c");
    drop(c);
    n1.agent.request_move("a", "n2").unwrap();
    rounds(&[&n1, &n2], "va moved", || owns(&n2));
    n1.stop();
    let n1 = Node::start(&bucket, "n1");
    n1.agent.round().unwrap();

    let mut c = NfsClient::connect(&n1.addr);
    let moved = status(&mut c, |o| {
        o.putfh(&va, ROOT_INO);
        o.getfh();
    });
    assert_eq!(moved, NFS4ERR_MOVED);
    assert_eq!(place(&mut c, &va, Some(id)), at("n2"));
    // Any other RENEW says that n1 does not know the client.
    let without = status(&mut c, |o| {
        o.putfh(&va, ROOT_INO);
        o.getattr(&[nfs4::FATTR4_FSID]);
        o.renew(id);
    });
    assert_eq!(without, NFS4ERR_STALE_CLIENTID);
    let root = status(&mut c, |o| {
        o.putrootfh();
        o.renew(id);
    });
    assert_eq!(root, NFS4ERR_STALE_CLIENTID);
    drop(c);
    n1.stop();
    n2.stop();
}

/// A request that was on its way when the client moved gets MOVED from the old
/// owner. Linux handles that as if the new one had said it, and asks there for
/// the place. It needs one, other than the address that it uses already.
#[test]
fn a_client_that_has_come_gets_a_second_address() {
    let (bucket, va) = one_volume();
    let (n1, n2) = two_nodes(&bucket);
    n1.agent.request_move("a", "n2").unwrap();
    rounds(&[&n1, &n2], "va moved", || owns(&n2));
    let mut c = NfsClient::connect(&n2.addr);
    let here = |ip: &str| (ip.to_string(), "/a".to_string());
    let both = Ok(vec![here("127.0.0.1"), here("::ffff:127.0.0.1")]);
    let unknown = 1 << 40;
    assert_eq!(places(&mut c, &va, Some(unknown)), both);
    // No other RENEW says that the client is known.
    let status = status(&mut c, |o| {
        o.putfh(&va, ROOT_INO);
        o.getattr(&[nfs4::FATTR4_FSID]);
        o.renew(unknown);
    });
    assert_eq!(status, NFS4ERR_STALE_CLIENTID);
    drop(c);
    n1.stop();
    n2.stop();
}

/// The kernel of Linux can crash if it gets MOVED for a LOOKUP in a volume that
/// it moves at the same time: it takes that for a referral.
#[test]
fn a_lookup_in_a_volume_that_moved_is_no_referral() {
    let (bucket, va) = one_volume();
    let (n1, n2) = two_nodes(&bucket);
    let mut c = NfsClient::connect(&n2.addr);
    let lookup = |c: &mut NfsClient| {
        status(c, |o| {
            o.putfh(&va, ROOT_INO);
            o.lookup(b"x");
            o.getfh();
        })
    };
    assert_eq!(lookup(&mut c), NFS4ERR_LEASE_MOVED);
    // So Linux looks at its volumes, and hears of this one here.
    assert_eq!(by_handle(&mut c, &va), NFS4ERR_MOVED);
    assert_eq!(place(&mut c, &va, None), at("n1"));
    // By its name it is a referral.
    assert_eq!(by_name(&mut c), NFS4_OK);
    // It waits as others do while there is nobody to name.
    n1.agent.request_move("a", "n2").unwrap();
    rounds(&[&n1], "va released", || n1.released());
    assert_eq!(lookup(&mut c), NFS4ERR_DELAY);
    rounds(&[&n2], "va taken", || owns(&n2));
    assert_eq!(lookup(&mut c), NFS4ERR_NOENT);
    drop(c);
    n1.stop();
    n2.stop();
}

/// Linux looks a mounted volume up again when the root directory has another change
/// value, and may detach the mount then. So no move and no restart gives another one.
/// The number of the entry of a volume is the same at each node too.
#[test]
fn a_move_or_a_restart_does_not_change_the_root() {
    let (bucket, va) = one_volume();
    let (n1, n2) = two_nodes(&bucket);
    let directory = |n: &Node| {
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.getattr(&[nfs4::FATTR4_CHANGE]);
        ops.lookup(b"a");
        ops.getattr(&[
            nfs4::FATTR4_FSID,
            nfs4::FATTR4_MOUNTED_ON_FILEID,
            nfs4::FATTR4_FS_LOCATIONS,
        ]);
        let (status, res) = NfsClient::connect(&n.addr).call(b"directory", ops);
        assert_eq!(status, NFS4_OK);
        let (Reply::Attrs(root), Reply::Attrs(a)) = (&res[1], &res[3]) else {
            panic!("{res:?}")
        };
        (
            attr_u64(root, nfs4::FATTR4_CHANGE),
            attr_raw(a, nfs4::FATTR4_FSID).to_vec(),
            attr_u64(a, nfs4::FATTR4_MOUNTED_ON_FILEID),
        )
    };
    let served = directory(&n1);
    assert_ne!(served.2, ROOT_INO);
    assert_eq!(directory(&n2), served);
    n1.agent.request_move("a", "n2").unwrap();
    rounds(&[&n1, &n2], "va moved", || owns(&n2));
    assert_eq!(directory(&n2), served);
    // Its own number stays that of a root.
    let mut ops = Ops::new();
    ops.putfh(&va, ROOT_INO);
    ops.getattr(&[nfs4::FATTR4_FILEID]);
    let (_, res) = NfsClient::connect(&n2.addr).call(b"own", ops);
    let Reply::Attrs(a) = &res[1] else {
        panic!("{res:?}")
    };
    assert_eq!(attr_u64(a, nfs4::FATTR4_FILEID), ROOT_INO);
    n1.stop();
    let n1 = Node::start(&bucket, "n1");
    // It has not read the junctions yet, so it has no value.
    let root = |o: &mut Ops| {
        o.putrootfh();
        o.getattr(&[nfs4::FATTR4_CHANGE]);
    };
    let mut c = NfsClient::connect(&n1.addr);
    assert_eq!(status(&mut c, root), NFS4ERR_DELAY);
    drop(c);
    n1.agent.round().unwrap();
    assert_eq!(directory(&n1), served);
    n1.stop();
    n2.stop();
}

/// The old owner sends its clients to the new one, which has not taken the
/// volume yet. If that sends them back, the client hangs: its two state
/// managers wait for each other.
#[test]
fn a_node_that_takes_a_volume_does_not_send_clients_away() {
    let (bucket, va) = one_volume();
    let (n1, n2) = two_nodes(&bucket);
    let mut c = NfsClient::connect(&n2.addr);
    // From here on n2 remembers n1.
    assert_eq!(by_name(&mut c), NFS4_OK);
    assert_eq!(by_handle(&mut c, &va), NFS4ERR_MOVED);
    assert_eq!(place(&mut c, &va, None), at("n1"));
    n1.agent.request_move("a", "n2").unwrap();
    rounds(&[&n1], "va released", || n1.released());

    let mut old = NfsClient::connect(&n1.addr);
    assert_eq!(place(&mut old, &va, None), at("n2"));
    assert_eq!(by_handle(&mut c, &va), NFS4ERR_DELAY);
    assert_eq!(place(&mut c, &va, None), Err(NFS4ERR_DELAY));
    rounds(&[&n2], "va taken", || owns(&n2));
    assert_eq!(by_handle(&mut c, &va), NFS4_OK);
    drop((c, old));
    n1.stop();
    n2.stop();
}

/// A client waits at the node it is sent to, until that one runs again. It
/// does not notice that the volume came back to the first node meanwhile. So
/// it is not sent to a node that is known to be down.
#[test]
fn no_client_is_sent_to_a_node_that_has_stopped() {
    let (bucket, va) = one_volume();
    let n2 = Node::start(&bucket, "n2");
    rounds(&[&n2], "va placed", || owns(&n2));
    let faults = Arc::new(FaultBucket::new(Arc::clone(&bucket)));
    let n1 = Node::start(&(Arc::clone(&faults) as Arc<dyn Bucket>), "n1");
    n2.agent.round().unwrap();
    n1.agent.round().unwrap();
    let mut c = NfsClient::connect(&n1.addr);
    assert_eq!(by_handle(&mut c, &va), NFS4ERR_MOVED);
    assert_eq!(place(&mut c, &va, None), at("n2"));

    let session = n2.agent.lease().session();
    n2.stop();
    // The table of n1 still has n2: it runs no round.
    assert_eq!(by_handle(&mut c, &va), NFS4ERR_DELAY);
    assert_eq!(place(&mut c, &va, None), Err(NFS4ERR_DELAY));
    assert_eq!(by_name(&mut c), NFS4ERR_DELAY);
    // Without an answer the table counts, as for an owner that crashed.
    for n in 1..=100 {
        faults.fail_nth(BucketOp::Get, "session/n2", n, Fault::Before);
    }
    // That nobody is there is remembered for a moment.
    let deadline = Instant::now() + Duration::from_secs(60);
    while by_handle(&mut c, &va) == NFS4ERR_DELAY {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(by_handle(&mut c, &va), NFS4ERR_MOVED);
    assert_eq!(place(&mut c, &va, None), at("n2"));
    // A client that has its answer and asks again gets a new one.
    faults.heal();
    assert_eq!(by_handle(&mut c, &va), NFS4ERR_DELAY);
    // Sessions that ended long ago are deleted.
    let key = ClusterKeys::new(ROOT).unwrap().session("n2", session);
    bucket.delete(&key.unwrap()).unwrap();
    assert_eq!(by_handle(&mut c, &va), NFS4ERR_DELAY);
    // n1 takes the volume, and the client goes on there.
    rounds(&[&n1], "va taken", || owns(&n1));
    assert_eq!(by_handle(&mut c, &va), NFS4_OK);
    drop(c);
    n1.stop();
}

/// A client that only renews its lease learns from the old owner that it has to
/// look for its volumes. If it registered there instead, it would lose its open
/// files: it reclaims them where it registers.
#[test]
fn an_idle_client_is_told_to_look_for_its_volumes() {
    let (bucket, va) = one_volume();
    let (n1, n2) = two_nodes(&bucket);
    let mut c = NfsClient::connect(&n1.addr);
    let id = establish_client(&mut c, b"c");
    // A client without any does not move along.
    let mut open = Ops::new();
    open.putfh(&va, ROOT_INO);
    open.open_create(id, b"o", 1, b"f", 0o644);
    c.check_ok(b"open", open);
    drop(c);
    n1.agent.request_move("a", "n2").unwrap();
    rounds(&[&n1, &n2], "va moved", || owns(&n2));
    n1.stop();
    let n1 = Node::start(&bucket, "n1");
    n1.agent.round().unwrap();
    let renew = |c: &mut NfsClient, id| status(c, |o| o.renew(id));

    let mut c = NfsClient::connect(&n1.addr);
    assert_eq!(renew(&mut c, id), NFS4ERR_LEASE_MOVED);
    // So Linux looks at each of its volumes.
    let present = status(&mut c, |o| {
        o.putfh(&va, ROOT_INO);
        o.getfh();
        o.renew(id);
    });
    assert_eq!(present, NFS4ERR_MOVED);
    assert_eq!(place(&mut c, &va, Some(id)), at("n2"));
    // There may be another volume. When it has asked for none, it hears that
    // it is not known here.
    assert_eq!(renew(&mut c, id), NFS4ERR_LEASE_MOVED);
    // Linux asks again at once before it registers, and for LEASE_MOVED there
    // it would begin from the start every 5 s.
    for _ in 0..3 {
        assert_eq!(renew(&mut c, id), NFS4ERR_STALE_CLIENTID);
    }
    let known = establish_client(&mut c, b"c");
    assert_eq!(renew(&mut c, known), NFS4_OK);

    // That n1 serves a volume which came from another node changes nothing: what
    // clients have there came along.
    n2.agent.request_move("a", "n1").unwrap();
    rounds(&[&n1, &n2], "va back", || owns(&n1));
    let other_start = id ^ (1 << 40);
    assert_eq!(renew(&mut c, other_start), NFS4ERR_LEASE_MOVED);
    assert_eq!(renew(&mut c, other_start), NFS4ERR_STALE_CLIENTID);
    assert_eq!(renew(&mut c, id), NFS4_OK, "moved along");
    drop(c);
    n1.stop();
    n2.stop();
}

/// A node starts again and has its volume again. Its clients have something to
/// reclaim there until the grace period is over, so they are to register at once.
#[test]
fn a_client_registers_where_it_can_reclaim() {
    let (bucket, va) = one_volume();
    let n1 = Node::start(&bucket, "n1");
    rounds(&[&n1], "va placed", || owns(&n1));
    let mut c = NfsClient::connect(&n1.addr);
    let id = establish_client(&mut c, b"c");
    drop(c);
    n1.stop();
    let cfg = ClusterConfig {
        grace: Duration::from_secs(3600),
        ..config(&bucket, "n1")
    };
    let n1 = Node::start_as(cfg, |_| {});
    rounds(&[&n1], "va taken again", || owns(&n1));
    assert!(n1.shared.state.in_grace(&va));
    let renew = |c: &mut NfsClient| status(c, |o| o.renew(id));
    let mut c = NfsClient::connect(&n1.addr);
    for _ in 0..3 {
        assert_eq!(renew(&mut c), NFS4ERR_STALE_CLIENTID);
    }
    n1.shared.exit_grace_period();
    assert_eq!(renew(&mut c), NFS4ERR_LEASE_MOVED);
    assert_eq!(renew(&mut c), NFS4ERR_STALE_CLIENTID);
    drop(c);
    n1.stop();
}

fn decide(bucket: &Arc<dyn Bucket>, to: &[(&str, &str)]) {
    let ctl = ControlLog::new(Arc::clone(bucket), ROOT).unwrap();
    let mut next = ctl.head().unwrap().unwrap();
    next.generation += 1;
    let to = to.iter().map(|(v, n)| (test_id(v), n.to_string()));
    next.assignments = to.collect();
    assert!(ctl.append(&next).unwrap());
}

/// All nodes start at once, and two of them try to take the same volume, one by a
/// decision that came too late. It loses, and gets the volume that is left.
#[test]
fn the_loser_of_a_takeover_gets_another_volume() {
    let (bucket, _, _) = nodes::setup();
    let (va, vb) = (Some(test_id("va")), Some(test_id("vb")));
    let n1 = Node::start(&bucket, "n1");
    rounds(&[&n1], "va placed", || n1.agent.owned_volume() == va);
    n1.stop();
    // n2 has asked for va, and the store does not take its manifest.
    decide(&bucket, &[("va", "n2")]);
    let faults = Arc::new(FaultBucket::new(Arc::clone(&bucket)));
    for n in 1..=1000 {
        faults.fail_nth(BucketOp::PutCreate, "/manifest/", n, Fault::Before);
    }
    let n2 = Node::start(&(faults.clone() as Arc<dyn Bucket>), "n2");
    n2.agent.round().unwrap();
    // n1 has read an earlier decision.
    decide(&bucket, &[("va", "n1")]);
    let n1 = Node::start(&bucket, "n1");
    rounds(&[&n1], "va taken by n1", || n1.agent.owned_volume() == va);
    decide(&bucket, &[("va", "n2"), ("vb", "n1")]);
    faults.heal();
    rounds(&[&n1, &n2], "vb served", || n2.agent.owned_volume() == vb);
    assert_eq!(n1.agent.owned_volume(), va);
    assert!(!n1.released());
    n1.stop();
    n2.stop();
}

/// All nodes start at once. The first one is the controller. It does not see
/// yet that the owner is back, and gives the volume to another node. The owner
/// has taken it meanwhile, and keeps it.
#[test]
fn a_volume_stays_with_an_owner_that_came_back() {
    let (bucket, va) = one_volume();
    let (n1, n2) = two_nodes(&bucket);
    n1.stop();
    n2.stop();
    let n1 = Node::start(&bucket, "n1");
    rounds(&[&n1], "va taken again", || owns(&n1));
    let n2 = Node::start(&bucket, "n2");
    // What the controller decides if it has not seen the new session of n1.
    let ctl = ControlLog::new(Arc::clone(&bucket), ROOT).unwrap();
    let mut late = ctl.head().unwrap().unwrap();
    late.generation += 1;
    late.assignments = [(test_id("va"), "n2".to_string())].into();
    late.controller = "n2".into();
    assert!(ctl.append(&late).unwrap());
    // n1 reads it before anybody corrects it.
    n1.agent.round().unwrap();
    assert!(!n1.released() && owns(&n1));
    // n2 waits for n1, until the controller, which is n2 itself, has corrected
    // it.
    let given_up = format!("volume {}: no longer waiting for it", test_id("va"));
    let node = || {
        let c = ctl.head().unwrap().unwrap();
        c.assignments.get(&test_id("va")).cloned()
    };
    rounds(&[&n2, &n1], "va assigned to n1", || {
        node().as_deref() == Some("n1")
    });
    rounds(&[&n2, &n1], "n2 has given up", || {
        n2.noted(&given_up) || !n2.noted("waiting for its session to end")
    });
    assert!(!n1.released() && owns(&n1) && !owns(&n2));
    let mut c = NfsClient::connect(&n1.addr);
    assert_eq!(by_handle(&mut c, &va), NFS4_OK);

    drop(c);

    // An operator can still move it. The mark of the move goes with the session
    // of the old owner.
    n1.agent.request_move("a", "n2").unwrap();
    rounds(&[&n1, &n2], "va moved", || n1.released() && owns(&n2));
    n1.stop();
    rounds(&[&n2], "the move has ended", || {
        ctl.head().unwrap().unwrap().moving.is_empty()
    });
    n2.stop();
}
