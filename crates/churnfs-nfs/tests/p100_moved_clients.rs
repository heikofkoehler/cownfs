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

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{self, NFS4ERR_MOVED, NFS4ERR_STALE_CLIENTID, NFS4_OK};
use churnfs_object::namespace::NamespaceLog;
use churnfs_object::{create_volume, Bucket, MemObjectStore};
use common::{establish_client, NfsClient, Ops, Reply};
use nodes::{locations, rounds, Node, ROOT};

/// A bucket with one volume, `va` at the junction `a`, and its uuid.
fn one_volume() -> (Arc<dyn Bucket>, [u8; 16]) {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, _sink) = create_volume(Arc::clone(&bucket), ROOT, "va", "mkfs", 4096).unwrap();
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", "va").unwrap();
    (bucket, fs.uuid())
}

fn owns(n: &Node) -> bool {
    n.agent.owned_volume().as_deref() == Some("va")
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

/// The question of a client that got MOVED for a handle of `uuid`: the address
/// it is sent to, or the error. With `renew`, as Linux asks it.
fn place(c: &mut NfsClient, uuid: &[u8; 16], renew: Option<u64>) -> Result<String, u32> {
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
        Reply::Attrs(a) => Ok(locations(a)[0].0.clone()),
        r => panic!("{r:?}"),
    }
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
    n1.agent.request_move("va", "n2").unwrap();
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
