//! P95: crashes in a cluster with several volumes, in one process on a store
//! in memory (item 5.17).
//!
//! In each test clients write into all volumes before, during and after the
//! crash. At the end everything that was confirmed to them is compared with
//! what the new owners answer, and with what is in the store after all nodes
//! have died. Each test also proves that what it is about did happen, and that
//! the volumes it is not about went on meanwhile. Nothing is asserted about how
//! long anything takes. The cluster is in common/nodes.rs. Its nodes have no
//! log: what is confirmed must survive at the level `s3`.

#[path = "common/mod.rs"]
mod common;
#[path = "common/nodes.rs"]
mod nodes;

use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::cluster::{placeholder_fs, ClusterAgent};
use churnfs_nfs::nfs4::{
    self, FILE_SYNC4, NFS4ERR_DELAY, NFS4ERR_DENIED, NFS4ERR_GRACE, NFS4ERR_MOVED,
    NFS4ERR_NO_GRACE, NFS4_OK, WRITE_LT,
};
use churnfs_nfs::server::Shared;
use churnfs_object::keys::test_id;
use churnfs_object::liveness::read_claim;
use churnfs_object::namespace::ControlLog;
use churnfs_object::{
    create_volume, open_volume_read_only, Bucket, ClusterKeys, GcPolicy, MemObjectStore,
};
use common::{establish_client, NfsClient, Ops, Reply};
use nodes::{
    content, may_wait, Fate, Ledger, Level, Load, Place, Rig, RigOptions, Spoil, BLOCK, ROOT,
    UNSAVED,
};

/// What a takeover after a crash gives as its reason.
const SILENT: &str = "owner was silent for too long";

/// Clients per volume.
const CLIENTS: usize = 2;

/// The volumes that a crash must not touch.
struct Others {
    vols: Vec<usize>,
    owners: Vec<(String, u64)>,
    /// When it happened.
    since: Instant,
}

impl Others {
    fn new(rig: &Rig, vols: &[usize]) -> Others {
        let owners = rig.owners();
        Others {
            vols: vols.to_vec(),
            owners: (vols.iter())
                .map(|v| owners[&rig.vols[*v].id].clone())
                .collect(),
            since: Instant::now(),
        }
    }

    /// They have the same owners and epochs, and writes to each were confirmed
    /// between the crash and `until`.
    fn went_on(&self, rig: &Rig, load: &Load, until: Instant) {
        let owners = rig.owners();
        for (v, before) in self.vols.iter().zip(&self.owners) {
            let id = &rig.vols[*v].id;
            assert_eq!(&owners[id], before, "{id}");
            let confirmed = load.confirmed_between(*v, self.since, until);
            assert!(confirmed > 0, "{id} stood still");
        }
    }
}

/// The places in `rig.vols` of the volumes that none of these nodes owns.
fn not_of(rig: &Rig, nodes: &[&str]) -> Vec<usize> {
    let owners = rig.owners();
    let other = |v: &usize| !nodes.contains(&owners[&rig.vols[*v].id].0.as_str());
    (0..rig.vols.len()).filter(other).collect()
}

/// The generation of the newest decision, and the nodes it gives volumes to.
fn decision(rig: &Rig) -> (u64, Vec<String>) {
    let ctl = ControlLog::new(Arc::clone(&rig.store) as _, ROOT).unwrap();
    let head = ctl.head().unwrap().unwrap();
    (head.generation, head.assignments.into_values().collect())
}

#[test]
fn an_owner_dies() {
    let mut rig = Rig::new(RigOptions {
        controller: 4,
        ..RigOptions::default()
    });
    let load = rig.write_all(CLIENTS);
    load.goes_on(&rig, &[0, 1, 2]);
    let (victim, epoch) = rig.owners()["va"].clone();
    assert_ne!(rig.controller(), Some(victim.clone()));
    let mut others = Others::new(&rig, &[1, 2]);

    others.since = rig.kill(&[&victim]);
    let passed = rig.line(&victim).passed();
    let at = rig.until_taken("va", epoch);
    let (owner, now) = rig.owners()["va"].clone();
    assert_ne!(owner, victim);
    assert_eq!(now, epoch + 1);
    let (_, why) = rig.node(&owner).acquired("va").unwrap();
    assert_eq!(why, SILENT);
    others.went_on(&rig, &load, at);
    load.goes_on(&rig, &[0, 1, 2]);
    assert_eq!(rig.line(&victim).passed(), passed);
    Ledger::check(&[load.stop()], rig);
}

fn the_controller_dies(owns_a_volume: bool) {
    let mut rig = Rig::new(RigOptions {
        controller: if owns_a_volume { 2 } else { 4 },
        ..RigOptions::default()
    });
    let load = rig.write_all(CLIENTS);
    load.goes_on(&rig, &[0, 1, 2]);
    let controller = rig.controller().unwrap();
    assert_eq!(rig.spares().contains(&controller), !owns_a_volume);
    let mut others = Others::new(&rig, &not_of(&rig, &[&controller]));
    let before = rig.owners();

    others.since = rig.kill(&[&controller]);
    rig.until("another controller", |r| {
        r.controller().as_ref() != Some(&controller)
    });
    let mut at = Instant::now();
    for (vol, (owner, epoch)) in &before {
        if *owner == controller {
            at = rig.until_taken(vol, *epoch);
        }
    }
    others.went_on(&rig, &load, at);
    // The new one works: it places a new volume on a new node.
    let vd = rig.add_volume();
    rig.start("n5");
    rig.until_served();
    let more = rig.write_to(&[vd], CLIENTS);
    more.goes_on(&rig, &[vd]);
    load.goes_on(&rig, &[0, 1, 2]);
    Ledger::check(&[load.stop(), more.stop()], rig);
}

#[test]
fn the_controller_dies_and_owns_nothing() {
    the_controller_dies(false);
}

#[test]
fn the_controller_dies_and_owns_a_volume() {
    the_controller_dies(true);
}

/// Until there is a new controller, nobody gives the volumes to other nodes.
#[test]
fn owner_and_controller_die_together() {
    let mut rig = Rig::new(RigOptions {
        nodes: 5,
        controller: 2,
        ..RigOptions::default()
    });
    let load = rig.write_all(CLIENTS);
    load.goes_on(&rig, &[0, 1, 2]);
    let before = rig.owners();
    let (owner, controller) = (before["va"].0.clone(), rig.controller().unwrap());
    assert_eq!(before["vb"].0, controller);
    assert_ne!(owner, controller);
    let mut others = Others::new(&rig, &[2]);

    others.since = rig.kill(&[&owner, &controller]);
    let (then, _) = decision(&rig);
    let a = rig.until_taken("va", before["va"].1);
    let b = rig.until_taken("vb", before["vb"].1);
    others.went_on(&rig, &load, a.min(b));
    assert_ne!(rig.controller(), Some(controller.clone()));
    let (now, given) = decision(&rig);
    assert!(now > then);
    assert!(!given.contains(&owner) && !given.contains(&controller));
    load.goes_on(&rig, &[0, 1, 2]);
    Ledger::check(&[load.stop()], rig);
}

/// Every node that is alive tells clients of `vol`, which nobody serves, to
/// wait or to look elsewhere. `ino` is a file they have open.
fn clients_wait(rig: &Rig, vol: usize, ino: u64) {
    for name in rig.alive() {
        let v = &rig.vols[vol];
        let mut c = NfsClient::connect(&rig.node(&name).addr);
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.lookup(v.junction.as_bytes());
        ops.getfh();
        let (status, _) = c.call(b"lookup", ops);
        assert!(may_wait(status), "{name}: LOOKUP {status}");
        let mut ops = Ops::new();
        ops.putfh(&v.uuid, ino);
        ops.getattr(&[nfs4::FATTR4_SIZE]);
        let (status, _) = c.call(b"getattr", ops);
        assert!(may_wait(status), "{name}: GETATTR {status}");
    }
}

fn not_placed(vol: &str) -> String {
    let name = vol.strip_prefix('v').unwrap();
    format!("volume {} at /{name}: not placed", test_id(vol))
}

/// Wait until the controller could not place `va`, and nobody else complains.
fn until_not_placed(rig: &Rig, since: Instant) {
    rig.until("the controller looks at va", |r| {
        let controller = r.controller().unwrap();
        let notes = |text: &str| r.node(&controller).notes_since(since, text);
        for other in ["vb", "vc"].map(not_placed) {
            assert!(notes(&other).is_empty(), "{other}");
        }
        !notes(&not_placed("va")).is_empty()
    });
}

/// The owner of a volume dies, and nobody can read the volume's manifests, as
/// `what` says. It waits; the others do not. Above all nobody takes it for a
/// new volume, or for a free one.
fn one_manifest_cannot_be_read(what: Spoil) {
    let mut rig = Rig::new(RigOptions {
        controller: 2,
        ..RigOptions::default()
    });
    let load = rig.write_all(CLIENTS);
    load.goes_on(&rig, &[0, 1, 2]);
    let ino = {
        let mut c = rig.connect(0);
        let clientid = establish_client(&mut c, b"c");
        let uuid = rig.vols[0].uuid;
        let ino = common::create_file(&mut c, &uuid, clientid, ROOT_INO, b"held", 0o644);
        c.check_ok(b"write", synced_write(&uuid, ino, 1));
        ino
    };
    let manifests = rig.manifests("va");
    let controller = rig.controller().unwrap();

    // First the controller finds the manifest unreadable, before it gives the
    // volume to anybody.
    let (victim, epoch) = rig.owners()["va"].clone();
    let mut others = Others::new(&rig, &[1, 2]);
    others.since = rig.kill(&[&victim]);
    rig.spoiled.add(&manifests, what);
    let (before, hits) = (rig.objects(&manifests), rig.spoiled.hits(&controller));
    until_not_placed(&rig, others.since);
    assert!(rig.spoiled.hits(&controller) > hits);
    clients_wait(&rig, 0, ino);
    load.goes_on(&rig, &[1, 2]);
    others.went_on(&rig, &load, Instant::now());
    assert_eq!(rig.objects(&manifests), before);
    assert!(rig.serving("va").is_empty());
    rig.spoiled.clear();
    rig.until_taken("va", epoch);
    load.goes_on(&rig, &[0]);

    // Then also the node that is to take it over.
    let (victim, epoch) = rig.owners()["va"].clone();
    let mut others = Others::new(&rig, &[1, 2]);
    others.since = rig.kill(&[&victim]);
    rig.spoiled.add(&manifests, what);
    let before = rig.objects(&manifests);
    rig.start("n1");
    until_not_placed(&rig, others.since);
    let hits = rig.spoiled.hits("n1");
    let agent = &rig.node(&controller).agent;
    agent.request_move("a", "n1").unwrap();
    let va = test_id("va").to_string();
    rig.until("n1 tries to take va", |r| {
        let notes = r.node("n1").notes_since(others.since, &va);
        notes
            .iter()
            .any(|m| m.contains("trying again") || m.contains(&format!("take over {va}")))
    });
    assert!(rig.spoiled.hits("n1") > hits);
    clients_wait(&rig, 0, ino);
    load.goes_on(&rig, &[1, 2]);
    others.went_on(&rig, &load, Instant::now());
    assert_eq!(rig.objects(&manifests), before);
    assert!(rig.serving("va").is_empty());
    rig.spoiled.clear();
    rig.until_taken("va", epoch);
    assert_eq!(rig.owner("va"), "n1");
    load.goes_on(&rig, &[0, 1, 2]);
    // mkfs made the first one.
    assert!(rig.stored("va").iter().all(|s| s.generation > 1));
    Ledger::check(&[load.stop()], rig);
}

#[test]
fn one_manifest_cannot_be_read_error() {
    one_manifest_cannot_be_read(Spoil::Error);
}

#[test]
fn one_manifest_cannot_be_read_garbage() {
    one_manifest_cannot_be_read(Spoil::Garbage);
}

#[test]
fn one_manifest_cannot_be_read_missing() {
    one_manifest_cannot_be_read(Spoil::Missing);
}

/// Four nodes, six volumes: a node has one or two of them, and may have three.
fn several_per_node(controller: usize) -> Rig {
    Rig::new(RigOptions {
        volumes: 6,
        controller,
        volumes_per_node: 3,
        ..RigOptions::default()
    })
}

const ALL: [usize; 6] = [0, 1, 2, 3, 4, 5];

/// The volumes of `node`, by their places in `rig.vols`.
fn volumes_of(rig: &Rig, node: &str) -> Vec<usize> {
    let others = not_of(rig, &[node]);
    ALL.into_iter().filter(|v| !others.contains(v)).collect()
}

/// A node that has more than one volume.
fn busy_node(rig: &Rig, mut is: impl FnMut(&str) -> bool) -> String {
    let mut alive = rig.alive().into_iter();
    let busy = alive.find(|n| volumes_of(rig, n).len() > 1 && is(n));
    busy.expect("a node with two volumes")
}

/// Wait until all of `vols`, which `before` owned, are served again.
fn until_all_taken(rig: &Rig, vols: &[usize], before: &BTreeMap<String, (String, u64)>) -> Instant {
    let taken = vols.iter().map(|v| {
        let id = &rig.vols[*v].id;
        rig.until_taken(id, before[id].1)
    });
    taken.max().expect("some volumes")
}

/// A node with two volumes dies, or loses the store. Both are taken over, and the
/// other four do not notice.
fn an_owner_of_two_is_gone(is_controller: bool, dies: bool) {
    let mut rig = several_per_node(2);
    let load = rig.write_all(1);
    load.goes_on(&rig, &ALL);
    let controller = rig.controller().unwrap();
    let victim = busy_node(&rig, |n| (n == controller) == is_controller);
    let lost = volumes_of(&rig, &victim);
    let before = rig.owners();
    let mut others = Others::new(&rig, &not_of(&rig, &[&victim]));
    others.since = match dies {
        true => rig.kill(&[&victim]),
        false => rig.cut(&victim),
    };
    let at = until_all_taken(&rig, &lost, &before);
    others.went_on(&rig, &load, at);
    assert!(volumes_of(&rig, &victim).is_empty());
    if !dies {
        // Its clients wait for it until then.
        rig.heal(&victim);
        let gone = |r: &Rig| r.node(&victim).replaced() > 0;
        rig.until("the old owner learns that it is over", gone);
        assert!(rig.node(&victim).shared.slots.is_empty());
    }
    for v in &lost {
        let id = &rig.vols[*v].id;
        let (owner, epoch) = rig.owners()[id].clone();
        assert_eq!(epoch, before[id].1 + 1);
        assert_eq!(rig.node(&owner).acquired(id).unwrap().1, SILENT);
    }
    load.goes_on(&rig, &ALL);
    Ledger::check(&[load.stop()], rig);
}

#[test]
fn an_owner_of_two_volumes_dies() {
    an_owner_of_two_is_gone(false, true);
}

#[test]
fn an_owner_of_two_volumes_loses_the_store() {
    an_owner_of_two_is_gone(false, false);
}

#[test]
fn the_controller_dies_and_owns_two_volumes() {
    an_owner_of_two_is_gone(true, true);
}

/// Of a dead node's two volumes one has a manifest that nobody can read. The other
/// one is served soon, and by a node that goes on with its own.
#[test]
fn one_volume_of_a_dead_node_cannot_be_read() {
    let mut rig = several_per_node(2);
    let load = rig.write_all(1);
    load.goes_on(&rig, &ALL);
    let controller = rig.controller().unwrap();
    let victim = busy_node(&rig, |n| n != controller);
    let lost = volumes_of(&rig, &victim);
    let (bad, good) = (lost[0], &lost[1..]);
    let bad_id = rig.vols[bad].id.clone();
    let before = rig.owners();
    let mut others = Others::new(&rig, &not_of(&rig, &[&victim]));
    others.since = rig.kill(&[&victim]);
    let manifests = rig.manifests(&bad_id);
    rig.spoiled.add(&manifests, Spoil::Garbage);
    let content = rig.objects(&manifests);
    let at = until_all_taken(&rig, good, &before);
    others.went_on(&rig, &load, at);
    load.goes_on(&rig, good);
    rig.until("the controller looks at the bad one", |r| {
        let controller = r.node(&controller);
        !(controller.notes_since(others.since, &not_placed(&bad_id))).is_empty()
    });
    assert!(rig.serving(&bad_id).is_empty());
    assert_eq!(rig.objects(&manifests), content);
    rig.spoiled.clear();
    rig.until_taken(&bad_id, before[&bad_id].1);
    load.goes_on(&rig, &ALL);
    Ledger::check(&[load.stop()], rig);
}

/// One volume moves away from a node with three, which has to stop for that
/// (item 4.14 changes it). The other two are committed first. So the next process
/// of this node has them at once. Nobody else takes them, only because the other node
/// is full.
#[test]
fn a_move_stops_a_node_with_other_volumes_cleanly() {
    let mut rig = Rig::new(RigOptions {
        volumes: 5,
        nodes: 2,
        volumes_per_node: 3,
        ..RigOptions::default()
    });
    let all = [0, 1, 2, 3, 4];
    let load = rig.write_all(1);
    load.goes_on(&rig, &all);
    let of = |rig: &Rig, node: &str| -> Vec<String> {
        let owners = rig.owners().into_iter();
        owners.filter(|(_, o)| o.0 == node).map(|o| o.0).collect()
    };
    let (from, to) = match of(&rig, "n1").len() {
        3 => ("n1", "n2"),
        _ => ("n2", "n1"),
    };
    let (three, before) = (of(&rig, from), rig.owners());
    assert_eq!(three.len(), 3);
    let (moved, stay) = (three[0].clone(), &three[1..]);
    let name = moved.strip_prefix('v').unwrap();
    rig.node(to).agent.request_move(name, to).unwrap();
    rig.until("the volume is handed off", |r| r.node(from).released());
    let session = rig.node(from).agent.lease().session();
    rig.stop_cleanly(from);
    let key = ClusterKeys::new(ROOT).unwrap().session(from, session);
    let text = rig.store.get(&key.unwrap()).unwrap().unwrap();
    let text = String::from_utf8(text).unwrap();
    assert!(text.contains(" stopped "), "{text}");
    assert!(!text.contains("unclean"), "{text}");
    for vol in stay {
        assert_eq!(rig.owner(vol), from, "{vol}");
    }
    rig.start(from);
    rig.until_taken(&moved, before[&moved].1);
    for vol in stay {
        rig.until_taken(vol, before[vol].1);
        assert_eq!(rig.owner(vol), from, "{vol}");
        let why = rig.node(from).acquired(vol).unwrap().1;
        assert_ne!(why, SILENT, "{vol}");
    }
    assert_eq!(rig.owner(&moved), to);
    load.goes_on(&rig, &all);
    Ledger::check(&[load.stop()], rig);
}

/// A client has handles that the owner made and never committed: of a new file,
/// and of a file in a new snapshot. After a takeover they must not lead to a
/// file or a snapshot that the next owner makes.
#[test]
fn a_handle_that_was_never_committed_leads_to_no_other_file() {
    let mut rig = Rig::new(RigOptions {
        volumes: 1,
        nodes: 2,
        ..RigOptions::default()
    });
    let uuid = rig.vols[0].uuid;
    let (owner, epoch) = rig.owners()["va"].clone();
    let snapshot = |rig: &Rig, owner: &str, name: &[u8]| {
        let slot = rig.node(owner).shared.slots.all().remove(0);
        let id = slot.fs.write().unwrap().snapshot_create(name).unwrap();
        id as u32
    };
    let (mut one, mut two) = (rig.connect(0), rig.connect(0));
    let id = establish_client(&mut one, b"one");
    let old = common::create_file(&mut one, &uuid, id, ROOT_INO, b"old", 0o644);
    one.check_ok(b"write", synced_write(&uuid, old, 1));

    // The owner commits nothing from here on.
    rig.line(&owner).hold(&rig.manifests("va"));
    let mut ops = Ops::new();
    ops.putfh(&uuid, ROOT_INO);
    ops.open_create(id, b"x", 3, b"x", 0o644);
    one.send(b"create", 0, ops.finish());
    let mut x = None;
    rig.until("the other client sees the file", |_| {
        x = two.lookup_fh(&uuid, ROOT_INO, b"x").ok();
        x.is_some()
    });
    let x = x.unwrap();
    assert_ne!(x.gen, 0, "a handle that is checked");
    let in_snapshot = nfs4::SnapFileHandle {
        fs_uuid: uuid,
        snap_id: snapshot(&rig, &owner, b"first"),
        inode: old,
    };
    let handles = [x.to_bytes(), in_snapshot.to_bytes()];
    let read = |c: &mut NfsClient, fh: &[u8]| {
        let mut w = churnfs_nfs::xdr::Writer::new();
        w.opaque(fh);
        let mut ops = Ops::new();
        ops.putfh_raw(&w.into_bytes());
        ops.read(0, 8);
        let (status, mut replies) = c.call(b"read", ops);
        (status, replies.pop())
    };
    for fh in &handles {
        assert_eq!(read(&mut two, fh).0, NFS4_OK);
    }

    rig.until("the commit is sent", |r| r.line(&owner).is_held());
    rig.kill(&[&owner]);
    rig.line(&owner).let_go(Fate::Lost);
    rig.until_taken("va", epoch);
    let (owner, _) = rig.owners()["va"].clone();

    let (mut one, mut two) = (rig.connect(0), rig.connect(0));
    let id = establish_client(&mut one, b"one");
    assert!(two.lookup_fh(&uuid, ROOT_INO, b"x").is_err());
    let y = common::create_file(&mut one, &uuid, id, ROOT_INO, b"y", 0o644);
    for ino in [y, old] {
        one.check_ok(b"write", synced_write(&uuid, ino, 2));
    }
    snapshot(&rig, &owner, b"second");
    let read = handles.map(|fh| read(&mut two, &fh));
    let status = [read[0].0, read[1].0];
    assert_eq!(status, [nfs4::NFS4ERR_STALE; 2], "{read:?}");
}

/// An owner that is alive has what it needs in memory. It looks for its last
/// manifest only after a commit that took so long that the manifest may have
/// been trimmed (half of `manifest_min_age`), and gives up if it is not there.
#[test]
fn a_serving_owner_does_not_mind_a_spoiled_manifest() {
    let rig = Rig::new(RigOptions {
        gc: GcPolicy {
            manifest_min_age: Duration::from_secs(3600),
            ..GcPolicy::eager()
        },
        ..RigOptions::default()
    });
    let load = rig.write_all(CLIENTS);
    load.goes_on(&rig, &[0, 1, 2]);
    let before = rig.owners();
    let manifests = rig.manifests("va");
    for what in [Spoil::Garbage, Spoil::Missing] {
        rig.spoiled.add(&manifests, what);
        load.goes_on(&rig, &[0, 1, 2]);
        rig.spoiled.clear();
    }
    // Now its commits fail too, and its clients wait.
    rig.spoiled.add(&manifests, Spoil::Error);
    let hits = rig.spoiled.hits(&before["va"].0);
    load.goes_on(&rig, &[1, 2]);
    rig.until("a commit fails", |r| r.spoiled.hits(&before["va"].0) > hits);
    rig.spoiled.clear();
    load.goes_on(&rig, &[0, 1, 2]);
    assert_eq!(rig.owners(), before);
    Ledger::check(&[load.stop()], rig);
}

fn synced_write(uuid: &[u8; 16], ino: u64, byte: u8) -> Ops {
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.write(0, FILE_SYNC4, &[byte; 8]);
    ops
}

/// The status of the last operation of `ops` after a PUTFH of `ino`, and its
/// reply.
fn at(
    c: &mut NfsClient,
    uuid: &[u8; 16],
    ino: u64,
    op: impl FnOnce(&mut Ops),
) -> (u32, Option<Reply>) {
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    op(&mut ops);
    let (status, mut replies) = c.call(b"at", ops);
    (status, replies.pop())
}

fn stateid((status, reply): (u32, Option<Reply>)) -> [u8; 16] {
    match reply {
        Some(Reply::Open { stateid } | Reply::Lock { stateid }) => stateid,
        r => panic!("{status} {r:?}"),
    }
}

/// The owner dies while one client has a lock that another one wants. In the
/// grace period of the new owner only the first one can have it.
fn grace_after_a_takeover(reclaims: bool) {
    let mut rig = Rig::new(RigOptions {
        grace: Duration::from_secs(3600),
        controller: 4,
        ..RigOptions::default()
    });
    let load = rig.write_all(CLIENTS);
    load.goes_on(&rig, &[0, 1, 2]);
    let uuid = rig.vols[0].uuid;
    let mut one = rig.connect(0);
    let id = establish_client(&mut one, b"one");
    let ino = common::create_file(&mut one, &uuid, id, ROOT_INO, b"f", 0o644);
    one.check_ok(b"write", synced_write(&uuid, ino, 1));
    // Always with the number 1, as nothing of it succeeds but the last one.
    let open = |c: &mut NfsClient, id| {
        at(c, &uuid, ROOT_INO, |o| {
            o.open_step(1, id, b"o", 3, nfs4::OPEN4_NOCREATE, 0, &[], 0, b"f")
        })
    };
    let lock = |c: &mut NfsClient, n, id, open: &[u8; 16], reclaim| {
        at(c, &uuid, ino, |o| {
            o.lock_new_reclaim(n, id, WRITE_LT, 0, 100, open, b"l", reclaim)
        })
    };
    let held = stateid(open(&mut one, id));
    stateid(lock(&mut one, 2, id, &held, false));
    let mut others = Others::new(&rig, &[1, 2]);

    let (victim, epoch) = rig.owners()["va"].clone();
    others.since = rig.kill(&[&victim]);
    let at_takeover = rig.until_taken("va", epoch);
    assert!(rig.in_grace("va"));
    assert!(!rig.in_grace("vb") && !rig.in_grace("vc"));
    others.went_on(&rig, &load, at_takeover);

    let (mut one, mut two) = (rig.connect(0), rig.connect(0));
    let id = establish_client(&mut one, b"one");
    let other = establish_client(&mut two, b"two");
    assert_eq!(open(&mut two, other).0, NFS4ERR_GRACE);
    let mut mine = None;
    if reclaims {
        let held = stateid(at(&mut one, &uuid, ino, |o| o.open_reclaim(id, b"o", 3)));
        // Not even the client that had the lock gets it as a new one.
        assert_eq!(lock(&mut one, 2, id, &held, false).0, NFS4ERR_GRACE);
        stateid(lock(&mut one, 3, id, &held, true));
        mine = Some(held);
    }
    assert_eq!(open(&mut two, other).0, NFS4ERR_GRACE);
    // What needs no new state goes on.
    load.goes_on(&rig, &[0, 1, 2]);

    let owner = rig.owner("va");
    rig.node(&owner).shared.exit_grace_period();
    let theirs = stateid(open(&mut two, other));
    let (status, _) = lock(&mut two, 2, other, &theirs, false);
    if let Some(held) = mine {
        assert_eq!(status, NFS4ERR_DENIED);
        // The time to reclaim is over.
        assert_eq!(lock(&mut one, 4, id, &held, true).0, NFS4ERR_NO_GRACE);
    } else {
        assert_eq!(status, NFS4_OK);
        let late = at(&mut one, &uuid, ino, |o| o.open_reclaim(id, b"o", 3));
        assert_eq!(late.0, NFS4ERR_NO_GRACE);
    }
    Ledger::check(&[load.stop()], rig);
}

#[test]
fn grace_after_a_takeover_with_a_reclaim() {
    grace_after_a_takeover(true);
}

#[test]
fn grace_after_a_takeover_without_a_reclaim() {
    grace_after_a_takeover(false);
}

/// Kill the owner of `va`, and return the node that is just about to store its
/// takeover manifest.
fn held_taker(rig: &mut Rig) -> String {
    let (victim, _) = rig.owners()["va"].clone();
    let spares = rig.spares();
    for s in &spares {
        rig.line(s).hold(&rig.manifests("va"));
    }
    rig.kill(&[&victim]);
    let held = |r: &Rig| spares.iter().find(|s| r.line(s).is_held()).cloned();
    rig.until("a takeover manifest is sent", |r| held(r).is_some());
    let taker = held(rig).unwrap();
    for s in spares.iter().filter(|s| **s != taker) {
        rig.line(s).hold_none().unwrap();
    }
    taker
}

/// The node that takes a volume over loses the store while it stores its
/// manifest, which arrives or not. Another one takes the volume.
fn the_taker_loses_the_store(fate: Fate) {
    let mut rig = Rig::new(RigOptions {
        nodes: 5,
        controller: 2,
        ..RigOptions::default()
    });
    let load = rig.write_all(CLIENTS);
    load.goes_on(&rig, &[0, 1, 2]);
    let (_, epoch) = rig.owners()["va"].clone();
    let mut others = Others::new(&rig, &[1, 2]);
    let taker = held_taker(&mut rig);
    others.since = rig.cut(&taker);
    rig.line(&taker).let_go(fate);

    rig.until("another node has va", |r| {
        let serving = r.serving("va");
        serving.len() == 1 && serving[0] != taker
    });
    let at = rig.until_taken("va", epoch);
    others.went_on(&rig, &load, at);
    load.goes_on(&rig, &[0, 1, 2]);
    rig.heal(&taker);
    rig.until("the taker learns that its session is over", |r| {
        r.node(&taker).replaced() > 0
    });
    assert!(rig.node(&taker).shared.slots.all().is_empty());
    assert!(!rig.serving("va").contains(&taker));
    // One epoch for each takeover manifest that was stored.
    let takers: Vec<String> = (rig.stored("va").into_iter())
        .filter(|s| s.epoch > epoch)
        .map(|s| s.owner)
        .collect();
    let arrived = takers.contains(&taker);
    assert_eq!(arrived, fate == Fate::Stored);
    assert_eq!(rig.owners()["va"].1, epoch + 1 + u64::from(arrived));
    Ledger::check(&[load.stop()], rig);
}

#[test]
fn the_store_is_away_for_the_taker_and_its_manifest_is_lost() {
    the_taker_loses_the_store(Fate::Lost);
}

#[test]
fn the_store_is_away_for_the_taker_and_its_manifest_arrives() {
    the_taker_loses_the_store(Fate::Stored);
}

/// The store is away for everybody, just when a volume is taken over.
#[test]
fn the_store_is_away_during_a_takeover() {
    let mut rig = Rig::new(RigOptions::default());
    let load = rig.write_all(CLIENTS);
    load.goes_on(&rig, &[0, 1, 2]);
    let taker = held_taker(&mut rig);
    let alive = rig.alive();
    for name in &alive {
        rig.cut(name);
    }
    rig.line(&taker).let_go(Fate::Stored);
    rig.until("no node is sure of its lease", |r| {
        (r.vols.iter()).all(|v| r.serving(&v.id).is_empty())
    });
    let confirmed = || [0, 1, 2].map(|v| load.confirmed(v));
    let (before, generations) = (confirmed(), rig.owners());
    // Time in which something wrong could happen.
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(confirmed(), before);
    assert_eq!(rig.owners(), generations);

    for name in &alive {
        rig.heal(name);
    }
    rig.until_served();
    load.goes_on(&rig, &[0, 1, 2]);
    Ledger::check(&[load.stop()], rig);
}

/// A node that hangs is started again under the same ID, and then the old
/// process wakes up.
fn a_node_comes_back_under_its_old_id(after_the_takeover: bool) {
    let mut rig = Rig::new(RigOptions {
        controller: 4,
        ..RigOptions::default()
    });
    let load = rig.write_all(CLIENTS);
    load.goes_on(&rig, &[0, 1, 2]);
    let (name, epoch) = rig.owners()["va"].clone();
    let uuid = rig.vols[0].uuid;
    // This one stays connected to the old process.
    let mut c = rig.connect(0);
    let id = establish_client(&mut c, b"c");
    let ino = common::create_file(&mut c, &uuid, id, ROOT_INO, b"f", 0o644);
    c.check_ok(b"write", synced_write(&uuid, ino, 1));
    let mut others = Others::new(&rig, &[1, 2]);

    others.since = rig.cut(&name);
    if after_the_takeover {
        rig.until_taken("va", epoch);
        assert_ne!(rig.owner("va"), name);
    }
    rig.start(&name);
    let old = rig.former(&name).node.agent.lease().session();
    let new = rig.node(&name).agent.lease().session();
    assert_ne!(old, new);
    let (claim, _) = read_claim(rig.store.as_ref(), ROOT, &name)
        .unwrap()
        .unwrap();
    assert_eq!(claim.unwrap().session, new);
    let at_takeover = rig.until_taken("va", epoch);
    others.went_on(&rig, &load, at_takeover);
    // The first clients of va still wait for the old process.
    let more = rig.write_all(CLIENTS);
    more.goes_on(&rig, &[0, 1, 2]);
    let (status, _) = c.call(b"old", synced_write(&uuid, ino, 2));
    assert_eq!(status, NFS4ERR_DELAY);

    rig.former(&name).line.heal();
    rig.until("the old process learns that it is over", |r| {
        let old = &r.former(&name).node;
        old.replaced() > 0 || old.fenced()
    });
    // It never confirms anything again.
    let status = c.try_call(b"old", synced_write(&uuid, ino, 3)).map(|r| r.0);
    assert!(
        [None, Some(NFS4ERR_DELAY), Some(NFS4ERR_MOVED)].contains(&status),
        "{status:?}"
    );
    assert!(rig.former(&name).node.shared.slots.all().is_empty());
    load.goes_on(&rig, &[0, 1, 2]);
    let mut c = rig.connect(0);
    assert_eq!(c.read_all(&uuid, ino, 8), [1; 8]);
    drop(c);
    Ledger::check(&[load.stop(), more.stop()], rig);
}

#[test]
fn a_node_comes_back_under_its_old_id_before_the_takeover() {
    a_node_comes_back_under_its_old_id(false);
}

#[test]
fn a_node_comes_back_under_its_old_id_after_the_takeover() {
    a_node_comes_back_under_its_old_id(true);
}

/// A node that has just started does not know the junctions yet. Clients that
/// were connected to the process before it must not hear that their volume and
/// its files do not exist.
#[test]
fn a_node_that_has_just_started_denies_no_volume() {
    let (bucket, va, _) = nodes::setup();
    let mut shared = Shared::new(placeholder_fs());
    let agent = ClusterAgent::new(nodes::config(&bucket, "n1"), &mut shared, |_| {}).unwrap();
    let listener = common::bind_free();
    let addr = listener.local_addr().unwrap();
    let served = shared.clone();
    std::thread::spawn(move || {
        churnfs_nfs::server::serve_listener_until(listener, &served, &AtomicBool::new(false))
    });
    let mut c = NfsClient::connect(&addr);
    let mut look = || {
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.lookup(b"a");
        let lookup = c.call(b"lookup", ops).0;
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.readdir(0, 8192, &[nfs4::FATTR4_FSID]);
        let readdir = c.call(b"readdir", ops).0;
        let getattr = at(&mut c, &va, ROOT_INO, |o| o.getattr(&[nfs4::FATTR4_TYPE]));
        [lookup, readdir, getattr.0]
    };
    assert_eq!(look(), [NFS4ERR_DELAY; 3]);
    agent.round().unwrap();
    assert_eq!(look(), [NFS4_OK; 3]);
    let _ = agent.lease().stop();
}

// -- the helpers themselves --------------------------------------------------

#[test]
fn the_ledger_finds_what_is_wrong() {
    let place = |block: u64| -> Place { (0, "f".into(), block * BLOCK as u64) };
    let data = |block: u64, seed| content("f", block * BLOCK as u64, seed);
    let l = Ledger::default();
    for seed in [1, 2] {
        l.sends(&place(0), seed);
        l.confirm(&place(0));
    }
    l.sends(&place(0), 3);
    // The confirmed one, or the one that was not answered.
    assert_eq!(l.judge(&place(0), &data(0, 2)), Ok(()));
    assert_eq!(l.judge(&place(0), &data(0, 3)), Ok(()));
    let old = l.judge(&place(0), &data(0, 1)).unwrap_err();
    assert!(old.contains("found write 1"), "{old}");
    for bad in [vec![], vec![0; BLOCK], data(1, 2), data(0, 2)[1..].to_vec()] {
        assert!(l.judge(&place(0), &bad).is_err());
    }
    // Nothing was confirmed here.
    l.sends(&place(1), 4);
    assert_eq!(l.judge(&place(1), &[]), Ok(()));

    // A volume without the file, then without one block, then whole.
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _sink) =
        create_volume(Arc::clone(&store), ROOT, test_id("va"), "n", 4096).unwrap();
    l.sends(&place(2), 5);
    l.confirm(&place(2));
    assert!(l.compare(0, &fs)[0].contains("no file f"));
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, &data(0, 3)).unwrap();
    let wrong = l.compare(0, &fs);
    assert!(
        wrong.len() == 1 && wrong[0].contains("nothing"),
        "{wrong:?}"
    );
    fs.write(ino, 2 * BLOCK as u64, &data(2, 5)).unwrap();
    assert!(l.compare(0, &fs).is_empty());
    fs.commit().unwrap();
    let (fs, _) = open_volume_read_only(store, ROOT, test_id("va"), None).unwrap();
    assert!(l.compare(0, &fs).is_empty());
}

/// A confirmed write may be missing at the end, but a manifest must tell of the loss.
#[test]
#[should_panic(expected = "lost without a word")]
fn a_loss_must_be_told() {
    let rig = Rig::new(RigOptions {
        nodes: 1,
        volumes: 1,
        logs: true,
        level: Level::Local { taken: true },
        ..RigOptions::default()
    });
    let l = Ledger::default();
    l.sends(&place(1), 1);
    l.confirm(&place(1));
    Ledger::check(&[l], rig);
}

/// Block `block` of the one file of the tests below.
fn place(block: u64) -> Place {
    (0, "f".into(), block * BLOCK as u64)
}

/// What a look finds: which write is in each block. 0: none.
fn found(blocks: &[(u64, u64)]) -> BTreeMap<Place, Vec<u8>> {
    let data = |(block, seed): &(u64, u64)| match seed {
        0 => vec![0; BLOCK],
        _ => content("f", block * BLOCK as u64, *seed),
    };
    blocks.iter().map(|b| (place(b.0), data(b))).collect()
}

const TAIL: Option<Duration> = Some(UNSAVED);

/// The writes 1 to 6, one after the other, over three blocks.
fn six_writes() -> [Ledger; 1] {
    let l = Ledger::default();
    for seed in 1..=6 {
        l.sends(&place(seed % 3), seed);
        l.confirm(&place(seed % 3));
    }
    [l]
}

#[test]
fn a_lost_tail_is_one_earlier_state() {
    let l = six_writes();
    let (all, none) = (found(&[(1, 4), (2, 5), (0, 6)]), Vec::<String>::new());
    assert_eq!(Ledger::judge_all(&l, &all, TAIL), none);
    assert_eq!(Ledger::judge_all(&l, &all, None), none);
    // After the fourth one, and after the first: the other blocks are empty.
    for earlier in [[(1, 4), (2, 2), (0, 3)], [(1, 1), (2, 0), (0, 0)]] {
        let found = found(&earlier);
        assert_eq!(Ledger::judge_all(&l, &found, TAIL), none);
        assert!(!Ledger::judge_all(&l, &found, None).is_empty());
    }
    // Or the file is not there at all.
    assert_eq!(Ledger::judge_all(&l, &found(&[]), TAIL), none);
    // What nobody sent is never right, nor a write at another place.
    let mut bad = all.clone();
    bad.insert(place(1), vec![7; BLOCK]);
    assert_eq!(Ledger::judge_all(&l, &bad, TAIL).len(), 1);
    bad.insert(place(1), content("f", 2 * BLOCK as u64, 4));
    assert_eq!(Ledger::judge_all(&l, &bad, TAIL).len(), 1);
}

#[test]
fn a_mixed_state_is_found() {
    let l = six_writes();
    // 3 is missing, and 4 and 5 are there.
    let wrong = Ledger::judge_all(&l, &found(&[(1, 4), (2, 5), (0, 0)]), TAIL);
    assert!(wrong[0].contains("write 3 is lost"), "{wrong:?}");
    // Two ledgers of one test belong together.
    let (a, b) = (Ledger::default(), Ledger::default());
    for (l, block) in [(&a, 0), (&b, 1)] {
        l.sends(&place(block), 1);
        l.confirm(&place(block));
    }
    let l = [a, b];
    assert_eq!(Ledger::judge_all(&l, &found(&[(1, 1)]), TAIL).len(), 1);
    assert!(Ledger::judge_all(&l, &found(&[(0, 1)]), TAIL).is_empty());
}

#[test]
fn concurrent_writes_may_be_lost_in_any_order() {
    let l = Ledger::default();
    l.sends(&place(0), 1);
    l.sends(&place(1), 2);
    l.confirm(&place(0));
    l.confirm(&place(1));
    let l = [l];
    for blocks in [[(0, 1), (1, 0)], [(0, 0), (1, 2)]] {
        let wrong = Ledger::judge_all(&l, &found(&blocks), TAIL);
        assert_eq!(wrong, Vec::<String>::new());
    }
}

#[test]
fn more_than_the_tail_is_found() {
    for (seconds, lost) in [(9, true), (11, false)] {
        let (l, t) = (Ledger::default(), Instant::now());
        l.sends_at(&place(0), 1, t);
        l.confirm_at(&place(0), [1; 8], t);
        let later = t + Duration::from_secs(seconds);
        l.sends_at(&place(1), 2, later);
        l.confirm_at(&place(1), [1; 8], later);
        let wrong = Ledger::judge_all(&[l], &found(&[]), TAIL);
        assert_eq!(wrong.is_empty(), lost, "{wrong:?}");
    }
}

#[test]
fn each_era_loses_its_own() {
    let l = Ledger::default();
    for (block, seed, era) in [(0, 1, 1), (1, 2, 1), (0, 3, 2), (2, 4, 2)] {
        l.sends(&place(block), seed);
        l.confirm_by(&place(block), [era; 8]);
    }
    let l = [l];
    // The first process lost its last write, and the second one went on.
    let after = found(&[(0, 3), (1, 0), (2, 4)]);
    assert_eq!(Ledger::judge_all(&l, &after, TAIL), Vec::<String>::new());
    // The second one lost its first write, and not its last one.
    let mixed = found(&[(0, 1), (1, 2), (2, 4)]);
    assert_eq!(Ledger::judge_all(&l, &mixed, TAIL).len(), 1);
}

#[test]
fn a_dead_node_reaches_nobody() {
    let mut rig = Rig::new(RigOptions {
        volumes: 1,
        nodes: 1,
        ..RigOptions::default()
    });
    let load = rig.write_all(4);
    load.goes_on(&rig, &[0]);
    let addr = rig.node("n1").addr;
    rig.kill(&["n1"]);
    let passed = rig.line("n1").passed();
    let all = rig.objects("");
    assert!(NfsClient::try_connect(&addr).is_err());
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(rig.line("n1").passed(), passed);
    assert_eq!(rig.objects(""), all);
    // All it confirmed is there without it.
    let ledger = load.stop();
    let (fs, _) =
        open_volume_read_only(Arc::clone(&rig.store) as _, ROOT, test_id("va"), None).unwrap();
    assert_eq!(ledger.compare(0, &fs), Vec::<String>::new());
    fs.check().unwrap();
}

#[test]
fn a_spoiled_object_is_as_before_afterwards() {
    let rig = Rig::new(RigOptions {
        volumes: 1,
        nodes: 1,
        ..RigOptions::default()
    });
    let (dir, line) = (rig.manifests("va"), rig.line("n1"));
    let beside = format!("{dir}x/1");
    rig.store.put(&beside, b"other".to_vec()).unwrap();
    let key = line.list_after(&dir, None).unwrap().pop().unwrap();
    let whole = line.get(&key).unwrap().unwrap();
    for what in [Spoil::Error, Spoil::Garbage, Spoil::Missing] {
        rig.spoiled.add(&dir, what);
        let (got, listed) = (line.get(&key), line.list_after(&dir, None));
        let (changed, head) = (line.get_if_changed(&key, None), line.head(&key));
        match what {
            Spoil::Error => {
                assert!(got.is_err() && listed.is_err() && changed.is_err() && head.is_err());
                assert!(line.put_create(&format!("{dir}/x"), vec![]).is_err());
            }
            Spoil::Garbage => {
                assert_ne!(got.unwrap().unwrap(), whole);
                assert!(listed.unwrap().contains(&key));
            }
            Spoil::Missing => {
                assert_eq!(got.unwrap(), None);
                assert!(listed.unwrap().is_empty());
                assert_eq!(head.unwrap(), None);
                assert!(!line.list_after("", None).unwrap().contains(&key));
            }
        }
        assert_eq!(line.get(&beside).unwrap().unwrap(), b"other");
        rig.spoiled.clear();
        assert_eq!(line.get(&key).unwrap().unwrap(), whole);
    }
}
