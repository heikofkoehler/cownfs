//! P99: a node of a cluster is killed while only its log has the last changes of its
//! volumes (item 3.36). It comes back at once, and the volumes are where the
//! decision wants them, with every change that the log had confirmed.
//!
//! The tests ask the log themselves. A client is there only to make the volume use it.
//! Nobody is silent for long enough here to be taken for dead: a node that gives a
//! volume away or opens it again can do so only because its session goes on.

#[path = "common/mod.rs"]
mod common;
#[path = "common/nodes.rs"]
mod nodes;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::cluster::AgentEvent;
use churnfs_object::keys::VolumeId;
use churnfs_object::local_log::Outcome;
use churnfs_object::namespace::{Control, ControlLog};
use churnfs_object::{Bucket, LivenessPolicy, Manifest, ManifestLog, VolumeKeys};
use common::Ops;
use nodes::{Fate, Rig, RigOptions, ROOT};

/// The last node is the controller, and is never hurt.
fn rig(volumes: usize, nodes: usize) -> Rig {
    Rig::new(options(volumes, nodes))
}

fn options(volumes: usize, nodes: usize) -> RigOptions {
    RigOptions {
        volumes,
        nodes,
        controller: nodes,
        liveness: LivenessPolicy {
            interval: Duration::from_millis(50),
            stale_after: Duration::from_secs(3600),
            margin: Duration::from_secs(3600),
        },
        logs: true,
        ..RigOptions::default()
    }
}

fn id(rig: &Rig, vol: usize) -> VolumeId {
    VolumeId(rig.vols[vol].uuid)
}

fn newest(rig: &Rig, vol: usize) -> Manifest {
    let store = Arc::clone(&rig.store) as Arc<dyn Bucket>;
    let keys = VolumeKeys::new(ROOT, id(rig, vol)).unwrap();
    ManifestLog::in_bucket(store, &keys)
        .head(0)
        .unwrap()
        .unwrap()
}

fn make(fs: &mut Fs, name: &str) -> Option<u64> {
    let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
    fs.write(ino, 0, name.as_bytes()).unwrap();
    fs.last_seq()
}

/// Make files in `vol` that only the log of its node has. Its next manifest never
/// arrives.
fn confirm(rig: &Rig, vol: usize, names: &[&str]) {
    let uuid = rig.vols[vol].uuid;
    let node = rig.owner(&rig.vols[vol].id);
    let m = rig.member(&node);
    let slot = m.node.shared.slots.get(&uuid).unwrap();
    // If the log is read only after the volume was opened, the volume gets it with the
    // next change that a client waits for.
    let mut client = rig.connect(vol);
    let mut n = 0;
    rig.until("a mark", |rig| {
        n += 1;
        let mut ops = Ops::new();
        ops.putfh(&uuid, ROOT_INO);
        ops.create_dir(format!("dir {n}").as_bytes(), 0o755);
        client.check_ok(b"mkdir", ops);
        let mut fs = slot.fs.write().unwrap();
        make(&mut fs, &format!("before {n}"));
        fs.commit().unwrap();
        newest(rig, vol).log.is_some()
    });
    let epoch = newest(rig, vol).epoch;
    m.line.hold(&rig.manifests(&rig.vols[vol].id));
    let mut last = 0;
    for name in names {
        last = make(&mut slot.fs.write().unwrap(), name).unwrap();
    }
    let log = m.node.agent.lease().log().ready().unwrap();
    rig.until(
        "an answer of the log",
        |_| matches!(log.want(uuid, epoch, last), Some(Outcome::SafeTo(at)) if at >= last),
    );
}

/// kill -9 of these nodes.
fn kill(rig: &mut Rig, names: &[&str]) {
    for name in names {
        rig.cut(name);
        let line = rig.line(name);
        match line.is_held() {
            true => line.let_go(Fate::Lost),
            false => line.hold_none().unwrap(),
        }
    }
    rig.kill(names);
}

/// The decision, whatever the controller thinks of it: an operator moves these.
fn assign(rig: &Rig, to: &[(usize, &str)]) {
    decide(rig, to, true)
}

/// `moved`: an operator wants it. Otherwise the nodes were away for too long.
fn decide(rig: &Rig, to: &[(usize, &str)], moved: bool) {
    let store = Arc::clone(&rig.store) as Arc<dyn Bucket>;
    let log = ControlLog::new(store, ROOT).unwrap();
    let to = to.iter().map(|(v, n)| (id(rig, *v), n.to_string()));
    let assignments: BTreeMap<VolumeId, String> = to.collect();
    rig.until("the decision", |_| {
        let head = log.head().unwrap().unwrap();
        log.append(&Control {
            generation: head.generation + 1,
            controller: head.controller,
            assignments: assignments.clone(),
            moving: assignments.keys().copied().filter(|_| moved).collect(),
        })
        .unwrap()
    });
}

/// `node` serves `vol` with these files, and nobody speaks of a loss.
fn has(rig: &Rig, vol: usize, node: &str, names: &[&str]) {
    let v = &rig.vols[vol];
    rig.until("the volume", |r| r.serving(&v.id) == [node]);
    let slot = rig.node(node).shared.slots.get(&v.uuid).unwrap();
    {
        let fs = slot.fs.read().unwrap();
        for name in names {
            let found = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
            let (ino, _) = found.unwrap_or_else(|| panic!("{name} is gone"));
            assert_eq!(fs.read(ino, 0, 100).unwrap(), name.as_bytes());
        }
    }
    slot.fs.write().unwrap().commit().unwrap();
    let m = newest(rig, vol);
    assert_eq!((m.owner.as_str(), m.loss), (node, None));
}

#[test]
fn a_node_that_was_killed_goes_on() {
    let mut rig = rig(1, 2);
    confirm(&rig, 0, &["a", "b"]);
    kill(&mut rig, &["n1"]);
    let before = newest(&rig, 0);
    rig.start("n1");
    has(&rig, 0, "n1", &["a", "b"]);
    let n1 = rig.node("n1");
    assert!(n1.noted(&format!(
        "volume {}: replayed 4 changes from the log of this node",
        id(&rig, 0)
    )));
    assert_eq!(newest(&rig, 0).session, before.session);
}

/// What was replayed was confirmed before the crash, and only the log has it. So it goes to
/// the bucket at once, also if nobody asks for a commit and commits are rare.
#[test]
fn what_was_replayed_does_not_wait_for_a_client() {
    let mut rig = Rig::new(RigOptions {
        on_demand: true,
        ..options(1, 2)
    });
    confirm(&rig, 0, &["a"]);
    kill(&mut rig, &["n1"]);
    let before = newest(&rig, 0).log.expect("a mark");
    rig.start("n1");
    rig.until("the bucket has what was replayed", |rig| {
        // Of a commit, and not of the takeover before it.
        let m = newest(rig, 0);
        m.epoch > before.epoch && m.log.is_none_or(|log| log.epoch == m.epoch)
    });
    has(&rig, 0, "n1", &["a"]);
}

/// The volume was moved while its node was away, and nobody uses it there.
#[test]
fn a_volume_at_rest_is_given_away() {
    let mut rig = rig(1, 3);
    confirm(&rig, 0, &["a", "b"]);
    kill(&mut rig, &["n1"]);
    let before = newest(&rig, 0);
    assign(&rig, &[(0, "n2")]);
    rig.start("n1");
    has(&rig, 0, "n2", &["a", "b"]);
    // One takeover to replay, and one for the new owner.
    assert_eq!(newest(&rig, 0).epoch, before.epoch + 2);
    let n1 = rig.node("n1");
    assert!(n1.noted(&format!(
        "volume {}: given to n2, and was not opened here",
        id(&rig, 0)
    )));
    assert!(!n1.saw(|e| !matches!(e, AgentEvent::Note(_))), "n1 goes on");
    assert!(n1.agent.lease().left().is_empty());
}

/// Like [`options`], with a beat so long that the controller sees in time which
/// volumes a node has found, on a slow machine too.
fn with_time(volumes: usize, nodes: usize) -> RigOptions {
    let mut opts = options(volumes, nodes);
    opts.liveness.interval = Duration::from_secs(2);
    opts
}

/// The controller did not know that n1 has the volume, and gave it to n2. But nobody
/// wants a move. So n1 opens it, and no client has to go anywhere.
#[test]
fn a_volume_that_nobody_moves_stays() {
    let mut rig = Rig::new(with_time(1, 3));
    confirm(&rig, 0, &["a", "b"]);
    kill(&mut rig, &["n1"]);
    let before = newest(&rig, 0);
    rig.cut("n3");
    decide(&rig, &[(0, "n2")], false);
    rig.start("n1");
    rig.heal("n3");
    has(&rig, 0, "n1", &["a", "b"]);
    assert_eq!(newest(&rig, 0).epoch, before.epoch + 1);
    assert!(!rig.node("n1").noted("given to"));
}

/// The same with two volumes, and n1 may have only one of them now. The other one
/// goes to n2, with all that the log had of it.
#[test]
fn a_volume_for_which_there_is_no_room_is_given_away() {
    let mut rig = Rig::new(RigOptions {
        volumes_per_node: 2,
        ..with_time(2, 1)
    });
    confirm(&rig, 1, &["b"]);
    {
        let slot = rig.node("n1").shared.slots.get(&rig.vols[0].uuid).unwrap();
        let mut fs = slot.fs.write().unwrap();
        make(&mut fs, "a");
        fs.commit().unwrap();
    }
    kill(&mut rig, &["n1"]);
    rig.set_volumes_per_node(1);
    rig.start("n1");
    rig.start("n2");
    rig.until_served();
    let owners = [0, 1].map(|v| rig.owner(&rig.vols[v].id));
    assert_ne!(owners[0], owners[1]);
    has(&rig, 0, &owners[0], &["a"]);
    has(&rig, 1, &owners[1], &["b"]);
    assert!(rig.node("n1").noted("given to n2, and was not opened here"));
    assert!(rig.node("n1").shared.slots.len() == 1);
}

/// Two nodes crash, and each is to have the volume of the other one. If a node gave
/// its volume away only after it had its new one, both would wait for ever.
#[test]
fn two_nodes_give_each_other_their_volumes() {
    let mut rig = rig(2, 3);
    confirm(&rig, 0, &["a"]);
    confirm(&rig, 1, &["b"]);
    let owner = |vol: usize| rig.owner(&rig.vols[vol].id);
    assert_eq!((owner(0).as_str(), owner(1).as_str()), ("n1", "n2"));
    kill(&mut rig, &["n1", "n2"]);
    assign(&rig, &[(0, "n2"), (1, "n1")]);
    rig.start("n1");
    rig.start("n2");
    has(&rig, 0, "n2", &["a"]);
    has(&rig, 1, "n1", &["b"]);
}

/// The same without an operator: the nodes were away when the controller decided.
/// Wherever the volumes end, each has one owner, and nothing is lost.
#[test]
fn volumes_that_were_assigned_elsewhere_are_served() {
    let mut rig = rig(2, 3);
    confirm(&rig, 0, &["a"]);
    confirm(&rig, 1, &["b"]);
    kill(&mut rig, &["n1", "n2"]);
    decide(&rig, &[(0, "n2"), (1, "n1")], false);
    rig.start("n1");
    rig.start("n2");
    let owners = |r: &Rig| [0, 1].map(|v| r.serving(&r.vols[v].id));
    rig.until("both", |r| owners(r).iter().all(|o| o.len() == 1));
    for (vol, name) in [(0, "a"), (1, "b")] {
        let at = rig.serving(&rig.vols[vol].id).remove(0);
        has(&rig, vol, &at, &[name]);
    }
}

/// Nobody wants the volume any more. What the log has of it is stored, so that it
/// holds no space there, and the volume stays as it is.
#[test]
fn a_volume_that_nobody_wants_leaves_the_log() {
    let mut rig = rig(1, 2);
    confirm(&rig, 0, &["a"]);
    kill(&mut rig, &["n1"]);
    // The controller would assign it again.
    kill(&mut rig, &["n2"]);
    assign(&rig, &[]);
    rig.start("n1");
    rig.until("the last commit", |r| newest(r, 0).log.is_none());
    let n1 = rig.node("n1");
    let log = n1.agent.lease().log().current().unwrap();
    rig.until("an empty log", |_| log.held().is_empty());
    assert_eq!(newest(&rig, 0).owner, "n1");
}
