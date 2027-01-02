//! An agent with several volumes. The tests make the decisions, and say when the
//! agent acts.

use super::*;
use crate::server::PARKED;
use churnfs_object::keys::test_id;
use churnfs_object::liveness::acquire_volume;
use churnfs_object::namespace::Junction;
use churnfs_object::{BucketOp, CreateError, ETag, Fault, FaultBucket, MemObjectStore};
use std::sync::Condvar;

/// For what only hangs if something is broken.
const LIMIT: Duration = Duration::from_secs(120);

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let begin = Instant::now();
    while !done() {
        assert!(begin.elapsed() < LIMIT, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Holds each takeover manifest until the test lets it go.
struct Gate {
    inner: Arc<dyn Bucket>,
    state: Mutex<Held>,
    changed: Condvar,
}

#[derive(Default)]
struct Held {
    open: bool,
    /// The directories of the volumes that wait here, or have waited.
    came: Vec<String>,
    /// Those that may go.
    go: Vec<String>,
}

impl Gate {
    fn new(inner: Arc<dyn Bucket>) -> Arc<Gate> {
        Arc::new(Gate {
            inner,
            state: Mutex::default(),
            changed: Condvar::new(),
        })
    }

    fn came(&self) -> usize {
        self.state.lock().unwrap().came.len()
    }

    fn change(&self, f: impl FnOnce(&mut Held)) {
        f(&mut self.state.lock().unwrap());
        self.changed.notify_all();
    }

    fn hold(&self, key: &str) {
        let Some((volume, _)) = key.split_once("/manifest/") else {
            return;
        };
        let mut s = self.state.lock().unwrap();
        if s.open {
            return;
        }
        s.came.push(volume.to_string());
        drop(
            self.changed
                .wait_while(s, |s| !s.open && !s.go.iter().any(|v| v == volume)),
        );
    }
}

impl Bucket for Gate {
    churnfs_object::pass_on! {
        inner: get get_range list_after delete head list_meta get_if_changed put_etag put_if_match
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.hold(key);
        self.inner.put_create_etag(key, data)
    }
}

struct Node {
    agent: Arc<ClusterAgent>,
    shared: Shared,
    /// Each with how many volumes were served when it came.
    events: Arc<Mutex<Vec<(AgentEvent, usize)>>>,
    table: Arc<NsTable>,
    generation: std::cell::Cell<u64>,
}

/// Volumes that nobody has.
fn store(volumes: &[VolumeId]) -> Arc<MemObjectStore> {
    let store = Arc::new(MemObjectStore::new());
    for v in volumes {
        drop(churnfs_object::create_volume(store.clone(), "c", *v, "n0", 4096).unwrap());
    }
    store
}

fn some(n: usize) -> Vec<VolumeId> {
    (0..n).map(|i| test_id(&format!("v{i:03}"))).collect()
}

impl Node {
    fn new(
        bucket: Arc<dyn Bucket>,
        store: &Arc<MemObjectStore>,
        volumes: &[VolumeId],
        max: usize,
        liveness: LivenessPolicy,
    ) -> Node {
        let cfg = ClusterConfig {
            bucket,
            liveness_bucket: Some(store.clone()),
            root: "c".into(),
            node: "n1".into(),
            liveness,
            gc: None,
            grace: Duration::ZERO,
            address_of: Arc::new(|n: &str| n.to_string()),
        };
        let mut shared = Shared::new(placeholder_fs());
        shared.set_max_volumes(max);
        // The tests commit.
        shared.set_txg_interval_ms(PARKED);
        let events = Arc::new(Mutex::new(Vec::new()));
        let (ev, slots) = (Arc::clone(&events), Arc::clone(&shared.slots));
        let report = move |e| ev.lock().unwrap().push((e, slots.len()));
        let agent = ClusterAgent::new(cfg, &mut shared, report).unwrap();
        let junctions = volumes.iter().map(|v| Junction {
            name: format!("j-{v}"),
            uuid: *v,
            number: 0,
        });
        let ns = NamespaceLog::new(store.clone(), "c").unwrap();
        ns.update(|js| {
            js.extend(junctions.clone());
            Ok(())
        })
        .unwrap();
        Node {
            agent,
            shared,
            events,
            table: ns.table().unwrap(),
            generation: 0.into(),
        }
    }

    fn plain(store: &Arc<MemObjectStore>, volumes: &[VolumeId], max: usize) -> Node {
        Node::new(
            store.clone(),
            store,
            volumes,
            max,
            LivenessPolicy::default(),
        )
    }

    /// The next decision: these volumes are this node's.
    fn assign(&self, volumes: &[VolumeId]) -> Control {
        self.generation.set(self.generation.get() + 1);
        let control = Control {
            generation: self.generation.get(),
            controller: "n0".into(),
            assignments: volumes.iter().map(|v| (*v, "n1".to_string())).collect(),
            ..Control::default()
        };
        *self.agent.control.lock().unwrap() = Some(Arc::new(control.clone()));
        control
    }

    fn act(&self, control: &Control) -> std::io::Result<()> {
        self.agent.act(&self.table, Some(control))
    }

    /// Act until the node has so many volumes.
    fn serve(&self, control: &Control, n: usize) {
        wait_for("the volumes are not served", || {
            self.act(control).unwrap();
            self.shared.slots.len() == n
        });
        assert_eq!(self.agent.owned_volumes().len(), n);
    }

    fn queued(&self) -> usize {
        self.agent.takeovers.lock().unwrap().queued()
    }

    fn running(&self) -> usize {
        self.agent.takeovers.lock().unwrap().running.len()
    }

    /// The events but for those of takeovers.
    fn said(&self) -> Vec<(AgentEvent, usize)> {
        let events = self.events.lock().unwrap();
        let other = events.iter();
        let other = other.filter(|(e, _)| !matches!(e, AgentEvent::Acquired { .. }));
        other.cloned().collect()
    }

    fn notes(&self, text: &str) -> usize {
        let has = |e: &AgentEvent| matches!(e, AgentEvent::Note(m) if m.contains(text));
        self.said().iter().filter(|(e, _)| has(e)).count()
    }

    /// Somebody else opens `vol`, and this node learns it from its next commit.
    fn fence(&self, store: &Arc<MemObjectStore>, vol: VolumeId) {
        churnfs_object::open_volume(store.clone(), "c", vol, "tool").unwrap();
        let slot = self.shared.slots.get(&vol.0).unwrap();
        let mut fs = slot.fs.write().unwrap();
        fs.create(1, b"late", 0o644, 0, 0).unwrap();
        assert!(fs.commit().is_err());
    }

    fn stop(&self) {
        let _ = self.agent.lease().stop();
    }
}

/// One round begins with as many takeovers as there is room for.
#[test]
fn a_node_takes_all_that_it_may_at_once() {
    let volumes = some(20);
    let store = store(&volumes);
    let n1 = Node::plain(&store, &volumes, 20);
    let c = n1.assign(&volumes);
    n1.act(&c).unwrap();
    assert_eq!(n1.queued(), 0);
    n1.serve(&c, 20);
    assert_eq!(n1.agent.owned_volumes(), volumes);
    assert!(volumes.iter().all(|v| n1.agent.owns(*v)));
    wait_for("a takeover still runs", || n1.running() == 0);
    assert_eq!(n1.said(), []);
    n1.stop();

    // More than it may have.
    let store = self::store(&volumes);
    let n1 = Node::plain(&store, &volumes, 5);
    let c = n1.assign(&volumes);
    n1.serve(&c, 5);
    for _ in 0..3 {
        n1.act(&c).unwrap();
        assert_eq!((n1.shared.slots.len(), n1.queued()), (5, 15));
    }
    let text = "20 volumes are assigned to this node, which serves at most 5";
    assert_eq!(n1.notes(text), 1);
    let c = n1.assign(&volumes);
    n1.act(&c).unwrap();
    n1.act(&c).unwrap();
    assert_eq!(n1.notes(text), 2, "once for each decision");
    assert_eq!(n1.said().len(), 2);
    n1.stop();
}

/// Of many volumes only so many are taken over at a time. The next one is that for
/// which a client waits.
#[test]
fn a_client_does_not_wait_for_volumes_of_others() {
    let volumes = some(300);
    let store = store(&volumes);
    let gate = Gate::new(store.clone());
    let n1 = Node::new(
        gate.clone(),
        &store,
        &volumes,
        1000,
        LivenessPolicy::default(),
    );
    let c = n1.assign(&volumes);
    n1.act(&c).unwrap();
    wait_for("not all have begun", || gate.came() == TAKEOVERS);
    n1.act(&c).unwrap();
    assert_eq!((n1.running(), n1.queued()), (TAKEOVERS, 300 - TAKEOVERS));
    // Nobody can make the queue longer.
    let last = volumes[299];
    n1.agent.hurry(test_id("unknown"));
    n1.agent.hurry(volumes[0]);
    n1.agent.hurry(last);
    n1.agent.hurry(last);
    assert_eq!(n1.queued(), 300 - TAKEOVERS);
    gate.change(|s| s.go.push(s.came[7].clone()));
    wait_for("no other one has begun", || gate.came() > TAKEOVERS);
    let next = gate.state.lock().unwrap().came[TAKEOVERS].clone();
    assert!(next.ends_with(&last.to_string()), "{next}");
    assert_eq!(gate.came(), TAKEOVERS + 1);
    gate.change(|s| s.open = true);
    n1.serve(&c, 300);
    wait_for("a takeover still runs", || n1.running() == 0);
    n1.stop();
}

/// A volume that cannot be opened keeps none of the others waiting.
#[test]
fn a_damaged_volume_is_the_only_one_that_is_not_served() {
    let volumes = some(5);
    let store = store(&volumes);
    let n1 = Node::plain(&store, &volumes, 5);
    let dir = VolumeKeys::new("c", volumes[2]).unwrap().manifest_dir();
    let newest = store.list_after(&dir, None).unwrap().pop().unwrap();
    store.put(&newest, b"junk".to_vec()).unwrap();
    let c = n1.assign(&volumes);
    let mut errors = Vec::new();
    wait_for("the others are not served", || {
        errors.extend(n1.act(&c).err().map(|e| e.to_string()));
        for r in n1.agent.retry.lock().unwrap().values_mut() {
            r.at = Instant::now();
        }
        n1.shared.slots.len() == 4 && !errors.is_empty()
    });
    n1.act(&c).unwrap();
    assert!(!n1.agent.owns(volumes[2]));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains(&volumes[2].to_string()), "{errors:?}");
    assert_eq!(n1.said(), []);
    n1.stop();
}

/// A takeover fails after its volume was given to another node. This node does not try
/// again, since it would have to hand the volume over at once, and end for that.
#[test]
fn a_volume_of_another_node_is_not_tried_again() {
    let volumes = some(2);
    let store = store(&volumes);
    let n1 = Node::plain(&store, &volumes, 2);
    let c = n1.assign(&volumes[1..]);
    n1.serve(&c, 1);
    let failed = Err(std::io::Error::other("no answer"));
    assert!(n1.agent.acquire_ended(volumes[0], failed).is_err());
    for r in n1.agent.retry.lock().unwrap().values_mut() {
        r.at = Instant::now();
    }
    for _ in 0..3 {
        n1.act(&c).unwrap();
        wait_for("a takeover still runs", || n1.running() == 0);
    }
    assert!(n1.agent.retry.lock().unwrap().is_empty());
    assert_eq!(n1.agent.owned_volumes(), volumes[1..]);
    n1.stop();
}

/// The lease names the volumes that are lost, and nobody looks at the others.
#[test]
fn volumes_that_are_lost_are_reported_together() {
    let volumes = some(4);
    let store = store(&volumes);
    let n1 = Node::plain(&store, &volumes, 4);
    n1.serve(&n1.assign(&volumes), 4);
    for v in [volumes[1], volumes[3]] {
        n1.fence(&store, v);
    }
    let mut lost = n1.agent.lease().take_lost();
    lost.sort_unstable();
    assert_eq!(lost, [volumes[1], volumes[3]]);
    n1.agent.ask.lock().unwrap().extend(lost);
    n1.agent.round().unwrap();
    let fenced = |volume| (AgentEvent::Fenced { volume }, 2);
    assert_eq!(n1.said(), [fenced(volumes[1]), fenced(volumes[3])]);
    assert!(n1.agent.is_done());
    assert_eq!(n1.agent.owned_volumes(), [volumes[0], volumes[2]]);
    for v in [volumes[0], volumes[2]] {
        assert!(n1.shared.slots.get(&v.0).unwrap().serving());
    }
    n1.stop();
}

/// The lease names a volume before the takeover has put it where the rounds find
/// it.
#[test]
fn a_volume_that_is_lost_at_once_is_found() {
    let volumes = some(1);
    let store = store(&volumes);
    let n1 = Node::plain(&store, &volumes, 2);
    n1.serve(&n1.assign(&volumes), 1);
    n1.fence(&store, volumes[0]);
    let owned = n1.agent.owned.lock().unwrap().remove(&volumes[0]).unwrap();
    let lost = n1.agent.lease().take_lost();
    n1.agent.ask.lock().unwrap().extend(lost);
    assert!(!n1.agent.has_lost());
    n1.agent.now_owned(volumes[0], owned);
    n1.agent.round().unwrap();
    let volume = volumes[0];
    assert!(n1.said().contains(&(AgentEvent::Fenced { volume }, 0)));
    n1.stop();
}

/// The store takes the last manifest of a volume that moves, and the answer is lost.
/// Another volume moves without trouble in the same round. Both arrive, and nothing
/// is lost.
#[test]
fn a_move_in_doubt_does_not_hold_up_another_one() {
    let volumes = some(3);
    let store = store(&volumes);
    let net = Arc::new(FaultBucket::new(store.clone()));
    let n1 = Node::new(net.clone(), &store, &volumes, 3, LivenessPolicy::default());
    n1.serve(&n1.assign(&volumes), 3);
    let slots: Vec<_> = volumes
        .iter()
        .map(|v| n1.shared.slots.get(&v.0).unwrap())
        .collect();
    for slot in &slots {
        let mut fs = slot.fs.write().unwrap();
        fs.create(1, b"f", 0o644, 0, 0).unwrap();
        fs.commit().unwrap();
    }
    let mut c = n1.assign(&volumes);
    for v in &volumes[..2] {
        c.assignments.insert(*v, "n2".into());
        c.moving.insert(*v);
    }
    let dir = VolumeKeys::new("c", volumes[0]).unwrap().manifest_dir();
    // Nothing else is to be committed, so this is the one that names n2. The store
    // does not answer the question what became of it either.
    net.fail_nth(BucketOp::PutCreate, &dir, 1, Fault::After);
    for op in [BucketOp::Get, BucketOp::List, BucketOp::Head] {
        net.fail_nth(op, &dir, 1, Fault::Before);
    }
    n1.act(&c).unwrap();
    let released = |volume, served| {
        (
            AgentEvent::Released {
                volume,
                to: "n2".into(),
            },
            served,
        )
    };
    assert_eq!(n1.said().last(), Some(&released(volumes[1], 2)));
    assert_eq!(n1.notes("the move may already be visible"), 1);
    let (doubt, stays) = (&slots[0], &slots[2]);
    assert!(!doubt.serving() && stays.serving() && n1.agent.is_done());
    assert!(n1.agent.ask.lock().unwrap().contains(&volumes[0]));
    // The sync thread, or the last commit of this process, finds out.
    net.heal();
    doubt.fs.write().unwrap().commit().unwrap();
    assert!(doubt.volume().unwrap().handed_off());
    assert!(n1.agent.has_lost());
    assert_eq!(n1.said().last(), Some(&released(volumes[0], 1)));
    for v in &volumes[..2] {
        let bucket: Arc<dyn Bucket> = store.clone();
        let (fs, _) = churnfs_object::open_volume_read_only(bucket, "c", *v, None).unwrap();
        assert!(fs.lookup(1, b"f").unwrap().is_some());
    }
    n1.stop();
}

/// All places are taken by volumes whose owner is alive. One of them makes room for
/// a volume that is free, and waits for its next turn.
#[test]
fn volumes_that_others_have_do_not_block_the_queue() {
    let volumes = some(TAKEOVERS + 1);
    let store = store(&volumes);
    let bucket: Arc<dyn Bucket> = store.clone();
    let policy = LivenessPolicy {
        interval: Duration::from_millis(500),
        stale_after: Duration::from_millis(2000),
        margin: Duration::from_millis(500),
    };
    let n0 = NodeLease::start(bucket.clone(), "c", "n0", policy.clone()).unwrap();
    let held: Vec<_> = volumes[..TAKEOVERS]
        .iter()
        .map(|v| acquire_volume(&bucket, "c", *v, &n0, |_| {}).unwrap())
        .collect();
    let n1 = Node::new(bucket, &store, &volumes, 1000, policy);
    let c = n1.assign(&volumes);
    let free = volumes[TAKEOVERS];
    let mut errors = Vec::new();
    wait_for("the free volume is not served", || {
        errors.extend(n1.act(&c).err().map(|e| e.to_string()));
        n1.agent.owns(free)
    });
    // Unless this machine was so slow that n0 lost its session.
    if !n0.is_replaced() {
        assert!(errors[0].contains("its owner is alive"), "{errors:?}");
        assert!(!n1.agent.retry.lock().unwrap().is_empty());
    }
    n1.agent.stop();
    n1.stop();
    wait_for("a takeover still runs", || n1.running() == 0);
    drop(held);
    let _ = n0.stop();
}
