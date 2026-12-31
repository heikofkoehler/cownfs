//! A simulated cluster: many `ClusterAgent`s in one process on an in-memory
//! store that counts their requests. It answers what a cluster costs per
//! round, for more nodes and volumes than containers could show.
//!
//! No listener, no NFS client and no waiting: the liveness interval is an
//! hour, so no lease thread beats a second time, and the test itself runs
//! `lease().round()` and `round()` of one node after the other. That is one
//! simulated round. Only the failover test at the end uses real, short
//! times.
//!
//! The counts of a cluster at rest are asserted exactly. A change that adds
//! a request per volume must show here; whoever changes the cost changes
//! [`Cost`] in the same pull request.

#[path = "../../churnfs-object/tests/scale_common/mod.rs"]
mod scale_common;

use std::collections::BTreeMap;
use std::fmt::Write;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use churnfs_nfs::cluster::{placeholder_fs, AgentEvent, ClusterAgent, ClusterConfig};
use churnfs_nfs::server::Shared;
use churnfs_object::namespace::{ControlLog, NamespaceLog};
use churnfs_object::{
    create_volume, set_log_backend, Bucket, BucketOp, GcPolicy, LivenessPolicy, VolumeKeys,
};
use scale_common::{Cluster, CountingBucket, Kind, Op, Tally};

const ROOT: &str = "c";
const HOUR: Duration = Duration::from_secs(3600);
/// What one request takes in virtual time.
const DELAY: Duration = Duration::from_millis(20);

/// Requests of one round of a cluster at rest, as the code is today, for N
/// nodes and V volumes. A node owns o = 1 volume, or none (o = 0):
///
/// - `lease().round()`: 1 heartbeat, and for the volume it owns 2 HEAD
///   (the next manifest, missing, and its own).
/// - `round()`: the next control entry and the next namespace entry 1 each
///   (both missing), all heartbeats 1 + N; then twice for every volume (`publish_owners`
///   before and after acting) its newest manifest 2 and the heartbeat of its
///   owner 1, except for the volume it owns, where the heartbeat is not read.
/// - The controller also reads every manifest (2V).
///
/// A node: 3 + N + 6V - 2o + 1 + 2o, so owning a volume makes no difference.
/// Work items that lower this: 3.8 and 3.26 (nothing per volume at rest).
#[derive(Debug, PartialEq, Eq)]
struct Cost {
    node: u64,
    controller: u64,
    cluster: u64,
}

impl Cost {
    fn today(nodes: u64, volumes: u64) -> Self {
        let node = 4 + nodes + 6 * volumes;
        let extra = 2 * volumes;
        Cost {
            node,
            controller: node + extra,
            cluster: nodes * node + extra,
        }
    }
}

/// Run `f`, but fail with the name of the step if it takes longer than
/// `limit`. Waiting for a volume that is still held sleeps for half an
/// interval, which is half an hour here.
fn within<T: Send + 'static>(
    limit: Duration,
    step: &str,
    f: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (tx, rx) = mpsc::channel();
    let h = std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    match rx.recv_timeout(limit) {
        Ok(v) => v,
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("step '{step}' did not end in {limit:?}"),
        Err(mpsc::RecvTimeoutError::Disconnected) => resume_unwind(h.join().unwrap_err()),
    }
}

struct Node {
    name: String,
    agent: Arc<ClusterAgent>,
    bucket: Arc<CountingBucket>,
    events: Arc<Mutex<Vec<AgentEvent>>>,
}

impl Node {
    fn step(&self) {
        let agent = Arc::clone(&self.agent);
        within(
            Duration::from_secs(30),
            &format!("round of {}", self.name),
            move || {
                agent.lease().round();
                agent.round().expect("round");
            },
        );
    }
}

/// Requests per node, operation, kind and volume. Without the bytes: the
/// sequence number in a heartbeat may get one digit longer.
type Requests = BTreeMap<scale_common::Key, u64>;

struct Sim {
    cluster: Cluster,
    nodes: Vec<Node>,
}

impl Sim {
    /// All nodes have beaten once, and no node owns a volume yet.
    fn new(nodes: usize, volumes: usize) -> Self {
        // No leases and no commits in the background: see the module docs.
        let rest = LivenessPolicy {
            interval: HOUR,
            stale_after: HOUR,
            margin: Duration::from_secs(5),
        };
        Self::with_policy(nodes, volumes, rest)
    }

    fn with_policy(nodes: usize, volumes: usize, liveness: LivenessPolicy) -> Self {
        set_log_backend(None);
        let mut sim = Sim {
            cluster: Cluster::new(ROOT, DELAY),
            nodes: Vec::new(),
        };
        for v in 0..volumes {
            sim.add_volume(v);
        }
        for n in 0..nodes {
            let name = format!("n{n:02}");
            let bucket = sim.cluster.node(&name);
            let events = Arc::new(Mutex::new(Vec::new()));
            let ev = Arc::clone(&events);
            let mut shared = Shared::new(placeholder_fs());
            shared.set_txg_interval_ms(HOUR.as_millis() as u64);
            let cfg = ClusterConfig {
                bucket: bucket.clone(),
                liveness_bucket: None,
                root: ROOT.into(),
                node: name.clone(),
                liveness: liveness.clone(),
                gc: Some(GcPolicy {
                    orphan_scan_interval: HOUR,
                    idle_commit_interval: HOUR,
                    // The first pass comes at any time within the hour, and
                    // would ask for the sizes of the segments.
                    compact_live_percent: 0,
                    ..GcPolicy::default()
                }),
                grace: Duration::ZERO,
                address_of: Arc::new(|n: &str| format!("addr-{n}")),
            };
            let agent = ClusterAgent::new(cfg, &mut shared, move |e| ev.lock().unwrap().push(e))
                .expect("start node");
            sim.nodes.push(Node {
                name,
                agent,
                bucket,
                events,
            });
        }
        sim
    }

    /// Make a volume and its junction, uncounted.
    fn add_volume(&self, v: usize) {
        let store = self.cluster.store();
        let vol = format!("v{v:02}");
        create_volume(Arc::clone(&store), ROOT, &vol, "mkfs", 4096).unwrap();
        let ns = NamespaceLog::new(Arc::clone(&store), ROOT).unwrap();
        ns.add(&store, ROOT, &format!("j{v:02}"), &vol).unwrap();
    }

    fn round(&self) {
        for n in &self.nodes {
            n.step();
        }
    }

    /// Run rounds until every node owns a volume or no volume is left, then
    /// two more, so that everyone has seen the result.
    fn settle(&self, volumes: usize) {
        let want = volumes.min(self.nodes.len());
        let owned = || {
            let owns = |n: &&Node| n.agent.owned_volume().is_some();
            self.nodes.iter().filter(owns).count()
        };
        for _ in 0..6 {
            if owned() == want {
                break;
            }
            self.round();
        }
        if owned() != want {
            let mut events = String::new();
            for n in &self.nodes {
                writeln!(events, "{}: {:?}", n.name, n.events.lock().unwrap()).unwrap();
            }
            panic!("{} of {want} volumes placed:\n{events}", owned());
        }
        self.round();
        self.round();
    }

    /// Count what `f` causes. Returns the counts and their table.
    fn measure(&self, f: impl FnOnce()) -> (Requests, String) {
        let counts = self.cluster.counts();
        counts.reset();
        f();
        let requests = counts
            .snapshot()
            .into_iter()
            .map(|(k, t)| (k, t.requests))
            .collect();
        (requests, counts.table())
    }

    /// The controller, from the control log.
    fn controller(&self) -> String {
        let log = ControlLog::new(self.cluster.store(), ROOT).unwrap();
        log.head().unwrap().expect("a decision").controller
    }

    /// Measure two rounds, one at a time. They must be equal, or the cluster
    /// is not at rest. The counts of the second are left in place.
    fn idle_round(&self) -> String {
        let first = self.measure(|| self.round());
        let second = self.measure(|| self.round());
        assert_same(&first, &second);
        second.1
    }

    /// End the lease threads. They sleep for the rest of their hour and do
    /// not hold the lease meanwhile, so nothing waits for them.
    fn stop(self) {
        for n in &self.nodes {
            n.bucket.faults().heal();
            n.agent.lease().stop().unwrap();
        }
    }
}

fn assert_same(a: &(Requests, String), b: &(Requests, String)) {
    assert!(
        a.0 == b.0,
        "not at rest: two rounds differ\nfirst:\n{}\nsecond:\n{}",
        a.1,
        b.1
    );
}

/// Settle a cluster of this size and check every count of a round at rest.
/// Returns the largest count of a node that is not the controller.
fn check_idle_cost(nodes: usize, volumes: usize) -> u64 {
    let sim = Sim::new(nodes, volumes);
    sim.settle(volumes);
    let table = sim.idle_round();
    let counts = sim.cluster.counts();
    let (n, v) = (nodes as u64, volumes as u64);
    let want = Cost::today(n, v);
    let what = format!("{nodes} nodes, {volumes} volumes");

    let controller = sim.controller();
    let per_node = counts.per_node();
    assert_eq!(per_node.len(), nodes, "{what}: nodes that sent requests");
    let mut largest = 0;
    for (node, t) in &per_node {
        let expected = if *node == controller {
            want.controller
        } else {
            largest = largest.max(t.requests);
            want.node
        };
        assert_eq!(t.requests, expected, "{what}: {node}\n{table}");
        assert_eq!(counts.virtual_time(node), DELAY * expected as u32);
    }
    let all = counts.total(|_| true);
    assert_eq!(all.requests, want.cluster, "{what}: cluster\n{table}");

    // Per volume: its manifest, read 2 x 2 times by every node, twice more
    // by the controller, and twice by its owner's liveness round.
    let owned: Vec<String> = sim
        .nodes
        .iter()
        .filter_map(|n| n.agent.owned_volume())
        .collect();
    assert_eq!(owned.len(), nodes.min(volumes));
    for i in 0..volumes {
        let vol = format!("v{i:02}");
        let of_volume = |k: &scale_common::Key| k.volume.as_ref() == Some(&vol);
        let expected = 4 * n + 2 + if owned.contains(&vol) { 2 } else { 0 };
        assert_eq!(
            counts.total(of_volume).requests,
            expected,
            "{what}: {vol}\n{table}"
        );
        let manifest = counts.total(|k| of_volume(k) && k.kind == Kind::Manifest);
        assert_eq!(manifest.requests, expected, "{what}: {vol}\n{table}");
    }

    // At rest a node writes its heartbeat and nothing else.
    let writes = counts.total(|k| matches!(k.op, Op::PutCreate | Op::Put | Op::Delete));
    let beats = counts.total(|k| k.op == Op::Put && k.kind == Kind::Heartbeat);
    assert_eq!((writes, beats.requests), (beats, n), "{what}\n{table}");
    assert_eq!(
        counts.total(|k| k.kind == Kind::Other),
        Tally::default(),
        "{what}: keys the count does not know\n{table}"
    );
    println!(
        "{what}: {} requests per node, {} for the controller, {} in all; {:?} per round of a \
         node at {DELAY:?} per request\n{}",
        want.node,
        want.controller,
        all.requests,
        DELAY * want.node as u32,
        if nodes <= 4 { &table } else { "" }
    );
    sim.stop();
    largest
}

#[test]
fn idle_requests_per_node_and_volume() {
    // The formulas in numbers.
    let cost = |node, controller, cluster| Cost {
        node,
        controller,
        cluster,
    };
    assert_eq!(Cost::today(4, 3), cost(26, 32, 110));
    assert_eq!(Cost::today(4, 6), cost(44, 56, 188));

    let three = check_idle_cost(4, 3);
    // More volumes than nodes: the last two are served by nobody.
    let six = check_idle_cost(4, 6);
    check_idle_cost(8, 6);
    // Every volume costs every node 6 requests a round.
    assert_eq!(six - three, 6 * 3);
}

/// Takes about a second in a debug build.
#[test]
fn idle_requests_50_nodes_50_volumes() {
    check_idle_cost(50, 50);
}

/// The target. False today: item 3.26 (one lease per node) makes it true and
/// removes the `ignore`.
#[test]
#[ignore = "target of item 3.26, fails today"]
fn idle_cost_does_not_depend_on_volumes() {
    let largest = |volumes| {
        let sim = Sim::new(4, volumes);
        sim.settle(volumes);
        sim.idle_round();
        let per_node = sim.cluster.counts().per_node();
        sim.stop();
        per_node.values().map(|t| t.requests).max()
    };
    assert_eq!(largest(3), largest(6), "requests of the busiest node");
}

/// One call of each kind, and the whole table.
#[test]
fn the_counter_counts() {
    let cluster = Cluster::new(ROOT, DELAY);
    let (counts, store) = (cluster.counts(), cluster.store());
    for i in 0..2500 {
        store
            .put(&format!("c/cluster/nodes/n{i:04}"), vec![])
            .unwrap();
    }
    assert!(counts.snapshot().is_empty(), "the store itself counts");

    let (a, b) = (cluster.node("a"), cluster.node("b"));
    let vol = VolumeKeys::new(ROOT, "x").unwrap();
    let seg = vol.segment(1, 2);
    a.put_create(&seg, vec![0; 100]).unwrap();
    a.put_create(&seg, vec![0; 7]).unwrap_err();
    assert_eq!(a.get_range(&seg, 10, 30).unwrap().unwrap().len(), 30);
    assert_eq!(a.get(&vol.manifest(1)).unwrap(), None);
    a.put(&vol.pin("a").unwrap(), vec![1; 5]).unwrap();
    a.delete(&vol.handoff_state(3)).unwrap();
    a.put("c/cluster/ctl/1", vec![1; 9]).unwrap();
    assert_eq!(a.get("c/cluster/ctl/1").unwrap().unwrap().len(), 9);
    assert!(a.list_after("c/cluster/ns", None).unwrap().is_empty());
    assert_eq!(b.list_after("c/cluster/nodes", None).unwrap().len(), 2500);
    b.get("c/new/thing").unwrap();
    b.get("other/cluster/ns/1").unwrap();
    b.faults().set_down(true);
    b.get("c/cluster/nodes/n0001").unwrap_err();
    b.list_after(&vol.manifest_dir(), None).unwrap_err();

    // The calls with ETags, and a batch delete of 2,001 keys.
    let c = cluster.node("c");
    let pin = vol.pin("c").unwrap();
    let v1 = c.put_create_etag(&pin, vec![1; 3]).unwrap();
    let v2 = c.put_if_match(&pin, vec![2; 4], &v1).unwrap();
    c.put_if_match(&pin, vec![3; 4], &v1).unwrap_err();
    c.put_etag(&pin, vec![4; 5]).unwrap();
    let new = c.head(&pin).unwrap().unwrap().etag;
    c.get_if_changed(&pin, Some(&v2)).unwrap();
    c.get_if_changed(&pin, Some(&new)).unwrap();
    assert_eq!(c.list_meta("c/cluster/nodes", None).unwrap().len(), 2500);
    let segs: Vec<String> = (0..2001).map(|i| vol.segment(1, i)).collect();
    assert_eq!(c.delete_many(&segs).len(), 2001);
    assert!(c.delete_many(&[]).is_empty());

    let got: Vec<_> = counts
        .snapshot()
        .into_iter()
        .map(|(k, t)| {
            let sums = (t.requests, t.bytes_up, t.bytes_down);
            (k.node, k.op, k.kind, k.volume, sums)
        })
        .collect();
    let row = |node: &str, op, kind, vol: Option<&str>, sums: (u64, u64, u64)| {
        (node.to_string(), op, kind, vol.map(str::to_string), sums)
    };
    let x = Some("x");
    let want = vec![
        row("a", Op::PutCreate, Kind::Segment, x, (2, 107, 0)),
        row("a", Op::Put, Kind::CtlLog, None, (1, 9, 0)),
        row("a", Op::Put, Kind::Pins, x, (1, 5, 0)),
        row("a", Op::Get, Kind::CtlLog, None, (1, 0, 9)),
        row("a", Op::Get, Kind::Manifest, x, (1, 0, 0)),
        row("a", Op::GetRange, Kind::Segment, x, (1, 0, 30)),
        row("a", Op::List, Kind::NsLog, None, (1, 0, 0)),
        row("a", Op::Delete, Kind::State, x, (1, 0, 0)),
        row("b", Op::Get, Kind::Heartbeat, None, (1, 0, 0)),
        row("b", Op::Get, Kind::Other, None, (2, 0, 0)),
        // 2,500 keys of 21 bytes in 3 pages.
        row("b", Op::List, Kind::Heartbeat, None, (3, 0, 2500 * 21)),
        row("b", Op::List, Kind::Manifest, x, (1, 0, 0)),
        row("c", Op::PutCreate, Kind::Pins, x, (1, 3, 0)),
        row("c", Op::Put, Kind::Pins, x, (1, 5, 0)),
        // The second is answered "unchanged".
        row("c", Op::Get, Kind::Pins, x, (2, 0, 5)),
        row("c", Op::List, Kind::Heartbeat, None, (3, 0, 2500 * 21)),
        row("c", Op::Head, Kind::Pins, x, (1, 0, 0)),
        row("c", Op::PutIfMatch, Kind::Pins, x, (2, 8, 0)),
        row("c", Op::DeleteMany, Kind::Segment, x, (3, 0, 0)),
    ];
    assert_eq!(got, want, "\n{}", counts.table());
    assert_eq!(counts.per_node()["b"].requests, 7);
    assert_eq!(counts.virtual_time("b"), DELAY * 7);
}

/// The message of a panic in `f`.
fn panic_of(f: impl FnOnce()) -> String {
    let e = catch_unwind(AssertUnwindSafe(f)).expect_err("no panic");
    match e.downcast::<String>() {
        Ok(s) => *s,
        Err(e) => e.downcast::<&str>().expect("a message").to_string(),
    }
}

#[test]
fn a_change_between_rounds_is_not_rest() {
    let sim = Sim::new(4, 2);
    sim.settle(2);
    let first = sim.measure(|| sim.round());
    let second = sim.measure(|| {
        sim.nodes[0].step();
        sim.add_volume(2);
        for n in &sim.nodes[1..] {
            n.step();
        }
    });
    let msg = panic_of(|| assert_same(&first, &second));
    assert!(msg.starts_with("not at rest"), "{msg}");
    assert!(msg.contains("first:") && msg.contains("second:"), "{msg}");
    sim.stop();
}

#[test]
fn a_step_that_hangs_is_named() {
    let msg = panic_of(|| {
        within(Duration::from_millis(50), "round of n07", || {
            std::thread::sleep(Duration::from_secs(60))
        })
    });
    assert!(msg.contains("round of n07"), "{msg}");
    // A panic inside comes through unchanged.
    let msg = panic_of(|| within(Duration::from_secs(30), "x", || panic!("own words")));
    assert_eq!(msg, "own words");
}

/// Virtual time against a store that is really slow.
#[test]
fn virtual_time_is_not_more_than_real_time() {
    let sim = Sim::new(3, 2);
    sim.settle(2);
    // This store sleeps for a quarter of what the model charges.
    let delay = DELAY / 4;
    for n in &sim.nodes {
        for op in [
            BucketOp::PutCreate,
            BucketOp::Put,
            BucketOp::Get,
            BucketOp::GetRange,
            BucketOp::List,
            BucketOp::Delete,
            BucketOp::Head,
            BucketOp::PutIfMatch,
            BucketOp::DeleteMany,
        ] {
            n.bucket.faults().set_delay(op, delay);
        }
    }
    let counts = sim.cluster.counts();
    counts.reset();
    for n in &sim.nodes {
        let t0 = Instant::now();
        n.step();
        let real = t0.elapsed();
        let charged = counts.virtual_time(&n.name) / 4;
        assert!(charged >= delay * 10, "{}: {charged:?}", n.name);
        assert!(real >= charged, "{}: {real:?} < {charged:?}", n.name);
    }
    sim.stop();
}

/// A node that loses the store costs a takeover of its volume and nothing
/// else. With real times, so without exact counts.
#[test]
fn failover_touches_only_the_lost_volume() {
    let policy = LivenessPolicy {
        interval: Duration::from_millis(50),
        stale_after: Duration::from_millis(400),
        margin: Duration::from_millis(200),
    };
    let sim = Sim::with_policy(3, 2, policy.clone());
    sim.settle(2);
    let owner_of = |vol: &str| {
        let owns = |n: &&Node| n.agent.owned_volume().as_deref() == Some(vol);
        sim.nodes.iter().find(owns).expect("owner").name.clone()
    };
    // Lose the volume of a node that is not the controller.
    let controller = sim.controller();
    let (lost, kept) = if owner_of("v00") == controller {
        ("v01", "v00")
    } else {
        ("v00", "v01")
    };
    let dead = owner_of(lost);
    assert_ne!(dead, controller);
    let (gone, alive): (Vec<&Node>, Vec<&Node>) = sim.nodes.iter().partition(|n| n.name == dead);
    let taker = alive
        .iter()
        .find(|n| n.agent.owned_volume().is_none())
        .expect("a node without a volume");

    gone[0].bucket.faults().set_down(true);
    let counts = sim.cluster.counts();
    counts.reset();
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut rounds = 0;
    while taker.agent.owned_volume().is_none() {
        assert!(Instant::now() < deadline, "nobody took {lost} over");
        for n in &alive {
            n.step();
        }
        rounds += 1;
        std::thread::sleep(policy.interval);
    }
    assert_eq!(taker.agent.owned_volume().as_deref(), Some(lost));

    let table = counts.table();
    let of =
        |f: &dyn Fn(&scale_common::Key) -> bool| counts.total(|k| k.node != dead && f(k)).requests;
    let vol = |k: &scale_common::Key, v: &str| k.volume.as_deref() == Some(v);
    // The decision and the takeover.
    assert!(of(&|k| k.op == Op::PutCreate && k.kind == Kind::CtlLog) >= 1);
    assert!(of(&|k| k.op == Op::PutCreate && vol(k, lost)) >= 1);
    // The other volume: nothing written, no data read, and its manifest
    // listed as often as at rest (twice a round, by the controller 3 times).
    assert_eq!(
        of(&|k| vol(k, kept) && (k.kind != Kind::Manifest || k.op == Op::PutCreate)),
        0,
        "\n{table}"
    );
    let lists = of(&|k| vol(k, kept) && k.op == Op::List);
    assert!(lists <= 5 * rounds, "{lists} in {rounds} rounds\n{table}");
    // And nothing was written but heartbeats, the decision and the lost volume.
    let writes = of(&|k| {
        matches!(k.op, Op::PutCreate | Op::Put | Op::Delete)
            && !matches!(k.kind, Kind::Heartbeat | Kind::CtlLog)
            && !vol(k, lost)
    });
    assert_eq!(writes, 0, "\n{table}");
    assert_eq!(of(&|k| k.kind == Kind::Other), 0, "\n{table}");
    sim.stop();
}
