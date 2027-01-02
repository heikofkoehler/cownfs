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
use churnfs_nfs::server::{Shared, PARKED};
use churnfs_object::keys::test_id;
use churnfs_object::namespace::{ControlLog, Junction, NamespaceLog};
use churnfs_object::{
    create_volume, Bucket, BucketOp, GcPolicy, LivenessPolicy, VolumeId, VolumeKeys,
};
use scale_common::{Cluster, CountingBucket, Kind, Op, Tally};

const ROOT: &str = "c";
const HOUR: Duration = Duration::from_secs(3600);
/// What one request takes in virtual time.
const DELAY: Duration = Duration::from_millis(20);

/// Requests of one round of a cluster at rest, for N nodes and V volumes. A
/// node owns o volumes, or none (o = 0):
///
/// - `lease().round()`: 1 beat, which covers all its volumes.
/// - `round()`: the next control entry and the next namespace entry (both
///   missing), the table of nodes (unchanged) and the controller's session,
///   1 each.
/// - The controller does not read its own session like that, but lists all
///   sessions (1 for up to 1,000) and reads each that has beaten (N).
///
/// Nothing depends on V or o, and only the controller's count on N.
#[derive(Debug, PartialEq, Eq)]
struct Cost {
    owner: u64,
    spare: u64,
    /// The controller, if it owns a volume.
    controller: u64,
    cluster: u64,
}

impl Cost {
    fn today(nodes: u64) -> Self {
        let node = 5;
        Cost {
            owner: node,
            spare: node,
            controller: node + nodes,
            cluster: nodes * node + nodes,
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
    /// The volumes that a node may serve.
    most: usize,
}

impl Sim {
    /// All nodes have beaten once, and no node owns a volume yet.
    fn new(nodes: usize, volumes: usize) -> Self {
        Self::with_most(nodes, volumes, 1)
    }

    fn with_most(nodes: usize, volumes: usize, most: usize) -> Self {
        // No leases and no commits in the background: see the module docs.
        let rest = LivenessPolicy {
            interval: HOUR,
            stale_after: HOUR,
            margin: Duration::from_secs(5),
        };
        Self::with_policy(nodes, volumes, most, rest)
    }

    fn with_policy(nodes: usize, volumes: usize, most: usize, liveness: LivenessPolicy) -> Self {
        let mut sim = Sim {
            cluster: Cluster::new(ROOT, DELAY),
            nodes: Vec::new(),
            most,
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
            shared.set_txg_interval_ms(PARKED);
            shared.set_max_volumes(most);
            let cfg = ClusterConfig {
                bucket: bucket.clone(),
                liveness_bucket: None,
                root: ROOT.into(),
                node: name.clone(),
                liveness: liveness.clone(),
                gc: Some(GcPolicy {
                    orphan_scan_interval: HOUR,
                    idle_commit_interval: HOUR,
                    compact_live_percent: 0,
                    // Or commits write pages of the segment table as soon as
                    // the test runs for 30 seconds.
                    merge_after: HOUR,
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
        create_volume(Arc::clone(&store), ROOT, test_id(&vol), "mkfs", 4096).unwrap();
        let ns = NamespaceLog::new(Arc::clone(&store), ROOT).unwrap();
        ns.add(&store, ROOT, &format!("j{v:02}"), test_id(&vol))
            .unwrap();
    }

    /// Add junctions of volumes that do not exist. They sort after the real
    /// ones. Uncounted.
    fn add_junctions(&self, n: usize) {
        let ns = NamespaceLog::new(self.cluster.store(), ROOT).unwrap();
        ns.update(|js| {
            js.extend((0..n).map(|i| Junction {
                name: format!("z{i:06}"),
                uuid: VolumeId((i as u128 + 1).to_be_bytes()),
                number: 0,
            }));
            Ok(())
        })
        .unwrap();
    }

    fn round(&self) {
        for n in &self.nodes {
            n.step();
        }
    }

    /// Run rounds until every node owns as many volumes as it may or no volume is
    /// left, then two more, so that everyone has seen the result.
    fn settle(&self, volumes: usize) {
        let want = volumes.min(self.nodes.len() * self.most);
        let owned = || {
            let owned = |n: &Node| n.agent.owned_volumes().len();
            self.nodes.iter().map(owned).sum::<usize>()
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
    check_idle_cost_with(nodes, volumes, 1)
}

fn check_idle_cost_with(nodes: usize, volumes: usize, most: usize) -> u64 {
    let sim = Sim::with_most(nodes, volumes, most);
    sim.settle(volumes);
    let table = sim.idle_round();
    let counts = sim.cluster.counts();
    let n = nodes as u64;
    let want = Cost::today(n);
    let what = format!("{nodes} nodes, {volumes} volumes");

    let controller = sim.controller();
    let per_node = counts.per_node();
    assert_eq!(per_node.len(), nodes, "{what}: nodes that sent requests");
    let mut largest = 0;
    for (node, t) in &per_node {
        let sim_node = sim.nodes.iter().find(|n| n.name == *node).unwrap();
        let owns = !sim_node.agent.owned_volumes().is_empty();
        let expected = if *node == controller {
            // The first node placed the first volume on itself.
            assert!(owns, "{what}: the controller owns no volume");
            want.controller
        } else {
            largest = largest.max(t.requests);
            if owns {
                want.owner
            } else {
                want.spare
            }
        };
        assert_eq!(t.requests, expected, "{what}: {node}\n{table}");
        assert_eq!(counts.virtual_time(node), DELAY * expected as u32);
    }
    let all = counts.total(|_| true);
    assert_eq!(all.requests, want.cluster, "{what}: cluster\n{table}");

    // Per volume: nothing.
    let owned: Vec<VolumeId> = sim
        .nodes
        .iter()
        .flat_map(|n| n.agent.owned_volumes())
        .collect();
    assert_eq!(owned.len(), (nodes * most).min(volumes));
    for i in 0..volumes {
        let vol = test_id(&format!("v{i:02}")).to_string();
        let of_volume = |k: &scale_common::Key| k.volume.as_ref() == Some(&vol);
        assert_eq!(
            counts.total(of_volume).requests,
            0,
            "{what}: {vol}\n{table}"
        );
    }

    // At rest a node writes its beat and nothing else.
    let writes = counts.total(|k| {
        matches!(
            k.op,
            Op::PutCreate | Op::Put | Op::PutIfMatch | Op::Delete | Op::DeleteMany
        )
    });
    let beats = counts.total(|k| k.op == Op::PutIfMatch && k.kind == Kind::Heartbeat);
    assert_eq!((writes, beats.requests), (beats, n), "{what}\n{table}");
    assert_eq!(
        counts.total(|k| k.kind == Kind::Other),
        Tally::default(),
        "{what}: keys the count does not know\n{table}"
    );
    println!(
        "{what}: {} requests per owner, {} per spare node, {} for the controller, {} in all; \
         {:?} per round of an owner at {DELAY:?} per request\n{}",
        want.owner,
        want.spare,
        want.controller,
        all.requests,
        DELAY * want.owner as u32,
        if nodes <= 4 { &table } else { "" }
    );
    sim.stop();
    largest
}

#[test]
fn idle_requests_per_node_and_volume() {
    // The formulas in numbers.
    let cost = |owner, spare, controller, cluster| Cost {
        owner,
        spare,
        controller,
        cluster,
    };
    assert_eq!(Cost::today(4), cost(5, 5, 9, 24));
    assert_eq!(Cost::today(8), cost(5, 5, 13, 48));
    assert_eq!(Cost::today(50), cost(5, 5, 55, 300));

    let three = check_idle_cost(4, 3);
    // More volumes than nodes: the last two are served by nobody.
    let six = check_idle_cost(4, 6);
    let eight = check_idle_cost(8, 6);
    assert_eq!((three, six, eight), (5, 5, 5));
}

/// Takes about a second in a debug build.
#[test]
fn idle_requests_50_nodes_50_volumes() {
    assert_eq!(check_idle_cost(50, 50), 5);
}

/// A node with 50 volumes costs at rest what a node with one costs.
#[test]
fn idle_requests_with_many_volumes_per_node() {
    assert_eq!(check_idle_cost_with(4, 200, 50), 5);
    // With room for more.
    assert_eq!(check_idle_cost_with(4, 30, 50), 5);
}

/// What a node that is not the controller costs at rest is the same with 3
/// and 100,000 volumes and with 3 and 50 nodes.
#[test]
fn idle_cost_does_not_depend_on_volumes() {
    let largest = |nodes: usize, volumes: usize, more: usize| {
        let sim = Sim::new(nodes, volumes);
        if more > 0 {
            sim.add_junctions(more);
        }
        sim.settle(volumes);
        let table = sim.idle_round();
        let per_node = sim.cluster.counts().per_node();
        let controller = sim.controller();
        // Volumes nobody can take cost nothing, not even for the controller.
        let extra = nodes as u64;
        assert_eq!(per_node[&controller].requests, 5 + extra, "\n{table}");
        sim.stop();
        let others = per_node.iter().filter(|(n, _)| **n != controller);
        others.map(|(_, t)| t.requests).max().unwrap()
    };
    assert_eq!(largest(4, 4, 0), 5);
    assert_eq!(largest(4, 6, 0), 5);
    assert_eq!(largest(3, 3, 100_000), 5);
    assert_eq!(largest(50, 3, 0), 5);
}

/// Prints the time of a round without the liveness checks, which the counts
/// above do not show: `--release -- --ignored --nocapture junctions`.
#[test]
#[ignore = "prints times; run by hand"]
fn time_of_a_round_by_junctions() {
    for more in [1_000, 100_000] {
        let sim = Sim::new(2, 2);
        sim.add_junctions(more);
        sim.settle(2);
        let controller = sim.controller();
        for n in &sim.nodes {
            let start = Instant::now();
            for _ in 0..100 {
                n.agent.round().unwrap();
            }
            let took = start.elapsed() / 100;
            let role = if n.name == controller {
                "controller"
            } else {
                "other"
            };
            println!("{more} junctions, {role}: {took:?} per round");
        }
        sim.stop();
    }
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
    let vol = VolumeKeys::new(ROOT, test_id("x")).unwrap();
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
    let x = test_id("x").to_string();
    let x = Some(x.as_str());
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
    // The controller sends requests side by side.
    let controller = sim.controller();
    for n in sim.nodes.iter().filter(|n| n.name != controller) {
        let t0 = Instant::now();
        n.step();
        let real = t0.elapsed();
        let charged = counts.virtual_time(&n.name) / 4;
        assert!(charged >= delay * 5, "{}: {charged:?}", n.name);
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
    let sim = Sim::with_policy(3, 2, 1, policy.clone());
    sim.settle(2);
    let owner_of = |vol: &str| {
        let owns = |n: &&Node| n.agent.owned_volume() == Some(test_id(vol));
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
    while taker.agent.owned_volume().is_none() {
        assert!(Instant::now() < deadline, "nobody took {lost} over");
        for n in &alive {
            n.step();
        }
        std::thread::sleep(policy.interval);
    }
    assert_eq!(taker.agent.owned_volume(), Some(test_id(lost)));

    let table = counts.table();
    let of =
        |f: &dyn Fn(&scale_common::Key) -> bool| counts.total(|k| k.node != dead && f(k)).requests;
    let vol = |k: &scale_common::Key, v: &str| k.volume == Some(test_id(v).to_string());
    // The decision and the takeover.
    assert!(of(&|k| k.op == Op::PutCreate && k.kind == Kind::CtlLog) >= 1);
    assert!(of(&|k| k.op == Op::PutCreate && vol(k, lost)) >= 1);
    // Nobody asks for the other volume.
    assert_eq!(of(&|k| vol(k, kept)), 0, "\n{table}");
    // The controller reads the lost volume's manifest once, to place it.
    let read = |k: &scale_common::Key, op| k.node == controller && vol(k, lost) && k.op == op;
    let placing = (of(&|k| read(k, Op::List)), of(&|k| read(k, Op::Get)));
    assert_eq!(placing, (1, 1), "\n{table}");
    // And nothing was written but beats, the decision, the table of
    // nodes and the lost volume.
    let writes = of(&|k| {
        matches!(k.op, Op::PutCreate | Op::Put | Op::PutIfMatch | Op::Delete)
            && !matches!(k.kind, Kind::Heartbeat | Kind::CtlLog | Kind::Members)
            && !vol(k, lost)
    });
    assert_eq!(writes, 0, "\n{table}");
    assert_eq!(of(&|k| k.kind == Kind::Other), 0, "\n{table}");
    sim.stop();
}

/// The controller is lost together with its volume. The node that replaces it
/// has broken its session, so whoever gets the volume need not wait for that
/// once more.
#[test]
fn controller_and_owner_fail_together() {
    let policy = LivenessPolicy {
        interval: Duration::from_millis(100),
        stale_after: Duration::from_millis(2000),
        margin: Duration::from_millis(1000),
    };
    let sim = Sim::with_policy(3, 2, 1, policy.clone());
    sim.settle(2);
    let controller = sim.controller();
    let (gone, alive): (Vec<&Node>, Vec<&Node>) =
        sim.nodes.iter().partition(|n| n.name == controller);
    let lost = gone[0].agent.owned_volume().expect("owns the first volume");
    let taker = alive
        .iter()
        .find(|n| n.agent.owned_volume().is_none())
        .expect("a node without a volume");
    gone[0].bucket.faults().set_down(true);
    let start = Instant::now();
    while taker.agent.owned_volume().is_none() {
        assert!(start.elapsed() < Duration::from_secs(30), "nobody took it");
        for n in &alive {
            n.step();
        }
        std::thread::sleep(policy.interval);
    }
    let took = start.elapsed();
    assert_eq!(taker.agent.owned_volume(), Some(lost));
    let wait = policy.takeover_wait();
    assert!(took >= wait - policy.interval, "{took:?}");
    assert!(took < wait * 7 / 4, "waited twice: {took:?}");
    sim.stop();
}
