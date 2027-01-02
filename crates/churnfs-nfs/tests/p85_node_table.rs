//! The table of nodes and the look-up of an owner when a client asks: what
//! clients see while the table or a remembered owner is out of date, while
//! the store or the name service hangs, which address they get, and that a
//! takeover does not hold up a node's rounds.
//!
//! In-process nodes on one memory store; the test drives their rounds. Every
//! node has its own way to the store ([`Gate`]).

#[path = "common/mod.rs"]
mod common;

use std::io;
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::cluster::{placeholder_fs, AgentEvent, ClusterAgent, ClusterConfig};
use churnfs_nfs::nfs4;
use churnfs_nfs::server::Shared;
use churnfs_object::keys::test_id;
use churnfs_object::liveness::{Claim, SessionObject, SessionState};
use churnfs_object::namespace::{ControlLog, Junction, NamespaceLog};
use churnfs_object::{
    create_volume, open_volume_as, Bucket, ClusterKeys, CreateError, ETag, FaultBucket, Fetched,
    LivenessPolicy, MemObjectStore, ObjectMeta, ReplaceError, VolumeId,
};
use common::{NfsClient, Ops, Reply};

const ROOT: &str = "c";
const MEMBERS: &str = "c/cluster/members";

/// One node's way to the store. Notes the key of every request, and holds up
/// those whose key contains a given text.
struct Gate {
    inner: Arc<MemObjectStore>,
    asked: Mutex<Vec<String>>,
    hold: Mutex<Option<String>>,
    opened: Condvar,
}

impl Gate {
    fn new(inner: &Arc<MemObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            asked: Mutex::default(),
            hold: Mutex::default(),
            opened: Condvar::new(),
        })
    }

    fn set_hold(&self, text: Option<&str>) {
        *self.hold.lock().unwrap() = text.map(str::to_string);
        self.opened.notify_all();
    }

    fn pass(&self, key: &str) -> &MemObjectStore {
        self.asked.lock().unwrap().push(key.to_string());
        let hold = self.hold.lock().unwrap();
        let held = |h: &mut Option<String>| h.as_ref().is_some_and(|t| key.contains(t));
        drop(self.opened.wait_while(hold, held).unwrap());
        &self.inner
    }

    /// Requests so far whose key contains `text`.
    fn count(&self, text: &str) -> usize {
        let asked = self.asked.lock().unwrap();
        asked.iter().filter(|k| k.contains(text)).count()
    }
}

impl Bucket for Gate {
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.pass(key).get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.pass(key).get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.pass(dir).list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.pass(key).delete(key)
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.pass(key).head(key)
    }
    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        self.pass(dir).list_meta(dir, after)
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.pass(key).put_etag(key, data)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.pass(key).get_if_changed(key, known)
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.pass(key).put_create_etag(key, data)
    }
    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        self.pass(key).put_if_match(key, data, expected)
    }
}

/// How the name of a node resolves, unless a test says otherwise.
fn address(node: &str) -> String {
    format!("addr-{node}")
}

struct Node {
    gate: Arc<Gate>,
    addr: SocketAddr,
    agent: Arc<ClusterAgent>,
    events: Arc<Mutex<Vec<AgentEvent>>>,
    stop: Arc<AtomicBool>,
}

/// Remembered owners are used for half of `stale_after`.
fn policy(stale_after: Duration) -> LivenessPolicy {
    LivenessPolicy {
        interval: Duration::from_millis(50),
        stale_after,
        margin: Duration::from_millis(200),
    }
}

impl Node {
    fn start(store: &Arc<MemObjectStore>, name: &str, stale_after: Duration) -> Node {
        let gate = Gate::new(store);
        Self::start_on(gate.clone(), gate, name, stale_after, address)
    }

    /// `address_of` is how names resolve on this node.
    fn start_with(
        store: &Arc<MemObjectStore>,
        name: &str,
        address_of: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> Node {
        let gate = Gate::new(store);
        let stale_after = Duration::from_secs(20);
        Self::start_on(gate.clone(), gate, name, stale_after, address_of)
    }

    /// `bucket` is the node's store and leads through `gate`.
    fn start_on(
        bucket: Arc<dyn Bucket>,
        gate: Arc<Gate>,
        name: &str,
        stale_after: Duration,
        address_of: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> Node {
        let events = Arc::new(Mutex::new(Vec::new()));
        let ev = Arc::clone(&events);
        let cfg = ClusterConfig {
            bucket,
            liveness_bucket: None,
            root: ROOT.into(),
            node: name.into(),
            liveness: policy(stale_after),
            gc: None,
            grace: Duration::ZERO,
            address_of: Arc::new(address_of),
        };
        let mut shared = Shared::new(placeholder_fs());
        let agent = ClusterAgent::new(cfg, &mut shared, move |e| ev.lock().unwrap().push(e))
            .expect("start node");
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let s = Arc::clone(&stop);
        std::thread::spawn(move || {
            let _ = churnfs_nfs::server::serve_concurrent_until(listener, shared, s);
        });
        Node {
            gate,
            addr,
            agent,
            events,
            stop,
        }
    }

    fn owns(&self, vol: &str) -> bool {
        self.agent.owned_volume() == Some(test_id(vol))
    }

    fn noted(&self, text: &str) -> bool {
        let events = self.events.lock().unwrap();
        events
            .iter()
            .any(|e| matches!(e, AgentEvent::Note(m) if m.contains(text)))
    }

    fn stop(self) {
        self.gate.set_hold(None);
        self.stop.store(true, SeqCst);
        let _ = self.agent.lease().stop();
    }
}

fn stop_all(nodes: [Node; 3]) {
    nodes.into_iter().for_each(Node::stop);
}

/// Run rounds on every node until `done` holds.
fn rounds(nodes: &[&Node], what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        for n in nodes {
            n.agent.round().expect("round");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Volume `v<name>` behind the junction `<name>`. Returns its uuid.
fn add_volume(store: &Arc<MemObjectStore>, name: &str) -> [u8; 16] {
    let bucket = Arc::clone(store) as Arc<dyn Bucket>;
    let vol = format!("v{name}");
    let (fs, _) = create_volume(Arc::clone(&bucket), ROOT, test_id(&vol), "mkfs", 4096).unwrap();
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, name, test_id(&vol)).unwrap();
    fs.uuid()
}

/// n1 owns va and is the controller, n2 owns vb, n3 is a spare.
fn three_nodes(stale_after: Duration) -> (Arc<MemObjectStore>, [Node; 3], [u8; 16]) {
    three_nodes_with(|store, n| Node::start(store, n, stale_after))
}

fn three_nodes_with(
    start: impl Fn(&Arc<MemObjectStore>, &str) -> Node,
) -> (Arc<MemObjectStore>, [Node; 3], [u8; 16]) {
    let store = Arc::new(MemObjectStore::new());
    let va = add_volume(&store, "a");
    add_volume(&store, "b");
    let nodes = ["n1", "n2", "n3"].map(|n| start(&store, n));
    let [n1, n2, n3] = &nodes;
    rounds(&[n1, n2, n3], "volumes placed", || {
        n1.owns("va") && n2.owns("vb")
    });
    for n in &nodes {
        n.agent.round().unwrap();
    }
    (store, nodes, va)
}

/// Where the node behind `c` sends clients of the junction `name`, or the
/// status that LOOKUP or the GETATTR of a referral got.
fn referral(c: &mut NfsClient, name: &str) -> Result<String, u32> {
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.lookup(name.as_bytes());
    ops.getattr(&[nfs4::FATTR4_FS_LOCATIONS]);
    let (status, res) = c.call(b"referral", ops);
    if status != nfs4::NFS4_OK {
        return Err(status);
    }
    match &res[2] {
        Reply::Attrs(a) => {
            let raw = common::attr_raw(a, nfs4::FATTR4_FS_LOCATIONS);
            let l = common::cluster::decode_fs_locations(raw);
            assert_eq!(l[0].1, format!("/{name}"));
            Ok(l[0].0.clone())
        }
        r => panic!("{r:?}"),
    }
}

const DELAY: Result<String, u32> = Err(nfs4::NFS4ERR_DELAY);

fn at(node: &str) -> Result<String, u32> {
    Ok(address(node))
}

/// Where the node behind `c` sends a client that has a filehandle of `volume`,
/// and the path there, or the status of PUTFH or GETATTR.
fn referral_of(c: &mut NfsClient, volume: VolumeId) -> Result<(String, String), u32> {
    let mut ops = Ops::new();
    ops.putfh(&volume.0, ROOT_INO);
    ops.getattr(&[nfs4::FATTR4_FS_LOCATIONS]);
    let (status, res) = c.call(b"handle", ops);
    if status != nfs4::NFS4_OK {
        return Err(status);
    }
    let Reply::Attrs(a) = &res[1] else {
        panic!("{res:?}");
    };
    let raw = common::attr_raw(a, nfs4::FATTR4_FS_LOCATIONS);
    Ok(common::cluster::decode_fs_locations(raw).remove(0))
}

/// A client has a handle of a volume that is not in the table of the node it
/// asks: the uuid alone leads to it.
#[test]
fn a_handle_of_a_volume_the_node_never_saw() {
    let (store, [n1, n2, n3], _) = three_nodes(Duration::from_secs(20));
    let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
    let id = test_id("vnew");
    drop(create_volume(Arc::clone(&bucket), ROOT, id, "n3", 4096).unwrap());
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "new", id).unwrap();

    let dir = format!("{ROOT}/vol/{id}/");
    let junctions = n1.gate.count("cluster/ns");
    let mut c = NfsClient::connect(&n1.addr);
    let there = Ok((address("n3"), format!("/{id}")));
    for _ in 0..3 {
        assert_eq!(referral_of(&mut c, id), there);
    }
    let asked = n1.gate.asked.lock().unwrap().clone();
    let asked: Vec<&String> = asked.iter().filter(|k| k.starts_with(&dir)).collect();
    // One look for each question, since the client may have been sent back here,
    // and one before that whether there is such a volume.
    let (list, first) = (format!("{dir}manifest"), format!("{dir}manifest/{:020}", 1));
    assert_eq!(asked, [&list, &first].repeat(4));
    assert_eq!(n1.gate.count("cluster/ns"), junctions);
    // What needs the volume itself is referred, and the name is not known yet.
    let mut ops = Ops::new();
    ops.putfh(&id.0, ROOT_INO);
    ops.getattr(&[nfs4::FATTR4_TYPE]);
    assert_eq!(c.call(b"type", ops).0, nfs4::NFS4ERR_MOVED);
    assert_eq!(referral(&mut c, "new"), Err(nfs4::NFS4ERR_NOENT));
    drop(c);
    stop_all([n1, n2, n3]);
}

/// Only an answer of the store says that there is no such volume.
#[test]
fn a_handle_of_no_volume() {
    let store = Arc::new(MemObjectStore::new());
    add_volume(&store, "a");
    let gate = Gate::new(&store);
    let net = Arc::new(FaultBucket::new(gate.clone()));
    let (way, stale_after) = (Arc::clone(&net), Duration::from_secs(20));
    let n1 = Node::start_on(way, Arc::clone(&gate), "n1", stale_after, address);
    let n2 = Node::start(&store, "n2", stale_after);
    rounds(&[&n1, &n2], "va placed", || n1.owns("va") || n2.owns("va"));
    // It reads the table of nodes.
    n1.agent.round().unwrap();
    let mut c = NfsClient::connect(&n1.addr);

    let none = test_id("none");
    assert_eq!(referral_of(&mut c, none), Err(nfs4::NFS4ERR_STALE));
    let dir = format!("vol/{none}/");
    assert_eq!(gate.count(&dir), 1, "one listing");

    // The store fails: a file that may be there is not lost for its client.
    let id = test_id("vnew");
    let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
    drop(create_volume(bucket, ROOT, id, "n2", 4096).unwrap());
    net.set_down(true);
    for volume in [id, test_id("no2")] {
        for _ in 0..3 {
            assert_eq!(referral_of(&mut c, volume), Err(nfs4::NFS4ERR_DELAY));
        }
    }
    net.set_down(false);
    let start = Instant::now();
    loop {
        match referral_of(&mut c, id) {
            Ok(found) => break assert_eq!(found, (address("n2"), format!("/{id}"))),
            Err(e) => assert_eq!(e, nfs4::NFS4ERR_DELAY),
        }
        assert!(start.elapsed() < Duration::from_secs(20));
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(c);
    n1.stop();
    n2.stop();
}

/// A machine's own name often leads to an address that only it can reach, such
/// as 127.0.1.1. Clients get the one that the node they ask sees, also for the
/// volume of the controller, and no node looks up its own name.
#[test]
fn clients_get_the_address_that_the_referring_node_sees() {
    let own = Arc::new(Mutex::new(Vec::new()));
    let (_store, [n1, n2, n3], _) = three_nodes_with(|store, me| {
        let (me, own) = (me.to_string(), Arc::clone(&own));
        let name = me.clone();
        Node::start_with(store, &name, move |n| {
            if n == me {
                own.lock().unwrap().push(me.clone());
                return "127.0.1.1".into();
            }
            format!("{n}-from-{me}")
        })
    });
    for (asked, volume, want) in [
        (&n2, "a", "n1-from-n2"),
        (&n3, "a", "n1-from-n3"),
        (&n1, "b", "n2-from-n1"),
        (&n3, "b", "n2-from-n3"),
    ] {
        let mut c = NfsClient::connect(&asked.addr);
        assert_eq!(referral(&mut c, volume), Ok(want.to_string()));
    }
    assert!(own.lock().unwrap().is_empty(), "looked up {own:?}");
    stop_all([n1, n2, n3]);
}

/// The name service hangs on every node. Volumes are placed all the same, a
/// connection waits for a second once, and a dead controller is replaced.
#[test]
fn a_hanging_name_service_stops_only_referrals() {
    let hangs = Arc::new((Mutex::new(true), Condvar::new()));
    let (store, [n1, n2, n3], va) = three_nodes_with(|store, me| {
        let hangs = Arc::clone(&hangs);
        Node::start_with(store, me, move |n| {
            let hung = hangs.0.lock().unwrap();
            drop(hangs.1.wait_while(hung, |h| *h).unwrap());
            address(n)
        })
    });
    let mut c = NfsClient::connect(&n1.addr);
    let second = Duration::from_secs(1);
    let t0 = Instant::now();
    assert_eq!(referral(&mut c, "b"), DELAY);
    let first = t0.elapsed();
    assert!(first >= second / 2 && first < second * 3, "{first:?}");
    let t0 = Instant::now();
    let mut ops = Ops::new();
    ops.putfh(&va, ROOT_INO);
    ops.getattr(&[nfs4::FATTR4_TYPE]);
    c.check_ok(b"own volume", ops);
    assert_eq!(referral(&mut c, "b"), DELAY);
    assert!(t0.elapsed() < second / 2, "{:?}", t0.elapsed());

    drop(c);
    n1.stop();
    rounds(&[&n3, &n2], "va moved", || n3.owns("va"));
    add_volume(&store, "c");
    let n4 = Node::start(&store, "n4", Duration::from_secs(20));
    rounds(&[&n3, &n2, &n4], "vc placed", || n4.owns("vc"));

    let mut c = NfsClient::connect(&n3.addr);
    assert_eq!(referral(&mut c, "b"), DELAY);
    *hangs.0.lock().unwrap() = false;
    hangs.1.notify_all();
    let healed = Instant::now();
    while referral(&mut c, "b") != at("n2") {
        assert!(healed.elapsed() < second * 5);
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(c);
    stop_all([n2, n3, n4]);
}

/// Clients are not sent to a node that is not in the table.
#[test]
fn a_node_that_is_not_in_the_table_is_not_named() {
    let (store, [n1, n2, n3], _) = three_nodes(Duration::from_secs(20));
    let mut c = NfsClient::connect(&n3.addr);
    assert_eq!(referral(&mut c, "b"), at("n2"));
    // n1, the controller, stands still from here and repairs nothing.
    let table = store.get(MEMBERS).unwrap().unwrap();
    let text = String::from_utf8(table.clone()).unwrap();
    let without: String = text
        .lines()
        .filter(|l| !l.starts_with("n n2 "))
        .map(|l| format!("{l}\n"))
        .collect();
    assert_ne!(without, text);
    store.put(MEMBERS, without.into_bytes()).unwrap();
    n3.agent.round().unwrap();
    assert_eq!(referral(&mut c, "b"), DELAY);
    store.put(MEMBERS, table).unwrap();
    n3.agent.round().unwrap();
    assert_eq!(referral(&mut c, "b"), at("n2"));
    drop(c);
    stop_all([n1, n2, n3]);
}

/// A remembered owner is wrong for a short time, and the node it names sends
/// the client on.
#[test]
fn a_moved_volume_is_found_again() {
    let stale_after = Duration::from_secs(3);
    let store = Arc::new(MemObjectStore::new());
    add_volume(&store, "a");
    let nodes = ["n1", "n2", "n3"].map(|n| Node::start(&store, n, stale_after));
    let [n1, n2, n3] = &nodes;
    rounds(&[n1, n2, n3], "va placed", || n1.owns("va"));
    n1.agent.round().unwrap();
    n3.agent.round().unwrap();
    let mut c = NfsClient::connect(&n3.addr);
    assert_eq!(referral(&mut c, "a"), at("n1"));
    n1.agent.request_move("a", "n2").unwrap();
    rounds(&[n1, n2], "va moved", || n2.owns("va"));
    let moved = Instant::now();
    // n1 has none of it any more and refers on.
    let mut old = NfsClient::connect(&n1.addr);
    assert_eq!(referral(&mut old, "a"), at("n2"));
    loop {
        match referral(&mut c, "a") {
            r if r == at("n2") => break,
            r => assert!(r == at("n1") || r == DELAY, "{r:?}"),
        }
        let late = moved.elapsed();
        assert!(late < stale_after / 2 + Duration::from_secs(1), "{late:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    drop((c, old));
    stop_all(nodes);
}

/// A store that hangs holds up a connection for a second, once.
#[test]
fn a_hanging_store_does_not_block_a_connection() {
    let (_store, [n1, n2, n3], va) = three_nodes(Duration::from_secs(20));
    let dir = &format!("vol/{}/manifest", test_id("vb"));
    n1.gate.set_hold(Some(dir));
    let before = n1.gate.count(dir);
    let mut c = NfsClient::connect(&n1.addr);
    let t0 = Instant::now();
    assert_eq!(referral(&mut c, "b"), DELAY);
    let first = t0.elapsed();
    let second = Duration::from_secs(1);
    assert!(first >= second / 2 && first < second * 3, "{first:?}");
    // The same connection goes on: with n1's own volume, and with the next
    // try of the LOOKUP.
    let t0 = Instant::now();
    let mut ops = Ops::new();
    ops.putfh(&va, ROOT_INO);
    ops.getattr(&[nfs4::FATTR4_TYPE]);
    c.check_ok(b"own volume", ops);
    assert_eq!(referral(&mut c, "b"), DELAY);
    assert!(t0.elapsed() < second / 2, "{:?}", t0.elapsed());
    assert_eq!(n1.gate.count(dir) - before, 1);

    n1.gate.set_hold(None);
    let healed = Instant::now();
    while referral(&mut c, "b") != at("n2") {
        assert!(healed.elapsed() < second * 5);
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(c);
    stop_all([n1, n2, n3]);
}

/// The question for the new place of a volume, by a client that has it mounted.
fn ask_by_handle(uuid: &[u8; 16]) -> Ops {
    let mut ops = Ops::new();
    ops.putfh(uuid, ROOT_INO);
    ops.getattr(&[nfs4::FATTR4_FS_LOCATIONS]);
    ops
}

fn answer_by_handle((status, res): (u32, Vec<Reply>)) -> Result<String, u32> {
    if status != nfs4::NFS4_OK {
        return Err(status);
    }
    match &res[1] {
        Reply::Attrs(a) => {
            let raw = common::attr_raw(a, nfs4::FATTR4_FS_LOCATIONS);
            Ok(common::cluster::decode_fs_locations(raw)[0].0.clone())
        }
        r => panic!("{r:?}"),
    }
}

/// The same for a client that comes with a handle, which needs an answer that
/// was asked for after its request.
#[test]
fn a_hanging_store_holds_up_a_handle_once() {
    let (_store, [n1, n2, n3], _) = three_nodes(Duration::from_secs(20));
    let vb = test_id("vb").0;
    let dir = &*format!("vol/{}/manifest", test_id("vb"));
    n1.gate.set_hold(Some(dir));
    let before = n1.gate.count(dir);
    let mut c = NfsClient::connect(&n1.addr);
    let mut ask = || answer_by_handle(c.call(b"place", ask_by_handle(&vb)));
    let t0 = Instant::now();
    assert_eq!(ask(), DELAY);
    let first = t0.elapsed();
    assert!(first >= Duration::from_millis(500), "{first:?}");
    let t0 = Instant::now();
    assert_eq!(ask(), DELAY);
    assert_eq!(ask(), DELAY);
    assert!(t0.elapsed() < first, "{:?}", t0.elapsed());
    assert_eq!(n1.gate.count(dir) - before, 1);

    n1.gate.set_hold(None);
    let healed = Instant::now();
    while ask() != at("n2") {
        assert!(healed.elapsed() < Duration::from_secs(20));
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(c);
    stop_all([n1, n2, n3]);
}

/// A look-up that began before a client asked is not enough for it. All that
/// wait then share the next one.
#[test]
fn many_clients_with_a_handle_share_look_ups() {
    let (_store, [n1, n2, n3], _) = three_nodes(Duration::from_secs(20));
    let vb = test_id("vb").0;
    let dir = &*format!("vol/{}/manifest", test_id("vb"));
    let lists = || {
        let asked = n3.gate.asked.lock().unwrap();
        asked.iter().filter(|k| k.ends_with(dir)).count()
    };
    n3.gate.set_hold(Some(dir));
    let before = lists();
    let mut clients: Vec<NfsClient> = (0..50).map(|_| NfsClient::connect(&n3.addr)).collect();
    for c in &mut clients {
        c.send(b"place", 0, ask_by_handle(&vb).finish());
    }
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(lists() - before, 1);
    n3.gate.set_hold(None);
    for c in &mut clients {
        let answer = answer_by_handle(c.receive().expect("a reply"));
        // A slow machine may take longer than a request waits.
        assert!(answer == at("n2") || answer == DELAY, "{answer:?}");
    }
    // One more for all that came while the first was under way, and some for
    // those whose threads were late.
    let more = lists() - before - 1;
    assert!((1..=4).contains(&more), "{more}");
    drop(clients);
    stop_all([n1, n2, n3]);
}

/// A busy client has many requests under way when its volume moves. They are
/// answered one after the other, and its question for the place waits behind
/// them: one look-up has to be enough for all.
#[test]
fn many_requests_of_a_client_cause_one_look_up() {
    let (_store, [n1, n2, n3], _) = three_nodes(Duration::from_secs(20));
    let vb = test_id("vb").0;
    let dir = &*format!("vol/{}/manifest", test_id("vb"));
    let lists = || {
        let asked = n3.gate.asked.lock().unwrap();
        asked.iter().filter(|k| k.ends_with(dir)).count()
    };
    let before = lists();
    let mut c = NfsClient::connect(&n3.addr);
    for _ in 0..200 {
        let mut ops = Ops::new();
        ops.putfh(&vb, ROOT_INO);
        ops.read(0, 1);
        c.send(b"read", 0, ops.finish());
    }
    c.send(b"place", 0, ask_by_handle(&vb).finish());
    for _ in 0..200 {
        assert_eq!(c.receive_any().unwrap().1, nfs4::NFS4ERR_MOVED);
    }
    assert_eq!(answer_by_handle(c.receive().unwrap()), at("n2"));
    // A few more if the machine needs seconds for this.
    let asked = lists() - before;
    assert!((1..=5).contains(&asked), "{asked}");

    // The client has its answer, and may come back from there: a new look.
    let before = lists();
    assert_eq!(
        answer_by_handle(c.call(b"place", ask_by_handle(&vb))),
        at("n2")
    );
    assert_eq!(lists() - before, 1);
    drop(c);
    stop_all([n1, n2, n3]);
}

#[test]
fn many_clients_cause_one_look_up() {
    let (_store, [n1, n2, n3], _) = three_nodes(Duration::from_secs(20));
    let dir = &format!("vol/{}/manifest", test_id("vb"));
    n3.gate.set_hold(Some(dir));
    let before = n3.gate.count(dir);
    let mut clients: Vec<NfsClient> = (0..10).map(|_| NfsClient::connect(&n3.addr)).collect();
    std::thread::scope(|s| {
        let asking: Vec<_> = clients
            .iter_mut()
            .map(|c| s.spawn(move || referral(c, "b")))
            .collect();
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(n3.gate.count(dir) - before, 1);
        n3.gate.set_hold(None);
        for a in asking {
            assert_eq!(a.join().unwrap(), at("n2"));
        }
    });
    // One listing and one manifest.
    assert_eq!(n3.gate.count(dir) - before, 2);
    drop(clients);
    stop_all([n1, n2, n3]);
}

/// A listing with `fs_locations` names the owners that are remembered and
/// asks the store for none.
#[test]
fn a_listing_makes_no_request() {
    let (store, [n1, n2, n3], _) = three_nodes(Duration::from_secs(20));
    let ns = NamespaceLog::new(Arc::clone(&store) as Arc<dyn Bucket>, ROOT).unwrap();
    ns.update(|js| {
        js.extend((0..1000u16).map(|i| {
            let mut uuid = [9; 16];
            uuid[..2].copy_from_slice(&i.to_be_bytes());
            Junction {
                name: format!("z{i:04}"),
                uuid: VolumeId(uuid),
                number: 0,
            }
        }));
        Ok(())
    })
    .unwrap();
    n3.agent.round().unwrap();
    let mut c = NfsClient::connect(&n3.addr);
    assert_eq!(referral(&mut c, "b"), at("n2"));
    let before = n3.gate.count("vol/");
    let (mut cookie, mut names, mut located) = (0, 0, Vec::new());
    loop {
        let mut ops = Ops::new();
        ops.putrootfh();
        let attrs = [nfs4::FATTR4_RDATTR_ERROR, nfs4::FATTR4_FS_LOCATIONS];
        ops.readdir(cookie, 32768, &attrs);
        let res = c.check_ok(b"list", ops);
        let Reply::Dir { entries, eof } = &res[1] else {
            panic!("{res:?}");
        };
        for e in entries {
            names += 1;
            if common::has_attr(&e.attrs, nfs4::FATTR4_FS_LOCATIONS) {
                located.push(e.name.clone());
            }
        }
        if *eof {
            break;
        }
        cookie = entries.last().unwrap().cookie;
    }
    assert_eq!(names, 1002);
    assert_eq!(located, [b"b"]);
    assert_eq!(n3.gate.count("vol/"), before);
    drop(c);
    stop_all([n1, n2, n3]);
}

/// A cluster in which n1 is the controller, and vb, held by a node that has
/// just died, was assigned to n1.
fn waiting_controller(stale_after: Duration) -> (Arc<MemObjectStore>, Node, Node) {
    let store = Arc::new(MemObjectStore::new());
    let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
    add_volume(&store, "b");
    drop(open_volume_as(Arc::clone(&bucket), ROOT, test_id("vb"), "n9", 1, None).unwrap());
    let last = SessionObject {
        volumes: vec![test_id("vb").to_string()],
        ..SessionObject::new("n9", 1, 1, SessionState::Live)
    };
    let claim = Claim {
        node: "n9".into(),
        session: 1,
    };
    let keys = ClusterKeys::new(ROOT).unwrap();
    let put = |key: std::io::Result<String>, data| store.put(&key.unwrap(), data).unwrap();
    put(keys.session("n9", 1), last.encode());
    put(keys.node("n9"), claim.encode());
    let n1 = Node::start(&store, "n1", stale_after);
    let n2 = Node::start(&store, "n2", stale_after);
    n1.agent.round().unwrap();
    n1.agent.request_move("b", "n1").unwrap();
    n1.agent.round().unwrap();
    assert!(n1.noted("waiting for its session to end"));
    (store, n1, n2)
}

/// While the controller waits for a volume of its own, it goes on placing
/// others.
#[test]
fn a_takeover_does_not_stop_the_controller() {
    let t0 = Instant::now();
    let stale_after = Duration::from_secs(5);
    let (store, n1, n2) = waiting_controller(stale_after);
    add_volume(&store, "c");
    rounds(&[&n1, &n2], "vc placed", || n2.owns("vc"));
    let placed = t0.elapsed();
    assert!(placed < stale_after, "{placed:?}");
    assert!(n1.agent.owned_volume().is_none());
    rounds(&[&n1, &n2], "vb taken over", || n1.owns("vb"));
    assert!(t0.elapsed() >= stale_after);
    n1.stop();
    n2.stop();
}

#[test]
fn a_takeover_is_given_up() {
    let gave_up = &format!("volume {}: no longer waiting for it", test_id("vb"));
    let wait_for = |n: &Node| {
        let t0 = Instant::now();
        while !n.noted(gave_up) {
            assert!(t0.elapsed() < Duration::from_secs(5), "still waiting");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    // The volume goes to another node. n1 is free for the next one.
    let (store, n1, n2) = waiting_controller(Duration::from_secs(60));
    assert!(!n1.noted(gave_up));
    let ctl = ControlLog::new(Arc::clone(&store) as Arc<dyn Bucket>, ROOT).unwrap();
    ctl.reassign(test_id("vb"), "n2").unwrap();
    add_volume(&store, "c");
    n1.agent.round().unwrap();
    wait_for(&n1);
    rounds(&[&n1], "vc on n1", || n1.owns("vc"));
    n1.stop();
    n2.stop();

    // The node stops.
    let (_store, n1, n2) = waiting_controller(Duration::from_secs(60));
    assert!(!n1.noted(gave_up));
    n1.agent.lease().stop().unwrap();
    wait_for(&n1);
    n1.stop();
    n2.stop();
}

/// The controller goes. Another node writes the table, and clients are
/// referred all the time.
#[test]
fn a_new_controller_keeps_the_referrals() {
    let (store, [n1, n2, n3], _) = three_nodes(Duration::from_secs(20));
    let writer = || {
        let table = String::from_utf8(store.get(MEMBERS).unwrap().unwrap()).unwrap();
        table.lines().next().unwrap().to_string()
    };
    assert_eq!(writer(), "cowmem1 n1");
    let mut c = NfsClient::connect(&n3.addr);
    assert_eq!(referral(&mut c, "b"), at("n2"));
    n1.stop();
    for _ in 0..5 {
        for n in [&n3, &n2] {
            n.agent.round().unwrap();
            assert_eq!(referral(&mut c, "b"), at("n2"));
        }
    }
    assert_eq!(writer(), "cowmem1 n3");
    // It gave n1's volume to itself.
    assert!(n3.owns("va"));
    let mut c2 = NfsClient::connect(&n2.addr);
    assert_eq!(referral(&mut c2, "a"), at("n3"));
    drop((c, c2));
    n2.stop();
    n3.stop();
}

/// Nobody reaches the store for longer than a node may be silent. When it is
/// back the controller may read the old sessions before their nodes have
/// beaten again. It must not take them for dead and move their volumes.
#[test]
fn an_outage_moves_no_volume() {
    let store = Arc::new(MemObjectStore::new());
    add_volume(&store, "a");
    add_volume(&store, "b");
    let stale_after = Duration::from_secs(1);
    let (mut nodes, mut stores) = (Vec::new(), Vec::new());
    for name in ["n1", "n2", "n3"] {
        let gate = Gate::new(&store);
        let faults = Arc::new(FaultBucket::new(gate.clone()));
        nodes.push(Node::start_on(
            faults.clone(),
            gate,
            name,
            stale_after,
            address,
        ));
        stores.push(faults);
    }
    let owners = || {
        let owned = nodes.iter().map(|n| n.agent.owned_volume());
        owned.collect::<Vec<_>>()
    };
    let stop = Arc::new(AtomicBool::new(false));
    let run = |n: &Node| {
        let (agent, stop) = (Arc::clone(&n.agent), Arc::clone(&stop));
        std::thread::spawn(move || {
            while !stop.load(SeqCst) {
                // Fails during an outage.
                let _ = agent.round();
                std::thread::sleep(Duration::from_millis(50));
            }
        })
    };
    let threads: Vec<_> = nodes.iter().map(run).collect();
    let start = Instant::now();
    while owners().iter().flatten().count() < 2 {
        assert!(start.elapsed() < Duration::from_secs(20), "not placed");
        std::thread::sleep(Duration::from_millis(20));
    }
    let before = owners();
    for _ in 0..4 {
        stores.iter().for_each(|s| s.set_down(true));
        std::thread::sleep(Duration::from_millis(1600));
        stores.iter().for_each(|s| s.set_down(false));
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(owners(), before);
    }
    assert!(nodes.iter().all(|n| !n.agent.is_done()));
    stop.store(true, SeqCst);
    threads.into_iter().for_each(|t| t.join().unwrap());
    nodes.into_iter().for_each(Node::stop);
}
