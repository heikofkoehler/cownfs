//! What a cluster node's rounds do to the namespace and control logs:
//! at rest they read them without listing, and a planned move that
//! arrives in the middle of a round is not undone by the controller.

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use churnfs_nfs::cluster::{placeholder_fs, ClusterAgent, ClusterConfig};
use churnfs_nfs::server::Shared;
use churnfs_object::namespace::{ControlLog, NamespaceLog};
use churnfs_object::{create_volume, Bucket, CreateError, LivenessPolicy, MemObjectStore};

const ROOT: &str = "c";

type Hook = Box<dyn FnOnce() + Send>;

/// Notes the reads of the two logs; runs `after_ns` after the next one of
/// the namespace.
#[derive(Default)]
struct Watched {
    inner: MemObjectStore,
    lists: Mutex<Vec<String>>,
    gets: Mutex<Vec<String>>,
    after_ns: Mutex<Option<Hook>>,
}

impl Watched {
    fn note(&self, to: &Mutex<Vec<String>>, key: &str) {
        if key.contains("/cluster/ns") || key.contains("/cluster/ctl") {
            to.lock().unwrap().push(key.to_string());
        }
        if key.contains("/cluster/ns") {
            let hook = self.after_ns.lock().unwrap().take();
            if let Some(f) = hook {
                f();
            }
        }
    }
}

impl Bucket for Watched {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.inner.put_create(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let r = self.inner.get(key);
        self.note(&self.gets, key);
        r
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.inner.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        let r = self.inner.list_after(dir, after);
        self.note(&self.lists, dir);
        r
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.inner.delete(key)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.inner.put(key, data)
    }
}

fn node(bucket: &Arc<dyn Bucket>, name: &str) -> (Arc<ClusterAgent>, Shared) {
    let mut shared = Shared::new(placeholder_fs());
    let cfg = ClusterConfig {
        bucket: Arc::clone(bucket),
        liveness_bucket: None,
        root: ROOT.into(),
        node: name.into(),
        liveness: LivenessPolicy {
            interval: Duration::from_millis(50),
            stale_after: Duration::from_secs(60),
            margin: Duration::from_millis(200),
        },
        gc: None,
        grace: Duration::ZERO,
        address_of: Arc::new(|n: &str| n.to_string()),
    };
    let agent = ClusterAgent::new(cfg, &mut shared, |_| {}).unwrap();
    (agent, shared)
}

fn setup() -> (Arc<Watched>, Arc<dyn Bucket>) {
    let store = Arc::new(Watched::default());
    let bucket: Arc<dyn Bucket> = store.clone();
    for v in ["va", "vb"] {
        create_volume(Arc::clone(&bucket), ROOT, v, "mkfs", 4096).unwrap();
    }
    NamespaceLog::new(Arc::clone(&bucket), ROOT)
        .unwrap()
        .add(&bucket, ROOT, "a", "va")
        .unwrap();
    (store, bucket)
}

#[test]
fn a_node_at_rest_does_not_list_the_logs() {
    let (store, bucket) = setup();
    // n1 is the controller and owns the volume, n2 is a spare.
    let nodes = [node(&bucket, "n1"), node(&bucket, "n2")];
    for _ in 0..2 {
        for (agent, _) in &nodes {
            agent.round().unwrap();
        }
    }
    assert_eq!(nodes[0].0.owned_volume().as_deref(), Some("va"));
    store.lists.lock().unwrap().clear();
    store.gets.lock().unwrap().clear();
    for (agent, _) in &nodes {
        agent.round().unwrap();
    }
    assert_eq!(*store.lists.lock().unwrap(), Vec::<String>::new());
    let gets = store.gets.lock().unwrap().clone();
    assert_eq!(gets.len(), 4, "one per log and node: {gets:?}");
    for (agent, _) in &nodes {
        let _ = agent.lease().stop();
    }
}

/// A volume is added and assigned right after the controller read the
/// namespace. It must not take the assignment for one of a volume that
/// does not exist and drop it.
#[test]
fn a_move_during_a_round_is_kept() {
    let (store, bucket) = setup();
    let nodes = ["n1", "n2", "n3"].map(|n| node(&bucket, n));
    nodes[0].0.round().unwrap();
    let b = Arc::clone(&bucket);
    *store.after_ns.lock().unwrap() = Some(Box::new(move || {
        NamespaceLog::new(Arc::clone(&b), ROOT)
            .unwrap()
            .add(&b, ROOT, "b", "vb")
            .unwrap();
        ControlLog::new(b, ROOT)
            .unwrap()
            .reassign("vb", "n3")
            .unwrap();
    }));
    let assigned = || {
        let ctl = ControlLog::new(Arc::clone(&bucket), ROOT).unwrap();
        let head = ctl.head().unwrap().unwrap();
        head.assignments.get("vb").cloned()
    };
    for _ in 0..3 {
        nodes[0].0.round().unwrap();
        // Left to itself the controller would have picked n2.
        assert_eq!(assigned().as_deref(), Some("n3"));
    }
    for (agent, _) in &nodes {
        let _ = agent.lease().stop();
    }
}
