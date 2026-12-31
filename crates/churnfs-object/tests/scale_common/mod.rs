//! An in-memory store that counts who asks for what: the base of the
//! cluster simulator (churnfs-nfs, scale_cluster.rs).
//!
//! Every node of a simulated cluster gets its own [`CountingBucket`] over
//! one [`MemObjectStore`]. The rules of the count:
//!
//! - One request per call, whatever its result. A miss, an error and a
//!   refused create count: a store bills and delays them too.
//! - A listing counts one request per 1,000 keys it returns, and at least
//!   one: the pages S3 would need.
//! - `bytes_up` is the data given to `put` and `put_create`, `bytes_down`
//!   the data returned by `get` and `get_range`, and for a listing the
//!   length of its keys. HTTP headers, new connections and requests the S3
//!   client repeats on its own are not in it.
//! - Only calls to the store are seen. Logs kept in etcd are not.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use churnfs_object::{Bucket, CreateError, FaultBucket, MemObjectStore};

/// Keys per page of an S3 listing.
const PAGE: usize = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Op {
    PutCreate,
    Put,
    Get,
    GetRange,
    List,
    Delete,
}

/// What an object is, by its key (churnfs_object::keys).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    NsLog,
    CtlLog,
    Heartbeat,
    Manifest,
    Segment,
    Pins,
    State,
    /// A key this file does not know. A new key layout belongs above, or
    /// its requests go unnoticed.
    Other,
}

/// The kind and the volume of `key`, a key or directory of the cluster at
/// `root`.
fn classify(root: &str, key: &str) -> (Kind, Option<String>) {
    let parts: Vec<&str> = match key.strip_prefix(root).and_then(|k| k.strip_prefix('/')) {
        Some(rest) => rest.split('/').collect(),
        None => return (Kind::Other, None),
    };
    match parts[..] {
        ["cluster", "ns", ..] => (Kind::NsLog, None),
        ["cluster", "ctl", ..] => (Kind::CtlLog, None),
        ["cluster", "nodes", ..] => (Kind::Heartbeat, None),
        ["vol", id, dir, ..] => {
            let kind = match dir {
                "manifest" => Kind::Manifest,
                "seg" => Kind::Segment,
                "pins" => Kind::Pins,
                "state" => Kind::State,
                _ => Kind::Other,
            };
            (kind, Some(id.to_string()))
        }
        _ => (Kind::Other, None),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    pub node: String,
    pub op: Op,
    pub kind: Kind,
    pub volume: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tally {
    pub requests: u64,
    pub bytes_up: u64,
    pub bytes_down: u64,
}

impl Tally {
    fn add(&mut self, t: Tally) {
        self.requests += t.requests;
        self.bytes_up += t.bytes_up;
        self.bytes_down += t.bytes_down;
    }
}

/// The requests of all nodes since the last [`Counts::reset`].
pub struct Counts {
    root: String,
    delay: Duration,
    tallies: Mutex<BTreeMap<Key, Tally>>,
}

impl Counts {
    fn record(&self, node: &str, op: Op, key: &str, t: Tally) {
        let (kind, volume) = classify(&self.root, key);
        let key = Key {
            node: node.to_string(),
            op,
            kind,
            volume,
        };
        self.tallies.lock().unwrap().entry(key).or_default().add(t);
    }

    pub fn reset(&self) {
        self.tallies.lock().unwrap().clear();
    }

    pub fn snapshot(&self) -> BTreeMap<Key, Tally> {
        self.tallies.lock().unwrap().clone()
    }

    /// The sum over every key that `f` picks.
    pub fn total(&self, f: impl Fn(&Key) -> bool) -> Tally {
        let mut sum = Tally::default();
        for (k, t) in self.tallies.lock().unwrap().iter() {
            if f(k) {
                sum.add(*t);
            }
        }
        sum
    }

    pub fn per_node(&self) -> BTreeMap<String, Tally> {
        let mut out: BTreeMap<String, Tally> = BTreeMap::new();
        for (k, t) in self.tallies.lock().unwrap().iter() {
            out.entry(k.node.clone()).or_default().add(*t);
        }
        out
    }

    /// How long `node` would have waited for the store: its requests times
    /// the delay given to [`Cluster::new`]. Nobody sleeps. This assumes that
    /// a node sends one request after another, which is so today; once it
    /// sends some in parallel, this is an upper limit.
    pub fn virtual_time(&self, node: &str) -> Duration {
        let n = self.total(|k| k.node == node).requests;
        self.delay * u32::try_from(n).unwrap()
    }

    /// For messages: a line per node, operation and kind, volumes added up.
    pub fn table(&self) -> String {
        let mut rows: BTreeMap<(String, Kind, Op), (Tally, usize)> = BTreeMap::new();
        for (k, t) in self.snapshot() {
            let row = rows.entry((k.node, k.kind, k.op)).or_default();
            row.0.add(t);
            row.1 += usize::from(k.volume.is_some());
        }
        let mut s = format!(
            "{:<8} {:<10} {:<10} {:>8} {:>7} {:>10} {:>10}\n",
            "node", "kind", "op", "requests", "volumes", "bytes up", "bytes down"
        );
        for ((node, kind, op), (t, vols)) in rows {
            let (kind, op) = (format!("{kind:?}"), format!("{op:?}"));
            writeln!(
                s,
                "{node:<8} {kind:<10} {op:<10} {:>8} {vols:>7} {:>10} {:>10}",
                t.requests, t.bytes_up, t.bytes_down
            )
            .unwrap();
        }
        s
    }
}

/// The store of a simulated cluster.
pub struct Cluster {
    store: Arc<MemObjectStore>,
    counts: Arc<Counts>,
}

impl Cluster {
    /// `root` is the key prefix of the cluster. `delay` is what one request
    /// costs in [`Counts::virtual_time`].
    pub fn new(root: &str, delay: Duration) -> Self {
        Self {
            store: Arc::new(MemObjectStore::new()),
            counts: Arc::new(Counts {
                root: root.to_string(),
                delay,
                tallies: Mutex::default(),
            }),
        }
    }

    /// The store itself: what the test does through it is not counted.
    pub fn store(&self) -> Arc<dyn Bucket> {
        self.store.clone()
    }

    pub fn counts(&self) -> &Arc<Counts> {
        &self.counts
    }

    /// The store as `node` sees it.
    pub fn node(&self, node: &str) -> Arc<CountingBucket> {
        Arc::new(CountingBucket {
            inner: FaultBucket::new(self.store.clone()),
            node: node.to_string(),
            counts: Arc::clone(&self.counts),
        })
    }
}

/// One node's way to the store.
pub struct CountingBucket {
    inner: FaultBucket,
    node: String,
    counts: Arc<Counts>,
}

impl CountingBucket {
    /// To cut this node off or to delay its calls for real.
    pub fn faults(&self) -> &FaultBucket {
        &self.inner
    }

    fn record(&self, op: Op, key: &str, requests: usize, up: usize, down: usize) {
        let t = Tally {
            requests: requests as u64,
            bytes_up: up as u64,
            bytes_down: down as u64,
        };
        self.counts.record(&self.node, op, key, t);
    }
}

fn len(r: &io::Result<Option<Vec<u8>>>) -> usize {
    r.as_ref().map_or(0, |d| d.as_ref().map_or(0, |d| d.len()))
}

impl Bucket for CountingBucket {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.record(Op::PutCreate, key, 1, data.len(), 0);
        self.inner.put_create(key, data)
    }

    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let r = self.inner.get(key);
        self.record(Op::Get, key, 1, 0, len(&r));
        r
    }

    fn get_range(&self, key: &str, start: u64, n: u64) -> io::Result<Option<Vec<u8>>> {
        let r = self.inner.get_range(key, start, n);
        self.record(Op::GetRange, key, 1, 0, len(&r));
        r
    }

    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        let r = self.inner.list_after(dir, after);
        let keys = r.as_deref().unwrap_or_default();
        let bytes = keys.iter().map(|k| k.len()).sum();
        self.record(Op::List, dir, keys.len().div_ceil(PAGE).max(1), 0, bytes);
        r
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        self.record(Op::Delete, key, 1, 0, 0);
        self.inner.delete(key)
    }

    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.record(Op::Put, key, 1, data.len(), 0);
        self.inner.put(key, data)
    }
}
