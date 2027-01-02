//! Nodes of a cluster in one process, on a store in memory.
//!
//! [`Node`] is one server with its agent; the test runs its rounds
//! ([`rounds`]). [`Rig`] is a cluster that runs by itself: it can lose nodes
//! and the store, and a [`Load`] of clients writes meanwhile. Its [`Ledger`]
//! knows what was confirmed, and compares that with what clients and the store
//! have at the end.
//!
//! Nothing in a [`Rig`] waits for a fixed time: [`Rig::until`] waits for what
//! the test needs. Volumes are named by their place in [`Rig::vols`], and who
//! serves one is asked for each volume, so that a node may have several (4.13).
#![allow(dead_code)]

use std::collections::btree_map::{BTreeMap, Entry};
use std::collections::BTreeSet;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{JoinHandle, ThreadId};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_core::health::unavailable;
use churnfs_nfs::cluster::{placeholder_fs, AgentEvent, ClusterAgent, ClusterConfig};
use churnfs_nfs::local_log::{Durability, Limits, LocalReplies};
use churnfs_nfs::nfs4;
use churnfs_nfs::server::Shared;
use churnfs_object::keys::test_id;
use churnfs_object::local_log::sim::SimDisk;
use churnfs_object::local_log::{LogDir, LogOptions};
use churnfs_object::namespace::{ControlLog, MembersTable, NamespaceLog};
use churnfs_object::{
    create_volume, open_volume_read_only, AcceptLoss, Bucket, CreateError, ETag, Fetched, GcPolicy,
    LivenessPolicy, Manifest, ManifestLog, MemObjectStore, ObjectMeta, ReplaceError, VolumeId,
    VolumeKeys,
};

use crate::common::{self, establish_client, NfsClient, Ops, Reply};

/// The cluster's prefix in the bucket.
pub const ROOT: &str = "c";

// -- one node ----------------------------------------------------------------

/// Times for tests that run the rounds themselves.
pub fn policy() -> LivenessPolicy {
    LivenessPolicy {
        interval: Duration::from_millis(50),
        stale_after: Duration::from_millis(400),
        margin: Duration::from_millis(200),
    }
}

pub struct Node {
    pub name: String,
    pub addr: SocketAddr,
    pub agent: Arc<ClusterAgent>,
    pub shared: Shared,
    /// What the agent reported, and when.
    pub events: Arc<Mutex<Vec<(Instant, AgentEvent)>>>,
    pub stop: Arc<AtomicBool>,
}

pub fn config(bucket: &Arc<dyn Bucket>, name: &str) -> ClusterConfig {
    ClusterConfig {
        bucket: Arc::clone(bucket),
        liveness_bucket: None,
        root: ROOT.into(),
        node: name.into(),
        liveness: policy(),
        gc: Some(GcPolicy::eager()),
        grace: Duration::ZERO,
        address_of: Arc::new(|n: &str| format!("addr-{n}")),
    }
}

impl Node {
    pub fn start(bucket: &Arc<dyn Bucket>, name: &str) -> Node {
        Node::start_with(bucket, name, |_| {})
    }

    pub fn start_with(
        bucket: &Arc<dyn Bucket>,
        name: &str,
        setup: impl FnOnce(&mut Shared),
    ) -> Node {
        Node::start_as(config(bucket, name), setup)
    }

    /// Serves one connection at a time.
    pub fn start_as(cfg: ClusterConfig, setup: impl FnOnce(&mut Shared)) -> Node {
        let serve = |listener: TcpListener, shared: Shared, stop: Arc<AtomicBool>| {
            let _ = churnfs_nfs::server::serve_listener_until(listener, &shared, &stop);
        };
        Node::launch(cfg, None, AcceptLoss::default(), setup, serve).0
    }

    /// The operator gives up changes that are only in a log that is gone.
    pub fn accepting(cfg: ClusterConfig, accept: AcceptLoss) -> Node {
        Node::launch(cfg, None, accept, |_| {}, |_, _, _| {}).0
    }

    /// Also returns the thread that runs `serve`. With `log` the changes of each
    /// volume go there, and clients get their answers from it.
    fn launch(
        cfg: ClusterConfig,
        log: Option<(&SimDisk, Limits)>,
        accept: AcceptLoss,
        setup: impl FnOnce(&mut Shared),
        serve: impl FnOnce(TcpListener, Shared, Arc<AtomicBool>) + Send + 'static,
    ) -> (Node, JoinHandle<()>) {
        let name = cfg.node.clone();
        let mut shared = Shared::new(placeholder_fs());
        setup(&mut shared);
        let events = Arc::new(Mutex::new(Vec::new()));
        let ev = Arc::clone(&events);
        let report = move |e| ev.lock().unwrap().push((Instant::now(), e));
        let agent = match log {
            None => ClusterAgent::accepting(cfg, accept, &mut shared, report),
            Some((disk, limits)) => {
                let options = LogOptions {
                    size: 64 << 20,
                    may_vanish: false,
                };
                let dir = LogDir::on(Arc::new(disk.clone()), &options).map_err(|e| e.to_string());
                let local = LocalReplies::new(Durability::Local, limits);
                shared.set_local_replies(Arc::clone(&local));
                let notify = Arc::clone(&local);
                let agent = ClusterAgent::with_log(cfg, dir, notify, accept, &mut shared, report);
                if let Ok(agent) = &agent {
                    local.use_log(Arc::clone(agent.lease().log()), "a disk in memory");
                }
                agent
            }
        };
        let agent = agent.expect("start node");
        let listener = common::bind_free();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let (served, s) = (shared.clone(), Arc::clone(&stop));
        let thread = std::thread::spawn(move || serve(listener, served, s));
        let node = Node {
            name,
            addr,
            agent,
            shared,
            events,
            stop,
        };
        (node, thread)
    }

    /// Was an event like this reported?
    pub fn saw(&self, like: impl Fn(&AgentEvent) -> bool) -> bool {
        self.events.lock().unwrap().iter().any(|(_, e)| like(e))
    }

    pub fn released(&self) -> bool {
        self.saw(|e| matches!(e, AgentEvent::Released { .. }))
    }

    pub fn fenced(&self) -> bool {
        self.saw(|e| matches!(e, AgentEvent::Fenced { .. }))
    }

    pub fn replaced(&self) -> usize {
        let events = self.events.lock().unwrap();
        let replaced = |e: &&(Instant, AgentEvent)| matches!(e.1, AgentEvent::Replaced);
        events.iter().filter(replaced).count()
    }

    pub fn noted(&self, text: &str) -> bool {
        self.saw(|e| matches!(e, AgentEvent::Note(m) if m.contains(text)))
    }

    /// The notes since `from` that contain `text`.
    pub fn notes_since(&self, from: Instant, text: &str) -> Vec<String> {
        let events = self.events.lock().unwrap();
        let notes = events.iter().filter(|(at, _)| *at >= from);
        let notes = notes.filter_map(|(_, e)| match e {
            AgentEvent::Note(m) if m.contains(text) => Some(m.clone()),
            _ => None,
        });
        notes.collect()
    }

    /// When the node took `vol` over for the last time, and why.
    pub fn acquired(&self, vol: &str) -> Option<(Instant, String)> {
        let events = self.events.lock().unwrap();
        events.iter().rev().find_map(|(at, e)| match e {
            AgentEvent::Acquired { volume, why, .. } if *volume == test_id(vol) => {
                Some((*at, why.clone()))
            }
            _ => None,
        })
    }

    /// Stop cleanly, as a server process does on SIGTERM.
    pub fn stop(self) {
        self.stop.store(true, SeqCst);
        let _ = self.agent.lease().stop();
    }
}

/// Run rounds on every node until `done` holds.
pub fn rounds(nodes: &[&Node], what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        for n in nodes {
            n.agent.round().expect("round");
        }
        std::thread::sleep(policy().interval);
    }
}

/// A bucket with the volumes `va` and `vb` at the junctions `a` and `b`, and
/// their uuids.
pub fn setup() -> (Arc<dyn Bucket>, [u8; 16], [u8; 16]) {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let mut uuids = Vec::new();
    for v in ["va", "vb"] {
        let (fs, _sink) =
            create_volume(Arc::clone(&bucket), ROOT, test_id(v), "mkfs", 4096).unwrap();
        uuids.push(fs.uuid());
    }
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    ns.add(&bucket, ROOT, "a", test_id("va")).unwrap();
    ns.add(&bucket, ROOT, "b", test_id("vb")).unwrap();
    (bucket, uuids[0], uuids[1])
}

pub fn write_file(addr: &SocketAddr, uuid: &[u8; 16], name: &[u8], data: &[u8]) {
    let mut c = NfsClient::connect(addr);
    let clientid = establish_client(&mut c, b"writer");
    let ino = common::create_file(&mut c, uuid, clientid, ROOT_INO, name, 0o644);
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.write(0, nfs4::FILE_SYNC4, data);
    c.check_ok(b"write", ops);
}

pub fn read_file(addr: &SocketAddr, uuid: &[u8; 16], name: &[u8]) -> Vec<u8> {
    let mut c = NfsClient::connect(addr);
    let fh = c.lookup_fh(uuid, ROOT_INO, name).expect("lookup");
    c.read_all(uuid, fh.inode, 1 << 16)
}

pub fn locations(attrs: &[(u32, Vec<u8>)]) -> Vec<(String, String)> {
    common::cluster::decode_fs_locations(common::attr_raw(attrs, nfs4::FATTR4_FS_LOCATIONS))
}

// -- the way of a node to the store ------------------------------------------

/// What is wrong with some objects of the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Spoil {
    /// Every request for them fails, writes too.
    Error,
    /// Their content is junk.
    Garbage,
    /// They seem not to exist.
    Missing,
}

/// Directories whose objects are spoiled, for all nodes, until the rule is
/// taken away. No object is changed for this.
#[derive(Default)]
pub struct Spoiled {
    rules: Mutex<Vec<(String, Spoil)>>,
    /// Requests that were answered wrongly, by node.
    hits: Mutex<BTreeMap<String, u64>>,
}

impl Spoiled {
    pub fn add(&self, dir: &str, what: Spoil) {
        self.rules.lock().unwrap().push((dir.to_string(), what));
    }

    pub fn clear(&self) {
        self.rules.lock().unwrap().clear();
    }

    pub fn hits(&self, node: &str) -> u64 {
        self.hits.lock().unwrap().get(node).copied().unwrap_or(0)
    }

    /// The rule for an object or a directory.
    fn rule(&self, key: &str) -> Option<Spoil> {
        let rules = self.rules.lock().unwrap();
        let rule = rules.iter().find(|(dir, _)| under(key, dir));
        rule.map(|(_, what)| *what)
    }

    fn hit(&self, node: &str) {
        *self.hits.lock().unwrap().entry(node.into()).or_default() += 1;
    }
}

/// Is `key` the directory `dir`, or in it?
fn under(key: &str, dir: &str) -> bool {
    let rest = key.strip_prefix(dir);
    rest.is_some_and(|r| r.is_empty() || r.starts_with('/'))
}

/// A manifest that was stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    pub vol: VolumeId,
    pub generation: u64,
    pub epoch: u64,
    pub owner: String,
    pub session: u64,
    /// It tells of a loss.
    pub loss: bool,
}

/// What becomes of a request that was held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    /// It never arrives.
    Lost,
    /// It arrives, and its answer is lost.
    Stored,
}

/// What all nodes have created, in the order of the store.
#[derive(Default)]
pub struct Creates {
    /// Every manifest: the log itself is trimmed.
    pub stored: Vec<Stored>,
    /// A hash of each object that was ever created, also if it is deleted. Not of
    /// sessions and claims, which are replaced, nor of manifests: that of a former
    /// owner may come when its number was trimmed, and [`Self::stored`] has both.
    made: BTreeMap<String, u64>,
    /// Keys that were used again for something else. That must never happen: a
    /// cache or a reader may still have the first object.
    pub remade: Vec<String>,
}

pub fn hash(of: impl Hash) -> u64 {
    let mut h = DefaultHasher::new();
    of.hash(&mut h);
    h.finish()
}

/// Is this an object that a node replaces in the background?
fn is_of_session(key: &str) -> bool {
    key.contains("/session/") || key.contains("/nodes/")
}

/// See [`Line::cut_after`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ends {
    No,
    After(u64, Fate),
    Ended,
}

/// See [`Line::hold`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum Hold {
    No,
    /// For a create in one of these directories.
    Armed(Vec<String>),
    Held,
    LetGo(Fate),
}

/// The way of one node to the shared store. Unlike
/// [`churnfs_object::FaultBucket`] it can be cut so that no request is still
/// under way afterwards.
pub struct Line {
    node: String,
    store: Arc<MemObjectStore>,
    /// Requests hold it for reading while they run.
    cut: RwLock<bool>,
    /// See [`Self::give_up`].
    hopeless: AtomicBool,
    ends: Mutex<Ends>,
    spoiled: Arc<Spoiled>,
    hold: Mutex<Hold>,
    moved: Condvar,
    /// Requests that reached the store.
    passed: AtomicUsize,
    /// By all nodes.
    creates: Arc<Mutex<Creates>>,
    /// The thread that is in [`Self::aside`].
    aside: Mutex<Option<ThreadId>>,
}

impl Line {
    pub fn new(
        node: &str,
        store: Arc<MemObjectStore>,
        spoiled: Arc<Spoiled>,
        creates: Arc<Mutex<Creates>>,
    ) -> Line {
        Line {
            node: node.to_string(),
            store,
            cut: RwLock::new(false),
            hopeless: AtomicBool::new(false),
            ends: Mutex::new(Ends::No),
            spoiled,
            hold: Mutex::new(Hold::No),
            moved: Condvar::new(),
            passed: AtomicUsize::new(0),
            creates,
            aside: Mutex::new(None),
        }
    }

    /// What the test itself reads in `run` is not of the node: it passes also when
    /// the line is cut, and is not counted.
    pub fn aside<T>(&self, run: impl FnOnce() -> T) -> T {
        *self.aside.lock().unwrap() = Some(std::thread::current().id());
        let done = run();
        *self.aside.lock().unwrap() = None;
        done
    }

    /// From the return on, no request of the node reaches the store.
    pub fn cut(&self) {
        *self.cut.write().unwrap() = true;
    }

    /// Cut for good, and this is no outage that somebody would wait out: the
    /// process is to end.
    pub fn give_up(&self) {
        self.hopeless.store(true, SeqCst);
        self.cut();
    }

    /// So many more requests pass, `fate` is that of the one after them, and then
    /// the line is cut, until [`Self::heal`]. Requests for sessions are not counted,
    /// because they depend on the time; they end with the others.
    pub fn cut_after(&self, requests: u64, fate: Fate) {
        *self.ends.lock().unwrap() = Ends::After(requests, fate);
    }

    pub fn is_cut(&self) -> bool {
        *self.cut.read().unwrap() || *self.ends.lock().unwrap() == Ends::Ended
    }

    pub fn heal(&self) {
        *self.ends.lock().unwrap() = Ends::No;
        *self.cut.write().unwrap() = false;
    }

    /// Requests that reached the store so far.
    pub fn passed(&self) -> usize {
        self.passed.load(SeqCst)
    }

    /// Stop the next create of an object in `dir`, until [`Self::let_go`]. If one
    /// is held already, that is the one: nobody could let it go otherwise.
    pub fn hold(&self, dir: &str) {
        self.hold_in(&[dir.to_string()]);
    }

    /// The same for several directories: the first create in any of them.
    pub fn hold_in(&self, dirs: &[String]) {
        let hold = self.hold.lock().unwrap();
        let goes = |h: &mut Hold| matches!(h, Hold::LetGo(_));
        let mut hold = self.moved.wait_while(hold, goes).unwrap();
        if *hold != Hold::Held {
            *hold = Hold::Armed(dirs.to_vec());
        }
    }

    /// Let requests pass again. An error if one is held.
    pub fn hold_none(&self) -> Result<(), String> {
        let mut hold = self.hold.lock().unwrap();
        if *hold == Hold::Held {
            return Err("a request is held".into());
        }
        *hold = Hold::No;
        Ok(())
    }

    pub fn is_held(&self) -> bool {
        *self.hold.lock().unwrap() == Hold::Held
    }

    /// Also if the line was cut meanwhile. Returns once the request has arrived, or is
    /// lost.
    pub fn let_go(&self, fate: Fate) {
        let mut hold = self.hold.lock().unwrap();
        assert_eq!(*hold, Hold::Held);
        *hold = Hold::LetGo(fate);
        self.moved.notify_all();
        let goes = |h: &mut Hold| *h == Hold::LetGo(fate);
        drop(self.moved.wait_while(hold, goes).unwrap());
    }

    /// Some: the caller does that, and says [`Self::gone`] then.
    fn wait_if_held(&self, key: &str) -> Option<Fate> {
        let mut hold = self.hold.lock().unwrap();
        match &*hold {
            Hold::Armed(dirs) if dirs.iter().any(|d| under(key, d)) => *hold = Hold::Held,
            _ => return None,
        }
        loop {
            hold = self.moved.wait(hold).unwrap();
            if let Hold::LetGo(fate) = *hold {
                return Some(fate);
            }
        }
    }

    fn gone(&self) {
        *self.hold.lock().unwrap() = Hold::No;
        self.moved.notify_all();
    }

    /// Send a request for `key`, which `run` does. It gets the rule that spoils
    /// the object.
    fn request<T, E: From<io::Error>>(
        &self,
        key: &str,
        run: impl FnOnce(Option<Spoil>) -> Result<T, E>,
    ) -> Result<T, E> {
        if *self.aside.lock().unwrap() == Some(std::thread::current().id()) {
            return run(None);
        }
        // Under way as long as this lives.
        let line = self.cut.read().unwrap();
        let fate = self.fate(key);
        if self.hopeless.load(SeqCst) {
            return Err(io::Error::other("the process ends").into());
        }
        if *line || fate == Some(Fate::Lost) {
            return Err(failed("the line is cut").into());
        }
        self.passed.fetch_add(1, SeqCst);
        let rule = self.spoiled.rule(key);
        if rule == Some(Spoil::Error) {
            self.spoiled.hit(&self.node);
            return Err(failed("the object is spoiled").into());
        }
        let done = run(rule)?;
        match fate {
            Some(_) => Err(failed("the answer is lost").into()),
            None => Ok(done),
        }
    }

    /// Of a request that begins now. None: it gets its answer.
    fn fate(&self, key: &str) -> Option<Fate> {
        let mut ends = self.ends.lock().unwrap();
        match &mut *ends {
            Ends::No => None,
            Ends::Ended => Some(Fate::Lost),
            Ends::After(..) if is_of_session(key) => None,
            Ends::After(0, fate) => {
                let fate = *fate;
                *ends = Ends::Ended;
                Some(fate)
            }
            Ends::After(n, _) => {
                *n -= 1;
                None
            }
        }
    }

    /// One that reads `key`.
    fn read<T>(
        &self,
        key: &str,
        run: impl FnOnce(Option<Spoil>) -> io::Result<T>,
    ) -> io::Result<T> {
        self.request(key, |rule| {
            if rule.is_some() {
                self.spoiled.hit(&self.node);
            }
            run(rule)
        })
    }

    fn create<T>(
        &self,
        key: &str,
        data: Vec<u8>,
        put: impl Fn(&MemObjectStore, Vec<u8>) -> Result<T, CreateError>,
    ) -> Result<T, CreateError> {
        let put = |data: Vec<u8>| {
            let manifest = key.contains("/manifest/").then(|| data.clone());
            let content = (manifest.is_none() && !is_of_session(key)).then(|| hash(&data));
            // Held, so that the list has the order of the store.
            let mut creates = self.creates.lock().unwrap();
            let done = put(&self.store, data)?;
            if let Some(content) = content {
                let before = creates.made.insert(key.to_string(), content);
                if before.is_some_and(|b| b != content) {
                    creates.remade.push(key.to_string());
                }
            }
            if let Some(m) = manifest.and_then(|raw| Manifest::decode(&raw).ok()) {
                creates.stored.push(Stored {
                    vol: m.volume(),
                    generation: m.generation,
                    epoch: m.epoch,
                    owner: m.owner,
                    session: m.session,
                    loss: m.loss.is_some(),
                });
            }
            Ok(done)
        };
        match self.wait_if_held(key) {
            Some(Fate::Lost) => {
                self.gone();
                Err(failed("lost").into())
            }
            Some(Fate::Stored) => {
                let done = put(data);
                self.gone();
                done?;
                Err(failed("the answer is lost").into())
            }
            None => self.request(key, |_| put(data)),
        }
    }
}

fn failed(what: &str) -> io::Error {
    unavailable(io::ErrorKind::Other, format!("injected: {what}"))
}

/// A listing of `dir` as `rule` shows it.
fn listed<T>(
    line: &Line,
    dir: &str,
    found: Vec<T>,
    key: impl Fn(&T) -> &str,
) -> io::Result<Vec<T>> {
    let rule = line.spoiled.rule(dir);
    let missing = |k: &str| line.spoiled.rule(k) == Some(Spoil::Missing);
    let all = found.len();
    let left: Vec<T> = found.into_iter().filter(|t| !missing(key(t))).collect();
    if rule.is_some() || left.len() < all {
        line.spoiled.hit(&line.node);
    }
    Ok(left)
}

const JUNK: &[u8] = b"\xffjunk\xff";

impl Bucket for Line {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.create(key, data, |s, data| s.put_create(key, data))
    }

    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.create(key, data, |s, data| s.put_create_etag(key, data))
    }

    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.read(key, |rule| {
            let found = self.store.get(key)?;
            Ok(match rule {
                Some(Spoil::Missing) => None,
                Some(_) => found.map(|_| JUNK.to_vec()),
                None => found,
            })
        })
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.read(key, |rule| {
            let found = self.store.get_range(key, start, len)?;
            Ok(match rule {
                Some(Spoil::Missing) => None,
                Some(_) => found.map(|d| vec![0xff; d.len()]),
                None => found,
            })
        })
    }

    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.read(key, |rule| {
            let found = self.store.get_if_changed(key, known)?;
            Ok(match (rule, found) {
                (Some(Spoil::Missing), _) => Fetched::Missing,
                (Some(_), Fetched::Object { etag, .. }) => Fetched::Object {
                    data: JUNK.to_vec(),
                    etag,
                },
                (_, found) => found,
            })
        })
    }

    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.read(key, |rule| match rule {
            Some(Spoil::Missing) => Ok(None),
            _ => self.store.head(key),
        })
    }

    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.request(dir, |_| {
            listed(self, dir, self.store.list_after(dir, after)?, |k| k)
        })
    }

    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        self.request(dir, |_| {
            listed(self, dir, self.store.list_meta(dir, after)?, |(k, _)| k)
        })
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        self.request(key, |_| self.store.delete(key))
    }

    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.request(key, |_| self.store.put(key, data))
    }

    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.request(key, |_| self.store.put_etag(key, data))
    }

    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        self.request(key, |_| self.store.put_if_match(key, data, expected))
    }
}

// -- a cluster that runs by itself -------------------------------------------

/// Nothing takes this long unless it hangs.
const LIMIT: Duration = Duration::from_secs(60);

pub struct Vol {
    pub id: String,
    pub junction: String,
    pub uuid: [u8; 16],
}

pub struct RigOptions {
    /// `va`, `vb`, ... at the junctions `a`, `b`, ...
    pub volumes: usize,
    /// `n1`, `n2`, ...
    pub nodes: usize,
    /// Which of them is the controller at first, counted from 1.
    pub controller: usize,
    /// After a takeover. The first one, for an empty volume, has none.
    pub grace: Duration,
    pub liveness: LivenessPolicy,
    pub gc: GcPolicy,
    /// What each node may serve at most.
    pub volumes_per_node: usize,
    /// What a confirmation promises. The nodes do not read it.
    pub level: Level,
    /// Each node has a log of its own.
    pub logs: bool,
    /// No change is committed because it is old: somebody has to ask for it.
    pub on_demand: bool,
}

impl Default for RigOptions {
    fn default() -> Self {
        RigOptions {
            volumes: 3,
            nodes: 4,
            controller: 1,
            grace: Duration::ZERO,
            liveness: LivenessPolicy {
                interval: Duration::from_millis(100),
                stale_after: Duration::from_millis(1500),
                margin: Duration::from_millis(500),
            },
            gc: GcPolicy::eager(),
            volumes_per_node: 1,
            level: Level::S3,
            logs: false,
            on_demand: false,
        }
    }
}

/// The name service: the newest process of every node.
type Directory = Arc<Mutex<BTreeMap<String, SocketAddr>>>;

/// A node with its own way to the store and its own threads.
pub struct Member {
    pub node: Node,
    pub line: Arc<Line>,
    /// The test did something to it, so it may lose its lease.
    hurt: bool,
    rounds: Option<JoinHandle<()>>,
    server: Option<JoinHandle<()>>,
}

impl Member {
    fn is_dead(&self) -> bool {
        self.server.is_none()
    }

    fn serves(&self, uuid: &[u8; 16]) -> bool {
        let slot = self.node.shared.slots.get(uuid);
        slot.is_some_and(|s| s.serving())
    }
}

pub struct Rig {
    pub store: Arc<MemObjectStore>,
    pub vols: Vec<Vol>,
    pub spoiled: Arc<Spoiled>,
    nodes: BTreeMap<String, Member>,
    /// Earlier processes of nodes that were started again.
    former: Vec<Member>,
    opts: RigOptions,
    /// By node: the disk with its log.
    pub disks: BTreeMap<String, SimDisk>,
    directory: Directory,
    creates: Arc<Mutex<Creates>>,
}

impl Rig {
    /// A cluster whose volumes are all served. If nothing else decides, they
    /// are on the first nodes in order, and the last nodes are free.
    pub fn new(opts: RigOptions) -> Rig {
        assert!(opts.volumes <= opts.nodes * opts.volumes_per_node);
        assert!(opts.logs || opts.level == Level::S3, "no log confirms");
        let (volumes, nodes, first) = (opts.volumes, opts.nodes, opts.controller);
        let mut rig = Rig {
            store: Arc::new(MemObjectStore::new()),
            vols: Vec::new(),
            spoiled: Arc::default(),
            nodes: BTreeMap::new(),
            former: Vec::new(),
            opts,
            disks: BTreeMap::new(),
            directory: Arc::default(),
            creates: Arc::default(),
        };
        let first = format!("n{first}");
        rig.start(&first);
        rig.until("a controller", |r| r.controller().is_some());
        let names: Vec<String> = (1..=nodes).map(|i| format!("n{i}")).collect();
        for name in names.iter().filter(|n| **n != first) {
            rig.start(name);
        }
        rig.until("all nodes in the table", |r| r.members().len() == nodes);
        assert_eq!(rig.controller(), Some(first));
        for _ in 0..volumes {
            rig.add_volume();
        }
        rig.until_served();
        // Nobody has anything to reclaim.
        for m in rig.nodes.values() {
            m.node.shared.exit_grace_period();
        }
        rig
    }

    /// Make one more volume with a junction. Returns its place in `vols`.
    pub fn add_volume(&mut self) -> usize {
        let junction = char::from(b'a' + self.vols.len() as u8).to_string();
        let id = format!("v{junction}");
        let bucket = Arc::clone(&self.store) as Arc<dyn Bucket>;
        let (fs, _sink) =
            create_volume(Arc::clone(&bucket), ROOT, test_id(&id), "mkfs", 1 << 16).unwrap();
        let uuid = fs.uuid();
        drop(fs);
        let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
        ns.add(&bucket, ROOT, &junction, test_id(&id)).unwrap();
        self.vols.push(Vol { id, junction, uuid });
        self.vols.len() - 1
    }

    /// The newest process of a node, also if it is dead.
    pub fn node(&self, name: &str) -> &Node {
        &self.member(name).node
    }

    pub fn line(&self, name: &str) -> &Line {
        &self.member(name).line
    }

    pub fn member(&self, name: &str) -> &Member {
        self.nodes.get(name).expect("a node of the rig")
    }

    /// The process that ran as `name` before the one that does now.
    pub fn former(&self, name: &str) -> &Member {
        let of = |m: &&Member| m.node.name == name;
        self.former.iter().rev().find(of).expect("started twice")
    }

    /// The nodes that were not killed.
    pub fn alive(&self) -> Vec<String> {
        let alive = self.nodes.iter().filter(|(_, m)| !m.is_dead());
        alive.map(|(name, _)| name.clone()).collect()
    }

    /// The nodes that are alive and have no volume.
    pub fn spares(&self) -> Vec<String> {
        let busy: BTreeSet<String> = self.owners().into_values().map(|(n, _)| n).collect();
        let mut alive = self.alive();
        alive.retain(|n| !busy.contains(n));
        alive
    }

    /// Node and epoch of every volume by its newest manifest. Read from the
    /// store, not from a node.
    pub fn owners(&self) -> BTreeMap<String, (String, u64)> {
        let owner = |v: &Vol| {
            let m = self.manifest(&v.id);
            (v.id.clone(), (m.owner, m.epoch))
        };
        self.vols.iter().map(owner).collect()
    }

    pub fn owner(&self, vol: &str) -> String {
        self.manifest(vol).owner
    }

    fn manifest(&self, vol: &str) -> Manifest {
        let keys = VolumeKeys::new(ROOT, test_id(vol)).unwrap();
        let log = ManifestLog::in_bucket(Arc::clone(&self.store) as _, &keys);
        log.head(0).unwrap().expect("a manifest")
    }

    /// The directory of the manifests of `vol`.
    pub fn manifests(&self, vol: &str) -> String {
        VolumeKeys::new(ROOT, test_id(vol)).unwrap().manifest_dir()
    }

    /// The objects in `dir`, from the store.
    pub fn objects(&self, dir: &str) -> BTreeMap<String, Vec<u8>> {
        let keys = self.store.list_after(dir, None).unwrap();
        let get = |k: String| Some((k.clone(), self.store.get(&k).unwrap()?));
        keys.into_iter().filter_map(get).collect()
    }

    /// Every manifest of `vol` that a node has stored, in order.
    pub fn stored(&self, vol: &str) -> Vec<Stored> {
        let creates = self.creates.lock().unwrap();
        (creates.stored.iter())
            .filter(|s| s.vol == test_id(vol))
            .cloned()
            .collect()
    }

    /// The nodes that answer for `vol` now, earlier processes included.
    pub fn serving(&self, vol: &str) -> Vec<String> {
        let vol = self.vols.iter().find(|v| v.id == vol).expect("a volume");
        let all = self.nodes.values().chain(&self.former);
        let serving = all.filter(|m| m.serves(&vol.uuid));
        serving.map(|m| m.node.name.clone()).collect()
    }

    /// Is the node that serves `vol` in its grace period for it?
    pub fn in_grace(&self, vol: &str) -> bool {
        let uuid = self
            .vols
            .iter()
            .find(|v| v.id == vol)
            .expect("a volume")
            .uuid;
        self.node(&self.owner(vol)).shared.state.in_grace(&uuid)
    }

    /// The controller by the newest decision in the store.
    pub fn controller(&self) -> Option<String> {
        let ctl = ControlLog::new(Arc::clone(&self.store) as _, ROOT).unwrap();
        ctl.head().unwrap().map(|c| c.controller)
    }

    fn members(&self) -> Vec<String> {
        let table = MembersTable::new(Arc::clone(&self.store) as _, ROOT).unwrap();
        table.refresh().unwrap();
        let table = table.get();
        table.map_or(Vec::new(), |t| {
            t.nodes.iter().map(|m| m.node.clone()).collect()
        })
    }

    /// Let nodes die, all at the same moment: from the store's side first, and
    /// then from that of the clients. When this returns, nothing of them can
    /// reach either. There is no clean stop and no last beat; what they had in
    /// memory stays there. Returns since when they are dead.
    pub fn kill(&mut self, names: &[&str]) -> Instant {
        let of = |m: &&mut Member| names.contains(&m.node.name.as_str());
        let mut dying: Vec<&mut Member> = self.nodes.values_mut().filter(of).collect();
        assert_eq!(dying.len(), names.len());
        dying.iter_mut().for_each(|m| m.hurt = true);
        end(&mut dying);
        Instant::now()
    }

    /// Stop a node as the server program does on SIGTERM, and after a move. It can
    /// be started again.
    pub fn stop_cleanly(&mut self, name: &str) {
        let m = self.nodes.get_mut(name).expect("a node of the rig");
        m.hurt = true;
        m.node.agent.stop();
        m.node.stop.store(true, SeqCst);
        let server = m.server.take().expect("it runs");
        let _ = server.join();
        // The server does not wait for its last commits, see `setup` in `start`.
        for slot in m.node.shared.slots.all() {
            slot.fs.write().unwrap().commit().expect("the last commit");
        }
        m.node.agent.lease().stop_clean().expect("the last beat");
    }

    /// Take the store away from a node, and nothing else. Returns since when.
    pub fn cut(&mut self, name: &str) -> Instant {
        let m = self.nodes.get_mut(name).expect("a node of the rig");
        m.hurt = true;
        m.line.cut();
        Instant::now()
    }

    pub fn heal(&self, name: &str) {
        self.line(name).heal();
    }

    /// From now on nodes are started with this limit.
    pub fn set_volumes_per_node(&mut self, most: usize) {
        self.opts.volumes_per_node = most;
    }

    /// Start a process as `name`. An earlier one that was killed or cut stays
    /// in memory, see [`Self::former`]. Returns once it has the node ID.
    pub fn start(&mut self, name: &str) {
        if let Some(m) = self.nodes.remove(name) {
            assert!(m.hurt, "{name} runs");
            self.former.push(m);
        }
        if self.opts.logs {
            // What is left of the process before does not get at this one.
            let disk = SimDisk::new(1);
            if let Some(before) = self.disks.get(name) {
                disk.put_back(&before.copy());
            }
            self.disks.insert(name.to_string(), disk);
        }
        let (store, creates) = (Arc::clone(&self.store), Arc::clone(&self.creates));
        let line = Line::new(name, store, Arc::clone(&self.spoiled), creates);
        let line = Arc::new(line);
        let bucket = Arc::clone(&line) as Arc<dyn Bucket>;
        let cfg = ClusterConfig {
            liveness: self.opts.liveness.clone(),
            grace: self.opts.grace,
            gc: Some(self.opts.gc.clone()),
            ..config(&bucket, name)
        };
        let mut limits = Limits::default();
        let on_demand = self.opts.on_demand;
        let most = self.opts.volumes_per_node;
        if on_demand {
            limits.unsaved = Duration::from_secs(3600);
        }
        let setup = |s: &mut Shared| {
            s.set_max_volumes(most);
            if on_demand {
                s.set_txg_interval_ms(3_600_000);
            }
            // For `kill`: nothing can be committed any more.
            s.drain_limit = Duration::from_millis(100);
            s.last_commit_limit = Duration::ZERO;
        };
        let serve = |listener: TcpListener, shared: Shared, stop: Arc<AtomicBool>| {
            let _ = churnfs_nfs::server::serve_concurrent_until(listener, shared, stop);
        };
        let (node, server) = Node::launch(
            cfg,
            self.disks.get(name).map(|disk| (disk, limits)),
            AcceptLoss::default(),
            setup,
            serve,
        );
        let rounds = node.agent.spawn();
        let mut directory = self.directory.lock().unwrap();
        directory.insert(name.to_string(), node.addr);
        let member = Member {
            node,
            line,
            hurt: false,
            rounds: Some(rounds),
            server: Some(server),
        };
        self.nodes.insert(name.to_string(), member);
    }

    /// Wait until `done` holds.
    pub fn until(&self, what: &str, mut done: impl FnMut(&Rig) -> bool) {
        let deadline = Instant::now() + LIMIT;
        while !done(self) {
            self.assert_unhurt();
            if Instant::now() > deadline {
                self.print();
                panic!("timed out: {what}");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Wait until each volume is served, and by one node.
    pub fn until_served(&self) {
        let served = |r: &Rig, v: &Vol| r.serving(&v.id).len() == 1;
        self.until("every volume is served", |r| {
            r.vols.iter().all(|v| served(r, v))
        });
    }

    /// Wait until a later epoch than `before` of `vol` is served. Returns when
    /// that was reported.
    pub fn until_taken(&self, vol: &str, before: u64) -> Instant {
        let mut at = None;
        self.until(&format!("{vol} is taken over"), |r| {
            let (owner, epoch) = r.owners()[vol].clone();
            let node = r.nodes.get(&owner).expect("a node of the rig");
            at = node.node.acquired(vol).map(|(at, _)| at);
            epoch > before && r.serving(vol) == [owner] && at.is_some()
        });
        at.unwrap()
    }

    /// A node that the test did not touch must not lose its lease. If it does,
    /// its threads did not run for too long.
    fn assert_unhurt(&self) {
        for (name, m) in self.nodes.iter().filter(|(_, m)| !m.hurt) {
            let lost = m.node.fenced() || m.node.replaced() > 0;
            if lost {
                self.print();
            }
            assert!(!lost, "the machine was too slow: {name} lost its lease");
        }
    }

    fn print(&self) {
        eprintln!("owners: {:?}", self.owners());
        eprintln!("controller: {:?}", self.controller());
        for m in self.nodes.values().chain(&self.former) {
            let events = m.node.events.lock().unwrap();
            let owned = m.node.agent.owned_volumes();
            eprintln!("{} (dead: {}) has {owned:?}:", m.node.name, m.is_dead());
            for (at, e) in events.iter().rev().take(10).rev() {
                eprintln!("  {:.1?} ago: {e:?}", at.elapsed());
            }
        }
    }

    /// Clients that write into each of these volumes.
    pub fn write_to(&self, vols: &[usize], clients_per_volume: usize) -> Load {
        static LOADS: AtomicUsize = AtomicUsize::new(0);
        let (load, stop) = (LOADS.fetch_add(1, SeqCst), Arc::<AtomicBool>::default());
        let ledger = Arc::new(Ledger::default());
        let mut threads = Vec::new();
        for &vol in vols {
            for i in 0..clients_per_volume {
                let writer = Writer {
                    directory: Arc::clone(&self.directory),
                    ledger: Arc::clone(&ledger),
                    stop: Arc::clone(&stop),
                    vol,
                    junction: self.vols[vol].junction.clone(),
                    uuid: self.vols[vol].uuid,
                    file: format!("load{load}-{i}"),
                    conns: Conns::new(),
                    at: None,
                    ino: None,
                    sure: false,
                    era: Era::default(),
                    may_lose: self.opts.level == Level::Local { taken: true },
                    opens: 0,
                };
                threads.push(std::thread::spawn(move || writer.run()));
            }
        }
        Load {
            stop,
            ledger,
            threads,
        }
    }

    /// Clients that write into all volumes.
    pub fn write_all(&self, clients_per_volume: usize) -> Load {
        let all: Vec<usize> = (0..self.vols.len()).collect();
        self.write_to(&all, clients_per_volume)
    }

    /// A connection to a node that serves `vol`, found through the namespace.
    pub fn connect(&self, vol: usize) -> NfsClient {
        let (mut conns, mut found) = (Conns::new(), None);
        self.until("a client finds the volume", |r| {
            found = locate(&mut conns, &r.directory, &r.vols[vol].junction, 0).unwrap();
            found.is_some()
        });
        conns.remove(&found.unwrap()).unwrap()
    }
}

/// See [`Rig::kill`].
fn end(dying: &mut [&mut Member]) {
    dying.iter().for_each(|m| m.line.cut());
    for m in dying.iter() {
        m.node.agent.stop();
        m.node.stop.store(true, SeqCst);
    }
    for m in dying.iter_mut() {
        if let Some(server) = m.server.take() {
            let _ = server.join();
        }
    }
}

impl Drop for Rig {
    /// Everybody dies. What remains in memory ends its threads.
    fn drop(&mut self) {
        let mut all: Vec<&mut Member> = self.nodes.values_mut().collect();
        all.extend(&mut self.former);
        end(&mut all);
        for m in all {
            let _ = m.node.agent.lease().stop();
            // A panic of the test must not hang here.
            if let Some(rounds) = m.rounds.take().filter(|_| !std::thread::panicking()) {
                let _ = rounds.join();
            }
        }
    }
}

// -- clients that write, and what they know ----------------------------------

pub const BLOCK: usize = 4096;
/// Blocks of a file. Small, so that most writes overwrite something.
const BLOCKS: u64 = 12;

/// What the write number `seed` puts at `offset` of `file`.
pub fn content(file: &str, offset: u64, seed: u64) -> Vec<u8> {
    let name = file
        .bytes()
        .fold(7u64, |h, b| h * 31 % 1_000_003 + b as u64);
    let mut out = seed.to_be_bytes().to_vec();
    let mut x = (seed << 32) ^ (name << 12) ^ offset ^ 0x9e37_79b9_7f4a_7c15;
    while out.len() < BLOCK {
        x = x.wrapping_mul(0x5851_f42d_4c95_7f2d).rotate_left(23) + 1;
        out.extend(x.to_be_bytes());
    }
    out
}

/// Volume, file and offset.
pub type Place = (usize, String, u64);

/// What a confirmation promises.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Level {
    /// The change is in the bucket.
    #[default]
    S3,
    /// It is on the disk of the node. `taken`: a volume went to a node that did not
    /// have the log of its owner, which may take back the last changes.
    Local { taken: bool },
}

/// The most that such a takeover may lose, back from the last confirmation.
pub const UNSAVED: Duration = Duration::from_secs(10);

/// The process that answered: its write verifier.
pub type Era = [u8; 8];

/// A write that was sent, and when for the first time.
#[derive(Clone, Copy, Debug)]
struct Sent {
    seed: u64,
    tick: u64,
    at: Instant,
}

/// One that was confirmed.
#[derive(Clone, Copy, Debug)]
struct Kept {
    sent: Sent,
    tick: u64,
    at: Instant,
    era: Era,
}

/// One block. Both in the order of the writes.
#[derive(Default)]
struct Writes {
    confirmed: Vec<Kept>,
    /// Never confirmed. Each may be there or not.
    open: Vec<Sent>,
}

/// Orders what the clients of all ledgers see: of two events that do not overlap
/// the later one has the larger tick.
fn tick() -> u64 {
    static TICKS: AtomicU64 = AtomicU64::new(1);
    TICKS.fetch_add(1, SeqCst)
}

/// What clients sent and what was confirmed to them.
#[derive(Default)]
pub struct Ledger {
    blocks: Mutex<BTreeMap<Place, Writes>>,
    /// The volume and the time of every confirmation.
    times: Mutex<Vec<(usize, Instant)>>,
    /// Answers that no client may get.
    wrong: Mutex<Vec<String>>,
}

impl Ledger {
    /// The write `seed` is about to be sent.
    pub fn sends(&self, place: &Place, seed: u64) {
        self.sends_at(place, seed, Instant::now());
    }

    pub fn sends_at(&self, place: &Place, seed: u64, at: Instant) {
        let mut blocks = self.blocks.lock().unwrap();
        let tick = tick();
        let sent = Sent { seed, tick, at };
        blocks.entry(place.clone()).or_default().open.push(sent);
    }

    /// The last write to `place` was confirmed: a crash must not take it back.
    pub fn confirm(&self, place: &Place) {
        self.confirm_by(place, [0; 8]);
    }

    /// The same, and which process said so.
    pub fn confirm_by(&self, place: &Place, era: Era) {
        self.confirm_at(place, era, Instant::now());
    }

    pub fn confirm_at(&self, place: &Place, era: Era, at: Instant) {
        let mut blocks = self.blocks.lock().unwrap();
        let w = blocks.get_mut(place).expect("sent before");
        let sent = w.open.pop().expect("sent before");
        let tick = tick();
        w.confirmed.push(Kept {
            sent,
            tick,
            at,
            era,
        });
        self.times.lock().unwrap().push((place.0, at));
    }

    fn wrong(&self, what: String) {
        self.wrong.lock().unwrap().push(what);
    }

    /// What is missing in volumes of which no manifest tells of a loss.
    fn untold(ledgers: &[Ledger], found: &BTreeMap<Place, Vec<u8>>, rig: &Rig) -> Vec<String> {
        let mut wrong = Vec::new();
        for l in ledgers {
            let places: Vec<Place> = l.blocks.lock().unwrap().keys().cloned().collect();
            for place in places {
                let data = found.get(&place).map_or(&[][..], |d| d);
                let told = || rig.stored(&rig.vols[place.0].id).iter().any(|m| m.loss);
                if let Some(e) = l.judge(&place, data).err().filter(|_| !told()) {
                    wrong.push(format!("lost without a word: {e}"));
                }
            }
        }
        wrong
    }

    /// May `place` hold `data`?
    pub fn judge(&self, place: &Place, data: &[u8]) -> Result<(), String> {
        let blocks = self.blocks.lock().unwrap();
        let Some(w) = blocks.get(place) else {
            return Ok(());
        };
        let Some(last) = w.confirmed.last() else {
            return Ok(());
        };
        let open = w.open.iter().filter(|s| s.tick > last.tick);
        let (open, confirmed): (Vec<u64>, _) = (open.map(|s| s.seed).collect(), last.sent.seed);
        let found = match write_in(place, data) {
            Some(seed) if seed == confirmed || open.contains(&seed) => return Ok(()),
            Some(seed) => format!("write {seed}"),
            None if data.len() < 8 => "nothing".to_string(),
            None => "something else".to_string(),
        };
        Err(format!(
            "{place:?}: write {confirmed} was confirmed, {open:?} sent since; found {found}"
        ))
    }

    /// May the volumes hold `found`, in which a block without data is missing? If
    /// `tail` is none, as [`Self::judge`] says of each block. Else a process that
    /// confirmed writes may have lost the last of them, but only so that an earlier
    /// state is there, and only what it confirmed in the last `tail`:
    ///
    /// - nothing is there that was sent after a lost write was confirmed,
    /// - and no lost write was confirmed more than `tail` before the last
    ///   confirmed one was sent.
    ///
    /// Processes are not compared with each other: the one after a loss goes on
    /// from the earlier state. Nobody knows in which order writes that overlap were
    /// done.
    pub fn judge_all(
        ledgers: &[Ledger],
        found: &BTreeMap<Place, Vec<u8>>,
        tail: Option<Duration>,
    ) -> Vec<String> {
        #[derive(Default)]
        struct OfEra {
            lost: Vec<(Place, Kept)>,
            there: Vec<(Place, Kept)>,
            last: Option<Instant>,
        }
        let mut wrong = Vec::new();
        let mut eras: BTreeMap<Era, OfEra> = BTreeMap::new();
        for l in ledgers {
            let places: Vec<Place> = l.blocks.lock().unwrap().keys().cloned().collect();
            for place in places {
                let data = found.get(&place).map_or(&[][..], |d| d);
                let Some(_) = tail else {
                    wrong.extend(l.judge(&place, data).err());
                    continue;
                };
                let blocks = l.blocks.lock().unwrap();
                let w = &blocks[&place];
                let sent = w.confirmed.iter().map(|k| &k.sent).chain(&w.open);
                let there = match write_in(&place, data) {
                    Some(seed) => sent.clone().find(|s| s.seed == seed).map(|s| s.tick),
                    // Ticks begin with 1.
                    None => data.iter().all(|b| *b == 0).then_some(0),
                };
                let Some(there) = there else {
                    let sent: Vec<u64> = sent.map(|s| s.seed).collect();
                    wrong.push(format!(
                        "{place:?}: something else than the writes {sent:?}"
                    ));
                    continue;
                };
                for k in &w.confirmed {
                    let era = eras.entry(k.era).or_default();
                    era.last = era.last.max(Some(k.sent.at));
                    if k.sent.tick > there {
                        era.lost.push((place.clone(), *k));
                    } else if k.sent.tick == there {
                        era.there.push((place.clone(), *k));
                    }
                }
            }
        }
        for OfEra { lost, there, last } in eras.into_values() {
            for (place, l) in lost {
                let after = there.iter().find(|(_, i)| i.sent.tick > l.tick);
                if let Some((other, i)) = after {
                    wrong.push(format!(
                        "{place:?}: write {} is lost, but write {} to {other:?} is there, which \
                         was sent after that was confirmed",
                        l.sent.seed, i.sent.seed
                    ));
                }
                let late = last.map_or(Duration::ZERO, |t| t.saturating_duration_since(l.at));
                if tail.is_some_and(|tail| late > tail) {
                    wrong.push(format!(
                        "{place:?}: write {} is lost, and was confirmed {late:.1?} before the \
                         last one",
                        l.sent.seed
                    ));
                }
            }
        }
        wrong
    }

    /// The blocks with something confirmed, by file.
    fn files(&self, vol: usize) -> BTreeMap<String, Vec<u64>> {
        let mut files: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        for ((_, file, offset), _) in (self.blocks.lock().unwrap().iter())
            .filter(|((v, ..), w)| *v == vol && !w.confirmed.is_empty())
        {
            files.entry(file.clone()).or_default().push(*offset);
        }
        files
    }

    /// Compare everything with the volumes of `rig`: first as a client sees
    /// them, then, after all nodes have died, as they are in the store. The
    /// second look finds what a server had only in memory. Call it for each
    /// ledger of a test at once. What may be missing depends on
    /// [`RigOptions::level`]: at `Local` the store alone lacks the end of the logs,
    /// and a client misses something only if a volume went to another node.
    pub fn check(ledgers: &[Ledger], rig: Rig) {
        let mut wrong: Vec<String> = Vec::new();
        for l in ledgers {
            wrong.append(&mut l.wrong.lock().unwrap());
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        let (over_nfs, in_the_store) = match rig.opts.level {
            Level::S3 => (None, None),
            Level::Local { taken } => (taken.then_some(UNSAVED), Some(UNSAVED)),
        };
        rig.until_served();
        let mut found = BTreeMap::new();
        for (vol, v) in rig.vols.iter().enumerate() {
            let mut c = rig.connect(vol);
            for (file, offsets) in ledgers.iter().flat_map(|l| l.files(vol)) {
                let ino = match c.lookup_fh(&v.uuid, ROOT_INO, file.as_bytes()) {
                    Ok(fh) => fh.inode,
                    Err(nfs4::NFS4ERR_NOENT) => continue,
                    Err(status) => {
                        wrong.push(format!("over NFS: {} {file}: status {status}", v.id));
                        continue;
                    }
                };
                for offset in offsets {
                    let data = read_block(&mut c, &v.uuid, ino, offset);
                    found.insert((vol, file.clone(), offset), data);
                }
            }
        }
        let judged = Ledger::judge_all(ledgers, &found, over_nfs);
        wrong.extend(judged.iter().map(|e| format!("over NFS: {e}")));
        if over_nfs.is_some() {
            wrong.extend(Ledger::untold(ledgers, &found, &rig));
        }
        rig.assert_unhurt();
        let remade = rig.creates.lock().unwrap().remade.clone();
        assert!(
            remade.is_empty(),
            "made twice with different content: {remade:?}"
        );
        let (store, vols) = (Arc::clone(&rig.store), &rig.vols);
        rig.check_epochs();
        let vols: Vec<String> = vols.iter().map(|v| v.id.clone()).collect();
        drop(rig);
        found.clear();
        for (vol, id) in vols.iter().enumerate() {
            let (fs, _) =
                open_volume_read_only(Arc::clone(&store) as _, ROOT, test_id(id), None).unwrap();
            fs.check()
                .unwrap_or_else(|e| panic!("{id} is damaged: {e}"));
            for (file, offsets) in ledgers.iter().flat_map(|l| l.files(vol)) {
                let Some((ino, _)) = fs.lookup(ROOT_INO, file.as_bytes()).unwrap() else {
                    continue;
                };
                for offset in offsets {
                    let data = fs.read(ino, offset, BLOCK).unwrap();
                    found.insert((vol, file.clone(), offset), data);
                }
            }
        }
        let judged = Ledger::judge_all(ledgers, &found, in_the_store);
        wrong.extend(judged.iter().map(|e| format!("in the store: {e}")));
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// What is missing in `fs`, which holds the volume `vol`.
    pub fn compare(&self, vol: usize, fs: &Fs) -> Vec<String> {
        let mut wrong = Vec::new();
        for (file, offsets) in self.files(vol) {
            let Some((ino, _)) = fs.lookup(ROOT_INO, file.as_bytes()).unwrap() else {
                wrong.push(format!("in the store: no file {file} in volume {vol}"));
                continue;
            };
            for offset in offsets {
                let data = fs.read(ino, offset, BLOCK).unwrap();
                let judged = self.judge(&(vol, file.clone(), offset), &data);
                wrong.extend(judged.err().map(|e| format!("in the store: {e}")));
            }
        }
        wrong
    }
}

/// The write that `data`, found at `place`, is from. None: from none.
fn write_in((_, file, offset): &Place, data: &[u8]) -> Option<u64> {
    let seed = u64::from_be_bytes(data.get(..8)?.try_into().unwrap());
    (data == content(file, *offset, seed)).then_some(seed)
}

fn read_block(c: &mut NfsClient, uuid: &[u8; 16], ino: u64, offset: u64) -> Vec<u8> {
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.read(offset, BLOCK as u32);
    match c.check_ok(b"read", ops).pop() {
        Some(Reply::Read { data, .. }) => data,
        r => panic!("{r:?}"),
    }
}

impl Rig {
    /// Of every volume: the generations and epochs rise by one, and an epoch
    /// has one owner. Only an owner that was replaced may come later with a
    /// generation that is there or was trimmed; its session must end there.
    fn check_epochs(&self) {
        for v in &self.vols {
            let stored = self.stored(&v.id);
            let mut last = &stored[0];
            let mut over = BTreeSet::new();
            for m in &stored[1..] {
                assert!(!over.contains(&m.session), "{last:?} {m:?}");
                if m.epoch < last.epoch && m.generation <= last.generation {
                    over.insert(m.session);
                    continue;
                }
                assert_eq!(m.generation, last.generation + 1, "{last:?} {m:?}");
                // A node that got no answer may take a volume over twice.
                let same =
                    m.epoch == last.epoch && (&m.owner, m.session) == (&last.owner, last.session);
                assert!(same || m.epoch == last.epoch + 1, "{last:?} {m:?}");
                last = m;
            }
        }
    }
}

/// Clients that write until [`Self::stop`].
pub struct Load {
    stop: Arc<AtomicBool>,
    ledger: Arc<Ledger>,
    threads: Vec<JoinHandle<()>>,
}

impl Load {
    /// How many writes to `vol` were confirmed.
    pub fn confirmed(&self, vol: usize) -> usize {
        let times = self.ledger.times.lock().unwrap();
        times.iter().filter(|(v, _)| *v == vol).count()
    }

    /// The same between two moments.
    pub fn confirmed_between(&self, vol: usize, from: Instant, to: Instant) -> usize {
        let times = self.ledger.times.lock().unwrap();
        let counts = |(v, at): &&(usize, Instant)| *v == vol && (from..to).contains(at);
        times.iter().filter(counts).count()
    }

    /// Wait until some more writes to each of `vols` are confirmed.
    pub fn goes_on(&self, rig: &Rig, vols: &[usize]) {
        let before: Vec<usize> = vols.iter().map(|v| self.confirmed(*v)).collect();
        rig.until("clients go on", |_| {
            let mut now = vols.iter().zip(&before);
            now.all(|(v, before)| self.confirmed(*v) >= before + 5)
        });
    }

    /// What was confirmed.
    pub fn stop(self) -> Ledger {
        self.stop.store(true, SeqCst);
        for t in self.threads {
            t.join().expect("a client");
        }
        Arc::into_inner(self.ledger).expect("its clients have ended")
    }
}

/// A client with one file. It goes on with the next write only when the one
/// before is confirmed, and sends it again until then.
struct Writer {
    directory: Directory,
    ledger: Arc<Ledger>,
    stop: Arc<AtomicBool>,
    vol: usize,
    junction: String,
    uuid: [u8; 16],
    file: String,
    conns: Conns,
    /// The node that serves the volume, as far as is known.
    at: Option<SocketAddr>,
    /// None: look it up, or create it.
    ino: Option<u64>,
    /// A write into the file was confirmed, so the file must exist.
    sure: bool,
    /// The process that confirmed the last write.
    era: Era,
    /// The volume may go to a node that lacks the last changes, so that the file
    /// is gone all the same.
    may_lose: bool,
    /// Every OPEN has another owner, so that none is a repeated one.
    opens: usize,
}

impl Writer {
    fn run(mut self) {
        for seed in 1.. {
            let at = |i: u64| (i % BLOCKS) * BLOCK as u64;
            // Every third time two writes and a COMMIT, else a synced write.
            let offsets = match seed % 3 {
                0 => vec![at(seed * 5), at(seed * 5 + 1)],
                _ => vec![at(seed * 5)],
            };
            let place = |offset: &u64| (self.vol, self.file.clone(), *offset);
            let places: Vec<Place> = offsets.iter().map(place).collect();
            places.iter().for_each(|p| self.ledger.sends(p, seed));
            while self.write(&offsets, seed).is_none() {
                if self.stop.load(SeqCst) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            self.sure = true;
            let era = self.era;
            places.iter().for_each(|p| self.ledger.confirm_by(p, era));
            if self.stop.load(SeqCst) {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Some only if all of it was confirmed.
    fn write(&mut self, offsets: &[u64], seed: u64) -> Option<()> {
        if self.at.is_none() {
            let (conns, first) = (&mut self.conns, self.opens);
            let found = locate(conns, &self.directory, &self.junction, first);
            self.at = found.unwrap_or_else(|e| {
                self.ledger.wrong(e);
                None
            });
            self.opens += 1;
        }
        self.at?;
        let ino = self.open()?;
        let sync = offsets.len() == 1;
        let mut verifiers = Vec::new();
        for &offset in offsets {
            let stable = if sync {
                nfs4::FILE_SYNC4
            } else {
                nfs4::UNSTABLE4
            };
            let mut ops = Ops::new();
            ops.putfh(&self.uuid, ino);
            ops.write(offset, stable, &content(&self.file, offset, seed));
            let replies = self.call(ops)?;
            let whole =
                |r: &Reply| matches!(r, Reply::Written { count, .. } if *count as usize == BLOCK);
            assert!(whole(&replies[1]), "{replies:?}");
            verifiers.push(self.verifier()?);
        }
        if !sync {
            let mut ops = Ops::new();
            ops.putfh(&self.uuid, ino);
            ops.commit();
            self.call(ops)?;
            let now = self.verifier()?;
            if verifiers.iter().any(|v| *v != now) {
                // The server was another one when it had them.
                return None;
            }
        }
        self.era = self.verifier()?;
        Some(())
    }

    fn open(&mut self) -> Option<u64> {
        if let Some(ino) = self.ino {
            return Some(ino);
        }
        let mut ops = Ops::new();
        ops.setclientid(&[5; 8], format!("{}-{}", self.file, self.vol).as_bytes());
        let Reply::NewClient { id, confirm } = self.call(ops)?[0] else {
            panic!("no client ID");
        };
        let mut ops = Ops::new();
        ops.confirm(id, &confirm);
        self.call(ops)?;
        let owner = format!("open{}", self.opens);
        let mut ops = Ops::new();
        ops.putfh(&self.uuid, ROOT_INO);
        ops.open_create(id, owner.as_bytes(), 3, self.file.as_bytes(), 0o644);
        ops.getfh();
        let Reply::Fh(fh) = &self.call(ops)?[2] else {
            panic!("no filehandle");
        };
        self.ino = Some(fh.inode);
        self.ino
    }

    fn verifier(&self) -> Option<[u8; 8]> {
        Some(self.conns.get(&self.at?)?.verifier)
    }

    /// The replies if all is well. Else the next try begins anew.
    fn call(&mut self, ops: Ops) -> Option<Vec<Reply>> {
        let at = self.at?;
        let answer = self.conns.get_mut(&at)?.try_call(b"load", ops);
        if let Some((nfs4::NFS4_OK, replies)) = answer {
            return Some(replies);
        }
        self.at = None;
        if answer.is_none() {
            self.conns.remove(&at);
        }
        let gone = [nfs4::NFS4ERR_STALE, nfs4::NFS4ERR_NOENT];
        let gone = (answer.as_ref()).is_some_and(|(status, _)| gone.contains(status));
        if gone && self.may_lose {
            self.sure = false;
        }
        if !self.sure {
            // It may be gone with the node that made it, and its inode number
            // may belong to another file now.
            self.ino = None;
        }
        if let Some((status, _)) = answer {
            if !may_wait(status) && (self.sure || !gone) {
                let (file, vol) = (&self.file, self.vol);
                self.ledger
                    .wrong(format!("a client of {file} in volume {vol} got {status}"));
            }
        }
        None
    }
}

/// Statuses that say: ask again, or elsewhere.
pub fn may_wait(status: u32) -> bool {
    [
        nfs4::NFS4ERR_MOVED,
        nfs4::NFS4ERR_DELAY,
        nfs4::NFS4ERR_GRACE,
        nfs4::NFS4ERR_STALE_CLIENTID,
    ]
    .contains(&status)
}

/// The connections of a client. It keeps them, also to nodes that do not serve
/// its volume: with a new one for every question the clients of a few tests
/// would use up the ports of the machine.
type Conns = BTreeMap<SocketAddr, NfsClient>;

/// The reply of the node at `addr`. None: it cannot be reached.
fn ask(conns: &mut Conns, addr: SocketAddr, tag: &[u8], ops: Ops) -> Option<(u32, Vec<Reply>)> {
    if let Entry::Vacant(e) = conns.entry(addr) {
        let c = NfsClient::try_connect(&addr).ok()?;
        c.set_reply_timeout(LIMIT);
        e.insert(c);
    }
    let answer = conns.get_mut(&addr)?.try_call(tag, ops);
    if answer.is_none() {
        conns.remove(&addr);
    }
    answer
}

/// The node that serves `junction`, as a client finds it: it asks any node,
/// beginning with the `first`th, and follows a referral. `conns` has a
/// connection to it then. None: try again. An error: an answer that no client
/// may get.
fn locate(
    conns: &mut Conns,
    directory: &Directory,
    junction: &str,
    first: usize,
) -> Result<Option<SocketAddr>, String> {
    let known = directory.lock().unwrap().clone();
    let addrs: Vec<SocketAddr> = known.values().copied().collect();
    let look = || {
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.lookup(junction.as_bytes());
        ops
    };
    for i in 0..addrs.len() {
        let addr = addrs[(first + i) % addrs.len()];
        let mut ops = look();
        ops.getfh();
        match ask(conns, addr, b"find", ops) {
            None => continue,
            Some((nfs4::NFS4_OK, _)) => return Ok(Some(addr)),
            Some((nfs4::NFS4ERR_MOVED, _)) => {}
            Some((status, _)) if may_wait(status) => continue,
            Some((status, r)) => return Err(format!("LOOKUP of {junction}: {status} {r:?}")),
        }
        let mut ops = look();
        ops.getattr(&[nfs4::FATTR4_FS_LOCATIONS]);
        // It may have become the owner meanwhile, and say that it has none.
        let Some((nfs4::NFS4_OK, replies)) = ask(conns, addr, b"where", ops) else {
            continue;
        };
        let Reply::Attrs(attrs) = &replies[2] else {
            panic!("{replies:?}");
        };
        if !common::has_attr(attrs, nfs4::FATTR4_FS_LOCATIONS) {
            continue;
        }
        let server = locations(attrs).remove(0).0;
        let name = server.strip_prefix("addr-").expect("a name of ours");
        let Some(&owner) = known.get(name) else {
            continue;
        };
        let mut ops = Ops::new();
        ops.putrootfh();
        if ask(conns, owner, b"there", ops).is_some() {
            return Ok(Some(owner));
        }
    }
    Ok(None)
}
