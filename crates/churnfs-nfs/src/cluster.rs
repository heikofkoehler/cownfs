//! Cluster mode (plan phase 4): a node of a cluster on one bucket.
//!
//! Every node serves the namespace root (see [`crate::server::ClusterView`])
//! and owns at most one volume. A [`ClusterAgent`] runs the node's
//! rounds, one per interval of its lease:
//!
//! 1. Look for a newer junction table and publish it.
//! 2. Look for a newer table of nodes (`cluster/members`).
//! 3. Run the [`Controller`]'s part: every node does, only the controller
//!    (or a node replacing a dead one) writes `cluster/ctl/` and the table
//!    of nodes.
//! 4. Act on the newest assignment: take over the volume assigned to
//!    this node (waiting until it is free, as a standby does), or hand
//!    the owned volume to the node it was moved to. A takeover runs in a
//!    thread of its own, so the rounds go on while it waits. One that fails
//!    is tried again after a while, which grows.
//! 5. Give away what the process before had and nobody has opened, if its session
//!    goes on here ([`NodeLease::left`]), in another thread: that one never waits
//!    for a node. Two that wait for a volume of each other would wait for ever.
//!
//! A round makes no request for a volume this node does not own. Who
//! serves such a volume is looked up when a client asks
//! ([`Owners`]), and so is the address of the node that serves it.
//!
//! A node that hands its volume off or finds it fenced is done
//! ([`AgentEvent::Released`], [`AgentEvent::Fenced`]); the server
//! process exits and comes back as a fresh node, so no state of the
//! old volume outlives it.

use std::collections::{BTreeMap, HashMap};
use std::sync::{mpsc, Arc, Mutex, RwLockWriteGuard, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use churnfs_core::engine::Fs;
use churnfs_object::liveness::{read_session, AcceptLoss, Given};
use churnfs_object::local_log::{LogDir, LogNotify};
use churnfs_object::namespace::{
    Control, ControlLog, Controller, MembersTable, NamespaceLog, NsTable,
};
use churnfs_object::{
    Bucket, GcPolicy, LivenessPolicy, ManifestLog, NodeLease, ObjectVolume, VolumeId, VolumeKeys,
    VolumeRef,
};

use crate::server::{ClusterView, Owners, Shared};
use crate::slot::VolumeSlot;
use crate::state::{StateLogRecord, VolumeState, STATE_VERSION};

/// How a node is set up.
pub struct ClusterConfig {
    pub bucket: Arc<dyn Bucket>,
    /// The store handle for the lease of this node, with the limits of
    /// [`LivenessPolicy::limits`]. None: use `bucket`.
    pub liveness_bucket: Option<Arc<dyn Bucket>>,
    /// Key prefix of the cluster in the bucket.
    pub root: String,
    pub node: String,
    pub liveness: LivenessPolicy,
    /// GC policy for the volume this node takes over (None: default).
    pub gc: Option<GcPolicy>,
    /// Grace period after taking a volume over (RFC 7530 §8.4).
    pub grace: Duration,
    /// How clients reach another node, by node id (for `fs_locations`). Empty
    /// if that is not known now: never the bare node id then, which clients
    /// may not resolve either. May block. Never asked for this node: a
    /// machine's own name often leads to an address only it can reach.
    pub address_of: Arc<dyn Fn(&str) -> String + Send + Sync>,
}

/// What the agent reports to its host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentEvent {
    /// Took over `volume` (junction `name`).
    Acquired {
        volume: VolumeId,
        name: String,
        why: String,
    },
    /// Handed `volume` off to `to` (committed): stop serving and exit.
    Released { volume: VolumeId, to: String },
    /// Another node took `volume` over: stop serving and exit.
    Fenced { volume: VolumeId },
    /// The session of this node was ended by another process: stop serving
    /// and exit.
    Replaced,
    /// Something to log.
    Note(String),
}

struct Owned {
    volume: VolumeId,
    slot: Arc<VolumeSlot>,
    sink: Arc<ObjectVolume>,
}

const STATE_MAGIC: &[u8; 4] = b"CWST";

/// NFS state as a planned move stores it in the volume (docs/storage-layout.md).
pub fn encode_state(state: &VolumeState) -> Vec<u8> {
    let mut out = STATE_MAGIC.to_vec();
    out.extend([STATE_VERSION, state.grace_due as u8]);
    out.push(u8::try_from(state.generations.len()).expect("only the newest"));
    for generation in &state.generations {
        out.extend_from_slice(&generation.to_be_bytes());
    }
    out.extend_from_slice(&(state.records.len() as u32).to_be_bytes());
    for r in &state.records {
        let b = r.encode();
        out.extend_from_slice(&(b.len() as u32).to_be_bytes());
        out.extend_from_slice(&b);
    }
    out
}

/// The state that moves with `volume`. Files of another one are an error.
pub fn decode_state(raw: &[u8], volume: [u8; 16]) -> std::io::Result<VolumeState> {
    let bad = || {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "malformed handed-over state",
        )
    };
    let rest = raw.strip_prefix(STATE_MAGIC).ok_or_else(bad)?;
    let (&version, rest) = rest.split_first().ok_or_else(bad)?;
    if version != STATE_VERSION {
        // The first one had no number. A count of records came here, and its
        // first byte was 0.
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "open state of version {}, this build reads {STATE_VERSION}",
                version.max(1)
            ),
        ));
    }
    let (&flags, rest) = rest.split_first().ok_or_else(bad)?;
    if flags > 1 {
        return Err(bad());
    }
    let (&n, rest) = rest.split_first().ok_or_else(bad)?;
    let (generations, rest) = rest.split_at_checked(8 * n as usize).ok_or_else(bad)?;
    let generations = generations.chunks_exact(8);
    let generations = generations.map(|g| u64::from_be_bytes(g.try_into().unwrap()));
    let n = u32::from_be_bytes(rest.get(..4).ok_or_else(bad)?.try_into().unwrap());
    let mut rest = &rest[4..];
    let mut out = Vec::new();
    for _ in 0..n {
        let len = u32::from_be_bytes(rest.get(..4).ok_or_else(bad)?.try_into().unwrap()) as usize;
        let body = rest.get(4..4 + len).ok_or_else(bad)?;
        let (r, used) = StateLogRecord::decode(body).ok_or_else(bad)?;
        if used != len || r.file().is_some_and(|f| f.volume != volume) {
            return Err(bad());
        }
        out.push(r);
        rest = &rest[4 + len..];
    }
    if !rest.is_empty() {
        return Err(bad());
    }
    Ok(VolumeState {
        grace_due: flags == 1,
        generations: generations.collect(),
        records: out,
    })
}

/// A volume that could not be taken over.
struct Retry {
    /// Try again then.
    at: Instant,
    wait: Duration,
    /// The error, as it was reported.
    said: String,
}

/// Volumes of this session that nobody has open and that are not assigned to this
/// node. There is a thread only while one of them is due.
#[derive(Default)]
struct Giving {
    thread: Option<JoinHandle<()>>,
    /// The decision and the list ([`NodeLease::left_changes`]) that `todo` is from.
    seen: Option<(u64, u64)>,
    todo: BTreeMap<VolumeId, Give>,
}

struct Give {
    /// None: nobody wants it.
    to: Option<String>,
    /// None: there is nothing to do until the decision changes.
    at: Option<Instant>,
    wait: Duration,
    /// The last error, as it was reported.
    said: String,
}

/// The longest time between two tries to take a volume over.
const MAX_RETRY_WAIT: Duration = Duration::from_secs(60);

/// One node's agent. See the module docs.
pub struct ClusterAgent {
    /// For the thread of a takeover.
    me: Weak<ClusterAgent>,
    cfg: ClusterConfig,
    shared: Shared,
    view: Arc<ClusterView>,
    lease: Arc<NodeLease>,
    ns: Arc<NamespaceLog>,
    ctl: Arc<ControlLog>,
    /// When the logs were last trimmed (or this node started), and the
    /// thread that did it.
    trimmed: Mutex<(Instant, Option<JoinHandle<()>>)>,
    members: Arc<MembersTable>,
    controller: Mutex<Controller>,
    /// The volume the newest decision gives this node.
    wanted: Mutex<Option<VolumeId>>,
    /// The takeover under way, or ended and not looked at yet.
    acquiring: Mutex<Option<JoinHandle<std::io::Result<()>>>>,
    /// By volume: those that could not be taken over.
    retry: Mutex<HashMap<VolumeId, Retry>>,
    /// The newest decision.
    control: Mutex<Option<Arc<Control>>>,
    giving: Mutex<Giving>,
    owned: Mutex<Option<Owned>>,
    done: std::sync::atomic::AtomicBool,
    events: Arc<dyn Fn(AgentEvent) + Send + Sync>,
}

/// How long the round that starts a takeover waits for it. A volume that is
/// free at once is then served, and an error reported, in the same round.
const ACQUIRE_WAIT: Duration = Duration::from_secs(1);

/// How often the controller trims the namespace and control logs.
const TRIM_INTERVAL: Duration = Duration::from_secs(3600);

/// Trim both logs in a thread, so that a round never waits for it.
fn trim_logs(
    ns: Arc<NamespaceLog>,
    ctl: Arc<ControlLog>,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("trim-logs".into())
        .spawn(move || {
            for (name, r) in [("namespace", ns.trim()), ("control", ctl.trim())] {
                if let Err(e) = r {
                    eprintln!("trimming the {name} log failed: {e}");
                }
            }
        })
}

/// How this node finds out who serves a volume, and where.
fn owners(
    cfg: &ClusterConfig,
    members: &Arc<MembersTable>,
    events: &Arc<dyn Fn(AgentEvent) + Send + Sync>,
) -> Owners {
    let (bucket, root) = (Arc::clone(&cfg.bucket), cfg.root.clone());
    let this = cfg.node.clone();
    let events = Arc::clone(events);
    let note = move |m: String| events(AgentEvent::Note(m));
    let find_note = note.clone();
    let noted = Mutex::new(None::<Instant>);
    let find = move |vol: VolumeId, from: u64| {
        let found = VolumeKeys::new(&root, vol)
            .and_then(|keys| ManifestLog::in_bucket(Arc::clone(&bucket), &keys).head(from));
        if let Err(e) = &found {
            // Clients ask again and again.
            let mut noted = noted.lock().unwrap();
            if noted.is_none_or(|t| t.elapsed() >= Duration::from_secs(60)) {
                *noted = Some(Instant::now());
                find_note(format!("volume {vol}: cannot find out who serves it: {e}"));
            }
        }
        let Some(m) = found? else { return Ok(None) };
        if let Some(next) = m.successor {
            return Ok(Some((m.generation, next)));
        }
        // An owner whose session has ended does not serve the volume any more,
        // though the table may still have its node, or has it again. A client
        // that is sent to a node that is down waits there, also if the volume
        // comes back here. If the session cannot be read, the table decides.
        if m.session != 0 && m.owner != this {
            let ended = match read_session(&*bucket, &root, &m.owner, m.session) {
                Ok(found) => found.is_none_or(|(o, _)| o.is_some_and(|o| o.state.is_final())),
                Err(_) => false,
            };
            if ended {
                // In no table: nobody.
                return Ok(Some((m.generation, String::new())));
            }
        }
        Ok(Some((m.generation, m.owner)))
    };
    let (members, me) = (Arc::clone(members), cfg.node.clone());
    let session = move |node: &str| {
        // Never refer clients to ourselves: what is ours is in the slots, or
        // about to be.
        if node == me {
            return None;
        }
        Some(members.get()?.get(node)?.session)
    };
    let address_of = Arc::clone(&cfg.address_of);
    Owners::new(
        find,
        session,
        move |node| address_of(node),
        note,
        cfg.liveness.stale_after / 2,
        cfg.liveness.interval,
    )
}

/// A placeholder filesystem for a node that owns no volume yet:
/// [`Shared::new`] needs an `Fs`. [`ClusterAgent::new`] takes it out again,
/// so nothing reaches it.
pub fn placeholder_fs() -> Fs {
    let dev = Arc::new(churnfs_object::MemObjectDevice::new(1024));
    Fs::format_on(dev, 1024).expect("in-memory filesystem")
}

impl ClusterAgent {
    /// Start the node: beat, and attach the namespace view to `shared`
    /// (call before serving).
    pub fn new(
        cfg: ClusterConfig,
        shared: &mut Shared,
        events: impl Fn(AgentEvent) + Send + Sync + 'static,
    ) -> std::io::Result<Arc<Self>> {
        Self::accepting(cfg, AcceptLoss::default(), shared, events)
    }

    /// The same, with what the operator gives up.
    pub fn accepting(
        cfg: ClusterConfig,
        accept: AcceptLoss,
        shared: &mut Shared,
        events: impl Fn(AgentEvent) + Send + Sync + 'static,
    ) -> std::io::Result<Arc<Self>> {
        Self::start(cfg, None, accept, shared, Arc::new(events))
    }

    /// The same with the directory of the log of this node, or why there is none:
    /// see [`NodeLease::start_with_log`]. Volumes use the log of `shared`, which the
    /// caller gives the one of [`Self::lease`] before the first round.
    pub fn with_log(
        cfg: ClusterConfig,
        log: Result<LogDir, String>,
        notify: Arc<dyn LogNotify>,
        accept: AcceptLoss,
        shared: &mut Shared,
        events: impl Fn(AgentEvent) + Send + Sync + 'static,
    ) -> std::io::Result<Arc<Self>> {
        Self::start(cfg, Some((log, notify)), accept, shared, Arc::new(events))
    }

    fn start(
        cfg: ClusterConfig,
        log: Option<(Result<LogDir, String>, Arc<dyn LogNotify>)>,
        accept: AcceptLoss,
        shared: &mut Shared,
        events: Arc<dyn Fn(AgentEvent) + Send + Sync>,
    ) -> std::io::Result<Arc<Self>> {
        let ns = Arc::new(NamespaceLog::new(Arc::clone(&cfg.bucket), &cfg.root)?);
        // Before the session: no round helps if the table is of an earlier
        // version or damaged. After another error the rounds ask again.
        if let Err(e) = ns.table() {
            if e.kind() == std::io::ErrorKind::InvalidData {
                return Err(e);
            }
        }
        let ctl = Arc::new(ControlLog::new(Arc::clone(&cfg.bucket), &cfg.root)?);
        let (root, node, policy) = (&cfg.root, &cfg.node, cfg.liveness.clone());
        let beats = Arc::clone(cfg.liveness_bucket.as_ref().unwrap_or(&cfg.bucket));
        let lease = match log {
            None => NodeLease::start_without_log(beats, root, node, policy, None, accept)?,
            Some((log, notify)) => {
                let all = None;
                NodeLease::start_with_log(beats, root, node, policy, log, notify, all, accept)?
                    .lease
            }
        };
        lease.judge_records(Arc::clone(&cfg.bucket))?;
        let members = Arc::new(MembersTable::new(Arc::clone(&cfg.bucket), &cfg.root)?);
        let view = Arc::new(ClusterView::with_owners(
            crate::server::ns_uuid_for(&cfg.root),
            owners(&cfg, &members, &events),
        ));
        let controller = Controller::new(
            Arc::clone(&cfg.bucket),
            &cfg.root,
            (&cfg.node, lease.session()),
            cfg.liveness.clone(),
        );
        shared.cluster = Some(Arc::clone(&view));
        shared.lease = Some(Arc::downgrade(&lease));
        // The placeholder. From now on the node serves what it acquires.
        for slot in shared.slots.all() {
            shared.slots.remove(&slot.uuid());
        }
        let me = Arc::new_cyclic(|me| Self {
            me: Weak::clone(me),
            cfg,
            shared: shared.clone(),
            view,
            lease,
            ns,
            ctl,
            trimmed: Mutex::new((Instant::now(), None)),
            members,
            controller: Mutex::new(controller),
            wanted: Mutex::new(None),
            acquiring: Mutex::new(None),
            retry: Mutex::default(),
            control: Mutex::default(),
            giving: Mutex::default(),
            owned: Mutex::new(None),
            done: std::sync::atomic::AtomicBool::new(false),
            events,
        });
        let weak = Arc::downgrade(&me);
        shared.admin_move = Some(Arc::new(move |vol: &str, to: &str| {
            let me = weak.upgrade().ok_or("node is shutting down")?;
            me.request_move(vol, to)
        }));
        let weak = Arc::downgrade(&me);
        shared.on_stop = Some(Arc::new(move || {
            if let Some(me) = weak.upgrade() {
                me.stop();
            }
        }));
        Ok(me)
    }

    pub fn node(&self) -> &str {
        &self.cfg.node
    }

    pub fn lease(&self) -> &Arc<NodeLease> {
        &self.lease
    }

    /// The volume this node owns now.
    pub fn owned_volume(&self) -> Option<VolumeId> {
        self.owned.lock().unwrap().as_ref().map(|o| o.volume)
    }

    /// No more rounds, and no new volume: the server stops. The lease goes on
    /// until the last commit is made.
    pub fn stop(&self) {
        self.done.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// True once the node released or lost its volume, or stops.
    pub fn is_done(&self) -> bool {
        self.done.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// An operator's planned move: assign `vol`, a junction or a uuid, to `to`.
    /// The owner hands it off on its next round; `to` takes it without waiting.
    pub fn request_move(&self, vol: &str, to: &str) -> Result<String, String> {
        let meant = VolumeRef::parse(vol).map_err(|e| e.to_string())?;
        let table = self.ns.table().map_err(|e| e.to_string())?;
        let found = match &meant {
            VolumeRef::Id(id) => table.by_uuid(*id),
            VolumeRef::Name(name) => table.by_name(name.as_bytes()),
        };
        let Some(j) = found else {
            return Err(format!("no volume {vol} in the namespace"));
        };
        let c = self.ctl.reassign(j.uuid, to).map_err(|e| e.to_string())?;
        Ok(format!(
            "{vol} assigned to {to} (control generation {})",
            c.generation
        ))
    }

    /// Run rounds in a thread until the node is done.
    pub fn spawn(self: &Arc<Self>) -> std::thread::JoinHandle<()> {
        let me = Arc::clone(self);
        std::thread::spawn(move || {
            while !me.is_done() {
                if let Err(e) = me.round() {
                    (me.events)(AgentEvent::Note(format!("cluster round failed: {e}")));
                }
                std::thread::sleep(me.cfg.liveness.interval);
            }
        })
    }

    /// One round. See the module docs.
    pub fn round(&self) -> std::io::Result<()> {
        if self.is_done() {
            return Ok(());
        }
        self.shared.state.end_grace_periods();
        if let Some(o) = self.owned.lock().unwrap().as_ref() {
            // The last commit of a move, retried in the background after
            // an unknown outcome, went through.
            if o.sink.handed_off() {
                self.released(o.volume, &o.slot, &o.sink);
                return Ok(());
            }
        }
        // Before `is_fenced`, which it implies.
        if self.lease.is_replaced() {
            if let Some(o) = self.owned.lock().unwrap().as_ref() {
                self.close(&o.slot);
            }
            self.done.store(true, std::sync::atomic::Ordering::SeqCst);
            (self.events)(AgentEvent::Replaced);
            return Ok(());
        }
        if let Some(o) = self.owned.lock().unwrap().as_ref() {
            if o.sink.is_fenced() {
                let volume = o.volume;
                self.finish(&o.slot, AgentEvent::Fenced { volume });
                return Ok(());
            }
        }
        let note = |m: String| (self.events)(AgentEvent::Note(m));
        // Before the namespace, see `Controller::round`; but a failure here
        // must not keep new junctions from being published.
        let head = self.ctl.head();
        let table = self.ns.table()?;
        self.view.set_table(Arc::clone(&table));
        if let Err(e) = self.members.refresh() {
            // The last table still serves.
            note(format!("reading the table of nodes failed: {e}"));
        }
        let control = self.controller.lock().unwrap().round(
            &self.ctl,
            &self.members,
            head?,
            &table,
            &mut |m| note(m),
        )?;
        // Before acting, which may fail every round.
        self.trim_if_due(control.as_ref());
        self.lease.set_names(Arc::clone(&table));
        let control = control.map(Arc::new);
        let control = {
            let mut newest = self.control.lock().unwrap();
            let gen = |c: &Option<Arc<Control>>| c.as_ref().map(|c| c.generation);
            if gen(&newest) != gen(&control) {
                // Records of a volume that another node has now are of no use.
                self.lease.judge_records_soon();
            }
            *newest = control;
            newest.clone()
        };
        if let Some(control) = &control {
            let is_ours = |vol: &VolumeId| control.assignments.get(vol) == Some(&self.cfg.node);
            self.lease.forget_refused(is_ours);
            self.give_away(control)?;
        }
        self.act(&table, control.as_deref())
    }

    /// See [`Giving`].
    fn give_away(&self, control: &Control) -> std::io::Result<()> {
        let mut giving = self.giving.lock().unwrap();
        if giving.thread.as_ref().is_some_and(|t| !t.is_finished()) {
            return Ok(());
        }
        giving.thread = None;
        let now = Instant::now();
        let seen = (control.generation, self.lease.left_changes());
        if giving.seen != Some(seen) {
            let mut before = std::mem::take(&mut giving.todo);
            for vol in self.lease.left() {
                let to = control.assignments.get(&vol).cloned();
                if to.as_ref() == Some(&self.cfg.node) {
                    continue;
                }
                let give = before.remove(&vol).filter(|g| g.to == to);
                let give = give.unwrap_or(Give {
                    to,
                    at: Some(now),
                    wait: self.cfg.liveness.interval,
                    said: String::new(),
                });
                giving.todo.insert(vol, give);
            }
            giving.seen = Some(seen);
        }
        let is_due = |g: &Give| g.at.is_some_and(|at| at <= now);
        let Some(me) = self.me.upgrade() else {
            return Ok(());
        };
        if giving.todo.values().any(is_due) {
            let thread = std::thread::Builder::new().name("hand-off".into());
            giving.thread = Some(thread.spawn(move || while me.give_next() {})?);
        }
        Ok(())
    }

    /// Give away the next volume that is due. False: there is none.
    fn give_next(&self) -> bool {
        let next = {
            let giving = self.giving.lock().unwrap();
            let now = Instant::now();
            let mut todo = giving.todo.iter();
            let due = todo.find(|(_, g)| g.at.is_some_and(|at| at <= now));
            due.map(|(vol, g)| (*vol, g.to.clone()))
        };
        let Some((vol, to)) = next.filter(|_| !self.is_done()) else {
            return false;
        };
        let still = || {
            let control = self.control.lock().unwrap();
            let assigned = control.as_ref().map(|c| c.assignments.get(&vol));
            assigned == Some(to.as_ref())
        };
        let given = (self.lease).give_left(&self.cfg.bucket, vol, to.as_deref(), &still);
        let note = |m: String| (self.events)(AgentEvent::Note(m));
        let mut giving = self.giving.lock().unwrap();
        let Some(give) = giving.todo.get_mut(&vol) else {
            return true;
        };
        match given {
            Ok(Given::Away) => {
                let to = to.unwrap_or_default();
                note(format!(
                    "volume {vol}: given to {to}, and was not opened here"
                ));
                giving.todo.remove(&vol);
            }
            Ok(Given::NotOurs | Given::NoMore) => _ = giving.todo.remove(&vol),
            Ok(Given::Stays) => give.at = None,
            Ok(Given::NotYet) => give.at = Some(Instant::now() + self.cfg.liveness.interval),
            Err(e) => {
                let said = e.to_string();
                give.at = Some(Instant::now() + give.wait);
                give.wait = (give.wait * 2).min(MAX_RETRY_WAIT);
                if give.said != said {
                    note(format!("volume {vol}: cannot be given away: {said}"));
                    give.said = said;
                }
            }
        }
        true
    }

    /// If this node is the controller, trim the logs about once an hour.
    /// Any node could; one is enough.
    fn trim_if_due(&self, control: Option<&Control>) {
        if control.is_none_or(|c| c.controller != self.cfg.node) {
            return;
        }
        let mut trimmed = self.trimmed.lock().unwrap();
        let (at, running) = &mut *trimmed;
        if at.elapsed() < TRIM_INTERVAL || running.as_ref().is_some_and(|t| !t.is_finished()) {
            return;
        }
        *at = Instant::now();
        match trim_logs(Arc::clone(&self.ns), Arc::clone(&self.ctl)) {
            Ok(t) => *running = Some(t),
            Err(e) => eprintln!("trimming the cluster logs failed: {e}"),
        }
    }

    fn act(&self, table: &NsTable, control: Option<&Control>) -> std::io::Result<()> {
        let assigned = control.and_then(|c| c.volume_of(&self.cfg.node));
        // A takeover of another volume gives up when it sees this.
        *self.wanted.lock().unwrap() = assigned;
        let is_ours = |vol: &VolumeId| {
            let node = control.and_then(|c| c.assignments.get(vol));
            node == Some(&self.cfg.node)
        };
        self.retry.lock().unwrap().retain(|vol, _| is_ours(vol));
        let ended = self.collect_acquired();
        // Asked after that: a takeover that has ended is in here.
        let owned = self.owned_volume();
        match (owned, assigned) {
            (Some(have), want) if want != Some(have) => {
                // Moved away: hand off to the node it is assigned to now. But
                // only if an operator wants that. Otherwise the controller did
                // not know yet that this node has the volume, and will
                // correct it.
                let control = control.filter(|c| c.moving.contains(&have));
                let to = control.and_then(|c| c.assignments.get(&have).cloned());
                if let Some(to) = to {
                    self.hand_off(have, &to);
                }
                Ok(())
            }
            (None, Some(want)) => {
                if !ended? {
                    return Ok(());
                }
                let Some(j) = table.by_uuid(want) else {
                    return Ok(());
                };
                let retry = self.retry.lock().unwrap();
                if retry.get(&want).is_some_and(|r| Instant::now() < r.at) {
                    return Ok(());
                }
                drop(retry);
                self.start_acquire(want, j.name.clone())
            }
            _ => ended.map(drop),
        }
    }

    /// `Ok(false)`: a takeover is under way. Otherwise there is none now, and
    /// an error is that of the one that ended.
    fn collect_acquired(&self) -> std::io::Result<bool> {
        let mut acquiring = self.acquiring.lock().unwrap();
        if acquiring.as_ref().is_some_and(|t| !t.is_finished()) {
            return Ok(false);
        }
        match acquiring.take().map(JoinHandle::join) {
            None => Ok(true),
            Some(Ok(result)) => result.map(|()| true),
            Some(Err(_)) => Err(std::io::Error::other("the takeover panicked")),
        }
    }

    /// Take `vol` over in a thread: its owner may have to be waited for, and
    /// meanwhile the rounds go on, above all if this node is the controller.
    fn start_acquire(&self, vol: VolumeId, name: String) -> std::io::Result<()> {
        let Some(me) = self.me.upgrade() else {
            return Ok(());
        };
        let (ended, wait) = mpsc::channel::<()>();
        let thread = std::thread::Builder::new()
            .name("acquire".into())
            .spawn(move || {
                // Dropped at the end, also by a panic.
                let _ended = ended;
                let result = me.acquire(vol, &name);
                me.acquire_ended(vol, result)
            })?;
        *self.acquiring.lock().unwrap() = Some(thread);
        match wait.recv_timeout(ACQUIRE_WAIT) {
            Err(mpsc::RecvTimeoutError::Timeout) => Ok(()),
            _ => self.finish_acquire(),
        }
    }

    /// After a failure, say when to try again. Returns the error only if it is
    /// another one than the last time.
    fn acquire_ended(&self, vol: VolumeId, result: std::io::Result<()>) -> std::io::Result<()> {
        let mut retry = self.retry.lock().unwrap();
        let before = retry.remove(&vol);
        let Err(e) = result else {
            return Ok(());
        };
        let wait = match &before {
            Some(r) => r.wait * 2,
            None => self.cfg.liveness.interval,
        };
        let wait = wait.min(MAX_RETRY_WAIT);
        let next = Retry {
            at: Instant::now() + wait,
            wait,
            said: e.to_string(),
        };
        let is_new = before.is_none_or(|r| r.said != next.said);
        retry.insert(vol, next);
        if is_new {
            Err(e)
        } else {
            Ok(())
        }
    }

    /// The takeover has ended: its result.
    fn finish_acquire(&self) -> std::io::Result<()> {
        // `_ended` goes a moment before the thread does.
        while !self.collect_acquired()? {
            std::thread::yield_now();
        }
        Ok(())
    }

    /// Should a takeover of `vol` that still waits be given up?
    fn is_unwanted(&self, vol: VolumeId) -> bool {
        *self.wanted.lock().unwrap() != Some(vol) || self.is_done() || self.lease.is_stopped()
    }

    fn acquire(&self, vol: VolumeId, name: &str) -> std::io::Result<()> {
        let got = churnfs_object::acquire_volume_unless(
            &self.cfg.bucket,
            &self.cfg.root,
            vol,
            &self.lease,
            |m| (self.events)(AgentEvent::Note(m.to_string())),
            || self.is_unwanted(vol),
        )
        .map_err(|e| std::io::Error::other(format!("take over {vol} at /{name}: {e}")))?;
        let Some((fs, sink, why)) = got else {
            (self.events)(AgentEvent::Note(format!(
                "volume {vol}: no longer waiting for it"
            )));
            return Ok(());
        };
        if let Some(p) = &self.cfg.gc {
            sink.set_gc_policy(p.clone());
        }
        if sink.needs_old_records() {
            (self.events)(AgentEvent::Note(format!(
                "volume {vol}: replayed {} changes from the log of this node",
                sink.replayed()
            )));
        }
        sink.start_gc_thread();
        // Of an earlier time here, before another node had the volume.
        self.forget_state(vol.0);
        // A planned move hands its NFS state over: clients keep their
        // opens and locks, and nobody needs a grace period to reclaim.
        let mut handed_over = None;
        if why == churnfs_object::liveness::Free::Successor {
            match self.take_state(vol, sink.last_manifest().generation - 1) {
                Ok(n) => handed_over = n,
                Err(e) => (self.events)(AgentEvent::Note(format!(
                    "volume {vol}: handed-over state unusable ({e}); clients reclaim"
                ))),
            }
        }
        let slot = self.shared.make_slot(fs, Some(Arc::clone(&sink)));
        // Changes that clients had been told of may be gone, and since then no
        // grace period is complete. Then somebody may still not know that it
        // lost its locks.
        let loss = sink.loss().is_some_and(|l| l.open);
        let needs_grace = loss || handed_over.is_none_or(|(_, grace_due)| grace_due);
        if needs_grace {
            self.shared.begin_grace_of(&sink, self.cfg.grace, loss);
        }
        if let Some((n, _)) = handed_over {
            let grace = match needs_grace && !self.cfg.grace.is_zero() {
                true => "a grace period, because the last one was not over",
                false => "no grace period",
            };
            (self.events)(AgentEvent::Note(format!(
                "volume {vol}: took over {n} state records, {grace}"
            )));
        }
        // Only now can a request reach the volume: the grace period is on.
        if let Err(slot) = self.shared.slots.insert(Arc::clone(&slot)) {
            slot.close_gate();
            self.forget_state(vol.0);
            if self.is_done() {
                // The volume belongs to this session, which will say that it
                // has stopped. So others need not wait.
                (self.events)(AgentEvent::Note(format!(
                    "volume {vol} not served: this node stops"
                )));
                return Ok(());
            }
            return Err(std::io::Error::other(format!(
                "volume {vol} not served: this node still serves another one"
            )));
        }
        *self.owned.lock().unwrap() = Some(Owned {
            volume: vol,
            slot,
            sink,
        });
        (self.events)(AgentEvent::Acquired {
            volume: vol,
            name: name.to_string(),
            why: why.reason().to_string(),
        });
        Ok(())
    }

    /// Import the state a planned move stored under generation `gen`: how many
    /// records, and whether a grace period was not over. `None` if there is none.
    fn take_state(&self, vol: VolumeId, gen: u64) -> std::io::Result<Option<(usize, bool)>> {
        let key = VolumeKeys::new(&self.cfg.root, vol)?.handoff_state(gen);
        let Some(raw) = self.cfg.bucket.get(&key)? else {
            return Ok(None);
        };
        let state = decode_state(&raw, vol.0)?;
        let n = self.shared.state.import_volume(&vol.0, &state);
        let _ = self.cfg.bucket.delete(&key);
        Ok(Some((n, state.grace_due)))
    }

    /// The opens, locks and layouts of a volume that is not served here.
    fn forget_state(&self, volume: [u8; 16]) {
        self.shared.state.drop_volume(&volume);
        self.shared.layouts.lock().unwrap().drop_volume(&volume);
    }

    fn hand_off(&self, vol: VolumeId, to: &str) {
        let (slot, sink) = match self.owned.lock().unwrap().as_ref() {
            Some(o) => (Arc::clone(&o.slot), Arc::clone(&o.sink)),
            None => return,
        };
        let (state, volume) = (&self.shared.state, slot.uuid());
        let mut fs = slot.fs.write().unwrap();
        // One that is over by now is not repeated, and a loss that it ends is
        // in the last commit.
        state.end_grace_periods();
        // Commit first: a commit left by a failed upload must not be the
        // one that names the successor, because nothing can follow it.
        // Under the write lock nothing new can be staged before the last
        // commit below.
        let committed = fs.commit();
        if sink.handed_off() {
            // It was the last commit of an earlier try, whose outcome was
            // unknown. Nothing can follow it, so `committed` may be an error.
            drop(fs);
            self.released(vol, &slot, &sink);
            return;
        }
        if let Err(e) = committed {
            (self.events)(AgentEvent::Note(format!(
                "hand off {vol} to {to}: commit failed: {e:?}"
            )));
            return;
        }
        // Stop serving the volume (clients get NFS4ERR_DELAY until they
        // follow it), so the state written below is final.
        slot.close_gate();
        // All OPENs so far are in the commit above, and those that had failed
        // before it are taken back after this.
        slot.wait_settled();
        // Nor does the grace period end any more: the clients cannot reclaim.
        let grace_due = state.freeze_grace(&volume);
        let gen = sink.last_manifest().generation + 1;
        let blob = encode_state(&state.export_volume(&volume, grace_due));
        let key = VolumeKeys::new(&self.cfg.root, vol).map(|k| k.handoff_state(gen));
        let put = |key: &String| self.cfg.bucket.put(key, blob).map_err(|e| e.to_string());
        let stored = key.as_ref().map_err(|e| e.to_string()).and_then(put);
        if let Err(e) = stored {
            // Not fatal: the successor runs a grace period instead.
            (self.events)(AgentEvent::Note(format!(
                "hand off {vol} to {to}: state not stored ({e}); clients will reclaim"
            )));
        }
        // No manifest names a successor for `gen` now, and none will.
        let serve_again = |fs: RwLockWriteGuard<Fs>| {
            // The next try needs another generation: if it cannot store the
            // state then, its successor must not find this one. Deleting it is
            // not enough, since that can fail and the PUT can arrive late.
            fs.mark_txg_dirty();
            state.thaw_grace(&volume);
            slot.open_gate();
            drop(fs);
            if let Ok(key) = &key {
                let _ = self.cfg.bucket.delete(key);
            }
        };
        if let Err(e) = sink.begin_handoff(to) {
            serve_again(fs);
            (self.events)(AgentEvent::Note(format!("hand off {vol} to {to}: {e}")));
            return;
        }
        if let Err(e) = fs.commit() {
            let outcome = if sink.cancel_handoff() {
                serve_again(fs);
                ""
            } else {
                // The slot stays, so its sync thread retries the commit.
                "; the move may already be visible: not serving, retrying"
            };
            (self.events)(AgentEvent::Note(format!(
                "hand off {vol} to {to}: commit failed: {e:?}{outcome}"
            )));
            return;
        }
        drop(fs);
        self.released(vol, &slot, &sink);
    }

    /// The manifest naming the successor is committed: done.
    fn released(&self, vol: VolumeId, slot: &VolumeSlot, sink: &ObjectVolume) {
        let ev = AgentEvent::Released {
            volume: vol,
            to: sink.last_manifest().successor.unwrap_or_default(),
        };
        self.finish(slot, ev);
    }

    /// Stop serving `slot` for good. The gate first: a request that still
    /// holds the slot gets NFS4ERR_DELAY at its next operation.
    fn close(&self, slot: &VolumeSlot) {
        slot.close_gate();
        self.shared.slots.remove(&slot.uuid());
        self.forget_state(slot.uuid());
    }

    fn finish(&self, slot: &VolumeSlot, ev: AgentEvent) {
        self.close(slot);
        self.done.store(true, std::sync::atomic::Ordering::SeqCst);
        (self.events)(ev);
    }
}

#[cfg(test)]
mod moves;

#[cfg(test)]
mod tests {
    use super::*;
    use churnfs_object::keys::test_id;

    const VOL: [u8; 16] = [9; 16];

    fn blob(volume: [u8; 16]) -> Vec<u8> {
        let stateid = crate::nfs4::StateId {
            seqid: 0,
            other: [1; 12],
        };
        encode_state(&VolumeState {
            grace_due: true,
            generations: vec![7, 8],
            records: vec![
                StateLogRecord::ClientConfirmed {
                    clientid: 1,
                    verifier: [3; 8],
                    name: b"n".to_vec(),
                },
                StateLogRecord::Open {
                    clientid: 1,
                    owner: vec![1],
                    file: crate::slot::FileKey::live(volume, 5),
                    modes: crate::state::Modes::of(1, 0),
                    stateid,
                    seqid: 1,
                    answer: None,
                },
            ],
        })
    }

    #[test]
    fn state_blob_roundtrip() {
        let raw = blob(VOL);
        let back = decode_state(&raw, VOL).unwrap();
        assert!(back.grace_due && back.generations == [7, 8] && back.records.len() == 2);
        assert_eq!(encode_state(&back), raw);
        let empty = encode_state(&VolumeState::default());
        assert_eq!(empty, b"CWST\x07\0\0\0\0\0\0");
        let back = decode_state(&empty, VOL).unwrap();
        assert!(!back.grace_due && back.generations.is_empty() && back.records.is_empty());
    }

    /// The next owner then runs a grace period, as without any state.
    #[test]
    fn state_that_this_build_does_not_read_is_refused() {
        let error = |raw: &[u8]| decode_state(raw, VOL).unwrap_err().to_string();
        let old = b"CWST\0\0\0\x01\0\0\0\x09\x02\0\0\0\0\0\0\0\x07";
        let text = "open state of version 1, this build reads 7";
        assert_eq!(error(old), text);
        assert_eq!(error(b"CWST\0\0\0\0"), text);
        assert!(error(b"CWST\x06\0\0\0\0").contains("version 6"));
        let raw = blob(VOL);
        for len in 0..raw.len() {
            assert!(error(&raw[..len]).contains("malformed"), "{len} bytes");
        }
        let with = |at: usize, byte| {
            let mut raw = raw.clone();
            raw[at] = byte;
            error(&raw)
        };
        for (at, byte) in [(0, b'D'), (5, 2), (5, 3), (6, 1), (6, 0xff), (23, 0xff)] {
            assert!(with(at, byte).contains("malformed"), "{byte} at {at}");
        }
        let longer = [&raw[..], b"\0"].concat();
        assert!(error(&longer).contains("malformed"));
        assert!(error(&blob([8; 16])).contains("malformed"));
    }

    /// The table has room for one volume. Another one that finds it full is
    /// not served, and nobody panics.
    #[test]
    fn a_second_volume_is_not_served() {
        let bucket: Arc<dyn Bucket> = Arc::new(churnfs_object::MemObjectStore::new());
        let (fs, _sink) =
            churnfs_object::create_volume(Arc::clone(&bucket), "c", test_id("va"), "mkfs", 4096)
                .unwrap();
        let uuid = fs.uuid();
        drop(fs);
        let ns = NamespaceLog::new(Arc::clone(&bucket), "c").unwrap();
        ns.add(&bucket, "c", "a", test_id("va")).unwrap();
        let cfg = ClusterConfig {
            bucket,
            liveness_bucket: None,
            root: "c".into(),
            node: "n1".into(),
            liveness: LivenessPolicy::default(),
            gc: None,
            grace: Duration::ZERO,
            address_of: Arc::new(|n: &str| n.to_string()),
        };
        let mut shared = Shared::new(placeholder_fs());
        let agent = ClusterAgent::new(cfg, &mut shared, |_| {}).unwrap();
        let first = shared.make_slot(placeholder_fs(), None);
        assert!(shared.slots.insert(Arc::clone(&first)).is_ok());
        let e = agent.round().unwrap_err().to_string();
        assert!(
            e.contains(&format!("volume {} not served", VolumeId(uuid))),
            "{e}"
        );
        assert!(agent.owned_volume().is_none() && shared.slots.get(&uuid).is_none());
        // Once there is room, the next round serves it.
        shared.slots.remove(&first.uuid());
        agent.retry.lock().unwrap().clear();
        agent.round().unwrap();
        assert_eq!(agent.owned_volume(), Some(VolumeId(uuid)));
        let slot = shared.slot();
        assert!(slot.uuid() == uuid && slot.serving());
        // `finish` shuts the gate itself, for whoever still holds the slot,
        // even while the object volume would let requests through.
        let volume = VolumeId(uuid);
        agent.finish(&slot, AgentEvent::Fenced { volume });
        assert!(slot.volume().is_some_and(|v| v.serving()) && !slot.serving());
        assert!(shared.slots.all().is_empty());
        let _ = agent.lease().stop();
    }

    /// A table of an earlier version ends the start, before the node has a
    /// session. A store that does not answer does not.
    #[test]
    fn a_node_does_not_join_an_old_cluster() {
        let store = Arc::new(churnfs_object::MemObjectStore::new());
        let table = "c/cluster/ns/00000000000000000001";
        store.put(table, b"cowns1 1\n".to_vec()).unwrap();
        let net = Arc::new(churnfs_object::FaultBucket::new(store.clone()));
        let start = || {
            let cfg = ClusterConfig {
                bucket: net.clone(),
                liveness_bucket: Some(store.clone()),
                root: "c".into(),
                node: "n1".into(),
                liveness: LivenessPolicy::default(),
                gc: None,
                grace: Duration::ZERO,
                address_of: Arc::new(|n: &str| n.to_string()),
            };
            ClusterAgent::new(cfg, &mut Shared::new(placeholder_fs()), |_| {})
        };
        let e = start().err().expect("an old table").to_string();
        assert!(e.contains("earlier version of ChurnFS"), "{e}");
        assert_eq!(store.object_keys(), [table]);
        net.set_down(true);
        let agent = start().unwrap();
        assert!(agent.round().is_err());
        let _ = agent.lease().stop();
    }

    /// The manifest under the key of a volume is that of another one. Nothing is
    /// written there, however often the node tries, and the error is logged
    /// once.
    #[test]
    fn a_manifest_of_another_volume_is_left_alone() {
        let bucket: Arc<dyn Bucket> = Arc::new(churnfs_object::MemObjectStore::new());
        for v in ["va", "vc"] {
            let made =
                churnfs_object::create_volume(Arc::clone(&bucket), "c", test_id(v), "mkfs", 4096);
            drop(made.unwrap());
        }
        let ns = NamespaceLog::new(Arc::clone(&bucket), "c").unwrap();
        ns.add(&bucket, "c", "a", test_id("va")).unwrap();
        let newest = |v| {
            let dir = VolumeKeys::new("c", test_id(v)).unwrap().manifest_dir();
            bucket.list_after(&dir, None).unwrap().pop().unwrap()
        };
        let other = bucket.get(&newest("vc")).unwrap().unwrap();
        bucket.put(&newest("va"), other).unwrap();
        let dir = "c/vol";
        let keys = || bucket.list_after(dir, None).unwrap();
        let before = keys();
        assert!(!before.is_empty());
        let cfg = ClusterConfig {
            bucket: Arc::clone(&bucket),
            liveness_bucket: None,
            root: "c".into(),
            node: "n1".into(),
            liveness: LivenessPolicy::default(),
            gc: None,
            grace: Duration::ZERO,
            address_of: Arc::new(|n: &str| n.to_string()),
        };
        let mut shared = Shared::new(placeholder_fs());
        let agent = ClusterAgent::new(cfg, &mut shared, |_| {}).unwrap();
        // The controller would not place it: it cannot read the manifest either.
        let placed = Control {
            generation: 1,
            controller: "n1".into(),
            assignments: [(test_id("va"), "n1".to_string())].into(),
            ..Control::default()
        };
        assert!(agent.ctl.append(&placed).unwrap());
        let mut errors = Vec::new();
        for _ in 0..20 {
            errors.extend(agent.round().err().map(|e| e.to_string()));
            // The time to wait is over.
            for r in agent.retry.lock().unwrap().values_mut() {
                r.at = Instant::now();
            }
        }
        assert_eq!(keys(), before);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].contains(&format!("is of volume {}", test_id("vc"))));
        assert!(agent.owned_volume().is_none());
        // It was tried in every round all the same.
        let wait = agent.retry.lock().unwrap()[&test_id("va")].wait;
        assert_eq!(wait, MAX_RETRY_WAIT);
        // And not in the next one.
        agent.round().unwrap();
        let at = agent.retry.lock().unwrap()[&test_id("va")].at;
        agent.round().unwrap();
        assert_eq!(agent.retry.lock().unwrap()[&test_id("va")].at, at);
        // With several volumes (4.13) each has a pause of its own.
        let other = Retry {
            at,
            wait: MAX_RETRY_WAIT,
            said: String::new(),
        };
        agent.retry.lock().unwrap().insert(test_id("vb"), other);
        let mut both = agent.ctl.head().unwrap().unwrap();
        both.assignments.insert(test_id("vb"), "n1".into());
        agent.act(&agent.ns.table().unwrap(), Some(&both)).unwrap();
        assert_eq!(agent.retry.lock().unwrap().len(), 2);
        // It is given to another node and back: that is a new start.
        agent.ctl.reassign(test_id("va"), "n2").unwrap();
        let head = agent.ctl.head().unwrap();
        agent.act(&NsTable::default(), head.as_ref()).unwrap();
        assert!(agent.retry.lock().unwrap().is_empty());
        let _ = agent.lease().stop();
    }

    #[test]
    fn tries_to_take_a_volume_become_rare() {
        let bucket: Arc<dyn Bucket> = Arc::new(churnfs_object::MemObjectStore::new());
        let cfg = ClusterConfig {
            bucket,
            liveness_bucket: None,
            root: "c".into(),
            node: "n1".into(),
            liveness: LivenessPolicy {
                interval: Duration::from_secs(1),
                ..LivenessPolicy::default()
            },
            gc: None,
            grace: Duration::ZERO,
            address_of: Arc::new(|n: &str| n.to_string()),
        };
        let mut shared = Shared::new(placeholder_fs());
        let agent = ClusterAgent::new(cfg, &mut shared, |_| {}).unwrap();
        let fails = |what: &str| {
            let e = Err(std::io::Error::other(what.to_string()));
            let said = agent.acquire_ended(test_id("va"), e).is_err();
            let wait = agent.retry.lock().unwrap()[&test_id("va")].wait;
            (said, wait.as_secs())
        };
        let waits: Vec<_> = (0..8).map(|_| fails("a")).collect();
        let want = [1, 2, 4, 8, 16, 32, 60, 60].map(|s| (s == 1, s));
        assert_eq!(waits, want);
        // Another error is said once.
        assert_eq!([fails("b"), fails("b")], [(true, 60), (false, 60)]);
        agent.acquire_ended(test_id("va"), Ok(())).unwrap();
        assert_eq!(fails("b"), (true, 1));
        let _ = agent.lease().stop();
    }

    /// The controller trims once an hour, other nodes never.
    #[test]
    fn only_the_controller_trims_and_rarely() {
        let bucket: Arc<dyn Bucket> = Arc::new(churnfs_object::MemObjectStore::new());
        let cfg = ClusterConfig {
            bucket: Arc::clone(&bucket),
            liveness_bucket: None,
            root: "c".into(),
            node: "n1".into(),
            liveness: LivenessPolicy::default(),
            gc: None,
            grace: Duration::ZERO,
            address_of: Arc::new(|n: &str| n.to_string()),
        };
        let mut shared = Shared::new(placeholder_fs());
        let agent = ClusterAgent::new(cfg, &mut shared, |_| {}).unwrap();
        let by = |n: &str| Control {
            controller: n.into(),
            ..Control::default()
        };
        let started = || agent.trimmed.lock().unwrap().1.is_some();
        agent.trim_if_due(Some(&by("n1")));
        assert!(!started(), "not in the first hour");
        let long_ago = Instant::now().checked_sub(TRIM_INTERVAL).unwrap();
        agent.trimmed.lock().unwrap().0 = long_ago;
        agent.trim_if_due(None);
        agent.trim_if_due(Some(&by("n2")));
        assert!(!started(), "not the controller");
        agent.trim_if_due(Some(&by("n1")));
        assert!(started());
        assert!(agent.trimmed.lock().unwrap().0 > long_ago);
        let _ = agent.lease().stop();
    }

    #[test]
    fn trim_logs_trims_both() {
        use churnfs_object::caslog::Retention;
        let bucket: Arc<dyn Bucket> = Arc::new(churnfs_object::MemObjectStore::new());
        let keep = Retention {
            entries: 2,
            age: Duration::ZERO,
        };
        let ns = Arc::new(NamespaceLog::with_retention(Arc::clone(&bucket), "c", keep).unwrap());
        let ctl = Arc::new(ControlLog::with_retention(Arc::clone(&bucket), "c", keep).unwrap());
        for generation in 1..=5 {
            ns.update(|_| Ok(())).unwrap();
            let c = Control {
                generation,
                controller: "n".into(),
                ..Control::default()
            };
            assert!(ctl.append(&c).unwrap());
        }
        trim_logs(Arc::clone(&ns), Arc::clone(&ctl))
            .unwrap()
            .join()
            .unwrap();
        for dir in ["c/cluster/ns", "c/cluster/ctl"] {
            assert_eq!(bucket.list_after(dir, None).unwrap().len(), 3, "{dir}");
        }
        assert_eq!(ns.head().unwrap().generation, 5);
        assert_eq!(ctl.head().unwrap().unwrap().generation, 5);
    }
}
