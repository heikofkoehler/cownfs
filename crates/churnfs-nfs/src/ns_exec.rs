//! Cluster namespace root (plan step 4a; design "Global namespace and
//! routing").
//!
//! In cluster mode every node serves the same synthetic root directory:
//! one entry (a junction) per volume of the namespace log. The junction
//! of the volume this node owns leads into that volume. Any other
//! junction is an absent filesystem (RFC 7530 §8.4.3): LOOKUP succeeds,
//! GETATTR answers `fs_locations` (owner node, `/<junction>`) and
//! `fsid`/`mounted_on_fileid`, and every other operation returns
//! `NFS4ERR_MOVED`, which sends the client to the owner. A filehandle
//! of another volume (it carries the volume uuid) is absent the same
//! way, so a client that still holds handles of a moved volume is
//! referred too, as soon as there is a node to name. The volume need not be in the
//! table of junctions: its uuid leads to its manifests, and only if there are none
//! the handle is stale.
//!
//! The namespace state never reaches the engine: while the current
//! filehandle is the root or an absent volume, `Session::cfh` is
//! `None` and the operation is answered here.

use std::collections::HashMap;
use std::io;
use std::net::IpAddr;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock};
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_object::namespace::{Junction, NsTable};
use churnfs_object::VolumeId;

use super::commit_loop::over_limit;
use super::{OpResult, Session};
use crate::nfs4::*;
use crate::throttle::Limit;
use crate::xdr::Writer;

/// What a node knows about the cluster's namespace; the node's agent
/// keeps it current. Which volume the node serves itself is in
/// [`Shared::slots`](super::Shared::slots).
pub struct ClusterView {
    /// Identifies the namespace root handle (the same on every node).
    pub ns_uuid: [u8; 16],
    table: RwLock<Arc<NsTable>>,
    /// The table was read once. Until then a name or a volume that is not in
    /// it may well exist.
    known: AtomicBool,
    /// None: other nodes' volumes are never referred (tests).
    owners: Option<Arc<Owners>>,
    /// When this node read the junctions that it has now.
    changed_secs: AtomicU64,
    started_secs: u64,
    /// Client IDs of an earlier start that were told to look where their
    /// volumes are.
    told: Mutex<HashMap<u64, Told>>,
    /// See [`Self::set_waits`].
    waits: OnceLock<Box<Waits>>,
}

/// Told of a volume that a client asked for and that is not served here.
type Waits = dyn Fn(VolumeId) + Send + Sync;

/// What a client ID of an earlier start has heard here.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Told {
    /// To look for its volumes. It has asked for no place since then.
    Look,
    /// The same, and it has asked.
    Asked,
    /// That it is not known here. Linux asks a second time before it registers,
    /// so the answer must stay the same.
    Unknown,
}

/// Client IDs in [`ClusterView::told`]. If there are more, all are told again.
const MAX_TOLD: usize = 100_000;

/// `(volume, from)` to the newest manifest's generation and the node it says
/// serves the volume, looking at generations from `from` on. None: there is no
/// manifest there.
type Find = dyn Fn(VolumeId, u64) -> io::Result<Option<(u64, String)>> + Send + Sync;

/// The session of a node, or None if clients must not be sent there: it is not
/// in the table of nodes, or it is this one.
type SessionOf = dyn Fn(&str) -> Option<u64> + Send + Sync;

/// The address of a node, empty if it cannot be found out now. May block.
type AddressOf = dyn Fn(&str) -> String + Send + Sync;

/// A node that serves a volume, and its session.
type Owner = (String, u64);

/// Finds out where a volume is served, when a client asks, and remembers it
/// for a short time. The address of the node is looked up here too, because
/// other machines may see another one, above all the node itself.
///
/// Every answer is a hint. The node a client is sent to refers it on if it
/// does not serve the volume, and whether a node may serve is decided by its
/// own checks of the manifest log, which never look here. So an old answer
/// costs a client that looks a junction up one more referral or a delay.
///
/// A client that has the volume mounted must not get an old one: Linux does
/// not survive being sent in a circle. See [`Self::locate_since`].
///
/// A thread asks the store and then the name service, and the caller waits for
/// it only briefly: all requests of a client share a connection and are
/// answered in order, those for a volume served here included. A name service
/// that hangs holds one thread for each node, and none that asks the store.
pub struct Owners {
    find: Box<Find>,
    session: Box<SessionOf>,
    address_of: Box<AddressOf>,
    note: Box<dyn Fn(String) + Send + Sync>,
    /// How long an answer of the store is used.
    fresh: Duration,
    /// The same for an answer that names nobody clients can be sent to, and
    /// the least time between two look-ups of an unknown address.
    retry: Duration,
    /// [`LOOKUP_WAIT`], but for tests.
    wait: Duration,
    state: Mutex<Remembered>,
    /// A look-up has ended.
    arrived: Condvar,
}

#[derive(Default)]
struct Remembered {
    volumes: HashMap<VolumeId, Known>,
    /// Look-ups in the store under way.
    running: usize,
    /// Those of them for volumes that are not in the table of junctions.
    strangers: usize,
    nodes: HashMap<String, Address>,
    /// Look-ups of addresses under way.
    resolving: usize,
}

/// What is known about one volume.
#[derive(Default)]
struct Known {
    /// Where the next look-up starts to list. Not a proof of anything: the
    /// log is trimmed from the lowest entry on and never loses the newest,
    /// so a listing from any older generation finds it. 0: there was no
    /// manifest.
    generation: u64,
    node: Option<String>,
    /// When the request that found `node` was sent.
    asked: Option<Instant>,
    /// Since when a look-up is under way.
    running: Option<Instant>,
}

/// What is known about the address of a node.
struct Address {
    /// The session of the node it was looked up for.
    session: u64,
    /// The last one that was found for this session.
    address: Option<String>,
    /// When to look it up again.
    due: Instant,
    /// Since when a look-up is under way.
    running: Option<Instant>,
    /// When a failed look-up was last reported.
    noted: Option<Instant>,
}

/// How long an address is used before a request has it looked up again.
const ADDRESS_FRESH: Duration = Duration::from_secs(60);

/// How long a request waits for look-ups that have just been started.
const LOOKUP_WAIT: Duration = Duration::from_secs(1);

/// Look-ups under way at once: so many in the store, and so many of addresses.
const MAX_LOOKUPS: usize = 32;

/// The most of them for volumes that are not in the table of junctions. Anybody
/// can invent a filehandle, so these leave room for the others.
const MAX_STRANGERS: usize = 8;

/// Volumes, and nodes, remembered at once.
const MAX_REMEMBERED: usize = 10_000;

impl Owners {
    pub fn new(
        find: impl Fn(VolumeId, u64) -> io::Result<Option<(u64, String)>> + Send + Sync + 'static,
        session: impl Fn(&str) -> Option<u64> + Send + Sync + 'static,
        address_of: impl Fn(&str) -> String + Send + Sync + 'static,
        note: impl Fn(String) + Send + Sync + 'static,
        fresh: Duration,
        retry: Duration,
    ) -> Self {
        Self {
            find: Box::new(find),
            session: Box::new(session),
            address_of: Box::new(address_of),
            note: Box::new(note),
            fresh,
            retry,
            wait: LOOKUP_WAIT,
            state: Mutex::default(),
            arrived: Condvar::new(),
        }
    }

    /// Who serves a volume by what is remembered, not older than `max_age`.
    /// None: it has to be looked up. Some(None): nobody to send clients to
    /// for now.
    fn recall(&self, state: &Remembered, id: VolumeId, max_age: Duration) -> Option<Option<Owner>> {
        let known = state.volumes.get(&id)?;
        let age = known.asked?.elapsed();
        // Asked every time: the node may have left the table meanwhile, or
        // started again.
        let owner = known.node.as_ref();
        let owner = owner.and_then(|n| Some((n.clone(), (self.session)(n)?)));
        let keep = match owner {
            Some(_) => max_age,
            None => self.retry,
        };
        (age < keep).then_some(owner)
    }

    /// The address remembered for `id`, without a request.
    fn remembered(&self, id: VolumeId) -> Option<String> {
        let state = self.state.lock().unwrap();
        let owner = self.recall(&state, id, self.fresh * 2)??;
        state.address(&owner)?.address.clone()
    }

    /// Is there a volume `id`, which is not in the table of junctions? None: an
    /// answer did not come in time, or the store failed.
    fn exists(self: &Arc<Self>, id: VolumeId) -> Option<bool> {
        let recall = |state: &Remembered| {
            let known = state.volumes.get(&id)?;
            let there = known.generation > 0;
            let keep = if there { self.fresh } else { self.retry };
            (known.asked?.elapsed() < keep).then_some(there)
        };
        let until = Instant::now() + self.wait;
        self.ask(self.state.lock().unwrap(), id, false, until, recall)
            .1
    }

    /// What `recall` finds about `id`. If that is nothing, ask the store, and
    /// look again when the answer is there or the time is over. `listed`: it is
    /// in the table of junctions.
    fn ask<'a, T>(
        self: &'a Arc<Self>,
        mut state: MutexGuard<'a, Remembered>,
        id: VolumeId,
        listed: bool,
        until: Instant,
        recall: impl Fn(&Remembered) -> Option<T>,
    ) -> (MutexGuard<'a, Remembered>, Option<T>) {
        let found = recall(&state);
        if found.is_some() {
            return (state, found);
        }
        let since = match state.volumes.get(&id).and_then(|k| k.running) {
            Some(since) => since,
            None => match self.start(&mut state, id, listed) {
                Some(since) => since,
                None => return (state, None),
            },
        };
        // Counted from its start: a store that hangs holds up a connection
        // once, not at every retry of the client.
        let state = self.wait(state, until.min(since + self.wait), |s| {
            s.volumes.get(&id).is_some_and(|k| k.running.is_some())
        });
        let found = recall(&state);
        (state, found)
    }

    /// The address where `id` is served, by an answer of the store not older
    /// than `max_age`. None: nobody serves it, or an answer did not come in
    /// time. `listed`: see [`Self::ask`].
    fn locate(self: &Arc<Self>, id: VolumeId, listed: bool, max_age: Duration) -> Option<String> {
        let mut until = Instant::now() + self.wait;
        let state = self.state.lock().unwrap();
        let recall = |s: &Remembered| self.recall(s, id, max_age);
        let (mut state, owner) = self.ask(state, id, listed, until, recall);
        let owner = owner??;
        self.start_address(&mut state, &owner);
        let known = state.address(&owner)?;
        if known.address.is_some() {
            // Good for this session. If it is being looked up again, the next
            // requests get the new one.
            return known.address.clone();
        }
        if let Some(since) = known.running {
            // The same for a name service that hangs.
            until = until.min(since + self.wait);
            state = self.wait(state, until, |s| {
                s.address(&owner).is_some_and(|a| a.running.is_some())
            });
        }
        state.address(&owner)?.address.clone()
    }

    /// The same by an answer of the store that was asked for after `since`, when
    /// the client began to ask here. None also if there are too many look-ups.
    ///
    /// So a client is never sent in a circle. If another node has sent it here
    /// because of some manifest, this look sees that one or a newer one. It can
    /// name the other node again only if the volume has gone back since.
    fn locate_since(
        self: &Arc<Self>,
        id: VolumeId,
        listed: bool,
        since: Instant,
    ) -> Option<String> {
        let begun = Instant::now();
        let mut state = self.state.lock().unwrap();
        let mut last = false;
        loop {
            let known = state.volumes.get(&id);
            if known.is_some_and(|k| k.asked.is_some_and(|t| t >= since))
                && self.recall(&state, id, self.fresh).is_some()
            {
                drop(state);
                return self.locate(id, listed, self.fresh);
            }
            if last {
                return None;
            }
            // One that runs may have asked too early. Then wait for it, and for
            // one more.
            let started = match known.and_then(|k| k.running) {
                Some(started) => started,
                None => self.start(&mut state, id, listed)?,
            };
            last = started >= since;
            // As in `locate`: a store that hangs holds up a connection once.
            let until = begun.min(started) + self.wait;
            let runs = |s: &Remembered| {
                let known = s.volumes.get(&id);
                known.is_some_and(|k| k.running == Some(started))
            };
            state = self.wait(state, until, runs);
            if runs(&state) {
                return None;
            }
        }
    }

    fn wait<'a>(
        &self,
        state: MutexGuard<'a, Remembered>,
        until: Instant,
        running: impl Fn(&Remembered) -> bool,
    ) -> MutexGuard<'a, Remembered> {
        let left = until.saturating_duration_since(Instant::now());
        let waited = self.arrived.wait_timeout_while(state, left, |s| running(s));
        waited.unwrap().0
    }

    /// Start a look-up. None if there are too many.
    fn start(
        self: &Arc<Self>,
        state: &mut Remembered,
        id: VolumeId,
        listed: bool,
    ) -> Option<Instant> {
        if state.running >= MAX_LOOKUPS || (!listed && state.strangers >= MAX_STRANGERS) {
            return None;
        }
        if state.volumes.len() >= MAX_REMEMBERED && !state.volumes.contains_key(&id) {
            // What does not exist goes first: it may have been invented.
            let recent = |k: &Known| {
                k.generation > 0 && k.asked.is_some_and(|t| t.elapsed() < self.fresh * 2)
            };
            state
                .volumes
                .retain(|_, k| k.running.is_some() || recent(k));
            if state.volumes.len() >= MAX_REMEMBERED {
                state.volumes.retain(|_, k| k.running.is_some());
            }
        }
        let known = state.volumes.entry(id).or_default();
        let (since, from) = (Instant::now(), known.generation);
        let me = Arc::clone(self);
        std::thread::Builder::new()
            .name("find-owner".into())
            .spawn(move || me.look_up(id, listed, from))
            .ok()?;
        known.running = Some(since);
        state.running += 1;
        state.strangers += usize::from(!listed);
        Some(since)
    }

    /// A look-up: ask the store who serves the volume, and then for the address
    /// of that node if need be.
    fn look_up(&self, id: VolumeId, listed: bool, from: u64) {
        let asked = Instant::now();
        // A panic is an answer that did not come.
        let found = catch_unwind(AssertUnwindSafe(|| match (self.find)(id, from) {
            // A log that was restored.
            Ok(None) if from > 0 => (self.find)(id, 0),
            r => r,
        }));
        let mut state = self.state.lock().unwrap();
        state.running -= 1;
        state.strangers -= usize::from(!listed);
        let known = state.volumes.entry(id).or_default();
        known.running = None;
        if let Ok(Ok(found)) = found {
            let (generation, node) = found.map_or((0, None), |(g, n)| (g, Some(n)));
            known.generation = generation;
            known.node = node;
            known.asked = Some(asked);
        }
        let owner = self.recall(&state, id, self.fresh).flatten();
        let owner = owner.filter(|o| self.claim_address(&mut state, o));
        self.arrived.notify_all();
        drop(state);
        if let Some(owner) = owner {
            self.look_up_address(&owner);
        }
    }

    /// Start to look up the address of `owner` if it is due.
    fn start_address(self: &Arc<Self>, state: &mut Remembered, owner: &Owner) {
        if !self.claim_address(state, owner) {
            return;
        }
        let (me, asked) = (Arc::clone(self), owner.clone());
        let started = std::thread::Builder::new()
            .name("find-address".into())
            .spawn(move || me.look_up_address(&asked));
        if started.is_err() {
            state.resolving -= 1;
            if let Some(a) = state.nodes.get_mut(&owner.0) {
                a.running = None;
            }
        }
    }

    /// Is the address of `owner` to be looked up now? Then the caller must do
    /// it. Never two at once for a session: every later one would hang too.
    fn claim_address(&self, state: &mut Remembered, owner: &Owner) -> bool {
        let now = Instant::now();
        let last = state.address(owner);
        if last.is_some_and(|a| a.running.is_some() || a.due > now)
            || state.resolving >= MAX_LOOKUPS
        {
            return false;
        }
        if state.nodes.len() >= MAX_REMEMBERED {
            state.nodes.retain(|n, _| (self.session)(n).is_some());
        }
        let (node, session) = owner;
        let a = state.nodes.entry(node.clone()).or_insert(Address {
            session: *session,
            address: None,
            due: now,
            running: None,
            noted: None,
        });
        if a.session != *session {
            // It has started again, perhaps elsewhere.
            a.session = *session;
            a.address = None;
        }
        a.running = Some(now);
        state.resolving += 1;
        true
    }

    fn look_up_address(&self, owner: &Owner) {
        let (node, session) = owner;
        let start = Instant::now();
        let found = catch_unwind(AssertUnwindSafe(|| (self.address_of)(node))).unwrap_or_default();
        let end = Instant::now();
        let mut note = None;
        let mut state = self.state.lock().unwrap();
        state.resolving -= 1;
        // Not for a node that has started again meanwhile.
        if let Some(a) = state.nodes.get_mut(node).filter(|a| a.session == *session) {
            a.running = None;
            if !found.is_empty() {
                a.address = Some(found);
            } else if a.noted.is_none_or(|t| t.elapsed() >= ADDRESS_FRESH) {
                a.noted = Some(end);
                let then = match &a.address {
                    Some(last) => format!("{last} stays in use"),
                    None => "no client is sent there".to_string(),
                };
                note = Some(format!("node {node}: no usable address found; {then}"));
            }
            // The name of a new node may resolve a moment later. A name service
            // that takes long to fail is not asked all the time.
            a.due = end
                + match a.address {
                    Some(_) => ADDRESS_FRESH,
                    None => (end - start).max(self.retry).min(ADDRESS_FRESH),
                };
        }
        self.arrived.notify_all();
        drop(state);
        if let Some(m) = note {
            (self.note)(m);
        }
    }
}

impl Remembered {
    /// What is known about the address of a node, for its session only.
    fn address(&self, (node, session): &Owner) -> Option<&Address> {
        self.nodes.get(node).filter(|a| a.session == *session)
    }
}

/// The namespace state of a session's current or saved filehandle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NsFh {
    Root,
    /// A volume this node does not serve.
    Absent([u8; 16]),
}

impl ClusterView {
    /// A view that also refers clients to other nodes.
    pub fn with_owners(ns_uuid: [u8; 16], owners: Owners) -> Self {
        Self {
            owners: Some(Arc::new(owners)),
            ..Self::new(ns_uuid)
        }
    }

    pub fn new(ns_uuid: [u8; 16]) -> Self {
        let now = now_secs();
        Self {
            ns_uuid,
            table: RwLock::default(),
            known: AtomicBool::new(false),
            owners: None,
            changed_secs: AtomicU64::new(now),
            started_secs: now,
            told: Mutex::default(),
            waits: OnceLock::new(),
        }
    }

    /// Call `f` with a volume that a client asked for and that is not served here:
    /// it may be about to be taken over. Set once, and `f` must be quick.
    pub(crate) fn set_waits(&self, f: impl Fn(VolumeId) + Send + Sync + 'static) {
        let _ = self.waits.set(Box::new(f));
    }

    fn waits_for(&self, vol: VolumeId) {
        if let Some(f) = self.waits.get() {
            f(vol);
        }
    }

    /// Replace the junction table.
    pub fn set_table(&self, table: Arc<NsTable>) {
        if Arc::ptr_eq(&table, &self.table.read().unwrap()) {
            return;
        }
        let mut cur = self.table.write().unwrap();
        let changed = cur.ns().junctions != table.ns().junctions;
        *cur = table;
        self.known.store(true, Ordering::Release);
        if changed {
            self.changed_secs.store(now_secs(), Ordering::Relaxed);
        }
    }

    /// The change attribute of the root: the same at every node, and after a start.
    ///
    /// With another value Linux looks every mounted volume up again by its name. If
    /// this node has begun or stopped to serve one since the last time, it takes the
    /// volume for another directory and detaches the mount: a referral has no
    /// filehandle there.
    pub(super) fn change(&self) -> u64 {
        self.table().ns().generation
    }

    fn changed_secs(&self) -> u64 {
        self.changed_secs.load(Ordering::Relaxed)
    }

    /// Has this node read the junctions? One that has just started has not.
    pub(super) fn is_known(&self) -> bool {
        self.known.load(Ordering::Acquire)
    }

    pub fn table(&self) -> Arc<NsTable> {
        Arc::clone(&self.table.read().unwrap())
    }

    fn by_name(&self, name: &[u8]) -> Option<Junction> {
        self.table.read().unwrap().by_name(name).cloned()
    }

    fn by_uuid(&self, uuid: &[u8; 16]) -> Option<Junction> {
        let table = self.table.read().unwrap();
        table.by_uuid(VolumeId(*uuid)).cloned()
    }

    /// Is there a volume with this uuid, in the table of junctions or not?
    /// None: not known now, ask again.
    pub(super) fn exists(&self, uuid: &[u8; 16]) -> Option<bool> {
        if self.by_uuid(uuid).is_some() {
            return Some(true);
        }
        match &self.owners {
            Some(owners) => owners.exists(VolumeId(*uuid)),
            None => Some(false),
        }
    }

    /// The junction of a volume of which a client has a filehandle. Or the error
    /// that it gets.
    fn absent(&self, uuid: &[u8; 16]) -> Result<Junction, u32> {
        match (self.by_uuid(uuid), self.exists(uuid)) {
            (Some(j), _) => Ok(j),
            (None, Some(true)) => Ok(unlisted(uuid)),
            (None, Some(false)) => Err(NFS4ERR_STALE),
            (None, None) => Err(NFS4ERR_DELAY),
        }
    }

    /// The address of the node that serves an absent volume, looked up if
    /// need be. None while nobody serves it.
    fn locate(&self, j: &Junction) -> Option<String> {
        let owners = self.owners.as_ref()?;
        owners.locate(j.uuid, is_listed(j), owners.fresh)
    }

    /// The same for the request that follows a referral. It also takes an
    /// answer that was fresh a moment ago, for the LOOKUP before it.
    fn locate_again(&self, j: &Junction) -> Option<String> {
        let owners = self.owners.as_ref()?;
        owners.locate(j.uuid, is_listed(j), owners.fresh * 2)
    }

    /// The address of the node that serves the volume `uuid`, for a call from node
    /// to node. By an answer of the store that is not older than `max_age`, if
    /// that is given.
    pub(super) fn served_at(&self, uuid: &[u8; 16], max_age: Option<Duration>) -> Option<String> {
        let owners = self.owners.as_ref()?;
        let listed = self.by_uuid(uuid).is_some();
        owners.locate(VolumeId(*uuid), listed, max_age.unwrap_or(owners.fresh))
    }

    /// The same for a client that has a filehandle of the volume. See
    /// [`Owners::locate_since`].
    fn locate_since(&self, j: &Junction, since: Instant) -> Option<String> {
        let owners = self.owners.as_ref()?;
        owners.locate_since(j.uuid, is_listed(j), since)
    }

    /// The same for a listing: only what is remembered.
    fn remembered(&self, j: &Junction) -> Option<String> {
        self.owners.as_ref()?.remembered(j.uuid)
    }
}

/// Nothing leads to this volume by name. A client keeps its filehandle, but
/// fs_locations must have a path.
fn unlisted(uuid: &[u8; 16]) -> Junction {
    Junction {
        name: VolumeId(*uuid).to_string(),
        uuid: VolumeId(*uuid),
        number: 0,
    }
}

/// Is it from the table of junctions, and not [`unlisted`]?
fn is_listed(j: &Junction) -> bool {
    j.number != 0
}

impl ClusterView {
    /// Is LEASE_MOVED the answer to a RENEW of this unknown client?
    ///
    /// STALE_CLIENTID would make it register here and reclaim its opens here,
    /// also those in volumes that are somewhere else now, and Linux gives up an
    /// open whose reclaim gets MOVED. With LEASE_MOVED it first looks at each
    /// of its volumes, and takes one that has moved to its new node with all
    /// that is open. Linux does so for one volume per answer, so it is told
    /// again until it has asked for no place since the last time.
    pub(super) fn sends_away(&self, clientid: u64) -> bool {
        let mut told = self.told.lock().unwrap();
        if let Some(t) = told.get_mut(&clientid).filter(|t| **t != Told::Asked) {
            *t = Told::Unknown;
            return false;
        }
        if told.len() >= MAX_TOLD {
            told.clear();
        }
        told.insert(clientid, Told::Look);
        true
    }

    /// An unknown client got the place of a volume.
    pub(super) fn has_asked(&self, clientid: u64) {
        if let Some(t) = self.told.lock().unwrap().get_mut(&clientid) {
            *t = Told::Asked;
        }
    }
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn fsid_of(uuid: &[u8; 16]) -> (u64, u64) {
    (
        u64::from_be_bytes(uuid[..8].try_into().unwrap()),
        u64::from_be_bytes(uuid[8..].try_into().unwrap()),
    )
}

/// The fileid of a junction in the root directory: stable, never 1
/// (the root's own) or 0. The owner of the volume gives it as `mounted_on`.
pub(super) fn junction_fileid(uuid: &[u8; 16]) -> u64 {
    (u64::from_be_bytes(uuid[..8].try_into().unwrap()) >> 1).max(2)
}

/// The namespace id for a cluster root (bucket and prefix): the same on
/// every node, so the root handle is too.
pub fn ns_uuid_for(cluster_root: &str) -> [u8; 16] {
    let fnv = |seed: u64| {
        let mut h = seed;
        for b in cluster_root.bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    };
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&fnv(0xcbf29ce484222325).to_be_bytes());
    out[8..].copy_from_slice(&fnv(0x84222325cbf29ce4).to_be_bytes());
    out
}

/// Since when a client asks on a connection for an absent volume of which it has
/// a filehandle. Only what the store was asked after that counts for it, see
/// [`Owners::locate_since`]. One look-up is enough for all that it has sent
/// before it goes to the place, and for a client that has to ask again because
/// the store is slow.
pub(super) struct Asking {
    since: Instant,
    /// When it was first told that the volume has moved.
    told: Option<Instant>,
}

impl Asking {
    /// A client that was told asks for the place at once. What comes later is
    /// perhaps from one that has been there and was sent back.
    fn is_over(&self) -> bool {
        match self.told {
            Some(at) => at.elapsed() >= LOOKUP_WAIT,
            None => self.since.elapsed() >= ADDRESS_FRESH,
        }
    }
}

/// Volumes in [`Session::asking`]. If there are more, all begin again.
const MAX_ASKING: usize = 1_000;

/// Attributes an absent filesystem answers (RFC 7530 §8.4.3).
const ABSENT_ATTRS: &[u32] = &[
    FATTR4_FSID,
    FATTR4_RDATTR_ERROR,
    FATTR4_FS_LOCATIONS,
    FATTR4_MOUNTED_ON_FILEID,
];

fn single(attr: u32) -> AttrMask {
    let mut words = vec![0u32; (attr / 32 + 1) as usize];
    words[(attr / 32) as usize] = 1 << (attr % 32);
    AttrMask { words }
}

/// A READDIR entry's fattr4 for an absent filesystem: `rdattr_error`
/// = NFS4ERR_MOVED and only the attributes an absent filesystem has, no
/// filehandle or fileid. The client then LOOKs the name UP, gets
/// NFS4ERR_MOVED there, and follows the referral.
fn absent_entry_attrs(requested: &AttrMask, a: &FileAttrs, w: &mut Writer) {
    let mut words = vec![0u32; 2];
    let mut values = Writer::new();
    for attr in [
        FATTR4_FSID,
        FATTR4_RDATTR_ERROR,
        FATTR4_FS_LOCATIONS,
        FATTR4_MOUNTED_ON_FILEID,
    ] {
        if !requested.wants(attr) {
            continue;
        }
        if attr == FATTR4_RDATTR_ERROR {
            values.u32(NFS4ERR_MOVED);
        } else {
            let v = AttrValues::encode(&single(attr), a);
            if !v.mask.wants(attr) {
                continue;
            }
            values.raw(&v.values);
        }
        words[(attr / 32) as usize] |= 1 << (attr % 32);
    }
    AttrMask { words }.encode(w);
    w.opaque(values.bytes());
}

impl Session {
    /// Answer `op` if it concerns the namespace (cluster mode only);
    /// None hands it to the normal path.
    pub(super) fn ns_exec(&mut self, cl: &Arc<ClusterView>, op: &Op) -> Option<OpResult> {
        let opnum = op.number();
        match op {
            Op::PutRootFh => {
                self.enter_ns(NsFh::Root);
                return Some(OpResult::ok(OP_PUTROOTFH, Vec::new()));
            }
            Op::PutFh(fh) => {
                let uuid = match fh {
                    AnyFileHandle::Ns(u) => {
                        if *u != cl.ns_uuid {
                            return Some(OpResult::err(OP_PUTFH, NFS4ERR_STALE));
                        }
                        self.enter_ns(NsFh::Root);
                        return Some(OpResult::ok(OP_PUTFH, Vec::new()));
                    }
                    AnyFileHandle::Live(f) => f.fs_uuid,
                    AnyFileHandle::Snap(f) => f.fs_uuid,
                };
                if let Some(slot) = self.shared.slots.get(&uuid) {
                    if !self.changed && !slot.serving() {
                        return Some(self.keep_out_of_volume(&uuid, OP_PUTFH));
                    }
                    return None;
                }
                cl.waits_for(VolumeId(uuid));
                if !cl.is_known() {
                    return Some(OpResult::err(OP_PUTFH, NFS4ERR_DELAY));
                }
                return Some(match cl.exists(&uuid) {
                    Some(true) => {
                        self.enter_ns(NsFh::Absent(uuid));
                        self.by_handle = true;
                        OpResult::ok(OP_PUTFH, Vec::new())
                    }
                    Some(false) => OpResult::err(OP_PUTFH, NFS4ERR_STALE),
                    // An application would lose its file to a store that is
                    // slow.
                    None => OpResult::err(OP_PUTFH, NFS4ERR_DELAY),
                });
            }
            Op::SaveFh => {
                self.ns_saved = self.ns_cfh;
                return None;
            }
            Op::RestoreFh => {
                if let Some(ns) = self.ns_saved {
                    self.enter_ns(ns);
                    // Perhaps not, but then the answer is only more exact.
                    self.by_handle = true;
                    self.saved_fh = None;
                    self.saved_slot = None;
                    return Some(OpResult::ok(OP_RESTOREFH, Vec::new()));
                }
                self.ns_cfh = None;
                return None;
            }
            // Ops that do not use the current filehandle.
            Op::SetClientId { .. }
            | Op::SetClientIdConfirm { .. }
            | Op::Renew { .. }
            | Op::ReleaseLockOwner { .. }
            | Op::Illegal
            | Op::Bad { .. }
            | Op::ExchangeId { .. }
            | Op::CreateSession { .. }
            | Op::DestroySession { .. }
            | Op::Sequence { .. }
            | Op::DestroyClientid { .. } => return None,
            _ => {}
        }
        // RENAME and LINK work within one filesystem only. For two handles
        // without namespace state the op itself compares the volumes.
        if matches!(op, Op::Rename { .. } | Op::Link(_)) {
            let saved = self.ns_saved.is_some() || self.saved_fh.is_some();
            let current = self.ns_cfh.is_some() || self.cfh.is_some();
            if saved && current && self.ns_saved != self.ns_cfh {
                return Some(OpResult::err(opnum, NFS4ERR_XDEV));
            }
        }
        match self.ns_cfh {
            Some(NsFh::Root) => Some(self.ns_root_op(cl, op)),
            Some(NsFh::Absent(uuid)) => Some(match op {
                Op::GetAttr(mask) => self.ns_absent_getattr(cl, &uuid, mask),
                _ => self.moved(cl, &uuid, opnum),
            }),
            None => {
                // Inside a volume served here.
                if matches!(op, Op::LookupP) && self.cfh == Some(super::Fh::Live(ROOT_INO)) {
                    self.enter_ns(NsFh::Root);
                    return Some(OpResult::ok(OP_LOOKUPP, Vec::new()));
                }
                if self.changed {
                    return None;
                }
                if let Some(slot) = self.slot.as_ref().filter(|s| !s.serving()) {
                    let volume = slot.uuid();
                    return Some(self.keep_out_of_volume(&volume, opnum));
                }
                if matches!(op, Op::GetAttr(mask) if mask.wants(FATTR4_FS_LOCATIONS)) {
                    self.located = self.own_place().is_some();
                }
                None
            }
        }
    }

    /// The gate of the volume is closed. Asked only before the compound
    /// changes anything; after that `check_owner` decides.
    fn keep_out_of_volume(&mut self, volume: &[u8; 16], opnum: u32) -> OpResult {
        self.shared.state.keep_out(volume);
        self.kept_out = true;
        OpResult::err(opnum, NFS4ERR_DELAY)
    }

    /// The answer to an operation on a volume that is not served here. MOVED
    /// makes a client with a mounted volume ask for its new place, and Linux
    /// gives up if it gets none. So it hears MOVED only if there is a place to
    /// name, and else waits.
    fn moved(&mut self, cl: &ClusterView, uuid: &[u8; 16], opnum: u32) -> OpResult {
        if self.by_handle && cl.owners.is_some() {
            let j = match cl.absent(uuid) {
                Ok(j) => j,
                Err(status) => return OpResult::err(opnum, status),
            };
            if self.place_of(cl, &j).is_none() {
                self.kept_out = true;
                return OpResult::err(opnum, NFS4ERR_DELAY);
            }
            // After MOVED for a LOOKUP Linux takes the name for a referral and
            // asks for its place here, while another thread moves the mount and
            // frees what that request uses. Its kernel has crashed there. With
            // this it looks where its volumes are, and then repeats the LOOKUP.
            // In NFSv4.1 only SEQUENCE may say so.
            if opnum == OP_LOOKUP && self.session41.is_none() {
                return OpResult::err(opnum, NFS4ERR_LEASE_MOVED);
            }
        }
        OpResult::err(opnum, NFS4ERR_MOVED)
    }

    /// The address where `j` is served, for a client with a filehandle of it.
    fn place_of(&mut self, cl: &ClusterView, j: &Junction) -> Option<String> {
        if self.asking.get(&j.uuid).is_some_and(Asking::is_over) {
            self.asking.remove(&j.uuid);
        }
        if self.asking.len() >= MAX_ASKING {
            self.asking.clear();
        }
        let asking = self.asking.entry(j.uuid).or_insert_with(|| Asking {
            since: Instant::now(),
            told: None,
        });
        let place = cl.locate_since(j, asking.since)?;
        asking.told.get_or_insert_with(Instant::now);
        Some(place)
    }

    /// The place of the current volume, which is served here: this server, under
    /// two addresses.
    ///
    /// A client asks for it if it got MOVED from the last owner, but has come
    /// here meanwhile: Linux takes the error for one of the server that it uses
    /// when it handles it. Without an address other than that one the mount
    /// gives I/O errors from then on. The second address leads here too, but is
    /// another one for Linux. For a server with an IPv6 address there is none.
    ///
    /// It is the address at which the client has come, not the node's name: that
    /// often leads to an address that only the node itself can reach.
    pub(super) fn own_place(&self) -> Option<Place> {
        let cl = self.shared.cluster.as_ref()?;
        if self.session41.is_some() {
            return None;
        }
        let uuid = self.slot.as_ref()?.uuid();
        let j = cl.by_uuid(&uuid).unwrap_or_else(|| unlisted(&uuid));
        let ip = self.server_ip?.to_canonical();
        let path = format!("/{}", j.name);
        let mut servers = vec![(ip.to_string(), path.clone())];
        if let IpAddr::V4(ip) = ip {
            servers.push((ip.to_ipv6_mapped().to_string(), path.clone()));
        }
        Some((path, servers))
    }

    fn enter_ns(&mut self, ns: NsFh) {
        self.clear_fh();
        self.ns_cfh = Some(ns);
    }

    fn ns_root_op(&mut self, cl: &Arc<ClusterView>, op: &Op) -> OpResult {
        let opnum = op.number();
        match op {
            Op::GetFh => {
                let mut w = Writer::new();
                w.opaque(&ns_fh_bytes(&cl.ns_uuid));
                OpResult::ok(OP_GETFH, w.into_bytes())
            }
            Op::GetAttr(mask) => {
                // It has no change value yet.
                if !cl.is_known() {
                    return OpResult::err(OP_GETATTR, NFS4ERR_DELAY);
                }
                let mut w = Writer::new();
                AttrValues::encode(mask, &self.ns_root_attrs(cl)).encode_result(&mut w);
                OpResult::ok(OP_GETATTR, w.into_bytes())
            }
            Op::Access { access } => {
                let supported = ACCESS4_READ
                    | ACCESS4_LOOKUP
                    | ACCESS4_MODIFY
                    | ACCESS4_EXTEND
                    | ACCESS4_DELETE
                    | ACCESS4_EXECUTE;
                let granted = access & (ACCESS4_READ | ACCESS4_LOOKUP | ACCESS4_EXECUTE);
                let mut w = Writer::new();
                w.u32(supported);
                w.u32(granted);
                OpResult::ok(OP_ACCESS, w.into_bytes())
            }
            Op::Lookup(name) => {
                if let Err(e) = Self::check_name(name, OP_LOOKUP) {
                    return e;
                }
                if !cl.is_known() {
                    return OpResult::err(OP_LOOKUP, NFS4ERR_DELAY);
                }
                let Some(j) = cl.by_name(name) else {
                    return OpResult::err(OP_LOOKUP, NFS4ERR_NOENT);
                };
                if let Some(slot) = self.shared.slots.get(&j.uuid.0) {
                    if !self.changed && !slot.serving() {
                        return self.keep_out_of_volume(&j.uuid.0, OP_LOOKUP);
                    }
                    // `hold_back` did not know that it leads here.
                    if let Some(status) = self.changes_names.then(|| over_limit(&slot)).flatten() {
                        self.shared.throttle.refuse(Limit::Uncommitted);
                        self.kept_out = status == NFS4ERR_DELAY;
                        return OpResult::err(OP_LOOKUP, status);
                    }
                    self.set_fh(slot, super::Fh::Live(ROOT_INO));
                } else {
                    // Nobody to refer to yet (placement or a takeover under
                    // way). Say so now and not only at the fs_locations
                    // GETATTR of the referral: every client retries a LOOKUP
                    // that is delayed, not every one that GETATTR.
                    cl.waits_for(j.uuid);
                    if cl.locate(&j).is_none() {
                        return OpResult::err(OP_LOOKUP, NFS4ERR_DELAY);
                    }
                    self.ns_cfh = Some(NsFh::Absent(j.uuid.0));
                    self.by_handle = false;
                }
                OpResult::ok(OP_LOOKUP, Vec::new())
            }
            Op::LookupP => OpResult::err(OP_LOOKUPP, NFS4ERR_NOENT),
            Op::ReadDir {
                cookie,
                maxcount,
                mask,
                ..
            } => self.ns_readdir(cl, *cookie, *maxcount, mask),
            Op::Secinfo(name) => self.op_secinfo(name),
            Op::Read { .. } | Op::Write { .. } | Op::Commit { .. } => {
                OpResult::err(opnum, NFS4ERR_ISDIR)
            }
            Op::Open { .. } | Op::LockT { .. } => OpResult::err(opnum, NFS4ERR_ISDIR),
            Op::ReadLink => OpResult::err(opnum, NFS4ERR_INVAL),
            // The namespace changes only through the namespace log.
            Op::Create { .. }
            | Op::Remove(_)
            | Op::Rename { .. }
            | Op::Link(_)
            | Op::SetAttr { .. } => OpResult::err(opnum, NFS4ERR_ROFS),
            _ => OpResult::err(opnum, NFS4ERR_NOTSUPP),
        }
    }

    fn ns_root_attrs(&self, cl: &ClusterView) -> FileAttrs {
        let (fsid_major, fsid_minor) = fsid_of(&cl.ns_uuid);
        let table = cl.table();
        FileAttrs {
            ftype: NF4DIR,
            size: 4096,
            fileid: ROOT_INO,
            mounted_on: ROOT_INO,
            mode: 0o555,
            nlink: 2 + table.len() as u32,
            fsid_major,
            fsid_minor,
            fh: ns_fh_bytes(&cl.ns_uuid).to_vec(),
            uid: 0,
            gid: 0,
            atime: cl.started_secs,
            mtime: cl.changed_secs(),
            ctime: cl.changed_secs(),
            change: table.ns().generation,
            space_total: 0,
            space_free: 0,
            files_total: 0,
            files_free: 0,
            fs_locations: None,
        }
    }

    /// Attributes of a junction as the root directory lists it: the
    /// root of another filesystem (its own fsid), mounted on the
    /// junction's fileid. `server` is where the volume is served.
    fn junction_attrs(&self, cl: &ClusterView, j: &Junction, server: Option<String>) -> FileAttrs {
        let (fsid_major, fsid_minor) = fsid_of(&j.uuid.0);
        FileAttrs {
            ftype: NF4DIR,
            size: 4096,
            fileid: junction_fileid(&j.uuid.0),
            mounted_on: junction_fileid(&j.uuid.0),
            mode: 0o755,
            nlink: 2,
            fsid_major,
            fsid_minor,
            fh: FileHandle {
                fs_uuid: j.uuid.0,
                inode: ROOT_INO,
                gen: 0,
            }
            .to_bytes()
            .to_vec(),
            uid: 0,
            gid: 0,
            atime: cl.started_secs,
            mtime: cl.changed_secs(),
            ctime: cl.changed_secs(),
            change: cl.change(),
            space_total: 0,
            space_free: 0,
            files_total: 0,
            files_free: 0,
            fs_locations: server.map(|s| {
                let path = format!("/{}", j.name);
                (path.clone(), vec![(s, path)])
            }),
        }
    }

    fn ns_absent_getattr(
        &mut self,
        cl: &ClusterView,
        uuid: &[u8; 16],
        mask: &AttrMask,
    ) -> OpResult {
        // As knfsd does: a request that names fs_locations or
        // rdattr_error gets just the attributes an absent filesystem has
        // (Linux asks its whole set plus fs_locations when it follows a
        // referral); any other request is NFS4ERR_MOVED.
        let extra = (0..64u32).any(|a| mask.wants(a) && !ABSENT_ATTRS.contains(&a));
        if extra && !mask.wants(FATTR4_FS_LOCATIONS) && !mask.wants(FATTR4_RDATTR_ERROR) {
            return self.moved(cl, uuid, OP_GETATTR);
        }
        let j = match cl.absent(uuid) {
            Ok(j) => j,
            Err(status) => return OpResult::err(OP_GETATTR, status),
        };
        let server = mask
            .wants(FATTR4_FS_LOCATIONS)
            .then(|| match self.by_handle {
                true => self.place_of(cl, &j),
                false => cl.locate_again(&j),
            })
            .flatten();
        let attrs = self.junction_attrs(cl, &j, server);
        if mask.wants(FATTR4_FS_LOCATIONS) && attrs.fs_locations.is_none() {
            // Nobody serves it right now (a takeover is under way).
            return OpResult::err(OP_GETATTR, NFS4ERR_DELAY);
        }
        self.located = mask.wants(FATTR4_FS_LOCATIONS);
        if self.located {
            self.asking.remove(&VolumeId(*uuid));
        }
        let mut w = Writer::new();
        absent_entry_attrs(mask, &attrs, &mut w);
        OpResult::ok(OP_GETATTR, w.into_bytes())
    }

    fn ns_readdir(
        &self,
        cl: &ClusterView,
        cookie: u64,
        maxcount: u32,
        mask: &AttrMask,
    ) -> OpResult {
        if cookie == 1 || cookie == 2 {
            return OpResult::err(OP_READDIR, NFS4ERR_BAD_COOKIE);
        }
        if maxcount == 0 {
            return OpResult::err(OP_READDIR, NFS4ERR_TOOSMALL);
        }
        if !cl.is_known() {
            return OpResult::err(OP_READDIR, NFS4ERR_DELAY);
        }
        let table = cl.table();
        let mut w = Writer::new();
        w.u64(0); // cookieverf
        let mut used: u32 = 16;
        let max = maxcount.min(1024 * 1024);
        let mut emitted = 0;
        let mut eof = true;
        for j in table.after(cookie) {
            let mut ew = Writer::new();
            ew.u64(j.number);
            ew.opaque(j.name.as_bytes());
            let attrs = self.junction_attrs(cl, j, cl.remembered(j));
            if self.shared.slots.get(&j.uuid.0).is_some() {
                AttrValues::encode(mask, &attrs).encode_result(&mut ew);
            } else {
                absent_entry_attrs(mask, &attrs, &mut ew);
            }
            let n = ew.bytes().len() as u32 + 4;
            if used + n > max && emitted > 0 {
                eof = false;
                break;
            }
            w.u32(1);
            w.raw(ew.bytes());
            used += n;
            emitted += 1;
        }
        w.u32(0);
        w.bool(eof);
        OpResult::ok(OP_READDIR, w.into_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use churnfs_object::keys::test_id;
    use std::collections::HashSet;

    const FRESH: Duration = Duration::from_secs(20);
    const RETRY: Duration = Duration::from_millis(50);

    /// A cluster as one node sees it. Node `n` serves the volumes `n/...`.
    #[derive(Default)]
    struct World {
        /// The table of nodes.
        sessions: Mutex<HashMap<String, u64>>,
        /// The names that resolve.
        names: Mutex<HashMap<String, String>>,
        /// The names at which the name service hangs. `n=a`: only look-ups
        /// of `n` that will answer `a`.
        hung: Mutex<HashSet<String>>,
        freed: Condvar,
        /// Every name that was looked up.
        asked: Mutex<Vec<String>>,
        notes: Mutex<Vec<String>>,
    }

    impl World {
        fn new(nodes: &[(&str, &str)]) -> (Arc<Self>, Arc<Owners>) {
            let w = Arc::new(Self::default());
            for (n, address) in nodes {
                w.start(n, 1);
                w.name(n, address);
            }
            let find = |vol: VolumeId, _| {
                let label = String::from_utf8_lossy(&vol.0);
                Ok(Some((1, label.split('/').next().unwrap().to_string())))
            };
            let (s, r, n) = (Arc::clone(&w), Arc::clone(&w), Arc::clone(&w));
            let session = move |node: &str| s.sessions.lock().unwrap().get(node).copied();
            let resolve = move |node: &str| r.resolve(node);
            let note = move |m| n.notes.lock().unwrap().push(m);
            let owners = Owners::new(find, session, resolve, note, FRESH, RETRY);
            (w, Arc::new(owners))
        }

        /// `node` is in the table with this session.
        fn start(&self, node: &str, session: u64) {
            self.sessions.lock().unwrap().insert(node.into(), session);
        }

        /// The name of `node` resolves to `address`, or not if that is empty.
        fn name(&self, node: &str, address: &str) {
            let mut names = self.names.lock().unwrap();
            names.insert(node.into(), address.into());
        }

        fn hang(&self, nodes: &[&str]) {
            *self.hung.lock().unwrap() = nodes.iter().map(|n| n.to_string()).collect();
            self.freed.notify_all();
        }

        fn resolve(&self, node: &str) -> String {
            self.asked.lock().unwrap().push(node.into());
            // What the name service knew when it was asked.
            let found = self.names.lock().unwrap().get(node).cloned();
            let found = found.unwrap_or_default();
            let hung = self.hung.lock().unwrap();
            let one = format!("{node}={found}");
            let hangs = |h: &mut HashSet<String>| h.contains(node) || h.contains(&one);
            drop(self.freed.wait_while(hung, hangs).unwrap());
            found
        }

        fn asked(&self, node: &str) -> usize {
            let asked = self.asked.lock().unwrap();
            asked.iter().filter(|n| *n == node).count()
        }

        /// Wait until `node` was looked up `n` times, and no more often.
        fn wait_asked(&self, node: &str, n: usize) {
            let start = Instant::now();
            while self.asked(node) < n && start.elapsed() < Duration::from_secs(10) {
                std::thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(self.asked(node), n);
        }
    }

    fn ask(owners: &Arc<Owners>, volume: &str) -> Option<String> {
        owners.locate(test_id(volume), true, FRESH)
    }

    /// Ask until the answer is `want`, or for much longer than `RETRY`.
    fn ask_until(owners: &Arc<Owners>, volume: &str, want: &str) {
        let start = Instant::now();
        while ask(owners, volume).as_deref() != Some(want) {
            assert!(start.elapsed() < Duration::from_secs(10), "never {want}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Wait until no address is being looked up.
    fn settle(owners: &Owners) {
        while owners.state.lock().unwrap().resolving > 0 {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// The addresses found so far are a minute old.
    fn expire(owners: &Owners) {
        for a in owners.state.lock().unwrap().nodes.values_mut() {
            a.due = Instant::now();
        }
    }

    /// A store that fails at once is asked once for a client, and not as often
    /// as fits into the time that the client may wait.
    #[test]
    fn a_failed_look_up_is_not_repeated() {
        let asked = Arc::new(AtomicU64::new(0));
        let a = Arc::clone(&asked);
        let find = move |_: VolumeId, _| {
            a.fetch_add(1, Ordering::SeqCst);
            Err(io::Error::other("no store"))
        };
        let address = |n: &str| n.to_string();
        let owners = Arc::new(Owners::new(
            find,
            |_| Some(1),
            address,
            |_| {},
            FRESH,
            RETRY,
        ));
        for n in 1..=3 {
            assert_eq!(
                owners.locate_since(test_id("n2/a"), true, Instant::now()),
                None
            );
            assert_eq!(asked.load(Ordering::SeqCst), n);
        }
    }

    /// The store needs longer for a look-up than a request waits. The client gets
    /// the answer that its first try asked for.
    #[test]
    fn a_look_up_longer_than_a_request_waits_counts() {
        let held = Arc::new((Mutex::new(true), Condvar::new()));
        let (h, asked) = (Arc::clone(&held), Arc::new(AtomicU64::new(0)));
        let a = Arc::clone(&asked);
        let find = move |_: VolumeId, _| {
            a.fetch_add(1, Ordering::SeqCst);
            drop(h.1.wait_while(h.0.lock().unwrap(), |held| *held).unwrap());
            Ok(Some((1, "n2".to_string())))
        };
        let address = |n: &str| format!("addr-{n}");
        let mut owners = Owners::new(find, |_| Some(1), address, |_| {}, FRESH, RETRY);
        owners.wait = Duration::from_millis(20);
        let (owners, j) = (Arc::new(owners), test_id("n2/a"));
        let since = Instant::now();
        for _ in 0..3 {
            assert_eq!(owners.locate_since(j, true, since), None);
        }
        *held.0.lock().unwrap() = false;
        held.1.notify_all();
        let place = || owners.locate_since(j, true, since);
        while place().is_none() {
            assert!(since.elapsed() < Duration::from_secs(20));
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(place().as_deref(), Some("addr-n2"));
        assert_eq!(asked.load(Ordering::SeqCst), 1);
        // A client that came later needs a later answer.
        let since = Instant::now();
        while owners.locate_since(j, true, since).is_none() {
            assert!(since.elapsed() < Duration::from_secs(20));
        }
        assert_eq!(asked.load(Ordering::SeqCst), 2);
    }

    /// Owners whose store says what `find` does, and keeps an answer that there
    /// is no volume for long.
    fn owners_with(
        find: impl Fn(VolumeId, u64) -> io::Result<Option<(u64, String)>> + Send + Sync + 'static,
    ) -> Arc<Owners> {
        let (session, name) = (|_: &str| Some(1), |n: &str| n.to_string());
        Arc::new(Owners::new(find, session, name, |_| {}, FRESH, FRESH))
    }

    #[test]
    fn the_store_says_which_volumes_exist() {
        let asked = Arc::new(AtomicU64::new(0));
        let n = Arc::clone(&asked);
        let owners = owners_with(move |vol, _| {
            n.fetch_add(1, Ordering::SeqCst);
            match vol {
                v if v == test_id("there") => Ok(Some((7, "n1".into()))),
                v if v == test_id("error") => Err(io::Error::other("injected")),
                v if v == test_id("panic") => panic!("injected"),
                _ => Ok(None),
            }
        });
        for (vol, want, asks) in [
            ("there", Some(true), 1),
            ("none", Some(false), 1),
            // An error is not an answer, and is not remembered.
            ("error", None, 3),
            ("panic", None, 3),
        ] {
            let before = asked.load(Ordering::SeqCst);
            for _ in 0..3 {
                assert_eq!(owners.exists(test_id(vol)), want, "{vol}");
            }
            assert_eq!(asked.load(Ordering::SeqCst) - before, asks, "{vol}");
        }
        let state = owners.state.lock().unwrap();
        assert_eq!((state.running, state.strangers), (0, 0));
    }

    /// Invented filehandles leave room for the volumes that have a junction,
    /// while the store hangs and in what is remembered.
    #[test]
    fn invented_handles_do_not_push_others_out() {
        let invented = |n: u64| VolumeId(u128::from(n + 1).to_be_bytes());
        let hangs = Arc::new((Mutex::new(true), Condvar::new()));
        let asked = Arc::new(Mutex::new(Vec::new()));
        let (h, a) = (Arc::clone(&hangs), Arc::clone(&asked));
        let owners = owners_with(move |vol, _| {
            a.lock().unwrap().push(vol);
            if vol == test_id("real") {
                return Ok(Some((1, "n1".into())));
            }
            drop(h.1.wait_while(h.0.lock().unwrap(), |h| *h).unwrap());
            Ok(None)
        });
        std::thread::scope(|s| {
            for n in 0..100 {
                let owners = &owners;
                s.spawn(move || assert_eq!(owners.exists(invented(n)), None));
            }
        });
        assert_eq!(asked.lock().unwrap().len(), MAX_STRANGERS);
        let found = owners.locate(test_id("real"), true, FRESH);
        assert_eq!(found.as_deref(), Some("n1"));
        *hangs.0.lock().unwrap() = false;
        hangs.1.notify_all();
        while owners.state.lock().unwrap().strangers > 0 {
            std::thread::sleep(Duration::from_millis(5));
        }

        let mut state = owners.state.lock().unwrap();
        for n in 0..MAX_REMEMBERED as u64 {
            let none = Known {
                asked: Some(Instant::now()),
                ..Known::default()
            };
            state.volumes.insert(invented(n), none);
        }
        drop(state);
        assert_eq!(owners.exists(invented(u64::MAX - 1)), Some(false));
        let state = owners.state.lock().unwrap();
        assert!(state.volumes.len() < 10 && state.volumes.contains_key(&test_id("real")));
    }

    #[test]
    fn a_name_that_resolves_later() {
        let (w, owners) = World::new(&[("n2", "")]);
        for _ in 0..3 {
            assert_eq!(ask(&owners, "n2/a"), None, "clients wait for n2");
            // Not asked again at every retry of a client.
            assert_eq!(ask(&owners, "n2/a"), None);
            std::thread::sleep(RETRY * 2);
        }
        let asked = w.asked("n2");
        assert!((2..=6).contains(&asked), "{asked}");
        let notes = w.notes.lock().unwrap().clone();
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert!(notes[0].starts_with("node n2: no usable address"));
        w.name("n2", "10.0.0.2");
        ask_until(&owners, "n2/a", "10.0.0.2");
        // Found, it is not looked up for every request or volume.
        let asked = w.asked("n2");
        for v in ["n2/a", "n2/b", "n2/c"] {
            assert_eq!(ask(&owners, v).as_deref(), Some("10.0.0.2"));
        }
        assert_eq!(w.asked("n2"), asked);
    }

    /// The name service fails for a while. An address stays in use for the
    /// session it was found for, and for no other.
    #[test]
    fn an_address_outlives_a_failed_look_up() {
        let (w, owners) = World::new(&[("n2", "10.0.0.2")]);
        assert_eq!(ask(&owners, "n2/a").as_deref(), Some("10.0.0.2"));
        w.name("n2", "");
        for i in 1..=2 {
            expire(&owners);
            assert_eq!(ask(&owners, "n2/a").as_deref(), Some("10.0.0.2"));
            settle(&owners);
            assert_eq!(w.asked("n2"), 1 + i);
        }
        let start = Instant::now();
        while w.notes.lock().unwrap().is_empty() && start.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(5));
        }
        let notes = w.notes.lock().unwrap().clone();
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert!(notes[0].contains("10.0.0.2 stays in use"));
        // It has moved, and the name works again.
        w.name("n2", "10.0.0.3");
        expire(&owners);
        ask_until(&owners, "n2/a", "10.0.0.3");

        // The node starts again elsewhere: looked up at once.
        w.name("n2", "10.0.0.4");
        assert_eq!(ask(&owners, "n2/a").as_deref(), Some("10.0.0.3"));
        w.start("n2", 2);
        assert_eq!(ask(&owners, "n2/a").as_deref(), Some("10.0.0.4"));
        // And again, and nobody knows where.
        w.name("n2", "");
        w.start("n2", 3);
        assert_eq!(ask(&owners, "n2/a"), None);
        assert_eq!(w.notes.lock().unwrap().len(), 1, "once a minute");
    }

    /// The name service hangs for some nodes. It costs a connection a second
    /// once, and the other nodes nothing.
    #[test]
    fn a_name_service_that_hangs() {
        let (w, owners) = World::new(&[("n2", ""), ("n3", "10.0.0.3"), ("n4", "10.0.0.4")]);
        assert_eq!(ask(&owners, "n3/a").as_deref(), Some("10.0.0.3"));
        w.hang(&["n2", "n3"]);
        let start = Instant::now();
        assert_eq!(ask(&owners, "n2/a"), None);
        let first = start.elapsed();
        assert!(first >= LOOKUP_WAIT / 2 && first < LOOKUP_WAIT * 3);

        // More volumes of n2 than there may be look-ups. Each is only asked of
        // the store.
        let start = Instant::now();
        for i in 0..MAX_LOOKUPS * 2 {
            assert_eq!(ask(&owners, &format!("n2/{i}")), None);
        }
        assert_eq!(ask(&owners, "n4/a").as_deref(), Some("10.0.0.4"));
        assert_eq!(ask(&owners, "n3/b").as_deref(), Some("10.0.0.3"));
        assert!(start.elapsed() < LOOKUP_WAIT, "{:?}", start.elapsed());
        assert_eq!(w.asked("n2"), 1);

        // A known address stays in use while its repeat hangs, and nobody
        // waits.
        expire(&owners);
        let start = Instant::now();
        for v in ["n3/a", "n3/b", "n3/c"] {
            assert_eq!(ask(&owners, v).as_deref(), Some("10.0.0.3"));
        }
        assert!(start.elapsed() < LOOKUP_WAIT / 2, "{:?}", start.elapsed());
        w.wait_asked("n3", 2);

        // n2 starts again while a look-up hangs. The one for its new session
        // does not wait for it, and the answer of the old one does not count.
        w.name("n2", "10.0.0.2");
        w.hang(&["n3"]);
        ask_until(&owners, "n2/a", "10.0.0.2");
        w.hang(&["n2", "n3"]);
        expire(&owners);
        let asked = w.asked("n2");
        assert_eq!(ask(&owners, "n2/a").as_deref(), Some("10.0.0.2"));
        w.wait_asked("n2", asked + 1);
        w.name("n2", "10.0.0.5");
        w.start("n2", 2);
        assert_eq!(ask(&owners, "n2/a"), None);
        let (asked, start) = (w.asked("n2"), Instant::now());
        assert_eq!(ask(&owners, "n2/a"), None);
        assert!(start.elapsed() < LOOKUP_WAIT / 2, "{:?}", start.elapsed());
        assert_eq!(w.asked("n2"), asked);
        // The old one ends last.
        w.hang(&["n2=10.0.0.2", "n3"]);
        ask_until(&owners, "n2/a", "10.0.0.5");
        w.hang(&[]);
        settle(&owners);
        assert_eq!(ask(&owners, "n2/a").as_deref(), Some("10.0.0.5"));
        assert_eq!(owners.state.lock().unwrap().running, 0);
    }

    /// It hangs for more nodes than there may be look-ups.
    #[test]
    fn many_names_that_hang() {
        let many: Vec<String> = (0..MAX_LOOKUPS * 2).map(|i| format!("h{i}")).collect();
        let mut nodes = vec![("n3", "10.0.0.3")];
        nodes.extend(many.iter().map(|n| (n.as_str(), "10.0.1.1")));
        let (w, owners) = World::new(&nodes);
        assert_eq!(ask(&owners, "n3/a").as_deref(), Some("10.0.0.3"));
        let names: Vec<&str> = many.iter().map(String::as_str).collect();
        w.hang(&names);
        std::thread::scope(|s| {
            for n in &many {
                let owners = &owners;
                s.spawn(move || assert_eq!(ask(owners, &format!("{n}/a")), None));
            }
        });
        assert_eq!(owners.state.lock().unwrap().resolving, MAX_LOOKUPS);
        // Whoever serves a volume is still found, and sent to if known.
        expire(&owners);
        let start = Instant::now();
        assert_eq!(ask(&owners, "n3/b").as_deref(), Some("10.0.0.3"));
        assert!(start.elapsed() < LOOKUP_WAIT / 2, "{:?}", start.elapsed());
        w.hang(&[]);
        for n in &many {
            ask_until(&owners, &format!("{n}/a"), "10.0.1.1");
        }
    }

    #[test]
    fn a_look_up_that_panics_ends() {
        let find = |_: VolumeId, _| Ok(Some((1, "n2".to_string())));
        let resolve = |_: &str| panic!("on purpose");
        let owners = Owners::new(find, |_| Some(1), resolve, |_| {}, FRESH, RETRY);
        let owners = Arc::new(owners);
        assert_eq!(ask(&owners, "n2/a"), None);
        let find = |_: VolumeId, _| panic!("on purpose");
        let none = Owners::new(find, |_| Some(1), |_| String::new(), |_| {}, FRESH, RETRY);
        let none = Arc::new(none);
        assert_eq!(ask(&none, "n2/a"), None);
        for o in [owners, none] {
            let state = o.state.lock().unwrap();
            assert_eq!((state.running, state.resolving), (0, 0));
        }
    }
}
