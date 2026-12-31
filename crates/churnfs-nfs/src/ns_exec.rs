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
//! referred too.
//!
//! The namespace state never reaches the engine: while the current
//! filehandle is the root or an absent volume, `Session::cfh` is
//! `None` and the operation is answered here.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;

use super::{OpResult, Session};
use crate::nfs4::*;
use crate::xdr::Writer;

/// One junction of the namespace root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NsJunction {
    pub name: String,
    pub volume: String,
    pub uuid: [u8; 16],
}

/// What a node knows about the cluster's namespace; the node's agent
/// keeps it current. Which volume the node serves itself is in
/// [`Shared::slots`](super::Shared::slots).
pub struct ClusterView {
    /// Identifies the namespace root handle (the same on every node).
    pub ns_uuid: [u8; 16],
    junctions: RwLock<Vec<NsJunction>>,
    /// None: other nodes' volumes are never referred (tests).
    owners: Option<Arc<Owners>>,
    /// Change attribute of the root: bumped with the junction table.
    change: std::sync::atomic::AtomicU64,
    started_secs: u64,
}

/// `(volume, from)` to the newest manifest's generation and the node it says
/// serves the volume, looking at generations from `from` on. None: there is no
/// manifest there.
type Find = dyn Fn(&str, u64) -> io::Result<Option<(u64, String)>> + Send + Sync;

/// The address of a node, or None if clients must not be sent there.
type Address = dyn Fn(&str) -> Option<String> + Send + Sync;

/// Finds out where a volume is served, when a client asks, and remembers it
/// for a short time.
///
/// Every answer is a hint. The node a client is sent to refers it on if it
/// does not serve the volume, and whether a node may serve is decided by its
/// own checks of the manifest log, which never look here. So an old answer
/// costs a client one more referral or a delay.
///
/// The request to the store is made by a thread, and the caller waits for it
/// only briefly: all requests of a client share a connection and are answered
/// in order, those for a volume served here included.
pub struct Owners {
    find: Box<Find>,
    address: Box<Address>,
    /// How long an answer is used.
    fresh: Duration,
    /// The same for an answer that names nobody clients can be sent to.
    retry: Duration,
    state: Mutex<Remembered>,
    /// A look-up has ended.
    arrived: Condvar,
}

#[derive(Default)]
struct Remembered {
    volumes: HashMap<[u8; 16], Known>,
    /// Look-ups under way.
    running: usize,
}

/// What is known about one volume.
#[derive(Default)]
struct Known {
    /// Where the next look-up starts to list. Not a proof of anything: the
    /// log is trimmed from the lowest entry on and never loses the newest,
    /// so a listing from any older generation finds it.
    generation: u64,
    node: Option<String>,
    /// When the request that found `node` was sent.
    asked: Option<Instant>,
    /// Since when a look-up is under way.
    running: Option<Instant>,
}

/// How long a request waits for a look-up that has just been started.
const LOOKUP_WAIT: Duration = Duration::from_secs(1);

/// Look-ups under way at once, in all.
const MAX_LOOKUPS: usize = 32;

/// Volumes remembered at once.
const MAX_REMEMBERED: usize = 10_000;

impl Owners {
    pub fn new(
        find: impl Fn(&str, u64) -> io::Result<Option<(u64, String)>> + Send + Sync + 'static,
        address: impl Fn(&str) -> Option<String> + Send + Sync + 'static,
        fresh: Duration,
        retry: Duration,
    ) -> Self {
        Self {
            find: Box::new(find),
            address: Box::new(address),
            fresh,
            retry,
            state: Mutex::default(),
            arrived: Condvar::new(),
        }
    }

    /// What is remembered about a volume, not older than `max_age`. None: it
    /// has to be looked up. Some(None): nobody to send clients to for now.
    fn recall(&self, known: Option<&Known>, max_age: Duration) -> Option<Option<String>> {
        let known = known?;
        let age = known.asked?.elapsed();
        // Asked every time: the node may have left the table meanwhile.
        let address = known.node.as_deref().and_then(|n| (self.address)(n));
        let keep = match address {
            Some(_) => max_age,
            None => self.retry,
        };
        (age < keep).then_some(address)
    }

    /// The address remembered for `j`, without a request.
    fn remembered(&self, j: &NsJunction) -> Option<String> {
        let state = self.state.lock().unwrap();
        self.recall(state.volumes.get(&j.uuid), self.fresh * 2)?
    }

    /// The address where `j` is served, by an answer not older than
    /// `max_age`. None: nobody serves it, or the store did not answer in time.
    fn locate(self: &Arc<Self>, j: &NsJunction, max_age: Duration) -> Option<String> {
        let mut state = self.state.lock().unwrap();
        let known = state.volumes.get(&j.uuid);
        if let Some(address) = self.recall(known, max_age) {
            return address;
        }
        let since = match known.and_then(|k| k.running) {
            Some(since) => since,
            None => self.start(&mut state, j)?,
        };
        // Counted from its start: a store that hangs holds up a connection
        // once, not at every retry of the client.
        let left = LOOKUP_WAIT.saturating_sub(since.elapsed());
        let (state, _) = self
            .arrived
            .wait_timeout_while(state, left, |s| {
                s.volumes.get(&j.uuid).is_some_and(|k| k.running.is_some())
            })
            .unwrap();
        self.recall(state.volumes.get(&j.uuid), max_age)?
    }

    /// Start a look-up. None if there are too many.
    fn start(self: &Arc<Self>, state: &mut Remembered, j: &NsJunction) -> Option<Instant> {
        if state.running >= MAX_LOOKUPS {
            return None;
        }
        if state.volumes.len() >= MAX_REMEMBERED && !state.volumes.contains_key(&j.uuid) {
            let recent = |k: &Known| k.asked.is_some_and(|t| t.elapsed() < self.fresh * 2);
            state
                .volumes
                .retain(|_, k| k.running.is_some() || recent(k));
            if state.volumes.len() >= MAX_REMEMBERED {
                state.volumes.retain(|_, k| k.running.is_some());
            }
        }
        let known = state.volumes.entry(j.uuid).or_default();
        let (since, from) = (Instant::now(), known.generation);
        let (me, volume, uuid) = (Arc::clone(self), j.volume.clone(), j.uuid);
        std::thread::Builder::new()
            .name("find-owner".into())
            .spawn(move || {
                let mut lookup = Lookup {
                    owners: &me,
                    uuid,
                    found: None,
                };
                let asked = Instant::now();
                let found = match (me.find)(&volume, from) {
                    // Another volume of that name, or a log that was restored.
                    Ok(None) if from > 0 => (me.find)(&volume, 0),
                    r => r,
                };
                lookup.found = found.ok().map(|f| (asked, f));
            })
            .ok()?;
        known.running = Some(since);
        state.running += 1;
        Some(since)
    }
}

/// A look-up under way. Dropping it ends it, also after a panic.
struct Lookup<'a> {
    owners: &'a Owners,
    uuid: [u8; 16],
    /// When it was asked and the answer. None: no answer.
    found: Option<(Instant, Option<(u64, String)>)>,
}

impl Drop for Lookup<'_> {
    fn drop(&mut self) {
        let mut state = self.owners.state.lock().unwrap();
        state.running -= 1;
        let known = state.volumes.entry(self.uuid).or_default();
        known.running = None;
        if let Some((asked, found)) = self.found.take() {
            let (generation, node) = found.map_or((0, None), |(g, n)| (g, Some(n)));
            known.generation = generation;
            known.node = node;
            known.asked = Some(asked);
        }
        self.owners.arrived.notify_all();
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
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        Self {
            ns_uuid,
            junctions: RwLock::new(Vec::new()),
            owners: None,
            change: std::sync::atomic::AtomicU64::new(now),
            started_secs: now,
        }
    }

    /// Replace the junction table (sorted by name).
    pub fn set_junctions(&self, mut js: Vec<NsJunction>) {
        js.sort_by(|a, b| a.name.cmp(&b.name));
        let mut cur = self.junctions.write().unwrap();
        if *cur != js {
            *cur = js;
            self.change
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    pub fn junctions(&self) -> Vec<NsJunction> {
        self.junctions.read().unwrap().clone()
    }

    fn by_name(&self, name: &[u8]) -> Option<NsJunction> {
        self.junctions
            .read()
            .unwrap()
            .iter()
            .find(|j| j.name.as_bytes() == name)
            .cloned()
    }

    fn by_uuid(&self, uuid: &[u8; 16]) -> Option<NsJunction> {
        self.junctions
            .read()
            .unwrap()
            .iter()
            .find(|j| &j.uuid == uuid)
            .cloned()
    }

    /// The address of the node that serves an absent volume, looked up if
    /// need be. None while nobody serves it.
    fn locate(&self, j: &NsJunction) -> Option<String> {
        let owners = self.owners.as_ref()?;
        owners.locate(j, owners.fresh)
    }

    /// The same for the request that follows a referral. It also takes an
    /// answer that was fresh a moment ago, for the LOOKUP before it.
    fn locate_again(&self, j: &NsJunction) -> Option<String> {
        let owners = self.owners.as_ref()?;
        owners.locate(j, owners.fresh * 2)
    }

    /// The same for a listing: only what is remembered.
    fn remembered(&self, j: &NsJunction) -> Option<String> {
        self.owners.as_ref()?.remembered(j)
    }
}

fn fsid_of(uuid: &[u8; 16]) -> (u64, u64) {
    (
        u64::from_be_bytes(uuid[..8].try_into().unwrap()),
        u64::from_be_bytes(uuid[8..].try_into().unwrap()),
    )
}

/// The fileid of a junction in the root directory: stable, never 1
/// (the root's own) or 0.
fn junction_fileid(uuid: &[u8; 16]) -> u64 {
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
                    if !slot.serving() {
                        return Some(OpResult::err(OP_PUTFH, NFS4ERR_DELAY));
                    }
                    return None;
                }
                if cl.by_uuid(&uuid).is_some() {
                    self.enter_ns(NsFh::Absent(uuid));
                    return Some(OpResult::ok(OP_PUTFH, Vec::new()));
                }
                return Some(OpResult::err(OP_PUTFH, NFS4ERR_STALE));
            }
            Op::SaveFh => {
                self.ns_saved = self.ns_cfh;
                return None;
            }
            Op::RestoreFh => {
                if let Some(ns) = self.ns_saved {
                    self.enter_ns(ns);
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
            | Op::Illegal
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
                _ => OpResult::err(opnum, NFS4ERR_MOVED),
            }),
            None => {
                // Inside a volume served here.
                if matches!(op, Op::LookupP) && self.cfh == Some(super::Fh::Live(ROOT_INO)) {
                    self.enter_ns(NsFh::Root);
                    return Some(OpResult::ok(OP_LOOKUPP, Vec::new()));
                }
                if self.slot.as_ref().is_some_and(|s| !s.serving()) {
                    return Some(OpResult::err(opnum, NFS4ERR_DELAY));
                }
                None
            }
        }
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
                let Some(j) = cl.by_name(name) else {
                    return OpResult::err(OP_LOOKUP, NFS4ERR_NOENT);
                };
                if let Some(slot) = self.shared.slots.get(&j.uuid) {
                    if !slot.serving() {
                        return OpResult::err(OP_LOOKUP, NFS4ERR_DELAY);
                    }
                    self.set_fh(slot, super::Fh::Live(ROOT_INO));
                } else {
                    // Nobody to refer to yet (placement or a takeover under
                    // way). Say so now and not only at the fs_locations
                    // GETATTR of the referral: every client retries a LOOKUP
                    // that is delayed, not every one that GETATTR.
                    if cl.locate(&j).is_none() {
                        return OpResult::err(OP_LOOKUP, NFS4ERR_DELAY);
                    }
                    self.ns_cfh = Some(NsFh::Absent(j.uuid));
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
            Op::Open { .. } => OpResult::err(opnum, NFS4ERR_ISDIR),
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
        let change = cl.change.load(std::sync::atomic::Ordering::Relaxed);
        FileAttrs {
            ftype: NF4DIR,
            size: 4096,
            fileid: ROOT_INO,
            mode: 0o555,
            nlink: 2 + cl.junctions().len() as u32,
            fsid_major,
            fsid_minor,
            fh: ns_fh_bytes(&cl.ns_uuid).to_vec(),
            uid: 0,
            gid: 0,
            atime: cl.started_secs,
            mtime: change,
            ctime: change,
            change,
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
    fn junction_attrs(
        &self,
        cl: &ClusterView,
        j: &NsJunction,
        server: Option<String>,
    ) -> FileAttrs {
        let (fsid_major, fsid_minor) = fsid_of(&j.uuid);
        let change = cl.change.load(std::sync::atomic::Ordering::Relaxed);
        FileAttrs {
            ftype: NF4DIR,
            size: 4096,
            fileid: junction_fileid(&j.uuid),
            mode: 0o755,
            nlink: 2,
            fsid_major,
            fsid_minor,
            fh: FileHandle {
                fs_uuid: j.uuid,
                inode: ROOT_INO,
                gen: 0,
            }
            .to_bytes()
            .to_vec(),
            uid: 0,
            gid: 0,
            atime: cl.started_secs,
            mtime: change,
            ctime: change,
            change,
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

    fn ns_absent_getattr(&self, cl: &ClusterView, uuid: &[u8; 16], mask: &AttrMask) -> OpResult {
        // As knfsd does: a request that names fs_locations or
        // rdattr_error gets just the attributes an absent filesystem has
        // (Linux asks its whole set plus fs_locations when it follows a
        // referral); any other request is NFS4ERR_MOVED.
        let extra = (0..64u32).any(|a| mask.wants(a) && !ABSENT_ATTRS.contains(&a));
        if extra && !mask.wants(FATTR4_FS_LOCATIONS) && !mask.wants(FATTR4_RDATTR_ERROR) {
            return OpResult::err(OP_GETATTR, NFS4ERR_MOVED);
        }
        let Some(j) = cl.by_uuid(uuid) else {
            return OpResult::err(OP_GETATTR, NFS4ERR_STALE);
        };
        let server = mask
            .wants(FATTR4_FS_LOCATIONS)
            .then(|| cl.locate_again(&j))
            .flatten();
        let attrs = self.junction_attrs(cl, &j, server);
        if mask.wants(FATTR4_FS_LOCATIONS) && attrs.fs_locations.is_none() {
            // Nobody serves it right now (a takeover is under way).
            return OpResult::err(OP_GETATTR, NFS4ERR_DELAY);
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
        let start = if cookie == 0 {
            0
        } else {
            (cookie - 2) as usize
        };
        let js = cl.junctions();
        let mut w = Writer::new();
        w.u64(0); // cookieverf
        let mut used: u32 = 16;
        let max = maxcount.min(1024 * 1024);
        let mut emitted = 0;
        let mut eof = true;
        for (idx, j) in js.iter().enumerate().skip(start) {
            let mut ew = Writer::new();
            ew.u64((idx + 3) as u64);
            ew.opaque(j.name.as_bytes());
            let attrs = self.junction_attrs(cl, j, cl.remembered(j));
            if self.shared.slots.get(&j.uuid).is_some() {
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
