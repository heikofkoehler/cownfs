//! NFSv4 TCP server: COMPOUND execution against the engine.
//! Single-connection (`serve_listener`) or thread-per-connection
//! (`serve_concurrent`) serving; filesystem and NFSv4 state are shared.
//!
//! R4 lock-poison policy: server locks use `lock_recover()` instead of
//! `lock().unwrap()`. If a worker thread panics while holding a lock, the
//! lock becomes poisoned; `lock_recover()` logs a warning and recovers the
//! inner value via `PoisonError::into_inner()`, allowing the server to
//! continue serving (availability over fail-fast). The R4 stale-NodeId fix
//! (returning `Corrupt` instead of panicking) is the primary mechanism to
//! avoid poisoning; this is defense-in-depth.

use std::cell::Cell;
use std::collections::HashMap;
use std::net::IpAddr;
use std::os::fd::RawFd;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLockReadGuard, RwLockWriteGuard};

use churnfs_core::engine::{
    Fs, FsError, Inode, OnFailed, FTYPE_DIR, FTYPE_FILE, ROOT_INO, XATTR_FILE,
};
use churnfs_core::store::StoreError;
use churnfs_core::wanted::Wanted;
use churnfs_object::{ObjectVolume, VolumeId};

use crate::drc::{Claim, ReplyCache};
use crate::exports::ExportRule;
use crate::local_log::LocalReplies;
use crate::nfs4::{
    AnyFileHandle, AttrMask, NfsError, OpResult, FATTR4_MODE, NFS4ERR_ACCESS, NFS4ERR_BADNAME,
    NFS4ERR_DELAY, NFS4ERR_DQUOT, NFS4ERR_EXIST, NFS4ERR_FBIG, NFS4ERR_INVAL, NFS4ERR_IO,
    NFS4ERR_ISDIR, NFS4ERR_NAMETOOLONG, NFS4ERR_NOENT, NFS4ERR_NOFILEHANDLE, NFS4ERR_NOSPC,
    NFS4ERR_NOTDIR, NFS4ERR_NOTSUPP, NFS4ERR_RESOURCE, NFS4ERR_ROFS, NFS4ERR_SERVERFAULT,
    NFS4ERR_STALE,
};
use crate::perm::{self, Cred};
use crate::rpc::RpcError;
use crate::slot::{FileKey, Slots, VolumeSlot};
use crate::state::{Ended, InUse, StateManager};
use crate::xdr::{Writer, XdrError};
use churnfs_core::engine::SetAttrs;

mod admin;
mod budget;
mod commit_loop;
mod conn;
mod exec;
mod ops_names;
mod ops_open;
mod ops_read;
mod ops_write;
mod outbox;
mod readdir;
mod snapshots;
mod waiting;

pub use admin::{serve_metrics, serve_metrics_until};
pub use commit_loop::{ON_DEMAND, PARKED};
pub use conn::{
    connections_for_files, connections_for_maps, limit_heaps, memory_maps, raise_open_files, serve,
    serve_concurrent, serve_concurrent_until, serve_listener, serve_listener_until, ConnStats,
    DEFAULT_MAX_CONNECTIONS,
};

pub(crate) use conn::op_name;

use commit_loop::start_sync_thread;

/// R4: recover from a poisoned mutex instead of panicking.
/// If a worker thread panicked while holding the lock, log a warning and
/// continue with the inner value (availability over fail-fast).
pub fn lock_recover<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(poisoned) => {
            eprintln!("WARNING: mutex poisoned, recovering (R4 policy)");
            poisoned.into_inner()
        }
    }
}

#[derive(Debug)]
pub enum ServerError {
    Io(std::io::Error),
    Rpc(RpcError),
    Nfs(NfsError),
    Fs(FsError),
}

impl From<std::io::Error> for ServerError {
    fn from(e: std::io::Error) -> Self {
        ServerError::Io(e)
    }
}
impl From<RpcError> for ServerError {
    fn from(e: RpcError) -> Self {
        ServerError::Rpc(e)
    }
}
impl From<NfsError> for ServerError {
    fn from(e: NfsError) -> Self {
        ServerError::Nfs(e)
    }
}
impl From<FsError> for ServerError {
    fn from(e: FsError) -> Self {
        ServerError::Fs(e)
    }
}
impl From<XdrError> for ServerError {
    fn from(e: XdrError) -> Self {
        ServerError::Nfs(NfsError::Xdr(e))
    }
}

/// Decode an XDR-string fattr value (u32 length + bytes + padding) to &str.
/// The raw value captured by `parse_fattr` includes the framing, so callers
/// must strip it before interpreting the text.
fn fattr_str(val: &[u8]) -> Option<&str> {
    if val.len() < 4 {
        return None;
    }
    let len = u32::from_be_bytes(val[..4].try_into().ok()?) as usize;
    let bytes = val.get(4..4 + len)?;
    std::str::from_utf8(bytes).ok()
}

/// Map engine errors to NFS4 status codes.
fn fs_to_nfs(e: FsError) -> u32 {
    // The store does not answer: the client shall ask again.
    if e.is_outage() {
        return NFS4ERR_DELAY;
    }
    match e {
        FsError::NotFound => NFS4ERR_NOENT,
        FsError::NotDir => NFS4ERR_NOTDIR,
        FsError::NotFile => NFS4ERR_ISDIR,
        FsError::NotEmpty => NFS4ERR_NOTSUPP,
        FsError::AlreadyExists => NFS4ERR_EXIST,
        FsError::BadName => NFS4ERR_INVAL,
        FsError::NoSpace => NFS4ERR_NOSPC,
        FsError::Invalid(_) => NFS4ERR_INVAL,
        // What was read is damaged, or a disk fails.
        FsError::Store(_) => NFS4ERR_IO,
        FsError::Corrupt(_) => NFS4ERR_IO,
        FsError::BitmapCorrupt => NFS4ERR_IO,
        // Injected faults (P7/T9) simulate disk I/O failures; map to IO
        // so fault-injection tests observe the production error path.
        FsError::InjectedFault(_) => NFS4ERR_IO,
        FsError::QuotaExceeded => NFS4ERR_DQUOT,
        FsError::FileTooBig => NFS4ERR_FBIG,
        // R6: another node has the volume. This process ends soon, and the
        // client finds the new owner when it asks again.
        FsError::Fenced => NFS4ERR_DELAY,
        // The server binary exits before anyone sees this one.
        FsError::HalfApplied(_) => NFS4ERR_SERVERFAULT,
        // The client shall ask again. A commit is on its way.
        FsError::Later(_) => NFS4ERR_DELAY,
        // A flag this version does not know: it may read, not write.
        FsError::IncompatibleFeature(_) => NFS4ERR_ROFS,
        FsError::ReadOnly => NFS4ERR_ROFS,
        // P0: image locked by another writer.
        FsError::Locked(_) => NFS4ERR_SERVERFAULT,
    }
}

/// So often a request that only reads runs without waiting for the store under
/// the lock. Each time it gets at least one block further, and a few times are
/// enough unless others change what it reads all the time. After that it
/// waits under the lock, so that it ends.
const LOOKS: usize = 64;

/// The same for a request that changes something. It needs more for a large
/// file to delete: each time gets a limited number of blocks.
const CHANGES: usize = 128;

/// Server state shared across all connections: the served volume and the
/// NFSv4 client/open/lock table (leases, open owners, byte-range locks).
/// `cfh`/`saved_fh` stay per-connection inside [`Session`].
#[derive(Clone)]
pub struct Shared {
    /// The volumes served here: one, or none on a cluster node that owns no
    /// volume.
    pub slots: Arc<Slots>,
    /// See [`Shared::set_on_half_applied`].
    on_half_applied: Arc<OnceLock<OnFailed>>,
    pub state: Arc<StateManager>,
    /// NFSv4.1 client/session/slot table (exactly-once semantics).
    pub sessions: Arc<Mutex<crate::sessions::SessionTable>>,
    /// pNFS layout table (single data server in v1).
    pub layouts: Arc<Mutex<crate::layouts::LayoutTable>>,
    /// Data server address for LAYOUTCOMMIT verification (e.g. "127.0.0.1:2060").
    /// None disables pNFS layouts (LAYOUTGET returns NOTSUPP).
    pub ds_addr: Option<String>,
    /// When true, mutating ops return NFS4ERR_ROFS. Used for read replicas.
    /// Flipped to false on standby promotion (§4.3 step 4).
    pub read_only: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// P0: image path for read-only reload. If set, a read-only server
    /// periodically checks for a newer on-disk generation and re-opens.
    pub image_path: Option<std::path::PathBuf>,
    /// Held while the filesystem of a read-only server is replaced or
    /// promoted, so that a reload cannot undo a promotion.
    replacing: Arc<Mutex<()>>,
    /// P0: throttles reload checks (max once per 5s).
    last_reload_check: std::sync::Arc<Mutex<std::time::Instant>>,
    /// NFSv4.0 referral table: directory inode -> list of targets.
    /// Empty disables referrals.
    pub referrals: Arc<crate::referrals::ReferralTable>,
    /// Admission-control overflow (§4.1 step 5): when at the client cap,
    /// LOOKUP on the root returns NFS4ERR_MOVED with this target, directing
    /// fresh mounts to a less-loaded server. None disables.
    pub overflow_addr: Option<String>,
    /// Metrics registry.
    pub metrics: Arc<crate::metrics::Metrics>,
    /// Throttling (per-client and per-file rate limits). Off unless replaced
    /// before serving.
    pub throttle: Arc<crate::throttle::Throttle>,
    /// The replies to the last changes, for clients that send them again.
    pub drc: Arc<ReplyCache>,
    /// Connections served at a time; more are closed at once. 0: no limit.
    pub max_connections: usize,
    /// How long requests that run may take to end when the server stops.
    pub drain_limit: std::time::Duration,
    /// How long the last commit may take when the server stops.
    pub last_commit_limit: std::time::Duration,
    /// The connections counted against `max_connections`.
    pub connections: Arc<ConnStats>,
    /// Keeps the replies that wait.
    settler: Arc<waiting::Settler>,
    /// txg sync interval in milliseconds (atomic so the sync thread sees updates).
    txg_interval_ms: Arc<std::sync::atomic::AtomicU64>,
    /// Which changes the log of this node may confirm.
    local: Arc<LocalReplies>,
    /// See [`Shared::set_metadata_sync`].
    metadata_sync: Arc<std::sync::atomic::AtomicBool>,
    /// Object volumes: `POST /handoff?to=<node>` on the metrics port
    /// starts a planned move (plan step 3b). Returns a message or an
    /// error. None: the endpoint answers 404.
    pub admin_handoff: Option<HandoffFn>,
    /// Cluster mode (plan phase 4): the namespace root every node
    /// serves, and where the volumes of other nodes are. None: a single
    /// volume at the root, as before.
    pub cluster: Option<Arc<ClusterView>>,
    /// Cluster mode: `POST /move?volume=<v>&to=<node>` on the admin port
    /// reassigns a volume. None: the endpoint answers 404.
    pub admin_move: Option<MoveFn>,
    /// The session of this node, for the admin port. None: it serves an image, or
    /// only reads.
    pub lease: Option<std::sync::Weak<churnfs_object::NodeLease>>,
    /// Cluster mode: the admin port of the node that clients reach at this
    /// address. None: no call is passed on to another node.
    pub admin_at: Option<Arc<dyn Fn(&str) -> String + Send + Sync>>,
    /// Calls for snapshots that are running.
    snapshot_calls: Arc<std::sync::atomic::AtomicUsize>,
    /// Called when the server begins to stop. Cluster mode: the node takes
    /// no volume any more.
    pub on_stop: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Bearer token every POST on the admin port needs. None: POST only on
    /// a loopback address.
    pub admin_token: Option<String>,
    /// Export rules, the first match wins (`--export`). Empty: every client
    /// may connect and write, and its root is root.
    pub exports: Arc<Vec<ExportRule>>,
}

/// See [`Shared::admin_move`].
pub type MoveFn = Arc<dyn Fn(&str, &str) -> Result<String, String> + Send + Sync>;

#[path = "../ns_exec.rs"]
mod ns_exec;
pub use ns_exec::{ns_uuid_for, ClusterView, Owners};

/// See [`Shared::admin_handoff`].
pub type HandoffFn = Arc<dyn Fn(&str) -> Result<String, String> + Send + Sync>;

/// createattrs decoded for OPEN/CREATE.
struct CreateAttrs {
    mode: u32,
    /// Raw OWNER and OWNER_GROUP values; parsed only when an object is made.
    owner: Option<Vec<u8>>,
    group: Option<Vec<u8>>,
    size: Option<u64>,
    /// Bits of the createattrs that were accepted (returned as attrset).
    attrset: AttrMask,
}

impl Shared {
    /// Drop this handle and wait up to `timeout` for the filesystem to
    /// close, i.e. for every other holder of its slot (serving threads, the
    /// txg sync thread mid-cycle) to let go. Once this returns `true` the
    /// image's exclusive-open lock is released and the image can be reopened.
    /// Stop the serving loop first (see [`serve_concurrent_until`]).
    pub fn close(self, timeout: std::time::Duration) -> bool {
        let weak: Vec<_> = self.slots.all().iter().map(Arc::downgrade).collect();
        drop(self);
        let start = std::time::Instant::now();
        while weak.iter().any(|w| w.strong_count() > 0) {
            if start.elapsed() > timeout {
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        true
    }

    pub fn new(fs: Fs) -> Self {
        Self::build(fs, None, false, None, Arc::default())
    }

    /// Like [`Shared::new`], for an object volume: `volume` says whether it
    /// is still owned here.
    pub fn new_volume(fs: Fs, volume: Arc<ObjectVolume>) -> Self {
        Self::new_volume_with(fs, volume, Arc::default())
    }

    /// Like [`Shared::new_volume`], and `local` may confirm changes.
    pub fn new_volume_with(fs: Fs, volume: Arc<ObjectVolume>, local: Arc<LocalReplies>) -> Self {
        Self::build(fs, Some(volume), false, None, local)
    }

    /// Before the first volume is served ([`Self::make_slot`]).
    pub fn set_local_replies(&mut self, local: Arc<LocalReplies>) {
        self.local = local;
    }

    pub fn local_replies(&self) -> &Arc<LocalReplies> {
        &self.local
    }

    /// Does this server own volumes in a bucket, or will it, as a node of a
    /// cluster?
    fn uses_a_bucket(&self) -> bool {
        self.admin_move.is_some() || self.slots.all().iter().any(|s| s.volume().is_some())
    }

    pub fn new_read_only(fs: Fs, image_path: Option<std::path::PathBuf>) -> Self {
        Self::build(fs, None, true, image_path, Arc::default())
    }

    fn build(
        fs: Fs,
        volume: Option<Arc<ObjectVolume>>,
        read_only: bool,
        image_path: Option<std::path::PathBuf>,
        local: Arc<LocalReplies>,
    ) -> Self {
        let shared = Shared {
            slots: Arc::default(),
            on_half_applied: Arc::default(),
            txg_interval_ms: Arc::new(std::sync::atomic::AtomicU64::new(100)),
            local,
            metadata_sync: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            state: Arc::new(StateManager::new()),
            sessions: Arc::new(Mutex::new(crate::sessions::SessionTable::new())),
            layouts: Arc::new(Mutex::new(crate::layouts::LayoutTable::new())),
            ds_addr: None,
            read_only: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(read_only)),
            image_path,
            replacing: Arc::default(),
            last_reload_check: std::sync::Arc::new(Mutex::new(std::time::Instant::now())),
            referrals: Arc::new(crate::referrals::ReferralTable::new()),
            overflow_addr: None,
            metrics: crate::metrics::Metrics::new(),
            throttle: Arc::new(crate::throttle::Throttle::new(
                crate::throttle::ThrottleConfig::default(),
            )),
            drc: Arc::default(),
            max_connections: DEFAULT_MAX_CONNECTIONS,
            drain_limit: std::time::Duration::from_secs(30),
            last_commit_limit: std::time::Duration::from_secs(30),
            connections: Arc::default(),
            settler: Arc::default(),
            admin_handoff: None,
            cluster: None,
            admin_move: None,
            lease: None,
            admin_at: None,
            snapshot_calls: Arc::default(),
            on_stop: None,
            admin_token: None,
            exports: Arc::default(),
        };
        shared.state.health().log_missing();
        let slot = shared.make_slot(fs, volume);
        // The table is new, so there is room.
        let _ = shared.slots.insert(slot);
        // Grace is entered explicitly by the server binary (see
        // --grace-period-secs); in-process tests start without grace.
        shared
    }

    /// The one way to make a slot, in every mode: with the hook for
    /// half-applied changes and, unless this server is read-only, the
    /// thread that commits, and its changes go to the log of this node if that is
    /// ready. No request reaches the slot before it is in
    /// [`Shared::slots`]; the caller puts it there.
    pub fn make_slot(&self, mut fs: Fs, volume: Option<Arc<ObjectVolume>>) -> Arc<VolumeSlot> {
        if let Some(f) = self.on_half_applied.get() {
            fs.set_on_failed(Arc::clone(f));
        }
        fs.set_health(Arc::clone(self.state.health()));
        let interval = Arc::clone(&self.txg_interval_ms);
        let slot = VolumeSlot::new(fs, volume, interval, Arc::clone(&self.local));
        // Before the first change.
        slot.attach_log();
        let slot = Arc::new(slot);
        if !self.is_read_only() {
            start_sync_thread(&slot, self.state.health());
        }
        slot
    }

    /// Call `f` when a change fails halfway ([`Fs::set_on_failed`]), in the
    /// volumes served now and in all later ones. Set once, before serving.
    pub fn set_on_half_applied(&self, f: OnFailed) {
        let f = self.on_half_applied.get_or_init(|| f);
        for slot in self.slots.all() {
            slot.fs.write().unwrap().set_on_failed(Arc::clone(f));
        }
    }

    /// How many volumes this node of a cluster may serve, one unless this is
    /// called. Before its agent is made, which reads it from [`Slots::max`].
    pub fn set_max_volumes(&self, n: usize) {
        self.slots.set_max(n);
    }

    /// The only slot, for tests and the binary. Panics unless exactly one volume
    /// is served, so request handlers must not use it.
    pub fn slot(&self) -> Arc<VolumeSlot> {
        let all = self.slots.all();
        assert_eq!(all.len(), 1, "exactly one volume is served");
        Arc::clone(&all[0])
    }

    /// The volume of a server that has a single one, if it is there. None in a
    /// cluster, also if the node has only one just now: there a request says
    /// which one it means.
    pub(crate) fn single(&self) -> Option<Arc<VolumeSlot>> {
        if self.cluster.is_some() {
            return None;
        }
        let mut all = self.slots.all();
        all.pop().filter(|_| all.is_empty())
    }

    /// Serve `new` in place of what this read-only server serves now. If it
    /// has another uuid, the image or volume was replaced by another one,
    /// which gets its own slot. Does nothing once the server is promoted.
    pub fn follow(&self, new: Fs) {
        let _replacing = self.replacing.lock().unwrap();
        if !self.is_read_only() {
            return;
        }
        let Some(slot) = self.single() else {
            return;
        };
        if let Err(new) = slot.swap_fs(new) {
            self.slots.remove(&slot.uuid());
            let _ = self.slots.insert(self.make_slot(new, None));
        }
    }

    /// End the grace period of every volume served now (tests).
    pub fn exit_grace_period(&self) {
        for slot in self.slots.all() {
            self.state.end_grace(&slot.uuid());
        }
    }

    /// Begin a grace period of this length for every volume served now.
    pub fn enter_grace_period_for(&self, d: std::time::Duration) {
        for slot in self.slots.all() {
            self.state.begin_grace(&slot.uuid(), d, false, None);
        }
    }

    /// The same with the length of a lease.
    pub fn enter_grace_period(&self) {
        self.enter_grace_period_for(self.state.lease());
    }

    /// Begin the grace period of an object volume, before it is served.
    /// `refuse_locks`: its takeover may have lost changes and no grace period is
    /// complete since. Then locks are not given back, and the end of this one is
    /// recorded in the volume.
    pub fn begin_grace_of(
        &self,
        sink: &Arc<ObjectVolume>,
        length: std::time::Duration,
        refuse_locks: bool,
    ) {
        let weak = Arc::downgrade(sink);
        let ended: Option<Ended> = refuse_locks.then(|| {
            Box::new(move || {
                if let Some(sink) = weak.upgrade() {
                    sink.end_loss();
                }
            }) as Ended
        });
        let volume = sink.vol_id().0;
        self.state.begin_grace(&volume, length, refuse_locks, ended);
    }

    /// Set the txg sync interval (milliseconds): the longest wait of a
    /// change that no client waits for. The background thread sees it within
    /// a second. See also [`PARKED`] and [`ON_DEMAND`].
    pub fn set_txg_interval_ms(&self, ms: u64) {
        self.txg_interval_ms
            .store(ms, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether the reply to a change of names or attributes waits until the
    /// change is durable. It does unless this turns it off: then a crash takes
    /// back what was confirmed since the last commit.
    pub fn set_metadata_sync(&self, on: bool) {
        self.metadata_sync
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Set the server id in the stateids this server issues
    /// (docs/v40-state-partitioning.md §4.2); 0 keeps the random one. Must
    /// be called before the server accepts clients.
    pub fn set_server_id(&self, server_id: u32) {
        self.state.set_server_id(server_id);
    }

    /// The server id in the stateids of this instance. Never 0.
    pub fn server_id(&self) -> u32 {
        self.state.server_id()
    }

    /// Attach a data server address, enabling pNFS layouts.
    pub fn with_ds_addr(mut self, addr: String) -> Self {
        self.ds_addr = Some(addr);
        self
    }

    /// Attach a referral table, enabling NFSv4.0 referrals.
    pub fn with_referrals(mut self, table: crate::referrals::ReferralTable) -> Self {
        self.referrals = Arc::new(table);
        self
    }

    /// Set the admission-control overflow target (§4.1 step 5), as made by
    /// [`location`](crate::referrals::location).
    pub fn set_overflow_addr(&mut self, addr: String) {
        self.overflow_addr = Some(addr);
    }

    /// Promote a read-only standby to read-write (§4.3 step 4).
    /// Opens the newest generation of the image with its exclusive lock
    /// (fails if the primary still holds it — split-brain protection),
    /// enters a grace period so clients with unreplicated state can reclaim
    /// the tail, and flips to writable. On an error it stays a standby.
    pub fn promote(&self) -> Result<(), String> {
        let _replacing = self.replacing.lock().unwrap();
        if !self.is_read_only() {
            return Ok(());
        }
        let slot = self.single().ok_or("promote: no volume is served")?;
        let mut fs = slot.fs.write().unwrap();
        fs.promote().map_err(|e| format!("promote: {e:?}"))?;
        self.enter_grace_period();
        self.read_only
            .store(false, std::sync::atomic::Ordering::Relaxed);
        // A read-only server has no sync thread, and without one a COMMIT
        // waits without end and nothing written becomes durable.
        start_sync_thread(&slot, self.state.health());
        Ok(())
    }

    /// True if this server is read-only (standby / replica).
    pub fn is_read_only(&self) -> bool {
        self.read_only.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// P0: for read-only servers, check if the on-disk generation is newer
    /// than the in-memory one, and if so, re-open the image. Throttled to
    /// max once per 5 seconds. Called before handling requests.
    pub fn maybe_reload(&self) {
        if !self.read_only.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        let path = match &self.image_path {
            Some(p) => p.clone(),
            None => return,
        };
        // Throttle: max once per 5s.
        {
            let mut last = self.last_reload_check.lock().unwrap();
            if last.elapsed() < std::time::Duration::from_secs(5) {
                return;
            }
            *last = std::time::Instant::now();
        }
        // Read on-disk generation via a lightweight superblock open.
        // We use Fs::open which handles the full init; if the generation
        // hasn't changed, we drop it immediately (cheap: just superblock reads).
        let Some(slot) = self.single() else {
            return;
        };
        let current_gen = slot.fs.read().unwrap().generation();
        // Open a new Fs to check the on-disk generation. A read-only open
        // takes no exclusive lock, so this is safe on a live primary (a
        // plain Fs::open would collide with the lock and never reload).
        match churnfs_core::engine::Fs::open_read_only(&path) {
            Ok(new_fs) => {
                let new_gen = new_fs.generation();
                if new_gen > current_gen {
                    // New generation available; swap it in.
                    self.follow(new_fs);
                }
                // Else: drop new_fs, keep current.
            }
            Err(_) => {
                // If open fails (e.g., primary is writing), keep current.
            }
        }
    }
}

/// Run `f`, which only reads, without making others wait for the object store:
/// what is not in memory is fetched without the lock, and then `f` runs again
/// from the start, `looks` times at most. `lost` makes the error if that fails.
fn look_in<T, E>(
    slot: &VolumeSlot,
    metrics: &crate::metrics::Metrics,
    looks: usize,
    lost: impl Fn(FsError) -> E,
    f: impl Fn(&Fs) -> Result<T, E>,
) -> Result<T, E> {
    let mut wanted = Wanted::default();
    for _ in 0..looks {
        let fs = slot.fs.read().unwrap();
        let found = wanted.without_store(|| f(&fs));
        drop(fs);
        if wanted.is_empty() {
            return found;
        }
        metrics.read_again();
        let fetched = wanted.fetch();
        fetched.map_err(|e| lost(FsError::Store(StoreError::Io(e))))?;
    }
    metrics.read_under_lock();
    f(&slot.fs.read().unwrap())
}

/// The same for `f` that makes one change. See [`Session::change`].
fn change_in<T, E>(
    slot: &VolumeSlot,
    metrics: &crate::metrics::Metrics,
    tries: usize,
    lost: impl Fn(FsError) -> E,
    mut f: impl FnMut(&mut Fs) -> Result<T, E>,
) -> Result<T, E> {
    let mut wanted = Wanted::default();
    let mut large = None;
    for _ in 0..tries {
        let done = slot.fs.write().unwrap().try_change(&mut wanted, &mut f);
        if let Some(result) = done {
            if wanted.late() > 0 {
                metrics.change_under_lock();
            }
            return result;
        }
        if wanted.is_large() && large.is_none() {
            large = Some(slot.large_change());
        }
        if wanted.is_full() {
            break;
        }
        metrics.change_again();
        let fetched = wanted.fetch();
        fetched.map_err(|e| lost(FsError::Store(StoreError::Io(e))))?;
    }
    metrics.change_under_lock();
    wanted.at_hand(|| f(&mut slot.fs.write().unwrap()))
}

/// Per-connection COMPOUND execution state.
struct Session {
    shared: Shared,
    /// Current filehandle (None = none selected).
    cfh: Option<Fh>,
    /// The volume `cfh` is in: set exactly when `cfh` is. Only `set_fh`,
    /// `move_fh`, `clear_fh`, `reset_fhs`, SAVEFH and RESTOREFH change these
    /// two and the saved pair below.
    slot: Option<Arc<VolumeSlot>>,
    /// Cluster mode: the current filehandle is the namespace root or a
    /// volume this node does not serve (then `cfh` is None).
    ns_cfh: Option<ns_exec::NsFh>,
    ns_saved: Option<ns_exec::NsFh>,
    /// The absent volume in `ns_cfh` comes from a filehandle that the client
    /// has, and not from the name of a junction.
    by_handle: bool,
    /// This compound got the place of a volume that is served elsewhere. Its
    /// RENEW says that the client knows now (RFC 7530 §8), and renews nothing
    /// here.
    located: bool,
    /// The absent volumes of which the client has filehandles, and since when it
    /// asks for them here. See [`ns_exec::Asking`].
    asking: HashMap<VolumeId, ns_exec::Asking>,
    /// The compound has one operation.
    alone: bool,
    /// Saved filehandle (SAVEFH/RESTOREFH).
    saved_fh: Option<Fh>,
    /// The volume `saved_fh` is in.
    saved_slot: Option<Arc<VolumeSlot>>,
    /// v4.1 session ID from the compound's SEQUENCE (None in 4.0 mode).
    session41: Option<[u8; 16]>,
    /// Client address and port for audit logging.
    client_addr: String,
    /// Client address the limits go by.
    client_ip: IpAddr,
    /// The export rule this connection came in under.
    export: ExportRule,
    /// Caller of the current RPC.
    cred: Cred,
    /// The last compound got NFS4ERR_DELAY before it changed anything: the
    /// client sends it again, and it must run then.
    refused: bool,
    /// The descriptor of the connection, to see whether it is still open.
    peer: Option<RawFd>,
    /// The address at which the client reaches this server.
    server_ip: Option<IpAddr>,
    /// Close the connection instead of sending the reply: what the compound
    /// did may be lost, so the client must send it again.
    close: bool,
    /// An operation that may change something has begun in this compound.
    changed: bool,
    /// Everything this compound changed is durable.
    settled: bool,
    /// The log of the node confirmed a change of this compound, so the results
    /// need the owner of the volume all the same.
    ask_owner: bool,
    /// The last change of this compound was made, and waits for its commit.
    pending: Option<waiting::Ticket>,
    /// What the results of the last compound wait for. Only if
    /// [`Self::may_go_on`].
    unsettled: Option<waiting::Unsettled>,
    /// The current operation got NFS4ERR_DELAY because of its volume, and did
    /// nothing.
    kept_out: bool,
    /// This compound changes names or attributes ([`Session::hold_back`]).
    changes_names: bool,
    /// The volumes this compound has used.
    used: Vec<Arc<VolumeSlot>>,
    /// The client that last registered on this connection, or named itself or
    /// its state.
    client: Option<u64>,
    /// The clients that this compound has named. Their leases do not end before
    /// its reply may be sent.
    in_use: Vec<InUse>,
    /// The entry of the current RPC in [`Shared::drc`], if it gets one.
    claim: Option<Claim>,
    /// Bytes that READ, READDIR and READLINK may still put into the reply to
    /// this compound. The connection has memory for so many.
    room: Cell<usize>,
}

/// What a change did to the change attribute of its directory. Both values
/// are read under the write guard that made the change, so the reply may call
/// them atomic. A Linux client keeps what it knows of the directory if
/// `before` is the value it has, and takes `after` as the new one.
#[derive(Clone, Copy)]
struct ChangeInfo {
    before: u64,
    after: u64,
}

impl ChangeInfo {
    /// `before` was read under the caller's guard, which made the change to
    /// `dir` since then.
    fn since(before: u64, fs: &Fs, dir: u64) -> Result<Self, u32> {
        let after = fs.getattr(dir).map_err(fs_to_nfs)?.change;
        Ok(ChangeInfo { before, after })
    }

    /// change_info4 (RFC 7530 §2.2.10)
    fn encode(&self, w: &mut Writer) {
        w.bool(true); // atomic
        w.u64(self.before);
        w.u64(self.after);
    }
}

/// A filehandle: either a live filesystem inode, or a snapshot view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fh {
    /// Live filesystem inode.
    Live(u64),
    /// The virtual `.snapshots` directory.
    SnapshotsDir,
    /// An inode as of a snapshot (read-only).
    Snapshot { snap_id: u32, ino: u64 },
}

impl Session {
    fn new(shared: &Shared, addr: String, ip: IpAddr, export: ExportRule) -> Self {
        Session {
            shared: shared.clone(),
            cfh: None,
            slot: None,
            saved_fh: None,
            saved_slot: None,
            ns_cfh: None,
            ns_saved: None,
            by_handle: false,
            located: false,
            asking: HashMap::new(),
            alone: false,
            session41: None,
            client_addr: addr,
            client_ip: ip,
            export,
            cred: Cred::nobody(),
            refused: false,
            peer: None,
            server_ip: None,
            close: false,
            changed: false,
            settled: false,
            ask_owner: false,
            pending: None,
            unsettled: None,
            kept_out: false,
            changes_names: false,
            used: Vec::new(),
            client: None,
            in_use: Vec::new(),
            claim: None,
            room: Cell::new(usize::MAX),
        }
    }

    /// Make `fh` in the volume of `slot` the current filehandle.
    fn set_fh(&mut self, slot: Arc<VolumeSlot>, fh: Fh) {
        if !self.used.iter().any(|s| Arc::ptr_eq(s, &slot)) {
            self.used.push(Arc::clone(&slot));
        }
        self.cfh = Some(fh);
        self.slot = Some(slot);
        self.ns_cfh = None;
    }

    /// Go to another file of the current volume.
    fn move_fh(&mut self, fh: Fh) {
        debug_assert!(self.slot.is_some());
        self.cfh = Some(fh);
    }

    /// No current filehandle in a volume.
    fn clear_fh(&mut self) {
        self.cfh = None;
        self.slot = None;
    }

    /// Forget the current and the saved filehandle, and let go of their
    /// volumes.
    fn reset_fhs(&mut self) {
        self.clear_fh();
        self.saved_fh = None;
        self.saved_slot = None;
        self.ns_cfh = None;
        self.ns_saved = None;
        self.located = false;
        self.used.clear();
    }

    /// Has the client closed this connection, or does the server stop?
    fn hung_up(&self) -> bool {
        self.shared.state.health().stopping() || self.peer.is_some_and(conn::peer_gone)
    }

    /// Is it pointless to wait on, because the server stops, or the client
    /// closed the connection? It may come back on another one and send the
    /// request again. If that has an entry, it finds the first one, which has
    /// to go on then however long the client is away.
    fn nobody_waits(&self) -> bool {
        match self.claim {
            Some(_) => self.shared.state.health().stopping(),
            None => self.hung_up(),
        }
    }

    /// May this connection take the next request while the reply to this one
    /// waits? Not in an NFSv4.1 session, whose slot table gets the reply once
    /// the request has run. A session without a connection is a test.
    fn may_go_on(&self) -> bool {
        self.peer.is_some() && self.session41.is_none()
    }

    /// How much of `want` bytes may go into the reply. An error if nothing may.
    fn room_for(&self, want: usize) -> Result<usize, u32> {
        match self.room.get() {
            0 if want > 0 => Err(NFS4ERR_RESOURCE),
            room => Ok(want.min(room)),
        }
    }

    /// So much went into the reply.
    fn take_room(&self, bytes: usize) {
        self.room.set(self.room.get().saturating_sub(bytes));
    }

    /// The volume of the current filehandle. Panics without one: an op must
    /// have its filehandle ([`Self::current`]) before it asks for this or
    /// for anything below.
    fn slot(&self) -> &Arc<VolumeSlot> {
        self.slot.as_ref().expect("no current filehandle")
    }

    /// The key of the current volume's file `ino`.
    fn key(&self, ino: u64) -> FileKey {
        self.slot().key(ino)
    }

    /// Lock the filesystem of the current filehandle. Each op takes and
    /// releases this guard within a single statement, so guards never nest
    /// and lock order is trivial. No op locks two volumes.
    ///
    /// WARNING: never use `self.fs()` as a temporary method receiver twice
    /// in one expression (e.g. two fields of one struct literal). A
    /// temporary guard that is the receiver of a method call lives
    /// until the end of the enclosing expression, so the second `self.fs()`
    /// deadlocks the thread on itself. Bind each call to a local first.
    fn fs(&self) -> RwLockReadGuard<'_, Fs> {
        self.slot().fs.read().unwrap()
    }

    /// Run `f` on the filesystem of the current filehandle as
    /// [`Self::look_in`] does.
    fn look<T>(&self, f: impl Fn(&Fs) -> Result<T, u32>) -> Result<T, u32> {
        self.look_in(self.slot(), f)
    }

    /// Run `f`, which only reads, without making others wait for the object
    /// store: what is not in memory is fetched without the lock, and then `f`
    /// runs again from the start. So it must leave no trace, and it may not
    /// lock the filesystem itself. All it reads is of one moment.
    fn look_in<T>(&self, slot: &VolumeSlot, f: impl Fn(&Fs) -> Result<T, u32>) -> Result<T, u32> {
        self.look_times(LOOKS, slot, f)
    }

    fn look_times<T>(
        &self,
        looks: usize,
        slot: &VolumeSlot,
        f: impl Fn(&Fs) -> Result<T, u32>,
    ) -> Result<T, u32> {
        look_in(slot, &self.shared.metrics, looks, fs_to_nfs, f)
    }

    /// Run `f`, which makes one change, without making others wait for the
    /// object store: what is not in memory is fetched without the lock, and
    /// then `f` runs again from the start. All it checks and changes is of
    /// one moment, that of its last run.
    ///
    /// So until its change has succeeded `f` leaves no trace outside of the
    /// filesystem: it takes nothing from a lease or a limit, writes no log
    /// line and sets no variable. What it finds is in its result.
    fn change<T>(&self, f: impl FnMut(&mut Fs) -> Result<T, u32>) -> Result<T, u32> {
        self.change_times(CHANGES, f)
    }

    fn change_times<T>(
        &self,
        tries: usize,
        f: impl FnMut(&mut Fs) -> Result<T, u32>,
    ) -> Result<T, u32> {
        change_in(self.slot(), &self.shared.metrics, tries, fs_to_nfs, f)
    }

    fn fs_mut(&self) -> RwLockWriteGuard<'_, Fs> {
        self.slot().fs.write().unwrap()
    }

    /// Whether this session may change the filesystem.
    fn writable(&self) -> bool {
        !self.shared.is_read_only() && self.export.writable
    }

    /// Validate a filename: must be valid UTF-8 (pynfs expects NFS4ERR_INVAL
    /// for invalid UTF-8 in LOOKUP, OPEN, REMOVE, RENAME, LINK, SECINFO).
    /// The engine refuses empty, overlong and slashed names too.
    fn check_name(name: &[u8], opnum: u32) -> Result<(), OpResult> {
        if std::str::from_utf8(name).is_err() {
            return Err(OpResult::err(opnum, NFS4ERR_INVAL));
        }
        // 255-byte limit (common filesystem max; pynfs CR15 expects NAMETOOLONG)
        if name.len() > 255 {
            return Err(OpResult::err(opnum, NFS4ERR_NAMETOOLONG));
        }
        // '/' is never valid in a single path component
        if name.contains(&b'/') {
            return Err(OpResult::err(opnum, NFS4ERR_BADNAME));
        }
        Ok(())
    }

    /// Check for '.'/'..' in mutating ops (CREATE/REMOVE/RENAME/LINK).
    /// LOOKUP of '.'/'..' is legal; creating/removing them is not.
    fn check_dots(name: &[u8], opnum: u32) -> Result<(), OpResult> {
        if name == b"." || name == b".." {
            return Err(OpResult::err(opnum, NFS4ERR_BADNAME));
        }
        Ok(())
    }

    /// The served volume with this uuid.
    fn find_slot(&self, uuid: &[u8; 16]) -> Result<Arc<VolumeSlot>, u32> {
        match self.shared.slots.get(uuid) {
            Some(slot) => Ok(slot),
            // `ns_exec` found it, so it went away just now. The repeated
            // request gets a referral.
            None if self.shared.cluster.is_some() => Err(NFS4ERR_DELAY),
            None => Err(NFS4ERR_INVAL),
        }
    }

    /// Check a filehandle a client sent, and find the volume it is in.
    fn check_fh(&self, fh: &AnyFileHandle) -> Result<(Arc<VolumeSlot>, Fh), u32> {
        match fh {
            AnyFileHandle::Live(fh) => {
                let slot = self.find_slot(&fh.fs_uuid)?;
                // Validate inode generation: reject stale filehandles for
                // deleted/reused inodes. gen=0 skips validation (old format).
                if fh.gen != 0 {
                    self.look_in(&slot, |fs| match fs.getattr(fh.inode) {
                        Ok(attr) if attr.gen as u32 == fh.gen => Ok(()),
                        Ok(_) | Err(FsError::NotFound) => Err(NFS4ERR_STALE),
                        Err(e) => Err(fs_to_nfs(e)),
                    })?;
                }
                Ok((slot, Fh::Live(fh.inode)))
            }
            // Namespace handles are answered by `ns_exec` in cluster mode.
            AnyFileHandle::Ns(_) => Err(NFS4ERR_STALE),
            AnyFileHandle::Snap(snap) => {
                let slot = self.find_slot(&snap.fs_uuid)?;
                if snap.snap_id == 0 {
                    Ok((slot, Fh::SnapshotsDir))
                } else {
                    // Verify the snapshot exists.
                    let snaps = self.look_in(&slot, |fs| fs.snapshot_list().map_err(fs_to_nfs))?;
                    if !snaps.iter().any(|(id, _)| *id as u32 == snap.snap_id) {
                        return Err(NFS4ERR_STALE);
                    }
                    let (snap_id, ino) = (snap.snap_id, snap.inode);
                    Ok((slot, Fh::Snapshot { snap_id, ino }))
                }
            }
        }
    }

    fn current(&self, opnum: u32) -> Result<Fh, OpResult> {
        self.cfh.ok_or(OpResult::err(opnum, NFS4ERR_NOFILEHANDLE))
    }

    /// Get the live inode, rejecting snapshot filehandles (read-only).
    fn current_live(&self, opnum: u32) -> Result<u64, OpResult> {
        match self.cfh {
            Some(Fh::Live(ino)) => Ok(ino),
            Some(_) => Err(OpResult::err(opnum, NFS4ERR_ROFS)),
            None => Err(OpResult::err(opnum, NFS4ERR_NOFILEHANDLE)),
        }
    }

    /// The inode behind `fh`. Like the checks below it takes the caller's
    /// guard, so that a check and what it allows see the same state. None
    /// of them may lock: a second read guard deadlocks if a writer waits.
    fn inode_of(fs: &Fs, fh: Fh) -> Result<Inode, u32> {
        match fh {
            Fh::Live(ino) => fs.getattr(ino).map_err(fs_to_nfs),
            Fh::Snapshot { snap_id, ino } => {
                fs.snapshot_getattr(snap_id as u64, ino).map_err(fs_to_nfs)
            }
            // Synthetic directory attributes for .snapshots.
            Fh::SnapshotsDir => Ok(Inode {
                ftype: FTYPE_DIR,
                mode: 0o555,
                nlink: 2,
                uid: 0,
                gid: 0,
                size: 0,
                atime: 0,
                mtime: 0,
                ctime: 0,
                gen: 0,
                parent: ROOT_INO,
                change: fs.snapshots_change(),
                flags: 0,
            }),
        }
    }

    /// `fh` must be a directory on which the caller has all rights in `want`.
    fn check_dir(&self, fs: &Fs, fh: Fh, want: u32) -> Result<Inode, u32> {
        let inode = Self::inode_of(fs, fh)?;
        if inode.ftype != FTYPE_DIR {
            return Err(NFS4ERR_NOTDIR);
        }
        if !perm::may(&self.cred, &inode, want) {
            return Err(NFS4ERR_ACCESS);
        }
        Ok(inode)
    }

    /// If `fh` is a directory, the caller must be allowed to search it. What
    /// a lookup in something else means is up to the lookup.
    fn check_search(&self, fs: &Fs, fh: Fh) -> Result<Inode, u32> {
        let inode = Self::inode_of(fs, fh)?;
        if inode.ftype == FTYPE_DIR && !perm::may(&self.cred, &inode, perm::X) {
            return Err(NFS4ERR_ACCESS);
        }
        Ok(inode)
    }

    /// The caller must be allowed to change the data of `ino`.
    fn check_write(&self, fs: &Fs, ino: u64) -> Result<Inode, u32> {
        let inode = Self::inode_of(fs, Fh::Live(ino))?;
        if !perm::may_write(&self.cred, &inode) {
            return Err(NFS4ERR_ACCESS);
        }
        Ok(inode)
    }

    /// The new mode of a program whose data changes, if that takes away the
    /// rights of its owner and group. Root may change it and keep them.
    fn without_setid(&self, inode: &Inode) -> Option<u32> {
        let mode = perm::strip_setid(inode.mode, &self.cred, inode.gid);
        let drops = self.cred.uid != 0 && inode.ftype == FTYPE_FILE && mode != inode.mode;
        drops.then_some(mode)
    }

    /// Store that mode before the data changes.
    fn drop_setid(&self, fs: &mut Fs, ino: u64, inode: &Inode) -> Result<(), u32> {
        let mode = self.without_setid(inode);
        if mode.is_none() {
            return Ok(());
        }
        let attrs = SetAttrs {
            mode,
            ..Default::default()
        };
        fs.setattr(ino, &attrs).map_err(fs_to_nfs)
    }

    /// The caller must be allowed to take the entry `name` out of `dir_ino`.
    /// Returns the entry's inode number and type, or None if there is no such
    /// name.
    fn check_delete(
        &self,
        fs: &Fs,
        dir_ino: u64,
        dir: &Inode,
        name: &[u8],
    ) -> Result<Option<(u64, u8)>, u32> {
        let Some((ino, ftype)) = fs.lookup(dir_ino, name).map_err(fs_to_nfs)? else {
            return Ok(None);
        };
        // Whose the entry is matters only under the sticky bit.
        if dir.mode & perm::S_ISVTX != 0 {
            let entry = Self::inode_of(fs, Fh::Live(ino))?;
            if !perm::may_delete(&self.cred, dir, &entry) {
                return Err(crate::nfs4::NFS4ERR_PERM);
            }
        }
        Ok(Some((ino, ftype)))
    }

    /// The file that holds the xattrs is not visible to NFS clients.
    fn is_hidden(dir: Fh, name: &[u8]) -> bool {
        name == XATTR_FILE && matches!(dir, Fh::Live(ROOT_INO) | Fh::Snapshot { ino: ROOT_INO, .. })
    }
}

// Reference the unused import to keep the build clean in P4.
#[allow(dead_code)]
fn _mode_attr() -> u32 {
    FATTR4_MODE
}

#[cfg(test)]
mod tests;
