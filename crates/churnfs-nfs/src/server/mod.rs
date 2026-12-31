//! Minimal NFSv4.0 TCP server: COMPOUND execution against the engine.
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

use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use churnfs_core::engine::{Fs, FsError, Inode, FTYPE_DIR, FTYPE_FILE, ROOT_INO, XATTR_FILE};

use crate::exports::ExportRule;
use crate::nfs4::{
    AnyFileHandle, AttrMask, NfsError, OpResult, FATTR4_MODE, NFS4ERR_ACCESS, NFS4ERR_BADNAME,
    NFS4ERR_DQUOT, NFS4ERR_EXIST, NFS4ERR_FBIG, NFS4ERR_INVAL, NFS4ERR_IO, NFS4ERR_ISDIR,
    NFS4ERR_NAMETOOLONG, NFS4ERR_NOENT, NFS4ERR_NOFILEHANDLE, NFS4ERR_NOSPC, NFS4ERR_NOTDIR,
    NFS4ERR_NOTSUPP, NFS4ERR_ROFS, NFS4ERR_SERVERFAULT, NFS4ERR_STALE,
};
use crate::perm::{self, Cred};
use crate::rpc::RpcError;
use crate::state::StateManager;
use crate::xdr::XdrError;
use churnfs_core::engine::SetAttrs;

mod admin;
mod commit_loop;
mod conn;
mod exec;
mod ops_names;
mod ops_open;
mod ops_read;
mod ops_write;
mod readdir;

pub use admin::{serve_metrics, serve_metrics_until};
pub use conn::{
    serve, serve_concurrent, serve_concurrent_until, serve_listener, serve_listener_until,
};

use commit_loop::background_commit;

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
    match e {
        FsError::NotFound => NFS4ERR_NOENT,
        FsError::NotDir => NFS4ERR_NOTDIR,
        FsError::NotFile => NFS4ERR_ISDIR,
        FsError::NotEmpty => NFS4ERR_NOTSUPP,
        FsError::AlreadyExists => NFS4ERR_EXIST,
        FsError::BadName => NFS4ERR_INVAL,
        FsError::NoSpace => NFS4ERR_NOSPC,
        FsError::Invalid(_) => NFS4ERR_INVAL,
        FsError::Store(_) => NFS4ERR_SERVERFAULT,
        // Corrupt data: I/O error.
        FsError::Corrupt(_) => NFS4ERR_IO,
        FsError::BitmapCorrupt => NFS4ERR_IO,
        // Injected faults (P7/T9) simulate disk I/O failures; map to IO
        // so fault-injection tests observe the production error path.
        FsError::InjectedFault(_) => NFS4ERR_IO,
        FsError::QuotaExceeded => NFS4ERR_DQUOT,
        FsError::FileTooBig => NFS4ERR_FBIG,
        // R6: fenced (lease lost) — the server is no longer the primary.
        // The renewal thread exits on lease loss; a commit hitting this
        // is a server fault from the client's perspective.
        FsError::Fenced => NFS4ERR_SERVERFAULT,
        // The server binary exits before anyone sees this one.
        FsError::HalfApplied(_) => NFS4ERR_SERVERFAULT,
        // R7: refusing to open (incompat) or mutating a read-only FS.
        FsError::IncompatibleFeature(_) => NFS4ERR_SERVERFAULT,
        FsError::ReadOnly => NFS4ERR_ROFS,
        // P0: image locked by another writer.
        FsError::Locked(_) => NFS4ERR_SERVERFAULT,
    }
}

/// Server state shared across all connections: the filesystem and the
/// NFSv4 client/open/lock table (leases, open owners, byte-range locks).
/// `cfh`/`saved_fh` stay per-connection inside [`Session`].
#[derive(Clone)]
pub struct Shared {
    pub fs: Arc<RwLock<Fs>>,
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
    /// Throttling (per-client and per-file rate limits).
    pub throttle: Arc<crate::throttle::Throttle>,
    /// Transaction group coordinator of the Fs the server started with
    /// (FILE_SYNC4 and COMMIT wait on the current Fs's own, which differs
    /// once cluster mode swaps a volume in).
    pub txg: Arc<churnfs_core::engine::TxgCoord>,
    /// txg sync interval in milliseconds (atomic so the sync thread sees updates).
    txg_interval_ms: Arc<std::sync::atomic::AtomicU64>,
    /// R2 fix: server boot verifier (RFC 7530 §16.8.3). Generated randomly
    /// on startup; returned in WRITE and COMMIT responses. Clients compare
    /// the WRITE verifier with the COMMIT verifier to detect server restart
    /// (which loses UNSTABLE writes).
    pub boot_verifier: [u8; 8],
    /// Object volumes: false while this node cannot confirm it still
    /// owns the volume (stale-read bound, plan step 3a). Every request
    /// gets NFS4ERR_DELAY meanwhile. None: always serving.
    pub serving_gate: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    /// Object volumes: `POST /handoff?to=<node>` on the metrics port
    /// starts a planned move (plan step 3b). Returns a message or an
    /// error. None: the endpoint answers 404.
    pub admin_handoff: Option<HandoffFn>,
    /// Cluster mode (plan phase 4): the namespace root every node
    /// serves, and which volume this node owns. None: a single volume
    /// at the root, as before.
    pub cluster: Option<Arc<ClusterView>>,
    /// Cluster mode: `POST /move?volume=<v>&to=<node>` on the admin port
    /// reassigns a volume. None: the endpoint answers 404.
    pub admin_move: Option<MoveFn>,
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
pub use ns_exec::{ns_uuid_for, ClusterView, NsJunction};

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
    /// close, i.e. for every other holder (serving threads, the txg sync
    /// thread mid-cycle) to let go. Once this returns `true` the image's
    /// exclusive-open lock is released and the image can be reopened.
    /// Stop the serving loop first (see [`serve_concurrent_until`]).
    pub fn close(self, timeout: std::time::Duration) -> bool {
        let weak = Arc::downgrade(&self.fs);
        drop(self);
        let start = std::time::Instant::now();
        while weak.strong_count() > 0 {
            if start.elapsed() > timeout {
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        true
    }

    pub fn new(fs: Fs) -> Self {
        let txg = fs.txg();
        let fs = Arc::new(RwLock::new(fs));
        let txg_interval_ms = Arc::new(std::sync::atomic::AtomicU64::new(100));
        // Background txg sync thread. Uses a Weak so it exits when the
        // last Shared clone is dropped. Required: FILE_SYNC4 waits on the
        // txg condvar, which never fires without this thread.
        let weak_fs = Arc::downgrade(&fs);
        let interval = Arc::clone(&txg_interval_ms);
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_millis(
                interval.load(std::sync::atomic::Ordering::Relaxed),
            ));
            match weak_fs.upgrade() {
                Some(fs) => {
                    // Retry up to 3 times.
                    let mut last_err = None;
                    for _ in 0..3 {
                        match background_commit(&fs) {
                            Ok(()) => {
                                last_err = None;
                                break;
                            }
                            Err(e) => {
                                // T9: deterministic injected faults are not
                                // retried — retrying a one-shot fault would
                                // silently succeed and defeat the test's
                                // error-mapping check. Real transient errors
                                // (EIO) still retry.
                                let injected = matches!(e, FsError::InjectedFault(_));
                                last_err = Some(format!("{e:?}"));
                                if injected {
                                    break;
                                }
                            }
                        }
                        std::thread::sleep(std::time::Duration::from_millis(100));
                    }
                    if let Some(e) = last_err {
                        if let Ok(f) = fs.read() {
                            f.txg().set_error(e);
                        }
                    }
                }
                None => break,
            }
        });
        let shared = Shared {
            fs,
            txg,
            txg_interval_ms,
            state: Arc::new(StateManager::new()),
            sessions: Arc::new(Mutex::new(crate::sessions::SessionTable::new())),
            layouts: Arc::new(Mutex::new(crate::layouts::LayoutTable::new())),
            ds_addr: None,
            read_only: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            image_path: None,
            last_reload_check: std::sync::Arc::new(Mutex::new(std::time::Instant::now())),
            referrals: Arc::new(crate::referrals::ReferralTable::new()),
            overflow_addr: None,
            metrics: crate::metrics::Metrics::new(),
            throttle: Arc::new(crate::throttle::Throttle::new(
                crate::throttle::ThrottleConfig::default(),
            )),
            // R2: random boot verifier from OS entropy.
            serving_gate: None,
            admin_handoff: None,
            cluster: None,
            admin_move: None,
            admin_token: None,
            boot_verifier: {
                let mut v = [0u8; 8];
                std::fs::File::open("/dev/urandom")
                    .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut v))
                    .expect("/dev/urandom readable");
                v
            },
            exports: Arc::default(),
        };
        // Grace is entered explicitly by the server binary (see
        // --grace-period-secs); in-process tests start without grace.
        shared
    }

    /// Leave the grace period immediately (tests).
    pub fn exit_grace_period(&self) {
        self.state.exit_grace_period();
    }

    /// Enter a grace period of custom length (tests).
    pub fn enter_grace_period_for(&self, d: std::time::Duration) {
        self.state.enter_grace_period_for(d);
    }

    /// Enter the default (lease-length) grace period.
    pub fn enter_grace_period(&self) {
        self.state.enter_grace_period();
    }

    /// Set the txg sync interval (milliseconds). The background thread
    /// picks it up on its next loop.
    pub fn set_txg_interval_ms(&self, ms: u64) {
        self.txg_interval_ms
            .store(ms, std::sync::atomic::Ordering::Relaxed);
    }

    /// Set the server id used to qualify issued clientids/stateids
    /// (docs/v40-state-partitioning.md §4.2). Must be called before the
    /// server accepts clients. Every shard primary (and its standbys)
    /// needs a distinct id; 0 is the single-server default.
    pub fn set_server_id(&self, server_id: u32) {
        self.state.set_server_id(server_id);
    }

    /// The server id this instance qualifies clientids/stateids with.
    pub fn server_id(&self) -> u32 {
        self.state.server_id()
    }

    pub fn new_read_only(fs: Fs, image_path: Option<std::path::PathBuf>) -> Self {
        let txg = fs.txg();
        let shared = Shared {
            fs: Arc::new(RwLock::new(fs)),
            txg,
            txg_interval_ms: Arc::new(std::sync::atomic::AtomicU64::new(100)),
            state: Arc::new(StateManager::new()),
            sessions: Arc::new(Mutex::new(crate::sessions::SessionTable::new())),
            layouts: Arc::new(Mutex::new(crate::layouts::LayoutTable::new())),
            ds_addr: None,
            read_only: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
            image_path,
            last_reload_check: std::sync::Arc::new(Mutex::new(std::time::Instant::now())),
            referrals: Arc::new(crate::referrals::ReferralTable::new()),
            overflow_addr: None,
            metrics: crate::metrics::Metrics::new(),
            throttle: Arc::new(crate::throttle::Throttle::new(
                crate::throttle::ThrottleConfig::default(),
            )),
            serving_gate: None,
            admin_handoff: None,
            cluster: None,
            admin_move: None,
            admin_token: None,
            boot_verifier: {
                let mut v = [0u8; 8];
                std::fs::File::open("/dev/urandom")
                    .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut v))
                    .expect("/dev/urandom readable");
                v
            },
            exports: Arc::default(),
        };
        // Grace is entered explicitly by the server binary; in-process
        // tests start without grace.
        shared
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

    /// Set the admission-control overflow target (§4.1 step 5).
    /// See [`Shared::serving_gate`].
    pub fn set_serving_gate(&mut self, gate: Arc<dyn Fn() -> bool + Send + Sync>) {
        self.serving_gate = Some(gate);
    }

    pub fn set_overflow_addr(&mut self, addr: String) {
        self.overflow_addr = Some(addr);
    }

    /// Promote a read-only standby to read-write (§4.3 step 4).
    /// Acquires the exclusive image lock (fails if the primary still holds
    /// it — split-brain protection), flips to writable, and enters a grace
    /// period so clients with unreplicated state can reclaim the tail.
    pub fn promote(&self) -> Result<(), String> {
        {
            let mut fs = self.fs.write().unwrap();
            fs.promote()
                .map_err(|e| format!("promote: image lock failed: {e:?}"))?;
        }
        self.read_only
            .store(false, std::sync::atomic::Ordering::Relaxed);
        // The unreplicated tail (if any) is reclaimed by clients.
        self.enter_grace_period();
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
        let current_gen = self.fs.read().unwrap().generation();
        // Open a new Fs to check the on-disk generation. A read-only open
        // takes no exclusive lock, so this is safe on a live primary (a
        // plain Fs::open would collide with the lock and never reload).
        match churnfs_core::engine::Fs::open_read_only(&path) {
            Ok(new_fs) => {
                let new_gen = new_fs.generation();
                if new_gen > current_gen {
                    // New generation available; swap it in.
                    self.fs.write().unwrap().replace_with(new_fs);
                }
                // Else: drop new_fs, keep current.
            }
            Err(_) => {
                // If open fails (e.g., primary is writing), keep current.
            }
        }
    }
}

/// Per-connection COMPOUND execution state.
struct Session {
    shared: Shared,
    /// Current filehandle (None = none selected).
    cfh: Option<Fh>,
    /// Cluster mode: the current filehandle is the namespace root or a
    /// volume this node does not serve (then `cfh` is None).
    ns_cfh: Option<ns_exec::NsFh>,
    ns_saved: Option<ns_exec::NsFh>,
    /// Saved filehandle (SAVEFH/RESTOREFH).
    saved_fh: Option<Fh>,
    /// v4.1 session ID from the compound's SEQUENCE (None in 4.0 mode).
    session41: Option<[u8; 16]>,
    /// Client address for audit logging.
    client_addr: String,
    /// The export rule this connection came in under.
    export: ExportRule,
    /// Caller of the current RPC.
    cred: Cred,
    /// R5: duplicate request cache — (RPC xid, caller, framed reply) for the most
    /// recent COMPOUNDs. A retransmitted RPC (same xid) gets the cached
    /// reply instead of re-executing non-idempotent ops.
    drc: std::collections::VecDeque<(u32, Cred, Vec<u8>)>,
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
    fn new(shared: &Shared, addr: String, export: ExportRule) -> Self {
        Session {
            shared: shared.clone(),
            cfh: None,
            saved_fh: None,
            ns_cfh: None,
            ns_saved: None,
            session41: None,
            client_addr: addr,
            export,
            cred: Cred::nobody(),
            drc: std::collections::VecDeque::new(),
        }
    }

    /// Lock the filesystem. Each op takes and releases this guard within a
    /// single statement, so guards never nest and lock order is trivial.
    ///
    /// WARNING: never use `self.fs()` as a temporary method receiver twice
    /// in one expression (e.g. two fields of one struct literal). A
    /// temporary `MutexGuard` that is the receiver of a method call lives
    /// until the end of the enclosing expression, so the second `self.fs()`
    /// deadlocks the thread on itself. Bind each call to a local first.
    fn fs(&self) -> std::sync::RwLockReadGuard<'_, Fs> {
        self.shared.fs.read().unwrap()
    }

    fn fs_mut(&self) -> std::sync::RwLockWriteGuard<'_, Fs> {
        self.shared.fs.write().unwrap()
    }

    /// Whether this session may change the filesystem.
    fn writable(&self) -> bool {
        !self.shared.is_read_only() && self.export.writable
    }

    /// Validate a filename: must be valid UTF-8 (pynfs expects NFS4ERR_INVAL
    /// for invalid UTF-8 in LOOKUP, OPEN, REMOVE, RENAME, LINK, SECINFO).
    /// The engine's DirKey already rejects empty/overslong/slashed names.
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

    /// Check for '.'/'..' in mutating ops (CREATE/REMOVE/RENAME/LINK).
    /// LOOKUP of '.'/'..' is legal; creating/removing them is not.

    fn check_fh(&self, fh: &AnyFileHandle) -> Result<Fh, u32> {
        match fh {
            AnyFileHandle::Live(fh) => {
                if fh.fs_uuid != self.fs().uuid() {
                    return Err(NFS4ERR_INVAL);
                }
                // Validate inode generation: reject stale filehandles for
                // deleted/reused inodes. gen=0 skips validation (old format).
                if fh.gen != 0 {
                    match self.fs().getattr(fh.inode) {
                        Ok(attr) => {
                            let ino_gen = attr.gen as u32;
                            if ino_gen != fh.gen {
                                return Err(NFS4ERR_STALE);
                            }
                        }
                        Err(_) => return Err(NFS4ERR_STALE),
                    }
                }
                Ok(Fh::Live(fh.inode))
            }
            // Namespace handles are answered by `ns_exec` in cluster mode.
            AnyFileHandle::Ns(_) => Err(NFS4ERR_STALE),
            AnyFileHandle::Snap(snap) => {
                if snap.fs_uuid != self.fs().uuid() {
                    return Err(NFS4ERR_INVAL);
                }
                if snap.snap_id == 0 {
                    Ok(Fh::SnapshotsDir)
                } else {
                    // Verify the snapshot exists.
                    let snaps = self.fs().snapshot_list().map_err(|_| NFS4ERR_IO)?;
                    if !snaps.iter().any(|(id, _)| *id as u32 == snap.snap_id) {
                        return Err(NFS4ERR_STALE);
                    }
                    Ok(Fh::Snapshot {
                        snap_id: snap.snap_id,
                        ino: snap.inode,
                    })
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

    /// Before the data of a program changes, take away the rights of its
    /// owner and group. Root may change it and keep them.
    fn drop_setid(&self, fs: &mut Fs, ino: u64, inode: &Inode) -> Result<(), u32> {
        let mode = perm::strip_setid(inode.mode, &self.cred, inode.gid);
        if self.cred.uid == 0 || inode.ftype != FTYPE_FILE || mode == inode.mode {
            return Ok(());
        }
        let attrs = SetAttrs {
            mode: Some(mode),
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
