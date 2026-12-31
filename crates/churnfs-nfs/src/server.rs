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

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use churnfs_core::engine::{
    Fs, FsError, Inode, FTYPE_DIR, FTYPE_FILE, FTYPE_SYMLINK, ROOT_INO, XATTR_FILE,
};

use crate::exports::{self, ExportRule};
use crate::nfs4::{
    base_lock_type, encode_compound, AnyFileHandle, AttrMask, AttrValues, Compound, FileAttrs,
    FileHandle, NfsError, Op, OpResult, SnapFileHandle, StateId, DATA_SYNC4, EXCLUSIVE4,
    FATTR4_MODE, FATTR4_RDATTR_ERROR, FATTR4_SIZE, FATTR4_TIME_ACCESS, FATTR4_TIME_ACCESS_SET,
    FATTR4_TIME_MODIFY, FATTR4_TIME_MODIFY_SET, FILE_SYNC4, GUARDED4, LAYOUT4_NFSV4_1_FILES,
    NF4DIR, NF4LNK, NF4REG, NFS4ERR_ACCESS, NFS4ERR_BADNAME, NFS4ERR_BADSESSION, NFS4ERR_BADSLOT,
    NFS4ERR_BADTYPE, NFS4ERR_BADXDR, NFS4ERR_BAD_COOKIE, NFS4ERR_DELAY, NFS4ERR_DENIED,
    NFS4ERR_DQUOT, NFS4ERR_EXIST, NFS4ERR_EXPIRED, NFS4ERR_INVAL, NFS4ERR_IO, NFS4ERR_ISDIR,
    NFS4ERR_MOVED, NFS4ERR_NAMETOOLONG, NFS4ERR_NOENT, NFS4ERR_NOFILEHANDLE, NFS4ERR_NOSPC,
    NFS4ERR_NOTDIR, NFS4ERR_NOTSUPP, NFS4ERR_OP_ILLEGAL, NFS4ERR_RECALLCONFLICT, NFS4ERR_RESOURCE,
    NFS4ERR_RESTOREFH, NFS4ERR_ROFS, NFS4ERR_SEQ_FALSE_RETRY, NFS4ERR_SEQ_MISORDERED,
    NFS4ERR_SERVERFAULT, NFS4ERR_STALE, NFS4ERR_STALE_CLIENTID, NFS4ERR_TOOSMALL, NFS4_OK,
    OPEN4_CREATE, OP_ACCESS, OP_CLOSE, OP_COMMIT, OP_CREATE, OP_CREATE_SESSION,
    OP_DESTROY_CLIENTID, OP_DESTROY_SESSION, OP_EXCHANGE_ID, OP_GETATTR, OP_GETFH, OP_ILLEGAL,
    OP_LAYOUTCOMMIT, OP_LAYOUTGET, OP_LAYOUTRETURN, OP_LINK, OP_LOCK, OP_LOCKU, OP_LOOKUP,
    OP_LOOKUPP, OP_OPEN, OP_OPEN_DOWNGRADE, OP_PUTFH, OP_PUTROOTFH, OP_READ, OP_READDIR,
    OP_READLINK, OP_REMOVE, OP_RENAME, OP_RENEW, OP_RESTOREFH, OP_SAVEFH, OP_SECINFO, OP_SEQUENCE,
    OP_SETATTR, OP_SETCLIENTID, OP_SETCLIENTID_CONFIRM, OP_WRITE, SET_TO_CLIENT_TIME4,
    SET_TO_SERVER_TIME4,
};
use crate::nfs4::{FATTR4_OWNER, FATTR4_OWNER_GROUP};
use crate::perm::{self, Cred, S_ISGID};
use crate::rpc::{self, Call, RecordReader, RpcError};
use crate::state::{OpenRecord, StateManager, OPEN4_SHARE_ACCESS_WRITE, OPEN4_SHARE_DENY_READ};
use crate::xdr::{Writer, XdrError};
use churnfs_core::engine::SetAttrs;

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

#[path = "ns_exec.rs"]
mod ns_exec;
pub use ns_exec::{ns_uuid_for, ClusterView, NsJunction};

/// See [`Shared::admin_handoff`].
pub type HandoffFn = Arc<dyn Fn(&str) -> Result<String, String> + Send + Sync>;

/// One cycle of the background sync thread. Staging and writing share one
/// read guard, so readers proceed during the upload and no writer sees a
/// staged commit that was not even tried. A commit left in flight by an
/// error is written again, unchanged, by the next call.
fn background_commit(fs: &RwLock<Fs>) -> Result<(), FsError> {
    let poisoned = || FsError::Invalid("lock poisoned".to_string());
    let prepared = {
        let f = fs.read().map_err(|_| poisoned())?;
        let Some(p) = f.prepare_sync()? else {
            return Ok(());
        };
        f.write_sync(&p)?;
        p
    };
    // Cluster mode may have swapped the Fs, or a direct commit() may have
    // finished this commit; finish_sync then does nothing.
    fs.write().map_err(|_| poisoned())?.finish_sync(prepared)?;
    Ok(())
}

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

/// What an OPEN by name does, once every check has passed.
enum OpenPlan {
    /// Open this file as it is.
    Open(Fh),
    /// Set the size of this live file, then open it.
    Truncate(u64, u64),
    /// Create the file.
    Create(CreateAttrs),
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

/// Maximum entries in the per-connection duplicate request cache.
const DRC_CAPACITY: usize = 32;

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

    fn run(&mut self, compound: &Compound) -> Vec<OpResult> {
        // Current and saved filehandles are per-COMPOUND (RFC 7530 §2.6):
        // each COMPOUND starts with no cfh/sfh. Clients must PUTFH first.
        self.cfh = None;
        self.saved_fh = None;
        self.ns_cfh = None;
        self.ns_saved = None;
        // NFSv4.1: if the first op is SEQUENCE, run with exactly-once
        // semantics (replay detection via the session slot table).
        if let Some(Op::Sequence {
            sessionid,
            sequenceid,
            slotid,
            cachethis,
        }) = compound.ops.first()
        {
            return self.run_sessioned(compound, *sessionid, *sequenceid, *slotid, *cachethis);
        }
        if let Some(delay) = self.throttle_compound(compound) {
            return vec![delay];
        }
        let mut out = Vec::new();
        for op in &compound.ops {
            let start = std::time::Instant::now();
            let res = self.exec(op);
            let failed = res.status != NFS4_OK;
            self.shared
                .metrics
                .record(op_name(res.opnum), start.elapsed(), failed);
            out.push(res);
            if failed {
                break;
            }
        }
        out
    }

    /// Per-client op rate limit, charged once per COMPOUND before any op
    /// runs. When throttled, the reply is NFS4ERR_DELAY on the first op, so
    /// nothing in the compound has taken effect and the client's retry is
    /// safe (RFC 7530 §15.1.1.3).
    /// Also DELAY while the volume's ownership is unconfirmed: nothing
    /// may be answered from state that another owner may have replaced.
    fn throttle_compound(&self, compound: &Compound) -> Option<OpResult> {
        let n = compound.ops.len();
        if n > 0 && self.shared.serving_gate.as_ref().is_some_and(|g| !g()) {
            return Some(OpResult::err(compound.ops[0].number(), NFS4ERR_DELAY));
        }
        if n == 0 || self.shared.throttle.check_client_ops(&self.client_addr, n) {
            return None;
        }
        Some(OpResult::err(compound.ops[0].number(), NFS4ERR_DELAY))
    }

    /// Execute a compound whose first op is SEQUENCE, with replay protection.
    fn run_sessioned(
        &mut self,
        compound: &Compound,
        sessionid: [u8; 16],
        sequenceid: u32,
        slotid: u32,
        cachethis: bool,
    ) -> Vec<OpResult> {
        // Validate session and slot, check sequence.
        let replay: Option<Vec<OpResult>> = {
            let mut table = lock_recover(&self.shared.sessions);
            let sess = match table.get_session_mut(&sessionid) {
                Some(s) => s,
                None => return vec![OpResult::err(OP_SEQUENCE, NFS4ERR_BADSESSION)],
            };
            if slotid > sess.highest_slot {
                return vec![OpResult::err(OP_SEQUENCE, NFS4ERR_BADSLOT)];
            }
            let slot = &mut sess.slots[slotid as usize];
            if sequenceid == slot.sequence {
                // Replay: return the cached reply.
                match &slot.cached {
                    Some((cred, c)) if *cred == self.cred => Some(c.clone()),
                    // The reply may hold what this caller may not see.
                    Some(_) => {
                        return vec![OpResult::err(OP_SEQUENCE, NFS4ERR_SEQ_FALSE_RETRY)];
                    }
                    None => {
                        // Not cached (cachethis was false): the client must
                        // retry as a new request; signal misordered.
                        return vec![OpResult::err(OP_SEQUENCE, NFS4ERR_SEQ_MISORDERED)];
                    }
                }
            } else if sequenceid != slot.sequence.wrapping_add(1) {
                return vec![OpResult::err(OP_SEQUENCE, NFS4ERR_SEQ_MISORDERED)];
            } else {
                None
            }
        };
        if let Some(cached) = replay {
            return cached;
        }
        // Throttle only new requests (a replay is served from the cache).
        // DELAY on SEQUENCE leaves the slot unused, so the retry is a new
        // request with the same sequenceid.
        if let Some(delay) = self.throttle_compound(compound) {
            return vec![delay];
        }

        // New request: SEQUENCE result first, then the rest of the compound.
        let seq_res = {
            let table = lock_recover(&self.shared.sessions);
            let sess = table.get_session(&sessionid).unwrap();
            let mut w = Writer::new();
            w.opaque_fixed(&sessionid);
            w.u32(sequenceid);
            w.u32(slotid);
            w.u32(sess.highest_slot);
            w.u32(sess.highest_slot); // target_highest_slotid
            w.u32(0); // status_flags
            OpResult::ok(OP_SEQUENCE, w.into_bytes())
        };
        // The rest of the compound runs under this v4.1 session.
        self.session41 = Some(sessionid);
        let mut out = vec![seq_res];
        for op in &compound.ops[1..] {
            let start = std::time::Instant::now();
            let res = self.exec(op);
            let failed = res.status != NFS4_OK;
            self.shared
                .metrics
                .record(op_name(res.opnum), start.elapsed(), failed);
            out.push(res);
            if failed {
                break;
            }
        }
        self.session41 = None;

        // Advance the slot and cache the reply.
        {
            let mut table = lock_recover(&self.shared.sessions);
            if let Some(sess) = table.get_session_mut(&sessionid) {
                if let Some(slot) = sess.slots.get_mut(slotid as usize) {
                    slot.sequence = sequenceid;
                    slot.cached = cachethis.then(|| (self.cred.clone(), out.clone()));
                }
            }
        }
        out
    }

    fn exec(&mut self, op: &Op) -> OpResult {
        if let Some(cl) = self.shared.cluster.clone() {
            if let Some(r) = self.ns_exec(&cl, op) {
                return r;
            }
        }
        match op {
            Op::PutFh(fh) => match self.check_fh(fh) {
                Ok(fh) => {
                    self.cfh = Some(fh);
                    OpResult::ok(OP_PUTFH, Vec::new())
                }
                Err(st) => OpResult::err(OP_PUTFH, st),
            },
            Op::PutRootFh => {
                self.cfh = Some(Fh::Live(ROOT_INO));
                OpResult::ok(OP_PUTROOTFH, Vec::new())
            }
            Op::GetFh => match self.cfh {
                Some(Fh::Live(ino)) => {
                    let mut w = Writer::new();
                    let gen = self.fs().getattr(ino).map(|a| a.gen as u32).unwrap_or(0);
                    FileHandle {
                        fs_uuid: self.fs().uuid(),
                        inode: ino,
                        gen,
                    }
                    .encode(&mut w);
                    OpResult::ok(OP_GETFH, w.into_bytes())
                }
                Some(Fh::SnapshotsDir) => {
                    let mut w = Writer::new();
                    SnapFileHandle {
                        fs_uuid: self.fs().uuid(),
                        snap_id: 0,
                        inode: 0,
                    }
                    .encode(&mut w);
                    OpResult::ok(OP_GETFH, w.into_bytes())
                }
                Some(Fh::Snapshot { snap_id, ino }) => {
                    let mut w = Writer::new();
                    SnapFileHandle {
                        fs_uuid: self.fs().uuid(),
                        snap_id,
                        inode: ino,
                    }
                    .encode(&mut w);
                    OpResult::ok(OP_GETFH, w.into_bytes())
                }
                None => OpResult::err(OP_GETFH, NFS4ERR_NOFILEHANDLE),
            },
            Op::Lookup(name) => self.op_lookup(name, OP_LOOKUP),
            Op::LookupP => self.op_lookupp(),
            Op::GetAttr(mask) => self.op_getattr(mask),
            Op::ReadDir {
                cookie,
                dircount,
                maxcount,
                mask,
                ..
            } => self.op_readdir(*cookie, *dircount, *maxcount, mask),
            Op::Read { offset, count } => self.op_read(*offset, *count),
            Op::ReadLink => self.op_readlink(),
            Op::Access { access } => self.op_access(*access),
            Op::Open {
                seqid,
                clientid,
                owner,
                share_access,
                share_deny,
                opentype,
                createmode,
                createattrs,
                createverf,
                claim_type,
                filename,
            } => {
                // As knfsd, count denying others to read as writing.
                let writes = *opentype == OPEN4_CREATE
                    || share_access & OPEN4_SHARE_ACCESS_WRITE != 0
                    || share_deny & OPEN4_SHARE_DENY_READ != 0;
                if !self.writable() && writes {
                    return OpResult::err(OP_OPEN, NFS4ERR_ROFS);
                }
                self.op_open(
                    *seqid,
                    *clientid,
                    owner,
                    *share_access,
                    *share_deny,
                    *opentype,
                    *createmode,
                    createattrs,
                    createverf,
                    *claim_type,
                    filename,
                )
            }
            Op::Create {
                ftype,
                linkdata,
                name,
                attrs,
            } => {
                if !self.writable() {
                    return OpResult::err(OP_CREATE, NFS4ERR_ROFS);
                }
                let res = self.op_create(*ftype, linkdata, name, attrs);
                if res.status == NFS4_OK {
                    crate::log::audit(
                        "CREATE",
                        &self.client_addr,
                        self.cred.uid,
                        &String::from_utf8_lossy(name),
                    );
                }
                res
            }
            Op::Remove(name) => {
                if !self.writable() {
                    return OpResult::err(OP_REMOVE, NFS4ERR_ROFS);
                }
                let res = self.op_remove(name);
                if res.status == NFS4_OK {
                    crate::log::audit(
                        "REMOVE",
                        &self.client_addr,
                        self.cred.uid,
                        &String::from_utf8_lossy(name),
                    );
                }
                res
            }
            Op::Secinfo(name) => self.op_secinfo(name),
            Op::Illegal => OpResult::err(OP_ILLEGAL, NFS4ERR_OP_ILLEGAL),
            Op::Rename { old, new } => {
                if !self.writable() {
                    return OpResult::err(OP_RENAME, NFS4ERR_ROFS);
                }
                self.op_rename(old, new)
            }
            Op::Link(name) => {
                if !self.writable() {
                    return OpResult::err(OP_LINK, NFS4ERR_ROFS);
                }
                self.op_link(name)
            }
            Op::SaveFh => {
                self.saved_fh = self.cfh;
                OpResult::ok(OP_SAVEFH, Vec::new())
            }
            Op::RestoreFh => match self.saved_fh {
                Some(ino) => {
                    self.cfh = Some(ino);
                    OpResult::ok(OP_RESTOREFH, Vec::new())
                }
                None => OpResult::err(OP_RESTOREFH, NFS4ERR_RESTOREFH),
            },
            Op::SetAttr { attrs } => {
                if !self.writable() {
                    return Self::setattr_err(NFS4ERR_ROFS);
                }
                self.op_setattr(attrs)
            }
            Op::Write {
                offset,
                stable,
                data,
            } => {
                if !self.writable() {
                    return OpResult::err(OP_WRITE, NFS4ERR_ROFS);
                }
                // Per-file throttling: limit bytes/sec and concurrent writers.
                let ino = match self.current_live(OP_WRITE) {
                    Ok(i) => i,
                    Err(r) => return r,
                };
                if !self
                    .shared
                    .throttle
                    .check_client_bytes(&self.client_addr, data.len() as u64)
                {
                    return OpResult::err(OP_WRITE, NFS4ERR_DELAY);
                }
                if !self
                    .shared
                    .throttle
                    .check_file_bytes(ino, data.len() as u64)
                {
                    return OpResult::err(OP_WRITE, NFS4ERR_DELAY);
                }
                if !self.shared.throttle.acquire_writer(ino) {
                    return OpResult::err(OP_WRITE, NFS4ERR_RESOURCE);
                }
                // P9: dirty-data backpressure — if uncommitted dirty bytes
                // exceed the threshold, tell the client to retry later
                // instead of growing memory without bound.
                let over_pressure = {
                    let fs = self.fs();
                    fs.dirty_bytes() > fs.dirty_backpressure_threshold()
                };
                if over_pressure {
                    self.shared.throttle.release_writer(ino);
                    return OpResult::err(OP_WRITE, NFS4ERR_DELAY);
                }
                let res = self.op_write(*offset, *stable, data);
                self.shared.throttle.release_writer(ino);
                res
            }
            Op::Commit { offset, count } => {
                if !self.writable() {
                    return OpResult::err(OP_COMMIT, NFS4ERR_ROFS);
                }
                self.op_commit(*offset, *count)
            }
            Op::SetClientId {
                verifier,
                client_name,
                ..
            } => self.op_setclientid(*verifier, client_name),
            Op::SetClientIdConfirm { clientid, verifier } => {
                self.op_setclientid_confirm(*clientid, *verifier)
            }
            Op::Close { seqid, stateid } => self.op_close(*seqid, stateid),
            Op::OpenDowngrade {
                stateid,
                seqid,
                share_access,
                share_deny,
            } => self.op_open_downgrade(stateid, *seqid, *share_access, *share_deny),
            Op::Lock {
                locktype,
                reclaim,
                offset,
                length,
                new_lock_owner,
                open_seqid,
                open_stateid,
                lock_seqid,
                lock_stateid,
                lock_owner,
            } => self.op_lock(
                *locktype,
                *reclaim,
                *offset,
                *length,
                *new_lock_owner,
                *open_seqid,
                open_stateid,
                *lock_seqid,
                lock_stateid,
                lock_owner,
            ),
            Op::LockU {
                locktype,
                seqid,
                stateid,
                offset,
                length,
            } => self.op_locku(*locktype, *seqid, stateid, *offset, *length),
            Op::Renew { clientid } => self.op_renew(*clientid),
            Op::ExchangeId {
                verifier,
                owner,
                flags,
            } => self.op_exchange_id(*verifier, owner, *flags),
            Op::CreateSession {
                clientid,
                sequence,
                max_slots,
            } => self.op_create_session(*clientid, *sequence, *max_slots),
            Op::DestroySession { sessionid } => self.op_destroy_session(*sessionid),
            Op::Sequence { .. } => {
                // SEQUENCE is handled in run(); reaching exec means it was
                // not the first op, which is a protocol violation.
                OpResult::err(OP_SEQUENCE, NFS4ERR_BADSESSION)
            }
            Op::DestroyClientid { clientid } => self.op_destroy_clientid(*clientid),
            Op::LayoutGet {
                offset,
                length,
                minlength,
            } => self.op_layoutget(*offset, *length, *minlength),
            Op::LayoutCommit {
                offset,
                length,
                blocks,
                new_size,
            } => self.op_layoutcommit(*offset, *length, blocks, *new_size),
            Op::LayoutReturn { offset, length } => self.op_layoutreturn(*offset, *length),
        }
    }

    fn op_exchange_id(&mut self, verifier: [u8; 8], owner: &[u8], _flags: u32) -> OpResult {
        let (clientid, seq) = self
            .shared
            .sessions
            .lock()
            .unwrap()
            .exchange_id(verifier, owner.to_vec());
        let mut w = Writer::new();
        w.u64(clientid);
        w.u32(seq); // sequenceid for CREATE_SESSION
        w.u32(0); // flags
                  // server_owner: verifier + owner
        w.opaque_fixed(&[0u8; 8]); // server verifier (zero)
                                   // The old project name stays in both: a client that sees another
                                   // owner or scope after the upgrade takes this for another server
                                   // and gives up its state instead of reclaiming it (RFC 8881
                                   // §2.10.4).
        w.string(b"cownfs");
        // server_scope
        w.string(b"cownfs");
        OpResult::ok(OP_EXCHANGE_ID, w.into_bytes())
    }

    fn op_create_session(&mut self, clientid: u64, sequence: u32, max_slots: u32) -> OpResult {
        let sid = match self
            .shared
            .sessions
            .lock()
            .unwrap()
            .create_session(clientid, sequence, max_slots)
        {
            Some(id) => id,
            None => return OpResult::err(OP_CREATE_SESSION, NFS4ERR_STALE_CLIENTID),
        };
        let mut w = Writer::new();
        w.opaque_fixed(&sid);
        w.u32(sequence);
        w.u32(0); // flags
                  // fore_chan_attrs (simplified)
        w.u32(0); // headerpadsize
        w.u32(1024 * 1024); // maxreq_sz
        w.u32(1024 * 1024); // maxresp_sz
        w.u32(64 * 1024); // maxresp_cached
        w.u32(16); // maxops
        w.u32(max_slots); // maxreqs
        OpResult::ok(OP_CREATE_SESSION, w.into_bytes())
    }

    fn op_destroy_session(&mut self, sessionid: [u8; 16]) -> OpResult {
        let ok = self
            .shared
            .sessions
            .lock()
            .unwrap()
            .destroy_session(&sessionid);
        if ok {
            OpResult::ok(OP_DESTROY_SESSION, Vec::new())
        } else {
            OpResult::err(OP_DESTROY_SESSION, NFS4ERR_BADSESSION)
        }
    }

    fn op_destroy_clientid(&mut self, clientid: u64) -> OpResult {
        let ok = self
            .shared
            .sessions
            .lock()
            .unwrap()
            .destroy_client(clientid);
        if ok {
            OpResult::ok(OP_DESTROY_CLIENTID, Vec::new())
        } else {
            OpResult::err(OP_DESTROY_CLIENTID, NFS4ERR_STALE_CLIENTID)
        }
    }

    /// Read one block from the data server, verifying the transport.
    /// Returns (data, checksum).
    fn ds_read_block(addr: &str, block_id: u64) -> Result<(Vec<u8>, u64), String> {
        use std::io::{Read, Write};
        let mut s = std::net::TcpStream::connect(addr).map_err(|e| format!("ds connect: {e}"))?;
        s.write_all(&0x4453_3031u32.to_be_bytes())
            .map_err(|e| e.to_string())?;
        s.write_all(&1u32.to_be_bytes())
            .map_err(|e| e.to_string())?;
        s.write_all(&[1u8]).map_err(|e| e.to_string())?; // READ
        s.write_all(&block_id.to_be_bytes())
            .map_err(|e| e.to_string())?;
        let mut st = [0u8; 4];
        s.read_exact(&mut st).map_err(|e| e.to_string())?;
        if u32::from_be_bytes(st) != 0 {
            return Err("ds read failed".into());
        }
        let mut data = vec![0u8; 4096];
        s.read_exact(&mut data).map_err(|e| e.to_string())?;
        let mut sum = [0u8; 8];
        s.read_exact(&mut sum).map_err(|e| e.to_string())?;
        Ok((data, u64::from_be_bytes(sum)))
    }

    fn op_layoutget(&mut self, offset: u64, length: u64, minlength: u64) -> OpResult {
        let sessionid = match self.session41 {
            Some(s) => s,
            None => return OpResult::err(OP_LAYOUTGET, NFS4ERR_BADSESSION),
        };
        let ds_addr = match &self.shared.ds_addr {
            Some(a) => a.clone(),
            None => return OpResult::err(OP_LAYOUTGET, NFS4ERR_NOTSUPP),
        };
        let ino = match self.current_live(OP_LAYOUTGET) {
            Ok(i) => i,
            Err(r) => return r,
        };
        if !self.writable() {
            return OpResult::err(OP_LAYOUTGET, NFS4ERR_ROFS);
        }
        // Every layout is for writing.
        let allowed = self.check_write(&self.fs(), ino);
        if let Err(st) = allowed {
            return OpResult::err(OP_LAYOUTGET, st);
        }
        // Cap the layout length at 1 MiB per LAYOUTGET in v1.
        let length = length.min(1024 * 1024).max(minlength.min(1024 * 1024));
        let layout = self
            .shared
            .layouts
            .lock()
            .unwrap()
            .layout_get(sessionid, ino, offset, length);

        let mut w = Writer::new();
        w.u32(1); // return_on_close = true
                  // stateid for the layout (simplified: session-derived)
        let mut stateid = [0u8; 16];
        stateid[..8].copy_from_slice(&layout.first_block_id.to_be_bytes());
        stateid[8..].copy_from_slice(&sessionid[..8]);
        w.opaque_fixed(&stateid);
        // layout4 array: one file-layout segment.
        w.u32(1); // count
        w.u32(LAYOUT4_NFSV4_1_FILES);
        w.u64(offset);
        w.u64(length);
        w.u32(2); // iomode RW
                  // nfsv4_1_file_layout4 body: deviceid + util + first_stripe_index +
                  // pattern_offset + stripe_indices + array of (block_id, nblocks).
                  // v1: single DS, so deviceid indexes the one configured DS.
        let mut body = Writer::new();
        body.opaque_fixed(&[0u8; 16]); // deviceid (index 0)
        body.u32(0); // util
        body.u32(0); // first_stripe_index
        body.u64(offset); // pattern_offset
        body.u32(0); // stripe_indices: empty (single DS)
        body.u32(layout.nblocks as u32);
        for i in 0..layout.nblocks {
            body.u64(layout.first_block_id + i);
        }
        // DS address as a counted string after the opaque body.
        let body_bytes = body.into_bytes();
        w.opaque(&body_bytes);
        w.string(ds_addr.as_bytes());
        OpResult::ok(OP_LAYOUTGET, w.into_bytes())
    }

    fn op_layoutcommit(
        &mut self,
        offset: u64,
        length: u64,
        blocks: &[(u64, u64)],
        new_size: Option<u64>,
    ) -> OpResult {
        let sessionid = match self.session41 {
            Some(s) => s,
            None => return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_BADSESSION),
        };
        let ds_addr = match &self.shared.ds_addr {
            Some(a) => a.clone(),
            None => return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_NOTSUPP),
        };
        let ino = match self.current_live(OP_LAYOUTCOMMIT) {
            Ok(i) => i,
            Err(r) => return r,
        };
        if !self.writable() {
            return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_ROFS);
        }
        // The commit must fall inside an outstanding, non-recalled layout.
        {
            let layouts = self.shared.layouts.lock().unwrap();
            match layouts.find(&sessionid, ino, offset, length) {
                None => return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_BADSESSION),
                Some(l) if l.recalled => {
                    return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_RECALLCONFLICT)
                }
                Some(_) => {}
            }
        }
        // Verify each block from the DS and write it into the CoW file.
        // Blocks are in offset order, 4KiB each.
        let mut fs = self.shared.fs.write().unwrap();
        let inode = match self.check_write(&fs, ino) {
            Ok(i) => i,
            Err(st) => return OpResult::err(OP_LAYOUTCOMMIT, st),
        };
        for (i, (block_id, expect_sum)) in blocks.iter().enumerate() {
            let (data, ds_sum) = match Self::ds_read_block(&ds_addr, *block_id) {
                Ok(x) => x,
                Err(_e) => return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_SERVERFAULT),
            };
            if ds_sum != *expect_sum {
                // Client lied or DS corrupted: refuse the commit.
                return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_BADSESSION);
            }
            // Only write the in-range tail of the last block.
            let off = offset + (i as u64) * 4096;
            let mut chunk = &data[..];
            if off + 4096 > offset + length {
                chunk = &chunk[..(offset + length - off) as usize];
            }
            if i == 0 && self.drop_setid(&mut fs, ino, &inode).is_err() {
                return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_SERVERFAULT);
            }
            if let Err(_) = fs.write(ino, off, chunk) {
                return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_SERVERFAULT);
            }
        }
        if let Some(sz) = new_size {
            use churnfs_core::engine::SetAttrs;
            if blocks.is_empty() && self.drop_setid(&mut fs, ino, &inode).is_err() {
                return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_SERVERFAULT);
            }
            if fs
                .setattr(
                    ino,
                    &SetAttrs {
                        size: Some(sz),
                        ..Default::default()
                    },
                )
                .is_err()
            {
                return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_SERVERFAULT);
            }
        }
        // Atomic CoW commit: the pointer swing.
        if let Err(_) = fs.commit() {
            return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_SERVERFAULT);
        }
        let mut w = Writer::new();
        w.bool(false); // no new size info to return
        OpResult::ok(OP_LAYOUTCOMMIT, w.into_bytes())
    }

    fn op_layoutreturn(&mut self, offset: u64, length: u64) -> OpResult {
        let sessionid = match self.session41 {
            Some(s) => s,
            None => return OpResult::err(OP_LAYOUTRETURN, NFS4ERR_BADSESSION),
        };
        let ino = match self.current_live(OP_LAYOUTRETURN) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let n = self
            .shared
            .layouts
            .lock()
            .unwrap()
            .layout_return(&sessionid, ino, offset, length);
        let mut w = Writer::new();
        w.u32(if n > 0 { 0 } else { 1 }); // status: 0 = returned
        OpResult::ok(OP_LAYOUTRETURN, w.into_bytes())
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

    fn op_lookup(&mut self, name: &[u8], opnum: u32) -> OpResult {
        if let Err(e) = Self::check_name(name, opnum) {
            return e;
        }
        let cfh = match self.cfh {
            Some(fh) => fh,
            None => return OpResult::err(opnum, NFS4ERR_NOFILEHANDLE),
        };
        // Admission-control overflow (§4.1 step 5): at the client cap, a
        // LOOKUP issued against the filesystem root is a fresh mount
        // attempt — redirect it to the overflow server via NFS4ERR_MOVED.
        // Existing clients hold filehandles and rarely re-lookup root.
        if let Fh::Live(ino) = cfh {
            if ino == ROOT_INO
                && self.shared.overflow_addr.is_some()
                && self.shared.state.at_client_cap()
            {
                self.cfh = Some(Fh::Live(ROOT_INO));
                return OpResult::err(opnum, NFS4ERR_MOVED);
            }
        }
        if name == b".." {
            return self.op_lookupp_inner(opnum);
        }
        if Self::is_hidden(cfh, name) {
            return OpResult::err(opnum, NFS4ERR_NOENT);
        }
        let found = self.lookup_in(&self.fs(), cfh, name);
        match found {
            Ok(Some(child_fh)) => {
                self.cfh = Some(child_fh);
                // Referral: only for live files.
                if let Fh::Live(child_ino) = child_fh {
                    if self.shared.referrals.lookup(child_ino).is_some() {
                        return OpResult::err(opnum, NFS4ERR_MOVED);
                    }
                }
                OpResult::ok(opnum, Vec::new())
            }
            Ok(None) => OpResult::err(opnum, NFS4ERR_NOENT),
            Err(st) => OpResult::err(opnum, st),
        }
    }

    /// Look up `name` (not "..") in `dir`, if the caller may search it.
    fn lookup_in(&self, fs: &Fs, dir: Fh, name: &[u8]) -> Result<Option<Fh>, u32> {
        let inode = self.check_search(fs, dir)?;
        if name == b"." {
            return Ok(Some(dir));
        }
        match dir {
            // ".snapshots" in any directory is the virtual directory.
            Fh::Live(_) if name == b".snapshots" => {
                if inode.ftype != FTYPE_DIR {
                    return Err(NFS4ERR_NOTDIR);
                }
                Ok(Some(Fh::SnapshotsDir))
            }
            Fh::Live(ino) => {
                let found = fs.lookup(ino, name).map_err(fs_to_nfs)?;
                Ok(found.map(|(child, _)| Fh::Live(child)))
            }
            Fh::SnapshotsDir => {
                let snaps = fs.snapshot_list().map_err(|_| NFS4ERR_IO)?;
                Ok(snaps
                    .into_iter()
                    .find(|(_, snap_name)| snap_name == name)
                    .map(|(id, _)| Fh::Snapshot {
                        snap_id: id as u32,
                        ino: ROOT_INO,
                    }))
            }
            Fh::Snapshot { snap_id, ino } => {
                let found = fs
                    .snapshot_lookup(snap_id as u64, ino, name)
                    .map_err(fs_to_nfs)?;
                Ok(found.map(|(ino, _)| Fh::Snapshot { snap_id, ino }))
            }
        }
    }

    fn op_lookupp(&mut self) -> OpResult {
        self.op_lookupp_inner(OP_LOOKUPP)
    }

    fn op_lookupp_inner(&mut self, opnum: u32) -> OpResult {
        let fh = match self.cfh {
            Some(fh) => fh,
            None => return OpResult::err(opnum, NFS4ERR_NOFILEHANDLE),
        };
        let parent = self.parent_of(&self.fs(), fh);
        match parent {
            Ok(parent) => {
                self.cfh = Some(parent);
                OpResult::ok(opnum, Vec::new())
            }
            Err(st) => OpResult::err(opnum, st),
        }
    }

    /// The parent of `fh`, if the caller may search `fh`.
    fn parent_of(&self, fs: &Fs, fh: Fh) -> Result<Fh, u32> {
        self.check_search(fs, fh)?;
        match fh {
            // Root's parent is itself.
            Fh::Live(ROOT_INO) => Ok(fh),
            Fh::Live(ino) => match fs.lookup(ino, b"..").map_err(fs_to_nfs)? {
                Some((parent, _)) => Ok(Fh::Live(parent)),
                None => Err(NFS4ERR_NOENT),
            },
            // Parent of .snapshots is the live root (simplification).
            Fh::SnapshotsDir => Ok(Fh::Live(ROOT_INO)),
            // Snapshot root's parent is .snapshots dir.
            Fh::Snapshot { ino: ROOT_INO, .. } => Ok(Fh::SnapshotsDir),
            // TODO: proper parent lookup within snapshot.
            // For now, go to snapshot root.
            Fh::Snapshot { snap_id, .. } => Ok(Fh::Snapshot {
                snap_id,
                ino: ROOT_INO,
            }),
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

    /// Build a `FileAttrs` for the given inode, including filesystem-level
    /// space statistics needed by the REQUIRED/RECOMMENDED GETATTR attrs.
    /// Filehandle bytes for FATTR4_FILEHANDLE, matching the Fh variant.
    /// Snapshot objects get snapshot filehandles so clients can PUTFH them
    /// back; a live filehandle here would fail validation with STALE.
    fn fh_attr_bytes(&self, fh: &Fh, inode: &Inode) -> Vec<u8> {
        let fs_uuid = self.fs().uuid();
        match fh {
            Fh::Live(ino) => FileHandle {
                fs_uuid,
                inode: *ino,
                gen: inode.gen as u32,
            }
            .to_bytes()
            .to_vec(),
            Fh::SnapshotsDir => SnapFileHandle {
                fs_uuid,
                snap_id: 0,
                inode: 0,
            }
            .to_bytes()
            .to_vec(),
            Fh::Snapshot { snap_id, ino } => SnapFileHandle {
                fs_uuid,
                snap_id: *snap_id,
                inode: *ino,
            }
            .to_bytes()
            .to_vec(),
        }
    }

    fn make_file_attrs(&self, ino: u64, inode: &Inode, fh_bytes: Vec<u8>) -> FileAttrs {
        let ftype = match inode.ftype {
            FTYPE_DIR => NF4DIR,
            FTYPE_SYMLINK => NF4LNK,
            _ => NF4REG,
        };
        let total_blocks = self.fs().block_count();
        let free_blocks = self.fs().free_block_count();
        let fs_uuid = self.fs().uuid();
        let block_size: u64 = 4096;
        FileAttrs {
            ftype,
            size: inode.size,
            fileid: ino,
            mode: inode.mode,
            nlink: inode.nlink,
            fsid_major: u64::from_be_bytes(fs_uuid[..8].try_into().unwrap()),
            fsid_minor: u64::from_be_bytes(fs_uuid[8..].try_into().unwrap()),
            fh: fh_bytes,
            uid: inode.uid,
            gid: inode.gid,
            atime: inode.atime,
            mtime: inode.mtime,
            ctime: inode.ctime,
            // CHANGE: use ctime as a monotonically increasing change counter.
            // ctime is updated on every metadata/data change, so it works as
            // a per-object change indicator (RFC 7530 §5.8.1.4).
            change: inode.ctime,
            space_total: total_blocks * block_size,
            space_free: free_blocks * block_size,
            // Rough inode estimates: 1 inode per 16 KiB (4 blocks) used.
            files_total: total_blocks / 4,
            files_free: free_blocks / 4,
            fs_locations: self
                .shared
                .referrals
                .lookup(ino)
                .map(|targets| {
                    targets
                        .iter()
                        .map(|t| {
                            let server = if t.port == 2049 {
                                t.server.clone()
                            } else {
                                format!("{}:{}", t.server, t.port)
                            };
                            (server, t.path.clone())
                        })
                        .collect()
                })
                .or_else(|| {
                    // Admission-control overflow (§4.1 step 5): at the cap,
                    // advertise the overflow server so a redirected client
                    // knows where to go.
                    if ino == ROOT_INO && self.shared.state.at_client_cap() {
                        self.shared
                            .overflow_addr
                            .as_ref()
                            .map(|addr| vec![(addr.clone(), "/".to_string())])
                    } else {
                        None
                    }
                })
                .map(|locs| (String::new(), locs)),
        }
    }

    fn op_getattr(&self, mask: &AttrMask) -> OpResult {
        let fh = match self.current(OP_GETATTR) {
            Ok(fh) => fh,
            Err(r) => return r,
        };
        let inode = Self::inode_of(&self.fs(), fh);
        let inode = match inode {
            Ok(i) => i,
            Err(st) => return OpResult::err(OP_GETATTR, st),
        };
        let ino = match fh {
            Fh::Live(ino) | Fh::Snapshot { ino, .. } => ino,
            Fh::SnapshotsDir => u64::MAX,
        };
        let fh_bytes = self.fh_attr_bytes(&fh, &inode);
        let fa = self.make_file_attrs(ino, &inode, fh_bytes);
        let vals = AttrValues::encode(mask, &fa);
        let mut w = Writer::new();
        vals.encode_result(&mut w);
        OpResult::ok(OP_GETATTR, w.into_bytes())
    }

    /// Attributes of a READDIR entry whose directory the caller may list but
    /// not search: an error in their place if the client asked for it, else
    /// the whole READDIR fails (as knfsd).
    fn denied_entry_attrs(mask: &AttrMask) -> Result<AttrValues, OpResult> {
        if !mask.wants(FATTR4_RDATTR_ERROR) {
            return Err(OpResult::err(OP_READDIR, NFS4ERR_ACCESS));
        }
        Ok(AttrValues {
            mask: AttrMask {
                words: vec![1 << FATTR4_RDATTR_ERROR, 0],
            },
            values: NFS4ERR_ACCESS.to_be_bytes().to_vec(),
        })
    }

    fn op_readdir(&self, cookie: u64, _dircount: u32, maxcount: u32, mask: &AttrMask) -> OpResult {
        let fh = match self.current(OP_READDIR) {
            Ok(fh) => fh,
            Err(r) => return r,
        };
        // Cookies 1 and 2 are reserved (pynfs RDDR10).
        if cookie == 1 || cookie == 2 {
            return OpResult::err(OP_READDIR, NFS4ERR_BAD_COOKIE);
        }
        // maxcount=0 can never hold an entry (pynfs RDDR7).
        if maxcount == 0 {
            return OpResult::err(OP_READDIR, NFS4ERR_TOOSMALL);
        }
        // Get directory entries based on filehandle type.
        // Returns (name, child_fh, ftype) for each entry.
        enum EntryFh {
            Snap(u32, u64),
        }
        // For live directories, page through readdir_paged to avoid
        // materializing huge directories in memory (C2). Cookies are
        // 3-based indices (1 and 2 reserved); cookie 0 starts at the
        // beginning. The B-tree ordering is deterministic, so index-based
        // cookies are stable across calls.
        if let Fh::Live(ino) = fh {
            return self.op_readdir_paged(ino, cookie, maxcount, mask);
        }
        // May the caller see more than the names?
        let mut search = true;
        let entries: Vec<(Vec<u8>, EntryFh, u8)> = match fh {
            Fh::Live(_) => unreachable!("handled above"),
            Fh::SnapshotsDir => {
                let snaps = match self.fs().snapshot_list() {
                    Ok(s) => s,
                    Err(_) => return OpResult::err(OP_READDIR, NFS4ERR_IO),
                };
                snaps
                    .into_iter()
                    .map(|(id, name)| (name, EntryFh::Snap(id as u32, ROOT_INO), 2))
                    .collect()
            }
            Fh::Snapshot { snap_id, ino } => {
                let listed = {
                    let fs = self.fs();
                    self.check_dir(&fs, fh, perm::R).and_then(|dir| {
                        let entries = fs.snapshot_readdir(snap_id as u64, ino);
                        Ok((dir, entries.map_err(fs_to_nfs)?))
                    })
                };
                let (dir, snap_entries) = match listed {
                    Ok(l) => l,
                    Err(st) => return OpResult::err(OP_READDIR, st),
                };
                search = perm::may(&self.cred, &dir, perm::X);
                snap_entries
                    .into_iter()
                    .map(|(name, child_ino, typ)| (name, EntryFh::Snap(snap_id, child_ino), typ))
                    .collect()
            }
        };
        // cookie 0 starts at the beginning; otherwise resume after the
        // entry whose cookie matches. Cookies are 3-based (1 and 2 are
        // reserved per pynfs RDDR10).
        let start = if cookie == 0 {
            0
        } else {
            (cookie - 2) as usize
        };
        let mut w = Writer::new();
        w.u64(0); // cookieverf (we don't change directories mid-read)
        let mut bytes_used: u32 = 16; // cookieverf + eof flag estimate
        let max = maxcount.min(1024 * 1024);
        let mut emitted = 0usize;
        let mut eof = true;
        for (idx, (name, child_fh, _typ)) in entries.iter().enumerate().skip(start) {
            let vals = if search {
                let (attr_ino, inode, fh_for_attr) = match child_fh {
                    EntryFh::Snap(snap_id, child_ino) => {
                        let inode = match self.fs().snapshot_getattr(*snap_id as u64, *child_ino) {
                            Ok(i) => i,
                            Err(_) => continue,
                        };
                        // Use a synthetic ino for attrs (snap_id in high bits).
                        (
                            (*snap_id as u64) << 32 | *child_ino,
                            inode,
                            Fh::Snapshot {
                                snap_id: *snap_id,
                                ino: *child_ino,
                            },
                        )
                    }
                };
                let fh_bytes = self.fh_attr_bytes(&fh_for_attr, &inode);
                let fa = self.make_file_attrs(attr_ino, &inode, fh_bytes);
                AttrValues::encode(mask, &fa)
            } else {
                match Self::denied_entry_attrs(mask) {
                    Ok(v) => v,
                    Err(r) => return r,
                }
            };
            // entry: cookie, name, attrs, next-entry flag
            let mut ew = Writer::new();
            ew.u64((idx + 3) as u64); // 3-based: 1 and 2 are reserved
            ew.opaque(name);
            vals.encode_result(&mut ew);
            let entry_bytes = ew.bytes().len() as u32 + 4; // + value_follows
            if bytes_used + entry_bytes > max && emitted > 0 {
                // Doesn't fit; more entries remain.
                eof = false;
                break;
            }
            w.u32(1); // value_follows
            w.raw(ew.bytes());
            bytes_used += entry_bytes;
            emitted += 1;
        }
        w.u32(0); // no more entries
        w.bool(eof);
        OpResult::ok(OP_READDIR, w.into_bytes())
    }

    /// Paged READDIR for live directories (C2). Uses `Fs::readdir_paged`
    /// to stream entries without materializing the whole directory.
    /// Cookies are 3-based indices, stable across calls.
    fn op_readdir_paged(&self, ino: u64, cookie: u64, maxcount: u32, mask: &AttrMask) -> OpResult {
        // cookie 0 starts at the beginning; otherwise resume after the
        // entry whose cookie matches.
        let start_idx = if cookie == 0 {
            0
        } else {
            (cookie - 2) as usize
        };
        let max = maxcount.min(1024 * 1024);
        let mut w = Writer::new();
        w.u64(0); // cookieverf
        let mut bytes_used: u32 = 16;
        let mut emitted = 0usize;
        let mut idx = 0usize; // absolute index in the directory
        let mut start_after: Option<Vec<u8>> = None;
        let mut eof = false;
        // Page size: bounded memory per fetch, amortized syscalls.
        const PAGE: usize = 128;
        loop {
            let listed = {
                let fs = self.fs();
                self.check_dir(&fs, Fh::Live(ino), perm::R).and_then(|dir| {
                    let page = fs.readdir_paged(ino, start_after.as_deref(), PAGE);
                    Ok((dir, page.map_err(fs_to_nfs)?))
                })
            };
            let (dir, (page, has_more)) = match listed {
                Ok(l) => l,
                Err(st) => return OpResult::err(OP_READDIR, st),
            };
            // May the caller see more than the names?
            let search = perm::may(&self.cred, &dir, perm::X);
            if page.is_empty() {
                eof = true;
                break;
            }
            let mut page_done = false;
            for (name, child_ino, _typ) in &page {
                if idx < start_idx {
                    idx += 1;
                    continue;
                }
                let vals = if search {
                    let inode = match self.fs().getattr(*child_ino) {
                        Ok(i) => i,
                        Err(_) => {
                            idx += 1;
                            continue;
                        }
                    };
                    let fh_for_attr = Fh::Live(*child_ino);
                    let fh_bytes = self.fh_attr_bytes(&fh_for_attr, &inode);
                    let fa = self.make_file_attrs(*child_ino, &inode, fh_bytes);
                    AttrValues::encode(mask, &fa)
                } else {
                    match Self::denied_entry_attrs(mask) {
                        Ok(v) => v,
                        Err(r) => return r,
                    }
                };
                let mut ew = Writer::new();
                ew.u64((idx + 3) as u64); // 3-based: 1 and 2 are reserved
                ew.opaque(name);
                vals.encode_result(&mut ew);
                let entry_bytes = ew.bytes().len() as u32 + 4; // + value_follows
                if bytes_used + entry_bytes > max && emitted > 0 {
                    // Doesn't fit; more entries remain.
                    eof = false;
                    page_done = true;
                    break;
                }
                w.u32(1); // value_follows
                w.raw(ew.bytes());
                bytes_used += entry_bytes;
                emitted += 1;
                idx += 1;
            }
            if page_done {
                break;
            }
            // Advance the cursor to the last name in this page.
            start_after = page.last().map(|(n, _, _)| n.clone());
            if !has_more {
                eof = true;
                break;
            }
        }
        w.u32(0); // no more entries
        w.bool(eof);
        OpResult::ok(OP_READDIR, w.into_bytes())
    }

    fn op_read(&self, offset: u64, count: u32) -> OpResult {
        let fh = match self.current(OP_READ) {
            Ok(fh) => fh,
            Err(r) => return r,
        };
        // A symlink gives its target here too, not only with READLINK.
        let read = self.read_file(&self.fs(), fh, offset, count.min(1024 * 1024) as usize);
        let (data, size) = match read {
            Ok(r) => r,
            Err(st) => return OpResult::err(OP_READ, st),
        };
        let eof = offset + data.len() as u64 >= size;
        let mut w = Writer::new();
        w.bool(eof);
        w.opaque(&data);
        OpResult::ok(OP_READ, w.into_bytes())
    }

    /// READLINK: the target of a symlink, which anyone may read.
    fn op_readlink(&self) -> OpResult {
        let target = self.current(OP_READLINK).and_then(|fh| {
            let fs = self.fs();
            let read = Self::inode_of(&fs, fh).and_then(|inode| match inode.ftype {
                FTYPE_SYMLINK => self.read_file(&fs, fh, 0, inode.size as usize),
                _ => Err(NFS4ERR_INVAL),
            });
            read.map_err(|st| OpResult::err(OP_READLINK, st))
        });
        match target {
            Ok((target, _)) => {
                let mut w = Writer::new();
                w.opaque(&target);
                OpResult::ok(OP_READLINK, w.into_bytes())
            }
            Err(r) => r,
        }
    }

    /// Read from a file the caller may read. Returns the data and the file's
    /// size.
    fn read_file(&self, fs: &Fs, fh: Fh, offset: u64, len: usize) -> Result<(Vec<u8>, u64), u32> {
        let inode = Self::inode_of(fs, fh)?;
        if inode.ftype == FTYPE_DIR {
            return Err(NFS4ERR_ISDIR);
        }
        if !perm::may_read(&self.cred, &inode) {
            return Err(NFS4ERR_ACCESS);
        }
        let data = match fh {
            Fh::Live(ino) => fs.read(ino, offset, len),
            Fh::Snapshot { snap_id, ino } => fs.snapshot_read(snap_id as u64, ino, offset, len),
            Fh::SnapshotsDir => return Err(NFS4ERR_ISDIR),
        };
        Ok((data.map_err(fs_to_nfs)?, inode.size))
    }

    /// Extract mode/owner/group (and, for OPEN, size) from createattrs
    /// (fattr4). OWNER/OWNER_GROUP stay raw XDR strings; `new_object`
    /// parses them.
    ///
    /// `allow_size`: OPEN(UNCHECKED4/GUARDED4) may carry SIZE — Linux sends
    /// size=0 for `O_CREAT|O_TRUNC` (RFC 7530 §16.16.5). CREATE has no use
    /// for it, so there it stays INVAL like every other unsupported attr.
    fn parse_createattrs(attrs: &[(u32, Vec<u8>)], allow_size: bool) -> Result<CreateAttrs, u32> {
        let mut ca = CreateAttrs {
            mode: 0o644,
            owner: None,
            group: None,
            size: None,
            attrset: AttrMask { words: vec![0, 0] },
        };
        for (attr, val) in attrs {
            match *attr {
                FATTR4_MODE => {
                    if val.len() >= 4 {
                        ca.mode = u32::from_be_bytes(val[..4].try_into().unwrap());
                    }
                }
                FATTR4_SIZE if allow_size => {
                    if val.len() >= 8 {
                        ca.size = Some(u64::from_be_bytes(val[..8].try_into().unwrap()));
                    }
                }
                FATTR4_OWNER => ca.owner = Some(val.clone()),
                FATTR4_OWNER_GROUP => ca.group = Some(val.clone()),
                // Read-only or unsupported attrs in CREATE -> INVAL (pynfs CR11).
                _ => return Err(NFS4ERR_INVAL),
            }
            ca.attrset.words[(*attr / 32) as usize] |= 1 << (*attr % 32);
        }
        Ok(ca)
    }

    /// Owner, group and mode of a new object in `dir`. The caller holds the
    /// lock and creates the object under the same guard.
    fn new_object(
        &self,
        fs: &Fs,
        dir: u64,
        ca: &CreateAttrs,
        is_dir: bool,
    ) -> Result<(u32, u32, u32), u32> {
        let parent = fs.getattr(dir).map_err(fs_to_nfs)?;
        let id = |val: &Option<Vec<u8>>| {
            val.as_deref()
                .map(|v| perm::parse_id(fattr_str(v)))
                .transpose()
        };
        let (uid, gid) = perm::new_owner(&self.cred, &parent, id(&ca.owner)?, id(&ca.group)?)?;
        // Only members of a group (and root) may make a setgid file for it.
        let mut mode = ca.mode;
        if self.cred.uid != 0 && !self.cred.in_group(gid) {
            mode &= !S_ISGID;
        }
        // A directory in a setgid directory is setgid too.
        let inherit = if is_dir { parent.mode & S_ISGID } else { 0 };
        Ok((uid, gid, mode | inherit))
    }

    fn op_open(
        &mut self,
        seqid: u32,
        clientid: u64,
        owner: &[u8],
        share_access: u32,
        share_deny: u32,
        opentype: u32,
        createmode: u32,
        createattrs: &[(u32, Vec<u8>)],
        createverf: &[u8; 8],
        claim_type: u32,
        filename: &[u8],
    ) -> OpResult {
        // P5: support CLAIM_NULL (open by name) with optional CREATE.
        // P6 will add real share/state management.
        // Grace/reclaim (RFC 7530 §8.4): CLAIM_PREVIOUS(1) reclaims a
        // pre-restart open; other non-null claims are unsupported.
        if claim_type == 1 {
            return self.op_open_reclaim(seqid, clientid, owner, share_access, share_deny);
        }
        if claim_type != 0 {
            return OpResult::err(OP_OPEN, NFS4ERR_NOTSUPP);
        }
        if let Err(e) = Self::check_name(filename, OP_OPEN) {
            return e;
        }
        // Resolve the directory handle: live or snapshot. Snapshot handles
        // allow read-only opens (no CREATE, no WRITE share access).
        let create = opentype == OPEN4_CREATE;
        let dir = match self.current(OP_OPEN) {
            Ok(Fh::SnapshotsDir) => return OpResult::err(OP_OPEN, NFS4ERR_ISDIR),
            Ok(Fh::Snapshot { .. }) if create || share_access & OPEN4_SHARE_ACCESS_WRITE != 0 => {
                return OpResult::err(OP_OPEN, NFS4ERR_ROFS);
            }
            Ok(fh) => fh,
            Err(r) => return r,
        };
        if Self::is_hidden(dir, filename) {
            let status = if create {
                NFS4ERR_ACCESS
            } else {
                NFS4ERR_NOENT
            };
            return OpResult::err(OP_OPEN, status);
        }
        // An OPEN that state.open() below would refuse must not create or
        // truncate anything: the client repeats it, and the mode of a file
        // left behind (0444) could then keep out its own creator.
        match self.shared.state.check_open(clientid, false) {
            Ok(()) => {}
            Err(NfsError::Status(s)) => return OpResult::err(OP_OPEN, s),
            Err(_) => return OpResult::err(OP_OPEN, NFS4ERR_SERVERFAULT),
        }

        // EXCLUSIVE4 (RFC 7530 §16.16.5): the verifier is stored in the new
        // file's atime/mtime (as knfsd does). A retransmitted OPEN finds the
        // file with a matching verifier and succeeds; any other existing
        // file is NFS4ERR_EXIST. The client then sends a SETATTR to put
        // real times (and mode) in place, prompted by the attrset bits.
        let verf_atime = u32::from_be_bytes(createverf[..4].try_into().unwrap()) as u64;
        let verf_mtime = u32::from_be_bytes(createverf[4..].try_into().unwrap()) as u64;
        let exclusive = create && createmode == EXCLUSIVE4;
        let verf_attrs = (1 << (FATTR4_TIME_ACCESS - 32)) | (1 << (FATTR4_TIME_MODIFY - 32));

        // Decide what this OPEN does. Every check is in here.
        let plan = |fs: &Fs| -> Result<OpenPlan, u32> {
            self.check_dir(fs, dir, perm::X)?;
            let found = match dir {
                Fh::Snapshot { snap_id, ino } => fs.snapshot_lookup(snap_id as u64, ino, filename),
                Fh::Live(ino) => fs.lookup(ino, filename),
                Fh::SnapshotsDir => return Err(NFS4ERR_ISDIR),
            };
            let Some((ino, _)) = found.map_err(fs_to_nfs)? else {
                // Snapshots are read-only: CREATE was already rejected above.
                if !create {
                    return Err(NFS4ERR_NOENT);
                }
                if exclusive {
                    return Ok(OpenPlan::Create(CreateAttrs {
                        mode: 0o600,
                        owner: None,
                        group: None,
                        size: None,
                        attrset: AttrMask { words: vec![0, 0] },
                    }));
                }
                return Self::parse_createattrs(createattrs, true).map(OpenPlan::Create);
            };
            if create && createmode == GUARDED4 {
                return Err(NFS4ERR_EXIST);
            }
            let file = match dir {
                Fh::Snapshot { snap_id, .. } => Fh::Snapshot { snap_id, ino },
                _ => Fh::Live(ino),
            };
            let inode = Self::inode_of(fs, file)?;
            let mut truncate = None;
            if exclusive {
                if inode.ftype != FTYPE_FILE
                    || inode.atime != verf_atime
                    || inode.mtime != verf_mtime
                {
                    return Err(NFS4ERR_EXIST);
                }
            } else if create {
                // UNCHECKED4 on an existing file: createattrs apply as a
                // SETATTR would. In practice only SIZE (O_TRUNC) matters;
                // mode/owner are ignored for an existing file.
                truncate = Self::parse_createattrs(createattrs, true)?.size;
                if truncate.is_some() {
                    if inode.ftype == FTYPE_DIR {
                        return Err(NFS4ERR_ISDIR);
                    }
                    if inode.ftype != FTYPE_FILE || share_access & OPEN4_SHARE_ACCESS_WRITE == 0 {
                        return Err(NFS4ERR_INVAL);
                    }
                }
            }
            // A replayed EXCLUSIVE4 is still the creator's own OPEN.
            if !perm::may_open(&self.cred, &inode, share_access, share_deny, exclusive) {
                return Err(NFS4ERR_ACCESS);
            }
            Ok(match truncate {
                Some(size) => OpenPlan::Truncate(ino, size),
                None => OpenPlan::Open(file),
            })
        };

        // A read guard is enough to open a file as it is. To create or
        // truncate, decide again under the write guard that makes the change:
        // things may have moved in between. Not every OPEN takes the write
        // guard, because a commit holds a read guard while it uploads.
        let mut attrset = AttrMask { words: vec![0, 0] };
        let mut created = exclusive;
        let mut planned = plan(&self.fs());
        if let Ok(OpenPlan::Create(_) | OpenPlan::Truncate(..)) = planned {
            let mut fs = self.fs_mut();
            planned = plan(&fs).and_then(|p| match p {
                OpenPlan::Create(ca) => {
                    let Fh::Live(dir_ino) = dir else {
                        return Err(NFS4ERR_ROFS);
                    };
                    self.check_dir(&fs, dir, perm::W)?;
                    let (uid, gid, mode) = self.new_object(&fs, dir_ino, &ca, false)?;
                    let ino = fs
                        .create(dir_ino, filename, mode, uid, gid)
                        .map_err(fs_to_nfs)?;
                    let post = SetAttrs {
                        size: ca.size.filter(|&s| s != 0),
                        atime: exclusive.then_some(verf_atime),
                        mtime: exclusive.then_some(verf_mtime),
                        ..Default::default()
                    };
                    if post.size.is_some() || exclusive {
                        fs.setattr(ino, &post).map_err(fs_to_nfs)?;
                    }
                    attrset = ca.attrset;
                    created = true;
                    Ok(OpenPlan::Open(Fh::Live(ino)))
                }
                OpenPlan::Truncate(ino, size) => {
                    let inode = Self::inode_of(&fs, Fh::Live(ino))?;
                    self.drop_setid(&mut fs, ino, &inode)?;
                    fs.truncate(ino, size).map_err(fs_to_nfs)?;
                    attrset.words[0] |= 1 << FATTR4_SIZE;
                    Ok(OpenPlan::Open(Fh::Live(ino)))
                }
                open => Ok(open),
            });
        }
        let file = match planned {
            Ok(OpenPlan::Open(fh)) => fh,
            Ok(_) => return OpResult::err(OP_OPEN, NFS4ERR_SERVERFAULT),
            Err(st) => return OpResult::err(OP_OPEN, st),
        };
        if exclusive {
            attrset.words[1] |= verf_attrs;
        }

        // Set the current FH to the opened file (snapshot-aware) and record
        // open state. Snapshot inodes are namespaced into the high bits for
        // the state table so they can't collide with live inodes.
        let state_ino = match file {
            Fh::Snapshot { snap_id, ino } => ((snap_id as u64) << 32) | ino,
            Fh::Live(ino) => ino,
            Fh::SnapshotsDir => return OpResult::err(OP_OPEN, NFS4ERR_ISDIR),
        };
        self.cfh = Some(file);
        // P6: create real open state with share reservation checking.
        let open_rec = match self.shared.state.open(
            seqid,
            clientid,
            owner.to_vec(),
            state_ino,
            share_access,
            share_deny,
            false,
        ) {
            Ok(rec) => rec,
            Err(NfsError::Status(s)) => return OpResult::err(OP_OPEN, s),
            Err(_) => return OpResult::err(OP_OPEN, NFS4ERR_SERVERFAULT),
        };
        Self::encode_open_response(&open_rec, &attrset, created)
    }

    /// Encode the OPEN response for an open record (shared by the
    /// CLAIM_NULL and CLAIM_PREVIOUS paths). `attrset` lists the
    /// createattrs the server applied (for EXCLUSIVE4: the attrs that hold
    /// the verifier, which the client must overwrite with a SETATTR).
    ///
    /// `created`: this OPEN made the file. Linux learns that only from
    /// `before` and `after` being different, and then skips its own check
    /// of the mode, so that O_CREAT with mode 0444 can write. PS-08 will put
    /// the real change values here.
    fn encode_open_response(open_rec: &OpenRecord, attrset: &AttrMask, created: bool) -> OpResult {
        let mut w = Writer::new();
        open_rec.stateid.encode(&mut w);
        // change_info4: atomic(bool) + before(u64) + after(u64)  [RFC 7530 §16.16]
        w.bool(true); // atomic
        w.u64(created as u64); // before changeid
        w.u64(0); // after changeid
                  // rflags (OPEN4_RESULT_* bits; 0 = nothing special)
        w.u32(0);
        // attrset: bitmap4 of attributes set during create
        attrset.encode(&mut w);
        // delegation type: OPEN_DELEGATE_NONE = 0
        w.u32(0);
        OpResult::ok(OP_OPEN, w.into_bytes())
    }

    /// OPEN with CLAIM_PREVIOUS (RFC 7530 §8.4): reclaim an open held before
    /// a server restart. The claim carries no filename; the current FH must
    /// already be the file (the client did PUTFH before OPEN).
    fn op_open_reclaim(
        &mut self,
        seqid: u32,
        clientid: u64,
        owner: &[u8],
        share_access: u32,
        share_deny: u32,
    ) -> OpResult {
        let file_ino = match self.current(OP_OPEN) {
            Ok(Fh::Live(ino)) => ino,
            Ok(_) => return OpResult::err(OP_OPEN, NFS4ERR_NOTSUPP),
            Err(r) => return r,
        };
        // The file must still exist, and the caller be allowed to open it.
        // Its owner always is: the mode may be one the owner itself could
        // not open again (O_CREAT with 0444).
        let inode = Self::inode_of(&self.fs(), Fh::Live(file_ino));
        match inode {
            Ok(i) if perm::may_open(&self.cred, &i, share_access, share_deny, true) => {}
            Ok(_) => return OpResult::err(OP_OPEN, NFS4ERR_ACCESS),
            Err(st) => return OpResult::err(OP_OPEN, st),
        }
        let open_rec = match self.shared.state.open(
            seqid,
            clientid,
            owner.to_vec(),
            file_ino,
            share_access,
            share_deny,
            true,
        ) {
            Ok(rec) => rec,
            Err(NfsError::Status(s)) => return OpResult::err(OP_OPEN, s),
            Err(_) => return OpResult::err(OP_OPEN, NFS4ERR_SERVERFAULT),
        };
        Self::encode_open_response(&open_rec, &AttrMask { words: vec![0, 0] }, false)
    }

    fn op_create(
        &mut self,
        ftype: u32,
        linkdata: &[u8],
        name: &[u8],
        attrs: &[(u32, Vec<u8>)],
    ) -> OpResult {
        if let Err(e) = Self::check_name(name, OP_CREATE) {
            return e;
        }
        if let Err(e) = Self::check_dots(name, OP_CREATE) {
            return e;
        }
        let dir_ino = match self.current_live(OP_CREATE) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let ca = match Self::parse_createattrs(attrs, false) {
            Ok(v) => v,
            Err(s) => return OpResult::err(OP_CREATE, s),
        };
        match ftype {
            NF4DIR => {}
            // Empty symlink target is invalid (pynfs CR9a).
            NF4LNK if linkdata.is_empty() => return OpResult::err(OP_CREATE, NFS4ERR_INVAL),
            NF4LNK => {}
            // RFC 7530 16.7: CREATE is for non-regular files; regular files
            // use OPEN. NF4REG via CREATE is NFS4ERR_BADTYPE.
            NF4REG => return OpResult::err(OP_CREATE, NFS4ERR_BADTYPE),
            _ => return OpResult::err(OP_CREATE, NFS4ERR_NOTSUPP),
        }
        let is_dir = ftype == NF4DIR;
        let dir = Fh::Live(dir_ino);
        if Self::is_hidden(dir, name) {
            return OpResult::err(OP_CREATE, NFS4ERR_ACCESS);
        }
        let create = |fs: &mut Fs| {
            self.check_dir(fs, dir, perm::X)?;
            // An existing name is EXIST even where the caller may not
            // create: `mkdir -p` counts on it.
            if fs.lookup(dir_ino, name).map_err(fs_to_nfs)?.is_some() {
                return Err(NFS4ERR_EXIST);
            }
            self.check_dir(fs, dir, perm::W)?;
            let (uid, gid, mode) = self.new_object(fs, dir_ino, &ca, is_dir)?;
            if is_dir {
                fs.mkdir(dir_ino, name, mode, uid, gid)
            } else {
                fs.symlink(dir_ino, name, linkdata, uid, gid)
            }
            .map_err(fs_to_nfs)
        };
        let created = create(&mut self.fs_mut());
        match created {
            Ok(new_ino) => {
                // RFC 7530 §16.4.4: on success the current filehandle is
                // the new object. Clients follow CREATE with GETFH/GETATTR
                // and would otherwise alias the new entry to its parent
                // (Linux: mkdir fails with ELOOP).
                self.cfh = Some(Fh::Live(new_ino));
                let mut w = Writer::new();
                w.bool(true); // atomic
                w.u64(0); // before changeid
                w.u64(0); // after changeid
                ca.attrset.encode(&mut w);
                OpResult::ok(OP_CREATE, w.into_bytes())
            }
            Err(s) => OpResult::err(OP_CREATE, s),
        }
    }

    fn op_remove(&mut self, name: &[u8]) -> OpResult {
        if let Err(e) = Self::check_name(name, OP_REMOVE) {
            return e;
        }
        if let Err(e) = Self::check_dots(name, OP_REMOVE) {
            return e;
        }
        let dir_ino = match self.current_live(OP_REMOVE) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let dir = Fh::Live(dir_ino);
        if Self::is_hidden(dir, name) {
            return OpResult::err(OP_REMOVE, NFS4ERR_NOENT);
        }
        let remove = |fs: &mut Fs| {
            let parent = self.check_dir(fs, dir, perm::W | perm::X)?;
            let (ino, ftype) = self
                .check_delete(fs, dir_ino, &parent, name)?
                .ok_or(NFS4ERR_NOENT)?;
            // Recall any outstanding pNFS layouts before freeing the blocks.
            // (Backchannel CB_LAYOUTRECALL delivery is future work; the recall
            // marks the layouts so commits are rejected with RECALLCONFLICT.)
            // Lock order: Fs, then layouts.
            let recalled = self.shared.layouts.lock().unwrap().recall(ino);
            if recalled > 0 {
                eprintln!("recalled {recalled} layouts for ino {ino} (REMOVE)");
            }
            if ftype == FTYPE_DIR {
                fs.rmdir(dir_ino, name)
            } else {
                fs.unlink(dir_ino, name)
            }
            .map_err(fs_to_nfs)
        };
        let result = remove(&mut self.fs_mut());
        match result {
            Ok(()) => {
                let mut w = Writer::new();
                // change_info4: bool(atomic) + u64(before) + u64(after)
                w.bool(true);
                w.u64(0); // before changeid
                w.u64(0); // after changeid
                OpResult::ok(OP_REMOVE, w.into_bytes())
            }
            Err(s) => OpResult::err(OP_REMOVE, s),
        }
    }

    fn op_secinfo(&mut self, name: &[u8]) -> OpResult {
        // RFC 7530 §16.33: return the security flavors available for `name`.
        // secinfo4 is a discriminated union: for AUTH_SYS (and AUTH_NONE) the
        // arm is `void` — no flavor_info follows (RFC 7530 §16.31.3). We only
        // speak AUTH_SYS, so advertise a single secinfo4 entry. Deliberately
        // do not require the name to exist: macOS sends SECINFO in the create
        // path, and a NOENT here makes it abort the operation instead of
        // proceeding to OPEN(CREATE). (pynfs st_secinfo expects NOENT for
        // missing names; we side with macOS interop — documented deviation.)
        if let Err(e) = Self::check_name(name, OP_SECINFO) {
            return e;
        }
        let mut w = Writer::new();
        w.u32(1); // one secinfo4 entry
        w.u32(1); // rpcsec_flavor = AUTH_SYS (default arm: void)
        OpResult::ok(OP_SECINFO, w.into_bytes())
    }

    fn op_rename(&mut self, old: &[u8], new: &[u8]) -> OpResult {
        if let Err(e) = Self::check_name(old, OP_RENAME) {
            return e;
        }
        if let Err(e) = Self::check_name(new, OP_RENAME) {
            return e;
        }
        if let Err(e) = Self::check_dots(old, OP_RENAME) {
            return e;
        }
        if let Err(e) = Self::check_dots(new, OP_RENAME) {
            return e;
        }
        // RFC 7530 §16.26: saved FH (SAVEFH) = source dir, current FH =
        // target dir.
        let dst_dir = match self.current_live(OP_RENAME) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let src_dir = match self.saved_fh {
            Some(Fh::Live(ino)) => ino,
            Some(_) => return OpResult::err(OP_RENAME, NFS4ERR_ROFS),
            None => return OpResult::err(OP_RENAME, NFS4ERR_NOFILEHANDLE),
        };
        let (src, dst) = (Fh::Live(src_dir), Fh::Live(dst_dir));
        if Self::is_hidden(src, old) {
            return OpResult::err(OP_RENAME, NFS4ERR_NOENT);
        }
        if Self::is_hidden(dst, new) {
            return OpResult::err(OP_RENAME, NFS4ERR_ACCESS);
        }
        let rename = |fs: &mut Fs| {
            let from = self.check_dir(fs, src, perm::W | perm::X)?;
            let to = self.check_dir(fs, dst, perm::W | perm::X)?;
            // Renaming something to itself does nothing, so it needs no
            // right on the entry.
            if src_dir != dst_dir || old != new {
                let (ino, ftype) = self
                    .check_delete(fs, src_dir, &from, old)?
                    .ok_or(NFS4ERR_NOENT)?;
                self.check_delete(fs, dst_dir, &to, new)?;
                // Moving a directory rewrites its "..".
                if ftype == FTYPE_DIR && src_dir != dst_dir {
                    self.check_dir(fs, Fh::Live(ino), perm::W)?;
                }
            }
            fs.rename(src_dir, old, dst_dir, new).map_err(fs_to_nfs)
        };
        let result = rename(&mut self.fs_mut());
        match result {
            Ok(()) => {
                let mut w = Writer::new();
                // change_info4 x2: bool(atomic) + u64(before) + u64(after) [RFC 7530 §16.15]
                w.bool(true);
                w.u64(0);
                w.u64(0);
                w.bool(true);
                w.u64(0);
                w.u64(0);
                OpResult::ok(OP_RENAME, w.into_bytes())
            }
            Err(s) => OpResult::err(OP_RENAME, s),
        }
    }

    fn op_link(&mut self, name: &[u8]) -> OpResult {
        if let Err(e) = Self::check_name(name, OP_LINK) {
            return e;
        }
        if let Err(e) = Self::check_dots(name, OP_LINK) {
            return e;
        }
        // RFC 7530 §16.9: saved FH (SAVEFH) = existing object, current FH
        // = target directory.
        let dir_ino = match self.current_live(OP_LINK) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let file_ino = match self.saved_fh {
            Some(Fh::Live(ino)) => ino,
            Some(_) => return OpResult::err(OP_LINK, NFS4ERR_ROFS),
            None => return OpResult::err(OP_LINK, NFS4ERR_NOFILEHANDLE),
        };
        let dir = Fh::Live(dir_ino);
        if Self::is_hidden(dir, name) {
            return OpResult::err(OP_LINK, NFS4ERR_ACCESS);
        }
        // The linked file itself needs no right: Linux leaves that rule
        // (protected_hardlinks) to the client.
        let link = |fs: &mut Fs| {
            self.check_dir(fs, dir, perm::W | perm::X)?;
            fs.link(file_ino, dir_ino, name).map_err(fs_to_nfs)
        };
        let result = link(&mut self.fs_mut());
        match result {
            Ok(()) => {
                let mut w = Writer::new();
                // change_info4: bool(atomic) + u64(before) + u64(after) [RFC 7530 §16.11]
                w.bool(true);
                w.u64(0);
                w.u64(0);
                OpResult::ok(OP_LINK, w.into_bytes())
            }
            Err(s) => OpResult::err(OP_LINK, s),
        }
    }

    /// RFC 7530 §16.34: SETATTR4res always includes attrsset, even on error.
    fn setattr_err(status: u32) -> OpResult {
        let mut w = Writer::new();
        w.u32(0); // empty bitmap
        OpResult {
            opnum: OP_SETATTR,
            status,
            body: w.into_bytes(),
        }
    }

    fn op_setattr(&mut self, attrs: &[(u32, Vec<u8>)]) -> OpResult {
        let ino = match self.current_live(OP_SETATTR) {
            Ok(i) => i,
            Err(_) => return Self::setattr_err(NFS4ERR_NOFILEHANDLE),
        };
        let mut sa = SetAttrs {
            mode: None,
            uid: None,
            gid: None,
            size: None,
            atime: None,
            mtime: None,
        };
        // Whose clock the times come from decides who may set them.
        let (mut client_time, mut server_time) = (false, false);
        for (attr, val) in attrs {
            match *attr {
                FATTR4_MODE => {
                    if val.len() >= 4 {
                        sa.mode = Some(u32::from_be_bytes(val[..4].try_into().unwrap()));
                    }
                }
                FATTR4_SIZE => {
                    if val.len() >= 8 {
                        sa.size = Some(u64::from_be_bytes(val[..8].try_into().unwrap()));
                    }
                }
                FATTR4_OWNER => match perm::parse_id(fattr_str(val)) {
                    Ok(uid) => sa.uid = Some(uid),
                    Err(s) => return Self::setattr_err(s),
                },
                FATTR4_OWNER_GROUP => match perm::parse_id(fattr_str(val)) {
                    Ok(gid) => sa.gid = Some(gid),
                    Err(s) => return Self::setattr_err(s),
                },
                FATTR4_TIME_ACCESS_SET | FATTR4_TIME_MODIFY_SET => {
                    // settime4: SET_TO_SERVER_TIME4, or SET_TO_CLIENT_TIME4
                    // followed by nfstime4 (seconds, nseconds).
                    let how = val
                        .get(..4)
                        .map(|b| u32::from_be_bytes(b.try_into().unwrap()));
                    client_time |= how == Some(SET_TO_CLIENT_TIME4);
                    server_time |= how == Some(SET_TO_SERVER_TIME4);
                    let t = match how {
                        Some(SET_TO_SERVER_TIME4) => Some(
                            std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_secs())
                                .unwrap_or(0),
                        ),
                        Some(SET_TO_CLIENT_TIME4) if val.len() >= 16 => {
                            let secs = i64::from_be_bytes(val[4..12].try_into().unwrap());
                            (secs >= 0).then_some(secs as u64)
                        }
                        _ => return Self::setattr_err(NFS4ERR_INVAL),
                    };
                    if *attr == FATTR4_TIME_ACCESS_SET {
                        sa.atime = t;
                    } else {
                        sa.mtime = t;
                    }
                }
                47 | 53 => {
                    // time_access/time_modify: (seconds, nseconds)
                    client_time = true;
                    if val.len() >= 12 {
                        let secs = i64::from_be_bytes(val[..8].try_into().unwrap());
                        if secs >= 0 {
                            let t = secs as u64;
                            if *attr == 47 {
                                sa.atime = Some(t);
                            } else {
                                sa.mtime = Some(t);
                            }
                        }
                    }
                }
                _ => return Self::setattr_err(NFS4ERR_NOTSUPP),
            }
        }
        let mut set = |fs: &mut Fs| {
            // The engine would set mtime and ctime.
            if attrs.is_empty() {
                return Ok(());
            }
            let inode = Self::inode_of(fs, Fh::Live(ino))?;
            perm::check_setattr(&self.cred, &inode, &mut sa, client_time, server_time)?;
            fs.setattr(ino, &sa).map_err(fs_to_nfs)
        };
        let result = set(&mut self.fs_mut());
        match result {
            Ok(()) => {
                let mut w = Writer::new();
                // attrset: which attrs were set
                let mut mask = AttrMask { words: vec![0, 0] };
                for (attr, _) in attrs {
                    let word = (*attr / 32) as usize;
                    let bit = *attr % 32;
                    if word < mask.words.len() {
                        mask.words[word] |= 1 << bit;
                    }
                }
                mask.encode(&mut w);
                OpResult::ok(OP_SETATTR, w.into_bytes())
            }
            Err(s) => Self::setattr_err(s),
        }
    }

    fn op_write(&mut self, offset: u64, stable: u32, data: &[u8]) -> OpResult {
        let ino = match self.current_live(OP_WRITE) {
            Ok(i) => i,
            Err(r) => return r,
        };
        // RFC 7530 §16.8: WRITE targets regular files. Reject symlinks
        // (and dirs) explicitly with INVAL rather than letting the engine
        // error mapping decide: writing a symlink's bytes would corrupt
        // its target, which POSIX makes unrepresentable.
        let write = |fs: &mut Fs| {
            let inode = Self::inode_of(fs, Fh::Live(ino))?;
            if inode.ftype != FTYPE_FILE {
                return Err(NFS4ERR_INVAL);
            }
            if !perm::may_write(&self.cred, &inode) {
                return Err(NFS4ERR_ACCESS);
            }
            if !data.is_empty() {
                self.drop_setid(fs, ino, &inode)?;
            }
            fs.write(ino, offset, data).map_err(fs_to_nfs)
        };
        let result = write(&mut self.fs_mut());
        if let Err(s) = result {
            return OpResult::err(OP_WRITE, s);
        }
        // Transaction groups: stage the write, then handle stability.
        // FILE_SYNC4 waits for the open txg to sync (coalescing many
        // concurrent sync writes onto one fsync); UNSTABLE just dirties
        // the in-memory trees (no disk I/O).
        // R2: DATA_SYNC4 must also be durable (RFC 7530 §16.8.3). We treat
        // it as FILE_SYNC4 (full sync); this is stronger than required
        // (data-only) but correct.
        let committed = if stable == FILE_SYNC4 || stable == DATA_SYNC4 {
            if let Err(s) = self.sync_open_txg() {
                return OpResult::err(OP_WRITE, s);
            }
            FILE_SYNC4
        } else {
            // UNSTABLE: do not call commit_async() (which would flush to
            // disk). Just leave the trees dirty in memory; the background
            // thread will stage and sync them later.
            stable
        };
        let mut w = Writer::new();
        w.u32(data.len() as u32);
        w.u32(committed);
        // R2: return the server boot verifier (RFC 7530 §16.8.3). Clients
        // compare WRITE and COMMIT verifiers to detect server restart.
        w.opaque_fixed(&self.shared.boot_verifier);
        OpResult::ok(OP_WRITE, w.into_bytes())
    }

    /// Make everything written so far durable (FILE_SYNC WRITE, COMMIT).
    /// Client ops never stage a commit themselves: staging while the
    /// background commit is between its phases loses the staged data. Mark
    /// the txg dirty and wait for the background thread, which coalesces
    /// many callers onto one physical commit.
    fn sync_open_txg(&self) -> Result<(), u32> {
        // Ticket and coordinator from the same Fs (cluster mode swaps it);
        // never wait holding the Fs lock.
        let (txg, coord) = {
            let fs = self.fs();
            // A read-only server has no background thread to wait for.
            fs.check_writable().map_err(fs_to_nfs)?;
            (fs.mark_txg_dirty(), fs.txg())
        };
        let interval = self
            .shared
            .txg_interval_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        if interval == u64::MAX {
            // Background sync disabled (tests): flush and commit directly.
            return self.fs_mut().commit().map_err(fs_to_nfs);
        }
        // Fails if the background thread hit a persistent error (disk
        // failure): report it, don't hang.
        coord.wait(txg).map_err(|_| NFS4ERR_IO)
    }

    fn op_commit(&mut self, _offset: u64, _count: u32) -> OpResult {
        if let Err(s) = self.sync_open_txg() {
            return OpResult::err(OP_COMMIT, s);
        }
        let mut w = Writer::new();
        // R2: boot verifier.
        w.opaque_fixed(&self.shared.boot_verifier);
        OpResult::ok(OP_COMMIT, w.into_bytes())
    }

    fn op_setclientid(&mut self, verifier: [u8; 8], name: &[u8]) -> OpResult {
        let (clientid, _) = match self.shared.state.setclientid(verifier, name.to_vec()) {
            Ok(v) => v,
            Err(code) => return OpResult::err(OP_SETCLIENTID, code),
        };
        let mut w = Writer::new();
        w.u64(clientid);
        w.opaque_fixed(&verifier);
        OpResult::ok(OP_SETCLIENTID, w.into_bytes())
    }

    fn op_setclientid_confirm(&mut self, clientid: u64, verifier: [u8; 8]) -> OpResult {
        if self.shared.state.confirm(clientid, verifier) {
            OpResult::ok(OP_SETCLIENTID_CONFIRM, Vec::new())
        } else {
            OpResult::err(OP_SETCLIENTID_CONFIRM, NFS4ERR_STALE_CLIENTID)
        }
    }

    fn op_close(&mut self, seqid: u32, stateid: &StateId) -> OpResult {
        match self.shared.state.close(stateid, seqid) {
            Ok(()) => {
                // CLOSE4resok: return the "closed" stateid (all zeros per RFC 7530 §16.2.3)
                let mut w = Writer::new();
                w.u32(0xffffffff); // seqid = all-ones (invalidated)
                w.opaque_fixed(&[0u8; 12]); // other = zeroes
                OpResult::ok(OP_CLOSE, w.into_bytes())
            }
            Err(NfsError::Status(s)) => OpResult::err(OP_CLOSE, s),
            Err(_) => OpResult::err(OP_CLOSE, NFS4ERR_SERVERFAULT),
        }
    }

    fn op_open_downgrade(
        &mut self,
        stateid: &StateId,
        seqid: u32,
        share_access: u32,
        share_deny: u32,
    ) -> OpResult {
        match self
            .shared
            .state
            .open_downgrade(stateid, seqid, share_access, share_deny)
        {
            Ok(new_stateid) => {
                let mut w = Writer::new();
                new_stateid.encode(&mut w);
                OpResult::ok(OP_OPEN_DOWNGRADE, w.into_bytes())
            }
            Err(NfsError::Status(s)) => OpResult::err(OP_OPEN_DOWNGRADE, s),
            Err(_) => OpResult::err(OP_OPEN_DOWNGRADE, NFS4ERR_SERVERFAULT),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn op_lock(
        &mut self,
        locktype: u32,
        reclaim: bool,
        offset: u64,
        length: u64,
        new_lock_owner: bool,
        _open_seqid: u32,
        open_stateid: &StateId,
        _lock_seqid: u32,
        _lock_stateid: &StateId,
        lock_owner: &(u64, Vec<u8>),
    ) -> OpResult {
        let file_ino = match self.current_live(OP_LOCK) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let Some(locktype) = base_lock_type(locktype) else {
            return OpResult::err(OP_LOCK, NFS4ERR_INVAL);
        };
        // Length u64::MAX means to end of file.
        if length == 0 || (length != u64::MAX && offset.checked_add(length).is_none()) {
            return OpResult::err(OP_LOCK, NFS4ERR_INVAL);
        }
        // Attribute the lock to a client. For reclaim, the open_stateid is
        // pre-restart and unresolvable, so the lock_owner's clientid (on the
        // wire per RFC 7530) is authoritative. Otherwise resolve via the
        // open stateid.
        let (lock_clientid, lock_owner_bytes) = lock_owner;
        let clientid = if reclaim {
            if !new_lock_owner {
                // Reclaim is only meaningful for a new lock owner.
                return OpResult::err(OP_LOCK, NFS4ERR_INVAL);
            }
            *lock_clientid
        } else {
            match self.shared.state.find_open(open_stateid) {
                Some(o) => o.clientid,
                None if !new_lock_owner => {
                    // Existing lock owner: find by lock_stateid.
                    return OpResult::err(OP_LOCK, NFS4ERR_EXPIRED);
                }
                None => 1, // Fallback for test.
            }
        };
        let open_st = if new_lock_owner && !reclaim {
            Some(open_stateid)
        } else {
            None
        };
        match self.shared.state.lock(
            clientid,
            lock_owner_bytes.to_vec(),
            file_ino,
            locktype,
            offset,
            length,
            open_st,
            reclaim,
        ) {
            Ok(rec) => {
                let mut w = Writer::new();
                rec.stateid.encode(&mut w);
                OpResult::ok(OP_LOCK, w.into_bytes())
            }
            Err(NfsError::LockDenied(d)) => {
                let mut w = Writer::new();
                d.encode(&mut w);
                OpResult {
                    opnum: OP_LOCK,
                    status: NFS4ERR_DENIED,
                    body: w.into_bytes(),
                }
            }
            Err(NfsError::Status(s)) => OpResult::err(OP_LOCK, s),
            Err(_) => OpResult::err(OP_LOCK, NFS4ERR_SERVERFAULT),
        }
    }

    fn op_locku(
        &mut self,
        _locktype: u32,
        seqid: u32,
        stateid: &StateId,
        offset: u64,
        length: u64,
    ) -> OpResult {
        match self.shared.state.unlock(stateid, seqid, offset, length) {
            Ok(sid) => {
                let mut w = Writer::new();
                sid.encode(&mut w);
                OpResult::ok(OP_LOCKU, w.into_bytes())
            }
            Err(NfsError::Status(s)) => OpResult::err(OP_LOCKU, s),
            Err(_) => OpResult::err(OP_LOCKU, NFS4ERR_SERVERFAULT),
        }
    }

    fn op_renew(&mut self, clientid: u64) -> OpResult {
        if self.shared.state.renew(clientid) {
            OpResult::ok(OP_RENEW, Vec::new())
        } else {
            OpResult::err(OP_RENEW, NFS4ERR_EXPIRED)
        }
    }

    fn op_access(&self, access: u32) -> OpResult {
        let fh = match self.current(OP_ACCESS) {
            Ok(fh) => fh,
            Err(r) => return r,
        };
        let inode = Self::inode_of(&self.fs(), fh);
        let inode = match inode {
            Ok(i) => i,
            Err(st) => return OpResult::err(OP_ACCESS, st),
        };
        // Snapshots are read-only.
        let writable = self.writable() && matches!(fh, Fh::Live(_));
        let (supported, allowed) = perm::access_bits(&self.cred, &inode, writable);
        let mut w = Writer::new();
        w.u32(supported);
        w.u32(access & allowed);
        OpResult::ok(OP_ACCESS, w.into_bytes())
    }
}

/// The export rule for a new connection. None: the client may not connect.
fn admit(stream: &TcpStream, shared: &Shared) -> Option<ExportRule> {
    if shared.exports.is_empty() {
        return Some(ExportRule::everyone());
    }
    let peer = stream.peer_addr().ok()?.ip();
    let rule = exports::find(&shared.exports, peer);
    if rule.is_none() {
        let client = peer.to_canonical().to_string();
        crate::log::warn("no export rule for this client", &[("client", &client)]);
    }
    rule
}

/// Serve one TCP connection to completion (client close or fatal error).
fn serve_connection(
    stream: TcpStream,
    shared: &Shared,
    export: ExportRule,
) -> Result<(), ServerError> {
    let mut stream = stream;
    let client_addr = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    let mut rr = RecordReader::new();
    let mut session = Session::new(shared, client_addr, export);
    let mut buf = [0u8; 64 * 1024];
    let debug_rpc = std::env::var("CHURNFS_DEBUG_RPC").is_ok();
    loop {
        let n = stream.read(&mut buf)?;
        if n == 0 {
            return Ok(());
        }
        rr.feed(&buf[..n]);
        while let Some(record) = rr.next_record()? {
            // P0: read-only servers reload if the primary wrote a new generation.
            // Throttled to max once per 5s inside maybe_reload().
            shared.maybe_reload();
            if debug_rpc {
                eprintln!("RPC> {} bytes: {}", record.len(), hex(&record));
            }
            let reply = handle_record(&record, &mut session, debug_rpc);
            if debug_rpc {
                eprintln!("RPC< {} bytes: {}", reply.len(), hex(&reply));
            }
            stream.write_all(&reply)?;
        }
    }
}

fn hex(b: &[u8]) -> String {
    const H: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for &x in b {
        s.push(H[(x >> 4) as usize] as char);
        s.push(H[(x & 15) as usize] as char);
    }
    s
}

fn op_name(op: u32) -> &'static str {
    use crate::nfs4::*;
    match op {
        OP_ACCESS => "ACCESS",
        OP_CLOSE => "CLOSE",
        OP_COMMIT => "COMMIT",
        OP_CREATE => "CREATE",
        OP_GETATTR => "GETATTR",
        OP_GETFH => "GETFH",
        OP_LINK => "LINK",
        OP_LOCK => "LOCK",
        OP_LOCKU => "LOCKU",
        OP_LOOKUP => "LOOKUP",
        OP_LOOKUPP => "LOOKUPP",
        OP_OPEN => "OPEN",
        OP_PUTFH => "PUTFH",
        OP_PUTROOTFH => "PUTROOTFH",
        OP_READ => "READ",
        OP_READDIR => "READDIR",
        OP_READLINK => "READLINK",
        OP_REMOVE => "REMOVE",
        OP_SECINFO => "SECINFO",
        OP_ILLEGAL => "ILLEGAL",
        OP_RENAME => "RENAME",
        OP_RENEW => "RENEW",
        OP_RESTOREFH => "RESTOREFH",
        OP_SAVEFH => "SAVEFH",
        OP_SETATTR => "SETATTR",
        OP_SETCLIENTID => "SETCLIENTID",
        OP_SETCLIENTID_CONFIRM => "SETCLIENTID_CONFIRM",
        OP_EXCHANGE_ID => "EXCHANGE_ID",
        OP_CREATE_SESSION => "CREATE_SESSION",
        OP_DESTROY_SESSION => "DESTROY_SESSION",
        OP_SEQUENCE => "SEQUENCE",
        OP_DESTROY_CLIENTID => "DESTROY_CLIENTID",
        OP_LAYOUTGET => "LAYOUTGET",
        OP_LAYOUTCOMMIT => "LAYOUTCOMMIT",
        OP_LAYOUTRETURN => "LAYOUTRETURN",
        OP_WRITE => "WRITE",
        _ => "UNKNOWN",
    }
}

fn handle_record(record: &[u8], session: &mut Session, debug_rpc: bool) -> Vec<u8> {
    let call = match Call::decode(record) {
        Ok(c) => c,
        Err(RpcError::BadProgram) => {
            // Best-effort xid extraction for the reject.
            let xid = u32::from_be_bytes(record[..4].try_into().unwrap_or([0; 4]));
            return rpc::frame_record(&rpc::encode_reject(xid, 1)); // PROG_UNAVAIL
        }
        Err(_) => return Vec::new(), // drop malformed records silently
    };
    // One connection can carry calls of many users.
    session.cred = Cred {
        uid: call.auth.uid,
        gid: call.auth.gid,
        groups: call.auth.gids,
    };
    session.export.squash(&mut session.cred);
    let mut params = call.params;
    let results = match call.proc {
        crate::rpc::PROC_NULL => rpc::encode_reply(call.xid, &[]),
        crate::rpc::PROC_COMPOUND => {
            // R5: duplicate request cache. A retransmitted RPC carries the
            // same xid; return the cached reply instead of re-executing
            // (non-idempotent ops like CREATE/REMOVE must not run twice).
            // The same xid from another caller is another call.
            let same =
                |(xid, cred, _): &&(u32, Cred, Vec<u8>)| *xid == call.xid && *cred == session.cred;
            if let Some((_, _, cached)) = session.drc.iter().find(same) {
                return cached.clone();
            }
            let (overall, payload) = match Compound::decode(&mut params) {
                Ok(c) => {
                    let res = session.run(&c);
                    let overall = res
                        .iter()
                        .find(|r| r.status != NFS4_OK)
                        .map(|r| r.status)
                        .unwrap_or(NFS4_OK);
                    // Human-readable op log: tag [OP→status OP→status …]
                    if debug_rpc {
                        let ops: Vec<String> = res
                            .iter()
                            .map(|r| {
                                let name = op_name(r.opnum);
                                if r.status == NFS4_OK {
                                    name.to_string()
                                } else {
                                    format!("{name}→{}", r.status)
                                }
                            })
                            .collect();
                        let tag = String::from_utf8_lossy(c.tag).trim().to_string();
                        eprintln!("OPS [{}] {}", tag, ops.join(" "));
                    }
                    (overall, encode_compound(c.tag, overall, &res))
                }
                Err(NfsError::BadOp(n)) => {
                    if debug_rpc {
                        eprintln!("OPS [?] decode error: BadOp({n})");
                    }
                    (NFS4ERR_NOTSUPP, encode_compound(b"", NFS4ERR_NOTSUPP, &[]))
                }
                Err(NfsError::Xdr(e)) => {
                    if debug_rpc {
                        eprintln!("OPS [?] decode error: Xdr({e:?})");
                    }
                    (NFS4ERR_BADXDR, encode_compound(b"", NFS4ERR_BADXDR, &[]))
                }
                Err(e) => {
                    if debug_rpc {
                        eprintln!("OPS [?] decode error: {e:?}");
                    }
                    (
                        NFS4ERR_SERVERFAULT,
                        encode_compound(b"", NFS4ERR_SERVERFAULT, &[]),
                    )
                }
            };
            let _ = overall;
            rpc::encode_reply(call.xid, &payload)
        }

        _ => rpc::encode_reply(call.xid, &[]),
    };
    let framed = rpc::frame_record(&results);
    // R5: cache the framed COMPOUND reply for duplicate detection.
    if call.proc == crate::rpc::PROC_COMPOUND {
        if session.drc.len() >= DRC_CAPACITY {
            session.drc.pop_front();
        }
        let cred = session.cred.clone();
        session.drc.push_back((call.xid, cred, framed.clone()));
    }
    framed
}

/// Accept connections on `listener` until `stop` is set, passing each
/// accepted stream (switched back to blocking) to `handle`. The listener is
/// polled non-blocking, so `stop` is noticed within ~10 ms.
fn accept_until(
    listener: &TcpListener,
    stop: &std::sync::atomic::AtomicBool,
    mut handle: impl FnMut(TcpStream),
) -> Result<(), ServerError> {
    use std::sync::atomic::Ordering;
    listener.set_nonblocking(true).map_err(ServerError::Io)?;
    while !stop.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((s, _)) => {
                // Accepted sockets inherit non-blocking from the listener.
                let _ = s.set_nonblocking(false);
                handle(s);
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Err(e) => return Err(ServerError::Io(e)),
        }
    }
    Ok(())
}

/// Run the server on an already-bound `listener` (e.g. port 0 for an
/// ephemeral port in tests), serving one connection at a time. Returns
/// when the listener errors.
pub fn serve_listener(listener: TcpListener, shared: &Shared) -> Result<(), ServerError> {
    serve_listener_until(listener, shared, &std::sync::atomic::AtomicBool::new(false))
}

/// [`serve_listener`] that also returns once `stop` is set (checked
/// between connections), releasing its use of `shared`.
pub fn serve_listener_until(
    listener: TcpListener,
    shared: &Shared,
    stop: &std::sync::atomic::AtomicBool,
) -> Result<(), ServerError> {
    accept_until(&listener, stop, |s| {
        if let Some(export) = admit(&s, shared) {
            let _ = serve_connection(s, shared, export);
        }
    })
}

/// Serve metrics/health HTTP endpoint on the given address.
/// Runs in the calling thread (spawn it for background).
pub fn serve_metrics(addr: &str, shared: &Shared) -> Result<(), ServerError> {
    serve_metrics_until(addr, shared, &std::sync::atomic::AtomicBool::new(false))
}

/// [`serve_metrics`] that also returns once `stop` is set.
pub fn serve_metrics_until(
    addr: &str,
    shared: &Shared,
    stop: &std::sync::atomic::AtomicBool,
) -> Result<(), ServerError> {
    let listener = std::net::TcpListener::bind(addr).map_err(ServerError::Io)?;
    let local = listener.local_addr().map_err(ServerError::Io)?;
    // Judged by the address the port is bound to, not by the caller's: a
    // proxy or port forward makes a remote caller look local.
    let loopback = local.ip().to_canonical().is_loopback();
    eprintln!("metrics on http://{local}/metrics");
    if !loopback && shared.admin_token.is_none() {
        eprintln!(
            "admin: POST is refused on {local}: not a loopback address and no --admin-token-file"
        );
    }
    // Each connection has its own thread, so an idle one holds up nobody.
    // The scope ends them all before this function returns.
    let slots = Arc::new(());
    std::thread::scope(|scope| {
        accept_until(&listener, stop, |s| {
            let slot = Arc::clone(&slots);
            if Arc::strong_count(&slots) > ADMIN_MAX_CONNS + 1 {
                return;
            }
            // If no thread can be started, the connection is closed.
            let _ = std::thread::Builder::new().spawn_scoped(scope, move || {
                let _slot = slot;
                handle_metrics_request(s, shared, loopback);
            });
        })
    })
}

/// Admin port limits: connections at a time, request size, and the time a
/// client has to send its request (and to take each part of the answer).
const ADMIN_MAX_CONNS: usize = 64;
const ADMIN_MAX_REQUEST: usize = 8192;
const ADMIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Read a request up to the end of its headers or of the stream. None:
/// too slow, too large or failed; the connection is closed unanswered.
fn read_admin_request(s: &mut TcpStream) -> Option<String> {
    let deadline = std::time::Instant::now() + ADMIN_TIMEOUT;
    let mut req = Vec::new();
    let mut buf = [0u8; 1024];
    while !req.windows(4).any(|w| w == b"\r\n\r\n") {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() || req.len() >= ADMIN_MAX_REQUEST {
            return None;
        }
        s.set_read_timeout(Some(left)).ok()?;
        match s.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => req.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return None,
        }
    }
    Some(String::from_utf8_lossy(&req).into_owned())
}

/// Whether the first Authorization header of `req` is `Bearer <token>`.
fn has_token(req: &str, token: &str) -> bool {
    let given = req
        .split("\r\n")
        .skip(1)
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        .and_then(|(_, value)| value.trim().split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map_or("", |(_, given)| given.trim());
    // Look at every byte, so the time taken does not tell how many match.
    given.len() == token.len()
        && given
            .bytes()
            .zip(token.bytes())
            .fold(0, |diff, (a, b)| diff | (a ^ b))
            == 0
}

/// Answer one metrics/health/admin HTTP request. A POST needs the admin
/// token if there is one, and a loopback address otherwise.
fn handle_metrics_request(mut s: TcpStream, shared: &Shared, loopback: bool) {
    let _ = s.set_write_timeout(Some(ADMIN_TIMEOUT));
    let Some(req) = read_admin_request(&mut s) else {
        return;
    };
    let post = req.starts_with("POST ");
    let token = shared.admin_token.as_deref();
    let mut extra = "";
    let (status, ctype, body) = if post && token.is_some_and(|t| !has_token(&req, t)) {
        extra = "WWW-Authenticate: Bearer\r\n";
        (
            "401 Unauthorized",
            "text/plain",
            "admin token needed\n".to_string(),
        )
    } else if post && token.is_none() && !loopback {
        let why = "POST needs a loopback address or --admin-token-file\n";
        ("403 Forbidden", "text/plain", why.to_string())
    } else if req.starts_with("GET /metrics") {
        ("200 OK", "text/plain", shared.metrics.render())
    } else if req.starts_with("GET /status") {
        ("200 OK", "text/plain", render_status(shared))
    } else if req.starts_with("GET /healthz") {
        ("200 OK", "text/plain", "ok\n".to_string())
    } else if let (Some(rest), Some(handoff)) =
        (req.strip_prefix("POST /handoff?to="), &shared.admin_handoff)
    {
        let to = rest.split([' ', '&', '\r', '\n']).next().unwrap_or("");
        match handoff(to) {
            Ok(msg) => ("200 OK", "text/plain", format!("{msg}\n")),
            Err(e) => ("409 Conflict", "text/plain", format!("{e}\n")),
        }
    } else if let (Some(rest), Some(mv)) = (req.strip_prefix("POST /move?"), &shared.admin_move) {
        let query = rest.split([' ', '\r', '\n']).next().unwrap_or("");
        let param = |k: &str| {
            query
                .split('&')
                .find_map(|kv| kv.strip_prefix(k).and_then(|v| v.strip_prefix('=')))
                .unwrap_or("")
        };
        match mv(param("volume"), param("to")) {
            Ok(msg) => ("200 OK", "text/plain", format!("{msg}\n")),
            Err(e) => ("409 Conflict", "text/plain", format!("{e}\n")),
        }
    } else {
        ("404 Not Found", "text/plain", "not found\n".to_string())
    };
    let _ = s.write_all(
        format!(
            "HTTP/1.1 {status}\r\n{extra}Content-Type: {ctype}\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    );
}

/// Render operational diagnostics (P7): filesystem generation, space,
/// deferred-free queue depth, and commit counts. Plain `key value` text
/// for curl/jq-friendly inspection; /metrics stays Prometheus-formatted.
fn render_status(shared: &Shared) -> String {
    let mut out = String::new();
    match shared.fs.read() {
        Ok(fs) => {
            let (q0, q1) = fs.deferred_queue_depth();
            out.push_str(&format!("churnfs_generation {}\n", fs.generation()));
            out.push_str(&format!("churnfs_block_count {}\n", fs.block_count()));
            out.push_str(&format!("churnfs_free_blocks {}\n", fs.free_block_count()));
            out.push_str(&format!("churnfs_deferred_q0 {q0}\n"));
            out.push_str(&format!("churnfs_deferred_q1 {q1}\n"));
            out.push_str(&format!("churnfs_sync_count {}\n", fs.sync_count()));
        }
        Err(_) => out.push_str("churnfs_fs_lock_poisoned 1\n"),
    }
    out.push_str(&format!(
        "churnfs_read_only {}\n",
        shared.read_only.load(std::sync::atomic::Ordering::Relaxed) as u8
    ));
    out
}

/// Run the server on an already-bound `listener`, spawning one thread per
/// connection. Filesystem and NFSv4 state are shared across connections.
/// Handles SIGTERM/SIGINT gracefully: stops accepting, drains connections
/// (30s timeout), commits, then returns.
pub fn serve_concurrent(listener: TcpListener, shared: Shared) -> Result<(), ServerError> {
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    serve_concurrent_until(listener, shared, stop)
}

/// [`serve_concurrent`] that also shuts down (drain, commit, return) once
/// `stop` is set, e.g. by an embedding application or a test harness.
/// On return, this function and its connection threads hold no `Shared`
/// clone.
pub fn serve_concurrent_until(
    listener: TcpListener,
    shared: Shared,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> Result<(), ServerError> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let active = std::sync::Arc::new(AtomicUsize::new(0));
    let shutdown = stop;

    // Signal handler.
    unsafe {
        let shutdown_sig = shutdown.clone();
        signal_hook::low_level::register(signal_hook::consts::SIGTERM, move || {
            shutdown_sig.store(true, Ordering::Relaxed);
        })
        .unwrap();
        let shutdown_sig = shutdown.clone();
        signal_hook::low_level::register(signal_hook::consts::SIGINT, move || {
            shutdown_sig.store(true, Ordering::Relaxed);
        })
        .unwrap();
    }

    let loopback = listener
        .local_addr()
        .is_ok_and(|a| a.ip().to_canonical().is_loopback());
    for line in exports::startup_lines(&shared.exports, loopback) {
        eprintln!("{line}");
    }

    accept_until(&listener, &shutdown, |s| {
        // A refused client gets no thread and does not count.
        let Some(export) = admit(&s, &shared) else {
            return;
        };
        // Connection limit: refuse if too many active.
        if active.load(Ordering::Relaxed) >= 1000 {
            eprintln!("connection limit reached, refusing");
            return;
        }
        let shared = shared.clone();
        let active = active.clone();
        active.fetch_add(1, Ordering::Relaxed);
        std::thread::spawn(move || {
            // Set read timeout: idle connections are closed.
            let _ = s.set_read_timeout(Some(std::time::Duration::from_secs(300)));
            let _ = serve_connection(s, &shared, export);
            active.fetch_sub(1, Ordering::Relaxed);
        });
    })?;
    eprintln!("shutdown requested, draining...");

    // Drain active connections (30s timeout).
    let start = std::time::Instant::now();
    while active.load(Ordering::Relaxed) > 0 {
        if start.elapsed().as_secs() > 30 {
            eprintln!("shutdown: timeout waiting for connections");
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }

    // Commit before exiting (a read-only server has nothing to commit).
    if !shared.read_only.load(Ordering::Relaxed) {
        if let Ok(mut fs) = shared.fs.write() {
            if let Err(e) = fs.commit() {
                eprintln!("shutdown: commit failed: {e:?}");
            } else {
                eprintln!("shutdown: committed");
            }
        }
    }
    eprintln!("shutdown complete");
    Ok(())
}

/// Run the server on `addr` (e.g. "127.0.0.1:2049"), one thread per
/// connection. Returns when the listener errors.
pub fn serve(addr: &str, shared: Shared) -> Result<(), ServerError> {
    serve_concurrent(TcpListener::bind(addr)?, shared)
}

// Reference the unused import to keep the build clean in P4.
#[allow(dead_code)]
fn _mode_attr() -> u32 {
    FATTR4_MODE
}
