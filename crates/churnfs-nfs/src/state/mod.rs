//! NFSv4 state management: clients, opens, locks, leases.
//!
//! - SETCLIENTID/SETCLIENTID_CONFIRM establishes a client with a lease. Until
//!   the CONFIRM, a new registration stands beside the confirmed one of the
//!   same client and changes nothing for it (RFC 7530 §16.33).
//! - A client ID or state ID of another start or another server is STALE, so
//!   that the client reclaims; one whose state was here and is gone is EXPIRED.
//! - OPEN creates open state with a real stateid; share reservations are enforced.
//! - LOCK/LOCKU manage byte-range locks with conflict detection.
//! - Sequence IDs provide replay protection.
//! - Expired leases reap all client state.

use crate::nfs4::{
    base_lock_type, LockDenied, NfsError, StateId, NFS4ERR_BAD_SEQID, NFS4ERR_BAD_STATEID,
    NFS4ERR_CLID_INUSE, NFS4ERR_DELAY, NFS4ERR_DENIED, NFS4ERR_EXPIRED, NFS4ERR_GRACE,
    NFS4ERR_INVAL, NFS4ERR_NO_GRACE, NFS4ERR_STALE_CLIENTID, NFS4ERR_STALE_STATEID, WRITE_LT,
};
use crate::slot::FileKey;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::health::StoreHealth;

mod clients;
mod log;
mod opens;

use clients::{Bucket, Names, NUM_BUCKETS};
use log::StateLog;

pub use clients::ClientRecord;
pub use log::StateLogRecord;
pub use opens::OpenRecord;

/// Lease duration. Tests set a shorter one with `with_lease`.
pub const LEASE_DURATION: Duration = Duration::from_secs(90);

/// Share access bits.
pub const OPEN4_SHARE_ACCESS_READ: u32 = 1;
pub const OPEN4_SHARE_ACCESS_WRITE: u32 = 2;
pub const OPEN4_SHARE_ACCESS_BOTH: u32 = 3;

/// Share deny bits.
pub const OPEN4_SHARE_DENY_NONE: u32 = 0;
pub const OPEN4_SHARE_DENY_READ: u32 = 1;
pub const OPEN4_SHARE_DENY_WRITE: u32 = 2;
pub const OPEN4_SHARE_DENY_BOTH: u32 = 3;

/// Gives out numbers, from a random one on and never 0.
struct Counter {
    first: u32,
    next: AtomicU32,
}

impl Counter {
    fn new(first: u32) -> Self {
        Counter {
            first,
            next: AtomicU32::new(first),
        }
    }

    /// Repeats only after 4 billion numbers.
    fn take(&self) -> u32 {
        loop {
            let n = self.next.fetch_add(1, Ordering::Relaxed);
            if n != 0 {
                return n;
            }
        }
    }

    fn has_issued(&self, n: u32) -> bool {
        let issued = self.next.load(Ordering::Relaxed).wrapping_sub(self.first);
        n != 0 && n.wrapping_sub(self.first) < issued
    }
}

/// The generations of IDs that other processes issued and that came here with
/// their state, by a log or a move.
#[derive(Default)]
struct Adopted {
    /// High halves of client IDs.
    clients: HashSet<u32>,
    /// The first 8 bytes of state IDs.
    states: HashSet<u64>,
}

#[derive(Debug, Clone)]
pub struct LockRecord {
    pub clientid: u64,
    pub owner: Vec<u8>,
    pub file: FileKey,
    pub stateid: StateId,
    pub offset: u64,
    pub length: u64, // u64::MAX means to EOF
    pub locktype: u32,
    /// Last seqid used (for LOCK/LOCKU replay).
    pub seqid: u32,
}

pub struct StateManager {
    buckets: [Mutex<Bucket>; NUM_BUCKETS],
    /// Confirmed and pending clients by name.
    /// Lock ordering: names -> bucket. Never acquire in the reverse order.
    names: Mutex<Names>,
    /// Serializes the conflict-check+insert of open() and lock(), which must
    /// observe a cross-bucket-consistent view of same-file state to keep
    /// share/lock conflict detection exact. Lock ordering: conflict ->
    /// names -> bucket. Never acquire in the reverse order.
    conflict: Mutex<()>,
    /// Post-restart grace period (RFC 7530 §8.4). While `Some(deadline)` is
    /// in the future, the server accepts reclaim (CLAIM_PREVIOUS / reclaim
    /// locks) and rejects new state establishment with NFS4ERR_GRACE.
    /// Entered at server startup; `None` once expired or never entered.
    /// Only ever locked alone (never nested inside bucket/names locks).
    grace_until: Mutex<Option<Instant>>,
    /// Names this server in the state IDs it issues, see
    /// docs/v40-state-partitioning.md §4.2. Never 0.
    server_id: AtomicU32,
    /// Random for each process and never 0. Part of every client ID and state
    /// ID it issues, so that none equals one of another start or server. IDs
    /// that came by a log or a move keep their own, see `adopted`.
    boot_gen: u32,
    /// Low halves of client IDs.
    client_seq: Counter,
    /// Last 4 bytes of state IDs.
    stateid_seq: Counter,
    /// Locked alone, or as the last of several.
    adopted: Mutex<Adopted>,
    /// Milliseconds.
    lease_duration: AtomicU64,
    /// Waits for the store: no lease ends during an outage.
    health: Arc<StoreHealth>,
    /// State mutation log (§4.3 step 4). Counts every mutation, and keeps
    /// them if a standby may tail it. Locked alone, never nested.
    log: Mutex<StateLog>,
    /// Admission control (§4.1 step 5): max registered clients. 0 = unlimited.
    /// At the cap, new SETCLIENTID gets NFS4ERR_DELAY; re-establishment of
    /// known clients is always allowed.
    max_clients: std::sync::atomic::AtomicUsize,
    /// Persistent state WAL (§4.4 step 6). Appended on every log_append;
    /// replayed on restart instead of reclaiming. Locked alone, never nested.
    wal: Mutex<Option<crate::state_wal::StateWal>>,
}

/// A random number, for what no other start of a server may have.
fn random() -> u64 {
    let mut b = [0u8; 8];
    let read = std::fs::File::open("/dev/urandom")
        .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut b));
    let Err(e) = read else {
        return u64::from_ne_bytes(b);
    };
    static WARNED: std::sync::Once = std::sync::Once::new();
    WARNED.call_once(|| {
        eprintln!("warning: no random numbers ({e}): client IDs are made from time and process ID")
    });
    // Nanoseconds mixed with the process ID and a count: unique across starts
    // and calls, but not hard to guess.
    static CALLS: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let calls = CALLS.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u64 + (calls << 32);
    let mut x = nanos ^ pid.wrapping_mul(0x9e3779b97f4a7c15);
    x ^= x >> 29;
    x = x.wrapping_mul(0xbf58476d1ce4e5b9);
    x ^ (x >> 32)
}

/// Half of an ID, never 0.
pub(crate) fn random_id() -> u32 {
    (random() as u32).max(1)
}

impl StateManager {
    pub fn new() -> Self {
        Self::with_server_id(0)
    }

    /// A StateManager with this server ID; 0 draws a random one. See
    /// docs/v40-state-partitioning.md §4.2.
    pub fn with_server_id(server_id: u32) -> Self {
        Self::with_server_id_and_lease(server_id, LEASE_DURATION)
    }

    fn with_server_id_and_lease(server_id: u32, lease_duration: Duration) -> Self {
        StateManager {
            buckets: std::array::from_fn(|_| Mutex::new(Bucket::new())),
            names: Mutex::default(),
            conflict: Mutex::new(()),
            grace_until: Mutex::new(None),
            server_id: AtomicU32::new(match server_id {
                0 => random_id(),
                id => id,
            }),
            boot_gen: random_id(),
            client_seq: Counter::new(random() as u32),
            stateid_seq: Counter::new(random() as u32),
            adopted: Mutex::default(),
            lease_duration: AtomicU64::new(lease_duration.as_millis() as u64),
            health: Arc::default(),
            log: Mutex::new(StateLog::new()),
            max_clients: std::sync::atomic::AtomicUsize::new(0),
            wal: Mutex::new(None),
        }
    }

    /// Enter the post-restart grace period (RFC 7530 §8.4): until the lease
    /// duration elapses, reclaim is accepted and new state establishment
    /// fails with NFS4ERR_GRACE. Called once at server startup.
    pub fn enter_grace_period(&self) {
        self.enter_grace_period_for(self.lease());
    }

    /// Enter a grace period of custom length (for tests).
    pub fn enter_grace_period_for(&self, d: Duration) {
        *self.grace_until.lock().unwrap() = Some(Instant::now() + d);
    }

    /// Leave the grace period immediately (for tests).
    pub fn exit_grace_period(&self) {
        *self.grace_until.lock().unwrap() = None;
    }

    /// True while the server is in its post-restart grace period.
    pub fn in_grace(&self) -> bool {
        match *self.grace_until.lock().unwrap() {
            Some(t) => t > Instant::now(),
            None => false,
        }
    }

    /// Apply a tailed log record (standby side). Replicates the primary's
    /// mutation without re-validating: the primary already checked.
    /// Idempotent for the record types we generate. What a client opened or
    /// locked is skipped if the client is not known: it is gone, and nobody
    /// would ever remove its state.
    pub fn apply_record(&self, record: &StateLogRecord) {
        self.adopt(record);
        match record {
            StateLogRecord::ClientConfirmed {
                clientid,
                verifier,
                name,
            } => {
                let idx = Self::bucket_idx(*clientid);
                let mut names = self.names.lock().unwrap();
                let mut b = self.buckets[idx].lock().unwrap();
                let lease_expiry = Instant::now() + self.lease();
                if let Some(c) = b.clients.get_mut(clientid) {
                    c.lease_expiry = lease_expiry;
                    // Logs of earlier versions: a client that started again
                    // kept its ID and lost its state.
                    if c.verifier != *verifier {
                        c.verifier = *verifier;
                        Self::drop_state(&mut b, *clientid);
                    }
                    return;
                }
                let client = ClientRecord {
                    verifier: *verifier,
                    name: name.clone(),
                    confirm: None,
                    principal: None,
                    lease_expiry,
                };
                b.clients.insert(*clientid, client);
                // One that registered here under this name stays the first.
                let known = names.by_name.entry(name.clone()).or_default();
                known.clients.push(*clientid);
            }
            StateLogRecord::ClientExpired { clientid } => {
                self.remove_client(*clientid);
            }
            StateLogRecord::Open {
                clientid,
                owner,
                file,
                share_access,
                share_deny,
                stateid,
                seqid,
            } => {
                let idx = Self::bucket_idx(*clientid);
                let mut b = self.buckets[idx].lock().unwrap();
                if !b.clients.contains_key(clientid) {
                    return;
                }
                b.opens.insert(
                    (*clientid, owner.clone()),
                    OpenRecord {
                        clientid: *clientid,
                        owner: owner.clone(),
                        file: *file,
                        stateid: stateid.clone(),
                        share_access: *share_access,
                        share_deny: *share_deny,
                        seqid: *seqid,
                    },
                );
            }
            StateLogRecord::Close { stateid } => {
                // Find and remove the open with this stateid.
                for bucket in &self.buckets {
                    let mut b = bucket.lock().unwrap();
                    if let Some(key) = b
                        .opens
                        .iter()
                        .find(|(_, r)| r.stateid == *stateid)
                        .map(|(k, _)| k.clone())
                    {
                        b.opens.remove(&key);
                        break;
                    }
                }
            }
            StateLogRecord::OpenDowngrade {
                stateid,
                share_access,
                share_deny,
                seqid,
            } => {
                for bucket in &self.buckets {
                    let mut b = bucket.lock().unwrap();
                    if let Some(r) = b.opens.values_mut().find(|r| r.stateid == *stateid) {
                        r.share_access = *share_access;
                        r.share_deny = *share_deny;
                        r.seqid = *seqid;
                        break;
                    }
                }
            }
            StateLogRecord::Lock {
                clientid,
                owner,
                file,
                offset,
                length,
                locktype,
                stateid,
                seqid,
            } => {
                let idx = Self::bucket_idx(*clientid);
                let mut b = self.buckets[idx].lock().unwrap();
                if !b.clients.contains_key(clientid) {
                    return;
                }
                b.locks.insert(
                    (*clientid, owner.clone()),
                    LockRecord {
                        clientid: *clientid,
                        owner: owner.clone(),
                        file: *file,
                        stateid: stateid.clone(),
                        offset: *offset,
                        length: *length,
                        locktype: *locktype,
                        seqid: *seqid,
                    },
                );
            }
            StateLogRecord::Unlock {
                stateid,
                offset,
                length,
                ..
            } => {
                for bucket in &self.buckets {
                    let mut b = bucket.lock().unwrap();
                    if let Some(key) = b
                        .locks
                        .iter()
                        .find(|(_, r)| {
                            r.stateid == *stateid && r.offset == *offset && r.length == *length
                        })
                        .map(|(k, _)| k.clone())
                    {
                        b.locks.remove(&key);
                        break;
                    }
                }
            }
        }
    }

    /// Remember where the IDs in a record come from, see [`Adopted`].
    fn adopt(&self, record: &StateLogRecord) {
        let mut adopted = self.adopted.lock().unwrap();
        match record {
            StateLogRecord::ClientConfirmed { clientid, .. } => {
                adopted.clients.insert(Self::clientid_generation(*clientid));
            }
            StateLogRecord::Open { stateid, .. } | StateLogRecord::Lock { stateid, .. } => {
                adopted.states.insert(Self::stateid_generation(stateid));
            }
            _ => {}
        }
    }

    /// Change the server id; 0 keeps the random one. Must be called before the
    /// server starts accepting clients (no issued ids may exist yet). The
    /// store happens under the names lock, so no concurrent setclientid can
    /// interleave between the emptiness check and the store.
    pub fn set_server_id(&self, server_id: u32) {
        if server_id == 0 {
            return;
        }
        let names = self.names.lock().unwrap();
        if !names.by_name.is_empty() {
            // Panic without holding locks, so nothing is poisoned.
            drop(names);
            panic!("set_server_id after clients were registered");
        }
        self.server_id.store(server_id, Ordering::Relaxed);
    }

    /// The server id in the state IDs of this manager. Never 0.
    pub fn server_id(&self) -> u32 {
        self.server_id.load(Ordering::Relaxed)
    }

    /// The boot generation in the client IDs and state IDs of this manager.
    pub fn boot_gen(&self) -> u32 {
        self.boot_gen
    }

    /// The boot generation of the process that issued a clientid.
    pub fn clientid_generation(clientid: u64) -> u32 {
        (clientid >> 32) as u32
    }

    /// Server id and boot generation of the process that issued a stateid.
    fn stateid_generation(stateid: &StateId) -> u64 {
        u64::from_be_bytes(stateid.other[..8].try_into().unwrap())
    }

    /// Extract the issuing server id from a stateid's `other` field.
    pub fn stateid_server_id(stateid: &StateId) -> u32 {
        (Self::stateid_generation(stateid) >> 32) as u32
    }

    /// Extract the boot generation from a stateid's `other` field.
    pub fn stateid_boot_gen(stateid: &StateId) -> u32 {
        Self::stateid_generation(stateid) as u32
    }

    /// True if this process issued the stateid.
    pub fn owns_stateid(&self, stateid: &StateId) -> bool {
        let seq = u32::from_be_bytes(stateid.other[8..].try_into().unwrap());
        Self::stateid_server_id(stateid) == self.server_id()
            && Self::stateid_boot_gen(stateid) == self.boot_gen
            && self.stateid_seq.has_issued(seq)
    }

    /// The error for a client ID that no confirmed client has. STALE_CLIENTID
    /// tells the client that the server started again, so that it reclaims
    /// what it held. That must not be said if the client was known here and its
    /// state was removed: others may have its locks by now, and a reclaim is
    /// not checked for conflicts. Called without a bucket locked.
    fn missing_client(&self, clientid: u64) -> u32 {
        if self.names.lock().unwrap().pending(clientid).is_some() {
            return NFS4ERR_STALE_CLIENTID;
        }
        let generation = Self::clientid_generation(clientid);
        let ours = generation == self.boot_gen && self.client_seq.has_issued(clientid as u32);
        if ours || self.adopted.lock().unwrap().clients.contains(&generation) {
            NFS4ERR_EXPIRED
        } else {
            NFS4ERR_STALE_CLIENTID
        }
    }

    /// The error for a state ID that names nothing of the kind that was asked
    /// for. Stale and expired differ as in [`Self::missing_client`].
    pub fn missing_state(&self, stateid: &StateId) -> u32 {
        // The special state IDs (RFC 7530 §9.1.4.3) name no open and no lock.
        if stateid.other == [0; 12] || stateid.other == [0xff; 12] {
            return NFS4ERR_BAD_STATEID;
        }
        let generation = Self::stateid_generation(stateid);
        if self.owns_stateid(stateid) || self.adopted.lock().unwrap().states.contains(&generation) {
            NFS4ERR_EXPIRED
        } else {
            NFS4ERR_STALE_STATEID
        }
    }

    fn lease(&self) -> Duration {
        Duration::from_millis(self.lease_duration.load(Ordering::Relaxed))
    }

    /// For tests: the lease of all clients from now on.
    #[doc(hidden)]
    pub fn set_lease(&self, lease: Duration) {
        let ms = lease.as_millis() as u64;
        self.lease_duration.store(ms, Ordering::Relaxed);
    }

    /// The waits for the store of this server process, on which the leases
    /// depend.
    pub fn health(&self) -> &Arc<StoreHealth> {
        &self.health
    }

    /// For tests: use a short lease.
    pub fn with_lease(lease: Duration) -> Self {
        Self::with_server_id_and_lease(0, lease)
    }

    fn new_stateid(&self) -> StateId {
        let seq = self.stateid_seq.take();
        let mut b = [0u8; 12];
        b[0..4].copy_from_slice(&self.server_id().to_be_bytes());
        b[4..8].copy_from_slice(&self.boot_gen.to_be_bytes());
        b[8..12].copy_from_slice(&seq.to_be_bytes());
        StateId { seqid: 0, other: b }
    }

    /// Refuses with the conflict that `find` reports, unless the client that
    /// holds it has expired: then its state goes, and `find` looks again
    /// (RFC 7530 §9.6.3.1). Called with the conflict lock held.
    fn no_conflict(&self, find: impl Fn() -> Option<(u64, NfsError)>) -> Result<(), NfsError> {
        while let Some((holder, e)) = find() {
            if !self.reap_bucket(Self::bucket_idx(holder)) {
                return Err(e);
            }
        }
        Ok(())
    }

    /// LOCK: acquire a byte-range lock. Checks conflicts.
    ///
    /// `reclaim` mirrors OPEN's CLAIM_PREVIOUS (RFC 7530 §8.4): only valid
    /// during the grace period, granted without conflict checks and without
    /// open_stateid validation (the server lost the pre-restart stateids).
    /// Non-reclaim locks during grace fail with NFS4ERR_GRACE.
    ///
    /// Like open(), the conflict check scans all buckets under the conflict
    /// lock so racing locks observe a consistent view.
    pub fn lock(
        &self,
        clientid: u64,
        lock_owner: Vec<u8>,
        file: FileKey,
        locktype: u32,
        offset: u64,
        length: u64,
        open_stateid: Option<&StateId>,
        reclaim: bool,
    ) -> Result<LockRecord, NfsError> {
        self.check_client(clientid)?;
        let rec = if reclaim {
            if !self.in_grace() {
                return Err(NfsError::Status(NFS4ERR_NO_GRACE));
            }
            let mut b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
            Self::still_known(&b, clientid)?;
            let stateid = self.new_stateid();
            let rec = LockRecord {
                clientid,
                owner: lock_owner.clone(),
                file,
                stateid,
                offset,
                length,
                locktype,
                seqid: 0,
            };
            b.locks.insert((clientid, lock_owner), rec.clone());
            self.renew_lease_in(&mut b, clientid);
            rec
        } else {
            if self.in_grace() {
                return Err(NfsError::Status(NFS4ERR_GRACE));
            }
            // Validate open_stateid if provided (new lock owner).
            if let Some(ost) = open_stateid {
                if self.find_open(ost).is_none() {
                    return Err(NfsError::Status(self.missing_state(ost)));
                }
            }
            let _conflict = self.conflict.lock().unwrap();
            // Check for conflicts with existing locks on the same file.
            self.no_conflict(|| {
                for bucket in &self.buckets {
                    let b = bucket.lock().unwrap();
                    for l in b.locks.values() {
                        if l.file != file {
                            continue;
                        }
                        // Same owner: allow (it's an upgrade/downgrade or overlapping).
                        if l.clientid == clientid && l.owner == lock_owner {
                            continue;
                        }
                        if ranges_overlap(l.offset, l.length, offset, length) {
                            // WRITE lock conflicts with any; READ conflicts with WRITE.
                            // Records replayed from an older log may still hold
                            // the blocking types.
                            let is_write = |t| base_lock_type(t) == Some(WRITE_LT);
                            if is_write(l.locktype) || is_write(locktype) {
                                let denied = LockDenied {
                                    offset: l.offset,
                                    length: l.length,
                                    locktype: base_lock_type(l.locktype).unwrap_or(l.locktype),
                                    clientid: l.clientid,
                                    owner: l.owner.clone(),
                                };
                                return Some((l.clientid, NfsError::LockDenied(denied)));
                            }
                        }
                    }
                }
                None
            })?;
            let mut b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
            Self::still_known(&b, clientid)?;
            let stateid = self.new_stateid();
            let rec = LockRecord {
                clientid,
                owner: lock_owner.clone(),
                file,
                stateid,
                offset,
                length,
                locktype,
                seqid: 0,
            };
            b.locks.insert((clientid, lock_owner), rec.clone());
            self.renew_lease_in(&mut b, clientid);
            rec
        };
        self.log_append(StateLogRecord::Lock {
            clientid: rec.clientid,
            owner: rec.owner.clone(),
            file: rec.file,
            offset: rec.offset,
            length: rec.length,
            locktype: rec.locktype,
            stateid: rec.stateid.clone(),
            seqid: rec.seqid,
        });
        Ok(rec)
    }

    /// Scan all buckets for the lock with this exact stateid.
    fn find_lock_key(&self, stateid: &StateId) -> Option<(usize, (u64, Vec<u8>))> {
        for (idx, bucket) in self.buckets.iter().enumerate() {
            let b = bucket.lock().unwrap();
            if let Some((k, _)) = b.locks.iter().find(|(_, l)| &l.stateid == stateid) {
                return Some((idx, k.clone()));
            }
        }
        None
    }

    /// LOCKU: release a byte-range lock.
    pub fn unlock(
        &self,
        stateid: &StateId,
        seqid: u32,
        offset: u64,
        length: u64,
    ) -> Result<StateId, NfsError> {
        let found = self.find_lock_key(stateid);
        match found {
            Some((idx, k)) => {
                let (sid, unlocked) = {
                    let mut b = self.buckets[idx].lock().unwrap();
                    let l = match b.locks.get(&k) {
                        Some(l) if &l.stateid == stateid => l,
                        _ => return Err(NfsError::Status(NFS4ERR_EXPIRED)),
                    };
                    if seqid != l.seqid + 1 {
                        if seqid == l.seqid {
                            return Ok(l.stateid.clone()); // Replay.
                        }
                        return Err(NfsError::Status(NFS4ERR_BAD_SEQID));
                    }
                    // For simplicity, remove the whole lock (not partial).
                    // P6: full unlock only; partial unlock is an edge case.
                    let _ = (offset, length);
                    let mut sid = l.stateid.clone();
                    sid.seqid += 1;
                    let clientid = l.clientid;
                    b.locks.remove(&k);
                    self.renew_lease_in(&mut b, clientid);
                    (sid, true)
                };
                if unlocked {
                    self.log_append(StateLogRecord::Unlock {
                        stateid: stateid.clone(),
                        offset,
                        length,
                        seqid,
                    });
                }
                Ok(sid)
            }
            None => Err(NfsError::Status(self.missing_state(stateid))),
        }
    }

    /// All current state as records that rebuild it (plan phase 5b):
    /// confirmed clients first, then their opens and locks. A planned
    /// move stores these in the volume for the successor.
    pub fn export_records(&self) -> Vec<StateLogRecord> {
        let mut clients = Vec::new();
        let mut rest = Vec::new();
        for bucket in &self.buckets {
            let b = bucket.lock().unwrap();
            for (id, c) in &b.clients {
                clients.push(StateLogRecord::ClientConfirmed {
                    clientid: *id,
                    verifier: c.verifier,
                    name: c.name.clone(),
                });
            }
            for o in b.opens.values() {
                rest.push(StateLogRecord::Open {
                    clientid: o.clientid,
                    owner: o.owner.clone(),
                    file: o.file,
                    share_access: o.share_access,
                    share_deny: o.share_deny,
                    stateid: o.stateid.clone(),
                    seqid: o.seqid,
                });
            }
            for l in b.locks.values() {
                rest.push(StateLogRecord::Lock {
                    clientid: l.clientid,
                    owner: l.owner.clone(),
                    file: l.file,
                    offset: l.offset,
                    length: l.length,
                    locktype: l.locktype,
                    stateid: l.stateid.clone(),
                    seqid: l.seqid,
                });
            }
        }
        clients.extend(rest);
        clients
    }

    /// Take over state another server exported ([`Self::export_records`]).
    /// Its clientids and stateids stay valid. They carry that process's boot
    /// generation, so they never collide with ours. A client already known
    /// here under its name keeps that registration; the imported one is added
    /// beside it. Returns how many records were applied.
    pub fn import_records(&self, records: &[StateLogRecord]) -> usize {
        for r in records {
            self.apply_record(r);
        }
        records.len()
    }
}

fn ranges_overlap(off1: u64, len1: u64, off2: u64, len2: u64) -> bool {
    let end1 = if len1 == u64::MAX {
        u64::MAX
    } else {
        off1.saturating_add(len1)
    };
    let end2 = if len2 == u64::MAX {
        u64::MAX
    } else {
        off2.saturating_add(len2)
    };
    off1 < end2 && off2 < end1
}

#[cfg(test)]
mod tests;
