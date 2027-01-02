//! NFSv4 state management: clients, opens, locks, leases.
//!
//! - SETCLIENTID/SETCLIENTID_CONFIRM establishes a client with a lease. Until
//!   the CONFIRM, a new registration stands beside the confirmed one of the
//!   same client and changes nothing for it (RFC 7530 §16.33).
//! - A client ID or state ID of another start or another server is STALE, so
//!   that the client reclaims; one whose state was here and is gone is EXPIRED.
//! - OPEN creates open state with a real stateid; share reservations are
//!   enforced, before the file is changed.
//! - LOCK, LOCKT, LOCKU and RELEASE_LOCKOWNER manage byte-range locks with
//!   conflict detection (see `locks`).
//! - Sequence IDs provide replay protection: one number for all steps of an
//!   owner (see `steps`).
//! - Expired leases reap all client state.
//!
//! # Order of locks
//!
//! Who holds one of these takes only those after it. None of them is held while
//! the filesystem or the store works, and all may be taken with the filesystem
//! locked.
//!
//! 1. `names`
//! 2. the bucket of a client
//! 3. the part of `opens` or of `locks` with a file
//! 4. the part of either with a state ID
//! 5. `adopted`, or the table of grace periods
//! 6. the state log
//! 7. the lease of a client
//!
//! Nobody holds two of the same line.
//! A change goes to the state log before its locks are released, so the log
//! has the order in which things happened to a client and to a file. Nobody
//! waits for a disk with any of them held.

use crate::nfs4::{
    base_lock_type, LockDenied, NfsError, StateId, NFS4ERR_BAD_SEQID, NFS4ERR_BAD_STATEID,
    NFS4ERR_CLID_INUSE, NFS4ERR_DELAY, NFS4ERR_EXPIRED, NFS4ERR_GRACE, NFS4ERR_INVAL,
    NFS4ERR_LOCKS_HELD, NFS4ERR_NO_GRACE, NFS4ERR_OLD_STATEID, NFS4ERR_OPENMODE,
    NFS4ERR_RECLAIM_BAD, NFS4ERR_RESOURCE, NFS4ERR_SHARE_DENIED, NFS4ERR_STALE_CLIENTID,
    NFS4ERR_STALE_STATEID, READ_LT, WRITE_LT,
};
use crate::slot::FileKey;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use churnfs_core::health::StoreHealth;

mod clients;
mod grace;
mod locks;
mod log;
mod opens;
mod steps;
mod table;

use clients::{Bucket, Held, Lease, Names, NUM_BUCKETS};
use grace::{Asks, Graces};
use locks::Locks;
use log::StateLog;
use opens::Opens;
use steps::Last;
use table::Other;

pub use clients::{ClientRecord, InUse};
pub use grace::Ended;
pub use locks::{LockArgs, LockRecord, Locker};
pub use log::{StateLogRecord, STATE_VERSION};
pub use opens::{Claim, Modes, OpenArgs, OpenRecord, Opened, Reserved};
pub use steps::{request_id, Answer, Asked, Begun, OpenAnswer, Step, StepOwner};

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
/// their state.
#[derive(Default)]
struct Adopted {
    /// High halves of client IDs, by a log: with it came all that the other
    /// process had.
    clients: HashSet<u32>,
    /// The first 8 bytes of state IDs, by a log.
    states: HashSet<u64>,
    /// The same by a move, which brings what one volume has: in the others the
    /// IDs of that process are not known. Of each volume the newest last, at
    /// most [`MAX_MOVED`]. No client IDs: a client has state in other volumes
    /// of that process, which it may have to reclaim.
    moved: HashMap<[u8; 16], Vec<u64>>,
}

/// Of so many processes that had a volume before, the state IDs are told from
/// those of a stranger.
const MAX_MOVED: usize = 16;

/// The state of one volume, as it moves.
#[derive(Debug, Clone, Default)]
pub struct VolumeState {
    /// Its grace period was not over: clients may still have something to
    /// reclaim, and the next owner runs one.
    pub grace_due: bool,
    /// Whose state IDs are known in it, see [`Adopted::moved`].
    pub generations: Vec<u64>,
    /// The clients first.
    pub records: Vec<StateLogRecord>,
}

pub struct StateManager {
    buckets: [Mutex<Bucket>; NUM_BUCKETS],
    /// The opens of all clients.
    opens: Opens,
    /// The byte-range locks of all clients.
    locks: Locks,
    /// Confirmed and pending clients by name.
    names: Mutex<Names>,
    /// The volumes in their grace period (RFC 7530 §8.4).
    graces: Graces,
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
    adopted: Mutex<Adopted>,
    /// Milliseconds.
    lease_duration: AtomicU64,
    /// Waits for the store: no lease ends during an outage.
    health: Arc<StoreHealth>,
    /// State mutation log (§4.3 step 4). Counts every mutation, and keeps
    /// them if a standby may tail it. With `--state-wal`, hands them to it.
    log: Mutex<StateLog>,
    /// Admission control (§4.1 step 5): max registered clients. 0 = unlimited.
    /// At the cap, new SETCLIENTID gets NFS4ERR_DELAY; re-establishment of
    /// known clients is always allowed.
    max_clients: std::sync::atomic::AtomicUsize,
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

/// One of the special state IDs (RFC 7530 §9.1.4.3), which name no open and no
/// lock.
fn is_special(stateid: &StateId) -> bool {
    stateid.other == [0; 12] || stateid.other == [0xff; 12]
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
            opens: Opens::new(),
            locks: Locks::new(),
            names: Mutex::default(),
            graces: Graces::default(),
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
        }
    }

    /// Apply a tailed log record (standby side). Replicates the primary's
    /// mutation without re-validating: the primary already checked.
    /// Idempotent for the record types we generate. What a client opened or
    /// locked is skipped if the client is not known: it is gone, and nobody
    /// would ever remove its state.
    pub fn apply_record(&self, record: &StateLogRecord) {
        self.adopt(record);
        self.apply(record, false);
    }

    /// `moved`: it came with a volume, and not with all that a process had.
    fn apply(&self, record: &StateLogRecord, moved: bool) {
        match record {
            StateLogRecord::ClientConfirmed {
                clientid,
                verifier,
                name,
            } => {
                let mut names = self.names.lock().unwrap();
                // Another ID of this client, which it got here or elsewhere.
                let other = || {
                    let here = names.same_start(verifier, false);
                    here.or_else(|| names.same_start(verifier, true))
                };
                let other = moved.then(other).flatten();
                let lease = other.and_then(|id| self.lease_of(id));
                let lease = lease.unwrap_or_else(|| Lease::new(self.lease()));
                let mut b = self.bucket(*clientid);
                // Known already: an ID names one start of a client, so there is
                // nothing else to change.
                if let Some(c) = b.clients.get(clientid) {
                    c.lease.renew(self.lease());
                    return;
                }
                let client = ClientRecord {
                    verifier: *verifier,
                    name: name.clone(),
                    confirm: None,
                    principal: None,
                    lease,
                    held: Held::default(),
                };
                client.lease.renew(self.lease());
                b.clients.insert(*clientid, client);
                names.add_start(verifier, moved, *clientid);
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
                modes,
                stateid,
                seqid,
                answer,
            } => self.apply_open(
                *clientid,
                owner,
                *file,
                *modes,
                stateid,
                *seqid,
                answer.as_ref(),
            ),
            StateLogRecord::Close { stateid, seqid } => self.apply_close(stateid, *seqid),
            StateLogRecord::OpenDowngrade {
                stateid,
                share_access,
                share_deny,
                seqid,
            } => self.apply_downgrade(stateid, *share_access, *share_deny, *seqid),
            StateLogRecord::Lock(record) => self.apply_lock(record),
            StateLogRecord::Unlock {
                stateid,
                offset,
                length,
                seqid,
            } => self.apply_unlock(stateid, *offset, *length, *seqid),
            StateLogRecord::ReleaseOwner { clientid, owner } => {
                self.apply_release(*clientid, owner)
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
            StateLogRecord::Open { stateid, .. }
            | StateLogRecord::Lock(LockRecord { stateid, .. }) => {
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
    /// `volume`: where the client uses it, if that is known.
    pub fn missing_state(&self, volume: Option<&[u8; 16]>, stateid: &StateId) -> u32 {
        if is_special(stateid) {
            return NFS4ERR_BAD_STATEID;
        }
        let generation = Self::stateid_generation(stateid);
        let came = || {
            let adopted = self.adopted.lock().unwrap();
            let moved = volume.and_then(|volume| adopted.moved.get(volume));
            adopted.states.contains(&generation)
                || moved.is_some_and(|moved| moved.contains(&generation))
        };
        if self.owns_stateid(stateid) || came() {
            NFS4ERR_EXPIRED
        } else {
            NFS4ERR_STALE_STATEID
        }
    }

    pub(crate) fn lease(&self) -> Duration {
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
                self.export_opens(&c.held, &c.held.opens, &mut rest);
                for (_, other) in &c.held.locks {
                    let ranges = self.lock_records(&c.held, *other);
                    rest.extend(ranges.into_iter().map(StateLogRecord::Lock));
                }
            }
        }
        clients.extend(rest);
        clients
    }

    /// `opens`: with the number of the owner, as in `held`.
    fn export_opens<'a>(
        &self,
        held: &Held,
        opens: impl IntoIterator<Item = &'a (u32, Other)>,
        out: &mut Vec<StateLogRecord>,
    ) {
        let mut downgraded = Vec::new();
        for (no, other) in opens {
            out.extend(self.export_open(held, other));
            // So that the next server knows a repetition of this step.
            let owner = held.owner(*no);
            match &owner.last {
                Last::Downgrade(id, access, deny) if id.other == *other => {
                    downgraded.push(StateLogRecord::OpenDowngrade {
                        stateid: id.clone(),
                        share_access: *access,
                        share_deny: *deny,
                        seqid: owner.seqid,
                    });
                }
                _ => {}
            }
        }
        out.extend(downgraded);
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

    /// What a volume takes along in a planned move: the clients that have
    /// something open or locked in it, and that. Looks at nothing else. Asked
    /// once no request reaches the volume any more. `grace_due`: whether its
    /// grace period was not over.
    pub fn export_volume(&self, volume: &[u8; 16], grace_due: bool) -> VolumeState {
        // By client: opens and locks, with the number of their owner.
        let mut held: BTreeMap<u64, [Vec<(u32, Other)>; 2]> = BTreeMap::new();
        for (client, no, other) in self.opens.held_in(volume) {
            held.entry(client).or_default()[0].push((no, other));
        }
        for (client, no, other) in self.locks.held_in(volume) {
            held.entry(client).or_default()[1].push((no, other));
        }
        let (mut records, mut rest) = (Vec::new(), Vec::new());
        for (clientid, [mut opens, mut locks]) in held {
            let b = self.bucket(clientid);
            let Some(c) = b.clients.get(&clientid) else {
                continue;
            };
            opens.retain(|open| c.held.opens.contains(open));
            locks.retain(|lock| c.held.locks.contains(lock));
            let before = rest.len();
            self.export_opens(&c.held, &opens, &mut rest);
            for (_, other) in locks {
                let ranges = self.lock_records(&c.held, other);
                rest.extend(ranges.into_iter().map(StateLogRecord::Lock));
            }
            if rest.len() > before {
                records.push(StateLogRecord::ClientConfirmed {
                    clientid,
                    verifier: c.verifier,
                    name: c.name.clone(),
                });
            }
        }
        records.extend(rest);
        let own = (self.server_id() as u64) << 32 | self.boot_gen as u64;
        let adopted = self.adopted.lock().unwrap();
        let mut generations = adopted.moved.get(volume).cloned().unwrap_or_default();
        generations.retain(|generation| *generation != own);
        generations.push(own);
        generations.drain(..generations.len().saturating_sub(MAX_MOVED));
        VolumeState {
            grace_due,
            generations,
            records,
        }
    }

    /// Takes over the state of a volume that moved here, in place of what there
    /// is of it. See [`Self::import_records`] for the IDs. Returns how many
    /// records there were.
    pub fn import_volume(&self, volume: &[u8; 16], state: &VolumeState) -> usize {
        self.drop_volume(volume);
        for record in &state.records {
            self.apply(record, true);
        }
        let generations = state.generations.clone();
        self.adopted
            .lock()
            .unwrap()
            .moved
            .insert(*volume, generations);
        state.records.len()
    }

    /// The volume is not served here any more: its opens, its locks and its
    /// grace period go, which is not taken for a complete one. The clients stay
    /// with what they have elsewhere. Returns how many opens and locks there
    /// were.
    pub fn drop_volume(&self, volume: &[u8; 16]) -> usize {
        let mut dropped = 0;
        for (client, _, other) in self.opens.held_in(volume) {
            self.drop_open_of(client, &other);
            dropped += 1;
        }
        // Mostly they went with their opens.
        for (client, _, other) in self.locks.held_in(volume) {
            self.drop_lock_of(client, &other);
            dropped += 1;
        }
        self.adopted.lock().unwrap().moved.remove(volume);
        self.forget_grace(volume);
        dropped
    }
}

#[cfg(test)]
mod tests;
