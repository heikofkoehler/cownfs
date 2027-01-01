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

/// A confirmed client.
#[derive(Debug)]
pub struct ClientRecord {
    /// Of the client, new for each of its starts.
    pub verifier: [u8; 8],
    pub name: Vec<u8>,
    /// What the last SETCLIENTID_CONFIRM named. None: the client came by a
    /// log or a move, which do not hold it.
    pub confirm: Option<[u8; 8]>,
    /// The user who registered the client. None as for `confirm`: any user
    /// may register it again.
    pub principal: Option<u32>,
    pub lease_expiry: Instant,
}

impl ClientRecord {
    fn is_of_another(&self, principal: u32) -> bool {
        self.principal.is_some_and(|p| p != principal)
    }
}

/// What a SETCLIENTID asked for, until the client confirms it.
#[derive(Debug)]
struct Pending {
    /// That of the confirmed client if it is the same start of it, else new.
    clientid: u64,
    verifier: [u8; 8],
    /// Random: only who got the reply can confirm.
    confirm: [u8; 8],
    principal: u32,
    expires: Instant,
}

/// All records of one client name.
#[derive(Debug, Default)]
struct Known {
    /// Confirmed. SETCLIENTID finds the first. The others were imported, and
    /// only the first can have a principal.
    clients: Vec<u64>,
    pending: Option<Pending>,
}

/// The clients by name. A name without a record is not in here.
#[derive(Debug, Default)]
struct Names {
    by_name: HashMap<Vec<u8>, Known>,
    /// Client ID of each pending record -> name.
    pending: HashMap<u64, Vec<u8>>,
}

impl Names {
    /// Replaces the pending record of `name`.
    fn set_pending(&mut self, name: Vec<u8>, new: Pending) {
        let known = self.by_name.entry(name.clone()).or_default();
        if let Some(old) = known.pending.take() {
            self.pending.remove(&old.clientid);
        }
        self.pending.insert(new.clientid, name);
        known.pending = Some(new);
    }

    fn pending(&self, clientid: u64) -> Option<&Pending> {
        let known = self.by_name.get(self.pending.get(&clientid)?)?;
        known.pending.as_ref()
    }

    /// Takes the pending record with this client ID out, with its name.
    fn take_pending(&mut self, clientid: u64) -> Option<(Vec<u8>, Pending)> {
        let name = self.pending.remove(&clientid)?;
        let pending = self.by_name.get_mut(&name)?.pending.take()?;
        self.drop_unused(&name);
        Some((name, pending))
    }

    /// A confirmed client is gone. A pending record with its ID goes along:
    /// confirmed later, it would bring back an ID that was EXPIRED.
    fn remove_client(&mut self, clientid: u64, name: &[u8]) {
        if let Some(known) = self.by_name.get_mut(name) {
            known.clients.retain(|id| *id != clientid);
        }
        self.take_pending(clientid);
        self.drop_unused(name);
    }

    fn drop_unused(&mut self, name: &[u8]) {
        let known = self.by_name.get(name);
        if known.is_some_and(|k| k.clients.is_empty() && k.pending.is_none()) {
            self.by_name.remove(name);
        }
    }

    /// Names with nothing but a pending record.
    fn unconfirmed(&self) -> usize {
        let new = |name: &&Vec<u8>| self.by_name[*name].clients.is_empty();
        self.pending.values().filter(new).count()
    }
}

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
pub struct OpenRecord {
    pub clientid: u64,
    pub owner: Vec<u8>,
    pub file: FileKey,
    pub stateid: StateId,
    pub share_access: u32,
    pub share_deny: u32,
    /// Last seqid used (for CLOSE replay).
    pub seqid: u32,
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

/// Number of state buckets. Must be a power of two. Every per-client map
/// is keyed (in part) by clientid, so any operation on a single client's
/// state touches exactly one bucket and needs only that bucket's lock.
const NUM_BUCKETS: usize = 64;

/// State mutation log record (v40-state-partitioning §4.3, step 4).
/// Every state *mutation* appends one of these to the in-memory log;
/// a standby tails the log and applies the records to stay warm.
/// Lease renewals are deliberately not logged.
#[derive(Debug, Clone)]
pub enum StateLogRecord {
    ClientConfirmed {
        clientid: u64,
        verifier: [u8; 8],
        name: Vec<u8>,
    },
    ClientExpired {
        clientid: u64,
    },
    Open {
        clientid: u64,
        owner: Vec<u8>,
        file: FileKey,
        share_access: u32,
        share_deny: u32,
        stateid: StateId,
        seqid: u32,
    },
    Close {
        stateid: StateId,
    },
    OpenDowngrade {
        stateid: StateId,
        share_access: u32,
        share_deny: u32,
        seqid: u32,
    },
    Lock {
        clientid: u64,
        owner: Vec<u8>,
        file: FileKey,
        offset: u64,
        length: u64,
        locktype: u32,
        stateid: StateId,
        seqid: u32,
    },
    Unlock {
        stateid: StateId,
        offset: u64,
        length: u64,
        seqid: u32,
    },
}

/// Maximum log records retained in memory. A standby that falls more than
/// this far behind must resync (not implemented in v1; it errors).
const MAX_LOG_RECORDS: usize = 1_000_000;

impl StateLogRecord {
    /// Discriminant for the wire format.
    fn tag(&self) -> u8 {
        match self {
            StateLogRecord::ClientConfirmed { .. } => 1,
            StateLogRecord::ClientExpired { .. } => 2,
            StateLogRecord::Open { .. } => 3,
            StateLogRecord::Close { .. } => 4,
            StateLogRecord::OpenDowngrade { .. } => 5,
            StateLogRecord::Lock { .. } => 6,
            StateLogRecord::Unlock { .. } => 7,
        }
    }

    /// Encode to a byte vector (simple binary format for the tail stream).
    /// A file is only its inode number: the format does not name the volume
    /// yet, which is right only while a process serves one.
    pub fn encode(&self) -> Vec<u8> {
        fn u64b(out: &mut Vec<u8>, v: u64) {
            out.extend_from_slice(&v.to_be_bytes());
        }
        fn u32b(out: &mut Vec<u8>, v: u32) {
            out.extend_from_slice(&v.to_be_bytes());
        }
        fn bytes(out: &mut Vec<u8>, b: &[u8]) {
            u32b(out, b.len() as u32);
            out.extend_from_slice(b);
        }
        fn sid(out: &mut Vec<u8>, s: &StateId) {
            out.extend_from_slice(&s.seqid.to_be_bytes());
            out.extend_from_slice(&s.other);
        }
        let mut out = Vec::new();
        out.push(self.tag());
        match self {
            StateLogRecord::ClientConfirmed {
                clientid,
                verifier,
                name,
            } => {
                u64b(&mut out, *clientid);
                out.extend_from_slice(verifier);
                bytes(&mut out, name);
            }
            StateLogRecord::ClientExpired { clientid } => {
                u64b(&mut out, *clientid);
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
                u64b(&mut out, *clientid);
                bytes(&mut out, owner);
                u64b(&mut out, file.ino);
                u32b(&mut out, *share_access);
                u32b(&mut out, *share_deny);
                sid(&mut out, stateid);
                u32b(&mut out, *seqid);
            }
            StateLogRecord::Close { stateid } => {
                sid(&mut out, stateid);
            }
            StateLogRecord::OpenDowngrade {
                stateid,
                share_access,
                share_deny,
                seqid,
            } => {
                sid(&mut out, stateid);
                u32b(&mut out, *share_access);
                u32b(&mut out, *share_deny);
                u32b(&mut out, *seqid);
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
                u64b(&mut out, *clientid);
                bytes(&mut out, owner);
                u64b(&mut out, file.ino);
                u64b(&mut out, *offset);
                u64b(&mut out, *length);
                u32b(&mut out, *locktype);
                sid(&mut out, stateid);
                u32b(&mut out, *seqid);
            }
            StateLogRecord::Unlock {
                stateid,
                offset,
                length,
                seqid,
            } => {
                sid(&mut out, stateid);
                u64b(&mut out, *offset);
                u64b(&mut out, *length);
                u32b(&mut out, *seqid);
            }
        }
        out
    }

    /// Decode from a byte slice. `volume`: the volume the files are in.
    /// Returns (record, bytes_consumed).
    pub fn decode(buf: &[u8], volume: [u8; 16]) -> Option<(Self, usize)> {
        if buf.is_empty() {
            return None;
        }
        let tag = buf[0];
        let mut pos = 1usize;
        let u64b = |buf: &[u8], pos: &mut usize| -> Option<u64> {
            if buf.len() < *pos + 8 {
                return None;
            }
            let v = u64::from_be_bytes(buf[*pos..*pos + 8].try_into().ok()?);
            *pos += 8;
            Some(v)
        };
        let u32b = |buf: &[u8], pos: &mut usize| -> Option<u32> {
            if buf.len() < *pos + 4 {
                return None;
            }
            let v = u32::from_be_bytes(buf[*pos..*pos + 4].try_into().ok()?);
            *pos += 4;
            Some(v)
        };
        let bytes = |buf: &[u8], pos: &mut usize| -> Option<Vec<u8>> {
            let len = u32b(buf, pos)? as usize;
            if buf.len() < *pos + len {
                return None;
            }
            let v = buf[*pos..*pos + len].to_vec();
            *pos += len;
            Some(v)
        };
        let sid = |buf: &[u8], pos: &mut usize| -> Option<StateId> {
            let seqid = u32b(buf, pos)?;
            if buf.len() < *pos + 12 {
                return None;
            }
            let mut other = [0u8; 12];
            other.copy_from_slice(&buf[*pos..*pos + 12]);
            *pos += 12;
            Some(StateId { seqid, other })
        };
        let rec = match tag {
            1 => {
                let clientid = u64b(buf, &mut pos)?;
                if buf.len() < pos + 8 {
                    return None;
                }
                let mut verifier = [0u8; 8];
                verifier.copy_from_slice(&buf[pos..pos + 8]);
                pos += 8;
                let name = bytes(buf, &mut pos)?;
                StateLogRecord::ClientConfirmed {
                    clientid,
                    verifier,
                    name,
                }
            }
            2 => {
                let clientid = u64b(buf, &mut pos)?;
                StateLogRecord::ClientExpired { clientid }
            }
            3 => {
                let clientid = u64b(buf, &mut pos)?;
                let owner = bytes(buf, &mut pos)?;
                let file = FileKey {
                    volume,
                    ino: u64b(buf, &mut pos)?,
                };
                let share_access = u32b(buf, &mut pos)?;
                let share_deny = u32b(buf, &mut pos)?;
                let stateid = sid(buf, &mut pos)?;
                let seqid = u32b(buf, &mut pos)?;
                StateLogRecord::Open {
                    clientid,
                    owner,
                    file,
                    share_access,
                    share_deny,
                    stateid,
                    seqid,
                }
            }
            4 => {
                let stateid = sid(buf, &mut pos)?;
                StateLogRecord::Close { stateid }
            }
            5 => {
                let stateid = sid(buf, &mut pos)?;
                let share_access = u32b(buf, &mut pos)?;
                let share_deny = u32b(buf, &mut pos)?;
                let seqid = u32b(buf, &mut pos)?;
                StateLogRecord::OpenDowngrade {
                    stateid,
                    share_access,
                    share_deny,
                    seqid,
                }
            }
            6 => {
                let clientid = u64b(buf, &mut pos)?;
                let owner = bytes(buf, &mut pos)?;
                let file = FileKey {
                    volume,
                    ino: u64b(buf, &mut pos)?,
                };
                let offset = u64b(buf, &mut pos)?;
                let length = u64b(buf, &mut pos)?;
                let locktype = u32b(buf, &mut pos)?;
                let stateid = sid(buf, &mut pos)?;
                let seqid = u32b(buf, &mut pos)?;
                StateLogRecord::Lock {
                    clientid,
                    owner,
                    file,
                    offset,
                    length,
                    locktype,
                    stateid,
                    seqid,
                }
            }
            7 => {
                let stateid = sid(buf, &mut pos)?;
                let offset = u64b(buf, &mut pos)?;
                let length = u64b(buf, &mut pos)?;
                let seqid = u32b(buf, &mut pos)?;
                StateLogRecord::Unlock {
                    stateid,
                    offset,
                    length,
                    seqid,
                }
            }
            _ => return None,
        };
        Some((rec, pos))
    }
}

/// In-memory state mutation log.
struct StateLog {
    /// (sequence number, record), in order. Sequence numbers start at 1.
    /// Without gaps, and empty until `keep`.
    records: std::collections::VecDeque<(u64, StateLogRecord)>,
    next_seq: u64,
    /// See [`StateManager::keep_log`].
    keep: bool,
}

impl StateLog {
    fn new() -> Self {
        StateLog {
            records: std::collections::VecDeque::new(),
            next_seq: 1,
            keep: false,
        }
    }

    /// Append a record, returning its sequence number.
    fn append(&mut self, record: &StateLogRecord) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        if !self.keep {
            return seq;
        }
        self.records.push_back((seq, record.clone()));
        while self.records.len() > MAX_LOG_RECORDS {
            self.records.pop_front();
        }
        seq
    }

    /// Oldest retained sequence number, or next_seq if empty.
    fn oldest_seq(&self) -> u64 {
        self.records
            .front()
            .map(|(s, _)| *s)
            .unwrap_or(self.next_seq)
    }
}

/// Per-bucket state: all client/open/lock records for the clientids that
/// hash to this bucket.
struct Bucket {
    clients: HashMap<u64, ClientRecord>,
    opens: HashMap<(u64, Vec<u8>), OpenRecord>,
    locks: HashMap<(u64, Vec<u8>), LockRecord>,
}

impl Bucket {
    fn new() -> Self {
        Bucket {
            clients: HashMap::new(),
            opens: HashMap::new(),
            locks: HashMap::new(),
        }
    }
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

    /// Append a mutation record to the state log. Returns the sequence number.
    /// Called by the primary on every state mutation; the standby tails these.
    /// If a persistent WAL is attached (§4.4 step 6), the record is also
    /// fsynced to the WAL before returning.
    fn log_append(&self, record: StateLogRecord) -> u64 {
        let seq = self.log.lock().unwrap().append(&record);
        if let Some(wal) = self.wal.lock().unwrap().as_mut() {
            if let Err(e) = wal.append(seq, &record) {
                eprintln!("state WAL append failed: {e}");
            }
        }
        seq
    }

    /// Keep the records of the state log from now on, for a standby to tail.
    /// Without this they are only counted. A standby that asks for an older
    /// one is told that it is too far behind.
    pub fn keep_log(&self) {
        self.log.lock().unwrap().keep = true;
    }

    /// Read log records with seq >= `from_seq`. Returns (records, oldest_seq).
    /// If `from_seq` is older than the oldest retained record, returns an
    /// error (the tailer has fallen too far behind).
    pub fn log_since(&self, from_seq: u64) -> Result<(Vec<(u64, StateLogRecord)>, u64), NfsError> {
        let log = self.log.lock().unwrap();
        let oldest = log.oldest_seq();
        if from_seq < oldest {
            return Err(NfsError::Status(NFS4ERR_INVAL));
        }
        // A tail server asks every few milliseconds: do not look at them all.
        let start = (from_seq - oldest).min(log.records.len() as u64) as usize;
        let out: Vec<_> = log.records.range(start..).cloned().collect();
        Ok((out, oldest))
    }

    /// Current log sequence number (next to be assigned).
    pub fn log_next_seq(&self) -> u64 {
        self.log.lock().unwrap().next_seq
    }

    /// Oldest retained log sequence number (for the tail server).
    pub fn log_oldest_seq(&self) -> u64 {
        self.log.lock().unwrap().oldest_seq()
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

    /// Remove a client and all its state (helper for apply).
    fn remove_client(&self, clientid: u64) {
        let idx = Self::bucket_idx(clientid);
        let mut names = self.names.lock().unwrap();
        let mut b = self.buckets[idx].lock().unwrap();
        Self::forget(&mut names, &mut b, clientid);
    }

    /// Removes a confirmed client with all it holds from `names` and from `b`,
    /// its bucket.
    fn forget(names: &mut Names, b: &mut Bucket, clientid: u64) {
        Self::drop_state(b, clientid);
        if let Some(c) = b.clients.remove(&clientid) {
            names.remove_client(clientid, &c.name);
        }
    }

    fn has_state(b: &Bucket, clientid: u64) -> bool {
        b.opens.keys().any(|(cid, _)| *cid == clientid)
            || b.locks.keys().any(|(cid, _)| *cid == clientid)
    }

    fn drop_state(b: &mut Bucket, clientid: u64) {
        b.opens.retain(|(cid, _), _| *cid != clientid);
        b.locks.retain(|(cid, _), _| *cid != clientid);
    }

    /// Bucket index for a clientid. The low 32 bits are counted up, so the
    /// low 6 bits distribute uniformly.
    #[inline]
    fn bucket_idx(clientid: u64) -> usize {
        (clientid as usize) & (NUM_BUCKETS - 1)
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

    /// Reap expired clients across all buckets. (Primarily for tests; the
    /// per-op paths reap lazily per bucket.)
    pub fn reap_expired(&self) {
        self.reap_all();
    }

    /// Reap expired clients in one bucket (and their opens/locks). Returns
    /// whether there were any. Lock ordering: names -> bucket.
    fn reap_bucket(&self, idx: usize) -> bool {
        let mut names = self.names.lock().unwrap();
        let mut b = self.buckets[idx].lock().unwrap();
        let now = Instant::now();
        let expired: Vec<u64> = b
            .clients
            .iter()
            .filter(|(_, c)| {
                c.lease_expiry < now
                    && self.health.lease_end(c.lease_expiry, now, self.lease()) < now
            })
            .map(|(id, _)| *id)
            .collect();
        for id in &expired {
            Self::forget(&mut names, &mut b, *id);
        }
        // Log expiries after releasing bucket/names locks.
        drop(b);
        drop(names);
        let any = !expired.is_empty();
        for id in expired {
            self.log_append(StateLogRecord::ClientExpired { clientid: id });
        }
        any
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

    /// Reap expired clients across all buckets, and the registrations that
    /// nobody confirmed for a lease. SETCLIENTID must not find either.
    fn reap_all(&self) {
        for idx in 0..NUM_BUCKETS {
            self.reap_bucket(idx);
        }
        let mut names = self.names.lock().unwrap();
        let now = Instant::now();
        let is_over = |id: &u64| names.pending(*id).is_some_and(|p| p.expires < now);
        let over: Vec<u64> = names.pending.keys().copied().filter(is_over).collect();
        for id in over {
            names.take_pending(id);
        }
    }

    /// The client is known and confirmed. Like RENEW, a request that names
    /// it renews its lease, also late.
    fn check_client(&self, clientid: u64) -> Result<(), NfsError> {
        self.renew(clientid).map_err(NfsError::Status)
    }

    /// The client is still known when something is stored for it. Nobody
    /// would ever remove what is stored for one that was reaped meanwhile.
    fn still_known(bucket: &Bucket, clientid: u64) -> Result<(), NfsError> {
        match bucket.clients.contains_key(&clientid) {
            true => Ok(()),
            false => Err(NfsError::Status(NFS4ERR_EXPIRED)),
        }
    }

    fn renew_lease_in(&self, bucket: &mut Bucket, clientid: u64) {
        if let Some(c) = bucket.clients.get_mut(&clientid) {
            c.lease_expiry = Instant::now() + self.lease();
        }
    }

    /// SETCLIENTID (RFC 7530 §16.33.5) by user `principal`: returns the client
    /// ID and the verifier for the CONFIRM. Until that comes, nothing changes
    /// for a confirmed client of this name.
    ///
    /// At the admission-control cap, a NEW name gets `Err(NFS4ERR_DELAY)`; a
    /// known client may always come back. `Err(NFS4ERR_CLID_INUSE)`: the name
    /// belongs to another user, who has files open.
    pub fn setclientid(
        &self,
        verifier: [u8; 8],
        name: Vec<u8>,
        principal: u32,
    ) -> Result<(u64, [u8; 8]), u32> {
        self.reap_all();
        let mut names = self.names.lock().unwrap();
        let mut same = None;
        match names.by_name.get(&name).map(|known| known.clients.first()) {
            Some(Some(&id)) => {
                let b = self.buckets[Self::bucket_idx(id)].lock().unwrap();
                let c = &b.clients[&id];
                if !c.is_of_another(principal) {
                    // The same start of the client: it keeps its ID. After a
                    // new start it gets another, so that what the earlier one
                    // still sends cannot be taken for its own.
                    same = (c.verifier == verifier).then_some(id);
                } else if Self::has_state(&b, id) {
                    return Err(NFS4ERR_CLID_INUSE);
                }
            }
            Some(None) => {}
            None => {
                let max = self.max_clients();
                if max > 0 && self.count(&names) >= max {
                    return Err(NFS4ERR_DELAY);
                }
            }
        }
        let clientid = same.unwrap_or_else(|| self.new_clientid(&names));
        let confirm = random().to_ne_bytes();
        let pending = Pending {
            clientid,
            verifier,
            confirm,
            principal,
            expires: Instant::now() + self.lease(),
        };
        names.set_pending(name, pending);
        Ok((clientid, confirm))
    }

    fn new_clientid(&self, names: &Names) -> u64 {
        loop {
            let id = ((self.boot_gen as u64) << 32) | self.client_seq.take() as u64;
            let b = self.buckets[Self::bucket_idx(id)].lock().unwrap();
            if !b.clients.contains_key(&id) && names.pending(id).is_none() {
                return id;
            }
        }
    }

    /// SETCLIENTID_CONFIRM (RFC 7530 §16.34.5) with the verifier that
    /// SETCLIENTID returned. Here, and nowhere else, a client that started
    /// again loses what its earlier start held.
    pub fn confirm(&self, clientid: u64, confirm: [u8; 8], principal: u32) -> Result<(), u32> {
        let mut names = self.names.lock().unwrap();
        let lease_expiry = Instant::now() + self.lease();
        match names.pending(clientid) {
            Some(p) if p.confirm == confirm => {
                if p.principal != principal {
                    return Err(NFS4ERR_CLID_INUSE);
                }
            }
            _ => {
                // The repetition of one that worked.
                let mut b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
                let c = b.clients.get_mut(&clientid);
                let c = c.filter(|c| c.confirm == Some(confirm));
                let c = c.ok_or(NFS4ERR_STALE_CLIENTID)?;
                if c.is_of_another(principal) {
                    return Err(NFS4ERR_CLID_INUSE);
                }
                c.lease_expiry = lease_expiry;
                return Ok(());
            }
        }
        let (name, pending) = names.take_pending(clientid).expect("found above");
        let verifier = pending.verifier;
        let clients = match names.by_name.get(&name) {
            Some(known) => known.clients.clone(),
            None => Vec::new(),
        };
        let mut removed = Vec::new();
        if !clients.contains(&clientid) {
            for id in clients {
                let mut b = self.buckets[Self::bucket_idx(id)].lock().unwrap();
                let c = &b.clients[&id];
                let of_another = c.is_of_another(principal);
                // Only the first can be: nothing was removed yet.
                if of_another && Self::has_state(&b, id) {
                    return Err(NFS4ERR_CLID_INUSE);
                }
                if of_another || c.verifier != verifier {
                    Self::forget(&mut names, &mut b, id);
                    removed.push(id);
                }
            }
            let known = names.by_name.entry(name.clone()).or_default();
            known.clients.insert(0, clientid);
        }
        let client = ClientRecord {
            verifier,
            name: name.clone(),
            confirm: Some(confirm),
            principal: Some(principal),
            lease_expiry,
        };
        let mut b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
        b.clients.insert(clientid, client);
        drop(b);
        drop(names);
        for clientid in removed {
            self.log_append(StateLogRecord::ClientExpired { clientid });
        }
        self.log_append(StateLogRecord::ClientConfirmed {
            clientid,
            verifier,
            name,
        });
        Ok(())
    }

    /// RENEW: renew the lease of a confirmed client.
    ///
    /// Also when the lease is over: as long as the client is known, nobody
    /// else got its locks from this server. Its RENEW may have waited behind
    /// slow commits on the same connection.
    pub fn renew(&self, clientid: u64) -> Result<(), u32> {
        let idx = Self::bucket_idx(clientid);
        let known = {
            let mut b = self.buckets[idx].lock().unwrap();
            self.renew_lease_in(&mut b, clientid);
            b.clients.contains_key(&clientid)
        };
        self.reap_bucket(idx); // the others in it
        if known {
            Ok(())
        } else {
            Err(self.missing_client(clientid))
        }
    }

    /// Whether an OPEN of this client can succeed now: the client is known
    /// and, for all but a reclaim, the grace period is over. The server asks
    /// before it creates or truncates a file for an OPEN.
    pub fn check_open(&self, clientid: u64, reclaim: bool) -> Result<(), NfsError> {
        self.check_client(clientid)?;
        match (reclaim, self.in_grace()) {
            (true, false) => Err(NfsError::Status(NFS4ERR_NO_GRACE)),
            (false, true) => Err(NfsError::Status(NFS4ERR_GRACE)),
            _ => Ok(()),
        }
    }

    /// Would an OPEN of `file` conflict with the share modes of other
    /// clients? For an OPEN that changes the file before [`Self::open`]
    /// decides. Takes no lock but those of this type, so the caller may hold
    /// the one of the filesystem.
    pub fn check_share(
        &self,
        clientid: u64,
        file: FileKey,
        share_access: u32,
        share_deny: u32,
    ) -> Result<(), NfsError> {
        let _conflict = self.conflict.lock().unwrap();
        self.no_share_conflict(clientid, file, share_access, share_deny)
    }

    /// Compares share modes with the existing opens of the same file,
    /// except those of the same client. Called with the conflict lock held.
    fn no_share_conflict(
        &self,
        clientid: u64,
        file: FileKey,
        share_access: u32,
        share_deny: u32,
    ) -> Result<(), NfsError> {
        self.no_conflict(|| {
            for bucket in &self.buckets {
                let b = bucket.lock().unwrap();
                for o in b.opens.values() {
                    if o.file != file || o.clientid == clientid {
                        continue;
                    }
                    // If existing denies what we want, or we deny what existing has.
                    let deny_conflict = (o.share_deny & share_access) != 0;
                    let access_conflict = (share_deny & o.share_access) != 0;
                    if deny_conflict || access_conflict {
                        return Some((o.clientid, NfsError::Status(NFS4ERR_DENIED)));
                    }
                }
            }
            None
        })
    }

    /// OPEN: create open state. Checks share reservations.
    /// Returns the OpenRecord or an NFS error.
    ///
    /// `reclaim` = CLAIM_PREVIOUS (RFC 7530 §8.4): the client re-establishes
    /// state it held before a server restart. Reclaim is only valid during
    /// the grace period and is granted without share-conflict checks (the
    /// server lost all pre-restart state, so there is nothing to check
    /// against). Non-reclaim opens during grace fail with NFS4ERR_GRACE.
    ///
    /// The share-conflict check scans all buckets under the conflict lock,
    /// so two racing opens observe a consistent view and conflict detection
    /// stays exact (same atomicity the old global lock provided).
    pub fn open(
        &self,
        seqid: u32,
        clientid: u64,
        owner: Vec<u8>,
        file: FileKey,
        share_access: u32,
        share_deny: u32,
        reclaim: bool,
    ) -> Result<OpenRecord, NfsError> {
        self.check_open(clientid, reclaim)?;
        let rec = if reclaim {
            self.insert_open(seqid, clientid, owner, file, share_access, share_deny)
        } else {
            // Serialize conflict-check+insert vs other open()/lock() calls.
            // Lock ordering: conflict -> bucket.
            let _conflict = self.conflict.lock().unwrap();
            self.no_share_conflict(clientid, file, share_access, share_deny)?;
            let mut b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
            self.insert_open_in(
                &mut b,
                seqid,
                clientid,
                owner,
                file,
                share_access,
                share_deny,
            )
        }?;
        self.log_append(StateLogRecord::Open {
            clientid: rec.clientid,
            owner: rec.owner.clone(),
            file: rec.file,
            share_access: rec.share_access,
            share_deny: rec.share_deny,
            stateid: rec.stateid.clone(),
            seqid: rec.seqid,
        });
        Ok(rec)
    }

    /// Merge-or-insert an open record into an already-locked bucket.
    /// Called with the bucket lock held (and, for non-reclaim opens, the
    /// conflict lock held).
    fn insert_open_in(
        &self,
        b: &mut Bucket,
        seqid: u32,
        clientid: u64,
        owner: Vec<u8>,
        file: FileKey,
        share_access: u32,
        share_deny: u32,
    ) -> Result<OpenRecord, NfsError> {
        Self::still_known(b, clientid)?;
        let key = (clientid, owner.clone());
        // If the same open_owner reopens the same file, merge share modes
        // (upgrade) instead of creating a duplicate. Accept any seqid for
        // the upgrade to be lenient with client seqid tracking.
        if let Some(existing) = b.opens.get_mut(&key) {
            if existing.file == file {
                existing.share_access |= share_access;
                existing.share_deny |= share_deny;
                existing.seqid = seqid;
                existing.stateid.seqid += 1;
                let rec = existing.clone();
                self.renew_lease_in(b, clientid);
                return Ok(rec);
            }
        }
        let stateid = self.new_stateid();
        let rec = OpenRecord {
            clientid,
            owner,
            file,
            stateid,
            share_access,
            share_deny,
            seqid,
        };
        b.opens.insert(key, rec.clone());
        self.renew_lease_in(b, clientid);
        Ok(rec)
    }

    /// Insert an open record for the reclaim path (no conflict checks; the
    /// caller holds no locks).
    fn insert_open(
        &self,
        seqid: u32,
        clientid: u64,
        owner: Vec<u8>,
        file: FileKey,
        share_access: u32,
        share_deny: u32,
    ) -> Result<OpenRecord, NfsError> {
        let mut b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
        self.insert_open_in(
            &mut b,
            seqid,
            clientid,
            owner,
            file,
            share_access,
            share_deny,
        )
    }

    /// Scan all buckets for the open with this exact stateid.
    /// Returns (bucket_idx, key). The stateid doesn't encode the clientid,
    /// so this is a full scan (as before); callers re-validate under the
    /// bucket lock.
    fn find_open_key(&self, stateid: &StateId) -> Option<(usize, (u64, Vec<u8>))> {
        for (idx, bucket) in self.buckets.iter().enumerate() {
            let b = bucket.lock().unwrap();
            if let Some((k, _)) = b.opens.iter().find(|(_, o)| &o.stateid == stateid) {
                return Some((idx, k.clone()));
            }
        }
        None
    }

    /// CLOSE: release open state. Validates seqid for replay.
    pub fn close(&self, stateid: &StateId, seqid: u32) -> Result<(), NfsError> {
        // Find the open by stateid.
        let found = self.find_open_key(stateid);
        match found {
            Some((idx, k)) => {
                let removed = {
                    let mut b = self.buckets[idx].lock().unwrap();
                    // Re-validate under the bucket lock: may have been closed
                    // concurrently between the scan and now.
                    let o = match b.opens.get(&k) {
                        Some(o) if &o.stateid == stateid => o,
                        _ => return Err(NfsError::Status(NFS4ERR_EXPIRED)),
                    };
                    if seqid != o.seqid + 1 {
                        // Replay or bad seqid.
                        if seqid == o.seqid {
                            return Ok(()); // Replay: already closed, return success.
                        }
                        return Err(NfsError::Status(NFS4ERR_BAD_SEQID));
                    }
                    let clientid = o.clientid;
                    b.opens.remove(&k);
                    // Also remove locks held by this open's owner? No, locks are
                    // separate. But if no opens remain for the file, keep locks
                    // (they're independent in NFSv4).
                    self.renew_lease_in(&mut b, clientid);
                    true
                };
                if removed {
                    self.log_append(StateLogRecord::Close {
                        stateid: stateid.clone(),
                    });
                }
                Ok(())
            }
            None => Err(NfsError::Status(self.missing_state(stateid))),
        }
    }

    /// Take back an open that no client was told of: its OPEN ended with an
    /// error. Returns false, changing nothing, if it has changed since, for
    /// example because its owner opened the file again.
    pub fn forget_open(&self, stateid: &StateId) -> bool {
        let Some((idx, k)) = self.find_open_key(stateid) else {
            return false;
        };
        {
            let mut b = self.buckets[idx].lock().unwrap();
            if b.opens.get(&k).is_none_or(|o| &o.stateid != stateid) {
                return false;
            }
            b.opens.remove(&k);
        }
        self.log_append(StateLogRecord::Close {
            stateid: stateid.clone(),
        });
        true
    }

    /// Find an open by stateid. Returns an owned record: with per-bucket
    /// locks there is no single guard that can back a reference.
    pub fn find_open(&self, stateid: &StateId) -> Option<OpenRecord> {
        for bucket in &self.buckets {
            let b = bucket.lock().unwrap();
            if let Some(o) = b.opens.values().find(|o| &o.stateid == stateid) {
                return Some(o.clone());
            }
        }
        None
    }

    /// OPEN_DOWNGRADE: reduce share_access/share_deny. Validates seqid.
    pub fn open_downgrade(
        &self,
        stateid: &StateId,
        seqid: u32,
        share_access: u32,
        share_deny: u32,
    ) -> Result<StateId, NfsError> {
        let found = self.find_open_key(stateid);
        match found {
            Some((idx, k)) => {
                let (sid, downgraded) = {
                    let mut b = self.buckets[idx].lock().unwrap();
                    let o = match b.opens.get_mut(&k) {
                        Some(o) if &o.stateid == stateid => o,
                        _ => return Err(NfsError::Status(NFS4ERR_EXPIRED)),
                    };
                    if seqid != o.seqid + 1 {
                        if seqid == o.seqid {
                            return Ok(o.stateid.clone()); // Replay.
                        }
                        return Err(NfsError::Status(NFS4ERR_BAD_SEQID));
                    }
                    // Downgrade must be a subset of current modes.
                    if (share_access & !o.share_access) != 0 || (share_deny & !o.share_deny) != 0 {
                        return Err(NfsError::Status(NFS4ERR_INVAL));
                    }
                    o.share_access = share_access;
                    o.share_deny = share_deny;
                    o.seqid = seqid;
                    // Bump stateid seqid.
                    o.stateid.seqid += 1;
                    let sid = o.stateid.clone();
                    let clientid = o.clientid;
                    self.renew_lease_in(&mut b, clientid);
                    (sid, true)
                };
                if downgraded {
                    self.log_append(StateLogRecord::OpenDowngrade {
                        stateid: stateid.clone(),
                        share_access,
                        share_deny,
                        seqid,
                    });
                }
                Ok(sid)
            }
            None => Err(NfsError::Status(self.missing_state(stateid))),
        }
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

    /// Check if a client has any state (for testing).
    pub fn client_has_state(&self, clientid: u64) -> bool {
        let b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
        Self::has_state(&b, clientid)
    }

    /// Number of clients, also those that only asked for an ID so far (for
    /// tests/metrics).
    pub fn client_count(&self) -> usize {
        self.count(&self.names.lock().unwrap())
    }

    fn count(&self, names: &Names) -> usize {
        let clients = |b: &Mutex<Bucket>| b.lock().unwrap().clients.len();
        self.buckets.iter().map(clients).sum::<usize>() + names.unconfirmed()
    }

    /// Set the admission-control cap (§4.1 step 5). 0 = unlimited.
    pub fn set_max_clients(&self, max: usize) {
        self.max_clients
            .store(max, std::sync::atomic::Ordering::Relaxed);
    }

    /// The admission-control cap (0 = unlimited).
    pub fn max_clients(&self) -> usize {
        self.max_clients.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// True if the server is at its client cap (admission control).
    pub fn at_client_cap(&self) -> bool {
        let max = self.max_clients();
        max > 0 && self.client_count() >= max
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

    /// Attach a persistent state WAL (§4.4 step 6). From this point, every
    /// log_append is also fsynced to the WAL.
    pub fn set_wal(&self, wal: crate::state_wal::StateWal) {
        *self.wal.lock().unwrap() = Some(wal);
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
mod tests {
    use super::*;

    fn key(ino: u64) -> FileKey {
        FileKey {
            volume: [9; 16],
            ino,
        }
    }
    use std::time::Duration;

    /// Registers a client and confirms it.
    fn client(sm: &StateManager, verifier: [u8; 8], name: Vec<u8>) -> u64 {
        let (id, confirm) = sm.setclientid(verifier, name, 0).unwrap();
        sm.confirm(id, confirm, 0).unwrap();
        id
    }

    #[test]
    fn lease_expiry_reaps_state() {
        let sm = StateManager::with_lease(Duration::from_millis(100));
        let cid = client(&sm, [1u8; 8], b"test".to_vec());
        // Create an open.
        sm.open(1, cid, b"owner".to_vec(), key(1), 3, 0, false)
            .unwrap();
        assert!(sm.client_has_state(cid));
        // Wait for lease to expire.
        std::thread::sleep(Duration::from_millis(150));
        sm.reap_expired();
        // State should be gone.
        assert!(!sm.client_has_state(cid));
        // Open should fail with stale clientid.
        assert!(sm
            .open(1, cid, b"owner2".to_vec(), key(1), 3, 0, false)
            .is_err());
    }

    /// Lets the lease of a client end now.
    fn expire(sm: &StateManager, cid: u64) {
        let mut b = sm.buckets[StateManager::bucket_idx(cid)].lock().unwrap();
        b.clients.get_mut(&cid).unwrap().lease_expiry = Instant::now() - Duration::from_secs(1);
    }

    /// A late RENEW, OPEN or LOCK keeps the state, until it is reaped.
    #[test]
    fn a_late_renew_counts_until_the_state_is_reaped() {
        let sm = StateManager::new();
        let cid = client(&sm, [1u8; 8], b"test".to_vec());
        let open = |n| sm.open(n, cid, b"owner".to_vec(), key(1), 3, 0, false);
        open(1).unwrap();
        let lock = || sm.lock(cid, b"l".to_vec(), key(1), 2, 0, 9, None, false);
        lock().unwrap();
        for late in 0..3 {
            expire(&sm, cid);
            match late {
                0 => assert!(sm.renew(cid).is_ok()),
                1 => drop(open(2).unwrap()),
                _ => drop(lock().unwrap()),
            }
            sm.reap_expired();
            assert!(sm.client_has_state(cid));
        }
        expire(&sm, cid);
        sm.reap_expired();
        assert!(sm.renew(cid).is_err() && open(3).is_err() && lock().is_err());
    }

    /// An imported client with the name of another expires: the other one
    /// keeps its name.
    #[test]
    fn an_expired_client_takes_no_other_name_along() {
        let sm = StateManager::with_server_id(1);
        let own = client(&sm, [2; 8], b"c".to_vec());
        let imported = (2 << 32) | 7;
        sm.import_records(&[StateLogRecord::ClientConfirmed {
            clientid: imported,
            verifier: [1; 8],
            name: b"c".to_vec(),
        }]);
        expire(&sm, imported);
        sm.reap_expired();
        assert!(sm.renew(imported).is_err());
        assert_eq!(sm.setclientid([2; 8], b"c".to_vec(), 0).unwrap().0, own);
    }

    /// A node takes over state while clients renew, open and register.
    #[test]
    fn an_import_and_requests_do_not_block_each_other() {
        let sm = std::sync::Arc::new(StateManager::with_server_id(1));
        let cid = client(&sm, [1; 8], b"a".to_vec());
        // In the same bucket.
        let imported = (2 << 32) | cid & 0xffff_ffff;
        let (done, end) = std::sync::mpsc::channel();
        let import = StateLogRecord::ClientConfirmed {
            clientid: imported,
            verifier: [1; 8],
            name: b"b".to_vec(),
        };
        let expired = StateLogRecord::ClientExpired { clientid: imported };
        for thread in 0..2 {
            let (sm, done) = (sm.clone(), done.clone());
            let (import, expired) = (import.clone(), expired.clone());
            std::thread::spawn(move || {
                for _ in 0..100_000 {
                    if thread == 0 {
                        sm.apply_record(&import);
                        sm.apply_record(&expired);
                    } else {
                        assert!(sm.renew(cid).is_ok());
                    }
                }
                done.send(()).unwrap();
            });
        }
        for _ in 0..2 {
            end.recv_timeout(Duration::from_secs(60)).expect("deadlock");
        }
    }

    /// Whoever asks for what expired clients hold gets it, and they get it
    /// back neither with a RENEW nor with another request.
    #[test]
    fn a_conflict_frees_what_expired_clients_hold() {
        let sm = StateManager::new();
        let clients: Vec<u64> = (0..4u8)
            .map(|n| {
                let cid = client(&sm, [n; 8], vec![n]);
                cid
            })
            .collect();
        let lock = |c: u64, kind| sm.lock(c, b"l".to_vec(), key(1), kind, 0, 9, None, false);
        let open = |c: u64, deny| sm.open(1, c, b"o".to_vec(), key(1), 1, deny, false);
        // Three readers share a lock, the fourth client wants to write.
        for &c in &clients[..3] {
            lock(c, 1).unwrap();
            open(c, 0).unwrap();
        }
        expire(&sm, clients[0]);
        expire(&sm, clients[1]);
        assert!(lock(clients[3], 2).is_err(), "the third is alive");
        expire(&sm, clients[2]);
        assert!(open(clients[3], 3).is_ok());
        assert!(lock(clients[3], 2).is_ok());
        for &c in &clients[..3] {
            assert!(sm.renew(c).is_err() && lock(c, 1).is_err() && open(c, 0).is_err());
        }
    }

    /// Records are counted always, and kept only for a standby.
    #[test]
    fn the_log_is_kept_on_request() {
        for keep in [false, true] {
            let sm = StateManager::new();
            if keep {
                sm.keep_log();
            }
            let cid = client(&sm, [1u8; 8], b"c".to_vec());
            for i in 0..10_000u64 {
                let owner = i.to_be_bytes().to_vec();
                sm.open(1, cid, owner, key(i), 3, 0, false).unwrap();
            }
            assert_eq!(sm.log_next_seq(), 10_002);
            assert_eq!(
                sm.log.lock().unwrap().records.len(),
                if keep { 10_001 } else { 0 }
            );
            if keep {
                let (tail, oldest) = sm.log_since(10_000).unwrap();
                let seqs: Vec<_> = tail.iter().map(|(seq, _)| *seq).collect();
                assert_eq!((seqs, oldest), (vec![10_000, 10_001], 1));
                assert!(sm.log_since(10_002).unwrap().0.is_empty());
                assert!(sm.log_since(u64::MAX).unwrap().0.is_empty());
            } else {
                // From here on there is no gap, and what is lost is refused.
                sm.keep_log();
                sm.open(1, cid, b"o".to_vec(), key(1), 3, 0, false).unwrap();
                assert!(sm.log_since(10_001).is_err());
                assert_eq!(sm.log_since(10_002).unwrap().0.len(), 1);
            }
        }
    }

    #[test]
    fn share_deny_conflict() {
        let sm = StateManager::new();
        let cid1 = client(&sm, [1u8; 8], b"c1".to_vec());
        let cid2 = client(&sm, [2u8; 8], b"c2".to_vec());
        // c1 opens with DENY_WRITE.
        sm.open(1, cid1, b"o1".to_vec(), key(1), 3, 2, false)
            .unwrap();
        // c2 tries to open for WRITE — should be denied.
        let res = sm.open(1, cid2, b"o2".to_vec(), key(1), 2, 0, false);
        assert!(res.is_err());
    }

    #[test]
    fn lock_conflict() {
        let sm = StateManager::new();
        let cid1 = client(&sm, [1u8; 8], b"c1".to_vec());
        let cid2 = client(&sm, [2u8; 8], b"c2".to_vec());
        let o1 = sm
            .open(1, cid1, b"o1".to_vec(), key(1), 3, 0, false)
            .unwrap();
        let o2 = sm
            .open(1, cid2, b"o2".to_vec(), key(1), 3, 0, false)
            .unwrap();
        // c1 locks [0,1000) WRITE.
        sm.lock(
            cid1,
            b"l1".to_vec(),
            key(1),
            2,
            0,
            1000,
            Some(&o1.stateid),
            false,
        )
        .unwrap();
        // c2 tries overlapping [500,1500) — should fail.
        let res = sm.lock(
            cid2,
            b"l2".to_vec(),
            key(1),
            2,
            500,
            1000,
            Some(&o2.stateid),
            false,
        );
        assert!(res.is_err());
        // c2 locks non-overlapping [2000,3000) — should succeed.
        sm.lock(
            cid2,
            b"l2".to_vec(),
            key(1),
            2,
            2000,
            1000,
            Some(&o2.stateid),
            false,
        )
        .unwrap();
    }

    /// Logs written before the blocking types were normalized hold
    /// WRITEW_LT(4); such a replayed lock must still conflict.
    #[test]
    fn replayed_blocking_lock_conflicts() {
        let sm = StateManager::new();
        let cid = client(&sm, [2u8; 8], b"c2".to_vec());
        let holder = cid + 1;
        sm.apply_record(&StateLogRecord::ClientConfirmed {
            clientid: holder,
            verifier: [1; 8],
            name: b"c1".to_vec(),
        });
        sm.apply_record(&StateLogRecord::Lock {
            clientid: holder,
            owner: b"l1".to_vec(),
            file: key(1),
            offset: 0,
            length: 1000,
            locktype: 4,
            stateid: sm.new_stateid(),
            seqid: 0,
        });
        let err = sm
            .lock(cid, b"l2".to_vec(), key(1), 1, 500, 1000, None, false)
            .unwrap_err();
        assert_eq!(
            err,
            NfsError::LockDenied(LockDenied {
                offset: 0,
                length: 1000,
                locktype: 2,
                clientid: holder,
                owner: b"l1".to_vec(),
            })
        );
    }

    // --- Server-qualified ids (docs/v40-state-partitioning.md §4.2) ---

    /// Every start has a generation of its own, also with the same server ID,
    /// and counts from another number: no ID comes twice.
    #[test]
    fn no_start_repeats_an_id_of_another() {
        let (mut clients, mut states) = (HashSet::new(), HashSet::new());
        let (mut client_seqs, mut state_seqs) = (HashSet::new(), HashSet::new());
        for n in 0..1000 {
            let sm = StateManager::with_server_id(n % 3);
            assert!(sm.server_id() != 0 && sm.boot_gen() != 0);
            assert!(n % 3 == 0 || sm.server_id() == n % 3);
            for name in [b"a", b"b"] {
                let cid = client(&sm, [1; 8], name.to_vec());
                assert_eq!(StateManager::clientid_generation(cid), sm.boot_gen());
                assert!(clients.insert(cid));
                let o = sm.open(1, cid, b"o".to_vec(), key(1), 1, 0, false);
                let sid = o.unwrap().stateid;
                assert!(states.insert(sid.other));
                assert!(sm.owns_stateid(&sid));
                client_seqs.insert(cid as u32);
                state_seqs.insert(sid.other[8..].to_vec());
            }
        }
        assert!(client_seqs.len() > 1900 && state_seqs.len() > 1900);
    }

    #[test]
    fn two_servers_never_issue_same_clientid() {
        // The failover hazard: a standby must never reissue the dead
        // primary's clientids.
        let primary = StateManager::with_server_id(7);
        let standby = StateManager::with_server_id(8);
        let mut seen = std::collections::HashSet::new();
        for i in 0..100 {
            let c1 = client(&primary, [1u8; 8], format!("p{i}").into_bytes());
            let c2 = client(&standby, [1u8; 8], format!("s{i}").into_bytes());
            assert!(seen.insert(c1), "primary reissued clientid {c1:#x}");
            assert!(
                seen.insert(c2),
                "standby aliased primary's clientid {c2:#x}"
            );
        }
    }

    #[test]
    fn stateid_carries_server_id_and_boot_gen() {
        let sm = StateManager::with_server_id(42);
        let cid = client(&sm, [1u8; 8], b"c1".to_vec());
        let o = sm
            .open(1, cid, b"o1".to_vec(), key(1), 3, 0, false)
            .unwrap();
        assert_eq!(StateManager::stateid_server_id(&o.stateid), 42);
        assert!(sm.owns_stateid(&o.stateid));
        // A stateid from another server is not ours.
        let other = StateManager::with_server_id(43);
        assert!(!other.owns_stateid(&o.stateid));
    }

    #[test]
    fn stateid_does_not_alias_across_boots() {
        // Two boots of the same server id get different boot generations,
        // so a pre-restart stateid can never equal a post-restart one.
        // (With overwhelming probability; /dev/urandom-backed.)
        let boot1 = StateManager::with_server_id(9);
        let boot2 = StateManager::with_server_id(9);
        let cid1 = client(&boot1, [1u8; 8], b"c".to_vec());
        let cid2 = client(&boot2, [1u8; 8], b"c".to_vec());
        let o1 = boot1
            .open(1, cid1, b"o".to_vec(), key(1), 3, 0, false)
            .unwrap();
        let o2 = boot2
            .open(1, cid2, b"o".to_vec(), key(1), 3, 0, false)
            .unwrap();
        assert_ne!(
            StateManager::stateid_boot_gen(&o1.stateid),
            StateManager::stateid_boot_gen(&o2.stateid),
            "boot generations collided"
        );
        assert_ne!(o1.stateid, o2.stateid);
        assert!(boot1.owns_stateid(&o1.stateid));
        assert!(!boot1.owns_stateid(&o2.stateid));
        assert!(!boot2.owns_stateid(&o1.stateid));
    }

    #[test]
    fn set_server_id_rejected_after_registration() {
        let sm = StateManager::new();
        sm.set_server_id(0);
        assert_ne!(sm.server_id(), 0);
        sm.set_server_id(5);
        assert_eq!(sm.server_id(), 5);
        let cid = client(&sm, [1u8; 8], b"c".to_vec());
        let o = sm.open(1, cid, b"o".to_vec(), key(1), 1, 0, false).unwrap();
        assert_eq!(StateManager::stateid_server_id(&o.stateid), 5);
        // Changing the id after ids were issued would break the
        // no-aliasing invariant: must panic.
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            sm.set_server_id(6);
        }));
        assert!(r.is_err());
    }

    // --- Bucketed concurrency (no global state lock) ---

    #[test]
    fn concurrent_disjoint_clients_no_deadlock() {
        use std::sync::{Arc, Barrier};
        let sm = Arc::new(StateManager::with_server_id(1));
        let n = 32usize;
        let barrier = Arc::new(Barrier::new(n));
        let mut handles = vec![];
        for i in 0..n {
            let sm = sm.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                let v = [i as u8; 8];
                let cid = client(&sm, v, format!("client-{i}").into_bytes());
                // Each client opens/closes its own files: no conflicts expected.
                for j in 0..20u64 {
                    let rec = sm
                        .open(
                            1,
                            cid,
                            format!("owner-{j}").into_bytes(),
                            key(1000 + j),
                            3,
                            0,
                            false,
                        )
                        .expect("disjoint open failed");
                    sm.close(&rec.stateid, 2).expect("close failed");
                }
                assert!(sm.renew(cid).is_ok());
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(sm.client_count(), n);
    }

    #[test]
    fn concurrent_conflicting_opens_exactly_one_wins() {
        // Two clients racing to OPEN the same file with mutually conflicting
        // share modes: the cross-bucket conflict check must stay exact, so
        // exactly one wins and the other gets DENIED.
        use std::sync::{Arc, Barrier};
        let sm = Arc::new(StateManager::new());
        let cid1 = client(&sm, [1u8; 8], b"c1".to_vec());
        let cid2 = client(&sm, [2u8; 8], b"c2".to_vec());
        // Sanity: the two clients land in different buckets.
        assert_ne!(cid1 & 63, cid2 & 63);
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = vec![];
        for cid in [cid1, cid2] {
            let sm = sm.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                // OPEN for WRITE with DENY_WRITE: conflicts with any writer.
                sm.open(1, cid, b"o".to_vec(), key(777), 2, 2, false)
            }));
        }
        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let oks = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(
            oks, 1,
            "exactly one conflicting open must win, got {results:?}"
        );
    }

    // --- SETCLIENTID and its CONFIRM (RFC 7530 §16.33.5, §16.34.5) ---

    fn open_one(sm: &StateManager, cid: u64) -> Result<StateId, NfsError> {
        sm.open(1, cid, b"o".to_vec(), key(5), 3, 0, false)
            .map(|o| o.stateid)
    }

    /// An open whose OPEN failed goes, and the next node does not hear of it
    /// either. One that its owner uses further stays.
    #[test]
    fn an_open_is_forgotten_unless_it_changed() {
        let sm = StateManager::new();
        sm.keep_log();
        let cid = client(&sm, [1; 8], b"x".to_vec());
        let other = client(&sm, [1; 8], b"y".to_vec());
        let deny = |cid| sm.open(1, cid, b"o".to_vec(), key(5), 3, 3, false);
        let sid = open_one(&sm, cid).unwrap();
        assert!(deny(other).is_err());
        assert!(sm.forget_open(&sid));
        assert!(sm.find_open(&sid).is_none());
        assert!(!sm.forget_open(&sid));
        let held = deny(other).unwrap().stateid;
        sm.close(&held, 2).unwrap();

        let sid = open_one(&sm, cid).unwrap();
        open_one(&sm, cid).unwrap();
        assert!(!sm.forget_open(&sid));
        assert!(deny(other).is_err());
    }

    /// The same start of a client registers again, for another callback
    /// address or after a lost reply: same ID, another verifier, and nothing
    /// it holds is touched.
    #[test]
    fn a_second_setclientid_of_one_start_keeps_everything() {
        let sm = StateManager::new();
        let cid = client(&sm, [1; 8], b"x".to_vec());
        let sid = open_one(&sm, cid).unwrap();
        let (again, c1) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
        assert_eq!(again, cid);
        // Not confirmed yet: the client goes on as before.
        sm.renew(cid).unwrap();
        open_one(&sm, cid).unwrap();
        // A third one replaces the second.
        let (again, c2) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
        assert!(again == cid && c1 != c2);
        assert_eq!(sm.confirm(cid, c1, 0), Err(NFS4ERR_STALE_CLIENTID));
        sm.confirm(cid, c2, 0).unwrap();
        // The state ID changed with the second OPEN of the same owner.
        let bumped = StateId { seqid: 1, ..sid };
        sm.close(&bumped, 2).unwrap();
        assert_eq!(sm.client_count(), 1);
    }

    /// A client that started again gets a new ID. What its earlier start
    /// held goes with the CONFIRM and not before.
    #[test]
    fn a_new_start_of_a_client_takes_effect_with_the_confirm() {
        let sm = StateManager::new();
        sm.keep_log();
        let old = client(&sm, [1; 8], b"x".to_vec());
        let sid = open_one(&sm, old).unwrap();
        let (new, confirm) = sm.setclientid([2; 8], b"x".to_vec(), 0).unwrap();
        assert_ne!(old, new);
        assert_eq!(sm.renew(new), Err(NFS4ERR_STALE_CLIENTID));
        assert!(open_one(&sm, new).is_err());
        sm.renew(old).unwrap();
        assert!(sm.find_open(&sid).is_some());
        assert_eq!(sm.client_count(), 1);

        sm.confirm(new, confirm, 0).unwrap();
        assert!(sm.find_open(&sid).is_none());
        assert_eq!(sm.renew(old), Err(NFS4ERR_EXPIRED));
        assert_eq!(
            sm.close(&sid, 2),
            Err(NfsError::Status(NFS4ERR_EXPIRED)),
            "its state was here"
        );
        open_one(&sm, new).unwrap();
        // A standby or a replay ends with the same.
        let other = StateManager::new();
        for (_, record) in sm.log_since(1).unwrap().0 {
            other.apply_record(&record);
        }
        assert!(other.renew(old).is_err() && !other.client_has_state(old));
        assert!(other.renew(new).is_ok() && other.client_has_state(new));
    }

    /// Nobody is confirmed yet: each SETCLIENTID replaces the one before.
    #[test]
    fn of_several_registrations_only_the_last_can_be_confirmed() {
        let sm = StateManager::new();
        for (v1, v2) in [(1, 1), (1, 2)] {
            let name = vec![v1, v2];
            let (id1, c1) = sm.setclientid([v1; 8], name.clone(), 0).unwrap();
            let (id2, c2) = sm.setclientid([v2; 8], name.clone(), 0).unwrap();
            assert!(id1 != id2 && c1 != c2);
            assert_eq!(sm.confirm(id1, c1, 0), Err(NFS4ERR_STALE_CLIENTID));
            assert_eq!(sm.confirm(id2, c1, 0), Err(NFS4ERR_STALE_CLIENTID));
            sm.confirm(id2, c2, 0).unwrap();
            sm.renew(id2).unwrap();
        }
    }

    /// The reply to a CONFIRM was lost: the same call is OK again and costs
    /// the client nothing. An older one is refused.
    #[test]
    fn a_repeated_confirm_is_ok_until_the_next() {
        let sm = StateManager::new();
        let (cid, c1) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
        sm.confirm(cid, c1, 0).unwrap();
        open_one(&sm, cid).unwrap();
        sm.confirm(cid, c1, 0).unwrap();
        assert!(sm.client_has_state(cid));
        let (_, c2) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
        sm.confirm(cid, c1, 0).unwrap();
        sm.confirm(cid, c2, 0).unwrap();
        assert_eq!(sm.confirm(cid, c1, 0), Err(NFS4ERR_STALE_CLIENTID));
        assert!(sm.client_has_state(cid));
        assert_eq!(sm.confirm(cid + 1, c2, 0), Err(NFS4ERR_STALE_CLIENTID));
    }

    /// Another user may take over the name of a client only while that has
    /// nothing open, and may not confirm for it.
    #[test]
    fn the_name_of_a_client_belongs_to_its_user() {
        let sm = StateManager::new();
        let name = || b"x".to_vec();
        let (cid, confirm) = sm.setclientid([1; 8], name(), 7).unwrap();
        assert_eq!(sm.confirm(cid, confirm, 8), Err(NFS4ERR_CLID_INUSE));
        sm.confirm(cid, confirm, 7).unwrap();
        assert_eq!(sm.confirm(cid, confirm, 8), Err(NFS4ERR_CLID_INUSE));
        open_one(&sm, cid).unwrap();
        for v in [1, 2] {
            let r = sm.setclientid([v; 8], name(), 8);
            assert_eq!(r, Err(NFS4ERR_CLID_INUSE));
        }
        sm.setclientid([1; 8], name(), 7).unwrap();
        // Nothing open: allowed, unless that changes before the CONFIRM.
        let sid = open_one(&sm, cid).unwrap();
        sm.close(&sid, 2).unwrap();
        let (other, confirm) = sm.setclientid([1; 8], name(), 8).unwrap();
        assert_ne!(other, cid);
        open_one(&sm, cid).unwrap();
        assert_eq!(sm.confirm(other, confirm, 8), Err(NFS4ERR_CLID_INUSE));
        assert!(sm.client_has_state(cid));
        let sid = open_one(&sm, cid).unwrap();
        sm.close(&sid, 2).unwrap();
        let (other, confirm) = sm.setclientid([1; 8], name(), 8).unwrap();
        sm.confirm(other, confirm, 8).unwrap();
        assert_eq!(sm.renew(cid), Err(NFS4ERR_EXPIRED));
        assert_eq!(sm.client_count(), 1);

        // Logs and moves do not hold the user: anybody may come back.
        let moved = StateManager::new();
        open_one(&sm, other).unwrap();
        moved.import_records(&sm.export_records());
        let (id, confirm) = moved.setclientid([1; 8], name(), 9).unwrap();
        assert_eq!(id, other);
        moved.confirm(id, confirm, 9).unwrap();
        assert!(moved.client_has_state(id));
        let r = moved.setclientid([1; 8], name(), 8);
        assert_eq!(r, Err(NFS4ERR_CLID_INUSE));
    }

    /// A registration that nobody confirms ends after a lease, and with the
    /// client whose ID it has.
    #[test]
    fn a_registration_does_not_stay_for_ever() {
        let sm = StateManager::with_lease(Duration::from_millis(50));
        sm.set_max_clients(2);
        let (a, ca) = sm.setclientid([1; 8], b"a".to_vec(), 0).unwrap();
        let b = client(&sm, [1; 8], b"b".to_vec());
        sm.setclientid([2; 8], b"b".to_vec(), 0).unwrap();
        // The second one of b does not count, and b may always come back.
        assert_eq!(sm.client_count(), 2);
        let full = sm.setclientid([1; 8], b"c".to_vec(), 0);
        assert_eq!(full, Err(NFS4ERR_DELAY));
        std::thread::sleep(Duration::from_millis(80));
        sm.renew(b).unwrap();
        sm.reap_expired();
        assert_eq!(sm.client_count(), 1);
        assert_eq!(sm.confirm(a, ca, 0), Err(NFS4ERR_STALE_CLIENTID));
        sm.setclientid([1; 8], b"c".to_vec(), 0).unwrap();

        let (same, confirm) = sm.setclientid([1; 8], b"b".to_vec(), 0).unwrap();
        assert_eq!(same, b);
        expire(&sm, b);
        sm.reap_bucket(StateManager::bucket_idx(b));
        assert_eq!(sm.renew(b), Err(NFS4ERR_EXPIRED));
        assert_eq!(sm.confirm(b, confirm, 0), Err(NFS4ERR_STALE_CLIENTID));
    }

    /// STALE tells a client to reclaim. Only an ID that this process never
    /// knew gets it, not one whose state was here and has been removed.
    #[test]
    fn stale_and_expired_ids_are_told_apart() {
        let (a, b) = (StateManager::new(), StateManager::new());
        let (x, y) = (
            client(&a, [1; 8], b"x".to_vec()),
            client(&a, [1; 8], b"y".to_vec()),
        );
        let sid = open_one(&a, x).unwrap();
        let close = |sm: &StateManager, sid: &StateId| match sm.close(sid, 2) {
            Err(NfsError::Status(status)) => status,
            r => panic!("{r:?}"),
        };
        assert_eq!(b.renew(x), Err(NFS4ERR_STALE_CLIENTID));
        assert_eq!(close(&b, &sid), NFS4ERR_STALE_STATEID);
        b.import_records(&a.export_records());
        b.renew(x).unwrap();
        expire(&b, x);
        b.reap_expired();
        for gone in [x, y + 1] {
            assert_eq!(b.renew(gone), Err(NFS4ERR_EXPIRED), "{gone:x}");
        }
        assert_eq!(close(&b, &sid), NFS4ERR_EXPIRED);

        expire(&a, x);
        a.reap_expired();
        assert_eq!(a.renew(x), Err(NFS4ERR_EXPIRED));
        assert_eq!(close(&a, &sid), NFS4ERR_EXPIRED);
        // Not issued yet.
        assert_eq!(a.renew(y + 1), Err(NFS4ERR_STALE_CLIENTID));
        for other in [[0; 12], [0xff; 12]] {
            let special = StateId { seqid: 1, other };
            assert_eq!(close(&a, &special), NFS4ERR_BAD_STATEID);
        }
    }

    /// A log may name an open after its client expired: the two were written by
    /// different threads. Logs of earlier versions give a client that started
    /// again its old ID; what it held was gone.
    #[test]
    fn a_replay_leaves_no_state_of_an_earlier_start() {
        let from = StateManager::new();
        let cid = client(&from, [1; 8], b"x".to_vec());
        open_one(&from, cid).unwrap();
        from.lock(cid, b"l".to_vec(), key(5), 2, 0, 9, None, false)
            .unwrap();
        let records = from.export_records();
        assert_eq!(records.len(), 3);

        let sm = StateManager::new();
        sm.import_records(&records[1..]);
        assert!(sm.export_records().is_empty());
        agrees_with_itself(&sm);
        sm.import_records(&records);
        sm.import_records(&records[..1]);
        assert!(sm.client_has_state(cid));
        sm.apply_record(&StateLogRecord::ClientConfirmed {
            clientid: cid,
            verifier: [2; 8],
            name: b"x".to_vec(),
        });
        assert!(!sm.client_has_state(cid));
        assert_eq!(sm.setclientid([2; 8], b"x".to_vec(), 0).unwrap().0, cid);
    }

    #[test]
    fn a_counter_wraps_past_zero() {
        for first in [0, 1, u32::MAX - 1, u32::MAX] {
            let c = Counter::new(first);
            assert!(!c.has_issued(first) && !c.has_issued(0));
            let taken: Vec<u32> = (0..4).map(|_| c.take()).collect();
            assert!(taken.iter().all(|&n| n != 0 && c.has_issued(n)));
            assert_eq!(taken.iter().collect::<HashSet<_>>().len(), 4);
            assert!(!c.has_issued(0) && !c.has_issued(taken[3].wrapping_add(1)));
            assert!(!c.has_issued(first.wrapping_sub(2)));
        }
    }

    /// The earlier start of a client still opens files while the new one
    /// confirms: nothing of it is left behind.
    #[test]
    fn a_confirm_leaves_no_open_of_the_earlier_start() {
        let sm = Arc::new(StateManager::new());
        for v in 0..200u8 {
            let old = client(&sm, [v; 8], b"x".to_vec());
            let (new, confirm) = sm.setclientid([v + 1; 8], b"x".to_vec(), 0).unwrap();
            let opens = Arc::clone(&sm);
            let (tx, started) = std::sync::mpsc::channel();
            let thread = std::thread::spawn(move || {
                let start = Instant::now();
                for i in 0u64.. {
                    assert!(start.elapsed() < Duration::from_secs(20), "still open");
                    let owner = i.to_be_bytes().to_vec();
                    if let Err(e) = opens.open(1, old, owner, key(i), 1, 0, false) {
                        return e;
                    }
                    let _ = tx.send(());
                }
                unreachable!()
            });
            started.recv().unwrap();
            sm.confirm(new, confirm, 0).unwrap();
            assert_eq!(thread.join().unwrap(), NfsError::Status(NFS4ERR_EXPIRED));
            assert!(!sm.client_has_state(old));
            agrees_with_itself(&sm);
        }
    }

    /// No state without a confirmed client, no name without a record, and
    /// both directions of the index agree.
    fn agrees_with_itself(sm: &StateManager) {
        let names = sm.names.lock().unwrap();
        let mut clients = 0;
        for (idx, bucket) in sm.buckets.iter().enumerate() {
            let b = bucket.lock().unwrap();
            for (id, c) in &b.clients {
                assert_eq!(StateManager::bucket_idx(*id), idx);
                assert!(names.by_name[&c.name].clients.contains(id));
            }
            clients += b.clients.len();
            for (id, _) in b.opens.keys().chain(b.locks.keys()) {
                assert!(b.clients.contains_key(id), "state of nobody");
            }
        }
        let (mut named, mut pending) = (0, 0);
        for (name, known) in &names.by_name {
            assert!(!known.clients.is_empty() || known.pending.is_some());
            named += known.clients.len();
            if let Some(p) = &known.pending {
                pending += 1;
                assert_eq!(names.pending.get(&p.clientid), Some(name));
            }
        }
        assert_eq!((named, pending), (clients, names.pending.len()));
    }

    /// Random sequences against a plain table of the rules in the RFC.
    #[test]
    fn clients_follow_the_rfc() {
        #[derive(Clone, Debug)]
        struct Rec {
            id: u64,
            v: u8,
            name: u8,
            confirm: Option<[u8; 8]>,
            user: Option<u32>,
            files: usize,
        }
        let mut seed = 1u64;
        let mut rand = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        for _ in 0..300 {
            let mut sm = StateManager::new();
            // In the order in which SETCLIENTID finds them.
            let mut confirmed: Vec<Rec> = Vec::new();
            let mut pending: Vec<Rec> = Vec::new();
            // All pairs ever returned, and the IDs whose state was here.
            let mut returned: Vec<(u64, [u8; 8])> = vec![(1, [1; 8])];
            let mut known_here: HashSet<u64> = HashSet::new();
            for step in 0..60u64 {
                let (name, v) = (rand(3) as u8, rand(3) as u8);
                let user = rand(4).saturating_sub(2) as u32;
                let (id, confirm) = returned[rand(returned.len() as u64) as usize];
                let other = |r: &Rec| r.user.is_some_and(|u| u != user);
                match rand(12) {
                    0..=3 => {
                        let first = confirmed.iter().find(|r| r.name == name).cloned();
                        let got = sm.setclientid([v; 8], vec![name], user);
                        if first.as_ref().is_some_and(|f| other(f) && f.files > 0) {
                            assert_eq!(got, Err(NFS4ERR_CLID_INUSE));
                            continue;
                        }
                        let (id, confirm) = got.unwrap();
                        match first {
                            Some(f) if f.v == v && !other(&f) => assert_eq!(id, f.id),
                            _ => assert!(returned.iter().all(|r| r.0 != id)),
                        }
                        assert!(returned.iter().all(|r| r.1 != confirm));
                        returned.push((id, confirm));
                        known_here.insert(id);
                        pending.retain(|r| r.name != name);
                        pending.push(Rec {
                            id,
                            v,
                            name,
                            confirm: Some(confirm),
                            user: Some(user),
                            files: 0,
                        });
                    }
                    4..=6 => {
                        let got = sm.confirm(id, confirm, user);
                        let is_it = |r: &&Rec| r.id == id && r.confirm == Some(confirm);
                        let Some(p) = pending.iter().find(is_it).cloned() else {
                            let want = match confirmed.iter().find(is_it) {
                                None => Err(NFS4ERR_STALE_CLIENTID),
                                Some(c) if other(c) => Err(NFS4ERR_CLID_INUSE),
                                Some(_) => Ok(()),
                            };
                            assert_eq!(got, want);
                            continue;
                        };
                        if other(&p) {
                            assert_eq!(got, Err(NFS4ERR_CLID_INUSE));
                            continue;
                        }
                        pending.retain(|r| r.id != id);
                        if let Some(c) = confirmed.iter_mut().find(|c| c.id == id) {
                            (c.confirm, c.user) = (p.confirm, p.user);
                        } else {
                            let same = |r: &&Rec| r.name == p.name;
                            if confirmed
                                .iter()
                                .filter(same)
                                .any(|c| other(c) && c.files > 0)
                            {
                                assert_eq!(got, Err(NFS4ERR_CLID_INUSE));
                                continue;
                            }
                            confirmed.retain(|c| c.name != p.name || c.v == p.v && !other(c));
                            confirmed.insert(0, p);
                        }
                        assert_eq!(got, Ok(()));
                    }
                    7 | 8 => {
                        let owner = step.to_be_bytes().to_vec();
                        let got = if rand(2) == 0 {
                            sm.open(1, id, owner, key(step), 3, 0, false).map(drop)
                        } else {
                            sm.lock(id, owner, key(step), 2, 0, 9, None, false)
                                .map(drop)
                        };
                        match confirmed.iter_mut().find(|c| c.id == id) {
                            Some(c) => {
                                c.files += 1;
                                got.unwrap();
                            }
                            None => assert!(got.is_err()),
                        }
                    }
                    9 => {
                        // The lease of a client ends.
                        if let Some(i) = confirmed.iter().position(|c| c.id == id) {
                            expire(&sm, id);
                            sm.reap_expired();
                            confirmed.remove(i);
                            pending.retain(|p| p.id != id);
                        }
                    }
                    10 => {
                        // A move to a node that may know a client already, or
                        // a restart with a log.
                        let records = sm.export_records();
                        sm = StateManager::new();
                        pending.clear();
                        known_here.clear();
                        confirmed.iter().for_each(|c| {
                            known_here.insert(c.id);
                        });
                        for c in &mut confirmed {
                            (c.confirm, c.user) = (None, None);
                        }
                        if rand(2) == 0 {
                            let (id, confirm) = sm.setclientid([v; 8], vec![name], user).unwrap();
                            sm.confirm(id, confirm, user).unwrap();
                            returned.push((id, confirm));
                            known_here.insert(id);
                            let own = Rec {
                                id,
                                v,
                                name,
                                confirm: Some(confirm),
                                user: Some(user),
                                files: 0,
                            };
                            confirmed.insert(0, own);
                        }
                        // Records come in the order of the buckets.
                        let order: Vec<u64> = records
                            .iter()
                            .filter_map(|r| match r {
                                StateLogRecord::ClientConfirmed { clientid, .. } => Some(*clientid),
                                _ => None,
                            })
                            .collect();
                        confirmed.sort_by_key(|c| order.iter().position(|id| *id == c.id));
                        sm.import_records(&records);
                    }
                    _ => {
                        // A crash.
                        if rand(4) == 0 {
                            sm = StateManager::new();
                            (confirmed, pending) = Default::default();
                            known_here.clear();
                        }
                    }
                }
                agrees_with_itself(&sm);
                for (id, _) in &returned {
                    let c = confirmed.iter().find(|c| c.id == *id);
                    assert_eq!(sm.client_has_state(*id), c.is_some_and(|c| c.files > 0));
                    let want = match c {
                        Some(_) => Ok(()),
                        None if pending.iter().any(|p| p.id == *id) => Err(NFS4ERR_STALE_CLIENTID),
                        None if known_here.iter().any(|k| k >> 32 == id >> 32) => {
                            Err(NFS4ERR_EXPIRED)
                        }
                        None => Err(NFS4ERR_STALE_CLIENTID),
                    };
                    assert_eq!(sm.renew(*id), want, "{id:x}");
                }
            }
        }
    }

    // --- Grace period / reclaim (RFC 7530 §8.4) ---

    fn confirmed_client(sm: &StateManager, name: &[u8]) -> u64 {
        let cid = client(&sm, [9u8; 8], name.to_vec());
        cid
    }

    #[test]
    fn grace_reclaim_open_accepted() {
        let sm = StateManager::new();
        sm.enter_grace_period();
        assert!(sm.in_grace());
        let cid = confirmed_client(&sm, b"c1");
        // Reclaim during grace: granted.
        let rec = sm.open(1, cid, b"o".to_vec(), key(7), 3, 0, true).unwrap();
        assert_eq!(rec.file, key(7));
        assert!(sm.client_has_state(cid));
    }

    #[test]
    fn grace_new_open_rejected() {
        let sm = StateManager::new();
        sm.enter_grace_period();
        let cid = confirmed_client(&sm, b"c1");
        let err = sm
            .open(1, cid, b"o".to_vec(), key(7), 3, 0, false)
            .unwrap_err();
        assert_eq!(err, NfsError::Status(NFS4ERR_GRACE));
    }

    #[test]
    fn no_grace_reclaim_open_rejected() {
        let sm = StateManager::new();
        assert!(!sm.in_grace());
        let cid = confirmed_client(&sm, b"c1");
        let err = sm
            .open(1, cid, b"o".to_vec(), key(7), 3, 0, true)
            .unwrap_err();
        assert_eq!(err, NfsError::Status(NFS4ERR_NO_GRACE));
    }

    #[test]
    fn grace_expiry_resumes_normal_opens() {
        let sm = StateManager::new();
        sm.enter_grace_period_for(Duration::from_millis(50));
        let cid = confirmed_client(&sm, b"c1");
        assert!(sm.open(1, cid, b"o".to_vec(), key(7), 3, 0, false).is_err());
        std::thread::sleep(Duration::from_millis(80));
        assert!(!sm.in_grace());
        // Grace over: normal open works, reclaim is rejected.
        sm.open(1, cid, b"o".to_vec(), key(7), 3, 0, false).unwrap();
        let err = sm
            .open(1, cid, b"o2".to_vec(), key(8), 3, 0, true)
            .unwrap_err();
        assert_eq!(err, NfsError::Status(NFS4ERR_NO_GRACE));
    }

    #[test]
    fn grace_reclaim_skips_share_conflicts() {
        // Post-restart there is nothing to conflict with: two clients
        // reclaiming mutually conflicting opens both succeed.
        let sm = StateManager::new();
        sm.enter_grace_period();
        let cid1 = confirmed_client(&sm, b"c1");
        let cid2 = confirmed_client(&sm, b"c2");
        sm.open(1, cid1, b"o1".to_vec(), key(7), 2, 2, true)
            .unwrap();
        sm.open(1, cid2, b"o2".to_vec(), key(7), 2, 2, true)
            .unwrap();
    }

    #[test]
    fn grace_lock_reclaim_rules() {
        let sm = StateManager::new();
        sm.enter_grace_period();
        let cid = confirmed_client(&sm, b"c1");
        // Reclaim lock during grace: granted without open_stateid validation
        // (pre-restart stateids are unresolvable).
        sm.lock(cid, b"l".to_vec(), key(7), 2, 0, 100, None, true)
            .unwrap();
        // New lock during grace: rejected.
        let err = sm
            .lock(cid, b"l2".to_vec(), key(7), 2, 200, 100, None, false)
            .unwrap_err();
        assert_eq!(err, NfsError::Status(NFS4ERR_GRACE));
        sm.exit_grace_period();
        // Reclaim after grace: rejected.
        let err = sm
            .lock(cid, b"l3".to_vec(), key(7), 2, 300, 100, None, true)
            .unwrap_err();
        assert_eq!(err, NfsError::Status(NFS4ERR_NO_GRACE));
    }

    #[test]
    fn admission_control_caps_new_clients() {
        use crate::nfs4::NFS4ERR_DELAY;
        use std::time::Duration;
        let sm = StateManager::with_lease(Duration::from_millis(50));
        sm.set_max_clients(2);
        assert!(!sm.at_client_cap());
        // Two fresh registrations succeed.
        let cid1 = client(&sm, [1u8; 8], b"c1".to_vec());
        let _cid2 = client(&sm, [2u8; 8], b"c2".to_vec());
        assert!(sm.at_client_cap());
        assert_eq!(sm.client_count(), 2);
        // Third fresh client gets DELAY.
        let err = sm.setclientid([3u8; 8], b"c3".to_vec(), 0).unwrap_err();
        assert_eq!(err, NFS4ERR_DELAY);
        // Re-establishment of a known client is still allowed at the cap.
        let cid1b = client(&sm, [9u8; 8], b"c1".to_vec());
        assert_ne!(cid1b, cid1);
        assert_eq!(sm.client_count(), 2);
        // After leases expire, a new client fits again.
        std::thread::sleep(Duration::from_millis(100));
        let cid3 = client(&sm, [3u8; 8], b"c3".to_vec());
        assert_ne!(cid3, cid1);
    }

    #[test]
    fn admission_control_unlimited_by_default() {
        let sm = StateManager::new();
        assert_eq!(sm.max_clients(), 0);
        assert!(!sm.at_client_cap());
        for i in 0..100 {
            sm.setclientid([i as u8; 8], format!("c{i}").into_bytes(), 0)
                .unwrap();
        }
        assert_eq!(sm.client_count(), 100);
    }

    /// Plan 5b: state exported by one server and imported by another
    /// keeps its clientids and stateids; a client already registered
    /// under the same name keeps its own registration.
    #[test]
    fn exported_state_moves_to_another_server() {
        let a = StateManager::with_server_id(11);
        let cid = client(&a, [1; 8], b"c1".to_vec());
        let o = a.open(0, cid, b"o".to_vec(), key(42), 3, 0, false).unwrap();
        let recs = a.export_records();
        assert_eq!(recs.len(), 2);

        let b = StateManager::with_server_id(22);
        let own = client(&b, [2; 8], b"c1".to_vec());
        assert_eq!(b.import_records(&recs), 2);
        assert!(b.renew(cid).is_ok(), "imported client known");
        assert!(b.renew(own).is_ok(), "own client kept");
        assert_eq!(b.find_open(&o.stateid).map(|r| r.file), Some(key(42)));
        b.close(&o.stateid, 1).unwrap();
        // Removing the imported client leaves the other's name alone.
        b.apply_record(&StateLogRecord::ClientExpired { clientid: cid });
        let again = client(&b, [2; 8], b"c1".to_vec());
        assert_eq!(again, own);
    }

    /// Inode numbers repeat between volumes: opens and locks conflict only
    /// within one.
    #[test]
    fn volumes_do_not_conflict() {
        let sm = StateManager::new();
        let client = |n: u8| {
            let id = client(&sm, [n; 8], vec![n]);
            id
        };
        let (c1, c2) = (client(1), client(2));
        let (x, y) = (
            key(7),
            FileKey {
                volume: [8; 16],
                ino: 7,
            },
        );
        // c1 has X/7 open and denies everybody else everything.
        sm.open(1, c1, b"o".to_vec(), x, 3, 3, false).unwrap();
        assert!(sm.open(1, c2, b"o".to_vec(), x, 1, 0, false).is_err());
        sm.open(1, c2, b"o".to_vec(), y, 3, 3, false).unwrap();
        sm.lock(c1, b"l".to_vec(), x, WRITE_LT, 0, 100, None, false)
            .unwrap();
        let denied = sm.lock(c2, b"l".to_vec(), x, WRITE_LT, 0, 100, None, false);
        assert!(matches!(denied, Err(NfsError::LockDenied(_))));
        sm.lock(c2, b"l".to_vec(), y, WRITE_LT, 0, 100, None, false)
            .unwrap();
    }

    /// The WAL, the tail stream and the state a move hands over hold these
    /// bytes, written down before records had a [`FileKey`].
    #[test]
    fn record_bytes_do_not_name_the_volume() {
        let sid = StateId {
            seqid: 0x01020304,
            other: *b"abcdefghijkl",
        };
        let volume = [9; 16];
        let open = StateLogRecord::Open {
            clientid: 0x1122334455667788,
            owner: b"own".to_vec(),
            file: key(0x99aabbccddeeff00),
            share_access: 3,
            share_deny: 2,
            stateid: sid.clone(),
            seqid: 5,
        };
        let lock = StateLogRecord::Lock {
            clientid: 0x1122334455667788,
            owner: b"own".to_vec(),
            file: key(0x99aabbccddeeff00),
            offset: 16,
            length: u64::MAX,
            locktype: 2,
            stateid: sid,
            seqid: 5,
        };
        let open_bytes: &[u8] = b"\x03\x11\x22\x33\x44\x55\x66\x77\x88\
            \0\0\0\x03own\x99\xaa\xbb\xcc\xdd\xee\xff\0\
            \0\0\0\x03\0\0\0\x02\x01\x02\x03\x04abcdefghijkl\0\0\0\x05";
        let lock_bytes: &[u8] = b"\x06\x11\x22\x33\x44\x55\x66\x77\x88\
            \0\0\0\x03own\x99\xaa\xbb\xcc\xdd\xee\xff\0\
            \0\0\0\0\0\0\0\x10\xff\xff\xff\xff\xff\xff\xff\xff\0\0\0\x02\
            \x01\x02\x03\x04abcdefghijkl\0\0\0\x05";
        for (rec, bytes) in [(open, open_bytes), (lock, lock_bytes)] {
            assert_eq!(rec.encode(), bytes);
            // Decoding adds the volume the reader names.
            let (back, used) = StateLogRecord::decode(bytes, volume).unwrap();
            assert_eq!(used, bytes.len());
            assert_eq!(format!("{back:?}"), format!("{rec:?}"));
        }
    }
}
