//! Who may serve a volume: one lease per process, for all its volumes
//! (design "Ownership and fencing" and "Crash handling").
//!
//! Fencing (a replaced owner's next commit fails) needs no clocks. What
//! it does not cover is reads: a replaced owner could keep answering
//! from memory. So:
//!
//! - Every process has a random **session** and an object of its own,
//!   `cluster/session/<node>/<session>`. The manifests it writes name the
//!   session, so a volume belongs to a process and not to a node ID.
//! - Once per interval it **beats**: it replaces exactly the version of the
//!   object that it wrote before (`If-Match`) by one with the next sequence
//!   number. A beat that was stored confirms all volumes of the process, as of
//!   the time before the beat was sent. That is one request, however many
//!   volumes there are.
//! - An owner serves only within `T` (`stale_after`) of such a time.
//! - Whoever wants a volume of a silent session has to **break** it first:
//!   watch its object stand still for `W` = `T + margin`, and then replace the
//!   very version it watched by one that says `broken`. Of a beat and a break
//!   at most one succeeds.
//! - A process that stops cleanly writes `stopped` after it stopped serving.
//! - `broken` and `stopped` are final. Whoever reads one of them, or finds no
//!   object, takes the volume at once: one wait is enough for all.
//!
//! Only clock *rates* matter (the margin absorbs drift), never
//! synchronized time. The owner looks at the wall clock as well, but only to
//! stop serving earlier: the monotonic one can stand still while a machine
//! sleeps.
//!
//! # Why no two owners serve
//!
//! 1. Every version of a session object has a content of its own, so its ETag
//!    never comes back. The owner replaces only its own live version, and a
//!    breaker only a live one.
//! 2. An owner serves only until `t0 + T`, where it took `t0` before it sent a
//!    beat that was stored.
//! 3. A break succeeds only if the version it replaces is the current one, and
//!    the breaker saw that at least `W` ago, on its own clock.
//! 4. A process writes a takeover manifest only after it read that the session
//!    of the manifest below it has ended. The exception is a planned move: the
//!    owner stopped serving before it wrote the manifest that names its
//!    successor.
//!
//! Let B be the last beat of owner P that was stored, and let the break succeed
//! at the time b. Broken follows B directly, so the breaker first saw B at b - W
//! or before, and P sent it before that. P serves until `T` after it sent it,
//! which is over before b. Any later beat of P is refused. By 4. every takeover
//! of P's volumes comes after b. The same holds for each owner before P, so
//! nobody has to look at them, nor wait for a taker that died before it served
//! more than once: for its own session.
//!
//! Until P has learned that it was replaced it can still commit. The taker then
//! loses the race for that generation and looks again. Afterwards P is fenced.
//!
//! # Lost answers
//!
//! A beat without an answer may have been stored, or may still be under way.
//! The next beat finds out. If it is stored, the one before was not and never
//! will be, since its `If-Match` names a version that is gone. If it is
//! refused, the process reads the object. If that is a beat of its own, it
//! counts as of the time *that* beat began, never as of the read. If it is
//! anything else, the session is over ([`NodeLease::is_replaced`]), and the
//! process gives up all its volumes.
//!
//! # One process per node ID
//!
//! `cluster/nodes/<node>` names the session that has the node ID now: the
//! **claim**. A process writes it once, when it starts, after the session that
//! was named there has ended: it stopped, or the new process broke it. If that
//! session keeps beating, the ID is in use and the start fails. Of two that
//! start at once, `If-Match` on the claim picks one. Nothing about the
//! ownership of a volume depends on the claim.
//!
//! # A missing object
//!
//! A process creates its object before anything names its session, and the
//! controller deletes only what has ended. So a missing object means that the
//! session is over. Deleting the object of a *running* process by hand lets that
//! one answer reads for up to `T` beside the next owner of its volumes.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_core::store::StoreError;

use crate::bucket::{CreateError, ETag, Fetched, ReplaceError};
use crate::keys::{ClusterKeys, VolumeKeys};
use crate::local_log::{LastBeat, LogId, Place};
use crate::manifest::{Manifest, ManifestLog, MarkFate};
use crate::volume::{
    once_a_minute, open_volume_read_only, open_volume_with, wrong_format, ObjectVolume, Stamp,
};
use crate::Bucket;

const SESSION_MAGIC: &str = "cowses1";
const CLAIM_MAGIC: &str = "conode1";

/// How often [`NodeLease::stop`] tries to write its last beat.
const STOP_TRIES: usize = 3;

/// How many beats without an answer a process remembers.
const MAX_UNRESOLVED: usize = 16;

/// Timing of beats and takeovers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LivenessPolicy {
    /// Time between two beats.
    pub interval: Duration,
    /// `T`: an owner serves only this long after its last confirmation.
    pub stale_after: Duration,
    /// Added to `T` by a breaker: clock-rate drift and request latency.
    pub margin: Duration,
}

impl Default for LivenessPolicy {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(2),
            stale_after: Duration::from_secs(10),
            margin: Duration::from_secs(5),
        }
    }
}

impl LivenessPolicy {
    /// `W`: how long a session object must stand still before it is broken.
    pub fn takeover_wait(&self) -> Duration {
        self.stale_after + self.margin
    }

    /// The most a beat may take. One that fails then leaves time for more
    /// before `T` is over.
    fn call_limit(&self) -> Duration {
        self.stale_after / 5
    }

    /// Limits of the store handle for [`NodeLease::start`]. The client does
    /// not repeat requests: a beat that failed is followed by a new one.
    #[cfg(feature = "s3")]
    pub fn limits(&self) -> crate::Limits {
        crate::Limits {
            connect_timeout: self.stale_after / 10,
            attempt_timeout: self.call_limit(),
            retry_timeout: Duration::ZERO,
            max_retries: 0,
            call_timeout: Some(self.call_limit()),
            read_timeout: self.call_limit(),
        }
    }
}

fn malformed(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("malformed {what}"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SessionState {
    Live,
    /// It ended cleanly, after it stopped serving.
    Stopped,
    /// Somebody else ended it, after it was silent for `W`.
    Broken,
}

impl SessionState {
    /// Has the session ended? Then the object never changes again.
    pub fn is_final(self) -> bool {
        self != SessionState::Live
    }
}

/// The content of `cluster/session/<node>/<session>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SessionObject {
    pub node: String,
    /// Random per process, never 0.
    pub session: u64,
    /// Counts the versions its process wrote.
    pub seq: u64,
    pub state: SessionState,
    /// The volumes it holds: for the controller, which places volumes, and for
    /// nobody else.
    pub volumes: Vec<String>,
    /// Who broke it: a node and its session.
    pub by: Option<(String, u64)>,
    // What follows is about the local log of the node. No build writes `run`,
    // `beat` and `lock` yet (3.36b).
    /// Random per process, never 0.
    pub run: Option<u64>,
    /// Random per beat.
    pub beat: Option<u64>,
    /// The lock that the process holds.
    pub lock: Option<LockFile>,
    /// How far the log of the node was synced.
    pub synced: Option<LastBeat>,
    /// `stopped` does not say that everything is in the bucket. Never taken back
    /// within a session.
    pub unclean: bool,
    /// Words that this build does not know, as they were. Kept by whoever breaks
    /// the session.
    pub more: Vec<String>,
}

/// The lock file of a log directory, on a machine that was started as `boot`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LockFile {
    pub boot: String,
    pub dev: u64,
    pub ino: u64,
}

impl SessionObject {
    /// One that holds no volume and says nothing of a log.
    pub fn new(node: &str, session: u64, seq: u64, state: SessionState) -> Self {
        Self {
            node: node.to_string(),
            session,
            seq,
            state,
            volumes: Vec::new(),
            by: None,
            run: None,
            beat: None,
            lock: None,
            synced: None,
            unclean: false,
            more: Vec::new(),
        }
    }

    /// Everything that this session has confirmed is in the bucket. The only
    /// place where this is decided. Builds that do not write `run` say `stopped`
    /// without promising anything.
    pub fn ended_clean(&self) -> bool {
        self.state == SessionState::Stopped && self.run.is_some() && !self.unclean
    }

    /// What the next session of the node has to know of the log: `synced` as it
    /// was read. None if there is none, or if this session ended clean and the
    /// directory that is used now does not have that log. `has` is asked only
    /// in the second case.
    pub fn carried(
        &self,
        has: impl FnOnce(&LogId) -> io::Result<bool>,
    ) -> io::Result<Option<LastBeat>> {
        match &self.synced {
            Some(last) if self.ended_clean() && !has(&last.log)? => Ok(None),
            last => Ok(*last),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let state = match self.state {
            SessionState::Live => "live",
            SessionState::Stopped => "stopped",
            SessionState::Broken => "broken",
        };
        let (node, session, seq) = (&self.node, self.session, self.seq);
        let vols = self.volumes.join(",");
        let mut s = format!("{SESSION_MAGIC} {node} {session:016x} {seq} {state} vols={vols}");
        if let Some((node, session)) = &self.by {
            s.push_str(&format!(" by={node}:{session:016x}"));
        }
        if let Some(run) = self.run {
            s.push_str(&format!(" run={run:016x}"));
        }
        if let Some(beat) = self.beat {
            s.push_str(&format!(" beat={beat:016x}"));
        }
        if let Some(LockFile { boot, dev, ino }) = &self.lock {
            s.push_str(&format!(" lock={boot}:{dev}:{ino}"));
        }
        if let Some(LastBeat { log, synced, crc }) = &self.synced {
            let (log, Place { segno, pos }) = (u128::from_be_bytes(*log), synced);
            s.push_str(&format!(" synced={log:032x}:{segno}:{pos}:{crc:08x}"));
        }
        if self.unclean {
            s.push_str(" unclean");
        }
        for word in &self.more {
            s.push_str(&format!(" {word}"));
        }
        s.push('\n');
        s.into_bytes()
    }

    /// Words that this version does not know are in `more`. A state it does not
    /// know is an error: nobody can tell then whether the session has ended. A
    /// word about the log that cannot be read is no reason for that, and counts
    /// as absent: then there is less proof, and never more.
    pub fn decode(raw: &[u8]) -> io::Result<Self> {
        let bad = || malformed("session object");
        let text = std::str::from_utf8(raw).map_err(|_| bad())?;
        let f: Vec<&str> = text.split_whitespace().collect();
        let [SESSION_MAGIC, node, session, seq, state, more @ ..] = f.as_slice() else {
            return Err(bad());
        };
        let id = |s: &str| u64::from_str_radix(s, 16).map_err(|_| bad());
        let mut o = Self::new(node, id(session)?, 0, SessionState::Live);
        for field in more {
            let known = match field.split_once('=') {
                Some(("vols", list)) => {
                    let list = list.split(',').filter(|s| !s.is_empty());
                    o.volumes = list.map(str::to_string).collect();
                    true
                }
                Some(("by", who)) => {
                    let (node, session) = who.split_once(':').ok_or_else(bad)?;
                    o.by = Some((node.to_string(), id(session)?));
                    true
                }
                Some(("run", n)) => {
                    o.run = hex(n, 16).filter(|n| *n != 0);
                    o.run.is_some()
                }
                Some(("beat", n)) => {
                    o.beat = hex(n, 16);
                    o.beat.is_some()
                }
                Some(("lock", text)) => {
                    o.lock = LockFile::parse(text);
                    o.lock.is_some()
                }
                Some(("synced", text)) => {
                    o.synced = parse_synced(text);
                    o.synced.is_some()
                }
                None if *field == "unclean" => {
                    o.unclean = true;
                    true
                }
                _ => {
                    o.more.push(field.to_string());
                    true
                }
            };
            static NOTED: Mutex<Option<Instant>> = Mutex::new(None);
            if !known && once_a_minute(&mut NOTED.lock().unwrap()) {
                eprintln!("session {session} of node {node}: cannot read {field:?}, ignored");
            }
        }
        o.seq = seq.parse().map_err(|_| bad())?;
        o.state = match *state {
            "live" => SessionState::Live,
            "stopped" => SessionState::Stopped,
            "broken" => SessionState::Broken,
            _ => return Err(bad()),
        };
        Ok(o)
    }
}

/// A number of exactly `len` hex digits.
fn hex(s: &str, len: usize) -> Option<u64> {
    let right = s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit());
    right.then(|| u64::from_str_radix(s, 16).ok())?
}

fn decimal<T: std::str::FromStr>(s: &str) -> Option<T> {
    let right = s.bytes().all(|b| b.is_ascii_digit());
    right.then(|| s.parse().ok())?
}

impl LockFile {
    fn parse(text: &str) -> Option<LockFile> {
        let [boot, dev, ino] = text.split(':').collect::<Vec<_>>().try_into().ok()?;
        let right = |b: u8| b.is_ascii_alphanumeric() || b == b'-';
        let valid = (1..=64).contains(&boot.len()) && boot.bytes().all(right);
        valid.then_some(LockFile {
            boot: boot.to_string(),
            dev: decimal(dev)?,
            ino: decimal(ino)?,
        })
    }
}

fn parse_synced(text: &str) -> Option<LastBeat> {
    let [log, segno, pos, crc] = text.split(':').collect::<Vec<_>>().try_into().ok()?;
    let (high, low) = log.split_at_checked(16)?;
    let log = u128::from(hex(high, 16)?) << 64 | u128::from(hex(low, 16)?);
    (log != 0).then_some(LastBeat {
        log: log.to_be_bytes(),
        synced: Place {
            segno: decimal(segno)?,
            pos: decimal(pos)?,
        },
        crc: hex(crc, 8)? as u32,
    })
}

/// The content of `cluster/nodes/<node>`: the session that has the node ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claim {
    pub node: String,
    pub session: u64,
}

impl Claim {
    pub fn encode(&self) -> Vec<u8> {
        format!("{CLAIM_MAGIC} {} {:016x}\n", self.node, self.session).into_bytes()
    }

    /// Further fields are skipped.
    pub fn decode(raw: &[u8]) -> io::Result<Self> {
        let bad = || malformed("claim of a node id");
        let text = std::str::from_utf8(raw).map_err(|_| bad())?;
        let f: Vec<&str> = text.split_whitespace().collect();
        let [CLAIM_MAGIC, node, session, ..] = f.as_slice() else {
            return Err(bad());
        };
        Ok(Self {
            node: node.to_string(),
            session: u64::from_str_radix(session, 16).map_err(|_| bad())?,
        })
    }
}

/// An object as it is now, with its version.
fn read(bucket: &dyn Bucket, key: &str) -> io::Result<Option<(Vec<u8>, ETag)>> {
    match bucket.get_if_changed(key, None)? {
        Fetched::Missing => Ok(None),
        Fetched::Object { data, etag } => Ok(Some((data, etag))),
        Fetched::Unchanged => Err(io::Error::other("no answer to an unconditional GET")),
    }
}

/// A session object that was read: its version, and its content unless that
/// does not decode. Such a session has not ended.
pub type FoundSession = (Option<SessionObject>, ETag);

/// The object of `session`, or `None` if there is none.
pub fn read_session(
    bucket: &dyn Bucket,
    root: &str,
    node: &str,
    session: u64,
) -> io::Result<Option<FoundSession>> {
    let found = read(bucket, &ClusterKeys::new(root)?.session(node, session)?)?;
    Ok(found.map(|(raw, version)| {
        let object = SessionObject::decode(&raw).ok();
        let of_key = |o: &SessionObject| o.node == node && o.session == session;
        (object.filter(of_key), version)
    }))
}

/// The session that has `node` now. `Err` inside: the object does not decode.
pub fn read_claim(
    bucket: &dyn Bucket,
    root: &str,
    node: &str,
) -> io::Result<Option<(io::Result<Claim>, ETag)>> {
    let found = read(bucket, &ClusterKeys::new(root)?.node(node)?)?;
    Ok(found.map(|(raw, version)| (Claim::decode(&raw), version)))
}

/// How long one version of an object has been seen.
///
/// Only time in which the object could be read counts. While the store is
/// down for everybody no process can beat, and the first read after that finds
/// what was there before: every session gets the full `W` again.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Watch {
    /// None: no read has succeeded yet.
    version: Option<ETag>,
    /// For how long `version` has been seen unchanged, up to `until`. Never
    /// more than what has passed.
    silent: Duration,
    until: Instant,
    /// `silent` began again after a time without reads. Not a second time for
    /// the same version: where reads are always slow, a dead process must be
    /// found too.
    excused: bool,
}

impl Default for Watch {
    fn default() -> Self {
        Self {
            version: None,
            silent: Duration::ZERO,
            until: Instant::now(),
            excused: false,
        }
    }
}

impl Watch {
    /// A read sent at `asked` and answered at `now` found `version`. Processes
    /// beat once per `interval`. Returns whether it is another version than
    /// the one before.
    pub fn saw(&mut self, version: ETag, asked: Instant, now: Instant, interval: Duration) -> bool {
        if self.version.as_ref() != Some(&version) {
            let changed = self.version.is_some();
            *self = Self {
                version: Some(version),
                silent: Duration::ZERO,
                until: now,
                excused: false,
            };
            return changed;
        }
        let gap = asked.saturating_duration_since(self.until);
        if gap > interval * 3 && !self.excused {
            self.silent = Duration::ZERO;
            self.excused = true;
        } else {
            self.silent += gap.min(interval * 2);
        }
        self.until = self.until.max(asked);
        false
    }

    /// Has it stood still for `W`?
    pub fn is_due(&self, policy: &LivenessPolicy) -> bool {
        self.silent >= policy.takeover_wait()
    }

    pub fn version(&self) -> Option<&ETag> {
        self.version.as_ref()
    }
}

/// What came of [`break_session`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Break {
    /// The session has ended, by this or before it.
    Ended(SessionState),
    /// There is no object: the session has ended too.
    Missing,
    /// The session has beaten since.
    Changed,
}

/// End `session` of `node`, if its object still is the version `watched`. The
/// caller has seen that one stand still for `W` ([`Watch::is_due`]), or is an
/// operator who takes the risk. `by` is the node and session that ask for it.
/// After an error the session may have ended or not.
pub fn break_session(
    bucket: &dyn Bucket,
    root: &str,
    node: &str,
    session: u64,
    (object, watched): (Option<&SessionObject>, &ETag),
    by: (&str, u64),
) -> io::Result<Break> {
    let key = ClusterKeys::new(root)?.session(node, session)?;
    let mut broken = SessionObject::new(node, session, 0, SessionState::Broken);
    broken.by = Some((by.0.to_string(), by.1));
    if let Some(o) = object {
        // No beat, so without `beat`.
        broken.run = o.run;
        broken.lock = o.lock.clone();
        broken.synced = o.synced;
        broken.unclean = o.unclean;
        broken.more = o.more.clone();
    }
    let failed = match bucket.put_if_match(&key, broken.encode(), watched) {
        Ok(_) => return Ok(Break::Ended(SessionState::Broken)),
        Err(ReplaceError::Stale) => None,
        Err(ReplaceError::Io(e)) => Some(e),
    };
    // It may have been stored all the same.
    match read_session(bucket, root, node, session)? {
        None => Ok(Break::Missing),
        Some((Some(o), _)) if o.state.is_final() => Ok(Break::Ended(o.state)),
        Some(_) => failed.map_or(Ok(Break::Changed), Err),
    }
}

/// Until when a process may serve its volumes, shared with every
/// [`ObjectVolume`] it owns.
#[derive(Debug)]
pub(crate) struct Confirmed {
    /// Before the newest beat was sent that is known to be stored.
    at: Mutex<Option<Stamp>>,
    /// The session is over. Never taken back.
    over: AtomicBool,
    stale_after: Duration,
}

impl Confirmed {
    pub(crate) fn new(stale_after: Duration) -> Arc<Self> {
        Arc::new(Self {
            at: Mutex::new(None),
            over: AtomicBool::new(false),
            stale_after,
        })
    }

    /// A beat that began at `t0` was stored.
    pub(crate) fn confirm(&self, t0: Stamp) {
        let mut at = self.at.lock().unwrap();
        if at.is_none_or(|prev| prev.is_before(&t0)) {
            *at = Some(t0);
        }
    }

    fn end(&self) {
        self.over.store(true, Ordering::SeqCst);
    }

    pub(crate) fn at(&self) -> Option<Stamp> {
        *self.at.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// May the process serve now?
    pub(crate) fn holds(&self) -> bool {
        let over = self.over.load(Ordering::SeqCst);
        holds_at(self.at(), over, &Stamp::now(), self.stale_after)
    }
}

/// May a process serve at `now` that was confirmed as of `at`?
fn holds_at(at: Option<Stamp>, over: bool, now: &Stamp, stale_after: Duration) -> bool {
    !over && at.is_some_and(|t| t.is_within_at(now, stale_after))
}

/// What a process knows about its own session object. Sends no requests, so
/// that the model test can drive it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Beats {
    /// The newest version we know to be ours. The next beat replaces it.
    last: Option<ETag>,
    /// The sequence number of the newest beat that was sent.
    seq: u64,
    /// The number of the newest beat that is known to be stored.
    stored: u64,
    /// The beats without a good answer: their number, and when they began.
    unresolved: Vec<(u64, Stamp)>,
}

/// What a process found in its own object after a beat was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Found {
    /// An earlier beat was stored, and its answer was lost. It confirms as of
    /// this time.
    Beat(Stamp),
    /// The last one we know of. It confirms nothing new.
    Same,
    /// An earlier one, too old to know when it began.
    Forgotten,
    /// Our last beat, which says `stopped`.
    Stopped,
    /// Broken, deleted, or not ours.
    Over,
}

impl Beats {
    /// A beat begins at `t0`. Returns its sequence number.
    fn begin(&mut self, t0: Stamp) -> u64 {
        self.seq += 1;
        if self.unresolved.len() >= MAX_UNRESOLVED {
            self.unresolved.remove(0);
        }
        self.unresolved.push((self.seq, t0));
        self.seq
    }

    /// The beat that began last was stored as `version`. Returns as of when it
    /// confirms. No earlier one can be stored any more.
    fn stored(&mut self, version: ETag) -> Option<Stamp> {
        self.last = Some(version);
        self.stored = self.seq;
        std::mem::take(&mut self.unresolved).pop().map(|(_, t0)| t0)
    }

    /// The object as it was read back.
    fn found(&mut self, found: Option<FoundSession>) -> Found {
        let Some((Some(object), version)) = found else {
            return Found::Over;
        };
        match object.state {
            SessionState::Broken => Found::Over,
            SessionState::Stopped => Found::Stopped,
            SessionState::Live => {
                self.last = Some(version);
                let t0 = self.unresolved.iter().find(|(seq, _)| *seq == object.seq);
                let found = match t0 {
                    Some((_, t0)) => Found::Beat(*t0),
                    None if object.seq == self.stored => Found::Same,
                    None => Found::Forgotten,
                };
                self.stored = object.seq;
                self.unresolved.retain(|(seq, _)| *seq > object.seq);
                found
            }
        }
    }
}

/// This process's session and its beats. Dropping the last handle stops the
/// background thread (without a last beat: that is [`NodeLease::stop`]).
pub struct NodeLease {
    /// For beats, and for what a taker reads of other sessions: its time
    /// limits are short ([`LivenessPolicy::limits`]).
    bucket: Arc<dyn Bucket>,
    root: String,
    key: String,
    node: String,
    session: u64,
    policy: LivenessPolicy,
    /// What the last session of this node said of its log. Every beat repeats
    /// it: this build does not use the log, and the next one that does has to
    /// know how far it was.
    repeat: Option<LastBeat>,
    beats: Mutex<Beats>,
    confirmed: Arc<Confirmed>,
    /// Somebody else ended the session, for good.
    replaced: AtomicBool,
    volumes: Mutex<Vec<Weak<ObjectVolume>>>,
    stopped: AtomicBool,
    round: Mutex<()>,
    /// When a failed beat was last reported.
    noted: Mutex<Option<Instant>>,
}

impl NodeLease {
    /// Begin a session, take the node ID, and start beating.
    ///
    /// Waits for `T + margin` if the node's last process did not stop
    /// cleanly. Fails if another process runs under this node ID.
    ///
    /// `bucket` should be a handle of its own with the limits of
    /// [`LivenessPolicy::limits`]. Trouble with the store is suffered until
    /// `T` has passed: fetching the first keys of a role can take longer than
    /// one call may.
    pub fn start(
        bucket: Arc<dyn Bucket>,
        root: &str,
        node: &str,
        policy: LivenessPolicy,
    ) -> io::Result<Arc<Self>> {
        let keys = ClusterKeys::new(root)?;
        let lease = loop {
            let mut session = [0u8; 8];
            {
                use std::io::Read;
                std::fs::File::open("/dev/urandom")?.read_exact(&mut session)?;
            }
            // 0 stands for tools.
            let session = u64::from_le_bytes(session).max(1);
            let mut lease = Self {
                bucket: Arc::clone(&bucket),
                root: root.to_string(),
                key: keys.session(node, session)?,
                node: node.to_string(),
                session,
                policy: policy.clone(),
                repeat: None,
                beats: Mutex::default(),
                confirmed: Confirmed::new(policy.stale_after),
                replaced: AtomicBool::new(false),
                volumes: Mutex::new(Vec::new()),
                stopped: AtomicBool::new(false),
                round: Mutex::new(()),
                noted: Mutex::new(None),
            };
            let (old, repeat) = lease.wait_for_node_id()?;
            // Before the first beat, and the claim comes after that. So the
            // session that the claim names always says it.
            lease.repeat = repeat;
            match lease.begin(old) {
                Ok(true) => break Arc::new(lease),
                // Somebody else was faster. With a new session, because nobody
                // beats for this one while we watch the other.
                Ok(false) => drop(lease.stop()),
                Err(e) => {
                    let _ = lease.stop();
                    return Err(e);
                }
            }
        };
        let weak = Arc::downgrade(&lease);
        let interval = lease.policy.interval;
        std::thread::spawn(move || loop {
            std::thread::sleep(interval);
            let Some(me) = weak.upgrade() else { break };
            if me.stopped.load(Ordering::SeqCst) {
                break;
            }
            me.round();
        });
        Ok(lease)
    }

    pub fn node(&self) -> &str {
        &self.node
    }

    /// This process, as its session object and its manifests name it.
    pub fn session(&self) -> u64 {
        self.session
    }

    /// Did somebody else end this session? The process then holds no volume
    /// any more, and has to exit.
    pub fn is_replaced(&self) -> bool {
        self.replaced.load(Ordering::SeqCst)
    }

    pub fn policy(&self) -> &LivenessPolicy {
        &self.policy
    }

    /// Has [`NodeLease::stop`] been called?
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    /// Wait until the session that has the node ID has ended, and break it if
    /// it is silent. Returns the version of the claim that we may replace, and
    /// what that session said of the log.
    fn wait_for_node_id(&self) -> io::Result<(Option<ETag>, Option<LastBeat>)> {
        /// Who has the node ID.
        enum Holder {
            /// Nobody: this is the claim we may replace.
            Gone(Option<ETag>, Option<LastBeat>),
            /// What we watch is the object of `session`, or the claim itself if
            /// that does not decode.
            Live {
                claim: ETag,
                session: Option<u64>,
                seen: ETag,
                object: Option<SessionObject>,
            },
        }
        let bucket = self.bucket.as_ref();
        let look = || {
            let Some((decoded, claim)) = read_claim(bucket, &self.root, &self.node)? else {
                return Ok(Holder::Gone(None, None));
            };
            let Ok(decoded) = decoded else {
                let (seen, session) = (claim.clone(), None);
                return Ok(Holder::Live {
                    claim,
                    session,
                    seen,
                    object: None,
                });
            };
            let session = Some(decoded.session);
            Ok(
                match read_session(bucket, &self.root, &self.node, decoded.session)? {
                    None => Holder::Gone(Some(claim), None),
                    // This build has no directory that could have the log.
                    Some((Some(o), _)) if o.state.is_final() => {
                        Holder::Gone(Some(claim), o.carried(|_| Ok(false))?)
                    }
                    Some((object, seen)) => Holder::Live {
                        claim,
                        session,
                        seen,
                        object,
                    },
                },
            )
        };
        // The session, and how often it has beaten since we watch it.
        let mut watched: Option<(Option<u64>, Watch, usize)> = None;
        let mut trouble = Trouble::new(self);
        loop {
            let asked = Instant::now();
            let (claim, session, seen, object) = match look() {
                Ok(Holder::Gone(claim, last)) => return Ok((claim, last)),
                Ok(Holder::Live {
                    claim,
                    session,
                    seen,
                    object,
                }) => (claim, session, seen, object),
                Err(e) => {
                    trouble.suffer(e)?;
                    continue;
                }
            };
            trouble.over();
            if watched.as_ref().is_none_or(|(s, ..)| *s != session) {
                eprintln!(
                    "node {}: an earlier process did not stop cleanly, or still runs; \
                     waiting {:?} to see",
                    self.node,
                    self.policy.takeover_wait()
                );
                watched = Some((session, Watch::default(), 0));
            }
            let (_, watch, changes) = watched.as_mut().expect("set above");
            if watch.saw(seen.clone(), asked, Instant::now(), self.policy.interval) {
                // One change can be a last beat that was still under way.
                *changes += 1;
                if *changes > 1 {
                    return Err(self.in_use());
                }
            }
            if watch.is_due(&self.policy) {
                let Some(session) = session else {
                    // What is no claim has no session to break.
                    return Ok((Some(claim), None));
                };
                let (watched, by) = ((object.as_ref(), &seen), (&*self.node, self.session));
                match break_session(bucket, &self.root, &self.node, session, watched, by) {
                    Ok(Break::Changed) => {}
                    // Somebody else may have ended it, with other words. What
                    // counts is what is stored.
                    Ok(_) => continue,
                    Err(e) => trouble.suffer(e)?,
                }
            }
            self.pause();
        }
    }

    /// Create our session object, and replace the version `old` of the claim
    /// by our own. `Ok(false)`: another process has the node ID by now.
    fn begin(&self, old: Option<ETag>) -> io::Result<bool> {
        let mut trouble = Trouble::new(self);
        while let Err(e) = self.create() {
            trouble.suffer(e)?;
        }
        trouble.over();
        loop {
            match self.claim(old.as_ref()) {
                Ok(true) => break,
                Ok(false) => return Ok(false),
                Err(e) => trouble.suffer(e)?,
            }
        }
        trouble.over();
        // The claim may have taken long: confirm the session as of now.
        while let Err(e) = self.beat(SessionState::Live) {
            trouble.suffer(e)?;
        }
        Ok(true)
    }

    /// The first beat.
    fn create(&self) -> io::Result<()> {
        let mut beats = self.beats.lock().unwrap();
        let object = self.object(beats.begin(Stamp::now()), SessionState::Live);
        let version = match self.bucket.put_create_etag(&self.key, object.encode()) {
            Ok(tag) => tag,
            // An earlier try was stored, and its answer was lost.
            Err(CreateError::Exists) => {
                let found =
                    read_session(self.bucket.as_ref(), &self.root, &self.node, self.session);
                return self.accept(beats.found(found?)).map(drop);
            }
            Err(CreateError::Io(e)) => return Err(e),
        };
        let t0 = beats.stored(version);
        t0.into_iter().for_each(|t0| self.confirmed.confirm(t0));
        Ok(())
    }

    /// Replace the version `old` of the claim, or create it. `Ok(false)`: it
    /// is not what we have read any more, nor ours.
    fn claim(&self, old: Option<&ETag>) -> io::Result<bool> {
        let key = ClusterKeys::new(&self.root)?.node(&self.node)?;
        let ours = Claim {
            node: self.node.clone(),
            session: self.session,
        }
        .encode();
        let sent = match old {
            None => match self.bucket.put_create(&key, ours.clone()) {
                Ok(()) => return Ok(true),
                Err(CreateError::Exists) => None,
                Err(CreateError::Io(e)) => Some(e),
            },
            Some(tag) => match self.bucket.put_if_match(&key, ours.clone(), tag) {
                Ok(_) => return Ok(true),
                Err(ReplaceError::Stale) => None,
                Err(ReplaceError::Io(e)) => Some(e),
            },
        };
        let now = read(self.bucket.as_ref(), &key)?;
        if now.as_ref().is_some_and(|(raw, _)| *raw == ours) {
            return Ok(true);
        }
        match sent {
            None => Ok(false),
            Some(_) if now.as_ref().map(|(_, v)| v) != old => Ok(false),
            Some(e) => Err(e),
        }
    }

    fn pause(&self) {
        let (least, most) = (Duration::from_millis(10), Duration::from_secs(1));
        std::thread::sleep((self.policy.interval / 2).clamp(least, most));
    }

    fn in_use(&self) -> io::Error {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "node id {} is in use by another process; every process needs its own",
                self.node
            ),
        )
    }

    fn is_over(&self) -> io::Error {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "the session of node {} was ended by another process",
                self.node
            ),
        )
    }

    fn has_stopped(&self) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("node {} has stopped", self.node),
        )
    }

    /// Replace our last beat by the next one, or by the final one, and confirm
    /// what that shows.
    fn beat(&self, state: SessionState) -> io::Result<()> {
        if self.is_replaced() {
            return Err(self.is_over());
        }
        if state == SessionState::Live && self.is_stopped() {
            // A live beat now would take back the last one.
            return Err(self.has_stopped());
        }
        let bucket = self.bucket.as_ref();
        let mut beats = self.beats.lock().unwrap();
        let stops = |found| found == Found::Stopped && state == SessionState::Stopped;
        for _ in 0..3 {
            if beats.last.is_none() {
                // The first beat had no answer. Look whether it is there.
                let found =
                    beats.found(read_session(bucket, &self.root, &self.node, self.session)?);
                if stops(found) {
                    return Ok(());
                }
                self.accept(found)?;
            }
            let last = beats.last.clone().expect("found above");
            let object = self.object(beats.begin(Stamp::now()), state).encode();
            match bucket.put_if_match(&self.key, object, &last) {
                Ok(version) => {
                    let t0 = beats.stored(version);
                    t0.into_iter().for_each(|t0| self.confirmed.confirm(t0));
                    return Ok(());
                }
                // It may have been stored, or may still be. The next beat finds
                // out.
                Err(ReplaceError::Io(e)) => return Err(e),
                Err(ReplaceError::Stale) => {
                    let found =
                        beats.found(read_session(bucket, &self.root, &self.node, self.session)?);
                    if stops(found) {
                        return Ok(());
                    }
                    // Once more, for a confirmation as of now.
                    self.accept(found)?;
                }
            }
        }
        Err(io::Error::other("the session object kept changing"))
    }

    /// Draw the conclusion from what our object says.
    fn accept(&self, found: Found) -> io::Result<()> {
        match found {
            Found::Beat(t0) => self.confirmed.confirm(t0),
            Found::Same | Found::Forgotten => {}
            Found::Stopped | Found::Over => return Err(self.lost()),
        }
        Ok(())
    }

    /// The session is over. We cannot confirm anything again.
    fn lost(&self) -> io::Error {
        // First of all, and before anybody hears of it: no more answers.
        self.confirmed.end();
        if !self.replaced.swap(true, Ordering::SeqCst) {
            eprintln!(
                "node {}: its session {:016x} was ended by another process, or its object was \
                 deleted; giving up its volumes",
                self.node, self.session
            );
        }
        self.fence_all();
        self.is_over()
    }

    fn fence_all(&self) {
        let volumes = self.volumes.lock().unwrap();
        for v in volumes.iter().filter_map(Weak::upgrade) {
            v.mark_fenced();
        }
    }

    /// The content of beat `seq`. No two have the same.
    fn object(&self, seq: u64, state: SessionState) -> SessionObject {
        let volumes = self.volumes.lock().unwrap();
        let held = volumes
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|v| !v.is_fenced());
        SessionObject {
            volumes: held.map(|v| v.vol_id().to_string()).collect(),
            synced: self.repeat,
            // Our end says nothing about that log.
            unclean: self.repeat.is_some(),
            ..SessionObject::new(&self.node, self.session, seq, state)
        }
    }

    /// Bound `v`, whose newest manifest names this session, by this lease. No
    /// request: what confirms the session confirms `v`, since nobody takes it
    /// over before the session has ended.
    pub fn add_volume(&self, v: &Arc<ObjectVolume>) {
        v.set_lease(Arc::clone(&self.confirmed));
        self.volumes.lock().unwrap().push(Arc::downgrade(v));
        if self.is_replaced() {
            v.mark_fenced();
        }
    }

    /// One beat (the background thread sends one per interval).
    pub fn round(&self) {
        let _one = self.round.lock().unwrap();
        if self.is_stopped() || self.is_replaced() {
            return;
        }
        self.volumes
            .lock()
            .unwrap()
            .retain(|w| w.strong_count() > 0);
        if let Err(e) = self.beat(SessionState::Live) {
            if !self.is_replaced() && once_a_minute(&mut self.noted.lock().unwrap()) {
                eprintln!(
                    "node {}: cannot write its session object, and stops serving if that goes \
                     on: {e}",
                    self.node
                );
            }
        }
    }

    /// Clean stop: no more rounds, then a final `stopped`, so that takers need
    /// not wait. Call only after the process stopped serving and committed its
    /// volumes. They are not served any more from here on.
    pub fn stop(&self) -> io::Result<()> {
        let _one = self.round.lock().unwrap();
        self.stopped.store(true, Ordering::SeqCst);
        // `stopped` must not be true before this is.
        self.confirmed.end();
        let mut failed = Ok(());
        for _ in 0..STOP_TRIES {
            failed = self.beat(SessionState::Stopped);
            if failed.is_ok() || self.is_replaced() {
                return Ok(());
            }
        }
        failed
    }
}

/// Trouble with the store while a node starts. It ends the start only if it
/// lasts for `T`, or will not pass.
struct Trouble<'a> {
    lease: &'a NodeLease,
    since: Option<Instant>,
}

impl<'a> Trouble<'a> {
    fn new(lease: &'a NodeLease) -> Self {
        Self { lease, since: None }
    }

    fn suffer(&mut self, e: io::Error) -> io::Result<()> {
        let since = *self.since.get_or_insert_with(Instant::now);
        if !is_temporary(&e) || since.elapsed() >= self.lease.policy.stale_after {
            return Err(e);
        }
        self.lease.pause();
        Ok(())
    }

    fn over(&mut self) {
        self.since = None;
    }
}

/// Why a volume may be taken over.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Free {
    /// This process has it already.
    Ours,
    /// The manifest names this node as successor (a planned move).
    Successor,
    /// No manifest names a session: only tools have had it.
    NoSession,
    /// The owner stopped cleanly.
    Stopped,
    /// The owner was silent for `T + margin`, and somebody broke its session.
    Broken,
    /// The owner's session object was deleted, a while after the session ended.
    Missing,
}

impl Free {
    /// For logs.
    pub fn reason(self) -> &'static str {
        match self {
            Free::Ours => "ours already",
            Free::Successor => "planned move",
            Free::NoSession => "no owner yet",
            Free::Stopped => "owner stopped",
            Free::Broken => "owner was silent for too long",
            Free::Missing => "owner ended long ago",
        }
    }
}

fn io_err(e: io::Error) -> FsError {
    FsError::Store(StoreError::Io(e))
}

/// Trouble with the store that may pass, unlike an answer that will not
/// change.
fn is_temporary(e: &io::Error) -> bool {
    use io::ErrorKind::{AlreadyExists, InvalidData, InvalidInput, NotFound};
    !matches!(
        e.kind(),
        AlreadyExists | InvalidData | InvalidInput | NotFound
    )
}

/// What a taker concludes from one look at the owner's session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Free(Free),
    /// It stood still for `W`: break the version that was watched.
    Due,
    Wait,
}

/// Judge the owner of a volume by its session object, which was asked for at
/// `asked`, after the manifest that names it was read, and arrived at `now`.
fn judge(
    watch: &mut Watch,
    found: Option<&FoundSession>,
    (asked, now): (Instant, Instant),
    policy: &LivenessPolicy,
) -> Verdict {
    let Some((object, version)) = found else {
        return Verdict::Free(Free::Missing);
    };
    watch.saw(version.clone(), asked, now, policy.interval);
    match object.as_ref().map(|o| o.state) {
        Some(SessionState::Stopped) => Verdict::Free(Free::Stopped),
        Some(SessionState::Broken) => Verdict::Free(Free::Broken),
        Some(SessionState::Live) | None if watch.is_due(policy) => Verdict::Due,
        Some(SessionState::Live) | None => Verdict::Wait,
    }
}

/// What a taker knows about the volume it wants.
#[derive(Debug, Clone, Default)]
pub struct Want {
    /// None: any.
    pub uuid: Option<[u8; 16]>,
}

/// The newest manifest of a volume, as a waiting taker has seen it.
struct Seen {
    generation: u64,
    /// The process that may still serve the volume: a node and its session.
    owner: Option<(String, u64)>,
    watch: Watch,
}

enum Look {
    /// The volume may be taken over from this generation.
    Free(u64, Free),
    /// Something has just changed.
    Again,
    Wait,
}

/// Watches a volume until it may be taken over.
struct Waiter<'a> {
    bucket: &'a Arc<dyn Bucket>,
    log: ManifestLog,
    root: &'a str,
    vol: &'a str,
    want: &'a Want,
    lease: &'a NodeLease,
    seen: Option<Seen>,
    /// The generation that [`Self::can_open`] opened.
    opened: Option<u64>,
    /// When trouble with the store was last reported.
    noted: Option<Instant>,
}

impl<'a> Waiter<'a> {
    fn new(
        bucket: &'a Arc<dyn Bucket>,
        root: &'a str,
        vol: &'a str,
        want: &'a Want,
        lease: &'a NodeLease,
    ) -> Result<Self, FsError> {
        let keys = VolumeKeys::new(root, vol).map_err(io_err)?;
        Ok(Self {
            bucket,
            log: ManifestLog::in_bucket(Arc::clone(bucket), &keys),
            root,
            vol,
            want,
            lease,
            seen: None,
            opened: None,
            noted: None,
        })
    }

    fn pause(&self) {
        std::thread::sleep((self.lease.policy.interval / 2).max(Duration::from_millis(10)));
    }

    /// Report `e` and go on, but not more than once a minute. An error that
    /// will not pass is returned.
    fn trouble(&mut self, e: FsError, note: &mut impl FnMut(&str)) -> Result<(), FsError> {
        match &e {
            FsError::Store(StoreError::Io(io)) if is_temporary(io) => {}
            _ => return Err(e),
        }
        if once_a_minute(&mut self.noted) {
            note(&format!("volume {}: {e}; trying again", self.vol));
        }
        Ok(())
    }

    /// The newest manifest. An error if it is not of the volume we want, or if
    /// this build cannot write it: before anything is written.
    fn head(&self) -> Result<Manifest, FsError> {
        let head = self.log.head(0).map_err(io_err)?;
        let head = head.ok_or(FsError::NotFound)?;
        let wrong = |what: &str| {
            let text = format!("volume {}: {what}", self.vol);
            Err(io_err(io::Error::new(io::ErrorKind::InvalidData, text)))
        };
        if head.volume_id != self.vol {
            return wrong(&format!("its manifest is of volume {}", head.volume_id));
        }
        if self.want.uuid.is_some_and(|u| u != head.uuid) {
            return wrong("uuid does not match the namespace");
        }
        if !head.writable {
            return Err(wrong_format());
        }
        Ok(head)
    }

    /// Can generation `gen`, the newest, be opened and its root directory be
    /// read? Writes nothing. A takeover that fails after its manifest takes the
    /// volume from its owner, and the next try writes another manifest.
    /// `Ok(false)`: the owner went on meanwhile and trimmed what we looked at.
    fn can_open(&mut self, gen: u64) -> Result<bool, FsError> {
        if self.opened == Some(gen) {
            return Ok(true);
        }
        let bucket = Arc::clone(self.bucket);
        let opened = open_volume_read_only(bucket, self.root, self.vol, Some(gen));
        match opened.and_then(|(fs, _)| fs.lookup(ROOT_INO, b"x")) {
            Ok(_) => {
                self.opened = Some(gen);
                Ok(true)
            }
            Err(_) if self.head()?.generation != gen => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Who may still serve the volume whose newest manifest is `head`?
    fn owner_of(&self, head: &Manifest) -> io::Result<Option<(String, u64)>> {
        if head.session != 0 {
            return Ok(Some((head.owner.clone(), head.session)));
        }
        // A tool wrote it, and did not ask the process that had the volume.
        let mut older = self.log.generations(0)?;
        older.retain(|g| *g < head.generation);
        for gen in older.into_iter().rev() {
            match self.log.get(gen)? {
                // It stopped serving before it wrote that.
                Some(m) if m.successor.is_some() => break,
                Some(m) if m.session != 0 => return Ok(Some((m.owner, m.session))),
                _ => {}
            }
        }
        Ok(None)
    }

    /// Take the volume over from generation `gen`, which is free. `fate` says
    /// what becomes of the mark of a log.
    fn take(
        &self,
        gen: u64,
        fate: impl FnOnce(&Manifest) -> io::Result<MarkFate>,
    ) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
        let me = (self.lease.node(), self.lease.session());
        let bucket = Arc::clone(self.bucket);
        let (fs, sink) = open_volume_with(bucket, self.root, self.vol, me, Some(gen), fate)?;
        self.lease.add_volume(&sink);
        Ok((fs, sink))
    }

    /// One look at the volume, and the next step if its owner is silent.
    fn look(&mut self, note: &mut impl FnMut(&str)) -> Result<Look, FsError> {
        // The manifest first. Nobody else can take the volume without writing
        // another one, and the session it names cannot come back.
        let head = self.head()?;
        // An error if we must not take it: before a session is broken for it.
        MarkFate::of(&head, self.lease.node()).map_err(io_err)?;
        let gen = head.generation;
        if self.opened.is_none() && !self.can_open(gen)? {
            return Ok(Look::Wait);
        }
        if self.seen.as_ref().is_none_or(|s| s.generation != gen) {
            let owner = self.owner_of(&head).map_err(io_err)?;
            match &mut self.seen {
                // The owner has committed. That says nothing about its session.
                Some(s) if s.owner == owner => s.generation = gen,
                seen => {
                    *seen = Some(Seen {
                        generation: gen,
                        owner,
                        watch: Watch::default(),
                    })
                }
            }
        }
        let lease = self.lease;
        let free = |why| Ok(Look::Free(gen, why));
        if head.successor.as_deref() == Some(lease.node()) {
            return free(Free::Successor);
        }
        let seen = self.seen.as_mut().expect("set above");
        let Some((node, session)) = &seen.owner else {
            return free(Free::NoSession);
        };
        if (node.as_str(), *session) == (lease.node(), lease.session()) {
            return free(Free::Ours);
        }
        let bucket = lease.bucket.as_ref();
        let first = seen.watch.version().is_none();
        let asked = Instant::now();
        let found = read_session(bucket, self.root, node, *session).map_err(io_err)?;
        let times = (asked, Instant::now());
        match judge(&mut seen.watch, found.as_ref(), times, &lease.policy) {
            Verdict::Free(why) => free(why),
            Verdict::Wait => {
                if first {
                    note(&format!(
                        "volume {} is owned by '{node}': waiting for its session to end",
                        self.vol
                    ));
                }
                Ok(Look::Wait)
            }
            Verdict::Due => {
                let (object, version) = found.as_ref().expect("seen for W");
                let (watched, by) = ((object.as_ref(), version), (lease.node(), lease.session()));
                break_session(bucket, self.root, node, *session, watched, by).map_err(io_err)?;
                // Whatever came of it, the next look finds it.
                Ok(Look::Again)
            }
        }
    }
}

/// Wait until `vol` is free, take it over and bound it by `lease`.
/// Losing a takeover race to another node means waiting again, now for
/// the winner. Session objects are read through the bucket of `lease`. Fails
/// once the session of `lease` is over.
pub fn acquire_volume(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    vol: &str,
    lease: &NodeLease,
    note: impl FnMut(&str),
) -> Result<(Fs, Arc<ObjectVolume>, Free), FsError> {
    acquire_volume_unless(bucket, root, vol, &Want::default(), lease, note, || false)
        .map(|r| r.expect("never cancelled"))
}

/// [`acquire_volume`] for a volume as `want` says, giving up (`Ok(None)`) while
/// waiting once `cancel` says so (the volume was assigned elsewhere meanwhile).
///
/// Once a takeover manifest of ours may be stored, `cancel` is not asked any
/// more: giving up then would leave a volume whose owner is alive and does not
/// serve it.
pub fn acquire_volume_unless(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    vol: &str,
    want: &Want,
    lease: &NodeLease,
    mut note: impl FnMut(&str),
    mut cancel: impl FnMut() -> bool,
) -> Result<Option<(Fs, Arc<ObjectVolume>, Free)>, FsError> {
    let mut waiter = Waiter::new(bucket, root, vol, want, lease)?;
    // The generation after which our manifest may be, or may still arrive.
    let mut sent: Option<u64> = None;
    loop {
        if lease.is_replaced() {
            return Err(io_err(lease.is_over()));
        }
        if lease.is_stopped() {
            // Nobody would serve it.
            return if cancel() {
                Ok(None)
            } else {
                Err(io_err(lease.has_stopped()))
            };
        }
        match waiter.look(&mut note) {
            Ok(Look::Again) => continue,
            Ok(Look::Wait) => {}
            Err(e) => waiter.trouble(e, &mut note)?,
            Ok(Look::Free(gen, why)) => match waiter.can_open(gen) {
                // The head has moved on.
                Ok(false) => continue,
                Err(e) => waiter.trouble(e, &mut note)?,
                Ok(true) => match waiter.take(gen, |head| MarkFate::of(head, lease.node())) {
                    Ok((fs, sink)) if !sink.is_fenced() => return Ok(Some((fs, sink, why))),
                    // Our session has ended meanwhile.
                    Ok(_) => continue,
                    Err(FsError::Fenced) => {
                        let taken = gen + 1;
                        note(&format!(
                            "volume {vol}: another node took generation {taken} first"
                        ));
                        continue;
                    }
                    Err(e) => {
                        waiter.trouble(e, &mut note)?;
                        sent = Some(gen);
                    }
                },
            },
        }
        // Once another manifest has its place, ours cannot arrive any more.
        let passed = |g| waiter.seen.as_ref().is_some_and(|s| s.generation > g);
        if sent.is_none_or(passed) && cancel() {
            return Ok(None);
        }
        waiter.pause();
    }
}

/// Take `vol` over now, for an operator who knows that its owner is gone: break
/// the owner's session without watching it. An owner that runs after all loses
/// all its volumes with its next beat, and may answer reads until then, for
/// less than `T`.
///
/// If the log of a node may hold newer changes, this is an error before anything
/// is written, unless `accept_loss`.
pub fn force_volume(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    vol: &str,
    lease: &NodeLease,
    accept_loss: bool,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    let want = Want::default();
    let mut waiter = Waiter::new(bucket, root, vol, &want, lease)?;
    let fate = |head: &Manifest| match head.log {
        Some(_) if accept_loss => Ok(MarkFate::Lost),
        _ => MarkFate::none_of(head),
    };
    // A running owner can beat or commit between two of our steps.
    for _ in 0..FORCE_TRIES {
        let head = waiter.head()?;
        fate(&head).map_err(io_err)?;
        let owner = waiter.owner_of(&head).map_err(io_err)?;
        let ours = (lease.node().to_string(), lease.session());
        if let Some((node, session)) = owner.filter(|o| *o != ours) {
            let bucket = lease.bucket.as_ref();
            let found = read_session(bucket, root, &node, session).map_err(io_err)?;
            if let Some((object, version)) = found {
                let ended = object.as_ref().is_some_and(|o| o.state.is_final());
                let by = (ours.0.as_str(), ours.1);
                if !ended {
                    let watched = (object.as_ref(), &version);
                    let done = break_session(bucket, root, &node, session, watched, by);
                    let changed = done.map_err(io_err)? == Break::Changed;
                    if changed {
                        continue;
                    }
                }
            }
        }
        if waiter.can_open(head.generation)? {
            match waiter.take(head.generation, fate) {
                Err(FsError::Fenced) => {}
                taken => return taken,
            }
        }
    }
    Err(FsError::Fenced)
}

/// How often [`force_volume`] tries.
const FORCE_TRIES: usize = 10;

#[cfg(test)]
mod model;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(feature = "s3")]
    fn a_beat_is_sent_once() {
        use std::io::{Read, Write};
        let policy = LivenessPolicy {
            interval: Duration::from_millis(100),
            stale_after: Duration::from_millis(1500),
            margin: Duration::ZERO,
        };
        let limits = policy.limits();
        assert_eq!(limits.max_retries, 0);
        assert_eq!(limits.call_timeout, Some(Duration::from_millis(300)));
        assert_eq!(limits.attempt_timeout, Duration::from_millis(300));
        assert_eq!(limits.connect_timeout, Duration::from_millis(150));
        let default = LivenessPolicy::default().limits();
        assert_eq!(default.call_timeout, Some(Duration::from_secs(2)));

        // A store without the object, that takes every write and answers it
        // with an error, or not at all.
        for answer in ["", "HTTP/1.1 503 Slow Down\r\nContent-Length: 0\r\n\r\n"] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let bodies = Arc::new(Mutex::new(Vec::new()));
            let got = Arc::clone(&bodies);
            std::thread::spawn(move || {
                for conn in listener.incoming() {
                    let (mut conn, got) = (conn.unwrap(), Arc::clone(&got));
                    std::thread::spawn(move || {
                        let mut raw = Vec::new();
                        let mut buf = [0; 4096];
                        while let Ok(n @ 1..) = conn.read(&mut buf) {
                            raw.extend_from_slice(&buf[..n]);
                            if raw.starts_with(b"GET") && raw.ends_with(b"\r\n\r\n") {
                                raw.clear();
                                let none = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
                                let _ = conn.write_all(none.as_bytes());
                            } else if raw.ends_with(b"\n") && !raw.ends_with(b"\r\n") {
                                let text = String::from_utf8_lossy(&raw).into_owned();
                                got.lock()
                                    .unwrap()
                                    .push(text[text.find(SESSION_MAGIC).unwrap()..].to_string());
                                raw.clear();
                                let _ = conn.write_all(answer.as_bytes());
                            }
                        }
                    });
                }
            });
            let builder = object_store::aws::AmazonS3Builder::new()
                .with_endpoint(url)
                .with_bucket_name("b")
                .with_region("us-east-1")
                .with_access_key_id("test")
                .with_secret_access_key("test");
            let bucket = crate::S3Bucket::with_limits(builder, &limits).unwrap();
            let start = Instant::now();
            let r = NodeLease::start(Arc::new(bucket), "r", "p", policy.clone());
            assert!(r.is_err());
            assert!(start.elapsed() < policy.stale_after * 2);
            std::thread::sleep(Duration::from_millis(500));
            let bodies = bodies.lock().unwrap();
            let mut once = bodies.clone();
            once.sort();
            once.dedup();
            assert!(bodies.len() > 1, "the first beat is tried again");
            assert_eq!(once.len(), bodies.len(), "sent twice: {bodies:?}");
        }
    }

    #[test]
    fn session_object_roundtrip() {
        for state in [
            SessionState::Live,
            SessionState::Stopped,
            SessionState::Broken,
        ] {
            for volumes in [vec![], vec!["v1".to_string(), "v2".to_string()]] {
                for by in [None, Some(("n2".to_string(), 7))] {
                    let o = SessionObject {
                        volumes: volumes.clone(),
                        by,
                        ..SessionObject::new("node-1", 0xdead_beef_0123, 42, state)
                    };
                    assert_eq!(SessionObject::decode(&o.encode()).unwrap(), o);
                }
            }
        }
        // A later version may say more, or less.
        let o = SessionObject::decode(b"cowses1 n a 2 live load=3 x vols=v y=\n").unwrap();
        assert_eq!((o.session, o.volumes), (10, vec!["v".to_string()]));
        assert_eq!(o.more, ["load=3", "x", "y="]);
        assert!(SessionObject::decode(b"cowses1 n a 2 stopped").is_ok());
        // Nobody may take these for a session that has ended.
        for bad in [
            "cowses1 n a 2 paused vols=",
            "cowses2 n a 2 broken vols=",
            "cowhb1 n a 2 stopped vols=",
            "cowses1 n zz 2 broken vols=",
            "cowses1 n a x broken vols=",
            "cowses1 n a 2",
            "cowses1 n a 2 broken by=n2",
            "",
        ] {
            assert!(SessionObject::decode(bad.as_bytes()).is_err(), "{bad:?}");
        }
    }

    /// The words about the local log.
    #[test]
    fn words_of_the_log() {
        let plain = SessionObject::new("n", 1, 2, SessionState::Live);
        let full = SessionObject {
            run: Some(0xab),
            beat: Some(0),
            lock: Some(LockFile {
                boot: "1F-e".into(),
                dev: 16,
                ino: u64::MAX,
            }),
            synced: Some(LastBeat {
                log: [0x0b; 16],
                synced: Place {
                    segno: 9,
                    pos: 4096,
                },
                crc: 0x1f,
            }),
            unclean: true,
            more: vec!["load=7".into(), "x".into()],
            ..plain.clone()
        };
        let text = "cowses1 n 0000000000000001 2 live vols= run=00000000000000ab \
                    beat=0000000000000000 lock=1F-e:16:18446744073709551615 \
                    synced=0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b:9:4096:0000001f unclean load=7 x\n";
        assert_eq!(String::from_utf8(full.encode()).unwrap(), text);
        assert_eq!(SessionObject::decode(text.as_bytes()).unwrap(), full);

        // One that cannot be read is absent, and the rest is there.
        let id = "0b".repeat(16);
        for bad in [
            "run=0000000000000000".into(),
            "run=ab".into(),
            "run=+0000000000000ab".into(),
            "beat=".into(),
            "beat=000000000000000g".into(),
            "lock=b:1".into(),
            "lock=:1:2".into(),
            "lock=a_b:1:2".into(),
            "lock=b:+1:2".into(),
            "lock=b:1:18446744073709551616".into(),
            "lock=b:1:".into(),
            format!("lock={}:1:2", "b".repeat(65)),
            format!("synced={id}:1:2"),
            format!("synced={id}:1:4294967296:00000000"),
            format!("synced={id}:1:2:0"),
            format!("synced={id}:1:2:00000000:3"),
            format!("synced={}:1:2:00000000", "0".repeat(32)),
            format!("synced={}:1:2:00000000", "\u{e9}".repeat(16)),
        ] {
            let text = format!("cowses1 n 1 2 live {bad} load=7 vols=v");
            let want = SessionObject {
                volumes: vec!["v".into()],
                more: vec!["load=7".into()],
                ..plain.clone()
            };
            assert_eq!(
                SessionObject::decode(text.as_bytes()).unwrap(),
                want,
                "{bad}"
            );
        }
    }

    #[test]
    fn what_a_session_leaves_to_the_next_one() {
        use SessionState::*;
        let last = LastBeat {
            log: [3; 16],
            synced: Place {
                segno: 1,
                pos: 4096,
            },
            crc: 5,
        };
        for (state, run, unclean, clean) in [
            (Live, true, false, false),
            (Broken, true, false, false),
            (Stopped, true, false, true),
            (Stopped, false, false, false),
            (Stopped, true, true, false),
            (Stopped, false, true, false),
        ] {
            let mut o = SessionObject {
                run: run.then_some(7),
                unclean,
                ..SessionObject::new("n", 1, 2, state)
            };
            assert_eq!(o.ended_clean(), clean);
            let never = |_: &LogId| -> io::Result<bool> { panic!("asked for nothing") };
            assert_eq!(o.carried(never).unwrap(), None);
            o.synced = Some(last);
            if !clean {
                assert_eq!(o.carried(never).unwrap(), Some(last));
                continue;
            }
            for has in [false, true] {
                let asked = |id: &LogId| {
                    assert_eq!(*id, last.log);
                    Ok(has)
                };
                assert_eq!(o.carried(asked).unwrap(), has.then_some(last));
            }
            let failed = o.carried(|_| Err(io::Error::other("no disk")));
            assert!(failed.is_err());
        }
    }

    #[test]
    fn claim_roundtrip() {
        let c = Claim {
            node: "n".into(),
            session: 0xab,
        };
        assert_eq!(c.encode(), b"conode1 n 00000000000000ab\n");
        assert_eq!(Claim::decode(&c.encode()).unwrap(), c);
        assert_eq!(Claim::decode(b"conode1 n ab x=1\n").unwrap(), c);
        for bad in ["cowhb1 n ab 1 live", "conode1 n", "conode1 n x"] {
            assert!(Claim::decode(bad.as_bytes()).is_err(), "{bad:?}");
        }
    }

    fn tag(n: u64) -> ETag {
        ETag::new(n.to_string())
    }

    /// Where reads are always slow, each has the look of one after an outage.
    /// A silent session is found all the same.
    #[test]
    fn slow_reads_find_a_silent_session() {
        let policy = LivenessPolicy::default();
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut w = Watch::default();
        let one = || tag(1);
        assert!(!w.saw(one(), start, start, policy.interval));
        let mut rounds = 0;
        while !w.is_due(&policy) {
            rounds += 1;
            assert!(rounds < 10);
            assert!(!w.saw(one(), at(rounds * 60), at(rounds * 60), policy.interval));
        }
        // One excuse, then two intervals of 2 s for each read.
        assert_eq!(rounds, 5);
        let t = at(1000);
        assert!(w.saw(tag(2), t, t, policy.interval));
        assert!(!w.is_due(&policy));
    }

    /// What ends a session frees its volumes at once. Anything else, also what
    /// does not decode, has to stand still for `W`.
    #[test]
    fn only_a_final_state_frees_at_once() {
        let policy = LivenessPolicy::default();
        let start = Instant::now();
        let look = |w: &mut Watch, state: Option<SessionState>, secs| {
            let object = state.map(|state| SessionObject::new("p", 1, 1, state));
            let at = start + Duration::from_secs(secs);
            judge(w, Some(&(object, tag(1))), (at, at), &policy)
        };
        for (state, why) in [
            (SessionState::Broken, Free::Broken),
            (SessionState::Stopped, Free::Stopped),
        ] {
            let seen = look(&mut Watch::default(), Some(state), 0);
            assert_eq!(seen, Verdict::Free(why));
        }
        for state in [Some(SessionState::Live), None] {
            let mut w = Watch::default();
            assert!((0..15).all(|secs| look(&mut w, state, secs) == Verdict::Wait));
            assert_eq!(look(&mut w, state, 15), Verdict::Due);
        }
    }

    /// A beat confirms as of its own start, whenever it is found.
    #[test]
    fn a_found_beat_confirms_as_of_its_start() {
        let start = Stamp::now();
        let at = |secs| start.plus(Duration::from_secs(secs));
        let live = |seq| {
            let object = SessionObject::new("p", 1, seq, SessionState::Live);
            Some((Some(object), tag(seq)))
        };
        let mut b = Beats::default();
        for secs in 0..3 {
            assert_eq!(b.begin(at(secs)), secs + 1);
        }
        assert_eq!(b.found(live(2)), Found::Beat(at(1)));
        // Not once more, and the first can never have been stored after it.
        assert_eq!(b.found(live(2)), Found::Same);
        assert_eq!(b.found(live(3)), Found::Beat(at(2)));
        b.begin(at(5));
        assert_eq!(b.stored(tag(4)), Some(at(5)));
        assert!(b.unresolved.is_empty());
        assert_eq!(b.found(None), Found::Over);
        // An outage does not fill the memory.
        for secs in 0..100 {
            b.begin(at(secs));
        }
        assert_eq!(b.unresolved.len(), MAX_UNRESOLVED);
        assert_eq!(b.found(live(50)), Found::Forgotten);
        assert_eq!(b.found(live(50)), Found::Same);
    }
}
