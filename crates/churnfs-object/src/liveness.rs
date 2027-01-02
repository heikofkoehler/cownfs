//! Who may serve a volume: one lease per process, for all its volumes
//! (design "Ownership and fencing" and "Crash handling").
//!
//! Fencing (a replaced owner's next commit fails) needs no clocks. What
//! it does not cover is reads: a replaced owner could keep answering
//! from memory. So:
//!
//! - Every process has a random **session** and an object of its own,
//!   `cluster/session/<node>/<session>`. The manifests it writes name the
//!   session, so a volume belongs to a process and not to a node ID. A process
//!   goes on with the session of another one only if that one is surely dead:
//!   see below.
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
//! process gives up all its volumes. Each beat has a random word, and only by
//! that a process knows its own: the number of a beat may also be that of the
//! process before it, or of this one before its machine was set back.
//!
//! # One living process per node ID and session
//!
//! `cluster/nodes/<node>` names the session that has the node ID now: the
//! **claim**. A process writes it once, when it starts, after the session that
//! was named there has ended: it stopped, or the new process broke it. If that
//! session keeps beating, the ID is in use and the start fails. Of two that
//! start at once, `If-Match` on the claim picks one. Nothing about the
//! ownership of a volume depends on the claim.
//!
//! A process with a log of its node holds a lock on the directory of that log as
//! long as it lives, and its beats name the lock file and the start of the
//! machine. Whoever holds the same lock on a machine that was not started again
//! knows that this process is dead, and may **go on with its session** at once:
//! it replaces the live object (`If-Match`). Only requests that were under way
//! remain of the dead process, and a late beat of it is refused or found out by
//! its `run`. Silence for `W` is no such proof. A paused process would wake up
//! in a session that it shares, and both would take the same manifest for their
//! own.
//!
//! # A missing object
//!
//! A process creates its object before anything names its session, and the
//! controller deletes only what has ended. So a missing object means that the
//! session is over. Deleting the object of a *running* process by hand lets that
//! one answer reads for up to `T` beside the next owner of its volumes.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use churnfs_core::engine::{Fs, FsError, LogPosition, ROOT_INO};
use churnfs_core::store::StoreError;

use crate::bucket::{CreateError, ETag, Fetched, ReplaceError};
use crate::keys::{ClusterKeys, VolumeId, VolumeKeys};
use crate::local_log::{
    Found as OldRecords, LastBeat, LockIdentity, LogDir, LogId, LogLock, LogNotify, Place,
    ReadError, Verdict as LogVerdict,
};
use crate::manifest::{invalid, LogMark, Manifest, ManifestLog, MarkFate};
use crate::node_log::{Holds, NodeLog, VolumeLock};
use crate::volume::{
    not_a_branch, once_a_minute, open_volume_read_only, open_volume_with, wrong_format, Base,
    ObjectVolume, Stamp,
};
use crate::Bucket;

const SESSION_MAGIC: &str = "cowses1";
const CLAIM_MAGIC: &str = "conode1";

/// How often [`NodeLease::stop`] tries to write its last beat.
const STOP_TRIES: usize = 3;

/// How long the log may take to write its end, in [`NodeLease::stop_clean`].
pub const CLOSE_LIMIT: Duration = Duration::from_secs(5);

/// How many beats without an answer a process remembers: about half an hour of
/// them. If an older one turns up after all, the session is over.
const MAX_UNRESOLVED: usize = 1024;

/// How often a process tries to go on with the session of a dead one.
const CONTINUE_TRIES: usize = 10;

/// The longest pause between two tries to open a volume. Each needs an epoch.
const MOST_PAUSE: Duration = Duration::from_secs(60);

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
    /// The uuids of the volumes it holds: for the controller, which places
    /// volumes, and for nobody else.
    pub volumes: Vec<String>,
    /// Who broke it: a node and its session.
    pub by: Option<(String, u64)>,
    // What follows is about the processes of the session, and about the local log
    // of the node.
    /// Random per process, never 0.
    pub run: Option<u64>,
    /// Random per beat. A process knows its own beats by this word.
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
    fn of(identity: &LockIdentity) -> LockFile {
        LockFile {
            boot: identity.boot.clone(),
            dev: identity.dev,
            ino: identity.ino,
        }
    }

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
    /// Volumes that were fenced, until somebody asks. No other lock is taken
    /// while this one is held. Only for the news: that they are not served any
    /// more, each volume says itself.
    lost: Mutex<Vec<VolumeId>>,
}

impl Confirmed {
    pub(crate) fn new(stale_after: Duration) -> Arc<Self> {
        Arc::new(Self {
            at: Mutex::new(None),
            over: AtomicBool::new(false),
            stale_after,
            lost: Mutex::default(),
        })
    }

    /// `vol` was fenced.
    pub(crate) fn lost(&self, vol: VolumeId) {
        self.lost.lock().unwrap().push(vol);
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
    /// The word of the newest beat that is known to be stored.
    stored: Option<u64>,
    /// The beats without a good answer: their words, and when they began.
    unresolved: VecDeque<(u64, Stamp)>,
}

/// What a process found in its own object after a beat was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Found {
    /// An earlier beat was stored, and its answer was lost. It confirms as of
    /// this time.
    Beat(Stamp),
    /// The last one we know of. It confirms nothing new.
    Same,
    /// Our last beat, which says `stopped`.
    Stopped,
    /// Broken, deleted, or not by a beat of ours. That also goes for a live
    /// object of our session: the process before us may have sent it, or this
    /// one before its machine was set back to an earlier state.
    Over,
}

impl Beats {
    /// A beat with the random `word` begins at `t0`. Returns its sequence number.
    fn begin(&mut self, t0: Stamp, word: u64) -> u64 {
        self.seq += 1;
        if self.unresolved.len() >= MAX_UNRESOLVED {
            self.unresolved.pop_front();
        }
        self.unresolved.push_back((word, t0));
        self.seq
    }

    /// The beat that began last was stored as `version`. Returns as of when it
    /// confirms. No earlier one can be stored any more.
    fn stored(&mut self, version: ETag) -> Option<Stamp> {
        self.last = Some(version);
        let (word, t0) = std::mem::take(&mut self.unresolved).pop_back()?;
        self.stored = Some(word);
        Some(t0)
    }

    /// The object as it was read back.
    fn found(&mut self, found: Option<FoundSession>) -> Found {
        let Some((Some(object), version)) = found else {
            return Found::Over;
        };
        let word = object.beat;
        let at = (self.unresolved.iter()).position(|(w, _)| Some(*w) == word);
        let known = at.is_some() || (word.is_some() && word == self.stored);
        match object.state {
            SessionState::Broken => Found::Over,
            _ if !known => Found::Over,
            SessionState::Stopped => Found::Stopped,
            SessionState::Live => {
                self.last = Some(version);
                let Some(at) = at else {
                    return Found::Same;
                };
                self.stored = word;
                let (_, t0) = self.unresolved[at];
                self.unresolved.drain(..=at);
                Found::Beat(t0)
            }
        }
    }
}

/// A random number that is not 0.
fn random() -> io::Result<u64> {
    use std::io::Read;
    let mut raw = [0u8; 8];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut raw)?;
    Ok(u64::from_le_bytes(raw).max(1))
}

/// The word of a beat. With the time in it, so that a machine that is set back
/// with its memory does not draw the same words again.
fn random_word() -> io::Result<u64> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let nanos = now.map_or(0, |d| d.as_nanos() as u64);
    Ok(random()? ^ nanos.rotate_left(32))
}

/// How a process came to its session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Begun {
    /// Nobody had the node ID.
    New,
    /// The process before had stopped, or somebody had ended its session.
    AfterStop,
    /// It was silent for `T + margin`.
    AfterWait,
    /// This process goes on with the session of the one before, which is dead.
    Continued,
}

/// What an operator gives up, for one start: changes that were confirmed from a log
/// that is gone. Nothing that is there is given up by this.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AcceptLoss {
    /// Of every volume of the node.
    pub all: bool,
    /// Of single volumes, each by its UUID in hex, or in a cluster by its junction.
    pub volumes: Vec<String>,
}

impl AcceptLoss {
    /// For a server of one volume, which an operator may call by its `name`. Names
    /// are resolved once, when the server starts.
    pub fn of_one(mut self, name: &str, vol: VolumeId) -> Self {
        let named = self.volumes.iter_mut().filter(|v| *v == name);
        named.for_each(|v| *v = vol.to_string());
        self
    }

    /// Dashes do not matter.
    fn has_uuid(&self, vol: VolumeId) -> bool {
        let hex = vol.to_string();
        let same = |v: &String| v.replace('-', "").eq_ignore_ascii_case(&hex);
        self.volumes.iter().any(same)
    }
}

/// What [`NodeLease::start_with_log`] returns.
pub struct Started {
    pub lease: Arc<NodeLease>,
    pub how: Begun,
    /// The volumes that the process before had, by its last beat, or was about to
    /// take. Only if its session goes on.
    pub left: Vec<VolumeId>,
    /// Also there without a log that can be used: it then says why.
    pub log: Arc<NodeLog>,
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
    /// This process, unlike `session`, which an earlier one may have begun.
    run: u64,
    /// The lock on the log directory that this process holds.
    lock: Option<LockFile>,
    /// Keeps that lock as long as this process lives, whatever becomes of the log:
    /// whoever gets it may go on with this session.
    _held: Option<LogLock>,
    /// What the last beat before this process said of the log. Every beat repeats
    /// it until the log has a frame of this process. If that never comes, the next
    /// process still knows how far the log was.
    repeat: Option<LastBeat>,
    /// An earlier process began the session.
    continued: bool,
    /// Words of that one which this build does not know.
    more: Vec<String>,
    log: Arc<NodeLog>,
    list: Mutex<List>,
    /// What this process must not open.
    refused: Mutex<Refused>,
    old: Arc<OldRecordsOfLog>,
    /// The only volume of this server, if it has no more.
    only: Option<VolumeId>,
    accept: AcceptLoss,
    /// The directory of the log may be another one after each start.
    may_vanish: bool,
    /// Volumes that were taken over with a loss, and changes that were replayed.
    losses: AtomicU64,
    replayed: AtomicU64,
    beats: Mutex<Beats>,
    confirmed: Arc<Confirmed>,
    /// Somebody else ended the session, for good.
    replaced: AtomicBool,
    /// Those that this process has open. One that was taken over again is
    /// there twice until the older one is gone.
    volumes: Mutex<HashMap<VolumeId, Vec<Weak<ObjectVolume>>>>,
    stopped: AtomicBool,
    round: Mutex<()>,
    /// When a failed beat was last reported.
    noted: Mutex<Option<Instant>>,
}

/// The volumes that a beat names although this process does not have them open.
#[derive(Default)]
struct List {
    /// The process before had them, or was about to take them, or this one took
    /// them over and could not open them. With the time of that: a takeover
    /// manifest may have been under way.
    left: BTreeMap<VolumeId, Instant>,
    /// Goes up with each change of `left`.
    left_changes: u64,
    /// A takeover manifest may be sent for these. Each with its number.
    intended: BTreeMap<VolumeId, u64>,
    /// The last number that was given out.
    changes: u64,
    /// The newest beat that is stored has all up to this number.
    stored: u64,
}

impl NodeLease {
    /// Begin a session, take the node ID, and start beating. Without a log of the
    /// node: see [`Self::start_with_log`].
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
        Self::start_without_log(bucket, root, node, policy, None, AcceptLoss::default())
    }

    /// The same with the last arguments of [`Self::start_with_log`].
    pub fn start_without_log(
        bucket: Arc<dyn Bucket>,
        root: &str,
        node: &str,
        policy: LivenessPolicy,
        only: Option<VolumeId>,
        accept: AcceptLoss,
    ) -> io::Result<Arc<Self>> {
        let why = "this process was started without a log";
        let none = Err(why.to_string());
        let (mut lease, ..) = Self::begin_any(bucket, root, node, policy, &none, only)?;
        lease.accept = accept;
        Ok(lease.beats_from_now(NodeLog::without(why)))
    }

    /// As [`Self::start`], with the log of this node: `log` is its locked
    /// directory, or says why there is none. `notify` hears what becomes of the
    /// changes.
    ///
    /// If the process before is surely dead, this one goes on with its session at
    /// once. The proof is the lock: the object of the session names the one that we
    /// hold, on a machine that was not started again since.
    ///
    /// The log is read in the background, see [`NodeLog`].
    /// `only` is the volume of a server that has no more. If the process before had
    /// another one, its session is ended, so that others can take that volume.
    #[allow(clippy::too_many_arguments)]
    pub fn start_with_log(
        bucket: Arc<dyn Bucket>,
        root: &str,
        node: &str,
        policy: LivenessPolicy,
        log: Result<LogDir, String>,
        notify: Arc<dyn LogNotify>,
        only: Option<VolumeId>,
        accept: AcceptLoss,
    ) -> io::Result<Started> {
        let (mut lease, how) = Self::begin_any(bucket, root, node, policy, &log, only)?;
        // Whoever says that the directory may vanish has agreed to this too, if it is
        // there and is another one. If it cannot be read, a repair may bring it back.
        lease.may_vanish = log.as_ref().is_ok_and(LogDir::may_vanish);
        if let (Some(last), Ok(dir)) = (lease.repeat, &log) {
            if (accept.all || lease.may_vanish) && !dir.has(&last.log).unwrap_or(true) {
                eprintln!(
                    "node {node}: the log {} that this node used last is given up, and the \
                     directory of the log here is used from now on",
                    hex_id(&last.log)
                );
                lease.repeat = None;
            }
        }
        lease.accept = accept;
        let last = lease.repeat;
        // Another log has what this node confirmed. This one is not written, or the
        // next start could not tell any more which one it was.
        let right = |dir: LogDir| match last {
            None => Ok(dir),
            Some(last) => match dir.has(&last.log) {
                Ok(true) => Ok(dir),
                Ok(false) => Err(format!(
                    "it is not the log that this node used last, which is {}",
                    hex_id(&last.log)
                )),
                Err(e) => Err(e.to_string()),
            },
        };
        let (dir, log) = match log.and_then(right) {
            Ok(dir) => (Some(dir), NodeLog::to_be_read()),
            Err(why) => (None, NodeLog::without(&why)),
        };
        if let (None, Some(why), Some(_)) = (&dir, log.why_not(), last) {
            eprintln!(
                "node {node}: the log is not used: {why}. Changes are stored in the bucket before \
                 they are confirmed, and volumes whose last changes are only in that log stay \
                 closed. Mount or repair its disk and start again"
            );
        }
        let lease = lease.beats_from_now(Arc::clone(&log));
        let left = lease.left();
        if let Some(dir) = dir {
            let (weak, log) = (Arc::downgrade(&lease), Arc::clone(&log));
            let read = move || read_log(dir, last, notify, &log, &weak);
            let thread = std::thread::Builder::new().name("log-recover".into());
            thread.spawn(read)?;
        }
        Ok(Started {
            lease,
            how,
            left,
            log,
        })
    }

    /// A lease with the session of this process, not beating yet.
    fn begin_any(
        bucket: Arc<dyn Bucket>,
        root: &str,
        node: &str,
        policy: LivenessPolicy,
        log: &Result<LogDir, String>,
        only: Option<VolumeId>,
    ) -> io::Result<(Self, Begun)> {
        let keys = ClusterKeys::new(root)?;
        let dir = log.as_ref().ok();
        let new = |session| -> io::Result<Self> {
            Ok(Self {
                bucket: Arc::clone(&bucket),
                root: root.to_string(),
                key: keys.session(node, session)?,
                node: node.to_string(),
                session,
                policy: policy.clone(),
                run: random()?,
                lock: dir.map(|d| LockFile::of(d.identity())),
                _held: dir.map(LogDir::held),
                repeat: None,
                continued: false,
                more: Vec::new(),
                log: match dir {
                    Some(_) => NodeLog::to_be_read(),
                    None => NodeLog::without("there is no log"),
                },
                list: Mutex::default(),
                refused: Mutex::default(),
                old: Arc::default(),
                only,
                accept: AcceptLoss::default(),
                may_vanish: false,
                losses: AtomicU64::new(0),
                replayed: AtomicU64::new(0),
                beats: Mutex::default(),
                confirmed: Confirmed::new(policy.stale_after),
                replaced: AtomicBool::new(false),
                volumes: Mutex::default(),
                stopped: AtomicBool::new(false),
                round: Mutex::new(()),
                noted: Mutex::new(None),
            })
        };
        loop {
            // 0 stands for tools.
            let mut lease = new(random()?)?;
            if let Some((object, version)) = lease.find_dead()? {
                let mut dead = new(object.session)?;
                let (by, other) = ((node, lease.session), only.map(|v| [v.to_string()]));
                let more = other.is_some_and(|v| object.volumes.iter().any(|o| !v.contains(o)));
                match dead.go_on(object, version, more.then_some(by))? {
                    true => return Ok((dead, Begun::Continued)),
                    // It has ended.
                    false => {}
                }
            }
            let (old, repeat, how) = lease.wait_for_node_id(dir)?;
            // Before the first beat, and the claim comes after that. So the
            // session that the claim names always says it.
            lease.repeat = repeat;
            match lease.begin(old) {
                Ok(true) => return Ok((lease, how)),
                // Somebody else was faster. With a new session, because nobody
                // beats for this one while we watch the other.
                Ok(false) => drop(lease.stop()),
                Err(e) => {
                    let _ = lease.stop();
                    return Err(e);
                }
            }
        }
    }

    /// Starts the thread that beats.
    fn beats_from_now(mut self, log: Arc<NodeLog>) -> Arc<Self> {
        self.log = log;
        let lease = Arc::new(self);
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
        lease
    }

    /// The live session of this node, if the process that had it is surely dead:
    /// it held the lock that we hold now, and the machine was not started again.
    /// Without the last part the lock proves nothing, since a copy of the directory
    /// on another machine has a lock of its own.
    fn find_dead(&self) -> io::Result<Option<(SessionObject, ETag)>> {
        let Some(lock) = &self.lock else {
            return Ok(None);
        };
        let bucket = self.bucket.as_ref();
        let mut trouble = Trouble::new(self);
        let found = loop {
            let look = || {
                let Some((Ok(claim), _)) = read_claim(bucket, &self.root, &self.node)? else {
                    return Ok(None);
                };
                read_session(bucket, &self.root, &self.node, claim.session)
            };
            match look() {
                Ok(found) => break found,
                Err(e) => trouble.suffer(e)?,
            }
        };
        let Some((Some(object), version)) = found else {
            return Ok(None);
        };
        Ok(proves_dead(&object, lock).then_some((object, version)))
    }

    /// Take over the session of a dead process, whose object was read as `object`
    /// with `version`. Only ever with `If-Match`: somebody may end the session at
    /// any time. `Ok(false)`: it has ended. With `ends` it is broken instead, by
    /// that node and session.
    fn go_on(
        &mut self,
        mut object: SessionObject,
        mut version: ETag,
        ends: Option<(&str, u64)>,
    ) -> io::Result<bool> {
        let (bucket, dead) = (Arc::clone(&self.bucket), object.run);
        self.continued = true;
        let began = Instant::now();
        let mut trouble = Trouble::new(self);
        // Of all tries: an earlier one may be stored by now.
        let mut beats = Beats::default();
        for _ in 0..CONTINUE_TRIES {
            if began.elapsed() >= self.policy.takeover_wait() {
                break;
            }
            let failed = if let Some(by) = ends {
                let (session, watched) = (self.session, (Some(&object), &version));
                let (root, node) = (&self.root, &self.node);
                match break_session(bucket.as_ref(), root, node, session, watched, by) {
                    Ok(Break::Changed) => None,
                    Ok(_) => return Ok(false),
                    Err(e) => Some(e),
                }
            } else {
                (beats.last, beats.seq) = (Some(version.clone()), object.seq);
                let t0 = Stamp::now();
                let word = random_word()?;
                // As they were read: the last place that is known of the log, and the
                // volumes that name this session in their manifests.
                let next = SessionObject {
                    seq: beats.begin(t0, word),
                    run: Some(self.run),
                    beat: Some(word),
                    lock: self.lock.clone(),
                    unclean: true,
                    ..object.clone()
                };
                match bucket.put_if_match(&self.key, next.encode(), &version) {
                    Ok(stored) => {
                        let t0 = beats.stored(stored);
                        self.has_gone_on(&object, beats, t0);
                        return Ok(true);
                    }
                    Err(ReplaceError::Stale) => None,
                    Err(ReplaceError::Io(e)) => Some(e),
                }
            };
            if let Some(e) = failed {
                trouble.suffer(e)?;
            }
            let found = loop {
                match read_session(bucket.as_ref(), &self.root, &self.node, self.session) {
                    Ok(found) => break found,
                    Err(e) => trouble.suffer(e)?,
                }
            };
            trouble.over();
            match tried(&mut beats, found, dead) {
                Tried::Ended => return Ok(false),
                Tried::InUse => return Err(self.in_use()),
                Tried::Again(now, seen) => (object, version) = (now, seen),
                Tried::Ours(t0) => {
                    self.has_gone_on(&object, beats, Some(t0));
                    // Once more, for a confirmation as of now.
                    let mut trouble = Trouble::new(self);
                    while let Err(e) = self.beat(Say::Live) {
                        trouble.suffer(e)?;
                    }
                    return Ok(true);
                }
            }
        }
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("the session object of node {} kept changing", self.node),
        ))
    }

    fn has_gone_on(&mut self, before: &SessionObject, beats: Beats, t0: Option<Stamp>) {
        (self.repeat, self.more) = (before.synced, before.more.clone());
        let now = Instant::now();
        // What is no UUID is from a build whose volumes nobody can open any more.
        let volumes = before
            .volumes
            .iter()
            .filter_map(|v| VolumeId::parse(v).ok());
        let left = volumes.map(|v| (v, now)).collect();
        self.list.get_mut().unwrap().left = left;
        *self.beats.get_mut().unwrap() = beats;
        t0.into_iter().for_each(|t0| self.confirmed.confirm(t0));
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
    /// it is silent. Returns the version of the claim that we may replace, what
    /// that session said of the log, and how it came to this. `dir` is the
    /// directory of the log, if it can be used.
    fn wait_for_node_id(
        &self,
        dir: Option<&LogDir>,
    ) -> io::Result<(Option<ETag>, Option<LastBeat>, Begun)> {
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
        // One that cannot be read has nothing that is needed after a clean end.
        let has = |id: &LogId| Ok(dir.is_some_and(|dir| dir.has(id).unwrap_or(false)));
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
                    Some((Some(o), _)) if o.state.is_final() => {
                        Holder::Gone(Some(claim), o.carried(has)?)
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
                Ok(Holder::Gone(claim, last)) => {
                    let how = match (&claim, &watched) {
                        (_, Some(_)) => Begun::AfterWait,
                        (None, None) => Begun::New,
                        (Some(_), None) => Begun::AfterStop,
                    };
                    return Ok((claim, last, how));
                }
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
                    return Ok((Some(claim), None, Begun::AfterWait));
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
        while let Err(e) = self.beat(Say::Live) {
            trouble.suffer(e)?;
        }
        Ok(true)
    }

    /// The first beat.
    fn create(&self) -> io::Result<()> {
        let mut beats = self.beats.lock().unwrap();
        let word = random_word()?;
        let seq = beats.begin(Stamp::now(), word);
        let object = self.object((seq, word), Say::Live, self.repeat).0;
        let version = match self.bucket.put_create_etag(&self.key, object.encode()) {
            Ok(tag) => tag,
            // An earlier try was stored, and its answer was lost.
            Err(CreateError::Exists) => {
                let found =
                    read_session(self.bucket.as_ref(), &self.root, &self.node, self.session);
                return self.accept(beats.found(found?));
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

    pub(crate) fn is_over(&self) -> io::Error {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "the session of node {} was ended by another process",
                self.node
            ),
        )
    }

    pub(crate) fn has_stopped(&self) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("node {} has stopped", self.node),
        )
    }

    /// Replace our last beat by the next one, or by the final one, and confirm
    /// what that shows.
    fn beat(&self, say: Say) -> io::Result<()> {
        if self.is_replaced() {
            return Err(self.is_over());
        }
        if say == Say::Live && self.is_stopped() {
            // A live beat now would take back the last one.
            return Err(self.has_stopped());
        }
        let bucket = self.bucket.as_ref();
        let mut beats = self.beats.lock().unwrap();
        // What our object says, as it is now. True: our last beat is stored.
        let look = |beats: &mut Beats| {
            let found = read_session(bucket, &self.root, &self.node, self.session)?;
            let synced = found.as_ref().and_then(|(o, _)| o.as_ref()?.synced);
            let found = beats.found(found);
            if found == Found::Stopped && say != Say::Live {
                return Ok(true);
            }
            self.accept(found)?;
            if matches!(found, Found::Beat(_)) {
                self.has_named(synced);
            }
            io::Result::Ok(false)
        };
        for _ in 0..3 {
            // The first beat had no answer. Look whether it is there.
            if beats.last.is_none() && look(&mut beats)? {
                return Ok(());
            }
            let last = beats.last.clone().expect("found above");
            // Before the beat is sent: it must not say more than is on the disk.
            let synced = self.log.place_for_beat().or(self.repeat);
            let word = random_word()?;
            let seq = beats.begin(Stamp::now(), word);
            let (object, changes) = self.object((seq, word), say, synced);
            match bucket.put_if_match(&self.key, object.encode(), &last) {
                Ok(version) => {
                    let t0 = beats.stored(version);
                    t0.into_iter().for_each(|t0| self.confirmed.confirm(t0));
                    self.list.lock().unwrap().stored = changes;
                    self.has_named(synced);
                    return Ok(());
                }
                // It may have been stored, or may still be. The next beat finds
                // out.
                Err(ReplaceError::Io(e)) => return Err(e),
                // Once more, for a confirmation as of now.
                Err(ReplaceError::Stale) => {
                    if look(&mut beats)? {
                        return Ok(());
                    }
                }
            }
        }
        Err(io::Error::other("the session object kept changing"))
    }

    /// A beat with `synced` is known to be stored.
    fn has_named(&self, synced: Option<LastBeat>) {
        match synced {
            Some(place) if synced != self.repeat => self.log.beat_stored(&place),
            _ => {}
        }
    }

    /// Draw the conclusion from what our object says.
    fn accept(&self, found: Found) -> io::Result<()> {
        match found {
            Found::Beat(t0) => self.confirmed.confirm(t0),
            Found::Same => {}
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
        for v in volumes.values().flatten().filter_map(Weak::upgrade) {
            v.mark_fenced();
        }
    }

    /// The content of beat `seq` with the random `word`, and how often the list of
    /// volumes had changed.
    fn object(
        &self,
        (seq, word): (u64, u64),
        say: Say,
        synced: Option<LastBeat>,
    ) -> (SessionObject, u64) {
        let volumes = self.volumes.lock().unwrap();
        let held = volumes
            .values()
            .flatten()
            .filter_map(Weak::upgrade)
            .filter(|v| !v.is_fenced());
        let mut volumes: Vec<VolumeId> = held.map(|v| v.vol_id()).collect();
        let list = self.list.lock().unwrap();
        let mut more: BTreeSet<VolumeId> = list.left.keys().copied().collect();
        more.extend(list.intended.keys());
        if !more.is_empty() {
            volumes.iter().for_each(|v| _ = more.remove(v));
        }
        volumes.extend(more);
        let (state, unclean) = match say {
            Say::Live => (
                SessionState::Live,
                self.continued || self.repeats_for_good(),
            ),
            Say::Stopped { unclean } => (SessionState::Stopped, unclean),
        };
        let object = SessionObject {
            volumes: volumes.iter().map(VolumeId::to_string).collect(),
            run: Some(self.run),
            beat: Some(word),
            lock: self.lock.clone(),
            synced,
            unclean,
            more: self.more.clone(),
            ..SessionObject::new(&self.node, self.session, seq, state)
        };
        (object, list.changes)
    }

    /// This process does not use the log that the last beat before it has named.
    fn repeats_for_good(&self) -> bool {
        self.repeat.is_some() && self.log.why_not().is_some()
    }

    /// The volumes of this lease that were fenced since this was last asked. So
    /// nobody has to look at each open volume. One can come twice.
    pub fn take_lost(&self) -> Vec<VolumeId> {
        std::mem::take(&mut *self.confirmed.lost.lock().unwrap())
    }

    /// The log of this node, which its volumes ask whether they may use it.
    pub fn log(&self) -> &Arc<NodeLog> {
        &self.log
    }

    /// The volumes that the process before had and that are not settled yet.
    pub fn left(&self) -> Vec<VolumeId> {
        self.list.lock().unwrap().left.keys().copied().collect()
    }

    /// Put `vol` on the list of the session, and return when a beat with it is
    /// stored: before a takeover manifest for it is sent. Otherwise a crash could
    /// leave a volume that names a session which the next process goes on with,
    /// and that one would not know of it.
    ///
    /// Sends a beat at once. All who ask while one is under way share the next.
    pub(crate) fn intend(&self, vol: VolumeId) -> io::Result<()> {
        let mine = {
            let mut list = self.list.lock().unwrap();
            if list.left.contains_key(&vol) {
                // On every beat, since the first one.
                return Ok(());
            }
            if !list.intended.contains_key(&vol) {
                list.changes += 1;
                let number = list.changes;
                list.intended.insert(vol, number);
            }
            list.intended[&vol]
        };
        let is_stored = || self.list.lock().unwrap().stored >= mine;
        if is_stored() {
            return Ok(());
        }
        let _one = self.round.lock().unwrap();
        if is_stored() {
            return Ok(());
        }
        self.beat(Say::Live)
    }

    /// No takeover manifest of ours for `vol` can arrive any more.
    pub(crate) fn intends_no_more(&self, vol: VolumeId) {
        self.list.lock().unwrap().intended.remove(&vol);
    }

    /// Bound `v`, whose newest manifest names this session, by this lease. No
    /// request: what confirms the session confirms `v`, since nobody takes it
    /// over before the session has ended.
    pub fn add_volume(&self, v: &Arc<ObjectVolume>) {
        v.set_lease(Arc::clone(&self.confirmed));
        // First there, then away here: each beat has it.
        let vol = v.vol_id();
        {
            let mut volumes = self.volumes.lock().unwrap();
            volumes.entry(vol).or_default().push(Arc::downgrade(v));
        }
        {
            let mut list = self.list.lock().unwrap();
            let was_left = list.left.remove(&vol).is_some();
            list.left_changes += u64::from(was_left);
            list.intended.remove(&vol);
        }
        self.refused.lock().unwrap().opened(vol);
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
        self.volumes.lock().unwrap().retain(|_, open| {
            open.retain(|w| w.strong_count() > 0);
            !open.is_empty()
        });
        if let Err(e) = self.beat(Say::Live) {
            if !self.is_replaced() && once_a_minute(&mut self.noted.lock().unwrap()) {
                eprintln!(
                    "node {}: cannot write its session object, and stops serving if that goes \
                     on: {e}",
                    self.node
                );
            }
        }
    }

    /// The end of this process: no more rounds, then a final `stopped`, so that
    /// takers need not wait. Call only after the process stopped serving. Its
    /// volumes are not served any more from here on.
    ///
    /// This promises nothing about their last changes: the log may have some that
    /// the bucket has not, and the object says so. See [`Self::stop_clean`].
    pub fn stop(&self) -> io::Result<()> {
        let _one = self.ends();
        self.say_stopped(true)
    }

    /// [`Self::stop`] for a process whose volumes all have their last change in
    /// the bucket: each that it had open was committed after it stopped serving.
    ///
    /// Not every volume of the log was open. If the log may have changes of one
    /// that the bucket lacks, or was not read yet, this does not say `stopped`, and is
    /// no error: others wait until the session is silent for long enough, and the next
    /// process of this node finds its session and its log again.
    pub fn stop_clean(&self) -> io::Result<()> {
        let _one = self.ends();
        // No volume is open any more, or each has made its last commit.
        self.judge_last_records();
        let log = self.log.current();
        let reading = log.is_none() && self.log.why_not().is_none();
        if reading && self.repeat.is_some() {
            eprintln!(
                "node {}: it stops before its log was read, which may have the last changes of \
                 some volumes. The session stays as it is, so that the next start finds them",
                self.node
            );
            return Ok(());
        }
        let closed = log
            .as_ref()
            .map_or(Ok(()), |log| log.close_within(CLOSE_LIMIT));
        if let Err(e) = &closed {
            eprintln!("node {}: the log was not closed: {e}", self.node);
        }
        let held = log.map_or(Vec::new(), |log| log.held());
        let held = held.into_iter().map(|(v, _)| VolumeId(v));
        let (unknown, mut names): (Vec<_>, Vec<_>) = held.partition(|v| self.is_unknown(*v));
        names.extend(self.refused_ours());
        names.sort_unstable();
        names.dedup();
        if !names.is_empty() {
            let n = names.len();
            names.truncate(5);
            let names: Vec<String> = names.iter().map(VolumeId::to_string).collect();
            eprintln!(
                "node {}: its log may have the last changes of {n} volumes that were not opened: \
                 {}{}. The session stays as it is, so that the next start finds them",
                self.node,
                names.join(", "),
                if n > names.len() { " and others" } else { "" },
            );
            return Ok(());
        }
        self.say_stopped(
            self.continued || self.repeats_for_good() || !unknown.is_empty() || reading,
        )
    }

    fn ends(&self) -> MutexGuard<'_, ()> {
        let one = self.round.lock().unwrap();
        self.stopped.store(true, Ordering::SeqCst);
        // `stopped` must not be true before this is.
        self.confirmed.end();
        one
    }

    fn say_stopped(&self, unclean: bool) -> io::Result<()> {
        let mut failed = Ok(());
        for _ in 0..STOP_TRIES {
            failed = self.beat(Say::Stopped { unclean });
            if failed.is_ok() || self.is_replaced() {
                return Ok(());
            }
        }
        failed
    }
}

/// What a beat says of the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Say {
    Live,
    Stopped { unclean: bool },
}

/// Is the process dead that wrote `object`, if we hold `lock`? It held the same
/// one, and the machine was not started again, so the lock is free only because
/// that process is gone: it never gives the lock up while it lives.
fn proves_dead(object: &SessionObject, lock: &LockFile) -> bool {
    let live = object.state == SessionState::Live && object.run.is_some();
    live && object.lock.as_ref() == Some(lock)
}

/// What became of the tries to go on with a session.
enum Tried {
    /// One was stored. It confirms as of this time, which is when it began.
    Ours(Stamp),
    /// None was stored. Nothing has changed, or a late beat of the dead process
    /// has arrived, which may know a later place of the log: go on from this one.
    Again(SessionObject, ETag),
    /// The session has ended, or nobody can tell what it says.
    Ended,
    /// Another process has the session.
    InUse,
}

/// Judge the object of a session as it is after tries with `beats`. The process
/// with the run `dead` had it before.
fn tried(beats: &mut Beats, found: Option<FoundSession>, dead: Option<u64>) -> Tried {
    let (now, version) = match found.clone() {
        Some((Some(now), version)) if !now.state.is_final() => (now, version),
        _ => return Tried::Ended,
    };
    match beats.found(found) {
        Found::Beat(t0) => Tried::Ours(t0),
        _ if now.run == dead => Tried::Again(now, version),
        _ => Tried::InUse,
    }
}

/// As a log or a volume is named for an operator.
pub(crate) fn hex_id(id: &[u8; 16]) -> String {
    format!("{:032x}", u128::from_be_bytes(*id))
}

/// Reads the log of the node, and ends once a beat names it.
fn read_log(
    dir: LogDir,
    last: Option<LastBeat>,
    notify: Arc<dyn LogNotify>,
    log: &NodeLog,
    lease: &Weak<NodeLease>,
) {
    let read = dir.recover(last, notify);
    let local = match read {
        Ok((local, found)) => {
            match found.verdict {
                LogVerdict::New | LogVerdict::Whole => {}
                v => eprintln!("the log of this node may lack changes that were confirmed: {v}"),
            }
            let local = Arc::new(local);
            log.was_read(Ok(Arc::clone(&local)));
            local
        }
        Err(e) => {
            eprintln!("the log of this node cannot be used: {e}");
            return log.was_read(Err(e.to_string()));
        }
    };
    loop {
        match local.start_frame() {
            Ok(true) => break,
            // A commit may make space.
            Ok(false) => {}
            Err(e) => return eprintln!("the log of this node cannot be used: {e}"),
        }
        let Some(lease) = lease.upgrade() else { return };
        let pause = lease.policy.interval;
        if lease.is_stopped() {
            return;
        }
        drop(lease);
        std::thread::sleep(pause);
    }
    // Its answer makes the log ready. If there is none, a later beat does.
    if let Some(lease) = lease.upgrade() {
        lease.round();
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
    /// The manifest names our session. This process has the volume, or had it a
    /// moment ago, or the one before had it, whose session this one goes on with.
    Ours,
    /// The manifest names this node as successor (a planned move).
    Successor,
    /// No manifest names a session: only tools have had it.
    NoSession,
    /// The owner stopped cleanly.
    Stopped,
    /// It stopped, but did not promise that everything is in the bucket.
    Unclean,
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
            Free::Unclean => "owner stopped, but not cleanly",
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
pub(crate) fn is_temporary(e: &io::Error) -> bool {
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
    match why_free(Some(object.as_ref())) {
        Some(why) => Verdict::Free(why),
        None if watch.is_due(policy) => Verdict::Due,
        None => Verdict::Wait,
    }
}

/// Why the volumes of a session with this object are free. None: they are not.
/// The object may be missing, and one that is there may not be readable.
pub(crate) fn why_free(object: Option<Option<&SessionObject>>) -> Option<Free> {
    match object {
        None => Some(Free::Missing),
        Some(None) => None,
        Some(Some(o)) => match o.state {
            SessionState::Stopped if o.ended_clean() => Some(Free::Stopped),
            SessionState::Stopped => Some(Free::Unclean),
            SessionState::Broken => Some(Free::Broken),
            SessionState::Live => None,
        },
    }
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
    vol: VolumeId,
    lease: &'a NodeLease,
    seen: Option<Seen>,
    /// The generation that [`Self::can_open`] opened.
    opened: Option<u64>,
    /// Our takeover manifest was sent for the generation after this one, and
    /// nobody knows what became of it.
    sent: Option<u64>,
    /// The records behind this mark are gone from this one on: they were released in
    /// this process, or the operator gives them up.
    gone: Option<(LogMark, u64)>,
    /// How long to wait before the next try, after a takeover that was of no use.
    pause: Duration,
    /// When trouble with the store was last reported.
    noted: Option<Instant>,
}

/// An opened volume, and the lock that keeps others away from it.
type Opened = (Fs, Arc<ObjectVolume>, VolumeLock);

/// Why a volume was not opened.
enum Failed {
    /// Look again, now.
    Again,
    Because(FsError),
}

fn no_longer(vol: VolumeId) -> io::Error {
    io::Error::other(format!("volume {vol} is not to be opened any more"))
}

impl<'a> Waiter<'a> {
    fn new(
        bucket: &'a Arc<dyn Bucket>,
        root: &'a str,
        vol: VolumeId,
        lease: &'a NodeLease,
    ) -> Result<Self, FsError> {
        let keys = VolumeKeys::new(root, vol).map_err(io_err)?;
        Ok(Self {
            bucket,
            log: ManifestLog::in_bucket(Arc::clone(bucket), &keys),
            root,
            vol,
            lease,
            seen: None,
            opened: None,
            sent: None,
            gone: None,
            pause: Duration::ZERO,
            noted: None,
        })
    }

    fn pause(&self) {
        let step = (self.lease.policy.interval / 2).max(Duration::from_millis(10));
        let end = Instant::now() + self.pause.max(step);
        while !self.lease.is_stopped() && !self.lease.is_replaced() {
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            std::thread::sleep(left.min(step));
        }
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

    /// The newest manifest. An error if it is not of this volume
    /// ([`ManifestLog`]), or if this build cannot write it: before anything is
    /// written.
    fn head(&self) -> Result<Manifest, FsError> {
        let head = self.log.head(0).map_err(io_err)?;
        let head = head.ok_or(FsError::NotFound)?;
        if !head.writable {
            return Err(wrong_format());
        }
        not_a_branch(&head)?;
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

    /// What becomes of the mark of `head`, which we may take over because of `why`.
    /// Waits until the log of this node is read, if it has to. An error if the
    /// volume stays closed.
    fn fate(&self, head: &Manifest, why: Free) -> io::Result<MarkFate> {
        let lease = self.lease;
        let Some(mark) = &head.log else {
            return Ok(MarkFate::NoMark);
        };
        if let Some(said) = lease.does_not_fit(self.vol, mark) {
            return Err(invalid(said));
        }
        let mut no_log = None;
        let holds = |id: &LogId| match lease.log.wait_recovered() {
            Ok(log) => {
                let holds = Holds::of(&log, id);
                no_log = Some(format!(
                    "the log here is another one, {}",
                    hex_id(&log.id())
                ));
                holds
            }
            Err(why) => {
                no_log = Some(why);
                Holds::No
            }
        };
        match MarkFate::of(head, why, lease.node(), holds) {
            // Some records of a sound log are gone all the same.
            Some(MarkFate::Keep) if self.gone.is_some_and(|(gone, _)| gone == *mark) => {
                Ok(MarkFate::KeepAndLost)
            }
            Some(fate) => Ok(fate),
            None if lease.accepts(self.vol) => Ok(MarkFate::Lost),
            // There is a log, and only the one before it has vanished.
            None if lease.may_vanish && lease.log.why_not().is_none() => Ok(MarkFate::Lost),
            None => {
                let why = no_log.expect("it was asked");
                Err(invalid(lease.refuse(head, mark, why)))
            }
        }
    }

    /// Take the volume over from generation `gen`, which is free because of `why`,
    /// and replay what the log of this node has. The caller keeps the lock of the
    /// volume until it is on the list of those that are open, or given away. `still`
    /// is asked under this lock, right before the takeover manifest is sent.
    ///
    /// The lock comes before the last look at the newest manifest. Another thread of
    /// this process may have taken the volume over from `gen` and given it away
    /// while we waited for the lock. Its takeover manifest has the same bytes as ours,
    /// so the bucket would tell us that ours is stored.
    fn open(&mut self, gen: u64, why: Free, still: &dyn Fn() -> bool) -> Result<Opened, Failed> {
        let (lease, vol) = (self.lease, self.vol);
        let lock = lease.log.lock_volume(vol.0);
        if !still() {
            return Err(Failed::Because(io_err(no_longer(vol))));
        }
        let (mut mark, mut sent, mut lost) = (None, false, false);
        let fate = |head: &Manifest| {
            let fate = self.fate(head, why)?;
            lease.intend(vol)?;
            if lease.is_stopped() {
                return Err(lease.has_stopped());
            }
            if !still() {
                return Err(no_longer(vol));
            }
            if matches!(fate, MarkFate::Keep | MarkFate::KeepAndLost) {
                mark = head.log.map(|mark| (mark, fate));
            }
            sent = true;
            lost = matches!(fate, MarkFate::Lost | MarkFate::KeepAndLost);
            Ok(fate)
        };
        let me = (lease.node(), lease.session());
        let bucket = Arc::clone(self.bucket);
        let opened = open_volume_with(bucket, self.root, vol, me, Base::Only(gen), fate);
        let opened = opened.map_err(Failed::Because).and_then(|(mut fs, sink)| {
            if let Some((mark, fate)) = mark {
                self.replay(&mut fs, &sink, &mark, fate)?;
            }
            Ok((fs, sink))
        });
        match opened {
            Ok((fs, sink)) => {
                lease.losses.fetch_add(u64::from(lost), Ordering::SeqCst);
                if let Some(name) = lease.junction_of(vol).filter(|_| lost) {
                    // Behind the line about the loss, which has only the uuid.
                    eprintln!("volume {vol}: it is /{name} in the cluster");
                }
                lease.replayed.fetch_add(sink.replayed(), Ordering::SeqCst);
                let asked = lease.accepts_one(vol) || (lease.accept.all && lease.only.is_some());
                if asked && !lost {
                    eprintln!("volume {vol}: nothing is lost, so there was nothing to accept");
                }
                Ok((fs, sink, lock))
            }
            Err(e) => {
                if sent && !matches!(e, Failed::Because(FsError::Fenced)) {
                    self.sent = Some(gen);
                    // The next try has an epoch of its own.
                    let pause = (self.pause * 2).max(self.lease.policy.interval / 2);
                    self.pause = pause.min(MOST_PAUSE);
                }
                Err(e)
            }
        }
    }

    /// Repeat the changes behind `mark`, the mark of the manifest before ours.
    fn replay(
        &mut self,
        fs: &mut Fs,
        sink: &ObjectVolume,
        mark: &LogMark,
        fate: MarkFate,
    ) -> Result<(), Failed> {
        let head = sink.last_manifest();
        let end = match self.gone {
            Some((gone, from)) if gone == *mark => from,
            _ => u64::MAX,
        };
        let log = self.lease.log.wait_recovered();
        let log = log.map_err(|e| Failed::Because(io_err(io::Error::other(e))))?;
        fs.begin_replay(LogPosition {
            seq: mark.seq,
            change: mark.change,
        })
        .map_err(Failed::Because)?;
        let (mut failed, mut next, mut bytes) = (None, Vec::new(), 0);
        let mut repeat = |records: &[(u64, Vec<u8>)]| {
            fs.read_for_replay(records);
            failed = records.iter().find_map(|(seq, raw)| {
                let done = fs.replay(*seq, raw);
                done.err().map(|e| (*seq, e))
            });
            failed.is_none()
        };
        let mut goes_on = true;
        let mut each = |seq: u64, raw: &[u8]| {
            if seq >= end {
                return false;
            }
            bytes += raw.len();
            next.push((seq, raw.to_vec()));
            if next.len() < REPLAY_RECORDS && bytes < REPLAY_BYTES {
                return true;
            }
            goes_on = repeat(&next);
            bytes = 0;
            next.clear();
            goes_on
        };
        let read = log.read(head.uuid, mark.log, mark.epoch, mark.seq + 1, &mut each);
        if goes_on {
            repeat(&next);
        }
        let lost = fate == MarkFate::KeepAndLost;
        let last = match (failed, read) {
            (Some((_, e @ FsError::Store(StoreError::Io(_)))), _) => {
                return Err(Failed::Because(e))
            }
            (Some((seq, e @ FsError::IncompatibleFeature(_))), _) => {
                let what = "in the log of this node is of a newer build, so start that one";
                return Err(self.cannot_replay(&head, mark, seq, format!("{what} ({e})")));
            }
            (Some((seq, e)), _) => {
                let what = "in the log of this node does not fit the volume";
                return Err(self.cannot_replay(&head, mark, seq, format!("{what}: {e}")));
            }
            (None, Ok(last)) => last.unwrap_or(mark.seq),
            (None, Err(ReadError::Released)) if lost => mark.seq,
            (None, Err(ReadError::Released)) => {
                self.gone = Some((*mark, mark.seq + 1));
                return Err(Failed::Again);
            }
            (None, Err(e)) => {
                let why = format!("{e}; a new start reads it again");
                let said = self.lease.refuse_record(&head, mark, why);
                return Err(Failed::Because(io_err(invalid(said))));
            }
        };
        let its = |f: &OldRecords| (f.log, f.epoch) == (mark.log, mark.epoch) && f.last_seq > last;
        if !lost && log.old_records_of(&head.uuid).iter().any(its) {
            let what = "is missing in the log of this node, which has later ones".to_string();
            return Err(self.cannot_replay(&head, mark, last + 1, what));
        }
        let records = fs.end_replay().map_err(Failed::Because)?;
        sink.replay_ended(log, records);
        Ok(())
    }

    /// Nobody can repeat the change `seq` and those after it. Without them the volume
    /// is opened only if the operator says so, and then with another takeover.
    fn cannot_replay(&mut self, head: &Manifest, mark: &LogMark, seq: u64, what: String) -> Failed {
        let (lease, why) = (self.lease, format!("change {seq} {what}"));
        if lease.accepts(self.vol) {
            eprintln!(
                "volume {}: {why}. It is given up, with all after it",
                self.vol
            );
            self.gone = Some((*mark, seq));
            return Failed::Again;
        }
        Failed::Because(io_err(invalid(lease.refuse_record(head, mark, why))))
    }

    /// One look at the volume, and the next step if its owner is silent.
    fn look(&mut self, note: &mut impl FnMut(&str)) -> Result<Look, FsError> {
        // The manifest first. Nobody else can take the volume without writing
        // another one, and the session it names cannot come back.
        let head = self.head()?;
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
                // An error if we must not take it: before a session is broken for
                // it.
                self.fate(&head, Free::Broken).map_err(io_err)?;
                let seen = self.seen.as_ref().expect("set above");
                let (node, session) = seen.owner.as_ref().expect("judged above");
                let (object, version) = found.as_ref().expect("seen for W");
                let (watched, by) = ((object.as_ref(), version), (lease.node(), lease.session()));
                break_session(bucket, self.root, node, *session, watched, by).map_err(io_err)?;
                // Whatever came of it, the next look finds it.
                Ok(Look::Again)
            }
        }
    }

    /// See [`acquire_volume_unless`].
    fn acquire(
        &mut self,
        mut note: impl FnMut(&str),
        mut cancel: impl FnMut() -> bool,
    ) -> Result<Option<(Fs, Arc<ObjectVolume>, Free)>, FsError> {
        let (lease, vol) = (self.lease, self.vol);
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
            match self.look(&mut note) {
                Ok(Look::Again) => continue,
                Ok(Look::Wait) => {
                    // Perhaps another node was faster. The controller leaves a
                    // volume with the one live node that lists it.
                    if !self.may_be_ours() {
                        lease.intends_no_more(vol);
                    }
                }
                Err(e) => self.trouble(e, &mut note)?,
                Ok(Look::Free(gen, why)) => match self.can_open(gen) {
                    // The head has moved on.
                    Ok(false) => continue,
                    Err(e) => self.trouble(e, &mut note)?,
                    Ok(true) => match self.open(gen, why, &|| true) {
                        Ok((fs, sink, lock)) => {
                            lease.add_volume(&sink);
                            drop(lock);
                            if !sink.is_fenced() {
                                let owner = self.seen.as_ref().and_then(|s| s.owner.as_ref());
                                if owner.is_some_and(|(node, _)| node == lease.node()) {
                                    sink.set_was_here();
                                }
                                return Ok(Some((fs, sink, why)));
                            }
                            // Our session has ended meanwhile.
                            continue;
                        }
                        Err(_) if lease.is_replaced() || lease.is_stopped() => continue,
                        Err(Failed::Again) => continue,
                        Err(Failed::Because(FsError::Fenced)) => {
                            let taken = gen + 1;
                            note(&format!(
                                "volume {vol}: somebody else took generation {taken} first"
                            ));
                            continue;
                        }
                        Err(Failed::Because(e)) => self.trouble(e, &mut note)?,
                    },
                },
            }
            if !self.may_still_arrive() && cancel() {
                return Ok(None);
            }
            self.pause();
        }
    }

    /// Our takeover manifest is stored, or may still be. Once another one has its
    /// place, ours cannot arrive any more.
    fn may_still_arrive(&self) -> bool {
        let newest = self.seen.as_ref().map(|s| s.generation);
        self.sent.is_some_and(|gen| newest.is_none_or(|n| n <= gen))
    }

    /// Does the newest manifest name our session, or may it soon?
    fn may_be_ours(&self) -> bool {
        let (node, session) = (self.lease.node(), self.lease.session());
        let owner = self.seen.as_ref().and_then(|s| s.owner.as_ref());
        self.may_still_arrive() || owner.is_some_and(|o| (o.0.as_str(), o.1) == (node, session))
    }

    /// The volume was not opened.
    fn gives_up(&self) {
        match self.may_be_ours() {
            true => self.lease.leaves(self.vol),
            false => self.lease.intends_no_more(self.vol),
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
    vol: VolumeId,
    lease: &NodeLease,
    note: impl FnMut(&str),
) -> Result<(Fs, Arc<ObjectVolume>, Free), FsError> {
    acquire_volume_unless(bucket, root, vol, lease, note, || false)
        .map(|r| r.expect("never cancelled"))
}

/// [`acquire_volume`], giving up (`Ok(None)`) while waiting once `cancel` says
/// so (the volume was assigned elsewhere meanwhile).
///
/// Once a takeover manifest of ours may be stored, `cancel` is not asked any
/// more: giving up then would leave a volume whose owner is alive and does not
/// serve it.
pub fn acquire_volume_unless(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    vol: VolumeId,
    lease: &NodeLease,
    note: impl FnMut(&str),
    cancel: impl FnMut() -> bool,
) -> Result<Option<(Fs, Arc<ObjectVolume>, Free)>, FsError> {
    let mut waiter = Waiter::new(bucket, root, vol, lease)?;
    let taken = waiter.acquire(note, cancel);
    if !matches!(taken, Ok(Some(_))) {
        waiter.gives_up();
    }
    taken
}

/// Take `vol` over now, for an operator who knows that its owner is gone: break
/// the owner's session without watching it. An owner that runs after all loses
/// all its volumes with its next beat, and may answer reads until then, for
/// less than `T`.
///
/// If the log of another node may hold newer changes, this is an error before
/// anything is written, unless `accept_loss`.
pub fn force_volume(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    vol: VolumeId,
    lease: &NodeLease,
    accept_loss: bool,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    let mut waiter = Waiter::new(bucket, root, vol, lease)?;
    let taken = force(&mut waiter, accept_loss);
    if taken.is_err() {
        waiter.gives_up();
    }
    taken
}

fn force(waiter: &mut Waiter, accept_loss: bool) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    let (lease, root) = (waiter.lease, waiter.root);
    // A running owner can beat or commit between two of our steps.
    for _ in 0..FORCE_TRIES {
        let head = waiter.head()?;
        let owner = waiter.owner_of(&head).map_err(io_err)?;
        let ours = (lease.node().to_string(), lease.session());
        let (bucket, mut lives, mut why) = (lease.bucket.as_ref(), None, Free::NoSession);
        if let Some((node, session)) = owner {
            if (&node, session) == (&ours.0, ours.1) {
                why = Free::Ours;
            } else {
                let found = read_session(bucket, root, &node, session).map_err(io_err)?;
                why = why_free(found.as_ref().map(|(o, _)| o.as_ref())).unwrap_or(Free::Broken);
                let ended =
                    |o: &Option<SessionObject>| o.as_ref().is_some_and(|o| o.state.is_final());
                lives = found.filter(|(o, _)| !ended(o)).map(|f| (node, session, f));
            }
        }
        // Before the session of the owner is broken.
        let fate = waiter.fate(&head, why).map_err(io_err)?;
        if fate == MarkFate::Lost && !(accept_loss || lease.accepts(waiter.vol)) {
            MarkFate::refuse(&head, "give --accept-log-loss too, and lose them").map_err(io_err)?;
        }
        if let Some((node, session, (object, version))) = lives {
            let (watched, by) = ((object.as_ref(), &version), (ours.0.as_str(), ours.1));
            let done = break_session(bucket, root, &node, session, watched, by);
            if done.map_err(io_err)? == Break::Changed {
                continue;
            }
        }
        if waiter.can_open(head.generation)? {
            match waiter.open(head.generation, why, &|| true) {
                Ok((fs, sink, _lock)) => {
                    lease.add_volume(&sink);
                    return Ok((fs, sink));
                }
                Err(Failed::Again | Failed::Because(FsError::Fenced)) => {}
                Err(Failed::Because(e)) => return Err(e),
            }
        }
    }
    Err(FsError::Fenced)
}

/// A replay reads from the store for so many records at a time, and for so many bytes of
/// them.
const REPLAY_RECORDS: usize = 1024;
const REPLAY_BYTES: usize = 8 << 20;

/// How often [`force_volume`] tries.
const FORCE_TRIES: usize = 10;

mod left;
pub use left::{Given, Refusal};
use left::{OldRecords as OldRecordsOfLog, Refused};

#[cfg(test)]
mod model;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::test_id;

    /// An operator names the volume of a server as in its address, or by its UUID.
    #[test]
    fn a_loss_is_accepted_by_name_or_uuid() {
        let (v, w) = (test_id("v"), test_id("w"));
        let of = |name: &str| {
            let volumes = vec!["other".into(), name.to_string()];
            let it = AcceptLoss {
                all: false,
                volumes,
            };
            it.of_one("home", v)
        };
        let loud = v.to_string().to_uppercase();
        let dashes = format!("{}-{}", &loud[..8], &loud[8..]);
        for name in ["home", &v.to_string(), &dashes] {
            assert!(of(name).has_uuid(v) && !of(name).has_uuid(w), "{name}");
        }
        assert!(!of("v").has_uuid(v) && of(&w.to_string()).has_uuid(w));
    }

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

    /// A beat says what will be taken before the manifest is sent, and all who ask
    /// at once share a few of them.
    #[test]
    fn volumes_are_listed_before_they_are_taken() {
        let faults = Arc::new(crate::FaultBucket::new(Arc::new(
            crate::MemObjectStore::new(),
        )));
        let store: Arc<dyn Bucket> = faults.clone();
        let hour = Duration::from_secs(3600);
        let policy = LivenessPolicy {
            interval: hour,
            stale_after: hour,
            margin: hour,
        };
        let lease = NodeLease::start(store.clone(), "r", "n", policy).unwrap();
        let listed = || {
            let found = read_session(&*store, "r", "n", lease.session()).unwrap();
            found.unwrap().0.unwrap().volumes
        };
        let beats = || faults.calls(crate::BucketOp::PutIfMatch);
        // A beat that waits, so that the others all come while it is under way.
        let before = beats();
        let one = lease.round.lock().unwrap();
        std::thread::scope(|s| {
            for i in 0..100 {
                let (lease, listed) = (&lease, &listed);
                s.spawn(move || {
                    let vol = test_id(&format!("v{i:02}"));
                    lease.intend(vol).unwrap();
                    assert!(listed().contains(&vol.to_string()));
                });
            }
            while lease.list.lock().unwrap().changes < 100 {
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(one);
        });
        assert_eq!(beats() - before, 1);
        lease.intend(test_id("v07")).unwrap();
        assert_eq!(beats() - before, 1, "it is there");

        // No answer: the next beat has it again, and only then it may be taken.
        faults.fail_nth(
            crate::BucketOp::PutIfMatch,
            "session",
            1,
            crate::Fault::Before,
        );
        let w = test_id("w");
        lease.intend(w).unwrap_err();
        assert!(!listed().contains(&w.to_string()));
        lease.intend(w).unwrap();
        assert!(listed().contains(&w.to_string()));
        lease.intends_no_more(w);
        lease.round();
        assert!(!listed().contains(&w.to_string()));
    }

    /// A node that lost a takeover waits for the winner, and does not list the volume
    /// meanwhile.
    #[test]
    fn a_node_that_waits_for_an_owner_does_not_list_its_volume() {
        let store: Arc<dyn Bucket> = Arc::new(crate::MemObjectStore::new());
        let vol = test_id("v");
        crate::create_volume(Arc::clone(&store), "r", vol, "mkfs", 4096).unwrap();
        let hour = Duration::from_secs(3600);
        let policy = LivenessPolicy {
            interval: Duration::from_millis(1),
            stale_after: hour,
            margin: hour,
        };
        let start = |node, policy| NodeLease::start(Arc::clone(&store), "r", node, policy).unwrap();
        let (winner, loser) = (start("n1", policy.clone()), start("n2", policy));
        let _owned = acquire_volume(&store, "r", vol, &winner, |_| {}).unwrap();
        loser.intend(vol).unwrap();
        let listed = || {
            let found = read_session(&*store, "r", "n2", loser.session()).unwrap();
            !found.unwrap().0.unwrap().volumes.is_empty()
        };
        assert!(listed());
        // Asked each time before it waits.
        let mut looks = 0;
        let gave_up = || {
            loser.round();
            looks += 1;
            !listed() || looks == 100
        };
        let taken = acquire_volume_unless(&store, "r", vol, &loser, |_| {}, gave_up).unwrap();
        assert!(taken.is_none() && !listed() && looks < 100);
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
            let object = state.map(|state| SessionObject {
                run: Some(1),
                ..SessionObject::new("p", 1, 1, state)
            });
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

    /// A beat confirms as of its own start, whenever it is found, and only if it is
    /// known by its word.
    #[test]
    fn a_found_beat_confirms_as_of_its_start() {
        let start = Stamp::now();
        let at = |secs| start.plus(Duration::from_secs(secs));
        let with = |word, state| {
            let object = SessionObject {
                beat: word,
                ..SessionObject::new("p", 1, 2, state)
            };
            Some((Some(object), tag(word.unwrap_or(0))))
        };
        let live = |word| with(Some(word), SessionState::Live);
        let mut b = Beats::default();
        for secs in 0..3 {
            assert_eq!(b.begin(at(secs), 100 + secs), secs + 1);
        }
        assert_eq!(b.found(live(101)), Found::Beat(at(1)));
        // Not once more, and the first can never have been stored after it.
        assert_eq!(b.found(live(101)), Found::Same);
        assert_eq!(b.found(live(100)), Found::Over);
        assert_eq!(b.found(live(102)), Found::Beat(at(2)));
        b.begin(at(5), 103);
        assert_eq!(b.stored(tag(4)), Some(at(5)));
        assert!(b.unresolved.is_empty());
        assert_eq!(b.found(None), Found::Over);
        b.begin(at(6), 104);
        // Nothing but the word counts, and nobody but us says `stopped`.
        let last = b.last.clone();
        assert_eq!(b.found(live(7)), Found::Over);
        assert_eq!(b.found(with(None, SessionState::Live)), Found::Over);
        assert_eq!(b.found(with(Some(7), SessionState::Stopped)), Found::Over);
        assert_eq!(b.found(with(Some(104), SessionState::Broken)), Found::Over);
        assert_eq!(b.last, last, "the next beat does not replace it");
        let stopped = with(Some(104), SessionState::Stopped);
        assert_eq!(b.found(stopped), Found::Stopped);
        // An outage does not fill the memory.
        for secs in 0..2000 {
            b.begin(at(secs), 1000 + secs);
        }
        assert_eq!(b.unresolved.len(), MAX_UNRESOLVED);
        assert_eq!(b.found(live(1000)), Found::Over);
        assert_eq!(b.found(live(2500)), Found::Beat(at(1500)));
    }
}
