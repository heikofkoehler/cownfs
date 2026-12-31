//! Node heartbeats, the stale-read bound and waiting for a dead owner
//! (plan step 3a; design "Ownership and fencing" and "Crash handling").
//!
//! Fencing (a replaced owner's next commit fails) needs no clocks. What
//! it does not cover is reads: a replaced owner could keep answering
//! from memory. So:
//!
//! - Every node overwrites `cluster/nodes/<node>` each heartbeat
//!   interval. No two beats have the same content (a sequence number), and
//!   each is sent once, so an old content never comes back. Two processes
//!   never both beat under one node ID (see below).
//! - A **liveness round** starts at `t0`, writes the heartbeat, and only
//!   when that has succeeded checks that each volume the node owns still
//!   has no newer generation. The volumes that pass count as confirmed at
//!   `t0`.
//! - An owner serves a volume only within `T` (`stale_after`) of its
//!   last confirmation.
//! - A taker takes a volume over only after the owner's heartbeat has
//!   not changed for `W` = `T + margin`, measured on the taker's own clock
//!   from when it first saw that content to when it sent its last read.
//! - After its takeover manifest the taker reads the heartbeat again. If it
//!   changed, the taker waits another `W` before it serves.
//!
//! Only clock *rates* matter (the margin absorbs drift), never
//! synchronized time. The owner looks at the wall clock as well, but only to
//! stop serving earlier: the monotonic one can stand still while a machine
//! sleeps.
//!
//! # Why no two owners serve
//!
//! When a node starts to serve an epoch, no owner of an earlier epoch still
//! serves. Take an owner P that confirms itself with the beat B, and a taker
//! Q that reads the heartbeat for the last time (J), creates its manifest
//! (C), and reads the heartbeat again.
//!
//! - P's check comes after C: it finds Q's manifest, and P is fenced.
//! - P's check comes before C. B came before the check, so before C too.
//!   - B came after J: the second read shows it, and Q waits `W` after C.
//!     P's `t0` is before C, so P has stopped by then.
//!   - B came before J: J showed content that had not changed for `W`, so B
//!     is at least that old, and P has stopped.
//!
//! Each half alone leaves a gap. If the check came before the beat, both
//! could be on either side of C and of the second read. Without the second
//! read, Q would not notice a beat between J and C.
//!
//! Q may also die between C and serving, before it did its part. The next
//! taker sees that from the manifests: the newest one is a takeover that
//! nothing followed. Then it waits `W` from when it first saw that epoch,
//! unless the heartbeat says that the owner before it has stopped
//! ([`Waiter::is_settled`]). By then any earlier owner has stopped, because
//! its last check came before C.
//!
//! # One process per node ID
//!
//! A process has a random **session**. Its heartbeat and the takeover
//! manifests it writes name the session, so a volume belongs to a process and
//! not to whoever runs under the same node ID later.
//!
//! Every heartbeat replaces exactly the version this process wrote before
//! (`If-Match`). [`NodeLease::start`] replaces the heartbeat of another
//! session only if that says `stopped`, or has not changed for `W`; if it
//! keeps changing, the ID is in use and the start fails. So:
//!
//! 1. The object goes from one session to the next only when the earlier one
//!    has stopped, or has been still for `W`. After that no beat of the
//!    earlier session can succeed: contents never repeat, so neither do ETags.
//!    The next round of that process finds the other session, gives up its
//!    volumes for good and says so ([`NodeLease::is_replaced`]).
//! 2. A round confirms volumes only as of a time before a beat that replaced
//!    this session's own version. If the reply of a beat was lost, the next
//!    round finds that version by its session, and beats again before it
//!    confirms anything.
//! 3. A manifest names a session only after a beat of it succeeded, and takers
//!    read the manifest first. So the heartbeat they then read is from that
//!    session or from a later one, never from one before it.
//!
//! A heartbeat marked `guarded` says that every session which wrote the object
//! before had stopped serving and cannot write any more. A process may say so
//! at once if it replaced a heartbeat that was still for `W`, or a stopped one
//! that said it. A process that found no object cannot know (somebody may have
//! deleted it while its node ran), and says it `W` after its first beat.
//!
//! # When a volume is free
//!
//! The manifest names the owner and its session, or session 0 if a tool wrote
//! it, which never serves. The taker reads the owner's heartbeat. The volume
//! is free
//!
//! - at once if the manifest names this very process, or names this node as
//!   `successor` (a planned move): the owner stopped serving before it wrote
//!   that;
//! - at once if the heartbeat names the session as `stopped`. A process
//!   writes that after it stopped serving;
//! - at once if the heartbeat is `guarded` and names another session: by 3.
//!   that one is later;
//! - after `W` in which no look at the heartbeat found the session (not
//!   `guarded`, or no object). The session's last beat came before the first
//!   of these looks;
//! - after `W` in which the heartbeat did not change;
//! - if two beats of the session do not list the volume. The process does not
//!   hold it. One is not enough: a beat can arrive late, from before the
//!   process got the volume;
//! - at once if a tool wrote the manifest and the owner has no heartbeat
//!   (mkfs), or this node is named.
//!
//! A node that restarts judges the process it was before by the same rules.
//! After a crash it waits `W` before its first beat, and then takes its volume
//! at once.
//!
//! # Two processes with one node ID
//!
//! - Both start at once: one creates or replaces the heartbeat. The other sees
//!   it beat twice and fails.
//! - One starts while the other runs: the same. It never wrote anything, so
//!   it cannot stop the first one either.
//! - A late beat, or a late `stopped`, of a process that was replaced: refused
//!   by the store. If it arrives before the new process wrote, the new one sees
//!   a change and starts its wait again.
//! - A process sleeps, is replaced and wakes up: its confirmation is older
//!   than `T`, so it serves nothing, and its next beat finds the other session.
//!   Until its volume is taken over it can still commit; the taker then loses
//!   the race for that generation and looks again. After that it is fenced.
//! - Two takeovers under one node name differ by the session, so only one of
//!   them creates the next manifest.
//!
//! # A store without `If-Match`
//!
//! Then a process reads the heartbeat before it writes, and never claims to be
//! `guarded`. A beat that was under way can overwrite the one of the next
//! process. It then finds the other session and gives up, takers find the old
//! session again, and their `W` starts over. In rare orders both processes give
//! up.
//!
//! What remains there: a taker that polls sees only samples. Two processes
//! whose reads and writes interleave exactly between its looks could both go
//! on beating, and it would see only one of them. The reads of the other could
//! then be stale; no write is lost.

use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError};
use churnfs_core::store::StoreError;

use crate::bucket::{CreateError, ETag, Fetched, ReplaceError};
use crate::keys::{ClusterKeys, VolumeKeys};
use crate::manifest::{Manifest, ManifestLog};
use crate::volume::{once_a_minute, open_volume_as, ObjectVolume, Stamp};
use crate::Bucket;

const HB_MAGIC: &str = "cowhb1";

/// How often [`NodeLease::stop`] tries to write its last heartbeat.
const STOP_TRIES: usize = 3;

/// Timing of heartbeats and takeovers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LivenessPolicy {
    /// Heartbeat (and liveness round) interval.
    pub interval: Duration,
    /// `T`: an owner serves only this long after its last confirmation.
    pub stale_after: Duration,
    /// Added to `T` by a taker: clock-rate drift and request latency.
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
    /// How long a taker waits after the owner's heartbeat last changed.
    pub fn takeover_wait(&self) -> Duration {
        self.stale_after + self.margin
    }

    /// The most a request of a liveness round may take. A round that fails
    /// then leaves time for more rounds before `T` is over.
    fn call_limit(&self) -> Duration {
        self.stale_after / 5
    }

    /// Limits of the store handle for [`NodeLease::start`]. The client must
    /// not repeat requests: takers rely on every heartbeat being sent once,
    /// so that an old one cannot come back.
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

/// One node's heartbeat object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Heartbeat {
    pub node: String,
    /// Random per process, never 0: a restarted node has a new session.
    pub session: u64,
    pub seq: u64,
    /// Written once by a node that stopped cleanly.
    pub stopped: bool,
    /// The volumes this session holds (`None` in a heartbeat from
    /// before the list existed). A live heartbeat that does not list a
    /// volume its manifest names frees it: that process never got to
    /// serve it.
    pub volumes: Option<Vec<String>>,
    /// Every session that wrote this object before had stopped, or stood
    /// still for `W`, and cannot write it any more. Only written together
    /// with a list of volumes.
    pub guarded: bool,
}

impl Heartbeat {
    /// Does it list `vol`? One without a list may hold any volume.
    fn may_hold(&self, vol: &str) -> bool {
        self.volumes
            .as_ref()
            .is_none_or(|v| v.iter().any(|x| x == vol))
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut s = format!(
            "{HB_MAGIC} {} {:016x} {} {}",
            self.node,
            self.session,
            self.seq,
            if self.stopped { "stopped" } else { "live" }
        );
        if let Some(v) = &self.volumes {
            s.push_str(" vols=");
            s.push_str(&v.join(","));
            if self.guarded {
                s.push_str(" guarded");
            }
        }
        s.push('\n');
        s.into_bytes()
    }

    pub fn decode(raw: &[u8]) -> io::Result<Self> {
        let bad = || io::Error::new(io::ErrorKind::InvalidData, "malformed heartbeat");
        let text = std::str::from_utf8(raw).map_err(|_| bad())?;
        let f: Vec<&str> = text.split_whitespace().collect();
        if f.len() < 5 || f[0] != HB_MAGIC {
            return Err(bad());
        }
        let (mut volumes, mut guarded) = (None, false);
        for field in &f[5..] {
            match field.split_once('=') {
                Some(("vols", list)) if volumes.is_none() => {
                    let list = list.split(',').filter(|s| !s.is_empty());
                    volumes = Some(list.map(str::to_string).collect());
                }
                Some(("vols", _)) => return Err(bad()),
                // A later version may say more.
                Some(_) => {}
                None if *field == "guarded" && volumes.is_some() => guarded = true,
                None => return Err(bad()),
            }
        }
        Ok(Self {
            node: f[1].to_string(),
            session: u64::from_str_radix(f[2], 16).map_err(|_| bad())?,
            seq: f[3].parse().map_err(|_| bad())?,
            stopped: match f[4] {
                "live" => false,
                "stopped" => true,
                _ => return Err(bad()),
            },
            volumes,
            guarded,
        })
    }
}

/// What a process knows about its heartbeat object.
#[derive(Default)]
struct Mine {
    /// The newest version we know to be ours. The next beat replaces it.
    last: Option<ETag>,
    /// From when on the beats say `guarded`.
    guarded_from: Option<Instant>,
    /// The store has no conditional writes: read, compare, write.
    plain: bool,
}

/// This node's heartbeat and the liveness rounds of the volumes it owns.
/// Dropping the last handle stops the background thread (without a
/// `stopped` heartbeat: that is [`NodeLease::stop`]).
pub struct NodeLease {
    /// For heartbeats and for the checks of the rounds, and nothing else:
    /// its time limits are short ([`LivenessPolicy::limits`]), too short to
    /// read a large manifest.
    bucket: Arc<dyn Bucket>,
    key: String,
    node: String,
    session: u64,
    seq: AtomicU64,
    policy: LivenessPolicy,
    mine: Mutex<Mine>,
    /// Another process has the node ID now, for good.
    replaced: AtomicBool,
    volumes: Mutex<Vec<Weak<ObjectVolume>>>,
    /// Volumes this process is taking over: listed in its heartbeat
    /// from before its takeover commit, so another taker never reads
    /// the new manifest beside a heartbeat that does not list it.
    acquiring: Mutex<Vec<String>>,
    stopped: AtomicBool,
    round: Mutex<()>,
    /// When a failed heartbeat was last reported.
    noted: Mutex<Option<Instant>>,
    /// Tests switch off one half of the protection of a takeover, to show
    /// that both are needed: check the log before the heartbeat, as was done
    /// once, or do not look at the old owner's heartbeat again.
    #[cfg(test)]
    check_first: AtomicBool,
    #[cfg(test)]
    look_once: AtomicBool,
}

impl NodeLease {
    /// Write the first heartbeat (it must succeed: a node announces
    /// itself before it takes anything over) and start beating.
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
        let key = ClusterKeys::new(root)?.node(node)?;
        let mut session = [0u8; 8];
        {
            use std::io::Read;
            std::fs::File::open("/dev/urandom")?.read_exact(&mut session)?;
        }
        let lease = Arc::new(Self {
            bucket,
            key,
            node: node.to_string(),
            // 0 stands for tools.
            session: u64::from_le_bytes(session).max(1),
            seq: AtomicU64::new(0),
            policy,
            mine: Mutex::default(),
            replaced: AtomicBool::new(false),
            volumes: Mutex::new(Vec::new()),
            acquiring: Mutex::new(Vec::new()),
            stopped: AtomicBool::new(false),
            round: Mutex::new(()),
            noted: Mutex::new(None),
            #[cfg(test)]
            check_first: AtomicBool::new(false),
            #[cfg(test)]
            look_once: AtomicBool::new(false),
        });
        lease.announce()?;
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

    /// This process, as its heartbeat and its manifests name it.
    pub fn session(&self) -> u64 {
        self.session
    }

    /// Does another process have this node ID now? This one then holds no
    /// volume any more, and has to exit.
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

    /// Get hold of the node's heartbeat object: see the module text.
    fn announce(&self) -> io::Result<()> {
        let wait = self.policy.takeover_wait();
        // The heartbeat of another session, and when we first saw it.
        let mut watched: Option<(Vec<u8>, Instant)> = None;
        let mut changed = false;
        let (mut reads, mut writes) = (Trouble::new(self), Trouble::new(self));
        loop {
            let asked = Instant::now();
            let found = match self.read() {
                Ok(found) => found,
                Err(e) => {
                    reads.suffer(e)?;
                    continue;
                }
            };
            reads.over();
            // What we may replace, and whether nobody before us can still
            // serve.
            let (old, guarded) = match found {
                None => (None, false),
                Some((raw, etag)) => match Heartbeat::decode(&raw).ok() {
                    // Our write arrived, only the reply was lost.
                    Some(h) if h.session == self.session => {
                        self.adopt(etag, h.guarded);
                        break;
                    }
                    Some(h) if h.stopped => (Some(etag), h.guarded),
                    _ => match &watched {
                        Some((last, since)) if *last == raw => {
                            if asked.saturating_duration_since(*since) < wait {
                                self.pause();
                                continue;
                            }
                            (Some(etag), true)
                        }
                        seen => {
                            // One change can be a last beat that was still
                            // under way.
                            if seen.is_some() && std::mem::replace(&mut changed, true) {
                                return Err(self.in_use());
                            }
                            if seen.is_none() {
                                eprintln!(
                                    "node {}: an earlier process did not stop cleanly, or still \
                                     runs; waiting {wait:?} to see",
                                    self.node
                                );
                            }
                            watched = Some((raw, Instant::now()));
                            self.pause();
                            continue;
                        }
                    },
                },
            };
            match self.write_first(old, guarded) {
                Ok(true) => break,
                // Somebody else was faster.
                Ok(false) => writes.over(),
                // It may have arrived, or may still do.
                Err(e) => writes.suffer(e)?,
            }
        }
        // Once more: if the object was new, only this beat finds out whether
        // the store has `If-Match`.
        let mut trouble = Trouble::new(self);
        while let Err(e) = self.beat() {
            trouble.suffer(e)?;
        }
        if !self.mine.lock().unwrap().plain {
            return Ok(());
        }
        // Another process may have read the object before we wrote it, and
        // write after us.
        std::thread::sleep(self.policy.interval.min(self.policy.stale_after));
        loop {
            match self.read() {
                Ok(Some((raw, _))) if self.is_mine(&raw) => return Ok(()),
                Ok(_) => return Err(self.in_use()),
                Err(e) => trouble.suffer(e)?,
            }
        }
    }

    /// The first heartbeat: replace the version `old`, or create the object.
    /// `Ok(false)`: it is not what we have read any more.
    fn write_first(&self, old: Option<Option<ETag>>, guarded: bool) -> io::Result<bool> {
        let beat = self.next_beat(false, guarded).encode();
        let r = match &old {
            None => match self.bucket.put_create_etag(&self.key, beat) {
                Err(CreateError::Exists) => return Ok(false),
                Err(CreateError::Io(e)) => Err(e),
                Ok(etag) => Ok(etag),
            },
            Some(Some(etag)) => match self.bucket.put_if_match(&self.key, beat, etag) {
                Err(ReplaceError::Stale) => return Ok(false),
                Err(ReplaceError::Io(e)) => Err(e),
                Ok(etag) => Ok(etag),
            },
            Some(None) => Err(io::ErrorKind::Unsupported.into()),
        };
        match r {
            Ok(etag) => {
                self.adopt(Some(etag), guarded);
                Ok(true)
            }
            Err(e) if e.kind() == io::ErrorKind::Unsupported => {
                self.mine.lock().unwrap().plain = true;
                let beat = self.next_beat(false, false).encode();
                self.bucket.put(&self.key, beat).map(|()| true)
            }
            Err(e) => Err(e),
        }
    }

    /// The version `etag` of the object is our first heartbeat.
    fn adopt(&self, etag: Option<ETag>, guarded: bool) {
        let mut mine = self.mine.lock().unwrap();
        mine.plain |= etag.is_none();
        mine.last = etag;
        let now = Instant::now();
        mine.guarded_from = Some(if guarded {
            now
        } else {
            now + self.policy.takeover_wait()
        });
    }

    /// The heartbeat object now, with its ETag if the store has them.
    fn read(&self) -> io::Result<Option<(Vec<u8>, Option<ETag>)>> {
        match self.bucket.get_if_changed(&self.key, None) {
            Ok(Fetched::Missing) => Ok(None),
            Ok(Fetched::Object { data, etag }) => Ok(Some((data, Some(etag)))),
            Ok(Fetched::Unchanged) => Err(io::Error::other("no answer to an unconditional GET")),
            Err(e) if e.kind() == io::ErrorKind::Unsupported => {
                Ok(self.bucket.get(&self.key)?.map(|data| (data, None)))
            }
            Err(e) => Err(e),
        }
    }

    fn is_mine(&self, raw: &[u8]) -> bool {
        Heartbeat::decode(raw).is_ok_and(|h| h.session == self.session)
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

    /// Write the next heartbeat over our last one. The caller has the round
    /// lock.
    fn beat(&self) -> io::Result<()> {
        if self.is_stopped() {
            // A live beat now would take back the last one.
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("node {} has stopped", self.node),
            ));
        }
        self.replace(false)
    }

    /// Replace our last heartbeat by the next one, or by the final one.
    fn replace(&self, stopped: bool) -> io::Result<()> {
        if self.is_replaced() {
            return Err(self.in_use());
        }
        let mut mine = self.mine.lock().unwrap();
        for _ in 0..2 {
            let guarded = mine.guarded_from.is_some_and(|t| Instant::now() >= t);
            let last = mine.last.clone().filter(|_| !mine.plain);
            let Some(last) = last else {
                break;
            };
            let beat = self.next_beat(stopped, guarded).encode();
            match self.bucket.put_if_match(&self.key, beat, &last) {
                Ok(etag) => {
                    mine.last = Some(etag);
                    return Ok(());
                }
                Err(ReplaceError::Io(e)) if e.kind() == io::ErrorKind::Unsupported => {
                    mine.plain = true;
                }
                // It may have arrived, or may still do. The next beat finds
                // out.
                Err(ReplaceError::Io(e)) => return Err(e),
                Err(ReplaceError::Stale) => match self.read()? {
                    Some((raw, etag)) if self.is_mine(&raw) => {
                        // An earlier beat arrived and its reply was lost. It
                        // confirms nothing: beat again.
                        mine.last = etag;
                        if stopped && is_stopped(&raw) {
                            return Ok(());
                        }
                    }
                    _ => return Err(self.give_up()),
                },
            }
        }
        if !mine.plain {
            return Err(io::Error::other("the heartbeat kept changing"));
        }
        match self.read()? {
            Some((raw, _)) if self.is_mine(&raw) => {
                let beat = self.next_beat(stopped, false).encode();
                self.bucket.put(&self.key, beat)
            }
            _ => Err(self.give_up()),
        }
    }

    /// The object is not ours any more. We cannot confirm anything again.
    fn give_up(&self) -> io::Error {
        if !self.replaced.swap(true, Ordering::SeqCst) {
            eprintln!(
                "node {}: its heartbeat was replaced or deleted; another process has this node id",
                self.node
            );
        }
        self.fence_all();
        self.in_use()
    }

    fn fence_all(&self) {
        let volumes = self.volumes.lock().unwrap();
        for v in volumes.iter().filter_map(Weak::upgrade) {
            v.mark_fenced();
        }
    }

    /// The next heartbeat. No two have the same content.
    fn next_beat(&self, stopped: bool, guarded: bool) -> Heartbeat {
        let volumes = {
            let v = self.volumes.lock().unwrap();
            let mut held: Vec<String> = v
                .iter()
                .filter_map(Weak::upgrade)
                .filter(|v| !v.is_fenced())
                .map(|v| v.vol_id().to_string())
                .collect();
            for a in self.acquiring.lock().unwrap().iter() {
                if !held.contains(a) {
                    held.push(a.clone());
                }
            }
            held
        };
        Heartbeat {
            node: self.node.clone(),
            session: self.session,
            seq: self.seq.fetch_add(1, Ordering::SeqCst) + 1,
            stopped,
            volumes: Some(volumes),
            guarded,
        }
    }

    /// List `vol` in this node's heartbeat while it takes it over (and
    /// write that heartbeat now), or stop listing it as being acquired.
    fn set_acquiring(&self, vol: &str, on: bool) -> io::Result<()> {
        {
            let mut a = self.acquiring.lock().unwrap();
            a.retain(|v| v != vol);
            if on {
                a.push(vol.to_string());
            }
        }
        if !on {
            return Ok(());
        }
        let _one = self.round.lock().unwrap();
        self.beat()
    }

    /// Bound `v`'s stale reads by this lease and confirm it now. It
    /// serves from the first round that succeeds.
    pub fn add_volume(&self, v: &Arc<ObjectVolume>) {
        v.set_stale_bound(Some(self.policy.stale_after));
        v.set_check_log(Arc::clone(&self.bucket), self.policy.call_limit());
        self.volumes.lock().unwrap().push(Arc::downgrade(v));
        self.round();
    }

    /// One liveness round (the background thread runs one per interval).
    ///
    /// First the heartbeat, then the checks, and what they confirm counts
    /// from before the heartbeat. A taker whose manifest comes after a check
    /// then finds that heartbeat: see the module text.
    pub fn round(&self) {
        let _one = self.round.lock().unwrap();
        if self.stopped.load(Ordering::SeqCst) {
            return;
        }
        if self.is_replaced() {
            // Also a volume that was added since.
            self.fence_all();
            return;
        }
        let t0 = Stamp::now();
        let mut vols: Vec<Arc<ObjectVolume>> = {
            let mut v = self.volumes.lock().unwrap();
            v.retain(|w| w.strong_count() > 0);
            v.iter()
                .filter_map(Weak::upgrade)
                .filter(|v| !v.is_fenced())
                .collect()
        };
        let is_ours = |v: &Arc<ObjectVolume>| match v.check_head() {
            Ok(true) => true,
            Ok(false) => {
                v.mark_fenced();
                false
            }
            // Neither confirmed nor lost.
            Err(e) => {
                v.report_failed_check(&e);
                false
            }
        };
        #[cfg(test)]
        if self.check_first.load(Ordering::SeqCst) {
            vols.retain(is_ours);
            if self.beat().is_ok() {
                vols.iter().for_each(|v| v.confirm(t0));
            }
            return;
        }
        // Without an answer no check could confirm anything. An unreachable
        // store then costs one time limit, not one per volume.
        if let Err(e) = self.beat() {
            if !self.is_replaced() && once_a_minute(&mut self.noted.lock().unwrap()) {
                eprintln!(
                    "node {}: cannot write its heartbeat, and stops serving if that goes on: {e}",
                    self.node
                );
            }
            return;
        }
        vols.retain(is_ours);
        vols.iter().for_each(|v| v.confirm(t0));
    }

    /// [`Waiter::is_still_gone`], unless a test switched it off.
    fn look_again(&self, waiter: &Waiter, found: &Found) -> bool {
        #[cfg(test)]
        if self.look_once.load(Ordering::SeqCst) {
            return true;
        }
        waiter.is_still_gone(found)
    }

    /// Clean stop: no more rounds, then a final `stopped` heartbeat so
    /// takers need not wait. Call only after the node stopped serving
    /// and committed its volumes.
    ///
    /// It replaces only a heartbeat of this process: it must not declare
    /// another one stopped.
    pub fn stop(&self) -> io::Result<()> {
        let _one = self.round.lock().unwrap();
        self.stopped.store(true, Ordering::SeqCst);
        let mut failed = Ok(());
        for _ in 0..STOP_TRIES {
            failed = self.replace(true);
            if failed.is_ok() || self.is_replaced() {
                return Ok(());
            }
        }
        failed
    }
}

fn is_stopped(raw: &[u8]) -> bool {
    Heartbeat::decode(raw).is_ok_and(|h| h.stopped)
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

/// Read a node's heartbeat object (raw bytes: any change counts).
pub fn read_heartbeat(bucket: &dyn Bucket, root: &str, node: &str) -> io::Result<Option<Vec<u8>>> {
    bucket.get(&ClusterKeys::new(root)?.node(node)?)
}

/// Why a volume may be taken over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Free {
    /// The manifest names this process, or a tool wrote it in the name of
    /// this node.
    Ours,
    /// The manifest names this node as successor (a planned move).
    Successor,
    /// The owner has no heartbeat: a tool, or the object was deleted at
    /// least `T + margin` ago.
    NoHeartbeat,
    /// The owner stopped cleanly.
    Stopped,
    /// The owner's heartbeat did not change for `T + margin`.
    Stale,
    /// The owner is live but does not hold the volume: it never got to serve
    /// it (it would be fenced at its next liveness round, before serving).
    NotHeld,
    /// Another process runs under the owner's node ID (a restart), and the
    /// one that owned the volume has surely stopped serving.
    Replaced,
}

impl Free {
    /// For logs.
    pub fn reason(self) -> &'static str {
        match self {
            Free::Ours => "restart",
            Free::Successor => "planned move",
            Free::NoHeartbeat => "owner never beat",
            Free::Stopped => "owner stopped",
            Free::Stale => "owner's heartbeat went still",
            Free::NotHeld => "owner does not hold it",
            Free::Replaced => "an earlier process of the owner has ended",
        }
    }
}

/// Wait until `vol` may be taken over by `node`; returns the head to
/// take it over from and why. `note` hears progress (for logs).
pub fn wait_until_free(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    vol: &str,
    node: &str,
    policy: &LivenessPolicy,
    mut note: impl FnMut(&str),
) -> Result<(Manifest, Free), FsError> {
    let mut waiter = Waiter::new(bucket, bucket.as_ref(), root, vol, (node, 0), policy)?;
    let found = waiter.wait(&mut note, &mut || false)?;
    let found = found.expect("never cancelled");
    Ok((found.head, found.why))
}

fn io_err(e: io::Error) -> FsError {
    FsError::Store(StoreError::Io(e))
}

/// Trouble with the store that may pass, unlike an answer that will not
/// change.
fn is_temporary(e: &io::Error) -> bool {
    use io::ErrorKind::{AlreadyExists, InvalidData, InvalidInput, NotFound, Unsupported};
    !matches!(
        e.kind(),
        AlreadyExists | InvalidData | InvalidInput | NotFound | Unsupported
    )
}

/// A volume that may be taken over.
struct Found {
    /// The manifest to take it over from.
    head: Manifest,
    why: Free,
    /// The heartbeat of the head's owner that was judged. None: there was
    /// none, or `why` does not depend on it.
    beat: Option<Vec<u8>>,
}

/// What a waiting taker has seen of one epoch of a volume.
struct Watch {
    owner: String,
    /// The process of `owner` that has the volume. 0: a tool wrote the
    /// manifest.
    session: u64,
    epoch: u64,
    /// When we first saw this epoch.
    seen: Instant,
    /// The owner's heartbeat and when we first saw it with this content.
    beat: Option<(Vec<u8>, Instant)>,
    /// Session and sequence number of the owner's heartbeat, if the
    /// last one we saw does not list the volume.
    without: Option<(u64, u64)>,
    /// Since when every look found no heartbeat, or one of a session other
    /// than `session`.
    not_named: Option<Instant>,
    /// The owner before this epoch and its session, if it may still be
    /// serving.
    earlier: Option<(String, u64)>,
    /// We said that we wait for `earlier`.
    told: bool,
}

impl Watch {
    /// Judge the owner by its heartbeat `raw`, asked for at `asked`. The
    /// manifest that names the owner was read before that.
    fn judge(
        &mut self,
        raw: Option<&[u8]>,
        asked: Instant,
        vol: &str,
        policy: &LivenessPolicy,
    ) -> Option<Free> {
        let long =
            |since: Instant| asked.saturating_duration_since(since) >= policy.takeover_wait();
        let hb = raw.and_then(|r| Heartbeat::decode(r).ok());
        let without = hb
            .as_ref()
            .filter(|h| !h.stopped && !h.may_hold(vol))
            .map(|h| (h.session, h.seq));
        let before = std::mem::replace(&mut self.without, without);
        if self.session == 0 && raw.is_none() {
            return Some(Free::NoHeartbeat);
        }
        if self.session != 0 {
            let other = hb.as_ref().is_some_and(|h| h.session != self.session);
            if other && hb.as_ref().is_some_and(|h| h.guarded) {
                return Some(Free::Replaced);
            }
            if other || raw.is_none() {
                self.beat = None;
                let since = *self.not_named.get_or_insert_with(Instant::now);
                let why = if other {
                    Free::Replaced
                } else {
                    Free::NoHeartbeat
                };
                return long(since).then_some(why);
            }
            self.not_named = None;
            if hb.is_some_and(|h| h.stopped) {
                return Some(Free::Stopped);
            }
        }
        // One is not enough: it could have been sent before this process
        // got the volume, and arrive only now. The one sent after it lists
        // the volume.
        if let (Some((s0, seq0)), Some((s, seq))) = (before, without) {
            if s == s0 && seq > seq0 {
                return Some(Free::NotHeld);
            }
        }
        match (&self.beat, raw) {
            (Some((last, since)), Some(raw)) if last == raw => long(*since).then_some(Free::Stale),
            _ => {
                self.beat = raw.map(|raw| (raw.to_vec(), Instant::now()));
                None
            }
        }
    }
}

/// The session `gone` had a heartbeat, or is 0. Does `raw` say that a later
/// process of its node runs, and that nobody before that one serves?
fn is_guarded_against(raw: Option<&[u8]>, gone: u64) -> bool {
    let hb = raw.and_then(|r| Heartbeat::decode(r).ok());
    gone != 0 && hb.is_some_and(|h| h.guarded && h.session != gone)
}

/// Polls a volume until it may be taken over.
struct Waiter<'a> {
    log: ManifestLog,
    /// For heartbeats.
    beats: &'a dyn Bucket,
    root: &'a str,
    vol: &'a str,
    node: &'a str,
    /// The session that wants the volume.
    session: u64,
    policy: &'a LivenessPolicy,
    /// When trouble with the store was last reported.
    noted: Option<Instant>,
}

impl<'a> Waiter<'a> {
    fn new(
        bucket: &Arc<dyn Bucket>,
        beats: &'a dyn Bucket,
        root: &'a str,
        vol: &'a str,
        (node, session): (&'a str, u64),
        policy: &'a LivenessPolicy,
    ) -> Result<Self, FsError> {
        let keys = VolumeKeys::new(root, vol).map_err(io_err)?;
        Ok(Self {
            log: ManifestLog::in_bucket(Arc::clone(bucket), &keys),
            beats,
            root,
            vol,
            node,
            session,
            policy,
            noted: None,
        })
    }

    fn pause(&self) {
        std::thread::sleep((self.policy.interval / 2).max(Duration::from_millis(10)));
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

    /// Wait until the volume is free. `None` once `cancel` says so; it is
    /// asked between polls.
    fn wait(
        &mut self,
        note: &mut impl FnMut(&str),
        cancel: &mut impl FnMut() -> bool,
    ) -> Result<Option<Found>, FsError> {
        let mut watch = None;
        loop {
            match self.look(&mut watch, note) {
                Ok(Some(found)) => return Ok(Some(found)),
                Ok(None) => {}
                Err(e) => self.trouble(e, note)?,
            }
            if cancel() {
                return Ok(None);
            }
            self.pause();
        }
    }

    /// One look at the volume. `None`: not free yet.
    fn look(
        &self,
        watch: &mut Option<Watch>,
        note: &mut impl FnMut(&str),
    ) -> Result<Option<Found>, FsError> {
        // The manifest first: the heartbeat we read after it is then the one
        // of the session it names, or a later one.
        let head = self.log.head(0).map_err(io_err)?;
        let head = head.ok_or(FsError::NotFound)?;
        if !watch.as_ref().is_some_and(|w| {
            (w.epoch, w.session) == (head.epoch, head.session) && w.owner == head.owner
        }) {
            let seen = Instant::now();
            *watch = Some(Watch {
                owner: head.owner.clone(),
                session: head.session,
                epoch: head.epoch,
                seen,
                beat: None,
                without: None,
                not_named: None,
                earlier: self.earlier_owner(&head).map_err(io_err)?,
                told: false,
            });
        }
        let w = watch.as_mut().expect("set above");
        let ours = head.owner == self.node && [0, self.session].contains(&head.session);
        let (why, beat) = if ours {
            (Some(Free::Ours), None)
        } else if head.successor.as_deref() == Some(self.node) {
            (Some(Free::Successor), None)
        } else {
            let first = w.beat.is_none() && w.not_named.is_none();
            let asked = Instant::now();
            let beat = read_heartbeat(self.beats, self.root, &head.owner).map_err(io_err)?;
            let why = w.judge(beat.as_deref(), asked, self.vol, self.policy);
            if first && why.is_none() {
                note(&format!(
                    "volume {} is owned by '{}': waiting for its heartbeat to stop",
                    self.vol, head.owner
                ));
            }
            (why, beat)
        };
        let Some(why) = why else {
            return Ok(None);
        };
        // A successor was named by an owner that had served.
        if why != Free::Successor && !self.is_settled(w).map_err(io_err)? {
            if let (false, Some((earlier, _))) = (w.told, &w.earlier) {
                note(&format!(
                    "volume {}: '{}' took it over but may never have served it: \
                     waiting {:?}, when '{earlier}' has surely stopped",
                    self.vol,
                    head.owner,
                    self.policy.takeover_wait()
                ));
                w.told = true;
            }
            return Ok(None);
        }
        Ok(Some(Found { head, why, beat }))
    }

    /// The owner before the epoch of `head`, unless it is certain that the
    /// taker of this epoch waited until that owner had stopped serving.
    fn earlier_owner(&self, head: &Manifest) -> io::Result<Option<(String, u64)>> {
        // Nothing before it: a new volume, or trimmed by an owner that
        // served.
        let Some(before) = head.generation.checked_sub(1).filter(|&g| g > 0) else {
            return Ok(None);
        };
        let Some(prev) = self.log.get(before)? else {
            return Ok(None);
        };
        // A process commits only once it serves; one that takes over from
        // itself has nobody else to wait for; a planned move needs no wait.
        let waited = prev.epoch == head.epoch
            || (prev.owner == head.owner && prev.session == head.session)
            || prev.successor.as_deref() == Some(&head.owner);
        Ok((!waited).then_some((prev.owner, prev.session)))
    }

    /// Has every owner before this epoch stopped serving? The one that took
    /// the volume may have crashed before it knew.
    fn is_settled(&self, w: &mut Watch) -> io::Result<bool> {
        let Some((earlier, session)) = &w.earlier else {
            return Ok(true);
        };
        if w.seen.elapsed() < self.policy.takeover_wait() {
            let raw = read_heartbeat(self.beats, self.root, earlier)?;
            let stopped = |raw: &[u8]| {
                Heartbeat::decode(raw).is_ok_and(|h| h.stopped && h.session == *session)
            };
            let gone = match raw.as_deref() {
                None => *session == 0,
                Some(raw) => stopped(raw) || is_guarded_against(Some(raw), *session),
            };
            if !gone {
                return Ok(false);
            }
        }
        w.earlier = None;
        Ok(true)
    }

    /// After our takeover manifest: does the owner's heartbeat still say
    /// what `found` was judged by? If not, or if nobody can tell, that owner
    /// may have confirmed itself just before our manifest.
    fn is_still_gone(&self, found: &Found) -> bool {
        // There is no other owner that could have beaten, or it cannot any
        // more.
        let session = found.head.session;
        if matches!(found.why, Free::Ours | Free::Successor)
            || is_guarded_against(found.beat.as_deref(), session)
        {
            return true;
        }
        for _ in 0..3 {
            let Ok(now) = read_heartbeat(self.beats, self.root, &found.head.owner) else {
                self.pause();
                continue;
            };
            if now == found.beat || is_guarded_against(now.as_deref(), session) {
                return true;
            }
            if found.why != Free::NotHeld {
                return false;
            }
            let decode = |raw: &Option<Vec<u8>>| Heartbeat::decode(raw.as_deref()?).ok();
            return match (decode(&found.beat), decode(&now)) {
                (Some(old), Some(new)) => {
                    new.session == old.session && new.seq > old.seq && !new.may_hold(self.vol)
                }
                _ => false,
            };
        }
        false
    }
}

/// Wait until `vol` is free, take it over and bound it by `lease`.
/// Losing a takeover race to another node means waiting again, now for
/// the winner. Heartbeats are read through the bucket of `lease`. Fails once
/// another process has the node ID of `lease`.
pub fn acquire_volume(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    vol: &str,
    lease: &NodeLease,
    note: impl FnMut(&str),
) -> Result<(Fs, Arc<ObjectVolume>, Free), FsError> {
    acquire_volume_unless(bucket, root, vol, lease, note, || false)
        .map(|r| r.expect("never cancelled"))
}

/// [`acquire_volume`], giving up (`Ok(None)`) while waiting once
/// `cancel` says so (the volume was assigned elsewhere meanwhile).
///
/// Once our takeover manifest is committed, `cancel` is not asked any more,
/// even if the volume has to wait before it is served: giving up then would
/// leave a volume whose owner is alive and does not serve it.
pub fn acquire_volume_unless(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    vol: &str,
    lease: &NodeLease,
    mut note: impl FnMut(&str),
    mut cancel: impl FnMut() -> bool,
) -> Result<Option<(Fs, Arc<ObjectVolume>, Free)>, FsError> {
    let beats = Arc::clone(&lease.bucket);
    let policy = lease.policy().clone();
    let me = (lease.node(), lease.session());
    let mut waiter = Waiter::new(bucket, beats.as_ref(), root, vol, me, &policy)?;
    loop {
        if lease.is_replaced() {
            return Err(io_err(lease.in_use()));
        }
        let mut stop = || lease.is_replaced() || cancel();
        let Some(found) = waiter.wait(&mut note, &mut stop)? else {
            if lease.is_replaced() {
                continue;
            }
            return Ok(None);
        };
        // Announce the takeover before committing it (see `acquiring`).
        if let Err(e) = lease.set_acquiring(vol, true) {
            // Nothing happened yet: look again.
            let _ = lease.set_acquiring(vol, false);
            waiter.trouble(io_err(e), &mut note)?;
            if cancel() {
                return Ok(None);
            }
            waiter.pause();
            continue;
        }
        let opened = open_volume_as(
            Arc::clone(bucket),
            root,
            vol,
            lease.node(),
            lease.session(),
            Some(found.head.generation),
        );
        let taken = Instant::now();
        if let Ok((_, sink)) = &opened {
            if !lease.look_again(&waiter, &found) {
                // An owner that checked the log before our manifest serves
                // for less than `T` after it.
                note(&format!(
                    "volume {vol}: '{}' was heard of during the takeover; \
                     serving in {:?}, when it has surely stopped",
                    found.head.owner,
                    policy.takeover_wait()
                ));
                std::thread::sleep(policy.takeover_wait().saturating_sub(taken.elapsed()));
            }
            lease.add_volume(sink);
        }
        let _ = lease.set_acquiring(vol, false);
        match opened {
            Ok((_, sink)) if sink.is_fenced() => note(&format!(
                "volume {vol}: another node took it over from us at once"
            )),
            Ok((fs, sink)) => return Ok(Some((fs, sink, found.why))),
            Err(FsError::Fenced) => note(&format!(
                "volume {vol}: another node took generation {} first",
                found.head.generation + 1
            )),
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
#[path = "../tests/ownership_common/mod.rs"]
mod ownership_common;

#[cfg(test)]
mod tests {
    use super::*;

    /// Each half of the protection alone leaves orders in which both owners
    /// serve. That both together leave none is shown in tests/ownership.rs.
    #[test]
    fn half_of_the_protection_is_not_enough() {
        type Setup = fn(&NodeLease);
        let cases: [(&str, Setup); 3] = [
            ("only the taker looks again", |l| {
                l.check_first.store(true, Ordering::SeqCst)
            }),
            ("only the owner beats first", |l| {
                l.look_once.store(true, Ordering::SeqCst)
            }),
            ("neither", |l| {
                l.check_first.store(true, Ordering::SeqCst);
                l.look_once.store(true, Ordering::SeqCst);
            }),
        ];
        std::thread::scope(|s| {
            for (what, setup) in cases {
                s.spawn(move || {
                    let store: Arc<dyn Bucket> = Arc::new(crate::MemObjectStore::new());
                    let seen = ownership_common::overlaps(&store, "r", "q", &setup);
                    println!("{what}: {} of 35\n{}", seen.len(), seen.join("\n"));
                    assert!(!seen.is_empty(), "{what}: no order shows it");
                });
            }
        });
    }

    #[test]
    fn not_held_needs_two_beats_of_one_process() {
        let policy = LivenessPolicy::default();
        let hb = |session, seq, volumes: Option<&[&str]>| Heartbeat {
            node: "p".into(),
            session,
            seq,
            stopped: false,
            volumes: volumes.map(|v| v.iter().map(|x| x.to_string()).collect()),
            guarded: false,
        };
        let none: Option<&[&str]> = Some(&[]);
        let ours: Option<&[&str]> = Some(&["w", "v"]);
        let judge = |beats: &[Heartbeat]| {
            let mut w = watch(1);
            let mut last = None;
            for b in beats {
                assert_eq!(last, None);
                last = w.judge(Some(&b.encode()), Instant::now(), "v", &policy);
            }
            last
        };
        let not_held = Some(Free::NotHeld);
        assert_eq!(judge(&[hb(1, 5, none), hb(1, 6, none)]), not_held);
        assert_eq!(judge(&[hb(1, 5, none), hb(1, 9, Some(&["w"]))]), not_held);
        // The same one twice, an older one, another process.
        assert_eq!(judge(&[hb(1, 5, none), hb(1, 5, none)]), None);
        assert_eq!(judge(&[hb(1, 5, none), hb(1, 4, none)]), None);
        assert_eq!(judge(&[hb(1, 5, none), hb(2, 6, none)]), None);
        // One that lists the volume in between, or has no list.
        let between = |v| judge(&[hb(1, 5, none), hb(1, 6, v), hb(1, 7, none)]);
        assert_eq!(between(ours), None);
        assert_eq!(between(None), None);
        assert_eq!(judge(&[hb(1, 5, None), hb(1, 6, None)]), None);
        let mut stopped = hb(1, 5, ours);
        stopped.stopped = true;
        assert_eq!(judge(&[stopped.clone()]), Some(Free::Stopped));
        // Another process stopped, or runs, which may or may not know that
        // this one has ended.
        stopped.session = 2;
        assert_eq!(judge(&[stopped.clone()]), None);
        stopped.guarded = true;
        assert_eq!(judge(&[stopped]), Some(Free::Replaced));
        let mut guarded = hb(2, 1, none);
        assert_eq!(judge(&[guarded.clone()]), None);
        guarded.guarded = true;
        assert_eq!(judge(&[guarded]), Some(Free::Replaced));
    }

    fn watch(session: u64) -> Watch {
        Watch {
            owner: "p".into(),
            session,
            epoch: 1,
            seen: Instant::now(),
            beat: None,
            without: None,
            not_named: None,
            earlier: None,
            told: false,
        }
    }

    /// Without a word from the session for `W`, one look that finds it
    /// starts the wait again.
    #[test]
    fn a_session_that_is_not_named_has_ended_after_a_while() {
        let policy = LivenessPolicy {
            interval: Duration::ZERO,
            stale_after: Duration::from_secs(1000),
            margin: Duration::ZERO,
        };
        let hb = |session, seq| {
            let h = Heartbeat {
                node: "p".into(),
                session,
                seq,
                stopped: false,
                volumes: Some(vec!["v".into()]),
                guarded: false,
            };
            Some(h.encode())
        };
        let start = Instant::now();
        let judge = |w: &mut Watch, raw: Option<Vec<u8>>, secs| {
            let asked = start + Duration::from_secs(secs);
            w.judge(raw.as_deref(), asked, "v", &policy)
        };
        let mut w = watch(1);
        assert_eq!(judge(&mut w, hb(2, 1), 0), None);
        assert_eq!(judge(&mut w, None, 500), None);
        assert_eq!(judge(&mut w, hb(3, 2), 1100), Some(Free::Replaced));
        let mut w = watch(1);
        assert_eq!(judge(&mut w, None, 0), None);
        assert_eq!(judge(&mut w, None, 1100), Some(Free::NoHeartbeat));
        let mut w = watch(1);
        assert_eq!(judge(&mut w, hb(2, 1), 0), None);
        assert_eq!(judge(&mut w, hb(1, 7), 500), None);
        assert_eq!(w.not_named, None);
        // A tool never serves.
        assert_eq!(judge(&mut watch(0), None, 0), Some(Free::NoHeartbeat));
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
                                    .push(text[text.find(HB_MAGIC).unwrap()..].to_string());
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
    fn heartbeat_roundtrip() {
        for stopped in [false, true] {
            let h = Heartbeat {
                node: "node-1".into(),
                session: 0xdead_beef_0123,
                seq: 42,
                stopped,
                volumes: None,
                guarded: false,
            };
            assert_eq!(Heartbeat::decode(&h.encode()).unwrap(), h);
            for vols in [vec![], vec!["v1".to_string(), "v2".to_string()]] {
                for guarded in [false, true] {
                    let h = Heartbeat {
                        volumes: Some(vols.clone()),
                        guarded,
                        ..h.clone()
                    };
                    assert_eq!(Heartbeat::decode(&h.encode()).unwrap(), h);
                }
            }
        }
        let h = Heartbeat::decode(b"cowhb1 n 000000000000000a 2 live vols=v guarded\n").unwrap();
        assert!(h.guarded && h.session == 10);
        // A later version may say more.
        let h = Heartbeat::decode(b"cowhb1 n 1 2 live vols=v guarded load=3 x=\n").unwrap();
        assert!(h.guarded && h.may_hold("v") && !h.may_hold("w"));
        let h = Heartbeat::decode(b"cowhb1 n 1 2 stopped load=3\n").unwrap();
        assert!(h.stopped && h.may_hold("any"));
        assert!(Heartbeat::decode(b"cowhb1 n 1 2 live vols=v vols=w").is_err());
        assert!(Heartbeat::decode(b"cowhb1 n 1 2 live guarded vols=v").is_err());
        assert!(Heartbeat::decode(b"cowhb1 n 1 2 live vols=v guard").is_err());
        assert!(Heartbeat::decode(b"cowhb1 n 1 2 live vols=v guarded x").is_err());
        assert!(Heartbeat::decode(b"cowhb1 n 1 2 live v1").is_err());
        assert!(Heartbeat::decode(b"cowhb1 n 1 2").is_err());
        assert!(Heartbeat::decode(b"cowhb1 n zz 2 live").is_err());
        assert!(Heartbeat::decode(b"cowpin1 n 1 2 live").is_err());
    }
}
