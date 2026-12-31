//! Node heartbeats, the stale-read bound and waiting for a dead owner
//! (plan step 3a; design "Ownership and fencing" and "Crash handling").
//!
//! Fencing (a replaced owner's next commit fails) needs no clocks. What
//! it does not cover is reads: a replaced owner could keep answering
//! from memory. So:
//!
//! - Every node overwrites `cluster/nodes/<node>` each heartbeat
//!   interval. No two beats have the same content (a sequence number), and
//!   each is sent once, so an old content never comes back.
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
//! unless the owner before it has stopped or never beat
//! ([`Waiter::is_settled`]). By then any earlier owner has stopped, because
//! its last check came before C.
//!
//! # Volumes that are free at once
//!
//! A node that stops cleanly writes a final heartbeat marked `stopped`
//! after it stopped serving: its volumes can be taken over at once. A
//! node with no heartbeat object never ran as a cluster node (mkfs, an
//! older build); its volumes too are free at once. A volume whose
//! manifest names this node, or names it as `successor` (a planned
//! move), is taken over at once.
//!
//! A live node whose heartbeat does not list the volume does not hold it.
//! But a beat that ran out of time can arrive late, from before the node got
//! the volume. So this takes two beats of one process, the second one newer,
//! and neither may list it. For the same reason the last heartbeat of a
//! clean stop replaces only one of the same process.
//!
//! What remains: two beats of one process that both ran out of time and both
//! arrive late, in order, just after it took the volume over. That can make
//! the reads of that owner stale, never lose a write.

use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError};
use churnfs_core::store::StoreError;

use crate::bucket::{Fetched, ReplaceError};
use crate::keys::{ClusterKeys, VolumeKeys};
use crate::manifest::{Manifest, ManifestLog};
use crate::volume::{once_a_minute, open_volume_at, ObjectVolume, Stamp};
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
        }
    }
}

/// One node's heartbeat object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Heartbeat {
    pub node: String,
    /// Random per process: a restarted node is a new incarnation.
    pub incarnation: u64,
    pub seq: u64,
    /// Written once by a node that stopped cleanly.
    pub stopped: bool,
    /// The volumes this incarnation holds (`None` in a heartbeat from
    /// before the list existed). A live heartbeat that does not list a
    /// volume its manifest names frees it: that process is gone (the
    /// node restarted) or never got to serve it.
    pub volumes: Option<Vec<String>>,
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
            self.incarnation,
            self.seq,
            if self.stopped { "stopped" } else { "live" }
        );
        if let Some(v) = &self.volumes {
            s.push_str(" vols=");
            s.push_str(&v.join(","));
        }
        s.push('\n');
        s.into_bytes()
    }

    pub fn decode(raw: &[u8]) -> io::Result<Self> {
        let bad = || io::Error::new(io::ErrorKind::InvalidData, "malformed heartbeat");
        let text = std::str::from_utf8(raw).map_err(|_| bad())?;
        let f: Vec<&str> = text.split_whitespace().collect();
        if !(5..=6).contains(&f.len()) || f[0] != HB_MAGIC {
            return Err(bad());
        }
        let volumes = match f.get(5) {
            None => None,
            Some(v) => {
                let list = v.strip_prefix("vols=").ok_or_else(bad)?;
                Some(
                    list.split(',')
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect(),
                )
            }
        };
        Ok(Self {
            node: f[1].to_string(),
            incarnation: u64::from_str_radix(f[2], 16).map_err(|_| bad())?,
            seq: f[3].parse().map_err(|_| bad())?,
            stopped: match f[4] {
                "live" => false,
                "stopped" => true,
                _ => return Err(bad()),
            },
            volumes,
        })
    }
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
    incarnation: u64,
    seq: AtomicU64,
    policy: LivenessPolicy,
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
    /// `bucket` should be a handle of its own with the limits of
    /// [`LivenessPolicy::limits`]. The first heartbeat is tried until `T`
    /// has passed: fetching the first keys of a role can take longer than
    /// one call may.
    pub fn start(
        bucket: Arc<dyn Bucket>,
        root: &str,
        node: &str,
        policy: LivenessPolicy,
    ) -> io::Result<Arc<Self>> {
        let key = ClusterKeys::new(root)?.node(node)?;
        let mut inc = [0u8; 8];
        {
            use std::io::Read;
            std::fs::File::open("/dev/urandom")?.read_exact(&mut inc)?;
        }
        let lease = Arc::new(Self {
            bucket,
            key,
            node: node.to_string(),
            incarnation: u64::from_le_bytes(inc),
            seq: AtomicU64::new(0),
            policy,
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
        lease.first_beat()?;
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

    pub fn incarnation(&self) -> u64 {
        self.incarnation
    }

    pub fn policy(&self) -> &LivenessPolicy {
        &self.policy
    }

    /// Has [`NodeLease::stop`] been called?
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    fn first_beat(&self) -> io::Result<()> {
        let start = Instant::now();
        let pause = (self.policy.interval / 2).min(Duration::from_secs(1));
        loop {
            match self.beat() {
                Err(e) if is_temporary(&e) && start.elapsed() + pause < self.policy.stale_after => {
                    std::thread::sleep(pause)
                }
                r => return r,
            }
        }
    }

    fn beat(&self) -> io::Result<()> {
        self.bucket.put(&self.key, self.next_beat(false).encode())
    }

    /// The next heartbeat. No two have the same content.
    fn next_beat(&self, stopped: bool) -> Heartbeat {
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
            incarnation: self.incarnation,
            seq: self.seq.fetch_add(1, Ordering::SeqCst) + 1,
            stopped,
            volumes: Some(volumes),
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
            if once_a_minute(&mut self.noted.lock().unwrap()) {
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
    /// It replaces only a heartbeat of this process. If it arrives late,
    /// after a new process of the node has beaten, it must not declare that
    /// one stopped.
    pub fn stop(&self) -> io::Result<()> {
        let _one = self.round.lock().unwrap();
        self.stopped.store(true, Ordering::SeqCst);
        let mut failed = None;
        for _ in 0..STOP_TRIES {
            match self.replace_with_stopped() {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(e) if e.kind() == io::ErrorKind::Unsupported => {
                    // A store without conditional writes.
                    return self.bucket.put(&self.key, self.next_beat(true).encode());
                }
                Err(e) => failed = Some(e),
            }
        }
        Err(failed.unwrap_or_else(|| io::Error::other("the heartbeat kept changing")))
    }

    /// `Ok(false)`: the heartbeat changed meanwhile.
    fn replace_with_stopped(&self) -> io::Result<bool> {
        let Fetched::Object { data, etag } = self.bucket.get_if_changed(&self.key, None)? else {
            // Without a heartbeat takers do not wait either.
            return Ok(true);
        };
        match Heartbeat::decode(&data) {
            Ok(h) if h.incarnation == self.incarnation && !h.stopped => {}
            // Done by an earlier try, or a newer process has the name.
            _ => return Ok(true),
        }
        let beat = self.next_beat(true).encode();
        match self.bucket.put_if_match(&self.key, beat, &etag) {
            Ok(_) => Ok(true),
            Err(ReplaceError::Stale) => Ok(false),
            Err(ReplaceError::Io(e)) => Err(e),
        }
    }
}

/// Read a node's heartbeat object (raw bytes: any change counts).
pub fn read_heartbeat(bucket: &dyn Bucket, root: &str, node: &str) -> io::Result<Option<Vec<u8>>> {
    bucket.get(&ClusterKeys::new(root)?.node(node)?)
}

/// Why a volume may be taken over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Free {
    /// The manifest names this node (a restart).
    Ours,
    /// The manifest names this node as successor (a planned move).
    Successor,
    /// The owner never wrote a heartbeat.
    NoHeartbeat,
    /// The owner stopped cleanly.
    Stopped,
    /// The owner's heartbeat did not change for `T + margin`.
    Stale,
    /// The owner is live but does not hold the volume: it restarted
    /// since, or never got to serve it (it would be fenced at its next
    /// liveness round, before serving).
    NotHeld,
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
    let mut waiter = Waiter::new(bucket, bucket.as_ref(), root, vol, node, policy)?;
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
    use io::ErrorKind::{InvalidData, InvalidInput, NotFound, Unsupported};
    !matches!(
        e.kind(),
        InvalidData | InvalidInput | NotFound | Unsupported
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
    epoch: u64,
    /// When we first saw this epoch.
    seen: Instant,
    /// The owner's heartbeat and when we first saw it with this content.
    beat: Option<(Vec<u8>, Instant)>,
    /// Incarnation and sequence number of the owner's heartbeat, if the
    /// last one we saw does not list the volume.
    without: Option<(u64, u64)>,
    /// The owner before this epoch, if it may still be serving.
    earlier: Option<String>,
    /// We said that we wait for `earlier`.
    told: bool,
}

impl Watch {
    /// Judge the owner by its heartbeat `raw`, asked for at `asked`.
    fn judge(
        &mut self,
        raw: Option<&[u8]>,
        asked: Instant,
        vol: &str,
        policy: &LivenessPolicy,
    ) -> Option<Free> {
        let Some(raw) = raw else {
            return Some(Free::NoHeartbeat);
        };
        let hb = Heartbeat::decode(raw).ok();
        if hb.as_ref().is_some_and(|h| h.stopped) {
            return Some(Free::Stopped);
        }
        // One is not enough: it could have been sent before this process
        // got the volume, and arrive only now. The one sent after it lists
        // the volume.
        let without = hb
            .filter(|h| !h.may_hold(vol))
            .map(|h| (h.incarnation, h.seq));
        let before = std::mem::replace(&mut self.without, without);
        if let (Some((inc0, seq0)), Some((inc, seq))) = (before, without) {
            if inc == inc0 && seq > seq0 {
                return Some(Free::NotHeld);
            }
        }
        match &self.beat {
            Some((last, since)) if last == raw => {
                let still = asked.saturating_duration_since(*since);
                (still >= policy.takeover_wait()).then_some(Free::Stale)
            }
            _ => {
                self.beat = Some((raw.to_vec(), Instant::now()));
                None
            }
        }
    }
}

/// Polls a volume until it may be taken over.
struct Waiter<'a> {
    log: ManifestLog,
    /// For heartbeats.
    beats: &'a dyn Bucket,
    root: &'a str,
    vol: &'a str,
    node: &'a str,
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
        node: &'a str,
        policy: &'a LivenessPolicy,
    ) -> Result<Self, FsError> {
        let keys = VolumeKeys::new(root, vol).map_err(io_err)?;
        Ok(Self {
            log: ManifestLog::in_bucket(Arc::clone(bucket), &keys),
            beats,
            root,
            vol,
            node,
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
        let head = self.log.head(0).map_err(io_err)?;
        let head = head.ok_or(FsError::NotFound)?;
        if !watch
            .as_ref()
            .is_some_and(|w| w.owner == head.owner && w.epoch == head.epoch)
        {
            let seen = Instant::now();
            *watch = Some(Watch {
                owner: head.owner.clone(),
                epoch: head.epoch,
                seen,
                beat: None,
                without: None,
                earlier: self.earlier_owner(&head).map_err(io_err)?,
                told: false,
            });
        }
        let w = watch.as_mut().expect("set above");
        let (why, beat) = if head.owner == self.node {
            (Some(Free::Ours), None)
        } else if head.successor.as_deref() == Some(self.node) {
            (Some(Free::Successor), None)
        } else {
            let first = w.beat.is_none();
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
            if let (false, Some(earlier)) = (w.told, &w.earlier) {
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
    fn earlier_owner(&self, head: &Manifest) -> io::Result<Option<String>> {
        // Nothing before it: a new volume, or trimmed by an owner that
        // served.
        let Some(before) = head.generation.checked_sub(1).filter(|&g| g > 0) else {
            return Ok(None);
        };
        let Some(prev) = self.log.get(before)? else {
            return Ok(None);
        };
        // A node commits only once it serves; the wait of a restarted taker
        // comes before its next takeover; a planned move needs none.
        let waited = prev.epoch == head.epoch
            || prev.owner == head.owner
            || prev.successor.as_deref() == Some(&head.owner);
        Ok((!waited).then_some(prev.owner))
    }

    /// Has every owner before this epoch stopped serving? The one that took
    /// the volume may have crashed before it knew.
    fn is_settled(&self, w: &mut Watch) -> io::Result<bool> {
        let Some(earlier) = &w.earlier else {
            return Ok(true);
        };
        if w.seen.elapsed() < self.policy.takeover_wait() {
            let raw = read_heartbeat(self.beats, self.root, earlier)?;
            if raw.is_some_and(|raw| !Heartbeat::decode(&raw).is_ok_and(|h| h.stopped)) {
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
        // There is no other owner that could have beaten.
        if matches!(found.why, Free::Ours | Free::Successor) {
            return true;
        }
        for _ in 0..3 {
            let Ok(now) = read_heartbeat(self.beats, self.root, &found.head.owner) else {
                self.pause();
                continue;
            };
            if now == found.beat {
                return true;
            }
            if found.why != Free::NotHeld {
                return false;
            }
            let decode = |raw: &Option<Vec<u8>>| Heartbeat::decode(raw.as_deref()?).ok();
            return match (decode(&found.beat), decode(&now)) {
                (Some(old), Some(new)) => {
                    new.incarnation == old.incarnation
                        && new.seq > old.seq
                        && !new.may_hold(self.vol)
                }
                _ => false,
            };
        }
        false
    }
}

/// Wait until `vol` is free, take it over and bound it by `lease`.
/// Losing a takeover race to another node means waiting again, now for
/// the winner. Heartbeats are read through the bucket of `lease`.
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
    let mut waiter = Waiter::new(bucket, beats.as_ref(), root, vol, lease.node(), &policy)?;
    loop {
        let Some(found) = waiter.wait(&mut note, &mut cancel)? else {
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
        let opened = open_volume_at(
            Arc::clone(bucket),
            root,
            vol,
            lease.node(),
            found.head.generation,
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
                    let seen = ownership_common::overlaps(&store, "r", &setup);
                    println!("{what}: {} of 35\n{}", seen.len(), seen.join("\n"));
                    assert!(!seen.is_empty(), "{what}: no order shows it");
                });
            }
        });
    }

    #[test]
    fn not_held_needs_two_beats_of_one_process() {
        let policy = LivenessPolicy::default();
        let hb = |incarnation, seq, volumes: Option<&[&str]>| Heartbeat {
            node: "p".into(),
            incarnation,
            seq,
            stopped: false,
            volumes: volumes.map(|v| v.iter().map(|x| x.to_string()).collect()),
        };
        let none: Option<&[&str]> = Some(&[]);
        let ours: Option<&[&str]> = Some(&["w", "v"]);
        let judge = |beats: &[Heartbeat]| {
            let mut w = Watch {
                owner: "p".into(),
                epoch: 1,
                seen: Instant::now(),
                beat: None,
                without: None,
                earlier: None,
                told: false,
            };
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
        assert_eq!(judge(&[stopped]), Some(Free::Stopped));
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

        // A store that takes every request and answers with an error, or not
        // at all.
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
                            if raw.ends_with(b"\n") && !raw.ends_with(b"\r\n") {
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
                incarnation: 0xdead_beef_0123,
                seq: 42,
                stopped,
                volumes: None,
            };
            assert_eq!(Heartbeat::decode(&h.encode()).unwrap(), h);
            for vols in [vec![], vec!["v1".to_string(), "v2".to_string()]] {
                let h = Heartbeat {
                    volumes: Some(vols),
                    ..h.clone()
                };
                assert_eq!(Heartbeat::decode(&h.encode()).unwrap(), h);
            }
        }
        assert!(Heartbeat::decode(b"cowhb1 n 1 2 live v1").is_err());
        assert!(Heartbeat::decode(b"cowhb1 n 1 2").is_err());
        assert!(Heartbeat::decode(b"cowhb1 n zz 2 live").is_err());
        assert!(Heartbeat::decode(b"cowpin1 n 1 2 live").is_err());
    }
}
