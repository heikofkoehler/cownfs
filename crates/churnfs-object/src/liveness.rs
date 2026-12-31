//! Node heartbeats, the stale-read bound and waiting for a dead owner
//! (plan step 3a; design "Ownership and fencing" and "Crash handling").
//!
//! Fencing (a replaced owner's next commit fails) needs no clocks. What
//! it does not cover is reads: a replaced owner could keep answering
//! from memory. So:
//!
//! - Every node overwrites `cluster/nodes/<node>` each heartbeat
//!   interval. The object changes on every beat (a sequence number).
//! - A **liveness round** starts at `t0`, checks that each volume the
//!   node owns still has no newer generation, then writes the
//!   heartbeat. Only if the heartbeat write succeeds do the volumes
//!   that passed count as confirmed at `t0`.
//! - An owner serves a volume only within `T` (`stale_after`) of its
//!   last confirmation.
//! - A taker takes a volume over only after the owner's heartbeat has
//!   not changed for `T + margin`, measured on the taker's own clock
//!   from when it last saw it change.
//!
//! The owner's last confirmation `t0` precedes its last heartbeat write,
//! which precedes the taker seeing it, so the owner stops serving at
//! `t0 + T`, before the taker moves at `seen + T + margin`. Only clock
//! *rates* matter (monotonic clocks, the margin absorbs drift and
//! request latency), never synchronized time.
//!
//! A node that stops cleanly writes a final heartbeat marked `stopped`
//! after it stopped serving: its volumes can be taken over at once. A
//! node with no heartbeat object never ran as a cluster node (mkfs, an
//! older build); its volumes too are free at once. A volume whose
//! manifest names this node, or names it as `successor` (a planned
//! move), is taken over at once.

use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError};

use crate::keys::{ClusterKeys, VolumeKeys};
use crate::manifest::{Manifest, ManifestLog};
use crate::volume::{open_volume_at, ObjectVolume};
use crate::Bucket;

const HB_MAGIC: &str = "cowhb1";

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
}

impl NodeLease {
    /// Write the first heartbeat (it must succeed: a node announces
    /// itself before it takes anything over) and start beating.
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
        });
        lease.beat(false)?;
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

    fn beat(&self, stopped: bool) -> io::Result<()> {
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
        let hb = Heartbeat {
            node: self.node.clone(),
            incarnation: self.incarnation,
            seq: self.seq.fetch_add(1, Ordering::SeqCst) + 1,
            stopped,
            volumes: Some(volumes),
        };
        self.bucket.put(&self.key, hb.encode())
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
        self.beat(false)
    }

    /// Bound `v`'s stale reads by this lease and confirm it now. It
    /// serves from the first round that succeeds.
    pub fn add_volume(&self, v: &Arc<ObjectVolume>) {
        v.set_stale_bound(Some(self.policy.stale_after));
        self.volumes.lock().unwrap().push(Arc::downgrade(v));
        self.round();
    }

    /// One liveness round (the background thread runs one per interval).
    pub fn round(&self) {
        let _one = self.round.lock().unwrap();
        if self.stopped.load(Ordering::SeqCst) {
            return;
        }
        let t0 = Instant::now();
        let vols: Vec<Arc<ObjectVolume>> = {
            let mut v = self.volumes.lock().unwrap();
            v.retain(|w| w.strong_count() > 0);
            v.iter().filter_map(Weak::upgrade).collect()
        };
        let mut held = Vec::new();
        for v in vols {
            match v.check_head() {
                Ok(true) => held.push(v),
                Ok(false) => v.mark_fenced(),
                Err(_) => {}
            }
        }
        if self.beat(false).is_ok() {
            for v in held {
                v.confirm(t0);
            }
        }
    }

    /// Clean stop: no more rounds, then a final `stopped` heartbeat so
    /// takers need not wait. Call only after the node stopped serving
    /// and committed its volumes.
    pub fn stop(&self) -> io::Result<()> {
        let _one = self.round.lock().unwrap();
        self.stopped.store(true, Ordering::SeqCst);
        self.beat(true)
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
    note: impl FnMut(&str),
) -> Result<(Manifest, Free), FsError> {
    wait_free(bucket, root, vol, node, policy, note, || false).map(|r| r.expect("never cancelled"))
}

/// [`wait_until_free`], giving up (`Ok(None)`) once `cancel` says so;
/// asked between polls.
fn wait_free(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    vol: &str,
    node: &str,
    policy: &LivenessPolicy,
    mut note: impl FnMut(&str),
    mut cancel: impl FnMut() -> bool,
) -> Result<Option<(Manifest, Free)>, FsError> {
    let io_err = |e: io::Error| FsError::Store(churnfs_core::store::StoreError::Io(e));
    let keys = VolumeKeys::new(root, vol).map_err(io_err)?;
    let log = ManifestLog::in_bucket(Arc::clone(bucket), &keys);
    // (owner, heartbeat bytes, when they last changed)
    let mut watching: Option<(String, Vec<u8>, Instant)> = None;
    let poll = (policy.interval / 2).max(Duration::from_millis(10));
    loop {
        let head = log.head(0).map_err(io_err)?.ok_or(FsError::NotFound)?;
        if head.owner == node {
            return Ok(Some((head, Free::Ours)));
        }
        if head.successor.as_deref() == Some(node) {
            return Ok(Some((head, Free::Successor)));
        }
        let Some(raw) = read_heartbeat(bucket.as_ref(), root, &head.owner).map_err(io_err)? else {
            return Ok(Some((head, Free::NoHeartbeat)));
        };
        match Heartbeat::decode(&raw) {
            Ok(h) if h.stopped => return Ok(Some((head, Free::Stopped))),
            Ok(Heartbeat {
                volumes: Some(v), ..
            }) if !v.iter().any(|x| x == vol) => return Ok(Some((head, Free::NotHeld))),
            _ => {}
        }
        match &mut watching {
            Some((owner, last, since)) if *owner == head.owner => {
                if *last != raw {
                    *last = raw;
                    *since = Instant::now();
                }
            }
            _ => {
                note(&format!(
                    "volume {vol} is owned by '{}': waiting for its heartbeat to stop",
                    head.owner
                ));
                watching = Some((head.owner.clone(), raw, Instant::now()));
            }
        }
        let since = watching.as_ref().map(|w| w.2).expect("set above");
        if since.elapsed() >= policy.takeover_wait() {
            return Ok(Some((head, Free::Stale)));
        }
        if cancel() {
            return Ok(None);
        }
        std::thread::sleep(poll);
    }
}

/// Wait until `vol` is free, take it over and bound it by `lease`.
/// Losing a takeover race to another node means waiting again, now for
/// the winner.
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
pub fn acquire_volume_unless(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    vol: &str,
    lease: &NodeLease,
    mut note: impl FnMut(&str),
    mut cancel: impl FnMut() -> bool,
) -> Result<Option<(Fs, Arc<ObjectVolume>, Free)>, FsError> {
    loop {
        let Some((head, why)) = wait_free(
            bucket,
            root,
            vol,
            lease.node(),
            lease.policy(),
            &mut note,
            &mut cancel,
        )?
        else {
            return Ok(None);
        };
        // Announce the takeover before committing it (see `acquiring`).
        lease
            .set_acquiring(vol, true)
            .map_err(|e| FsError::Store(churnfs_core::store::StoreError::Io(e)))?;
        let opened = open_volume_at(Arc::clone(bucket), root, vol, lease.node(), head.generation);
        if let Ok((_, sink)) = &opened {
            lease.add_volume(sink);
        }
        let _ = lease.set_acquiring(vol, false);
        match opened {
            Ok((fs, sink)) => {
                return Ok(Some((fs, sink, why)));
            }
            Err(FsError::Fenced) => note(&format!(
                "volume {vol}: another node took generation {} first",
                head.generation + 1
            )),
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
