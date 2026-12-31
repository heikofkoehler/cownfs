//! Cluster mode (plan phase 4): a node of a cluster on one bucket.
//!
//! Every node serves the namespace root (see [`crate::server::ClusterView`])
//! and owns at most one volume. A [`ClusterAgent`] runs the node's
//! rounds, one per heartbeat interval:
//!
//! 1. Read the namespace log and publish the junction table.
//! 2. Run the controller step: every node does, only the controller
//!    (or a node replacing a dead one) writes `cluster/ctl/`.
//! 3. Read each volume's manifest head to learn who serves it (the
//!    owner, or the successor of a planned move) and publish where
//!    clients find it, for `fs_locations`.
//! 4. Act on the newest assignment: take over the volume assigned to
//!    this node (waiting until it is free, as a standby does), or hand
//!    the owned volume to the node it was moved to.
//!
//! A node that hands its volume off or finds it fenced is done
//! ([`AgentEvent::Released`], [`AgentEvent::Fenced`]); the server
//! process exits and comes back as a fresh node, so no state of the
//! old volume outlives it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::Fs;
use churnfs_object::namespace::{controller_step, Control, ControlLog, NamespaceLog, NodeWatch};
use churnfs_object::{Bucket, GcPolicy, LivenessPolicy, NodeLease, ObjectVolume, VolumeKeys};

use crate::server::{ClusterView, NsJunction, Shared};
use crate::state::StateLogRecord;

/// How a node is set up.
pub struct ClusterConfig {
    pub bucket: Arc<dyn Bucket>,
    /// The store handle for this node's heartbeat and ownership checks, with
    /// the limits of [`LivenessPolicy::limits`]. None: use `bucket`.
    pub liveness_bucket: Option<Arc<dyn Bucket>>,
    /// Key prefix of the cluster in the bucket.
    pub root: String,
    pub node: String,
    pub liveness: LivenessPolicy,
    /// GC policy for the volume this node takes over (None: default).
    pub gc: Option<GcPolicy>,
    /// Grace period after taking a volume over (RFC 7530 §8.4).
    pub grace: Duration,
    /// How clients reach a node, by node id (for `fs_locations`).
    pub address_of: Arc<dyn Fn(&str) -> String + Send + Sync>,
}

/// What the agent reports to its host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentEvent {
    /// Took over `volume` (junction `name`).
    Acquired {
        volume: String,
        name: String,
        why: String,
    },
    /// Handed `volume` off to `to` (committed): stop serving and exit.
    Released { volume: String, to: String },
    /// Another node took `volume` over: stop serving and exit.
    Fenced { volume: String },
    /// Something to log.
    Note(String),
}

struct Owned {
    volume: String,
    uuid: [u8; 16],
    sink: Arc<ObjectVolume>,
}

const STATE_MAGIC: &[u8; 4] = b"CWST";

/// NFS state as a planned move stores it in the volume (plan 5b).
pub fn encode_state(records: &[StateLogRecord]) -> Vec<u8> {
    let mut out = STATE_MAGIC.to_vec();
    out.extend_from_slice(&(records.len() as u32).to_be_bytes());
    for r in records {
        let b = r.encode();
        out.extend_from_slice(&(b.len() as u32).to_be_bytes());
        out.extend_from_slice(&b);
    }
    out
}

pub fn decode_state(raw: &[u8]) -> std::io::Result<Vec<StateLogRecord>> {
    let bad = || {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "malformed handed-over state",
        )
    };
    let rest = raw.strip_prefix(STATE_MAGIC).ok_or_else(bad)?;
    let n = u32::from_be_bytes(rest.get(..4).ok_or_else(bad)?.try_into().unwrap());
    let mut rest = &rest[4..];
    let mut out = Vec::with_capacity(n as usize);
    for _ in 0..n {
        let len = u32::from_be_bytes(rest.get(..4).ok_or_else(bad)?.try_into().unwrap()) as usize;
        let body = rest.get(4..4 + len).ok_or_else(bad)?;
        let (r, used) = StateLogRecord::decode(body).ok_or_else(bad)?;
        if used != len {
            return Err(bad());
        }
        out.push(r);
        rest = &rest[4 + len..];
    }
    if !rest.is_empty() {
        return Err(bad());
    }
    Ok(out)
}

/// One node's agent. See the module docs.
pub struct ClusterAgent {
    cfg: ClusterConfig,
    shared: Shared,
    view: Arc<ClusterView>,
    lease: Arc<NodeLease>,
    ns: Arc<NamespaceLog>,
    ctl: Arc<ControlLog>,
    /// When the logs were last trimmed (or this node started), and the
    /// thread that did it.
    trimmed: Mutex<(Instant, Option<std::thread::JoinHandle<()>>)>,
    watch: Mutex<NodeWatch>,
    owned: Mutex<Option<Owned>>,
    done: std::sync::atomic::AtomicBool,
    events: Box<dyn Fn(AgentEvent) + Send + Sync>,
}

/// How often the controller trims the namespace and control logs.
const TRIM_INTERVAL: Duration = Duration::from_secs(3600);

/// Trim both logs in a thread, so that a round never waits for it.
fn trim_logs(
    ns: Arc<NamespaceLog>,
    ctl: Arc<ControlLog>,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("trim-logs".into())
        .spawn(move || {
            for (name, r) in [("namespace", ns.trim()), ("control", ctl.trim())] {
                if let Err(e) = r {
                    eprintln!("trimming the {name} log failed: {e}");
                }
            }
        })
}

/// A placeholder filesystem for a node that owns no volume: nothing
/// reaches it (the namespace layer answers until a volume is owned),
/// but the server needs an `Fs`.
/// A plain in-memory device, not a volume: a volume's manifest log
/// would go wherever this process keeps logs (etcd, plan 5a).
pub fn placeholder_fs() -> Fs {
    let dev = Arc::new(churnfs_object::MemObjectDevice::new(1024));
    Fs::format_on(dev, 1024).expect("in-memory filesystem")
}

impl ClusterAgent {
    /// Start the node: beat, and attach the namespace view to `shared`
    /// (call before serving).
    pub fn new(
        cfg: ClusterConfig,
        shared: &mut Shared,
        events: impl Fn(AgentEvent) + Send + Sync + 'static,
    ) -> std::io::Result<Arc<Self>> {
        let ns = Arc::new(NamespaceLog::new(Arc::clone(&cfg.bucket), &cfg.root)?);
        let ctl = Arc::new(ControlLog::new(Arc::clone(&cfg.bucket), &cfg.root)?);
        let lease = NodeLease::start(
            Arc::clone(cfg.liveness_bucket.as_ref().unwrap_or(&cfg.bucket)),
            &cfg.root,
            &cfg.node,
            cfg.liveness.clone(),
        )?;
        // Clientids and stateids carry the server id, and state moves
        // between nodes with a volume (plan 5b): unless one was given,
        // every process takes a random one, so a restarted node never
        // reissues ids its previous process handed out.
        if shared.state.server_id() == 0 {
            let mut b = [0u8; 4];
            use std::io::Read;
            std::fs::File::open("/dev/urandom")?.read_exact(&mut b)?;
            shared.set_server_id(u32::from_le_bytes(b).max(1));
        }
        let view = Arc::new(ClusterView::new(crate::server::ns_uuid_for(&cfg.root)));
        shared.cluster = Some(Arc::clone(&view));
        // The stale-read bound is per volume, applied by the namespace
        // layer; the whole-server gate would also stop the root.
        shared.serving_gate = None;
        let me = Arc::new(Self {
            cfg,
            shared: shared.clone(),
            view,
            lease,
            ns,
            ctl,
            trimmed: Mutex::new((Instant::now(), None)),
            watch: Mutex::new(NodeWatch::default()),
            owned: Mutex::new(None),
            done: std::sync::atomic::AtomicBool::new(false),
            events: Box::new(events),
        });
        let weak = Arc::downgrade(&me);
        shared.admin_move = Some(Arc::new(move |vol: &str, to: &str| {
            let me = weak.upgrade().ok_or("node is shutting down")?;
            me.request_move(vol, to)
        }));
        Ok(me)
    }

    pub fn node(&self) -> &str {
        &self.cfg.node
    }

    pub fn lease(&self) -> &Arc<NodeLease> {
        &self.lease
    }

    /// The volume this node owns now.
    pub fn owned_volume(&self) -> Option<String> {
        self.owned
            .lock()
            .unwrap()
            .as_ref()
            .map(|o| o.volume.clone())
    }

    /// True once the node released or lost its volume.
    pub fn is_done(&self) -> bool {
        self.done.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// An operator's planned move: assign `vol` to `to`. The owner
    /// hands it off on its next round; `to` takes it without waiting.
    pub fn request_move(&self, vol: &str, to: &str) -> Result<String, String> {
        let ns = self.ns.head().map_err(|e| e.to_string())?;
        if !ns.junctions.iter().any(|j| j.volume == vol) {
            return Err(format!("no volume {vol} in the namespace"));
        }
        let c = self.ctl.reassign(vol, to).map_err(|e| e.to_string())?;
        Ok(format!(
            "{vol} assigned to {to} (control generation {})",
            c.generation
        ))
    }

    /// Run rounds in a thread until the node is done.
    pub fn spawn(self: &Arc<Self>) -> std::thread::JoinHandle<()> {
        let me = Arc::clone(self);
        std::thread::spawn(move || {
            while !me.is_done() {
                if let Err(e) = me.round() {
                    (me.events)(AgentEvent::Note(format!("cluster round failed: {e}")));
                }
                std::thread::sleep(me.cfg.liveness.interval);
            }
        })
    }

    /// One round. See the module docs.
    pub fn round(&self) -> std::io::Result<()> {
        if self.is_done() {
            return Ok(());
        }
        if let Some(o) = self.owned.lock().unwrap().as_ref() {
            // The last commit of a move, retried in the background after
            // an unknown outcome, went through.
            if o.sink.handed_off() {
                self.released(&o.volume, &o.sink);
                return Ok(());
            }
            if o.sink.is_fenced() {
                self.finish(AgentEvent::Fenced {
                    volume: o.volume.clone(),
                });
                return Ok(());
            }
        }
        let bucket = &self.cfg.bucket;
        let root = &self.cfg.root;
        // Before the namespace, see `controller_step`; but a failure here
        // must not keep new junctions from being published.
        let head = self.ctl.head();
        let ns = self.ns.head()?;
        self.view.set_junctions(
            ns.junctions
                .iter()
                .map(|j| NsJunction {
                    name: j.name.clone(),
                    uuid: j.uuid,
                })
                .collect(),
        );
        let control = {
            let mut watch = self.watch.lock().unwrap();
            controller_step(
                bucket,
                root,
                &self.cfg.node,
                &self.cfg.liveness,
                &mut watch,
                &self.ctl,
                head?,
                &ns,
            )?
        };
        // Before acting, which may wait long or fail every round.
        self.trim_if_due(control.as_ref());
        // Before acting (a takeover may wait a while) and after (it may
        // have changed who serves what).
        self.publish_owners(&ns.junctions)?;
        self.act(&ns.junctions, control.as_ref())?;
        self.publish_owners(&ns.junctions)
    }

    /// If this node is the controller, trim the logs about once an hour.
    /// Any node could; one is enough.
    fn trim_if_due(&self, control: Option<&Control>) {
        if control.is_none_or(|c| c.controller != self.cfg.node) {
            return;
        }
        let mut trimmed = self.trimmed.lock().unwrap();
        let (at, running) = &mut *trimmed;
        if at.elapsed() < TRIM_INTERVAL || running.as_ref().is_some_and(|t| !t.is_finished()) {
            return;
        }
        *at = Instant::now();
        match trim_logs(Arc::clone(&self.ns), Arc::clone(&self.ctl)) {
            Ok(t) => *running = Some(t),
            Err(e) => eprintln!("trimming the cluster logs failed: {e}"),
        }
    }

    fn publish_owners(&self, js: &[churnfs_object::namespace::Junction]) -> std::io::Result<()> {
        let mut owners = HashMap::new();
        for j in js {
            let keys = VolumeKeys::new(&self.cfg.root, &j.volume)?;
            let log = churnfs_object::ManifestLog::in_bucket(Arc::clone(&self.cfg.bucket), &keys);
            let Some(m) = log.head(0)? else { continue };
            let serves = m.successor.clone().unwrap_or(m.owner);
            if serves == self.cfg.node {
                // Ours, or about to be: never refer clients to ourselves.
                continue;
            }
            // Nobody serves a volume whose owner never beat (mkfs) or
            // stopped: clients get NFS4ERR_DELAY until a node takes it.
            let beat = churnfs_object::liveness::read_heartbeat(
                self.cfg.bucket.as_ref(),
                &self.cfg.root,
                &serves,
            )?;
            let alive = beat.is_some_and(|b| {
                churnfs_object::liveness::Heartbeat::decode(&b).is_ok_and(|h| !h.stopped)
            });
            if !alive {
                continue;
            }
            owners.insert(j.uuid, (self.cfg.address_of)(&serves));
        }
        self.view.set_owners(owners);
        Ok(())
    }

    fn act(
        &self,
        js: &[churnfs_object::namespace::Junction],
        control: Option<&Control>,
    ) -> std::io::Result<()> {
        let assigned = control.and_then(|c| c.volume_of(&self.cfg.node).map(str::to_string));
        let owned = self.owned_volume();
        match (owned, assigned) {
            (Some(have), want) if want.as_deref() != Some(have.as_str()) => {
                // Moved away: hand off to the node it is assigned to now.
                let to = control.and_then(|c| c.assignments.get(&have).cloned());
                if let Some(to) = to {
                    self.hand_off(&have, &to);
                }
                Ok(())
            }
            (None, Some(want)) => {
                let Some(j) = js.iter().find(|j| j.volume == want) else {
                    return Ok(());
                };
                self.acquire(&want, &j.name, j.uuid)
            }
            _ => Ok(()),
        }
    }

    fn acquire(&self, vol: &str, name: &str, uuid: [u8; 16]) -> std::io::Result<()> {
        let still_assigned = || {
            self.ctl
                .head()
                .ok()
                .flatten()
                .is_some_and(|c| c.volume_of(&self.cfg.node) == Some(vol))
        };
        let mut last_check = Instant::now();
        let got = churnfs_object::acquire_volume_unless(
            &self.cfg.bucket,
            &self.cfg.root,
            vol,
            &self.lease,
            |m| (self.events)(AgentEvent::Note(m.to_string())),
            || {
                // Asked every poll; read the control log about once a
                // heartbeat interval.
                if last_check.elapsed() < self.cfg.liveness.interval {
                    return false;
                }
                last_check = Instant::now();
                !still_assigned()
            },
        )
        .map_err(|e| std::io::Error::other(format!("take over {vol}: {e:?}")))?;
        let Some((fs, sink, why)) = got else {
            (self.events)(AgentEvent::Note(format!(
                "volume {vol} was assigned elsewhere while waiting"
            )));
            return Ok(());
        };
        if fs.uuid() != uuid {
            return Err(std::io::Error::other(format!(
                "volume {vol}: uuid does not match the namespace"
            )));
        }
        if let Some(p) = &self.cfg.gc {
            sink.set_gc_policy(p.clone());
        }
        sink.start_gc_thread();
        // A planned move hands its NFS state over: clients keep their
        // opens and locks, and nobody needs a grace period to reclaim.
        let mut handed_over = None;
        if why == churnfs_object::liveness::Free::Successor {
            match self.take_state(vol, sink.last_manifest().generation - 1) {
                Ok(n) => handed_over = n,
                Err(e) => (self.events)(AgentEvent::Note(format!(
                    "volume {vol}: handed-over state unusable ({e}); clients reclaim"
                ))),
            }
        }
        self.shared.fs.write().unwrap().replace_with(fs);
        if let Some(n) = handed_over {
            (self.events)(AgentEvent::Note(format!(
                "volume {vol}: took over {n} state records, no grace period"
            )));
        } else if !self.cfg.grace.is_zero() {
            self.shared.enter_grace_period_for(self.cfg.grace);
        }
        let gate = Arc::clone(&sink);
        self.view
            .set_own(Some(uuid), Some(Arc::new(move || gate.serving())));
        *self.owned.lock().unwrap() = Some(Owned {
            volume: vol.to_string(),
            uuid,
            sink,
        });
        let why = match why {
            churnfs_object::liveness::Free::Ours => "restart",
            churnfs_object::liveness::Free::Successor => "planned move",
            churnfs_object::liveness::Free::NoHeartbeat => "owner never beat",
            churnfs_object::liveness::Free::Stopped => "owner stopped",
            churnfs_object::liveness::Free::Stale => "owner's heartbeat went still",
            churnfs_object::liveness::Free::NotHeld => "owner restarted without it",
        };
        (self.events)(AgentEvent::Acquired {
            volume: vol.to_string(),
            name: name.to_string(),
            why: why.to_string(),
        });
        Ok(())
    }

    /// Import the state a planned move stored under generation `gen`;
    /// `None` if there is none.
    fn take_state(&self, vol: &str, gen: u64) -> std::io::Result<Option<usize>> {
        let key = VolumeKeys::new(&self.cfg.root, vol)?.handoff_state(gen);
        let Some(raw) = self.cfg.bucket.get(&key)? else {
            return Ok(None);
        };
        let records = decode_state(&raw)?;
        let n = self.shared.state.import_records(&records);
        let _ = self.cfg.bucket.delete(&key);
        Ok(Some(n))
    }

    fn hand_off(&self, vol: &str, to: &str) {
        let (sink, uuid) = match self.owned.lock().unwrap().as_ref() {
            Some(o) => (Arc::clone(&o.sink), o.uuid),
            None => return,
        };
        let mut fs = self.shared.fs.write().unwrap();
        // Commit first: a commit left by a failed upload must not be the
        // one that names the successor, because nothing can follow it.
        // Under the write lock nothing new can be staged before the last
        // commit below.
        let committed = fs.commit();
        if sink.handed_off() {
            // It was the last commit of an earlier try, whose outcome was
            // unknown. Nothing can follow it, so `committed` may be an error.
            drop(fs);
            self.released(vol, &sink);
            return;
        }
        if let Err(e) = committed {
            (self.events)(AgentEvent::Note(format!(
                "hand off {vol} to {to}: commit failed: {e:?}"
            )));
            return;
        }
        // Stop serving the volume (clients get NFS4ERR_DELAY until they
        // follow it), so the state written below is final.
        let gate = Arc::clone(&sink);
        let resume = || {
            self.view
                .set_own(Some(uuid), Some(Arc::new(move || gate.serving())))
        };
        self.view.set_own(Some(uuid), Some(Arc::new(|| false)));
        let gen = sink.last_manifest().generation + 1;
        let state = encode_state(&self.shared.state.export_records());
        let stored = VolumeKeys::new(&self.cfg.root, vol)
            .and_then(|k| self.cfg.bucket.put(&k.handoff_state(gen), state));
        if let Err(e) = stored {
            // Not fatal: the successor runs a grace period instead.
            (self.events)(AgentEvent::Note(format!(
                "hand off {vol} to {to}: state not stored ({e}); clients will reclaim"
            )));
        }
        if let Err(e) = sink.begin_handoff(to) {
            resume();
            (self.events)(AgentEvent::Note(format!("hand off {vol} to {to}: {e}")));
            return;
        }
        if let Err(e) = fs.commit() {
            let state = if sink.cancel_handoff() {
                ""
            } else {
                "; the move may already be visible: not serving, retrying"
            };
            // After a refused cancel the sink itself still says no.
            resume();
            (self.events)(AgentEvent::Note(format!(
                "hand off {vol} to {to}: commit failed: {e:?}{state}"
            )));
            return;
        }
        drop(fs);
        self.released(vol, &sink);
    }

    /// The manifest naming the successor is committed: done.
    fn released(&self, vol: &str, sink: &ObjectVolume) {
        self.finish(AgentEvent::Released {
            volume: vol.to_string(),
            to: sink.last_manifest().successor.unwrap_or_default(),
        });
    }

    fn finish(&self, ev: AgentEvent) {
        self.view.set_own(None, Some(Arc::new(|| false)));
        self.done.store(true, std::sync::atomic::Ordering::SeqCst);
        (self.events)(ev);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_blob_roundtrip() {
        let recs = vec![
            StateLogRecord::ClientConfirmed {
                clientid: 7,
                verifier: [3; 8],
                name: b"n".to_vec(),
            },
            StateLogRecord::Close {
                stateid: crate::nfs4::StateId {
                    seqid: 2,
                    other: [9; 12],
                },
            },
        ];
        let raw = encode_state(&recs);
        let back = decode_state(&raw).unwrap();
        assert_eq!(format!("{back:?}"), format!("{recs:?}"));
        assert!(decode_state(&raw[..raw.len() - 1]).is_err());
        assert!(decode_state(b"nope").is_err());
    }

    /// The controller trims once an hour, other nodes never.
    #[test]
    fn only_the_controller_trims_and_rarely() {
        let bucket: Arc<dyn Bucket> = Arc::new(churnfs_object::MemObjectStore::new());
        let cfg = ClusterConfig {
            bucket: Arc::clone(&bucket),
            liveness_bucket: None,
            root: "c".into(),
            node: "n1".into(),
            liveness: LivenessPolicy::default(),
            gc: None,
            grace: Duration::ZERO,
            address_of: Arc::new(|n: &str| n.to_string()),
        };
        let mut shared = Shared::new(placeholder_fs());
        let agent = ClusterAgent::new(cfg, &mut shared, |_| {}).unwrap();
        let by = |n: &str| Control {
            controller: n.into(),
            ..Control::default()
        };
        let started = || agent.trimmed.lock().unwrap().1.is_some();
        agent.trim_if_due(Some(&by("n1")));
        assert!(!started(), "not in the first hour");
        let long_ago = Instant::now().checked_sub(TRIM_INTERVAL).unwrap();
        agent.trimmed.lock().unwrap().0 = long_ago;
        agent.trim_if_due(None);
        agent.trim_if_due(Some(&by("n2")));
        assert!(!started(), "not the controller");
        agent.trim_if_due(Some(&by("n1")));
        assert!(started());
        assert!(agent.trimmed.lock().unwrap().0 > long_ago);
        let _ = agent.lease().stop();
    }

    #[test]
    fn trim_logs_trims_both() {
        use churnfs_object::caslog::Retention;
        let bucket: Arc<dyn Bucket> = Arc::new(churnfs_object::MemObjectStore::new());
        let keep = Retention {
            entries: 2,
            age: Duration::ZERO,
        };
        let ns = Arc::new(NamespaceLog::with_retention(Arc::clone(&bucket), "c", keep).unwrap());
        let ctl = Arc::new(ControlLog::with_retention(Arc::clone(&bucket), "c", keep).unwrap());
        for generation in 1..=5 {
            ns.update(|_| Ok(())).unwrap();
            let c = Control {
                generation,
                controller: "n".into(),
                ..Control::default()
            };
            assert!(ctl.append(&c).unwrap());
        }
        trim_logs(Arc::clone(&ns), Arc::clone(&ctl))
            .unwrap()
            .join()
            .unwrap();
        for dir in ["c/cluster/ns", "c/cluster/ctl"] {
            assert_eq!(bucket.list_after(dir, None).unwrap().len(), 3, "{dir}");
        }
        assert_eq!(ns.head().unwrap().generation, 5);
        assert_eq!(ctl.head().unwrap().unwrap().generation, 5);
    }
}
