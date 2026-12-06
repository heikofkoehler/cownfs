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
use std::time::Duration;

use cownfs_core::engine::Fs;
use cownfs_object::namespace::{controller_step, Control, ControlLog, NamespaceLog, NodeWatch};
use cownfs_object::{Bucket, GcPolicy, LivenessPolicy, NodeLease, ObjectVolume, VolumeKeys};

use crate::server::{ClusterView, NsJunction, Shared};

/// How a node is set up.
pub struct ClusterConfig {
    pub bucket: Arc<dyn Bucket>,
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
    sink: Arc<ObjectVolume>,
}

/// One node's agent. See the module docs.
pub struct ClusterAgent {
    cfg: ClusterConfig,
    shared: Shared,
    view: Arc<ClusterView>,
    lease: Arc<NodeLease>,
    watch: Mutex<NodeWatch>,
    owned: Mutex<Option<Owned>>,
    done: std::sync::atomic::AtomicBool,
    events: Box<dyn Fn(AgentEvent) + Send + Sync>,
}

/// A placeholder filesystem for a node that owns no volume: nothing
/// reaches it (the namespace layer answers until a volume is owned),
/// but the server needs an `Fs`.
pub fn placeholder_fs() -> Fs {
    let store: Arc<dyn Bucket> = Arc::new(cownfs_object::MemObjectStore::new());
    cownfs_object::create_volume(store, "placeholder", "none", "none", 1024)
        .expect("in-memory volume")
        .0
}

impl ClusterAgent {
    /// Start the node: beat, and attach the namespace view to `shared`
    /// (call before serving).
    pub fn new(
        cfg: ClusterConfig,
        shared: &mut Shared,
        events: impl Fn(AgentEvent) + Send + Sync + 'static,
    ) -> std::io::Result<Arc<Self>> {
        let lease = NodeLease::start(
            Arc::clone(&cfg.bucket),
            &cfg.root,
            &cfg.node,
            cfg.liveness.clone(),
        )?;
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
        let ns = NamespaceLog::new(Arc::clone(&self.cfg.bucket), &self.cfg.root)
            .and_then(|l| l.head())
            .map_err(|e| e.to_string())?;
        if !ns.junctions.iter().any(|j| j.volume == vol) {
            return Err(format!("no volume {vol} in the namespace"));
        }
        let c = ControlLog::new(Arc::clone(&self.cfg.bucket), &self.cfg.root)
            .and_then(|l| l.reassign(vol, to))
            .map_err(|e| e.to_string())?;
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
            if o.sink.is_fenced() {
                self.finish(AgentEvent::Fenced {
                    volume: o.volume.clone(),
                });
                return Ok(());
            }
        }
        let bucket = &self.cfg.bucket;
        let root = &self.cfg.root;
        let ns = NamespaceLog::new(Arc::clone(bucket), root)?.head()?;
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
            controller_step(bucket, root, &self.cfg.node, &self.cfg.liveness, &mut watch)?
        };
        // Before acting (a takeover may wait a while) and after (it may
        // have changed who serves what).
        self.publish_owners(&ns.junctions)?;
        self.act(&ns.junctions, control.as_ref())?;
        self.publish_owners(&ns.junctions)
    }

    fn publish_owners(&self, js: &[cownfs_object::namespace::Junction]) -> std::io::Result<()> {
        let mut owners = HashMap::new();
        for j in js {
            let keys = VolumeKeys::new(&self.cfg.root, &j.volume)?;
            let log = cownfs_object::ManifestLog::in_bucket(Arc::clone(&self.cfg.bucket), &keys);
            let Some(m) = log.head(0)? else { continue };
            let serves = m.successor.clone().unwrap_or(m.owner);
            if serves == self.cfg.node {
                // Ours, or about to be: never refer clients to ourselves.
                continue;
            }
            // Nobody serves a volume whose owner never beat (mkfs) or
            // stopped: clients get NFS4ERR_DELAY until a node takes it.
            let beat = cownfs_object::liveness::read_heartbeat(
                self.cfg.bucket.as_ref(),
                &self.cfg.root,
                &serves,
            )?;
            let alive = beat.is_some_and(|b| {
                cownfs_object::liveness::Heartbeat::decode(&b).is_ok_and(|h| !h.stopped)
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
        js: &[cownfs_object::namespace::Junction],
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
            ControlLog::new(Arc::clone(&self.cfg.bucket), &self.cfg.root)
                .and_then(|l| l.head())
                .ok()
                .flatten()
                .is_some_and(|c| c.volume_of(&self.cfg.node) == Some(vol))
        };
        let mut last_check = std::time::Instant::now();
        let got = cownfs_object::acquire_volume_unless(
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
                last_check = std::time::Instant::now();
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
        *self.shared.fs.write().unwrap() = fs;
        if !self.cfg.grace.is_zero() {
            self.shared.enter_grace_period_for(self.cfg.grace);
        }
        let gate = Arc::clone(&sink);
        self.view
            .set_own(Some(uuid), Some(Arc::new(move || gate.serving())));
        *self.owned.lock().unwrap() = Some(Owned {
            volume: vol.to_string(),
            sink,
        });
        let why = match why {
            cownfs_object::liveness::Free::Ours => "restart",
            cownfs_object::liveness::Free::Successor => "planned move",
            cownfs_object::liveness::Free::NoHeartbeat => "owner never beat",
            cownfs_object::liveness::Free::Stopped => "owner stopped",
            cownfs_object::liveness::Free::Stale => "owner's heartbeat went still",
            cownfs_object::liveness::Free::NotHeld => "owner restarted without it",
        };
        (self.events)(AgentEvent::Acquired {
            volume: vol.to_string(),
            name: name.to_string(),
            why: why.to_string(),
        });
        Ok(())
    }

    fn hand_off(&self, vol: &str, to: &str) {
        let sink = match self.owned.lock().unwrap().as_ref() {
            Some(o) => Arc::clone(&o.sink),
            None => return,
        };
        let mut fs = self.shared.fs.write().unwrap();
        if let Err(e) = sink.begin_handoff(to) {
            (self.events)(AgentEvent::Note(format!("hand off {vol} to {to}: {e}")));
            return;
        }
        if let Err(e) = fs.commit() {
            sink.cancel_handoff();
            (self.events)(AgentEvent::Note(format!(
                "hand off {vol} to {to}: commit failed: {e:?}"
            )));
            return;
        }
        drop(fs);
        self.finish(AgentEvent::Released {
            volume: vol.to_string(),
            to: to.to_string(),
        });
    }

    fn finish(&self, ev: AgentEvent) {
        self.view.set_own(None, Some(Arc::new(|| false)));
        self.done.store(true, std::sync::atomic::Ordering::SeqCst);
        (self.events)(ev);
    }
}
