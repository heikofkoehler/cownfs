//! The namespace map and the controller (plan step 4b; design "Global
//! namespace and routing").
//!
//! - `cluster/ns/<gen>`: write-once log of the junction table, junction
//!   name → volume id (+ the volume's uuid, which filehandles carry, so
//!   any node can tell which volume a handle belongs to).
//! - `cluster/ctl/<gen>`: write-once log of controller decisions: which
//!   node is the controller and which node each volume is assigned to.
//!   Whoever creates the next entry decides; the manifest log still
//!   arbitrates ownership, so a stale or duplicated decision cannot
//!   break safety, only delay placement.
//!
//! Both logs change rarely; nodes poll them every heartbeat interval.
//! The controller trims them ([`Retention`]).

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::Arc;
use std::time::Instant;

use crate::caslog::{CasError, LogTail, Retention};
use crate::keys::{validate_id, ClusterKeys, VolumeKeys};
use crate::liveness::{Heartbeat, LivenessPolicy};
use crate::manifest::ManifestLog;
use crate::Bucket;

const NS_MAGIC: &str = "cowns1";
const CTL_MAGIC: &str = "cowctl1";

fn bad(m: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, m.into())
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex16(s: &str) -> io::Result<[u8; 16]> {
    if s.len() != 32 {
        return Err(bad("bad uuid"));
    }
    let mut out = [0u8; 16];
    for (i, o) in out.iter_mut().enumerate() {
        *o = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).map_err(|_| bad("bad uuid"))?;
    }
    Ok(out)
}

/// One junction of the namespace root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Junction {
    pub name: String,
    pub volume: String,
    pub uuid: [u8; 16],
}

/// The junction table at one generation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Namespace {
    pub generation: u64,
    /// Sorted by name, unique names and volumes.
    pub junctions: Vec<Junction>,
}

impl Namespace {
    pub fn encode(&self) -> Vec<u8> {
        let mut s = format!("{NS_MAGIC} {}\n", self.generation);
        for j in &self.junctions {
            s.push_str(&format!("j {} {} {}\n", j.name, j.volume, hex(&j.uuid)));
        }
        s.into_bytes()
    }

    pub fn decode(raw: &[u8]) -> io::Result<Self> {
        let text = std::str::from_utf8(raw).map_err(|_| bad("namespace not utf-8"))?;
        let mut lines = text.lines();
        let head: Vec<&str> = lines.next().unwrap_or("").split_whitespace().collect();
        if head.len() != 2 || head[0] != NS_MAGIC {
            return Err(bad("not a namespace entry"));
        }
        let mut ns = Namespace {
            generation: head[1].parse().map_err(|_| bad("bad generation"))?,
            junctions: Vec::new(),
        };
        for line in lines {
            let f: Vec<&str> = line.split_whitespace().collect();
            match f.as_slice() {
                ["j", name, vol, uuid] => ns.junctions.push(Junction {
                    name: name.to_string(),
                    volume: vol.to_string(),
                    uuid: unhex16(uuid)?,
                }),
                [] => {}
                _ => return Err(bad(format!("bad namespace line {line:?}"))),
            }
        }
        ns.validate()?;
        Ok(ns)
    }

    pub fn validate(&self) -> io::Result<()> {
        for j in &self.junctions {
            validate_id("junction name", &j.name)?;
            validate_id("volume id", &j.volume)?;
        }
        for w in self.junctions.windows(2) {
            if w[1].name <= w[0].name {
                return Err(bad(format!("junctions out of order at {}", w[1].name)));
            }
        }
        let mut vols: Vec<&str> = self.junctions.iter().map(|j| j.volume.as_str()).collect();
        vols.sort_unstable();
        if vols.windows(2).any(|w| w[0] == w[1]) {
            return Err(bad("a volume has two junctions"));
        }
        Ok(())
    }

    pub fn by_name(&self, name: &str) -> Option<&Junction> {
        self.junctions.iter().find(|j| j.name == name)
    }

    pub fn by_uuid(&self, uuid: &[u8; 16]) -> Option<&Junction> {
        self.junctions.iter().find(|j| &j.uuid == uuid)
    }
}

/// Append-only log of [`Namespace`] generations.
pub struct NamespaceLog {
    log: LogTail,
}

impl NamespaceLog {
    pub fn new(bucket: Arc<dyn Bucket>, root: &str) -> io::Result<Self> {
        Self::with_retention(bucket, root, Retention::default())
    }

    /// With another retention than every other process uses (tests).
    pub fn with_retention(
        bucket: Arc<dyn Bucket>,
        root: &str,
        keep: Retention,
    ) -> io::Result<Self> {
        let log = crate::etcd::open_log(bucket, &ClusterKeys::new(root)?.ns_dir());
        Ok(Self {
            log: LogTail::new(log, keep),
        })
    }

    /// Delete old entries. Returns how many went.
    pub fn trim(&self) -> io::Result<u64> {
        self.log.trim()
    }

    /// The newest table (generation 0 and empty if none yet).
    pub fn head(&self) -> io::Result<Namespace> {
        let Some((gen, bytes)) = self.log.head()? else {
            return Ok(Namespace::default());
        };
        let ns = Namespace::decode(&bytes).and_then(|ns| {
            if ns.generation != gen {
                return Err(bad("namespace entry names another generation"));
            }
            Ok(ns)
        });
        if ns.is_err() {
            // Read it again next time: the read may have been at fault.
            self.log.forget();
        }
        ns
    }

    /// Change the table with `f` and append it; retries on races.
    pub fn update(
        &self,
        mut f: impl FnMut(&mut Vec<Junction>) -> io::Result<()>,
    ) -> io::Result<Namespace> {
        loop {
            let head = self.head()?;
            let mut next = head.clone();
            next.generation += 1;
            f(&mut next.junctions)?;
            next.junctions.sort_by(|a, b| a.name.cmp(&b.name));
            next.validate()?;
            match self.log.append(next.generation, &next.encode()) {
                Ok(()) => return Ok(next),
                Err(CasError::Exists) => continue,
                Err(CasError::Io(e)) => return Err(e),
            }
        }
    }

    /// Add junction `name` for volume `vol` (its uuid read from the
    /// volume's manifest).
    pub fn add(
        &self,
        bucket: &Arc<dyn Bucket>,
        root: &str,
        name: &str,
        vol: &str,
    ) -> io::Result<Namespace> {
        let keys = VolumeKeys::new(root, vol)?;
        let m = ManifestLog::in_bucket(Arc::clone(bucket), &keys)
            .head(0)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("no volume {vol}")))?;
        let j = Junction {
            name: name.to_string(),
            volume: vol.to_string(),
            uuid: m.uuid,
        };
        self.update(|js| {
            if js.iter().any(|x| x.name == j.name || x.volume == j.volume) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "junction exists",
                ));
            }
            js.push(j.clone());
            Ok(())
        })
    }
}

/// A controller decision.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Control {
    pub generation: u64,
    pub controller: String,
    /// volume → node.
    pub assignments: BTreeMap<String, String>,
}

impl Control {
    pub fn encode(&self) -> Vec<u8> {
        let mut s = format!("{CTL_MAGIC} {} {}\n", self.generation, self.controller);
        for (v, n) in &self.assignments {
            s.push_str(&format!("a {v} {n}\n"));
        }
        s.into_bytes()
    }

    pub fn decode(raw: &[u8]) -> io::Result<Self> {
        let text = std::str::from_utf8(raw).map_err(|_| bad("control not utf-8"))?;
        let mut lines = text.lines();
        let head: Vec<&str> = lines.next().unwrap_or("").split_whitespace().collect();
        if head.len() != 3 || head[0] != CTL_MAGIC {
            return Err(bad("not a control entry"));
        }
        let mut c = Control {
            generation: head[1].parse().map_err(|_| bad("bad generation"))?,
            controller: head[2].to_string(),
            assignments: BTreeMap::new(),
        };
        for line in lines {
            let f: Vec<&str> = line.split_whitespace().collect();
            match f.as_slice() {
                ["a", v, n] => {
                    c.assignments.insert(v.to_string(), n.to_string());
                }
                [] => {}
                _ => return Err(bad(format!("bad control line {line:?}"))),
            }
        }
        Ok(c)
    }

    /// The volume assigned to `node`, if any.
    pub fn volume_of(&self, node: &str) -> Option<&str> {
        self.assignments
            .iter()
            .find(|(_, n)| n.as_str() == node)
            .map(|(v, _)| v.as_str())
    }
}

/// Append-only log of [`Control`] decisions.
pub struct ControlLog {
    log: LogTail,
}

impl ControlLog {
    pub fn new(bucket: Arc<dyn Bucket>, root: &str) -> io::Result<Self> {
        Self::with_retention(bucket, root, Retention::default())
    }

    /// With another retention than every other process uses (tests).
    pub fn with_retention(
        bucket: Arc<dyn Bucket>,
        root: &str,
        keep: Retention,
    ) -> io::Result<Self> {
        let log = crate::etcd::open_log(bucket, &ClusterKeys::new(root)?.ctl_dir());
        Ok(Self {
            log: LogTail::new(log, keep),
        })
    }

    /// Delete old entries. Returns how many went.
    pub fn trim(&self) -> io::Result<u64> {
        self.log.trim()
    }

    pub fn head(&self) -> io::Result<Option<Control>> {
        let Some((gen, bytes)) = self.log.head()? else {
            return Ok(None);
        };
        let c = Control::decode(&bytes).and_then(|c| {
            if c.generation != gen {
                return Err(bad("control entry names another generation"));
            }
            Ok(Some(c))
        });
        if c.is_err() {
            // Read it again next time: the read may have been at fault.
            self.log.forget();
        }
        c
    }

    /// Append `next` (its generation must be the head's + 1). `Ok(false)`:
    /// someone else appended first.
    pub fn append(&self, next: &Control) -> io::Result<bool> {
        match self.log.append(next.generation, &next.encode()) {
            Ok(()) => Ok(true),
            Err(CasError::Exists) => Ok(false),
            Err(CasError::Io(e)) => Err(e),
        }
    }

    /// Assign `vol` to `node` (an operator's planned move), keeping the
    /// controller. Retries on races. Fails before the first decision.
    pub fn reassign(&self, vol: &str, node: &str) -> io::Result<Control> {
        validate_id("volume id", vol)?;
        validate_id("node id", node)?;
        loop {
            // An entry must name a controller, and there is none to keep.
            let Some(mut next) = self.head()? else {
                return Err(io::Error::other("no controller yet, try again later"));
            };
            next.generation += 1;
            // One volume per node: whatever the target held is freed.
            next.assignments.retain(|_, n| n != node);
            next.assignments.insert(vol.to_string(), node.to_string());
            if self.append(&next)? {
                return Ok(next);
            }
        }
    }
}

/// Place volumes on live nodes, at most one volume per node. Keeps
/// assignments to live nodes; otherwise prefers the node that owns the
/// volume now (its manifest), then any free live node (sorted, so
/// every controller decides the same).
pub fn place(
    ns: &Namespace,
    prev: &BTreeMap<String, String>,
    live: &[String],
    owners: &HashMap<String, String>,
) -> BTreeMap<String, String> {
    let is_live = |n: &String| live.contains(n);
    let mut out = BTreeMap::new();
    let mut used: Vec<String> = Vec::new();
    for j in &ns.junctions {
        if let Some(n) = prev
            .get(&j.volume)
            .filter(|n| is_live(n) && !used.contains(n))
        {
            used.push(n.clone());
            out.insert(j.volume.clone(), n.clone());
        }
    }
    for j in &ns.junctions {
        if out.contains_key(&j.volume) {
            continue;
        }
        let pick = owners
            .get(&j.volume)
            .filter(|n| is_live(n) && !used.contains(n))
            .cloned()
            .or_else(|| {
                let mut free: Vec<&String> = live.iter().filter(|n| !used.contains(n)).collect();
                free.sort();
                free.first().map(|n| (*n).clone())
            });
        if let Some(n) = pick {
            used.push(n.clone());
            out.insert(j.volume.clone(), n);
        }
    }
    out
}

/// Which nodes are alive, judged like a taker judges an owner: a node
/// is dead once its heartbeat has not changed for `T + margin` on our
/// clock, or once it stopped cleanly. A node first seen counts as alive
/// until it had that long to beat.
#[derive(Default)]
pub struct NodeWatch {
    seen: HashMap<String, (Vec<u8>, Instant)>,
}

impl NodeWatch {
    pub fn live(
        &mut self,
        bucket: &dyn Bucket,
        root: &str,
        policy: &LivenessPolicy,
    ) -> io::Result<Vec<String>> {
        let keys = ClusterKeys::new(root)?;
        let dir = keys.nodes_dir();
        let mut live = Vec::new();
        for key in bucket.list_after(&dir, None)? {
            let Some(node) = key.rsplit('/').next().map(str::to_string) else {
                continue;
            };
            let Some(raw) = bucket.get(&key)? else {
                continue;
            };
            if Heartbeat::decode(&raw).is_ok_and(|h| h.stopped) {
                self.seen.remove(&node);
                continue;
            }
            let now = Instant::now();
            let e = self.seen.entry(node.clone()).or_insert((raw.clone(), now));
            if e.0 != raw {
                *e = (raw, now);
            }
            if e.1.elapsed() < policy.takeover_wait() {
                live.push(node);
            }
        }
        live.sort();
        Ok(live)
    }
}

/// One controller round run by `me` (every node runs these; only the
/// controller, or a node replacing a dead one, writes). `head` is the
/// newest decision and `ns` the junction table, read after it: a table
/// older than the decision may lack a volume the decision places, and
/// the next decision would drop it. Returns the newest decision.
#[allow(clippy::too_many_arguments)]
pub fn controller_step(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    me: &str,
    policy: &LivenessPolicy,
    watch: &mut NodeWatch,
    ctl: &ControlLog,
    head: Option<Control>,
    ns: &Namespace,
) -> io::Result<Option<Control>> {
    let live = watch.live(bucket.as_ref(), root, policy)?;
    let in_charge = match &head {
        None => true,
        Some(h) if h.controller == me => true,
        // Replace a controller that is gone.
        Some(h) => !live.contains(&h.controller),
    };
    if !in_charge {
        return Ok(head);
    }
    let mut owners = HashMap::new();
    for j in &ns.junctions {
        let keys = VolumeKeys::new(root, &j.volume)?;
        if let Some(m) = ManifestLog::in_bucket(Arc::clone(bucket), &keys).head(0)? {
            owners.insert(j.volume.clone(), m.successor.unwrap_or(m.owner));
        }
    }
    let prev = head.clone().unwrap_or_default();
    let assignments = place(ns, &prev.assignments, &live, &owners);
    if head.is_some() && prev.controller == me && prev.assignments == assignments {
        return Ok(head);
    }
    let next = Control {
        generation: prev.generation + 1,
        controller: me.to_string(),
        assignments,
    };
    if ctl.append(&next)? {
        Ok(Some(next))
    } else {
        ctl.head()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn namespace_and_control_roundtrip() {
        let ns = Namespace {
            generation: 3,
            junctions: vec![
                Junction {
                    name: "a".into(),
                    volume: "vol-a".into(),
                    uuid: [1; 16],
                },
                Junction {
                    name: "b".into(),
                    volume: "vol-b".into(),
                    uuid: [2; 16],
                },
            ],
        };
        assert_eq!(Namespace::decode(&ns.encode()).unwrap(), ns);
        let mut c = Control {
            generation: 7,
            controller: "node-1".into(),
            assignments: BTreeMap::new(),
        };
        c.assignments.insert("vol-a".into(), "node-2".into());
        assert_eq!(Control::decode(&c.encode()).unwrap(), c);
        assert_eq!(c.volume_of("node-2"), Some("vol-a"));
        let mut dup = ns.clone();
        dup.junctions[1].volume = "vol-a".into();
        assert!(Namespace::decode(&dup.encode()).is_err());
    }

    #[test]
    fn placement_keeps_live_moves_dead_one_per_node() {
        let ns = Namespace {
            generation: 1,
            junctions: ["a", "b", "c"]
                .iter()
                .map(|n| Junction {
                    name: n.to_string(),
                    volume: format!("vol-{n}"),
                    uuid: [0; 16],
                })
                .collect(),
        };
        let s = |v: &[(&str, &str)]| -> BTreeMap<String, String> {
            v.iter()
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .collect()
        };
        let live: Vec<String> = ["n1", "n2", "n3"].iter().map(|s| s.to_string()).collect();
        let prev = s(&[("vol-a", "n2")]);
        let mut owners = HashMap::new();
        owners.insert("vol-b".to_string(), "n3".to_string());
        let p = place(&ns, &prev, &live, &owners);
        assert_eq!(p, s(&[("vol-a", "n2"), ("vol-b", "n3"), ("vol-c", "n1")]));
        // n2 dies: vol-a goes to the only free node... none: stays unplaced
        // until a node is free.
        let live2: Vec<String> = ["n1", "n3"].iter().map(|s| s.to_string()).collect();
        let p2 = place(&ns, &p, &live2, &owners);
        assert_eq!(p2, s(&[("vol-b", "n3"), ("vol-c", "n1")]));
    }

    /// Eight writers, half of them on one shared handle, while a ninth
    /// trims all the time: no junction is lost.
    #[test]
    fn concurrent_updates_survive_trimming() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
        use std::time::Duration;

        let bucket: Arc<dyn Bucket> = Arc::new(crate::MemObjectStore::new());
        let open = || {
            let keep = Retention {
                entries: 3,
                age: Duration::from_millis(20),
            };
            NamespaceLog::with_retention(Arc::clone(&bucket), "r", keep).unwrap()
        };
        let (shared, stop, trimmed) = (open(), AtomicBool::new(false), AtomicU64::new(0));
        std::thread::scope(|s| {
            s.spawn(|| {
                let ns = open();
                while !stop.load(SeqCst) {
                    trimmed.fetch_add(ns.trim().unwrap(), SeqCst);
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
            let writers: Vec<_> = (0..8u8)
                .map(|w| {
                    let (shared, open) = (&shared, &open);
                    s.spawn(move || {
                        let own = open();
                        let ns = if w < 4 { shared } else { &own };
                        for i in 0..5u8 {
                            let name = format!("j{w}-{i}");
                            let done = ns.update(|js| {
                                // As `add` does.
                                if js.iter().any(|j| j.name == name) {
                                    return Err(io::ErrorKind::AlreadyExists.into());
                                }
                                js.push(Junction {
                                    name: name.clone(),
                                    volume: format!("v{w}-{i}"),
                                    uuid: [w * 8 + i; 16],
                                });
                                Ok(())
                            });
                            assert!(
                                done.as_ref()
                                    .err()
                                    .is_none_or(|e| e.kind() == io::ErrorKind::AlreadyExists),
                                "{done:?}"
                            );
                            std::thread::sleep(Duration::from_millis(10));
                        }
                    })
                })
                .collect();
            for w in writers {
                w.join().unwrap();
            }
            stop.store(true, SeqCst);
        });
        assert_eq!(open().head().unwrap().junctions.len(), 40);
        assert_eq!(shared.head().unwrap().junctions.len(), 40);
        assert!(trimmed.load(SeqCst) > 0);
    }
}
