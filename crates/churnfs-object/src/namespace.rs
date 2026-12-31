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
//! - `cluster/members`: the live nodes, one object that only the controller
//!   writes, and only when it changes. Which node serves a volume is not in
//!   it: a node that is asked reads the volume's newest manifest. Nor are
//!   addresses: a name can lead to another address on another machine, above
//!   all on the node's own, so the node that refers a client looks it up.
//!
//! Both logs change rarely; nodes poll them every heartbeat interval.
//! The controller trims them ([`Retention`]).
//!
//! # What a round costs
//!
//! Only the controller lists and reads the heartbeats. Every other node
//! reads the controller's, to replace it when it is gone. So the requests
//! of such a node do not grow with the nodes or the volumes. The controller
//! reads a manifest only for a volume that needs a node while one is free.
//!
//! # Nothing here decides ownership
//!
//! A taker judges the old owner by its own reads of the manifest log and
//! the heartbeat ([`crate::liveness`]) and never by the table of nodes or
//! by what the controller thinks. An old or wrong entry here costs a wrong
//! referral, a delay or a needless move.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::bucket::{CreateError, ETag, Fetched, ReplaceError};
use crate::caslog::{CasError, LogTail, Retention};
use crate::keys::{validate_id, ClusterKeys, VolumeKeys};
use crate::liveness::{read_heartbeat, Heartbeat, LivenessPolicy};
use crate::manifest::ManifestLog;
use crate::Bucket;

const NS_MAGIC: &str = "cowns1";
const CTL_MAGIC: &str = "cowctl1";
const MEMBERS_MAGIC: &str = "cowmem1";

/// The lowest number of a junction. NFS reserves the READDIR cookies 0 to 2.
const FIRST_NUMBER: u64 = 3;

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

/// The fields `key=value` at the end of a line: the values of `key`. Other keys
/// are skipped, for fields that later versions add. Anything else is an error.
fn values<'a>(fields: &[&'a str], key: &str) -> io::Result<Vec<&'a str>> {
    let mut found = Vec::new();
    for f in fields {
        match f.split_once('=') {
            Some((k, v)) if k == key => found.push(v),
            Some(_) => {}
            None => return Err(bad(format!("unknown field {f:?}"))),
        }
    }
    Ok(found)
}

/// The number in the field `key`, if there is one.
fn number_in(fields: &[&str], key: &str) -> io::Result<Option<u64>> {
    match values(fields, key)?.as_slice() {
        [] => Ok(None),
        [v] => Ok(Some(v.parse().map_err(|_| bad(format!("bad {key}={v}")))?)),
        _ => Err(bad(format!("{key} is given twice"))),
    }
}

/// One junction of the namespace root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Junction {
    pub name: String,
    pub volume: String,
    pub uuid: [u8; 16],
    /// Its READDIR cookie: it never changes, and no later junction gets it
    /// again. 0: not numbered yet, see [`Namespace::number`].
    pub number: u64,
}

/// The junction table at one generation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Namespace {
    pub generation: u64,
    /// The number for the next new junction. 0: there was none yet.
    pub next: u64,
    /// Sorted by name, unique names, volumes and numbers.
    pub junctions: Vec<Junction>,
}

impl Namespace {
    pub fn encode(&self) -> Vec<u8> {
        let mut s = format!("{NS_MAGIC} {}", self.generation);
        if self.next > 0 {
            s.push_str(&format!(" next={}", self.next));
        }
        s.push('\n');
        for j in &self.junctions {
            let (name, volume, uuid, n) = (&j.name, &j.volume, hex(&j.uuid), j.number);
            s.push_str(&format!("j {name} {volume} {uuid} n={n}\n"));
        }
        s.into_bytes()
    }

    /// Number the junctions that have no number, in the order of the table.
    /// Every node does the same for a table of an earlier version, which has
    /// no numbers.
    pub fn number(&mut self) -> io::Result<()> {
        let Some(highest) = self.junctions.iter().map(|j| j.number).max() else {
            return Ok(());
        };
        let after = |n: u64| n.checked_add(1).ok_or_else(|| bad("out of numbers"));
        self.next = self.next.max(after(highest)?).max(FIRST_NUMBER);
        for j in self.junctions.iter_mut().filter(|j| j.number == 0) {
            j.number = self.next;
            self.next = after(self.next)?;
        }
        Ok(())
    }

    /// Fields `key=value` that this version does not know are skipped, and
    /// lost when it writes the next table.
    pub fn decode(raw: &[u8]) -> io::Result<Self> {
        let text = std::str::from_utf8(raw).map_err(|_| bad("namespace not utf-8"))?;
        let mut lines = text.lines();
        let head: Vec<&str> = lines.next().unwrap_or("").split_whitespace().collect();
        let [NS_MAGIC, generation, more @ ..] = head.as_slice() else {
            return Err(bad("not a namespace entry"));
        };
        let next = number_in(more, "next")?;
        let mut ns = Namespace {
            generation: generation.parse().map_err(|_| bad("bad generation"))?,
            next: next.unwrap_or(0),
            junctions: Vec::new(),
        };
        for line in lines {
            let f: Vec<&str> = line.split_whitespace().collect();
            match f.as_slice() {
                ["j", name, vol, uuid, more @ ..] => {
                    let number = number_in(more, "n")?;
                    if number.is_some_and(|n| n < FIRST_NUMBER || next.is_some_and(|x| n >= x)) {
                        return Err(bad(format!("bad number in {line:?}")));
                    }
                    ns.junctions.push(Junction {
                        name: name.to_string(),
                        volume: vol.to_string(),
                        uuid: unhex16(uuid)?,
                        number: number.unwrap_or(0),
                    })
                }
                [] => {}
                _ => return Err(bad(format!("bad namespace line {line:?}"))),
            }
        }
        ns.number()?;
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
        let mut numbers: Vec<u64> = self.junctions.iter().map(|j| j.number).collect();
        numbers.sort_unstable();
        if numbers.windows(2).any(|w| w[0] == w[1]) {
            return Err(bad("two junctions have one number"));
        }
        let (first, last) = (numbers.first(), numbers.last());
        if first.is_some_and(|n| *n < FIRST_NUMBER) || last.is_some_and(|n| *n >= self.next) {
            return Err(bad("a junction has a number out of range"));
        }
        Ok(())
    }
}

/// A [`Namespace`] that does not change any more, with indexes.
#[derive(Debug, Default)]
pub struct NsTable {
    ns: Namespace,
    // Positions in `ns.junctions`.
    by_volume: HashMap<String, u32>,
    by_uuid: HashMap<[u8; 16], u32>,
    /// Sorted by number.
    by_number: Vec<u32>,
}

impl NsTable {
    pub fn new(ns: Namespace) -> io::Result<Self> {
        ns.validate()?;
        let mut t = Self {
            by_volume: HashMap::with_capacity(ns.junctions.len()),
            by_uuid: HashMap::with_capacity(ns.junctions.len()),
            by_number: (0..ns.junctions.len() as u32).collect(),
            ns,
        };
        for (i, j) in t.ns.junctions.iter().enumerate() {
            t.by_volume.insert(j.volume.clone(), i as u32);
            // If several have one uuid, the first by name.
            t.by_uuid.entry(j.uuid).or_insert(i as u32);
        }
        let junctions = &t.ns.junctions;
        t.by_number
            .sort_unstable_by_key(|&i| junctions[i as usize].number);
        Ok(t)
    }

    pub fn ns(&self) -> &Namespace {
        &self.ns
    }

    pub fn len(&self) -> usize {
        self.ns.junctions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ns.junctions.is_empty()
    }

    fn at(&self, i: u32) -> &Junction {
        &self.ns.junctions[i as usize]
    }

    pub fn by_name(&self, name: &[u8]) -> Option<&Junction> {
        let js = &self.ns.junctions;
        let i = js.binary_search_by(|j| j.name.as_bytes().cmp(name)).ok()?;
        Some(&js[i])
    }

    pub fn by_volume(&self, volume: &str) -> Option<&Junction> {
        self.by_volume.get(volume).map(|&i| self.at(i))
    }

    pub fn by_uuid(&self, uuid: &[u8; 16]) -> Option<&Junction> {
        self.by_uuid.get(uuid).map(|&i| self.at(i))
    }

    /// The junctions with a number above `cookie`, by number: a listing goes
    /// on there, whatever was added or removed since its last page.
    pub fn after(&self, cookie: u64) -> impl Iterator<Item = &Junction> {
        let start = self
            .by_number
            .partition_point(|&i| self.at(i).number <= cookie);
        self.by_number[start..].iter().map(|&i| self.at(i))
    }
}

/// The newest table a process has decoded.
#[derive(Default)]
struct Decoded {
    /// The entry it came from. None: there was none, and the table is empty.
    bytes: Option<Arc<Vec<u8>>>,
    table: Arc<NsTable>,
}

/// Append-only log of [`Namespace`] generations.
pub struct NamespaceLog {
    log: LogTail,
    last: Mutex<Decoded>,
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
            last: Mutex::default(),
        })
    }

    /// Delete old entries. Returns how many went.
    pub fn trim(&self) -> io::Result<u64> {
        self.log.trim()
    }

    /// The newest table (generation 0 and empty if none yet).
    pub fn head(&self) -> io::Result<Namespace> {
        match self.log.head()? {
            Some((gen, bytes)) => self.decode(gen, &bytes),
            None => Ok(Namespace::default()),
        }
    }

    /// [`Self::head`] with indexes, the same `Arc` until the table changes.
    /// Without a change it costs the look at the log and nothing else.
    pub fn table(&self) -> io::Result<Arc<NsTable>> {
        let head = self.log.head()?;
        {
            let mut last = self.last.lock().unwrap();
            let same = match (&head, &last.bytes) {
                (Some((gen, now)), Some(then)) => {
                    *gen == last.table.ns.generation && (Arc::ptr_eq(now, then) || now == then)
                }
                (None, None) => true,
                _ => false,
            };
            if same {
                last.bytes = head.map(|(_, bytes)| bytes);
                return Ok(Arc::clone(&last.table));
            }
        }
        let (bytes, table) = match head {
            Some((gen, bytes)) => {
                let table = NsTable::new(self.decode(gen, &bytes)?)?;
                (Some(bytes), Arc::new(table))
            }
            None => Default::default(),
        };
        *self.last.lock().unwrap() = Decoded {
            bytes,
            table: Arc::clone(&table),
        };
        Ok(table)
    }

    fn decode(&self, gen: u64, bytes: &[u8]) -> io::Result<Namespace> {
        let ns = Namespace::decode(bytes).and_then(|ns| {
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

    /// Change the table with `f` and append it; retries on races. A new
    /// junction gets its number here.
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
            next.number()?;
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
            number: 0,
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

    /// Fields `key=value` that this version does not know are skipped, and
    /// lost when it writes the next decision.
    pub fn decode(raw: &[u8]) -> io::Result<Self> {
        let text = std::str::from_utf8(raw).map_err(|_| bad("control not utf-8"))?;
        let mut lines = text.lines();
        let head: Vec<&str> = lines.next().unwrap_or("").split_whitespace().collect();
        let [CTL_MAGIC, generation, controller, more @ ..] = head.as_slice() else {
            return Err(bad("not a control entry"));
        };
        values(more, "")?;
        let mut c = Control {
            generation: generation.parse().map_err(|_| bad("bad generation"))?,
            controller: controller.to_string(),
            assignments: BTreeMap::new(),
        };
        for line in lines {
            let f: Vec<&str> = line.split_whitespace().collect();
            match f.as_slice() {
                ["a", v, n, more @ ..] => {
                    values(more, "")?;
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

/// A live node as the controller describes it to the others.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub node: String,
    /// The session in its heartbeat: a restarted node has a new one.
    pub session: u64,
    /// How many volumes its heartbeat lists.
    pub load: u32,
}

/// The table of live nodes (`cluster/members`). A hint, like everything the
/// controller says: see the module docs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Members {
    /// Who wrote it. So two controllers never write the same bytes, and an
    /// ETag names one writer's table.
    pub controller: String,
    /// Sorted by node.
    pub nodes: Vec<Member>,
}

impl Members {
    pub fn encode(&self) -> Vec<u8> {
        let mut s = format!("{MEMBERS_MAGIC} {}\n", self.controller);
        for m in &self.nodes {
            s.push_str(&format!("n {} {:016x} {}\n", m.node, m.session, m.load));
        }
        s.into_bytes()
    }

    /// Fields after the load are ignored: later versions may add some.
    pub fn decode(raw: &[u8]) -> io::Result<Self> {
        let text = std::str::from_utf8(raw).map_err(|_| bad("table of nodes not utf-8"))?;
        let mut lines = text.lines();
        let head: Vec<&str> = lines.next().unwrap_or("").split_whitespace().collect();
        if head.len() != 2 || head[0] != MEMBERS_MAGIC {
            return Err(bad("not a table of nodes"));
        }
        let mut out = Members {
            controller: head[1].to_string(),
            nodes: Vec::new(),
        };
        for line in lines {
            let wrong = || bad(format!("bad line in the table of nodes {line:?}"));
            let f: Vec<&str> = line.split_whitespace().collect();
            match f.as_slice() {
                ["n", node, session, load, ..] => out.nodes.push(Member {
                    node: node.to_string(),
                    session: u64::from_str_radix(session, 16).map_err(|_| wrong())?,
                    load: load.parse().map_err(|_| wrong())?,
                }),
                [] => {}
                _ => return Err(wrong()),
            }
        }
        if out.nodes.windows(2).any(|w| w[1].node <= w[0].node) {
            return Err(bad("table of nodes out of order"));
        }
        Ok(out)
    }

    pub fn get(&self, node: &str) -> Option<&Member> {
        let i = self
            .nodes
            .binary_search_by(|m| m.node.as_str().cmp(node))
            .ok()?;
        Some(&self.nodes[i])
    }
}

/// `cluster/members` as this process last saw it.
struct Known {
    /// None: the object does not decode.
    table: Option<Arc<Members>>,
    bytes: Vec<u8>,
    /// None: a store without ETags.
    etag: Option<ETag>,
}

/// This process's copy of `cluster/members`, and the way to write it.
pub struct MembersTable {
    bucket: Arc<dyn Bucket>,
    key: String,
    /// None: not read yet, or there is no such object.
    known: Mutex<Option<Known>>,
}

/// The store does not offer a call: use the plain one.
fn is_unsupported(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::Unsupported
}

impl MembersTable {
    pub fn new(bucket: Arc<dyn Bucket>, root: &str) -> io::Result<Self> {
        Ok(Self {
            bucket,
            key: ClusterKeys::new(root)?.members(),
            known: Mutex::new(None),
        })
    }

    /// Look for a newer table: one conditional GET. After an error the last
    /// table stays in use.
    pub fn refresh(&self) -> io::Result<()> {
        let etag = self
            .known
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|k| k.etag.clone());
        let found = match self.bucket.get_if_changed(&self.key, etag.as_ref()) {
            Ok(Fetched::Unchanged) => return Ok(()),
            Ok(Fetched::Missing) => None,
            Ok(Fetched::Object { data, etag }) => Some((data, Some(etag))),
            Err(e) if is_unsupported(&e) => self.bucket.get(&self.key)?.map(|data| (data, None)),
            Err(e) => return Err(e),
        };
        let Some((bytes, etag)) = found else {
            *self.known.lock().unwrap() = None;
            return Ok(());
        };
        let table = Members::decode(&bytes);
        let mut known = self.known.lock().unwrap();
        let last = known.take().and_then(|k| k.table);
        let (table, result) = match table {
            Ok(t) => (Some(Arc::new(t)), Ok(())),
            Err(e) => (last, Err(e)),
        };
        // Remembered even if it is damaged, so that `publish` can replace it.
        *known = Some(Known { table, bytes, etag });
        result
    }

    /// The table [`Self::refresh`] or [`Self::publish`] last saw.
    pub fn get(&self) -> Option<Arc<Members>> {
        self.known.lock().unwrap().as_ref()?.table.clone()
    }

    /// Make `want` the table, if it still is what [`Self::refresh`] saw. No
    /// request if it says the same already. `Ok(false)`: somebody else wrote
    /// it; refresh and look again. After an error it may have been written.
    pub fn publish(&self, want: &Members) -> io::Result<bool> {
        let bytes = want.encode();
        // None: there was no object. Some(None): there was, without an ETag.
        let seen = match &*self.known.lock().unwrap() {
            Some(k) if k.bytes == bytes => return Ok(true),
            k => k.as_ref().map(|k| k.etag.clone()),
        };
        let etag = match seen {
            None => match self.bucket.put_create_etag(&self.key, bytes.clone()) {
                Ok(tag) => Some(tag),
                Err(CreateError::Exists) => return Ok(false),
                Err(CreateError::Io(e)) if is_unsupported(&e) => {
                    match self.bucket.put_create(&self.key, bytes.clone()) {
                        Ok(()) => None,
                        Err(CreateError::Exists) => return Ok(false),
                        Err(CreateError::Io(e)) => return Err(e),
                    }
                }
                Err(CreateError::Io(e)) => return Err(e),
            },
            Some(Some(tag)) => match self.bucket.put_if_match(&self.key, bytes.clone(), &tag) {
                Ok(tag) => Some(tag),
                Err(ReplaceError::Stale) => return Ok(false),
                // With ETags but without conditional replace.
                Err(ReplaceError::Io(e)) if is_unsupported(&e) => {
                    self.bucket.put(&self.key, bytes.clone())?;
                    None
                }
                Err(ReplaceError::Io(e)) => return Err(e),
            },
            // The next round of the controller repairs what a former one
            // overwrites here.
            Some(None) => {
                self.bucket.put(&self.key, bytes.clone())?;
                None
            }
        };
        *self.known.lock().unwrap() = Some(Known {
            table: Some(Arc::new(want.clone())),
            bytes,
            etag,
        });
        Ok(true)
    }
}

/// `f` for every item, up to `width` at a time. The results are in the order
/// of `items`.
pub fn in_parallel<T: Sync, R: Send>(
    items: &[T],
    width: usize,
    f: impl Fn(&T) -> R + Sync,
) -> Vec<R> {
    if items.len() <= 1 || width <= 1 {
        return items.iter().map(f).collect();
    }
    let next = AtomicUsize::new(0);
    let work = || {
        let mut mine = Vec::new();
        loop {
            let i = next.fetch_add(1, Ordering::Relaxed);
            let Some(item) = items.get(i) else {
                return mine;
            };
            mine.push((i, f(item)));
        }
    };
    let mut done: Vec<(usize, R)> = std::thread::scope(|s| {
        let threads: Vec<_> = (0..width.min(items.len())).map(|_| s.spawn(work)).collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap_or_else(|p| std::panic::resume_unwind(p)))
            .collect()
    });
    done.sort_unstable_by_key(|(i, _)| *i);
    done.into_iter().map(|(_, r)| r).collect()
}

/// What is known about a volume that needs a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Look {
    /// The node that owns it now, if any.
    Owner(Option<String>),
    /// Leave it alone this time.
    Skip,
}

/// Place volumes on live nodes, at most one volume per node. Keeps
/// assignments to live nodes; otherwise prefers the node that owns the
/// volume now, then the first free live node by name.
///
/// `look` finds the owners of the volumes it is given, one answer for each.
/// It is asked only while a node is free, and for no more volumes than that.
pub fn place(
    ns: &Namespace,
    prev: &BTreeMap<String, String>,
    live: &[String],
    mut look: impl FnMut(&[&Junction]) -> Vec<Look>,
) -> BTreeMap<String, String> {
    let mut free: BTreeSet<&str> = live.iter().map(String::as_str).collect();
    let mut out = BTreeMap::new();
    let mut rest = Vec::new();
    for j in &ns.junctions {
        match prev.get(&j.volume).filter(|n| free.remove(n.as_str())) {
            Some(n) => {
                out.insert(j.volume.clone(), n.clone());
            }
            None => rest.push(j),
        }
    }
    let mut rest = &rest[..];
    while !free.is_empty() && !rest.is_empty() {
        let (now, later) = rest.split_at(free.len().min(rest.len()));
        rest = later;
        for (j, found) in now.iter().zip(look(now)) {
            let Look::Owner(owner) = found else {
                continue;
            };
            let pick = owner
                .as_deref()
                .and_then(|n| free.get(n).copied())
                .or_else(|| free.first().copied());
            if let Some(n) = pick {
                free.remove(n);
                out.insert(j.volume.clone(), n.to_string());
            }
        }
    }
    out
}

/// A heartbeat being watched. A node is dead once its heartbeat has not
/// changed for `T + margin` on our clock, or once it stopped cleanly.
///
/// Only time in which the heartbeat could be read counts. While the store is
/// down for everybody no node can beat, and the first read after that finds
/// what was there before: every node gets the full `T + margin` again. This
/// is only the controller's view. It can make a decision late; a taker judges
/// the owner by itself (see [`crate::liveness`]).
struct Beat {
    /// None: no read has succeeded yet.
    raw: Option<Vec<u8>>,
    /// For how long `raw` has been seen unchanged, up to `until`.
    silent: Duration,
    until: Instant,
    /// `silent` began again after a time without reads. Not a second time for
    /// the same `raw`: where rounds are always slow, a dead node must be found
    /// too.
    excused: bool,
    /// The node is known to have been alive lately. See [`Controller::scan`].
    sure: bool,
}

impl Beat {
    fn new(sure: bool) -> Self {
        Self {
            raw: None,
            silent: Duration::ZERO,
            until: Instant::now(),
            excused: false,
            sure,
        }
    }

    /// A read sent at `asked` returned `raw`. Nodes beat once per `interval`.
    fn saw(&mut self, raw: Vec<u8>, asked: Instant, interval: Duration) {
        if self.raw.as_ref() != Some(&raw) {
            // It has beaten while we watched.
            self.sure |= self.raw.is_some();
            self.raw = Some(raw);
            self.silent = Duration::ZERO;
            self.until = Instant::now();
            self.excused = false;
            return;
        }
        let gap = asked.saturating_duration_since(self.until);
        if gap > interval * 3 && !self.excused {
            self.silent = Duration::ZERO;
            self.excused = true;
        } else {
            self.silent += gap.min(interval * 2);
        }
        self.until = self.until.max(asked);
    }

    fn decoded(&self) -> Option<Heartbeat> {
        Heartbeat::decode(self.raw.as_ref()?).ok()
    }

    fn is_gone(&self, policy: &LivenessPolicy) -> bool {
        self.silent >= policy.takeover_wait() || self.decoded().is_some_and(|h| h.stopped)
    }
}

/// A node that counts as alive.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LiveNode {
    node: String,
    session: u64,
    /// What its heartbeat lists.
    volumes: Vec<String>,
}

/// Requests a controller has under way at once.
const WIDTH: usize = 16;

/// How long a volume is left alone after its manifest could not be read.
const RETRY: Duration = Duration::from_secs(60);

/// After this many manifests that could not be read, a round looks at no more.
const MAX_FAILURES: usize = 16;

/// A node's part in choosing and being the controller. Every node runs
/// [`Controller::round`]; only the controller, or a node replacing one that
/// is gone, writes.
pub struct Controller {
    bucket: Arc<dyn Bucket>,
    root: String,
    me: String,
    policy: LivenessPolicy,
    /// While another node is the controller: that node, by its heartbeat.
    boss: Option<(String, Beat)>,
    /// While this node is the controller: every node, by its heartbeat.
    /// None: it has not looked yet.
    nodes: Option<HashMap<String, Beat>>,
    /// Volumes whose manifest could not be read, and when that was.
    skip: HashMap<String, Instant>,
    settled: Option<Settled>,
    /// How often [`place`] ran, for tests.
    passes: u64,
}

/// What [`place`] was given when it changed nothing and had nothing left to
/// decide: every junction has its node, or every node its volume. It asks for
/// no owner then, so with the same input it says the same again.
struct Settled {
    table: Arc<NsTable>,
    assignments: BTreeMap<String, String>,
    live: Vec<String>,
}

impl Controller {
    pub fn new(bucket: Arc<dyn Bucket>, root: &str, me: &str, policy: LivenessPolicy) -> Self {
        Self {
            bucket,
            root: root.to_string(),
            me: me.to_string(),
            policy,
            boss: None,
            nodes: None,
            skip: HashMap::new(),
            settled: None,
            passes: 0,
        }
    }

    /// One round. `head` is the newest decision and `table` the junctions,
    /// read after it: a table older than the decision may lack a volume the
    /// decision places, and the next decision would drop it. `members` was
    /// refreshed just now. Returns the newest decision. `note` hears of
    /// trouble that does not stop the round.
    pub fn round(
        &mut self,
        ctl: &ControlLog,
        members: &MembersTable,
        head: Option<Control>,
        table: &Arc<NsTable>,
        note: &mut dyn FnMut(String),
    ) -> io::Result<Option<Control>> {
        let head = match head {
            Some(h) if h.controller == self.me => h,
            head => {
                self.nodes = None;
                if let Some(h) = &head {
                    if !self.is_boss_gone(&h.controller, note) {
                        return Ok(head);
                    }
                }
                // Take the role first and look around after: of all the
                // nodes that see this, only the winner reads every heartbeat.
                let prev = head.unwrap_or_default();
                let claim = Control {
                    generation: prev.generation + 1,
                    controller: self.me.clone(),
                    assignments: prev.assignments,
                };
                if !ctl.append(&claim)? {
                    return ctl.head();
                }
                claim
            }
        };
        let live = self.scan(members.get().as_deref(), &head, note)?;
        if let Err(e) = members.publish(&self.members(&live)) {
            note(format!("writing the table of nodes failed: {e}"));
        }
        let assignments = self.assign(table, &head.assignments, &live, note);
        if assignments == head.assignments {
            return Ok(Some(head));
        }
        let next = Control {
            generation: head.generation + 1,
            controller: self.me.clone(),
            assignments,
        };
        if ctl.append(&next)? {
            Ok(Some(next))
        } else {
            ctl.head()
        }
    }

    /// Is `boss`, the controller, gone? One request.
    fn is_boss_gone(&mut self, boss: &str, note: &mut dyn FnMut(String)) -> bool {
        if self.boss.as_ref().is_none_or(|(n, _)| n != boss) {
            self.boss = Some((boss.to_string(), Beat::new(true)));
        }
        let (_, beat) = self.boss.as_mut().expect("set above");
        let asked = Instant::now();
        match read_heartbeat(self.bucket.as_ref(), &self.root, boss) {
            Ok(Some(raw)) => {
                beat.saw(raw, asked, self.policy.interval);
                beat.is_gone(&self.policy)
            }
            Ok(None) => true,
            Err(e) => {
                note(format!("reading the controller's heartbeat failed: {e}"));
                false
            }
        }
    }

    /// Read every heartbeat and return the live nodes, by name.
    ///
    /// A node seen for the first time counts as alive until it had `T +
    /// margin` to beat. Not so in the first scan of a new controller, which
    /// finds the heartbeats of nodes that died long ago: there somebody must
    /// vouch for the node, the last table of nodes (`before`) or an
    /// assignment in `head`. Any other counts from its next beat.
    fn scan(
        &mut self,
        before: Option<&Members>,
        head: &Control,
        note: &mut dyn FnMut(String),
    ) -> io::Result<Vec<LiveNode>> {
        let dir = ClusterKeys::new(&self.root)?.nodes_dir();
        let keys = self.bucket.list_after(&dir, None)?;
        let names: Vec<&str> = keys
            .iter()
            .filter_map(|k| k.strip_prefix(&dir)?.strip_prefix('/'))
            .filter(|n| validate_id("node id", n).is_ok())
            .collect();
        let reads = in_parallel(&names, WIDTH, |n| {
            let asked = Instant::now();
            (asked, read_heartbeat(self.bucket.as_ref(), &self.root, n))
        });
        let first = self.nodes.is_none();
        // What this node saw of the controller it replaced.
        let mut last = self
            .nodes
            .take()
            .unwrap_or_else(|| self.boss.take().into_iter().collect());
        let assigned: HashSet<&str> = head.assignments.values().map(String::as_str).collect();
        let vouched = |n: &str| {
            !first
                || n == self.me
                || assigned.contains(n)
                || before.is_none_or(|t| t.get(n).is_some())
        };
        // Nodes without an object are left out: they are dead.
        let mut seen = HashMap::new();
        let mut live = Vec::new();
        let mut failed: Vec<String> = Vec::new();
        for (node, (asked, read)) in names.into_iter().zip(reads) {
            let mut beat = last
                .remove(node)
                .unwrap_or_else(|| Beat::new(vouched(node)));
            match read {
                Ok(Some(raw)) => beat.saw(raw, asked, self.policy.interval),
                Ok(None) => continue,
                Err(e) => failed.push(format!("{node}: {e}")),
            }
            if beat.sure && !beat.is_gone(&self.policy) {
                let hb = beat.decoded();
                live.push(LiveNode {
                    node: node.to_string(),
                    session: match &hb {
                        Some(h) => h.session,
                        None => before.and_then(|t| t.get(node)).map_or(0, |m| m.session),
                    },
                    volumes: hb.and_then(|h| h.volumes).unwrap_or_default(),
                });
            }
            seen.insert(node.to_string(), beat);
        }
        self.nodes = Some(seen);
        if let Some(e) = failed.first() {
            note(format!("{} heartbeats not read: {e}", failed.len()));
        }
        live.sort_by(|a, b| a.node.cmp(&b.node));
        Ok(live)
    }

    /// The table of nodes for `live`.
    fn members(&self, live: &[LiveNode]) -> Members {
        let member = |n: &LiveNode| Member {
            node: n.node.clone(),
            session: n.session,
            load: n.volumes.len() as u32,
        };
        Members {
            controller: self.me.clone(),
            nodes: live.iter().map(member).collect(),
        }
    }

    /// [`place`] the volumes on `live`.
    fn assign(
        &mut self,
        table: &Arc<NsTable>,
        prev: &BTreeMap<String, String>,
        live: &[LiveNode],
        note: &mut dyn FnMut(String),
    ) -> BTreeMap<String, String> {
        let names: Vec<String> = live.iter().map(|n| n.node.clone()).collect();
        if let Some(s) = &self.settled {
            if Arc::ptr_eq(&s.table, table) && s.assignments == *prev && s.live == names {
                return s.assignments.clone();
            }
        }
        self.settled = None;
        self.passes += 1;
        // None: several nodes list the volume.
        let mut holders: HashMap<&str, Option<&str>> = HashMap::new();
        for n in live {
            for v in &n.volumes {
                holders
                    .entry(v)
                    .and_modify(|h| *h = None)
                    .or_insert(Some(&n.node));
            }
        }
        let (bucket, root, skip) = (&self.bucket, &self.root, &mut self.skip);
        skip.retain(|_, at| at.elapsed() < RETRY);
        let mut failures = 0;
        let placed = place(&table.ns, prev, &names, |js| {
            let holder = |j: &Junction| holders.get(j.volume.as_str()).copied().flatten();
            let ask: Vec<&Junction> = js
                .iter()
                .copied()
                .filter(|j| holder(j).is_none() && !skip.contains_key(&j.volume))
                .collect();
            let mut found = HashMap::new();
            for some in ask.chunks(WIDTH) {
                if failures >= MAX_FAILURES {
                    break;
                }
                let answers = in_parallel(some, WIDTH, |j| read_owner(bucket, root, &j.volume));
                for (j, r) in some.iter().zip(answers) {
                    match r {
                        Ok(owner) => {
                            found.insert(&j.volume, owner);
                        }
                        // Only this volume has to wait.
                        Err(e) => {
                            note(format!("volume {}: not placed: {e}", j.volume));
                            skip.insert(j.volume.clone(), Instant::now());
                            failures += 1;
                        }
                    }
                }
            }
            js.iter()
                .map(|j| match (holder(j), found.remove(&j.volume)) {
                    (Some(n), _) => Look::Owner(Some(n.to_string())),
                    (None, Some(owner)) => Look::Owner(Some(owner)),
                    (None, None) => Look::Skip,
                })
                .collect()
        });
        if placed == *prev && (placed.len() == names.len() || placed.len() == table.len()) {
            self.settled = Some(Settled {
                table: Arc::clone(table),
                assignments: placed.clone(),
                live: names,
            });
        }
        placed
    }
}

/// The node that serves `vol` by its newest manifest.
fn read_owner(bucket: &Arc<dyn Bucket>, root: &str, vol: &str) -> io::Result<String> {
    let keys = VolumeKeys::new(root, vol)?;
    match ManifestLog::in_bucket(Arc::clone(bucket), &keys).head(0)? {
        Some(m) => Ok(m.successor.unwrap_or(m.owner)),
        None => Err(io::Error::new(io::ErrorKind::NotFound, "no manifest")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A junction without a number.
    fn junction(name: &str, volume: &str, uuid: u8) -> Junction {
        Junction {
            name: name.into(),
            volume: volume.into(),
            uuid: [uuid; 16],
            number: 0,
        }
    }

    fn namespace(junctions: Vec<Junction>) -> Namespace {
        let mut ns = Namespace {
            generation: 1,
            next: 0,
            junctions,
        };
        ns.number().unwrap();
        ns
    }

    #[test]
    fn namespace_and_control_roundtrip() {
        let ns = namespace(vec![junction("a", "vol-a", 1), junction("b", "vol-b", 2)]);
        assert_eq!(Namespace::decode(&ns.encode()).unwrap(), ns);
        let empty = Namespace {
            generation: 3,
            ..Namespace::default()
        };
        assert_eq!(empty.encode(), b"cowns1 3\n");
        assert_eq!(Namespace::decode(&empty.encode()).unwrap(), empty);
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

    const A: &str = "01010101010101010101010101010101";

    /// Every node gives the junctions of an earlier version the same numbers.
    #[test]
    fn a_table_without_numbers_is_numbered_by_name() {
        let old = format!("cowns1 5\nj a va {A}\nj b vb {A}\nj c vc {A}\n");
        let ns = Namespace::decode(old.as_bytes()).unwrap();
        let numbers: Vec<u64> = ns.junctions.iter().map(|j| j.number).collect();
        assert_eq!((numbers.as_slice(), ns.next), ([3, 4, 5].as_slice(), 6));
        // Beside numbers that are given, the free ones come after them.
        let mixed = format!("cowns1 5 next=20\nj a va {A}\nj b vb {A} n=7\n");
        let ns = Namespace::decode(mixed.as_bytes()).unwrap();
        assert_eq!((ns.junctions[0].number, ns.next), (20, 21));
    }

    #[test]
    fn a_number_is_never_used_again() {
        let bucket: Arc<dyn Bucket> = Arc::new(crate::MemObjectStore::new());
        let ns = NamespaceLog::new(Arc::clone(&bucket), "r").unwrap();
        let old = format!("cowns1 1\nj b vb {A}\nj c vc {A}\n");
        bucket
            .put(
                &format!("r/cluster/ns/{}", crate::keys::gen_name(1)),
                old.into(),
            )
            .unwrap();
        let numbers = |ns: Namespace| -> Vec<(String, u64)> {
            ns.junctions
                .into_iter()
                .map(|j| (j.name, j.number))
                .collect()
        };
        let set = |f: &dyn Fn(&mut Vec<Junction>)| {
            numbers(
                ns.update(|js| {
                    f(js);
                    Ok(())
                })
                .unwrap(),
            )
        };
        let want = |v: &[(&str, u64)]| -> Vec<(String, u64)> {
            v.iter().map(|(n, i)| (n.to_string(), *i)).collect()
        };
        assert_eq!(
            set(&|js| js.push(junction("a", "va", 1))),
            want(&[("a", 5), ("b", 3), ("c", 4)])
        );
        // The highest goes, and the next one gets a new number.
        assert_eq!(
            set(&|js| js.retain(|j| j.name != "a")),
            want(&[("b", 3), ("c", 4)])
        );
        set(&|js| js.clear());
        assert_eq!(
            set(&|js| js.push(junction("d", "vd", 1))),
            want(&[("d", 6)])
        );
        let other = NamespaceLog::new(Arc::clone(&bucket), "r").unwrap();
        assert_eq!(numbers(other.head().unwrap()), want(&[("d", 6)]));
    }

    #[test]
    fn unknown_fields_are_skipped() {
        let text = format!("cowns1 5 color=red next=9 x=\nj a va {A} size=1 n=4 y=a=b\n");
        let ns = Namespace::decode(text.as_bytes()).unwrap();
        assert_eq!((ns.next, ns.junctions[0].number), (9, 4));
        let c = Control::decode(b"cowctl1 7 n1 since=3\na v n2 why=moved\n").unwrap();
        assert_eq!(c.volume_of("n2"), Some("v"));
        for bad in [
            "cowns1 5 red\n".to_string(),
            "cowns1 5 next=x\n".into(),
            "cowns1 5 next=4 next=5\n".into(),
            "cowns1 5\nk a va\n".into(),
            format!("cowns1 5\nj a va {A} new\n"),
            format!("cowns1 5\nj a va {A} n=-1\n"),
            format!("cowns1 5\nj a va {A} n=0\n"),
            format!("cowns1 5\nj a va {A} n=2\n"),
            format!("cowns1 5\nj a va {A} n=4\nj b vb {A} n=4\n"),
            format!("cowns1 5 next=4\nj a va {A} n=4\n"),
            format!("cowns1 5\nj a va {A} n={}\n", u64::MAX),
        ] {
            let e = Namespace::decode(bad.as_bytes()).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{bad}");
        }
        for bad in ["cowctl1 7 n1 x\n", "cowctl1 7 n1\na v n2 x\n"] {
            assert!(Control::decode(bad.as_bytes()).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_table_finds_its_junctions() {
        let (b, a) = (junction("b", "vb", 1), junction("a", "va", 1));
        let mut ns = namespace(vec![b]);
        // Added later, sorted before.
        ns.junctions.insert(0, a);
        ns.junctions.push(junction("c", "vc", 2));
        ns.number().unwrap();
        let t = NsTable::new(ns).unwrap();
        let name = |j: Option<&Junction>| j.map(|j| j.name.clone());
        assert_eq!(name(t.by_name(b"b")).as_deref(), Some("b"));
        assert_eq!(name(t.by_name(b"bb")), None);
        assert_eq!(name(t.by_volume("vc")).as_deref(), Some("c"));
        assert_eq!(name(t.by_volume("c")), None);
        // Two have it: the first by name.
        assert_eq!(name(t.by_uuid(&[1; 16])).as_deref(), Some("a"));
        assert_eq!(name(t.by_uuid(&[3; 16])), None);
        let after = |cookie| -> Vec<&str> { t.after(cookie).map(|j| j.name.as_str()).collect() };
        assert_eq!(after(0), ["b", "a", "c"]);
        assert_eq!(after(3), ["a", "c"]);
        assert_eq!(after(5), [""; 0]);
        assert_eq!(after(u64::MAX), [""; 0]);
    }

    #[test]
    fn the_table_stays_the_same_until_it_changes() {
        let store = Arc::new(crate::MemObjectStore::new());
        let bucket: Arc<dyn Bucket> = store.clone();
        let open = || NamespaceLog::new(Arc::clone(&bucket), "r").unwrap();
        let (log, writer) = (open(), open());
        let add = |n: &str| {
            let j = junction(n, n, 1);
            writer.update(|js| {
                js.push(j.clone());
                Ok(())
            })
        };
        let empty = log.table().unwrap();
        assert!(empty.is_empty() && Arc::ptr_eq(&empty, &log.table().unwrap()));
        add("a").unwrap();
        let one = log.table().unwrap();
        assert_eq!(one.len(), 1);
        for _ in 0..3 {
            assert!(Arc::ptr_eq(&one, &log.table().unwrap()));
        }
        // A new look at everything finds the same bytes.
        log.log.forget();
        assert!(Arc::ptr_eq(&one, &log.table().unwrap()));
        add("b").unwrap();
        // The entry is damaged on its way to this node.
        let key = format!("r/cluster/ns/{}", crate::keys::gen_name(2));
        let good = bucket.get(&key).unwrap().unwrap();
        store.overwrite_for_test(&key, b"junk".to_vec());
        assert!(log.table().is_err());
        assert!(log.table().is_err());
        store.overwrite_for_test(&key, good);
        assert_eq!(log.table().unwrap().len(), 2);
    }

    #[test]
    fn placement_keeps_live_moves_dead_one_per_node() {
        let ns = Namespace {
            generation: 1,
            junctions: ["a", "b", "c"]
                .iter()
                .map(|n| junction(n, &format!("vol-{n}"), 0))
                .collect(),
            ..Namespace::default()
        };
        let s = |v: &[(&str, &str)]| -> BTreeMap<String, String> {
            v.iter()
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .collect()
        };
        let live: Vec<String> = ["n1", "n2", "n3"].iter().map(|s| s.to_string()).collect();
        let prev = s(&[("vol-a", "n2")]);
        let mut asked = Vec::new();
        let mut look = |js: &[&Junction]| -> Vec<Look> {
            asked.extend(js.iter().map(|j| j.volume.clone()));
            let owner = |j: &&Junction| (j.volume == "vol-b").then(|| "n3".to_string());
            js.iter().map(|j| Look::Owner(owner(j))).collect()
        };
        let p = place(&ns, &prev, &live, &mut look);
        assert_eq!(p, s(&[("vol-a", "n2"), ("vol-b", "n3"), ("vol-c", "n1")]));
        // n2 dies: vol-a goes to the only free node... none: stays unplaced
        // until a node is free. Nobody asks who owns it.
        let live2: Vec<String> = ["n1", "n3"].iter().map(|s| s.to_string()).collect();
        let p2 = place(&ns, &p, &live2, &mut look);
        assert_eq!(p2, s(&[("vol-b", "n3"), ("vol-c", "n1")]));
        assert_eq!(asked, ["vol-b", "vol-c"]);
        // A volume that is skipped leaves its node to the next one.
        let skip_a = |js: &[&Junction]| {
            let look = |j: &&Junction| match j.volume.as_str() {
                "vol-a" => Look::Skip,
                _ => Look::Owner(None),
            };
            js.iter().map(look).collect()
        };
        let p = place(&ns, &s(&[]), &live2[..1], skip_a);
        assert_eq!(p, s(&[("vol-b", "n1")]));
    }

    #[test]
    fn members_roundtrip() {
        let m = Members {
            controller: "n2".into(),
            nodes: vec![
                Member {
                    node: "n1".into(),
                    session: 0xab,
                    load: 0,
                },
                Member {
                    node: "n2".into(),
                    session: u64::MAX,
                    load: 3,
                },
            ],
        };
        let raw = m.encode();
        assert_eq!(Members::decode(&raw).unwrap(), m);
        assert_eq!(m.get("n2"), Some(&m.nodes[1]));
        assert_eq!(m.get("n3"), None);
        // A later version may say more about a node.
        let text = String::from_utf8(raw).unwrap();
        let more = text.replace(" 3\n", " 3 draining\n");
        assert_ne!(more, text);
        assert_eq!(Members::decode(more.as_bytes()).unwrap(), m);
        for bad in [
            "",
            "cowctl1 1 n1\n",
            "cowmem1 n1\nn n1 0\n",
            "cowmem1 n1\nn n1 x 0\n",
            "cowmem1 n1\nn n2 0 0\nn n1 0 0\n",
        ] {
            assert!(Members::decode(bad.as_bytes()).is_err(), "{bad:?}");
        }
    }

    fn table_of(controller: &str) -> Members {
        Members {
            controller: controller.into(),
            nodes: Vec::new(),
        }
    }

    #[test]
    fn a_former_controller_does_not_win() {
        let bucket: Arc<dyn Bucket> = Arc::new(crate::MemObjectStore::new());
        let open = || MembersTable::new(Arc::clone(&bucket), "r").unwrap();
        let (a, b) = (open(), open());
        let stored = || {
            let t = open();
            t.refresh().unwrap();
            t.get().map(|m| m.controller.clone())
        };
        a.refresh().unwrap();
        assert!(a.get().is_none() && stored().is_none());
        assert!(a.publish(&table_of("a")).unwrap());
        assert_eq!(stored().as_deref(), Some("a"));

        // a stops between looking and writing, and b writes.
        a.refresh().unwrap();
        b.refresh().unwrap();
        assert!(b.publish(&table_of("b")).unwrap());
        let mut late = table_of("a");
        late.nodes.push(Member {
            node: "old".into(),
            session: 1,
            load: 1,
        });
        assert!(!a.publish(&late).unwrap());
        assert_eq!(stored().as_deref(), Some("b"));

        // The other order: b's write is refused once and then lands.
        a.refresh().unwrap();
        b.refresh().unwrap();
        assert!(a.publish(&late).unwrap());
        assert!(!b.publish(&late).unwrap());
        b.refresh().unwrap();
        assert!(b.publish(&table_of("b")).unwrap());
        assert_eq!(stored().as_deref(), Some("b"));
    }

    #[test]
    fn a_damaged_table_is_kept_out_and_replaced() {
        let bucket: Arc<dyn Bucket> = Arc::new(crate::MemObjectStore::new());
        let t = MembersTable::new(Arc::clone(&bucket), "r").unwrap();
        assert!(t.publish(&table_of("a")).unwrap());
        bucket.put("r/cluster/members", b"junk".to_vec()).unwrap();
        assert!(t.refresh().is_err());
        assert_eq!(t.get().unwrap().controller, "a");
        assert!(t.publish(&table_of("a")).unwrap());
        assert_eq!(
            bucket.get("r/cluster/members").unwrap(),
            Some(table_of("a").encode())
        );
    }

    #[test]
    fn in_parallel_keeps_the_order() {
        let items: Vec<u64> = (0..50).collect();
        let (running, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let out = in_parallel(&items, 7, |i| {
            most.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(50 - i));
            running.fetch_sub(1, Ordering::SeqCst);
            i * 2
        });
        assert_eq!(out, items.iter().map(|i| i * 2).collect::<Vec<_>>());
        let most = most.into_inner();
        assert!((2..=7).contains(&most), "{most}");
        assert!(in_parallel(&[], 7, |i: &u64| *i).is_empty());
    }

    const WAIT: Duration = Duration::from_millis(300);

    fn quick() -> LivenessPolicy {
        LivenessPolicy {
            interval: Duration::from_millis(20),
            stale_after: Duration::from_millis(200),
            margin: Duration::from_millis(100),
        }
    }

    /// A cluster whose heartbeats the test writes itself.
    struct World {
        faults: Arc<crate::FaultBucket>,
        bucket: Arc<dyn Bucket>,
        seq: AtomicUsize,
        policy: LivenessPolicy,
    }

    /// One node's side of it.
    struct Side {
        c: Controller,
        ctl: ControlLog,
        members: MembersTable,
        notes: Vec<String>,
    }

    impl World {
        /// Nobody dies of silence here: a slow machine changes nothing.
        fn new() -> Self {
            Self::with_policy(LivenessPolicy::default())
        }

        fn with_policy(policy: LivenessPolicy) -> Self {
            crate::set_log_backend(None);
            let faults = Arc::new(crate::FaultBucket::new(Arc::new(
                crate::MemObjectStore::new(),
            )));
            Self {
                bucket: Arc::clone(&faults) as Arc<dyn Bucket>,
                faults,
                seq: AtomicUsize::new(1),
                policy,
            }
        }

        fn write(&self, node: &str, stopped: bool, volumes: &[&str]) {
            let hb = Heartbeat {
                node: node.into(),
                session: 7,
                seq: self.seq.fetch_add(1, Ordering::SeqCst) as u64,
                stopped,
                volumes: Some(volumes.iter().map(|v| v.to_string()).collect()),
                guarded: false,
            };
            let key = ClusterKeys::new("r").unwrap().node(node).unwrap();
            self.bucket.put(&key, hb.encode()).unwrap();
        }

        fn beat(&self, nodes: &[&str]) {
            nodes.iter().for_each(|n| self.write(n, false, &[]));
        }

        fn side(&self, me: &str) -> Side {
            let bucket = || Arc::clone(&self.bucket);
            Side {
                c: Controller::new(bucket(), "r", me, self.policy.clone()),
                ctl: ControlLog::new(bucket(), "r").unwrap(),
                members: MembersTable::new(bucket(), "r").unwrap(),
                notes: Vec::new(),
            }
        }

        /// Volumes with junctions of the same names.
        fn volumes(&self, names: &[&str]) -> Namespace {
            let ns = NamespaceLog::new(Arc::clone(&self.bucket), "r").unwrap();
            for v in names {
                crate::create_volume(Arc::clone(&self.bucket), "r", v, "mkfs", 4096).unwrap();
                ns.add(&self.bucket, "r", v, v).unwrap();
            }
            ns.head().unwrap()
        }

        fn lists(&self) -> u64 {
            self.faults.calls(crate::BucketOp::List)
        }
    }

    impl Side {
        fn round(&mut self, ns: &Namespace) -> Control {
            self.round_with(&Arc::new(NsTable::new(ns.clone()).unwrap()))
        }

        fn round_with(&mut self, table: &Arc<NsTable>) -> Control {
            self.members.refresh().unwrap();
            let head = self.ctl.head().unwrap();
            let notes = &mut self.notes;
            self.c
                .round(&self.ctl, &self.members, head, table, &mut |m| {
                    notes.push(m)
                })
                .unwrap()
                .unwrap()
        }

        /// Become the controller, so that later rounds do not list the
        /// control log.
        fn settle(&mut self) {
            for _ in 0..2 {
                self.round(&Namespace::default());
            }
        }

        fn table(&self) -> Vec<String> {
            let t = self.members.get().unwrap();
            t.nodes.iter().map(|m| m.node.clone()).collect()
        }
    }

    fn assigned(c: &Control) -> Vec<(&str, &str)> {
        c.assignments
            .iter()
            .map(|(v, n)| (v.as_str(), n.as_str()))
            .collect()
    }

    #[test]
    fn only_a_heartbeat_that_stands_still_makes_a_node_dead() {
        let w = World::with_policy(quick());
        let ns = Namespace::default();
        w.beat(&["n1", "n2", "n3"]);
        let mut n1 = w.side("n1");
        n1.round(&ns);
        assert_eq!(n1.table(), ["n1", "n2", "n3"]);
        let m = n1.members.get().unwrap().get("n2").unwrap().clone();
        assert_eq!((m.session, m.load), (7, 0));

        // The heartbeats of n2 cannot be read for longer than a node may be
        // silent. That is no reason to think it dead.
        let until = Instant::now() + WAIT * 2;
        while Instant::now() < until {
            w.beat(&["n1", "n3"]);
            w.faults
                .fail_nth(crate::BucketOp::Get, "nodes/n2", 1, crate::Fault::Before);
            n1.round(&ns);
            assert_eq!(n1.table(), ["n1", "n2", "n3"]);
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(n1.notes.iter().all(|m| m.contains("heartbeats not read")));
        assert!(!n1.notes.is_empty());

        // Now they can, and it does not beat: from here on its time runs.
        let start = Instant::now();
        while n1.table().len() == 3 {
            assert!(start.elapsed() < Duration::from_secs(20));
            std::thread::sleep(Duration::from_millis(20));
            w.beat(&["n1", "n3"]);
            n1.round(&ns);
        }
        assert_eq!(n1.table(), ["n1", "n3"]);
        assert!(start.elapsed() >= WAIT);
        // A clean stop counts at once, and so does a missing object.
        w.beat(&["n1"]);
        w.write("n3", true, &[]);
        n1.round(&ns);
        assert_eq!(n1.table(), ["n1"]);
        w.beat(&["n1", "n2", "n3"]);
        n1.round(&ns);
        assert_eq!(n1.table(), ["n1", "n2", "n3"]);
        w.beat(&["n1", "n3"]);
        w.bucket.delete("r/cluster/nodes/n2").unwrap();
        n1.round(&ns);
        assert_eq!(n1.table(), ["n1", "n3"]);
    }

    /// Nobody can reach the store for longer than a node may be silent. The
    /// first reads after that find what was there before.
    #[test]
    fn an_outage_makes_nobody_dead() {
        let policy = LivenessPolicy {
            interval: Duration::from_millis(100),
            ..quick()
        };
        let w = World::with_policy(policy);
        let ns = Namespace::default();
        w.beat(&["n1", "n2", "n3"]);
        let (mut n1, mut n2) = (w.side("n1"), w.side("n2"));
        n1.round(&ns);
        n2.round(&ns);
        for _ in 0..3 {
            w.beat(&["n1", "n2", "n3"]);
            n1.round(&ns);
            n2.round(&ns);
            std::thread::sleep(WAIT * 2);
            // n1 comes first, before anybody could beat again.
            n1.round(&ns);
            assert_eq!(n1.table(), ["n1", "n2", "n3"]);
            // Nor does the other node replace the controller.
            assert_eq!(n2.round(&ns).controller, "n1");
        }
    }

    /// Where rounds are always slow, each has the look of one after an
    /// outage. A dead node is found all the same.
    #[test]
    fn slow_rounds_find_a_dead_node() {
        let policy = LivenessPolicy::default();
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut beat = Beat::new(true);
        beat.saw(vec![1], start, policy.interval);
        beat.until = start;
        let mut rounds = 0;
        while !beat.is_gone(&policy) {
            rounds += 1;
            assert!(rounds < 10);
            beat.saw(vec![1], at(rounds * 60), policy.interval);
        }
        // One excuse, then two intervals of 2 s for each round.
        assert_eq!(rounds, 5);
        beat.saw(vec![2], at(1000), policy.interval);
        assert!(!beat.is_gone(&policy));
    }

    /// A node that is not the controller reads one heartbeat, and a read
    /// that fails does not make it take the role.
    #[test]
    fn a_dead_controller_is_replaced_and_no_other() {
        let w = World::with_policy(quick());
        let ns = Namespace::default();
        w.beat(&["n1", "n2"]);
        let mut n1 = w.side("n1");
        n1.round(&ns);
        let mut n2 = w.side("n2");
        assert_eq!(n2.round(&ns).controller, "n1");
        let gets = w.faults.calls(crate::BucketOp::Get);
        // Control entry, table of nodes, heartbeat.
        assert_eq!(n2.round(&ns).controller, "n1");
        assert_eq!(w.faults.calls(crate::BucketOp::Get) - gets, 3);
        let mut c = n2.round(&ns);
        let start = Instant::now();
        while c.controller == "n1" {
            assert!(start.elapsed() < Duration::from_secs(20));
            std::thread::sleep(Duration::from_millis(20));
            w.faults
                .fail_nth(crate::BucketOp::Get, "nodes/n1", 1, crate::Fault::Before);
            assert_eq!(n2.round(&ns).controller, "n1");
            c = n2.round(&ns);
        }
        assert!(start.elapsed() >= WAIT - Duration::from_millis(100));
        assert_eq!(c.controller, "n2");
        // It knows already that n1 is dead.
        assert_eq!(n2.table(), ["n2"]);
        assert_eq!(n2.members.get().unwrap().controller, "n2");
        // The old one sees it and follows.
        w.beat(&["n1", "n2"]);
        assert_eq!(n1.round(&ns), c);
        assert_eq!(n2.round(&ns), c);
        assert_eq!(n2.table(), ["n1", "n2"]);
    }

    #[test]
    fn a_new_controller_does_not_believe_old_heartbeats() {
        let w = World::new();
        let ns = w.volumes(&["va", "vb", "vc"]);
        // n0 and n4 died long ago. n4 still has an assignment.
        w.beat(&["n0", "n1", "n2", "n3", "n4"]);
        let ctl = ControlLog::new(Arc::clone(&w.bucket), "r").unwrap();
        let first = Control {
            generation: 1,
            controller: "n1".into(),
            assignments: [("vb".to_string(), "n4".to_string())].into(),
        };
        assert!(ctl.append(&first).unwrap());
        let member = |n: &str| Member {
            node: n.into(),
            session: 7,
            load: 0,
        };
        let mut n2 = w.side("n2");
        n2.members
            .publish(&Members {
                controller: "n1".into(),
                nodes: ["n1", "n2", "n3"].map(member).into(),
            })
            .unwrap();
        w.write("n1", true, &[]);
        let c = n2.round(&ns);
        assert_eq!(c.controller, "n2");
        assert_eq!(assigned(&c), [("va", "n2"), ("vb", "n4"), ("vc", "n3")]);
        assert_eq!(n2.table(), ["n2", "n3", "n4"]);
        // One beat shows that n0 is alive after all.
        w.beat(&["n0"]);
        n2.round(&ns);
        assert_eq!(n2.table(), ["n0", "n2", "n3", "n4"]);
        // A node that appears later counts at once.
        w.beat(&["n5"]);
        n2.round(&ns);
        assert_eq!(n2.table(), ["n0", "n2", "n3", "n4", "n5"]);
    }

    #[test]
    fn manifests_are_read_only_to_place_a_volume() {
        let w = World::new();
        let ns = w.volumes(&["va", "vb", "vc", "vd"]);
        w.write("n1", false, &["vb"]);
        w.beat(&["n2"]);
        let mut n1 = w.side("n1");
        n1.settle();
        // Two nodes are free for four volumes. Only va has to be looked at:
        // vb is in one heartbeat.
        let lists = w.lists();
        let c = n1.round(&ns);
        assert_eq!(assigned(&c), [("va", "n1"), ("vb", "n2")]);
        assert_eq!(w.lists() - lists, 2, "heartbeats and va");
        // No node is free.
        let lists = w.lists();
        assert_eq!(n1.round(&ns), c);
        assert_eq!(w.lists() - lists, 1, "heartbeats");

        // vc cannot be read: it waits, and the new node gets vd. That one is
        // in two heartbeats, so its manifest decides.
        let manifest = VolumeKeys::new("r", "vc").unwrap().manifest(2);
        w.bucket.put(&manifest, b"junk".to_vec()).unwrap();
        w.write("n1", false, &["vb", "vd"]);
        w.write("n2", false, &["vd"]);
        w.beat(&["n3"]);
        let lists = w.lists();
        let c = n1.round(&ns);
        let want = [("va", "n1"), ("vb", "n2"), ("vd", "n3")];
        assert_eq!(assigned(&c), want);
        assert_eq!(w.lists() - lists, 3, "heartbeats, vc and vd");
        assert_eq!(n1.notes.len(), 1, "{:?}", n1.notes);
        assert!(n1.notes[0].starts_with("volume vc: not placed"));
        // It is not tried again in the next round, though a node is free.
        w.beat(&["n4"]);
        let lists = w.lists();
        assert_eq!(n1.round(&ns), c);
        assert_eq!(w.lists() - lists, 1, "heartbeats");
    }

    #[test]
    fn a_round_gives_up_after_many_failures() {
        let w = World::new();
        let ns = namespace(
            (0..100u8)
                .map(|i| junction(&format!("j{i:02}"), &format!("missing{i:02}"), i))
                .collect(),
        );
        w.beat(&["n1"]);
        let mut n1 = w.side("n1");
        n1.settle();
        let lists = w.lists();
        assert!(n1.round(&ns).assignments.is_empty());
        assert_eq!(w.lists() - lists, 1 + MAX_FAILURES as u64);
    }

    /// Far more junctions than nodes, as always today: most have no node.
    #[test]
    fn a_round_without_a_change_places_nothing() {
        let w = World::new();
        let log = NamespaceLog::new(Arc::clone(&w.bucket), "r").unwrap();
        log.update(|js| {
            js.extend((0..100_000).map(|i| {
                let name = format!("v{i:06}");
                junction(&name, &name, 1)
            }));
            Ok(())
        })
        .unwrap();
        let reader = NamespaceLog::new(Arc::clone(&w.bucket), "r").unwrap();
        let first = reader.table().unwrap();
        w.write("n1", false, &["v000000"]);
        w.write("n2", false, &["v000001"]);
        let mut n1 = w.side("n1");
        n1.round_with(&first);
        let placed = n1.round_with(&first);
        assert_eq!(assigned(&placed), [("v000000", "n1"), ("v000001", "n2")]);
        let passes = n1.c.passes;
        for _ in 0..100 {
            let table = reader.table().unwrap();
            assert!(Arc::ptr_eq(&table, &first), "decoded again");
            assert_eq!(n1.round_with(&table), placed);
        }
        assert_eq!(n1.c.passes, passes);

        // A node goes.
        w.write("n2", true, &[]);
        assert_eq!(assigned(&n1.round_with(&first)), [("v000000", "n1")]);
        assert_eq!(n1.c.passes, passes + 1);
        // It comes back.
        w.write("n2", false, &["v000001"]);
        assert_eq!(n1.round_with(&first).assignments, placed.assignments);
        // Another table.
        n1.round_with(&first);
        let passes = n1.c.passes;
        log.update(|js| {
            js.remove(0);
            Ok(())
        })
        .unwrap();
        w.write("n1", false, &["v000002"]);
        let c = n1.round_with(&reader.table().unwrap());
        assert_eq!(assigned(&c), [("v000001", "n2"), ("v000002", "n1")]);
        assert_eq!(n1.c.passes, passes + 1);
        // An operator moves a volume: the target gives its own up, and the
        // node without one gets another.
        n1.ctl.reassign("v000009", "n2").unwrap();
        w.write("n1", false, &["v000002"]);
        let c = n1.round_with(&reader.table().unwrap());
        assert_eq!(assigned(&c), [("v000002", "n1"), ("v000009", "n2")]);
    }

    /// A volume that could not be placed is looked at again.
    #[test]
    fn a_volume_that_waits_for_a_node_is_not_forgotten() {
        let w = World::new();
        w.beat(&["n1"]);
        let table = NsTable::new(namespace(vec![junction("a", "va", 1)])).unwrap();
        let table = Arc::new(table);
        let mut n1 = w.side("n1");
        for _ in 0..3 {
            assert!(n1.round_with(&table).assignments.is_empty());
        }
        crate::create_volume(Arc::clone(&w.bucket), "r", "va", "mkfs", 4096).unwrap();
        // The time after which it is tried again.
        n1.c.skip.clear();
        assert_eq!(assigned(&n1.round_with(&table)), [("va", "n1")]);
    }

    #[test]
    fn of_many_nodes_one_replaces_the_controller() {
        let w = World::new();
        let ns = w.volumes(&["va"]);
        let ns = Arc::new(NsTable::new(ns).unwrap());
        let names: Vec<String> = (0..20).map(|i| format!("n{i:02}")).collect();
        w.beat(&["boss"]);
        w.side("boss").round_with(&ns);
        let all: Vec<&str> = names.iter().map(String::as_str).collect();
        w.beat(&all);
        w.write("boss", true, &[]);
        let start = std::sync::Barrier::new(names.len());
        let sides: Vec<Side> = in_parallel(&names, names.len(), |n| {
            let mut side = w.side(n);
            side.members.refresh().unwrap();
            let head = side.ctl.head().unwrap();
            assert_eq!(head.as_ref().unwrap().controller, "boss");
            start.wait();
            side.c
                .round(&side.ctl, &side.members, head, &ns, &mut |_| {})
                .unwrap();
            side
        });
        let scanned: Vec<&Side> = sides.iter().filter(|s| s.c.nodes.is_some()).collect();
        assert_eq!(scanned.len(), 1);
        let ctl = &scanned[0].ctl;
        assert_eq!(ctl.head().unwrap().unwrap().controller, scanned[0].c.me);
        // boss's claim and decision, one claim, one decision.
        let ctl = crate::open_log(Arc::clone(&w.bucket), "r/cluster/ctl");
        assert_eq!(ctl.generations(0).unwrap(), [1, 2, 3, 4]);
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
                                js.push(junction(&name, &format!("v{w}-{i}"), w * 8 + i));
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
        let ns = shared.head().unwrap();
        assert_eq!((ns.junctions.len(), ns.next), (40, 43));
        assert!(trimmed.load(SeqCst) > 0);
    }
}
