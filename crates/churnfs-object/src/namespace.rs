//! The namespace map and the controller (plan step 4b; design "Global
//! namespace and routing").
//!
//! - `cluster/ns/<gen>`: write-once log of the junction table, junction
//!   name → uuid of the volume. It is the only place for the names of the
//!   volumes of a cluster: the keys of a volume have its uuid, and so have
//!   filehandles.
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
//! Both logs change rarely; nodes poll them once per interval.
//! The controller trims them ([`Retention`]).
//!
//! # What a round costs
//!
//! Only the controller lists the sessions of all nodes, and reads those that
//! have changed. Every other node reads the controller's, to replace it when
//! it is gone. So the requests of such a node do not grow with the nodes or
//! the volumes. The controller reads a manifest only for a volume that needs a
//! node while one is free.
//!
//! # Nothing here decides ownership
//!
//! A taker judges the old owner by its own reads of the manifest log and
//! the session of the old owner ([`crate::liveness`]) and never by the table
//! of nodes or by what the controller thinks. An old or wrong entry here costs
//! a wrong referral, a delay or a needless move. What the controller does for
//! the takers is to break a silent session, by the rules that hold for
//! everybody, so that they find it broken and need not wait.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::bucket::{copy_error, CreateError, ETag, Fetched, ReplaceError};
use crate::caslog::{CasError, CasLog, LogTail, Retention};
use crate::keys::{validate_id, validate_name, ClusterKeys, VolumeId, VolumeKeys};
use crate::liveness::{
    break_session, is_temporary, read_claim, read_session, Break, FoundSession, LivenessPolicy,
    SessionObject, Watch,
};
use crate::manifest::ManifestLog;
use crate::Bucket;

const NS_MAGIC: &str = "cowns2";
/// Of an earlier version, which had names in the keys of volumes.
const OLD_NS_MAGIC: &str = "cowns1";
const CTL_MAGIC: &str = "cowctl1";
const MEMBERS_MAGIC: &str = "cowmem1";

/// The lowest number of a junction. NFS reserves the READDIR cookies 0 to 2.
const FIRST_NUMBER: u64 = 3;

fn bad(m: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, m.into())
}

/// The uuid of a volume in a line of text.
fn parse_uuid(s: &str) -> io::Result<VolumeId> {
    VolumeId::parse(s).map_err(|e| bad(e.to_string()))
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
    pub uuid: VolumeId,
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
    /// Sorted by name, unique names, uuids and numbers.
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
            s.push_str(&format!("j {} {} n={}\n", j.name, j.uuid, j.number));
        }
        s.into_bytes()
    }

    /// Number the junctions that have no number, in the order of the table.
    /// Every node does the same for a table without numbers.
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
        if head.first() == Some(&OLD_NS_MAGIC) {
            return Err(bad(
                "junction table of an earlier version of ChurnFS: its \
                 volumes have to be made anew, in another root or after the old one was removed",
            ));
        }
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
                ["j", name, uuid, more @ ..] => {
                    let number = number_in(more, "n")?;
                    if number.is_some_and(|n| n < FIRST_NUMBER || next.is_some_and(|x| n >= x)) {
                        return Err(bad(format!("bad number in {line:?}")));
                    }
                    ns.junctions.push(Junction {
                        name: name.to_string(),
                        uuid: parse_uuid(uuid)?,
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
            validate_name(&j.name)?;
        }
        for w in self.junctions.windows(2) {
            if w[1].name <= w[0].name {
                return Err(bad(format!("junctions out of order at {}", w[1].name)));
            }
        }
        let mut vols: Vec<VolumeId> = self.junctions.iter().map(|j| j.uuid).collect();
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
    by_uuid: HashMap<VolumeId, u32>,
    /// Sorted by number.
    by_number: Vec<u32>,
}

impl NsTable {
    pub fn new(ns: Namespace) -> io::Result<Self> {
        ns.validate()?;
        let mut t = Self {
            by_uuid: HashMap::with_capacity(ns.junctions.len()),
            by_number: (0..ns.junctions.len() as u32).collect(),
            ns,
        };
        for (i, j) in t.ns.junctions.iter().enumerate() {
            t.by_uuid.insert(j.uuid, i as u32);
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

    pub fn by_uuid(&self, uuid: VolumeId) -> Option<&Junction> {
        self.by_uuid.get(&uuid).map(|&i| self.at(i))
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

/// How often [`NamespaceLog::add`] tries while the store fails.
const ADD_TRIES: usize = 3;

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
        let log = CasLog::new(bucket, ClusterKeys::new(root)?.ns_dir());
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
        self.update_if(|js| f(js).map(|()| true))
    }

    /// [`Self::update`], but if `f` returns false the table stays as it is.
    fn update_if(
        &self,
        mut f: impl FnMut(&mut Vec<Junction>) -> io::Result<bool>,
    ) -> io::Result<Namespace> {
        loop {
            let head = self.head()?;
            let mut next = head.clone();
            next.generation += 1;
            if !f(&mut next.junctions)? {
                return Ok(head);
            }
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

    /// Add junction `name` for volume `id`, which has to exist: no name leads
    /// nowhere. [`io::ErrorKind::AlreadyExists`]: another volume has the name,
    /// or the volume has another one. If exactly this junction is there, it is
    /// done. After another error the name may lead to the volume or not.
    pub fn add(
        &self,
        bucket: &Arc<dyn Bucket>,
        root: &str,
        name: &str,
        id: VolumeId,
    ) -> io::Result<Namespace> {
        validate_name(name)?;
        let keys = VolumeKeys::new(root, id)?;
        if ManifestLog::in_bucket(Arc::clone(bucket), &keys)
            .head(0)?
            .is_none()
        {
            let text = format!("no volume {id}");
            return Err(io::Error::new(io::ErrorKind::NotFound, text));
        }
        let mut add = |js: &mut Vec<Junction>| {
            if let Some(x) = js.iter().find(|x| x.name == name || x.uuid == id) {
                if x.name == name && x.uuid == id {
                    return Ok(false);
                }
                let text = format!("volume {} has the junction /{} already", x.uuid, x.name);
                return Err(io::Error::new(io::ErrorKind::AlreadyExists, text));
            }
            js.push(Junction {
                name: name.to_string(),
                uuid: id,
                number: 0,
            });
            Ok(true)
        };
        let mut tries = 0;
        loop {
            tries += 1;
            match self.update_if(&mut add) {
                // It may be there all the same: the next try looks.
                Err(e) if is_temporary(&e) && tries < ADD_TRIES => {}
                done => return done,
            }
        }
    }
}

/// A controller decision.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Control {
    pub generation: u64,
    pub controller: String,
    /// volume → node.
    pub assignments: BTreeMap<VolumeId, String>,
    /// Volumes that an operator's move takes away from a live owner, until
    /// they have arrived. Any other volume stays with its owner, whatever node
    /// it is assigned to. Not one that its node has only in its log after a
    /// crash: that node gives it away without this.
    pub moving: BTreeSet<VolumeId>,
}

impl Control {
    pub fn encode(&self) -> Vec<u8> {
        let mut s = format!("{CTL_MAGIC} {} {}\n", self.generation, self.controller);
        for (v, n) in &self.assignments {
            s.push_str(&format!("a {v} {n}\n"));
        }
        for v in &self.moving {
            s.push_str(&format!("m {v}\n"));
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
            moving: BTreeSet::new(),
        };
        for line in lines {
            let f: Vec<&str> = line.split_whitespace().collect();
            match f.as_slice() {
                ["a", v, n, more @ ..] => {
                    values(more, "")?;
                    c.assignments.insert(parse_uuid(v)?, n.to_string());
                }
                ["m", v, more @ ..] => {
                    values(more, "")?;
                    c.moving.insert(parse_uuid(v)?);
                }
                [] => {}
                _ => return Err(bad(format!("bad control line {line:?}"))),
            }
        }
        Ok(c)
    }

    /// The volumes assigned to `node`.
    pub fn volumes_of<'a>(&'a self, node: &'a str) -> impl Iterator<Item = VolumeId> + 'a {
        self.assignments
            .iter()
            .filter(move |(_, n)| n.as_str() == node)
            .map(|(v, _)| *v)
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
        let log = CasLog::new(bucket, ClusterKeys::new(root)?.ctl_dir());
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

    /// [`Self::reassign_within`] for nodes that serve one volume each.
    pub fn reassign(&self, vol: VolumeId, node: &str) -> io::Result<Control> {
        self.reassign_within(vol, node, 1)
    }

    /// Assign `vol` to `node` (an operator's planned move), keeping the
    /// controller. Retries on races. Fails before the first decision.
    ///
    /// `max`: the volumes that a node may have. With one, what `node` has is
    /// freed. With more, it is an error if `node` is full: nobody said which of
    /// them should go.
    pub fn reassign_within(&self, vol: VolumeId, node: &str, max: usize) -> io::Result<Control> {
        validate_id("node id", node)?;
        loop {
            // An entry must name a controller, and there is none to keep.
            let Some(mut next) = self.head()? else {
                return Err(io::Error::other("no controller yet, try again later"));
            };
            next.generation += 1;
            let others: Vec<VolumeId> = next.volumes_of(node).filter(|v| *v != vol).collect();
            if max <= 1 {
                next.assignments.retain(|_, n| n != node);
                next.moving.extend(others);
            } else if others.len() >= max {
                let n = others.len();
                return Err(io::Error::other(format!(
                    "node {node} has {n} volumes already, move one away first"
                )));
            }
            next.moving.insert(vol);
            next.assignments.insert(vol, node.to_string());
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
    /// A restarted node has a new one.
    pub session: u64,
    /// How many volumes its session object lists.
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
    etag: ETag,
}

/// This process's copy of `cluster/members`, and the way to write it.
pub struct MembersTable {
    bucket: Arc<dyn Bucket>,
    key: String,
    /// None: not read yet, or there is no such object.
    known: Mutex<Option<Known>>,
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
        let etag = self.known.lock().unwrap().as_ref().map(|k| k.etag.clone());
        let (bytes, etag) = match self.bucket.get_if_changed(&self.key, etag.as_ref())? {
            Fetched::Unchanged => return Ok(()),
            Fetched::Missing => {
                *self.known.lock().unwrap() = None;
                return Ok(());
            }
            Fetched::Object { data, etag } => (data, etag),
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
        // None: there was no object.
        let seen = match &*self.known.lock().unwrap() {
            Some(k) if k.bytes == bytes => return Ok(true),
            k => k.as_ref().map(|k| k.etag.clone()),
        };
        let etag = match seen {
            None => match self.bucket.put_create_etag(&self.key, bytes.clone()) {
                Ok(tag) => tag,
                Err(CreateError::Exists) => return Ok(false),
                Err(CreateError::Io(e)) => return Err(e),
            },
            Some(tag) => match self.bucket.put_if_match(&self.key, bytes.clone(), &tag) {
                Ok(tag) => tag,
                Err(ReplaceError::Stale) => return Ok(false),
                Err(ReplaceError::Io(e)) => return Err(e),
            },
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

/// The live nodes, and how many volumes each has.
struct Room<'a> {
    max: usize,
    used: HashMap<&'a str, usize>,
    /// Those with room, the emptiest first, then by name.
    free: BTreeSet<(usize, &'a str)>,
    /// For how many volumes there is room.
    left: usize,
}

impl<'a> Room<'a> {
    fn new(live: &'a [String], max: usize) -> Self {
        Self {
            max,
            used: live.iter().map(|n| (n.as_str(), 0)).collect(),
            free: live.iter().map(|n| (0, n.as_str())).collect(),
            left: live.len().saturating_mul(max),
        }
    }

    /// One more volume for `node`. False: it is not alive, or full.
    fn take(&mut self, node: &str) -> bool {
        let Some((&name, used)) = self.used.get_key_value(node) else {
            return false;
        };
        let used = *used;
        if used >= self.max {
            return false;
        }
        self.free.remove(&(used, name));
        if used + 1 < self.max {
            self.free.insert((used + 1, name));
        }
        self.used.insert(name, used + 1);
        self.left -= 1;
        true
    }
}

/// Place volumes on live nodes, at most `max` on each. Keeps the assignments
/// `kept` to live nodes; otherwise prefers the node that owns the volume now,
/// then the live node with the fewest volumes, by name if equal.
///
/// `look` finds the owners of the volumes it is given, one answer for each.
/// It is asked only while there is room, and for no more volumes than that.
pub fn place(
    ns: &Namespace,
    kept: &BTreeMap<VolumeId, String>,
    live: &[String],
    max: usize,
    mut look: impl FnMut(&[&Junction]) -> Vec<Look>,
) -> BTreeMap<VolumeId, String> {
    let mut room = Room::new(live, max);
    let mut out = BTreeMap::new();
    let mut rest = Vec::new();
    for j in &ns.junctions {
        match kept.get(&j.uuid).filter(|n| room.take(n)) {
            Some(n) => {
                out.insert(j.uuid, n.clone());
            }
            None => rest.push(j),
        }
    }
    let mut rest = &rest[..];
    while room.left > 0 && !rest.is_empty() {
        let (now, later) = rest.split_at(room.left.min(rest.len()));
        rest = later;
        for (j, found) in now.iter().zip(look(now)) {
            let Look::Owner(owner) = found else {
                continue;
            };
            let owner = owner.filter(|n| room.take(n));
            let pick = owner.or_else(|| {
                let (_, n) = *room.free.first()?;
                room.take(n).then(|| n.to_string())
            });
            if let Some(n) = pick {
                out.insert(j.uuid, n);
            }
        }
    }
    out
}

/// A session as the controller sees it.
///
/// This is only its view. It can make a decision late; whether a volume may be
/// taken is judged by the taker itself (see [`crate::liveness`]).
struct Session {
    watch: Watch,
    /// None: it was not read yet, or does not decode.
    object: Option<SessionObject>,
    /// The process is known to have been alive lately. See
    /// [`Controller::scan`].
    sure: bool,
    /// When its object last changed.
    changed: Instant,
    /// Since when we know that it has ended.
    ended: Option<Instant>,
    /// Is this object what a node that crashed needs when it comes back? None:
    /// not asked yet. See [`Controller::clean`].
    keep: Option<bool>,
}

impl Session {
    fn new(sure: bool) -> Self {
        Self {
            watch: Watch::default(),
            object: None,
            sure,
            changed: Instant::now(),
            ended: None,
            keep: None,
        }
    }

    /// A read sent at `asked` returned `found`.
    fn saw(&mut self, (object, version): FoundSession, asked: Instant, interval: Duration) {
        let now = Instant::now();
        if self.watch.version() != Some(&version) {
            self.keep = None;
        }
        if self.watch.saw(version, asked, now, interval) {
            // It has beaten while we watched.
            self.sure = true;
            self.changed = now;
        }
        if object.as_ref().is_some_and(|o| o.state.is_final()) {
            self.ended.get_or_insert(now);
        } else {
            // Without `If-Match` a late beat can overwrite `broken`.
            self.ended = None;
        }
        self.object = object;
    }

    fn is_alive(&self) -> bool {
        self.sure && self.ended.is_none()
    }

    /// Nobody needs its object, if it is not that of a node which may come back.
    fn is_old(&self) -> bool {
        let limit = match self.keep {
            Some(true) => KEEP_LOG,
            _ => KEEP_ENDED,
        };
        self.ended.is_some_and(|t| t.elapsed() >= limit)
    }

    /// It names a log that may have changes which the bucket has not.
    fn has_log(&self) -> bool {
        let object = self.object.as_ref();
        object.is_some_and(|o| o.synced.is_some() && !o.ended_clean())
    }
}

/// The controller as another node sees it.
struct Boss {
    node: String,
    /// Its session. None: not known yet.
    session: Option<u64>,
    watch: Watch,
}

/// A node that counts as alive.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LiveNode {
    node: String,
    session: u64,
    /// What its session object lists.
    volumes: Vec<String>,
}

/// Requests a controller has under way at once.
const WIDTH: usize = 16;

/// How long the object of a session that has ended is kept.
const KEEP_ENDED: Duration = Duration::from_secs(3600);

/// The same for the last session of a node that crashed, if it used a log: only
/// its object tells the next start whether that log is whole.
const KEEP_LOG: Duration = Duration::from_secs(30 * 24 * 3600);

/// A node, and the number of one of its sessions.
type SessionId = (String, u64);

/// How long a volume is left alone after its manifest could not be read: a
/// minute, and less only where the rounds follow each other much faster than by
/// default.
fn retry_after(policy: &LivenessPolicy) -> Duration {
    policy
        .interval
        .saturating_mul(30)
        .min(Duration::from_secs(60))
}

/// After this many manifests that could not be read, a round looks at no more.
const MAX_FAILURES: usize = 16;

/// A round reads no more manifests than this to place volumes. The next one goes
/// on, so that a round stays short.
const LOOKS: usize = 1024;

/// A node's part in choosing and being the controller. Every node runs
/// [`Controller::round`]; only the controller, or a node replacing one that
/// is gone, writes.
pub struct Controller {
    bucket: Arc<dyn Bucket>,
    root: String,
    me: String,
    /// Our session.
    session: u64,
    policy: LivenessPolicy,
    /// While another node is the controller: that node.
    boss: Option<Boss>,
    /// While this node is the controller: every session. None: it has not
    /// looked yet.
    sessions: Option<HashMap<SessionId, Session>>,
    /// Volumes whose manifest could not be read, and when that was.
    skip: HashMap<VolumeId, Instant>,
    settled: Option<Settled>,
    /// The volumes that a node may have.
    max_volumes: usize,
    /// How often [`place`] ran, for tests.
    passes: u64,
}

/// What [`place`] was given when it changed nothing and had nothing left to
/// decide: every junction has its node, or every node is full. It asks for
/// no owner then, so with the same input it says the same again.
struct Settled {
    table: Arc<NsTable>,
    assignments: BTreeMap<VolumeId, String>,
    moving: BTreeSet<VolumeId>,
    live: Vec<LiveNode>,
}

impl Controller {
    /// For the node `me` and its session.
    pub fn new(
        bucket: Arc<dyn Bucket>,
        root: &str,
        (me, session): (&str, u64),
        policy: LivenessPolicy,
    ) -> Self {
        Self {
            bucket,
            root: root.to_string(),
            me: me.to_string(),
            session,
            policy,
            boss: None,
            sessions: None,
            skip: HashMap::new(),
            settled: None,
            max_volumes: 1,
            passes: 0,
        }
    }

    /// How many volumes a node may have, at least one. All nodes are to say the
    /// same: whichever is the controller uses its own number for all.
    pub fn set_max_volumes(&mut self, n: usize) {
        self.max_volumes = n.max(1);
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
                self.sessions = None;
                if let Some(h) = &head {
                    if !self.is_boss_gone(&h.controller, note) {
                        return Ok(head);
                    }
                }
                // Take the role first and look around after: of all the
                // nodes that see this, only the winner reads every session.
                let prev = head.unwrap_or_default();
                let claim = Control {
                    generation: prev.generation + 1,
                    controller: self.me.clone(),
                    assignments: prev.assignments,
                    moving: prev.moving,
                };
                if !ctl.append(&claim)? {
                    return ctl.head();
                }
                self.boss = None;
                claim
            }
        };
        let live = self.scan(members.get().as_deref(), &head, note)?;
        if let Err(e) = members.publish(&self.members(&live)) {
            note(format!("writing the table of nodes failed: {e}"));
        }
        let (assignments, moving) = self.assign(table, &head, &live, note);
        if assignments == head.assignments && moving == head.moving {
            return Ok(Some(head));
        }
        let next = Control {
            generation: head.generation + 1,
            controller: self.me.clone(),
            assignments,
            moving,
        };
        if ctl.append(&next)? {
            Ok(Some(next))
        } else {
            ctl.head()
        }
    }

    /// Is `boss`, the controller, gone? One request at rest.
    fn is_boss_gone(&mut self, boss: &str, note: &mut dyn FnMut(String)) -> bool {
        if self.boss.as_ref().is_none_or(|b| b.node != boss) {
            self.boss = Some(Boss {
                node: boss.to_string(),
                session: None,
                watch: Watch::default(),
            });
        }
        self.look_at_boss().unwrap_or_else(|e| {
            note(format!("looking at the controller's session failed: {e}"));
            false
        })
    }

    /// Has the session of the controller ended? Break it if it is silent.
    fn look_at_boss(&mut self) -> io::Result<bool> {
        let (bucket, root) = (self.bucket.as_ref(), &self.root);
        let b = self.boss.as_mut().expect("set by the caller");
        loop {
            if let Some(session) = b.session {
                let asked = Instant::now();
                let found = read_session(bucket, root, &b.node, session)?;
                let live = |(o, _): &FoundSession| !o.as_ref().is_some_and(|o| o.state.is_final());
                if let Some((object, version)) = found.filter(live) {
                    let interval = self.policy.interval;
                    b.watch
                        .saw(version.clone(), asked, Instant::now(), interval);
                    if !b.watch.is_due(&self.policy) {
                        return Ok(false);
                    }
                    let by = (self.me.as_str(), self.session);
                    let watched = (object.as_ref(), &version);
                    if break_session(bucket, root, &b.node, session, watched, by)? == Break::Changed
                    {
                        return Ok(false);
                    }
                }
            }
            // It has ended, or we do not know it yet. The node may run again.
            match read_claim(bucket, root, &b.node)? {
                Some((Ok(claim), _)) if b.session != Some(claim.session) => {
                    b.session = Some(claim.session);
                    b.watch = Watch::default();
                }
                _ => return Ok(true),
            }
        }
    }

    /// Look at every session, break those that are silent, and return the live
    /// nodes, by name.
    ///
    /// A session seen for the first time counts as alive until it had `T +
    /// margin` to beat. Not so in the first scan of a new controller, which
    /// may find sessions that died with nobody there to break them: there
    /// somebody must vouch for the node, the last table of nodes (`before`) or
    /// an assignment in `head`. Any other counts from its next beat.
    fn scan(
        &mut self,
        before: Option<&Members>,
        head: &Control,
        note: &mut dyn FnMut(String),
    ) -> io::Result<Vec<LiveNode>> {
        let keys = ClusterKeys::new(&self.root)?;
        let (bucket, root) = (self.bucket.as_ref(), self.root.as_str());
        let asked = Instant::now();
        let listed: Vec<(SessionId, ETag)> = bucket
            .list_meta(&keys.sessions_dir(), None)?
            .into_iter()
            .filter_map(|(k, m)| Some((keys.parse_session(&k)?, m.etag)))
            .collect();
        let first = self.sessions.is_none();
        let mut last = self.sessions.take().unwrap_or_default();
        // One request per session that has changed: per live node.
        let changed: Vec<&SessionId> = listed
            .iter()
            .filter(|(id, version)| last.get(id).and_then(|s| s.watch.version()) != Some(version))
            .map(|(id, _)| id)
            .collect();
        let reads = in_parallel(&changed, WIDTH, |(node, session)| {
            let asked = Instant::now();
            (asked, read_session(bucket, root, node, *session))
        });
        let mut reads: HashMap<&SessionId, _> = changed.into_iter().zip(reads).collect();
        let assigned: HashSet<&str> = head.assignments.values().map(String::as_str).collect();
        let vouched = |n: &str| {
            !first
                || n == self.me
                || assigned.contains(n)
                || before.is_none_or(|t| t.get(n).is_some())
        };
        // Sessions without an object are left out: they have ended.
        let mut seen = HashMap::new();
        let mut failed: Vec<String> = Vec::new();
        for (id, version) in &listed {
            let mut s = last
                .remove(id)
                .unwrap_or_else(|| Session::new(vouched(&id.0)));
            match reads.remove(id) {
                Some((asked, Ok(Some(found)))) => s.saw(found, asked, self.policy.interval),
                Some((_, Ok(None))) => continue,
                Some((_, Err(e))) => failed.push(format!("{}: {e}", id.0)),
                // The same as before.
                None => {
                    let found = (s.object.take(), version.clone());
                    s.saw(found, asked, self.policy.interval);
                }
            }
            seen.insert(id.clone(), s);
        }
        if let Some(e) = failed.first() {
            note(format!("{} sessions not read: {e}", failed.len()));
        }
        self.break_silent(&mut seen, note);
        self.clean(&mut seen, note);

        // A node that has just started again may still have its old session.
        let mut alive: HashMap<&str, (&SessionId, &Session)> = HashMap::new();
        for (id, s) in seen.iter().filter(|(_, s)| s.is_alive()) {
            let newest = alive.entry(&id.0).or_insert((id, s));
            if (newest.1.changed, newest.0) < (s.changed, id) {
                *newest = (id, s);
            }
        }
        let mut live: Vec<LiveNode> = alive
            .into_values()
            .map(|((node, session), s)| LiveNode {
                node: node.clone(),
                session: *session,
                volumes: s.object.as_ref().map_or(Vec::new(), |o| o.volumes.clone()),
            })
            .collect();
        live.sort_by(|a, b| a.node.cmp(&b.node));
        self.sessions = Some(seen);
        Ok(live)
    }

    /// Break every session that stood still for `W`. Its node counts as alive
    /// until that has succeeded.
    fn break_silent(&self, seen: &mut HashMap<SessionId, Session>, note: &mut dyn FnMut(String)) {
        let silent: Vec<(SessionId, FoundSession)> = seen
            .iter()
            .filter(|(_, s)| s.ended.is_none() && s.watch.is_due(&self.policy))
            // Our own may beat again. If not, another node ends it.
            .filter(|(id, _)| (id.0.as_str(), id.1) != (&self.me, self.session))
            .filter_map(|(id, s)| {
                let version = s.watch.version()?.clone();
                Some((id.clone(), (s.object.clone(), version)))
            })
            .collect();
        let by = (self.me.as_str(), self.session);
        let done = in_parallel(&silent, WIDTH, |((node, session), (object, version))| {
            let (bucket, watched) = (self.bucket.as_ref(), (object.as_ref(), version));
            break_session(bucket, &self.root, node, *session, watched, by)
        });
        for ((id, _), done) in silent.iter().zip(done) {
            match done {
                Ok(Break::Ended(_)) => {
                    let s = seen.get_mut(id).expect("taken from there");
                    s.ended = Some(Instant::now());
                }
                Ok(Break::Missing) => drop(seen.remove(id)),
                // The next round finds its beat.
                Ok(Break::Changed) => {}
                Err(e) => note(format!("ending the silent session of {}: {e}", id.0)),
            }
        }
    }

    /// Delete some of the objects of sessions that ended long ago. Nobody needs
    /// them: a missing object says the same. One that the next start of its node
    /// needs is kept for longer, so its claim is read, once.
    fn clean(&self, seen: &mut HashMap<SessionId, Session>, note: &mut dyn FnMut(String)) {
        // Without the kept ones: they must not fill a round.
        let mut old: Vec<SessionId> = seen
            .iter()
            .filter(|(_, s)| s.is_old())
            .map(|(id, _)| id.clone())
            .take(WIDTH)
            .collect();
        let ask: Vec<SessionId> = old
            .iter()
            .filter(|id| seen[id].keep.is_none() && seen[id].has_log())
            .cloned()
            .collect();
        let claims = in_parallel(&ask, WIDTH, |(node, _)| {
            read_claim(self.bucket.as_ref(), &self.root, node)
        });
        for (id, claim) in ask.iter().zip(claims) {
            let keep = match claim {
                Ok(Some((Ok(claim), _))) => Some(claim.session == id.1),
                // Nobody can tell whom it names.
                Ok(Some((Err(_), _))) => Some(true),
                Ok(None) => Some(false),
                // Asked again in the next round.
                Err(e) => {
                    note(format!("reading the claim of {}: {e}", id.0));
                    None
                }
            };
            seen.get_mut(id).expect("taken from there").keep = keep;
            if keep != Some(false) {
                old.retain(|old| old != id);
            }
        }
        let keys = ClusterKeys::new(&self.root);
        for id in old {
            let deleted = keys
                .as_ref()
                .map_err(copy_error)
                .and_then(|k| self.bucket.delete(&k.session(&id.0, id.1)?));
            match deleted {
                Ok(()) => drop(seen.remove(&id)),
                Err(e) => note(format!("deleting an old session of {}: {e}", id.0)),
            }
        }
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

    /// [`place`] the volumes on `live`, and keep those that have a live owner
    /// where they are. Returns the next assignments and [`Control::moving`].
    ///
    /// A decision can name another node than the owner: when all nodes start
    /// again, the first one places volumes before it sees that their owners are
    /// back. What a live node holds is then assigned to it again, unless an
    /// operator moves it.
    fn assign(
        &mut self,
        table: &Arc<NsTable>,
        head: &Control,
        live: &[LiveNode],
        note: &mut dyn FnMut(String),
    ) -> (BTreeMap<VolumeId, String>, BTreeSet<VolumeId>) {
        let prev = &head.assignments;
        if let Some(s) = &self.settled {
            if Arc::ptr_eq(&s.table, table)
                && s.assignments == *prev
                && s.moving == head.moving
                && s.live == live
            {
                return (s.assignments.clone(), s.moving.clone());
            }
        }
        self.settled = None;
        self.passes += 1;
        // None: several nodes list the volume.
        let mut holders: HashMap<VolumeId, Option<&str>> = HashMap::new();
        for n in live {
            // What is no uuid is not in the table, and so is not placed.
            for v in n.volumes.iter().filter_map(|v| VolumeId::parse(v).ok()) {
                holders
                    .entry(v)
                    .and_modify(|h| *h = None)
                    .or_insert(Some(&n.node));
            }
        }
        let holder = |v: &VolumeId| holders.get(v).copied().flatten();
        let max = self.max_volumes;
        let mut used: HashMap<&str, usize> = live.iter().map(|n| (n.node.as_str(), 0)).collect();
        let mut kept: BTreeMap<VolumeId, String> = BTreeMap::new();
        let mut keep = |v: VolumeId, n: &str| {
            if let Some(used) = used.get_mut(n).filter(|used| **used < max) {
                if table.by_uuid(v).is_some() && !kept.contains_key(&v) {
                    *used += 1;
                    kept.insert(v, n.to_string());
                }
            }
        };
        // If a node has more than it may: what it serves goes before what is only
        // on its way, and that before what it has not begun.
        for (v, n) in prev.iter().filter(|(v, n)| holder(v) == Some(n)) {
            keep(*v, n);
        }
        for n in live {
            let held = n.volumes.iter().filter_map(|v| VolumeId::parse(v).ok());
            let stays = |v: &VolumeId| holder(v) == Some(&n.node) && !head.moving.contains(v);
            held.filter(stays).for_each(|v| keep(v, &n.node));
        }
        for moves in [true, false] {
            let those = prev
                .iter()
                .filter(|(v, _)| head.moving.contains(v) == moves);
            those.for_each(|(v, n)| keep(*v, n));
        }
        let (bucket, root, skip) = (&self.bucket, &self.root, &mut self.skip);
        let wait = retry_after(&self.policy);
        skip.retain(|_, at| at.elapsed() < wait);
        let (mut failures, mut looks) = (0, 0);
        let names: Vec<String> = live.iter().map(|n| n.node.clone()).collect();
        let placed = place(&table.ns, &kept, &names, max, |js| {
            let ask: Vec<&Junction> = js
                .iter()
                .copied()
                .filter(|j| holder(&j.uuid).is_none() && !skip.contains_key(&j.uuid))
                .collect();
            let ask = &ask[..ask.len().min(LOOKS - looks)];
            looks += ask.len();
            let mut found = HashMap::new();
            for some in ask.chunks(WIDTH) {
                if failures >= MAX_FAILURES {
                    break;
                }
                let answers = in_parallel(some, WIDTH, |j| read_owner(bucket, root, j.uuid));
                for (j, r) in some.iter().zip(answers) {
                    match r {
                        Ok(owner) => {
                            found.insert(j.uuid, owner);
                        }
                        // Only this volume has to wait.
                        Err(e) => {
                            let (uuid, name) = (j.uuid, &j.name);
                            note(format!("volume {uuid} at /{name}: not placed: {e}"));
                            skip.insert(j.uuid, Instant::now());
                            failures += 1;
                        }
                    }
                }
            }
            js.iter()
                .map(|j| match (holder(&j.uuid), found.remove(&j.uuid)) {
                    (Some(n), _) => Look::Owner(Some(n.to_string())),
                    (None, Some(owner)) => Look::Owner(Some(owner)),
                    (None, None) => Look::Skip,
                })
                .collect()
        });
        // A mark goes when the volume has arrived. Not when nobody lists it: the
        // next beat of its new owner may just not have come.
        let arrived =
            |v: &VolumeId| holder(v).is_some_and(|n| placed.get(v).is_some_and(|p| p == n));
        let mut moving = head.moving.clone();
        moving.retain(|v| table.by_uuid(*v).is_some() && !arrived(v));
        if placed == *prev
            && moving == head.moving
            && (placed.len() == table.len() || placed.len() == names.len().saturating_mul(max))
        {
            self.settled = Some(Settled {
                table: Arc::clone(table),
                assignments: placed.clone(),
                moving: moving.clone(),
                live: live.to_vec(),
            });
        }
        (placed, moving)
    }
}

/// The node that serves `vol` by its newest manifest.
fn read_owner(bucket: &Arc<dyn Bucket>, root: &str, vol: VolumeId) -> io::Result<String> {
    let keys = VolumeKeys::new(root, vol)?;
    match ManifestLog::in_bucket(Arc::clone(bucket), &keys).head(0)? {
        Some(m) => Ok(m.successor.unwrap_or(m.owner)),
        None => Err(io::Error::new(io::ErrorKind::NotFound, "no manifest")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::test_id;
    use crate::liveness::{Claim, SessionState};

    /// A junction without a number.
    fn junction(name: &str, volume: &str) -> Junction {
        Junction {
            name: name.into(),
            uuid: test_id(volume),
            number: 0,
        }
    }

    /// The label of a [`test_id`].
    fn label(id: &VolumeId) -> &str {
        std::str::from_utf8(&id.0).unwrap().trim_end_matches('\0')
    }

    /// Volumes as a table names them.
    fn three() -> [VolumeId; 3] {
        ["va", "vb", "vc"].map(test_id)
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
        let ns = namespace(vec![junction("a", "vol-a"), junction("b", "vol-b")]);
        assert_eq!(Namespace::decode(&ns.encode()).unwrap(), ns);
        let empty = Namespace {
            generation: 3,
            ..Namespace::default()
        };
        assert_eq!(empty.encode(), b"cowns2 3\n");
        assert_eq!(Namespace::decode(&empty.encode()).unwrap(), empty);
        let mut c = Control {
            generation: 7,
            controller: "node-1".into(),
            ..Control::default()
        };
        c.assignments.insert(test_id("vol-a"), "node-2".into());
        assert_eq!(Control::decode(&c.encode()).unwrap(), c);
        assert!(c.volumes_of("node-2").eq([test_id("vol-a")]));
        c.moving.insert(test_id("vol-b"));
        let (a, b) = (test_id("vol-a"), test_id("vol-b"));
        let end = format!("\na {a} node-2\nm {b}\n");
        assert!(c.encode().ends_with(end.as_bytes()));
        assert_eq!(Control::decode(&c.encode()).unwrap(), c);
        let mut dup = ns.clone();
        dup.junctions[1].uuid = test_id("vol-a");
        assert!(Namespace::decode(&dup.encode()).is_err());
    }

    /// A line has no place for a name of the volume, and an earlier table, which
    /// had one, is not taken for an empty namespace.
    #[test]
    fn a_table_has_uuids_only() {
        let ns = namespace(vec![junction("a", "va")]);
        let text = "cowns2 1 next=4\nj a 76610000000000000000000000000000 n=3\n";
        assert_eq!(String::from_utf8(ns.encode()).unwrap(), text);
        let old = text
            .replace("cowns2", "cowns1")
            .replace("j a ", "j a vol-a ");
        for old in [&old, "cowns1 1\n"] {
            let e = Namespace::decode(old.as_bytes()).unwrap_err().to_string();
            assert!(e.contains("earlier version of ChurnFS"), "{e}");
            let store = Arc::new(crate::MemObjectStore::new());
            store
                .put("r/cluster/ns/00000000000000000001", old.into())
                .unwrap();
            let before = store.object_keys();
            let bucket: Arc<dyn Bucket> = store.clone();
            let log = NamespaceLog::new(Arc::clone(&bucket), "r").unwrap();
            assert!(log.head().is_err() && log.table().is_err());
            crate::create_volume(bucket.clone(), "r", test_id("va"), "mkfs", 4096).unwrap();
            assert!(log.add(&bucket, "r", "a", test_id("va")).is_err());
            assert!(store
                .object_keys()
                .iter()
                .filter(|k| k.contains("/cluster/"))
                .eq(&before));
        }
        // A junction with the form of a uuid could not be told from a volume.
        let id = test_id("va").to_string();
        for name in [id.clone(), id.to_uppercase()] {
            let mut ns = ns.clone();
            ns.junctions[0].name = name;
            assert!(Namespace::decode(&ns.encode()).is_err());
        }
    }

    #[test]
    fn a_junction_is_added_once() {
        let faults = Arc::new(crate::FaultBucket::new(Arc::new(
            crate::MemObjectStore::new(),
        )));
        let bucket: Arc<dyn Bucket> = faults.clone();
        for v in ["va", "vb"] {
            crate::create_volume(Arc::clone(&bucket), "r", test_id(v), "mkfs", 4096).unwrap();
        }
        let log = NamespaceLog::new(Arc::clone(&bucket), "r").unwrap();
        let add = |name, v| log.add(&bucket, "r", name, test_id(v));
        // The answer is lost, or the request.
        for (name, v, fault) in [
            ("a", "va", crate::Fault::After),
            ("b", "vb", crate::Fault::Before),
        ] {
            faults.fail_nth(crate::BucketOp::PutCreate, "cluster/ns", 1, fault);
            assert!(add(name, v)
                .unwrap()
                .junctions
                .iter()
                .any(|j| j.name == name));
        }
        let both = log.head().unwrap();
        assert_eq!((both.generation, both.junctions.len()), (2, 2));
        assert_eq!(add("a", "va").unwrap(), both, "it is there already");
        for (name, v, has) in [("a", "vb", "/a"), ("c", "va", "/a")] {
            let e = add(name, v).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::AlreadyExists);
            let text = format!("volume {} has the junction {has}", test_id("va"));
            assert!(e.to_string().contains(&text), "{e}");
        }
        assert_eq!(add("c", "vc").unwrap_err().kind(), io::ErrorKind::NotFound);
        assert_eq!(log.head().unwrap(), both);
    }

    /// Every node gives junctions without a number the same ones.
    #[test]
    fn a_table_without_numbers_is_numbered_by_name() {
        let [va, vb, vc] = three();
        let old = format!("cowns2 5\nj a {va}\nj b {vb}\nj c {vc}\n");
        let ns = Namespace::decode(old.as_bytes()).unwrap();
        let numbers: Vec<u64> = ns.junctions.iter().map(|j| j.number).collect();
        assert_eq!((numbers.as_slice(), ns.next), ([3, 4, 5].as_slice(), 6));
        // Beside numbers that are given, the free ones come after them.
        let mixed = format!("cowns2 5 next=20\nj a {va}\nj b {vb} n=7\n");
        let ns = Namespace::decode(mixed.as_bytes()).unwrap();
        assert_eq!((ns.junctions[0].number, ns.next), (20, 21));
    }

    #[test]
    fn a_number_is_never_used_again() {
        let bucket: Arc<dyn Bucket> = Arc::new(crate::MemObjectStore::new());
        let ns = NamespaceLog::new(Arc::clone(&bucket), "r").unwrap();
        let [_, vb, vc] = three();
        let old = format!("cowns2 1\nj b {vb}\nj c {vc}\n");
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
            set(&|js| js.push(junction("a", "va"))),
            want(&[("a", 5), ("b", 3), ("c", 4)])
        );
        // The highest goes, and the next one gets a new number.
        assert_eq!(
            set(&|js| js.retain(|j| j.name != "a")),
            want(&[("b", 3), ("c", 4)])
        );
        set(&|js| js.clear());
        assert_eq!(set(&|js| js.push(junction("d", "vd"))), want(&[("d", 6)]));
        let other = NamespaceLog::new(Arc::clone(&bucket), "r").unwrap();
        assert_eq!(numbers(other.head().unwrap()), want(&[("d", 6)]));
    }

    #[test]
    fn unknown_fields_are_skipped() {
        let [va, vb, _] = three();
        let text = format!("cowns2 5 color=red next=9 x=\nj a {va} size=1 n=4 y=a=b\n");
        let ns = Namespace::decode(text.as_bytes()).unwrap();
        assert_eq!((ns.next, ns.junctions[0].number), (9, 4));
        let text = format!("cowctl1 7 n1 since=3\na {va} n2 why=moved\n");
        let c = Control::decode(text.as_bytes()).unwrap();
        assert!(c.volumes_of("n2").eq([va]));
        let text = format!("cowctl1 7 n1\na {va} n2\nm {va} by=ops since=3\n");
        let c = Control::decode(text.as_bytes()).unwrap();
        assert_eq!(c.moving, [va].into());
        for bad in [
            "cowns2 5 red\n".to_string(),
            "cowns2 5 next=x\n".into(),
            "cowns2 5 next=4 next=5\n".into(),
            "cowns2 5\nk a va\n".into(),
            format!("cowns2 5\nj a {va} new\n"),
            format!("cowns2 5\nj a {va} n=-1\n"),
            format!("cowns2 5\nj a {va} n=0\n"),
            format!("cowns2 5\nj a {va} n=2\n"),
            format!("cowns2 5\nj a {va} n=4\nj b {vb} n=4\n"),
            format!("cowns2 5 next=4\nj a {va} n=4\n"),
            format!("cowns2 5\nj a {va} n={}\n", u64::MAX),
        ] {
            let e = Namespace::decode(bad.as_bytes()).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{bad}");
        }
        for bad in [
            "cowctl1 7 n1 x\n".to_string(),
            "cowctl1 7 n1\na v n2\n".into(),
            format!("cowctl1 7 n1\na {va} n2 x\n"),
            format!("cowctl1 7 n1\nm {va} x\n"),
            "cowctl1 7 n1\nm v\n".into(),
            "cowctl1 7 n1\nm\n".into(),
        ] {
            assert!(Control::decode(bad.as_bytes()).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_table_finds_its_junctions() {
        let (b, a) = (junction("b", "vb"), junction("a", "va"));
        let mut ns = namespace(vec![b]);
        // Added later, sorted before.
        ns.junctions.insert(0, a);
        ns.junctions.push(junction("c", "vc"));
        ns.number().unwrap();
        let t = NsTable::new(ns).unwrap();
        let name = |j: Option<&Junction>| j.map(|j| j.name.clone());
        assert_eq!(name(t.by_name(b"b")).as_deref(), Some("b"));
        assert_eq!(name(t.by_name(b"bb")), None);
        assert_eq!(name(t.by_uuid(test_id("vc"))).as_deref(), Some("c"));
        assert_eq!(name(t.by_uuid(test_id("c"))), None);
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
            let j = junction(n, n);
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
                .map(|n| junction(n, &format!("vol-{n}")))
                .collect(),
            ..Namespace::default()
        };
        let s = |v: &[(&str, &str)]| -> BTreeMap<VolumeId, String> {
            v.iter().map(|(a, b)| (test_id(a), b.to_string())).collect()
        };
        let live: Vec<String> = ["n1", "n2", "n3"].iter().map(|s| s.to_string()).collect();
        let prev = s(&[("vol-a", "n2")]);
        let mut asked = Vec::new();
        let mut look = |js: &[&Junction]| -> Vec<Look> {
            asked.extend(js.iter().map(|j| label(&j.uuid).to_string()));
            let owner = |j: &&Junction| (label(&j.uuid) == "vol-b").then(|| "n3".to_string());
            js.iter().map(|j| Look::Owner(owner(j))).collect()
        };
        let p = place(&ns, &prev, &live, 1, &mut look);
        assert_eq!(p, s(&[("vol-a", "n2"), ("vol-b", "n3"), ("vol-c", "n1")]));
        // n2 dies: vol-a goes to the only free node... none: stays unplaced
        // until a node is free. Nobody asks who owns it.
        let live2: Vec<String> = ["n1", "n3"].iter().map(|s| s.to_string()).collect();
        let p2 = place(&ns, &p, &live2, 1, &mut look);
        assert_eq!(p2, s(&[("vol-b", "n3"), ("vol-c", "n1")]));
        assert_eq!(asked, ["vol-b", "vol-c"]);
        // A volume that is skipped leaves its node to the next one.
        let skip_a = |js: &[&Junction]| {
            let look = |j: &&Junction| match label(&j.uuid) {
                "vol-a" => Look::Skip,
                _ => Look::Owner(None),
            };
            js.iter().map(look).collect()
        };
        let p = place(&ns, &s(&[]), &live2[..1], 1, skip_a);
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

    /// A cluster whose sessions the test writes itself.
    struct World {
        faults: Arc<crate::FaultBucket>,
        bucket: Arc<dyn Bucket>,
        seq: AtomicUsize,
        policy: LivenessPolicy,
        /// The nodes that run their second process.
        restarted: Mutex<HashSet<String>>,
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
            let faults = Arc::new(crate::FaultBucket::new(Arc::new(
                crate::MemObjectStore::new(),
            )));
            Self {
                bucket: Arc::clone(&faults) as Arc<dyn Bucket>,
                faults,
                seq: AtomicUsize::new(1),
                policy,
                restarted: Mutex::default(),
            }
        }

        fn session(&self, node: &str) -> u64 {
            7 + u64::from(self.restarted.lock().unwrap().contains(node))
        }

        /// From now on `node` is another process.
        fn restart(&self, node: &str) {
            assert!(self.restarted.lock().unwrap().insert(node.into()));
        }

        fn write(&self, node: &str, stopped: bool, volumes: &[&str]) {
            let session = self.session(node);
            let seq = self.seq.fetch_add(1, Ordering::SeqCst) as u64;
            let state = match stopped {
                true => SessionState::Stopped,
                false => SessionState::Live,
            };
            let object = SessionObject {
                volumes: volumes.iter().map(|v| test_id(v).to_string()).collect(),
                ..SessionObject::new(node, session, seq, state)
            };
            let claim = Claim {
                node: node.into(),
                session,
            };
            let keys = ClusterKeys::new("r").unwrap();
            let put = |key: io::Result<String>, data| self.bucket.put(&key.unwrap(), data);
            put(keys.session(node, session), object.encode()).unwrap();
            put(keys.node(node), claim.encode()).unwrap();
        }

        fn state(&self, node: &str, session: u64) -> Option<SessionState> {
            let found = read_session(self.bucket.as_ref(), "r", node, session).unwrap();
            found.map(|(o, _)| o.unwrap().state)
        }

        fn beat(&self, nodes: &[&str]) {
            nodes.iter().for_each(|n| self.write(n, false, &[]));
        }

        fn side(&self, me: &str) -> Side {
            let bucket = || Arc::clone(&self.bucket);
            Side {
                c: Controller::new(bucket(), "r", (me, self.session(me)), self.policy.clone()),
                ctl: ControlLog::new(bucket(), "r").unwrap(),
                members: MembersTable::new(bucket(), "r").unwrap(),
                notes: Vec::new(),
            }
        }

        /// Volumes with junctions of the same names.
        fn volumes(&self, names: &[&str]) -> Namespace {
            let ns = NamespaceLog::new(Arc::clone(&self.bucket), "r").unwrap();
            for v in names {
                crate::create_volume(Arc::clone(&self.bucket), "r", test_id(v), "mkfs", 4096)
                    .unwrap();
                ns.add(&self.bucket, "r", v, test_id(v)).unwrap();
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
            .map(|(v, n)| (label(v), n.as_str()))
            .collect()
    }

    #[test]
    fn only_a_session_that_stands_still_makes_a_node_dead() {
        let w = World::with_policy(quick());
        let ns = Namespace::default();
        w.beat(&["n1", "n2", "n3"]);
        let mut n1 = w.side("n1");
        n1.round(&ns);
        assert_eq!(n1.table(), ["n1", "n2", "n3"]);
        let m = n1.members.get().unwrap().get("n2").unwrap().clone();
        assert_eq!((m.session, m.load), (7, 0));

        // n2 beats, but that cannot be read for longer than a node may be
        // silent. That is no reason to think it dead.
        let until = Instant::now() + WAIT * 2;
        while Instant::now() < until {
            w.beat(&["n1", "n2", "n3"]);
            w.faults
                .fail_nth(crate::BucketOp::Get, "session/n2", 1, crate::Fault::Before);
            n1.round(&ns);
            assert_eq!(n1.table(), ["n1", "n2", "n3"]);
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(n1.notes.iter().all(|m| m.contains("sessions not read")));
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
        // Whoever wants its volumes need not wait again.
        assert_eq!(w.state("n2", 7), Some(SessionState::Broken));
        // A clean stop counts at once, and so does a missing object.
        w.beat(&["n1"]);
        w.write("n3", true, &[]);
        n1.round(&ns);
        assert_eq!(n1.table(), ["n1"]);
        w.restart("n2");
        w.restart("n3");
        w.beat(&["n1", "n2", "n3"]);
        n1.round(&ns);
        assert_eq!(n1.table(), ["n1", "n2", "n3"]);
        assert_eq!(n1.members.get().unwrap().get("n2").unwrap().session, 8);
        w.beat(&["n1", "n3"]);
        let key = ClusterKeys::new("r").unwrap().session("n2", 8).unwrap();
        w.bucket.delete(&key).unwrap();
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

    /// A node that is not the controller reads one session, and a read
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
        // Control entry, table of nodes, session of the controller.
        assert_eq!(n2.round(&ns).controller, "n1");
        assert_eq!(w.faults.calls(crate::BucketOp::Get) - gets, 3);
        let mut c = n2.round(&ns);
        let start = Instant::now();
        while c.controller == "n1" {
            assert!(start.elapsed() < Duration::from_secs(20));
            std::thread::sleep(Duration::from_millis(20));
            w.faults
                .fail_nth(crate::BucketOp::Get, "session/n1", 1, crate::Fault::Before);
            assert_eq!(n2.round(&ns).controller, "n1");
            c = n2.round(&ns);
        }
        assert!(start.elapsed() >= WAIT - Duration::from_millis(100));
        assert_eq!(c.controller, "n2");
        assert_eq!(w.state("n1", 7), Some(SessionState::Broken));
        // It knows already that n1 is dead.
        assert_eq!(n2.table(), ["n2"]);
        assert_eq!(n2.members.get().unwrap().controller, "n2");
        // The old one sees it and follows.
        w.restart("n1");
        w.beat(&["n1", "n2"]);
        assert_eq!(n1.round(&ns), c);
        assert_eq!(n2.round(&ns), c);
        assert_eq!(n2.table(), ["n1", "n2"]);
    }

    #[test]
    fn a_new_controller_does_not_believe_old_sessions() {
        let w = World::new();
        let ns = w.volumes(&["va", "vb", "vc"]);
        // n0 and n4 died long ago. n4 still has an assignment.
        w.beat(&["n0", "n1", "n2", "n3", "n4"]);
        let ctl = ControlLog::new(Arc::clone(&w.bucket), "r").unwrap();
        let first = Control {
            generation: 1,
            controller: "n1".into(),
            assignments: [(test_id("vb"), "n4".to_string())].into(),
            ..Control::default()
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
        // One node is free for four volumes, since n1 has vb. Only va has to be
        // looked at.
        let lists = w.lists();
        let c = n1.round(&ns);
        assert_eq!(assigned(&c), [("va", "n2"), ("vb", "n1")]);
        assert_eq!(w.lists() - lists, 2, "sessions and va");
        // No node is free.
        let lists = w.lists();
        assert_eq!(n1.round(&ns), c);
        assert_eq!(w.lists() - lists, 1, "sessions");

        // vc cannot be read: it waits, and the new node gets vd. That one is
        // in two sessions, so its manifest decides.
        let manifest = VolumeKeys::new("r", test_id("vc")).unwrap().manifest(2);
        w.bucket.put(&manifest, b"junk".to_vec()).unwrap();
        w.write("n1", false, &["vb", "vd"]);
        w.write("n2", false, &["vd"]);
        w.beat(&["n3"]);
        let lists = w.lists();
        let c = n1.round(&ns);
        let want = [("va", "n2"), ("vb", "n1"), ("vd", "n3")];
        assert_eq!(assigned(&c), want);
        assert_eq!(w.lists() - lists, 3, "sessions, vc and vd");
        assert_eq!(n1.notes.len(), 1, "{:?}", n1.notes);
        let text = format!("volume {} at /vc: not placed: ", test_id("vc"));
        assert!(n1.notes[0].starts_with(&text), "{:?}", n1.notes);
        // It is not tried again in the next round, though a node is free.
        w.beat(&["n4"]);
        let lists = w.lists();
        assert_eq!(n1.round(&ns), c);
        assert_eq!(w.lists() - lists, 1, "sessions");
    }

    /// Write a decision that follows the newest one.
    fn decide(w: &World, change: impl FnOnce(&mut Control)) {
        let ctl = ControlLog::new(Arc::clone(&w.bucket), "r").unwrap();
        let mut next = ctl.head().unwrap().unwrap();
        next.generation += 1;
        change(&mut next);
        assert!(ctl.append(&next).unwrap());
    }

    fn assign_to(c: &mut Control, pairs: &[(&str, &str)]) {
        let pairs = pairs.iter().map(|(v, n)| (test_id(v), n.to_string()));
        c.assignments = pairs.collect();
    }

    /// A decision that names another node was made before its owner was seen.
    #[test]
    fn a_live_owner_keeps_its_volume() {
        let w = World::new();
        let ns = Arc::new(NsTable::new(w.volumes(&["va", "vb"])).unwrap());
        w.beat(&["n1", "n2"]);
        let mut n2 = w.side("n2");
        n2.round_with(&ns);
        decide(&w, |c| assign_to(c, &[("va", "n2"), ("vb", "n1")]));
        let c = n2.round_with(&ns);
        assert_eq!(n2.round_with(&ns), c);
        let passes = n2.c.passes;
        assert_eq!(n2.round_with(&ns), c);
        assert_eq!(n2.c.passes, passes, "settled");
        // n1 has taken va. What it was given instead goes to the other node.
        w.write("n1", false, &["va"]);
        let c = n2.round_with(&ns);
        assert_eq!(assigned(&c), [("va", "n1"), ("vb", "n2")]);
        assert_eq!(n2.round_with(&ns), c);

        // Two sessions list it: one of them is old.
        w.write("n2", false, &["va"]);
        decide(&w, |c| assign_to(c, &[("va", "n2"), ("vb", "n1")]));
        let c = n2.round_with(&ns);
        assert_eq!(assigned(&c), [("va", "n2"), ("vb", "n1")]);
        // A volume without a junction is not placed.
        w.write("n2", false, &["vx"]);
        w.beat(&["n1"]);
        assert_eq!(n2.round_with(&ns), c);
        // An operator moves it away from n1.
        w.write("n1", false, &["va"]);
        w.beat(&["n2"]);
        assert_eq!(assigned(&n2.round_with(&ns))[0], ("va", "n1"));
        n2.ctl.reassign(test_id("va"), "n2").unwrap();
        assert_eq!(assigned(&n2.round_with(&ns))[0], ("va", "n2"));
    }

    #[test]
    fn the_mark_of_a_move_ends_when_it_has_arrived() {
        let w = World::new();
        let ns = w.volumes(&["va", "vb"]);
        let table = Arc::new(NsTable::new(ns.clone()).unwrap());
        w.write("n1", false, &["va"]);
        w.write("n2", false, &["vb"]);
        let mut n1 = w.side("n1");
        let c = n1.round_with(&table);
        assert_eq!(assigned(&c), [("va", "n1"), ("vb", "n2")]);
        assert!(c.moving.is_empty());

        // n2 has to give vb up for it, which goes to n1.
        let both: BTreeSet<VolumeId> = [test_id("va"), test_id("vb")].into();
        let c = n1.ctl.reassign(test_id("va"), "n2").unwrap();
        assert_eq!((assigned(&c), &c.moving), (vec![("va", "n2")], &both));
        let c = n1.round_with(&table);
        assert_eq!(assigned(&c), [("va", "n2"), ("vb", "n1")]);
        assert_eq!(c.moving, both);
        assert_eq!(n1.round_with(&table), c);
        // Both are on their way, and nobody lists them.
        w.beat(&["n1", "n2"]);
        assert_eq!(n1.round_with(&table), c);
        // The next controller knows it too.
        w.write("n1", true, &[]);
        let mut n2 = w.side("n2");
        let c = n2.round_with(&table);
        assert_eq!(c.controller, "n2");
        assert_eq!((assigned(&c), &c.moving), (vec![("va", "n2")], &both));
        w.restart("n1");
        w.beat(&["n1"]);
        let c = n2.round_with(&table);
        assert_eq!(assigned(&c), [("va", "n2"), ("vb", "n1")]);
        assert_eq!(c.moving, both);
        // The old list of n1 counts no more than that of n2.
        w.write("n1", false, &["va"]);
        w.write("n2", false, &["va"]);
        assert_eq!(n2.round_with(&table), c);
        w.beat(&["n1"]);
        let c = n2.round_with(&table);
        assert_eq!(c.moving, [test_id("vb")].into());
        // vb loses its junction.
        let mut less = ns;
        less.generation += 1;
        less.junctions.retain(|j| j.uuid != test_id("vb"));
        let table = Arc::new(NsTable::new(less).unwrap());
        let c = n2.round_with(&table);
        assert!(c.moving.is_empty());
        assert_eq!(assigned(&c), [("va", "n2")]);
        assert_eq!(n2.round_with(&table), c, "nothing more to decide");
    }

    #[test]
    fn an_unreadable_manifest_is_tried_again_after_a_minute() {
        let wait = |interval| {
            retry_after(&LivenessPolicy {
                interval,
                ..LivenessPolicy::default()
            })
        };
        let secs = Duration::from_secs;
        assert_eq!(retry_after(&LivenessPolicy::default()), secs(60));
        assert_eq!(wait(Duration::from_millis(100)), secs(3));
        assert_eq!(wait(secs(3600)), secs(60));
        assert_eq!(wait(Duration::MAX), secs(60));
    }

    #[test]
    fn a_round_gives_up_after_many_failures() {
        let w = World::new();
        let ns = namespace(
            (0..100u8)
                .map(|i| junction(&format!("j{i:02}"), &format!("missing{i:02}")))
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
                junction(&name, &name)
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
        n1.ctl.reassign(test_id("v000009"), "n2").unwrap();
        w.write("n1", false, &["v000002"]);
        let c = n1.round_with(&reader.table().unwrap());
        assert_eq!(assigned(&c), [("v000002", "n1"), ("v000009", "n2")]);
    }

    /// A volume that could not be placed is looked at again.
    #[test]
    fn a_volume_that_waits_for_a_node_is_not_forgotten() {
        let w = World::new();
        w.beat(&["n1"]);
        let table = NsTable::new(namespace(vec![junction("a", "va")])).unwrap();
        let table = Arc::new(table);
        let mut n1 = w.side("n1");
        for _ in 0..3 {
            assert!(n1.round_with(&table).assignments.is_empty());
        }
        crate::create_volume(Arc::clone(&w.bucket), "r", test_id("va"), "mkfs", 4096).unwrap();
        // The time after which it is tried again.
        n1.c.skip.clear();
        assert_eq!(assigned(&n1.round_with(&table)), [("va", "n1")]);
    }

    #[test]
    fn new_volumes_go_to_the_node_with_the_fewest() {
        let names = ["v0", "v1", "v2", "v3", "v4", "v5", "v6", "v7"];
        let ns = namespace(names.iter().map(|v| junction(v, v)).collect());
        let live = ["n1", "n2", "n3"].map(String::from);
        let kept = [("v0", "n1"), ("v1", "n1"), ("v2", "n2"), ("v3", "gone")];
        let kept = kept.iter().map(|(v, n)| (test_id(v), n.to_string()));
        let kept: BTreeMap<_, _> = kept.collect();
        let mut asked = Vec::new();
        let placed = place(&ns, &kept, &live, 3, |js| {
            asked.push(js.len());
            let owner = |j: &&Junction| match j.name.as_str() {
                "v6" | "v7" => Look::Owner(Some("n1".into())),
                _ => Look::Owner(None),
            };
            js.iter().map(owner).collect()
        });
        let node = |v: &str| placed[&test_id(v)].as_str();
        // v6 goes to its owner, which is full then.
        assert_eq!(
            names.map(node),
            ["n1", "n1", "n2", "n3", "n2", "n3", "n1", "n2"]
        );
        assert_eq!(asked, [5], "there is room for six");
        // For no more volumes than there is room for.
        let (mut asked, one) = (0, &live[..1]);
        let none = BTreeMap::new();
        let placed = place(&ns, &none, one, 3, |js| {
            asked += js.len();
            vec![Look::Owner(None); js.len()]
        });
        assert_eq!((asked, placed.len()), (3, 3));
    }

    /// With more than one volume for each node.
    #[test]
    fn live_owners_keep_all_their_volumes() {
        let w = World::new();
        let names = ["va", "vb", "vc", "vd", "ve", "vf"];
        let table = Arc::new(NsTable::new(w.volumes(&names)).unwrap());
        w.write("n1", false, &["va", "vb", "vc"]);
        w.write("n2", false, &["vd"]);
        let mut n1 = w.side("n1");
        n1.c.set_max_volumes(3);
        n1.round_with(&table);
        // All of them were given away before their owners were seen.
        let wrong = [
            ("va", "n2"),
            ("vb", "n2"),
            ("vc", "n2"),
            ("vd", "n1"),
            ("ve", "n1"),
        ];
        decide(&w, |c| assign_to(c, &wrong));
        let c = n1.round_with(&table);
        let want = [
            ("va", "n1"),
            ("vb", "n1"),
            ("vc", "n1"),
            ("vd", "n2"),
            ("ve", "n2"),
            ("vf", "n2"),
        ];
        assert_eq!(assigned(&c), want);
        assert_eq!(n1.round_with(&table), c);
        let (passes, lists) = (n1.c.passes, w.lists());
        assert_eq!(n1.round_with(&table), c);
        assert_eq!((n1.c.passes, w.lists() - lists), (passes, 1), "settled");

        // n2 has more assignments than it may: it keeps what it holds.
        decide(&w, |c| {
            c.assignments.retain(|_, n| n == "n2");
            c.assignments
                .extend(["va", "vb", "vc"].map(|v| (test_id(v), "n2".into())));
            c.moving = [test_id("va")].into();
        });
        w.write("n1", false, &["va"]);
        w.write("n2", false, &["ve", "vf"]);
        let c = n1.round_with(&table);
        // Of the other four the one that moves to it goes first.
        let at_n2 = c.volumes_of("n2").map(|v| label(&v).to_string());
        assert_eq!(at_n2.collect::<Vec<_>>(), ["va", "ve", "vf"]);
        assert_eq!(c.volumes_of("n1").count(), 3);

        // And what it holds without an assignment goes before one that moves to it.
        decide(&w, |c| {
            assign_to(c, &[("va", "n2"), ("ve", "n2"), ("vf", "n2")]);
            c.moving = [test_id("va")].into();
        });
        w.write("n1", false, &["va"]);
        w.write("n2", false, &["vd", "ve", "vf"]);
        let c = n1.round_with(&table);
        let at_n2 = c.volumes_of("n2").map(|v| label(&v).to_string());
        assert_eq!(at_n2.collect::<Vec<_>>(), ["vd", "ve", "vf"]);
        assert_eq!(c.assignments[&test_id("va")], "n1");
    }

    #[test]
    fn a_move_to_a_full_node_is_refused() {
        let w = World::new();
        let ctl = ControlLog::new(Arc::clone(&w.bucket), "r").unwrap();
        let first = Control {
            generation: 1,
            controller: "n1".into(),
            ..Control::default()
        };
        assert!(ctl.append(&first).unwrap());
        decide(&w, |c| {
            assign_to(c, &[("va", "n1"), ("vb", "n2"), ("vc", "n2")])
        });
        let before = ctl.head().unwrap();
        let e = ctl.reassign_within(test_id("va"), "n2", 2).unwrap_err();
        let text = "node n2 has 2 volumes already, move one away first";
        assert_eq!(e.to_string(), text);
        assert_eq!(ctl.head().unwrap(), before);
        // One that it has already takes no more room.
        let c = ctl.reassign_within(test_id("vb"), "n2", 2).unwrap();
        assert_eq!(c.assignments, before.unwrap().assignments);
        let c = ctl.reassign_within(test_id("va"), "n2", 3).unwrap();
        assert!(c.volumes_of("n2").eq(three()), "nothing is freed");
        assert_eq!(c.moving, [test_id("va"), test_id("vb")].into());
    }

    /// Each round reads some of the manifests, until all volumes have a node.
    #[test]
    fn many_new_volumes_take_some_rounds() {
        let w = World::new();
        let names: Vec<String> = (0..3000).map(|i| format!("v{i:04}")).collect();
        for v in &names {
            crate::create_volume(Arc::clone(&w.bucket), "r", test_id(v), "mkfs", 4096).unwrap();
        }
        let ns = namespace(names.iter().map(|v| junction(v, v)).collect());
        let table = Arc::new(NsTable::new(ns).unwrap());
        w.beat(&["n1", "n2", "n3"]);
        let mut n1 = w.side("n1");
        n1.c.set_max_volumes(1000);
        n1.settle();
        for placed in [LOOKS, 2 * LOOKS, 3000] {
            let lists = w.lists();
            let c = n1.round_with(&table);
            assert_eq!(c.assignments.len(), placed);
            let reads = w.lists() - lists - 1;
            assert!(reads <= LOOKS as u64, "{reads} manifests");
        }
        let c = n1.round_with(&table);
        for n in ["n1", "n2", "n3"] {
            assert_eq!(c.volumes_of(n).count(), 1000);
        }
        let passes = n1.c.passes;
        assert_eq!(n1.round_with(&table), c);
        assert_eq!(n1.c.passes, passes, "settled");
    }

    /// The controller restarts with the same node ID: it is another session,
    /// and has to be watched anew.
    #[test]
    fn a_controller_that_restarted_is_not_gone() {
        let w = World::new();
        let ns = Namespace::default();
        w.beat(&["n1", "n2"]);
        w.side("n1").round(&ns);
        let mut n2 = w.side("n2");
        assert_eq!(n2.round(&ns).controller, "n1");
        w.write("n1", true, &[]);
        w.restart("n1");
        w.write("n1", false, &[]);
        for _ in 0..3 {
            assert_eq!(n2.round(&ns).controller, "n1");
        }
        w.write("n1", true, &[]);
        assert_eq!(n2.round(&ns).controller, "n2");
    }

    /// While a node starts again, its old session may still be live. The node
    /// counts once, as the session that beats.
    #[test]
    fn two_sessions_of_one_node_count_once() {
        let w = World::with_policy(quick());
        let ns = Namespace::default();
        w.beat(&["n1", "n2"]);
        let mut n1 = w.side("n1");
        n1.round(&ns);
        w.restart("n2");
        w.beat(&["n1", "n2"]);
        for _ in 0..3 {
            std::thread::sleep(Duration::from_millis(5));
            w.beat(&["n1", "n2"]);
            n1.round(&ns);
            assert_eq!(n1.table(), ["n1", "n2"]);
            assert_eq!(n1.members.get().unwrap().get("n2").unwrap().session, 8);
        }
    }

    /// What ended an hour ago is deleted, a few per round, and nothing else.
    #[test]
    fn old_sessions_are_deleted() {
        let w = World::new();
        let ns = Namespace::default();
        let old: Vec<String> = (0..20).map(|i| format!("old{i:02}")).collect();
        w.beat(&["n1", "n2"]);
        old.iter().for_each(|n| w.write(n, true, &[]));
        w.write("n3", true, &[]);
        let mut n1 = w.side("n1");
        n1.round(&ns);
        n1.round(&ns);
        let left = |w: &World| old.iter().filter(|n| w.state(n, 7).is_some()).count();
        assert_eq!(left(&w), 20);
        // An hour passes, but not for n3.
        for ((node, _), s) in n1.c.sessions.as_mut().unwrap() {
            s.changed = s.changed.checked_sub(KEEP_ENDED).unwrap();
            if node != "n3" {
                s.ended = s.ended.map(|t| t.checked_sub(KEEP_ENDED).unwrap());
            }
        }
        // One that cannot be deleted is tried again.
        w.faults.fail_nth(
            crate::BucketOp::Delete,
            "session/old",
            1,
            crate::Fault::Before,
        );
        n1.round(&ns);
        assert_eq!(left(&w), 20 - WIDTH + 1);
        n1.round(&ns);
        n1.round(&ns);
        assert_eq!(left(&w), 0);
        assert_eq!(n1.notes.len(), 1, "{:?}", n1.notes);
        assert_eq!(n1.table(), ["n1", "n2"]);
        assert!(["n1", "n2", "n3"].iter().all(|n| w.state(n, 7).is_some()));
    }

    /// The last session of a node that used a log and did not end cleanly is kept
    /// for 30 days. That costs one request for each, and does not hold up others.
    #[test]
    fn what_a_crashed_node_needs_is_kept() {
        let w = World::new();
        let ns = Namespace::default();
        let keys = ClusterKeys::new("r").unwrap();
        let write = |node: &str, session, claimed, clean| {
            let object = SessionObject {
                run: Some(1),
                synced: Some(crate::local_log::LastBeat {
                    log: [1; 16],
                    synced: crate::local_log::Place { segno: 1, pos: 0 },
                    crc: 0,
                }),
                ..SessionObject::new(node, session, 1, SessionState::Stopped)
            };
            let object = match clean {
                true => object,
                false => SessionObject {
                    state: SessionState::Broken,
                    ..object
                },
            };
            let claim = Claim {
                node: node.into(),
                session: claimed,
            };
            let put = |key: io::Result<String>, data| w.bucket.put(&key.unwrap(), data).unwrap();
            put(keys.session(node, session), object.encode());
            put(keys.node(node), claim.encode());
        };
        let names =
            |what: &str, n| -> Vec<String> { (0..n).map(|i| format!("{what}{i:02}")).collect() };
        let (kept, clean, left) = (names("kept", 40), names("clean", 10), names("left", 10));
        kept.iter().for_each(|n| write(n, 7, 7, false));
        clean.iter().for_each(|n| write(n, 7, 7, true));
        left.iter().for_each(|n| write(n, 7, 8, false));
        let there = |names: &[String]| names.iter().filter(|n| w.state(n, 7).is_some()).count();

        w.beat(&["n1"]);
        let mut n1 = w.side("n1");
        n1.settle();
        let pass = |n1: &mut Side, time: Duration| {
            for s in n1.c.sessions.as_mut().unwrap().values_mut() {
                s.ended = s.ended.map(|t| t.checked_sub(time).unwrap());
            }
        };
        pass(&mut n1, KEEP_ENDED);
        // An error is not an answer.
        w.faults
            .fail_nth(crate::BucketOp::Get, "nodes/kept", 1, crate::Fault::Before);
        let before = w.faults.calls(crate::BucketOp::Get);
        for _ in 0..8 {
            n1.round(&ns);
        }
        let asked = w.faults.calls(crate::BucketOp::Get) - before;
        for _ in 0..100 {
            n1.round(&ns);
        }
        let more = w.faults.calls(crate::BucketOp::Get) - before - asked;
        assert_eq!((there(&clean), there(&left), there(&kept)), (0, 0, 40));
        // A round at rest reads two objects. Each claim is read once, and the one
        // that failed twice.
        assert_eq!((asked, more), (51 + 16, 200));
        assert_eq!(there(&kept), 40);

        // One comes back: the next session takes the object over, and goes on.
        write("kept00", 7, 7, true);
        n1.round(&ns);
        pass(&mut n1, KEEP_ENDED);
        for _ in 0..3 {
            n1.round(&ns);
        }
        assert_eq!(there(&kept), 39);
        pass(&mut n1, KEEP_LOG);
        for _ in 0..4 {
            n1.round(&ns);
        }
        assert_eq!(there(&kept), 0);
        assert_eq!(n1.notes.len(), 1, "{:?}", n1.notes);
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
        let scanned: Vec<&Side> = sides.iter().filter(|s| s.c.sessions.is_some()).collect();
        assert_eq!(scanned.len(), 1);
        let ctl = &scanned[0].ctl;
        assert_eq!(ctl.head().unwrap().unwrap().controller, scanned[0].c.me);
        // boss's claim and decision, one claim, one decision.
        let ctl = CasLog::new(Arc::clone(&w.bucket), "r/cluster/ctl");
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
                                js.push(junction(&name, &format!("v{w}-{i}")));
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
