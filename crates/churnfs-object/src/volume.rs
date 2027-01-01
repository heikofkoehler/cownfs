//! Object volumes: an `Fs` whose blocks live in write-once segments and
//! whose commits are manifests (plan step 1d).
//!
//! - [`create_volume`] formats a new volume and commits generation 1.
//! - [`open_volume`] takes the volume over: it creates the next
//!   manifest naming this node with a new epoch (a restart of the
//!   current owner is the same operation), then opens the trees.
//! - [`open_volume_read_only`] opens a committed generation without
//!   taking ownership (fsck, backup, readers).
//!
//! A node that loses a generation to another owner gets
//! [`FsError::Fenced`] from its next commit, and every later mutation
//! fails the same way.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

use churnfs_core::engine::{Fs, FsError};
use churnfs_core::space::{ranges_of, BumpSpace};
use churnfs_core::store::StoreError;
use churnfs_core::volume::{
    tree, RootState, SinkError, VolumeCommit, VolumeMeta, VolumeSink, VolumeState,
};

use crate::bucket::{CreateError, ETag};
use crate::caslog::EntryTag;
use crate::gc::{self, Candidate, GcPolicy, Step};
use crate::keys::VolumeKeys;
use crate::liveness::Confirmed;
use crate::manifest::{CommitError, Manifest, ManifestLog, OldEpoch, Roots, TreeRoot};
use crate::segment::{segment_bytes, NewPage, PackPlan, SegmentDevice, TableView};
use crate::segtable::{
    self, Change, Entry, Live, Location, Object, ObjectName, PackEntry, Page, TableError,
    TableRoot, LIST_HARD, LIST_SOFT, MERGE_BYTES, RETIRED_PER_PAGE,
};
use crate::Bucket;

/// Highest block number + 1 a segment device accepts. Block numbers
/// are never reused, so this only has to keep byte offsets in range.
pub const VOLUME_BLOCK_LIMIT: u64 = 1 << 50;

const NS_PER_SEC: u64 = 1_000_000_000;

fn io_err(e: io::Error) -> FsError {
    FsError::Store(StoreError::Io(e))
}

fn commit_err(e: CommitError) -> FsError {
    match e {
        CommitError::Fenced => FsError::Fenced,
        CommitError::Io(e) => io_err(e),
    }
}

fn to_root(r: &TreeRoot) -> RootState {
    RootState {
        block: r.block,
        gen: r.gen,
        len: r.len,
        live_nodes: r.live_nodes,
    }
}

fn from_root(r: &RootState) -> TreeRoot {
    TreeRoot {
        block: r.block,
        gen: r.gen,
        len: r.len,
        live_nodes: r.live_nodes,
    }
}

/// The engine's view of a manifest.
pub fn state_from_manifest(m: &Manifest) -> io::Result<VolumeState> {
    let mut roots = vec![
        (tree::INODES, to_root(&m.roots.inodes)),
        (tree::DIRS, to_root(&m.roots.dirs)),
        (tree::EXTENTS, to_root(&m.roots.extents)),
        (tree::SNAPS, to_root(&m.roots.snaps)),
    ];
    roots.extend(m.roots.more.iter().map(|(id, r)| (*id, to_root(r))));
    Ok(VolumeState {
        meta: VolumeMeta {
            generation: m.generation,
            uuid: m.uuid,
            roots,
            next_inode: m.next_inode,
            next_snap: m.next_snap,
            deferred_free: m.deferred_free.clone(),
            ts_high_water_secs: m.ts_high_water_ns.div_ceil(NS_PER_SEC),
            change_counter: m.change_counter,
            quota_usage: m.quota_usage.clone(),
        },
        space: BumpSpace::restore(
            m.segment_blocks as u64,
            m.logical_size_blocks,
            m.next_block,
            m.blocks_in_use,
        )?,
    })
}

fn roots_of(meta: &VolumeMeta) -> io::Result<Roots> {
    let root = |id| {
        let r = meta.root(id).map(from_root);
        r.ok_or_else(|| contradiction(format!("no root of tree {id}")))
    };
    let more = meta.roots.iter().filter(|r| r.0 > tree::SNAPS);
    Ok(Roots {
        inodes: root(tree::INODES)?,
        dirs: root(tree::DIRS)?,
        extents: root(tree::EXTENTS)?,
        snaps: root(tree::SNAPS)?,
        more: more.map(|(id, r)| (*id, from_root(r))).collect(),
    })
}

/// A commit that does not fit the manifest before it: a bug. It must not
/// reach the log, where it would lose blocks or free live ones.
fn contradiction(what: String) -> io::Error {
    let what = format!("the commit contradicts the last manifest: {what}");
    io::Error::new(io::ErrorKind::InvalidData, what)
}

/// Bring the segment table of `m`, still the last manifest, up to `c`, of
/// which the device put some segments into `packs`. No page is read: blocks
/// that are freed but not live are found here only if the list of changes has
/// their segment, else when it is merged.
fn change_live(m: &mut Manifest, c: &VolumeCommit, packs: &[PackPlan]) -> io::Result<()> {
    let bad = |what| Err(contradiction(what));
    let sb = m.segment_blocks as u64;
    let end = c.totals.next_block;
    let table = Arc::make_mut(&mut m.table);
    let refused = |e: TableError| contradiction(e.to_string());
    let epoch = m.epoch as u32;
    let mut places = HashMap::new();
    for p in packs {
        // A search for what a lost owner left behind goes by the name.
        if (p.name.epoch, p.name.gen) != (epoch, c.meta.generation) {
            return bad(format!("{:?} is for another commit", p.name));
        }
        let (no, name, len) = (table.next_pack(), p.name, p.bytes());
        table
            .record(Change::Pack { no, name, len })
            .map_err(refused)?;
        for part in &p.parts {
            if places.insert(part.segno, p.place(no, part)).is_some() {
                return bad(format!("segment {} is in two packs", part.segno));
            }
        }
    }
    let mut next = m.next_block.div_ceil(sb);
    for a in &c.delta.added {
        // No block of it can have been there, or the count would grow.
        let from = a.segno.saturating_mul(sb);
        if a.segno < next {
            return bad(format!("segment {} is not new", a.segno));
        }
        next = a.segno + 1;
        if a.held == 0 || a.held as u64 > sb || from.saturating_add(a.held as u64) > end {
            return bad(format!("segment {} with {} blocks", a.segno, a.held));
        }
        let at = places.remove(&a.segno).unwrap_or(Location::Own { epoch });
        // Blocks at its end may have been freed before they were written.
        if matches!(at, Location::Pack { len, .. } if len as u64 > segment_bytes(a.held as u64)) {
            return bad(format!("segment {} is larger in its pack", a.segno));
        }
        let held = a.held as u16;
        let entry = Entry {
            held,
            live: Live::first(held),
            at,
            dead: None,
        };
        let segno = a.segno;
        table
            .record(Change::Add { segno, entry })
            .map_err(refused)?;
    }
    if let Some(segno) = places.keys().next() {
        return bad(format!("segment {segno} is in a pack, but not added"));
    }
    let mut last = 0;
    for r in &c.delta.freed {
        if r.start < last || r.start >= r.end || r.end > end {
            return bad(format!("freed blocks {r:?} out of order"));
        }
        last = r.end;
        let (block, len) = (r.start, r.end - r.start);
        table.record(Change::Free { block, len }).map_err(refused)?;
    }
    let live = table.live_blocks();
    if table.first_own() == 0 && live != c.totals.in_use {
        return bad(format!("{live} live blocks, {} in use", c.totals.in_use));
    }
    Ok(())
}

/// The manifest committing `c` on top of `base` (the previous
/// manifest, or the genesis template): identity and ownership come from
/// `base`, everything the engine owns from `c`. The segment table is that of
/// `base` with the change in `c`, so it fails if `c` is not the commit right
/// after `base`. `packs` says which new segments share an object.
pub fn manifest_from_state(
    base: &Manifest,
    c: &VolumeCommit,
    packs: &[PackPlan],
) -> io::Result<Manifest> {
    // The template has the generation of the manifest that it becomes.
    let template = base.generation == 1 && base.next_block == 0;
    let follows = base.generation + u64::from(!template);
    let meta = &c.meta;
    if meta.generation != follows {
        let (g, b) = (meta.generation, base.generation);
        return Err(contradiction(format!("generation {g} after {b}")));
    }
    let mut m = base.clone();
    change_live(&mut m, c, packs)?;
    m.roots = roots_of(meta)?;
    m.generation = meta.generation;
    m.successor = None;
    m.next_inode = meta.next_inode;
    m.next_snap = meta.next_snap;
    m.next_block = c.totals.next_block;
    m.deferred_free = meta.deferred_free.clone();
    m.ts_high_water_ns = base
        .ts_high_water_ns
        .max(meta.ts_high_water_secs.saturating_mul(NS_PER_SEC));
    m.change_counter = base.change_counter.max(meta.change_counter);
    m.logical_size_blocks = c.totals.logical_size;
    m.blocks_in_use = c.totals.in_use;
    m.quota_usage = meta.quota_usage.clone();
    Ok(m)
}

/// A moment on both clocks: the monotonic one can stand still while the
/// machine sleeps, the other can be set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Stamp {
    at: Instant,
    wall: SystemTime,
}

impl Stamp {
    pub(crate) fn now() -> Self {
        Self {
            at: Instant::now(),
            wall: SystemTime::now(),
        }
    }

    /// Is it certain that less than `d` has passed since then? The clock
    /// that says more counts. A wall clock that was set back, by more than
    /// the small steps of time synchronization, makes it uncertain.
    pub(crate) fn is_within(&self, d: Duration) -> bool {
        self.is_within_at(&Self::now(), d)
    }

    pub(crate) fn is_within_at(&self, now: &Stamp, d: Duration) -> bool {
        let mono = now.at.saturating_duration_since(self.at);
        match now.wall.duration_since(self.wall) {
            Ok(wall) => mono.max(wall) < d,
            Err(e) => e.duration() <= Duration::from_secs(1) && mono < d,
        }
    }

    pub(crate) fn is_before(&self, other: &Stamp) -> bool {
        self.at < other.at
    }

    #[cfg(test)]
    pub(crate) fn plus(&self, d: Duration) -> Self {
        Self {
            at: self.at + d,
            wall: self.wall + d,
        }
    }

    #[cfg(test)]
    pub(crate) fn instant(&self) -> Instant {
        self.at
    }

    /// The time since then, by the clock that says more.
    fn age(&self) -> Duration {
        self.at
            .elapsed()
            .max(self.wall.elapsed().unwrap_or_default())
    }
}

/// The newest manifest this node knows to be in the log.
struct Head {
    manifest: Manifest,
    /// Its ETag, once known.
    etag: Mutex<Option<ETag>>,
}

impl Head {
    fn new(manifest: Manifest, etag: Option<ETag>) -> Arc<Self> {
        Arc::new(Self {
            manifest,
            etag: Mutex::new(etag),
        })
    }
}

/// Is entry `gen` there, given what [`ManifestLog::tag`] said about it? Its
/// content is not read, unless the log has no ETags.
fn exists(log: &ManifestLog, gen: u64, found: &EntryTag) -> io::Result<bool> {
    match found {
        EntryTag::Missing => Ok(false),
        EntryTag::Is(_) => Ok(true),
        EntryTag::Unknown => Ok(log.get(gen)?.is_some()),
    }
}

/// How often a check of the log head starts over because a commit of our
/// own went through meanwhile.
const CHECK_TRIES: usize = 8;

/// The [`VolumeSink`] of one owned volume.
pub struct ObjectVolume {
    log: ManifestLog,
    dev: Arc<SegmentDevice>,
    bucket: Arc<dyn Bucket>,
    keys: VolumeKeys,
    root: String,
    vol: String,
    /// The last manifest this node committed, or (before generation 1
    /// exists) the genesis template. Locked only to read or set it, never
    /// during I/O.
    last: Mutex<Arc<Head>>,
    created: Mutex<bool>,
    /// The commit whose outcome is unknown. Locked only to read or set
    /// it, never during I/O.
    ///
    /// A commit sets `pending`, sends the manifest, sets `last` and then
    /// clears `pending`. [`Self::check_head`] relies on this order.
    pending: Mutex<Option<Arc<Pending>>>,
    /// Held by a commit from start to end, and by nothing else.
    committing: Mutex<()>,
    /// Start of the last look at the log that found nobody after us. At
    /// first, the time before the takeover.
    checked: Mutex<Stamp>,
    gc: Arc<GcState>,
    own: Ownership,
}

/// A commit whose manifest create was tried and not confirmed: the
/// manifest may be in the log. A retry must send exactly this one, or
/// the owner would take its own manifest for another owner's.
struct Pending {
    /// Before it was first sent.
    since: Stamp,
    commit: VolumeCommit,
    manifest: Manifest,
    /// Its ETag, once it was found in the log.
    etag: Mutex<Option<ETag>>,
    /// The new pages of its segment table, to be stored before it.
    pages: Vec<NewPage>,
    used: Used,
}

/// What a planned commit took from the queues in [`GcState`]. It leaves
/// them once the commit is in the log.
#[derive(Default)]
struct Used {
    to_retire: HashSet<Object>,
    compactions: HashSet<ObjectName>,
    dead: Vec<u64>,
    dead_packs: Vec<u64>,
    merged: bool,
}

/// What this node knows about holding the volume (plan step 3a).
#[derive(Default)]
struct Ownership {
    /// Another owner committed after us, or our session is over: never serve
    /// again.
    fenced: AtomicBool,
    /// The lease of the process, which says until when it may serve (None: no
    /// liveness, always).
    lease: Mutex<Option<Arc<Confirmed>>>,
    /// A planned move in progress: the next commit names this successor.
    handoff: Mutex<Option<String>>,
    /// The handoff manifest committed: no more commits, never serve.
    handed_off: AtomicBool,
}

/// Is it time to report trouble again that was last reported at `noted`?
/// Then it counts as reported now.
pub(crate) fn once_a_minute(noted: &mut Option<Instant>) -> bool {
    let due = noted.is_none_or(|t| t.elapsed() >= Duration::from_secs(60));
    if due {
        *noted = Some(Instant::now());
    }
    due
}

/// A compacted copy of a segment, uploaded, not yet committed.
#[derive(Debug, Clone)]
struct Compaction {
    segno: u64,
    /// Where the table has the segment now (a commit replaces it by the
    /// copy).
    old: Location,
    name: ObjectName,
    /// The blocks that the copy holds.
    holds: Live,
}

impl Compaction {
    fn object(&self) -> Object {
        let (segno, name) = (self.segno, self.name);
        Object::Copy { segno, name }
    }
}

/// How far the search for the uploads of an earlier epoch has come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Search {
    /// Done once, after the GC delay: the next commit notes it.
    Once,
    /// Done after the settling time too: the next commit drops the epoch
    /// from the list.
    Settled,
}

/// What the collector found in the table of the last commit, old enough and
/// not deleted yet. The pins were not looked at.
#[derive(Default)]
struct Garbage {
    dead: Vec<(u64, Entry)>,
    packs: Vec<(u64, PackEntry)>,
    /// With their numbers, in order.
    retired: Vec<(u64, segtable::Retired)>,
    /// There was no room for more of one of them.
    full: bool,
    /// See [`GcState::waiting`].
    waiting: Option<u64>,
}

/// GC bookkeeping shared with the background delete threads.
struct GcState {
    /// When this node took the volume over.
    opened: Instant,
    policy: Mutex<GcPolicy>,
    /// Dead segments whose objects are deleted. The next commits take them
    /// out of the table.
    dead_done: Mutex<BTreeSet<u64>>,
    /// The same for dead packs.
    packs_done: Mutex<BTreeSet<u64>>,
    /// The store takes no batch deletes, see [`gc::delete_all`].
    single_deletes: AtomicBool,
    /// The objects of the retired list before this record are deleted.
    retired_done_to: AtomicU64,
    /// Where the collector goes on to look for dead segments and packs.
    dead_from: Mutex<u64>,
    packs_from: Mutex<u64>,
    /// The oldest generation in which something died that the collector may
    /// not delete before more generations exist.
    waiting: Mutex<Option<u64>>,
    /// Held by a running collector.
    collecting: Mutex<()>,
    /// There was a commit since it last looked.
    collect_again: AtomicBool,
    workers: Mutex<Vec<JoinHandle<()>>>,
    /// The searches that this owner has done, by epoch.
    searches: Mutex<HashMap<u64, Search>>,
    /// Start of the last housekeeping pass.
    last_pass: Mutex<Option<Instant>>,
    /// Manifests below this generation are trimmed.
    trimmed: Mutex<u64>,
    /// Generations known to this owner and when it first knew them
    /// (for manifest trimming), ascending.
    known: Mutex<Vec<(u64, Instant)>>,
    /// Before the last committed manifest was first sent.
    last_commit: Mutex<Stamp>,
    /// The lowest live reader pin as last read (None: no pins).
    min_pin: Mutex<Option<u64>>,
    /// The generation a running compaction walks: GC keeps what it
    /// needs, like a reader pin.
    self_pin: Mutex<Option<u64>>,
    /// Compacted copies uploaded and waiting for the next commit.
    compactions: Mutex<Vec<Compaction>>,
    /// Objects that may exist and that no commit names or will name:
    /// copies of this epoch that were given up, and unknown copies of
    /// earlier ones. The next commit retires them. A copy is never both here
    /// and in `compactions`.
    to_retire: Mutex<Vec<Object>>,
    /// Copies named so far, for a new name each time.
    copies: AtomicU32,
    /// Table pages named so far, likewise.
    pages: AtomicU32,
    /// When a committed merge of the segment table was planned.
    last_merge: Mutex<Instant>,
    /// Where the next compaction starts to look.
    sparse_from: Mutex<u64>,
    /// The last generation that had nothing to compact.
    nothing_to_compact: Mutex<Option<u64>>,
    /// Held by a running compaction: the GC thread and post-commit
    /// housekeeping must not compact at once (they would share
    /// `self_pin` and queue the same copy twice).
    compacting: Mutex<()>,
    /// For the metrics, like all below. Commits in the log, and attempts
    /// that failed at the manifest.
    commits: AtomicU64,
    commit_errors: AtomicU64,
    /// Housekeeping passes.
    runs: AtomicU64,
    /// Failures of each [`Step`], and when one was last reported.
    errors: [AtomicU64; gc::STEPS.len()],
    noted: Mutex<[Option<Instant>; gc::STEPS.len()]>,
}

impl GcState {
    fn new(head: u64, since: Stamp) -> Self {
        let now = Instant::now();
        Self {
            opened: now,
            policy: Mutex::new(GcPolicy::default()),
            dead_done: Mutex::default(),
            packs_done: Mutex::default(),
            single_deletes: AtomicBool::new(false),
            retired_done_to: AtomicU64::new(0),
            dead_from: Mutex::new(0),
            packs_from: Mutex::new(0),
            waiting: Mutex::new(None),
            collecting: Mutex::new(()),
            collect_again: AtomicBool::new(false),
            workers: Mutex::new(Vec::new()),
            searches: Mutex::new(HashMap::new()),
            last_pass: Mutex::new(None),
            trimmed: Mutex::new(0),
            // Older generations count as first seen now: their age
            // starts when this owner arrives.
            known: Mutex::new(if head > 0 { vec![(head, now)] } else { vec![] }),
            last_commit: Mutex::new(since),
            min_pin: Mutex::new(None),
            self_pin: Mutex::new(None),
            compactions: Mutex::new(Vec::new()),
            to_retire: Mutex::new(Vec::new()),
            copies: AtomicU32::new(0),
            pages: AtomicU32::new(0),
            last_merge: Mutex::new(now),
            sparse_from: Mutex::new(0),
            nothing_to_compact: Mutex::new(None),
            compacting: Mutex::new(()),
            commits: AtomicU64::new(0),
            commit_errors: AtomicU64::new(0),
            runs: AtomicU64::new(0),
            errors: Default::default(),
            noted: Mutex::default(),
        }
    }

    /// Count a failed step of volume `vol`, and say so once in a while.
    fn failed(&self, vol: &str, step: Step, e: &dyn std::fmt::Display) {
        let i = step as usize;
        self.errors[i].fetch_add(1, Ordering::Relaxed);
        if once_a_minute(&mut self.noted.lock().unwrap()[i]) {
            eprintln!(
                "volume {vol}: housekeeping, {}: {e}; trying again in the next pass",
                gc::STEPS[i]
            );
        }
    }

    /// How long this owner has known that generation `gen` is committed. If
    /// it was forgotten, how long it has known a later one.
    fn known_for(&self, gen: u64) -> Duration {
        let known = self.known.lock().unwrap();
        let i = known.partition_point(|(g, _)| *g < gen);
        known.get(i).map_or(Duration::ZERO, |(_, t)| t.elapsed())
    }

    fn merge_is_due(&self, policy: &GcPolicy) -> bool {
        self.last_merge.lock().unwrap().elapsed() >= policy.merge_after
    }

    fn spawn(&self, f: impl FnOnce() + Send + 'static) {
        let mut w = self.workers.lock().unwrap();
        w.retain(|h| !h.is_finished());
        w.push(std::thread::spawn(f));
    }
}

/// The next [`gc::DELETE_ROUND`] dead segments or packs. `next(from, limit)`
/// finds them, and `cursor` says where the last round ended: those at the
/// front may have to stay for long.
fn next_round<T>(
    cursor: &Mutex<u64>,
    next: impl Fn(u64, usize) -> Result<Vec<(u64, T)>, TableError>,
) -> Result<Vec<(u64, T)>, TableError> {
    let from = *cursor.lock().unwrap();
    let mut dead = next(from, gc::DELETE_ROUND)?;
    let go_on = match dead.last() {
        Some(last) if dead.len() == gc::DELETE_ROUND => last.0 + 1,
        _ => 0,
    };
    if go_on == 0 && from > 0 {
        let more = next(0, gc::DELETE_ROUND - dead.len())?;
        dead.extend(more.into_iter().take_while(|d| d.0 < from));
    }
    *cursor.lock().unwrap() = go_on;
    Ok(dead)
}

/// Keeps GC off what a compaction reads, and the commits' `copy_from` at or
/// below its generation, until dropped.
struct SelfPin<'a>(&'a GcState);

impl<'a> SelfPin<'a> {
    fn new(gc: &'a GcState, gen: u64) -> Self {
        *gc.self_pin.lock().unwrap() = Some(gen);
        Self(gc)
    }
}

impl Drop for SelfPin<'_> {
    fn drop(&mut self) {
        *self.0.self_pin.lock().unwrap() = None;
    }
}

impl ObjectVolume {
    #[allow(clippy::too_many_arguments)]
    fn new(
        log: ManifestLog,
        dev: Arc<SegmentDevice>,
        bucket: Arc<dyn Bucket>,
        root: &str,
        vol: &str,
        last: Arc<Head>,
        created: bool,
        since: Stamp,
    ) -> Result<Arc<Self>, FsError> {
        let head = if created { last.manifest.generation } else { 0 };
        Ok(Arc::new(Self {
            log,
            dev,
            bucket,
            keys: keys_for(root, vol)?,
            root: root.to_string(),
            vol: vol.to_string(),
            last: Mutex::new(last),
            created: Mutex::new(created),
            pending: Mutex::new(None),
            committing: Mutex::new(()),
            checked: Mutex::new(since),
            gc: Arc::new(GcState::new(head, since)),
            own: Ownership::default(),
        }))
    }

    /// The volume's id (its directory under the root).
    pub fn vol_id(&self) -> &str {
        &self.vol
    }

    /// True once this node learned that another owner took the volume
    /// over (a commit found a newer generation), or that its session is over.
    pub fn is_fenced(&self) -> bool {
        self.own.fenced.load(Ordering::SeqCst)
    }

    pub(crate) fn mark_fenced(&self) {
        self.own.fenced.store(true, Ordering::SeqCst);
    }

    /// Bound stale reads (design "Ownership and fencing"): serve only as long
    /// as `lease` holds. Without one (the default) serve until fenced.
    pub(crate) fn set_lease(&self, lease: Arc<Confirmed>) {
        *self.own.lease.lock().unwrap() = Some(lease);
    }

    /// For tests: a lease of `t` that nothing ever confirms, or none.
    #[doc(hidden)]
    pub fn set_stale_bound(&self, t: Option<Duration>) {
        *self.own.lease.lock().unwrap() = t.map(Confirmed::new);
    }

    /// Start a planned move to `successor` (plan step 3b): stop serving
    /// and refuse changes now; the next commit names the successor in the
    /// manifest, which lets it take over without waiting, and is this
    /// node's last.
    /// Commit right before and right after, with the filesystem's writers
    /// excluded: a commit still in flight here would be the last one.
    pub fn begin_handoff(&self, successor: &str) -> io::Result<()> {
        crate::keys::validate_id("node id", successor)?;
        if self.is_fenced() || self.handed_off() {
            return Err(io::Error::other("volume no longer owned here"));
        }
        if successor == self.last_manifest().owner {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "successor is this node",
            ));
        }
        if self.pending.lock().unwrap().is_some() {
            return Err(io::Error::other("an earlier commit is not settled"));
        }
        *self.own.handoff.lock().unwrap() = Some(successor.to_string());
        Ok(())
    }

    /// Give up a planned move whose commit failed: serve again. Returns
    /// false, and goes on not serving, if the manifest naming the
    /// successor may be in the log: the successor may own the volume
    /// already. Retry the commit then, until [`Self::handed_off`]. Call
    /// with the filesystem's writers excluded, like `begin_handoff`.
    pub fn cancel_handoff(&self) -> bool {
        let named = self
            .pending
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|p| p.manifest.successor.is_some());
        if named || self.handed_off() {
            return false;
        }
        *self.own.handoff.lock().unwrap() = None;
        true
    }

    /// True once the handoff manifest was committed.
    pub fn handed_off(&self) -> bool {
        self.own.handed_off.load(Ordering::SeqCst)
    }

    /// May this node answer requests for the volume now?
    pub fn serving(&self) -> bool {
        if self.is_fenced() || self.handed_off() || self.own.handoff.lock().unwrap().is_some() {
            return false;
        }
        let lease = self.own.lease.lock().unwrap();
        lease.as_ref().is_none_or(|l| l.holds())
    }

    /// Is the node that owned the volume not sure of it, because the last
    /// beat that confirmed it is too old? The next one will tell.
    pub fn unconfirmed(&self) -> bool {
        !self.serving()
            && !self.is_fenced()
            && !self.handed_off()
            && self.own.handoff.lock().unwrap().is_none()
    }

    /// Does this node still hold the log head? `Ok(false)`: another
    /// owner committed (the volume is lost for good). An error says
    /// neither. At rest this is two HEAD requests, one of which finds
    /// nothing.
    pub fn check_head(&self) -> io::Result<bool> {
        if !*self.created.lock().unwrap() {
            return Ok(true);
        }
        for _ in 0..CHECK_TRIES {
            let start = Stamp::now();
            // In this order, see `pending`: a commit that ends in between
            // shows as a newer `last`.
            let pending = self.pending();
            let last = self.head();
            if self.is_newest(&last, pending.as_deref())? {
                let mut checked = self.checked.lock().unwrap();
                if checked.at < start.at {
                    *checked = start;
                }
                return Ok(true);
            }
            // What was found is not ours, or a commit of ours that began or
            // ended meanwhile.
            let same = match (&pending, self.pending()) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, &b),
                _ => false,
            };
            if same && Arc::ptr_eq(&last, &self.head()) {
                return Ok(false);
            }
        }
        Err(io::Error::other("commits kept changing the log head"))
    }

    /// Is `last` the newest manifest in the log, or followed only by our
    /// own `pending`?
    fn is_newest(&self, last: &Head, pending: Option<&Pending>) -> io::Result<bool> {
        let log = &self.log;
        let gen = last.manifest.generation;
        let mut newest = gen;
        let found = log.tag(gen + 1)?;
        if exists(log, gen + 1, &found)? {
            let Some(p) = pending else {
                return Ok(false);
            };
            if !self.is_same(&p.manifest, &p.etag, found)? {
                return Ok(false);
            }
            // Ours, its reply was lost or is under way. Another owner may
            // have followed it.
            if exists(log, gen + 2, &log.tag(gen + 2)?)? {
                if p.manifest.successor.is_some() {
                    // The volume was handed over, not lost. The retry of the
                    // commit reports that; until then we do not serve.
                    return Err(io::Error::other("the last commit of a move is not settled"));
                }
                return Ok(false);
            }
            newest = gen + 1;
        } else if !self.is_same(&last.manifest, &last.etag, log.tag(gen)?)? {
            // Trimming goes lowest first: if our generation is still there,
            // a later one was not committed and trimmed away meanwhile.
            return Ok(false);
        }
        // Later generations are trimmed only after `manifest_min_age`, and
        // our own could then be created again by a late request. So after a
        // long time only the newest entry counts, which is never trimmed.
        // Asked after the replies, which may have taken long.
        let checked = *self.checked.lock().unwrap();
        if checked.is_within(self.gc_policy().manifest_min_age / 2) {
            return Ok(true);
        }
        let listed = log.generations(gen)?.last().copied();
        if pending.is_some() && newest == gen && listed == Some(gen + 1) {
            // Perhaps `pending` arrived since we asked for it: compare.
            return self.is_newest(last, pending);
        }
        Ok(listed == Some(newest))
    }

    /// Is the entry of `ours.generation` this very manifest, given what
    /// [`ManifestLog::tag`] said about it? Its ETag tells, once `known`.
    /// Before that the whole manifest is compared: another process of this
    /// node could have the same owner and epoch.
    fn is_same(
        &self,
        ours: &Manifest,
        known: &Mutex<Option<ETag>>,
        found: EntryTag,
    ) -> io::Result<bool> {
        let gen = ours.generation;
        match found {
            EntryTag::Missing => Ok(false),
            EntryTag::Unknown => Ok(self.log.get(gen)?.as_ref() == Some(ours)),
            EntryTag::Is(tag) if known.lock().unwrap().as_ref() == Some(&tag) => Ok(true),
            EntryTag::Is(_) => match self.log.get_tagged(gen)? {
                Some((m, tag)) if m == *ours => {
                    *known.lock().unwrap() = tag;
                    Ok(true)
                }
                _ => Ok(false),
            },
        }
    }

    fn head(&self) -> Arc<Head> {
        Arc::clone(&self.last.lock().unwrap())
    }

    fn pending(&self) -> Option<Arc<Pending>> {
        self.pending.lock().unwrap().clone()
    }

    /// The manifest this node committed last.
    pub fn last_manifest(&self) -> Manifest {
        self.head().manifest.clone()
    }

    pub fn device(&self) -> &Arc<SegmentDevice> {
        &self.dev
    }

    pub fn gc_policy(&self) -> GcPolicy {
        self.gc.policy.lock().unwrap().clone()
    }

    pub fn set_gc_policy(&self, policy: GcPolicy) {
        *self.gc.policy.lock().unwrap() = policy;
        *self.gc.nothing_to_compact.lock().unwrap() = None;
    }

    /// Wait for the background work started so far, and for what that starts.
    pub fn wait_gc(&self) {
        loop {
            let workers = std::mem::take(&mut *self.gc.workers.lock().unwrap());
            if workers.is_empty() {
                return;
            }
            for w in workers {
                let _ = w.join();
            }
        }
    }

    /// Delete what is dead or retired in the table of the last commit, as
    /// far as the rules allow (see [`crate::gc`], "Deleting"). One at a time;
    /// a call while it runs makes it look again. What fails is reported, and
    /// tried in the next pass.
    pub fn collect(&self) {
        self.gc.collect_again.store(true, Ordering::SeqCst);
        loop {
            let Ok(one) = self.gc.collecting.try_lock() else {
                return;
            };
            if self.gc.collect_again.swap(false, Ordering::SeqCst) {
                while self.collect_once() {}
            }
            drop(one);
            if !self.gc.collect_again.load(Ordering::SeqCst) {
                return;
            }
        }
    }

    /// One round of deletes. Returns whether there may be more to delete now.
    fn collect_once(&self) -> bool {
        let failed = |step, e: &dyn std::fmt::Display| {
            self.gc.failed(&self.vol, step, e);
            false
        };
        if self.is_fenced() || self.handed_off() || !*self.created.lock().unwrap() {
            return false;
        }
        // Before the head: what a commit took from this list, that head has
        // no longer.
        let done = self.gc.dead_done.lock().unwrap().clone();
        let packs_done = self.gc.packs_done.lock().unwrap().clone();
        // Everything is decided by this one committed generation.
        let head = self.head();
        let found = match self.find_garbage(&head.manifest, &done, &packs_done) {
            Ok(found) => found,
            Err(e) => return failed(Step::Delete, &e),
        };
        *self.gc.waiting.lock().unwrap() = found.waiting;
        if found.dead.is_empty() && found.packs.is_empty() && found.retired.is_empty() {
            return false;
        }
        let pin = match self.refresh_min_pin() {
            Ok(readers) => self.effective_pin(readers),
            Err(e) => return failed(Step::Pins, &e),
        };
        let needed = |gen| pin.is_some_and(|p| p < gen);
        let mut dead = found.dead;
        dead.retain(|(_, e)| e.dead.is_some_and(|d| !needed(d.gen)));
        let mut packs = found.packs;
        packs.retain(|(_, p)| p.dead.is_some_and(|d| !needed(d.gen)));
        // A segment in a pack has no object of its own.
        let (packed, dead): (Vec<_>, Vec<_>) =
            (dead.into_iter()).partition(|(_, e)| matches!(e.at, Location::Pack { .. }));
        // Only the front of the list can be taken away.
        let front = found.retired.iter().take_while(|(_, r)| !needed(r.gen));
        let retired: Vec<u64> = front.clone().map(|(no, _)| *no).collect();
        let delete = |keys: Vec<String>| {
            gc::delete_all(self.bucket.as_ref(), &keys, &self.gc.single_deletes)
        };

        let results = delete((dead.iter().map(|(s, e)| self.keys.location(*s, &e.at))).collect());
        let asked = dead.len() + packs.len() + retired.len();
        let mut errors = Vec::new();
        {
            let mut done = self.gc.dead_done.lock().unwrap();
            done.extend(packed.iter().map(|(segno, _)| *segno));
            for ((segno, _), r) in dead.iter().zip(results) {
                match r {
                    Ok(()) => drop(done.insert(*segno)),
                    Err(e) => errors.push(e),
                }
            }
        }
        let results = delete((packs.iter().map(|(_, p)| self.keys.pack(&p.name))).collect());
        for ((no, _), r) in packs.iter().zip(results) {
            match r {
                Ok(()) => drop(self.gc.packs_done.lock().unwrap().insert(*no)),
                Err(e) => errors.push(e),
            }
        }
        let results = delete(front.map(|(_, r)| self.keys.object(&r.what)).collect());
        // What is deleted behind a failure is deleted once more in the next
        // pass.
        let mut in_order = true;
        for (no, r) in retired.iter().zip(results) {
            in_order &= r.is_ok();
            if in_order {
                self.gc.retired_done_to.store(no + 1, Ordering::SeqCst);
            }
            errors.extend(r.err());
        }
        if let Some(e) = errors.first() {
            let n = errors.len();
            return failed(
                Step::Delete,
                &format!("{n} of {asked} objects not deleted: {e}"),
            );
        }
        // Commits take the records away more slowly.
        found.full && asked + packed.len() > 0 && done.len() < gc::DROP_SEGMENTS
    }

    /// What the table of `m`, the last commit, has as garbage. Reads no page
    /// if nothing can be old enough, or all is deleted. `done` and `packs_done`
    /// are the dead segments and packs that are.
    fn find_garbage(
        &self,
        m: &Manifest,
        done: &BTreeSet<u64>,
        packs_done: &BTreeSet<u64>,
    ) -> io::Result<Garbage> {
        let (table, src) = (&m.table, self.dev.as_ref());
        let (policy, now) = (self.gc_policy(), gc::now_secs());
        let before = policy.garbage_before(m.generation);
        let known = |gen| self.gc.known_for(gen) >= policy.min_delay;
        let old =
            |gen, secs: u64| now.saturating_sub(secs) >= policy.min_delay.as_secs() && known(gen);
        let mut found = Garbage::default();
        let mut wait = |gen| {
            if gen >= before {
                found.waiting = Some(found.waiting.map_or(gen, |w: u64| w.min(gen)));
            }
        };

        let oldest = table.segment_sums().oldest_dead;
        if let Some(oldest) = oldest.filter(|_| table.dead_but(done) > 0) {
            wait(oldest);
            if oldest < before && known(oldest) {
                let died = |e: &Entry| e.dead.expect("asked for dead ones");
                let next_dead = |from, before, n| table.next_dead_but(src, from, before, n, done);
                let mut dead =
                    next_round(&self.gc.dead_from, |from, n| next_dead(from, before, n))?;
                found.full = dead.len() == gc::DELETE_ROUND;
                dead.retain(|(_, e)| old(died(e).gen, died(e).secs));
                found.dead = dead;
                for (_, e) in next_dead(0, u64::MAX, gc::PER_PASS)? {
                    wait(died(&e).gen);
                }
            }
        }

        let oldest = table.pack_sums().oldest_dead;
        if let Some(oldest) = oldest.filter(|_| table.dead_packs_but(packs_done) > 0) {
            wait(oldest);
            if oldest < before && known(oldest) {
                let died = |p: &PackEntry| p.dead.expect("asked for dead ones");
                let next_dead =
                    |from, before, n| table.next_dead_packs_but(src, from, before, n, packs_done);
                let mut dead =
                    next_round(&self.gc.packs_from, |from, n| next_dead(from, before, n))?;
                found.full |= dead.len() == gc::DELETE_ROUND;
                dead.retain(|(_, p)| old(died(p).gen, died(p).secs));
                found.packs = dead;
                for (_, p) in next_dead(0, u64::MAX, gc::PER_PASS)? {
                    wait(died(&p).gen);
                }
            }
        }

        let first = table.retired_from();
        let done = (self.gc.retired_done_to.load(Ordering::SeqCst)).saturating_sub(first);
        let in_page = table
            .tail_records()
            .next()
            .is_none_or(|(no, _)| first + done < no);
        if done < table.retired_len() && (!in_page || self.gc.opened.elapsed() >= policy.min_delay)
        {
            let from = first + done;
            let ripe = table.next_retired_from(src, from, before, gc::DELETE_ROUND)?;
            let next = from + ripe.len() as u64;
            if let Some(r) = table.next_retired_from(src, next, u64::MAX, 1)?.first() {
                wait(r.gen);
            }
            found.full |= ripe.len() == gc::DELETE_ROUND;
            let numbered = (from..).zip(ripe);
            found.retired = numbered.take_while(|(_, r)| old(r.gen, r.secs)).collect();
        }
        Ok(found)
    }

    /// Let the collector look at a new commit, in the background. No thread
    /// is needed if there is nothing to delete.
    fn start_collector(self: &Arc<Self>) {
        let head = self.head();
        let table = &head.manifest.table;
        let dead = table.segment_sums().dead + table.pack_sums().dead;
        if dead == 0 && table.retired_len() == 0 {
            *self.gc.waiting.lock().unwrap() = None;
            return;
        }
        let me = Arc::clone(self);
        self.gc.spawn(move || me.collect());
    }

    /// Delete what earlier owners uploaded and never committed (see
    /// [`crate::gc`], "Orphans"). There is work only twice for each earlier
    /// epoch: once the GC delay is over since it ended, and once the settling
    /// time is. Returns how many objects were found.
    pub fn sweep_orphans(&self) -> io::Result<u64> {
        // Before the listings: a manifest names no object of an older epoch
        // that the one before did not name.
        let head = self.head();
        let m = &head.manifest;
        if m.old_epochs.is_empty() || !*self.created.lock().unwrap() {
            return Ok(0);
        }
        let policy = self.gc_policy();
        let settle_delay = policy.settle_delay.max(policy.min_delay);
        let (held, now) = (self.gc.opened.elapsed(), gc::now_secs());
        // How long ago an epoch ended: at least as long as this owner has the
        // volume. Of the epochs before the last one the wall clock tells
        // more. If it is wrong, a late upload may be left for fsck; what may
        // be deleted does not depend on it.
        let ended = |old: &OldEpoch, delay: Duration| {
            let ago = Duration::from_secs(now.saturating_sub(old.ended_secs));
            held >= delay || (old.epoch + 1 < m.epoch && ago >= delay)
        };
        let due: Vec<(&OldEpoch, Search)> = {
            let done = self.gc.searches.lock().unwrap();
            let next = |old: &OldEpoch| match done.get(&old.epoch) {
                Some(Search::Settled) => None,
                _ if ended(old, settle_delay) => Some(Search::Settled),
                None if !old.searched && ended(old, policy.min_delay) => Some(Search::Once),
                _ => None,
            };
            let old = m.old_epochs.iter();
            old.filter_map(|o| Some((o, next(o)?))).collect()
        };
        if due.is_empty() {
            return Ok(0);
        }
        // An owner that slept through its takeover may have a head that was
        // trimmed and overtaken since: the epochs before it could then have
        // committed what it takes for abandoned.
        if !self.check_head()? {
            return Ok(0);
        }
        let mut n = 0;
        for (old, search) in due {
            let mut lost = Vec::new();
            let (keys, table) = (&self.keys, &m.table);
            let place = |segno| table.locate(self.dev.as_ref(), segno);
            let last = old.first_segno.checked_sub(1);
            let after = last.map(|s| keys.segment(old.epoch, s));
            let dir = keys.seg_dir(old.epoch);
            for k in self.bucket.list_after(&dir, after.as_deref())? {
                let Some((epoch, segno)) = keys.parse_segment(&k) else {
                    continue;
                };
                let own = Location::Own {
                    epoch: epoch as u32,
                };
                if epoch == old.epoch && place(segno)? != Some(own) {
                    lost.push(k);
                }
            }
            // The pages and packs that it never committed are of generations
            // after its last one.
            for dir in [keys.page_dir(old.epoch), keys.pack_dir(old.epoch)] {
                let after = format!("{dir}/{:016x}", old.last_gen + 1);
                for k in self.bucket.list_after(&dir, Some(&after))? {
                    let name = keys.parse_page(&k).or_else(|| keys.parse_pack(&k));
                    if name.is_some_and(|p| p.epoch as u64 == old.epoch && p.gen > old.last_gen) {
                        lost.push(k);
                    }
                }
            }
            gc::delete_or_fail(self.bucket.as_ref(), &lost, &self.gc.single_deletes)?;
            n += lost.len() as u64;
            let dir = keys.copy_dir(old.epoch);
            // Sorts before every copy of that generation.
            let after = format!("{dir}/{:016x}", old.copy_from);
            for k in self.bucket.list_after(&dir, Some(&after))? {
                let Some(c) = keys.parse_copy(&k).filter(|c| c.epoch == old.epoch) else {
                    continue;
                };
                let name = ObjectName {
                    epoch: c.epoch as u32,
                    gen: c.gen,
                    n: c.n,
                };
                if place(c.segno)? != Some(Location::Copy(name)) {
                    // Perhaps it was committed and replaced since, and a
                    // reader still needs it.
                    let what = Object::Copy {
                        segno: c.segno,
                        name,
                    };
                    let mut queue = self.gc.to_retire.lock().unwrap();
                    if !queue.contains(&what) {
                        queue.push(what);
                    }
                    n += 1;
                }
            }
            // Only now: nothing of this epoch failed.
            let mut done = self.gc.searches.lock().unwrap();
            done.insert(old.epoch, search);
        }
        Ok(n)
    }

    /// Read the reader pins; remembers the lowest for idle decisions.
    pub fn refresh_min_pin(&self) -> io::Result<Option<u64>> {
        let p = crate::pins::min_pin(self.bucket.as_ref(), &self.keys)?;
        *self.gc.min_pin.lock().unwrap() = p;
        Ok(p)
    }

    /// Does garbage that is old enough lack only generations? Then a commit
    /// brings it forward, unless a pin at `min_pin` holds it.
    fn lacks_generations(&self, min_pin: Option<u64>) -> bool {
        let Some(gen) = *self.gc.waiting.lock().unwrap() else {
            return false;
        };
        let policy = self.gc_policy();
        gen >= policy.garbage_before(self.head().manifest.generation)
            && self.gc.known_for(gen) >= policy.min_delay
            && min_pin.is_none_or(|p| p >= gen)
    }

    /// If only the pins hold garbage back, read them again: they may have
    /// moved. `wants_commit` goes by what is remembered here.
    pub fn look_at_pins(&self) -> io::Result<()> {
        let remembered = *self.gc.min_pin.lock().unwrap();
        if self.lacks_generations(None) && !self.lacks_generations(remembered) {
            self.refresh_min_pin()?;
        }
        Ok(())
    }

    /// The pin GC must honour: the lowest reader pin, or the generation a
    /// running compaction walks.
    fn effective_pin(&self, readers: Option<u64>) -> Option<u64> {
        let own = *self.gc.self_pin.lock().unwrap();
        match (readers, own) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Compact sparse segments (plan step 2c): rewrite each segment with
    /// at most `compact_live_percent`% live blocks as a compacted copy
    /// holding only the blocks reachable at the last committed
    /// generation, and queue it for the next commit, which points the
    /// segment table at it and retires the old object.
    /// Block numbers, trees and snapshots do not change. Returns how many
    /// copies were queued.
    pub fn compact(&self) -> Result<usize, FsError> {
        let Ok(_running) = self.gc.compacting.try_lock() else {
            return Ok(0);
        };
        if !*self.created.lock().unwrap() {
            return Ok(0);
        }
        // First the pin, then the head: a commit that did not see the pin
        // then ended before the walk, or it follows the generation walked.
        let (head, _pin) = loop {
            let gen = self.head().manifest.generation;
            let pin = SelfPin::new(&self.gc, gen);
            compact_hook();
            let head = self.head();
            if head.manifest.generation == gen {
                break (head, pin);
            }
        };
        let m = &head.manifest;
        if *self.gc.nothing_to_compact.lock().unwrap() == Some(m.generation) {
            return Ok(0);
        }
        let (candidates, complete) = self.choose_segments(m)?;
        let n = if candidates.is_empty() {
            0
        } else {
            self.compact_at(m, &candidates)?
        };
        if n == 0 && complete {
            *self.gc.nothing_to_compact.lock().unwrap() = Some(m.generation);
        }
        Ok(n)
    }

    /// The segments of `m` to compact in this pass, and whether all were
    /// looked at.
    fn choose_segments(&self, m: &Manifest) -> Result<(Vec<Candidate>, bool), FsError> {
        let policy = self.gc_policy();
        let mut from = self.gc.sparse_from.lock().unwrap();
        let (mut chosen, more) = gc::compaction_candidates(m, self.dev.as_ref(), &policy, *from)
            .map_err(|e| io_err(e.into()))?;
        {
            let queued = self.gc.compactions.lock().unwrap();
            chosen.retain(|c| queued.iter().all(|q| q.segno != c.segno));
        }
        let all = *from == 0 && more.is_none();
        if chosen.len() > policy.compact_batch {
            // The others have their turn in the next pass.
            chosen.truncate(policy.compact_batch);
        } else {
            *from = more.unwrap_or(0);
        }
        Ok((chosen, all))
    }

    /// Compact as if generation `gen` were the last committed one: the
    /// view a compaction has when a commit lands while it runs (tests).
    #[doc(hidden)]
    pub fn compact_as_of(&self, gen: u64) -> Result<usize, FsError> {
        let _running = self.gc.compacting.lock().unwrap();
        let m = self
            .log
            .get(gen)
            .map_err(io_err)?
            .ok_or(FsError::NotFound)?;
        let _pin = SelfPin::new(&self.gc, gen);
        let (candidates, _) = self.choose_segments(&m)?;
        self.compact_at(&m, &candidates)
    }

    /// Call with `m` pinned, see [`SelfPin`].
    fn compact_at(&self, m: &Manifest, candidates: &[Candidate]) -> Result<usize, FsError> {
        let (fs, _) = open_volume_read_only(
            Arc::clone(&self.bucket),
            &self.root,
            &self.vol,
            Some(m.generation),
        )?;
        let reachable = fs.reachable_block_set()?;
        drop(fs);
        let deferred = |b: u64| {
            m.deferred_free.iter().any(|q| {
                let next = q.partition_point(|r| r.end <= b);
                q.get(next).is_some_and(|r| r.contains(&b))
            })
        };
        let sb = m.segment_blocks as u64;
        let mut n = 0;
        for &Candidate { segno, entry } in candidates {
            let epoch = match entry.at {
                Location::Own { epoch } => Some(epoch as u64),
                Location::Copy(_) => None,
                // No candidate: its object holds others too.
                Location::Pack { .. } => continue,
            };
            let key = self.keys.location(segno, &entry.at);
            let Some(raw) = self.bucket.get(&key).map_err(io_err)? else {
                continue;
            };
            let payload = crate::segment::decode_any(&raw, segno, epoch).map_err(io_err)?;
            let high = (payload.len() / churnfs_core::BLOCK_SIZE) as u64;
            let present: Vec<u32> = (0..high)
                .filter(|i| {
                    let b = segno * sb + i;
                    reachable.contains(&b) || deferred(b)
                })
                .map(|i| i as u32)
                .collect();
            let mut holds = Live::none();
            present
                .iter()
                .for_each(|&i| holds.set(i as u16, i as u16 + 1));
            // The walk and the table must agree on every block. If they do
            // not, that is for fsck to report: leave the segment alone.
            if holds != entry.live {
                continue;
            }
            let obj = crate::segment::encode_sparse(segno, m.epoch, &payload, &present);
            let copy = Compaction {
                segno,
                old: entry.at,
                name: ObjectName {
                    epoch: m.epoch as u32,
                    gen: m.generation,
                    n: self.gc.copies.fetch_add(1, Ordering::Relaxed),
                },
                holds,
            };
            let key = self.keys.object(&copy.object());
            // Every way out of here leaves the copy in `compactions` or in
            // `to_retire` if the object may exist and is ours.
            let created = match self.bucket.put_create(&key, obj.clone()) {
                Err(CreateError::Exists) => match self.bucket.get(&key) {
                    // A repeated request of our own, whose reply was lost.
                    Ok(Some(found)) if found == obj => Ok(()),
                    // Another process with this node ID and epoch wrote it.
                    // At most one of the two can commit; leave it alone.
                    Ok(_) => continue,
                    Err(e) => Err(e),
                },
                Err(CreateError::Io(e)) => Err(e),
                Ok(()) => Ok(()),
            };
            if let Err(e) = created {
                self.gc.to_retire.lock().unwrap().push(copy.object());
                return Err(io_err(e));
            }
            self.gc.compactions.lock().unwrap().push(copy);
            n += 1;
        }
        Ok(n)
    }

    /// Trim manifests the policy no longer keeps. Returns how many.
    pub fn trim_manifests(&self) -> io::Result<u64> {
        let head = self.head().manifest.generation;
        let policy = self.gc_policy();
        let bound = |pin| gc::trim_bound(head, &self.gc.known.lock().unwrap(), &policy, pin);
        let nothing = |bound| bound <= 1 || bound <= *self.gc.trimmed.lock().unwrap();
        // Pins only lower the bound: read them only if it matters.
        if nothing(bound(None)) {
            return Ok(0);
        }
        let bound = bound(self.effective_pin(self.refresh_min_pin()?));
        if nothing(bound) {
            return Ok(0);
        }
        let n = self.log.trim_below(bound)?;
        {
            // The last one that is trimmed stays, as soon as it says of all
            // before it that the GC delay is over.
            let mut known = self.gc.known.lock().unwrap();
            let old = |(g, t): &(u64, Instant)| *g < bound && t.elapsed() >= policy.min_delay;
            let first = known.iter().rposition(old).unwrap_or(0);
            known.drain(..first);
        }
        let mut trimmed = self.gc.trimmed.lock().unwrap();
        *trimmed = bound.max(*trimmed);
        Ok(n)
    }

    /// One housekeeping pass. Each step looks first, without a request,
    /// whether it has anything to do. What fails is tried in the next pass.
    fn housekeep(&self) {
        // The next owner does it. What this one uploaded now, nobody would
        // look for after the settling time.
        if self.is_fenced() || self.handed_off() {
            return;
        }
        self.gc.runs.fetch_add(1, Ordering::Relaxed);
        let failed = |step, e: &dyn std::fmt::Display| self.gc.failed(&self.vol, step, e);
        // What a commit before this did not delete, or could not.
        self.collect();
        if let Err(e) = self.sweep_orphans() {
            failed(Step::Orphans, &e);
        }
        if let Err(e) = self.trim_manifests() {
            failed(Step::Trim, &e);
        }
        if let Err(e) = self.look_at_pins() {
            failed(Step::Pins, &e);
        }
        if let Err(e) = self.compact() {
            failed(Step::Compact, &e);
        }
    }

    /// Is the last housekeeping pass `interval` ago? Then one starts now.
    fn pass_due(&self, interval: Duration) -> bool {
        let mut last = self.gc.last_pass.lock().unwrap();
        let due = last.is_none_or(|t| t.elapsed() >= interval);
        if due {
            *last = Some(Instant::now());
        }
        due
    }

    /// A housekeeping pass in the background after a commit, unless there
    /// was one within the interval.
    fn maybe_housekeep(self: &Arc<Self>) {
        if self.pass_due(self.gc_policy().orphan_scan_interval) {
            let me = Arc::clone(self);
            self.gc.spawn(move || me.housekeep());
        }
    }

    /// Do the housekeeping in a background thread, also while the volume is
    /// idle (servers). The thread ends when the volume is dropped. The time
    /// of the passes differs from volume to volume, so that a node with many
    /// of them does not do all at once.
    pub fn start_gc_thread(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let uuid = self.head().manifest.uuid;
        std::thread::spawn(move || {
            for turn in 0.. {
                let interval = match weak.upgrade() {
                    Some(v) => v.gc_policy().orphan_scan_interval,
                    None => return,
                };
                let part = gc::spread(&uuid, turn);
                let part = if turn == 0 { part } else { 0.75 + part / 2.0 };
                let wait = interval.mul_f64(part).max(Duration::from_millis(100));
                std::thread::sleep(wait);
                let Some(v) = weak.upgrade() else { return };
                if v.pass_due(wait) {
                    v.housekeep();
                }
            }
        });
    }

    /// Build the manifest that commits `c`, and the new pages of its table.
    /// It depends on the time and on what the background threads did
    /// meanwhile, so it is built once per commit. It works on a copy: if it
    /// fails, nothing has changed and nothing was sent.
    fn plan(&self, c: &VolumeCommit) -> io::Result<Pending> {
        let policy = self.gc_policy();
        let (now, src) = (gc::now_secs(), self.dev.as_ref());
        let head = self.head();
        let last = &head.manifest;
        let sb = last.segment_blocks as u64;
        let packs = src.packs_for(last.next_block.div_ceil(sb)..c.totals.next_block.div_ceil(sb));
        let mut next = manifest_from_state(last, c, &packs)?;
        next.successor = self.own.handoff.lock().unwrap().clone();
        let generation = next.generation;

        // In this order: a search queues what it found before it is noted as
        // done, and a compaction queues its copies before it drops its pin.
        // So one or the other shows them.
        {
            let done = self.gc.searches.lock().unwrap();
            next.old_epochs
                .retain(|o| done.get(&o.epoch) != Some(&Search::Settled));
            for o in &mut next.old_epochs {
                o.searched |= done.contains_key(&o.epoch);
            }
        }
        let walking = *self.gc.self_pin.lock().unwrap();
        // A copy of a lower generation is in this manifest: a compaction
        // that begins later walks `last` or a newer generation.
        next.copy_from = last.generation.min(walking.unwrap_or(u64::MAX));
        let to_retire = self.gc.to_retire.lock().unwrap().clone();
        let compactions = self.gc.compactions.lock().unwrap().clone();

        let table = Arc::make_mut(&mut next.table);
        for c in &compactions {
            if !self.move_segment(table, c)? {
                table.retire(c.object(), generation, now)?;
            }
        }
        for what in &to_retire {
            table.retire(*what, generation, now)?;
        }

        // Not if pages are written only for this: those they replace are
        // garbage again, and an idle volume would not come to rest. Half:
        // `wants_commit` counts these records together with the retired ones.
        let (dead, dead_packs) = {
            let done = self.gc.dead_done.lock().unwrap();
            let packs = self.gc.packs_done.lock().unwrap();
            let records = (done.len() + packs.len()) as u64;
            match table.load() > 0 || records >= gc::MANY_RECORDS / 2 {
                true => (gc::to_drop(&done), gc::to_drop(&packs)),
                false => Default::default(),
            }
        };
        let mut drops = Vec::new();
        for &segno in &dead {
            match table.get(src, segno)? {
                // An earlier commit dropped it.
                None => continue,
                Some(e) if e.dead.is_some() => {}
                Some(_) => {
                    let what = format!("segment {segno} was deleted, but is not dead");
                    return Err(contradiction(what));
                }
            }
            drops.push(segno);
        }
        for r in ranges_of(drops).expect("from a set") {
            let (first, count) = (r.start, r.end - r.start);
            table.record(Change::Drop { first, count })?;
        }
        let mut drops = Vec::new();
        for &no in &dead_packs {
            match table.get_pack(src, no)? {
                None => continue,
                Some(p) if p.dead.is_some() => {}
                Some(_) => {
                    let what = format!("pack {no} was deleted, but is not dead");
                    return Err(contradiction(what));
                }
            }
            drops.push(no);
        }
        for r in ranges_of(drops).expect("from a set") {
            let (first, count) = (r.start, r.end - r.start);
            table.record(Change::DropPacks { first, count })?;
        }
        let done_to = self.gc.retired_done_to.load(Ordering::SeqCst);
        table.drop_retired(done_to.saturating_sub(table.retired_from()))?;

        let at = segtable::Stamp {
            epoch: next.epoch as u32,
            gen: generation,
            secs: now,
            n: self.gc.pages.load(Ordering::Relaxed),
        };
        let full_page = table.tail_records().count() as u64 >= RETIRED_PER_PAGE;
        let merged = if table.load() > LIST_SOFT {
            Some(table.merge(src, at, MERGE_BYTES)?)
        } else if (table.load() > 0 || full_page) && self.gc.merge_is_due(&policy) {
            Some(table.merge_to(src, at, 0, MERGE_BYTES)?)
        } else {
            None
        };
        let mut pages = Vec::new();
        let merges = merged.is_some();
        if let Some(merged) = merged {
            *table = merged.root;
            for (name, raw) in merged.pages {
                // Read it before it is stored: nobody could repair it.
                let page = Arc::new(Page::parse(&raw)?);
                pages.push(NewPage { name, raw, page });
            }
        }
        // Another plan for this generation, if this one is given up, must
        // not use the names again.
        self.gc
            .pages
            .fetch_add(pages.len() as u32, Ordering::Relaxed);
        Ok(Pending {
            since: Stamp::now(),
            commit: c.clone(),
            manifest: next,
            etag: Mutex::new(None),
            pages,
            used: Used {
                to_retire: to_retire.into_iter().collect(),
                compactions: compactions.iter().map(|c| c.name).collect(),
                dead,
                dead_packs,
                merged: merges,
            },
        })
    }

    /// Let `table` have the segment in the copy `c`, unless it died or moved
    /// since the copy was made.
    fn move_segment(&self, table: &mut TableRoot, c: &Compaction) -> io::Result<bool> {
        let Some(e) = table.get(self.dev.as_ref(), c.segno)? else {
            return Ok(false);
        };
        // Blocks only die, so the copy holds all that are live.
        let held = e.live.words().iter().zip(c.holds.words());
        let complete = held.into_iter().all(|(live, holds)| live & !holds == 0);
        if e.at != c.old || e.live.is_none() || !complete {
            return Ok(false);
        }
        let to = Change::Move {
            segno: c.segno,
            at: Location::Copy(c.name),
            held: c.holds.count(),
        };
        match table.record(to) {
            Ok(()) => Ok(true),
            // Another change of it waits.
            Err(TableError::Conflict(_)) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }
}

/// Called between the pin and the look at the head that follows it, for a
/// test that lets a commit through there.
#[cfg(not(test))]
fn compact_hook() {}
#[cfg(test)]
use tests::compact_hook;

/// The sink handed to the engine: an [`ObjectVolume`] behind an `Arc`,
/// so a commit can start background GC work that outlives it.
struct Sink(Arc<ObjectVolume>);

impl VolumeSink for Sink {
    fn seal_below(&self, boundary: u64) -> io::Result<()> {
        self.0.dev.seal_below(boundary)
    }

    fn commit(&self, c: &VolumeCommit) -> Result<(), SinkError> {
        let res = self.commit_state(c);
        let gc = &self.0.gc;
        let n = match res {
            Ok(()) => &gc.commits,
            Err(_) => &gc.commit_errors,
        };
        n.fetch_add(1, Ordering::Relaxed);
        res
    }

    fn wants_commit(&self, deferred_pending: bool) -> bool {
        let me = &self.0;
        if !*me.created.lock().unwrap() {
            return false;
        }
        if me.own.handoff.lock().unwrap().is_some() {
            return !me.handed_off();
        }
        let policy = me.gc_policy();
        if me.gc.last_commit.lock().unwrap().at.elapsed() < policy.idle_commit_interval {
            return false;
        }
        let gc = &me.gc;
        let head = me.head();
        let table = &head.manifest.table;
        if deferred_pending
            || !gc.compactions.lock().unwrap().is_empty()
            || !gc.to_retire.lock().unwrap().is_empty()
            || (table.load() > 0 && gc.merge_is_due(&policy))
        {
            return true;
        }
        // Records of deleted objects wait for whatever commit comes next,
        // unless they are many.
        let done_to = gc.retired_done_to.load(Ordering::SeqCst);
        let records = gc.dead_done.lock().unwrap().len() as u64
            + gc.packs_done.lock().unwrap().len() as u64
            + done_to.saturating_sub(table.retired_from());
        if records >= gc::MANY_RECORDS {
            return true;
        }
        // The first search is noted by whatever commit comes next.
        let searched = {
            let done = gc.searches.lock().unwrap();
            let mut old = head.manifest.old_epochs.iter();
            old.any(|o| done.get(&o.epoch) == Some(&Search::Settled))
        };
        if searched {
            return true;
        }
        // Not the pins themselves: that is a request (see `look_at_pins`).
        let min_pin = *gc.min_pin.lock().unwrap();
        me.lacks_generations(min_pin)
    }

    fn room(&self, freed: usize) -> usize {
        // The rest up to LIST_HARD is for the other changes of a commit.
        let most = LIST_HARD - LIST_SOFT;
        let waiting = self.0.head().manifest.table.weight();
        // Under a steady load of scattered changes the list is always full.
        // What is freed then has to go into pages with every commit.
        let least = freed as u64 + LIST_SOFT;
        most.saturating_sub(waiting).max(least) as usize
    }

    fn gone(&self) -> bool {
        self.0.is_fenced() || self.0.handed_off()
    }

    fn moving(&self) -> bool {
        // Stays set after the last commit.
        self.0.own.handoff.lock().unwrap().is_some()
    }
}

impl Sink {
    fn commit_state(&self, c: &VolumeCommit) -> Result<(), SinkError> {
        let me = &self.0;
        let _one = me.committing.lock().unwrap();
        if me.handed_off() {
            // The successor may own it already.
            return Err(SinkError::Fenced);
        }
        let p = match me.pending() {
            Some(p) if p.commit == *c => p,
            // The engine retries a failed commit as it was staged.
            Some(_) => {
                return Err(SinkError::Io(io::Error::other(
                    "an earlier commit is not settled",
                )))
            }
            None => {
                let p = Arc::new(me.plan(c).map_err(SinkError::Io)?);
                *me.pending.lock().unwrap() = Some(Arc::clone(&p));
                p
            }
        };
        let fenced = || {
            me.mark_fenced();
            *me.pending.lock().unwrap() = None;
            Err(SinkError::Fenced)
        };
        {
            let head = me.head();
            let last = &head.manifest;
            let created = *me.created.lock().unwrap();
            // First the pages, or the manifest could name what is not there.
            // A retry sends the same ones.
            me.dev.upload_pages(&p.pages).map_err(SinkError::Io)?;
            let res = if created {
                me.log.commit_tagged(last, &p.manifest)
            } else {
                me.log.create_tagged(&p.manifest)
            };
            let etag = match res {
                Ok(etag) => etag,
                Err(CommitError::Fenced) => return fenced(),
                // It may be committed, or still arrive: `pending` stays.
                Err(CommitError::Io(e)) => return Err(SinkError::Io(e)),
            };
            // A stalled owner's create can succeed on a generation that
            // was committed by another owner and trimmed since. Trimming
            // goes lowest first, so if our previous generation still
            // exists, nobody took the new one. Asked after the reply,
            // which may have taken long.
            let since = *me.gc.last_commit.lock().unwrap();
            if created && !since.is_within(me.gc_policy().manifest_min_age / 2) {
                match me.log.get(last.generation) {
                    Ok(Some(prev)) if prev == *last => {}
                    Ok(_) => return fenced(),
                    // The retry finds its own manifest and checks again.
                    Err(e) => return Err(SinkError::Io(e)),
                }
            }
            let next = p.manifest.clone();
            // Before anything can be deleted because of this commit.
            me.dev.cache_pages(&p.pages);
            me.dev.set_table(TableView::of(&next));
            if next.successor.is_some() {
                me.own.handed_off.store(true, Ordering::SeqCst);
            }
            let gen = next.generation;
            *me.last.lock().unwrap() = Head::new(next, etag);
            *me.created.lock().unwrap() = true;
            *me.pending.lock().unwrap() = None;
            *me.gc.last_commit.lock().unwrap() = p.since;
            me.gc.known.lock().unwrap().push((gen, Instant::now()));
            let (gc, used) = (&me.gc, &p.used);
            (gc.to_retire.lock().unwrap()).retain(|o| !used.to_retire.contains(o));
            (gc.compactions.lock().unwrap()).retain(|c| !used.compactions.contains(&c.name));
            {
                let mut done = gc.dead_done.lock().unwrap();
                used.dead.iter().for_each(|segno| {
                    done.remove(segno);
                });
                let mut done = gc.packs_done.lock().unwrap();
                used.dead_packs.iter().for_each(|no| {
                    done.remove(no);
                });
            }
            if used.merged {
                *gc.last_merge.lock().unwrap() = p.since.at;
            }
        }
        me.start_collector();
        me.maybe_housekeep();
        Ok(())
    }
}

fn keys_for(root: &str, vol_id: &str) -> Result<VolumeKeys, FsError> {
    VolumeKeys::new(root, vol_id).map_err(io_err)
}

/// A new random volume uuid.
fn random_uuid() -> io::Result<[u8; 16]> {
    use std::io::Read;
    let mut uuid = [0u8; 16];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut uuid)?;
    Ok(uuid)
}

/// The epochs under which the volume has segments, packs, copies or table
/// pages (of a create that crashed before its manifest).
fn upload_epochs(bucket: &dyn Bucket, keys: &VolumeKeys) -> io::Result<BTreeSet<u64>> {
    let mut epochs = BTreeSet::new();
    for dir in [
        keys.seg_root(),
        keys.copy_root(),
        keys.page_root(),
        keys.pack_root(),
    ] {
        for key in bucket.list_after(&dir, None)? {
            let epoch = key[dir.len() + 1..].split('/').next();
            epochs.extend(epoch.and_then(|e| u64::from_str_radix(e, 16).ok()));
        }
    }
    Ok(epochs)
}

/// Create volume `vol_id` under `root`, owned by `node_id`, with room
/// for `logical_size_blocks` blocks in use. Fails with
/// [`FsError::AlreadyExists`] if the volume exists, or
/// [`FsError::Fenced`] if another node created it concurrently.
pub fn create_volume(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: &str,
    node_id: &str,
    logical_size_blocks: u64,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    let keys = VolumeKeys::new(root, vol_id).map_err(io_err)?;
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    if log.head(0).map_err(io_err)?.is_some() {
        return Err(FsError::AlreadyExists);
    }
    let mut genesis = Manifest::genesis(
        vol_id,
        node_id,
        random_uuid().map_err(io_err)?,
        logical_size_blocks,
    );
    // A create that crashed after uploading segments but before its
    // manifest left them under some epoch; start above it so this
    // create never collides with them.
    let found = upload_epochs(bucket.as_ref(), &keys).map_err(io_err)?;
    let epoch = found.last().map_or(1, |e| e + 1);
    genesis.epoch = epoch;
    let ended_secs = gc::now_secs();
    genesis.old_epochs = found
        .iter()
        .map(|&epoch| OldEpoch {
            epoch,
            first_segno: 0,
            copy_from: 0,
            last_gen: 0,
            ended_secs,
            searched: false,
        })
        .collect();
    genesis.validate().map_err(FsError::Invalid)?;
    let dev = Arc::new(
        SegmentDevice::for_manifest(Arc::clone(&bucket), keys, &genesis, VOLUME_BLOCK_LIMIT)
            .map_err(io_err)?,
    );
    // Nothing is committed yet.
    dev.set_table(TableView {
        generation: 0,
        ..TableView::of(&genesis)
    });
    let sink = ObjectVolume::new(
        log,
        Arc::clone(&dev),
        Arc::clone(&bucket),
        root,
        vol_id,
        Head::new(genesis.clone(), None),
        false,
        Stamp::now(),
    )?;
    let fs = Fs::format_volume(
        dev,
        Arc::new(Sink(Arc::clone(&sink))) as Arc<dyn VolumeSink>,
        genesis.uuid,
        genesis.segment_blocks as u64,
        logical_size_blocks,
    )?;
    Ok((fs, sink))
}

/// Take volume `vol_id` over as `node_id` and open it writable.
/// Fails with [`FsError::Fenced`] if another node took the same
/// generation first, [`FsError::NotFound`] if the volume does not exist.
///
/// For tools and tests: the manifest names no session, so nobody waits for
/// this process to stop serving. A server uses [`open_volume_as`].
pub fn open_volume(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: &str,
    node_id: &str,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    open_volume_as(bucket, root, vol_id, node_id, 0, None)
}

/// Take volume `vol_id` over from generation `gen` exactly (the head
/// the caller examined, for example to see that its owner is gone).
/// Fails with [`FsError::Fenced`] if the head moved on since.
pub fn open_volume_at(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: &str,
    node_id: &str,
    gen: u64,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    open_volume_as(bucket, root, vol_id, node_id, 0, Some(gen))
}

/// [`open_volume`], or [`open_volume_at`] with a generation, for the process
/// `session` of the node ([`crate::NodeLease::session`]).
pub fn open_volume_as(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: &str,
    node_id: &str,
    session: u64,
    gen: Option<u64>,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    // Before the look at the head: once this is long ago, the generation
    // after it may have been used and trimmed.
    let since = Stamp::now();
    let keys = VolumeKeys::new(root, vol_id).map_err(io_err)?;
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    let head = log.head(0).map_err(io_err)?.ok_or(FsError::NotFound)?;
    if gen.is_some_and(|g| head.generation > g + 1) {
        // `g + 1` was taken, and may be trimmed by now.
        return Err(FsError::Fenced);
    }
    // Said clearly, and before the volume is taken from its owner.
    if !head.writable && gen.is_none_or(|g| g == head.generation) {
        return Err(wrong_format());
    }
    // With the ETag the first check of the log need not read the manifest.
    let (m, etag) = match gen {
        None => log.take_over_tagged(node_id, session),
        Some(g) => log.take_over_at(node_id, session, g),
    }
    .map_err(commit_err)?;
    let dev = Arc::new(
        SegmentDevice::for_manifest(Arc::clone(&bucket), keys, &m, VOLUME_BLOCK_LIMIT)
            .map_err(io_err)?,
    );
    let state = state_from_manifest(&m).map_err(io_err)?;
    let sink = ObjectVolume::new(
        log,
        Arc::clone(&dev),
        Arc::clone(&bucket),
        root,
        vol_id,
        Head::new(m, etag),
        true,
        since,
    )?;
    let fs = Fs::open_volume(
        dev,
        Some(Arc::new(Sink(Arc::clone(&sink))) as Arc<dyn VolumeSink>),
        &state,
    )?;
    Ok((fs, sink))
}

/// The newest manifest holds something that we would lose by writing the next.
pub(crate) fn wrong_format() -> FsError {
    let what = "the manifest has sections or trees that this build does not know";
    FsError::IncompatibleFeature(what.into())
}

/// Open a committed generation of `vol_id` read-only: the newest one,
/// or `generation`. Takes no ownership and writes nothing.
pub fn open_volume_read_only(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: &str,
    generation: Option<u64>,
) -> Result<(Fs, Manifest), FsError> {
    let keys = VolumeKeys::new(root, vol_id).map_err(io_err)?;
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    let m = match generation {
        Some(g) => log.get(g).map_err(io_err)?,
        None => log.head(0).map_err(io_err)?,
    }
    .ok_or(FsError::NotFound)?;
    let dev = Arc::new(SegmentDevice::read_only(bucket, keys, &m).map_err(io_err)?);
    let state = state_from_manifest(&m).map_err(io_err)?;
    let fs = Fs::open_volume(dev, None, &state)?;
    Ok((fs, m))
}

/// Numbers of one owned volume for the metrics (`docs/metrics.md`). The
/// counters start when this node took the volume over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeStats {
    /// The last one this node committed.
    pub generation: u64,
    pub commits: u64,
    /// Attempts that failed, at the upload or at the manifest.
    pub commit_errors: u64,
    /// Size of the last manifest.
    pub manifest_bytes: u64,
    /// Segments that are not dead, and dead ones that are still in the
    /// table.
    pub live_segments: u64,
    pub dead_segments: u64,
    /// The same for packs, objects that hold several segments.
    pub packs: u64,
    pub dead_packs: u64,
    /// Changes that wait for a page of the segment table
    /// ([`TableRoot::load`]).
    pub table_changes: u64,
    /// Retired objects that are not deleted yet.
    pub deletes_pending: u64,
    /// Sealed segments that wait for their upload, and the memory of all
    /// segments that are not in the store.
    pub uploads_pending: u64,
    pub buffered_bytes: u64,
    /// Since the last commit was sent.
    pub since_commit: Duration,
    /// Since the beat that last confirmed the ownership began. None:
    /// the volume is served without such a bound.
    pub since_confirmed: Option<Duration>,
    pub serving: bool,
    pub gc_runs: u64,
    /// By step, see [`gc::STEPS`].
    pub gc_errors: [u64; gc::STEPS.len()],
}

/// The lock, also after a panic of its holder: numbers are still wanted then.
fn look<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl ObjectVolume {
    /// Sends no request and waits for none: every lock taken here is held
    /// only for a moment.
    pub fn stats(&self) -> VolumeStats {
        let read = |n: &AtomicU64| n.load(Ordering::Relaxed);
        let gc = &self.gc;
        let head = Arc::clone(&look(&self.last));
        let m = &head.manifest;
        let done_to = gc.retired_done_to.load(Ordering::SeqCst);
        let lease = look(&self.own.lease).clone();
        VolumeStats {
            generation: m.generation,
            commits: read(&gc.commits),
            commit_errors: read(&gc.commit_errors) + self.dev.failed_syncs(),
            manifest_bytes: self.log.appended_bytes(),
            live_segments: m.table.segments(),
            dead_segments: m.table.dead_but(&look(&gc.dead_done)),
            packs: m.table.packs(),
            dead_packs: m.table.dead_packs_but(&look(&gc.packs_done)),
            table_changes: m.table.load(),
            deletes_pending: (m.table.retired_len())
                .saturating_sub(done_to.saturating_sub(m.table.retired_from())),
            uploads_pending: self.dev.pending_uploads() as u64,
            buffered_bytes: self.dev.buffered_bytes(),
            since_commit: look(&gc.last_commit).age(),
            since_confirmed: lease.map(|l| l.at().map_or(gc.opened.elapsed(), |c| c.age())),
            serving: self.serving(),
            gc_runs: read(&gc.runs),
            gc_errors: gc.errors.each_ref().map(read),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::PackPart;
    use crate::segtable::testing::{at_epoch, merge, table, NoPages};
    use crate::segtable::{PageRef, PageSource};
    use crate::{BucketOp, FaultBucket, MemObjectStore};
    use churnfs_core::engine::ROOT_INO;
    use churnfs_core::space::{AddedSegment, SpaceDelta, SpaceTotals};
    use std::cell::RefCell;
    use std::rc::Rc;

    const HOUR: Duration = Duration::from_secs(3600);

    type Hook = Box<dyn FnOnce()>;
    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    pub(super) fn compact_hook() {
        if let Some(f) = HOOK.take() {
            f();
        }
    }

    /// What `s` would be if the machine had slept for `d` since: only the
    /// wall clock went on.
    fn slept(s: Stamp, d: Duration) -> Stamp {
        Stamp {
            wall: s.wall - d,
            ..s
        }
    }

    /// A change waits for the store, before or after its first step. When
    /// the node learns that it lost the volume, the change ends, is never
    /// committed, and does not end the process, which has to tell its
    /// clients.
    #[test]
    fn a_change_stops_waiting_for_a_lost_volume() {
        use crate::{BucketOp, Fault, FaultBucket};
        let mut halves = 0;
        for first in (1..).step_by(9) {
            let store = Arc::new(MemObjectStore::new());
            let (mut fs, sink) = create_volume(store.clone(), "r", "v", "n1", 1 << 16).unwrap();
            for i in 0..200 {
                let name = format!("f{i}");
                let f = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
                fs.write(f, 0, &[1; 100]).unwrap();
            }
            fs.commit().unwrap();
            sink.wait_gc();
            drop((fs, sink));
            let net = Arc::new(FaultBucket::new(store));
            let (mut fs, sink) = open_volume(net.clone(), "r", "v", "n1").unwrap();
            sink.wait_gc();
            sink.device().set_cache_segments(0);
            fs.set_node_cache_cap(1);
            let failed = Arc::new(AtomicBool::new(false));
            let seen = Arc::clone(&failed);
            fs.set_on_failed(Arc::new(move |_: &str| seen.store(true, Ordering::SeqCst)));

            for n in first..first + 100 {
                net.fail_nth(BucketOp::Get, "/seg/", n, Fault::Before);
            }
            let gets = net.calls(BucketOp::Get);
            let change = std::thread::spawn(move || (fs.unlink(ROOT_INO, b"f7").is_err(), fs));
            while net.calls(BucketOp::Get) < gets + first as u64 + 1 && !change.is_finished() {
                std::thread::sleep(Duration::from_millis(1));
            }
            if change.is_finished() {
                assert!(!change.join().unwrap().0);
                break;
            }
            let start = Instant::now();
            sink.mark_fenced();
            let (stopped, mut fs) = change.join().unwrap();
            assert!(stopped);
            assert!(start.elapsed() < Duration::from_secs(1));
            assert!(!failed.load(Ordering::SeqCst));
            net.heal();
            halves += matches!(fs.commit(), Err(FsError::HalfApplied(_))) as usize;
        }
        assert!(halves > 0, "no change had begun");
    }

    #[test]
    fn a_stamp_needs_both_clocks() {
        let now = Stamp::now();
        assert!(now.is_within(HOUR));
        assert!(!slept(now, HOUR).is_within(HOUR));
        let ahead = |d| Stamp {
            wall: now.wall + d,
            ..now
        };
        assert!(ahead(Duration::from_millis(500)).is_within(HOUR));
        assert!(!ahead(Duration::from_secs(10)).is_within(HOUR));
        let old = Stamp {
            at: now.at.checked_sub(Duration::from_secs(10)).unwrap(),
            ..now
        };
        assert!(!old.is_within(Duration::from_secs(10)));
    }

    fn change(fs: &mut Fs, i: usize) -> Result<(), FsError> {
        let name = format!("f{i}");
        fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0)?;
        fs.commit()
    }

    /// Segments 0 (4 blocks live), 2 (512) and 3 (10), and a commit that adds
    /// segment 5 and frees blocks of 2, 3 and 5.
    fn base_and_commit() -> (Manifest, VolumeCommit) {
        let mut m = Manifest::genesis("v", "n", [1; 16], 1 << 20);
        m.generation = 7;
        m.next_block = 4 * 512;
        let at = at_epoch(1);
        let segments = [(0, at, 512, 4), (2, at, 512, 512), (3, at, 512, 10)];
        m.table = Arc::new(table(512, &segments));
        m.blocks_in_use = 526;
        let mut meta = state_from_manifest(&m).unwrap().meta;
        meta.generation = 8;
        let c = VolumeCommit {
            meta,
            totals: SpaceTotals {
                next_block: 6 * 512,
                in_use: 526 + 20 - 12 - 2,
                logical_size: 1 << 20,
            },
            delta: SpaceDelta {
                added: vec![AddedSegment { segno: 5, held: 20 }],
                freed: vec![3 * 512 - 2..3 * 512 + 10, 5 * 512 + 1..5 * 512 + 3],
            },
        };
        (m, c)
    }

    #[test]
    fn a_manifest_is_the_last_one_and_the_change() {
        let (base, mut c) = base_and_commit();
        let dead = TreeRoot {
            block: 9,
            ..TreeRoot::default()
        };
        c.meta.roots.push((tree::DEAD, to_root(&dead)));
        let m = manifest_from_state(&base, &c, &[]).unwrap();
        let live = |segno| {
            let e = m.table.get(&NoPages, segno).unwrap();
            e.map(|e| (e.live.count(), e.held))
        };
        assert_eq!(
            [0, 1, 2, 3, 5].map(live),
            [
                Some((4, 512)),
                None,
                Some((510, 512)),
                Some((0, 512)),
                Some((18, 20))
            ]
        );
        assert_eq!(
            (m.generation, m.next_block, m.blocks_in_use),
            (8, 3072, 532)
        );
        assert_eq!(m.roots.more, [(tree::DEAD, dead)]);
        assert_eq!(state_from_manifest(&m).unwrap().meta, c.meta);
    }

    #[test]
    fn a_commit_that_contradicts_the_last_manifest_is_refused() {
        type Spoil = fn(&mut VolumeCommit);
        let add = |c: &mut VolumeCommit, segno, held| {
            c.delta.added.push(AddedSegment { segno, held });
            c.totals.in_use += held as u64;
            c.totals.next_block = 7 * 512;
        };
        let (base, good) = base_and_commit();
        let check = |what: &str, c: &VolumeCommit| {
            let e = manifest_from_state(&base, c, &[]).expect_err(what);
            assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{what}: {e}");
        };
        for (segno, held) in [(5, 1), (4, 1), (3, 1), (1, 1), (6, 0), (6, 513), (7, 1)] {
            let mut c = good.clone();
            add(&mut c, segno, held);
            check(&format!("segment {segno} with {held}"), &c);
        }
        let mut c = good.clone();
        add(&mut c, 6, 512);
        manifest_from_state(&base, &c, &[]).unwrap();

        let cases: [(&str, Spoil); 9] = [
            ("generation left out", |c| c.meta.generation = 9),
            ("same generation", |c| c.meta.generation = 7),
            ("in use", |c| c.totals.in_use += 1),
            ("a lost free", |c| c.delta.freed.truncate(1)),
            ("a free twice", |c| c.delta.freed.push(2561..2562)),
            ("a free too many", |c| {
                c.delta.freed.insert(0, 0..5);
                c.totals.in_use -= 5;
            }),
            ("a free past the end", |c| c.delta.freed.push(3072..3073)),
            ("an empty range", |c| c.delta.freed.push(2600..2600)),
            ("no snapshot tree", |c| c.meta.roots.truncate(3)),
        ];
        for (what, spoil) in cases {
            let mut c = good.clone();
            spoil(&mut c);
            check(what, &c);
        }
        // Without a look at the pages this one is not found before the merge.
        let mut c = good.clone();
        c.delta.freed.insert(0, 600..601);
        c.totals.in_use -= 1;
        let m = manifest_from_state(&base, &c, &[]).unwrap();
        let at = segtable::Stamp {
            epoch: 1,
            gen: 8,
            secs: 0,
            n: 0,
        };
        let e = m.table.merge_to(&NoPages, at, 0, MERGE_BYTES).unwrap_err();
        assert!(matches!(e, TableError::FreeOfFree { block: 600 }), "{e}");
        // Generation 1 is made from a template with the same number.
        let genesis = Manifest::genesis("v", "n", [1; 16], 1 << 20);
        let mut c = good.clone();
        c.delta.freed.clear();
        c.totals.in_use = 20;
        check("generation 8 of a new volume", &c);
        c.meta.generation = 1;
        manifest_from_state(&genesis, &c, &[]).unwrap();
    }

    /// The commit of `base_and_commit` with segments 6 to 9 in addition, of
    /// which 6, 7 and 9 are in a pack.
    fn with_pack() -> (Manifest, VolumeCommit, PackPlan) {
        let (base, mut c) = base_and_commit();
        for (segno, held) in [(6, 3), (7, 2), (8, 512), (9, 1)] {
            c.delta.added.push(AddedSegment { segno, held });
            c.totals.in_use += held as u64;
        }
        c.totals.next_block = 10 * 512;
        // All blocks of segment 7 are freed again, one before it was written.
        c.delta.freed.push(7 * 512..7 * 512 + 2);
        c.totals.in_use -= 2;
        let mut offset = 0;
        let parts = [(6, 3), (7, 1), (9, 1)].map(|(segno, blocks)| {
            let len = segment_bytes(blocks) as u32;
            let part = PackPart { segno, offset, len };
            offset += len as u64;
            part
        });
        let name = ObjectName {
            epoch: base.epoch as u32,
            gen: 8,
            n: 3,
        };
        let parts = parts.to_vec();
        (base, c, PackPlan { name, parts })
    }

    #[test]
    fn a_commit_says_which_segments_are_in_a_pack() {
        let (base, c, plan) = with_pack();
        let m = manifest_from_state(&base, &c, &[plan.clone()]).unwrap();
        let at = |segno| m.table.get(&NoPages, segno).unwrap().unwrap().at;
        let own = Location::Own {
            epoch: base.epoch as u32,
        };
        assert_eq!([5, 8].map(at), [own; 2]);
        for part in &plan.parts {
            assert_eq!(at(part.segno), plan.place(0, part));
        }
        assert_eq!((m.table.packs(), m.table.next_pack()), (1, 1));
        // After the merge the pack counts what is live in it.
        let merged = merge(&m.table, &NoPages, 1, 8);
        let pages: HashMap<_, _> = merged.pages.iter().cloned().collect();
        struct Made(HashMap<ObjectName, Vec<u8>>);
        impl PageSource for Made {
            fn page(&self, r: &PageRef) -> Result<Arc<Page>, TableError> {
                Ok(Arc::new(Page::decode(&self.0[&r.name], r)?))
            }
        }
        let pack = merged.root.get_pack(&Made(pages), 0).unwrap().unwrap();
        let live = plan.parts[0].len as u64 + plan.parts[2].len as u64;
        assert_eq!((pack.segments, pack.live_bytes), (2, live));
        assert_eq!((pack.name, pack.len), (plan.name, plan.bytes()));
    }

    #[test]
    fn a_plan_that_contradicts_its_commit_is_refused() {
        let check = |what: &str, spoil: fn(&mut VolumeCommit, &mut Vec<PackPlan>)| {
            let (base, mut c, plan) = with_pack();
            let mut plans = vec![plan];
            spoil(&mut c, &mut plans);
            let e = manifest_from_state(&base, &c, &plans).expect_err(what);
            assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{what}: {e}");
        };
        check("another generation", |_, p| p[0].name.gen = 9);
        check("another epoch", |_, p| p[0].name.epoch += 1);
        check("not added", |_, p| p[0].parts[2].segno = 10);
        check("an old segment", |_, p| p[0].parts[0].segno = 3);
        check("not added any more", |c, _| {
            c.delta.added.pop();
            c.totals.in_use -= 1;
        });
        check("longer than allocated", |_, p| {
            p[0].parts[2].len = segment_bytes(2) as u32;
        });
        check("past the end of the pack", |_, p| {
            p[0].parts[0].offset = p[0].bytes();
        });
        check("in two packs", |_, p| {
            let mut other = p[0].clone();
            other.name.n += 1;
            p.push(other);
        });
    }

    /// Every commit writes 10,000 blocks anew that are anywhere in a volume of
    /// 200 GiB. So many pieces never fit into the list of waiting changes, and
    /// still neither the freed blocks that wait nor the manifests get more.
    /// The engine's part is in churnfs-core/tests/commit_delta.rs.
    #[test]
    fn a_steady_load_on_a_large_volume_levels_off() {
        const SEGMENTS: u64 = 100_000;
        const BLOCKS: u64 = 10_000;
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, v) = create_volume(store.clone(), "r", "v", "n", 1 << 40).unwrap();
        change(&mut fs, 0).unwrap();
        v.wait_gc();
        drop((fs, v));
        let keys = VolumeKeys::new("r", "v").unwrap();
        let log = ManifestLog::in_bucket(store.clone(), &keys);
        let last = log.head(0).unwrap().unwrap();
        let mut m = last.next();
        let first = m.next_block / 512;
        let all: Vec<_> = (first..first + SEGMENTS)
            .map(|segno| (segno, at_epoch(1), 512, 512))
            .collect();
        // Any pages will do: the few segments before are not looked at.
        let at = segtable::Stamp {
            epoch: 1,
            gen: m.generation,
            secs: 0,
            n: 0,
        };
        let merged = table(512, &all)
            .merge_to(&NoPages, at, 0, usize::MAX)
            .unwrap();
        for (name, raw) in merged.pages {
            store.put_create(&keys.page(&name), raw).unwrap();
        }
        m.table = Arc::new(merged.root);
        m.next_block = (first + SEGMENTS) * 512;
        m.blocks_in_use = SEGMENTS * 512;
        log.commit(&last, &m).unwrap();

        let (fs, v) = open_volume(store, "r", "v", "n").unwrap();
        drop(fs);
        let sink = Sink(Arc::clone(&v));
        let mut space = state_from_manifest(&m).unwrap().space;
        let mut meta = state_from_manifest(&v.last_manifest()).unwrap().meta;
        let (mut older, mut seen) = (Vec::new(), std::collections::HashSet::new());
        let (mut random, mut sizes) = (1u64, Vec::new());
        for _ in 0..60 {
            let mut freed = Vec::new();
            for _ in 0..BLOCKS {
                space.alloc().unwrap();
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                let b = first * 512 + random % (SEGMENTS * 512);
                if seen.insert(b) {
                    freed.push(b);
                }
            }
            space.seal();
            meta.generation += 1;
            let ranges = |l: &[u64]| churnfs_core::space::ranges_of(l.to_vec()).unwrap();
            meta.deferred_free = [ranges(&freed), ranges(&older)];
            let c = VolumeCommit {
                meta: meta.clone(),
                totals: space.totals(),
                delta: space.take_delta(meta.generation),
            };
            sink.commit(&c).unwrap();
            v.wait_gc();
            let room = sink.room(space.pieces(&meta.deferred_free[0]));
            space.release_last(&mut older, room).unwrap();
            freed.sort_unstable();
            freed.append(&mut older);
            older = freed;
            let m = v.last_manifest();
            assert!(m.table.weight() <= LIST_HARD);
            sizes.push((older.len(), m.encode().len()));
        }
        let (_, bytes) = sizes[20];
        for (w, b) in &sizes[20..] {
            assert!(*w <= BLOCKS as usize, "{w} blocks wait");
            assert!(*b < bytes * 12 / 10, "{b} bytes, {bytes} before");
        }
    }

    /// Such a commit is refused each time, and nothing is lost by it: not
    /// even the copies of a compaction that wait for the next one.
    #[test]
    fn a_refused_commit_forgets_no_copy() {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, v) = create_volume(store, "r", "v", "n", 1 << 20).unwrap();
        change(&mut fs, 0).unwrap();
        let copy = Compaction {
            segno: 0,
            // Not where the segment is, so the copy is of no use.
            old: at_epoch(9),
            name: ObjectName {
                epoch: 1,
                gen: 2,
                n: 0,
            },
            holds: Live::first(1),
        };
        v.gc.compactions.lock().unwrap().push(copy.clone());
        fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        let p = fs.prepare_sync().unwrap().unwrap();
        let mut c = p.volume_commit().unwrap().clone();
        c.totals.in_use += 1;
        let before = v.last_manifest();
        for _ in 0..2 {
            let r = Sink(Arc::clone(&v)).commit(&c);
            assert!(matches!(r, Err(SinkError::Io(_))), "{r:?}");
            assert_eq!(v.gc.compactions.lock().unwrap().len(), 1);
            assert!(v.gc.to_retire.lock().unwrap().is_empty());
        }
        assert_eq!(v.last_manifest(), before);
        // The right one goes through.
        fs.write_sync(&p).unwrap();
        assert!(fs.finish_sync(p).unwrap());
        assert_eq!(v.last_manifest().generation, before.generation + 1);
        assert!(v.gc.compactions.lock().unwrap().is_empty());
        let m = v.last_manifest();
        let mut retired = m.table.tail_records().map(|(_, r)| r.what);
        assert_eq!(retired.next(), Some(copy.object()));
    }

    /// The last manifest of `v` with generation `gen` and table `t`.
    fn set_head(v: &ObjectVolume, gen: u64, t: &TableRoot) {
        let mut m = v.last_manifest();
        (m.generation, m.table) = (gen, Arc::new(t.clone()));
        *v.last.lock().unwrap() = Head::new(m, None);
    }

    /// Each rule for what may be deleted, one after the other.
    #[test]
    fn garbage_waits_for_generations_both_clocks_and_readers() {
        let mem = Arc::new(MemObjectStore::new());
        let store: Arc<dyn Bucket> = mem.clone();
        let (_fs, v) = create_volume(store.clone(), "r", "v", "n", 1 << 20).unwrap();
        // The pass after the first commit would make the calls below return
        // at once.
        v.wait_gc();
        let ten = Duration::from_secs(10);
        v.set_gc_policy(GcPolicy {
            min_delay: ten,
            ..GcPolicy::eager()
        });
        // Segments 1 and 2 died in generation 6, in 2023. The object from
        // which segment 0 was moved is not needed from generation 7 on, and
        // another one not from 8 on.
        let at = at_epoch(1);
        let segments = [(0, at, 9, 9), (1, at, 9, 0), (2, at, 9, 0)];
        let merged = merge(&table(512, &segments), &NoPages, 1, 6);
        for (name, raw) in &merged.pages {
            store.put_create(&v.keys.page(name), raw.clone()).unwrap();
        }
        let mut t = merged.root;
        let gone = |segno| Object::Segment { segno, epoch: 1 };
        t.retire(gone(7), 7, 0).unwrap();
        t.retire(gone(8), 8, gc::now_secs()).unwrap();
        let live = store.put_create(&v.keys.segment(1, 9), vec![1]);
        live.unwrap();
        for segno in [1, 2, 7, 8] {
            store
                .put_create(&v.keys.segment(1, segno), vec![1])
                .unwrap();
        }
        let left = || [1, 2, 7, 8].map(|s| store.get(&v.keys.segment(1, s)).unwrap().is_some());
        let all = [true; 4];
        let hour_ago = Instant::now() - HOUR;
        let known = |t| {
            let gens = (1..20).map(|g| (g, t));
            *v.gc.known.lock().unwrap() = gens.collect();
        };
        let waiting = || *v.gc.waiting.lock().unwrap();

        known(hour_ago);
        set_head(&v, 7, &t);
        v.collect();
        assert_eq!((left(), waiting()), (all, Some(6)), "one generation");
        set_head(&v, 8, &t);
        known(Instant::now());
        v.collect();
        assert_eq!(left(), all, "the monotonic clock");
        known(hour_ago);
        crate::pins::write_pin(store.as_ref(), &v.keys, "reader", 5, HOUR).unwrap();
        v.collect();
        assert_eq!(left(), all, "a reader of generation 5");
        *v.gc.self_pin.lock().unwrap() = Some(5);
        crate::pins::write_pin(store.as_ref(), &v.keys, "reader", 6, HOUR).unwrap();
        v.collect();
        assert_eq!(left(), all, "a compaction that walks generation 5");
        *v.gc.self_pin.lock().unwrap() = None;
        v.collect();
        assert_eq!((left(), waiting()), ([false, false, true, true], Some(7)));
        set_head(&v, 9, &t);
        v.collect();
        assert_eq!(left(), [false, false, true, true], "the reader again");
        crate::pins::remove_pin(store.as_ref(), &v.keys, "reader").unwrap();
        v.collect();
        assert_eq!((left(), waiting()), ([false, false, false, true], Some(8)));
        set_head(&v, 10, &t);
        v.collect();
        assert!(left()[3], "the wall clock");
        assert_eq!(
            *v.gc.dead_done.lock().unwrap(),
            BTreeSet::from([1, 2]),
            "for the next commit"
        );
        assert_eq!(v.gc.retired_done_to.load(Ordering::SeqCst), 1);
        assert!(store.get(&v.keys.segment(1, 9)).unwrap().is_some());

        // Who is not the owner any more deletes nothing.
        t.retire(gone(9), 9, 0).unwrap();
        v.mark_fenced();
        set_head(&v, 30, &t);
        let before = mem.object_keys();
        v.collect();
        assert_eq!(mem.object_keys(), before);
    }

    /// A store that deletes all but some keys, and notes what it was asked.
    struct Picky {
        inner: Arc<MemObjectStore>,
        keep: Mutex<BTreeSet<String>>,
        batches: Mutex<Vec<Vec<String>>>,
    }

    impl Bucket for Picky {
        fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
            self.inner.put_create(key, data)
        }
        fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
            self.inner.get(key)
        }
        fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
            self.inner.get_range(key, start, len)
        }
        fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
            self.inner.list_after(dir, after)
        }
        fn delete(&self, key: &str) -> io::Result<()> {
            panic!("a single delete of {key}");
        }
        fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
            self.inner.put(key, data)
        }
        fn delete_many(&self, keys: &[String]) -> Vec<io::Result<()>> {
            self.batches.lock().unwrap().push(keys.to_vec());
            let keep = self.keep.lock().unwrap();
            let one = |k: &String| match keep.contains(k) {
                true => Err(io::Error::other("kept")),
                false => self.inner.delete(k),
            };
            keys.iter().map(one).collect()
        }
    }

    /// A volume of which the last commit has the segments `dead` as dead,
    /// and those in `retired` in the list of retired objects.
    fn with_garbage(
        bucket: Arc<dyn Bucket>,
        mem: &MemObjectStore,
        dead: std::ops::Range<u64>,
        retired: std::ops::Range<u64>,
    ) -> (Fs, Arc<ObjectVolume>, TableRoot) {
        let (fs, v) = create_volume(bucket, "r", "v", "n", 1 << 20).unwrap();
        v.wait_gc();
        v.set_gc_policy(GcPolicy::eager());
        let segments: Vec<_> = std::iter::once((0, at_epoch(1), 9, 9))
            .chain(dead.clone().map(|segno| (segno, at_epoch(1), 9, 0)))
            .collect();
        let merged = merge(&table(512, &segments), &NoPages, 1, 6);
        for (name, raw) in &merged.pages {
            mem.put_create(&v.keys.page(name), raw.clone()).unwrap();
        }
        let mut t = merged.root;
        for segno in retired.clone() {
            t.retire(Object::Segment { segno, epoch: 1 }, 7, 0).unwrap();
        }
        for segno in dead.chain(retired) {
            mem.put_create(&v.keys.segment(1, segno), vec![1]).unwrap();
        }
        *v.gc.known.lock().unwrap() = vec![(1, Instant::now())];
        set_head(&v, 20, &t);
        (fs, v, t)
    }

    #[test]
    fn thousands_of_dead_segments_go_in_a_few_requests() {
        let mem = Arc::new(MemObjectStore::new());
        let net = Arc::new(FaultBucket::new(mem.clone()));
        let (_fs, v, _) = with_garbage(net.clone(), &mem, 1..3001, 0..0);
        v.collect();
        // But for the live one.
        let mut left = mem.object_keys();
        left.retain(|k| k.contains("/seg/"));
        assert_eq!(left, [v.keys.segment(1, 0)]);
        let calls = [BucketOp::DeleteMany, BucketOp::Delete].map(|op| net.calls(op));
        assert_eq!(calls, [3, 0]);
    }

    /// More than one round: all goes in one call, with a look at the pins
    /// before each round.
    #[test]
    fn a_collector_goes_on_while_there_is_more() {
        let mem = Arc::new(MemObjectStore::new());
        let net = Arc::new(FaultBucket::new(mem.clone()));
        let (_fs, v, t) = with_garbage(net.clone(), &mem, 1..9001, 20_000..25_000);
        let lists = net.calls(BucketOp::List);
        v.collect();
        // But for the live one.
        let mut left = mem.object_keys();
        left.retain(|k| k.contains("/seg/"));
        assert_eq!(left, [v.keys.segment(1, 0)]);
        assert_eq!(net.calls(BucketOp::DeleteMany), 9 + 5);
        assert_eq!(net.calls(BucketOp::List) - lists, 3);
        let done_to = v.gc.retired_done_to.load(Ordering::SeqCst);
        assert_eq!(done_to, t.retired_from() + 5000);
        let stats = v.stats();
        assert_eq!((stats.dead_segments, stats.deletes_pending), (0, 0));
        assert_eq!(*v.gc.waiting.lock().unwrap(), None);
        // There is nothing more to do, and nothing to ask the store.
        v.collect();
        assert_eq!(net.calls(BucketOp::DeleteMany), 9 + 5);
        assert_eq!(net.calls(BucketOp::List) - lists, 3);
    }

    /// Deletes run side by side and some fail. What counts as deleted is
    /// deleted, and of the retired list only what comes before a failure.
    #[test]
    fn a_failed_delete_among_others_is_tried_again() {
        let mem = Arc::new(MemObjectStore::new());
        let store = Arc::new(Picky {
            inner: mem.clone(),
            keep: Mutex::default(),
            batches: Mutex::default(),
        });
        let (_fs, v, t) = with_garbage(store.clone(), &mem, 1..1001, 2001..3001);
        let key = |segno| v.keys.segment(1, segno);
        let left = || -> Vec<u64> {
            let all = mem.object_keys();
            (1..3001).filter(|s| all.contains(&key(*s))).collect()
        };
        let asked = || -> Vec<Vec<u64>> {
            let all = std::mem::take(&mut *store.batches.lock().unwrap());
            let segno = |k: &String| v.keys.parse_segment(k).unwrap().1;
            (all.iter().map(|b| b.iter().map(segno).collect())).collect()
        };
        let done = || {
            let to = v.gc.retired_done_to.load(Ordering::SeqCst);
            let dead = v.gc.dead_done.lock().unwrap().clone();
            (dead.into_iter().collect::<Vec<_>>(), to - t.retired_from())
        };
        let kept = [2, 700, 2003, 2700];
        *store.keep.lock().unwrap() = kept.map(key).into();

        v.collect();
        assert_eq!(asked(), [Vec::from_iter(1..1001), (2001..3001).collect()]);
        assert_eq!(left(), kept);
        let good: Vec<u64> = (1..1001).filter(|s| !kept.contains(s)).collect();
        assert_eq!(done(), (good, 2));
        // Counted once, and all four are in the message.
        assert_eq!(v.stats().gc_errors[Step::Delete as usize], 1);

        // Those two again, and of the list all from the first one on.
        store.keep.lock().unwrap().clear();
        v.collect();
        assert_eq!(asked(), [vec![2, 700], (2003..3001).collect()]);
        assert_eq!(left(), [0; 0]);
        assert_eq!(done(), ((1..1001).collect(), 1000));
        v.collect();
        assert_eq!(asked(), [[0; 0]; 0]);
    }

    /// A store that takes its time to delete, and a file that is overwritten
    /// all the time.
    #[test]
    fn garbage_does_not_pile_up() {
        let mem = Arc::new(MemObjectStore::new());
        let net = Arc::new(FaultBucket::new(mem.clone()));
        let (mut fs, v) = create_volume(net.clone(), "r", "v", "n", 1 << 20).unwrap();
        v.set_gc_policy(GcPolicy {
            orphan_scan_interval: HOUR,
            ..GcPolicy::eager()
        });
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        net.set_delay(BucketOp::DeleteMany, Duration::from_millis(100));
        let garbage = || {
            let keys = mem.object_keys();
            let of = |dir: &str| keys.iter().filter(|k| k.contains(dir)).count();
            of("/seg/") + of("/page/")
        };
        // Each commit leaves a segment and a page or two: about 50 objects
        // in a second.
        for i in 0..120 {
            fs.write(ino, 0, &[i; 4096]).unwrap();
            fs.commit().unwrap();
            std::thread::sleep(Duration::from_millis(40));
        }
        let n = garbage();
        assert!(n < 100, "{n} objects");
        net.heal();
        v.wait_gc();
        fs.check().unwrap();
    }

    /// The deletes of an old list may end when a commit has taken their
    /// records out already.
    #[test]
    fn a_late_worker_drops_nothing_twice() {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, v) = create_volume(store.clone(), "r", "v", "n", 1 << 20).unwrap();
        v.set_gc_policy(GcPolicy {
            orphan_scan_interval: HOUR,
            ..GcPolicy::eager()
        });
        let mut dropped = BTreeSet::new();
        let mut numbers = BTreeSet::new();
        for i in 0..40 {
            change(&mut fs, i).unwrap();
            v.wait_gc();
            dropped.append(&mut v.gc.dead_done.lock().unwrap().clone());
            numbers.insert(v.gc.retired_done_to.load(Ordering::SeqCst));
        }
        for _ in 0..10 {
            fs.commit().unwrap();
            v.wait_gc();
        }
        // Takes out the records of all that was deleted meanwhile.
        change(&mut fs, 50).unwrap();
        v.wait_gc();
        assert!(dropped.len() > 5 && numbers.len() > 5);
        // Across the jump to the next number that is a multiple of 256.
        let from = v.last_manifest().table.retired_from();
        assert!(from >= RETIRED_PER_PAGE, "{from}");
        for (i, number) in numbers.into_iter().enumerate() {
            let before = v.last_manifest().table;
            let gone: Vec<u64> = (dropped.iter().copied())
                .filter(|s| before.locate(v.dev.as_ref(), *s).unwrap().is_none())
                .collect();
            assert!(!gone.is_empty());
            v.gc.dead_done.lock().unwrap().extend(&gone);
            if number > before.retired_from() {
                continue;
            }
            v.gc.retired_done_to.store(number, Ordering::SeqCst);
            change(&mut fs, 100 + i).unwrap();
            let after = v.last_manifest().table;
            assert!(after.retired_from() == before.retired_from());
            let left = v.gc.dead_done.lock().unwrap().clone();
            assert!(gone.iter().all(|s| !left.contains(s)), "forgotten");
            v.wait_gc();
        }
        fs.check().unwrap();
        let audit = gc::audit_segments(&store, &v.keys, &v.last_manifest()).unwrap();
        assert_eq!((audit.missing, audit.unreferenced), (vec![], vec![]));
    }

    /// A bug must not delete live data: a segment that is not dead is never
    /// taken out of the table.
    #[test]
    fn a_live_segment_is_not_dropped() {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, v) = create_volume(store, "r", "v", "n", 1 << 20).unwrap();
        change(&mut fs, 0).unwrap();
        let m = v.last_manifest();
        let end = m.next_block / 512;
        let live = (0..end).find(|s| {
            let e = m.table.get(v.dev.as_ref(), *s).unwrap();
            e.is_some_and(|e| !e.live.is_none())
        });
        v.gc.dead_done.lock().unwrap().insert(live.unwrap());
        for i in 1..3 {
            let e = change(&mut fs, i).unwrap_err().to_string();
            assert!(e.contains("is not dead"), "{e}");
        }
        assert_eq!(v.last_manifest(), m);
        fs.check().unwrap();
    }

    /// A tree that this build does not know, as a later one may add it: the
    /// volume can be read, and is not taken from its owner to write to it.
    #[test]
    fn a_volume_with_an_unknown_tree_is_read_only() {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, v) = create_volume(store.clone(), "r", "v", "n", 4096).unwrap();
        change(&mut fs, 0).unwrap();
        let last = v.last_manifest();
        let mut next = last.next();
        next.roots.more = vec![(tree::DEAD, last.roots.snaps)];
        v.log.commit(&last, &next).unwrap();

        let (ro, m) = open_volume_read_only(store.clone(), "r", "v", None).unwrap();
        assert_eq!(m.roots.more, next.roots.more);
        assert!(ro.lookup(ROOT_INO, b"f0").unwrap().is_some());
        ro.check().unwrap();
        let gen = next.generation;
        for r in [
            open_volume(store.clone(), "r", "v", "m"),
            open_volume_at(store.clone(), "r", "v", "m", gen),
        ] {
            assert!(matches!(r, Err(FsError::IncompatibleFeature(_))));
        }
        assert_eq!(v.log.head(0).unwrap().unwrap().generation, gen);
        // The engine itself refuses too.
        let state = state_from_manifest(&m).unwrap();
        let sink = Some(Arc::new(Sink(Arc::clone(&v))) as Arc<dyn VolumeSink>);
        let r = Fs::open_volume(v.dev.clone(), sink, &state);
        assert!(matches!(r, Err(FsError::IncompatibleFeature(_))));
    }

    #[test]
    fn a_sleeping_machine_does_not_serve() {
        let store = Arc::new(MemObjectStore::new());
        let (_fs, p) = create_volume(store, "r", "v", "p", 4096).unwrap();
        let lease = Confirmed::new(HOUR);
        p.set_lease(Arc::clone(&lease));
        assert!(!p.serving());
        lease.confirm(slept(Stamp::now(), HOUR));
        assert!(!p.serving());
        lease.confirm(Stamp::now());
        assert!(p.serving());
    }

    /// The machine slept while another owner took the volume, committed on
    /// and trimmed the next generation. The create then succeeds.
    #[test]
    fn a_commit_after_a_sleep_is_checked() {
        for asleep in [true, false] {
            let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
            let (mut fs, p) = create_volume(store.clone(), "r", "v", "p", 4096).unwrap();
            change(&mut fs, 0).unwrap();
            assert!(p.check_head().unwrap());
            if asleep {
                let (mut fs2, q) = open_volume(store, "r", "v", "q").unwrap();
                q.set_gc_policy(GcPolicy::eager());
                for i in 1..8 {
                    change(&mut fs2, i).unwrap();
                }
                // Or a pass in the background did it.
                q.wait_gc();
                q.trim_manifests().unwrap();
                let taken = p.last_manifest().generation + 1;
                assert_eq!(q.log.get(taken).unwrap(), None);
            }
            for s in [&p.gc.last_commit, &p.checked] {
                let mut s = s.lock().unwrap();
                *s = slept(*s, HOUR);
            }
            assert_eq!(p.check_head().unwrap(), !asleep);
            let r = change(&mut fs, 9);
            assert_eq!(matches!(r, Err(FsError::Fenced)), asleep, "{r:?}");
        }
    }

    /// A commit that lands when a compaction has set its pin and not yet
    /// looked at the head: the compaction walks what it has pinned.
    #[test]
    fn a_compaction_walks_the_generation_it_pinned() {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, v) = create_volume(store, "r", "v", "n", 1 << 20).unwrap();
        v.set_gc_policy(GcPolicy {
            orphan_scan_interval: HOUR,
            compact_live_percent: 50,
            ..GcPolicy::eager()
        });
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &[1; 100 * 4096]).unwrap();
        fs.commit().unwrap();
        fs.write(ino, 0, &[2; 90 * 4096]).unwrap();
        for i in 0..5 {
            change(&mut fs, i).unwrap();
            v.wait_gc();
        }
        let before = v.head().manifest.generation;
        let fs = Rc::new(RefCell::new(fs));
        let seen = Rc::new(RefCell::new(Vec::new()));
        // Runs at both looks at the head, and commits at the first.
        fn look(v: Arc<ObjectVolume>, seen: Rc<RefCell<Vec<u64>>>, f: Hook) {
            HOOK.set(Some(Box::new(move || {
                seen.borrow_mut()
                    .push(v.gc.self_pin.lock().unwrap().unwrap());
                f();
            })));
        }
        let (v2, seen2, fs2) = (Arc::clone(&v), seen.clone(), fs.clone());
        look(
            Arc::clone(&v),
            seen.clone(),
            Box::new(move || {
                change(&mut fs2.borrow_mut(), 9).unwrap();
                look(v2, seen2, Box::new(|| ()));
            }),
        );
        assert!(v.compact().unwrap() > 0);
        assert_eq!(*seen.borrow(), [before, before + 1]);
        assert_eq!(*v.gc.self_pin.lock().unwrap(), None);
        for c in v.gc.compactions.lock().unwrap().iter() {
            assert_eq!(c.name.gen, before + 1);
        }
        fs.borrow_mut().commit().unwrap();
        let m = v.last_manifest();
        let mut places = (0..m.next_block / 512)
            .filter_map(|segno| m.table.locate(v.dev.as_ref(), segno).unwrap());
        assert!(places.any(|at| matches!(at, Location::Copy(_))));
        assert_eq!(m.copy_from, before + 1);
        fs.borrow().check().unwrap();
    }
}
