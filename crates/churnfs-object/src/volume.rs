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
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

use churnfs_core::engine::{ChangeLog, Fs, FsError};
use churnfs_core::health::missing_object;
use churnfs_core::space::{ranges_of, BumpSpace};
use churnfs_core::store::StoreError;
use churnfs_core::volume::{
    tree, RootState, SinkError, VolumeCommit, VolumeMeta, VolumeSink, VolumeState,
};

use crate::bucket::ETag;
use crate::gc::{self, GcPolicy, Step};
use crate::keys::{VolumeId, VolumeKeys};
use crate::lab;
use crate::liveness::Confirmed;
use crate::local_log::{LocalLog, LogId};
use crate::manifest::{
    entry_key, CommitError, Loss, Manifest, ManifestLog, MarkFate, Numbers, OldEpoch, Roots,
    TakeOver, TreeRoot,
};
use crate::node_log::{MarkState, VolumeLog};
use crate::segment::{segment_bytes, NewPage, PackPlan, SegmentDevice, TableView};
use crate::segtable::{
    self, Change, Entry, Live, Location, Object, ObjectName, PackEntry, Page, TableError,
    LIST_HARD, LIST_SOFT, MERGE_BYTES, RETIRED_PER_PAGE,
};
use crate::Bucket;

mod compact;

pub use compact::compactions_waiting;

/// Highest block number + 1 a segment device accepts. Block numbers
/// are never reused, so this only has to keep byte offsets in range.
pub const VOLUME_BLOCK_LIMIT: u64 = 1 << 50;

pub(crate) const NS_PER_SEC: u64 = 1_000_000_000;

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

pub(crate) fn from_root(r: &RootState) -> TreeRoot {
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
            name_key: m.name_key,
            roots,
            next_inode: m.next_inode,
            next_snap: m.next_snap,
            deferred_free: m.deferred_free.clone(),
            ts_high_water_secs: m.ts_high_water_ns.div_ceil(NS_PER_SEC),
            change_counter: m.change_counter,
            quota_usage: m.quota_usage.clone(),
            snaps: m.snaps,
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
    // What a branch frees of other volumes is in no segment of its table.
    let own_from = table.first_own() * sb;
    let (mut last, mut gone) = (0, 0);
    for r in &c.delta.freed {
        if r.start < last || r.start >= r.end || r.end > end {
            return bad(format!("freed blocks {r:?} out of order"));
        }
        last = r.end;
        gone += r.end.min(own_from).saturating_sub(r.start);
        let (block, len) = (r.start, r.end - r.start);
        table.record(Change::Free { block, len }).map_err(refused)?;
    }
    let (live, apart) = (table.live_blocks(), table.lowest() == table.first_own());
    let mut inherited = 0;
    if let Some(l) = &mut m.lineage {
        if !l.ancestors.is_empty() {
            let Some(left) = l.inherited.checked_sub(gone) else {
                return bad(format!("{gone} of {} inherited blocks freed", l.inherited));
            };
            l.inherited = left;
        }
        inherited = l.inherited;
    }
    if apart && live + inherited != c.totals.in_use {
        return bad(format!(
            "{live} live blocks and {inherited} inherited, {} in use",
            c.totals.in_use
        ));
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
    if !template && meta.name_key != base.name_key {
        return Err(contradiction("another key for the names".into()));
    }
    let mut m = base.clone();
    change_live(&mut m, c, packs)?;
    m.name_key = meta.name_key;
    m.roots = roots_of(meta)?;
    m.generation = meta.generation;
    m.successor = None;
    // That of `base` says what `base` has. [`ObjectVolume::plan`] sets a new one.
    m.log = None;
    m.next_inode = meta.next_inode;
    m.next_snap = meta.next_snap;
    m.snaps = meta.snaps;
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
        let (at, wall) = lab::clocks();
        Self { at, wall }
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
    pub(crate) fn age(&self) -> Duration {
        let now = Self::now();
        let mono = now.at.saturating_duration_since(self.at);
        mono.max(now.wall.duration_since(self.wall).unwrap_or_default())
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

/// How often a check of the log head starts over because a commit of our
/// own went through meanwhile.
const CHECK_TRIES: usize = 8;

/// The [`VolumeSink`] of one owned volume.
pub struct ObjectVolume {
    log: ManifestLog,
    dev: Arc<SegmentDevice>,
    bucket: Arc<dyn Bucket>,
    keys: VolumeKeys,
    vol: VolumeId,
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
    /// Gives the changes to the log of the node. Set once, by
    /// [`Self::attach_log`].
    hook: OnceLock<Arc<VolumeLog>>,
    /// No other lock is taken under it.
    mark: Mutex<MarkState>,
    /// The log with the records from before the takeover, as long as no stored
    /// manifest has what was replayed: [`MarkState::needs_old_records`]. The first
    /// commit drops them, whether the changes go to the log again or not.
    old: Mutex<Option<Arc<LocalLog>>>,
    /// How many changes the opening has replayed.
    replayed: AtomicU64,
    /// The grace period after a loss has ended, and no manifest says so yet.
    end_loss: AtomicBool,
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
    /// The owner before this takeover was this node too.
    was_here: AtomicBool,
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
    /// The generation that a running compaction reads: GC keeps what it
    /// needs, like a reader pin.
    self_pin: Mutex<Option<u64>>,
    /// Objects that may exist and that no commit names or will name: packs of
    /// the compaction that were given up, and unknown ones of earlier epochs.
    /// The next commit retires them. A pack is never both here and in the
    /// queue of `compact`.
    to_retire: Mutex<Vec<Object>>,
    /// Table pages named so far, for a new name each time.
    pages: AtomicU32,
    /// When a committed merge of the segment table was planned.
    last_merge: Mutex<Instant>,
    compact: compact::State,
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
            to_retire: Mutex::new(Vec::new()),
            pages: AtomicU32::new(0),
            last_merge: Mutex::new(now),
            compact: compact::State::new(),
            commits: AtomicU64::new(0),
            commit_errors: AtomicU64::new(0),
            runs: AtomicU64::new(0),
            errors: Default::default(),
            noted: Mutex::default(),
        }
    }

    /// Count a failed step of volume `vol`, and say so once in a while.
    fn failed(&self, vol: VolumeId, step: Step, e: &dyn std::fmt::Display) {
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
        vol: VolumeId,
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
            vol,
            last: Mutex::new(last),
            created: Mutex::new(created),
            pending: Mutex::new(None),
            committing: Mutex::new(()),
            checked: Mutex::new(since),
            gc: Arc::new(GcState::new(head, since)),
            own: Ownership::default(),
            hook: OnceLock::new(),
            mark: Mutex::default(),
            old: Mutex::default(),
            replayed: AtomicU64::new(0),
            end_loss: AtomicBool::new(false),
        }))
    }

    /// Give the changes of `fs`, which is this volume, to the log of this node.
    /// Once, before the volume is served, or later under its write lock. From
    /// then on the next commit that has a change sets the mark.
    pub fn attach_log(&self, fs: &mut Fs, log: Arc<LocalLog>) -> Result<(), FsError> {
        if self.hook.get().is_some() {
            return Err(FsError::Invalid("the volume has a log already".into()));
        }
        let (id, head) = (log.id(), self.head());
        let (volume, epoch) = (head.manifest.uuid, head.manifest.epoch);
        let hook = VolumeLog::new(log, volume, epoch);
        self.set_log(fs, id, Arc::clone(&hook) as Arc<dyn ChangeLog>)?;
        let _ = self.hook.set(hook);
        Ok(())
    }

    fn set_log(&self, fs: &mut Fs, id: LogId, hook: Arc<dyn ChangeLog>) -> Result<(), FsError> {
        fs.set_change_log(hook)?;
        self.mark.lock().unwrap().set_log(id);
        Ok(())
    }

    /// `records` changes were replayed from `log`, which is all that it has: the
    /// volume may be committed, and the first commit drops them from the log.
    pub(crate) fn replay_ended(&self, log: Arc<LocalLog>, records: u64) {
        *self.old.lock().unwrap() = Some(log);
        self.replayed.store(records, Ordering::SeqCst);
        self.mark.lock().unwrap().replayed();
    }

    /// May a crash need the records that the log had of this volume before it was
    /// opened? Until a commit with all of them is stored.
    pub fn needs_old_records(&self) -> bool {
        self.mark.lock().unwrap().needs_old_records()
    }

    /// How many changes the opening has replayed from the log of this node.
    pub fn replayed(&self) -> u64 {
        self.replayed.load(Ordering::SeqCst)
    }

    /// For tests: the commits of `fs` set the mark of a log that does not exist.
    #[doc(hidden)]
    pub fn debug_set_mark(&self, fs: &mut Fs, log: LogId) -> Result<(), FsError> {
        struct Nowhere;
        impl ChangeLog for Nowhere {
            fn record(&self, _: u64, _: &[u8], _: &[u8]) {}
            fn barrier(&self, _: u64) {}
        }
        self.set_log(fs, log, Arc::new(Nowhere))
    }

    /// Has every manifest that may be the newest the mark of the log of this
    /// node, with our epoch? Without that a change must not be confirmed from
    /// the log. It does not say that the volume is still ours: ask
    /// [`Self::serving`] as well.
    pub fn mark_holds(&self) -> bool {
        self.mark.lock().unwrap().holds()
    }

    /// The log confirms nothing more from now on, and the first commit that has
    /// every change up to now clears the mark. Call it under the write lock of
    /// `fs`.
    pub fn unmark(&self, fs: &Fs) {
        self.mark.lock().unwrap().unmark(fs.last_seq());
    }

    /// There are new changes: after [`Self::unmark`], commits set the mark again,
    /// and once one is stored the log may confirm.
    pub fn mark_again(&self) {
        self.mark.lock().unwrap().mark_again();
    }

    /// What gives the changes to the log of this node, if there is one.
    pub fn log(&self) -> Option<&Arc<VolumeLog>> {
        self.hook.get()
    }

    /// Is the next commit to clear the mark? See [`Self::unmark`].
    pub fn mark_clears(&self) -> bool {
        self.mark.lock().unwrap().clears()
    }

    /// Does the newest manifest have a mark?
    pub fn is_marked(&self) -> bool {
        self.head().manifest.log.is_some()
    }

    /// The last change that the log did not get, or 0: [`VolumeLog::last_barrier`].
    pub fn last_barrier(&self) -> u64 {
        self.hook.get().map_or(0, |hook| hook.last_barrier())
    }

    /// What a takeover of this volume may have lost, by the newest manifest.
    pub fn loss(&self) -> Option<Loss> {
        self.head().manifest.loss.clone()
    }

    /// A complete grace period has ended since the loss. The next commit says
    /// so; there is one also if nothing else has changed.
    pub fn end_loss(&self) {
        self.end_loss.store(true, Ordering::SeqCst);
    }

    /// Does the newest manifest say something of the log that one more commit
    /// has to take back?
    fn log_wants_commit(&self, newest: &Manifest) -> bool {
        let open = newest.loss.as_ref().is_some_and(|l| l.open);
        (open && self.end_loss.load(Ordering::SeqCst))
            || (newest.log.is_some() && self.mark.lock().unwrap().wants_commit())
    }

    /// The volume's id, which its directory under the root has as its name.
    pub fn vol_id(&self) -> VolumeId {
        self.vol
    }

    /// True once this node learned that another owner took the volume
    /// over (a commit found a newer generation), or that its session is over.
    pub fn is_fenced(&self) -> bool {
        self.own.fenced.load(Ordering::SeqCst)
    }

    pub(crate) fn mark_fenced(&self) {
        if !self.own.fenced.swap(true, Ordering::SeqCst) {
            self.tell_lease();
        }
    }

    /// Tell the lease that this volume is fenced.
    fn tell_lease(&self) {
        let lease = self.own.lease.lock().unwrap().clone();
        if let Some(lease) = lease {
            lease.lost(self.vol);
        }
    }

    /// Bound stale reads (design "Ownership and fencing"): serve only as long
    /// as `lease` holds. Without one (the default) serve until fenced.
    pub(crate) fn set_lease(&self, lease: Arc<Confirmed>) {
        *self.own.lease.lock().unwrap() = Some(lease);
        // It may have been fenced before there was anybody to tell.
        if self.is_fenced() {
            self.tell_lease();
        }
    }

    /// Did this node have the volume before it was taken over here, maybe with
    /// another session? Then clients may have files there.
    pub fn was_here(&self) -> bool {
        self.own.was_here.load(Ordering::SeqCst)
    }

    pub(crate) fn set_was_here(&self) {
        self.own.was_here.store(true, Ordering::SeqCst);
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

    /// Has a planned move begun that is neither done nor given up?
    pub fn is_moving(&self) -> bool {
        !self.handed_off() && self.own.handoff.lock().unwrap().is_some()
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
        if let Some(found) = log.tag(gen + 1)? {
            let Some(p) = pending else {
                return Ok(false);
            };
            if !self.is_same(&p.manifest, &p.etag, Some(found))? {
                return Ok(false);
            }
            // Ours, its reply was lost or is under way. Another owner may
            // have followed it.
            if log.tag(gen + 2)?.is_some() {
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
        found: Option<ETag>,
    ) -> io::Result<bool> {
        let gen = ours.generation;
        if found.is_none() {
            return Ok(false);
        }
        if *known.lock().unwrap() == found {
            return Ok(true);
        }
        match self.log.get_tagged(gen)? {
            Some((m, tag)) if m == *ours => {
                *known.lock().unwrap() = Some(tag);
                Ok(true)
            }
            _ => Ok(false),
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
        self.gc.compact.look_again();
    }

    /// Wait for the background work started so far, and for what that starts.
    pub fn wait_gc(&self) {
        loop {
            let workers = std::mem::take(&mut *self.gc.workers.lock().unwrap());
            if workers.is_empty() {
                if self.gc.compact.at_rest() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(1));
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
            self.gc.failed(self.vol, step, e);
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
            let dir = keys.cpack_dir(old.epoch);
            // Sorts before every pack of that generation.
            let after = format!("{dir}/{:016x}", old.copy_from);
            for k in self.bucket.list_after(&dir, Some(&after))? {
                let name = keys.parse_pack(&k);
                let Some(name) = name.filter(|n| n.epoch as u64 == old.epoch) else {
                    continue;
                };
                if !self.is_pack_in_use(table, &name)? {
                    // Perhaps it was committed and replaced since, and a
                    // reader still needs it.
                    let what = Object::Pack(name);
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
    /// running compaction reads.
    fn effective_pin(&self, readers: Option<u64>) -> Option<u64> {
        let own = *self.gc.self_pin.lock().unwrap();
        match (readers, own) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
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
    fn housekeep(self: &Arc<Self>) {
        // The next owner does it. What this one uploaded now, nobody would
        // look for after the settling time.
        if self.is_fenced() || self.handed_off() {
            return;
        }
        self.gc.runs.fetch_add(1, Ordering::Relaxed);
        let failed = |step, e: &dyn std::fmt::Display| self.gc.failed(self.vol, step, e);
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
        self.compact_after_failure();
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
        if !self.mark.lock().unwrap().may_commit() {
            return Err(io::Error::other("the log was not replayed yet"));
        }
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
        // done, and a compaction queues its pack before it drops its pin.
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
        let to_retire = self.gc.to_retire.lock().unwrap().clone();
        let waiting = self.gc.compact.queue.lock().unwrap().clone();

        let table = Arc::make_mut(&mut next.table);
        let compactions = self.take_packs(table, &waiting, (generation, now))?;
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
        // A pack of a lower generation is in this manifest: a compaction that
        // begins later reads `last` or a newer generation, and those that
        // have to wait for another commit are counted.
        let oldest = self.gc.compact.oldest_waiting(&compactions);
        let oldest = oldest.into_iter().chain(walking).min();
        next.copy_from = last.generation.min(oldest.unwrap_or(u64::MAX));
        // Another plan for this generation, if this one is given up, must
        // not use the names again.
        self.gc
            .pages
            .fetch_add(pages.len() as u32, Ordering::Relaxed);
        if self.end_loss.load(Ordering::SeqCst) {
            if let Some(loss) = &mut next.loss {
                loss.open = false;
            }
        }
        // Last, since nothing can fail after it.
        (self.mark.lock().unwrap()).plan(&mut next, c.seq, c.staged_secs);
        Ok(Pending {
            since: Stamp::now(),
            commit: c.clone(),
            manifest: next,
            etag: Mutex::new(None),
            pages,
            used: Used {
                to_retire: to_retire.into_iter().collect(),
                compactions,
                dead,
                dead_packs,
                merged: merges,
            },
        })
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
        // In every stage, and no change can come between it and the rest.
        if let Some(log) = self.0.hook.get() {
            log.staged();
        }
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
        if me.log_wants_commit(&me.head().manifest) {
            return true;
        }
        let policy = me.gc_policy();
        if me.gc.last_commit.lock().unwrap().at.elapsed() < policy.idle_commit_interval {
            return false;
        }
        let gc = &me.gc;
        let head = me.head();
        let table = &head.manifest.table;
        if deferred_pending
            || !gc.compact.queue.lock().unwrap().is_empty()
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
            let (gen, epoch, uuid) = (next.generation, next.epoch, next.uuid);
            let open = next.loss.as_ref().is_some_and(|l| l.open);
            let marked = next.log.is_some();
            *me.last.lock().unwrap() = Head::new(next, Some(etag));
            *me.created.lock().unwrap() = true;
            *me.pending.lock().unwrap() = None;
            me.mark.lock().unwrap().stored(marked);
            if !open {
                me.end_loss.store(false, Ordering::SeqCst);
            }
            let (old, seq) = (me.old.lock().unwrap().take(), c.seq.unwrap_or(0));
            match (me.hook.get(), old) {
                (Some(hook), _) => hook.stored(epoch, seq),
                (None, Some(log)) => log.committed(uuid, epoch, seq),
                (None, None) => {}
            }
            *me.gc.last_commit.lock().unwrap() = p.since;
            me.gc.known.lock().unwrap().push((gen, Instant::now()));
            let (gc, used) = (&me.gc, &p.used);
            (gc.to_retire.lock().unwrap()).retain(|o| !used.to_retire.contains(o));
            (gc.compact.queue.lock().unwrap()).retain(|c| !used.compactions.contains(&c.name));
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
            let freed: u64 = c.delta.freed.iter().map(|r| r.end - r.start).sum();
            let written: u64 = c.delta.added.iter().map(|a| a.held as u64).sum();
            let bytes = churnfs_core::BLOCK_SIZE as u64;
            gc.compact.committed(freed * bytes, written * bytes);
        }
        me.start_collector();
        me.compact_if_due();
        me.maybe_housekeep();
        Ok(())
    }
}

fn keys_for(root: &str, vol_id: VolumeId) -> Result<VolumeKeys, FsError> {
    VolumeKeys::new(root, vol_id).map_err(io_err)
}

/// The epochs under which the volume has segments, packs or table
/// pages (of a create that crashed before its manifest).
fn upload_epochs(bucket: &dyn Bucket, keys: &VolumeKeys) -> io::Result<BTreeSet<u64>> {
    let mut epochs = BTreeSet::new();
    for dir in keys.data_dirs() {
        for key in bucket.list_after(&dir, None)? {
            let epoch = key[dir.len() + 1..].split('/').next();
            epochs.extend(epoch.and_then(|e| u64::from_str_radix(e, 16).ok()));
        }
    }
    Ok(epochs)
}

/// Create volume `vol_id` under `root`, owned by `node_id`, with room
/// for `logical_size_blocks` blocks in use. The ID is a new one
/// ([`VolumeId::random`]), or one that is written down already for a volume
/// whose create did not end. It has no name yet ([`crate::names`]). Fails with
/// [`FsError::AlreadyExists`] if the volume exists, or
/// [`FsError::Fenced`] if another node created it concurrently.
pub fn create_volume(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: VolumeId,
    node_id: &str,
    logical_size_blocks: u64,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    let keys = VolumeKeys::new(root, vol_id).map_err(io_err)?;
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    if log.head(0).map_err(io_err)?.is_some() {
        return Err(FsError::AlreadyExists);
    }
    let mut genesis = Manifest::genesis(vol_id, node_id, logical_size_blocks);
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
/// this process to stop serving. A server uses [`open_volume_as`]. An error if
/// the log of a node may hold newer changes: a tool does not decide that they
/// are lost.
pub fn open_volume(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: VolumeId,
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
    vol_id: VolumeId,
    node_id: &str,
    gen: u64,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    open_volume_as(bucket, root, vol_id, node_id, 0, Some(gen))
}

/// [`open_volume`], or [`open_volume_at`] with a generation, for the process
/// `session` of the node ([`crate::NodeLease::session`]). The log of this node is
/// not asked: a server opens its volumes with [`crate::acquire_volume`].
pub fn open_volume_as(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: VolumeId,
    node_id: &str,
    session: u64,
    gen: Option<u64>,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    let fate = |head: &Manifest| match session {
        0 => MarkFate::none_of(head),
        _ => MarkFate::without_log(head, node_id),
    };
    let from = gen.map_or(Base::Newest, Base::OrAgain);
    open_volume_with(bucket, root, vol_id, (node_id, session), from, fate)
}

/// From which manifest a volume is taken over.
pub(crate) enum Base {
    Newest,
    /// This generation, if it is the newest.
    Only(u64),
    /// The same, or a takeover from it is repeated: if the next generation has the same
    /// bytes as ours, it counts as ours.
    OrAgain(u64),
}

/// [`open_volume_as`] for the process `(owner, session)`. `fate` is asked for
/// exactly the manifest that is followed, before anything is written.
pub(crate) fn open_volume_with(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: VolumeId,
    (owner, session): (&str, u64),
    from: Base,
    fate: impl FnOnce(&Manifest) -> io::Result<MarkFate>,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    // Before the look at the head: once this is long ago, the generation
    // after it may have been used and trimmed.
    let since = Stamp::now();
    let keys = VolumeKeys::new(root, vol_id).map_err(io_err)?;
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    let head = log.head(0).map_err(io_err)?.ok_or(FsError::NotFound)?;
    let (gen, newest) = match from {
        Base::Newest => (None, u64::MAX),
        Base::Only(g) => (Some(g), g),
        // `g + 1` was taken, and may be trimmed by now, if there is a later one.
        Base::OrAgain(g) => (Some(g), g + 1),
    };
    if head.generation > newest {
        return Err(FsError::Fenced);
    }
    // Said clearly, and before the volume is taken from its owner.
    if !head.writable && gen.is_none_or(|g| g == head.generation) {
        return Err(wrong_format());
    }
    if session != 0 {
        not_a_branch(&head)?;
    }
    let how = |head: &Manifest| {
        Ok(TakeOver {
            owner,
            session,
            numbers: Numbers::Skip,
            mark: fate(head)?,
        })
    };
    // With the ETag the first check of the log need not read the manifest.
    let (m, etag) = match gen {
        None => log.take_over_tagged(how),
        Some(g) => log.take_over_at(g, how),
    }
    .map_err(commit_err)?;
    let dev = Arc::new(
        SegmentDevice::for_manifest(Arc::clone(&bucket), keys, &m, VOLUME_BLOCK_LIMIT)
            .map_err(io_err)?,
    );
    let state = state_from_manifest(&m).map_err(io_err)?;
    let needs_replay = m.log.is_some();
    let sink = ObjectVolume::new(
        log,
        Arc::clone(&dev),
        Arc::clone(&bucket),
        root,
        vol_id,
        Head::new(m, Some(etag)),
        true,
        since,
    )?;
    if needs_replay {
        sink.mark.lock().unwrap().needs_replay();
    }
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

/// A server does not open a branch yet: its reads would fail once its parent
/// moved a segment or replaced a page of its table (item V4.4 of
/// `docs/plan.md`).
pub(crate) fn not_a_branch(m: &Manifest) -> Result<(), FsError> {
    match m.ancestors().is_empty() {
        true => Ok(()),
        false => Err(FsError::IncompatibleFeature(format!(
            "volume {} is a branch of another one, which this build does not serve (item V4.4 \
             of the plan)",
            m.volume()
        ))),
    }
}

/// Make `id` a branch of snapshot `snap` of volume `parent`, for tests: nothing
/// keeps the snapshot for it. `blocks`: its size, if not that of the parent.
/// Fails with [`FsError::AlreadyExists`] if the volume exists and was not made
/// by the same call.
#[doc(hidden)]
pub fn debug_create_branch(
    bucket: Arc<dyn Bucket>,
    root: &str,
    parent: VolumeId,
    snap: u64,
    id: VolumeId,
    node: &str,
    blocks: Option<u64>,
) -> Result<Manifest, FsError> {
    let keys = VolumeKeys::new(root, id).map_err(io_err)?;
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    // Manifest 1 of an older volume may be trimmed.
    let head = log.head(0).map_err(io_err)?;
    if head.is_some_and(|m| m.generation > 1) {
        return Err(FsError::AlreadyExists);
    }
    let start = || {
        let (fs, m) = open_volume_read_only(Arc::clone(&bucket), root, parent, None)?;
        Ok::<_, FsError>((fs.snapshot_start(snap)?, m))
    };
    let mut found = start();
    for _ in 1..8 {
        // The parent went on and deleted what this generation has.
        let gone = |e: &FsError| match e {
            FsError::Store(StoreError::Io(e)) => missing_object(e).is_some(),
            _ => false,
        };
        if !found.as_ref().is_err_and(gone) {
            break;
        }
        found = start();
    }
    let (start, of) = found?;
    let entry = entry_key(snap, 0);
    let m = Manifest::branch_of(&of, entry, &start, id, node, 0, blocks);
    let m = m.map_err(FsError::Invalid)?;
    match log.create(&m) {
        Ok(()) => Ok(m),
        Err(CommitError::Fenced) => Err(FsError::AlreadyExists),
        Err(e) => Err(commit_err(e)),
    }
}

/// Open a committed generation of `vol_id` read-only: the newest one,
/// or `generation`. Takes no ownership and writes nothing.
pub fn open_volume_read_only(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: VolumeId,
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
    /// The age of the oldest change that the log of this node got and the bucket
    /// does not have, and the bytes of all of them in the log. 0 without a log.
    pub unsaved_for: Duration,
    pub unsaved_bytes: u64,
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
        let (unsaved_for, unsaved_bytes) = self.hook.get().map(|l| l.waiting()).unwrap_or_default();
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
            unsaved_for,
            unsaved_bytes,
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
    use crate::keys::test_id;
    use crate::segment::PackPart;
    use crate::segtable::testing::{at_epoch, merge, table, NoPages};
    use crate::segtable::{PageRef, PageSource, TableRoot};
    use crate::{BucketOp, FaultBucket, MemObjectStore};
    use churnfs_core::engine::ROOT_INO;
    use churnfs_core::space::{AddedSegment, BlockUse, SpaceDelta, SpaceTotals};
    use std::cell::RefCell;
    use std::ops::Range;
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
        for first in 1.. {
            let store = Arc::new(MemObjectStore::new());
            let (mut fs, sink) =
                create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 16).unwrap();
            for i in 0..200 {
                let name = format!("f{i}");
                let f = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
                fs.write(f, 0, &[1; 100]).unwrap();
            }
            fs.commit().unwrap();
            sink.wait_gc();
            drop((fs, sink));
            let net = Arc::new(FaultBucket::new(store));
            let (mut fs, sink) = open_volume(net.clone(), "r", test_id("v"), "n1").unwrap();
            sink.wait_gc();
            sink.device().set_cache_segments(0);
            fs.set_node_cache_cap(1);
            let failed = Arc::new(AtomicBool::new(false));
            let seen = Arc::clone(&failed);
            fs.set_on_failed(Arc::new(move |_: &str| seen.store(true, Ordering::SeqCst)));

            for n in first..first + 100 {
                net.fail_nth(BucketOp::SegmentRead, "", n, Fault::Before);
            }
            let gets = net.calls(BucketOp::SegmentRead);
            let change = std::thread::spawn(move || (fs.unlink(ROOT_INO, b"f7").is_err(), fs));
            while net.calls(BucketOp::SegmentRead) < gets + first as u64 + 1
                && !change.is_finished()
            {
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
        let mut m = Manifest::genesis(test_id("v"), "n", 1 << 20);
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
            seq: None,
            staged_secs: 0,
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
        let genesis = Manifest::genesis(test_id("v"), "n", 1 << 20);
        let mut c = good.clone();
        c.delta.freed.clear();
        c.totals.in_use = 20;
        check("generation 8 of a new volume", &c);
        c.meta.generation = 1;
        manifest_from_state(&genesis, &c, &[]).unwrap();
    }

    /// What a branch frees below its first own segment lowers the number of
    /// inherited blocks, what it frees above does not, and a range may be on
    /// both sides.
    #[test]
    fn freed_inherited_blocks_lower_the_counter() {
        use crate::manifest::{entry_key, Ancestor, Lineage};
        // Segments 0 to 2 are of the parent, which has 100 blocks for us.
        let (mut base, mut c) = base_and_commit();
        let node = TreeRoot {
            live_nodes: 1,
            ..TreeRoot::default()
        };
        for r in [
            &mut base.roots.inodes,
            &mut base.roots.dirs,
            &mut base.roots.extents,
        ] {
            *r = node;
        }
        let volume = [1; 16];
        base.lineage = Some(Lineage {
            inherited: 100,
            ancestors: vec![Ancestor { volume, end: 3 }],
            entry: entry_key(1, 0),
        });
        let mut t = TableRoot::new(512, 3);
        let (segno, held, live) = (3, 512, Live::first(10));
        let (at, dead) = (at_epoch(1), None);
        let entry = Entry {
            held,
            live,
            at,
            dead,
        };
        t.record(Change::Add { segno, entry }).unwrap();
        base.table = Arc::new(t);
        base.blocks_in_use = 110;
        base.validate().unwrap();
        c.meta.roots = state_from_manifest(&base).unwrap().meta.roots;
        let own = 20 + 10;
        let mut freed = |ranges: &[Range<u64>], in_use| {
            c.delta.freed = ranges.to_vec();
            c.totals.in_use = in_use;
            let m = manifest_from_state(&base, &c, &[])?;
            m.validate().unwrap();
            m.check_follows(&base).unwrap();
            Ok::<_, io::Error>((m.inherited(), m.table.live_blocks()))
        };
        let start = 3 * 512;
        assert_eq!(freed(&[], 130).unwrap(), (100, own));
        assert_eq!(freed(&[7..9, 600..601], 127).unwrap(), (97, own));
        let above = start + 2..start + 6;
        assert_eq!(freed(&[above], 126).unwrap(), (100, own - 4));
        let across = start - 2..start + 3;
        assert_eq!(freed(&[5..6, across], 124).unwrap(), (97, own - 3));
        assert_eq!(freed(&[0..100], 30).unwrap(), (0, own));
        // More than it had, and a wrong sum.
        for (ranges, in_use) in [(0..101, 29), (0..1, 130), (0..1, 128)] {
            let e = freed(std::slice::from_ref(&ranges), in_use).unwrap_err();
            assert!(e.to_string().contains("contradicts"), "{ranges:?}: {e}");
        }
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
        let (mut fs, v) = create_volume(store.clone(), "r", test_id("v"), "n", 1 << 40).unwrap();
        change(&mut fs, 0).unwrap();
        v.wait_gc();
        drop((fs, v));
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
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

        let (fs, v) = open_volume(store, "r", test_id("v"), "n").unwrap();
        drop(fs);
        let sink = Sink(Arc::clone(&v));
        let mut space = state_from_manifest(&m).unwrap().space;
        let mut meta = state_from_manifest(&v.last_manifest()).unwrap().meta;
        let (mut older, mut seen) = (Vec::new(), std::collections::HashSet::new());
        let (mut random, mut sizes) = (1u64, Vec::new());
        for _ in 0..60 {
            let mut freed = Vec::new();
            for _ in 0..BLOCKS {
                space.alloc(BlockUse::Data).unwrap();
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
                seq: None,
                staged_secs: 0,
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

    /// A pack of the compaction of generation `gen`, with one block of each of
    /// these segments. It is not stored.
    fn compacted(gen: u64, n: u32, parts: &[(u64, Location)]) -> Arc<compact::Compaction> {
        let n = ObjectName::COMPACTION + n;
        let parts: Vec<_> = (parts.iter().zip(0..))
            .map(|(&(segno, old), i)| compact::Part {
                segno,
                old,
                holds: Live::first(512),
                offset: i * 4200,
                len: 4200,
            })
            .collect();
        Arc::new(compact::Compaction {
            name: ObjectName { epoch: 1, gen, n },
            len: parts.len() as u64 * 4200,
            parts,
        })
    }

    /// A pack that finds no room in the list of changes waits for another
    /// commit. Its pin is gone, so the manifest itself has to say from which
    /// generation on packs are not accounted for.
    #[test]
    fn a_pack_that_has_to_wait_is_searched_for() {
        const SEGMENTS: u64 = 114;
        const PIECES: u64 = 28_660;
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (fs, v) = create_volume(store.clone(), "r", test_id("v"), "n", 1 << 20).unwrap();
        v.wait_gc();
        drop(fs);
        let at = at_epoch(1);
        let all: Vec<_> = (0..SEGMENTS).map(|segno| (segno, at, 512, 512)).collect();
        let mut m = v.last_manifest();
        let merged = merge(&table(512, &all), &NoPages, 1, 3);
        for (name, raw) in &merged.pages {
            store.put_create(&v.keys.page(name), raw.clone()).unwrap();
        }
        (m.generation, m.table) = (9, Arc::new(merged.root));
        m.next_block = SEGMENTS * 512;
        m.blocks_in_use = m.next_block;
        v.dev.set_table(TableView::of(&m));
        *v.last.lock().unwrap() = Head::new(m.clone(), None);

        let state = state_from_manifest(&m).unwrap();
        let (mut meta, mut totals) = (state.meta, state.space.totals());
        meta.generation += 1;
        totals.in_use -= PIECES;
        // Every other block of all but the last two segments.
        let freed = (0..PIECES).map(|i| i * 2..i * 2 + 1).collect();
        let delta = SpaceDelta {
            added: Vec::new(),
            freed,
        };
        let c = VolumeCommit {
            meta,
            totals,
            delta,
            seq: None,
            staged_secs: 0,
        };
        let packs = [
            compacted(8, 0, &[(112, at)]),
            compacted(6, 1, &[(113, at)]),
            compacted(7, 2, &[(113, at_epoch(5))]),
        ];
        *v.gc.compact.queue.lock().unwrap() = packs.to_vec();
        let p = v.plan(&c).unwrap();
        // The second does not fit, and the third waits its turn.
        assert_eq!(p.used.compactions, HashSet::from([packs[0].name]));
        assert_eq!(p.manifest.copy_from, 6);
        assert_eq!(v.gc.compact.oldest_waiting(&HashSet::new()), Some(6));

        // With room all go, and the last one is of no use. Neither is one
        // that lacks a live block.
        let mut short = Arc::into_inner(compacted(8, 3, &[(111, at)])).unwrap();
        short.parts[0].holds = Live::first(511);
        let packs = [&packs[..], &[Arc::new(short)]].concat();
        *v.gc.compact.queue.lock().unwrap() = packs.clone();
        let none = VolumeCommit {
            delta: SpaceDelta::default(),
            totals: state.space.totals(),
            ..c
        };
        let p = v.plan(&none).unwrap();
        assert_eq!(p.used.compactions, packs.iter().map(|p| p.name).collect());
        assert_eq!(p.manifest.copy_from, 9);
        let table = &p.manifest.table;
        let retired: Vec<_> = table.tail_records().map(|(_, r)| r.what).collect();
        assert_eq!(retired, [2, 3].map(|i| Object::Pack(packs[i].name)));
        for (i, segno) in [(0, 112), (1, 113)] {
            let at = table.locate(v.dev.as_ref(), segno).unwrap().unwrap();
            assert!(matches!(at, Location::Pack { name, .. } if name == packs[i].name));
        }
    }

    /// Sparse segments for which there is no credit stay, and the volume does
    /// not look for them again and again. Changes earn the credit for them.
    #[test]
    fn without_credit_a_volume_rests() {
        let store = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
        let (mut fs, v) = create_volume(store.clone(), "r", test_id("v"), "n", 1 << 20).unwrap();
        v.wait_gc();
        let compact = |percent| {
            v.set_gc_policy(GcPolicy {
                orphan_scan_interval: HOUR,
                compact_live_percent: percent,
                compact_after: 0,
                ..GcPolicy::eager()
            })
        };
        // Not yet: a commit earns credit, which could be spent at once.
        compact(0);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &[1; 100 * 4096]).unwrap();
        fs.commit().unwrap();
        v.wait_gc();
        for i in 0..8 {
            if i == 1 {
                fs.write(ino, 0, &[2; 70 * 4096]).unwrap();
            }
            fs.mark_txg_dirty();
            fs.commit().unwrap();
            v.wait_gc();
        }
        v.gc.compact.set_credit(0);
        compact(50);
        v.compact_if_due();
        v.wait_gc();
        let sums = v.last_manifest().table.segment_sums();
        assert!(sums.sparsest.is_some_and(|s| s <= 500), "{sums:?}");
        assert!(v.gc.compact.queue.lock().unwrap().is_empty());
        let gets = || store.calls(BucketOp::Get) + store.calls(BucketOp::GetRange);
        let before = gets();
        for _ in 0..50 {
            fs.commit().unwrap();
            v.compact_if_due();
            assert!(v.gc.compact.at_rest(), "it looks again");
            v.housekeep();
            v.wait_gc();
        }
        assert_eq!(gets(), before);
        assert_eq!(v.compact().unwrap(), 0);

        let packs = || v.last_manifest().table.pack_sums().entries;
        for i in 0..50 {
            change(&mut fs, i).unwrap();
            v.wait_gc();
            if packs() > 0 {
                break;
            }
        }
        assert!(packs() > 0, "nothing was compacted");
        fs.check().unwrap();
    }

    /// A commit is sent again and again as it was planned, so a clock that is
    /// set back must not make a manifest that is refused.
    #[test]
    fn a_clock_that_is_set_back_stops_no_commit() {
        let store = Arc::new(MemObjectStore::new());
        let (mut fs, v) = create_volume(store, "r", test_id("v"), "n", 1 << 20).unwrap();
        v.debug_set_mark(&mut fs, [7; 16]).unwrap();
        change(&mut fs, 0).unwrap();
        v.wait_gc();
        let sink = Sink(Arc::clone(&v));
        for (seq, secs) in [(1, 5000), (2, 4000), (2, 1)] {
            let state = state_from_manifest(&v.last_manifest()).unwrap();
            let mut meta = state.meta;
            meta.generation += 1;
            sink.commit(&VolumeCommit {
                meta,
                totals: state.space.totals(),
                delta: SpaceDelta::default(),
                seq: Some(seq),
                staged_secs: secs,
            })
            .unwrap();
            assert_eq!(v.last_manifest().log.unwrap().time, secs);
            v.wait_gc();
        }
    }

    /// Neither the mark nor a loss that is over wakes a volume: no request,
    /// however often it is asked and with everything due at once.
    #[test]
    fn a_mark_and_a_loss_cost_nothing_at_rest() {
        use BucketOp::{Delete, DeleteMany, Get, GetRange, List, Put, PutCreate};
        for with_mark in [true, false] {
            let store = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
            let (mut fs, mut v) =
                create_volume(store.clone(), "r", test_id("v"), "n", 1 << 20).unwrap();
            v.set_gc_policy(GcPolicy::eager());
            v.debug_set_mark(&mut fs, [7; 16]).unwrap();
            change(&mut fs, 0).unwrap();
            if !with_mark {
                v.wait_gc();
                let fate = |m: &Manifest| MarkFate::without_log(m, "m");
                let (id, me) = (test_id("v"), ("m", 0));
                (fs, v) = open_volume_with(store.clone(), "r", id, me, Base::Newest, fate).unwrap();
                v.set_gc_policy(GcPolicy::eager());
                assert!(v.loss().unwrap().open);
                v.end_loss();
            }
            for _ in 0..20 {
                fs.commit().unwrap();
                v.housekeep();
                v.wait_gc();
            }
            let m = v.last_manifest();
            assert_eq!(m.log.is_some(), with_mark);
            assert_eq!(m.loss.map(|l| l.open), (!with_mark).then_some(false));
            let ops = [Get, GetRange, List, PutCreate, Put, Delete, DeleteMany];
            let requests = || ops.map(|op| store.calls(op));
            let before = requests();
            for _ in 0..100 {
                fs.commit().unwrap();
                v.housekeep();
                v.wait_gc();
            }
            assert_eq!(requests(), before);
        }
    }

    /// The takeover has kept the mark of the owner before. A commit that came before
    /// the replay would take it away, and what only the log has with it.
    #[test]
    fn no_commit_before_the_end_of_the_replay() {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, v) = create_volume(store.clone(), "r", test_id("v"), "n", 1 << 20).unwrap();
        v.debug_set_mark(&mut fs, [7; 16]).unwrap();
        change(&mut fs, 0).unwrap();
        let mark = v.last_manifest().log.unwrap();
        v.wait_gc();
        let keep = |_: &Manifest| Ok(MarkFate::Keep);
        let (mut fs, v) =
            open_volume_with(store, "r", test_id("v"), ("n", 1), Base::Newest, keep).unwrap();
        let taken = v.last_manifest();
        assert_eq!(taken.log, Some(mark));
        for n in 1..3 {
            let e = change(&mut fs, n).unwrap_err().to_string();
            assert!(e.contains("the log was not replayed yet"), "{e}");
        }
        assert!(v.needs_old_records() && v.last_manifest() == taken);
        v.mark.lock().unwrap().replayed();
        fs.commit().unwrap();
        assert!(v.last_manifest().log.is_none() && !v.needs_old_records());
    }

    /// Such a commit is refused each time, and nothing is lost by it: not
    /// even the packs of a compaction that wait for the next one.
    #[test]
    fn a_refused_commit_forgets_no_pack() {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, v) = create_volume(store, "r", test_id("v"), "n", 1 << 20).unwrap();
        change(&mut fs, 0).unwrap();
        // Not where the segment is, so the pack is of no use.
        let pack = compacted(2, 0, &[(0, at_epoch(9))]);
        let waiting = || v.gc.compact.queue.lock().unwrap().len();
        v.gc.compact.queue.lock().unwrap().push(pack.clone());
        fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        let p = fs.prepare_sync().unwrap().unwrap();
        let mut c = p.volume_commit().unwrap().clone();
        c.totals.in_use += 1;
        let before = v.last_manifest();
        for _ in 0..2 {
            let r = Sink(Arc::clone(&v)).commit(&c);
            assert!(matches!(r, Err(SinkError::Io(_))), "{r:?}");
            assert_eq!(waiting(), 1);
            assert!(v.gc.to_retire.lock().unwrap().is_empty());
        }
        assert_eq!(v.last_manifest(), before);
        // The right one goes through.
        fs.write_sync(&p).unwrap();
        assert!(fs.finish_sync(p).unwrap());
        assert_eq!(v.last_manifest().generation, before.generation + 1);
        assert_eq!(waiting(), 0);
        let m = v.last_manifest();
        let mut retired = m.table.tail_records().map(|(_, r)| r.what);
        assert_eq!(retired.next(), Some(Object::Pack(pack.name)));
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
        let (_fs, v) = create_volume(store.clone(), "r", test_id("v"), "n", 1 << 20).unwrap();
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
        assert_eq!(left(), all, "a compaction that reads generation 5");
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
        fn delete(&self, key: &str) -> io::Result<()> {
            panic!("a single delete of {key}");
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
        crate::pass_on!(
            inner: get get_range list_after head list_meta get_if_changed put_create_etag put_etag
            put_if_match
        );
    }

    /// A volume of which the last commit has the segments `dead` as dead,
    /// and those in `retired` in the list of retired objects.
    fn with_garbage(
        bucket: Arc<dyn Bucket>,
        mem: &MemObjectStore,
        dead: std::ops::Range<u64>,
        retired: std::ops::Range<u64>,
    ) -> (Fs, Arc<ObjectVolume>, TableRoot) {
        let (fs, v) = create_volume(bucket, "r", test_id("v"), "n", 1 << 20).unwrap();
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
        let (mut fs, v) = create_volume(net.clone(), "r", test_id("v"), "n", 1 << 20).unwrap();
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
        let (mut fs, v) = create_volume(store.clone(), "r", test_id("v"), "n", 1 << 20).unwrap();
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
        let (mut fs, v) = create_volume(store, "r", test_id("v"), "n", 1 << 20).unwrap();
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
        let (mut fs, v) = create_volume(store.clone(), "r", test_id("v"), "n", 4096).unwrap();
        change(&mut fs, 0).unwrap();
        let last = v.last_manifest();
        let mut next = last.next();
        next.roots.more = vec![(900, last.roots.snaps)];
        v.log.commit(&last, &next).unwrap();

        let (ro, m) = open_volume_read_only(store.clone(), "r", test_id("v"), None).unwrap();
        assert_eq!(m.roots.more, next.roots.more);
        assert!(ro.lookup(ROOT_INO, b"f0").unwrap().is_some());
        ro.check().unwrap();
        let gen = next.generation;
        for r in [
            open_volume(store.clone(), "r", test_id("v"), "m"),
            open_volume_at(store.clone(), "r", test_id("v"), "m", gen),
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
        let (_fs, p) = create_volume(store, "r", test_id("v"), "p", 4096).unwrap();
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
            let (mut fs, p) = create_volume(store.clone(), "r", test_id("v"), "p", 4096).unwrap();
            change(&mut fs, 0).unwrap();
            assert!(p.check_head().unwrap());
            if asleep {
                let (mut fs2, q) = open_volume(store, "r", test_id("v"), "q").unwrap();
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
    /// looked at the head: the compaction goes by what it has pinned.
    #[test]
    fn a_compaction_reads_the_generation_it_pinned() {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, v) = create_volume(store, "r", test_id("v"), "n", 1 << 20).unwrap();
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
        for c in v.gc.compact.queue.lock().unwrap().iter() {
            assert_eq!(c.name.gen, before + 1);
        }
        fs.borrow_mut().commit().unwrap();
        let m = v.last_manifest();
        let mut places = (0..m.next_block / 512)
            .filter_map(|segno| m.table.locate(v.dev.as_ref(), segno).unwrap());
        assert!(places.any(|at| matches!(at, Location::Pack { name, .. } if name.of_compaction())));
        assert_eq!(m.copy_from, before + 1);
        fs.borrow().check().unwrap();
    }
}
