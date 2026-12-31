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
use churnfs_core::space::BumpSpace;
use churnfs_core::store::StoreError;
use churnfs_core::volume::{
    tree, RootState, SinkError, VolumeCommit, VolumeMeta, VolumeSink, VolumeState,
};

use crate::bucket::{CreateError, ETag};
use crate::caslog::EntryTag;
use crate::gc::{self, Candidate, GcPolicy, Step};
use crate::keys::VolumeKeys;
use crate::manifest::{CommitError, Manifest, ManifestLog, OldEpoch, Roots, TreeRoot};
use crate::segment::SegmentDevice;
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
            &m.seg_live,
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

/// Bring the live counts of `m`, still the last manifest, up to `c`.
fn change_live(m: &mut Manifest, c: &VolumeCommit) -> io::Result<()> {
    let bad = |what| Err(contradiction(what));
    let sb = m.segment_blocks as u64;
    let end = c.totals.next_block;
    let live = &mut m.seg_live;
    for a in &c.delta.added {
        // No block of it can have been there, or the count would grow.
        let from = a.segno.saturating_mul(sb);
        let known = live.last().is_some_and(|l| l.0 >= a.segno);
        if known || from < m.next_block {
            return bad(format!("segment {} is not new", a.segno));
        }
        if a.held == 0 || a.held as u64 > sb || from.saturating_add(a.held as u64) > end {
            return bad(format!("segment {} with {} blocks", a.segno, a.held));
        }
        live.push((a.segno, a.held));
    }
    let mut last = 0;
    for r in &c.delta.freed {
        if r.start < last || r.start >= r.end || r.end > end {
            return bad(format!("freed blocks {r:?} out of order"));
        }
        last = r.end;
        for segno in r.start / sb..r.end.div_ceil(sb) {
            let n = r.end.min((segno + 1) * sb) - r.start.max(segno * sb);
            let l = live.binary_search_by_key(&segno, |l| l.0);
            match l.map(|i| &mut live[i].1) {
                Ok(l) if *l as u64 >= n => *l -= n as u32,
                _ => {
                    return bad(format!(
                        "{n} blocks freed in segment {segno}, which has less"
                    ))
                }
            }
        }
    }
    live.retain(|l| l.1 > 0);
    let sum: u64 = live.iter().map(|l| l.1 as u64).sum();
    if sum != c.totals.in_use {
        return bad(format!("{sum} live blocks, {} in use", c.totals.in_use));
    }
    Ok(())
}

/// The manifest committing `c` on top of `base` (the previous
/// manifest, or the genesis template): identity, ownership and segment
/// map come from `base`, everything the engine owns from `c`. The live
/// counts are those of `base` with the change in `c`, so it fails if `c` is
/// not the commit right after `base`.
pub fn manifest_from_state(base: &Manifest, c: &VolumeCommit) -> io::Result<Manifest> {
    // The template has the generation of the manifest that it becomes.
    let template = base.generation == 1 && base.next_block == 0;
    let follows = base.generation + u64::from(!template);
    let meta = &c.meta;
    if meta.generation != follows {
        let (g, b) = (meta.generation, base.generation);
        return Err(contradiction(format!("generation {g} after {b}")));
    }
    let mut m = base.clone();
    change_live(&mut m, c)?;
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
#[derive(Debug, Clone, Copy)]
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
        let mono = self.at.elapsed();
        match self.wall.elapsed() {
            Ok(wall) => mono.max(wall) < d,
            Err(e) => e.duration() <= Duration::from_secs(1) && mono < d,
        }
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
    /// The same log through the store handle of the liveness rounds, with
    /// its short time limits: for requests whose answer is small. None: use
    /// `log`.
    check_log: Mutex<Option<Arc<ManifestLog>>>,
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
    /// Uploads this owner had given up when `manifest` was built. It lists
    /// them for deletion.
    abandoned: Vec<String>,
}

/// What this node knows about holding the volume (plan step 3a).
#[derive(Default)]
struct Ownership {
    /// Another owner committed after us: never serve again.
    fenced: AtomicBool,
    /// Start of the last liveness round that confirmed we still held the
    /// log head and published our heartbeat.
    confirmed: Mutex<Option<Stamp>>,
    /// Serve only within this of `confirmed` (None: no liveness, always).
    stale_after: Mutex<Option<Duration>>,
    /// A planned move in progress: the next commit names this successor.
    handoff: Mutex<Option<String>>,
    /// The handoff manifest committed: no more commits, never serve.
    handed_off: AtomicBool,
    /// When a failed check was last reported.
    noted: Mutex<Option<Instant>>,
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
    /// The key the manifest names now (replaced by `key` on commit).
    old_key: String,
    key: String,
    /// Blocks the copy holds.
    blocks: u32,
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

/// Requests for the size of a segment in one compaction pass.
const SIZES_PER_PASS: usize = 256;

/// GC bookkeeping shared with the background delete threads.
struct GcState {
    /// When this node took the volume over.
    opened: Instant,
    policy: Mutex<GcPolicy>,
    /// Intent keys whose delete succeeded.
    deleted: Mutex<HashSet<String>>,
    /// Intent keys handed to a delete thread and not yet confirmed.
    scheduled: Mutex<HashSet<String>>,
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
    /// Compacted copies of this epoch that may exist and that no commit
    /// will use. The next commit lists them for deletion. A key is never
    /// both here and in `compactions`.
    abandoned: Mutex<Vec<String>>,
    /// Copies named so far, for a new name each time.
    copies: AtomicU32,
    /// How many blocks the objects of live segments hold, of those that were
    /// asked for.
    sizes: Mutex<HashMap<u64, u32>>,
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
            deleted: Mutex::new(HashSet::new()),
            scheduled: Mutex::new(HashSet::new()),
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
            abandoned: Mutex::new(Vec::new()),
            copies: AtomicU32::new(0),
            sizes: Mutex::new(HashMap::new()),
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

    fn spawn(&self, f: impl FnOnce() + Send + 'static) {
        let mut w = self.workers.lock().unwrap();
        w.retain(|h| !h.is_finished());
        w.push(std::thread::spawn(f));
    }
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
            check_log: Mutex::new(None),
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
    /// over (a commit or a liveness round found a newer generation).
    pub fn is_fenced(&self) -> bool {
        self.own.fenced.load(Ordering::SeqCst)
    }

    pub(crate) fn mark_fenced(&self) {
        self.own.fenced.store(true, Ordering::SeqCst);
    }

    /// Bound stale reads (design "Ownership and fencing"): serve only
    /// within `t` of the last liveness round that confirmed ownership.
    /// `None` (the default) serves until fenced.
    pub fn set_stale_bound(&self, t: Option<Duration>) {
        *self.own.stale_after.lock().unwrap() = t;
    }

    /// Look at the log through `bucket` in [`Self::check_head`], or for at
    /// most `limit` per step if it is in etcd.
    pub(crate) fn set_check_log(&self, bucket: Arc<dyn Bucket>, limit: Duration) {
        let log = ManifestLog::in_bucket_within(bucket, &self.keys, limit);
        *self.check_log.lock().unwrap() = Some(Arc::new(log));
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
        match *self.own.stale_after.lock().unwrap() {
            None => true,
            Some(t) => self
                .own
                .confirmed
                .lock()
                .unwrap()
                .is_some_and(|c| c.is_within(t)),
        }
    }

    /// Is the node that owned the volume not sure of it, because the last
    /// round that confirmed it is too old? The next one will tell.
    pub fn unconfirmed(&self) -> bool {
        !self.serving()
            && !self.is_fenced()
            && !self.handed_off()
            && self.own.handoff.lock().unwrap().is_none()
    }

    /// A liveness round that started at `t0` confirmed ownership.
    pub(crate) fn confirm(&self, t0: Stamp) {
        let mut c = self.own.confirmed.lock().unwrap();
        if c.is_none_or(|prev| prev.at < t0.at) {
            *c = Some(t0);
        }
    }

    /// A liveness round could not tell whether we hold the volume. Clients
    /// see only delays, so say why.
    pub(crate) fn report_failed_check(&self, e: &io::Error) {
        if once_a_minute(&mut self.own.noted.lock().unwrap()) {
            eprintln!(
                "volume {}: cannot check that this node still owns it, and stops serving it \
                 if that goes on: {e}",
                self.vol
            );
        }
    }

    /// Does this node still hold the log head? `Ok(false)`: another
    /// owner committed (the volume is lost for good). An error says
    /// neither. At rest this is two HEAD requests, one of which finds
    /// nothing.
    pub fn check_head(&self) -> io::Result<bool> {
        if !*self.created.lock().unwrap() {
            return Ok(true);
        }
        let log = self.check_log.lock().unwrap().clone();
        let log = log.as_deref().unwrap_or(&self.log);
        for _ in 0..CHECK_TRIES {
            let start = Stamp::now();
            // In this order, see `pending`: a commit that ends in between
            // shows as a newer `last`.
            let pending = self.pending();
            let last = self.head();
            if self.is_newest(log, &last, pending.as_deref())? {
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
    fn is_newest(
        &self,
        log: &ManifestLog,
        last: &Head,
        pending: Option<&Pending>,
    ) -> io::Result<bool> {
        let gen = last.manifest.generation;
        let mut newest = gen;
        let found = log.tag(gen + 1)?;
        if exists(log, gen + 1, &found)? {
            let Some(p) = pending else {
                return Ok(false);
            };
            if !self.is_same(log, &p.manifest, &p.etag, found)? {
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
        } else if !self.is_same(log, &last.manifest, &last.etag, log.tag(gen)?)? {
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
            return self.is_newest(log, last, pending);
        }
        Ok(listed == Some(newest))
    }

    /// Is the entry of `ours.generation` this very manifest, given what
    /// [`ManifestLog::tag`] said about it? Its ETag tells, once `known`.
    /// Before that the whole manifest is compared: another process of this
    /// node could have the same owner and epoch.
    fn is_same(
        &self,
        log: &ManifestLog,
        ours: &Manifest,
        known: &Mutex<Option<ETag>>,
        found: EntryTag,
    ) -> io::Result<bool> {
        let gen = ours.generation;
        match found {
            EntryTag::Missing => Ok(false),
            // The log is in etcd: its entries are small, and `log` limits
            // each step, not the whole call.
            EntryTag::Unknown => Ok(log.get(gen)?.as_ref() == Some(ours)),
            EntryTag::Is(tag) if known.lock().unwrap().as_ref() == Some(&tag) => Ok(true),
            // A large manifest can take longer than a request of `log` may,
            // and would then never be read. So not through `log`.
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

    /// Start deleting the committed intent's keys that are neither
    /// confirmed nor already in flight.
    fn schedule_deletes(&self, intent: &[String]) {
        let todo: Vec<String> = {
            let deleted = self.gc.deleted.lock().unwrap();
            let mut scheduled = self.gc.scheduled.lock().unwrap();
            intent
                .iter()
                .filter(|k| !deleted.contains(*k) && scheduled.insert((*k).clone()))
                .cloned()
                .collect()
        };
        if todo.is_empty() {
            return;
        }
        let bucket = Arc::clone(&self.bucket);
        let gc = Arc::clone(&self.gc);
        let vol = self.vol.clone();
        self.gc.spawn(move || {
            for k in todo {
                match bucket.delete(&k) {
                    Ok(()) => {
                        gc.deleted.lock().unwrap().insert(k.clone());
                    }
                    Err(e) => gc.failed(&vol, Step::Delete, &e),
                }
                // Last, or the key could be scheduled once more.
                gc.scheduled.lock().unwrap().remove(&k);
            }
        });
    }

    /// Delete what earlier owners uploaded and never committed (see
    /// [`crate::gc`], "Orphans"). There is work only twice for each earlier
    /// epoch: once the GC delay is over since it ended, and once the settling
    /// time is. Returns how many objects were deleted.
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
            let last = old.first_segno.checked_sub(1);
            let after = last.map(|s| self.keys.segment(old.epoch, s));
            let mut found = self
                .bucket
                .list_after(&self.keys.seg_dir(old.epoch), after.as_deref())?;
            let dir = self.keys.copy_dir(old.epoch);
            // Sorts before every copy of that generation.
            let after = format!("{dir}/{:016x}", old.copy_from);
            found.extend(self.bucket.list_after(&dir, Some(&after))?);
            for k in gc::orphans(m, &self.keys, &found) {
                self.bucket.delete(k)?;
                n += 1;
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

    /// Is there garbage to commit for if the lowest pin is `min_pin`?
    fn has_ripe_work(&self, min_pin: Option<u64>) -> bool {
        let deleted = self.gc.deleted.lock().unwrap();
        let (policy, now) = (self.gc_policy(), gc::now_secs());
        gc::has_ripe_work(&self.head().manifest, &policy, now, &deleted, min_pin)
    }

    /// If only the pins hold garbage back, read them again: they may have
    /// moved. `wants_commit` goes by what is remembered here.
    pub fn look_at_pins(&self) -> io::Result<()> {
        let remembered = *self.gc.min_pin.lock().unwrap();
        if self.has_ripe_work(None) && !self.has_ripe_work(remembered) {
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
    /// manifest's override table at it and retires the old object.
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
        let queued: HashSet<u64> = {
            let q = self.gc.compactions.lock().unwrap();
            q.iter().map(|c| c.segno).collect()
        };
        let sizes = {
            let mut sizes = self.gc.sizes.lock().unwrap();
            sizes.retain(|s, _| m.seg_live.binary_search_by_key(s, |l| l.0).is_ok());
            sizes.clone()
        };
        let (mut chosen, mut asked, mut complete) = (Vec::new(), 0, true);
        for c in gc::compaction_candidates(m, &policy, &sizes) {
            if chosen.len() >= policy.compact_batch || queued.contains(&c.segno) {
                continue;
            }
            if !c.sure {
                if asked == SIZES_PER_PASS {
                    complete = false;
                    continue;
                }
                asked += 1;
                let Some(key) = m.segment_key(&self.keys, c.segno) else {
                    continue;
                };
                let Some(held) = self.blocks_held(&key).map_err(io_err)? else {
                    continue;
                };
                self.gc.sizes.lock().unwrap().insert(c.segno, held);
                if !policy.gains(c.live, held) {
                    continue;
                }
            }
            chosen.push(c);
        }
        Ok((chosen, complete))
    }

    /// How many blocks the segment object `key` holds, by its size.
    fn blocks_held(&self, key: &str) -> io::Result<Option<u32>> {
        let size = match self.bucket.head(key) {
            Ok(meta) => meta.map(|m| m.size),
            Err(e) if e.kind() == io::ErrorKind::Unsupported => {
                self.bucket.get(key)?.map(|raw| raw.len() as u64)
            }
            Err(e) => return Err(e),
        };
        let blocks = |size: u64| {
            size.saturating_sub(crate::segment::TRAILER_LEN as u64)
                / churnfs_core::BLOCK_SIZE as u64
        };
        Ok(size.map(|s| blocks(s) as u32))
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
        let mut keep = fs.reachable_block_set()?;
        keep.extend(m.deferred_free.iter().flatten().copied());
        drop(fs);
        let sb = m.segment_blocks as u64;
        let mut n = 0;
        for &Candidate { segno, live, .. } in candidates {
            let Some(old_key) = m.segment_key(&self.keys, segno) else {
                continue;
            };
            let Some(raw) = self.bucket.get(&old_key).map_err(io_err)? else {
                continue;
            };
            let epoch = m
                .overrides
                .iter()
                .all(|o| o.segno != segno)
                .then(|| m.epoch_of_segment(segno))
                .flatten();
            let payload = crate::segment::decode_any(&raw, segno, epoch).map_err(io_err)?;
            let high = (payload.len() / churnfs_core::BLOCK_SIZE) as u64;
            let present: Vec<u32> = (0..high)
                .filter(|i| keep.contains(&(segno * sb + i)))
                .map(|i| i as u32)
                .collect();
            // The walk and the live count must agree. They may not for a
            // commit: blocks released after `m` was staged still count
            // in it (the manifest lags in-memory space by one commit);
            // the segment is compacted later. Any other mismatch is for
            // fsck to report: leave the segment alone.
            if present.len() != live as usize {
                continue;
            }
            let obj = crate::segment::encode_sparse(segno, m.epoch, &payload, &present);
            let nth = self.gc.copies.fetch_add(1, Ordering::Relaxed);
            let key = self.keys.copy(m.epoch, m.generation, segno, nth);
            // Every way out of here leaves the key in `compactions` or in
            // `abandoned` if the object may exist and is ours.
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
                self.gc.abandoned.lock().unwrap().push(key);
                return Err(io_err(e));
            }
            self.gc.compactions.lock().unwrap().push(Compaction {
                segno,
                old_key,
                key,
                blocks: present.len() as u32,
            });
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
        self.gc.known.lock().unwrap().retain(|&(g, _)| g >= bound);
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
        // Deletes that failed.
        self.resume_intent();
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

    /// Delete the keys of the head's GC intent (a restarted or new
    /// owner resuming a crashed owner's deletion list).
    fn resume_intent(&self) {
        self.schedule_deletes(&self.head().manifest.gc_intent.keys);
    }

    /// Build the manifest that commits `c`. It depends on the time and
    /// on what the background threads did meanwhile, so it is built once
    /// per commit.
    fn plan(&self, c: &VolumeCommit) -> io::Result<Pending> {
        let handoff = self.own.handoff.lock().unwrap().clone();
        let policy = self.gc_policy();
        let now = gc::now_secs();
        // Pins only matter when a dead segment is otherwise due; read
        // them then, fresh.
        let head = self.head();
        let last = &head.manifest;
        let due = {
            let min_delay = policy.min_delay.as_secs();
            last.dead_segments
                .iter()
                .any(|d| now.saturating_sub(d.died_secs) >= min_delay)
                || last
                    .retired
                    .iter()
                    .any(|r| now.saturating_sub(r.retired_secs) >= min_delay)
        };
        let min_pin = if due {
            self.effective_pin(self.refresh_min_pin()?)
        } else {
            None
        };
        let mut next = manifest_from_state(last, c)?;
        // In this order: a compaction queues its copies before it drops its
        // pin, so either the pin or the queue shows them.
        let walking = *self.gc.self_pin.lock().unwrap();
        let compactions = std::mem::take(&mut *self.gc.compactions.lock().unwrap());
        // Nothing may fail from here on, or the copies would be forgotten.
        next.successor = handoff.clone();
        // A copy of a lower generation is in this manifest: a compaction
        // that begins later walks `last` or a newer generation.
        next.copy_from = last.generation.min(walking.unwrap_or(u64::MAX));
        {
            let done = self.gc.searches.lock().unwrap();
            next.old_epochs
                .retain(|o| done.get(&o.epoch) != Some(&Search::Settled));
            for o in &mut next.old_epochs {
                o.searched |= done.contains_key(&o.epoch);
            }
        }
        // Compacted copies replace the object the manifest names,
        // unless the segment died or moved since they were made.
        for c in &compactions {
            let still = next.seg_live.iter().any(|&(s, _)| s == c.segno)
                && next.segment_key(&self.keys, c.segno).as_deref() == Some(&c.old_key);
            if !still {
                self.gc.abandoned.lock().unwrap().push(c.key.clone());
                continue;
            }
            match next.overrides.binary_search_by_key(&c.segno, |o| o.segno) {
                Ok(i) => next.overrides[i].key = c.key.clone(),
                Err(i) => next.overrides.insert(
                    i,
                    crate::manifest::SegOverride {
                        segno: c.segno,
                        key: c.key.clone(),
                    },
                ),
            }
            match next.compacted.binary_search_by_key(&c.segno, |x| x.0) {
                Ok(i) => next.compacted[i].1 = c.blocks,
                Err(i) => next.compacted.insert(i, (c.segno, c.blocks)),
            }
            next.retired.push(crate::manifest::RetiredKey {
                key: c.old_key.clone(),
                retired_gen: next.generation,
                retired_secs: now,
            });
        }
        let confirmed = self.gc.deleted.lock().unwrap().clone();
        gc::plan_commit(
            last, &mut next, &self.keys, &policy, now, &confirmed, min_pin,
        );
        // Our own abandoned uploads. That `next` does not name them is
        // certain already, but a delete cannot be taken back.
        let abandoned = self.gc.abandoned.lock().unwrap().clone();
        let useless = gc::unnamed(&next, &self.keys, abandoned.clone());
        if !useless.is_empty() {
            next.gc_intent.keys.extend(useless);
            next.gc_intent.decided_gen = next.generation;
        }
        Ok(Pending {
            since: Stamp::now(),
            commit: c.clone(),
            manifest: next,
            etag: Mutex::new(None),
            abandoned,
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
        if deferred_pending
            || !me.gc.compactions.lock().unwrap().is_empty()
            || !me.gc.abandoned.lock().unwrap().is_empty()
        {
            return true;
        }
        // The first search is noted by whatever commit comes next.
        let searched = {
            let done = me.gc.searches.lock().unwrap();
            let head = me.head();
            let mut old = head.manifest.old_epochs.iter();
            old.any(|o| done.get(&o.epoch) == Some(&Search::Settled))
        };
        if searched {
            return true;
        }
        // Not the pins themselves: that is a request (see `look_at_pins`).
        let min_pin = *me.gc.min_pin.lock().unwrap();
        me.has_ripe_work(min_pin)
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
        let intent = {
            let head = me.head();
            let last = &head.manifest;
            let created = *me.created.lock().unwrap();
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
            // Confirmed deletes that left the intent are done with.
            me.gc
                .deleted
                .lock()
                .unwrap()
                .retain(|k| next.gc_intent.keys.contains(k));
            me.gc
                .abandoned
                .lock()
                .unwrap()
                .retain(|k| !p.abandoned.contains(k));
            if last.overrides != next.overrides {
                me.dev
                    .set_map(crate::segment::SegmentMap::from_manifest(&next));
            }
            if next.successor.is_some() {
                me.own.handed_off.store(true, Ordering::SeqCst);
            }
            let (gen, intent) = (next.generation, next.gc_intent.keys.clone());
            *me.last.lock().unwrap() = Head::new(next, etag);
            *me.created.lock().unwrap() = true;
            *me.pending.lock().unwrap() = None;
            *me.gc.last_commit.lock().unwrap() = p.since;
            me.gc.known.lock().unwrap().push((gen, Instant::now()));
            intent
        };
        me.schedule_deletes(&intent);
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

/// The epochs under which the volume has segments or copies (of a create
/// that crashed before its manifest).
fn upload_epochs(bucket: &dyn Bucket, keys: &VolumeKeys) -> io::Result<BTreeSet<u64>> {
    let mut epochs = BTreeSet::new();
    for dir in [keys.seg_root(), keys.copy_root()] {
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
    genesis.old_epochs = found
        .iter()
        .map(|&epoch| OldEpoch {
            epoch,
            first_segno: 0,
            copy_from: 0,
            last_gen: 0,
            ended_secs: gc::now_secs(),
            searched: false,
        })
        .collect();
    genesis.epoch_ranges[0].epoch = epoch;
    genesis.validate().map_err(FsError::Invalid)?;
    let dev = Arc::new(
        SegmentDevice::for_manifest(Arc::clone(&bucket), keys, &genesis, VOLUME_BLOCK_LIMIT)
            .map_err(io_err)?,
    );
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
        let what = "the manifest has sections or trees that this build does not know";
        return Err(FsError::IncompatibleFeature(what.into()));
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
    sink.resume_intent();
    Ok((fs, sink))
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
    // A reader writes nothing; the device's epoch only has to match the
    // map, so use the manifest's own.
    let mut first = m.next_block.div_ceil(m.segment_blocks as u64) * m.segment_blocks as u64;
    let last_range = m.epoch_ranges.last().expect("validated");
    first = first.max(last_range.first_segno * m.segment_blocks as u64);
    let dev = Arc::new(
        SegmentDevice::new(
            bucket,
            keys,
            m.uuid,
            m.segment_blocks,
            m.epoch,
            crate::segment::SegmentMap::from_manifest(&m),
            first,
            VOLUME_BLOCK_LIMIT,
        )
        .map_err(io_err)?,
    );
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
    /// Segments with live blocks, and those of them that a compacted copy
    /// replaces.
    pub live_segments: u64,
    pub overrides: u64,
    /// Segments without live blocks that are not on the deletion list yet.
    pub dead_segments: u64,
    /// Objects on the deletion list and not yet deleted.
    pub deletes_pending: u64,
    /// Sealed segments that wait for their upload, and the memory of all
    /// segments that are not in the store.
    pub uploads_pending: u64,
    pub buffered_bytes: u64,
    /// Since the last commit was sent.
    pub since_commit: Duration,
    /// Since the liveness round that last confirmed the ownership. None:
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
        let bounded = look(&self.own.stale_after).is_some();
        let confirmed = *look(&self.own.confirmed);
        VolumeStats {
            generation: m.generation,
            commits: read(&gc.commits),
            commit_errors: read(&gc.commit_errors) + self.dev.failed_syncs(),
            manifest_bytes: self.log.appended_bytes(),
            live_segments: m.seg_live.len() as u64,
            overrides: m.overrides.len() as u64,
            dead_segments: m.dead_segments.len() as u64,
            // `deleted` holds only keys of the list, apart from the moments
            // around a commit.
            deletes_pending: m
                .gc_intent
                .keys
                .len()
                .saturating_sub(look(&gc.deleted).len()) as u64,
            uploads_pending: self.dev.pending_uploads() as u64,
            buffered_bytes: self.dev.buffered_bytes(),
            since_commit: look(&gc.last_commit).age(),
            since_confirmed: bounded.then(|| match confirmed {
                Some(c) => c.age(),
                None => gc.opened.elapsed(),
            }),
            serving: self.serving(),
            gc_runs: read(&gc.runs),
            gc_errors: gc.errors.each_ref().map(read),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemObjectStore;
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
        m.seg_live = vec![(0, 4), (2, 512), (3, 10)];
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
        let m = manifest_from_state(&base, &c).unwrap();
        assert_eq!(m.seg_live, [(0, 4), (2, 510), (5, 18)]);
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
            let e = manifest_from_state(&base, c).expect_err(what);
            assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{what}: {e}");
        };
        for (segno, held) in [(5, 1), (4, 1), (3, 1), (1, 1), (6, 0), (6, 513), (7, 1)] {
            let mut c = good.clone();
            add(&mut c, segno, held);
            check(&format!("segment {segno} with {held}"), &c);
        }
        let mut c = good.clone();
        add(&mut c, 6, 512);
        manifest_from_state(&base, &c).unwrap();

        let cases: [(&str, Spoil); 10] = [
            ("generation left out", |c| c.meta.generation = 9),
            ("same generation", |c| c.meta.generation = 7),
            ("in use", |c| c.totals.in_use += 1),
            ("a lost free", |c| c.delta.freed.truncate(1)),
            ("a free twice", |c| c.delta.freed.push(2561..2562)),
            ("a free too many", |c| {
                c.delta.freed.insert(0, 0..5);
                c.totals.in_use -= 5;
            }),
            ("a free in an empty segment", |c| {
                c.delta.freed.insert(0, 600..601);
                c.totals.in_use -= 1;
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
        // Generation 1 is made from a template with the same number.
        let genesis = Manifest::genesis("v", "n", [1; 16], 1 << 20);
        let mut c = good.clone();
        c.delta.freed.clear();
        c.totals.in_use = 20;
        check("generation 8 of a new volume", &c);
        c.meta.generation = 1;
        manifest_from_state(&genesis, &c).unwrap();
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
            old_key: "old".into(),
            key: "new".into(),
            blocks: 1,
        };
        v.gc.compactions.lock().unwrap().push(copy);
        fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        let p = fs.prepare_sync().unwrap().unwrap();
        let mut c = p.volume_commit().unwrap().clone();
        c.totals.in_use += 1;
        let before = v.last_manifest();
        for _ in 0..2 {
            let r = Sink(Arc::clone(&v)).commit(&c);
            assert!(matches!(r, Err(SinkError::Io(_))), "{r:?}");
            assert_eq!(v.gc.compactions.lock().unwrap().len(), 1);
            assert!(v.gc.abandoned.lock().unwrap().is_empty());
        }
        assert_eq!(v.last_manifest(), before);
        // The right one goes through.
        fs.write_sync(&p).unwrap();
        assert!(fs.finish_sync(p).unwrap());
        assert_eq!(v.last_manifest().generation, before.generation + 1);
        assert!(v.gc.compactions.lock().unwrap().is_empty());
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
        p.set_stale_bound(Some(HOUR));
        assert!(!p.serving());
        p.confirm(slept(Stamp::now(), HOUR));
        assert!(!p.serving());
        p.confirm(Stamp::now());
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
            assert_eq!(v.keys.parse_copy(&c.key).unwrap().gen, before + 1);
        }
        fs.borrow_mut().commit().unwrap();
        let m = v.last_manifest();
        assert!(!m.overrides.is_empty());
        assert_eq!(m.copy_from, before + 1);
        fs.borrow().check().unwrap();
    }
}
