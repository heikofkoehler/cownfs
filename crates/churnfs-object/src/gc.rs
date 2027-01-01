//! Garbage collection of an object volume (plan step 2a; design
//! "Readers and garbage collection").
//!
//! Three kinds of garbage:
//!
//! - **Dead segments and retired objects**: what a committed generation
//!   needed and later ones do not. The segment table
//!   ([`crate::segtable`]) records them with the first generation `d` that
//!   does not need them, and the time: a segment without live blocks is
//!   dead, and so is a pack once all its segments are. A replaced page of the
//!   table or the old object of a segment that moved is retired. Block
//!   numbers and names are never reused, so what is dead or retired stays
//!   that way, and only readers of generations before `d` may still need it.
//!   See "Deleting" below.
//! - **Orphans**: segments, packs, compacted copies and table pages uploaded
//!   but never committed (a crash between upload and manifest, or a replaced
//!   owner still uploading). See below.
//! - **Old manifests**: generations more than [`GcPolicy::keep_manifests`]
//!   behind the head and older than [`GcPolicy::manifest_min_age`] are
//!   trimmed, lowest first. A stalled owner that resumes after its next
//!   generation was trimmed could otherwise create it again; so an
//!   owner that has not committed for half that age, on the monotonic or
//!   on the wall clock, checks after a successful create that its previous
//!   generation still exists (trimming is lowest first, so if it does, the
//!   new one was never taken). Likewise the ownership check lists the log
//!   if the last one was that long ago: the newest manifest is never
//!   trimmed.
//!
//! # Deleting
//!
//! Only the owner deletes, in the background, and only what the table of its
//! last *committed* generation has as dead or retired: no list of keys is
//! needed for a restarted or a new owner to go on. An object may go once
//!
//! - [`GcPolicy::min_generations`] generations exist from `d` on,
//! - no live pin ([`crate::pins`]) and no running compaction is at a
//!   generation below `d`. The pins are read right before the deletes,
//! - `d` is [`GcPolicy::min_delay`] ago, by the time in the record and by
//!   the monotonic clock of this owner, which starts when it takes the
//!   volume over. So a wrong wall clock cannot shorten the delay.
//!
//! The keys go in batches of `DELETE_KEYS`, `DELETE_REQUESTS` of them at the
//! same time, and the pins are read again after each `DELETE_ROUND`. What the
//! reply does not name as deleted is asked for again in a later pass. A store
//! that refuses batches gets single deletes (`delete_all`).
//!
//! A dead segment in a pack has no object of its own: its record goes, and the
//! pack stays while another segment in it is live. So up to 1 MiB can wait for
//! one live block, until packs are compacted too (item 5.5 of the plan).
//!
//! The next commit after that takes what is deleted out of the table. An idle
//! volume does not commit for that alone unless much came together; if no
//! commit comes, the next owner deletes once more, which does no harm.
//!
//! Manifests are still deleted one after the other, the lowest first: a
//! stalled owner concludes from its last generation still being there that
//! nobody took the one after it.
//!
//! No manifest at or above the lowest pin is trimmed.
//!
//! # Orphans
//!
//! An owner looks for the orphans of *earlier* epochs only. Nothing can
//! need them: the takeover created the generation that a commit of the
//! earlier owner would have had to create, so no commit names them, and
//! readers open committed manifests only. The manifest lists the earlier
//! epochs that may have left something (`old_epochs`), each with its last
//! committed segment boundary and the generation from which on its copies
//! are not accounted for, so that a search lists only that part. For table
//! pages and packs it is what comes after the last committed generation: both
//! are named after the generation that they are made for, and no other commit
//! takes them.
//!
//! What is found is compared with the table of the head. Segments, packs and
//! pages are deleted at once. A copy is retired instead: it may have been
//! committed and replaced since, and then a pinned reader can still need it.
//! Retired twice is harmless.
//!
//! Each epoch is searched twice, counted from its end: once after
//! [`GcPolicy::min_delay`], and once after [`GcPolicy::settle_delay`] for
//! uploads that were still under way. The next commit notes the first search
//! and drops the epoch after the second one. If an owner ends before that
//! commit, the next owner repeats the search. The list goes from owner to
//! owner with the time each epoch ended, so the searches get done also if no
//! owner stays that long. It holds at most
//! [`crate::manifest::MAX_OLD_EPOCHS`] epochs. What is left of an epoch
//! dropped for that, or arrives later still, for example from a machine that
//! slept, only costs space; `churnfs-fsck --delete-orphans` finds it
//! ([`delete_orphans`]).
//!
//! An owner deletes copies of its *own* epoch only after a commit that
//! retired them. Names are never used twice, so no later commit can name
//! them.
//!
//! # Cost at rest
//!
//! A housekeeping pass sends requests only if there is something to do: no
//! object is listed because it exists. An idle volume commits only to bring
//! garbage forward that lacks generations, so it comes to rest a few commits
//! after its last change, with the records of what is deleted still in its
//! table.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::keys::VolumeKeys;
use crate::manifest::{Manifest, ManifestLog};
use crate::segment::{at_once, is_missing_page, SegmentDevice};
use crate::segtable::{
    Entry, Location, Named, ObjectName, PackEntry, PageSource, TableError, PAGE_ENTRIES,
};
use crate::Bucket;
use churnfs_core::health::is_outage;

/// When garbage may be deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcPolicy {
    /// How long a dead or orphan segment is kept before deletion, so a
    /// reader that opened an older generation without a pin keeps
    /// working for a while.
    pub min_delay: Duration,
    /// Generations that must pass after a segment died. At least 2:
    /// the deferred-free window (R3) carries over.
    pub min_generations: u64,
    /// How long after a takeover the owner looks for the last time for
    /// uploads that earlier owners abandoned. Longer than an upload that
    /// was sent before the takeover can take to arrive.
    pub settle_delay: Duration,
    /// How often the owner does its housekeeping.
    pub orphan_scan_interval: Duration,
    /// How often an idle volume with GC work pending commits.
    pub idle_commit_interval: Duration,
    /// Manifests kept behind the head.
    pub keep_manifests: u64,
    /// Manifests younger than this (as seen by the owner) are kept.
    pub manifest_min_age: Duration,
    /// Compact segments with at most this percentage of live blocks
    /// (0 turns compaction off).
    pub compact_live_percent: u32,
    /// Blocks that a compaction must save at least. A copy costs an upload,
    /// a delete and a commit.
    pub compact_min_saving: u32,
    /// Segments compacted per round.
    pub compact_batch: usize,
    /// Changes of the segment table wait at most about this long for a page,
    /// also if they are few and the volume is idle. Only then is a segment
    /// dead.
    pub merge_after: Duration,
}

impl Default for GcPolicy {
    fn default() -> Self {
        Self {
            min_delay: Duration::from_secs(60),
            min_generations: 2,
            settle_delay: Duration::from_secs(30 * 60),
            orphan_scan_interval: Duration::from_secs(60),
            idle_commit_interval: Duration::from_secs(1),
            keep_manifests: 16,
            manifest_min_age: Duration::from_secs(600),
            compact_live_percent: 25,
            compact_min_saving: 64,
            compact_batch: 8,
            merge_after: Duration::from_secs(30),
        }
    }
}

impl GcPolicy {
    /// Everything immediately, no compaction (tests).
    pub fn eager() -> Self {
        Self {
            min_delay: Duration::ZERO,
            min_generations: 2,
            settle_delay: Duration::ZERO,
            orphan_scan_interval: Duration::ZERO,
            idle_commit_interval: Duration::ZERO,
            keep_manifests: 4,
            manifest_min_age: Duration::ZERO,
            // Off: tests that want compaction turn it on.
            compact_live_percent: 0,
            compact_min_saving: 1,
            compact_batch: 64,
            merge_after: Duration::ZERO,
        }
    }
}

/// A step of the garbage collection that can fail, and is then tried again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// The search for uploads that earlier owners abandoned.
    Orphans,
    /// Deleting old manifests.
    Trim,
    /// Reading the reader pins.
    Pins,
    Compact,
    /// Deleting dead segments and retired objects.
    Delete,
}

/// The names of the steps in messages and metrics, in the order of [`Step`].
pub const STEPS: [&str; 5] = ["orphans", "trim", "pins", "compact", "delete"];

pub(crate) fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Entries of the segment table that a pass of the compaction looks at.
pub(crate) const PER_PASS: usize = 1024;

/// Keys in one request. S3 takes no more.
pub(crate) const DELETE_KEYS: usize = 1000;

/// Such requests under way at once.
pub(crate) const DELETE_REQUESTS: usize = 4;

/// Objects deleted per look at the pins, of dead segments and of retired
/// objects each.
pub(crate) const DELETE_ROUND: usize = DELETE_KEYS * DELETE_REQUESTS;

/// Records of deleted objects for which an idle volume commits.
pub(crate) const MANY_RECORDS: u64 = 8 * DELETE_ROUND as u64;

/// Dead segments that one commit takes out of the table, and as many packs.
/// Each is looked up before, so the pages count too.
pub(crate) const DROP_SEGMENTS: usize = 65_536;
const DROP_RUNS: usize = 1024;
const DROP_PAGES: usize = 256;

/// The first of the segments or packs in `done`, as many as one commit may
/// drop.
pub(crate) fn to_drop(done: &BTreeSet<u64>) -> Vec<u64> {
    let mut drop: Vec<u64> = Vec::new();
    let (mut runs, mut pages) = (0, 0);
    for &segno in done.iter().take(DROP_SEGMENTS) {
        let last = drop.last();
        runs += last.is_none_or(|l| l + 1 != segno) as usize;
        pages += last.is_none_or(|l| l / PAGE_ENTRIES != segno / PAGE_ENTRIES) as usize;
        if runs > DROP_RUNS || pages > DROP_PAGES {
            break;
        }
        drop.push(segno);
    }
    drop
}

/// Single deletes under way at once.
const DELETE_CONCURRENCY: usize = 16;

/// Delete all `keys`, and say for each whether it is gone.
///
/// Side by side: one at a time, a volume that is overwritten steadily would
/// make garbage faster than it is deleted. If the store refuses a whole
/// batch, its keys are deleted one by one; if that works, `single` is set and
/// no batch is tried any more. Not in an outage, which would only see more
/// requests.
pub(crate) fn delete_all(
    bucket: &dyn Bucket,
    keys: &[String],
    single: &AtomicBool,
) -> Vec<io::Result<()>> {
    let one_by_one = |keys: &[String]| -> Vec<io::Result<()>> {
        let some = keys.chunks(DELETE_CONCURRENCY);
        some.flat_map(|c| at_once(c, |k| bucket.delete(k)))
            .collect()
    };
    if single.load(Ordering::Relaxed) {
        return one_by_one(keys);
    }
    let batches: Vec<&[String]> = keys.chunks(DELETE_KEYS).collect();
    let mut all = Vec::with_capacity(keys.len());
    for some in batches.chunks(DELETE_REQUESTS) {
        let results = at_once(some, |batch| bucket.delete_many(batch));
        for (batch, mut results) in some.iter().zip(results) {
            let refused =
                results.iter().all(|r| r.is_err()) && !results[0].as_ref().is_err_and(is_outage);
            if refused {
                results = one_by_one(batch);
                if results.iter().all(|r| r.is_ok()) {
                    single.store(true, Ordering::Relaxed);
                }
            }
            all.extend(results);
        }
    }
    all
}

/// [`delete_all`], but stops after a round with a failure and returns it.
pub(crate) fn delete_or_fail(
    bucket: &dyn Bucket,
    keys: &[String],
    single: &AtomicBool,
) -> io::Result<()> {
    (keys.chunks(DELETE_ROUND))
        .try_for_each(|round| delete_all(bucket, round, single).into_iter().collect())
}

/// A segment that is worth compacting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate {
    pub segno: u64,
    pub entry: Entry,
}

impl GcPolicy {
    /// Is it worth compacting an object of `held` blocks, `live` of them
    /// live?
    pub fn gains(&self, live: u32, held: u32) -> bool {
        live as u64 * 100 <= held as u64 * self.compact_live_percent as u64
            && held.saturating_sub(live) >= self.compact_min_saving
    }

    /// Generations below which something must have become garbage to be
    /// deleted while `head` is the newest one, if nobody pins it.
    pub(crate) fn garbage_before(&self, head: u64) -> u64 {
        (head + 1).saturating_sub(self.min_generations.max(2))
    }
}

/// Segments of `m` from number `from` on that are worth compacting, sparsest
/// first, and the number to go on with if there are more to look at. Reads
/// only pages of the table that have sparse segments.
///
/// Segments in packs are left out until packs can be rewritten (item 5.5 of
/// `docs/plan-items.md`).
pub fn compaction_candidates(
    m: &Manifest,
    src: &dyn PageSource,
    policy: &GcPolicy,
    from: u64,
) -> Result<(Vec<Candidate>, Option<u64>), TableError> {
    if policy.compact_live_percent == 0 {
        return Ok((Vec::new(), None));
    }
    let most = m.segment_blocks as u64 * policy.compact_live_percent.min(100) as u64 / 100;
    let found = m.table.next_sparse(src, from, most as u16, PER_PASS)?;
    let more = (found.len() == PER_PASS).then(|| found[PER_PASS - 1].0 + 1);
    let live = |e: &Entry| e.live.count() as u32;
    let mut c: Vec<Candidate> = (found.into_iter())
        .filter(|(_, e)| !matches!(e.at, Location::Pack { .. }))
        .filter(|(_, e)| policy.gains(live(e), e.held as u32))
        .map(|(segno, entry)| Candidate { segno, entry })
        .collect();
    c.sort_by_key(|c| (c.entry.live.count(), c.segno));
    Ok((c, more))
}

/// A number in 0..1 that differs between volumes and from one `turn` to the
/// next, to spread work over time. Not random.
pub(crate) fn spread(uuid: &[u8; 16], turn: u64) -> f64 {
    let seed = u64::from_le_bytes(uuid[..8].try_into().unwrap());
    // splitmix64
    let mut z = seed.wrapping_add(turn.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (z ^ (z >> 31)) as f64 / u64::MAX as f64
}

/// Generations below which manifests may be trimmed: at most
/// `head - keep`, never at or above the lowest pin, and only
/// generations this owner has known for `min_age` (`known` lists
/// (generation, first seen) ascending).
pub fn trim_bound(
    head: u64,
    known: &[(u64, Instant)],
    policy: &GcPolicy,
    min_pin: Option<u64>,
) -> u64 {
    let by_count = head.saturating_sub(policy.keep_manifests);
    let now = Instant::now();
    let by_age = known
        .iter()
        .take_while(|(_, t)| now.duration_since(*t) >= policy.manifest_min_age)
        .map(|&(g, _)| g + 1)
        .last()
        .unwrap_or(0);
    by_count.min(by_age).min(min_pin.unwrap_or(u64::MAX))
}

/// The objects in the bucket against a manifest (fsck, tests).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SegmentAudit {
    /// Segments, packs and compacted copies in the bucket.
    pub objects: usize,
    /// The packs among them.
    pub packs: usize,
    /// Pages of the segment table in the bucket.
    pub pages: usize,
    /// Segments that are not dead.
    pub live: usize,
    /// Those of them whose object is missing: data loss.
    pub missing: Vec<u64>,
    /// Packs of which the table says something else than what its segments
    /// say. With a count that is too low, live data may be deleted.
    pub wrong_packs: Vec<String>,
    /// Objects waiting for GC: dead segments and packs, and retired or
    /// replaced objects.
    pub pending: usize,
    /// Objects the manifest does not account for: orphans, or what the
    /// owner uploaded after this manifest.
    pub unreferenced: Vec<String>,
}

/// A segment that is not dead, in a pack.
struct Packed {
    segno: u64,
    name: ObjectName,
    offset: u64,
    len: u32,
}

/// Compare the packs of a table with the segments that it says are in them.
fn check_packs(
    packs: &BTreeMap<u64, PackEntry>,
    mut packed: BTreeMap<u64, Vec<Packed>>,
) -> Vec<String> {
    let mut wrong = Vec::new();
    let mut names = BTreeMap::new();
    for (no, p) in packs {
        let segments = packed.entry(*no).or_default();
        let bytes: u64 = segments.iter().map(|s| s.len as u64).sum();
        let found = (segments.len() as u64, bytes);
        if found != (p.segments as u64, p.live_bytes) {
            wrong.push(format!(
                "pack {no} has {} segments with {} bytes, but the table says {} with {}",
                found.0, found.1, p.segments, p.live_bytes
            ));
        }
        if p.dead.is_some() && !segments.is_empty() {
            wrong.push(format!("pack {no} is dead, but has live segments"));
        }
        // Deleted with one, the object would be missing for the other.
        if let Some(other) = names.insert(p.name, no) {
            wrong.push(format!("packs {other} and {no} are the same object"));
        }
        segments.sort_by_key(|s| (s.offset, s.segno));
        let mut end = 0;
        for s in segments {
            let segno = s.segno;
            if s.name != p.name {
                wrong.push(format!("segment {segno} has another name for pack {no}"));
            }
            if s.offset < end || s.offset + s.len as u64 > p.len {
                wrong.push(format!(
                    "segment {segno} overlaps another one in pack {no}, or its end"
                ));
            }
            end = end.max(s.offset + s.len as u64);
        }
    }
    for (no, segments) in packed.iter().filter(|(no, _)| !packs.contains_key(no)) {
        let segno = segments[0].segno;
        wrong.push(format!("segment {segno} is in pack {no}, which is unknown"));
    }
    wrong
}

/// Every segment, pack, compacted copy and table page of the volume.
fn list_objects(bucket: &dyn Bucket, keys: &VolumeKeys) -> io::Result<Vec<String>> {
    let mut all = bucket.list_after(&keys.seg_root(), None)?;
    all.extend(bucket.list_after(&keys.copy_root(), None)?);
    all.extend(bucket.list_after(&keys.page_root(), None)?);
    all.extend(bucket.list_after(&keys.pack_root(), None)?);
    Ok(all)
}

/// Delete what earlier owners left behind and the searches after a takeover
/// did not find. Lists all objects of the volume and reads its whole table,
/// so only on demand (fsck). The volume may be in use.
///
/// Deletes a key only if
/// - it is a segment, a pack, a copy or a table page of an epoch below the
///   newest manifest's: no commit of that epoch can follow, and later commits
///   name an object of an older epoch only if the one before did,
/// - no retained manifest names it, so no reader can need it,
/// - it was there `delay` ago already.
///
/// If a page of the newest table cannot be read, nothing is deleted. One
/// that is missing in an older table was collected: then no reader needs
/// that generation any more.
///
/// `report` is called for each key before it is deleted. Returns how many
/// were deleted.
pub fn delete_orphans(
    bucket: &Arc<dyn Bucket>,
    log: &ManifestLog,
    keys: &VolumeKeys,
    delay: Duration,
    mut report: impl FnMut(&str),
) -> io::Result<u64> {
    let before: HashSet<String> = list_objects(bucket.as_ref(), keys)?.into_iter().collect();
    std::thread::sleep(delay);
    let mut found: HashSet<String> = list_objects(bucket.as_ref(), keys)?.into_iter().collect();
    found.retain(|k| before.contains(k));
    drop(before);
    let mut newest = None;
    // Most generations share most of their pages.
    let mut seen = HashSet::new();
    // After the listings: what an owner uploaded since is not in them.
    for gen in log.generations(0)?.into_iter().rev() {
        // One that was trimmed meanwhile has no readers left.
        let Some(m) = log.get(gen)? else { continue };
        if !m.writable {
            return Err(io::Error::other(format!(
                "generation {gen} was written by a newer version, which may keep \
                 objects that this one does not know"
            )));
        }
        // The newest one comes first.
        let newest = *newest.get_or_insert((gen, m.epoch));
        if newest.0 == gen {
            found.retain(|k| {
                let named = || keys.parse_page(k).or_else(|| keys.parse_pack(k));
                (keys.parse_segment(k).map(|(e, _)| e))
                    .or_else(|| keys.parse_copy(k).map(|c| c.epoch))
                    .or_else(|| named().map(|p| p.epoch as u64))
                    .is_some_and(|e| e < newest.1)
            });
        }
        let dev = SegmentDevice::read_only(Arc::clone(bucket), keys.clone(), &m)?;
        m.table.objects(&dev, &mut |named| {
            found.remove(&named_key(keys, &named));
            let Named::Page(r) = named else { return true };
            if !seen.insert(r.name) {
                return false;
            }
            // Any other error comes again when the walk reads the page.
            let gone = |e| matches!(e, TableError::Io(e) if is_missing_page(&e));
            newest.0 == gen || !dev.page(&r).is_err_and(gone)
        })?;
    }
    if newest.is_none() {
        return Err(io::Error::new(io::ErrorKind::NotFound, "no manifest"));
    }
    let mut found: Vec<String> = found.into_iter().collect();
    found.sort();
    let single = AtomicBool::new(false);
    for round in found.chunks(DELETE_ROUND) {
        round.iter().for_each(|k| report(k));
        delete_or_fail(bucket.as_ref(), round, &single)?;
    }
    Ok(found.len() as u64)
}

fn named_key(keys: &VolumeKeys, named: &Named) -> String {
    match named {
        Named::Live { segno, at } | Named::Dead { segno, at } | Named::Replaced { segno, at } => {
            keys.location(*segno, at)
        }
        Named::Pack { entry, .. } => keys.pack(&entry.name),
        Named::Retired(what) => keys.object(what),
        Named::Page(r) => keys.page(&r.name),
    }
}

/// Compare the bucket with `m`. Reads its whole table; a page that is
/// missing or damaged is an error.
pub fn audit_segments(
    bucket: &Arc<dyn Bucket>,
    keys: &VolumeKeys,
    m: &Manifest,
) -> io::Result<SegmentAudit> {
    let mut left: HashSet<String> = list_objects(bucket.as_ref(), keys)?.into_iter().collect();
    let pages = left.iter().filter(|k| keys.parse_page(k).is_some()).count();
    let packs = left.iter().filter(|k| keys.parse_pack(k).is_some()).count();
    let mut audit = SegmentAudit {
        objects: left.len() - pages,
        packs,
        pages,
        ..Default::default()
    };
    let dev = SegmentDevice::read_only(Arc::clone(bucket), keys.clone(), m)?;
    let mut waiting = HashSet::new();
    // Several segments have the same pack.
    let mut live_packs = HashSet::new();
    let (mut packs, mut packed) = (BTreeMap::new(), BTreeMap::<u64, Vec<Packed>>::new());
    m.table.objects(&dev, &mut |named| {
        let key = named_key(keys, &named);
        // A segment counts until the change that moves it is merged.
        if let Named::Live { segno, at } | Named::Replaced { segno, at } = named {
            if let Location::Pack {
                no,
                name,
                offset,
                len,
            } = at
            {
                packed.entry(no).or_default().push(Packed {
                    segno,
                    name,
                    offset,
                    len,
                });
            }
        }
        match named {
            Named::Live { segno, at } => {
                audit.live += 1;
                if left.remove(&key) {
                    if matches!(at, Location::Pack { .. }) {
                        live_packs.insert(key);
                    }
                } else if !live_packs.contains(&key) {
                    audit.missing.push(segno);
                }
            }
            Named::Page(_) => {
                left.remove(&key);
            }
            Named::Dead { .. } | Named::Replaced { .. } | Named::Retired(_) => {
                waiting.insert(key);
            }
            Named::Pack { no, entry } => {
                waiting.insert(key);
                packs.insert(no, entry);
            }
        }
        true
    })?;
    audit.wrong_packs = check_packs(&packs, packed);
    audit.missing.sort_unstable();
    audit.pending = waiting.iter().filter(|k| left.remove(*k)).count();
    audit.unreferenced = left.into_iter().collect();
    audit.unreferenced.sort();
    Ok(audit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segtable::testing::{at_epoch, merge, table, NoPages};
    use crate::segtable::{Change, Live, Location, Object, ObjectName, TableRoot};
    use crate::{BucketOp, Fault, FaultBucket, MemObjectStore};

    fn keys() -> VolumeKeys {
        VolumeKeys::new("r", "v").unwrap()
    }

    fn name(epoch: u32, gen: u64, n: u32) -> ObjectName {
        ObjectName { epoch, gen, n }
    }

    /// What a store that refuses a batch does not get a second time, and what
    /// it gets instead.
    /// What `check_packs` says about a pack of 100 bytes with segments 7 and
    /// 9, after `spoil`.
    fn checked(
        spoil: impl FnOnce(&mut BTreeMap<u64, PackEntry>, &mut BTreeMap<u64, Vec<Packed>>),
    ) -> String {
        let name = |n| ObjectName {
            epoch: 1,
            gen: 2,
            n,
        };
        let entry = |n, segments, live_bytes| PackEntry {
            name: name(n),
            len: 100,
            segments,
            live_bytes,
            dead: None,
        };
        let part = |segno, n, offset| Packed {
            segno,
            name: name(n),
            offset,
            len: 30,
        };
        let mut packs = BTreeMap::from([(0, entry(0, 2, 60)), (1, entry(1, 1, 30))]);
        let mut packed = BTreeMap::from([
            (0, vec![part(9, 0, 70), part(7, 0, 0)]),
            (1, vec![part(8, 1, 0)]),
        ]);
        spoil(&mut packs, &mut packed);
        check_packs(&packs, packed).join("; ")
    }

    #[test]
    fn packs_are_checked_against_their_segments() {
        let edit = |f: fn(&mut PackEntry, &mut Vec<Packed>)| {
            checked(|packs, packed| f(packs.get_mut(&0).unwrap(), packed.get_mut(&0).unwrap()))
        };
        assert_eq!(edit(|_, _| ()), "");
        let dead = Some(crate::segtable::Dead { gen: 3, secs: 0 });
        assert_eq!(
            checked(|packs, packed| {
                let p = packs.get_mut(&0).unwrap();
                (p.segments, p.live_bytes, p.dead) = (0, 0, dead);
                packed.remove(&0);
            }),
            ""
        );
        for (found, want) in [
            (edit(|p, _| p.segments = 1), "pack 0 has 2 segments with 60"),
            (edit(|p, _| p.segments = 3), "pack 0 has 2 segments with 60"),
            (edit(|p, _| p.live_bytes = 61), "the table says 2 with 61"),
            (edit(|_, s| drop(s.pop())), "pack 0 has 1 segments with 30"),
            (
                checked(|packs, _| packs.get_mut(&0).unwrap().dead = dead),
                "pack 0 is dead, but has live",
            ),
            (
                edit(|_, s| s[0].name.n = 5),
                "segment 9 has another name for pack 0",
            ),
            (edit(|_, s| s[0].offset = 29), "segment 9 overlaps"),
            (edit(|_, s| s[0].offset = 0), "segment 9 overlaps"),
            (edit(|_, s| s[0].offset = 71), "segment 9 overlaps"),
            (
                checked(|packs, _| packs.retain(|no, _| *no != 0)),
                "segment 9 is in pack 0, which is unknown",
            ),
            (
                checked(|packs, packed| {
                    packs.get_mut(&1).unwrap().name.n = 0;
                    packed.get_mut(&1).unwrap()[0].name.n = 0;
                }),
                "packs 0 and 1 are the same object",
            ),
        ] {
            assert!(found.contains(want), "{found:?} without {want:?}");
        }
    }

    #[test]
    fn a_refused_batch_goes_as_single_deletes() {
        let mem = Arc::new(MemObjectStore::new());
        let keys: Vec<String> = (0..2500).map(|i| format!("d/{i:05}")).collect();
        let fill = || {
            let missing = |k: &&String| mem.get(k).unwrap().is_none();
            (keys.iter().filter(missing)).for_each(|k| mem.put(k, vec![1]).unwrap());
        };
        let failed = |r: Vec<io::Result<()>>| -> Vec<usize> {
            let r = r.into_iter().enumerate();
            r.filter_map(|(i, r)| r.err().map(|_| i)).collect()
        };
        let run = |faults: &[(BucketOp, &str, Fault)]| {
            fill();
            let net = FaultBucket::new(mem.clone());
            for (op, key, fault) in faults {
                net.fail_nth(*op, key, 1, *fault);
            }
            let single = AtomicBool::new(false);
            let failed = failed(delete_all(&net, &keys, &single));
            let calls = [BucketOp::DeleteMany, BucketOp::Delete].map(|op| net.calls(op));
            let left: Vec<usize> = (0..keys.len())
                .filter(|&i| mem.get(&keys[i]).unwrap().is_some())
                .collect();
            assert_eq!(left, failed);
            (failed, calls, single.into_inner())
        };
        use BucketOp::{Delete, DeleteMany};
        assert_eq!(run(&[]), (vec![], [3, 0], false));
        // The second batch is refused.
        let refuse = (DeleteMany, "d/01500", Fault::Broken);
        assert_eq!(run(&[refuse]), (vec![], [3, 1000], true));
        // One of its keys cannot be deleted in any way.
        let bad = (Delete, "d/01007", Fault::Broken);
        assert_eq!(run(&[refuse, bad]), (vec![1007], [3, 1000], false));
        // No answer at all: more requests would not help.
        let outage = (DeleteMany, "d/01500", Fault::Before);
        let second = (1000..2000).collect();
        assert_eq!(run(&[outage]), (second, [3, 0], false));

        // From then on no batch is tried.
        fill();
        let net = FaultBucket::new(mem.clone());
        let single = AtomicBool::new(true);
        assert!(failed(delete_all(&net, &keys[..40], &single)).is_empty());
        assert_eq!((net.calls(DeleteMany), net.calls(Delete)), (0, 40));
        assert!(delete_all(&net, &[], &single).is_empty());
        assert!(delete_all(&net, &[], &AtomicBool::new(false)).is_empty());
        assert_eq!((net.calls(DeleteMany), net.calls(Delete)), (0, 40));
    }

    /// The limits of what one commit takes out of the table.
    #[test]
    fn a_commit_drops_a_bounded_part() {
        let of = |it: &mut dyn Iterator<Item = u64>| to_drop(&it.collect());
        assert!(of(&mut (5..5)).is_empty());
        assert!(of(&mut (7..900)).into_iter().eq(7..900));
        // Pages: the first one has only 54 of these.
        let page = PAGE_ENTRIES;
        let want = 10..DROP_PAGES as u64 * page;
        assert!(of(&mut (10..1 << 20)).into_iter().eq(want));
        // Runs.
        let apart = |n: u64| (0..n).map(|i| i * 2);
        assert!(of(&mut apart(5000)).into_iter().eq(apart(DROP_RUNS as u64)));
    }

    /// Everything that a table can name is waited for or live; the rest is
    /// not referenced. Only objects of older epochs are deleted.
    #[test]
    fn what_no_part_of_the_manifest_names_is_unreferenced() {
        let k = keys();
        let mem = Arc::new(MemObjectStore::new());
        let store: Arc<dyn Bucket> = mem.clone();
        let mut m = Manifest::genesis("v", "n", [1; 16], 1 << 20);
        let old = Location::Copy(name(1, 1, 0));
        let segments = [
            (0, at_epoch(1), 512, 4),
            (1, old, 512, 1),
            (2, at_epoch(1), 512, 0),
            (3, at_epoch(1), 512, 3),
        ];
        let merged = merge(&table(512, &segments), &NoPages, 1, 1);
        let mut named = Vec::new();
        for (page, raw) in &merged.pages {
            store.put_create(&k.page(page), raw.clone()).unwrap();
            named.push(k.page(page));
        }
        let mut t = merged.root;
        let at = Location::Copy(name(1, 1, 7));
        let (segno, held) = (3, 3);
        t.record(Change::Move { segno, at, held }).unwrap();
        for what in [
            Object::Segment { segno: 1, epoch: 1 },
            Object::Page(name(1, 1, 90)),
        ] {
            t.retire(what, 1, 0).unwrap();
            named.push(k.object(&what));
        }
        (m.table, m.blocks_in_use, m.next_block) = (Arc::new(t), 8, 4 * 512);
        m.epoch = 2;
        let log = ManifestLog::in_bucket(store.clone(), &k);
        log.create(&m).unwrap();

        named.extend([0, 2, 3].map(|segno| k.segment(1, segno)));
        named.extend([k.location(1, &old), k.location(3, &at)]);
        let orphans = [
            k.copy(1, 1, 1, 1),
            k.page(&name(1, 1, 91)),
            k.segment(0, 0),
            k.segment(1, 4),
        ];
        let not_yet = [
            k.copy(2, 1, 1, 0),
            k.page(&name(2, 1, 0)),
            k.segment(2, 4),
            k.segment(3, 4),
        ];
        let pages = [&named[..], &orphans, &not_yet].concat();
        let pages = pages.iter().filter(|key| k.parse_page(key).is_some());
        let pages = pages.count();
        for key in [&named[..], &orphans, &not_yet].concat() {
            let _ = store.put_create(&key, vec![1]);
        }
        let mut unreferenced = [orphans.clone(), not_yet].concat();
        unreferenced.sort();
        let want = SegmentAudit {
            objects: named.len() + 8 - pages,
            packs: 0,
            pages,
            live: 3,
            missing: vec![],
            wrong_packs: vec![],
            // Segment 2, the old place of 3, and what is retired.
            pending: 4,
            unreferenced,
        };
        assert_eq!(audit_segments(&store, &k, &m).unwrap(), want);

        let mut deleted = Vec::new();
        let report = |key: &str| deleted.push(key.to_string());
        assert_eq!(
            delete_orphans(&store, &log, &k, Duration::ZERO, report).unwrap(),
            4
        );
        assert_eq!(deleted, orphans);
        store.delete(&k.location(3, &at)).unwrap();
        assert_eq!(audit_segments(&store, &k, &m).unwrap().missing, [3]);
        // Without the table nobody knows what is an orphan.
        store.put_create(&orphans[2], vec![1]).unwrap();
        store.delete(&named[0]).unwrap();
        audit_segments(&store, &k, &m).unwrap_err();
        let before = mem.object_keys();
        delete_orphans(&store, &log, &k, Duration::ZERO, |_| ()).unwrap_err();
        assert_eq!(mem.object_keys(), before);
    }

    #[test]
    fn compaction_must_save_enough() {
        let policy = GcPolicy::default();
        // (blocks in the object, live ones, worth it)
        for (held, live, yes) in [
            (512, 10, true),
            (512, 128, true),
            (512, 129, false),
            (70, 5, true),
            (69, 5, true),
            (68, 5, false),
            (60, 5, false),
            (1, 1, false),
        ] {
            assert_eq!(policy.gains(live, held), yes, "{live} of {held}");
        }
        let mut m = Manifest::genesis("v", "n", [1; 16], 1 << 20);
        let at = at_epoch(1);
        let segments = [
            (0, at, 100, 20),
            (1, at, 30, 10),
            (2, Location::Copy(name(1, 1, 0)), 12, 10),
            (3, at, 512, 200),
            (4, at, 512, 1),
            (5, at, 512, 0),
        ];
        // Decided by what is in pages.
        m.table = Arc::new(table(512, &segments));
        let none = (Vec::new(), None);
        assert_eq!(
            compaction_candidates(&m, &NoPages, &policy, 0).unwrap(),
            none
        );
        let k = keys();
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let merged = merge(&m.table, &NoPages, 1, 1);
        for (page, raw) in merged.pages {
            store.put_create(&k.page(&page), raw).unwrap();
        }
        m.table = Arc::new(merged.root);
        let dev = SegmentDevice::read_only(store, k, &m).unwrap();
        let of = |from| {
            let (found, more) = compaction_candidates(&m, &dev, &policy, from).unwrap();
            (found.iter().map(|c| c.segno).collect::<Vec<_>>(), more)
        };
        assert_eq!(of(0), (vec![4, 0], None), "the sparsest first");
        assert_eq!(of(1), (vec![4], None));
        let off = GcPolicy {
            compact_live_percent: 0,
            ..policy
        };
        assert_eq!(compaction_candidates(&m, &dev, &off, 0).unwrap(), none);
    }

    /// More segments in packs than one search looks at do not hide the one
    /// after them.
    #[test]
    fn a_search_goes_on_behind_packs() {
        let packed = PER_PASS as u64 + 10;
        let mut table = TableRoot::new(512, 0);
        let len = crate::segment::segment_bytes(3) as u32;
        for segno in 0..=packed {
            let (no, offset) = (segno / 50, segno % 50 * len as u64);
            let pack = name(1, 1, no as u32);
            if offset == 0 && segno < packed {
                let len = 50 * len as u64;
                let pack = Change::Pack {
                    no,
                    name: pack,
                    len,
                };
                table.record(pack).unwrap();
            }
            let at = Location::Pack {
                no,
                name: pack,
                offset,
                len,
            };
            let (at, held) = if segno < packed {
                (at, 3)
            } else {
                (at_epoch(1), 400)
            };
            let (live, dead) = (Live::first(1), None);
            let entry = Entry {
                held,
                live,
                at,
                dead,
            };
            table.record(Change::Add { segno, entry }).unwrap();
        }
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let merged = merge(&table, &NoPages, 1, 1);
        for (page, raw) in merged.pages {
            store.put_create(&keys().page(&page), raw).unwrap();
        }
        let mut m = Manifest::genesis("v", "n", [1; 16], 1 << 20);
        m.table = Arc::new(merged.root);
        let dev = SegmentDevice::read_only(store, keys(), &m).unwrap();
        // Also those of few blocks are worth it.
        let eager = GcPolicy {
            compact_live_percent: 60,
            ..GcPolicy::eager()
        };
        assert!(eager.gains(1, 3));
        for policy in [GcPolicy::default(), eager] {
            let search = |from| compaction_candidates(&m, &dev, &policy, from).unwrap();
            assert_eq!(search(0), (vec![], Some(PER_PASS as u64)));
            let (found, more) = search(PER_PASS as u64);
            assert_eq!(found.iter().map(|c| c.segno).collect::<Vec<_>>(), [packed]);
            assert_eq!(more, None);
        }
    }

    #[test]
    fn spread_covers_the_range() {
        let at = |v: u8, turn| spread(&[v; 16], turn);
        let mut tenths = [0; 10];
        for v in 0..=255 {
            for turn in 0..4 {
                let x = at(v, turn);
                assert!((0.0..=1.0).contains(&x));
                tenths[((x * 10.0) as usize).min(9)] += 1;
            }
        }
        assert!(tenths.iter().all(|&n| n > 50), "{tenths:?}");
        assert_eq!(at(3, 7), at(3, 7));
    }

    #[test]
    fn trim_bound_respects_count_and_age() {
        let policy = GcPolicy {
            keep_manifests: 3,
            manifest_min_age: Duration::from_secs(3600),
            ..GcPolicy::eager()
        };
        let old = Instant::now() - Duration::from_secs(7200);
        let known: Vec<(u64, Instant)> = (1..=10).map(|g| (g, old)).collect();
        assert_eq!(trim_bound(10, &known, &policy, None), 7);
        let mut fresh = known.clone();
        fresh[4].1 = Instant::now();
        assert_eq!(
            trim_bound(10, &fresh, &policy, None),
            5,
            "stops at the first young one"
        );
        assert_eq!(trim_bound(2, &known, &policy, None), 0);
        assert_eq!(trim_bound(10, &known, &policy, Some(4)), 4, "pin");
    }
}
