//! Garbage collection of an object volume (plan step 2a; design
//! "Readers and garbage collection").
//!
//! Three kinds of garbage:
//!
//! - **Dead segments and retired objects**: what a committed generation
//!   needed and later ones do not. The segment table
//!   ([`crate::segtable`]) records them with the first generation `d` that
//!   does not need them, and the time: a segment without live blocks is
//!   dead, and a replaced page of the table or the old object of a segment
//!   that moved is retired. Block numbers and names are never reused, so
//!   what is dead or retired stays that way, and only readers of
//!   generations before `d` may still need it. See "Deleting" below.
//! - **Orphans**: segments, compacted copies and table pages uploaded but
//!   never committed (a crash between upload and manifest, or a replaced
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
//! The next commit after that takes what is deleted out of the table. If it
//! never comes, the next owner deletes once more, which does no harm.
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
//! pages it is what comes after the last committed generation.
//!
//! What is found is compared with the table of the head. Segments and pages
//! are deleted at once. A copy is retired instead: it may have been committed
//! and replaced since, and then a pinned reader can still need it. Retired
//! twice is harmless.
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
//! object is listed because it exists.

use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::keys::VolumeKeys;
use crate::manifest::{Manifest, ManifestLog};
use crate::segment::{is_missing_page, SegmentDevice};
use crate::segtable::{Entry, Named, PageSource, TableError};
use crate::Bucket;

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

/// Objects deleted per pass, of dead segments and of retired objects each,
/// and entries that a pass of the compaction looks at.
pub(crate) const PER_PASS: usize = 1024;

/// Deletes under way at once in a pass.
pub(crate) const DELETE_CONCURRENCY: usize = 16;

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
    /// Segments and compacted copies in the bucket.
    pub objects: usize,
    /// Pages of the segment table in the bucket.
    pub pages: usize,
    /// Segments that are not dead.
    pub live: usize,
    /// Those of them whose object is missing: data loss.
    pub missing: Vec<u64>,
    /// Objects waiting for GC: dead segments, and retired or replaced
    /// objects.
    pub pending: usize,
    /// Objects the manifest does not account for: orphans, or what the
    /// owner uploaded after this manifest.
    pub unreferenced: Vec<String>,
}

/// Every segment, compacted copy and table page of the volume.
fn list_objects(bucket: &dyn Bucket, keys: &VolumeKeys) -> io::Result<Vec<String>> {
    let mut all = bucket.list_after(&keys.seg_root(), None)?;
    all.extend(bucket.list_after(&keys.copy_root(), None)?);
    all.extend(bucket.list_after(&keys.page_root(), None)?);
    Ok(all)
}

/// Delete what earlier owners left behind and the searches after a takeover
/// did not find. Lists all objects of the volume and reads its whole table,
/// so only on demand (fsck). The volume may be in use.
///
/// Deletes a key only if
/// - it is a segment, a copy or a table page of an epoch below the newest
///   manifest's: no commit of that epoch can follow, and later commits name
///   an object of an older epoch only if the one before did,
/// - no retained manifest names it, so no reader can need it,
/// - it was there `delay` ago already.
///
/// If a page of the newest table cannot be read, nothing is deleted. One
/// that is missing in an older table was collected: then no reader needs
/// that generation any more.
///
/// `report` is called before each delete. Returns how many were deleted.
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
                let page = || keys.parse_page(k).map(|p| p.epoch as u64);
                (keys.parse_segment(k).map(|(e, _)| e))
                    .or_else(|| keys.parse_copy(k).map(|c| c.epoch))
                    .or_else(page)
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
    for k in &found {
        report(k);
        bucket.delete(k)?;
    }
    Ok(found.len() as u64)
}

fn named_key(keys: &VolumeKeys, named: &Named) -> String {
    match named {
        Named::Live { segno, at } | Named::Dead { segno, at } | Named::Replaced { segno, at } => {
            keys.location(*segno, at)
        }
        Named::Pack(name) => keys.pack(name),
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
    let mut audit = SegmentAudit {
        objects: left.len() - pages,
        pages,
        ..Default::default()
    };
    let dev = SegmentDevice::read_only(Arc::clone(bucket), keys.clone(), m)?;
    let mut waiting = HashSet::new();
    m.table.objects(&dev, &mut |named| {
        let key = named_key(keys, &named);
        match named {
            Named::Live { segno, .. } => {
                audit.live += 1;
                if !left.remove(&key) {
                    audit.missing.push(segno);
                }
            }
            Named::Page(_) => {
                left.remove(&key);
            }
            Named::Dead { .. } | Named::Replaced { .. } | Named::Pack(_) | Named::Retired(_) => {
                waiting.insert(key);
            }
        }
        true
    })?;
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
    use crate::segtable::{Change, Location, Object, ObjectName};
    use crate::MemObjectStore;

    fn keys() -> VolumeKeys {
        VolumeKeys::new("r", "v").unwrap()
    }

    fn name(epoch: u32, gen: u64, n: u32) -> ObjectName {
        ObjectName { epoch, gen, n }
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
            pages,
            live: 3,
            missing: vec![],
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
