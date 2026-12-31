//! Garbage collection of an object volume (plan step 2a; design
//! "Readers and garbage collection").
//!
//! Three kinds of garbage:
//!
//! - **Dead segments**: no live block in a committed manifest. Block
//!   numbers are never reused, so a segment that is dead in generation
//!   `d` stays dead in every later one; only readers of generations
//!   before `d` may still need it. The owner records it in the
//!   manifest's `dead_segments` with `d` and the time, and once
//!   [`GcPolicy::min_generations`] generations and
//!   [`GcPolicy::min_delay`] have passed, moves its key into the
//!   manifest's `gc_intent`. After that manifest commits, the keys are
//!   deleted; a key leaves the intent only in a commit after its delete
//!   succeeded, so a restarted owner (or a new one) resumes the list.
//! - **Orphans**: segments and compacted copies uploaded but never
//!   committed (a crash between upload and manifest, or a replaced owner
//!   still uploading). See below.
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
//! Pins (step 2b, [`crate::pins`]): a segment that died in generation
//! `d` is kept while a live pin names a generation below `d`, and no
//! manifest at or above the lowest pin is trimmed.
//!
//! # Orphans
//!
//! An owner looks for the orphans of *earlier* epochs only. Nothing can
//! need them: the takeover created the generation that a commit of the
//! earlier owner would have had to create, so no commit names them, and
//! readers open committed manifests only. The manifest lists the earlier
//! epochs that may have left something (`old_epochs`), each with its last
//! committed segment boundary and the generation from which on its copies
//! are not accounted for, so that a search lists only that part.
//!
//! Each epoch is searched twice, counted from its end: once after
//! [`GcPolicy::min_delay`], and once after [`GcPolicy::settle_delay`] for
//! uploads that were still under way. The next commit notes the first search
//! and drops the epoch after the second one. The list goes from owner to
//! owner with the time each epoch ended, so the searches get done also if no
//! owner stays that long. It holds at most
//! [`crate::manifest::MAX_OLD_EPOCHS`] epochs. What is left of an epoch
//! dropped for that, or arrives later still, for example from a machine that
//! slept, only costs space; `churnfs-fsck --delete-orphans` finds it
//! ([`delete_orphans`]).
//!
//! An owner deletes copies of its *own* epoch only through the deletion
//! list of a commit that does not name them. Names are never used twice, so
//! no later commit can name them either.
//!
//! # Cost at rest
//!
//! A housekeeping pass sends requests only if there is something to do: no
//! object is listed because it exists.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::keys::VolumeKeys;
use crate::manifest::{DeadSegment, GcIntent, Manifest, ManifestLog};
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
    /// a delete, a commit and an entry in every later manifest.
    pub compact_min_saving: u32,
    /// Segments compacted per round.
    pub compact_batch: usize,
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
    /// Deleting one object of the deletion list.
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

/// Fill in `next`'s GC bookkeeping, given the manifest it follows.
///
/// - Segments that died since `prev` join `dead_segments`.
/// - `gc_intent` keeps the keys of `prev`'s intent whose delete has not
///   been confirmed (`deleted`), plus the dead segments that became
///   deletable, which leave `dead_segments`. `min_pin` is the lowest
///   generation a live reader holds.
pub fn plan_commit(
    prev: &Manifest,
    next: &mut Manifest,
    keys: &VolumeKeys,
    policy: &GcPolicy,
    now_secs: u64,
    deleted: &HashSet<String>,
    min_pin: Option<u64>,
) {
    let sb = next.segment_blocks as u64;
    let live: HashSet<u64> = next.seg_live.iter().map(|&(s, _)| s).collect();
    let mut dead: Vec<DeadSegment> = prev
        .dead_segments
        .iter()
        .copied()
        .filter(|d| !live.contains(&d.segno))
        .collect();
    let known: HashSet<u64> = dead.iter().map(|d| d.segno).collect();
    // Segments that could have died: live in prev, or written since.
    let written_since = prev.next_block / sb..next.next_block.div_ceil(sb);
    let candidates: BTreeSet<u64> = prev
        .seg_live
        .iter()
        .map(|&(s, _)| s)
        .chain(written_since)
        .collect();
    for segno in candidates {
        if !live.contains(&segno) && !known.contains(&segno) {
            dead.push(DeadSegment {
                segno,
                died_gen: next.generation,
                died_secs: now_secs,
            });
        }
    }
    dead.sort_unstable_by_key(|d| d.segno);

    let mut intent: Vec<String> = prev
        .gc_intent
        .keys
        .iter()
        .filter(|k| !deleted.contains(*k))
        .cloned()
        .collect();
    let mut decided_gen = prev.gc_intent.decided_gen;
    let min_delay = policy.min_delay.as_secs();
    let ripe = |gen: u64, secs: u64| {
        gen + policy.min_generations.max(2) <= next.generation
            && now_secs.saturating_sub(secs) >= min_delay
            && min_pin.is_none_or(|p| p >= gen)
    };
    let mut gone_overrides = HashSet::new();
    dead.retain(|d| {
        let ripe = ripe(d.died_gen, d.died_secs);
        if ripe {
            if let Some(key) = next.segment_key(keys, d.segno) {
                intent.push(key);
                decided_gen = next.generation;
            }
            gone_overrides.insert(d.segno);
        }
        !ripe
    });
    next.dead_segments = dead;
    next.overrides
        .retain(|o| !gone_overrides.contains(&o.segno));
    next.compacted.retain(|c| !gone_overrides.contains(&c.0));
    let retired = std::mem::take(&mut next.retired);
    for r in retired {
        if ripe(r.retired_gen, r.retired_secs) {
            intent.push(r.key);
            decided_gen = next.generation;
        } else {
            next.retired.push(r);
        }
    }
    next.gc_intent = if intent.is_empty() {
        GcIntent::default()
    } else {
        GcIntent {
            decided_gen,
            keys: intent,
        }
    };
}

/// A segment that may be worth compacting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate {
    pub segno: u64,
    pub live: u32,
    /// Is it known how many blocks its object holds? If not, it counted as
    /// full: ask, then decide with [`GcPolicy::gains`].
    pub sure: bool,
}

impl GcPolicy {
    /// Is it worth compacting an object of `held` blocks, `live` of them
    /// live?
    pub fn gains(&self, live: u32, held: u32) -> bool {
        live as u64 * 100 <= held as u64 * self.compact_live_percent as u64
            && held.saturating_sub(live) >= self.compact_min_saving
    }
}

/// Segments of `m` that may be worth compacting: sealed, with live blocks,
/// few enough of them live. Sparsest first. `sizes` is how many blocks the
/// objects hold that the owner has asked for.
pub fn compaction_candidates(
    m: &Manifest,
    policy: &GcPolicy,
    sizes: &HashMap<u64, u32>,
) -> Vec<Candidate> {
    if policy.compact_live_percent == 0 {
        return Vec::new();
    }
    let sealed = m.next_block / m.segment_blocks as u64;
    let mut c: Vec<Candidate> = m
        .seg_live
        .iter()
        .filter_map(|&(segno, live)| {
            let held = match m.compacted.binary_search_by_key(&segno, |c| c.0) {
                Ok(i) => Some(m.compacted[i].1),
                Err(_) => sizes.get(&segno).copied(),
            };
            let gains = policy.gains(live, held.unwrap_or(m.segment_blocks));
            (segno < sealed && gains).then_some(Candidate {
                segno,
                live,
                sure: held.is_some(),
            })
        })
        .collect();
    c.sort_by_key(|c| (c.live, c.segno));
    c
}

/// Does an idle volume need a commit to make GC progress? `min_pin` as
/// last seen: a segment a reader holds waits for the pin to move.
pub fn has_ripe_work(
    last: &Manifest,
    policy: &GcPolicy,
    now_secs: u64,
    deleted: &HashSet<String>,
    min_pin: Option<u64>,
) -> bool {
    let min_delay = policy.min_delay.as_secs();
    let due = |gen: u64, secs: u64| {
        now_secs.saturating_sub(secs) >= min_delay && min_pin.is_none_or(|p| p >= gen)
    };
    last.dead_segments
        .iter()
        .any(|d| due(d.died_gen, d.died_secs))
        || last
            .retired
            .iter()
            .any(|r| due(r.retired_gen, r.retired_secs))
        || last.gc_intent.keys.iter().any(|k| deleted.contains(k))
}

/// The keys in `listing` that owners before `m`'s abandoned, `m` being the
/// newest manifest and its owner the caller: segments of older epochs at
/// numbers the epoch map gives to another epoch, and compacted copies of
/// older epochs, unless `m` names them as an override, retired or to be
/// deleted. Keys of the owner's epoch and of newer ones are never among
/// them, nor is any key with an unknown form.
pub fn orphans<'a>(
    m: &'a Manifest,
    keys: &'a VolumeKeys,
    listing: &'a [String],
) -> impl Iterator<Item = &'a String> + 'a {
    let named = named_keys(m);
    listing.iter().filter(move |k| {
        if named.contains(k.as_str()) {
            return false;
        }
        if let Some(c) = keys.parse_copy(k) {
            return c.epoch < m.epoch;
        }
        let Some((epoch, segno)) = keys.parse_segment(k) else {
            return false;
        };
        epoch < m.epoch && m.epoch_of_segment(segno) != Some(epoch)
    })
}

/// The keys that `m` holds as such.
fn named_keys(m: &Manifest) -> HashSet<&str> {
    let overrides = m.overrides.iter().map(|o| &o.key);
    let retired = m.retired.iter().map(|r| &r.key);
    overrides
        .chain(retired)
        .chain(&m.gc_intent.keys)
        .map(String::as_str)
        .collect()
}

/// Those of `candidates` that `m` does not name in any way: not as a live
/// or a dead segment, a compacted copy, a replaced object or one to be
/// deleted.
pub fn unnamed(m: &Manifest, keys: &VolumeKeys, mut candidates: Vec<String>) -> Vec<String> {
    let named = named_keys(m);
    candidates.retain(|k| {
        let segment = keys.parse_segment(k).is_some_and(|(_, segno)| {
            let live = m.seg_live.binary_search_by_key(&segno, |l| l.0).is_ok();
            let dead = m.dead_segments.binary_search_by_key(&segno, |d| d.segno);
            (live || dead.is_ok()) && m.segment_key(keys, segno).as_ref() == Some(k)
        });
        !segment && !named.contains(k.as_str())
    });
    candidates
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

/// The bucket's segment objects against a manifest (fsck, tests).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SegmentAudit {
    /// Segments and compacted copies in the bucket.
    pub objects: usize,
    /// Segments with live blocks.
    pub live: usize,
    /// Live segments whose object is missing: data loss.
    pub missing: Vec<u64>,
    /// Objects waiting for GC (dead segments and the deletion list).
    pub pending: usize,
    /// Objects the manifest does not account for: orphans, or segments
    /// the owner uploaded after this manifest.
    pub unreferenced: Vec<String>,
}

/// Every segment and compacted copy of the volume.
fn list_objects(bucket: &dyn Bucket, keys: &VolumeKeys) -> io::Result<Vec<String>> {
    let mut all = bucket.list_after(&keys.seg_root(), None)?;
    all.extend(bucket.list_after(&keys.copy_root(), None)?);
    Ok(all)
}

/// Delete what earlier owners left behind and the searches after a takeover
/// did not find. Lists all objects of the volume, so only on demand (fsck).
/// The volume may be in use.
///
/// Deletes a key only if
/// - it is a segment or copy of an epoch below the newest manifest's: no
///   commit of that epoch can follow, and later commits name an object of
///   an older epoch only if the one before did,
/// - no retained manifest names it, so no reader can need it,
/// - it was there `delay` ago already.
///
/// `report` is called before each delete. Returns how many were deleted.
pub fn delete_orphans(
    bucket: &dyn Bucket,
    log: &ManifestLog,
    keys: &VolumeKeys,
    delay: Duration,
    mut report: impl FnMut(&str),
) -> io::Result<u64> {
    let before: HashSet<String> = list_objects(bucket, keys)?.into_iter().collect();
    std::thread::sleep(delay);
    let mut found = list_objects(bucket, keys)?;
    found.retain(|k| before.contains(k));
    drop(before);
    // After the listings: what an owner uploaded since is not in them.
    let mut epoch = None;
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
        let epoch = *epoch.get_or_insert(m.epoch);
        found.retain(|k| {
            let of = keys.parse_segment(k).map(|(e, _)| e);
            of.or(keys.parse_copy(k).map(|c| c.epoch))
                .is_some_and(|e| e < epoch)
        });
        found = unnamed(&m, keys, found);
    }
    if epoch.is_none() {
        return Err(io::Error::new(io::ErrorKind::NotFound, "no manifest"));
    }
    for k in &found {
        report(k);
        bucket.delete(k)?;
    }
    Ok(found.len() as u64)
}

pub fn audit_segments(
    bucket: &dyn Bucket,
    keys: &VolumeKeys,
    m: &Manifest,
) -> io::Result<SegmentAudit> {
    let listing: HashSet<String> = list_objects(bucket, keys)?.into_iter().collect();
    let mut audit = SegmentAudit {
        objects: listing.len(),
        live: m.seg_live.len(),
        ..Default::default()
    };
    let mut accounted: HashSet<String> = HashSet::new();
    for &(segno, _) in &m.seg_live {
        match m.segment_key(keys, segno) {
            Some(k) if listing.contains(&k) => {
                accounted.insert(k);
            }
            _ => audit.missing.push(segno),
        }
    }
    let pending = m
        .dead_segments
        .iter()
        .filter_map(|d| m.segment_key(keys, d.segno))
        .chain(m.retired.iter().map(|r| r.key.clone()))
        .chain(m.gc_intent.keys.iter().cloned());
    for k in pending {
        if listing.contains(&k) && accounted.insert(k) {
            audit.pending += 1;
        }
    }
    let mut unref: Vec<String> = listing.difference(&accounted).cloned().collect();
    unref.sort();
    audit.unreferenced = unref;
    Ok(audit)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys() -> VolumeKeys {
        VolumeKeys::new("r", "v").unwrap()
    }

    fn base() -> Manifest {
        let mut m = Manifest::genesis("v", "n", [1; 16], 1 << 20);
        m.segment_blocks = 4;
        m
    }

    #[test]
    fn dead_segments_ripen_after_generations_and_delay() {
        let k = keys();
        let policy = GcPolicy {
            min_delay: Duration::from_secs(10),
            ..GcPolicy::eager()
        };
        let mut prev = base();
        prev.generation = 5;
        prev.next_block = 12;
        prev.seg_live = vec![(0, 4), (1, 2), (2, 1)];
        let mut next = prev.next();
        next.next_block = 16;
        next.seg_live = vec![(0, 4), (2, 1)]; // 1 died, 3 written and freed
        plan_commit(&prev, &mut next, &k, &policy, 100, &HashSet::new(), None);
        let dead: Vec<u64> = next.dead_segments.iter().map(|d| d.segno).collect();
        assert_eq!(dead, vec![1, 3]);
        assert!(next.gc_intent.keys.is_empty());
        next.validate().unwrap();

        // Two generations later but too early: nothing.
        let mut a = next.next();
        plan_commit(&next, &mut a, &k, &policy, 105, &HashSet::new(), None);
        let mut b = a.next();
        plan_commit(&a, &mut b, &k, &policy, 105, &HashSet::new(), None);
        assert!(b.gc_intent.keys.is_empty());
        assert!(has_ripe_work(&b, &policy, 110, &HashSet::new(), None));
        assert!(!has_ripe_work(&b, &policy, 105, &HashSet::new(), None));
        // After the delay: both go to the intent and leave the dead list.
        let mut c = b.next();
        plan_commit(&b, &mut c, &k, &policy, 110, &HashSet::new(), None);
        assert!(c.dead_segments.is_empty());
        assert_eq!(c.gc_intent.keys, vec![k.segment(1, 1), k.segment(1, 3)]);
        assert_eq!(c.gc_intent.decided_gen, c.generation);
        // Unconfirmed deletes stay in the intent; confirmed ones leave.
        let mut d = c.next();
        let done: HashSet<String> = [k.segment(1, 1)].into_iter().collect();
        plan_commit(&c, &mut d, &k, &policy, 111, &done, None);
        assert_eq!(d.gc_intent.keys, vec![k.segment(1, 3)]);
        assert!(has_ripe_work(
            &d,
            &policy,
            111,
            &[k.segment(1, 3)].into_iter().collect(),
            None
        ));
    }

    #[test]
    fn a_pin_holds_segments_that_died_after_it() {
        let k = keys();
        let policy = GcPolicy::eager();
        let mut prev = base();
        prev.generation = 5;
        prev.next_block = 8;
        prev.seg_live = vec![(0, 4), (1, 4)];
        let mut next = prev.next();
        next.seg_live = vec![(0, 4)]; // segment 1 dies in generation 6
        plan_commit(&prev, &mut next, &k, &policy, 0, &HashSet::new(), Some(5));
        let mut gen = next;
        for _ in 0..3 {
            let mut n = gen.next();
            plan_commit(&gen, &mut n, &k, &policy, 0, &HashSet::new(), Some(5));
            gen = n;
        }
        assert!(gen.gc_intent.keys.is_empty(), "pinned at 5 < 6");
        assert!(!has_ripe_work(&gen, &policy, 0, &HashSet::new(), Some(5)));
        let mut n = gen.next();
        plan_commit(&gen, &mut n, &k, &policy, 0, &HashSet::new(), Some(6));
        assert_eq!(n.gc_intent.keys, vec![k.segment(1, 1)]);
    }

    #[test]
    fn orphans_are_other_epochs_the_map_does_not_use() {
        let k = keys();
        let mut m = base();
        m.next_block = 40;
        m = m.takeover("n2"); // epoch 2 from segno 10
        m.overrides = vec![crate::manifest::SegOverride {
            segno: 1,
            key: k.copy(1, 5, 1, 0),
        }];
        m.retired = vec![crate::manifest::RetiredKey {
            key: k.copy(1, 4, 1, 0),
            retired_gen: 1,
            retired_secs: 0,
        }];
        m.gc_intent.keys = vec![k.segment(1, 12), k.copy(1, 3, 1, 0)];
        let listing = vec![
            k.segment(1, 0),  // referenced
            k.segment(1, 10), // old owner wrote past the takeover point
            k.segment(2, 11), // our own epoch
            k.segment(3, 12), // a newer owner's
            k.segment(0, 3),  // a crashed create below the first epoch
            k.segment(1, 12), // to be deleted already
            "r/vol/v/seg/junk".to_string(),
            k.copy(1, 5, 1, 0), // override target
            k.copy(1, 4, 1, 0), // retired
            k.copy(1, 3, 1, 0), // to be deleted already
            k.copy(1, 5, 1, 1), // never committed
            k.copy(2, 5, 1, 1), // our own epoch
            k.copy(3, 5, 1, 1), // a newer owner's
        ];
        let got: Vec<&String> = orphans(&m, &k, &listing).collect();
        assert_eq!(
            got,
            [&k.segment(1, 10), &k.segment(0, 3), &k.copy(1, 5, 1, 1)]
        );
    }

    #[test]
    fn unnamed_keeps_only_what_no_part_of_the_manifest_names() {
        let k = keys();
        let mut m = base();
        m.next_block = 20;
        m.seg_live = vec![(0, 4), (1, 1)];
        m.dead_segments = vec![DeadSegment {
            segno: 2,
            died_gen: 1,
            died_secs: 0,
        }];
        m.overrides = vec![crate::manifest::SegOverride {
            segno: 1,
            key: k.copy(1, 1, 1, 0),
        }];
        m.retired = vec![crate::manifest::RetiredKey {
            key: k.segment(1, 1),
            retired_gen: 1,
            retired_secs: 0,
        }];
        m.gc_intent.keys = vec![k.segment(1, 3)];
        let named = [
            k.segment(1, 0),
            k.segment(1, 1),
            k.segment(1, 2),
            k.segment(1, 3),
            k.copy(1, 1, 1, 0),
        ];
        let not = [k.segment(1, 4), k.segment(0, 0), k.copy(1, 1, 1, 1)];
        let all = [&named[..], &not[..]].concat();
        assert_eq!(unnamed(&m, &k, all), not);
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
        let mut m = base();
        m.segment_blocks = 512;
        m.next_block = 4 * 512 + 1;
        m.seg_live = vec![(0, 20), (1, 10), (2, 10), (3, 200), (4, 1)];
        m.compacted = vec![(2, 12)];
        let sure = |segno, live, sure| Candidate { segno, live, sure };
        let mut sizes = HashMap::new();
        assert_eq!(
            compaction_candidates(&m, &policy, &sizes),
            [sure(1, 10, false), sure(0, 20, false)]
        );
        sizes.insert(1, 30);
        sizes.insert(0, 100);
        assert_eq!(
            compaction_candidates(&m, &policy, &sizes),
            [sure(0, 20, true)]
        );
        let off = GcPolicy {
            compact_live_percent: 0,
            ..policy
        };
        assert_eq!(compaction_candidates(&m, &off, &sizes), []);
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
