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
//! - **Orphan segments**: uploaded but never committed (a crash
//!   between upload and manifest, or a replaced owner still uploading).
//!   They live under an epoch older than the owner's and the manifest's
//!   epoch map does not point at them. Deleted once seen for
//!   [`GcPolicy::min_delay`]; segments of newer epochs are never
//!   touched (their owner replaced this one).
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

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::keys::VolumeKeys;
use crate::manifest::{DeadSegment, GcIntent, Manifest};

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
    /// How often the owner lists the bucket for orphans.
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
    /// Segments compacted per round.
    pub compact_batch: usize,
}

impl Default for GcPolicy {
    fn default() -> Self {
        Self {
            min_delay: Duration::from_secs(60),
            min_generations: 2,
            orphan_scan_interval: Duration::from_secs(60),
            idle_commit_interval: Duration::from_secs(1),
            keep_manifests: 16,
            manifest_min_age: Duration::from_secs(600),
            compact_live_percent: 25,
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
            orphan_scan_interval: Duration::ZERO,
            idle_commit_interval: Duration::ZERO,
            keep_manifests: 4,
            manifest_min_age: Duration::ZERO,
            // Off: tests that want compaction turn it on.
            compact_live_percent: 0,
            compact_batch: 64,
        }
    }
}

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

/// Segments worth compacting in `m`: sealed, with live blocks, at most
/// `percent`% of them live. Sparsest first.
pub fn compaction_candidates(m: &Manifest, percent: u32, limit: usize) -> Vec<(u64, u32)> {
    if percent == 0 {
        return Vec::new();
    }
    let sb = m.segment_blocks as u64;
    let sealed = m.next_block / sb;
    let mut c: Vec<(u64, u32)> = m
        .seg_live
        .iter()
        .copied()
        .filter(|&(s, live)| {
            // A compacted copy counts against what it holds.
            let held = match m.compacted.binary_search_by_key(&s, |c| c.0) {
                Ok(i) => m.compacted[i].1 as u64,
                Err(_) => sb,
            };
            s < sealed && (live as u64) * 100 <= held * percent as u64
        })
        .collect();
    c.sort_by_key(|&(s, live)| (live, s));
    c.truncate(limit);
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

/// Segment keys in `listing` (every key under the volume's `seg/`) that
/// `m`, the owner's newest manifest, never references: older epochs
/// than `m.epoch` at segment numbers the epoch map gives to another
/// epoch, and compacted copies of older epochs that are neither an
/// override nor retired (a compaction that never committed).
pub fn orphans<'a>(
    m: &Manifest,
    keys: &VolumeKeys,
    listing: &'a [String],
) -> impl Iterator<Item = &'a String> + 'a {
    let overrides: HashSet<String> = m
        .overrides
        .iter()
        .map(|o| o.key.clone())
        .chain(m.retired.iter().map(|r| r.key.clone()))
        .collect();
    let epoch = m.epoch;
    let map: Vec<(u64, u64)> = m
        .epoch_ranges
        .iter()
        .map(|r| (r.first_segno, r.epoch))
        .collect();
    let keys = keys.clone();
    listing.iter().filter(move |k| {
        if overrides.contains(k.as_str()) {
            return false;
        }
        if let Some((e, _, _)) = keys.parse_compacted(k) {
            return e < epoch;
        }
        let Some((e, segno)) = keys.parse_segment(k) else {
            return false;
        };
        if e >= epoch {
            return false;
        }
        let i = map.partition_point(|&(first, _)| first <= segno);
        let mapped = i.checked_sub(1).map(|i| map[i].1);
        mapped != Some(e)
    })
}

/// Orphans must be seen for the delay before they go; first sightings
/// are kept in memory (a restart only restarts the clock).
#[derive(Default)]
pub struct OrphanClock {
    first_seen: HashMap<String, Instant>,
}

impl OrphanClock {
    /// Record this scan's orphans; return those seen for `delay`.
    pub fn ripe(&mut self, current: &[String], delay: Duration) -> Vec<String> {
        let now = Instant::now();
        let current: HashSet<&String> = current.iter().collect();
        self.first_seen.retain(|k, _| current.contains(k));
        for k in &current {
            self.first_seen.entry((*k).clone()).or_insert(now);
        }
        self.first_seen
            .iter()
            .filter(|(_, &t)| now.duration_since(t) >= delay)
            .map(|(k, _)| k.clone())
            .collect()
    }

    pub fn forget(&mut self, key: &str) {
        self.first_seen.remove(key);
    }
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
    /// Segment objects in the bucket.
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

pub fn audit_segments(
    bucket: &dyn crate::Bucket,
    keys: &VolumeKeys,
    m: &Manifest,
) -> std::io::Result<SegmentAudit> {
    let listing: HashSet<String> = bucket
        .list_after(&keys.seg_root(), None)?
        .into_iter()
        .collect();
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
            key: k.segment(1, 99),
        }];
        let listing = vec![
            k.segment(1, 0),  // referenced
            k.segment(1, 99), // override target
            k.segment(1, 10), // old owner wrote past the takeover point
            k.segment(2, 11), // our own epoch
            k.segment(3, 12), // a newer owner's
            k.segment(0, 3),  // a crashed create below the first epoch
            "r/vol/v/seg/junk".to_string(),
        ];
        let got: Vec<&String> = orphans(&m, &k, &listing).collect();
        assert_eq!(got, vec![&k.segment(1, 10), &k.segment(0, 3)]);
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

    #[test]
    fn orphan_clock_waits_for_the_delay() {
        let mut c = OrphanClock::default();
        let a = vec!["a".to_string(), "b".to_string()];
        assert_eq!(c.ripe(&a, Duration::from_secs(60)), Vec::<String>::new());
        let mut got = c.ripe(&a, Duration::ZERO);
        got.sort();
        assert_eq!(got, a);
        assert_eq!(
            c.ripe(&["b".to_string()], Duration::ZERO),
            vec!["b".to_string()]
        );
    }
}
