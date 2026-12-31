//! Space maps: how a filesystem hands out and takes back block numbers.
//!
//! - [`SpaceMap::Bitmap`]: today's file-image allocator. Blocks are
//!   reused; a paged free-space bitmap is persisted on every commit.
//! - [`SpaceMap::Bump`]: the object-volume allocator of the shared
//!   design (`docs/shared-object-design.md`, "Segments and block
//!   addresses"). Block numbers are append-only and never reused, so
//!   there is no bitmap: a bump pointer plus a live-block count per
//!   segment, which tells GC when a segment's object can be deleted.
//!
//! The engine allocates, frees (after the two-generation deferred-free
//! window) and reports free space through [`SpaceMap`]; only the
//! file-image persistence and `check()` paths reach into the bitmap.

use std::collections::BTreeMap;
use std::io;
use std::ops::Range;

use crate::bitmap::PagedBitmap;

/// The allocator of one filesystem.
pub enum SpaceMap {
    Bitmap(PagedBitmap),
    Bump(BumpSpace),
}

impl SpaceMap {
    /// Allocate one block; `None` when the filesystem is full.
    pub fn alloc(&mut self) -> io::Result<Option<u64>> {
        match self {
            SpaceMap::Bitmap(b) => b.alloc(),
            SpaceMap::Bump(b) => Ok(b.alloc()),
        }
    }

    /// Allocate exactly `block` if that is possible (contiguity hint).
    /// A bitmap takes any free block; a bump allocator only the next one.
    pub fn alloc_at(&mut self, block: u64) -> io::Result<bool> {
        match self {
            SpaceMap::Bitmap(b) => b.alloc_at(block),
            SpaceMap::Bump(b) => Ok(b.alloc_at(block)),
        }
    }

    /// Return a block whose deferred-free window has passed: no
    /// committed generation still references it.
    pub fn release(&mut self, block: u64) -> io::Result<()> {
        match self {
            SpaceMap::Bitmap(b) => b.clear(block),
            SpaceMap::Bump(b) => b.release(block),
        }
    }

    /// Blocks still available to allocate.
    pub fn free_count(&self) -> u64 {
        match self {
            SpaceMap::Bitmap(b) => b.free_count(),
            SpaceMap::Bump(b) => b.free_count(),
        }
    }

    pub fn bitmap_mut(&mut self) -> Option<&mut PagedBitmap> {
        match self {
            SpaceMap::Bitmap(b) => Some(b),
            SpaceMap::Bump(_) => None,
        }
    }

    pub fn bump(&self) -> Option<&BumpSpace> {
        match self {
            SpaceMap::Bump(b) => Some(b),
            SpaceMap::Bitmap(_) => None,
        }
    }

    pub fn bump_mut(&mut self) -> Option<&mut BumpSpace> {
        match self {
            SpaceMap::Bump(b) => Some(b),
            SpaceMap::Bitmap(_) => None,
        }
    }
}

/// A segment that got its first blocks since the last commit: its blocks
/// `0..held` were allocated, at least one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AddedSegment {
    pub segno: u64,
    pub held: u32,
}

/// What one commit changes in the space map. All blocks of `added` are live
/// first, then `freed` are not.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpaceDelta {
    /// Ascending.
    pub added: Vec<AddedSegment>,
    /// Ascending; they neither overlap nor touch, and may span segments.
    pub freed: Vec<Range<u64>>,
}

/// The totals of a space map, which a delta does not say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpaceTotals {
    pub next_block: u64,
    pub in_use: u64,
    pub logical_size: u64,
}

impl SpaceTotals {
    pub fn free_count(&self) -> u64 {
        self.logical_size.saturating_sub(self.in_use)
    }
}

/// The [`SpaceDelta`] of the next commit, while changes come in.
#[derive(Debug, Clone, Default)]
struct Collecting {
    added: Vec<AddedSegment>,
    /// First block -> end.
    freed: BTreeMap<u64, u64>,
}

impl Collecting {
    fn alloc(&mut self, segno: u64, held: u32) {
        match self.added.last_mut() {
            Some(a) if a.segno == segno => a.held = held,
            _ => self.added.push(AddedSegment { segno, held }),
        }
    }

    fn is_freed(&self, block: u64) -> bool {
        let before = self.freed.range(..=block).next_back();
        before.is_some_and(|(_, &end)| block < end)
    }

    /// `block` is not in `freed` yet.
    fn free(&mut self, block: u64) {
        let end = self.freed.remove(&(block + 1)).unwrap_or(block + 1);
        match self.freed.range_mut(..block).next_back() {
            Some((_, e)) if *e == block => *e = end,
            _ => {
                self.freed.insert(block, end);
            }
        }
    }
}

/// Append-only allocator with per-segment live counts.
///
/// "Full" is synthesized: a volume has a configured logical size, and
/// allocation fails once the blocks in use reach it (the design's
/// POSIX rule 4). Block numbers themselves are unbounded.
#[derive(Debug, Clone)]
pub struct BumpSpace {
    next_block: u64,
    segment_blocks: u64,
    logical_size: u64,
    in_use: u64,
    /// segno -> live blocks; segments with none are absent.
    seg_live: BTreeMap<u64, u32>,
    /// What changed since [`Self::take_delta`].
    delta: Collecting,
}

/// Compares the map, not how it came about.
impl PartialEq for BumpSpace {
    fn eq(&self, o: &Self) -> bool {
        self.totals() == o.totals()
            && self.segment_blocks == o.segment_blocks
            && self.seg_live == o.seg_live
    }
}

impl Eq for BumpSpace {}

impl BumpSpace {
    pub fn new(segment_blocks: u64, logical_size: u64) -> Self {
        assert!(segment_blocks > 0);
        Self {
            next_block: 0,
            segment_blocks,
            logical_size,
            in_use: 0,
            seg_live: BTreeMap::new(),
            delta: Collecting::default(),
        }
    }

    /// Restore from a manifest's persisted state. `in_use` must equal
    /// the sum of `seg_live`.
    pub fn restore(
        segment_blocks: u64,
        logical_size: u64,
        next_block: u64,
        seg_live: &[(u64, u32)],
    ) -> io::Result<Self> {
        let mut s = Self::new(segment_blocks, logical_size);
        s.next_block = next_block;
        for &(segno, live) in seg_live {
            if live == 0 || live as u64 > segment_blocks || segno * segment_blocks >= next_block {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("bad live count {live} for segment {segno}"),
                ));
            }
            s.seg_live.insert(segno, live);
            s.in_use += live as u64;
        }
        Ok(s)
    }

    pub fn alloc(&mut self) -> Option<u64> {
        if self.in_use >= self.logical_size {
            return None;
        }
        let b = self.next_block;
        self.next_block += 1;
        self.in_use += 1;
        let segno = b / self.segment_blocks;
        *self.seg_live.entry(segno).or_insert(0) += 1;
        let held = (b % self.segment_blocks + 1) as u32;
        self.delta.alloc(segno, held);
        Some(b)
    }

    pub fn alloc_at(&mut self, block: u64) -> bool {
        block == self.next_block && self.alloc().is_some()
    }

    /// After an error nothing is changed. A block that was released before
    /// the last commit is noticed only if its segment has no live block.
    pub fn release(&mut self, block: u64) -> io::Result<()> {
        let segno = block / self.segment_blocks;
        let bad = || {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("release of block {block}: segment {segno} has no live blocks"),
            )
        };
        if block >= self.next_block {
            return Err(bad());
        }
        if self.delta.is_freed(block) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("release of block {block}, which is free already"),
            ));
        }
        let live = self.seg_live.get_mut(&segno).ok_or_else(bad)?;
        *live -= 1;
        if *live == 0 {
            self.seg_live.remove(&segno);
        }
        self.in_use -= 1;
        self.delta.free(block);
        Ok(())
    }

    pub fn free_count(&self) -> u64 {
        self.totals().free_count()
    }

    pub fn totals(&self) -> SpaceTotals {
        SpaceTotals {
            next_block: self.next_block,
            in_use: self.in_use,
            logical_size: self.logical_size,
        }
    }

    /// What changed since this was called last, for a commit. That commit
    /// is the only one that gets it: whoever takes it must keep it until it
    /// is stored. Call [`Self::seal`] before, or the current segment would
    /// be in two deltas.
    pub fn take_delta(&mut self) -> SpaceDelta {
        debug_assert_eq!(self.next_block % self.segment_blocks, 0, "not sealed");
        let d = std::mem::take(&mut self.delta);
        SpaceDelta {
            added: d.added,
            freed: d.freed.into_iter().map(|(from, to)| from..to).collect(),
        }
    }

    /// Close the current segment: the next allocation starts at the
    /// next segment boundary. Returns that boundary. Called when a
    /// transaction group closes, so the segments it wrote can be sealed
    /// and uploaded while the next group allocates in fresh ones.
    pub fn seal(&mut self) -> u64 {
        self.next_block = self.next_block.div_ceil(self.segment_blocks) * self.segment_blocks;
        self.next_block
    }

    pub fn next_block(&self) -> u64 {
        self.next_block
    }

    pub fn in_use(&self) -> u64 {
        self.in_use
    }

    pub fn logical_size(&self) -> u64 {
        self.logical_size
    }

    pub fn set_logical_size(&mut self, blocks: u64) {
        self.logical_size = blocks;
    }

    pub fn segment_blocks(&self) -> u64 {
        self.segment_blocks
    }

    /// Live-block counts, ascending by segment.
    pub fn seg_live(&self) -> Vec<(u64, u32)> {
        self.seg_live.iter().map(|(&s, &l)| (s, l)).collect()
    }

    /// Segments below the seal point with no live blocks: candidates
    /// for deletion once nothing older (snapshots, pins, the deferred
    /// window) can reference them.
    pub fn dead_segments_below(&self, boundary: u64) -> impl Iterator<Item = u64> + '_ {
        let last = boundary / self.segment_blocks;
        (0..last).filter(|s| !self.seg_live.contains_key(s))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bump_allocates_append_only_and_counts_per_segment() {
        let mut s = BumpSpace::new(4, 100);
        let got: Vec<u64> = (0..6).map(|_| s.alloc().unwrap()).collect();
        assert_eq!(got, vec![0, 1, 2, 3, 4, 5]);
        assert_eq!(s.seg_live(), vec![(0, 4), (1, 2)]);
        s.release(1).unwrap();
        s.release(2).unwrap();
        assert_eq!(s.alloc(), Some(6), "freed numbers are never reused");
        assert_eq!(s.seg_live(), vec![(0, 2), (1, 3)]);
        assert_eq!(s.in_use(), 5);
        assert_eq!(s.free_count(), 95);
        s.release(0).unwrap();
        s.release(3).unwrap();
        assert_eq!(s.seg_live(), vec![(1, 3)]);
        assert_eq!(s.dead_segments_below(8).collect::<Vec<_>>(), vec![0]);
    }

    #[test]
    fn bump_seal_skips_to_boundary() {
        let mut s = BumpSpace::new(4, 100);
        s.alloc();
        assert_eq!(s.seal(), 4);
        assert_eq!(s.seal(), 4, "sealing at a boundary is a no-op");
        assert_eq!(s.alloc(), Some(4));
        assert!(!s.alloc_at(9));
        assert!(s.alloc_at(5));
    }

    #[test]
    fn bump_logical_size_is_enospc() {
        let mut s = BumpSpace::new(4, 3);
        for _ in 0..3 {
            s.alloc().unwrap();
        }
        assert_eq!(s.alloc(), None);
        assert_eq!(s.free_count(), 0);
        s.release(0).unwrap();
        assert_eq!(s.alloc(), Some(3), "space comes back after a release");
    }

    #[test]
    fn bump_rejects_bad_releases_and_restores() {
        let mut s = BumpSpace::new(4, 10);
        assert!(s.release(0).is_err());
        s.alloc();
        s.release(0).unwrap();
        assert!(s.release(0).is_err(), "double release");

        let mut a = BumpSpace::new(4, 100);
        for _ in 0..9 {
            a.alloc();
        }
        a.release(4).unwrap();
        let r = BumpSpace::restore(4, 100, a.next_block(), &a.seg_live()).unwrap();
        assert_eq!(r, a);
        assert!(
            BumpSpace::restore(4, 100, 4, &[(1, 1)]).is_err(),
            "segment past next_block"
        );
        assert!(
            BumpSpace::restore(4, 100, 8, &[(0, 5)]).is_err(),
            "more live than blocks"
        );
        assert!(BumpSpace::restore(4, 100, 8, &[(0, 0)]).is_err());
    }

    fn added(d: &SpaceDelta) -> Vec<(u64, u32)> {
        d.added.iter().map(|a| (a.segno, a.held)).collect()
    }

    #[test]
    fn delta_has_what_changed_since_the_last_one() {
        let mut s = BumpSpace::new(4, 1000);
        for _ in 0..6 {
            s.alloc();
        }
        s.seal();
        s.alloc();
        s.seal();
        s.seal();
        let d = s.take_delta();
        assert_eq!(added(&d), [(0, 4), (1, 2), (2, 1)]);
        assert_eq!(d.freed, []);
        assert_eq!(s.take_delta(), SpaceDelta::default());

        // Frees in any order become ranges, also across segments and in a
        // segment that is new.
        for _ in 0..3 {
            s.alloc();
        }
        for b in [5, 2, 13, 4, 0, 3, 8] {
            s.release(b).unwrap();
        }
        s.seal();
        let d = s.take_delta();
        assert_eq!(added(&d), [(3, 3)]);
        assert_eq!(d.freed, [0..1, 2..6, 8..9, 13..14]);
        assert_eq!(s.seg_live(), [(0, 1), (3, 2)]);
        let totals = SpaceTotals {
            next_block: 16,
            in_use: 3,
            logical_size: 1000,
        };
        assert_eq!(s.totals(), totals);
        assert_eq!(totals.free_count(), 997);
        assert_eq!(s.take_delta(), SpaceDelta::default());
    }

    /// Found although the segment has live blocks left.
    #[test]
    fn a_double_release_changes_nothing() {
        let mut s = BumpSpace::new(8, 100);
        for _ in 0..8 {
            s.alloc();
        }
        for b in [3, 4, 5] {
            s.release(b).unwrap();
        }
        let before = s.clone();
        for b in [3, 4, 5] {
            let e = s.release(b).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::InvalidData);
        }
        assert_eq!(s, before);
        assert_eq!(s.take_delta().freed, [3..6]);
    }

    #[test]
    fn space_map_dispatch() {
        let mut m = SpaceMap::Bump(BumpSpace::new(4, 10));
        assert_eq!(m.alloc().unwrap(), Some(0));
        assert!(m.alloc_at(1).unwrap());
        m.release(0).unwrap();
        assert_eq!(m.free_count(), 9);
        assert!(m.bitmap_mut().is_none());
        assert_eq!(m.bump().unwrap().in_use(), 1);
    }
}
