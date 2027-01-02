//! Space maps: how a filesystem hands out and takes back block numbers.
//!
//! - [`SpaceMap::Bitmap`]: today's file-image allocator. Blocks are
//!   reused; a paged free-space bitmap is persisted on every commit.
//! - [`SpaceMap::Bump`]: the object-volume allocator of the shared
//!   design (`docs/shared-object-design.md`, "Segments and block
//!   addresses"). Block numbers are append-only and never reused, so
//!   there is no bitmap: a bump pointer, the number of blocks in use, and
//!   what changed since the last commit. Which blocks of each segment are
//!   live is in the table of the volume, not in memory.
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

/// `blocks`, in any order, as ranges: ascending, and they neither overlap nor
/// touch. The error is a block that is there twice.
pub fn ranges_of(mut blocks: Vec<u64>) -> Result<Vec<Range<u64>>, u64> {
    // Stable, because that is fast for a few ascending runs in a row.
    blocks.sort();
    let mut ranges: Vec<Range<u64>> = Vec::new();
    for b in blocks {
        match ranges.last_mut() {
            Some(r) if b < r.end => return Err(b),
            Some(r) if b == r.end => r.end += 1,
            _ => ranges.push(b..b + 1),
        }
    }
    Ok(ranges)
}

/// A block that is in both lists, each in the order of [`ranges_of`].
pub fn in_both(a: &[Range<u64>], b: &[Range<u64>]) -> Option<u64> {
    let (mut a, mut b) = (a.iter().peekable(), b.iter().peekable());
    while let (Some(x), Some(y)) = (a.peek(), b.peek()) {
        let first = x.start.max(y.start);
        if first < x.end.min(y.end) {
            return Some(first);
        }
        if x.end < y.end {
            a.next();
        } else {
            b.next();
        }
    }
    None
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

impl From<Collecting> for SpaceDelta {
    fn from(d: Collecting) -> Self {
        Self {
            added: d.added,
            freed: d.freed.into_iter().map(|(from, to)| from..to).collect(),
        }
    }
}

/// Append-only allocator. Its size follows the change since the last
/// commit, not the volume.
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
    /// What changed since [`Self::take_delta`].
    delta: Collecting,
    /// What was taken last, and the generation it was taken for.
    in_flight: Option<(u64, SpaceDelta)>,
    /// See [`Self::set_unlimited`].
    unlimited: bool,
}

/// Compares the totals, not how they came about.
impl PartialEq for BumpSpace {
    fn eq(&self, o: &Self) -> bool {
        self.totals() == o.totals() && self.segment_blocks == o.segment_blocks
    }
}

impl Eq for BumpSpace {}

impl BumpSpace {
    pub fn new(segment_blocks: u64, logical_size: u64) -> Self {
        // The table of a volume has 512 bits for each segment.
        assert!((1..=512).contains(&segment_blocks));
        Self {
            next_block: 0,
            segment_blocks,
            logical_size,
            in_use: 0,
            delta: Collecting::default(),
            in_flight: None,
            unlimited: false,
        }
    }

    /// Restore from a manifest's persisted state.
    pub fn restore(
        segment_blocks: u64,
        logical_size: u64,
        next_block: u64,
        in_use: u64,
    ) -> io::Result<Self> {
        if in_use > next_block {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{in_use} blocks in use, but only {next_block} were allocated"),
            ));
        }
        let mut s = Self::new(segment_blocks, logical_size);
        (s.next_block, s.in_use) = (next_block, in_use);
        Ok(s)
    }

    pub fn alloc(&mut self) -> Option<u64> {
        (self.unlimited || self.in_use < self.logical_size).then(|| self.alloc_beyond())
    }

    /// Let every allocation be like [`Self::alloc_beyond`], or not any more:
    /// for changes that found their space before, and are only repeated.
    pub fn set_unlimited(&mut self, unlimited: bool) {
        self.unlimited = unlimited;
    }

    /// [`Self::alloc`], also in a full volume: for what must be written down
    /// before anything can become free.
    pub fn alloc_beyond(&mut self) -> u64 {
        let b = self.next_block;
        self.next_block += 1;
        self.in_use += 1;
        let segno = b / self.segment_blocks;
        let held = (b % self.segment_blocks + 1) as u32;
        self.delta.alloc(segno, held);
        b
    }

    pub fn alloc_at(&mut self, block: u64) -> bool {
        block == self.next_block && self.alloc().is_some()
    }

    /// After an error nothing is changed. A block that was released before
    /// the last commit is found when the next one is made, see "No freed
    /// block is lost or freed twice" in [`crate::volume`].
    pub fn release(&mut self, block: u64) -> io::Result<()> {
        let bad = |what: &str| {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("release of block {block}, {what}"),
            ))
        };
        if block >= self.next_block {
            return bad("which was never allocated");
        }
        if self.delta.is_freed(block) {
            return bad("which is free already");
        }
        if self.in_use == 0 {
            return bad("but no block is in use");
        }
        self.in_use -= 1;
        self.delta.free(block);
        Ok(())
    }

    /// In how many pieces `release_last` releases `ranges`.
    pub fn pieces(&self, ranges: &[Range<u64>]) -> usize {
        let segment = |b: u64| b / self.segment_blocks;
        let of = |r: &Range<u64>| segment(r.end - 1) - segment(r.start) + 1;
        ranges.iter().map(of).sum::<u64>() as usize
    }

    /// Release blocks from the end of `queue`, at most `room` pieces of them:
    /// a piece is a run of blocks, listed in ascending order, within one
    /// segment. A block leaves the queue once it is released, so after an
    /// error the rest is still there.
    pub fn release_last(&mut self, queue: &mut Vec<u64>, room: usize) -> io::Result<()> {
        let (mut pieces, mut last) = (0, None);
        while let Some(&b) = queue.last() {
            let joins = last == Some(b + 1) && (b + 1) % self.segment_blocks != 0;
            if !joins {
                if pieces == room {
                    break;
                }
                pieces += 1;
            }
            self.release(b)?;
            queue.pop();
            last = Some(b);
        }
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

    /// What changed since this was called last, for the commit of
    /// `generation`. That commit is the only one that gets it: whoever takes
    /// it must keep it until it is stored. Call [`Self::seal`] before, or the
    /// current segment would be in two deltas.
    pub fn take_delta(&mut self, generation: u64) -> SpaceDelta {
        debug_assert_eq!(self.next_block % self.segment_blocks, 0, "not sealed");
        let d = SpaceDelta::from(std::mem::take(&mut self.delta));
        self.in_flight = Some((generation, d.clone()));
        d
    }

    /// The changes that the table of the volume may not have yet: those of
    /// the last commit that was staged, with its generation, and those since.
    /// For a check.
    pub fn changes(&self) -> (Option<(u64, SpaceDelta)>, SpaceDelta) {
        (self.in_flight.clone(), self.delta.clone().into())
    }

    /// Close the current segment: the next allocation starts at the
    /// next segment boundary. Returns that boundary. Called when a
    /// transaction group closes, so the segments it wrote can be sealed
    /// and uploaded while the next group allocates in fresh ones, and when a
    /// snapshot is made. A commit that is staged already does not change.
    pub fn seal(&mut self) -> u64 {
        self.next_block = self.boundary();
        self.next_block
    }

    /// What [`Self::seal`] would return.
    pub fn boundary(&self) -> u64 {
        self.next_block.next_multiple_of(self.segment_blocks)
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bump_allocates_append_only() {
        let mut s = BumpSpace::new(4, 100);
        let got: Vec<u64> = (0..6).map(|_| s.alloc().unwrap()).collect();
        assert_eq!(got, vec![0, 1, 2, 3, 4, 5]);
        s.release(1).unwrap();
        s.release(2).unwrap();
        assert_eq!(s.alloc(), Some(6), "freed numbers are never reused");
        assert_eq!(s.in_use(), 5);
        assert_eq!(s.free_count(), 95);
        s.release(0).unwrap();
        s.release(3).unwrap();
        assert_eq!(s.in_use(), 3);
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
        let r = BumpSpace::restore(4, 100, a.next_block(), a.in_use()).unwrap();
        assert_eq!(r, a);
        assert!(
            BumpSpace::restore(4, 100, 8, 9).is_err(),
            "more live than blocks"
        );
        let mut none = BumpSpace::restore(4, 100, 8, 0).unwrap();
        assert!(none.release(3).is_err(), "nothing is in use");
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
        assert_eq!(s.changes().0, None);
        let d = s.take_delta(7);
        assert_eq!(added(&d), [(0, 4), (1, 2), (2, 1)]);
        assert_eq!(d.freed, []);
        assert_eq!(s.changes(), (Some((7, d)), SpaceDelta::default()));
        assert_eq!(s.take_delta(8), SpaceDelta::default());

        // Frees in any order become ranges, also across segments and in a
        // segment that is new.
        for _ in 0..3 {
            s.alloc();
        }
        for b in [5, 2, 13, 4, 0, 3, 8] {
            s.release(b).unwrap();
        }
        s.seal();
        assert_eq!(s.changes().0, Some((8, SpaceDelta::default())));
        let collected = s.changes().1;
        let d = s.take_delta(9);
        assert_eq!(collected, d);
        assert_eq!(added(&d), [(3, 3)]);
        assert_eq!(d.freed, [0..1, 2..6, 8..9, 13..14]);
        let totals = SpaceTotals {
            next_block: 16,
            in_use: 3,
            logical_size: 1000,
        };
        assert_eq!(s.totals(), totals);
        assert_eq!(totals.free_count(), 997);
        assert_eq!(s.take_delta(10), SpaceDelta::default());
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
        assert_eq!(s.take_delta(1).freed, [3..6]);
    }

    #[test]
    fn blocks_become_ranges() {
        assert_eq!(ranges_of(vec![]), Ok(vec![]));
        let blocks = vec![7, 3, 4, 9, 5, 0, 8];
        assert_eq!(ranges_of(blocks), Ok(vec![0..1, 3..6, 7..10]));
        assert_eq!(ranges_of(vec![4, 3, 5, 3]), Err(3));

        let both = |a: &[u64], b: &[u64]| {
            let of = |l: &[u64]| ranges_of(l.to_vec()).unwrap();
            assert_eq!(in_both(&of(a), &of(b)), in_both(&of(b), &of(a)));
            in_both(&of(a), &of(b))
        };
        assert_eq!(both(&[], &[1]), None);
        assert_eq!(both(&[1, 2, 5, 6, 9], &[0, 3, 4, 7, 8, 10]), None);
        assert_eq!(both(&[1, 2, 5, 6, 9], &[0, 3, 4, 6, 7]), Some(6));
        assert_eq!(both(&[1, 2, 3, 4], &[0, 3]), Some(3));
    }

    /// A piece ends at a gap and at the end of a segment.
    #[test]
    fn a_release_has_a_number_of_pieces() {
        let space = || {
            let mut s = BumpSpace::new(4, 100);
            (0..24).for_each(|i| assert_eq!(s.alloc(), Some(i)));
            s
        };
        let queue = vec![20, 22, 1, 2, 3, 4, 5, 9, 10, 11];
        for (room, left) in [(0, 10), (1, 7), (2, 5), (3, 2), (4, 1), (5, 0), (9, 0)] {
            let (mut s, mut q) = (space(), queue.clone());
            s.release_last(&mut q, room).unwrap();
            assert_eq!(q, queue[..left], "room for {room}");
            let released = ranges_of(queue[left..].to_vec()).unwrap();
            assert_eq!(s.pieces(&released), room.min(5));
            assert_eq!(s.in_use(), 24 - (10 - left as u64));
        }
        // What was released before the error is gone from the queue.
        let (mut s, mut q) = (space(), vec![6, 99, 8, 9]);
        s.release_last(&mut q, 9).unwrap_err();
        assert_eq!((q, s.in_use()), (vec![6, 99], 22));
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
