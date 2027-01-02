//! Space maps: how a filesystem hands out and takes back block numbers.
//!
//! - [`SpaceMap::Bitmap`]: today's file-image allocator. Blocks are
//!   reused; a paged free-space bitmap is persisted on every commit.
//! - [`SpaceMap::Bump`]: the object-volume allocator of the shared
//!   design (`docs/shared-object-design.md`, "Segments and block
//!   addresses"). Block numbers are never reused, so there is no bitmap: the
//!   number of the next segment, what is left of the two that are open (one
//!   for tree nodes, one for file data), the number of blocks in use, and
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

/// What a block is for. An object volume keeps the two apart, so that a walk
/// over the trees fetches no file data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockUse {
    Node,
    Data,
}

/// The allocator of one filesystem.
pub enum SpaceMap {
    Bitmap(PagedBitmap),
    Bump(BumpSpace),
}

impl SpaceMap {
    /// Allocate one block; `None` when the filesystem is full.
    pub fn alloc(&mut self, for_: BlockUse) -> io::Result<Option<u64>> {
        match self {
            SpaceMap::Bitmap(b) => b.alloc(),
            SpaceMap::Bump(b) => Ok(b.alloc(for_)),
        }
    }

    /// Allocate exactly `block` if that is possible (contiguity hint). A bump
    /// allocator takes no hint: its next block is the one after the last.
    pub fn alloc_at(&mut self, block: u64) -> io::Result<bool> {
        match self {
            SpaceMap::Bitmap(b) => b.alloc_at(block),
            SpaceMap::Bump(_) => Ok(false),
        }
    }

    /// Allocate up to `n` blocks in a row for file data, in one segment; `None`
    /// when the filesystem is full. `hint` is as in [`Self::alloc_at`].
    pub fn alloc_run(&mut self, n: u64, hint: Option<u64>) -> io::Result<Option<Range<u64>>> {
        let b = match self {
            SpaceMap::Bitmap(b) => b,
            SpaceMap::Bump(b) => return Ok(b.alloc_run(n)),
        };
        let first = match hint {
            Some(hint) if b.alloc_at(hint)? => hint,
            _ => match b.alloc()? {
                Some(first) => first,
                None => return Ok(None),
            },
        };
        let mut end = first + 1;
        // An error only ends the run: these blocks are taken, and the caller
        // must learn of them.
        while end - first < n && matches!(b.alloc_at(end), Ok(true)) {
            end += 1;
        }
        Ok(Some(first..end))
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

/// The first data blocks after a [`BumpSpace::seal`] go beside the tree nodes,
/// as many as a segment has blocks divided by this: 8 of 512. So a small commit
/// has one segment and not two. Nothing else knows the number, or what a
/// segment is for: both may change.
const FEW: u64 = 64;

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
        // It may be far back: two segments are open, and one fills slowly.
        match self.added.binary_search_by_key(&segno, |a| a.segno) {
            Ok(i) => self.added[i].held = held,
            Err(i) => self.added.insert(i, AddedSegment { segno, held }),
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

/// Allocator that gives out each number once. Its size follows the change since
/// the last commit, not the volume.
///
/// "Full" is synthesized: a volume has a configured logical size, and
/// allocation fails once the blocks in use reach it (the design's
/// POSIX rule 4). Block numbers themselves are unbounded.
#[derive(Debug, Clone)]
pub struct BumpSpace {
    /// The end of the last segment that was begun, so always a boundary.
    next_block: u64,
    /// What is left of the open segments, for nodes and for data. Empty: the
    /// next block begins a segment.
    open: [Range<u64>; 2],
    /// Data blocks that may still go beside the nodes, see [`FEW`].
    few: u64,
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
            open: [0..0, 0..0],
            few: segment_blocks / FEW,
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
        (s.next_block, s.in_use) = (next_block.next_multiple_of(segment_blocks), in_use);
        Ok(s)
    }

    pub fn alloc(&mut self, for_: BlockUse) -> Option<u64> {
        (self.unlimited || self.in_use < self.logical_size).then(|| self.alloc_beyond(for_))
    }

    /// Let every allocation be like [`Self::alloc_beyond`], or not any more:
    /// for changes that found their space before, and are only repeated.
    pub fn set_unlimited(&mut self, unlimited: bool) {
        self.unlimited = unlimited;
    }

    /// [`Self::alloc`], also in a full volume: for what must be written down
    /// before anything can become free.
    pub fn alloc_beyond(&mut self, for_: BlockUse) -> u64 {
        self.take(for_, 1).start
    }

    /// Up to `n` blocks of file data that follow each other, fewer at the end
    /// of a segment or if the volume has no more.
    pub fn alloc_run(&mut self, n: u64) -> Option<Range<u64>> {
        let room = match self.unlimited {
            true => n,
            false => n.min(self.free_count()),
        };
        (room > 0).then(|| self.take(BlockUse::Data, room))
    }

    /// The first block that [`Self::alloc_run`] would return, if the volume
    /// has room for `n`.
    pub fn next_run(&self, n: u64) -> u64 {
        let open = &self.open[self.open_for(BlockUse::Data, n)];
        match open.is_empty() {
            true => self.next_block,
            false => open.start,
        }
    }

    /// Which of the open segments `n` blocks go to. Data goes beside the nodes
    /// only as a whole.
    fn open_for(&self, for_: BlockUse, n: u64) -> usize {
        (for_ == BlockUse::Data && self.few < n) as usize
    }

    /// Up to `n` blocks of one segment.
    fn take(&mut self, for_: BlockUse, n: u64) -> Range<u64> {
        let i = self.open_for(for_, n);
        let open = &mut self.open[i];
        if open.is_empty() {
            *open = self.next_block..self.next_block + self.segment_blocks;
            self.next_block = open.end;
        }
        let run = open.start..open.end.min(open.start + n);
        open.start = run.end;
        let n = run.end - run.start;
        if for_ == BlockUse::Data && i == 0 {
            self.few -= n;
        }
        self.in_use += n;
        let last = run.end - 1;
        let held = (last % self.segment_blocks + 1) as u32;
        self.delta.alloc(last / self.segment_blocks, held);
        run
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
        if block >= self.next_block || self.open.iter().any(|o| o.contains(&block)) {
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
    /// open segments would be in two deltas.
    pub fn take_delta(&mut self, generation: u64) -> SpaceDelta {
        debug_assert!(self.open.iter().all(|o| o.is_empty()), "not sealed");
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

    /// Close both open segments: the next allocation begins a new one at the
    /// boundary that this returns. Called when a transaction group closes, so
    /// the segments it wrote can be sealed and uploaded while the next group
    /// allocates in fresh ones, and when a snapshot is made. A commit that is
    /// staged already does not change. What was left of them is never used.
    pub fn seal(&mut self) -> u64 {
        self.open = [0..0, 0..0];
        self.few = self.segment_blocks / FEW;
        self.boundary()
    }

    /// Data blocks until a new segment begins for them.
    #[cfg(test)]
    pub fn left_for_data(&self) -> u64 {
        self.open[1].end - self.open[1].start
    }

    /// What [`Self::seal`] would return: no block from here on was given out.
    pub fn boundary(&self) -> u64 {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bump_allocates_append_only() {
        let mut s = BumpSpace::new(4, 100);
        let got: Vec<u64> = (0..6).map(|_| s.alloc(BlockUse::Data).unwrap()).collect();
        assert_eq!(got, vec![0, 1, 2, 3, 4, 5]);
        s.release(1).unwrap();
        s.release(2).unwrap();
        assert_eq!(
            s.alloc(BlockUse::Data),
            Some(6),
            "freed numbers are never reused"
        );
        assert_eq!(s.in_use(), 5);
        assert_eq!(s.free_count(), 95);
        s.release(0).unwrap();
        s.release(3).unwrap();
        assert_eq!(s.in_use(), 3);
    }

    #[test]
    fn bump_seal_skips_to_boundary() {
        let mut s = BumpSpace::new(4, 100);
        s.alloc(BlockUse::Data);
        assert_eq!(s.seal(), 4);
        assert_eq!(s.seal(), 4, "sealing at a boundary is a no-op");
        assert_eq!(s.alloc(BlockUse::Data), Some(4));
        assert_eq!(s.alloc(BlockUse::Data), Some(5));
    }

    /// Nodes and data come in turn: each has a segment of its own, but for the
    /// first few blocks of data.
    #[test]
    fn nodes_and_data_have_their_own_segments() {
        use BlockUse::{Data, Node};
        let mut s = BumpSpace::new(512, 10_000);
        for round in 0..2 {
            let first = s.boundary();
            let (mut nodes, mut data) = (Vec::new(), Vec::new());
            for _ in 0..600 {
                nodes.push(s.alloc(Node).unwrap() - first);
                data.push(s.alloc(Data).unwrap() - first);
                assert_eq!(s.boundary() % 512, 0);
                assert_eq!(s.boundary(), s.next_block());
            }
            let odd = |i: u64| 2 * i + 1;
            assert!(data[..8].iter().copied().eq((0..8).map(odd)));
            // The third segment is begun by the first that needs one.
            assert!(data[8..].iter().copied().eq((512..1024).chain(1536..1616)));
            assert!(nodes[..8].iter().copied().eq((0..8).map(|i| 2 * i)));
            let rest = (16..512).chain(1024..1120);
            assert!(nodes[8..].iter().copied().eq(rest), "round {round}");

            s.release(first + 3).unwrap();
            assert_eq!(s.seal(), first + 2048);
            let added = [512, 512, 96, 80].into_iter().enumerate();
            let added = added.map(|(i, held)| AddedSegment {
                segno: first / 512 + i as u64,
                held,
            });
            let d = s.take_delta(round + 1);
            assert!(d.added.into_iter().eq(added));
            assert_eq!(d.freed, [first + 3..first + 4]);
        }
        // Two open ones that are not full, and the lower one grows last.
        let first = s.boundary();
        (0..10).for_each(|_| assert!(s.alloc(Data).is_some()));
        (0..3).for_each(|_| assert!(s.alloc(Node).is_some()));
        s.seal();
        let held = |a: &AddedSegment| (a.segno - first / 512, a.held);
        let added: Vec<_> = s.take_delta(3).added.iter().map(held).collect();
        assert_eq!(added, [(0, 11), (1, 2)]);
    }

    /// What is left of an open segment was given to nobody, also below the
    /// next number.
    #[test]
    fn the_rest_of_an_open_segment_cannot_be_released() {
        let mut s = BumpSpace::new(8, 100);
        assert_eq!(s.alloc(BlockUse::Node), Some(0));
        assert_eq!(s.alloc(BlockUse::Data), Some(8));
        assert_eq!(s.alloc(BlockUse::Data), Some(9));
        for b in [1, 7, 10, 15, 16] {
            let e = s.release(b).unwrap_err();
            assert!(e.to_string().contains("never allocated"), "{b}: {e}");
        }
        assert_eq!((s.in_use(), s.next_block()), (3, 16));
        assert_eq!(s.changes().1.freed, [0..0; 0]);
        [0, 8, 9].into_iter().for_each(|b| s.release(b).unwrap());
        assert_eq!(s.in_use(), 0);
    }

    #[test]
    fn bump_logical_size_is_enospc() {
        let mut s = BumpSpace::new(4, 3);
        for _ in 0..3 {
            s.alloc(BlockUse::Data).unwrap();
        }
        assert_eq!(s.alloc(BlockUse::Data), None);
        assert_eq!(s.free_count(), 0);
        s.release(0).unwrap();
        assert_eq!(
            s.alloc(BlockUse::Data),
            Some(3),
            "space comes back after a release"
        );
    }

    #[test]
    fn bump_rejects_bad_releases_and_restores() {
        let mut s = BumpSpace::new(4, 10);
        assert!(s.release(0).is_err());
        s.alloc(BlockUse::Data);
        s.release(0).unwrap();
        assert!(s.release(0).is_err(), "double release");

        let mut a = BumpSpace::new(4, 100);
        for _ in 0..9 {
            a.alloc(BlockUse::Data);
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
            s.alloc(BlockUse::Data);
        }
        s.seal();
        s.alloc(BlockUse::Data);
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
            s.alloc(BlockUse::Data);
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
            s.alloc(BlockUse::Data);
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
            (0..24).for_each(|i| assert_eq!(s.alloc(BlockUse::Data), Some(i)));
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

    /// A run is in one segment, goes beside the nodes as a whole or not at
    /// all, and counts like its blocks one by one.
    #[test]
    fn runs_of_data_blocks() {
        let volume = || BumpSpace::new(512, 10_000);
        let node = |s: &mut BumpSpace| s.alloc(BlockUse::Node).unwrap();
        // Eight may go beside the nodes. The third run does not fit any more,
        // and a shorter one after it does.
        let mut s = volume();
        assert_eq!((node(&mut s), s.next_run(3)), (0, 1));
        assert_eq!(s.alloc_run(3), Some(1..4));
        assert_eq!(node(&mut s), 4);
        assert_eq!(s.alloc_run(3), Some(5..8));
        assert_eq!((s.next_run(3), s.few), (512, 2));
        assert_eq!(s.alloc_run(3), Some(512..515));
        assert_eq!((s.next_run(3), s.next_run(2), s.few), (515, 8, 2));
        assert_eq!(s.alloc_run(2), Some(8..10));
        assert_eq!(s.alloc_run(1), Some(515..516));
        assert_eq!(added(&s.changes().1), [(0, 10), (1, 4)]);
        // A new commit begins again.
        assert_eq!((s.seal(), s.next_run(4)), (1024, 1024));
        assert_eq!(s.alloc_run(4), Some(1024..1028));

        // However a commit of eight blocks is cut, it has one segment.
        for cut in 0..1 << 7 {
            let (mut s, mut n) = (volume(), 0);
            for i in 0..8 {
                n += 1;
                if i == 7 || cut >> i & 1 == 1 {
                    let run = s.alloc_run(n).unwrap();
                    assert_eq!(run.end - run.start, n);
                    n = 0;
                }
            }
            assert_eq!((s.next_block(), s.in_use()), (512, 8), "{cut:b}");
        }

        // The end of a segment ends a run. Here none are beside the nodes.
        let mut s = BumpSpace::new(6, 22);
        let (mut one, mut all) = (s.clone(), Vec::new());
        for n in [4, 4, 4, 1, 2, 4, 3] {
            let (next, run) = (s.next_run(n), s.alloc_run(n).unwrap());
            assert_eq!(run.start, next);
            assert_eq!(run.start / 6, (run.end - 1) / 6, "{run:?}");
            for b in run.clone() {
                assert_eq!(one.alloc(BlockUse::Data), Some(b));
            }
            assert_eq!((s.totals(), s.changes()), (one.totals(), one.changes()));
            all.push(run);
        }
        assert_eq!(all, [0..4, 4..6, 6..10, 10..11, 11..12, 12..16, 16..18]);
        // So does the end of the volume, if there is one.
        assert_eq!((s.free_count(), s.alloc_run(3)), (4, Some(18..21)));
        assert_eq!(s.alloc_run(3), Some(21..22));
        assert_eq!(s.alloc_run(1), None);
        s.set_unlimited(true);
        assert_eq!(s.alloc_run(3), Some(22..24));
    }

    /// In an image the run ends at a block that is in use, and at the end.
    #[test]
    fn runs_in_an_image() {
        let blocks = crate::bitmap::blocks_needed(20);
        let mut b = PagedBitmap::new(20, blocks);
        b.insert_page(0, [0; crate::bitmap::WORDS_PER_PAGE]);
        b.set_total_free(20);
        b.set(6).unwrap();
        let free = b.free_count();
        let mut m = SpaceMap::Bitmap(b);
        let mut run = |n, hint| m.alloc_run(n, hint).unwrap();
        assert_eq!(run(4, None), Some(0..4));
        assert_eq!(run(4, Some(4)), Some(4..6));
        assert_eq!(run(4, Some(6)), Some(7..11), "that one is taken");
        assert_eq!(run(4, Some(18)), Some(18..20));
        assert_eq!(run(4, Some(20)), Some(11..15));
        assert_eq!(run(4, None), Some(15..18));
        assert_eq!(run(1, Some(3)), None);
        assert_eq!((m.free_count(), free), (0, 19));
    }

    #[test]
    fn space_map_dispatch() {
        let mut m = SpaceMap::Bump(BumpSpace::new(4, 10));
        assert_eq!(m.alloc(BlockUse::Data).unwrap(), Some(0));
        assert!(!m.alloc_at(1).unwrap());
        assert_eq!(m.alloc(BlockUse::Data).unwrap(), Some(1));
        m.release(0).unwrap();
        assert_eq!(m.free_count(), 9);
        assert!(m.bitmap_mut().is_none());
        assert_eq!(m.bump().unwrap().in_use(), 1);
    }
}
