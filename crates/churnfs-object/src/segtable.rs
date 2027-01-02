//! Paged segment table: where each segment of a volume is stored, which of
//! its blocks are live, and what may be deleted.
//!
//! # Structure
//!
//! Every manifest holds a [`TableRoot`]: the roots of three trees of
//! write-once pages, and a list of changes that are not in a page yet.
//!
//! - *Segments*, by number: blocks held, blocks live, location, dead or not.
//! - *Packs* (objects with several segments), by a number that counts up:
//!   how many segments still need the pack, and how many bytes they are.
//! - *Retired objects*, in the order of generations: replaced pages of the
//!   table itself, and the objects of segments that were moved. The newest
//!   records are in the root, the others in pages, so a reader that holds
//!   back deletion for days does not make the manifest longer.
//!
//! Pages cover fixed ranges of numbers and index pages have 64 children.
//! An index page knows of each child how much is live and dead, what part is
//! live of the entry with the most garbage, and how many objects are small
//! ([`Sums`]), so a search for work reads only pages that have some.
//!
//! # A commit
//!
//! [`TableRoot::record`] adds a change to the list without reading a page.
//! [`TableRoot::merge`] then moves changes into pages if the list is long:
//! it takes the index page with the most changes, and below it the pages
//! with the most. That alone would never reach a page with one change while
//! others get new ones all the time, and the space freed there would never
//! come back. So a quarter of the budget goes to the pages in the order of
//! their numbers, and the root says where the next merge goes on. The new
//! pages must be stored before the manifest that names them. Nothing is
//! changed in place: a failed commit goes on with the root it had.
//!
//! # Rules that protect data
//!
//! - A block that is freed but not live is an error, and the commit must
//!   stop. The list finds it at once if both releases are in it, else the
//!   merge does.
//! - Only merged pages say what is dead or worth moving. All searches skip
//!   what has a change in the list.
//! - A segment is dead from the merge that takes its last block, never
//!   earlier than that. Nothing else can declare one dead.
//! - A pack counts a segment when the change comes in, and gives it up in
//!   the merge that finds the segment dead or moved. So its count is never
//!   too low, also while some of its segments wait in the list.
//! - Every page is compared with the reference that led to it: length,
//!   checksum, place in the tree and sums. One state has one encoding, and
//!   every other one is refused.
//!
//! # Sizes
//!
//! From the test `model`, with all entries at their largest (a quarter of
//! the blocks gone, 67 bytes; a full segment takes 3). Average and largest
//! KB per commit, pages plus manifest:
//!
//! | Freed per commit | Entries per page | 1 TiB | 10 TiB |
//! |---|---|---|---|
//! | 16 random blocks | 64 | 58 / 112 | 93 / 113 |
//! | | 128 | 68 / 115 | 119 / 121 |
//! | | 512 | 85 / 120 | 134 / 136 |
//! | 1,000 random blocks | 64 | 641 / 699 | 3,080 / 3,187 |
//! | | 128 | 629 / 712 | 4,257 / 4,579 |
//! | | 512 | 622 / 707 | 5,329 / 5,650 |
//!
//! Pages of 64 write the least, or as little as others within 4%, but are
//! more objects: 745 instead of 522 in the last case. Twice as many children
//! per index page change little. A list of 4,096 changes is best for small
//! commits, since it is in each of them; it may grow to 32,768 (95 KB)
//! while commits free many blocks, which saves 15 to 40% there. At 1 PiB a
//! commit that frees 16 blocks writes 126 KB, and 131 KB at most. Real
//! tables (test `costs`) agree with the model within 10%.
//!
//! On a busy volume with 1,000 files deleted in as many old pages (test
//! `cold_changes_have_their_turn`), all are merged after 17 merges if the
//! pages are small, and after 195, in 4,700 commits, if they are at their
//! largest.
//!
//! # Branches
//!
//! The table has no location in another volume. A branch starts with an
//! empty table and the number of its first own segment, and its manifest
//! says beside the table which volume holds the lower numbers. So a branch
//! costs the same at any size, and its parent can move segments without
//! telling it. Whoever reads looks into the table first ([`TableRoot::get`])
//! and goes to the parent's newest table for a lower number without an
//! entry. To become independent, the branch adds copies of the inherited
//! segments under the same numbers. Blocks freed below its first number
//! have no entry to change and are no error.
//!
//! # What the caller does
//!
//! - Store the pages, continue the numbers in [`Stamp`], and look for pages
//!   of generations that were never committed after a crash.
//! - Delete dead segments ([`TableRoot::next_dead`]), packs and retired
//!   objects once no reader needs them, and only then record
//!   [`Change::Drop`] or call [`TableRoot::drop_retired`]. A dead segment in
//!   a pack has no object of its own.
//! - Keep a map of the blocks that a moved segment holds beside them. The
//!   table knows only how many it holds, and which are live now.
//! - Slow down a deletion while [`TableRoot::load`] is high. The limit of
//!   the list holds in any case, but merges beyond the budget make commits
//!   large.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::io;
use std::sync::Arc;

use churnfs_core::checksum::checksum32;
use churnfs_core::BLOCK_SIZE;

use crate::segment::index_bytes;

/// Most blocks a segment can have.
pub const MAX_SEG_BLOCKS: u16 = 512;
/// A pack of the compaction with fewer live bytes than this is small
/// ([`Sums::small`]).
pub const SMALL_PACK: u64 = 4 << 20;
/// Entries of a page of segments or packs, and children of an index page.
pub const PAGE_ENTRIES: u64 = 64;
/// Records of a page of the retired list.
pub const RETIRED_PER_PAGE: u64 = 256;
/// A merge starts above this many waiting changes ([`TableRoot::load`]).
pub const LIST_SOFT: u64 = 4096;
/// Above this the budget of a merge does not count ([`TableRoot::weight`]).
pub const LIST_HARD: u64 = 32768;
/// Bytes of pages that a merge writes, about, while the list is below
/// [`LIST_HARD`]. Together with the longest list (about 95 KB) this is under
/// 200 KB.
pub const MERGE_BYTES: usize = 96 << 10;
/// The part of it, at most, for the pages whose turn it is.
const TURN_BYTES: usize = MERGE_BYTES / 4;

const PAGE_MAGIC: u64 = u64::from_le_bytes(*b"cowtbl01");
const PAGE_VERSION: u16 = 2;
const PAGE_HEADER: usize = 28;
const ROOT_VERSION: u16 = 2;
/// Index levels that cover every number.
const MAX_DEPTH: u8 = 10;
/// Block numbers end here, so that sums of two never overflow.
const MAX_BLOCK: u64 = 1 << 62;
/// Pages of the retired list whose records are all deleted: this many are
/// removed on their own, fewer only together with other work on the list.
const RETIRED_SLACK: u64 = 16;
/// ... and at most this many at once.
const RETIRED_BATCH: u64 = 1024;

#[derive(Debug)]
pub enum TableError {
    /// A block was freed that is not live: it was freed twice, or a change
    /// was lost. The commit must stop, or live data may be deleted later.
    FreeOfFree {
        block: u64,
    },
    /// A number that the table cannot hold.
    OutOfRange {
        segno: u64,
    },
    /// A change that contradicts what the table says.
    Conflict(String),
    /// The bytes are not what was written.
    Corrupt(String),
    /// Written by a newer build, or by one whose format is no longer read.
    Newer(String),
    Io(io::Error),
}

impl fmt::Display for TableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FreeOfFree { block } => {
                write!(f, "segment table: block {block} is freed but not live")
            }
            Self::OutOfRange { segno } => {
                write!(f, "segment table: number {segno} is out of range")
            }
            Self::Conflict(m) => write!(f, "segment table: {m}"),
            Self::Corrupt(m) => write!(f, "segment table is damaged: {m}"),
            Self::Newer(m) => write!(f, "segment table of another build: {m}"),
            Self::Io(e) => write!(f, "segment table: {e}"),
        }
    }
}

impl std::error::Error for TableError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for TableError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<TableError> for io::Error {
    /// An error of the store stays as it is, so an outage is still known as
    /// one.
    fn from(e: TableError) -> Self {
        match e {
            TableError::Io(e) => e,
            e => Self::new(io::ErrorKind::InvalidData, e),
        }
    }
}

type Result<T, E = TableError> = std::result::Result<T, E>;

fn corrupt<T>(m: impl Into<String>) -> Result<T> {
    Err(TableError::Corrupt(m.into()))
}

fn conflict<T>(m: impl Into<String>) -> Result<T> {
    Err(TableError::Conflict(m.into()))
}

// --- live blocks

/// The live blocks of one segment, one bit each.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Live([u64; 8]);

impl Live {
    pub fn none() -> Self {
        Self([0; 8])
    }

    /// The first `n` blocks of a segment.
    pub fn first(n: u16) -> Self {
        let mut l = Self::none();
        l.set(0, n);
        l
    }

    /// Bits `from..to` of each word.
    fn masks(from: u16, to: u16) -> impl Iterator<Item = (usize, u64)> {
        (from / 64..to.div_ceil(64)).map(move |w| {
            let low = from.saturating_sub(w * 64);
            let high = (to - w * 64).min(64);
            (w as usize, (u64::MAX >> (64 - (high - low))) << low)
        })
    }

    /// Mark `from..to` as live.
    pub fn set(&mut self, from: u16, to: u16) {
        if from < to {
            Self::masks(from, to).for_each(|(w, m)| self.0[w] |= m);
        }
    }

    /// Mark `from..to` as free.
    fn clear(&mut self, from: u16, to: u16) {
        if from < to {
            Self::masks(from, to).for_each(|(w, m)| self.0[w] &= !m);
        }
    }

    pub fn has(&self, i: u16) -> bool {
        self.0[i as usize / 64] >> (i % 64) & 1 == 1
    }

    pub fn count(&self) -> u16 {
        self.0.iter().map(|w| w.count_ones() as u16).sum()
    }

    pub fn is_none(&self) -> bool {
        self.0 == [0; 8]
    }

    /// Does `all` have every block that is in this one?
    pub fn is_part_of(&self, all: &Live) -> bool {
        self.0.iter().zip(&all.0).all(|(a, b)| a & !b == 0)
    }

    /// Bit `i % 64` of word `i / 64` stands for block `i`.
    pub fn words(&self) -> &[u64; 8] {
        &self.0
    }

    pub fn blocks(&self) -> impl Iterator<Item = u16> + '_ {
        let from = |i| Some(self.next(i, true)).filter(|&i| i < MAX_SEG_BLOCKS);
        std::iter::successors(from(0), move |i| from(i + 1))
    }

    /// The first block of `from..to` that is not live.
    fn first_free(&self, from: u16, to: u16) -> Option<u16> {
        Some(self.next(from, false)).filter(|&i| i < to)
    }

    /// The first block at or after `i` that is live or not, as asked, or
    /// the end of the segment.
    fn next(&self, mut i: u16, live: bool) -> u16 {
        while i < MAX_SEG_BLOCKS {
            let w = self.0[i as usize / 64];
            let w = if live { w } else { !w } >> (i % 64);
            if w != 0 {
                return i + w.trailing_zeros() as u16;
            }
            i = (i / 64 + 1) * 64;
        }
        MAX_SEG_BLOCKS
    }
}

impl fmt::Debug for Live {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Live({} blocks)", self.count())
    }
}

/// How a page writes the live blocks of an entry. The shortest form is
/// used, and of equally short ones the first.
const LIVE_ALL: u8 = 0; // the first `held` blocks
const LIVE_NONE: u8 = 1;
const LIVE_EXCEPT: u8 = 2; // the first `held` blocks but these
const LIVE_ONLY: u8 = 3;
const LIVE_RUNS: u8 = 4; // free and live blocks in turn, from block 0 on
const LIVE_MAP: u8 = 5;

fn put_list(blocks: &[u16]) -> Vec<u8> {
    let mut w = W::default();
    w.var(blocks.len() as u64);
    let mut next = 0;
    for &b in blocks {
        w.var((b - next) as u64);
        next = b + 1;
    }
    w.0
}

fn put_live(live: &Live, held: u16) -> (u8, Vec<u8>) {
    let all = Live::first(held);
    if live.is_none() {
        return (LIVE_NONE, Vec::new());
    }
    if *live == all {
        return (LIVE_ALL, Vec::new());
    }
    let map: Vec<u8> = live.0.iter().flat_map(|w| w.to_le_bytes()).collect();
    let mut best = (LIVE_MAP, map);
    let mut offer = |form: u8, bytes: Vec<u8>| {
        if (bytes.len(), form) < (best.1.len(), best.0) {
            best = (form, bytes);
        }
    };
    let count = live.count();
    if live.next(held, true) == MAX_SEG_BLOCKS && held - count < 64 {
        let gone: Vec<u16> = (0..held).filter(|&i| !live.has(i)).collect();
        offer(LIVE_EXCEPT, put_list(&gone));
    }
    if count < 64 {
        offer(LIVE_ONLY, put_list(&live.blocks().collect::<Vec<_>>()));
    }
    let (mut runs, mut w, mut at) = (0, W::default(), 0);
    // More runs than that take more bytes than the map.
    while runs < 32 {
        let from = live.next(at, true);
        if from == MAX_SEG_BLOCKS {
            break;
        }
        let to = live.next(from, false);
        w.var((from - at) as u64);
        w.var((to - from) as u64);
        (runs, at) = (runs + 1, to);
    }
    if runs < 32 {
        let mut bytes = W::default();
        bytes.var(runs);
        bytes.0.extend(w.0);
        offer(LIVE_RUNS, bytes.0);
    }
    best
}

// --- what the table holds

/// Name of a table page or a pack: `page/<epoch>/<gen>-<n>`, or `pack/` or
/// `cpack/` with the same ([`crate::keys`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectName {
    pub epoch: u32,
    pub gen: u64,
    pub n: u32,
}

impl ObjectName {
    /// The first `n` of the packs that the compaction makes.
    pub const COMPACTION: u32 = 1 << 31;

    /// Did the compaction make this pack? `gen` is then the generation that
    /// said what to move, not the one that took it. Says nothing about a
    /// page.
    pub fn of_compaction(&self) -> bool {
        self.n >= Self::COMPACTION
    }
}

/// Where a segment is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Location {
    /// `seg/<epoch>/<segno>`
    Own { epoch: u32 },
    /// Bytes `offset..offset + len` of the pack numbered `no`.
    Pack {
        no: u64,
        name: ObjectName,
        offset: u64,
        len: u32,
    },
}

/// When something was no longer needed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dead {
    /// The first generation that does not need it.
    pub gen: u64,
    pub secs: u64,
}

/// One segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    /// Blocks in the stored object, at least 1.
    pub held: u16,
    pub live: Live,
    pub at: Location,
    /// Set by the merge that finds no live block left.
    pub dead: Option<Dead>,
}

impl Entry {
    /// The part of its blocks that is live, in thousandths, rounded up. None
    /// if all are, or if it is dead.
    fn sparse(&self) -> Option<u16> {
        let (live, held) = (self.live.count() as u64, self.held as u64);
        (self.dead.is_none() && live < held).then(|| thousandths(live, held))
    }

    /// Does it have an object of its own that is at most half a segment?
    fn is_small(&self, seg_blocks: u16) -> bool {
        let own = matches!(self.at, Location::Own { .. });
        own && self.dead.is_none() && self.held <= seg_blocks / 2
    }

    /// The pack this entry keeps, and its bytes there.
    fn holds(&self) -> Option<(u64, u32)> {
        match self.at {
            Location::Pack { no, len, .. } if self.dead.is_none() => Some((no, len)),
            _ => None,
        }
    }
}

/// One object that holds several segments. Its number is not part of its
/// key; packs are numbered from 0 per volume ([`TableRoot::next_pack`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackEntry {
    pub name: ObjectName,
    /// Bytes of the object, with its index.
    pub len: u64,
    /// Segments that are not dead and stored here. Counts those of the
    /// waiting list too, so it is never too low.
    pub segments: u32,
    /// Bytes of those segments.
    pub live_bytes: u64,
    /// Set by the merge that brings `segments` to 0.
    pub dead: Option<Dead>,
}

impl PackEntry {
    /// The part of its bytes that segments need, as [`Entry::sparse`]. Their
    /// part of the index too, or a pack would never be all in use.
    fn sparse(&self) -> Option<u16> {
        let needed = self.live_bytes + index_bytes(self.segments as usize);
        (self.dead.is_none() && needed < self.len).then(|| thousandths(needed, self.len))
    }

    /// A pack of a commit is small by the rule for a segment
    /// ([`Entry::is_small`]), since it is never larger than one.
    pub(crate) fn is_small(&self, seg_blocks: u16) -> bool {
        let small = match self.name.of_compaction() {
            true => self.live_bytes < SMALL_PACK,
            false => self.live_bytes / BLOCK_SIZE as u64 <= seg_blocks as u64 / 2,
        };
        self.dead.is_none() && small
    }
}

/// `part` of `whole`, which is not less and not 0.
fn thousandths(part: u64, whole: u64) -> u16 {
    (part as u128 * 1000).div_ceil(whole as u128) as u16
}

/// An object that newer generations do not need.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Object {
    /// A replaced page of the table.
    Page(ObjectName),
    /// The object of a segment that was moved.
    Segment { segno: u64, epoch: u32 },
    /// A pack of the compaction that no commit took, or perhaps none did. One
    /// that the table knows is not retired but dead, see [`PackEntry`].
    Pack(ObjectName),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retired {
    pub what: Object,
    /// The first generation that does not need it.
    pub gen: u64,
    pub secs: u64,
}

/// An object that a table names, see [`TableRoot::objects`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Named {
    /// The place of a segment that is not dead.
    Live {
        segno: u64,
        at: Location,
    },
    /// The place of a dead segment.
    Dead {
        segno: u64,
        at: Location,
    },
    /// The place from which a waiting change moves a segment. It is not
    /// retired yet, and older generations still read it.
    Replaced {
        segno: u64,
        at: Location,
    },
    Pack {
        no: u64,
        entry: PackEntry,
    },
    /// An object of the retired list that is not deleted.
    Retired(Object),
    /// A page of the table itself.
    Page(PageRef),
}

/// What an index page knows about the pages below it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sums {
    /// Live blocks of segments, or live bytes of packs.
    pub live: u64,
    /// Entries that are not dead; records of the retired list.
    pub entries: u64,
    pub dead: u64,
    /// The smallest part that is live of any entry with garbage, in
    /// thousandths rounded up: blocks of a segment, or bytes of a pack.
    pub sparsest: Option<u16>,
    /// Segments with an object of their own of at most half the blocks, or
    /// small packs: of the compaction with fewer than [`SMALL_PACK`] live
    /// bytes, of a commit with at most half a segment. Too many of them are
    /// put together.
    pub small: u64,
    /// Of the dead entries.
    pub oldest_dead: Option<u64>,
}

impl Sums {
    fn add(&mut self, o: &Sums) {
        // Saturating: a damaged page must not stop the check with a panic.
        self.live = self.live.saturating_add(o.live);
        self.entries = self.entries.saturating_add(o.entries);
        self.dead = self.dead.saturating_add(o.dead);
        self.sparsest = lower(self.sparsest, o.sparsest);
        self.small = self.small.saturating_add(o.small);
        self.oldest_dead = lower(self.oldest_dead, o.oldest_dead);
    }

    fn of(live: u64, sparsest: Option<u16>, small: bool, dead: Option<Dead>) -> Self {
        Self {
            live,
            entries: dead.is_none() as u64,
            dead: dead.is_some() as u64,
            sparsest,
            small: small as u64,
            oldest_dead: dead.map(|d| d.gen),
        }
    }
}

fn lower<T: Ord>(a: Option<T>, b: Option<T>) -> Option<T> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// Names one version of a page and says what to expect of it. Pages are
/// written once, so equal names mean equal contents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageRef {
    pub name: ObjectName,
    pub len: u32,
    /// CRC32C of the page.
    pub sum: u32,
    pub sums: Sums,
}

/// The three trees of the table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind {
    /// By segment number.
    Segments = 1,
    /// By pack number.
    Packs = 2,
    /// By the order in which objects were retired.
    Retired = 3,
}

/// Pages cover fixed ranges of numbers: `PAGE_ENTRIES` (or
/// `RETIRED_PER_PAGE`) at level 0, and 64 times as many per level above.
/// So the place of a number is arithmetic, and two versions of a table
/// compare range by range. Pages without entries do not exist.
impl Kind {
    fn bits(self, level: u8) -> u32 {
        let leaf = match self {
            Kind::Segments | Kind::Packs => PAGE_ENTRIES.trailing_zeros(),
            Kind::Retired => RETIRED_PER_PAGE.trailing_zeros(),
        };
        leaf + PAGE_ENTRIES.trailing_zeros() * level as u32
    }

    /// The first number of the page that covers `no`.
    fn first(self, level: u8, no: u64) -> u64 {
        let bits = self.bits(level);
        no.checked_shr(bits).map_or(0, |n| n << bits)
    }

    /// The last number of the page that starts at `first`.
    fn last(self, level: u8, first: u64) -> u64 {
        first
            | 1u64
                .checked_shl(self.bits(level))
                .map_or(u64::MAX, |n| n - 1)
    }

    /// Which child of a page at `level` covers `no`.
    fn slot(self, level: u8, no: u64) -> u8 {
        (no.checked_shr(self.bits(level - 1)).unwrap_or(0) % PAGE_ENTRIES) as u8
    }

    /// The first number of child `slot` of the page that starts at `first`,
    /// if there is such a number.
    fn child(self, level: u8, first: u64, slot: u8) -> Option<u64> {
        let bits = self.bits(level - 1);
        let add = (slot as u64).checked_shl(bits)?;
        (slot == 0 || add >> bits == slot as u64).then_some(first | add)
    }
}

// --- bytes

/// Writes integers: LEB128, or little-endian with a fixed width.
#[derive(Default)]
struct W(Vec<u8>);

impl W {
    fn var(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.0.push(v as u8 | 0x80);
            v >>= 7;
        }
        self.0.push(v as u8);
    }

    fn put(&mut self, b: &[u8]) {
        self.0.extend_from_slice(b);
    }

    fn name(&mut self, n: &ObjectName) {
        self.var(n.epoch as u64);
        self.var(n.gen);
        self.var(n.n as u64);
    }

    fn dead(&mut self, d: &Option<Dead>) {
        if let Some(d) = d {
            self.var(d.gen);
            self.var(d.secs);
        }
    }

    /// The tag has the form of the live blocks in bits 0-2, the kind of
    /// location in bits 3-4 and "dead" in bit 5.
    fn entry(&mut self, e: &Entry, seg_blocks: u16) {
        let (form, live) = put_live(&e.live, e.held);
        self.0
            .push(form | location_kind(&e.at) << 3 | (e.dead.is_some() as u8) << 5);
        self.var((seg_blocks - e.held) as u64);
        self.put(&live);
        self.location(&e.at);
        self.dead(&e.dead);
    }

    fn location(&mut self, at: &Location) {
        match at {
            Location::Own { epoch } => self.var(*epoch as u64),
            Location::Pack {
                no,
                name,
                offset,
                len,
            } => {
                self.var(*no);
                self.name(name);
                self.var(*offset);
                self.var(*len as u64);
            }
        }
    }

    fn pack(&mut self, p: &PackEntry) {
        self.0.push(p.dead.is_some() as u8);
        self.name(&p.name);
        self.var(p.len);
        self.var(p.segments as u64);
        self.var(p.live_bytes);
        self.dead(&p.dead);
    }

    /// Records of one merge follow each other, so the generation and time
    /// are written as the difference to the record before.
    fn retired(&mut self, list: &[Retired]) {
        let (mut gen, mut secs) = (0u64, 0u64);
        for r in list {
            match &r.what {
                Object::Page(name) => {
                    self.0.push(0);
                    self.name(name);
                }
                Object::Segment { segno, epoch } => {
                    self.0.push(1);
                    self.var(*segno);
                    self.var(*epoch as u64);
                }
                Object::Pack(name) => {
                    self.0.push(2);
                    self.name(name);
                }
            }
            self.var(r.gen.wrapping_sub(gen));
            // The clock may go back: the sign is in the lowest bit.
            let d = r.secs.wrapping_sub(secs) as i64;
            self.var(((d << 1) ^ (d >> 63)) as u64);
            (gen, secs) = (r.gen, r.secs);
        }
    }

    fn page_ref(&mut self, r: &PageRef) {
        self.name(&r.name);
        self.var(r.len as u64);
        self.put(&r.sum.to_le_bytes());
        self.var(r.sums.live);
        self.var(r.sums.entries);
        self.var(r.sums.dead);
        self.var(r.sums.sparsest.map_or(0, |s| s as u64 + 1));
        self.var(r.sums.small);
        if let Some(gen) = r.sums.oldest_dead {
            self.var(gen);
        }
    }

    fn tree(&mut self, t: &Tree) {
        self.0.push(t.root.is_some() as u8);
        if let Some(r) = &t.root {
            self.0.push(t.depth);
            self.page_ref(r);
        }
    }

    fn ranges(&mut self, r: &Ranges) {
        self.var(r.0.len() as u64);
        let mut at = 0;
        for (&from, &to) in &r.0 {
            // Most free blocks are single: one bit instead of a length.
            let one = to - from == 1;
            self.var((from - at) << 1 | !one as u64);
            if !one {
                self.var(to - from);
            }
            at = to;
        }
    }
}

fn location_kind(at: &Location) -> u8 {
    match at {
        Location::Own { .. } => 0,
        Location::Pack { .. } => 1,
    }
}

/// Reads what [`W`] wrote. Whoever uses it writes the result again and
/// compares, which finds every second way to write the same thing.
struct R<'a>(&'a [u8]);

impl<'a> R<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.0.len() < n {
            return corrupt("it ends too early");
        }
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn var(&mut self) -> Result<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.u8()?;
            let bits = (b & 0x7f) as u64;
            if bits << shift >> shift != bits {
                break;
            }
            v |= bits << shift;
            if b < 0x80 {
                return Ok(v);
            }
        }
        corrupt("a number is too large")
    }

    fn var32(&mut self) -> Result<u32> {
        let v = self.var()?;
        v.try_into()
            .or_else(|_| corrupt(format!("{v} is too large")))
    }

    /// The length of a list, whose elements take a byte or more each.
    fn len(&mut self) -> Result<usize> {
        let n = self.var()?;
        if n > self.0.len() as u64 {
            return corrupt("a list is longer than the data");
        }
        Ok(n as usize)
    }

    fn end(&self) -> Result<()> {
        if !self.0.is_empty() {
            return corrupt(format!("{} bytes too many", self.0.len()));
        }
        Ok(())
    }

    fn name(&mut self) -> Result<ObjectName> {
        Ok(ObjectName {
            epoch: self.var32()?,
            gen: self.var()?,
            n: self.var32()?,
        })
    }

    fn dead(&mut self, dead: bool) -> Result<Option<Dead>> {
        Ok(if dead {
            Some(Dead {
                gen: self.var()?,
                secs: self.var()?,
            })
        } else {
            None
        })
    }

    fn held(&mut self, seg_blocks: u16) -> Result<u16> {
        match self.var()? {
            short if short < seg_blocks as u64 => Ok(seg_blocks - short as u16),
            short => corrupt(format!("a segment lacks {short} blocks")),
        }
    }

    fn entry(&mut self, seg_blocks: u16) -> Result<Entry> {
        let tag = self.u8()?;
        if tag >> 6 != 0 {
            return newer(format!("entry tag {tag:#x}"));
        }
        let held = self.held(seg_blocks)?;
        let e = Entry {
            held,
            live: self.live(tag & 7, held)?,
            at: self.location(tag >> 3 & 3)?,
            dead: self.dead(tag >> 5 & 1 == 1)?,
        };
        check_entry(&e, seg_blocks).or_else(corrupt)?;
        Ok(e)
    }

    fn live(&mut self, form: u8, held: u16) -> Result<Live> {
        let mut live = Live::none();
        match form {
            LIVE_ALL => live = Live::first(held),
            LIVE_NONE => {}
            LIVE_EXCEPT | LIVE_ONLY => {
                if form == LIVE_EXCEPT {
                    live = Live::first(held);
                }
                let mut next = 0;
                for _ in 0..self.len()? {
                    let b = self.block(next, 0)?;
                    if form == LIVE_ONLY {
                        live.set(b, b + 1);
                    } else {
                        live.clear(b, b + 1);
                    }
                    next = b + 1;
                }
            }
            LIVE_RUNS => {
                let mut at = 0;
                for _ in 0..self.len()? {
                    let from = self.block(at, 0)?;
                    at = self.block(from, 1)?;
                    live.set(from, at);
                }
            }
            LIVE_MAP => {
                for w in &mut live.0 {
                    *w = self.u64()?;
                }
            }
            _ => return newer(format!("live blocks of form {form}")),
        }
        Ok(live)
    }

    /// `from` plus the number read, which may be as high as the last block
    /// (`end` 0) or the end of the segment (`end` 1).
    fn block(&mut self, from: u16, end: u16) -> Result<u16> {
        let add = self.var()?;
        if add >= (MAX_SEG_BLOCKS + end) as u64 - from.min(MAX_SEG_BLOCKS + end) as u64 {
            return corrupt("a block beyond the end of a segment");
        }
        Ok(from + add as u16)
    }

    fn location(&mut self, kind: u8) -> Result<Location> {
        Ok(match kind {
            0 => Location::Own {
                epoch: self.var32()?,
            },
            1 => Location::Pack {
                no: self.var()?,
                name: self.name()?,
                offset: self.var()?,
                len: self.var32()?,
            },
            _ => return newer(format!("location of kind {kind}")),
        })
    }

    fn pack(&mut self) -> Result<PackEntry> {
        let tag = self.u8()?;
        if tag > 1 {
            return newer(format!("pack tag {tag:#x}"));
        }
        let p = PackEntry {
            name: self.name()?,
            len: self.var()?,
            segments: self.var32()?,
            live_bytes: self.var()?,
            dead: self.dead(tag == 1)?,
        };
        if p.live_bytes > p.len
            || (p.segments == 0 && p.live_bytes > 0)
            || (p.dead.is_some() && p.segments > 0)
        {
            return corrupt(format!("impossible pack {p:?}"));
        }
        Ok(p)
    }

    fn retired(&mut self, count: usize) -> Result<Vec<Retired>> {
        let mut list: Vec<Retired> = Vec::with_capacity(count);
        let (mut gen, mut secs) = (0u64, 0u64);
        for _ in 0..count {
            let what = match self.u8()? {
                0 => Object::Page(self.name()?),
                1 => Object::Segment {
                    segno: self.var()?,
                    epoch: self.var32()?,
                },
                2 => match self.name()? {
                    name if name.of_compaction() => Object::Pack(name),
                    name => return corrupt(format!("the pack {name:?} of a commit is retired")),
                },
                k => return newer(format!("retired object of kind {k}")),
            };
            let Some(g) = gen.checked_add(self.var()?) else {
                return corrupt("a retired generation is too large");
            };
            let d = self.var()?;
            secs = secs.wrapping_add((d >> 1) ^ (d & 1).wrapping_neg());
            gen = g;
            list.push(Retired { what, gen, secs });
        }
        Ok(list)
    }

    fn page_ref(&mut self) -> Result<PageRef> {
        let name = self.name()?;
        let len = self.var32()?;
        let sum = self.u32()?;
        let (live, entries, dead) = (self.var()?, self.var()?, self.var()?);
        let sparsest = match self.var()? {
            0 => None,
            s if s <= 0xffff => Some(s as u16 - 1),
            s => return corrupt(format!("sparsest is {s}")),
        };
        let small = self.var()?;
        let oldest_dead = if dead > 0 { Some(self.var()?) } else { None };
        Ok(PageRef {
            name,
            len,
            sum,
            sums: Sums {
                live,
                entries,
                dead,
                sparsest,
                small,
                oldest_dead,
            },
        })
    }

    fn tree(&mut self) -> Result<Tree> {
        Ok(match self.u8()? {
            0 => Tree::default(),
            1 => {
                let depth = self.u8()?;
                if depth > MAX_DEPTH {
                    return corrupt(format!("a tree of depth {depth}"));
                }
                let root = Some(self.page_ref()?);
                Tree { depth, root }
            }
            t => return newer(format!("tree tag {t}")),
        })
    }

    fn ranges(&mut self, max: u64) -> Result<Ranges> {
        let mut r = Ranges::default();
        let mut at = 0u64;
        for i in 0..self.len()? {
            let gap = self.var()?;
            let len = if gap & 1 == 1 { self.var()? } else { 1 };
            let from = at.checked_add(gap >> 1);
            let to = from.and_then(|f| f.checked_add(len));
            match (from, to) {
                (Some(from), Some(to)) if to <= max && len > 0 && (i == 0 || from > at) => {
                    r.0.insert(from, to);
                    at = to;
                }
                _ => return corrupt("ranges out of order"),
            }
        }
        Ok(r)
    }
}

fn check_entry(e: &Entry, seg_blocks: u16) -> Result<(), String> {
    let end = match e.at {
        // Written from the front. The compaction keeps blocks at any place.
        Location::Own { .. } => e.held,
        _ => seg_blocks,
    };
    if e.held == 0 || e.held > seg_blocks {
        return Err(format!("a segment with {} blocks", e.held));
    }
    if e.live.count() > e.held || e.live.next(end, true) != MAX_SEG_BLOCKS {
        return Err("a segment has live blocks that it does not hold".into());
    }
    if e.dead.is_some() && !e.live.is_none() {
        return Err("a dead segment has live blocks".into());
    }
    Ok(())
}

// --- pages

#[derive(Debug, Clone, PartialEq, Eq)]
enum Body {
    Index(BTreeMap<u8, PageRef>),
    Segments(BTreeMap<u8, Entry>),
    Packs(BTreeMap<u8, PackEntry>),
    Retired(Vec<Retired>),
}

/// A decoded page:
///
/// ```text
/// magic "cowtbl01" | version u16 | kind u8 | level u8 | count u16
///   | seg_blocks u16 | first u64 | body_len u32 | body | crc32c u32
/// ```
///
/// The body is a 64-bit map of the entries or children that exist, then
/// those in order; for the retired list just its records. Integers in the
/// body are LEB128. One content has exactly one encoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    kind: Kind,
    level: u8,
    first: u64,
    seg_blocks: u16,
    body: Body,
}

impl Page {
    fn sums(&self) -> Sums {
        let mut s = Sums::default();
        match &self.body {
            Body::Index(c) => c.values().for_each(|r| s.add(&r.sums)),
            Body::Segments(c) => c.values().for_each(|e| {
                let (live, small) = (e.live.count() as u64, e.is_small(self.seg_blocks));
                s.add(&Sums::of(live, e.sparse(), small, e.dead))
            }),
            Body::Packs(c) => c.values().for_each(|p| {
                s.add(&Sums::of(
                    p.live_bytes,
                    p.sparse(),
                    p.is_small(self.seg_blocks),
                    p.dead,
                ))
            }),
            Body::Retired(l) => s.entries = l.len() as u64,
        }
        s
    }

    fn encode(&self) -> Vec<u8> {
        fn map<T>(w: &mut W, items: &BTreeMap<u8, T>) -> usize {
            let bits = items.keys().fold(0u64, |m, &slot| m | 1 << slot);
            w.put(&bits.to_le_bytes());
            items.len()
        }
        let mut b = W::default();
        let count = match &self.body {
            Body::Index(c) => {
                let n = map(&mut b, c);
                c.values().for_each(|r| b.page_ref(r));
                n
            }
            Body::Segments(c) => {
                let n = map(&mut b, c);
                c.values().for_each(|e| b.entry(e, self.seg_blocks));
                n
            }
            Body::Packs(c) => {
                let n = map(&mut b, c);
                c.values().for_each(|p| b.pack(p));
                n
            }
            Body::Retired(l) => {
                b.retired(l);
                l.len()
            }
        };
        let mut w = W::default();
        w.put(&PAGE_MAGIC.to_le_bytes());
        w.put(&PAGE_VERSION.to_le_bytes());
        w.put(&[self.kind as u8, self.level]);
        w.put(&(count as u16).to_le_bytes());
        w.put(&self.seg_blocks.to_le_bytes());
        w.put(&self.first.to_le_bytes());
        w.put(&(b.0.len() as u32).to_le_bytes());
        w.put(&b.0);
        let sum = checksum32(&w.0);
        w.put(&sum.to_le_bytes());
        w.0
    }

    /// Decode a page and compare it with the reference that led to it.
    pub fn decode(raw: &[u8], r: &PageRef) -> Result<Self> {
        if raw.len() != r.len as usize || raw.len() < PAGE_HEADER + 4 {
            return corrupt(format!("page {:?} has {} bytes", r.name, raw.len()));
        }
        let (data, sum) = raw.split_at(raw.len() - 4);
        let sum = u32::from_le_bytes(sum.try_into().unwrap());
        if sum != r.sum || sum != checksum32(data) {
            return corrupt(format!("page {:?} has a wrong checksum", r.name));
        }
        let page = Self::parse(raw)?;
        if page.sums() != r.sums {
            return corrupt(format!("page {:?} has other sums", r.name));
        }
        Ok(page)
    }

    /// Everything but the comparison with a reference: for a page that this
    /// process has just made.
    pub(crate) fn parse(raw: &[u8]) -> Result<Self> {
        let mut h = R(raw);
        if h.u64()? != PAGE_MAGIC {
            return corrupt("not a table page");
        }
        let version = h.u16()?;
        if version != PAGE_VERSION {
            return newer(format!("page version {version}"));
        }
        let kind = match h.u8()? {
            1 => Kind::Segments,
            2 => Kind::Packs,
            3 => Kind::Retired,
            k => return newer(format!("page kind {k}")),
        };
        let (level, count, seg_blocks) = (h.u8()?, h.u16()? as usize, h.u16()?);
        let (first, len) = (h.u64()?, h.u32()? as usize);
        if level > MAX_DEPTH || kind.first(level, first) != first {
            return corrupt(format!("a page of level {level} at {first}"));
        }
        if seg_blocks == 0 || seg_blocks > MAX_SEG_BLOCKS {
            return corrupt(format!("segments of {seg_blocks} blocks"));
        }
        if kind == Kind::Segments && first >= MAX_BLOCK / seg_blocks as u64 {
            return corrupt(format!("a page of segments from {first} on"));
        }
        let mut b = R(h.take(len)?);
        h.take(4)?;
        h.end()?;

        fn items<'a, T>(
            b: &mut R<'a>,
            mut read: impl FnMut(&mut R<'a>, u8) -> Result<T>,
        ) -> Result<BTreeMap<u8, T>> {
            let bits = b.u64()?;
            (0..64)
                .filter(|slot| bits >> slot & 1 == 1)
                .map(|slot| Ok((slot, read(b, slot)?)))
                .collect()
        }
        let body = match (level, kind) {
            (0, Kind::Segments) => Body::Segments(items(&mut b, |b, _| b.entry(seg_blocks))?),
            (0, Kind::Packs) => Body::Packs(items(&mut b, |b, _| b.pack())?),
            (0, Kind::Retired) => Body::Retired(b.retired(RETIRED_PER_PAGE as usize)?),
            _ => Body::Index(items(&mut b, |b, slot| {
                if kind.child(level, first, slot).is_none() {
                    return corrupt("a child beyond the last number");
                }
                b.page_ref()
            })?),
        };
        b.end()?;
        let page = Self {
            kind,
            level,
            first,
            seg_blocks,
            body,
        };
        if count == 0 || page.encode() != raw {
            return corrupt("a page that no build writes");
        }
        Ok(page)
    }
}

/// Where merges and searches get pages from: the bucket, or a cache of it.
pub trait PageSource {
    /// The page `r` names, checked with [`Page::decode`].
    fn page(&self, r: &PageRef) -> Result<Arc<Page>>;

    /// Several pages. A source with a delay should fetch them at once.
    fn pages(&self, refs: &[PageRef]) -> Result<Vec<Arc<Page>>> {
        refs.iter().map(|r| self.page(r)).collect()
    }
}

// --- the waiting list

/// Ranges of numbers that neither overlap nor touch: first -> end.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Ranges(BTreeMap<u64, u64>);

impl Ranges {
    /// The first number of `from..to` that is in a range.
    fn overlap(&self, from: u64, to: u64) -> Option<u64> {
        if from >= to {
            return None;
        }
        let before = self.0.range(..=from).next_back();
        if before.is_some_and(|(_, &end)| end > from) {
            return Some(from);
        }
        self.0.range(from..to).next().map(|(&first, _)| first)
    }

    /// Add a range that overlaps none.
    fn add(&mut self, mut from: u64, mut to: u64) {
        if let Some((&first, &end)) = self.0.range(..=from).next_back() {
            if end == from {
                self.0.remove(&first);
                from = first;
            }
        }
        if let Some(end) = self.0.remove(&to) {
            to = end;
        }
        self.0.insert(from, to);
    }

    /// Take out all numbers of `from..to`.
    fn cut(&mut self, from: u64, to: u64) -> Vec<(u64, u64)> {
        let mut out = Vec::new();
        if let Some((&first, &end)) = self.0.range(..from).next_back() {
            if end > from {
                self.0.insert(first, from);
                self.0.insert(from, end);
            }
        }
        while let Some((&first, &end)) = self.0.range(from..to).next() {
            self.0.remove(&first);
            if end > to {
                self.0.insert(to, end);
            }
            out.push((first, end.min(to)));
        }
        out
    }
}

/// A change of the table, made by one commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    /// A segment that has no entry yet.
    Add { segno: u64, entry: Entry },
    /// Blocks that are no longer used. May span segments.
    Free { block: u64, len: u64 },
    /// The segment was copied to another place. The old object is retired
    /// when the change is merged.
    Move { segno: u64, at: Location, held: u16 },
    /// Dead segments whose objects are deleted.
    Drop { first: u64, count: u64 },
    /// A new pack. Its number must be [`TableRoot::next_pack`]. Comes
    /// before the segments in it.
    Pack { no: u64, name: ObjectName, len: u64 },
    /// Dead packs whose objects are deleted.
    DropPacks { first: u64, count: u64 },
}

/// Changes that are not in a page yet, folded as they come in: each
/// segment is in `adds` at most, or in `moves` and `frees`, or in `drops`.
/// So their order does not matter.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Changes {
    adds: BTreeMap<u64, Entry>,
    moves: BTreeMap<u64, (Location, u16)>,
    frees: Ranges,
    drops: Ranges,
    packs: BTreeMap<u64, PackEntry>,
    pack_drops: Ranges,
}

/// Changes of the pages below one index page.
struct Group {
    kind: Kind,
    weight: u64,
    /// (weight, first number of the page)
    leaves: Vec<(u64, u64)>,
}

/// An entry of the list takes about 4 times the bytes of a free block.
pub(crate) const ENTRY_WEIGHT: u64 = 4;

impl Changes {
    fn weight(&self) -> u64 {
        let entries = self.adds.len() + self.moves.len() + self.packs.len();
        let ranges = self.frees.0.len() + self.drops.0.len() + self.pack_drops.0.len();
        entries as u64 * ENTRY_WEIGHT + ranges as u64
    }

    /// Every list of ranges with the kind and the numbers per page.
    fn ranges(&self, seg_blocks: u16) -> [(Kind, u64, &Ranges); 3] {
        let blocks = seg_blocks as u64 * PAGE_ENTRIES;
        [
            (Kind::Segments, blocks, &self.frees),
            (Kind::Segments, PAGE_ENTRIES, &self.drops),
            (Kind::Packs, PAGE_ENTRIES, &self.pack_drops),
        ]
    }

    fn load(&self, seg_blocks: u16) -> u64 {
        let mut load = self.weight();
        for (_, per_page, ranges) in self.ranges(seg_blocks) {
            for (from, to) in &ranges.0 {
                load += (to - 1) / per_page - from / per_page;
            }
        }
        load
    }

    /// The pages with changes below their index pages, most changes first.
    /// Of long ranges only a part is looked at, so the work does not follow
    /// the length of a deleted file; the rest is found by the next call.
    fn groups(&self, seg_blocks: u16) -> Vec<Group> {
        let mut leaves: BTreeMap<(Kind, u64), u64> = BTreeMap::new();
        let entries = (self.adds.keys().map(|&no| (Kind::Segments, no)))
            .chain(self.moves.keys().map(|&no| (Kind::Segments, no)))
            .chain(self.packs.keys().map(|&no| (Kind::Packs, no)));
        for (kind, no) in entries {
            *leaves.entry((kind, kind.first(0, no))).or_default() += ENTRY_WEIGHT;
        }
        let mut more = 1 << 16;
        for (kind, per_page, ranges) in self.ranges(seg_blocks) {
            for (from, to) in &ranges.0 {
                let (first, last) = (from / per_page, (to - 1) / per_page);
                let extra = (last - first).min(more);
                more -= extra;
                for page in first..=first + extra {
                    *leaves.entry((kind, page * PAGE_ENTRIES)).or_default() += 1;
                }
            }
        }
        let mut groups: Vec<Group> = Vec::new();
        let mut last = None;
        for ((kind, leaf), weight) in leaves {
            let key = (kind, kind.first(1, leaf));
            if last != Some(key) {
                groups.push(Group {
                    kind,
                    weight: 0,
                    leaves: Vec::new(),
                });
                last = Some(key);
            }
            let g = groups.last_mut().unwrap();
            g.weight += weight;
            g.leaves.push((weight, leaf));
        }
        groups.sort_by_key(|g| std::cmp::Reverse(g.weight));
        for g in &mut groups {
            g.leaves
                .sort_by_key(|&(w, leaf)| (std::cmp::Reverse(w), leaf));
        }
        groups
    }

    /// The first page at or after `at` that has changes.
    fn next_page(&self, at: (Kind, u64), seg_blocks: u16) -> Option<(Kind, u64)> {
        let (kind, from) = at;
        let entry = match kind {
            Kind::Segments => {
                let add = self.adds.range(from..).next().map(|e| *e.0);
                lower(add, self.moves.range(from..).next().map(|e| *e.0))
            }
            _ => self.packs.range(from..).next().map(|e| *e.0),
        };
        let mut page = entry.map(|no| no / PAGE_ENTRIES);
        for (k, per_page, ranges) in self.ranges(seg_blocks) {
            if k == kind {
                let start = (from / PAGE_ENTRIES).saturating_mul(per_page);
                let first = ranges.overlap(start, u64::MAX);
                page = lower(page, first.map(|no| no / per_page));
            }
        }
        match (page, kind) {
            (Some(page), _) => Some((kind, page * PAGE_ENTRIES)),
            (None, Kind::Segments) => self.next_page((Kind::Packs, 0), seg_blocks),
            (None, _) => None,
        }
    }

    /// Is there a change for this segment?
    fn touches(&self, segno: u64, seg_blocks: u16) -> bool {
        let block = segno * seg_blocks as u64;
        self.adds.contains_key(&segno)
            || self.moves.contains_key(&segno)
            || self
                .frees
                .overlap(block, block + seg_blocks as u64)
                .is_some()
            || self.drops.overlap(segno, segno + 1).is_some()
    }

    fn touches_pack(&self, no: u64) -> bool {
        self.packs.contains_key(&no) || self.pack_drops.overlap(no, no + 1).is_some()
    }
}

/// Take `from..to`, block numbers of the volume, out of the live blocks of
/// segment `segno`, which contains the range.
fn free(live: &mut Live, seg_blocks: u16, segno: u64, from: u64, to: u64) -> Result<()> {
    let start = segno * seg_blocks as u64;
    let (a, b) = ((from - start) as u16, (to - start) as u16);
    if let Some(i) = live.first_free(a, b) {
        let block = start + i as u64;
        return Err(TableError::FreeOfFree { block });
    }
    live.clear(a, b);
    Ok(())
}

/// A range of blocks in pieces of one segment each: (segno, from, to).
fn pieces(from: u64, to: u64, seg_blocks: u16) -> impl Iterator<Item = (u64, u64, u64)> {
    let n = seg_blocks as u64;
    (from / n..to.div_ceil(n)).map(move |s| (s, from.max(s * n), to.min((s + 1) * n)))
}

// --- the root

/// How much a search may do. It reads the pages above those at level 0 too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Within {
    pub entries: usize,
    /// Pages at level 0.
    pub pages: usize,
}

impl Within {
    pub fn entries(entries: usize) -> Self {
        let pages = usize::MAX;
        Self { entries, pages }
    }
}

/// What a search found, in the order of numbers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found<T> {
    pub found: Vec<(u64, T)>,
    /// Where to go on, if the search ended because of its limits.
    pub next: Option<u64>,
    /// Pages at level 0 that it read.
    pub pages: usize,
}

/// One tree of pages. The page at `root` has level `depth` and starts at 0.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tree {
    pub depth: u8,
    pub root: Option<PageRef>,
}

/// The part of the table that is in every manifest: the roots of the
/// trees, and the changes that are not in a page yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRoot {
    seg_blocks: u16,
    /// Segments below this were inherited from another volume, see
    /// "Branches" above.
    first_own: u64,
    /// No segment below this ever had an entry. Blocks freed below it need
    /// no change.
    lowest: u64,
    segments: Tree,
    packs: Tree,
    next_pack: u64,
    /// Records `tail_first - n .. tail_first` of the retired list, where n
    /// is the number of records in the tree. The later ones are in `tail`.
    retired: Tree,
    tail_first: u64,
    tail: Vec<Retired>,
    /// Records before this one are deleted.
    retired_from: u64,
    /// The page of segments or packs with which the turn goes on, see
    /// "A commit" above.
    turn: (Kind, u64),
    changes: Changes,
}

/// What a merge writes into names and records.
#[derive(Debug, Clone, Copy)]
pub struct Stamp {
    pub epoch: u32,
    /// The generation that the merge is for.
    pub gen: u64,
    pub secs: u64,
    /// Number of the first page. Two tries of one generation must not use a
    /// name twice, so the next try starts after the pages of this one.
    pub n: u32,
}

/// What a merge made. Nothing is changed until a manifest with `root` is
/// committed. The pages must be stored before that.
#[derive(Debug)]
pub struct Merged {
    pub root: TableRoot,
    pub pages: Vec<(ObjectName, Vec<u8>)>,
}

impl TableRoot {
    /// The table of a volume without segments. `first_own` is 0, or for a
    /// branch the first segment number of its own.
    pub fn new(seg_blocks: u16, first_own: u64) -> Self {
        assert!((1..=MAX_SEG_BLOCKS).contains(&seg_blocks));
        assert!(first_own <= MAX_BLOCK / seg_blocks as u64);
        Self {
            seg_blocks,
            first_own,
            lowest: first_own,
            segments: Tree::default(),
            packs: Tree::default(),
            next_pack: 0,
            retired: Tree::default(),
            tail_first: 0,
            tail: Vec::new(),
            retired_from: 0,
            turn: (Kind::Segments, 0),
            changes: Changes::default(),
        }
    }

    pub fn seg_blocks(&self) -> u16 {
        self.seg_blocks
    }

    pub fn first_own(&self) -> u64 {
        self.first_own
    }

    /// The first segment that the table may have. Below [`Self::first_own`] only
    /// if segments of other volumes were copied into this one.
    pub fn lowest(&self) -> u64 {
        self.lowest
    }

    pub fn next_pack(&self) -> u64 {
        self.next_pack
    }

    /// How many packs are not dead, with those that wait to be added.
    pub fn packs(&self) -> u64 {
        self.pack_sums().entries + self.changes.packs.len() as u64
    }

    /// What the pages say about all segments. Changes that wait are not in
    /// it.
    pub fn segment_sums(&self) -> Sums {
        self.segments.root.map_or_else(Sums::default, |r| r.sums)
    }

    /// Small objects by the pages: what [`Self::next_small`] and
    /// [`Self::next_small_packs`] look for.
    pub fn small(&self) -> u64 {
        self.segment_sums().small + self.pack_sums().small
    }

    /// The generation that last changed a page of segments or packs. All
    /// searches find the same until the next one that does, but for what has
    /// a change that waits.
    pub fn merged_at(&self) -> u64 {
        let of = |t: &Tree| t.root.map_or(0, |r| r.name.gen);
        of(&self.segments).max(of(&self.packs))
    }

    /// How many segments are not dead, with those that wait to be added.
    pub fn segments(&self) -> u64 {
        self.segment_sums().entries + self.changes.adds.len() as u64
    }

    pub fn pack_sums(&self) -> Sums {
        self.packs.root.map_or_else(Sums::default, |r| r.sums)
    }

    /// Live blocks with the changes that wait. Not exact while freed
    /// inherited blocks wait.
    pub fn live_blocks(&self) -> u64 {
        let (added, freed) = self.waiting_blocks();
        (self.segment_sums().live + added).saturating_sub(freed)
    }

    /// Blocks added and blocks freed by the changes that wait.
    pub fn waiting_blocks(&self) -> (u64, u64) {
        let added = self.changes.adds.values().map(|e| e.live.count() as u64);
        let freed = self.changes.frees.0.iter().map(|(from, to)| to - from);
        (added.sum(), freed.sum())
    }

    /// Pages that waiting changes touch, changes of one page counted each.
    /// Follows the work that waits, so a long deletion can be held back
    /// while this is high. Above [`LIST_SOFT`] a merge has something to do.
    pub fn load(&self) -> u64 {
        self.changes.load(self.seg_blocks)
    }

    /// Size of the waiting list, in units of about 3 bytes.
    pub fn weight(&self) -> u64 {
        self.changes.weight()
    }

    pub fn tree(&self, kind: Kind) -> &Tree {
        match kind {
            Kind::Segments => &self.segments,
            Kind::Packs => &self.packs,
            Kind::Retired => &self.retired,
        }
    }

    /// The places that waiting changes give to new and to moved segments.
    pub fn waiting_places(&self) -> impl Iterator<Item = (u64, Location)> + '_ {
        let adds = self.changes.adds.iter().map(|(&no, e)| (no, e.at));
        adds.chain(self.changes.moves.iter().map(|(&no, m)| (no, m.0)))
    }

    fn max_segno(&self) -> u64 {
        MAX_BLOCK / self.seg_blocks as u64
    }

    // --- changes

    /// Add a change to the list. No page is read, so a change that
    /// contradicts a page is found only when it is merged. After an error
    /// nothing is changed.
    pub fn record(&mut self, c: Change) -> Result<()> {
        match c {
            Change::Add { segno, entry } => self.record_add(segno, entry),
            Change::Free { block, len } => self.record_free(block, len),
            Change::Move { segno, at, held } => self.record_move(segno, at, held),
            Change::Drop { first, count } => {
                let Some(end) = first.checked_add(count).filter(|&e| e <= self.max_segno()) else {
                    return Err(TableError::OutOfRange { segno: first });
                };
                let c = &mut self.changes;
                let n = self.seg_blocks as u64;
                let waiting = (c.adds.range(first..end).next().map(|a| *a.0))
                    .or(c.moves.range(first..end).next().map(|m| *m.0))
                    .or(c.frees.overlap(first * n, end * n).map(|b| b / n))
                    .or(c.drops.overlap(first, end));
                if let Some(segno) = waiting {
                    return conflict(format!("segment {segno} is dropped but has changes"));
                }
                if first < end {
                    c.drops.add(first, end);
                }
                Ok(())
            }
            Change::Pack { no, name, len } => {
                if no != self.next_pack {
                    return conflict(format!("pack {no} is not number {}", self.next_pack));
                }
                let entry = PackEntry {
                    name,
                    len,
                    segments: 0,
                    live_bytes: 0,
                    dead: None,
                };
                self.changes.packs.insert(no, entry);
                self.next_pack += 1;
                Ok(())
            }
            Change::DropPacks { first, count } => {
                let Some(end) = first.checked_add(count).filter(|&e| e <= self.next_pack) else {
                    return conflict(format!("pack {first} is dropped but unknown"));
                };
                let c = &mut self.changes;
                let waiting = (c.packs.range(first..end).next().map(|p| *p.0))
                    .or(c.pack_drops.overlap(first, end));
                if let Some(no) = waiting {
                    return conflict(format!("pack {no} is dropped but has changes"));
                }
                if first < end {
                    c.pack_drops.add(first, end);
                }
                Ok(())
            }
        }
    }

    fn record_add(&mut self, segno: u64, entry: Entry) -> Result<()> {
        if segno >= self.max_segno() {
            return Err(TableError::OutOfRange { segno });
        }
        check_entry(&entry, self.seg_blocks).or_else(conflict)?;
        if entry.dead.is_some() {
            return conflict(format!("segment {segno} is dead when added"));
        }
        let n = self.seg_blocks as u64;
        let (from, to) = (segno * n, (segno + 1) * n);
        let c = &self.changes;
        let twice = c.adds.contains_key(&segno) || c.moves.contains_key(&segno);
        if twice || c.drops.overlap(segno, segno + 1).is_some() {
            return conflict(format!("segment {segno} is added but has changes"));
        }
        if let Some(block) = c.frees.overlap(from, to) {
            // A branch may have freed inherited blocks before it made its
            // own copy of the segment, but the copy cannot bring them back.
            let own = segno >= self.first_own;
            let back = |b: &u64| c.frees.overlap(*b, b + 1).is_some();
            let back = entry.live.blocks().map(|i| from + i as u64).find(back);
            if let Some(block) = back.or(own.then_some(block)) {
                return Err(TableError::FreeOfFree { block });
            }
        }
        self.use_pack(&entry.at)?;
        self.changes.frees.cut(from, to);
        self.changes.adds.insert(segno, entry);
        self.lowest = self.lowest.min(segno);
        Ok(())
    }

    fn record_move(&mut self, segno: u64, at: Location, held: u16) -> Result<()> {
        if segno >= self.max_segno() {
            return Err(TableError::OutOfRange { segno });
        }
        if held == 0 || held > self.seg_blocks {
            return conflict(format!("segment {segno} is moved with {held} blocks"));
        }
        let c = &self.changes;
        if c.adds.contains_key(&segno)
            || c.moves.contains_key(&segno)
            || c.drops.overlap(segno, segno + 1).is_some()
        {
            return conflict(format!("segment {segno} is moved but has changes"));
        }
        self.use_pack(&at)?;
        self.changes.moves.insert(segno, (at, held));
        Ok(())
    }

    /// Can [`Change::Move`] of this segment be recorded? Not while another
    /// change of it waits, but for blocks that are freed.
    pub fn can_move(&self, segno: u64) -> bool {
        let c = &self.changes;
        !c.adds.contains_key(&segno)
            && !c.moves.contains_key(&segno)
            && c.drops.overlap(segno, segno + 1).is_none()
    }

    /// Count a segment that is stored in a pack. Only a pack that is still
    /// in the list takes segments: packs are written once, with all their
    /// segments. Counting them here, and not in the merge, keeps a pack
    /// from being empty while segments of it wait in the list.
    fn use_pack(&mut self, at: &Location) -> Result<()> {
        let Location::Pack {
            no,
            name,
            offset,
            len,
        } = at
        else {
            return Ok(());
        };
        let Some(p) = self.changes.packs.get_mut(no) else {
            return conflict(format!("a segment is put into pack {no}, which is not new"));
        };
        let end = offset.checked_add(*len as u64);
        let bytes = p.live_bytes + *len as u64;
        if p.dead.is_some() || p.name != *name || end.is_none_or(|e| e > p.len) || bytes > p.len {
            return conflict(format!("a segment does not fit into pack {no}"));
        }
        p.segments += 1;
        p.live_bytes = bytes;
        Ok(())
    }

    fn record_free(&mut self, block: u64, len: u64) -> Result<()> {
        let n = self.seg_blocks;
        let Some(to) = block.checked_add(len).filter(|&to| to <= MAX_BLOCK) else {
            let segno = block / n as u64;
            return Err(TableError::OutOfRange { segno });
        };
        // Only another volume has blocks below that.
        let from = block.max(self.lowest * n as u64);
        if from >= to {
            return Ok(());
        }
        let c = &mut self.changes;
        if let Some(block) = c.frees.overlap(from, to) {
            return Err(TableError::FreeOfFree { block });
        }
        let segs = from / n as u64..to.div_ceil(n as u64);
        if let Some(segno) = c.drops.overlap(segs.start, segs.end) {
            let block = from.max(segno * n as u64);
            return Err(TableError::FreeOfFree { block });
        }
        let mut added = Vec::new();
        for (&segno, e) in c.adds.range(segs) {
            let a = from.max(segno * n as u64);
            let b = to.min((segno + 1) * n as u64);
            let mut live = e.live;
            free(&mut live, n, segno, a, b)?;
            added.push((segno, live, a, b));
        }
        // Everything is checked. What is not in an added segment waits.
        let mut at = from;
        for (segno, live, a, b) in added {
            if at < a {
                c.frees.add(at, a);
            }
            at = b;
            c.adds.get_mut(&segno).unwrap().live = live;
        }
        if at < to {
            c.frees.add(at, to);
        }
        Ok(())
    }

    // --- searches

    /// The page of `kind` that covers `no`.
    fn leaf(&self, src: &dyn PageSource, kind: Kind, no: u64) -> Result<Option<Arc<Page>>> {
        let tree = self.tree(kind);
        let mut level = tree.depth;
        let Some(mut r) = tree.root else {
            return Ok(None);
        };
        if kind.first(level, no) != 0 {
            return Ok(None);
        }
        loop {
            let page = self.fetch(src, kind, level, kind.first(level, no), &r)?;
            let Body::Index(children) = &page.body else {
                return Ok(Some(page));
            };
            match children.get(&kind.slot(level, no)) {
                Some(child) => r = *child,
                None => return Ok(None),
            }
            level -= 1;
        }
    }

    fn fetch(
        &self,
        src: &dyn PageSource,
        kind: Kind,
        level: u8,
        first: u64,
        r: &PageRef,
    ) -> Result<Arc<Page>> {
        let page = src.page(r)?;
        self.expect(&page, kind, level, first, r)?;
        Ok(page)
    }

    /// Is this the page that belongs there?
    fn expect(&self, p: &Page, kind: Kind, level: u8, first: u64, r: &PageRef) -> Result<()> {
        if (p.kind, p.level, p.first, p.seg_blocks) != (kind, level, first, self.seg_blocks) {
            return corrupt(format!(
                "page {:?} is {:?} level {} at {}, not {kind:?} level {level} at {first}",
                r.name, p.kind, p.level, p.first
            ));
        }
        Ok(())
    }

    /// The entry of a segment with the changes that wait. `None` for a
    /// segment that does not exist, and for an inherited one of which the
    /// branch has no copy: that one is found through the lineage.
    pub fn get(&self, src: &dyn PageSource, segno: u64) -> Result<Option<Entry>> {
        let c = &self.changes;
        if let Some(e) = c.adds.get(&segno) {
            return Ok(Some(*e));
        }
        if segno >= self.max_segno() || c.drops.overlap(segno, segno + 1).is_some() {
            return Ok(None);
        }
        let Some(mut e) = self.merged(src, segno)? else {
            return Ok(None);
        };
        self.bring_up_to_date(segno, &mut e)?;
        Ok(Some(e))
    }

    /// The entry of a pack. Changes of the list change its counts only once
    /// they are merged, but for the segments that came with a new pack.
    pub fn get_pack(&self, src: &dyn PageSource, no: u64) -> Result<Option<PackEntry>> {
        let c = &self.changes;
        if let Some(p) = c.packs.get(&no) {
            return Ok(Some(*p));
        }
        if c.pack_drops.overlap(no, no + 1).is_some() {
            return Ok(None);
        }
        let Some(page) = self.leaf(src, Kind::Packs, no)? else {
            return Ok(None);
        };
        let Body::Packs(entries) = &page.body else {
            return corrupt("a page of another kind");
        };
        Ok(entries.get(&((no % PAGE_ENTRIES) as u8)).copied())
    }

    /// Where a segment is stored, with the changes that wait. Unlike
    /// [`Self::get`] it does not look at the blocks they free: one that
    /// contradicts the table must stop commits, not reads.
    pub fn locate(&self, src: &dyn PageSource, segno: u64) -> Result<Option<Location>> {
        let c = &self.changes;
        if let Some(e) = c.adds.get(&segno) {
            return Ok(Some(e.at));
        }
        if let Some((at, _)) = c.moves.get(&segno) {
            return Ok(Some(*at));
        }
        if segno >= self.max_segno() || c.drops.overlap(segno, segno + 1).is_some() {
            return Ok(None);
        }
        Ok(self.merged(src, segno)?.map(|e| e.at))
    }

    /// [`Self::locate`], and the blocks that are live. One that was freed twice
    /// is free, and no error here either.
    pub fn locate_live(
        &self,
        src: &dyn PageSource,
        segno: u64,
    ) -> Result<Option<(Location, Live)>> {
        let c = &self.changes;
        if let Some(e) = c.adds.get(&segno) {
            return Ok(Some((e.at, e.live)));
        }
        if segno >= self.max_segno() || c.drops.overlap(segno, segno + 1).is_some() {
            return Ok(None);
        }
        let Some(mut e) = self.merged(src, segno)? else {
            return Ok(None);
        };
        let first = segno * self.seg_blocks as u64;
        for (from, to) in self.waiting_frees(segno) {
            e.live.clear((from - first) as u16, (to - first) as u16);
        }
        let at = c.moves.get(&segno).map_or(e.at, |(at, _)| *at);
        Ok(Some((at, e.live)))
    }

    /// The freed blocks of a segment that wait, as ranges.
    fn waiting_frees(&self, segno: u64) -> impl Iterator<Item = (u64, u64)> + '_ {
        let frees = &self.changes.frees;
        let n = self.seg_blocks as u64;
        let (mut at, end) = (segno * n, (segno + 1) * n);
        std::iter::from_fn(move || {
            let from = frees.overlap(at, end)?;
            at = (*frees.0.range(..=from).next_back()?.1).min(end);
            Some((from, at))
        })
    }

    /// The segments of each pack, and their bytes, that cannot be moved yet: a
    /// change that waits moves them out of it, or puts them there. The page of
    /// the pack may count them.
    pub(crate) fn waiting_in_packs(
        &self,
        src: &dyn PageSource,
    ) -> Result<BTreeMap<u64, (u32, u64)>> {
        let c = &self.changes;
        let mut held: Vec<_> = c.adds.values().filter_map(Entry::holds).collect();
        for (&segno, (at, _)) in &c.moves {
            held.extend(self.merged(src, segno)?.and_then(|e| e.holds()));
            if let Location::Pack { no, len, .. } = *at {
                held.push((no, len));
            }
        }
        let mut packs = BTreeMap::<u64, (u32, u64)>::new();
        for (no, len) in held {
            let n = packs.entry(no).or_default();
            *n = (n.0 + 1, n.1 + len as u64);
        }
        Ok(packs)
    }

    /// The entry of a segment as the pages have it.
    fn merged(&self, src: &dyn PageSource, segno: u64) -> Result<Option<Entry>> {
        let Some(page) = self.leaf(src, Kind::Segments, segno)? else {
            return Ok(None);
        };
        let Body::Segments(entries) = &page.body else {
            return corrupt("a page of another kind");
        };
        Ok(entries.get(&((segno % PAGE_ENTRIES) as u8)).copied())
    }

    /// Apply the move and the freed blocks that wait for a merged entry.
    /// Returns how many blocks it frees.
    fn bring_up_to_date(&self, segno: u64, e: &mut Entry) -> Result<u64> {
        let c = &self.changes;
        if let Some(&(at, held)) = c.moves.get(&segno) {
            (e.at, e.held) = (at, held);
        }
        let mut freed = 0;
        for (from, to) in self.waiting_frees(segno) {
            free(&mut e.live, self.seg_blocks, segno, from, to)?;
            freed += to - from;
        }
        Ok(freed)
    }

    /// Visit every segment that is not dead, with the changes that wait.
    /// Reads all pages of segments.
    pub fn live_maps(
        &self,
        src: &dyn PageSource,
        visit: &mut dyn FnMut(u64, &Entry),
    ) -> Result<()> {
        let c = &self.changes;
        let (mut result, mut freed) = (Ok(()), 0);
        self.walk(src, Kind::Segments, 0, &|_| true, &mut |page| {
            for (segno, e) in page.segments().filter(|(_, e)| e.dead.is_none()) {
                let mut e = *e;
                match self.bring_up_to_date(segno, &mut e) {
                    Ok(n) => freed += n,
                    Err(e) => {
                        result = Err(e);
                        return false;
                    }
                }
                visit(segno, &e);
            }
            true
        })?;
        result?;
        c.adds.iter().for_each(|(&segno, e)| visit(segno, e));
        // Without a parent every freed block is one of a segment that is
        // here and not dead.
        let all: u64 = c.frees.0.iter().map(|(from, to)| to - from).sum();
        if self.first_own == 0 && freed != all {
            return conflict("blocks are freed in a segment that is dead or does not exist");
        }
        Ok(())
    }

    /// Visit every object that this table names. An object may be named more
    /// than once. Reads all pages, except below those for which `visit`
    /// returns false; for other objects its result has no meaning.
    pub fn objects(
        &self,
        src: &dyn PageSource,
        visit: &mut dyn FnMut(Named) -> bool,
    ) -> Result<()> {
        let c = &self.changes;
        for kind in [Kind::Segments, Kind::Packs, Kind::Retired] {
            let tree = self.tree(kind);
            let mut todo: Vec<(u8, u64, PageRef)> = Vec::new();
            todo.extend(tree.root.map(|r| (tree.depth, 0, r)));
            while let Some((level, first, r)) = todo.pop() {
                if !visit(Named::Page(r)) {
                    continue;
                }
                let page = self.fetch(src, kind, level, first, &r)?;
                todo.extend(page.children().map(|(first, r)| (level - 1, first, *r)));
                for (segno, e) in page.segments() {
                    let at = e.at;
                    if c.moves.contains_key(&segno) {
                        visit(Named::Replaced { segno, at });
                    } else if e.dead.is_none() {
                        visit(Named::Live { segno, at });
                    } else if c.drops.overlap(segno, segno + 1).is_none() {
                        visit(Named::Dead { segno, at });
                    }
                }
                for (no, p) in page.packs() {
                    if c.pack_drops.overlap(no, no + 1).is_none() {
                        visit(Named::Pack { no, entry: *p });
                    }
                }
                for (_, r) in page.retired().filter(|r| r.0 >= self.retired_from) {
                    visit(Named::Retired(r.what));
                }
            }
        }
        for (segno, at) in self.waiting_places() {
            visit(Named::Live { segno, at });
        }
        for (&no, p) in &c.packs {
            visit(Named::Pack { no, entry: *p });
        }
        for (_, r) in self.tail_records().filter(|r| r.0 >= self.retired_from) {
            visit(Named::Retired(r.what));
        }
        Ok(())
    }

    /// Visit all pages at level 0 from the one that covers `from` on, in
    /// order, without reading below a page whose sums are not wanted, until
    /// `visit` returns false.
    fn walk(
        &self,
        src: &dyn PageSource,
        kind: Kind,
        from: u64,
        want: &dyn Fn(&Sums) -> bool,
        visit: &mut dyn FnMut(&Page) -> bool,
    ) -> Result<()> {
        // Pages to visit, the next one last.
        let tree = self.tree(kind);
        let mut todo: Vec<(u8, u64, PageRef)> = Vec::new();
        todo.extend(tree.root.map(|r| (tree.depth, 0, r)));
        while let Some((level, first, r)) = todo.pop() {
            if kind.last(level, first) < from || !want(&r.sums) {
                continue;
            }
            let page = self.fetch(src, kind, level, first, &r)?;
            let Body::Index(children) = &page.body else {
                if !visit(&page) {
                    return Ok(());
                }
                continue;
            };
            for (&slot, child) in children.iter().rev() {
                let first = kind.child(level, first, slot).expect("checked by decode");
                todo.push((level - 1, first, *child));
            }
        }
        Ok(())
    }

    /// Look at the entries of `kind` from `from` on that are in pages with
    /// wanted sums. `read` takes those of a page that are wanted.
    fn find<T>(
        &self,
        src: &dyn PageSource,
        kind: Kind,
        from: u64,
        within: Within,
        want: &dyn Fn(&Sums) -> bool,
        read: &dyn Fn(&Page, &mut Vec<(u64, T)>),
    ) -> Result<Found<T>> {
        let (mut found, mut next, mut pages) = (Vec::new(), None, 0);
        self.walk(src, kind, from, want, &mut |page| {
            read(page, &mut found);
            pages += 1;
            let full = found.len() >= within.entries || pages >= within.pages;
            next = full.then(|| kind.last(0, page.first) + 1);
            !full
        })?;
        if found.len() > within.entries {
            found.truncate(within.entries);
            next = Some(found.last().map_or(from, |f| f.0 + 1));
        }
        Ok(Found { found, next, pages })
    }

    fn find_segments(
        &self,
        src: &dyn PageSource,
        from: u64,
        within: Within,
        want: &dyn Fn(&Sums) -> bool,
        take: &dyn Fn(u64, &Entry) -> bool,
    ) -> Result<Found<Entry>> {
        self.find(src, Kind::Segments, from, within, want, &|page, found| {
            let wanted = page
                .segments()
                .filter(|(no, e)| *no >= from && take(*no, e));
            let wanted = wanted.filter(|(no, _)| !self.changes.touches(*no, self.seg_blocks));
            found.extend(wanted.map(|(no, e)| (no, *e)));
        })
    }

    fn find_packs(
        &self,
        src: &dyn PageSource,
        from: u64,
        within: Within,
        want: &dyn Fn(&Sums) -> bool,
        take: &dyn Fn(u64, &PackEntry) -> bool,
    ) -> Result<Found<PackEntry>> {
        self.find(src, Kind::Packs, from, within, want, &|page, found| {
            let wanted = page.packs().filter(|(no, p)| *no >= from && take(*no, p));
            let wanted = wanted.filter(|(no, _)| !self.changes.touches_pack(*no));
            found.extend(wanted.map(|(no, p)| (no, *p)));
        })
    }

    /// Segments from number `from` on that died before generation
    /// `before`. Like all searches for work, this skips segments with a
    /// change that waits: what may be deleted or rewritten is decided by
    /// merged pages alone. A dead segment in a pack has no object of its
    /// own; it is only dropped.
    pub fn next_dead(
        &self,
        src: &dyn PageSource,
        from: u64,
        before: u64,
        limit: usize,
    ) -> Result<Vec<(u64, Entry)>> {
        self.next_dead_but(src, from, before, limit, &BTreeSet::new())
    }

    /// [`Self::next_dead`] without the segments in `done`, of which the
    /// objects are deleted already.
    pub fn next_dead_but(
        &self,
        src: &dyn PageSource,
        from: u64,
        before: u64,
        limit: usize,
        done: &BTreeSet<u64>,
    ) -> Result<Vec<(u64, Entry)>> {
        let take = |no, e: &Entry| e.dead.is_some_and(|d| d.gen < before) && !done.contains(&no);
        let within = Within::entries(limit);
        Ok(self
            .find_segments(src, from, within, &dead_before(before), &take)?
            .found)
    }

    /// How many dead segments are neither in `done` nor dropped by a change
    /// that waits. Reads no page.
    pub fn dead_but(&self, done: &BTreeSet<u64>) -> u64 {
        dead_but(&self.segment_sums(), &self.changes.drops, done)
    }

    /// Packs without segments, likewise.
    pub fn next_dead_packs(
        &self,
        src: &dyn PageSource,
        from: u64,
        before: u64,
        limit: usize,
    ) -> Result<Vec<(u64, PackEntry)>> {
        self.next_dead_packs_but(src, from, before, limit, &BTreeSet::new())
    }

    /// [`Self::next_dead_packs`] without those in `done`, of which the
    /// objects are deleted already.
    pub fn next_dead_packs_but(
        &self,
        src: &dyn PageSource,
        from: u64,
        before: u64,
        limit: usize,
        done: &BTreeSet<u64>,
    ) -> Result<Vec<(u64, PackEntry)>> {
        let take =
            |no, p: &PackEntry| p.dead.is_some_and(|d| d.gen < before) && !done.contains(&no);
        let within = Within::entries(limit);
        Ok(self
            .find_packs(src, from, within, &dead_before(before), &take)?
            .found)
    }

    /// [`Self::dead_but`] for packs.
    pub fn dead_packs_but(&self, done: &BTreeSet<u64>) -> u64 {
        dead_but(&self.pack_sums(), &self.changes.pack_drops, done)
    }

    /// Segments from number `from` on, wherever they are stored, of which at
    /// most `at_most` thousandths are live.
    pub fn next_sparse(
        &self,
        src: &dyn PageSource,
        from: u64,
        at_most: u16,
        within: Within,
    ) -> Result<Found<Entry>> {
        self.find_segments(src, from, within, &sparse_to(at_most), &|_, e| {
            e.sparse().is_some_and(|s| s <= at_most)
        })
    }

    /// Packs of which segments need at most `at_most` thousandths.
    pub fn next_sparse_packs(
        &self,
        src: &dyn PageSource,
        from: u64,
        at_most: u16,
        within: Within,
    ) -> Result<Found<PackEntry>> {
        self.find_packs(src, from, within, &sparse_to(at_most), &|_, p| {
            p.sparse().is_some_and(|s| s <= at_most)
        })
    }

    /// Segments in small objects of their own, see [`Sums::small`].
    pub fn next_small(
        &self,
        src: &dyn PageSource,
        from: u64,
        within: Within,
    ) -> Result<Found<Entry>> {
        let take = |_, e: &Entry| e.is_small(self.seg_blocks);
        self.find_segments(src, from, within, &|s| s.small > 0, &take)
    }

    /// Small packs.
    pub fn next_small_packs(
        &self,
        src: &dyn PageSource,
        from: u64,
        within: Within,
    ) -> Result<Found<PackEntry>> {
        self.find_packs(src, from, within, &|s| s.small > 0, &|_, p| {
            p.is_small(self.seg_blocks)
        })
    }

    /// Visit the pages of segments and packs, with their level, that
    /// `older`, an earlier table of this volume, does not have. What both
    /// have is not read. The retired list is left out: a copy of the volume
    /// needs none, and must have the root that [`Self::for_copy`] returns.
    pub fn differing_pages(
        &self,
        older: &TableRoot,
        src: &dyn PageSource,
        visit: &mut dyn FnMut(Kind, u8, &PageRef),
    ) -> Result<()> {
        for kind in [Kind::Segments, Kind::Packs] {
            let (new, old) = (self.tree(kind), older.tree(kind));
            let mut theirs = old.root.filter(|_| new.depth <= old.depth);
            // Go down to the level where the new tree starts.
            for level in (new.depth + 1..=old.depth).rev() {
                if let Some(r) = theirs {
                    let page = older.fetch(src, kind, level, 0, &r)?;
                    theirs = page.index().get(&0).copied();
                }
            }
            let mut todo: Vec<(u8, u64, PageRef, Option<PageRef>)> = Vec::new();
            todo.extend(new.root.map(|r| (new.depth, 0, r, theirs)));
            while let Some((level, first, mine, theirs)) = todo.pop() {
                if theirs.is_some_and(|t| t.name == mine.name) {
                    continue;
                }
                visit(kind, level, &mine);
                if level == 0 {
                    continue;
                }
                let page = self.fetch(src, kind, level, first, &mine)?;
                let theirs_page = match theirs {
                    Some(t) => Some(older.fetch(src, kind, level, first, &t)?),
                    None => None,
                };
                for (&slot, child) in page.index() {
                    let first = kind.child(level, first, slot).expect("checked by decode");
                    let other = if level == old.depth + 1 {
                        // The new tree is higher: the old root is a child.
                        old.root.filter(|_| first == 0)
                    } else {
                        (theirs_page.as_ref()).and_then(|p| p.index().get(&slot).copied())
                    };
                    todo.push((level - 1, first, *child, other));
                }
            }
        }
        Ok(())
    }

    /// The root for a copy of the volume in another place: the same table
    /// with an empty retired list, because the objects in that list, and its
    /// own pages, are not copied. The changes that wait come along. When one
    /// of them moves a segment, the copy retires an object that it may never
    /// have had, so deleting what does not exist must be no error there.
    pub fn for_copy(&self) -> Self {
        Self {
            retired: Tree::default(),
            tail_first: 0,
            tail: Vec::new(),
            retired_from: 0,
            ..self.clone()
        }
    }

    // --- the retired list

    /// Number of the record after the last one.
    fn retired_end(&self) -> u64 {
        self.tail_first + self.tail.len() as u64
    }

    /// Records of the retired list that are not deleted.
    pub fn retired_len(&self) -> u64 {
        self.retired_end() - self.retired_from
    }

    /// The number of the first record that is not deleted. A number never
    /// stands for another record later.
    pub fn retired_from(&self) -> u64 {
        self.retired_from
    }

    /// The records that are not in a page, with their numbers.
    pub fn tail_records(&self) -> impl Iterator<Item = (u64, &Retired)> {
        (self.tail.iter().enumerate()).map(|(i, r)| (self.tail_first + i as u64, r))
    }

    /// Add an object that no entry names (any more) to the retired list.
    /// `gen` is the generation that this change is for.
    pub fn retire(&mut self, what: Object, gen: u64, secs: u64) -> Result<()> {
        if self.tail.last().is_some_and(|r| r.gen > gen) {
            return conflict(format!("{what:?} is retired in the past generation {gen}"));
        }
        self.tail.push(Retired { what, gen, secs });
        Ok(())
    }

    /// The oldest objects of the retired list that no generation from
    /// `before` on needs. The list is in the order of generations, so it is
    /// deleted from the front.
    pub fn next_retired(
        &self,
        src: &dyn PageSource,
        before: u64,
        limit: usize,
    ) -> Result<Vec<Retired>> {
        self.next_retired_from(src, self.retired_from, before, limit)
    }

    /// [`Self::next_retired`] from record number `at` on.
    pub fn next_retired_from(
        &self,
        src: &dyn PageSource,
        mut at: u64,
        before: u64,
        limit: usize,
    ) -> Result<Vec<Retired>> {
        let mut found: Vec<Retired> = Vec::new();
        while found.len() < limit && at < self.retired_end() {
            let page;
            let records = if at >= self.tail_first {
                &self.tail[(at - self.tail_first) as usize..]
            } else {
                page = self.leaf(src, Kind::Retired, at)?;
                match page.as_ref().map(|p| &p.body) {
                    Some(Body::Retired(l)) => &l[(at % RETIRED_PER_PAGE) as usize..],
                    _ => return corrupt(format!("retired record {at} is missing")),
                }
            };
            let ripe = records.iter().take_while(|r| r.gen < before).count();
            found.extend(&records[..ripe.min(limit - found.len())]);
            if ripe < records.len() {
                break;
            }
            at += records.len() as u64;
        }
        Ok(found)
    }

    /// The first `count` records of [`Self::next_retired`] are deleted.
    pub fn drop_retired(&mut self, count: u64) -> Result<()> {
        if count > self.retired_len() {
            return conflict(format!(
                "{count} retired objects deleted, not that many exist"
            ));
        }
        self.retired_from += count;
        if self.retired.root.is_none() && self.retired_len() == 0 {
            self.tail.clear();
            self.tail_first = self.retired_from.next_multiple_of(RETIRED_PER_PAGE);
            self.retired_from = self.tail_first;
        }
        Ok(())
    }

    /// Pages of the retired list of which all records are deleted.
    fn deleted_pages(&self) -> u64 {
        (self.retired_from.min(self.tail_first) - self.first_retired()) / RETIRED_PER_PAGE
    }

    /// Number of the first record in the tree.
    fn first_retired(&self) -> u64 {
        self.tail_first - self.retired.root.map_or(0, |r| r.sums.entries)
    }

    // --- merging

    /// Move waiting changes into pages if there are more than
    /// [`LIST_SOFT`], and write about `budget` bytes of pages at most. With
    /// [`MERGE_BYTES`] each such merge takes at least the next 3 pages in
    /// turn, 5 or more as a rule. So a change waits for a third as many
    /// merges, at most, as there are pages with changes before its own.
    pub fn merge(&self, src: &dyn PageSource, at: Stamp, budget: usize) -> Result<Merged> {
        let keep = if self.load() > LIST_SOFT {
            LIST_SOFT * 7 / 8
        } else {
            LIST_SOFT
        };
        self.merge_to(src, at, keep, budget)
    }

    /// Move waiting changes into pages until the load is `keep` or about
    /// `budget` bytes are written. An idle volume uses this with 0, so that
    /// space is given back although the list is short. Above [`LIST_HARD`]
    /// the budget does not count: the list is in every manifest.
    pub fn merge_to(
        &self,
        src: &dyn PageSource,
        at: Stamp,
        keep: u64,
        budget: usize,
    ) -> Result<Merged> {
        if self.tail.last().is_some_and(|r| r.gen > at.gen) {
            return conflict(format!("a merge for the past generation {}", at.gen));
        }
        let mut m = Merge {
            src,
            at,
            old: self,
            root: self.clone(),
            leaves: BTreeMap::new(),
            index: HashMap::new(),
            bytes: 0,
            retired: Vec::new(),
            pages: Vec::new(),
        };
        m.run(keep, budget)?;
        m.finish()
    }

    // --- encoding

    /// ```text
    /// version u16 | page entries u16 | retired per page u16 | seg_blocks u16
    ///   | first_own | lowest | segments | packs | next_pack
    ///   | retired tree | tail_first | retired_from | tail
    ///   | turn: kind u8, page | changes | crc32c u32
    /// ```
    pub fn encode(&self) -> Vec<u8> {
        let mut w = W::default();
        for v in [
            ROOT_VERSION,
            PAGE_ENTRIES as u16,
            RETIRED_PER_PAGE as u16,
            self.seg_blocks,
        ] {
            w.put(&v.to_le_bytes());
        }
        w.var(self.first_own);
        w.var(self.lowest);
        w.tree(&self.segments);
        w.tree(&self.packs);
        w.var(self.next_pack);
        w.tree(&self.retired);
        w.var(self.tail_first);
        w.var(self.retired_from);
        w.var(self.tail.len() as u64);
        w.retired(&self.tail);
        w.0.push(self.turn.0 as u8);
        w.var(self.turn.1 / PAGE_ENTRIES);

        let c = &self.changes;
        w.var(c.adds.len() as u64);
        let mut last = 0;
        for (&no, e) in &c.adds {
            w.var(no - last);
            w.entry(e, self.seg_blocks);
            last = no;
        }
        w.var(c.moves.len() as u64);
        let mut last = 0;
        for (&no, (at, held)) in &c.moves {
            w.var(no - last);
            w.0.push(location_kind(at));
            w.var((self.seg_blocks - held) as u64);
            w.location(at);
            last = no;
        }
        w.var(c.packs.len() as u64);
        let mut last = 0;
        for (&no, p) in &c.packs {
            w.var(no - last);
            w.pack(p);
            last = no;
        }
        w.ranges(&c.frees);
        w.ranges(&c.drops);
        w.ranges(&c.pack_drops);
        let sum = checksum32(&w.0);
        w.put(&sum.to_le_bytes());
        w.0
    }

    pub fn decode(raw: &[u8]) -> Result<Self> {
        let Some(at) = raw.len().checked_sub(4) else {
            return corrupt("it ends too early");
        };
        let (data, sum) = raw.split_at(at);
        if checksum32(data) != u32::from_le_bytes(sum.try_into().unwrap()) {
            return corrupt("the root has a wrong checksum");
        }
        let root = Self::parse(data)?;
        if root.encode() != raw {
            return corrupt("a root that no build writes");
        }
        Ok(root)
    }

    fn parse(data: &[u8]) -> Result<Self> {
        let mut r = R(data);
        let (version, entries, records) = (r.u16()?, r.u16()? as u64, r.u16()? as u64);
        if (version, entries, records) != (ROOT_VERSION, PAGE_ENTRIES, RETIRED_PER_PAGE) {
            return newer(format!(
                "version {version}, pages of {entries} and {records} entries"
            ));
        }
        let seg_blocks = r.u16()?;
        if seg_blocks == 0 || seg_blocks > MAX_SEG_BLOCKS {
            return corrupt(format!("segments of {seg_blocks} blocks"));
        }
        let first_own = r.var()?;
        let max = MAX_BLOCK / seg_blocks as u64;
        if first_own > max {
            return corrupt(format!("the first own segment is {first_own}"));
        }
        let mut t = Self::new(seg_blocks, first_own);
        t.lowest = r.var()?;
        t.segments = r.tree()?;
        t.packs = r.tree()?;
        t.next_pack = r.var()?;
        t.retired = r.tree()?;
        t.tail_first = r.var()?;
        t.retired_from = r.var()?;
        let count = r.len()?;
        t.tail = r.retired(count)?;
        let kind = match r.u8()? {
            1 => Kind::Segments,
            2 => Kind::Packs,
            k => return corrupt(format!("a turn of kind {k}")),
        };
        let page = r.var()?;
        if page > MAX_BLOCK / PAGE_ENTRIES {
            return corrupt(format!("a turn at page {page}"));
        }
        t.turn = (kind, page * PAGE_ENTRIES);
        let in_tree = t.retired.root.map_or(0, |r| r.sums.entries);
        let end = t.tail_first.checked_add(count as u64);
        if t.tail_first % RETIRED_PER_PAGE != 0
            || in_tree % RETIRED_PER_PAGE != 0
            || in_tree > t.tail_first
            || t.retired_from < t.tail_first - in_tree
            || end.is_none_or(|end| t.retired_from > end)
            || t.lowest > first_own
        {
            return corrupt("a root with impossible numbers");
        }

        fn numbered<'a, T>(
            r: &mut R<'a>,
            end: u64,
            mut read: impl FnMut(&mut R<'a>) -> Result<T>,
        ) -> Result<BTreeMap<u64, T>> {
            let mut map = BTreeMap::new();
            let mut no = 0u64;
            for i in 0..r.len()? {
                let add = r.var()?;
                no = match no.checked_add(add) {
                    Some(no) if no < end && (i == 0 || add > 0) => no,
                    _ => return corrupt("changes out of order"),
                };
                map.insert(no, read(r)?);
            }
            Ok(map)
        }
        let c = &mut t.changes;
        c.adds = numbered(&mut r, max, |r| r.entry(seg_blocks))?;
        c.moves = numbered(&mut r, max, |r| {
            let kind = r.u8()?;
            let held = r.held(seg_blocks)?;
            Ok((r.location(kind)?, held))
        })?;
        c.packs = numbered(&mut r, t.next_pack, |r| r.pack())?;
        c.frees = r.ranges(MAX_BLOCK)?;
        c.drops = r.ranges(max)?;
        c.pack_drops = r.ranges(t.next_pack)?;
        r.end()?;

        // A segment has one kind of change, but for moves and freed blocks.
        let n = seg_blocks as u64;
        let dropped = |no: &u64| c.drops.overlap(*no, no + 1).is_some();
        let freed = |no: &u64| c.frees.overlap(no * n, (no + 1) * n).is_some();
        if c.adds.values().any(|e| e.dead.is_some())
            || (c.adds.keys()).any(|no| dropped(no) || freed(no) || c.moves.contains_key(no))
            || c.moves.keys().any(dropped)
            || (c.drops.0.iter()).any(|(a, b)| c.frees.overlap(a * n, b * n).is_some())
            || (c.packs.keys()).any(|no| c.pack_drops.overlap(*no, no + 1).is_some())
        {
            return corrupt("changes that contradict each other");
        }
        Ok(t)
    }
}

fn newer<T>(m: impl Into<String>) -> Result<T> {
    Err(TableError::Newer(m.into()))
}

fn dead_but(sums: &Sums, drops: &Ranges, done: &BTreeSet<u64>) -> u64 {
    let dropped: u64 = drops.0.iter().map(|(from, to)| to - from).sum();
    let done = (done.iter()).filter(|&&no| drops.overlap(no, no + 1).is_none());
    (sums.dead).saturating_sub(dropped + done.count() as u64)
}

fn dead_before(before: u64) -> impl Fn(&Sums) -> bool {
    move |s| s.oldest_dead.is_some_and(|gen| gen < before)
}

fn sparse_to(at_most: u16) -> impl Fn(&Sums) -> bool {
    move |s| s.sparsest.is_some_and(|n| n <= at_most)
}

impl Page {
    /// Memory that this page takes, about.
    pub fn memory(&self) -> usize {
        // The nodes of a map are between half full and full.
        fn map<T>(items: &BTreeMap<u8, T>) -> usize {
            items.len() * (std::mem::size_of::<T>() + 1) * 3 / 2
        }
        let body = match &self.body {
            Body::Index(c) => map(c),
            Body::Segments(c) => map(c),
            Body::Packs(c) => map(c),
            Body::Retired(l) => l.len() * std::mem::size_of::<Retired>(),
        };
        std::mem::size_of::<Self>() + body
    }

    /// The pages below an index page, with their first numbers.
    pub fn children(&self) -> impl Iterator<Item = (u64, &PageRef)> {
        self.index().iter().map(|(&slot, r)| {
            let first = self.kind.child(self.level, self.first, slot);
            (first.expect("checked by decode"), r)
        })
    }

    pub fn segments(&self) -> impl Iterator<Item = (u64, &Entry)> {
        static NONE: BTreeMap<u8, Entry> = BTreeMap::new();
        let entries = match &self.body {
            Body::Segments(e) => e,
            _ => &NONE,
        };
        (entries.iter()).map(|(&slot, e)| (self.first + slot as u64, e))
    }

    pub fn packs(&self) -> impl Iterator<Item = (u64, &PackEntry)> {
        static NONE: BTreeMap<u8, PackEntry> = BTreeMap::new();
        let packs = match &self.body {
            Body::Packs(p) => p,
            _ => &NONE,
        };
        (packs.iter()).map(|(&slot, p)| (self.first + slot as u64, p))
    }

    /// Records of the retired list, the first with the number `first` of
    /// the page.
    pub fn retired(&self) -> impl Iterator<Item = (u64, &Retired)> {
        let list: &[Retired] = match &self.body {
            Body::Retired(l) => l,
            _ => &[],
        };
        (list.iter().enumerate()).map(|(i, r)| (self.first + i as u64, r))
    }

    fn index(&self) -> &BTreeMap<u8, PageRef> {
        static NONE: BTreeMap<u8, PageRef> = BTreeMap::new();
        match &self.body {
            Body::Index(c) => c,
            _ => &NONE,
        }
    }
}

// --- the merge

/// Bytes that a new page counts in the budget.
const EMPTY_PAGE: usize = 64;

/// A page at level 0 that a merge works on.
struct Leaf {
    old: Option<PageRef>,
    body: Body,
    changed: bool,
}

struct Merge<'a> {
    src: &'a dyn PageSource,
    at: Stamp,
    old: &'a TableRoot,
    root: TableRoot,
    leaves: BTreeMap<(Kind, u64), Leaf>,
    /// Index pages of `old` by level and first number.
    index: HashMap<(Kind, u8, u64), Option<Arc<Page>>>,
    /// Estimate of what will be written.
    bytes: usize,
    retired: Vec<Object>,
    pages: Vec<(ObjectName, Vec<u8>)>,
}

impl Merge<'_> {
    fn run(&mut self, keep: u64, budget: usize) -> Result<()> {
        if self.root.load() > keep {
            self.take_turn(TURN_BYTES.min(budget / 4))?;
        }
        // Every page that is merged lowers the load, so this ends.
        loop {
            let mut worked = false;
            for g in self.root.changes.groups(self.root.seg_blocks) {
                let mut chosen = Vec::new();
                let (mut load, mut weight) = (self.root.load(), self.root.weight());
                let mut bytes = self.bytes;
                for (w, leaf) in g.leaves {
                    if weight <= LIST_HARD && (load <= keep || bytes >= budget) {
                        break;
                    }
                    let old = self.old_ref(g.kind, 0, leaf)?;
                    bytes = bytes.max(self.bytes) + old.map_or(EMPTY_PAGE, |r| r.len as usize);
                    chosen.push(leaf);
                    load = load.saturating_sub(w);
                    weight = weight.saturating_sub(w);
                }
                if chosen.is_empty() {
                    return Ok(());
                }
                self.apply(g.kind, &chosen)?;
                worked = true;
            }
            if !worked {
                return Ok(());
            }
        }
    }

    /// Merge the pages whose turn it is: the next ones with changes in the
    /// order of their numbers, about `budget` bytes of them.
    fn take_turn(&mut self, budget: usize) -> Result<()> {
        let mut chosen: BTreeMap<Kind, Vec<u64>> = BTreeMap::new();
        let mut bytes = 0;
        while bytes < budget {
            let (c, n) = (&self.root.changes, self.root.seg_blocks);
            let next = c.next_page(self.root.turn, n);
            let Some((kind, first)) = next.or_else(|| c.next_page((Kind::Segments, 0), n)) else {
                break;
            };
            let pages = chosen.entry(kind).or_default();
            if pages.contains(&first) {
                break; // once round
            }
            pages.push(first);
            let before = self.bytes;
            let old = self.old_ref(kind, 0, first)?;
            // With the index pages that this read.
            bytes += self.bytes - before + old.map_or(EMPTY_PAGE, |r| r.len as usize);
            self.root.turn = (kind, first + PAGE_ENTRIES);
        }
        (chosen.iter()).try_for_each(|(&kind, firsts)| self.apply(kind, firsts))
    }

    /// The reference to the page at `level` that starts at `first`.
    fn old_ref(&mut self, kind: Kind, level: u8, first: u64) -> Result<Option<PageRef>> {
        let tree = self.old.tree(kind);
        if level > tree.depth || kind.first(tree.depth, first) != 0 {
            return Ok(None);
        }
        if level == tree.depth {
            return Ok(tree.root);
        }
        let parent = self.old_index(kind, level + 1, kind.first(level + 1, first))?;
        Ok(parent.and_then(|p| p.index().get(&kind.slot(level + 1, first)).copied()))
    }

    fn old_index(&mut self, kind: Kind, level: u8, first: u64) -> Result<Option<Arc<Page>>> {
        if let Some(page) = self.index.get(&(kind, level, first)) {
            return Ok(page.clone());
        }
        let page = match self.old_ref(kind, level, first)? {
            Some(r) => {
                self.bytes += r.len as usize;
                Some(self.old.fetch(self.src, kind, level, first, &r)?)
            }
            None => None,
        };
        self.index.insert((kind, level, first), page.clone());
        Ok(page)
    }

    /// Get pages at level 0 ready to be changed.
    fn load(&mut self, kind: Kind, firsts: &[u64]) -> Result<()> {
        let mut found: Vec<(u64, PageRef)> = Vec::new();
        for &first in firsts {
            if self.leaves.contains_key(&(kind, first)) {
                continue;
            }
            if let Some(r) = self.old_ref(kind, 0, first)? {
                found.push((first, r));
                continue;
            }
            // Counted also if it stays empty, which bounds the work for a
            // long range of inherited blocks.
            self.bytes += EMPTY_PAGE;
            let body = match kind {
                Kind::Packs => Body::Packs(BTreeMap::new()),
                _ => Body::Segments(BTreeMap::new()),
            };
            let (old, changed) = (None, false);
            self.leaves
                .insert((kind, first), Leaf { old, body, changed });
        }
        let refs: Vec<PageRef> = found.iter().map(|f| f.1).collect();
        let pages = self.src.pages(&refs)?;
        if pages.len() != refs.len() {
            return conflict("the source returned another number of pages");
        }
        for ((first, r), page) in found.into_iter().zip(pages) {
            self.old.expect(&page, kind, 0, first, &r)?;
            self.bytes += r.len as usize;
            let (old, body, changed) = (Some(r), page.body.clone(), false);
            self.leaves
                .insert((kind, first), Leaf { old, body, changed });
        }
        Ok(())
    }

    fn apply(&mut self, kind: Kind, firsts: &[u64]) -> Result<()> {
        self.load(kind, firsts)?;
        if kind == Kind::Packs {
            return firsts.iter().try_for_each(|&first| self.apply_packs(first));
        }
        let mut left: BTreeMap<u64, (u32, u64)> = BTreeMap::new();
        for &first in firsts {
            self.apply_segments(first, &mut left)?;
        }
        self.leave_packs(left)
    }

    /// Apply all changes of one page of segments. `left` counts segments
    /// and bytes that left a pack.
    fn apply_segments(&mut self, first: u64, left: &mut BTreeMap<u64, (u32, u64)>) -> Result<()> {
        let end = first + PAGE_ENTRIES;
        let n = self.root.seg_blocks;
        let first_own = self.root.first_own;
        let dead = Some(Dead {
            gen: self.at.gen,
            secs: self.at.secs,
        });
        let c = &mut self.root.changes;
        let leaf = self.leaves.get_mut(&(Kind::Segments, first)).unwrap();
        let Body::Segments(entries) = &mut leaf.body else {
            return corrupt("a page of another kind");
        };
        let slot = |segno: u64| (segno - first) as u8;
        // What each pack is known to hold: the entries before, and what
        // was counted when a change came in.
        let mut held: Vec<(u64, u32)> = Vec::new();
        let mut touched: Vec<u8> = Vec::new();

        while let Some((&segno, _)) = c.adds.range(first..end).next() {
            let e = c.adds.remove(&segno).unwrap();
            if entries.insert(slot(segno), e).is_some() {
                return conflict(format!("segment {segno} is added but exists"));
            }
            held.extend(e.holds());
            touched.push(slot(segno));
            self.bytes += 16;
        }
        while let Some((&segno, _)) = c.moves.range(first..end).next() {
            let (at, blocks) = c.moves.remove(&segno).unwrap();
            let Some(e) = entries.get_mut(&slot(segno)) else {
                return conflict(format!("segment {segno} is moved but does not exist"));
            };
            if e.at == at {
                // Would retire the object that is in use.
                return conflict(format!("segment {segno} is moved to where it is"));
            }
            match e.at {
                Location::Own { epoch } => self.retired.push(Object::Segment { segno, epoch }),
                Location::Pack { .. } => held.extend(e.holds()),
            }
            if let Location::Pack { no, len, .. } = at {
                held.push((no, len));
            }
            (e.at, e.held) = (at, blocks);
            touched.push(slot(segno));
        }
        for (from, to) in c.frees.cut(first * n as u64, end * n as u64) {
            for (segno, from, to) in pieces(from, to, n) {
                let Some(e) = entries.get_mut(&slot(segno)) else {
                    if segno < first_own {
                        continue;
                    }
                    return Err(TableError::FreeOfFree { block: from });
                };
                if !touched.contains(&slot(segno)) {
                    held.extend(e.holds());
                    touched.push(slot(segno));
                }
                free(&mut e.live, n, segno, from, to)?;
                self.bytes += 3;
            }
        }
        for &s in &touched {
            let e = entries.get_mut(&s).unwrap();
            if e.dead.is_none() && e.live.is_none() {
                e.dead = dead;
                self.bytes += 8;
            }
            if let Err(m) = check_entry(e, n) {
                return conflict(format!("segment {}: {m}", first + s as u64));
            }
            if let Some(now) = e.holds() {
                let i = held.iter().position(|h| *h == now);
                held.swap_remove(i.expect("counted above"));
            }
        }
        for (no, len) in held {
            let l = left.entry(no).or_default();
            *l = (l.0 + 1, l.1 + len as u64);
        }
        leaf.changed |= !touched.is_empty();
        for (from, to) in c.drops.cut(first, end) {
            for segno in from..to {
                if entries
                    .remove(&slot(segno))
                    .is_none_or(|e| e.dead.is_none())
                {
                    return conflict(format!("segment {segno} is dropped but not dead"));
                }
                leaf.changed = true;
            }
        }
        Ok(())
    }

    /// Count segments that left their packs, in the merge that changed the
    /// segments. A pack without segments is dead from then on.
    fn leave_packs(&mut self, left: BTreeMap<u64, (u32, u64)>) -> Result<()> {
        let mut firsts: Vec<u64> = (left.keys())
            .filter(|no| !self.root.changes.packs.contains_key(no))
            .map(|&no| Kind::Packs.first(0, no))
            .collect();
        firsts.dedup();
        self.load(Kind::Packs, &firsts)?;
        for (no, (segments, bytes)) in left {
            let waiting = self.root.changes.packs.get_mut(&no);
            let leaf = self
                .leaves
                .get_mut(&(Kind::Packs, Kind::Packs.first(0, no)));
            let pack = waiting.or_else(|| {
                let leaf = leaf?;
                leaf.changed = true;
                match &mut leaf.body {
                    Body::Packs(p) => p.get_mut(&((no % PAGE_ENTRIES) as u8)),
                    _ => None,
                }
            });
            let Some(p) = pack else {
                return conflict(format!("pack {no} does not exist but had segments"));
            };
            if p.segments < segments || p.live_bytes < bytes {
                return conflict(format!("pack {no} had more segments than it knows"));
            }
            p.segments -= segments;
            p.live_bytes -= bytes;
            end_pack(no, p, self.at)?;
        }
        Ok(())
    }

    fn apply_packs(&mut self, first: u64) -> Result<()> {
        let end = first + PAGE_ENTRIES;
        let c = &mut self.root.changes;
        let leaf = self.leaves.get_mut(&(Kind::Packs, first)).unwrap();
        let Body::Packs(entries) = &mut leaf.body else {
            return corrupt("a page of another kind");
        };
        while let Some((&no, _)) = c.packs.range(first..end).next() {
            let mut p = c.packs.remove(&no).unwrap();
            end_pack(no, &mut p, self.at)?;
            if entries.insert((no - first) as u8, p).is_some() {
                return conflict(format!("pack {no} is added but exists"));
            }
            leaf.changed = true;
            self.bytes += 24;
        }
        for (from, to) in c.pack_drops.cut(first, end) {
            for no in from..to {
                let gone = entries.remove(&((no - first) as u8));
                if gone.is_none_or(|p| p.dead.is_none()) {
                    return conflict(format!("pack {no} is dropped but not dead"));
                }
                leaf.changed = true;
            }
        }
        Ok(())
    }

    // --- writing

    fn write(&mut self, kind: Kind, level: u8, first: u64, body: Body) -> PageRef {
        let page = Page {
            kind,
            level,
            first,
            seg_blocks: self.root.seg_blocks,
            body,
        };
        let raw = page.encode();
        let name = ObjectName {
            epoch: self.at.epoch,
            gen: self.at.gen,
            // Unique together with the generation, so it may wrap.
            n: self.at.n.wrapping_add(self.pages.len() as u32),
        };
        let r = PageRef {
            name,
            len: raw.len() as u32,
            sum: u32::from_le_bytes(raw[raw.len() - 4..].try_into().unwrap()),
            sums: page.sums(),
        };
        self.pages.push((name, raw));
        r
    }

    fn retire(&mut self, old: Option<PageRef>) {
        self.retired.extend(old.map(|r| Object::Page(r.name)));
    }

    /// Write the index pages above pages that changed at level 0; `None` is
    /// a page that is gone.
    fn grow(&mut self, kind: Kind, mut changed: BTreeMap<u64, Option<PageRef>>) -> Result<Tree> {
        let old = *self.old.tree(kind);
        let mut depth = old.depth;
        if let Some((&last, _)) = changed.iter().rfind(|c| c.1.is_some()) {
            while kind.first(depth, last) != 0 {
                depth += 1;
            }
        }
        for level in 1..=depth {
            if level == old.depth + 1 && old.root.is_some() {
                // The old root becomes the first child.
                changed.entry(0).or_insert(old.root);
            }
            let mut parents: BTreeMap<u64, Vec<(u8, Option<PageRef>)>> = BTreeMap::new();
            for (first, r) in changed {
                let slot = kind.slot(level, first);
                let parent = parents.entry(kind.first(level, first)).or_default();
                parent.push((slot, r));
            }
            changed = BTreeMap::new();
            for (first, new) in parents {
                let page = self.old_index(kind, level, first)?;
                let old_ref = self.old_ref(kind, level, first)?;
                let mut children = page.map_or_else(BTreeMap::new, |p| p.index().clone());
                for (slot, r) in new {
                    match r {
                        Some(r) => children.insert(slot, r),
                        None => children.remove(&slot),
                    };
                }
                self.retire(old_ref);
                let r = (!children.is_empty())
                    .then(|| self.write(kind, level, first, Body::Index(children)));
                changed.insert(first, r);
            }
        }
        // Without a change below, `changed` is empty.
        Ok(match changed.get(&0) {
            None => old,
            Some(None) => Tree::default(),
            Some(&root) => Tree { depth, root },
        })
    }

    fn finish(mut self) -> Result<Merged> {
        for kind in [Kind::Segments, Kind::Packs] {
            let mut changed = BTreeMap::new();
            let firsts: Vec<u64> = (self.leaves.iter())
                .filter(|((k, _), leaf)| *k == kind && leaf.changed)
                .map(|((_, first), _)| *first)
                .collect();
            for first in firsts {
                let leaf = self.leaves.remove(&(kind, first)).unwrap();
                self.retire(leaf.old);
                let empty = match &leaf.body {
                    Body::Segments(e) => e.is_empty(),
                    Body::Packs(p) => p.is_empty(),
                    _ => false,
                };
                let r = (!empty).then(|| self.write(kind, 0, first, leaf.body));
                changed.insert(first, r);
            }
            let tree = self.grow(kind, changed)?;
            match kind {
                Kind::Segments => self.root.segments = tree,
                _ => self.root.packs = tree,
            }
        }
        self.finish_retired()?;
        Ok(Merged {
            root: self.root,
            pages: self.pages,
        })
    }

    fn list_retired(&mut self) {
        let (gen, secs) = (self.at.gen, self.at.secs);
        let new = self.retired.drain(..);
        self.root
            .tail
            .extend(new.map(|what| Retired { what, gen, secs }));
    }

    /// Move full pages of the retired list out of the root, and take away
    /// those at the front whose records are all deleted.
    fn finish_retired(&mut self) -> Result<()> {
        self.list_retired();
        let full = self.root.tail.len() as u64 / RETIRED_PER_PAGE;
        let deleted = self.root.deleted_pages();
        if full == 0 && deleted < RETIRED_SLACK {
            return Ok(());
        }
        let mut changed = BTreeMap::new();
        let first = self.root.first_retired();
        for i in 0..deleted.min(RETIRED_BATCH) {
            let first = first + i * RETIRED_PER_PAGE;
            let old = self.old_ref(Kind::Retired, 0, first)?;
            if old.is_none() {
                return corrupt(format!("retired records from {first} on are missing"));
            }
            self.retire(old);
            changed.insert(first, None);
        }
        for _ in 0..full {
            let first = self.root.tail_first;
            let rest = self.root.tail.split_off(RETIRED_PER_PAGE as usize);
            let page = std::mem::replace(&mut self.root.tail, rest);
            let r = self.write(Kind::Retired, 0, first, Body::Retired(page));
            changed.insert(first, Some(r));
            self.root.tail_first += RETIRED_PER_PAGE;
        }
        self.root.retired = self.grow(Kind::Retired, changed)?;
        // What this replaced itself waits for the next page.
        self.list_retired();
        Ok(())
    }
}

/// Mark a pack dead if nothing is left in it.
fn end_pack(no: u64, p: &mut PackEntry, at: Stamp) -> Result<()> {
    if p.segments > 0 || p.dead.is_some() {
        return Ok(());
    }
    if p.live_bytes > 0 {
        return conflict(format!("pack {no} is empty but has live bytes"));
    }
    p.dead = Some(Dead {
        gen: at.gen,
        secs: at.secs,
    });
    Ok(())
}

/// Tables for the tests of this crate.
#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    /// Segments stored at `at` with `held` blocks each, of which the first
    /// `live` are live: all in the list, none in a page. A pack begins with
    /// its last segment.
    pub fn table(seg_blocks: u16, segments: &[(u64, Location, u16, u16)]) -> TableRoot {
        let mut t = TableRoot::new(seg_blocks, 0);
        for &(segno, at, held, live) in segments {
            new_pack(&mut t, &at);
            let entry = Entry {
                held,
                live: Live::first(live),
                at,
                dead: None,
            };
            t.record(Change::Add { segno, entry }).unwrap();
        }
        t
    }

    /// Make the pack of `at` known, unless it is.
    pub fn new_pack(t: &mut TableRoot, at: &Location) {
        if let Location::Pack {
            no,
            name,
            offset,
            len,
        } = *at
        {
            let len = offset + len as u64;
            if no == t.next_pack() {
                t.record(Change::Pack { no, name, len }).unwrap();
            }
        }
    }

    /// The only segment of pack `no`, which the compaction of generation
    /// `gen` made: an object of `len` bytes.
    pub fn in_cpack(no: u64, epoch: u32, gen: u64, len: usize) -> Location {
        let n = ObjectName::COMPACTION + no as u32;
        Location::Pack {
            no,
            name: ObjectName { epoch, gen, n },
            offset: 0,
            len: len as u32,
        }
    }

    pub fn at_epoch(epoch: u32) -> Location {
        Location::Own { epoch }
    }

    /// For tables that have no pages.
    pub struct NoPages;

    impl PageSource for NoPages {
        fn page(&self, r: &PageRef) -> Result<Arc<Page>> {
            corrupt(format!("page {:?} is not expected", r.name))
        }
    }

    /// `t` with all changes in pages, made for generation `gen`.
    pub fn merge(t: &TableRoot, src: &dyn PageSource, epoch: u32, gen: u64) -> Merged {
        let at = Stamp {
            epoch,
            gen,
            secs: 1_700_000_000 + gen,
            n: 0,
        };
        t.merge_to(src, at, 0, usize::MAX).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::{BTreeSet, HashSet};
    use std::sync::atomic::{AtomicU64, Ordering};

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    // --- the model that chose the sizes

    /// What a volume looks like and what its commits do.
    #[derive(Clone, Copy)]
    struct Load {
        name: &'static str,
        segments: u64,
        /// Blocks freed per commit, in random places.
        frees: u64,
        /// Bytes of an average entry.
        entry: u64,
        /// Old blocks die less often the older they are, as after many
        /// random overwrites; otherwise all are equally likely.
        aged: bool,
    }

    /// Sizes to choose.
    #[derive(Clone, Copy)]
    struct Sizes {
        page: u64,
        fanout: u64,
        soft: usize,
        hard: usize,
        budget: u64,
    }

    #[derive(Default, Debug)]
    struct Cost {
        average: u64,
        largest: u64,
        list: u64,
        puts: f64,
    }

    /// Bytes of an entry of which `freed` random blocks are gone.
    fn entry_bytes(freed: u64) -> u64 {
        let mut r = Rng(7);
        let total: usize = (0..200)
            .map(|_| {
                let mut live = Live::first(512);
                for _ in 0..freed {
                    let b = r.below(512) as u16;
                    live.clear(b, b + 1);
                }
                let mut w = W::default();
                let at = Location::Own { epoch: 3 };
                let (held, dead) = (512, None);
                w.entry(
                    &Entry {
                        held,
                        live,
                        at,
                        dead,
                    },
                    512,
                );
                w.0.len()
            })
            .sum();
        total as u64 / 200
    }

    fn simulate(l: Load, s: Sizes, commits: u64) -> Cost {
        const REF: u64 = 24; // bytes of a child in an index page
        const BASE: u64 = 2048; // the rest of the manifest
        let mut r = Rng(1);
        let mut list: BTreeMap<u64, u64> = BTreeMap::new(); // leaf -> frees
        let mut turn = 0;
        let mut waiting = 0u64;
        let warm = commits / 2 + 2 * s.soft as u64 / l.frees;
        let mut levels = 1;
        let mut x = l.segments.div_ceil(s.page).div_ceil(s.fanout);
        while x > 1 {
            x = x.div_ceil(s.fanout);
            levels += 1;
        }
        let blocks = l.segments * 512;
        let mut cost = Cost::default();
        let mut puts = 0;
        for c in 0..commits + warm {
            for _ in 0..l.frees {
                let seg = if l.aged {
                    // Exponential: the volume was written over many times.
                    let u = (r.below(1 << 40) + 1) as f64 / (1u64 << 40) as f64;
                    let age = -u.ln() * l.segments as f64;
                    (l.segments * 40).saturating_sub(1 + age as u64)
                } else {
                    r.below(l.segments)
                };
                *list.entry(seg / s.page).or_default() += 1;
                waiting += 1;
            }
            let (mut bytes, mut written, mut objects) = (0, 0, 0);
            let path = levels * (s.fanout * REF + 40);
            let leaf_bytes = s.page * l.entry + 40;
            let mut groups_done = BTreeSet::new();
            if waiting > s.soft as u64 {
                while written < s.budget / 4 && waiting > 0 {
                    let next = list.range(turn..).next().or_else(|| list.iter().next());
                    let (&leaf, &n) = next.unwrap();
                    list.remove(&leaf);
                    waiting -= n;
                    turn = leaf + 1;
                    if groups_done.insert(leaf / s.fanout) {
                        written += path;
                        objects += levels;
                    }
                    written += leaf_bytes;
                    objects += 1;
                }
            }
            while waiting > s.hard as u64 || (waiting > s.soft as u64 && written < s.budget) {
                // The index page with the most entries, then its fullest leaves.
                let mut groups: BTreeMap<u64, u64> = BTreeMap::new();
                for (leaf, n) in &list {
                    *groups.entry(leaf / s.fanout).or_default() += n;
                }
                let g = *groups.iter().max_by_key(|g| g.1).unwrap().0;
                let mut leaves: Vec<(u64, u64)> = list
                    .range(g * s.fanout..(g + 1) * s.fanout)
                    .map(|(&leaf, &n)| (n, leaf))
                    .collect();
                leaves.sort_unstable_by(|a, b| b.cmp(a));
                if groups_done.insert(g) {
                    written += path;
                    objects += levels;
                }
                for (n, leaf) in leaves {
                    let forced = waiting > s.hard as u64;
                    let wanted = waiting > s.soft as u64 * 7 / 8 && written < s.budget;
                    if !forced && !wanted {
                        break;
                    }
                    list.remove(&leaf);
                    waiting -= n;
                    written += leaf_bytes;
                    objects += 1;
                }
            }
            // A free is the distance to the one before it, and one bit.
            let gap = 2 * blocks / waiting.max(1);
            let mut w = W::default();
            w.var(gap);
            let list_bytes = waiting * w.0.len() as u64;
            bytes += BASE + list_bytes + written;
            if c >= warm {
                cost.average += bytes;
                cost.largest = cost.largest.max(bytes);
                cost.list += list_bytes;
                puts += objects;
            }
        }
        cost.average /= commits;
        cost.list /= commits;
        cost.puts = puts as f64 / commits as f64;
        cost
    }

    /// Prints the numbers behind the sizes chosen above.
    /// cargo test --release -p churnfs-object segtable::tests::model -- --ignored --nocapture
    #[test]
    #[ignore = "prints a table; run by hand"]
    fn model() {
        const TIB: u64 = 1 << 19; // segments of 2 MiB
        let (fresh, few, worn) = (entry_bytes(0), entry_bytes(10), entry_bytes(128));
        println!("bytes per entry: full {fresh}, 10 blocks gone {few}, 128 gone {worn}");
        println!("KB per commit average/largest (list), objects per commit, bytes per freed block");
        for (size, segments) in [("1 TiB", TIB), ("10 TiB", 10 * TIB), ("1 PiB", 1024 * TIB)] {
            for (name, frees, entry, aged) in [
                ("one file, few freed", 16, few, false),
                ("one file, worn", 16, worn, false),
                ("64 blocks, worn", 64, worn, false),
                ("1,000 blocks, worn", 1000, worn, false),
                ("1,000 blocks, aged", 1000, worn, true),
            ] {
                if segments > 10 * TIB && frees > 16 {
                    continue; // takes too long to simulate
                }
                let l = Load {
                    name,
                    segments,
                    frees,
                    entry,
                    aged,
                };
                println!("{size}, {}", l.name);
                let list = [
                    (1024, 32768),
                    (2048, 32768),
                    (4096, 16384),
                    (4096, 32768),
                    (4096, 65536),
                    (8192, 32768),
                ];
                let pages = [(64, 64), (64, 128), (128, 64), (128, 128), (512, 64)];
                let chosen = (list[3], pages[0]);
                let rows = (pages.iter().map(|&p| (chosen.0, p)))
                    .chain(list.iter().map(|&l| (l, chosen.1)));
                for ((soft, hard), (page, fanout)) in rows {
                    let s = Sizes {
                        page,
                        fanout,
                        soft,
                        hard,
                        budget: MERGE_BYTES as u64,
                    };
                    let c = simulate(l, s, 150);
                    println!(
                        "  page {page:3}, fanout {fanout:3}, list {soft:4}/{hard:5}: \
                         {:4}/{:4} ({:3}), {:6.1}, {:5}",
                        c.average >> 10,
                        c.largest >> 10,
                        c.list >> 10,
                        c.puts,
                        c.average / frees
                    );
                }
            }
        }
    }

    // --- helpers

    /// Pages by name, as the bucket holds them.
    #[derive(Default)]
    struct Store {
        pages: RefCell<HashMap<ObjectName, Vec<u8>>>,
        /// Names of the pages read since the last look.
        reads: RefCell<Vec<ObjectName>>,
    }

    impl PageSource for Store {
        fn page(&self, r: &PageRef) -> Result<Arc<Page>> {
            self.reads.borrow_mut().push(r.name);
            let pages = self.pages.borrow();
            let Some(raw) = pages.get(&r.name) else {
                return corrupt(format!("page {:?} is not in the store", r.name));
            };
            Ok(Arc::new(Page::decode(raw, r)?))
        }
    }

    impl Store {
        fn put(&self, m: &Merged) {
            for (name, raw) in &m.pages {
                let old = self.pages.borrow_mut().insert(*name, raw.clone());
                assert!(old.is_none(), "{name:?} is used twice");
            }
        }

        fn take_reads(&self) -> usize {
            std::mem::take(&mut *self.reads.borrow_mut()).len()
        }
    }

    fn stamp(gen: u64, n: u32) -> Stamp {
        let secs = 1_800_000_000 + gen;
        Stamp {
            epoch: 3,
            gen,
            secs,
            n,
        }
    }

    const ALL: usize = usize::MAX;

    /// Merge everything and store the pages.
    fn drain(t: &TableRoot, s: &Store, gen: u64) -> TableRoot {
        let m = t.merge_to(s, stamp(gen, 0), 0, ALL).unwrap();
        s.put(&m);
        assert_eq!(m.root.load(), 0);
        m.root
    }

    fn own(live: u16) -> Entry {
        Entry {
            held: live,
            live: Live::first(live),
            at: Location::Own { epoch: 3 },
            dead: None,
        }
    }

    fn name(gen: u64, n: u32) -> ObjectName {
        ObjectName { epoch: 3, gen, n }
    }

    fn add(segno: u64, entry: Entry) -> Change {
        Change::Add { segno, entry }
    }

    fn free_range(block: u64, len: u64) -> Change {
        Change::Free { block, len }
    }

    /// Record `c`, which must fail and change nothing.
    fn refused(t: &TableRoot, c: Change) -> TableError {
        let mut after = t.clone();
        let e = after.record(c).expect_err("accepted");
        assert_eq!(after, *t, "changed by a refused {c:?}");
        e
    }

    fn block_of(e: TableError) -> u64 {
        match e {
            TableError::FreeOfFree { block } => block,
            e => panic!("another error: {e}"),
        }
    }

    /// A table with the equal segments `0..count` in pages, without the
    /// detour through the list.
    fn build(s: &Store, count: u64, entry: Entry) -> TableRoot {
        let old = TableRoot::new(512, 0);
        let mut m = Merge {
            src: s,
            at: stamp(1, 0),
            old: &old,
            root: old.clone(),
            leaves: BTreeMap::new(),
            index: HashMap::new(),
            bytes: 0,
            retired: Vec::new(),
            pages: Vec::new(),
        };
        let mut changed = BTreeMap::new();
        for first in (0..count).step_by(PAGE_ENTRIES as usize) {
            let here = PAGE_ENTRIES.min(count - first);
            let r = if first == 0 || here < PAGE_ENTRIES {
                let entries = (0..here as u8).map(|slot| (slot, entry)).collect();
                m.write(Kind::Segments, 0, first, Body::Segments(entries))
            } else {
                // Page 0 with another first number; much faster.
                let mut raw = m.pages[0].1.clone();
                let end = raw.len() - 4;
                raw[16..24].copy_from_slice(&first.to_le_bytes());
                let sum = checksum32(&raw[..end]);
                raw[end..].copy_from_slice(&sum.to_le_bytes());
                let name = name(1, m.pages.len() as u32);
                m.pages.push((name, raw));
                let zero: Option<PageRef> = changed[&0];
                PageRef {
                    name,
                    sum,
                    ..zero.unwrap()
                }
            };
            changed.insert(first, Some(r));
        }
        m.root.segments = m.grow(Kind::Segments, changed).unwrap();
        let (root, pages) = (m.root, m.pages);
        let m = Merged { root, pages };
        s.put(&m);
        m.root
    }

    // --- against a model

    #[derive(Clone, PartialEq, Debug)]
    struct Seg {
        live: Vec<bool>,
        held: u16,
        at: Location,
    }

    impl Seg {
        fn is_dead(&self) -> bool {
            !self.live.contains(&true)
        }

        fn bits(&self) -> Live {
            let mut l = Live::none();
            for (i, _) in self.live.iter().enumerate().filter(|l| *l.1) {
                l.set(i as u16, i as u16 + 1);
            }
            l
        }
    }

    /// The table, and the same state kept in the simplest way.
    struct World {
        r: Rng,
        t: TableRoot,
        s: Store,
        n: u16,
        segs: BTreeMap<u64, Seg>,
        /// number -> (name, length)
        packs: BTreeMap<u64, (ObjectName, u64)>,
        next: u64,
        gen: u64,
        page: u32,
        names: u32,
        /// Objects that were replaced and not yet returned as retired.
        replaced: Vec<Object>,
        /// Table pages that are committed and not deleted.
        pages: BTreeSet<ObjectName>,
    }

    impl World {
        fn new(seed: u64) -> Self {
            let mut r = Rng(seed);
            let n = [4, 64, 512][r.below(3) as usize];
            let first_own = [0, 0, 100, 1 << 30][r.below(4) as usize];
            Self {
                r,
                t: TableRoot::new(n, first_own),
                s: Store::default(),
                n,
                segs: BTreeMap::new(),
                packs: BTreeMap::new(),
                next: first_own,
                gen: 1,
                page: 0,
                names: 0,
                replaced: Vec::new(),
                pages: BTreeSet::new(),
            }
        }

        /// Places for segments of these sizes: new ones are in a pack or
        /// not, moved ones always.
        fn places(&mut self, held: &[u16], fresh: bool) -> Vec<Location> {
            if fresh && self.r.below(2) == 0 {
                return held.iter().map(|_| Location::Own { epoch: 3 }).collect();
            }
            self.names += 1;
            let mut name = name(self.gen, self.names);
            if !fresh {
                name.n += ObjectName::COMPACTION;
            }
            let bytes: u64 = held.iter().map(|&h| h as u64 * 4096).sum();
            let len = bytes + index_bytes(held.len());
            let no = self.t.next_pack();
            self.t.record(Change::Pack { no, name, len }).unwrap();
            self.packs.insert(no, (name, len));
            let mut offset = 0;
            let mut place = |&h: &u16| {
                let len = h as u32 * 4096;
                offset += len as u64;
                let offset = offset - len as u64;
                Location::Pack {
                    no,
                    name,
                    offset,
                    len,
                }
            };
            held.iter().map(&mut place).collect()
        }

        fn add(&mut self) {
            let mut numbers = Vec::new();
            for _ in 0..1 + self.r.below(6) {
                if self.t.first_own() > 0 && self.r.below(4) == 0 {
                    // A branch copies an inherited segment.
                    let no = self.t.first_own() - 1 - self.r.below(90);
                    let known = self.segs.contains_key(&no) || self.t.changes.touches(no, self.n);
                    if !known && !numbers.contains(&no) {
                        numbers.push(no);
                    }
                    continue;
                }
                if self.r.below(20) == 0 {
                    let far = 6 * self.r.below(6);
                    self.next += self.r.below(1 << far);
                }
                numbers.push(self.next);
                self.next += 1;
            }
            let held: Vec<u16> = (numbers.iter())
                .map(|_| match self.r.below(3) {
                    0 => 1 + self.r.below(self.n as u64) as u16,
                    _ => self.n,
                })
                .collect();
            let places = self.places(&held, true);
            for ((no, held), at) in numbers.into_iter().zip(held).zip(places) {
                let mut live: Vec<bool> = (0..self.n).map(|i| i < held).collect();
                if self.r.below(4) == 0 {
                    live.iter_mut().for_each(|l| *l &= self.r.below(3) > 0);
                }
                let seg = Seg { live, held, at };
                let entry = Entry {
                    held,
                    live: seg.bits(),
                    at,
                    dead: None,
                };
                self.t.record(add(no, entry)).unwrap();
                self.segs.insert(no, seg);
            }
        }

        /// A segment at or after a random one.
        fn some_segment(&mut self) -> Option<u64> {
            let near = match self.segs.keys().next_back() {
                Some(&last) => last.saturating_sub(self.r.below(200)),
                None => return None,
            };
            let from = if self.r.below(2) == 0 {
                near
            } else {
                self.r.below(self.next + 1)
            };
            self.segs.range(from..).next().map(|s| *s.0)
        }

        fn free(&mut self) {
            let Some(no) = self.some_segment() else {
                return;
            };
            let n = self.n as u64;
            let from = no * n + self.r.below(n);
            let is_live = |b: u64| {
                let seg = self.segs.get(&(b / n));
                seg.is_some_and(|s| s.live[(b % n) as usize])
            };
            let max = 1 + [0, 3, n, 5 * n][self.r.next() as usize % 4];
            let len = (from..from + max).take_while(|&b| is_live(b)).count() as u64;
            if len == 0 {
                return self.free_twice(from);
            }
            self.t.record(free_range(from, len)).unwrap();
            for b in from..from + len {
                self.segs.get_mut(&(b / n)).unwrap().live[(b % n) as usize] = false;
            }
        }

        /// A block of a segment of ours that is not live: an error now, or
        /// when it is merged.
        fn free_twice(&mut self, block: u64) {
            let mut t = self.t.clone();
            if let Err(e) = t.record(free_range(block, 1)) {
                assert_eq!(block_of(e), block);
                assert_eq!(t, self.t);
            } else {
                let e = t.merge_to(&self.s, stamp(self.gen, 0), 0, ALL).unwrap_err();
                assert_eq!(block_of(e), block);
            }
        }

        fn compact(&mut self) {
            let mut chosen = BTreeSet::new();
            for _ in 0..1 + self.r.below(5) {
                chosen.extend(self.some_segment());
            }
            chosen.retain(|&no| !self.t.changes.touches(no, self.n));
            if chosen.is_empty() {
                return;
            }
            let held: Vec<u16> = (chosen.iter())
                .map(|no| self.segs[no].bits().count().max(1))
                .collect();
            let places = self.places(&held, false);
            for ((segno, held), at) in chosen.into_iter().zip(held).zip(places) {
                self.t.record(Change::Move { segno, at, held }).unwrap();
                let seg = self.segs.get_mut(&segno).unwrap();
                match seg.at {
                    Location::Own { epoch } => self.replaced.push(Object::Segment { segno, epoch }),
                    Location::Pack { .. } => {}
                }
                (seg.at, seg.held) = (at, held);
            }
        }

        fn delete(&mut self) {
            let from = self.r.below(2) * self.r.below(self.next + 1);
            let limit = 1 + self.r.below(50) as usize;
            let before = self.gen + 1;
            for (first, e) in self.t.next_dead(&self.s, from, before, limit).unwrap() {
                assert!(first >= from && e.dead.is_some());
                let seg = self.segs.remove(&first).expect("dead but not known");
                assert!(seg.is_dead(), "segment {first} has live blocks");
                self.t.record(Change::Drop { first, count: 1 }).unwrap();
            }
            for (first, p) in self.t.next_dead_packs(&self.s, 0, before, limit).unwrap() {
                let (name, _) = self.packs.remove(&first).expect("dead but not known");
                assert_eq!(p.name, name);
                let user = self.segs.iter().find(|(_, s)| {
                    !s.is_dead() && matches!(s.at, Location::Pack { no, .. } if no == first)
                });
                assert_eq!(user, None, "pack {first} is in use");
                self.t
                    .record(Change::DropPacks { first, count: 1 })
                    .unwrap();
            }
            // Retired objects are really gone, so a page that is still in
            // use would be missed by a later step.
            let list = self.t.next_retired(&self.s, before, limit * 20).unwrap();
            for r in &list {
                self.remove(&r.what);
            }
            self.t.drop_retired(list.len() as u64).unwrap();
        }

        fn remove(&mut self, what: &Object) {
            if let Object::Page(name) = what {
                assert!(self.pages.remove(name), "{name:?} is retired twice");
                self.s.pages.borrow_mut().remove(name);
                return;
            }
            let i = self.replaced.iter().position(|o| o == what);
            self.replaced
                .swap_remove(i.expect("retired but not replaced"));
        }

        fn merge(&mut self, keep: u64, budget: usize) {
            self.gen += 1;
            let m = self
                .t
                .merge_to(&self.s, stamp(self.gen, self.page), keep, budget);
            let m = m.unwrap();
            assert!(m.root.load() <= self.t.load());
            if budget == ALL {
                assert!(m.root.load() <= keep);
            }
            self.page += m.pages.len() as u32;
            self.s.put(&m);
            if self.r.below(8) == 0 {
                // The commit failed. Its pages are left behind, and the next
                // try is for the same generation.
                self.gen -= 1;
                return;
            }
            self.pages.extend(m.pages.iter().map(|p| p.0));
            self.t = m.root;
        }

        fn step(&mut self) {
            match self.r.below(100) {
                0..=19 => self.add(),
                20..=69 => self.free(),
                70..=77 => self.compact(),
                78..=85 => self.delete(),
                86..=95 => {
                    let keep = self.r.below(60);
                    let budget = [0, 300, 5000, ALL][self.r.below(4) as usize];
                    self.merge(keep, budget)
                }
                _ => {
                    let raw = self.t.encode();
                    assert_eq!(TableRoot::decode(&raw).unwrap(), self.t);
                    self.survey();
                }
            }
            for no in [self.some_segment(), Some(self.r.below(self.next + 1))] {
                no.into_iter().for_each(|no| self.compare(no));
            }
        }

        fn compare(&self, no: u64) {
            let e = self.t.get(&self.s, no).unwrap();
            let got = e.map(|e| (e.live, e.held, e.at));
            let want = self.segs.get(&no).map(|s| (s.bits(), s.held, s.at));
            assert_eq!(got, want, "segment {no}");
            let at = self.t.locate(&self.s, no).unwrap();
            assert_eq!(at, want.map(|w| w.2), "segment {no}");
            let both = self.t.locate_live(&self.s, no).unwrap();
            assert_eq!(both, want.map(|w| (w.2, w.0)), "segment {no}");
        }

        /// The walks over everything, also with changes that wait.
        fn survey(&self) {
            let (mut pages, mut places, mut packs) = (BTreeSet::new(), BTreeMap::new(), 0);
            let mut replaced = Vec::new();
            let mut visit = |named| {
                match named {
                    Named::Page(r) => assert!(pages.insert(r.name)),
                    Named::Retired(Object::Page(name)) => assert!(pages.insert(name)),
                    Named::Retired(what) => replaced.push(what),
                    Named::Live { segno, at } | Named::Dead { segno, at } => {
                        assert_eq!(places.insert(segno, at), None);
                        if matches!(named, Named::Dead { .. }) {
                            assert!(self.segs[&segno].is_dead());
                        }
                    }
                    Named::Replaced { segno, at } => match at {
                        Location::Own { epoch } => replaced.push(Object::Segment { segno, epoch }),
                        Location::Pack { .. } => {}
                    },
                    Named::Pack { no, entry } => {
                        assert_eq!(self.packs[&no], (entry.name, entry.len));
                        packs += 1;
                    }
                }
                true
            };
            self.t.objects(&self.s, &mut visit).unwrap();
            assert_eq!(pages, self.pages);
            assert!(places.iter().eq(self
                .segs
                .iter()
                .map(|(no, s)| (no, &s.at))
                .collect::<BTreeMap<_, _>>()));
            assert_eq!(packs, self.packs.len());
            let sorted = |list: &[Object]| {
                let mut names: Vec<String> = list.iter().map(|o| format!("{o:?}")).collect();
                names.sort();
                names
            };
            assert_eq!(sorted(&replaced), sorted(&self.replaced));

            let mut live = BTreeMap::new();
            let mut visit = |no, e: &Entry| assert_eq!(live.insert(no, e.live), None);
            self.t.live_maps(&self.s, &mut visit).unwrap();
            for (no, s) in &self.segs {
                assert_eq!(live.remove(no).unwrap_or(Live::none()), s.bits(), "{no}");
            }
            assert!(live.is_empty());
        }

        /// Merge everything and compare all of it.
        fn finish(&mut self) {
            self.survey();
            while self.t.load() > 0 {
                self.merge(0, ALL);
            }
            let segs = std::mem::take(&mut self.segs);
            let (mut live, mut dead) = (0, 0);
            let mut packs: BTreeMap<u64, (u32, u64)> = BTreeMap::new();
            let mut found = Vec::new();
            self.t
                .walk(&self.s, Kind::Segments, 0, &|_| true, &mut |p| {
                    let Body::Segments(e) = &p.body else { panic!() };
                    found.extend(e.iter().map(|(&slot, e)| (p.first + slot as u64, *e)));
                    true
                })
                .unwrap();
            assert!(found.iter().map(|f| f.0).eq(segs.keys().copied()));
            for (no, e) in &found {
                let s = &segs[no];
                assert_eq!((e.live, e.held, e.at), (s.bits(), s.held, s.at));
                assert_eq!(e.dead.is_some(), s.is_dead(), "segment {no}");
                live += e.live.count() as u64;
                dead += s.is_dead() as u64;
                if let Some((no, len)) = e.holds() {
                    let p = packs.entry(no).or_default();
                    *p = (p.0 + 1, p.1 + len as u64);
                }
            }
            let sums = self.t.segment_sums();
            assert_eq!((sums.live, sums.dead), (live, dead));
            assert_eq!(sums.entries + dead, segs.len() as u64);
            assert_eq!(self.t.live_blocks(), live);

            let sparsest = |all: &mut dyn Iterator<Item = (u64, u64)>| {
                let parts = all.filter(|(part, whole)| part < whole);
                parts
                    .map(|(part, whole)| (part * 1000).div_ceil(whole) as u16)
                    .min()
            };
            let living = || found.iter().map(|f| &f.1).filter(|e| !e.live.is_none());
            let parts = &mut living().map(|e| (e.live.count() as u64, e.held as u64));
            assert_eq!(sums.sparsest, sparsest(parts));
            let is_small = |e: &Entry| matches!(e.at, Location::Own { .. }) && e.held <= self.n / 2;
            let small: Vec<u64> = (found.iter())
                .filter(|(_, e)| !e.live.is_none() && is_small(e))
                .map(|f| f.0)
                .collect();
            assert_eq!(sums.small, small.len() as u64);

            let sums = self.t.pack_sums();
            // With their part of the index.
            let needed = |p: &(u32, u64)| p.1 + index_bytes(p.0 as usize);
            let parts = &mut packs.iter().map(|(no, p)| (needed(p), self.packs[no].1));
            assert_eq!(sums.sparsest, sparsest(parts));
            let small_packs: Vec<u64> = (packs.iter())
                .filter(|(no, p)| match self.packs[no].0.of_compaction() {
                    true => p.1 < SMALL_PACK,
                    false => p.1 / 4096 <= self.n as u64 / 2,
                })
                .map(|p| *p.0)
                .collect();
            assert_eq!(sums.small, small_packs.len() as u64);
            assert_eq!(self.t.small(), (small.len() + small_packs.len()) as u64);

            let mut entries = 0;
            self.t
                .walk(&self.s, Kind::Packs, 0, &|_| true, &mut |p| {
                    let Body::Packs(e) = &p.body else { panic!() };
                    entries += e.len();
                    for (&slot, e) in e {
                        let no = p.first + slot as u64;
                        let want = packs.get(&no).copied().unwrap_or_default();
                        assert_eq!(e.dead.is_some(), e.segments == 0);
                        assert_eq!((e.segments, e.live_bytes), want, "pack {no}");
                        assert_eq!((e.name, e.len), self.packs[&no]);
                    }
                    true
                })
                .unwrap();
            assert_eq!(entries, self.packs.len());

            // The searches find what a look at every entry finds.
            let all = usize::MAX;
            fn numbers<T>(f: Found<T>) -> Vec<u64> {
                f.found.iter().map(|f| f.0).collect()
            }
            let any = Within::entries(all);
            for at_most in [0, 3, 250, 500, 1000] {
                let want: Vec<u64> = (found.iter())
                    .filter(|(_, e)| e.sparse().is_some_and(|s| s <= at_most))
                    .map(|f| f.0)
                    .collect();
                // In one go, and in steps.
                let got = self.t.next_sparse(&self.s, 0, at_most, any).unwrap();
                assert_eq!(got.next, None);
                assert_eq!(numbers(got), want, "sparse up to {at_most}");
                let within = Within {
                    entries: 1 + self.r.below(70) as usize,
                    pages: 1 + self.r.below(3) as usize,
                };
                let (mut from, mut got) = (Some(0), Vec::new());
                while let Some(at) = from {
                    let some = self.t.next_sparse(&self.s, at, at_most, within).unwrap();
                    assert!(some.found.len() <= within.entries && some.pages <= within.pages);
                    from = some.next;
                    got.extend(numbers(some));
                }
                assert_eq!(got, want, "sparse up to {at_most}, in steps");

                let share = |no: &u64, bytes: u64| {
                    let len = self.packs[no].1;
                    bytes < len && (bytes * 1000).div_ceil(len) <= at_most as u64
                };
                let want = packs
                    .iter()
                    .filter(|(no, p)| share(no, needed(p)))
                    .map(|p| *p.0);
                let want: Vec<u64> = want.collect();
                let got = self.t.next_sparse_packs(&self.s, 0, at_most, any).unwrap();
                assert_eq!(numbers(got), want, "packs up to {at_most}");
            }
            assert_eq!(numbers(self.t.next_small(&self.s, 0, any).unwrap()), small);
            let got = self.t.next_small_packs(&self.s, 0, any).unwrap();
            assert_eq!(numbers(got), small_packs);
            for before in [self.gen / 2, self.gen + 1] {
                let want: Vec<u64> = (found.iter())
                    .filter(|(_, e)| e.dead.is_some_and(|d| d.gen < before))
                    .map(|f| f.0)
                    .collect();
                let got = self.t.next_dead(&self.s, 0, before, all).unwrap();
                assert!(got.iter().map(|f| f.0).eq(want), "dead before {before}");
            }

            // Every page ever committed is in use or in the retired list.
            let mut used = BTreeSet::new();
            for kind in [Kind::Segments, Kind::Packs, Kind::Retired] {
                reachable(&self.t, &self.s, kind, &mut used);
            }
            let list = self.t.next_retired(&self.s, self.gen + 1, all).unwrap();
            assert_eq!(list.len() as u64, self.t.retired_len());
            for r in list {
                if let Object::Page(name) = r.what {
                    // Deleted pages of the list itself go on being used
                    // until the next merge takes them away.
                    assert!(!used.contains(&name), "{name:?} is in use and retired");
                }
                self.remove(&r.what);
            }
            assert_eq!(self.pages, used);
            assert_eq!(self.replaced, []);
        }
    }

    fn reachable(t: &TableRoot, s: &Store, kind: Kind, used: &mut BTreeSet<ObjectName>) {
        let tree = t.tree(kind);
        let mut todo: Vec<PageRef> = tree.root.into_iter().collect();
        while let Some(r) = todo.pop() {
            assert!(used.insert(r.name));
            todo.extend(s.page(&r).unwrap().index().values());
        }
    }

    #[test]
    fn random_changes_agree_with_a_model() {
        let seeds: u64 = std::env::var("SEGTABLE_SEEDS").map_or(200, |s| s.parse().unwrap());
        let next = AtomicU64::new(0);
        std::thread::scope(|scope| {
            for _ in 0..std::thread::available_parallelism().map_or(4, |n| n.get()) {
                scope.spawn(|| loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= seeds {
                        break;
                    }
                    let run = || {
                        let mut w = World::new(seed);
                        (0..2000).for_each(|_| w.step());
                        w.finish();
                    };
                    let run = std::panic::AssertUnwindSafe(run);
                    if std::panic::catch_unwind(run).is_err() {
                        panic!("seed {seed} failed, see above");
                    }
                });
            }
        });
    }

    // --- one rule at a time

    #[test]
    fn a_block_is_freed_only_once() {
        let s = Store::default();
        let mut t = TableRoot::new(512, 0);
        for no in 0..3 {
            t.record(add(no, own(512))).unwrap();
        }
        // Inside an added segment.
        t.record(free_range(100, 5)).unwrap();
        assert_eq!(block_of(refused(&t, free_range(90, 11))), 100);
        let mut short = t.clone();
        short.record(add(3, own(9))).unwrap();
        assert_eq!(block_of(refused(&short, free_range(1500, 50))), 1545);
        t = drain(&t, &s, 2);

        // In the list, without reading a page.
        t.record(free_range(1000, 40)).unwrap();
        s.take_reads();
        assert_eq!(block_of(refused(&t, free_range(1039, 1))), 1039);
        assert_eq!(block_of(refused(&t, free_range(900, 1000))), 1000);
        t.record(free_range(1040, 1)).unwrap();
        t.record(free_range(999, 1)).unwrap();
        assert_eq!(t.weight(), 1, "neighbours are one range");
        assert_eq!(s.take_reads(), 0);
        t = drain(&t, &s, 3);

        // Against the pages: freed before, never written, in a dead
        // segment, in a dropped one.
        t.record(free_range(1041, 1536 - 1041)).unwrap();
        t.record(free_range(1024, 0)).unwrap();
        for (gen, block) in [(4, 100), (5, 1000), (6, 1536), (7, 1 << 40)] {
            let mut t = t.clone();
            t.record(free_range(block, 1)).unwrap();
            let before = t.clone();
            let e = t.merge_to(&s, stamp(gen, 0), 0, ALL).unwrap_err();
            assert_eq!(block_of(e), block);
            assert_eq!(t, before);
        }
        t = drain(&t, &s, 8);
        assert_eq!(t.next_dead(&s, 0, 9, 9).unwrap().len(), 1);
        let mut again = t.clone();
        again.record(free_range(1030, 1)).unwrap();
        let e = again.merge_to(&s, stamp(9, 0), 0, ALL).unwrap_err();
        assert_eq!(block_of(e), 1030);
        t.record(Change::Drop { first: 2, count: 1 }).unwrap();
        assert_eq!(block_of(refused(&t, free_range(1030, 1))), 1030);
        t = drain(&t, &s, 9);
        t.record(free_range(1030, 1)).unwrap();
        let e = t.merge_to(&s, stamp(10, 0), 0, ALL).unwrap_err();
        assert_eq!(block_of(e), 1030);
    }

    /// The place of a segment is known even if its freed blocks are wrong;
    /// everything that counts blocks fails.
    #[test]
    fn a_contradiction_does_not_hide_a_segment() {
        let s = Store::default();
        let mut t = TableRoot::new(512, 0);
        t.record(add(0, own(9))).unwrap();
        t.record(add(2, own(9))).unwrap();
        t.record(free_range(3, 1)).unwrap();
        let t = drain(&t, &s, 1);
        for block in [3, 9, 512] {
            let mut t = t.clone();
            t.record(free_range(block, 1)).unwrap();
            let at = Some(Location::Own { epoch: 3 });
            assert_eq!(t.locate(&s, 0).unwrap(), at);
            t.live_maps(&s, &mut |_, _| ()).unwrap_err();
            let e = t.merge_to(&s, stamp(2, 0), 0, ALL).unwrap_err();
            assert_eq!(block_of(e), block);
        }
    }

    #[test]
    fn the_retired_list_takes_objects_of_the_caller() {
        let s = Store::default();
        let mut t = TableRoot::new(512, 0);
        let what = |n| Object::Pack(name(1, ObjectName::COMPACTION + n));
        (0..300).for_each(|n| t.retire(what(n), 5, 50).unwrap());
        assert!(matches!(
            t.retire(what(300), 4, 60),
            Err(TableError::Conflict(_))
        ));
        assert_eq!((t.retired_from(), t.retired_len(), t.load()), (0, 300, 0));
        // Also a merge without changes moves full pages out of the root.
        let mut t = drain(&t, &s, 5);
        assert_eq!((t.tail.len(), t.retired_len()), (44, 300));
        assert_eq!(t.next_retired(&s, 5, ALL).unwrap(), []);
        let list = t.next_retired(&s, 6, ALL).unwrap();
        assert!(list.iter().map(|r| r.what).eq((0..300).map(what)));
        t.drop_retired(299).unwrap();
        assert_eq!((t.retired_from(), t.retired_len()), (299, 1));
        assert_eq!(t.next_retired(&s, 6, ALL).unwrap(), list[299..]);
    }

    #[test]
    fn errors_of_the_store_stay_what_they_are() {
        let e: io::Error = TableError::Io(io::ErrorKind::TimedOut.into()).into();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
        assert!(e.get_ref().is_none());
        let e: io::Error = TableError::FreeOfFree { block: 7 }.into();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData);
        assert!(e.to_string().contains("block 7"));
    }

    #[test]
    fn contradicting_changes_are_refused() {
        let s = Store::default();
        let mut t = TableRoot::new(512, 0);
        t.record(add(5, own(512))).unwrap();
        let copy = Location::Own { epoch: 9 };
        let moved = |segno| Change::Move {
            segno,
            at: copy,
            held: 512,
        };
        let drop = |first| Change::Drop { first, count: 1 };
        refused(&t, add(5, own(1)));
        refused(&t, moved(5));
        refused(&t, drop(5));
        refused(&t, add(1 << 60, own(1)));
        refused(
            &t,
            Change::Drop {
                first: 1,
                count: u64::MAX,
            },
        );
        refused(&t, free_range(u64::MAX, 2));
        refused(&t, free_range(1 << 62, 1));
        refused(&t, moved(u64::MAX));
        refused(
            &t,
            Change::Move {
                segno: 1,
                at: copy,
                held: 0,
            },
        );
        // Live blocks that the object does not hold.
        let mut e = own(10);
        e.live.set(10, 11);
        refused(&t, add(6, e));
        let dead = Some(Dead { gen: 1, secs: 1 });
        refused(
            &t,
            add(
                6,
                Entry {
                    live: Live::none(),
                    dead,
                    ..own(10)
                },
            ),
        );

        // Found by the merge only.
        t = drain(&t, &s, 2);
        let fails = |c: Change| {
            let mut t = t.clone();
            t.record(c).unwrap();
            let e = t.merge_to(&s, stamp(3, 0), 0, ALL).unwrap_err();
            assert!(matches!(e, TableError::Conflict(_)), "{e}");
        };
        fails(add(5, own(1)));
        fails(moved(6));
        fails(drop(5));
        fails(drop(6));
        fails(Change::Move {
            segno: 5,
            at: copy,
            held: 511,
        });
        // The object in use would be retired.
        fails(Change::Move {
            segno: 5,
            at: own(1).at,
            held: 512,
        });

        t.record(moved(5)).unwrap();
        refused(&t, moved(5));
        refused(&t, drop(5));
        t.record(free_range(5 * 512, 1)).unwrap();
        let past = t.merge_to(&s, stamp(3, 0), 0, ALL).unwrap();
        let e = past.root.merge_to(&s, stamp(2, 9), 0, ALL).unwrap_err();
        assert!(matches!(e, TableError::Conflict(_)), "{e}");
    }

    /// A pack with segments of 1, 2, ... blocks.
    fn pack(t: &mut TableRoot, count: u64) -> (u64, Vec<Entry>) {
        let no = t.next_pack();
        let name = name(77, no as u32);
        let len = count * (count + 1) / 2 * 4096;
        t.record(Change::Pack { no, name, len }).unwrap();
        let mut offset = 0;
        let entries = (1..=count as u16)
            .map(|held| {
                let len = held as u32 * 4096;
                let at = Location::Pack {
                    no,
                    name,
                    offset,
                    len,
                };
                offset += len as u64;
                Entry { at, ..own(held) }
            })
            .collect();
        (no, entries)
    }

    #[test]
    fn a_pack_dies_with_its_last_segment() {
        let s = Store::default();
        let mut t = TableRoot::new(512, 0);
        let (no, entries) = pack(&mut t, 3);
        for (e, segno) in entries.iter().zip([0, 1, 1000]) {
            t.record(add(segno, *e)).unwrap();
        }
        // It cannot take more than it has room for, or a segment that says
        // another name.
        refused(&t, add(7, entries[0]));
        let at = Location::Pack {
            no,
            name: name(1, 1),
            offset: 0,
            len: 0,
        };
        refused(&t, add(7, Entry { at, ..own(1) }));
        refused(
            &t,
            Change::Pack {
                no: 5,
                name: name(1, 1),
                len: 1,
            },
        );

        // Two segments die while the third is still in the list: the pack
        // has to stay. A budget of 1 byte merges one page.
        t.record(free_range(0, 1)).unwrap();
        t.record(free_range(512, 2)).unwrap();
        let mut gen = 2;
        while t.load() > 0 {
            let m = t.merge_to(&s, stamp(gen, 0), 0, 1).unwrap();
            s.put(&m);
            t = m.root;
            assert_eq!(t.next_dead_packs(&s, 0, 99, 9).unwrap(), [], "at {gen}");
            gen += 1;
        }
        assert!(gen > 4, "this was meant to take several merges");
        assert_eq!(t.next_dead(&s, 0, 99, 9).unwrap().len(), 2);
        assert_eq!((t.pack_sums().entries, t.pack_sums().live), (1, 3 * 4096));
        // Packs are written once.
        refused(&t, add(7, entries[0]));

        t.record(free_range(512_000, 3)).unwrap();
        assert_eq!(t.next_dead_packs(&s, 0, 99, 9).unwrap(), []);
        t = drain(&t, &s, 20);
        let dead = t.next_dead_packs(&s, 0, 21, 9).unwrap();
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0].1.dead.unwrap().gen, 20);
        assert_eq!(t.next_dead_packs(&s, 0, 20, 9).unwrap(), []);

        // Moving segments out ends a pack as well.
        let (no, entries) = pack(&mut t, 2);
        t.record(add(2000, entries[0])).unwrap();
        t.record(add(2001, entries[1])).unwrap();
        t = drain(&t, &s, 21);
        for (gen, segno) in [(22, 2000), (23, 2001)] {
            let at = Location::Own { epoch: 9 };
            t.record(Change::Move { segno, at, held: 2 }).unwrap();
            t = drain(&t, &s, gen);
        }
        let dead = t.next_dead_packs(&s, 1, 99, 9).unwrap();
        assert_eq!((dead[0].0, dead[0].1.dead.unwrap().gen), (no, 23));
        t.record(Change::DropPacks { first: 0, count: 2 }).unwrap();
        refused(&t, Change::DropPacks { first: 1, count: 1 });
        t = drain(&t, &s, 24);
        assert_eq!(t.packs, Tree::default());
    }

    /// The last segment of a pack dies while the pack waits in the list.
    #[test]
    fn a_dead_pack_takes_no_segments() {
        let s = Store::default();
        let mut t = TableRoot::new(512, 0);
        let (no, entries) = pack(&mut t, 2);
        t.record(add(0, entries[0])).unwrap();
        t.record(free_range(0, 1)).unwrap();
        // One page: the segment, not the pack.
        t = t.merge_to(&s, stamp(2, 0), 0, 1).unwrap().root;
        assert!(t.changes.packs[&no].dead.is_some());
        refused(&t, add(1, entries[1]));
    }

    /// Objects come out of the retired list once each and in order, however
    /// few are deleted at a time, and its own pages go away with them.
    #[test]
    fn the_retired_list_is_worked_off() {
        let s = Store::default();
        let mut t = build(&s, 64 * 64 * 2, own(512));
        let mut r = Rng(4);
        let (mut gen, mut last) = (2, 0);
        let mut seen = HashSet::new();
        let mut longest = 0;
        for round in 0..3000u64 {
            // Two pages far apart, so that five are replaced.
            for segno in [round % 4000, 4096 + round % 4000] {
                t.record(free_range(segno * 512 + round / 4000, 1)).unwrap();
            }
            t = drain(&t, &s, gen);
            gen += 1;
            // Deleted slower than it grows at first, faster later.
            let limit = r.below(if round < 1500 { 3 } else { 40 });
            let list = t.next_retired(&s, gen, limit as usize).unwrap();
            assert!(list.len() as u64 == limit.min(t.retired_len()));
            for r in &list {
                assert!(r.gen >= last && seen.insert(r.what), "{r:?}");
                last = r.gen;
                let Object::Page(name) = r.what else { panic!() };
                assert!(s.pages.borrow_mut().remove(&name).is_some());
            }
            t.drop_retired(list.len() as u64).unwrap();
            longest = longest.max(t.retired.root.map_or(0, |r| r.sums.entries));
        }
        assert!(longest > 20 * RETIRED_PER_PAGE, "only {longest}");
        let left = t.retired.root.map_or(0, |r| r.sums.entries);
        assert!(left <= RETIRED_SLACK * RETIRED_PER_PAGE, "{left} left");
        // What is stored is in use or waits in the list.
        let mut used = BTreeSet::new();
        for kind in [Kind::Segments, Kind::Packs, Kind::Retired] {
            reachable(&t, &s, kind, &mut used);
        }
        let stored = s.pages.borrow().len() as u64;
        assert_eq!(stored, used.len() as u64 + t.retired_len());
    }

    #[test]
    fn inherited_segments_stay_out_of_the_table() {
        let s = Store::default();
        let mut t = TableRoot::new(512, 1000);
        assert_eq!(t.encode().len(), TableRoot::new(512, 0).encode().len() + 2);
        assert_eq!(t.get(&s, 999).unwrap(), None);
        // Freeing what the parent owns changes nothing, however often.
        let empty = t.clone();
        t.record(free_range(0, 1000 * 512)).unwrap();
        t.record(free_range(5, 1)).unwrap();
        assert_eq!(t, empty);
        // Its own part is checked.
        t.record(free_range(1000 * 512 - 1, 2)).unwrap();
        assert_eq!(t.weight(), 1);
        let e = t.merge_to(&s, stamp(2, 0), 0, ALL).unwrap_err();
        assert_eq!(block_of(e), 1000 * 512);

        // The branch copies segment 7: its entry wins from then on.
        let mut t = empty;
        t.record(add(7, own(512))).unwrap();
        assert_eq!(t.get(&s, 7).unwrap(), Some(own(512)));
        t = drain(&t, &s, 3);
        assert_eq!(t.get(&s, 7).unwrap(), Some(own(512)));
        assert_eq!(t.get(&s, 8).unwrap(), None);
        t.record(free_range(7 * 512, 1024)).unwrap();
        assert!(t.get(&s, 7).unwrap().unwrap().live.is_none());
        // A block of 8 is free in the branch; a copy must not revive it.
        assert_eq!(block_of(refused(&t, add(8, own(512)))), 8 * 512);
        let mut late = own(512);
        late.live = Live::none();
        t.record(add(8, late)).unwrap();
        t = drain(&t, &s, 4);
        assert_eq!(t.next_dead(&s, 0, 9, 9).unwrap().len(), 2);

        // A long range of inherited blocks is merged in bounded steps.
        t.record(free_range(9 * 512, 900 * 512)).unwrap();
        let before = t.load();
        let m = t.merge_to(&s, stamp(5, 0), 0, 5 * EMPTY_PAGE).unwrap();
        assert!(m.pages.is_empty() && m.root.load() > 0 && m.root.load() < before);
    }

    #[test]
    fn searches_read_only_pages_with_work() {
        let s = Store::default();
        let mut t = build(&s, 64 * 64 * 8, own(512));
        assert_eq!(t.segments.depth, 2);
        s.take_reads();
        assert_eq!(t.next_dead(&s, 0, 99, 99).unwrap(), []);
        let within = Within::entries(99);
        let sparse = |t: &TableRoot, at_most| t.next_sparse(&s, 0, at_most, within).unwrap().found;
        assert_eq!(sparse(&t, 1000), []);
        assert_eq!(t.next_small(&s, 0, within).unwrap().found, []);
        assert_eq!(s.take_reads(), 0, "the root says that there is nothing");

        t.record(free_range(5000 * 512, 3 * 512)).unwrap();
        t.record(free_range(20_000 * 512, 500)).unwrap();
        assert_eq!(t.next_dead(&s, 0, 99, 99).unwrap(), [], "not merged");
        t = drain(&t, &s, 2);
        s.take_reads();
        let dead = t.next_dead(&s, 0, 99, 99).unwrap();
        assert!(dead.iter().map(|d| d.0).eq([5000, 5001, 5002]));
        assert_eq!(s.take_reads(), 3, "one page of each level");
        assert_eq!(t.next_dead(&s, 0, 2, 99).unwrap(), []);
        assert_eq!(t.next_dead(&s, 5003, 99, 99).unwrap(), []);
        assert_eq!(t.next_dead(&s, 5001, 99, 1).unwrap()[0].0, 5001);
        s.take_reads();
        let found = sparse(&t, 24);
        assert_eq!((found.len(), found[0].0), (1, 20_000));
        assert_eq!(s.take_reads(), 3);
        // 12 of 512 are more than 23 thousandths.
        assert_eq!(sparse(&t, 23), []);
        assert_eq!(s.take_reads(), 0);

        // A change that waits hides a segment.
        t.record(Change::Drop {
            first: 5001,
            count: 1,
        })
        .unwrap();
        t.record(free_range(20_000 * 512 + 500, 1)).unwrap();
        let dead = t.next_dead(&s, 0, 99, 99).unwrap();
        assert!(dead.iter().map(|d| d.0).eq([5000, 5002]));
        assert_eq!(sparse(&t, 24), []);
    }

    /// A segment that is short and full of live blocks is nothing to compact.
    /// Before, it counted as one with few live blocks, and every search read
    /// its page again.
    #[test]
    fn a_short_segment_is_not_sparse() {
        let s = Store::default();
        let mut t = TableRoot::new(512, 0);
        for segno in 0..640 {
            t.record(add(segno, own(2))).unwrap();
        }
        t = drain(&t, &s, 2);
        s.take_reads();
        let found = t.next_sparse(&s, 0, 500, Within::entries(99)).unwrap();
        assert_eq!((found.found, found.next), (vec![], None));
        assert_eq!(s.take_reads(), 0);
        assert_eq!(t.small(), 640);
    }

    /// The index of a pack is no garbage: a limit of 100% would else have the
    /// same pack rewritten for ever.
    #[test]
    fn a_pack_in_full_use_is_not_sparse() {
        let s = Store::default();
        let mut t = TableRoot::new(512, 0);
        let (no, name, len) = (0, name(3, 0), 2 * 4096 + index_bytes(2));
        t.record(Change::Pack { no, name, len }).unwrap();
        for (segno, offset) in [(0, 0), (1, 4096)] {
            let at = Location::Pack {
                no,
                name,
                offset,
                len: 4096,
            };
            t.record(add(segno, Entry { at, ..own(1) })).unwrap();
        }
        let sparse = |t: &TableRoot| {
            let found = t.next_sparse_packs(&s, 0, 1000, Within::entries(9));
            found.unwrap().found.len()
        };
        t = drain(&t, &s, 2);
        assert_eq!(sparse(&t), 0);
        t.record(free_range(0, 1)).unwrap();
        t = drain(&t, &s, 3);
        assert_eq!(sparse(&t), 1);
    }

    /// A search stops after as many pages as it may read, and says where the
    /// next one goes on.
    #[test]
    fn a_search_reads_a_bounded_number_of_pages() {
        let s = Store::default();
        let mut t = build(&s, 64 * 64, own(512));
        for page in 0..50 {
            t.record(free_range(page * 64 * 512, 400)).unwrap();
        }
        t = drain(&t, &s, 2);
        // All but the first have a change that waits.
        for page in 1..50 {
            t.record(free_range(page * 64 * 512 + 400, 1)).unwrap();
        }
        let (entries, pages) = (99, 7);
        let (mut from, mut seen, mut steps) = (Some(0), 0, 0);
        while let Some(at) = from {
            s.take_reads();
            let f = t
                .next_sparse(&s, at, 500, Within { entries, pages })
                .unwrap();
            assert!(s.take_reads() <= 1 + 7 && f.pages <= 7);
            (from, seen, steps) = (f.next, seen + f.found.len(), steps + 1);
        }
        assert_eq!((seen, steps), (1, 8));
    }

    /// Small commits leave short segments and small packs. Both must be
    /// found, or they are never put together.
    #[test]
    fn small_objects_are_found() {
        let s = Store::default();
        let mut t = TableRoot::new(512, 0);
        t.record(add(0, own(3))).unwrap();
        t.record(add(1, own(512))).unwrap();
        let (_, entries) = pack(&mut t, 2);
        t.record(add(2, entries[0])).unwrap();
        t.record(add(3, entries[1])).unwrap();
        t = drain(&t, &s, 2);
        let small = |t: &TableRoot| {
            let within = Within::entries(9);
            let segments = t.next_small(&s, 0, within).unwrap().found;
            let packs = t.next_small_packs(&s, 0, within).unwrap().found;
            assert_eq!(t.small(), (segments.len() + packs.len()) as u64);
            (
                segments.iter().map(|f| f.0).collect::<Vec<_>>(),
                packs.len(),
            )
        };
        assert_eq!(small(&t), (vec![0], 1), "a packed one is not alone");
        // Half a segment is small, one block more is not.
        t.record(add(4, own(256))).unwrap();
        t.record(add(5, own(257))).unwrap();
        t = drain(&t, &s, 3);
        assert_eq!(small(&t), (vec![0, 4], 1));
        // Dead ones do not count.
        t.record(free_range(0, 3)).unwrap();
        t.record(free_range(2 * 512, 1)).unwrap();
        t.record(free_range(3 * 512, 2)).unwrap();
        t = drain(&t, &s, 4);
        assert_eq!(small(&t), (vec![4], 0));
    }

    #[test]
    fn versions_are_compared_by_name() {
        let s = Store::default();
        let old = build(&s, 8192 * 64, own(512));
        assert_eq!(old.segments.depth, 3);
        let mut new = old.clone();
        new.record(free_range(12_345 * 512, 1)).unwrap();
        new = drain(&new, &s, 2);
        let differing = |a: &TableRoot, b: &TableRoot| {
            let mut seen = Vec::new();
            s.take_reads();
            a.differing_pages(b, &s, &mut |kind, level, _| seen.push((kind, level)))
                .unwrap();
            (seen, s.take_reads())
        };
        let path = [3, 2, 1, 0].map(|level| (Kind::Segments, level));
        assert_eq!(differing(&new, &old), (path.to_vec(), 6));
        assert_eq!(differing(&new, &new), (vec![], 0));
        // Against an empty table: everything.
        let empty = TableRoot::new(512, 0);
        assert_eq!(differing(&new, &empty).0.len(), 8192 + 128 + 2 + 1);

        // Trees of different height, both ways.
        let small = build_at(&s, 5, 100);
        let mut big = small.clone();
        big.record(add(1 << 20, own(512))).unwrap();
        big = drain(&big, &s, 6);
        assert_eq!((small.segments.depth, big.segments.depth), (1, 3));
        // The two pages above the old root, and the path to the new one.
        assert_eq!(differing(&big, &small).0.len(), 2 + 3);
        assert_eq!(differing(&small, &big).0.len(), 0);
        let mut lower = small.clone();
        lower.record(free_range(0, 1)).unwrap();
        lower = drain(&lower, &s, 7);
        assert_eq!(differing(&lower, &big).0.len(), 2);
        assert_eq!(differing(&big, &lower).0.len(), 2 + 3 + 2);
    }

    /// Segments `0..count` through the list, at generation `gen`.
    fn build_at(s: &Store, gen: u64, count: u64) -> TableRoot {
        let mut t = TableRoot::new(512, 0);
        for no in 0..count {
            t.record(add(no, own(512))).unwrap();
        }
        drain(&t, s, gen)
    }

    // --- bytes

    /// Entries with every kind of live blocks, location and state.
    fn all_entries() -> Vec<Entry> {
        let mut r = Rng(5);
        let mut lives = Vec::new();
        for held in [1, 2, 63, 64, 65, 300, 511, 512u16] {
            let all = Live::first(held);
            lives.push((held, all));
            lives.push((held, Live::none()));
            for gone in [1, 2, 10, 40, 63, 64, 128, 500] {
                let mut l = all;
                for _ in 0..gone {
                    let b = r.below(held as u64) as u16;
                    l.clear(b, b + 1);
                }
                lives.push((held, l));
                let mut l = all;
                let from = r.below(held as u64) as u16;
                l.clear(from, held.min(from + gone));
                lives.push((held, l));
            }
        }
        // The last block only, as the compaction leaves it.
        let mut last = Live::none();
        last.set(511, 512);
        lives.push((1, last));
        let places = [
            Location::Own { epoch: u32::MAX },
            Location::Pack {
                no: 300,
                name: name(9, u32::MAX),
                offset: 1 << 33,
                len: 1 << 21,
            },
        ];
        let mut out = Vec::new();
        for (i, (held, live)) in lives.into_iter().enumerate() {
            let mut at = places[i / 3 % 2];
            if live.next(held, true) < 512 {
                at = places[1];
            }
            let gone = live.is_none() && i % 2 == 1;
            let dead = gone.then_some(Dead {
                gen: 1 << 50,
                secs: 0,
            });
            out.push(Entry {
                held,
                live,
                at,
                dead,
            });
        }
        out
    }

    fn page_of(kind: Kind, level: u8, first: u64, body: Body) -> (Vec<u8>, PageRef) {
        let page = Page {
            kind,
            level,
            first,
            seg_blocks: 512,
            body,
        };
        let raw = page.encode();
        let r = PageRef {
            name: name(1, 1),
            len: raw.len() as u32,
            sum: checksum32(&raw[..raw.len() - 4]),
            sums: page.sums(),
        };
        assert_eq!(Page::decode(&raw, &r).unwrap(), page);
        (raw, r)
    }

    fn slots<T>(items: impl IntoIterator<Item = T>) -> BTreeMap<u8, T> {
        // Not one after the other, so the map of slots is tested too.
        (0..64).filter(|s| s % 5 != 2).zip(items).collect()
    }

    /// One page of each sort.
    fn all_pages() -> Vec<(Vec<u8>, PageRef)> {
        let entries = all_entries();
        let mut pages: Vec<_> = (entries.chunks(20))
            .map(|c| page_of(Kind::Segments, 0, 640, Body::Segments(slots(c.to_vec()))))
            .collect();
        let dead = |i: u64| (i % 3 == 0).then_some(Dead { gen: i, secs: 1 });
        let packs = (0..9).map(|i| PackEntry {
            name: name(i, 1),
            len: 8 << 20,
            segments: if i % 3 == 0 { 0 } else { i as u32 },
            live_bytes: if i % 3 == 0 { 0 } else { i * 5000 },
            dead: dead(i),
        });
        pages.push(page_of(Kind::Packs, 0, 0, Body::Packs(slots(packs))));
        let refs: Vec<PageRef> = pages.iter().map(|p| p.1).collect();
        let first = 1 << 50;
        pages.push(page_of(Kind::Segments, 3, first, Body::Index(slots(refs))));
        let list = (0..RETIRED_PER_PAGE).map(|i| Retired {
            what: match i % 3 {
                0 => Object::Page(name(i, 2)),
                1 => Object::Segment { segno: i, epoch: 2 },
                _ => Object::Pack(name(i, ObjectName::COMPACTION + 2)),
            },
            gen: 1000 + i / 7,
            // A clock that also goes back.
            secs: 1_800_000_000 - i % 5,
        });
        pages.push(page_of(
            Kind::Retired,
            0,
            512,
            Body::Retired(list.collect()),
        ));
        pages
    }

    /// A root with every kind of change, and pages in the retired list.
    fn full_root(s: &Store) -> TableRoot {
        let mut t = TableRoot::new(512, 10);
        for no in 10..400 {
            t.record(add(no, own(512))).unwrap();
        }
        let (_, entries) = pack(&mut t, 2);
        t.record(add(400, entries[0])).unwrap();
        t.record(add(401, entries[1])).unwrap();
        t.record(free_range(200 * 512, 1024)).unwrap();
        t.record(free_range(400 * 512, 1)).unwrap();
        for gen in 2..150 {
            t.record(free_range(10 * 512 + gen, 1)).unwrap();
            t = drain(&t, s, gen);
        }
        assert!(t.retired.root.is_some() && !t.tail.is_empty());
        let list = t.next_retired(s, 150, 5).unwrap();
        t.drop_retired(list.len() as u64).unwrap();
        let (_, entries) = pack(&mut t, 2);
        t.record(add(402, entries[0])).unwrap();
        t.record(add(3, own(100))).unwrap();
        let at = entries[1].at;
        t.record(Change::Move {
            segno: 50,
            at,
            held: 512,
        })
        .unwrap();
        t.record(free_range(60 * 512, 1)).unwrap();
        t.record(free_range(60 * 512 + 2, 700)).unwrap();
        t.record(Change::Drop {
            first: 200,
            count: 2,
        })
        .unwrap();
        t
    }

    #[test]
    fn one_state_has_one_encoding() {
        for (raw, r) in all_pages() {
            assert_eq!(Page::decode(&raw, &r).unwrap().encode(), raw);
        }
        let mut forms = BTreeSet::new();
        for e in all_entries() {
            let (form, bytes) = put_live(&e.live, e.held);
            assert!(bytes.len() <= 64);
            forms.insert(form);
        }
        assert_eq!(forms.len(), 6, "all forms are in use");
        let t = full_root(&Store::default());
        assert_eq!(TableRoot::decode(&t.encode()).unwrap(), t);
    }

    #[test]
    fn damage_is_found() {
        for (raw, r) in all_pages() {
            for bit in 0..raw.len() * 8 {
                let mut bad = raw.clone();
                bad[bit / 8] ^= 1 << (bit % 8);
                assert!(Page::decode(&bad, &r).is_err(), "bit {bit}");
            }
            for len in 0..raw.len() {
                assert!(Page::decode(&raw[..len], &r).is_err(), "{len} bytes");
                assert!(Page::parse(&raw[..len]).is_err(), "{len} bytes");
            }
            // A page that is whole, but not the one that is meant.
            let mut other = r;
            other.sums.live += 1;
            assert!(Page::decode(&raw, &other).is_err());
        }
        let raw = full_root(&Store::default()).encode();
        for bit in 0..raw.len() * 8 {
            let mut bad = raw.clone();
            bad[bit / 8] ^= 1 << (bit % 8);
            assert!(TableRoot::decode(&bad).is_err(), "bit {bit}");
        }
        for len in 0..raw.len() {
            assert!(TableRoot::decode(&raw[..len]).is_err(), "{len} bytes");
        }
    }

    /// Damage with a matching checksum, as a faulty writer makes it: an
    /// error or another valid page, never a panic, and never a second way
    /// to write the same page.
    #[test]
    fn wrong_bytes_never_panic() {
        fn sealed(mut data: Vec<u8>) -> Vec<u8> {
            let sum = checksum32(&data);
            data.extend(sum.to_le_bytes());
            data
        }
        let mut r = Rng(11);
        let mut damaged = |raw: &[u8]| {
            let mut data = raw[..raw.len() - 4].to_vec();
            for _ in 0..1 + r.below(3) {
                let i = r.below(data.len() as u64) as usize;
                match r.below(4) {
                    0 => data[i] ^= 1 << r.below(8),
                    1 => data[i] = 0xff,
                    2 => data[i] = 0,
                    _ => data.truncate(i.max(1)),
                }
            }
            sealed(data)
        };
        let root = full_root(&Store::default()).encode();
        let pages = all_pages();
        for _ in 0..3000 {
            for (raw, _) in &pages {
                let bad = damaged(raw);
                if let Ok(p) = Page::parse(&bad) {
                    assert_eq!(p.encode(), bad);
                    p.sums();
                }
            }
            let bad = damaged(&root);
            if let Ok(t) = TableRoot::decode(&bad) {
                assert_eq!(t.encode(), bad);
            }
        }
    }

    #[test]
    fn newer_formats_are_named() {
        let (raw, _) = page_of(Kind::Segments, 0, 0, Body::Segments(slots([own(5)])));
        let entry = PAGE_HEADER + 8;
        for (at, value) in [
            (8, 1),          // an old version
            (8, 3),          // a newer one
            (10, 9),         // kind
            (entry, 0x40),   // reserved bits of the tag
            (entry, 0x80),   //
            (entry, 2 << 3), // free kinds of location
            (entry, 3 << 3), //
            (entry, 6),      // free forms of live blocks
            (entry, 7),      //
        ] {
            let mut raw = raw.clone();
            raw[at] = value;
            let e = Page::parse(&raw).unwrap_err();
            assert!(
                matches!(e, TableError::Newer(_)),
                "byte {at} is {value}: {e}"
            );
        }
        let raw = TableRoot::new(512, 0).encode();
        for (at, value) in [(0, 1), (0, 3), (2, 65), (4, 1)] {
            let mut raw = raw[..raw.len() - 4].to_vec();
            raw[at] = value;
            let sum = checksum32(&raw);
            raw.extend(sum.to_le_bytes());
            let e = TableRoot::decode(&raw).unwrap_err();
            assert!(matches!(e, TableError::Newer(_)), "byte {at}: {e}");
        }
        // The pack of a commit is never retired: it dies with its segments.
        let mut t = TableRoot::new(512, 0);
        t.retire(Object::Pack(name(1, 1)), 1, 1).unwrap();
        let e = TableRoot::decode(&t.encode()).unwrap_err();
        assert!(matches!(e, TableError::Corrupt(_)), "{e}");
    }

    // --- size

    /// Commits that free random blocks. Returns average and largest bytes
    /// of table pages and root, pages written and read per commit.
    struct Run {
        average: usize,
        largest: usize,
        puts: usize,
        gets: usize,
        micros: u128,
    }

    fn overwrite(t: &mut TableRoot, s: &Store, segments: u64, frees: u64, commits: u64) -> Run {
        let mut r = Rng(3);
        let mut gone = HashSet::new();
        let one = |t: &mut TableRoot, r: &mut Rng, gone: &mut HashSet<u64>, gen: u64| {
            for _ in 0..frees {
                // Even blocks, which `worn` keeps.
                let block = r.below(segments * 256) * 2;
                if gone.insert(block) {
                    t.record(free_range(block, 1)).unwrap();
                }
            }
            // What the commit wrote.
            let no = segments + gen;
            t.record(add(no, own(1 + (frees as u16).min(511)))).unwrap();
            s.take_reads();
            let start = std::time::Instant::now();
            let m = t.merge(s, stamp(gen, 0), MERGE_BYTES).unwrap();
            let root = m.root.encode();
            let time = start.elapsed().as_micros();
            s.put(&m);
            // Only memory: old pages are not needed any more.
            let end = m.root.retired_end() - m.root.retired_from;
            *t = m.root;
            let bytes = root.len() + m.pages.iter().map(|p| p.1.len()).sum::<usize>();
            let list = t.next_retired(s, gen, end as usize).unwrap();
            let gets = s.take_reads();
            for r in &list {
                if let Object::Page(name) = r.what {
                    s.pages.borrow_mut().remove(&name);
                }
            }
            t.drop_retired(list.len() as u64).unwrap();
            (bytes, m.pages.len(), gets, time)
        };
        // Start with a full list, and wait until merges have reached a
        // steady state.
        let full = if frees * 40 > LIST_SOFT {
            LIST_HARD
        } else {
            LIST_SOFT
        };
        for _ in 0..full.min(segments * 8) {
            let block = r.below(segments * 256) * 2;
            if gone.insert(block) {
                t.record(free_range(block, 1)).unwrap();
            }
        }
        let mut gen = 10;
        for _ in 0..full / frees {
            one(t, &mut r, &mut gone, gen);
            gen += 1;
        }
        let mut run = Run {
            average: 0,
            largest: 0,
            puts: 0,
            gets: 0,
            micros: 0,
        };
        for _ in 0..commits {
            let (bytes, puts, gets, time) = one(t, &mut r, &mut gone, gen);
            gen += 1;
            run.average += bytes;
            run.largest = run.largest.max(bytes);
            run.puts += puts;
            run.gets += gets;
            run.micros += time;
        }
        run.average /= commits as usize;
        run.micros /= commits as u128;
        run
    }

    /// Every fourth block is gone, all of them odd ones.
    fn worn() -> Entry {
        let mut e = own(512);
        (0..128).for_each(|i| e.live.clear(4 * i + 1, 4 * i + 2));
        e
    }

    /// A commit of one file: 16 blocks are freed. The table is at its
    /// largest, each entry has a map of its live blocks.
    #[test]
    fn a_small_commit_stays_small() {
        const KB: usize = 1024;
        let mut reads = Vec::new();
        for (segments, limit) in [(1000, 200 * KB), (524_288, 200 * KB), (5_242_880, 500 * KB)] {
            let s = Store::default();
            let mut t = build(&s, segments, worn());
            let run = overwrite(&mut t, &s, segments, 16, 60);
            println!(
                "{segments} segments: {} KB, largest {} KB, {} pages written, {} read in 60 commits",
                run.average / KB,
                run.largest / KB,
                run.puts,
                run.gets
            );
            assert!(run.largest < limit, "{segments}: {} bytes", run.largest);
            reads.push((run.gets, t.segments.depth));
        }
        assert_eq!([reads[1].1, reads[2].1], [3, 3]);
    }

    /// After many random writes the list is long. A small commit carries it,
    /// and merges at the same time.
    #[test]
    fn a_small_commit_after_a_large_one_stays_small() {
        let s = Store::default();
        let segments = 1 << 18;
        let mut t = build(&s, segments, worn());
        let mut r = Rng(3);
        let mut gone = HashSet::new();
        while t.weight() < LIST_HARD {
            let block = r.below(segments * 256) * 2;
            if gone.insert(block) {
                t.record(free_range(block, 1)).unwrap();
            }
        }
        // Beyond the hard limit even a merge without a budget works.
        assert!(t.merge(&s, stamp(2, 0), 0).unwrap().pages.is_empty());
        let mut over = t.clone();
        for no in 0..100 {
            over.record(add(segments + no * 64, own(1))).unwrap();
        }
        let m = over.merge(&s, stamp(2, 0), 0).unwrap();
        assert!(m.root.weight() <= LIST_HARD && !m.pages.is_empty());

        let (mut commits, mut largest) = (0, 0);
        while t.load() > LIST_SOFT {
            commits += 1;
            t.record(add(segments + commits, own(16))).unwrap();
            let m = t.merge(&s, stamp(1 + commits, 0), MERGE_BYTES).unwrap();
            s.put(&m);
            t = m.root;
            let pages: usize = m.pages.iter().map(|p| p.1.len()).sum();
            largest = largest.max(pages + t.encode().len());
        }
        println!("{commits} commits, largest {} KB", largest >> 10);
        assert!(largest < 200 << 10, "{largest} bytes");
    }

    /// A page that is whole, but was put where another belongs.
    #[test]
    fn a_page_in_the_wrong_place_is_refused() {
        let s = Store::default();
        let t = build(&s, 640, own(512));
        let root = t.segments.root.unwrap();
        let mut index = (*s.page(&root).unwrap()).clone();
        let Body::Index(children) = &mut index.body else {
            panic!("not an index page")
        };
        let other = children[&1];
        children.insert(2, other);
        let raw = index.encode();
        let mut bad = t.clone();
        let sum = checksum32(&raw[..raw.len() - 4]);
        let (name, len) = (name(9, 9), raw.len() as u32);
        let r = PageRef {
            name,
            len,
            sum,
            ..root
        };
        bad.segments.root = Some(r);
        s.pages.borrow_mut().insert(name, raw);
        assert!(bad.get(&s, 64).unwrap().is_some());
        let e = bad.get(&s, 128).unwrap_err();
        assert!(matches!(e, TableError::Corrupt(_)), "{e}");
        bad.record(free_range(128 * 512, 1)).unwrap();
        let e = bad.merge_to(&s, stamp(2, 0), 0, ALL).unwrap_err();
        assert!(matches!(e, TableError::Corrupt(_)), "{e}");
    }

    #[test]
    fn a_page_beyond_the_last_block_is_refused() {
        let page = Page {
            kind: Kind::Segments,
            level: 0,
            first: 1 << 60,
            seg_blocks: 512,
            body: Body::Segments(slots([own(5)])),
        };
        let e = Page::parse(&page.encode()).unwrap_err();
        assert!(matches!(e, TableError::Corrupt(_)), "{e}");
    }

    /// Nothing in the root follows the number of commits, also if a reader
    /// holds back all deletion and dead segments are never dropped.
    #[test]
    fn the_root_stays_small() {
        let s = Store::default();
        let segments = 4096;
        let mut t = build(&s, segments, own(512));
        let mut r = Rng(9);
        let mut gone = HashSet::new();
        let mut largest = 0;
        for gen in 2..10_002 {
            for _ in 0..64 {
                let block = r.below(segments * 512);
                if gone.insert(block) {
                    t.record(free_range(block, 1)).unwrap();
                }
            }
            t.record(add(segments + gen, own(64))).unwrap();
            let m = t.merge(&s, stamp(gen, 0), MERGE_BYTES).unwrap();
            s.put(&m);
            t = m.root;
            if gen % 16 == 0 {
                largest = largest.max(t.encode().len());
            }
        }
        println!("{} retired, root at most {largest} bytes", t.retired_len());
        assert!(t.retired_len() > 5_000);
        assert!(largest < 16 << 10, "{largest} bytes");
    }

    /// A deletion does not go through more pages than it touches, and each
    /// commit writes a bounded part.
    #[test]
    fn a_large_deletion_is_spread() {
        let s = Store::default();
        let segments = 1 << 16; // 128 GiB
        let mut t = build(&s, segments, own(512));
        t.record(free_range(0, segments * 512)).unwrap();
        assert_eq!((t.weight(), t.load()), (1, segments / 64));
        let mut gen = 2;
        let (mut puts, mut bytes, mut largest) = (0, 0, 0);
        let mut merge = |t: &TableRoot, gen| {
            let m = t.merge_to(&s, stamp(gen, 0), 0, MERGE_BYTES).unwrap();
            s.put(&m);
            let size = m.pages.iter().map(|p| p.1.len()).sum::<usize>();
            puts += m.pages.len();
            bytes += size;
            largest = largest.max(size);
            m.root
        };
        while t.load() > 0 {
            t = merge(&t, gen);
            gen += 1;
        }
        assert_eq!(t.segment_sums().dead, segments);
        let mut from = 0;
        while let Some(&(first, _)) = t.next_dead(&s, from, gen, 4096).unwrap().first() {
            t.record(Change::Drop { first, count: 4096 }).unwrap();
            from = first + 4096;
            while t.load() > 0 {
                t = merge(&t, gen);
                gen += 1;
            }
        }
        assert_eq!(t.segments, Tree::default());
        println!("{gen} commits, {puts} pages, {bytes} bytes, largest {largest}");
        assert!(largest < 2 * MERGE_BYTES);
        assert!(puts < 3 * (segments / 64) as usize, "{puts} pages");
    }

    /// New segments, and blocks freed in them and in the first pages, always
    /// have more changes than the pages between. That must not keep the
    /// space of files deleted there from coming back, also if the volume is
    /// never idle. The same for a dead pack.
    #[test]
    fn cold_changes_have_their_turn() {
        const FILES: u64 = 1000;
        const FILE: u64 = 50; // segments, so 100 MB
                              // Pages as small as they get, or as large, where the files lose
                              // only a few blocks each.
        for (entry, recent, limit) in [(own(512), 0, 30), (own(512), 16, 30), (worn(), 16, 250)] {
            let s = Store::default();
            let segments = 1 << 19; // 1 TiB
            let mut t = build(&s, segments, entry);
            let (no, entries) = pack(&mut t, 1);
            t.record(add(segments, entries[0])).unwrap();
            t = drain(&t, &s, 2);
            t.record(free_range(segments * 512, 1)).unwrap();
            t = drain(&t, &s, 3);
            t.record(Change::DropPacks {
                first: no,
                count: 1,
            })
            .unwrap();
            // Each file is inside a page of its own.
            let files: Vec<u64> = (0..FILES).map(|i| 200 * 64 + i * 448 + 7).collect();
            for &segno in &files {
                let c = match entry.live.count() {
                    512 => free_range(segno * 512, FILE * 512),
                    _ => free_range(segno * 512 + 2, 3),
                };
                t.record(c).unwrap();
            }
            let mut r = Rng(11);
            let mut gone = HashSet::new();
            let (mut gen, mut merges, mut next) = (4, 0, segments + 1);
            while t.changes.touches_pack(no) || files.iter().any(|&no| t.changes.touches(no, 512)) {
                for _ in 0..2 {
                    t.record(add(next, own(512))).unwrap();
                    next += 1;
                }
                for i in 0..recent {
                    let block = match i % 2 {
                        0 => r.below(100 * 64 * 256) * 2, // `worn` has it
                        _ => next * 512 - 1 - r.below(1024.min(next - segments - 1) * 512),
                    };
                    if gone.insert(block) {
                        t.record(free_range(block, 1)).unwrap();
                    }
                }
                let m = t.merge(&s, stamp(gen, 0), MERGE_BYTES).unwrap();
                s.put(&m);
                merges += !m.pages.is_empty() as u64;
                t = m.root;
                gen += 1;
                assert!(merges <= limit, "merges do not reach the old pages");
            }
            println!("{recent} recent frees: {gen} commits, {merges} with a merge");
            if entry.live.count() == 512 {
                assert!(t.segment_sums().dead >= FILES * FILE);
            }
        }
    }

    /// What a backup copies must be a whole table, that goes on where it is
    /// put. The retired list is not copied.
    #[test]
    fn a_copy_goes_on() {
        let s = Store::default();
        let mut t = build(&s, 1000, own(512));
        for gen in 2..400 {
            t.record(free_range(gen * 600, 1)).unwrap();
            t = drain(&t, &s, gen);
        }
        assert!(t.retired.root.is_some() && !t.tail.is_empty());
        t.record(free_range(5, 1)).unwrap();

        let copy = Store::default();
        let empty = TableRoot::new(512, 0);
        let mut names = Vec::new();
        t.differing_pages(&empty, &s, &mut |_, _, r| names.push(r.name))
            .unwrap();
        for name in names {
            let raw = s.pages.borrow()[&name].clone();
            copy.pages.borrow_mut().insert(name, raw);
        }
        let mut c = TableRoot::decode(&t.for_copy().encode()).unwrap();
        assert_eq!(c.retired_len(), 0);
        assert_eq!(c.live_blocks(), t.live_blocks());
        assert_eq!(c.next_retired(&copy, u64::MAX, 10).unwrap(), []);
        for gen in 400..800 {
            c.record(free_range(gen * 600, 1)).unwrap();
            c = drain(&c, &copy, gen);
            let list = c.next_retired(&copy, gen, 1).unwrap();
            c.drop_retired(list.len() as u64).unwrap();
        }
        assert!(c.retired.root.is_some(), "the list never left the root");
        for no in 0..1000 {
            assert_eq!(c.get(&copy, no).unwrap().unwrap().held, 512);
        }
        // Every page of the copy is there.
        for kind in [Kind::Segments, Kind::Packs, Kind::Retired] {
            reachable(&c, &copy, kind, &mut BTreeSet::new());
        }
    }

    /// Prints what real tables cost.
    /// cargo test --release -p churnfs-object segtable::tests::costs -- --ignored --nocapture
    #[test]
    #[ignore = "prints a table; run by hand"]
    fn costs() {
        const TIB: u64 = 1 << 19;
        for (size, segments) in [("1 TiB", TIB), ("10 TiB", 10 * TIB)] {
            for (state, entry) in [("full", own(512)), ("worn", worn())] {
                for frees in [16, 64, 1000] {
                    let s = Store::default();
                    let mut t = build(&s, segments, entry);
                    let table: usize = s.pages.borrow().values().map(|p| p.len()).sum();
                    let run = overwrite(&mut t, &s, segments, frees, 200);
                    println!(
                        "{size} {state}, table {:3} MB, {frees:4} freed: {:4} KB, largest {:4}, \
                         {:5.1} PUT, {:5.1} GET, {:5} bytes per block, {:5} us",
                        table >> 20,
                        run.average >> 10,
                        run.largest >> 10,
                        run.puts as f64 / 200.0,
                        run.gets as f64 / 200.0,
                        run.average / frees as usize,
                        run.micros
                    );
                }
            }
        }
        // Deleting 1 TiB in one file.
        for (size, segments) in [("1 TiB", TIB), ("10 TiB", 10 * TIB)] {
            let s = Store::default();
            let mut t = build(&s, segments, own(512));
            t.record(free_range(0, TIB * 512)).unwrap();
            let (mut gen, mut puts, mut bytes, mut from) = (2, 0, 0, 0);
            loop {
                while t.load() > 0 {
                    let m = t.merge_to(&s, stamp(gen, 0), 0, MERGE_BYTES).unwrap();
                    s.put(&m);
                    puts += m.pages.len();
                    bytes += m.pages.iter().map(|p| p.1.len()).sum::<usize>();
                    t = m.root;
                    gen += 1;
                }
                let dead = t.next_dead(&s, from, gen, 4096).unwrap();
                let Some(&(first, _)) = dead.first() else {
                    break;
                };
                t.record(Change::Drop { first, count: 4096 }).unwrap();
                from = first + 4096;
            }
            println!(
                "{size}, 1 TiB deleted: {} commits, {puts} PUT, {} MB",
                gen - 2,
                bytes >> 20
            );
        }
    }
}
