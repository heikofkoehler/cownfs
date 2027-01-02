//! Volume manifests: the write-once commit records of an object-backed
//! volume (`docs/shared-object-design.md`, "Manifest").
//!
//! A manifest replaces the dual superblock slots and the lease block.
//! Each one is self-contained: only the newest is needed to open a
//! volume. Creating `manifest/<gen+1>` is the commit; the single
//! winner of each generation is the volume's owner from then on.
//!
//! # Encoding
//!
//! ```text
//! magic "cowmfst1" (8) | version u32 | reserved u32 | body_len u64 | crc32c(body) u64 | body
//! body = section*
//! section = tag u16 | len u32 | payload[len]
//! ```
//!
//! All integers are little-endian. Sections let later phases add
//! fields without a version bump. Two tag bits say what a decoder that
//! does not know a section must do:
//!
//! - [`TAG_READ_CRITICAL`]: refuse to decode (the tree cannot be read
//!   correctly without it, e.g. the segment table).
//! - [`TAG_WRITE_CRITICAL`]: decode for reading, but refuse to write
//!   the next manifest ([`Manifest::writable`] is false), because a
//!   writer would drop the section.
//!
//! Other unknown sections are skipped.

use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

use churnfs_core::checksum::checksum;
use churnfs_core::space::in_both;
use churnfs_core::volume::{
    now_nanos, tree, SnapHead, TreeId, CHANGE_STEP, INODE_STEP, SNAP_STEP, TREES,
};

use crate::bucket::ETag;
use crate::caslog::{CasError, CasLog};
use crate::keys::{validate_id, VolumeId, VolumeKeys};
use crate::segtable::{TableRoot, MAX_SEG_BLOCKS};
use crate::Bucket;

pub const MANIFEST_MAGIC: u64 = u64::from_le_bytes(*b"cowmfst1");
/// 1 had no segment table, 2 had the name of the volume.
pub const MANIFEST_VERSION: u32 = 3;
const HEADER_LEN: usize = 32;

/// Unknown section with this bit: the manifest cannot be read.
pub const TAG_READ_CRITICAL: u16 = 0x8000;
/// Unknown section with this bit: readable, but not a base for commits.
pub const TAG_WRITE_CRITICAL: u16 = 0x4000;

const TAG_CORE: u16 = 1 | TAG_READ_CRITICAL;
const TAG_OWNER: u16 = 2 | TAG_READ_CRITICAL;
const TAG_ROOTS: u16 = 3 | TAG_READ_CRITICAL;
const TAG_QUOTA: u16 = 9 | TAG_WRITE_CRITICAL;
const TAG_SUCCESSOR: u16 = 10 | TAG_WRITE_CRITICAL;
const TAG_HOUSEKEEPING: u16 = 14 | TAG_WRITE_CRITICAL;
const TAG_MORE_ROOTS: u16 = 15 | TAG_WRITE_CRITICAL;
const TAG_TABLE: u16 = 16 | TAG_READ_CRITICAL;
const TAG_DEFERRED_FREE: u16 = 17 | TAG_WRITE_CRITICAL;
const TAG_SNAPSHOTS: u16 = 18 | TAG_WRITE_CRITICAL;

/// Sections of older builds. Never use their numbers again: 4 epoch ranges, 5
/// overrides, 6 live blocks per segment, 7 deferred frees block by block, 8
/// deletion list, 11 dead segments, 12 retired objects, 13 compacted copies.
const DROPPED_TAGS: [u16; 8] = [
    4 | TAG_READ_CRITICAL,
    5 | TAG_READ_CRITICAL,
    6 | TAG_WRITE_CRITICAL,
    7 | TAG_WRITE_CRITICAL,
    8 | TAG_WRITE_CRITICAL,
    11 | TAG_WRITE_CRITICAL,
    12 | TAG_WRITE_CRITICAL,
    13 | TAG_WRITE_CRITICAL,
];

const MORE_ROOTS_VERSION: u16 = 1;
const DEFERRED_FREE_VERSION: u16 = 1;
const SNAPSHOTS_VERSION: u16 = 1;

/// Blocks per segment unless a volume is formatted otherwise (2 MiB).
pub const DEFAULT_SEGMENT_BLOCKS: u32 = 512;

/// A B-tree root as the superblock records it: root block, its
/// generation, the tree's entry count, and its live node count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TreeRoot {
    pub block: u64,
    pub gen: u32,
    pub len: u64,
    pub live_nodes: u64,
}

/// The tree roots of a volume.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Roots {
    pub inodes: TreeRoot,
    pub dirs: TreeRoot,
    pub extents: TreeRoot,
    pub snaps: TreeRoot,
    /// Trees that came later, ascending. A build that does not know one of
    /// them ([`TREES`]) can read the volume but not change it.
    pub more: Vec<(TreeId, TreeRoot)>,
}

/// An earlier ownership epoch that may have left uploads which no commit
/// names, and where to look for them (see [`crate::gc`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OldEpoch {
    pub epoch: u64,
    /// Its commits used no segment number from here on.
    pub first_segno: u64,
    /// Its [`Manifest::copy_from`] when it ended.
    pub copy_from: u64,
    /// The last generation it committed (0: none). Whatever it uploaded for
    /// a later one was never committed.
    pub last_gen: u64,
    /// When it ended, by the clock of the owner that took over.
    pub ended_secs: u64,
    /// The first of the two searches is done.
    pub searched: bool,
}

/// Entries kept in [`Manifest::old_epochs`], so that a volume whose owners
/// change all the time does not carry an ever longer list.
pub const MAX_OLD_EPOCHS: usize = 64;

/// One volume manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    // --- identity and ownership
    pub generation: u64,
    /// Ownership epoch. Every takeover and every restart takes a new
    /// one, so segment keys of different owners never collide.
    pub epoch: u64,
    pub owner: String,
    /// The process of `owner` that took the volume over (see
    /// [`crate::liveness`]). 0: written by a tool, which never serves.
    pub session: u64,
    /// Of the volume. Its keys have it too: see [`ManifestLog`].
    pub uuid: [u8; 16],
    // --- trees and allocators
    pub roots: Roots,
    pub next_inode: u64,
    pub next_snap: u64,
    /// What an open needs of the trees of the snapshots.
    pub snaps: SnapHead,
    /// Bump allocator: the next unused block number. Never decreases.
    pub next_block: u64,
    pub segment_blocks: u32,
    /// Where each segment is, which blocks of it are live, and what may be
    /// deleted.
    pub table: Arc<TableRoot>,
    /// Two-generation deferred-free queue (R3): `[0]` freed in this
    /// generation, `[1]` in earlier ones. Each ascending; its ranges neither
    /// overlap nor touch, and no block is in both.
    pub deferred_free: [Vec<Range<u64>>; 2],
    /// Every pack that the compaction of this epoch made from a generation
    /// below this one is named by the table, as a pack or as retired, or is
    /// deleted.
    pub copy_from: u64,
    /// Earlier epochs whose abandoned uploads were not searched for the
    /// last time. Sorted by epoch, unique, all below `epoch`. A takeover
    /// keeps at most [`MAX_OLD_EPOCHS`].
    pub old_epochs: Vec<OldEpoch>,
    // --- POSIX rules the design adds
    /// Highest timestamp (ns since the epoch) the volume has issued.
    pub ts_high_water_ns: u64,
    /// The next NFS change value; all that were issued before this manifest
    /// was made are below. Never decreases.
    pub change_counter: u64,
    // --- space
    pub logical_size_blocks: u64,
    pub blocks_in_use: u64,
    /// Per-uid block usage.
    pub quota_usage: Vec<(u32, u64)>,
    /// Planned move: the node that may take over without waiting.
    pub successor: Option<String>,
    /// Decoded from a manifest with unknown write-critical sections.
    /// Never encoded.
    pub writable: bool,
}

/// A rule for the numbers of this thread that must be found wrong.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum WrongSkip {
    No,
    Nothing,
    NotForTheSameNode,
}

#[cfg(test)]
thread_local! {
    pub(crate) static WRONG_SKIP: std::cell::Cell<WrongSkip> = const { std::cell::Cell::new(WrongSkip::No) };
}

impl Manifest {
    /// Generation 1 of the fresh volume `id`, owned by `owner` with epoch 1.
    pub fn genesis(id: VolumeId, owner: &str, logical_size_blocks: u64) -> Self {
        Self {
            generation: 1,
            epoch: 1,
            owner: owner.to_string(),
            session: 0,
            uuid: id.0,
            roots: Roots::default(),
            next_inode: 0,
            next_snap: 0,
            snaps: SnapHead::default(),
            next_block: 0,
            segment_blocks: DEFAULT_SEGMENT_BLOCKS,
            table: Arc::new(TableRoot::new(DEFAULT_SEGMENT_BLOCKS as u16, 0)),
            deferred_free: [Vec::new(), Vec::new()],
            copy_from: 0,
            old_epochs: Vec::new(),
            ts_high_water_ns: 0,
            change_counter: 0,
            logical_size_blocks,
            blocks_in_use: 0,
            quota_usage: Vec::new(),
            successor: None,
            writable: true,
        }
    }

    /// Which volume it is of.
    pub fn volume(&self) -> VolumeId {
        VolumeId(self.uuid)
    }

    /// The next manifest of the same owner: generation + 1, same epoch,
    /// no successor. The caller fills in the committed state.
    pub fn next(&self) -> Self {
        let mut m = self.clone();
        m.generation += 1;
        m.successor = None;
        m
    }

    /// The manifest a takeover (or a restart) commits: generation + 1,
    /// `owner`, a new epoch, and the same trees. New segments are
    /// numbered from the next segment boundary under the new epoch. The
    /// taker never serves: see [`Manifest::takeover_by`].
    pub fn takeover(&self, owner: &str) -> Self {
        self.takeover_by(owner, 0)
    }

    /// [`Manifest::takeover`] by the process `session` of node `owner`.
    pub fn takeover_by(&self, owner: &str, session: u64) -> Self {
        let mut m = self.next();
        m.owner = owner.to_string();
        m.session = session;
        m.epoch = self.epoch + 1;
        // Above every value the owners before may have issued, committed or
        // not. The clock counts for a log cut back to an older generation.
        m.change_counter = self
            .change_counter
            .saturating_add(CHANGE_STEP)
            .max(now_nanos());
        // The same for the numbers of files and snapshots, which are in file
        // handles. Not after a planned move: a manifest with a successor is
        // the last thing its owner did, so it has them all, whoever comes next.
        #[cfg(not(test))]
        let (inodes, skip) = (INODE_STEP, self.successor.is_none());
        #[cfg(test)]
        let (inodes, skip) = match WRONG_SKIP.get() {
            WrongSkip::No => (INODE_STEP, self.successor.is_none()),
            WrongSkip::Nothing => (0, true),
            WrongSkip::NotForTheSameNode => (INODE_STEP, self.owner != owner),
        };
        if skip {
            m.next_inode = m.next_inode.saturating_add(inodes);
            m.next_snap = m.next_snap.saturating_add(SNAP_STEP);
        }
        let first_segno = self.next_block.div_ceil(self.segment_blocks as u64);
        m.next_block = first_segno * self.segment_blocks as u64;
        m.old_epochs.push(OldEpoch {
            epoch: self.epoch,
            first_segno,
            copy_from: self.copy_from,
            last_gen: self.generation,
            ended_secs: crate::gc::now_secs(),
            searched: false,
        });
        // Dropping an entry only leaves objects behind, for fsck to find.
        while m.old_epochs.len() > MAX_OLD_EPOCHS {
            let i = m.old_epochs.iter().position(|o| o.searched);
            m.old_epochs.remove(i.unwrap_or(0));
        }
        m.copy_from = m.generation;
        m
    }

    /// Check the invariants a single manifest must hold.
    pub fn validate(&self) -> Result<(), String> {
        validate_id("owner", &self.owner).map_err(|e| e.to_string())?;
        if let Some(s) = &self.successor {
            validate_id("successor", s).map_err(|e| e.to_string())?;
        }
        if self.segment_blocks == 0 || self.segment_blocks > MAX_SEG_BLOCKS as u32 {
            return Err(format!("segment_blocks is {}", self.segment_blocks));
        }
        if self.epoch == 0 {
            return Err("epoch is 0".into());
        }
        // The names of pages, copies and segments have 32 bits for it.
        if self.epoch > u32::MAX as u64 {
            return Err(format!("epoch {} is above the highest", self.epoch));
        }
        if self.table.seg_blocks() as u32 != self.segment_blocks {
            return Err(format!(
                "the segment table is for segments of {} blocks",
                self.table.seg_blocks()
            ));
        }
        let live = self.table.live_blocks();
        // A branch frees blocks of its parent, which are not in its table.
        if self.table.first_own() == 0 && live != self.blocks_in_use {
            return Err(format!(
                "{live} live blocks in the segment table, but {} in use",
                self.blocks_in_use
            ));
        }
        for q in &self.deferred_free {
            let apart = q.windows(2).all(|w| w[0].end < w[1].start);
            let end = q.last().map_or(0, |r| r.end);
            if !apart || q.iter().any(|r| r.is_empty()) || end > self.next_block {
                return Err("wrong ranges of freed blocks".into());
            }
        }
        if let Some(b) = in_both(&self.deferred_free[0], &self.deferred_free[1]) {
            return Err(format!("block {b} was freed twice"));
        }
        // The first four have their own fields.
        let mut before = tree::SNAPS;
        for &(id, _) in &self.roots.more {
            if id <= before {
                return Err(format!("root of tree {id} out of order"));
            }
            before = id;
        }
        let SnapHead {
            newest,
            boundary,
            work,
        } = self.snaps;
        // With a boundary of 0 every block of the snapshot would be free.
        if (newest == 0) != (boundary == 0) || boundary > self.next_block {
            return Err(format!("snapshot {newest} has the boundary {boundary}"));
        }
        if newest != 0 && (newest >= self.next_snap || self.roots.snaps.len == 0) {
            return Err(format!("the newest snapshot {newest} does not exist"));
        }
        let lists = self.roots.more.iter().find(|r| r.0 == tree::DEAD);
        if work && lists.is_none_or(|(_, r)| r.len == 0) {
            return Err("unfinished work, but no row that says which".into());
        }
        if self.copy_from > self.generation {
            return Err("copies are accounted for up to a future generation".into());
        }
        for w in self.old_epochs.windows(2) {
            if w[1].epoch <= w[0].epoch {
                return Err(format!("old epochs out of order at {}", w[1].epoch));
            }
        }
        for o in &self.old_epochs {
            if o.copy_from > o.last_gen || o.last_gen >= self.generation {
                return Err(format!("old epoch {} has a wrong generation", o.epoch));
            }
        }
        if self
            .old_epochs
            .last()
            .is_some_and(|o| o.epoch >= self.epoch)
        {
            return Err("an old epoch is not below the manifest's epoch".into());
        }
        Ok(())
    }

    /// Check that `self` may follow `prev` in the log: the next
    /// generation, and nothing that must never decrease does.
    pub fn check_follows(&self, prev: &Manifest) -> Result<(), String> {
        if self.generation != prev.generation + 1 {
            return Err(format!(
                "generation {} does not follow {}",
                self.generation, prev.generation
            ));
        }
        if self.uuid != prev.uuid {
            return Err("volume identity changed".into());
        }
        if self.segment_blocks != prev.segment_blocks {
            return Err("segment size changed".into());
        }
        if self.table.first_own() != prev.table.first_own() {
            return Err("the first own segment changed".into());
        }
        let monotonic = [
            ("epoch", prev.epoch, self.epoch),
            ("next_block", prev.next_block, self.next_block),
            ("next_pack", prev.table.next_pack(), self.table.next_pack()),
            (
                "ts_high_water_ns",
                prev.ts_high_water_ns,
                self.ts_high_water_ns,
            ),
            ("change_counter", prev.change_counter, self.change_counter),
            ("next_inode", prev.next_inode, self.next_inode),
            ("next_snap", prev.next_snap, self.next_snap),
        ];
        for (name, before, after) in monotonic {
            if after < before {
                return Err(format!("{name} decreased from {before} to {after}"));
            }
        }
        if self.epoch == prev.epoch && self.owner != prev.owner {
            return Err("owner changed without a new epoch".into());
        }
        if self.epoch == prev.epoch && self.session != prev.session {
            return Err("session changed without a new epoch".into());
        }
        Ok(())
    }

    // --- encoding

    /// For tests and small manifests; panics if a section is too long.
    pub fn encode(&self) -> Vec<u8> {
        self.try_encode().expect("manifest section too long")
    }

    /// Fails if a section is longer than its length field can say.
    pub fn try_encode(&self) -> io::Result<Vec<u8>> {
        let mut body = Vec::new();

        let mut s = W::default();
        s.u64(self.generation);
        s.u64(self.epoch);
        s.bytes(&self.uuid);
        s.u64(self.next_inode);
        s.u64(self.next_snap);
        s.u64(self.next_block);
        s.u32(self.segment_blocks);
        s.u64(self.ts_high_water_ns);
        s.u64(self.change_counter);
        s.u64(self.logical_size_blocks);
        s.u64(self.blocks_in_use);
        section(&mut body, TAG_CORE, s)?;

        let mut s = W::default();
        s.str(&self.owner);
        s.u64(self.session);
        section(&mut body, TAG_OWNER, s)?;

        let mut s = W::default();
        for r in [
            &self.roots.inodes,
            &self.roots.dirs,
            &self.roots.extents,
            &self.roots.snaps,
        ] {
            s.root(r);
        }
        section(&mut body, TAG_ROOTS, s)?;

        if !self.roots.more.is_empty() {
            let mut s = W::default();
            s.bytes(&MORE_ROOTS_VERSION.to_le_bytes());
            s.u32(self.roots.more.len() as u32);
            for (id, r) in &self.roots.more {
                s.bytes(&id.to_le_bytes());
                s.root(r);
            }
            section(&mut body, TAG_MORE_ROOTS, s)?;
        }

        section(&mut body, TAG_TABLE, W(self.table.encode()))?;

        let mut s = W::default();
        s.bytes(&DEFERRED_FREE_VERSION.to_le_bytes());
        for q in &self.deferred_free {
            s.ranges(q);
        }
        section(&mut body, TAG_DEFERRED_FREE, s)?;

        let mut s = W::default();
        s.bytes(&SNAPSHOTS_VERSION.to_le_bytes());
        s.u64(self.snaps.newest);
        s.u64(self.snaps.boundary);
        s.bytes(&[self.snaps.work as u8]);
        section(&mut body, TAG_SNAPSHOTS, s)?;

        let mut s = W::default();
        s.u64(self.copy_from);
        s.u32(self.old_epochs.len() as u32);
        for o in &self.old_epochs {
            s.u64(o.epoch);
            s.u64(o.first_segno);
            s.u64(o.copy_from);
            s.u64(o.last_gen);
            s.u64(o.ended_secs);
            s.u32(o.searched as u32);
        }
        section(&mut body, TAG_HOUSEKEEPING, s)?;

        if !self.quota_usage.is_empty() {
            let mut s = W::default();
            s.u32(self.quota_usage.len() as u32);
            for &(uid, blocks) in &self.quota_usage {
                s.u32(uid);
                s.u64(blocks);
            }
            section(&mut body, TAG_QUOTA, s)?;
        }

        if let Some(succ) = &self.successor {
            let mut s = W::default();
            s.str(succ);
            section(&mut body, TAG_SUCCESSOR, s)?;
        }

        let mut out = Vec::with_capacity(HEADER_LEN + body.len());
        out.extend_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        out.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&(body.len() as u64).to_le_bytes());
        out.extend_from_slice(&checksum(&body).to_le_bytes());
        out.extend_from_slice(&body);
        Ok(out)
    }

    pub fn decode(raw: &[u8]) -> io::Result<Self> {
        if raw.len() < HEADER_LEN {
            return Err(bad("manifest shorter than its header"));
        }
        let mut h = R::new(&raw[..HEADER_LEN]);
        if h.u64()? != MANIFEST_MAGIC {
            return Err(bad("bad manifest magic"));
        }
        let version = h.u32()?;
        if version != MANIFEST_VERSION {
            return Err(bad(&match version {
                1 | 2 => format!(
                    "manifest version {version} is of an earlier version of ChurnFS, whose \
                     volumes have to be made anew"
                ),
                _ => format!("unsupported manifest version {version}"),
            }));
        }
        if h.u32()? != 0 {
            return Err(bad("manifest reserved field is not zero"));
        }
        let body_len = h.u64()?;
        let crc = h.u64()?;
        let body = &raw[HEADER_LEN..];
        if body.len() as u64 != body_len {
            return Err(bad("manifest length mismatch"));
        }
        if checksum(body) != crc {
            return Err(bad("manifest checksum mismatch"));
        }

        let mut m = Manifest::genesis(VolumeId([0; 16]), "x", 0);
        let (mut core, mut owner, mut roots, mut table) = (false, false, false, false);
        let mut seen: Vec<u16> = Vec::new();
        let mut r = R::new(body);
        while !r.is_empty() {
            let tag = r.u16()?;
            let len = r.u32()? as usize;
            let payload = r.take(len)?;
            if seen.contains(&tag) {
                return Err(bad(&format!("duplicate manifest section {tag:#06x}")));
            }
            seen.push(tag);
            if DROPPED_TAGS.contains(&tag) {
                return Err(bad(NO_TABLE));
            }
            let mut s = R::new(payload);
            match tag {
                TAG_CORE => {
                    m.generation = s.u64()?;
                    m.epoch = s.u64()?;
                    m.uuid = s.take(16)?.try_into().unwrap();
                    m.next_inode = s.u64()?;
                    m.next_snap = s.u64()?;
                    m.next_block = s.u64()?;
                    m.segment_blocks = s.u32()?;
                    m.ts_high_water_ns = s.u64()?;
                    m.change_counter = s.u64()?;
                    m.logical_size_blocks = s.u64()?;
                    m.blocks_in_use = s.u64()?;
                    core = true;
                }
                TAG_OWNER => {
                    m.owner = s.str()?;
                    m.session = s.u64()?;
                    owner = true;
                }
                TAG_ROOTS => {
                    for root in [
                        &mut m.roots.inodes,
                        &mut m.roots.dirs,
                        &mut m.roots.extents,
                        &mut m.roots.snaps,
                    ] {
                        *root = s.root()?;
                    }
                    roots = true;
                }
                TAG_MORE_ROOTS => {
                    if s.u16()? != MORE_ROOTS_VERSION {
                        m.writable = false;
                        continue;
                    }
                    let n = s.count(30)?;
                    for _ in 0..n {
                        let id = s.u16()?;
                        m.writable &= TREES.contains(&id);
                        m.roots.more.push((id, s.root()?));
                    }
                }
                TAG_TABLE => {
                    m.table = Arc::new(TableRoot::decode(payload)?);
                    table = true;
                    continue;
                }
                TAG_DEFERRED_FREE => {
                    if s.u16()? != DEFERRED_FREE_VERSION {
                        m.writable = false;
                        continue;
                    }
                    m.deferred_free = [s.ranges()?, s.ranges()?];
                }
                TAG_SNAPSHOTS => {
                    if s.u16()? != SNAPSHOTS_VERSION {
                        m.writable = false;
                        continue;
                    }
                    m.snaps = SnapHead {
                        newest: s.u64()?,
                        boundary: s.u64()?,
                        work: match s.take(1)?[0] {
                            0 => false,
                            1 => true,
                            other => return Err(bad(&format!("unfinished work is {other}"))),
                        },
                    };
                }
                TAG_QUOTA => {
                    let n = s.count(12)?;
                    for _ in 0..n {
                        m.quota_usage.push((s.u32()?, s.u64()?));
                    }
                }
                TAG_SUCCESSOR => {
                    m.successor = Some(s.str()?);
                }
                TAG_HOUSEKEEPING => {
                    m.copy_from = s.u64()?;
                    let n = s.count(44)?;
                    for _ in 0..n {
                        m.old_epochs.push(OldEpoch {
                            epoch: s.u64()?,
                            first_segno: s.u64()?,
                            copy_from: s.u64()?,
                            last_gen: s.u64()?,
                            ended_secs: s.u64()?,
                            searched: s.u32()? != 0,
                        });
                    }
                }
                unknown if unknown & TAG_READ_CRITICAL != 0 => {
                    return Err(bad(&format!(
                        "manifest needs unknown section {unknown:#06x}"
                    )));
                }
                unknown if unknown & TAG_WRITE_CRITICAL != 0 => {
                    m.writable = false;
                    continue;
                }
                _ => continue,
            }
            if !s.is_empty() {
                return Err(bad(&format!(
                    "trailing bytes in manifest section {tag:#06x}"
                )));
            }
        }
        if !table {
            return Err(bad(NO_TABLE));
        }
        if !(core && owner && roots) {
            return Err(bad("manifest is missing a required section"));
        }
        // Without it, blocks of a snapshot could pass for free ones.
        if !seen.contains(&TAG_SNAPSHOTS) {
            return Err(bad("manifest of an older test build without a section \
                 about its snapshots; create the volume again"));
        }
        m.validate().map_err(|e| bad(&e))?;
        Ok(m)
    }
}

const NO_TABLE: &str =
    "manifest of an older build without a segment table; create the volume again";

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

/// The length field of a section. One that does not fit must stop the
/// commit: cut to 32 bits it would make a manifest nobody can read.
fn section_len(tag: u16, len: usize) -> io::Result<u32> {
    if len > max_section() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("manifest section {tag:#06x} has {len} bytes, more than a section can hold"),
        ));
    }
    Ok(len as u32)
}

#[cfg(not(test))]
fn max_section() -> usize {
    u32::MAX as usize
}
#[cfg(test)]
use tests::max_section;

fn section(body: &mut Vec<u8>, tag: u16, w: W) -> io::Result<()> {
    let len = section_len(tag, w.0.len())?;
    body.extend_from_slice(&tag.to_le_bytes());
    body.extend_from_slice(&len.to_le_bytes());
    body.extend_from_slice(&w.0);
    Ok(())
}

#[derive(Default)]
struct W(Vec<u8>);

impl W {
    fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    fn bytes(&mut self, b: &[u8]) {
        self.0.extend_from_slice(b);
    }
    fn str(&mut self, s: &str) {
        self.u32(s.len() as u32);
        self.bytes(s.as_bytes());
    }
    fn root(&mut self, r: &TreeRoot) {
        self.u64(r.block);
        self.u32(r.gen);
        self.u64(r.len);
        self.u64(r.live_nodes);
    }
    /// 7 bits per byte, the lowest first. All but the last byte have the
    /// highest bit set.
    fn var(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.0.push(v as u8 | 0x80);
            v >>= 7;
        }
        self.0.push(v as u8);
    }
    /// The number of ranges, then for each the gap to the one before (of the
    /// first, its start) and its length.
    fn ranges(&mut self, q: &[Range<u64>]) {
        self.var(q.len() as u64);
        let mut before = 0;
        for r in q {
            self.var(r.start - before);
            self.var(r.end - r.start);
            before = r.end;
        }
    }
}

struct R<'a>(&'a [u8]);

impl<'a> R<'a> {
    fn new(b: &'a [u8]) -> Self {
        R(b)
    }
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        if self.0.len() < n {
            return Err(bad("manifest truncated"));
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }
    fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    /// An element count, rejected if `n * min_elem_len` cannot fit in
    /// what is left (so a corrupt count cannot force a huge allocation).
    fn count(&mut self, min_elem_len: usize) -> io::Result<usize> {
        let n = self.u32()? as usize;
        if n.saturating_mul(min_elem_len) > self.0.len() {
            return Err(bad("manifest count exceeds section"));
        }
        Ok(n)
    }
    fn str(&mut self) -> io::Result<String> {
        let n = self.count(1)?;
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| bad("manifest string not UTF-8"))
    }
    fn root(&mut self) -> io::Result<TreeRoot> {
        Ok(TreeRoot {
            block: self.u64()?,
            gen: self.u32()?,
            len: self.u64()?,
            live_nodes: self.u64()?,
        })
    }
    /// Only the shortest form of a number, so that one state has one encoding.
    fn var(&mut self) -> io::Result<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.take(1)?[0];
            let bits = (b & 0x7f) as u64;
            if bits << shift >> shift != bits || (b == 0 && shift > 0) {
                break;
            }
            v |= bits << shift;
            if b < 0x80 {
                return Ok(v);
            }
        }
        Err(bad("wrong number in the manifest"))
    }
    fn ranges(&mut self) -> io::Result<Vec<Range<u64>>> {
        let n = self.var()?;
        // Each takes two bytes at least.
        if n > self.0.len() as u64 / 2 {
            return Err(bad("manifest count exceeds section"));
        }
        let mut q: Vec<Range<u64>> = Vec::with_capacity(n as usize);
        for _ in 0..n {
            let (gap, len) = (self.var()?, self.var()?);
            let start = q.last().map_or(0, |r| r.end).checked_add(gap);
            let end = start.and_then(|s| s.checked_add(len));
            match (start, end) {
                (Some(start), Some(end)) if len > 0 && (gap > 0 || q.is_empty()) => {
                    q.push(start..end)
                }
                _ => return Err(bad("wrong ranges of freed blocks")),
            }
        }
        Ok(q)
    }
}

/// Why committing a manifest failed.
#[derive(Debug)]
pub enum CommitError {
    /// Another node created this generation: the caller no longer owns
    /// the volume and must stop serving it.
    Fenced,
    Io(io::Error),
}

impl std::fmt::Display for CommitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CommitError::Fenced => write!(f, "volume generation taken by another owner"),
            CommitError::Io(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for CommitError {}

impl From<io::Error> for CommitError {
    fn from(e: io::Error) -> Self {
        CommitError::Io(e)
    }
}

/// The manifest log of one volume: typed access over a [`CasLog`].
///
/// A manifest of another volume or generation than its key says is an error,
/// for whoever reads it, and is not written.
pub struct ManifestLog {
    log: CasLog,
    volume: VolumeId,
    /// Size of the last manifest appended here, for the metrics.
    appended: AtomicU64,
}

impl ManifestLog {
    /// Size in bytes of the last manifest this node put in the log.
    pub(crate) fn appended_bytes(&self) -> u64 {
        self.appended.load(Relaxed)
    }

    /// The manifest log of `keys`' volume, as objects in `bucket`.
    pub fn in_bucket(bucket: Arc<dyn Bucket>, keys: &VolumeKeys) -> Self {
        Self {
            log: CasLog::new(bucket, keys.manifest_dir()),
            volume: keys.id(),
            appended: AtomicU64::new(0),
        }
    }

    /// The retained generations at or after `from`, ascending.
    pub fn generations(&self, from: u64) -> io::Result<Vec<u64>> {
        self.log.generations(from)
    }

    /// The newest manifest at or after generation `from`.
    pub fn head(&self, from: u64) -> io::Result<Option<Manifest>> {
        let head = self.log.head(from)?;
        head.map(|(gen, b)| self.decode(gen, &b)).transpose()
    }

    pub fn get(&self, gen: u64) -> io::Result<Option<Manifest>> {
        let found = self.log.get(gen)?;
        found.map(|b| self.decode(gen, &b)).transpose()
    }

    /// The manifest `bytes` from the key of generation `gen`.
    fn decode(&self, gen: u64, bytes: &[u8]) -> io::Result<Manifest> {
        let m = Manifest::decode(bytes)?;
        let id = self.volume;
        if m.volume() != id {
            return Err(bad(&format!(
                "manifest {gen} under vol/{id} is of volume {}",
                m.volume()
            )));
        }
        if m.generation != gen {
            return Err(bad(&format!(
                "manifest object {gen} holds generation {}",
                m.generation
            )));
        }
        Ok(m)
    }

    /// The ETag of generation `gen`, without reading it. None: it is missing.
    pub(crate) fn tag(&self, gen: u64) -> io::Result<Option<ETag>> {
        self.log.tag(gen)
    }

    /// [`ManifestLog::get`] with the ETag.
    pub(crate) fn get_tagged(&self, gen: u64) -> io::Result<Option<(Manifest, ETag)>> {
        self.log
            .get_tagged(gen)?
            .map(|(b, tag)| Ok((self.decode(gen, &b)?, tag)))
            .transpose()
    }

    /// Create the volume: commit generation 1. Fails with `Fenced` if
    /// the volume already exists.
    pub fn create(&self, genesis: &Manifest) -> Result<(), CommitError> {
        self.create_tagged(genesis).map(drop)
    }

    /// [`ManifestLog::create`] that returns the ETag.
    pub(crate) fn create_tagged(&self, genesis: &Manifest) -> Result<ETag, CommitError> {
        if genesis.generation != 1 {
            return Err(CommitError::Io(bad("a new volume starts at generation 1")));
        }
        self.append(genesis)
    }

    /// Commit `next`, which must follow `prev` (the caller's last
    /// committed manifest). `Fenced` means another node won.
    pub fn commit(&self, prev: &Manifest, next: &Manifest) -> Result<(), CommitError> {
        self.commit_tagged(prev, next).map(drop)
    }

    /// [`ManifestLog::commit`] that returns the ETag of `next`.
    pub(crate) fn commit_tagged(
        &self,
        prev: &Manifest,
        next: &Manifest,
    ) -> Result<ETag, CommitError> {
        if !prev.writable {
            return Err(CommitError::Io(bad(
                "manifest has sections this build cannot carry forward",
            )));
        }
        next.check_follows(prev)
            .map_err(|e| CommitError::Io(bad(&e)))?;
        self.append(next)
    }

    /// Take ownership: read the head and commit the next generation
    /// naming `owner` with a new epoch. A restart of the current owner
    /// is the same operation. `Fenced` means another taker (or the old
    /// owner) won the generation; the caller backs off.
    pub fn take_over(&self, owner: &str) -> Result<Manifest, CommitError> {
        self.take_over_tagged(owner, 0).map(|(m, _)| m)
    }

    /// [`ManifestLog::take_over`] by the process `session` of `owner`. Also
    /// returns the ETag of the new manifest.
    pub(crate) fn take_over_tagged(
        &self,
        owner: &str,
        session: u64,
    ) -> Result<(Manifest, ETag), CommitError> {
        let head = self.head(0)?.ok_or_else(|| {
            CommitError::Io(io::Error::new(io::ErrorKind::NotFound, "no such volume"))
        })?;
        self.follow(&head, owner, session)
    }

    /// Take ownership from generation `gen` exactly: commit `gen + 1`
    /// naming the process `session` of `owner`. Fails with
    /// [`CommitError::Fenced`] if `gen` is no
    /// longer the head (someone else moved on since the caller looked).
    /// Returns the new manifest and its ETag.
    pub(crate) fn take_over_at(
        &self,
        owner: &str,
        session: u64,
        gen: u64,
    ) -> Result<(Manifest, ETag), CommitError> {
        let head = self.get(gen)?.ok_or(CommitError::Fenced)?;
        self.follow(&head, owner, session)
    }

    fn follow(
        &self,
        head: &Manifest,
        owner: &str,
        session: u64,
    ) -> Result<(Manifest, ETag), CommitError> {
        let next = head.takeover_by(owner, session);
        let etag = self.commit_tagged(head, &next)?;
        Ok((next, etag))
    }

    /// Delete manifests below generation `gen`, lowest first.
    pub fn trim_below(&self, gen: u64) -> io::Result<u64> {
        self.log.trim_below(gen)
    }

    fn append(&self, m: &Manifest) -> Result<ETag, CommitError> {
        if m.volume() != self.volume {
            let (id, other) = (self.volume, m.volume());
            let text = format!("a manifest of volume {other} is not stored under vol/{id}");
            return Err(CommitError::Io(bad(&text)));
        }
        m.validate().map_err(|e| CommitError::Io(bad(&e)))?;
        let bytes = m.try_encode()?;
        match self.log.append(m.generation, &bytes) {
            Ok(tag) => {
                self.appended.store(bytes.len() as u64, Relaxed);
                Ok(tag)
            }
            Err(CasError::Exists) => Err(CommitError::Fenced),
            Err(CasError::Io(e)) => Err(CommitError::Io(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segtable::testing::{at_epoch, in_cpack, merge, new_pack, table, NoPages};
    use crate::segtable::{Change, Object, ObjectName};
    use crate::MemObjectStore;

    thread_local! {
        /// Lowered by tests, which cannot fill a section of 4 GiB.
        static MAX_SECTION: std::cell::Cell<usize> = const { std::cell::Cell::new(u32::MAX as usize) };
    }

    pub(super) fn max_section() -> usize {
        MAX_SECTION.get()
    }

    #[test]
    fn a_section_that_does_not_fit_is_an_error() {
        assert_eq!(section_len(TAG_CORE, 0).unwrap(), 0);
        let most = u32::MAX as usize;
        assert_eq!(section_len(TAG_CORE, most).unwrap(), u32::MAX);
        let e = section_len(TAG_DEFERRED_FREE, most + 1).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidInput);
        assert!(e.to_string().contains("4294967296 bytes"), "{e}");
    }

    /// Such a manifest must not reach the store: it would be the head, and
    /// nobody could read it.
    #[test]
    fn an_oversized_manifest_is_not_committed() {
        let store = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("r", VolumeId([9; 16])).unwrap();
        let log = ManifestLog::in_bucket(store.clone(), &keys);
        let first = Manifest::genesis(VolumeId([9; 16]), "node-a", 1 << 30);
        log.create(&first).unwrap();
        let before = store.object_keys();
        let mut next = first.next();
        next.next_block = 1000;
        next.deferred_free[0] = (0..400).map(|i| 2 * i..2 * i + 1).collect();
        MAX_SECTION.set(500);
        let r = log.commit(&first, &next);
        assert!(
            matches!(&r, Err(CommitError::Io(e)) if e.kind() == io::ErrorKind::InvalidInput),
            "{r:?}"
        );
        assert_eq!(store.object_keys(), before);
        assert_eq!(log.head(0).unwrap().unwrap(), first);
        MAX_SECTION.set(u32::MAX as usize);
        log.commit(&first, &next).unwrap();
        assert_eq!(log.head(0).unwrap().unwrap(), next);
    }

    /// Segments 0 (moved, 12 live blocks), 3 (510), 9 (1) and the dead one
    /// 4. The list has a move and freed blocks, the rest is in a page.
    fn some_table() -> TableRoot {
        let segments = [
            (0, at_epoch(1), 512, 12),
            (3, at_epoch(1), 512, 512),
            (4, at_epoch(2), 9, 0),
            (9, at_epoch(3), 1, 1),
        ];
        let mut t = merge(&table(512, &segments), &NoPages, 3, 40).root;
        let at = in_cpack(0, 3, 39, 50_000);
        new_pack(&mut t, &at);
        let (segno, held) = (0, 12);
        t.record(Change::Move { segno, at, held }).unwrap();
        let (block, len) = (3 * 512 + 8, 2);
        t.record(Change::Free { block, len }).unwrap();
        let replaced = Object::Segment { segno: 1, epoch: 1 };
        t.retire(replaced, 41, 1_700_000_002).unwrap();
        t
    }

    fn full() -> Manifest {
        let mut m = Manifest::genesis(VolumeId([9; 16]), "node-a", 1 << 30);
        m.generation = 42;
        m.epoch = 3;
        m.session = 0x0123_4567_89ab_cdef;
        m.roots.inodes = TreeRoot {
            block: 100,
            gen: 2,
            len: 50,
            live_nodes: 4,
        };
        m.roots.dirs = TreeRoot {
            block: 101,
            gen: 1,
            len: 20,
            live_nodes: 2,
        };
        m.roots.extents = TreeRoot {
            block: 102,
            gen: 7,
            len: 900,
            live_nodes: 30,
        };
        m.roots.snaps = TreeRoot {
            block: 103,
            gen: 1,
            len: 1,
            live_nodes: 1,
        };
        m.next_inode = 77;
        m.next_snap = 2;
        (m.snaps.newest, m.snaps.boundary) = (1, 1536);
        m.next_block = 5000;
        m.table = Arc::new(some_table());
        m.copy_from = 39;
        m.old_epochs = vec![
            OldEpoch {
                epoch: 1,
                first_segno: 4,
                copy_from: 0,
                last_gen: 16,
                ended_secs: 1_700_000_000,
                searched: true,
            },
            OldEpoch {
                epoch: 2,
                first_segno: 8,
                copy_from: 17,
                last_gen: 30,
                ended_secs: 1_700_000_100,
                searched: false,
            },
        ];
        m.deferred_free = [vec![1..4], vec![9..10]];
        m.ts_high_water_ns = 1_700_000_000_000_000_000;
        m.change_counter = 12345;
        m.blocks_in_use = 523;
        m.quota_usage = vec![(0, 10), (1000, 513)];
        m.successor = Some("node-b".into());
        m
    }

    #[test]
    fn roundtrip() {
        for m in [Manifest::genesis(VolumeId([1; 16]), "n", 10), full()] {
            assert_eq!(Manifest::decode(&m.encode()).unwrap(), m);
        }
    }

    /// Volumes with the first four trees only are stored as they were before
    /// a manifest could have more, but for the version, the section about the
    /// snapshots, and the name of the volume after the owner.
    #[test]
    fn more_roots_change_nothing_for_others() {
        let genesis = Manifest::genesis(VolumeId([1; 16]), "n", 10);
        for (m, name, len, sum) in [
            (genesis, "v", 335, 0xfa72_0873),
            (full(), "vol-7", 546, 0xefb9_6a77),
        ] {
            let raw = m.encode();
            assert_eq!(raw.len() + 4 + name.len(), len + 25);
            let before = |tag, p: &[u8]| match tag {
                TAG_SNAPSHOTS => None,
                TAG_OWNER => {
                    let (owner, session) = p.split_at(p.len() - 8);
                    let mut w = W(owner.to_vec());
                    w.str(name);
                    w.bytes(session);
                    Some(w.0)
                }
                _ => Some(p.to_vec()),
            };
            let mut raw = map_sections(&raw, before);
            assert_eq!(raw[8], MANIFEST_VERSION as u8);
            raw[8] = 1;
            assert_eq!((raw.len(), checksum(&raw)), (len, sum));
        }
    }

    fn with_more(ids: &[TreeId]) -> Manifest {
        let mut m = full();
        let root = |&id| {
            let root = TreeRoot {
                block: 1000 + id as u64,
                gen: 3,
                len: 8,
                live_nodes: 2,
            };
            (id, root)
        };
        m.roots.more = ids.iter().map(root).collect();
        m
    }

    #[test]
    fn unknown_trees_can_be_read_only() {
        let m = with_more(&[tree::DEAD, 900]);
        let raw = m.encode();
        let got = Manifest::decode(&raw).unwrap();
        assert!(!got.writable);
        let writable = true;
        assert_eq!(Manifest { writable, ..got }, m);

        // Another version of the section: its content is not looked at.
        let other = |tag, p: &[u8]| match tag {
            TAG_MORE_ROOTS => Some(b"\x02\0?".to_vec()),
            _ => Some(p.to_vec()),
        };
        let got = Manifest::decode(&map_sections(&raw, other)).unwrap();
        assert!(!got.writable && got.roots.more.is_empty());

        for ids in [&[tree::SNAPS][..], &[0], &[6, 5], &[5, 5]] {
            let e = Manifest::decode(&with_more(ids).encode()).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{ids:?}");
        }
        for by in [-1, 1] {
            let resize = |tag, p: &[u8]| {
                let mut p = p.to_vec();
                if tag == TAG_MORE_ROOTS {
                    p.resize(p.len().saturating_add_signed(by), 0);
                }
                Some(p)
            };
            let e = Manifest::decode(&map_sections(&raw, resize)).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{by} bytes");
        }
    }

    /// A wrong answer about the snapshots would free their blocks.
    #[test]
    fn what_an_open_knows_of_the_snapshots_is_checked() {
        let mut m = with_more(&[tree::DEAD]);
        m.snaps.work = true;
        let raw = m.encode();
        assert_eq!(Manifest::decode(&raw).unwrap(), m);
        assert_eq!(m.takeover("node-c").snaps, m.snaps);
        let head = |newest, boundary, work| SnapHead {
            newest,
            boundary,
            work,
        };
        m.snaps = head(0, 0, true);
        m.validate().unwrap();
        for wrong in [
            head(1, 0, false),
            head(0, 512, false),
            head(1, 5001, false),
            head(2, 1536, false),
        ] {
            m.snaps = wrong;
            assert!(Manifest::decode(&m.encode()).is_err(), "{wrong:?}");
        }
        let mut none = full();
        none.roots.snaps.len = 0;
        assert!(none.validate().is_err());
        // Work without a tree that says which, and with an empty one.
        let mut m = full();
        m.snaps.work = true;
        assert!(m.validate().is_err());
        let mut m = with_more(&[tree::DEAD]);
        m.snaps.work = true;
        m.roots.more[0].1.len = 0;
        assert!(m.validate().is_err());

        let with = |bytes: Option<&[u8]>| {
            Manifest::decode(&map_sections(&raw, |tag, p| match tag {
                TAG_SNAPSHOTS => bytes.map(|b| b.to_vec()),
                _ => Some(p.to_vec()),
            }))
        };
        let good = [&[1, 0, 1][..], &[0; 8], &[6], &[0; 6], &[1]].concat();
        assert_eq!(with(Some(&good)).unwrap().snaps, head(1, 1536, true));
        for len in 0..good.len() {
            assert!(with(Some(&good[..len])).is_err(), "{len} bytes");
        }
        let longer = [&good[..], &[0]].concat();
        let other = [&good[..18], &[2]].concat();
        for bytes in [longer, other] {
            assert!(with(Some(&bytes)).is_err(), "{bytes:?}");
        }
        let missing = with(None).unwrap_err().to_string();
        assert!(missing.contains("older test build"), "{missing}");
        // A form that this build does not know can be read, not replaced.
        let got = with(Some(b"\x02\0?")).unwrap();
        assert!(!got.writable && got.snaps == SnapHead::default());
    }

    #[test]
    fn every_corruption_is_rejected() {
        let raw = full().encode();
        // Flipping any single bit, or truncating anywhere, never
        // decodes to a manifest (header, checksum or body all covered).
        for i in 0..raw.len() {
            for bit in [0, 7] {
                let mut bad = raw.clone();
                bad[i] ^= 1 << bit;
                assert!(Manifest::decode(&bad).is_err(), "bit {bit} of byte {i}");
            }
        }
        for len in 0..raw.len() {
            assert!(Manifest::decode(&raw[..len]).is_err(), "truncated to {len}");
        }
    }

    /// Append a section to an encoded manifest and fix up the header.
    fn with_extra_section(raw: &[u8], tag: u16, payload: &[u8]) -> Vec<u8> {
        let mut body = raw[HEADER_LEN..].to_vec();
        body.extend_from_slice(&tag.to_le_bytes());
        body.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        body.extend_from_slice(payload);
        let mut out = raw[..16].to_vec();
        out.extend_from_slice(&(body.len() as u64).to_le_bytes());
        out.extend_from_slice(&checksum(&body).to_le_bytes());
        out.extend_from_slice(&body);
        out
    }

    #[test]
    fn unknown_sections_follow_their_class() {
        let raw = full().encode();
        let plain = Manifest::decode(&with_extra_section(&raw, 0x0100, b"xyz")).unwrap();
        assert!(plain.writable);
        let w =
            Manifest::decode(&with_extra_section(&raw, 0x0100 | TAG_WRITE_CRITICAL, b"")).unwrap();
        assert!(!w.writable);
        assert!(
            Manifest::decode(&with_extra_section(&raw, 0x0100 | TAG_READ_CRITICAL, b"")).is_err()
        );
        // A known section twice is corruption.
        assert!(Manifest::decode(&with_extra_section(&raw, TAG_SUCCESSOR, b"\0\0\0\0")).is_err());
    }

    #[test]
    fn validate_rejects_inconsistent_manifests() {
        let mut m = full();
        m.blocks_in_use += 1;
        assert!(m.validate().is_err(), "the table has fewer live blocks");
        for (blocks, table_for) in [(0, 512), (513, 512), (256, 512), (512, 256)] {
            let mut m = Manifest::genesis(VolumeId([1; 16]), "n", 10);
            m.validate().unwrap();
            m.segment_blocks = blocks;
            m.table = Arc::new(TableRoot::new(table_for, 0));
            assert!(m.validate().is_err(), "{blocks} blocks per segment");
        }
        let mut m = full();
        m.owner = "bad/owner".into();
        assert!(m.validate().is_err());
        let mut m = full();
        m.old_epochs.reverse();
        assert!(m.validate().is_err());
        let mut m = full();
        m.old_epochs[1].epoch = m.epoch;
        assert!(m.validate().is_err());
        let mut m = full();
        m.copy_from = m.generation + 1;
        assert!(m.validate().is_err());
        let mut m = full();
        m.old_epochs[0].last_gen = m.generation;
        assert!(m.validate().is_err());
        let mut m = full();
        m.old_epochs[1].copy_from = m.old_epochs[1].last_gen + 1;
        assert!(m.validate().is_err());
    }

    #[test]
    fn a_takeover_keeps_the_newest_old_epochs() {
        let mut m = full(); // epoch 1 is searched once, epoch 2 is not
        for _ in 0..MAX_OLD_EPOCHS {
            m = m.takeover("node-c");
            m.validate().unwrap();
        }
        let epochs: Vec<u64> = m.old_epochs.iter().map(|o| o.epoch).collect();
        assert_eq!(epochs.len(), MAX_OLD_EPOCHS);
        // The searched one went first, then the oldest.
        assert_eq!((epochs[0], epochs[63]), (3, m.epoch - 1));
        m.old_epochs[9].searched = true;
        let next = m.takeover("node-d");
        assert_eq!(next.old_epochs[0], m.old_epochs[0]);
        assert!(next.old_epochs.iter().all(|o| !o.searched));
    }

    #[test]
    fn takeover_takes_new_epoch_at_segment_boundary() {
        let m = full(); // next_block 5000 = segment 9, offset 392
        let t = m.takeover("node-c");
        assert_eq!(t.generation, 43);
        assert_eq!(t.epoch, 4);
        assert_eq!((t.owner.as_str(), t.session), ("node-c", 0));
        assert_eq!(m.takeover_by("node-c", 7).session, 7);
        assert_eq!(t.next_block, 10 * 512);
        assert_eq!(t.successor, None);
        assert_eq!(t.roots, m.roots);
        t.validate().unwrap();
        t.check_follows(&m).unwrap();
        // The owner before handed it off and gave out no more numbers.
        let numbers = |m: &Manifest| (m.next_inode, m.next_snap);
        assert_eq!(m.successor.as_deref(), Some("node-b"));
        assert_eq!(numbers(&t), numbers(&m));
        assert_eq!(t.table, m.table);
        // What epoch 3 may have left is searched from its boundary on.
        assert_eq!(t.old_epochs[..2], m.old_epochs);
        assert_eq!(
            t.old_epochs[2],
            OldEpoch {
                epoch: 3,
                first_segno: 10,
                copy_from: 39,
                last_gen: 42,
                ended_secs: t.old_epochs[2].ended_secs,
                searched: false,
            }
        );
        assert_eq!(t.copy_from, 43);
        let tt = t.takeover("node-d");
        assert_eq!(tt.next_block, t.next_block);
        let skipped = (t.next_inode + INODE_STEP, t.next_snap + SNAP_STEP);
        assert_eq!(numbers(&tt), skipped);
        tt.validate().unwrap();
        // Epoch 4 may still have uploaded something.
        assert_eq!(
            tt.old_epochs[3],
            OldEpoch {
                epoch: 4,
                first_segno: 10,
                copy_from: 43,
                last_gen: 43,
                ended_secs: tt.old_epochs[3].ended_secs,
                searched: false,
            }
        );
        assert_eq!(tt.copy_from, 44);
    }

    /// `raw` with each section replaced by what `f` returns for it.
    fn map_sections(raw: &[u8], f: impl Fn(u16, &[u8]) -> Option<Vec<u8>>) -> Vec<u8> {
        let body = &raw[HEADER_LEN..];
        let (mut at, mut new) = (0, Vec::new());
        while at < body.len() {
            let tag = u16::from_le_bytes(body[at..at + 2].try_into().unwrap());
            let len = u32::from_le_bytes(body[at + 2..at + 6].try_into().unwrap()) as usize;
            if let Some(payload) = f(tag, &body[at + 6..at + 6 + len]) {
                section(&mut new, tag, W(payload)).unwrap();
            }
            at += 6 + len;
        }
        let mut out = raw[..16].to_vec();
        out.extend_from_slice(&(new.len() as u64).to_le_bytes());
        out.extend_from_slice(&checksum(&new).to_le_bytes());
        out.extend_from_slice(&new);
        out
    }

    #[test]
    fn a_manifest_without_a_session_is_refused() {
        let raw = full().encode();
        assert_eq!(map_sections(&raw, |_, p| Some(p.to_vec())), raw);
        let cut = |by: usize| {
            let cut = |tag, p: &[u8]| {
                let len = p.len() - if tag == TAG_OWNER { by } else { 0 };
                Some(p[..len].to_vec())
            };
            Manifest::decode(&map_sections(&raw, cut)).unwrap_err()
        };
        assert!(cut(8).to_string().contains("truncated"));
        assert!(cut(3).to_string().contains("truncated"));
    }

    #[test]
    fn freed_blocks_are_ranges() {
        let mut m = full();
        let encoded = |m: &Manifest| {
            let mut w = W::default();
            m.deferred_free.iter().for_each(|q| w.ranges(q));
            w.0
        };
        assert_eq!(encoded(&m), [1, 1, 3, 1, 9, 1]);
        // A million blocks.
        m.next_block = 1 << 40;
        let range = |i: u64| (1 << 39) + i * 3000..(1 << 39) + i * 3000 + 500;
        m.deferred_free = [
            (0..2000).step_by(2).map(range).collect(),
            (0..2000).skip(1).step_by(2).map(range).collect(),
        ];
        let raw = m.encode();
        assert!(raw.len() < 20_000, "{} bytes", raw.len());
        assert_eq!(Manifest::decode(&raw).unwrap(), m);
        m.deferred_free = [vec![], vec![0..m.next_block]];
        assert_eq!(Manifest::decode(&m.encode()).unwrap(), m);

        let wrong: [[&[Range<u64>]; 2]; 7] = [
            [&[1..4, 4..5], &[]],
            [&[1..4, 3..5], &[]],
            [&[], &[6..7, 1..4]],
            [&[2..2], &[]],
            [&[1..4], &[3..4]],
            [&[1..9], &[2..3]],
            [&[], &[4999..5001]],
        ];
        for [newer, older] in wrong {
            let mut m = full();
            m.deferred_free = [newer.to_vec(), older.to_vec()];
            assert!(m.validate().is_err(), "{newer:?} {older:?}");
        }
    }

    /// One state has one encoding, and nothing else is taken.
    #[test]
    fn wrong_ranges_are_refused() {
        let raw = full().encode();
        let with = |bytes: &[u8]| {
            let section = [&DEFERRED_FREE_VERSION.to_le_bytes(), bytes].concat();
            Manifest::decode(&map_sections(&raw, |tag, p| match tag {
                TAG_DEFERRED_FREE => Some(section.clone()),
                _ => Some(p.to_vec()),
            }))
        };
        assert_eq!(with(&[1, 1, 3, 1, 9, 1]).unwrap(), full());
        // The first range may begin with block 0, and the queues may touch.
        let m = with(&[2, 0, 1, 1, 3, 1, 1, 1]).unwrap();
        assert_eq!(m.deferred_free, [vec![0..1, 2..5], vec![1..2]]);
        let high = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1];
        let wrong: [&[u8]; 14] = [
            &[],
            &[0],
            &[0, 0, 0],
            &[2, 1, 3, 0],
            &[1, 1, 0, 0],          // empty
            &[2, 1, 3, 0, 1, 0],    // touches the one before
            &[1, 0x81, 0, 3, 0],    // longer than needed
            &[0x80, 0, 0],          // likewise
            &[1, 1, 3, 1, 3, 1],    // in both queues
            &[1, 0x87, 0x27, 2, 0], // behind the last block
            &[200, 1, 1, 1],        // more ranges than bytes
            &[
                1, 1, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 2, 0,
            ], // 65 bits
            &[&[1, 1][..], &high, &[0]].concat(), // overflow
            &[&[2, 1, 1][..], &high, &[1, 0]].concat(),
        ];
        for bytes in wrong {
            let e = with(bytes).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{bytes:?}");
        }
        // A form that this build does not know can be read, not replaced.
        let newer = |tag, p: &[u8]| match tag {
            TAG_DEFERRED_FREE => Some(b"\x02\0?".to_vec()),
            _ => Some(p.to_vec()),
        };
        let got = Manifest::decode(&map_sections(&raw, newer)).unwrap();
        assert!(!got.writable && got.deferred_free == [vec![], vec![]]);
    }

    /// The names of objects have 32 bits for the epoch.
    #[test]
    fn epochs_end_at_32_bits() {
        let store = Arc::new(MemObjectStore::new());
        let log = ManifestLog::in_bucket(
            store.clone(),
            &VolumeKeys::new("r", VolumeId([9; 16])).unwrap(),
        );
        let mut m = Manifest::genesis(VolumeId([9; 16]), "node-a", 1 << 30);
        m.epoch = u32::MAX as u64;
        log.create(&m).unwrap();
        let e = log.take_over("node-b").unwrap_err();
        assert!(e.to_string().contains("above the highest"), "{e}");
        assert_eq!(log.head(0).unwrap().unwrap(), m, "nothing was sent");
        log.commit(&m, &m.next()).unwrap();
    }

    /// Written by commit 26e48c4, the last one before the segment table: a
    /// volume with a file and two owners.
    const NO_TABLE_YET: &str = "\
        636f776d667374310100000000000000af010000000000004f9c77ee0000000001805c000000030000000000\
        000002000000000000002179eb271c6024de4e82ce952c1dcca8030000000000000001000000000000000004\
        0000000000000002000000349b40d579f6183435138cd579f618000001000000000006000000000000000280\
        13000000020000006e3201000000760000000000000000038070000000000200000000000001000000020000\
        0000000000010000000000000001020000000000000100000003000000000000000100000000000000020000\
        0000000000010000000000000000000000010000000000000003000000000000000100000000000000000000\
        0001000000000000000480240000000200000000000000000000000100000000000000020000000000000002\
        0000000000000006401c00000002000000000000000000000004000000010000000000000002000000074018\
        0000000200000000000000000000000100000000000000000000000e40380000000300000000000000010000\
        00010000000000000002000000000000000100000000000000020000000000000092e2366b00000000000000\
        0009401000000001000000000000000100000000000000";

    #[test]
    fn an_old_manifest_is_refused() {
        let hex = NO_TABLE_YET.as_bytes().chunks(2);
        let digits = hex.map(|h| std::str::from_utf8(h).unwrap());
        let mut raw: Vec<u8> = (digits.map(|h| u8::from_str_radix(h, 16).unwrap())).collect();
        let said = |raw: &[u8]| Manifest::decode(raw).unwrap_err().to_string();
        for version in [1, 2] {
            raw[8] = version;
            let what = format!("manifest version {version} is of an earlier version of ChurnFS");
            assert!(said(&raw).contains(&what), "{}", said(&raw));
        }
        raw[8] = MANIFEST_VERSION as u8 + 1;
        assert!(said(&raw).contains("unsupported manifest version 4"));
        // Nor one of this version that looks like it.
        raw[8..12].copy_from_slice(&MANIFEST_VERSION.to_le_bytes());
        let raw = map_sections(&raw, |tag, p| {
            // The name of the volume came before the owner.
            let name = 4 + u32::from_le_bytes(p[..4].try_into().unwrap()) as usize;
            let from = if tag == TAG_OWNER { name } else { 0 };
            Some(p[from..].to_vec())
        });
        assert!(said(&raw).contains(NO_TABLE));
        // Neither with a table beside it, nor without the old sections.
        let table = TableRoot::new(512, 0).encode();
        let both = with_extra_section(&raw, TAG_TABLE, &table);
        assert!(said(&both).contains(NO_TABLE));
        let known = |tag, p: &[u8]| (!DROPPED_TAGS.contains(&tag)).then(|| p.to_vec());
        assert!(said(&map_sections(&raw, known)).contains(NO_TABLE));
        for tag in DROPPED_TAGS {
            let one = with_extra_section(&full().encode(), tag, b"");
            assert!(said(&one).contains(NO_TABLE), "section {tag:#x}");
        }
    }

    /// A manifest written before the section existed.
    #[test]
    fn housekeeping_section_may_be_missing() {
        let mut m = full();
        let raw = m.encode();
        let old = map_sections(&raw, |tag, p| (tag != TAG_HOUSEKEEPING).then(|| p.to_vec()));
        assert!(old.len() < raw.len());
        m.copy_from = 0;
        m.old_epochs.clear();
        assert_eq!(Manifest::decode(&old).unwrap(), m);
    }

    #[test]
    fn check_follows_catches_regressions() {
        let m = full();
        let mut n = m.next();
        n.check_follows(&m).unwrap();
        n.ts_high_water_ns -= 1;
        assert!(n.check_follows(&m).is_err());
        let mut n = m.next();
        n.change_counter = 0;
        assert!(n.check_follows(&m).is_err());
        let mut n = m.next();
        n.owner = "node-z".into();
        assert!(n.check_follows(&m).is_err(), "new owner needs a new epoch");
        let mut n = m.next();
        n.session += 1;
        assert!(n.check_follows(&m).is_err(), "so does a new process of it");
        let mut n = m.next();
        n.generation += 1;
        assert!(n.check_follows(&m).is_err());
    }

    #[test]
    fn a_table_does_not_go_back() {
        let mut m = Manifest::genesis(VolumeId([1; 16]), "n", 10);
        let table = Arc::make_mut(&mut m.table);
        let name = ObjectName {
            epoch: 1,
            gen: 1,
            n: 0,
        };
        let (no, len) = (0, 100);
        table.record(Change::Pack { no, name, len }).unwrap();
        m.next().check_follows(&m).unwrap();
        for first_own in [0, 1] {
            let mut n = m.next();
            n.table = Arc::new(TableRoot::new(512, first_own));
            assert!(n.check_follows(&m).is_err(), "{first_own}");
        }
    }

    /// Whoever reads a manifest under a key gets that one of that volume, or an
    /// error, and no other is ever written there.
    #[test]
    fn a_manifest_belongs_to_its_key() {
        let store = Arc::new(MemObjectStore::new());
        let keys = |n| VolumeKeys::new("r", VolumeId([n; 16])).unwrap();
        let log = |n| ManifestLog::in_bucket(store.clone(), &keys(n));
        let (ours, other) = (log(1), log(2));
        let first = Manifest::genesis(VolumeId([1; 16]), "n1", 1000);
        ours.create(&first).unwrap();
        ours.commit(&first, &first.next()).unwrap();
        let raw = store.get(&keys(1).manifest(1)).unwrap().unwrap();
        map_sections(&raw, |tag, p| {
            // No name of the volume is in it.
            assert!(tag != TAG_OWNER || *p == *b"\x02\0\0\0n1\0\0\0\0\0\0\0\0");
            None
        });

        // Not written.
        let before = store.object_keys();
        let Err(CommitError::Io(e)) = other.create(&first) else {
            panic!("stored under another volume");
        };
        assert!(
            e.to_string().contains("is not stored under vol/0202"),
            "{e}"
        );
        assert_eq!(store.object_keys(), before);

        // Nor read, however it came there.
        let said = |r: io::Result<Option<u64>>| r.unwrap_err().to_string();
        let reads = |log: &ManifestLog, gen| {
            [
                said(log.head(0).map(|m| m.map(|m| m.generation))),
                said(log.get(gen).map(|m| m.map(|m| m.generation))),
                said(log.get_tagged(gen).map(|m| m.map(|(m, _)| m.generation))),
            ]
        };
        store.put(&keys(2).manifest(1), raw.clone()).unwrap();
        let (one, two) = (VolumeId([1; 16]), VolumeId([2; 16]));
        let want = format!("manifest 1 under vol/{two} is of volume {one}");
        assert!(reads(&other, 1).iter().all(|e| *e == want), "{want}");
        assert!(matches!(other.take_over("n2"), Err(CommitError::Io(_))));
        // One of our own under the next generation.
        store.put(&keys(1).manifest(3), raw).unwrap();
        let want = "manifest object 3 holds generation 1";
        assert!(reads(&ours, 3).iter().all(|e| e == want), "{want}");
        assert!(ours.take_over_at("n2", 0, 3).is_err());
        assert!(other.get(2).unwrap().is_none() && ours.get(4).unwrap().is_none());
    }

    #[test]
    fn log_commit_and_fence() {
        let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("r", VolumeId([1; 16])).unwrap();
        let log = ManifestLog::in_bucket(bucket.clone(), &keys);
        assert!(log.head(0).unwrap().is_none());
        assert!(matches!(log.take_over("n1"), Err(CommitError::Io(_))));

        let g1 = Manifest::genesis(VolumeId([1; 16]), "n1", 1000);
        log.create(&g1).unwrap();
        assert!(
            matches!(log.create(&g1.clone()), Ok(())),
            "same bytes: own retry"
        );
        let other = Manifest::genesis(VolumeId([1; 16]), "n2", 1000);
        assert!(matches!(log.create(&other), Err(CommitError::Fenced)));

        let mut g2 = g1.next();
        g2.next_inode += 1;
        log.commit(&g1, &g2).unwrap();
        assert_eq!(log.head(0).unwrap().unwrap(), g2);

        // n2 takes over; n1's next commit is fenced.
        let t = log.take_over("n2").unwrap();
        assert_eq!((t.generation, t.epoch), (3, 2));
        let g3 = g2.next();
        assert!(matches!(log.commit(&g2, &g3), Err(CommitError::Fenced)));
        assert_eq!(log.head(0).unwrap().unwrap().owner, "n2");
        assert_eq!(log.get(2).unwrap().unwrap(), g2);
    }
}
