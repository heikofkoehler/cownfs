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
//!   correctly without it, e.g. a segment override table).
//! - [`TAG_WRITE_CRITICAL`]: decode for reading, but refuse to write
//!   the next manifest ([`Manifest::writable`] is false), because a
//!   writer would drop the section.
//!
//! Other unknown sections are skipped.

use std::io;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

use churnfs_core::checksum::checksum;
use churnfs_core::volume::{now_nanos, tree, TreeId, CHANGE_STEP, TREES};

use crate::bucket::ETag;
use crate::caslog::{CasError, CasLog, EntryTag};
use crate::keys::{validate_id, VolumeKeys};
use crate::Bucket;

pub const MANIFEST_MAGIC: u64 = u64::from_le_bytes(*b"cowmfst1");
pub const MANIFEST_VERSION: u32 = 1;
const HEADER_LEN: usize = 32;

/// Unknown section with this bit: the manifest cannot be read.
pub const TAG_READ_CRITICAL: u16 = 0x8000;
/// Unknown section with this bit: readable, but not a base for commits.
pub const TAG_WRITE_CRITICAL: u16 = 0x4000;

const TAG_CORE: u16 = 1 | TAG_READ_CRITICAL;
const TAG_OWNER: u16 = 2 | TAG_READ_CRITICAL;
const TAG_ROOTS: u16 = 3 | TAG_READ_CRITICAL;
const TAG_EPOCHS: u16 = 4 | TAG_READ_CRITICAL;
const TAG_OVERRIDES: u16 = 5 | TAG_READ_CRITICAL;
const TAG_SEG_LIVE: u16 = 6 | TAG_WRITE_CRITICAL;
const TAG_DEFERRED_FREE: u16 = 7 | TAG_WRITE_CRITICAL;
const TAG_GC_INTENT: u16 = 8 | TAG_WRITE_CRITICAL;
const TAG_QUOTA: u16 = 9 | TAG_WRITE_CRITICAL;
const TAG_SUCCESSOR: u16 = 10 | TAG_WRITE_CRITICAL;
const TAG_DEAD_SEGMENTS: u16 = 11 | TAG_WRITE_CRITICAL;
const TAG_RETIRED: u16 = 12 | TAG_WRITE_CRITICAL;
const TAG_COMPACTED: u16 = 13 | TAG_WRITE_CRITICAL;
const TAG_HOUSEKEEPING: u16 = 14 | TAG_WRITE_CRITICAL;
const TAG_MORE_ROOTS: u16 = 15 | TAG_WRITE_CRITICAL;

const MORE_ROOTS_VERSION: u16 = 1;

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

/// Segments from `first_segno` up to the next range's start were
/// written under ownership epoch `epoch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochRange {
    pub first_segno: u64,
    pub epoch: u64,
}

/// Segment `segno` has been rewritten (compacted) to object `key`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegOverride {
    pub segno: u64,
    pub key: String,
}

/// Objects the owner has committed to delete, and the generation in
/// which that decision was committed (see "Readers and garbage
/// collection"). A restarted owner resumes the list.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcIntent {
    pub decided_gen: u64,
    pub keys: Vec<String>,
}

/// A segment with no live blocks, waiting for its deletion to become
/// safe (see [`crate::gc`]). `died_gen` is the first generation whose
/// manifest has no live block in it; older generations may still
/// reference it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeadSegment {
    pub segno: u64,
    pub died_gen: u64,
    /// Wall-clock seconds when it died (for the GC delay).
    pub died_secs: u64,
}

/// An object superseded by compaction: older generations may still
/// read it, so it goes through the same GC rule as a dead segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetiredKey {
    pub key: String,
    /// The first generation that no longer references it.
    pub retired_gen: u64,
    pub retired_secs: u64,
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
    pub volume_id: String,
    pub uuid: [u8; 16],
    // --- trees and allocators
    pub roots: Roots,
    pub next_inode: u64,
    pub next_snap: u64,
    /// Bump allocator: the next unused block number. Never decreases.
    pub next_block: u64,
    pub segment_blocks: u32,
    /// Sorted by `first_segno`, strictly increasing; epochs never decrease.
    pub epoch_ranges: Vec<EpochRange>,
    /// (segno, live blocks); segments not listed have none.
    pub seg_live: Vec<(u64, u32)>,
    /// Sorted by segno, unique.
    pub overrides: Vec<SegOverride>,
    /// Two-generation deferred-free queue (R3): `[0]` freed in this
    /// generation, `[1]` in the previous one.
    pub deferred_free: [Vec<u64>; 2],
    pub gc_intent: GcIntent,
    /// Sorted by segno, unique; none of them has live blocks.
    pub dead_segments: Vec<DeadSegment>,
    /// Objects replaced by compaction, waiting for GC.
    pub retired: Vec<RetiredKey>,
    /// (segno, blocks) of each compacted copy an override names: how
    /// many blocks it holds, so a copy is compacted again only once
    /// enough of those died. Sorted by segno, unique.
    pub compacted: Vec<(u64, u32)>,
    /// Every copy that this epoch uploaded from a generation below this one
    /// is an override, retired, in the deletion list, or deleted.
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

impl Manifest {
    /// Generation 1 of a fresh volume, owned by `owner` with epoch 1.
    pub fn genesis(volume_id: &str, owner: &str, uuid: [u8; 16], logical_size_blocks: u64) -> Self {
        Self {
            generation: 1,
            epoch: 1,
            owner: owner.to_string(),
            session: 0,
            volume_id: volume_id.to_string(),
            uuid,
            roots: Roots::default(),
            next_inode: 0,
            next_snap: 0,
            next_block: 0,
            segment_blocks: DEFAULT_SEGMENT_BLOCKS,
            epoch_ranges: vec![EpochRange {
                first_segno: 0,
                epoch: 1,
            }],
            seg_live: Vec::new(),
            overrides: Vec::new(),
            deferred_free: [Vec::new(), Vec::new()],
            gc_intent: GcIntent::default(),
            dead_segments: Vec::new(),
            retired: Vec::new(),
            compacted: Vec::new(),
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
        match m.epoch_ranges.last_mut() {
            Some(last) if last.first_segno == first_segno => last.epoch = m.epoch,
            _ => m.epoch_ranges.push(EpochRange {
                first_segno,
                epoch: m.epoch,
            }),
        }
        m
    }

    /// The epoch segment `segno` was written under.
    pub fn epoch_of_segment(&self, segno: u64) -> Option<u64> {
        let i = self
            .epoch_ranges
            .partition_point(|r| r.first_segno <= segno);
        i.checked_sub(1).map(|i| self.epoch_ranges[i].epoch)
    }

    /// The object key holding segment `segno`: an override if the
    /// segment was compacted, else the key derived from its epoch.
    pub fn segment_key(&self, keys: &VolumeKeys, segno: u64) -> Option<String> {
        if let Ok(i) = self.overrides.binary_search_by_key(&segno, |o| o.segno) {
            return Some(self.overrides[i].key.clone());
        }
        self.epoch_of_segment(segno)
            .map(|epoch| keys.segment(epoch, segno))
    }

    /// Check the invariants a single manifest must hold.
    pub fn validate(&self) -> Result<(), String> {
        validate_id("owner", &self.owner).map_err(|e| e.to_string())?;
        validate_id("volume id", &self.volume_id).map_err(|e| e.to_string())?;
        if let Some(s) = &self.successor {
            validate_id("successor", s).map_err(|e| e.to_string())?;
        }
        if self.segment_blocks == 0 {
            return Err("segment_blocks is 0".into());
        }
        if self.epoch == 0 {
            return Err("epoch is 0".into());
        }
        let ranges = &self.epoch_ranges;
        if ranges.first().map(|r| r.first_segno) != Some(0) {
            return Err("epoch ranges must start at segment 0".into());
        }
        for w in ranges.windows(2) {
            if w[1].first_segno <= w[0].first_segno || w[1].epoch < w[0].epoch {
                return Err(format!("epoch ranges out of order at {:?}", w[1]));
            }
        }
        let last = ranges.last().unwrap();
        if last.epoch != self.epoch {
            return Err("newest epoch range is not the manifest's epoch".into());
        }
        if last.first_segno.saturating_mul(self.segment_blocks as u64) > self.next_block {
            return Err("newest epoch range starts past next_block".into());
        }
        for w in self.overrides.windows(2) {
            if w[1].segno <= w[0].segno {
                return Err(format!("override table out of order at {}", w[1].segno));
            }
        }
        // The first four have their own fields.
        let mut before = tree::SNAPS;
        for &(id, _) in &self.roots.more {
            if id <= before {
                return Err(format!("root of tree {id} out of order"));
            }
            before = id;
        }
        for w in self.seg_live.windows(2) {
            if w[1].0 <= w[0].0 {
                return Err(format!("segment live counts out of order at {}", w[1].0));
            }
        }
        for w in self.dead_segments.windows(2) {
            if w[1].segno <= w[0].segno {
                return Err(format!("dead segments out of order at {}", w[1].segno));
            }
        }
        for w in self.compacted.windows(2) {
            if w[1].0 <= w[0].0 {
                return Err(format!("compacted copies out of order at {}", w[1].0));
            }
        }
        for &(segno, _) in &self.compacted {
            if self
                .overrides
                .binary_search_by_key(&segno, |o| o.segno)
                .is_err()
            {
                return Err(format!("compacted segment {segno} has no override"));
            }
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
        for r in &self.retired {
            if r.retired_gen > self.generation {
                return Err(format!("{} retired in a future generation", r.key));
            }
            if self.overrides.iter().any(|o| o.key == r.key) {
                return Err(format!("{} is retired but still an override", r.key));
            }
        }
        for d in &self.dead_segments {
            if d.died_gen > self.generation {
                return Err(format!("segment {} died in a future generation", d.segno));
            }
            if self
                .seg_live
                .binary_search_by_key(&d.segno, |l| l.0)
                .is_ok()
            {
                return Err(format!("dead segment {} has live blocks", d.segno));
            }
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
        if self.volume_id != prev.volume_id || self.uuid != prev.uuid {
            return Err("volume identity changed".into());
        }
        if self.segment_blocks != prev.segment_blocks {
            return Err("segment size changed".into());
        }
        let monotonic = [
            ("epoch", prev.epoch, self.epoch),
            ("next_block", prev.next_block, self.next_block),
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
        s.str(&self.volume_id);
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

        let mut s = W::default();
        s.u32(self.epoch_ranges.len() as u32);
        for r in &self.epoch_ranges {
            s.u64(r.first_segno);
            s.u64(r.epoch);
        }
        section(&mut body, TAG_EPOCHS, s)?;

        if !self.overrides.is_empty() {
            let mut s = W::default();
            s.u32(self.overrides.len() as u32);
            for o in &self.overrides {
                s.u64(o.segno);
                s.str(&o.key);
            }
            section(&mut body, TAG_OVERRIDES, s)?;
        }

        let mut s = W::default();
        s.u32(self.seg_live.len() as u32);
        for &(segno, live) in &self.seg_live {
            s.u64(segno);
            s.u32(live);
        }
        section(&mut body, TAG_SEG_LIVE, s)?;

        let mut s = W::default();
        for q in &self.deferred_free {
            s.u64s(q);
        }
        section(&mut body, TAG_DEFERRED_FREE, s)?;

        if !self.gc_intent.keys.is_empty() {
            let mut s = W::default();
            s.u64(self.gc_intent.decided_gen);
            s.u32(self.gc_intent.keys.len() as u32);
            for k in &self.gc_intent.keys {
                s.str(k);
            }
            section(&mut body, TAG_GC_INTENT, s)?;
        }

        if !self.dead_segments.is_empty() {
            let mut s = W::default();
            s.u32(self.dead_segments.len() as u32);
            for d in &self.dead_segments {
                s.u64(d.segno);
                s.u64(d.died_gen);
                s.u64(d.died_secs);
            }
            section(&mut body, TAG_DEAD_SEGMENTS, s)?;
        }

        if !self.retired.is_empty() {
            let mut s = W::default();
            s.u32(self.retired.len() as u32);
            for r in &self.retired {
                s.str(&r.key);
                s.u64(r.retired_gen);
                s.u64(r.retired_secs);
            }
            section(&mut body, TAG_RETIRED, s)?;
        }

        if !self.compacted.is_empty() {
            let mut s = W::default();
            s.u32(self.compacted.len() as u32);
            for &(segno, blocks) in &self.compacted {
                s.u64(segno);
                s.u32(blocks);
            }
            section(&mut body, TAG_COMPACTED, s)?;
        }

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
            return Err(bad(&format!("unsupported manifest version {version}")));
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

        let mut m = Manifest::genesis("x", "x", [0; 16], 0);
        m.epoch_ranges.clear();
        let (mut core, mut owner, mut roots, mut epochs) = (false, false, false, false);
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
                    m.volume_id = s.str()?;
                    if s.is_empty() {
                        return Err(bad("manifest of an older build without a session; \
                             create the volume again"));
                    }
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
                TAG_EPOCHS => {
                    let n = s.count(16)?;
                    for _ in 0..n {
                        m.epoch_ranges.push(EpochRange {
                            first_segno: s.u64()?,
                            epoch: s.u64()?,
                        });
                    }
                    epochs = true;
                }
                TAG_OVERRIDES => {
                    let n = s.count(12)?;
                    for _ in 0..n {
                        m.overrides.push(SegOverride {
                            segno: s.u64()?,
                            key: s.str()?,
                        });
                    }
                }
                TAG_SEG_LIVE => {
                    let n = s.count(12)?;
                    for _ in 0..n {
                        m.seg_live.push((s.u64()?, s.u32()?));
                    }
                }
                TAG_DEFERRED_FREE => {
                    m.deferred_free = [s.u64s()?, s.u64s()?];
                }
                TAG_GC_INTENT => {
                    m.gc_intent.decided_gen = s.u64()?;
                    let n = s.count(4)?;
                    for _ in 0..n {
                        m.gc_intent.keys.push(s.str()?);
                    }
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
                TAG_RETIRED => {
                    let n = s.count(20)?;
                    for _ in 0..n {
                        m.retired.push(RetiredKey {
                            key: s.str()?,
                            retired_gen: s.u64()?,
                            retired_secs: s.u64()?,
                        });
                    }
                }
                TAG_COMPACTED => {
                    let n = s.count(12)?;
                    for _ in 0..n {
                        m.compacted.push((s.u64()?, s.u32()?));
                    }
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
                TAG_DEAD_SEGMENTS => {
                    let n = s.count(24)?;
                    for _ in 0..n {
                        m.dead_segments.push(DeadSegment {
                            segno: s.u64()?,
                            died_gen: s.u64()?,
                            died_secs: s.u64()?,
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
        if !(core && owner && roots && epochs) {
            return Err(bad("manifest is missing a required section"));
        }
        m.validate().map_err(|e| bad(&e))?;
        Ok(m)
    }
}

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
    fn u64s(&mut self, v: &[u64]) {
        self.u32(v.len() as u32);
        for &x in v {
            self.u64(x);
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
    fn u64s(&mut self) -> io::Result<Vec<u64>> {
        let n = self.count(8)?;
        (0..n).map(|_| self.u64()).collect()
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
pub struct ManifestLog {
    log: Box<dyn CasLog>,
    /// Size of the last manifest appended here, for the metrics.
    appended: AtomicU64,
}

impl ManifestLog {
    pub fn new(log: Box<dyn CasLog>) -> Self {
        Self {
            log,
            appended: AtomicU64::new(0),
        }
    }

    /// Size in bytes of the last manifest this node put in the log.
    pub(crate) fn appended_bytes(&self) -> u64 {
        self.appended.load(Relaxed)
    }

    /// [`ManifestLog::in_bucket`] for checks that need an answer in time:
    /// with the logs in etcd each step of a call takes at most `limit`. In
    /// the bucket the limits of `bucket` hold.
    pub(crate) fn in_bucket_within(
        bucket: Arc<dyn Bucket>,
        keys: &VolumeKeys,
        limit: std::time::Duration,
    ) -> Self {
        Self::new(crate::etcd::open_log_within(
            bucket,
            &keys.manifest_dir(),
            Some(limit),
        ))
    }

    /// The manifest log of `keys`' volume, as objects in `bucket`.
    pub fn in_bucket(bucket: Arc<dyn Bucket>, keys: &VolumeKeys) -> Self {
        Self::new(crate::etcd::open_log(bucket, &keys.manifest_dir()))
    }

    /// The retained generations at or after `from`, ascending.
    pub fn generations(&self, from: u64) -> io::Result<Vec<u64>> {
        self.log.generations(from)
    }

    /// The newest manifest at or after generation `from`.
    pub fn head(&self, from: u64) -> io::Result<Option<Manifest>> {
        match self.log.head(from)? {
            None => Ok(None),
            Some((gen, bytes)) => {
                let m = Manifest::decode(&bytes)?;
                if m.generation != gen {
                    return Err(bad(&format!(
                        "manifest object {gen} holds generation {}",
                        m.generation
                    )));
                }
                Ok(Some(m))
            }
        }
    }

    pub fn get(&self, gen: u64) -> io::Result<Option<Manifest>> {
        self.log.get(gen)?.map(|b| Manifest::decode(&b)).transpose()
    }

    /// The ETag of generation `gen`, without reading it.
    pub(crate) fn tag(&self, gen: u64) -> io::Result<EntryTag> {
        self.log.tag(gen)
    }

    /// [`ManifestLog::get`] with the ETag, if the log has them.
    pub(crate) fn get_tagged(&self, gen: u64) -> io::Result<Option<(Manifest, Option<ETag>)>> {
        self.log
            .get_tagged(gen)?
            .map(|(b, tag)| Ok((Manifest::decode(&b)?, tag)))
            .transpose()
    }

    /// Create the volume: commit generation 1. Fails with `Fenced` if
    /// the volume already exists.
    pub fn create(&self, genesis: &Manifest) -> Result<(), CommitError> {
        self.create_tagged(genesis).map(drop)
    }

    /// [`ManifestLog::create`] that returns the ETag, if the log has them.
    pub(crate) fn create_tagged(&self, genesis: &Manifest) -> Result<Option<ETag>, CommitError> {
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

    /// [`ManifestLog::commit`] that returns the ETag of `next`, if the log
    /// has them.
    pub(crate) fn commit_tagged(
        &self,
        prev: &Manifest,
        next: &Manifest,
    ) -> Result<Option<ETag>, CommitError> {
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
    /// returns the ETag of the new manifest, if the log has them.
    pub(crate) fn take_over_tagged(
        &self,
        owner: &str,
        session: u64,
    ) -> Result<(Manifest, Option<ETag>), CommitError> {
        let head = self.head(0)?.ok_or_else(|| {
            CommitError::Io(io::Error::new(io::ErrorKind::NotFound, "no such volume"))
        })?;
        self.follow(&head, owner, session)
    }

    /// Take ownership from generation `gen` exactly: commit `gen + 1`
    /// naming the process `session` of `owner`. Fails with
    /// [`CommitError::Fenced`] if `gen` is no
    /// longer the head (someone else moved on since the caller looked).
    /// Returns the new manifest and its ETag, if the log has them.
    pub(crate) fn take_over_at(
        &self,
        owner: &str,
        session: u64,
        gen: u64,
    ) -> Result<(Manifest, Option<ETag>), CommitError> {
        let head = self.get(gen)?.ok_or(CommitError::Fenced)?;
        self.follow(&head, owner, session)
    }

    fn follow(
        &self,
        head: &Manifest,
        owner: &str,
        session: u64,
    ) -> Result<(Manifest, Option<ETag>), CommitError> {
        let next = head.takeover_by(owner, session);
        let etag = self.commit_tagged(head, &next)?;
        Ok((next, etag))
    }

    /// Delete manifests below generation `gen`, lowest first.
    pub fn trim_below(&self, gen: u64) -> io::Result<u64> {
        self.log.trim_below(gen)
    }

    fn append(&self, m: &Manifest) -> Result<Option<ETag>, CommitError> {
        m.validate().map_err(|e| CommitError::Io(bad(&e)))?;
        let bytes = m.try_encode()?;
        match self.log.append_tagged(m.generation, &bytes) {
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
        let keys = VolumeKeys::new("r", "vol-7").unwrap();
        let log = ManifestLog::in_bucket(store.clone(), &keys);
        let first = Manifest::genesis("vol-7", "node-a", [9; 16], 1 << 30);
        log.create(&first).unwrap();
        let before = store.object_keys();
        let mut next = first.next();
        next.deferred_free[0] = (0..200).collect();
        MAX_SECTION.set(1000);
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

    fn full() -> Manifest {
        let mut m = Manifest::genesis("vol-7", "node-a", [9; 16], 1 << 30);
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
        m.next_block = 5000;
        m.epoch_ranges = vec![
            EpochRange {
                first_segno: 0,
                epoch: 1,
            },
            EpochRange {
                first_segno: 4,
                epoch: 2,
            },
            EpochRange {
                first_segno: 8,
                epoch: 3,
            },
        ];
        m.seg_live = vec![(0, 12), (3, 512), (9, 1)];
        m.overrides = vec![SegOverride {
            segno: 0,
            key: "vol/vol-7/seg/c/0".into(),
        }];
        m.compacted = vec![(0, 12)];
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
        m.deferred_free = [vec![1, 2, 3], vec![9]];
        m.gc_intent = GcIntent {
            decided_gen: 40,
            keys: vec!["a".into(), "b".into()],
        };
        m.dead_segments = vec![
            DeadSegment {
                segno: 1,
                died_gen: 41,
                died_secs: 1_700_000_000,
            },
            DeadSegment {
                segno: 2,
                died_gen: 40,
                died_secs: 1_700_000_001,
            },
        ];
        m.retired = vec![RetiredKey {
            key: "vol/vol-7/seg/00000001/0000000000000000".into(),
            retired_gen: 30,
            retired_secs: 1_700_000_002,
        }];
        m.ts_high_water_ns = 1_700_000_000_000_000_000;
        m.change_counter = 12345;
        m.blocks_in_use = 4000;
        m.quota_usage = vec![(0, 10), (1000, 3990)];
        m.successor = Some("node-b".into());
        m
    }

    #[test]
    fn roundtrip() {
        for m in [Manifest::genesis("v", "n", [1; 16], 10), full()] {
            assert_eq!(Manifest::decode(&m.encode()).unwrap(), m);
        }
    }

    /// Volumes with the first four trees only are stored as they were before
    /// a manifest could have more.
    #[test]
    fn more_roots_change_nothing_for_others() {
        let genesis = Manifest::genesis("v", "n", [1; 16], 10);
        for (m, len, sum) in [(genesis, 340, 0xe350_3f32), (full(), 803, 0x212e_c35f)] {
            let raw = m.encode();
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
        m.epoch_ranges[1].first_segno = 0;
        assert!(m.validate().is_err());
        let mut m = full();
        m.epoch = 9;
        assert!(
            m.validate().is_err(),
            "last range must carry the manifest epoch"
        );
        let mut m = full();
        m.owner = "bad/owner".into();
        assert!(m.validate().is_err());
        let mut m = full();
        m.seg_live = vec![(3, 1), (3, 2)];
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
        assert_eq!(
            t.epoch_ranges.last(),
            Some(&EpochRange {
                first_segno: 10,
                epoch: 4
            })
        );
        assert_eq!(t.successor, None);
        assert_eq!(t.roots, m.roots);
        t.validate().unwrap();
        t.check_follows(&m).unwrap();
        // Old segments keep their epochs; overrides win.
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
        assert_eq!(t.epoch_of_segment(5), Some(2));
        assert_eq!(t.epoch_of_segment(9), Some(3));
        assert_eq!(t.epoch_of_segment(10), Some(4));
        let keys = VolumeKeys::new("", "vol-7").unwrap();
        assert_eq!(t.segment_key(&keys, 0).unwrap(), "vol/vol-7/seg/c/0");
        assert_eq!(t.segment_key(&keys, 9).unwrap(), keys.segment(3, 9));
        // Takeover of a manifest with no blocks written since its own
        // epoch began reuses that range instead of adding an empty one.
        let tt = t.takeover("node-d");
        assert_eq!(tt.epoch_ranges.len(), t.epoch_ranges.len());
        assert_eq!(
            tt.epoch_ranges.last(),
            Some(&EpochRange {
                first_segno: 10,
                epoch: 5
            })
        );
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
        assert!(cut(8).to_string().contains("older build without a session"));
        assert!(cut(3).to_string().contains("truncated"));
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
    fn log_commit_and_fence() {
        let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("r", "vol-1").unwrap();
        let log = ManifestLog::in_bucket(bucket.clone(), &keys);
        assert!(log.head(0).unwrap().is_none());
        assert!(matches!(log.take_over("n1"), Err(CommitError::Io(_))));

        let g1 = Manifest::genesis("vol-1", "n1", [1; 16], 1000);
        log.create(&g1).unwrap();
        assert!(
            matches!(log.create(&g1.clone()), Ok(())),
            "same bytes: own retry"
        );
        let other = Manifest::genesis("vol-1", "n2", [2; 16], 1000);
        assert!(matches!(log.create(&other), Err(CommitError::Fenced)));

        let mut g2 = g1.next();
        g2.next_block = 10;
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
