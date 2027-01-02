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
use churnfs_core::engine::{least_fork_blocks, SnapStart, ENTRY_BIT, SLOT_BITS};
use churnfs_core::space::in_both;
use churnfs_core::volume::{
    now_nanos, tree, SnapHead, TreeId, CHANGE_STEP, INODE_STEP, SNAP_STEP, TREES,
};

use crate::bucket::ETag;
use crate::caslog::{CasError, CasLog};
use crate::keys::{validate_id, VolumeId, VolumeKeys};
use crate::lab::{off, Rule};
use crate::liveness::Free;
use crate::local_log::LogId;
use crate::node_log::{wrong, Holds, Wrong};
use crate::segtable::{TableRoot, MAX_SEG_BLOCKS};
use crate::volume::{from_root, NS_PER_SEC};
use crate::Bucket;

pub const MANIFEST_MAGIC: u64 = u64::from_le_bytes(*b"cowmfst1");
/// 1 had no segment table, 2 had the name of the volume, 3 packs without an
/// index, 4 one block in each extent.
pub const MANIFEST_VERSION: u32 = 5;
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
const TAG_LOG: u16 = 19 | TAG_WRITE_CRITICAL;
const TAG_LOSS: u16 = 20 | TAG_WRITE_CRITICAL;
const TAG_NAMES: u16 = 21 | TAG_READ_CRITICAL;
const TAG_LINEAGE: u16 = 22 | TAG_READ_CRITICAL;
const TAG_FORKS: u16 = 23 | TAG_WRITE_CRITICAL;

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
const LOG_VERSION: u16 = 1;
const LOSS_VERSION: u16 = 1;
const LINEAGE_VERSION: u16 = 1;
const FORKS_VERSION: u16 = 1;

/// Blocks per segment unless a volume is formatted otherwise (2 MiB).
pub const DEFAULT_SEGMENT_BLOCKS: u32 = 512;

/// A B-tree root as the superblock records it: root block, its
/// generation, the tree's entry count (of the extent tree: its data blocks),
/// and its live node count.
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

/// The mark: this log may hold newer changes of the volume than the manifest.
/// Without one the manifest is the whole truth. Who may replay it is in
/// `docs/local-log-design.md`, section 4.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LogMark {
    /// Never 0.
    pub log: LogId,
    /// Whose records count.
    pub epoch: u64,
    /// The last change of that epoch which the manifest has.
    pub seq: u64,
    /// The change counter of that commit.
    pub change: u64,
    /// When that commit was staged, in seconds by the clock of its node. Only
    /// for people: the clock may be set back.
    pub time: u64,
}

/// A takeover may have lost changes that were confirmed.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Loss {
    /// No grace period has ended since: locks are not given back.
    pub open: bool,
    /// When the takeover was.
    pub at: u64,
    /// Everything that `node` confirmed before this is there, by its clock.
    pub kept: u64,
    /// The log that may hold more, and what the manifest had of it. 0: not
    /// known.
    pub log: LogId,
    pub epoch: u64,
    pub seq: u64,
    /// The owner that had confirmed it.
    pub node: String,
}

/// How a process takes a volume over. See [`Manifest::take`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TakeOver<'a> {
    pub owner: &'a str,
    /// 0 for tools.
    pub session: u64,
    pub numbers: Numbers,
    pub mark: MarkFate,
}

/// Which numbers of files and snapshots the new owner may give out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Numbers {
    /// None that the owners before may have given out. Nothing is skipped after
    /// a manifest with a successor.
    Skip,
    /// The newest manifest has every number that was given out. Nobody can know
    /// that before V2.1.
    Known,
}

/// What becomes of the mark of the manifest that is followed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MarkFate {
    /// There is none.
    NoMark,
    /// Everything that the log has is in the bucket: the owner that set the mark
    /// said so at its end.
    Spent,
    /// This node has the log and will replay it.
    Keep,
    /// Nobody will replay the log: confirmed changes may be lost.
    Lost,
    /// This node has the log, but it was damaged or is old: what it has will be
    /// replayed, and the rest is lost.
    KeepAndLost,
}

impl MarkFate {
    /// What node `me` has to do with the mark of `head`, which it may take over
    /// because of `why`. `holds` says what its log has, and may wait for that. No
    /// requests, so that the model test can drive it.
    ///
    /// None if a person has to decide: this node has confirmed changes that only
    /// its log has, and that log cannot be used here. It may be on a disk that is
    /// not mounted, and a takeover would be the end of it.
    pub(crate) fn of(
        head: &Manifest,
        why: Free,
        me: &str,
        holds: impl FnOnce(&LogId) -> Holds,
    ) -> Option<MarkFate> {
        let Some(mark) = &head.log else {
            return Some(MarkFate::NoMark);
        };
        // `why` is about the session in `head`: with a mark no tool was there. It
        // speaks only for what it has confirmed itself. A takeover keeps the mark of
        // the owner before, and its manifest can arrive after the session has
        // stopped.
        let its_own = mark.epoch == head.epoch || wrong(Wrong::SpendKept);
        if why == Free::Stopped && head.session != 0 && its_own {
            return Some(MarkFate::Spent);
        }
        match holds(&mark.log) {
            Holds::Sound => Some(MarkFate::Keep),
            Holds::Damaged if wrong(Wrong::DamagedIsSound) => Some(MarkFate::Keep),
            Holds::Damaged => Some(MarkFate::KeepAndLost),
            Holds::No if head.owner != me || wrong(Wrong::LoseOwn) => Some(MarkFate::Lost),
            Holds::No => None,
        }
    }

    /// For a takeover without a session: nobody knows whether its log is here.
    pub(crate) fn without_log(head: &Manifest, me: &str) -> io::Result<MarkFate> {
        match MarkFate::of(head, Free::NoSession, me, |_| Holds::No) {
            Some(fate) => Ok(fate),
            None => MarkFate::none_of(head),
        }
    }

    /// For those who must not lose anything by themselves: an error for any
    /// mark.
    pub(crate) fn none_of(head: &Manifest) -> io::Result<MarkFate> {
        let way = "let the server of another node take the volume and lose them";
        MarkFate::refuse(head, way)
    }

    /// The same. `way` is what else an operator can do.
    pub(crate) fn refuse(head: &Manifest, way: &str) -> io::Result<MarkFate> {
        let Some(mark) = &head.log else {
            return Ok(MarkFate::NoMark);
        };
        Err(invalid(format!(
            "volume {}: the log of node {} may hold changes up to now that are not in the bucket \
             (kept in the bucket: up to {}). Start the server on {1}, or {way}",
            head.volume(),
            head.owner,
            utc(mark.time)
        )))
    }
}

/// An error that no later try makes better.
pub(crate) fn invalid(what: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, what)
}

/// `secs` since 1970, for people.
pub fn utc(secs: u64) -> String {
    let (days, secs) = (secs / 86_400, secs % 86_400);
    // Days in years that begin in March, so that the leap day is the last one
    // (Howard Hinnant, "chrono-Compatible Low-Level Date Algorithms").
    let z = days + 719_468;
    let (era, day) = (z / 146_097, z % 146_097);
    let year = (day - day / 1460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let m = (5 * day + 2) / 153;
    let day = day - (153 * m + 2) / 5 + 1;
    let month = if m < 10 { m + 3 } else { m - 9 };
    let year = year + era * 400 + u64::from(month <= 2);
    let (h, m, s) = (secs / 3600, secs / 60 % 60, secs % 60);
    format!("{year:04}-{month:02}-{day:02} {h:02}:{m:02}:{s:02} UTC")
}

/// What a branch reads from other volumes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lineage {
    /// Blocks in use that are in no segment of the own table.
    pub inherited: u64,
    /// Oldest first, the last one is the parent. A segment from the `end`
    /// before up to `end` is in `volume`. Empty once the branch has a copy of
    /// all that it uses.
    pub ancestors: Vec<Ancestor>,
    /// Key of the fork entry in the parent's tree of snapshots
    /// ([`churnfs_core::engine::entry_key`]). 0 without ancestors.
    pub entry: u64,
}

/// A volume that a branch reads from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ancestor {
    pub volume: [u8; 16],
    /// A segment number.
    pub end: u64,
}

/// A branch of a branch of a branch, and so on, at most so often.
pub const MAX_ANCESTORS: usize = 16;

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
    /// The secret key for the hash of names, by which the directories are
    /// sorted ([`churnfs_core::siphash`]). The engine makes it, and it never
    /// changes. All zeros only in the template of a new volume. Not for logs
    /// or messages.
    pub name_key: [u8; 16],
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
    // --- of a branch
    /// There from manifest 1 on, or never. Blocks below
    /// `table.first_own() * segment_blocks` are of the other volumes, but for
    /// segments that were copied.
    pub lineage: Option<Lineage>,
    // --- space
    pub logical_size_blocks: u64,
    pub blocks_in_use: u64,
    /// Per-uid block usage.
    pub quota_usage: Vec<(u32, u64)>,
    /// Planned move: the node that may take over without waiting.
    pub successor: Option<String>,
    // --- the local log
    pub log: Option<LogMark>,
    pub loss: Option<Loss>,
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
            name_key: [0; 16],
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
            lineage: None,
            logical_size_blocks,
            blocks_in_use: 0,
            quota_usage: Vec::new(),
            successor: None,
            log: None,
            loss: None,
            writable: true,
        }
    }

    /// Manifest 1 of the branch `id`, which starts from snapshot `at` of
    /// `parent` and belongs to the process `session` of `owner`. `entry` is the
    /// key of its fork entry. It has the size of `parent` unless `blocks` says
    /// another, which must leave room to delete something. It names no tree of
    /// snapshots: the first commit stores one.
    pub fn branch_of(
        parent: &Manifest,
        entry: u64,
        at: &SnapStart,
        id: VolumeId,
        owner: &str,
        session: u64,
        blocks: Option<u64>,
    ) -> Result<Manifest, String> {
        if !parent.writable {
            return Err("the parent has sections that this build does not know".into());
        }
        let info = &at.info;
        let sb = parent.segment_blocks as u64;
        if info.boundary % sb != 0 {
            return Err(format!("{} is not the start of a segment", info.boundary));
        }
        let first_own = info.boundary / sb;
        let mut ancestors = match &parent.lineage {
            Some(l) => l.ancestors.clone(),
            None => Vec::new(),
        };
        if ancestors.len() >= MAX_ANCESTORS {
            return Err(format!(
                "the parent is a branch of {MAX_ANCESTORS} others already"
            ));
        }
        ancestors.push(Ancestor {
            volume: parent.uuid,
            end: first_own,
        });
        let inherited = info.nodes.iter().sum::<u64>() + info.data_blocks;
        // With the size of the parent there is the room that it keeps itself.
        let size = blocks.unwrap_or(parent.logical_size_blocks);
        let least = least_fork_blocks(info, parent.logical_size_blocks);
        if size < least {
            return Err(format!(
                "a branch with {inherited} blocks of its parent needs a size of at least \
                 {least}, not {size}"
            ));
        }
        let mut m = Self::genesis(id, owner, size);
        m.session = session;
        m.name_key = parent.name_key;
        let [inodes, dirs, extents] = at.roots.each_ref().map(from_root);
        (m.roots.inodes, m.roots.dirs, m.roots.extents) = (inodes, dirs, extents);
        m.next_inode = info.next_inode;
        m.next_snap = 1;
        m.next_block = info.boundary;
        m.segment_blocks = parent.segment_blocks;
        m.table = Arc::new(TableRoot::new(parent.segment_blocks as u16, first_own));
        m.ts_high_water_ns = info.time_high_water.saturating_mul(NS_PER_SEC);
        m.change_counter = info.change_counter;
        m.lineage = Some(Lineage {
            inherited,
            ancestors,
            entry,
        });
        m.blocks_in_use = inherited;
        m.quota_usage = info.usage.clone();
        m.validate()?;
        Ok(m)
    }

    /// Blocks in use that other volumes have.
    pub fn inherited(&self) -> u64 {
        self.lineage.as_ref().map_or(0, |l| l.inherited)
    }

    /// The volumes that this one reads from, oldest first.
    pub fn ancestors(&self) -> &[Ancestor] {
        self.lineage.as_ref().map_or(&[], |l| &l.ancestors)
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

    /// [`Manifest::takeover`] by the process `session` of node `owner`. Panics
    /// if there is the mark of a log: [`Manifest::take`] is for that.
    pub fn takeover_by(&self, owner: &str, session: u64) -> Self {
        self.take(&TakeOver {
            owner,
            session,
            numbers: Numbers::Skip,
            mark: MarkFate::NoMark,
        })
        .expect("a manifest without the mark of a log")
    }

    /// The manifest of a takeover as `t` says. An error if `t` does not fit the
    /// mark of this manifest: then nobody has thought about it, and the changes
    /// in the log would be lost without a word.
    pub fn take(&self, t: &TakeOver) -> io::Result<Self> {
        let fits = match (&self.log, t.mark) {
            (None, fate) => fate == MarkFate::NoMark,
            (Some(_), MarkFate::NoMark) => false,
            // Kept by a takeover whose replay was not stored. No session can
            // say that it is in the bucket.
            (Some(mark), MarkFate::Spent) => mark.epoch == self.epoch,
            (Some(_), MarkFate::Keep | MarkFate::Lost | MarkFate::KeepAndLost) => true,
        };
        if !fits {
            return Err(invalid(format!(
                "volume {}: a takeover with {:?} of a manifest with {:?}",
                self.volume(),
                t.mark,
                self.log
            )));
        }
        let mut m = self.next();
        let (owner, session) = (t.owner, t.session);
        m.owner = owner.to_string();
        m.session = session;
        m.epoch = self.epoch + 1;
        // Above every value the owners before may have issued, committed or
        // not. The clock counts for a log cut back to an older generation.
        let steps = !off(Rule::Numbers);
        if steps {
            m.change_counter = self
                .change_counter
                .saturating_add(CHANGE_STEP)
                .max(now_nanos());
        }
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
        if steps && skip && t.numbers == Numbers::Skip {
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
        if !matches!(t.mark, MarkFate::Keep | MarkFate::KeepAndLost) {
            m.log = None;
        }
        let lost = matches!(t.mark, MarkFate::Lost | MarkFate::KeepAndLost);
        if let Some(mark) = self.log.filter(|_| lost && !wrong(Wrong::NoLoss)) {
            let at = crate::gc::now_secs();
            let open = self.loss.as_ref().filter(|l| l.open);
            let kept = open.map_or(mark.time, |l| l.kept.min(mark.time));
            m.loss = Some(Loss {
                open: true,
                at,
                // The clock of the other node may be ahead.
                kept: kept.min(at),
                log: mark.log,
                epoch: mark.epoch,
                seq: mark.seq,
                // Only a node with the log keeps a mark, so this is the one that
                // has it, also if the mark has an older epoch.
                node: self.owner.clone(),
            });
        }
        Ok(m)
    }

    /// What to say about a loss after a takeover from `self` gave `next`.
    fn lost_by(&self, next: &Manifest) -> Option<String> {
        // If this is a takeover manifest of the same node, nobody may have heard
        // of it: its answer was lost, or the process died.
        let taken_by = |m: &Manifest| m.old_epochs.last().map(|o| o.last_gen + 1);
        let unsaid = self.owner == next.owner && taken_by(self) == Some(self.generation);
        let loss = next.loss.as_ref().filter(|l| l.open)?;
        (self.loss != next.loss || unsaid).then(|| {
            format!(
                "volume {}: taken over from {}, which may have confirmed changes after {} that \
                 are lost",
                self.volume(),
                loss.node,
                utc(loss.kept)
            )
        })
    }

    /// For an operator: what a log may still have of this volume, and what was lost.
    pub fn about_the_log(&self) -> Vec<String> {
        let log = self.log.as_ref().map(|mark| {
            format!(
                "log: the log {} of node {} may hold changes after seq {} of epoch {} (commit of \
                 {})",
                crate::liveness::hex_id(&mark.log),
                self.owner,
                mark.seq,
                mark.epoch,
                utc(mark.time)
            )
        });
        let loss = self.loss.as_ref().map(|loss| {
            let grace = match loss.open {
                true => "no grace period has ended since",
                false => "a grace period has ended since",
            };
            format!(
                "loss: taken over at {}; changes confirmed by {} after {} may be lost; {grace}",
                utc(loss.at),
                loss.node,
                utc(loss.kept)
            )
        });
        log.into_iter().chain(loss).collect()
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
        self.check_lineage()?;
        let (live, inherited) = (self.table.live_blocks(), self.inherited());
        // A table with copied segments does not give an exact number while freed
        // inherited blocks wait in it. Nothing copies any yet (V4.9).
        let apart = self.table.lowest() == self.table.first_own();
        if apart && live.checked_add(inherited) != Some(self.blocks_in_use) {
            return Err(format!(
                "{live} live blocks in the segment table and {inherited} inherited, but {} in use",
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
            forks,
        } = self.snaps;
        // With a boundary of 0 every block of the snapshot would be free.
        if (newest == 0) != (boundary == 0) || boundary > self.next_block {
            return Err(format!("snapshot {newest} has the boundary {boundary}"));
        }
        if newest != 0 && (newest >= self.next_snap || self.roots.snaps.len == 0) {
            return Err(format!("the newest snapshot {newest} does not exist"));
        }
        // A snapshot with forks stays. Each of these has a record, and the
        // snapshot two. (A later form of the other section says nothing here.)
        let most = self.roots.snaps.len.saturating_sub(2);
        if forks > 0 && self.writable && (newest == 0 || forks > most) {
            return Err(format!("there is no room for the names of {forks} forks"));
        }
        // Only a branch begins without that tree, and one that nothing was
        // stored of yet has none at all.
        let begins = self.lineage.is_some() || self.next_block == 0;
        if self.roots.snaps.live_nodes == 0 && !begins {
            return Err("the tree of snapshots has no node".into());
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
        if let Some(mark) = &self.log {
            let newest = mark.epoch == self.epoch;
            if mark.log == [0; 16] {
                return Err("the mark of a log without an ID".into());
            }
            if mark.epoch == 0 || mark.epoch > self.epoch {
                return Err(format!("the mark of a log is of epoch {}", mark.epoch));
            }
            if mark.change > self.change_counter || (newest && mark.change != self.change_counter) {
                return Err(format!(
                    "the mark of a log is at change {}, the manifest at {}",
                    mark.change, self.change_counter
                ));
            }
            // A planned move comes after the last change, so there is nothing more.
            if self.successor.is_some() {
                return Err("a successor, and the mark of a log".into());
            }
        }
        if let Some(loss) = &self.loss {
            validate_id("node of a loss", &loss.node).map_err(|e| e.to_string())?;
            if loss.kept > loss.at {
                return Err("a loss of changes from after the takeover".into());
            }
        }
        Ok(())
    }

    fn check_lineage(&self) -> Result<(), String> {
        let first_own = self.table.first_own();
        let Some(l) = &self.lineage else {
            return match first_own {
                0 => Ok(()),
                _ => Err(format!(
                    "the first own segment is {first_own}, but nothing says whose the others are"
                )),
            };
        };
        if first_own == 0 {
            return Err("a branch without segments of other volumes".into());
        }
        if l.inherited > self.blocks_in_use {
            return Err(format!(
                "{} inherited blocks, but {} in use",
                l.inherited, self.blocks_in_use
            ));
        }
        let Roots {
            inodes,
            dirs,
            extents,
            ..
        } = &self.roots;
        if [inodes, dirs, extents].iter().any(|r| r.live_nodes == 0) {
            return Err("a branch with a tree that has no node".into());
        }
        let Some(parent) = l.ancestors.last() else {
            return match (l.inherited, l.entry) {
                (0, 0) => Ok(()),
                _ => Err("blocks or an entry of other volumes, but no such volume".into()),
            };
        };
        if l.ancestors.len() > MAX_ANCESTORS {
            return Err(format!("a branch of {} volumes", l.ancestors.len()));
        }
        // One without a segment of its own before the next branch was made has
        // the same end as the one before.
        let ordered = l.ancestors.windows(2).all(|w| w[0].end <= w[1].end);
        if !ordered || l.ancestors[0].end == 0 || parent.end != first_own {
            return Err("wrong segments of other volumes".into());
        }
        for (i, a) in l.ancestors.iter().enumerate() {
            let twice = l.ancestors[..i].iter().any(|b| b.volume == a.volume);
            if twice || a.volume == [0; 16] || a.volume == self.uuid {
                return Err(format!("a branch of volume {}", VolumeId(a.volume)));
            }
        }
        // The highest bits say what kind of record it is.
        if l.entry >> 62 != 1 || (l.entry ^ ENTRY_BIT) >> SLOT_BITS == 0 {
            return Err(format!("{:#x} is not the key of a fork entry", l.entry));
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
        // No name that was there before would be found.
        if self.name_key != prev.name_key {
            return Err("the key for the names changed".into());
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
        self.lineage_follows(prev)?;
        self.mark_follows(prev)?;
        self.loss_follows(prev)
    }

    fn lineage_follows(&self, prev: &Manifest) -> Result<(), String> {
        let (before, after) = match (&prev.lineage, &self.lineage) {
            (None, None) => return Ok(()),
            (Some(before), Some(after)) => (before, after),
            _ => return Err("the volumes that a branch reads from appeared or went".into()),
        };
        if after.inherited > before.inherited {
            return Err(format!(
                "the inherited blocks rose from {} to {}",
                before.inherited, after.inherited
            ));
        }
        let same = after.ancestors == before.ancestors && after.entry == before.entry;
        // It needs them no more once the newest generation has none of theirs.
        let over = before.inherited == 0 && after.ancestors.is_empty() && after.entry == 0;
        match same || over {
            true => Ok(()),
            false => Err("the volumes that a branch reads from changed".into()),
        }
    }

    /// Nothing here depends on [`LogMark::time`]: a manifest that breaks a rule
    /// is sent again and again, and a clock may be set back.
    fn mark_follows(&self, prev: &Manifest) -> Result<(), String> {
        let Some(mark) = &self.log else {
            return Ok(());
        };
        if self.epoch != prev.epoch {
            return match prev.log == self.log {
                true => Ok(()),
                false => Err("a takeover changed the mark of the log".into()),
            };
        }
        if mark.epoch != self.epoch {
            return Err(format!(
                "a commit of epoch {} kept the mark of epoch {}",
                self.epoch, mark.epoch
            ));
        }
        match prev.log.filter(|before| before.epoch == self.epoch) {
            Some(before) if before.log != mark.log => Err("the log changed in an epoch".into()),
            Some(before) if mark.seq < before.seq || mark.change < before.change => Err(format!(
                "the mark of the log went back from {} to {}",
                before.seq, mark.seq
            )),
            _ => Ok(()),
        }
    }

    fn loss_follows(&self, prev: &Manifest) -> Result<(), String> {
        let open = prev.loss.as_ref().filter(|l| l.open);
        let new = self.loss.as_ref().filter(|l| l.open);
        // An open one stays, or a worse one takes its place.
        let covers = |before: &Loss| new.is_some_and(|l| l.kept <= before.kept);
        let right = match open {
            None if self.epoch != prev.epoch => true,
            None => self.loss == prev.loss || self.loss.is_none() || new.is_some(),
            Some(before) => {
                let ended = Loss {
                    open: false,
                    ..before.clone()
                };
                covers(before) || (self.epoch == prev.epoch && self.loss == Some(ended))
            }
        };
        match right {
            true => Ok(()),
            false => Err("what a takeover has lost was changed or left out".into()),
        }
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

        section(&mut body, TAG_NAMES, W(self.name_key.to_vec()))?;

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

        if self.snaps.forks != 0 {
            let mut s = W::default();
            s.bytes(&FORKS_VERSION.to_le_bytes());
            s.u64(self.snaps.forks);
            section(&mut body, TAG_FORKS, s)?;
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

        if let Some(mark) = &self.log {
            let mut s = W::default();
            s.bytes(&LOG_VERSION.to_le_bytes());
            s.bytes(&mark.log);
            s.u64(mark.epoch);
            s.u64(mark.seq);
            s.u64(mark.change);
            s.u64(mark.time);
            section(&mut body, TAG_LOG, s)?;
        }

        if let Some(loss) = &self.loss {
            let mut s = W::default();
            s.bytes(&LOSS_VERSION.to_le_bytes());
            s.bytes(&[loss.open as u8]);
            s.u64(loss.at);
            s.u64(loss.kept);
            s.bytes(&loss.log);
            s.u64(loss.epoch);
            s.u64(loss.seq);
            s.str(&loss.node);
            section(&mut body, TAG_LOSS, s)?;
        }

        if let Some(l) = &self.lineage {
            let mut s = W::default();
            s.bytes(&LINEAGE_VERSION.to_le_bytes());
            s.u64(l.inherited);
            s.u64(l.entry);
            s.u32(l.ancestors.len() as u32);
            for a in &l.ancestors {
                s.bytes(&a.volume);
                s.u64(a.end);
            }
            section(&mut body, TAG_LINEAGE, s)?;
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
                1..=4 => format!(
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
                    m.uuid = s.id()?;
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
                TAG_NAMES => m.name_key = s.id()?,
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
                        work: s.flag("unfinished work")?,
                        ..m.snaps
                    };
                }
                TAG_FORKS => {
                    if s.u16()? != FORKS_VERSION {
                        m.writable = false;
                        continue;
                    }
                    m.snaps.forks = s.u64()?;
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
                TAG_LOG => {
                    if s.u16()? != LOG_VERSION {
                        m.writable = false;
                        continue;
                    }
                    m.log = Some(LogMark {
                        log: s.id()?,
                        epoch: s.u64()?,
                        seq: s.u64()?,
                        change: s.u64()?,
                        time: s.u64()?,
                    });
                }
                TAG_LOSS => {
                    if s.u16()? != LOSS_VERSION {
                        m.writable = false;
                        continue;
                    }
                    m.loss = Some(Loss {
                        open: s.flag("open loss")?,
                        at: s.u64()?,
                        kept: s.u64()?,
                        log: s.id()?,
                        epoch: s.u64()?,
                        seq: s.u64()?,
                        node: s.str()?,
                    });
                }
                TAG_LINEAGE => {
                    if s.u16()? != LINEAGE_VERSION {
                        return Err(bad("the manifest is of a branch in a later format"));
                    }
                    let (inherited, entry) = (s.u64()?, s.u64()?);
                    let n = s.count(24)?;
                    if n > MAX_ANCESTORS {
                        return Err(bad(&format!("a branch of {n} volumes")));
                    }
                    let mut ancestors = Vec::with_capacity(n);
                    for _ in 0..n {
                        let (volume, end) = (s.id()?, s.u64()?);
                        ancestors.push(Ancestor { volume, end });
                    }
                    m.lineage = Some(Lineage {
                        inherited,
                        ancestors,
                        entry,
                    });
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
        if !seen.contains(&TAG_NAMES) {
            return Err(bad("manifest of an older test build, whose \
                 directories have whole names; create the volume again"));
        }
        m.validate().map_err(|e| bad(&e))?;
        // Segments are being copied into it. This build cannot go on with that.
        if !m.ancestors().is_empty() && m.table.lowest() < m.table.first_own() {
            m.writable = false;
        }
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
    fn id(&mut self) -> io::Result<[u8; 16]> {
        Ok(self.take(16)?.try_into().unwrap())
    }
    fn flag(&mut self, what: &str) -> io::Result<bool> {
        match self.take(1)?[0] {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(bad(&format!("{what} is {other}"))),
        }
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
        let (numbers, session) = (Numbers::Skip, 0);
        self.take_over_tagged(|head| {
            let mark = MarkFate::none_of(head)?;
            Ok(TakeOver {
                owner,
                session,
                numbers,
                mark,
            })
        })
        .map(|(m, _)| m)
    }

    /// [`ManifestLog::take_over`] as `how` says, which gets exactly the manifest
    /// that is followed. Also returns the ETag of the new manifest.
    pub(crate) fn take_over_tagged<'a>(
        &self,
        how: impl FnOnce(&Manifest) -> io::Result<TakeOver<'a>>,
    ) -> Result<(Manifest, ETag), CommitError> {
        let head = self.head(0)?.ok_or_else(|| {
            CommitError::Io(io::Error::new(io::ErrorKind::NotFound, "no such volume"))
        })?;
        self.follow(&head, how)
    }

    /// Take ownership from generation `gen` exactly: commit `gen + 1` as `how`
    /// says, which gets generation `gen`. Fails with
    /// [`CommitError::Fenced`] if `gen` is no
    /// longer the head (someone else moved on since the caller looked).
    /// Returns the new manifest and its ETag.
    pub(crate) fn take_over_at<'a>(
        &self,
        gen: u64,
        how: impl FnOnce(&Manifest) -> io::Result<TakeOver<'a>>,
    ) -> Result<(Manifest, ETag), CommitError> {
        let head = self.get(gen)?.ok_or(CommitError::Fenced)?;
        self.follow(&head, how)
    }

    fn follow<'a>(
        &self,
        head: &Manifest,
        how: impl FnOnce(&Manifest) -> io::Result<TakeOver<'a>>,
    ) -> Result<(Manifest, ETag), CommitError> {
        let next = head.take(&how(head)?)?;
        let etag = self.commit_tagged(head, &next)?;
        if let Some(line) = head.lost_by(&next) {
            eprintln!("{line}");
        }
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
    use crate::segtable::{Change, Entry, Live, Object, ObjectName};
    use crate::MemObjectStore;
    use churnfs_core::engine::entry_key;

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
        next.roots.snaps.live_nodes = 1;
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
        m.name_key = *b"the key of names";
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

    /// [`full`] as commit 338921b wrote it, the last one before the sections about
    /// the local log.
    const BEFORE_THE_LOG: &str = "\
        636f776d6673743102000000000000001b02000000000000f6a113cd0000000001805c0000002a0000000000\
        00000300000000000000090909090909090909090909090909094d0000000000000002000000000000008813\
        0000000000000002000000002a36fe9c9717393000000000000000000040000000000b020000000000000280\
        1b000000060000006e6f64652d6105000000766f6c2d37efcdab896745230103807000000064000000000000\
        0002000000320000000000000004000000000000006500000000000000010000001400000000000000020000\
        000000000066000000000000000700000084030000000000001e000000000000006700000000000000010000\
        00010000000000000001000000000000001080590000000200400000010002000001000328003f434585bc8d\
        0403011901280001000000010101012984c49fd50c010100010001f403000327808080800800d08603010000\
        03278080808008d0860301d08603019118020000bda664821140080000000100010103010901124013000000\
        010001000000000000000006000000000000000e406400000027000000000000000200000001000000000000\
        0004000000000000000000000000000000100000000000000000f15365000000000100000002000000000000\
        00080000000000000011000000000000001e0000000000000064f15365000000000000000009401c00000002\
        000000000000000a00000000000000e803000001020000000000000a400a000000060000006e6f64652d62";

    /// The section about the owner as it was before version 3: with the name of
    /// the volume after the node.
    fn with_name(p: &[u8], name: &str) -> Vec<u8> {
        let (owner, session) = p.split_at(p.len() - 8);
        let mut w = W(owner.to_vec());
        w.str(name);
        w.bytes(session);
        w.0
    }

    fn from_hex(hex: &str) -> Vec<u8> {
        let digits = hex.as_bytes().chunks(2);
        let digits = digits.map(|h| std::str::from_utf8(h).unwrap());
        digits.map(|h| u8::from_str_radix(h, 16).unwrap()).collect()
    }

    const MARK: LogMark = LogMark {
        log: [0xab; 16],
        epoch: 3,
        seq: 812,
        change: 12345,
        time: 1_700_000_200,
    };

    fn a_loss() -> Loss {
        Loss {
            open: true,
            at: 1_700_000_300,
            kept: 1_700_000_200,
            log: MARK.log,
            epoch: 2,
            seq: 7,
            node: "node-a".into(),
        }
    }

    /// [`full`] in epoch 3 with a mark of this epoch and an open loss.
    fn marked() -> Manifest {
        Manifest {
            successor: None,
            log: Some(MARK),
            loss: Some(a_loss()),
            ..full()
        }
    }

    #[test]
    fn without_a_log_nothing_changes() {
        // That one had the name of the volume, and version 2, and no key.
        let named = |tag, p: &[u8]| match tag {
            TAG_OWNER => Some(with_name(p, "vol-7")),
            TAG_NAMES => None,
            _ => Some(p.to_vec()),
        };
        let mut raw = map_sections(&full().encode(), named);
        raw[8] = 2;
        assert_eq!(raw, from_hex(BEFORE_THE_LOG));
        let before = Manifest {
            log: None,
            loss: None,
            ..marked()
        };
        let plain = before.encode();
        for (m, more) in [
            (
                Manifest {
                    loss: None,
                    ..marked()
                },
                6 + 50,
            ),
            (
                Manifest {
                    log: None,
                    ..marked()
                },
                6 + 55 + "node-a".len(),
            ),
        ] {
            let raw = m.encode();
            assert_eq!(raw.len(), plain.len() + more);
            let old = |tag, p: &[u8]| (![TAG_LOG, TAG_LOSS].contains(&tag)).then(|| p.to_vec());
            assert_eq!(map_sections(&raw, old), plain);
        }
    }

    /// An old build must not write the next manifest: it would drop the mark,
    /// and nobody would hear of what is in the log only.
    #[test]
    fn who_does_not_know_the_log_cannot_write() {
        let raw = marked().encode();
        assert_eq!(Manifest::decode(&raw).unwrap(), marked());
        for tag in [TAG_LOG, TAG_LOSS] {
            assert!(tag & TAG_WRITE_CRITICAL != 0 && tag & TAG_READ_CRITICAL == 0);
            // For a build that has never heard of it, its number is one of these.
            let unknown = with_extra_section(&full().encode(), tag + 0x100, b"");
            assert!(!Manifest::decode(&unknown).unwrap().writable);
            // A later form of it: the content is not looked at.
            let newer = |t, p: &[u8]| match t == tag {
                true => Some(b"\x02\0?".to_vec()),
                false => Some(p.to_vec()),
            };
            let got = Manifest::decode(&map_sections(&raw, newer)).unwrap();
            assert!(!got.writable);
            assert_eq!(
                (got.log.is_some(), got.loss.is_some()),
                (tag != TAG_LOG, tag != TAG_LOSS)
            );
            for by in 0..120 {
                let resize = |t, p: &[u8]| {
                    let mut p = p.to_vec();
                    if t == tag && by != p.len() {
                        p.resize(by, 0);
                    }
                    Some(p)
                };
                let same = map_sections(&raw, resize);
                let fits = same.len() == raw.len();
                assert_eq!(
                    Manifest::decode(&same).is_ok(),
                    fits,
                    "{tag:#x}: {by} bytes"
                );
            }
        }
        let open = |t, p: &[u8]| {
            let mut p = p.to_vec();
            if t == TAG_LOSS {
                p[2] = 2;
            }
            Some(p)
        };
        assert!(Manifest::decode(&map_sections(&raw, open)).is_err());
    }

    #[test]
    fn a_mark_and_a_loss_are_checked() {
        let wrong = |what: &str, spoil: fn(&mut Manifest)| {
            let mut m = marked();
            m.validate().unwrap();
            spoil(&mut m);
            m.validate().expect_err(what);
        };
        wrong("no ID", |m| m.log.as_mut().unwrap().log = [0; 16]);
        wrong("epoch 0", |m| m.log.as_mut().unwrap().epoch = 0);
        wrong("a later epoch", |m| m.log.as_mut().unwrap().epoch = 4);
        wrong("not of this commit", |m| {
            m.log.as_mut().unwrap().change -= 1
        });
        wrong("a later change", |m| {
            let mark = m.log.as_mut().unwrap();
            (mark.epoch, mark.change) = (2, mark.change + 1);
        });
        wrong("a successor", |m| m.successor = Some("node-b".into()));
        wrong("kept after it", |m| {
            m.loss.as_mut().unwrap().kept = u64::MAX
        });
        wrong("no node", |m| m.loss.as_mut().unwrap().node = "a/b".into());
        // That of an older epoch is from an older commit.
        let mut m = marked();
        let mark = m.log.as_mut().unwrap();
        (mark.epoch, mark.change) = (2, mark.change - 1);
        m.validate().unwrap();
        m.loss.as_mut().unwrap().log = [0; 16];
        m.validate().unwrap();
    }

    #[test]
    fn a_mark_follows_the_one_before() {
        let prev = marked();
        let commit = |change: fn(&mut LogMark)| {
            let mut next = prev.next();
            change(next.log.as_mut().unwrap());
            next.check_follows(&prev)
        };
        commit(|_| {}).unwrap();
        commit(|m| (m.seq, m.change) = (m.seq + 1, m.change + 1)).unwrap();
        commit(|m| m.time = 0).expect("a clock that was set back stops nothing");
        commit(|m| m.seq -= 1).unwrap_err();
        commit(|m| m.change -= 1).unwrap_err();
        commit(|m| m.log = [1; 16]).unwrap_err();
        commit(|m| m.epoch = 2).unwrap_err();
        let mut next = prev.next();
        next.log = None;
        next.check_follows(&prev).unwrap();
        // The first one of an epoch, also after that of another log.
        let unmarked = next;
        let mut next = unmarked.next();
        next.log = Some(MARK);
        next.check_follows(&unmarked).unwrap();

        let taken = |from: &Manifest, log| {
            let mut next = from.next();
            (next.epoch, next.log) = (from.epoch + 1, log);
            next.check_follows(from).map(|()| next)
        };
        let kept = taken(&prev, prev.log).unwrap();
        taken(&prev, None).unwrap();
        taken(&prev, Some(LogMark { epoch: 4, ..MARK })).unwrap_err();
        taken(&prev, Some(LogMark { seq: 813, ..MARK })).unwrap_err();
        taken(&unmarked, Some(MARK)).unwrap_err();
        // Its first commit has a mark of its own or none.
        let first = |log| {
            let mut next = kept.next();
            next.log = log;
            next.check_follows(&kept)
        };
        first(None).unwrap();
        first(kept.log).unwrap_err();
        let (log, epoch, seq) = ([1; 16], 4, 1);
        first(Some(LogMark {
            log,
            epoch,
            seq,
            ..MARK
        }))
        .unwrap();
    }

    fn take_as(mark: MarkFate) -> TakeOver<'static> {
        TakeOver {
            owner: "node-c",
            session: 9,
            numbers: Numbers::Skip,
            mark,
        }
    }

    #[test]
    fn a_takeover_says_what_becomes_of_the_mark() {
        use MarkFate::*;
        let plain = Manifest {
            log: None,
            ..marked()
        };
        // Kept by a takeover, whose replay was not stored.
        let mut kept = marked();
        let mark = kept.log.as_mut().unwrap();
        (mark.epoch, mark.change) = (2, mark.change - 1);
        let before = crate::gc::now_secs();
        for (fate, without, of_old_epoch) in [
            (NoMark, true, false),
            (Spent, false, false),
            (Keep, false, true),
            (Lost, false, true),
            (KeepAndLost, false, true),
        ] {
            for numbers in [Numbers::Skip, Numbers::Known] {
                let t = TakeOver {
                    numbers,
                    ..take_as(fate)
                };
                assert_eq!(plain.take(&t).is_ok(), without, "{fate:?}");
                assert_eq!(kept.take(&t).is_ok(), of_old_epoch, "{fate:?}");
                let got = marked().take(&t);
                assert_eq!(got.is_ok(), fate != NoMark, "{fate:?}");
                let Ok(next) = got else {
                    continue;
                };
                next.validate().unwrap();
                next.check_follows(&marked()).unwrap();
                let keeps = matches!(fate, Keep | KeepAndLost);
                assert_eq!(next.log, keeps.then_some(MARK));
                let skipped = numbers == Numbers::Skip;
                assert_eq!(next.next_inode > marked().next_inode, skipped);
                assert_eq!(next.next_snap > marked().next_snap, skipped);
                assert!(next.change_counter > marked().change_counter);
                if matches!(fate, Spent | Keep) {
                    assert_eq!(next.loss, marked().loss);
                    continue;
                }
                let loss = next.loss.unwrap();
                assert!(loss.open && loss.at >= before);
                assert_eq!((loss.log, loss.epoch, loss.seq), (MARK.log, 3, MARK.seq));
                assert_eq!((loss.node, loss.kept), (marked().owner, MARK.time));
            }
        }
        assert!(plain.takeover("node-c").log.is_none());
        assert!(std::panic::catch_unwind(|| marked().takeover("node-c")).is_err());

        // The earlier time counts as long as no grace period has ended.
        let mut m = marked();
        m.loss.as_mut().unwrap().kept = 5;
        assert_eq!(m.take(&take_as(Lost)).unwrap().loss.unwrap().kept, 5);
        m.loss.as_mut().unwrap().open = false;
        let loss = m.take(&take_as(Lost)).unwrap().loss.unwrap();
        assert_eq!(loss.kept, MARK.time);
        // A clock that is ahead.
        m.log.as_mut().unwrap().time = u64::MAX;
        let loss = m.take(&take_as(Lost)).unwrap().loss.unwrap();
        assert_eq!(loss.kept, loss.at);
    }

    #[test]
    fn what_becomes_of_a_mark() {
        let m = marked();
        let of = |m: &Manifest, why, me: &str, holds| MarkFate::of(m, why, me, |_| holds);
        let me = m.owner.as_str();
        assert_eq!(m.log.unwrap().epoch, m.epoch);
        for why in [Free::Ours, Free::Broken, Free::Missing, Free::Unclean] {
            assert_eq!(of(&m, why, me, Holds::Sound), Some(MarkFate::Keep));
            let damaged = of(&m, why, "n", Holds::Damaged);
            assert_eq!(damaged, Some(MarkFate::KeepAndLost));
            assert_eq!(of(&m, why, "n", Holds::No), Some(MarkFate::Lost));
            assert_eq!(of(&m, why, me, Holds::No), None);
        }
        // A session that has stopped speaks for its own mark, and for no other.
        for holds in [Holds::Sound, Holds::Damaged, Holds::No] {
            assert_eq!(of(&m, Free::Stopped, me, holds), Some(MarkFate::Spent));
        }
        let kept = Manifest {
            epoch: 9,
            ..marked()
        };
        assert_eq!(of(&kept, Free::Stopped, me, Holds::No), None);
        assert_eq!(
            of(&kept, Free::Stopped, "n", Holds::No),
            Some(MarkFate::Lost)
        );
        assert_eq!(
            of(&kept, Free::Stopped, me, Holds::Sound),
            Some(MarkFate::Keep)
        );

        // It is asked only if there is a question.
        let plain = Manifest {
            log: None,
            ..marked()
        };
        let never = |_: &LogId| unreachable!();
        assert_eq!(
            MarkFate::of(&plain, Free::Ours, me, never),
            Some(MarkFate::NoMark)
        );
        assert_eq!(
            MarkFate::of(&m, Free::Stopped, me, never),
            Some(MarkFate::Spent)
        );

        assert_eq!(MarkFate::without_log(&plain, me).unwrap(), MarkFate::NoMark);
        assert_eq!(MarkFate::without_log(&m, "n").unwrap(), MarkFate::Lost);
        let e = MarkFate::without_log(&m, me).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidInput);
        assert!(
            e.to_string().contains("up to 2023-11-14 22:16:40 UTC"),
            "{e}"
        );
    }

    #[test]
    fn a_loss_is_said_once() {
        let mut m = marked();
        m.loss = None;
        let lost = m.take(&take_as(MarkFate::Lost)).unwrap();
        let line = m.lost_by(&lost).unwrap();
        let after = "which may have confirmed changes after 2023-11-14 22:16:40 UTC that are lost";
        let want = format!(
            "volume {}: taken over from {}, {after}",
            m.volume(),
            m.owner
        );
        assert_eq!(line, want);
        // The answer was lost, and the node takes the volume again.
        let again = lost.take(&take_as(MarkFate::NoMark)).unwrap();
        assert_eq!(lost.lost_by(&again), Some(line));
        // After a commit, or by another node, it is old.
        let other = lost.takeover("node-d");
        assert_eq!(lost.lost_by(&other), None);
        let commit = lost.next();
        assert_eq!(commit.lost_by(&commit.takeover("node-c")), None);
    }

    #[test]
    fn times_for_people() {
        for (secs, text) in [
            (0, "1970-01-01 00:00:00 UTC"),
            (951_782_399, "2000-02-28 23:59:59 UTC"),
            (951_782_400, "2000-02-29 00:00:00 UTC"),
            (951_868_800, "2000-03-01 00:00:00 UTC"),
            (1_798_761_599, "2026-12-31 23:59:59 UTC"),
            (1_798_761_603, "2027-01-01 00:00:03 UTC"),
            (4_107_542_400, "2100-03-01 00:00:00 UTC"),
        ] {
            assert_eq!(utc(secs), text);
        }
        utc(u64::MAX);
    }

    #[test]
    fn an_open_loss_is_not_forgotten() {
        let open = a_loss();
        let closed = || Loss {
            open: false,
            ..a_loss()
        };
        let worse = Loss {
            kept: open.kept - 5,
            at: open.at + 9,
            node: "node-b".into(),
            ..a_loss()
        };
        let later = Loss {
            kept: open.kept + 5,
            ..worse.clone()
        };
        let (none, open, worse, later) = (None, Some(open), Some(worse), Some(later));
        let changed = Some(Loss { seq: 8, ..closed() });
        let closed = Some(closed());
        let follows = |before: &Option<Loss>, after: &Option<Loss>, taken: bool| {
            let mut prev = marked();
            (prev.log, prev.loss) = (None, before.clone());
            let mut next = prev.next();
            next.loss = after.clone();
            next.epoch += u64::from(taken);
            next.check_follows(&prev).is_ok()
        };
        // Before, after, in a commit, and in a takeover.
        for (before, after, commit, takeover) in [
            (&none, &none, true, true),
            (&none, &open, true, true),
            (&none, &closed, false, true),
            (&open, &open, true, true),
            (&open, &closed, true, false),
            (&open, &changed, false, false),
            (&open, &none, false, false),
            (&open, &worse, true, true),
            (&open, &later, false, false),
            (&closed, &closed, true, true),
            (&closed, &none, true, true),
            (&closed, &changed, false, true),
            (&closed, &later, true, true),
        ] {
            let got = [false, true].map(|taken| follows(before, after, taken));
            assert_eq!(got, [commit, takeover], "{before:?} and then {after:?}");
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
            assert_eq!(raw.len() + 4 + name.len(), len + 25 + 22);
            let before = |tag, p: &[u8]| match tag {
                TAG_SNAPSHOTS | TAG_NAMES => None,
                TAG_OWNER => Some(with_name(p, name)),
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
            forks: 0,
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

    /// [`full`] with two snapshots that have names of forks.
    fn forked() -> Manifest {
        let mut m = full();
        m.roots.snaps.len = 5;
        m.snaps.forks = 3;
        m
    }

    /// Before the section existed, these had just these bytes.
    #[test]
    fn without_forks_nothing_changes() {
        for (m, len, sum) in [
            (full(), 584, 0x8590_8bae),
            (marked(), 691, 0x7c5b_7357),
            (branch(), 500, 0x2da3_62b9),
        ] {
            let raw = m.encode();
            assert_eq!((raw.len(), checksum(&raw)), (len, sum));
        }
        let raw = forked().encode();
        let old = |tag, p: &[u8]| (tag != TAG_FORKS).then(|| p.to_vec());
        let none = map_sections(&raw, old);
        assert_eq!(raw.len(), none.len() + 6 + 10);
        assert_eq!(Manifest::decode(&none).unwrap().snaps.forks, 0);
    }

    /// The number of names is known without the tree that has them.
    #[test]
    fn the_number_of_forks_is_kept() {
        let m = forked();
        assert_eq!(Manifest::decode(&m.encode()).unwrap(), m);
        every_corruption_of(&m.encode());
        assert_eq!(m.next().snaps, m.snaps);
        assert_eq!(m.takeover("node-c").snaps, m.snaps);

        let with = |bytes: &[u8]| {
            Manifest::decode(&map_sections(&m.encode(), |tag, p| match tag {
                TAG_FORKS => Some(bytes.to_vec()),
                _ => Some(p.to_vec()),
            }))
        };
        let good = [1, 0, 3, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(with(&good).unwrap(), m);
        for len in 0..good.len() {
            assert!(with(&good[..len]).is_err(), "{len} bytes");
        }
        assert!(with(&[&good[..], &[0]].concat()).is_err());
        // An older build, and this one with a later form, can read it only. A
        // commit would lose the number.
        assert!(TAG_FORKS & TAG_WRITE_CRITICAL != 0 && TAG_FORKS & TAG_READ_CRITICAL == 0);
        let newer = with(b"\x02\0?").unwrap();
        assert!(!newer.writable);
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("r", m.volume()).unwrap();
        let later = map_sections(&m.encode(), |tag, p| match tag {
            TAG_FORKS => Some(b"\x02\0?".to_vec()),
            _ => Some(p.to_vec()),
        });
        store
            .put_create(&keys.manifest(m.generation), later)
            .unwrap();
        let e = crate::open_volume(store.clone(), "r", m.volume(), "n").map(drop);
        assert!(
            matches!(
                e,
                Err(churnfs_core::engine::FsError::IncompatibleFeature(_))
            ),
            "{e:?}"
        );
        assert_eq!(store.list_after("r", None).unwrap().len(), 1);

        // A name needs a snapshot, and a record in the tree next to the two of it.
        let mut wrong = m.clone();
        wrong.snaps.forks = 4;
        assert!(wrong.validate().is_err());
        let mut wrong = m.clone();
        (wrong.snaps.newest, wrong.snaps.boundary) = (0, 0);
        wrong.roots.snaps.len = 0;
        assert!(wrong.validate().is_err());
    }

    #[test]
    fn every_corruption_is_rejected() {
        every_corruption_of(&full().encode());
        every_corruption_of(&marked().encode());
        every_corruption_of(&branch().encode());
    }

    fn every_corruption_of(raw: &[u8]) {
        // Flipping any single bit, or truncating anywhere, never
        // decodes to a manifest (header, checksum or body all covered).
        for i in 0..raw.len() {
            for bit in [0, 7] {
                let mut bad = raw.to_vec();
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
    fn a_manifest_without_the_key_for_names_is_refused() {
        let raw = full().encode();
        assert_eq!(Manifest::decode(&raw).unwrap().name_key, full().name_key);
        let with = |new: Option<&[u8]>| {
            let raw = map_sections(&raw, |tag, p| match tag {
                TAG_NAMES => new.map(<[u8]>::to_vec),
                _ => Some(p.to_vec()),
            });
            Manifest::decode(&raw).unwrap_err().to_string()
        };
        assert!(with(None).contains("older test build, whose directories have whole names"));
        assert!(with(Some(&[1; 15])).contains("truncated"));
        with(Some(&[1; 17]));
        with(Some(&[]));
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
        let mut raw = from_hex(NO_TABLE_YET);
        let said = |raw: &[u8]| Manifest::decode(raw).unwrap_err().to_string();
        for version in [1, 2, 3, 4] {
            raw[8] = version;
            let what = format!("manifest version {version} is of an earlier version of ChurnFS");
            assert!(said(&raw).contains(&what), "{}", said(&raw));
        }
        raw[8] = MANIFEST_VERSION as u8 + 1;
        assert!(said(&raw).contains("unsupported manifest version 6"));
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
        let mut n = m.next();
        n.name_key[15] ^= 1;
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
        let mut n = m.next();
        n.table = Arc::new(TableRoot::new(512, 0));
        let e = n.check_follows(&m).unwrap_err();
        assert!(e.contains("next_pack decreased"), "{e}");

        let m = branch();
        let mut n = m.next();
        n.table = Arc::new(TableRoot::new(512, 5));
        let e = n.check_follows(&m).unwrap_err();
        assert!(e.contains("first own segment changed"), "{e}");
    }

    /// A branch of volume 2, which is one of volume 1. It has 300 blocks of
    /// them, and 20 in a segment of its own.
    fn branch() -> Manifest {
        let mut m = Manifest {
            generation: 4,
            next_snap: 1,
            snaps: SnapHead::default(),
            deferred_free: [vec![], vec![700..702]],
            copy_from: 0,
            old_epochs: vec![],
            successor: None,
            next_block: 8 * 512,
            blocks_in_use: 320,
            table: Arc::new(TableRoot::new(512, 6)),
            ..full()
        };
        m.lineage = Some(Lineage {
            inherited: 300,
            ancestors: [(1, 2), (2, 6)]
                .map(|(n, end)| Ancestor {
                    volume: [n; 16],
                    end,
                })
                .to_vec(),
            entry: entry_key(5, 3),
        });
        add_segment(&mut m, 7, 20);
        m
    }

    fn add_segment(m: &mut Manifest, segno: u64, held: u16) {
        let entry = Entry {
            held,
            live: Live::first(held),
            at: at_epoch(3),
            dead: None,
        };
        let table = Arc::make_mut(&mut m.table);
        table.record(Change::Add { segno, entry }).unwrap();
    }

    /// `m` with a copy of all that it used of other volumes, in segment 3.
    fn detached(m: &Manifest) -> Manifest {
        let mut m = m.clone();
        add_segment(&mut m, 3, 300);
        m.lineage = Some(Lineage {
            inherited: 0,
            ancestors: vec![],
            entry: 0,
        });
        m
    }

    #[test]
    fn a_lineage_is_stored_and_read_back() {
        let plain = Manifest {
            lineage: None,
            ..branch()
        };
        let plain = plain.encode().len();
        let mut many = branch();
        let l = many.lineage.as_mut().unwrap();
        let volume = |n| [n as u8 + 1; 16];
        l.ancestors = (0..MAX_ANCESTORS)
            .map(|n| Ancestor {
                volume: volume(n + 20),
                end: 1 + n as u64 / 3,
            })
            .collect();
        let mut one = branch();
        one.lineage.as_mut().unwrap().ancestors.remove(0);
        for (m, ancestors) in [(&one, 1), (&branch(), 2), (&many, 16)] {
            assert_eq!(m.ancestors().len(), ancestors);
            let raw = m.encode();
            assert_eq!(raw.len(), plain + 6 + 46 + 24 * (ancestors - 1));
            let got = Manifest::decode(&raw).unwrap();
            assert_eq!(&got, m);
            assert_eq!((got.inherited(), got.writable), (300, true));
        }
        let m = detached(&branch());
        let got = Manifest::decode(&m.encode()).unwrap();
        assert_eq!(got, m);
        assert!(got.writable && got.ancestors().is_empty());

        // The first one of a branch, with one user.
        let first = Manifest {
            generation: 1,
            epoch: 1,
            deferred_free: Default::default(),
            next_block: 6 * 512,
            table: Arc::new(TableRoot::new(512, 6)),
            blocks_in_use: 300,
            quota_usage: vec![(1000, 290)],
            roots: Roots {
                snaps: TreeRoot::default(),
                ..full().roots
            },
            ..one
        };
        let raw = first.encode();
        assert!(raw.len() < 600, "{} bytes", raw.len());
        assert_eq!(Manifest::decode(&raw).unwrap(), first);
    }

    #[test]
    fn validate_rejects_a_wrong_lineage() {
        fn of(m: &mut Manifest) -> &mut Lineage {
            m.lineage.as_mut().unwrap()
        }
        let good = branch();
        good.validate().unwrap();
        detached(&good).validate().unwrap();
        let wrong = |what: &str, spoil: fn(&mut Manifest)| {
            let mut m = good.clone();
            spoil(&mut m);
            m.validate().expect_err(what);
        };
        wrong("none", |m| m.lineage = None);
        let mut m = full();
        m.lineage = good.lineage.clone();
        m.validate().expect_err("no segments of others");
        wrong("17 ancestors", |m| {
            let other = |n: u8| Ancestor {
                volume: [n + 20; 16],
                end: 6,
            };
            of(m).ancestors = (0..17).map(other).collect()
        });
        wrong("not in order", |m| of(m).ancestors[0].end = 7);
        wrong("an end of 0", |m| of(m).ancestors[0].end = 0);
        wrong("a gap before the own ones", |m| of(m).ancestors[1].end = 5);
        wrong("beyond the own ones", |m| of(m).ancestors[1].end = 7);
        wrong("no uuid", |m| of(m).ancestors[0].volume = [0; 16]);
        wrong("twice", |m| of(m).ancestors[0].volume = [2; 16]);
        wrong("of itself", |m| of(m).ancestors[1].volume = m.uuid);
        wrong("no entry", |m| of(m).entry = 0);
        wrong("no bit 62", |m| of(m).entry ^= 1 << 62);
        wrong("bit 63", |m| of(m).entry |= 1 << 63);
        wrong("snapshot 0", |m| of(m).entry = entry_key(0, 7));
        wrong("blocks of nobody", |m| of(m).ancestors.clear());
        wrong("an entry of nobody", |m| {
            *m = detached(m);
            of(m).entry = entry_key(5, 3);
        });
        wrong("inherited, but of nobody", |m| {
            *m = detached(m);
            of(m).inherited = 1;
        });
        wrong("more inherited than in use", |m| of(m).inherited = 321);
        wrong("one inherited too many", |m| of(m).inherited += 1);
        wrong("one in use too many", |m| m.blocks_in_use += 1);
        wrong("no inodes", |m| m.roots.inodes = TreeRoot::default());
        wrong("no names", |m| m.roots.dirs = TreeRoot::default());
        wrong("no extents", |m| m.roots.extents = TreeRoot::default());
        let mut m = good.clone();
        m.roots.snaps = TreeRoot::default();
        m.validate().expect("no tree of snapshots yet");
        // Two branches, and nothing written between them.
        of(&mut m).ancestors[0].end = 6;
        m.validate().expect("an empty range");
        // No other volume is without that tree, but for one without anything.
        let mut m = full();
        m.validate().unwrap();
        m.snaps = SnapHead::default();
        m.validate().unwrap();
        m.roots.snaps = TreeRoot::default();
        let e = m.validate().unwrap_err();
        assert_eq!(e, "the tree of snapshots has no node");
        let none = Manifest::genesis(VolumeId([1; 16]), "n", 10);
        none.validate().expect("the template");
    }

    #[test]
    fn a_lineage_changes_only_by_falling() {
        fn of(m: &mut Manifest) -> &mut Lineage {
            m.lineage.as_mut().unwrap()
        }
        let prev = branch();
        let next = |change: fn(&mut Manifest)| {
            let mut n = prev.next();
            change(&mut n);
            n.check_follows(&prev)
        };
        next(|_| {}).unwrap();
        next(|m| of(m).inherited -= 300).unwrap();
        next(|m| of(m).inherited += 1).unwrap_err();
        next(|m| m.lineage = None).unwrap_err();
        next(|m| of(m).entry += 1).unwrap_err();
        next(|m| of(m).ancestors[0].end = 1).unwrap_err();
        next(|m| of(m).ancestors[0].volume = [3; 16]).unwrap_err();
        next(|m| *m = detached(m)).expect_err("the last generation used them");
        let m = full();
        let mut n = m.next();
        n.lineage = prev.lineage.clone();
        n.check_follows(&m).expect_err("no volume becomes a branch");

        // With nothing left of them they go, both at once.
        let mut prev = branch();
        of(&mut prev).inherited = 0;
        detached(&prev).next().check_follows(&prev).unwrap();
        let mut n = detached(&prev).next();
        of(&mut n).entry = of(&mut prev).entry;
        n.check_follows(&prev).unwrap_err();
        let gone = detached(&prev).next();
        prev.next().next().check_follows(&gone).unwrap_err();
        gone.next().check_follows(&gone).unwrap();
        for m in [gone.takeover("node-b"), gone.next()] {
            assert_eq!(m.lineage, gone.lineage);
        }
    }

    /// It would read zeros where the blocks of the parent are.
    #[test]
    fn a_build_without_the_section_refuses_it() {
        let raw = branch().encode();
        let p = &raw[raw.len() - (46 + 24)..];
        let rest = map_sections(&raw, |tag, p| (tag != TAG_LINEAGE).then(|| p.to_vec()));
        let with = |tag, p: &[u8]| {
            let raw = with_extra_section(&rest, tag, p);
            Manifest::decode(&raw).map_err(|e| e.to_string())
        };
        assert_eq!(with(TAG_LINEAGE, p).unwrap(), branch());
        // For a build that has never heard of it, its number is like this one.
        let e = with(TAG_LINEAGE + 0x100, p).unwrap_err();
        assert!(e.contains("manifest needs unknown section 0x8116"), "{e}");
        let e = with(TAG_LINEAGE, &[b"\x02\0", &p[2..]].concat()).unwrap_err();
        assert!(e.contains("a branch in a later format"), "{e}");
        let e = with(TAG_LINEAGE, &[p, b"\0"].concat()).unwrap_err();
        assert!(e.contains("trailing bytes"), "{e}");
        with(TAG_LINEAGE, &p[..p.len() - 1]).unwrap_err();
        let mut many = [p, &[7; 15 * 24]].concat();
        many[18..22].copy_from_slice(&17u32.to_le_bytes());
        let e = with(TAG_LINEAGE, &many).unwrap_err();
        assert!(e.contains("a branch of 17 volumes"), "{e}");
        // Without the section nobody knows whose the blocks are.
        let e = with(0x100, p).unwrap_err();
        assert!(e.contains("nothing says whose"), "{e}");
    }

    /// This build cannot go on with the copies, and can read the volume.
    #[test]
    fn a_detach_under_way_is_not_writable() {
        let mut m = branch();
        add_segment(&mut m, 3, 30);
        // The sum is not checked once a segment was copied.
        m.validate().unwrap();
        let got = Manifest::decode(&m.encode()).unwrap();
        assert!(!got.writable);
        m.writable = false;
        assert_eq!(got, m);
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
        assert!(ours
            .take_over_at(3, |_| Ok(take_as(MarkFate::NoMark)))
            .is_err());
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
