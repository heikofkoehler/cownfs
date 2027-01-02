//! Object volumes: the engine side of the shared, write-once design
//! (`docs/shared-object-design.md`; plan step 1d).
//!
//! An object volume has no superblock slots, lease block or bitmap. Its
//! commit point is a manifest created with create-if-absent; its blocks
//! live in write-once segments; its allocator is a bump pointer
//! ([`crate::space::BumpSpace`]). The engine does not know about object
//! stores: it talks to a [`VolumeSink`], which `churnfs-object`
//! implements on top of its manifest log and segment device.
//!
//! Commit sequence for an object volume:
//!
//! 1. `prepare_sync` (or `commit_async`) stages: it flushes dirty nodes,
//!    closes the open segments (`BumpSpace::seal`), calls
//!    [`VolumeSink::seal_below`] so the device stops accepting writes
//!    below the boundary, and captures the roots, the deferred-free
//!    queues and what changed in the space map. Nothing else is staged
//!    until step 3 is done.
//! 2. `write_sync` calls the device's `sync` (uploads the sealed
//!    segments), then [`VolumeSink::commit`] with the new
//!    [`VolumeCommit`]. [`SinkError::Fenced`] means another node owns
//!    the volume now: the `Fs` refuses everything from then on. After
//!    any other error the same commit is written again. A
//!    [`CommitHandle`](crate::engine::CommitHandle) does this step
//!    without the `Fs`, while others change it.
//! 3. `finish_sync` publishes the commit and wakes its waiters. It also
//!    releases blocks that the commit before had as freed, as many as the
//!    next commit has room for ([`VolumeSink::room`]). The others wait, and
//!    the oldest go first. So a commit stays small after the deletion of a
//!    large and scattered file. It always releases more pieces than the
//!    finished commit freed, so never more wait than the largest commit
//!    freed, counted in pieces, and the rest of a large deletion gets less
//!    with each commit. (Each open can add what the last commit freed,
//!    since both queues of the manifest are then one. Every commit after
//!    the first one of an owner makes the queue shorter again while it is
//!    longer than that.)
//!
//! # No freed block is lost or freed twice
//!
//! A commit has the change of the space map, not the map. The table of live
//! blocks of the newest manifest, plus the change in the commit in flight,
//! plus what was collected since, always give the blocks in use. A change
//! leaves the allocator only for the commit in flight, in a step that cannot
//! fail, and stays there until the manifest is in the log. A manifest is
//! created or not; a new owner goes on with the table and the deferred frees
//! of the newest one and nothing else.
//!
//! The stage finds a block that is twice among the deferred frees, and the
//! allocator one that is released twice between two commits. If a commit is in
//! between, the operation goes through and the sink finds it,
//! block by block: at once, or in a later commit, when that part of the table
//! is written. Then no commit succeeds any more, and nothing is deleted.

use std::fmt;
use std::io;
use std::ops::Range;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::space::{BumpSpace, SpaceDelta, SpaceTotals};

/// How far the owner's change values may run ahead of the newest manifest.
/// A new owner starts this much above that manifest, so it never issues a
/// value again that a lost owner gave to a client for a change that is gone.
pub const CHANGE_STEP: u64 = 1 << 30;

/// The same for the numbers of files. File handles name them, and clients keep
/// handles of files that were never committed: with a number that comes twice
/// such a handle leads to another file.
pub const INODE_STEP: u64 = 1 << 20;

/// The same for the numbers of snapshots.
pub const SNAP_STEP: u64 = 64;

/// The clock in nanoseconds since the epoch, as change values start at it.
pub fn now_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// One B-tree root as committed: root block, its generation, the
/// tree's entry count (of the extent tree: its data blocks), and how many nodes
/// it has. Nodes that only snapshots hold are not in that.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RootState {
    pub block: u64,
    pub gen: u32,
    pub len: u64,
    pub live_nodes: u64,
}

impl RootState {
    /// An empty tree that has no node, not even a root. Only the tree of
    /// snapshots may be one, in the first manifest of a branch: nothing is
    /// uploaded before that.
    pub fn is_none(&self) -> bool {
        *self == Self::default()
    }
}

/// Which tree a root belongs to. Stored in manifests: never use a number
/// for another tree.
pub type TreeId = u16;

pub mod tree {
    use super::TreeId;

    pub const INODES: TreeId = 1;
    pub const DIRS: TreeId = 2;
    pub const EXTENTS: TreeId = 3;
    pub const SNAPS: TreeId = 4;
    /// The blocks that only snapshots have. There from the first snapshot on.
    pub const DEAD: TreeId = 5;
}

/// The trees this build maintains. It may not change a volume with others.
pub const TREES: &[TreeId] = &[
    tree::INODES,
    tree::DIRS,
    tree::EXTENTS,
    tree::SNAPS,
    tree::DEAD,
];

/// What an open must know of the snapshots without reading their trees.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SnapHead {
    /// The newest snapshot that is not being deleted, and its boundary: what
    /// decides whether a block that leaves the live trees is free. 0 and 0 if
    /// there is none.
    pub newest: u64,
    pub boundary: u64,
    /// The tree of the dead lists has rows of unfinished work.
    pub work: bool,
    /// The names of the forks of all snapshots.
    pub forks: u64,
}

/// What the engine persists of an object volume, apart from the space map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeMeta {
    pub generation: u64,
    pub uuid: [u8; 16],
    /// The secret key for the hash of names ([`crate::siphash`]). Never changes.
    pub name_key: [u8; 16],
    /// Ascending by tree.
    pub roots: Vec<(TreeId, RootState)>,
    /// The owner may give out [`INODE_STEP`] numbers from here on before its
    /// next commit is in the log.
    pub next_inode: u64,
    pub next_snap: u64,
    /// `[0]` freed in this generation, `[1]` in earlier ones. Each ascending;
    /// its ranges neither overlap nor touch, and no block is in both.
    pub deferred_free: [Vec<Range<u64>>; 2],
    /// Highest timestamp (seconds) the volume has issued. Owners never
    /// issue an older one, so mtime and ctime never go backwards across a
    /// takeover.
    pub ts_high_water_secs: u64,
    /// The next NFS change value: all that this generation holds, and all
    /// that were issued before it was staged, are below. The owner may issue
    /// [`CHANGE_STEP`] more before its next commit is in the log.
    pub change_counter: u64,
    pub quota_usage: Vec<(u32, u64)>,
    pub snaps: SnapHead,
}

impl VolumeMeta {
    pub fn root(&self, id: TreeId) -> Option<&RootState> {
        self.roots.iter().find(|r| r.0 == id).map(|r| &r.1)
    }
}

/// A committed generation, to open a volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeState {
    pub meta: VolumeMeta,
    pub space: BumpSpace,
}

/// One commit. Its size follows the change, not the volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeCommit {
    pub meta: VolumeMeta,
    /// After this commit.
    pub totals: SpaceTotals,
    /// Since the commit before.
    pub delta: SpaceDelta,
    /// The number of the last change in it, by the log that the engine gives
    /// its changes to ([`crate::engine::Fs::set_change_log`]). None: it had none
    /// when this was staged.
    pub seq: Option<u64>,
    /// When the stage began, in seconds since 1970. Every change that was
    /// answered before is in this commit; one that was answered during its
    /// upload may not be.
    pub staged_secs: u64,
}

/// Why an object-volume commit failed.
#[derive(Debug)]
pub enum SinkError {
    /// Another node created this generation: this node was replaced.
    Fenced,
    Io(io::Error),
}

impl fmt::Display for SinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SinkError::Fenced => write!(f, "fenced: another node owns the volume"),
            SinkError::Io(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for SinkError {}

/// Where an object volume's commits go.
pub trait VolumeSink: Send + Sync {
    /// Stop accepting writes below `boundary` (a segment boundary); the
    /// next device `sync` uploads those segments.
    fn seal_below(&self, boundary: u64) -> io::Result<()>;

    /// Make `c` the generation `c.meta.generation`. Called after the
    /// device `sync` succeeded, so every block it references is durable.
    /// Generation 1 creates the volume. One call at a time; the `Fs` may
    /// change meanwhile. After [`SinkError::Io`] the next call has the same
    /// `c`, whether it was stored or not, and must not apply it twice.
    fn commit(&self, c: &VolumeCommit) -> Result<(), SinkError>;

    /// Whether a commit is worth making although nothing is dirty:
    /// garbage collection advances one step per generation, so an idle
    /// volume with GC work pending still has to commit now and then.
    /// `deferred_pending` says the deferred-free queues are not empty.
    /// Must not do I/O: it is called under the filesystem's lock, so a slow
    /// store would stop all requests.
    fn wants_commit(&self, deferred_pending: bool) -> bool {
        let _ = deferred_pending;
        false
    }

    /// In how many pieces the next commit may free blocks: runs of blocks
    /// within one segment. The commit that has just finished freed blocks in
    /// `freed` pieces, which now join those that wait. Must be more than
    /// that, or under a steady load ever more blocks wait. Must not do I/O.
    fn room(&self, freed: usize) -> usize {
        28_672.max(freed + 4096)
    }

    /// Will no commit of this owner succeed any more, because another node
    /// has the volume or it was handed off? Waiting for the store is
    /// pointless then. Must not do I/O or wait.
    fn gone(&self) -> bool {
        false
    }

    /// Has a planned move begun, so that the next commit names a new owner, or
    /// did the last one? The state it commits is final: a change made now
    /// would be lost. Must not do I/O or wait.
    fn moving(&self) -> bool {
        false
    }
}
