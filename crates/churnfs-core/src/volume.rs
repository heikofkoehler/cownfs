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
//!    closes the current segment (`BumpSpace::seal`), captures the roots,
//!    space map and deferred-free queues, and calls
//!    [`VolumeSink::seal_below`] so the device stops accepting writes
//!    below the boundary. Nothing else is staged until step 3 is done.
//! 2. `write_sync` calls the device's `sync` (uploads the sealed
//!    segments), then [`VolumeSink::commit`] with the new
//!    [`VolumeState`]. [`SinkError::Fenced`] means another node owns
//!    the volume now: the `Fs` refuses everything from then on. After
//!    any other error the same state is written again. A
//!    [`CommitHandle`](crate::engine::CommitHandle) does this step
//!    without the `Fs`, while others change it.
//! 3. `finish_sync` publishes the commit and wakes its waiters.

use std::fmt;
use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::space::BumpSpace;

/// How far the owner's change values may run ahead of the newest manifest.
/// A new owner starts this much above that manifest, so it never issues a
/// value again that a lost owner gave to a client for a change that is gone.
pub const CHANGE_STEP: u64 = 1 << 30;

/// The clock in nanoseconds since the epoch, as change values start at it.
pub fn now_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// One B-tree root as committed: root block, its generation, the
/// tree's entry count and live node count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RootState {
    pub block: u64,
    pub gen: u32,
    pub len: u64,
    pub live_nodes: u64,
}

/// Everything the engine persists in a commit of an object volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeState {
    pub generation: u64,
    pub uuid: [u8; 16],
    /// Inodes, directories, extents, snapshots.
    pub roots: [RootState; 4],
    pub next_inode: u64,
    pub next_snap: u64,
    pub space: BumpSpace,
    /// `[0]` freed in this generation, `[1]` in the previous one.
    pub deferred_free: [Vec<u64>; 2],
    /// Highest timestamp (seconds) the volume has issued. Owners never
    /// issue an older one, so mtime and ctime never go backwards across a
    /// takeover.
    pub ts_high_water_secs: u64,
    /// The next NFS change value: all that this generation holds, and all
    /// that were issued before it was staged, are below. The owner may issue
    /// [`CHANGE_STEP`] more before its next commit is in the log.
    pub change_counter: u64,
    pub quota_usage: Vec<(u32, u64)>,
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

    /// Commit `state` as generation `state.generation`. Called after the
    /// device `sync` succeeded, so every block the state references is
    /// durable. Generation 1 creates the volume. One call at a time; the
    /// `Fs` may change meanwhile.
    fn commit(&self, state: &VolumeState) -> Result<(), SinkError>;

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
