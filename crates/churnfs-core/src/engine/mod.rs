//! The churnfs filesystem engine: inodes, directories, and extents on top of
//! four copy-on-write B-trees, with transactional commit via the ping-pong
//! superblock of an image file, or the manifest of an object volume.
//!
//! *Committed* data blocks are never overwritten in place: a write allocates
//! fresh blocks, updates the extent tree, and frees the old blocks. Only a
//! block that was allocated since the last commit, and that no snapshot uses,
//! is written again in its place. A crash before [`Fs::commit`] can therefore
//! never expose torn data: the previous generation is always intact.

use std::io;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Mutex};

use std::time::{SystemTime, UNIX_EPOCH};

use crate::block::{BlockDevice, FileDevice};
use crate::btree::{BTree, NodeId, Step};
use crate::health::{is_outage, missing_object, MissingObject, PatientDevice, StoreHealth};
use crate::space::BlockUse;
use crate::store::{self, BlockArena, BlockCodec, Shared, StoreError};
use crate::superblock::{self, Superblock};
pub use crate::txg::TxgCoord;
use crate::volume::{now_nanos, RootState, INODE_STEP, SNAP_STEP};
use crate::wanted;
use crate::BLOCK_SIZE;

mod check;
mod commit;
mod dead_lists;
mod dirs;
mod files;
mod forks;
#[cfg(test)]
mod full_disk;
mod record;
#[cfg(test)]
mod replay_model;
#[cfg(test)]
mod runs;
#[cfg(test)]
mod snapshot_model;
mod snapshots;

pub use check::CheckReport;
pub use commit::CommitHandle;
use dead_lists::{DeadKey, DeadTree};
pub use dirs::Listed;
pub use forks::{
    entry_key, least_fork_blocks, Allowance, ForkEntry, ForkExpiry, ForkLevel, ForkMade, NewFork,
    ENTRY_BIT, SLOT_BITS,
};
pub use record::{ChangeLog, LogPosition, Op, Record};
pub use snapshots::{
    check_snapshot_name, Made, MadeBy, SnapEntry, SnapInfo, SnapOrigin, SnapStart,
};
pub(crate) use snapshots::{wrong, Fate, Newest, Wrong};

pub const ROOT_INO: u64 = 1;

/// Largest size of a file (1 PiB). Offsets up to here cannot overflow
/// anywhere in the engine.
pub const MAX_FILE_SIZE: u64 = 1 << 50;

/// End of a write of `len` bytes at `offset`, if a file may be that long.
pub fn write_end(offset: u64, len: usize) -> Result<u64, FsError> {
    match offset.checked_add(len as u64) {
        Some(end) if end <= MAX_FILE_SIZE => Ok(end),
        _ => Err(FsError::FileTooBig),
    }
}

/// May a file of `old` bytes be resized to `new`? One that is above the
/// limit already may still shrink.
pub fn check_new_size(old: u64, new: u64) -> Result<(), FsError> {
    if new > MAX_FILE_SIZE && new > old {
        return Err(FsError::FileTooBig);
    }
    Ok(())
}

/// File types (also used as NFSv4 file type values).
pub const FTYPE_FILE: u8 = 1;
pub const FTYPE_DIR: u8 = 2;
pub const FTYPE_SYMLINK: u8 = 3;

/// B-tree minimum degrees, sized so `2T-1` keys fit in a 4 KiB node block
/// (see `store::max_keys_per_node`; asserted by `BlockArena::new`).
pub const T_INODE: usize = 13;
pub const T_DIR: usize = 23;
pub const T_EXTENT: usize = 42;
pub const T_SNAP: usize = 14;

pub type InodeTree = BTree<u64, Inode, BlockArena<u64, Inode>, T_INODE>;
pub type DirTree = BTree<DirKey, DirRecord, BlockArena<DirKey, DirRecord>, T_DIR>;
pub type ExtentTree = BTree<ExtentKey, Extent, BlockArena<ExtentKey, Extent>, T_EXTENT>;
pub type SnapTree = BTree<u64, SnapRecord, BlockArena<u64, SnapRecord>, T_SNAP>;

/// Free blocks from which on space is short. More than one change of the trees
/// can need, so that their height is looked up only below.
pub const SHORT: u64 = 1024;

/// Levels of the trees.
#[derive(Clone, Copy)]
struct Heights {
    inodes: u64,
    dirs: u64,
    extents: u64,
    snaps: u64,
    /// 0 if there is no such tree: in an image, and in a volume that never
    /// had a snapshot.
    dead: u64,
    /// Snapshots have companion records (see [`snapshots::SnapInfo`]).
    companions: bool,
}

/// What a change does to the trees, in this order (see [`Fs::foresee`]).
#[derive(Default)]
struct Ahead {
    inodes: Vec<Step<u64, Inode>>,
    dirs: Vec<Step<DirKey, DirRecord>>,
    extents: Vec<Step<ExtentKey, Extent>>,
    snaps: Vec<Step<u64, SnapRecord>>,
    dead: Vec<Step<DeadKey, u64>>,
}

impl Ahead {
    /// One name less for the file `ino`, and no file if it was the last.
    fn drop_link(&mut self, ino: u64, inode: &Inode) {
        if inode.nlink <= 1 {
            let key = |off| ExtentKey { ino, off };
            self.extents.push(Step::RemoveRange(key(0), key(u64::MAX)));
            self.inodes.push(Step::Remove(ino));
        }
    }

    /// Remove the empty directory `ino`, but not its name.
    fn drop_dir(&mut self, ino: u64) {
        self.inodes.push(Step::Remove(ino));
    }
}

/// A change that needs all its space before it begins, so that without space
/// nothing changes (see [`Fs::check_space`]).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    /// Create, mkdir, link, or a rename that replaces nothing.
    Names,
    /// A symlink with a target of so many blocks.
    Symlink(u64),
    /// A rename that replaces a file or a directory.
    RenameOver,
    /// Write the file of all extended attributes again: its blocks now (None:
    /// there is no such file) and then.
    Xattrs(Option<u64>, u64),
    /// With so many companion records; 0 in an image.
    SnapshotCreate(u64),
    /// The name of a fork, and the number of them in the record of its snapshot.
    ForkAdd,
    // These only take away.
    Unlink,
    Rmdir,
    /// Make a file smaller.
    Truncate,
    /// Any other change of an inode.
    Setattr,
    SnapshotDelete,
}

impl Change {
    /// The most blocks it may allocate in trees of these heights. Per level,
    /// an insert allocates 2 nodes, a removal of any size 2, and storing a
    /// value again 1. An insert may need 1 for a new root; a removal copies
    /// no neighbour of the root. What was stored once in this operation can
    /// be stored again for nothing.
    fn blocks(self, h: Heights) -> u64 {
        let insert = |levels: u64| 2 * levels + 1;
        let remove = |levels: u64| 2 * levels - 1;
        // New blocks at one place of a file, which fill new nodes at least
        // half.
        let write = |blocks: u64| blocks + insert(h.extents) + 2 * blocks / T_EXTENT as u64;
        match self {
            // A create adds a name and an inode and stores one; a rename
            // moves a name and stores three. All records of a name go in
            // between the same two others, so together they take no more than
            // one: the nodes on the way are copied once, and a node that was
            // split has room for the rest (see `MAX_PARTS`).
            Change::Names => {
                let create = insert(h.dirs) + insert(h.inodes) + h.inodes;
                create.max(remove(h.dirs) + insert(h.dirs) + 3 * h.inodes)
            }
            Change::Symlink(blocks) => Change::Names.blocks(h) + write(blocks),
            // A file goes with its extents.
            Change::RenameOver => Change::Names.blocks(h) + remove(h.extents) + 2 * h.inodes,
            Change::Xattrs(old, new) => {
                let create = old.map_or(Change::Names.blocks(h), |_| 0);
                create + h.inodes + remove(h.extents) + write(new)
            }
            // The record, and the others all in one place behind it.
            Change::SnapshotCreate(0) => insert(h.snaps),
            Change::SnapshotCreate(more) => {
                // And maybe the first node of the dead lists.
                let lists = (h.dead == 0) as u64;
                insert(h.snaps) + insert(h.snaps + 1) + 2 * more / T_SNAP as u64 + lists
            }
            Change::ForkAdd => insert(h.snaps) + h.snaps + 1,
            // The directory's inode is stored, the other one removed.
            Change::Unlink => remove(h.dirs) + remove(h.extents) + h.inodes + remove(h.inodes),
            Change::Rmdir => remove(h.dirs) + h.inodes + remove(h.inodes),
            // With a new last block, and that may be in the middle of an
            // extent: the rest of it goes, and it is split from what is before
            // it.
            Change::Truncate => h.inodes + remove(h.extents) + 1 + h.extents + 1,
            Change::Setattr => h.inodes,
            // It marks the snapshot and adds a row of work.
            Change::SnapshotDelete if h.companions => h.snaps + insert(h.dead),
            Change::SnapshotDelete => remove(h.snaps),
        }
    }

    /// The free blocks it must leave, so that a full disk can always be
    /// emptied. Whatever adds something leaves enough to take something away;
    /// that in turn leaves enough to delete a snapshot, the only way out once
    /// snapshots hold everything. (An object volume can always do that, and
    /// uses these blocks for the rows of the dead lists.) Counted for trees one level higher, since
    /// this change may make them grow.
    fn leaves(self, h: Heights) -> u64 {
        let up = Heights {
            inodes: h.inodes + 1,
            dirs: h.dirs + 1,
            extents: h.extents + 1,
            snaps: h.snaps + 1,
            dead: h.dead + 1,
            ..h
        };
        let snapshot = Change::SnapshotDelete.blocks(up);
        match self {
            Change::SnapshotDelete => 0,
            Change::Unlink | Change::Rmdir | Change::Truncate | Change::Setattr => snapshot,
            Change::Xattrs(Some(old), new) if new <= old => snapshot,
            _ => {
                let most = [Change::Unlink, Change::Rmdir, Change::Truncate].map(|c| c.blocks(up));
                snapshot + most.into_iter().max().unwrap_or(0)
            }
        }
    }
}

/// Tree roots captured at a commit point. Used as the base for
/// incremental replication: `Fs::diff_roots` returns the blocks changed
/// since these roots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FsRoots {
    pub inode: NodeId,
    pub dir: NodeId,
    pub extent: NodeId,
    pub snap: NodeId,
}

/// Deterministic crash-injection point for P7 hardening tests.
///
/// When armed via `Fs::set_fault_point`, the next `commit()` aborts with
/// `FsError::InjectedFault` *before* completing the named stage, leaving
/// on-disk state exactly as a real crash at that point would. The test then
/// drops the `Fs` without retrying and reopens: recovery must select either
/// the old or the new generation, never a torn state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultPoint {
    /// After B-tree nodes are flushed, before the bitmap is persisted.
    AfterFlush,
    /// After the bitmap is persisted, before the device sync.
    AfterBitmap,
    /// After the device sync, before the superblock slot flip.
    AfterSync,
    /// After the new superblock slot is written, before the quota table.
    /// The new generation may be visible on reopen (slot in page cache).
    AfterSlotWrite,
    /// After the quota table is persisted in the slot padding, before the
    /// final device sync.
    AfterQuotaTable,
    /// After the final device sync: the commit is fully durable; the
    /// injected error tests abort-path idempotency after durability.
    AfterFinalSync,
}

#[derive(Debug)]
pub enum FsError {
    Store(StoreError),
    NotFound,
    AlreadyExists,
    NotDir,
    NotFile,
    NotEmpty,
    BadName,
    NoSpace,
    Invalid(String),
    /// Data block checksum mismatch (bit rot detected).
    Corrupt(String),
    /// Deterministic fault injected by `Fs::set_fault_point` (P7).
    InjectedFault(FaultPoint),
    /// Per-UID block quota exceeded.
    QuotaExceeded,
    /// The file would be longer than [`MAX_FILE_SIZE`].
    FileTooBig,
    /// Full bitmap block failed CRC32C verification (bit rot detected).
    /// `Fs::open` falls back to the older superblock generation.
    BitmapCorrupt,
    /// R6: commit refused — the lease epoch changed, meaning another node
    /// took the write lease (fencing). The caller must REOPEN the image
    /// (not just re-acquire); the in-memory state is stale and a re-acquire
    /// followed by commit would overwrite the new holder's generation.
    /// N12: re-acquiring on a fenced Fs is unsafe.
    Fenced,
    /// Nothing was changed: numbers or values run out until the next commit.
    /// Try again after it, without the lock.
    Later(&'static str),
    /// A change failed halfway with a storage error, so the state in memory
    /// is part old and part new. Nothing more is committed; the caller must
    /// reopen, which finds the last committed state.
    HalfApplied(String),
    /// R7: image uses an unknown incompat feature flag; refused to open.
    IncompatibleFeature(String),
    /// R7: filesystem opened read-only (unknown ro_compat flag, or
    /// explicit read-only open); mutation refused.
    ReadOnly,
    /// P0: image is already open for writing by another process on this
    /// host (exclusive-open lock). Multiple writers are not allowed.
    Locked(String),
}

impl FsError {
    /// Is it only that the store does not answer (see [`crate::health`])?
    pub fn is_outage(&self) -> bool {
        matches!(self, FsError::Store(StoreError::Io(e)) if is_outage(e))
    }

    /// The object that the store does not have, if that is the reason.
    pub fn missing_object(&self) -> Option<&MissingObject> {
        match self {
            FsError::Store(StoreError::Io(e)) => missing_object(e),
            _ => None,
        }
    }
}

impl std::fmt::Display for FsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FsError::Store(e) => write!(f, "{e}"),
            FsError::NotFound => write!(f, "no such file or directory"),
            FsError::AlreadyExists => write!(f, "file exists"),
            FsError::NotDir => write!(f, "not a directory"),
            FsError::NotFile => write!(f, "not a regular file"),
            FsError::NotEmpty => write!(f, "directory not empty"),
            FsError::InjectedFault(p) => write!(f, "injected fault at {p:?}"),
            FsError::QuotaExceeded => write!(f, "disk quota exceeded"),
            FsError::FileTooBig => write!(f, "file too large"),
            FsError::BitmapCorrupt => write!(f, "bitmap CRC mismatch"),
            FsError::Fenced => write!(f, "fenced: lease lost to another node"),
            FsError::Later(s) => write!(f, "{s} wait for a commit"),
            FsError::HalfApplied(s) => {
                write!(f, "a change failed halfway ({s}); reopen the filesystem")
            }
            FsError::IncompatibleFeature(s) => write!(f, "incompatible feature flags: {s}"),
            FsError::ReadOnly => write!(f, "filesystem is read-only"),
            FsError::BadName => write!(f, "invalid file name"),
            FsError::NoSpace => write!(f, "no space left on device"),
            FsError::Invalid(s) => write!(f, "invalid: {s}"),
            FsError::Corrupt(s) => write!(f, "corrupt: {s}"),
            FsError::Locked(s) => write!(f, "locked: {s}"),
        }
    }
}

impl std::error::Error for FsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            FsError::Store(e) => Some(e),
            _ => None,
        }
    }
}

impl From<StoreError> for FsError {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::NoSpace => FsError::NoSpace,
            other => FsError::Store(other),
        }
    }
}

impl From<io::Error> for FsError {
    fn from(e: io::Error) -> Self {
        FsError::Store(StoreError::Io(e))
    }
}

// ---------------------------------------------------------------------------
// Records
// ---------------------------------------------------------------------------

/// Flag of an inode: the directory tree below it is frozen. Reserved for
/// dividing a volume; this build does not enforce it, so it is not in
/// [`KNOWN_INODE_FLAGS`].
pub const INODE_FROZEN: u32 = 1;

/// The inode flags this build enforces. It never writes to a volume again
/// once it was about to change an inode with another one. That is the second
/// line of defence: the commit that first sets a new flag must also write a
/// write-critical manifest section (or, on an image, an `ro_compat` bit), so
/// that an older build does not open the volume for writing at all.
pub const KNOWN_INODE_FLAGS: u32 = 0;

/// Inode record, 128 bytes on disk. Free: 57..64 and 84..128, zero. 88..104
/// is meant for the uuid of a junction (another volume).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Inode {
    pub mode: u32, // permission bits (file type lives in `ftype`)
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub size: u64,
    pub atime: u64, // seconds since epoch
    pub mtime: u64,
    pub ctime: u64,
    pub gen: u64, // inode generation (filehandle stale detection)
    pub ftype: u8,
    pub parent: u64, // parent inode (single-parent: no hardlinks in v1)
    /// NFS change attribute: a new number from the volume's counter for each
    /// change (see `Fs::stamp`). 0 in inodes older than the field.
    pub change: u64,
    /// `INODE_*`. Bits this build does not know are kept.
    pub flags: u32,
}

impl BlockCodec for Inode {
    const SIZE: usize = 128;
    fn encode(&self, out: &mut [u8]) {
        out[0..4].copy_from_slice(&self.mode.to_le_bytes());
        out[4..8].copy_from_slice(&self.uid.to_le_bytes());
        out[8..12].copy_from_slice(&self.gid.to_le_bytes());
        out[12..16].copy_from_slice(&self.nlink.to_le_bytes());
        out[16..24].copy_from_slice(&self.size.to_le_bytes());
        out[24..32].copy_from_slice(&self.atime.to_le_bytes());
        out[32..40].copy_from_slice(&self.mtime.to_le_bytes());
        out[40..48].copy_from_slice(&self.ctime.to_le_bytes());
        out[48..56].copy_from_slice(&self.gen.to_le_bytes());
        out[56] = self.ftype;
        out[64..72].copy_from_slice(&self.parent.to_le_bytes());
        out[72..80].copy_from_slice(&self.change.to_le_bytes());
        out[80..84].copy_from_slice(&self.flags.to_le_bytes());
    }
    fn decode(raw: &[u8]) -> Self {
        let u32_at = |o: usize| u32::from_le_bytes(raw[o..o + 4].try_into().unwrap());
        let u64_at = |o: usize| u64::from_le_bytes(raw[o..o + 8].try_into().unwrap());
        Inode {
            mode: u32_at(0),
            uid: u32_at(4),
            gid: u32_at(8),
            nlink: u32_at(12),
            size: u64_at(16),
            atime: u64_at(24),
            mtime: u64_at(32),
            ctime: u64_at(40),
            gen: u64_at(48),
            ftype: raw[56],
            parent: u64_at(64),
            change: u64_at(72),
            flags: u32_at(80),
        }
    }
}

/// Key of a directory record, 17 bytes. A name has one to five records, next
/// to each other.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DirKey {
    /// The inode of the directory.
    pub dir: u64,
    /// The place of the name in it: the hash of the name
    /// ([`crate::siphash::name_hash`]), then 8 bits of a number that tells
    /// names with one hash apart. It stays as long as the name does, and is
    /// the cookie of READDIR.
    pub slot: u64,
    pub part: u8,
}

impl BlockCodec for DirKey {
    const SIZE: usize = 17;
    fn encode(&self, out: &mut [u8]) {
        out[0..8].copy_from_slice(&self.dir.to_le_bytes());
        out[8..16].copy_from_slice(&self.slot.to_le_bytes());
        out[16] = self.part;
    }
    fn decode(raw: &[u8]) -> Self {
        DirKey {
            dir: u64::from_le_bytes(raw[0..8].try_into().unwrap()),
            slot: u64::from_le_bytes(raw[8..16].try_into().unwrap()),
            part: raw[16],
        }
    }
}

/// Directory record, 55 bytes. That of part 0 has the inode (8), the type
/// (1), the length of the name (1) and the beginning of the name (45), each
/// later one the next 55 bytes. What the name does not fill is zero.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirRecord([u8; 55]);

impl BlockCodec for DirRecord {
    const SIZE: usize = 55;
    fn encode(&self, out: &mut [u8]) {
        out[..Self::SIZE].copy_from_slice(&self.0);
    }
    fn decode(raw: &[u8]) -> Self {
        DirRecord(raw[..Self::SIZE].try_into().unwrap())
    }
}

/// What a name leads to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirEnt {
    pub ino: u64,
    pub typ: u8,
}

/// Extent key, 13 bytes: the inode and the number of the extent's first block in
/// the file (5 bytes, which [`MAX_FILE_SIZE`] leaves room in).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExtentKey {
    pub ino: u64,
    /// Only the end of a range in memory is above 40 bits.
    pub off: u64,
}

impl BlockCodec for ExtentKey {
    const SIZE: usize = 13;
    fn encode(&self, out: &mut [u8]) {
        assert!(self.off < 1 << 40, "file block {}", self.off);
        out[0..8].copy_from_slice(&self.ino.to_le_bytes());
        out[8..13].copy_from_slice(&self.off.to_le_bytes()[..5]);
    }
    fn decode(raw: &[u8]) -> Self {
        let mut off = [0; 8];
        off[..5].copy_from_slice(&raw[8..13]);
        ExtentKey {
            ino: u64::from_le_bytes(raw[0..8].try_into().unwrap()),
            off: u64::from_le_bytes(off),
        }
    }
}

/// Blocks in one extent, at most. An extent never crosses a multiple of this
/// in its file, and in an object volume it lies in one segment.
pub const RUN: u64 = 4;
/// The bits of a block number in an extent; the two above are its length.
const PLACE_BITS: u32 = 54;

/// Extent value, 23 bytes: 1 to [`RUN`] blocks that follow each other on the
/// disk and in the file, each with the CRC32C of its content. 0 is for none:
/// then it is not checked. All 23 bytes mean something.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extent {
    /// The first block, and above it how many follow it.
    place: u64,
    /// Those of blocks that it does not have are 0.
    sums: [u32; RUN as usize],
}

impl Extent {
    pub fn one(blk: u64, sum: u32) -> Self {
        Self::run(blk, &[sum])
    }

    /// The blocks from `blk` on, one for each of `sums`.
    pub fn run(blk: u64, sums: &[u32]) -> Self {
        let len = sums.len() as u64;
        assert!((1..=RUN).contains(&len), "an extent of {len} blocks");
        assert!(blk < 1 << PLACE_BITS, "an extent at block {blk}");
        let mut all = [0; RUN as usize];
        all[..sums.len()].copy_from_slice(sums);
        Extent {
            place: blk | (len - 1) << PLACE_BITS,
            sums: all,
        }
    }

    #[allow(clippy::len_without_is_empty)] // never empty
    pub fn len(&self) -> u64 {
        (self.place >> PLACE_BITS) + 1
    }

    pub fn blocks(&self) -> Range<u64> {
        let first = self.place & ((1 << PLACE_BITS) - 1);
        first..first + self.len()
    }

    /// One for each block.
    pub fn sums(&self) -> &[u32] {
        &self.sums[..self.len() as usize]
    }

    /// The blocks `r` of it, counted from its first one.
    fn part(&self, r: Range<u64>) -> Self {
        let mut sums = [0; RUN as usize];
        let old = &self.sums()[r.start as usize..r.end as usize];
        sums[..old.len()].copy_from_slice(old);
        // No assertion about what was read: a damaged number stays one.
        let first = (self.blocks().start + r.start) & ((1 << PLACE_BITS) - 1);
        Extent {
            place: first | (r.end - r.start - 1) << PLACE_BITS,
            sums,
        }
    }

    fn with_sum(mut self, i: u64, sum: u32) -> Self {
        assert!(i < self.len());
        self.sums[i as usize] = sum;
        self
    }
}

/// The first file block that an extent with the file block `off` may begin at.
fn window(off: u64) -> u64 {
    off & !(RUN - 1)
}

impl BlockCodec for Extent {
    const SIZE: usize = 23;
    fn encode(&self, out: &mut [u8]) {
        out[0..7].copy_from_slice(&self.place.to_le_bytes()[..7]);
        for (out, sum) in out[7..].chunks_exact_mut(4).zip(self.sums) {
            out.copy_from_slice(&sum.to_le_bytes());
        }
    }
    fn decode(raw: &[u8]) -> Self {
        let mut place = [0; 8];
        place[..7].copy_from_slice(&raw[0..7]);
        let sum = |i: usize| u32::from_le_bytes(raw[7 + i * 4..11 + i * 4].try_into().unwrap());
        Extent {
            place: u64::from_le_bytes(place),
            sums: std::array::from_fn(sum),
        }
    }
}

/// Snapshot record, 124 bytes: the three tree roots (+ generations, lengths)
/// captured at snapshot time, plus a name. The length of the extent tree is its
/// number of data blocks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapRecord {
    pub roots: [u64; 3],
    pub root_gens: [u32; 3],
    pub lens: [u64; 3],
    pub name: [u8; 64],
}

impl BlockCodec for SnapRecord {
    const SIZE: usize = 124;
    fn encode(&self, out: &mut [u8]) {
        for (i, r) in self.roots.iter().enumerate() {
            out[i * 8..i * 8 + 8].copy_from_slice(&r.to_le_bytes());
        }
        for (i, g) in self.root_gens.iter().enumerate() {
            out[24 + i * 4..24 + i * 4 + 4].copy_from_slice(&g.to_le_bytes());
        }
        for (i, l) in self.lens.iter().enumerate() {
            out[36 + i * 8..36 + i * 8 + 8].copy_from_slice(&l.to_le_bytes());
        }
        out[60..124].copy_from_slice(&self.name);
    }
    fn decode(raw: &[u8]) -> Self {
        let mut roots = [0u64; 3];
        let mut root_gens = [0u32; 3];
        let mut lens = [0u64; 3];
        for i in 0..3 {
            roots[i] = u64::from_le_bytes(raw[i * 8..i * 8 + 8].try_into().unwrap());
            root_gens[i] = u32::from_le_bytes(raw[24 + i * 4..24 + i * 4 + 4].try_into().unwrap());
            lens[i] = u64::from_le_bytes(raw[36 + i * 8..36 + i * 8 + 8].try_into().unwrap());
        }
        SnapRecord {
            roots,
            root_gens,
            lens,
            name: raw[60..124].try_into().unwrap(),
        }
    }
}

fn now_secs() -> u64 {
    #[cfg(test)]
    if let Some(now) = tests::CLOCK.get() {
        tests::CLOCK.set(Some(now + 1));
        return now;
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// The tree of snapshots of an object volume that has none.
fn no_snapshots(shared: &Arc<Mutex<Shared>>) -> Result<SnapTree, FsError> {
    let arena = BlockArena::new(Arc::clone(shared), T_SNAP).apart_from_snapshots();
    let (arena, root) = arena.with_root()?;
    Ok(SnapTree::open(arena, root, 0).counted(1))
}

/// The tree of an object volume with root `r`. `apart`: no snapshot has nodes
/// of it, see [`BlockArena::apart_from_snapshots`].
fn volume_tree<K, V, const T: usize>(
    shared: &Arc<Mutex<Shared>>,
    r: &RootState,
    apart: bool,
) -> BTree<K, V, BlockArena<K, V>, T>
where
    K: BlockCodec + Ord + Clone,
    V: BlockCodec + Clone,
{
    let mut arena = BlockArena::new(Arc::clone(shared), T);
    if apart {
        arena = arena.apart_from_snapshots();
    }
    let (idx, gen) = (r.block, r.gen);
    BTree::open(Arc::new(arena), NodeId { idx, gen }, r.len as usize).counted(r.live_nodes)
}

// ---------------------------------------------------------------------------
// Fs
// ---------------------------------------------------------------------------

pub struct Fs {
    shared: Arc<Mutex<Shared>>,
    /// P4: direct device handle for reads, bypassing the Shared mutex.
    /// Same Arc as `shared.dev`.
    dev: Arc<dyn BlockDevice>,
    /// R6: image path, for lease-block I/O (separate O_DIRECT fd) and
    /// the exclusive-open lock file. None for device-based opens
    /// ([`Fs::format_on`]/[`Fs::open_on`]), which do lease I/O through
    /// the device and take no lock file.
    image_path: Option<std::path::PathBuf>,
    /// P0: exclusive-open lock file (<image>.lock). Held for the Fs
    /// lifetime when opened for writing; prevents multiple writers on
    /// the same host. None for read-only opens.
    _lock_file: Option<std::fs::File>,
    /// R6: lease block number, if this image has one (R6+ formats).
    /// None on legacy images (detected by missing lease magic).
    lease_block: Option<u64>,
    /// R6: fencing epoch from our last `lease_acquire`. Commits refuse
    /// to run if the on-disk epoch changed (another node took the lease).
    lease_epoch: Option<u64>,
    /// R7: opened read-only (unknown `ro_compat` flags). Mutations are
    /// refused with `FsError::ReadOnly`.
    read_only: bool,
    sb: Superblock,
    active_slot: usize,
    inodes: InodeTree,
    dirs: DirTree,
    extents: ExtentTree,
    /// The data blocks in `extents`. Stored as its number of entries.
    file_blocks: u64,
    /// Blocks in one extent that a write makes, at most: [`RUN`], or fewer in a
    /// test.
    longest: u64,
    snaps: SnapTree,
    /// Object volume: the blocks that only snapshots have (see
    /// [`dead_lists`]). There from the first snapshot on. Locked because a
    /// stage adds to it; it is the first lock then, before those of a tree.
    dead: Mutex<Option<DeadTree>>,
    /// Object volume: the snapshots that are being deleted, in the order in
    /// which that is done.
    closing: Vec<u64>,
    /// That does not go on before the next open (see [`Fs::snapshot_work`]).
    deletion_stopped: bool,
    next_inode: u64,
    next_snap: u64,
    /// The first file number that may not be given out yet: an owner that
    /// crashes may have given out all below (see [`Fs::next_inode_number`]).
    inode_limit: u64,
    /// The same for snapshots.
    snap_limit: u64,
    /// Image: file handles with its numbers are given out (see
    /// [`Fs::numbers_go_out`]).
    numbers_out: bool,
    /// The data blocks that snapshots need. They stay allocated when the
    /// live tree frees them, and return to `pending_free` once no snapshot
    /// (and not the live tree) references them. Only in memory.
    pinned: snapshots::Pinned,
    /// Transaction group coordination. Shared via Arc so the background
    /// sync thread and waiters can coordinate without the Fs lock.
    txg: Arc<TxgCoord>,
    /// Per-UID block quotas (uid -> max blocks). Empty = no limits.
    /// Configured at startup; in-memory only (not stored on disk).
    quotas: std::collections::HashMap<u32, u64>,
    /// Per-UID block usage (uid -> blocks used). Read from the stored table
    /// on open, or counted by a scan of the inodes if there is no usable
    /// one; updated on write/create/remove/truncate.
    quota_usage: std::collections::HashMap<u32, u64>,
    /// Extended attributes: (ino, name) -> value. Backed by the hidden
    /// `.xattrs` file in the root directory; S3: loaded lazily on first
    /// access (see `ensure_xattrs`).
    xattrs: std::collections::HashMap<(u64, Vec<u8>), Vec<u8>>,
    /// S3: whether `xattrs` has been loaded from the backing file.
    xattrs_loaded: bool,
    /// Always 0: every commit writes the full bitmap.
    /// P1: Mutex for commit_async(&self).
    commits_since_checkpoint: std::sync::Mutex<u64>,
    /// Bytes written by the last persist_bitmap (for benchmarking).
    /// P1: Mutex for commit_async(&self).
    last_bitmap_write_bytes: std::sync::Mutex<u64>,
    /// The commit in flight, shared with its [`CommitHandle`].
    commit_parts: Arc<CommitParts>,
    /// P9: uncommitted dirty bytes (backpressure): data, added by write(),
    /// and the tree nodes flushed for a commit. A finished commit subtracts
    /// what it staged. [`Fs::dirty_bytes`] adds the nodes not flushed yet.
    dirty_bytes: std::sync::atomic::AtomicU64,
    /// P9: dirty-bytes threshold above which changes get NFS4ERR_DELAY.
    /// Default 256 MiB; tests lower it via set_dirty_backpressure_threshold.
    dirty_backpressure_threshold: std::sync::atomic::AtomicU64,
    /// Blocks allocated in the current txg (not yet committed).
    /// In-place overwrites are only safe for these blocks.
    /// P1: Mutex because staging takes &self.
    txg_allocated: std::sync::Mutex<std::collections::HashSet<u64>>,
    /// True if the image has bitmap CRC sidecar areas (magic present).
    /// Without it CRC verification is skipped.
    has_bitmap_crcs: bool,
    /// Sequential readahead state. If a read starts where the last one of
    /// that inode ended, it's sequential and we prefetch.
    /// Guarded by Mutex for interior mutability (Fs::read takes &self).
    readahead: std::sync::Mutex<files::ReadAhead>,
    /// P2: count of physical sync_txg() calls (for group-commit testing).
    /// Incremented when sync_txg() does actual work (returns Ok(true)).
    sync_count: std::sync::atomic::AtomicU64,
    /// Object volume (plan step 1d): commits go to the manifest log
    /// through this sink instead of superblock slots. None for images.
    volume: Option<Arc<dyn crate::volume::VolumeSink>>,
    /// Object volume: `dev`, as the type that knows about outages.
    patient: Option<Arc<PatientDevice>>,
    /// Object volume: blocks were released after the last manifest was
    /// staged, so the in-memory space map is ahead of it.
    volume_released: std::sync::atomic::AtomicBool,
    /// Highest timestamp (seconds) issued. Restored from the manifest of
    /// an object volume so a new owner never issues an older one.
    ts_hwm: std::sync::atomic::AtomicU64,
    /// The next change value to issue (see [`Fs::stamp`]).
    change_counter: std::sync::atomic::AtomicU64,
    /// Object volume: `change_counter` in the newest manifest known to be in
    /// the log. The next owner starts [`crate::volume::CHANGE_STEP`] above it.
    change_landed: u64,
    /// The change attribute of the `.snapshots` directory.
    snaps_change: u64,
    /// The commit that closes this txg, or a later one, has the last change of
    /// the snapshots. See [`Fs::ticket_for_snapshots`].
    snaps_txg: u64,
    /// Names of forks of all snapshots (see [`forks`]).
    forks_total: u64,
    /// An operation was about to change an inode with flags this build does
    /// not know. Nothing is changed or committed after that.
    foreign_flags: std::sync::atomic::AtomicBool,
    /// Counts changes to the state outside the trees (allocator, quota
    /// usage, xattrs). See [`Fs::change`].
    changes: u64,
    /// The time of the change in progress, or 0. See [`Fs::now`].
    op_time: u64,
    /// Object volume: where the changes go (see [`Fs::set_change_log`]).
    log: Option<Box<record::LogState>>,
    /// See [`Fs::begin_replay`].
    replaying: Option<Box<record::Replaying>>,
    /// `change_count` when the newest commit was staged, or at the open.
    /// Written with the inflight lock held. See [`Fs::ticket_for_state`].
    staged_changes: std::sync::atomic::AtomicU64,
    /// Set once the change in progress has counted its space: `change_count`
    /// at that time. See [`Fs::check_space`].
    counted: Option<u64>,
    /// Set for good once a change failed halfway: the storage error.
    /// Nothing is staged or written after that.
    failed: Option<String>,
    /// Called once when `failed` is set (see [`Fs::set_on_failed`]).
    on_failed: Option<OnFailed>,
}

/// What the write phase of a commit shares with the `Fs`, so that it can
/// run without it (see [`CommitHandle`]).
#[derive(Default)]
struct CommitParts {
    /// The one commit that is staged and not yet finished. While it is
    /// here nothing else is staged, so its superblock slot, bitmap area
    /// and generation are its own. It leaves only through `finish_sync`,
    /// once it is written. Held while staging, never across an upload or
    /// fsync, and never together with `commit_mutex`.
    inflight: Mutex<Option<Arc<PreparedCommit>>>,
    /// Serializes the write phase. Lock order: the lock around the `Fs`
    /// first, then this one. Whoever holds this one without the `Fs` must
    /// not ask for the `Fs`.
    commit_mutex: Mutex<()>,
    /// Object volume: another node won a generation. Every later
    /// mutation and commit fails with [`FsError::Fenced`].
    volume_fenced: std::sync::atomic::AtomicBool,
}

/// See [`Fs::set_on_failed`].
pub type OnFailed = Arc<dyn Fn(&str) + Send + Sync>;

/// Name of the hidden file backing extended attributes.
pub const XATTR_FILE: &[u8] = b".xattrs";

/// Optional setattr fields.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SetAttrs {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub atime: Option<u64>,
    pub mtime: Option<u64>,
}

/// P1: One staged commit: everything the write phase needs, captured in one
/// step right after the flush. It never changes, so a failed write is
/// retried with exactly the same state.
pub struct PreparedCommit {
    pub(crate) new_sb: superblock::Superblock,
    pub(crate) slot: usize,
    /// E2: the txg this commit makes durable, closed when it was staged.
    /// Later writes join the next txg.
    pub(crate) txg: u64,
    /// Object volume: what the sink commits.
    pub(crate) volume_commit: Option<crate::volume::VolumeCommit>,
    /// Image: the quota table (a volume has it in `volume_commit`).
    quota_usage: std::collections::HashMap<u32, u64>,
    /// Length of `pending_free[0]` when staged. Later frees belong to the
    /// next commit.
    freed: usize,
    /// The field `dirty_bytes` of `Fs` when staged. Later changes are not in
    /// this commit.
    dirty_bytes: u64,
    /// Set once the commit is durable; only then may it be finished.
    written: std::sync::atomic::AtomicBool,
}

impl PreparedCommit {
    /// Object volume: what the sink gets (tests).
    #[doc(hidden)]
    pub fn volume_commit(&self) -> Option<&crate::volume::VolumeCommit> {
        self.volume_commit.as_ref()
    }
}

impl Fs {
    // -- lifecycle ---------------------------------------------------------

    /// P0: acquire an exclusive open lock for writing.
    /// Creates `<image>.lock` and holds a non-blocking exclusive flock.
    /// Returns None for read-only opens (multiple readers allowed).
    /// Fails if another writer holds the lock.
    fn acquire_open_lock(
        path: &std::path::Path,
        read_only: bool,
    ) -> Result<Option<std::fs::File>, FsError> {
        if read_only {
            return Ok(None);
        }
        // Test escape hatch: CHURNFS_SKIP_LOCK=1 bypasses the exclusive lock.
        // Used by r6_lease tests that simulate cross-host races with threads.
        if std::env::var("CHURNFS_SKIP_LOCK").is_ok() {
            return Ok(None);
        }
        let lock_path = {
            let mut p = path.as_os_str().to_owned();
            p.push(".lock");
            std::path::PathBuf::from(p)
        };
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .open(&lock_path)
            .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
        use fs2::FileExt;
        file.try_lock_exclusive().map_err(|_| {
            FsError::Locked(format!(
                "image {} is already open for writing",
                path.display()
            ))
        })?;
        Ok(Some(file))
    }

    /// Format a fresh filesystem with an empty root directory in the image
    /// file at `path`.
    /// Takes the exclusive-open lock; fails if another writer holds it.
    pub fn format(path: &Path, blocks: u64) -> Result<Self, FsError> {
        // P0: exclusive-open lock (fails if another writer holds it).
        let lock_file = Self::acquire_open_lock(path, false)?;
        let dev: Arc<dyn BlockDevice> = Arc::new(FileDevice::create(path, blocks)?);
        let mut fs = Self::format_on(dev, blocks)?;
        fs.image_path = Some(path.to_path_buf());
        fs._lock_file = lock_file;
        Ok(fs)
    }

    /// Format a fresh filesystem on any block device: a local image
    /// file, a fake object store, or a real object store. The on-disk
    /// format is identical regardless of device, so an image formatted
    /// here opens via [`Fs::open`] and vice versa. The device must
    /// report at least `blocks` blocks. No lock file is taken.
    pub fn format_on(dev: Arc<dyn BlockDevice>, blocks: u64) -> Result<Self, FsError> {
        if dev.block_count() < blocks {
            return Err(FsError::Invalid(
                "device smaller than requested filesystem size".into(),
            ));
        }
        let bblocks = store::bitmap_blocks_for(blocks);
        // slots + two alternating bitmap areas + two CRC sidecar areas
        let cb = superblock::bitmap_crc_blocks(bblocks);
        // R6: block 2 is the dedicated lease block; the bitmap starts at 3.
        let bitmap_start = 3;
        let reserved = bitmap_start + 2 * bblocks + 2 * cb;
        if blocks < reserved + 64 {
            return Err(FsError::Invalid("image too small to format".into()));
        }
        let mut bitmap = crate::bitmap::PagedBitmap::new(blocks, bblocks)
            .with_device(Arc::clone(&dev), bitmap_start);
        for b in 0..reserved {
            bitmap
                .set(b)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
        }
        // S4: persist the total free count in the superblock (P3 counter).
        bitmap.set_total_free(blocks - reserved);
        // Both areas and their checksums are written in full at the end, by
        // commit_to_slots.
        bitmap
            .flush_dirty()
            .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
        bitmap.mark_all_clean();
        // R6: initialize the lease block (empty holder, epoch 0).
        // Written through the device so device-based formats carry the
        // same lease block as path-based ones.
        crate::lease::write_lease_dev(
            dev.as_ref(),
            crate::lease::LEASE_BLOCK,
            &crate::lease::LeaseState::empty(),
        )
        .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
        let shared = Arc::new(Mutex::new(Shared::new(
            Arc::clone(&dev),
            crate::space::SpaceMap::Bitmap(bitmap),
        )));

        let (ia, iroot) = BlockArena::new_tree(Arc::clone(&shared), T_INODE)?;
        let (da, droot) = BlockArena::new_tree(Arc::clone(&shared), T_DIR)?;
        let (ea, eroot) = BlockArena::new_tree(Arc::clone(&shared), T_EXTENT)?;
        let (sa, sroot) = BlockArena::new_tree(Arc::clone(&shared), T_SNAP)?;

        let mut fs = Fs::assemble(
            Arc::clone(&shared),
            Arc::clone(&dev),
            Superblock::blank(blocks, bitmap_start, bblocks),
            (
                InodeTree::open(ia, iroot, 0),
                DirTree::open(da, droot, 0),
                ExtentTree::open(ea, eroot, 0),
                SnapTree::open(sa, sroot, 0),
            ),
            ROOT_INO + 1,
            1,
        );
        fs.lease_block = Some(crate::lease::LEASE_BLOCK);
        // S3: xattrs load lazily on first access (see ensure_xattrs).
        // Fresh format: nothing to load.
        fs.xattrs_loaded = true;
        fs.has_bitmap_crcs = true; // fresh format always has CRC sidecars

        fs.insert_root_dir()?;

        fs.sb.generation = 1;
        // Left from an earlier bitmap scheme: only tests read these fields.
        fs.sb.bitmap_full_gen = 1;
        fs.sb.bitmap_delta_gen = 1;
        fs.sb.bitmap_base_area = 0;
        fs.commit_to_slots()?;
        fs.all_is_staged();
        Ok(fs)
    }

    /// An `Fs` over `shared` with default runtime state: writable, no
    /// lock file, no lease, no object volume, slot 0, xattrs not loaded.
    /// Constructors override what differs.
    fn assemble(
        shared: Arc<Mutex<Shared>>,
        dev: Arc<dyn BlockDevice>,
        sb: Superblock,
        trees: (InodeTree, DirTree, ExtentTree, SnapTree),
        next_inode: u64,
        next_snap: u64,
    ) -> Fs {
        let (inodes, dirs, extents, snaps) = trees;
        // An image stores no counter. Its change values start at the clock:
        // fewer than one is issued per nanosecond, so they are above those
        // of every earlier open.
        let snaps_change = now_nanos();
        let (pinned, inode_limit, snap_limit) = match shared.lock().unwrap().space.bump() {
            Some(_) => (
                snapshots::Pinned::Below(Newest::default()),
                next_inode.saturating_add(INODE_STEP),
                next_snap.saturating_add(SNAP_STEP),
            ),
            None => (snapshots::Pinned::Blocks(None), u64::MAX, u64::MAX),
        };
        Fs {
            shared,
            dev,
            image_path: None,
            _lock_file: None,
            lease_block: None,
            lease_epoch: None,
            read_only: false,
            sb,
            active_slot: 0,
            inodes,
            dirs,
            extents,
            file_blocks: 0,
            longest: RUN,
            snaps,
            dead: Mutex::new(None),
            closing: Vec::new(),
            deletion_stopped: false,
            next_inode,
            next_snap,
            inode_limit,
            snap_limit,
            numbers_out: false,
            pinned,
            txg: Arc::new(TxgCoord::new()),
            quotas: std::collections::HashMap::new(),
            quota_usage: std::collections::HashMap::new(),
            xattrs: std::collections::HashMap::new(),
            xattrs_loaded: false,
            commits_since_checkpoint: std::sync::Mutex::new(0),
            last_bitmap_write_bytes: std::sync::Mutex::new(0),
            commit_parts: Default::default(),
            dirty_bytes: std::sync::atomic::AtomicU64::new(0),
            dirty_backpressure_threshold: std::sync::atomic::AtomicU64::new(256 * 1024 * 1024),
            txg_allocated: std::sync::Mutex::new(std::collections::HashSet::new()),
            has_bitmap_crcs: false,
            readahead: Default::default(),
            sync_count: std::sync::atomic::AtomicU64::new(0),
            volume: None,
            patient: None,
            volume_released: std::sync::atomic::AtomicBool::new(false),
            ts_hwm: std::sync::atomic::AtomicU64::new(0),
            change_counter: std::sync::atomic::AtomicU64::new(snaps_change + 1),
            change_landed: snaps_change + 1,
            snaps_change,
            snaps_txg: 0,
            forks_total: 0,
            foreign_flags: std::sync::atomic::AtomicBool::new(false),
            changes: 0,
            op_time: 0,
            log: None,
            replaying: None,
            staged_changes: std::sync::atomic::AtomicU64::new(0),
            counted: None,
            failed: None,
            on_failed: None,
        }
    }

    /// Open the image file at `path`, locating all trees from the
    /// superblock.
    pub fn open(path: &Path) -> Result<Self, FsError> {
        let dev: Arc<dyn BlockDevice> = Arc::new(FileDevice::open(path)?);
        Self::open_inner(dev, Some(path), false)
    }

    /// Open the image file at `path` read-only. Takes no exclusive-open
    /// lock, so it can inspect an image another writer holds (read-only
    /// replicas, verification). Mutations and commits fail with
    /// [`FsError::ReadOnly`]. The view is the newest committed generation
    /// at open time; it does not follow later commits by the writer.
    pub fn open_read_only(path: &Path) -> Result<Self, FsError> {
        let dev: Arc<dyn BlockDevice> = Arc::new(FileDevice::open(path)?);
        Self::open_inner(dev, Some(path), true)
    }

    /// Open a filesystem on any block device. The device must already
    /// hold a formatted image (see [`Fs::format_on`]). No exclusive-open
    /// lock file is taken: single-writer discipline for device-backed
    /// images comes from the lease (see `lease_acquire`) or the caller.
    pub fn open_on(dev: Arc<dyn BlockDevice>) -> Result<Self, FsError> {
        Self::open_inner(dev, None, false)
    }

    /// Shared open logic. `path` is Some for file-backed opens (lock
    /// file + O_DIRECT lease fd); None for device-backed opens. One
    /// device handle serves every fallback attempt: devices are
    /// stateless w.r.t. reads, so no fresh open per attempt is needed.
    /// `force_read_only` opens read-only (no lock) regardless of flags.
    fn open_inner(
        dev: Arc<dyn BlockDevice>,
        path: Option<&Path>,
        force_read_only: bool,
    ) -> Result<Self, FsError> {
        // P0: exclusive-open lock (fails if another writer holds it), taken
        // before the first read: a writer that commits and exits between
        // the read and the lock would leave us on an older generation, and
        // our next commit would overwrite its data. Device-based opens take
        // no lock file.
        let mut lock_file = match path {
            Some(p) => Self::acquire_open_lock(p, force_read_only)?,
            None => None,
        };
        // Collect valid superblock slots, newest generation first.
        let slots: Vec<(superblock::Superblock, usize)> = {
            let mut slots = Vec::new();
            for i in 0..superblock::SLOT_BLOCKS.len() {
                if let Some(sb) = superblock::read_slot(dev.as_ref(), i) {
                    slots.push((sb, i));
                }
            }
            slots
        };
        if slots.is_empty() {
            return Err(FsError::Store(crate::store::StoreError::Io(
                superblock::no_valid_slot(dev.as_ref()),
            )));
        }
        let mut slots = slots;
        slots.sort_by(|a, b| b.0.generation.cmp(&a.0.generation));

        // R7: feature-flag gating on the newest slot. Unknown `incompat`
        // bits → clean refusal (no fallback; it's the same image).
        // Unknown `ro_compat` bits → open read-only.
        let newest = &slots[0].0;
        let unknown_incompat = newest.incompat & !superblock::KNOWN_INCOMPAT;
        if unknown_incompat != 0 {
            return Err(FsError::IncompatibleFeature(format!(
                "unknown incompat flags {unknown_incompat:#x}"
            )));
        }
        let read_only = force_read_only || newest.ro_compat & !superblock::KNOWN_RO_COMPAT != 0;
        if read_only {
            lock_file = None;
        }

        // Try each slot newest-first; fall back to the older generation if
        // the bitmap CRCs don't verify OR if the tree blocks are corrupt
        // (torn write from a crash). A corrupt newer generation must not
        // prevent opening the older, consistent generation.
        let mut last_err: Option<FsError> = None;
        for (sb, slot) in slots {
            let bblocks = sb.bitmap_blocks;
            let cb = superblock::bitmap_crc_blocks(bblocks);
            // R1 fix: each slot owns its bitmap area (slot s → area s).
            let bitmap_start = sb.bitmap_start + slot as u64 * bblocks;
            let sidecar_start = sb.bitmap_start + 2 * bblocks + slot as u64 * cb;
            match Self::verify_bitmap_crcs(dev.as_ref(), bitmap_start, bblocks, sidecar_start) {
                Ok(()) => {}
                Err(FsError::BitmapCorrupt) => {
                    eprintln!(
                        "bitmap CRC mismatch in slot {} (gen {}), trying older generation",
                        slot, sb.generation
                    );
                    last_err = Some(FsError::BitmapCorrupt);
                    continue;
                }
                Err(e) => return Err(e),
            }
            // Bitmap CRCs pass; try to open the trees. If the tree blocks
            // are corrupt (torn write), fall back to the older generation.
            let gen = sb.generation;
            match Self::open_with_sb(Arc::clone(&dev), path, sb, slot, cb > 0, read_only) {
                Ok(mut fs) => {
                    fs._lock_file = lock_file;
                    return Ok(fs);
                }
                Err(FsError::Corrupt(what)) => {
                    eprintln!(
                        "corrupt tree block in slot {} (gen {}): {}, trying older generation",
                        slot, gen, what
                    );
                    last_err = Some(FsError::Corrupt(what));
                    continue;
                }
                Err(FsError::Store(StoreError::Corrupt { block, what })) => {
                    eprintln!(
                        "corrupt tree block {} in slot {} (gen {}): {}, trying older generation",
                        block, slot, gen, what
                    );
                    last_err = Some(FsError::Store(StoreError::Corrupt { block, what }));
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err.unwrap_or(FsError::BitmapCorrupt))
    }

    /// Open with a specific superblock slot already chosen (after CRC verification).
    fn open_with_sb(
        dev: Arc<dyn BlockDevice>,
        path: Option<&Path>,
        sb: superblock::Superblock,
        active_slot: usize,
        has_bitmap_crcs: bool,
        read_only: bool,
    ) -> Result<Self, FsError> {
        let (mut next_inode, mut next_snap) = (sb.next_inode, sb.next_snap);
        let numbers_out = sb.compat & superblock::COMPAT_NUMBERS_OUT != 0;
        if numbers_out && !read_only {
            // A server did not stop cleanly: skip what it may have given out.
            next_inode = next_inode.saturating_add(INODE_STEP);
            next_snap = next_snap.saturating_add(SNAP_STEP);
        }
        let (mut bitmap, deferred) = Self::load_bitmap(dev.as_ref(), &sb, active_slot)?;
        // S4: attach the device to the paged bitmap for transparent paging.
        // (load_bitmap set area_start; we add the device here.)
        let area_start = sb.bitmap_start + active_slot as u64 * sb.bitmap_blocks;
        bitmap = bitmap.with_device(Arc::clone(&dev), area_start);
        // N8: pre-S4 images (256/312-byte headers) have no persisted
        // free_blocks. Recompute via popcount so df/reporting is correct.
        // This is O(bitmap) but only runs once on upgrade; the next commit
        // persists the correct value.
        if !sb.has_free_blocks {
            bitmap
                .recompute_free_count()
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
        }
        // R3 fix: free the persisted deferred-free queue. These blocks became
        // unreachable in the committed (or ancestor) generation; the in-memory
        // queue was lost on shutdown. Freeing them here prevents the
        // allocated-but-unreachable leak that fails check().
        for b in deferred {
            bitmap
                .clear(b)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
        }
        let shared = Arc::new(Mutex::new(Shared::new(
            Arc::clone(&dev),
            crate::space::SpaceMap::Bitmap(bitmap),
        )));

        let (inodes, dirs, extents, snaps) = Self::open_trees(&shared, &sb)?;

        // R6: detect the lease block by its magic. Legacy images
        // (block 2 = bitmap) have no magic → lease ops are unsupported.
        // Path-based opens read via the O_DIRECT fd; device-based opens
        // read through the device.
        let lease_present = match path {
            Some(p) => crate::lease::read_lease(p, crate::lease::LEASE_BLOCK),
            None => crate::lease::read_lease_dev(dev.as_ref(), crate::lease::LEASE_BLOCK),
        };
        let lease_block = match lease_present {
            Ok(Some(_)) => Some(crate::lease::LEASE_BLOCK),
            Ok(None) => None,
            Err(e) => return Err(FsError::Store(crate::store::StoreError::Io(e))),
        };

        let mut fs = Fs::assemble(
            shared,
            Arc::clone(&dev),
            sb,
            (inodes, dirs, extents, snaps),
            next_inode,
            next_snap,
        );
        fs.file_blocks = fs.sb.extent_len;
        fs.image_path = path.map(|p| p.to_path_buf());
        fs.lease_block = lease_block;
        fs.read_only = read_only;
        fs.numbers_out = numbers_out;
        fs.active_slot = active_slot;
        fs.has_bitmap_crcs = has_bitmap_crcs;
        // S3: `pinned` is built on first use (ensure_pinned). No
        // O(snapshots*extents) walk on the mount path.
        // S3: quota usage comes from the persisted table when available;
        // otherwise fall back to the O(inodes) rebuild (legacy images,
        // corrupt table, or UID overflow).
        // N6: Do NOT write the rebuilt table here. Writing to the active
        // slot's block on open races with a live writer (the renewal
        // thread opens every ttl/3 s). The table stays in memory and the
        // next commit persists it via the normal superblock write path.
        match superblock::read_quota_table(dev.as_ref(), active_slot) {
            Some(Ok(map)) => {
                fs.quota_usage = map;
            }
            _ => {
                fs.rebuild_quota_usage()?;
            }
        };
        // S3: xattrs load lazily on first access (ensure_xattrs).
        fs.all_is_staged();
        Ok(fs)
    }

    /// Open the four trees of an image at the roots recorded in `sb`, seeding
    /// each arena's live-node count (and rebuilding refcounts when snapshots
    /// share nodes).
    fn open_trees(
        shared: &Arc<Mutex<Shared>>,
        sb: &Superblock,
    ) -> Result<(InodeTree, DirTree, ExtentTree, SnapTree), FsError> {
        let shared = Arc::clone(shared);
        let ia: Arc<BlockArena<u64, Inode>> =
            Arc::new(BlockArena::new(Arc::clone(&shared), T_INODE));
        let da: Arc<BlockArena<DirKey, DirRecord>> =
            Arc::new(BlockArena::new(Arc::clone(&shared), T_DIR));
        let ea: Arc<BlockArena<ExtentKey, Extent>> =
            Arc::new(BlockArena::new(Arc::clone(&shared), T_EXTENT));
        let sa: Arc<BlockArena<u64, SnapRecord>> =
            Arc::new(BlockArena::new(Arc::clone(&shared), T_SNAP));

        let inodes = InodeTree::open(
            Arc::clone(&ia),
            NodeId {
                idx: sb.inode_root,
                gen: sb.inode_root_gen,
            },
            sb.inode_len as usize,
        );
        let dirs = DirTree::open(
            Arc::clone(&da),
            NodeId {
                idx: sb.dir_root,
                gen: sb.dir_root_gen,
            },
            sb.dir_len as usize,
        );
        let extents = ExtentTree::open(
            Arc::clone(&ea),
            NodeId {
                idx: sb.extent_root,
                gen: sb.extent_root_gen,
            },
            sb.extent_len as usize,
        );
        let snaps = SnapTree::open(
            Arc::clone(&sa),
            NodeId {
                idx: sb.snap_root,
                gen: sb.snap_root_gen,
            },
            sb.snap_len as usize,
        );
        // Snapshot records pin tree roots. Refcounts encoded in committed
        // nodes go stale once a node is shared with a snapshot (committed
        // blocks are never rewritten), so with any snapshot present the
        // refcounts are rebuilt from the graph: otherwise a later CoW frees
        // nodes a snapshot still references.
        let snap_records = if sb.snap_len > 0 {
            snapshots::snap_records(&snaps)?
        } else {
            Vec::new()
        };
        // S3: seed each arena's live-node count from the persisted superblock
        // counts (O(1)) instead of the O(tree) walk. Legacy images (pre-S3)
        // have no counts → walk. Images with snapshots walk anyway (above).
        if sb.has_live_counts {
            ia.set_live(sb.live_inodes as usize);
            da.set_live(sb.live_dirs as usize);
            ea.set_live(sb.live_extents as usize);
            sa.set_live(sb.live_snaps as usize);
        }
        if !sb.has_live_counts || !snap_records.is_empty() {
            // The walk covers the live roots and every snapshot record's
            // pinned roots: a snapshot keeps tree blocks alive that the live
            // tree has CoW-cloned away from, and those blocks are allocated
            // (releasing the snapshot later frees them). Each root entry is
            // one owning reference, so a root shared by the live tree and a
            // snapshot is listed twice.
            let mut inode_roots = vec![inodes.root_id()];
            let mut dir_roots = vec![dirs.root_id()];
            let mut extent_roots = vec![extents.root_id()];
            for (_, rec) in &snap_records {
                inode_roots.push(NodeId {
                    idx: rec.roots[0],
                    gen: rec.root_gens[0],
                });
                dir_roots.push(NodeId {
                    idx: rec.roots[1],
                    gen: rec.root_gens[1],
                });
                extent_roots.push(NodeId {
                    idx: rec.roots[2],
                    gen: rec.root_gens[2],
                });
            }
            let n_inodes = ia.rebuild_refcounts(&inode_roots)?;
            let n_dirs = da.rebuild_refcounts(&dir_roots)?;
            let n_extents = ea.rebuild_refcounts(&extent_roots)?;
            if !sb.has_live_counts {
                // Seed each arena's live-node count from the walk; without
                // this the first take/free after reopen underflows it.
                ia.set_live(n_inodes);
                da.set_live(n_dirs);
                ea.set_live(n_extents);
                sa.set_live(snaps.count_reachable()?);
            }
        }

        Ok((inodes, dirs, extents, snaps))
    }

    /// Filesystem UUID (for filehandles).
    pub fn uuid(&self) -> [u8; 16] {
        self.sb.uuid
    }

    pub fn block_count(&self) -> u64 {
        self.sb.block_count
    }

    /// Number of free (unallocated) 4 KiB blocks.
    pub fn free_block_count(&self) -> u64 {
        // P3: O(1) via the bitmap's maintained free counter.
        self.shared.lock().unwrap().space.free_count()
    }

    /// Deferred-free queue depths (q0 = freed in current generation,
    /// q1 = freed one generation ago). Nonzero q1 after many commits is
    /// normal; a monotonically growing total across commits indicates
    /// the persist path isn't draining (see #6).
    pub fn deferred_queue_depth(&self) -> (usize, usize) {
        let sh = self.shared.lock().unwrap();
        (sh.pending_free[0].len(), sh.pending_free[1].len())
    }

    pub fn generation(&self) -> u64 {
        self.sb.generation
    }

    /// Capture the current tree roots. Call after `commit()` to record a
    /// replication base point.
    pub fn roots(&self) -> FsRoots {
        FsRoots {
            inode: self.inodes.root_id(),
            dir: self.dirs.root_id(),
            extent: self.extents.root_id(),
            snap: self.snaps.root_id(),
        }
    }

    // -- object volumes (plan step 1d) ---------------------------------------

    /// Format a new object volume on `dev`, a device whose first block
    /// is 0 (see `churnfs_object::SegmentDevice`). Commits generation 1
    /// through `sink`, which creates the volume.
    pub fn format_volume(
        dev: Arc<dyn BlockDevice>,
        sink: Arc<dyn crate::volume::VolumeSink>,
        uuid: [u8; 16],
        segment_blocks: u64,
        logical_size: u64,
    ) -> Result<Self, FsError> {
        let patient = PatientDevice::new(dev, Some(Arc::clone(&sink)));
        let dev: Arc<dyn BlockDevice> = patient.clone();
        let shared = Arc::new(Mutex::new(Shared::new(
            Arc::clone(&dev),
            crate::space::SpaceMap::Bump(crate::space::BumpSpace::new(
                segment_blocks,
                logical_size,
            )),
        )));
        let (ia, iroot) = BlockArena::new_tree(Arc::clone(&shared), T_INODE)?;
        let (da, droot) = BlockArena::new_tree(Arc::clone(&shared), T_DIR)?;
        let (ea, eroot) = BlockArena::new_tree(Arc::clone(&shared), T_EXTENT)?;
        let snaps = no_snapshots(&shared)?;
        let mut sb = Superblock::blank(logical_size, 0, 0);
        sb.uuid = uuid;
        let mut fs = Fs::assemble(
            shared,
            dev,
            sb,
            (
                InodeTree::open(ia, iroot, 0).counted(1),
                DirTree::open(da, droot, 0).counted(1),
                ExtentTree::open(ea, eroot, 0).counted(1),
                snaps,
            ),
            ROOT_INO + 1,
            1,
        );
        fs.volume = Some(sink);
        fs.patient = Some(patient);
        fs.xattrs_loaded = true;
        fs.insert_root_dir()?;
        fs.commit()?;
        Ok(fs)
    }

    /// Open an object volume at the committed `state`. With a sink the
    /// volume is writable (the caller already owns it, under a fresh
    /// epoch); without one it is read-only.
    pub fn open_volume(
        dev: Arc<dyn BlockDevice>,
        sink: Option<Arc<dyn crate::volume::VolumeSink>>,
        state: &crate::volume::VolumeState,
    ) -> Result<Self, FsError> {
        use crate::volume::{tree, TREES};
        let io = |e| FsError::Store(crate::store::StoreError::Io(e));
        let meta = &state.meta;
        // A commit would drop the root of a tree it does not know.
        let unknown = meta.roots.iter().find(|r| !TREES.contains(&r.0));
        if let (Some((id, _)), true) = (unknown, sink.is_some()) {
            return Err(FsError::IncompatibleFeature(format!("tree {id}")));
        }
        let snapshots = meta.root(tree::SNAPS).is_some_and(|r| r.len > 0);
        if sink.is_some() && snapshots && meta.root(tree::DEAD).is_none() {
            return Err(FsError::IncompatibleFeature(
                "snapshots without dead lists, made by an older test build".into(),
            ));
        }
        // A volume is made with one. Without it no name would be found.
        if meta.name_key == [0; 16] {
            return Err(FsError::Invalid(
                "the volume has no key for its names".into(),
            ));
        }
        let no_root = |id| FsError::Invalid(format!("the volume has no root of tree {id}"));
        let root = |id| {
            let root = meta.root(id).filter(|r| !r.is_none());
            root.ok_or_else(|| no_root(id))
        };
        // The deferred-free queues hold blocks the committed generation
        // no longer references; release them, as an image open does.
        let mut space = state.space.clone();
        // That is part of the first commit's delta, so only as much as one
        // may have. The older ones come first, from the end.
        let mut deferred: Vec<u64> =
            (meta.deferred_free.iter().flatten().cloned().flatten()).collect();
        let room = sink.as_ref().map_or(usize::MAX, |s| s.room(0));
        space.release_last(&mut deferred, room).map_err(io)?;
        let patient = PatientDevice::new(dev, sink.clone());
        let dev: Arc<dyn BlockDevice> = patient.clone();
        let totals = space.totals();
        let mut shared = Shared::new(Arc::clone(&dev), crate::space::SpaceMap::Bump(space));
        shared.pending_free[1] = deferred;
        let shared = Arc::new(Mutex::new(shared));
        let mut sb = Superblock::blank(totals.logical_size, 0, 0);
        sb.uuid = meta.uuid;
        sb.name_key = meta.name_key;
        sb.generation = meta.generation;
        sb.next_inode = meta.next_inode;
        sb.next_snap = meta.next_snap;
        // No node is read here, whatever the volume has.
        let trees = (
            volume_tree(&shared, root(tree::INODES)?, false),
            volume_tree(&shared, root(tree::DIRS)?, false),
            volume_tree(&shared, root(tree::EXTENTS)?, false),
            match meta.root(tree::SNAPS).ok_or_else(|| no_root(tree::SNAPS))? {
                // A branch that no commit of its own has changed. The first
                // one stores this node.
                none if none.is_none() => no_snapshots(&shared)?,
                stored => volume_tree(&shared, stored, true),
            },
        );
        let dead = meta.root(tree::DEAD).map(|r| volume_tree(&shared, r, true));
        let mut fs = Fs::assemble(shared, dev, sb, trees, meta.next_inode, meta.next_snap);
        fs.file_blocks = root(tree::EXTENTS)?.len;
        fs.dead = Mutex::new(dead);
        if meta.snaps.work {
            fs.closing = fs.open_work(sink.is_some())?;
        }
        fs.set_newest(fs.stored_newest(&meta.snaps)?);
        fs.forks_total = meta.snaps.forks;
        fs.read_only = sink.is_none();
        fs.volume = sink;
        fs.patient = Some(patient);
        fs.quota_usage = meta.quota_usage.iter().copied().collect();
        fs.ts_hwm.store(
            meta.ts_high_water_secs,
            std::sync::atomic::Ordering::Relaxed,
        );
        fs.change_counter
            .store(meta.change_counter, std::sync::atomic::Ordering::Relaxed);
        fs.change_landed = meta.change_counter;
        fs.snaps_change = if fs.read_only {
            meta.change_counter
        } else {
            fs.next_change()
        };
        fs.all_is_staged();
        // The node that `no_snapshots` made is no change that anybody waits
        // for. Without this nobody would know that there is one to store.
        if !fs.read_only && meta.root(tree::SNAPS).is_some_and(|r| r.is_none()) {
            fs.mark_txg_dirty();
        }
        Ok(fs)
    }

    /// Tell `health` about the waits for the store of this volume.
    pub fn set_health(&self, health: Arc<StoreHealth>) {
        if let Some(p) = &self.patient {
            p.set_health(health);
        }
    }

    /// True for an object volume (bump allocator, manifest commits).
    pub fn is_volume(&self) -> bool {
        self.volume_kind()
    }

    fn volume_kind(&self) -> bool {
        self.shared.lock().unwrap().space.bump().is_some()
    }

    /// The object volume's allocator state (None for images).
    pub fn volume_space(&self) -> Option<crate::space::BumpSpace> {
        self.shared.lock().unwrap().space.bump().cloned()
    }

    /// Close the open segments, so that the next commit has more short ones.
    /// For tests.
    #[doc(hidden)]
    pub fn debug_close_segment(&mut self) {
        let mut sh = self.shared.lock().unwrap();
        sh.space.bump_mut().expect("an object volume").seal();
    }

    fn not_volume(&self, what: &str) -> Result<(), FsError> {
        if self.volume_kind() {
            return Err(FsError::Invalid(format!(
                "{what} is not supported on object volumes"
            )));
        }
        Ok(())
    }

    /// Current time in seconds, never below a timestamp this volume has
    /// already issued (design: "timestamps never decrease across
    /// owners"). Advances the high-water mark. A change has one time: that of
    /// its start, or of its record.
    fn now(&self) -> u64 {
        if self.op_time != 0 {
            return self.op_time;
        }
        let clock = now_secs();
        let prev = self
            .ts_hwm
            .fetch_max(clock, std::sync::atomic::Ordering::Relaxed);
        prev.max(clock)
    }

    /// Highest timestamp issued so far (seconds).
    pub fn timestamp_high_water(&self) -> u64 {
        self.ts_hwm.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The next change value this filesystem will issue. All values it has
    /// ever stored are below.
    pub fn change_counter(&self) -> u64 {
        self.change_counter
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// A change value that was never used before.
    fn next_change(&self) -> u64 {
        self.change_counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// Record in `inode` that it, or what it stands for, changes at `now`.
    /// Every change of an inode goes through here.
    fn stamp(&self, inode: &mut Inode, now: u64) {
        inode.ctime = now;
        inode.change = self.next_change();
    }

    /// The change attribute of the `.snapshots` directory: moves when a
    /// snapshot is made or deleted.
    pub fn snapshots_change(&self) -> u64 {
        self.snaps_change
    }

    /// A change that fails after its first step (tests).
    #[doc(hidden)]
    pub fn debug_fail_halfway(&mut self) -> Result<(), FsError> {
        self.change(|fs| {
            fs.changes += 1;
            Err(FsError::Corrupt("made to fail halfway".into()))
        })
    }

    /// Say up to which change value the log would let us go on (tests).
    #[doc(hidden)]
    pub fn debug_set_change_landed(&mut self, landed: u64) {
        self.change_landed = landed;
    }

    /// Store `inode` as it is (tests).
    #[doc(hidden)]
    pub fn debug_put_inode(&mut self, ino: u64, inode: Inode) -> Result<(), FsError> {
        self.inodes.insert(ino, inode)?;
        Ok(())
    }

    /// Replace this filesystem with `new`, keeping the hook of
    /// [`Fs::set_on_failed`].
    pub fn replace_with(&mut self, mut new: Fs) {
        new.on_failed = self.on_failed.take();
        if let Some(p) = &self.patient {
            new.set_health(p.health());
        }
        *self = new;
    }

    /// Limit the cached nodes of each tree (tests).
    #[doc(hidden)]
    pub fn set_node_cache_cap(&self, n: usize) {
        self.inodes.store_handle().set_cache_cap(n);
        self.dirs.store_handle().set_cache_cap(n);
        self.extents.store_handle().set_cache_cap(n);
        self.snaps.store_handle().set_cache_cap(n);
        if let Some(dead) = &*self.dead.lock().unwrap() {
            dead.store_handle().set_cache_cap(n);
        }
    }

    /// Promote a read-only Fs to writable (standby failover, §4.3 step 4).
    ///
    /// Opens the image again, for writing: this takes the exclusive open
    /// lock (fails if the primary still holds it) and reads the newest
    /// generation. What is in memory may be older, and a commit on top of
    /// it would overwrite data the primary has confirmed. On an error
    /// nothing changes.
    pub fn promote(&mut self) -> Result<(), FsError> {
        self.not_volume("promote")?;
        if !self.read_only {
            return Ok(());
        }
        let mut new = match &self.image_path {
            Some(p) => Self::open(p)?,
            None => Self::open_on(Arc::clone(&self.dev))?,
        };
        if new.uuid() != self.uuid() {
            return Err(FsError::Invalid("the image is another volume now".into()));
        }
        // Still read-only if it has a feature this version does not know.
        new.check_writable()?;
        new.numbers_go_out()?;
        self.replace_with(new);
        Ok(())
    }

    /// Set device-level fault injection (B3/D3 testing).
    pub fn set_device_faults(&mut self, faults: crate::block::FaultInjector) {
        self.shared.lock().unwrap().dev.set_faults(faults);
    }

    /// T1: arm the device operation recorder for crash-state enumeration.
    /// Every subsequent `write_block`/`sync` is logged in order.
    pub fn arm_recorder(&mut self) {
        self.shared.lock().unwrap().dev.arm_recorder();
    }

    /// T1: live handle to the recording (for mid-workload sync counting).
    pub fn recorder_handle(
        &self,
    ) -> Option<std::sync::Arc<std::sync::Mutex<Vec<crate::block::RecordedOp>>>> {
        self.shared.lock().unwrap().dev.recorder_handle()
    }

    /// T1: take the recorded operations, disarming the recorder.
    pub fn take_recording(&mut self) -> Vec<crate::block::RecordedOp> {
        self.shared.lock().unwrap().dev.take_recording()
    }

    /// Clear device-level fault injection.
    pub fn clear_device_faults(&mut self) {
        self.shared.lock().unwrap().dev.clear_faults();
    }

    /// Arm a deterministic crash point for the next `commit()` (P7).
    /// The commit will abort with `FsError::InjectedFault` before
    /// completing the named stage.
    pub fn set_fault_point(&mut self, point: FaultPoint) {
        self.shared.lock().unwrap().fault_point = Some(point);
    }

    /// Disarm any fault point.
    pub fn clear_fault_point(&mut self) {
        self.shared.lock().unwrap().fault_point = None;
    }

    // -- block helpers -----------------------------------------------------

    fn alloc_block(&mut self) -> Result<u64, FsError> {
        let blk = self
            .shared
            .lock()
            .unwrap()
            .space
            .alloc(BlockUse::Data)
            .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?
            .ok_or(FsError::NoSpace)?;
        self.changes += 1;
        self.txg_allocated.lock().unwrap().insert(blk);
        Ok(blk)
    }

    /// Allocate up to `n` blocks in a row for file data, preferring `hint` (for
    /// contiguous runs). Fewer at the end of a segment, between blocks that are
    /// in use, and on a disk that is nearly full. The last free blocks are not
    /// for data: a write that runs out of space must still be able to change
    /// the trees, to clean up. A change that has counted its blocks may take
    /// them.
    fn alloc_data(&mut self, mut n: u64, hint: Option<u64>) -> Result<Range<u64>, FsError> {
        if self.counted.is_none() && self.replaying.is_none() {
            let free = self.free_block_count();
            if free <= SHORT + n {
                n = n.min(free.saturating_sub(self.tree_reserve()?));
            }
        }
        if n == 0 {
            return Err(FsError::NoSpace);
        }
        let run = self.shared.lock().unwrap().space.alloc_run(n, hint);
        let run = run
            .map_err(|e| FsError::Store(StoreError::Io(e)))?
            .ok_or(FsError::NoSpace)?;
        self.changes += run.end - run.start;
        self.txg_allocated.lock().unwrap().extend(run.clone());
        Ok(run)
    }

    /// A number for a new file. [`Fs::next_inode`] moves on only when it is
    /// used. Call this before the first change.
    ///
    /// The next owner starts [`INODE_STEP`] above the newest manifest, so no
    /// number from there on may be given out. At the limit this asks for a
    /// commit, after which there are more.
    fn next_inode_number(&self) -> Result<u64, FsError> {
        if self.next_inode >= self.inode_limit && self.replaying.is_none() {
            self.mark_txg_dirty();
            return Err(FsError::Later("file numbers"));
        }
        Ok(self.next_inode)
    }

    /// Use up file numbers as if `n` files had been made, or as many as there
    /// are before the next commit (tests).
    #[doc(hidden)]
    pub fn debug_use_numbers(&mut self, n: u64) -> Result<Range<u64>, FsError> {
        self.check_writable()?;
        let from = self.next_inode_number()?;
        self.next_inode = self.inode_limit.min(from.saturating_add(n));
        self.mark_txg_dirty();
        Ok(from..self.next_inode)
    }

    /// Commit that file handles of this image are given out from now on, so
    /// that the next open skips the numbers that a crash takes back. Call this
    /// before the first client is served. A volume does without: every owner
    /// begins with a manifest.
    pub fn numbers_go_out(&mut self) -> Result<(), FsError> {
        if self.volume.is_some() || self.read_only {
            return Ok(());
        }
        self.numbers_out = true;
        // Also if the mark was there: this open has skipped numbers, and the
        // next one must begin above them.
        self.mark_txg_dirty();
        self.commit()
    }

    /// The last commit of a server that stops cleanly. No file can be made
    /// after it, so the next open of an image skips nothing.
    pub fn numbers_are_stored(&mut self) -> Result<(), FsError> {
        if self.numbers_out {
            self.numbers_out = false;
            self.inode_limit = 0;
            self.snap_limit = 0;
            self.mark_txg_dirty();
        }
        self.commit()
    }

    fn heights(&self) -> Result<Heights, FsError> {
        Ok(Heights {
            inodes: self.inodes.height()?,
            dirs: self.dirs.height()?,
            extents: self.extents.height()?,
            snaps: self.snaps.height()?,
            dead: match &*self.dead.lock().unwrap() {
                Some(dead) => dead.height()?,
                None => 0,
            },
            companions: self.volume.is_some(),
        })
    }

    /// The tree nodes that one more piece of a write, up to [`RUN`] data blocks,
    /// and the clean-up of that write may allocate. Per level of the extent
    /// tree: 3 to put the new extent in the place of old ones
    /// ([`BTree::replace_range`]), 2 to remove what lies beyond the size, 1 to
    /// change the last block. An insert takes 2, also if it splits an extent:
    /// both inserts are at one place, and a node that was split has room for
    /// the second. Per level of the inode tree: 1 to store the inode. And 2 in
    /// case the extent tree gets a new root. After that there must still be
    /// space for a change of names, without waiting for a commit.
    fn tree_reserve(&self) -> Result<u64, FsError> {
        let h = self.heights()?;
        let write = 6 * h.extents + h.inodes + 2;
        Ok(write + Change::Names.blocks(h) + Change::Names.leaves(h))
    }

    /// Refuse a change before it begins if the space may not last to its
    /// end. After this it cannot run out of space; if it still does, that is
    /// a bug, and [`Fs::change`] treats it like a storage error. A step of a
    /// change that was counted as a whole passes.
    fn check_space(&mut self, change: Change) -> Result<(), FsError> {
        if self.counted.is_some() || self.replaying.is_some() {
            return Ok(());
        }
        let data = match change {
            Change::Symlink(blocks) | Change::Xattrs(_, blocks) => blocks,
            Change::SnapshotCreate(records) => records,
            _ => 0,
        };
        let free = self.free_block_count();
        if free <= SHORT + 2 * data {
            let h = self.heights()?;
            if free < change.blocks(h) + change.leaves(h) {
                return Err(FsError::NoSpace);
            }
        }
        self.counted = Some(self.change_count());
        Ok(())
    }

    /// Call this directly before the first change of an operation, after all
    /// else that it reads. Inside [`Fs::try_change`] it reads the tree nodes
    /// that the steps are going to read, and fails if anything that the
    /// operation has read so far must be fetched first. Reads that are not
    /// listed wait for the store.
    fn foresee(&self, ahead: Ahead) -> Result<(), FsError> {
        if wanted::is_noting() {
            self.read_steps(&ahead)?;
            if self.free_block_count() <= 2 * SHORT {
                self.heights()?;
            }
        }
        wanted::settle().map_err(|e| FsError::Store(StoreError::Io(e)))
    }

    /// Read the tree nodes of `ahead`, and keep them in memory until
    /// [`Self::keep_nodes`] is called with false.
    fn read_steps(&self, ahead: &Ahead) -> Result<(), FsError> {
        self.keep_nodes(true);
        self.inodes.foresee(&ahead.inodes)?;
        self.dirs.foresee(&ahead.dirs)?;
        self.extents.foresee(&ahead.extents)?;
        self.snaps.foresee(&ahead.snaps)?;
        if let Some(dead) = &*self.dead.lock().unwrap() {
            dead.foresee(&ahead.dead)?;
        }
        Ok(())
    }

    /// See [`BlockArena::keep_nodes`].
    fn keep_nodes(&self, keep: bool) {
        self.inodes.store_handle().keep_nodes(keep);
        self.dirs.store_handle().keep_nodes(keep);
        self.extents.store_handle().keep_nodes(keep);
        self.snaps.store_handle().keep_nodes(keep);
        if let Some(dead) = &*self.dead.lock().unwrap() {
            dead.store_handle().keep_nodes(keep);
        }
    }

    /// Free a data block. Deferred like metadata frees: the bitmap bit is
    /// cleared at commit, so the block cannot be reallocated while the
    /// committed generation still references it. In an image a block that a
    /// snapshot has keeps its bit until the last such snapshot is deleted
    /// (see `do_snapshot_delete`); an object volume puts it on a list.
    fn free_block(&mut self, blk: u64) -> Result<(), FsError> {
        self.ensure_pinned()?;
        self.let_go(vec![blk]);
        Ok(())
    }

    /// The live tree has these data blocks no more. Call `ensure_pinned`
    /// before.
    fn let_go(&mut self, mut blocks: Vec<u64>) {
        let mut shared = self.shared.lock().unwrap();
        if matches!(self.pinned, snapshots::Pinned::Blocks(_)) {
            blocks.retain(|b| !self.pinned.holds(*b));
        }
        self.changes += blocks.len() as u64;
        // Of an image `newest` is not set, so all these are free.
        blocks.into_iter().for_each(|b| shared.let_go(b));
    }

    fn read_block(&self, blk: u64, buf: &mut [u8; BLOCK_SIZE]) -> Result<(), FsError> {
        // P4: direct device read, no Shared lock.
        self.dev.read_block(blk, buf)?;
        Ok(())
    }

    fn write_block(&mut self, blk: u64, buf: &[u8; BLOCK_SIZE]) -> Result<(), FsError> {
        self.shared.lock().unwrap().dev.write_block(blk, buf)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        /// What the next look at the clock sees, in this thread. Each look
        /// moves it by a second.
        pub(super) static CLOCK: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    }

    pub(super) fn test_fs(blocks: u64) -> (Fs, std::path::PathBuf) {
        // A counter, not only the clock: macOS clocks tick in
        // microseconds, so parallel tests could pick the same name.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "churnfs-engine-test-{}-{}-{}.img",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let fs = Fs::format(&path, blocks).unwrap();
        (fs, path)
    }

    fn remove_image(path: &Path) {
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(path.with_extension("img.lock"));
    }

    /// A standby that last read the image before the primary's commits must
    /// not commit on top of what it has in memory.
    #[test]
    fn promotion_continues_from_the_newest_generation() {
        let (mut primary, path) = test_fs(512);
        let mut standby = Fs::open_read_only(&path).unwrap();
        for i in 0..5u8 {
            let ino = primary.create(ROOT_INO, &[b'a' + i], 0o644, 0, 0).unwrap();
            primary.write(ino, 0, &[i; 5000]).unwrap();
            primary.commit().unwrap();
        }
        // Not while the primary lives, and that changes nothing.
        assert!(matches!(standby.promote(), Err(FsError::Locked(_))));
        assert!(matches!(standby.check_writable(), Err(FsError::ReadOnly)));
        let gen = primary.generation();
        drop(primary);

        standby.promote().unwrap();
        // One commit before it serves (see `numbers_go_out`).
        assert_eq!(standby.generation(), gen + 1);
        assert!(matches!(Fs::open(&path), Err(FsError::Locked(_))));
        let ino = standby.create(ROOT_INO, b"new", 0o644, 0, 0).unwrap();
        standby.write(ino, 0, &[9; 5000]).unwrap();
        standby.commit().unwrap();
        drop(standby);

        let fs = Fs::open(&path).unwrap();
        for i in 0..5u8 {
            let (ino, _) = fs.lookup(ROOT_INO, &[b'a' + i]).unwrap().unwrap();
            assert_eq!(fs.read(ino, 0, 5000).unwrap(), [i; 5000]);
        }
        assert!(fs.lookup(ROOT_INO, b"new").unwrap().is_some());
        fs.check().unwrap();
        drop(fs);
        remove_image(&path);
    }

    #[test]
    fn promotion_refuses_another_volume() {
        let (fs, path) = test_fs(512);
        let mut standby = Fs::open_read_only(&path).unwrap();
        drop(fs);
        drop(Fs::format(&path, 512).unwrap());
        assert!(matches!(standby.promote(), Err(FsError::Invalid(_))));
        assert!(matches!(standby.check_writable(), Err(FsError::ReadOnly)));
        // The refused copy does not keep the lock.
        drop(Fs::open(&path).unwrap());
        remove_image(&path);
    }

    /// Reads of the image while its lock is free are counted.
    struct LockWatch {
        dev: crate::block::FileDevice,
        lock: std::path::PathBuf,
        unlocked: std::sync::atomic::AtomicUsize,
    }

    impl BlockDevice for LockWatch {
        fn block_count(&self) -> u64 {
            self.dev.block_count()
        }
        fn read_block(&self, n: u64, buf: &mut crate::Block) -> std::io::Result<()> {
            use fs2::FileExt;
            let f = std::fs::File::open(&self.lock)?;
            if f.try_lock_exclusive().is_ok() {
                self.unlocked
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            self.dev.read_block(n, buf)
        }
        fn write_block(&self, n: u64, buf: &crate::Block) -> std::io::Result<()> {
            self.dev.write_block(n, buf)
        }
        fn sync(&self) -> std::io::Result<()> {
            self.dev.sync()
        }
    }

    /// Otherwise a writer could commit and exit after we read the
    /// generation, and our next commit would overwrite its data.
    #[test]
    fn the_image_is_locked_before_it_is_read() {
        let (fs, path) = test_fs(512);
        drop(fs);
        let dev = Arc::new(LockWatch {
            dev: crate::block::FileDevice::open(&path).unwrap(),
            lock: path.with_extension("img.lock"),
            unlocked: Default::default(),
        });
        let fs = Fs::open_inner(dev.clone(), Some(&path), false).unwrap();
        assert_eq!(dev.unlocked.load(std::sync::atomic::Ordering::SeqCst), 0);
        drop(fs);
        remove_image(&path);
    }

    /// An endless device. It keeps no zero blocks.
    #[derive(Default)]
    pub(super) struct MemDevice(Mutex<std::collections::HashMap<u64, crate::Block>>);

    impl BlockDevice for MemDevice {
        fn block_count(&self) -> u64 {
            u64::MAX
        }
        fn read_block(&self, n: u64, buf: &mut crate::Block) -> io::Result<()> {
            let blocks = self.0.lock().unwrap();
            *buf = blocks.get(&n).copied().unwrap_or([0; BLOCK_SIZE]);
            Ok(())
        }
        fn write_block(&self, n: u64, buf: &crate::Block) -> io::Result<()> {
            let mut blocks = self.0.lock().unwrap();
            match buf.iter().any(|&b| b != 0) {
                true => blocks.insert(n, *buf),
                false => blocks.remove(&n),
            };
            Ok(())
        }
        fn sync(&self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Fails the next write of the block with this number.
    struct BadWrite(MemDevice, std::sync::atomic::AtomicU64);

    impl BlockDevice for BadWrite {
        fn block_count(&self) -> u64 {
            self.0.block_count()
        }
        fn read_block(&self, n: u64, buf: &mut crate::Block) -> io::Result<()> {
            self.0.read_block(n, buf)
        }
        fn write_block(&self, n: u64, buf: &crate::Block) -> io::Result<()> {
            use std::sync::atomic::Ordering::SeqCst;
            if self.1.compare_exchange(n, u64::MAX, SeqCst, SeqCst).is_ok() {
                return Err(io::Error::other("a bad write"));
            }
            self.0.write_block(n, buf)
        }
        fn sync(&self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A page is read from the area of the last commit while the next one
    /// writes the other: the waiting blocks of both are in use.
    #[test]
    fn a_page_read_during_a_commit_has_the_waiting_blocks_of_the_last_one() {
        let dev = Arc::new(MemDevice::default()); // all free
        let (bits, old, new) = (crate::bitmap::BITS_PER_PAGE, 7, 100);
        let mut b = crate::bitmap::PagedBitmap::new(bits, 1).with_device(dev, 1);
        b.written_as_free(vec![old]);
        b.writing_as_free(&[new]);
        assert_eq!([old, new].map(|i| b.test(i).unwrap()), [true; 2]);
        b.written_as_free(vec![new]);
        b.drop_clean_pages();
        assert_eq!([old, new].map(|i| b.test(i).unwrap()), [false, true]);
    }

    /// Pages of the bitmap are read again after each step, as with an image
    /// that has more of them than fit in memory. Blocks that wait to be freed
    /// stay in use, also those with no room beside the bitmap on disk, and
    /// when a commit fails.
    #[test]
    fn a_waiting_block_is_not_given_out_when_its_page_is_read_again() {
        use std::sync::atomic::Ordering::SeqCst;
        const PAGE: u64 = crate::bitmap::BITS_PER_PAGE;
        // Without room beside the bitmap, and with room for a few blocks.
        for blocks in [3 * PAGE, 3 * PAGE - 2000] {
            let dev = Arc::new(BadWrite(MemDevice::default(), u64::MAX.into()));
            let mut fs = with_key(Fs::format_on(dev.clone(), blocks).unwrap(), 1);
            // So that the first two pages are used.
            let taken = fill(&fs, blocks - PAGE + 100);
            let again = |fs: &Fs| {
                let mut sh = fs.shared.lock().unwrap();
                sh.bitmap().drop_clean_pages();
                let waiting: Vec<u64> = sh.pending_free.iter().flatten().copied().collect();
                for b in &waiting {
                    assert!(sh.bitmap().test(*b).unwrap(), "{b} can be given out");
                }
                sh.bitmap().drop_clean_pages();
                waiting.len()
            };
            let mut most = 0;
            for round in 0..12u64 {
                for i in 0..40 {
                    let name = |round: u64| format!("{i}-{round}").into_bytes();
                    let ino = fs.create(ROOT_INO, &name(round), 0o644, 0, 0).unwrap();
                    fs.write(ino, 0, &[round as u8; 5000]).unwrap();
                    again(&fs);
                    if round > 0 {
                        fs.unlink(ROOT_INO, &name(round - 1)).unwrap();
                        most = most.max(again(&fs));
                    }
                    if round % 3 == 1 && i == 20 {
                        // The bitmap is written, and the commit fails.
                        fs.set_fault_point(FaultPoint::AfterBitmap);
                        assert!(fs.prepare_sync().is_err());
                        again(&fs);
                    }
                }
                if round % 3 != 0 {
                    // Two pages are written, the third is not.
                    let slot = 1 - fs.active_slot as u64;
                    let area = fs.sb.bitmap_start + slot * fs.sb.bitmap_blocks;
                    dev.1.store(area + 2, SeqCst);
                    assert!(fs.prepare_sync().is_err());
                    again(&fs);
                    let more = format!("more-{round}");
                    fs.create(ROOT_INO, more.as_bytes(), 0o644, 0, 0).unwrap();
                }
                let staged = fs.prepare_sync().unwrap().unwrap();
                again(&fs);
                // While the commit is on its way.
                let dir = format!("d{round}");
                fs.mkdir(ROOT_INO, dir.as_bytes(), 0o755, 0, 0).unwrap();
                fs.write_sync(&staged).unwrap();
                again(&fs);
                fs.finish_sync(staged).unwrap();
                again(&fs);
            }
            assert!(most > 100, "only {most} blocks waited");
            give_back(&fs, taken);
            fs.commit().unwrap();
            fs.check().unwrap();
            drop(fs);
            let fs = Fs::open_on(dev).unwrap();
            fs.check().unwrap();
            assert_eq!(fs.readdir(ROOT_INO).unwrap().len(), 40 + 12 + 8);
        }
    }

    /// A volume of `blocks` blocks that is nowhere.
    pub(super) fn test_volume(blocks: u64) -> Fs {
        let dev = Arc::new(MemDevice::default());
        let fs = Fs::format_volume(dev, Arc::new(NoSink), [1; 16], 512, blocks).unwrap();
        with_key(fs, 1)
    }

    /// A new filesystem with a known key for its names, so that its tree looks
    /// the same in every run.
    pub(super) fn with_key(mut fs: Fs, key: u8) -> Fs {
        assert!(fs.dirs.is_empty());
        fs.sb.name_key = [key; 16];
        fs
    }

    /// Take free blocks until `free` are left.
    pub(super) fn fill(fs: &Fs, free: u64) -> Vec<u64> {
        let mut sh = fs.shared.lock().unwrap();
        let n = sh.space.free_count() - free;
        (0..n)
            .map(|_| sh.space.alloc(BlockUse::Data).unwrap().unwrap())
            .collect()
    }

    pub(super) fn give_back(fs: &Fs, blocks: Vec<u64>) {
        let mut sh = fs.shared.lock().unwrap();
        for b in blocks {
            sh.space.release(b).unwrap();
        }
    }

    struct NoSink;

    impl crate::volume::VolumeSink for NoSink {
        fn seal_below(&self, _: u64) -> io::Result<()> {
            Ok(())
        }
        fn commit(&self, _: &crate::volume::VolumeCommit) -> Result<(), crate::volume::SinkError> {
            Ok(())
        }
    }

    /// At the limit nothing is changed, and a commit makes room.
    #[test]
    fn file_numbers_wait_for_a_commit() {
        let mut fs = test_volume(1 << 16);
        let first = fs.create(ROOT_INO, b"first", 0o644, 0, 0).unwrap();
        // A commit on its way, and then as many files as there may be.
        let staged = fs.prepare_sync().unwrap().unwrap();
        let used = fs.debug_use_numbers(2 * INODE_STEP).unwrap();
        assert_eq!(used, first + 1..ROOT_INO + 1 + INODE_STEP);
        let full = |fs: &mut Fs| {
            let (changes, names) = (fs.change_count(), fs.roots());
            let attrs = SetAttrs::default();
            for made in [
                fs.create(ROOT_INO, b"f", 0o644, 0, 0),
                fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0),
                fs.symlink(ROOT_INO, b"s", b"to", 0, 0),
                fs.create_with(ROOT_INO, b"w", 0o644, 0, 0, &attrs),
            ] {
                assert!(matches!(made, Err(FsError::Later(_))), "{made:?}");
            }
            // What needs no number goes on.
            assert!(matches!(
                fs.create(ROOT_INO, b"first", 0o644, 0, 0),
                Err(FsError::AlreadyExists)
            ));
            assert_eq!((fs.change_count(), fs.roots()), (changes, names));
            assert!(fs.txg().is_dirty(), "a commit was asked for");
        };
        full(&mut fs);
        // That one had only the first file.
        fs.write_sync(&staged).unwrap();
        fs.finish_sync(staged).unwrap();
        let used = fs.debug_use_numbers(2 * INODE_STEP).unwrap();
        assert_eq!(used.end, first + 1 + INODE_STEP);
        full(&mut fs);
        fs.commit().unwrap();
        let next = fs.symlink(ROOT_INO, b"s", b"to", 0, 0).unwrap();
        assert_eq!(next, used.end);
        fs.check().unwrap();
    }

    /// An image that a server had open skips the numbers that it may have
    /// given out and never stored. Programs without clients skip nothing.
    #[test]
    fn an_image_skips_numbers_only_after_a_crash() {
        let (mut fs, path) = test_fs(512);
        let create = |fs: &mut Fs, name: &[u8]| fs.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
        // A tool that fails before its commit gave nobody a handle.
        let lost = create(&mut fs, b"lost");
        drop(fs);
        let mut fs = Fs::open(&path).unwrap();
        assert_eq!(create(&mut fs, b"a"), lost);
        assert!(fs.debug_use_numbers(INODE_STEP).is_ok());
        assert!(fs.debug_use_numbers(INODE_STEP).is_ok(), "no limit");
        fs.commit().unwrap();

        // Servers that die without a commit, one after the other.
        let mut last = create(&mut fs, b"b");
        for name in [b"x", b"y", b"z"] {
            fs.numbers_go_out().unwrap();
            last = last.max(fs.debug_use_numbers(2 * INODE_STEP).unwrap().end - 1);
            assert!(fs.debug_use_numbers(1).is_err());
            drop(fs);
            fs = Fs::open(&path).unwrap();
            let new = create(&mut fs, name);
            assert_eq!(new, last + 1);
        }
        // A standby that takes over is such an open too.
        fs.numbers_go_out().unwrap();
        let mut standby = Fs::open_read_only(&path).unwrap();
        let given = fs.debug_use_numbers(9).unwrap();
        drop(fs);
        standby.promote().unwrap();
        fs = standby;
        let new = create(&mut fs, b"d");
        assert!(new >= given.end);
        assert!(fs.debug_use_numbers(2 * INODE_STEP).is_ok());
        assert!(fs.debug_use_numbers(1).is_err(), "it serves");

        // A clean stop, with a commit on its way.
        fs.commit().unwrap();
        let last = create(&mut fs, b"e");
        fs.commit_async().unwrap();
        fs.numbers_are_stored().unwrap();
        let late = fs.create(ROOT_INO, b"late", 0o644, 0, 0);
        assert!(matches!(late, Err(FsError::Later(_))), "{late:?}");
        drop(fs);
        let mut fs = Fs::open(&path).unwrap();
        assert_eq!(create(&mut fs, b"f"), last + 1);
        fs.check().unwrap();
        drop(fs);
        remove_image(&path);
    }

    /// Block numbers of a volume are never reused, so its nodes are all of
    /// generation 1.
    #[test]
    fn a_volume_needs_no_block_generations() {
        let mut fs = test_volume(1 << 30);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        for i in 0..400 {
            fs.write(ino, i << 20, &vec![0; 1 << 20]).unwrap();
            fs.commit().unwrap();
        }
        assert!(fs.volume_space().unwrap().next_block() > 100_000);
        assert_eq!(fs.roots().extent.gen, 1);
        fs.check().unwrap();
    }

    /// Refcounts that a rebuild would change (0 = loaded values are right).
    fn stale_refcounts(fs: &Fs) -> usize {
        let ia = fs.inodes.store_handle();
        let da = fs.dirs.store_handle();
        let ea = fs.extents.store_handle();
        ia.rebuild_refcounts(&[fs.inodes.root_id()]).unwrap();
        da.rebuild_refcounts(&[fs.dirs.root_id()]).unwrap();
        ea.rebuild_refcounts(&[fs.extents.root_id()]).unwrap();
        ia.rc_override_len() + da.rc_override_len() + ea.rc_override_len()
    }

    /// Opening an image with no snapshots skips the refcount rebuild, so
    /// the refcounts nodes load with must already be exact: with no
    /// snapshots, and after every snapshot has been deleted again.
    #[test]
    fn refcounts_exact_on_open_without_snapshots() {
        for (label, snapshot) in [
            ("never", 0),
            ("committed", 1),
            ("dirty", 2),
            ("dirty, roots unchanged since", 3),
        ] {
            let (mut fs, path) = test_fs(8192);
            fs.commit().unwrap();
            for i in 0..200u32 {
                let ino = fs
                    .create(ROOT_INO, format!("f{i}").as_bytes(), 0o644, 0, 0)
                    .unwrap();
                fs.write(ino, 0, &[i as u8; 100]).unwrap();
            }
            // 1: snapshot of a committed tree; 2: of a dirty (uncommitted)
            // tree, whose pinned root is then written with refcount 2;
            // 3: as 2, but the live tree still has that root at the end.
            if snapshot == 1 {
                fs.commit().unwrap();
            }
            let snap = (snapshot > 0).then(|| fs.snapshot_create(b"s").unwrap());
            fs.commit().unwrap();
            // A few unlinks: most of the tree stays shared with the snapshot.
            for i in 0..if snapshot == 3 { 0 } else { 5u32 } {
                fs.unlink(ROOT_INO, format!("f{i}").as_bytes()).unwrap();
            }
            fs.commit().unwrap();
            if let Some(s) = snap {
                fs.snapshot_delete(s).unwrap();
                fs.commit().unwrap();
            }
            drop(fs);
            let fs = Fs::open(&path).unwrap();
            assert_eq!(stale_refcounts(&fs), 0, "snapshot {label}");
            drop(fs);
            let _ = std::fs::remove_file(&path);
        }
    }

    #[test]
    fn format_open_roundtrip() {
        let (mut fs, path) = test_fs(512);
        let ino = fs
            .create(ROOT_INO, b"hello.txt", 0o644, 1000, 1000)
            .unwrap();
        fs.write(ino, 0, b"hello, cow").unwrap();
        let gen = fs.generation();
        fs.commit().unwrap();
        assert_eq!(fs.generation(), gen + 1);
        drop(fs);

        let fs2 = Fs::open(&path).unwrap();
        assert_eq!(fs2.generation(), gen + 1);
        let (found, typ) = fs2.lookup(ROOT_INO, b"hello.txt").unwrap().unwrap();
        assert_eq!((found, typ), (ino, FTYPE_FILE));
        assert_eq!(fs2.read(ino, 0, 99).unwrap(), b"hello, cow");
        std::fs::remove_file(&path).unwrap();
    }

    /// Filling the device returns NoSpace; the fs stays consistent and
    /// previously committed data remains readable.
    #[test]
    fn no_space_stays_consistent() {
        let (mut fs, path) = test_fs(256);
        // "precious" lives in its own file so the fill below can't clobber it.
        let keep = fs.create(ROOT_INO, b"keep", 0o644, 0, 0).unwrap();
        fs.write(keep, 0, b"precious").unwrap();
        fs.commit().unwrap();

        let ino = fs.create(ROOT_INO, b"fill", 0o644, 0, 0).unwrap();

        // Write 1 MiB chunks until NoSpace.
        let chunk = vec![0xABu8; 1 << 20];
        let mut off = 0u64;
        let mut hit_no_space = false;
        for _ in 0..32 {
            match fs.write(ino, off, &chunk) {
                Ok(()) => off += chunk.len() as u64,
                Err(FsError::NoSpace) | Err(FsError::Store(_)) => {
                    hit_no_space = true;
                    break;
                }
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        assert!(hit_no_space, "expected to fill the 256-block image");
        // Commit still works after the failed write; old data intact.
        fs.commit().unwrap();
        drop(fs);
        let fs2 = Fs::open(&path).unwrap();
        assert_eq!(fs2.read(keep, 0, 8).unwrap(), b"precious");
        std::fs::remove_file(&path).unwrap();
    }
}
