//! Object volumes: an `Fs` whose blocks live in write-once segments and
//! whose commits are manifests (plan step 1d).
//!
//! - [`create_volume`] formats a new volume and commits generation 1.
//! - [`open_volume`] takes the volume over: it creates the next
//!   manifest naming this node with a new epoch (a restart of the
//!   current owner is the same operation), then opens the trees.
//! - [`open_volume_read_only`] opens a committed generation without
//!   taking ownership (fsck, backup, readers).
//!
//! A node that loses a generation to another owner gets
//! [`FsError::Fenced`] from its next commit, and every later mutation
//! fails the same way.

use std::io;
use std::sync::{Arc, Mutex};

use cownfs_core::engine::{Fs, FsError};
use cownfs_core::space::BumpSpace;
use cownfs_core::store::StoreError;
use cownfs_core::volume::{RootState, SinkError, VolumeSink, VolumeState};

use crate::keys::VolumeKeys;
use crate::manifest::{CommitError, Manifest, ManifestLog, TreeRoot};
use crate::segment::SegmentDevice;
use crate::Bucket;

/// Highest block number + 1 a segment device accepts. Block numbers
/// are never reused, so this only has to keep byte offsets in range.
pub const VOLUME_BLOCK_LIMIT: u64 = 1 << 50;

const NS_PER_SEC: u64 = 1_000_000_000;

fn io_err(e: io::Error) -> FsError {
    FsError::Store(StoreError::Io(e))
}

fn commit_err(e: CommitError) -> FsError {
    match e {
        CommitError::Fenced => FsError::Fenced,
        CommitError::Io(e) => io_err(e),
    }
}

fn to_root(r: &TreeRoot) -> RootState {
    RootState {
        block: r.block,
        gen: r.gen,
        len: r.len,
        live_nodes: r.live_nodes,
    }
}

fn from_root(r: &RootState) -> TreeRoot {
    TreeRoot {
        block: r.block,
        gen: r.gen,
        len: r.len,
        live_nodes: r.live_nodes,
    }
}

/// The engine's view of a manifest.
pub fn state_from_manifest(m: &Manifest) -> io::Result<VolumeState> {
    Ok(VolumeState {
        generation: m.generation,
        uuid: m.uuid,
        roots: [
            to_root(&m.roots.inodes),
            to_root(&m.roots.dirs),
            to_root(&m.roots.extents),
            to_root(&m.roots.snaps),
        ],
        next_inode: m.next_inode,
        next_snap: m.next_snap,
        space: BumpSpace::restore(
            m.segment_blocks as u64,
            m.logical_size_blocks,
            m.next_block,
            &m.seg_live,
        )?,
        deferred_free: m.deferred_free.clone(),
        ts_high_water_secs: m.ts_high_water_ns.div_ceil(NS_PER_SEC),
        change_counter: m.change_counter,
        quota_usage: m.quota_usage.clone(),
    })
}

/// The manifest committing `st` on top of `base` (the previous
/// manifest, or the genesis template): identity, ownership and segment
/// map come from `base`, everything the engine owns from `st`.
pub fn manifest_from_state(base: &Manifest, st: &VolumeState) -> Manifest {
    let mut m = base.clone();
    m.generation = st.generation;
    m.successor = None;
    m.roots.inodes = from_root(&st.roots[0]);
    m.roots.dirs = from_root(&st.roots[1]);
    m.roots.extents = from_root(&st.roots[2]);
    m.roots.snaps = from_root(&st.roots[3]);
    m.next_inode = st.next_inode;
    m.next_snap = st.next_snap;
    m.next_block = st.space.next_block();
    m.seg_live = st.space.seg_live();
    m.deferred_free = st.deferred_free.clone();
    m.ts_high_water_ns = base
        .ts_high_water_ns
        .max(st.ts_high_water_secs.saturating_mul(NS_PER_SEC));
    m.change_counter = base.change_counter.max(st.change_counter);
    m.logical_size_blocks = st.space.logical_size();
    m.blocks_in_use = st.space.in_use();
    m.quota_usage = st.quota_usage.clone();
    m
}

/// The [`VolumeSink`] of one owned volume.
pub struct ObjectVolume {
    log: ManifestLog,
    dev: Arc<SegmentDevice>,
    /// The last manifest this node committed, or (before generation 1
    /// exists) the genesis template.
    last: Mutex<Manifest>,
    created: Mutex<bool>,
}

impl ObjectVolume {
    /// The manifest this node committed last.
    pub fn last_manifest(&self) -> Manifest {
        self.last.lock().unwrap().clone()
    }

    pub fn device(&self) -> &Arc<SegmentDevice> {
        &self.dev
    }
}

impl VolumeSink for ObjectVolume {
    fn seal_below(&self, boundary: u64) -> io::Result<()> {
        self.dev.seal_below(boundary)
    }

    fn commit(&self, st: &VolumeState) -> Result<(), SinkError> {
        let mut last = self.last.lock().unwrap();
        let mut created = self.created.lock().unwrap();
        let next = manifest_from_state(&last, st);
        let res = if *created {
            self.log.commit(&last, &next)
        } else {
            self.log.create(&next)
        };
        match res {
            Ok(()) => {
                *last = next;
                *created = true;
                Ok(())
            }
            Err(CommitError::Fenced) => Err(SinkError::Fenced),
            Err(CommitError::Io(e)) => Err(SinkError::Io(e)),
        }
    }
}

/// A new random volume uuid.
fn random_uuid() -> io::Result<[u8; 16]> {
    use std::io::Read;
    let mut uuid = [0u8; 16];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut uuid)?;
    Ok(uuid)
}

/// The highest epoch any segment directory of the volume was written
/// under (segments of a create that crashed before its manifest).
fn highest_segment_epoch(bucket: &dyn Bucket, keys: &VolumeKeys) -> io::Result<u64> {
    let root = keys.seg_root();
    let mut max = 0;
    for key in bucket.list_after(&root, None)? {
        let Some(rest) = key.get(root.len() + 1..) else {
            continue;
        };
        if let Some(epoch) = rest
            .split('/')
            .next()
            .and_then(|e| u64::from_str_radix(e, 16).ok())
        {
            max = max.max(epoch);
        }
    }
    Ok(max)
}

/// Create volume `vol_id` under `root`, owned by `node_id`, with room
/// for `logical_size_blocks` blocks in use. Fails with
/// [`FsError::AlreadyExists`] if the volume exists, or
/// [`FsError::Fenced`] if another node created it concurrently.
pub fn create_volume(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: &str,
    node_id: &str,
    logical_size_blocks: u64,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    let keys = VolumeKeys::new(root, vol_id).map_err(io_err)?;
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    if log.head(0).map_err(io_err)?.is_some() {
        return Err(FsError::AlreadyExists);
    }
    let mut genesis = Manifest::genesis(
        vol_id,
        node_id,
        random_uuid().map_err(io_err)?,
        logical_size_blocks,
    );
    // A create that crashed after uploading segments but before its
    // manifest left them under some epoch; start above it so this
    // create never collides with them.
    let epoch = highest_segment_epoch(bucket.as_ref(), &keys).map_err(io_err)? + 1;
    genesis.epoch = epoch;
    genesis.epoch_ranges[0].epoch = epoch;
    genesis.validate().map_err(FsError::Invalid)?;
    let dev = Arc::new(
        SegmentDevice::for_manifest(Arc::clone(&bucket), keys, &genesis, VOLUME_BLOCK_LIMIT)
            .map_err(io_err)?,
    );
    let sink = Arc::new(ObjectVolume {
        log,
        dev: Arc::clone(&dev),
        last: Mutex::new(genesis.clone()),
        created: Mutex::new(false),
    });
    let fs = Fs::format_volume(
        dev,
        Arc::clone(&sink) as Arc<dyn VolumeSink>,
        genesis.uuid,
        genesis.segment_blocks as u64,
        logical_size_blocks,
    )?;
    Ok((fs, sink))
}

/// Take volume `vol_id` over as `node_id` and open it writable.
/// Fails with [`FsError::Fenced`] if another node took the same
/// generation first, [`FsError::NotFound`] if the volume does not exist.
pub fn open_volume(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: &str,
    node_id: &str,
) -> Result<(Fs, Arc<ObjectVolume>), FsError> {
    let keys = VolumeKeys::new(root, vol_id).map_err(io_err)?;
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    if log.head(0).map_err(io_err)?.is_none() {
        return Err(FsError::NotFound);
    }
    let m = log.take_over(node_id).map_err(commit_err)?;
    let dev = Arc::new(
        SegmentDevice::for_manifest(Arc::clone(&bucket), keys, &m, VOLUME_BLOCK_LIMIT)
            .map_err(io_err)?,
    );
    let state = state_from_manifest(&m).map_err(io_err)?;
    let sink = Arc::new(ObjectVolume {
        log,
        dev: Arc::clone(&dev),
        last: Mutex::new(m),
        created: Mutex::new(true),
    });
    let fs = Fs::open_volume(dev, Some(Arc::clone(&sink) as Arc<dyn VolumeSink>), &state)?;
    Ok((fs, sink))
}

/// Open a committed generation of `vol_id` read-only: the newest one,
/// or `generation`. Takes no ownership and writes nothing.
pub fn open_volume_read_only(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol_id: &str,
    generation: Option<u64>,
) -> Result<(Fs, Manifest), FsError> {
    let keys = VolumeKeys::new(root, vol_id).map_err(io_err)?;
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    let m = match generation {
        Some(g) => log.get(g).map_err(io_err)?,
        None => log.head(0).map_err(io_err)?,
    }
    .ok_or(FsError::NotFound)?;
    // A reader writes nothing; the device's epoch only has to match the
    // map, so use the manifest's own.
    let mut first = m.next_block.div_ceil(m.segment_blocks as u64) * m.segment_blocks as u64;
    let last_range = m.epoch_ranges.last().expect("validated");
    first = first.max(last_range.first_segno * m.segment_blocks as u64);
    let dev = Arc::new(
        SegmentDevice::new(
            bucket,
            keys,
            m.segment_blocks,
            m.epoch,
            crate::segment::SegmentMap::from_manifest(&m),
            first,
            VOLUME_BLOCK_LIMIT,
        )
        .map_err(io_err)?,
    );
    let state = state_from_manifest(&m).map_err(io_err)?;
    let fs = Fs::open_volume(dev, None, &state)?;
    Ok((fs, m))
}
