//! Volumes in object storage.
//!
//! The shared, write-once design (`docs/shared-object-design.md`) is what
//! `churnfs-server` and the tools use for `s3://` volumes. From the bottom up:
//! [`Bucket`] (conditional create, ordered listing, range GET),
//! [`CasLog`] (write-once numbered logs), the
//! [`keys`] layout and the volume [`Manifest`] with its [`ManifestLog`], the
//! [`SegmentDevice`] that packs blocks into write-once segments, and
//! object volumes on top of them ([`create_volume`], [`open_volume`]).
//! Tests of very large volumes use the store in `sparse_mem` (feature
//! `sparse-mem`, never in release programs).
//!
//! # The earlier prototype
//!
//! Tests also use two implementations of [`churnfs_core::block::BlockDevice`]
//! that keep an image, block by block, in an object store:
//!
//! - [`MemObjectDevice`]: a fake in-memory object store with the same
//!   layout and durability semantics as the real thing (atomic PUT,
//!   strong read-after-write, missing object reads as zeros). For tests
//!   and for validating the engine over a non-file device without a
//!   network.
//! - [`S3ObjectDevice`] (feature `s3`, on by default): a real S3/GCS
//!   backend via the `object_store` crate, with a blocking bridge for
//!   the engine's synchronous API.
//!
//! Its object layout (shared by both devices): one object per 4 KiB block at
//! `<prefix>/blocks/<n:020>` — zero-padded so lexicographic order
//! matches numeric order. Superblock slots, the lease block, and bitmap
//! areas are ordinary blocks at their block numbers.

// So that unit tests can share code with the integration tests.
#[cfg(test)]
extern crate self as churnfs_object;

pub mod blocks;
pub mod branch;
pub mod bucket;
pub mod caslog;
pub mod fault;
pub mod gc;
pub mod keys;
pub mod lab;
mod lineage;
pub mod liveness;
pub mod local_log;
pub mod manifest;
#[cfg(test)]
mod mark_model;
pub mod mem;
pub mod metered;
pub mod names;
pub mod namespace;
pub mod node_log;
#[cfg(test)]
mod numbers_model;
pub mod pins;
#[cfg(test)]
mod replay_model;
pub mod replica;
#[cfg(feature = "s3")]
pub mod s3;
pub mod segcache;
pub mod segment;
pub mod segtable;
#[cfg(feature = "sparse-mem")]
pub mod sparse_mem;
pub mod split;
pub mod store_check;
pub mod uri;
pub mod volume;

pub use branch::{first_use, Asked, Decision, FirstUse, ForkPath};
pub use bucket::{Bucket, CreateError, ETag, Fetched, ObjectMeta, ReplaceError};
pub use caslog::{CasError, CasLog};
pub use fault::{BucketOp, Fault, FaultBucket};
pub use gc::GcPolicy;
pub use keys::{ClusterKeys, VolumeId, VolumeKeys};
#[doc(hidden)]
pub use lineage::debug_origins;
pub use liveness::{
    acquire_volume, acquire_volume_unless, force_volume, AcceptLoss, LivenessPolicy, NodeLease,
};
pub use manifest::{Ancestor, CommitError, Lineage, Loss, Manifest, ManifestLog};
pub use mem::{MemObjectDevice, MemObjectStore};
pub use metered::{MeteredBucket, StoreStats};
pub use names::VolumeRef;
pub use node_log::{NodeLog, VolumeLog};
pub use replica::{open_replica, ReadReplica};
#[cfg(feature = "s3")]
pub use s3::{Limits, S3Bucket, S3ObjectDevice};
pub use segcache::{process_cache, set_process_cache, SegmentCache, SegmentCacheStats};
pub use segment::{SegmentDevice, TableView};
pub use store_check::check_conditional_writes;
pub use uri::VolumeUri;
pub use volume::{
    compactions_waiting, create_volume, open_volume, open_volume_as, open_volume_at,
    open_volume_read_only, ObjectVolume, VolumeStats,
};

/// Object key for block `n` under `prefix`. Zero-padded so
/// lexicographic order matches numeric order (matters for listing/GC).
pub fn block_key(prefix: &str, n: u64) -> String {
    if prefix.is_empty() {
        format!("blocks/{n:020}")
    } else {
        format!("{prefix}/blocks/{n:020}")
    }
}
