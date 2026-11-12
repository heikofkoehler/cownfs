//! Block devices backed by object storage.
//!
//! Two implementations of [`cownfs_core::block::BlockDevice`]:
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
//! Object layout (shared by both): one object per 4 KiB block at
//! `<prefix>/blocks/<n:020>` — zero-padded so lexicographic order
//! matches numeric order. Superblock slots, the lease block, and bitmap
//! areas are ordinary blocks at their block numbers. This is the
//! prototype layout; segment packing is follow-up work (see
//! `docs/object-storage.md`).

pub mod mem;
#[cfg(feature = "s3")]
pub mod s3;

pub use mem::{MemObjectDevice, MemObjectStore};
#[cfg(feature = "s3")]
pub use s3::S3ObjectDevice;

/// Object key for block `n` under `prefix`. Zero-padded so
/// lexicographic order matches numeric order (matters for listing/GC).
pub fn block_key(prefix: &str, n: u64) -> String {
    if prefix.is_empty() {
        format!("blocks/{n:020}")
    } else {
        format!("{prefix}/blocks/{n:020}")
    }
}
