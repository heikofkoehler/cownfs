//! churnfs-core: the churnfs copy-on-write filesystem without network code.
//!
//! [`engine`] is the filesystem. It keeps its metadata in B-trees
//! ([`btree`], stored by [`store`]) on a [`block`] device. An image file has
//! a [`superblock`], a [`lease`] block and a free-space [`bitmap`]. An object
//! volume has none of them: [`volume`] is the interface through which it
//! commits a manifest instead, and [`space`] holds the allocators of both.

pub const BLOCK_SIZE: usize = 4096;

/// One filesystem block.
pub type Block = [u8; BLOCK_SIZE];

pub mod bitmap;
pub mod block;
pub mod btree;
pub mod checksum;
pub mod crash_enum;
pub mod engine;
pub mod health;
pub mod lease;
pub mod siphash;
pub mod space;
pub mod store;
pub mod superblock;
pub mod txg;
pub mod volume;
pub mod wanted;
