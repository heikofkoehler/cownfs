//! The object-store operations the shared design is built on
//! (`docs/shared-object-design.md`).
//!
//! [`Bucket`] is a small synchronous interface over a flat key space.
//! Its one write primitive is [`Bucket::put_create`]: create an object
//! only if the key is free. That single operation is the commit, the
//! lock and the fence of the design. There is no unconditional
//! overwrite: every object the engine creates is write-once.
//!
//! Implementations: [`crate::MemObjectStore`] (in-memory fake) and
//! [`crate::S3Bucket`] (feature `s3`).

use std::fmt;
use std::io;

/// Why a [`Bucket::put_create`] did not create the object.
#[derive(Debug)]
pub enum CreateError {
    /// The key already holds an object. Nothing was changed.
    Exists,
    /// Transport or store failure. The object may or may not exist.
    Io(io::Error),
}

impl fmt::Display for CreateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CreateError::Exists => write!(f, "object already exists"),
            CreateError::Io(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for CreateError {}

impl From<io::Error> for CreateError {
    fn from(e: io::Error) -> Self {
        CreateError::Io(e)
    }
}

/// A flat, strongly consistent key space with conditional create.
///
/// Keys are `/`-separated paths without a leading or trailing `/` and
/// without empty components (see [`crate::keys`]).
pub trait Bucket: Send + Sync {
    /// Create `key` with `data` only if no object exists there
    /// (`If-None-Match: *`). Of several concurrent creates of one key,
    /// exactly one succeeds.
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError>;

    /// The whole object, or `None` if it does not exist.
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>>;

    /// `len` bytes starting at `start`, or `None` if the object does
    /// not exist. A range past the end of the object is an error.
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>>;

    /// Every key under directory `dir` (recursively) that sorts after
    /// `after` (all of them when `None`), in ascending order. A listing
    /// sees every create that was acknowledged before it started.
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>>;

    /// Delete `key`. Deleting a missing key succeeds.
    fn delete(&self, key: &str) -> io::Result<()>;

    /// Create or overwrite `key`. Only for objects that carry no
    /// filesystem state (reader pins, heartbeats): everything else is
    /// written once with [`Bucket::put_create`].
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()>;
}

/// True if `key` lies under directory `dir` (or `dir` is the root).
pub(crate) fn under_dir(key: &str, dir: &str) -> bool {
    dir.is_empty()
        || (key.len() > dir.len() && key.starts_with(dir) && key.as_bytes()[dir.len()] == b'/')
}

#[cfg(test)]
mod tests {
    use super::under_dir;

    #[test]
    fn under_dir_matches_whole_components() {
        assert!(under_dir("a/b/c", "a/b"));
        assert!(under_dir("a/b/c", ""));
        assert!(!under_dir("a/bc", "a/b"));
        assert!(!under_dir("a/b", "a/b"));
    }
}
