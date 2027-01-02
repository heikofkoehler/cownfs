//! The object-store operations the shared design is built on
//! (`docs/shared-object-design.md`).
//!
//! [`Bucket`] is a small synchronous interface over a flat key space.
//! Its one write primitive is [`Bucket::put_create`]: create an object
//! only if the key is free. That single operation is the commit, the
//! lock and the fence of the design: every object that carries
//! filesystem state is write-once.
//!
//! Small objects without filesystem state may be overwritten, either
//! blindly ([`Bucket::put`]) or only while they hold a known version
//! ([`Bucket::put_if_match`]).
//!
//! Implementations: [`crate::MemObjectStore`] (in-memory fake),
//! [`crate::S3Bucket`] (feature `s3`) and, for tests of very large volumes,
//! `sparse_mem::SparseMemStore`.

use std::fmt;
use std::io;

use churnfs_core::health::{is_outage, unavailable};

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

/// Version of an object's content, as the store names it. Compare for
/// equality only. Equal contents may have equal ETags.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ETag(String);

impl ETag {
    pub fn new(tag: String) -> Self {
        Self(tag)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What [`Bucket::head`] and [`Bucket::list_meta`] tell about an object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub etag: ETag,
    pub size: u64,
}

/// The answer of [`Bucket::get_if_changed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fetched {
    /// No such object.
    Missing,
    /// The object still has the known ETag.
    Unchanged,
    Object {
        data: Vec<u8>,
        etag: ETag,
    },
}

/// Why a [`Bucket::put_if_match`] did not report success.
#[derive(Debug)]
pub enum ReplaceError {
    /// The object is missing or has another ETag than expected.
    Stale,
    /// Failed or unknown: the write may or may not have taken effect.
    Io(io::Error),
}

impl fmt::Display for ReplaceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReplaceError::Stale => write!(f, "object is missing or has changed"),
            ReplaceError::Io(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for ReplaceError {}

impl From<io::Error> for ReplaceError {
    fn from(e: io::Error) -> Self {
        ReplaceError::Io(e)
    }
}

/// `e` once more, for each key of a batch that failed as a whole.
pub(crate) fn copy_error(e: &io::Error) -> io::Error {
    match is_outage(e) {
        true => unavailable(e.kind(), e.to_string()),
        false => io::Error::new(e.kind(), e.to_string()),
    }
}

/// A flat, strongly consistent key space with conditional create.
///
/// Keys are `/`-separated paths without a leading or trailing `/` and
/// without empty components (see [`crate::keys`]).
pub trait Bucket: Send + Sync {
    /// The name of the bucket, for messages. None if it has none.
    fn name(&self) -> Option<&str> {
        None
    }

    /// Create `key` with `data` only if no object exists there
    /// (`If-None-Match: *`). Of several concurrent creates of one key,
    /// exactly one succeeds.
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.put_create_etag(key, data).map(drop)
    }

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
    /// filesystem state (reader pins, sessions): everything else is
    /// written once with [`Bucket::put_create`].
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.put_etag(key, data).map(drop)
    }

    /// ETag and size of `key`, or `None` if it does not exist.
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>>;

    /// [`Bucket::list_after`] with the ETag and size of every object: the
    /// same ETag that the other calls return. One changed object among
    /// many shows without a request per object.
    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>>;

    /// The whole object with its ETag, unless its ETag is still `known`.
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched>;

    /// [`Bucket::put_create`] that returns the ETag of the new object.
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError>;

    /// [`Bucket::put`] that returns the ETag of the new content.
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag>;

    /// Replace `key` only while its ETag is `expected` (`If-Match`).
    /// Returns the ETag of the new content.
    ///
    /// 1. A missing object and a changed object are both `Stale`.
    /// 2. `Ok` means that `data` was the current content at some moment
    ///    after the call began.
    /// 3. Neither `Stale` nor `Io` proves that this call wrote nothing.
    ///    The S3 client repeats a request after a 5xx reply, so a refusal
    ///    can be the answer to our own earlier attempt. After either, read
    ///    the object back and look for your own content.
    /// 4. Every write must have different content, for example a session
    ///    ID plus a counter: equal bytes give equal ETags on S3, so an old
    ///    ETag would become valid again. A session must recognise each of
    ///    its own writes by its ID, not only the last one.
    fn put_if_match(&self, key: &str, data: Vec<u8>, expected: &ETag)
        -> Result<ETag, ReplaceError>;

    /// Delete many keys: one result per key, in the order of `keys`. A
    /// missing key is `Ok`. After an error the key may be gone or not.
    fn delete_many(&self, keys: &[String]) -> Vec<io::Result<()>> {
        keys.iter().map(|key| self.delete(key)).collect()
    }
}

/// For test doubles around a store: inside `impl Bucket for X`, the methods
/// named, and [`Bucket::name`], call the same one of the field `$inner`.
#[doc(hidden)]
#[macro_export]
macro_rules! pass_on {
    (@ get $inner:tt) => {
        fn get(&self, key: &str) -> std::io::Result<Option<Vec<u8>>> {
            self.$inner.get(key)
        }
    };
    (@ get_range $inner:tt) => {
        fn get_range(&self, key: &str, at: u64, len: u64) -> std::io::Result<Option<Vec<u8>>> {
            self.$inner.get_range(key, at, len)
        }
    };
    (@ list_after $inner:tt) => {
        fn list_after(&self, dir: &str, after: Option<&str>) -> std::io::Result<Vec<String>> {
            self.$inner.list_after(dir, after)
        }
    };
    (@ delete $inner:tt) => {
        fn delete(&self, key: &str) -> std::io::Result<()> {
            self.$inner.delete(key)
        }
    };
    (@ head $inner:tt) => {
        fn head(&self, key: &str) -> std::io::Result<Option<$crate::ObjectMeta>> {
            self.$inner.head(key)
        }
    };
    (@ list_meta $inner:tt) => {
        fn list_meta(
            &self,
            dir: &str,
            after: Option<&str>,
        ) -> std::io::Result<Vec<(String, $crate::ObjectMeta)>> {
            self.$inner.list_meta(dir, after)
        }
    };
    (@ get_if_changed $inner:tt) => {
        fn get_if_changed(
            &self,
            key: &str,
            known: Option<&$crate::ETag>,
        ) -> std::io::Result<$crate::Fetched> {
            self.$inner.get_if_changed(key, known)
        }
    };
    (@ put_create_etag $inner:tt) => {
        fn put_create_etag(
            &self,
            key: &str,
            data: Vec<u8>,
        ) -> Result<$crate::ETag, $crate::CreateError> {
            self.$inner.put_create_etag(key, data)
        }
    };
    (@ put_etag $inner:tt) => {
        fn put_etag(&self, key: &str, data: Vec<u8>) -> std::io::Result<$crate::ETag> {
            self.$inner.put_etag(key, data)
        }
    };
    (@ put_if_match $inner:tt) => {
        fn put_if_match(
            &self,
            key: &str,
            data: Vec<u8>,
            expected: &$crate::ETag,
        ) -> Result<$crate::ETag, $crate::ReplaceError> {
            self.$inner.put_if_match(key, data, expected)
        }
    };
    ($inner:tt: $($method:ident)+) => {
        fn name(&self) -> Option<&str> {
            self.$inner.name()
        }
        $($crate::pass_on!(@ $method $inner);)+
    };
}

/// What to call the object `key` in a message: `s3://<bucket>/<key>`, or the
/// key if the bucket has no name.
pub(crate) fn object_name(bucket: &dyn Bucket, key: &str) -> String {
    match bucket.name() {
        Some(name) => format!("s3://{name}/{key}"),
        None => key.to_string(),
    }
}

/// True if `key` lies under directory `dir` (or `dir` is the root).
pub(crate) fn under_dir(key: &str, dir: &str) -> bool {
    dir.is_empty()
        || (key.len() > dir.len() && key.starts_with(dir) && key.as_bytes()[dir.len()] == b'/')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn under_dir_matches_whole_components() {
        assert!(under_dir("a/b/c", "a/b"));
        assert!(under_dir("a/b/c", ""));
        assert!(!under_dir("a/bc", "a/b"));
        assert!(!under_dir("a/b", "a/b"));
    }

    #[test]
    fn delete_many_falls_back_to_delete() {
        struct Single(crate::MemObjectStore);
        impl Bucket for Single {
            fn delete(&self, key: &str) -> io::Result<()> {
                if key == "stuck" {
                    return Err(io::Error::other("stuck"));
                }
                self.0.delete(key)
            }
            crate::pass_on!(
                0: get get_range list_after head list_meta get_if_changed put_create_etag put_etag
                put_if_match
            );
        }
        let b = Single(crate::MemObjectStore::new());
        for key in ["a", "b", "stuck"] {
            b.put(key, vec![1]).unwrap();
        }
        let keys = ["a", "stuck", "missing", "b"].map(String::from);
        let ok: Vec<bool> = b.delete_many(&keys).iter().map(|r| r.is_ok()).collect();
        assert_eq!(ok, [true, false, true, true]);
        assert_eq!(b.0.object_keys(), ["stuck"]);
    }
}
