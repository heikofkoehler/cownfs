//! Write-once logs: the commit primitive of the shared design.
//!
//! A [`CasLog`] is a sequence of numbered entries. Entry `gen` can be
//! created once; of several writers racing to create it, exactly one
//! wins, and every other writer learns it lost ([`CasError::Exists`]).
//! The manifest log of a volume and the cluster's namespace and
//! controller logs are all `CasLog`s (`docs/shared-object-design.md`,
//! "Where metadata lives").
//!
//! [`ObjectCasLog`] keeps one object per entry under a directory of a
//! [`Bucket`], at `<dir>/<gen:020>`.

use std::fmt;
use std::io;
use std::sync::Arc;

use crate::bucket::{Bucket, CreateError};
use crate::keys::{gen_name, parse_gen_name};

/// Why a [`CasLog::append`] did not create the entry.
#[derive(Debug)]
pub enum CasError {
    /// Another writer created this generation first. For a volume's
    /// manifest log this means the caller has been replaced.
    Exists,
    /// Transport or store failure; whether the entry exists is unknown.
    Io(io::Error),
}

impl fmt::Display for CasError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CasError::Exists => write!(f, "log entry already exists"),
            CasError::Io(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for CasError {}

impl From<io::Error> for CasError {
    fn from(e: io::Error) -> Self {
        CasError::Io(e)
    }
}

pub trait CasLog: Send + Sync {
    /// Create entry `gen` if absent. `Err(Exists)` means another writer
    /// won. Appending bytes identical to an existing entry succeeds:
    /// that is this writer's own earlier attempt whose reply was lost.
    fn append(&self, gen: u64, bytes: &[u8]) -> Result<(), CasError>;

    /// The newest entry at or after `from`, or `None` if there is none.
    fn head(&self, from: u64) -> io::Result<Option<(u64, Vec<u8>)>>;

    /// Entry `gen`, or `None` if it does not exist.
    fn get(&self, gen: u64) -> io::Result<Option<Vec<u8>>>;

    /// The generations at or after `from`, ascending.
    fn generations(&self, from: u64) -> io::Result<Vec<u64>>;

    /// Delete every entry below `gen`, lowest first, stopping at the
    /// first failure, so the entries that remain always form a suffix
    /// of the log. Returns how many were deleted.
    fn trim_below(&self, gen: u64) -> io::Result<u64>;
}

/// A [`CasLog`] stored as one object per entry in a [`Bucket`].
pub struct ObjectCasLog {
    bucket: Arc<dyn Bucket>,
    dir: String,
}

/// How often `head` re-lists when the newest listed entry vanishes
/// before it can be read (a GC racing the reader).
const HEAD_RETRIES: usize = 8;

impl ObjectCasLog {
    /// Log at `dir` (for a volume: [`crate::keys::VolumeKeys::manifest_dir`]).
    pub fn new(bucket: Arc<dyn Bucket>, dir: impl Into<String>) -> Self {
        Self {
            bucket,
            dir: dir.into(),
        }
    }

    pub fn dir(&self) -> &str {
        &self.dir
    }

    fn key(&self, gen: u64) -> String {
        format!("{}/{}", self.dir, gen_name(gen))
    }

    /// Generations at or after `from`, ascending. Objects in the
    /// directory whose names are not generation numbers are ignored.
    pub fn list_gens(&self, from: u64) -> io::Result<Vec<u64>> {
        let after = from.checked_sub(1).map(|g| self.key(g));
        let keys = self.bucket.list_after(&self.dir, after.as_deref())?;
        let prefix_len = self.dir.len() + 1;
        let mut gens: Vec<u64> = keys
            .iter()
            .filter_map(|k| k.get(prefix_len..))
            .filter_map(parse_gen_name)
            .filter(|&g| g >= from)
            .collect();
        gens.sort_unstable();
        Ok(gens)
    }
}

impl CasLog for ObjectCasLog {
    fn append(&self, gen: u64, bytes: &[u8]) -> Result<(), CasError> {
        let key = self.key(gen);
        let first = match self.bucket.put_create(&key, bytes.to_vec()) {
            Ok(()) => return Ok(()),
            Err(CreateError::Exists) => None,
            Err(CreateError::Io(e)) => Some(e),
        };
        // Either the key exists, or the outcome is unknown. Read it
        // back: our own bytes there mean our create took effect (a
        // client-side retry or a lost reply); anything else means
        // another writer won. Entries carry the writer's identity
        // (owner and epoch), so two writers never produce equal bytes.
        match self.bucket.get(&key) {
            Ok(Some(existing)) if existing == bytes => Ok(()),
            Ok(Some(_)) => Err(CasError::Exists),
            Ok(None) => Err(CasError::Io(first.unwrap_or_else(|| {
                io::Error::other(format!("{key}: create refused but object missing"))
            }))),
            Err(e) => Err(CasError::Io(first.unwrap_or(e))),
        }
    }

    fn head(&self, from: u64) -> io::Result<Option<(u64, Vec<u8>)>> {
        for _ in 0..HEAD_RETRIES {
            let Some(&newest) = self.list_gens(from)?.last() else {
                return Ok(None);
            };
            if let Some(bytes) = self.bucket.get(&self.key(newest))? {
                return Ok(Some((newest, bytes)));
            }
        }
        Err(io::Error::other(format!(
            "{}: newest entry kept vanishing while reading the head",
            self.dir
        )))
    }

    fn get(&self, gen: u64) -> io::Result<Option<Vec<u8>>> {
        self.bucket.get(&self.key(gen))
    }

    fn generations(&self, from: u64) -> io::Result<Vec<u64>> {
        self.list_gens(from)
    }

    fn trim_below(&self, gen: u64) -> io::Result<u64> {
        let mut n = 0;
        for g in self.list_gens(0)?.into_iter().take_while(|&g| g < gen) {
            self.bucket.delete(&self.key(g))?;
            n += 1;
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemObjectStore;

    fn log() -> (Arc<MemObjectStore>, ObjectCasLog) {
        let store = Arc::new(MemObjectStore::new());
        let log = ObjectCasLog::new(store.clone(), "r/vol/v/manifest");
        (store, log)
    }

    #[test]
    fn append_and_head() {
        let (_, log) = log();
        assert!(log.head(0).unwrap().is_none());
        log.append(1, b"one").unwrap();
        log.append(2, b"two").unwrap();
        assert_eq!(log.head(0).unwrap(), Some((2, b"two".to_vec())));
        assert_eq!(log.head(2).unwrap(), Some((2, b"two".to_vec())));
        assert!(log.head(3).unwrap().is_none());
        assert_eq!(log.get(1).unwrap(), Some(b"one".to_vec()));
        assert_eq!(log.list_gens(0).unwrap(), vec![1, 2]);
    }

    #[test]
    fn second_writer_of_a_generation_loses() {
        let (_, log) = log();
        log.append(5, b"winner").unwrap();
        assert!(matches!(log.append(5, b"loser"), Err(CasError::Exists)));
        assert_eq!(log.get(5).unwrap(), Some(b"winner".to_vec()));
    }

    #[test]
    fn lost_reply_is_recognized_as_own_success() {
        let (store, log) = log();
        store.lose_create_replies(1);
        // The create landed but the reply was lost: append reads the
        // entry back, finds its own bytes, and reports success.
        log.append(1, b"mine").unwrap();
        // A retry of the same append also succeeds.
        log.append(1, b"mine").unwrap();
        assert!(matches!(log.append(1, b"other"), Err(CasError::Exists)));
    }

    #[test]
    fn head_ignores_foreign_objects_and_gaps() {
        let (store, log) = log();
        log.append(3, b"three").unwrap();
        log.append(10, b"ten").unwrap();
        store.put_create("r/vol/v/manifest/tmp", vec![1]).unwrap();
        store
            .put_create("r/vol/v/manifest-other/00000000000000000099", vec![1])
            .unwrap();
        assert_eq!(log.head(0).unwrap(), Some((10, b"ten".to_vec())));
        assert_eq!(log.list_gens(4).unwrap(), vec![10]);
    }

    #[test]
    fn head_survives_deleted_old_entries() {
        let (store, log) = log();
        for g in 1..=5 {
            log.append(g, format!("m{g}").as_bytes()).unwrap();
        }
        for g in 1..=3 {
            store.delete(&log.key(g)).unwrap();
        }
        assert_eq!(log.head(0).unwrap(), Some((5, b"m5".to_vec())));
    }
}
