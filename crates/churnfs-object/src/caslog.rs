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
//!
//! [`LogTail`] is for the logs every node polls (namespace and control):
//! it finds the newest entry without listing, and trims old ones.

use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use crate::bucket::{Bucket, CreateError, ETag, Fetched};
use crate::gc::{self, GcPolicy};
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

/// What [`CasLog::tag`] says about an entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntryTag {
    Missing,
    /// This log has no ETags. The entry may or may not exist.
    Unknown,
    Is(ETag),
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

    /// [`CasLog::append`] that returns the entry's ETag, if there is one.
    fn append_tagged(&self, gen: u64, bytes: &[u8]) -> Result<Option<ETag>, CasError> {
        self.append(gen, bytes).map(|()| None)
    }

    /// The ETag of entry `gen`, without reading the entry.
    fn tag(&self, _gen: u64) -> io::Result<EntryTag> {
        Ok(EntryTag::Unknown)
    }

    /// [`CasLog::get`] with the ETag of what was read, if there is one.
    fn get_tagged(&self, gen: u64) -> io::Result<Option<(Vec<u8>, Option<ETag>)>> {
        Ok(self.get(gen)?.map(|bytes| (bytes, None)))
    }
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

    /// The result of a create of `gen` that did not succeed at once.
    ///
    /// Either the key exists, or the outcome is unknown. `found` is what
    /// was read back: our own bytes there mean our create took effect (a
    /// client-side retry or a lost reply); anything else means another
    /// writer won. Entries carry the writer's identity (owner and epoch),
    /// so two writers never produce equal bytes.
    fn settle<T>(
        &self,
        gen: u64,
        bytes: &[u8],
        failed: CreateError,
        found: io::Result<Option<(Vec<u8>, T)>>,
    ) -> Result<T, CasError> {
        let first = match failed {
            CreateError::Exists => None,
            CreateError::Io(e) => Some(e),
        };
        match found {
            Ok(Some((existing, tag))) if existing == bytes => Ok(tag),
            Ok(Some(_)) => Err(CasError::Exists),
            Ok(None) => Err(CasError::Io(first.unwrap_or_else(|| {
                let key = self.key(gen);
                io::Error::other(format!("{key}: create refused but object missing"))
            }))),
            Err(e) => Err(CasError::Io(first.unwrap_or(e))),
        }
    }
}

/// The store does not offer a call: use the plain one.
fn is_unsupported(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::Unsupported
}

impl CasLog for ObjectCasLog {
    fn append(&self, gen: u64, bytes: &[u8]) -> Result<(), CasError> {
        match self.bucket.put_create(&self.key(gen), bytes.to_vec()) {
            Ok(()) => Ok(()),
            Err(e) => {
                let found = self.get(gen).map(|o| o.map(|b| (b, ())));
                self.settle(gen, bytes, e, found)
            }
        }
    }

    fn append_tagged(&self, gen: u64, bytes: &[u8]) -> Result<Option<ETag>, CasError> {
        match self.bucket.put_create_etag(&self.key(gen), bytes.to_vec()) {
            Ok(tag) => Ok(Some(tag)),
            Err(CreateError::Io(e)) if is_unsupported(&e) => self.append(gen, bytes).map(|()| None),
            Err(e) => self.settle(gen, bytes, e, self.get_tagged(gen)),
        }
    }

    fn tag(&self, gen: u64) -> io::Result<EntryTag> {
        match self.bucket.head(&self.key(gen)) {
            Ok(Some(meta)) => Ok(EntryTag::Is(meta.etag)),
            Ok(None) => Ok(EntryTag::Missing),
            Err(e) if is_unsupported(&e) => Ok(EntryTag::Unknown),
            Err(e) => Err(e),
        }
    }

    fn get_tagged(&self, gen: u64) -> io::Result<Option<(Vec<u8>, Option<ETag>)>> {
        match self.bucket.get_if_changed(&self.key(gen), None) {
            Ok(Fetched::Object { data, etag }) => Ok(Some((data, Some(etag)))),
            Ok(Fetched::Missing) => Ok(None),
            Ok(Fetched::Unchanged) => Err(io::Error::other("unchanged from no version")),
            Err(e) if is_unsupported(&e) => Ok(self.get(gen)?.map(|bytes| (bytes, None))),
            Err(e) => Err(e),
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

/// How long entries of a trimmed log are kept at least. Every process
/// that uses a log must use the same values.
#[derive(Debug, Clone, Copy)]
pub struct Retention {
    /// Entries kept behind the newest one.
    pub entries: u64,
    /// An entry is kept until the trimming process has known it, or a
    /// later one, for this long.
    pub age: Duration,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            entries: 100,
            age: Duration::from_secs(24 * 3600),
        }
    }
}

/// `gen` was the newest entry, and nothing newer had ever been written,
/// at some moment after `at` (on the monotonic clock) and `wall`.
#[derive(Debug, Clone)]
struct Seen {
    gen: u64,
    bytes: Arc<Vec<u8>>,
    at: Instant,
    wall: SystemTime,
}

/// How many entries `LogTail::head` follows one by one before it lists.
const TAIL_STEPS: usize = 8;

/// After this many looks that found nothing newer, `LogTail::head` also
/// reads the remembered entry again: about once an hour at one look every
/// 2 s.
const CHECK_EVERY: u32 = 1800;

/// The newest end of a log that is read often and trimmed.
///
/// It remembers the newest entry and asks only for the next number. A
/// missing next entry could also have been written and trimmed since the
/// last look. But trimming spares every entry for [`Retention::age`], so
/// within that time after the last look, missing means never written.
/// Half of it is used, for clocks that run at different speeds; later
/// than that, the log is listed.
///
/// Both clocks can be wrong, as in a virtual machine that was paused. So
/// now and then it also checks that the remembered entry is still there.
/// Trimming is lowest first: if it is, the next one was not trimmed.
///
/// May be shared by threads. No lock is held during a request.
pub struct LogTail {
    log: Box<dyn CasLog>,
    keep: Retention,
    last: Mutex<Option<Seen>>,
    /// (generation, when this process first saw it as the newest),
    /// ascending: the age of entries, which carry no time themselves.
    first_seen: Mutex<Vec<(u64, Instant)>>,
    /// Everything below this was trimmed.
    trimmed: Mutex<u64>,
    /// Looks that found nothing newer since the remembered entry was last
    /// checked.
    unchecked: AtomicU32,
}

impl LogTail {
    pub fn new(log: Box<dyn CasLog>, keep: Retention) -> Self {
        Self {
            log,
            keep,
            last: Mutex::new(None),
            first_seen: Mutex::new(Vec::new()),
            trimmed: Mutex::new(0),
            unchecked: AtomicU32::new(0),
        }
    }

    /// The newest entry, or `None` if the log is empty. As long as it is the
    /// same, so is the `Arc`.
    pub fn head(&self) -> io::Result<Option<(u64, Arc<Vec<u8>>)>> {
        Ok(self.newest()?.map(|s| (s.gen, s.bytes)))
    }

    /// Append `gen`, the entry after the head this caller read. `Exists`
    /// means that it is not the newest entry now: read the head again.
    /// After `Io` it may or may not be.
    pub fn append(&self, gen: u64, bytes: &[u8]) -> Result<(), CasError> {
        let remembered = self.last.lock().unwrap().clone();
        let prev = match remembered {
            Some(s) if s.gen.saturating_add(1) >= gen => Some(s),
            None if gen == 1 => None,
            // Another thread may have dropped it since the caller's look.
            _ => self.newest()?,
        };
        let head = prev.as_ref().map_or(0, |s| s.gen);
        if head >= gen {
            return Err(CasError::Exists);
        }
        if head + 1 != gen {
            return Err(CasError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("entry {gen} does not follow the newest entry {head}"),
            )));
        }
        let done = self
            .log
            .append(gen, bytes)
            .and_then(|()| self.check_not_reused(prev.as_ref()));
        if done.is_err() {
            self.forget();
            return done;
        }
        let (at, wall) = match prev {
            // Not the time of the append: if the entry was there already
            // with the same bytes, others may have followed it.
            Some(p) => (p.at, p.wall),
            // Nothing is known about what follows entry 1: look next time.
            None => return Ok(()),
        };
        self.remember(&Seen {
            gen,
            bytes: Arc::new(bytes.to_vec()),
            at,
            wall,
        });
        Ok(())
    }

    /// After creating the entry that follows `prev`: had its number been
    /// used and trimmed before? Then the new entry is below the real head
    /// and nobody will read it (`Exists`). It stays until the next trim.
    /// Trimming is lowest first, so if `prev` is there, it was not.
    fn check_not_reused(&self, prev: Option<&Seen>) -> Result<(), CasError> {
        let ok = match prev {
            Some(p) => self.log.get(p.gen)?.as_deref() == Some(&p.bytes[..]),
            // Entry 1 is trimmed only once `keep.entries` + 1 follow it.
            None => {
                let newest = self.log.generations(0)?.last().copied().unwrap_or(0);
                newest <= self.keep.entries + 1
            }
        };
        if ok {
            Ok(())
        } else {
            Err(CasError::Exists)
        }
    }

    /// Delete the entries [`Retention`] no longer covers, lowest first.
    /// Returns how many went. Any process may do this at any time.
    pub fn trim(&self) -> io::Result<u64> {
        let Some(head) = self.newest()? else {
            return Ok(0);
        };
        let policy = GcPolicy {
            keep_manifests: self.keep.entries,
            manifest_min_age: self.keep.age,
            ..GcPolicy::default()
        };
        let bound = gc::trim_bound(head.gen, &self.first_seen.lock().unwrap(), &policy, None);
        if bound <= 1 || bound <= *self.trimmed.lock().unwrap() {
            return Ok(0);
        }
        // The bound follows from an entry that may only be remembered. If
        // the log was restored from a backup, all of it may lie below.
        if self.log.get(head.gen)?.as_deref() != Some(&head.bytes[..]) {
            // If the listing fails, the next look asks again.
            self.unchecked.store(CHECK_EVERY, Ordering::Relaxed);
            self.list(Some(&head))?;
            return Ok(0);
        }
        let n = self.log.trim_below(bound)?;
        let mut trimmed = self.trimmed.lock().unwrap();
        *trimmed = bound.max(*trimmed);
        Ok(n)
    }

    /// Drop what is remembered: the next look lists the log.
    pub(crate) fn forget(&self) {
        *self.last.lock().unwrap() = None;
    }

    fn newest(&self) -> io::Result<Option<Seen>> {
        let remembered = self.last.lock().unwrap().clone();
        if let Some(mut s) = remembered.clone().filter(|s| self.is_recent(s)) {
            for _ in 0..TAIL_STEPS {
                let (at, wall) = (Instant::now(), SystemTime::now());
                match self.log.get(s.gen + 1)? {
                    // `s.at` stays: that this entry is there does not show
                    // that the next was not trimmed a moment later. Only
                    // the time since the last known end shows that.
                    Some(bytes) => {
                        s.gen += 1;
                        s.bytes = Arc::new(bytes);
                    }
                    // Asked after the reply, which may have taken long.
                    None if !self.is_recent(&s) => break,
                    None if self.is_still_there(&s)? => {
                        (s.at, s.wall) = (at, wall);
                        self.remember(&s);
                        return Ok(Some(s));
                    }
                    None => break,
                }
            }
        }
        self.list(remembered.as_ref())
    }

    /// The newest entry by listing. `before` is what was remembered when
    /// this look began.
    fn list(&self, before: Option<&Seen>) -> io::Result<Option<Seen>> {
        let (at, wall) = (Instant::now(), SystemTime::now());
        let found = self.log.head(0)?;
        let end = found.as_ref().map_or(0, |(gen, _)| *gen);
        // A log only grows, and trimming keeps the newest entry. If it
        // ends earlier or otherwise than before, it was restored from a
        // backup: then what is known about later entries is void.
        if let Some(b) = before {
            let same = found.as_ref().is_some_and(|(_, bytes)| *bytes == *b.bytes);
            if end < b.gen || (end == b.gen && !same) {
                let mut last = self.last.lock().unwrap();
                if last
                    .as_ref()
                    .is_some_and(|l| l.gen == b.gen && l.bytes == b.bytes)
                {
                    *last = None;
                }
            }
        }
        // Another thread may just have seen a newer entry. Forgetting its
        // time only delays trimming.
        self.first_seen.lock().unwrap().retain(|&(g, _)| g <= end);
        {
            let mut trimmed = self.trimmed.lock().unwrap();
            if *trimmed > end {
                *trimmed = 0;
            }
        }
        let Some((gen, bytes)) = found else {
            self.forget();
            return Ok(None);
        };
        let bytes = match before {
            Some(b) if b.gen == gen && *b.bytes == bytes => Arc::clone(&b.bytes),
            _ => Arc::new(bytes),
        };
        let s = Seen {
            gen,
            bytes,
            at,
            wall,
        };
        self.remember(&s);
        Ok(Some(s))
    }

    /// Less than half the kept age since `s.at`, on both clocks: the
    /// monotonic one can stand still while the machine sleeps, the other
    /// can be set.
    fn is_recent(&self, s: &Seen) -> bool {
        let limit = self.keep.age / 2;
        s.at.elapsed() < limit && s.wall.elapsed().is_ok_and(|d| d < limit)
    }

    /// Needs no clock, but a request, so only once in [`CHECK_EVERY`] looks.
    /// Call it after the next entry was found missing, not before.
    fn is_still_there(&self, s: &Seen) -> io::Result<bool> {
        if self.unchecked.fetch_add(1, Ordering::Relaxed) + 1 < CHECK_EVERY {
            return Ok(true);
        }
        let there = self.log.get(s.gen)?.as_deref() == Some(&s.bytes[..]);
        // If it is gone and the listing fails, the next look asks again.
        if there {
            self.unchecked.store(0, Ordering::Relaxed);
        }
        Ok(there)
    }

    fn remember(&self, s: &Seen) {
        {
            // Threads may finish in another order than they looked.
            let mut last = self.last.lock().unwrap();
            match last.as_mut() {
                Some(l) if l.gen > s.gen || (l.gen == s.gen && l.at >= s.at) => {}
                Some(l) if l.gen == s.gen => (l.at, l.wall) = (s.at, s.wall),
                _ => *last = Some(s.clone()),
            }
        }
        let mut seen = self.first_seen.lock().unwrap();
        if seen.last().is_none_or(|&(g, _)| s.gen > g) {
            seen.push((s.gen, Instant::now()));
        }
        // Of those old enough to trim, the newest speaks for all.
        let old = seen.partition_point(|(_, t)| t.elapsed() >= self.keep.age);
        seen.drain(..old.saturating_sub(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BucketOp, Fault, FaultBucket, MemObjectStore};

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

    const KEEP: Retention = Retention {
        entries: 3,
        age: Duration::from_millis(200),
    };

    /// A store counting calls, and tails of one log on it.
    struct Tails(Arc<FaultBucket>);

    impl Tails {
        fn new() -> Self {
            Tails(Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new()))))
        }

        fn raw(&self) -> ObjectCasLog {
            ObjectCasLog::new(self.0.clone(), "r/cluster/ns")
        }

        fn tail(&self, keep: Retention) -> LogTail {
            LogTail::new(Box::new(self.raw()), keep)
        }

        fn fill(&self, gens: std::ops::RangeInclusive<u64>) {
            for g in gens {
                self.raw().append(g, &entry(g)).unwrap();
            }
        }

        /// (LISTs, GETs) made by `f`.
        fn cost(&self, f: impl FnOnce()) -> (u64, u64) {
            let now = || (self.0.calls(BucketOp::List), self.0.calls(BucketOp::Get));
            let before = now();
            f();
            (now().0 - before.0, now().1 - before.1)
        }
    }

    fn entry(g: u64) -> Vec<u8> {
        format!("e{g}").into_bytes()
    }

    fn head_is(t: &LogTail, g: u64) {
        assert_eq!(t.head().unwrap(), Some((g, entry(g).into())));
    }

    #[test]
    fn tail_follows_without_listing() {
        let s = Tails::new();
        let t = s.tail(Retention::default());
        // An empty log is listed every time.
        assert_eq!(s.cost(|| assert!(t.head().unwrap().is_none())), (1, 0));
        s.fill(1..=1);
        assert_eq!(s.cost(|| head_is(&t, 1)), (1, 1));
        assert_eq!(s.cost(|| head_is(&t, 1)), (0, 1));
        s.fill(2..=6);
        assert_eq!(s.cost(|| head_is(&t, 6)), (0, 6));
        s.fill(7..=26);
        assert_eq!(s.cost(|| head_is(&t, 26)), (1, TAIL_STEPS as u64 + 1));
        assert_eq!(s.cost(|| t.append(27, &entry(27)).unwrap()), (0, 1));
        assert_eq!(s.cost(|| head_is(&t, 27)), (0, 1));
    }

    #[test]
    fn tail_lists_after_being_cut_off() {
        let s = Tails::new();
        s.fill(1..=1);
        let (a, b) = (s.tail(KEEP), s.tail(KEEP));
        head_is(&a, 1);
        s.fill(2..=10);
        head_is(&b, 10);
        std::thread::sleep(KEEP.age);
        assert_eq!(b.trim().unwrap(), 6);
        head_is(&a, 10);
    }

    /// A log that runs `then` right after the first reply to `get`.
    struct AfterGet {
        log: ObjectCasLog,
        then: Then,
    }

    type Then = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

    impl CasLog for AfterGet {
        fn append(&self, gen: u64, bytes: &[u8]) -> Result<(), CasError> {
            self.log.append(gen, bytes)
        }
        fn head(&self, from: u64) -> io::Result<Option<(u64, Vec<u8>)>> {
            self.log.head(from)
        }
        fn get(&self, gen: u64) -> io::Result<Option<Vec<u8>>> {
            let r = self.log.get(gen);
            if let Some(f) = self.then.lock().unwrap().take() {
                f();
            }
            r
        }
        fn generations(&self, from: u64) -> io::Result<Vec<u64>> {
            self.log.generations(from)
        }
        fn trim_below(&self, gen: u64) -> io::Result<u64> {
            self.log.trim_below(gen)
        }
    }

    /// The next entry may still be there while the one after it is
    /// trimmed: finding one does not renew the time of the last look.
    #[test]
    fn tail_is_not_fooled_by_a_trim_while_following() {
        let s = Tails::new();
        s.fill(1..=1);
        let trimmer = s.raw();
        let a = LogTail::new(
            Box::new(AfterGet {
                log: s.raw(),
                then: Then::default(),
            }),
            KEEP,
        );
        // Read entry 1 through the raw log's LIST and GET.
        head_is(&a, 1);
        s.fill(2..=10);
        std::thread::sleep(KEEP.age);
        let hooked = LogTail::new(
            Box::new(AfterGet {
                log: s.raw(),
                then: Arc::new(Mutex::new(Some(Box::new(move || {
                    trimmer.trim_below(7).unwrap();
                })))),
            }),
            KEEP,
        );
        *hooked.last.lock().unwrap() = a.last.lock().unwrap().clone();
        head_is(&hooked, 10);
    }

    #[test]
    fn tail_distrusts_a_slow_reply() {
        let s = Tails::new();
        s.fill(1..=1);
        let t = s.tail(KEEP);
        head_is(&t, 1);
        s.0.set_delay(BucketOp::Get, KEEP.age / 2);
        // One GET for entry 2, one for the listed head.
        assert_eq!(s.cost(|| head_is(&t, 1)), (1, 2));
    }

    #[test]
    fn tail_distrusts_a_moved_wall_clock() {
        let s = Tails::new();
        s.fill(1..=1);
        let t = s.tail(Retention::default());
        let hour = Duration::from_secs(3600);
        head_is(&t, 1);
        for wall in [
            SystemTime::now() + hour,      // set back since
            SystemTime::now() - 13 * hour, // slept, or set forward
        ] {
            t.last.lock().unwrap().as_mut().unwrap().wall = wall;
            assert_eq!(s.cost(|| head_is(&t, 1)), (1, 1));
            assert_eq!(s.cost(|| head_is(&t, 1)), (0, 1));
        }
        t.last.lock().unwrap().as_mut().unwrap().wall -= 11 * hour;
        assert_eq!(s.cost(|| head_is(&t, 1)), (0, 1));
    }

    /// Both clocks stood still while others appended and trimmed.
    #[test]
    fn tail_recovers_without_a_clock() {
        let s = Tails::new();
        s.fill(1..=1);
        let t = s.tail(Retention::default());
        head_is(&t, 1);
        // At rest: one more GET in all these looks, and no LIST.
        let looks = u64::from(CHECK_EVERY);
        let rest = || (0..looks).for_each(|_| head_is(&t, 1));
        assert_eq!(s.cost(rest), (0, looks + 1));

        s.fill(2..=10);
        s.raw().trim_below(7).unwrap();
        let stale = (0..looks).take_while(|_| t.head().unwrap() == Some((1, entry(1).into())));
        assert_eq!(stale.count() as u64, looks - 1);
        head_is(&t, 10);

        // Another writer's entry under the remembered number is no proof.
        s.raw().trim_below(11).unwrap();
        s.raw().append(10, b"stray").unwrap();
        s.fill(20..=20);
        for _ in 0..looks {
            t.head().unwrap();
        }
        head_is(&t, 20);

        // Restored from a backup: the log ends earlier than remembered.
        s.raw().trim_below(21).unwrap();
        s.fill(3..=5);
        for _ in 0..looks {
            t.head().unwrap();
        }
        head_is(&t, 5);
        head_is(&t, 5);
        t.append(6, &entry(6)).unwrap();
        s.raw().trim_below(7).unwrap();
        s.fill(20..=20);
        t.forget();
        head_is(&t, 20);

        // A check that fails is repeated by the next look.
        t.unchecked.store(CHECK_EVERY - 1, Ordering::Relaxed);
        s.0.fail_nth(BucketOp::Get, "", 2, Fault::Before);
        t.head().unwrap_err();
        assert_eq!(s.cost(|| head_is(&t, 20)), (0, 2));
        assert_eq!(s.cost(|| head_is(&t, 20)), (0, 1));
    }

    /// Restored from a backup while the node did not look for long.
    #[test]
    fn tail_follows_a_restored_log_after_a_pause() {
        let s = Tails::new();
        let pause = |t: &LogTail| {
            t.last.lock().unwrap().as_mut().unwrap().wall -= Duration::from_secs(13 * 3600);
        };
        s.fill(20..=20);
        let t = s.tail(Retention::default());
        head_is(&t, 20);
        s.raw().trim_below(21).unwrap();
        s.fill(1..=5);
        pause(&t);
        head_is(&t, 5);
        assert_eq!(s.cost(|| head_is(&t, 5)), (0, 1));
        t.append(6, &entry(6)).unwrap();

        // It ends with the same number, but another entry.
        s.raw().trim_below(7).unwrap();
        s.raw().append(6, b"restored").unwrap();
        pause(&t);
        for _ in 0..2 {
            assert_eq!(t.head().unwrap(), Some((6, b"restored".to_vec().into())));
        }

        // Empty.
        s.raw().trim_below(7).unwrap();
        pause(&t);
        assert_eq!(t.head().unwrap(), None);
        t.append(1, &entry(1)).unwrap();
        head_is(&t, 1);
    }

    /// The remembered head must not let the restored log be trimmed away.
    #[test]
    fn trim_spares_a_restored_log() {
        let s = Tails::new();
        let keep = Retention {
            entries: 3,
            age: Duration::from_secs(20),
        };
        let t = s.tail(keep);
        s.fill(1..=20);
        head_is(&t, 20);
        let old = Instant::now().checked_sub(keep.age).unwrap();
        *t.first_seen.lock().unwrap() = vec![(20, old)];
        *t.trimmed.lock().unwrap() = 10;
        s.raw().trim_below(21).unwrap();
        s.fill(4..=8);
        assert_eq!(t.trim().unwrap(), 0);
        assert_eq!(s.raw().list_gens(0).unwrap(), [4, 5, 6, 7, 8]);
        head_is(&t, 8);
        assert_eq!(t.trim().unwrap(), 0);
        // Known for long enough: trimmed as usual, whatever was trimmed
        // before the restore.
        *t.first_seen.lock().unwrap() = vec![(8, old)];
        assert_eq!(t.trim().unwrap(), 1);
        head_is(&t, 8);
    }

    /// A look that finds its entry gone must not undo what another thread
    /// learned meanwhile.
    #[test]
    fn an_older_look_does_not_wipe_a_newer_one() {
        let s = Tails::new();
        s.fill(1..=1);
        let then = Then::default();
        let hook = AfterGet {
            log: s.raw(),
            then: then.clone(),
        };
        let t = Arc::new(LogTail::new(Box::new(hook), Retention::default()));
        head_is(&t, 1);
        s.fill(2..=10);
        s.raw().trim_below(7).unwrap();
        let newer = {
            let other = s.tail(Retention::default());
            head_is(&other, 10);
            let seen = other.last.lock().unwrap().clone();
            seen.unwrap()
        };
        let t2 = t.clone();
        *then.lock().unwrap() = Some(Box::new(move || t2.remember(&newer)));
        t.unchecked.store(CHECK_EVERY - 1, Ordering::Relaxed);
        s.0.fail_nth(BucketOp::List, "", 1, Fault::Before);
        t.head().unwrap_err();
        assert_eq!(t.last.lock().unwrap().as_ref().map(|l| l.gen), Some(10));
        assert_eq!(s.cost(|| head_is(&t, 10)).0, 0);

        // The same when the log then ends earlier than this look knew.
        let before = t.last.lock().unwrap().clone().unwrap();
        s.fill(11..=11);
        head_is(&t, 11);
        s.raw().trim_below(12).unwrap();
        s.fill(3..=5);
        t.list(Some(&before)).unwrap();
        assert_eq!(t.last.lock().unwrap().as_ref().map(|l| l.gen), Some(11));
    }

    /// The entry is gone and the listing fails: no look may return it
    /// again.
    #[test]
    fn a_failed_listing_does_not_bring_the_old_entry_back() {
        let s = Tails::new();
        let fail = || s.0.fail_nth(BucketOp::List, "", 1, Fault::Before);
        s.fill(1..=1);
        let t = s.tail(Retention::default());
        head_is(&t, 1);
        s.fill(2..=10);
        s.raw().trim_below(7).unwrap();
        t.unchecked.store(CHECK_EVERY - 1, Ordering::Relaxed);
        for _ in 0..3 {
            fail();
            t.head().unwrap_err();
        }
        head_is(&t, 10);
        head_is(&t, 10);
        assert_eq!(s.cost(|| head_is(&t, 10)), (0, 1));

        // The same when trimming notices it.
        let keep = Retention {
            entries: 3,
            age: Duration::from_secs(20),
        };
        let t = s.tail(keep);
        head_is(&t, 10);
        let old = Instant::now().checked_sub(keep.age).unwrap();
        *t.first_seen.lock().unwrap() = vec![(10, old)];
        s.raw().trim_below(11).unwrap();
        s.fill(3..=5);
        fail();
        t.trim().unwrap_err();
        head_is(&t, 5);
        assert_eq!(s.raw().list_gens(0).unwrap(), [3, 4, 5]);
    }

    #[test]
    fn tail_append_must_follow_the_head() {
        let s = Tails::new();
        s.fill(1..=3);
        let t = s.tail(Retention::default());
        // Nothing remembered: it looks for itself.
        assert!(matches!(t.append(3, b"x"), Err(CasError::Exists)));
        for g in [0, 1, 2, 3] {
            assert!(matches!(t.append(g, b"x"), Err(CasError::Exists)), "{g}");
        }
        assert!(matches!(t.append(5, b"x"), Err(CasError::Io(_))));
        assert_eq!(s.raw().list_gens(0).unwrap(), [1, 2, 3]);
        t.append(4, &entry(4)).unwrap();
        head_is(&t, 4);
        assert!(matches!(
            s.tail(KEEP).append(0, b"x"),
            Err(CasError::Exists)
        ));
        let empty = Tails::new();
        assert!(matches!(
            empty.tail(KEEP).append(2, b"x"),
            Err(CasError::Io(_))
        ));
    }

    /// A writer that slept until its number was used and trimmed.
    #[test]
    fn tail_append_notices_a_reused_number() {
        let s = Tails::new();
        s.fill(1..=1);
        let a = s.tail(KEEP);
        head_is(&a, 1);
        s.fill(2..=10);
        s.raw().trim_below(7).unwrap();
        assert!(matches!(a.append(2, b"mine"), Err(CasError::Exists)));
        // The stray entry misleads nobody.
        assert_eq!(s.raw().list_gens(0).unwrap(), [2, 7, 8, 9, 10]);
        head_is(&a, 10);
        head_is(&s.tail(KEEP), 10);
        a.append(11, &entry(11)).unwrap();
        head_is(&a, 11);
        std::thread::sleep(KEEP.age);
        assert_eq!(a.trim().unwrap(), 2);
        assert_eq!(s.raw().list_gens(0).unwrap(), [8, 9, 10, 11]);
    }

    #[test]
    fn tail_first_entry() {
        // The number 1 was used and trimmed.
        for newest in [5, 10] {
            let s = Tails::new();
            let t = s.tail(KEEP);
            assert!(t.head().unwrap().is_none());
            s.fill(1..=newest);
            s.raw().trim_below(newest - KEEP.entries).unwrap();
            assert!(matches!(t.append(1, b"mine"), Err(CasError::Exists)));
            head_is(&t, newest);
        }
        // Really the first, also if the reply is lost or others follow.
        let s = Tails::new();
        let t = s.tail(KEEP);
        s.0.fail_nth(BucketOp::PutCreate, "", 1, Fault::After);
        t.append(1, &entry(1)).unwrap();
        head_is(&t, 1);
        assert_eq!(s.raw().list_gens(0).unwrap(), [1]);
        s.fill(2..=4);
        let again = s.tail(KEEP);
        again.append(1, &entry(1)).unwrap();
        head_is(&again, 4);
    }

    #[test]
    fn tail_faults() {
        let s = Tails::new();
        s.fill(1..=1);
        let t = s.tail(Retention::default());
        for op in [BucketOp::List, BucketOp::Get, BucketOp::Get] {
            s.0.fail_nth(op, "", 1, Fault::Before);
            t.head().unwrap_err();
            head_is(&t, 1);
        }
        // The first entry found is kept back when the next GET fails.
        s.fill(2..=2);
        s.0.fail_nth(BucketOp::Get, "", 2, Fault::Before);
        t.head().unwrap_err();
        head_is(&t, 2);
        // Lost reply to the create.
        s.0.fail_nth(BucketOp::PutCreate, "", 1, Fault::After);
        t.append(3, &entry(3)).unwrap();
        head_is(&t, 3);
        // The entry before the new one cannot be read: unknown.
        s.0.fail_nth(BucketOp::Get, "", 1, Fault::Before);
        assert!(matches!(t.append(4, &entry(4)), Err(CasError::Io(_))));
        head_is(&t, 4);
        assert_eq!(s.raw().list_gens(0).unwrap(), [1, 2, 3, 4]);
    }

    #[test]
    fn trim_keeps_count_and_age() {
        let s = Tails::new();
        let by_count = Retention {
            entries: 100,
            age: Duration::ZERO,
        };
        s.fill(1..=101);
        let t = s.tail(by_count);
        assert_eq!(t.trim().unwrap(), 0);
        s.fill(102..=150);
        assert_eq!(t.trim().unwrap(), 49);
        let left = s.raw().list_gens(0).unwrap();
        assert_eq!(left, (50..=150).collect::<Vec<_>>());
        head_is(&t, 150);
        head_is(&s.tail(Retention::default()), 150);
        // Nothing new: no LIST and no DELETE. Only age zero lists here.
        let deletes = s.0.calls(BucketOp::Delete);
        assert_eq!(t.trim().unwrap(), 0);
        assert_eq!(s.0.calls(BucketOp::Delete), deletes);

        // Young entries stay, however many there are.
        let hour = Duration::from_secs(3600);
        let old = s.tail(Retention {
            entries: 3,
            age: hour,
        });
        head_is(&old, 150);
        old.first_seen.lock().unwrap()[0].1 -= 2 * hour;
        s.fill(151..=160);
        assert_eq!(old.trim().unwrap(), 101, "up to 150");
        s.fill(161..=170);
        assert_eq!(old.trim().unwrap(), 0);
        assert_eq!(s.raw().list_gens(0).unwrap()[0], 151);
    }

    #[test]
    fn trim_goes_on_after_a_failure() {
        let s = Tails::new();
        s.fill(1..=10);
        let t = s.tail(KEEP);
        head_is(&t, 10);
        std::thread::sleep(KEEP.age);
        s.0.fail_nth(BucketOp::Delete, "", 3, Fault::Before);
        t.trim().unwrap_err();
        assert_eq!(s.raw().list_gens(0).unwrap(), (3..=10).collect::<Vec<_>>());
        assert_eq!(t.trim().unwrap(), 4);
        assert_eq!(s.raw().list_gens(0).unwrap(), [7, 8, 9, 10]);
    }
}
