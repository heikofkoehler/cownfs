//! Cache of decoded segments and pages of segment tables, limited by bytes
//! and shared by all volumes of a process.
//!
//! An entry never goes stale: segments, packs and table
//! pages are written once, so one [`CacheKey`] has one content for ever. A
//! segment that moves gets a new key, and the entry under the old one ages
//! out. So nothing is removed when a volume closes or its table changes.
//!
//! Concurrent misses of one key share one download, also when it fails. No
//! lock is held while downloading.

use std::collections::{BTreeMap, HashMap};
use std::fmt::{self, Write};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};

use crate::blocks::Blocks;
use crate::segtable::Page;

/// Counted for each entry on top of its data: key, maps and allocations.
pub const ENTRY_COST: u64 = 128;

/// What the bytes are: `offset` in the object `object` of the bucket, written
/// for the volume with the uuid `volume`. The name of the object has the uuid
/// too, and a volume that is made again under its old name gets a new one. So
/// `volume` only tells stores apart that share one cache, as in tests.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub volume: [u8; 16],
    pub object: Arc<str>,
    /// 0 for a whole object.
    pub offset: u64,
}

/// The content of an entry.
#[derive(Debug, Clone)]
pub enum Cached {
    /// The blocks of a segment.
    Bytes(Arc<Blocks>),
    /// A page of a segment table.
    Page(Arc<Page>),
}

impl From<Vec<u8>> for Cached {
    fn from(data: Vec<u8>) -> Self {
        Self::Bytes(Arc::new(Blocks::of(&data)))
    }
}

struct Entry {
    data: Cached,
    tick: u64,
}

struct Inner {
    budget: u64,
    /// Cost of all entries.
    bytes: u64,
    tick: u64,
    map: HashMap<CacheKey, Entry>,
    /// Tick of the last use -> key, so the oldest entry comes first.
    by_age: BTreeMap<u64, CacheKey>,
    /// Bytes of pages that went since the heaps were last tidied.
    untidy: u64,
    /// Downloads that are running.
    flights: HashMap<CacheKey, Arc<Flight>>,
}

fn cost(data: &Cached) -> u64 {
    let bytes = match data {
        Cached::Bytes(b) => b.memory(),
        Cached::Page(p) => p.memory(),
    };
    bytes as u64 + ENTRY_COST
}

impl Inner {
    fn get(&mut self, key: &CacheKey) -> Option<Cached> {
        let entry = self.map.get_mut(key)?;
        self.tick += 1;
        let key = self.by_age.remove(&entry.tick).expect("every entry is in");
        entry.tick = self.tick;
        self.by_age.insert(self.tick, key);
        Some(entry.data.clone())
    }

    fn insert(&mut self, key: CacheKey, data: Cached) -> Gone {
        let mut gone = Gone::default();
        if cost(&data) > self.budget {
            return gone;
        }
        self.tick += 1;
        let tick = self.tick;
        self.bytes += cost(&data);
        self.by_age.insert(tick, key.clone());
        if let Some(old) = self.map.insert(key, Entry { data, tick }) {
            self.by_age.remove(&old.tick);
            self.take_out(old, &mut gone);
        }
        self.evict(&mut gone);
        gone
    }

    fn evict(&mut self, gone: &mut Gone) {
        while self.bytes > self.budget {
            let (_, key) = self.by_age.pop_first().expect("bytes are of entries");
            let old = self.map.remove(&key).expect("every age has an entry");
            self.take_out(old, gone);
            gone.evicted += 1;
        }
        if self.untidy > UNTIDY {
            self.untidy = 0;
            gone.tidy = true;
        }
    }

    fn take_out(&mut self, old: Entry, gone: &mut Gone) {
        let bytes = cost(&old.data);
        self.bytes -= bytes;
        if matches!(old.data, Cached::Page(_)) {
            self.untidy += bytes;
        }
        gone.entries.push(old);
    }
}

/// What left the cache. Its memory goes back when this is dropped, which is to
/// be after the lock of the cache: all volumes wait for that one.
#[derive(Default)]
struct Gone {
    entries: Vec<Entry>,
    evicted: u64,
    tidy: bool,
}

/// Pages are small pieces of the heaps of glibc, which keep what is freed
/// ([`crate::blocks`]). After so many bytes of them, the free memory
/// of all heaps goes back to the kernel. The caller waits for that, and the
/// time grows with the heaps of all volumes: from some milliseconds to some
/// hundred with 4 GB (plan item 4.15).
const UNTIDY: u64 = 16 << 20;

impl Drop for Gone {
    fn drop(&mut self) {
        #[cfg(test)]
        tests::gone_hook(self);
        self.entries.clear();
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        if self.tidy {
            // SAFETY: it may be called at any time.
            unsafe { libc::malloc_trim(0) };
        }
    }
}

/// An error that several callers get. It shows itself as the original.
#[derive(Clone)]
pub(crate) struct SharedError(pub Arc<io::Error>);

impl fmt::Debug for SharedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl fmt::Display for SharedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for SharedError {
    /// What the original wraps, or the original if it wraps nothing: the
    /// `source()` of an [`io::Error`] skips the error inside it.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self.0.get_ref() {
            Some(inner) => Some(inner),
            None => Some(&*self.0),
        }
    }
}

type Loaded = Option<Cached>;
type Outcome = Result<Loaded, SharedError>;

impl SharedError {
    pub fn hand_out(&self) -> io::Error {
        io::Error::new(self.0.kind(), self.clone())
    }
}

fn hand_out(outcome: Outcome) -> io::Result<Loaded> {
    outcome.map_err(|e| e.hand_out())
}

/// A running download, and its result for those who wait for it.
#[derive(Default)]
struct Flight {
    done: Mutex<Option<Outcome>>,
    cv: Condvar,
}

impl Flight {
    fn wait(&self) -> Outcome {
        let mut done = lock(&self.done);
        loop {
            if let Some(outcome) = &*done {
                return outcome.clone();
            }
            done = self.cv.wait(done).unwrap_or_else(|e| e.into_inner());
        }
    }
}

/// Ends a flight when it is dropped, so also if the download panics.
struct Lead<'a> {
    cache: &'a SegmentCache,
    key: &'a CacheKey,
    flight: Arc<Flight>,
    outcome: Option<Outcome>,
}

impl Drop for Lead<'_> {
    fn drop(&mut self) {
        let outcome = self.outcome.take().unwrap_or_else(|| {
            let e = io::Error::other("the download of a segment panicked");
            Err(SharedError(Arc::new(e)))
        });
        let mut gone = Gone::default();
        {
            // One step: whoever finds no flight finds the entry.
            let mut inner = lock(&self.cache.inner);
            if let Ok(Some(data)) = &outcome {
                gone = inner.insert(self.key.clone(), data.clone());
            }
            inner.flights.remove(self.key);
        }
        *lock(&self.flight.done) = Some(outcome);
        self.flight.cv.notify_all();
        // Nobody has to wait for this.
        self.cache.count_evicted(gone);
    }
}

/// The lock, also after a panic of its holder: nothing in here can panic
/// between two changes that belong together.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Numbers of a [`SegmentCache`] (`docs/metrics.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentCacheStats {
    pub hits: u64,
    /// Downloads started.
    pub misses: u64,
    /// Misses that waited for the download of another reader.
    pub joined: u64,
    pub evictions: u64,
    pub bytes: u64,
    pub budget: u64,
}

pub struct SegmentCache {
    inner: Mutex<Inner>,
    hits: AtomicU64,
    misses: AtomicU64,
    joined: AtomicU64,
    evictions: AtomicU64,
}

impl SegmentCache {
    /// With a budget of 0 nothing is kept.
    pub fn new(budget_bytes: u64) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                budget: budget_bytes,
                bytes: 0,
                tick: 0,
                map: HashMap::new(),
                by_age: BTreeMap::new(),
                untidy: 0,
                flights: HashMap::new(),
            }),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            joined: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        })
    }

    /// Call this without the lock.
    fn count_evicted(&self, gone: Gone) {
        self.evictions.fetch_add(gone.evicted, Relaxed);
    }

    /// Change the budget. What is over it goes at once.
    pub fn set_budget(&self, bytes: u64) {
        let mut gone = Gone::default();
        {
            let mut inner = lock(&self.inner);
            inner.budget = bytes;
            inner.evict(&mut gone);
        }
        self.count_evicted(gone);
    }

    /// Put in what the caller has just stored under `key`. More than the
    /// budget is not kept.
    pub fn insert(&self, key: CacheKey, data: Cached) {
        let gone = lock(&self.inner).insert(key, data);
        self.count_evicted(gone);
    }

    /// The content of `key` if it is here.
    pub fn get(&self, key: &CacheKey) -> Loaded {
        let found = lock(&self.inner).get(key);
        self.hits.fetch_add(found.is_some() as u64, Relaxed);
        found
    }

    /// The content of `key`, from `load` if it is not here. Of callers that
    /// miss the same key at the same time one runs `load`, and all get its
    /// result. Neither an error nor `None` is remembered.
    pub fn get_or_load(
        &self,
        key: &CacheKey,
        load: impl FnOnce() -> io::Result<Loaded>,
    ) -> io::Result<Loaded> {
        let mut inner = lock(&self.inner);
        if let Some(data) = inner.get(key) {
            drop(inner);
            self.hits.fetch_add(1, Relaxed);
            return Ok(Some(data));
        }
        if let Some(flight) = inner.flights.get(key).cloned() {
            drop(inner);
            self.joined.fetch_add(1, Relaxed);
            return hand_out(flight.wait());
        }
        let flight = Arc::new(Flight::default());
        inner.flights.insert(key.clone(), Arc::clone(&flight));
        drop(inner);
        self.misses.fetch_add(1, Relaxed);
        let mut lead = Lead {
            cache: self,
            key,
            flight,
            outcome: None,
        };
        let outcome = load().map_err(|e| SharedError(Arc::new(e)));
        lead.outcome = Some(outcome.clone());
        drop(lead);
        hand_out(outcome)
    }

    pub fn stats(&self) -> SegmentCacheStats {
        let (bytes, budget) = {
            let inner = lock(&self.inner);
            (inner.bytes, inner.budget)
        };
        SegmentCacheStats {
            hits: self.hits.load(Relaxed),
            misses: self.misses.load(Relaxed),
            joined: self.joined.load(Relaxed),
            evictions: self.evictions.load(Relaxed),
            bytes,
            budget,
        }
    }

    /// Append the numbers in the Prometheus text format.
    pub fn render(&self, out: &mut String) {
        let s = self.stats();
        for (name, kind, help, n) in [
            ("hits_total", "counter", "Reads answered from it", s.hits),
            ("misses_total", "counter", "Downloads started", s.misses),
            (
                "joined_total",
                "counter",
                "Misses that waited for the download of another read",
                s.joined,
            ),
            (
                "evictions_total",
                "counter",
                "Entries removed to stay in the budget",
                s.evictions,
            ),
            ("bytes", "gauge", "Memory in use", s.bytes),
            ("budget_bytes", "gauge", "Memory it may use", s.budget),
        ] {
            let name = format!("churnfs_segment_cache_{name}");
            // Writing to a String does not fail.
            let _ = writeln!(
                out,
                "# HELP {name} Segment cache: {help}\n# TYPE {name} {kind}\n{name} {n}"
            );
        }
        let [used, free] = crate::blocks::memory();
        let name = "churnfs_segment_memory_bytes";
        let _ = writeln!(
            out,
            "# HELP {name} Memory of cached and of unsaved segments, and what is kept for more\n\
             # TYPE {name} gauge\n{name}{{state=\"used\"}} {used}\n{name}{{state=\"free\"}} {free}"
        );
    }
}

static PROCESS: OnceLock<Arc<SegmentCache>> = OnceLock::new();

/// Let all volumes this process opens from now on share one cache. For the
/// server; tools and tests have a cache for each volume.
pub fn set_process_cache(budget_bytes: u64) -> Arc<SegmentCache> {
    let cache = PROCESS.get_or_init(|| SegmentCache::new(budget_bytes));
    cache.set_budget(budget_bytes);
    Arc::clone(cache)
}

/// The cache of [`set_process_cache`], if it was called.
pub fn process_cache() -> Option<Arc<SegmentCache>> {
    PROCESS.get().cloned()
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::sync::mpsc;
    use std::time::Duration;

    use churnfs_core::BLOCK_SIZE;

    use super::*;

    thread_local! {
        /// Entries that left the cache on this thread without its lock.
        static UNLOCKED: RefCell<Option<(Arc<SegmentCache>, usize)>> = const { RefCell::new(None) };
    }

    /// Runs before the memory of `gone` goes back.
    pub(super) fn gone_hook(gone: &Gone) {
        if gone.entries.is_empty() {
            return; // it may go at any time
        }
        UNLOCKED.with_borrow_mut(|u| {
            if let Some((cache, n)) = u {
                let inner = cache.inner.try_lock().expect("the cache is locked");
                assert!(inner.flights.is_empty(), "somebody waits");
                *n += gone.entries.len();
            }
        });
    }

    #[test]
    fn memory_goes_back_without_the_lock() {
        let c = SegmentCache::new(2 * cost(&data(1)));
        UNLOCKED.set(Some((Arc::clone(&c), 0)));
        let gone = || UNLOCKED.with_borrow(|u| u.as_ref().unwrap().1);
        c.insert(key(1, "a"), data(1));
        c.insert(key(1, "b"), data(1));
        c.insert(key(1, "b"), data(1));
        assert_eq!(gone(), 1, "replaced");
        c.insert(key(1, "c"), data(1));
        assert_eq!(gone(), 2, "no room");
        c.get_or_load(&key(1, "d"), || Ok(Some(data(1)))).unwrap();
        assert_eq!(gone(), 3, "no room for a download");
        c.set_budget(0);
        assert_eq!(gone(), 5, "a smaller budget");
        UNLOCKED.set(None);
    }

    fn key(volume: u8, object: &str) -> CacheKey {
        CacheKey {
            volume: [volume; 16],
            object: object.into(),
            offset: 0,
        }
    }

    /// So many blocks that begin with `tag`.
    fn tagged(tag: u8, blocks: usize) -> Cached {
        vec![tag; blocks * BLOCK_SIZE].into()
    }

    fn data(blocks: usize) -> Cached {
        tagged(7, blocks)
    }

    fn bytes(found: Loaded) -> Vec<u8> {
        match found {
            Some(Cached::Bytes(b)) => b.iter().map(|b| b[0]).collect(),
            other => panic!("{other:?}"),
        }
    }

    fn held(c: &SegmentCache, k: &CacheKey) -> bool {
        lock(&c.inner).map.contains_key(k)
    }

    /// The sum of the entries is what the counter says, and both maps agree.
    fn check(c: &SegmentCache) {
        let inner = lock(&c.inner);
        let sum: u64 = inner.map.values().map(|e| cost(&e.data)).sum();
        assert_eq!(inner.bytes, sum);
        assert!(inner.bytes <= inner.budget);
        assert_eq!(inner.by_age.len(), inner.map.len());
        for (tick, k) in &inner.by_age {
            assert_eq!(inner.map[k].tick, *tick);
        }
    }

    /// Waits until `n` callers wait for the download of another one.
    fn wait_joined(c: &SegmentCache, n: u64) {
        let start = std::time::Instant::now();
        while c.stats().joined < n {
            assert!(start.elapsed() < Duration::from_secs(20), "nobody joined");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn the_least_recently_used_goes_first() {
        let c = SegmentCache::new(3 * cost(&data(2)));
        let k: Vec<_> = (0..5).map(|i| key(i % 2, &format!("o{i}"))).collect();
        for k in &k[..3] {
            c.insert(k.clone(), data(2));
            check(&c);
        }
        c.get_or_load(&k[0], || panic!("it is there")).unwrap();
        c.insert(k[3].clone(), data(2));
        assert!(held(&c, &k[0]) && !held(&c, &k[1]) && held(&c, &k[2]));
        c.insert(k[4].clone(), data(2));
        assert!(held(&c, &k[0]) && !held(&c, &k[2]) && held(&c, &k[3]));
        check(&c);
        // The same key again takes its room only once.
        c.insert(k[4].clone(), data(1));
        check(&c);
        assert_eq!(c.stats().evictions, 2);
        // Volume and offset are part of the key.
        let other = CacheKey {
            offset: 4096,
            ..k[4].clone()
        };
        assert!(!held(&c, &other) && !held(&c, &key(1, "o4")));
    }

    #[test]
    fn the_budget_holds_at_its_edges() {
        let c = SegmentCache::new(cost(&data(9)));
        c.insert(key(1, "large"), data(10));
        assert_eq!(c.stats().bytes, 0, "larger than the budget");
        c.insert(key(1, "fits"), data(9));
        assert_eq!(c.stats().bytes, cost(&data(9)));
        c.insert(key(1, "empty"), data(0));
        assert_eq!(c.stats().bytes, ENTRY_COST);
        c.insert(key(1, "a"), data(3));
        check(&c);
        c.set_budget(cost(&data(3)));
        check(&c);
        assert!(held(&c, &key(1, "a")) && !held(&c, &key(1, "empty")));
        c.set_budget(0);
        check(&c);
        assert_eq!(c.stats().bytes, 0);
        let got = c
            .get_or_load(&key(1, "a"), || Ok(Some(tagged(1, 1))))
            .unwrap();
        assert_eq!(bytes(got), [1], "returned, though not kept");
        c.insert(key(1, "empty"), data(0));
        assert_eq!(c.stats().bytes, 0);
        check(&c);
    }

    #[test]
    fn eviction_removes_only_what_it_must() {
        const N: u64 = 100_000;
        let c = SegmentCache::new(N * cost(&data(0)));
        for i in 0..N {
            c.insert(key(1, &i.to_string()), data(0));
        }
        assert_eq!(c.stats().evictions, 0);
        for i in N..2 * N {
            c.insert(key(1, &i.to_string()), data(0));
            assert_eq!(c.stats().evictions, i - N + 1);
        }
        check(&c);
    }

    #[test]
    fn a_failure_reaches_all_and_is_forgotten() {
        #[derive(Debug)]
        struct Marker;
        impl fmt::Display for Marker {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("store is away")
            }
        }
        impl std::error::Error for Marker {}

        let c = SegmentCache::new(100_000);
        let k = key(1, "a");
        std::thread::scope(|s| {
            let readers: Vec<_> = (0..16)
                .map(|_| {
                    s.spawn(|| {
                        c.get_or_load(&k, || {
                            wait_joined(&c, 15);
                            Err(io::Error::new(io::ErrorKind::TimedOut, Marker))
                        })
                    })
                })
                .collect();
            for r in readers {
                let e = r.join().unwrap().unwrap_err();
                assert_eq!(e.kind(), io::ErrorKind::TimedOut);
                assert_eq!(e.to_string(), "store is away");
                let mut next = e.get_ref().map(|e| e as &dyn std::error::Error);
                while next.is_some_and(|e| !e.is::<Marker>()) {
                    next = next.unwrap().source();
                }
                assert!(next.is_some(), "the original is in the chain");
            }
        });
        assert_eq!((c.stats().misses, c.stats().joined), (1, 15));
        let got = c.get_or_load(&k, || Ok(Some(tagged(5, 1)))).unwrap();
        assert_eq!(bytes(got), [5]);
        // An error of the system wraps nothing, so it is found itself.
        let e = c
            .get_or_load(&key(1, "b"), || Err(io::Error::from_raw_os_error(2)))
            .unwrap_err();
        let source = std::error::Error::source(e.get_ref().unwrap()).unwrap();
        let original = source.downcast_ref::<io::Error>().unwrap();
        assert_eq!(original.raw_os_error(), Some(2));
    }

    #[test]
    fn a_download_that_panics_leaves_nobody_waiting() {
        let c = SegmentCache::new(100_000);
        let k = key(1, "a");
        let (tx, rx) = mpsc::channel();
        for _ in 0..4 {
            let (c, k, tx) = (Arc::clone(&c), k.clone(), tx.clone());
            std::thread::spawn(move || {
                let read = std::panic::AssertUnwindSafe(|| {
                    c.get_or_load(&k, || {
                        wait_joined(&c, 3);
                        panic!("on purpose")
                    })
                });
                tx.send(std::panic::catch_unwind(read).map_err(|_| ()))
                    .unwrap();
            });
        }
        let limit = Duration::from_secs(20);
        let got: Vec<_> = (0..4).map(|_| rx.recv_timeout(limit).unwrap()).collect();
        assert_eq!(got.iter().filter(|r| r.is_err()).count(), 1, "the loader");
        assert_eq!(got.iter().flatten().filter(|r| r.is_err()).count(), 3);
        assert!(c
            .get_or_load(&k, || Ok(Some(tagged(1, 1))))
            .unwrap()
            .is_some());
    }

    #[test]
    fn a_download_holds_up_no_other_key() {
        let c = SegmentCache::new(100_000);
        c.insert(key(1, "here"), data(1));
        let (started, wait_started) = mpsc::channel();
        let (end, wait_end) = mpsc::channel::<()>();
        std::thread::scope(|s| {
            let c = &c;
            s.spawn(move || {
                c.get_or_load(&key(1, "slow"), || {
                    started.send(()).unwrap();
                    wait_end.recv_timeout(Duration::from_secs(20)).unwrap();
                    Ok(None)
                })
            });
            wait_started.recv().unwrap();
            c.get_or_load(&key(1, "here"), || panic!("it is there"))
                .unwrap();
            c.get_or_load(&key(1, "other"), || Ok(Some(tagged(2, 1))))
                .unwrap();
            c.insert(key(1, "new"), data(1));
            end.send(()).unwrap();
        });
        check(&c);
    }

    #[test]
    fn metrics_name_every_number() {
        let c = SegmentCache::new(100_000);
        let k = key(1, "a");
        for _ in 0..3 {
            c.get_or_load(&k, || Ok(Some(data(1)))).unwrap();
        }
        c.set_budget(100);
        let mut text = String::new();
        c.render(&mut text);
        for line in [
            "churnfs_segment_cache_hits_total 2",
            "churnfs_segment_cache_misses_total 1",
            "churnfs_segment_cache_joined_total 0",
            "churnfs_segment_cache_evictions_total 1",
            "churnfs_segment_cache_bytes 0",
            "churnfs_segment_cache_budget_bytes 100",
        ] {
            assert!(text.lines().any(|l| l == line), "{line} in {text}");
        }
        for state in ["used", "free"] {
            let name = format!("churnfs_segment_memory_bytes{{state=\"{state}\"}} ");
            assert!(
                text.lines().any(|l| l.starts_with(&name)),
                "{name}in {text}"
            );
        }
    }
}
