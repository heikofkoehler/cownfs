//! Reading the segments that a branch has from other volumes (the lineage in
//! its [`Manifest`]).
//!
//! An [`Origin`] is a volume as the source of segments. Its table is that of its
//! newest manifest, since its compaction may move what a branch reads. All
//! branches of a volume that a process has open share one, so they read the
//! manifest and the pages of its table once. A branch never writes or deletes
//! anything below the keys of another volume, and nothing here does either. (The
//! first use of a branch writes one object there, see [`crate::branch`].)

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock, Weak};

use churnfs_core::health::{missing, MissingObject};
use churnfs_core::volume::SnapHead;

use crate::bucket::object_name;
use crate::keys::{VolumeId, VolumeKeys};
use crate::manifest::{Ancestor, Manifest, ManifestLog};
use crate::segcache::{CacheKey, SharedError};
use crate::segment::{RecentPages, SegmentDevice, TableView};
use crate::segtable::{Location, PageRef};
use crate::Bucket;

/// A volume whose segments are read: that of a device itself, or one that it is
/// a branch of.
pub(crate) struct Origin {
    bucket: Arc<dyn Bucket>,
    pub keys: VolumeKeys,
    /// Its uuid, for the cache.
    pub volume: [u8; 16],
    /// By name alone, and volumes use the same names. So each has its own.
    pub recent: RecentPages,
    /// What was read of it for its branches.
    view: RwLock<Option<Arc<Parent>>>,
    /// One reads the manifest, and the others wait here. How that failed the
    /// last time, if it did.
    loading: Mutex<Option<SharedError>>,
    /// How often that was tried.
    tries: AtomicU64,
    /// The number of the last read that began. It goes up under `loading`, directly
    /// before the first request.
    begun: AtomicU64,
    /// It is in the registry.
    shared: bool,
}

/// The newest manifest of a volume, as it was last read for its branches.
pub(crate) struct Parent {
    view: Arc<TableView>,
    /// Without the lists that only its owner needs.
    pub manifest: Manifest,
    /// To read its tree of snapshots, once somebody does. It belongs to this
    /// manifest: what an older one names may be gone from a newer table.
    dev: OnceLock<Arc<SegmentDevice>>,
}

/// What a branch must find in the manifest of a volume it reads from.
pub(crate) struct Need<'a> {
    /// The table knows all segments below this.
    pub end: u64,
    /// The volumes that come before it.
    pub before: &'a [(Ancestor, Arc<Origin>)],
    pub segment_blocks: u64,
}

impl Parent {
    fn new(m: Manifest) -> Arc<Self> {
        let view = Arc::new(TableView::of(&m));
        let manifest = Manifest {
            deferred_free: Default::default(),
            old_epochs: Vec::new(),
            quota_usage: Vec::new(),
            loss: None,
            // Snapshots that are being deleted have no forks, so nobody here asks
            // which those are. With `work` an open would read that.
            snaps: SnapHead {
                work: false,
                ..m.snaps
            },
            ..m
        };
        Arc::new(Self {
            view,
            manifest,
            dev: OnceLock::new(),
        })
    }

    /// A device that reads this generation and writes nothing.
    pub fn device(&self, of: &Origin) -> io::Result<Arc<SegmentDevice>> {
        if let Some(dev) = self.dev.get() {
            return Ok(Arc::clone(dev));
        }
        let (bucket, keys) = (Arc::clone(&of.bucket), of.keys.clone());
        let dev = Arc::new(SegmentDevice::read_only(bucket, keys, &self.manifest)?);
        Ok(Arc::clone(self.dev.get_or_init(|| dev)))
    }

    fn fits(&self, need: &Need) -> bool {
        self.view.end >= need.end
            && self.view.table.seg_blocks() as u64 == need.segment_blocks
            && (self.manifest.ancestors().iter()).eq(need.before.iter().map(|(a, _)| a))
    }
}

type Registry = HashMap<(usize, String), Weak<Origin>>;

/// Those that devices of this process read from, by the address of the bucket,
/// which each of them keeps alive, and the directory of the volume.
static ORIGINS: Mutex<Option<Registry>> = Mutex::new(None);

/// The lock, also after a panic of its holder: nothing here can panic between
/// two changes that belong together.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn registry_key(bucket: &Arc<dyn Bucket>, keys: &VolumeKeys) -> (usize, String) {
    let address = Arc::as_ptr(bucket).cast::<()>() as usize;
    (address, keys.base().to_string())
}

/// The volume of `keys` for a branch of it. Sends no request.
pub(crate) fn origin(bucket: &Arc<dyn Bucket>, keys: VolumeKeys) -> Arc<Origin> {
    let mut origins = lock(&ORIGINS);
    let origins = origins.get_or_insert_default();
    // None may be dropped here: that takes the lock.
    let key = registry_key(bucket, &keys);
    if let Some(found) = origins.get(&key).and_then(Weak::upgrade) {
        return found;
    }
    let volume = keys.id().0;
    let new = Arc::new(Origin::new(Arc::clone(bucket), keys, volume, true));
    origins.insert(key, Arc::downgrade(&new));
    new
}

/// How many volumes are in the registry, for tests.
#[doc(hidden)]
pub fn debug_origins(root: &str) -> usize {
    let origins = lock(&ORIGINS);
    let below = format!("{root}/");
    (origins.iter().flatten())
        .filter(|((_, dir), _)| dir.starts_with(&below))
        .count()
}

impl Drop for Origin {
    fn drop(&mut self) {
        if !self.shared {
            return;
        }
        let key = registry_key(&self.bucket, &self.keys);
        if let Some(origins) = &mut *lock(&ORIGINS) {
            // Somebody may have made another one since.
            if origins.get(&key).is_some_and(|o| o.strong_count() == 0) {
                origins.remove(&key);
            }
        }
    }
}

impl Origin {
    /// `shared`: it is in the registry.
    fn new(bucket: Arc<dyn Bucket>, keys: VolumeKeys, volume: [u8; 16], shared: bool) -> Self {
        Self {
            bucket,
            keys,
            volume,
            recent: RecentPages::default(),
            view: RwLock::new(None),
            loading: Mutex::new(None),
            tries: AtomicU64::new(0),
            begun: AtomicU64::new(0),
            shared,
        }
    }

    /// The volume of a device itself. The device has the table.
    pub fn own(bucket: Arc<dyn Bucket>, keys: VolumeKeys, volume: [u8; 16]) -> Self {
        Self::new(bucket, keys, volume, false)
    }

    /// The key of what is at `offset` of an object: 0 but for packs.
    pub fn cache_key(&self, object: &str, offset: u64) -> CacheKey {
        CacheKey {
            volume: self.volume,
            object: object.into(),
            offset,
        }
    }

    /// The object at `at`, which holds segment `segno`, and its cache key.
    pub fn segment_key(&self, segno: u64, at: &Location) -> (String, CacheKey) {
        let object = self.keys.location(segno, at);
        let offset = match at {
            Location::Pack { offset, .. } => *offset,
            _ => 0,
        };
        let key = self.cache_key(&object, offset);
        (object, key)
    }

    pub fn page_key(&self, r: &PageRef) -> (String, CacheKey) {
        let object = self.keys.page(&r.name);
        let key = self.cache_key(&object, 0);
        (object, key)
    }

    /// The table as it was last read, if that is enough. Sends no request.
    pub fn known(&self, need: &Need) -> Option<Arc<TableView>> {
        let kept = self.remembered().filter(|k| k.fits(need))?;
        Some(Arc::clone(&kept.view))
    }

    /// The manifest as it was last read, if it was. Sends no request.
    pub fn remembered(&self) -> Option<Arc<Parent>> {
        let kept = self.view.read().unwrap_or_else(|e| e.into_inner());
        kept.clone()
    }

    /// The number of the last read of the manifest that has begun, for
    /// [`Self::newest_after`].
    pub fn begun(&self) -> u64 {
        self.begun.load(SeqCst)
    }

    /// The newest manifest, by a read that began after the one with number
    /// `ticket`: what was in the bucket when [`Self::begun`] gave that number is
    /// seen. All who wait here share the next read, also if it fails. A missing
    /// object is the manifest itself: the volume does not exist.
    pub fn newest_after(&self, ticket: u64) -> io::Result<Arc<Parent>> {
        let mut failed = lock(&self.loading);
        // No read is under way now, so this is the last one.
        if self.begun() > ticket {
            if let Some(e) = &*failed {
                return Err(e.hand_out());
            }
            if let Some(kept) = self.remembered() {
                return Ok(kept);
            }
        }
        self.read(&mut failed)
    }

    /// Read the newest manifest, and keep it or the error.
    fn read(&self, failed: &mut Option<SharedError>) -> io::Result<Arc<Parent>> {
        self.begun.fetch_add(1, SeqCst);
        let loaded = self.load().map_err(|e| SharedError(Arc::new(e)));
        self.tries.fetch_add(1, SeqCst);
        *failed = loaded.as_ref().err().cloned();
        let kept = loaded.map_err(|e| e.hand_out())?;
        *self.view.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(&kept));
        Ok(kept)
    }

    /// The table. Reads the newest manifest if what was read before does not
    /// have all segments below `need.end`. Of those who want that at the same
    /// time one does it, and if it fails, it failed for all of them.
    pub fn view_for(&self, need: &Need) -> io::Result<Arc<TableView>> {
        if let Some(view) = self.known(need) {
            return Ok(view);
        }
        let tries = self.tries.load(SeqCst);
        wait_hook();
        let mut failed = lock(&self.loading);
        if let Some(view) = self.known(need) {
            return Ok(view);
        }
        if let (Some(e), true) = (&*failed, self.tries.load(SeqCst) != tries) {
            return Err(e.hand_out());
        }
        let kept = self.read(&mut failed)?;
        let view = Arc::clone(&kept.view);
        if !kept.fits(need) {
            let what = format!(
                "generation {} of volume {} is not what a branch of it expects below segment {}",
                view.generation,
                VolumeId(self.volume),
                need.end
            );
            return Err(io::Error::new(io::ErrorKind::InvalidData, what));
        }
        Ok(view)
    }

    fn load(&self) -> io::Result<Arc<Parent>> {
        let log = ManifestLog::in_bucket(Arc::clone(&self.bucket), &self.keys);
        let gone = || {
            let dir = format!("{}/", self.keys.manifest_dir());
            missing(MissingObject {
                volume: VolumeId(self.volume).to_string().into(),
                object: object_name(self.bucket.as_ref(), &dir).into(),
                block: None,
            })
        };
        if let Some(kept) = self.remembered() {
            let known = kept.manifest.generation;
            match log.generations(known)?.last() {
                Some(newest) if *newest == known => return Ok(kept),
                Some(newest) => {
                    if let Some(m) = log.get(*newest)? {
                        return Ok(Parent::new(m));
                    }
                }
                None => {}
            }
        }
        Ok(Parent::new(log.head(0)?.ok_or_else(gone)?))
    }
}

/// Called before a read waits for the one that reads the manifest.
#[cfg(not(test))]
fn wait_hook() {}
#[cfg(test)]
use tests::wait_hook;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::test_id;
    use crate::manifest::Manifest;
    use crate::{BucketOp, Fault, FaultBucket, MemObjectStore};
    use churnfs_core::health::is_outage;
    use std::cell::RefCell;
    use std::sync::{Barrier, Condvar};

    /// Counts who comes, and lets the store answer once all are there.
    #[derive(Default)]
    struct Waiting(Mutex<usize>, Condvar);

    thread_local! {
        static WAITING: RefCell<Option<Arc<Waiting>>> = const { RefCell::new(None) };
    }

    pub(super) fn wait_hook() {
        WAITING.with_borrow(|w| {
            if let Some(w) = w {
                *w.0.lock().unwrap() += 1;
                w.1.notify_all();
            }
        });
    }

    const READERS: usize = 8;

    /// Answers a listing once all readers wait for it.
    struct Slow(FaultBucket, Arc<Waiting>);

    impl Bucket for Slow {
        fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
            let mut n = self.1 .0.lock().unwrap();
            while *n < READERS {
                n = self.1 .1.wait(n).unwrap();
            }
            drop(n);
            self.0.list_after(dir, after)
        }
        crate::pass_on!(0: get get_range delete head list_meta get_if_changed put_create_etag
            put_etag put_if_match);
    }

    /// If all who wait tried again one after the other, each would wait as long
    /// as a store that does not answer lets it.
    #[test]
    fn an_outage_at_the_parent_fails_once() {
        let keys = VolumeKeys::new("outage", test_id("p")).unwrap();
        let waiting = Arc::new(Waiting::default());
        let store = FaultBucket::new(Arc::new(MemObjectStore::new()));
        let slow = Arc::new(Slow(store, waiting.clone()));
        let bucket: Arc<dyn Bucket> = slow.clone();
        let m = Manifest::genesis(test_id("p"), "n", 100);
        let log = ManifestLog::in_bucket(bucket.clone(), &keys);
        log.create(&m).unwrap();
        let origin = origin(&bucket, keys);
        let need = Need {
            end: 0,
            before: &[],
            segment_blocks: m.segment_blocks as u64,
        };
        slow.0.fail_nth(BucketOp::List, "", 1, Fault::Before);
        let begin = Barrier::new(READERS);
        let errors: Vec<io::Error> = std::thread::scope(|s| {
            let readers = [(); READERS].map(|()| {
                s.spawn(|| {
                    WAITING.set(Some(waiting.clone()));
                    begin.wait();
                    origin.view_for(&need).expect_err("an outage")
                })
            });
            readers.into_iter().map(|r| r.join().unwrap()).collect()
        });
        assert!(errors.iter().all(is_outage), "{errors:?}");
        assert_eq!(slow.0.calls(BucketOp::List), 1);
        // The next one is not stuck with that.
        assert!(origin.known(&need).is_none());
        assert_eq!(origin.view_for(&need).unwrap().generation, 1);
        assert!(origin.known(&need).is_some());
        let calls = |op| slow.0.calls(op);
        assert_eq!((calls(BucketOp::List), calls(BucketOp::Get)), (2, 1));
    }

    /// What belongs to another history is not read.
    #[test]
    fn a_manifest_that_a_branch_does_not_expect() {
        let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("expect", test_id("p")).unwrap();
        let m = Manifest::genesis(test_id("p"), "n", 100);
        let log = ManifestLog::in_bucket(bucket.clone(), &keys);
        log.create(&m).unwrap();
        let p = origin(&bucket, keys.clone());
        let grandparent = Ancestor {
            volume: [7; 16],
            end: 1,
        };
        let other = origin(&bucket, keys.of_volume(VolumeId([7; 16])));
        let before = [(grandparent, other)];
        let need = |end, before, segment_blocks| Need {
            end,
            before,
            segment_blocks,
        };
        p.view_for(&need(0, &[], 512)).unwrap();
        for wrong in [need(1, &[], 512), need(0, &before, 512), need(0, &[], 256)] {
            assert!(p.known(&wrong).is_none());
            let e = p.view_for(&wrong).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
            assert!(e.to_string().contains("generation 1 of volume"), "{e}");
        }
        assert!(p.known(&need(0, &[], 512)).is_some());
    }

    #[test]
    fn a_volume_is_in_the_registry_as_long_as_it_is_used() {
        let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let another: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let keys = |v| VolumeKeys::new("registry", test_id(v)).unwrap();
        let of = |bucket, v| origin(bucket, keys(v));
        let (a, b) = (of(&bucket, "a"), of(&bucket, "b"));
        assert!(Arc::ptr_eq(&a, &of(&bucket, "a")) && !Arc::ptr_eq(&a, &b));
        let c = of(&another, "a");
        assert!(!Arc::ptr_eq(&a, &c));
        assert_eq!(debug_origins("registry"), 3);
        drop((a, c));
        assert_eq!(debug_origins("registry"), 1);
        drop(Origin::own(bucket, keys("b"), [0; 16]));
        assert_eq!(debug_origins("registry"), 1);
        drop(b);
        assert_eq!(debug_origins("registry"), 0);
    }
}
