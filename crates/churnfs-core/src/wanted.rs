//! Reads of an object volume that wait for the store without the lock of the
//! filesystem. `docs/architecture.md`, "Reads and the lock", says why what
//! they find is right.
//!
//! Under the lock a request runs inside [`Wanted::without_store`]. There a
//! read takes what is in memory and never asks the store: it notes the blocks
//! that are missing and fails. The caller lets go of the lock, calls
//! [`Wanted::fetch`], and runs the request again from the start.

use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

use crate::block::BlockDevice;
use crate::health::{is_patient, patiently, PatientDevice};
use crate::{Block, BLOCK_SIZE};

/// Reads at the same time for one request.
pub(crate) const FETCHES: usize = 8;

/// What a request needs from the store, and what was fetched for it.
#[derive(Default)]
pub struct Wanted {
    /// Noted by the last try.
    missing: Vec<Range<u64>>,
    /// Nobody else can take them out, so each try gets further.
    have: HashMap<u64, Box<Block>>,
    /// The device that the two above belong to. Another one, for example of
    /// a newer generation in a replica, has other blocks.
    dev: Option<Arc<PatientDevice>>,
}

thread_local! {
    static ASKING: RefCell<Option<Wanted>> = const { RefCell::new(None) };
}

/// The error of a read that was noted.
#[derive(Debug)]
struct Noted;

impl std::fmt::Display for Noted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the block must be fetched first")
    }
}

impl std::error::Error for Noted {}

/// Does `e` only say that [`Wanted::fetch`] has to run first?
pub fn is_wanted(e: &io::Error) -> bool {
    e.get_ref().is_some_and(|e| e.is::<Noted>())
}

impl Wanted {
    /// Run `f`, in which reads of this thread never ask the store. What it
    /// returns counts only if [`Self::is_empty`] holds afterwards, so it must
    /// not change anything.
    pub fn without_store<T>(&mut self, f: impl FnOnce() -> T) -> T {
        /// Also after a panic.
        struct Leave<'a>(&'a mut Wanted, Option<Wanted>);
        impl Drop for Leave<'_> {
            fn drop(&mut self) {
                if let Some(w) = ASKING.replace(self.1.take()) {
                    *self.0 = w;
                }
            }
        }
        self.missing.clear();
        let before = ASKING.replace(Some(std::mem::take(self)));
        let _leave = Leave(self, before);
        f()
    }

    /// Did the last try find everything it asked for?
    pub fn is_empty(&self) -> bool {
        self.missing.is_empty()
    }

    /// Get the blocks that the last try missed. Call this without any lock of
    /// the filesystem. In an outage it waits for a caller inside
    /// [`patiently`], as every read does.
    pub fn fetch(&mut self) -> io::Result<()> {
        let runs = merged(std::mem::take(&mut self.missing));
        let Some(dev) = &self.dev else {
            return Ok(());
        };
        let (next, failed) = (AtomicUsize::new(0), AtomicBool::new(false));
        let work = || {
            let mut got = Vec::new();
            while !failed.load(Relaxed) {
                let Some(run) = runs.get(next.fetch_add(1, Relaxed)) else {
                    break;
                };
                let mut data = vec![0; (run.end - run.start) as usize * BLOCK_SIZE];
                if let Err(e) = dev.read_blocks(run.start, &mut data) {
                    failed.store(true, Relaxed);
                    return (got, Err(e));
                }
                got.push((run.start, data));
            }
            (got, Ok(()))
        };
        let patient = is_patient();
        let done = std::thread::scope(|s| {
            let help = || match patient {
                true => patiently(work),
                false => work(),
            };
            // Without more threads this one does it all.
            let helpers: Vec<_> = (1..runs.len().min(FETCHES))
                .map_while(|_| std::thread::Builder::new().spawn_scoped(s, help).ok())
                .collect();
            let mut done = vec![work()];
            done.extend(
                helpers
                    .into_iter()
                    .map(|h| h.join().expect("a read panicked")),
            );
            done
        });
        let mut result = Ok(());
        for (got, r) in done {
            for (start, data) in got {
                for (n, block) in (start..).zip(data.chunks_exact(BLOCK_SIZE)) {
                    let block: &Block = block.try_into().expect("a whole block");
                    self.have.insert(n, Box::new(*block));
                }
            }
            result = result.and(r);
        }
        result
    }

    /// Read from memory, and note what is not there.
    fn read(&mut self, dev: &PatientDevice, start: u64, buf: &mut [u8]) -> io::Result<()> {
        let same = |d: &Arc<PatientDevice>| std::ptr::eq(&**d, dev);
        if !self.dev.as_ref().is_none_or(same) {
            *self = Self::default();
        }
        let noted = self.missing.len();
        let r = self.read_all(dev, start, buf);
        if self.missing.len() == noted {
            return r;
        }
        self.dev.get_or_insert_with(|| dev.shared());
        r.and(Err(io::Error::other(Noted)))
    }

    fn read_all(&mut self, dev: &PatientDevice, start: u64, buf: &mut [u8]) -> io::Result<()> {
        assert!(buf.len() % BLOCK_SIZE == 0);
        let (mut n, mut rest) = (start, buf);
        while !rest.is_empty() {
            let left = (rest.len() / BLOCK_SIZE) as u64;
            let here = |n| self.have.contains_key(&n);
            let blocks = match self.have.get(&n) {
                Some(_) => 1,
                None if self.have.is_empty() => left,
                None => (1..left).find(|i| here(n + i)).unwrap_or(left),
            };
            let (part, later) = rest.split_at_mut(blocks as usize * BLOCK_SIZE);
            match self.have.get(&n) {
                Some(block) => part.copy_from_slice(&block[..]),
                None => dev.read_cached(n, part, &mut self.missing)?,
            }
            (n, rest) = (n + blocks, later);
        }
        Ok(())
    }
}

/// The answer to a read of `dev` inside [`Wanted::without_store`], else None.
pub(crate) fn read(dev: &PatientDevice, start: u64, buf: &mut [u8]) -> Option<io::Result<()>> {
    ASKING.with_borrow_mut(|w| Some(w.as_mut()?.read(dev, start, buf)))
}

/// Each block once. Runs that only touch stay apart: they are mostly in
/// different segments, and so come side by side.
fn merged(mut runs: Vec<Range<u64>>) -> Vec<Range<u64>> {
    runs.sort_unstable_by_key(|r| (r.start, r.end));
    let mut out: Vec<Range<u64>> = Vec::with_capacity(runs.len());
    for r in runs {
        match out.last_mut() {
            Some(last) if r.start < last.end => last.end = last.end.max(r.end),
            _ => out.push(r),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Mutex;
    use std::time::Duration;

    use super::*;
    use crate::btree::{BTree, NodeStore};
    use crate::health::{is_outage, unavailable, StoreHealth};
    use crate::store::{BlockArena, Shared, StoreError};

    /// Blocks of which some are in memory and the others in a store.
    #[derive(Default)]
    struct Tiers {
        blocks: Mutex<HashMap<u64, Block>>,
        memory: Mutex<HashSet<u64>>,
        down: AtomicBool,
        /// Reads that asked the store, and how many did so at the same time.
        asked: AtomicUsize,
        now: AtomicUsize,
        most: AtomicUsize,
    }

    impl Tiers {
        fn put(&self, n: u64, tag: u8, in_memory: bool) {
            self.blocks.lock().unwrap().insert(n, [tag; BLOCK_SIZE]);
            let mut memory = self.memory.lock().unwrap();
            match in_memory {
                true => memory.insert(n),
                false => memory.remove(&n),
            };
        }

        fn asked(&self) -> usize {
            self.asked.load(Relaxed)
        }
    }

    impl BlockDevice for Tiers {
        fn block_count(&self) -> u64 {
            1 << 20
        }
        fn read_block(&self, n: u64, buf: &mut Block) -> io::Result<()> {
            if !self.memory.lock().unwrap().contains(&n) {
                self.asked.fetch_add(1, Relaxed);
                if self.down.load(Relaxed) {
                    return Err(unavailable(io::ErrorKind::Other, "down"));
                }
                let now = self.now.fetch_add(1, Relaxed) + 1;
                self.most.fetch_max(now, Relaxed);
                std::thread::sleep(Duration::from_millis(5));
                self.now.fetch_sub(1, Relaxed);
            }
            *buf = self.blocks.lock().unwrap()[&n];
            Ok(())
        }
        fn read_cached(
            &self,
            start: u64,
            buf: &mut [u8],
            missing: &mut Vec<Range<u64>>,
        ) -> io::Result<()> {
            for (n, part) in (start..).zip(buf.chunks_exact_mut(BLOCK_SIZE)) {
                match self.memory.lock().unwrap().contains(&n) {
                    true => part.copy_from_slice(&self.blocks.lock().unwrap()[&n]),
                    false => missing.push(n..n + 1),
                }
            }
            Ok(())
        }
        fn write_block(&self, n: u64, buf: &Block) -> io::Result<()> {
            self.blocks.lock().unwrap().insert(n, *buf);
            self.memory.lock().unwrap().insert(n);
            Ok(())
        }
        fn sync(&self) -> io::Result<()> {
            Ok(())
        }
    }

    fn device() -> (Arc<Tiers>, Arc<PatientDevice>) {
        let tiers = Arc::new(Tiers::default());
        (tiers.clone(), PatientDevice::new(tiers, None))
    }

    fn tags(dev: &PatientDevice, start: u64, n: usize) -> io::Result<Vec<u8>> {
        let mut buf = vec![0xEE; n * BLOCK_SIZE];
        dev.read_blocks(start, &mut buf)?;
        Ok(buf.chunks(BLOCK_SIZE).map(|b| b[0]).collect())
    }

    #[test]
    fn a_try_never_asks_the_store() {
        let (tiers, dev) = device();
        for n in 0..6 {
            tiers.put(n, n as u8, n % 3 == 0);
        }
        let mut w = Wanted::default();
        let e = w.without_store(|| tags(&dev, 0, 6)).unwrap_err();
        assert!(is_wanted(&e) && !is_outage(&e), "{e}");
        assert!(!w.is_empty());
        assert_eq!(tiers.asked(), 0);
        w.fetch().unwrap();
        assert_eq!(tiers.asked(), 4);
        // Nothing has to stay in the cache for it.
        let found = w.without_store(|| tags(&dev, 0, 6)).unwrap();
        assert_eq!(found, [0, 1, 2, 3, 4, 5]);
        assert!(w.is_empty());
        assert_eq!(tiers.asked(), 4);
        // Outside all is as before.
        assert_eq!(tags(&dev, 1, 1).unwrap(), [1]);
        assert_eq!(tiers.asked(), 5);
    }

    /// Only what is missing is fetched. The block next to it is in the write
    /// buffer and is overwritten before the second try.
    #[test]
    fn what_can_still_change_is_read_again() {
        let (tiers, dev) = device();
        tiers.put(7, 1, false);
        tiers.put(8, 1, true);
        let mut w = Wanted::default();
        w.without_store(|| tags(&dev, 7, 2)).unwrap_err();
        w.fetch().unwrap();
        tiers.put(8, 2, true);
        assert_eq!(w.without_store(|| tags(&dev, 7, 2)).unwrap(), [1, 2]);
        assert_eq!(w.without_store(|| tags(&dev, 8, 1)).unwrap(), [2]);
    }

    /// A replica that got a newer generation has another device.
    #[test]
    fn another_device_has_other_blocks() {
        let ((old, old_dev), (new, new_dev)) = (device(), device());
        old.put(1, 1, false);
        new.put(1, 2, false);
        let mut w = Wanted::default();
        w.without_store(|| tags(&old_dev, 1, 1)).unwrap_err();
        w.fetch().unwrap();
        w.without_store(|| tags(&new_dev, 1, 1)).unwrap_err();
        w.fetch().unwrap();
        assert_eq!(w.without_store(|| tags(&new_dev, 1, 1)).unwrap(), [2]);
        assert_eq!((old.asked(), new.asked()), (1, 1));
    }

    #[test]
    fn a_panic_ends_the_mode() {
        let (tiers, dev) = device();
        tiers.put(1, 1, false);
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            Wanted::default().without_store(|| {
                tags(&dev, 1, 1).unwrap_err();
                panic!("inside")
            })
        }));
        assert!(caught.is_err());
        assert_eq!(tags(&dev, 1, 1).unwrap(), [1]);
    }

    #[test]
    fn a_few_reads_at_a_time_and_each_block_once() {
        let (tiers, dev) = device();
        for n in 0..40 {
            tiers.put(n, n as u8, false);
        }
        let mut w = Wanted::default();
        w.without_store(|| {
            for n in (0..40).chain(0..40) {
                tags(&dev, n, 1).unwrap_err();
            }
        });
        w.fetch().unwrap();
        assert_eq!(tiers.asked(), 40);
        let most = tiers.most.load(Relaxed);
        assert!((2..=FETCHES).contains(&most), "{most}");
        let all = w.without_store(|| tags(&dev, 0, 40)).unwrap();
        assert_eq!(all, (0..40).collect::<Vec<u8>>());

        assert_eq!(merged(vec![4..6, 1..3, 1..2, 2..4, 5..9]), [1..4, 4..9]);
    }

    /// The rule of `patiently` holds for the threads that fetch.
    #[test]
    fn an_outage_while_it_fetches() {
        let (tiers, dev) = device();
        for n in 0..20 {
            tiers.put(n, n as u8, false);
        }
        tiers.down.store(true, Relaxed);
        let health = Arc::new(StoreHealth::default());
        dev.set_health(health.clone());
        let mut w = Wanted::default();
        let mut look = || w.without_store(|| (0..20).for_each(|n| drop(tags(&dev, n, 1))));
        look();
        assert!(is_outage(&w.fetch().unwrap_err()));
        assert!(tiers.asked() <= FETCHES, "no more after an error");
        let mut look = || w.without_store(|| (0..20).for_each(|n| drop(tags(&dev, n, 1))));
        look();
        std::thread::scope(|s| {
            let waiter = s.spawn(|| patiently(|| w.fetch()));
            while health.waits() < FETCHES {
                std::thread::yield_now();
            }
            tiers.down.store(false, Relaxed);
            waiter.join().unwrap().unwrap();
        });
        assert_eq!(health.waits(), 0);
        assert_eq!(w.without_store(|| tags(&dev, 0, 20)).unwrap().len(), 20);
    }

    type Tree = BTree<u64, u64, BlockArena<u64, u64>, 3>;

    /// A walk over a tree that is not in memory takes one fetch for each
    /// level and not for each node. One with a limit does not fetch far more
    /// than it returns.
    #[test]
    fn a_walk_names_all_that_is_missing() {
        let (tiers, dev) = device();
        let shared = Arc::new(Mutex::new(Shared {
            dev,
            space: crate::space::SpaceMap::Bump(crate::space::BumpSpace::new(512, 1 << 20)),
            pending_free: [Vec::new(), Vec::new()],
            last_gen: HashMap::new(),
            fault_point: None,
        }));
        let (arena, root) = BlockArena::new_tree(shared, 3).unwrap();
        let mut tree = Tree::open(arena.clone(), root, 0);
        for k in 0..1000 {
            tree.insert(k, k * 2).unwrap();
        }
        arena.flush().unwrap();
        let levels = tree.height().unwrap();
        assert!(levels >= 4);
        let walk = |f: &dyn Fn() -> Result<Vec<(u64, u64)>, StoreError>| {
            arena.set_cache_cap(1);
            arena.set_cache_cap(10_000);
            tiers.memory.lock().unwrap().clear();
            let before = tiers.asked();
            let (mut w, mut fetches) = (Wanted::default(), 0);
            loop {
                let found = w.without_store(f);
                if w.is_empty() {
                    return (found.unwrap(), fetches, tiers.asked() - before);
                }
                w.fetch().unwrap();
                fetches += 1;
            }
        };
        let all: Vec<_> = (0..1000).map(|k| (k, k * 2)).collect();
        let (found, fetches, _) = walk(&|| tree.to_sorted_vec());
        assert!(found == all && fetches <= levels, "{fetches}");
        let (found, fetches, _) = walk(&|| tree.range(&100, &899));
        assert!(found == all[100..900] && fetches <= levels, "{fetches}");
        let (found, _, asked) = walk(&|| tree.range_limit(&100, &899, 10));
        assert_eq!(found, all[100..110]);
        assert!(asked <= levels as usize * FETCHES, "{asked} nodes");
    }
}
