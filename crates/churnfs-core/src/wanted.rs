//! Requests to an object volume that wait for the store without the lock of
//! the filesystem. `docs/architecture.md`, "Reads and the lock", says why what
//! they find is right.
//!
//! Under the lock a request runs inside [`Wanted::without_store`]. There a
//! read takes what is in memory and never asks the store: it notes the blocks
//! that are missing and fails. The caller lets go of the lock, calls
//! [`Wanted::fetch`], and runs the request again from the start.
//!
//! A change calls [`settle`] directly before its first step. If anything is
//! missing, that fails too, and nothing was changed. If not, the run goes on
//! to its end: a read then takes what was fetched, or waits for the store.
//!
//! If the store does not have the object of a block, the fetch does not fail:
//! the block may have been freed since it was noted, and its object deleted.
//! It is an error only if the next run asks for the same block again.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

use crate::block::BlockDevice;
use crate::health::{is_patient, missing, missing_object, patiently};
use crate::health::{MissingObject, PatientDevice};
use crate::{Block, BLOCK_SIZE};

/// Reads at the same time for one request.
pub(crate) const FETCHES: usize = 8;

/// Blocks that one try notes, at most. What else is missing is left to the
/// next one.
const MAX_ROUND: usize = 1024;

/// Blocks that are fetched for one request, at most (128 MiB).
const MAX_BLOCKS: usize = 32 * MAX_ROUND;

/// What a request needs from the store, and what was fetched for it.
#[derive(Default)]
pub struct Wanted {
    /// Noted by the last try, and the blocks in it, each once.
    missing: Vec<Range<u64>>,
    noted: HashSet<u64>,
    /// The change has begun, or no more is fetched ahead: nothing is noted,
    /// and a read waits for the store.
    settled: bool,
    /// Reads that did wait.
    late: usize,
    /// Nobody else can take them out, so each try gets further.
    have: HashMap<u64, Box<Block>>,
    /// Blocks whose object was not there when they were fetched.
    gone: HashMap<u64, MissingObject>,
    /// The device that all these belong to. Another one, for example of a
    /// newer generation in a replica, has other blocks.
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

/// Call this directly before the first step of a change. An error says that
/// blocks are missing. After `Ok` no read of this run fails for that reason.
pub(crate) fn settle() -> io::Result<()> {
    ASKING.with_borrow_mut(|w| match w {
        Some(w) if !w.is_empty() => Err(io::Error::other(Noted)),
        Some(w) => {
            w.settled = true;
            Ok(())
        }
        None => Ok(()),
    })
}

/// Would a read of this thread note what is missing?
pub(crate) fn is_noting() -> bool {
    ASKING.with_borrow(|w| w.as_ref().is_some_and(|w| !w.settled))
}

impl Wanted {
    /// Run `f`, in which reads of this thread never ask the store, up to
    /// [`settle`]. What it returns counts only if [`Self::is_empty`] holds
    /// afterwards, so it must not change anything before that.
    pub fn without_store<T>(&mut self, f: impl FnOnce() -> T) -> T {
        self.run(false, f)
    }

    /// Run `f`, in which reads of this thread take what was fetched, and wait
    /// for the store if it is not enough.
    pub fn at_hand<T>(&mut self, f: impl FnOnce() -> T) -> T {
        self.run(true, f)
    }

    fn run<T>(&mut self, settled: bool, f: impl FnOnce() -> T) -> T {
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
        self.noted.clear();
        self.settled = settled;
        let before = ASKING.replace(Some(std::mem::take(self)));
        let _leave = Leave(self, before);
        f()
    }

    /// Did the last try find everything it asked for?
    pub fn is_empty(&self) -> bool {
        self.missing.is_empty()
    }

    /// Blocks asked for so far.
    fn asked_for(&self) -> usize {
        self.have.len() + self.gone.len() + self.noted.len()
    }

    /// Will more be fetched than one try can note?
    pub fn is_large(&self) -> bool {
        self.asked_for() > MAX_ROUND
    }

    /// Would [`Self::fetch`] get more than one request may have?
    pub fn is_full(&self) -> bool {
        self.asked_for() > MAX_BLOCKS
    }

    /// Reads that asked the store although the change had begun.
    pub fn late(&self) -> usize {
        self.late
    }

    /// Get the blocks that the last try missed. Call this without any lock of
    /// the filesystem. In an outage it waits for a caller inside
    /// [`patiently`], as every read does. A missing object is no error here:
    /// the next try says whether it still needs the block.
    pub fn fetch(&mut self) -> io::Result<()> {
        let runs = merged(std::mem::take(&mut self.missing));
        self.noted.clear();
        let Some(dev) = &self.dev else {
            return Ok(());
        };
        let (next, failed) = (AtomicUsize::new(0), AtomicBool::new(false));
        let work = || {
            let (mut got, mut gone) = (Vec::new(), Vec::new());
            while !failed.load(Relaxed) {
                let Some(run) = runs.get(next.fetch_add(1, Relaxed)) else {
                    break;
                };
                let mut data = vec![0; (run.end - run.start) as usize * BLOCK_SIZE];
                match dev.fetch(run.start, &mut data) {
                    Ok(()) => got.push((run.start, data)),
                    Err(e) => match missing_object(&e) {
                        Some(m) => gone.push((run.clone(), m.clone())),
                        None => {
                            failed.store(true, Relaxed);
                            return (got, gone, Err(e));
                        }
                    },
                }
            }
            (got, gone, Ok(()))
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
        for (got, gone, r) in done {
            for (start, data) in got {
                for (n, block) in (start..).zip(data.chunks_exact(BLOCK_SIZE)) {
                    let block: &Block = block.try_into().expect("a whole block");
                    self.have.insert(n, Box::new(*block));
                }
            }
            for (run, m) in gone {
                self.gone.extend(run.map(|n| (n, m.clone())));
            }
            result = result.and(r);
        }
        result
    }

    /// Read from memory, and note what is not there. None: the caller has to
    /// ask the store.
    fn read(&mut self, dev: &PatientDevice, start: u64, buf: &mut [u8]) -> Option<io::Result<()>> {
        let same = |d: &Arc<PatientDevice>| std::ptr::eq(&**d, dev);
        if !self.dev.as_ref().is_none_or(same) {
            *self = Self {
                settled: self.settled,
                late: self.late,
                ..Self::default()
            };
        }
        let before = self.missing.len();
        let r = self.read_all(dev, start, buf);
        if self.missing.len() == before {
            return Some(r.and_then(|gone| gone.map_or(Ok(()), |m| Err(missing(m)))));
        }
        if self.settled {
            self.missing.clear();
            self.late += 1;
            return None;
        }
        // Snapshots share most of their nodes, so many are missed again.
        let new = |n: &u64| !self.noted.contains(n);
        let new: Vec<u64> = (self.missing[before..].iter().cloned().flatten())
            .filter(new)
            .collect();
        if new.is_empty() || (before > 0 && self.noted.len() + new.len() > MAX_ROUND) {
            self.missing.truncate(before);
        } else {
            self.noted.extend(new);
        }
        self.dev.get_or_insert_with(|| dev.shared());
        // Also if an object is missing: a walk over a tree goes on only after
        // this error, and so names all that is left to fetch.
        Some(r.and(Err(io::Error::other(Noted))))
    }

    /// Returns the first block whose object was not there, if any. Once the
    /// change has begun, the store is asked for such blocks again: a change
    /// must not fail half done because of an answer from before.
    fn read_all(
        &mut self,
        dev: &PatientDevice,
        start: u64,
        buf: &mut [u8],
    ) -> io::Result<Option<MissingObject>> {
        assert!(buf.len() % BLOCK_SIZE == 0);
        if self.settled {
            self.gone.clear();
        }
        let mut lost = None;
        let (mut n, mut rest) = (start, buf);
        while !rest.is_empty() {
            let left = (rest.len() / BLOCK_SIZE) as u64;
            let here = |n| self.have.contains_key(&n) || self.gone.contains_key(&n);
            let blocks = match here(n) {
                true => 1,
                false if self.have.is_empty() && self.gone.is_empty() => left,
                false => (1..left).find(|i| here(n + i)).unwrap_or(left),
            };
            let (part, later) = rest.split_at_mut(blocks as usize * BLOCK_SIZE);
            match (self.have.get(&n), self.gone.get(&n)) {
                (Some(block), _) => part.copy_from_slice(&block[..]),
                (None, Some(m)) => {
                    lost.get_or_insert_with(|| MissingObject {
                        block: Some(n),
                        ..m.clone()
                    });
                }
                (None, None) => dev.read_cached(n, part, &mut self.missing)?,
            }
            (n, rest) = (n + blocks, later);
        }
        Ok(lost)
    }
}

/// The answer to a read of `dev` if the store must not be asked, or need not
/// be because of a [`Wanted`], else None.
pub(crate) fn read(dev: &PatientDevice, start: u64, buf: &mut [u8]) -> Option<io::Result<()>> {
    ASKING.with_borrow_mut(|w| w.as_mut()?.read(dev, start, buf))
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
    use std::sync::Mutex;
    use std::time::Duration;

    use super::*;
    use crate::btree::{BTree, NodeId, NodeStore, Step};
    use crate::health::{is_outage, unavailable, StoreHealth};
    use crate::store::{BlockArena, Shared, StoreError};

    /// Blocks of which some are in memory and the others in a store.
    #[derive(Default)]
    struct Tiers {
        blocks: Mutex<HashMap<u64, Block>>,
        memory: Mutex<HashSet<u64>>,
        down: AtomicBool,
        /// Blocks whose object is missing.
        lost: Mutex<HashSet<u64>>,
        /// A read takes no time.
        quick: AtomicBool,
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
                if !self.quick.load(Relaxed) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                self.now.fetch_sub(1, Relaxed);
                if self.lost.lock().unwrap().contains(&n) {
                    return Err(missing(MissingObject {
                        volume: "v".into(),
                        object: format!("object of {n}").into(),
                        block: Some(n),
                    }));
                }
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

    fn lose(tiers: &Tiers, blocks: &[u64]) {
        *tiers.lost.lock().unwrap() = blocks.iter().copied().collect();
    }

    fn lost_block(e: &io::Error) -> Option<u64> {
        assert!(!is_wanted(e) && !is_outage(e), "{e}");
        missing_object(e).expect("the object is missing").block
    }

    /// The block was freed after it was noted, and its object deleted.
    #[test]
    fn a_missing_object_that_nobody_needs_any_more_is_no_error() {
        let (tiers, dev) = device();
        (0..3).for_each(|n| tiers.put(n, n as u8, false));
        lose(&tiers, &[1]);
        let mut w = Wanted::default();
        w.without_store(|| (0..3).for_each(|n| drop(tags(&dev, n, 1))));
        w.fetch().unwrap();
        let found = w.without_store(|| (tags(&dev, 0, 1), tags(&dev, 2, 1)));
        assert!(w.is_empty());
        assert_eq!((found.0.unwrap(), found.1.unwrap()), (vec![0], vec![2]));
        assert_eq!(dev.health().missing_reads(), 0, "nobody needed it");
    }

    #[test]
    fn a_missing_object_that_is_needed_is_an_error() {
        let (tiers, dev) = device();
        (0..8).for_each(|n| tiers.put(n, n as u8, false));
        lose(&tiers, &[2, 5]);
        let mut w = Wanted::default();
        w.without_store(|| tags(&dev, 0, 7)).unwrap_err();
        w.fetch().unwrap();
        // The others of that round are there.
        let r = w.without_store(|| tags(&dev, 0, 7));
        assert!(w.is_empty());
        assert_eq!(lost_block(&r.unwrap_err()), Some(2));
        let r = w.without_store(|| (tags(&dev, 0, 2), tags(&dev, 3, 2), tags(&dev, 6, 1)));
        assert!(r.0.is_ok() && r.1.is_ok() && r.2.is_ok());
        let asked = tiers.asked();
        assert_eq!(asked, 7, "each block once");

        // A walk over a tree goes on only after the other error, so what else
        // is missing comes first.
        let r = w.without_store(|| tags(&dev, 5, 3));
        assert!(is_wanted(&r.unwrap_err()));
        w.fetch().unwrap();
        assert_eq!(tiers.asked(), asked + 1);
        let r = w.without_store(|| tags(&dev, 5, 3));
        assert!(w.is_empty());
        assert_eq!(lost_block(&r.unwrap_err()), Some(5));
        assert_eq!(dev.health().missing_reads(), 2);

        // Without a `Wanted` too.
        let e = tags(&dev, 2, 1).unwrap_err();
        assert_eq!(lost_block(&e), Some(2));
        assert_eq!(dev.health().missing_reads(), 3);
    }

    /// A change that has begun must not fail because of an old answer.
    #[test]
    fn after_the_first_step_the_store_is_asked_again() {
        let (tiers, dev) = device();
        (0..3).for_each(|n| tiers.put(n, n as u8, false));
        lose(&tiers, &[1]);
        let mut w = Wanted::default();
        w.without_store(|| tags(&dev, 0, 3)).unwrap_err();
        w.fetch().unwrap();
        let asked = tiers.asked();
        let e = w.without_store(|| {
            settle().unwrap();
            tags(&dev, 0, 3).unwrap_err()
        });
        assert_eq!(lost_block(&e), Some(1));
        assert!(tiers.asked() > asked);
        // The same when a request gave up on rounds.
        w.without_store(|| tags(&dev, 1, 1)).unwrap_err();
        w.fetch().unwrap();
        lose(&tiers, &[]);
        assert_eq!(w.at_hand(|| tags(&dev, 0, 3)).unwrap(), [0, 1, 2]);
    }

    #[test]
    fn another_device_may_have_the_object() {
        let ((old, old_dev), (new, new_dev)) = (device(), device());
        old.put(1, 1, false);
        new.put(1, 2, false);
        lose(&old, &[1]);
        let mut w = Wanted::default();
        w.without_store(|| tags(&old_dev, 1, 1)).unwrap_err();
        w.fetch().unwrap();
        let e = w.without_store(|| tags(&new_dev, 1, 1)).unwrap_err();
        assert!(is_wanted(&e), "{e}");
        w.fetch().unwrap();
        assert_eq!(w.without_store(|| tags(&new_dev, 1, 1)).unwrap(), [2]);
    }

    /// An outage is still waited for; only then is it known what is missing.
    #[test]
    fn a_missing_object_in_an_outage() {
        let (tiers, dev) = device();
        (0..2).for_each(|n| tiers.put(n, n as u8, false));
        lose(&tiers, &[0]);
        tiers.down.store(true, Relaxed);
        let health = Arc::new(StoreHealth::default());
        dev.set_health(health.clone());
        let mut w = Wanted::default();
        w.without_store(|| tags(&dev, 0, 2)).unwrap_err();
        std::thread::scope(|s| {
            let waiter = s.spawn(|| patiently(|| w.fetch()));
            while health.waits() < 2 {
                std::thread::yield_now();
            }
            tiers.down.store(false, Relaxed);
            waiter.join().unwrap().unwrap();
        });
        let e = w.without_store(|| tags(&dev, 0, 2)).unwrap_err();
        assert_eq!(lost_block(&e), Some(0));
    }

    /// A change goes on only if nothing is missing, and then no read fails.
    #[test]
    fn a_change_settles_or_stops() {
        let (tiers, dev) = device();
        tiers.put(1, 1, false);
        tiers.put(2, 2, false);
        settle().unwrap();
        let mut w = Wanted::default();
        w.without_store(|| {
            assert!(is_noting());
            tags(&dev, 1, 1).unwrap_err();
            // Also if nobody looked at the error.
            assert!(is_wanted(&settle().unwrap_err()));
            tags(&dev, 2, 1).unwrap_err();
        });
        assert!(!w.is_empty());
        assert_eq!(tiers.asked(), 0);
        w.fetch().unwrap();
        tiers.put(3, 3, false);
        w.without_store(|| {
            assert_eq!(tags(&dev, 1, 2).unwrap(), [1, 2]);
            settle().unwrap();
            assert!(!is_noting());
            assert_eq!(tags(&dev, 1, 2).unwrap(), [1, 2]);
            assert_eq!(tiers.asked(), 2);
            assert_eq!(tags(&dev, 1, 3).unwrap(), [1, 2, 3]);
            settle().unwrap();
        });
        // It waited, which is only slow.
        assert!(w.is_empty());
        assert_eq!(w.late(), 1);
        let asked = tiers.asked();
        assert_eq!(w.at_hand(|| tags(&dev, 2, 1)).unwrap(), [2]);
        assert_eq!(tiers.asked(), asked);
        assert_eq!(w.at_hand(|| tags(&dev, 3, 1)).unwrap(), [3]);
        assert_eq!((w.late(), tiers.asked()), (2, asked + 1));
    }

    #[test]
    fn one_try_notes_a_limited_number_of_blocks() {
        let (tiers, dev) = device();
        tiers.quick.store(true, Relaxed);
        let n = MAX_ROUND + 10;
        (0..n as u64).for_each(|n| tiers.put(n, n as u8, false));
        let mut w = Wanted::default();
        let look = |w: &mut Wanted| {
            w.without_store(|| (0..n as u64).filter(|n| tags(&dev, *n, 1).is_err()).count())
        };
        assert_eq!(look(&mut w), n);
        assert!(!w.is_large());
        w.fetch().unwrap();
        assert_eq!(tiers.asked(), MAX_ROUND);
        assert_eq!(look(&mut w), 10);
        assert!(w.is_large() && !w.is_full());
        w.fetch().unwrap();
        assert_eq!(look(&mut w), 0);
        // One read may be larger than that, or it would never succeed.
        let mut w = Wanted::default();
        w.without_store(|| tags(&dev, 0, n)).unwrap_err();
        w.fetch().unwrap();
        assert_eq!(w.without_store(|| tags(&dev, 0, n)).unwrap().len(), n);
        // What was fetched and what is missing count together.
        let rest = MAX_BLOCKS - n;
        w.without_store(|| tags(&dev, n as u64, rest)).unwrap_err();
        assert!(!w.is_full());
        w.without_store(|| tags(&dev, n as u64, rest + 1))
            .unwrap_err();
        assert!(w.is_full());
    }

    fn arena_on(dev: Arc<PatientDevice>, t: usize) -> (Arc<BlockArena<u64, u64>>, NodeId) {
        let space = crate::space::BumpSpace::new(512, 1 << 20);
        let shared = Shared::new(dev, crate::space::SpaceMap::Bump(space));
        let shared = Arc::new(Mutex::new(shared));
        BlockArena::new_tree(shared, t).unwrap()
    }

    /// Random changes of a tree that is not in memory: what they read was
    /// read by `foresee`, which changes nothing itself.
    fn changes_read_what_was_foreseen<const T: usize>(seed: u64) {
        let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut rnd = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 8) % n
        };
        let (tiers, dev) = device();
        tiers.quick.store(true, Relaxed);
        let (arena, root) = arena_on(dev, T);
        let mut tree = BTree::<u64, u64, _, T>::open(arena.clone(), root, 0).counted(1);
        for _ in 0..400 {
            tree.insert(rnd(500), 0).unwrap();
        }
        let mut snaps = Vec::new();
        for round in 0..150 {
            match rnd(6) {
                0 if snaps.len() < 3 => snaps.push(tree.snapshot()),
                1 if !snaps.is_empty() => drop(snaps.remove(0)),
                _ => {}
            }
            // What was not flushed stays in memory.
            if rnd(3) > 0 {
                arena.flush().unwrap();
                tiers.memory.lock().unwrap().clear();
            }
            arena.set_cache_cap(1);
            let steps: Vec<Step<u64, u64>> = (0..1 + rnd(4))
                .map(|_| {
                    let k = rnd(500);
                    match rnd(11) {
                        0 | 1 => Step::Put(k),
                        2 => Step::PutRange(k, k + rnd(10)),
                        3 => Step::Insert(k, round),
                        4 => Step::RemoveRange(k, k + rnd(60)),
                        5..=7 => Step::Join(k, k + rnd(6), round),
                        _ => Step::Remove(k),
                    }
                })
                .collect();
            let before = (tree.root_id(), tree.len(), arena.changes(), tree.nodes());
            let mut w = Wanted::default();
            for fetches in 0.. {
                assert!(fetches < 40, "seed {seed}, round {round}: no end");
                w.without_store(|| {
                    arena.keep_nodes(true);
                    tree.foresee(&steps).unwrap();
                });
                if w.is_empty() {
                    break;
                }
                arena.keep_nodes(false);
                w.fetch().unwrap();
            }
            let now = (tree.root_id(), tree.len(), arena.changes(), tree.nodes());
            assert_eq!(before, now, "foresee changed something");
            let asked = tiers.asked();
            w.at_hand(|| {
                // As the engine does it.
                let put = |tree: &mut BTree<_, _, _, T>, k| match tree.get(&k).unwrap() {
                    Some(_) => tree.replace(&k, round).unwrap(),
                    None => tree.insert(k, round).unwrap(),
                };
                for step in &steps {
                    match step {
                        Step::Put(k) | Step::Insert(k, _) => _ = put(&mut tree, *k),
                        Step::PutRange(lo, hi) => {
                            for k in *lo..=*hi {
                                put(&mut tree, k);
                            }
                        }
                        Step::Remove(k) => _ = tree.remove(k).unwrap(),
                        Step::RemoveRange(lo, hi) => {
                            tree.remove_range(lo, hi, |_| ()).unwrap();
                        }
                        Step::Join(lo, hi, v) => {
                            // By one entry or more.
                            let n = 1 + (lo * 7 + v) % 3;
                            let new = (*lo..=*hi).take(n as usize).map(|k| (k, *v)).collect();
                            tree.replace_range(lo, hi, new, |_| ()).unwrap();
                        }
                    }
                }
            });
            // Keys that are put before a removal may split a node, so only
            // then may a read be missed.
            let removes = |s: &Step<_, _>| {
                matches!(s, Step::Remove(_) | Step::RemoveRange(..) | Step::Join(..))
            };
            let last = steps.iter().rposition(removes).unwrap_or(0);
            let exact = !steps[..last]
                .iter()
                .any(|s| matches!(s, Step::Put(_) | Step::PutRange(..) | Step::Join(..)));
            if exact {
                assert_eq!(w.late(), 0, "seed {seed}, round {round}");
                assert_eq!(tiers.asked(), asked);
            }
            arena.keep_nodes(false);
        }
        tree.verify().unwrap();
    }

    #[test]
    fn a_change_reads_only_what_was_foreseen() {
        for seed in 0..20 {
            changes_read_what_was_foreseen::<2>(seed);
            changes_read_what_was_foreseen::<3>(seed);
            changes_read_what_was_foreseen::<7>(seed);
        }
    }

    /// To split the entry before a key, with that key and the next one, reads
    /// no node that a range of the key alone does not, wherever the entry is.
    #[test]
    fn a_split_reads_only_what_its_key_needs() {
        let (tiers, dev) = device();
        tiers.quick.store(true, Relaxed);
        let (arena, root) = arena_on(dev, 3);
        let mut tree = Tree::open(arena.clone(), root, 0);
        for n in 0..150 {
            tree.insert(n * 4, 0).unwrap();
        }
        assert!(tree.height().unwrap() >= 3);
        for k in 0..600 {
            arena.flush().unwrap();
            arena.set_cache_cap(1);
            tiers.memory.lock().unwrap().clear();
            let mut w = Wanted::default();
            loop {
                w.without_store(|| {
                    arena.keep_nodes(true);
                    tree.foresee(&[Step::PutRange(k, k)]).unwrap();
                });
                if w.is_empty() {
                    break;
                }
                arena.keep_nodes(false);
                w.fetch().unwrap();
            }
            let new: Vec<u64> = (k..=k + 1).filter(|k| k % 4 != 0).collect();
            w.at_hand(|| {
                let (at, _) = tree.floor(&k).unwrap().unwrap();
                assert_eq!(at, k / 4 * 4);
                tree.replace(&at, k).unwrap();
                for k in &new {
                    assert_eq!(tree.insert(*k, 0).unwrap(), None);
                }
            });
            assert_eq!(w.late(), 0, "{k}");
            arena.keep_nodes(false);
            for k in &new {
                tree.remove(k).unwrap();
            }
        }
    }

    type Tree = BTree<u64, u64, BlockArena<u64, u64>, 3>;

    /// A walk over a tree that is not in memory takes one fetch for each
    /// level and not for each node. One with a limit does not fetch far more
    /// than it returns.
    #[test]
    fn a_walk_names_all_that_is_missing() {
        let (tiers, dev) = device();
        let (arena, root) = arena_on(dev, 3);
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
