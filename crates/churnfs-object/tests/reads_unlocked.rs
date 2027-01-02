//! Reads that fetch without the lock of the filesystem while others change,
//! delete, snapshot, compact and collect ("Reads and the lock" in
//! docs/architecture.md). The loop of the server is in `look`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_core::health::StoreHealth;
use churnfs_core::wanted::Wanted;
use churnfs_object::keys::test_id;
use churnfs_object::{create_volume, open_volume, BucketOp, FaultBucket, GcPolicy, MemObjectStore};

const BLOCK: usize = 4096;
const SIZE: u64 = 1 << 20;

/// What a file holds: the version of each block, 0 for a hole.
type File = Vec<u64>;

struct World {
    fs: Fs,
    files: BTreeMap<u64, File>,
    snaps: Vec<(u64, BTreeMap<u64, File>)>,
}

fn content(ino: u64, block: usize, version: u64) -> Vec<u8> {
    if version == 0 {
        return vec![0; BLOCK];
    }
    let tag = [ino, block as u64, version, !version];
    let tag: Vec<u8> = tag.iter().flat_map(|n| n.to_le_bytes()).collect();
    tag.iter().copied().cycle().take(BLOCK).collect()
}

fn expected(ino: u64, file: &File, blocks: std::ops::Range<usize>) -> Vec<u8> {
    let blocks = blocks.start.min(file.len())..blocks.end.min(file.len());
    blocks.flat_map(|b| content(ino, b, file[b])).collect()
}

/// As the server does it. `between` runs without the lock, before (false)
/// and after (true) each fetch. Returns the number of fetches too.
fn look<W, T>(world: &RwLock<W>, f: impl Fn(&W) -> T, mut between: impl FnMut(bool)) -> (T, usize) {
    let mut wanted = Wanted::default();
    for fetches in 0..64 {
        let w = world.read().unwrap();
        let found = wanted.without_store(|| f(&w));
        drop(w);
        if wanted.is_empty() {
            return (found, fetches);
        }
        between(false);
        wanted.fetch().unwrap();
        between(true);
    }
    panic!("no end after 64 fetches");
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

fn change(w: &mut World, rng: &mut Rng, version: u64) {
    let inos: Vec<u64> = w.files.keys().copied().collect();
    let ino = inos[rng.below(inos.len())];
    match rng.below(20) {
        0..=13 => {
            let file = w.files.get_mut(&ino).unwrap();
            let (at, n) = (rng.below(300), 1 + rng.below(40));
            if file.len() < at + n {
                file.resize(at + n, 0);
            }
            file[at..at + n].fill(version);
            let data = expected(ino, file, at..at + n);
            w.fs.write(ino, (at * BLOCK) as u64, &data).unwrap();
        }
        14 | 15 => {
            let file = w.files.get_mut(&ino).unwrap();
            file.truncate(rng.below(file.len() + 1));
            w.fs.truncate(ino, (file.len() * BLOCK) as u64).unwrap();
        }
        16 | 17 => {
            // One more or less, but always some.
            if inos.len() > 6 {
                w.fs.unlink(ROOT_INO, format!("f{ino}").as_bytes()).unwrap();
                w.files.remove(&ino);
            } else {
                add_file(w);
            }
        }
        _ => {
            if w.snaps.len() > 2 {
                let (id, _) = w.snaps.remove(0);
                w.fs.snapshot_delete(id).unwrap();
            } else {
                let name = format!("s{version}");
                let id = w.fs.snapshot_create(name.as_bytes()).unwrap();
                w.snaps.push((id, w.files.clone()));
            }
        }
    }
}

fn add_file(w: &mut World) {
    let ino = w.fs.create(ROOT_INO, b"new", 0o644, 0, 0).unwrap();
    let name = format!("f{ino}");
    w.fs.rename(ROOT_INO, b"new", ROOT_INO, name.as_bytes())
        .unwrap();
    w.files.insert(ino, File::new());
}

/// Each answer is that of one moment: the model is changed under the same
/// lock.
fn stress(cached_segments: usize) {
    let store = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store, "r", test_id("v"), "n1", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy {
        compact_live_percent: 90,
        ..GcPolicy::eager()
    });
    sink.device().set_cache_segments(cached_segments);
    let health = Arc::new(StoreHealth::default());
    fs.set_health(health.clone());
    fs.commit().unwrap();
    let (files, snaps) = (BTreeMap::new(), Vec::new());
    let mut w = World { fs, files, snaps };
    for _ in 0..6 {
        add_file(&mut w);
    }
    let world = RwLock::new(w);
    let (stop, version) = (AtomicBool::new(false), AtomicU64::new(1));
    let (retried, reads, compacted) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    // Also after a panic, or the others never end.
    struct Stop<'a>(&'a AtomicBool);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, SeqCst);
        }
    }
    std::thread::scope(|s| {
        for t in 0..2 {
            let (world, stop, version) = (&world, &stop, &version);
            s.spawn(move || {
                let _stop = Stop(stop);
                let mut rng = Rng(77 + t);
                while !stop.load(SeqCst) {
                    let mut w = world.write().unwrap();
                    change(&mut w, &mut rng, version.fetch_add(1, SeqCst));
                    if rng.below(4) == 0 {
                        w.fs.commit().unwrap();
                        w.fs.set_node_cache_cap(1);
                        w.fs.set_node_cache_cap(10_000);
                    }
                    drop(w);
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
        }
        s.spawn(|| {
            let _stop = Stop(&stop);
            while !stop.load(SeqCst) {
                let n = sink.compact().unwrap();
                compacted.fetch_add(n as u64, SeqCst);
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        for t in 0..6 {
            let (world, stop, retried, reads) = (&world, &stop, &retried, &reads);
            s.spawn(move || {
                let _stop = Stop(stop);
                let mut rng = Rng(1000 + t);
                while !stop.load(SeqCst) {
                    let (pick, at, n) = (rng.below(1000), rng.below(300), 1 + rng.below(64));
                    let pos = (at * BLOCK) as u64;
                    let read = |w: &World| -> Result<(), FsError> {
                        if let Some((id, files)) = w.snaps.get(pick % 7) {
                            let (ino, file) = files.iter().nth(pick % files.len()).unwrap();
                            let got = w.fs.snapshot_read(*id, *ino, pos, n * BLOCK)?;
                            assert!(got == expected(*ino, file, at..at + n), "snapshot {id}");
                            return Ok(());
                        }
                        let (ino, file) = w.files.iter().nth(pick % w.files.len()).unwrap();
                        let got = w.fs.read(*ino, pos, n * BLOCK)?;
                        assert!(got == expected(*ino, file, at..at + n), "file {ino}");
                        let listed = w.fs.readdir_paged(ROOT_INO, None, 100)?.0;
                        let mut inos: Vec<u64> = listed.iter().map(|e| e.1).collect();
                        inos.sort_unstable();
                        assert!(inos.iter().eq(w.files.keys()), "{inos:?}");
                        Ok(())
                    };
                    let (found, fetches) = look(world, read, |_| ());
                    found.unwrap();
                    reads.fetch_add(1, SeqCst);
                    retried.fetch_add((fetches > 0) as u64, SeqCst);
                }
            });
        }
        // Five seconds, and on a slow machine until enough has happened.
        let start = Instant::now();
        let enough = || {
            let at_least = |n: &AtomicU64, least| n.load(SeqCst) >= least;
            at_least(&reads, 50) && at_least(&retried, 20) && at_least(&compacted, 1)
        };
        while start.elapsed() < Duration::from_secs(if enough() { 5 } else { 60 })
            && !stop.load(SeqCst)
        {
            std::thread::sleep(Duration::from_millis(20));
        }
        stop.store(true, SeqCst);
    });
    let (reads, retried) = (reads.into_inner(), retried.into_inner());
    let compacted = compacted.into_inner();
    println!("{reads} reads, {retried} with a fetch, {compacted} segments compacted");
    assert!(reads >= 50 && retried >= 20 && compacted > 0);
    // What was deleted while it was fetched is nobody's loss.
    assert_eq!(health.missing_reads(), 0);
    let mut w = world.into_inner().unwrap();
    w.fs.commit().unwrap();
    sink.wait_gc();
    w.fs.check().unwrap();
}

#[test]
fn readers_see_one_moment_without_a_cache() {
    stress(0);
}

#[test]
fn readers_see_one_moment_with_a_small_cache() {
    stress(1);
}

/// A block is overwritten, and its segment is collected, before or after it
/// was fetched. The next try finds another block number, and the answer is
/// the new content.
#[test]
fn a_block_that_goes_away_between_two_tries() {
    for after in [false, true] {
        let store = Arc::new(MemObjectStore::new());
        let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &content(ino, 0, 1)).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
        drop((fs, sink));
        let (fs, sink) = open_volume(store, "r", test_id("v"), "n1").unwrap();
        sink.set_gc_policy(GcPolicy {
            compact_live_percent: 90,
            ..GcPolicy::eager()
        });
        sink.device().set_cache_segments(0);
        fs.set_node_cache_cap(1);
        let health = Arc::new(StoreHealth::default());
        fs.set_health(health.clone());
        let world = RwLock::new(fs);
        let mut version = 1;
        let read = |fs: &Fs| fs.read(ino, 0, BLOCK).unwrap_or_default();
        let (got, fetches) = look(&world, read, |fetched| {
            if fetched != after || version >= 4 {
                return;
            }
            version += 1;
            let mut fs = world.write().unwrap();
            fs.write(ino, 0, &content(ino, 0, version)).unwrap();
            for _ in 0..6 {
                fs.commit().unwrap();
                sink.wait_gc();
                sink.compact().unwrap();
            }
            fs.set_node_cache_cap(1);
        });
        assert_eq!((version, health.missing_reads()), (4, 0));
        assert!(fetches >= 3 && got == content(ino, 0, 4), "{fetches}");
    }
}

/// A large read needs few round trips: one for each level of the trees and
/// one for the data.
#[test]
fn a_read_takes_few_fetches() {
    let store = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    for b in 0..1024 {
        // Each block in a place of its own.
        let at = (b * 7) % 1024;
        fs.write(ino, (at * BLOCK) as u64, &content(ino, at, 1))
            .unwrap();
    }
    for i in 0..1000 {
        let name = format!("n{i}");
        fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
    }
    fs.commit().unwrap();
    sink.wait_gc();
    drop((fs, sink));
    let bucket = Arc::new(FaultBucket::new(store));
    let (fs, sink) = open_volume(bucket.clone(), "r", test_id("v"), "n1").unwrap();
    sink.device().set_cache_segments(0);
    fs.set_node_cache_cap(1);
    fs.set_node_cache_cap(10_000);
    let fs = RwLock::new(fs);
    let before = bucket.calls(BucketOp::Get);
    let (got, fetches) = look(&fs, |fs| fs.read(ino, 0, 1024 * BLOCK), |_| ());
    assert!(got.unwrap() == expected(ino, &vec![1; 1024], 0..1024));
    assert!(bucket.calls(BucketOp::Get) > before);
    assert!((1..=12).contains(&fetches), "{fetches}");
    let (got, fetches) = look(&fs, |fs| fs.readdir(ROOT_INO), |_| ());
    assert_eq!(got.unwrap().len(), 1001);
    assert!((1..=12).contains(&fetches), "{fetches}");
}
