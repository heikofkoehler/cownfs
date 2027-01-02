//! What the compaction costs and what it keeps down: the number of objects
//! after many small commits, the bytes of a volume that is overwritten at
//! random, and the requests and bytes for that. An idle volume pays nothing.
//!
//! ```text
//! cargo test --release -p churnfs-object --test compaction_cost -- \
//!     --include-ignored --nocapture
//! ```
//! prints the numbers in docs/garbage-collection.md.

mod common;

use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_object::gc::{audit_segments, MAX_CREDIT};
use churnfs_object::keys::test_id;
use churnfs_object::sparse_mem::{fill_block, SparseMemStore};
use churnfs_object::{
    compactions_waiting, create_volume, open_volume, Bucket, BucketOp, CreateError, ETag,
    FaultBucket, Fetched, GcPolicy, MemObjectStore, ObjectMeta, ObjectVolume, VolumeKeys,
};
use common::live_map::assert_live_map;

const BLOCK: usize = 4096;
const HOUR: Duration = Duration::from_secs(3600);

/// Requests and bytes by operation and kind of object.
#[derive(Default)]
struct Count {
    inner: SparseMemStore,
    calls: Mutex<BTreeMap<(&'static str, String), (u64, u64)>>,
}

type Calls = BTreeMap<(&'static str, String), (u64, u64)>;

impl Count {
    fn note(&self, op: &'static str, key: &str, bytes: usize) {
        let kind = key.split('/').nth(3).unwrap_or("").to_string();
        let mut calls = self.calls.lock().unwrap();
        let c = calls.entry((op, kind)).or_default();
        *c = (c.0 + 1, c.1 + bytes as u64);
    }

    fn take(&self) -> Calls {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

impl Bucket for Count {
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.note("put", key, data.len());
        self.inner.put_create_etag(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let r = self.inner.get(key)?;
        self.note("get", key, r.as_ref().map_or(0, |d| d.len()));
        Ok(r)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        let r = self.inner.get_range(key, start, len)?;
        self.note("get", key, r.as_ref().map_or(0, |d| d.len()));
        Ok(r)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.note("list", dir, 0);
        self.inner.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.note("delete", key, 0);
        self.inner.delete(key)
    }
    fn delete_many(&self, keys: &[String]) -> Vec<io::Result<()>> {
        self.note("delete", &keys[0], 0);
        self.inner.delete_many(keys)
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.note("put", key, data.len());
        self.inner.put_etag(key, data)
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.note("head", key, 0);
        self.inner.head(key)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        let r = self.inner.get_if_changed(key, known)?;
        let len = match &r {
            Fetched::Object { data, .. } => data.len(),
            _ => 0,
        };
        self.note("get", key, len);
        Ok(r)
    }
    churnfs_object::pass_on!(inner: list_meta put_if_match);
}

/// The defaults, but for the delays.
fn without_delays() -> GcPolicy {
    GcPolicy {
        min_delay: Duration::ZERO,
        manifest_min_age: Duration::ZERO,
        idle_commit_interval: Duration::ZERO,
        merge_after: Duration::from_millis(200),
        orphan_scan_interval: Duration::from_millis(200),
        ..GcPolicy::default()
    }
}

fn keys() -> VolumeKeys {
    VolumeKeys::new("r", test_id("v")).unwrap()
}

fn volume(bucket: Arc<dyn Bucket>, policy: GcPolicy) -> (Fs, Arc<ObjectVolume>) {
    let (fs, sink) = create_volume(bucket, "r", test_id("v"), "n1", 1 << 24).unwrap();
    sink.wait_gc();
    sink.set_gc_policy(policy);
    (fs, sink)
}

/// The objects of the volume by kind.
fn objects(store: &dyn Bucket) -> BTreeMap<String, usize> {
    let mut all = BTreeMap::new();
    for k in store.list_after(keys().base(), None).unwrap() {
        *all.entry(k.split('/').nth(3).unwrap().to_string())
            .or_default() += 1;
    }
    all
}

/// Idle commits and passes, until nothing happens any more.
fn rest(fs: &mut Fs, sink: &ObjectVolume) {
    let mut same = 0;
    let until = Instant::now() + Duration::from_secs(120);
    while same < 3 {
        let gen = sink.last_manifest().generation;
        std::thread::sleep(Duration::from_millis(250));
        fs.commit().unwrap();
        sink.wait_gc();
        sink.collect();
        sink.trim_manifests().unwrap();
        same = match sink.last_manifest().generation == gen {
            true => same + 1,
            false => 0,
        };
        assert!(Instant::now() < until, "the volume never comes to rest");
    }
}

fn assert_clean(store: Arc<dyn Bucket>, sink: &ObjectVolume) {
    let a = audit_segments(&store, &keys(), &sink.last_manifest()).unwrap();
    assert_eq!((a.missing, a.unreferenced), (vec![], vec![]));
    assert_live_map(store, "r", "v");
}

/// As many commits with one small file each, as a program makes that syncs
/// each file. Returns how many objects are left.
fn one_file_commits(commits: u64) -> usize {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = volume(store.clone(), without_delays());
    let mut dir = ROOT_INO;
    for i in 0..commits {
        if i % 1000 == 0 {
            let name = format!("d{}", i / 1000);
            dir = fs.mkdir(ROOT_INO, name.as_bytes(), 0o755, 0, 0).unwrap();
        }
        let f = fs.create(dir, format!("f{i}").as_bytes(), 0o644, 0, 0);
        fs.write(f.unwrap(), 0, &[i as u8; BLOCK]).unwrap();
        fs.commit().unwrap();
    }
    rest(&mut fs, &sink);
    let left = objects(store.as_ref());
    println!("{commits} commits with one file: {left:?}");
    assert_clean(store.clone(), &sink);
    for i in (0..commits).step_by(97) {
        let name = format!("d{}", i / 1000);
        let (dir, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().unwrap();
        let (f, _) = fs.lookup(dir, format!("f{i}").as_bytes()).unwrap().unwrap();
        assert!(fs.read(f, 0, BLOCK).unwrap() == [i as u8; BLOCK]);
    }
    left.values().sum()
}

#[test]
fn few_objects_after_many_small_commits() {
    let left = one_file_commits(4_000);
    assert!(left < 300, "{left} objects");
}

#[test]
#[ignore = "takes minutes; nightly"]
fn few_objects_after_forty_thousand_small_commits() {
    let left = one_file_commits(40_000);
    assert!(left < 1000, "{left} objects");
}

/// As many commits with one new file of `blocks` blocks each. Returns how many
/// requests the compaction read with, and how many packs it made. Changes of the
/// table wait until there are many, and not for a time, so that this does not
/// depend on the speed of the machine.
fn commits_of(blocks: usize, commits: u64) -> (u64, u64) {
    let store = Arc::new(Count::default());
    let by_number = GcPolicy {
        merge_after: HOUR,
        ..without_delays()
    };
    let (mut fs, sink) = volume(store.clone(), by_number);
    store.take();
    for i in 0..commits {
        let f = fs.create(ROOT_INO, format!("f{i}").as_bytes(), 0o644, 0, 0);
        fs.write(f.unwrap(), 0, &vec![i as u8; blocks * BLOCK])
            .unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
    }
    let calls = store.take();
    let of = |op, kinds: &[&str]| {
        let calls = (calls.iter()).filter(|(c, _)| c.0 == op && kinds.contains(&c.1.as_str()));
        calls.fold((0, 0), |n, (_, c)| (n.0 + c.0, n.1 + c.1))
    };
    let read = of("get", &["seg", "pack", "cpack"]);
    let (moved, pages) = (of("put", &["cpack"]), of("put", &["page"]));
    let (manifests, kb) = (of("put", &["manifest"]), |bytes| bytes >> 10);
    println!(
        "{commits} commits of {blocks} blocks: {} GETs with {} KiB, {} packs with {} KiB, \
         {} pages with {} KiB, {} KiB of manifests",
        read.0,
        kb(read.1),
        moved.0,
        kb(moved.1),
        pages.0,
        kb(pages.1),
        kb(manifests.1),
    );
    sink.set_gc_policy(without_delays());
    rest(&mut fs, &sink);
    assert_clean(store, &sink);
    (read.0, moved.0)
}

/// The compaction reads the object of a small commit once, whether it has one
/// segment or two, and now and then a pack of its own.
#[test]
fn a_small_commit_is_read_once() {
    for (blocks, commits) in [(1, 1400), (16, 1000), (100, 700)] {
        let (gets, packs) = commits_of(blocks, commits);
        assert!(packs > 0, "nothing was compacted");
        assert!(gets <= commits * 11 / 10, "{gets} GETs, {blocks} blocks");
    }
}

#[test]
#[ignore = "measures; nightly"]
fn commits_of_all_sizes() {
    for blocks in [1, 8, 12, 16, 100, 250, 300] {
        commits_of(blocks, 2_000);
    }
}

/// Bytes of all objects with blocks, and of the live blocks.
fn stored(store: &Count, sink: &ObjectVolume) -> (u64, u64) {
    let all = store.list_after(keys().base(), None).unwrap();
    let kind = |k: &&String| ["seg", "pack", "cpack"].contains(&k.split('/').nth(3).unwrap());
    // Past the counting.
    let len = |k: &String| store.inner.get(k).unwrap().unwrap().len() as u64;
    let live = sink.last_manifest().blocks_in_use * BLOCK as u64;
    (all.iter().filter(kind).map(len).sum(), live)
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// A file of `size` blocks, of which `writes` are overwritten one by one
/// anywhere, with a commit every 4 MiB. What the compaction writes is paid
/// for, and the volume stays as full as it should.
fn overwrite_at_random(size: u64, writes: u64) {
    const COMMIT: u64 = 1024;
    let store = Arc::new(Count::default());
    let (mut fs, sink) = volume(store.clone(), without_delays());
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let mut b = [0; BLOCK];
    let mut last = vec![0; size as usize];
    for i in 0..size {
        fill_block(i, &mut b);
        last[i as usize] = i;
        fs.write(f, i * BLOCK as u64, &b).unwrap();
        if i % COMMIT == COMMIT - 1 {
            fs.commit().unwrap();
        }
    }
    fs.commit().unwrap();
    rest(&mut fs, &sink);
    store.take();

    let (mut rng, mut least, mut busy) = (Rng(7), 100, 100);
    for i in 0..writes {
        let (at, seed) = (rng.below(size), size + i);
        fill_block(seed, &mut b);
        last[at as usize] = seed;
        fs.write(f, at * BLOCK as u64, &b).unwrap();
        if i % COMMIT == COMMIT - 1 {
            fs.commit().unwrap();
            // As if the disk were the slow part, not the passes.
            sink.wait_gc();
        }
        if i % (writes / 8) == writes / 8 - 1 && i > size {
            let full = || {
                let (stored, live) = stored(&store, &sink);
                live * 100 / stored
            };
            // Among the objects are dead ones that wait to be deleted.
            busy = busy.min(full());
            rest(&mut fs, &sink);
            least = least.min(full());
        }
    }
    rest(&mut fs, &sink);
    let calls = store.take();
    let (stored, live) = stored(&store, &sink);
    let of = |op, kinds: &[&str]| {
        let calls = (calls.iter()).filter(|(c, _)| c.0 == op && kinds.contains(&c.1.as_str()));
        calls.fold((0, 0), |n, (_, c)| (n.0 + c.0, n.1 + c.1))
    };
    let (new, moved) = (of("put", &["seg", "pack"]), of("put", &["cpack"]));
    let read = of("get", &["seg", "pack", "cpack"]);
    let pages = of("put", &["page"]);
    let (mb, full) = (|bytes| bytes >> 20, live * 100 / stored);
    // At rest all that was overwritten is free, and as much was written.
    let freed = new.1;
    let gb = |n: u64| n * (1 << 30) / freed;
    println!(
        "{} MiB live, {} MiB written at random: the compaction read {} MiB with {} requests and \
         wrote {} MiB with {}; {} pages with {} MiB; per GB of garbage {} GETs, {} PUTs, {} \
         deletes; {full}% live at the end, {least}% at least at rest and {busy}% while writing\n{calls:?}",
        mb(live),
        mb(new.1),
        mb(read.1),
        read.0,
        mb(moved.1),
        moved.0,
        pages.0,
        mb(pages.1),
        gb(read.0),
        gb(moved.0),
        gb(of("delete", &["seg", "pack", "cpack", "page"]).0),
    );
    assert!(moved.1 <= freed + 2 * new.1 + MAX_CREDIT);
    assert!(
        moved.1 <= freed,
        "an object is rewritten when half is garbage"
    );
    assert!(
        read.1 <= freed * 21 / 10,
        "of an old pack only what is in use is read"
    );
    assert!(least >= 45 && full >= 45, "{least}%, {full}% live");
    assert_clean(store.clone(), &sink);
    for (i, seed) in last.iter().enumerate().step_by(61) {
        fill_block(*seed, &mut b);
        assert!(fs.read(f, (i * BLOCK) as u64, BLOCK).unwrap() == b, "{i}");
    }
}

#[test]
fn random_overwrites_leave_a_volume_half_full() {
    overwrite_at_random(8 << 10, 32 << 10);
}

/// 1 GiB and a little more.
#[test]
#[ignore = "takes a minute; nightly"]
fn a_gigabyte_of_random_overwrites() {
    overwrite_at_random(64 << 10, 272 << 10);
}

/// The same sparse segments in a volume with `files` more files. Returns the
/// requests of the pass that compacts them.
fn pass_with_files(files: u64) -> Calls {
    let store = Arc::new(Count::default());
    let by_hand = GcPolicy {
        compact_live_percent: 0,
        orphan_scan_interval: HOUR,
        ..GcPolicy::eager()
    };
    let (mut fs, sink) = volume(store.clone(), by_hand.clone());
    for i in 0..files {
        let name = format!("file{i}");
        let f = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
        if i % 1000 == 0 {
            fs.write(f, 0, &[1; BLOCK]).unwrap();
            fs.commit().unwrap();
        }
    }
    let settle = |fs: &mut Fs| {
        for _ in 0..8 {
            fs.commit().unwrap();
            sink.wait_gc();
        }
    };
    let compacting = GcPolicy {
        compact_live_percent: 50,
        ..by_hand.clone()
    };
    // First everything that the files themselves left.
    for _ in 0..3 {
        settle(&mut fs);
        sink.set_gc_policy(compacting.clone());
        sink.compact().unwrap();
    }
    sink.set_gc_policy(by_hand);
    let (keep, gone) = (b"keep", b"gone");
    let keep = fs.create(ROOT_INO, keep, 0o644, 0, 0).unwrap();
    let gone_ino = fs.create(ROOT_INO, gone, 0o644, 0, 0).unwrap();
    for i in 0..10u64 {
        let at = |blocks: u64| i * blocks * BLOCK as u64;
        fs.write(gone_ino, at(460), &[2; 460 * BLOCK]).unwrap();
        fs.write(keep, at(50), &[3; 50 * BLOCK]).unwrap();
    }
    fs.commit().unwrap();
    fs.unlink(ROOT_INO, gone).unwrap();
    settle(&mut fs);
    // A new owner has nothing in its caches.
    drop((fs, sink));
    let (_fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    sink.wait_gc();
    sink.set_gc_policy(compacting);
    store.take();
    assert!(sink.compact().unwrap() >= 10);
    let calls = store.take();
    println!("{files} files: {calls:?}");
    calls
}

/// Which blocks are live is in the segment table. No tree is read for it.
#[test]
fn a_pass_reads_no_tree() {
    let gets = |calls: Calls| -> u64 {
        let gets = calls.iter().filter(|(c, _)| c.0 == "get");
        gets.map(|(_, n)| n.0).sum()
    };
    let (few, many) = (gets(pass_with_files(1000)), gets(pass_with_files(20_000)));
    assert!(
        many <= few + 4,
        "{few} requests, and {many} with many files"
    );
}

/// After the last pass an open volume sends nothing, in as many rounds of the
/// housekeeping as an hour has, with a number of small objects that is just
/// not enough to put them together.
#[test]
fn an_idle_volume_pays_nothing() {
    let store = Arc::new(Count::default());
    let (mut fs, sink) = volume(store.clone(), without_delays());
    let mut i = 0;
    while sink.last_manifest().table.small() < 50 {
        let f = fs.create(ROOT_INO, format!("f{i}").as_bytes(), 0o644, 0, 0);
        fs.write(f.unwrap(), 0, &[1; BLOCK]).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
        if i % 10 == 0 {
            std::thread::sleep(Duration::from_millis(200));
        }
        i += 1;
    }
    rest(&mut fs, &sink);
    let small = sink.last_manifest().table.small();
    assert!((30..64).contains(&small), "{small} small objects");
    sink.set_gc_policy(GcPolicy {
        orphan_scan_interval: Duration::ZERO,
        ..without_delays()
    });
    rest(&mut fs, &sink);
    sink.start_gc_thread();
    store.take();
    let runs = sink.stats().gc_runs;
    while sink.stats().gc_runs < runs + 60 {
        fs.commit().unwrap();
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(store.take(), Calls::new());
}

/// How many small objects one pass puts together in a second if each request
/// takes long, for the owner that made them, which has the segment table in
/// memory, and for a new one. Only prints.
#[test]
#[ignore = "measures; nightly"]
fn a_pass_on_a_slow_store() {
    for delay in [20, 50] {
        for (commits, blocks) in [(68, 1), (1000, 1), (68, 16), (1000, 16), (100, 100)] {
            for new_owner in [false, true] {
                pass_on_a_slow_store(delay, commits, blocks, new_owner);
            }
        }
    }
}

fn pass_on_a_slow_store(delay: u64, commits: u64, blocks: usize, new_owner: bool) {
    let store = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let by_hand = GcPolicy {
        compact_live_percent: 0,
        orphan_scan_interval: HOUR,
        ..GcPolicy::eager()
    };
    let (mut fs, mut sink) = volume(store.clone(), by_hand.clone());
    for i in 0..commits {
        let f = fs.create(ROOT_INO, format!("f{i}").as_bytes(), 0o644, 0, 0);
        fs.write(f.unwrap(), 0, &vec![1; blocks * BLOCK]).unwrap();
        fs.commit().unwrap();
    }
    // A pass sees only what is in the pages of the table.
    let settle = |fs: &mut Fs, sink: &ObjectVolume| {
        for _ in 0..8 {
            fs.commit().unwrap();
            sink.wait_gc();
        }
    };
    settle(&mut fs, &sink);
    if new_owner {
        drop((fs, sink));
        (fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
        sink.wait_gc();
    }
    sink.set_gc_policy(GcPolicy {
        compact_live_percent: 50,
        merge_objects: 64,
        ..by_hand.clone()
    });
    for op in [BucketOp::Get, BucketOp::GetRange, BucketOp::PutCreate] {
        store.set_delay(op, Duration::from_millis(delay));
    }
    let (small, begin) = (sink.last_manifest().table.small(), Instant::now());
    let moved = sink.compact().unwrap();
    let took = begin.elapsed();
    assert!(moved > 0);
    sink.set_gc_policy(by_hand);
    store.heal();
    settle(&mut fs, &sink);
    let gone = small.saturating_sub(sink.last_manifest().table.small());
    let rate = gone as f64 / took.as_secs_f64();
    println!(
        "{delay} ms, {blocks} blocks, new owner {new_owner}: {gone} of {small} small objects in {took:?}, \
         {rate:.0} per second"
    );
}

/// Many volumes have work at the same time. Two passes run at once, for
/// whichever volumes, and all get their turn.
#[test]
fn two_passes_run_at_once() {
    /// Counts the uploads of packs at one time.
    #[derive(Default)]
    struct Slow {
        inner: MemObjectStore,
        now: AtomicUsize,
        most: AtomicUsize,
    }
    impl Bucket for Slow {
        fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
            if key.contains("/cpack/") {
                let now = self.now.fetch_add(1, SeqCst) + 1;
                self.most.fetch_max(now, SeqCst);
                std::thread::sleep(Duration::from_millis(20));
                self.now.fetch_sub(1, SeqCst);
            }
            self.inner.put_create_etag(key, data)
        }
        churnfs_object::pass_on!(
            inner: get get_range list_after delete head list_meta get_if_changed put_etag put_if_match
        );
    }
    let store = Arc::new(Slow::default());
    let mut volumes = Vec::new();
    for v in 0..30 {
        let name = format!("v{v}");
        let (mut fs, sink) =
            create_volume(store.clone(), "r", test_id(&name), "n1", 1 << 20).unwrap();
        sink.wait_gc();
        sink.set_gc_policy(GcPolicy::eager());
        let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(f, 0, &[1; 100 * BLOCK]).unwrap();
        fs.commit().unwrap();
        for i in 0..6 {
            fs.write(f, 0, &[i; 80 * BLOCK]).unwrap();
            fs.commit().unwrap();
            sink.wait_gc();
        }
        sink.set_gc_policy(GcPolicy {
            compact_live_percent: 50,
            compact_after: 0,
            ..GcPolicy::eager()
        });
        volumes.push((fs, sink));
    }
    let mut waiting = 0;
    for (fs, _) in &mut volumes {
        fs.create(ROOT_INO, b"g", 0o644, 0, 0).unwrap();
        fs.commit().unwrap();
        waiting = waiting.max(compactions_waiting());
    }
    assert!(waiting > 0, "the number of those that wait");
    for (_, sink) in &volumes {
        sink.wait_gc();
    }
    for v in 0..volumes.len() {
        let keys = VolumeKeys::new("r", test_id(&format!("v{v}"))).unwrap();
        let packs = store.list_after(&keys.cpack_root(), None).unwrap();
        assert!(!packs.is_empty(), "volume {v} had no turn");
    }
    assert_eq!(store.most.load(SeqCst), 2);
}
