//! What an open and a commit cost does not grow with the volume. The volumes
//! are made up: one real file, and any number of segments that only the
//! segment table knows.
//!
//! ```text
//! cargo test --release -p churnfs-object --test table_scale -- \
//!     --include-ignored --nocapture
//! ```
//! prints the numbers, also for a volume of 5 million segments (10 TiB).

use std::alloc::{GlobalAlloc, Layout, System};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_core::BLOCK_SIZE;
use churnfs_object::gc::audit_segments;
use churnfs_object::keys::test_id;
use churnfs_object::pins::{remove_pin, write_pin};
use churnfs_object::segment::encode_segment;
use churnfs_object::segtable::{
    Change, Entry, Live, Location, Page, PageRef, PageSource, Stamp, TableError, LIST_HARD,
    LIST_SOFT,
};
use churnfs_object::{
    create_volume, open_volume, Bucket, CreateError, ETag, Fetched, GcPolicy, ManifestLog,
    MemObjectStore, ObjectMeta, VolumeKeys,
};

const HOUR: Duration = Duration::from_secs(3600);

/// Counts what is allocated.
struct Counting;

static NOW: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        PEAK.fetch_max(NOW.fetch_add(l.size(), Relaxed) + l.size(), Relaxed);
        System.alloc(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        NOW.fetch_sub(l.size(), Relaxed);
        System.dealloc(p, l)
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// How much more than at the start `f` needs at once.
fn peak<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = NOW.load(Relaxed);
    PEAK.store(before, Relaxed);
    let r = f();
    (r, PEAK.load(Relaxed).saturating_sub(before))
}

/// Notes each request: what it was, and the bytes sent.
struct Counted {
    inner: Arc<MemObjectStore>,
    calls: Mutex<Vec<(String, usize)>>,
}

impl Counted {
    fn note(&self, op: &str, key: &str, sent: usize) {
        let kind = key.split('/').nth(3).unwrap_or("");
        let call = (format!("{op} {kind}"), sent);
        self.calls.lock().unwrap().push(call);
    }

    /// The requests since the last time, by name, and the bytes of pages and
    /// manifests.
    fn take(&self) -> (Vec<String>, usize) {
        let calls = std::mem::take(&mut *self.calls.lock().unwrap());
        let meta = calls.iter().filter(|(c, _)| !c.ends_with("seg"));
        let bytes = meta.map(|(_, n)| n).sum();
        let mut names: Vec<String> = calls.into_iter().map(|(c, _)| c).collect();
        names.sort();
        (names, bytes)
    }
}

impl Bucket for Counted {
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.note("create", key, data.len());
        self.inner.put_create_etag(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.note("get", key, 0);
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.note("get", key, 0);
        self.inner.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.note("list", dir, 0);
        self.inner.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.note("delete", key, 0);
        self.inner.delete(key)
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
        self.note("get", key, 0);
        self.inner.get_if_changed(key, known)
    }
    churnfs_object::pass_on!(inner: list_meta put_if_match);
}

struct Pages<'a>(&'a MemObjectStore, &'a VolumeKeys);

impl PageSource for Pages<'_> {
    fn page(&self, r: &PageRef) -> Result<Arc<Page>, TableError> {
        let raw = self.0.get(&self.1.page(&r.name))?.expect("a page");
        Ok(Arc::new(Page::decode(&raw, r)?))
    }
}

/// What the open of a volume cost, and a commit that changes one file.
struct Cost {
    open: Vec<String>,
    open_peak: usize,
    commit: Vec<String>,
    /// Bytes of pages and the manifest.
    commit_bytes: usize,
    commit_peak: usize,
}

/// A volume with one file and `segments` more segments. `holds` says how many
/// blocks each has and which are live. `freed` blocks at the start of each are
/// freed since the commit before the last one.
fn made_up(segments: u64, holds: impl Fn(u64) -> (u16, Live), freed: u64) -> Arc<MemObjectStore> {
    let mem = Arc::new(MemObjectStore::new());
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    {
        let (mut fs, sink) = create_volume(mem.clone(), "r", test_id("v"), "n1", 1 << 40).unwrap();
        sink.wait_gc();
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &[1; 60 * BLOCK_SIZE]).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
    }
    let log = ManifestLog::in_bucket(mem.clone(), &keys);
    let last = log.head(0).unwrap().unwrap();
    let mut m = last.next();
    let mut table = (*m.table).clone();
    let first = m.next_block / 512;
    let start = Instant::now();
    let mut n = 0;
    for segno in first..first + segments {
        let (held, live) = holds(segno);
        if freed > 0 {
            m.deferred_free[1].push(segno * 512..segno * 512 + freed);
        }
        m.blocks_in_use += live.count() as u64;
        let dead = None;
        let at = Location::Own { epoch: 1 };
        let entry = Entry {
            held,
            live,
            at,
            dead,
        };
        table.record(Change::Add { segno, entry }).unwrap();
        if table.load() > 30_000 || segno + 1 == first + segments {
            let (epoch, gen, secs) = (1, m.generation, 0);
            let at = Stamp {
                epoch,
                gen,
                secs,
                n,
            };
            let pages = Pages(&mem, &keys);
            let merged = table.merge_to(&pages, at, 0, usize::MAX).unwrap();
            n += merged.pages.len() as u32;
            for (name, raw) in merged.pages {
                mem.put_create(&keys.page(&name), raw).unwrap();
            }
            table = merged.root;
            // No pages to delete are of interest here.
            table.drop_retired(table.retired_len()).unwrap();
        }
    }
    m.next_block = (first + segments) * 512;
    m.table = Arc::new(table);
    log.commit(&last, &m).unwrap();
    println!("{segments} segments made in {:.1?}", start.elapsed());
    mem
}

/// What an open and a commit cost with `segments` segments, each partly live.
fn measure(segments: u64, seed: u64) -> Cost {
    let live = |segno: u64| {
        let mut live = Live::none();
        live.set(0, 100 + (segno.wrapping_mul(seed) % 412) as u16);
        (512, live)
    };
    let mem = made_up(segments, live, 0);
    let store = Arc::new(Counted {
        inner: mem,
        calls: Mutex::default(),
    });
    let start = Instant::now();
    let open = || open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    let ((mut fs, sink), open_peak) = peak(open);
    let (open, _) = store.take();
    println!(
        "  open: {open:?}, {open_peak} bytes, {:.1?}",
        start.elapsed()
    );
    sink.set_gc_policy(GcPolicy {
        orphan_scan_interval: HOUR,
        merge_after: Duration::ZERO,
        ..GcPolicy::default()
    });
    let (ino, _) = fs.lookup(ROOT_INO, b"f").unwrap().unwrap();
    // The first ones free no block of a segment yet.
    for i in 0..3 {
        fs.write(ino, 0, &[i; 30 * BLOCK_SIZE]).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
    }
    fs.write(ino, 0, &[9; 30 * BLOCK_SIZE]).unwrap();
    store.take();
    let start = Instant::now();
    let (r, commit_peak) = peak(|| fs.commit());
    let took = start.elapsed();
    r.unwrap();
    let (commit, commit_bytes) = store.take();
    println!("  commit: {commit:?}, {commit_bytes} bytes sent, {commit_peak} bytes, {took:.1?}");
    assert!(sink.last_manifest().table.load() < LIST_SOFT);
    // Or the collector frees this volume while the next one is measured.
    sink.wait_gc();
    Cost {
        open,
        open_peak,
        commit,
        commit_bytes,
        commit_peak,
    }
}

fn compare(large: u64, limit: usize) {
    let small = measure(1_000, 7);
    let large = measure(large, 7);
    assert_eq!(small.open, large.open);
    let pages = |calls: &[String]| calls.iter().filter(|c| c.ends_with("page")).count();
    assert_eq!(pages(&large.open), 0);
    assert!(small.open_peak > 0);
    assert!(large.open_peak < 2 * small.open_peak);

    let others = |calls: &[String]| {
        let others = calls.iter().filter(|c| !c.ends_with("page"));
        others.cloned().collect::<Vec<_>>()
    };
    assert_eq!(others(&small.commit), others(&large.commit));
    // The changed leaf and the new one, and the pages above them.
    assert!(pages(&large.commit) <= 9, "{:?}", large.commit);
    assert!(large.commit_bytes < limit);
    assert!(large.commit_peak < 2 * small.commit_peak + limit);
}

/// No other test allocates at the same time.
static ONE: Mutex<()> = Mutex::new(());

fn alone() -> MutexGuard<'static, ()> {
    ONE.lock().unwrap_or_else(|e| e.into_inner())
}

#[test]
fn an_open_and_a_commit_do_not_grow() {
    let _one = alone();
    compare(100_000, 200_000);
}

fn eager() -> GcPolicy {
    GcPolicy {
        orphan_scan_interval: HOUR,
        ..GcPolicy::eager()
    }
}

/// A large file was deleted that had one block in each of many segments.
/// Every commit takes a part of it into the table, and no commit is large.
#[test]
fn a_commit_frees_in_few_segments() {
    let _one = alone();
    const SEGMENTS: u64 = 100_000;
    for reopen in [false, true] {
        let mem = made_up(SEGMENTS, |_| (512, Live::first(1)), 1);
        let store = Arc::new(Counted {
            inner: mem.clone(),
            calls: Mutex::default(),
        });
        let (mut fs, mut sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
        sink.set_gc_policy(eager());
        let pages_sent = || {
            let (calls, bytes) = store.take();
            let pages = calls.iter().filter(|c| *c == "create page").count();
            println!("  {pages} pages, {bytes} bytes with the manifest");
            pages
        };
        store.take();
        fs.create(ROOT_INO, b"g", 0o644, 0, 0).unwrap();
        let (mut commits, mut largest) = (0, 0);
        while fs.deferred_queue_depth() != (0, 0) || commits < 3 {
            fs.commit().unwrap();
            sink.wait_gc();
            commits += 1;
            assert!(commits < 60, "{:?} wait", fs.deferred_queue_depth());
            assert!(sink.last_manifest().table.weight() <= LIST_HARD);
            largest = largest.max(pages_sent());
            if reopen && commits == 4 {
                assert!(fs.deferred_queue_depth().1 > 10_000);
                drop((fs, sink));
                (fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n3").unwrap();
                sink.set_gc_policy(eager());
            }
        }
        // There are more than 1,500.
        assert!(largest < 200, "{largest} pages in one commit");
        // The last ones.
        for _ in 0..40 {
            fs.commit().unwrap();
            sink.wait_gc();
            assert!(pages_sent() < 200);
        }
        fs.check().unwrap();
        let m = sink.last_manifest();
        assert!(m.deferred_free.iter().all(Vec::is_empty));
        assert!(m.table.segments() < 20, "{} segments", m.table.segments());
        assert_eq!(sink.stats().dead_segments, 0);
    }
}

/// A reader holds all garbage of ten thousand commits back. The manifest does
/// not grow with it. When the reader is gone, all of it goes.
#[test]
fn a_pinned_manifest_stays_flat() {
    let _one = alone();
    let mem: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let (mut fs, sink) = create_volume(mem.clone(), "r", test_id("v"), "n1", 1 << 30).unwrap();
    sink.set_gc_policy(eager());
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, &[1; 20 * BLOCK_SIZE]).unwrap();
    fs.commit().unwrap();
    let gen = sink.last_manifest().generation;
    write_pin(mem.as_ref(), &keys, "reader", gen, HOUR).unwrap();
    let mut size = Vec::new();
    for i in 1..=10_000u64 {
        let at = i % 20 * BLOCK_SIZE as u64;
        fs.write(ino, at, &[i as u8; BLOCK_SIZE]).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
        if i % 1000 == 0 || i % 1000 > 980 {
            size.push((i, sink.last_manifest().encode().len()));
        }
    }
    let most = |from, to| {
        let of = size.iter().filter(|(i, _)| (from..=to).contains(i));
        of.map(|(_, n)| *n).max().unwrap()
    };
    let (early, late) = (most(1, 1000), most(9001, 10_000));
    println!("{early} bytes after 1,000 commits, {late} after 10,000");
    assert!(late * 10 <= early * 11, "{early}, {late}");
    let audit = audit_segments(&mem, &keys, &sink.last_manifest()).unwrap();
    assert!(audit.pending > 10_000, "{audit:?}");

    remove_pin(mem.as_ref(), &keys, "reader").unwrap();
    sink.collect();
    for _ in 0..40 {
        fs.commit().unwrap();
        sink.wait_gc();
    }
    let audit = audit_segments(&mem, &keys, &sink.last_manifest()).unwrap();
    assert!(audit.objects < 50, "{audit:?}");
    assert_eq!((audit.pending, audit.unreferenced), (0, vec![]));
    fs.check().unwrap();
}

/// One pass of the compaction. Of `segments` segments every `every`th is
/// short and has few live blocks, far more than one pass takes.
fn one_pass(segments: u64, every: u64) {
    let sparse = |segno: u64| segno % every == 0;
    let holds = |segno| match sparse(segno) {
        true => (20, Live::first(5)),
        false => (512, Live::first(512)),
    };
    let mem = made_up(segments, holds, 0);
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let object = |segno| encode_segment(segno, 1, &[3; 20 * BLOCK_SIZE]);
    for segno in (1..segments).filter(|s| sparse(*s)).take(200) {
        let key = keys.segment(1, segno);
        mem.put_create(&key, object(segno)).unwrap();
    }
    let store = Arc::new(Counted {
        inner: mem,
        calls: Mutex::default(),
    });
    let (_fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    sink.set_gc_policy(GcPolicy {
        orphan_scan_interval: HOUR,
        ..GcPolicy::default()
    });
    sink.wait_gc();
    store.take();
    let (moved, peak) = peak(|| sink.compact().unwrap());
    let (calls, _) = store.take();
    let count = |what: &str| calls.iter().filter(|c| *c == what).count();
    let (objects, pages, puts) = (count("get seg"), count("get page"), count("create cpack"));
    println!("  {moved} segments moved, {objects} objects and {pages} pages read, {peak} bytes");
    assert_eq!(sink.stats().gc_errors, [0; 5], "an object was missing");
    assert!(moved >= 50 && objects == moved && puts == 1);
    // Each of two searches: 64 pages, and those above them.
    assert!(pages <= 2 * (64 + 64 + 3), "{pages} pages");
    assert_eq!(calls.len(), objects + pages + puts);
    assert!(peak < 32 << 20, "{peak} bytes");
}

/// What a pass reads and holds in memory does not follow the volume, and it
/// reads no tree: there is only one file.
#[test]
fn a_pass_of_the_compaction_does_not_grow() {
    let _one = alone();
    one_pass(20_000, 64);
    one_pass(200_000, 100);
}

/// 10 TiB.
#[test]
#[ignore = "builds a table of 5 million segments; nightly"]
fn a_pass_of_the_compaction_of_a_large_volume() {
    let _one = alone();
    one_pass(5_000_000, 100);
}

/// 10 TiB.
#[test]
#[ignore = "builds a table of 5 million segments; nightly"]
fn an_open_and_a_commit_of_a_large_volume() {
    let _one = alone();
    compare(500_000, 200_000);
    compare(5_000_000, 500_000);
}
