//! What the process takes for cached segments, pages of their tables and
//! unsaved data: what the limits say and 30% more, whatever was there before
//! (docs/architecture.md, "Memory of segments").

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use churnfs_core::block::BlockDevice;
use churnfs_core::BLOCK_SIZE;
use churnfs_nfs::server::limit_heaps;
use churnfs_object::keys::VolumeId;
use churnfs_object::manifest::Manifest;
use churnfs_object::segcache::{CacheKey, Cached};
use churnfs_object::segtable::{
    Change, Entry, Live, Location, ObjectName, Page, PageRef, PageSource, Stamp, TableError,
    TableRoot,
};
use churnfs_object::{
    Bucket, CreateError, ETag, Fetched, ObjectMeta, ReplaceError, SegmentCache, SegmentDevice,
    VolumeKeys,
};

const MB: usize = 1 << 20;
const CACHE: usize = 256 * MB;
const UNSAVED: usize = 256 * MB;
const LIMIT: u64 = 1 << 40;

/// Bytes of the process in memory, without files. Other systems do not say it
/// in this way.
fn resident() -> Option<usize> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("RssAnon:"))?;
    let kb: usize = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb * 1024)
}

/// The process before the first step, and what it may take more.
struct Scale(Option<usize>);

impl Scale {
    fn check(&self, what: &str, limits: usize) {
        let Some(before) = self.0 else { return };
        let more = resident().unwrap().saturating_sub(before);
        println!("{what}: {} MiB, the limits are {}", more / MB, limits / MB);
        assert!(more * 10 <= limits * 13, "{what}: {} MiB", more / MB);
    }
}

fn key(round: usize, i: usize) -> CacheKey {
    CacheKey {
        volume: [1; 16],
        object: format!("{round}/{i}").into(),
        offset: 0,
    }
}

/// Fill the cache from `threads` new threads. Some leave something
/// small behind in the heap, as requests do.
fn fill(
    cache: &SegmentCache,
    round: usize,
    entries: usize,
    threads: usize,
    load: &(dyn Fn(usize) -> Cached + Sync),
) -> Vec<Box<[u8; 100]>> {
    std::thread::scope(|s| {
        let part = |t| {
            move || {
                let mut left = Vec::new();
                for i in (t..entries).step_by(threads) {
                    let got = cache.get_or_load(&key(round, i), || Ok(Some(load(i))));
                    assert!(got.unwrap().is_some());
                    if i % 16 < threads {
                        left.push(Box::new([1; 100]));
                    }
                }
                left
            }
        };
        let all: Vec<_> = (0..threads).map(|t| s.spawn(part(t))).collect();
        all.into_iter().flat_map(|t| t.join().unwrap()).collect()
    })
}

/// A page of a segment table, and what leads to it.
fn a_page() -> (Vec<u8>, PageRef) {
    struct Pages(
        HashMap<ObjectName, Vec<u8>>,
        Mutex<Option<(Vec<u8>, PageRef)>>,
    );
    impl PageSource for Pages {
        fn page(&self, r: &PageRef) -> Result<Arc<Page>, TableError> {
            let raw = self.0[&r.name].clone();
            let page = Page::decode(&raw, r)?;
            *self.1.lock().unwrap() = Some((raw, r.clone()));
            Ok(Arc::new(page))
        }
    }
    let none = Pages(HashMap::new(), Mutex::default());
    let mut table = TableRoot::new(512, 0);
    for segno in 0..64 {
        let entry = Entry {
            held: 512,
            live: Live::first(500),
            at: Location::Own { epoch: 1 },
            dead: None,
        };
        table.record(Change::Add { segno, entry }).unwrap();
    }
    let at = Stamp {
        epoch: 1,
        gen: 1,
        secs: 1_700_000_000,
        n: 0,
    };
    let merged = table.merge_to(&none, at, 0, usize::MAX).unwrap();
    let pages = Pages(merged.pages.into_iter().collect(), Mutex::default());
    assert!(merged.root.locate(&pages, 5).unwrap().is_some());
    pages.1.into_inner().unwrap().unwrap()
}

/// A store that takes everything and keeps nothing.
struct Nowhere;

impl Bucket for Nowhere {
    fn get(&self, _: &str) -> std::io::Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn get_range(&self, _: &str, _: u64, _: u64) -> std::io::Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn list_after(&self, _: &str, _: Option<&str>) -> std::io::Result<Vec<String>> {
        Ok(Vec::new())
    }
    fn delete(&self, _: &str) -> std::io::Result<()> {
        Ok(())
    }
    fn head(&self, _: &str) -> std::io::Result<Option<ObjectMeta>> {
        Ok(None)
    }
    fn list_meta(&self, _: &str, _: Option<&str>) -> std::io::Result<Vec<(String, ObjectMeta)>> {
        Ok(Vec::new())
    }
    fn get_if_changed(&self, _: &str, _: Option<&ETag>) -> std::io::Result<Fetched> {
        Ok(Fetched::Missing)
    }
    fn put_create_etag(&self, _: &str, _: Vec<u8>) -> Result<ETag, CreateError> {
        Ok(ETag::new("t".into()))
    }
    fn put_etag(&self, _: &str, _: Vec<u8>) -> std::io::Result<ETag> {
        Ok(ETag::new("t".into()))
    }
    fn put_if_match(&self, _: &str, _: Vec<u8>, _: &ETag) -> Result<ETag, ReplaceError> {
        Ok(ETag::new("t".into()))
    }
}

/// One test, since the memory is that of the process.
#[test]
fn memory_follows_the_limits() {
    limit_heaps();
    let cache = SegmentCache::new(CACHE as u64);
    let (raw, page_ref) = a_page();
    let page = |_| Cached::Page(Arc::new(Page::decode(&raw, &page_ref).unwrap()));
    let page_bytes = Page::decode(&raw, &page_ref).unwrap().memory();
    let scale = Scale(resident());
    let mut left = Vec::new();

    // The first content comes from one thread, as that of a commit does, and
    // what replaces it from others. 0: pages.
    let lengths = [512, 1, 64, 3, 0, 128, 17, 512, 0, 1, 40, 200, 2];
    for (round, blocks) in lengths.into_iter().enumerate() {
        let segment = |i: usize| {
            let blocks = if i % 7 == 0 { 1 } else { blocks };
            Cached::from(vec![i as u8; blocks * BLOCK_SIZE])
        };
        let (each, load): (_, &(dyn Fn(usize) -> Cached + Sync)) = match blocks {
            0 => (page_bytes, &page),
            _ => ((blocks * 6 + 1) * BLOCK_SIZE / 7, &segment),
        };
        let threads = if round == 0 { 1 } else { 4 };
        let entries = CACHE * 11 / 10 / each;
        left.extend(fill(&cache, round, entries, threads, load));
        assert!(cache.stats().bytes as usize > CACHE * 9 / 10);
        scale.check(&format!("{round}: {blocks} blocks each"), CACHE);
    }

    // Every second small entry is used all the time, so only the others go.
    let small = CACHE / (BLOCK_SIZE + 200);
    left.extend(fill(&cache, 100, small, 1, &|_| {
        Cached::from(vec![1; BLOCK_SIZE])
    }));
    for i in (0..small).step_by(2) {
        cache.get(&key(100, i));
    }
    left.extend(fill(&cache, 101, CACHE / 2 / (2 * MB), 1, &|_| {
        Cached::from(vec![2; 2 * MB])
    }));
    scale.check("every second one stays", CACHE);

    // Unsaved data, each time of other volumes and from other threads.
    for (volumes, blocks) in [(1, 65536), (128, 512), (1, 65536), (256, 1), (16, 4096)] {
        let devices: Vec<SegmentDevice> = (0..volumes)
            .map(|i| {
                let id = VolumeId([i as u8; 16]);
                let m = Manifest::genesis(id, "n", LIMIT);
                let keys = VolumeKeys::new("r", id).unwrap();
                let bucket = Arc::new(Nowhere);
                let d = SegmentDevice::for_manifest(bucket, keys, &m, LIMIT).unwrap();
                d.set_cache(Arc::clone(&cache));
                d
            })
            .collect();
        std::thread::scope(|s| {
            for d in &devices {
                s.spawn(|| {
                    for n in 0..blocks as u64 {
                        d.write_block(n, &[n as u8; BLOCK_SIZE]).unwrap();
                    }
                });
            }
        });
        let what = format!("{volumes} volumes with {blocks} unsaved blocks");
        scale.check(&what, CACHE + UNSAVED);
        for d in &devices {
            d.seal_below(1 << 20).unwrap();
            d.sync().unwrap();
        }
        scale.check(&format!("{what}, uploaded"), CACHE + UNSAVED);
    }
    drop(left);
}
