//! Object volumes on the sparse in-memory store: it behaves as the plain one
//! does under everything a volume does, damage is still found, and a volume
//! with many extents takes little memory.
//!
//! How long a large one takes to build is measured by hand:
//!
//! ```text
//! CHURNFS_SPARSE_EXTENTS=10000000 cargo test --release -p churnfs-object \
//!     --test sparse_volume -- --ignored --nocapture
//! ```
//!
//! In December 2026, on a laptop: 10 million extents in 2 minutes and 2 GB of
//! memory, 100 million in 19 minutes and 5.3 GB. They had one block each, and
//! now up to four. The numbers below and in the variable still count blocks.
//!
//! For the peak memory, run the test program itself under `/usr/bin/time -l`
//! (macOS) or `/usr/bin/time -v` (Linux).

mod table_common;

use std::fmt::Display;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_core::{Block, BLOCK_SIZE};
use churnfs_object::keys::test_id;
use churnfs_object::segment::{decode_segment, encode_segment};
use churnfs_object::segtable::Location;
use churnfs_object::sparse_mem::{fill_block, generated, SparseMemStore};
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, CreateError, ETag, Fetched,
    GcPolicy, MemObjectStore, ObjectMeta, ObjectVolume, ReplaceError, SegmentDevice, VolumeKeys,
};
use table_common::Table;

/// Blocks in use a volume may have; more than any test here writes.
const SIZE: u64 = 1 << 31;
/// Blocks per write: 1 MiB.
const WRITE: u64 = 256;
/// Blocks per file: 256 MiB.
const FILE: u64 = 1 << 16;

/// The seed of a file's block, so that a test can say what it must hold.
fn seed(file: u64, block: u64) -> u64 {
    (file + 1) << 32 | block
}

struct Built {
    fs: Fs,
    volume: Arc<ObjectVolume>,
    /// File `i` holds the blocks of `seed(i, _)`.
    files: Vec<u64>,
    write_time: Duration,
    commit_time: Duration,
}

/// A volume `r/v` with `extents` blocks of file data, in files written from
/// start to end, with a commit every `per_txg` blocks. Both are
/// multiples of [`WRITE`].
fn build(store: &Arc<SparseMemStore>, extents: u64, per_txg: u64) -> Built {
    assert!(extents % WRITE == 0 && per_txg % WRITE == 0);
    let (fs, volume) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    // The cache holds real blocks: 32 MiB of them are enough here.
    volume.device().set_cache_segments(16);
    // Many commits in a short time: do not keep each one's manifest. No
    // compaction: it would read objects beside the measured work.
    volume.set_gc_policy(GcPolicy {
        manifest_min_age: Duration::ZERO,
        orphan_scan_interval: Duration::from_secs(5),
        compact_live_percent: 0,
        ..GcPolicy::default()
    });
    let mut b = Built {
        fs,
        volume,
        files: Vec::new(),
        write_time: Duration::ZERO,
        commit_time: Duration::ZERO,
    };
    for done in (0..extents).step_by(WRITE as usize) {
        let (file, block) = (done / FILE, done % FILE);
        let data = generated(seed(file, block), WRITE as usize);
        let t = Instant::now();
        if block == 0 {
            let name = format!("f{file}");
            let ino = b.fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0);
            b.files.push(ino.unwrap());
        }
        let ino = b.files[file as usize];
        b.fs.write(ino, block * BLOCK_SIZE as u64, &data).unwrap();
        b.write_time += t.elapsed();
        if (done + WRITE) % per_txg == 0 || done + WRITE == extents {
            let t = Instant::now();
            b.fs.commit().unwrap();
            b.commit_time += t.elapsed();
        }
    }
    b.volume.wait_gc();
    b
}

/// Read `n` blocks from all over the volume and compare them.
fn check_blocks(fs: &Fs, files: &[u64], extents: u64, n: u64) {
    let mut want: Block = [0; BLOCK_SIZE];
    for i in 0..n {
        // Multiples of a large odd number visit the extents in a mixed order.
        let at = i.wrapping_mul(0x9e37_79b9_7f4a_7c15) % extents;
        let (file, block) = (at / FILE, at % FILE);
        let offset = block * BLOCK_SIZE as u64;
        let got = fs.read(files[file as usize], offset, BLOCK_SIZE).unwrap();
        fill_block(seed(file, block), &mut want);
        assert!(got == want, "file {file} block {block}");
    }
}

/// Two sizes, reopened and read back. The bytes the store needs per block must
/// not grow with the volume, but for one thing: each commit, of 4,096 blocks
/// here, stores the nodes on the way to the last extents again. That is one byte
/// per block for each level, if they are full. It was 1.0 in all, of 10.2.
#[test]
fn stored_bytes_per_extent_do_not_grow() {
    let mut per_extent = Vec::new();
    for extents in [4 * 1024, 48 * 1024] {
        let store = Arc::new(SparseMemStore::new());
        let b = build(&store, extents, 4 * 1024);
        assert!(store.logical_bytes() > extents * BLOCK_SIZE as u64);
        per_extent.push(store.stored_bytes() as f64 / extents as f64);
        let files = b.files;
        drop(b.fs);
        let (fs, _) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
        check_blocks(&fs, &files, extents, 1000);
    }
    println!("stored bytes per block: {per_extent:?}");
    assert!(per_extent[0] < 25.0, "{per_extent:?}");
    assert!(per_extent[1] < per_extent[0] + 2.0, "{per_extent:?}");
}

/// Not a check but a measurement, see the top of this file.
#[test]
#[ignore]
fn measure_a_large_volume() {
    let extents = std::env::var("CHURNFS_SPARSE_EXTENTS")
        .map_or(1_000_000, |n| n.parse::<u64>().expect("a number"))
        .next_multiple_of(WRITE);
    let store = Arc::new(SparseMemStore::new());
    let t = Instant::now();
    let b = build(&store, extents, 64 * 1024);
    let total = t.elapsed();
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let manifest = b.volume.last_manifest().encode().len();
    println!("extents            {extents}");
    println!("build              {total:.1?}");
    println!("  in writes        {:.1?}", b.write_time);
    println!("  in commits       {:.1?}", b.commit_time);
    let rate = extents as f64 / total.as_secs_f64();
    println!("extents per second {rate:.0}");
    println!("logical bytes      {}", store.logical_bytes());
    println!("stored bytes       {}", store.stored_bytes());
    println!("objects            {}", store.object_count());
    let segments = store.list_after(&keys.seg_root(), None).unwrap().len();
    println!("segments           {segments}");
    println!("newest manifest    {manifest} bytes");
    let files = b.files;
    drop((b.fs, b.volume));
    let t = Instant::now();
    let (fs, volume) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    println!("open               {:.1?}", t.elapsed());
    volume.device().set_cache_segments(16);
    let t = Instant::now();
    check_blocks(&fs, &files, extents, 1000);
    println!("1,000 cold reads   {:.1?}", t.elapsed());
}

/// Sends every call to both in-memory stores and compares the answers.
#[derive(Default)]
struct Both {
    plain: MemObjectStore,
    sparse: SparseMemStore,
    /// Held during a call, so that both stores see the same order of calls.
    /// Collects differences: a panic in a GC thread would go unnoticed.
    differences: Mutex<Vec<String>>,
}

impl Both {
    fn call<T: PartialEq, E: Display>(
        &self,
        what: &str,
        f: impl Fn(&dyn Bucket) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut differences = self.differences.lock().unwrap();
        let (a, b) = (f(&self.plain), f(&self.sparse));
        let same = match (&a, &b) {
            (Ok(a), Ok(b)) => a == b,
            (Err(a), Err(b)) => a.to_string() == b.to_string(),
            _ => false,
        };
        if !same {
            differences.push(what.to_string());
        }
        b
    }
}

impl Bucket for Both {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.call(&format!("put_create {key}"), |b| {
            b.put_create(key, data.clone())
        })
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.call(&format!("get {key}"), |b| b.get(key))
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.call(&format!("get_range {key} {start}+{len}"), |b| {
            b.get_range(key, start, len)
        })
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.call(&format!("list_after {dir}"), |b| b.list_after(dir, after))
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.call(&format!("delete {key}"), |b| b.delete(key))
    }
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.call(&format!("put {key}"), |b| b.put(key, data.clone()))
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.call(&format!("head {key}"), |b| b.head(key))
    }
    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        self.call(&format!("list_meta {dir}"), |b| b.list_meta(dir, after))
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.call(&format!("get_if_changed {key}"), |b| {
            b.get_if_changed(key, known)
        })
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.call(&format!("put_create_etag {key}"), |b| {
            b.put_create_etag(key, data.clone())
        })
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.call(&format!("put_etag {key}"), |b| {
            b.put_etag(key, data.clone())
        })
    }
    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        self.call(&format!("put_if_match {key}"), |b| {
            b.put_if_match(key, data.clone(), expected)
        })
    }
}

fn settle(fs: &mut Fs, volume: &ObjectVolume) {
    for _ in 0..12 {
        fs.commit().unwrap();
        volume.wait_gc();
    }
}

/// One volume on both stores at once: every read during its life, and every
/// object at the end, is the same byte for byte.
#[test]
fn a_volume_is_the_same_on_both_stores() {
    const BLOCKS: usize = 1024;
    let both = Arc::new(Both::default());
    let (mut fs, volume) = create_volume(both.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    volume.device().set_cache_segments(2); // read much from the store
    let compacting = GcPolicy {
        compact_live_percent: 60,
        ..GcPolicy::eager()
    };
    volume.set_gc_policy(compacting.clone());

    // Two files of generated data and one of other data, chunk by chunk, so
    // that deleting one leaves every segment partly used.
    let mut other = generated(1 << 50, BLOCKS);
    other.iter_mut().step_by(1000).for_each(|b| *b ^= 1);
    let mut files: Vec<(u64, Vec<u8>)> = [generated(seed(0, 0), BLOCKS), other]
        .into_iter()
        .chain([generated(seed(1, 0), BLOCKS)])
        .enumerate()
        .map(|(i, data)| {
            let name = format!("f{i}");
            let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0);
            (ino.unwrap(), data)
        })
        .collect();
    for at in (0..BLOCKS * BLOCK_SIZE).step_by(128 * BLOCK_SIZE) {
        for (ino, data) in &files {
            let chunk = &data[at..at + 128 * BLOCK_SIZE];
            fs.write(*ino, at as u64, chunk).unwrap();
        }
        fs.commit().unwrap();
    }

    let before = files[0].1.clone();
    let snap = fs.snapshot_create(b"s").unwrap();
    // Overwrite across a block boundary, cut the end off, delete a file.
    files[0].1[5000..15_000].fill(0xAB);
    fs.write(files[0].0, 5000, &[0xAB; 10_000]).unwrap();
    files[1].1.truncate(700 * BLOCK_SIZE + 1);
    fs.truncate(files[1].0, files[1].1.len() as u64).unwrap();
    fs.unlink(ROOT_INO, b"f2").unwrap();
    files.pop();
    settle(&mut fs, &volume);
    let old = fs.snapshot_read(snap, files[0].0, 0, before.len()).unwrap();
    assert!(old == before);
    fs.snapshot_delete(snap).unwrap();
    settle(&mut fs, &volume);
    volume.compact().unwrap();
    settle(&mut fs, &volume);
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let table = Table::read(both.as_ref(), &keys, &volume.last_manifest());
    assert!(!table.moved().is_empty(), "nothing was compacted");
    fs.check().unwrap();
    drop((fs, volume));

    let (mut fs, volume) = open_volume(both.clone(), "r", test_id("v"), "n2").unwrap();
    volume.device().set_cache_segments(2);
    volume.set_gc_policy(compacting);
    files[1].1.extend(generated(seed(9, 0), 10));
    let end = files[1].1.len() - 10 * BLOCK_SIZE;
    fs.write(files[1].0, end as u64, &files[1].1[end..])
        .unwrap();
    settle(&mut fs, &volume);
    drop((fs, volume));

    assert_eq!(*both.differences.lock().unwrap(), Vec::<String>::new());
    let keys = both.plain.object_keys();
    assert_eq!(both.sparse.object_keys(), keys);
    for key in &keys {
        let same = both.plain.get(key).unwrap() == both.sparse.get(key).unwrap();
        assert!(same, "{key}");
    }
    let (fs, _) = open_volume_read_only(both.clone(), "r", test_id("v"), None).unwrap();
    fs.check().unwrap();
    for (ino, data) in &files {
        assert!(&fs.read(*ino, 0, data.len()).unwrap() == data);
    }
}

/// The store returns damaged data as it is, so both checksums find it: the
/// segment's, and the extent's if the segment's was made to fit.
#[test]
fn a_damaged_block_is_found() {
    let store = Arc::new(SparseMemStore::new());
    let b = build(&store, WRITE, WRITE);
    let ino = b.files[0];
    let m = b.volume.last_manifest();
    let blk = b.fs.debug_extent_blocks(ino).unwrap()[100];
    drop((b.fs, b.volume));
    let segno = blk / 512;
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let dev = SegmentDevice::read_only(store.clone(), keys.clone(), &m).unwrap();
    let place = m.table.locate(&dev, segno).unwrap().unwrap();
    let key = keys.location(segno, &place);
    let good = store.get(&key).unwrap().unwrap();
    let (from, len) = match place {
        Location::Pack { offset, len, .. } => (offset as usize, len as usize),
        Location::Own { .. } => (0, good.len()),
    };
    let (part, at) = (from..from + len, (blk % 512) as usize * BLOCK_SIZE);
    let read = || -> Result<Vec<u8>, FsError> {
        let (fs, _) = open_volume_read_only(store.clone(), "r", test_id("v"), None)?;
        fs.read(ino, 100 * BLOCK_SIZE as u64, BLOCK_SIZE)
    };
    assert!(read().unwrap() == generated(seed(0, 100), 1));

    let mut bad = good.clone();
    bad[from + at + 3000] ^= 1;
    store.put(&key, bad.clone()).unwrap();
    let e = read().unwrap_err();
    println!("{e:?}");
    assert!(!matches!(e, FsError::Corrupt(_)), "{e:?}");

    let mut blocks = decode_segment(&good[part.clone()], segno, None).unwrap();
    blocks[at + 3000] ^= 1;
    bad[part].copy_from_slice(&encode_segment(segno, 1, &blocks));
    store.put(&key, bad).unwrap();
    let e = read().unwrap_err();
    assert!(matches!(e, FsError::Corrupt(_)), "{e:?}");

    store.put(&key, good).unwrap();
    assert!(read().unwrap() == generated(seed(0, 100), 1));
}
