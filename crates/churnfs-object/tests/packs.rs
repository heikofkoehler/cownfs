//! Packs: short segments of one commit in one object. What is sent and read,
//! retries and crashes, and when a pack may be deleted.

mod table_common;

use std::collections::BTreeSet;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use churnfs_core::block::BlockDevice;
use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_object::gc::{audit_segments, delete_orphans};
use churnfs_object::keys::test_id;
use churnfs_object::pins::{remove_pin, write_pin};
use churnfs_object::segment::TRAILER_LEN;
use churnfs_object::segtable::{Location, ObjectName};
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, BucketOp, CreateError, ETag, Fault,
    FaultBucket, Fetched, GcPolicy, ManifestLog, MemObjectStore, ObjectMeta, ObjectVolume,
    SegmentDevice, VolumeKeys,
};
use table_common::Table;

const SIZE: u64 = 1 << 24;
const BLOCK: usize = 4096;
const HOUR: Duration = Duration::from_secs(3600);

/// Records all requests: the operation, the key and the bytes of the data.
struct Log {
    inner: Arc<dyn Bucket>,
    calls: Mutex<Vec<(BucketOp, String, usize)>>,
}

impl Log {
    fn new(inner: Arc<dyn Bucket>) -> Arc<Self> {
        let calls = Mutex::default();
        Arc::new(Self { inner, calls })
    }

    fn add(&self, op: BucketOp, key: &str, bytes: usize) {
        self.calls
            .lock()
            .unwrap()
            .push((op, key.to_string(), bytes));
    }

    fn take(&self) -> Vec<(BucketOp, String, usize)> {
        std::mem::take(&mut self.calls.lock().unwrap())
    }

    /// The kinds of the objects that were created since the last time.
    fn created(&self) -> Vec<String> {
        let calls = self.take().into_iter();
        let put = calls.filter(|c| c.0 == BucketOp::PutCreate);
        put.map(|c| kind(&c.1)).collect()
    }
}

/// `seg`, `pack`, `manifest` and so on.
fn kind(key: &str) -> String {
    key.split('/').nth(3).unwrap().to_string()
}

impl Bucket for Log {
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.add(BucketOp::PutCreate, key, data.len());
        self.inner.put_create_etag(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let r = self.inner.get(key)?;
        self.add(BucketOp::Get, key, r.as_ref().map_or(0, |d| d.len()));
        Ok(r)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        let r = self.inner.get_range(key, start, len)?;
        self.add(BucketOp::GetRange, key, r.as_ref().map_or(0, |d| d.len()));
        Ok(r)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.add(BucketOp::List, dir, 0);
        self.inner.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.add(BucketOp::Delete, key, 0);
        self.inner.delete(key)
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.add(BucketOp::Put, key, data.len());
        self.inner.put_etag(key, data)
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.add(BucketOp::Head, key, 0);
        self.inner.head(key)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        let r = self.inner.get_if_changed(key, known)?;
        let len = match &r {
            Fetched::Object { data, .. } => data.len(),
            _ => 0,
        };
        self.add(BucketOp::Get, key, len);
        Ok(r)
    }
    churnfs_object::pass_on!(inner: list_meta put_if_match);
}

/// No housekeeping by itself, and every commit writes its changes to pages.
fn manual() -> GcPolicy {
    GcPolicy {
        orphan_scan_interval: HOUR,
        manifest_min_age: HOUR,
        ..GcPolicy::eager()
    }
}

/// Changes of the table wait, so that a commit sends no pages.
fn no_merges() -> GcPolicy {
    GcPolicy {
        merge_after: HOUR,
        ..manual()
    }
}

fn keys() -> VolumeKeys {
    VolumeKeys::new("r", test_id("v")).unwrap()
}

fn volume(bucket: Arc<dyn Bucket>, policy: GcPolicy) -> (Fs, Arc<ObjectVolume>) {
    let (fs, sink) = create_volume(bucket, "r", test_id("v"), "n1", SIZE).unwrap();
    sink.wait_gc();
    sink.set_gc_policy(policy);
    (fs, sink)
}

fn data(blocks: usize, salt: u8) -> Vec<u8> {
    let block = |i| {
        let mut b = vec![salt; BLOCK];
        b[..8].copy_from_slice(&(i as u64).to_le_bytes());
        b
    };
    (0..blocks).flat_map(block).collect()
}

/// Write file `name`, and end its segments. The first 8 blocks are in one with
/// the nodes of the trees that are new, and the others in the next one.
fn write(fs: &mut Fs, name: &str, blocks: usize, salt: u8) {
    let found = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
    let ino = match found {
        Some((ino, _)) => ino,
        None => fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap(),
    };
    fs.write(ino, 0, &data(blocks, salt)).unwrap();
    fs.debug_close_segment();
}

#[track_caller]
fn assert_file(fs: &Fs, name: &str, blocks: usize, salt: u8) {
    let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().unwrap();
    let found = fs.read(ino, 0, (blocks + 1) * BLOCK).unwrap();
    assert!(found == data(blocks, salt), "{name}");
}

/// Files `a`, `b` and `c` in three segments of one commit.
fn three(fs: &mut Fs) {
    for (i, name) in ["a", "b", "c"].into_iter().enumerate() {
        write(fs, name, 3 + i, 1 + i as u8);
    }
    fs.commit().unwrap();
}

fn assert_three(fs: &Fs) {
    for (i, name) in ["a", "b", "c"].into_iter().enumerate() {
        assert_file(fs, name, 3 + i, 1 + i as u8);
    }
}

fn packs(bucket: &dyn Bucket) -> Vec<String> {
    bucket.list_after(&keys().pack_root(), None).unwrap()
}

/// Commits with a change in each.
fn commits(fs: &mut Fs, sink: &ObjectVolume, n: usize) {
    for _ in 0..n {
        let (ino, _) = fs.lookup(ROOT_INO, b"other").unwrap().unwrap();
        fs.write(ino, 0, &data(1, 9)).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
    }
}

fn table(bucket: &dyn Bucket, sink: &ObjectVolume) -> Table {
    Table::read(bucket, &keys(), &sink.last_manifest())
}

/// Nothing is missing or left over, and all trees are right.
fn assert_clean(bucket: &Arc<dyn Bucket>) {
    let (fs, m) = open_volume_read_only(bucket.clone(), "r", test_id("v"), None).unwrap();
    fs.check().unwrap();
    let a = audit_segments(bucket, &keys(), &m).unwrap();
    assert_eq!((a.missing, a.unreferenced), (vec![], vec![]));
    assert_eq!(a.wrong_packs, [""; 0]);
}

/// The places of all segments of the last manifest.
fn places(bucket: &dyn Bucket, sink: &ObjectVolume) -> Vec<(u64, Location)> {
    let t = table(bucket, sink);
    t.segments.iter().map(|(no, e)| (*no, e.at)).collect()
}

#[test]
fn short_segments_share_an_object() {
    let log = Log::new(Arc::new(MemObjectStore::new()));
    let (mut fs, sink) = volume(log.clone(), no_merges());
    for i in 0..5 {
        write(&mut fs, &format!("f{i}"), 3, i);
    }
    log.take();
    fs.commit().unwrap();
    assert_eq!(log.created(), ["pack", "manifest"]);
    let store: Arc<dyn Bucket> = log.clone();
    let (ro, m) = open_volume_read_only(store.clone(), "r", test_id("v"), None).unwrap();
    (0..5).for_each(|i| assert_file(&ro, &format!("f{i}"), 3, i));
    let packed = places(log.as_ref(), &sink);
    let packed = packed
        .iter()
        .filter(|p| matches!(p.1, Location::Pack { .. }));
    assert_eq!(packed.count(), 5);
    let a = audit_segments(&store, &keys(), &m).unwrap();
    assert_eq!((a.packs, a.live as u64), (1, sink.stats().live_segments));
    assert_eq!((sink.stats().packs, sink.stats().dead_packs), (1, 0));
    assert_clean(&store);
}

#[test]
fn a_small_read_is_small() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = volume(store.clone(), manual());
    for i in 0..3 {
        write(&mut fs, &format!("f{i}"), 40 + i as usize, i);
    }
    fs.commit().unwrap();
    let m = sink.last_manifest();
    let all = places(store.as_ref(), &sink);
    // The second segment of `f1` begins with its ninth block.
    let bytes = 33 * BLOCK + TRAILER_LEN;
    let of_f1 = |at: &Location| matches!(at, Location::Pack { len, .. } if *len as usize == bytes);
    let (segno, at) = *all.iter().find(|(_, at)| of_f1(at)).unwrap();
    let log = Log::new(store);
    let dev = SegmentDevice::read_only(log.clone(), keys(), &m).unwrap();
    dev.set_cache_segments(16);
    let mut block = [0; BLOCK];
    dev.read_block(segno * 512 + 5, &mut block).unwrap();
    assert!(block[..] == data(41, 1)[13 * BLOCK..14 * BLOCK]);
    let mut calls = log.take();
    calls.retain(|(_, key, _)| kind(key) != "page");
    let want = (BucketOp::GetRange, keys().location(segno, &at), bytes);
    assert_eq!(calls, [want]);
    // The rest of that segment is there now, and nothing of the others.
    dev.read_block(segno * 512 + 6, &mut block).unwrap();
    assert_eq!(log.take(), []);
    dev.read_block((segno + 1) * 512, &mut block).unwrap();
    assert_eq!(log.take().len(), 1);
}

/// A commit with one short segment is what it was without packs. Of several,
/// those go together that have no more blocks than a full one.
#[test]
fn one_short_segment_stays_alone() {
    let log = Log::new(Arc::new(MemObjectStore::new()));
    let (mut fs, _sink) = volume(log.clone(), no_merges());
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    // Up to 8 blocks of data are in the segment of the tree nodes.
    for i in 0..3 {
        fs.write(f, 0, &data(1 + 7 * (i % 2), i as u8)).unwrap();
        log.take();
        fs.commit().unwrap();
        assert_eq!(log.created(), ["seg", "manifest"]);
    }
    let created = |fs: &mut Fs| {
        log.take();
        fs.commit().unwrap();
        let mut created = log.take();
        created.retain(|c| c.0 == BucketOp::PutCreate);
        assert!(created.iter().all(|c| c.2 <= 513 * BLOCK));
        let mut kinds: Vec<String> = created.iter().map(|c| kind(&c.1)).collect();
        kinds.sort();
        kinds
    };
    // 504 blocks, and 8 with at least one tree node.
    write(&mut fs, "long", 512, 1);
    assert_eq!(created(&mut fs), ["manifest", "seg", "seg"]);
    // A full segment, and what is left of both.
    write(&mut fs, "longer", 600, 2);
    assert_eq!(created(&mut fs), ["manifest", "pack", "seg"]);
    // Only the 242 blocks of `s2` do not fit with the others.
    let sizes = [200, 150, 250, 100];
    for (i, n) in sizes.into_iter().enumerate() {
        write(&mut fs, &format!("s{i}"), n, i as u8);
    }
    assert_eq!(created(&mut fs), ["manifest", "pack", "seg"]);
    let (ro, _) = open_volume_read_only(log.clone(), "r", test_id("v"), None).unwrap();
    for (i, n) in sizes.into_iter().enumerate() {
        assert_file(&ro, &format!("s{i}"), n, i as u8);
    }
    assert_file(&ro, "long", 512, 1);
    assert_file(&ro, "longer", 600, 2);
    assert_clean(&(log as Arc<dyn Bucket>));
}

/// The compaction reads the index of a pack, and then what is left in it.
#[test]
fn a_pack_of_garbage_is_not_read_whole() {
    let log = Log::new(Arc::new(MemObjectStore::new()));
    let (mut fs, sink) = volume(log.clone(), manual());
    (0..40).for_each(|i| write(&mut fs, &format!("f{i}"), 8, i));
    fs.commit().unwrap();
    let [pack] = &packs(log.as_ref())[..] else {
        panic!("not one pack")
    };
    (1..40).for_each(|i| write(&mut fs, &format!("f{i}"), 8, 100 + i));
    for _ in 0..4 {
        fs.mark_txg_dirty();
        fs.commit().unwrap();
        sink.wait_gc();
    }
    let store: Arc<dyn Bucket> = log.clone();
    let size = store.get(pack).unwrap().unwrap().len();
    assert!(size > 40 * 8 * BLOCK);
    log.take();
    sink.set_gc_policy(GcPolicy {
        compact_live_percent: 50,
        ..manual()
    });
    assert!(sink.compact().unwrap() >= 1);
    let calls = log.take();
    let of_pack = || calls.iter().filter(|c| c.1 == *pack);
    assert_eq!(
        of_pack().filter(|c| c.2 == 32 << 10).count(),
        1,
        "{calls:?}"
    );
    let bytes: usize = of_pack().map(|c| c.2).sum();
    assert!(bytes < size / 4, "{bytes} of {size} bytes");
    for _ in 0..6 {
        fs.mark_txg_dirty();
        fs.commit().unwrap();
        sink.wait_gc();
    }
    assert_eq!(packs(log.as_ref()).iter().filter(|k| *k == pack).count(), 0);
    assert_file(&fs, "f0", 8, 0);
    (1..40).for_each(|i| assert_file(&fs, &format!("f{i}"), 8, 100 + i));
    assert_clean(&store);
}

/// Whatever becomes of a request, the next try sends the same objects, and
/// reads find all blocks meanwhile.
#[test]
fn a_retry_sends_the_same_packs() {
    for (part, nth) in [("/pack/", 1), ("/pack/", 2), ("/manifest/", 1)] {
        for fault in [Fault::Before, Fault::Broken, Fault::After] {
            for read_back in [false, true] {
                let what = format!("{part} {nth} {fault:?} {read_back}");
                let log = Log::new(Arc::new(MemObjectStore::new()));
                let net = Arc::new(FaultBucket::new(log.clone()));
                let (mut fs, sink) = volume(net.clone(), no_merges());
                // Too much for one pack.
                let sizes = 65..75;
                for (i, n) in sizes.clone().enumerate() {
                    write(&mut fs, &format!("f{i}"), n, i as u8);
                }
                log.take();
                net.fail_nth(BucketOp::PutCreate, part, nth, fault);
                if !read_back {
                    net.fail_nth(BucketOp::Get, part, 1, Fault::Before);
                }
                let first = fs.commit();
                assert!(first.is_err() || fault == Fault::After, "{what}");
                // Nothing of it is in the cache.
                sink.device().set_cache_segments(0);
                for (i, n) in sizes.clone().enumerate() {
                    assert_file(&fs, &format!("f{i}"), n, i as u8);
                }
                net.heal();
                // More work, which must not get into the packs of that commit.
                write(&mut fs, "later", 2, 7);
                fs.commit().unwrap();
                fs.commit().unwrap();
                sink.wait_gc();
                let created = log.take();
                let created = created.iter().filter(|c| c.0 == BucketOp::PutCreate);
                let names: BTreeSet<&String> = (created.map(|c| &c.1))
                    .filter(|k| kind(k) == "pack")
                    .collect();
                let store: Arc<dyn Bucket> = log.clone();
                assert_eq!(
                    packs(log.as_ref()),
                    names.into_iter().cloned().collect::<Vec<_>>()
                );
                let (ro, _) =
                    open_volume_read_only(store.clone(), "r", test_id("v"), None).unwrap();
                for (i, n) in sizes.enumerate() {
                    assert_file(&ro, &format!("f{i}"), n, i as u8);
                }
                assert_file(&ro, "later", 2, 7);
                assert_clean(&store);
                assert!(!sink.is_fenced(), "{what}");
            }
        }
    }
}

/// A request that reaches the store twice, and a pack with other bytes under
/// the same name.
#[test]
fn a_pack_is_written_once() {
    struct Twice(Arc<dyn Bucket>);
    impl Bucket for Twice {
        fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
            if kind(key) == "pack" {
                self.0.put_create_etag(key, data.clone())?;
            }
            self.0.put_create_etag(key, data)
        }
        churnfs_object::pass_on!(
            0: get get_range list_after delete head list_meta get_if_changed put_etag put_if_match
        );
    }
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = volume(Arc::new(Twice(store.clone())), manual());
    three(&mut fs);
    assert_eq!(packs(store.as_ref()).len(), 1);
    assert_clean(&store);

    let taken = ObjectName {
        epoch: 1,
        gen: sink.last_manifest().generation + 1,
        n: 1,
    };
    store.put_create(&keys().pack(&taken), vec![1]).unwrap();
    write(&mut fs, "d", 2, 9);
    write(&mut fs, "e", 2, 9);
    let e = fs.commit().unwrap_err().to_string();
    assert!(e.contains("another object already exists"), "{e}");
    assert_file(&fs, "e", 2, 9);
}

/// The owner dies between the pack and the manifest. The next one deletes the
/// pack, and one that arrives later still.
#[test]
fn a_crash_after_the_upload() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let net = Arc::new(FaultBucket::new(store.clone()));
    let (mut fs, sink) = volume(net.clone(), manual());
    three(&mut fs);
    let kept = packs(store.as_ref());
    write(&mut fs, "lost", 2, 9);
    write(&mut fs, "lost too", 2, 9);
    net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::Before);
    net.fail_nth(BucketOp::Get, "/manifest/", 1, Fault::Before);
    fs.commit().unwrap_err();
    net.set_down(true);
    let last = sink.last_manifest();
    drop((fs, sink));
    assert_eq!(packs(store.as_ref()).len(), 2);

    let (mut fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    sink.wait_gc();
    sink.set_gc_policy(GcPolicy {
        settle_delay: HOUR,
        ..manual()
    });
    assert!(fs.lookup(ROOT_INO, b"lost").unwrap().is_none());
    assert!(sink.sweep_orphans().unwrap() >= 1);
    assert_eq!(packs(store.as_ref()), kept);
    let late = ObjectName {
        epoch: last.epoch as u32,
        gen: last.generation + 1,
        n: 7,
    };
    store.put_create(&keys().pack(&late), vec![1]).unwrap();
    assert_eq!(sink.sweep_orphans().unwrap(), 0, "not yet");
    sink.set_gc_policy(manual());
    assert_eq!(sink.sweep_orphans().unwrap(), 1);
    assert_eq!(packs(store.as_ref()), kept);
    // Its own names do not meet those of the epoch before.
    write(&mut fs, "d", 2, 4);
    write(&mut fs, "e", 2, 4);
    fs.commit().unwrap();
    assert_eq!(packs(store.as_ref()).len(), 2);
    assert_three(&fs);
    assert_clean(&store);
}

/// `fsck --delete-orphans` finds the packs of older epochs that no manifest
/// names, and no others.
#[test]
fn orphans_are_found_on_demand() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = volume(store.clone(), manual());
    three(&mut fs);
    let epoch = sink.last_manifest().epoch as u32;
    drop((fs, sink));
    let (mut fs, _sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    write(&mut fs, "d", 2, 4);
    write(&mut fs, "e", 2, 4);
    fs.commit().unwrap();
    let kept = packs(store.as_ref());
    assert_eq!(kept.len(), 2);
    let name = |epoch| ObjectName {
        epoch,
        gen: 1,
        n: 9,
    };
    let (old, own) = (keys().pack(&name(epoch)), keys().pack(&name(epoch + 1)));
    for k in [&old, &own] {
        store.put_create(k, vec![1]).unwrap();
    }
    let log = ManifestLog::in_bucket(store.clone(), &keys());
    let mut seen = Vec::new();
    let report = |k: &str| seen.push(k.to_string());
    delete_orphans(&store, &log, &keys(), Duration::ZERO, report).unwrap();
    assert_eq!(seen, [old]);
    store.delete(&own).unwrap();
    assert_eq!(packs(store.as_ref()), kept);
    assert_three(&fs);
    assert_clean(&store);
}

/// A pack goes when its last segment is dead, and then after the delay, the
/// generations and the pins. Its record goes with a later commit.
#[test]
fn a_pack_goes_with_its_last_segment() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = volume(store.clone(), manual());
    write(&mut fs, "other", 1, 9);
    fs.commit().unwrap();
    three(&mut fs);
    let pack = packs(store.as_ref()).pop().unwrap();
    let there = || store.get(&pack).unwrap().is_some();
    let gen = sink.last_manifest().generation;
    write_pin(store.as_ref(), &keys(), "reader", gen, HOUR).unwrap();
    let reader = open_volume_read_only(store.clone(), "r", test_id("v"), Some(gen)).unwrap();

    for name in ["a", "b"] {
        fs.unlink(ROOT_INO, name.as_bytes()).unwrap();
    }
    commits(&mut fs, &sink, 8);
    assert!(there());
    sink.device().set_cache_segments(0);
    assert_file(&fs, "c", 5, 3);
    let of_pack = |sink: &ObjectVolume| {
        let t = table(store.as_ref(), sink);
        let found = t.packs.values().find(|p| keys().pack(&p.name) == pack);
        found.map(|p| (p.segments, p.dead))
    };
    assert_eq!(of_pack(&sink), Some((1, None)));

    fs.unlink(ROOT_INO, b"c").unwrap();
    commits(&mut fs, &sink, 8);
    let Some((0, Some(_))) = of_pack(&sink) else {
        panic!("{:?}", of_pack(&sink))
    };
    assert!(sink.stats().dead_packs > 0);
    assert!(there(), "the reader needs it");
    assert_three(&reader.0);
    // The pin goes, but not the delay, or the generations.
    remove_pin(store.as_ref(), &keys(), "reader").unwrap();
    for policy in [
        GcPolicy {
            min_delay: HOUR,
            ..manual()
        },
        GcPolicy {
            min_generations: 1000,
            ..manual()
        },
    ] {
        sink.set_gc_policy(policy);
        commits(&mut fs, &sink, 2);
        sink.collect();
        assert!(there());
    }
    sink.set_gc_policy(manual());
    sink.collect();
    assert!(!there());
    assert_eq!(sink.stats().dead_packs, 0);
    assert!(of_pack(&sink).is_some());
    commits(&mut fs, &sink, 3);
    assert_eq!(of_pack(&sink), None);
    assert_clean(&store);
}

/// Each pack waits for its own delay, also if an older one is due.
#[test]
fn the_delay_counts_for_each_pack() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = volume(store.clone(), manual());
    let delay = Duration::from_secs(4);
    let policy = |min_generations| GcPolicy {
        min_delay: delay,
        min_generations,
        ..manual()
    };
    // Nothing is deleted before both are dead.
    sink.set_gc_policy(policy(1000));
    write(&mut fs, "other", 1, 9);
    fs.commit().unwrap();
    for names in [["a", "b"], ["c", "d"]] {
        names.iter().for_each(|name| write(&mut fs, name, 1, 1));
        fs.commit().unwrap();
    }
    let [old, young] = &packs(store.as_ref())[..] else {
        panic!("{:?}", packs(store.as_ref()))
    };
    let there = |k: &String| store.get(k).unwrap().is_some();
    let mut remove = |names: [&str; 2]| {
        for name in names {
            fs.unlink(ROOT_INO, name.as_bytes()).unwrap();
        }
        commits(&mut fs, &sink, 5);
    };
    remove(["a", "b"]);
    std::thread::sleep(delay + Duration::from_secs(1));
    let since = Instant::now();
    remove(["c", "d"]);
    sink.set_gc_policy(policy(2));
    sink.collect();
    let in_time = since.elapsed() < delay - Duration::from_secs(1);
    assert!(!there(old));
    assert!(there(young) || !in_time);
    std::thread::sleep(delay + Duration::from_secs(1));
    sink.collect();
    assert!(!there(young));
}

/// The delete fails or its reply is lost, or the owner ends before a commit
/// drops the record: the pack is deleted once more.
#[test]
fn a_failed_delete_is_repeated() {
    for fault in [Some(Fault::Before), Some(Fault::After), None] {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let net = Arc::new(FaultBucket::new(store.clone()));
        let (mut fs, sink) = volume(net.clone(), manual());
        write(&mut fs, "other", 1, 9);
        three(&mut fs);
        sink.set_gc_policy(GcPolicy {
            min_delay: HOUR,
            ..manual()
        });
        ["a", "b", "c", "other"].iter().for_each(|name| {
            fs.unlink(ROOT_INO, name.as_bytes()).unwrap();
        });
        write(&mut fs, "other", 1, 9);
        commits(&mut fs, &sink, 6);
        let pack = packs(store.as_ref()).remove(0);
        let recorded = |sink: &ObjectVolume| {
            let t = table(store.as_ref(), sink);
            let mut all = t.packs.values();
            all.any(|p| keys().pack(&p.name) == pack)
        };
        let gone = || store.get(&pack).unwrap().is_none();
        assert!(!gone() && recorded(&sink));
        sink.set_gc_policy(manual());
        if let Some(fault) = fault {
            net.fail_nth(BucketOp::DeleteMany, "/pack/", 1, fault);
            sink.collect();
            assert_eq!(gone(), fault == Fault::After);
            assert!(sink.stats().dead_packs > 0, "not known to be deleted");
            commits(&mut fs, &sink, 1);
        }
        sink.collect();
        assert!(gone() && sink.stats().dead_packs == 0);
        // The record is there without the object.
        drop((fs, sink));
        let (mut fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
        sink.set_gc_policy(manual());
        commits(&mut fs, &sink, 8);
        assert!(!recorded(&sink));
        assert_eq!(sink.stats().gc_errors, [0; 5]);
        assert_clean(&store);
    }
}

/// Blocks that only a snapshot has keep their pack.
#[test]
fn a_snapshot_keeps_a_pack() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = volume(store.clone(), manual());
    write(&mut fs, "other", 1, 9);
    fs.commit().unwrap();
    three(&mut fs);
    let pack = packs(store.as_ref()).remove(0);
    let snap = fs.snapshot_create(b"s").unwrap();
    for name in ["a", "b", "c"] {
        fs.unlink(ROOT_INO, name.as_bytes()).unwrap();
    }
    commits(&mut fs, &sink, 8);
    assert!(store.get(&pack).unwrap().is_some());
    sink.device().set_cache_segments(0);
    assert_clean(&store);
    fs.snapshot_delete(snap).unwrap();
    commits(&mut fs, &sink, 8);
    assert!(store.get(&pack).unwrap().is_none());
    assert_clean(&store);
}

/// Reads without a cache, while commits make packs and the collector deletes
/// them without any delay: no read misses a block.
#[test]
fn a_reader_during_the_switch() {
    let (_, sink) = read_during_switches(manual());
    assert!(sink.stats().packs < 20, "{} packs", sink.stats().packs);
}

/// Likewise, while the compaction moves segments all the time.
#[test]
fn a_reader_while_segments_are_moved() {
    let (store, sink) = read_during_switches(GcPolicy {
        compact_live_percent: 90,
        compact_after: 0,
        merge_objects: 4,
        ..manual()
    });
    assert!(!table(store.as_ref(), &sink).moved().is_empty());
}

type Volume = (Arc<dyn Bucket>, Arc<ObjectVolume>);

fn read_during_switches(policy: GcPolicy) -> Volume {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = volume(store.clone(), policy);
    sink.device().set_cache_segments(0);
    let dev = Arc::clone(sink.device());
    // Blocks that live through the next commits, with their content.
    let known: Arc<RwLock<Vec<(u64, Vec<u8>)>>> = Arc::default();
    let stop = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (dev, known, stop) = (dev.clone(), known.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut reads = 0u64;
                while !stop.load(SeqCst) {
                    // As the file system does it: whoever removes a file
                    // waits for its readers.
                    let known = known.read().unwrap();
                    let Some((block, want)) = known.get(reads as usize % known.len().max(1)) else {
                        continue;
                    };
                    let mut buf = [0; BLOCK];
                    dev.read_block(*block, &mut buf).unwrap();
                    assert!(buf[..] == want[..], "block {block}");
                    reads += 1;
                }
                reads
            })
        })
        .collect();
    for i in 0..1000u64 {
        let name = format!("f{}", i % 4);
        if i >= 4 {
            fs.unlink(ROOT_INO, name.as_bytes()).unwrap();
        }
        write(&mut fs, "other", 1, 9);
        write(&mut fs, &name, 1, i as u8);
        let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().unwrap();
        let block = fs.debug_extent_blocks(ino).unwrap()[0];
        known.write().unwrap().push((block, data(1, i as u8)));
        fs.commit().unwrap();
        // The file that the next turn removes. Nobody is reading it.
        if i >= 3 {
            known.write().unwrap().remove(0);
        }
    }
    stop.store(true, SeqCst);
    let reads: u64 = readers.into_iter().map(|r| r.join().unwrap()).sum();
    sink.wait_gc();
    println!("{reads} reads");
    assert!(reads > 1000);
    // What the last passes made waits for a commit.
    sink.set_gc_policy(manual());
    for _ in 0..6 {
        fs.commit().unwrap();
        sink.wait_gc();
    }
    assert_clean(&store);
    (store, sink)
}

/// What small synced writes cost, and how many objects they leave. Run with
/// `--ignored --nocapture`.
#[test]
#[ignore = "takes minutes, for its numbers"]
fn costs_of_small_commits() {
    for extra in [0, 3] {
        let log = Log::new(Arc::new(MemObjectStore::new()));
        let (mut fs, sink) = volume(log.clone(), no_merges());
        let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(f, 0, &data(1000, 1)).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
        log.take();
        for i in 0..100u64 {
            for part in 0..=extra {
                fs.write(f, (i * 4 + part) * BLOCK as u64, &data(1, i as u8))
                    .unwrap();
                if part < extra {
                    fs.debug_close_segment();
                }
            }
            fs.commit().unwrap();
        }
        sink.wait_gc();
        let calls = log.take();
        let puts = || calls.iter().filter(|c| c.0 == BucketOp::PutCreate);
        let bytes: usize = puts().map(|c| c.2).sum();
        let data: usize = puts()
            .filter(|c| kind(&c.1) != "manifest")
            .map(|c| c.2)
            .sum();
        println!(
            "{} short segments per commit: {} PUTs, {} bytes, {} without the manifest",
            extra + 1,
            puts().count() as f64 / 100.0,
            bytes / 100,
            data / 100
        );
    }
    for extra in [0, 1] {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, sink) = volume(store.clone(), GcPolicy::default());
        sink.set_gc_policy(GcPolicy {
            min_delay: Duration::ZERO,
            manifest_min_age: Duration::ZERO,
            merge_after: Duration::from_secs(1),
            orphan_scan_interval: Duration::from_secs(1),
            ..GcPolicy::default()
        });
        const COMMITS: u64 = 100_000;
        let mut dir = ROOT_INO;
        for i in 0..COMMITS {
            if i % 1000 == 0 {
                let name = format!("d{i}");
                dir = fs.mkdir(ROOT_INO, name.as_bytes(), 0o755, 0, 0).unwrap();
            }
            let name = format!("f{i}");
            let f = fs.create(dir, name.as_bytes(), 0o644, 0, 0).unwrap();
            fs.write(f, 0, &data(1, i as u8)).unwrap();
            if extra > 0 {
                fs.debug_close_segment();
                fs.write(f, BLOCK as u64, &data(1, i as u8)).unwrap();
            }
            fs.commit().unwrap();
        }
        for _ in 0..20 {
            std::thread::sleep(Duration::from_millis(300));
            sink.collect();
            sink.trim_manifests().unwrap();
            fs.commit().unwrap();
            sink.wait_gc();
        }
        let count = |dir: &str| {
            let dir = format!("{}/{dir}", keys().base());
            store.list_after(&dir, None).unwrap().len()
        };
        let all = ["seg", "pack", "cpack", "page", "manifest"].map(|d| (d, count(d)));
        println!(
            "{COMMITS} commits with {} short segments: {all:?}",
            extra + 1
        );
    }
}
