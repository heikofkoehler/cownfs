//! Branches: volumes that read the blocks of a snapshot from the volume that it
//! is of (`lineage` in the manifest). Random changes in one, with new owners and
//! compaction, are in `snapshot_boundary.rs`.

mod common;

use std::collections::BTreeSet;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use churnfs_core::block::BlockDevice;
use churnfs_core::engine::{Fs, FsError, ROOT_INO, SHORT};
use churnfs_core::health::missing_object;
use churnfs_core::store::StoreError;
use churnfs_object::keys::test_id;
use churnfs_object::segment::encode_segment;
use churnfs_object::segtable::{
    Change, Entry, Kind, Live, Location, Page, PageRef, PageSource, Stamp, TableError, TableRoot,
};
use churnfs_object::{
    acquire_volume, create_volume, debug_create_branch, debug_origins, force_volume, open_replica,
    open_volume, open_volume_as, open_volume_read_only, Ancestor, Bucket, BucketOp, CreateError,
    ETag, Fault, FaultBucket, Fetched, GcPolicy, Lineage, LivenessPolicy, Manifest, ManifestLog,
    MemObjectStore, NodeLease, ObjectMeta, ObjectVolume, ReplaceError, SegmentCache, SegmentDevice,
    VolumeKeys,
};
use common::live_map::assert_live_map;
use common::on_each_store;

const B: usize = 4096;
const SIZE: u64 = 1 << 20;

type Open = (Fs, Arc<ObjectVolume>);
type Store = Arc<dyn Bucket>;

fn keys(root: &str, vol: &str) -> VolumeKeys {
    VolumeKeys::new(root, test_id(vol)).unwrap()
}

fn head(store: &Store, root: &str, vol: &str) -> Manifest {
    let log = ManifestLog::in_bucket(store.clone(), &keys(root, vol));
    log.head(0).unwrap().unwrap()
}

fn create(store: &Store, root: &str, vol: &str) -> Open {
    let (fs, volume) = create_volume(store.clone(), root, test_id(vol), "n1", SIZE).unwrap();
    volume.set_gc_policy(GcPolicy::eager());
    (fs, volume)
}

fn open(store: &Store, root: &str, vol: &str) -> Open {
    let (fs, volume) = open_volume(store.clone(), root, test_id(vol), "n1").unwrap();
    volume.set_gc_policy(GcPolicy::eager());
    (fs, volume)
}

fn branch_of(store: &Store, root: &str, parent: &str, snap: u64, vol: &str) -> Manifest {
    let (parent, id) = (test_id(parent), test_id(vol));
    debug_create_branch(store.clone(), root, parent, snap, id, "n1", None).unwrap()
}

fn write(fs: &mut Fs, name: &str, at: usize, data: &[u8]) {
    let ino = match fs.lookup(ROOT_INO, name.as_bytes()).unwrap() {
        Some((ino, _)) => ino,
        None => fs.create(ROOT_INO, name.as_bytes(), 0o644, 7, 0).unwrap(),
    };
    fs.write(ino, at as u64, data).unwrap();
}

fn read(fs: &Fs, name: &str) -> Vec<u8> {
    try_read(fs, name).unwrap()
}

fn try_read(fs: &Fs, name: &str) -> Result<Vec<u8>, FsError> {
    let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes())?.expect(name);
    fs.read(ino, 0, 2000 * B)
}

/// Commits until all that is free is deleted.
fn settle((fs, volume): &mut Open) {
    while fs.snapshot_work().unwrap() {
        fs.commit().unwrap();
    }
    for _ in 0..6 {
        fs.mark_txg_dirty();
        fs.commit().unwrap();
        volume.wait_gc();
    }
}

/// Blocks that say where they are and which version they are.
fn data(blocks: usize, version: u8) -> Vec<u8> {
    let block = |i: usize| {
        let mut b = vec![version; B];
        b[..8].copy_from_slice(&(i as u64 + 1).to_le_bytes());
        b
    };
    (0..blocks).flat_map(block).collect()
}

/// The blocks in use are those of the own table and the inherited ones.
fn assert_counted(m: &Manifest) {
    m.validate().unwrap();
    assert_eq!(m.table.live_blocks() + m.inherited(), m.blocks_in_use);
}

fn keys_below(store: &Store, dir: &str) -> Vec<String> {
    store.list_after(dir, None).unwrap()
}

// -- what calls are made -----------------------------------------------------

/// Notes each call: what it is, and the key or the directory.
struct Log {
    inner: Store,
    calls: Mutex<Vec<(&'static str, String)>>,
}

impl Log {
    fn new(inner: Store) -> Arc<Self> {
        Arc::new(Log {
            inner,
            calls: Mutex::default(),
        })
    }

    fn note(&self, op: &'static str, key: &str) {
        self.calls.lock().unwrap().push((op, key.to_string()));
    }

    /// The calls since the last time.
    fn take(&self) -> Vec<(&'static str, String)> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    /// The same, sorted, each as its kind and the kind of object in the volume
    /// that it is for: `get p manifest`.
    fn kinds(&self, root: &str) -> Vec<String> {
        let kind = |(op, key): (&str, String)| {
            let rest = key.strip_prefix(&format!("{root}/vol/")).unwrap();
            let (id, rest) = rest.split_once('/').unwrap();
            let vol = ["p", "b"]
                .into_iter()
                .find(|v| id == test_id(v).to_string());
            let dir = rest.split('/').next().unwrap();
            // Whether a segment is in a pack does not matter here.
            let dir = if dir == "pack" { "seg" } else { dir };
            format!("{op} {} {dir}", vol.unwrap())
        };
        let mut kinds: Vec<String> = self.take().into_iter().map(kind).collect();
        kinds.sort();
        kinds
    }
}

impl Bucket for Log {
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.note("get", key);
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, at: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.note("get", &format!("{key} from {at}"));
        self.inner.get_range(key, at, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.note("list", dir);
        self.inner.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.note("delete", key);
        self.inner.delete(key)
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.note("head", key);
        self.inner.head(key)
    }
    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        self.note("list", dir);
        self.inner.list_meta(dir, after)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.note("get", key);
        self.inner.get_if_changed(key, known)
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.note("create", key);
        self.inner.put_create_etag(key, data)
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.note("put", key);
        self.inner.put_etag(key, data)
    }
    fn put_if_match(&self, key: &str, data: Vec<u8>, old: &ETag) -> Result<ETag, ReplaceError> {
        self.note("put", key);
        self.inner.put_if_match(key, data, old)
    }
}

// -- reading and writing -----------------------------------------------------

#[test]
fn a_branch_reads_its_parent_and_writes_its_own() {
    on_each_store("branches", |connect, root| {
        reads_its_parent_and_writes_its_own(connect, root)
    });
}

fn reads_its_parent_and_writes_its_own(connect: &dyn Fn() -> Store, root: &str) {
    let store = connect();
    let mut p = create(&store, root, "p");
    // More than a segment.
    write(&mut p.0, "a", 0, &data(700, 1));
    write(&mut p.0, "b", 0, &data(20, 2));
    p.0.commit().unwrap();
    let snap = p.0.snapshot_create(b"s").unwrap();
    p.0.commit().unwrap();
    let usage = p.0.snapshot_info(snap).unwrap().usage;
    // The parent goes on, and deletes what only it had.
    for version in 3..6 {
        write(&mut p.0, "a", 100 * B, &data(500, version));
        write(&mut p.0, "later", 0, &data(9, version));
        settle(&mut p);
    }
    p.0.unlink(ROOT_INO, b"b").unwrap();
    settle(&mut p);

    let store = connect();
    let first = branch_of(&store, root, "p", snap, "b");
    assert_counted(&first);
    assert_eq!((first.generation, first.table.live_blocks()), (1, 0));
    assert_eq!(first.quota_usage, usage);
    // Once more: the same one. And no other under its name.
    assert_eq!(branch_of(&store, root, "p", snap, "b"), first);
    let other = |vol, blocks| {
        let (parent, id) = (test_id("p"), test_id(vol));
        debug_create_branch(store.clone(), root, parent, snap, id, "n1", blocks)
    };
    for (vol, blocks) in [("b", Some(SIZE - 1)), ("p", None)] {
        let e = other(vol, blocks).unwrap_err();
        assert!(matches!(e, FsError::AlreadyExists), "{vol}: {e:?}");
    }

    let (fs, m) = open_volume_read_only(connect(), root, test_id("b"), None).unwrap();
    assert_eq!(m, first);
    assert!(read(&fs, "a") == data(700, 1) && read(&fs, "b") == data(20, 2));
    assert!(fs.lookup(ROOT_INO, b"later").unwrap().is_none());
    assert!(fs.snapshot_list().unwrap().is_empty());
    fs.check().unwrap();
    drop(fs);

    let mut b = open(&store, root, "b");
    let mut want = data(700, 1);
    let new = data(300, 9);
    want[200 * B..500 * B].copy_from_slice(&new);
    write(&mut b.0, "a", 200 * B, &new);
    write(&mut b.0, "c", 0, &data(30, 8));
    b.0.unlink(ROOT_INO, b"b").unwrap();
    // Before the commit, after it, and without anything in memory.
    assert!(read(&b.0, "a") == want);
    settle(&mut b);
    b.1.device().set_cache_segments(0);
    assert!(read(&b.0, "a") == want);
    let m = b.1.last_manifest();
    assert_counted(&m);
    assert!(
        m.inherited() <= first.inherited() - 320,
        "{}",
        m.inherited()
    );
    assert!(m.inherited() >= 400, "{}", m.inherited());
    let own = b.0.snapshot_create(b"own").unwrap();
    write(&mut b.0, "a", 0, &data(700, 10));
    settle(&mut b);
    // What the snapshot has is not free.
    assert_eq!(b.1.last_manifest().inherited(), m.inherited());
    drop(b);

    let store = connect();
    let mut b = open(&store, root, "b");
    b.0.check().unwrap();
    let (ino, _) = b.0.lookup(ROOT_INO, b"a").unwrap().unwrap();
    assert!(read(&b.0, "a") == data(700, 10) && read(&b.0, "c") == data(30, 8));
    assert!(b.0.snapshot_read(own, ino, 0, 700 * B).unwrap() == want);
    b.0.snapshot_delete(own).unwrap();
    settle(&mut b);
    // The data is all gone, and the nodes that are left are the branch's own.
    let m = b.1.last_manifest();
    assert_counted(&m);
    assert_eq!(m.inherited(), 0);
    b.0.check().unwrap();
    assert_live_map(connect(), root, "b");

    // The parent knows nothing of all that.
    drop(p);
    let p = open(&connect(), root, "p");
    let (ino, _) = p.0.lookup(ROOT_INO, b"a").unwrap().unwrap();
    assert!(p.0.snapshot_read(snap, ino, 0, 700 * B).unwrap() == data(700, 1));
    assert!(read(&p.0, "later") == data(9, 5));
    p.0.check().unwrap();
}

/// Everything that an owner does, with what it deletes and compacts.
#[test]
fn a_branch_never_writes_or_deletes_for_its_parent() {
    let store: Store = Arc::new(MemObjectStore::new());
    let mut p = create(&store, "r", "p");
    for file in ["a", "b", "c"] {
        write(&mut p.0, file, 0, &data(600, 1));
    }
    let snap = p.0.snapshot_create(b"s").unwrap();
    settle(&mut p);
    drop(p);
    let of_parent = || {
        let keys = keys_below(&store, keys("r", "p").base());
        let objects = keys
            .into_iter()
            .map(|k| (k.clone(), store.get(&k).unwrap()));
        objects.collect::<Vec<_>>()
    };
    let before = of_parent();

    let log = Log::new(store.clone());
    let bucket: Store = log.clone();
    branch_of(&bucket, "r", "p", snap, "b");
    for round in 0..3u8 {
        let mut b = open(&bucket, "r", "b");
        b.1.set_gc_policy(GcPolicy {
            compact_live_percent: 90,
            merge_objects: 2,
            ..GcPolicy::eager()
        });
        let own = b.0.snapshot_create(b"own").unwrap();
        for i in 0..40 {
            let at = (i * 37 + round as usize * 11) % 590;
            write(&mut b.0, "a", at * B, &data(3, round + 2));
            write(&mut b.0, "new", at * B, &data(5, round + 2));
            b.0.commit().unwrap();
        }
        b.0.unlink(ROOT_INO, [b"b", b"c", b"a"][round as usize])
            .unwrap();
        b.0.snapshot_delete(own).unwrap();
        settle(&mut b);
        b.1.compact().unwrap();
        settle(&mut b);
        b.0.check().unwrap();
        assert_counted(&b.1.last_manifest());
    }
    let keys = keys("r", "b");
    let calls = log.take();
    let compacted = calls
        .iter()
        .any(|(op, k)| *op == "create" && k.contains("/cpack/"));
    let deleted = calls.iter().any(|(op, _)| *op == "delete");
    assert!(compacted && deleted, "the branch had nothing to do");
    for (op, key) in calls {
        assert!(
            ["get", "list"].contains(&op) || key.starts_with(keys.base()),
            "{op} {key}"
        );
    }
    assert!(of_parent() == before);
}

/// Each range of segments is read from its own volume, without a way through
/// the ones between.
#[test]
fn a_branch_of_a_branch() {
    let store: Store = Arc::new(MemObjectStore::new());
    let mut want = data(900, 1);
    let mut p = create(&store, "r", "p");
    write(&mut p.0, "f", 0, &want);
    let first = p.0.snapshot_create(b"s").unwrap();
    settle(&mut p);
    let mut snap = first;
    // Each changes a part of what the one before has.
    for (i, (parent, vol)) in [("p", "b"), ("b", "c"), ("c", "d")].iter().enumerate() {
        let m = branch_of(&store, "r", parent, snap, vol);
        assert_counted(&m);
        assert_eq!(m.ancestors().len(), i + 1);
        let mut v = open(&store, "r", vol);
        assert!(read(&v.0, "f") == want, "{vol}");
        let (at, new) = (i * 200 * B, data(100, i as u8 + 2));
        write(&mut v.0, "f", at, &new);
        want[at..at + new.len()].copy_from_slice(&new);
        snap = v.0.snapshot_create(b"s").unwrap();
        settle(&mut v);
        assert!(read(&v.0, "f") == want, "{vol}");
    }
    let m = head(&store, "r", "d");
    let ends: Vec<u64> = m.ancestors().iter().map(|a| a.end).collect();
    assert!(ends.is_sorted() && ends[2] == m.table.first_own());
    assert_eq!(
        m.ancestors().iter().map(|a| a.volume).collect::<Vec<_>>(),
        ["p", "b", "c"].map(|v| test_id(v).0)
    );

    let log = Log::new(store.clone());
    let (fs, _) = open_volume_read_only(log.clone(), "r", test_id("d"), None).unwrap();
    log.take();
    assert!(read(&fs, "f") == want);
    fs.check().unwrap();
    let calls = log.take();
    for vol in ["p", "b", "c"] {
        let dir = keys("r", vol).manifest_dir();
        let of = |op| {
            (calls.iter())
                .filter(|c| c.0 == op && c.1.starts_with(&dir))
                .count()
        };
        assert_eq!((of("list"), of("get")), (1, 1), "{vol}");
    }

    // One that was forked before it wrote a segment has none to read from.
    let mut m = branch_of(&store, "r", "p", first, "e");
    m.uuid = test_id("x").0;
    let l = m.lineage.as_mut().unwrap();
    let (volume, end) = (test_id("e").0, l.ancestors[0].end);
    l.ancestors.push(Ancestor { volume, end });
    let of_x = ManifestLog::in_bucket(store.clone(), &keys("r", "x"));
    of_x.create(&m).unwrap();
    let (fs, _) = open_volume_read_only(log.clone(), "r", test_id("x"), None).unwrap();
    assert!(read(&fs, "f") == data(900, 1));
    fs.check().unwrap();
    let between = keys("r", "e");
    let asked = log.take();
    assert!(!asked.iter().any(|c| c.1.starts_with(between.base())));
}

struct Pages<'a>(&'a Store, &'a VolumeKeys);

impl PageSource for Pages<'_> {
    fn page(&self, r: &PageRef) -> Result<Arc<Page>, TableError> {
        let raw = self.0.get(&self.1.page(&r.name))?.expect("a page");
        Ok(Arc::new(Page::decode(&raw, r)?))
    }
}

/// Full segments `segments`, stored, in the table of a volume whose own ones
/// begin with the first of them. The table is in one page, which every volume
/// that is made up like this gives the same name.
fn made_up(store: &Store, vol: &str, segments: std::ops::Range<u64>, version: u8) -> Manifest {
    let keys = keys("r", vol);
    let mut m = Manifest::genesis(test_id(vol), "n1", SIZE);
    let mut table = TableRoot::new(512, segments.start);
    for segno in segments.clone() {
        let entry = Entry {
            held: 512,
            live: Live::first(512),
            at: Location::Own { epoch: 1 },
            dead: None,
        };
        table.record(Change::Add { segno, entry }).unwrap();
        let object = encode_segment(segno, 1, &data(512, version + segno as u8));
        store.put_create(&keys.segment(1, segno), object).unwrap();
    }
    let at = Stamp {
        epoch: 1,
        gen: 1,
        secs: 0,
        n: 0,
    };
    let pages = Pages(store, &keys);
    let merged = table.merge_to(&pages, at, 0, usize::MAX).unwrap();
    for (name, raw) in merged.pages {
        store.put_create(&keys.page(&name), raw).unwrap();
    }
    m.table = Arc::new(merged.root);
    m.next_block = segments.end * 512;
    m.blocks_in_use = (segments.end - segments.start) * 512;
    m.roots.snaps.live_nodes = 1;
    m
}

/// Pages, segments and packs are named by epoch, generation and a number, and
/// every volume begins with the same ones.
#[test]
fn equal_names_in_parent_and_branch() {
    let store: Store = Arc::new(MemObjectStore::new());
    let p = made_up(&store, "p", 0..4, 10);
    let of_p = ManifestLog::in_bucket(store.clone(), &keys("r", "p"));
    of_p.create(&p).unwrap();
    let mut b = made_up(&store, "b", 4..8, 50);
    let name = |m: &Manifest| m.table.tree(Kind::Segments).root.unwrap().name;
    assert_eq!(name(&p), name(&b));
    let (volume, end) = (test_id("p").0, 4);
    b.lineage = Some(Lineage {
        inherited: 1000,
        ancestors: vec![Ancestor { volume, end }],
        entry: 1 << 62 | 1 << 23,
    });
    b.blocks_in_use += 1000;
    for root in [&mut b.roots.inodes, &mut b.roots.dirs, &mut b.roots.extents] {
        root.live_nodes = 1;
    }
    b.validate().unwrap();
    let dev = SegmentDevice::read_only(store.clone(), keys("r", "b"), &b).unwrap();
    for _ in 0..2 {
        for (segno, version) in [(5, 55), (1, 11), (7, 57), (3, 13)] {
            let got = block(&dev, segno * 512 + 9).unwrap();
            assert!(got == data(10, version)[9 * B..], "segment {segno}");
        }
    }
}

/// Another branch reads what the parent wrote after its table was read for the
/// first one.
#[test]
fn a_kept_table_older_than_the_snapshot() {
    let store: Store = Arc::new(MemObjectStore::new());
    let mut p = create(&store, "r", "p");
    write(&mut p.0, "a", 0, &data(600, 1));
    let one = p.0.snapshot_create(b"s").unwrap();
    settle(&mut p);
    branch_of(&store, "r", "p", one, "b");
    let b = open(&store, "r", "b");
    assert!(read(&b.0, "a") == data(600, 1));
    write(&mut p.0, "a", 0, &data(600, 2));
    write(&mut p.0, "new", 0, &data(600, 3));
    let two = p.0.snapshot_create(b"s").unwrap();
    settle(&mut p);
    branch_of(&store, "r", "p", two, "c");
    let c = open(&store, "r", "c");
    assert!(read(&c.0, "a") == data(600, 2));
    assert!(read(&c.0, "new") == data(600, 3));
    c.0.check().unwrap();
    b.1.device().set_cache_segments(0);
    assert!(read(&b.0, "a") == data(600, 1));
}

// -- what is missing ---------------------------------------------------------

/// A device to read the newest generation of `vol`, and no cache.
fn device(store: &Store, root: &str, vol: &str) -> SegmentDevice {
    let m = head(store, root, vol);
    let dev = SegmentDevice::read_only(store.clone(), keys(root, vol), &m).unwrap();
    dev.set_cache_segments(0);
    dev
}

fn block(dev: &SegmentDevice, n: u64) -> io::Result<Vec<u8>> {
    let mut buf = vec![0xaa; B];
    dev.read_blocks(n, &mut buf)?;
    Ok(buf)
}

/// Nothing keeps the snapshot yet. A branch of one that is gone must say so,
/// and never read zeros.
#[test]
fn what_the_parent_removed_is_an_error() {
    let mem = Arc::new(MemObjectStore::new());
    let store: Store = mem.clone();
    let mut p = create(&store, "r", "p");
    write(&mut p.0, "a", 0, &data(600, 1));
    p.0.commit().unwrap();
    write(&mut p.0, "z", 0, &data(600, 2));
    let snap = p.0.snapshot_create(b"s").unwrap();
    settle(&mut p);
    let blocks = |fs: &Fs, name: &[u8]| {
        let (ino, _) = fs.lookup(ROOT_INO, name).unwrap().unwrap();
        fs.debug_extent_blocks(ino).unwrap()
    };
    let (a, z) = (blocks(&p.0, b"a")[5], blocks(&p.0, b"z")[5]);
    branch_of(&store, "r", "p", snap, "b");
    // This one has the table from before.
    let dev = device(&store, "r", "b");
    assert!(block(&dev, z).unwrap() == data(600, 2)[5 * B..6 * B]);

    p.0.unlink(ROOT_INO, b"a").unwrap();
    p.0.snapshot_delete(snap).unwrap();
    let known = |p: &Open| {
        let m = p.1.last_manifest();
        m.table
            .get(p.1.device().as_ref(), a / 512)
            .unwrap()
            .is_some()
    };
    // The table forgets a deleted segment with a later change of its page.
    for i in 0..20 {
        write(&mut p.0, "later", 0, &data(1, i));
        settle(&mut p);
    }
    assert!(!known(&p), "its segment is still in the table");
    let e = block(&dev, a).unwrap_err();
    let m = missing_object(&e).unwrap_or_else(|| panic!("{e}"));
    assert_eq!(*m.volume, test_id("b").to_string());
    assert!(m.object.contains(keys("r", "p").base()), "{m}");
    assert_eq!(m.block, Some(a));

    // And this one finds that the newest table does not have it.
    drop(dev);
    let dev = device(&store, "r", "b");
    let e = block(&dev, a).unwrap_err();
    assert!(missing_object(&e).is_none(), "{e}");
    assert_eq!(e.kind(), io::ErrorKind::InvalidData);
    let said = format!(
        "volume {}, generation 1: no volume has segment {}",
        test_id("b"),
        a / 512
    );
    assert!(e.to_string().starts_with(&said), "{e}");
    // What is still there can be read.
    assert!(block(&dev, z).unwrap() == data(600, 2)[5 * B..6 * B]);
    let (fs, _) = open_volume_read_only(store.clone(), "r", test_id("b"), None).unwrap();
    let e = fs.check().unwrap_err();
    assert!(matches!(e, FsError::Store(StoreError::Io(_))), "{e:?}");

    // The whole parent.
    drop((p, dev, fs));
    for key in keys_below(&store, keys("r", "p").base()) {
        store.delete(&key).unwrap();
    }
    let e = block(&device(&store, "r", "b"), z).unwrap_err();
    let m = missing_object(&e).unwrap_or_else(|| panic!("{e}"));
    assert_eq!(*m.volume, test_id("b").to_string());
    let dir = format!("{}/", keys("r", "p").manifest_dir());
    assert!(m.object.ends_with(&dir) && m.block == Some(z), "{m}");
}

/// The same for blocks that the compaction left out of a segment which the
/// parent still has.
#[test]
fn what_the_parent_left_out_is_an_error() {
    let store: Store = Arc::new(MemObjectStore::new());
    let mut p = create(&store, "r", "p");
    write(&mut p.0, "a", 0, &data(400, 1));
    let snap = p.0.snapshot_create(b"s").unwrap();
    settle(&mut p);
    let (ino, _) = p.0.lookup(ROOT_INO, b"a").unwrap().unwrap();
    let blocks = p.0.debug_extent_blocks(ino).unwrap();
    branch_of(&store, "r", "p", snap, "b");
    p.0.snapshot_delete(snap).unwrap();
    write(&mut p.0, "a", 0, &data(350, 2));
    settle(&mut p);
    let place = |p: &Open| {
        let table = &p.1.last_manifest().table;
        table
            .locate(p.1.device().as_ref(), blocks[0] / 512)
            .unwrap()
    };
    let before = place(&p).expect("50 blocks are in use");
    p.1.set_gc_policy(GcPolicy {
        compact_live_percent: 60,
        ..GcPolicy::eager()
    });
    p.1.compact().unwrap();
    settle(&mut p);
    let now = place(&p).expect("50 blocks are in use");
    assert_ne!(now, before, "nothing was compacted");

    let dev = device(&store, "r", "b");
    let said = format!("volume {}, generation 1: block ", test_id("b"));
    let object = keys("r", "p").location(blocks[0] / 512, &now);
    for (i, n) in blocks.iter().enumerate() {
        match block(&dev, *n) {
            Ok(got) => assert!(i >= 350 && got == data(400, 1)[i * B..][..B], "{i}"),
            Err(e) => {
                assert!(i < 350, "{i}: {e}");
                assert_eq!(e.kind(), io::ErrorKind::InvalidData);
                let e = e.to_string();
                assert!(e.starts_with(&format!("{said}{n} ")), "{e}");
                assert!(e.contains(&test_id("p").to_string()), "{e}");
                assert!(e.ends_with(&object), "{e}");
            }
        }
    }
    // Also if only a part of what is read is gone, and from the cache.
    assert_eq!(blocks[351], blocks[348] + 3);
    dev.set_cache_segments(4);
    block(&dev, blocks[350]).unwrap();
    let said = format!("{said}{} ", blocks[348]);
    let mut buf = vec![0; 4 * B];
    let e = dev.read_blocks(blocks[348], &mut buf).unwrap_err();
    assert!(e.to_string().starts_with(&said), "{e}");
    let e = dev.read_cached(blocks[348], &mut buf, &mut Vec::new());
    let e = e.unwrap_err();
    assert!(e.to_string().starts_with(&said), "{e}");
    let (fs, _) = open_volume_read_only(store, "r", test_id("b"), None).unwrap();
    let e = fs.check().unwrap_err();
    assert!(matches!(e, FsError::Store(StoreError::Io(_))), "{e:?}");
}

/// With less room nothing could ever be deleted from it.
#[test]
fn a_branch_has_room_to_delete() {
    let store: Store = Arc::new(MemObjectStore::new());
    let mut p = create(&store, "r", "p");
    write(&mut p.0, "a", 0, &data(700, 1));
    let snap = p.0.snapshot_create(b"s").unwrap();
    settle(&mut p);
    let of = |vol, size| {
        let (parent, id) = (test_id("p"), test_id(vol));
        debug_create_branch(store.clone(), "r", parent, snap, id, "n1", size)
    };
    let inherited = of("same", None).unwrap().inherited();
    let least = inherited + SHORT;
    for size in [0, 100, inherited, least - 1] {
        let e = of("b", Some(size)).unwrap_err().to_string();
        assert!(e.contains(&format!("at least {least}, not {size}")), "{e}");
    }
    of("b", Some(least)).unwrap();
    let mut b = open(&store, "r", "b");
    // Fill it up. What is there can still go.
    let (ino, _) = b.0.lookup(ROOT_INO, b"a").unwrap().unwrap();
    let full = (700..).find_map(|i| b.0.write(ino, i * B as u64, &[3; B]).err());
    assert!(matches!(full, Some(FsError::NoSpace)), "{full:?}");
    b.0.unlink(ROOT_INO, b"a").unwrap();
    settle(&mut b);
    write(&mut b.0, "new", 0, &data(700, 4));
    settle(&mut b);
    assert!(read(&b.0, "new") == data(700, 4));
    b.0.check().unwrap();
}

/// A parent that is smaller than that gives its own size.
#[test]
fn a_branch_of_a_small_volume() {
    let store: Store = Arc::new(MemObjectStore::new());
    let made = create_volume(store.clone(), "r", test_id("p"), "n1", 800);
    let mut p = made.unwrap();
    write(&mut p.0, "a", 0, &data(700, 1));
    let snap = p.0.snapshot_create(b"s").unwrap();
    p.0.commit().unwrap();
    branch_of(&store, "r", "p", snap, "b");
    let mut b = open(&store, "r", "b");
    b.0.unlink(ROOT_INO, b"a").unwrap();
    settle(&mut b);
    write(&mut b.0, "a", 0, &data(600, 2));
    b.0.commit().unwrap();
    b.0.check().unwrap();
}

// -- how often the store is asked --------------------------------------------

#[test]
fn many_branches_read_the_parent_once() {
    const ROOT: &str = "many";
    let store: Store = Arc::new(MemObjectStore::new());
    let mut p = create(&store, ROOT, "p");
    write(&mut p.0, "a", 0, &data(600, 1));
    let snap = p.0.snapshot_create(b"s").unwrap();
    settle(&mut p);
    drop(p);
    let names: Vec<String> = (0..100).map(|i| format!("b{i}")).collect();
    for name in &names {
        branch_of(&store, ROOT, "p", snap, name);
    }
    let log = Log::new(store);
    let bucket: Store = log.clone();
    let cache = SegmentCache::new(64 << 20);
    let open: Vec<Open> = std::thread::scope(|s| {
        let parts: Vec<_> = names.chunks(13).collect();
        assert_eq!(parts.len(), 8);
        let parts = parts.into_iter().map(|part| {
            let (bucket, cache) = (&bucket, &cache);
            s.spawn(move || {
                let open = part.iter().map(|name| {
                    let b = open(bucket, ROOT, name);
                    b.1.device().set_cache(cache.clone());
                    assert!(read(&b.0, "a") == data(600, 1), "{name}");
                    b
                });
                open.collect::<Vec<_>>()
            })
        });
        let parts: Vec<_> = parts.collect();
        let open = parts.into_iter().flat_map(|p| p.join().unwrap());
        open.collect()
    });
    assert_eq!((open.len(), debug_origins(ROOT)), (100, 1));
    let mut calls = log.take();
    let parent = keys(ROOT, "p");
    calls.retain(|c| c.1.starts_with(parent.base()));
    let lists = calls.iter().filter(|c| c.0 == "list").count();
    let manifests = |c: &&(&str, String)| c.0 == "get" && c.1.contains("/manifest/");
    assert_eq!((lists, calls.iter().filter(manifests).count()), (1, 1));
    let once: BTreeSet<_> = calls.iter().collect();
    assert_eq!(once.len(), calls.len(), "something was read twice");
    drop(open);
    assert_eq!(debug_origins(ROOT), 0);
}

#[test]
fn a_cached_read_asks_nobody() {
    let store: Store = Arc::new(MemObjectStore::new());
    let mut p = create(&store, "r", "p");
    write(&mut p.0, "a", 0, &data(20, 1));
    let snap = p.0.snapshot_create(b"s").unwrap();
    settle(&mut p);
    let (ino, _) = p.0.lookup(ROOT_INO, b"a").unwrap().unwrap();
    // Two blocks of one extent, so that no tree node is between them.
    let blocks = p.0.debug_extent_blocks(ino).unwrap();
    let n = blocks[4];
    assert_eq!(blocks[5], n + 1);
    branch_of(&store, "r", "p", snap, "b");
    let log = Log::new(store);
    let bucket: Store = log.clone();
    let dev = device(&bucket, "r", "b");
    dev.set_cache_segments(8);
    let cached = || {
        log.take();
        let (mut buf, mut missing) = (vec![0xaa; 2 * B], Vec::new());
        dev.read_cached(n, &mut buf, &mut missing).unwrap();
        assert_eq!(log.take(), []);
        (buf, missing)
    };
    let all = n..n + 2;
    assert_eq!(cached().1, std::slice::from_ref(&all));
    let want = &data(20, 1)[4 * B..6 * B];
    let mut buf = vec![0; 2 * B];
    dev.read_blocks(n, &mut buf).unwrap();
    assert!(buf == want);
    let (buf, missing) = cached();
    assert!(buf == want && missing.is_empty());
    // With the table of the parent, but without its pages and segments.
    dev.set_cache_segments(8);
    assert_eq!(cached().1, [all]);
}

/// Volume `p` with `segments` full segments that only its table knows, and
/// then a file in a snapshot.
fn large_parent(store: &Store, segments: u64) -> u64 {
    let (mut fs, _) = create_volume(store.clone(), "r", test_id("p"), "n1", 1 << 40).unwrap();
    fs.commit().unwrap();
    drop(fs);
    let keys = keys("r", "p");
    let log = ManifestLog::in_bucket(store.clone(), &keys);
    let last = log.head(0).unwrap().unwrap();
    let mut m = last.next();
    let mut table = TableRoot::clone(&m.table);
    let first = m.next_block / 512;
    let (end, mut n) = (first + segments, 0);
    for segno in first..end {
        let entry = Entry {
            held: 512,
            live: Live::first(512),
            at: Location::Own { epoch: 1 },
            dead: None,
        };
        table.record(Change::Add { segno, entry }).unwrap();
        if table.load() > 30_000 || segno + 1 == end {
            let at = Stamp {
                epoch: 1,
                gen: m.generation,
                secs: 0,
                n,
            };
            let merged = table.merge_to(&Pages(store, &keys), at, 0, usize::MAX);
            let merged = merged.unwrap();
            n += merged.pages.len() as u32;
            for (name, raw) in merged.pages {
                store.put_create(&keys.page(&name), raw).unwrap();
            }
            table = merged.root;
            table.drop_retired(table.retired_len()).unwrap();
        }
    }
    m.next_block = end * 512;
    m.blocks_in_use += segments * 512;
    m.table = Arc::new(table);
    log.commit(&last, &m).unwrap();
    let mut p = open(store, "r", "p");
    write(&mut p.0, "a", 0, &data(3, 1));
    let snap = p.0.snapshot_create(b"s").unwrap();
    // The table has it in a page then.
    settle(&mut p);
    snap
}

/// To make one, to open it, its first read and its first commit, with a parent
/// of 1 GiB and of 1 TiB. Only the table of the larger one has more levels.
#[test]
fn requests_of_a_branch() {
    for segments in [512, 512 << 10] {
        let store: Store = Arc::new(MemObjectStore::new());
        let snap = large_parent(&store, segments);
        let log = Log::new(store);
        let bucket: Store = log.clone();
        // The requests, and how many pages of the parent's table were read.
        let but_pages = || {
            let mut kinds = log.kinds("r");
            let all = kinds.len();
            kinds.retain(|c| c != "get p page");
            let pages = all - kinds.len();
            println!("{segments} segments: {pages} pages of the parent's table");
            assert!((1..=4).contains(&pages), "{pages}");
            kinds
        };
        let m = branch_of(&bucket, "r", "p", snap, "b");
        assert!(m.inherited() < 20 && m.encode().len() < 600);
        // All nodes that are read were in one commit, so in one segment.
        let making = [
            "create b manifest",
            "get p manifest",
            "get p seg",
            "list b manifest",
            "list p manifest",
        ];
        assert_eq!(but_pages(), making);

        let (mut fs, volume) = open_volume(bucket.clone(), "r", test_id("b"), "n1").unwrap();
        volume.set_gc_policy(GcPolicy {
            orphan_scan_interval: Duration::from_secs(3600),
            ..GcPolicy::default()
        });
        // Every takeover looks for the newest manifest twice.
        let twice = |c| [c, c];
        let looks = [twice("get b manifest"), twice("list b manifest")].concat();
        let opening = [&["create b manifest"], &looks[..]].concat();
        assert_eq!(log.kinds("r"), opening);

        assert!(read(&fs, "a") == data(3, 1));
        assert_eq!(
            but_pages(),
            ["get p manifest", "get p seg", "list p manifest"]
        );
        // Nothing more for what is in memory.
        assert!(read(&fs, "a") == data(3, 1));
        assert_eq!(log.kinds("r"), [""; 0]);

        write(&mut fs, "a", 0, &data(1, 2));
        fs.commit().unwrap();
        volume.wait_gc();
        assert_eq!(log.kinds("r"), ["create b manifest", "create b seg"]);
    }
}

// -- making one --------------------------------------------------------------

/// Whatever request fails, with or without an effect: there is a whole branch
/// or none, and the same call again makes it.
#[test]
fn a_crash_at_every_request_of_making_a_branch() {
    let mut failed = 0;
    for op in [BucketOp::List, BucketOp::Get, BucketOp::PutCreate] {
        for fault in [Fault::Broken, Fault::After] {
            for n in 1.. {
                let mem: Store = Arc::new(MemObjectStore::new());
                let mut p = create(&mem, "r", "p");
                write(&mut p.0, "a", 0, &data(600, 1));
                let snap = p.0.snapshot_create(b"s").unwrap();
                settle(&mut p);
                drop(p);
                let before = keys_below(&mem, "r");
                let net = Arc::new(FaultBucket::new(mem.clone()));
                net.fail_nth(op, "", n, fault);
                let calls = net.calls(op);
                let (parent, id) = (test_id("p"), test_id("b"));
                let make = || debug_create_branch(net.clone(), "r", parent, snap, id, "n1", None);
                let first = make();
                if net.calls(op) < calls + n as u64 {
                    first.unwrap();
                    break;
                }
                failed += first.is_err() as usize;
                let after = keys_below(&mem, "r");
                let new: Vec<_> = after.iter().filter(|k| !before.contains(k)).collect();
                let one = keys("r", "b").manifest(1);
                assert!(new.is_empty() || new == [&one], "{new:?}");
                let m = make().unwrap();
                assert_eq!(head(&mem, "r", "b"), m);
                let b = open(&mem, "r", "b");
                assert!(read(&b.0, "a") == data(600, 1));
                b.0.check().unwrap();
            }
        }
    }
    assert!(failed >= 5, "{failed}");
}

/// They cannot follow yet when the parent moves or removes what it has, so
/// they refuse before they write anything.
#[test]
fn servers_refuse_a_branch() {
    let store: Store = Arc::new(MemObjectStore::new());
    let mut p = create(&store, "r", "p");
    write(&mut p.0, "a", 0, &data(10, 1));
    let snap = p.0.snapshot_create(b"s").unwrap();
    settle(&mut p);
    branch_of(&store, "r", "p", snap, "b");
    let policy = LivenessPolicy::default();
    let lease = NodeLease::start(store.clone(), "r", "n2", policy).unwrap();
    let before = keys_below(&store, keys("r", "b").base());
    assert_eq!(before.len(), 1);
    let id = test_id("b");
    let refused = [
        acquire_volume(&store, "r", id, &lease, |_| {}).map(drop),
        force_volume(&store, "r", id, &lease, false).map(drop),
        open_volume_as(store.clone(), "r", id, "n2", lease.session(), None).map(drop),
        open_volume_as(store.clone(), "r", id, "n2", lease.session(), Some(1)).map(drop),
        open_replica(store.clone(), "r", id, "n2").map(drop),
    ];
    for (i, r) in refused.into_iter().enumerate() {
        let e = r.expect_err("refused");
        assert!(matches!(e, FsError::IncompatibleFeature(_)), "{i}: {e:?}");
        assert!(e.to_string().contains("V4.4"), "{i}: {e}");
    }
    assert_eq!(keys_below(&store, keys("r", "b").base()), before);
    // Any other volume is served.
    drop(p);
    acquire_volume(&store, "r", test_id("p"), &lease, |_| {}).unwrap();
}

/// The table and the counter together are as many as the blocks in use, but
/// the wrong ones.
#[test]
fn check_finds_a_wrong_counter() {
    let store: Store = Arc::new(MemObjectStore::new());
    let mut p = create(&store, "r", "p");
    write(&mut p.0, "a", 0, &data(20, 1));
    let snap = p.0.snapshot_create(b"s").unwrap();
    settle(&mut p);
    branch_of(&store, "r", "p", snap, "b");
    let mut b = open(&store, "r", "b");
    write(&mut b.0, "b", 0, &data(20, 1));
    b.0.commit().unwrap();
    b.0.check().unwrap();
    let (ino, _) = b.0.lookup(ROOT_INO, b"b").unwrap().unwrap();
    let block = b.0.debug_extent_blocks(ino).unwrap()[0];
    drop(b);
    assert_live_map(store.clone(), "r", "b");
    let mut m = head(&store, "r", "b").next();
    let table = Arc::make_mut(&mut m.table);
    table.record(Change::Free { block, len: 1 }).unwrap();
    m.lineage.as_mut().unwrap().inherited += 1;
    m.validate().unwrap();
    let key = keys("r", "b").manifest(m.generation);
    store.put_create(&key, m.encode()).unwrap();
    let (fs, _) = open_volume_read_only(store, "r", test_id("b"), None).unwrap();
    let e = fs.check().unwrap_err().to_string();
    assert!(e.contains(" inherited blocks recorded, "), "{e}");
}
