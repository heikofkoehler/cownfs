//! A volume whose segments are in the paged table: crashes at every request,
//! lost replies, readers of older generations, and tables that contradict
//! the commits.

mod common;
mod table_common;

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_core::health::patiently;
use churnfs_core::space::ranges_of;
use churnfs_object::gc::audit_segments;
use churnfs_object::keys::test_id;
use churnfs_object::pins::{remove_pin, write_pin};
use churnfs_object::segtable::Kind;
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, BucketOp, CreateError, ETag, Fault,
    FaultBucket, Fetched, GcPolicy, ManifestLog, MemObjectStore, ObjectMeta, ObjectVolume,
    VolumeKeys,
};
use table_common::{live_blocks, Table};

const SIZE: u64 = 1 << 20;
const BLOCK: usize = 4096;
const HOUR: Duration = Duration::from_secs(3600);

/// No housekeeping by itself, and every commit writes its changes to pages.
fn policy() -> GcPolicy {
    GcPolicy {
        orphan_scan_interval: HOUR,
        compact_live_percent: 60,
        ..GcPolicy::eager()
    }
}

fn keys() -> VolumeKeys {
    VolumeKeys::new("r", test_id("v")).unwrap()
}

fn data(blocks: usize, salt: u8) -> Vec<u8> {
    let block = |i| {
        let mut b = vec![salt; BLOCK];
        b[0] = i as u8;
        b
    };
    (0..blocks).flat_map(block).collect()
}

type Files = BTreeMap<String, Vec<u8>>;

fn read_all(fs: &Fs) -> Files {
    let read = |i| {
        let name = format!("f{i}");
        let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap()?;
        Some((name, fs.read(ino, 0, 400 * BLOCK).unwrap()))
    };
    (0..8).filter_map(read).collect()
}

/// Write file `f<i>` from the start.
fn write(fs: &mut Fs, i: usize, blocks: usize, salt: u8) {
    let name = format!("f{i}");
    let found = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
    let ino = match found {
        Some((ino, _)) => ino,
        None => fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap(),
    };
    fs.write(ino, 0, &data(blocks, salt)).unwrap();
}

/// Commit and collect until the volume has nothing more to do. Returns how
/// many commits that took.
fn rest(fs: &mut Fs, sink: &ObjectVolume) -> u64 {
    let first = sink.last_manifest().generation;
    loop {
        let gen = sink.last_manifest().generation;
        sink.sweep_orphans().unwrap();
        sink.collect();
        sink.compact().unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
        if sink.last_manifest().generation == gen {
            return gen - first;
        }
        assert!(gen - first < 40, "the volume never comes to rest");
    }
}

/// Nothing is missing, and there is nothing that should not be there.
fn assert_clean(bucket: &Arc<dyn Bucket>, sink: &ObjectVolume) {
    let audit = audit_segments(bucket, &keys(), &sink.last_manifest()).unwrap();
    assert_eq!(audit.missing, [0; 0]);
    assert_eq!((audit.pending, audit.unreferenced), (0, vec![]));
    let in_table = Table::read(bucket.as_ref(), &keys(), &sink.last_manifest());
    assert_eq!(audit.pages, in_table.pages.len());
}

/// Lets a number of changing requests through. The process dies at the next
/// one, which takes effect or not: nothing after it reaches the store, and
/// nothing is answered.
struct Crash {
    inner: Arc<dyn Bucket>,
    state: Mutex<CrashState>,
    /// The store takes batch deletes. It may die after any key of one.
    batches: bool,
}

struct CrashState {
    left: usize,
    after: bool,
    /// The request at which it died.
    at: Option<(BucketOp, String)>,
}

impl Crash {
    fn change<T>(&self, op: BucketOp, key: &str, f: impl FnOnce() -> T) -> io::Result<T> {
        let mut st = self.state.lock().unwrap();
        if st.at.is_some() {
            return Err(io::Error::other("dead"));
        }
        if st.left > 0 {
            st.left -= 1;
            return Ok(f());
        }
        st.at = Some((op, key.to_string()));
        if st.after {
            f();
        }
        Err(io::Error::other("died"))
    }

    fn alive(&self) -> io::Result<()> {
        match self.state.lock().unwrap().at {
            Some(_) => Err(io::Error::other("dead")),
            None => Ok(()),
        }
    }
}

impl Bucket for Crash {
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.change(BucketOp::PutCreate, key, || {
            self.inner.put_create_etag(key, data)
        })
        .map_err(CreateError::Io)?
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.alive()?;
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.alive()?;
        self.inner.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.alive()?;
        self.inner.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.change(BucketOp::Delete, key, || self.inner.delete(key))?
    }
    fn delete_many(&self, keys: &[String]) -> Vec<io::Result<()>> {
        let refused = || io::Error::other("no batches here");
        let one = |k: &String| self.change(BucketOp::DeleteMany, k, || self.inner.delete(k))?;
        let done: io::Result<Vec<()>> = match self.batches {
            true => keys.iter().map(one).collect(),
            false => Err(refused()),
        };
        // There is one reply for all.
        let answer = || done.as_ref().map(|_| ()).map_err(|_| refused());
        keys.iter().map(|_| answer()).collect()
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.change(BucketOp::Put, key, || self.inner.put_etag(key, data))?
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.alive()?;
        self.inner.head(key)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.alive()?;
        self.inner.get_if_changed(key, known)
    }
    // Not used here: there is no session.
    churnfs_object::pass_on!(inner: list_meta put_if_match);
}

/// What the owner does until it dies: files that come, change and go, so
/// that segments die, are compacted and deleted. `committed` has the states
/// that a new owner may find: the last committed one, and the one that was
/// being committed.
fn work(bucket: Arc<dyn Bucket>, committed: &mut Vec<Files>) -> Option<()> {
    let (mut fs, sink) = open_volume(bucket, "r", test_id("v"), "n1").ok()?;
    sink.set_gc_policy(policy());
    let mut files = committed[0].clone();
    for step in 0..20usize {
        let i = step % 5;
        if step % 4 == 3 {
            let name = format!("f{i}");
            if files.remove(&name).is_some() {
                fs.unlink(ROOT_INO, name.as_bytes()).ok()?;
            }
        } else {
            let (blocks, salt) = (10 + 7 * step, step as u8 + 1);
            let name = format!("f{i}");
            let ino = match fs.lookup(ROOT_INO, name.as_bytes()).ok()? {
                Some((ino, _)) => ino,
                None => fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).ok()?,
            };
            let new = data(blocks, salt);
            fs.write(ino, 0, &new).ok()?;
            let file = files.entry(name).or_default();
            let keep = file.split_off(file.len().min(new.len()));
            *file = [new, keep].concat();
        }
        committed.push(files.clone());
        let done = fs.commit();
        sink.wait_gc();
        done.ok()?;
        committed.drain(..committed.len() - 1);
        sink.collect();
        if step % 3 == 2 {
            sink.sweep_orphans().ok()?;
            sink.trim_manifests().ok()?;
            sink.compact().ok()?;
        }
    }
    Some(())
}

/// The owner dies at every single request that changes the store, before or
/// after it took effect. The next owner finds a committed state and a table
/// that is right, and finds everything that the dead one left behind.
#[test]
fn crash_after_every_request() {
    crash_everywhere(true);
}

/// Likewise, with a store that takes only single deletes.
#[test]
fn crash_after_every_request_without_batches() {
    crash_everywhere(false);
}

fn crash_everywhere(batches: bool) {
    let mut died = BTreeSet::new();
    for after in [false, true] {
        for k in 0.. {
            let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
            let mut committed = {
                let (mut fs, sink) =
                    create_volume(store.clone(), "r", test_id("v"), "n0", SIZE).unwrap();
                sink.set_gc_policy(policy());
                for i in 0..4 {
                    write(&mut fs, i, 60, 100 + i as u8);
                    fs.commit().unwrap();
                    sink.wait_gc();
                }
                vec![read_all(&fs)]
            };
            let crash = Arc::new(Crash {
                inner: store.clone(),
                state: Mutex::new(CrashState {
                    left: k,
                    after,
                    at: None,
                }),
                batches,
            });
            let finished = work(crash.clone(), &mut committed).is_some();
            let Some((op, key)) = crash.state.lock().unwrap().at.clone() else {
                assert!(finished && k > 60, "{k}");
                break;
            };
            let kind = ["manifest", "seg", "page", "cpack", "pack"];
            let kind = kind.iter().find(|d| key.contains(&format!("/{d}/")));
            died.insert(format!("{op:?} {}", kind.unwrap()));

            let what = format!("died at {op:?} {key} ({after})");
            let (mut fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
            sink.set_gc_policy(policy());
            let found = read_all(&fs);
            assert!(committed.contains(&found), "{what}");
            fs.check().unwrap_or_else(|e| panic!("{what}: {e}"));
            write(&mut fs, 6, 20, 200);
            let now = read_all(&fs);
            rest(&mut fs, &sink);
            assert!(read_all(&fs) == now, "{what}");
            fs.check().unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_clean(&store, &sink);
            assert_eq!(sink.last_manifest().old_epochs, [], "{what}");
        }
    }
    let delete = |kind| match kind != "manifest" && batches {
        true => "DeleteMany",
        // Manifests go one by one, the lowest first.
        false => "Delete",
    };
    let all: BTreeSet<String> = ["manifest", "seg", "page", "cpack", "pack"]
        .iter()
        .flat_map(|kind| ["PutCreate", delete(*kind)].map(|op| format!("{op} {kind}")))
        .collect();
    assert_eq!(died, all, "every kind of request was the last one");
}

/// Replies are lost and requests fail, and the owner lives: it goes on with
/// the same pages, and none is left behind.
#[test]
fn a_lost_manifest_reply_with_pages() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let net = Arc::new(FaultBucket::new(store.clone()));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    sink.set_gc_policy(policy());
    let mut step = 0;
    for part in ["/page/", "/manifest/"] {
        for fault in [Fault::Before, Fault::Broken, Fault::After] {
            step += 1;
            write(&mut fs, step % 5, 30, step as u8);
            net.fail_nth(BucketOp::PutCreate, part, 1, fault);
            // The confirmation of a lost reply may fail too.
            net.fail_nth(BucketOp::Get, part, 1, Fault::Before);
            let first = fs.commit();
            net.heal();
            if first.is_err() {
                fs.commit().unwrap();
            }
            sink.wait_gc();
            assert!(!sink.is_fenced(), "{part} {fault:?}");
            assert!(sink.last_manifest().table.tree(Kind::Segments).depth == 0);
            fs.check().unwrap();
        }
    }
    let now = read_all(&fs);
    rest(&mut fs, &sink);
    assert_clean(&store, &sink);
    assert!(read_all(&fs) == now);
}

/// A reader that pinned a generation finds all pages of its table, however
/// often they were replaced since.
#[test]
fn a_pinned_reader_keeps_its_pages() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    sink.set_gc_policy(policy());
    for i in 0..4 {
        write(&mut fs, i, 40, i as u8);
        fs.commit().unwrap();
    }
    let pinned = sink.last_manifest();
    let files = read_all(&fs);
    let needed = Table::read(store.as_ref(), &keys(), &pinned).needed();
    assert!(needed.iter().any(|k| k.contains("/page/")));
    write_pin(store.as_ref(), &keys(), "reader", pinned.generation, HOUR).unwrap();
    for round in 0..12 {
        write(&mut fs, round % 4, 40, 50 + round as u8);
        fs.commit().unwrap();
        sink.wait_gc();
        sink.compact().unwrap();
        sink.trim_manifests().unwrap();
        for k in &needed {
            assert!(store.get(k).unwrap().is_some(), "{k} in round {round}");
        }
    }
    let (reader, _) =
        open_volume_read_only(store.clone(), "r", test_id("v"), Some(pinned.generation)).unwrap();
    assert!(read_all(&reader) == files);
    reader.check().unwrap();
    // The newest pages of all: nothing of them is held.
    remove_pin(store.as_ref(), &keys(), "reader").unwrap();
    rest(&mut fs, &sink);
    assert_clean(&store, &sink);
    assert!(needed.iter().any(|k| store.get(k).unwrap().is_none()));
}

/// The reader goes on with a generation in which a segment was in a pack of
/// the owner before. The next owner moves it out and then searches for what
/// the earlier one left. The pack looks like an abandoned one, but must stay.
#[test]
fn a_replaced_pack_of_an_older_epoch_is_kept_for_readers() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let sparse = |salt: usize| {
        let (mut fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n1").unwrap();
        sink.set_gc_policy(GcPolicy {
            settle_delay: HOUR,
            ..policy()
        });
        // One block in five stays, then one in ten.
        let (ino, _) = fs.lookup(ROOT_INO, b"f0").unwrap().unwrap();
        for i in (0..200).filter(|i| i % (5 * salt) != 0) {
            fs.write(ino, (i * BLOCK) as u64, &data(1, i as u8))
                .unwrap();
        }
        for i in 0..3 {
            write(&mut fs, 5, 1, i);
            fs.commit().unwrap();
            sink.wait_gc();
        }
        assert!(sink.compact().unwrap() > 0);
        fs.commit().unwrap();
        sink.wait_gc();
        (fs, sink)
    };
    {
        let (mut fs, _sink) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
        write(&mut fs, 0, 200, 9);
        fs.commit().unwrap();
    }
    let (fs, sink) = sparse(1);
    let pinned = sink.last_manifest().generation;
    let files = read_all(&fs);
    write_pin(store.as_ref(), &keys(), "reader", pinned, HOUR).unwrap();
    let packs = || store.list_after(&keys().cpack_root(), None).unwrap();
    let old = packs();
    assert!(!old.is_empty());
    drop((fs, sink));

    let (mut fs, sink) = sparse(2);
    sink.set_gc_policy(policy());
    for i in 0..10 {
        write(&mut fs, 5, 1, 10 + i);
        fs.commit().unwrap();
        sink.sweep_orphans().unwrap();
        sink.wait_gc();
        for k in &old {
            assert!(store.get(k).unwrap().is_some(), "{k} in round {i}");
        }
    }
    let (reader, _) =
        open_volume_read_only(store.clone(), "r", test_id("v"), Some(pinned)).unwrap();
    assert!(read_all(&reader) == files);
    remove_pin(store.as_ref(), &keys(), "reader").unwrap();
    for i in 0..12 {
        write(&mut fs, 5, 1, 30 + i);
        fs.commit().unwrap();
        sink.wait_gc();
        // What is left in the old pack moves too.
        sink.compact().unwrap();
    }
    let now = packs();
    assert!(old.iter().any(|k| !now.contains(k)), "{old:?} {now:?}");
}

/// Add a block to a list of freed ones.
fn add(list: &mut Vec<Range<u64>>, block: u64) {
    let blocks = list.iter().cloned().flatten().chain([block]);
    *list = ranges_of(blocks.collect()).unwrap();
}

/// The volume frees a block that is not live any more. If the table took
/// it, it could not say any more what may be deleted. So every commit fails,
/// no page or manifest is sent, nothing is deleted, and reads go on.
#[test]
fn a_double_release_stops_commits() {
    // The first release waits in the table, or it is in a page.
    for merge_after in [HOUR, Duration::ZERO] {
        let mem: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let store = Arc::new(FaultBucket::new(mem.clone()));
        let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
        let policy = GcPolicy {
            merge_after,
            ..policy()
        };
        sink.set_gc_policy(policy.clone());
        write(&mut fs, 0, 60, 1);
        fs.commit().unwrap();
        let before = live_blocks(mem.clone(), &keys(), &sink.last_manifest());
        for salt in 2..6 {
            write(&mut fs, 0, 60, salt);
            fs.commit().unwrap();
        }
        sink.wait_gc();
        let last = sink.last_manifest();
        let now = live_blocks(mem.clone(), &keys(), &last);
        let twice = *before.difference(&now).last().unwrap();
        assert_eq!(last.table.load() == 0, merge_after.is_zero());
        let files = read_all(&fs);
        drop((fs, sink));
        // The next commit releases it.
        let mut wrong = last.next();
        add(&mut wrong.deferred_free[1], twice);
        let log = ManifestLog::in_bucket(mem.clone(), &keys());
        log.commit(&last, &wrong).unwrap();

        let (mut fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
        sink.set_gc_policy(policy);
        assert!(read_all(&fs) == files);
        fs.check().unwrap_err();
        // What the last good commits have as garbage may go.
        sink.collect();
        let deletes = || {
            (
                store.calls(BucketOp::DeleteMany),
                store.calls(BucketOp::Delete),
            )
        };
        let before_deletes = deletes();
        let stored = || {
            let dirs = [keys().page_root(), keys().manifest_dir()];
            dirs.map(|d| mem.list_after(&d, None).unwrap())
        };
        let before = stored();
        for salt in 10..20 {
            write(&mut fs, 1, 5, salt);
            let e = fs.commit().unwrap_err();
            assert!(e.to_string().contains("free"), "{e}");
            sink.collect();
            sink.wait_gc();
        }
        assert_eq!(stored(), before);
        assert_eq!(deletes(), before_deletes);
        let mut seen = read_all(&fs);
        seen.remove("f1");
        assert!(seen == files);
    }
}

/// The store does not answer while a page of the table is needed. The read
/// waits, as it does for a segment, and then goes on.
#[test]
fn an_outage_while_a_page_is_read() {
    let store = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let files = {
        let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
        sink.set_gc_policy(policy());
        write(&mut fs, 0, 40, 1);
        fs.commit().unwrap();
        sink.wait_gc();
        read_all(&fs)
    };
    let (fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    // Before a page or a segment is in the cache.
    sink.device().set_cache_segments(16);
    let gets = store.calls(BucketOp::Get);
    store.set_down(true);
    std::thread::scope(|s| {
        let read = s.spawn(|| patiently(|| read_all(&fs)));
        while store.calls(BucketOp::Get) < gets + 3 && !read.is_finished() {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!read.is_finished());
        store.set_down(false);
        assert!(read.join().unwrap() == files);
    });
}

/// After the last change the volume needs a few commits until everything is
/// deleted and in its page. Then it sends nothing any more.
#[test]
fn an_idle_volume_comes_to_rest() {
    let mem: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let store = Arc::new(FaultBucket::new(mem.clone()));
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    sink.set_gc_policy(policy());
    for round in 0..30 {
        write(&mut fs, round % 5, 30, round as u8);
        fs.commit().unwrap();
        sink.wait_gc();
    }
    let ops = [
        BucketOp::List,
        BucketOp::Get,
        BucketOp::PutCreate,
        BucketOp::Delete,
        BucketOp::DeleteMany,
        BucketOp::Head,
    ];
    let ten_passes = |fs: &mut Fs| {
        let calls = || ops.map(|op| store.calls(op));
        let before = calls();
        for _ in 0..10 {
            fs.commit().unwrap();
            sink.collect();
            sink.look_at_pins().unwrap();
            sink.sweep_orphans().unwrap();
            sink.compact().unwrap();
            sink.wait_gc();
        }
        let after = calls();
        std::array::from_fn(|i| after[i] - before[i])
    };
    let commits = rest(&mut fs, &sink);
    assert!(commits <= 6, "{commits} commits");
    assert_eq!(rest(&mut fs, &sink), 0);
    assert_clean(&mem, &sink);
    assert_eq!(ten_passes(&mut fs), [0; 6]);

    // While a reader has pinned a generation, a pass asks for the pins, for
    // the collector and for the look for work, and for nothing else.
    let gen = sink.last_manifest().generation;
    write_pin(mem.as_ref(), &keys(), "reader", gen, HOUR).unwrap();
    for round in 0..10 {
        write(&mut fs, round % 5, 30, 50 + round as u8);
        fs.commit().unwrap();
        sink.wait_gc();
    }
    let commits = rest(&mut fs, &sink);
    assert!(commits <= 6, "{commits} commits with a pin");
    assert_eq!(rest(&mut fs, &sink), 0);
    let [lists, gets, others @ ..] = ten_passes(&mut fs);
    assert!(lists <= 20 && gets <= 20, "{lists}, {gets}");
    assert_eq!(others, [0; 4]);

    remove_pin(mem.as_ref(), &keys(), "reader").unwrap();
    let commits = rest(&mut fs, &sink);
    assert!(commits <= 6, "{commits} commits after the pin");
    assert_clean(&mem, &sink);
    assert_eq!(ten_passes(&mut fs), [0; 6]);
}

/// One live bit is wrong and another one makes up for it, so the number of
/// live blocks is right. `check` finds it all the same.
#[test]
fn a_wrong_block_with_the_right_count_is_found() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy {
        orphan_scan_interval: HOUR,
        ..GcPolicy::default()
    });
    write(&mut fs, 0, 60, 1);
    fs.commit().unwrap();
    fs.commit().unwrap();
    // Free blocks of the segment that has the file.
    write(&mut fs, 0, 20, 2);
    fs.commit().unwrap();
    fs.check().unwrap();
    let (ino, _) = fs.lookup(ROOT_INO, b"f0").unwrap().unwrap();
    let live = *fs.debug_extent_blocks(ino).unwrap().last().unwrap();
    let last = sink.last_manifest();
    drop((fs, sink));
    // A live block is on the list of those to free, and one that should be
    // there is not.
    let mut wrong = last.next();
    let list = (wrong.deferred_free.iter_mut())
        .find(|l| l.iter().any(|r| r.start / 512 == live / 512))
        .unwrap();
    let r = (list.iter_mut())
        .find(|r| r.start / 512 == live / 512)
        .unwrap();
    r.start += 1;
    list.retain(|r| !r.is_empty());
    add(list, live);
    let log = ManifestLog::in_bucket(store.clone(), &keys());
    log.commit(&last, &wrong).unwrap();
    let (fs, _) = open_volume_read_only(store, "r", test_id("v"), None).unwrap();
    fs.check().unwrap_err();
}
