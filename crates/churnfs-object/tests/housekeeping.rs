//! Housekeeping: abandoned uploads are found again, its cost follows the
//! work and not the stored objects, and no object is deleted that the
//! newest manifest or a pinned one needs.
//!
//! Tests marked "on each store" also run against S3/RustFS when one is
//! reachable (see `common`).

mod common;
mod table_common;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_object::gc::{audit_segments, delete_orphans};
use churnfs_object::keys::test_id;
use churnfs_object::manifest::{OldEpoch, MAX_OLD_EPOCHS};
use churnfs_object::pins::{remove_pin, write_pin, Pin};
use churnfs_object::segment::{encode_index, encode_segment};
use churnfs_object::segtable::{
    Change, Entry, Location, ObjectName, Page, PageRef, PageSource, Stamp, TableError, TableRoot,
};
use churnfs_object::{
    create_volume, open_volume, open_volume_at, open_volume_read_only, Bucket, BucketOp,
    CreateError, ETag, Fault, FaultBucket, Fetched, GcPolicy, Manifest, ManifestLog,
    MemObjectStore, ObjectMeta, ObjectVolume, ReplaceError, VolumeKeys,
};
use common::live_map::{assert_live_map, check_live_map};
use common::on_each_store;
use table_common::Table;

const SIZE: u64 = 1 << 20;
const BLOCK: usize = 4096;
const HOUR: Duration = Duration::from_secs(3600);

/// Where a call stops until it is let go.
struct Gate {
    op: BucketOp,
    key_part: String,
    /// Stop after the call took effect, before its reply.
    after: bool,
}

#[derive(Default)]
struct WatchState {
    calls: Vec<(BucketOp, String)>,
    gate: Option<Gate>,
    stopped: usize,
    /// Creates of packs of the compaction reach the store twice, as when the S3 client
    /// repeats a request whose reply was lost.
    twice: bool,
    wrong: Vec<String>,
    /// What each generation needs. Manifests and pages never change.
    needs: HashMap<u64, HashSet<String>>,
}

/// Records all calls, can stop one, and refuses to delete an object of
/// volume `v` that the newest manifest or a pinned one needs.
struct Watch {
    inner: Arc<dyn Bucket>,
    keys: VolumeKeys,
    state: Mutex<WatchState>,
    changed: Condvar,
}

impl Watch {
    fn new(inner: Arc<dyn Bucket>, root: &str) -> Arc<Self> {
        Arc::new(Self {
            inner,
            keys: VolumeKeys::new(root, test_id("v")).unwrap(),
            state: Mutex::default(),
            changed: Condvar::new(),
        })
    }

    fn call<T>(&self, op: BucketOp, key: &str, f: impl FnOnce(&dyn Bucket) -> T) -> T {
        self.state.lock().unwrap().calls.push((op, key.to_string()));
        self.stop(op, key, false);
        let r = f(self.inner.as_ref());
        self.stop(op, key, true);
        r
    }

    fn stop(&self, op: BucketOp, key: &str, after: bool) {
        let mut st = self.state.lock().unwrap();
        let hit = |g: &Gate| g.op == op && g.after == after && key.contains(&g.key_part);
        if !st.gate.as_ref().is_some_and(hit) {
            return;
        }
        st.stopped += 1;
        self.changed.notify_all();
        while st.gate.as_ref().is_some_and(hit) {
            st = self.changed.wait(st).unwrap();
        }
    }

    fn close(&self, op: BucketOp, key_part: &str, after: bool) {
        let mut st = self.state.lock().unwrap();
        st.stopped = 0;
        st.gate = Some(Gate {
            op,
            key_part: key_part.into(),
            after,
        });
    }

    fn wait_stopped(&self) {
        let st = self.state.lock().unwrap();
        let limit = Duration::from_secs(30);
        let (_st, r) = self
            .changed
            .wait_timeout_while(st, limit, |st| st.stopped == 0)
            .unwrap();
        assert!(!r.timed_out(), "no call reached the gate");
    }

    fn open(&self) {
        self.state.lock().unwrap().gate = None;
        self.changed.notify_all();
    }

    /// The calls since the last time this was asked.
    fn take(&self) -> Vec<(BucketOp, String)> {
        std::mem::take(&mut self.state.lock().unwrap().calls)
    }

    fn count(&self, op: BucketOp, part: &str) -> usize {
        let st = self.state.lock().unwrap();
        let hits = st
            .calls
            .iter()
            .filter(|(o, k)| *o == op && k.contains(part));
        hits.count()
    }

    /// Does the newest manifest or a pinned one need `key`? Written without
    /// the functions of the crate that decide what may go.
    fn needed(&self, key: &str) -> bool {
        let log = ManifestLog::in_bucket(Arc::clone(&self.inner), &self.keys);
        let mut gens: Vec<u64> = log.generations(0).unwrap().pop().into_iter().collect();
        for pin in self.inner.list_after(&self.keys.pins_dir(), None).unwrap() {
            let pin = self.inner.get(&pin).unwrap();
            gens.extend(pin.map(|raw| Pin::decode(&raw).unwrap().generation));
        }
        gens.into_iter().any(|gen| {
            if !self.state.lock().unwrap().needs.contains_key(&gen) {
                // Trimmed in this moment: then a newer one is the head.
                let Some(m) = log.get(gen).unwrap() else {
                    return false;
                };
                let needs = Table::read(self.inner.as_ref(), &self.keys, &m).needed();
                self.state.lock().unwrap().needs.insert(gen, needs);
            }
            self.state.lock().unwrap().needs[&gen].contains(key)
        })
    }

    fn assert_nothing_wrong(&self) {
        assert_eq!(self.state.lock().unwrap().wrong, Vec::<String>::new());
    }
}

impl Bucket for Watch {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        let twice = self.state.lock().unwrap().twice && key.contains("/cpack/");
        self.call(BucketOp::PutCreate, key, |b| {
            if twice {
                b.put_create(key, data.clone())?;
            }
            b.put_create(key, data)
        })
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.call(BucketOp::Get, key, |b| b.get(key))
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.call(BucketOp::GetRange, key, |b| b.get_range(key, start, len))
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.call(BucketOp::List, dir, |b| b.list_after(dir, after))
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.call(BucketOp::Delete, key, |b| {
            if self.needed(key) {
                self.state.lock().unwrap().wrong.push(key.to_string());
                return Err(io::Error::other(format!("{key} is needed")));
            }
            b.delete(key)
        })
    }
    fn delete_many(&self, keys: &[String]) -> Vec<io::Result<()>> {
        self.call(BucketOp::DeleteMany, &keys.join("\n"), |b| {
            let wrong = |k: &&String| self.needed(k);
            let wrong: Vec<String> = keys.iter().filter(wrong).cloned().collect();
            let good = |k: &&String| !wrong.contains(k);
            let good: Vec<String> = keys.iter().filter(good).cloned().collect();
            let mut done = b.delete_many(&good).into_iter();
            let results = keys.iter().map(|k| match wrong.contains(k) {
                true => Err(io::Error::other(format!("{k} is needed"))),
                false => done.next().unwrap(),
            });
            let results = results.collect();
            self.state.lock().unwrap().wrong.extend(wrong);
            results
        })
    }
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.call(BucketOp::Put, key, |b| b.put(key, data))
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.call(BucketOp::Head, key, |b| b.head(key))
    }
    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        self.call(BucketOp::List, dir, |b| b.list_meta(dir, after))
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.call(BucketOp::Get, key, |b| b.get_if_changed(key, known))
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.call(BucketOp::PutCreate, key, |b| b.put_create_etag(key, data))
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.call(BucketOp::Put, key, |b| b.put_etag(key, data))
    }
    fn put_if_match(&self, key: &str, data: Vec<u8>, tag: &ETag) -> Result<ETag, ReplaceError> {
        self.call(BucketOp::PutIfMatch, key, |b| {
            b.put_if_match(key, data, tag)
        })
    }
}

/// Data that differs in every block and with `salt`.
fn data(blocks: usize, salt: u64) -> Vec<u8> {
    let mut out = vec![0; blocks * BLOCK];
    for (i, block) in out.chunks_mut(BLOCK).enumerate() {
        block.fill((salt * 31 + i as u64) as u8);
        block[..8].copy_from_slice(&salt.to_le_bytes());
        block[8..16].copy_from_slice(&(i as u64).to_le_bytes());
    }
    out
}

fn create(fs: &mut Fs, name: &str) -> u64 {
    fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap()
}

/// No housekeeping by itself: the test does the passes.
fn manual() -> GcPolicy {
    GcPolicy {
        orphan_scan_interval: HOUR,
        ..GcPolicy::eager()
    }
}

fn compacting() -> GcPolicy {
    GcPolicy {
        compact_live_percent: 60,
        ..manual()
    }
}

/// One housekeeping pass.
fn pass(sink: &ObjectVolume) {
    sink.collect();
    sink.sweep_orphans().unwrap();
    sink.trim_manifests().unwrap();
    sink.look_at_pins().unwrap();
    sink.compact().unwrap();
}

fn settle(fs: &mut Fs, sink: &ObjectVolume) {
    for _ in 0..12 {
        fs.commit().unwrap();
        sink.wait_gc();
    }
}

/// The table of the last manifest.
fn table(bucket: &dyn Bucket, root: &str, sink: &ObjectVolume) -> Table {
    let keys = VolumeKeys::new(root, test_id("v")).unwrap();
    Table::read(bucket, &keys, &sink.last_manifest())
}

/// A volume `v` with a file `keep` whose blocks are the few live ones of
/// their segments, and nothing else to do.
fn sparse_volume(bucket: Arc<dyn Bucket>, root: &str) -> (Fs, Arc<ObjectVolume>, u64) {
    let (mut fs, sink) = create_volume(bucket, root, test_id("v"), "n1", SIZE).unwrap();
    // The first commit starts a pass.
    sink.set_gc_policy(manual());
    let (keep, gone) = (create(&mut fs, "keep"), create(&mut fs, "gone"));
    for i in 0..3 {
        let at = |blocks: usize| (i * blocks * BLOCK) as u64;
        fs.write(gone, at(200), &data(200, 7)).unwrap();
        fs.write(keep, at(20), &data(20, i as u64)).unwrap();
        fs.commit().unwrap();
    }
    fs.unlink(ROOT_INO, b"gone").unwrap();
    settle(&mut fs, &sink);
    (fs, sink, keep)
}

fn ino_of(fs: &Fs, name: &str) -> u64 {
    fs.lookup(ROOT_INO, name.as_bytes()).unwrap().unwrap().0
}

fn assert_kept(fs: &Fs, keep: u64) {
    let want: Vec<u8> = (0..3).flat_map(|i| data(20, i)).collect();
    assert!(fs.read(keep, 0, want.len()).unwrap() == want);
    fs.check().unwrap();
}

fn log_of(bucket: &Arc<dyn Bucket>, root: &str) -> (VolumeKeys, ManifestLog) {
    let keys = VolumeKeys::new(root, test_id("v")).unwrap();
    let log = ManifestLog::in_bucket(Arc::clone(bucket), &keys);
    (keys, log)
}

/// Nothing is missing and nothing is left over, and the newest manifest
/// opens and reads.
fn assert_clean(bucket: &Arc<dyn Bucket>, root: &str, keep: u64) {
    let (fs, m) = open_volume_read_only(Arc::clone(bucket), root, test_id("v"), None).unwrap();
    assert_kept(&fs, keep);
    let a = audit_segments(bucket, &log_of(bucket, root).0, &m).unwrap();
    assert_eq!((a.missing, a.unreferenced), (vec![], vec![]));
}

/// The packs that the compaction made.
fn packs(bucket: &dyn Bucket, root: &str) -> Vec<String> {
    let keys = VolumeKeys::new(root, test_id("v")).unwrap();
    bucket.list_after(&keys.cpack_root(), None).unwrap()
}

/// The name of such a pack, number `n` made from generation `gen`.
fn compacted(epoch: u64, gen: u64, n: u32) -> ObjectName {
    let (epoch, n) = (epoch as u32, ObjectName::COMPACTION + n);
    ObjectName { epoch, gen, n }
}

/// Something to store as `key`, a pack: one segment, full of a file's blocks.
fn pack_of(key: &str, segno: u64) -> Vec<u8> {
    let epoch = u64::from_str_radix(key.rsplit('/').nth(1).unwrap(), 16).unwrap();
    let part = encode_segment(segno, epoch, &data(2, segno));
    let index = encode_index(epoch, [(segno, part.len() as u32)].into_iter());
    [part, index].concat()
}

/// The next manifest create never arrives, and the read-back fails too.
fn drop_manifest(net: &FaultBucket) {
    net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::Before);
    net.fail_nth(BucketOp::Get, "/manifest/", 1, Fault::Before);
}

/// An owner dies after each kind of upload and before the manifest. The
/// next one deletes the objects, also one that arrives late, with listings
/// of only the part that can hold them.
#[test]
fn abandoned_uploads_are_deleted_on_each_store() {
    on_each_store("hk-crash", |bucket, base| {
        for compacts in [false, true] {
            let root = &format!("{base}/{compacts}");
            let net = Arc::new(FaultBucket::new(bucket()));
            let (mut fs, sink, keep) = sparse_volume(net.clone(), root);
            let (keys, _) = log_of(&bucket(), root);
            let all = |dir: String| bucket().list_after(&dir, None).unwrap();
            let before: HashSet<String> = all(keys.base().to_string()).into_iter().collect();
            if compacts {
                sink.set_gc_policy(compacting());
                assert!(sink.compact().unwrap() > 0);
            }
            create(&mut fs, "lost");
            drop_manifest(&net);
            assert!(fs.commit().is_err());
            let last = sink.last_manifest();
            drop((fs, sink));
            let mut left = all(keys.base().to_string());
            left.retain(|k| !before.contains(k));
            let is_pack = |k: &&String| k.contains("/cpack/");
            assert_eq!(left.iter().any(|k| is_pack(&k)), compacts);
            for kind in ["/seg/", "/page/"] {
                assert!(left.iter().any(|k| k.contains(kind)), "{left:?}");
            }

            let store: Arc<dyn Bucket> = bucket();
            let watch = Watch::new(store.clone(), root);
            let (mut fs, sink) = open_volume(watch.clone(), root, test_id("v"), "n2").unwrap();
            let policy = |min_delay, settle_delay| GcPolicy {
                min_delay,
                settle_delay,
                // Or the check of the log head lists the log each time.
                manifest_min_age: HOUR,
                ..manual()
            };
            sink.set_gc_policy(policy(HOUR, HOUR));
            sink.wait_gc();
            watch.take();
            assert_eq!(sink.sweep_orphans().unwrap(), 0);
            assert_eq!(watch.take(), [], "too early");

            sink.set_gc_policy(policy(Duration::ZERO, HOUR));
            assert_eq!(sink.sweep_orphans().unwrap(), left.len() as u64);
            for k in left.iter().filter(|k| !is_pack(k)) {
                assert_eq!(store.get(k).unwrap(), None, "{k}");
            }
            let mut calls = watch.take();
            calls.retain(|(op, _)| *op == BucketOp::List);
            let epoch = last.epoch;
            let dirs = [
                keys.seg_dir(epoch),
                keys.page_dir(epoch),
                keys.pack_dir(epoch),
                keys.cpack_dir(epoch),
            ];
            assert_eq!(calls, dirs.map(|d| (BucketOp::List, d)));
            if compacts {
                // A pinned reader may need it, so it goes like a replaced one.
                fs.commit().unwrap();
                let garbage = table(store.as_ref(), root, &sink).garbage();
                assert!(left.iter().filter(is_pack).all(|k| garbage.contains(k)));
                settle(&mut fs, &sink);
                for k in &left {
                    assert_eq!(store.get(k).unwrap(), None, "{k}");
                }
                watch.take();
            }
            // Until the settling time is over there is nothing to do.
            assert_eq!(sink.sweep_orphans().unwrap(), 0);
            assert_eq!(watch.take(), []);
            let gen = sink.last_manifest().generation;
            fs.commit().unwrap();
            assert_eq!(sink.last_manifest().generation, gen, "no idle commit");

            // Uploads that were still under way.
            let first_free = last.next_block.div_ceil(last.segment_blocks as u64);
            let next = ObjectName {
                epoch: last.epoch as u32,
                gen: last.generation + 1,
                n: 99,
            };
            let late = [
                keys.segment(last.epoch, first_free + 5),
                keys.pack(&compacted(last.epoch, last.generation, 99)),
                keys.page(&next),
                keys.pack(&next),
            ];
            for k in &late {
                store.put_create(k, pack_of(k, 1)).unwrap();
            }
            sink.set_gc_policy(policy(Duration::ZERO, Duration::ZERO));
            assert_eq!(sink.sweep_orphans().unwrap(), 4);
            assert_eq!(sink.last_manifest().old_epochs.len(), 1);
            fs.commit().unwrap();
            assert_eq!(sink.last_manifest().old_epochs, []);
            settle(&mut fs, &sink);
            for k in &late {
                assert_eq!(store.get(k).unwrap(), None, "{k}");
            }
            watch.take();
            pass(&sink);
            fs.commit().unwrap();
            assert_eq!(watch.take(), [], "nothing left to do");
            watch.assert_nothing_wrong();
            assert_clean(&store, root, keep);
        }
    });
}

/// Owners that follow each other faster than the settling time pass the
/// search on, also one that never committed.
#[test]
fn three_takeovers_before_settling() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, sink, keep) = sparse_volume(store.clone(), "r");
    let (keys, _) = log_of(&store, "r");
    let mut left = Vec::new();
    let mut leave = |m: &Manifest| {
        let next = m.next_block.div_ceil(m.segment_blocks as u64);
        for k in [
            keys.segment(m.epoch, next),
            keys.pack(&compacted(m.epoch, m.generation, 9)),
        ] {
            store.put_create(&k, pack_of(&k, 0)).unwrap();
            left.push(k);
        }
    };
    leave(&sink.last_manifest());
    drop((fs, sink));
    for (node, commits) in [("n2", true), ("n3", false), ("n4", true)] {
        let (mut fs, sink) = open_volume(store.clone(), "r", test_id("v"), node).unwrap();
        sink.set_gc_policy(GcPolicy {
            min_delay: HOUR,
            ..manual()
        });
        if commits {
            create(&mut fs, node);
            fs.commit().unwrap();
        }
        pass(&sink);
        leave(&sink.last_manifest());
    }
    let watch = Watch::new(store.clone(), "r");
    let (mut fs, sink) = open_volume(watch.clone(), "r", test_id("v"), "n5").unwrap();
    let old = sink.last_manifest().old_epochs;
    assert_eq!(
        old.iter().map(|o| o.epoch).collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );
    assert_eq!(old[2].first_segno, old[1].first_segno, "n3 wrote nothing");
    sink.set_gc_policy(manual());
    assert_eq!(sink.sweep_orphans().unwrap(), left.len() as u64);
    fs.commit().unwrap();
    assert_eq!(sink.last_manifest().old_epochs, []);
    settle(&mut fs, &sink);
    watch.assert_nothing_wrong();
    assert_clean(&store, "r", keep);
}

/// Many owners, none of which stays for as long as the settling time: each
/// epoch is still searched at least twice, also for what arrives late, and
/// leaves the list.
#[test]
fn short_ownerships_settle_all_epochs() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, sink, keep) = sparse_volume(store.clone(), "r");
    let (keys, _) = log_of(&store, "r");
    let mut last = sink.last_manifest();
    drop((fs, sink));
    let watch = Watch::new(store.clone(), "r");
    // Long for the turn of one owner, also on a slow machine.
    let settle_delay = Duration::from_secs(5);
    let policy = GcPolicy {
        settle_delay,
        ..manual()
    };
    let (mut left, mut longest) = (Vec::new(), 0);
    let mut leave = |m: &Manifest, n: u64| {
        let next = m.next_block.div_ceil(m.segment_blocks as u64);
        for k in [
            keys.segment(m.epoch, next + n),
            keys.pack(&compacted(m.epoch, m.generation, 9 + n as u32)),
        ] {
            store.put_create(&k, pack_of(&k, 0)).unwrap();
            left.push(k);
        }
    };
    for i in 0..50 {
        let began = Instant::now();
        leave(&last, 0);
        let old = last;
        let (mut fs, sink) =
            open_volume(watch.clone(), "r", test_id("v"), &format!("o{i}")).unwrap();
        sink.set_gc_policy(policy.clone());
        // The first search. What is left after it is for the next one to find.
        sink.sweep_orphans().unwrap();
        leave(&old, 1);
        if i % 5 != 0 {
            create(&mut fs, &format!("f{i}"));
        }
        fs.commit().unwrap();
        sink.wait_gc();
        last = sink.last_manifest();
        longest = longest.max(last.old_epochs.len());
        std::thread::sleep(Duration::from_millis(200).saturating_sub(began.elapsed()));
        assert!(sink.last_manifest().epoch == last.epoch && began.elapsed() < settle_delay);
    }
    // Five or six seconds of owners, not all of them.
    assert!((5..45).contains(&longest), "{longest} epochs listed");
    let lists = watch.count(BucketOp::List, "/seg/");
    // Two for each epoch, and one more if it came due between the search of
    // an owner and the pass after its commit: no commit notes that one.
    assert!(lists <= 3 * 50, "{lists} searches");

    let (mut fs, sink) = open_volume(watch.clone(), "r", test_id("v"), "end").unwrap();
    sink.set_gc_policy(policy);
    let until = Instant::now() + Duration::from_secs(20);
    while !sink.last_manifest().old_epochs.is_empty() {
        assert!(Instant::now() < until, "still listed");
        std::thread::sleep(Duration::from_millis(100));
        sink.sweep_orphans().unwrap();
        fs.commit().unwrap();
    }
    settle(&mut fs, &sink);
    for k in &left {
        assert_eq!(store.get(k).unwrap(), None, "{k}");
    }
    watch.assert_nothing_wrong();
    assert_clean(&store, "r", keep);
}

/// If nothing is ever settled the list stays bounded, and fsck finds what
/// the dropped epochs left.
#[test]
fn the_list_of_old_epochs_is_bounded() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, sink, keep) = sparse_volume(store.clone(), "r");
    let (keys, log) = log_of(&store, "r");
    let first = sink.last_manifest();
    drop((fs, sink));
    let next = first.next_block.div_ceil(first.segment_blocks as u64);
    let lost = keys.segment(first.epoch, next);
    store.put_create(&lost, vec![7; 100]).unwrap();
    for i in 0..MAX_OLD_EPOCHS + 10 {
        let (_fs, sink) = open_volume(store.clone(), "r", test_id("v"), &format!("o{i}")).unwrap();
        assert!(sink.last_manifest().old_epochs.len() <= MAX_OLD_EPOCHS);
    }
    let (mut fs, sink) = open_volume(store.clone(), "r", test_id("v"), "end").unwrap();
    sink.set_gc_policy(manual());
    assert_eq!(sink.sweep_orphans().unwrap(), 0);
    settle(&mut fs, &sink);
    assert_eq!(sink.last_manifest().old_epochs, []);
    let n = delete_orphans(&store, &log, &keys, Duration::ZERO, |_| ());
    assert_eq!(n.unwrap(), 1);
    assert_eq!(store.get(&lost).unwrap(), None);
    assert_clean(&store, "r", keep);
}

/// A search that fails is repeated, and the epochs stay listed.
#[test]
fn a_failed_search_is_repeated() {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (fs, sink, _) = sparse_volume(net.clone(), "r");
    let m = sink.last_manifest();
    let (keys, _) = log_of(&(net.clone() as Arc<dyn Bucket>), "r");
    let next = m.next_block.div_ceil(m.segment_blocks as u64);
    for lost in [
        keys.pack(&compacted(m.epoch, m.generation, 50)),
        keys.segment(m.epoch, next),
    ] {
        net.put_create(&lost, pack_of(&lost, 1)).unwrap();
    }
    drop((fs, sink));
    let (mut fs, sink) = open_volume(net.clone(), "r", test_id("v"), "n2").unwrap();
    sink.set_gc_policy(manual());
    sink.wait_gc();
    for (op, part) in [
        (BucketOp::List, "/seg/"),
        (BucketOp::DeleteMany, "/seg/"),
        (BucketOp::List, "/page/"),
        (BucketOp::List, "/pack/"),
        (BucketOp::List, "/cpack/"),
        (BucketOp::Get, "/cpack/"),
    ] {
        net.fail_nth(op, part, 1, Fault::Before);
        assert!(sink.sweep_orphans().is_err());
        fs.commit().unwrap();
        assert_eq!(sink.last_manifest().old_epochs.len(), 1);
    }
    assert_eq!(sink.sweep_orphans().unwrap(), 1);
    fs.commit().unwrap();
    assert_eq!(sink.last_manifest().old_epochs, []);
}

/// A create that died before its manifest left objects under some epochs.
#[test]
fn create_above_leftovers() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (keys, _) = log_of(&store, "r");
    let left = [
        keys.segment(1, 0),
        keys.segment(3, 2),
        keys.pack(&compacted(2, 1, 0)),
        keys.page(&ObjectName {
            epoch: 5,
            gen: 1,
            n: 0,
        }),
    ];
    for k in &left {
        store.put_create(k, pack_of(k, 0)).unwrap();
    }
    let watch = Watch::new(store.clone(), "r");
    let (mut fs, sink) = create_volume(watch.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    // The pass after the first commit would search by the new policy.
    sink.wait_gc();
    sink.set_gc_policy(manual());
    let m = sink.last_manifest();
    let old = |epoch| OldEpoch {
        epoch,
        first_segno: 0,
        copy_from: 0,
        last_gen: 0,
        ended_secs: m.old_epochs[0].ended_secs,
        searched: false,
    };
    assert_eq!(
        (m.epoch, &m.old_epochs[..]),
        (6, &[1, 2, 3, 5].map(old)[..])
    );
    assert_eq!(sink.sweep_orphans().unwrap(), 4);
    create(&mut fs, "f");
    settle(&mut fs, &sink);
    assert_eq!(sink.last_manifest().old_epochs, []);
    for k in &left {
        assert_eq!(store.get(k).unwrap(), None, "{k}");
    }
    watch.assert_nothing_wrong();
    fs.check().unwrap();
}

/// The volume does not cost anything because it is large.
#[test]
fn an_idle_volume_sends_no_requests() {
    let watch = Watch::new(Arc::new(MemObjectStore::new()), "r");
    let (mut fs, sink) = create_volume(watch.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    let policy = GcPolicy {
        orphan_scan_interval: HOUR,
        compact_live_percent: 50,
        merge_objects: 64,
        ..GcPolicy::eager()
    };
    sink.set_gc_policy(policy);
    for i in 0..500 {
        let ino = create(&mut fs, &format!("f{i}"));
        fs.write(ino, 0, &data(1, i)).unwrap();
        fs.commit().unwrap();
    }
    for _ in 0..4 {
        settle(&mut fs, &sink);
        pass(&sink);
    }
    assert!(sink.last_manifest().table.segment_sums().entries >= 500);
    watch.take();
    for _ in 0..20 {
        pass(&sink);
        fs.commit().unwrap();
        sink.wait_gc();
    }
    assert_eq!(watch.take(), []);
}

/// Garbage that only a pin holds back: the pins are read in the passes (for
/// the manifests to trim and for the segments), not at every look for work,
/// and the garbage goes when the pin does.
#[test]
fn a_pin_is_looked_at_once_per_pass() {
    let watch = Watch::new(Arc::new(MemObjectStore::new()), "r");
    let (mut fs, sink) = create_volume(watch.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    sink.set_gc_policy(manual());
    let ino = create(&mut fs, "f");
    fs.write(ino, 0, &data(600, 1)).unwrap();
    fs.commit().unwrap();
    let (keys, _) = log_of(&(watch.clone() as Arc<dyn Bucket>), "r");
    let gen = sink.last_manifest().generation;
    write_pin(watch.as_ref(), &keys, "reader", gen, HOUR).unwrap();
    fs.unlink(ROOT_INO, b"f").unwrap();
    create(&mut fs, "g");
    settle(&mut fs, &sink);
    let dead = |sink: &ObjectVolume| table(watch.inner.as_ref(), "r", sink).dead();
    let held = dead(&sink);
    assert!(!held.is_empty());

    watch.take();
    for _ in 0..20 {
        pass(&sink);
        for _ in 0..10 {
            fs.commit().unwrap();
        }
    }
    let n = watch.count(BucketOp::List, "/pins");
    assert!(n <= 40, "{n} listings of the pins in 20 passes");
    assert_eq!(dead(&sink), held);

    // Only the pass waits for a store that does not list them. The look for
    // work, which holds the filesystem's lock, does not.
    watch.close(BucketOp::List, "/pins", false);
    let looking = {
        let sink = Arc::clone(&sink);
        std::thread::spawn(move || sink.look_at_pins())
    };
    watch.wait_stopped();
    let (done, wait) = std::sync::mpsc::channel();
    let idle = std::thread::spawn(move || {
        for _ in 0..10 {
            fs.commit().unwrap();
        }
        fs.write(ino_of(&fs, "g"), 0, &data(1, 2)).unwrap();
        done.send(()).unwrap();
        fs
    });
    let passed = wait.recv_timeout(Duration::from_secs(20));
    watch.open();
    assert!(passed.is_ok(), "a write waits for the listing");
    let mut fs = idle.join().unwrap();
    looking.join().unwrap().unwrap();

    remove_pin(watch.as_ref(), &keys, "reader").unwrap();
    pass(&sink);
    settle(&mut fs, &sink);
    assert_eq!(dead(&sink), [0; 0]);
    watch.assert_nothing_wrong();
}

/// Small objects full of live blocks are left alone while they are few. Then
/// they are put together, once.
#[test]
fn small_segments_are_put_together() {
    let watch = Watch::new(Arc::new(MemObjectStore::new()), "r");
    let (mut fs, sink) = create_volume(watch.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    // One percent: nothing counts as sparse.
    sink.set_gc_policy(GcPolicy {
        compact_live_percent: 1,
        merge_objects: 16,
        ..manual()
    });
    let small = |sink: &ObjectVolume| sink.last_manifest().table.small();
    let mut files = 0;
    while small(&sink) < 16 {
        assert_eq!(sink.compact().unwrap(), 0);
        assert_eq!(packs(watch.as_ref(), "r"), [""; 0]);
        let f = create(&mut fs, &format!("f{files}"));
        fs.write(f, 0, &data(2, files)).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
        files += 1;
    }
    // The last commit made them enough.
    assert_eq!(packs(watch.as_ref(), "r").len(), 1);
    settle(&mut fs, &sink);
    assert!(table(watch.as_ref(), "r", &sink).moved().len() >= 16);
    assert!(small(&sink) < 8, "{}", small(&sink));
    pass(&sink);
    watch.take();
    for _ in 0..5 {
        pass(&sink);
        settle(&mut fs, &sink);
    }
    assert_eq!(watch.take(), []);
    for i in 0..files {
        let ino = ino_of(&fs, &format!("f{i}"));
        assert!(fs.read(ino, 0, 2 * BLOCK).unwrap() == data(2, i));
    }
    assert_live_map(watch.clone(), "r", "v");
}

/// The compaction takes the table for right, so this is what has to find a
/// table that is wrong: one with a live block too few, and one with a live
/// block too many.
#[test]
fn the_comparison_finds_a_wrong_live_map() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, sink, keep) = sparse_volume(store.clone(), "r");
    let last = sink.last_manifest();
    assert_live_map(store.clone(), "r", "v");
    let (keys, log) = log_of(&store, "r");

    // A live block of the file is marked free.
    let mut wrong = last.next();
    let block = fs.debug_extent_blocks(keep).unwrap()[7];
    wrong.blocks_in_use -= 1;
    let (len, device) = (1, sink.device());
    let table = Arc::make_mut(&mut wrong.table);
    table.record(Change::Free { block, len }).unwrap();
    let at = Stamp {
        epoch: 1,
        gen: wrong.generation,
        secs: 0,
        n: 900,
    };
    let merged = (wrong.table).merge_to(device.as_ref(), at, 0, usize::MAX);
    let merged = merged.unwrap();
    for (name, raw) in merged.pages {
        store.put_create(&keys.page(&name), raw).unwrap();
    }
    wrong.table = Arc::new(merged.root);
    drop((fs, sink));
    log.commit(&last, &wrong).unwrap();
    let e = check_live_map(store.clone(), "r", "v").unwrap_err();
    println!("{e}");

    // What happens if nobody looks: the block is gone with the old object.
    // A read says so, and does not return anything else.
    let (mut fs, sink) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    sink.set_gc_policy(compacting());
    assert!(sink.compact().unwrap() > 0);
    settle(&mut fs, &sink);
    let want: Vec<u8> = (0..3).flat_map(|i| data(20, i)).collect();
    let mut gone = 0;
    for (i, want) in want.chunks(BLOCK).enumerate() {
        match fs.read(keep, (i * BLOCK) as u64, BLOCK) {
            // It may read ahead.
            Err(FsError::Corrupt(e)) => {
                assert!(e.contains(&format!("block {block} ")), "{e}");
                gone += usize::from(i == 7);
            }
            got => assert!(got.unwrap() == want),
        }
    }
    assert_eq!(gone, 1);
    drop((fs, sink));

    // A block that nothing uses is not on the list of those to free.
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink, keep) = sparse_volume(store.clone(), "r");
    fs.write(keep, 0, &data(5, 9)).unwrap();
    fs.commit().unwrap();
    let last = sink.last_manifest();
    drop((fs, sink));
    assert_live_map(store.clone(), "r", "v");
    let mut wrong = last.next();
    let list = wrong.deferred_free.iter_mut().find(|l| !l.is_empty());
    list.unwrap().pop();
    let (_, log) = log_of(&store, "r");
    log.commit(&last, &wrong).unwrap();
    check_live_map(store, "r", "v").unwrap_err();
}

/// The reply to the upload of a pack is lost, so the pack is given up, and
/// a manifest that lists it for deletion is on its way. Meanwhile the same
/// segments are moved again from the same generation. The delete comes
/// when that second pack is in use, and must not hit it.
#[test]
fn a_late_delete_hits_no_new_pack() {
    let watch = Watch::new(Arc::new(MemObjectStore::new()), "r");
    let net = Arc::new(FaultBucket::new(watch.clone()));
    let (mut fs, sink, keep) = sparse_volume(net.clone(), "r");
    sink.set_gc_policy(compacting());
    net.fail_nth(BucketOp::PutCreate, "/cpack/", 1, Fault::After);
    assert!(sink.compact().is_err());
    let first = packs(watch.as_ref(), "r");
    assert_eq!(first.len(), 1);

    let from = sink.last_manifest().generation;
    create(&mut fs, "f");
    drop_manifest(&net);
    assert!(fs.commit().is_err());
    assert!(sink.compact().unwrap() > 0);
    watch.close(BucketOp::DeleteMany, "/cpack/", false);
    fs.commit().unwrap();
    let mut generations = 0;
    let now = |sink: &ObjectVolume| table(watch.inner.as_ref(), "r", sink);
    while now(&sink).moved().is_empty() {
        create(&mut fs, &format!("g{generations}"));
        fs.commit().unwrap();
        generations += 1;
        assert!(generations < 5);
    }
    let m = now(&sink);
    assert!(m.garbage().contains(&first[0]), "{:?}", m.garbage());
    let (keys, _) = log_of(&(watch.clone() as Arc<dyn Bucket>), "r");
    let lost = keys.parse_pack(&first[0]).unwrap();
    let new = keys.parse_pack(&m.moved()[0].1).unwrap();
    assert_eq!((lost.gen, new.gen), (from, from));
    assert_ne!(lost.n, new.n);
    for i in 0..3 {
        create(&mut fs, &format!("h{i}"));
        fs.commit().unwrap();
    }
    watch.wait_stopped();
    watch.open();
    settle(&mut fs, &sink);
    watch.assert_nothing_wrong();
    assert!(!packs(watch.as_ref(), "r").contains(&first[0]));
    assert_kept(&fs, keep);
    drop((fs, sink));
    assert_clean(&(watch as Arc<dyn Bucket>), "r", keep);
}

/// The owner dies while a compaction runs that began several generations
/// ago: the manifests say from which generation on to look for its pack.
#[test]
fn the_pack_of_a_long_compaction_is_found() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let watch = Watch::new(store.clone(), "r");
    let (mut fs, sink, keep) = sparse_volume(watch.clone(), "r");
    sink.set_gc_policy(compacting());
    let from = sink.last_manifest().generation;
    watch.close(BucketOp::PutCreate, "/cpack/", true);
    let walker = {
        let sink = Arc::clone(&sink);
        std::thread::spawn(move || sink.compact())
    };
    watch.wait_stopped();
    for i in 0..5 {
        create(&mut fs, &format!("f{i}"));
        fs.commit().unwrap();
        assert_eq!(sink.last_manifest().copy_from, from);
    }
    let lost = packs(store.as_ref(), "r");
    assert_eq!(lost.len(), 1);

    let watch2 = Watch::new(store.clone(), "r");
    let (mut fs2, sink2) = open_volume(watch2.clone(), "r", test_id("v"), "n2").unwrap();
    let m = sink2.last_manifest();
    assert_eq!(m.generation, from + 6);
    assert_eq!(m.old_epochs[0].copy_from, from);
    assert_eq!(m.copy_from, m.generation);
    // The old owner goes on uploading and finds out at its next commit.
    watch.open();
    assert!(walker.join().unwrap().unwrap() > 0);
    create(&mut fs, "late");
    assert!(matches!(fs.commit(), Err(FsError::Fenced)));

    sink2.set_gc_policy(manual());
    assert!(sink2.sweep_orphans().unwrap() >= 1);
    settle(&mut fs2, &sink2);
    assert_eq!(packs(store.as_ref(), "r"), [""; 0]);
    watch2.assert_nothing_wrong();
    assert_clean(&store, "r", keep);
}

/// A pack that no commit can use, or whose upload has an unknown outcome,
/// is retired by the next commit, also on an idle volume.
#[test]
fn own_abandoned_packs_are_deleted() {
    for exists in [false, true] {
        let watch = Watch::new(Arc::new(MemObjectStore::new()), "r");
        let net = Arc::new(FaultBucket::new(watch.clone()));
        let (mut fs, sink, keep) = sparse_volume(net.clone(), "r");
        sink.set_gc_policy(compacting());
        if exists {
            // The pack is fine but comes too late.
            let gen = sink.last_manifest().generation;
            assert!(sink.compact().unwrap() > 0);
            fs.commit().unwrap();
            assert!(sink.compact_as_of(gen).unwrap() > 0);
        } else {
            net.fail_nth(BucketOp::PutCreate, "/cpack/", 1, Fault::After);
            assert!(sink.compact().is_err());
        }
        let used = table(watch.as_ref(), "r", &sink).moved();
        let mut useless = packs(watch.as_ref(), "r");
        useless.retain(|k| used.iter().all(|(_, pack, _)| pack != k));
        assert!(!useless.is_empty());
        // Nothing but an idle commit.
        fs.commit().unwrap();
        let garbage = table(watch.as_ref(), "r", &sink).garbage();
        assert!(useless.iter().all(|k| garbage.contains(k)), "{garbage:?}");
        settle(&mut fs, &sink);
        for k in &useless {
            assert_eq!(watch.get(k).unwrap(), None, "{k}");
        }
        let now = table(watch.as_ref(), "r", &sink);
        assert_eq!(now.undeleted(watch.as_ref()), [""; 0]);
        let gen = sink.last_manifest().generation;
        fs.commit().unwrap();
        assert_eq!(sink.last_manifest().generation, gen, "no idle commits");
        watch.assert_nothing_wrong();
        assert_clean(&(watch as Arc<dyn Bucket>), "r", keep);
    }
}

/// The store says that the pack exists already: it is our own, unless its
/// content differs. If that cannot be found out, it is given up.
#[test]
fn a_pack_that_exists_already() {
    let watch = Watch::new(Arc::new(MemObjectStore::new()), "r");
    let net = Arc::new(FaultBucket::new(watch.clone()));
    let (mut fs, sink, keep) = sparse_volume(net.clone(), "r");
    sink.set_gc_policy(compacting());
    watch.state.lock().unwrap().twice = true;
    net.fail_nth(BucketOp::Get, "/cpack/", 1, Fault::Before);
    assert!(sink.compact().is_err());
    let lost = packs(watch.as_ref(), "r");
    assert_eq!(lost.len(), 1);

    // Another process with the same epoch took the next name.
    let (keys, _) = log_of(&(watch.clone() as Arc<dyn Bucket>), "r");
    let mut name = keys.parse_pack(&lost[0]).unwrap();
    name.n += 1;
    let theirs = keys.pack(&name);
    watch.put(&theirs, vec![1]).unwrap();
    assert_eq!(sink.compact().unwrap(), 0);
    let n = sink.compact().unwrap();
    assert!(n > 0);
    settle(&mut fs, &sink);
    assert_eq!(table(watch.as_ref(), "r", &sink).moved().len(), n);
    assert_eq!(watch.get(&lost[0]).unwrap(), None);
    assert_eq!(watch.get(&theirs).unwrap(), Some(vec![1]));
    watch.delete(&theirs).unwrap();
    watch.assert_nothing_wrong();
    assert_clean(&(watch as Arc<dyn Bucket>), "r", keep);
}

/// An idle volume deletes later what the store refused to delete.
#[test]
fn failed_deletes_are_repeated_while_idle() {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    sink.set_gc_policy(manual());
    let ino = create(&mut fs, "f");
    fs.write(ino, 0, &data(600, 1)).unwrap();
    fs.commit().unwrap();
    sink.wait_gc();
    // Every delete of the commits below fails once.
    for n in 1..=400 {
        net.fail_nth(BucketOp::DeleteMany, "", n, Fault::Before);
    }
    fs.unlink(ROOT_INO, b"f").unwrap();
    settle(&mut fs, &sink);
    let garbage = table(net.as_ref(), "r", &sink).garbage();
    assert!(!garbage.is_empty());
    net.heal();
    sink.set_gc_policy(GcPolicy {
        orphan_scan_interval: Duration::from_millis(100),
        ..GcPolicy::eager()
    });
    sink.start_gc_thread();
    let until = Instant::now() + Duration::from_secs(20);
    while garbage.iter().any(|k| net.get(k).unwrap().is_some()) {
        assert!(Instant::now() < until, "not deleted");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A node looks at the head, sleeps, and takes over a generation that was
/// committed and trimmed meanwhile. What it takes for abandoned uploads of
/// the earlier epoch is live data.
#[test]
fn a_stale_takeover_deletes_nothing() {
    let mem = Arc::new(MemObjectStore::new());
    let store: Arc<dyn Bucket> = mem.clone();
    let (mut fs, sink, keep) = sparse_volume(store.clone(), "r");
    let head = sink.last_manifest().generation;
    let watch = Watch::new(store.clone(), "r");
    watch.close(BucketOp::PutCreate, "/manifest/", false);
    let taker = {
        let bucket: Arc<dyn Bucket> = watch.clone();
        std::thread::spawn(move || open_volume_at(bucket, "r", test_id("v"), "n2", head))
    };
    watch.wait_stopped();
    // Keep the segments, so that the taker can open the old generation.
    sink.set_gc_policy(GcPolicy {
        min_delay: HOUR,
        ..manual()
    });
    let ino = create(&mut fs, "new");
    for i in 0..10 {
        fs.write(ino, i * BLOCK as u64, &data(1, i)).unwrap();
        fs.commit().unwrap();
    }
    assert!(sink.trim_manifests().unwrap() > 0);
    watch.open();
    let (_fs2, sink2) = taker.join().unwrap().unwrap();
    assert_eq!(sink2.last_manifest().generation, head + 1);
    sink2.set_gc_policy(manual());
    let before = mem.object_keys();
    assert_eq!(sink2.sweep_orphans().unwrap(), 0);
    assert_eq!(watch.count(BucketOp::DeleteMany, ""), 0);
    // It may ask for what the first owner has deleted already.
    sink2.collect();
    assert_eq!(mem.object_keys(), before);
    let want: Vec<u8> = (0..10).flat_map(|i| data(1, i)).collect();
    drop((fs, sink));
    let (fs, _) = open_volume_read_only(store, "r", test_id("v"), None).unwrap();
    assert!(fs.read(ino, 0, want.len()).unwrap() == want);
    assert_kept(&fs, keep);
}

/// The full search on demand, while the volume is in use.
#[test]
fn delete_orphans_on_each_store() {
    on_each_store("hk-fsck", |bucket, root| {
        let store = bucket();
        let (mut fs, sink, keep) = sparse_volume(store.clone(), root);
        sink.set_gc_policy(compacting());
        assert!(sink.compact().unwrap() > 0);
        fs.commit().unwrap();
        drop((fs, sink));
        let (mut fs, sink) = open_volume(store.clone(), root, test_id("v"), "n2").unwrap();
        sink.set_gc_policy(GcPolicy {
            min_delay: HOUR,
            ..manual()
        });
        // Only the older manifests name the segment of this file.
        let ino = create(&mut fs, "f");
        fs.write(ino, 0, &data(600, 1)).unwrap();
        fs.commit().unwrap();
        fs.unlink(ROOT_INO, b"f").unwrap();
        settle(&mut fs, &sink);
        assert_eq!(sink.last_manifest().epoch, 2);
        let now = table(store.as_ref(), root, &sink);
        assert!(!now.moved().is_empty() && !now.old_places().is_empty());

        let (keys, log) = log_of(&store, root);
        let page = |epoch| {
            let (gen, n) = (1, 77);
            keys.page(&ObjectName { epoch, gen, n })
        };
        let planted = [
            keys.pack(&compacted(1, 1, 77)),
            page(1),
            keys.segment(1, 0x999),
            // Of the owner's epoch and a later one, and of an unknown form.
            keys.segment(2, 0x999),
            keys.pack(&compacted(2, 1, 77)),
            page(2),
            keys.segment(3, 0x999),
            format!("{}/00000001/junk", keys.seg_root()),
            format!("{}/00000001/junk", keys.page_root()),
        ];
        let all = || store.list_after(keys.base(), None).unwrap();
        let before = all();
        for k in &planted {
            store.put_create(k, vec![7; 100]).unwrap();
        }
        let mut seen = Vec::new();
        let n = delete_orphans(&store, &log, &keys, Duration::ZERO, |k| {
            seen.push(k.to_string())
        });
        assert_eq!(n.unwrap(), 3);
        assert_eq!(seen, planted[..3]);
        let mut want = [&before[..], &planted[3..]].concat();
        want.sort();
        assert_eq!(all(), want);
        for k in &planted[3..] {
            store.delete(k).unwrap();
        }
        assert_clean(&store, root, keep);
    });
}

/// An object that only an older retained manifest names stays, and one that
/// appeared during the wait does.
#[test]
fn delete_orphans_spares_readers_and_new_uploads() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, sink, _) = sparse_volume(store.clone(), "r");
    let last = sink.last_manifest();
    drop((fs, sink));
    let (keys, log) = log_of(&store, "r");
    // The next manifest forgets a segment and all pages, without deleting
    // them.
    let mut next = last.takeover("n2");
    let Table {
        mut segments,
        packs,
        ..
    } = Table::read(store.as_ref(), &keys, &last);
    segments.retain(|_, e| e.dead.is_none());
    let own = |e: &Entry| matches!(e.at, Location::Own { .. });
    let (segno, forgotten) = segments.iter().find(|(_, e)| own(e)).unwrap();
    let (segno, forgotten) = (*segno, *forgotten);
    segments.remove(&segno);
    let mut table = TableRoot::new(512, 0);
    let mut numbers = BTreeMap::new();
    for (segno, mut entry) in segments {
        if let Location::Pack { no, .. } = &mut entry.at {
            *no = *numbers.entry(*no).or_insert_with(|| {
                let (name, len) = (packs[no].name, packs[no].len);
                let no = table.next_pack();
                table.record(Change::Pack { no, name, len }).unwrap();
                no
            });
        }
        table.record(Change::Add { segno, entry }).unwrap();
    }
    next.table = Arc::new(table);
    next.blocks_in_use -= forgotten.live.count() as u64;
    log.commit(&last, &next).unwrap();
    let key = keys.location(segno, &forgotten.at);
    let run = |delay| delete_orphans(&store, &log, &keys, delay, |_| ()).unwrap();
    assert_eq!(run(Duration::ZERO), 0);
    assert!(store.get(&key).unwrap().is_some());

    let late = keys.segment(1, 0x999);
    // It arrives between the first listing and the second.
    let watch = Watch::new(store.clone(), "r");
    watch.close(BucketOp::List, "/page", true);
    let bucket: Arc<dyn Bucket> = watch.clone();
    std::thread::scope(|s| {
        s.spawn(|| {
            watch.wait_stopped();
            store.put_create(&late, vec![1]).unwrap();
            watch.open();
        });
        let n = delete_orphans(&bucket, &log, &keys, Duration::ZERO, |_| ());
        assert_eq!(n.unwrap(), 0);
    });
    assert_eq!(run(Duration::ZERO), 1);
    assert_eq!(store.get(&late).unwrap(), None);

    // A page of the newest table that cannot be read: nothing is deleted. One
    // of an older table was collected, and no reader needs that any more.
    let extra = keys.segment(1, 0x998);
    store.put_create(&extra, vec![1]).unwrap();
    let mut other = next.next();
    let segno = other.next_block / 512;
    let entry = forgotten;
    let mut table = TableRoot::clone(&next.table);
    table.record(Change::Add { segno, entry }).unwrap();
    let at = Stamp {
        epoch: 2,
        gen: other.generation,
        secs: 0,
        n: 0,
    };
    let merged = table.merge_to(&NoPages, at, 0, usize::MAX).unwrap();
    other.next_block += 512;
    other.blocks_in_use += forgotten.live.count() as u64;
    other.table = Arc::new(merged.root);
    log.commit(&next, &other).unwrap();
    let all = || delete_orphans(&store, &log, &keys, Duration::ZERO, |_| ());
    let e = all().unwrap_err();
    assert!(e.to_string().contains("/page/"), "{e}");
    assert!(store.get(&extra).unwrap().is_some());
    let mut newest = other.next();
    newest.table = Arc::clone(&next.table);
    newest.blocks_in_use = next.blocks_in_use;
    log.commit(&other, &newest).unwrap();
    assert_eq!(all().unwrap(), 1);
    assert_eq!(store.get(&extra).unwrap(), None);
    assert!(store.get(&key).unwrap().is_some(), "`last` names it");

    // Once that manifest is gone, nothing can need the segment.
    log.trim_below(next.generation).unwrap();
    assert!(run(Duration::ZERO) >= 2);
    assert_eq!(store.get(&key).unwrap(), None);
}

struct NoPages;

impl PageSource for NoPages {
    fn page(&self, r: &PageRef) -> Result<Arc<Page>, TableError> {
        panic!("{r:?}")
    }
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

/// Block contents (salt, index) of each file.
type Model = BTreeMap<String, Vec<(u64, usize)>>;

fn content(blocks: &[(u64, usize)]) -> Vec<u8> {
    let block = |&(salt, i): &(u64, usize)| data(i + 1, salt).split_off(i * BLOCK);
    blocks.iter().flat_map(block).collect()
}

fn read_all(fs: &Fs) -> BTreeMap<String, Vec<u8>> {
    let mut all = BTreeMap::new();
    for i in 0..8 {
        let name = format!("f{i}");
        if let Some((ino, _)) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap() {
            all.insert(name, fs.read(ino, 0, 400 * BLOCK).unwrap());
        }
    }
    all
}

fn contents(m: &Model) -> BTreeMap<String, Vec<u8>> {
    m.iter().map(|(n, b)| (n.clone(), content(b))).collect()
}

/// Random work with snapshots, failing requests, compactions, takeovers and a
/// pinned reader. The store refuses to delete what the newest manifest or the
/// pinned one needs. Every new owner finds a state that was committed, and a
/// table that is right for every block of all trees.
fn random_work(seed: u64) -> [usize; 5] {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let watch = Watch::new(Arc::new(MemObjectStore::new()), "r");
    let policy = GcPolicy {
        orphan_scan_interval: Duration::ZERO,
        compact_after: 0,
        merge_objects: 8,
        ..compacting()
    };
    let mut net = Arc::new(FaultBucket::new(watch.clone()));
    let (mut fs, mut sink) = create_volume(net.clone(), "r", test_id("v"), "n0", SIZE).unwrap();
    sink.set_gc_policy(policy.clone());
    let mut model = Model::new();
    // The last acknowledged state, and those that may be committed.
    let mut possible = vec![model.clone()];
    let (mut owners, mut swept, mut failed) = (0, 0, 0);
    // The generation that a reader has pinned, and what is in it.
    let mut reader: Option<(u64, Model)> = None;
    let mut read = 0;
    let store: Arc<dyn Bucket> = watch.clone();
    let check_reader = |(gen, model): &(u64, Model)| {
        let (fs, _) = open_volume_read_only(store.clone(), "r", test_id("v"), Some(*gen)).unwrap();
        assert!(read_all(&fs) == contents(model), "generation {gen}");
        fs.check().unwrap();
    };
    for step in 0..700u64 {
        let name = format!("f{}", rng.below(8));
        match rng.below(23) {
            0..=6 => {
                let ino = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
                let ino = match ino {
                    Some((ino, _)) => ino,
                    None => create(&mut fs, &name),
                };
                let file = model.entry(name).or_default();
                let at = rng.below(file.len() as u64 + 1) as usize;
                // Short ones with a segment for each make packs.
                let most = [20, 20, 120][rng.below(3) as usize];
                let len = (1 + rng.below(most) as usize).min(400 - at);
                let new = data(len, step);
                fs.write(ino, (at * BLOCK) as u64, &new).unwrap();
                if most == 20 {
                    fs.debug_close_segment();
                }
                file.resize(file.len().max(at + len), (0, 0));
                for (i, b) in file[at..at + len].iter_mut().enumerate() {
                    *b = (step, i);
                }
            }
            7 => {
                if model.remove(&name).is_some() {
                    fs.unlink(ROOT_INO, name.as_bytes()).unwrap();
                }
            }
            8..=13 => {
                possible.push(model.clone());
                match fs.commit() {
                    Ok(()) => possible = vec![model.clone()],
                    Err(FsError::Fenced) => panic!("fenced without another owner"),
                    Err(_) => failed += 1,
                }
            }
            20 => match fs.snapshot_list().unwrap() {
                snaps if snaps.len() < 3 => {
                    fs.snapshot_create(format!("{step}").as_bytes()).unwrap();
                }
                snaps => {
                    let i = rng.below(snaps.len() as u64) as usize;
                    fs.snapshot_delete(snaps[i].0).unwrap();
                }
            },
            21 | 22 => match reader.take() {
                Some(r) => {
                    check_reader(&r);
                    remove_pin(watch.inner.as_ref(), &watch.keys, "reader").unwrap();
                    read += 1;
                }
                None => {
                    possible.push(model.clone());
                    if fs.commit().is_ok() {
                        possible = vec![model.clone()];
                        let gen = sink.last_manifest().generation;
                        write_pin(watch.inner.as_ref(), &watch.keys, "reader", gen, HOUR).unwrap();
                        reader = Some((gen, model.clone()));
                    }
                }
            },
            14 | 15 => {
                // The compaction goes by the table alone.
                assert_live_map(store.clone(), "r", "v");
                let _ = sink.compact();
            }
            16 => swept += sink.sweep_orphans().unwrap_or(0),
            17 | 18 => {
                let (op, part) = [
                    (BucketOp::PutCreate, "/manifest/"),
                    (BucketOp::PutCreate, "/seg/"),
                    (BucketOp::PutCreate, "/pack/"),
                    (BucketOp::PutCreate, "/cpack/"),
                    (BucketOp::PutCreate, "/page/"),
                    (BucketOp::Delete, ""),
                    (BucketOp::DeleteMany, ""),
                    (BucketOp::List, ""),
                ][rng.below(8) as usize];
                let fault = [Fault::Before, Fault::After][rng.below(2) as usize];
                net.fail_nth(op, part, 1 + rng.below(3) as usize, fault);
                if part == "/manifest/" {
                    // The owner does not find out what became of it.
                    net.fail_nth(BucketOp::Get, part, 1, Fault::Before);
                }
            }
            _ => {
                // The owner is gone; its background work may go on.
                let old = (fs, sink);
                net = Arc::new(FaultBucket::new(watch.clone()));
                owners += 1;
                let node = format!("n{owners}");
                (fs, sink) = open_volume(net.clone(), "r", test_id("v"), &node).unwrap();
                // The settling time is longer than any upload of the old
                // one: before this, the delays are those of the default.
                old.1.wait_gc();
                drop(old);
                sink.set_gc_policy(policy.clone());
                let found = read_all(&fs);
                let state = possible.iter().rev().find(|m| contents(m) == found);
                model = state.expect("a state that was committed").clone();
                possible = vec![model.clone()];
                fs.check().unwrap();
            }
        }
    }
    net.heal();
    if let Some(r) = reader {
        check_reader(&r);
        remove_pin(watch.inner.as_ref(), &watch.keys, "reader").unwrap();
    }
    fs.commit().unwrap();
    sink.set_gc_policy(manual());
    settle(&mut fs, &sink);
    sink.sweep_orphans().unwrap();
    settle(&mut fs, &sink);
    watch.assert_nothing_wrong();
    drop((fs, sink));
    let (fs, m) = open_volume_read_only(store.clone(), "r", test_id("v"), None).unwrap();
    assert!(read_all(&fs) == contents(&model));
    fs.check().unwrap();
    let a = audit_segments(&store, &log_of(&store, "r").0, &m).unwrap();
    assert_eq!((a.missing, a.unreferenced), (vec![], vec![]), "seed {seed}");
    assert_eq!(a.wrong_packs, [""; 0], "seed {seed}");
    let packs = watch.count(BucketOp::PutCreate, "/pack/");
    // Also those of the passes in the background, which may come first.
    let compacted = watch.count(BucketOp::PutCreate, "/cpack/");
    println!(
        "seed {seed}: {owners} takeovers, {packs} packs, {compacted} of the compaction, {swept} \
         swept, {failed} failed commits, {read} pins"
    );
    [owners, packs, compacted, failed, read]
}

#[test]
fn nothing_needed_is_ever_deleted() {
    for seed in 1..=4 {
        let [owners, packs, compacted, failed, read] = random_work(seed);
        assert!(owners > 5 && packs > 20 && compacted > 5 && failed > 5 && read > 5);
    }
}

/// New seeds for `CHURNFS_COMPACT_SECS` seconds. The log names each seed.
#[test]
#[ignore = "nightly"]
fn nothing_needed_is_ever_deleted_nightly() {
    let secs = std::env::var("CHURNFS_COMPACT_SECS").map_or(60, |s| s.parse().unwrap());
    let (until, mut sums) = (Instant::now() + Duration::from_secs(secs), [0; 5]);
    let first = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    let first = first.unwrap().as_secs();
    let mut runs = 0;
    while Instant::now() < until {
        eprintln!("seed {}", first + runs);
        let counts = random_work(first + runs);
        (0..5).for_each(|i| sums[i] += counts[i]);
        runs += 1;
    }
    println!("{runs} volumes: {sums:?}");
    assert!(runs > 0 && sums[2] > 5 * runs as usize, "{sums:?}");
}
