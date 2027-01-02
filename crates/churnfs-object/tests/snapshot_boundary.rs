//! Snapshots of an object volume: what one costs, what it stores about
//! itself, and that it keeps its data through failed commits, new owners,
//! compaction and garbage collection. The rule behind it is at
//! `engine::snapshots::Pinned`; random orders of single steps, with a check of
//! every block, are in `churnfs-core`, engine/snapshot_model.rs.

mod common;

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasher, Hasher};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_object::keys::test_id;
use churnfs_object::sparse_mem::{generated, SparseMemStore};
use churnfs_object::{
    create_volume, debug_create_branch, open_volume, open_volume_read_only, Bucket, BucketOp,
    CreateError, ETag, Fault, FaultBucket, Fetched, GcPolicy, MemObjectStore, ObjectVolume,
    VolumeKeys,
};
use common::live_map::assert_live_map;

const B: usize = 4096;
/// What a commit creates: its blocks, in segments or packs of them, and the
/// manifest.
const PARTS: [&[&str]; 2] = [&["/seg/", "/pack/"], &["/manifest/"]];
const SEGMENT: u64 = 512;

// -- what a snapshot costs ---------------------------------------------------

#[derive(Default)]
struct Counting {
    inner: SparseMemStore,
    gets: AtomicU64,
    puts: AtomicU64,
    bytes: AtomicU64,
}

impl Counting {
    fn counts(&self) -> [u64; 3] {
        [&self.gets, &self.puts, &self.bytes].map(|n| n.load(SeqCst))
    }
    fn count_put(&self, len: usize) {
        self.puts.fetch_add(1, SeqCst);
        self.bytes.fetch_add(len as u64, SeqCst);
    }
}

impl Bucket for Counting {
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.count_put(data.len());
        self.inner.put_create_etag(key, data)
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.gets.fetch_add(1, SeqCst);
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.gets.fetch_add(1, SeqCst);
        self.inner.get_range(key, start, len)
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.count_put(data.len());
        self.inner.put_etag(key, data)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.gets.fetch_add(1, SeqCst);
        self.inner.get_if_changed(key, known)
    }
    churnfs_object::pass_on!(inner: list_after delete head list_meta put_if_match);
}

/// Nothing of the garbage collection may count.
fn quiet() -> GcPolicy {
    GcPolicy {
        min_delay: Duration::from_secs(3600),
        manifest_min_age: Duration::from_secs(3600),
        orphan_scan_interval: Duration::from_secs(3600),
        idle_commit_interval: Duration::from_secs(3600),
        compact_live_percent: 0,
        ..GcPolicy::default()
    }
}

/// GETs, PUTs and bytes added for one snapshot and its commit, in a volume of
/// so many extents that was just opened and has nothing in memory.
fn cost(extents: u64) -> [u64; 3] {
    const WRITE: u64 = 256;
    let store = Arc::new(Counting::default());
    let (mut fs, volume) = create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 31).unwrap();
    volume.set_gc_policy(quiet());
    volume.device().set_cache_segments(16);
    let mut ino = 0;
    for at in (0..extents.next_multiple_of(WRITE)).step_by(WRITE as usize) {
        if at % (1 << 16) == 0 {
            let name = format!("f{at}");
            let uid = (at >> 16) as u32 % 3;
            ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, uid, 0).unwrap();
        }
        let data = generated(at << 20, WRITE as usize);
        fs.write(ino, at % (1 << 16) * B as u64, &data).unwrap();
        if at % (1 << 16) == (1 << 16) - WRITE {
            fs.commit().unwrap();
        }
    }
    fs.commit().unwrap();
    volume.wait_gc();
    drop((fs, volume));

    let (mut fs, volume) = open_volume(store.clone(), "r", test_id("v"), "n1").unwrap();
    volume.set_gc_policy(quiet());
    volume.wait_gc();
    volume.device().set_cache_segments(0);
    let manifest = volume.last_manifest().encode().len();
    let before = store.counts();
    let id = fs.snapshot_create(b"s").unwrap();
    assert_eq!(store.counts()[1], before[1], "a PUT before the commit");
    fs.commit().unwrap();
    volume.wait_gc();
    let mut after = store.counts();
    // The manifest says everything again. How much that was before depends
    // on when the table of segments was last merged, not on the snapshot.
    after[2] -= manifest as u64;
    assert_eq!(
        fs.snapshot_info(id).unwrap().data_blocks,
        extents.next_multiple_of(WRITE)
    );
    [0, 1, 2].map(|i| after[i] - before[i])
}

fn costs_the_same(large: u64) {
    let (small, large) = (cost(1000), cost(large));
    println!("GETs, PUTs, added bytes: {small:?} and {large:?}");
    // A segment and a manifest.
    assert_eq!((small[1], large[1]), (2, 2));
    // The root of the tree of snapshots. With many segments a path of their
    // table says where it is.
    assert!(small[0] == 1 && large[0] <= 4, "{small:?} {large:?}");
    assert!(small[2].abs_diff(large[2]) <= 1024, "{small:?} {large:?}");
}

#[test]
fn creation_cost_is_constant() {
    costs_the_same(1_000_000);
}

#[test]
#[ignore = "takes minutes; run by hand"]
fn creation_cost_is_constant_for_ten_million() {
    costs_the_same(10_000_000);
}

/// GETs for the deletion of the middle one of `snapshots`, between which one
/// block changed, in a volume of so many files that was just opened: until
/// the call returns, and until all is done.
fn deletion_cost(files: u64, snapshots: u64) -> [u64; 2] {
    let store = Arc::new(Counting::default());
    let (mut fs, volume) = create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 31).unwrap();
    volume.set_gc_policy(quiet());
    for n in 0..files {
        let name = format!("f{n}");
        let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &[1; 100]).unwrap();
        if n % 10_000 == 0 {
            fs.commit().unwrap();
        }
    }
    let (ino, _) = fs.lookup(ROOT_INO, b"f7").unwrap().unwrap();
    for n in 0..snapshots {
        fs.snapshot_create(b"s").unwrap();
        fs.write(ino, 0, &[n as u8; 200]).unwrap();
        fs.commit().unwrap();
    }
    volume.wait_gc();
    drop((fs, volume));

    let (mut fs, volume) = open_volume(store.clone(), "r", test_id("v"), "n1").unwrap();
    volume.set_gc_policy(quiet());
    volume.wait_gc();
    volume.device().set_cache_segments(0);
    fs.set_node_cache_cap(1);
    let before = store.counts()[0];
    fs.snapshot_delete(snapshots / 2 + 1).unwrap();
    let call = store.counts()[0] - before;
    while fs.snapshot_work().unwrap() {
        fs.commit().unwrap();
    }
    fs.commit().unwrap();
    volume.wait_gc();
    let all = store.counts()[0] - before;
    if files <= 1000 {
        fs.set_node_cache_cap(100_000);
        fs.check().unwrap();
    }
    [call, all]
}

/// It costs what changed between two snapshots: neither the size of the
/// volume counts nor how many snapshots there are. Only the two trees that say
/// what snapshots have are deeper with more of them: with ten, each is one
/// node.
#[test]
fn deletion_cost_is_that_of_the_change() {
    let small = deletion_cost(1000, 10);
    let many_files = deletion_cost(100_000, 10);
    let many_snapshots = deletion_cost(1000, 1000);
    println!("GETs: {small:?}, {many_files:?}, {many_snapshots:?}");
    assert_eq!(small, many_files);
    assert!(small[1] <= 8, "{small:?}");
    assert!(
        many_snapshots[0] <= 12 && many_snapshots[1] <= 24,
        "{many_snapshots:?}"
    );
}

// -- what is stored ----------------------------------------------------------

/// The manifest counts the nodes of the live trees alone: a volume says the
/// same whether it has snapshots or not.
#[test]
fn live_nodes_are_those_of_the_live_trees() {
    // Both begin with the same one: with the same key for the hash of names.
    let new = Arc::new(MemObjectStore::new());
    drop(create_volume(new.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap());
    let nodes = |snapshots: bool| {
        let store = Arc::new(common::copy_of(&new));
        let (mut fs, mut volume) = open_volume(store.clone(), "r", test_id("v"), "n1").unwrap();
        let mut out = Vec::new();
        for round in 0..4u64 {
            for i in 0..60 {
                let name = format!("{round}-{i}");
                let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
                fs.write(ino, 0, &[round as u8; 5 * B]).unwrap();
            }
            for i in 0..40 * (round > 0) as u64 {
                let name = format!("{}-{i}", round - 1);
                fs.unlink(ROOT_INO, name.as_bytes()).unwrap();
            }
            if snapshots {
                fs.snapshot_create(b"s").unwrap();
            }
            fs.commit().unwrap();
            fs.check().unwrap();
            drop((fs, volume));
            (fs, volume) = open_volume(store.clone(), "r", test_id("v"), "n1").unwrap();
            fs.check().unwrap();
            let roots = volume.last_manifest().roots;
            out.push([&roots.inodes, &roots.dirs, &roots.extents].map(|r| r.live_nodes));
        }
        out
    };
    assert_eq!(nodes(true), nodes(false));
}

/// Volumes of older builds have no companion records, count other nodes, and
/// have names in their keys, or one block in each extent.
#[test]
fn a_volume_of_an_earlier_version_is_refused() {
    let store = Arc::new(MemObjectStore::new());
    let (fs, volume) = create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap();
    let generation = volume.last_manifest().generation;
    drop((fs, volume));
    let key = VolumeKeys::new("r", test_id("v"))
        .unwrap()
        .manifest(generation);
    let mut raw = store.get(&key).unwrap().unwrap();
    assert_eq!(raw[8..12], 5u32.to_le_bytes());
    for version in [1u32, 2, 3, 4] {
        raw[8..12].copy_from_slice(&version.to_le_bytes());
        store.put(&key, raw.clone()).unwrap();
        let what = format!("version {version} is of an earlier version of ChurnFS");
        let keys = store.object_keys();
        let e = open_volume(store.clone(), "r", test_id("v"), "n1")
            .err()
            .unwrap();
        assert!(format!("{e:?}").contains(&what), "{e:?}");
        let e = open_volume_read_only(store.clone(), "r", test_id("v"), None)
            .err()
            .unwrap();
        assert!(format!("{e:?}").contains(&what), "{e:?}");
        assert_eq!(store.object_keys(), keys);
    }
}

// -- a commit that is under way, and new owners ------------------------------

struct Rig {
    net: Arc<FaultBucket>,
    fs: Fs,
    volume: Arc<ObjectVolume>,
    ino: u64,
}

impl Rig {
    /// With a committed file of 8 blocks of ones.
    fn new() -> Self {
        let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
        let (mut fs, volume) =
            create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap();
        volume.set_gc_policy(GcPolicy::eager());
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &[1; 8 * B]).unwrap();
        fs.commit().unwrap();
        volume.wait_gc();
        Rig {
            net,
            fs,
            volume,
            ino,
        }
    }

    /// The owner crashes, or another node takes over.
    fn taken_over(&mut self, node: &str) {
        let (fs, volume) = open_volume(self.net.clone(), "r", test_id("v"), node).unwrap();
        volume.set_gc_policy(GcPolicy::eager());
        volume.wait_gc();
        (self.fs, self.volume) = (fs, volume);
    }

    /// Several commits, so that all that is free gets deleted.
    fn settle(&mut self) {
        while self.fs.snapshot_work().unwrap() {
            self.fs.commit().unwrap();
        }
        for _ in 0..6 {
            self.fs.mark_txg_dirty();
            self.fs.commit().unwrap();
            self.volume.wait_gc();
        }
    }

    fn live(&self) -> Vec<u8> {
        self.fs.read(self.ino, 0, 100 * B).unwrap()
    }

    fn of(&self, snapshot: u64) -> Vec<u8> {
        let fs = &self.fs;
        fs.snapshot_read(snapshot, self.ino, 0, 100 * B).unwrap()
    }

    fn blocks(&self) -> Vec<u64> {
        self.fs.debug_extent_blocks(self.ino).unwrap()
    }

    fn boundary(&self, snapshot: u64) -> u64 {
        self.fs.snapshot_info(snapshot).unwrap().boundary
    }
}

/// A file as it is after `ones`, with `n` in the blocks `at`.
fn with(mut file: Vec<u8>, at: std::ops::Range<usize>, n: u8) -> Vec<u8> {
    file[at.start * B..at.end * B].fill(n);
    file
}

/// What is written before and after a snapshot in one commit does not share
/// a block, although no commit has the first one.
#[test]
fn write_snapshot_and_changes_in_one_commit() {
    let mut r = Rig::new();
    let ones = vec![1; 8 * B];
    r.fs.write(r.ino, 0, &[2; 3 * B]).unwrap();
    let own = r.blocks()[..3].to_vec();
    // Without a snapshot they are written in place.
    r.fs.write(r.ino, 0, &[3; 3 * B]).unwrap();
    assert_eq!(r.blocks()[..3], own);
    let a = r.fs.snapshot_create(b"a").unwrap();
    let (boundary, first) = (r.boundary(a), with(ones, 0..3, 3));
    assert!(boundary % SEGMENT == 0 && own.iter().all(|b| *b < boundary));
    r.fs.write(r.ino, 0, &[4; 2 * B]).unwrap();
    let new = r.blocks();
    assert!(new[..2].iter().all(|b| *b >= boundary), "{new:?}");
    // And these again in place: no snapshot has them.
    r.fs.write(r.ino, 0, &[5; 2 * B]).unwrap();
    assert_eq!(r.blocks(), new);
    r.fs.truncate(r.ino, B as u64 + 7).unwrap();
    let b = r.fs.snapshot_create(b"b").unwrap();
    r.fs.unlink(ROOT_INO, b"f").unwrap();
    for _ in 0..2 {
        assert!(r.of(a) == first);
        assert!(r.of(b) == vec![5; B + 7]);
        r.settle();
        r.fs.check().unwrap();
        r.taken_over("n2");
    }
}

/// A snapshot made during an upload is in the next commit, whatever happens
/// to this one.
#[test]
fn a_snapshot_during_an_upload() {
    for (round, part) in ["/seg/", "/manifest/"].into_iter().enumerate() {
        for fault in [None, Some(Fault::Before), Some(Fault::After)] {
            let mut r = Rig::new();
            r.fs.write(r.ino, 0, &[2; B]).unwrap();
            let p = r.fs.prepare_sync().unwrap().unwrap();
            r.fs.write(r.ino, B as u64, &[3; B]).unwrap();
            let id = r.fs.snapshot_create(b"s").unwrap();
            r.fs.write(r.ino, 0, &[4; 3 * B]).unwrap();
            let staged = with(vec![1; 8 * B], 0..1, 2);
            let snapshot = with(staged.clone(), 1..2, 3);
            let live = with(staged.clone(), 0..3, 4);
            let handle = r.fs.commit_handle(&p).unwrap();
            if let Some(fault) = fault {
                r.net.fail_nth(BucketOp::PutCreate, part, 1, fault);
                // A lost reply may be cleared up at once.
                let done = handle.write();
                assert!(done.is_err() || fault == Fault::After, "{part}");
                r.net.heal();
            }
            handle.write().unwrap();
            r.fs.finish_sync(p).unwrap();
            // The commit has neither the snapshot nor what came after it.
            let (stored, _) =
                open_volume_read_only(r.net.clone(), "r", test_id("v"), None).unwrap();
            assert!(stored.read(r.ino, 0, 8 * B).unwrap() == staged);
            assert_eq!(stored.snapshot_list().unwrap(), []);
            stored.check().unwrap();
            if round == 0 {
                r.settle();
                r.taken_over("n2");
                assert!(r.of(id) == snapshot && r.live() == live, "{part} {fault:?}");
                r.fs.check().unwrap();
            }
            // With a crash before the next commit nobody has heard of it.
            let mut r = r;
            if round == 1 {
                r.taken_over("n2");
                assert!(r.live() == staged);
                assert_eq!(r.fs.snapshot_list().unwrap(), []);
                r.fs.check().unwrap();
            }
        }
    }
    // The upload never ends.
    let mut r = Rig::new();
    r.fs.write(r.ino, 0, &[2; B]).unwrap();
    let _p = r.fs.prepare_sync().unwrap().unwrap();
    r.fs.snapshot_create(b"s").unwrap();
    r.taken_over("n2");
    assert!(r.live() == vec![1; 8 * B]);
    assert_eq!(r.fs.snapshot_list().unwrap(), []);
    r.fs.check().unwrap();
}

/// A new owner writes at once, and uses no number below the boundary.
#[test]
fn a_takeover_keeps_the_boundary() {
    for committed in [false, true] {
        let mut r = Rig::new();
        r.fs.write(r.ino, 0, &[2; 2 * B]).unwrap();
        let old = r.live();
        let id = r.fs.snapshot_create(b"s").unwrap();
        let boundary = r.boundary(id);
        if committed {
            r.fs.commit().unwrap();
        }
        r.taken_over("n2");
        let found = r.fs.snapshot_list().unwrap();
        assert_eq!(found.len(), committed as usize);
        let before = r.live();
        r.fs.write(r.ino, B as u64, &[3; 3 * B]).unwrap();
        let now = with(before, 1..4, 3);
        if committed {
            assert_eq!(r.boundary(id), boundary);
            assert!(r.blocks()[1..4].iter().all(|b| *b >= boundary));
        }
        r.settle();
        r.taken_over("n3");
        assert!(r.live() == now);
        assert!(!committed || r.of(id) == old);
        r.fs.check().unwrap();
    }
}

// -- deletion ----------------------------------------------------------------

/// Snapshots deleted in any order: the others keep their data, and after the
/// last one only the live files have blocks.
#[test]
fn deleted_in_any_order() {
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for order in orders {
        let mut r = Rig::new();
        // The tree of the dead lists stays once there was a snapshot.
        let id = r.fs.snapshot_create(b"s").unwrap();
        r.fs.snapshot_delete(id).unwrap();
        r.settle();
        let alone = r.fs.free_block_count();
        let mut snaps = Vec::new();
        for n in 0..3u8 {
            let id = r.fs.snapshot_create(&[b'a' + n]).unwrap();
            snaps.push((id, r.live()));
            let at = n as u64 * 2 * B as u64;
            r.fs.write(r.ino, at, &[n + 2; 3 * B]).unwrap();
            r.fs.commit().unwrap();
        }
        let live = r.live();
        for (i, n) in order.into_iter().enumerate() {
            r.fs.snapshot_delete(snaps[n].0).unwrap();
            // Young blocks and old ones.
            r.fs.write(r.ino, 0, &live[..4 * B]).unwrap();
            r.settle();
            r.taken_over("n1");
            r.fs.check().unwrap();
            assert!(r.live() == live);
            for n in &order[i + 1..] {
                assert!(r.of(snaps[*n].0) == snaps[*n].1, "{order:?} {i}");
            }
        }
        r.settle();
        assert_eq!(r.fs.free_block_count(), alone, "{order:?}");
    }
}

/// Two snapshots have one boundary if not one block was given out between
/// them, as here: the third goes into the node that was written for the first.
/// Deleting either leaves the other whole.
#[test]
fn two_snapshots_at_one_boundary() {
    for first in [true, false] {
        let mut r = Rig::new();
        let old = r.live();
        r.fs.snapshot_create(b"before").unwrap();
        let a = r.fs.snapshot_create(b"a").unwrap();
        let b = r.fs.snapshot_create(b"b").unwrap();
        assert_eq!(r.boundary(a), r.boundary(b));
        let (gone, kept) = if first { (a, b) } else { (b, a) };
        r.fs.snapshot_delete(gone).unwrap();
        r.fs.write(r.ino, 0, &[2; B]).unwrap();
        let c = r.fs.snapshot_create(b"c").unwrap();
        let young = r.live();
        r.fs.write(r.ino, 0, &[3; 4 * B]).unwrap();
        r.settle();
        r.taken_over("n2");
        assert!(r.of(kept) == old && r.of(c) == young);
        r.fs.check().unwrap();
        r.fs.snapshot_delete(c).unwrap();
        r.settle();
        assert!(r.of(kept) == old);
        r.fs.check().unwrap();
    }
}

/// A deleted snapshot is gone at once, and the deletion goes on wherever the
/// volume goes: after a crash, and on another node.
#[test]
fn a_deletion_goes_on_with_another_owner() {
    let mut r = Rig::new();
    let old = r.live();
    let a = r.fs.snapshot_create(b"a").unwrap();
    r.fs.write(r.ino, 0, &[2; 5 * B]).unwrap();
    let b = r.fs.snapshot_create(b"b").unwrap();
    r.fs.write(r.ino, 0, &[3; 5 * B]).unwrap();
    r.settle();
    r.fs.snapshot_delete(b).unwrap();
    // No part of the deletion is in this commit.
    r.fs.sync_txg().unwrap();
    for node in ["n2", "n3"] {
        assert_eq!(r.fs.snapshot_list().unwrap(), [(a, b"a".to_vec())]);
        let gone = r.fs.snapshot_lookup(b, ROOT_INO, b"f");
        assert!(matches!(gone, Err(FsError::NotFound)), "{gone:?}");
        let again = r.fs.snapshot_delete(b);
        assert!(matches!(again, Err(FsError::NotFound)), "{again:?}");
        assert!(r.fs.has_snapshot_work());
        r.fs.check().unwrap();
        assert!(r.of(a) == old);
        // What a reader sees is the same, and it does not work on it.
        let (stored, _) = open_volume_read_only(r.net.clone(), "r", test_id("v"), None).unwrap();
        assert_eq!(stored.snapshot_list().unwrap(), [(a, b"a".to_vec())]);
        assert!(!stored.has_snapshot_work());
        stored.check().unwrap();
        r.taken_over(node);
    }
    r.settle();
    assert!(!r.fs.has_snapshot_work());
    assert!(r.of(a) == old);
    r.fs.check().unwrap();
    // Nobody gets its number.
    assert!(r.fs.snapshot_create(b"b").unwrap() > b);
    r.fs.snapshot_delete(a).unwrap();
    r.settle();
    r.fs.check().unwrap();
}

/// The store does not answer: a deletion is possible, costs nothing more with
/// each try to commit, and ends when the store is back.
#[test]
fn a_deletion_during_an_outage() {
    let mut r = Rig::new();
    let a = r.fs.snapshot_create(b"a").unwrap();
    r.fs.write(r.ino, 0, &[2; 5 * B]).unwrap();
    r.settle();
    r.net.set_down(true);
    r.fs.snapshot_delete(a).unwrap();
    assert_eq!(r.fs.snapshot_list().unwrap(), []);
    for _ in 0..5 {
        assert!(r.fs.commit().unwrap_err().is_outage());
    }
    r.net.set_down(false);
    r.settle();
    assert!(!r.fs.has_snapshot_work());
    r.taken_over("n2");
    assert!(r.live() == with(vec![1; 8 * B], 0..5, 2));
    r.fs.check().unwrap();
}

/// A planned move: nothing is changed any more once it has begun, and the next
/// owner goes on.
#[test]
fn a_deletion_during_a_planned_move() {
    let mut r = Rig::new();
    let a = r.fs.snapshot_create(b"a").unwrap();
    r.fs.write(r.ino, 0, &[2; 5 * B]).unwrap();
    r.settle();
    r.fs.snapshot_delete(a).unwrap();
    r.volume.begin_handoff("n2").unwrap();
    assert!(!r.fs.snapshot_work().unwrap());
    r.fs.commit().unwrap();
    assert!(!r.fs.has_snapshot_work());
    r.taken_over("n2");
    assert!(r.fs.has_snapshot_work());
    r.settle();
    assert!(!r.fs.has_snapshot_work());
    r.fs.check().unwrap();
}

/// How long one batch holds the lock of the volume, for a snapshot that has
/// `runs` of `len` blocks alone, all over a file, or together with an older
/// one, which gets them all.
fn batch_times(runs: u64, len: u64, older: bool) -> Vec<Duration> {
    let store = Arc::new(SparseMemStore::default());
    let (mut fs, volume) = create_volume(store, "r", test_id("v"), "n1", 1 << 31).unwrap();
    volume.set_gc_policy(quiet());
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let all = runs * 2 * len;
    for at in (0..all).step_by(256) {
        let data = generated(at << 20, 256);
        fs.write(ino, at * B as u64, &data).unwrap();
        if at % (1 << 15) == 0 {
            fs.commit().unwrap();
        }
    }
    if older {
        fs.snapshot_create(b"older").unwrap();
    }
    let id = fs.snapshot_create(b"s").unwrap();
    for i in 0..runs {
        let at = i * 2477 % runs * 2 * len;
        let data = generated((all + at) << 20, len as usize);
        fs.write(ino, at * B as u64, &data).unwrap();
        if i * len % (1 << 15) == 0 {
            fs.commit().unwrap();
        }
    }
    fs.commit().unwrap();
    fs.snapshot_delete(id).unwrap();
    let mut times = Vec::new();
    while fs.has_snapshot_work() {
        let begin = Instant::now();
        fs.snapshot_work().unwrap();
        times.push(begin.elapsed());
        fs.sync_txg().unwrap();
    }
    times
}

/// Run it with --release.
#[test]
#[ignore = "a measurement; run by hand"]
fn how_long_a_batch_holds_the_lock() {
    for (runs, len, older) in [(40_000, 1, false), (40_000, 1, true), (2_000, 512, false)] {
        let mut times = batch_times(runs, len, older);
        times.sort();
        let (half, most) = (times[times.len() / 2], times.last());
        println!(
            "{runs} runs of {len}, to an older one {older}: {} batches, median {half:?}, most {most:?}",
            times.len()
        );
    }
}

// -- against whole copies ----------------------------------------------------

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 8) as usize % n
    }
}

type Files = BTreeMap<String, Vec<u8>>;

#[derive(Clone, Default)]
struct World {
    files: Files,
    snaps: BTreeMap<u64, Files>,
}

fn same(fs: &Fs, world: &World) {
    let root = fs.readdir(ROOT_INO).unwrap();
    assert!(root
        .iter()
        .map(|e| &e.0[..])
        .eq(world.files.keys().map(|n| n.as_bytes())));
    for (name, want) in &world.files {
        let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().unwrap();
        assert!(fs.read(ino, 0, want.len() + 1).unwrap() == *want, "{name}");
    }
    let ids = fs.snapshot_list().unwrap();
    assert!(ids.iter().map(|s| s.0).eq(world.snaps.keys().copied()));
    for (id, files) in &world.snaps {
        let names = fs.snapshot_readdir(*id, ROOT_INO).unwrap();
        assert_eq!(names.len(), files.len());
        for (name, want) in files {
            let found = fs.snapshot_lookup(*id, ROOT_INO, name.as_bytes());
            let (ino, _) = found.unwrap().unwrap();
            let got = fs.snapshot_read(*id, ino, 0, want.len() + 1).unwrap();
            assert!(got == *want, "{name} in snapshot {id}");
        }
    }
    fs.check().unwrap();
}

/// The volume that the one of [`model`] is a branch of. It goes on meanwhile:
/// changes, snapshots and new owners. But it deletes and moves nothing: its
/// branches do not look for a newer table of it yet (item V4.4 of the plan).
struct Parent {
    fs: Fs,
    volume: Arc<ObjectVolume>,
    now: World,
    /// What the branch is of.
    base: u64,
}

impl Parent {
    fn policy() -> GcPolicy {
        GcPolicy {
            min_delay: Duration::from_secs(3600),
            ..GcPolicy::eager()
        }
    }

    fn new(net: &Arc<FaultBucket>, rng: &mut Rng) -> Self {
        let (fs, volume) = create_volume(net.clone(), "r", test_id("p"), "p0", 1 << 20).unwrap();
        volume.set_gc_policy(Self::policy());
        let now = World::default();
        let mut p = Parent {
            fs,
            volume,
            now,
            base: 0,
        };
        for _ in 0..15 {
            p.step(net, rng);
        }
        p.base = p.fs.snapshot_create(b"s").unwrap();
        p.now.snaps.insert(p.base, p.now.files.clone());
        p.fs.commit().unwrap();
        p
    }

    fn step(&mut self, net: &Arc<FaultBucket>, rng: &mut Rng) {
        if rng.below(3) == 0 {
            self.fs.debug_join_extents(1 + rng.below(4) as u64).unwrap();
        }
        let name = format!("f{}", rng.below(5));
        let found = self.fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
        match rng.below(8) {
            0..=2 => {
                let ino = match found {
                    Some((ino, _)) => ino,
                    None => self
                        .fs
                        .create(ROOT_INO, name.as_bytes(), 0o644, 5, 0)
                        .unwrap(),
                };
                let at = rng.below(200) * B;
                let data = vec![100 + rng.below(100) as u8; 1 + rng.below(60 * B)];
                self.fs.write(ino, at as u64, &data).unwrap();
                let file = self.now.files.entry(name).or_default();
                file.resize(file.len().max(at + data.len()), 0);
                file[at..at + data.len()].copy_from_slice(&data);
            }
            3 if found.is_some() => {
                self.fs.unlink(ROOT_INO, name.as_bytes()).unwrap();
                self.now.files.remove(&name).unwrap();
            }
            4 if self.now.snaps.len() < 4 => {
                let id = self.fs.snapshot_create(b"s").unwrap();
                self.now.snaps.insert(id, self.now.files.clone());
            }
            5 => {
                let mut ids = self.now.snaps.keys().copied().filter(|id| *id != self.base);
                if let Some(id) = ids.next() {
                    self.fs.snapshot_delete(id).unwrap();
                    self.now.snaps.remove(&id).unwrap();
                }
            }
            6 if rng.below(4) == 0 => {
                self.fs.commit().unwrap();
                let (fs, volume) = open_volume(net.clone(), "r", test_id("p"), "p1").unwrap();
                volume.set_gc_policy(Self::policy());
                (self.fs, self.volume) = (fs, volume);
            }
            _ => {
                self.fs.snapshot_work().unwrap();
                self.fs.commit().unwrap();
                self.volume.wait_gc();
            }
        }
    }
}

/// Random changes, commits, lost ones, owners that replace each other,
/// compaction and garbage collection, in a new volume or in a branch. Returns
/// how many segments were compacted.
fn model(seed: u64, steps: usize, branch: bool) -> usize {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let inner = Arc::new(MemObjectStore::new());
    let net = Arc::new(FaultBucket::new(inner.clone()));
    let policy = GcPolicy {
        compact_live_percent: 90,
        ..GcPolicy::eager()
    };
    let mut parent = branch.then(|| Parent::new(&net, &mut rng));
    let (v, mut now) = (test_id("v"), World::default());
    let (mut fs, mut volume) = match &parent {
        None => create_volume(net.clone(), "r", v, "n0", 1 << 20).unwrap(),
        Some(p) => {
            now.files = p.now.snaps[&p.base].clone();
            debug_create_branch(net.clone(), "r", test_id("p"), p.base, v, "n0", None).unwrap();
            open_volume(net.clone(), "r", v, "n0").unwrap()
        }
    };
    volume.set_gc_policy(policy.clone());
    // By the generation that holds it.
    let mut stored = HashMap::from([(fs.generation(), now.clone())]);
    let mut compacted = 0;
    for step in 0..steps {
        if let Some(p) = &mut parent {
            p.step(&net, &mut rng);
        }
        if rng.below(3) == 0 {
            fs.debug_join_extents(1 + rng.below(4) as u64).unwrap();
        }
        let name = format!("f{}", rng.below(5));
        let ids: Vec<u64> = now.snaps.keys().copied().collect();
        match rng.below(22) {
            20 | 21 => {
                // A batch that is not in the commit of its own.
                fs.snapshot_work().unwrap();
            }
            0..=7 => {
                let ino = match fs.lookup(ROOT_INO, name.as_bytes()).unwrap() {
                    Some((ino, _)) => ino,
                    None => fs
                        .create(ROOT_INO, name.as_bytes(), 0o644, step as u32 % 3, 0)
                        .unwrap(),
                };
                let at = rng.below(200) * B + [0, 0, 11][rng.below(3)];
                let data = vec![step as u8 + 1; 1 + rng.below(60 * B)];
                fs.write(ino, at as u64, &data).unwrap();
                let file = now.files.entry(name).or_default();
                file.resize(file.len().max(at + data.len()), 0);
                file[at..at + data.len()].copy_from_slice(&data);
            }
            8 | 9 => {
                if let Some(file) = now.files.get_mut(&name) {
                    let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().unwrap();
                    file.truncate(rng.below(file.len() + 1));
                    fs.truncate(ino, file.len() as u64).unwrap();
                }
            }
            10 if now.files.remove(&name).is_some() => {
                fs.unlink(ROOT_INO, name.as_bytes()).unwrap();
            }
            11 | 12 if ids.len() < 5 => {
                let id = fs.snapshot_create(b"s").unwrap();
                now.snaps.insert(id, now.files.clone());
            }
            13 if !ids.is_empty() => {
                let id = ids[rng.below(ids.len())];
                fs.snapshot_delete(id).unwrap();
                now.snaps.remove(&id).unwrap();
            }
            14 => {
                // Maybe with a commit whose end nobody learns.
                if rng.below(2) == 0 && fs.prepare_sync().unwrap().is_some() {
                    // `commit` ends this one, and may begin another.
                    for next in [1, 2] {
                        stored.insert(fs.generation() + next, now.clone());
                    }
                    let parts = PARTS[rng.below(2)];
                    let fault = [Fault::Broken, Fault::After][rng.below(2)];
                    for part in parts {
                        net.fail_nth(BucketOp::PutCreate, part, 1, fault);
                    }
                    let _ = fs.commit();
                    net.heal();
                }
                let node = format!("n{step}");
                (fs, volume) = open_volume(net.clone(), "r", test_id("v"), &node).unwrap();
                volume.set_gc_policy(policy.clone());
                // A new owner begins with a commit that changes nothing.
                let generation = fs.generation();
                now = stored[&(generation - 1)].clone();
                stored = HashMap::from([(generation, now.clone())]);
                same(&fs, &now);
            }
            _ => {
                if rng.below(4) == 0 {
                    for part in PARTS[rng.below(2)] {
                        net.fail_nth(BucketOp::PutCreate, part, 1, Fault::Broken);
                    }
                }
                while fs.commit().is_err() {
                    net.heal();
                }
                net.heal();
                stored.insert(fs.generation(), now.clone());
                volume.wait_gc();
                assert_live_map(inner.clone(), "r", "v");
                compacted += volume.compact().unwrap();
                same(&fs, &now);
            }
        }
    }
    for id in now.snaps.keys() {
        fs.snapshot_delete(*id).unwrap();
    }
    now.snaps.clear();
    while fs.snapshot_work().unwrap() {
        fs.commit().unwrap();
    }
    for _ in 0..30 {
        compacted += volume.compact().unwrap();
        fs.mark_txg_dirty();
        fs.commit().unwrap();
        volume.wait_gc();
    }
    same(&fs, &now);
    // Nothing is kept for the snapshots: the objects hold about the live
    // blocks, and a few more for the last commits.
    let blocks: usize = now.files.values().map(|f| f.len().div_ceil(B)).sum();
    let stored: usize = inner
        .object_keys()
        .iter()
        .filter(|k| {
            if !k.contains(&v.to_string()) {
                return false;
            }
            let blocks = ["/seg/", "/pack/", "/cpack/"];
            blocks.iter().any(|dir| k.contains(dir))
        })
        .map(|k| inner.get(k).unwrap().unwrap().len())
        .sum();
    let most = blocks * B * 100 / 90 + 200 * B;
    assert!(stored < most, "{stored} bytes stored for {blocks} blocks");
    if let Some(p) = &mut parent {
        p.fs.commit().unwrap();
        same(&p.fs, &p.now);
        assert_live_map(inner.clone(), "r", "p");
    }
    compacted
}

/// Run the seeds for which `more` is true. Returns their number.
fn models(first: u64, steps: usize, branch: bool, more: impl Fn(u64) -> bool + Sync) -> u64 {
    let (more, run) = (&more, &AtomicU64::new(0));
    let compacted: usize = std::thread::scope(|s| {
        let parts = (first..first + 4).map(|from| {
            s.spawn(move || {
                let mut compacted = 0;
                for seed in (from..).step_by(4).take_while(|seed| more(*seed)) {
                    run.fetch_add(1, SeqCst);
                    let run = || model(seed, steps, branch);
                    compacted += std::panic::catch_unwind(run).unwrap_or_else(|e| {
                        eprintln!("seed {seed}, {steps} steps");
                        std::panic::resume_unwind(e)
                    });
                }
                compacted
            })
        });
        let parts: Vec<_> = parts.collect();
        parts.into_iter().map(|p| p.join().unwrap()).sum()
    });
    println!("{compacted} segments compacted");
    assert!(compacted > 20, "{compacted}");
    run.load(SeqCst)
}

#[test]
fn snapshots_against_whole_copies() {
    models(0, 60, false, |seed| seed < 40);
}

#[test]
fn a_branch_against_whole_copies() {
    models(0, 60, true, |seed| seed < 40);
}

/// New random seeds for CHURNFS_SNAPSHOT_SECS seconds (default 60), or only the
/// one in CHURNFS_SNAPSHOT_SEED.
#[test]
#[ignore = "nightly"]
fn snapshots_against_whole_copies_nightly() {
    let env = |name| Some(std::env::var(name).ok()?.parse::<u64>().expect(name));
    if let Some(seed) = env("CHURNFS_SNAPSHOT_SEED") {
        model(seed, 200, false);
        model(seed, 200, true);
        return;
    }
    let limit = Duration::from_secs(env("CHURNFS_SNAPSHOT_SECS").unwrap_or(60));
    let first = RandomState::new().build_hasher().finish() >> 32;
    println!("snapshot model: seeds from {first}");
    let begin = Instant::now();
    let n = models(first, 200, false, |_| begin.elapsed() < limit / 2)
        + models(first, 200, true, |_| begin.elapsed() < limit);
    println!("snapshot model: {n} seeds of volumes checked");
}
