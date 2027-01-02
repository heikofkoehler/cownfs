//! Plan step 1d: object volumes in the engine. Format, commit, reopen
//! (takeover), fencing, timestamps across owners, synthesized free
//! space, crash enumeration over PUT boundaries, and the server's
//! three-phase commit racing writers.
//!
//! Tests marked "on each store" also run against S3/RustFS when one is
//! reachable (see `common`); `e2e/run.sh --object` runs them there.

mod common;

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, RwLock};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_core::health::missing_object;
use churnfs_core::volume::CHANGE_STEP;
use churnfs_object::keys::test_id;
use churnfs_object::manifest::ManifestLog;
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, CreateError, ETag, MemObjectStore,
    VolumeKeys,
};
use common::on_each_store;

const SIZE: u64 = 1 << 20; // logical blocks (4 GiB)

fn pattern(len: usize, salt: u8) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 ^ salt).collect()
}

fn commit(fs: &mut Fs) -> Result<(), FsError> {
    fs.commit()
}

/// The object-storage e2e scenario on the new format: format, write,
/// snapshot, commit, reopen elsewhere, verify, mutate, reopen, verify.
#[test]
fn volume_lifecycle_on_each_store() {
    on_each_store("vol-lifecycle", |bucket, root| {
        let (mut fs, sink) =
            create_volume(bucket(), root, test_id("vol-a"), "node-1", SIZE).unwrap();
        assert!(fs.is_volume());
        assert_eq!(sink.last_manifest().generation, 1);
        let dir = fs.mkdir(ROOT_INO, b"data", 0o755, 1000, 1000).unwrap();
        let small_ino = fs.create(dir, b"hello.txt", 0o644, 1000, 1000).unwrap();
        fs.write(small_ino, 0, b"hello volume").unwrap();
        let big_ino = fs.create(dir, b"big.bin", 0o644, 1000, 1000).unwrap();
        let mut big = pattern(700 * 4096 + 123, 1); // spans two segments
        fs.write(big_ino, 0, &big).unwrap();
        fs.write(big_ino, 4096, &[0xAA; 100]).unwrap();
        big[4096..4196].fill(0xAA);
        let snap = fs.snapshot_create(b"snap1").unwrap();
        commit(&mut fs).unwrap();
        fs.check().unwrap();
        let gen = fs.generation();
        drop(fs);

        // Another node takes over: new generation, new epoch.
        let (mut fs, sink) = open_volume(bucket(), root, test_id("vol-a"), "node-2").unwrap();
        let m = sink.last_manifest();
        assert_eq!(m.generation, gen + 1);
        assert_eq!(m.owner, "node-2");
        assert_eq!(fs.read(small_ino, 0, 12).unwrap(), b"hello volume");
        assert_eq!(fs.read(big_ino, 0, big.len()).unwrap(), big);
        assert_eq!(fs.snapshot_read(snap, big_ino, 0, big.len()).unwrap(), big);
        fs.check().unwrap();

        fs.unlink(dir, b"hello.txt").unwrap();
        fs.write(big_ino, 0, b"v2").unwrap();
        big[..2].copy_from_slice(b"v2");
        commit(&mut fs).unwrap();
        fs.check().unwrap();
        drop(fs);

        // The first node restarts: it reclaims the volume the same way.
        let (mut fs, sink) = open_volume(bucket(), root, test_id("vol-a"), "node-1").unwrap();
        assert!(sink.last_manifest().epoch > m.epoch);
        assert_eq!(fs.lookup(dir, b"hello.txt").unwrap(), None);
        assert_eq!(fs.read(big_ino, 0, big.len()).unwrap(), big);
        assert_eq!(
            fs.snapshot_read(snap, small_ino, 0, 12).unwrap(),
            b"hello volume"
        );
        fs.check().unwrap();
        fs.snapshot_delete(snap).unwrap();
        commit(&mut fs).unwrap();
        drop(fs);
        let (fs, m) = open_volume_read_only(bucket(), root, test_id("vol-a"), None).unwrap();
        fs.check().unwrap();
        assert_eq!(fs.read(big_ino, 0, big.len()).unwrap(), big);
        assert!(fs.snapshot_list().unwrap().is_empty());
        assert!(m.blocks_in_use > 0);

        // Write-once audit: every manifest generation exists exactly
        // once, epochs never decrease, and nothing was overwritten (the
        // bucket has no overwrite; a collision would have failed).
        let keys = VolumeKeys::new(root, test_id("vol-a")).unwrap();
        let log = ManifestLog::in_bucket(bucket(), &keys);
        let mut prev: Option<churnfs_object::Manifest> = None;
        for g in 1..=m.generation {
            let cur = log.get(g).unwrap().expect("every generation present");
            if let Some(p) = &prev {
                cur.check_follows(p).unwrap();
            }
            prev = Some(cur);
        }
    });
}

/// The key for the hash of names is made with the volume and stays, whoever
/// owns it. Without it no name would be found.
#[test]
fn the_key_for_names_stays() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let key_of = |sink: &churnfs_object::ObjectVolume| sink.last_manifest().name_key;
    let mut keys = Vec::new();
    for name in ["vol-a", "vol-b"] {
        let id = test_id(name);
        let (mut fs, sink) = create_volume(Arc::clone(&store), "", id, "node-1", SIZE).unwrap();
        keys.push(key_of(&sink));
        fs.create(ROOT_INO, b"a", 0o644, 0, 0).unwrap();
        commit(&mut fs).unwrap();
        assert!(key_of(&sink) == *keys.last().unwrap());
    }
    assert!(keys[0] != keys[1] && keys.iter().all(|k| *k != [0; 16]));
    for node in ["node-2", "node-1"] {
        let (mut fs, sink) = open_volume(Arc::clone(&store), "", test_id("vol-a"), node).unwrap();
        assert!(fs.lookup(ROOT_INO, b"a").unwrap().is_some());
        fs.create(ROOT_INO, node.as_bytes(), 0o644, 0, 0).unwrap();
        commit(&mut fs).unwrap();
        fs.check().unwrap();
        assert!(key_of(&sink) == keys[0]);
    }
}

/// Issue #7: nodes flushed while shared with a snapshot carry refcount 2
/// on the store; after the snapshot is deleted and the volume reopened,
/// copy-on-write must still free them.
#[test]
fn nodes_flushed_while_shared_do_not_leak() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _) =
        create_volume(Arc::clone(&store), "", test_id("vol-a"), "node-1", SIZE).unwrap();
    let ino = fs.create(ROOT_INO, b"a", 0o644, 0, 0).unwrap();
    let snap = fs.snapshot_create(b"s").unwrap();
    commit(&mut fs).unwrap();
    fs.snapshot_delete(snap).unwrap();
    commit(&mut fs).unwrap();
    drop(fs);

    let (mut fs, _) = open_volume(Arc::clone(&store), "", test_id("vol-a"), "node-1").unwrap();
    fs.write(ino, 0, b"x").unwrap();
    commit(&mut fs).unwrap();
    fs.check().unwrap();
}

#[test]
fn create_refuses_existing_volume() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, _) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    drop(fs);
    assert!(matches!(
        create_volume(store.clone(), "r", test_id("v"), "n2", SIZE),
        Err(FsError::AlreadyExists)
    ));
    assert!(matches!(
        open_volume(store, "r", test_id("missing"), "n1"),
        Err(FsError::NotFound)
    ));
}

/// Two nodes on one volume: the later takeover wins. The old owner's
/// next commit is refused by the store, and it refuses all further
/// mutations; nothing it wrote after the takeover is visible.
#[test]
fn replaced_owner_is_fenced_on_each_store() {
    on_each_store("vol-fence", |bucket, root| {
        let (mut a, _) = create_volume(bucket(), root, test_id("vol-f"), "node-a", SIZE).unwrap();
        let ino = a.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        a.write(ino, 0, b"before").unwrap();
        commit(&mut a).unwrap();

        let (mut b, _) = open_volume(bucket(), root, test_id("vol-f"), "node-b").unwrap();

        a.write(ino, 0, b"STALE!").unwrap();
        assert!(matches!(commit(&mut a), Err(FsError::Fenced)));
        assert!(matches!(a.write(ino, 0, b"x"), Err(FsError::Fenced)));
        assert!(matches!(
            a.create(ROOT_INO, b"g", 0o644, 0, 0),
            Err(FsError::Fenced)
        ));

        assert_eq!(b.read(ino, 0, 6).unwrap(), b"before");
        b.write(ino, 0, b"after!").unwrap();
        commit(&mut b).unwrap();
        drop((a, b));
        let (fs, m) = open_volume_read_only(bucket(), root, test_id("vol-f"), None).unwrap();
        assert_eq!(fs.read(ino, 0, 6).unwrap(), b"after!");
        assert_eq!(m.owner, "node-b");
        fs.check().unwrap();
    });
}

/// A new owner whose clock is behind never issues timestamps or change
/// values older than the volume has already issued.
#[test]
fn timestamps_never_decrease_across_owners() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    commit(&mut fs).unwrap();
    drop(fs);

    // Simulate an owner whose clock ran an hour ahead: it committed a
    // high-water mark in the future.
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let log = ManifestLog::in_bucket(store.clone(), &keys);
    let head = log.head(0).unwrap().unwrap();
    let mut ahead = head.takeover("fast-clock");
    let future_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3600;
    ahead.ts_high_water_ns = future_secs * 1_000_000_000;
    ahead.change_counter = ahead.ts_high_water_ns;
    log.commit(&head, &ahead).unwrap();

    let (mut fs, _) = open_volume(store.clone(), "r", test_id("v"), "slow-clock").unwrap();
    let before = fs.getattr(ino).unwrap();
    fs.write(ino, 0, b"x").unwrap();
    let after = fs.getattr(ino).unwrap();
    assert!(after.mtime >= future_secs && after.ctime >= future_secs);
    assert!(after.ctime >= before.ctime);
    assert!(after.change > ahead.change_counter + CHANGE_STEP - 1);
    let g = fs.create(ROOT_INO, b"g", 0o644, 0, 0).unwrap();
    assert!(fs.getattr(g).unwrap().ctime >= future_secs);
    commit(&mut fs).unwrap();
    let m = log.head(0).unwrap().unwrap();
    assert!(m.ts_high_water_ns >= future_secs * 1_000_000_000);
    assert!(m.change_counter > after.change);
}

/// Change a file `n` times; returns every change value it had.
fn values(fs: &mut Fs, ino: u64, n: u8) -> Vec<u64> {
    (0..n)
        .map(|i| {
            fs.write(ino, 0, &[i]).unwrap();
            fs.getattr(ino).unwrap().change
        })
        .collect()
}

/// No change value is given out twice, whatever part of an owner's work was
/// lost: clients would take the old content in their cache for the new one.
#[test]
fn change_values_are_never_used_twice() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let (mut fs, _) = create_volume(store.clone(), "r", test_id("v"), "n0", SIZE).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    commit(&mut fs).unwrap();
    drop(fs);
    // The counter is years ahead of every clock, so that the clock does not
    // hide a mistake.
    let log = ManifestLog::in_bucket(store.clone(), &keys);
    let head = log.head(0).unwrap().unwrap();
    let mut far = head.takeover("fast-clock");
    far.change_counter = 1 << 62;
    log.commit(&head, &far).unwrap();

    let mut issued = Vec::new();
    // Every owner crashes, most without a commit of their own.
    for n in 1..=8 {
        let (mut fs, _) = open_volume(store.clone(), "r", test_id("v"), &format!("n{n}")).unwrap();
        issued.extend(values(&mut fs, ino, 10));
        match n {
            3 => commit(&mut fs).unwrap(),
            // The manifest lands, and the owner dies before it knows. What
            // it gave out during the upload is not in the manifest.
            5 => {
                let p = fs.prepare_sync().unwrap().unwrap();
                issued.extend(values(&mut fs, ino, 10));
                fs.write_sync(&p).unwrap();
                issued.extend(values(&mut fs, ino, 10));
            }
            // The next owner is faster than the upload.
            7 => {
                let p = fs.prepare_sync().unwrap().unwrap();
                issued.extend(values(&mut fs, ino, 10));
                let (mut next, _) = open_volume(store.clone(), "r", test_id("v"), "fast").unwrap();
                issued.extend(values(&mut next, ino, 10));
                assert!(fs.write_sync(&p).is_err(), "the old owner is fenced");
            }
            _ => {}
        }
    }
    let all = issued.len();
    issued.sort_unstable();
    issued.dedup();
    assert_eq!(issued.len(), all, "values were used twice");
}

/// Going back to an older generation: the values of the generations that are
/// given up stay used.
#[test]
fn rollback_does_not_reuse_change_values() {
    let store = Arc::new(MemObjectStore::new());
    let (mut fs, _) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    commit(&mut fs).unwrap();
    let back_to = fs.generation();
    let mut issued = Vec::new();
    for _ in 0..5 {
        issued.extend(values(&mut fs, ino, 100));
        commit(&mut fs).unwrap();
    }
    drop(fs);

    // The older generation in another store.
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let old: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    for key in store.object_keys() {
        if (back_to + 1..=back_to + 5).any(|g| key == keys.manifest(g)) {
            continue;
        }
        let data = store.get(&key).unwrap().unwrap();
        old.put_create(&key, data).unwrap();
    }
    let (mut fs, _) = open_volume(old, "r", test_id("v"), "n2").unwrap();
    assert_eq!(fs.generation(), back_to + 1);
    let highest = *issued.iter().max().unwrap();
    for v in values(&mut fs, ino, 100) {
        assert!(v > highest, "{v} is not above {highest}");
    }
}

/// Free space is synthesized from the logical size: statvfs numbers
/// and ENOSPC follow blocks in use, not block numbers.
#[test]
fn logical_size_bounds_space() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _) = create_volume(store.clone(), "r", test_id("v"), "n1", 300).unwrap();
    assert_eq!(fs.block_count(), 300);
    let free0 = fs.free_block_count();
    assert!(free0 < 300 && free0 > 250, "{free0}");
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let mut written = 0;
    let err = loop {
        match fs.write(ino, written, &[7u8; 4096]) {
            Ok(()) => written += 4096,
            Err(e) => break e,
        }
        assert!(written < 400 * 4096, "never ran out of space");
    };
    assert!(matches!(err, FsError::NoSpace), "{err:?}");
    // A few blocks are kept back for the trees and for deletes.
    let kept = fs.free_block_count();
    assert!(kept < 50, "{kept}");
    fs.truncate(ino, 0).unwrap();
    commit(&mut fs).unwrap();
    fs.check().unwrap();
    drop(fs);
    // The truncated blocks sit in the committed deferred-free queue (a
    // reader of the previous generation may still use them). A new
    // owner releases that queue on open, so the space is back.
    let (mut fs, _) = open_volume(store, "r", test_id("v"), "n2").unwrap();
    assert!(
        fs.free_block_count() > free0 - 10,
        "{}",
        fs.free_block_count()
    );
    fs.write(ino, 0, &[1u8; 100 * 4096]).unwrap();
    commit(&mut fs).unwrap();
    fs.check().unwrap();
}

/// Readers open any committed generation without touching ownership.
#[test]
fn read_only_open_of_older_generation() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, b"one").unwrap();
    commit(&mut fs).unwrap();
    let g1 = fs.generation();
    fs.write(ino, 0, b"two").unwrap();
    commit(&mut fs).unwrap();

    let (old, m) = open_volume_read_only(store.clone(), "r", test_id("v"), Some(g1)).unwrap();
    assert_eq!(m.generation, g1);
    assert_eq!(old.read(ino, 0, 3).unwrap(), b"one");
    let mut old = old;
    assert!(matches!(old.write(ino, 0, b"x"), Err(FsError::ReadOnly)));
    // The writer is unaffected.
    fs.write(ino, 0, b"three").unwrap();
    commit(&mut fs).unwrap();
}

/// The server's commit protocol: commit_async under a read lock, then
/// prepare / write (no lock) / finish, while writers keep mutating in
/// the gaps. Every commit must persist exactly what was sealed, so a
/// reopen at any generation passes check() and the final state matches.
#[test]
fn three_phase_commit_with_concurrent_writers() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, _) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    let fs = Arc::new(RwLock::new(fs));
    let files: Vec<u64> = {
        let mut f = fs.write().unwrap();
        (0..4)
            .map(|i| {
                f.create(ROOT_INO, format!("f{i}").as_bytes(), 0o644, 0, 0)
                    .unwrap()
            })
            .collect()
    };
    let expected = Mutex::new(BTreeMap::<u64, Vec<u8>>::new());
    std::thread::scope(|s| {
        for (w, &ino) in files.iter().enumerate() {
            let (fs, expected) = (&fs, &expected);
            s.spawn(move || {
                for round in 0..60u32 {
                    let data = pattern(
                        3 * 4096 + (round as usize * 37) % 4096,
                        w as u8 ^ round as u8,
                    );
                    let mut f = fs.write().unwrap();
                    f.truncate(ino, 0).unwrap();
                    f.write(ino, 0, &data).unwrap();
                    expected.lock().unwrap().insert(ino, data);
                    drop(f);
                    std::thread::yield_now();
                }
            });
        }
        let fs = &fs;
        s.spawn(move || {
            for _ in 0..40 {
                fs.read().unwrap().commit_async().unwrap();
                std::thread::yield_now();
                let p = fs.write().unwrap().prepare_sync().unwrap();
                if let Some(p) = p {
                    std::thread::yield_now();
                    fs.read().unwrap().write_sync(&p).unwrap();
                    fs.write().unwrap().finish_sync(p).unwrap();
                }
            }
        });
    });
    fs.write().unwrap().commit().unwrap();
    let last = fs.read().unwrap().generation();
    let expected = expected.into_inner().unwrap();
    drop(fs);

    for g in 2..=last {
        let (ro, _) = open_volume_read_only(store.clone(), "r", test_id("v"), Some(g)).unwrap();
        ro.check()
            .unwrap_or_else(|e| panic!("generation {g} fails check: {e:?}"));
    }
    let (ro, _) = open_volume_read_only(store, "r", test_id("v"), None).unwrap();
    for (ino, data) in expected {
        assert_eq!(ro.read(ino, 0, data.len()).unwrap(), data);
    }
}

/// A bucket that records every successful create, in order.
struct RecordingBucket {
    inner: MemObjectStore,
    log: Mutex<Vec<(String, Vec<u8>)>>,
}

impl Bucket for RecordingBucket {
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        let tag = self.inner.put_create_etag(key, data.clone())?;
        self.log.lock().unwrap().push((key.to_string(), data));
        Ok(tag)
    }
    churnfs_object::pass_on!(
        inner: get get_range list_after delete head list_meta get_if_changed put_etag put_if_match
    );
}

/// Crash enumeration over PUT boundaries (design phase 1 test). A
/// workload of commits is recorded as the sequence of objects created.
/// Every prefix of that sequence is a state a crash can leave behind.
/// For each one, the volume must open at the newest manifest present,
/// show exactly the content committed at that generation, pass
/// check(), and accept a new owner that commits without colliding with
/// anything the crashed node uploaded.
#[test]
fn crash_at_every_put_boundary_recovers_last_commit() {
    let rec = Arc::new(RecordingBucket {
        inner: MemObjectStore::new(),
        log: Mutex::new(Vec::new()),
    });
    let (mut fs, _) = create_volume(rec.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    // generation -> (ino -> content) as committed.
    let mut committed: BTreeMap<u64, BTreeMap<u64, Vec<u8>>> = BTreeMap::new();
    committed.insert(fs.generation(), BTreeMap::new());
    let mut state: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    for step in 0..8u8 {
        let name = format!("f{}", step % 3);
        let ino = match fs.lookup(ROOT_INO, name.as_bytes()).unwrap() {
            Some((ino, _)) => ino,
            None => fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap(),
        };
        let data = pattern(4096 * (1 + step as usize % 3) + step as usize, step);
        fs.truncate(ino, 0).unwrap();
        fs.write(ino, 0, &data).unwrap();
        state.insert(ino, data);
        if step == 5 {
            let (f0, _) = fs.lookup(ROOT_INO, b"f0").unwrap().unwrap();
            fs.unlink(ROOT_INO, b"f0").unwrap();
            state.remove(&f0);
        }
        commit(&mut fs).unwrap();
        committed.insert(fs.generation(), state.clone());
    }
    drop(fs);

    let ops = rec.log.lock().unwrap().clone();
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let mut recovered: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();
    for k in 0..=ops.len() {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        for (key, data) in &ops[..k] {
            store.put_create(key, data.clone()).unwrap();
        }
        let head = ManifestLog::in_bucket(store.clone(), &keys)
            .head(0)
            .unwrap();
        let Some(head) = head else {
            // Crashed before the volume existed: nothing to recover.
            continue;
        };
        let want = &committed[&head.generation];
        let (ro, _) = open_volume_read_only(store.clone(), "r", test_id("v"), None).unwrap();
        ro.check()
            .unwrap_or_else(|e| panic!("prefix {k}, generation {}: {e:?}", head.generation));
        for (ino, data) in want {
            assert_eq!(
                &ro.read(*ino, 0, data.len()).unwrap(),
                data,
                "prefix {k} ino {ino}"
            );
        }
        drop(ro);
        // A new owner takes over and commits on top of the crash state.
        let (mut fs, _) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
        let ino = fs.create(ROOT_INO, b"after-crash", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &pattern(5000, 9)).unwrap();
        commit(&mut fs).unwrap();
        fs.check().unwrap();
        recovered.insert(head.generation);
    }
    let all: std::collections::BTreeSet<u64> = committed.keys().copied().collect();
    assert_eq!(
        recovered, all,
        "every committed generation is a recovery point"
    );
}

/// A commit whose upload fails part-way leaves the previous generation
/// intact; after the store heals, the same Fs commits successfully.
#[test]
fn failed_upload_keeps_previous_generation() {
    let store = Arc::new(MemObjectStore::new());
    let (mut fs, _) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, b"one").unwrap();
    commit(&mut fs).unwrap();
    let g = fs.generation();

    fs.write(ino, 0, &pattern(600 * 4096, 3)).unwrap();
    store.fail_creates_after(1);
    assert!(commit(&mut fs).is_err());
    let (ro, m) = open_volume_read_only(store.clone(), "r", test_id("v"), None).unwrap();
    assert_eq!(m.generation, g);
    assert_eq!(ro.read(ino, 0, 3).unwrap(), b"one");
    drop(ro);

    store.heal_creates();
    commit(&mut fs).unwrap();
    assert!(fs.generation() > g);
    let (ro, _) = open_volume_read_only(store, "r", test_id("v"), None).unwrap();
    assert_eq!(ro.read(ino, 0, 600 * 4096).unwrap(), pattern(600 * 4096, 3));
    ro.check().unwrap();
}

/// Several nodes open the same volume at once and keep committing.
/// Every commit a node was told succeeded is the one manifest of its
/// generation, naming that node; every other attempt was refused.
#[test]
fn concurrent_owners_one_winner_per_generation_on_each_store() {
    on_each_store("vol-owners", |bucket, root| {
        let (fs, _) = create_volume(bucket(), root, test_id("vol-o"), "creator", SIZE).unwrap();
        drop(fs);
        let acked = Mutex::new(Vec::<(u64, String)>::new());
        let start = std::sync::Barrier::new(4);
        std::thread::scope(|s| {
            for n in 0..4 {
                let (acked, start) = (&acked, &start);
                let b = bucket();
                s.spawn(move || {
                    let me = format!("node-{n}");
                    start.wait();
                    let Ok((mut fs, _)) = open_volume(b, root, test_id("vol-o"), &me) else {
                        return; // lost the takeover race itself
                    };
                    for i in 0..8u8 {
                        let name = format!("{me}-{i}");
                        let ino = match fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0) {
                            Ok(ino) => ino,
                            Err(FsError::Fenced) => return,
                            Err(e) => panic!("{me}: {e:?}"),
                        };
                        fs.write(ino, 0, &pattern(4096, i)).unwrap();
                        match fs.commit() {
                            Ok(()) => acked.lock().unwrap().push((fs.generation(), me.clone())),
                            Err(FsError::Fenced) => return,
                            Err(e) => panic!("{me}: {e:?}"),
                        }
                    }
                });
            }
        });
        let keys = VolumeKeys::new(root, test_id("vol-o")).unwrap();
        let log = ManifestLog::in_bucket(bucket(), &keys);
        let acked = acked.into_inner().unwrap();
        let mut gens: Vec<u64> = acked.iter().map(|(g, _)| *g).collect();
        gens.sort_unstable();
        gens.dedup();
        assert_eq!(
            gens.len(),
            acked.len(),
            "a generation was acknowledged twice"
        );
        for (g, owner) in &acked {
            assert_eq!(
                &log.get(*g).unwrap().unwrap().owner,
                owner,
                "generation {g}"
            );
        }
        let (ro, _) = open_volume_read_only(bucket(), root, test_id("vol-o"), None).unwrap();
        ro.check().unwrap();
    });
}

/// A write that lands after an empty stage (an idle NFS COMMIT forces one
/// with `mark_txg_dirty`) goes into that commit. Its blocks are then sealed
/// and must not be overwritten in place.
#[test]
fn write_after_empty_stage_is_committed_once() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _sink) =
        create_volume(Arc::clone(&store), "r", test_id("v"), "n1", 1 << 16).unwrap();
    let a = fs.create(ROOT_INO, b"a", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();

    fs.mark_txg_dirty();
    fs.commit_async().unwrap();
    fs.write(a, 0, b"committed").unwrap();
    let prepared = fs.prepare_sync().unwrap().unwrap();
    fs.write(a, 0, b"discarded").unwrap();
    fs.write_sync(&prepared).unwrap();
    fs.finish_sync(prepared).unwrap();

    let (ro, _) = open_volume_read_only(store, "r", test_id("v"), None).unwrap();
    assert_eq!(ro.read(a, 0, 9).unwrap(), b"committed");
}

/// What the next owner finds if an object is gone. It opens the volume, since
/// that reads no tree unless a deletion is unfinished. Without the data of a file only that file cannot be
/// read. Without the nodes every access names the object, a change does
/// nothing, and after the object is back all is as before.
#[test]
fn a_new_owner_and_a_missing_object() {
    let store = Arc::new(MemObjectStore::new());
    let (mut fs, _) = create_volume(store.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    // The first 8 blocks are in the segment of the nodes, and the others fill
    // one, so that has an object of its own.
    let data = pattern(520 * 4096, 1);
    let mut inos = Vec::new();
    for name in [b"a", b"b"] {
        let ino = fs.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &data).unwrap();
        fs.debug_close_segment();
        inos.push(ino);
    }
    fs.commit().unwrap();
    // This writes all nodes again, in another object.
    let c = fs.create(ROOT_INO, b"c", 0o644, 0, 0).unwrap();
    fs.write(c, 0, b"c").unwrap();
    let snapshot = fs.snapshot_create(b"s").unwrap();
    fs.commit().unwrap();
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let object = |n: u64| keys.segment(1, n / 512);
    let of_a = object(fs.debug_extent_blocks(inos[0]).unwrap()[8]);
    let of_b = object(fs.debug_extent_blocks(inos[1]).unwrap()[8]);
    drop(fs);
    let take = |key: &str| {
        let raw = store.get(key).unwrap().unwrap();
        store.delete(key).unwrap();
        raw
    };

    let raw = take(&of_a);
    let (fs, _) = open_volume(store.clone(), "r", test_id("v"), "n2").unwrap();
    let e = io::Error::other(fs.read(inos[0], 8 * 4096, 10).unwrap_err());
    assert_eq!(*missing_object(&e).unwrap().object, *of_a);
    assert!(fs.read(inos[1], 0, data.len()).unwrap() == data);
    drop(fs);
    store.put_create(&of_a, raw).unwrap();

    let nodes: Vec<String> = (store.object_keys().into_iter())
        .filter(|k| (k.contains("/seg/") || k.contains("/pack/")) && *k != of_a && *k != of_b)
        .collect();
    let raw: Vec<_> = nodes.iter().map(|k| (k, take(k))).collect();
    let (mut fs, _) = open_volume(store.clone(), "r", test_id("v"), "n3").unwrap();
    let names_it = |e: FsError| {
        let e = io::Error::other(e);
        let object = missing_object(&e).expect("names the object").object.clone();
        assert!(nodes.iter().any(|k| **k == *object), "{object}");
    };
    names_it(fs.lookup(ROOT_INO, b"a").unwrap_err());
    names_it(fs.create(ROOT_INO, b"d", 0o644, 0, 0).unwrap_err());
    names_it(fs.snapshot_list().unwrap_err());
    names_it(fs.snapshot_delete(snapshot).unwrap_err());
    for (key, raw) in raw {
        store.put_create(key, raw).unwrap();
    }
    assert_eq!(fs.lookup(ROOT_INO, b"d").unwrap(), None);
    assert!(fs.read(inos[0], 0, data.len()).unwrap() == data);
    fs.create(ROOT_INO, b"d", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    drop(fs);
    let (mut fs, _) = open_volume(store.clone(), "r", test_id("v"), "n4").unwrap();
    assert_eq!(fs.snapshot_list().unwrap().len(), 1);
    fs.check().unwrap();

    // The owner dies in the middle of a deletion. To go on with it the next one
    // needs its list. It says each time the same, so that the log of a server
    // that tries again stays short.
    fs.snapshot_delete(snapshot).unwrap();
    fs.sync_txg().unwrap();
    assert!(fs.has_snapshot_work());
    drop(fs);
    let nodes: Vec<String> = (store.object_keys().into_iter())
        .filter(|k| (k.contains("/seg/") || k.contains("/pack/")) && *k != of_a && *k != of_b)
        .collect();
    let raw: Vec<_> = nodes.iter().map(|k| (k, take(k))).collect();
    let open = || match open_volume(store.clone(), "r", test_id("v"), "n5") {
        Ok(_) => panic!("opened without the list of the deletion"),
        Err(e) => e.to_string(),
    };
    let first = open();
    let id = test_id("v");
    let names = format!("volume {id}: r/vol/{id}/");
    assert!(first.contains(&names) && first.contains(" is missing, block "));
    assert_eq!(open(), first);
    for (key, raw) in raw {
        store.put_create(key, raw).unwrap();
    }
    let (mut fs, _) = open_volume(store.clone(), "r", test_id("v"), "n5").unwrap();
    while fs.snapshot_work().unwrap() {}
    fs.commit().unwrap();
    assert!(!fs.has_snapshot_work());
    fs.check().unwrap();
}
