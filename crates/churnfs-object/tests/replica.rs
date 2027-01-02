//! Plan step 2b: reader pins and read replicas that follow the
//! manifest log. A pinned reader keeps its segments and manifests; a
//! replica moves to newer generations and releases what it no longer
//! reads; an expired pin does not hold GC back.

mod common;
mod table_common;

use std::sync::{Arc, Mutex};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_core::health::missing_object;
use churnfs_object::keys::test_id;
use churnfs_object::pins::Pin;
use churnfs_object::{
    create_volume, open_replica, Bucket, GcPolicy, MemObjectStore, ObjectVolume, VolumeKeys,
};
use common::on_each_store;
use table_common::Table;

const SIZE: u64 = 1 << 20;
const SEG: usize = 512 * 4096;

fn pattern(len: usize, salt: u8) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 ^ salt).collect()
}

fn settle(fs: &mut Fs, sink: &ObjectVolume) {
    for _ in 0..12 {
        fs.commit().unwrap();
        sink.wait_gc();
    }
}

fn table(bucket: &dyn Bucket, root: &str, sink: &ObjectVolume) -> Table {
    let keys = VolumeKeys::new(root, test_id("v")).unwrap();
    Table::read(bucket, &keys, &sink.last_manifest())
}

/// The replica's served `Fs`, swappable like the server's.
fn served(fs: Fs) -> Arc<Mutex<Fs>> {
    Arc::new(Mutex::new(fs))
}

#[test]
fn replica_follows_the_log_on_each_store() {
    on_each_store("rep-follow", |bucket, root| {
        let (mut fs, _) = create_volume(bucket(), root, test_id("v"), "owner", SIZE).unwrap();
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, b"one").unwrap();
        fs.commit().unwrap();

        let (rfs, replica) = open_replica(bucket(), root, test_id("v"), "replica-1").unwrap();
        let rfs = served(rfs);
        assert_eq!(rfs.lock().unwrap().read(ino, 0, 3).unwrap(), b"one");
        assert_eq!(replica.refresh(|_| panic!("nothing new")).unwrap(), None);

        fs.write(ino, 0, b"two").unwrap();
        let g = fs.create(ROOT_INO, b"g", 0o644, 0, 0).unwrap();
        fs.commit().unwrap();
        let target = Arc::clone(&rfs);
        let got = replica
            .refresh(move |new| *target.lock().unwrap() = new)
            .unwrap();
        assert_eq!(got, Some(fs.generation()));
        let mut r = rfs.lock().unwrap();
        assert_eq!(r.read(ino, 0, 3).unwrap(), b"two");
        assert_eq!(r.lookup(ROOT_INO, b"g").unwrap().map(|e| e.0), Some(g));
        assert!(r.write(ino, 0, b"x").is_err(), "replicas are read-only");
    });
}

#[test]
fn pinned_reader_keeps_its_segments_on_each_store() {
    on_each_store("rep-pin", |bucket, root| {
        let (mut fs, sink) = create_volume(bucket(), root, test_id("v"), "owner", SIZE).unwrap();
        sink.set_gc_policy(GcPolicy::eager());
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        let data = pattern(SEG * 3, 7);
        fs.write(ino, 0, &data).unwrap();
        fs.commit().unwrap();

        let (rfs, replica) = open_replica(bucket(), root, test_id("v"), "replica-1").unwrap();
        let rfs = served(rfs);
        fs.unlink(ROOT_INO, b"f").unwrap();
        settle(&mut fs, &sink);
        // The replica still reads the whole file: its segments stayed.
        // (A fresh replica Fs has no cache, so every read hits the store.)
        assert_eq!(rfs.lock().unwrap().read(ino, 0, data.len()).unwrap(), data);
        let dead = table(bucket().as_ref(), root, &sink).dead();
        assert!(dead.len() >= 3, "{dead:?}");
        let keys = VolumeKeys::new(root, test_id("v")).unwrap();
        for segno in dead {
            let key = keys.segment(1, segno);
            assert!(bucket().get(&key).unwrap().is_some(), "{key} deleted");
        }

        // The replica moves on; the owner may delete now.
        let target = Arc::clone(&rfs);
        replica
            .refresh(move |new| *target.lock().unwrap() = new)
            .unwrap()
            .expect("newer generation");
        // As the next housekeeping pass does.
        sink.look_at_pins().unwrap();
        settle(&mut fs, &sink);
        let now = table(bucket().as_ref(), root, &sink);
        assert_eq!(now.undeleted(bucket().as_ref()), [""; 0]);
        assert_eq!(rfs.lock().unwrap().lookup(ROOT_INO, b"f").unwrap(), None);
        let a = churnfs_object::gc::audit_segments(&bucket(), &keys, &sink.last_manifest());
        let a = a.unwrap();
        assert!(a.missing.is_empty() && a.unreferenced.is_empty(), "{a:?}");

        // Dropping the replica removes its pin.
        drop(replica);
        assert!(bucket()
            .list_after(&keys.pins_dir(), None)
            .unwrap()
            .is_empty());
    });
}

#[test]
fn pinned_manifests_are_not_trimmed() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "owner", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    let (_rfs, replica) = open_replica(store.clone(), "r", test_id("v"), "replica-1").unwrap();
    let pinned = replica.generation();
    for i in 0..20u8 {
        fs.write(ino, 0, &[i; 8]).unwrap();
        fs.commit().unwrap();
        sink.wait_gc();
    }
    sink.trim_manifests().unwrap();
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    assert!(store.get(&keys.manifest(pinned)).unwrap().is_some());
    assert!(
        store.get(&keys.manifest(1)).unwrap().is_none(),
        "below the pin"
    );
}

#[test]
fn an_expired_pin_does_not_hold_gc() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "owner", SIZE).unwrap();
    sink.set_gc_policy(GcPolicy::eager());
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, &pattern(SEG * 2, 1)).unwrap();
    fs.commit().unwrap();
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    let stale = Pin {
        node: "crashed".into(),
        generation: 1,
        expires_secs: 1,
    };
    store
        .put(&keys.pin("crashed").unwrap(), stale.encode())
        .unwrap();
    fs.unlink(ROOT_INO, b"f").unwrap();
    settle(&mut fs, &sink);
    let now = table(store.as_ref(), "r", &sink);
    assert_eq!(now.undeleted(store.as_ref()), [""; 0]);
}

/// An object is lost below a replica: reads that need it fail, until it has a
/// generation that does not.
#[test]
fn a_replica_and_a_missing_object() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _) = create_volume(store.clone(), "r", test_id("v"), "owner", SIZE).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, &pattern(SEG, 1)).unwrap();
    fs.commit().unwrap();
    // The first segment has nodes too.
    let last = *fs.debug_extent_blocks(ino).unwrap().last().unwrap();
    let key = VolumeKeys::new("r", test_id("v"))
        .unwrap()
        .segment(1, last / 512);
    let (rfs, replica) = open_replica(store.clone(), "r", test_id("v"), "replica-1").unwrap();
    let rfs = served(rfs);
    store.delete(&key).unwrap();
    let at = SEG as u64 - 10;
    let e = rfs.lock().unwrap().read(ino, at, 10).unwrap_err();
    let e = std::io::Error::other(e);
    assert_eq!(*missing_object(&e).unwrap().object, *key);

    fs.write(ino, 0, &pattern(SEG, 2)).unwrap();
    fs.commit().unwrap();
    let target = Arc::clone(&rfs);
    let swap = move |new| *target.lock().unwrap() = new;
    replica.refresh(swap).unwrap().expect("a newer generation");
    let found = rfs.lock().unwrap().read(ino, 0, SEG).unwrap();
    assert!(found == pattern(SEG, 2));
}
