//! [`FaultBucket`] under an object volume: a manifest create that never
//! arrived, one whose reply was lost, and a truncated segment read.

use std::sync::Arc;

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_object::keys::test_id;
use churnfs_object::{
    create_volume, open_volume_read_only, Bucket, BucketOp, Fault, FaultBucket, MemObjectStore,
    ObjectVolume,
};

const SIZE: u64 = 1 << 20;

/// A volume with one file holding "old", committed.
fn volume() -> (Arc<FaultBucket>, Fs, Arc<ObjectVolume>, u64) {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", SIZE).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, b"old").unwrap();
    fs.commit().unwrap();
    // The commit started a compaction in the background; its reads
    // would use up a fault armed for the test's own.
    sink.wait_gc();
    (net, fs, sink, ino)
}

/// The newest committed generation and what it holds, as a reader with
/// a cold cache sees them.
fn committed(net: &Arc<FaultBucket>, ino: u64) -> Result<(u64, Vec<u8>), FsError> {
    let bucket: Arc<dyn Bucket> = net.clone();
    let (fs, m) = open_volume_read_only(bucket, "r", test_id("v"), None)?;
    Ok((m.generation, fs.read(ino, 0, 3)?))
}

#[test]
fn manifest_create_that_never_arrived_is_retried() {
    let (net, mut fs, sink, ino) = volume();
    let gen = fs.generation();
    fs.write(ino, 0, b"new").unwrap();
    net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::Before);
    assert!(fs.commit().is_err());
    assert_eq!(committed(&net, ino).unwrap(), (gen, b"old".to_vec()));

    fs.commit().unwrap();
    assert!(!sink.is_fenced());
    let (after, data) = committed(&net, ino).unwrap();
    assert!(after > gen);
    assert_eq!(data, b"new");
}

/// The commit reads its own manifest back and succeeds.
#[test]
fn manifest_create_with_a_lost_reply_commits() {
    let (net, mut fs, sink, ino) = volume();
    let gen = fs.generation();
    fs.write(ino, 0, b"new").unwrap();
    net.fail_nth(BucketOp::PutCreate, "/manifest/", 1, Fault::After);
    fs.commit().unwrap();
    assert!(!sink.is_fenced());
    let (after, data) = committed(&net, ino).unwrap();
    assert!(after > gen);
    assert_eq!(data, b"new");
}

#[test]
fn truncated_segment_is_an_error_not_wrong_data() {
    let (net, _fs, _sink, ino) = volume();
    net.fail_nth(BucketOp::Get, "/seg/", 1, Fault::Short(100));
    // The open may already fetch the segment, so it may be what fails.
    // The segment's own checks must catch it, not only the engine's
    // checksums further up.
    let e = committed(&net, ino).unwrap_err();
    assert!(format!("{e:?}").contains("bad length 100"), "{e:?}");
    assert_eq!(committed(&net, ino).unwrap().1, b"old");
}
