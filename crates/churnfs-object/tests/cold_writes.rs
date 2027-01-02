//! What a write asks the store for when the file is not in memory: the tree
//! nodes on its way and the blocks that it covers in part, and nothing else.

use std::sync::Arc;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_object::keys::test_id;
use churnfs_object::{create_volume, open_volume, BucketOp, FaultBucket, MemObjectStore};

const BLOCK: u64 = 4096;

/// A volume with a file of `n` blocks with holes between them, opened with
/// nothing in memory and no segment cache.
fn cold(n: u64) -> (Fs, Arc<FaultBucket>, u64) {
    let store = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    for i in 0..n {
        fs.write(ino, 2 * i * BLOCK, &[1; BLOCK as usize]).unwrap();
    }
    fs.commit().unwrap();
    sink.wait_gc();
    drop((fs, sink));
    let net = Arc::new(FaultBucket::new(store));
    let (fs, sink) = open_volume(net.clone(), "r", test_id("v"), "n1").unwrap();
    sink.wait_gc();
    sink.device().set_cache_segments(0);
    (fs, net, ino)
}

/// The nodes next to the one that is copied only get another reference and
/// lose it again.
#[test]
fn a_write_loads_no_neighbours() {
    let (mut fs, net, ino) = cold(6000);
    let before = net.calls(BucketOp::SegmentRead);
    fs.write(ino, 6000 * BLOCK, &[2; BLOCK as usize]).unwrap();
    let gets = net.calls(BucketOp::SegmentRead) - before;
    assert!((3..=8).contains(&gets), "{gets} requests");
    fs.check().unwrap();
}

#[test]
fn a_write_of_whole_blocks_reads_no_data() {
    let (mut fs, net, ino) = cold(10);
    // The tree nodes stay in memory from here on.
    fs.write(ino, 1 << 20, &[3; BLOCK as usize]).unwrap();
    let gets = |fs: &mut Fs, offset: u64, len: usize| {
        let before = net.calls(BucketOp::SegmentRead);
        fs.write(ino, offset, &vec![2; len]).unwrap();
        net.calls(BucketOp::SegmentRead) - before
    };
    assert_eq!(gets(&mut fs, 0, 8 * BLOCK as usize), 0);
    // The first and the last block in part, and there is data in both.
    assert_eq!(gets(&mut fs, 12 * BLOCK + 9, 4 * BLOCK as usize), 2);
    let data = fs.read(ino, 12 * BLOCK, 5 * BLOCK as usize).unwrap();
    assert!(data[..9].iter().all(|b| *b == 1));
    assert!(data[9..][..4 * BLOCK as usize].iter().all(|b| *b == 2));
    assert!(data[9 + 4 * BLOCK as usize..].iter().all(|b| *b == 1));
    fs.check().unwrap();
}
