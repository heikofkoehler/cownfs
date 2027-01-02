//! What it costs to open a volume: the same number of requests of each kind,
//! however large the volume is and however many snapshots it has.

use std::sync::Arc;
use std::time::Duration;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_object::keys::test_id;
use churnfs_object::sparse_mem::{generated, SparseMemStore};
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, BucketOp, FaultBucket, GcPolicy,
};

const B: u64 = 4096;
/// Blocks per write and per file.
const WRITE: u64 = 256;
const FILE: u64 = 1 << 16;

const OPS: [BucketOp; 9] = [
    BucketOp::PutCreate,
    BucketOp::Put,
    BucketOp::Get,
    BucketOp::GetRange,
    BucketOp::List,
    BucketOp::Delete,
    BucketOp::Head,
    BucketOp::PutIfMatch,
    BucketOp::DeleteMany,
];

/// A volume with so many extents of one block each, and then `snapshots`
/// snapshots with a changed block after each.
fn build(extents: u64, snapshots: u64) -> Arc<FaultBucket> {
    let store = Arc::new(FaultBucket::new(Arc::new(SparseMemStore::new())));
    let (mut fs, volume) = create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 31).unwrap();
    volume.device().set_cache_segments(16);
    fs.debug_longest_extent(1);
    // The number of manifests counts in the search for the newest one. So no
    // volume keeps old ones.
    volume.set_gc_policy(GcPolicy {
        manifest_min_age: Duration::ZERO,
        compact_live_percent: 0,
        ..GcPolicy::default()
    });
    let mut ino = 0;
    for at in (0..extents).step_by(WRITE as usize) {
        if at % FILE == 0 {
            let name = format!("f{}", at / FILE);
            ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
        }
        let data = generated(at << 20, WRITE as usize);
        fs.write(ino, at % FILE * B, &data).unwrap();
        if at % (1 << 14) == 0 {
            fs.commit().unwrap();
        }
    }
    for n in 0..snapshots {
        fs.snapshot_create(b"s").unwrap();
        fs.write(ino, 0, &[n as u8; 100]).unwrap();
        fs.commit().unwrap();
    }
    fs.commit().unwrap();
    volume.wait_gc();
    volume.trim_manifests().unwrap();
    assert_eq!(fs.snapshot_list().unwrap().len() as u64, snapshots);
    store
}

/// Requests of each kind while `open` runs, and the volume it returns.
fn requests(store: &Arc<FaultBucket>, open: impl FnOnce() -> Fs) -> ([u64; OPS.len()], Fs) {
    let counts = || OPS.map(|op| store.calls(op));
    let before = counts();
    let fs = open();
    let after = counts();
    (std::array::from_fn(|i| after[i] - before[i]), fs)
}

/// Requests to open the volume, without and with an owner.
fn cost(store: &Arc<FaultBucket>) -> [[u64; OPS.len()]; 2] {
    let (read_only, fs) = requests(store, || {
        open_volume_read_only(store.clone(), "r", test_id("v"), None)
            .unwrap()
            .0
    });
    drop(fs);
    let mut volume = None;
    let (owner, mut fs) = requests(store, || {
        let (fs, v) = open_volume(store.clone(), "r", test_id("v"), "n1").unwrap();
        volume = Some(v);
        fs
    });
    // It is a volume that works.
    fs.create(ROOT_INO, b"new", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    volume.unwrap().wait_gc();
    [read_only, owner]
}

fn cost_the_same(volumes: &[(u64, u64)]) {
    let costs: Vec<_> = volumes
        .iter()
        .map(|&(extents, snapshots)| cost(&build(extents, snapshots)))
        .collect();
    println!("{OPS:?}");
    for (v, cost) in volumes.iter().zip(&costs) {
        println!("extents, snapshots {v:?}: {cost:?}");
    }
    assert!(costs.iter().all(|c| *c == costs[0]), "see the output");
}

#[test]
fn an_open_reads_the_same_with_many_snapshots() {
    cost_the_same(&[(WRITE, 0), (WRITE, 1), (WRITE, 100), (WRITE, 1000)]);
}

#[test]
fn an_open_reads_the_same_of_a_large_volume() {
    cost_the_same(&[(WRITE, 100), (100 * WRITE, 100)]);
}

/// 1 GiB and 100 GiB.
#[test]
#[ignore = "takes minutes; run by hand in a release build"]
fn an_open_reads_the_same_of_100_gib() {
    cost_the_same(&[(1 << 18, 100), (100 << 18, 100)]);
}
