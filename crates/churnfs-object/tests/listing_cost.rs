//! What it costs to use a large directory in the order of its listing, when
//! its files were made in the order of their names and do not fit in the cache.
//! The results are in docs/benchmark.md. By hand:
//! `cargo test --release -p churnfs-object --test listing_cost -- --ignored --nocapture`.

use std::sync::Arc;

use churnfs_core::engine::ROOT_INO;
use churnfs_object::keys::test_id;
use churnfs_object::sparse_mem::{generated, SparseMemStore};
use churnfs_object::{create_volume, open_volume, BucketOp, FaultBucket, GcPolicy};

#[test]
#[ignore = "minutes, for the table in docs/benchmark.md"]
fn what_a_listing_costs() {
    const FILES: u64 = 200_000;
    let store = Arc::new(FaultBucket::new(Arc::new(SparseMemStore::new())));
    let (mut fs, volume) = create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 24).unwrap();
    // Only the requests of the directory count.
    let no_compaction = GcPolicy {
        compact_live_percent: 0,
        ..GcPolicy::default()
    };
    volume.set_gc_policy(no_compaction.clone());
    for i in 0..FILES {
        let name = format!("file-{i:010}");
        let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &generated(i << 20, 1)).unwrap();
        if (i + 1) % 1000 == 0 {
            fs.commit().unwrap();
        }
    }
    drop((fs, volume));
    println!("| Cache | Step | Segments fetched | New blocks |");
    println!("|---|---|---|---|");
    // In segments of 2 MiB.
    for cache in [256, 32] {
        let (mut fs, volume) = open_volume(store.clone(), "r", test_id("v"), "n1").unwrap();
        volume.set_gc_policy(no_compaction.clone());
        volume.device().set_cache_segments(cache);
        let count = || {
            let blocks = volume.last_manifest().next_block;
            (store.calls(BucketOp::SegmentRead), blocks)
        };
        let mut last = count();
        let mut show = |what: &str| {
            let now = count();
            let (gets, blocks) = (now.0 - last.0, now.1 - last.1);
            println!("| {} MiB | {what} | {gets} | {blocks} |", cache * 2);
            last = now;
        };
        // `readdir` would sort them by name.
        let all = 2 * FILES as usize;
        let (names, _) = fs.readdir_paged(ROOT_INO, 0, all).unwrap();
        // The second round lacks what the first one removed.
        assert!(names.len() as u64 >= FILES - 5_000);
        show("names of all files");
        for e in &names[..10_000] {
            fs.getattr(e.ino).unwrap();
        }
        show("attributes of the first 10,000");
        for e in &names[..10_000] {
            assert_eq!(fs.read(e.ino, 0, 4096).unwrap().len(), 4096);
        }
        show("their data");
        for (i, e) in names[..5_000].iter().enumerate() {
            fs.unlink(ROOT_INO, &e.name).unwrap();
            if (i + 1) % 1000 == 0 {
                fs.commit().unwrap();
            }
        }
        show("removing 5,000");
    }
}
