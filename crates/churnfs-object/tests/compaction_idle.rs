//! Many volumes whose work is done: no thread is left of the compaction, and
//! no request. Alone in its process, since it counts the threads.

use std::process::{id, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_object::keys::test_id;
use churnfs_object::BucketOp::{Delete, DeleteMany, Get, GetRange, List, Put, PutCreate};
use churnfs_object::{compactions_waiting, create_volume, FaultBucket, GcPolicy, MemObjectStore};

fn threads() -> usize {
    if cfg!(target_os = "linux") {
        return std::fs::read_dir("/proc/self/task").unwrap().count();
    }
    let args = ["-M", "-p", &id().to_string()];
    let out = Command::new("ps").args(args).output().unwrap();
    String::from_utf8_lossy(&out.stdout).lines().count() - 1
}

#[test]
fn a_thousand_idle_volumes() {
    const VOLUMES: usize = 1000;
    let before = threads();
    let store = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let mut made = 0;
    let mut volumes = Vec::new();
    for v in 0..VOLUMES {
        let name = format!("v{v}");
        let (mut fs, sink) =
            create_volume(store.clone(), "r", test_id(&name), "n", 1 << 20).unwrap();
        sink.wait_gc();
        sink.set_gc_policy(GcPolicy {
            compact_live_percent: 50,
            compact_after: 0,
            orphan_scan_interval: Duration::from_secs(3600),
            ..GcPolicy::eager()
        });
        let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(f, 0, &[1; 20 * 4096]).unwrap();
        fs.commit().unwrap();
        fs.write(f, 0, &[2; 16 * 4096]).unwrap();
        for _ in 0..8 {
            fs.commit().unwrap();
            sink.wait_gc();
        }
        made += sink.last_manifest().table.pack_sums().entries;
        volumes.push((fs, sink));
    }
    assert!(
        made as usize >= VOLUMES,
        "{made} packs: nothing to rest from"
    );
    // A thread that found no more work is gone a moment later.
    let until = Instant::now() + Duration::from_secs(10);
    while threads() > before {
        assert!(Instant::now() < until, "{} threads, {before}", threads());
        std::thread::sleep(Duration::from_millis(20));
    }
    let ops = [Get, GetRange, List, PutCreate, Put, Delete, DeleteMany];
    let requests = || ops.map(|op| store.calls(op));
    let last = requests();
    for (fs, sink) in &mut volumes {
        for _ in 0..3 {
            fs.commit().unwrap();
            sink.collect();
        }
        sink.wait_gc();
    }
    assert_eq!(requests(), last);
    assert_eq!(compactions_waiting(), 0);
}
