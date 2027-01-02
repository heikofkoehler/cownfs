//! Shared-design step 1b: the segment device on a real store.
//! Runs in memory and, when reachable, against S3/RustFS (see
//! `common`). `e2e/run.sh --object` runs it against RustFS.

mod common;

use std::sync::Arc;

use churnfs_core::block::BlockDevice;
use churnfs_core::health::{is_outage, missing_object};
use churnfs_core::{Block, BLOCK_SIZE};
use churnfs_object::keys::test_id;
use churnfs_object::manifest::{Manifest, DEFAULT_SEGMENT_BLOCKS};
use churnfs_object::segment::TRAILER_LEN;
use churnfs_object::segtable::{Change, Entry, Live, Location};
use churnfs_object::{SegmentDevice, VolumeKeys};
use common::on_each_store;

const LIMIT: u64 = 1 << 40;

fn pattern(n: u64, salt: u8) -> Block {
    let mut b = [0u8; BLOCK_SIZE];
    for (i, x) in b.iter_mut().enumerate() {
        *x = (n as usize * 31 + i * 7) as u8 ^ salt;
    }
    b
}

fn read(dev: &SegmentDevice, n: u64) -> Block {
    let mut b = [0u8; BLOCK_SIZE];
    dev.read_block(n, &mut b).unwrap();
    b
}

/// Three full segments and a partial one at the default 2 MiB size:
/// seal, upload, and read back through a second device (a second node
/// opening the same volume).
#[test]
fn segments_roundtrip_through_the_store() {
    on_each_store("seg-roundtrip", |bucket, root| {
        let sb = DEFAULT_SEGMENT_BLOCKS as u64;
        let keys = VolumeKeys::new(root, test_id("vol-s")).unwrap();
        let m = Manifest::genesis(test_id("vol-s"), "n1", LIMIT);
        let dev = SegmentDevice::for_manifest(bucket(), keys.clone(), &m, LIMIT).unwrap();
        let blocks: Vec<u64> = (0..3 * sb).chain([3 * sb + 5]).collect();
        dev.write_many(
            &blocks
                .iter()
                .map(|&n| (n, pattern(n, 1)))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        dev.seal_below(4 * sb).unwrap();
        dev.sync().unwrap();
        assert_eq!(dev.pending_uploads(), 0);

        let b = bucket();
        let listed = b.list_after(&keys.seg_dir(1), None).unwrap();
        assert_eq!(
            listed,
            (0..4).map(|s| keys.segment(1, s)).collect::<Vec<_>>()
        );
        let partial = b.get(&keys.segment(1, 3)).unwrap().unwrap();
        assert_eq!(partial.len(), 6 * BLOCK_SIZE + TRAILER_LEN);

        let mut next = m.takeover("n2");
        next.next_block = 4 * sb;
        for (segno, held) in [(0, 512), (1, 512), (2, 512), (3, 6)] {
            let entry = Entry {
                held,
                live: Live::first(held),
                at: Location::Own { epoch: 1 },
                dead: None,
            };
            let table = Arc::make_mut(&mut next.table);
            table.record(Change::Add { segno, entry }).unwrap();
        }
        let other = SegmentDevice::for_manifest(bucket(), keys.clone(), &next, LIMIT).unwrap();
        for &n in &blocks {
            assert_eq!(read(&other, n), pattern(n, 1), "block {n}");
        }
        assert_eq!(read(&other, 3 * sb + 4), [0; BLOCK_SIZE]);
        assert!(other.write_block(3 * sb + 6, &pattern(0, 0)).is_err());
    });
}

/// A second `sync` of the same epoch's segment with the same bytes
/// (a retry after a lost reply) succeeds; different bytes are refused.
#[test]
fn reupload_is_idempotent_and_collisions_are_refused() {
    on_each_store("seg-idem", |bucket, root| {
        let keys = VolumeKeys::new(root, test_id("vol-i")).unwrap();
        let m = Manifest::genesis(test_id("vol-i"), "n1", LIMIT);
        let make = || SegmentDevice::for_manifest(bucket(), keys.clone(), &m, LIMIT).unwrap();
        let (a, b, c) = (make(), make(), make());
        for dev in [&a, &b] {
            dev.write_block(0, &pattern(0, 9)).unwrap();
            dev.seal_below(512).unwrap();
            dev.sync().unwrap();
        }
        c.write_block(0, &pattern(0, 10)).unwrap();
        c.seal_below(512).unwrap();
        assert_eq!(
            c.sync().unwrap_err().kind(),
            std::io::ErrorKind::AlreadyExists
        );
    });
}

/// Writers keep filling open segments while sealed ones upload.
#[test]
fn concurrent_writes_and_syncs() {
    on_each_store("seg-concurrent", |bucket, root| {
        let sb = DEFAULT_SEGMENT_BLOCKS as u64;
        let keys = VolumeKeys::new(root, test_id("vol-c")).unwrap();
        let m = Manifest::genesis(test_id("vol-c"), "n1", LIMIT);
        let dev = Arc::new(SegmentDevice::for_manifest(bucket(), keys, &m, LIMIT).unwrap());
        const SEGS: u64 = 6;
        std::thread::scope(|s| {
            let writer = Arc::clone(&dev);
            let w = s.spawn(move || {
                for seg in 0..SEGS {
                    for n in seg * sb..(seg + 1) * sb {
                        writer.write_block(n, &pattern(n, 3)).unwrap();
                    }
                    writer.seal_below((seg + 1) * sb).unwrap();
                }
            });
            // Sync repeatedly while the writer runs, like a txg thread.
            while !w.is_finished() {
                dev.sync().unwrap();
            }
            w.join().unwrap();
        });
        dev.sync().unwrap();
        assert_eq!(dev.pending_uploads(), 0);
        for n in (0..SEGS * sb).step_by(97) {
            assert_eq!(read(&dev, n), pattern(n, 3), "block {n}");
        }
    });
}

/// An object that the store does not have is an error that names it, and
/// nobody waits for it. A hole is zeros. Without the bucket nothing is known.
#[test]
fn a_missing_object_is_told_from_a_hole_and_an_outage() {
    on_each_store("seg-missing", |bucket, root| {
        let keys = VolumeKeys::new(root, test_id("vol-m")).unwrap();
        let m = Manifest::genesis(test_id("vol-m"), "n1", LIMIT);
        let dev = SegmentDevice::for_manifest(bucket(), keys.clone(), &m, LIMIT).unwrap();
        dev.set_cache_segments(0);
        // The first one is full, so it is not in a pack.
        for n in [3, 511, 1024] {
            dev.write_block(n, &pattern(n, 1)).unwrap();
        }
        dev.seal_below(3 * 512).unwrap();
        dev.sync().unwrap();
        let key = keys.segment(1, 0);
        let raw = bucket().get(&key).unwrap().unwrap();
        bucket().delete(&key).unwrap();
        let e = dev.read_block(3, &mut [0; BLOCK_SIZE]).unwrap_err();
        assert!(!is_outage(&e), "{e}");
        let lost = missing_object(&e).unwrap();
        let object = match bucket().name() {
            Some(name) => format!("s3://{name}/{key}"),
            None => key.clone(),
        };
        let volume = test_id("vol-m").to_string();
        assert_eq!((&*lost.volume, &*lost.object), (&*volume, &*object));
        assert_eq!(lost.block, Some(3));
        assert_eq!(read(&dev, 600), [0; BLOCK_SIZE]);
        assert_eq!(read(&dev, 1024), pattern(1024, 1));
        bucket().put_create(&key, raw).unwrap();
        assert_eq!(read(&dev, 3), pattern(3, 1));
    });

    #[cfg(feature = "s3")]
    if common::s3_bucket("seg-missing").is_some() {
        let endpoint = std::env::var("CHURNFS_MINIO_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:9000".into());
        let (user, region) = ("minioadmin", "us-east-1");
        let none = churnfs_object::S3Bucket::connect(&endpoint, "no-such-one", region, user, user);
        let e = churnfs_object::Bucket::get(&none.unwrap(), "key").unwrap_err();
        assert!(is_outage(&e) && missing_object(&e).is_none(), "{e}");
    }
}
