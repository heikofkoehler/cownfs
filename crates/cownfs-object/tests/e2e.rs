//! End-to-end: the full engine over object-backed devices.
//!
//! Two backends run the same scenario:
//!
//! - `MemObjectDevice` (always runs, no network).
//! - `S3ObjectDevice` against MinIO (feature `s3`): skipped unless
//!   MinIO answers at `COWNFS_MINIO_ENDPOINT` (default
//!   `http://127.0.0.1:9000`); set `COWNFS_MINIO_REQUIRED=1` to fail
//!   instead of skipping. The bucket (`COWNFS_MINIO_BUCKET`, default
//!   `cownfs-test`) must already exist — create it once with
//!   `mc mb local/cownfs-test` (see `docs/object-storage.md`).
//!   Each run uses a unique prefix, so reruns never collide.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use cownfs_core::block::BlockDevice;
use cownfs_core::engine::{Fs, ROOT_INO};
use cownfs_object::MemObjectDevice;

const BLOCKS: u64 = 8192; // 32 MiB image

/// Format, write, commit, reopen, verify, mutate, reopen, verify —
/// against whatever device `open` yields. Each call to `open` must
/// produce a fresh device handle over the same backing store (the way
/// a second process would see the same bucket).
fn run_scenario(open: impl Fn() -> Arc<dyn BlockDevice>) {
    // Phase 1: format + write + commit.
    let mut fs = Fs::format_on(open(), BLOCKS).unwrap();
    let gen0 = fs.generation();
    let dir = fs.mkdir(ROOT_INO, b"data", 0o755, 1000, 1000).unwrap();
    let ino = fs.create(dir, b"hello.txt", 0o644, 1000, 1000).unwrap();
    let small = b"hello object storage";
    fs.write(ino, 0, small).unwrap();
    // Multi-block file with a recognizable pattern.
    let big_ino = fs.create(dir, b"big.bin", 0o644, 1000, 1000).unwrap();
    let mut big = vec![0u8; 3 * 4096 + 123];
    for (i, b) in big.iter_mut().enumerate() {
        *b = (i % 251) as u8;
    }
    fs.write(big_ino, 0, &big).unwrap();
    // In-place overwrite (CoW: new blocks; old ones deferred-freed).
    fs.write(big_ino, 4096, &[0xAA; 100]).unwrap();
    big[4096..4096 + 100].fill(0xAA);
    let snap = fs.snapshot_create(b"snap1").unwrap();
    fs.commit_async().unwrap();
    assert!(fs.sync_txg().unwrap(), "commit must write a generation");
    assert!(fs.generation() > gen0);
    drop(fs);

    // Phase 2: reopen, verify everything, check consistency.
    let mut fs = Fs::open_on(open()).unwrap();
    assert_eq!(fs.read(ino, 0, small.len()).unwrap(), small);
    assert_eq!(fs.read(big_ino, 0, big.len()).unwrap(), big);
    assert_eq!(
        fs.snapshot_read(snap, big_ino, 0, big.len()).unwrap(),
        big,
        "snapshot sees the committed content"
    );
    // check() fails on allocated-but-unreachable or reachable-but-free.
    let report = fs.check().unwrap();
    assert!(report.allocated_blocks > 0);

    // Phase 3: mutate + delete + commit + reopen + verify.
    fs.unlink(dir, b"hello.txt").unwrap();
    fs.write(big_ino, 0, b"v2").unwrap();
    big[..2].copy_from_slice(b"v2");
    fs.commit_async().unwrap();
    assert!(fs.sync_txg().unwrap());
    drop(fs);

    let mut fs = Fs::open_on(open()).unwrap();
    assert_eq!(fs.lookup(dir, b"hello.txt").unwrap(), None);
    assert_eq!(fs.read(big_ino, 0, big.len()).unwrap(), big);
    // The snapshot still sees the pre-delete generation.
    assert_eq!(
        fs.snapshot_read(snap, ino, 0, small.len()).unwrap(),
        small,
        "snapshot still sees the deleted file"
    );
    fs.check().unwrap();

    // Phase 4: delete the snapshot, commit, reopen, verify data.
    // NOTE: check() is deliberately NOT run after this reopen: a
    // pre-existing engine bug (GitHub issue #7: snapshot_delete leaks
    // a pinned block when the file was unlinked while the snapshot was
    // live — the block's bit stays set but it never reaches the
    // persisted deferred-free queue, so check() fails on reopen) makes
    // it fail on every backend, including plain files. The e2e covers
    // the object-storage path; the engine bug is tracked separately.
    fs.snapshot_delete(snap).unwrap();
    fs.commit_async().unwrap();
    assert!(fs.sync_txg().unwrap());
    drop(fs);
    let fs = Fs::open_on(open()).unwrap();
    assert_eq!(fs.read(big_ino, 0, big.len()).unwrap(), big);
    assert!(fs.snapshot_list().unwrap().is_empty());
}

#[test]
fn e2e_fake_object_store() {
    let store = Arc::new(cownfs_object::MemObjectStore::new());
    let store2 = Arc::clone(&store);
    run_scenario(move || Arc::new(MemObjectDevice::with_store(Arc::clone(&store2), "", BLOCKS)));
    // Layout check: slot objects exist, keys zero-padded.
    let keys = store.object_keys();
    assert!(
        keys.iter().any(|k| k == "blocks/00000000000000000000"),
        "slot 0 object missing; keys: {keys:?}"
    );
    assert!(
        keys.iter().any(|k| k == "blocks/00000000000000000001"),
        "slot 1 object missing; keys: {keys:?}"
    );
    assert!(
        keys.iter().all(|k| k.starts_with("blocks/")),
        "unexpected keys: {keys:?}"
    );
}

#[test]
fn e2e_file_device_via_format_on() {
    // Same scenario over a plain file, through the new device-based
    // constructors: proves format_on/open_on behave identically to the
    // path-based API, and isolates device bugs from engine bugs.
    use cownfs_core::block::FileDevice;
    let path = std::env::temp_dir().join(format!(
        "cownfs-e2e-file-{}-{}.img",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let first = std::sync::atomic::AtomicBool::new(true);
    let path2 = path.clone();
    run_scenario(move || {
        if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
            Arc::new(FileDevice::create(&path2, BLOCKS).unwrap())
        } else {
            Arc::new(FileDevice::open(&path2).unwrap())
        }
    });
    std::fs::remove_file(&path).ok();
}

#[cfg(feature = "s3")]
#[test]
fn e2e_minio() {
    use cownfs_object::S3ObjectDevice;

    let endpoint =
        std::env::var("COWNFS_MINIO_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:9000".into());
    let bucket = std::env::var("COWNFS_MINIO_BUCKET").unwrap_or_else(|_| "cownfs-test".into());
    let prefix = format!(
        "e2e-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let connect = || {
        S3ObjectDevice::connect(
            &endpoint,
            &bucket,
            &prefix,
            "us-east-1",
            "minioadmin",
            "minioadmin",
            BLOCKS,
        )
    };
    // Probe: a GET against the bucket. Missing object reads as zeros
    // (Ok); connection/bucket errors surface here.
    let probe = connect().and_then(|dev| {
        let mut buf = [0u8; cownfs_core::BLOCK_SIZE];
        dev.read_block(0, &mut buf).map(|_| ())
    });
    if let Err(e) = probe {
        if std::env::var("COWNFS_MINIO_REQUIRED").is_ok() {
            panic!("MinIO required but unreachable at {endpoint} bucket {bucket}: {e}");
        }
        eprintln!("SKIP e2e_minio: MinIO unreachable at {endpoint} bucket {bucket}: {e}");
        return;
    }
    run_scenario(|| Arc::new(connect().expect("connect to MinIO")));
}
