//! Plan phase 5a: the etcd `CasLog`. The same create-if-absent rules as
//! the object log (one winner per generation, a lost reply recognized as
//! one's own success, trimming leaves a suffix), and a volume whose
//! manifest log lives in etcd while its segments stay in the store.
//!
//! Needs an etcd: `COWNFS_ETCD_TEST=http://host:2379`. Skipped without
//! one unless `COWNFS_ETCD_REQUIRED=1` (the PR object job and the compose
//! e2e set both).

use std::sync::{Arc, Barrier};
use std::time::{SystemTime, UNIX_EPOCH};

use cownfs_core::engine::ROOT_INO;
use cownfs_object::{
    create_volume, open_volume, set_log_backend, Bucket, CasError, CasLog, EtcdCasLog, EtcdConfig,
    MemObjectStore, VolumeKeys,
};

fn etcd() -> Option<EtcdConfig> {
    let required = std::env::var("COWNFS_ETCD_REQUIRED").as_deref() == Ok("1");
    let Ok(ep) = std::env::var("COWNFS_ETCD_TEST") else {
        assert!(
            !required,
            "COWNFS_ETCD_REQUIRED=1 but COWNFS_ETCD_TEST is not set"
        );
        eprintln!("COWNFS_ETCD_TEST not set: skipping");
        return None;
    };
    let cfg = EtcdConfig::from_endpoint(&ep, "cownfs-test").unwrap();
    // Reachable?
    let probe = EtcdCasLog::new(cfg.clone(), "probe");
    if let Err(e) = probe.get(1) {
        assert!(!required, "etcd at {ep} unreachable: {e}");
        eprintln!("etcd at {ep} unreachable ({e}): skipping");
        return None;
    }
    Some(cfg)
}

/// A log directory no other run uses.
fn fresh_dir(name: &str) -> String {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("t-{ns}-{}/{name}", std::process::id())
}

#[test]
fn etcd_log_rules() {
    let Some(cfg) = etcd() else { return };
    let log = EtcdCasLog::new(cfg, &fresh_dir("rules"));
    assert!(log.head(0).unwrap().is_none());
    log.append(1, b"one").unwrap();
    log.append(2, b"two").unwrap();
    log.append(3, b"three").unwrap();
    assert_eq!(log.head(0).unwrap(), Some((3, b"three".to_vec())));
    assert_eq!(log.head(3).unwrap(), Some((3, b"three".to_vec())));
    assert!(log.head(4).unwrap().is_none());
    assert_eq!(log.get(2).unwrap(), Some(b"two".to_vec()));
    assert_eq!(log.generations(0).unwrap(), vec![1, 2, 3]);
    assert_eq!(log.generations(2).unwrap(), vec![2, 3]);

    // A second writer of a generation loses; repeating one's own entry
    // (a retry after a lost reply) succeeds.
    assert!(matches!(log.append(3, b"other"), Err(CasError::Exists)));
    log.append(3, b"three").unwrap();
    assert_eq!(log.get(3).unwrap(), Some(b"three".to_vec()));

    assert_eq!(log.trim_below(3).unwrap(), 2);
    assert_eq!(log.generations(0).unwrap(), vec![3]);
    assert!(log.get(1).unwrap().is_none());
    assert_eq!(log.head(0).unwrap(), Some((3, b"three".to_vec())));
}

#[test]
fn etcd_one_winner_per_generation() {
    let Some(cfg) = etcd() else { return };
    let dir = fresh_dir("race");
    let writers = 8;
    let barrier = Arc::new(Barrier::new(writers));
    let handles: Vec<_> = (0..writers)
        .map(|w| {
            let (cfg, dir, barrier) = (cfg.clone(), dir.clone(), Arc::clone(&barrier));
            std::thread::spawn(move || {
                let log = EtcdCasLog::new(cfg, &dir);
                barrier.wait();
                (1..=5u64)
                    .filter(|&g| log.append(g, format!("w{w}g{g}").as_bytes()).is_ok())
                    .count()
            })
        })
        .collect();
    let wins: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
    assert_eq!(wins, 5, "exactly one winner per generation");
}

/// A volume with its manifest log in etcd: create, write, take over on
/// another node, read back. Nothing of the log is in the bucket.
#[test]
fn etcd_volume_lifecycle() {
    let Some(cfg) = etcd() else { return };
    set_log_backend(Some(cfg));
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let root = fresh_dir("vol");
    let (mut fs, _sink) =
        create_volume(Arc::clone(&bucket), &root, "v", "node-1", 1 << 16).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, b"in etcd").unwrap();
    fs.commit().unwrap();
    drop(fs);

    let (fs, sink) = open_volume(Arc::clone(&bucket), &root, "v", "node-2").unwrap();
    assert_eq!(sink.last_manifest().owner, "node-2");
    assert_eq!(fs.read(ino, 0, 7).unwrap(), b"in etcd");

    let keys = VolumeKeys::new(&root, "v").unwrap();
    let in_bucket = bucket.list_after(&keys.manifest_dir(), None).unwrap();
    assert!(
        in_bucket.is_empty(),
        "manifest objects in the bucket: {in_bucket:?}"
    );
    let log = cownfs_object::ManifestLog::in_bucket(bucket, &keys);
    assert!(log.generations(0).unwrap().len() >= 2);
    set_log_backend(None);
}
