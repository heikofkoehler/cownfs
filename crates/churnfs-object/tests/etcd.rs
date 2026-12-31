//! Plan phase 5a: the etcd `CasLog`. The same create-if-absent rules as
//! the object log (one winner per generation, a lost reply recognized as
//! one's own success, trimming leaves a suffix), and a volume whose
//! manifest log lives in etcd while its segments stay in the store.
//!
//! Needs an etcd: `CHURNFS_ETCD_TEST=http://host:2379`. Skipped without
//! one unless `CHURNFS_ETCD_REQUIRED=1` (the PR object job and the compose
//! e2e set both).

use std::sync::{Arc, Barrier};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use churnfs_core::engine::ROOT_INO;
use churnfs_object::caslog::{LogTail, Retention};
use churnfs_object::{
    create_volume, open_volume, set_log_backend, Bucket, CasError, CasLog, EtcdCasLog, EtcdConfig,
    LivenessPolicy, MemObjectStore, NodeLease, VolumeKeys,
};

fn etcd() -> Option<EtcdConfig> {
    let required = std::env::var("CHURNFS_ETCD_REQUIRED").as_deref() == Ok("1");
    let Ok(ep) = std::env::var("CHURNFS_ETCD_TEST") else {
        assert!(
            !required,
            "CHURNFS_ETCD_REQUIRED=1 but CHURNFS_ETCD_TEST is not set"
        );
        eprintln!("CHURNFS_ETCD_TEST not set: skipping");
        return None;
    };
    let cfg = EtcdConfig::from_endpoint(&ep, "churnfs-test").unwrap();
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
    let log = churnfs_object::ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    assert!(log.generations(0).unwrap().len() >= 2);

    // The ownership check works without ETags.
    let policy = LivenessPolicy {
        interval: Duration::from_secs(3600),
        ..Default::default()
    };
    let lease = NodeLease::start(Arc::clone(&bucket), &root, "node-2", policy).unwrap();
    lease.add_volume(&sink);
    assert!(sink.serving());
    let mut fs = fs;
    fs.create(ROOT_INO, b"g", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    assert!(sink.check_head().unwrap());
    let (_fs3, sink3) = open_volume(bucket, &root, "v", "node-3").unwrap();
    lease.round();
    assert!(sink.is_fenced() && !sink.serving());
    assert!(sink3.check_head().unwrap());
    set_log_backend(None);
}

/// The rules of a [`LogTail`] hold on etcd too.
#[test]
fn etcd_log_tail() {
    let Some(cfg) = etcd() else { return };
    let dir = fresh_dir("tail");
    let raw = EtcdCasLog::new(cfg.clone(), &dir);
    let tail = |entries| {
        let keep = Retention {
            entries,
            age: Duration::from_millis(400),
        };
        LogTail::new(Box::new(EtcdCasLog::new(cfg.clone(), &dir)), keep)
    };
    let fill = |gens: std::ops::RangeInclusive<u64>| {
        for g in gens {
            raw.append(g, format!("e{g}").as_bytes()).unwrap();
        }
    };
    let head = |t: &LogTail| t.head().unwrap().map(|(g, _)| g);

    let (a, b, first) = (tail(100), tail(100), tail(100));
    assert_eq!(head(&first), None);
    a.append(1, b"e1").unwrap();
    assert_eq!((head(&a), head(&b)), (Some(1), Some(1)));
    fill(2..=150);
    assert_eq!(head(&a), Some(150));
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(a.trim().unwrap(), 49);
    let left = raw.generations(0).unwrap();
    assert_eq!(left, (50..=150).collect::<Vec<_>>());

    // Numbers that were used and trimmed: refused, and the real head is
    // found again.
    assert!(matches!(first.append(1, b"mine"), Err(CasError::Exists)));
    assert!(matches!(b.append(2, b"mine"), Err(CasError::Exists)));
    for t in [&a, &b, &first] {
        assert_eq!(head(t), Some(150));
    }
    b.append(151, b"next").unwrap();
    assert_eq!(head(&a), Some(151));
}

/// Logs under the default prefix from before the rename: a log is refused
/// until it is under the new prefix too, whatever else is there.
#[test]
fn etcd_refuses_logs_under_the_old_prefix() {
    let Some(base) = etcd() else { return };
    let (old, new) = (fresh_dir("old"), fresh_dir("new"));
    let log = |prefix: &str, old_prefix: Option<&str>, dir: &str| {
        let mut c = base.clone();
        c.prefix = prefix.to_string();
        c.old_prefix = old_prefix.map(str::to_string);
        EtcdCasLog::new(c, dir)
    };
    let mut cfg = base.clone();
    cfg.prefix = new.clone();
    cfg.old_prefix = Some(old.clone());

    for dir in ["", "a"] {
        cfg.refuse_old_logs(dir).unwrap();
    }
    // Two volumes and a namespace, once under a root and once without one.
    let old_dirs = [
        "a/vol/v1/manifest",
        "a/cluster/ns",
        "vol/v1/manifest",
        "cluster/ns",
    ];
    for dir in old_dirs {
        log(&old, None, dir).append(1, b"x").unwrap();
    }
    for dir in ["", "a"] {
        let e = cfg.refuse_old_logs(dir).unwrap_err().to_string();
        assert!(e.contains(&format!("CHURNFS_ETCD_PREFIX={old} ")), "{e}");
    }

    // Another cluster and a sibling volume have moved on; these logs have not.
    for dir in ["b/vol/v1/manifest", "a/vol/v2/manifest"] {
        log(&new, None, dir).append(1, b"x").unwrap();
        log(&new, Some(&old), dir).head(0).unwrap().unwrap();
    }
    for dir in ["", "a", "b"] {
        cfg.refuse_old_logs(dir).unwrap();
    }
    for dir in old_dirs {
        assert!(cfg.refuse_old_logs(dir).is_err(), "{dir}");
        // The log says so too: a cluster node opens volumes later on.
        let e = log(&new, Some(&old), dir).head(0).unwrap_err();
        assert!(e.to_string().contains("CHURNFS_ETCD_PREFIX="), "{e}");
    }
    // Neither here nor there: a new log.
    let fresh = log(&new, Some(&old), "a/vol/v3/manifest");
    assert!(fresh.head(0).unwrap().is_none());

    // The operator chose the new prefix; from then on nothing is refused.
    for dir in old_dirs {
        log(&new, None, dir).append(1, b"y").unwrap();
        cfg.refuse_old_logs(dir).unwrap();
        let head = log(&new, Some(&old), dir).head(0).unwrap();
        assert_eq!(head, Some((1, b"y".to_vec())));
    }
}
