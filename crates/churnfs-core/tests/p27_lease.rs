//! Leader lease: fencing prevents split-brain.

use churnfs_core::engine::Fs;

#[test]
fn lease_acquire_and_fence() {
    let dir = std::env::temp_dir();
    let img = dir.join(format!("churnfs-lease-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);

    let mut fs = Fs::format(&img, 256).unwrap();

    // Node1 acquires.
    assert!(fs.lease_acquire("node1", 60).unwrap());
    assert!(fs.lease_check("node1").unwrap());

    // Node2 cannot acquire while node1 holds it.
    assert!(!fs.lease_acquire("node2", 60).unwrap());
    assert!(!fs.lease_check("node2").unwrap());

    // Node1 renews.
    assert!(fs.lease_renew("node1", 60).unwrap());

    // Node1 releases.
    fs.lease_release("node1").unwrap();
    assert!(!fs.lease_check("node1").unwrap());

    // Now node2 can acquire.
    assert!(fs.lease_acquire("node2", 60).unwrap());
    assert!(fs.lease_check("node2").unwrap());

    drop(fs);
    std::fs::remove_file(&img).ok();
}

#[test]
fn lease_expires() {
    let dir = std::env::temp_dir();
    let img = dir.join(format!("churnfs-lease-exp-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);

    let mut fs = Fs::format(&img, 256).unwrap();

    // Lease times are whole seconds: expiry = now + ttl at acquire, and
    // lease_check needs expiry > now. Acquire sleeps ~100ms to confirm, so
    // the clock can tick once before the check; a 1s TTL then reads as
    // already expired. 2s leaves a full second of margin.
    const TTL: u64 = 2;
    assert!(fs.lease_acquire("node1", TTL).unwrap());
    assert!(fs.lease_check("node1").unwrap());

    // Wait for expiry + grace period (the old holder may still have
    // in-flight writes). From acquire time t0, now >= t0 + TTL + grace
    // gives now - expiry >= grace, so node2 may acquire.
    std::thread::sleep(std::time::Duration::from_secs(
        TTL + churnfs_core::lease::LEASE_GRACE_SECS,
    ));
    assert!(!fs.lease_check("node1").unwrap());

    // Node2 can now take over.
    assert!(fs.lease_acquire("node2", 60).unwrap());

    drop(fs);
    std::fs::remove_file(&img).ok();
}

/// P0: exclusive-open lock — two writers cannot open the same image.
#[test]
fn p0_exclusive_open_lock() {
    let img = std::env::temp_dir().join(format!(
        "churnfs-excl-{}-{}.img",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&img);
    let lock_path = {
        let mut p = img.as_os_str().to_owned();
        p.push(".lock");
        std::path::PathBuf::from(p)
    };
    let _ = std::fs::remove_file(&lock_path);

    let fs1 = churnfs_core::engine::Fs::format(&img, 1024).expect("first format");

    // Second writer open must fail.
    match churnfs_core::engine::Fs::open(&img) {
        Ok(_) => panic!("second writer open should fail"),
        Err(churnfs_core::engine::FsError::Locked(_)) => {} // expected
        Err(e) => panic!("wrong error: {e:?}"),
    }

    drop(fs1);
    // After first writer drops, second writer can open.
    let _fs2 = churnfs_core::engine::Fs::open(&img).expect("open after drop");

    let _ = std::fs::remove_file(&img);
    let _ = std::fs::remove_file(&lock_path);
}
