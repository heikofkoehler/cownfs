//! Reliability: lease races, checksum on snapshots, backup corruption.

#[path = "../../churnfs-nfs/tests/common/image.rs"]
mod image;

use churnfs_core::engine::{Fs, ROOT_INO};
use image::close_image;
use std::sync::{Arc, Mutex};
use std::thread;

#[test]
fn lease_concurrent_acquire() {
    // Two threads racing to acquire: exactly one wins.
    let dir = std::env::temp_dir();
    let img = dir.join(format!("churnfs-lease-race-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);
    close_image(Fs::format(&img, 256).unwrap(), &img);

    let results = Arc::new(Mutex::new(Vec::new()));
    let mut handles = vec![];
    for i in 0..4 {
        let img = img.clone();
        let results = results.clone();
        handles.push(thread::spawn(move || {
            // P0: exclusive-open lock — only one opener wins; the rest get
            // FsError::Locked, which counts as "did not win" (not a failure).
            let mut fs = match Fs::open(&img) {
                Ok(fs) => fs,
                Err(churnfs_core::engine::FsError::Locked(_)) => return,
                Err(e) => panic!("unexpected open error: {e:?}"),
            };
            let won = fs.lease_acquire(&format!("node{i}"), 60).unwrap();
            results.lock().unwrap().push((i, won));
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let results = results.lock().unwrap();
    let winners: Vec<_> = results.iter().filter(|(_, w)| *w).collect();
    assert_eq!(winners.len(), 1, "exactly one winner, got {results:?}");

    std::fs::remove_file(&img).ok();
}

#[test]
fn checksum_verified_on_snapshot_read() {
    // Checksums are verified even when reading from snapshots.
    let dir = std::env::temp_dir();
    let img = dir.join(format!("churnfs-cksum-snap-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);

    let mut fs = Fs::format(&img, 256).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 1000, 1000).unwrap();
    let data = vec![0xCDu8; 4096];
    fs.write(ino, 0, &data).unwrap();
    let snap = fs.snapshot_create(b"snap1").unwrap();
    fs.commit().unwrap();
    close_image(fs, &img);

    // Corrupt the data block.
    let mut img_data = std::fs::read(&img).unwrap();
    for chunk in img_data.chunks_exact_mut(4096) {
        if chunk.iter().all(|&b| b == 0xCD) {
            chunk[0] ^= 0xFF;
            break;
        }
    }
    std::fs::write(&img, &img_data).unwrap();

    // Snapshot read should detect corruption.
    let fs = Fs::open(&img).unwrap();
    let result = fs.snapshot_read(snap, ino, 0, data.len());
    assert!(result.is_err(), "snapshot read should detect corruption");

    std::fs::remove_file(&img).ok();
}

#[test]
fn backup_verify_detects_corruption() {
    // A corrupted backup file fails verification.
    use std::process::Command;

    let dir = std::env::temp_dir();
    let pid = std::process::id();
    let img = dir.join(format!("bkup-corr-{pid}.img"));
    let bak = dir.join(format!("bkup-corr-{pid}.bak"));
    for p in [&img, &bak] {
        let _ = std::fs::remove_file(p);
    }

    let mut fs = Fs::format(&img, 256).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 1000, 1000).unwrap();
    fs.write(ino, 0, &[0xEEu8; 100]).unwrap();
    fs.commit().unwrap();
    close_image(fs, &img);

    // churnfs-backup is built by the churnfs-nfs package.
    let bin = workspace_bin("churnfs-backup");

    let out = Command::new(&bin)
        .args(["create", img.to_str().unwrap(), bak.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(out.status.success());

    // Corrupt the backup.
    let mut bak_data = std::fs::read(&bak).unwrap();
    let mid = bak_data.len() / 2;
    bak_data[mid] ^= 0xFF;
    std::fs::write(&bak, &bak_data).unwrap();

    // Verify should fail.
    let out = Command::new(&bin)
        .args(["verify", bak.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        !out.status.success(),
        "verify should fail on corrupted backup"
    );

    for p in [&img, &bak] {
        let _ = std::fs::remove_file(p);
    }
}

/// Locate a binary built by another workspace package. Walks up from the test
/// executable because Cargo's output layout differs across versions
/// (`target/debug/deps/<test>` vs `target/debug/build/<pkg>/<hash>/out/<test>`).
fn workspace_bin(name: &str) -> std::path::PathBuf {
    let exe = std::env::current_exe().expect("current test exe");
    let file = format!("{name}{}", std::env::consts::EXE_SUFFIX);
    exe.ancestors()
        .skip(1)
        .map(|d| d.join(&file))
        .find(|p| p.is_file())
        .unwrap_or_else(|| {
            panic!(
                "{file} not found above {}; run `cargo build --workspace` first",
                exe.display()
            )
        })
}
