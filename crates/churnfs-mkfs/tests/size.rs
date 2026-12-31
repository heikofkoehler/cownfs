//! The smallest size that mkfs accepts, and that it is of use.

use std::process::{Command, Output};

use churnfs_core::engine::{Fs, ROOT_INO};

fn mkfs(size: &str, target: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_churnfs-mkfs"))
        .args(["--size", size, target])
        .output()
        .unwrap()
}

#[test]
fn the_smallest_disk_takes_a_file() {
    let dir = std::env::temp_dir().join(format!("churnfs-mkfs-size-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let image = dir.join("image");
    let path = image.to_str().unwrap();
    // The size is checked before a volume's store is contacted.
    for size in ["64K", "512K", "1020K", "1026K"] {
        for target in [path, "s3://bucket/volume"] {
            let out = mkfs(size, target);
            let err = String::from_utf8_lossy(&out.stderr).into_owned();
            assert_eq!(out.status.code(), Some(2), "{size} {target}: {err}");
            assert!(err.contains("at least 1M"), "{size} {target}: {err}");
        }
        assert!(!image.exists());
    }
    assert!(mkfs("1M", path).status.success());
    let mut fs = Fs::open(&image).unwrap();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    // Most of the disk can be used.
    fs.write(f, 0, &[7; 600 << 10]).unwrap();
    fs.commit().unwrap();
    drop(fs);
    let fs = Fs::open(&image).unwrap();
    assert_eq!(fs.read(f, 0, 1 << 20).unwrap(), [7; 600 << 10]);
    fs.check().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}
