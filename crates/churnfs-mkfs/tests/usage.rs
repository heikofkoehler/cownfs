//! The program explains itself, and leaves nothing behind when it refuses.

use std::path::PathBuf;
use std::process::{Command, Output};

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("churnfs-mkfs-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn run(args: &[&str], dir: &PathBuf) -> Output {
    Command::new(env!("CARGO_BIN_EXE_churnfs-mkfs"))
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap()
}

fn files(dir: &PathBuf) -> usize {
    std::fs::read_dir(dir).unwrap().count()
}

#[test]
fn help_and_unknown_arguments() {
    let dir = dir("usage");
    for args in [
        &["--help"][..],
        &["-h"],
        &["--size", "1M", "a.img", "--help"],
    ] {
        let out = run(args, &dir);
        assert_eq!(out.status.code(), Some(0), "{args:?}: {out:?}");
        assert!(out.stdout.starts_with(b"usage:"), "{out:?}");
        assert_eq!(files(&dir), 0, "{args:?}");
    }
    for args in [&["--nonsense"][..], &["-n"], &["a.img", "--nonsense"]] {
        let out = run(args, &dir);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {out:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("unknown argument: -"), "{err}");
        assert!(err.contains("usage:"), "{err}");
        assert_eq!(files(&dir), 0, "{args:?}");
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_failed_format_leaves_nothing() {
    let dir = dir("failed");
    // Large enough for the check of the arguments, too small for an image.
    let out = run(&["--size", "64K", "a.img"], &dir);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert_eq!(files(&dir), 0, "{out:?}");
    // A file that was there stays.
    std::fs::write(dir.join("a.img"), b"mine").unwrap();
    std::fs::write(dir.join("a.img.lock"), b"").unwrap();
    let out = run(&["--size", "64K", "a.img"], &dir);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert_eq!(std::fs::read(dir.join("a.img")).unwrap(), b"mine");
    assert_eq!(files(&dir), 2);
    std::fs::remove_dir_all(&dir).ok();
}
