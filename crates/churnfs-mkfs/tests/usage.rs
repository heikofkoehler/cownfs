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

/// Wrong names and options end the program before the store is asked: nobody
/// listens there.
#[test]
fn what_a_new_volume_is_called() {
    let dir = dir("names");
    let id = "0123456789abcdef0123456789abcdef";
    let uri = format!("s3://b/ns/{id}");
    let hyphens = "s3://b/ns/01234567-89ab-cdef-0123-456789abcdef";
    let cases = [
        (
            &["--junction", "vol1", "s3://b/ns/v1"][..],
            "churnfs-mkfs --cluster s3://b/ns/NAME",
        ),
        (&["s3://b/ns/v1", "--junction=vol1"], "--junction is gone"),
        (&[&uri], "a new volume gets its uuid by itself: give a name"),
        (
            &["--cluster", &uri],
            "a new volume gets its uuid by itself: give a name",
        ),
        (&[hyphens], "32 lowercase hex digits without hyphens"),
        (
            &["--split-from", "a/b", "--path", "/", "s3://b/ns/v1"],
            "a/b",
        ),
        (&["--cluster", "s3://b"], "s3://"),
        (&["--cluster", "a.img"], "--cluster needs an s3:// volume"),
    ];
    for (args, want) in cases {
        let out = Command::new(env!("CARGO_BIN_EXE_churnfs-mkfs"))
            .args(args)
            .current_dir(&dir)
            .env("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {err}");
        assert!(err.contains(want), "{args:?}: {err}");
        assert!(!err.contains("127.0.0.1"), "{err}");
    }
    assert_eq!(files(&dir), 0);
    std::fs::remove_dir_all(&dir).ok();
}

/// Run it where no file can grow beyond a few KiB, so that formatting fails.
fn run_without_room(dir: &PathBuf) -> Output {
    // The signal would end the program before it sees the error.
    let script = r#"trap '' XFSZ; ulimit -f 8; exec "$0" --size 1M a.img"#;
    Command::new("sh")
        .args(["-c", script, env!("CARGO_BIN_EXE_churnfs-mkfs")])
        .current_dir(dir)
        .output()
        .unwrap()
}

#[test]
fn a_failed_format_leaves_nothing() {
    let dir = dir("failed");
    let out = run_without_room(&dir);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert_eq!(files(&dir), 0, "{out:?}");
    // A file that was there stays.
    std::fs::write(dir.join("a.img"), b"mine").unwrap();
    std::fs::write(dir.join("a.img.lock"), b"").unwrap();
    let out = run_without_room(&dir);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert_eq!(std::fs::read(dir.join("a.img")).unwrap(), b"mine");
    assert_eq!(files(&dir), 2);
    // With room it works.
    std::fs::remove_file(dir.join("a.img")).unwrap();
    let out = run(&["--size", "1M", "a.img"], &dir);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    std::fs::remove_dir_all(&dir).ok();
}

/// A setting of an earlier version ends the program before the store is asked:
/// nobody listens there.
#[test]
fn old_settings_are_refused() {
    let settings = [
        ("CHURNFS_ETCD", "http://127.0.0.1:1"),
        ("CHURNFS_S3_CONDITIONAL", "0"),
    ];
    for (name, value) in settings {
        let out = Command::new(env!("CARGO_BIN_EXE_churnfs-mkfs"))
            .arg("s3://b/r/v")
            .env("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .env_remove("CHURNFS_ETCD")
            .env_remove("CHURNFS_S3_CONDITIONAL")
            .env(name, value)
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{name}: {err}");
        assert!(err.contains(name) && err.contains("Unset it"), "{err}");
    }
}
