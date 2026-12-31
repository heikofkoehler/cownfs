//! The program explains itself and refuses arguments it does not know.

use std::path::PathBuf;
use std::process::{Command, Output};

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("churnfs-fsck-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn run(args: &[&str], dir: &PathBuf) -> Output {
    Command::new(env!("CARGO_BIN_EXE_churnfs-fsck"))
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
    for args in [&["--help"][..], &["-h"], &["a.img", "--help"]] {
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
