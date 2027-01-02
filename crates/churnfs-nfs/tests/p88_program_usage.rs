//! Every program explains itself and refuses arguments it does not know,
//! before it touches a file.

#[path = "../../churnfs-core/tests/common/image.rs"]
mod image;

use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use churnfs_core::engine::Fs;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("churnfs-usage-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Runs `program` in the empty directory `dir`, which must stay empty. A
/// program that takes an argument for a file name may run on, so it is
/// stopped after a while.
fn run(program: &str, args: &[&str], dir: &PathBuf) -> Output {
    let mut child = Command::new(program)
        .args(args)
        .current_dir(dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let end = Instant::now() + Duration::from_secs(10);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > end {
            child.kill().unwrap();
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let left = std::fs::read_dir(dir).unwrap().count();
    assert_eq!(left, 0, "{program} {args:?} made files");
    child.wait_with_output().unwrap()
}

const PROGRAMS: [(&str, i32); 8] = [
    (env!("CARGO_BIN_EXE_churnfs-server"), 2),
    (env!("CARGO_BIN_EXE_churnfs-ds"), 1),
    (env!("CARGO_BIN_EXE_churnfs-replicate"), 1),
    (env!("CARGO_BIN_EXE_churnfs-snapshot"), 1),
    (env!("CARGO_BIN_EXE_churnfs-xattr"), 1),
    (env!("CARGO_BIN_EXE_churnfs-backup"), 1),
    (env!("CARGO_BIN_EXE_churnfs-shard"), 1),
    (env!("CARGO_BIN_EXE_churnfs-cluster"), 1),
];

#[test]
fn every_program_has_help_and_knows_its_arguments() {
    let dir = dir("all");
    for (program, wrong_usage) in PROGRAMS {
        for flag in ["--help", "-h"] {
            let out = run(program, &[flag], &dir);
            assert_eq!(out.status.code(), Some(0), "{program} {flag}: {out:?}");
            assert!(
                out.stdout.starts_with(b"usage:") && out.stderr.is_empty(),
                "{program} {flag}: {out:?}"
            );
        }
        for flag in ["--nonsense", "-n"] {
            let out = run(program, &[flag], &dir);
            assert_eq!(out.status.code(), Some(wrong_usage), "{program}: {out:?}");
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(err.contains(flag) && err.contains("unknown"), "{err}");
        }
    }
    // Where a file name is expected.
    for (program, args) in [
        (PROGRAMS[0].0, &["--read-only", "-x"][..]),
        (PROGRAMS[2].0, &["receive", "--force"]),
        (PROGRAMS[2].0, &["send", "a.img", "host:1", "--stat", "f"]),
        (PROGRAMS[3].0, &["create", "--force", "name"]),
        (PROGRAMS[4].0, &["list", "a.img", "--all"]),
        (PROGRAMS[5].0, &["create", "a.img", "--force"]),
        (PROGRAMS[5].0, &["create-inc", "a.img", "-snap", "--force"]),
        (PROGRAMS[6].0, &["init", "--force"]),
        (PROGRAMS[7].0, &["init", "--shard", "2"]),
    ] {
        let out = run(program, args, &dir);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains("unknown"),
            "{args:?}: {err}"
        );
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn names_and_values_may_start_with_a_dash() {
    let dir = dir("dash");
    let img = dir.join("a.img");
    image::close_image(Fs::format(&img, 512).unwrap(), &img);
    let run = |program: &str, args: &[&str]| {
        let img = img.to_str().unwrap();
        let args = args.iter().map(|a| if *a == "IMG" { img } else { a });
        let out = Command::new(program).args(args).output().unwrap();
        assert!(out.status.success(), "{out:?}");
        String::from_utf8(out.stdout).unwrap()
    };
    let xattr = PROGRAMS[4].0;
    run(xattr, &["set", "IMG", "/", "user.n", "-5"]);
    run(xattr, &["set", "IMG", "/", "--name", "-h"]);
    assert_eq!(run(xattr, &["get", "IMG", "/", "user.n"]), "-5\n");
    assert_eq!(run(xattr, &["get", "IMG", "/", "--name"]), "-h\n");
    run(xattr, &["remove", "IMG", "/", "--name"]);
    let snapshot = PROGRAMS[3].0;
    run(snapshot, &["create", "IMG", "-daily"]);
    assert!(run(snapshot, &["list", "IMG"]).contains("-daily"));
    std::fs::remove_dir_all(&dir).ok();
}
