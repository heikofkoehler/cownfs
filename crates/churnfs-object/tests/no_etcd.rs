//! etcd is gone for good: besides the refusal of the old settings and the
//! history of the project, nothing in the repository names it.

use std::path::Path;
use std::process::Command;

const ALLOWED: [&str; 8] = [
    "crates/churnfs-fsck/tests/usage.rs",
    "crates/churnfs-mkfs/tests/usage.rs",
    "crates/churnfs-nfs/tests/p73_server_flags.rs",
    "crates/churnfs-object/src/uri.rs",
    "crates/churnfs-object/tests/no_etcd.rs",
    "docs/history.md",
    "docs/plan-items.md",
    "docs/plan.md",
];

#[test]
fn nothing_names_etcd() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let out = Command::new("git")
        .current_dir(&root)
        .args(["grep", "-il", "-e", "etcd", "-e", "CHURNFS_S3_CONDITIONAL"])
        .output();
    // This file names it, so a checkout always has a match.
    let Some(out) = out.ok().filter(|o| o.status.success()) else {
        eprintln!("skipped: no git checkout");
        return;
    };
    let found = String::from_utf8(out.stdout).unwrap();
    let extra: Vec<&str> = found.lines().filter(|f| !ALLOWED.contains(f)).collect();
    assert!(extra.is_empty(), "etcd is named in {extra:?}");
}
