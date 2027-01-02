//! No volume is made in a store that ignores conditional writes.

#[path = "../../churnfs-nfs/tests/common/careless_store.rs"]
mod careless_store;

use std::process::Command;

#[test]
fn a_store_that_ignores_conditional_writes_is_refused() {
    let (url, seen) = careless_store::start();
    let out = Command::new(env!("CARGO_BIN_EXE_churnfs-mkfs"))
        .args(["--size", "16M", "s3://b/r/v"])
        .env("AWS_ENDPOINT_URL", url)
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .env_remove("AWS_SESSION_TOKEN")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(err.contains("ignores If-None-Match"), "{err}");
    let seen = seen.lock().unwrap();
    let mut puts = seen.iter().filter(|r| r.starts_with("put "));
    assert!(puts.all(|r| r.contains("/r/cluster/check/")), "{seen:?}");
}
