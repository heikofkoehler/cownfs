//! Store helpers shared by the integration tests: run a test body
//! against the in-memory stores and, when reachable, against the
//! S3-compatible store at `CHURNFS_MINIO_ENDPOINT` (default
//! `http://127.0.0.1:9000`), bucket `CHURNFS_MINIO_BUCKET` (default
//! `churnfs-test`). The S3 half skips when no store answers unless
//! `CHURNFS_MINIO_REQUIRED=1`.

#![allow(dead_code)]

pub mod cut;
pub mod dir_bucket;
pub mod forks;
pub mod live_map;

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use churnfs_object::metered::Handle;
use churnfs_object::sparse_mem::SparseMemStore;
use churnfs_object::{Bucket, MemObjectStore, MeteredBucket, StoreStats};

/// A unique key root for this test run.
pub fn unique_root(test: &str) -> String {
    format!(
        "mlog-{test}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

/// A fresh connection to the S3 store per call (one per simulated
/// node), or `None` to skip.
#[cfg(feature = "s3")]
pub fn s3_bucket(test: &str) -> Option<Arc<dyn Bucket>> {
    let endpoint =
        std::env::var("CHURNFS_MINIO_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:9000".into());
    let bucket = std::env::var("CHURNFS_MINIO_BUCKET").unwrap_or_else(|_| "churnfs-test".into());
    let b = churnfs_object::S3Bucket::connect(
        &endpoint,
        &bucket,
        "us-east-1",
        "minioadmin",
        "minioadmin",
    )
    .expect("build S3 client");
    // Probe: a missing key must read as None. Anything else means no
    // usable store.
    match b.get(&format!("{}/probe", unique_root(test))) {
        Ok(None) => Some(Arc::new(b)),
        other => {
            let why = match other {
                Ok(Some(_)) => "probe key unexpectedly exists".to_string(),
                Err(e) => e.to_string(),
                Ok(None) => unreachable!(),
            };
            if std::env::var("CHURNFS_MINIO_REQUIRED").is_ok() {
                panic!("object store required but unusable at {endpoint} bucket {bucket}: {why}");
            }
            eprintln!(
                "SKIP {test} (s3): object store unusable at {endpoint} bucket {bucket}: {why}"
            );
            None
        }
    }
}

#[cfg(not(feature = "s3"))]
pub fn s3_bucket(_test: &str) -> Option<Arc<dyn Bucket>> {
    None
}

/// Run `f` with a bucket factory: on both in-memory stores and on one with
/// its calls counted (every "node" shares one store), then S3 (every node
/// gets its own connection).
pub fn on_each_store(test: &str, f: impl Fn(&(dyn Fn() -> Arc<dyn Bucket> + Sync), &str)) {
    let mem: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    f(&|| mem.clone(), &unique_root(test));
    let sparse: Arc<dyn Bucket> = Arc::new(SparseMemStore::new());
    f(&|| sparse.clone(), &unique_root(test));
    // The counting wrapper must keep every promise of the store below it.
    let metered: Arc<dyn Bucket> = Arc::new(MeteredBucket::new(
        Arc::new(MemObjectStore::new()),
        StoreStats::new(),
        Handle::Data,
    ));
    f(&|| metered.clone(), &unique_root(test));
    if s3_bucket(test).is_some() {
        f(&|| s3_bucket(test).unwrap(), &unique_root(test));
    }
}

/// A store with the same objects.
pub fn copy_of(store: &MemObjectStore) -> MemObjectStore {
    let copy = MemObjectStore::new();
    for key in store.list_after("", None).unwrap() {
        let data = store.get(&key).unwrap().unwrap();
        copy.put_create(&key, data).unwrap();
    }
    copy
}
