//! Store conformance: the object-store behaviors the shared design
//! depends on (`docs/shared-object-design.md`, "Prerequisite: store
//! conformance"), checked through the `object_store` crate — the same
//! client the engine uses.
//!
//! - Conditional create: of N concurrent creates of one key, exactly
//!   one succeeds; an existing object is never replaced.
//! - Listing: an object is listed as soon as its PUT is acknowledged,
//!   and keys come back in order.
//! - Range GET returns exactly the requested bytes.
//! - Conditional update (compare-and-swap on the ETag).
//!
//! Runs against the S3-compatible store at `CHURNFS_MINIO_ENDPOINT`
//! (default `http://127.0.0.1:9000`), bucket `CHURNFS_MINIO_BUCKET`
//! (default `churnfs-test`; must exist). Skipped when the store is
//! unreachable unless `CHURNFS_MINIO_REQUIRED=1`. `e2e/run.sh --object`
//! runs it against RustFS. Each run uses a unique prefix.

#![cfg(feature = "s3")]

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::future::join_all;
use futures::TryStreamExt;
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{Error, ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use tokio::runtime::Runtime;

/// Connected store, a unique key prefix for this test, and a runtime.
/// `None` means the store is unreachable and the test should skip.
fn setup(test: &str) -> Option<(Arc<dyn ObjectStore>, String, Runtime)> {
    let endpoint =
        std::env::var("CHURNFS_MINIO_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:9000".into());
    let bucket = std::env::var("CHURNFS_MINIO_BUCKET").unwrap_or_else(|_| "churnfs-test".into());
    let store: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(&endpoint)
            .with_bucket_name(&bucket)
            .with_region("us-east-1")
            .with_access_key_id("minioadmin")
            .with_secret_access_key("minioadmin")
            .with_allow_http(true)
            // Create => `If-None-Match: *`, Update => `If-Match: <etag>`.
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()
            .expect("build S3 client"),
    );
    let rt = Runtime::new().expect("tokio runtime");
    let prefix = format!(
        "conformance-{test}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    // Probe: a GET of a missing key must answer NotFound. Anything
    // else (connection refused, missing bucket) means no usable store.
    let probe = rt.block_on(store.get(&Path::from(format!("{prefix}/probe"))));
    match probe {
        Err(Error::NotFound { .. }) => Some((store, prefix, rt)),
        other => {
            let why = match other {
                Ok(_) => "probe key unexpectedly exists".to_string(),
                Err(e) => e.to_string(),
            };
            if std::env::var("CHURNFS_MINIO_REQUIRED").is_ok() {
                panic!("object store required but unusable at {endpoint} bucket {bucket}: {why}");
            }
            eprintln!("SKIP {test}: object store unusable at {endpoint} bucket {bucket}: {why}");
            None
        }
    }
}

fn create_opts() -> PutOptions {
    PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    }
}

async fn create(store: &dyn ObjectStore, key: &Path, body: Vec<u8>) -> Result<(), Error> {
    store
        .put_opts(key, PutPayload::from(body), create_opts())
        .await
        .map(|_| ())
}

async fn read(store: &dyn ObjectStore, key: &Path) -> Vec<u8> {
    store
        .get(key)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("read body")
        .to_vec()
}

/// A second create of an existing key fails and leaves the object as
/// it was.
#[test]
fn create_is_refused_when_object_exists() {
    let Some((store, prefix, rt)) = setup("create-existing") else {
        return;
    };
    rt.block_on(async {
        let key = Path::from(format!("{prefix}/obj"));
        create(store.as_ref(), &key, b"first".to_vec())
            .await
            .expect("first create succeeds");
        let second = create(store.as_ref(), &key, b"second".to_vec()).await;
        assert!(
            matches!(second, Err(Error::AlreadyExists { .. })),
            "second create must fail with AlreadyExists, got {second:?}"
        );
        assert_eq!(read(store.as_ref(), &key).await, b"first");
    });
}

/// The commit race: many writers create the same key at once. Exactly
/// one wins, every other writer is told the object exists, and the
/// stored body is the winner's. Bodies are large enough that the
/// uploads overlap.
#[test]
fn concurrent_create_has_exactly_one_winner() {
    const ROUNDS: usize = 20;
    const WRITERS: usize = 32;
    const BODY_LEN: usize = 256 * 1024;

    let Some((store, prefix, rt)) = setup("create-race") else {
        return;
    };
    rt.block_on(async {
        for round in 0..ROUNDS {
            let key = Path::from(format!("{prefix}/manifest/{round:020}"));
            let body_of = |w: usize| vec![(w % 251) as u8 + 1; BODY_LEN];
            let tasks = (0..WRITERS).map(|w| {
                let store = Arc::clone(&store);
                let key = key.clone();
                let body = body_of(w);
                tokio::spawn(async move { create(store.as_ref(), &key, body).await })
            });
            let results: Vec<Result<(), Error>> = join_all(tasks)
                .await
                .into_iter()
                .map(|joined| joined.expect("writer task panicked"))
                .collect();

            let winners: Vec<usize> = results
                .iter()
                .enumerate()
                .filter(|(_, r)| r.is_ok())
                .map(|(w, _)| w)
                .collect();
            for (w, r) in results.iter().enumerate() {
                assert!(
                    matches!(r, Ok(()) | Err(Error::AlreadyExists { .. })),
                    "round {round} writer {w}: unexpected result {r:?}"
                );
            }
            assert_eq!(
                winners.len(),
                1,
                "round {round}: expected exactly one winner, got writers {winners:?}"
            );
            assert_eq!(
                read(store.as_ref(), &key).await,
                body_of(winners[0]),
                "round {round}: stored body is not the winner's"
            );
        }
    });
}

/// Finding the newest manifest: right after a PUT is acknowledged, a
/// listing that starts after the previous key returns the new key, and
/// a full listing is complete and ordered.
#[test]
fn listing_sees_acknowledged_puts_in_order() {
    const COUNT: usize = 100;

    let Some((store, prefix, rt)) = setup("list") else {
        return;
    };
    rt.block_on(async {
        let dir = Path::from(format!("{prefix}/manifest"));
        let key_of = |n: usize| Path::from(format!("{prefix}/manifest/{n:020}"));
        create(store.as_ref(), &key_of(0), b"m0".to_vec())
            .await
            .expect("create first key");
        for n in 1..=COUNT {
            create(store.as_ref(), &key_of(n), format!("m{n}").into_bytes())
                .await
                .expect("create key");
            let newer: Vec<Path> = store
                .list_with_offset(Some(&dir), &key_of(n - 1))
                .map_ok(|meta| meta.location)
                .try_collect()
                .await
                .expect("list with offset");
            assert_eq!(
                newer,
                vec![key_of(n)],
                "listing after key {} right after creating key {n}",
                n - 1
            );
        }
        let all: Vec<Path> = store
            .list(Some(&dir))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .expect("list");
        let expected: Vec<Path> = (0..=COUNT).map(key_of).collect();
        assert_eq!(all, expected, "full listing must be complete and ordered");
    });
}

/// Segment reads: a range GET returns exactly the requested bytes.
#[test]
fn range_get_returns_requested_bytes() {
    let Some((store, prefix, rt)) = setup("range") else {
        return;
    };
    rt.block_on(async {
        let key = Path::from(format!("{prefix}/segment"));
        let body: Vec<u8> = (0..1024 * 1024u32)
            .map(|i| (i.wrapping_mul(2654435761) >> 24) as u8)
            .collect();
        create(store.as_ref(), &key, body.clone())
            .await
            .expect("create segment");
        for (start, end) in [
            (0u64, 4096u64),
            (4096, 8192),
            (1024 * 1024 - 4096, 1024 * 1024),
        ] {
            let got = store.get_range(&key, start..end).await.expect("range get");
            assert_eq!(
                got.as_ref(),
                &body[start as usize..end as usize],
                "bytes {start}..{end}"
            );
        }
    });
}

/// Compare-and-swap on the ETag: an update against the current version
/// succeeds, one against a stale version fails and changes nothing.
/// The design uses this only for the heartbeat objects.
#[test]
fn update_requires_current_version() {
    let Some((store, prefix, rt)) = setup("update") else {
        return;
    };
    rt.block_on(async {
        let key = Path::from(format!("{prefix}/heartbeat"));
        let created = store
            .put_opts(&key, PutPayload::from(b"v1".to_vec()), create_opts())
            .await
            .expect("create");
        let v1 = UpdateVersion {
            e_tag: created.e_tag.clone(),
            version: created.version.clone(),
        };
        assert!(v1.e_tag.is_some(), "store returned no ETag on create");

        let update = |version: UpdateVersion, body: &'static [u8]| {
            let store = Arc::clone(&store);
            let key = key.clone();
            async move {
                let opts = PutOptions {
                    mode: PutMode::Update(version),
                    ..Default::default()
                };
                store
                    .put_opts(&key, PutPayload::from(body.to_vec()), opts)
                    .await
            }
        };

        update(v1.clone(), b"v2")
            .await
            .expect("update against the current version succeeds");
        let stale = update(v1, b"v3").await;
        assert!(
            matches!(stale, Err(Error::Precondition { .. })),
            "update against a stale version must fail with Precondition, got {stale:?}"
        );
        assert_eq!(read(store.as_ref(), &key).await, b"v2");
    });
}
