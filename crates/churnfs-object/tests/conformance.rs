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
//! - HEAD, listing with ETags, conditional GET, conditional replace and
//!   batch delete, through [`churnfs_object::Bucket`] and also on the in-memory
//!   stores.
//!
//! Runs against the S3-compatible store at `CHURNFS_MINIO_ENDPOINT`
//! (default `http://127.0.0.1:9000`), bucket `CHURNFS_MINIO_BUCKET`
//! (default `churnfs-test`; must exist). Skipped when the store is
//! unreachable unless `CHURNFS_MINIO_REQUIRED=1`. `e2e/run.sh --object`
//! runs it against RustFS. Each run uses a unique prefix.

#![cfg(feature = "s3")]

mod common;

use std::sync::{Arc, Barrier};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use churnfs_object::sparse_mem::generated;
use churnfs_object::{check_conditional_writes, CreateError, ETag, Fetched, ReplaceError};
use common::on_each_store;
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

// The calls of `Bucket` that the engine will use for cheap ownership checks,
// leases and mass deletes, on the in-memory stores and on S3.

fn body(got: Fetched) -> (Vec<u8>, ETag) {
    match got {
        Fetched::Object { data, etag } => (data, etag),
        other => panic!("expected an object, got {other:?}"),
    }
}

/// Every call names the same version, and a known version is not sent
/// again.
#[test]
fn etags_agree_between_calls() {
    on_each_store("etags", |bucket, root| {
        let b = bucket();
        let key = format!("{root}/obj");
        assert_eq!(b.head(&key).unwrap(), None);
        assert_eq!(b.get_if_changed(&key, None).unwrap(), Fetched::Missing);

        let v1 = b.put_create_etag(&key, b"first".to_vec()).unwrap();
        let meta = b.head(&key).unwrap().unwrap();
        assert_eq!((&meta.etag, meta.size), (&v1, 5));
        let got = body(b.get_if_changed(&key, None).unwrap());
        assert_eq!(got, (b"first".to_vec(), v1.clone()));
        assert_eq!(
            b.get_if_changed(&key, Some(&v1)).unwrap(),
            Fetched::Unchanged
        );
        let again = b.put_create_etag(&key, b"other".to_vec());
        assert!(matches!(again, Err(CreateError::Exists)), "{again:?}");
        assert_eq!(b.head(&key).unwrap().unwrap().etag, v1);

        let v2 = b.put_etag(&key, b"second!".to_vec()).unwrap();
        assert_ne!(v1, v2);
        let meta = b.head(&key).unwrap().unwrap();
        assert_eq!((&meta.etag, meta.size), (&v2, 7));
        let got = body(b.get_if_changed(&key, Some(&v1)).unwrap());
        assert_eq!(got, (b"second!".to_vec(), v2.clone()));

        b.delete(&key).unwrap();
        assert_eq!(b.head(&key).unwrap(), None);
        assert_eq!(b.get_if_changed(&key, Some(&v2)).unwrap(), Fetched::Missing);
    });
}

/// A listing names the same version of each object as the other calls, so
/// one LIST shows which of many objects changed.
#[test]
fn listed_etags_agree_with_other_calls() {
    on_each_store("list-meta", |bucket, root| {
        let b = bucket();
        let dir = format!("{root}/dir");
        let key_of = |i: usize| format!("{dir}/{i:05}");
        assert!(b.list_meta(&dir, None).unwrap().is_empty());
        let mut want: Vec<_> = (0..3)
            .map(|i| {
                let etag = b.put_etag(&key_of(i), vec![b'a'; i + 1]).unwrap();
                (key_of(i), etag, i as u64 + 1)
            })
            .collect();
        b.put(&format!("{root}/dir-other"), vec![1]).unwrap();
        let listed = |after: Option<&str>| -> Vec<_> {
            let list = b.list_meta(&dir, after).unwrap();
            list.into_iter().map(|(k, m)| (k, m.etag, m.size)).collect()
        };
        assert_eq!(listed(None), want);
        assert_eq!(listed(Some(&key_of(0))), want[1..]);
        for (key, etag, size) in &want {
            let meta = b.head(key).unwrap().unwrap();
            assert_eq!((&meta.etag, meta.size), (etag, *size));
        }

        // Only the replaced object changes, and its listed ETag can be used.
        let old = listed(None)[1].1.clone();
        want[1].1 = b.put_if_match(&key_of(1), b"bb".to_vec(), &old).unwrap();
        assert_ne!(want[1].1, old);
        assert_eq!(listed(None), want);
    });
}

/// More objects than one page of a listing holds.
#[test]
fn list_meta_reads_every_page() {
    on_each_store("list-meta-pages", |bucket, root| {
        std::thread::scope(|s| {
            for t in 0..8 {
                s.spawn(move || {
                    let b = bucket();
                    for i in (t..1100).step_by(8) {
                        b.put(&format!("{root}/{i:05}"), vec![1]).unwrap();
                    }
                });
            }
        });
        let b = bucket();
        let keys: Vec<_> = b.list_meta(root, None).unwrap();
        let keys: Vec<_> = keys.into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys.len(), 1100);
        assert_eq!(keys, b.list_after(root, None).unwrap());
    });
}

/// A replace needs the current version. A stale one and a missing object
/// are refused, and nothing changes.
#[test]
fn replace_requires_the_current_version() {
    on_each_store("replace", |bucket, root| {
        let b = bucket();
        let key = format!("{root}/obj");
        let v1 = b.put_create_etag(&key, b"v1".to_vec()).unwrap();
        let v2 = b.put_if_match(&key, b"v2".to_vec(), &v1).unwrap();
        assert_eq!(b.head(&key).unwrap().unwrap().etag, v2);

        let stale = b.put_if_match(&key, b"v3".to_vec(), &v1);
        assert!(matches!(stale, Err(ReplaceError::Stale)), "{stale:?}");
        assert_eq!(b.get(&key).unwrap().as_deref(), Some(&b"v2"[..]));

        b.delete(&key).unwrap();
        for key in [key, format!("{root}/never")] {
            let missing = b.put_if_match(&key, b"v3".to_vec(), &v2);
            assert!(matches!(missing, Err(ReplaceError::Stale)), "{missing:?}");
            assert_eq!(b.get(&key).unwrap(), None);
        }
    });
}

/// Of several replaces of one version, exactly one succeeds.
#[test]
fn concurrent_replace_has_exactly_one_winner() {
    const ROUNDS: usize = 10;
    const WRITERS: usize = 8;

    on_each_store("replace-race", |bucket, root| {
        let nodes: Vec<_> = (0..WRITERS).map(|_| bucket()).collect();
        for round in 0..ROUNDS {
            let key = format!("{root}/{round}");
            let start = nodes[0].put_create_etag(&key, b"start".to_vec()).unwrap();
            let body_of = |w: usize| vec![w as u8 + 1; 64 * 1024];
            let gate = Barrier::new(WRITERS);
            let results: Vec<_> = std::thread::scope(|s| {
                let writers: Vec<_> = nodes
                    .iter()
                    .enumerate()
                    .map(|(w, b)| {
                        let (key, start, gate) = (&key, &start, &gate);
                        s.spawn(move || {
                            gate.wait();
                            b.put_if_match(key, body_of(w), start)
                        })
                    })
                    .collect();
                writers.into_iter().map(|t| t.join().unwrap()).collect()
            });
            let (mut won, mut lost) = (Vec::new(), 0);
            for (w, r) in results.into_iter().enumerate() {
                match r {
                    Ok(etag) => won.push((body_of(w), etag)),
                    Err(ReplaceError::Stale) => lost += 1,
                    Err(e) => panic!("round {round} writer {w}: {e}"),
                }
            }
            assert_eq!((won.len(), lost), (1, WRITERS - 1), "round {round}");
            let stored = body(nodes[0].get_if_changed(&key, None).unwrap());
            assert!(stored == won[0], "round {round}: not the winner's content");
        }
    });
}

/// Why every replace must write different content: equal bytes have equal
/// ETags, so a version that was replaced can become current again.
#[test]
fn equal_content_brings_an_old_etag_back() {
    on_each_store("aba", |bucket, root| {
        let b = bucket();
        let key = format!("{root}/obj");
        let first = b.put_create_etag(&key, b"A".to_vec()).unwrap();
        let second = b.put_if_match(&key, b"B".to_vec(), &first).unwrap();
        let third = b.put_if_match(&key, b"A".to_vec(), &second).unwrap();
        assert_eq!(first, third);
        b.put_if_match(&key, b"C".to_vec(), &first).unwrap();
    });
}

/// More keys than one request takes, some of which never existed.
#[test]
fn delete_many_deletes_all_and_only_the_given_keys() {
    on_each_store("delete-many", |bucket, root| {
        let b = bucket();
        let key_of = |i: usize| format!("{root}/dir/{i:05}");
        let made: Vec<usize> = (0..1100).filter(|i| i % 22 != 0).collect();
        assert_eq!(made.len(), 1050);
        std::thread::scope(|s| {
            for part in made.chunks(150) {
                s.spawn(move || {
                    let b = bucket();
                    for &i in part {
                        b.put_create(&key_of(i), vec![1]).unwrap();
                    }
                });
            }
        });
        let neighbour = format!("{root}/dir/00000x");
        b.put_create(&neighbour, vec![1]).unwrap();
        let dir = format!("{root}/dir");
        assert_eq!(b.list_after(&dir, None).unwrap().len(), 1051);

        assert!(b.delete_many(&[]).is_empty());
        let keys: Vec<String> = (0..1100).map(key_of).collect();
        let results = b.delete_many(&keys);
        assert_eq!(results.len(), keys.len());
        for (key, r) in keys.iter().zip(&results) {
            assert!(r.is_ok(), "{key}: {r:?}");
        }
        assert_eq!(b.list_after(&dir, None).unwrap(), [neighbour]);
    });
}

/// The same promises with the test data that the sparse in-memory store
/// keeps by its seed: exact bytes, one winner, and an ETag of the content.
#[test]
fn generated_content_is_stored_exactly() {
    const WRITERS: usize = 8;

    on_each_store("generated", |bucket, root| {
        let b = bucket();
        let key = format!("{root}/dir/obj");
        // Like a segment: blocks, then a short end.
        let mut first = generated(1000, 64);
        first.extend_from_slice(b"trailer");
        let v1 = b.put_create_etag(&key, first.clone()).unwrap();
        let again = b.put_create(&key, generated(5000, 64));
        assert!(matches!(again, Err(CreateError::Exists)), "{again:?}");
        assert!(b.get(&key).unwrap().unwrap() == first);
        for (start, end) in [
            (0, 4096),
            (4096, 8192),
            (4095, 4097),
            (10_000, 100_001),
            (first.len() - 5000, first.len()),
        ] {
            let got = b.get_range(&key, start as u64, (end - start) as u64);
            assert!(got.unwrap().unwrap() == first[start..end], "{start}..{end}");
        }

        // One bit is another version; the old content brings the old one back.
        let mut flipped = first.clone();
        flipped[20_000] ^= 1;
        let v2 = b.put_if_match(&key, flipped.clone(), &v1).unwrap();
        assert_ne!(v1, v2);
        assert!(body(b.get_if_changed(&key, Some(&v1)).unwrap()) == (flipped, v2.clone()));
        let stale = b.put_if_match(&key, generated(1, 1), &v1);
        assert!(matches!(stale, Err(ReplaceError::Stale)), "{stale:?}");
        assert_eq!(b.put_if_match(&key, first.clone(), &v2).unwrap(), v1);
        let listed = b.list_meta(&format!("{root}/dir"), None).unwrap();
        let listed: Vec<_> = listed.iter().map(|(k, m)| (k, &m.etag, m.size)).collect();
        assert_eq!(listed, [(&key, &v1, first.len() as u64)]);

        let key = format!("{root}/race");
        let body_of = |w: usize| generated(w as u64 * 1000, 64);
        let gate = Barrier::new(WRITERS);
        let won: Vec<bool> = std::thread::scope(|s| {
            let writers: Vec<_> = (0..WRITERS)
                .map(|w| {
                    let (key, gate) = (&key, &gate);
                    s.spawn(move || {
                        let b = bucket();
                        gate.wait();
                        match b.put_create(key, body_of(w)) {
                            Ok(()) => true,
                            Err(CreateError::Exists) => false,
                            Err(e) => panic!("writer {w}: {e}"),
                        }
                    })
                })
                .collect();
            writers.into_iter().map(|t| t.join().unwrap()).collect()
        });
        assert_eq!(won.iter().filter(|w| **w).count(), 1, "{won:?}");
        let winner = won.iter().position(|w| *w).unwrap();
        assert!(b.get(&key).unwrap().unwrap() == body_of(winner));
    });
}

/// What every process asks before it writes.
#[test]
fn the_check_at_the_start_passes() {
    on_each_store("check", |connect, root| {
        let store = connect();
        check_conditional_writes(store.as_ref(), root, Duration::from_secs(60)).unwrap();
        let left = store.list_after(&format!("{root}/cluster"), None).unwrap();
        assert!(left.is_empty(), "{left:?}");
    });
}
