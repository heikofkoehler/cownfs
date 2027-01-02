//! Shared-design phase 1a: the bucket contract and the manifest log
//! commit race (`docs/shared-object-design.md`, "Commit" and
//! "Ownership and fencing").
//!
//! Every test runs against the in-memory store and, when reachable,
//! against the S3-compatible store at `CHURNFS_MINIO_ENDPOINT` (default
//! `http://127.0.0.1:9000`), bucket `CHURNFS_MINIO_BUCKET` (default
//! `churnfs-test`). The S3 half skips when no store answers unless
//! `CHURNFS_MINIO_REQUIRED=1`. `e2e/run.sh --object` runs it against
//! RustFS. Each run uses a unique key root.

mod common;

use std::collections::BTreeMap;
use std::sync::{Barrier, Mutex};

use churnfs_core::volume::CHANGE_STEP;
use churnfs_object::keys::test_id;
use churnfs_object::manifest::Manifest;
use churnfs_object::{CommitError, CreateError, ManifestLog, VolumeKeys};
use common::on_each_store;

#[test]
fn bucket_contract() {
    on_each_store("contract", |bucket, root| {
        let b = bucket();
        let k = |s: &str| format!("{root}/{s}");

        b.put_create(&k("d/a"), b"A".to_vec()).unwrap();
        assert!(matches!(
            b.put_create(&k("d/a"), b"X".to_vec()),
            Err(CreateError::Exists)
        ));
        assert_eq!(b.get(&k("d/a")).unwrap(), Some(b"A".to_vec()));
        assert_eq!(b.get(&k("d/missing")).unwrap(), None);

        let body: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
        b.put_create(&k("d/sub/seg"), body.clone()).unwrap();
        assert_eq!(
            b.get_range(&k("d/sub/seg"), 4096, 4096).unwrap().unwrap(),
            body[4096..8192]
        );
        assert_eq!(
            b.get_range(&k("d/sub/seg"), 9000, 1000).unwrap().unwrap(),
            body[9000..]
        );
        assert_eq!(b.get_range(&k("d/missing"), 0, 1).unwrap(), None);

        b.put_create(&k("d/b"), vec![]).unwrap();
        b.put_create(&k("dx/c"), vec![]).unwrap();
        assert_eq!(
            b.list_after(&k("d"), None).unwrap(),
            vec![k("d/a"), k("d/b"), k("d/sub/seg")],
            "recursive, ordered, and only under the directory"
        );
        assert_eq!(
            b.list_after(&k("d"), Some(&k("d/a"))).unwrap(),
            vec![k("d/b"), k("d/sub/seg")]
        );
        assert_eq!(
            b.list_after(&k("d"), Some(&k("d/sub/seg"))).unwrap(),
            Vec::<String>::new()
        );

        b.delete(&k("d/a")).unwrap();
        b.delete(&k("d/a")).unwrap();
        assert_eq!(b.get(&k("d/a")).unwrap(), None);
        // Write-once naming does not forbid a create after a delete;
        // the design never reuses a deleted key.
        b.put_create(&k("d/a"), b"again".to_vec()).unwrap();
    });
}

/// Every generation of the log has exactly one manifest; each follows
/// its predecessor and takes a new epoch when the owner changes.
fn check_log(log: &ManifestLog, last_gen: u64) -> Vec<Manifest> {
    let all: Vec<Manifest> = (1..=last_gen)
        .map(|g| {
            log.get(g)
                .unwrap()
                .unwrap_or_else(|| panic!("generation {g} missing"))
        })
        .collect();
    for w in all.windows(2) {
        w[1].check_follows(&w[0]).unwrap();
        if w[1].owner != w[0].owner {
            assert!(
                w[1].epoch > w[0].epoch,
                "owner change at {} without new epoch",
                w[1].generation
            );
        }
    }
    assert_eq!(log.head(0).unwrap().unwrap().generation, last_gen);
    assert!(log.get(last_gen + 1).unwrap().is_none());
    all
}

/// Design phase 1 test: many nodes race to take over one volume, over
/// and over. Exactly one wins every generation, every loser is told
/// it lost, and the log records the winner.
#[test]
fn concurrent_takeovers_have_one_winner_per_generation() {
    const NODES: usize = 6;
    const LAST_GEN: u64 = 25;

    on_each_store("takeover-race", |bucket, root| {
        let keys = VolumeKeys::new(root, test_id("vol-race")).unwrap();
        ManifestLog::in_bucket(bucket(), &keys)
            .create(&Manifest::genesis(test_id("vol-race"), "creator", 1 << 20))
            .unwrap();

        // gen -> nodes that were told they won it.
        let winners: Mutex<BTreeMap<u64, Vec<String>>> = Mutex::new(BTreeMap::new());
        let fenced = Mutex::new(0usize);
        let start = Barrier::new(NODES);
        std::thread::scope(|s| {
            for n in 0..NODES {
                let log = ManifestLog::in_bucket(bucket(), &keys);
                let (winners, fenced, start) = (&winners, &fenced, &start);
                s.spawn(move || {
                    let me = format!("node-{n}");
                    start.wait();
                    loop {
                        match log.take_over(&me) {
                            Ok(m) => {
                                if m.generation > LAST_GEN {
                                    break;
                                }
                                winners
                                    .lock()
                                    .unwrap()
                                    .entry(m.generation)
                                    .or_default()
                                    .push(me.clone());
                            }
                            Err(CommitError::Fenced) => *fenced.lock().unwrap() += 1,
                            Err(CommitError::Io(e)) => panic!("{me}: {e}"),
                        }
                        if log.head(0).unwrap().unwrap().generation >= LAST_GEN {
                            break;
                        }
                    }
                });
            }
        });

        let log = ManifestLog::in_bucket(bucket(), &keys);
        let head = log.head(0).unwrap().unwrap().generation;
        let all = check_log(&log, head);
        let winners = winners.into_inner().unwrap();
        for g in 2..=LAST_GEN.min(head) {
            let w = winners
                .get(&g)
                .unwrap_or_else(|| panic!("nobody won generation {g}"));
            assert_eq!(w.len(), 1, "generation {g} had winners {w:?}");
            assert_eq!(all[g as usize - 1].owner, w[0], "generation {g} owner");
            assert_eq!(
                all[g as usize - 1].epoch,
                g,
                "every takeover takes a new epoch"
            );
        }
        eprintln!(
            "takeover race: {} generations, {} fenced attempts",
            head - 1,
            fenced.into_inner().unwrap()
        );
    });
}

/// An owner commits steadily while another node takes over. The
/// owner's first commit after the takeover is fenced, and nothing it
/// tried after that is in the log.
#[test]
fn owner_is_fenced_by_takeover() {
    on_each_store("fence", |bucket, root| {
        let keys = VolumeKeys::new(root, test_id("vol-f")).unwrap();
        let owner_log = ManifestLog::in_bucket(bucket(), &keys);
        let mut g1 = Manifest::genesis(test_id("vol-f"), "owner", 1 << 20);
        g1.roots.snaps.live_nodes = 1;
        owner_log.create(&g1).unwrap();

        let start = Barrier::new(2);
        let trying = std::sync::atomic::AtomicBool::new(false);
        let (owner_last, taken) = std::thread::scope(|s| {
            let owner = s.spawn(|| {
                start.wait();
                let mut last = g1.clone();
                loop {
                    // Commit once per short transaction-group interval,
                    // as the server does; a tight loop would starve the
                    // taker forever (it reads the head, then loses).
                    // Once the taker is trying, commit no faster than it
                    // can read the head on a real store (a RustFS head
                    // read in CI takes longer than 2 ms).
                    assert!(last.generation < 5_000, "taker never won");
                    let pause = if trying.load(std::sync::atomic::Ordering::SeqCst) {
                        50
                    } else {
                        2
                    };
                    std::thread::sleep(std::time::Duration::from_millis(pause));
                    let mut next = last.next();
                    next.next_block = last.next_block + 3;
                    next.change_counter = last.change_counter + 1;
                    match owner_log.commit(&last, &next) {
                        Ok(()) => last = next,
                        Err(CommitError::Fenced) => return last,
                        Err(CommitError::Io(e)) => panic!("owner: {e}"),
                    }
                }
            });
            let taker = s.spawn(|| {
                let log = ManifestLog::in_bucket(bucket(), &keys);
                start.wait();
                // Let the owner commit a few generations first.
                while log.head(0).unwrap().unwrap().generation < 5 {
                    std::thread::yield_now();
                }
                trying.store(true, std::sync::atomic::Ordering::SeqCst);
                loop {
                    match log.take_over("taker") {
                        Ok(m) => return m,
                        Err(CommitError::Fenced) => continue,
                        Err(CommitError::Io(e)) => panic!("taker: {e}"),
                    }
                }
            });
            (owner.join().unwrap(), taker.join().unwrap())
        });

        assert_eq!(taken.generation, owner_last.generation + 1);
        assert_eq!(taken.epoch, owner_last.epoch + 1);
        assert_eq!(taken.roots, owner_last.roots);
        // Above all values that the old owner can have given out.
        assert!(taken.change_counter >= owner_last.change_counter + CHANGE_STEP);
        assert!(taken.next_block >= owner_last.next_block);
        let log = ManifestLog::in_bucket(bucket(), &keys);
        let all = check_log(&log, taken.generation);
        assert!(all[..all.len() - 1].iter().all(|m| m.owner == "owner"));

        // The restarted old owner reclaims the volume the same way.
        let back = log.take_over("owner").unwrap();
        assert_eq!(
            (back.generation, back.epoch),
            (taken.generation + 1, taken.epoch + 1)
        );
    });
}

/// Creating a volume that already exists is refused.
#[test]
fn volume_create_is_exclusive() {
    on_each_store("create", |bucket, root| {
        let keys = VolumeKeys::new(root, test_id("vol-c")).unwrap();
        let a = ManifestLog::in_bucket(bucket(), &keys);
        let b = ManifestLog::in_bucket(bucket(), &keys);
        a.create(&Manifest::genesis(test_id("vol-c"), "a", 10))
            .unwrap();
        assert!(matches!(
            b.create(&Manifest::genesis(test_id("vol-c"), "b", 10)),
            Err(CommitError::Fenced)
        ));
        assert_eq!(b.head(0).unwrap().unwrap().owner, "a");
    });
}
