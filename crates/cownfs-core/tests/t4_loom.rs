//! T4: loom concurrency models for TxgCoord.
//!
//! These run the real `TxgCoord` (src/txg.rs), built on loom's primitives.
//! They cover the coordinator only, not `Fs`: its lock and I/O are outside
//! loom, so do not construct an `Fs` here.
//! Run with: `RUSTFLAGS="--cfg loom" cargo test --release -p cownfs-core --test t4_loom`

#![cfg(loom)]

use cownfs_core::txg::TxgCoord;
use loom::thread;
use std::sync::Arc;

/// T4.1: waiter wakes when sync completes.
#[test]
fn loom_txg_wait_wakes_on_sync() {
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());
        let id = txg.mark_dirty();
        let t1 = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || txg.wait(id).unwrap())
        };
        let t2 = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || {
                let t = txg.close(true);
                txg.finish(t);
            })
        };
        t1.join().unwrap();
        t2.join().unwrap();
    });
}

/// T4.2: waiter gets error if sync fails.
#[test]
fn loom_txg_wait_gets_error() {
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());
        let id = txg.mark_dirty();
        let t1 = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || {
                let r = txg.wait(id);
                assert!(r.is_err());
            })
        };
        let t2 = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || txg.set_error("io".to_string()))
        };
        t1.join().unwrap();
        t2.join().unwrap();
    });
}

/// T4.3: multiple waiters all wake. Two are enough to tell notify_all from
/// notify_one; each further thread makes the model far slower.
#[test]
fn loom_txg_multiple_waiters() {
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());
        let id = txg.mark_dirty();
        let mut handles = vec![];
        for _ in 0..2 {
            let txg = Arc::clone(&txg);
            handles.push(thread::spawn(move || txg.wait(id).unwrap()));
        }
        let txg2 = Arc::clone(&txg);
        let syncer = thread::spawn(move || {
            let t = txg2.close(true);
            txg2.finish(t);
        });
        for h in handles {
            h.join().unwrap();
        }
        syncer.join().unwrap();
    });
}

/// T4.4: E2 split. A write that joins after the flush point gets a newer
/// txg, and finishing the closed one must not acknowledge it.
#[test]
fn loom_e2_split_no_early_ack() {
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());

        let t = txg.close(true);
        // A concurrent write joins the next txg.
        let id = txg.mark_dirty();

        let txg_d = Arc::clone(&txg);
        let d = thread::spawn(move || txg_d.finish(t));
        d.join().unwrap();

        // Only the closed txg is durable, not the later write.
        assert_eq!(txg.synced(), t);
        assert!(txg.synced() < id);
    });
}

/// T4.5: E2 sequential commits: the second commit gets the next txg.
#[test]
fn loom_e2_sequential_commits() {
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());

        let t1 = txg.close(true);
        assert_eq!(txg.current(), t1 + 1);
        txg.finish(t1);
        assert_eq!(txg.synced(), t1);

        let t2 = txg.close(true);
        assert_eq!(t2, t1 + 1);
        assert_eq!(txg.current(), t2 + 1);
        txg.finish(t2);
        assert_eq!(txg.synced(), t2);
    });
}
