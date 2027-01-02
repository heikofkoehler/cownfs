//! T4: loom concurrency models for TxgCoord.
//!
//! These run the real `TxgCoord` (src/txg.rs), built on loom's primitives.
//! They cover the coordinator only, not `Fs`: its lock and I/O are outside
//! loom, so do not construct an `Fs` here.
//! Run with: `RUSTFLAGS="--cfg loom" cargo test --release -p churnfs-core --test t4_loom`

#![cfg(loom)]

use churnfs_core::txg::{Synced, TxgCoord};
use loom::sync::atomic::{AtomicBool, Ordering::SeqCst};
use loom::sync::{Condvar, Mutex, RwLock};
use loom::thread;
use std::sync::Arc;
use std::time::Duration;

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
                let t = txg.close();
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
            // Without its time-out (see `TxgCoord::sleep`), so this also shows
            // that no wake-up is missed.
            handles.push(thread::spawn(move || {
                assert_eq!(txg.wait_for(id, Duration::from_secs(1)), Synced::Yes)
            }));
        }
        let txg2 = Arc::clone(&txg);
        let syncer = thread::spawn(move || {
            let t = txg2.close();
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

        let t = txg.close();
        // A concurrent write joins the next txg.
        let id = txg.mark_dirty();

        let txg_d = Arc::clone(&txg);
        let d = thread::spawn(move || txg_d.finish(t));
        d.join().unwrap();

        // Only the closed txg is durable, not the later write.
        assert_eq!(txg.synced(), t);
        assert!(txg.synced() < id);
        // The later ticket still asks for a commit.
        assert!(txg.is_dirty());
        assert!(!txg.close_empty());
        assert!(txg.synced() < id);
    });
}

/// T4.5: E2 sequential commits: the second commit gets the next txg.
#[test]
fn loom_e2_sequential_commits() {
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());

        let t1 = txg.close();
        assert_eq!(txg.current(), t1 + 1);
        txg.finish(t1);
        assert_eq!(txg.synced(), t1);

        let t2 = txg.close();
        assert_eq!(t2, t1 + 1);
        assert_eq!(txg.current(), t2 + 1);
        txg.finish(t2);
        assert_eq!(txg.synced(), t2);
    });
}

/// T4.6's stand-in for `Fs`: one bit of data that a writer sets and a
/// committer makes durable.
struct World {
    txg: TxgCoord,
    /// The in-memory trees, under the "Fs lock".
    mem: RwLock<bool>,
    /// What a crash would leave.
    durable: AtomicBool,
}

impl World {
    /// The commit phases of `Fs`. `flushed` is what the trees have written
    /// out so far. With `fail`, the stage fails right after its flush.
    fn cycle(&self, flushed: &mut bool, fail: bool) {
        let (staged, id) = {
            let mem = self.mem.read().unwrap();
            let changed = *mem != *flushed;
            *flushed = *mem;
            if fail {
                self.txg.stage_failed();
                return;
            }
            if !changed && !self.txg.is_dirty() && self.txg.close_empty() {
                return;
            }
            (*mem, self.txg.close())
        };
        if staged {
            self.durable.store(true, SeqCst);
        }
        self.txg.finish(id);
    }
}

/// T4.6: a write that takes a ticket races two commit cycles, the first of
/// which may fail. The ticket is acknowledged only once the data is
/// durable, and one more cycle is enough to acknowledge it.
fn ticket_means_durable(fail_first: bool) {
    loom::model(move || {
        let w = Arc::new(World {
            txg: TxgCoord::new(),
            mem: RwLock::new(false),
            durable: AtomicBool::new(false),
        });
        let writer = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                *w.mem.write().unwrap() = true;
                let ticket = {
                    let _fs = w.mem.read().unwrap();
                    w.txg.mark_dirty()
                };
                if w.txg.synced() >= ticket {
                    assert!(w.durable.load(SeqCst), "acknowledged but not durable");
                }
                ticket
            })
        };
        let committer = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                let mut flushed = false;
                w.cycle(&mut flushed, fail_first);
                w.cycle(&mut flushed, false);
                flushed
            })
        };
        let ticket = writer.join().unwrap();
        let mut flushed = committer.join().unwrap();
        if w.txg.synced() >= ticket {
            assert!(w.durable.load(SeqCst), "acknowledged but not durable");
        }
        w.cycle(&mut flushed, false);
        w.txg.wait(ticket).unwrap();
        assert!(w.durable.load(SeqCst), "acknowledged but not durable");
    });
}

#[test]
fn loom_ticket_means_durable() {
    ticket_means_durable(false);
}

#[test]
fn loom_ticket_means_durable_after_failed_stage() {
    ticket_means_durable(true);
}

/// T4.7: a failed stage without any ticket: the next cycle flushes nothing,
/// and must commit instead of acknowledging an empty txg.
#[test]
fn loom_failed_stage_is_not_empty() {
    loom::model(|| {
        let w = World {
            txg: TxgCoord::new(),
            mem: RwLock::new(true),
            durable: AtomicBool::new(false),
        };
        let mut flushed = false;
        w.cycle(&mut flushed, true);
        let open = w.txg.current();
        w.cycle(&mut flushed, false);
        w.txg.wait(open).unwrap();
        assert!(w.durable.load(SeqCst), "acknowledged but not durable");
    });
}

/// T4.8: a change fails halfway while a written commit is being finished.
/// The waiter of the finished txg may get the error or the success, the one
/// of the open txg always gets the error, and neither sleeps forever. A
/// ticket taken in between must not clear the error.
#[test]
fn loom_fail_is_final() {
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());
        let written = txg.close();
        let open = txg.mark_dirty();
        let waiter = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || {
                let _ = txg.wait(written);
                txg.wait(open)
            })
        };
        let failing = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || {
                txg.fail("half applied".to_string());
                txg.finish(written);
            })
        };
        let late = txg.mark_dirty();
        assert!(waiter.join().unwrap().is_err());
        failing.join().unwrap();
        txg.wait(written).unwrap();
        assert!(txg.wait(late).is_err());
    });
}

/// T4.9: a ticket wakes the committer, whenever it comes. Without the
/// time-out (see `TxgCoord::sleep`), so a missed wake-up would hang here.
#[test]
fn loom_a_ticket_wakes_the_committer() {
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());
        let committer = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || {
                assert!(txg.wait_wanted(Duration::from_secs(1)));
                let t = txg.close();
                txg.finish(t);
            })
        };
        let id = txg.mark_dirty();
        txg.wait(id).unwrap();
        committer.join().unwrap();
    });
}

/// T4.10: T4.6 with a committer that begins a cycle only when somebody waits
/// for one. Two writers, and the first stage may fail: every ticket is
/// acknowledged, and durable then.
fn a_wanted_commit_is_enough(fail_first: bool) {
    loom::model(move || {
        let w = Arc::new(World {
            txg: TxgCoord::new(),
            mem: RwLock::new(false),
            durable: AtomicBool::new(false),
        });
        let committer = {
            let w = Arc::clone(&w);
            thread::spawn(move || {
                let (mut flushed, mut fail) = (false, fail_first);
                while w.txg.synced() < 3 {
                    assert!(w.txg.wait_wanted(Duration::from_secs(1)));
                    w.cycle(&mut flushed, std::mem::take(&mut fail));
                }
            })
        };
        let write = |w: &World| {
            *w.mem.write().unwrap() = true;
            let ticket = {
                let _fs = w.mem.read().unwrap();
                w.txg.mark_dirty()
            };
            w.txg.wait(ticket).unwrap();
            assert!(w.durable.load(SeqCst), "acknowledged but not durable");
        };
        write(&w);
        write(&w);
        committer.join().unwrap();
    });
}

#[test]
fn loom_a_wanted_commit_is_enough() {
    a_wanted_commit_is_enough(false);
}

#[test]
fn loom_a_wanted_commit_is_enough_after_failed_stage() {
    a_wanted_commit_is_enough(true);
}

/// T4.11: an error is reported while another ticket is taken. Who waited
/// before gets the error, or the commit that the new ticket asks for.
#[test]
fn loom_an_error_and_a_new_ticket() {
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());
        let first = txg.mark_dirty();
        let committer = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || {
                txg.set_error("io".to_string());
                assert!(txg.wait_wanted(Duration::from_secs(1)));
                let t = txg.close();
                txg.finish(t);
            })
        };
        let other = {
            let txg = Arc::clone(&txg);
            // As a client that sends its request again after an error.
            thread::spawn(move || while txg.wait(txg.mark_dirty()).is_err() {})
        };
        let _ = txg.wait(first);
        other.join().unwrap();
        committer.join().unwrap();
    });
}

/// T4.12: a ticket that is taken while a commit is written asks for the next
/// one; one that the commit covers does not.
#[test]
fn loom_a_ticket_during_a_commit_asks_for_another() {
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());
        txg.mark_dirty();
        let t = txg.close();
        assert!(!txg.wait_wanted(Duration::ZERO));
        let late = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || txg.mark_dirty())
        };
        txg.finish(t);
        let id = late.join().unwrap();
        assert!(txg.synced() < id);
        assert!(txg.wait_wanted(Duration::ZERO));
    });
}

/// T4.13: who does not wait for a ticket but looks at it again each time the
/// hook is called learns its fate, whatever decides it and whenever the hook
/// is set.
fn the_hook_misses_nothing(decide: fn(&TxgCoord)) {
    loom::model(move || {
        let txg = Arc::new(TxgCoord::new());
        let id = txg.mark_dirty();
        let committer = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || decide(&txg))
        };
        let called = Arc::new((Mutex::new(false), Condvar::new()));
        let c = Arc::clone(&called);
        txg.on_settle(move || {
            *c.0.lock().unwrap() = true;
            c.1.notify_all();
        });
        while txg.wait_for(id, Duration::ZERO) == Synced::NotYet {
            // Without a time-out: a missed call would hang here.
            let mut woken = called.0.lock().unwrap();
            while !std::mem::take(&mut *woken) {
                woken = called.1.wait(woken).unwrap();
            }
        }
        committer.join().unwrap();
    });
}

#[test]
fn loom_the_hook_misses_nothing() {
    the_hook_misses_nothing(|txg| {
        let t = txg.close();
        txg.finish(t);
    });
    the_hook_misses_nothing(|txg| txg.set_error("io".into()));
    the_hook_misses_nothing(|txg| txg.fail("gone".into()));
}

/// T4.14: an error that a new ticket clears at once leaves the old ticket
/// open. The commit that the new one asks for decides both.
#[test]
fn loom_the_hook_after_a_cleared_error() {
    the_hook_misses_nothing(|txg| {
        txg.set_error("io".into());
        txg.mark_dirty();
        let t = txg.close();
        txg.finish(t);
    });
}

/// T4.15: who waits for the log or a commit, whichever is first, is woken by
/// each of them, without a time-out.
#[test]
fn loom_either_the_log_or_a_commit_wakes() {
    let decide: [fn(&TxgCoord); 4] = [
        |txg| txg.logged(7),
        |txg| {
            let t = txg.close();
            txg.finish(t);
        },
        |txg| txg.set_error("io".into()),
        |txg| txg.fail("gone".into()),
    ];
    for decide in decide {
        loom::model(move || {
            let txg = Arc::new(TxgCoord::new());
            let id = txg.mark_quiet();
            let other = {
                let txg = Arc::clone(&txg);
                thread::spawn(move || decide(&txg))
            };
            txg.wait_for_either(id, 7, Duration::from_secs(1));
            other.join().unwrap();
            let synced = txg.wait_for(id, Duration::ZERO);
            assert!(txg.logged_to() == 7 || synced != Synced::NotYet);
        });
    }
    // And by the hook, for who only looks.
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());
        txg.mark_quiet();
        let called = Arc::new((Mutex::new(false), Condvar::new()));
        let log = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || txg.logged(7))
        };
        let c = Arc::clone(&called);
        txg.on_settle(move || {
            *c.0.lock().unwrap() = true;
            c.1.notify_all();
        });
        while txg.logged_to() < 7 {
            let mut woken = called.0.lock().unwrap();
            while !std::mem::take(&mut *woken) {
                woken = called.1.wait(woken).unwrap();
            }
        }
        log.join().unwrap();
    });
}

/// T4.16: a quiet ticket asks for a commit later, while one by the clock is
/// staged and written, or fails. Then it is stored, or its owner is told of
/// the error, or the committer knows that it must go on.
#[test]
fn loom_a_quiet_ticket_that_asks_is_not_forgotten() {
    for fail in [false, true] {
        loom::model(move || {
            let txg = Arc::new(TxgCoord::new());
            let first = txg.mark_dirty();
            let waiter = {
                let txg = Arc::clone(&txg);
                thread::spawn(move || {
                    let id = txg.mark_quiet();
                    txg.ask(id);
                    id
                })
            };
            let t = txg.close();
            match fail {
                true => txg.set_error("io".into()),
                false => txg.finish(t),
            }
            let id = waiter.join().unwrap();
            for id in [first, id] {
                let fate = txg.wait_for(id, Duration::ZERO);
                let wanted = txg.wait_wanted(Duration::ZERO);
                assert!(fate != Synced::NotYet || wanted && txg.is_dirty());
            }
        });
    }
}

/// T4.17: asking twice, or for a commit that is being written, asks for no
/// commit more.
#[test]
fn loom_asking_again_is_free() {
    loom::model(|| {
        let txg = Arc::new(TxgCoord::new());
        let id = txg.mark_quiet();
        let t = txg.close();
        let asks = {
            let txg = Arc::clone(&txg);
            thread::spawn(move || txg.ask(id))
        };
        txg.finish(t);
        txg.ask(id);
        asks.join().unwrap();
        assert!(!txg.wait_wanted(Duration::ZERO) && !txg.is_dirty());
    });
}
