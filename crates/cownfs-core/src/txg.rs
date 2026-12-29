//! Transaction group state shared by the engine and the threads that wait
//! for durability. It has its own module so that the loom models
//! (tests/t4_loom.rs) run this type and not a copy of it.

#[cfg(loom)]
use loom::sync::{Condvar, Mutex};
#[cfg(not(loom))]
use std::sync::{Condvar, Mutex};

/// Transaction group coordination (ZFS-style txg).
///
/// Writes are staged into the open txg via [`Fs::commit_async`]; a
/// background sync thread makes them durable with [`Fs::sync_txg`]
/// (single fsync per group). [`TxgCoord::wait`] blocks until a txg is
/// durable, coalescing many concurrent FILE_SYNC4 writes onto one fsync.
///
/// Crash semantics: a crash before `sync_txg` loses the open txg but the
/// previous superblock generation is intact (the slot flip only happens
/// inside `sync_txg`, after the fsync).
///
/// The lock is a leaf: no method calls out while holding it. The hidden
/// public methods are for `Fs` and the loom models only.
///
/// [`Fs::commit_async`]: crate::engine::Fs::commit_async
/// [`Fs::sync_txg`]: crate::engine::Fs::sync_txg
#[derive(Debug)]
pub struct TxgCoord {
    state: Mutex<TxgInner>,
    cv: Condvar,
}

#[derive(Debug)]
struct TxgInner {
    /// The txg currently accepting writes.
    current: u64,
    /// The highest txg made durable.
    synced: u64,
    /// The open txg has staged changes not yet synced.
    dirty: bool,
    /// If sync failed, the error. Waiters wake with this error.
    /// Cleared on the next successful sync.
    error: Option<String>,
    /// E2: the txg currently being synced (closed at flush point).
    /// None if no sync in progress.
    syncing: Option<u64>,
}

impl TxgCoord {
    #[doc(hidden)]
    pub fn new() -> Self {
        TxgCoord {
            state: Mutex::new(TxgInner {
                current: 1,
                synced: 0,
                dirty: false,
                error: None,
                syncing: None,
            }),
            cv: Condvar::new(),
        }
    }

    /// Block until txg `id` is durable. Returns Err if sync failed.
    pub fn wait(&self, id: u64) -> Result<(), String> {
        let mut s = self.state.lock().unwrap();
        while s.synced < id {
            if let Some(e) = s.error.clone() {
                return Err(e);
            }
            s = self.cv.wait(s).unwrap();
        }
        Ok(())
    }

    /// The open txg's id. It rises whenever a commit is staged or a waiter
    /// takes a ticket (see [`Fs::mark_txg_dirty`]).
    ///
    /// [`Fs::mark_txg_dirty`]: crate::engine::Fs::mark_txg_dirty
    pub fn current(&self) -> u64 {
        self.state.lock().unwrap().current
    }

    /// Record a sync error and wake all waiters.
    pub fn set_error(&self, e: String) {
        let mut s = self.state.lock().unwrap();
        s.error = Some(e);
        self.cv.notify_all();
    }

    /// Clear a previous error (on successful sync).
    pub(crate) fn clear_error(&self) {
        let mut s = self.state.lock().unwrap();
        s.error = None;
    }

    /// Mark the open txg dirty and return a fresh id to wait for.
    #[doc(hidden)]
    pub fn mark_dirty(&self) -> u64 {
        let mut t = self.state.lock().unwrap();
        t.dirty = true;
        // T9: new transaction, old errors are stale. A persistent failure
        // will set the error again on the next background attempt.
        t.error = None;
        // Allocate a fresh txg id for this dirty mark. The id must not have
        // been acknowledged as synced by an earlier empty cycle: otherwise
        // wait() would return immediately and the new data would never reach
        // disk (FILE_SYNC returning OK for non-durable data).
        t.current += 1;
        t.current
    }

    pub(crate) fn is_dirty(&self) -> bool {
        self.state.lock().unwrap().dirty
    }

    /// Close the open txg at the flush point and return its id.
    #[doc(hidden)]
    pub fn close(&self, flushed: bool) -> u64 {
        let mut t = self.state.lock().unwrap();
        // Only mark dirty if we actually wrote something. The old
        // unconditional dirty=true caused spurious generation advances
        // on empty commits, which could leave the two superblock slots
        // with divergent generations.
        // E2: close the txg at the flush point (ZFS-style). Increment
        // `current` so new writes join the next txg; the syncing txg is
        // the old `current` value. This prevents a WRITE in the gap
        // between phases from being acknowledged as durable when it isn't.
        let syncing = t.current;
        t.current += 1;
        t.syncing = Some(syncing);
        if flushed {
            t.dirty = true;
        }
        syncing
    }

    /// Acknowledge a closed txg that has nothing to sync.
    pub(crate) fn ack_empty(&self) {
        let mut t = self.state.lock().unwrap();
        // The closed txg is empty, so it is vacuously durable. Advance
        // synced only to the closed txg (t.syncing), NOT to t.current:
        // a dirty mark arriving after this point allocates a fresh id
        // (see mark_dirty) and must wait for a real sync.
        if let Some(syncing) = t.syncing {
            t.synced = t.synced.max(syncing);
        }
        drop(t);
        self.cv.notify_all();
    }

    /// E2: the txg being synced. Normally set by commit_async at the flush
    /// point; if sync_txg is called directly (background sync disabled),
    /// fall back to `current`, which mark_dirty allocated for this dirty
    /// mark.
    pub(crate) fn syncing_txg(&self) -> u64 {
        let t = self.state.lock().unwrap();
        t.syncing.unwrap_or(t.current)
    }

    /// Publish `txg` as durable and wake all waiters.
    #[doc(hidden)]
    pub fn finish(&self, txg: u64) {
        let mut t = self.state.lock().unwrap();
        // E2: mark the specific txg as synced (not t.current, which has
        // already advanced). Clear the syncing flag. Use max: a newer empty
        // cycle may have already advanced synced past this txg.
        t.synced = t.synced.max(txg);
        t.syncing = None;
        t.dirty = false;
        t.error = None;
        drop(t);
        self.cv.notify_all();
    }

    /// The highest durable txg. Only the loom models need it.
    #[doc(hidden)]
    pub fn synced(&self) -> u64 {
        self.state.lock().unwrap().synced
    }
}
