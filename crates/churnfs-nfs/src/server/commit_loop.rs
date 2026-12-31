//! Durability: the background sync cycle and COMMIT.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use churnfs_core::engine::FsError;

use super::{fs_to_nfs, Session};
use crate::nfs4::{
    AnyFileHandle, Compound, Op, OpResult, NFS4ERR_DELAY, NFS4ERR_IO, OPEN4_CREATE, OP_COMMIT,
};
use crate::slot::VolumeSlot;
use crate::throttle::Limit;
use crate::xdr::Writer;

/// The background sync thread of `slot`. It holds a Weak, so it exits when
/// the slot is dropped. Required: FILE_SYNC4 waits on the txg condvar, which
/// never fires without this thread.
pub(super) fn start_sync_thread(slot: &Arc<VolumeSlot>) {
    let interval = Arc::clone(&slot.txg_interval_ms);
    let weak = Arc::downgrade(slot);
    std::thread::spawn(move || loop {
        std::thread::sleep(Duration::from_millis(interval.load(Ordering::Relaxed)));
        let Some(slot) = weak.upgrade() else {
            break;
        };
        // Retry up to 3 times.
        let mut last_err = None;
        for _ in 0..3 {
            match background_commit(&slot) {
                Ok(()) => {
                    last_err = None;
                    break;
                }
                Err(e) => {
                    // T9: deterministic injected faults are not retried:
                    // retrying a one-shot fault would silently succeed and
                    // defeat the test's error-mapping check. Real transient
                    // errors (EIO) still retry.
                    let injected = matches!(e, FsError::InjectedFault(_));
                    last_err = Some(format!("{e:?}"));
                    if injected {
                        break;
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        if let Some(e) = last_err {
            if let Ok(f) = slot.fs.read() {
                f.txg().set_error(e);
            }
        }
    });
}

/// One cycle of the background sync thread. Staging holds the read lock, so
/// it takes in whole operations only. The upload of an object volume holds
/// no lock: requests go on, and what they change joins the next commit. An
/// image needs its `Fs` for the write phase, so there writers wait. A commit
/// left in flight by an error is written again, unchanged, by the next call.
fn background_commit(slot: &VolumeSlot) -> Result<(), FsError> {
    let poisoned = || FsError::Invalid("lock poisoned".to_string());
    let (prepared, handle) = {
        let f = slot.fs.read().map_err(|_| poisoned())?;
        let Some(p) = f.prepare_sync()? else {
            return Ok(());
        };
        let handle = f.commit_handle(&p);
        if handle.is_none() {
            f.write_sync(&p)?;
        }
        (p, handle)
    };
    if let Some(h) = handle {
        h.write()?;
    }
    // A direct commit() may have written and finished this commit meanwhile;
    // write() and finish_sync then do nothing.
    let mut fs = slot.fs.write().map_err(|_| poisoned())?;
    fs.finish_sync(prepared)?;
    Ok(())
}

impl Session {
    /// NFS4ERR_DELAY for a compound with metadata changes, while its volume
    /// has more uncommitted changes in memory than it may: the store is slow
    /// or does not answer, and nothing else would stop the clients. Asked
    /// before the first operation, because an OPEN that is refused later
    /// still counts for its owner's sequence number. (A WRITE asks for
    /// itself.)
    pub(super) fn hold_back(&mut self, compound: &Compound) -> Option<OpResult> {
        let first = compound.ops.first()?.number();
        let changes = |op: &Op| match op {
            Op::Open { opentype, .. } => *opentype == OPEN4_CREATE,
            Op::Create { .. }
            | Op::Remove(_)
            | Op::Rename { .. }
            | Op::Link(_)
            | Op::SetAttr { .. }
            | Op::LayoutCommit { .. } => true,
            _ => false,
        };
        if !compound.ops.iter().any(changes) {
            return None;
        }
        let full = |slot: &Arc<VolumeSlot>| {
            let fs = slot.fs.read().unwrap();
            fs.dirty_bytes() > fs.dirty_backpressure_threshold()
        };
        let slots = &self.shared.slots;
        let over = |op: &Op| match op {
            Op::PutFh(AnyFileHandle::Live(h)) => slots.get(&h.fs_uuid).is_some_and(|s| full(&s)),
            // From a root filehandle it can get into any volume.
            Op::PutRootFh | Op::PutFh(AnyFileHandle::Ns(_)) => slots.all().iter().any(full),
            _ => false,
        };
        if !compound.ops.iter().any(over) {
            return None;
        }
        self.refused = true;
        self.shared.throttle.refuse(Limit::Uncommitted);
        Some(OpResult::err(first, NFS4ERR_DELAY))
    }

    /// Make everything written so far durable (FILE_SYNC WRITE, COMMIT).
    /// Client ops never stage a commit themselves. They mark the txg dirty
    /// and wait for the background thread, which coalesces many callers
    /// onto one physical commit.
    ///
    /// The ticket is taken after the caller's data is in the `Fs`. Staging
    /// closes the open txg, so a ticket is acknowledged only by a commit
    /// that was staged after it was taken. One taken during an upload waits
    /// for the next commit, even if this one holds its data.
    pub(super) fn sync_open_txg(&self) -> Result<(), u32> {
        // Ticket and coordinator from the same Fs; never wait holding the Fs
        // lock.
        let (txg, coord) = {
            let fs = self.fs();
            // A read-only server has no background thread to wait for.
            fs.check_writable().map_err(fs_to_nfs)?;
            (fs.mark_txg_dirty(), fs.txg())
        };
        if self.slot().txg_interval_ms.load(Ordering::Relaxed) == u64::MAX {
            // Background sync disabled (tests): flush and commit directly.
            return self.fs_mut().commit().map_err(fs_to_nfs);
        }
        // Fails if the background thread hit a persistent error (disk
        // failure): report it, don't hang.
        coord.wait(txg).map_err(|_| NFS4ERR_IO)
    }

    pub(super) fn op_commit(&mut self, _offset: u64, _count: u32) -> OpResult {
        // The filehandle says which volume to commit.
        if let Err(r) = self.current(OP_COMMIT) {
            return r;
        }
        if let Err(s) = self.sync_open_txg() {
            return OpResult::err(OP_COMMIT, s);
        }
        let mut w = Writer::new();
        // R2: write verifier.
        w.opaque_fixed(&self.slot().verifier());
        OpResult::ok(OP_COMMIT, w.into_bytes())
    }
}
