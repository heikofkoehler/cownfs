//! Durability: the background sync cycle and COMMIT.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use churnfs_core::engine::FsError;

use super::{fs_to_nfs, Session};
use crate::nfs4::{OpResult, NFS4ERR_IO, OP_COMMIT};
use crate::slot::VolumeSlot;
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

/// One cycle of the background sync thread. Staging and writing share one
/// read guard, so readers proceed during the upload and no writer sees a
/// staged commit that was not even tried. A commit left in flight by an
/// error is written again, unchanged, by the next call.
fn background_commit(slot: &VolumeSlot) -> Result<(), FsError> {
    let poisoned = || FsError::Invalid("lock poisoned".to_string());
    let prepared = {
        let f = slot.fs.read().map_err(|_| poisoned())?;
        let Some(p) = f.prepare_sync()? else {
            return Ok(());
        };
        f.write_sync(&p)?;
        p
    };
    // A direct commit() may have finished this commit; finish_sync then does
    // nothing.
    let mut fs = slot.fs.write().map_err(|_| poisoned())?;
    fs.finish_sync(prepared)?;
    Ok(())
}

impl Session {
    /// Make everything written so far durable (FILE_SYNC WRITE, COMMIT).
    /// Client ops never stage a commit themselves: staging while the
    /// background commit is between its phases loses the staged data. Mark
    /// the txg dirty and wait for the background thread, which coalesces
    /// many callers onto one physical commit.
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
