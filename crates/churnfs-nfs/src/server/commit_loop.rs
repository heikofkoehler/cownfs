//! Durability: the background sync cycle and COMMIT.

use std::sync::RwLock;

use churnfs_core::engine::{Fs, FsError};

use super::{fs_to_nfs, Session};
use crate::nfs4::{OpResult, NFS4ERR_IO, OP_COMMIT};
use crate::xdr::Writer;

/// One cycle of the background sync thread. Staging and writing share one
/// read guard, so readers proceed during the upload and no writer sees a
/// staged commit that was not even tried. A commit left in flight by an
/// error is written again, unchanged, by the next call.
pub(super) fn background_commit(fs: &RwLock<Fs>) -> Result<(), FsError> {
    let poisoned = || FsError::Invalid("lock poisoned".to_string());
    let prepared = {
        let f = fs.read().map_err(|_| poisoned())?;
        let Some(p) = f.prepare_sync()? else {
            return Ok(());
        };
        f.write_sync(&p)?;
        p
    };
    // Cluster mode may have swapped the Fs, or a direct commit() may have
    // finished this commit; finish_sync then does nothing.
    fs.write().map_err(|_| poisoned())?.finish_sync(prepared)?;
    Ok(())
}

impl Session {
    /// Make everything written so far durable (FILE_SYNC WRITE, COMMIT).
    /// Client ops never stage a commit themselves: staging while the
    /// background commit is between its phases loses the staged data. Mark
    /// the txg dirty and wait for the background thread, which coalesces
    /// many callers onto one physical commit.
    pub(super) fn sync_open_txg(&self) -> Result<(), u32> {
        // Ticket and coordinator from the same Fs (cluster mode swaps it);
        // never wait holding the Fs lock.
        let (txg, coord) = {
            let fs = self.fs();
            // A read-only server has no background thread to wait for.
            fs.check_writable().map_err(fs_to_nfs)?;
            (fs.mark_txg_dirty(), fs.txg())
        };
        let interval = self
            .shared
            .txg_interval_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        if interval == u64::MAX {
            // Background sync disabled (tests): flush and commit directly.
            return self.fs_mut().commit().map_err(fs_to_nfs);
        }
        // Fails if the background thread hit a persistent error (disk
        // failure): report it, don't hang.
        coord.wait(txg).map_err(|_| NFS4ERR_IO)
    }

    pub(super) fn op_commit(&mut self, _offset: u64, _count: u32) -> OpResult {
        if let Err(s) = self.sync_open_txg() {
            return OpResult::err(OP_COMMIT, s);
        }
        let mut w = Writer::new();
        // R2: boot verifier.
        w.opaque_fixed(&self.shared.boot_verifier);
        OpResult::ok(OP_COMMIT, w.into_bytes())
    }
}
