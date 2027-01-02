//! Read replicas that follow the manifest log (plan step 2b; design
//! "Readers and garbage collection").
//!
//! A replica serves a committed generation read-only and moves to newer
//! ones as the owner commits. It holds a pin on the generation it
//! serves, so the owner's GC keeps every segment that generation (and
//! every later one) needs. On a refresh the pin stays on the old
//! generation until the new one is swapped in, then moves.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError};
use churnfs_core::store::StoreError;

use crate::keys::{VolumeId, VolumeKeys};
use crate::manifest::ManifestLog;
use crate::pins::PinGuard;
use crate::volume::{not_a_branch, open_volume_read_only};
use crate::Bucket;

/// Default pin lifetime; the pin is renewed at a third of it.
pub const DEFAULT_PIN_TTL: Duration = Duration::from_secs(300);

fn io_err(e: std::io::Error) -> FsError {
    FsError::Store(StoreError::Io(e))
}

/// A read replica of one volume.
pub struct ReadReplica {
    bucket: Arc<dyn Bucket>,
    root: String,
    vol: VolumeId,
    log: ManifestLog,
    pin: PinGuard,
    ttl: Duration,
    generation: Mutex<u64>,
    pinned_at: Mutex<Instant>,
}

/// Open the newest generation of `vol` as replica `node`: pin it, then
/// open it.
pub fn open_replica(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol: VolumeId,
    node: &str,
) -> Result<(Fs, Arc<ReadReplica>), FsError> {
    open_replica_with_ttl(bucket, root, vol, node, DEFAULT_PIN_TTL)
}

pub fn open_replica_with_ttl(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol: VolumeId,
    node: &str,
    ttl: Duration,
) -> Result<(Fs, Arc<ReadReplica>), FsError> {
    let keys = VolumeKeys::new(root, vol).map_err(io_err)?;
    let log = ManifestLog::in_bucket(Arc::clone(&bucket), &keys);
    let pin = PinGuard::new(Arc::clone(&bucket), keys, node);
    // The head can be trimmed between listing and opening only if it is
    // no longer the head; retry from the new one.
    for _ in 0..8 {
        let head = log.head(0).map_err(io_err)?.ok_or(FsError::NotFound)?;
        not_a_branch(&head)?;
        pin.set(head.generation, ttl).map_err(io_err)?;
        match open_volume_read_only(Arc::clone(&bucket), root, vol, Some(head.generation)) {
            Ok((fs, _)) => {
                let r = Arc::new(ReadReplica {
                    bucket,
                    root: root.to_string(),
                    vol,
                    log,
                    pin,
                    ttl,
                    generation: Mutex::new(head.generation),
                    pinned_at: Mutex::new(Instant::now()),
                });
                return Ok((fs, r));
            }
            Err(FsError::NotFound) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(FsError::Invalid("volume head kept moving away".into()))
}

impl ReadReplica {
    /// The generation being served.
    pub fn generation(&self) -> u64 {
        *self.generation.lock().unwrap()
    }

    /// If the owner committed a newer generation, open it and hand it
    /// to `swap` (which replaces the served `Fs`), then move the pin.
    /// Renews the pin either way when it is due. Returns the generation
    /// swapped in, if any.
    pub fn refresh(&self, swap: impl FnOnce(Fs)) -> Result<Option<u64>, FsError> {
        let current = self.generation();
        let newer = self
            .log
            .head(current + 1)
            .map_err(io_err)?
            .filter(|m| m.generation > current);
        let Some(m) = newer else {
            self.renew_if_due(current)?;
            return Ok(None);
        };
        // The pin on `current` protects `m.generation` too.
        let (fs, _) = open_volume_read_only(
            Arc::clone(&self.bucket),
            &self.root,
            self.vol,
            Some(m.generation),
        )?;
        swap(fs);
        *self.generation.lock().unwrap() = m.generation;
        self.pin.set(m.generation, self.ttl).map_err(io_err)?;
        *self.pinned_at.lock().unwrap() = Instant::now();
        Ok(Some(m.generation))
    }

    fn renew_if_due(&self, generation: u64) -> Result<(), FsError> {
        let mut at = self.pinned_at.lock().unwrap();
        if at.elapsed() >= self.ttl / 3 {
            self.pin.set(generation, self.ttl).map_err(io_err)?;
            *at = Instant::now();
        }
        Ok(())
    }
}
