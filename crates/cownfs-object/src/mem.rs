//! Fake in-memory object store implementing [`BlockDevice`].
//!
//! Same object layout and durability semantics as the real S3 device:
//! PUT is atomic, reads see the last completed PUT (strong
//! read-after-write), and a missing object reads as a zero block
//! (sparse, like a freshly created image file). Fault injection and
//! the operation recorder mirror [`FileDevice`] so the same crash
//! tests run against both.
//!
//! The backing store ([`MemObjectStore`]) is shared behind an `Arc`,
//! so "reopen" in tests means a fresh device over the same store —
//! the way a second process would see the same bucket.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex, RwLock};

use cownfs_core::block::{BlockDevice, FaultInjector, RecordedOp};
use cownfs_core::{Block, BLOCK_SIZE};

use crate::block_key;

/// Shared in-memory object storage: key -> object bytes.
#[derive(Default)]
pub struct MemObjectStore {
    objects: RwLock<HashMap<String, Vec<u8>>>,
}

impl MemObjectStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn get(&self, key: &str) -> Option<Vec<u8>> {
        self.objects.read().unwrap().get(key).cloned()
    }

    fn put(&self, key: &str, data: Vec<u8>) {
        self.objects.write().unwrap().insert(key.to_string(), data);
    }

    /// Number of objects currently stored.
    pub fn object_count(&self) -> usize {
        self.objects.read().unwrap().len()
    }

    /// All stored keys, sorted.
    pub fn object_keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.objects.read().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    }
}

/// A [`BlockDevice`] backed by a [`MemObjectStore`]: one object per
/// 4 KiB block at `<prefix>/blocks/<n:020>`.
pub struct MemObjectDevice {
    blocks: u64,
    prefix: String,
    store: Arc<MemObjectStore>,
    /// Fault injection for testing. Mirrors `FileDevice` semantics.
    faults: Mutex<Option<FaultInjector>>,
    /// Buffered writes when reorder_writes is set (mirrors
    /// `FileDevice`'s private reorder buffer; flushed in reverse on
    /// sync).
    reorder_buf: Mutex<Vec<(u64, Block)>>,
    /// Operation recorder for crash-state enumeration. Mirrors
    /// `FileDevice`.
    recorder: Mutex<Option<Arc<Mutex<Vec<RecordedOp>>>>>,
}

impl MemObjectDevice {
    /// Fresh device over a fresh store.
    pub fn new(blocks: u64) -> Self {
        Self::with_store(Arc::new(MemObjectStore::new()), "", blocks)
    }

    /// Device over an existing store (e.g. a "reopen" of the same
    /// bucket). Fresh fault/recorder state.
    pub fn with_store(store: Arc<MemObjectStore>, prefix: &str, blocks: u64) -> Self {
        Self {
            blocks,
            prefix: prefix.to_string(),
            store,
            faults: Mutex::new(None),
            reorder_buf: Mutex::new(Vec::new()),
            recorder: Mutex::new(None),
        }
    }

    /// The shared backing store.
    pub fn store(&self) -> &Arc<MemObjectStore> {
        &self.store
    }

    /// A fresh device over the same store and prefix — models a second
    /// process opening the same bucket.
    pub fn reopen(&self) -> Self {
        Self::with_store(Arc::clone(&self.store), &self.prefix, self.blocks)
    }

    fn key(&self, n: u64) -> String {
        block_key(&self.prefix, n)
    }
}

impl BlockDevice for MemObjectDevice {
    fn block_count(&self) -> u64 {
        self.blocks
    }

    fn read_block(&self, n: u64, buf: &mut Block) -> io::Result<()> {
        if self
            .faults
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|f| f.fail_reads)
        {
            return Err(io::Error::other("injected EIO on read"));
        }
        if n >= self.blocks {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "block number out of range",
            ));
        }
        // Missing object = sparse zero block. A short object (torn PUT)
        // yields its bytes followed by zeros; the engine's CRC checks
        // detect the corruption, as with a torn file write.
        buf.fill(0);
        if let Some(data) = self.store.get(&self.key(n)) {
            let len = data.len().min(BLOCK_SIZE);
            buf[..len].copy_from_slice(&data[..len]);
        }
        Ok(())
    }

    fn write_block(&self, n: u64, buf: &Block) -> io::Result<()> {
        if n >= self.blocks {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "block number out of range",
            ));
        }
        if let Some(rec) = self.recorder.lock().unwrap().clone() {
            rec.lock().unwrap().push(RecordedOp::Write {
                block: n,
                data: *buf,
            });
        }
        enum FaultAction {
            Plain,
            Torn(usize),
            BitFlip(f64),
        }
        let action = {
            let mut faults = self.faults.lock().unwrap();
            match faults.as_mut() {
                None => FaultAction::Plain,
                Some(f) if f.reorder_writes => {
                    self.reorder_buf.lock().unwrap().push((n, *buf));
                    return Ok(());
                }
                Some(f) => {
                    if let Some(torn_bytes) = f.torn_write_bytes {
                        FaultAction::Torn(torn_bytes)
                    } else if f.bit_flip_prob > 0.0 {
                        FaultAction::BitFlip(f.bit_flip_prob)
                    } else {
                        FaultAction::Plain
                    }
                }
            }
        };
        match action {
            FaultAction::Plain => self.store.put(&self.key(n), buf.to_vec()),
            FaultAction::Torn(torn_bytes) => {
                let nb = torn_bytes.min(BLOCK_SIZE);
                self.store.put(&self.key(n), buf[..nb].to_vec());
            }
            FaultAction::BitFlip(prob) => {
                let mut data = *buf;
                // Same deterministic PRNG as FileDevice.
                let seed = n.wrapping_mul(0x9e3779b97f4a7c15);
                let r = ((seed >> 33) as f64) / (u64::MAX as f64);
                if r < prob {
                    let bit = (seed % (BLOCK_SIZE as u64 * 8)) as usize;
                    data[bit / 8] ^= 1 << (bit % 8);
                }
                self.store.put(&self.key(n), data.to_vec());
            }
        }
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        let (fail_sync, latency_ms, reorder) = {
            let faults = self.faults.lock().unwrap();
            match faults.as_ref() {
                Some(f) => (f.fail_sync, f.sync_latency_ms, f.reorder_writes),
                None => (false, None, false),
            }
        };
        if fail_sync {
            return Err(io::Error::other("injected EIO on sync"));
        }
        if let Some(ms) = latency_ms {
            std::thread::sleep(std::time::Duration::from_millis(ms));
        }
        if reorder {
            let buffered = std::mem::take(&mut *self.reorder_buf.lock().unwrap());
            // Reverse order: superblock (written last) lands first.
            for (n, buf) in buffered.into_iter().rev() {
                self.store.put(&self.key(n), buf.to_vec());
            }
        }
        // PUTs are durable on acknowledgment; nothing else to flush.
        if let Some(rec) = self.recorder.lock().unwrap().clone() {
            rec.lock().unwrap().push(RecordedOp::Sync);
        }
        Ok(())
    }

    fn set_faults(&self, faults: FaultInjector) {
        *self.faults.lock().unwrap() = Some(faults);
    }

    fn clear_faults(&self) {
        *self.faults.lock().unwrap() = None;
    }

    fn arm_recorder(&self) {
        *self.recorder.lock().unwrap() = Some(Arc::new(Mutex::new(Vec::new())));
    }

    fn recorder_handle(&self) -> Option<Arc<Mutex<Vec<RecordedOp>>>> {
        self.recorder.lock().unwrap().clone()
    }

    fn take_recording(&self) -> Vec<RecordedOp> {
        match self.recorder.lock().unwrap().take() {
            Some(arc) => Arc::try_unwrap(arc)
                .map(|m| m.into_inner().unwrap())
                .unwrap_or_else(|arc| arc.lock().unwrap().clone()),
            None => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_block_reads_zero() {
        let dev = MemObjectDevice::new(16);
        let mut buf = [0xFFu8; BLOCK_SIZE];
        dev.read_block(5, &mut buf).unwrap();
        assert!(buf.iter().all(|&b| b == 0));
    }

    #[test]
    fn write_read_roundtrip() {
        let dev = MemObjectDevice::new(16);
        let mut blk = [0u8; BLOCK_SIZE];
        blk[0] = 0xAA;
        blk[BLOCK_SIZE - 1] = 0xBB;
        dev.write_block(3, &blk).unwrap();
        let mut back = [0u8; BLOCK_SIZE];
        dev.read_block(3, &mut back).unwrap();
        assert_eq!(back, blk);
        assert_eq!(dev.store().object_count(), 1);
    }

    #[test]
    fn reopen_sees_same_objects() {
        let dev = MemObjectDevice::new(16);
        let mut blk = [0u8; BLOCK_SIZE];
        blk[0] = 0x42;
        dev.write_block(7, &blk).unwrap();
        let dev2 = dev.reopen();
        let mut back = [0u8; BLOCK_SIZE];
        dev2.read_block(7, &mut back).unwrap();
        assert_eq!(back[0], 0x42);
    }

    #[test]
    fn torn_write_stores_prefix() {
        let dev = MemObjectDevice::new(16);
        dev.set_faults(FaultInjector::new().with_torn_writes(100));
        let blk = [0xAAu8; BLOCK_SIZE];
        dev.write_block(2, &blk).unwrap();
        let key = block_key("", 2);
        let raw = dev.store().get(&key).unwrap();
        assert_eq!(raw.len(), 100);
        // Read back: prefix + zeros.
        let mut back = [0u8; BLOCK_SIZE];
        dev.read_block(2, &mut back).unwrap();
        assert!(back[..100].iter().all(|&b| b == 0xAA));
        assert!(back[100..].iter().all(|&b| b == 0));
    }

    #[test]
    fn out_of_range_rejected() {
        let dev = MemObjectDevice::new(16);
        let blk = [0u8; BLOCK_SIZE];
        assert!(dev.write_block(16, &blk).is_err());
        let mut buf = [0u8; BLOCK_SIZE];
        assert!(dev.read_block(16, &mut buf).is_err());
    }
}
