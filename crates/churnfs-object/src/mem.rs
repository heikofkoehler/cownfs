//! Fake in-memory object store implementing [`BlockDevice`].
//!
//! Same object layout (that of the prototype, see the crate docs) and
//! durability semantics as [`S3ObjectDevice`](crate::S3ObjectDevice):
//! PUT is atomic, reads see the last completed PUT (strong
//! read-after-write), and a missing object reads as a zero block
//! (sparse, like a freshly created image file). Fault injection and
//! the operation recorder mirror [`FileDevice`] so the same crash
//! tests run against both.
//!
//! The backing store ([`MemObjectStore`]) is shared behind an `Arc`,
//! so "reopen" in tests means a fresh device over the same store —
//! the way a second process would see the same bucket.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, RwLock};

use churnfs_core::block::{BlockDevice, FaultInjector, RecordedOp};
use churnfs_core::{Block, BLOCK_SIZE};

use crate::block_key;
use crate::bucket::{under_dir, Bucket, CreateError, ETag, Fetched, ObjectMeta, ReplaceError};

/// The ETag of an object: from its content, so that equal bytes have
/// equal ETags, as on S3.
pub(crate) fn etag_of(data: &[u8]) -> ETag {
    use std::hash::Hasher;
    let mut h = std::collections::hash_map::DefaultHasher::new();
    h.write(data);
    ETag::new(format!("\"{:x}-{:016x}\"", data.len(), h.finish()))
}

fn meta_of(data: &[u8]) -> ObjectMeta {
    ObjectMeta {
        etag: etag_of(data),
        size: data.len() as u64,
    }
}

/// Shared in-memory object storage: key -> object bytes.
///
/// Also a [`Bucket`]: conditional create is atomic under the map's
/// write lock, and listing is ordered and sees every completed create.
#[derive(Default)]
pub struct MemObjectStore {
    objects: RwLock<BTreeMap<String, Vec<u8>>>,
    /// Fault injection: this many upcoming `put_create` calls (or
    /// `put_create_etag`, here and below) store their object and then report an I/O error, as when the store
    /// applied a request but the reply was lost.
    lose_create_replies: Mutex<usize>,
    /// Fault injection: when `Some(n)`, `n` more creates succeed and
    /// every later one fails with an I/O error without storing
    /// anything (a node cut off from the store mid-upload).
    fail_creates_after: Mutex<Option<usize>>,
    /// Bucket reads served (`get`, `get_range`, `get_if_changed`), for
    /// cache tests.
    reads: std::sync::atomic::AtomicU64,
}

impl MemObjectStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn raw_get(&self, key: &str) -> Option<Vec<u8>> {
        self.objects.read().unwrap().get(key).cloned()
    }

    fn raw_put(&self, key: &str, data: Vec<u8>) {
        self.objects.write().unwrap().insert(key.to_string(), data);
    }

    /// `f` of every object under `dir` after `after`, in key order.
    fn list_with<T>(
        &self,
        dir: &str,
        after: Option<&str>,
        f: impl Fn(&String, &[u8]) -> T,
    ) -> Vec<T> {
        use std::ops::Bound;
        let objects = self.objects.read().unwrap();
        let lower = match after {
            Some(a) => Bound::Excluded(a.to_string()),
            None => Bound::Unbounded,
        };
        objects
            .range((lower, Bound::Unbounded))
            .filter(|(k, _)| under_dir(k, dir))
            .map(|(k, data)| f(k, data))
            .collect()
    }

    /// Number of objects currently stored.
    pub fn object_count(&self) -> usize {
        self.objects.read().unwrap().len()
    }

    /// All stored keys, sorted.
    pub fn object_keys(&self) -> Vec<String> {
        self.objects.read().unwrap().keys().cloned().collect()
    }

    /// Make the next `n` successful `put_create` calls report an I/O
    /// error after storing the object (lost reply).
    pub fn lose_create_replies(&self, n: usize) {
        *self.lose_create_replies.lock().unwrap() = n;
    }

    /// Let `n` more creates succeed, then fail every create with an
    /// I/O error until [`MemObjectStore::heal_creates`].
    pub fn fail_creates_after(&self, n: usize) {
        *self.fail_creates_after.lock().unwrap() = Some(n);
    }

    /// Undo [`MemObjectStore::fail_creates_after`].
    pub fn heal_creates(&self) {
        *self.fail_creates_after.lock().unwrap() = None;
    }

    /// Number of bucket reads (`get`, `get_range`, `get_if_changed`)
    /// served so far.
    pub fn read_count(&self) -> u64 {
        self.reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Replace an object unconditionally. Test hook for corruption and
    /// collision scenarios; the design itself never overwrites.
    pub fn overwrite_for_test(&self, key: &str, data: Vec<u8>) {
        self.raw_put(key, data);
    }
}

impl Bucket for MemObjectStore {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        {
            let mut budget = self.fail_creates_after.lock().unwrap();
            if let Some(n) = budget.as_mut() {
                if *n == 0 {
                    return Err(CreateError::Io(io::Error::other("injected create failure")));
                }
                *n -= 1;
            }
        }
        {
            let mut objects = self.objects.write().unwrap();
            if objects.contains_key(key) {
                return Err(CreateError::Exists);
            }
            objects.insert(key.to_string(), data);
        }
        let lost = {
            let mut n = self.lose_create_replies.lock().unwrap();
            let lost = *n > 0;
            *n = n.saturating_sub(1);
            lost
        };
        if lost {
            return Err(CreateError::Io(io::Error::other("injected lost reply")));
        }
        Ok(())
    }

    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(self.raw_get(key))
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let objects = self.objects.read().unwrap();
        let Some(data) = objects.get(key) else {
            return Ok(None);
        };
        let end = start.checked_add(len).filter(|&e| e <= data.len() as u64);
        match end {
            Some(end) => Ok(Some(data[start as usize..end as usize].to_vec())),
            None => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "range {start}+{len} past end of {key} ({} bytes)",
                    data.len()
                ),
            )),
        }
    }

    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        Ok(self.list_with(dir, after, |k, _| k.clone()))
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        self.objects.write().unwrap().remove(key);
        Ok(())
    }

    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.objects.write().unwrap().insert(key.to_string(), data);
        Ok(())
    }

    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        let objects = self.objects.read().unwrap();
        Ok(objects.get(key).map(|data| meta_of(data)))
    }

    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        Ok(self.list_with(dir, after, |k, data| (k.clone(), meta_of(data))))
    }

    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        let Some(data) = self.get(key)? else {
            return Ok(Fetched::Missing);
        };
        let etag = etag_of(&data);
        Ok(if known == Some(&etag) {
            Fetched::Unchanged
        } else {
            Fetched::Object { data, etag }
        })
    }

    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        let etag = etag_of(&data);
        self.put_create(key, data)?;
        Ok(etag)
    }

    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        let etag = etag_of(&data);
        self.put(key, data)?;
        Ok(etag)
    }

    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        let etag = etag_of(&data);
        // Compare and replace under one lock.
        let mut objects = self.objects.write().unwrap();
        match objects.get_mut(key) {
            Some(current) if etag_of(current) == *expected => *current = data,
            _ => return Err(ReplaceError::Stale),
        }
        Ok(etag)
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
        if let Some(data) = self.store.raw_get(&self.key(n)) {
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
            FaultAction::Plain => self.store.raw_put(&self.key(n), buf.to_vec()),
            FaultAction::Torn(torn_bytes) => {
                let nb = torn_bytes.min(BLOCK_SIZE);
                self.store.raw_put(&self.key(n), buf[..nb].to_vec());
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
                self.store.raw_put(&self.key(n), data.to_vec());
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
                self.store.raw_put(&self.key(n), buf.to_vec());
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
    fn create_faults_apply_to_put_create_etag() {
        let store = MemObjectStore::new();
        store.lose_create_replies(1);
        assert!(matches!(
            store.put_create_etag("a", vec![1]),
            Err(CreateError::Io(_))
        ));
        assert_eq!(store.object_keys(), ["a"]);
        store.fail_creates_after(0);
        assert!(matches!(
            store.put_create_etag("b", vec![1]),
            Err(CreateError::Io(_))
        ));
        assert_eq!(store.object_keys(), ["a"]);
        store.heal_creates();
        store.put_create_etag("b", vec![1]).unwrap();
    }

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
        let raw = dev.store().raw_get(&key).unwrap();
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
