//! Real S3-compatible object store implementing [`BlockDevice`].
//!
//! One object per 4 KiB block at `<prefix>/blocks/<n:020>`, via the
//! `object_store` crate. The engine is synchronous, so a small Tokio
//! runtime bridges the async client: every `write_block` awaits its
//! PUT before returning, which is what makes the commit protocol's
//! ordering (data PUTs complete before the slot PUT) hold. A missing
//! object reads as a zero block (sparse).
//!
//! `write_many` issues its PUTs concurrently; single-block writes are
//! sequential. Fault injection and the operation recorder mirror
//! [`FileDevice`] / [`MemObjectDevice`].

use std::io;
use std::sync::{Arc, Mutex};

use cownfs_core::block::{BlockDevice, FaultInjector, RecordedOp};
use cownfs_core::{Block, BLOCK_SIZE};
use futures::future::join_all;
use futures::TryStreamExt;
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload};
use tokio::runtime::Runtime;

use crate::block_key;

/// A [`BlockDevice`] backed by an S3-compatible bucket.
pub struct S3ObjectDevice {
    blocks: u64,
    prefix: String,
    store: Arc<dyn ObjectStore>,
    rt: Runtime,
    faults: Mutex<Option<FaultInjector>>,
    reorder_buf: Mutex<Vec<(u64, Block)>>,
    recorder: Mutex<Option<Arc<Mutex<Vec<RecordedOp>>>>>,
}

/// A write prepared by [`S3ObjectDevice::prepare`]: either a PUT to
/// execute or a reorder-buffered write (already stashed).
enum Prepared {
    Put(ObjPath, Vec<u8>),
    Buffered,
}

impl S3ObjectDevice {
    /// Connect to an S3-compatible endpoint (MinIO, GCS via its S3
    /// interop API, AWS). `endpoint` is e.g. `http://127.0.0.1:9000`
    /// for a local MinIO. HTTP is allowed (needed for local MinIO).
    /// The bucket must already exist.
    pub fn connect(
        endpoint: &str,
        bucket: &str,
        prefix: &str,
        region: &str,
        access_key: &str,
        secret_key: &str,
        blocks: u64,
    ) -> io::Result<Self> {
        let store = AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_bucket_name(bucket)
            .with_region(region)
            .with_access_key_id(access_key)
            .with_secret_access_key(secret_key)
            .with_allow_http(true)
            .build()
            .map_err(io::Error::other)?;
        Ok(Self::from_store(Arc::new(store), prefix, blocks))
    }

    /// Build over an already-constructed store (tests, custom config).
    pub fn from_store(store: Arc<dyn ObjectStore>, prefix: &str, blocks: u64) -> Self {
        Self {
            blocks,
            prefix: prefix.to_string(),
            store,
            rt: Runtime::new().expect("tokio runtime for object store"),
            faults: Mutex::new(None),
            reorder_buf: Mutex::new(Vec::new()),
            recorder: Mutex::new(None),
        }
    }

    /// A fresh device handle over the same store and prefix — models a
    /// second process opening the same bucket.
    pub fn reopen(&self) -> Self {
        Self::from_store(Arc::clone(&self.store), &self.prefix, self.blocks)
    }

    fn key(&self, n: u64) -> ObjPath {
        ObjPath::from(block_key(&self.prefix, n))
    }

    /// Bounds-check, record, and apply fault injection to one write.
    /// Returns the PUT to execute, or Buffered for reorder mode.
    fn prepare(&self, n: u64, buf: &Block) -> io::Result<Prepared> {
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
        let mut faults = self.faults.lock().unwrap();
        match faults.as_mut() {
            None => Ok(Prepared::Put(self.key(n), buf.to_vec())),
            Some(f) if f.reorder_writes => {
                self.reorder_buf.lock().unwrap().push((n, *buf));
                Ok(Prepared::Buffered)
            }
            Some(f) => {
                if let Some(torn_bytes) = f.torn_write_bytes {
                    let nb = torn_bytes.min(BLOCK_SIZE);
                    Ok(Prepared::Put(self.key(n), buf[..nb].to_vec()))
                } else if f.bit_flip_prob > 0.0 {
                    let mut data = *buf;
                    // Same deterministic PRNG as FileDevice.
                    let seed = n.wrapping_mul(0x9e3779b97f4a7c15);
                    let r = ((seed >> 33) as f64) / (u64::MAX as f64);
                    if r < f.bit_flip_prob {
                        let bit = (seed % (BLOCK_SIZE as u64 * 8)) as usize;
                        data[bit / 8] ^= 1 << (bit % 8);
                    }
                    Ok(Prepared::Put(self.key(n), data.to_vec()))
                } else {
                    Ok(Prepared::Put(self.key(n), buf.to_vec()))
                }
            }
        }
    }

    fn put_one(&self, path: ObjPath, data: Vec<u8>) -> io::Result<()> {
        self.rt
            .block_on(self.store.put(&path, PutPayload::from(data)))
            .map_err(io::Error::other)?;
        Ok(())
    }
}

impl BlockDevice for S3ObjectDevice {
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
        buf.fill(0);
        match self.rt.block_on(self.store.get(&self.key(n))) {
            Ok(res) => {
                let bytes = self.rt.block_on(res.bytes()).map_err(io::Error::other)?;
                let len = bytes.len().min(BLOCK_SIZE);
                buf[..len].copy_from_slice(&bytes[..len]);
                Ok(())
            }
            // Missing object = sparse zero block.
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(io::Error::other(e)),
        }
    }

    fn write_block(&self, n: u64, buf: &Block) -> io::Result<()> {
        match self.prepare(n, buf)? {
            Prepared::Put(path, data) => self.put_one(path, data),
            Prepared::Buffered => Ok(()),
        }
    }

    fn write_many(&self, blocks: &[(u64, Block)]) -> io::Result<()> {
        let mut puts = Vec::with_capacity(blocks.len());
        for (n, buf) in blocks {
            if let Prepared::Put(path, data) = self.prepare(*n, buf)? {
                puts.push((path, data));
            }
        }
        if !puts.is_empty() {
            let store = Arc::clone(&self.store);
            let futs = puts.into_iter().map(|(path, data)| {
                let store = Arc::clone(&store);
                async move { store.put(&path, PutPayload::from(data)).await }
            });
            let results = self.rt.block_on(join_all(futs));
            for r in results {
                r.map_err(io::Error::other)?;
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
                self.put_one(self.key(n), buf.to_vec())?;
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

/// A [`crate::Bucket`] on an S3-compatible store via `object_store`.
/// Conditional create is `If-None-Match: *` (`PutMode::Create`).
pub struct S3Bucket {
    store: Arc<dyn ObjectStore>,
    rt: Runtime,
    /// `put_create` with `If-None-Match: *`. Off for stores without
    /// conditional writes: then logs must live in etcd (plan phase 5),
    /// and the remaining write-once objects have names only one writer
    /// ever uses (segments carry their epoch), so a check-then-put is
    /// enough to make a retry idempotent.
    conditional: bool,
}

impl S3Bucket {
    /// Connect to an S3-compatible endpoint. Same parameters as
    /// [`S3ObjectDevice::connect`]; conditional writes are enabled.
    pub fn connect(
        endpoint: &str,
        bucket: &str,
        region: &str,
        access_key: &str,
        secret_key: &str,
    ) -> io::Result<Self> {
        let store = AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_bucket_name(bucket)
            .with_region(region)
            .with_access_key_id(access_key)
            .with_secret_access_key(secret_key)
            .with_allow_http(true)
            // Create => `If-None-Match: *`, Update => `If-Match: <etag>`.
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()
            .map_err(io::Error::other)?;
        Ok(Self::from_store(Arc::new(store)))
    }

    /// Wrap an already-built store. It must support `PutMode::Create`.
    pub fn from_store(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            rt: Runtime::new().expect("tokio runtime for object store"),
            conditional: true,
        }
    }

    /// For stores without conditional writes: `put_create` checks for the
    /// object, then writes it unconditionally. Only safe when no two
    /// writers ever create the same key, which holds for everything but
    /// the logs; those must then be in etcd.
    pub fn without_conditional_create(mut self) -> Self {
        self.conditional = false;
        self
    }
}

impl crate::Bucket for S3Bucket {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), crate::CreateError> {
        if !self.conditional {
            let path = ObjPath::from(key);
            return match self.rt.block_on(self.store.head(&path)) {
                Ok(_) => Err(crate::CreateError::Exists),
                Err(object_store::Error::NotFound { .. }) => self
                    .rt
                    .block_on(self.store.put(&path, PutPayload::from(data)))
                    .map(|_| ())
                    .map_err(|e| crate::CreateError::Io(io::Error::other(e))),
                Err(e) => Err(crate::CreateError::Io(io::Error::other(e))),
            };
        }
        let opts = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        match self.rt.block_on(self.store.put_opts(
            &ObjPath::from(key),
            PutPayload::from(data),
            opts,
        )) {
            Ok(_) => Ok(()),
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => Err(crate::CreateError::Exists),
            Err(e) => Err(crate::CreateError::Io(io::Error::other(e))),
        }
    }

    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let fut = async {
            let res = self.store.get(&ObjPath::from(key)).await?;
            res.bytes().await
        };
        match self.rt.block_on(fut) {
            Ok(bytes) => Ok(Some(bytes.to_vec())),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(io::Error::other(e)),
        }
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        let end = start
            .checked_add(len)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range overflows"))?;
        match self
            .rt
            .block_on(self.store.get_range(&ObjPath::from(key), start..end))
        {
            Ok(bytes) if bytes.len() as u64 == len => Ok(Some(bytes.to_vec())),
            Ok(bytes) => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("range {start}+{len} of {key}: got {} bytes", bytes.len()),
            )),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(io::Error::other(e)),
        }
    }

    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        let prefix = ObjPath::from(dir);
        let prefix = if dir.is_empty() { None } else { Some(&prefix) };
        let fut = async {
            let stream = match after {
                Some(a) => self.store.list_with_offset(prefix, &ObjPath::from(a)),
                None => self.store.list(prefix),
            };
            stream
                .map_ok(|meta| meta.location.to_string())
                .try_collect::<Vec<_>>()
                .await
        };
        let mut keys = self.rt.block_on(fut).map_err(io::Error::other)?;
        // S3 lists in key order already; sorting keeps the contract
        // independent of the store.
        keys.sort();
        Ok(keys)
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        if trace_deletes() {
            eprintln!("trace: delete {key}");
        }
        match self.rt.block_on(self.store.delete(&ObjPath::from(key))) {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(io::Error::other(e)),
        }
    }

    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.rt
            .block_on(self.store.put(&ObjPath::from(key), PutPayload::from(data)))
            .map(|_| ())
            .map_err(io::Error::other)
    }
}

/// `COWNFS_TRACE_DELETES=1` logs every object deleted (debugging GC).
fn trace_deletes() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("COWNFS_TRACE_DELETES").is_some_and(|v| v == "1"))
}
