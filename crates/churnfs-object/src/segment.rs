//! Segment device: 4 KiB blocks packed into write-once segment objects
//! (`docs/shared-object-design.md`, "Segments and block addresses";
//! plan step 1b in `docs/shared-object-plan.md`).
//!
//! Block `n` lives in segment `n / segment_blocks` at offset
//! `n % segment_blocks`. A segment written under ownership epoch `e`
//! is the object `seg/<e:08x>/<segno:016x>`, or the key in the
//! manifest's override table once it has been compacted.
//!
//! # Write path
//!
//! Writes are buffered in memory per segment. The engine **seals**
//! everything below a segment boundary ([`SegmentDevice::seal_below`])
//! at the point where a transaction group closes, and
//! [`BlockDevice::sync`] uploads the sealed segments with
//! create-if-absent. Writes to unsealed segments stay buffered, so the
//! next transaction group can keep rewriting its own blocks while the
//! previous one uploads. A write to a sealed segment is refused: that
//! object is (or is about to be) immutable.
//!
//! A sealed segment holds only the blocks up to its highest written
//! offset, so segment objects vary in length. Blocks that were never
//! written read as zeros.
//!
//! An upload that is refused because the key exists, or whose outcome
//! is unknown, reads the object back: identical bytes are this
//! device's own earlier upload (a lost reply or a retried `sync`) and
//! count as success; anything else is an error.
//!
//! # Object format
//!
//! ```text
//! block 0 | block 1 | ... | block k-1 | trailer (32 bytes)
//! trailer = magic "cowseg01" | segno u64 | epoch u64 | crc32c(blocks) u32 | k u32
//! ```
//!
//! Block `i` is at byte offset `i * 4096`. The trailer lets a reader
//! verify it fetched the segment it asked for, intact.
//!
//! A **compacted** segment (plan step 2c) keeps only the blocks still
//! reachable, and says which offsets they are:
//!
//! ```text
//! present blocks | presence bitmap | trailer (40 bytes)
//! trailer = magic "cowsps01" | segno u64 | epoch u64 | crc32c(blocks+bitmap) u32
//!           | present blocks u32 | bitmap bytes u32 | high u32
//! ```
//!
//! It is stored under a new key named in the manifest's override
//! table; block numbers do not change. Offsets not present read as
//! zeros, like never-written blocks: nothing reachable is ever absent.
//!
//! # Read path
//!
//! A read first checks the write buffer, then an LRU cache of whole
//! segments; a miss fetches and verifies the whole segment (at most
//! 2 MiB with the default size). Uploaded segments go into the cache.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock};

use churnfs_core::block::{BlockDevice, FaultInjector, RecordedOp};
use churnfs_core::checksum::checksum32;
use churnfs_core::{Block, BLOCK_SIZE};

use crate::bucket::{Bucket, CreateError};
use crate::keys::VolumeKeys;
use crate::manifest::{EpochRange, Manifest, SegOverride};

pub const SEGMENT_MAGIC: u64 = u64::from_le_bytes(*b"cowseg01");
pub const TRAILER_LEN: usize = 32;
pub const SPARSE_MAGIC: u64 = u64::from_le_bytes(*b"cowsps01");
pub const SPARSE_TRAILER_LEN: usize = 40;

/// Uploads in flight at once during a `sync`.
pub const UPLOAD_CONCURRENCY: usize = 16;

/// Default capacity of the segment cache, in segments (256 × 2 MiB).
pub const DEFAULT_CACHE_SEGMENTS: usize = 256;

/// Where each segment's object lives: the manifest's epoch range table
/// and override table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentMap {
    pub epoch_ranges: Vec<EpochRange>,
    pub overrides: Vec<SegOverride>,
}

impl SegmentMap {
    pub fn from_manifest(m: &Manifest) -> Self {
        Self {
            epoch_ranges: m.epoch_ranges.clone(),
            overrides: m.overrides.clone(),
        }
    }

    fn epoch_of(&self, segno: u64) -> Option<u64> {
        let i = self
            .epoch_ranges
            .partition_point(|r| r.first_segno <= segno);
        i.checked_sub(1).map(|i| self.epoch_ranges[i].epoch)
    }

    fn override_of(&self, segno: u64) -> Option<&str> {
        self.overrides
            .binary_search_by_key(&segno, |o| o.segno)
            .ok()
            .map(|i| self.overrides[i].key.as_str())
    }
}

/// Encode a segment object from its blocks (offsets `0..blocks.len()`).
pub fn encode_segment(segno: u64, epoch: u64, blocks: &[u8]) -> Vec<u8> {
    assert!(blocks.len() % BLOCK_SIZE == 0);
    let mut out = Vec::with_capacity(blocks.len() + TRAILER_LEN);
    out.extend_from_slice(blocks);
    out.extend_from_slice(&SEGMENT_MAGIC.to_le_bytes());
    out.extend_from_slice(&segno.to_le_bytes());
    out.extend_from_slice(&epoch.to_le_bytes());
    out.extend_from_slice(&checksum32(blocks).to_le_bytes());
    out.extend_from_slice(&((blocks.len() / BLOCK_SIZE) as u32).to_le_bytes());
    out
}

/// Verify a segment object and return its block payload. `epoch` is
/// `None` for a compacted segment fetched through an override, whose
/// writer's epoch is not known to the reader.
pub fn decode_segment(raw: &[u8], segno: u64, epoch: Option<u64>) -> io::Result<Vec<u8>> {
    let bad = |m: String| io::Error::new(io::ErrorKind::InvalidData, m);
    if raw.len() < TRAILER_LEN || (raw.len() - TRAILER_LEN) % BLOCK_SIZE != 0 {
        return Err(bad(format!("segment {segno:#x}: bad length {}", raw.len())));
    }
    let (blocks, t) = raw.split_at(raw.len() - TRAILER_LEN);
    let u64_at = |o: usize| u64::from_le_bytes(t[o..o + 8].try_into().unwrap());
    let u32_at = |o: usize| u32::from_le_bytes(t[o..o + 4].try_into().unwrap());
    if u64_at(0) != SEGMENT_MAGIC {
        return Err(bad(format!("segment {segno:#x}: bad magic")));
    }
    if u64_at(8) != segno {
        return Err(bad(format!(
            "segment {segno:#x}: object holds segment {:#x}",
            u64_at(8)
        )));
    }
    if let Some(e) = epoch {
        if u64_at(16) != e {
            return Err(bad(format!(
                "segment {segno:#x}: written under epoch {}, expected {e}",
                u64_at(16)
            )));
        }
    }
    if u32_at(28) as usize != blocks.len() / BLOCK_SIZE {
        return Err(bad(format!("segment {segno:#x}: block count mismatch")));
    }
    if u32_at(24) != checksum32(blocks) {
        return Err(bad(format!("segment {segno:#x}: checksum mismatch")));
    }
    Ok(blocks.to_vec())
}

/// Encode a compacted segment: of `payload` (offsets `0..high`), only
/// the blocks at `present` offsets (ascending, each `< high`).
pub fn encode_sparse(segno: u64, epoch: u64, payload: &[u8], present: &[u32]) -> Vec<u8> {
    let high = (payload.len() / BLOCK_SIZE) as u32;
    let mut bitmap = vec![0u8; (high as usize).div_ceil(8)];
    let mut out =
        Vec::with_capacity(present.len() * BLOCK_SIZE + bitmap.len() + SPARSE_TRAILER_LEN);
    for &i in present {
        assert!(i < high, "present offset {i} past the payload");
        bitmap[i as usize / 8] |= 1 << (i % 8);
        let off = i as usize * BLOCK_SIZE;
        out.extend_from_slice(&payload[off..off + BLOCK_SIZE]);
    }
    out.extend_from_slice(&bitmap);
    let crc = sparse_crc(
        &out,
        segno,
        epoch,
        present.len() as u32,
        bitmap.len() as u32,
        high,
    );
    out.extend_from_slice(&SPARSE_MAGIC.to_le_bytes());
    out.extend_from_slice(&segno.to_le_bytes());
    out.extend_from_slice(&epoch.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&(present.len() as u32).to_le_bytes());
    out.extend_from_slice(&(bitmap.len() as u32).to_le_bytes());
    out.extend_from_slice(&high.to_le_bytes());
    out
}

/// The checksum covers the body and every trailer field.
fn sparse_crc(body: &[u8], segno: u64, epoch: u64, count: u32, bitmap_len: u32, high: u32) -> u32 {
    let mut all = Vec::with_capacity(body.len() + 28);
    all.extend_from_slice(body);
    all.extend_from_slice(&segno.to_le_bytes());
    all.extend_from_slice(&epoch.to_le_bytes());
    all.extend_from_slice(&count.to_le_bytes());
    all.extend_from_slice(&bitmap_len.to_le_bytes());
    all.extend_from_slice(&high.to_le_bytes());
    checksum32(&all)
}

/// Decode a compacted segment into its full payload (`high` blocks;
/// absent offsets zero) and the present offsets.
pub fn decode_sparse(raw: &[u8], segno: u64) -> io::Result<(Vec<u8>, Vec<u32>)> {
    let bad = |m: String| io::Error::new(io::ErrorKind::InvalidData, m);
    if raw.len() < SPARSE_TRAILER_LEN {
        return Err(bad(format!("compacted segment {segno:#x}: too short")));
    }
    let (body, t) = raw.split_at(raw.len() - SPARSE_TRAILER_LEN);
    let u64_at = |o: usize| u64::from_le_bytes(t[o..o + 8].try_into().unwrap());
    let u32_at = |o: usize| u32::from_le_bytes(t[o..o + 4].try_into().unwrap());
    if u64_at(0) != SPARSE_MAGIC {
        return Err(bad(format!("compacted segment {segno:#x}: bad magic")));
    }
    if u64_at(8) != segno {
        return Err(bad(format!(
            "compacted segment {segno:#x}: object holds segment {:#x}",
            u64_at(8)
        )));
    }
    let (count, bitmap_len, high) = (u32_at(28) as usize, u32_at(32) as usize, u32_at(36));
    if bitmap_len != (high as usize).div_ceil(8) || body.len() != count * BLOCK_SIZE + bitmap_len {
        return Err(bad(format!("compacted segment {segno:#x}: bad layout")));
    }
    let crc = sparse_crc(
        body,
        segno,
        u64_at(16),
        count as u32,
        bitmap_len as u32,
        high,
    );
    if u32_at(24) != crc {
        return Err(bad(format!(
            "compacted segment {segno:#x}: checksum mismatch"
        )));
    }
    let (blocks, bitmap) = body.split_at(count * BLOCK_SIZE);
    let present: Vec<u32> = (0..high)
        .filter(|i| bitmap[*i as usize / 8] & (1 << (i % 8)) != 0)
        .collect();
    if present.len() != count {
        return Err(bad(format!(
            "compacted segment {segno:#x}: bitmap/count mismatch"
        )));
    }
    let mut payload = vec![0u8; high as usize * BLOCK_SIZE];
    for (j, &i) in present.iter().enumerate() {
        let off = i as usize * BLOCK_SIZE;
        payload[off..off + BLOCK_SIZE]
            .copy_from_slice(&blocks[j * BLOCK_SIZE..(j + 1) * BLOCK_SIZE]);
    }
    Ok((payload, present))
}

/// Decode either format: a whole segment (checked against `epoch` when
/// known) or a compacted one.
pub fn decode_any(raw: &[u8], segno: u64, epoch: Option<u64>) -> io::Result<Vec<u8>> {
    let sparse = raw.len() >= SPARSE_TRAILER_LEN
        && raw[raw.len() - SPARSE_TRAILER_LEN..raw.len() - SPARSE_TRAILER_LEN + 8]
            == SPARSE_MAGIC.to_le_bytes();
    if sparse {
        Ok(decode_sparse(raw, segno)?.0)
    } else {
        decode_segment(raw, segno, epoch)
    }
}

/// Blocks of one segment not yet uploaded.
struct SegBuf {
    /// `segment_blocks * BLOCK_SIZE` bytes; unwritten blocks are zero.
    data: Vec<u8>,
    /// One past the highest written offset.
    high: u32,
}

#[derive(Default)]
struct WriteState {
    /// Segments still accepting writes.
    open: BTreeMap<u64, SegBuf>,
    /// Sealed, waiting for `sync` to upload them.
    sealed: BTreeMap<u64, SegBuf>,
    /// Every block below this is sealed (a multiple of segment_blocks).
    sealed_below: u64,
}

/// Small LRU of decoded segment payloads.
struct Cache {
    cap: usize,
    tick: u64,
    map: HashMap<u64, (Arc<Vec<u8>>, u64)>,
}

impl Cache {
    fn get(&mut self, segno: u64) -> Option<Arc<Vec<u8>>> {
        self.tick += 1;
        let tick = self.tick;
        self.map.get_mut(&segno).map(|(d, t)| {
            *t = tick;
            Arc::clone(d)
        })
    }

    fn insert(&mut self, segno: u64, data: Arc<Vec<u8>>) {
        if self.cap == 0 {
            return;
        }
        self.tick += 1;
        self.map.insert(segno, (data, self.tick));
        while self.map.len() > self.cap {
            let oldest = *self.map.iter().min_by_key(|(_, (_, t))| *t).unwrap().0;
            self.map.remove(&oldest);
        }
    }
}

/// A [`BlockDevice`] over write-once segment objects in a [`Bucket`].
pub struct SegmentDevice {
    bucket: Arc<dyn Bucket>,
    keys: VolumeKeys,
    segment_blocks: u64,
    /// Epoch new segments are written under.
    epoch: u64,
    /// Highest block number + 1 this device accepts.
    block_limit: u64,
    map: RwLock<SegmentMap>,
    writes: Mutex<WriteState>,
    cache: Mutex<Cache>,
    /// Uploads for a commit that failed, for the metrics.
    failed_syncs: AtomicU64,
    faults: Mutex<Option<FaultInjector>>,
    recorder: Mutex<Option<Arc<Mutex<Vec<RecordedOp>>>>>,
}

impl SegmentDevice {
    /// A device writing new segments under `epoch`, reading older ones
    /// through `map`. Blocks below `first_block` count as sealed: they
    /// belong to segments that earlier owners (or this one, before a
    /// restart) may already have uploaded.
    pub fn new(
        bucket: Arc<dyn Bucket>,
        keys: VolumeKeys,
        segment_blocks: u32,
        epoch: u64,
        map: SegmentMap,
        first_block: u64,
        block_limit: u64,
    ) -> io::Result<Self> {
        let sb = segment_blocks as u64;
        if sb == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "segment_blocks is 0",
            ));
        }
        if first_block % sb != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "first block must be on a segment boundary",
            ));
        }
        if map.epoch_of(first_block / sb) != Some(epoch) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "segment map does not assign the device's epoch to its first segment",
            ));
        }
        Ok(Self {
            bucket,
            keys,
            segment_blocks: sb,
            epoch,
            block_limit,
            map: RwLock::new(map),
            writes: Mutex::new(WriteState {
                sealed_below: first_block,
                ..Default::default()
            }),
            cache: Mutex::new(Cache {
                cap: DEFAULT_CACHE_SEGMENTS,
                tick: 0,
                map: HashMap::new(),
            }),
            failed_syncs: AtomicU64::new(0),
            faults: Mutex::new(None),
            recorder: Mutex::new(None),
        })
    }

    /// The device of `m`'s owner: writes under `m.epoch` from
    /// `m.next_block` on. `m.next_block` must be on a segment boundary
    /// (as it is after a takeover).
    pub fn for_manifest(
        bucket: Arc<dyn Bucket>,
        keys: VolumeKeys,
        m: &Manifest,
        block_limit: u64,
    ) -> io::Result<Self> {
        Self::new(
            bucket,
            keys,
            m.segment_blocks,
            m.epoch,
            SegmentMap::from_manifest(m),
            m.next_block,
            block_limit,
        )
    }

    /// Change the segment cache capacity (in segments; 0 disables it).
    pub fn set_cache_segments(&self, cap: usize) {
        let mut c = self.cache.lock().unwrap();
        c.cap = cap;
        c.map.clear();
    }

    /// Replace the segment map (after compaction adds overrides).
    pub fn set_map(&self, map: SegmentMap) {
        *self.map.write().unwrap() = map;
        self.cache.lock().unwrap().map.clear();
    }

    pub fn segment_blocks(&self) -> u64 {
        self.segment_blocks
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The first block that is not sealed.
    pub fn sealed_below(&self) -> u64 {
        self.writes.lock().unwrap().sealed_below
    }

    /// Seal every segment below `boundary` (a segment boundary): the
    /// next [`BlockDevice::sync`] uploads them, and they accept no more
    /// writes. Sealing below the current seal is a no-op.
    pub fn seal_below(&self, boundary: u64) -> io::Result<()> {
        if boundary % self.segment_blocks != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("seal point {boundary} is not a segment boundary"),
            ));
        }
        let mut w = self.writes.lock().unwrap();
        if boundary <= w.sealed_below {
            return Ok(());
        }
        let first_open = boundary / self.segment_blocks;
        let still_open = w.open.split_off(&first_open);
        let newly_sealed = std::mem::replace(&mut w.open, still_open);
        w.sealed.extend(newly_sealed);
        w.sealed_below = boundary;
        Ok(())
    }

    /// Number of segments sealed and not yet uploaded.
    pub fn pending_uploads(&self) -> usize {
        self.writes.lock().unwrap().sealed.len()
    }

    /// Bytes buffered in memory (open and sealed segments).
    pub fn buffered_bytes(&self) -> u64 {
        let w = self.writes.lock().unwrap();
        (w.open.len() + w.sealed.len()) as u64 * self.segment_blocks * BLOCK_SIZE as u64
    }

    /// How often [`BlockDevice::sync`] failed.
    pub(crate) fn failed_syncs(&self) -> u64 {
        self.failed_syncs.load(Relaxed)
    }

    fn key_for(&self, segno: u64) -> Option<(String, Option<u64>)> {
        let map = self.map.read().unwrap();
        if let Some(k) = map.override_of(segno) {
            return Some((k.to_string(), None));
        }
        map.epoch_of(segno)
            .map(|e| (self.keys.segment(e, segno), Some(e)))
    }

    /// Upload one sealed segment; idempotent.
    fn upload(&self, segno: u64, buf: &SegBuf) -> io::Result<Arc<Vec<u8>>> {
        let payload = &buf.data[..buf.high as usize * BLOCK_SIZE];
        let obj = encode_segment(segno, self.epoch, payload);
        let key = self.keys.segment(self.epoch, segno);
        let first = match self.bucket.put_create(&key, obj.clone()) {
            Ok(()) => return Ok(Arc::new(payload.to_vec())),
            Err(CreateError::Exists) => None,
            Err(CreateError::Io(e)) => Some(e),
        };
        match self.bucket.get(&key) {
            Ok(Some(existing)) if existing == obj => Ok(Arc::new(payload.to_vec())),
            Ok(Some(_)) => Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{key}: a different segment already exists (epoch reused?)"),
            )),
            Ok(None) => Err(first.unwrap_or_else(|| {
                io::Error::other(format!("{key}: create refused but object missing"))
            })),
            Err(e) => Err(first.unwrap_or(e)),
        }
    }

    fn fetch(&self, segno: u64) -> io::Result<Option<Arc<Vec<u8>>>> {
        if let Some(d) = self.cache.lock().unwrap().get(segno) {
            return Ok(Some(d));
        }
        let Some((key, epoch)) = self.key_for(segno) else {
            return Ok(None);
        };
        let Some(raw) = self.bucket.get(&key)? else {
            return Ok(None);
        };
        let data = Arc::new(decode_any(&raw, segno, epoch)?);
        self.cache.lock().unwrap().insert(segno, Arc::clone(&data));
        Ok(Some(data))
    }

    fn check_range(&self, n: u64) -> io::Result<()> {
        if n >= self.block_limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "block number out of range",
            ));
        }
        Ok(())
    }

    fn record(&self, op: RecordedOp) {
        if let Some(rec) = self.recorder.lock().unwrap().clone() {
            rec.lock().unwrap().push(op);
        }
    }
}

impl BlockDevice for SegmentDevice {
    fn block_count(&self) -> u64 {
        self.block_limit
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
        self.check_range(n)?;
        let segno = n / self.segment_blocks;
        let off = (n % self.segment_blocks) as usize * BLOCK_SIZE;
        {
            let w = self.writes.lock().unwrap();
            if let Some(sb) = w.open.get(&segno).or_else(|| w.sealed.get(&segno)) {
                buf.copy_from_slice(&sb.data[off..off + BLOCK_SIZE]);
                return Ok(());
            }
        }
        buf.fill(0);
        if let Some(data) = self.fetch(segno)? {
            if off + BLOCK_SIZE <= data.len() {
                buf.copy_from_slice(&data[off..off + BLOCK_SIZE]);
            }
        }
        Ok(())
    }

    fn write_block(&self, n: u64, buf: &Block) -> io::Result<()> {
        self.check_range(n)?;
        let mut w = self.writes.lock().unwrap();
        if n < w.sealed_below {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "block {n} is in a sealed segment (sealed below {})",
                    w.sealed_below
                ),
            ));
        }
        self.record(RecordedOp::Write {
            block: n,
            data: *buf,
        });
        let segno = n / self.segment_blocks;
        let idx = (n % self.segment_blocks) as u32;
        let seg_bytes = self.segment_blocks as usize * BLOCK_SIZE;
        let sb = w.open.entry(segno).or_insert_with(|| SegBuf {
            data: vec![0; seg_bytes],
            high: 0,
        });
        let off = idx as usize * BLOCK_SIZE;
        sb.data[off..off + BLOCK_SIZE].copy_from_slice(buf);
        sb.high = sb.high.max(idx + 1);
        Ok(())
    }

    /// Upload every sealed segment. On error the failed segments stay
    /// pending and a later `sync` retries them; segments that did
    /// upload are not re-sent.
    fn sync(&self) -> io::Result<()> {
        let (fail_sync, latency_ms) = match self.faults.lock().unwrap().as_ref() {
            Some(f) => (f.fail_sync, f.sync_latency_ms),
            None => (false, None),
        };
        if fail_sync {
            return Err(io::Error::other("injected EIO on sync"));
        }
        if let Some(ms) = latency_ms {
            std::thread::sleep(std::time::Duration::from_millis(ms));
        }
        // Take the sealed segments out for the upload; writes to open
        // segments proceed meanwhile. Reads of a segment in flight
        // still see it: it is put back below on failure, and the
        // cache holds it on success.
        let pending: Vec<(u64, SegBuf)> = {
            let w = self.writes.lock().unwrap();
            w.sealed
                .iter()
                .map(|(&s, b)| {
                    (
                        s,
                        SegBuf {
                            data: b.data.clone(),
                            high: b.high,
                        },
                    )
                })
                .collect()
        };
        let mut first_err = None;
        for chunk in pending.chunks(UPLOAD_CONCURRENCY) {
            let results: Vec<(u64, io::Result<Arc<Vec<u8>>>)> = std::thread::scope(|s| {
                let handles: Vec<_> = chunk
                    .iter()
                    .map(|(segno, buf)| (*segno, s.spawn(move || self.upload(*segno, buf))))
                    .collect();
                handles
                    .into_iter()
                    .map(|(segno, h)| (segno, h.join().expect("upload thread panicked")))
                    .collect()
            });
            for (segno, r) in results {
                match r {
                    Ok(data) => {
                        self.cache.lock().unwrap().insert(segno, data);
                        self.writes.lock().unwrap().sealed.remove(&segno);
                    }
                    Err(e) => {
                        first_err.get_or_insert(e);
                    }
                }
            }
        }
        if let Some(e) = first_err {
            self.failed_syncs.fetch_add(1, Relaxed);
            return Err(e);
        }
        self.record(RecordedOp::Sync);
        Ok(())
    }

    fn write_many(&self, blocks: &[(u64, Block)]) -> io::Result<()> {
        for (n, b) in blocks {
            self.write_block(*n, b)?;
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
    use crate::MemObjectStore;

    const SB: u32 = 8; // small segments keep tests readable

    fn blk(tag: u8) -> Block {
        let mut b = [0u8; BLOCK_SIZE];
        b[0] = tag;
        b[BLOCK_SIZE - 1] = tag ^ 0xff;
        b
    }

    fn setup() -> (Arc<MemObjectStore>, VolumeKeys, SegmentDevice) {
        let store = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("r", "v").unwrap();
        let map = SegmentMap {
            epoch_ranges: vec![EpochRange {
                first_segno: 0,
                epoch: 1,
            }],
            overrides: vec![],
        };
        let dev = SegmentDevice::new(store.clone(), keys.clone(), SB, 1, map, 0, 1 << 40).unwrap();
        (store, keys, dev)
    }

    fn read(dev: &SegmentDevice, n: u64) -> Block {
        let mut b = [0xAAu8; BLOCK_SIZE];
        dev.read_block(n, &mut b).unwrap();
        b
    }

    #[test]
    fn segment_codec_roundtrip_and_checks() {
        let payload = [blk(1), blk(2)].concat();
        let obj = encode_segment(5, 3, &payload);
        assert_eq!(obj.len(), 2 * BLOCK_SIZE + TRAILER_LEN);
        assert_eq!(decode_segment(&obj, 5, Some(3)).unwrap(), payload);
        assert_eq!(decode_segment(&obj, 5, None).unwrap(), payload);
        assert!(decode_segment(&obj, 6, Some(3)).is_err(), "wrong segment");
        assert!(decode_segment(&obj, 5, Some(4)).is_err(), "wrong epoch");
        let mut bad = obj.clone();
        bad[100] ^= 1;
        assert!(
            decode_segment(&bad, 5, Some(3)).is_err(),
            "payload bit flip"
        );
        assert!(decode_segment(&obj[..obj.len() - 1], 5, Some(3)).is_err());

        // Compacted: only the present blocks, the rest read as zeros.
        let three = [blk(1), blk(2), blk(3)].concat();
        let sparse = encode_sparse(5, 9, &three, &[0, 2]);
        assert!(sparse.len() < encode_segment(5, 9, &three).len());
        let (full, present) = decode_sparse(&sparse, 5).unwrap();
        assert_eq!(present, vec![0, 2]);
        assert_eq!(full.len(), three.len());
        assert_eq!(full[..BLOCK_SIZE], three[..BLOCK_SIZE]);
        assert!(full[BLOCK_SIZE..2 * BLOCK_SIZE].iter().all(|&b| b == 0));
        assert_eq!(full[2 * BLOCK_SIZE..], three[2 * BLOCK_SIZE..]);
        assert_eq!(decode_any(&sparse, 5, Some(3)).unwrap(), full);
        assert_eq!(decode_any(&obj, 5, Some(3)).unwrap(), payload);
        assert!(decode_sparse(&sparse, 6).is_err());
        for i in 0..sparse.len() {
            let mut bad = sparse.clone();
            bad[i] ^= 1;
            assert!(decode_sparse(&bad, 5).is_err(), "byte {i}");
        }
        assert_eq!(
            decode_segment(&encode_segment(0, 1, &[]), 0, Some(1)).unwrap(),
            Vec::<u8>::new()
        );
    }

    #[test]
    fn buffered_until_sealed_and_synced() {
        let (store, keys, dev) = setup();
        dev.write_block(1, &blk(1)).unwrap();
        dev.write_block(9, &blk(9)).unwrap();
        assert_eq!(read(&dev, 1), blk(1), "read-your-writes before sync");
        dev.sync().unwrap();
        assert_eq!(store.object_count(), 0, "nothing sealed, nothing uploaded");

        dev.seal_below(8).unwrap();
        assert_eq!(dev.pending_uploads(), 1);
        dev.sync().unwrap();
        assert_eq!(store.object_keys(), vec![keys.segment(1, 0)]);
        let obj = Bucket::get(store.as_ref(), &keys.segment(1, 0))
            .unwrap()
            .unwrap();
        assert_eq!(
            obj.len(),
            2 * BLOCK_SIZE + TRAILER_LEN,
            "only up to the highest written block"
        );
        assert_eq!(read(&dev, 0), [0; BLOCK_SIZE], "unwritten block reads zero");
        assert_eq!(read(&dev, 1), blk(1));
        assert_eq!(read(&dev, 9), blk(9), "open segment still buffered");
        assert_eq!(dev.pending_uploads(), 0);
    }

    #[test]
    fn sealed_blocks_refuse_writes_open_ones_take_rewrites() {
        let (_, _, dev) = setup();
        dev.write_block(3, &blk(1)).unwrap();
        dev.write_block(3, &blk(2)).unwrap();
        assert_eq!(read(&dev, 3), blk(2));
        dev.seal_below(8).unwrap();
        let e = dev.write_block(3, &blk(3)).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
        dev.write_block(8, &blk(4)).unwrap();
        assert!(dev.seal_below(12).is_err(), "seal point must be a boundary");
        dev.seal_below(0).unwrap(); // below current seal: no-op
        assert_eq!(dev.sealed_below(), 8);
    }

    #[test]
    fn reopened_device_reads_synced_data_only() {
        let (store, keys, dev) = setup();
        for n in 0..20 {
            dev.write_block(n, &blk(n as u8)).unwrap();
        }
        dev.seal_below(16).unwrap();
        dev.sync().unwrap();
        // A new owner: epoch 2 from segment 2 on (the takeover rule).
        let map = SegmentMap {
            epoch_ranges: vec![
                EpochRange {
                    first_segno: 0,
                    epoch: 1,
                },
                EpochRange {
                    first_segno: 2,
                    epoch: 2,
                },
            ],
            overrides: vec![],
        };
        let dev2 =
            SegmentDevice::new(store.clone(), keys.clone(), SB, 2, map, 16, 1 << 40).unwrap();
        for n in 0..16 {
            assert_eq!(read(&dev2, n), blk(n as u8), "block {n}");
        }
        for n in 16..20 {
            assert_eq!(
                read(&dev2, n),
                [0; BLOCK_SIZE],
                "unsynced block {n} is lost"
            );
        }
        assert!(
            dev2.write_block(15, &blk(0)).is_err(),
            "old owner's segments are sealed"
        );
        dev2.write_block(16, &blk(0xEE)).unwrap();
        dev2.seal_below(24).unwrap();
        dev2.sync().unwrap();
        assert!(store.object_keys().contains(&keys.segment(2, 2)));
    }

    #[test]
    fn interrupted_sync_retries_idempotently() {
        let (store, _, dev) = setup();
        for n in 0..40 {
            dev.write_block(n, &blk(n as u8)).unwrap();
        }
        dev.seal_below(40).unwrap();
        store.fail_creates_after(2);
        assert!(dev.sync().is_err());
        assert!(dev.pending_uploads() > 0 && dev.pending_uploads() < 5);
        for n in 0..40 {
            assert_eq!(read(&dev, n), blk(n as u8), "pending data stays readable");
        }
        store.heal_creates();
        // Lost replies: the store applied the create, the device saw an error.
        store.lose_create_replies(10);
        dev.sync().unwrap();
        assert_eq!(dev.pending_uploads(), 0);
        assert_eq!(store.object_count(), 5);
        dev.sync().unwrap();
    }

    #[test]
    fn foreign_object_at_own_key_is_an_error() {
        let (store, keys, dev) = setup();
        store
            .put_create(&keys.segment(1, 0), b"someone else".to_vec())
            .unwrap();
        dev.write_block(0, &blk(1)).unwrap();
        dev.seal_below(8).unwrap();
        let e = dev.sync().unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(dev.pending_uploads(), 1);
    }

    #[test]
    fn cache_serves_repeat_reads_and_corruption_is_detected() {
        let (store, keys, dev) = setup();
        for n in 0..16 {
            dev.write_block(n, &blk(n as u8)).unwrap();
        }
        dev.seal_below(16).unwrap();
        dev.sync().unwrap();
        // Fresh device: cold cache.
        let map = SegmentMap {
            epoch_ranges: vec![EpochRange {
                first_segno: 0,
                epoch: 1,
            }],
            overrides: vec![],
        };
        let cold = SegmentDevice::new(store.clone(), keys.clone(), SB, 1, map.clone(), 16, 1 << 40)
            .unwrap();
        let before = store.read_count();
        for n in 0..8 {
            assert_eq!(read(&cold, n), blk(n as u8));
        }
        assert_eq!(store.read_count() - before, 1, "one GET per segment");

        let mut raw = Bucket::get(store.as_ref(), &keys.segment(1, 1))
            .unwrap()
            .unwrap();
        raw[10] ^= 0x40;
        store.overwrite_for_test(&keys.segment(1, 1), raw);
        let mut b = [0u8; BLOCK_SIZE];
        assert_eq!(
            cold.read_block(8, &mut b).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        let nocache = SegmentDevice::new(store.clone(), keys, SB, 1, map, 16, 1 << 40).unwrap();
        nocache.set_cache_segments(0);
        let before = store.read_count();
        read(&nocache, 0);
        read(&nocache, 1);
        assert_eq!(store.read_count() - before, 2);
    }

    #[test]
    fn overrides_redirect_reads() {
        let (store, keys, dev) = setup();
        dev.write_block(0, &blk(7)).unwrap();
        dev.seal_below(8).unwrap();
        dev.sync().unwrap();
        let compacted = format!("{}/compacted-0", keys.seg_root());
        store
            .put_create(&compacted, encode_segment(0, 1, &blk(0x55)))
            .unwrap();
        dev.set_map(SegmentMap {
            epoch_ranges: vec![EpochRange {
                first_segno: 0,
                epoch: 1,
            }],
            overrides: vec![SegOverride {
                segno: 0,
                key: compacted,
            }],
        });
        assert_eq!(read(&dev, 0), blk(0x55));
    }

    #[test]
    fn constructor_checks_and_bounds() {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("", "v").unwrap();
        let map = SegmentMap {
            epoch_ranges: vec![EpochRange {
                first_segno: 0,
                epoch: 1,
            }],
            overrides: vec![],
        };
        assert!(SegmentDevice::new(store.clone(), keys.clone(), 0, 1, map.clone(), 0, 10).is_err());
        assert!(
            SegmentDevice::new(store.clone(), keys.clone(), SB, 1, map.clone(), 3, 10).is_err()
        );
        assert!(
            SegmentDevice::new(store.clone(), keys.clone(), SB, 2, map.clone(), 0, 10).is_err()
        );
        let dev = SegmentDevice::new(store, keys, SB, 1, map, 0, 10).unwrap();
        assert!(dev.write_block(10, &blk(1)).is_err());
        let mut b = [0u8; BLOCK_SIZE];
        assert!(dev.read_block(10, &mut b).is_err());
    }

    #[test]
    fn writes_during_sync_land_in_open_segments() {
        // Sync runs without blocking writers: a writer filling the next
        // (open) segment while the sealed one uploads never conflicts.
        let (store, keys, dev) = setup();
        for n in 0..8 {
            dev.write_block(n, &blk(n as u8)).unwrap();
        }
        dev.seal_below(8).unwrap();
        let dev = Arc::new(dev);
        std::thread::scope(|s| {
            let d = Arc::clone(&dev);
            s.spawn(move || d.sync().unwrap());
            for round in 0..50u8 {
                for n in 8..16 {
                    dev.write_block(n, &blk(round)).unwrap();
                }
            }
        });
        assert_eq!(store.object_keys(), vec![keys.segment(1, 0)]);
        assert_eq!(read(&dev, 9), blk(49));
    }
}
