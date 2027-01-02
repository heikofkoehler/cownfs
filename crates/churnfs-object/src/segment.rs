//! Segment device: 4 KiB blocks packed into write-once segment objects
//! (`docs/shared-object-design.md`, "Segments and block addresses";
//! plan step 1b in `docs/history.md`).
//!
//! Block `n` lives in segment `n / segment_blocks` at offset
//! `n % segment_blocks`. A segment written under ownership epoch `e`
//! is the object `seg/<e:08x>/<segno:016x>` until it is compacted. The
//! segment table of the volume ([`crate::segtable`]) says where it is.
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
//! A segment that the compaction moved ([`crate::gc`]) keeps only the blocks
//! that were live, and says which offsets they are:
//!
//! ```text
//! present blocks | presence bitmap | trailer (40 bytes)
//! trailer = magic "cowsps01" | segno u64 | epoch u64 | crc32c(blocks+bitmap) u32
//!           | present blocks u32 | bitmap bytes u32 | high u32
//! ```
//!
//! It is in a pack, and the segment table says where; block numbers do not
//! change. Offsets not present read as zeros, like never-written blocks:
//! nothing reachable is ever absent.
//!
//! # Packs
//!
//! If one `sync` has several segments that are not full, they share objects as
//! far as their blocks are not more than those of a full segment. Such an
//! object is a pack: their segment objects as above, one after the other, and
//! an index. So a commit makes no more objects than if it had only one segment
//! open at a time ([`churnfs_core::space::BumpSpace`]). Which segments are in
//! which pack is decided once, before the first upload, and kept until the
//! table knows them. So a retry sends the same bytes under the same names, and
//! a reader finds them between the upload and the commit. The name has the
//! generation of the commit that will name the pack.
//!
//! The compaction makes packs too, larger ones with segments of any length,
//! and under names of their own ([`ObjectName::of_compaction`]).
//!
//! ```text
//! segment objects | segno u64, length u32 for each | footer (32 bytes)
//! footer = magic "cowpidx1" | epoch u64 | bytes of all segment objects u64
//!          | their number u32 | crc32c(index up to here) u32
//! ```
//!
//! The index is for whoever has to know what is in a pack: the compaction and
//! the search for orphans. The last 32 KiB of a pack always have all of it.
//! Readers go by the table, which has the place of each segment.
//!
//! # Read path
//!
//! A read first checks the write buffer, then the [`SegmentCache`] of whole
//! segments, which a server shares between its volumes; a miss fetches and
//! verifies the whole segment (at most 2 MiB with the default size), of a
//! pack only the bytes of that segment.
//! Uploaded segments go into the cache.
//!
//! Where a segment is stored is looked up in the table of the last committed
//! generation ([`TableView`]): in its list of changes, then in at most a few
//! pages, which are kept in the same cache; the device remembers those it used
//! last ([`RecentPages`]). A page or an object that is
//! missing may have been deleted because a newer generation does not need
//! it, so the read starts over if there is one. If there is none, a missing
//! object is an error that names it ([`MissingObject`]).
//!
//! Zeros are only what was never written: a segment that the table does not
//! have and this device did not store, and the offsets that an object does not
//! hold.
//!
//! A branch has the segments below its first own one from other volumes
//! ([`crate::manifest::Lineage`]). The tables of those say where they are (module
//! `lineage`). One that nobody has is an error, and so is a block that is not
//! live there any more: never zeros.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock, Weak};

use churnfs_core::block::{BlockDevice, Committed, FaultInjector, RecordedOp};
use churnfs_core::checksum::checksum32;
use churnfs_core::health::{missing, missing_object, MissingObject};
use churnfs_core::{Block, BLOCK_SIZE};

use crate::blocks::Blocks;
use crate::bucket::{object_name, Bucket, CreateError};
use crate::gc::SEGMENTS_PER_PACK;
use crate::keys::{VolumeId, VolumeKeys};
use crate::lineage::{origin, Need, Origin};
use crate::manifest::{Ancestor, Manifest};
use crate::segcache::{process_cache, Cached, SegmentCache, ENTRY_COST};
use crate::segtable::{
    self, Live, Location, ObjectName, Page, PageRef, PageSource, TableRoot, MAX_SEG_BLOCKS,
};

pub const SEGMENT_MAGIC: u64 = u64::from_le_bytes(*b"cowseg01");
pub const TRAILER_LEN: usize = 32;
pub const SPARSE_MAGIC: u64 = u64::from_le_bytes(*b"cowsps01");
pub const SPARSE_TRAILER_LEN: usize = 40;

/// Uploads in flight at once during a `sync`.
pub const UPLOAD_CONCURRENCY: usize = 16;

/// At the end of the index of a pack.
pub const INDEX_MAGIC: u64 = u64::from_le_bytes(*b"cowpidx1");
const INDEX_ENTRY: usize = 12;
const INDEX_FOOTER: usize = 32;
/// What is read of a pack to learn what is in it. The index is never longer.
pub(crate) const INDEX_READ: u64 = 32 << 10;
const _: () = assert!(index_bytes(SEGMENTS_PER_PACK) <= INDEX_READ);

/// Segments that fit in the cache of a device that shares none (512 MiB at
/// 2 MiB each).
pub const DEFAULT_CACHE_SEGMENTS: usize = 256;

/// The segment table of one committed generation.
#[derive(Debug, Clone)]
pub struct TableView {
    pub generation: u64,
    pub table: Arc<TableRoot>,
    /// The table knows all segments below this number.
    pub end: u64,
    /// How many blocks of other volumes are in use.
    pub inherited: u64,
}

impl TableView {
    pub fn of(m: &Manifest) -> Self {
        Self {
            generation: m.generation,
            table: Arc::clone(&m.table),
            end: m.next_block.div_ceil(m.segment_blocks as u64),
            inherited: m.inherited(),
        }
    }
}

/// The table pages that a device used last, so that a read of a cached block
/// takes the lock of the cache, which all volumes share, once for the segment
/// and not once more for each page on the way to it. The cache owns the pages:
/// one that it gives up is not found here either, so this needs no budget. A
/// page never changes, so nothing here gets old.
#[derive(Default)]
pub(crate) struct RecentPages(RwLock<HashMap<ObjectName, Recent>>);

struct Recent {
    page: Weak<Page>,
    uses: AtomicU32,
}

/// Pages that [`RecentPages`] knows at most.
const RECENT_PAGES: usize = 256;

/// After so many uses a page is asked for in the cache again. Otherwise the
/// cache would take a page in constant use for an old one.
const RECENT_USES: u32 = 16;

impl RecentPages {
    fn clear(&self) {
        self.0.write().unwrap().clear();
    }

    fn get(&self, name: &ObjectName) -> Option<Arc<Page>> {
        let pages = self.0.read().unwrap();
        let found = pages.get(name)?;
        let page = found.page.upgrade()?;
        (found.uses.fetch_add(1, Relaxed) < RECENT_USES).then_some(page)
    }

    fn insert(&self, name: ObjectName, page: &Arc<Page>) {
        let recent = Recent {
            page: Arc::downgrade(page),
            uses: AtomicU32::new(0),
        };
        let mut pages = self.0.write().unwrap();
        if pages.len() >= RECENT_PAGES && !pages.contains_key(&name) {
            pages.clear();
        }
        pages.insert(name, recent);
    }
}

/// Encode a segment object from its blocks (offsets `0..blocks.len()`).
pub fn encode_segment(segno: u64, epoch: u64, blocks: &[u8]) -> Vec<u8> {
    assert!(blocks.len() % BLOCK_SIZE == 0);
    let mut out = Vec::with_capacity(blocks.len() + TRAILER_LEN);
    out.extend_from_slice(blocks);
    end_segment(segno, epoch, &mut out, 0);
    out
}

/// Append the trailer to the blocks that `out` has from `start` on.
fn end_segment(segno: u64, epoch: u64, out: &mut Vec<u8>, start: usize) {
    let (crc, blocks) = (checksum32(&out[start..]), (out.len() - start) / BLOCK_SIZE);
    out.extend_from_slice(&SEGMENT_MAGIC.to_le_bytes());
    out.extend_from_slice(&segno.to_le_bytes());
    out.extend_from_slice(&epoch.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&(blocks as u32).to_le_bytes());
}

/// Verify a segment object and return its block payload. `epoch` is the one
/// it must have been written under, if known.
pub fn decode_segment(raw: &[u8], segno: u64, epoch: Option<u64>) -> io::Result<Vec<u8>> {
    Ok(check_segment(raw, segno, epoch)?.to_vec())
}

fn check_segment(raw: &[u8], segno: u64, epoch: Option<u64>) -> io::Result<&[u8]> {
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
    Ok(blocks)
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

/// Is there a trailer of the format with absent blocks at the end of `raw`?
fn is_sparse(raw: &[u8]) -> bool {
    let magic = |trailer: usize| {
        let at = raw.len().checked_sub(trailer)?;
        Some(u64::from_le_bytes(raw[at..at + 8].try_into().unwrap()))
    };
    // First the other one. Before its trailer is the end of a block, which
    // may have any content. Here that place has the segment number, which is
    // never that high.
    magic(TRAILER_LEN) != Some(SEGMENT_MAGIC) && magic(SPARSE_TRAILER_LEN) == Some(SPARSE_MAGIC)
}

/// Decode either format, and check that it was written under `epoch` if that
/// is known.
pub fn decode_any(raw: &[u8], segno: u64, epoch: Option<u64>) -> io::Result<Vec<u8>> {
    if !is_sparse(raw) {
        return decode_segment(raw, segno, epoch);
    }
    let payload = decode_sparse(raw, segno)?.0;
    let t = &raw[raw.len() - SPARSE_TRAILER_LEN..];
    let found = u64::from_le_bytes(t[16..24].try_into().unwrap());
    if epoch.is_some_and(|e| e != found) {
        let what = format!("segment {segno:#x}: moved under epoch {found}, expected {epoch:?}");
        return Err(io::Error::new(io::ErrorKind::InvalidData, what));
    }
    Ok(payload)
}

/// [`decode_any`] into memory for the cache ([`crate::blocks`]).
pub fn decode_blocks(raw: &[u8], segno: u64, epoch: Option<u64>) -> io::Result<Blocks> {
    if !is_sparse(raw) {
        return Ok(Blocks::of(check_segment(raw, segno, epoch)?));
    }
    Ok(Blocks::of(&decode_any(raw, segno, epoch)?))
}

/// [`decode_any`] with the blocks that the object holds.
pub(crate) fn decode_held(raw: &[u8], segno: u64, epoch: u64) -> io::Result<(Vec<u8>, Live)> {
    let payload = decode_any(raw, segno, Some(epoch))?;
    let high = (payload.len() / BLOCK_SIZE).min(MAX_SEG_BLOCKS as usize) as u16;
    if !is_sparse(raw) {
        return Ok((payload, Live::first(high)));
    }
    let map = &raw[..raw.len() - SPARSE_TRAILER_LEN];
    let map = &map[map.len() - (payload.len() / BLOCK_SIZE).div_ceil(8)..];
    let mut held = Live::none();
    for i in (0..high).filter(|&i| map[i as usize / 8] >> (i % 8) & 1 == 1) {
        held.set(i, i + 1);
    }
    Ok((payload, held))
}

/// The index of a pack with `parts` (segment number, length), which goes behind
/// them.
pub fn encode_index(epoch: u64, parts: impl Iterator<Item = (u64, u32)>) -> Vec<u8> {
    let (mut out, mut bytes, mut count) = (Vec::new(), 0, 0u32);
    for (segno, len) in parts {
        out.extend_from_slice(&segno.to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
        (bytes, count) = (bytes + len as u64, count + 1);
    }
    out.extend_from_slice(&INDEX_MAGIC.to_le_bytes());
    out.extend_from_slice(&epoch.to_le_bytes());
    out.extend_from_slice(&bytes.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&checksum32(&out).to_le_bytes());
    out
}

/// Bytes of the index of so many segments.
pub(crate) const fn index_bytes(segments: usize) -> u64 {
    (segments * INDEX_ENTRY + INDEX_FOOTER) as u64
}

/// Which segments are where in a pack of `len` bytes of `epoch`, in the order of
/// their offsets. `end` is the end of the object, at least its index.
pub(crate) fn segments_of_pack(end: &[u8], len: u64, epoch: u64) -> io::Result<Vec<PackPart>> {
    let bad = |what: &str| {
        let what = format!("the index of a pack {what}");
        Err(io::Error::new(io::ErrorKind::InvalidData, what))
    };
    let u64_at = |b: &[u8], o: usize| u64::from_le_bytes(b[o..o + 8].try_into().unwrap());
    let u32_at = |b: &[u8], o: usize| u32::from_le_bytes(b[o..o + 4].try_into().unwrap());
    let Some(at) = end.len().checked_sub(INDEX_FOOTER) else {
        return bad("is too short");
    };
    let f = &end[at..];
    if u64_at(f, 0) != INDEX_MAGIC {
        return bad("has a bad magic");
    }
    let Some(first) = at.checked_sub(u32_at(f, 24) as usize * INDEX_ENTRY) else {
        return bad("is too long");
    };
    if checksum32(&end[first..end.len() - 4]) != u32_at(f, 28) {
        return bad("has a wrong checksum");
    }
    let (mut parts, mut offset) = (Vec::new(), 0u64);
    for e in end[first..at].chunks(INDEX_ENTRY) {
        let (segno, len) = (u64_at(e, 0), u32_at(e, 8));
        parts.push(PackPart { segno, offset, len });
        offset += len as u64;
    }
    let index = (end.len() - first) as u64;
    if u64_at(f, 8) != epoch || u64_at(f, 16) != offset || offset + index != len {
        return bad("is that of another object");
    }
    Ok(parts)
}

/// Where segments are in a pack that the table does not know yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackPlan {
    pub name: ObjectName,
    /// Ascending, without gaps, at least two.
    pub parts: Vec<PackPart>,
}

/// One segment of a [`PackPlan`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackPart {
    pub segno: u64,
    pub offset: u64,
    pub len: u32,
}

impl PackPart {
    fn end(&self) -> u64 {
        self.offset + self.len as u64
    }
}

impl PackPlan {
    /// Bytes of the object.
    pub fn bytes(&self) -> u64 {
        self.parts.last().map_or(0, PackPart::end) + index_bytes(self.parts.len())
    }

    /// The place of a segment in this pack, which has number `no`.
    pub fn place(&self, no: u64, part: &PackPart) -> Location {
        Location::Pack {
            no,
            name: self.name,
            offset: part.offset,
            len: part.len,
        }
    }
}

/// Bytes of the object of a segment with `blocks` blocks.
pub(crate) fn segment_bytes(blocks: u64) -> u64 {
    blocks * BLOCK_SIZE as u64 + TRAILER_LEN as u64
}

/// Most bytes of a moved segment of which `blocks` blocks are left.
pub(crate) fn moved_bytes(blocks: u64) -> u64 {
    blocks * BLOCK_SIZE as u64 + MAX_SEG_BLOCKS as u64 / 8 + SPARSE_TRAILER_LEN as u64
}

#[derive(Default)]
struct WriteState {
    /// Segments still accepting writes.
    open: BTreeMap<u64, Blocks>,
    /// Sealed, waiting for `sync` to upload them.
    sealed: BTreeMap<u64, Arc<Blocks>>,
    /// Every block below this is sealed (a multiple of segment_blocks).
    sealed_below: u64,
    /// The packs of the next commit, stored or not. They stay until the
    /// device reads through a table that has their segments.
    packs: Vec<PackPlan>,
    /// Segments that were stored as objects of their own, as long as the same
    /// holds for them.
    stored: BTreeSet<u64>,
    /// For every sealed segment below this it is decided whether it goes into
    /// a pack.
    planned_to: u64,
    /// The `n` of the next pack's name. Never used twice.
    next_pack: u32,
}

impl WriteState {
    /// Decide which of the newly sealed segments share an object, for the
    /// commit after `generation`: each that is not full goes into the first pack
    /// with room, and a pack has room for the blocks of one full segment.
    fn plan_packs(&mut self, segment_blocks: u64, epoch: u32, generation: u64) {
        let to = self.sealed_below / segment_blocks;
        let from = std::mem::replace(&mut self.planned_to, to);
        // Before the first manifest nothing says which epochs exist.
        if generation == 0 {
            return;
        }
        // With the blocks in each.
        let mut packs: Vec<(u64, Vec<PackPart>)> = Vec::new();
        for (&segno, b) in self.sealed.range(from..) {
            let blocks = b.len() as u64;
            if blocks == segment_blocks {
                continue;
            }
            let len = segment_bytes(blocks) as u32;
            match packs.iter_mut().find(|p| p.0 + blocks <= segment_blocks) {
                Some((sum, parts)) => {
                    let offset = parts.last().map_or(0, PackPart::end);
                    parts.push(PackPart { segno, offset, len });
                    *sum += blocks;
                }
                None => {
                    let offset = 0;
                    packs.push((blocks, vec![PackPart { segno, offset, len }]));
                }
            }
        }
        let packs = packs.into_iter().map(|p| p.1);
        for parts in packs.filter(|p| p.len() > 1) {
            let name = ObjectName {
                epoch,
                gen: generation + 1,
                n: self.next_pack,
            };
            self.next_pack += 1;
            self.packs.push(PackPlan { name, parts });
        }
    }
}

/// One object to be stored, with the segments in it.
struct Upload {
    key: String,
    parts: Vec<UploadPart>,
}

struct UploadPart {
    segno: u64,
    offset: u64,
    data: Arc<Blocks>,
}

/// A cache for one device, with room for `segments` whole segments.
fn private_cache(segments: usize, segment_blocks: u64) -> Arc<SegmentCache> {
    let block = BLOCK_SIZE + size_of::<usize>(); // and its place in the list
    let each = segment_blocks * block as u64 + ENTRY_COST;
    SegmentCache::new(segments as u64 * each)
}

/// A [`BlockDevice`] over write-once segment objects in a [`Bucket`].
pub struct SegmentDevice {
    bucket: Arc<dyn Bucket>,
    /// The volume itself. Only its keys are written or deleted.
    own: Origin,
    /// Those that it reads from, oldest first, each with the segment where the
    /// next one begins.
    ancestors: Box<[(Ancestor, Arc<Origin>)]>,
    segment_blocks: u64,
    /// Epoch new segments are written under.
    epoch: u64,
    /// Highest block number + 1 this device accepts.
    block_limit: u64,
    view: RwLock<Arc<TableView>>,
    writes: Mutex<WriteState>,
    cache: RwLock<Arc<SegmentCache>>,
    /// Uploads for a commit that failed, for the metrics.
    failed_syncs: AtomicU64,
    faults: Mutex<Option<FaultInjector>>,
    recorder: Mutex<Option<Arc<Mutex<Vec<RecordedOp>>>>>,
}

impl SegmentDevice {
    /// A device writing new segments under `epoch`, reading older ones
    /// through `view`. Blocks below `first_block` count as sealed: they
    /// belong to segments that earlier owners (or this one, before a
    /// restart) may already have uploaded. `volume` is the volume's uuid.
    pub fn new(
        bucket: Arc<dyn Bucket>,
        keys: VolumeKeys,
        volume: [u8; 16],
        epoch: u64,
        view: TableView,
        first_block: u64,
        block_limit: u64,
    ) -> io::Result<Self> {
        let sb = view.table.seg_blocks() as u64;
        let bad = |what| Err(io::Error::new(io::ErrorKind::InvalidInput, what));
        if first_block % sb != 0 {
            return bad("first block must be on a segment boundary");
        }
        if first_block / sb < view.end {
            return bad("the first block is in a segment that the table knows");
        }
        if epoch > u32::MAX as u64 {
            return bad("the epoch is above the highest");
        }
        let cache = process_cache().unwrap_or_else(|| private_cache(DEFAULT_CACHE_SEGMENTS, sb));
        Ok(Self {
            own: Origin::own(Arc::clone(&bucket), keys, volume),
            bucket,
            ancestors: Box::default(),
            segment_blocks: sb,
            epoch,
            block_limit,
            view: RwLock::new(Arc::new(view)),
            writes: Mutex::new(WriteState {
                sealed_below: first_block,
                ..Default::default()
            }),
            cache: RwLock::new(cache),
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
        let (view, first) = (TableView::of(m), m.next_block);
        let dev = Self::new(bucket, keys, m.uuid, m.epoch, view, first, block_limit)?;
        Ok(dev.branch_as(m))
    }

    /// A device to read generation `m`, which writes nothing.
    pub fn read_only(bucket: Arc<dyn Bucket>, keys: VolumeKeys, m: &Manifest) -> io::Result<Self> {
        let view = TableView::of(m);
        let first = view.end * m.segment_blocks as u64;
        let limit = crate::volume::VOLUME_BLOCK_LIMIT;
        let dev = Self::new(bucket, keys, m.uuid, m.epoch, view, first, limit)?;
        Ok(dev.branch_as(m))
    }

    /// Read from the volumes that `m` is a branch of. Asks for nothing yet.
    fn branch_as(mut self, m: &Manifest) -> Self {
        let of = |a: &Ancestor| {
            let keys = self.own.keys.of_volume(VolumeId(a.volume));
            (*a, origin(&self.bucket, keys))
        };
        self.ancestors = m.ancestors().iter().map(of).collect();
        self
    }

    /// Give this device an empty cache of its own for `cap` whole segments
    /// (0: nothing is kept). For tests.
    pub fn set_cache_segments(&self, cap: usize) {
        self.set_cache(private_cache(cap, self.segment_blocks));
    }

    /// Use `cache` from now on.
    pub fn set_cache(&self, cache: Arc<SegmentCache>) {
        *self.cache.write().unwrap() = cache;
        self.own.recent.clear();
        self.ancestors.iter().for_each(|(_, o)| o.recent.clear());
    }

    fn cache(&self) -> Arc<SegmentCache> {
        Arc::clone(&self.cache.read().unwrap())
    }

    /// Read through the table of a newer generation from now on. What is
    /// cached stays right: a segment that moved is cached under a new key.
    pub fn set_table(&self, view: TableView) {
        let end = view.end;
        *self.view.write().unwrap() = Arc::new(view);
        view_hook();
        // Only now: a reader that finds the plan gone finds the new table, if
        // not at once then when it looks again, see `with_view`.
        let known = |p: &PackPlan| p.parts.iter().all(|s| s.segno < end);
        let mut w = self.writes.lock().unwrap();
        w.packs.retain(|p| !known(p));
        w.stored = w.stored.split_off(&end);
    }

    /// The packs that hold segments of `segments`, for the commit that adds
    /// those to the table.
    pub(crate) fn packs_for(&self, segments: Range<u64>) -> Vec<PackPlan> {
        let w = self.writes.lock().unwrap();
        let in_range = |p: &&PackPlan| p.parts.iter().any(|s| segments.contains(&s.segno));
        w.packs.iter().filter(in_range).cloned().collect()
    }

    fn view(&self) -> Arc<TableView> {
        Arc::clone(&self.view.read().unwrap())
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
        w.sealed
            .extend(newly_sealed.into_iter().map(|(n, b)| (n, Arc::new(b))));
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
        (w.open.values().map(Blocks::memory).sum::<usize>()
            + w.sealed.values().map(|b| b.memory()).sum::<usize>()) as u64
    }

    /// How often [`BlockDevice::sync`] failed.
    pub(crate) fn failed_syncs(&self) -> u64 {
        self.failed_syncs.load(Relaxed)
    }

    /// Which volume has the segment of `blocks`, which are all in one, in the
    /// generation of `v`, and where. Those after the ones it knows can only be
    /// uploads of this device for the next commit. None: it was never written.
    /// An error if another volume has it, but not all of `blocks` any more.
    /// `ask`: what is not in memory is fetched, else it is the error
    /// [`NotResident`].
    fn location(
        &self,
        v: &TableView,
        blocks: &Range<u64>,
        ask: bool,
    ) -> io::Result<Option<(&Origin, Location)>> {
        let segno = blocks.start / self.segment_blocks;
        let of = |origin| Pages {
            dev: self,
            origin,
            ask,
        };
        if segno >= v.end {
            return Ok(self.new_place(segno).map(|at| (&self.own, at)));
        }
        let first_own = v.table.first_own();
        // A copy of an inherited segment wins.
        if segno >= first_own || v.table.lowest() < first_own {
            let found = v.table.locate(&of(&self.own), segno)?;
            if found.is_some() || segno >= first_own {
                return Ok(found.map(|at| (&self.own, at)));
            }
        }
        let i = self.ancestors.partition_point(|(a, _)| a.end <= segno);
        if let Some((a, origin)) = self.ancestors.get(i) {
            let before = &self.ancestors[..i];
            let segment_blocks = self.segment_blocks;
            let need = Need {
                end: a.end,
                before,
                segment_blocks,
            };
            let view = match ask {
                true => origin.view_for(&need)?,
                false => origin.known(&need).ok_or_else(not_resident)?,
            };
            if let Some((at, live)) = view.table.locate_live(&of(origin), segno)? {
                // A snapshot that is kept has its blocks live there. Without
                // it the compaction leaves them out, and they read as zeros.
                let free = |b: &u64| !live.has((b % segment_blocks) as u16);
                let Some(block) = blocks.clone().find(free) else {
                    return Ok(Some((origin, at)));
                };
                let object = self.object_name(&origin.keys.location(segno, &at));
                return Err(self.inherited_lost(
                    v,
                    format!(
                        "block {block} is not in use any more in volume {}, generation {}, \
                         which has its segment in {object}",
                        origin.keys.id(),
                        view.generation
                    ),
                ));
            }
        }
        let first = segno * self.segment_blocks;
        let what = format!("no volume has segment {segno}, block {first} and those after it");
        Err(self.inherited_lost(v, what))
    }

    /// Something in use is lost. Zeros would hide that.
    fn inherited_lost(&self, v: &TableView, what: String) -> io::Error {
        let (id, generation) = (self.own.keys.id(), v.generation);
        let what = format!("volume {id}, generation {generation}: {what}");
        io::Error::new(io::ErrorKind::InvalidData, what)
    }

    /// Where this device stored a segment that the table does not know. None:
    /// it did not. Ask only after the view was read: a plan goes when a newer
    /// one is there.
    fn new_place(&self, segno: u64) -> Option<Location> {
        let w = self.writes.lock().unwrap();
        let in_pack = w.packs.iter().find_map(|p| {
            let i = p.parts.binary_search_by_key(&segno, |s| s.segno).ok()?;
            // The commit gives the pack its number. Reads need only the name.
            Some(p.place(u64::MAX, &p.parts[i]))
        });
        in_pack.or_else(|| {
            let epoch = self.epoch as u32;
            w.stored.contains(&segno).then_some(Location::Own { epoch })
        })
    }

    /// What to call the object `key` in a message.
    pub(crate) fn object_name(&self, key: &str) -> String {
        object_name(self.bucket.as_ref(), key)
    }

    /// The error for an object that the store does not have.
    fn lost(&self, key: &str, block: Option<u64>) -> io::Error {
        missing(MissingObject {
            volume: self.own.keys.id().to_string().into(),
            object: self.object_name(key).into(),
            block,
        })
    }

    /// Create `key`, or find that an earlier request of this device did.
    fn create(&self, key: &str, obj: &[u8]) -> io::Result<()> {
        let first = match self.bucket.put_create(key, obj.to_vec()) {
            Ok(()) => return Ok(()),
            Err(CreateError::Exists) => None,
            Err(CreateError::Io(e)) => Some(e),
        };
        match self.bucket.get(key) {
            Ok(Some(existing)) if existing == obj => Ok(()),
            Ok(Some(_)) => Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{key}: another object already exists (epoch reused?)"),
            )),
            Ok(None) => Err(first.unwrap_or_else(|| {
                io::Error::other(format!("{key}: create refused but object missing"))
            })),
            Err(e) => Err(first.unwrap_or(e)),
        }
    }

    /// What is sealed and not stored yet, by object. Reads still find it in
    /// the write buffer, and writes to open segments go on meanwhile.
    fn uploads(&self) -> Vec<Upload> {
        let generation = self.view().generation;
        let mut w = self.writes.lock().unwrap();
        w.plan_packs(self.segment_blocks, self.epoch as u32, generation);
        let part = |segno: u64, offset: u64| {
            let data = Arc::clone(&w.sealed[&segno]);
            UploadPart {
                segno,
                offset,
                data,
            }
        };
        let mut packed = HashSet::new();
        let mut all = Vec::new();
        for p in &w.packs {
            packed.extend(p.parts.iter().map(|s| s.segno));
            // They leave the buffer together.
            if w.sealed.contains_key(&p.parts[0].segno) {
                all.push(Upload {
                    key: self.own.keys.pack(&p.name),
                    parts: p.parts.iter().map(|s| part(s.segno, s.offset)).collect(),
                });
            }
        }
        for &segno in w.sealed.keys().filter(|s| !packed.contains(s)) {
            all.push(Upload {
                key: self.own.keys.segment(self.epoch, segno),
                parts: vec![part(segno, 0)],
            });
        }
        all
    }

    /// Store one object; idempotent.
    fn upload(&self, u: &Upload) -> io::Result<()> {
        let bytes = u
            .parts
            .iter()
            .map(|p| p.data.len() * BLOCK_SIZE + TRAILER_LEN)
            .sum::<usize>()
            + index_bytes(u.parts.len()) as usize;
        let mut obj = Vec::with_capacity(bytes);
        let mut parts = Vec::with_capacity(u.parts.len());
        for p in &u.parts {
            let start = obj.len();
            p.data.iter().for_each(|b| obj.extend_from_slice(b));
            end_segment(p.segno, self.epoch, &mut obj, start);
            parts.push((p.segno, (obj.len() - start) as u32));
        }
        // A segment of its own needs no index.
        if parts.len() > 1 {
            obj.extend(encode_index(self.epoch, parts.into_iter()));
        }
        self.create(&u.key, &obj)
    }

    /// `u` is stored: move its segments from the write buffer to the cache.
    fn uploaded(&self, u: &Upload) {
        // The cache first: no reader may miss it in both.
        let cache = self.cache();
        for p in &u.parts {
            let key = self.own.cache_key(&u.key, p.offset);
            cache.insert(key, Cached::Bytes(Arc::clone(&p.data)));
        }
        // In one step with that: a reader finds it in the buffer, or finds
        // where it is stored.
        let mut w = self.writes.lock().unwrap();
        for p in &u.parts {
            // Not there: another `sync` stored it too, and was first.
            let first = w.sealed.remove(&p.segno).is_some();
            if first && u.parts.len() == 1 {
                w.stored.insert(p.segno);
            }
        }
    }

    /// Store new table pages; idempotent. After an error any of them may
    /// exist.
    pub(crate) fn upload_pages(&self, pages: &[NewPage]) -> io::Result<()> {
        for chunk in pages.chunks(UPLOAD_CONCURRENCY) {
            at_once(chunk, |p| self.create(&self.own.keys.page(&p.name), &p.raw))
                .into_iter()
                .collect::<io::Result<()>>()?;
        }
        Ok(())
    }

    /// Keep pages that were just stored, so that nobody has to get them.
    pub(crate) fn cache_pages(&self, pages: &[NewPage]) {
        for p in pages {
            let key = self.own.cache_key(&self.own.keys.page(&p.name), 0);
            self.cache().insert(key, Cached::Page(Arc::clone(&p.page)));
        }
    }

    /// The content of the segment of `blocks`, for a reader of those. None: it
    /// was never written.
    fn fetch(&self, blocks: &Range<u64>) -> io::Result<Option<Arc<Blocks>>> {
        let (segno, block) = (blocks.start / self.segment_blocks, blocks.start);
        let found = self.with_view(|v| {
            let Some((origin, at)) = self.location(v, blocks, true)? else {
                return Ok(None);
            };
            let epoch = match at {
                Location::Own { epoch } => Some(epoch as u64),
                Location::Pack { name, .. } => Some(name.epoch as u64),
            };
            let (object, key) = origin.segment_key(segno, &at);
            let found = self.cache().get_or_load(&key, || {
                let raw = match at {
                    Location::Pack { offset, len, .. } => {
                        self.bucket.get_range(&object, offset, len as u64)?
                    }
                    _ => self.bucket.get(&object)?,
                };
                let data = raw
                    .map(|raw| decode_blocks(&raw, segno, epoch))
                    .transpose()?;
                Ok(data.map(|d| Cached::Bytes(Arc::new(d))))
            })?;
            match found {
                Some(Cached::Bytes(data)) => Ok(Some(data)),
                // Made here and not in the download, which readers of other
                // blocks may share.
                None => Err(self.lost(&object, Some(block))),
                Some(Cached::Page(_)) => unreachable!("a segment has another key than a page"),
            }
        });
        found.map_err(|e| match missing_object(&e) {
            // A page on the way to the segment, or the manifest of a volume
            // that this is a branch of.
            Some(m) if m.block.is_none() => missing(MissingObject {
                volume: self.own.keys.id().to_string().into(),
                block: Some(block),
                ..m.clone()
            }),
            _ => e,
        })
    }

    /// Run `read` with the table of the last committed generation. What it
    /// does not find (`None`, or a missing object) may have been collected
    /// since that was replaced: then it runs again with the newer one. This is
    /// the only place where "not found" leads to a second look.
    fn with_view<T>(
        &self,
        read: impl Fn(&TableView) -> io::Result<Option<T>>,
    ) -> io::Result<Option<T>> {
        loop {
            let v = self.view();
            view_hook();
            let found = read(&v);
            let missing = match &found {
                Ok(found) => found.is_none(),
                Err(e) => missing_object(e).is_some(),
            };
            if !missing || self.view().generation == v.generation {
                return found;
            }
        }
    }

    /// The content of the segment of `blocks` if nothing has to be asked for it.
    fn cached(&self, blocks: &Range<u64>) -> io::Result<Option<Arc<Blocks>>> {
        let segno = blocks.start / self.segment_blocks;
        let v = self.view();
        let at = match self.location(&v, blocks, false) {
            Err(e) if e.get_ref().is_some_and(|e| e.is::<NotResident>()) => None,
            at => at?,
        };
        // A segment without a place may have one in a newer table: `with_view`
        // decides that.
        let Some((origin, at)) = at else {
            return Ok(None);
        };
        match self.cache().get(&origin.segment_key(segno, &at).1) {
            Some(Cached::Bytes(data)) => Ok(Some(data)),
            None => Ok(None),
            Some(Cached::Page(_)) => unreachable!("a segment has another key than a page"),
        }
    }

    /// Call `read(segno, offset, part)` for the part of `buf` in each segment.
    fn by_segment(
        &self,
        start: u64,
        buf: &mut [u8],
        mut read: impl FnMut(u64, usize, &mut [u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        assert!(buf.len() % BLOCK_SIZE == 0);
        let faults = self.faults.lock().unwrap();
        if faults.as_ref().is_some_and(|f| f.fail_reads) {
            return Err(io::Error::other("injected EIO on read"));
        }
        drop(faults);
        let (mut n, mut rest) = (start, buf);
        if let Some(more) = (rest.len() / BLOCK_SIZE).checked_sub(1) {
            self.check_range(n.saturating_add(more as u64))?;
        }
        while !rest.is_empty() {
            let segno = n / self.segment_blocks;
            let first = n % self.segment_blocks;
            let blocks = (self.segment_blocks - first).min((rest.len() / BLOCK_SIZE) as u64);
            let (part, later) = rest.split_at_mut(blocks as usize * BLOCK_SIZE);
            read(segno, first as usize * BLOCK_SIZE, part)?;
            (n, rest) = (n + blocks, later);
        }
        Ok(())
    }

    /// The blocks of a part that [`Self::by_segment`] gives.
    fn blocks_at(&self, segno: u64, off: usize, part: &[u8]) -> Range<u64> {
        let first = segno * self.segment_blocks + (off / BLOCK_SIZE) as u64;
        first..first + (part.len() / BLOCK_SIZE) as u64
    }

    /// Read from byte `off` of segment `segno` on if it is not uploaded yet.
    fn read_buffered(&self, segno: u64, off: usize, buf: &mut [u8]) -> bool {
        let w = self.writes.lock().unwrap();
        let found = w
            .open
            .get(&segno)
            .or_else(|| w.sealed.get(&segno).map(|b| &**b));
        if let Some(b) = found {
            b.copy_to(off / BLOCK_SIZE, buf);
        }
        found.is_some()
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

/// Called when a read has the table and did not use it yet, for a test that
/// lets a commit through there, and when a commit changed the table and not
/// yet the rest, for one that reads there.
#[cfg(not(test))]
fn view_hook() {}
#[cfg(test)]
use tests::view_hook;

/// The pages of the table of `origin`, for `dev`. Without `ask` only those that
/// are in memory.
struct Pages<'a> {
    dev: &'a SegmentDevice,
    origin: &'a Origin,
    ask: bool,
}

/// The error for a page that is not in memory, and for the table of another
/// volume that was not read yet.
#[derive(Debug)]
struct NotResident;

fn not_resident() -> io::Error {
    io::Error::other(NotResident)
}

impl fmt::Display for NotResident {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a page of the segment table must be fetched first")
    }
}

impl std::error::Error for NotResident {}

impl PageSource for Pages<'_> {
    fn page(&self, r: &PageRef) -> Result<Arc<Page>, segtable::TableError> {
        let (dev, origin) = (self.dev, self.origin);
        if let Some(page) = origin.recent.get(&r.name) {
            return Ok(page);
        }
        let (object, key) = origin.page_key(r);
        let found = match self.ask {
            true => dev.cache().get_or_load(&key, || {
                let raw = dev.bucket.get(&object)?;
                let page = raw.map(|raw| Page::decode(&raw, r)).transpose()?;
                Ok(page.map(|p| Cached::Page(Arc::new(p))))
            })?,
            false => dev.cache().get(&key),
        };
        match found {
            Some(Cached::Page(page)) => {
                origin.recent.insert(r.name, &page);
                Ok(page)
            }
            Some(Cached::Bytes(_)) => unreachable!("a page has another key than a segment"),
            None if self.ask => Err(dev.lost(&object, None).into()),
            None => Err(not_resident().into()),
        }
    }
}

/// A table page that a merge made.
pub(crate) struct NewPage {
    pub name: ObjectName,
    pub raw: Vec<u8>,
    pub page: Arc<Page>,
}

/// Run `f` on every item at the same time.
pub(crate) fn at_once<T: Sync, U: Send>(items: &[T], f: impl Fn(&T) -> U + Sync) -> Vec<U> {
    if let [one] = items {
        return vec![f(one)];
    }
    std::thread::scope(|s| {
        let f = &f;
        let handles: Vec<_> = items.iter().map(|i| s.spawn(move || f(i))).collect();
        let done = handles.into_iter().map(|h| h.join());
        done.map(|r| r.expect("a request thread panicked"))
            .collect()
    })
}

/// Those of the own table.
impl PageSource for SegmentDevice {
    fn page(&self, r: &PageRef) -> Result<Arc<Page>, segtable::TableError> {
        let (origin, ask) = (&self.own, true);
        Pages {
            dev: self,
            origin,
            ask,
        }
        .page(r)
    }

    /// Those that are not in the cache come side by side.
    fn pages(&self, refs: &[PageRef]) -> Result<Vec<Arc<Page>>, segtable::TableError> {
        let cache = self.cache();
        let mut found: Vec<Option<Arc<Page>>> = (refs.iter())
            .map(|r| match cache.get(&self.own.page_key(r).1) {
                Some(Cached::Page(page)) => Some(page),
                _ => None,
            })
            .collect();
        let missing: Vec<usize> = (0..refs.len()).filter(|&i| found[i].is_none()).collect();
        for chunk in missing.chunks(UPLOAD_CONCURRENCY) {
            for (&i, page) in chunk.iter().zip(at_once(chunk, |&i| self.page(&refs[i]))) {
                found[i] = Some(page?);
            }
        }
        Ok(found.into_iter().map(|p| p.expect("loaded")).collect())
    }
}

impl BlockDevice for SegmentDevice {
    fn block_count(&self) -> u64 {
        self.block_limit
    }

    fn read_block(&self, n: u64, buf: &mut Block) -> io::Result<()> {
        self.read_blocks(n, buf)
    }

    /// Asks the write buffer and the cache once for each segment, not for each
    /// block: the lock of the cache is shared by all volumes. The cache is
    /// asked for a page of the table only if [`RecentPages`] does not have it.
    fn read_blocks(&self, start: u64, buf: &mut [u8]) -> io::Result<()> {
        self.by_segment(start, buf, |segno, off, part| {
            if !self.read_buffered(segno, off, part) {
                match self.fetch(&self.blocks_at(segno, off, part))? {
                    Some(data) => data.copy_to(off / BLOCK_SIZE, part),
                    None => part.fill(0),
                }
            }
            Ok(())
        })
    }

    /// What is missing is never in the write buffer, so it is uploaded and
    /// stays as it is: the buffer is asked first, and `sync` puts a segment
    /// into the cache before it takes it out of there.
    fn read_cached(
        &self,
        start: u64,
        buf: &mut [u8],
        missing: &mut Vec<Range<u64>>,
    ) -> io::Result<()> {
        self.by_segment(start, buf, |segno, off, part| {
            if self.read_buffered(segno, off, part) {
                return Ok(());
            }
            let blocks = self.blocks_at(segno, off, part);
            match self.cached(&blocks)? {
                Some(data) => data.copy_to(off / BLOCK_SIZE, part),
                None => missing.push(blocks),
            }
            Ok(())
        })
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
        w.open.entry(segno).or_default().set(idx as usize, buf);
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
        let mut first_err = None;
        for chunk in self.uploads().chunks(UPLOAD_CONCURRENCY) {
            for (u, r) in chunk.iter().zip(at_once(chunk, |u| self.upload(u))) {
                match r {
                    Ok(()) => self.uploaded(u),
                    Err(e) => drop(first_err.get_or_insert(e)),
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

    fn committed_live(
        &self,
        visit: &mut dyn FnMut(u64, &[u64; 8]),
    ) -> io::Result<Option<Committed>> {
        let found = self.with_view(|v| {
            let mut live = Vec::new();
            let mut each = |segno, e: &segtable::Entry| live.push((segno, *e.live.words()));
            v.table.live_maps(self, &mut each)?;
            let committed = Committed {
                generation: v.generation,
                own_from: v.table.first_own() * self.segment_blocks,
                inherited: v.inherited,
            };
            Ok(Some((committed, live)))
        })?;
        Ok(found.map(|(committed, live)| {
            live.iter().for_each(|(segno, live)| visit(*segno, live));
            committed
        }))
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
    use std::cell::RefCell;
    use std::time::Duration;

    use churnfs_core::health::is_outage;

    use super::*;
    use crate::keys::test_id;
    use crate::segtable::testing::{at_epoch, in_cpack, merge, table, NoPages};
    use crate::segtable::{Change, Entry};
    use crate::{BucketOp, Fault, FaultBucket, MemObjectStore};

    type Hook = Box<dyn FnOnce()>;
    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    pub(super) fn view_hook() {
        if let Some(f) = HOOK.take() {
            f();
        }
    }

    const SB: u16 = 8; // small segments keep tests readable
    const UUID: [u8; 16] = [1; 16];

    fn blk(tag: u8) -> Block {
        let mut b = [0u8; BLOCK_SIZE];
        b[0] = tag;
        b[BLOCK_SIZE - 1] = tag ^ 0xff;
        b
    }

    fn setup() -> (Arc<MemObjectStore>, VolumeKeys, SegmentDevice) {
        let store = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
        let dev = device(store.clone(), &keys, 1, view(0, &[]));
        (store, keys, dev)
    }

    /// Full segments with their places, numbered from 0, in the list of the
    /// table of `generation`.
    fn view(generation: u64, places: &[Location]) -> TableView {
        let segments = (0..).zip(places).map(|(segno, at)| (segno, *at, SB, SB));
        TableView {
            generation,
            table: Arc::new(table(SB, &segments.collect::<Vec<_>>())),
            end: places.len() as u64,
            inherited: 0,
        }
    }

    /// `v` with all entries in a page, which is stored.
    fn paged(v: &TableView, store: &dyn Bucket, keys: &VolumeKeys) -> TableView {
        let merged = merge(&v.table, &NoPages, 1, v.generation);
        for (name, raw) in merged.pages {
            store.put_create(&keys.page(&name), raw).unwrap();
        }
        TableView {
            table: Arc::new(merged.root),
            ..*v
        }
    }

    /// Store `object`, a moved segment, as a pack, and return the place.
    fn move_to_pack(store: &dyn Bucket, keys: &VolumeKeys, object: Vec<u8>) -> Location {
        let at = in_cpack(0, 1, 1, object.len());
        store.put_create(&keys.location(0, &at), object).unwrap();
        at
    }

    /// A device of epoch `epoch` that writes after the segments of `view`.
    fn device(
        bucket: Arc<dyn Bucket>,
        keys: &VolumeKeys,
        epoch: u64,
        view: TableView,
    ) -> SegmentDevice {
        let first = view.end * SB as u64;
        SegmentDevice::new(bucket, keys.clone(), UUID, epoch, view, first, 1 << 40).unwrap()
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
        assert_eq!(decode_any(&sparse, 5, Some(9)).unwrap(), full);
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

    /// A file may have anything in it, also what ends a moved segment.
    #[test]
    fn data_like_a_trailer_is_data() {
        let mut block = blk(1);
        block[BLOCK_SIZE - 8..].copy_from_slice(&SPARSE_MAGIC.to_le_bytes());
        let raw = encode_segment(5, 1, &block);
        assert!(decode_any(&raw, 5, Some(1)).unwrap() == block);
        block[BLOCK_SIZE - 8..].copy_from_slice(&SEGMENT_MAGIC.to_le_bytes());
        for raw in [
            encode_segment(5, 1, &block),
            encode_sparse(5, 1, &block, &[0]),
        ] {
            assert!(decode_any(&raw, 5, Some(1)).unwrap() == block);
            assert!(decode_any(&raw, 5, Some(2)).is_err(), "another epoch");
        }
    }

    /// The end of a pack that is read always has the whole index, and one
    /// wrong byte is noticed.
    #[test]
    fn an_index_is_whole_or_refused() {
        for count in [1, 2, SEGMENTS_PER_PACK as u64] {
            let parts = (0..count).map(|i| (i << 33, 4096 + i as u32));
            let index = encode_index(3, parts.clone());
            assert_eq!(index.len() as u64, index_bytes(count as usize));
            let bytes: u64 = parts.clone().map(|p| p.1 as u64).sum();
            let len = bytes + index.len() as u64;
            let raw = [vec![9; bytes as usize], index].concat();
            let end = &raw[raw.len() - len.min(INDEX_READ) as usize..];
            let found = segments_of_pack(end, len, 3).unwrap();
            assert!(found.iter().map(|p| (p.segno, p.len)).eq(parts));
            assert_eq!(found.last().unwrap().end(), bytes);
            let step = if count > 2 { 97 } else { 1 };
            for i in (bytes as usize..raw.len()).step_by(step) {
                let mut bad = raw[raw.len() - end.len()..].to_vec();
                let at = i - (raw.len() - end.len());
                bad[at] ^= 1 << (i % 8);
                assert!(segments_of_pack(&bad, len, 3).is_err(), "byte {i}");
            }
        }
    }

    /// What is in a pack can be told from the object alone.
    #[test]
    fn a_pack_says_what_is_in_it() {
        let payload: Vec<u8> = (0..9).flat_map(blk).collect();
        let objects = [
            (7, encode_segment(7, 1, &payload)),
            (3, encode_sparse(3, 1, &payload, &[0, 8])),
            (9, encode_sparse(9, 1, &payload, &[])),
            (1 << 40, encode_sparse(1 << 40, 1, &[], &[])),
            (4, encode_segment(4, 1, &blk(2))),
        ];
        let mut raw: Vec<u8> = objects.iter().flat_map(|o| o.1.clone()).collect();
        let segments = raw.len() as u64;
        raw.extend(encode_index(
            1,
            objects.iter().map(|o| (o.0, o.1.len() as u32)),
        ));
        let len = raw.len() as u64;
        let parts = segments_of_pack(&raw[segments as usize..], len, 1).unwrap();
        assert_eq!(segments_of_pack(&raw, len, 1).unwrap(), parts);
        let mut offset = 0;
        for (p, (segno, object)) in parts.iter().zip(&objects) {
            let len = object.len() as u32;
            let (segno, want) = (*segno, offset);
            assert_eq!(
                *p,
                PackPart {
                    segno,
                    offset: want,
                    len
                }
            );
            offset += len as u64;
        }
        assert_eq!((parts.len(), offset), (5, segments));
        for bad in [&raw[1..], &raw[..raw.len() - 1], &[1; 20], &[1; 200]] {
            segments_of_pack(bad, bad.len() as u64, 1).unwrap_err();
        }
        // As it is at the end of another object.
        segments_of_pack(&raw, len, 2).unwrap_err();
        for other in [0, len - 1, len + 1] {
            segments_of_pack(&raw[segments as usize..], other, 1).unwrap_err();
        }

        let (data, held) = decode_held(&objects[0].1, 7, 1).unwrap();
        assert!(data == payload && held == Live::first(9));
        let (data, held) = decode_held(&objects[1].1, 3, 1).unwrap();
        assert!(held.blocks().eq([0, 8]) && data[8 * BLOCK_SIZE..] == blk(8));
        decode_held(&objects[1].1, 3, 2).unwrap_err();
        decode_held(&objects[1].1, 7, 1).unwrap_err();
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

    /// The table `v` with the segments of `plans` and those that have an
    /// object of their own, as the commit after it makes it.
    fn committed(v: &TableView, plans: &[PackPlan], end: u64) -> TableView {
        let mut table = TableRoot::clone(&v.table);
        let mut places = BTreeMap::new();
        for p in plans {
            let (no, name, len) = (table.next_pack(), p.name, p.bytes());
            table.record(Change::Pack { no, name, len }).unwrap();
            places.extend(p.parts.iter().map(|s| (s.segno, p.place(no, s))));
        }
        for segno in v.end..end {
            let entry = Entry {
                held: SB,
                live: Live::first(SB),
                at: places.get(&segno).copied().unwrap_or(at_epoch(1)),
                dead: None,
            };
            table.record(Change::Add { segno, entry }).unwrap();
        }
        TableView {
            generation: v.generation + 1,
            table: Arc::new(table),
            end,
            inherited: 0,
        }
    }

    /// Write `blocks` blocks of segment `segno`.
    fn fill(dev: &SegmentDevice, segno: u64, blocks: u64) {
        for i in 0..blocks {
            let n = segno * SB as u64 + i;
            dev.write_block(n, &blk(n as u8)).unwrap();
        }
    }

    fn pack_name(gen: u64, n: u32) -> ObjectName {
        ObjectName { epoch: 1, gen, n }
    }

    #[test]
    fn short_segments_go_into_packs() {
        let store = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
        // Before there is a manifest, all have their own objects.
        let dev = device(store.clone(), &keys, 1, view(0, &[]));
        (0..2).for_each(|segno| fill(&dev, segno, 1));
        dev.seal_below(16).unwrap();
        dev.sync().unwrap();
        assert_eq!(
            store.object_keys(),
            [keys.segment(1, 0), keys.segment(1, 1)]
        );

        // Full segments stay alone, and a pack has at most the blocks of one.
        // Each of the others goes where there is room first.
        let blocks = [7, 8, 3, 4, 1, 1, 5];
        let first = view(4, &[at_epoch(1); 2]);
        let dev = device(store.clone(), &keys, 1, first.clone());
        (2..9)
            .zip(blocks)
            .for_each(|(segno, n)| fill(&dev, segno, n));
        dev.seal_below(9 * 8).unwrap();
        dev.sync().unwrap();
        let (one, two) = (pack_name(5, 0), pack_name(5, 1));
        let packs = [keys.pack(&one), keys.pack(&two)];
        let alone = [0, 1, 3, 8].map(|segno| keys.segment(1, segno));
        assert_eq!(store.object_keys(), [&packs[..], &alone[..]].concat());

        let plans = dev.packs_for(2..9);
        let parts = |p: &PackPlan| p.parts.iter().map(|s| s.segno).collect::<Vec<_>>();
        assert_eq!(plans.iter().map(|p| p.name).collect::<Vec<_>>(), [one, two]);
        assert_eq!(
            [parts(&plans[0]), parts(&plans[1])],
            [vec![2, 6], vec![4, 5, 7]]
        );
        assert_eq!(dev.packs_for(9..50), []);
        for (key, plan) in packs.iter().zip(&plans) {
            let raw = Bucket::get(store.as_ref(), key).unwrap().unwrap();
            assert_eq!(raw.len() as u64, plan.bytes());
            assert_eq!(segments_of_pack(&raw, plan.bytes(), 1).unwrap(), plan.parts);
            // Each segment in a pack is a whole object.
            for p in &plan.parts {
                let part = &raw[p.offset as usize..][..p.len as usize];
                let data = decode_segment(part, p.segno, Some(1)).unwrap();
                let want = blocks[p.segno as usize - 2] as usize;
                assert_eq!(data.len(), want * BLOCK_SIZE);
            }
        }
        // Before and after the commit, with and without a cache.
        for cap in [100, 0] {
            dev.set_cache_segments(cap);
            (16..9 * 8).for_each(|n| {
                let want = if n % 8 < blocks[n as usize / 8 - 2] {
                    blk(n as u8)
                } else {
                    [0; BLOCK_SIZE]
                };
                assert_eq!(read(&dev, n), want, "block {n}");
            });
        }
        let next = committed(&first, &plans, 9);
        dev.set_table(next.clone());
        assert_eq!(dev.packs_for(0..50), []);
        let reader = device(store.clone(), &keys, 2, next);
        for dev in [&dev, &reader] {
            (16..23).for_each(|n| assert_eq!(read(dev, n), blk(n as u8), "block {n}"));
            assert_eq!(read(dev, 7 * 8), blk(7 * 8));
        }

        // The numbers of a later commit go on, with the next generation.
        fill(&dev, 9, 1);
        fill(&dev, 10, 1);
        dev.seal_below(11 * 8).unwrap();
        dev.sync().unwrap();
        assert!(store.object_keys().contains(&keys.pack(&pack_name(6, 2))));
    }

    /// What is sealed after the first try has objects of its own.
    #[test]
    fn a_retry_keeps_the_plan() {
        let store = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
        let net = Arc::new(FaultBucket::new(store.clone()));
        let dev = device(net.clone(), &keys, 1, view(1, &[]));
        dev.set_cache_segments(0);
        (0..2).for_each(|segno| fill(&dev, segno, 2));
        dev.seal_below(16).unwrap();
        net.fail_nth(BucketOp::PutCreate, "/pack/", 1, Fault::Before);
        dev.sync().unwrap_err();
        assert_eq!(dev.pending_uploads(), 2);
        let plans = dev.packs_for(0..2);
        fill(&dev, 2, 2);
        dev.seal_below(24).unwrap();
        // The pack is stored, and nobody hears of it.
        net.fail_nth(BucketOp::PutCreate, "/pack/", 1, Fault::After);
        net.fail_nth(BucketOp::Get, "/pack/", 1, Fault::Before);
        dev.sync().unwrap_err();
        assert_eq!(dev.pending_uploads(), 2, "the pack");
        dev.sync().unwrap();
        assert_eq!(dev.pending_uploads(), 0);
        assert_eq!(dev.packs_for(0..3), plans);
        let want = [keys.pack(&pack_name(2, 0)), keys.segment(1, 2)];
        assert_eq!(store.object_keys(), want);
        for n in [0, 1, 8, 9, 16, 17] {
            assert_eq!(read(&dev, n), blk(n as u8), "block {n}");
        }
    }

    /// A read that comes while a commit takes its packs from the plans to the
    /// table finds them in one of both.
    #[test]
    fn a_read_while_a_pack_is_committed() {
        let store = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
        let first = view(1, &[]);
        let dev = Arc::new(device(store.clone(), &keys, 1, first.clone()));
        dev.set_cache_segments(0);
        (0..2).for_each(|segno| fill(&dev, segno, 2));
        dev.seal_below(16).unwrap();
        dev.sync().unwrap();
        let next = committed(&first, &dev.packs_for(0..2), 2);
        // Between both steps of the commit.
        let at = Arc::clone(&dev);
        HOOK.set(Some(Box::new(move || {
            assert_eq!(read(&at, 9), blk(9));
            assert_eq!(read(&at, 1), blk(1));
        })));
        dev.set_table(next.clone());
        assert!(HOOK.take().is_none(), "nobody read");

        // A read with the old table, while the whole commit goes by.
        (2..4).for_each(|segno| fill(&dev, segno, 2));
        dev.seal_below(32).unwrap();
        dev.sync().unwrap();
        let newest = committed(&next, &dev.packs_for(2..4), 4);
        let at = Arc::clone(&dev);
        HOOK.set(Some(Box::new(move || at.set_table(newest))));
        assert_eq!(read(&dev, 25), blk(25));
        assert_eq!(dev.packs_for(0..4), []);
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
        let dev2 = device(store.clone(), &keys, 2, view(1, &[at_epoch(1); 2]));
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
        let known = view(1, &[at_epoch(1); 2]);
        let cold = device(store.clone(), &keys, 1, known.clone());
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

        let nocache = device(store.clone(), &keys, 1, known);
        nocache.set_cache_segments(0);
        let before = store.read_count();
        read(&nocache, 0);
        read(&nocache, 1);
        assert_eq!(store.read_count() - before, 2);
    }

    /// Runs of blocks read as single blocks do, whatever they touch: segments
    /// in the store, one with fewer blocks, a missing one and buffered ones.
    #[test]
    fn a_run_of_blocks_is_one_read_of_each_segment() {
        let (_, _, dev) = setup();
        // Segment 1 ends after 3 blocks, 2 has none, 3 waits for its upload.
        let written = (0..11).chain(24..30).chain(33..36);
        for n in written {
            dev.write_block(n, &blk(n as u8 + 1)).unwrap();
        }
        dev.seal_below(16).unwrap();
        dev.sync().unwrap();
        dev.seal_below(32).unwrap();
        let single: Vec<Block> = (0..48).map(|n| read(&dev, n)).collect();
        assert_eq!(single[10], blk(11));
        assert_eq!(single[11], [0; BLOCK_SIZE]);
        assert_eq!(single[29], blk(30));
        for start in 0..48 {
            for end in start..=48 {
                let mut run = vec![0xAA; (end - start) * BLOCK_SIZE];
                dev.read_blocks(start as u64, &mut run).unwrap();
                assert!(run == single[start..end].concat(), "{start}..{end}");
            }
        }

        let hits = || dev.cache().stats().hits;
        let before = hits();
        dev.read_blocks(0, &mut [0; 8 * BLOCK_SIZE]).unwrap();
        assert_eq!(hits() - before, 1);
        dev.read_blocks(6, &mut [0; 4 * BLOCK_SIZE]).unwrap();
        assert_eq!(hits() - before, 3);

        let mut two = [0; 2 * BLOCK_SIZE];
        dev.read_blocks((1 << 40) - 2, &mut two).unwrap();
        dev.read_blocks((1 << 40) - 1, &mut two).unwrap_err();
        dev.read_blocks(u64::MAX, &mut two).unwrap_err();
    }

    /// The same through the filesystem, as a READ of 1 MiB does it.
    #[test]
    fn a_large_read_asks_the_cache_rarely() {
        let store = Arc::new(MemObjectStore::new());
        let (mut fs, sink) = crate::create_volume(store, "r", test_id("v"), "n", 1 << 16).unwrap();
        let root = churnfs_core::engine::ROOT_INO;
        let ino = fs.create(root, b"f", 0o644, 0, 0).unwrap();
        let data = vec![7; 1 << 20];
        fs.write(ino, 0, &data).unwrap();
        fs.commit().unwrap();
        let hits = || sink.device().cache().stats().hits;
        let before = hits();
        assert!(fs.read(ino, 0, data.len()).unwrap() == data);
        let n = hits() - before;
        // One for the data, and a few for tree nodes.
        assert!((1..16).contains(&n), "{n} for 256 blocks");
    }

    /// `segments` uploaded segments (block `n` holds `blk(n)`), and a device
    /// that has read none of them, over a store that counts.
    fn uploaded(segments: u64) -> (Arc<MemObjectStore>, Arc<FaultBucket>, SegmentDevice) {
        let (store, keys, dev) = setup();
        let end = segments * SB as u64;
        for n in 0..end {
            dev.write_block(n, &blk(n as u8)).unwrap();
        }
        dev.seal_below(end).unwrap();
        dev.sync().unwrap();
        let bucket = Arc::new(FaultBucket::new(store.clone()));
        let known = view(1, &vec![at_epoch(1); segments as usize]);
        let cold = device(bucket.clone(), &keys, 1, known);
        (store, bucket, cold)
    }

    /// Reads block `n` from 16 threads at once.
    fn read_by_16(dev: &SegmentDevice, n: u64) -> Vec<io::Result<Block>> {
        std::thread::scope(|s| {
            let readers: Vec<_> = (0..16)
                .map(|_| {
                    s.spawn(|| {
                        let mut b = [0u8; BLOCK_SIZE];
                        dev.read_block(n, &mut b).map(|()| b)
                    })
                })
                .collect();
            readers.into_iter().map(|r| r.join().unwrap()).collect()
        })
    }

    #[test]
    fn concurrent_misses_share_one_download() {
        let (_, bucket, dev) = uploaded(1);
        bucket.set_delay(BucketOp::Get, Duration::from_millis(500));
        for r in read_by_16(&dev, 3) {
            assert_eq!(r.unwrap(), blk(3));
        }
        assert_eq!(bucket.calls(BucketOp::Get), 1);
    }

    #[test]
    fn concurrent_misses_share_a_failed_download() {
        let (_, bucket, dev) = uploaded(1);
        bucket.set_delay(BucketOp::Get, Duration::from_millis(500));
        bucket.set_down(true);
        for r in read_by_16(&dev, 3) {
            assert_eq!(r.unwrap_err().to_string(), "injected outage");
        }
        assert_eq!(bucket.calls(BucketOp::Get), 1);
        bucket.heal();
        assert_eq!(read(&dev, 3), blk(3), "the failure is not remembered");
        assert_eq!(bucket.calls(BucketOp::Get), 2);
    }

    #[test]
    fn a_new_table_keeps_what_did_not_move() {
        let (store, bucket, dev) = uploaded(3);
        for n in [0, 8, 16] {
            read(&dev, n);
        }
        assert_eq!(bucket.calls(BucketOp::Get), 3);
        let moved = encode_sparse(1, 1, &blk(0x55), &[0]);
        let to = move_to_pack(store.as_ref(), &dev.own.keys, moved);
        dev.set_table(view(2, &[at_epoch(1), to, at_epoch(1)]));
        assert_eq!((read(&dev, 0), read(&dev, 16)), (blk(0), blk(16)));
        assert_eq!(bucket.calls(BucketOp::SegmentRead), 3);
        assert_eq!(read(&dev, 8), blk(0x55));
        assert_eq!(bucket.calls(BucketOp::SegmentRead), 4);
    }

    /// Compaction and garbage collection overtake a download.
    #[test]
    fn a_segment_that_moves_during_its_download_is_found() {
        let (store, bucket, dev) = uploaded(1);
        let old = dev.own.keys.segment(1, 0);
        bucket.set_delay(BucketOp::Get, Duration::from_millis(500));
        let got = std::thread::scope(|s| {
            let reader = s.spawn(|| read(&dev, 3));
            while bucket.calls(BucketOp::Get) == 0 {
                std::thread::yield_now();
            }
            let payload: Vec<u8> = (0..4).flat_map(blk).collect();
            let moved = encode_sparse(0, 1, &payload, &[3]);
            let to = move_to_pack(store.as_ref(), &dev.own.keys, moved);
            dev.set_table(view(2, &[to]));
            store.delete(&old).unwrap();
            reader.join().unwrap()
        });
        assert_eq!(got, blk(3));
    }

    /// `n` uploaded segments with their entries in a page, and a device that
    /// has read nothing.
    fn uploaded_paged(n: u64) -> (Arc<MemObjectStore>, Arc<FaultBucket>, SegmentDevice, String) {
        let (store, bucket, dev) = uploaded(n);
        let v = paged(&dev.view(), store.as_ref(), &dev.own.keys);
        let page = dev
            .own
            .keys
            .page(&v.table.tree(segtable::Kind::Segments).root.unwrap().name);
        dev.set_table(v);
        (store, bucket, dev, page)
    }

    /// What is missing for a read of `n` blocks from `start` on.
    fn missing(dev: &SegmentDevice, start: u64, n: usize) -> (Vec<u8>, Vec<Range<u64>>) {
        let (mut buf, mut missing) = (vec![0xEE; n * BLOCK_SIZE], Vec::new());
        dev.read_cached(start, &mut buf, &mut missing).unwrap();
        (buf, missing)
    }

    #[test]
    fn read_cached_asks_nobody() {
        let (store, bucket, dev, _) = uploaded_paged(3);
        let gets = || bucket.calls(BucketOp::Get);
        // Not even for the page of the table.
        assert_eq!(missing(&dev, 6, 12).1, [6..8, 8..16, 16..18]);
        assert_eq!(gets(), 0);
        // Only what is missing, also if the rest is there.
        assert_eq!(read(&dev, 9), blk(9));
        let before = gets();
        let (buf, runs) = missing(&dev, 6, 12);
        assert_eq!(runs, [6..8, 16..18]);
        assert_eq!(buf[2 * BLOCK_SIZE..3 * BLOCK_SIZE], blk(8));
        // The write buffer can still change, so it is never missing.
        let open = 3 * SB as u64;
        dev.write_block(open, &blk(77)).unwrap();
        let (buf, runs) = missing(&dev, open - 1, 2);
        assert_eq!(runs, [open - 1..open]);
        assert_eq!(buf[BLOCK_SIZE..], blk(77));
        // The same errors as from a read.
        let past = dev.read_cached(1 << 40, &mut [0; BLOCK_SIZE], &mut Vec::new());
        let same = dev.read_block(1 << 40, &mut [0; BLOCK_SIZE]);
        let (past, same) = (past.unwrap_err(), same.unwrap_err());
        assert_eq!(past.to_string(), same.to_string());
        let mut faults = FaultInjector::default();
        faults.fail_reads = true;
        dev.set_faults(faults);
        let eio = dev.read_cached(9, &mut [0; BLOCK_SIZE], &mut Vec::new());
        assert!(eio.unwrap_err().to_string().contains("injected"));
        dev.set_faults(FaultInjector::default());
        assert_eq!(gets(), before);

        // Compacted and collected after it was missed: the read that follows
        // goes to the new place.
        let payload: Vec<u8> = (0..4).flat_map(blk).collect();
        let moved = encode_sparse(0, 1, &payload, &[3]);
        let to = move_to_pack(store.as_ref(), &dev.own.keys, moved);
        dev.set_table(view(2, &[to, at_epoch(1), at_epoch(1)]));
        store.delete(&dev.own.keys.segment(1, 0)).unwrap();
        assert_eq!(missing(&dev, 3, 1).1, [3..4]);
        assert_eq!(read(&dev, 3), blk(3));
        assert_eq!(missing(&dev, 3, 1), (blk(3).to_vec(), vec![]));
    }

    /// What the error says about `object`.
    fn gone(object: &str, block: Option<u64>) -> MissingObject {
        MissingObject {
            volume: test_id("v").to_string().into(),
            object: object.into(),
            block,
        }
    }

    fn lost(dev: &SegmentDevice, n: u64) -> MissingObject {
        let e = dev.read_block(n, &mut [0; BLOCK_SIZE]).unwrap_err();
        assert!(!is_outage(&e), "{e}");
        missing_object(&e).expect("the object is missing").clone()
    }

    #[test]
    fn a_missing_segment_is_an_error_not_zeros() {
        let (store, bucket, dev) = uploaded(3);
        let key = dev.own.keys.segment(1, 1);
        store.delete(&key).unwrap();
        assert_eq!(lost(&dev, 9), gone(&key, Some(9)));
        // Of a run, the first block in that segment.
        let e = dev.read_blocks(6, &mut [0; 12 * BLOCK_SIZE]).unwrap_err();
        assert_eq!(
            e.to_string(),
            format!(
                "volume {}: {key} is missing, block 8 needs it",
                test_id("v")
            )
        );
        assert_eq!((read(&dev, 7), read(&dev, 16)), (blk(7), blk(16)));

        // It is asked for each time, and nobody has to open the volume again
        // once it is back.
        let before = bucket.calls(BucketOp::Get);
        assert_eq!(lost(&dev, 15), gone(&key, Some(15)));
        assert_eq!(bucket.calls(BucketOp::Get), before + 1);
        let payload: Vec<u8> = (8..16).flat_map(blk).collect();
        store
            .put_create(&key, encode_segment(1, 1, &payload))
            .unwrap();
        assert_eq!(read(&dev, 9), blk(9));
    }

    /// All segments in it are gone, before and after the commit.
    #[test]
    fn a_missing_pack_is_an_error_not_zeros() {
        let store = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
        let first = view(1, &[]);
        let dev = device(store.clone(), &keys, 1, first.clone());
        dev.set_cache_segments(0);
        (0..3).for_each(|segno| fill(&dev, segno, 2));
        dev.seal_below(24).unwrap();
        dev.sync().unwrap();
        let plans = dev.packs_for(0..3);
        let key = keys.pack(&plans[0].name);
        store.delete(&key).unwrap();
        let all_gone = || {
            for n in [0, 9, 17] {
                assert_eq!(lost(&dev, n), gone(&key, Some(n)));
            }
        };
        all_gone();
        dev.set_table(committed(&first, &plans, 3));
        all_gone();
    }

    /// The same for an object of one segment.
    #[test]
    fn an_uploaded_segment_that_is_lost_before_its_commit_is_an_error() {
        let (store, keys, dev) = setup();
        dev.set_cache_segments(0);
        fill(&dev, 0, 8);
        dev.seal_below(8).unwrap();
        dev.sync().unwrap();
        assert_eq!(read(&dev, 3), blk(3));
        store.delete(&keys.segment(1, 0)).unwrap();
        assert_eq!(lost(&dev, 3), gone(&keys.segment(1, 0), Some(3)));
    }

    #[test]
    fn a_hole_still_reads_as_zeros() {
        let store = Arc::new(MemObjectStore::new());
        let bucket = Arc::new(FaultBucket::new(store.clone()));
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
        let dev = device(bucket.clone(), &keys, 1, view(1, &[]));
        dev.set_cache_segments(0);
        fill(&dev, 0, 2);
        fill(&dev, 2, 8);
        dev.seal_below(24).unwrap();
        dev.sync().unwrap();
        let zeros = |dev: &SegmentDevice, n| assert!(read(dev, n) == [0; BLOCK_SIZE], "block {n}");
        // Not written: in a segment that has others, and in one without an
        // object, which nobody asks for.
        zeros(&dev, 5);
        let before = bucket.calls(BucketOp::SegmentRead);
        (8..16).chain(24..40).for_each(|n| zeros(&dev, n));
        assert_eq!(bucket.calls(BucketOp::SegmentRead), before);

        // The same once the table knows them.
        let mut table = TableRoot::new(SB, 0);
        for (segno, blocks) in [(0, 2), (2, 8)] {
            let entry = Entry {
                held: blocks,
                live: Live::first(blocks),
                at: at_epoch(1),
                dead: None,
            };
            table.record(Change::Add { segno, entry }).unwrap();
        }
        let known = TableView {
            generation: 2,
            table: Arc::new(table),
            end: 3,
            inherited: 0,
        };
        dev.set_table(known.clone());
        let reader = device(bucket.clone(), &keys, 2, known);
        for dev in [&dev, &reader] {
            zeros(dev, 5);
            let before = bucket.calls(BucketOp::SegmentRead);
            (8..16).chain(24..40).for_each(|n| zeros(dev, n));
            assert_eq!(bucket.calls(BucketOp::SegmentRead), before);
            assert_eq!((read(dev, 1), read(dev, 17)), (blk(1), blk(17)));
        }
    }

    /// What a commit takes from the list of stored segments is in the table
    /// before. A read must never miss it in both, or it would return zeros.
    #[test]
    fn a_read_while_a_segment_is_committed() {
        let store = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
        let first = view(1, &[]);
        let dev = Arc::new(device(store.clone(), &keys, 1, first.clone()));
        dev.set_cache_segments(0);
        fill(&dev, 0, 8);
        dev.seal_below(8).unwrap();
        dev.sync().unwrap();
        let next = committed(&first, &[], 1);
        // Between both steps of the commit.
        let at = Arc::clone(&dev);
        HOOK.set(Some(Box::new(move || assert_eq!(read(&at, 3), blk(3)))));
        dev.set_table(next.clone());
        assert!(HOOK.take().is_none(), "nobody read");
        assert!(dev.writes.lock().unwrap().stored.is_empty());

        // A read with the old table, while the whole commit goes by.
        fill(&dev, 1, 8);
        dev.seal_below(16).unwrap();
        dev.sync().unwrap();
        let newest = committed(&next, &[], 2);
        let at = Arc::clone(&dev);
        HOOK.set(Some(Box::new(move || at.set_table(newest))));
        assert_eq!(read(&dev, 11), blk(11));
    }

    /// Readers that wait for the same download get an error each, with the
    /// block that they want.
    #[test]
    fn readers_of_a_missing_segment_each_name_their_block() {
        let (store, bucket, dev) = uploaded(1);
        let key = dev.own.keys.segment(1, 0);
        store.delete(&key).unwrap();
        bucket.set_delay(BucketOp::Get, Duration::from_millis(300));
        std::thread::scope(|s| {
            for n in 0..8 {
                let (dev, key) = (&dev, &key);
                s.spawn(move || assert_eq!(lost(dev, n), gone(key, Some(n))));
            }
        });
    }

    /// Zeros would look like a file with holes, and a commit would store
    /// them.
    #[test]
    fn a_missing_page_is_an_error_not_zeros() {
        let (store, _, dev, page) = uploaded_paged(2);
        let raw = Bucket::get(store.as_ref(), &page).unwrap().unwrap();
        store.delete(&page).unwrap();
        let mut b = [0; BLOCK_SIZE];
        let e = dev.read_block(3, &mut b).unwrap_err();
        assert!(e.to_string().contains(&page), "{e}");
        assert_eq!(missing_object(&e), Some(&gone(&page, Some(3))));
        assert!(!is_outage(&e));
        let e = dev.committed_live(&mut |_, _| panic!("visited"));
        let e = e.unwrap_err();
        assert_eq!(missing_object(&e), Some(&gone(&page, None)));
        // A damaged one is not a missing one.
        let mut bad = raw.clone();
        bad[20] ^= 1;
        store.put_create(&page, bad).unwrap();
        let e = dev.read_block(3, &mut b).unwrap_err();
        assert!(missing_object(&e).is_none(), "{e}");
        store.overwrite_for_test(&page, raw);
        assert_eq!(read(&dev, 3), blk(3), "no failure is remembered");
        let mut seen = Vec::new();
        let gen = dev.committed_live(&mut |segno, live| seen.push((segno, live[0])));
        assert_eq!(
            (gen.unwrap().map(|c| c.generation), seen),
            (Some(1), vec![(0, 0xff), (1, 0xff)])
        );
    }

    /// Commits and the collector overtake a reader that has the table of an
    /// older generation.
    #[test]
    fn a_page_deleted_under_an_old_view_is_retried() {
        let (store, bucket, dev, page) = uploaded_paged(2);
        bucket.set_delay(BucketOp::Get, Duration::from_millis(300));
        let got = std::thread::scope(|s| {
            let reader = s.spawn(|| read(&dev, 3));
            while bucket.calls(BucketOp::Get) == 0 {
                std::thread::yield_now();
            }
            let newer = view(2, &[at_epoch(1); 2]);
            dev.set_table(paged(&newer, store.as_ref(), &dev.own.keys));
            store.delete(&page).unwrap();
            reader.join().unwrap()
        });
        assert_eq!(got, blk(3));
        // Twice the page, once the segment.
        assert_eq!(bucket.calls(BucketOp::Get), 3);
    }

    #[test]
    fn an_outage_while_a_page_is_read() {
        let (_, bucket, dev, _) = uploaded_paged(1);
        bucket.set_down(true);
        let mut b = [0; BLOCK_SIZE];
        let e = dev.read_block(3, &mut b).unwrap_err();
        assert!(is_outage(&e), "{e:?}");
        assert!(missing_object(&e).is_none());
        bucket.heal();
        bucket.fail_nth(BucketOp::Get, "/page/", 1, Fault::After);
        dev.read_block(3, &mut b).unwrap_err();
        assert_eq!(read(&dev, 3), blk(3), "the failure is not remembered");
    }

    #[test]
    fn waiting_readers_load_a_page_once() {
        let (_, bucket, dev, _) = uploaded_paged(1);
        bucket.set_delay(BucketOp::Get, Duration::from_millis(300));
        for r in read_by_16(&dev, 3) {
            assert_eq!(r.unwrap(), blk(3));
        }
        assert_eq!(bucket.calls(BucketOp::Get), 2, "the page and the segment");
    }

    #[test]
    fn pages_and_data_share_one_budget() {
        let (_, bucket, dev, _) = uploaded_paged(4);
        let cache = SegmentCache::new(1 << 20);
        dev.set_cache(Arc::clone(&cache));
        read(&dev, 0);
        let both = cache.stats().bytes;
        let data = (SB as usize * BLOCK_SIZE) as u64 + ENTRY_COST;
        assert!(
            both > data + ENTRY_COST + 4 * 64,
            "{both}: no room for the page"
        );
        // Room for the page and one segment: each new segment may push the
        // page out, since the cache does not see every use of it. There is
        // never more than the budget.
        let cache = SegmentCache::new(both);
        dev.set_cache(Arc::clone(&cache));
        let before = bucket.calls(BucketOp::Get);
        for n in [0, 8, 16, 24] {
            assert_eq!(read(&dev, n), blk(n as u8));
            assert!(cache.stats().bytes <= both);
        }
        let gets = bucket.calls(BucketOp::Get) - before;
        assert!((5..=8).contains(&gets), "{gets}: 4 segments, and the page");
    }

    /// The lock of the cache is shared by all volumes, so a read should not
    /// take it again for each page on its way.
    #[test]
    fn cached_reads_ask_the_cache_for_no_page() {
        let (_store, bucket, dev, page) = uploaded_paged(2);
        read(&dev, 3);
        let hits = || dev.cache().stats().hits;
        let before = hits();
        for i in 0..1000 {
            assert_eq!(read(&dev, i % 16), blk((i % 16) as u8));
        }
        let pages = hits() - before - 999;
        assert!((1..=1000 / RECENT_USES as u64).contains(&pages), "{pages}");
        assert_eq!(bucket.calls(BucketOp::Get), 3);

        // The cache owns the pages: it can give one up.
        let name = dev.view().table.tree(segtable::Kind::Segments).root;
        let name = name.unwrap().name;
        assert_eq!(dev.own.keys.page(&name), page);
        assert!(dev.own.recent.get(&name).is_some());
        dev.set_cache_segments(0);
        assert!(dev.own.recent.get(&name).is_none());
    }

    #[test]
    fn recent_pages_are_few() {
        let recent = RecentPages::default();
        let (_store, _, dev, _) = uploaded_paged(2);
        let root = dev
            .view()
            .table
            .tree(segtable::Kind::Segments)
            .root
            .unwrap();
        let page = dev.page(&root).unwrap();
        for n in 0..3 * RECENT_PAGES as u32 {
            let name = ObjectName { n, ..root.name };
            recent.insert(name, &page);
            assert!(recent.get(&name).is_some());
            assert!(recent.0.read().unwrap().len() <= RECENT_PAGES);
        }
    }

    /// Two stores with the same keys. In one bucket each uuid has its own.
    #[test]
    fn volumes_with_equal_keys_do_not_mix_in_a_shared_cache() {
        let cache = SegmentCache::new(1 << 20);
        for (uuid, tag) in [([1; 16], 1), ([2; 16], 2)] {
            let store = Arc::new(MemObjectStore::new());
            let keys = VolumeKeys::new("r", test_id("v")).unwrap();
            let open = |first: &[Location]| {
                let mut dev = device(store.clone(), &keys, 1, view(0, first));
                dev.own.volume = uuid;
                dev.set_cache(Arc::clone(&cache));
                dev
            };
            let dev = open(&[]);
            dev.write_block(0, &blk(tag)).unwrap();
            dev.seal_below(8).unwrap();
            dev.sync().unwrap();
            assert_eq!(read(&dev, 0), blk(tag));
            drop(dev);
            // Closed and opened again, it finds its segment in the cache.
            let before = store.read_count();
            assert_eq!(read(&open(&[at_epoch(1)]), 0), blk(tag));
            assert_eq!(store.read_count(), before);
        }
        assert_eq!(cache.stats().hits, 4);
    }

    #[test]
    fn devices_share_one_budget() {
        let one = private_cache(1, SB as u64).stats().budget;
        let cache = SegmentCache::new(3 * one);
        let (_, a_gets, a) = uploaded(4);
        let (_, b_gets, mut b) = uploaded(4);
        b.own.volume = [2; 16];
        a.set_cache(Arc::clone(&cache));
        b.set_cache(Arc::clone(&cache));
        for n in [0, 8, 16, 24] {
            read(&a, n);
            read(&b, n);
            assert!(cache.stats().bytes <= 3 * one);
        }
        // Left: segment 3 of a, and 2 and 3 of b.
        for n in [16, 24] {
            read(&b, n);
        }
        read(&a, 24);
        assert_eq!(a_gets.calls(BucketOp::Get), 4);
        assert_eq!(b_gets.calls(BucketOp::Get), 4);
        read(&a, 0);
        assert_eq!(a_gets.calls(BucketOp::Get), 5);
    }

    #[test]
    fn constructor_checks_and_bounds() {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let keys = VolumeKeys::new("", test_id("v")).unwrap();
        let new = |epoch, first| {
            let known = view(1, &[at_epoch(1); 2]);
            SegmentDevice::new(store.clone(), keys.clone(), UUID, epoch, known, first, 26)
        };
        assert!(new(1, 19).is_err(), "not on a boundary");
        assert!(new(1, 8).is_err(), "in a segment that the table has");
        assert!(new(1 << 32, 16).is_err(), "an epoch that no key can have");
        let dev = new(1, 16).unwrap();
        assert!(dev.write_block(26, &blk(1)).is_err());
        let mut b = [0u8; BLOCK_SIZE];
        assert!(dev.read_block(26, &mut b).is_err());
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
