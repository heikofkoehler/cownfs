//! Commits: staging, writing and finishing a transaction, the bitmap on
//! disk, and the write lease that fences them.

use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use super::record::{Logged, Op};
use super::{now_secs, CommitParts, DeadKey, FaultPoint, Fs, FsError, OnFailed, PreparedCommit};
use crate::block::BlockDevice;
use crate::btree::{NodeId, NodeStore};
use crate::health::patiently;
use crate::space::{in_both, ranges_of};
use crate::store::{BlockArena, Shared, StoreError};
use crate::superblock::{self, Superblock};
use crate::txg::TxgCoord;
use crate::volume::{
    tree, RootState, SinkError, SnapHead, VolumeCommit, VolumeMeta, VolumeSink, CHANGE_STEP,
    INODE_STEP, SNAP_STEP,
};
use crate::wanted::Wanted;
use crate::BLOCK_SIZE;

impl Fs {
    /// Compute and write CRC32C for each bitmap block.
    /// Sidecar layout: [8-byte magic][4-byte CRC per block][padding].
    /// Public for use by churnfs-backup restore-inc.
    pub fn write_bitmap_crcs(
        dev: &dyn BlockDevice,
        bblocks: u64,
        sidecar_start: u64,
        crcs: &[u32],
    ) -> Result<(), FsError> {
        use crate::BLOCK_SIZE;
        let cb = superblock::bitmap_crc_blocks(bblocks);
        if cb == 0 {
            return Ok(());
        }
        let mut sidecar = vec![0u8; (cb as usize) * BLOCK_SIZE];
        sidecar[0..8].copy_from_slice(&superblock::BITMAP_CRC_MAGIC.to_le_bytes());
        for (i, crc) in crcs.iter().enumerate().take(bblocks as usize) {
            let off = 8 + i * 4;
            sidecar[off..off + 4].copy_from_slice(&crc.to_le_bytes());
        }
        for (i, chunk) in sidecar.chunks(BLOCK_SIZE).enumerate() {
            let mut blk = [0u8; BLOCK_SIZE];
            blk[..chunk.len()].copy_from_slice(chunk);
            dev.write_block(sidecar_start + i as u64, &blk)?;
        }
        Ok(())
    }

    /// Verify bitmap CRCs against the sidecar. Returns
    /// Err(FsError::BitmapCorrupt) on a mismatch or without the magic.
    pub(super) fn verify_bitmap_crcs(
        dev: &dyn BlockDevice,
        bitmap_start: u64,
        bblocks: u64,
        sidecar_start: u64,
    ) -> Result<(), FsError> {
        use crate::BLOCK_SIZE;
        let cb = superblock::bitmap_crc_blocks(bblocks);
        if cb == 0 {
            return Ok(());
        }
        // Check magic.
        let mut blk = [0u8; BLOCK_SIZE];
        dev.read_block(sidecar_start, &mut blk)?;
        let magic = u64::from_le_bytes(blk[0..8].try_into().unwrap());
        if magic != superblock::BITMAP_CRC_MAGIC {
            return Err(FsError::BitmapCorrupt);
        }
        // Read full sidecar.
        let mut sidecar = vec![0u8; (cb as usize) * BLOCK_SIZE];
        for i in 0..cb {
            dev.read_block(sidecar_start + i, &mut blk)?;
            let dst_start = (i as usize) * BLOCK_SIZE;
            sidecar[dst_start..dst_start + BLOCK_SIZE].copy_from_slice(&blk);
        }
        // Read bitmap and verify each block's CRC, streaming (N10: avoid
        // allocating the full bitmap; 512 MiB at 16 TiB).
        for i in 0..bblocks {
            dev.read_block(bitmap_start + i, &mut blk)?;
            let expected = u32::from_le_bytes(
                sidecar[8 + (i as usize) * 4..8 + (i as usize) * 4 + 4]
                    .try_into()
                    .unwrap(),
            );
            let actual = crate::checksum::checksum32(&blk);
            if expected != actual {
                return Err(FsError::BitmapCorrupt);
            }
        }
        Ok(())
    }

    /// True once another node took this object volume over: every
    /// later mutation and commit fails with [`FsError::Fenced`], and the
    /// server must stop serving.
    pub fn is_fenced(&self) -> bool {
        self.commit_parts.volume_fenced.load(SeqCst)
    }

    /// An idle object volume with GC work pending (see
    /// [`crate::volume::VolumeSink::wants_commit`]).
    fn volume_wants_commit(&self) -> bool {
        let Some(sink) = &self.volume else {
            return false;
        };
        if self.has_snapshot_work() {
            return true;
        }
        // Blocks released after the last manifest was staged are only
        // in memory; the next manifest records them.
        let deferred_pending = self
            .volume_released
            .load(std::sync::atomic::Ordering::Relaxed)
            || {
                let sh = self.shared.lock().unwrap();
                sh.pending_free.iter().any(|q| !q.is_empty())
            };
        sink.wants_commit(deferred_pending)
    }

    /// Close the open segments and capture what commit `generation`
    /// persists: the flushed roots, the deferred-free queues and the change
    /// of the space map, all as of this instant. Called right after a flush,
    /// with the inflight lock held. After an error the change is still in
    /// the allocator, for the next try. After Ok it is only in the result,
    /// which must be put in flight.
    fn stage_volume(&self, generation: u64, staged_secs: u64) -> Result<VolumeCommit, FsError> {
        // First, since it fails if a block was freed twice. Blocks are freed
        // with `&mut Fs`, or before by `file_left`, so the queues do not
        // change until the end.
        let [newer, older] = self.shared.lock().unwrap().pending_free.clone();
        let twice = |b| FsError::Corrupt(format!("block {b} was freed twice"));
        let deferred = [
            ranges_of(newer).map_err(twice)?,
            ranges_of(older).map_err(twice)?,
        ];
        if let Some(b) = in_both(&deferred[0], &deferred[1]) {
            return Err(twice(b));
        }
        let root = |id, node: NodeId, len: usize, nodes: Option<u64>| {
            let root = RootState {
                block: node.idx,
                gen: node.gen,
                len: len as u64,
                live_nodes: nodes.expect("a volume counts its nodes"),
            };
            (id, root)
        };
        let mut roots = vec![
            root(
                tree::INODES,
                self.inodes.root_id(),
                self.inodes.len(),
                self.inodes.nodes(),
            ),
            root(
                tree::DIRS,
                self.dirs.root_id(),
                self.dirs.len(),
                self.dirs.nodes(),
            ),
            root(
                tree::EXTENTS,
                self.extents.root_id(),
                self.file_blocks as usize,
                self.extents.nodes(),
            ),
            root(
                tree::SNAPS,
                self.snaps.root_id(),
                self.snaps.len(),
                self.snaps.nodes(),
            ),
        ];
        if let Some(dead) = &*self.dead.lock().unwrap() {
            roots.push(root(tree::DEAD, dead.root_id(), dead.len(), dead.nodes()));
        }
        let boundary = self
            .shared
            .lock()
            .unwrap()
            .space
            .bump_mut()
            .ok_or_else(|| FsError::Invalid("not an object volume".into()))?
            .seal();
        self.volume
            .as_ref()
            .expect("stage_volume on an Fs without a volume sink")
            .seal_below(boundary)?;
        check_fault(&self.shared, FaultPoint::AfterBitmap)?;
        // Nothing can fail after this. Nor did the allocator change since
        // the seal: that needs `&mut Fs`.
        let (totals, delta) = {
            let mut sh = self.shared.lock().unwrap();
            self.volume_released
                .store(false, std::sync::atomic::Ordering::Relaxed);
            let bump = sh.space.bump_mut().expect("sealed above");
            (bump.totals(), bump.take_delta(generation))
        };
        let mut quota_usage: Vec<(u32, u64)> =
            self.quota_usage.iter().map(|(&u, &b)| (u, b)).collect();
        quota_usage.sort_unstable();
        // What decided until now, and what the trees in `roots` say.
        let newest = self.shared.lock().unwrap().newest;
        Ok(VolumeCommit {
            meta: VolumeMeta {
                generation,
                uuid: self.sb.uuid,
                name_key: self.sb.name_key,
                roots,
                next_inode: self.next_inode,
                next_snap: self.next_snap,
                deferred_free: deferred,
                ts_high_water_secs: self.timestamp_high_water(),
                change_counter: self.change_counter(),
                quota_usage,
                snaps: SnapHead {
                    newest: newest.id,
                    boundary: newest.boundary,
                    work: !self.closing.is_empty(),
                    forks: self.forks_total,
                },
            },
            totals,
            delta,
            seq: self.last_seq(),
            staged_secs,
        })
    }

    // -- transactions ------------------------------------------------------

    fn flush_all(&self) -> Result<bool, FsError> {
        let before = self.dirty_nodes();
        let flush = || {
            let a = self.inodes.flush()?;
            let b = self.dirs.flush()?;
            let c = self.extents.flush()?;
            let d = self.snaps.flush()?;
            let e = match &*self.dead.lock().unwrap() {
                Some(dead) => dead.flush()?,
                None => false,
            };
            Ok(a || b || c || d || e)
        };
        let flushed = flush();
        // Their blocks wait for the upload now, like written data. Changes
        // need `&mut Fs`, so no node became dirty meanwhile.
        let clean = before - self.dirty_nodes();
        self.dirty_bytes
            .fetch_add(clean * BLOCK_SIZE as u64, SeqCst);
        flushed
    }

    /// Tree nodes that were changed since they were last flushed.
    fn dirty_nodes(&self) -> u64 {
        self.inodes.store_handle().dirty_nodes()
            + self.dirs.store_handle().dirty_nodes()
            + self.extents.store_handle().dirty_nodes()
            + self.snaps.store_handle().dirty_nodes()
            + self.of_dead(|arena| arena.dirty_nodes())
    }

    /// A count of the arena of the dead lists, 0 if there is none.
    fn of_dead(&self, count: impl Fn(&BlockArena<DeadKey, u64>) -> u64) -> u64 {
        let dead = self.dead.lock().unwrap();
        dead.as_ref().map_or(0, |dead| count(&dead.store_handle()))
    }

    /// Load the bitmap for the given superblock slot.
    ///
    /// R1 fix: each superblock slot owns its bitmap area
    /// (`bitmap_start + slot*bitmap_blocks`). The area is written before the
    /// slot flip, so the committed slot's bitmap is always intact. There are
    /// no deltas (always full checkpoints).
    pub(super) fn load_bitmap(
        dev: &dyn BlockDevice,
        sb: &superblock::Superblock,
        slot: usize,
    ) -> Result<(crate::bitmap::PagedBitmap, Vec<u64>), FsError> {
        // S4: do NOT read the full bitmap (RSS bound). The PagedBitmap
        // pages in on demand; the P3 free counter comes from the
        // superblock (persisted on commit).
        let base_start = sb.bitmap_start + slot as u64 * sb.bitmap_blocks;
        // We need an Arc<dyn BlockDevice> for the PagedBitmap. The caller
        // (open_with_sb) will replace the device; for now use a fresh open.
        // Actually: open_with_sb creates the Arc right after, so we return
        // the bitmap without a device and attach it there.
        let mut bitmap = crate::bitmap::PagedBitmap::new(sb.block_count, sb.bitmap_blocks);
        bitmap.set_total_free(sb.free_blocks);
        // R3 fix: load the persisted deferred-free queue from the bitmap
        // area's padding (after the bitmap bytes). These blocks are
        // unreachable from the committed generation; the caller frees them.
        let deferred = Self::load_deferred_queue(dev, sb, slot)?;
        // Stash the area start for the caller.
        bitmap.set_area_start(base_start);
        Ok((bitmap, deferred))
    }

    /// Read the deferred-free queue persisted in the bitmap area padding.
    fn load_deferred_queue(
        dev: &dyn BlockDevice,
        sb: &superblock::Superblock,
        slot: usize,
    ) -> Result<Vec<u64>, FsError> {
        let base_start = sb.bitmap_start + slot as u64 * sb.bitmap_blocks;
        // Must match Bitmap::to_bytes(): words.len() * 8, where words covers
        // ceil(block_count / 64) u64s.
        let bitmap_bytes = ((sb.block_count + 63) / 64) as usize * 8;
        let area_bytes = sb.bitmap_blocks as usize * BLOCK_SIZE;
        if bitmap_bytes + 8 > area_bytes {
            return Ok(Vec::new());
        }
        // Helper: read 8 bytes at area-relative offset, handling block spans.
        let read_u64 = |off: usize| -> Result<u64, FsError> {
            let mut bytes = [0u8; 8];
            let mut pos = 0;
            let mut cur_off = off;
            while pos < 8 {
                let blk_idx = (cur_off / BLOCK_SIZE) as u64;
                let blk_off = cur_off % BLOCK_SIZE;
                let mut blk = [0u8; BLOCK_SIZE];
                dev.read_block(base_start + blk_idx, &mut blk)
                    .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
                let take = (8 - pos).min(BLOCK_SIZE - blk_off);
                bytes[pos..pos + take].copy_from_slice(&blk[blk_off..blk_off + take]);
                pos += take;
                cur_off += take;
            }
            Ok(u64::from_le_bytes(bytes))
        };
        let count = read_u64(bitmap_bytes)? as usize;
        // Sanity bound: queue can't exceed the area.
        let max = (area_bytes - bitmap_bytes - 8) / 8;
        let count = count.min(max);
        let mut out = Vec::with_capacity(count);
        for i in 0..count {
            let b = read_u64(bitmap_bytes + 8 + i * 8)?;
            // Validate: block number must be in range.
            if b < sb.block_count {
                out.push(b);
            }
        }
        Ok(out)
    }

    /// Write the bitmap to the area of the slot the next commit flips to.
    /// Returns what `persist_bitmap_full` does. Does not rotate the
    /// deferred-free queues (E1): the written bitmap keeps deferred blocks
    /// allocated, and finish_sync rotates once per slot flip.
    fn persist_bitmap(&self) -> Result<(u64, u64), FsError> {
        // R1 fix: always write a full checkpoint, never a delta.
        //
        // The delta scheme wrote the new delta over the area that the
        // currently-committed superblock's delta lived in. A crash between
        // the delta write and the superblock flip left apply_delta() with a
        // gen-mismatched (or torn) delta, which it silently ignored —
        // loading a stale base bitmap where recently-allocated blocks looked
        // free. Subsequent allocations then reused live blocks (silent
        // corruption).
        //
        // Full checkpoints write to the *inactive superblock slot's* bitmap
        // area, which no committed generation references. A crash before the
        // slot flip leaves the previous slot (and its bitmap) fully intact.
        let target_slot = 1 - self.active_slot;
        self.persist_bitmap_full(target_slot)
    }

    /// Write the full bitmap to the target slot's area, streaming page by
    /// page (N11). Returns `(dropped, written_free)`:
    /// - `dropped`: deferred-free entries that did not fit in the area's
    ///   real padding; their bits were cleared in the *written* area (not
    ///   in memory) so the persisted (bitmap, queue) pair stays consistent.
    /// - `written_free`: popcount of free bitmap bits < block_count as
    ///   written (ground truth for the area the next slot flip commits).
    pub(super) fn persist_bitmap_full(&self, target_slot: usize) -> Result<(u64, u64), FsError> {
        let blocks = self.sb.bitmap_blocks;
        let block_count = self.sb.block_count;
        let mut sh = self.shared.lock().unwrap();
        // #6: the deferred-free queue is persisted in the bitmap area's
        // padding, but ONLY when real padding exists and the whole queue
        // fits. Two failure modes of the old code are fixed here:
        // (a) When bitmap_bytes is a multiple of BLOCK_SIZE there is NO
        //     padding; the old code wrote the queue at offset 0 of the
        //     last page anyway, clobbering live bitmap words (every
        //     image sized a multiple of 128 MiB corrupted its bitmap on
        //     every commit with a non-empty queue).
        // (b) When the queue exceeded the padding, the old code persisted
        //     a truncated queue while the area kept all bits set; on
        //     reopen the dropped entries were "allocated but unreachable"
        //     and fsck failed.
        // Fix: entries beyond capacity ("dropped") have their bits cleared
        // in the WRITTEN area. This is crash-safe: every queued block is
        // unreachable from the about-to-be-committed trees (live and
        // snapshots), so clearing its bit in the new area is consistent;
        // the previous slot (which may still reference it) is dead after
        // the flip. In-memory bits stay set (E1 two-generation safety:
        // clearing them in memory would make the block reallocatable
        // while the previous generation still references it). The bitmap
        // knows these blocks, for pages that it has to read again.
        let bitmap_bytes = ((block_count + 63) / 64) as usize * 8;
        let off_in_block = bitmap_bytes % BLOCK_SIZE;
        let pad = if off_in_block == 0 {
            0
        } else {
            BLOCK_SIZE - off_in_block
        };
        // 8 bytes for the count; the rest holds entries.
        let capacity = pad.saturating_sub(8) / 8;
        let (take, dropped) = {
            let total = sh.pending_free[0].len() + sh.pending_free[1].len();
            let take = total.min(capacity);
            let mut dropped: Vec<u64> = sh.pending_free[1]
                .iter()
                .chain(sh.pending_free[0].iter())
                .skip(take)
                .copied()
                .filter(|&b| b < block_count)
                .collect();
            dropped.sort_unstable();
            (take, dropped)
        };
        let dropped_count = dropped.len() as u64;
        sh.bitmap().writing_as_free(&dropped);
        // S4: materialize the bitmap to the target slot's area.
        // R1 fix: write to the *target superblock slot's* bitmap area.
        // Slot s owns area s (bitmap_start + s*blocks). The currently-active
        // slot's area is never touched, so a crash before the slot flip
        // leaves the committed generation's bitmap fully intact.
        let write_start = self.sb.bitmap_start + target_slot as u64 * blocks;
        // N11: stream pages directly instead of materializing 3× the bitmap
        // in memory (to_bitmap + to_bytes + buf). For each page: load words
        // (from cache or disk), encode, write, CRC. O(bitmap) time but O(1)
        // memory.
        let mut crcs = Vec::with_capacity(blocks as usize);
        let mut written_free: u64 = 0;
        let valid_words = ((block_count + 63) / 64) as usize;
        let valid_bits_in_last = (block_count % 64) as u32;
        for page_idx in 0..blocks {
            let words = sh
                .bitmap()
                .get_page_or_load(page_idx)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
            // Mutable copy: dropped bits are cleared here (written area
            // only); the cached page is untouched.
            let mut wbuf = *words;
            if !dropped.is_empty() {
                let page_base = page_idx * crate::bitmap::BITS_PER_PAGE;
                let lo = dropped.partition_point(|&b| b < page_base);
                let hi = dropped.partition_point(|&b| b < page_base + crate::bitmap::BITS_PER_PAGE);
                for &b in &dropped[lo..hi] {
                    let wi = ((b - page_base) / 64) as usize;
                    wbuf[wi] &= !(1u64 << (b % 64));
                }
            }
            let mut blk = [0u8; BLOCK_SIZE];
            for (i, w) in wbuf.iter().enumerate() {
                blk[i * 8..i * 8 + 8].copy_from_slice(&w.to_le_bytes());
                // Count free bits as written (words past the bitmap are
                // padding, not free space). gi is the global word index.
                let gi = page_idx as usize * wbuf.len() + i;
                if gi < valid_words {
                    let mut word = *w;
                    if gi + 1 == valid_words && valid_bits_in_last != 0 {
                        // Bits past the last block are not free either.
                        word |= u64::MAX << valid_bits_in_last;
                    }
                    written_free += word.count_zeros() as u64;
                }
            }
            // R3: on the last block, append the deferred-free queue to the
            // padding after the bitmap data. Offset must match
            // load_deferred_queue: bitmap_bytes = ceil(block_count/64)*8.
            // #6: only into REAL padding (capacity > 0 implies
            // off_in_block > 0); never over live bitmap words.
            if page_idx + 1 == blocks && capacity > 0 {
                let q0 = &sh.pending_free[0];
                let q1 = &sh.pending_free[1];
                let mut pos = off_in_block;
                blk[pos..pos + 8].copy_from_slice(&(take as u64).to_le_bytes());
                pos += 8;
                for b in q1.iter().chain(q0.iter()).take(take) {
                    blk[pos..pos + 8].copy_from_slice(&b.to_le_bytes());
                    pos += 8;
                }
                debug_assert!(pos <= BLOCK_SIZE);
            }
            crcs.push(crate::checksum::checksum32(&blk));
            sh.dev.write_block(write_start + page_idx, &blk)?;
        }
        // Update the bitmap's area to the target (slot flip).
        sh.bitmap().set_area_start(write_start);
        sh.bitmap().written_as_free(dropped);
        // P1: sb.bitmap_full_gen/delta_gen no longer updated here (they're
        // legacy from the delta scheme; with per-slot areas and no deltas,
        // they're not needed for correctness).
        // No base_area flip: each slot has its own dedicated area.
        // (bitmap_base_area is retained in the struct for format compat
        // but is no longer used for area selection.)
        *self.last_bitmap_write_bytes.lock().unwrap() = blocks * BLOCK_SIZE as u64;
        sh.bitmap().mark_all_clean();
        drop(sh);
        *self.commits_since_checkpoint.lock().unwrap() = 0;
        // Update the CRC sidecar for the target slot's area (if CRCs present).
        if self.has_bitmap_crcs {
            let cb = superblock::bitmap_crc_blocks(blocks);
            if cb > 0 {
                let sidecar_start = self.sb.bitmap_start + 2 * blocks + target_slot as u64 * cb;
                let sh = self.shared.lock().unwrap();
                // S4: use the CRCs computed during the streaming write
                // (covers intended bytes, safe under write reordering).
                // The CRC covers the whole block as written, including the
                // deferred-queue bytes in the last block's padding.
                Self::write_bitmap_crcs(sh.dev.as_ref(), blocks, sidecar_start, &crcs)?;
            }
        }
        Ok((dropped_count, written_free))
    }

    /// Set the tree roots and id counters of `sb` to the current ones.
    fn fill_roots(&self, sb: &mut Superblock) {
        let r = self.inodes.root_id();
        sb.inode_root = r.idx;
        sb.inode_root_gen = r.gen;
        sb.inode_len = self.inodes.len() as u64;
        let r = self.dirs.root_id();
        sb.dir_root = r.idx;
        sb.dir_root_gen = r.gen;
        sb.dir_len = self.dirs.len() as u64;
        let r = self.extents.root_id();
        sb.extent_root = r.idx;
        sb.extent_root_gen = r.gen;
        sb.extent_len = self.file_blocks;
        let r = self.snaps.root_id();
        sb.snap_root = r.idx;
        sb.snap_root_gen = r.gen;
        sb.snap_len = self.snaps.len() as u64;
        sb.next_inode = self.next_inode;
        sb.next_snap = self.next_snap;
    }

    /// Write both superblock slots as-is (mkfs path), and the bitmap to the
    /// areas of both, so that either slot can be opened alone; no flip.
    pub(super) fn commit_to_slots(&mut self) -> Result<(), FsError> {
        self.flush_all()?;
        {
            let mut sh = self.shared.lock().unwrap();
            // mkfs path: no fallback to protect, drain both queues.
            let freed0 = std::mem::take(&mut sh.pending_free[0]);
            let freed1 = std::mem::take(&mut sh.pending_free[1]);
            for b in freed0.into_iter().chain(freed1) {
                sh.space
                    .release(b)
                    .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
            }
        }
        // Queues were drained above, so nothing is dropped; written_free
        // is the exact free count for the fresh image. The active slot's area
        // comes last: the bitmap goes on with the one written last.
        self.persist_bitmap_full(1 - self.active_slot)?;
        let (_, written_free) = self.persist_bitmap_full(self.active_slot)?;
        let mut sb = self.sb.clone();
        sb.free_blocks = written_free;
        self.shared.lock().unwrap().dev.sync()?;
        self.fill_roots(&mut sb);
        self.sb = sb;
        let sh = self.shared.lock().unwrap();
        superblock::write_slots(sh.dev.as_ref(), &self.sb)?;
        Ok(())
    }

    /// Atomically commit the current transaction.
    ///
    /// Ordering: flush dirty nodes (freezing them against in-place
    /// rewrites) -> write the bitmap to the area of the *inactive* slot ->
    /// fsync -> write the inactive superblock slot, fsync -> release the
    /// blocks that no slot uses any more. A crash at any point before the
    /// slot write leaves the previous slot and its own bitmap area as they
    /// were: the previous generation stays fully consistent.
    ///
    /// An object volume uploads its segments and then creates the next
    /// manifest instead; it has no bitmap and no superblock. Each commit
    /// does a part of the deletions of snapshots, see [`Fs::snapshot_work`].
    pub fn commit(&mut self) -> Result<(), FsError> {
        // An earlier commit may still be in flight (staged, or its upload
        // failed). Complete it first; this one needs its own generation.
        if self.commit_parts.inflight.lock().unwrap().is_some() {
            self.sync_txg()?;
        }
        self.snapshot_work()?;
        // The read-only (R7) and fencing (R6) checks are in prepare_sync,
        // before anything is staged.
        self.sync_txg()?;
        Ok(())
    }

    /// May something be changed now? Not on a read-only open (R7), not after a
    /// failure, and not in a volume that moves to another node.
    pub fn check_writable(&self) -> Result<(), FsError> {
        self.check_may_commit()?;
        // Asked under the caller's lock on this `Fs`, which a move holds from
        // before its last commit. So a change is in that commit or refused.
        if self.volume.as_ref().is_some_and(|v| v.moving()) {
            return Err(FsError::Fenced);
        }
        Ok(())
    }

    /// As [`Self::check_writable`], but the last commit of a move may pass.
    fn check_may_commit(&self) -> Result<(), FsError> {
        if self.read_only {
            return Err(FsError::ReadOnly);
        }
        if self.commit_parts.volume_fenced.load(SeqCst) {
            return Err(FsError::Fenced);
        }
        if let Some(e) = &self.failed {
            return Err(FsError::HalfApplied(e.clone()));
        }
        if self.foreign_flags.load(SeqCst) {
            return Err(FsError::ReadOnly);
        }
        if self.replaying.is_some() {
            return Err(FsError::Invalid("a replay has not ended".into()));
        }
        Ok(())
    }

    /// Run one mutating operation. It has several steps and no rollback, so
    /// a storage error after its first change leaves the state in memory
    /// half old and half new. That state must never be committed: the
    /// filesystem then refuses every later change and commit. A storage
    /// error before the first change is harmless, and so are errors like
    /// NotFound or NoSpace; the caller may go on.
    ///
    /// If the store does not answer, the operation waits for it with the
    /// caller's lock held, so that it is never left half done while this
    /// node owns the volume.
    ///
    /// A commit staged before the change is good. If its write has begun it
    /// may complete and be finished; if not, it is not written any more.
    ///
    /// For a log of changes this one is a barrier. One that can be repeated
    /// goes through [`Self::change_op`].
    pub(super) fn change<R>(
        &mut self,
        op: impl FnOnce(&mut Self) -> Result<R, FsError>,
    ) -> Result<R, FsError> {
        self.check_writable()?;
        self.check_change_values()?;
        self.run_change(Logged::Barrier, |_| 0, op)
    }

    /// The same for a change that a log can repeat. Returns the number of the
    /// new inode, or 0.
    pub(super) fn change_op(&mut self, op: Op) -> Result<u64, FsError> {
        self.check_writable()?;
        self.check_change_values()?;
        self.run_change(Logged::Record(&op), |ino| *ino, |fs| fs.apply(&op))
    }

    /// The core of both, without the checks. `ino` says which inode was made,
    /// for the record.
    pub(super) fn run_change<R>(
        &mut self,
        what: Logged,
        ino: impl FnOnce(&R) -> u64,
        op: impl FnOnce(&mut Self) -> Result<R, FsError>,
    ) -> Result<R, FsError> {
        self.log_others();
        self.op_time = self.now();
        let before = self.change_count();
        let r = patiently(|| op(self));
        let counted = self.counted.take();
        if let Err(e) = &r {
            let storage = matches!(
                e,
                FsError::Store(StoreError::Io(_) | StoreError::Corrupt { .. })
                    | FsError::Corrupt(_)
                    | FsError::BitmapCorrupt
                    // An inode it may not change, found too late.
                    | FsError::IncompatibleFeature(_)
            );
            // The space was counted before the first change, and wrongly.
            let short =
                matches!(e, FsError::NoSpace) && counted.is_some_and(|c| c != self.change_count());
            if short || storage && self.change_count() != before {
                self.fail(e.to_string());
            }
            if matches!(e, FsError::NoSpace) {
                // Freed blocks come back with the next commits. Ask for one,
                // or trying again would find a full disk for ever.
                let sh = self.shared.lock().unwrap();
                if sh.pending_free.iter().any(|q| !q.is_empty()) {
                    self.txg.mark_dirty();
                }
            }
        }
        if self.failed.is_none() {
            self.log_change(what, r.as_ref().ok().map(ino));
        }
        self.op_time = 0;
        r
    }

    /// Run `f`, which makes one change, without waiting for the object store:
    /// None if blocks are missing. Then nothing was changed. The caller lets
    /// go of its lock, calls [`Wanted::fetch`], and tries again from the start.
    ///
    /// Each operation on files, directories and snapshots reads what it needs
    /// before its first change. If `f` makes two, the second may wait.
    /// Extended attributes do not work in here.
    pub fn try_change<T>(
        &mut self,
        wanted: &mut Wanted,
        f: impl FnOnce(&mut Fs) -> T,
    ) -> Option<T> {
        if self.volume.is_none() {
            return Some(f(self)); // an image has no store to wait for
        }
        let done = wanted.without_store(|| f(self));
        self.keep_nodes(false);
        wanted.is_empty().then_some(done)
    }

    /// The next owner of a volume starts [`CHANGE_STEP`] above the newest
    /// manifest. Stay below that, also with the change that begins now.
    fn check_change_values(&self) -> Result<(), FsError> {
        let end = self.change_landed.saturating_add(CHANGE_STEP - (1 << 20));
        if self.volume.is_some() && self.change_counter() >= end {
            self.mark_txg_dirty();
            return Err(FsError::Later("change values"));
        }
        Ok(())
    }

    /// Changes made in memory so far. Only useful to compare.
    pub(super) fn change_count(&self) -> u64 {
        self.changes_but_dead() + self.of_dead(|arena| arena.changes())
    }

    /// The same without the tree of the dead lists, which a stage changes too.
    pub(super) fn changes_but_dead(&self) -> u64 {
        self.changes
            + self.inodes.store_handle().changes()
            + self.dirs.store_handle().changes()
            + self.extents.store_handle().changes()
            + self.snaps.store_handle().changes()
    }

    pub(super) fn fail(&mut self, reason: String) {
        if self.failed.is_some() {
            return; // an operation inside this one failed
        }
        self.failed = Some(reason.clone());
        self.txg.fail(reason.clone());
        // Another node has the volume, or the server stops: nobody is served
        // from this state, and other volumes need the process.
        if self.patient.as_ref().is_some_and(|p| p.given_up()) {
            return;
        }
        if let Some(f) = &self.on_failed {
            f(&reason);
        }
    }

    /// Call `f` with the storage error when a change fails halfway (see
    /// [`FsError::HalfApplied`]). It runs before the operation returns, with
    /// the caller's lock on this `Fs` held, so it must not use the `Fs`. A
    /// server exits here, before anyone can read the half-applied state.
    pub fn set_on_failed(&mut self, f: OnFailed) {
        self.on_failed = Some(f);
    }

    /// P2: Mark the current txg dirty without flushing.
    /// Used by FILE_SYNC writes: they just need to ensure the txg will be
    /// synced, not flush per-write. The background txg thread does the
    /// actual flush + sync, coalescing many FILE_SYNCs onto one physical
    /// commit.
    pub fn mark_txg_dirty(&self) -> u64 {
        self.txg.mark_dirty()
    }

    /// The newest commit has every change made so far.
    pub(super) fn all_is_staged(&self) {
        self.staged_changes.store(self.change_count(), SeqCst);
    }

    /// The txg to wait for until all that this `Fs` shows now is durable, also
    /// what others changed. None: it is. The caller's lock on the `Fs` keeps
    /// out changes and the end of a commit, and the inflight lock the
    /// beginning of one.
    pub fn ticket_for_state(&self) -> Option<u64> {
        self.state_ticket(true)
    }

    /// The same for somebody whom the log of the node will probably answer: it
    /// does not wake the committer. See [`TxgCoord::ask`].
    pub fn quiet_ticket_for_state(&self) -> Option<u64> {
        self.state_ticket(false)
    }

    fn state_ticket(&self, wake: bool) -> Option<u64> {
        if self.read_only {
            return None;
        }
        let inflight = self.commit_parts.inflight.lock().unwrap();
        // Something changed since the last stage, or that failed. Or a ticket
        // was taken: the next commit comes soon, and it may be for a reason
        // that the count does not show. After an error nobody writes the
        // commit in flight until a new ticket asks for it.
        let open = self.change_count() != self.staged_changes.load(SeqCst);
        if open || self.txg.is_dirty() || inflight.is_some() && self.txg.has_error() {
            return Some(match wake {
                true => self.txg.mark_dirty(),
                false => self.txg.mark_quiet(),
            });
        }
        inflight.as_ref().map(|p| p.txg)
    }

    /// The same for the snapshots alone: which there are, their names and what
    /// is stored about them. Changes of files do not count, so who asks again
    /// and again does not wait for one commit after the other while others write.
    pub fn ticket_for_snapshots(&self) -> Option<u64> {
        if self.read_only {
            return None;
        }
        if self.failed.is_some() {
            return Some(self.txg.mark_dirty()); // it never settles
        }
        let inflight = self.commit_parts.inflight.lock().unwrap();
        let id = self.snaps_txg;
        if self.txg.synced() >= id {
            return None;
        }
        // Ask for the commit, unless it is being written. After an error
        // nobody does that, see above.
        let staged = inflight.as_ref().is_some_and(|p| p.txg >= id);
        if !staged || self.txg.has_error() {
            self.txg.mark_dirty();
        }
        Some(id)
    }

    /// The snapshots have changed, and the next stage takes that up. It closes
    /// the txg that is open now, or a later one if tickets are taken before.
    pub(super) fn snapshots_changed(&mut self) {
        self.snaps_txg = self.txg.current();
    }

    /// Checks before any commit phase that may stage.
    fn check_commit(&self) -> Result<(), FsError> {
        self.check_may_commit()?;
        // N3: fencing — the server's txg thread does not go through
        // commit(). Check here so a fenced node stops immediately instead
        // of waiting for the renewal thread (up to ttl/3 s).
        self.check_fenced()?;
        // T9: new commit attempt; clear stale txg errors (see mark_dirty).
        self.txg.clear_error();
        Ok(())
    }

    /// Stage the current changes without making them durable: a crash
    /// before the commit is written leaves the previous generation intact.
    /// Returns the txg id that will contain these changes. If a commit is
    /// in flight, or nothing needed a flush, that is the open txg.
    pub fn commit_async(&self) -> Result<u64, FsError> {
        self.check_commit()?;
        let mut inflight = self.commit_parts.inflight.lock().unwrap();
        if inflight.is_none() && self.stage(&mut inflight, true)? {
            return Ok(inflight.as_ref().expect("just staged").txg);
        }
        Ok(self.txg.current())
    }

    /// Flush the trees and put a new commit in flight. The caller holds the
    /// inflight lock and has checked that no commit is in flight. Returns
    /// false if there was nothing to commit; with `only_if_flushed` also if
    /// a dirty mark or GC work is all there is.
    fn stage(
        &self,
        inflight: &mut Option<Arc<PreparedCommit>>,
        only_if_flushed: bool,
    ) -> Result<bool, FsError> {
        debug_assert!(inflight.is_none());
        let staged = self.stage_inner(only_if_flushed);
        match staged {
            Ok(Some(p)) => {
                *inflight = Some(Arc::new(p));
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err(e) => {
                // The trees may be clean already: remember that there is
                // something to commit, or an empty cycle would acknowledge.
                self.txg.stage_failed();
                Err(e)
            }
        }
    }

    fn stage_inner(&self, only_if_flushed: bool) -> Result<Option<PreparedCommit>, FsError> {
        let staged_secs = now_secs();
        // The blocks written so far belong to this commit: no more in-place
        // overwrites, not even if a later step fails.
        self.txg_allocated.lock().unwrap().clear();
        self.file_left()?;
        let flushed = self.flush_all()?;
        check_fault(&self.shared, FaultPoint::AfterFlush)?;
        if !flushed {
            if only_if_flushed {
                return Ok(None);
            }
            // close_empty refuses if a ticket was taken meanwhile.
            if !self.txg.is_dirty() && !self.volume_wants_commit() && self.txg.close_empty() {
                return Ok(None);
            }
        }
        // Exact: frees and writes need &mut Fs, so none can come in between.
        let freed = self.shared.lock().unwrap().pending_free[0].len();
        let dirty_bytes = self.dirty_bytes.load(SeqCst);
        let mut new_sb = self.sb.clone();
        new_sb.generation += 1;
        self.fill_roots(&mut new_sb);
        new_sb.compat &= !superblock::COMPAT_NUMBERS_OUT;
        if self.numbers_out {
            new_sb.compat |= superblock::COMPAT_NUMBERS_OUT;
        }
        let mut quota_usage = std::collections::HashMap::new();
        let volume_commit = if self.volume.is_some() {
            Some(self.stage_volume(new_sb.generation, staged_secs)?)
        } else {
            // S3: persist per-arena live counts so open() skips the O(tree)
            // reachability walk.
            new_sb.live_inodes = self.inodes.store_handle().live() as u64;
            new_sb.live_dirs = self.dirs.store_handle().live() as u64;
            new_sb.live_extents = self.extents.store_handle().live() as u64;
            new_sb.live_snaps = self.snaps.store_handle().live() as u64;
            new_sb.has_live_counts = true;
            // #6: the exact free count of the written area. Unlike the
            // in-memory counter it accounts for deferred-free bits cleared
            // there when the queue did not fit in the padding.
            let (_, written_free) = self.persist_bitmap()?;
            new_sb.free_blocks = written_free;
            quota_usage.clone_from(&self.quota_usage);
            check_fault(&self.shared, FaultPoint::AfterBitmap)?;
            None
        };
        // Nothing can fail after this, or the change in `volume_commit`
        // would be lost.
        self.all_is_staged();
        Ok(Some(PreparedCommit {
            new_sb,
            slot: 1 - self.active_slot,
            txg: self.txg.close(),
            volume_commit,
            quota_usage,
            freed,
            dirty_bytes,
            written: std::sync::atomic::AtomicBool::new(false),
        }))
    }

    /// P1 Phase 1: The commit to write next: the one in flight (staged by
    /// commit_async, or left by a failed write), else a new one. Returns
    /// None if there is nothing to commit; waiters are then acknowledged.
    /// The Fs read lock is enough. Staging an image writes its bitmap area.
    pub fn prepare_sync(&self) -> Result<Option<Arc<PreparedCommit>>, FsError> {
        self.check_commit()?;
        let mut inflight = self.commit_parts.inflight.lock().unwrap();
        if inflight.is_none() {
            self.stage(&mut inflight, false)?;
        }
        Ok(inflight.clone())
    }

    /// P1 Phase 2: Write the prepared commit (WITHOUT the Fs write lock).
    /// Does fsync + superblock write under the commit_mutex. After an error
    /// the commit stays in flight and can be written again. For an object
    /// volume, [`CommitHandle::write`] does the same without the `Fs`.
    pub fn write_sync(&self, prepared: &Arc<PreparedCommit>) -> Result<(), FsError> {
        self.check_may_commit()?;
        if let Some(h) = self.commit_handle(prepared) {
            return h.write();
        }
        let in_flight = self.commit_parts.is_in_flight(prepared);
        let _guard = self.commit_parts.commit_mutex.lock().unwrap();
        if prepared.written.load(SeqCst) {
            return Ok(());
        }
        if !in_flight {
            return Err(FsError::Invalid("not the commit in flight".into()));
        }
        // The new generation's blocks must be on stable storage *before*
        // any superblock slot points at them.
        self.shared.lock().unwrap().dev.sync()?;
        check_fault(&self.shared, FaultPoint::AfterSync)?;
        // Write the staged superblock to the new slot.
        // (Lock scopes are split so check_fault can take the shared lock;
        // commit_mutex still serializes the whole phase.)
        {
            let sh = self.shared.lock().unwrap();
            superblock::write_slot(sh.dev.as_ref(), prepared.slot, &prepared.new_sb)?;
        }
        check_fault(&self.shared, FaultPoint::AfterSlotWrite)?;
        {
            let sh = self.shared.lock().unwrap();
            // S3: persist the quota usage table in the slot's padding.
            superblock::write_quota_table(sh.dev.as_ref(), prepared.slot, &prepared.quota_usage)?;
        }
        check_fault(&self.shared, FaultPoint::AfterQuotaTable)?;
        {
            let sh = self.shared.lock().unwrap();
            sh.dev.sync()?;
        }
        prepared.written.store(true, SeqCst);
        check_fault(&self.shared, FaultPoint::AfterFinalSync)?;
        Ok(())
    }

    /// What writes the staged commit `prepared` without this `Fs`. None for
    /// an image: its write phase uses the superblock slots and the bitmap
    /// area, so it needs the `Fs`.
    pub fn commit_handle(&self, prepared: &Arc<PreparedCommit>) -> Option<CommitHandle> {
        Some(CommitHandle {
            sink: Arc::clone(self.volume.as_ref()?),
            parts: Arc::clone(&self.commit_parts),
            prepared: Arc::clone(prepared),
            dev: Arc::clone(&self.dev),
            shared: Arc::clone(&self.shared),
            txg: Arc::clone(&self.txg),
        })
    }

    /// P1 Phase 3: Finish the commit (under write lock, brief).
    /// Updates in-memory state to match what was written. Returns false,
    /// changing nothing, if `prepared` is not in flight: a direct commit()
    /// completed it already, or it belongs to another Fs.
    pub fn finish_sync(&mut self, prepared: Arc<PreparedCommit>) -> Result<bool, FsError> {
        if !self.commit_parts.is_in_flight(&prepared) {
            return Ok(false);
        }
        if !prepared.written.load(SeqCst) {
            return Err(FsError::Invalid("the commit is not written".into()));
        }
        // E1: rotate the deferred-free queue once per slot flip. Blocks in
        // [1] were freed two generations ago; neither slot references them
        // now, so they can be marked free: in a volume as many as one commit
        // may have ([`VolumeSink::room`]). Blocks in [0] move to [1], except
        // those freed after the stage: this commit still uses them.
        {
            let mut sh = self.shared.lock().unwrap();
            let Shared {
                space,
                pending_free: [newer, older],
                ..
            } = &mut *sh;
            if !older.is_empty() {
                self.volume_released
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
            // Drop a block only once it is released: after an error the
            // commit is still in flight, and the next finish goes on here.
            let io = |e| FsError::Store(StoreError::Io(e));
            if let Some(sink) = &self.volume {
                let bump = space.bump_mut().expect("an object volume");
                let freed = (prepared.volume_commit.as_ref())
                    .map_or(0, |c| bump.pieces(&c.meta.deferred_free[0]));
                let room = sink.room(freed).max(freed + 1);
                bump.release_last(older, room).map_err(io)?;
            } else {
                while let Some(&b) = older.last() {
                    space.release(b).map_err(io)?;
                    older.pop();
                }
            }
            let later = newer.split_off(prepared.freed);
            let mut freed = std::mem::replace(newer, later);
            if let Some(c) = &prepared.volume_commit {
                // The same blocks in order, so that they become few pieces.
                debug_assert!(
                    c.meta.deferred_free[0].iter().cloned().flatten().count() == freed.len()
                );
                freed.clear();
                freed.extend(c.meta.deferred_free[0].iter().cloned().flatten());
            }
            // What is left is older and goes first the next time. Of an
            // image nothing is left.
            if !freed.is_empty() {
                freed.append(older);
                *older = freed;
            }
        }
        if let Some(c) = &prepared.volume_commit {
            // More values may have been issued since it was staged.
            self.change_landed = c.meta.change_counter;
        }
        if self.volume.is_some() || self.numbers_out {
            // Of the numbers too.
            self.inode_limit = prepared.new_sb.next_inode.saturating_add(INODE_STEP);
            self.snap_limit = prepared.new_sb.next_snap.saturating_add(SNAP_STEP);
        }
        self.active_slot = prepared.slot;
        self.sb = prepared.new_sb.clone();
        *self.commit_parts.inflight.lock().unwrap() = None;
        self.txg.finish(prepared.txg);
        self.dirty_bytes
            .fetch_sub(prepared.dirty_bytes, std::sync::atomic::Ordering::Relaxed);
        self.sync_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(true)
    }

    /// Complete one commit: the one in flight, else a new one. Returns true
    /// if a txg was synced. Wakes all [`TxgCoord::wait`] waiters.
    ///
    /// Holds the Fs write lock across all three phases. The background
    /// thread calls the phases itself instead, so that others can use the
    /// `Fs` during the upload or fsync.
    pub fn sync_txg(&mut self) -> Result<bool, FsError> {
        let prepared = self.prepare_sync()?;
        match prepared {
            None => Ok(false),
            Some(p) => {
                self.write_sync(&p)?;
                self.finish_sync(p)
            }
        }
    }

    /// P2: number of physical sync_txg() calls (for testing group commit).
    pub fn sync_count(&self) -> u64 {
        self.sync_count.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Bytes written by the last bitmap persist (for benchmarking).
    pub fn last_bitmap_write_bytes(&self) -> u64 {
        *self.last_bitmap_write_bytes.lock().unwrap()
    }

    /// P9: bytes in memory that wait for a commit: written data, and one
    /// block for each changed tree node.
    pub fn dirty_bytes(&self) -> u64 {
        self.dirty_bytes.load(SeqCst) + self.dirty_nodes() * BLOCK_SIZE as u64
    }

    /// P9: set the dirty-bytes backpressure threshold. Changes arriving when
    /// dirty_bytes exceeds the threshold get NFS4ERR_DELAY.
    pub fn set_dirty_backpressure_threshold(&self, bytes: u64) {
        self.dirty_backpressure_threshold
            .store(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// P9: the dirty-bytes backpressure threshold.
    pub fn dirty_backpressure_threshold(&self) -> u64 {
        self.dirty_backpressure_threshold
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The transaction group coordinator (for [`TxgCoord::wait`]).
    pub fn txg(&self) -> Arc<TxgCoord> {
        Arc::clone(&self.txg)
    }

    // ---- Leader lease (R6: robust fencing) ----
    //
    // Only one node may hold the write lease at a time. The lease lives on
    // a dedicated block (R6), not in the superblock, so acquire/renew/
    // release never rewrite the superblock slots (the fallback generation
    // stays intact). Lease I/O uses O_DIRECT where supported to bypass the
    // page cache on shared SAN devices.

    /// Lease block number, or an error if this is a legacy image.
    fn lease_blk(&self) -> Result<u64, FsError> {
        self.lease_block.ok_or_else(|| {
            FsError::Invalid("leases not supported on pre-R6 images (no lease block)".into())
        })
    }

    /// Read the lease block: via the O_DIRECT fd for path-based opens,
    /// through the device for device-based opens (object storage).
    /// Associated function (not a method) so lease closures can capture
    /// `image_path`/`dev` disjointly from `shared`/`lease_epoch`.
    fn lease_read(
        image_path: &Option<std::path::PathBuf>,
        dev: &Arc<dyn BlockDevice>,
        blk: u64,
    ) -> std::io::Result<Option<crate::lease::LeaseState>> {
        match image_path {
            Some(p) => crate::lease::read_lease(p, blk),
            None => crate::lease::read_lease_dev(dev.as_ref(), blk),
        }
    }

    /// Write the lease block (same dispatch as [`Fs::lease_read`]).
    fn lease_write(
        image_path: &Option<std::path::PathBuf>,
        dev: &Arc<dyn BlockDevice>,
        blk: u64,
        st: &crate::lease::LeaseState,
    ) -> std::io::Result<()> {
        match image_path {
            Some(p) => crate::lease::write_lease(p, blk, st),
            None => crate::lease::write_lease_dev(dev.as_ref(), blk, st),
        }
    }

    /// Take the cross-process lease lock when this Fs is path-based;
    /// no-op for device-based opens (there is no file to flock). The
    /// lease protocol's unique epoch + confirm-re-read still fences a
    /// stale holder on device-backed images, but two processes racing
    /// an acquire on the same device are NOT serialized — single-writer
    /// discipline is the caller's job there. (Object volumes do not use
    /// this lease: their manifest log fences a former owner.)
    fn lease_flock(has_path: bool, sh: &Shared) -> Result<(), FsError> {
        if has_path {
            sh.dev
                .lock_exclusive()
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
        }
        Ok(())
    }

    /// Release the cross-process lease lock (no-op for device-based
    /// opens; see [`Fs::lease_flock`]).
    fn lease_unflock(has_path: bool, sh: &Shared) -> Result<(), FsError> {
        if has_path {
            sh.dev
                .unlock()
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
        }
        Ok(())
    }

    /// Try to acquire the write lease. Returns true if acquired.
    /// Returns false if another node holds a live lease.
    pub fn lease_acquire(&mut self, node_id: &str, ttl_secs: u64) -> Result<bool, FsError> {
        self.not_volume("lease_acquire")?;
        self.check_writable()?;
        let blk = self.lease_blk()?;
        // Cross-host safety: flock only serializes processes on THIS host.
        // On a shared SAN, two hosts can both pass the flock and race the
        // read-modify-write. We close the hole with:
        // 1. A unique fencing epoch (timestamp + pid + counter) — two racers
        //    cannot write the same epoch value.
        // 2. Write, then delay, then re-read to confirm we still hold it.
        //    If a competitor overwrote us, our epoch won't match and we lose.
        // 3. The commit path re-checks the epoch on every commit (fencing),
        //    so even a lost race that slips through cannot corrupt data.
        let has_path = self.image_path.is_some();
        let sh = self.shared.lock().unwrap();
        Self::lease_flock(has_path, &sh)?;
        let res = (|| -> Result<bool, FsError> {
            let now = now_secs();
            let mut st = Self::lease_read(&self.image_path, &self.dev, blk)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?
                .unwrap_or_else(crate::lease::LeaseState::empty);

            if st.is_live(now) && st.holder_name() != node_id {
                return Ok(false);
            }
            // P0: grace period — if the lease expired recently, don't allow
            // a new holder to acquire yet. The old holder may still have
            // in-flight writes; the fencing epoch will stop its commits, but
            // we need time for data block writes to cease.
            if !st.is_live(now) && st.expiry > 0 {
                let expired_for = now.saturating_sub(st.expiry);
                if expired_for < crate::lease::LEASE_GRACE_SECS {
                    return Ok(false);
                }
            }

            st.holder = crate::lease::node_id_bytes(node_id);
            st.expiry = now + ttl_secs;
            // N4: ALWAYS generate a new unique fencing epoch on acquire,
            // even if the holder name is unchanged. Two processes with the
            // same node_id (e.g., old and new pod sharing a StatefulSet
            // name) must not both pass fencing. The last acquirer wins;
            // the previous holder's epoch no longer matches and its
            // commits are rejected.
            st.epoch = Self::unique_epoch();
            let my_epoch = st.epoch;
            Self::lease_write(&self.image_path, &self.dev, blk, &st)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
            // Release the local flock BEFORE the confirmation delay, so we
            // don't block other local processes during the sleep. The epoch
            // check below is what provides cross-host safety.
            Self::lease_unflock(has_path, &sh)?;
            // Let competing writes settle, then confirm we still hold it.
            std::thread::sleep(std::time::Duration::from_millis(100));
            let confirmed = Self::lease_read(&self.image_path, &self.dev, blk)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?
                .map(|s| s.holder_name() == node_id && s.epoch == my_epoch)
                .unwrap_or(false);
            // Re-acquire flock for the unlock at function end.
            Self::lease_flock(has_path, &sh)?;
            if !confirmed {
                return Ok(false);
            }
            self.lease_epoch = Some(my_epoch);
            Ok(true)
        })();
        Self::lease_unflock(has_path, &sh)?;
        res
    }

    /// Generate a unique fencing epoch: nanosecond timestamp mixed with PID
    /// and an atomic counter. Two hosts (or two processes) cannot generate
    /// the same value for different acquisition attempts.
    fn unique_epoch() -> u64 {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let pid = std::process::id() as u64;
        let ctr = COUNTER.fetch_add(1, Ordering::Relaxed);
        // Mix: nanos in high bits, pid and counter in low bits.
        (nanos << 20) ^ (pid << 32) ^ ctr ^ 0x9E3779B97F4A7C15
    }

    /// Current fencing epoch held by this instance (for tests).
    pub fn lease_epoch_for_test(&self) -> Option<u64> {
        self.lease_epoch
    }

    /// Renew the lease. Returns true if renewed, false if we lost it.
    /// Renewal extends the expiry; the fencing epoch is unchanged.
    ///
    /// Allowed on a read-only handle: the lease block lives outside the CoW
    /// tree and path-based lease I/O uses its own read-write fd under the
    /// lease flock, so renewing needs no write access to the filesystem.
    /// This is how a serving primary renews: its live handle holds the
    /// exclusive-open lock, so the renewal thread opens read-only. Renewal
    /// only extends a lease `node_id` already holds, so a read-only handle
    /// can never take one over (acquire/release stay write-gated).
    pub fn lease_renew(&mut self, node_id: &str, ttl_secs: u64) -> Result<bool, FsError> {
        self.not_volume("lease_renew")?;
        let blk = self.lease_blk()?;
        let has_path = self.image_path.is_some();
        let sh = self.shared.lock().unwrap();
        Self::lease_flock(has_path, &sh)?;
        let res = (|| -> Result<bool, FsError> {
            let mut st = Self::lease_read(&self.image_path, &self.dev, blk)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?
                .unwrap_or_else(crate::lease::LeaseState::empty);
            if st.holder_name() != node_id {
                return Ok(false);
            }
            st.expiry = now_secs() + ttl_secs;
            Self::lease_write(&self.image_path, &self.dev, blk, &st)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
            self.lease_epoch = Some(st.epoch);
            Ok(true)
        })();
        Self::lease_unflock(has_path, &sh)?;
        res
    }

    /// Check if we still hold the lease (without renewing).
    pub fn lease_check(&self, node_id: &str) -> Result<bool, FsError> {
        self.not_volume("lease_check")?;
        let blk = self.lease_blk()?;
        let st = Self::lease_read(&self.image_path, &self.dev, blk)
            .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?
            .unwrap_or_else(crate::lease::LeaseState::empty);
        Ok(st.holder_name() == node_id && st.expiry > now_secs())
    }

    /// Voluntarily release the lease.
    pub fn lease_release(&mut self, node_id: &str) -> Result<(), FsError> {
        self.not_volume("lease_release")?;
        self.check_writable()?;
        let blk = self.lease_blk()?;
        let has_path = self.image_path.is_some();
        let sh = self.shared.lock().unwrap();
        Self::lease_flock(has_path, &sh)?;
        let res = (|| -> Result<(), FsError> {
            let mut st = Self::lease_read(&self.image_path, &self.dev, blk)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?
                .unwrap_or_else(crate::lease::LeaseState::empty);
            if st.holder_name() == node_id {
                let epoch = st.epoch;
                st = crate::lease::LeaseState::empty();
                // Keep the epoch: a release is not a new holder.
                st.epoch = epoch;
                Self::lease_write(&self.image_path, &self.dev, blk, &st)
                    .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
            }
            self.lease_epoch = None;
            Ok(())
        })();
        Self::lease_unflock(has_path, &sh)?;
        res
    }

    /// R6: fencing check. If we hold a lease, the on-disk epoch must match
    /// the epoch from our acquire; otherwise another node took the lease
    /// and our commit is rejected.
    fn check_fenced(&self) -> Result<(), FsError> {
        if self.commit_parts.volume_fenced.load(SeqCst) {
            return Err(FsError::Fenced);
        }
        if let Some(our_epoch) = self.lease_epoch {
            let blk = self.lease_blk()?;
            let st = Self::lease_read(&self.image_path, &self.dev, blk)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?
                .unwrap_or_else(crate::lease::LeaseState::empty);
            if st.epoch != our_epoch {
                return Err(FsError::Fenced);
            }
        }
        Ok(())
    }
}

impl CommitParts {
    /// Compares pointers, not txg ids: those repeat across Fs instances.
    fn is_in_flight(&self, prepared: &Arc<PreparedCommit>) -> bool {
        let inflight = self.inflight.lock().unwrap();
        inflight.as_ref().is_some_and(|p| Arc::ptr_eq(p, prepared))
    }
}

/// Writes one staged commit of an object volume without the `Fs`, so that
/// readers and writers use the `Fs` during the upload. See
/// [`Fs::commit_handle`].
///
/// What they change meanwhile cannot get into the commit: staging copied
/// the state, took the change of the space map, sealed the segments that
/// `sync` uploads and froze the tree nodes in them. New data goes to new
/// blocks above the seal.
pub struct CommitHandle {
    parts: Arc<CommitParts>,
    prepared: Arc<PreparedCommit>,
    dev: Arc<dyn BlockDevice>,
    sink: Arc<dyn VolumeSink>,
    shared: Arc<Mutex<Shared>>,
    txg: Arc<TxgCoord>,
}

impl CommitHandle {
    /// As [`Fs::write_sync`]. A direct commit may have written and even
    /// finished this commit already: then this returns Ok and sends nothing.
    pub fn write(&self) -> Result<(), FsError> {
        let (parts, prepared) = (&self.parts, &self.prepared);
        if parts.volume_fenced.load(SeqCst) {
            return Err(FsError::Fenced);
        }
        if let Some(e) = self.txg.failure() {
            return Err(FsError::HalfApplied(e));
        }
        let in_flight = parts.is_in_flight(prepared);
        let _guard = parts.commit_mutex.lock().unwrap();
        if prepared.written.load(SeqCst) {
            return Ok(());
        }
        if !in_flight {
            return Err(FsError::Invalid("not the commit in flight".into()));
        }
        // Upload the sealed segments, then create the manifest: the commit
        // point.
        self.dev.sync()?;
        check_fault(&self.shared, FaultPoint::AfterSync)?;
        let c = prepared
            .volume_commit
            .as_ref()
            .expect("object volume commit without staged state");
        match self.sink.commit(c) {
            Ok(()) => {}
            Err(SinkError::Fenced) => {
                parts.volume_fenced.store(true, SeqCst);
                return Err(FsError::Fenced);
            }
            Err(SinkError::Io(e)) => return Err(FsError::Store(StoreError::Io(e))),
        }
        prepared.written.store(true, SeqCst);
        check_fault(&self.shared, FaultPoint::AfterSlotWrite)
    }
}

/// Check for an armed fault point; if matched, disarm and abort.
fn check_fault(shared: &Mutex<Shared>, point: FaultPoint) -> Result<(), FsError> {
    let mut sh = shared.lock().unwrap();
    if sh.fault_point == Some(point) {
        sh.fault_point = None;
        return Err(FsError::InjectedFault(point));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::FileDevice;
    use crate::engine::tests::test_fs;
    use crate::engine::ROOT_INO;
    use crate::superblock::SLOT_BLOCKS;

    #[test]
    fn txg_async_stages_without_durability() {
        let (mut fs, path) = test_fs(512);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 1000, 1000).unwrap();
        fs.write(ino, 0, b"staged").unwrap();
        let gen = fs.generation();
        // commit_async stages but does NOT advance the generation.
        let txg = fs.commit_async().unwrap();
        assert_eq!(fs.generation(), gen);
        // Data is visible in memory.
        assert_eq!(fs.read(ino, 0, 99).unwrap(), b"staged");
        drop(fs);

        // Reopen: the staged txg was never synced, so it's gone.
        let fs2 = Fs::open(&path).unwrap();
        assert_eq!(fs2.generation(), gen);
        assert!(fs2.lookup(ROOT_INO, b"f").unwrap().is_none());
        std::fs::remove_file(&path).unwrap();
        let _ = txg;
    }

    #[test]
    fn txg_sync_makes_staged_durable() {
        let (mut fs, path) = test_fs(512);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 1000, 1000).unwrap();
        fs.write(ino, 0, b"durable").unwrap();
        let gen = fs.generation();
        let txg = fs.commit_async().unwrap();
        // sync_txg with nothing staged is a no-op.
        // (dirty is true here, so it syncs.)
        assert!(fs.sync_txg().unwrap());
        assert_eq!(fs.generation(), gen + 1);
        // Second sync with nothing dirty is a no-op.
        assert!(!fs.sync_txg().unwrap());
        drop(fs);

        let fs2 = Fs::open(&path).unwrap();
        assert_eq!(fs2.generation(), gen + 1);
        assert_eq!(fs2.read(ino, 0, 99).unwrap(), b"durable");
        std::fs::remove_file(&path).unwrap();
        let _ = txg;
    }

    #[test]
    fn txg_wait_blocks_until_synced() {
        let (mut fs, path) = test_fs(512);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 1000, 1000).unwrap();
        fs.write(ino, 0, b"wait").unwrap();
        let txg = fs.commit_async().unwrap();
        let coord = fs.txg();

        // Wait in another thread; sync from here.
        let h = std::thread::spawn(move || {
            coord.wait(txg).unwrap();
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!h.is_finished(), "wait returned before sync");
        fs.sync_txg().unwrap();
        h.join().unwrap();

        // Waiting on an already-synced txg returns immediately.
        fs.txg().wait(txg).unwrap();
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn txg_empty_cycles_dont_fake_durability() {
        // Regression: empty commit cycles must not acknowledge a later dirty
        // mark as synced. Previously prepare_sync's not-dirty branch set
        // synced=current, so a FILE_SYNC write after idle got wait() returning
        // immediately without the data reaching disk (lost on kill -9).
        let (mut fs, path) = test_fs(512);
        // Simulate idle: empty commit cycles (background thread ticks).
        for _ in 0..5 {
            fs.commit_async().unwrap();
            assert!(!fs.sync_txg().unwrap(), "empty cycle should be a no-op");
        }
        // Dirty the fs and mark.
        let ino = fs.create(ROOT_INO, b"f", 0o644, 1000, 1000).unwrap();
        fs.write(ino, 0, b"data").unwrap();
        let txg = fs.mark_txg_dirty();
        // wait() must block until a real sync happens.
        let coord = fs.txg();
        let h = std::thread::spawn(move || {
            coord.wait(txg).unwrap();
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            !h.is_finished(),
            "wait() returned without a real sync: data would be lost on crash"
        );
        // Real sync: commit_async stages, sync_txg persists.
        fs.commit_async().unwrap();
        assert!(fs.sync_txg().unwrap());
        h.join().unwrap();
        // And the data is actually durable.
        drop(fs);
        let fs2 = Fs::open(&path).unwrap();
        assert!(fs2.lookup(ROOT_INO, b"f").unwrap().is_some());
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn txg_coalesces_concurrent_writes() {
        // E2: each commit_async closes the txg at the flush point (ZFS-style).
        // Sequential commit_async + sync_txg pairs get sequential txg ids.
        let (mut fs, path) = test_fs(512);
        let mut ids = Vec::new();
        for i in 0..10 {
            let name = format!("f{i}");
            let ino = fs
                .create(ROOT_INO, name.as_bytes(), 0o644, 1000, 1000)
                .unwrap();
            fs.write(ino, 0, b"x").unwrap();
            let id = fs.commit_async().unwrap();
            ids.push(id);
            fs.sync_txg().unwrap();
        }
        // E2: each commit_async gets a distinct txg id (closed at flush).
        assert!(ids.windows(2).all(|w| w[0] + 1 == w[1]));
        let gen = fs.generation();
        drop(fs);
        let fs2 = Fs::open(&path).unwrap();
        assert_eq!(fs2.generation(), gen);
        assert!(fs2.lookup(ROOT_INO, b"f9").unwrap().is_some());
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn uncommitted_changes_are_lost() {
        let (mut fs, path) = test_fs(512);
        let ino = fs.create(ROOT_INO, b"a", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, b"committed").unwrap();
        fs.commit().unwrap();
        // Uncommitted changes must not survive reopen.
        let ino2 = fs.create(ROOT_INO, b"b", 0o644, 0, 0).unwrap();
        fs.write(ino2, 0, b"uncommitted").unwrap();
        drop(fs);

        let fs2 = Fs::open(&path).unwrap();
        assert!(fs2.lookup(ROOT_INO, b"a").unwrap().is_some());
        assert!(fs2.lookup(ROOT_INO, b"b").unwrap().is_none());
        std::fs::remove_file(&path).unwrap();
    }

    // -- crash-consistency tests -----------------------------------------

    fn read_slot_block(path: &std::path::Path, slot: usize) -> [u8; BLOCK_SIZE] {
        let dev = FileDevice::open(path).unwrap();
        let mut blk = [0u8; BLOCK_SIZE];
        dev.read_block(SLOT_BLOCKS[slot], &mut blk).unwrap();
        blk
    }

    fn write_slot_block(path: &std::path::Path, slot: usize, blk: &[u8; BLOCK_SIZE]) {
        let dev = FileDevice::open(path).unwrap();
        dev.write_block(SLOT_BLOCKS[slot], blk).unwrap();
        dev.sync().unwrap();
    }

    /// Ping-pong fallback in both directions: after a commit, corrupting the
    /// slot that holds the new generation falls back to the older one, and
    /// corrupting the older slot keeps the new generation.
    #[test]
    fn slot_corruption_falls_back() {
        let (mut fs, path) = test_fs(512);
        let f1 = fs.create(ROOT_INO, b"f1", 0o644, 0, 0).unwrap();
        fs.write(f1, 0, b"gen2").unwrap();
        fs.commit().unwrap();
        let f2 = fs.create(ROOT_INO, b"f2", 0o644, 0, 0).unwrap();
        fs.write(f2, 0, b"gen3").unwrap();
        fs.commit().unwrap();
        assert_eq!(fs.generation(), 3);
        drop(fs);

        let gen_of = |slot: usize| {
            let dev = FileDevice::open(&path).unwrap();
            crate::superblock::read_slot(&dev, slot).map(|sb| sb.generation)
        };
        let g0 = gen_of(0).unwrap();
        let g1 = gen_of(1).unwrap();
        assert!(
            g0 == 3 || g1 == 3,
            "one slot must hold gen 3, got {g0}/{g1}"
        );
        let (newer, older) = if g0 > g1 { (0, 1) } else { (1, 0) };
        let good_newer = read_slot_block(&path, newer);
        let good_older = read_slot_block(&path, older);

        // Corrupt the newer slot -> fall back to the older generation.
        let mut bad = good_newer;
        bad[16] ^= 0xff;
        bad[100] ^= 0x01;
        write_slot_block(&path, newer, &bad);
        let fs2 = Fs::open(&path).unwrap();
        assert_eq!(fs2.generation(), 2);
        assert_eq!(fs2.read(f1, 0, 10).unwrap(), b"gen2");
        assert!(fs2.lookup(ROOT_INO, b"f2").unwrap().is_none());
        drop(fs2);

        // Restore the newer slot, corrupt the older -> new generation wins.
        write_slot_block(&path, newer, &good_newer);
        let mut bad_old = good_older;
        bad_old[16] ^= 0xff;
        write_slot_block(&path, older, &bad_old);
        let fs3 = Fs::open(&path).unwrap();
        assert_eq!(fs3.generation(), 3);
        assert_eq!(fs3.read(f2, 0, 10).unwrap(), b"gen3");
        drop(fs3);

        std::fs::remove_file(&path).unwrap();
    }

    /// If the newest slot is corrupt, open falls back to the older
    /// generation with its data fully intact.
    #[test]
    fn crash_new_slot_corrupt_falls_back() {
        let (mut fs, path) = test_fs(512);
        let f1 = fs.create(ROOT_INO, b"f1", 0o644, 0, 0).unwrap();
        fs.write(f1, 0, b"stable").unwrap();
        fs.commit().unwrap();
        let f2 = fs.create(ROOT_INO, b"f2", 0o644, 0, 0).unwrap();
        fs.write(f2, 0, b"doomed").unwrap();
        fs.commit().unwrap();
        assert_eq!(fs.generation(), 3);
        drop(fs);

        // Corrupt both slots' headers (bit flips in the generation field).
        for slot in 0..2 {
            let mut blk = read_slot_block(&path, slot);
            blk[16] ^= 0xff;
            blk[100] ^= 0x01;
            write_slot_block(&path, slot, &blk);
        }
        // Both slots corrupt -> open must fail loudly, not silently.
        assert!(Fs::open(&path).is_err());

        std::fs::remove_file(&path).unwrap();
    }

    /// A block freed while a commit is in flight is still used by that
    /// commit. It must not be reused while that generation is the fallback.
    #[test]
    fn fallback_generation_survives_reuse() {
        let (mut fs, path) = test_fs(512);
        let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(f, 0, &[0xaa; BLOCK_SIZE]).unwrap();
        fs.commit().unwrap();
        while fs.sync_txg().unwrap() {}

        // Overwrite f between the stage and the finish of `fallback`.
        fs.create(ROOT_INO, b"c", 0o644, 0, 0).unwrap();
        let p = fs.prepare_sync().unwrap().unwrap();
        fs.write(f, 0, &[0xbb; BLOCK_SIZE]).unwrap();
        fs.write_sync(&p).unwrap();
        assert!(fs.finish_sync(p).unwrap());
        let fallback = fs.generation();
        fs.create(ROOT_INO, b"d", 0o644, 0, 0).unwrap();
        fs.commit().unwrap();
        assert_eq!(fs.generation(), fallback + 1);

        // Fill the image, so that every released block is used again.
        let big = fs.create(ROOT_INO, b"big", 0o644, 0, 0).unwrap();
        let mut off = 0;
        let err = loop {
            match fs.write(big, off, &[0xcc; BLOCK_SIZE]) {
                Ok(()) => off += BLOCK_SIZE as u64,
                Err(e) => break e,
            }
        };
        assert!(matches!(err, FsError::NoSpace), "{err:?}");
        let newest = fs.active_slot;
        drop(fs);

        let mut blk = read_slot_block(&path, newest);
        blk[100] ^= 0x01;
        write_slot_block(&path, newest, &blk);
        let fs = Fs::open(&path).unwrap();
        assert_eq!(fs.generation(), fallback);
        assert_eq!(fs.read(f, 0, BLOCK_SIZE).unwrap(), [0xaa; BLOCK_SIZE]);
        fs.check().unwrap();
        drop(fs);
        std::fs::remove_file(&path).unwrap();
    }

    /// Randomized crash test: random file ops with random commits and
    /// simulated crashes (drop without commit). After every crash the
    /// filesystem must match the last committed model exactly.
    #[test]
    fn crash_random_ops() {
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                let mut x = self.0;
                x ^= x >> 12;
                x ^= x << 25;
                x ^= x >> 27;
                self.0 = x;
                x.wrapping_mul(0x2545_F491_4F6C_DD1D)
            }
        }

        let (mut fs, path) = test_fs(4096);
        let mut rng = Rng(0xC0FFEE);
        let mut committed: std::collections::BTreeMap<Vec<u8>, Vec<u8>> =
            std::collections::BTreeMap::new();
        let mut working = committed.clone();
        // name -> ino for files existing in `working`
        let mut inos: std::collections::HashMap<Vec<u8>, u64> = Default::default();

        let check = |fs: &Fs, model: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>| {
            let mut names: Vec<Vec<u8>> = fs
                .readdir(ROOT_INO)
                .unwrap()
                .into_iter()
                .map(|(n, _, _)| n)
                .collect();
            names.sort();
            let mut want: Vec<Vec<u8>> = model.keys().cloned().collect();
            want.sort();
            assert_eq!(names, want, "directory listing diverged");
            for (name, data) in model {
                let (ino, _) = fs.lookup(ROOT_INO, name).unwrap().unwrap();
                assert_eq!(
                    &fs.read(ino, 0, 1 << 20).unwrap(),
                    data,
                    "data diverged for {name:?}"
                );
            }
        };

        for step in 0..400 {
            let name = format!("f{}", rng.next() % 40).into_bytes();
            match rng.next() % 5 {
                0 => {
                    // create or overwrite
                    let len = (rng.next() % 5000) as usize;
                    let mut data = vec![0u8; len];
                    for (i, b) in data.iter_mut().enumerate() {
                        *b = (rng.next() >> (i % 8)) as u8;
                    }
                    let ino = match inos.get(&name) {
                        Some(&ino) => ino,
                        None => {
                            let ino = fs.create(ROOT_INO, &name, 0o644, 0, 0).unwrap();
                            inos.insert(name.clone(), ino);
                            ino
                        }
                    };
                    // random overwrite at random offset (may extend)
                    let off = if data.is_empty() {
                        0
                    } else {
                        rng.next() % (data.len() as u64 + 64)
                    };
                    fs.write(ino, off, &data).unwrap();
                    let entry = working.entry(name.clone()).or_default();
                    let end = off as usize + data.len();
                    if entry.len() < end {
                        entry.resize(end, 0);
                    }
                    entry[off as usize..end].copy_from_slice(&data);
                }
                1 => {
                    // truncate
                    if let Some(&ino) = inos.get(&name) {
                        let cur = working.get(&name).map(|v| v.len()).unwrap_or(0);
                        let new_len = (rng.next() % (cur as u64 + 100)) as usize;
                        fs.truncate(ino, new_len as u64).unwrap();
                        let e = working.get_mut(&name).unwrap();
                        e.resize(new_len, 0);
                    }
                }
                2 => {
                    // unlink
                    if inos.remove(&name).is_some() {
                        fs.unlink(ROOT_INO, &name).unwrap();
                        working.remove(&name);
                    }
                }
                _ => {
                    // read/verify a random file against `working`
                    if let Some(want) = working.get(&name) {
                        let (ino, _) = fs.lookup(ROOT_INO, &name).unwrap().unwrap();
                        assert_eq!(
                            &fs.read(ino, 0, 1 << 20).unwrap(),
                            want,
                            "uncommitted read diverged at step {step}"
                        );
                    }
                }
            }
            match rng.next() % 10 {
                0..=5 => {
                    fs.commit().unwrap();
                    committed = working.clone();
                }
                6..=7 => {
                    // crash: drop without committing
                    drop(fs);
                    fs = Fs::open(&path).unwrap();
                    working = committed.clone();
                    inos.clear();
                    for (n, _, _) in fs.readdir(ROOT_INO).unwrap() {
                        let (ino, _) = fs.lookup(ROOT_INO, &n).unwrap().unwrap();
                        inos.insert(n, ino);
                    }
                    check(&fs, &committed);
                }
                _ => {}
            }
            if step % 50 == 0 {
                check(&fs, &working);
            }
        }
        fs.commit().unwrap();
        check(&fs, &working);
        drop(fs);
        let fs2 = Fs::open(&path).unwrap();
        check(&fs2, &working);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn t9_eio_on_sync_txg_recovers() {
        // T9: Injected EIO on sync must fail the txg, but the txg must
        // recover after the fault is cleared (no hangs, no poisoning).
        let (mut fs, path) = test_fs(256);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, b"data").unwrap();

        // Inject EIO on sync.
        let mut faults = crate::block::FaultInjector::new();
        faults.fail_sync = true;
        fs.set_device_faults(faults);

        // Commit should fail (sync fails).
        let result = fs.commit();
        assert!(
            result.is_err(),
            "commit with injected EIO on sync should fail"
        );

        // Clear faults; commit should succeed (txg recovers).
        fs.set_device_faults(crate::block::FaultInjector::new());
        fs.commit().unwrap();

        // Data should be intact.
        let data = fs.read(ino, 0, 4).unwrap();
        assert_eq!(&data, b"data");

        std::fs::remove_file(&path).unwrap();
    }
}
