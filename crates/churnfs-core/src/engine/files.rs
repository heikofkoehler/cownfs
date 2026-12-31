//! File contents and attributes: read, write, truncate, setattr, quotas
//! and extended attributes.

use super::{
    check_new_size, write_end, Extent, ExtentKey, ExtentTree, Fs, FsError, Inode, SetAttrs,
    FTYPE_FILE, FTYPE_SYMLINK, ROOT_INO, XATTR_FILE,
};
use crate::block::BlockDevice;
use crate::checksum::checksum32;
use crate::store::StoreError;
use crate::BLOCK_SIZE;
use std::collections::HashMap;

/// Extents removed per step of a delete or truncate.
const EXTENT_BATCH: usize = 1024;

/// Files with readahead state, at most.
const READAHEAD_INODES: usize = 10_000;

/// Sequential readahead state of the files read last:
/// ino -> (end of the last read, readahead size). When `young` is full it
/// becomes `old`, and what was in `old` and not used since is forgotten.
#[derive(Default)]
pub(super) struct ReadAhead {
    young: HashMap<u64, (u64, u64)>,
    old: HashMap<u64, (u64, u64)>,
}

impl ReadAhead {
    fn get(&self, ino: u64) -> Option<(u64, u64)> {
        self.young.get(&ino).or_else(|| self.old.get(&ino)).copied()
    }

    fn insert(&mut self, ino: u64, state: (u64, u64)) {
        if self.young.len() >= READAHEAD_INODES / 2 && !self.young.contains_key(&ino) {
            self.old = std::mem::take(&mut self.young);
        }
        self.old.remove(&ino);
        self.young.insert(ino, state);
    }

    pub(super) fn remove(&mut self, ino: u64) {
        self.young.remove(&ino);
        self.old.remove(&ino);
    }
}

/// Shared read path for the live trees and snapshot views.
pub(super) fn read_from(
    extents: &ExtentTree,
    dev: &dyn BlockDevice,
    inode: &Inode,
    ino: u64,
    offset: u64,
    len: usize,
) -> Result<Vec<u8>, FsError> {
    if inode.ftype != FTYPE_FILE && inode.ftype != FTYPE_SYMLINK {
        return Err(FsError::NotFile);
    }
    let end = offset.saturating_add(len as u64).min(inode.size);
    if offset >= end {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity((end - offset) as usize);

    // P4: no lock is held across this read. The extent mapping is fetched
    // with one range scan under a single brief arena-lock acquisition;
    // data I/O goes straight to the device via &self (positional pread),
    // so concurrent readers scale instead of serializing on the Shared
    // mutex.

    // A4: gather extents, group contiguous physical blocks, read each run
    // in a single syscall.
    let start_blk = offset / BLOCK_SIZE as u64;
    let end_blk = (end - 1) / BLOCK_SIZE as u64;
    // Collect (file_blk, phys_blk, cksum) for the range.
    //
    // P4: one range scan under a single arena-lock acquisition, not a
    // point lookup per block. A 1 MiB read does 256 point lookups; the
    // per-lookup root-to-leaf walk (~20us in debug) dominated the read
    // and serialized all readers on the extent arena's mutex. The scan
    // descends once and walks the leaves.
    let entries = extents.range(
        &ExtentKey {
            ino,
            off: start_blk,
        },
        &ExtentKey { ino, off: end_blk },
    )?;
    let mut mappings = Vec::with_capacity((end_blk - start_blk + 1) as usize);
    let mut idx = 0;
    for blk_off in start_blk..=end_blk {
        while idx < entries.len() && entries[idx].0.off < blk_off {
            idx += 1;
        }
        if idx < entries.len() && entries[idx].0.off == blk_off {
            let ext = &entries[idx].1;
            mappings.push((blk_off, ext.blk, ext.cksum));
            idx += 1;
        } else {
            mappings.push((blk_off, u64::MAX, 0)); // hole
        }
    }
    // Group contiguous physical blocks (skip holes).
    let mut i = 0;
    while i < mappings.len() {
        let (fblk, pblk, _cksum) = mappings[i];
        if pblk == u64::MAX {
            // Hole: emit zeros.
            let in_blk = if fblk == start_blk {
                (offset % BLOCK_SIZE as u64) as usize
            } else {
                0
            };
            let n = if fblk == end_blk {
                ((end - 1) % BLOCK_SIZE as u64) as usize + 1 - in_blk
            } else {
                BLOCK_SIZE - in_blk
            };
            out.extend(std::iter::repeat(0).take(n));
            i += 1;
            continue;
        }
        // Find contiguous run.
        let mut run_len = 1;
        while i + run_len < mappings.len() {
            let (_, npblk, _) = mappings[i + run_len];
            let (_, pblk_prev, _) = mappings[i + run_len - 1];
            if npblk == u64::MAX || npblk != pblk_prev + 1 {
                break;
            }
            run_len += 1;
        }
        // Read the run in one syscall.
        let mut buf = vec![0u8; run_len * BLOCK_SIZE];
        dev.read_blocks(pblk, &mut buf).map_err(StoreError::Io)?;
        // Verify checksums and copy out.
        for j in 0..run_len {
            let (fblk_j, _, cksum_j) = mappings[i + j];
            let blk_data = &buf[j * BLOCK_SIZE..(j + 1) * BLOCK_SIZE];
            if cksum_j != 0 {
                let actual = checksum32(blk_data);
                if actual != cksum_j {
                    let (_, pblk_j, _) = mappings[i + j];
                    return Err(FsError::Corrupt(format!(
                        "data block {} checksum mismatch: expected {:08x}, got {:08x}",
                        pblk_j, cksum_j, actual
                    )));
                }
            }
            let in_blk = if fblk_j == start_blk {
                (offset % BLOCK_SIZE as u64) as usize
            } else {
                0
            };
            let n = if fblk_j == end_blk {
                ((end - 1) % BLOCK_SIZE as u64) as usize + 1 - in_blk
            } else {
                BLOCK_SIZE - in_blk
            };
            out.extend_from_slice(&blk_data[in_blk..in_blk + n]);
        }
        i += run_len;
    }
    Ok(out)
}

impl Fs {
    // -- quotas ------------------------------------------------------------

    /// Set a per-UID block quota (0 = no limit). In-memory only.
    pub fn set_quota(&mut self, uid: u32, max_blocks: u64) -> Result<(), FsError> {
        self.check_writable()?;
        if max_blocks == 0 {
            self.quotas.remove(&uid);
        } else {
            self.quotas.insert(uid, max_blocks);
        }
        Ok(())
    }

    /// Get the block quota for a UID (None = no limit).
    pub fn get_quota(&self, uid: u32) -> Option<u64> {
        self.quotas.get(&uid).copied()
    }

    /// Current block usage for a UID.
    pub fn quota_usage(&self, uid: u32) -> u64 {
        self.quota_usage.get(&uid).copied().unwrap_or(0)
    }

    /// Blocks charged for a file of `size` bytes (data + 1 for the inode).
    pub(super) fn blocks_for_size(size: u64) -> u64 {
        size.div_ceil(BLOCK_SIZE as u64) + 1
    }

    /// Fail with QuotaExceeded if `uid` adding `new_blocks` would exceed
    /// its quota. No-op if the uid has no quota.
    pub(super) fn check_quota(&self, uid: u32, new_blocks: u64) -> Result<(), FsError> {
        if let Some(&limit) = self.quotas.get(&uid) {
            let used = self.quota_usage(uid);
            if used + new_blocks > limit {
                return Err(FsError::QuotaExceeded);
            }
        }
        Ok(())
    }

    /// Add `delta` blocks to `uid`'s usage.
    pub(super) fn add_usage(&mut self, uid: u32, delta: u64) {
        self.changes += 1;
        *self.quota_usage.entry(uid).or_insert(0) += delta;
    }

    /// Subtract `delta` blocks from `uid`'s usage (saturating).
    pub(super) fn sub_usage(&mut self, uid: u32, delta: u64) {
        self.changes += 1;
        let e = self.quota_usage.entry(uid).or_insert(0);
        *e = e.saturating_sub(delta);
    }

    /// Rebuild per-UID usage by scanning all inodes. Called on open.
    pub(super) fn rebuild_quota_usage(&mut self) -> Result<(), FsError> {
        self.quota_usage.clear();
        for (_ino, inode) in self.inodes.to_sorted_vec().map_err(FsError::Store)? {
            let blocks = Self::blocks_for_size(inode.size);
            *self.quota_usage.entry(inode.uid).or_insert(0) += blocks;
        }
        Ok(())
    }

    // -- xattrs ------------------------------------------------------------

    /// S3: load xattrs from the backing file on first access.
    fn ensure_xattrs(&mut self) -> Result<(), FsError> {
        if self.xattrs_loaded {
            return Ok(());
        }
        self.load_xattrs()?;
        self.xattrs_loaded = true;
        Ok(())
    }

    /// Set an extended attribute on an inode.
    pub fn setxattr(&mut self, ino: u64, name: &[u8], value: &[u8]) -> Result<(), FsError> {
        self.change(|fs| fs.do_setxattr(ino, name, value))
    }

    fn do_setxattr(&mut self, ino: u64, name: &[u8], value: &[u8]) -> Result<(), FsError> {
        self.ensure_xattrs()?;
        // Verify the inode exists.
        self.getattr(ino)?;
        if name.is_empty() || name.len() > 255 {
            return Err(FsError::Invalid("bad xattr name".into()));
        }
        if value.len() > 65536 {
            return Err(FsError::Invalid("xattr value too large".into()));
        }
        self.changes += 1;
        self.xattrs.insert((ino, name.to_vec()), value.to_vec());
        self.persist_xattrs()?;
        Ok(())
    }

    /// Get an extended attribute. Returns None if not set.
    pub fn getxattr(&mut self, ino: u64, name: &[u8]) -> Result<Option<Vec<u8>>, FsError> {
        self.ensure_xattrs()?;
        self.getattr(ino)?;
        Ok(self.xattrs.get(&(ino, name.to_vec())).cloned())
    }

    /// List xattr names on an inode.
    pub fn listxattrs(&mut self, ino: u64) -> Result<Vec<Vec<u8>>, FsError> {
        self.ensure_xattrs()?;
        self.getattr(ino)?;
        Ok(self
            .xattrs
            .keys()
            .filter(|(i, _)| *i == ino)
            .map(|(_, n)| n.clone())
            .collect())
    }

    /// Remove an extended attribute. Returns None if not set.
    pub fn removexattr(&mut self, ino: u64, name: &[u8]) -> Result<bool, FsError> {
        self.change(|fs| fs.do_removexattr(ino, name))
    }

    fn do_removexattr(&mut self, ino: u64, name: &[u8]) -> Result<bool, FsError> {
        self.ensure_xattrs()?;
        self.getattr(ino)?;
        let removed = self.xattrs.remove(&(ino, name.to_vec())).is_some();
        if removed {
            self.changes += 1;
            self.persist_xattrs()?;
        }
        Ok(removed)
    }

    /// Serialize the xattr map into the hidden `.xattrs` file.
    pub(super) fn persist_xattrs(&mut self) -> Result<(), FsError> {
        let mut buf = Vec::new();
        for ((ino, name), value) in &self.xattrs {
            buf.extend_from_slice(&ino.to_le_bytes());
            buf.extend_from_slice(&(name.len() as u32).to_le_bytes());
            buf.extend_from_slice(name);
            buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
            buf.extend_from_slice(value);
        }
        // Truncate and rewrite.
        let ino = self.xattr_file_ino()?;
        self.truncate_raw(ino, 0)?;
        self.write_raw(ino, 0, &buf)?;
        Ok(())
    }

    /// Load xattrs from the hidden `.xattrs` file. Called on open.
    fn load_xattrs(&mut self) -> Result<(), FsError> {
        self.xattrs.clear();
        let ino = match self.lookup(ROOT_INO, XATTR_FILE)? {
            Some((ino, _)) => ino,
            None => return Ok(()), // old image without xattr file
        };
        let size = self.getattr(ino)?.size;
        if size == 0 {
            return Ok(());
        }
        let data = self.read(ino, 0, size as usize)?;
        let mut pos = 0;
        while pos + 8 + 4 <= data.len() {
            let ino = u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap());
            pos += 8;
            let nlen = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + nlen + 4 > data.len() {
                break;
            }
            let name = data[pos..pos + nlen].to_vec();
            pos += nlen;
            let vlen = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + vlen > data.len() {
                break;
            }
            let value = data[pos..pos + vlen].to_vec();
            pos += vlen;
            self.xattrs.insert((ino, name), value);
        }
        Ok(())
    }

    /// Get (or create) the `.xattrs` file inode.
    fn xattr_file_ino(&mut self) -> Result<u64, FsError> {
        if let Some((ino, _)) = self.lookup(ROOT_INO, XATTR_FILE)? {
            return Ok(ino);
        }
        // Create it (owned by root, hidden from NFS readdir).
        self.create(ROOT_INO, XATTR_FILE, 0o600, 0, 0)
    }

    // -- metadata ops ------------------------------------------------------

    pub fn getattr(&self, ino: u64) -> Result<Inode, FsError> {
        self.inodes.get(&ino)?.ok_or(FsError::NotFound)
    }

    pub fn setattr(&mut self, ino: u64, attrs: &SetAttrs) -> Result<(), FsError> {
        self.change(|fs| fs.do_setattr(ino, attrs))
    }

    fn do_setattr(&mut self, ino: u64, attrs: &SetAttrs) -> Result<(), FsError> {
        if let Some(size) = attrs.size {
            self.truncate(ino, size)?;
        }
        let mut inode = self.getattr(ino)?;
        if let Some(m) = attrs.mode {
            inode.mode = m & 0o7777;
        }
        if let Some(u) = attrs.uid {
            if u != inode.uid {
                // Transfer quota usage to the new owner. T2: check the new
                // owner's quota BEFORE debiting the old owner, so a
                // QuotaExceeded leaves accounting unchanged (atomic).
                let blocks = Self::blocks_for_size(inode.size);
                self.check_quota(u, blocks)?;
                self.sub_usage(inode.uid, blocks);
                self.add_usage(u, blocks);
                inode.uid = u;
            }
        }
        if let Some(g) = attrs.gid {
            inode.gid = g;
        }
        let now = self.now();
        inode.atime = attrs.atime.unwrap_or(inode.atime);
        // Only the content's age; a new size has set it above.
        inode.mtime = attrs.mtime.unwrap_or(inode.mtime);
        inode.ctime = now;
        self.inodes.insert(ino, inode)?;
        Ok(())
    }

    // -- data ops ----------------------------------------------------------

    pub fn read(&self, ino: u64, offset: u64, len: usize) -> Result<Vec<u8>, FsError> {
        let inode = self.getattr(ino)?;

        // A4: Sequential readahead. If this read starts where the last one
        // for this inode ended, it's a sequential scan: prefetch ahead.
        // Start at 64KB, double on each sequential read, cap at 1MB.
        // Random reads reset the readahead to 0.
        const RA_INITIAL: u64 = 64 * 1024;
        const RA_MAX: u64 = 1024 * 1024;

        let fetch_len = {
            let mut ra = self.readahead.lock().unwrap();
            let (last_end, last_ra) = ra.get(ino).unwrap_or((u64::MAX, 0));
            let new_ra = if offset == last_end {
                // Sequential: double (or start at initial).
                if last_ra == 0 {
                    RA_INITIAL
                } else {
                    (last_ra * 2).min(RA_MAX)
                }
            } else {
                // Random access: no readahead.
                0
            };
            // Record the end of the *requested* range (not including
            // readahead) so the next sequential check is accurate.
            ra.insert(ino, (offset.saturating_add(len as u64), new_ra));
            // Extend the fetch to cover readahead, clamped to file size.
            // read_from() also clamps to inode.size, so this is safe.
            let max_end = offset
                .saturating_add(len as u64)
                .saturating_add(new_ra)
                .min(inode.size);
            max_end.saturating_sub(offset) as usize
        };

        let mut data = read_from(
            &self.extents,
            self.dev.as_ref(),
            &inode,
            ino,
            offset,
            fetch_len,
        )?;
        // Truncate to the requested length; the extra data was only for
        // warming the page cache.
        data.truncate(len);
        Ok(data)
    }

    /// Get the physical block numbers for a file's extents, in file order.
    /// For testing fragmentation.
    pub fn debug_extent_blocks(&self, ino: u64) -> Result<Vec<u64>, FsError> {
        self.getattr(ino)?;
        let (lo, hi) = (ExtentKey { ino, off: 0 }, ExtentKey { ino, off: u64::MAX });
        let extents = self.extents.range(&lo, &hi)?;
        Ok(extents.into_iter().map(|(_, ext)| ext.blk).collect())
    }

    /// Copy-on-write write: touched blocks are always freshly allocated;
    /// old blocks are freed (P3: unless a snapshot still references them).
    /// Write file data. Only regular files are writable: writing to a
    /// symlink or directory returns `NotFile` (POSIX has no write-to-symlink;
    /// `open(O_WRONLY)` follows the link). `symlink()` uses `write_raw()`.
    pub fn write(&mut self, ino: u64, offset: u64, data: &[u8]) -> Result<(), FsError> {
        self.change(|fs| fs.do_write(ino, offset, data))
    }

    fn do_write(&mut self, ino: u64, offset: u64, data: &[u8]) -> Result<(), FsError> {
        if data.is_empty() {
            return Ok(());
        }
        let inode = self.getattr(ino)?;
        if inode.ftype != FTYPE_FILE {
            return Err(FsError::NotFile);
        }
        self.write_raw(ino, offset, data)
    }

    /// Write without the file-type check (for symlink creation and the
    /// xattr backing file).
    pub(super) fn write_raw(&mut self, ino: u64, offset: u64, data: &[u8]) -> Result<(), FsError> {
        if data.is_empty() {
            return Ok(());
        }
        let end = write_end(offset, data.len())?;
        let mut inode = self.getattr(ino)?;
        // Quota: check the growth (extension) before allocating.
        let old_blocks = Self::blocks_for_size(inode.size);
        let new_size = end.max(inode.size);
        let new_blocks = Self::blocks_for_size(new_size);
        if new_blocks > old_blocks {
            self.check_quota(inode.uid, new_blocks - old_blocks)?;
        }
        let mut pos = 0usize;
        let mut last_blk: Option<u64> = None;
        while pos < data.len() {
            let foff = offset + pos as u64;
            let blk_off = foff / BLOCK_SIZE as u64;
            let in_blk = (foff % BLOCK_SIZE as u64) as usize;
            let n = (BLOCK_SIZE - in_blk).min(data.len() - pos);
            let key = ExtentKey { ino, off: blk_off };
            let old = self.extents.get(&key)?;
            // A3: in-place overwrite if the block was allocated in the current
            // txg (not yet committed, so no crash-safety issue) and is not
            // pinned by a snapshot. Otherwise CoW (allocate new).
            // S3: ensure the lazy pinned set is built before checking.
            self.ensure_pinned()?;
            let pinned = self.snapshot_pinned.as_ref().unwrap();
            match old {
                Some(ext)
                    if self.txg_allocated.lock().unwrap().contains(&ext.blk)
                        && pinned.binary_search(&ext.blk).is_err() =>
                {
                    // In-place: reuse the block.
                    let blk = ext.blk;
                    let mut buf = [0u8; BLOCK_SIZE];
                    self.read_block(blk, &mut buf)?;
                    buf[in_blk..in_blk + n].copy_from_slice(&data[pos..pos + n]);
                    // A failed write may leave the block torn.
                    self.changes += 1;
                    self.write_block(blk, &buf)?;
                    let cksum = checksum32(&buf);
                    let new_ext = Extent {
                        blk,
                        len: ext.len,
                        cksum,
                    };
                    self.extents.insert(key, new_ext)?;
                    last_blk = Some(blk);
                    pos += n;
                    continue;
                }
                _ => {
                    // CoW path. Read the old block before the first change.
                    let mut buf = [0u8; BLOCK_SIZE];
                    if let Some(ext) = &old {
                        self.read_block(ext.blk, &mut buf)?;
                    }
                    let new_blk = match last_blk {
                        Some(lb) => self.alloc_block_hint(lb + 1)?,
                        None => self.alloc_block()?,
                    };
                    last_blk = Some(new_blk);
                    buf[in_blk..in_blk + n].copy_from_slice(&data[pos..pos + n]);
                    self.write_block(new_blk, &buf)?;
                    let cksum = checksum32(&buf);
                    self.extents.insert(
                        key,
                        Extent {
                            blk: new_blk,
                            len: 1,
                            cksum,
                        },
                    )?;
                    if let Some(ext) = old {
                        self.free_block(ext.blk)?;
                    }
                    pos += n;
                    continue;
                }
            };
        }
        let old_size = inode.size;
        if end > inode.size {
            inode.size = end;
        }
        let now = self.now();
        inode.mtime = now;
        inode.ctime = now;
        let uid = inode.uid;
        self.inodes.insert(ino, inode)?;
        // Quota: account for growth.
        let grown = Self::blocks_for_size(end.max(old_size)) - Self::blocks_for_size(old_size);
        if grown > 0 {
            self.add_usage(uid, grown);
        }
        // P9: track dirty bytes for backpressure.
        self.dirty_bytes
            .fetch_add(data.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Resize a regular file. Symlinks and directories return `NotFile`
    /// (POSIX: ftruncate on a symlink is not possible).
    pub fn truncate(&mut self, ino: u64, size: u64) -> Result<(), FsError> {
        self.change(|fs| fs.do_truncate(ino, size))
    }

    fn do_truncate(&mut self, ino: u64, size: u64) -> Result<(), FsError> {
        let inode = self.getattr(ino)?;
        if inode.ftype != FTYPE_FILE {
            return Err(FsError::NotFile);
        }
        self.truncate_raw(ino, size)
    }

    /// Free every block of `ino` from file block `first` on. Takes time for
    /// the blocks that exist, not for the size of the file. Call
    /// `ensure_pinned` before the first change of the operation.
    pub(super) fn remove_extents_from(&mut self, ino: u64, first: u64) -> Result<(), FsError> {
        let (lo, hi) = (
            ExtentKey { ino, off: first },
            ExtentKey { ino, off: u64::MAX },
        );
        loop {
            // What an earlier step found is gone, so start at `lo` again.
            let batch = self.extents.range_limit(&lo, &hi, EXTENT_BATCH)?;
            for (key, _) in &batch {
                if let Some(ext) = self.extents.remove(key)? {
                    self.free_block(ext.blk)?;
                }
            }
            if batch.len() < EXTENT_BATCH {
                return Ok(());
            }
        }
    }

    fn truncate_raw(&mut self, ino: u64, size: u64) -> Result<(), FsError> {
        let mut inode = self.getattr(ino)?;
        let old_size = inode.size;
        check_new_size(old_size, size)?;
        let uid = inode.uid;
        if size < old_size {
            self.ensure_pinned()?;
            let first_gone = size.div_ceil(BLOCK_SIZE as u64);
            self.remove_extents_from(ino, first_gone)?;
            if size % BLOCK_SIZE as u64 != 0 && first_gone > 0 {
                // Zero the tail of the new last block (CoW: never modify a
                // live data block in place).
                let blk_off = first_gone - 1;
                if let Some(ext) = self.extents.get(&ExtentKey { ino, off: blk_off })? {
                    let mut buf = [0u8; BLOCK_SIZE];
                    self.read_block(ext.blk, &mut buf)?;
                    buf[(size % BLOCK_SIZE as u64) as usize..].fill(0);
                    let nb = self.alloc_block()?;
                    self.write_block(nb, &buf)?;
                    let cksum = checksum32(&buf);
                    self.extents.insert(
                        ExtentKey { ino, off: blk_off },
                        Extent {
                            blk: nb,
                            len: 1,
                            cksum,
                        },
                    )?;
                    self.free_block(ext.blk)?;
                }
            }
            inode.size = size;
        } else if size > inode.size {
            // Growing: check quota for the new blocks.
            let old_blocks = Self::blocks_for_size(old_size);
            let new_blocks = Self::blocks_for_size(size);
            if new_blocks > old_blocks {
                self.check_quota(uid, new_blocks - old_blocks)?;
            }
            inode.size = size; // holes read as zeros
        }
        let now = self.now();
        inode.mtime = now;
        inode.ctime = now;
        self.inodes.insert(ino, inode)?;
        // Quota: account for the size delta.
        let old_blocks = Self::blocks_for_size(old_size);
        let new_blocks = Self::blocks_for_size(size);
        if new_blocks > old_blocks {
            self.add_usage(uid, new_blocks - old_blocks);
        } else if old_blocks > new_blocks {
            self.sub_usage(uid, old_blocks - new_blocks);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::tests::test_fs;
    use crate::engine::MAX_FILE_SIZE;

    #[test]
    fn readahead_state_is_bounded() {
        let mut ra = ReadAhead::default();
        let stream = 1_000_000;
        ra.insert(stream, (0, 7));
        for ino in 0..50_000 {
            ra.insert(ino, (ino, 0));
            assert!(ra.young.len() + ra.old.len() <= READAHEAD_INODES);
            assert_eq!(ra.get(ino), Some((ino, 0)));
            // A file that is read all the time is never forgotten.
            if ino % 1000 == 0 {
                let (_, window) = ra.get(stream).expect("the stream was forgotten");
                assert_eq!(window, 7);
                ra.insert(stream, (ino, 7));
            }
        }
        assert_eq!(ra.get(0), None, "the oldest are forgotten");
        // One entry per file, wherever it was.
        ra.remove(49_999);
        ra.remove(stream);
        assert_eq!((ra.get(49_999), ra.get(stream)), (None, None));
    }

    #[test]
    fn readahead_state_goes_with_the_file() {
        let (mut fs, path) = test_fs(512);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.link(ino, ROOT_INO, b"g").unwrap();
        fs.write(ino, 0, &[1; 9000]).unwrap();
        fs.read(ino, 0, 4096).unwrap();
        fs.unlink(ROOT_INO, b"f").unwrap();
        assert!(fs.readahead.lock().unwrap().get(ino).is_some());
        fs.unlink(ROOT_INO, b"g").unwrap();
        assert!(fs.readahead.lock().unwrap().get(ino).is_none());
        std::fs::remove_file(&path).unwrap();
    }

    /// What a refused write or truncate must leave as it was.
    fn state(fs: &Fs, ino: u64) -> (Inode, u64, u64, usize, u64) {
        (
            fs.getattr(ino).unwrap(),
            fs.quota_usage(1000),
            fs.free_block_count(),
            fs.debug_extent_blocks(ino).unwrap().len(),
            fs.changes,
        )
    }

    #[test]
    fn writes_and_truncates_stop_at_the_maximum_size() {
        let (mut fs, path) = test_fs(512);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 1000, 0).unwrap();
        fs.write(ino, 0, b"data").unwrap();
        let before = state(&fs, ino);
        for (offset, len) in [
            (u64::MAX - 10, 100),
            (u64::MAX, 1),
            (MAX_FILE_SIZE - 1, 2),
            (MAX_FILE_SIZE, 1),
        ] {
            let e = fs.write(ino, offset, &vec![1; len]).unwrap_err();
            assert!(matches!(e, FsError::FileTooBig), "{offset}: {e:?}");
        }
        for size in [MAX_FILE_SIZE + 1, u64::MAX] {
            let e = fs.truncate(ino, size).unwrap_err();
            assert!(matches!(e, FsError::FileTooBig), "{size}: {e:?}");
            let attrs = SetAttrs {
                size: Some(size),
                mode: Some(0),
                ..Default::default()
            };
            assert!(fs.setattr(ino, &attrs).is_err());
        }
        fs.write(ino, u64::MAX, b"").unwrap();
        assert_eq!(state(&fs, ino), before);

        fs.write(ino, MAX_FILE_SIZE - 2, b"ab").unwrap();
        assert_eq!(fs.getattr(ino).unwrap().size, MAX_FILE_SIZE);
        assert_eq!(fs.read(ino, MAX_FILE_SIZE - 2, 9).unwrap(), b"ab");
        fs.truncate(ino, 2).unwrap();
        fs.truncate(ino, MAX_FILE_SIZE).unwrap();
        assert_eq!(fs.read(ino, 0, 4).unwrap(), b"da\0\0");
        std::fs::remove_file(&path).unwrap();
    }

    /// Before there was a limit a client could make such a file. It must
    /// not become a trap.
    #[test]
    fn a_file_above_the_maximum_can_be_read_shrunk_and_deleted() {
        let (mut fs, path) = test_fs(512);
        let mut inos = Vec::new();
        for (name, size) in [(b"a", u64::MAX), (b"b", MAX_FILE_SIZE + 5000)] {
            let ino = fs.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
            fs.write(ino, 0, b"data").unwrap();
            let mut inode = fs.getattr(ino).unwrap();
            inode.size = size;
            fs.inodes.insert(ino, inode).unwrap();
            inos.push(ino);
        }
        fs.rebuild_quota_usage().unwrap();
        for ino in inos.clone() {
            assert_eq!(fs.read(ino, 0, 5).unwrap(), b"data\0");
            assert_eq!(fs.read(ino, u64::MAX - 1, 5).unwrap().len() as u64, {
                let size = fs.getattr(ino).unwrap().size;
                size.saturating_sub(u64::MAX - 1)
            });
            // Smaller, though still above the limit.
            fs.truncate(ino, MAX_FILE_SIZE + 1).unwrap();
            assert!(fs.truncate(ino, MAX_FILE_SIZE + 2).is_err());
        }
        fs.truncate(inos[0], 3).unwrap();
        assert_eq!(fs.read(inos[0], 0, 9).unwrap(), b"dat");
        fs.unlink(ROOT_INO, b"a").unwrap();
        fs.unlink(ROOT_INO, b"b").unwrap();
        fs.commit().unwrap();
        fs.check().unwrap();
        // The root directory and nothing else.
        assert_eq!(fs.quota_usage(0), 1);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn quota_blocks_over_limit_writes() {
        let (mut fs, path) = test_fs(512);
        // uid 1000 gets 10 blocks.
        fs.set_quota(1000, 10).unwrap();
        assert_eq!(fs.get_quota(1000), Some(10));
        assert_eq!(fs.get_quota(1001), None);

        // Create charges 1 block (the inode).
        let ino = fs.create(ROOT_INO, b"q", 0o644, 1000, 1000).unwrap();
        assert_eq!(fs.quota_usage(1000), 1);

        // Write 2 blocks (8KB) -> usage 3.
        fs.write(ino, 0, &vec![1u8; 8192]).unwrap();
        assert_eq!(fs.quota_usage(1000), 3);

        // Writing 8 more blocks would exceed 10 -> QuotaExceeded.
        let err = fs.write(ino, 8192, &vec![2u8; 32768]).unwrap_err();
        assert!(matches!(err, FsError::QuotaExceeded));
        // Usage unchanged after the failed write.
        assert_eq!(fs.quota_usage(1000), 3);

        // A different uid with no quota is unaffected.
        let ino2 = fs.create(ROOT_INO, b"q2", 0o644, 1001, 1001).unwrap();
        fs.write(ino2, 0, &vec![3u8; 65536]).unwrap();
        assert_eq!(fs.quota_usage(1001), 17);

        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn quota_usage_tracks_truncate_and_remove() {
        let (mut fs, path) = test_fs(512);
        fs.set_quota(1000, 100).unwrap();
        let ino = fs.create(ROOT_INO, b"q", 0o644, 1000, 1000).unwrap();
        fs.write(ino, 0, &vec![1u8; 12288]).unwrap(); // 3 data + 1 inode
        assert_eq!(fs.quota_usage(1000), 4);

        // Truncate to 1 block.
        fs.truncate(ino, 4096).unwrap();
        assert_eq!(fs.quota_usage(1000), 2);

        // Remove frees everything.
        fs.unlink(ROOT_INO, b"q").unwrap();
        assert_eq!(fs.quota_usage(1000), 0);

        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn quota_usage_rebuilt_on_open() {
        let (mut fs, path) = test_fs(512);
        let ino = fs.create(ROOT_INO, b"q", 0o644, 1000, 1000).unwrap();
        fs.write(ino, 0, &vec![1u8; 8192]).unwrap();
        fs.commit().unwrap();
        drop(fs);

        let mut fs2 = Fs::open(&path).unwrap();
        // 1 inode + 2 data blocks.
        assert_eq!(fs2.quota_usage(1000), 3);
        // Quotas are in-memory only; re-set and enforce.
        fs2.set_quota(1000, 3).unwrap();
        let err = fs2.write(ino, 8192, &vec![2u8; 4096]).unwrap_err();
        assert!(matches!(err, FsError::QuotaExceeded));

        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn large_file_multi_block() {
        let (mut fs, path) = test_fs(2048);
        let ino = fs.create(ROOT_INO, b"big", 0o644, 0, 0).unwrap();
        // Pseudo-random data spanning many blocks, unaligned.
        let mut data = Vec::new();
        let mut x = 0x12345678u64;
        for _ in 0..100_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            data.push((x >> 11) as u8);
        }
        fs.write(ino, 123, &data).unwrap();
        fs.write(ino, 0, b"head").unwrap();
        // Holes read as zeros.
        let back = fs.read(ino, 0, 123 + data.len()).unwrap();
        assert_eq!(&back[0..4], b"head");
        assert!(back[4..123].iter().all(|&b| b == 0));
        assert_eq!(&back[123..], &data[..]);
        assert_eq!(fs.getattr(ino).unwrap().size, 123 + data.len() as u64);
        fs.commit().unwrap();
        drop(fs);
        let fs2 = Fs::open(&path).unwrap();
        assert_eq!(fs2.read(ino, 0, 123 + data.len()).unwrap(), back);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn truncate_shrink_grow() {
        let (mut fs, path) = test_fs(512);
        let ino = fs.create(ROOT_INO, b"t", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &[7u8; 9000]).unwrap();
        fs.truncate(ino, 100).unwrap();
        assert_eq!(fs.getattr(ino).unwrap().size, 100);
        assert_eq!(fs.read(ino, 0, 200).unwrap(), vec![7u8; 100]);
        // Grow: hole reads as zeros.
        fs.truncate(ino, 5000).unwrap();
        let back = fs.read(ino, 0, 5000).unwrap();
        assert_eq!(&back[..100], &[7u8; 100]);
        assert!(back[100..].iter().all(|&b| b == 0));
        fs.commit().unwrap();
        drop(fs);
        let fs2 = Fs::open(&path).unwrap();
        assert_eq!(fs2.getattr(ino).unwrap().size, 5000);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn setattr_and_errors() {
        let (mut fs, path) = test_fs(512);
        let ino = fs.create(ROOT_INO, b"s", 0o644, 1000, 1000).unwrap();
        fs.setattr(
            ino,
            &SetAttrs {
                mode: Some(0o600),
                size: Some(10),
                ..Default::default()
            },
        )
        .unwrap();
        let a = fs.getattr(ino).unwrap();
        assert_eq!(a.mode, 0o600);
        assert_eq!(a.size, 10);
        assert!(matches!(
            fs.create(ROOT_INO, b"s", 0o644, 0, 0),
            Err(FsError::AlreadyExists)
        ));
        assert!(matches!(
            fs.create(999, b"x", 0o644, 0, 0),
            Err(FsError::NotFound)
        ));
        assert!(matches!(
            fs.create(ino, b"x", 0o644, 0, 0),
            Err(FsError::NotDir)
        ));
        assert!(matches!(fs.lookup(ROOT_INO, b"nope").unwrap(), None));
        assert!(matches!(
            fs.unlink(ROOT_INO, b"nope"),
            Err(FsError::NotFound)
        ));
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn t9_eio_on_read_returns_error_no_panic() {
        // T9: Injected EIO on read must return an error (not panic, not hang).
        // We test via Fs::open (which does device reads) since in-memory
        // reads hit the cache.
        let (mut fs, path) = test_fs(256);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, b"hello").unwrap();
        fs.commit().unwrap();
        drop(fs);

        // Open with EIO on reads: should fail (not panic, not hang).
        // We can't easily inject faults during open (device is created
        // internally), so we test the FileDevice directly.
        use crate::block::{BlockDevice, FileDevice};
        let dev = FileDevice::open(&path).unwrap();
        let mut faults = crate::block::FaultInjector::new();
        faults.fail_reads = true;
        dev.set_faults(faults);
        let mut buf = [0u8; crate::BLOCK_SIZE];
        let result = dev.read_block(0, &mut buf);
        assert!(result.is_err(), "read_block with injected EIO should fail");

        // Clear faults; read should work (no poisoning).
        dev.set_faults(crate::block::FaultInjector::new());
        dev.read_block(0, &mut buf).unwrap();

        std::fs::remove_file(&path).unwrap();
    }
}
