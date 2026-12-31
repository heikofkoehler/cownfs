//! File contents and attributes: read, write, truncate, setattr, quotas
//! and extended attributes.

use super::{
    check_new_size, write_end, Extent, ExtentKey, ExtentTree, Fs, FsError, Inode, SetAttrs,
    FTYPE_FILE, FTYPE_SYMLINK, KNOWN_INODE_FLAGS, ROOT_INO, XATTR_FILE,
};
use crate::block::BlockDevice;
use crate::checksum::checksum32;
use crate::store::StoreError;
use crate::BLOCK_SIZE;
use std::collections::HashMap;

/// Extents removed per step of a delete or truncate.
const EXTENT_BATCH: usize = 1024;

/// A block to be replaced: its place, what it is now, and the new content.
type Tail = (ExtentKey, Extent, Box<[u8; BLOCK_SIZE]>);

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
        self.getattr_mut(ino)?;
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
        self.getattr_mut(ino)?;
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
        self.mknode(ROOT_INO, XATTR_FILE, FTYPE_FILE, 0o600, 0, 0)
    }

    // -- metadata ops ------------------------------------------------------

    pub fn getattr(&self, ino: u64) -> Result<Inode, FsError> {
        self.inodes.get(&ino)?.ok_or(FsError::NotFound)
    }

    /// Load an inode that is about to be changed. One with flags this build
    /// does not know is refused, and with it every later change and commit:
    /// this build would not keep the rules that such a flag stands for.
    pub(super) fn getattr_mut(&self, ino: u64) -> Result<Inode, FsError> {
        let inode = self.getattr(ino)?;
        let unknown = inode.flags & !KNOWN_INODE_FLAGS;
        if unknown != 0 {
            self.foreign_flags
                .store(true, std::sync::atomic::Ordering::SeqCst);
            return Err(FsError::IncompatibleFeature(format!(
                "inode {ino} has unknown flags {unknown:#x}"
            )));
        }
        Ok(inode)
    }

    pub fn setattr(&mut self, ino: u64, attrs: &SetAttrs) -> Result<(), FsError> {
        self.change(|fs| fs.do_setattr(ino, attrs))
    }

    fn do_setattr(&mut self, ino: u64, attrs: &SetAttrs) -> Result<(), FsError> {
        if let Some(size) = attrs.size {
            self.do_truncate(ino, size)?;
        }
        let mut inode = self.getattr_mut(ino)?;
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
        self.stamp(&mut inode, now);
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
        let mut inode = self.getattr_mut(ino)?;
        // Quota: check the growth (extension) before allocating.
        let old_blocks = Self::blocks_for_size(inode.size);
        let new_size = end.max(inode.size);
        let new_blocks = Self::blocks_for_size(new_size);
        if new_blocks > old_blocks {
            self.check_quota(inode.uid, new_blocks - old_blocks)?;
        }
        let mut done = 0;
        let written = self.write_blocks(ino, offset, data, &mut done);
        // P9: track dirty bytes for backpressure.
        self.dirty_bytes
            .fetch_add(done as u64, std::sync::atomic::Ordering::Relaxed);
        if let Err(e) = written {
            if matches!(e, FsError::NoSpace) && done > 0 {
                if let Err(e) = self.end_partial_write(ino, inode, offset, offset + done as u64) {
                    self.fail(format!("cleaning up after a full disk: {e}"));
                    return Err(e);
                }
            }
            return Err(e);
        }
        inode.size = new_size;
        let now = self.now();
        inode.mtime = now;
        self.stamp(&mut inode, now);
        let uid = inode.uid;
        if let Err(e) = self.inodes.insert(ino, inode) {
            // The data is in place, and nothing says so.
            self.fail(format!("writing the inode: {e}"));
            return Err(e.into());
        }
        // Quota: account for growth.
        if new_blocks > old_blocks {
            self.add_usage(uid, new_blocks - old_blocks);
        }
        Ok(())
    }

    /// Write the blocks of a write, without the inode. `done` counts the
    /// bytes that are in place, also after an error.
    fn write_blocks(
        &mut self,
        ino: u64,
        offset: u64,
        data: &[u8],
        done: &mut usize,
    ) -> Result<(), FsError> {
        let mut last_blk: Option<u64> = None;
        while *done < data.len() {
            let pos = *done;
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
            // Read the old block before the first change.
            let mut buf = [0u8; BLOCK_SIZE];
            if let Some(ext) = &old {
                self.read_block(ext.blk, &mut buf)?;
            }
            buf[in_blk..in_blk + n].copy_from_slice(&data[pos..pos + n]);
            match old {
                Some(ext)
                    if self.txg_allocated.lock().unwrap().contains(&ext.blk)
                        && pinned.binary_search(&ext.blk).is_err() =>
                {
                    last_blk = Some(ext.blk);
                    self.rewrite_block(key, ext, &buf)?;
                }
                _ => {
                    let new_blk = self.alloc_data_block(last_blk.map(|b| b + 1))?;
                    last_blk = Some(new_blk);
                    self.write_block(new_blk, &buf)?;
                    self.point_extent(key, new_blk, &buf, old)?;
                }
            }
            *done += n;
        }
        Ok(())
    }

    /// Overwrite a block in place. Only for one that was allocated in the
    /// open txg and that no snapshot pins.
    fn rewrite_block(
        &mut self,
        key: ExtentKey,
        ext: Extent,
        buf: &[u8; BLOCK_SIZE],
    ) -> Result<(), FsError> {
        let blk = ext.blk;
        // The checksum first: this may find no space for a tree node, and
        // then the block must still be the old one.
        self.extents.insert(
            key,
            Extent {
                cksum: checksum32(buf),
                ..ext
            },
        )?;
        // A failed write may leave the block torn.
        self.changes += 1;
        self.write_block(blk, buf)
    }

    /// Let the file block `key` be `blk`, which holds `buf`, and free the
    /// block it was before. With no space left for the tree it stays what it
    /// was, and `blk` is free again.
    fn point_extent(
        &mut self,
        key: ExtentKey,
        blk: u64,
        buf: &[u8; BLOCK_SIZE],
        old: Option<Extent>,
    ) -> Result<(), FsError> {
        let new = Extent {
            blk,
            len: 1,
            cksum: checksum32(buf),
        };
        if let Err(e) = self.extents.insert(key, new) {
            self.free_block(blk)?;
            return Err(e.into());
        }
        if let Some(ext) = old {
            self.free_block(ext.blk)?;
        }
        Ok(())
    }

    /// A write to `ino` ran out of space after `offset..end` was in place.
    /// Its size stays, so nothing may be left beyond it: that would become
    /// visible when the file grows. `inode` is as it was before the write.
    fn end_partial_write(
        &mut self,
        ino: u64,
        mut inode: Inode,
        offset: u64,
        end: u64,
    ) -> Result<(), FsError> {
        let size = inode.size;
        self.remove_extents_from(ino, size.div_ceil(BLOCK_SIZE as u64))?;
        let in_blk = (size % BLOCK_SIZE as u64) as usize;
        let key = ExtentKey {
            ino,
            off: size / BLOCK_SIZE as u64,
        };
        if in_blk != 0 && end > size && offset / BLOCK_SIZE as u64 <= key.off {
            // The write put this block there, so it may change in place.
            let ext = self.extents.get(&key)?.ok_or(FsError::NotFound)?;
            let mut buf = [0u8; BLOCK_SIZE];
            self.read_block(ext.blk, &mut buf)?;
            buf[in_blk..].fill(0);
            self.rewrite_block(key, ext, &buf)?;
        }
        if offset < size {
            let now = self.now();
            inode.mtime = now;
            self.stamp(&mut inode, now);
            self.inodes.insert(ino, inode)?;
        }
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

    /// Free every block of `ino` from file block `first` on, the last one
    /// first: after an error the file has all blocks below some place and
    /// none above. Takes time for the blocks that exist, not for the size of
    /// the file. Call `ensure_pinned` before the first change of the
    /// operation.
    pub(super) fn remove_extents_from(&mut self, ino: u64, first: u64) -> Result<(), FsError> {
        let (lo, hi) = (
            ExtentKey { ino, off: first },
            ExtentKey { ino, off: u64::MAX },
        );
        loop {
            // What an earlier step found is gone, so start at `hi` again.
            let batch = self.extents.range_last(&lo, &hi, EXTENT_BATCH)?;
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

    /// Shrinking takes space too, for new tree nodes. If there is too little,
    /// the file loses only a part of its end and the caller gets `NoSpace`.
    /// The next commits free what is gone, so trying again gets further.
    fn truncate_raw(&mut self, ino: u64, size: u64) -> Result<(), FsError> {
        let mut inode = self.getattr_mut(ino)?;
        let old_size = inode.size;
        check_new_size(old_size, size)?;
        let uid = inode.uid;
        let mut result = Ok(());
        if size < old_size {
            self.ensure_pinned()?;
            // Read before the first change.
            let tail = self.read_tail(ino, size)?;
            // Give the inode its tree nodes now. Then storing the size at the
            // end needs no space.
            self.inodes.replace(&ino, inode.clone())?;
            let before = self.extents.len();
            result = self.shrink(ino, size, tail);
            inode.size = size;
            if let Err(e) = &result {
                if !matches!(e, FsError::NoSpace) || self.extents.len() == before {
                    return result;
                }
                inode.size = self.end_of_shrunk(ino, size)?;
            }
        } else if size > inode.size {
            // Growing: check quota for the new blocks.
            let old_blocks = Self::blocks_for_size(old_size);
            let new_blocks = Self::blocks_for_size(size);
            if new_blocks > old_blocks {
                self.check_quota(uid, new_blocks - old_blocks)?;
            }
            inode.size = size; // holes read as zeros
        }
        // Quota: the size delta.
        let old_blocks = Self::blocks_for_size(old_size);
        let new_blocks = Self::blocks_for_size(inode.size);
        let now = self.now();
        inode.mtime = now;
        self.stamp(&mut inode, now);
        if let Err(e) = self.inodes.replace(&ino, inode) {
            if size < old_size {
                // Blocks are gone, and nothing says so.
                self.fail(format!("writing the inode: {e}"));
            }
            return Err(e.into());
        }
        if new_blocks > old_blocks {
            self.add_usage(uid, new_blocks - old_blocks);
        } else if old_blocks > new_blocks {
            self.sub_usage(uid, old_blocks - new_blocks);
        }
        result
    }

    /// Remove what a file has beyond `size`. The `tail` comes last, so that
    /// on the way the file is always the beginning of what it was.
    fn shrink(&mut self, ino: u64, size: u64, tail: Option<Tail>) -> Result<(), FsError> {
        self.remove_extents_from(ino, size.div_ceil(BLOCK_SIZE as u64))?;
        if let Some((key, ext, buf)) = tail {
            // CoW: never modify a live data block in place.
            let blk = self.alloc_block()?;
            self.write_block(blk, &buf)?;
            self.point_extent(key, blk, &buf, Some(ext))?;
        }
        Ok(())
    }

    /// The size of a file that lost blocks on the way to `size`: up to the
    /// last block that it still has beyond, or the end of the block of
    /// `size`.
    fn end_of_shrunk(&self, ino: u64, size: u64) -> Result<u64, FsError> {
        let first = size.div_ceil(BLOCK_SIZE as u64);
        let (lo, hi) = (
            ExtentKey { ino, off: first },
            ExtentKey { ino, off: u64::MAX },
        );
        let last = self.extents.range_last(&lo, &hi, 1)?;
        Ok(last.first().map_or(first, |(key, _)| key.off + 1) * BLOCK_SIZE as u64)
    }

    /// The last block of a file of `size` bytes, zeroed from there on. None
    /// if there is nothing to zero.
    fn read_tail(&self, ino: u64, size: u64) -> Result<Option<Tail>, FsError> {
        let in_blk = (size % BLOCK_SIZE as u64) as usize;
        let key = ExtentKey {
            ino,
            off: size / BLOCK_SIZE as u64,
        };
        if in_blk == 0 {
            return Ok(None);
        }
        let Some(ext) = self.extents.get(&key)? else {
            return Ok(None);
        };
        let mut buf = Box::new([0u8; BLOCK_SIZE]);
        self.read_block(ext.blk, &mut buf)?;
        buf[in_blk..].fill(0);
        Ok(Some((key, ext, buf)))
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

    /// Take free blocks until `free` are left.
    fn fill(fs: &Fs, free: u64) -> Vec<u64> {
        let mut sh = fs.shared.lock().unwrap();
        let n = sh.space.free_count() - free;
        (0..n).map(|_| sh.space.alloc().unwrap().unwrap()).collect()
    }

    fn give_back(fs: &Fs, blocks: Vec<u64>) {
        let mut sh = fs.shared.lock().unwrap();
        for b in blocks {
            sh.space.release(b).unwrap();
        }
    }

    /// A write that stops after `k` blocks because the disk is full: the
    /// file keeps its size, nothing is left beyond it, and the change value
    /// moves only with the content.
    #[test]
    fn a_write_that_runs_out_of_space_leaves_nothing_behind() {
        const B: u64 = BLOCK_SIZE as u64;
        let size = 3 * B + 100;
        // Inside the file, in its last block before and after the end, and
        // behind it.
        let offsets = [50, B, 3 * B, 3 * B + 200, 4 * B, 6 * B + 7];
        for case in 0..8 {
            let (volume, snapshot, committed) = (case & 1 != 0, case & 2 != 0, case & 4 != 0);
            for (offset, k) in offsets.iter().flat_map(|&o| (0..=8).map(move |k| (o, k))) {
                let ctx = format!("case {case}, offset {offset}, {k} blocks");
                let (mut fs, path) = match volume {
                    true => (crate::engine::tests::test_volume(4096), None),
                    false => {
                        let (fs, path) = test_fs(4096);
                        (fs, Some(path))
                    }
                };
                let f = fs.create(ROOT_INO, b"f", 0o644, 1000, 0).unwrap();
                let old = vec![1; size as usize];
                fs.write(f, 0, &old).unwrap();
                let snap = snapshot.then(|| fs.snapshot_create(b"s").unwrap());
                if committed {
                    fs.commit().unwrap();
                }
                let before = fs.getattr(f).unwrap();
                let usage = fs.quota_usage(1000);
                let taken = fill(&fs, fs.tree_reserve().unwrap() + k);
                let len = 9 * B as usize;
                // In the open txg the file's own blocks take no new space.
                let e = fs.write(f, offset, &vec![2; len + 5 * B as usize]);
                assert!(matches!(e, Err(FsError::NoSpace)), "{ctx}: {e:?}");
                give_back(&fs, taken);
                fs.check_writable().unwrap();

                let after = fs.getattr(f).unwrap();
                assert_eq!(after.size, size, "{ctx}");
                assert_eq!(fs.quota_usage(1000), usage, "{ctx}");
                let new = fs.read(f, 0, size as usize).unwrap();
                assert_eq!(after.change != before.change, new != old, "{ctx}");
                // Old up to some place, new after the offset.
                let end = new.iter().rposition(|&b| b == 2).map_or(0, |i| i + 1);
                for (i, &b) in new.iter().enumerate() {
                    let want = 1 + (i as u64 >= offset && i < end) as u8;
                    assert_eq!(b, want, "{ctx}: byte {i}");
                }
                assert!(end as u64 == size || end as u64 % B == 0, "{ctx}");
                fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
                // What the file grows by is zero.
                fs.truncate(f, 30 * B).unwrap();
                let grown = fs.read(f, size, 30 * B as usize).unwrap();
                assert!(grown.iter().all(|&b| b == 0), "{ctx}: old data is back");
                if let Some(s) = snap {
                    assert_eq!(fs.snapshot_read(s, f, 0, 1 << 20).unwrap(), old, "{ctx}");
                }
                fs.commit().unwrap();
                fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
                if let Some(path) = path {
                    drop(fs);
                    let _ = std::fs::remove_file(path);
                }
            }
        }
    }

    /// The clean-up changes the trees, which takes blocks too. They are kept
    /// back, or a full disk would stop the filesystem.
    #[test]
    fn a_full_disk_leaves_space_to_clean_up() {
        let mut fs = crate::engine::tests::test_volume(16_384);
        let mut files = Vec::new();
        for i in 0..40u32 {
            let name = format!("f{i}");
            files.push(fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap());
        }
        // Extents of all files, in nodes as empty as they get.
        for (i, &f) in files.iter().enumerate() {
            fs.write(f, 0, &vec![0; (150 + i * 3) * BLOCK_SIZE])
                .unwrap();
        }
        for &f in &files {
            for blk in 0..50 {
                fs.truncate(f, (260 - blk) * BLOCK_SIZE as u64).unwrap();
            }
        }
        fs.commit().unwrap();
        assert!(fs.extents.height().unwrap() >= 3);
        let mut x = 1u64;
        for round in 0..400u64 {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let f = files[(x >> 40) as usize % files.len()];
            let size = fs.getattr(f).unwrap().size;
            let taken = fill(&fs, fs.tree_reserve().unwrap() + 1 + round % 200);
            // From a block or two before the end.
            let offset = size - (x >> 20) % 9000;
            let e = fs.write(f, offset, &vec![0; 256 * BLOCK_SIZE]);
            assert!(matches!(e, Err(FsError::NoSpace)), "{round}: {e:?}");
            fs.check_writable()
                .unwrap_or_else(|e| panic!("round {round}: {e}"));
            give_back(&fs, taken);
            fs.commit().unwrap();
            if round % 20 == 0 {
                fs.check().unwrap();
            }
        }
    }

    /// Shrinking a file into a block takes a new block. Without one the file
    /// ends at the block boundary, and what is left is as it was.
    #[test]
    fn a_truncate_without_space_loses_only_the_end() {
        let (mut fs, path) = test_fs(512);
        let f = fs.create(ROOT_INO, b"f", 0o644, 1000, 0).unwrap();
        fs.write(f, 0, &[1; 20_000]).unwrap();
        fs.commit().unwrap();
        let committed = (fs.getattr(f).unwrap(), fs.read(f, 0, 1 << 20).unwrap());
        let taken = fill(&fs, 0);
        // Nothing changes without space for the tree nodes.
        assert!(matches!(fs.truncate(f, 5000), Err(FsError::NoSpace)));
        assert!(matches!(fs.write(f, 0, b"x"), Err(FsError::NoSpace)));
        assert!(committed == (fs.getattr(f).unwrap(), fs.read(f, 0, 1 << 20).unwrap()));
        give_back(&fs, taken);
        // Copies the tree nodes, so that only the block is missing.
        fs.write(f, 19_999, &[1]).unwrap();
        let before = fs.getattr(f).unwrap();
        let taken = fill(&fs, 0);
        assert!(matches!(fs.truncate(f, 5000), Err(FsError::NoSpace)));
        let after = fs.getattr(f).unwrap();
        assert_eq!(after.size, 8192);
        assert!(after.change > before.change);
        assert_eq!(fs.quota_usage(1000), Fs::blocks_for_size(8192));
        assert_eq!(fs.read(f, 0, 1 << 20).unwrap(), [1; 8192]);
        fs.check_writable().unwrap();
        // Nothing more to lose.
        assert!(matches!(fs.truncate(f, 5000), Err(FsError::NoSpace)));
        assert_eq!(fs.getattr(f).unwrap(), after);
        // The size of whole blocks needs no block.
        fs.truncate(f, 4096).unwrap();
        give_back(&fs, taken);
        fs.truncate(f, 1000).unwrap();
        assert_eq!(fs.read(f, 0, 1 << 20).unwrap(), [1; 1000]);
        fs.commit().unwrap();
        fs.check().unwrap();
        std::fs::remove_file(&path).unwrap();
    }

    /// Shrinking a large file takes a new tree node for every few dozen
    /// blocks. On a full disk it needs several tries, and each must leave a
    /// file that is the beginning of what it was, and a filesystem that
    /// goes on.
    #[test]
    fn a_large_file_can_be_truncated_on_a_full_disk() {
        const B: usize = BLOCK_SIZE;
        // Blocks of the file, and free blocks at every try; None: as many as
        // data writes leave. Written from the end, the leaves of the tree
        // are half full: about 300 of them, or 50, or 24.
        let starts = [
            (12_600, None),
            (12_600, Some(4)), // not enough
            (2_100, Some(4)),
            (2_100, Some(25)),
            (1_000, Some(4)),
            (1_000, Some(7)),
        ];
        let all = starts.iter().flat_map(|&s| [(s, 0), (s, 5000)]);
        for case in 0..8 {
            let (volume, snapshot, reopen) = (case & 1 != 0, case & 2 != 0, case & 4 != 0);
            if volume && reopen {
                continue; // the test volume cannot be opened again
            }
            for ((count, start), size) in all.clone() {
                let ctx = format!("case {case}, {count} blocks, {start:?} free, to {size}");
                let disk = count as u64 + 1_000;
                let (mut fs, path) = match volume {
                    true => (crate::engine::tests::test_volume(disk), None),
                    false => {
                        let (fs, path) = test_fs(disk);
                        (fs, Some(path))
                    }
                };
                let f = fs.create(ROOT_INO, b"f", 0o644, 1000, 0).unwrap();
                let g = fs.create(ROOT_INO, b"g", 0o644, 1000, 0).unwrap();
                // Every block of `f` says which one it is.
                let content = |i: usize| [(i % 251) as u8 + 1; B];
                for i in (0..count).rev() {
                    fs.write(f, (i * B) as u64, &content(i)).unwrap();
                }
                let snap = snapshot.then(|| fs.snapshot_create(b"s").unwrap());
                fs.commit().unwrap();
                // `g` takes the rest of the disk, also what the commits free.
                let mut end = 0;
                for len in [256, 256, 1, 1, 1] {
                    let e = loop {
                        match fs.write(g, end, &vec![9; len * B]) {
                            Ok(()) => end += (len * B) as u64,
                            Err(e) => break e,
                        }
                    };
                    assert!(matches!(e, FsError::NoSpace), "{ctx}: {e}");
                    fs.commit().unwrap();
                }
                let free = fs.free_block_count();
                let mut take = start.map_or(0, |n| free.saturating_sub(n));
                // The path to the inode, the path to the last extent, and a
                // neighbour of every node below the root.
                let need = fs.inodes.height().unwrap() + 2 * fs.extents.height().unwrap() - 1;
                let enough = start.is_none_or(|n| n >= need);
                let mut tries = 0;
                loop {
                    tries += 1;
                    assert!(tries < 200, "{ctx}: no end");
                    let before = fs.getattr(f).unwrap();
                    let taken = fill(&fs, fs.free_block_count() - take);
                    let r = fs.truncate(f, size);
                    give_back(&fs, taken);
                    fs.check_writable().unwrap_or_else(|e| panic!("{ctx}: {e}"));
                    let after = fs.getattr(f).unwrap();
                    assert_eq!(after.change != before.change, after.size != before.size);
                    assert!(after.size <= before.size && after.size >= size, "{ctx}");
                    let usage = Fs::blocks_for_size(after.size) + Fs::blocks_for_size(end);
                    assert_eq!(fs.quota_usage(1000), usage, "{ctx}");
                    let blocks = after.size.div_ceil(B as u64) as usize;
                    assert_eq!(fs.debug_extent_blocks(f).unwrap().len(), blocks, "{ctx}");
                    for i in [0, 1, blocks / 2, blocks.saturating_sub(1)] {
                        let got = fs.read(f, (i * B) as u64, B).unwrap();
                        assert_eq!(got, content(i)[..got.len()], "{ctx}: block {i}");
                    }
                    fs.commit().unwrap();
                    fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
                    match r {
                        Ok(()) => break,
                        Err(e) => assert!(matches!(e, FsError::NoSpace), "{ctx}: {e}"),
                    }
                    if let (true, Some(path)) = (reopen, &path) {
                        drop(fs);
                        fs = Fs::open(path).unwrap();
                    }
                    if !enough && tries == 3 {
                        take = 0;
                    }
                }
                assert_eq!(fs.getattr(f).unwrap().size, size);
                // The space comes back, also if nothing can change any more.
                let mut tries = 0;
                while let Err(e) = fs.truncate(f, 20_000) {
                    tries += 1;
                    assert!(matches!(e, FsError::NoSpace) && tries < 3, "{ctx}: {e}");
                    fs.commit().unwrap();
                }
                let tail = fs.read(f, size, 20_000).unwrap();
                assert!(tail.iter().all(|&b| b == 0), "{ctx}: old data is back");
                if let Some(s) = snap {
                    let at = ((count - 1) * B) as u64;
                    assert_eq!(fs.snapshot_read(s, f, at, B).unwrap(), content(count - 1));
                }
                if let Some(path) = path {
                    drop(fs);
                    let _ = std::fs::remove_file(path);
                }
            }
        }
    }

    /// The count of free blocks is stored. It must not count the bits of
    /// the bitmap that stand for no block, or nothing is kept back.
    #[test]
    fn a_reopened_image_knows_how_much_is_free() {
        for blocks in [512, 513, 540, 575] {
            let (mut fs, path) = test_fs(blocks);
            let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
            fs.write(f, 0, b"x").unwrap();
            // The last commits release what the first one replaced.
            for _ in 0..3 {
                fs.mark_txg_dirty();
                fs.commit().unwrap();
            }
            let free = fs.free_block_count();
            drop(fs);
            let fs = Fs::open(&path).unwrap();
            assert_eq!(fs.free_block_count(), free, "{blocks} blocks");
            std::fs::remove_file(&path).unwrap();
        }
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
