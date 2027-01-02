//! File contents and attributes: read, write, truncate, setattr, quotas
//! and extended attributes.

use super::{
    check_new_size, window, write_end, Ahead, Change, Extent, ExtentKey, ExtentTree, Fs, FsError,
    Inode, Op, SetAttrs, FTYPE_FILE, FTYPE_SYMLINK, KNOWN_INODE_FLAGS, ROOT_INO, RUN, SHORT,
    T_EXTENT, XATTR_FILE,
};
use crate::block::BlockDevice;
use crate::btree::Step;
use crate::checksum::checksum32;
use crate::health::{is_outage, reading_ahead};
use crate::store::StoreError;
use crate::wanted::is_wanted;
use crate::{Block, BLOCK_SIZE};
use std::borrow::Cow;
use std::collections::HashMap;
use std::ops::Range;

/// A block to be replaced: its place, and the new content.
type Tail = (ExtentKey, Box<Block>);

/// A file block that a write covers in part, and its old content.
type Edge = (u64, Box<Block>);

/// A file block that is there: block `i` of the extent `ext`, which is stored
/// under `at`.
pub(super) struct Found {
    at: ExtentKey,
    ext: Extent,
    i: u64,
}

impl Found {
    fn blk(&self) -> u64 {
        self.ext.blocks().start + self.i
    }
}

/// The extents at some file blocks of one file, see [`Fs::around`].
struct Around {
    /// The one that ends with the block before them, in the same window.
    before: Option<(ExtentKey, Extent)>,
    /// Those that have any of them, in order.
    over: Vec<(ExtentKey, Extent)>,
}

/// Are the file blocks `r` all in one extent?
fn covers(over: &[(ExtentKey, Extent)], r: &Range<u64>) -> bool {
    matches!(over, [(at, ext)] if at.off <= r.start && at.off + ext.len() >= r.end)
}

/// The file block `key`, None for a hole.
pub(super) fn extent_at(tree: &ExtentTree, key: &ExtentKey) -> Result<Option<Found>, StoreError> {
    let Some((at, ext)) = tree.floor(key)?.filter(|(at, _)| at.ino == key.ino) else {
        return Ok(None);
    };
    let i = key.off - at.off;
    Ok((i < ext.len()).then_some(Found { at, ext, i }))
}

/// The extent with the file block `key`, if it begins before that.
fn extent_across(tree: &ExtentTree, key: &ExtentKey) -> Result<Option<Found>, StoreError> {
    if key.off == window(key.off) {
        return Ok(None); // none goes on into the next window
    }
    Ok(extent_at(tree, key)?.filter(|found| found.i > 0))
}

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
    let key = |off| ExtentKey { ino, off };
    let entries = extents.range(&key(start_blk), &key(end_blk))?;
    // The first block may be in an extent that begins before it. That one is
    // in a node that the scan has read, so it costs no other.
    let across = match entries.first() {
        Some((at, _)) if at.off == start_blk => None,
        _ => extent_across(extents, &key(start_blk))?,
    };
    let entries = across.map(|f| (f.at, f.ext)).into_iter().chain(entries);
    let hole = |blk_off| (blk_off, u64::MAX, 0);
    let mut mappings: Vec<_> = (start_blk..=end_blk).map(hole).collect();
    for (at, ext) in entries {
        for ((blk_off, pblk), &sum) in (at.off..).zip(ext.blocks()).zip(ext.sums()) {
            if (start_blk..=end_blk).contains(&blk_off) {
                mappings[(blk_off - start_blk) as usize] = (blk_off, pblk, sum);
            }
        }
    }
    // Group contiguous physical blocks (skip holes).
    let mut missing = None;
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
        match dev.read_blocks(pblk, &mut buf) {
            // Go on, so that all that is missing is fetched at once.
            Err(e) if is_wanted(&e) => {
                missing = Some(e);
                i += run_len;
                continue;
            }
            r => r.map_err(StoreError::Io)?,
        }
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
    match missing {
        Some(e) => Err(StoreError::Io(e).into()),
        None => Ok(out),
    }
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
        // Of a change that is repeated it was checked the first time.
        let limit = self.quotas.get(&uid).filter(|_| self.replaying.is_none());
        if let Some(&limit) = limit {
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

    /// Rebuild per-UID usage by scanning all inodes. Called on open if there
    /// is no usable stored table.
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
    pub(super) fn ensure_xattrs(&mut self) -> Result<(), FsError> {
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
        let key = (ino, name.to_vec());
        let old = self.xattrs.insert(key.clone(), value.to_vec());
        let stored = self.persist_xattrs();
        if stored.is_err() {
            match old {
                Some(old) => self.xattrs.insert(key, old),
                None => self.xattrs.remove(&key),
            };
        }
        stored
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

    /// Remove an extended attribute. Returns false if not set.
    pub fn removexattr(&mut self, ino: u64, name: &[u8]) -> Result<bool, FsError> {
        self.change(|fs| fs.do_removexattr(ino, name))
    }

    fn do_removexattr(&mut self, ino: u64, name: &[u8]) -> Result<bool, FsError> {
        self.ensure_xattrs()?;
        self.getattr_mut(ino)?;
        let key = (ino, name.to_vec());
        let Some(old) = self.xattrs.remove(&key) else {
            return Ok(false);
        };
        if let Err(e) = self.persist_xattrs() {
            self.xattrs.insert(key, old);
            return Err(e);
        }
        Ok(true)
    }

    /// Serialize the xattr map into the hidden `.xattrs` file. Without the
    /// space or the quota for it the file stays as it is.
    fn persist_xattrs(&mut self) -> Result<(), FsError> {
        let mut buf = Vec::new();
        for ((ino, name), value) in &self.xattrs {
            buf.extend_from_slice(&ino.to_le_bytes());
            buf.extend_from_slice(&(name.len() as u32).to_le_bytes());
            buf.extend_from_slice(name);
            buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
            buf.extend_from_slice(value);
        }
        let file = match self.lookup(ROOT_INO, XATTR_FILE)? {
            Some((ino, _)) => Some((ino, self.getattr_mut(ino)?)),
            None => None,
        };
        // A new file belongs to root.
        let (uid, charged) = match &file {
            Some((_, inode)) => (inode.uid, Self::blocks_for_size(inode.size)),
            None => (0, 0),
        };
        let blocks = Self::blocks_for_size(buf.len() as u64);
        if blocks > charged {
            self.check_quota(uid, blocks - charged)?;
        }
        self.check_space(Change::Xattrs(
            file.as_ref()
                .map(|(_, inode)| inode.size.div_ceil(BLOCK_SIZE as u64)),
            buf.len().div_ceil(BLOCK_SIZE) as u64,
        ))?;
        // Truncate and rewrite.
        let ino = match file {
            Some((ino, _)) => ino,
            // Hidden from NFS readdir.
            None => {
                let attrs = SetAttrs::default();
                self.mknode(ROOT_INO, XATTR_FILE, FTYPE_FILE, 0o600, 0, 0, &attrs)?
            }
        };
        self.truncate_raw(ino, 0)?;
        self.write_raw(ino, 0, &buf, None)?;
        Ok(())
    }

    /// Load xattrs from the hidden `.xattrs` file. Called on first use.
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
            // Those of a deleted file are still there (see `drop_link`).
            if self.inodes.get(&ino)?.is_some() {
                self.xattrs.insert((ino, name), value);
            }
        }
        Ok(())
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
        let attrs = attrs.clone();
        self.change_op(Op::Setattr { ino, attrs }).map(drop)
    }

    pub(super) fn do_setattr(&mut self, ino: u64, attrs: &SetAttrs) -> Result<(), FsError> {
        if let Some(size) = attrs.size {
            self.do_truncate(ino, size)?;
        }
        let mut inode = self.getattr_mut(ino)?;
        // Together with the new size, if there is one: that was counted.
        self.check_space(Change::Setattr)?;
        self.foresee(Ahead {
            inodes: vec![Step::Put(ino)],
            ..Default::default()
        })?;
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
        self.inodes.replace(&ino, inode)?;
        Ok(())
    }

    // -- data ops ----------------------------------------------------------

    pub fn read(&self, ino: u64, offset: u64, len: usize) -> Result<Vec<u8>, FsError> {
        self.getattr(ino)?;
        let ahead = self.plan_read(ino, offset, len);
        self.read_ahead(ino, offset, len, ahead)
    }

    /// Note a read of `ino` and say how much to read beyond its end. Call
    /// this once for each request, also if [`Fs::read_ahead`] runs several
    /// times for it: the second time would look like a jump back.
    ///
    /// A4: Sequential readahead. If this read starts where the last one
    /// for this inode ended, it's a sequential scan: prefetch ahead.
    /// Start at 64KB, double on each sequential read, cap at 1MB.
    /// Random reads reset the readahead to 0.
    pub fn plan_read(&self, ino: u64, offset: u64, len: usize) -> u64 {
        const RA_INITIAL: u64 = 64 * 1024;
        const RA_MAX: u64 = 1024 * 1024;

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
        new_ra
    }

    /// Read, and `ahead` bytes more, which only go into the caches. If these
    /// cannot be read, that is an error only for whoever asks for them.
    pub fn read_ahead(
        &self,
        ino: u64,
        offset: u64,
        len: usize,
        ahead: u64,
    ) -> Result<Vec<u8>, FsError> {
        let inode = self.getattr(ino)?;
        // Extend the fetch to cover readahead, clamped to file size.
        // read_from() also clamps to inode.size, so this is safe.
        let max_end = offset
            .saturating_add(len as u64)
            .saturating_add(ahead)
            .min(inode.size);
        let fetch_len = max_end.saturating_sub(offset) as usize;
        let dev = self.dev.as_ref();
        let read = |len| read_from(&self.extents, dev, &inode, ino, offset, len);
        if fetch_len <= len {
            return read(len);
        }
        let mut data = match reading_ahead(|| read(fetch_len)) {
            // These are about the store, and not about the blocks.
            Err(FsError::Store(StoreError::Io(e))) if is_wanted(&e) || is_outage(&e) => {
                return Err(FsError::Store(StoreError::Io(e)));
            }
            Err(_) => return read(len),
            Ok(data) => data,
        };
        // Truncate to the requested length; the extra data was only for
        // warming the page cache.
        data.truncate(len);
        Ok(data)
    }

    /// Get the physical block numbers of a file, one for each block that it
    /// has, in file order. For testing fragmentation.
    pub fn debug_extent_blocks(&self, ino: u64) -> Result<Vec<u64>, FsError> {
        self.getattr(ino)?;
        let (lo, hi) = (ExtentKey { ino, off: 0 }, ExtentKey { ino, off: u64::MAX });
        let extents = self.extents.range(&lo, &hi)?;
        Ok(extents.iter().flat_map(|(_, ext)| ext.blocks()).collect())
    }

    /// Join neighbouring blocks of all files to extents of up to `most`
    /// blocks, where the format allows it, and return how many extents have
    /// several blocks then. Nothing else changes. For tests, which so get
    /// extents that no write makes. With too little space nothing changes.
    #[doc(hidden)]
    pub fn debug_join_extents(&mut self, most: u64) -> Result<u64, FsError> {
        self.change(|fs| fs.join_extents(most))
    }

    pub(super) fn join_extents(&mut self, most: u64) -> Result<u64, FsError> {
        assert!((1..=RUN).contains(&most));
        let segment = (self.shared.lock().unwrap().space.bump()).map(|s| s.segment_blocks());
        let old = self.extents.to_sorted_vec()?;
        // Each new extent with the number of old ones in it.
        let mut new: Vec<(ExtentKey, Extent, usize)> = Vec::new();
        for (at, ext) in &old {
            let last = new.last_mut().filter(|(to, have, _)| {
                let (len, first) = (have.len() + ext.len(), have.blocks().start);
                (to.ino, window(to.off)) == (at.ino, window(at.off))
                    && to.off + have.len() == at.off
                    && have.blocks().end == ext.blocks().start
                    && segment.is_none_or(|n| first / n == (first + len - 1) / n)
                    && len <= most
            });
            if let Some((_, have, parts)) = last {
                *have = Extent::run(have.blocks().start, &[have.sums(), ext.sums()].concat());
                *parts += 1;
            } else {
                new.push((at.clone(), *ext, 1));
            }
        }
        let several = new.iter().filter(|(_, ext, _)| ext.len() > 1).count();
        new.retain(|(_, _, parts)| *parts > 1);
        // Every node once, or for each a removal and the way to its key.
        let path = 3 * self.heights()?.extents;
        let all = 2 * old.len() as u64 / T_EXTENT as u64 + path;
        if self.free_block_count() < all.min(new.len() as u64 * path) {
            return Err(FsError::NoSpace);
        }
        for (at, ext, _) in new {
            let key = |off| ExtentKey { ino: at.ino, off };
            let (next, last) = (key(at.off + 1), key(at.off + ext.len() - 1));
            let removed = self.extents.remove_range(&next, &last, |_| ());
            if let Err(e) = removed.and_then(|_| self.extents.replace(&at, ext)) {
                self.fail(format!("joining extents: {e}"));
                return Err(e.into());
            }
        }
        Ok(several as u64)
    }

    /// Write file data, copy-on-write: committed blocks are replaced by new
    /// ones and freed, unless a snapshot still uses them. Only regular files are writable: writing to a
    /// symlink or directory returns `NotFile` (POSIX has no write-to-symlink;
    /// `open(O_WRONLY)` follows the link). `symlink()` uses `write_raw()`.
    pub fn write(&mut self, ino: u64, offset: u64, data: &[u8]) -> Result<(), FsError> {
        self.write_as(ino, offset, data, None)
    }

    /// Write, and set the mode if there is one. A write that is refused
    /// leaves the mode alone.
    pub fn write_as(
        &mut self,
        ino: u64,
        offset: u64,
        data: &[u8],
        mode: Option<u32>,
    ) -> Result<(), FsError> {
        self.change_op(Op::Write {
            ino,
            offset,
            mode,
            data,
        })
        .map(drop)
    }

    pub(super) fn do_write(
        &mut self,
        ino: u64,
        offset: u64,
        data: &[u8],
        mode: Option<u32>,
    ) -> Result<(), FsError> {
        if data.is_empty() {
            return Ok(());
        }
        let inode = self.getattr(ino)?;
        if inode.ftype != FTYPE_FILE {
            return Err(FsError::NotFile);
        }
        self.write_raw(ino, offset, data, mode)
    }

    /// Write without the file-type check (for symlink creation and the
    /// xattr backing file).
    pub(super) fn write_raw(
        &mut self,
        ino: u64,
        offset: u64,
        data: &[u8],
        mode: Option<u32>,
    ) -> Result<(), FsError> {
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
        // An image's lazy pinned set decides which blocks change in place.
        self.ensure_pinned()?;
        let edges = self.read_edges(ino, offset, end)?;
        let blocks = (offset / BLOCK_SIZE as u64, (end - 1) / BLOCK_SIZE as u64);
        let (moves, extents) = self.plan_write(ino, blocks, inode.size)?;
        self.foresee(Ahead {
            inodes: vec![Step::Put(ino)],
            extents,
            ..Default::default()
        })?;
        if let Some(m) = mode {
            inode.mode = m & 0o7777;
        }
        let mut done = 0;
        let written = self.write_blocks(ino, offset, data, &edges, &moves, &mut done);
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
        if let Err(e) = self.inodes.replace(&ino, inode) {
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

    /// The first and the last file block of a write to `offset..end`, with
    /// what they hold now, if it covers only a part of them and they are
    /// there. The other blocks are overwritten as a whole.
    fn read_edges(&self, ino: u64, offset: u64, end: u64) -> Result<Vec<Edge>, FsError> {
        let size = BLOCK_SIZE as u64;
        let (first, last) = (offset / size, (end - 1) / size);
        let in_part = |off: &u64| offset > off * size || end < (off + 1) * size;
        // Read both, also if the first must be fetched: then so is the last.
        let old: Vec<_> = (first..=last)
            .step_by((last - first).max(1) as usize)
            .filter(in_part)
            .map(|off| Ok((off, self.read_file_block(&ExtentKey { ino, off })?)))
            .collect();
        let there = |r: Result<(u64, Option<_>), FsError>| match r {
            Ok((off, old)) => old.map(|buf| Ok((off, buf))),
            Err(e) => Some(Err(e)),
        };
        old.into_iter().filter_map(there).collect()
    }

    /// What the file block `key` holds, None for a hole.
    fn read_file_block(&self, key: &ExtentKey) -> Result<Option<Box<Block>>, FsError> {
        let Some(found) = extent_at(&self.extents, key)? else {
            return Ok(None);
        };
        let mut buf = Box::new([0u8; BLOCK_SIZE]);
        self.read_block(found.blk(), &mut buf)?;
        Ok(Some(buf))
    }

    /// May the live block `blk` change in place?
    fn in_place(&self, blk: u64) -> bool {
        self.txg_allocated.lock().unwrap().contains(&blk) && !self.pinned.holds(blk)
    }

    /// Can `n` more blocks go into `ext`, which are in one segment and begin at
    /// `blk`?
    fn goes_on(&self, ext: &Extent, blk: u64, n: u64) -> bool {
        let first = ext.blocks().start;
        let shared = self.shared.lock().unwrap();
        let segment = shared.space.bump().map(|s| s.segment_blocks());
        ext.blocks().end == blk
            && ext.len() + n <= self.longest
            && segment.is_none_or(|n| first / n == blk / n)
    }

    /// The extents at the `n` file blocks from `at` on. This reads no node that
    /// a range over the blocks does not read.
    fn around(&self, at: &ExtentKey, n: u64) -> Result<Around, StoreError> {
        let key = |off| ExtentKey { ino: at.ino, off };
        let front = match at.off == window(at.off) {
            true => Ok(None), // none goes on into the next window
            false => extent_at(&self.extents, &key(at.off - 1)),
        };
        // Both, also if the first must be fetched: then so is the rest.
        let begin_here = self.extents.range(at, &key(at.off + n - 1));
        let (front, begin_here) = (front?, begin_here?);
        let (mut before, mut over) = (None, Vec::new());
        match front {
            Some(f) if f.i + 1 < f.ext.len() => over.push((f.at, f.ext)),
            Some(f) => before = Some((f.at, f.ext)),
            None => {}
        }
        over.extend(begin_here);
        Ok(Around { before, over })
    }

    /// Which of the file blocks `first..=last` of `ino` get a new place in a
    /// write, in runs that fit into one extent each, and what the write does to
    /// the extents. `size` is that of the file before it, in bytes.
    ///
    /// The first and the last extent may be split. That changes the entry
    /// before the first block and adds one behind the last. No key is between
    /// these and the blocks, so they need no node that the range does not have.
    /// Only where entries go, a neighbour of their node may be needed too.
    pub(super) fn plan_write(
        &self,
        ino: u64,
        (first, last): (u64, u64),
        size: u64,
    ) -> Result<(Vec<Range<u64>>, Vec<Step<ExtentKey, Extent>>), StoreError> {
        let key = |off| ExtentKey { ino, off };
        // A block may change in place if it was allocated in the open commit,
        // so that no crash can bring it back, and no snapshot has it (A3).
        let mut stays = vec![false; (last - first + 1) as usize];
        for (at, ext) in self.around(&key(first), last - first + 1)?.over {
            for (off, blk) in (at.off..).zip(ext.blocks()) {
                if (first..=last).contains(&off) {
                    stays[(off - first) as usize] = self.in_place(blk);
                }
            }
        }
        let mut moves: Vec<Range<u64>> = Vec::new();
        for (off, _) in (first..).zip(&stays).filter(|(_, stays)| !**stays) {
            let has_room = |r: &&mut Range<u64>| {
                r.end == off && off != window(off) && off - r.start < self.longest
            };
            match moves.last_mut().filter(has_room) {
                Some(r) => r.end += 1,
                None => moves.push(off..off + 1),
            }
        }

        let any = Extent::one(0, 0);
        let mut steps = vec![Step::PutRange(key(first), key(last))];
        for r in &moves {
            let n = r.end - r.start;
            let Around { before, over } = self.around(&key(r.start), n)?;
            // An image is a local file, and needs no look-ahead.
            let next = (self.shared.lock().unwrap().space.bump()).map(|s| s.next_run(n));
            let before =
                before.filter(|(_, ext)| next.is_some_and(|blk| self.goes_on(ext, blk, n)));
            if over.is_empty() || before.is_none() && covers(&over, r) {
                continue; // no entry goes
            }
            let lo = before.as_ref().unwrap_or(&over[0]).0.clone();
            steps.push(Step::Join(lo, over[over.len() - 1].0.clone(), any));
        }
        if self.free_block_count() <= SHORT + 2 * (last - first) {
            // The space may run out, see `end_partial_write`.
            let found = extent_at(&self.extents, &key(last))?;
            let behind = found.is_some_and(|f| f.i + 1 < f.ext.len());
            let keys = (moves.iter().map(|r| r.start)).chain(behind.then_some(last + 1));
            steps.extend(keys.map(|off| Step::Insert(key(off), any)));
            let beyond = size.div_ceil(BLOCK_SIZE as u64);
            steps.push(Step::RemoveRange(key(beyond), key(u64::MAX)));
        }
        Ok((moves, steps))
    }

    /// Write the blocks of a write, without the inode. Those in `moves` get a
    /// new place, each of these runs as one piece if that many blocks are to be
    /// had in a row. `done` counts the bytes that are in place, also after an
    /// error.
    fn write_blocks(
        &mut self,
        ino: u64,
        offset: u64,
        data: &[u8],
        edges: &[Edge],
        moves: &[Range<u64>],
        done: &mut usize,
    ) -> Result<(), FsError> {
        let size = BLOCK_SIZE as u64;
        // What the file block `off` will hold.
        let content = |off: u64| -> Cow<Block> {
            let from = (off * size).max(offset);
            let part = &data[(from - offset) as usize..];
            let in_blk = (from % size) as usize;
            let part = &part[..part.len().min(BLOCK_SIZE - in_blk)];
            if let Ok(whole) = part.try_into() {
                return Cow::Borrowed(whole);
            }
            let edge = edges.iter().find(|(at, _)| *at == off);
            let mut buf = edge.map_or([0u8; BLOCK_SIZE], |(_, old)| **old);
            buf[in_blk..in_blk + part.len()].copy_from_slice(part);
            Cow::Owned(buf)
        };
        let mut moves = moves.iter().peekable();
        let mut hint = None;
        let mut off = offset / size;
        while *done < data.len() {
            let key = ExtentKey { ino, off };
            while moves.next_if(|r| r.end <= off).is_some() {}
            if let Some(r) = moves.peek().filter(|r| r.contains(&off)) {
                let run = self.alloc_data(r.end - off, hint)?;
                hint = Some(run.end);
                let n = run.end - run.start;
                let sums: Vec<u32> = (off..off + n).map(|o| checksum32(&*content(o))).collect();
                // The tree first: it may find no space.
                self.point_run(&key, Extent::run(run.start, &sums))?;
                for (blk, o) in run.zip(off..) {
                    self.write_block(blk, &content(o))?;
                }
                off += n;
            } else {
                let found = extent_at(&self.extents, &key)?.ok_or(FsError::NotFound)?;
                hint = Some(found.blk() + 1);
                self.rewrite_block(found, &content(off))?;
                off += 1;
            }
            *done = ((off * size - offset) as usize).min(data.len());
        }
        Ok(())
    }

    /// Let the file blocks from `key` on, all in one window, be those of `new`,
    /// and free what was there. They go into the extent before them if they
    /// follow its last block. With no space left for the tree every block is
    /// where it was, and those of `new` are free again. Call `ensure_pinned`
    /// before the first change of the operation.
    pub(super) fn point_run(&mut self, key: &ExtentKey, new: Extent) -> Result<(), FsError> {
        let Around { before, over } = self.around(key, new.len())?;
        let written = key.off..key.off + new.len();
        let old = |(at, ext): &(ExtentKey, Extent)| (at.off..).zip(ext.blocks());
        let gone = (over.iter().flat_map(old)).filter(|(off, _)| written.contains(off));
        let gone: Vec<u64> = gone.map(|(_, blk)| blk).collect();

        let before = before.filter(|(_, ext)| self.goes_on(ext, new.blocks().start, new.len()));
        let (at, joined) = match &before {
            Some((at, ext)) => {
                let sums = [ext.sums(), new.sums()].concat();
                (at.clone(), Extent::run(ext.blocks().start, &sums))
            }
            None => (key.clone(), new),
        };
        // One change of the tree, or a split, whose steps back take no space.
        let stored = match &over[..] {
            [] if before.is_none() => self.extents.insert(at, new).map(drop),
            [] => self.extents.replace(&at, joined).map(drop),
            [(old_at, ext)] if before.is_none() && covers(&over, &written) => {
                let old = Found {
                    at: old_at.clone(),
                    ext: *ext,
                    i: key.off - old_at.off,
                };
                self.split_extent(&old, new)
            }
            [(first, head), ..] => {
                let (last, tail) = &over[over.len() - 1];
                let lo = if before.is_some() { &at } else { first }.clone();
                let mut put = Vec::new();
                if first.off < key.off {
                    put.push((first.clone(), head.part(0..key.off - first.off)));
                }
                put.push((at, joined));
                if last.off + tail.len() > written.end {
                    let rest = tail.part(written.end - last.off..tail.len());
                    let (ino, off) = (key.ino, written.end);
                    put.push((ExtentKey { ino, off }, rest));
                }
                self.extents.replace_range(&lo, last, put, |_| ()).map(drop)
            }
        };
        if let Err(e) = stored {
            self.let_go(new.blocks().collect());
            return Err(e.into());
        }
        self.file_blocks = self.file_blocks + new.len() - gone.len() as u64;
        self.let_go(gone);
        Ok(())
    }

    /// Let writes from now on make extents of up to `most` blocks (tests).
    #[doc(hidden)]
    pub fn debug_longest_extent(&mut self, most: u64) {
        assert!((1..=RUN).contains(&most));
        self.longest = most;
    }

    /// Overwrite a block in place. Only for one that was allocated in the
    /// open txg and that no snapshot pins.
    fn rewrite_block(&mut self, found: Found, buf: &[u8; BLOCK_SIZE]) -> Result<(), FsError> {
        let blk = found.blk();
        // The checksum first: this may find no space for a tree node, and
        // then the block must still be the old one.
        self.extents
            .replace(&found.at, found.ext.with_sum(found.i, checksum32(buf)))?;
        // A failed write may leave the block torn.
        self.changes += 1;
        self.write_block(blk, buf)
    }

    /// Let the file block `key` be `blk`, which holds `buf`, and free the
    /// block it was before. With no space left for the tree it stays what it
    /// was, and `blk` is free again.
    pub(super) fn point_extent(
        &mut self,
        key: ExtentKey,
        blk: u64,
        buf: &[u8; BLOCK_SIZE],
        old: Option<Found>,
    ) -> Result<(), FsError> {
        let new = Extent::one(blk, checksum32(buf));
        let stored = match &old {
            Some(found) => self.split_extent(found, new),
            None => self.extents.insert(key, new).map(drop),
        };
        if let Err(e) = stored {
            self.free_block(blk)?;
            return Err(e.into());
        }
        match old {
            Some(found) => self.free_block(found.blk())?,
            None => self.file_blocks += 1,
        }
        Ok(())
    }

    /// Let `new` take the place of as many blocks of an extent. What is before
    /// them and behind them stays, as extents of their own. With no space left
    /// for the tree every block is still where it was. To store one key again
    /// takes no space, so the steps back cannot fail for that.
    fn split_extent(&mut self, old: &Found, new: Extent) -> Result<(), StoreError> {
        let Found { at, ext, i } = old;
        let (i, n, len) = (*i, new.len(), ext.len());
        let key = |i| ExtentKey {
            ino: at.ino,
            off: at.off + i,
        };
        if i + n < len {
            self.extents.replace(at, ext.part(0..i + n))?;
            if let Err(e) = self.extents.insert(key(i + n), ext.part(i + n..len)) {
                self.extents.replace(at, *ext)?;
                return Err(e);
            }
        }
        if i == 0 {
            self.extents.replace(at, new)?;
            return Ok(());
        }
        self.extents.replace(at, ext.part(0..i))?;
        if let Err(e) = self.extents.insert(key(i), new) {
            self.extents.replace(at, ext.part(0..i + n))?;
            return Err(e);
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
            let found = extent_at(&self.extents, &key)?.ok_or(FsError::NotFound)?;
            let mut buf = [0u8; BLOCK_SIZE];
            self.read_block(found.blk(), &mut buf)?;
            buf[in_blk..].fill(0);
            self.rewrite_block(found, &buf)?;
        }
        if offset < size {
            let now = self.now();
            inode.mtime = now;
            self.stamp(&mut inode, now);
            self.inodes.replace(&ino, inode)?;
        }
        Ok(())
    }

    /// Resize a regular file. Symlinks and directories return `NotFile`
    /// (POSIX: ftruncate on a symlink is not possible).
    pub fn truncate(&mut self, ino: u64, size: u64) -> Result<(), FsError> {
        self.change_op(Op::Truncate { ino, size }).map(drop)
    }

    pub(super) fn do_truncate(&mut self, ino: u64, size: u64) -> Result<(), FsError> {
        let inode = self.getattr(ino)?;
        if inode.ftype != FTYPE_FILE {
            return Err(FsError::NotFile);
        }
        self.truncate_raw(ino, size)
    }

    /// Free every block of `ino` from file block `first` on, or none if there
    /// is no space for the tree nodes. Takes time for the blocks that exist,
    /// not for the size of the file. Call `ensure_pinned` before the first
    /// change of the operation.
    pub(super) fn remove_extents_from(&mut self, ino: u64, first: u64) -> Result<(), FsError> {
        self.ensure_pinned()?;
        let mut gone = Vec::new();
        let key = |off| ExtentKey { ino, off };
        let cut = extent_across(&self.extents, &key(first))?;
        if let Some(Found { at, ext, i }) = &cut {
            self.extents.replace(at, ext.part(0..*i))?;
            gone.extend(ext.part(*i..ext.len()).blocks());
        }
        let removed = self
            .extents
            .remove_range(&key(first), &key(u64::MAX), |ext| gone.extend(ext.blocks()));
        if let Err(e) = removed {
            if let Some(Found { at, ext, .. }) = &cut {
                self.extents.replace(at, *ext)?; // takes no space
            }
            return Err(e.into());
        }
        self.file_blocks -= gone.len() as u64;
        self.let_go(gone);
        Ok(())
    }

    /// Shrinking takes space too, for new tree nodes and a new last block.
    /// If there is too little, nothing changes.
    fn truncate_raw(&mut self, ino: u64, size: u64) -> Result<(), FsError> {
        let mut inode = self.getattr_mut(ino)?;
        let old_size = inode.size;
        check_new_size(old_size, size)?;
        let uid = inode.uid;
        let old_blocks = Self::blocks_for_size(old_size);
        let new_blocks = Self::blocks_for_size(size);
        let first = size.div_ceil(BLOCK_SIZE as u64);
        let (mut tail, mut cut) = (None, None);
        if size < old_size {
            // Read before the first change.
            self.ensure_pinned()?;
            tail = self.read_tail(ino, size)?;
            cut = extent_across(&self.extents, &ExtentKey { ino, off: first })?;
            self.check_space(Change::Truncate)?;
        } else {
            // Growing: check quota for the new blocks.
            if new_blocks > old_blocks {
                self.check_quota(uid, new_blocks - old_blocks)?;
            }
            self.check_space(Change::Setattr)?;
        }
        let mut extents = Vec::new();
        if size < old_size {
            let key = |off| ExtentKey { ino, off };
            extents.extend(cut.map(|found| Step::Put(found.at)));
            extents.push(Step::RemoveRange(key(first), key(u64::MAX)));
        }
        extents.extend(tail.iter().map(|(key, _)| Step::Put(key.clone())));
        self.foresee(Ahead {
            inodes: vec![Step::Put(ino)],
            extents,
            ..Default::default()
        })?;
        inode.size = size; // holes read as zeros
        let now = self.now();
        inode.mtime = now;
        self.stamp(&mut inode, now);
        self.inodes.replace(&ino, inode)?;
        if size < old_size {
            self.remove_extents_from(ino, first)?;
        }
        if let Some((key, buf)) = tail {
            // CoW: never modify a live data block in place.
            let blk = self.alloc_block()?;
            self.write_block(blk, &buf)?;
            let old = extent_at(&self.extents, &key)?; // it may be cut by now
            self.point_extent(key, blk, &buf, old)?;
        }
        // Quota: the size delta.
        if new_blocks > old_blocks {
            self.add_usage(uid, new_blocks - old_blocks);
        } else if old_blocks > new_blocks {
            self.sub_usage(uid, old_blocks - new_blocks);
        }
        Ok(())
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
        Ok(self.read_file_block(&key)?.map(|mut buf| {
            buf[in_blk..].fill(0);
            (key, buf)
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::tests::{fill, give_back, test_fs};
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
        for longest in [1, RUN] {
            full_disk_rounds(longest);
        }
    }

    fn full_disk_rounds(longest: u64) {
        let mut fs = crate::engine::tests::test_volume(16_384);
        // One extent for each block, or the tree has only two levels.
        fs.debug_longest_extent(1);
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
        fs.debug_longest_extent(longest);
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

    /// Shrinking a file takes new tree nodes, and into a block a new block.
    /// Without them nothing changes.
    #[test]
    fn a_truncate_without_space_changes_nothing() {
        let (mut fs, path) = test_fs(512);
        let f = fs.create(ROOT_INO, b"f", 0o644, 1000, 0).unwrap();
        fs.write(f, 0, &[1; 20_000]).unwrap();
        fs.commit().unwrap();
        for in_open_txg in [false, true] {
            if in_open_txg {
                // Copies the tree nodes, so that only the block is missing.
                fs.write(f, 19_999, &[1]).unwrap();
            }
            let before = (state(&fs, f), fs.read(f, 0, 1 << 20).unwrap());
            let taken = fill(&fs, 0);
            for size in [0, 4096, 5000] {
                assert!(matches!(fs.truncate(f, size), Err(FsError::NoSpace)));
            }
            if !in_open_txg {
                assert!(matches!(fs.write(f, 0, b"x"), Err(FsError::NoSpace)));
            }
            give_back(&fs, taken);
            assert!(before == (state(&fs, f), fs.read(f, 0, 1 << 20).unwrap()));
            fs.check_writable().unwrap();
        }
        fs.truncate(f, 1000).unwrap();
        assert_eq!(fs.read(f, 0, 1 << 20).unwrap(), [1; 1000]);
        fs.commit().unwrap();
        fs.check().unwrap();
        std::fs::remove_file(&path).unwrap();
    }

    /// Data leaves enough space on a full disk to shrink a file of any size,
    /// at once and without waiting for a commit.
    #[test]
    fn a_large_file_can_be_truncated_on_a_full_disk() {
        const B: usize = BLOCK_SIZE;
        for case in 0..16 {
            let (volume, snapshot) = (case & 1 != 0, case & 2 != 0);
            let size = [0, 5000][case >> 2 & 1];
            // Written from the end, the leaves of the tree are half full:
            // about 300 of them, or 24.
            let count = [12_600, 1_000][case >> 3];
            let ctx = format!("volume {volume}, snapshot {snapshot}, {count} blocks, to {size}");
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
            fs.truncate(f, size)
                .unwrap_or_else(|e| panic!("{ctx}: {e}"));
            assert_eq!(fs.getattr(f).unwrap().size, size);
            let usage = Fs::blocks_for_size(size) + Fs::blocks_for_size(end);
            assert_eq!(fs.quota_usage(1000), usage, "{ctx}");
            for _ in 0..3 {
                fs.mark_txg_dirty();
                fs.commit().unwrap();
                fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
            }
            if !snapshot {
                assert!(fs.free_block_count() > count as u64, "{ctx}");
            }
            fs.truncate(f, 20_000).unwrap();
            let all = fs.read(f, 0, 20_000).unwrap();
            for (i, &b) in all.iter().enumerate() {
                let want = if i < size as usize {
                    content(i / B)[0]
                } else {
                    0
                };
                assert_eq!(b, want, "{ctx}: byte {i}");
            }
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
