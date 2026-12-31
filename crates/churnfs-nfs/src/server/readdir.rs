//! READDIR.

use churnfs_core::engine::ROOT_INO;

use super::{fs_to_nfs, Fh, Session};
use crate::nfs4::{
    AttrMask, AttrValues, OpResult, FATTR4_RDATTR_ERROR, NFS4ERR_ACCESS, NFS4ERR_BAD_COOKIE,
    NFS4ERR_TOOSMALL, OP_READDIR,
};
use crate::perm;
use crate::xdr::Writer;

impl Session {
    /// Attributes of a READDIR entry whose directory the caller may list but
    /// not search: an error in their place if the client asked for it, else
    /// the whole READDIR fails (as knfsd).
    fn denied_entry_attrs(mask: &AttrMask) -> Result<AttrValues, OpResult> {
        if !mask.wants(FATTR4_RDATTR_ERROR) {
            return Err(OpResult::err(OP_READDIR, NFS4ERR_ACCESS));
        }
        Ok(AttrValues {
            mask: AttrMask {
                words: vec![1 << FATTR4_RDATTR_ERROR, 0],
            },
            values: NFS4ERR_ACCESS.to_be_bytes().to_vec(),
        })
    }

    pub(super) fn op_readdir(
        &self,
        cookie: u64,
        _dircount: u32,
        maxcount: u32,
        mask: &AttrMask,
    ) -> OpResult {
        let fh = match self.current(OP_READDIR) {
            Ok(fh) => fh,
            Err(r) => return r,
        };
        // Cookies 1 and 2 are reserved (pynfs RDDR10).
        if cookie == 1 || cookie == 2 {
            return OpResult::err(OP_READDIR, NFS4ERR_BAD_COOKIE);
        }
        // maxcount=0 can never hold an entry (pynfs RDDR7).
        if maxcount == 0 {
            return OpResult::err(OP_READDIR, NFS4ERR_TOOSMALL);
        }
        // Get directory entries based on filehandle type.
        // Returns (name, child_fh, ftype) for each entry.
        enum EntryFh {
            Snap(u32, u64),
        }
        // For live directories, page through readdir_paged to avoid
        // materializing huge directories in memory (C2). Cookies are
        // 3-based indices (1 and 2 reserved); cookie 0 starts at the
        // beginning. The B-tree ordering is deterministic, so index-based
        // cookies are stable across calls.
        if let Fh::Live(ino) = fh {
            return self.op_readdir_paged(ino, cookie, maxcount, mask);
        }
        // May the caller see more than the names?
        let mut search = true;
        let entries: Vec<(Vec<u8>, EntryFh, u8)> = match fh {
            Fh::Live(_) => unreachable!("handled above"),
            Fh::SnapshotsDir => {
                let snaps = match self.fs().snapshot_list() {
                    Ok(s) => s,
                    Err(e) => return OpResult::err(OP_READDIR, fs_to_nfs(e)),
                };
                snaps
                    .into_iter()
                    .map(|(id, name)| (name, EntryFh::Snap(id as u32, ROOT_INO), 2))
                    .collect()
            }
            Fh::Snapshot { snap_id, ino } => {
                let listed = {
                    let fs = self.fs();
                    self.check_dir(&fs, fh, perm::R).and_then(|dir| {
                        let entries = fs.snapshot_readdir(snap_id as u64, ino);
                        Ok((dir, entries.map_err(fs_to_nfs)?))
                    })
                };
                let (dir, snap_entries) = match listed {
                    Ok(l) => l,
                    Err(st) => return OpResult::err(OP_READDIR, st),
                };
                search = perm::may(&self.cred, &dir, perm::X);
                snap_entries
                    .into_iter()
                    .map(|(name, child_ino, typ)| (name, EntryFh::Snap(snap_id, child_ino), typ))
                    .collect()
            }
        };
        // cookie 0 starts at the beginning; otherwise resume after the
        // entry whose cookie matches. Cookies are 3-based (1 and 2 are
        // reserved per pynfs RDDR10).
        let start = if cookie == 0 {
            0
        } else {
            (cookie - 2) as usize
        };
        let mut w = Writer::new();
        w.u64(0); // cookieverf (we don't change directories mid-read)
        let mut bytes_used: u32 = 16; // cookieverf + eof flag estimate
        let max = maxcount.min(1024 * 1024);
        let mut emitted = 0usize;
        let mut eof = true;
        for (idx, (name, child_fh, _typ)) in entries.iter().enumerate().skip(start) {
            let vals = if search {
                let (attr_ino, inode, fh_for_attr) = match child_fh {
                    EntryFh::Snap(snap_id, child_ino) => {
                        let inode = match self.fs().snapshot_getattr(*snap_id as u64, *child_ino) {
                            Ok(i) => i,
                            Err(e) if e.is_outage() => {
                                return OpResult::err(OP_READDIR, fs_to_nfs(e))
                            }
                            Err(_) => continue,
                        };
                        // Use a synthetic ino for attrs (snap_id in high bits).
                        (
                            (*snap_id as u64) << 32 | *child_ino,
                            inode,
                            Fh::Snapshot {
                                snap_id: *snap_id,
                                ino: *child_ino,
                            },
                        )
                    }
                };
                let fh_bytes = self.fh_attr_bytes(&fh_for_attr, &inode);
                let fa = self.make_file_attrs(attr_ino, &inode, fh_bytes);
                AttrValues::encode(mask, &fa)
            } else {
                match Self::denied_entry_attrs(mask) {
                    Ok(v) => v,
                    Err(r) => return r,
                }
            };
            // entry: cookie, name, attrs, next-entry flag
            let mut ew = Writer::new();
            ew.u64((idx + 3) as u64); // 3-based: 1 and 2 are reserved
            ew.opaque(name);
            vals.encode_result(&mut ew);
            let entry_bytes = ew.bytes().len() as u32 + 4; // + value_follows
            if bytes_used + entry_bytes > max && emitted > 0 {
                // Doesn't fit; more entries remain.
                eof = false;
                break;
            }
            w.u32(1); // value_follows
            w.raw(ew.bytes());
            bytes_used += entry_bytes;
            emitted += 1;
        }
        w.u32(0); // no more entries
        w.bool(eof);
        OpResult::ok(OP_READDIR, w.into_bytes())
    }

    /// Paged READDIR for live directories (C2). Uses `Fs::readdir_paged`
    /// to stream entries without materializing the whole directory.
    /// Cookies are 3-based positions in the directory. They stay right while
    /// the directory does not change: a removed entry moves the later ones.
    fn op_readdir_paged(&self, ino: u64, cookie: u64, maxcount: u32, mask: &AttrMask) -> OpResult {
        // cookie 0 starts at the beginning; otherwise resume after the
        // entry whose cookie matches.
        let start_idx = if cookie == 0 {
            0
        } else {
            (cookie - 2) as usize
        };
        let max = maxcount.min(1024 * 1024);
        let mut w = Writer::new();
        w.u64(0); // cookieverf
        let mut bytes_used: u32 = 16;
        let mut emitted = 0usize;
        let mut idx = 0usize; // absolute index in the directory
        let mut start_after: Option<Vec<u8>> = None;
        let mut eof = false;
        // Page size: bounded memory per fetch, amortized syscalls.
        const PAGE: usize = 128;
        loop {
            let listed = {
                let fs = self.fs();
                self.check_dir(&fs, Fh::Live(ino), perm::R).and_then(|dir| {
                    let page = fs.readdir_paged(ino, start_after.as_deref(), PAGE);
                    Ok((dir, page.map_err(fs_to_nfs)?))
                })
            };
            let (dir, (page, has_more)) = match listed {
                Ok(l) => l,
                Err(st) => return OpResult::err(OP_READDIR, st),
            };
            // May the caller see more than the names?
            let search = perm::may(&self.cred, &dir, perm::X);
            if page.is_empty() {
                eof = true;
                break;
            }
            let mut page_done = false;
            for (name, child_ino, _typ) in &page {
                if idx < start_idx {
                    idx += 1;
                    continue;
                }
                let vals = if search {
                    let inode = match self.fs().getattr(*child_ino) {
                        Ok(i) => i,
                        // Not an entry less because the store is slow.
                        Err(e) if e.is_outage() => return OpResult::err(OP_READDIR, fs_to_nfs(e)),
                        Err(_) => {
                            idx += 1;
                            continue;
                        }
                    };
                    let fh_for_attr = Fh::Live(*child_ino);
                    let fh_bytes = self.fh_attr_bytes(&fh_for_attr, &inode);
                    let fa = self.make_file_attrs(*child_ino, &inode, fh_bytes);
                    AttrValues::encode(mask, &fa)
                } else {
                    match Self::denied_entry_attrs(mask) {
                        Ok(v) => v,
                        Err(r) => return r,
                    }
                };
                let mut ew = Writer::new();
                ew.u64((idx + 3) as u64); // 3-based: 1 and 2 are reserved
                ew.opaque(name);
                vals.encode_result(&mut ew);
                let entry_bytes = ew.bytes().len() as u32 + 4; // + value_follows
                if bytes_used + entry_bytes > max && emitted > 0 {
                    // Doesn't fit; more entries remain.
                    eof = false;
                    page_done = true;
                    break;
                }
                w.u32(1); // value_follows
                w.raw(ew.bytes());
                bytes_used += entry_bytes;
                emitted += 1;
                idx += 1;
            }
            if page_done {
                break;
            }
            // Advance the cursor to the last name in this page.
            start_after = page.last().map(|(n, _, _)| n.clone());
            if !has_more {
                eof = true;
                break;
            }
        }
        w.u32(0); // no more entries
        w.bool(eof);
        OpResult::ok(OP_READDIR, w.into_bytes())
    }
}
