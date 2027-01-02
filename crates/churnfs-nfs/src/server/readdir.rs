//! READDIR.

use churnfs_core::engine::{Fs, Inode, ROOT_INO};

use super::ops_read::Space;
use super::{fs_to_nfs, Fh, Session};
use crate::nfs4::{
    AttrMask, AttrValues, OpResult, FATTR4_RDATTR_ERROR, NFS4ERR_ACCESS, NFS4ERR_BAD_COOKIE,
    NFS4ERR_DELAY, NFS4ERR_IO, NFS4ERR_TOOSMALL, OP_READDIR,
};
use crate::perm;
use crate::xdr::Writer;

/// What [`Session::read_page`] found.
struct DirPage {
    entries: Vec<(Vec<u8>, Fh, Attrs)>,
    more: bool,
    space: Space,
}

/// The inode of an entry, or why its attributes cannot be given. An error too
/// if nobody asked for them.
type Attrs = Result<Inode, u32>;

impl Session {
    /// The attributes of a READDIR entry that cannot be given because of
    /// `status`: the error in their place if the client asked for it, else the
    /// whole READDIR fails (as knfsd). A name left out without a word would
    /// look like a file that was deleted.
    fn entry_error(mask: &AttrMask, status: u32) -> Result<AttrValues, OpResult> {
        if !mask.wants(FATTR4_RDATTR_ERROR) {
            return Err(OpResult::err(OP_READDIR, status));
        }
        Ok(AttrValues {
            mask: AttrMask {
                words: vec![1 << FATTR4_RDATTR_ERROR, 0],
            },
            values: status.to_be_bytes().to_vec(),
        })
    }

    /// Entries of `fh` from position `idx` on, which follow the name `after`:
    /// at most `limit`, with the attributes of those from `start` on.
    fn read_page(
        &self,
        fs: &Fs,
        fh: Fh,
        (idx, after): (usize, Option<&[u8]>),
        start: usize,
        limit: usize,
    ) -> Result<DirPage, u32> {
        // May the caller see more than the names?
        let search = match fh {
            Fh::SnapshotsDir => true,
            _ => {
                let dir = self.check_dir(fs, fh, perm::R)?;
                perm::may(&self.cred, &dir, perm::X)
            }
        };
        let (names, more): (Vec<(Vec<u8>, Fh)>, bool) = match fh {
            Fh::Live(ino) => {
                let (page, more) = fs.readdir_paged(ino, after, limit).map_err(fs_to_nfs)?;
                let child = |(name, ino, _)| (name, Fh::Live(ino));
                (page.into_iter().map(child).collect(), more)
            }
            Fh::Snapshot { snap_id, ino } => {
                let page = fs.snapshot_readdir_paged(snap_id as u64, ino, after, limit);
                let (page, more) = page.map_err(fs_to_nfs)?;
                let child = |(name, ino, _)| (name, Fh::Snapshot { snap_id, ino });
                (page.into_iter().map(child).collect(), more)
            }
            Fh::SnapshotsDir => {
                let snaps = fs.snapshot_list().map_err(fs_to_nfs)?;
                let more = snaps.len() > idx.saturating_add(limit);
                let child = |(id, name)| {
                    let snap_id = id as u32;
                    let ino = ROOT_INO;
                    (name, Fh::Snapshot { snap_id, ino })
                };
                let page = snaps.into_iter().skip(idx).take(limit).map(child);
                (page.collect(), more)
            }
        };
        let mut entries = Vec::with_capacity(names.len());
        for (i, (name, child)) in (idx..).zip(names) {
            let inode = match search && i >= start {
                // The caller may list the directory but not search it.
                false => Err(NFS4ERR_ACCESS),
                true => match Self::inode_of(fs, child) {
                    // Not an error because the store is slow.
                    Err(NFS4ERR_DELAY) => return Err(NFS4ERR_DELAY),
                    // Damaged, or its object is missing. Also if it must be
                    // fetched first, to name the later ones too: the page does
                    // not count then.
                    found => found.map_err(|_| NFS4ERR_IO),
                },
            };
            entries.push((name, child, inode));
        }
        Ok(DirPage {
            entries,
            more,
            space: Space::of(fs),
        })
    }

    /// Cookies are 3-based positions in the directory (1 and 2 are reserved
    /// per pynfs RDDR10). They stay right while the directory does not
    /// change: a removed entry moves the later ones.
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
        // cookie 0 starts at the beginning; otherwise resume after the
        // entry whose cookie matches.
        let start = cookie.saturating_sub(2) as usize;
        let max = match self.room_for(maxcount.min(1024 * 1024) as usize) {
            Ok(n) => n as u32,
            Err(st) => return OpResult::err(OP_READDIR, st),
        };
        let mut w = Writer::new();
        w.u64(0); // cookieverf (we don't change directories mid-read)
        let mut bytes_used: u32 = 16; // cookieverf + eof flag estimate
        let mut emitted = 0usize;
        let mut idx = 0usize; // position in the directory
        let mut after: Option<Vec<u8>> = None;
        // Entries are read in pages, to avoid materializing huge directories
        // in memory (C2). One page is of one moment.
        const PAGE: usize = 128;
        let eof = 'pages: loop {
            let from = (idx, after.as_deref());
            // An entry takes at least 32 bytes: read no more inodes than can
            // fit. Those before `start` are only counted.
            let fit = (max.saturating_sub(bytes_used) / 32) as usize + 1;
            let limit = PAGE.min(start.saturating_sub(idx).saturating_add(fit));
            let page = match self.look(|fs| self.read_page(fs, fh, from, start, limit)) {
                Ok(p) => p,
                Err(st) => return OpResult::err(OP_READDIR, st),
            };
            after = page.entries.last().map(|(name, ..)| name.clone());
            for (name, child, inode) in page.entries {
                idx += 1;
                if idx <= start {
                    continue;
                }
                let vals = match inode {
                    Ok(inode) => {
                        let fileid = match child {
                            // Use a synthetic ino for attrs (snap_id in high bits).
                            Fh::Snapshot { snap_id, ino } => (snap_id as u64) << 32 | ino,
                            Fh::Live(ino) => ino,
                            Fh::SnapshotsDir => unreachable!("it is in no list"),
                        };
                        let fh_bytes = self.fh_attr_bytes(&child, &inode);
                        let fa = self.make_file_attrs(fileid, &inode, fh_bytes, page.space);
                        AttrValues::encode(mask, &fa)
                    }
                    Err(status) => match Self::entry_error(mask, status) {
                        Ok(v) => v,
                        Err(r) => return r,
                    },
                };
                // entry: cookie, name, attrs, next-entry flag
                let mut ew = Writer::new();
                ew.u64((idx + 2) as u64);
                ew.opaque(&name);
                vals.encode_result(&mut ew);
                let entry_bytes = ew.bytes().len() as u32 + 4; // + value_follows
                if bytes_used + entry_bytes > max && emitted > 0 {
                    // Doesn't fit; more entries remain.
                    break 'pages false;
                }
                w.u32(1); // value_follows
                w.raw(ew.bytes());
                bytes_used += entry_bytes;
                emitted += 1;
            }
            if !page.more {
                break true;
            }
        };
        w.u32(0); // no more entries
        w.bool(eof);
        self.take_room(w.bytes().len());
        OpResult::ok(OP_READDIR, w.into_bytes())
    }
}
