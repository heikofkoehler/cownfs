//! READDIR.

use churnfs_core::engine::{Fs, Inode, Listed, ROOT_INO};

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
    entries: Vec<Entry>,
    more: bool,
    space: Space,
}

struct Entry {
    cookie: u64,
    name: Vec<u8>,
    fh: Fh,
    attrs: Attrs,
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

    /// At most `limit` entries of `fh` with cookies above `after`, in the
    /// order of their cookies.
    fn read_page(&self, fs: &Fs, fh: Fh, after: u64, limit: usize) -> Result<DirPage, u32> {
        // May the caller see more than the names?
        let search = match fh {
            Fh::SnapshotsDir => true,
            _ => {
                let dir = self.check_dir(fs, fh, perm::R)?;
                perm::may(&self.cred, &dir, perm::X)
            }
        };
        let (names, more): (Vec<(u64, Vec<u8>, Fh)>, bool) = match fh {
            Fh::Live(ino) => {
                let (page, more) = fs.readdir_paged(ino, after, limit).map_err(fs_to_nfs)?;
                let child = |e: Listed| (e.cookie, e.name, Fh::Live(e.ino));
                (page.into_iter().map(child).collect(), more)
            }
            Fh::Snapshot { snap_id, ino } => {
                let page = fs.snapshot_readdir_paged(snap_id as u64, ino, after, limit);
                let (page, more) = page.map_err(fs_to_nfs)?;
                let child = |e: Listed| {
                    let ino = e.ino;
                    (e.cookie, e.name, Fh::Snapshot { snap_id, ino })
                };
                (page.into_iter().map(child).collect(), more)
            }
            Fh::SnapshotsDir => {
                let mut snaps = fs.snapshot_list().map_err(fs_to_nfs)?;
                // They are in the order of their numbers, which start at 1 and
                // are never used again. So the cookie is at least 3.
                let cookie = |id: u64| id.saturating_add(2);
                snaps.retain(|(id, _)| cookie(*id) > after);
                let more = snaps.len() > limit;
                let child = |(id, name)| {
                    let snap_id = id as u32;
                    let ino = ROOT_INO;
                    (cookie(id), name, Fh::Snapshot { snap_id, ino })
                };
                (snaps.into_iter().take(limit).map(child).collect(), more)
            }
        };
        let mut entries = Vec::with_capacity(names.len());
        for (cookie, name, fh) in names {
            let attrs = match search {
                // The caller may list the directory but not search it.
                false => Err(NFS4ERR_ACCESS),
                true => match Self::inode_of(fs, fh) {
                    // Not an error because the store is slow.
                    Err(NFS4ERR_DELAY) => return Err(NFS4ERR_DELAY),
                    // Damaged, or its object is missing. Also if it must be
                    // fetched first, to name the later ones too: the page does
                    // not count then.
                    found => found.map_err(|_| NFS4ERR_IO),
                },
            };
            entries.push(Entry {
                cookie,
                name,
                fh,
                attrs,
            });
        }
        Ok(DirPage {
            entries,
            more,
            space: Space::of(fs),
        })
    }

    /// The cookie of an entry is its place in the directory, which it keeps
    /// ([`Listed::cookie`]): what comes, goes or moves between two calls
    /// changes nothing for the others, and it is the same on any node. A
    /// cookie that no entry has, or has no more, is fine: the listing goes on
    /// behind it.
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
        let max = match self.room_for(maxcount.min(1024 * 1024) as usize) {
            Ok(n) => n as u32,
            Err(st) => return OpResult::err(OP_READDIR, st),
        };
        let mut w = Writer::new();
        w.u64(0); // cookieverf: cookies stay valid
        let mut bytes_used: u32 = 16; // cookieverf + eof flag estimate
        let mut emitted = 0usize;
        let mut after = cookie;
        // Entries are read in pages, to avoid materializing huge directories
        // in memory (C2). One page is of one moment.
        const PAGE: usize = 128;
        let eof = 'pages: loop {
            // An entry takes at least 32 bytes: read no more inodes than can
            // fit.
            let fit = (max.saturating_sub(bytes_used) / 32) as usize + 1;
            let page = match self.look(|fs| self.read_page(fs, fh, after, PAGE.min(fit))) {
                Ok(p) => p,
                Err(st) => return OpResult::err(OP_READDIR, st),
            };
            for e in page.entries {
                let vals = match e.attrs {
                    Ok(inode) => {
                        let fileid = match e.fh {
                            // Use a synthetic ino for attrs (snap_id in high bits).
                            Fh::Snapshot { snap_id, ino } => (snap_id as u64) << 32 | ino,
                            Fh::Live(ino) => ino,
                            Fh::SnapshotsDir => unreachable!("it is in no list"),
                        };
                        let fh_bytes = self.fh_attr_bytes(&e.fh, &inode);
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
                ew.u64(e.cookie);
                ew.opaque(&e.name);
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
                after = e.cookie;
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
