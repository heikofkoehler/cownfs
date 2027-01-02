//! Operations that read: GETATTR, READ, READLINK, ACCESS and the read
//! side of layouts.

use std::cell::Cell;

use churnfs_core::engine::{
    Fs, FsError, Inode, FTYPE_DIR, FTYPE_FILE, FTYPE_SYMLINK, MAX_FILE_SIZE, ROOT_INO,
};

use super::{fs_to_nfs, ns_exec::junction_fileid, Fh, Session};
use crate::nfs4::{
    AttrMask, AttrValues, FileAttrs, FileHandle, OpResult, SnapFileHandle, FATTR4_FS_LOCATIONS,
    LAYOUT4_NFSV4_1_FILES, NF4DIR, NF4LNK, NF4REG, NFS4ERR_ACCESS, NFS4ERR_BADSESSION,
    NFS4ERR_INVAL, NFS4ERR_ISDIR, NFS4ERR_NOTSUPP, NFS4ERR_RESOURCE, NFS4ERR_ROFS, OP_ACCESS,
    OP_GETATTR, OP_LAYOUTGET, OP_LAYOUTRETURN, OP_READ, OP_READLINK,
};
use crate::perm;
use crate::xdr::Writer;

/// Blocks of a filesystem.
#[derive(Clone, Copy)]
pub(super) struct Space {
    total: u64,
    free: u64,
}

impl Space {
    pub(super) fn of(fs: &Fs) -> Self {
        Self {
            total: fs.block_count(),
            free: fs.free_block_count(),
        }
    }
}

impl Session {
    /// Read one block from the data server, verifying the transport.
    /// Returns (data, checksum).
    pub(super) fn ds_read_block(addr: &str, block_id: u64) -> Result<(Vec<u8>, u64), String> {
        use std::io::{Read, Write};
        let mut s = std::net::TcpStream::connect(addr).map_err(|e| format!("ds connect: {e}"))?;
        s.write_all(&0x4453_3031u32.to_be_bytes())
            .map_err(|e| e.to_string())?;
        s.write_all(&1u32.to_be_bytes())
            .map_err(|e| e.to_string())?;
        s.write_all(&[1u8]).map_err(|e| e.to_string())?; // READ
        s.write_all(&block_id.to_be_bytes())
            .map_err(|e| e.to_string())?;
        let mut st = [0u8; 4];
        s.read_exact(&mut st).map_err(|e| e.to_string())?;
        if u32::from_be_bytes(st) != 0 {
            return Err("ds read failed".into());
        }
        let mut data = vec![0u8; 4096];
        s.read_exact(&mut data).map_err(|e| e.to_string())?;
        let mut sum = [0u8; 8];
        s.read_exact(&mut sum).map_err(|e| e.to_string())?;
        Ok((data, u64::from_be_bytes(sum)))
    }

    pub(super) fn op_layoutget(&mut self, offset: u64, length: u64, minlength: u64) -> OpResult {
        let sessionid = match self.session41 {
            Some(s) => s,
            None => return OpResult::err(OP_LAYOUTGET, NFS4ERR_BADSESSION),
        };
        let ds_addr = match &self.shared.ds_addr {
            Some(a) => a.clone(),
            None => return OpResult::err(OP_LAYOUTGET, NFS4ERR_NOTSUPP),
        };
        let ino = match self.current_live(OP_LAYOUTGET) {
            Ok(i) => i,
            Err(r) => return r,
        };
        if !self.writable() {
            return OpResult::err(OP_LAYOUTGET, NFS4ERR_ROFS);
        }
        // Every layout is for writing.
        let allowed = self.look(|fs| self.check_write(fs, ino));
        if let Err(st) = allowed {
            return OpResult::err(OP_LAYOUTGET, st);
        }
        // Cap the layout length at 1 MiB per LAYOUTGET in v1.
        let minlength = minlength.min(1024 * 1024);
        let length = length
            .min(1024 * 1024)
            .max(minlength)
            .min(MAX_FILE_SIZE.saturating_sub(offset));
        // Nothing left below the largest file size, or less than needed.
        if length == 0 || length < minlength {
            return OpResult::err(OP_LAYOUTGET, fs_to_nfs(FsError::FileTooBig));
        }
        let layout = self.shared.layouts.lock().unwrap().layout_get(
            sessionid,
            self.key(ino),
            offset,
            length,
        );

        let mut w = Writer::new();
        w.u32(1); // return_on_close = true
                  // stateid for the layout (simplified: session-derived)
        let mut stateid = [0u8; 16];
        stateid[..8].copy_from_slice(&layout.first_block_id.to_be_bytes());
        stateid[8..].copy_from_slice(&sessionid[..8]);
        w.opaque_fixed(&stateid);
        // layout4 array: one file-layout segment.
        w.u32(1); // count
        w.u32(LAYOUT4_NFSV4_1_FILES);
        w.u64(offset);
        w.u64(length);
        w.u32(2); // iomode RW
                  // nfsv4_1_file_layout4 body: deviceid + util + first_stripe_index +
                  // pattern_offset + stripe_indices + array of (block_id, nblocks).
                  // v1: single DS, so deviceid indexes the one configured DS.
        let mut body = Writer::new();
        body.opaque_fixed(&[0u8; 16]); // deviceid (index 0)
        body.u32(0); // util
        body.u32(0); // first_stripe_index
        body.u64(offset); // pattern_offset
        body.u32(0); // stripe_indices: empty (single DS)
        body.u32(layout.nblocks as u32);
        for i in 0..layout.nblocks {
            body.u64(layout.first_block_id + i);
        }
        // DS address as a counted string after the opaque body.
        let body_bytes = body.into_bytes();
        w.opaque(&body_bytes);
        w.string(ds_addr.as_bytes());
        OpResult::ok(OP_LAYOUTGET, w.into_bytes())
    }

    pub(super) fn op_layoutreturn(&mut self, offset: u64, length: u64) -> OpResult {
        let sessionid = match self.session41 {
            Some(s) => s,
            None => return OpResult::err(OP_LAYOUTRETURN, NFS4ERR_BADSESSION),
        };
        let ino = match self.current_live(OP_LAYOUTRETURN) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let n = self.shared.layouts.lock().unwrap().layout_return(
            &sessionid,
            self.key(ino),
            offset,
            length,
        );
        let mut w = Writer::new();
        w.u32(if n > 0 { 0 } else { 1 }); // status: 0 = returned
        OpResult::ok(OP_LAYOUTRETURN, w.into_bytes())
    }

    /// Filehandle bytes for FATTR4_FILEHANDLE, matching the Fh variant.
    /// Snapshot objects get snapshot filehandles so clients can PUTFH them
    /// back; a live filehandle here would fail validation with STALE.
    pub(super) fn fh_attr_bytes(&self, fh: &Fh, inode: &Inode) -> Vec<u8> {
        let fs_uuid = self.slot().uuid();
        match fh {
            Fh::Live(ino) => FileHandle {
                fs_uuid,
                inode: *ino,
                gen: inode.gen as u32,
            }
            .to_bytes()
            .to_vec(),
            Fh::SnapshotsDir => SnapFileHandle {
                fs_uuid,
                snap_id: 0,
                inode: 0,
            }
            .to_bytes()
            .to_vec(),
            Fh::Snapshot { snap_id, ino } => SnapFileHandle {
                fs_uuid,
                snap_id: *snap_id,
                inode: *ino,
            }
            .to_bytes()
            .to_vec(),
        }
    }

    /// Build a `FileAttrs` for the given inode, including filesystem-level
    /// space statistics needed by the REQUIRED/RECOMMENDED GETATTR attrs.
    pub(super) fn make_file_attrs(
        &self,
        ino: u64,
        inode: &Inode,
        fh_bytes: Vec<u8>,
        space: Space,
    ) -> FileAttrs {
        let ftype = match inode.ftype {
            FTYPE_DIR => NF4DIR,
            FTYPE_SYMLINK => NF4LNK,
            _ => NF4REG,
        };
        let Space {
            total: total_blocks,
            free: free_blocks,
        } = space;
        let fs_uuid = self.slot().uuid();
        let block_size: u64 = 4096;
        let mounted_on = if ino == ROOT_INO && self.shared.cluster.is_some() {
            junction_fileid(&fs_uuid)
        } else {
            ino
        };
        FileAttrs {
            ftype,
            size: inode.size,
            fileid: ino,
            mounted_on,
            mode: inode.mode,
            nlink: inode.nlink,
            fsid_major: u64::from_be_bytes(fs_uuid[..8].try_into().unwrap()),
            fsid_minor: u64::from_be_bytes(fs_uuid[8..].try_into().unwrap()),
            fh: fh_bytes,
            uid: inode.uid,
            gid: inode.gid,
            atime: inode.atime,
            mtime: inode.mtime,
            ctime: inode.ctime,
            change: inode.change,
            space_total: total_blocks * block_size,
            space_free: free_blocks * block_size,
            // Rough inode estimates: 1 inode per 16 KiB (4 blocks) used.
            files_total: total_blocks / 4,
            files_free: free_blocks / 4,
            fs_locations: self
                .shared
                .referrals
                .lookup(ino)
                .map(|targets| {
                    targets
                        .iter()
                        .map(|t| (t.location(), t.path.clone()))
                        .collect()
                })
                .or_else(|| {
                    // Admission-control overflow (§4.1 step 5): at the cap,
                    // advertise the overflow server so a redirected client
                    // knows where to go.
                    if ino == ROOT_INO && self.shared.state.at_client_cap() {
                        self.shared
                            .overflow_addr
                            .as_ref()
                            .map(|addr| vec![(addr.clone(), "/".to_string())])
                    } else {
                        None
                    }
                })
                .map(|locs| (String::new(), locs)),
        }
    }

    pub(super) fn op_getattr(&self, mask: &AttrMask) -> OpResult {
        let fh = match self.current(OP_GETATTR) {
            Ok(fh) => fh,
            Err(r) => return r,
        };
        let found = self.look(|fs| Ok((Self::inode_of(fs, fh)?, Space::of(fs))));
        let (inode, space) = match found {
            Ok(f) => f,
            Err(st) => return OpResult::err(OP_GETATTR, st),
        };
        let ino = match fh {
            Fh::Live(ino) | Fh::Snapshot { ino, .. } => ino,
            Fh::SnapshotsDir => u64::MAX,
        };
        let fh_bytes = self.fh_attr_bytes(&fh, &inode);
        let mut fa = self.make_file_attrs(ino, &inode, fh_bytes, space);
        if mask.wants(FATTR4_FS_LOCATIONS) && fa.fs_locations.is_none() {
            fa.fs_locations = self.own_place();
        }
        let vals = AttrValues::encode(mask, &fa);
        let mut w = Writer::new();
        vals.encode_result(&mut w);
        OpResult::ok(OP_GETATTR, w.into_bytes())
    }

    pub(super) fn op_read(&self, offset: u64, count: u32) -> OpResult {
        let fh = match self.current(OP_READ) {
            Ok(fh) => fh,
            Err(r) => return r,
        };
        // Less than was asked for is right: `eof` says whether more is there.
        let count = match self.room_for(count.min(1024 * 1024) as usize) {
            Ok(n) => n,
            Err(st) => return OpResult::err(OP_READ, st),
        };
        let ahead = Cell::new(None);
        let read = self.look(|fs| match Self::inode_of(fs, fh)?.ftype {
            FTYPE_FILE => self.read_file(fs, fh, offset, count, &ahead),
            FTYPE_DIR => Err(NFS4ERR_ISDIR),
            _ => Err(NFS4ERR_INVAL),
        });
        let (data, size) = match read {
            Ok(r) => r,
            Err(st) => return OpResult::err(OP_READ, st),
        };
        self.take_room(data.len());
        let eof = offset.saturating_add(data.len() as u64) >= size;
        let mut w = Writer::new();
        w.bool(eof);
        w.opaque(&data);
        OpResult::ok(OP_READ, w.into_bytes())
    }

    /// READLINK: the target of a symlink, which anyone may read.
    pub(super) fn op_readlink(&self) -> OpResult {
        let target = self.current(OP_READLINK).and_then(|fh| {
            let ahead = Cell::new(None);
            let read = self.look(|fs| {
                let inode = Self::inode_of(fs, fh)?;
                match inode.ftype {
                    FTYPE_SYMLINK if inode.size > self.room.get() as u64 => Err(NFS4ERR_RESOURCE),
                    FTYPE_SYMLINK => self.read_file(fs, fh, 0, inode.size as usize, &ahead),
                    _ => Err(NFS4ERR_INVAL),
                }
            });
            read.map_err(|st| OpResult::err(OP_READLINK, st))
        });
        match target {
            Ok((target, _)) => {
                self.take_room(target.len());
                let mut w = Writer::new();
                w.opaque(&target);
                OpResult::ok(OP_READLINK, w.into_bytes())
            }
            Err(r) => r,
        }
    }

    /// Read from a file the caller may read. Returns the data and the file's
    /// size. `ahead` keeps what [`Fs::plan_read`] said for the next try of
    /// the same request.
    fn read_file(
        &self,
        fs: &Fs,
        fh: Fh,
        offset: u64,
        len: usize,
        ahead: &Cell<Option<u64>>,
    ) -> Result<(Vec<u8>, u64), u32> {
        let inode = Self::inode_of(fs, fh)?;
        if inode.ftype == FTYPE_DIR {
            return Err(NFS4ERR_ISDIR);
        }
        if !perm::may_read(&self.cred, &inode) {
            return Err(NFS4ERR_ACCESS);
        }
        let data = match fh {
            Fh::Live(ino) => {
                let plan = || fs.plan_read(ino, offset, len);
                ahead.set(Some(ahead.get().unwrap_or_else(plan)));
                fs.read_ahead(ino, offset, len, ahead.get().unwrap_or(0))
            }
            Fh::Snapshot { snap_id, ino } => fs.snapshot_read(snap_id as u64, ino, offset, len),
            Fh::SnapshotsDir => return Err(NFS4ERR_ISDIR),
        };
        Ok((data.map_err(fs_to_nfs)?, inode.size))
    }

    pub(super) fn op_access(&self, access: u32) -> OpResult {
        let fh = match self.current(OP_ACCESS) {
            Ok(fh) => fh,
            Err(r) => return r,
        };
        let inode = match self.look(|fs| Self::inode_of(fs, fh)) {
            Ok(i) => i,
            Err(st) => return OpResult::err(OP_ACCESS, st),
        };
        // Snapshots are read-only.
        let writable = self.writable() && matches!(fh, Fh::Live(_));
        let (supported, allowed) = perm::access_bits(&self.cred, &inode, writable);
        let mut w = Writer::new();
        w.u32(supported);
        w.u32(access & allowed);
        OpResult::ok(OP_ACCESS, w.into_bytes())
    }
}
