//! Operations that change a file: SETATTR, WRITE and LAYOUTCOMMIT.

use churnfs_core::engine::{check_new_size, write_end, Fs, SetAttrs, FTYPE_FILE};

use super::{fattr_str, fs_to_nfs, Fh, Session};
use crate::nfs4::{
    AttrMask, OpResult, DATA_SYNC4, FATTR4_MODE, FATTR4_OWNER, FATTR4_OWNER_GROUP, FATTR4_SIZE,
    FATTR4_TIME_ACCESS_SET, FATTR4_TIME_MODIFY_SET, FILE_SYNC4, NFS4ERR_ACCESS, NFS4ERR_BADSESSION,
    NFS4ERR_INVAL, NFS4ERR_NOFILEHANDLE, NFS4ERR_NOTSUPP, NFS4ERR_RECALLCONFLICT, NFS4ERR_ROFS,
    NFS4ERR_SERVERFAULT, OP_LAYOUTCOMMIT, OP_SETATTR, OP_WRITE, SET_TO_CLIENT_TIME4,
    SET_TO_SERVER_TIME4,
};
use crate::perm;
use crate::xdr::Writer;

impl Session {
    pub(super) fn op_layoutcommit(
        &mut self,
        offset: u64,
        length: u64,
        blocks: &[(u64, u64)],
        new_size: Option<u64>,
    ) -> OpResult {
        let sessionid = match self.session41 {
            Some(s) => s,
            None => return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_BADSESSION),
        };
        let ds_addr = match &self.shared.ds_addr {
            Some(a) => a.clone(),
            None => return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_NOTSUPP),
        };
        let ino = match self.current_live(OP_LAYOUTCOMMIT) {
            Ok(i) => i,
            Err(r) => return r,
        };
        if !self.writable() {
            return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_ROFS);
        }
        let end = match write_end(offset, usize::try_from(length).unwrap_or(usize::MAX)) {
            Ok(end) => end,
            Err(e) => return OpResult::err(OP_LAYOUTCOMMIT, fs_to_nfs(e)),
        };
        // Every block must begin inside the range.
        if blocks.len() as u64 > length.div_ceil(4096) {
            return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_INVAL);
        }
        // The commit must fall inside an outstanding, non-recalled layout.
        {
            let layouts = self.shared.layouts.lock().unwrap();
            match layouts.find(&sessionid, self.key(ino), offset, length) {
                None => return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_BADSESSION),
                Some(l) if l.recalled => {
                    return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_RECALLCONFLICT)
                }
                Some(_) => {}
            }
        }
        // Verify each block from the DS and write it into the CoW file.
        // Blocks are in offset order, 4KiB each.
        let mut fs = self.fs_mut();
        let inode = match self.check_write(&fs, ino) {
            Ok(i) => i,
            Err(st) => return OpResult::err(OP_LAYOUTCOMMIT, st),
        };
        if let Err(e) = check_new_size(inode.size, new_size.unwrap_or(0)) {
            return OpResult::err(OP_LAYOUTCOMMIT, fs_to_nfs(e));
        }
        for (i, (block_id, expect_sum)) in blocks.iter().enumerate() {
            let (data, ds_sum) = match Self::ds_read_block(&ds_addr, *block_id) {
                Ok(x) => x,
                Err(_e) => return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_SERVERFAULT),
            };
            if ds_sum != *expect_sum {
                // Client lied or DS corrupted: refuse the commit.
                return OpResult::err(OP_LAYOUTCOMMIT, NFS4ERR_BADSESSION);
            }
            // Only write the in-range tail of the last block.
            let off = offset + (i as u64) * 4096;
            let chunk = &data[..(end - off).min(4096) as usize];
            if i == 0 {
                if let Err(st) = self.drop_setid(&mut fs, ino, &inode) {
                    return OpResult::err(OP_LAYOUTCOMMIT, st);
                }
            }
            if let Err(e) = fs.write(ino, off, chunk) {
                return OpResult::err(OP_LAYOUTCOMMIT, fs_to_nfs(e));
            }
        }
        if let Some(sz) = new_size {
            use churnfs_core::engine::SetAttrs;
            if blocks.is_empty() {
                if let Err(st) = self.drop_setid(&mut fs, ino, &inode) {
                    return OpResult::err(OP_LAYOUTCOMMIT, st);
                }
            }
            let size = SetAttrs {
                size: Some(sz),
                ..Default::default()
            };
            if let Err(e) = fs.setattr(ino, &size) {
                return OpResult::err(OP_LAYOUTCOMMIT, fs_to_nfs(e));
            }
        }
        // Atomic CoW commit: the pointer swing.
        drop(fs);
        if let Err(st) = self.sync_open_txg() {
            return OpResult::err(OP_LAYOUTCOMMIT, st);
        }
        let mut w = Writer::new();
        w.bool(false); // no new size info to return
        OpResult::ok(OP_LAYOUTCOMMIT, w.into_bytes())
    }

    /// RFC 7530 §16.34: SETATTR4res always includes attrsset, even on error.
    pub(super) fn setattr_err(status: u32) -> OpResult {
        let mut w = Writer::new();
        w.u32(0); // empty bitmap
        OpResult {
            opnum: OP_SETATTR,
            status,
            body: w.into_bytes(),
        }
    }

    pub(super) fn op_setattr(&mut self, attrs: &[(u32, Vec<u8>)]) -> OpResult {
        let ino = match self.current_live(OP_SETATTR) {
            Ok(i) => i,
            Err(_) => return Self::setattr_err(NFS4ERR_NOFILEHANDLE),
        };
        let mut sa = SetAttrs {
            mode: None,
            uid: None,
            gid: None,
            size: None,
            atime: None,
            mtime: None,
        };
        // Whose clock the times come from decides who may set them.
        let (mut client_time, mut server_time) = (false, false);
        for (attr, val) in attrs {
            match *attr {
                FATTR4_MODE => {
                    if val.len() >= 4 {
                        sa.mode = Some(u32::from_be_bytes(val[..4].try_into().unwrap()));
                    }
                }
                FATTR4_SIZE => {
                    if val.len() >= 8 {
                        sa.size = Some(u64::from_be_bytes(val[..8].try_into().unwrap()));
                    }
                }
                FATTR4_OWNER => match perm::parse_id(fattr_str(val)) {
                    Ok(uid) => sa.uid = Some(uid),
                    Err(s) => return Self::setattr_err(s),
                },
                FATTR4_OWNER_GROUP => match perm::parse_id(fattr_str(val)) {
                    Ok(gid) => sa.gid = Some(gid),
                    Err(s) => return Self::setattr_err(s),
                },
                FATTR4_TIME_ACCESS_SET | FATTR4_TIME_MODIFY_SET => {
                    // settime4: SET_TO_SERVER_TIME4, or SET_TO_CLIENT_TIME4
                    // followed by nfstime4 (seconds, nseconds).
                    let how = val
                        .get(..4)
                        .map(|b| u32::from_be_bytes(b.try_into().unwrap()));
                    client_time |= how == Some(SET_TO_CLIENT_TIME4);
                    server_time |= how == Some(SET_TO_SERVER_TIME4);
                    let t = match how {
                        Some(SET_TO_SERVER_TIME4) => Some(
                            std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_secs())
                                .unwrap_or(0),
                        ),
                        Some(SET_TO_CLIENT_TIME4) if val.len() >= 16 => {
                            let secs = i64::from_be_bytes(val[4..12].try_into().unwrap());
                            (secs >= 0).then_some(secs as u64)
                        }
                        _ => return Self::setattr_err(NFS4ERR_INVAL),
                    };
                    if *attr == FATTR4_TIME_ACCESS_SET {
                        sa.atime = t;
                    } else {
                        sa.mtime = t;
                    }
                }
                47 | 53 => {
                    // time_access/time_modify: (seconds, nseconds)
                    client_time = true;
                    if val.len() >= 12 {
                        let secs = i64::from_be_bytes(val[..8].try_into().unwrap());
                        if secs >= 0 {
                            let t = secs as u64;
                            if *attr == 47 {
                                sa.atime = Some(t);
                            } else {
                                sa.mtime = Some(t);
                            }
                        }
                    }
                }
                _ => return Self::setattr_err(NFS4ERR_NOTSUPP),
            }
        }
        let mut set = |fs: &mut Fs| {
            // The engine would set mtime and ctime.
            if attrs.is_empty() {
                return Ok(());
            }
            let inode = Self::inode_of(fs, Fh::Live(ino))?;
            perm::check_setattr(&self.cred, &inode, &mut sa, client_time, server_time)?;
            fs.setattr(ino, &sa).map_err(fs_to_nfs)
        };
        let result = set(&mut self.fs_mut());
        match result {
            Ok(()) => {
                let mut w = Writer::new();
                // attrset: which attrs were set
                let mut mask = AttrMask { words: vec![0, 0] };
                for (attr, _) in attrs {
                    let word = (*attr / 32) as usize;
                    let bit = *attr % 32;
                    if word < mask.words.len() {
                        mask.words[word] |= 1 << bit;
                    }
                }
                mask.encode(&mut w);
                OpResult::ok(OP_SETATTR, w.into_bytes())
            }
            Err(s) => Self::setattr_err(s),
        }
    }

    pub(super) fn op_write(&mut self, offset: u64, stable: u32, data: &[u8]) -> OpResult {
        let ino = match self.current_live(OP_WRITE) {
            Ok(i) => i,
            Err(r) => return r,
        };
        // RFC 7530 §16.8: WRITE targets regular files. Reject symlinks
        // (and dirs) explicitly with INVAL rather than letting the engine
        // error mapping decide: writing a symlink's bytes would corrupt
        // its target, which POSIX makes unrepresentable.
        let write = |fs: &mut Fs| {
            let inode = Self::inode_of(fs, Fh::Live(ino))?;
            if inode.ftype != FTYPE_FILE {
                return Err(NFS4ERR_INVAL);
            }
            if !perm::may_write(&self.cred, &inode) {
                return Err(NFS4ERR_ACCESS);
            }
            if !data.is_empty() {
                // A refused write must leave the mode alone.
                write_end(offset, data.len()).map_err(fs_to_nfs)?;
                self.drop_setid(fs, ino, &inode)?;
            }
            fs.write(ino, offset, data).map_err(fs_to_nfs)
        };
        let result = write(&mut self.fs_mut());
        if let Err(s) = result {
            return OpResult::err(OP_WRITE, s);
        }
        // Transaction groups: stage the write, then handle stability.
        // FILE_SYNC4 waits for the open txg to sync (coalescing many
        // concurrent sync writes onto one fsync); UNSTABLE just dirties
        // the in-memory trees (no disk I/O).
        // R2: DATA_SYNC4 must also be durable (RFC 7530 §16.8.3). We treat
        // it as FILE_SYNC4 (full sync); this is stronger than required
        // (data-only) but correct.
        let committed = if stable == FILE_SYNC4 || stable == DATA_SYNC4 {
            if let Err(s) = self.sync_open_txg() {
                return OpResult::err(OP_WRITE, s);
            }
            FILE_SYNC4
        } else {
            // UNSTABLE: do not call commit_async() (which would flush to
            // disk). Just leave the trees dirty in memory; the background
            // thread will stage and sync them later.
            stable
        };
        let mut w = Writer::new();
        w.u32(data.len() as u32);
        w.u32(committed);
        // R2: return the volume's write verifier (RFC 7530 §16.8.3). Clients
        // compare WRITE and COMMIT verifiers to detect server restart.
        w.opaque_fixed(&self.slot().verifier());
        OpResult::ok(OP_WRITE, w.into_bytes())
    }
}
