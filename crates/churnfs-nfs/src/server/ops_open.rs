//! Open state and locks: OPEN, CLOSE, OPEN_DOWNGRADE, LOCK and LOCKU.

use std::sync::Arc;

use churnfs_core::engine::{check_new_size, Fs, SetAttrs, FTYPE_DIR, FTYPE_FILE};

use super::{fs_to_nfs, ChangeInfo, CreateAttrs, Fh, Session};
use crate::nfs4::{
    base_lock_type, AttrMask, NfsError, OpResult, StateId, EXCLUSIVE4, FATTR4_SIZE,
    FATTR4_TIME_ACCESS, FATTR4_TIME_MODIFY, GUARDED4, NFS4ERR_ACCESS, NFS4ERR_DENIED,
    NFS4ERR_EXIST, NFS4ERR_INVAL, NFS4ERR_ISDIR, NFS4ERR_NOENT, NFS4ERR_NOTSUPP, NFS4ERR_ROFS,
    NFS4ERR_SERVERFAULT, OPEN4_CREATE, OP_CLOSE, OP_LOCK, OP_LOCKU, OP_OPEN, OP_OPEN_DOWNGRADE,
};
use crate::perm;
use crate::state::{OpenRecord, OPEN4_SHARE_ACCESS_WRITE};
use crate::xdr::Writer;

/// What an OPEN by name does, once every check has passed.
enum OpenPlan {
    /// Open this file as it is.
    Open(Fh),
    /// Empty this live file, then open it.
    Truncate(u64),
    /// Create the file.
    Create(CreateAttrs),
}

impl Session {
    pub(super) fn op_open(
        &mut self,
        seqid: u32,
        clientid: u64,
        owner: &[u8],
        share_access: u32,
        share_deny: u32,
        opentype: u32,
        createmode: u32,
        createattrs: &[(u32, Vec<u8>)],
        createverf: &[u8; 8],
        claim_type: u32,
        filename: &[u8],
    ) -> OpResult {
        // P5: support CLAIM_NULL (open by name) with optional CREATE.
        // P6 will add real share/state management.
        // Grace/reclaim (RFC 7530 §8.4): CLAIM_PREVIOUS(1) reclaims a
        // pre-restart open; other non-null claims are unsupported.
        if claim_type == 1 {
            return self.op_open_reclaim(seqid, clientid, owner, share_access, share_deny);
        }
        if claim_type != 0 {
            return OpResult::err(OP_OPEN, NFS4ERR_NOTSUPP);
        }
        if let Err(e) = Self::check_name(filename, OP_OPEN) {
            return e;
        }
        // Resolve the directory handle: live or snapshot. Snapshot handles
        // allow read-only opens (no CREATE, no WRITE share access).
        let create = opentype == OPEN4_CREATE;
        let dir = match self.current(OP_OPEN) {
            Ok(Fh::SnapshotsDir) => return OpResult::err(OP_OPEN, NFS4ERR_ISDIR),
            Ok(Fh::Snapshot { .. }) if create || share_access & OPEN4_SHARE_ACCESS_WRITE != 0 => {
                return OpResult::err(OP_OPEN, NFS4ERR_ROFS);
            }
            Ok(fh) => fh,
            Err(r) => return r,
        };
        if Self::is_hidden(dir, filename) {
            let status = if create {
                NFS4ERR_ACCESS
            } else {
                NFS4ERR_NOENT
            };
            return OpResult::err(OP_OPEN, status);
        }
        // An OPEN that state.open() below would refuse must not create or
        // truncate anything: the client repeats it, and the mode of a file
        // left behind (0444) could then keep out its own creator.
        let status = |e| match e {
            NfsError::Status(s) => s,
            _ => NFS4ERR_SERVERFAULT,
        };
        let state = &self.shared.state;
        let may_open = || state.check_open(clientid, false).map_err(status);
        if let Err(st) = may_open() {
            return OpResult::err(OP_OPEN, st);
        }

        // EXCLUSIVE4 (RFC 7530 §16.16.5): the verifier is stored in the new
        // file's atime/mtime (as knfsd does). A retransmitted OPEN finds the
        // file with a matching verifier and succeeds; any other existing
        // file is NFS4ERR_EXIST. The client then sends a SETATTR to put
        // real times (and mode) in place, prompted by the attrset bits.
        let verf_atime = u32::from_be_bytes(createverf[..4].try_into().unwrap()) as u64;
        let verf_mtime = u32::from_be_bytes(createverf[4..].try_into().unwrap()) as u64;
        let exclusive = create && createmode == EXCLUSIVE4;
        let verf_attrs = (1 << (FATTR4_TIME_ACCESS - 32)) | (1 << (FATTR4_TIME_MODIFY - 32));

        // Decide what this OPEN does. Every check is in here. Also returns
        // the change attribute of the directory.
        let plan = |fs: &Fs| -> Result<(OpenPlan, u64), u32> {
            let dir_change = self.check_dir(fs, dir, perm::X)?.change;
            let found = match dir {
                Fh::Snapshot { snap_id, ino } => fs.snapshot_lookup(snap_id as u64, ino, filename),
                Fh::Live(ino) => fs.lookup(ino, filename),
                Fh::SnapshotsDir => return Err(NFS4ERR_ISDIR),
            };
            let Some((ino, _)) = found.map_err(fs_to_nfs)? else {
                // Snapshots are read-only: CREATE was already rejected above.
                if !create {
                    return Err(NFS4ERR_NOENT);
                }
                if exclusive {
                    let ca = CreateAttrs {
                        mode: 0o600,
                        owner: None,
                        group: None,
                        size: None,
                        attrset: AttrMask { words: vec![0, 0] },
                    };
                    return Ok((OpenPlan::Create(ca), dir_change));
                }
                let ca = Self::parse_createattrs(createattrs, true)?;
                check_new_size(0, ca.size.unwrap_or(0)).map_err(fs_to_nfs)?;
                return Ok((OpenPlan::Create(ca), dir_change));
            };
            if create && createmode == GUARDED4 {
                return Err(NFS4ERR_EXIST);
            }
            let file = match dir {
                Fh::Snapshot { snap_id, .. } => Fh::Snapshot { snap_id, ino },
                _ => Fh::Live(ino),
            };
            let inode = Self::inode_of(fs, file)?;
            let mut truncate = false;
            if exclusive {
                if inode.ftype != FTYPE_FILE
                    || inode.atime != verf_atime
                    || inode.mtime != verf_mtime
                {
                    return Err(NFS4ERR_EXIST);
                }
            } else if create {
                // UNCHECKED4 on an existing file (RFC 7530 §16.16.5): of the
                // attributes only a size of zero (O_TRUNC) applies.
                truncate = Self::parse_createattrs(createattrs, true)?.size == Some(0);
                if truncate {
                    if inode.ftype == FTYPE_DIR {
                        return Err(NFS4ERR_ISDIR);
                    }
                    if inode.ftype != FTYPE_FILE || share_access & OPEN4_SHARE_ACCESS_WRITE == 0 {
                        return Err(NFS4ERR_INVAL);
                    }
                }
            }
            // A replayed EXCLUSIVE4 is still the creator's own OPEN.
            if !perm::may_open(&self.cred, &inode, share_access, share_deny, exclusive) {
                return Err(NFS4ERR_ACCESS);
            }
            let plan = match truncate {
                true => OpenPlan::Truncate(ino),
                false => OpenPlan::Open(file),
            };
            Ok((plan, dir_change))
        };

        // A read guard is enough to open a file as it is. To create or
        // truncate, decide again under the write guard that makes the change:
        // things may have moved in between. Not every OPEN takes the write
        // guard, because a commit holds a read guard while it uploads.
        //
        // Only a new file changes the directory. Linux takes different values
        // to mean that this OPEN made the file, and then skips its own check
        // of the mode, so that O_CREAT with mode 0444 can write.
        let unchanged = |change| ChangeInfo {
            before: change,
            after: change,
        };
        let nothing_set = || AttrMask { words: vec![0, 0] };
        let planned = match self.look(&plan) {
            Err(st) => Err(st),
            Ok((OpenPlan::Open(file), change)) => Ok((file, unchanged(change), nothing_set())),
            Ok(_) => self.change(|fs| {
                may_open()?;
                let (p, dir_change) = plan(fs)?;
                match p {
                    OpenPlan::Create(ca) => {
                        let Fh::Live(dir_ino) = dir else {
                            return Err(NFS4ERR_ROFS);
                        };
                        self.check_dir(fs, dir, perm::W)?;
                        let (uid, gid, mode) = self.new_object(fs, dir_ino, &ca, false)?;
                        let attrs = SetAttrs {
                            size: ca.size,
                            atime: exclusive.then_some(verf_atime),
                            mtime: exclusive.then_some(verf_mtime),
                            ..Default::default()
                        };
                        let ino = fs
                            .create_with(dir_ino, filename, mode, uid, gid, &attrs)
                            .map_err(fs_to_nfs)?;
                        let cinfo = ChangeInfo::since(dir_change, fs, dir_ino)?;
                        Ok((Fh::Live(ino), cinfo, ca.attrset))
                    }
                    OpenPlan::Truncate(ino) => {
                        // state.open() below decides for good, but an OPEN
                        // that it refuses must not have cut the file.
                        state
                            .check_share(clientid, owner, self.key(ino), share_access, share_deny)
                            .map_err(status)?;
                        let inode = Self::inode_of(fs, Fh::Live(ino))?;
                        let attrs = SetAttrs {
                            size: Some(0),
                            mode: self.without_setid(&inode),
                            ..Default::default()
                        };
                        fs.setattr(ino, &attrs).map_err(fs_to_nfs)?;
                        let mut attrset = nothing_set();
                        attrset.words[0] |= 1 << FATTR4_SIZE;
                        Ok((Fh::Live(ino), unchanged(dir_change), attrset))
                    }
                    OpenPlan::Open(file) => Ok((file, unchanged(dir_change), nothing_set())),
                }
            }),
        };
        let (file, cinfo, mut attrset) = match planned {
            Ok(done) => done,
            Err(st) => return OpResult::err(OP_OPEN, st),
        };
        if exclusive {
            attrset.words[1] |= verf_attrs;
        }

        // Set the current FH to the opened file (snapshot-aware) and record
        // open state. Snapshot inodes are namespaced into the high bits for
        // the state table so they can't collide with live inodes.
        let state_ino = match file {
            Fh::Snapshot { snap_id, ino } => ((snap_id as u64) << 32) | ino,
            Fh::Live(ino) => ino,
            Fh::SnapshotsDir => return OpResult::err(OP_OPEN, NFS4ERR_ISDIR),
        };
        self.move_fh(file);
        // P6: create real open state with share reservation checking.
        let open_rec = match self.shared.state.open(
            seqid,
            clientid,
            owner.to_vec(),
            self.key(state_ino),
            share_access,
            share_deny,
            false,
        ) {
            Ok(rec) => rec,
            Err(NfsError::Status(s)) => return OpResult::err(OP_OPEN, s),
            Err(_) => return OpResult::err(OP_OPEN, NFS4ERR_SERVERFAULT),
        };
        // Also if the file was there: what made it may not be durable yet.
        if create {
            let id = &open_rec.stateid;
            let synced = self.sync_names();
            // Merged with an open that the client knows if it counts further.
            if id.seqid == 0 {
                match (&synced, &mut self.pending) {
                    (Err(_), _) => {
                        self.shared.state.forget_open(id);
                    }
                    (Ok(()), Some(t)) => {
                        t.opened.push((Arc::clone(&self.shared.state), id.clone()));
                    }
                    (Ok(()), None) => {}
                }
            }
            if let Err(s) = synced {
                return OpResult::err(OP_OPEN, s);
            }
        }
        Self::encode_open_response(&open_rec, &attrset, Some(cinfo))
    }

    /// Encode the OPEN response for an open record (shared by the
    /// CLAIM_NULL and CLAIM_PREVIOUS paths). `attrset` lists the
    /// createattrs the server applied (for EXCLUSIVE4: the attrs that hold
    /// the verifier, which the client must overwrite with a SETATTR).
    ///
    /// `cinfo` is None if the OPEN did not name a directory.
    fn encode_open_response(
        open_rec: &OpenRecord,
        attrset: &AttrMask,
        cinfo: Option<ChangeInfo>,
    ) -> OpResult {
        let mut w = Writer::new();
        open_rec.stateid.encode(&mut w);
        match cinfo {
            Some(cinfo) => cinfo.encode(&mut w),
            None => {
                w.bool(false); // not atomic, so the values say nothing
                w.u64(0);
                w.u64(0);
            }
        }
        // rflags (OPEN4_RESULT_* bits; 0 = nothing special)
        w.u32(0);
        // attrset: bitmap4 of attributes set during create
        attrset.encode(&mut w);
        // delegation type: OPEN_DELEGATE_NONE = 0
        w.u32(0);
        OpResult::ok(OP_OPEN, w.into_bytes())
    }

    /// OPEN with CLAIM_PREVIOUS (RFC 7530 §8.4): reclaim an open held before
    /// a server restart. The claim carries no filename; the current FH must
    /// already be the file (the client did PUTFH before OPEN).
    fn op_open_reclaim(
        &mut self,
        seqid: u32,
        clientid: u64,
        owner: &[u8],
        share_access: u32,
        share_deny: u32,
    ) -> OpResult {
        let file_ino = match self.current(OP_OPEN) {
            Ok(Fh::Live(ino)) => ino,
            Ok(_) => return OpResult::err(OP_OPEN, NFS4ERR_NOTSUPP),
            Err(r) => return r,
        };
        // The file must still exist, and the caller be allowed to open it.
        // Its owner always is: the mode may be one the owner itself could
        // not open again (O_CREAT with 0444).
        let inode = self.look(|fs| Self::inode_of(fs, Fh::Live(file_ino)));
        match inode {
            Ok(i) if perm::may_open(&self.cred, &i, share_access, share_deny, true) => {}
            Ok(_) => return OpResult::err(OP_OPEN, NFS4ERR_ACCESS),
            Err(st) => return OpResult::err(OP_OPEN, st),
        }
        let open_rec = match self.shared.state.open(
            seqid,
            clientid,
            owner.to_vec(),
            self.key(file_ino),
            share_access,
            share_deny,
            true,
        ) {
            Ok(rec) => rec,
            Err(NfsError::Status(s)) => return OpResult::err(OP_OPEN, s),
            Err(_) => return OpResult::err(OP_OPEN, NFS4ERR_SERVERFAULT),
        };
        Self::encode_open_response(&open_rec, &AttrMask { words: vec![0, 0] }, None)
    }

    pub(super) fn op_close(&mut self, seqid: u32, stateid: &StateId) -> OpResult {
        match self.shared.state.close(stateid, seqid) {
            Ok(()) => {
                // CLOSE4resok: return the "closed" stateid (all zeros per RFC 7530 §16.2.3)
                let mut w = Writer::new();
                w.u32(0xffffffff); // seqid = all-ones (invalidated)
                w.opaque_fixed(&[0u8; 12]); // other = zeroes
                OpResult::ok(OP_CLOSE, w.into_bytes())
            }
            Err(NfsError::Status(s)) => OpResult::err(OP_CLOSE, s),
            Err(_) => OpResult::err(OP_CLOSE, NFS4ERR_SERVERFAULT),
        }
    }

    pub(super) fn op_open_downgrade(
        &mut self,
        stateid: &StateId,
        seqid: u32,
        share_access: u32,
        share_deny: u32,
    ) -> OpResult {
        match self
            .shared
            .state
            .open_downgrade(stateid, seqid, share_access, share_deny)
        {
            Ok(new_stateid) => {
                let mut w = Writer::new();
                new_stateid.encode(&mut w);
                OpResult::ok(OP_OPEN_DOWNGRADE, w.into_bytes())
            }
            Err(NfsError::Status(s)) => OpResult::err(OP_OPEN_DOWNGRADE, s),
            Err(_) => OpResult::err(OP_OPEN_DOWNGRADE, NFS4ERR_SERVERFAULT),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn op_lock(
        &mut self,
        locktype: u32,
        reclaim: bool,
        offset: u64,
        length: u64,
        new_lock_owner: bool,
        _open_seqid: u32,
        open_stateid: &StateId,
        _lock_seqid: u32,
        lock_stateid: &StateId,
        lock_owner: &(u64, Vec<u8>),
    ) -> OpResult {
        let file_ino = match self.current_live(OP_LOCK) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let Some(locktype) = base_lock_type(locktype) else {
            return OpResult::err(OP_LOCK, NFS4ERR_INVAL);
        };
        // Length u64::MAX means to end of file.
        if length == 0 || (length != u64::MAX && offset.checked_add(length).is_none()) {
            return OpResult::err(OP_LOCK, NFS4ERR_INVAL);
        }
        // Attribute the lock to a client. For reclaim, the open_stateid is
        // pre-restart and unresolvable, so the lock_owner's clientid (on the
        // wire per RFC 7530) is authoritative. Otherwise resolve via the
        // open stateid.
        let (lock_clientid, lock_owner_bytes) = lock_owner;
        let clientid = if reclaim {
            if !new_lock_owner {
                // Reclaim is only meaningful for a new lock owner.
                return OpResult::err(OP_LOCK, NFS4ERR_INVAL);
            }
            *lock_clientid
        } else {
            match self.shared.state.find_open(open_stateid) {
                Some(o) => o.clientid,
                None => {
                    // An existing lock owner names its lock instead, which is
                    // not looked up yet.
                    let named = if new_lock_owner {
                        open_stateid
                    } else {
                        lock_stateid
                    };
                    return OpResult::err(OP_LOCK, self.shared.state.missing_state(named));
                }
            }
        };
        let open_st = if new_lock_owner && !reclaim {
            Some(open_stateid)
        } else {
            None
        };
        match self.shared.state.lock(
            clientid,
            lock_owner_bytes.to_vec(),
            self.key(file_ino),
            locktype,
            offset,
            length,
            open_st,
            reclaim,
        ) {
            Ok(rec) => {
                let mut w = Writer::new();
                rec.stateid.encode(&mut w);
                OpResult::ok(OP_LOCK, w.into_bytes())
            }
            Err(NfsError::LockDenied(d)) => {
                let mut w = Writer::new();
                d.encode(&mut w);
                OpResult {
                    opnum: OP_LOCK,
                    status: NFS4ERR_DENIED,
                    body: w.into_bytes(),
                }
            }
            Err(NfsError::Status(s)) => OpResult::err(OP_LOCK, s),
            Err(_) => OpResult::err(OP_LOCK, NFS4ERR_SERVERFAULT),
        }
    }

    pub(super) fn op_locku(
        &mut self,
        _locktype: u32,
        seqid: u32,
        stateid: &StateId,
        offset: u64,
        length: u64,
    ) -> OpResult {
        match self.shared.state.unlock(stateid, seqid, offset, length) {
            Ok(sid) => {
                let mut w = Writer::new();
                sid.encode(&mut w);
                OpResult::ok(OP_LOCKU, w.into_bytes())
            }
            Err(NfsError::Status(s)) => OpResult::err(OP_LOCKU, s),
            Err(_) => OpResult::err(OP_LOCKU, NFS4ERR_SERVERFAULT),
        }
    }
}
