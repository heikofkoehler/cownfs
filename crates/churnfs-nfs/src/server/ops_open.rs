//! Open state and locks: OPEN, CLOSE, OPEN_DOWNGRADE, LOCK, LOCKT, LOCKU and
//! RELEASE_LOCKOWNER.

use std::sync::Arc;

use churnfs_core::engine::{check_new_size, Fs, SetAttrs, FTYPE_DIR, FTYPE_FILE};

use super::{fs_to_nfs, ChangeInfo, CreateAttrs, Fh, Session};
use crate::nfs4::{
    base_lock_type, AttrMask, LockDenied, NfsError, OpResult, StateId, EXCLUSIVE4, FATTR4_SIZE,
    FATTR4_TIME_ACCESS, FATTR4_TIME_MODIFY, GUARDED4, NFS4ERR_ACCESS, NFS4ERR_DENIED,
    NFS4ERR_EXIST, NFS4ERR_EXPIRED, NFS4ERR_INVAL, NFS4ERR_ISDIR, NFS4ERR_NOENT, NFS4ERR_NOTSUPP,
    NFS4ERR_ROFS, NFS4ERR_SERVERFAULT, NFS4ERR_STALE_STATEID, OPEN4_CREATE, OP_CLOSE, OP_LOCK,
    OP_LOCKT, OP_LOCKU, OP_OPEN, OP_OPEN_DOWNGRADE, OP_RELEASE_LOCKOWNER,
};
use crate::perm;
use crate::slot::FileKey;
use crate::state::{
    Answer, Begun, Claim, LockArgs, Locker, OpenAnswer, OpenArgs, Opened, Reserved, Step,
    OPEN4_SHARE_ACCESS_WRITE,
};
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
    /// Every check comes before the first change, also that of the share modes:
    /// the entry in the open state is made under the same lock of the
    /// filesystem, before the file is emptied. So an OPEN that is refused has
    /// changed nothing, whoever else opens the file meanwhile.
    pub(super) fn op_open(
        &mut self,
        begun: Begun<'_>,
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
        let step = match begun.step() {
            Ok(step) => step,
            Err(Answer::Open(first)) => return self.open_again(first.0, first.1),
            Err(_) => return OpResult::err(OP_OPEN, NFS4ERR_SERVERFAULT),
        };
        // Grace/reclaim (RFC 7530 §8.4): CLAIM_PREVIOUS(1) reclaims a
        // pre-restart open; other non-null claims are unsupported.
        if claim_type == 1 {
            return self.op_open_reclaim(step, clientid, owner, share_access, share_deny);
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
        // An OPEN that is refused must not create or truncate anything: the
        // client repeats it, and the mode of a file left behind (0444) could
        // then keep out its own creator.
        let status = |e| match e {
            NfsError::Status(s) => s,
            _ => NFS4ERR_SERVERFAULT,
        };
        let state = Arc::clone(&self.shared.state);
        let volume = self.slot().uuid();
        let may_open = || state.check_open(clientid, &volume, false).map_err(status);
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
            if create && Self::is_taken_name(dir, filename) {
                return Err(NFS4ERR_EXIST);
            }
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
        // The entry in the open state. Nobody else hears of it before
        // `confirm`, and it is gone again if anything fails until then.
        let reserve = |file, claim| -> Result<Reserved<'_>, u32> {
            let args = OpenArgs {
                client: clientid,
                owner,
                file: self.state_key(file)?,
                access: share_access,
                deny: share_deny,
                claim,
            };
            state.reserve(step.as_ref(), args).map_err(status)
        };
        let planned = match self.look(&plan) {
            Err(st) => Err(st),
            Ok((OpenPlan::Open(file), change)) => reserve(file, Claim::Name)
                .map(|open| (file, unchanged(change), nothing_set(), open)),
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
                        let file = Fh::Live(ino);
                        // The client may have gone since `may_open`.
                        let open = reserve(file, Claim::Created).inspect_err(|_| {
                            let _ = fs.unlink(dir_ino, filename);
                        })?;
                        Ok((file, cinfo, ca.attrset, open))
                    }
                    OpenPlan::Truncate(ino) => {
                        let file = Fh::Live(ino);
                        let open = reserve(file, Claim::Name)?;
                        let inode = Self::inode_of(fs, file)?;
                        let attrs = SetAttrs {
                            size: Some(0),
                            mode: self.without_setid(&inode),
                            ..Default::default()
                        };
                        fs.setattr(ino, &attrs).map_err(fs_to_nfs)?;
                        let mut attrset = nothing_set();
                        attrset.words[0] |= 1 << FATTR4_SIZE;
                        Ok((file, unchanged(dir_change), attrset, open))
                    }
                    OpenPlan::Open(file) => {
                        let open = reserve(file, Claim::Name)?;
                        Ok((file, unchanged(dir_change), nothing_set(), open))
                    }
                }
            }),
        };
        let (file, cinfo, mut attrset, open) = match planned {
            Ok(done) => done,
            Err(st) => return OpResult::err(OP_OPEN, st),
        };
        if exclusive {
            attrset.words[1] |= verf_attrs;
        }
        let (snap, ino) = match file {
            Fh::Snapshot { snap_id, ino } => (snap_id, ino),
            Fh::Live(ino) => (0, ino),
            Fh::SnapshotsDir => return OpResult::err(OP_OPEN, NFS4ERR_ISDIR),
        };
        let answer = OpenAnswer {
            before: cinfo.before,
            after: cinfo.after,
            atomic: true,
            attrset: [attrset.words[0], attrset.words[1]],
            snap,
            ino,
            synced: create,
            ..OpenAnswer::default()
        };
        self.move_fh(file);
        // Also if the file was there: what made it may not be durable yet.
        if create {
            if let Err(s) = self.sync_names() {
                return OpResult::err(OP_OPEN, s);
            }
        }
        match open.confirm(step, answer.clone()) {
            Ok(opened) => self.opened(opened, &answer),
            Err(e) => OpResult::err(OP_OPEN, status(e)),
        }
    }

    /// The key of a file of the current volume in the open state.
    fn state_key(&self, file: Fh) -> Result<FileKey, u32> {
        match file {
            Fh::Snapshot { snap_id, ino } => Ok(FileKey {
                snap: snap_id,
                ..self.key(ino)
            }),
            Fh::Live(ino) => Ok(self.key(ino)),
            Fh::SnapshotsDir => Err(NFS4ERR_ISDIR),
        }
    }

    /// The answer to an OPEN whose open is in the table. If the commit that it
    /// waits for fails, the open is taken back.
    fn opened(&mut self, opened: Opened, answer: &OpenAnswer) -> OpResult {
        let res = Self::encode_open_response(&opened.id, answer);
        if let (true, Some(t)) = (answer.synced, &mut self.pending) {
            t.opened.push((Arc::clone(&self.shared.state), opened));
        }
        res
    }

    /// An OPEN that comes again, because its reply was lost or has not been
    /// sent yet: the answer of the first one, which waits like that did.
    fn open_again(&mut self, opened: Opened, answer: OpenAnswer) -> OpResult {
        // The request was the same, so its directory is the current file.
        if let Err(r) = self.current(OP_OPEN) {
            return r;
        }
        self.move_fh(match answer.snap {
            0 => Fh::Live(answer.ino),
            snap_id => Fh::Snapshot {
                snap_id,
                ino: answer.ino,
            },
        });
        if answer.synced {
            if let Err(s) = self.sync_names() {
                self.shared.state.take_back(&opened);
                return OpResult::err(OP_OPEN, s);
            }
        }
        self.opened(opened, &answer)
    }

    /// Encode the OPEN response. `attrset` lists the createattrs the server
    /// applied (for EXCLUSIVE4: the attrs that hold the verifier, which the
    /// client must overwrite with a SETATTR).
    fn encode_open_response(stateid: &StateId, answer: &OpenAnswer) -> OpResult {
        let mut w = Writer::new();
        stateid.encode(&mut w);
        w.bool(answer.atomic);
        w.u64(answer.before);
        w.u64(answer.after);
        // rflags (OPEN4_RESULT_* bits; 0 = nothing special)
        w.u32(0);
        // attrset: bitmap4 of attributes set during create
        let words = answer.attrset.to_vec();
        AttrMask { words }.encode(&mut w);
        // delegation type: OPEN_DELEGATE_NONE = 0
        w.u32(0);
        OpResult::ok(OP_OPEN, w.into_bytes())
    }

    /// OPEN with CLAIM_PREVIOUS (RFC 7530 §8.4): reclaim an open held before
    /// a server restart. The claim carries no filename; the current FH must
    /// already be the file (the client did PUTFH before OPEN).
    fn op_open_reclaim(
        &mut self,
        step: Option<Step<'_>>,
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
        let args = OpenArgs {
            client: clientid,
            owner,
            file: self.key(file_ino),
            access: share_access,
            deny: share_deny,
            claim: Claim::Previous,
        };
        // It names no directory, so there are no change attributes.
        let answer = OpenAnswer {
            ino: file_ino,
            ..OpenAnswer::default()
        };
        let state = Arc::clone(&self.shared.state);
        let opened = state
            .check_open(clientid, &args.file.volume, true)
            .and_then(|()| state.reserve(step.as_ref(), args))
            .and_then(|open| open.confirm(step, answer.clone()));
        match opened {
            Ok(opened) => self.opened(opened, &answer),
            Err(NfsError::Status(s)) => OpResult::err(OP_OPEN, s),
            Err(_) => OpResult::err(OP_OPEN, NFS4ERR_SERVERFAULT),
        }
    }

    /// The status for a state ID that an operation refused with `status`.
    ///
    /// STALE_STATEID tells a client that the server started again. What it does
    /// then is for all volumes of the server, and at the end its ID of this
    /// server is found to be good: so one that is known here is only told that
    /// this open or lock is gone. In a cluster, where a volume can come from a
    /// node that crashed, that happens without any start.
    fn state_error(&self, status: u32, named: &StateId) -> u32 {
        if status != NFS4ERR_STALE_STATEID {
            return status;
        }
        let state = &self.shared.state;
        let known = || self.client.is_some_and(|client| state.knows(client));
        if self.shared.cluster.is_some() && known() {
            return NFS4ERR_EXPIRED;
        }
        let volume = self.slot.as_ref().map(|slot| slot.uuid());
        state.missing_state(volume.as_ref(), named)
    }

    pub(super) fn op_close(&mut self, begun: Begun<'_>, stateid: &StateId) -> OpResult {
        let closed = match begun.step() {
            Ok(step) => self.shared.state.do_close(step, stateid),
            Err(_) => Ok(()),
        };
        match closed {
            Ok(()) => {
                // CLOSE4resok: return the "closed" stateid (all zeros per RFC 7530 §16.2.3)
                let mut w = Writer::new();
                w.u32(0xffffffff); // seqid = all-ones (invalidated)
                w.opaque_fixed(&[0u8; 12]); // other = zeroes
                OpResult::ok(OP_CLOSE, w.into_bytes())
            }
            Err(NfsError::Status(s)) => OpResult::err(OP_CLOSE, self.state_error(s, stateid)),
            Err(_) => OpResult::err(OP_CLOSE, NFS4ERR_SERVERFAULT),
        }
    }

    pub(super) fn op_open_downgrade(
        &mut self,
        begun: Begun<'_>,
        stateid: &StateId,
        share_access: u32,
        share_deny: u32,
    ) -> OpResult {
        let state = &self.shared.state;
        let done = match begun.step() {
            Ok(step) => state.do_open_downgrade(step, stateid, share_access, share_deny),
            Err(Answer::State(first)) => Ok(first),
            Err(_) => Err(NfsError::Status(NFS4ERR_SERVERFAULT)),
        };
        match done {
            Ok(new_stateid) => {
                let mut w = Writer::new();
                new_stateid.encode(&mut w);
                OpResult::ok(OP_OPEN_DOWNGRADE, w.into_bytes())
            }
            Err(NfsError::Status(s)) => {
                OpResult::err(OP_OPEN_DOWNGRADE, self.state_error(s, stateid))
            }
            Err(_) => OpResult::err(OP_OPEN_DOWNGRADE, NFS4ERR_SERVERFAULT),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn op_lock(
        &mut self,
        begun: Begun<'_>,
        locktype: u32,
        reclaim: bool,
        offset: u64,
        length: u64,
        new_lock_owner: bool,
        open_stateid: &StateId,
        lock_seqid: u32,
        lock_stateid: &StateId,
        lock_owner: &(u64, Vec<u8>),
    ) -> OpResult {
        let step = match begun.step() {
            Ok(step) => step,
            Err(Answer::State(first)) => return Self::encode_lock_response(&first),
            Err(_) => return OpResult::err(OP_LOCK, NFS4ERR_SERVERFAULT),
        };
        let file_ino = match self.current_live(OP_LOCK) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let Some(locktype) = base_lock_type(locktype) else {
            return OpResult::err(OP_LOCK, NFS4ERR_INVAL);
        };
        let locker = match new_lock_owner {
            true => Locker::New {
                open: open_stateid,
                client: self.session41.is_none().then_some(lock_owner.0),
                owner: &lock_owner.1,
                seqid: lock_seqid,
            },
            false => Locker::Existing(lock_stateid),
        };
        let args = LockArgs {
            locker,
            file: self.key(file_ino),
            locktype,
            offset,
            length,
            reclaim,
        };
        match self.shared.state.lock(step, args) {
            Ok(stateid) => Self::encode_lock_response(&stateid),
            Err(NfsError::LockDenied(denied)) => Self::denied(OP_LOCK, &denied),
            Err(NfsError::Status(s)) => {
                let named = if new_lock_owner {
                    open_stateid
                } else {
                    lock_stateid
                };
                OpResult::err(OP_LOCK, self.state_error(s, named))
            }
            Err(_) => OpResult::err(OP_LOCK, NFS4ERR_SERVERFAULT),
        }
    }

    /// The result of a LOCK or LOCKT that this lock is in the way of.
    fn denied(opnum: u32, lock: &LockDenied) -> OpResult {
        let mut w = Writer::new();
        lock.encode(&mut w);
        OpResult {
            opnum,
            status: NFS4ERR_DENIED,
            body: w.into_bytes(),
        }
    }

    /// Needs no open, so the type of the file is checked here, and its mode does not
    /// count: a program may ask for a file that it can no longer open. Nobody has a
    /// lock on a file in a snapshot.
    pub(super) fn op_lockt(
        &self,
        locktype: u32,
        offset: u64,
        length: u64,
        clientid: u64,
        owner: &[u8],
    ) -> OpResult {
        let fh = match self.current(OP_LOCKT) {
            Ok(fh) => fh,
            Err(r) => return r,
        };
        let file = self.look(|fs| match Self::inode_of(fs, fh)?.ftype {
            FTYPE_FILE => self.state_key(fh),
            FTYPE_DIR => Err(NFS4ERR_ISDIR),
            _ => Err(NFS4ERR_INVAL),
        });
        let file = match file {
            Ok(file) => file,
            Err(st) => return OpResult::err(OP_LOCKT, st),
        };
        let Some(locktype) = base_lock_type(locktype) else {
            return OpResult::err(OP_LOCKT, NFS4ERR_INVAL);
        };
        let state = &self.shared.state;
        match state.test_lock(clientid, owner, file, locktype, offset, length) {
            Ok(()) => OpResult::ok(OP_LOCKT, Vec::new()),
            Err(NfsError::LockDenied(denied)) => Self::denied(OP_LOCKT, &denied),
            Err(NfsError::Status(s)) => OpResult::err(OP_LOCKT, s),
            Err(_) => OpResult::err(OP_LOCKT, NFS4ERR_SERVERFAULT),
        }
    }

    pub(super) fn op_release_lockowner(&self, clientid: u64, owner: &[u8]) -> OpResult {
        match self.shared.state.release_owner(clientid, owner) {
            Ok(()) => OpResult::ok(OP_RELEASE_LOCKOWNER, Vec::new()),
            Err(NfsError::Status(s)) => OpResult::err(OP_RELEASE_LOCKOWNER, s),
            Err(_) => OpResult::err(OP_RELEASE_LOCKOWNER, NFS4ERR_SERVERFAULT),
        }
    }

    fn encode_lock_response(stateid: &StateId) -> OpResult {
        let mut w = Writer::new();
        stateid.encode(&mut w);
        OpResult::ok(OP_LOCK, w.into_bytes())
    }

    pub(super) fn op_locku(
        &mut self,
        begun: Begun<'_>,
        stateid: &StateId,
        offset: u64,
        length: u64,
    ) -> OpResult {
        let done = match begun.step() {
            Ok(step) => self.shared.state.unlock(step, stateid, offset, length),
            Err(Answer::State(first)) => Ok(first),
            Err(_) => Err(NfsError::Status(NFS4ERR_SERVERFAULT)),
        };
        match done {
            Ok(sid) => {
                let mut w = Writer::new();
                sid.encode(&mut w);
                OpResult::ok(OP_LOCKU, w.into_bytes())
            }
            Err(NfsError::Status(s)) => OpResult::err(OP_LOCKU, self.state_error(s, stateid)),
            Err(_) => OpResult::err(OP_LOCKU, NFS4ERR_SERVERFAULT),
        }
    }
}
