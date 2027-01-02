//! Runs a COMPOUND: dispatch of its operations, sessions and client IDs.

use std::sync::Arc;
use std::time::Instant;

use churnfs_core::engine::ROOT_INO;
use churnfs_core::health::patiently;

use super::commit_loop::{changes_names, over_limit};
use super::conn::only_reads;
use super::waiting::{Ticket, Unsettled, Verdict};
use super::{fs_to_nfs, lock_recover, Fh, Session};
use crate::nfs4::{
    Compound, FileHandle, Op, OpResult, SnapFileHandle, NFS4ERR_BADSESSION, NFS4ERR_BADSLOT,
    NFS4ERR_BAD_SEQID, NFS4ERR_CLID_INUSE, NFS4ERR_DELAY, NFS4ERR_LEASE_MOVED,
    NFS4ERR_NOFILEHANDLE, NFS4ERR_OP_ILLEGAL, NFS4ERR_RESTOREFH, NFS4ERR_ROFS,
    NFS4ERR_SEQ_FALSE_RETRY, NFS4ERR_SEQ_MISORDERED, NFS4ERR_STALE_CLIENTID, NFS4_OK, OPEN4_CREATE,
    OP_COMMIT, OP_CREATE, OP_CREATE_SESSION, OP_DESTROY_CLIENTID, OP_DESTROY_SESSION,
    OP_EXCHANGE_ID, OP_GETFH, OP_ILLEGAL, OP_LINK, OP_LOOKUP, OP_OPEN, OP_PUTFH, OP_PUTROOTFH,
    OP_REMOVE, OP_RENAME, OP_RENEW, OP_RESTOREFH, OP_SAVEFH, OP_SEQUENCE, OP_SETATTR,
    OP_SETCLIENTID, OP_SETCLIENTID_CONFIRM, OP_WRITE,
};
use crate::state::{
    request_id, Asked, Begun, StateManager, StepOwner, OPEN4_SHARE_ACCESS_WRITE,
    OPEN4_SHARE_DENY_READ,
};
use crate::throttle::Limit;
use crate::xdr::Writer;

/// Does `op` change the opens or locks in a volume, or say what there is? They are
/// not in its commits, so none of it counts once the volume has another owner.
fn uses_locks(op: &Op) -> bool {
    matches!(
        op,
        Op::Open { .. }
            | Op::OpenDowngrade { .. }
            | Op::Close { .. }
            | Op::Lock { .. }
            | Op::LockU { .. }
            | Op::LockT { .. }
            | Op::ReleaseLockOwner { .. }
    )
}

impl Session {
    /// If `unsettled` is set afterwards, the results must wait for that.
    pub(super) fn run(&mut self, compound: &Compound) -> Vec<OpResult> {
        // Current and saved filehandles are per-COMPOUND (RFC 7530 §2.6):
        // each COMPOUND starts with no cfh/sfh. Clients must PUTFH first.
        self.reset_fhs();
        self.refused = false;
        self.unsettled = None;
        self.alone = compound.ops.len() == 1;
        let out = self.run_ops(compound);
        // `unsettled` has those of a reply that waits.
        self.in_use.clear();
        // An idle connection keeps no volume open.
        self.reset_fhs();
        out
    }

    fn run_ops(&mut self, compound: &Compound) -> Vec<OpResult> {
        // NFSv4.1: if the first op is SEQUENCE, run with exactly-once
        // semantics (replay detection via the session slot table).
        if let Some(Op::Sequence {
            sessionid,
            sequenceid,
            slotid,
            cachethis,
        }) = compound.ops.first()
        {
            return self.run_sessioned(compound, *sessionid, *sequenceid, *slotid, *cachethis);
        }
        if let Some(delay) = self.keep_out(compound) {
            return vec![delay];
        }
        let mut out = Vec::new();
        self.run_each(&compound.ops, &mut out);
        match compound.ops.first() {
            Some(first) if self.refused => vec![OpResult::err(first.number(), NFS4ERR_DELAY)],
            _ => out,
        }
    }

    /// Run `ops` until one fails, and see whether the results may be sent.
    /// If the store does not answer or the volume may have a new owner, there
    /// are three ways:
    ///
    /// - Nothing was changed: `refused` is set. The client gets
    ///   NFS4ERR_DELAY for the first operation, not for the one that failed.
    ///   Then no sequence number counts.
    /// - Something was changed: the rest waits for the store.
    /// - The change may be lost: `close` is set.
    ///
    /// Operations that only read go on while an earlier one waits for its
    /// commit. One that changes something does not begin before that, so that
    /// it does not run if the earlier one fails. Changes of names and
    /// attributes that follow each other in one volume wait together: if their
    /// commit fails, the results end with the first of them.
    pub(super) fn run_each(&mut self, ops: &[Op], out: &mut Vec<OpResult>) {
        self.changed = false;
        self.settled = false;
        self.ask_owner = false;
        self.pending = None;
        let state = Arc::clone(&self.shared.state);
        // What succeeded: a change, and what depends on the opens or locks.
        let (mut done, mut locks) = (false, false);
        for op in ops {
            let reads = only_reads(op);
            let joins = self.joins(op);
            if let Some(t) = self.pending.as_ref().filter(|_| !reads && !joins) {
                let (opnum, at, only, start) = (t.opnum, t.at, t.only, t.start);
                self.kept_out = false;
                let synced = self.settle();
                let metrics = &self.shared.metrics;
                metrics.record(opnum, start.elapsed(), synced.is_err());
                if let Err(status) = synced {
                    if only && self.kept_out {
                        self.refused = true;
                        return;
                    }
                    out.truncate(at);
                    out.push(OpResult::err(opnum, status));
                    done = !only;
                    break;
                }
            }
            let begun = self.begin_step(&state, op);
            if matches!(begun, Begun::Busy) {
                // The same request on another connection, or one that overtook
                // the one before it.
                if !self.changed {
                    self.refused = true;
                    return;
                }
                self.close = true;
                break;
            }
            self.keep_client(&state, op);
            // The changes before this one that it joins. Until the two are put
            // together, exactly one of `before` and `pending` has each.
            let before = self.pending.take_if(|_| joins);
            let start = Instant::now();
            self.kept_out = false;
            let res = if self.changed || !reads {
                if !reads {
                    self.settled = false;
                }
                patiently(|| self.exec_step(op, begun))
            } else {
                self.exec_step(op, begun)
            };
            let failed = res.status != NFS4_OK;
            match &mut self.pending {
                // This operation ends with its ticket.
                Some(t) if !reads && before.is_none() => {
                    (t.opnum, t.at, t.start) = (res.opnum, out.len(), start);
                }
                _ => {
                    let metrics = &self.shared.metrics;
                    metrics.record(res.opnum, start.elapsed(), failed);
                }
            }
            if let Some(mut before) = before {
                match self.pending.take() {
                    Some(t) if Arc::ptr_eq(&t.coord, &before.coord) => before.join(t),
                    // The filesystem was replaced, so that no ticket stands
                    // for both. No reply: the client asks again.
                    Some(_) => self.close = true,
                    // It failed, or has nothing to wait for. What came before
                    // it still waits.
                    None => {}
                }
                self.pending = Some(before);
            }
            if !self.changed && res.status == NFS4ERR_DELAY && (reads || self.kept_out) {
                self.refused = true;
                return;
            }
            self.changed |= !reads;
            out.push(res);
            if failed {
                break;
            }
            done |= !reads;
            locks |= uses_locks(op);
        }
        self.check_owner(done, locks, out);
    }

    /// Keeps the client that `op` names until the reply may be sent (RFC 7530
    /// §9.5), whether `op` succeeds or not.
    fn keep_client(&mut self, state: &StateManager, op: &Op) {
        let used = match op {
            Op::Read { stateid, .. }
            | Op::Write { stateid, .. }
            | Op::SetAttr { stateid, .. }
            | Op::Close { stateid, .. }
            | Op::OpenDowngrade { stateid, .. }
            | Op::LockU { stateid, .. }
            | Op::Lock {
                new_lock_owner: true,
                open_stateid: stateid,
                ..
            }
            | Op::Lock {
                lock_stateid: stateid,
                ..
            } => state.use_state(stateid),
            Op::Open { clientid, .. }
            | Op::LockT { clientid, .. }
            | Op::ReleaseLockOwner { clientid, .. } => state.use_client(*clientid),
            _ => None,
        };
        if let Some(used) = used {
            self.client = Some(used.client);
            self.in_use.push(used);
        }
    }

    /// The sequence step of `op`, if it has one: decided here, before anything
    /// else of the operation, and in `state::steps` only. In NFSv4.1 the slots
    /// of the session do this, and the numbers mean nothing.
    fn begin_step<'a>(&self, state: &'a StateManager, op: &Op) -> Begun<'a> {
        if self.session41.is_some() {
            return Begun::Unknown;
        }
        let (who, seqid, asked) = match op {
            Op::Open {
                seqid,
                clientid,
                owner,
                ..
            } => {
                let who = StepOwner::Name {
                    client: *clientid,
                    owner,
                };
                (who, seqid, Asked::Open(self.request_id(op)))
            }
            Op::Close { seqid, stateid } => {
                (StepOwner::Of(stateid), seqid, Asked::Close(stateid.other))
            }
            Op::OpenDowngrade {
                stateid,
                seqid,
                share_access,
                share_deny,
            } => {
                let asked = Asked::Downgrade(stateid.other, *share_access, *share_deny);
                (StepOwner::Of(stateid), seqid, asked)
            }
            Op::Lock {
                new_lock_owner: true,
                open_seqid,
                open_stateid,
                ..
            } => {
                let asked = Asked::Lock(self.request_id(op));
                (StepOwner::Of(open_stateid), open_seqid, asked)
            }
            Op::Lock {
                new_lock_owner: false,
                lock_seqid: seqid,
                lock_stateid: stateid,
                ..
            }
            | Op::LockU { seqid, stateid, .. } => {
                let asked = Asked::Lock(self.request_id(op));
                (StepOwner::OfLock(stateid), seqid, asked)
            }
            _ => return Begun::Unknown,
        };
        state.begin_step(who, *seqid, asked)
    }

    /// Of an OPEN, LOCK or LOCKU, see [`request_id`]: who asks for it, with which
    /// filehandle, and the arguments.
    fn request_id(&self, op: &Op) -> u64 {
        let mut w = Writer::new();
        w.u32(self.cred.uid);
        if let (Some(fh), Some(slot)) = (self.cfh, &self.slot) {
            let (kind, ino) = match fh {
                Fh::Live(ino) => (0, ino),
                Fh::SnapshotsDir => (1, 0),
                Fh::Snapshot { snap_id, ino } => (1 + snap_id as u64, ino),
            };
            w.opaque_fixed(&slot.uuid());
            w.u64(kind);
            w.u64(ino);
        }
        match op {
            Op::Open {
                seqid: _,
                share_access,
                share_deny,
                clientid,
                owner,
                opentype,
                createmode,
                createattrs,
                createverf,
                claim_type,
                filename,
            } => {
                let words = [share_access, share_deny, opentype, createmode, claim_type];
                words.iter().for_each(|v| w.u32(**v));
                w.u64(*clientid);
                w.opaque(owner);
                w.opaque_fixed(createverf);
                w.opaque(filename);
                for (attr, value) in createattrs {
                    w.u32(*attr);
                    w.opaque(value);
                }
            }
            Op::Lock {
                locktype,
                reclaim,
                offset,
                length,
                new_lock_owner,
                open_seqid: _,
                open_stateid,
                lock_seqid,
                lock_stateid,
                lock_owner,
            } => {
                w.u32(*locktype);
                w.bool(*reclaim);
                w.u64(*offset);
                w.u64(*length);
                w.bool(*new_lock_owner);
                open_stateid.encode(&mut w);
                w.u32(*lock_seqid);
                w.u64(lock_owner.0);
                w.opaque(&lock_owner.1);
                if !new_lock_owner {
                    lock_stateid.encode(&mut w);
                }
            }
            Op::LockU {
                locktype,
                seqid: _,
                stateid,
                offset,
                length,
            } => {
                // No type that a LOCK could have.
                w.u32(u32::MAX);
                w.u32(*locktype);
                stateid.encode(&mut w);
                w.u64(*offset);
                w.u64(*length);
            }
            _ => debug_assert!(false, "no step with a request ID"),
        }
        request_id(&w.into_bytes())
    }

    /// Does `op` go on without waiting for the changes before it, so that they
    /// share a commit?
    fn joins(&self, op: &Op) -> bool {
        let here = |t: &Ticket| self.slot.as_ref().is_some_and(|s| Arc::ptr_eq(s, &t.slot));
        changes_names(op) && self.pending.as_ref().is_some_and(|t| t.names && here(t))
    }

    /// The gate was open when the compound began. It may have closed since,
    /// for example while a read hung, and another node may have changed the
    /// volume. Decide as [`Self::run_each`] says. `done`: a change succeeded;
    /// `locks`: see [`uses_locks`].
    fn check_owner(&mut self, done: bool, locks: bool, out: &mut Vec<OpResult>) {
        let ticket = self.pending.take();
        if self.close || (ticket.is_none() && self.settled && !self.ask_owner && !locks) {
            return;
        }
        let used = std::mem::take(&mut self.used);
        if !done {
            // An error may come from an old state too.
            self.refused = used.iter().any(|slot| !slot.serving());
            return;
        }
        let mut what = Unsettled::new(ticket, used, locks, std::mem::take(&mut self.in_use));
        let mut verdict = what.verdict(false);
        if matches!(verdict, Verdict::Wait | Verdict::WaitForOwner) {
            if self.may_go_on() {
                self.unsettled = Some(what);
                return;
            }
            self.shared.metrics.waited_inline();
            verdict = what.wait(self.shared.state.health(), || self.nobody_waits());
        }
        what.record(&self.shared.metrics, verdict);
        match verdict {
            Verdict::Send(None) => {}
            Verdict::Send(Some(status)) => what.cut(status, out),
            Verdict::Delay => self.refused = true,
            _ => self.close = true,
        }
    }

    /// The error for a compound that must not begin now. NFS4ERR_DELAY, and
    /// `refused` is set, or an error that counts like one of its operations.
    /// The gate first: the others may wait for the lock of the filesystem.
    fn keep_out(&mut self, compound: &Compound) -> Option<OpResult> {
        self.gate(compound)
            .or_else(|| self.hold_back(compound))
            .or_else(|| self.throttle_compound(compound))
    }

    /// DELAY while the volume's ownership is unconfirmed: nothing may be
    /// answered from state that another owner may have replaced. RENEW too:
    /// a new owner does not know the client. The lease does not end meanwhile
    /// (`StoreHealth`). In a cluster `ns_exec` asks this per operation,
    /// because the namespace root needs no volume.
    fn gate(&mut self, compound: &Compound) -> Option<OpResult> {
        let first = compound.ops.first()?.number();
        if self.shared.cluster.is_some() {
            return None;
        }
        let slot = self.shared.single().filter(|s| !s.serving())?;
        self.shared.state.keep_out(&slot.uuid());
        self.refused = true;
        Some(OpResult::err(first, NFS4ERR_DELAY))
    }

    /// Limits per client address, charged once per COMPOUND before any op
    /// runs. When throttled, the reply is NFS4ERR_DELAY on the first op, so
    /// nothing in the compound has taken effect and the client's retry is
    /// safe (RFC 7530 §15.1.1.3). Refusing a later op would not be: the
    /// client would repeat a REMOVE or an OPEN that already ran.
    /// RENEW alone always passes: a client that sends too much must still be
    /// able to keep its lease.
    fn throttle_compound(&mut self, compound: &Compound) -> Option<OpResult> {
        let first = compound.ops.first()?.number();
        if compound.ops.iter().all(|op| matches!(op, Op::Renew { .. })) {
            return None;
        }
        let written = |op: &Op| match op {
            Op::Write { data, .. } => data.len() as u64,
            _ => 0,
        };
        let bytes = compound.ops.iter().map(written).sum();
        if self.shared.throttle.admit(self.client_ip, bytes).is_ok() {
            return None;
        }
        self.refused = true;
        Some(OpResult::err(first, NFS4ERR_DELAY))
    }

    /// Execute a compound whose first op is SEQUENCE, with replay protection.
    fn run_sessioned(
        &mut self,
        compound: &Compound,
        sessionid: [u8; 16],
        sequenceid: u32,
        slotid: u32,
        cachethis: bool,
    ) -> Vec<OpResult> {
        // Validate session and slot, check sequence.
        let replay: Option<Vec<OpResult>> = {
            let mut table = lock_recover(&self.shared.sessions);
            let sess = match table.get_session_mut(&sessionid) {
                Some(s) => s,
                None => return vec![OpResult::err(OP_SEQUENCE, NFS4ERR_BADSESSION)],
            };
            if slotid > sess.highest_slot {
                return vec![OpResult::err(OP_SEQUENCE, NFS4ERR_BADSLOT)];
            }
            let slot = &mut sess.slots[slotid as usize];
            if sequenceid == slot.sequence {
                // Replay: return the cached reply.
                match &slot.cached {
                    Some((cred, c)) if *cred == self.cred => Some(c.clone()),
                    // The reply may hold what this caller may not see.
                    Some(_) => {
                        return vec![OpResult::err(OP_SEQUENCE, NFS4ERR_SEQ_FALSE_RETRY)];
                    }
                    None => {
                        // Not cached (cachethis was false): the client must
                        // retry as a new request; signal misordered.
                        return vec![OpResult::err(OP_SEQUENCE, NFS4ERR_SEQ_MISORDERED)];
                    }
                }
            } else if sequenceid != slot.sequence.wrapping_add(1) {
                return vec![OpResult::err(OP_SEQUENCE, NFS4ERR_SEQ_MISORDERED)];
            } else {
                None
            }
        };
        if let Some(cached) = replay {
            return cached;
        }
        // Throttle only new requests (a replay is served from the cache).
        // DELAY on SEQUENCE leaves the slot unused, so the retry is a new
        // request with the same sequenceid.
        let kept_out = self.keep_out(compound);
        if let Some(r) = kept_out.as_ref().filter(|_| self.refused) {
            return vec![r.clone()];
        }

        // New request: SEQUENCE result first, then the rest of the compound.
        let seq_res = {
            let table = lock_recover(&self.shared.sessions);
            let sess = table.get_session(&sessionid).unwrap();
            let mut w = Writer::new();
            w.opaque_fixed(&sessionid);
            w.u32(sequenceid);
            w.u32(slotid);
            w.u32(sess.highest_slot);
            w.u32(sess.highest_slot); // target_highest_slotid
            w.u32(0); // status_flags
            OpResult::ok(OP_SEQUENCE, w.into_bytes())
        };
        // The rest of the compound runs under this v4.1 session.
        self.session41 = Some(sessionid);
        let mut out = vec![seq_res];
        match kept_out {
            Some(failed) => out.push(failed),
            None => self.run_each(&compound.ops[1..], &mut out),
        }
        self.session41 = None;
        if self.refused {
            return vec![OpResult::err(OP_SEQUENCE, NFS4ERR_DELAY)];
        }
        if self.close {
            return out; // not sent: the slot stays unused
        }

        // Advance the slot and cache the reply.
        {
            let mut table = lock_recover(&self.shared.sessions);
            if let Some(sess) = table.get_session_mut(&sessionid) {
                if let Some(slot) = sess.slots.get_mut(slotid as usize) {
                    slot.sequence = sequenceid;
                    slot.cached = cachethis.then(|| (self.cred.clone(), out.clone()));
                }
            }
        }
        out
    }

    /// Runs an operation without its sequence step.
    #[cfg(test)]
    pub(super) fn exec(&mut self, op: &Op) -> OpResult {
        self.exec_step(op, Begun::Unknown)
    }

    /// Runs an operation. Its step, if it has one, fails unless the operation
    /// says that it succeeded, whoever refuses it on the way.
    fn exec_step(&mut self, op: &Op, begun: Begun<'_>) -> OpResult {
        if matches!(begun, Begun::Refused) {
            return OpResult::err(op.number(), NFS4ERR_BAD_SEQID);
        }
        if let Some(cl) = self.shared.cluster.clone() {
            if let Some(r) = self.ns_exec(&cl, op) {
                return r;
            }
        }
        match op {
            Op::PutFh(fh) => match self.check_fh(fh) {
                Ok((slot, fh)) => {
                    self.set_fh(slot, fh);
                    OpResult::ok(OP_PUTFH, Vec::new())
                }
                Err(st) => OpResult::err(OP_PUTFH, st),
            },
            Op::PutRootFh => {
                let Some(slot) = self.shared.single() else {
                    return OpResult::err(OP_PUTROOTFH, NFS4ERR_DELAY);
                };
                self.set_fh(slot, Fh::Live(ROOT_INO));
                OpResult::ok(OP_PUTROOTFH, Vec::new())
            }
            Op::GetFh => match self.cfh {
                Some(Fh::Live(ino)) => {
                    let mut w = Writer::new();
                    let gen = match self.look(|fs| fs.getattr(ino).map_err(fs_to_nfs)) {
                        Ok(a) => a.gen as u32,
                        // 0 would be a handle that is never checked.
                        Err(st) => return OpResult::err(OP_GETFH, st),
                    };
                    FileHandle {
                        fs_uuid: self.slot().uuid(),
                        inode: ino,
                        gen,
                    }
                    .encode(&mut w);
                    OpResult::ok(OP_GETFH, w.into_bytes())
                }
                Some(Fh::SnapshotsDir) => {
                    let mut w = Writer::new();
                    SnapFileHandle {
                        fs_uuid: self.slot().uuid(),
                        snap_id: 0,
                        inode: 0,
                    }
                    .encode(&mut w);
                    OpResult::ok(OP_GETFH, w.into_bytes())
                }
                Some(Fh::Snapshot { snap_id, ino }) => {
                    let mut w = Writer::new();
                    SnapFileHandle {
                        fs_uuid: self.slot().uuid(),
                        snap_id,
                        inode: ino,
                    }
                    .encode(&mut w);
                    OpResult::ok(OP_GETFH, w.into_bytes())
                }
                None => OpResult::err(OP_GETFH, NFS4ERR_NOFILEHANDLE),
            },
            Op::Lookup(name) => self.op_lookup(name, OP_LOOKUP),
            Op::LookupP => self.op_lookupp(),
            Op::GetAttr(mask) => self.op_getattr(mask),
            Op::ReadDir {
                cookie,
                dircount,
                maxcount,
                mask,
                ..
            } => self.op_readdir(*cookie, *dircount, *maxcount, mask),
            Op::Read { offset, count, .. } => self.op_read(*offset, *count),
            Op::ReadLink => self.op_readlink(),
            Op::Access { access } => self.op_access(*access),
            Op::Open {
                seqid: _,
                clientid,
                owner,
                share_access,
                share_deny,
                opentype,
                createmode,
                createattrs,
                createverf,
                claim_type,
                filename,
            } => {
                // As knfsd, count denying others to read as writing.
                let writes = *opentype == OPEN4_CREATE
                    || share_access & OPEN4_SHARE_ACCESS_WRITE != 0
                    || share_deny & OPEN4_SHARE_DENY_READ != 0;
                if !self.writable() && writes {
                    return OpResult::err(OP_OPEN, NFS4ERR_ROFS);
                }
                self.op_open(
                    begun,
                    *clientid,
                    owner,
                    *share_access,
                    *share_deny,
                    *opentype,
                    *createmode,
                    createattrs,
                    createverf,
                    *claim_type,
                    filename,
                )
            }
            Op::Create {
                ftype,
                linkdata,
                name,
                attrs,
            } => {
                if !self.writable() {
                    return OpResult::err(OP_CREATE, NFS4ERR_ROFS);
                }
                let res = self.op_create(*ftype, linkdata, name, attrs);
                if res.status == NFS4_OK {
                    crate::log::audit(
                        "CREATE",
                        &self.client_addr,
                        self.cred.uid,
                        &String::from_utf8_lossy(name),
                    );
                }
                res
            }
            Op::Remove(name) => {
                if !self.writable() {
                    return OpResult::err(OP_REMOVE, NFS4ERR_ROFS);
                }
                let res = self.op_remove(name);
                if res.status == NFS4_OK {
                    crate::log::audit(
                        "REMOVE",
                        &self.client_addr,
                        self.cred.uid,
                        &String::from_utf8_lossy(name),
                    );
                }
                res
            }
            Op::Secinfo(name) => self.op_secinfo(name),
            Op::Illegal => OpResult::err(OP_ILLEGAL, NFS4ERR_OP_ILLEGAL),
            Op::Bad { opnum, status } => match *opnum {
                OP_SETATTR => Self::setattr_err(*status),
                n => OpResult::err(n, *status),
            },
            Op::Rename { old, new } => {
                if !self.writable() {
                    return OpResult::err(OP_RENAME, NFS4ERR_ROFS);
                }
                self.op_rename(old, new)
            }
            Op::Link(name) => {
                if !self.writable() {
                    return OpResult::err(OP_LINK, NFS4ERR_ROFS);
                }
                self.op_link(name)
            }
            Op::SaveFh => {
                self.saved_fh = self.cfh;
                self.saved_slot = self.slot.clone();
                OpResult::ok(OP_SAVEFH, Vec::new())
            }
            Op::RestoreFh => match (self.saved_slot.clone(), self.saved_fh) {
                (Some(slot), Some(fh)) => {
                    self.set_fh(slot, fh);
                    OpResult::ok(OP_RESTOREFH, Vec::new())
                }
                _ => OpResult::err(OP_RESTOREFH, NFS4ERR_RESTOREFH),
            },
            Op::SetAttr { attrs, .. } => {
                if !self.writable() {
                    return Self::setattr_err(NFS4ERR_ROFS);
                }
                self.op_setattr(attrs)
            }
            Op::Write {
                offset,
                stable,
                data,
                ..
            } => {
                if !self.writable() {
                    return OpResult::err(OP_WRITE, NFS4ERR_ROFS);
                }
                // Per-file throttling: limit bytes/sec and concurrent writers.
                let file = match self.current_live(OP_WRITE) {
                    Ok(ino) => self.key(ino),
                    Err(r) => return r,
                };
                let throttle = Arc::clone(&self.shared.throttle);
                let Ok(_writer) = throttle.admit_file(file, data.len() as u64) else {
                    return OpResult::err(OP_WRITE, NFS4ERR_DELAY);
                };
                // P9: dirty-data backpressure — if uncommitted dirty bytes
                // exceed the threshold, refuse instead of growing memory
                // without bound.
                if let Some(status) = over_limit(self.slot()) {
                    self.shared.throttle.refuse(Limit::Uncommitted);
                    return OpResult::err(OP_WRITE, status);
                }
                self.op_write(*offset, *stable, data)
            }
            Op::Commit { offset, count } => {
                if !self.writable() {
                    return OpResult::err(OP_COMMIT, NFS4ERR_ROFS);
                }
                self.op_commit(*offset, *count)
            }
            Op::SetClientId {
                verifier,
                client_name,
                ..
            } => self.op_setclientid(*verifier, client_name),
            Op::SetClientIdConfirm { clientid, verifier } => {
                self.op_setclientid_confirm(*clientid, *verifier)
            }
            Op::Close { seqid: _, stateid } => self.op_close(begun, stateid),
            Op::OpenDowngrade {
                stateid,
                seqid: _,
                share_access,
                share_deny,
            } => self.op_open_downgrade(begun, stateid, *share_access, *share_deny),
            Op::Lock {
                locktype,
                reclaim,
                offset,
                length,
                new_lock_owner,
                open_seqid: _,
                open_stateid,
                lock_seqid,
                lock_stateid,
                lock_owner,
            } => self.op_lock(
                begun,
                *locktype,
                *reclaim,
                *offset,
                *length,
                *new_lock_owner,
                open_stateid,
                *lock_seqid,
                lock_stateid,
                lock_owner,
            ),
            Op::LockU {
                locktype: _,
                seqid: _,
                stateid,
                offset,
                length,
            } => self.op_locku(begun, stateid, *offset, *length),
            Op::LockT {
                locktype,
                offset,
                length,
                clientid,
                owner,
            } => self.op_lockt(*locktype, *offset, *length, *clientid, owner),
            Op::ReleaseLockOwner { clientid, owner } => self.op_release_lockowner(*clientid, owner),
            Op::Renew { clientid } => self.op_renew(*clientid),
            Op::ExchangeId {
                verifier,
                owner,
                flags,
            } => self.op_exchange_id(*verifier, owner, *flags),
            Op::CreateSession {
                clientid,
                sequence,
                max_slots,
            } => self.op_create_session(*clientid, *sequence, *max_slots),
            Op::DestroySession { sessionid } => self.op_destroy_session(*sessionid),
            Op::Sequence { .. } => {
                // SEQUENCE is handled in run(); reaching exec means it was
                // not the first op, which is a protocol violation.
                OpResult::err(OP_SEQUENCE, NFS4ERR_BADSESSION)
            }
            Op::DestroyClientid { clientid } => self.op_destroy_clientid(*clientid),
            Op::LayoutGet {
                offset,
                length,
                minlength,
            } => self.op_layoutget(*offset, *length, *minlength),
            Op::LayoutCommit {
                offset,
                length,
                blocks,
                new_size,
            } => self.op_layoutcommit(*offset, *length, blocks, *new_size),
            Op::LayoutReturn { offset, length } => self.op_layoutreturn(*offset, *length),
        }
    }

    fn op_exchange_id(&mut self, verifier: [u8; 8], owner: &[u8], _flags: u32) -> OpResult {
        let (clientid, seq) = self
            .shared
            .sessions
            .lock()
            .unwrap()
            .exchange_id(verifier, owner.to_vec());
        let mut w = Writer::new();
        w.u64(clientid);
        w.u32(seq); // sequenceid for CREATE_SESSION
        w.u32(0); // flags
                  // server_owner: verifier + owner
                  // server verifier (zero)
        w.opaque_fixed(&[0u8; 8]);
        // Both are fixed: a client that sees another owner or scope after
        // a restart takes this for another server and gives up its state
        // instead of reclaiming it (RFC 8881 §2.10.4).
        w.string(b"churnfs");
        // server_scope
        w.string(b"churnfs");
        OpResult::ok(OP_EXCHANGE_ID, w.into_bytes())
    }

    fn op_create_session(&mut self, clientid: u64, sequence: u32, max_slots: u32) -> OpResult {
        let sid = match self
            .shared
            .sessions
            .lock()
            .unwrap()
            .create_session(clientid, sequence, max_slots)
        {
            Some(id) => id,
            None => return OpResult::err(OP_CREATE_SESSION, NFS4ERR_STALE_CLIENTID),
        };
        let mut w = Writer::new();
        w.opaque_fixed(&sid);
        w.u32(sequence);
        w.u32(0); // flags
                  // fore_chan_attrs (simplified)
        w.u32(0); // headerpadsize
        w.u32(1024 * 1024); // maxreq_sz
        w.u32(1024 * 1024); // maxresp_sz
        w.u32(64 * 1024); // maxresp_cached
        w.u32(16); // maxops
        w.u32(max_slots); // maxreqs
        OpResult::ok(OP_CREATE_SESSION, w.into_bytes())
    }

    fn op_destroy_session(&mut self, sessionid: [u8; 16]) -> OpResult {
        let ok = self
            .shared
            .sessions
            .lock()
            .unwrap()
            .destroy_session(&sessionid);
        if ok {
            OpResult::ok(OP_DESTROY_SESSION, Vec::new())
        } else {
            OpResult::err(OP_DESTROY_SESSION, NFS4ERR_BADSESSION)
        }
    }

    fn op_destroy_clientid(&mut self, clientid: u64) -> OpResult {
        let ok = self
            .shared
            .sessions
            .lock()
            .unwrap()
            .destroy_client(clientid);
        if ok {
            OpResult::ok(OP_DESTROY_CLIENTID, Vec::new())
        } else {
            OpResult::err(OP_DESTROY_CLIENTID, NFS4ERR_STALE_CLIENTID)
        }
    }

    fn op_setclientid(&mut self, verifier: [u8; 8], name: &[u8]) -> OpResult {
        let state = &self.shared.state;
        let mut w = Writer::new();
        let status = match state.setclientid(verifier, name.to_vec(), self.cred.uid) {
            Ok((clientid, confirm)) => {
                w.u64(clientid);
                w.opaque_fixed(&confirm);
                NFS4_OK
            }
            Err(status) => {
                if status == NFS4ERR_CLID_INUSE {
                    // The address of the other client, which is not kept.
                    w.string(b"tcp");
                    w.string(b"0.0.0.0.0.0");
                }
                status
            }
        };
        OpResult {
            opnum: OP_SETCLIENTID,
            status,
            body: w.into_bytes(),
        }
    }

    fn op_setclientid_confirm(&mut self, clientid: u64, verifier: [u8; 8]) -> OpResult {
        let state = &self.shared.state;
        match state.confirm(clientid, verifier, self.cred.uid) {
            Ok(()) => {
                self.client = Some(clientid);
                OpResult::ok(OP_SETCLIENTID_CONFIRM, Vec::new())
            }
            Err(status) => OpResult::err(OP_SETCLIENTID_CONFIRM, status),
        }
    }

    fn op_renew(&mut self, clientid: u64) -> OpResult {
        match self.shared.state.renew(clientid) {
            Ok(()) => {
                self.client = Some(clientid);
                OpResult::ok(OP_RENEW, Vec::new())
            }
            // Linux takes an error here for the end of the move, and every
            // later MOVED of this mount for an I/O error.
            Err(_) if self.located => {
                if let Some(cl) = &self.shared.cluster {
                    cl.has_asked(clientid);
                }
                OpResult::ok(OP_RENEW, Vec::new())
            }
            Err(NFS4ERR_STALE_CLIENTID) if self.sends_away(clientid) => {
                OpResult::err(OP_RENEW, NFS4ERR_LEASE_MOVED)
            }
            Err(status) => OpResult::err(OP_RENEW, status),
        }
    }

    /// Is this the RENEW by which a client keeps its lease, and is it better
    /// told to look for its volumes than to register here? Not if it may have
    /// something to reclaim here. That is only in a volume which this node had
    /// before, for as long as its grace period lasts.
    fn sends_away(&self, clientid: u64) -> bool {
        let cluster = self.shared.cluster.as_ref().filter(|_| self.alone);
        cluster.is_some_and(|cl| !self.shared.state.any_own_grace() && cl.sends_away(clientid))
    }
}
