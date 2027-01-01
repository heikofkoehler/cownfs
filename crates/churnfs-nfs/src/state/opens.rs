//! Opens and their share modes.

use super::*;

#[derive(Debug, Clone)]
pub struct OpenRecord {
    pub clientid: u64,
    pub owner: Vec<u8>,
    pub file: FileKey,
    pub stateid: StateId,
    pub share_access: u32,
    pub share_deny: u32,
    /// Last seqid used (for CLOSE replay).
    pub seqid: u32,
}

impl StateManager {
    /// Whether an OPEN of this client can succeed now: the client is known
    /// and, for all but a reclaim, the grace period is over. The server asks
    /// before it creates or truncates a file for an OPEN.
    pub fn check_open(&self, clientid: u64, reclaim: bool) -> Result<(), NfsError> {
        self.check_client(clientid)?;
        match (reclaim, self.in_grace()) {
            (true, false) => Err(NfsError::Status(NFS4ERR_NO_GRACE)),
            (false, true) => Err(NfsError::Status(NFS4ERR_GRACE)),
            _ => Ok(()),
        }
    }

    /// Would an OPEN of `file` conflict with the share modes of other
    /// clients? For an OPEN that changes the file before [`Self::open`]
    /// decides. Takes no lock but those of this type, so the caller may hold
    /// the one of the filesystem.
    pub fn check_share(
        &self,
        clientid: u64,
        file: FileKey,
        share_access: u32,
        share_deny: u32,
    ) -> Result<(), NfsError> {
        let _conflict = self.conflict.lock().unwrap();
        self.no_share_conflict(clientid, file, share_access, share_deny)
    }

    /// Compares share modes with the existing opens of the same file,
    /// except those of the same client. Called with the conflict lock held.
    pub(super) fn no_share_conflict(
        &self,
        clientid: u64,
        file: FileKey,
        share_access: u32,
        share_deny: u32,
    ) -> Result<(), NfsError> {
        self.no_conflict(|| {
            for bucket in &self.buckets {
                let b = bucket.lock().unwrap();
                for o in b.opens.values() {
                    if o.file != file || o.clientid == clientid {
                        continue;
                    }
                    // If existing denies what we want, or we deny what existing has.
                    let deny_conflict = (o.share_deny & share_access) != 0;
                    let access_conflict = (share_deny & o.share_access) != 0;
                    if deny_conflict || access_conflict {
                        return Some((o.clientid, NfsError::Status(NFS4ERR_DENIED)));
                    }
                }
            }
            None
        })
    }

    /// OPEN: create open state. Checks share reservations.
    /// Returns the OpenRecord or an NFS error.
    ///
    /// `reclaim` = CLAIM_PREVIOUS (RFC 7530 §8.4): the client re-establishes
    /// state it held before a server restart. Reclaim is only valid during
    /// the grace period and is granted without share-conflict checks (the
    /// server lost all pre-restart state, so there is nothing to check
    /// against). Non-reclaim opens during grace fail with NFS4ERR_GRACE.
    ///
    /// The share-conflict check scans all buckets under the conflict lock,
    /// so two racing opens observe a consistent view and conflict detection
    /// stays exact (same atomicity the old global lock provided).
    pub fn open(
        &self,
        seqid: u32,
        clientid: u64,
        owner: Vec<u8>,
        file: FileKey,
        share_access: u32,
        share_deny: u32,
        reclaim: bool,
    ) -> Result<OpenRecord, NfsError> {
        self.check_open(clientid, reclaim)?;
        let rec = if reclaim {
            self.insert_open(seqid, clientid, owner, file, share_access, share_deny)
        } else {
            // Serialize conflict-check+insert vs other open()/lock() calls.
            // Lock ordering: conflict -> bucket.
            let _conflict = self.conflict.lock().unwrap();
            self.no_share_conflict(clientid, file, share_access, share_deny)?;
            let mut b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
            self.insert_open_in(
                &mut b,
                seqid,
                clientid,
                owner,
                file,
                share_access,
                share_deny,
            )
        }?;
        self.log_append(StateLogRecord::Open {
            clientid: rec.clientid,
            owner: rec.owner.clone(),
            file: rec.file,
            share_access: rec.share_access,
            share_deny: rec.share_deny,
            stateid: rec.stateid.clone(),
            seqid: rec.seqid,
        });
        Ok(rec)
    }

    /// Merge-or-insert an open record into an already-locked bucket.
    /// Called with the bucket lock held (and, for non-reclaim opens, the
    /// conflict lock held).
    pub(super) fn insert_open_in(
        &self,
        b: &mut Bucket,
        seqid: u32,
        clientid: u64,
        owner: Vec<u8>,
        file: FileKey,
        share_access: u32,
        share_deny: u32,
    ) -> Result<OpenRecord, NfsError> {
        Self::still_known(b, clientid)?;
        let key = (clientid, owner.clone());
        // If the same open_owner reopens the same file, merge share modes
        // (upgrade) instead of creating a duplicate. Accept any seqid for
        // the upgrade to be lenient with client seqid tracking.
        if let Some(existing) = b.opens.get_mut(&key) {
            if existing.file == file {
                existing.share_access |= share_access;
                existing.share_deny |= share_deny;
                existing.seqid = seqid;
                existing.stateid.seqid += 1;
                let rec = existing.clone();
                self.renew_lease_in(b, clientid);
                return Ok(rec);
            }
        }
        let stateid = self.new_stateid();
        let rec = OpenRecord {
            clientid,
            owner,
            file,
            stateid,
            share_access,
            share_deny,
            seqid,
        };
        b.opens.insert(key, rec.clone());
        self.renew_lease_in(b, clientid);
        Ok(rec)
    }

    /// Insert an open record for the reclaim path (no conflict checks; the
    /// caller holds no locks).
    pub(super) fn insert_open(
        &self,
        seqid: u32,
        clientid: u64,
        owner: Vec<u8>,
        file: FileKey,
        share_access: u32,
        share_deny: u32,
    ) -> Result<OpenRecord, NfsError> {
        let mut b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
        self.insert_open_in(
            &mut b,
            seqid,
            clientid,
            owner,
            file,
            share_access,
            share_deny,
        )
    }

    /// Scan all buckets for the open with this exact stateid.
    /// Returns (bucket_idx, key). The stateid doesn't encode the clientid,
    /// so this is a full scan (as before); callers re-validate under the
    /// bucket lock.
    pub(super) fn find_open_key(&self, stateid: &StateId) -> Option<(usize, (u64, Vec<u8>))> {
        for (idx, bucket) in self.buckets.iter().enumerate() {
            let b = bucket.lock().unwrap();
            if let Some((k, _)) = b.opens.iter().find(|(_, o)| &o.stateid == stateid) {
                return Some((idx, k.clone()));
            }
        }
        None
    }

    /// CLOSE: release open state. Validates seqid for replay.
    pub fn close(&self, stateid: &StateId, seqid: u32) -> Result<(), NfsError> {
        // Find the open by stateid.
        let found = self.find_open_key(stateid);
        match found {
            Some((idx, k)) => {
                let removed = {
                    let mut b = self.buckets[idx].lock().unwrap();
                    // Re-validate under the bucket lock: may have been closed
                    // concurrently between the scan and now.
                    let o = match b.opens.get(&k) {
                        Some(o) if &o.stateid == stateid => o,
                        _ => return Err(NfsError::Status(NFS4ERR_EXPIRED)),
                    };
                    if seqid != o.seqid + 1 {
                        // Replay or bad seqid.
                        if seqid == o.seqid {
                            return Ok(()); // Replay: already closed, return success.
                        }
                        return Err(NfsError::Status(NFS4ERR_BAD_SEQID));
                    }
                    let clientid = o.clientid;
                    b.opens.remove(&k);
                    // Also remove locks held by this open's owner? No, locks are
                    // separate. But if no opens remain for the file, keep locks
                    // (they're independent in NFSv4).
                    self.renew_lease_in(&mut b, clientid);
                    true
                };
                if removed {
                    self.log_append(StateLogRecord::Close {
                        stateid: stateid.clone(),
                    });
                }
                Ok(())
            }
            None => Err(NfsError::Status(self.missing_state(stateid))),
        }
    }

    /// Take back an open that no client was told of: its OPEN ended with an
    /// error. Returns false, changing nothing, if it has changed since, for
    /// example because its owner opened the file again.
    pub fn forget_open(&self, stateid: &StateId) -> bool {
        let Some((idx, k)) = self.find_open_key(stateid) else {
            return false;
        };
        {
            let mut b = self.buckets[idx].lock().unwrap();
            if b.opens.get(&k).is_none_or(|o| &o.stateid != stateid) {
                return false;
            }
            b.opens.remove(&k);
        }
        self.log_append(StateLogRecord::Close {
            stateid: stateid.clone(),
        });
        true
    }

    /// Find an open by stateid. Returns an owned record: with per-bucket
    /// locks there is no single guard that can back a reference.
    pub fn find_open(&self, stateid: &StateId) -> Option<OpenRecord> {
        for bucket in &self.buckets {
            let b = bucket.lock().unwrap();
            if let Some(o) = b.opens.values().find(|o| &o.stateid == stateid) {
                return Some(o.clone());
            }
        }
        None
    }

    /// OPEN_DOWNGRADE: reduce share_access/share_deny. Validates seqid.
    pub fn open_downgrade(
        &self,
        stateid: &StateId,
        seqid: u32,
        share_access: u32,
        share_deny: u32,
    ) -> Result<StateId, NfsError> {
        let found = self.find_open_key(stateid);
        match found {
            Some((idx, k)) => {
                let (sid, downgraded) = {
                    let mut b = self.buckets[idx].lock().unwrap();
                    let o = match b.opens.get_mut(&k) {
                        Some(o) if &o.stateid == stateid => o,
                        _ => return Err(NfsError::Status(NFS4ERR_EXPIRED)),
                    };
                    if seqid != o.seqid + 1 {
                        if seqid == o.seqid {
                            return Ok(o.stateid.clone()); // Replay.
                        }
                        return Err(NfsError::Status(NFS4ERR_BAD_SEQID));
                    }
                    // Downgrade must be a subset of current modes.
                    if (share_access & !o.share_access) != 0 || (share_deny & !o.share_deny) != 0 {
                        return Err(NfsError::Status(NFS4ERR_INVAL));
                    }
                    o.share_access = share_access;
                    o.share_deny = share_deny;
                    o.seqid = seqid;
                    // Bump stateid seqid.
                    o.stateid.seqid += 1;
                    let sid = o.stateid.clone();
                    let clientid = o.clientid;
                    self.renew_lease_in(&mut b, clientid);
                    (sid, true)
                };
                if downgraded {
                    self.log_append(StateLogRecord::OpenDowngrade {
                        stateid: stateid.clone(),
                        share_access,
                        share_deny,
                        seqid,
                    });
                }
                Ok(sid)
            }
            None => Err(NfsError::Status(self.missing_state(stateid))),
        }
    }
}
