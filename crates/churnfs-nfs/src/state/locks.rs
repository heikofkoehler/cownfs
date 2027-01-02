//! Byte-range locks: one record for each file of a lock owner, with all its
//! ranges there and one state ID.
//!
//! A lock is in `files` under its file, so that LOCK finds the others of this
//! file, and in `ids` under its state ID. Which locks a client has is with the
//! client ([`Held`]). Nothing is kept for a volume, a file or an owner without
//! a lock.

use super::clients::Held;
use super::steps::{ahead, Last};
use super::table::{next_seqid, of_file, of_volume, ByFile, ById, Key, Other};
use super::*;
use std::collections::btree_map::{BTreeMap, Entry};

/// Bytes that an owner has locked. The last one is u64::MAX for a lock to the
/// end of the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Range {
    first: u64,
    last: u64,
    write: bool,
}

impl Range {
    /// None: no bytes. Length u64::MAX means to the end of the file.
    fn new(offset: u64, length: u64, write: bool) -> Option<Range> {
        let last = match length {
            u64::MAX => u64::MAX,
            n => offset.saturating_add(n.checked_sub(1)?),
        };
        Some(Range {
            first: offset,
            last,
            write,
        })
    }

    fn length(&self) -> u64 {
        match self.last {
            u64::MAX => u64::MAX,
            last => last - self.first + 1,
        }
    }

    fn locktype(&self) -> u32 {
        match self.write {
            true => WRITE_LT,
            false => READ_LT,
        }
    }
}

/// The ranges of one owner in one file: in order and apart. Two that touch
/// have different types.
#[derive(Debug, Default, PartialEq, Eq)]
struct Ranges(Vec<Range>);

impl Ranges {
    /// The index of the first range that ends at this byte or behind it.
    fn at(&self, byte: u64) -> usize {
        self.0.partition_point(|r| r.last < byte)
    }

    fn clear(&mut self, cut: Range) {
        let from = self.at(cut.first);
        let to = self.0.partition_point(|r| r.first <= cut.last);
        if from >= to {
            return;
        }
        let (left, right) = (self.0[from], self.0[to - 1]);
        let left = (left.first < cut.first).then(|| Range {
            last: cut.first - 1,
            ..left
        });
        let right = (right.last > cut.last).then(|| Range {
            first: cut.last + 1,
            ..right
        });
        self.0.splice(from..to, left.into_iter().chain(right));
    }

    /// Locks a range with this type, whatever it had before.
    fn set(&mut self, mut new: Range) {
        self.clear(new);
        let mut from = self.at(new.first);
        let mut to = from;
        if let Some(next) = self.0.get(to) {
            if next.write == new.write && next.first == new.last + 1 {
                new.last = next.last;
                to += 1;
            }
        }
        if let Some(before) = from.checked_sub(1).map(|i| self.0[i]) {
            if before.write == new.write && before.last + 1 == new.first {
                new.first = before.first;
                from -= 1;
            }
        }
        self.0.splice(from..to, [new]);
    }

    /// The first range that another owner cannot have beside `with`.
    fn conflict(&self, with: &Range) -> Option<Range> {
        let behind = self.0[self.at(with.first)..].iter();
        let mut overlap = behind.take_while(|r| r.first <= with.last);
        overlap.find(|r| r.write || with.write).copied()
    }
}

/// What a lock owner has locked in a file.
#[derive(Debug)]
struct Lock {
    client: u64,
    owner: Arc<[u8]>,
    /// Of the state ID.
    seqid: u32,
    /// See [`LockRecord::open`].
    open: Other,
    ranges: Ranges,
}

/// One range of a lock, with what it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockRecord {
    pub clientid: u64,
    pub owner: Vec<u8>,
    pub file: FileKey,
    pub offset: u64,
    /// u64::MAX means to the end of the file.
    pub length: u64,
    pub locktype: u32,
    /// All ranges of an owner in a file have the same.
    pub stateid: StateId,
    /// Of the last step of the lock owner.
    pub seqid: u32,
    /// The state ID of the open that its last LOCK of this file named, without
    /// the number. Zeros if that is not known.
    pub open: Other,
}

pub struct LockArgs<'a> {
    pub client: u64,
    pub owner: &'a [u8],
    /// The number of this step of the lock owner. The next one counts from it.
    pub seqid: u32,
    pub file: FileKey,
    pub locktype: u32,
    pub offset: u64,
    /// u64::MAX means to the end of the file.
    pub length: u64,
    pub open: Option<&'a StateId>,
    /// The client had the lock before a restart of the server (RFC 7530 §8.4).
    /// Valid only in the grace period, and granted without a check of conflicts
    /// and of the open: the server lost what to check against.
    pub reclaim: bool,
}

type Files = BTreeMap<Key, Lock>;

/// The tables. What belongs to a client changes only while its bucket is
/// locked; `files` is then locked before `ids`, and of each at most one part.
pub(super) struct Locks {
    files: ByFile<Lock>,
    /// The client and the file.
    ids: ById<(u64, FileKey)>,
}

impl Locks {
    pub(super) fn new() -> Self {
        Locks {
            files: ByFile::new(),
            ids: ById::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn count(&self) -> (usize, usize) {
        super::table::count(&self.files, &self.ids)
    }

    fn named(&self, other: &Other) -> Option<(u64, FileKey)> {
        self.ids.part(other).get(other).copied()
    }

    /// Whether the client that holds `held` has this lock. For a while the
    /// tables also have those of a client that was removed, see
    /// [`StateManager::sweep`]. Called with its bucket locked.
    pub(super) fn is_in(&self, held: &Held, other: &Other) -> bool {
        self.named(other).is_some_and(|(_, file)| {
            let files = self.files.part(&file.volume);
            let lock = files.get(&Key::new(file, *other));
            lock.is_some_and(|lock| held.lock_id(&lock.owner, &file) == Some(*other))
        })
    }

    /// Takes a lock out of both tables. Called with the bucket of its client
    /// locked.
    pub(super) fn forget(&self, other: &Other) {
        if let Some((_, file)) = self.named(other) {
            self.files
                .part(&file.volume)
                .remove(&Key::new(file, *other));
            self.ids.part(other).remove(other);
        }
    }
}

impl StateManager {
    /// LOCK: locks a range, also one that the owner has locked already, with
    /// another type or in part. `step`: that of the open owner, if the lock
    /// owner is new.
    ///
    /// The check and the new record are made while the part of the file is
    /// locked: of two that exclude each other, one finds the other.
    pub fn lock(&self, mut step: Option<Step>, args: LockArgs) -> Result<StateId, NfsError> {
        let LockArgs { file, reclaim, .. } = args;
        let status = |status| Err(NfsError::Status(status));
        self.check_client(args.client)?;
        if step.as_ref().is_some_and(|step| step.client != args.client) {
            return status(NFS4ERR_BAD_STATEID);
        }
        self.check_grace(reclaim)?;
        let write = base_lock_type(args.locktype) == Some(WRITE_LT);
        let Some(range) = Range::new(args.offset, args.length, write) else {
            return status(NFS4ERR_INVAL);
        };
        loop {
            let mut b = self.bucket(args.client);
            let client = Self::still_known(&mut b, args.client)?;
            let held = &mut client.held;
            if step.as_ref().is_some_and(|step| !step.is_of(held)) {
                return status(NFS4ERR_EXPIRED);
            }
            let open = args.open.filter(|id| {
                let open = self.open_record_in(held, &id.other);
                open.is_some_and(|open| open.stateid == **id)
            });
            if let (Some(id), None, false) = (args.open, open, reclaim) {
                return status(self.missing_state(id));
            }
            let mut files = self.locks.files.part(&file.volume);
            let own = held.lock_id(args.owner, &file);
            let others = |(key, lock): (&Key, &Lock)| {
                let found = lock.ranges.conflict(&range);
                let found = found.filter(|_| Some(key.other) != own)?;
                let denied = LockDenied {
                    offset: found.first,
                    length: found.length(),
                    locktype: found.locktype(),
                    clientid: lock.client,
                    owner: lock.owner.to_vec(),
                };
                Some((key.other, denied))
            };
            let rival = of_file(&files, file).find_map(others);
            if let (Some((other, denied)), false) = (rival, reclaim) {
                drop((files, b));
                self.lock_gives_way(&other, denied)?;
                continue;
            }
            let stateid = match own {
                Some(other) => StateId {
                    seqid: next_seqid(files[&Key::new(file, other)].seqid),
                    other,
                },
                None => self.new_stateid(),
            };
            let record = LockRecord {
                clientid: args.client,
                owner: args.owner.to_vec(),
                file,
                offset: range.first,
                length: range.length(),
                locktype: range.locktype(),
                stateid: stateid.clone(),
                seqid: args.seqid,
                open: open.map_or([0; 12], |id| id.other),
            };
            self.put_lock(held, &mut files, &record, range);
            if let Some(step) = &mut step {
                let last = |step: &Step| Last::Lock(step.request, stateid.clone());
                self.end_step(held, step.owner, Some(step), last);
            }
            client.lease_expiry = Instant::now() + self.lease();
            let logged = self.log_append(StateLogRecord::Lock(record));
            drop((files, b));
            logged.wait();
            return Ok(stateid);
        }
    }

    /// A lock is in the way of a LOCK. Refuses with the conflict, unless the
    /// client that holds it has expired: then its state goes, and the caller
    /// looks again (RFC 7530 §9.6.3.1). Called without any lock: that of a
    /// client is never taken after that of a file.
    fn lock_gives_way(&self, other: &Other, denied: LockDenied) -> Result<(), NfsError> {
        self.reap_bucket(Self::bucket_idx(denied.clientid));
        let b = self.bucket(denied.clientid);
        let client = b.clients.get(&denied.clientid);
        if client.is_some_and(|c| self.locks.is_in(&c.held, other)) {
            return Err(NfsError::LockDenied(denied));
        }
        // Gone, but whoever removed the client is not done with its locks yet.
        self.locks.forget(other);
        Ok(())
    }

    /// Adds a range to the lock that the record names, which may be new.
    fn put_lock(&self, held: &mut Held, files: &mut Files, record: &LockRecord, range: Range) {
        let (file, other) = (record.file, record.stateid.other);
        let name = held.add_lock(&record.owner, record.seqid, file, other);
        let lock = match files.entry(Key::new(file, other)) {
            Entry::Occupied(lock) => lock.into_mut(),
            Entry::Vacant(free) => {
                let ids = &mut self.locks.ids.part(&other);
                ids.insert(other, (record.clientid, file));
                free.insert(Lock {
                    client: record.clientid,
                    owner: name,
                    seqid: 0,
                    open: record.open,
                    ranges: Ranges::default(),
                })
            }
        };
        (lock.seqid, lock.open) = (record.stateid.seqid, record.open);
        lock.ranges.set(range);
    }

    /// LOCKU: unlocks a range, of which the owner may have locked any part.
    pub fn unlock(
        &self,
        stateid: &StateId,
        seqid: u32,
        offset: u64,
        length: u64,
    ) -> Result<StateId, NfsError> {
        let unlock = |client: &mut ClientRecord, files: &mut Files, key: Key| {
            let lock = &files[&key];
            let of_last = client.held.locks[&lock.owner].seqid;
            let behind = ahead(stateid.seqid, lock.seqid);
            let mut id = StateId {
                seqid: lock.seqid,
                other: key.other,
            };
            if seqid == of_last && behind == -1 {
                return Ok((id, None)); // Replay.
            }
            let refused = match (seqid == of_last.wrapping_add(1), behind) {
                (false, _) => NFS4ERR_BAD_SEQID,
                (_, ..=-1) => NFS4ERR_OLD_STATEID,
                (_, 1..) => NFS4ERR_BAD_STATEID,
                (true, 0) => NFS4_OK,
            };
            if refused != NFS4_OK {
                return Err(NfsError::Status(refused));
            }
            id.seqid = next_seqid(id.seqid);
            let range = Range::new(offset, length, false);
            self.release(&mut client.held, files, key, range, &id, seqid);
            client.lease_expiry = Instant::now() + self.lease();
            let logged = self.log_append(StateLogRecord::Unlock {
                stateid: id.clone(),
                offset,
                length,
                seqid,
            });
            Ok((id, Some(logged)))
        };
        let done = self.with_lock(&stateid.other, unlock);
        let missing = || Err(NfsError::Status(self.missing_state(stateid)));
        let (id, logged) = done.unwrap_or_else(missing)?;
        // The first of two may not be stored yet.
        logged.unwrap_or_else(|| self.logged_so_far()).wait();
        Ok(id)
    }

    /// Takes a range out of a lock, which has this state ID then. With the last
    /// range the lock goes, and with its last lock the owner.
    fn release(
        &self,
        held: &mut Held,
        files: &mut Files,
        key: Key,
        range: Option<Range>,
        id: &StateId,
        seqid: u32,
    ) {
        let lock = files.get_mut(&key).expect("its ID names it");
        lock.seqid = id.seqid;
        if let Some(range) = range {
            lock.ranges.clear(range);
        }
        let gone = lock.ranges.0.is_empty();
        held.end_lock_step(&lock.owner, seqid, gone.then(|| key.file()));
        if gone {
            files.remove(&key);
            self.locks.ids.part(&key.other).remove(&key.other);
        }
    }

    /// Runs `f` on a lock with all that is locked to change it: its client and
    /// its file. None if there is no such lock.
    fn with_lock<R>(
        &self,
        other: &Other,
        f: impl FnOnce(&mut ClientRecord, &mut Files, Key) -> R,
    ) -> Option<R> {
        let (clientid, file) = self.locks.named(other)?;
        let mut b = self.bucket(clientid);
        let client = b.clients.get_mut(&clientid)?;
        // Only now it cannot change.
        if !self.locks.is_in(&client.held, other) {
            return None;
        }
        let mut files = self.locks.files.part(&file.volume);
        Some(f(client, &mut files, Key::new(file, *other)))
    }

    /// The records of a lock, one for each range. Called with the bucket of its
    /// client locked, which holds `held`.
    pub(super) fn lock_records(&self, held: &Held, file: FileKey, other: Other) -> Vec<LockRecord> {
        let files = self.locks.files.part(&file.volume);
        let Some(lock) = files.get(&Key::new(file, other)) else {
            return Vec::new();
        };
        let record = |range: &Range| LockRecord {
            clientid: lock.client,
            owner: lock.owner.to_vec(),
            file,
            offset: range.first,
            length: range.length(),
            locktype: range.locktype(),
            stateid: StateId {
                seqid: lock.seqid,
                other,
            },
            seqid: held.locks[&lock.owner].seqid,
            open: lock.open,
        };
        lock.ranges.0.iter().map(record).collect()
    }

    /// All locks of a volume. It looks at no others.
    pub fn locks_of(&self, volume: &[u8; 16]) -> Vec<LockRecord> {
        let files = self.locks.files.part(volume);
        let keys: Vec<Key> = of_volume(&files, volume).map(|(key, _)| *key).collect();
        drop(files);
        let records = |key: &Key| {
            let (file, other) = (key.file(), key.other);
            self.with_lock_held(&other, |held| self.lock_records(held, file, other))
        };
        keys.iter().filter_map(records).flatten().collect()
    }

    /// Runs `f` with the bucket of the client locked that has this lock.
    fn with_lock_held<R>(&self, other: &Other, f: impl FnOnce(&Held) -> R) -> Option<R> {
        let (clientid, _) = self.locks.named(other)?;
        let b = self.bucket(clientid);
        let held = &b.clients.get(&clientid)?.held;
        self.locks.is_in(held, other).then(|| f(held))
    }

    /// Applies the record of a LOCK, or of one range of a lock that moved. It is
    /// skipped if the client is not known.
    pub(super) fn apply_lock(&self, record: &LockRecord) {
        let write = base_lock_type(record.locktype) == Some(WRITE_LT);
        let Some(range) = Range::new(record.offset, record.length, write) else {
            return;
        };
        let mut b = self.bucket(record.clientid);
        let Some(client) = b.clients.get_mut(&record.clientid) else {
            return;
        };
        let (held, other) = (&mut client.held, record.stateid.other);
        let own = held.lock_id(&record.owner, &record.file);
        if let Some((holder, _)) = self.locks.named(&other).filter(|_| own != Some(other)) {
            if holder != record.clientid || self.locks.is_in(held, &other) {
                return; // An ID names one lock only.
            }
            // Of the time before the client came back.
            self.locks.forget(&other);
        }
        if let Some(old) = own.filter(|old| *old != other) {
            self.locks.forget(&old);
        }
        let mut files = self.locks.files.part(&record.file.volume);
        self.put_lock(held, &mut files, record, range);
    }

    pub(super) fn apply_unlock(&self, id: &StateId, offset: u64, length: u64, seqid: u32) {
        self.with_lock(&id.other, |client, files, key| {
            let range = Range::new(offset, length, false);
            self.release(&mut client.held, files, key, range, id, seqid);
        });
    }
}
