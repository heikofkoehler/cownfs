//! Byte-range locks: one record for each file of a lock owner, with all its
//! ranges there and one state ID.
//!
//! A lock is in `files` under its file, so that LOCK finds the others of this
//! file, and in `ids` under its state ID. Which locks a client has is with the
//! client ([`Held`]). Nothing is kept for a volume, a file or an owner without
//! a lock.
//!
//! Each lock belongs to an open of its file, the one that its owner named last,
//! and goes with it. Until then it stays, also without a range: its client may
//! go on with its state ID. It can release the owner with all its locks once none
//! has a range. Of locks without one a client has at most
//! [`IDLE_LOCKS`](super::clients::IDLE_LOCKS).

use super::clients::{Held, Kind};
use super::steps::{ahead, Last};
use super::table::{next_seqid, of_file, of_volume, ByFile, ById, Key, Other};
use super::*;
use std::collections::btree_map::{BTreeMap, Entry};

/// How many ranges one owner may have in one file, and one client together. So
/// the locks of a client that hold bytes are limited too. A LOCK or LOCKU that
/// would make more gets `NFS4ERR_RESOURCE`: a client gives that to the program,
/// and would repeat after a `DELAY` for ever.
const MAX_RANGES: usize = 16_384;
const MAX_CLIENT_RANGES: u32 = 131_072;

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

    /// What a client asks for (RFC 7530 §16.10.4).
    fn asked(offset: u64, length: u64, write: bool) -> Result<Range, NfsError> {
        let past = length != u64::MAX && offset.checked_add(length).is_none();
        let range = Range::new(offset, length, write).filter(|_| !past);
        range.ok_or(NfsError::Status(NFS4ERR_INVAL))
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

    /// Which entries go if `new` is locked (`set`) or unlocked, and what takes
    /// their place.
    fn plan(&self, mut new: Range, set: bool) -> (std::ops::Range<usize>, [Option<Range>; 3]) {
        let mut from = self.at(new.first);
        let mut to = self.0.partition_point(|r| r.first <= new.last);
        let (mut left, mut right) = (None, None);
        if from < to {
            let (first, last) = (self.0[from], self.0[to - 1]);
            left = (first.first < new.first).then(|| Range {
                last: new.first - 1,
                ..first
            });
            right = (last.last > new.last).then(|| Range {
                first: new.last + 1,
                ..last
            });
        }
        if !set {
            return (from..to, [left, None, right]);
        }
        // What touches the new range and has its type becomes one with it.
        if left.is_none() && from > 0 && self.0[from - 1].last + 1 == new.first {
            from -= 1;
            left = Some(self.0[from]);
        }
        if let (None, Some(next)) = (right, self.0.get(to)) {
            if next.first == new.last + 1 {
                to += 1;
                right = Some(*next);
            }
        }
        if let Some(before) = left.take_if(|r| r.write == new.write) {
            new.first = before.first;
        }
        if let Some(next) = right.take_if(|r| r.write == new.write) {
            new.last = next.last;
        }
        (from..to, [left, Some(new), right])
    }

    /// By how many ranges that would make this longer.
    fn growth(&self, new: Range, set: bool) -> isize {
        let (old, new) = self.plan(new, set);
        new.iter().flatten().count() as isize - old.len() as isize
    }

    fn clear(&mut self, cut: Range) {
        let (old, new) = self.plan(cut, false);
        self.replace(old, new);
    }

    /// Locks a range with this type, whatever it had before.
    fn set(&mut self, new: Range) {
        let (old, new) = self.plan(new, true);
        self.replace(old, new);
    }

    /// Does what [`Self::plan`] says. The memory goes with the ranges: the limits
    /// count those, and a lock without any can stay for long.
    fn replace(&mut self, old: std::ops::Range<usize>, new: [Option<Range>; 3]) {
        self.0.splice(old, new.into_iter().flatten());
        if self.0.capacity() > 4 * self.0.len() {
            self.0.shrink_to(2 * self.0.len());
        }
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
    /// Number of the owner, see [`Held`].
    owner: u32,
    /// Its name, for a client that is in conflict with it.
    name: Arc<[u8]>,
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
    /// u64::MAX means to the end of the file, and 0 that there is no range.
    pub length: u64,
    pub locktype: u32,
    /// All ranges of an owner in a file have the same.
    pub stateid: StateId,
    /// Of the last step of the lock owner.
    pub seqid: u32,
    /// The state ID of the open that this lock goes with, without the number:
    /// the one that the owner named last with [`Locker::New`] for this file.
    pub open: Other,
}

/// Who locks.
#[derive(Clone, Copy)]
pub enum Locker<'a> {
    /// An owner that the client names with an open of the file. The server may
    /// know it all the same, and then its numbers begin again: clients use the
    /// name of an owner that they forgot for another one.
    New {
        open: &'a StateId,
        /// None in NFSv4.1, where it means nothing.
        client: Option<u64>,
        owner: &'a [u8],
        /// The number of this step of the lock owner. The next one counts
        /// from it.
        seqid: u32,
    },
    /// The owner of this lock, which is of the same file.
    Existing(&'a StateId),
}

#[derive(Clone, Copy)]
pub struct LockArgs<'a> {
    pub locker: Locker<'a>,
    pub file: FileKey,
    pub locktype: u32,
    pub offset: u64,
    /// u64::MAX means to the end of the file.
    pub length: u64,
    /// The client had the lock before a restart of the server (RFC 7530 §8.4).
    /// Valid only in the grace period, and granted without a check of conflicts:
    /// the server lost what to check against. The client has reclaimed its open.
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

    pub(super) fn client_of(&self, other: &Other) -> Option<u64> {
        self.named(other).map(|(client, _)| client)
    }

    /// The number of the owner of this lock, if the client that holds `held` has
    /// it. For a while the tables also have those of a client that was removed,
    /// see [`StateManager::sweep`]. Called with its bucket locked.
    pub(super) fn owner_in(&self, held: &Held, other: &Other) -> Option<u32> {
        let (_, file) = self.named(other)?;
        let owner = {
            let files = self.files.part(&file.volume);
            files.get(&Key::new(file, *other))?.owner
        };
        held.locks.contains(&(owner, *other)).then_some(owner)
    }

    pub(super) fn is_in(&self, held: &Held, other: &Other) -> bool {
        self.owner_in(held, other).is_some()
    }

    /// The lock that this owner has in a file.
    fn own(files: &Files, file: FileKey, held: &Held, owner: u32) -> Option<Other> {
        let is_own = |key: &Key, lock: &Lock| {
            lock.owner == owner && held.locks.contains(&(owner, key.other))
        };
        let mut locks = of_file(files, file);
        locks
            .find(|(key, lock)| is_own(key, lock))
            .map(|(key, _)| key.other)
    }

    /// A lock of this file that excludes the range, and is not an own one.
    fn rival(
        files: &Files,
        file: FileKey,
        range: &Range,
        own: impl Fn(&Key, &Lock) -> bool,
    ) -> Option<(Other, LockDenied)> {
        let excludes = |(key, lock): (&Key, &Lock)| {
            let found = lock.ranges.conflict(range);
            let found = found.filter(|_| !own(key, lock))?;
            let denied = LockDenied {
                offset: found.first,
                length: found.length(),
                locktype: found.locktype(),
                clientid: lock.client,
                owner: lock.name.to_vec(),
            };
            Some((key.other, denied))
        };
        of_file(files, file).find_map(excludes)
    }

    /// The locks of a volume: client, number of the owner, and state ID.
    pub(super) fn held_in(&self, volume: &[u8; 16]) -> Vec<(u64, u32, Other)> {
        let files = self.files.part(volume);
        let locks = of_volume(&files, volume);
        locks.map(|(k, l)| (l.client, l.owner, k.other)).collect()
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

/// Whether a state ID with the number `named` is the current one, which has the
/// number `now`. `again`: see [`Step::again`]. The first of two then made the
/// number that the client has not heard of.
fn current(named: u32, now: u32, again: bool) -> Result<(), NfsError> {
    match ahead(named, now) {
        0 => Ok(()),
        -1 if again => Ok(()),
        ..=-1 => Err(NfsError::Status(NFS4ERR_OLD_STATEID)),
        1.. => Err(NfsError::Status(NFS4ERR_BAD_STATEID)),
    }
}

/// Refuses a lock with `ranges` ranges that would get `growth` more.
fn check_limits(held: &Held, ranges: usize, growth: isize) -> Result<(), NfsError> {
    let Some(more) = usize::try_from(growth).ok().filter(|more| *more > 0) else {
        return Ok(());
    };
    if ranges + more > MAX_RANGES || held.ranges + more as u32 > MAX_CLIENT_RANGES {
        return Err(NfsError::Status(NFS4ERR_RESOURCE));
    }
    Ok(())
}

impl StateManager {
    /// LOCK: locks a range, also one that the owner has locked already, with
    /// another type or in part. `step`: that of the open owner for
    /// [`Locker::New`], else that of the lock owner.
    ///
    /// The check and the new record are made while the part of the file is
    /// locked: of two that exclude each other, one finds the other.
    pub fn lock(&self, mut step: Option<Step>, args: LockArgs) -> Result<StateId, NfsError> {
        let LockArgs {
            locker,
            file,
            reclaim,
            ..
        } = args;
        let status = |status| Err(NfsError::Status(status));
        let write = base_lock_type(args.locktype) == Some(WRITE_LT);
        let range = Range::asked(args.offset, args.length, write)?;
        let (named, clientid) = match locker {
            Locker::New { open, .. } => (open, self.opens.client_of(&open.other)),
            Locker::Existing(lock) => (lock, self.locks.client_of(&lock.other)),
        };
        let missing = || NfsError::Status(self.missing_state(Some(&file.volume), named));
        let clientid = clientid.ok_or_else(missing)?;
        if let Locker::New {
            client: Some(client),
            ..
        } = locker
        {
            self.same_client(client, clientid)?;
        }
        self.check_client(clientid)?;
        let asks = if reclaim {
            Asks::ReclaimLock
        } else {
            Asks::New
        };
        self.check_grace(&file.volume, asks)?;
        #[cfg(test)]
        self.graces.pause();
        loop {
            let mut b = self.bucket(clientid);
            let client = Self::still_known(&mut b, clientid)?;
            let held = &mut client.held;
            if step.as_ref().is_some_and(|step| !step.is_of(held)) {
                return status(NFS4ERR_EXPIRED);
            }
            // What the state ID names, and the modes of the open. While the
            // bucket is locked nothing of this changes.
            let (at, owner, seqid, open, modes) = match locker {
                Locker::New { open, .. } => {
                    let found = self.opens.for_lock(held, &open.other);
                    let (at, owner, seqid, modes) = found.ok_or_else(missing)?;
                    (at, owner, seqid, open.other, Some(modes))
                }
                Locker::Existing(lock) => {
                    let found = self.lock_in(held, &lock.other);
                    let (at, owner, seqid, open) = found.ok_or_else(missing)?;
                    let of_open = self.opens.for_lock(held, &open);
                    (at, owner, seqid, open, of_open.map(|found| found.3))
                }
            };
            if step.as_ref().is_some_and(|step| step.owner != owner) {
                return Err(missing());
            }
            if at != file {
                return status(NFS4ERR_BAD_STATEID);
            }
            current(named.seqid, seqid, step.as_ref().is_some_and(|s| s.again))?;
            let needed = match write {
                true => OPEN4_SHARE_ACCESS_WRITE,
                false => OPEN4_SHARE_ACCESS_READ,
            };
            // A lock whose open is not known came without it: nothing to check.
            if modes.is_some_and(|modes| modes.access() & needed == 0) {
                return status(NFS4ERR_OPENMODE);
            }
            let mut files = self.locks.files.part(&file.volume);
            // Again: with the file locked, no reclaim comes after the first new
            // lock.
            self.check_grace(&file.volume, asks)?;
            let own = match locker {
                Locker::Existing(lock) => Some(lock.other),
                Locker::New { owner, .. } => match held.find(Kind::Lock, owner) {
                    // The end of that step would set its number.
                    Some(no) if held.owner(no).busy => return status(NFS4ERR_DELAY),
                    Some(no) => Locks::own(&files, file, held, no),
                    None => None,
                },
            };
            let rival = Locks::rival(&files, file, &range, |key, _| Some(key.other) == own);
            if let (Some((other, denied)), false) = (rival, reclaim) {
                drop((files, b));
                self.lock_gives_way(&other, denied)?;
                continue;
            }
            let own = own.map(|other| (other, &files[&Key::new(file, other)]));
            let (ranges, growth) = own.map_or((0, 1), |(_, lock)| {
                (lock.ranges.0.len(), lock.ranges.growth(range, true))
            });
            check_limits(held, ranges, growth)?;
            let stateid = match own {
                Some((other, lock)) => StateId {
                    seqid: next_seqid(lock.seqid),
                    other,
                },
                None => self.new_stateid(),
            };
            let (name, number) = match locker {
                Locker::New { owner, seqid, .. } => (owner.to_vec(), seqid),
                Locker::Existing(_) => {
                    let of_lock = held.owner(owner);
                    let number = step.as_ref().map_or(of_lock.seqid, |step| step.seqid);
                    (of_lock.name.to_vec(), number)
                }
            };
            let record = LockRecord {
                clientid,
                owner: name,
                file,
                offset: range.first,
                length: range.length(),
                locktype: range.locktype(),
                stateid: stateid.clone(),
                seqid: number,
                open,
            };
            let no = self.put_lock(held, &mut files, &record, Some(range));
            let last = |step: &Step| Last::Lock(step.request, stateid.clone());
            if let Locker::New { .. } = locker {
                let first = step.as_ref().map_or(Last::Failed, last);
                held.begin_again(no, number, first, step.is_none());
            }
            self.end_step(held, owner, step.as_mut(), last);
            client.lease.renew(self.lease());
            let logged = self.log_append(StateLogRecord::Lock(record));
            drop((files, b));
            logged.wait();
            return Ok(stateid);
        }
    }

    /// LOCKT (RFC 7530 §16.11): whether a LOCK of this owner would get the range
    /// now. It is refused like that one, with the same conflict, and keeps
    /// nothing. The answer was true while the part of the file was locked.
    pub fn test_lock(
        &self,
        clientid: u64,
        owner: &[u8],
        file: FileKey,
        locktype: u32,
        offset: u64,
        length: u64,
    ) -> Result<(), NfsError> {
        let write = base_lock_type(locktype) == Some(WRITE_LT);
        let range = Range::asked(offset, length, write)?;
        let Some(lease) = self.lease_of(clientid) else {
            return Err(NfsError::Status(self.missing_client(clientid)));
        };
        // The IDs under which this client has locks of the owner. The lock may have
        // come by a move, and then it is under another one, see `Lease`.
        let mut own = vec![clientid];
        loop {
            let rival = {
                let files = self.locks.files.part(&file.volume);
                self.check_grace(&file.volume, Asks::New)?;
                let is_own =
                    |_: &Key, lock: &Lock| own.contains(&lock.client) && *lock.name == *owner;
                Locks::rival(&files, file, &range, is_own)
            };
            let Some((other, denied)) = rival else {
                return Ok(());
            };
            let shares = |l: Arc<Lease>| Arc::ptr_eq(&l, &lease);
            // The name alone says nothing: each client has names of its own.
            if denied.owner == owner && self.lease_of(denied.clientid).is_some_and(shares) {
                own.push(denied.clientid);
                continue;
            }
            self.lock_gives_way(&other, denied)?;
        }
    }

    /// RELEASE_LOCKOWNER (RFC 7530 §16.37): the client does not use this lock owner
    /// any more, and its locks go, which have no range. If one has, nothing
    /// changes. One that is not known is released already.
    pub fn release_owner(&self, clientid: u64, owner: &[u8]) -> Result<(), NfsError> {
        let Some(ids) = self.ids_of(clientid) else {
            return Err(NfsError::Status(self.missing_client(clientid)));
        };
        // All first: one that is refused changes nothing.
        for id in &ids {
            if let Some(client) = self.bucket(*id).clients.get(id) {
                client.held.unused_owner(owner)?;
            }
        }
        let mut logged = None;
        for id in ids {
            let mut b = self.bucket(id);
            let Some(client) = b.clients.get_mut(&id) else {
                continue;
            };
            let held = &mut client.held;
            if held.unused_owner(owner)?.is_none() {
                continue;
            }
            // A LOCKU may not have done this yet. Who reads the log has, and would
            // drop another lock than this server if the release came first.
            self.drop_crowded(held);
            logged = Some(self.log_append(StateLogRecord::ReleaseOwner {
                clientid: id,
                owner: owner.to_vec(),
            }));
            self.drop_owner(held, owner);
        }
        // The last one is behind the others.
        if let Some(logged) = logged {
            logged.wait();
        }
        Ok(())
    }

    /// Takes all locks of an owner out, and with the last one the owner. Called
    /// with the bucket of its client locked, but no part of `files`.
    fn drop_owner(&self, held: &mut Held, owner: &[u8]) {
        let Some(no) = held.find(Kind::Lock, owner) else {
            return;
        };
        let locks: Vec<Other> = held.locks_of(no).collect();
        for other in locks {
            if let Some((_, file)) = self.locks.named(&other) {
                let mut files = self.locks.files.part(&file.volume);
                self.drop_lock(held, &mut files, Key::new(file, other));
            }
        }
    }

    /// A LOCK with a new owner names its client twice: by the owner, and by the
    /// open. The two IDs may differ if the open came with its volume from a
    /// server where the client has another one, see [`Lease`]. Called without
    /// any lock.
    fn same_client(&self, named: u64, of_open: u64) -> Result<(), NfsError> {
        if named == of_open {
            return Ok(());
        }
        let Some(lease) = self.lease_of(named) else {
            return Err(NfsError::Status(self.missing_client(named)));
        };
        match self.lease_of(of_open) {
            Some(other) if Arc::ptr_eq(&lease, &other) => Ok(()),
            _ => Err(NfsError::Status(NFS4ERR_BAD_STATEID)),
        }
    }

    /// The file of a lock, the number of its owner and that of its state ID, and
    /// its open. Called with the bucket of its client locked, which holds `held`.
    fn lock_in(&self, held: &Held, other: &Other) -> Option<(FileKey, u32, u32, Other)> {
        let owner = self.locks.owner_in(held, other)?;
        let (_, file) = self.locks.named(other)?;
        let files = self.locks.files.part(&file.volume);
        let lock = files.get(&Key::new(file, *other))?;
        Some((file, owner, lock.seqid, lock.open))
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

    /// Adds a range to the lock that the record names, which may be new, or takes
    /// all from it. Returns the number of its owner.
    fn put_lock(
        &self,
        held: &mut Held,
        files: &mut Files,
        record: &LockRecord,
        range: Option<Range>,
    ) -> u32 {
        let (file, other) = (record.file, record.stateid.other);
        let no = held.find_or_add(Kind::Lock, &record.owner);
        let lock = match files.entry(Key::new(file, other)) {
            Entry::Occupied(lock) => lock.into_mut(),
            Entry::Vacant(free) => {
                let ids = &mut self.locks.ids.part(&other);
                ids.insert(other, (record.clientid, file));
                held.hold_lock(no, other);
                free.insert(Lock {
                    client: record.clientid,
                    owner: no,
                    name: Arc::clone(&held.owner(no).name),
                    seqid: 0,
                    open: record.open,
                    ranges: Ranges::default(),
                })
            }
        };
        (lock.seqid, lock.open) = (record.stateid.seqid, record.open);
        let before = lock.ranges.0.len();
        match range {
            Some(range) => lock.ranges.set(range),
            None => lock.ranges = Ranges::default(),
        }
        held.count_ranges(no, other, before, lock.ranges.0.len());
        no
    }

    /// LOCKU: unlocks a range, of which the owner may have locked any part. The
    /// lock stays, also without a range.
    pub fn unlock(
        &self,
        mut step: Option<Step>,
        stateid: &StateId,
        offset: u64,
        length: u64,
    ) -> Result<StateId, NfsError> {
        let range = Range::asked(offset, length, false)?;
        let missing = || NfsError::Status(self.missing_state(None, stateid));
        let unlock = |client: &mut ClientRecord, files: &mut Files, key: Key| {
            let (held, lock) = (&mut client.held, &files[&key]);
            let owner = lock.owner;
            if step
                .as_ref()
                .is_some_and(|s| s.owner != owner || !s.is_of(held))
            {
                return Err(missing());
            }
            let again = step.as_ref().is_some_and(|step| step.again);
            current(stateid.seqid, lock.seqid, again)?;
            check_limits(held, lock.ranges.0.len(), lock.ranges.growth(range, false))?;
            let id = StateId {
                seqid: next_seqid(lock.seqid),
                other: key.other,
            };
            self.release(held, files, key, range, &id);
            let last = |step: &Step| Last::Lock(step.request, id.clone());
            self.end_step(held, owner, step.as_mut(), last);
            client.lease.renew(self.lease());
            let held = &client.held;
            let logged = self.log_append(StateLogRecord::Unlock {
                stateid: id.clone(),
                offset,
                length,
                seqid: held.owner(owner).seqid,
            });
            let crowded = held.oldest_idle_lock().map(|_| files[&key].client);
            Ok((id, logged, crowded))
        };
        let done = self.with_lock(&stateid.other, unlock);
        let (id, logged, crowded) = done.ok_or_else(missing)??;
        logged.wait();
        if let Some(clientid) = crowded {
            self.trim_idle(clientid);
        }
        Ok(id)
    }

    /// Takes a range out of a lock, which has this state ID then.
    fn release(&self, held: &mut Held, files: &mut Files, key: Key, range: Range, id: &StateId) {
        let lock = files.get_mut(&key).expect("its ID names it");
        lock.seqid = id.seqid;
        let before = lock.ranges.0.len();
        lock.ranges.clear(range);
        held.count_ranges(lock.owner, key.other, before, lock.ranges.0.len());
    }

    /// Takes a lock out of the tables and from its client, whose bucket is
    /// locked.
    fn drop_lock(&self, held: &mut Held, files: &mut Files, key: Key) {
        if let Some(lock) = files.remove(&key) {
            self.locks.ids.part(&key.other).remove(&key.other);
            held.let_go(lock.owner, key.other, lock.ranges.0.len());
        }
    }

    /// The open is gone: so are the locks that go with it, which can be many.
    /// Called with the bucket of the client locked, but no part of `opens`.
    pub(super) fn free_locks_of(&self, held: &mut Held, clientid: u64, file: FileKey, open: Other) {
        if held.locks.is_empty() {
            return;
        }
        let mut files = self.locks.files.part(&file.volume);
        let is_of = |lock: &Lock| (lock.client, lock.open) == (clientid, open);
        let locks = of_file(&files, file).filter(|(_, lock)| is_of(lock));
        let keys: Vec<Key> = locks.map(|(key, _)| *key).collect();
        for key in keys {
            self.drop_lock(held, &mut files, key);
        }
    }

    /// The volume of a lock is gone from here, as in [`Self::drop_open_of`]. Only
    /// for a lock whose open is not known.
    pub(super) fn drop_lock_of(&self, clientid: u64, other: &Other) {
        let drop_it = |client: &mut ClientRecord, files: &mut Files, key: Key| {
            let lock = &files[&key];
            let owner = client.held.owner_mut(lock.owner);
            owner.loose = true;
            let _ = self.log_append(StateLogRecord::Unlock {
                stateid: StateId {
                    seqid: lock.seqid,
                    other: key.other,
                },
                offset: 0,
                length: u64::MAX,
                seqid: owner.seqid,
            });
            self.drop_lock(&mut client.held, files, key);
        };
        if self.with_lock(other, drop_it).is_none() {
            // Of a client that is gone, see `sweep`.
            let b = self.bucket(clientid);
            let client = b.clients.get(&clientid);
            if client.is_none_or(|c| !self.locks.is_in(&c.held, other)) {
                self.locks.forget(other);
            }
        }
    }

    /// If a client has too many locks without a range, the oldest go. No record
    /// says so: who reads the log does the same. Called without any lock, since
    /// they may be in other parts of the table.
    fn trim_idle(&self, clientid: u64) {
        let mut b = self.bucket(clientid);
        if let Some(client) = b.clients.get_mut(&clientid) {
            self.drop_crowded(&mut client.held);
        }
    }

    /// The same with the bucket of the client locked, which holds `held`.
    fn drop_crowded(&self, held: &mut Held) {
        while let Some(oldest) = held.oldest_idle_lock() {
            let Some((_, file)) = self.locks.named(&oldest) else {
                return;
            };
            let mut files = self.locks.files.part(&file.volume);
            self.drop_lock(held, &mut files, Key::new(file, oldest));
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

    /// The records of a lock, one for each range, and one with length 0 if it has
    /// none. Called with the bucket of its client locked, which holds `held`.
    pub(super) fn lock_records(&self, held: &Held, other: Other) -> Vec<LockRecord> {
        let Some((_, file)) = self.locks.named(&other) else {
            return Vec::new();
        };
        let files = self.locks.files.part(&file.volume);
        let Some(lock) = files.get(&Key::new(file, other)) else {
            return Vec::new();
        };
        let record = |offset, length, locktype| LockRecord {
            clientid: lock.client,
            owner: lock.name.to_vec(),
            file,
            offset,
            length,
            locktype,
            stateid: StateId {
                seqid: lock.seqid,
                other,
            },
            seqid: held.owner(lock.owner).seqid,
            open: lock.open,
        };
        if lock.ranges.0.is_empty() {
            return vec![record(0, 0, READ_LT)];
        }
        let ranges = lock.ranges.0.iter();
        ranges
            .map(|r| record(r.first, r.length(), r.locktype()))
            .collect()
    }

    /// Whether anybody has a lock in this volume, with or without a range.
    pub fn has_locks(&self, volume: &[u8; 16]) -> bool {
        of_volume(&self.locks.files.part(volume), volume)
            .next()
            .is_some()
    }

    /// All locks of a volume, also those without a range, whose record has the
    /// length 0. It looks at no others.
    pub fn locks_of(&self, volume: &[u8; 16]) -> Vec<LockRecord> {
        let files = self.locks.files.part(volume);
        let ids: Vec<Other> = of_volume(&files, volume).map(|(k, _)| k.other).collect();
        drop(files);
        let records = |id: &Other| self.with_lock_held(id, |held| self.lock_records(held, *id));
        ids.iter().filter_map(records).flatten().collect()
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
        let range = Range::new(record.offset, record.length, write);
        let mut b = self.bucket(record.clientid);
        let Some(client) = b.clients.get_mut(&record.clientid) else {
            return;
        };
        let (held, other) = (&mut client.held, record.stateid.other);
        let own = held.find(Kind::Lock, &record.owner).and_then(|no| {
            let files = self.locks.files.part(&record.file.volume);
            Locks::own(&files, record.file, held, no)
        });
        if let Some((holder, _)) = self.locks.named(&other).filter(|_| own != Some(other)) {
            if holder != record.clientid || self.locks.is_in(held, &other) {
                return; // An ID names one lock only.
            }
            // Of the time before the client came back.
            self.locks.forget(&other);
        }
        let mut files = self.locks.files.part(&record.file.volume);
        if let Some(old) = own.filter(|old| *old != other) {
            self.drop_lock(held, &mut files, Key::new(record.file, old));
        }
        let no = self.put_lock(held, &mut files, record, range);
        drop(files);
        self.apply_step(held, no, record.seqid, Last::Failed);
        drop(b);
        self.trim_idle(record.clientid);
    }

    /// Applies the record of a release. The server has checked that no lock of the
    /// owner had a range.
    pub(super) fn apply_release(&self, clientid: u64, owner: &[u8]) {
        let mut b = self.bucket(clientid);
        if let Some(client) = b.clients.get_mut(&clientid) {
            self.drop_owner(&mut client.held, owner);
        }
    }

    pub(super) fn apply_unlock(&self, id: &StateId, offset: u64, length: u64, seqid: u32) {
        let clientid = self.with_lock(&id.other, |client, files, key| {
            if let Some(range) = Range::new(offset, length, false) {
                self.release(&mut client.held, files, key, range, id);
            }
            let lock = &files[&key];
            self.apply_step(&mut client.held, lock.owner, seqid, Last::Failed);
            lock.client
        });
        if let Some(clientid) = clientid {
            self.trim_idle(clientid);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The end of an open holds no part of `opens` while it frees the locks: they
    /// can be many, and other OPENs of the node would wait.
    #[test]
    fn the_end_of_an_open_frees_its_locks_last() {
        type End = fn(&StateManager, &StateId);
        let ends: [(&str, End); 3] = [
            ("CLOSE", |sm, open| sm.do_close(None, open).unwrap()),
            ("a failed commit", |sm, open| {
                assert!(sm.take_back(&Opened::new(open.clone(), 1)))
            }),
            ("a record", |sm, open| {
                sm.apply_record(&StateLogRecord::Close {
                    stateid: open.clone(),
                    seqid: 2,
                })
            }),
        ];
        for (name, end) in ends {
            let sm = StateManager::new();
            let (client, confirm) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
            sm.confirm(client, confirm, 0).unwrap();
            let volume = [9; 16];
            let file = FileKey::live(volume, 1);
            let open = sm.open(1, client, b"o".to_vec(), file, 3, 0, false);
            let open = open.unwrap().stateid;
            let args = LockArgs {
                locker: Locker::New {
                    open: &open,
                    client: None,
                    owner: b"l",
                    seqid: 0,
                },
                file,
                locktype: WRITE_LT,
                offset: 0,
                length: 9,
                reclaim: false,
            };
            sm.lock(None, args).unwrap();
            let (gone, seen) = std::sync::mpsc::channel();
            let freed = std::thread::scope(|s| {
                let locks = sm.locks.files.part(&volume);
                s.spawn(|| end(&sm, &open));
                s.spawn(|| {
                    while sm.has_opens(&volume) {
                        std::thread::yield_now();
                    }
                    gone.send(()).unwrap();
                });
                let freed = seen.recv_timeout(std::time::Duration::from_secs(60));
                assert_eq!(locks.len(), 1, "{name}");
                freed
            });
            assert!(freed.is_ok(), "{name} keeps the part of the open");
            assert_eq!(sm.locks.count(), (0, 0), "{name}");
        }
    }

    /// A lock with many ranges gives the memory back when they go, in one step or
    /// one by one.
    #[test]
    fn unlocked_ranges_take_no_memory() {
        let range = |first, last| Range {
            first,
            last,
            write: true,
        };
        let full = || {
            let mut ranges = Ranges::default();
            (0..MAX_RANGES as u64).for_each(|i| ranges.set(range(2 * i, 2 * i)));
            assert_eq!(ranges.0.len(), MAX_RANGES);
            ranges
        };
        let fits = |ranges: &Ranges, left: usize| {
            assert_eq!(ranges.0.len(), left);
            let room = ranges.0.capacity();
            assert!(room <= 4 * left, "room for {room} ranges, has {left}");
        };
        let mut ranges = full();
        ranges.clear(range(1, u64::MAX));
        fits(&ranges, 1);
        ranges.clear(range(0, 0));
        fits(&ranges, 0);
        // One LOCK takes the place of all.
        let mut ranges = full();
        ranges.set(range(0, u64::MAX));
        fits(&ranges, 1);
        let mut ranges = full();
        for i in (0..MAX_RANGES).rev() {
            ranges.clear(range(2 * i as u64, 2 * i as u64));
            fits(&ranges, i);
        }
    }

    /// Every change of every set of ranges on a few bytes, of which the last one
    /// stands for all behind it.
    #[test]
    fn a_plan_says_what_a_change_makes() {
        const BYTES: usize = 6;
        let end = |byte: usize| match byte + 1 {
            BYTES => u64::MAX,
            _ => byte as u64,
        };
        let build = |bytes: &[u32; BYTES]| {
            let mut ranges = Ranges::default();
            for (i, kind) in bytes.iter().enumerate().filter(|(_, kind)| **kind > 0) {
                ranges.set(Range {
                    first: i as u64,
                    last: end(i),
                    write: *kind == 2,
                });
            }
            ranges
        };
        for n in 0..3usize.pow(BYTES as u32) {
            let bytes = std::array::from_fn(|i| (n / 3usize.pow(i as u32) % 3) as u32);
            let runs = bytes.chunk_by(|a, b| a == b).filter(|run| run[0] > 0);
            assert_eq!(build(&bytes).0.len(), runs.count(), "{bytes:?}");
            for (first, last) in (0..BYTES).flat_map(|f| (f..BYTES).map(move |l| (f, l))) {
                for kind in 0..3 {
                    let new = Range {
                        first: first as u64,
                        last: end(last),
                        write: kind == 2,
                    };
                    let mut after = bytes;
                    after[first..=last].fill(kind);
                    let mut ranges = build(&bytes);
                    let (before, growth) = (ranges.0.len(), ranges.growth(new, kind > 0));
                    match kind {
                        0 => ranges.clear(new),
                        _ => ranges.set(new),
                    }
                    assert_eq!(ranges, build(&after), "{bytes:?} {new:?}");
                    assert_eq!(ranges.0.len() as isize - before as isize, growth);
                }
            }
        }
    }
}
