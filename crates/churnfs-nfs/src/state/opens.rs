//! Opens and their share modes: one record for each file of an open owner.
//!
//! An open is in `files` under its file, so that OPEN finds the others of this
//! file and a volume finds all of its own, and in `ids` under its state ID.
//! Which opens a client has is with the client ([`Held`]). Nothing is kept for
//! a volume or a file without opens.

use super::clients::{Bucket, Held, Last};
use super::*;
use std::collections::BTreeMap;

/// The part of a state ID that stays the same when the open changes.
pub(super) type Other = [u8; 12];

/// Number of shards of each table. Must be a power of two.
const SHARDS: usize = 64;

#[derive(Debug, Clone)]
pub struct OpenRecord {
    pub clientid: u64,
    pub owner: Vec<u8>,
    pub file: FileKey,
    pub stateid: StateId,
    pub share_access: u32,
    pub share_deny: u32,
    /// Of the last step of the owner, with this open or another.
    pub seqid: u32,
}

/// Sorted by volume, then by file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct OpenKey {
    volume: [u8; 16],
    ino: u64,
    other: Other,
}

impl OpenKey {
    fn new(file: FileKey, other: Other) -> Self {
        OpenKey {
            volume: file.volume,
            ino: file.ino,
            other,
        }
    }

    fn file(&self) -> FileKey {
        FileKey {
            volume: self.volume,
            ino: self.ino,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Open {
    client: u64,
    /// Number of the owner, see [`Held`].
    owner: u32,
    /// Of the state ID.
    seqid: u32,
    access: u8,
    deny: u8,
}

/// What a state ID names.
#[derive(Debug, Clone, Copy)]
pub(super) enum Named {
    Open {
        client: u64,
        file: FileKey,
    },
    /// Closed by the last step of this owner: the CLOSE may come again.
    Closed {
        client: u64,
        owner: u32,
    },
}

impl Named {
    fn client(&self) -> u64 {
        match self {
            Named::Open { client, .. } | Named::Closed { client, .. } => *client,
        }
    }
}

type Files = BTreeMap<OpenKey, Open>;

/// The tables. What belongs to a client changes only while its bucket is
/// locked; `files` is then locked before `ids`, and of each at most one shard.
pub(super) struct Opens {
    /// By volume: all opens of a file are in one shard.
    files: [Mutex<Files>; SHARDS],
    /// By the last byte of the ID, which is counted up.
    ids: [Mutex<HashMap<Other, Named>>; SHARDS],
    /// For a test that must fail then: [`StateManager::open`] releases the
    /// shard between the check and the new record.
    #[cfg(test)]
    pub(super) gap: std::sync::atomic::AtomicBool,
}

impl Opens {
    pub(super) fn new() -> Self {
        Opens {
            files: std::array::from_fn(|_| Mutex::default()),
            ids: std::array::from_fn(|_| Mutex::default()),
            #[cfg(test)]
            gap: Default::default(),
        }
    }

    fn files(&self, volume: &[u8; 16]) -> MutexGuard<'_, Files> {
        let n = u128::from_ne_bytes(*volume);
        let n = (n as u64 ^ (n >> 64) as u64).wrapping_mul(0x9e3779b97f4a7c15);
        self.files[(n >> 32) as usize % SHARDS].lock().unwrap()
    }

    fn ids(&self, other: &Other) -> MutexGuard<'_, HashMap<Other, Named>> {
        self.ids[other[11] as usize % SHARDS].lock().unwrap()
    }

    fn named(&self, other: &Other) -> Option<Named> {
        self.ids(other).get(other).copied()
    }

    /// What the ID names, if the client that holds `held` has it. For a while
    /// the tables also have opens from before a client was removed and came
    /// back, see [`StateManager::sweep`]. Called with its bucket locked.
    pub(super) fn named_in(&self, held: &Held, other: &Other) -> Option<Named> {
        let named = self.named(other)?;
        let owner = match named {
            Named::Closed { owner, .. } => owner,
            Named::Open { file, .. } => {
                let key = OpenKey::new(file, *other);
                self.files(&file.volume).get(&key)?.owner
            }
        };
        held.has(owner, *other).then_some(named)
    }

    /// Takes a state ID and its open, if it has one, out of both tables.
    /// Called with the bucket of its client locked.
    pub(super) fn forget(&self, other: &Other) {
        if let Some(Named::Open { file, .. }) = self.named(other) {
            self.files(&file.volume).remove(&OpenKey::new(file, *other));
        }
        self.ids(other).remove(other);
    }
}

#[cfg(test)]
impl Opens {
    /// How many entries the two tables have.
    pub(super) fn count(&self) -> (usize, usize) {
        let files = self.files.iter().map(|s| s.lock().unwrap().len());
        let ids = self.ids.iter().map(|s| s.lock().unwrap().len());
        (files.sum(), ids.sum())
    }
}

/// The opens of a file.
fn of_file(files: &Files, file: FileKey) -> impl Iterator<Item = (&OpenKey, &Open)> {
    files.range(OpenKey::new(file, [0; 12])..=OpenKey::new(file, [0xff; 12]))
}

/// The opens of a volume.
fn of_volume<'a>(
    files: &'a Files,
    volume: &[u8; 16],
) -> impl Iterator<Item = (&'a OpenKey, &'a Open)> {
    let at = |ino, byte| {
        let volume = *volume;
        OpenKey::new(FileKey { volume, ino }, [byte; 12])
    };
    files.range(at(0, 0)..=at(u64::MAX, 0xff))
}

/// Access and deny modes as an open keeps them.
fn mode(bits: u32) -> u8 {
    (bits & OPEN4_SHARE_ACCESS_BOTH) as u8
}

/// The number of a state ID after the next change. 0 is that of a new one.
fn next_seqid(seqid: u32) -> u32 {
    seqid.wrapping_add(1).max(1)
}

/// How far `n` is ahead of `of`: numbers wrap.
fn ahead(n: u32, of: u32) -> i32 {
    n.wrapping_sub(of) as i32
}

/// What CLOSE or OPEN_DOWNGRADE has found.
enum Step<'a> {
    /// The owner did this with its last step: nothing is left to do. With the
    /// state ID that the answer named.
    Repeated(StateId),
    /// A new one, with what is locked for it.
    New {
        b: MutexGuard<'a, Bucket>,
        files: MutexGuard<'a, Files>,
        key: OpenKey,
    },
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

    /// Would an OPEN of `file` conflict with the share modes of others, also
    /// of another owner of this client? For an OPEN that changes the file
    /// before [`Self::open`] decides. Takes no lock but those of this type, so
    /// the caller may hold the one of the filesystem.
    pub fn check_share(
        &self,
        clientid: u64,
        owner: &[u8],
        file: FileKey,
        share_access: u32,
        share_deny: u32,
    ) -> Result<(), NfsError> {
        let (access, deny) = (mode(share_access), mode(share_deny));
        loop {
            let b = self.bucket(clientid);
            let client = b.clients.get(&clientid);
            let own = client.and_then(|c| c.held.find(owner));
            let files = self.opens.files(&file.volume);
            let (_, rival) = Self::meet(&files, file, clientid, own, access, deny);
            drop((files, b));
            match rival {
                None => return Ok(()),
                Some(rival) => self.give_way(rival)?,
            }
        }
    }

    /// Looks through the opens of a file: the one of this owner, and one of
    /// anybody else that conflicts with these modes, with its client.
    fn meet(
        files: &Files,
        file: FileKey,
        clientid: u64,
        owner: Option<u32>,
        access: u8,
        deny: u8,
    ) -> (Option<OpenKey>, Option<(OpenKey, u64)>) {
        let (mut own, mut rival) = (None, None);
        for (key, o) in of_file(files, file) {
            if o.client == clientid && Some(o.owner) == owner {
                own = Some(*key);
            } else if o.deny & access != 0 || deny & o.access != 0 {
                // If existing denies what we want, or we deny what existing has.
                rival = Some((*key, o.client));
            }
        }
        (own, rival)
    }

    /// An open is in the way of another one. Refuses with the conflict, unless
    /// the client that holds it has expired: then its state goes, and the
    /// caller looks again (RFC 7530 §9.6.3.1). Called without any lock: that of
    /// a client is never taken after that of a file.
    fn give_way(&self, (key, holder): (OpenKey, u64)) -> Result<(), NfsError> {
        self.reap_bucket(Self::bucket_idx(holder));
        let b = self.bucket(holder);
        if b.clients.contains_key(&holder) {
            return Err(NfsError::Status(NFS4ERR_SHARE_DENIED));
        }
        // Gone, but whoever removed it is not done with its opens yet.
        self.opens.forget(&key.other);
        Ok(())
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
    /// The check and the new record are made while the shard of the file is
    /// locked, and so is every other change of its opens: of two that exclude
    /// each other, one finds the other.
    ///
    /// Any number is accepted, and a repeated OPEN changes the state ID: if
    /// the first one is taken back later ([`Self::forget_open`]), what the
    /// second one was told stays.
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
        let (access, deny) = (mode(share_access), mode(share_deny));
        let (rec, logged) = loop {
            let mut b = self.bucket(clientid);
            let client = Self::still_known(&mut b, clientid)?;
            let mut files = self.opens.files(&file.volume);
            let no = client.held.find(&owner);
            let (own, rival) = Self::meet(&files, file, clientid, no, access, deny);
            if let (Some(rival), false) = (rival, reclaim) {
                drop((files, b));
                self.give_way(rival)?;
                continue;
            }
            #[cfg(test)]
            if self.opens.gap.load(Ordering::Relaxed) {
                drop(files);
                std::thread::yield_now();
                files = self.opens.files(&file.volume);
            }
            let no = client.held.find_or_add(&owner);
            // The same owner opens the same file again: one open, with the
            // modes of both.
            let own = own.filter(|key| client.held.has(no, key.other));
            let (key, open) = match own.and_then(|key| Some((key, *files.get(&key)?))) {
                Some((key, o)) => {
                    let seqid = next_seqid(o.seqid);
                    let (access, deny) = (o.access | access, o.deny | deny);
                    let o = Open {
                        seqid,
                        access,
                        deny,
                        ..o
                    };
                    (key, o)
                }
                None => {
                    let StateId { seqid, other } = self.new_stateid();
                    let o = Open {
                        client: clientid,
                        owner: no,
                        seqid,
                        access,
                        deny,
                    };
                    (OpenKey::new(file, other), o)
                }
            };
            self.put_open(&mut client.held, &mut files, key, open, seqid);
            client.lease_expiry = Instant::now() + self.lease();
            let rec = OpenRecord {
                clientid,
                owner,
                file,
                stateid: StateId {
                    seqid: open.seqid,
                    other: key.other,
                },
                share_access: open.access as u32,
                share_deny: open.deny as u32,
                seqid,
            };
            // Before anybody can see the open: the log has the order in which
            // things happened to the file.
            let logged = self.log_append(rec.to_log());
            break (rec, logged);
        };
        logged.wait();
        Ok(rec)
    }

    /// Stores a new or changed open, the last step of its owner.
    fn put_open(&self, held: &mut Held, files: &mut Files, key: OpenKey, open: Open, seqid: u32) {
        if files.insert(key, open).is_none() {
            held.add(open.owner, key.other);
            let named = Named::Open {
                client: open.client,
                file: key.file(),
            };
            self.opens.ids(&key.other).insert(key.other, named);
        }
        self.end_repeat(held.step(open.owner, seqid, Last::Open));
    }

    /// The CLOSE of this state ID can no longer come again.
    fn end_repeat(&self, closed: Option<Other>) {
        if let Some(other) = closed {
            self.opens.ids(&other).remove(&other);
        }
    }

    /// The open that CLOSE or OPEN_DOWNGRADE names with `stateid`. `seqid` is
    /// the number of this step of its owner, which would be `last`.
    ///
    /// A number further ahead than the next one is accepted: the steps that the
    /// server does not count yet, like an OPEN that fails (item 4.5), count for
    /// the client. What is delayed or repeated is never ahead.
    fn step(&self, stateid: &StateId, seqid: u32, last: Last) -> Result<Step<'_>, NfsError> {
        let missing = || NfsError::Status(self.missing_state(stateid));
        let other = stateid.other;
        let clientid = self.opens.named(&other).ok_or_else(missing)?.client();
        let b = self.bucket(clientid);
        // Again, now that it cannot change: it may have been closed meanwhile.
        let client = b.clients.get(&clientid).ok_or_else(missing)?;
        let named = self.opens.named_in(&client.held, &other);
        let (no, open) = match named.ok_or_else(missing)? {
            Named::Closed { owner, .. } => (owner, None),
            Named::Open { file, .. } => {
                let files = self.opens.files(&file.volume);
                let key = OpenKey::new(file, other);
                let o = files[&key];
                (o.owner, Some((files, key, o.seqid)))
            }
        };
        let owner = client.held.owner(no);
        match ahead(seqid, owner.seqid) {
            0 if owner.last == last => {
                let seqid = open.map_or(stateid.seqid, |(_, _, seqid)| seqid);
                return Ok(Step::Repeated(StateId { seqid, other }));
            }
            ..=0 => return Err(NfsError::Status(NFS4ERR_BAD_SEQID)),
            _ => {}
        }
        let (files, key, current) = open.ok_or_else(missing)?;
        match ahead(stateid.seqid, current) {
            0 => Ok(Step::New { b, files, key }),
            ..=-1 => Err(NfsError::Status(NFS4ERR_OLD_STATEID)),
            _ => Err(NfsError::Status(NFS4ERR_BAD_STATEID)),
        }
    }

    /// CLOSE: release open state. Byte-range locks are separate and stay.
    pub fn close(&self, stateid: &StateId, seqid: u32) -> Result<(), NfsError> {
        let (mut b, mut files, key) = match self.step(stateid, seqid, Last::Close(stateid.other))? {
            Step::Repeated(_) => {
                self.logged_so_far().wait();
                return Ok(());
            }
            Step::New { b, files, key } => (b, files, key),
        };
        let clientid = files[&key].client;
        let client = Self::still_known(&mut b, clientid)?;
        self.take_open(&mut client.held, &mut files, key, Some(seqid));
        client.lease_expiry = Instant::now() + self.lease();
        let logged = self.log_append(StateLogRecord::Close {
            stateid: stateid.clone(),
            seqid,
        });
        drop((files, b));
        logged.wait();
        Ok(())
    }

    /// Takes an open away: with a CLOSE of this number, or taken back.
    fn take_open(&self, held: &mut Held, files: &mut Files, key: OpenKey, closed: Option<u32>) {
        let Some(open) = files.remove(&key) else {
            return;
        };
        let other = key.other;
        if let Some(seqid) = closed {
            let named = Named::Closed {
                client: open.client,
                owner: open.owner,
            };
            self.opens.ids(&other).insert(other, named);
            self.end_repeat(held.step(open.owner, seqid, Last::Close(other)));
        } else {
            self.opens.ids(&other).remove(&other);
        }
        self.end_repeat(held.remove(open.owner, other));
    }

    /// Take back an open that no client was told of: its OPEN ended with an
    /// error. Returns false, changing nothing, if it has changed since, for
    /// example because its owner opened the file again.
    ///
    /// Runs on the thread that answers all clients, so it waits for no disk:
    /// if the record is lost in a crash, the open ends with its client.
    pub fn forget_open(&self, stateid: &StateId) -> bool {
        let take_back = |held: &mut Held, files: &mut Files, key| {
            let open = files[&key];
            if open.seqid != stateid.seqid {
                return false;
            }
            // Not ahead of the owner: a replay does not take it for a CLOSE.
            let seqid = held.owner(open.owner).seqid;
            self.take_open(held, files, key, None);
            let _ = self.log_append(StateLogRecord::Close {
                stateid: stateid.clone(),
                seqid,
            });
            true
        };
        self.with_open(&stateid.other, take_back).unwrap_or(false)
    }

    /// Runs `f` on an open with all that is locked to change it: its client
    /// and its file. None if there is no such open.
    fn with_open<R>(
        &self,
        other: &Other,
        f: impl FnOnce(&mut Held, &mut Files, OpenKey) -> R,
    ) -> Option<R> {
        let clientid = self.opens.named(other)?.client();
        let mut b = self.bucket(clientid);
        let client = b.clients.get_mut(&clientid)?;
        // Again, now that it cannot change.
        let Some(Named::Open { file, .. }) = self.opens.named_in(&client.held, other) else {
            return None;
        };
        let mut files = self.opens.files(&file.volume);
        Some(f(&mut client.held, &mut files, OpenKey::new(file, *other)))
    }

    /// Find an open by stateid.
    pub fn find_open(&self, stateid: &StateId) -> Option<OpenRecord> {
        let o = self.open_record(&stateid.other)?;
        (o.stateid == *stateid).then_some(o)
    }

    fn open_record(&self, other: &Other) -> Option<OpenRecord> {
        let clientid = self.opens.named(other)?.client();
        let b = self.bucket(clientid);
        self.open_record_in(&b.clients.get(&clientid)?.held, other)
    }

    /// Called with the bucket of the client locked, which holds this.
    pub(super) fn open_record_in(&self, held: &Held, other: &Other) -> Option<OpenRecord> {
        let Some(Named::Open { file, .. }) = self.opens.named_in(held, other) else {
            return None;
        };
        let open = *self
            .opens
            .files(&file.volume)
            .get(&OpenKey::new(file, *other))?;
        let owner = held.owner(open.owner);
        Some(OpenRecord {
            clientid: open.client,
            owner: owner.name.to_vec(),
            file,
            stateid: StateId {
                seqid: open.seqid,
                other: *other,
            },
            share_access: open.access as u32,
            share_deny: open.deny as u32,
            seqid: owner.seqid,
        })
    }

    /// Whether anybody has a file of this volume open.
    pub fn has_opens(&self, volume: &[u8; 16]) -> bool {
        of_volume(&self.opens.files(volume), volume)
            .next()
            .is_some()
    }

    /// All opens of a volume. It looks at no others.
    pub fn opens_of(&self, volume: &[u8; 16]) -> Vec<OpenRecord> {
        let files = self.opens.files(volume);
        let ids: Vec<Other> = of_volume(&files, volume).map(|(k, _)| k.other).collect();
        drop(files);
        ids.iter().filter_map(|id| self.open_record(id)).collect()
    }

    /// OPEN_DOWNGRADE: reduce share_access/share_deny. Validates seqid.
    pub fn open_downgrade(
        &self,
        stateid: &StateId,
        seqid: u32,
        share_access: u32,
        share_deny: u32,
    ) -> Result<StateId, NfsError> {
        let last = Last::Downgrade(stateid.other);
        let (mut b, mut files, key) = match self.step(stateid, seqid, last)? {
            Step::Repeated(stateid) => {
                self.logged_so_far().wait();
                return Ok(stateid);
            }
            Step::New { b, files, key } => (b, files, key),
        };
        let o = files.get_mut(&key).expect("found above");
        let client = Self::still_known(&mut b, o.client)?;
        // Downgrade must be a subset of current modes.
        if (share_access & !(o.access as u32)) != 0 || (share_deny & !(o.deny as u32)) != 0 {
            return Err(NfsError::Status(NFS4ERR_INVAL));
        }
        o.access = mode(share_access);
        o.deny = mode(share_deny);
        o.seqid = next_seqid(o.seqid);
        let stateid = StateId {
            seqid: o.seqid,
            other: key.other,
        };
        self.end_repeat(client.held.step(o.owner, seqid, last));
        client.lease_expiry = Instant::now() + self.lease();
        let logged = self.log_append(StateLogRecord::OpenDowngrade {
            stateid: stateid.clone(),
            share_access,
            share_deny,
            seqid,
        });
        drop((files, b));
        logged.wait();
        Ok(stateid)
    }

    /// Applies the record of an open. It is skipped if the client is not known.
    pub(super) fn apply_open(&self, rec: &OpenRecord) {
        let clientid = rec.clientid;
        let mut b = self.bucket(clientid);
        let Some(client) = b.clients.get_mut(&clientid) else {
            return;
        };
        let other = rec.stateid.other;
        let same = |named| matches!(named, Named::Open { client, file } if (client, file) == (clientid, rec.file));
        if self
            .opens
            .named(&other)
            .is_some_and(|n| n.client() == clientid)
            && self.opens.named_in(&client.held, &other).is_none()
        {
            // Of the time before the client came back.
            self.opens.forget(&other);
        }
        if self.opens.named(&other).is_some_and(|named| !same(named)) {
            return; // An ID names one open only.
        }
        let open = Open {
            client: clientid,
            owner: client.held.find_or_add(&rec.owner),
            seqid: rec.stateid.seqid,
            access: mode(rec.share_access),
            deny: mode(rec.share_deny),
        };
        let mut files = self.opens.files(&rec.file.volume);
        let key = OpenKey::new(rec.file, other);
        self.put_open(&mut client.held, &mut files, key, open, rec.seqid);
    }

    pub(super) fn apply_downgrade(&self, stateid: &StateId, access: u32, deny: u32, seqid: u32) {
        self.with_open(&stateid.other, |held, files, key| {
            let o = files.get_mut(&key).expect("its ID names it");
            (o.access, o.deny, o.seqid) = (mode(access), mode(deny), stateid.seqid);
            self.end_repeat(held.step(o.owner, seqid, Last::Downgrade(key.other)));
        });
    }

    pub(super) fn apply_close(&self, stateid: &StateId, seqid: u32) {
        self.with_open(&stateid.other, |held, files, key| {
            // Else it was taken back.
            let closed = ahead(seqid, held.owner(files[&key].owner).seqid) > 0;
            self.take_open(held, files, key, closed.then_some(seqid));
        });
    }
}

impl OpenRecord {
    pub(super) fn to_log(&self) -> StateLogRecord {
        StateLogRecord::Open {
            clientid: self.clientid,
            owner: self.owner.clone(),
            file: self.file,
            share_access: self.share_access,
            share_deny: self.share_deny,
            stateid: self.stateid.clone(),
            seqid: self.seqid,
        }
    }
}
