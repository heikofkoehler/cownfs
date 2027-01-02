//! Opens and their share modes: one record for each file of an open owner.
//!
//! An open is in `files` under its file, so that OPEN finds the others of this
//! file and a volume finds all of its own, and in `ids` under its state ID.
//! Which opens a client has is with the client ([`Held`]). Nothing is kept for
//! a volume or a file without opens.
//!
//! An OPEN makes its entry before it changes the file ([`StateManager::reserve`]),
//! so that one that is refused has changed nothing. Nobody hears of the entry
//! until [`Reserved::confirm`], but it is in the way of others from the start.

use super::clients::{Bucket, Held, Kind};
use super::steps::{ahead, Last};
use super::table::{next_seqid, of_file, of_volume, ByFile, ById, Key, Other};
use super::*;
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub struct OpenRecord {
    pub clientid: u64,
    pub owner: Vec<u8>,
    pub file: FileKey,
    pub stateid: StateId,
    pub modes: Modes,
    /// All of `modes` together.
    pub share_access: u32,
    pub share_deny: u32,
    /// Of the last step of the owner, with this open or another.
    pub seqid: u32,
}

/// The modes of the OPENs that one open stands for: a bit for each pair of
/// access and deny.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Modes(pub(super) u16);

impl Modes {
    pub fn of(access: u32, deny: u32) -> Modes {
        Modes(1 << ((access & 3) << 2 | deny & 3))
    }

    pub(super) fn with(self, other: Modes) -> Modes {
        Modes(self.0 | other.0)
    }

    pub fn access(self) -> u32 {
        // The pairs whose access has bit 0, and those with bit 1.
        (self.0 & 0xf0f0 != 0) as u32 | ((self.0 & 0xff00 != 0) as u32) << 1
    }

    pub fn deny(self) -> u32 {
        (self.0 & 0xaaaa != 0) as u32 | ((self.0 & 0xcccc != 0) as u32) << 1
    }

    fn excludes(self, other: Modes) -> bool {
        self.access() & other.deny() != 0 || self.deny() & other.access() != 0
    }

    /// What an OPEN_DOWNGRADE to these modes leaves. None: no OPENs had just
    /// them together (RFC 7530 §16.19).
    pub(super) fn down_to(self, access: u32, deny: u32) -> Option<Modes> {
        let inside = |pair: &u32| pair >> 2 & !access == 0 && pair & 3 & !deny == 0;
        let left = (0..16).filter(inside).fold(0, |all, pair| all | 1 << pair);
        let left = Modes(self.0 & left);
        (left.0 != 0 && (left.access(), left.deny()) == (access, deny)).then_some(left)
    }
}

#[derive(Debug, Clone, Copy)]
struct Open {
    client: u64,
    /// Number of the owner, see [`Held`].
    owner: u32,
    /// Of the state ID.
    seqid: u32,
    /// What others must not conflict with.
    modes: Modes,
    /// What the client knows of: less than `modes` only while `reserved`, and
    /// nothing if the open is new.
    told: Modes,
    /// An OPEN is under way.
    reserved: bool,
    /// Counts the OPENs that joined this one. One that is taken back gives its
    /// state ID to the next, so that does not tell them apart.
    round: u16,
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

type Files = BTreeMap<Key, Open>;

/// The tables. What belongs to a client changes only while its bucket is
/// locked; `files` is then locked before `ids`, and of each at most one part.
pub(super) struct Opens {
    files: ByFile<Open>,
    ids: ById<Named>,
    /// For a test that must fail then: [`StateManager::reserve`] releases the
    /// part between the check and the new record.
    #[cfg(test)]
    pub(super) gap: std::sync::atomic::AtomicBool,
}

impl Opens {
    pub(super) fn new() -> Self {
        Opens {
            files: ByFile::new(),
            ids: ById::new(),
            #[cfg(test)]
            gap: Default::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn count(&self) -> (usize, usize) {
        super::table::count(&self.files, &self.ids)
    }

    fn named(&self, other: &Other) -> Option<Named> {
        self.ids.part(other).get(other).copied()
    }

    pub(super) fn client_of(&self, other: &Other) -> Option<u64> {
        self.named(other).map(|named| named.client())
    }

    /// What the ID names, if the client that holds `held` has it. For a while
    /// the tables also have opens from before a client was removed and came
    /// back, see [`StateManager::sweep`]. Called with its bucket locked.
    pub(super) fn named_in(&self, held: &Held, other: &Other) -> Option<Named> {
        self.find_in(held, other).map(|(named, _)| named)
    }

    /// The same for the owner.
    pub(super) fn owner_in(&self, held: &Held, other: &Other) -> Option<u32> {
        self.find_in(held, other).map(|(_, owner)| owner)
    }

    fn find_in(&self, held: &Held, other: &Other) -> Option<(Named, u32)> {
        let named = self.named(other)?;
        let owner = match named {
            Named::Closed { owner, .. } => owner,
            Named::Open { file, .. } => {
                let key = Key::new(file, *other);
                self.files.part(&file.volume).get(&key)?.owner
            }
        };
        held.has(owner, *other).then_some((named, owner))
    }

    /// What LOCK asks about an open: its file, the number of its owner, that of
    /// its state ID, and the modes that the client knows of. None also if the
    /// client knows of none.
    pub(super) fn for_lock(
        &self,
        held: &Held,
        other: &Other,
    ) -> Option<(FileKey, u32, u32, Modes)> {
        let Named::Open { file, .. } = self.named_in(held, other)? else {
            return None;
        };
        let open = *self.files.part(&file.volume).get(&Key::new(file, *other))?;
        (open.told != Modes(0)).then_some((file, open.owner, open.seqid, open.told))
    }

    /// The opens of a volume: client, number of the owner, and state ID.
    pub(super) fn held_in(&self, volume: &[u8; 16]) -> Vec<(u64, u32, Other)> {
        let files = self.files.part(volume);
        let opens = of_volume(&files, volume);
        opens.map(|(k, o)| (o.client, o.owner, k.other)).collect()
    }

    /// Takes a state ID and its open, if it has one, out of both tables.
    /// Called with the bucket of its client locked.
    pub(super) fn forget(&self, other: &Other) {
        if let Some(Named::Open { file, .. }) = self.named(other) {
            self.files
                .part(&file.volume)
                .remove(&Key::new(file, *other));
        }
        self.ids.part(other).remove(other);
    }
}

/// What an OPEN is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Claim {
    /// A file by its name.
    Name,
    /// A file that this OPEN has just made. It had been found that it may, so
    /// it is not refused now for a grace period that began since.
    Created,
    /// CLAIM_PREVIOUS (RFC 7530 §8.4): the client had the file open before a
    /// restart of the server. Valid only in the grace period, and granted
    /// without a check of share modes: the server lost what to check against.
    Previous,
}

pub struct OpenArgs<'a> {
    pub client: u64,
    pub owner: &'a [u8],
    pub file: FileKey,
    pub access: u32,
    pub deny: u32,
    pub claim: Claim,
}

/// An open as a client was told of it, and what was there before.
#[derive(Debug, Clone)]
pub struct Opened {
    pub id: StateId,
    /// The open that the OPEN joined: its modes, and the number of its state
    /// ID. None if it was a new one, or joined one in another process.
    pub(super) before: Option<(Modes, u32)>,
    /// See [`Open::round`].
    round: u16,
    /// Number of the step.
    step: u32,
}

#[cfg(test)]
impl Opened {
    /// A new open.
    pub(super) fn new(id: StateId, step: u32) -> Opened {
        Opened {
            id,
            before: None,
            round: 0,
            step,
        }
    }
}

/// An open that is in the table and that nobody was told of. Dropped, it is
/// gone again.
pub struct Reserved<'a> {
    state: &'a StateManager,
    opened: Opened,
    ended: bool,
}

impl StateManager {
    /// Whether an OPEN of this client in this volume can succeed now: the
    /// client is known and, for all but a reclaim, the grace period is over. The
    /// server asks before it creates or truncates a file for an OPEN.
    pub fn check_open(
        &self,
        clientid: u64,
        volume: &[u8; 16],
        reclaim: bool,
    ) -> Result<(), NfsError> {
        self.check_client(clientid)?;
        let asks = if reclaim {
            Asks::ReclaimOpen
        } else {
            Asks::New
        };
        self.check_grace(volume, asks)
    }

    /// Looks through the opens of a file: the one of this owner, and one that
    /// conflicts with these modes, with its client. That can be the same one:
    /// an owner keeps itself out too (RFC 7530 §9.9).
    fn meet(
        files: &Files,
        file: FileKey,
        clientid: u64,
        owner: Option<u32>,
        modes: Modes,
    ) -> (Option<Key>, Option<(Key, u64)>) {
        let (mut own, mut rival) = (None, None);
        for (key, o) in of_file(files, file) {
            if o.client == clientid && Some(o.owner) == owner {
                own = Some(*key);
            }
            if o.modes.excludes(modes) {
                rival = Some((*key, o.client));
            }
        }
        (own, rival)
    }

    /// An open is in the way of another one. Refuses with the conflict, unless
    /// the client that holds it has expired: then its state goes, and the
    /// caller looks again (RFC 7530 §9.6.3.1). Called without any lock: that of
    /// a client is never taken after that of a file.
    fn give_way(&self, (key, holder): (Key, u64)) -> Result<(), NfsError> {
        self.reap_bucket(Self::bucket_idx(holder));
        let b = self.bucket(holder);
        if b.clients.contains_key(&holder) {
            return Err(NfsError::Status(NFS4ERR_SHARE_DENIED));
        }
        // Gone, but whoever removed it is not done with its opens yet.
        self.opens.forget(&key.other);
        Ok(())
    }

    /// Makes the entry of an OPEN, or refuses it. The caller holds the lock of
    /// the filesystem if it changes the file next: this takes only locks of
    /// this type. It has asked [`Self::check_open`] before.
    ///
    /// The check and the new record are made while the part of the file is
    /// locked, and so is every other change of its opens: of two that exclude
    /// each other, one finds the other.
    pub fn reserve(&self, step: Option<&Step>, args: OpenArgs) -> Result<Reserved<'_>, NfsError> {
        let OpenArgs {
            client: clientid,
            file,
            claim,
            ..
        } = args;
        let check_grace = || match claim {
            Claim::Name => self.check_grace(&file.volume, Asks::New),
            Claim::Previous => self.check_grace(&file.volume, Asks::ReclaimOpen),
            Claim::Created => Ok(()),
        };
        check_grace()?;
        #[cfg(test)]
        self.graces.pause();
        let modes = Modes::of(args.access, args.deny);
        loop {
            let mut b = self.bucket(clientid);
            let client = Self::still_known(&mut b, clientid)?;
            if step.is_some_and(|step| !step.is_of(&client.held)) {
                return Err(NfsError::Status(NFS4ERR_EXPIRED));
            }
            let mut files = self.opens.files.part(&file.volume);
            // Again: with the file locked, no reclaim comes after the first new
            // open.
            check_grace()?;
            let no = client.held.find(Kind::Open, args.owner);
            let (own, rival) = Self::meet(&files, file, clientid, no, modes);
            if let (Some(rival), true) = (rival, claim != Claim::Previous) {
                drop((files, b));
                self.give_way(rival)?;
                continue;
            }
            #[cfg(test)]
            if self.opens.gap.load(Ordering::Relaxed) {
                drop(files);
                std::thread::yield_now();
                files = self.opens.files.part(&file.volume);
            }
            let no = client.held.find_or_add(Kind::Open, args.owner);
            // The same owner opens the same file again: one open, with the
            // modes of both.
            let own = own.filter(|key| client.held.has(no, key.other));
            let opened = match own.and_then(|key| Some((key.other, files.get_mut(&key)?))) {
                // Only in NFSv4.1, where an owner does two steps at once.
                Some((_, o)) if o.reserved => return Err(NfsError::Status(NFS4ERR_DELAY)),
                Some((other, o)) => {
                    o.modes = o.told.with(modes);
                    o.reserved = true;
                    o.round = o.round.wrapping_add(1);
                    let seqid = next_seqid(o.seqid);
                    Opened {
                        id: StateId { seqid, other },
                        before: Some((o.told, o.seqid)),
                        round: o.round,
                        step: 0,
                    }
                }
                None => {
                    let id = self.new_stateid();
                    let o = Open {
                        client: clientid,
                        owner: no,
                        seqid: id.seqid,
                        modes,
                        told: Modes(0),
                        reserved: true,
                        round: 0,
                    };
                    let key = Key::new(file, id.other);
                    self.put_open(&mut client.held, &mut files, key, o);
                    Opened {
                        id,
                        before: None,
                        round: 0,
                        step: 0,
                    }
                }
            };
            return Ok(Reserved {
                state: self,
                opened,
                ended: false,
            });
        }
    }

    /// Stores a new or changed open.
    fn put_open(&self, held: &mut Held, files: &mut Files, key: Key, open: Open) {
        if files.insert(key, open).is_none() {
            held.add(open.owner, key.other);
            let named = Named::Open {
                client: open.client,
                file: key.file(),
            };
            self.opens.ids.part(&key.other).insert(key.other, named);
        }
    }

    /// The CLOSE of this state ID can no longer come again.
    pub(super) fn end_repeat(&self, closed: Option<Other>) {
        if let Some(other) = closed {
            self.opens.ids.part(&other).remove(&other);
        }
    }

    /// The open that CLOSE or OPEN_DOWNGRADE names with `stateid`, and what is
    /// locked for it.
    #[allow(clippy::type_complexity)]
    fn current_open(
        &self,
        step: Option<&Step>,
        stateid: &StateId,
    ) -> Result<(MutexGuard<'_, Bucket>, MutexGuard<'_, Files>, Key), NfsError> {
        let missing = || NfsError::Status(self.missing_state(None, stateid));
        let other = stateid.other;
        let clientid = self.opens.client_of(&other).ok_or_else(missing)?;
        let b = self.bucket(clientid);
        // Again, now that it cannot change: it may have been closed meanwhile.
        let client = b.clients.get(&clientid).ok_or_else(missing)?;
        let Some(Named::Open { file, .. }) = self.opens.named_in(&client.held, &other) else {
            return Err(missing());
        };
        let files = self.opens.files.part(&file.volume);
        let key = Key::new(file, other);
        let open = files[&key];
        if step.is_some_and(|s| s.owner != open.owner || !s.is_of(&client.held)) {
            return Err(missing());
        }
        if open.reserved {
            return Err(NfsError::Status(NFS4ERR_DELAY)); // in NFSv4.1
        }
        match ahead(stateid.seqid, open.seqid) {
            0 => Ok((b, files, key)),
            ..=-1 => Err(NfsError::Status(NFS4ERR_OLD_STATEID)),
            _ => Err(NfsError::Status(NFS4ERR_BAD_STATEID)),
        }
    }

    /// CLOSE. The locks whose last LOCK named this open go with it: RFC 7530
    /// §16.2.4 allows that or an error, with which clients do nothing useful.
    pub fn do_close(&self, mut step: Option<Step>, stateid: &StateId) -> Result<(), NfsError> {
        let (mut b, mut files, key) = self.current_open(step.as_ref(), stateid)?;
        let open = files[&key];
        let client = Self::still_known(&mut b, open.client)?;
        files.remove(&key);
        self.drop_open(&mut client.held, key.other, open, step.is_some());
        let last = |_: &Step| Last::Close(key.other);
        self.end_step(&mut client.held, open.owner, step.as_mut(), last);
        client.lease.renew(self.lease());
        let logged = self.log_append(StateLogRecord::Close {
            stateid: stateid.clone(),
            seqid: client.held.owner(open.owner).seqid,
        });
        drop(files);
        // After the record: whoever gets the bytes now has a later one.
        self.free_locks_of(&mut client.held, open.client, key.file(), key.other);
        drop(b);
        logged.wait();
        Ok(())
    }

    /// Forgets an open that is out of the table of files. `again`: its CLOSE
    /// may be repeated.
    fn drop_open(&self, held: &mut Held, other: Other, open: Open, again: bool) {
        let mut ids = self.opens.ids.part(&other);
        if again {
            let named = Named::Closed {
                client: open.client,
                owner: open.owner,
            };
            ids.insert(other, named);
        } else {
            ids.remove(&other);
        }
        drop(ids);
        self.end_repeat(held.remove(open.owner, other));
    }

    /// Changes an open back to what its client knows, see [`Opened`].
    fn undo(&self, held: &mut Held, files: &mut Files, key: Key, before: Option<(Modes, u32)>) {
        let o = files.get_mut(&key).expect("its ID names it");
        match before {
            Some((modes, seqid)) => {
                (o.modes, o.told, o.seqid, o.reserved) = (modes, modes, seqid, false);
            }
            None => {
                let open = *o;
                files.remove(&key);
                self.drop_open(held, key.other, open, false);
            }
        }
    }

    /// Take back what an OPEN did whose client was not told of it: its commit
    /// failed. The client may send it again with the same number, or go on with
    /// the next. Returns false, changing nothing, if the open has changed since.
    ///
    /// Runs on the thread that answers all clients, so it waits for no disk:
    /// if the record is lost in a crash, the open ends with its client.
    pub fn take_back(&self, opened: &Opened) -> bool {
        let (id, before) = (&opened.id, opened.before);
        // The OPEN joined an open in another process, and only its answer was
        // given here. What the client knew before is not known.
        if before.is_none() && id.seqid != 0 {
            return false;
        }
        let take_back = |client: &mut ClientRecord, mut files: MutexGuard<Files>, key| {
            let open = files[&key];
            if (open.seqid, open.round) != (id.seqid, opened.round) || open.reserved {
                return false;
            }
            let held = &mut client.held;
            let owner = held.owner_mut(open.owner);
            if matches!(&owner.last, Last::Open(o) if o.0.id == *id) {
                owner.last = Last::Failed;
            }
            let owner = owner.name.to_vec();
            self.undo(held, &mut files, key, before);
            // With the number of the OPEN, so that a replay does not take it
            // for another step.
            let _ = self.log_append(match before {
                None => StateLogRecord::Close {
                    stateid: id.clone(),
                    seqid: opened.step,
                },
                Some((modes, k)) => StateLogRecord::Open {
                    clientid: open.client,
                    owner,
                    file: key.file(),
                    modes,
                    stateid: StateId {
                        seqid: k,
                        other: key.other,
                    },
                    seqid: opened.step,
                    answer: None,
                },
            });
            drop(files);
            if before.is_none() {
                // As whoever reads the record does.
                self.free_locks_of(held, open.client, key.file(), key.other);
            }
            true
        };
        self.with_open(&id.other, take_back).unwrap_or(false)
    }

    /// Runs `f` on an open with all that is locked to change it: its client
    /// and its file, which `f` may release first. None if there is no such open.
    fn with_open<R>(
        &self,
        other: &Other,
        f: impl FnOnce(&mut ClientRecord, MutexGuard<Files>, Key) -> R,
    ) -> Option<R> {
        let clientid = self.opens.client_of(other)?;
        let mut b = self.bucket(clientid);
        let client = b.clients.get_mut(&clientid)?;
        // Again, now that it cannot change.
        let Some(Named::Open { file, .. }) = self.opens.named_in(&client.held, other) else {
            return None;
        };
        let files = self.opens.files.part(&file.volume);
        Some(f(client, files, Key::new(file, *other)))
    }

    /// The volume of an open is gone from here, and with it the open and its
    /// locks. Its owner may go on in other volumes, with any number: it makes
    /// the steps in this one elsewhere.
    pub(super) fn drop_open_of(&self, clientid: u64, other: &Other) {
        let drop_it = |client: &mut ClientRecord, mut files: MutexGuard<Files>, key: Key| {
            let Some(open) = files.remove(&key) else {
                return;
            };
            let held = &mut client.held;
            let owner = held.owner_mut(open.owner);
            owner.loose = true;
            let of_it = match &owner.last {
                Last::Downgrade(id, ..) => id.other == key.other,
                last => last.opened(&key.other),
            };
            if of_it {
                owner.last = Last::Failed;
            }
            let _ = self.log_append(StateLogRecord::Close {
                stateid: StateId {
                    seqid: open.seqid,
                    other: key.other,
                },
                seqid: owner.seqid,
            });
            self.drop_open(held, key.other, open, false);
            drop(files);
            self.free_locks_of(held, clientid, key.file(), key.other);
        };
        if self.with_open(other, drop_it).is_none() {
            // Of a client that is gone, see `sweep`.
            let b = self.bucket(clientid);
            let client = b.clients.get(&clientid);
            if client.is_none_or(|c| self.opens.named_in(&c.held, other).is_none()) {
                self.opens.forget(other);
            }
        }
    }

    /// Find an open by stateid.
    pub fn find_open(&self, stateid: &StateId) -> Option<OpenRecord> {
        let o = self.open_record(&stateid.other)?;
        (o.stateid == *stateid).then_some(o)
    }

    fn open_record(&self, other: &Other) -> Option<OpenRecord> {
        let clientid = self.opens.client_of(other)?;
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
            .files
            .part(&file.volume)
            .get(&Key::new(file, *other))?;
        let owner = held.owner(open.owner);
        Some(OpenRecord {
            clientid: open.client,
            owner: owner.name.to_vec(),
            file,
            stateid: StateId {
                seqid: open.seqid,
                other: *other,
            },
            modes: open.modes,
            share_access: open.modes.access(),
            share_deny: open.modes.deny(),
            seqid: owner.seqid,
        })
    }

    /// The record of an open for another process, without what nobody was told
    /// of yet. The open of the last step of its owner has the answer with it.
    pub(super) fn export_open(&self, held: &Held, other: &Other) -> Option<StateLogRecord> {
        let Some(Named::Open { file, .. }) = self.opens.named_in(held, other) else {
            return None;
        };
        let key = Key::new(file, *other);
        let open = *self.opens.files.part(&file.volume).get(&key)?;
        let owner = held.owner(open.owner);
        let answer = match &owner.last {
            Last::Open(o) if o.0.id.other == *other && o.0.id.seqid == open.seqid => {
                Some(o.1.clone())
            }
            _ => None,
        };
        (open.told != Modes(0)).then(|| StateLogRecord::Open {
            clientid: open.client,
            owner: owner.name.to_vec(),
            file,
            modes: open.told,
            stateid: StateId {
                seqid: open.seqid,
                other: *other,
            },
            seqid: owner.seqid,
            answer,
        })
    }

    /// Whether anybody has a file of this volume open.
    pub fn has_opens(&self, volume: &[u8; 16]) -> bool {
        of_volume(&self.opens.files.part(volume), volume)
            .next()
            .is_some()
    }

    /// All opens of a volume. It looks at no others.
    pub fn opens_of(&self, volume: &[u8; 16]) -> Vec<OpenRecord> {
        let files = self.opens.files.part(volume);
        let ids: Vec<Other> = of_volume(&files, volume).map(|(k, _)| k.other).collect();
        drop(files);
        ids.iter().filter_map(|id| self.open_record(id)).collect()
    }

    /// OPEN_DOWNGRADE: drop some of the modes that the owner opened the file
    /// with.
    pub fn do_open_downgrade(
        &self,
        mut step: Option<Step>,
        stateid: &StateId,
        share_access: u32,
        share_deny: u32,
    ) -> Result<StateId, NfsError> {
        let (mut b, mut files, key) = self.current_open(step.as_ref(), stateid)?;
        let o = files.get_mut(&key).expect("found above");
        let client = Self::still_known(&mut b, o.client)?;
        let left = o.modes.down_to(share_access, share_deny);
        o.modes = left.ok_or(NfsError::Status(NFS4ERR_INVAL))?;
        o.told = o.modes;
        o.seqid = next_seqid(o.seqid);
        let stateid = StateId {
            seqid: o.seqid,
            other: key.other,
        };
        let last = |_: &Step| Last::Downgrade(stateid.clone(), share_access, share_deny);
        self.end_step(&mut client.held, o.owner, step.as_mut(), last);
        client.lease.renew(self.lease());
        let logged = self.log_append(StateLogRecord::OpenDowngrade {
            stateid: stateid.clone(),
            share_access,
            share_deny,
            seqid: client.held.owner(o.owner).seqid,
        });
        drop((files, b));
        logged.wait();
        Ok(stateid)
    }

    /// Applies the record of an open. It is skipped if the client is not known.
    pub(super) fn apply_open(
        &self,
        clientid: u64,
        owner: &[u8],
        file: FileKey,
        modes: Modes,
        stateid: &StateId,
        seqid: u32,
        answer: Option<&OpenAnswer>,
    ) {
        let mut b = self.bucket(clientid);
        let Some(client) = b.clients.get_mut(&clientid) else {
            return;
        };
        let other = stateid.other;
        let same = |named| matches!(named, Named::Open { client, file: f } if (client, f) == (clientid, file));
        if self.opens.client_of(&other) == Some(clientid)
            && self.opens.named_in(&client.held, &other).is_none()
        {
            // Of the time before the client came back.
            self.opens.forget(&other);
        }
        if self.opens.named(&other).is_some_and(|named| !same(named)) {
            return; // An ID names one open only.
        }
        let held = &mut client.held;
        let open = Open {
            client: clientid,
            owner: held.find_or_add(Kind::Open, owner),
            seqid: stateid.seqid,
            modes,
            told: modes,
            reserved: false,
            round: 0,
        };
        let mut files = self.opens.files.part(&file.volume);
        self.put_open(held, &mut files, Key::new(file, other), open);
        let last = match answer {
            Some(answer) => {
                let opened = Opened {
                    id: stateid.clone(),
                    before: None,
                    round: 0,
                    step: seqid,
                };
                Last::Open(Box::new((opened, answer.clone())))
            }
            None => match &held.owner(open.owner).last {
                // Another open of an owner whose last step is known already.
                // If it was the OPEN of this one, that was taken back.
                last if held.owner(open.owner).seqid == seqid && !last.opened(&other) => {
                    return held.came_from_elsewhere(open.owner);
                }
                _ => Last::Failed,
            },
        };
        self.apply_step(held, open.owner, seqid, last);
    }

    /// A step that an owner made in another process.
    pub(super) fn apply_step(&self, held: &mut Held, no: u32, seqid: u32, last: Last) {
        self.end_repeat(held.set_last(no, seqid, last));
        held.came_from_elsewhere(no);
    }

    pub(super) fn apply_downgrade(&self, stateid: &StateId, access: u32, deny: u32, seqid: u32) {
        self.with_open(&stateid.other, |client, mut files, key| {
            let o = files.get_mut(&key).expect("its ID names it");
            let left = o.modes.down_to(access, deny);
            o.modes = left.unwrap_or(Modes::of(access, deny));
            (o.told, o.seqid) = (o.modes, stateid.seqid);
            let last = Last::Downgrade(stateid.clone(), access, deny);
            self.apply_step(&mut client.held, o.owner, seqid, last);
        });
    }

    pub(super) fn apply_close(&self, stateid: &StateId, seqid: u32) {
        self.with_open(&stateid.other, |client, mut files, key| {
            let open = files.remove(&key).expect("its ID names it");
            let (held, no, other) = (&mut client.held, open.owner, key.other);
            let owner = held.owner(no);
            // Else it was taken back: the OPEN has failed.
            let closed = match ahead(seqid, owner.seqid) {
                0 => matches!(owner.last, Last::Failed),
                ahead => ahead > 0,
            };
            let last = match &held.owner(no).last {
                _ if closed => Some(Last::Close(other)),
                last if last.opened(&other) => Some(Last::Failed),
                _ => None,
            };
            if let Some(last) = last {
                self.apply_step(held, no, seqid, last);
            }
            self.drop_open(held, other, open, closed);
            drop(files);
            self.free_locks_of(held, open.client, key.file(), other);
        });
    }
}

impl<'a> Reserved<'a> {
    /// The state ID that the client will hear of.
    pub fn stateid(&self) -> &StateId {
        &self.opened.id
    }

    /// The OPEN has succeeded. Returns once its record is stored, and the
    /// client may be told then. An error if the client is gone meanwhile.
    pub fn confirm(
        mut self,
        mut step: Option<Step>,
        mut answer: OpenAnswer,
    ) -> Result<Opened, NfsError> {
        self.ended = true;
        let (state, mut opened) = (self.state, self.opened.clone());
        opened.step = step.as_ref().map_or(0, |step| step.seqid);
        let confirm = |client: &mut ClientRecord, mut files: MutexGuard<Files>, key| {
            let o = files.get_mut(&key).expect("its ID names it");
            if !o.reserved {
                return None;
            }
            (o.told, o.seqid, o.reserved) = (o.modes, opened.id.seqid, false);
            answer.request = step.as_ref().map_or(0, |step| step.request);
            let last = |_: &Step| Last::Open(Box::new((opened.clone(), answer.clone())));
            state.end_step(&mut client.held, o.owner, step.as_mut(), last);
            client.lease.renew(state.lease());
            let owner = client.held.owner(o.owner);
            // Before anybody can see the open: the log has the order in which
            // things happened to the file.
            Some(state.log_append(StateLogRecord::Open {
                clientid: o.client,
                owner: owner.name.to_vec(),
                file: key.file(),
                modes: o.modes,
                stateid: opened.id.clone(),
                seqid: owner.seqid,
                answer: Some(answer.clone()),
            }))
        };
        let confirmed = state.with_open(&opened.id.other, confirm).flatten();
        let logged = confirmed.ok_or(NfsError::Status(NFS4ERR_EXPIRED))?;
        logged.wait();
        Ok(opened)
    }
}

impl Drop for Reserved<'_> {
    fn drop(&mut self) {
        if self.ended || self.state.is_broken() {
            return;
        }
        self.state
            .with_open(&self.opened.id.other, |client, mut files, key| {
                // Else the client was removed, and came back with an import.
                if files[&key].reserved {
                    let before = self.opened.before;
                    self.state.undo(&mut client.held, &mut files, key, before);
                }
            });
    }
}
