//! The steps of an owner. Those of an open owner are OPEN, CLOSE, OPEN_DOWNGRADE,
//! and LOCK with a new lock owner; those of a lock owner are LOCK with its state
//! ID, and LOCKU. Each owner has one sequence number, whatever file the steps are
//! for (RFC 7530 §9.1.7), and this is the only place that looks at it.
//!
//! [`StateManager::begin_step`] decides before the operation looks at anything
//! else, with L for the number of the last step of the owner:
//!
//! | Owner | Number | |
//! |---|---|---|
//! | not known, or forgotten as one of many without an open | any | runs |
//! | came by a log or a move, no step here yet | ahead of L | runs |
//! | its last step succeeded | L + 1 | runs |
//! | its last step succeeded | L, the same request | gets the first answer again |
//! | its last step failed, whatever the error, or is not known here | L or L + 1 | runs |
//! | a step of it runs at this moment | any | the request must come again later |
//! | otherwise | | `BAD_SEQID`, and nothing changes |
//!
//! After an error clients do not agree on whether the step counts, and a
//! request that fails on its first operation counts for none of them. A step
//! that failed has changed nothing. So it may run again, and both numbers are
//! right: a client is never left with one that the server refuses.

use super::clients::{Held, Kind, Owner};
use super::opens::Opened;
use super::table::Other;
use super::*;

/// Who makes a step.
#[derive(Clone, Copy)]
pub enum StepOwner<'a> {
    Name {
        client: u64,
        owner: &'a [u8],
    },
    /// The owner of this open.
    Of(&'a StateId),
    /// The owner of this lock.
    OfLock(&'a StateId),
}

/// What a step asks for, to tell a repetition from another request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asked {
    /// With [`request_id`].
    Open(u64),
    Close(Other),
    Downgrade(Other, u32, u32),
    /// Or LOCKU, with [`request_id`].
    Lock(u64),
}

/// The ID of a request, from all that it asks for but its number. Stored with
/// the state that moves, so it must not change between builds: FNV-1a.
pub fn request_id(args: &[u8]) -> u64 {
    let add = |h: u64, b: &u8| (h ^ *b as u64).wrapping_mul(0x100_0000_01b3);
    args.iter().fold(0xcbf2_9ce4_8422_2325, add)
}

/// May the step run?
pub enum Begun<'a> {
    /// Nobody has this client or state ID. The operation finds that out and
    /// says what is wrong. Also for an operation without a number.
    Unknown,
    Run(Step<'a>),
    /// It ran before, with this answer.
    Again(Answer),
    /// `BAD_SEQID`.
    Refused,
    /// Another step of the owner is under way. The request must not begin: an
    /// error of this operation could count for the client.
    Busy,
}

impl<'a> Begun<'a> {
    /// The step if it is to run, or the answer that it got before.
    pub fn step(self) -> Result<Option<Step<'a>>, Answer> {
        match self {
            Begun::Run(step) => Ok(Some(step)),
            Begun::Again(answer) => Err(answer),
            _ => Ok(None),
        }
    }
}

/// What a step that succeeded was answered.
#[derive(Debug, Clone)]
pub enum Answer {
    Open(Box<(Opened, OpenAnswer)>),
    Closed,
    /// Of OPEN_DOWNGRADE, LOCK and LOCKU.
    State(StateId),
}

/// The answer to an OPEN, without the state ID.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpenAnswer {
    /// Of the step, see [`request_id`].
    pub request: u64,
    /// The change attribute of the directory.
    pub before: u64,
    pub after: u64,
    pub atomic: bool,
    pub attrset: [u32; 2],
    /// The file, which the OPEN made the current one. Snapshot 0: a live file.
    pub snap: u32,
    pub ino: u64,
    /// The reply waited until what the OPEN found or made was durable.
    pub synced: bool,
}

/// The last step of an owner.
#[derive(Debug, Clone)]
pub(super) enum Last {
    /// Or not known: it came without it by a log or a move.
    Failed,
    Open(Box<(Opened, OpenAnswer)>),
    Close(Other),
    /// With the state ID after it, and the modes.
    Downgrade(StateId, u32, u32),
    /// Or LOCKU. The ID of the request, and the state ID of the lock.
    Lock(u64, StateId),
}

impl Last {
    /// Was it the OPEN of this open?
    pub(super) fn opened(&self, other: &Other) -> bool {
        matches!(self, Last::Open(o) if o.0.id.other == *other)
    }

    /// The answer that this step got, if `asked` is a repetition of it.
    fn answer(&self, asked: &Asked) -> Option<Answer> {
        match (self, asked) {
            (Last::Open(o), Asked::Open(request)) if o.1.request == *request => {
                Some(Answer::Open(o.clone()))
            }
            (Last::Close(other), Asked::Close(again)) if other == again => Some(Answer::Closed),
            (Last::Downgrade(id, access, deny), Asked::Downgrade(other, a, d))
                if (&id.other, access, deny) == (other, a, d) =>
            {
                Some(Answer::State(id.clone()))
            }
            (Last::Lock(request, id), Asked::Lock(again)) if request == again => {
                Some(Answer::State(id.clone()))
            }
            _ => None,
        }
    }
}

#[derive(Debug)]
enum Turn {
    Run,
    Again(Answer),
    Refused,
    Busy,
}

impl Owner {
    fn turn(&self, seqid: u32, asked: &Asked) -> Turn {
        if self.busy {
            return Turn::Busy;
        }
        if self.fresh {
            return Turn::Run;
        }
        match ahead(seqid, self.seqid) {
            0 if matches!(self.last, Last::Failed) => Turn::Run,
            0 => self.last.answer(asked).map_or(Turn::Refused, Turn::Again),
            1 => Turn::Run,
            2.. if self.loose => Turn::Run,
            _ => Turn::Refused,
        }
    }
}

/// How far `n` is ahead of `of`: numbers wrap.
pub(super) fn ahead(n: u32, of: u32) -> i32 {
    n.wrapping_sub(of) as i32
}

/// A step under way. Dropped before its change was made, it has failed.
pub struct Step<'a> {
    state: &'a StateManager,
    pub(super) client: u64,
    /// Number of the owner, see [`Held`], and its name: the client may be gone
    /// and back meanwhile.
    pub(super) owner: u32,
    name: Arc<[u8]>,
    pub(super) seqid: u32,
    /// Of OPEN, LOCK and LOCKU.
    pub(super) request: u64,
    /// Perhaps another process did this step already, and its answer was lost:
    /// it has the number of the last one that is known from there. So have those
    /// after it until one succeeds.
    pub(super) again: bool,
    ended: bool,
}

impl Step<'_> {
    /// Whether `held` still has the owner that made this step.
    pub(super) fn is_of(&self, held: &Held) -> bool {
        let owner = held.owners.get(&self.owner);
        owner.is_some_and(|o| Arc::ptr_eq(&o.name, &self.name))
    }
}

#[cfg(test)]
impl Step<'_> {
    /// As if it had never begun: for a test that only asks.
    pub(super) fn undo(&mut self) {
        self.ended = true;
        let mut b = self.state.bucket(self.client);
        let held = &mut b.clients.get_mut(&self.client).unwrap().held;
        held.busy -= 1;
        held.owner_mut(self.owner).busy = false;
        held.forget_unused(self.owner);
    }
}

impl Drop for Step<'_> {
    fn drop(&mut self) {
        if self.ended || self.state.is_broken() {
            return;
        }
        let mut b = self.state.bucket(self.client);
        let Some(client) = b.clients.get_mut(&self.client) else {
            return;
        };
        if self.is_of(&client.held) {
            self.end(&mut client.held, Last::Failed);
            client.held.forget_unused(self.owner);
        }
    }
}

impl Step<'_> {
    /// Called with the bucket of the client locked, which holds `held`.
    fn end(&mut self, held: &mut Held, last: Last) {
        self.ended = true;
        held.busy -= 1;
        let owner = held.owner_mut(self.owner);
        (owner.busy, owner.loose) = (false, false);
        owner.again = self.again && matches!(last, Last::Failed);
        let closed = held.set_last(self.owner, self.seqid, last);
        self.state.end_repeat(closed);
    }
}

impl StateManager {
    /// The first thing that happens to an operation that has a number.
    pub fn begin_step(&self, who: StepOwner, seqid: u32, asked: Asked) -> Begun<'_> {
        let clientid = match who {
            StepOwner::Name { client, .. } => client,
            StepOwner::Of(id) => match self.opens.client_of(&id.other) {
                Some(client) => client,
                None => return Begun::Unknown,
            },
            StepOwner::OfLock(id) => match self.locks.client_of(&id.other) {
                Some(client) => client,
                None => return Begun::Unknown,
            },
        };
        let mut b = self.bucket(clientid);
        let Some(client) = b.clients.get_mut(&clientid) else {
            return Begun::Unknown;
        };
        let held = &mut client.held;
        let no = match who {
            StepOwner::Name { owner, .. } => held.find_or_add(Kind::Open, owner),
            StepOwner::Of(id) => match self.opens.owner_in(held, &id.other) {
                Some(no) => no,
                None => return Begun::Unknown,
            },
            StepOwner::OfLock(id) => match self.locks.owner_in(held, &id.other) {
                Some(no) => no,
                None => return Begun::Unknown,
            },
        };
        match held.owner(no).turn(seqid, &asked) {
            Turn::Busy => return Begun::Busy,
            Turn::Refused => return Begun::Refused,
            // Not an answer with the ID of an open that was taken back.
            Turn::Again(answer) if !self.is_outdated(held, &answer) => {
                client.lease.renew(self.lease());
                drop(b);
                // The first one may not be stored yet.
                self.logged_so_far().wait();
                return Begun::Again(answer);
            }
            Turn::Again(_) | Turn::Run => {}
        }
        held.busy += 1;
        let owner = held.owner_mut(no);
        owner.busy = true;
        Begun::Run(Step {
            state: self,
            client: clientid,
            owner: no,
            name: Arc::clone(&owner.name),
            seqid,
            request: match asked {
                Asked::Open(request) | Asked::Lock(request) => request,
                _ => 0,
            },
            again: owner.again || owner.loose && seqid == owner.seqid,
            ended: false,
        })
    }

    fn is_outdated(&self, held: &Held, answer: &Answer) -> bool {
        let Answer::Open(o) = answer else {
            return false;
        };
        let open = self.open_record_in(held, &o.0.id.other);
        open.is_none_or(|open| open.stateid != o.0.id)
    }

    /// An operation of the owner `no` succeeded. `step` is None for one that
    /// has no number. Called with the bucket of the client locked, in the same
    /// moment as the change itself.
    pub(super) fn end_step(
        &self,
        held: &mut Held,
        no: u32,
        step: Option<&mut Step>,
        last: impl FnOnce(&Step) -> Last,
    ) {
        let owner = held.owner_mut(no);
        owner.fresh = false;
        let Some(step) = step else {
            // Its client was not known yet when the step should have begun.
            owner.loose = true;
            return;
        };
        debug_assert!(step.owner == no && step.is_of(held));
        let last = last(step);
        step.end(held, last);
    }
}

/// Whole operations with their steps, for tests and measurements.
#[doc(hidden)]
impl StateManager {
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        &self,
        seqid: u32,
        client: u64,
        owner: Vec<u8>,
        file: FileKey,
        access: u32,
        deny: u32,
        reclaim: bool,
    ) -> Result<OpenRecord, NfsError> {
        let args = [access as u8, deny as u8, reclaim as u8];
        let (snap, ino) = (file.snap.to_be_bytes(), file.ino.to_be_bytes());
        let args = [&file.volume[..], &snap, &ino, &args].concat();
        let request = request_id(&args);
        let who = StepOwner::Name {
            client,
            owner: &owner,
        };
        let id = match self.begin_step(who, seqid, Asked::Open(request)) {
            Begun::Unknown => return Err(NfsError::Status(self.missing_client(client))),
            begun => match begun.or_status()? {
                Err(Answer::Open(o)) => o.0.id,
                Err(answer) => panic!("{answer:?} for an OPEN"),
                Ok(step) => {
                    self.check_open(client, &file.volume, reclaim)?;
                    let args = OpenArgs {
                        client,
                        owner: &owner,
                        file,
                        access,
                        deny,
                        claim: if reclaim {
                            Claim::Previous
                        } else {
                            Claim::Name
                        },
                    };
                    let open = self.reserve(step.as_ref(), args)?;
                    open.confirm(step, OpenAnswer::default())?.id
                }
            },
        };
        self.find_open(&id).ok_or(NfsError::Status(NFS4ERR_EXPIRED))
    }

    pub fn close(&self, stateid: &StateId, seqid: u32) -> Result<(), NfsError> {
        let asked = Asked::Close(stateid.other);
        let begun = self.begin_step(StepOwner::Of(stateid), seqid, asked);
        match begun.or_status()? {
            Ok(step) => self.do_close(step, stateid),
            Err(_) => Ok(()),
        }
    }

    pub fn open_downgrade(
        &self,
        stateid: &StateId,
        seqid: u32,
        access: u32,
        deny: u32,
    ) -> Result<StateId, NfsError> {
        let asked = Asked::Downgrade(stateid.other, access, deny);
        let begun = self.begin_step(StepOwner::Of(stateid), seqid, asked);
        match begun.or_status()? {
            Ok(step) => self.do_open_downgrade(step, stateid, access, deny),
            Err(Answer::State(id)) => Ok(id),
            Err(answer) => panic!("{answer:?} for an OPEN_DOWNGRADE"),
        }
    }

    /// `seqid`: of the open owner if the lock owner is new, else of this.
    pub fn lock_step(&self, seqid: u32, args: LockArgs) -> Result<StateId, NfsError> {
        let (who, form, id, number) = match args.locker {
            Locker::New { open, seqid, .. } => (StepOwner::Of(open), 0, open, seqid),
            Locker::Existing(lock) => (StepOwner::OfLock(lock), 1, lock, 0),
        };
        let words = [args.offset, args.length, args.file.ino, number as u64];
        let mut asked = words.map(u64::to_be_bytes).concat();
        asked.extend([form, args.locktype as u8, args.reclaim as u8]);
        asked.extend(id.seqid.to_be_bytes());
        asked.extend(id.other);
        if let Locker::New { owner, .. } = args.locker {
            asked.extend(owner);
        }
        let begun = self.begin_step(who, seqid, Asked::Lock(request_id(&asked)));
        match begun.or_status()? {
            Ok(step) => self.lock(step, args),
            Err(Answer::State(id)) => Ok(id),
            Err(answer) => panic!("{answer:?} for a LOCK"),
        }
    }

    pub fn unlock_step(
        &self,
        seqid: u32,
        stateid: &StateId,
        offset: u64,
        length: u64,
    ) -> Result<StateId, NfsError> {
        let mut asked = vec![2];
        asked.extend([offset, length].map(u64::to_be_bytes).concat());
        asked.extend(stateid.seqid.to_be_bytes());
        asked.extend(stateid.other);
        let asked = Asked::Lock(request_id(&asked));
        let begun = self.begin_step(StepOwner::OfLock(stateid), seqid, asked);
        match begun.or_status()? {
            Ok(step) => self.unlock(step, stateid, offset, length),
            Err(Answer::State(id)) => Ok(id),
            Err(answer) => panic!("{answer:?} for a LOCKU"),
        }
    }
}

impl<'a> Begun<'a> {
    #[allow(clippy::type_complexity)]
    fn or_status(self) -> Result<Result<Option<Step<'a>>, Answer>, NfsError> {
        match self {
            Begun::Refused => Err(NfsError::Status(NFS4ERR_BAD_SEQID)),
            Begun::Busy => Err(NfsError::Status(NFS4ERR_DELAY)),
            begun => Ok(begun.step()),
        }
    }
}
