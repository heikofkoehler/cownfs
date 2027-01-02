//! Clients: SETCLIENTID and its CONFIRM, leases and their end, and the owners
//! of opens and locks with their sequence numbers.

use super::steps::Last;
use super::table::Other;
use super::*;
use std::collections::{BTreeSet, VecDeque};

/// A confirmed client.
#[derive(Debug)]
pub struct ClientRecord {
    /// Of the client, new for each of its starts.
    pub verifier: [u8; 8],
    pub name: Vec<u8>,
    /// What the last SETCLIENTID_CONFIRM named. None: the client came by a
    /// log or a move, which do not hold it.
    pub confirm: Option<[u8; 8]>,
    /// The user who registered the client. None as for `confirm`: any user
    /// may register it again.
    pub principal: Option<u32>,
    pub(super) lease: Arc<Lease>,
    pub(super) held: Held,
}

/// How long a client counts as alive. Nothing else is locked while this is.
///
/// Records that share one live and end together. A host has another client ID at
/// each server, so after a move it may have two here: the one that came along
/// with what it has open, and its own one of this server, which is the one that
/// it renews. They share a lease if their verifier is the same, which a client
/// makes up at each of its starts, and if one of them came by a move: two that
/// registered here stay two.
#[derive(Debug)]
pub(super) struct Lease(Mutex<Term>);

#[derive(Debug)]
struct Term {
    end: Instant,
    /// How many requests of the client run, or wait with their reply.
    uses: u32,
}

impl Lease {
    pub(super) fn new(length: Duration) -> Arc<Lease> {
        let end = Instant::now() + length;
        Arc::new(Lease(Mutex::new(Term { end, uses: 0 })))
    }

    /// A whole lease from now on.
    pub(super) fn renew(&self, length: Duration) {
        let mut term = self.0.lock().unwrap();
        term.end = Instant::now() + length;
    }

    /// When it ended, if it is over and no request of the client runs.
    fn over(&self, now: Instant) -> Option<Instant> {
        let term = self.0.lock().unwrap();
        (term.uses == 0 && term.end < now).then_some(term.end)
    }

    fn begin(self: &Arc<Self>, client: u64, length: Duration) -> InUse {
        let mut term = self.0.lock().unwrap();
        term.end = Instant::now() + length;
        term.uses += 1;
        InUse {
            client,
            lease: Arc::clone(self),
            length,
        }
    }
}

/// A request of a client, until its reply may be sent. The lease does not end
/// meanwhile, and a whole one follows.
#[derive(Debug)]
pub struct InUse {
    /// The ID that the request named, or that its state ID belongs to.
    pub client: u64,
    lease: Arc<Lease>,
    length: Duration,
}

impl Drop for InUse {
    fn drop(&mut self) {
        // In one step, so that nobody sees the old end without this use.
        let mut term = self.lease.0.lock().unwrap();
        term.end = Instant::now() + self.length;
        term.uses -= 1;
    }
}

impl ClientRecord {
    pub(super) fn is_of_another(&self, principal: u32) -> bool {
        self.principal.is_some_and(|p| p != principal)
    }
}

/// How many owners without an open a client keeps: the next step of one is
/// then told from a repetition of its last one.
const IDLE_OWNERS: usize = 128;

/// How many locks without a range a client keeps, so that LOCK can go on with
/// their state IDs.
pub(super) const IDLE_LOCKS: usize = 1_024;

/// What an owner has. The same name may stand for one of each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Open,
    Lock,
}

/// The owners of a client, and which opens and locks it has.
#[derive(Debug, Default)]
pub(super) struct Held {
    /// By [`Kind`].
    by_name: [HashMap<Arc<[u8]>, u32>; 2],
    pub(super) owners: HashMap<u32, Owner>,
    next_owner: u32,
    /// With the number of their owner. The opens themselves are in
    /// [`Opens`](super::opens::Opens).
    pub(super) opens: BTreeSet<(u32, Other)>,
    /// The open owners without an open, the one that is so for longest first.
    idle: VecDeque<u32>,
    /// How many owners have a step under way. The client is not removed
    /// meanwhile because its lease ended.
    pub(super) busy: u32,
    /// With the number of their owner. The locks themselves are in
    /// [`Locks`](super::locks::Locks).
    pub(super) locks: BTreeSet<(u32, Other)>,
    /// How many ranges all its locks have together.
    pub(super) ranges: u32,
    /// Its locks without a range, the one that is so for longest first.
    idle_locks: VecDeque<(u32, Other)>,
}

/// An owner of opens or of locks. Its numbers count the steps of all that it
/// has, see [`super::steps`].
#[derive(Debug)]
pub(super) struct Owner {
    kind: Kind,
    pub(super) name: Arc<[u8]>,
    /// Of its last step.
    pub(super) seqid: u32,
    /// How many opens or locks it has.
    holds: u32,
    pub(super) last: Last,
    /// It came by a log or a move and has made no step here yet. Steps that
    /// failed, and some others, are not in a log.
    pub(super) loose: bool,
    /// A step is under way.
    pub(super) busy: bool,
    /// No step of it has succeeded yet.
    pub(super) fresh: bool,
    /// Its last step that is known came again here and failed, see
    /// [`Step::again`].
    pub(super) again: bool,
}

impl Held {
    pub(super) fn find(&self, kind: Kind, name: &[u8]) -> Option<u32> {
        self.by_name[kind as usize].get(name).copied()
    }

    /// The number of the owner with this name, which may be new.
    pub(super) fn find_or_add(&mut self, kind: Kind, name: &[u8]) -> u32 {
        if let Some(no) = self.find(kind, name) {
            return no;
        }
        let no = loop {
            let no = self.next_owner;
            self.next_owner = no.wrapping_add(1);
            if !self.owners.contains_key(&no) {
                break no;
            }
        };
        let name: Arc<[u8]> = name.into();
        let owner = Owner {
            kind,
            name: Arc::clone(&name),
            seqid: 0,
            holds: 0,
            last: Last::Failed,
            loose: false,
            busy: false,
            fresh: true,
            again: false,
        };
        self.by_name[kind as usize].insert(name, no);
        self.owners.insert(no, owner);
        no
    }

    pub(super) fn owner(&self, no: u32) -> &Owner {
        &self.owners[&no]
    }

    pub(super) fn owner_mut(&mut self, no: u32) -> &mut Owner {
        self.owners.get_mut(&no).expect("a known owner")
    }

    /// Whether this owner has the open, or closed it with its last step.
    pub(super) fn has(&self, no: u32, other: Other) -> bool {
        let closed = |o: &Owner| o.closed() == Some(other);
        self.opens.contains(&(no, other)) || self.owners.get(&no).is_some_and(closed)
    }

    /// The last step of this owner. Returns the closed open whose CLOSE can no
    /// longer be repeated.
    pub(super) fn set_last(&mut self, no: u32, seqid: u32, last: Last) -> Option<Other> {
        let owner = self.owner_mut(no);
        let before = owner.closed();
        (owner.seqid, owner.last) = (seqid, last);
        before.filter(|_| owner.closed() != before)
    }

    /// What is known of this owner came by a log or a move.
    pub(super) fn came_from_elsewhere(&mut self, no: u32) {
        let owner = self.owner_mut(no);
        (owner.loose, owner.fresh, owner.again) = (true, false, false);
    }

    /// A client names a lock owner as a new one: its numbers begin with this
    /// step, whatever they were.
    pub(super) fn begin_again(&mut self, no: u32, seqid: u32, last: Last, loose: bool) {
        let owner = self.owner_mut(no);
        (owner.seqid, owner.last) = (seqid, last);
        (owner.loose, owner.fresh, owner.again) = (loose, false, false);
    }

    /// Forgets an open owner that no client was told anything about, and a lock
    /// owner without a lock. While a step of it runs it stays.
    pub(super) fn forget_unused(&mut self, no: u32) {
        let over = |o: &Owner| o.fresh || o.kind == Kind::Lock;
        let unused = |o: &Owner| over(o) && !o.busy && o.holds == 0;
        if self.owners.get(&no).is_some_and(unused) {
            self.forget_owner(no);
        }
    }

    fn forget_owner(&mut self, no: u32) -> Option<Owner> {
        let owner = self.owners.remove(&no)?;
        self.by_name[owner.kind as usize].remove(&owner.name);
        Some(owner)
    }

    /// The owner has a new open.
    pub(super) fn add(&mut self, no: u32, other: Other) {
        self.opens.insert((no, other));
        let owner = self.owner_mut(no);
        owner.holds += 1;
        if owner.holds == 1 {
            self.idle.retain(|idle| *idle != no);
        }
    }

    /// An open of the owner is gone. Returns the closed open of an owner that
    /// is forgotten for it.
    pub(super) fn remove(&mut self, no: u32, other: Other) -> Option<Other> {
        if !self.opens.remove(&(no, other)) {
            return None;
        }
        let owner = self.owner_mut(no);
        owner.holds -= 1;
        if owner.holds > 0 {
            return None;
        }
        if owner.fresh {
            self.forget_unused(no);
            return None;
        }
        self.idle.push_back(no);
        if self.idle.len() <= IDLE_OWNERS {
            return None;
        }
        let at_rest = |no: &u32| !self.owners[no].busy;
        let oldest = self.idle.iter().position(at_rest)?;
        let oldest = self.idle.remove(oldest)?;
        self.forget_owner(oldest)?.closed()
    }

    /// The locks of this owner.
    pub(super) fn locks_of(&self, no: u32) -> impl Iterator<Item = Other> + '_ {
        let locks = self.locks.range((no, [0; 12])..=(no, [0xff; 12]));
        locks.map(|(_, other)| *other)
    }

    /// The number of a lock owner that the client may release. None: it is not
    /// known. Not while a step of it runs, nor if one of its locks has a range.
    pub(super) fn unused_owner(&self, name: &[u8]) -> Result<Option<u32>, NfsError> {
        let Some(no) = self.find(Kind::Lock, name) else {
            return Ok(None);
        };
        let owner = self.owner(no);
        if owner.busy {
            return Err(NfsError::Status(NFS4ERR_DELAY));
        }
        let idle = self.idle_locks.iter().filter(|(of, _)| *of == no);
        if idle.count() < owner.holds as usize {
            return Err(NfsError::Status(NFS4ERR_LOCKS_HELD));
        }
        Ok(Some(no))
    }

    /// The owner has a new lock, which has no range yet.
    pub(super) fn hold_lock(&mut self, no: u32, other: Other) {
        self.locks.insert((no, other));
        self.idle_locks.push_back((no, other));
        self.owner_mut(no).holds += 1;
    }

    /// A lock of the owner has `after` ranges now.
    pub(super) fn count_ranges(&mut self, no: u32, other: Other, before: usize, after: usize) {
        self.ranges = self.ranges - before as u32 + after as u32;
        match (before, after) {
            (0, 1..) => self.end_idle(other),
            (1.., 0) => self.idle_locks.push_back((no, other)),
            _ => {}
        }
    }

    fn end_idle(&mut self, other: Other) {
        // One that was just used is near the end.
        let at = self.idle_locks.iter().rposition(|l| l.1 == other);
        at.and_then(|at| self.idle_locks.remove(at));
    }

    /// A lock of the owner that had this many ranges is gone, and with its last
    /// one the owner.
    pub(super) fn let_go(&mut self, no: u32, other: Other, ranges: usize) {
        if !self.locks.remove(&(no, other)) {
            return;
        }
        self.count_ranges(no, other, ranges, 0);
        self.end_idle(other);
        self.owner_mut(no).holds -= 1;
        self.forget_unused(no);
    }

    /// A lock without a range that goes, because there are too many.
    pub(super) fn oldest_idle_lock(&self) -> Option<Other> {
        if self.idle_locks.len() <= IDLE_LOCKS {
            return None;
        }
        let at_rest = |(no, _): &&(u32, Other)| !self.owner(*no).busy;
        self.idle_locks.iter().find(at_rest).map(|l| l.1)
    }
}

#[cfg(test)]
impl StateManager {
    /// What a client holds agrees with the tables of opens and locks. Returns how many
    /// opens it has, and how many closed ones are kept for a repetition.
    pub(super) fn check_held(&self, clientid: u64, held: &Held) -> (usize, usize) {
        let mut opens: HashMap<u32, u32> = HashMap::new();
        for (no, other) in &held.opens {
            let o = self.open_record_in(held, other).expect("no such open");
            let owner = held.find(Kind::Open, &o.owner);
            assert_eq!((o.clientid, owner), (clientid, Some(*no)));
            *opens.entry(*no).or_default() += 1;
        }
        let names: usize = held.by_name.iter().map(HashMap::len).sum();
        assert_eq!(names, held.owners.len());
        let (mut locks, mut ranges): (HashMap<u32, u32>, u32) = Default::default();
        let mut no_range = Vec::new();
        for (no, other) in &held.locks {
            assert_eq!(self.locks.owner_in(held, other), Some(*no), "no such lock");
            let records = self.lock_records(held, *other);
            let of = (
                records[0].clientid,
                held.find(Kind::Lock, &records[0].owner),
            );
            assert_eq!(of, (clientid, Some(*no)));
            *locks.entry(*no).or_default() += 1;
            match records[0].length {
                0 => no_range.push((*no, *other)),
                _ => ranges += records.len() as u32,
            }
        }
        assert_eq!(held.ranges, ranges);
        let mut idle: Vec<_> = held.idle_locks.iter().copied().collect();
        idle.sort_unstable();
        assert_eq!(idle, no_range);
        assert!(held.idle.len() <= IDLE_OWNERS);
        for (no, owner) in &held.owners {
            assert_eq!(held.find(owner.kind, &owner.name), Some(*no));
            let of_kind = [&opens, &locks][owner.kind as usize];
            assert_eq!(of_kind.get(no).copied().unwrap_or(0), owner.holds);
            if owner.kind == Kind::Lock {
                assert!(owner.busy || owner.holds > 0);
                continue;
            }
            let idle = held.idle.iter().filter(|idle| *idle == no).count();
            assert_eq!(idle, (owner.holds == 0 && !owner.fresh) as usize);
            assert!(!owner.fresh || owner.busy || owner.holds > 0);
        }
        let busy = held.owners.values().filter(|o| o.busy).count();
        assert_eq!(held.busy as usize, busy);
        let closed = held.owners.values().filter_map(Owner::closed);
        (held.opens.len(), closed.count())
    }
}

impl Owner {
    /// The open that it closed with its last step.
    fn closed(&self) -> Option<Other> {
        match self.last {
            Last::Close(other) => Some(other),
            _ => None,
        }
    }
}

/// What a SETCLIENTID asked for, until the client confirms it.
#[derive(Debug)]
pub(super) struct Pending {
    /// That of the confirmed client if it is the same start of it, else new.
    pub(super) clientid: u64,
    pub(super) verifier: [u8; 8],
    /// Random: only who got the reply can confirm.
    confirm: [u8; 8],
    principal: u32,
    expires: Instant,
}

/// All records of one client name.
#[derive(Debug, Default)]
pub(super) struct Known {
    /// Confirmed. SETCLIENTID finds the first. The others were imported, and
    /// only the first can have a principal.
    pub(super) clients: Vec<u64>,
    pub(super) pending: Option<Pending>,
}

/// The clients by name. A name without a record is not in here.
#[derive(Debug, Default)]
pub(super) struct Names {
    pub(super) by_name: HashMap<Vec<u8>, Known>,
    /// Client ID of each pending record -> name.
    pub(super) pending: HashMap<u64, Vec<u8>>,
    /// The confirmed clients by verifier, whether they came by a move, and ID.
    by_start: BTreeSet<([u8; 8], bool, u64)>,
}

impl Names {
    /// Enters a confirmed client. Not with a verifier that says nothing: all
    /// bits the same.
    pub(super) fn add_start(&mut self, verifier: &[u8; 8], moved: bool, clientid: u64) {
        self.by_start.remove(&(*verifier, !moved, clientid));
        if ![[0; 8], [0xff; 8]].contains(verifier) {
            self.by_start.insert((*verifier, moved, clientid));
        }
    }

    /// The clients with this verifier that came by a move, or those that did not.
    fn with_start(&self, verifier: &[u8; 8], moved: bool) -> impl Iterator<Item = u64> + '_ {
        let of = |id| (*verifier, moved, id);
        let found = self.by_start.range(of(0)..=of(u64::MAX));
        found.map(|(.., id)| *id)
    }

    /// One of them.
    pub(super) fn same_start(&self, verifier: &[u8; 8], moved: bool) -> Option<u64> {
        self.with_start(verifier, moved).next()
    }

    #[cfg(test)]
    pub(super) fn has_start(&self, verifier: &[u8; 8], moved: bool, clientid: u64) -> bool {
        self.by_start.contains(&(*verifier, moved, clientid))
    }

    #[cfg(test)]
    pub(super) fn starts(&self) -> usize {
        self.by_start.len()
    }

    /// Replaces the pending record of `name`.
    pub(super) fn set_pending(&mut self, name: Vec<u8>, new: Pending) {
        let known = self.by_name.entry(name.clone()).or_default();
        if let Some(old) = known.pending.take() {
            self.pending.remove(&old.clientid);
        }
        self.pending.insert(new.clientid, name);
        known.pending = Some(new);
    }

    pub(super) fn pending(&self, clientid: u64) -> Option<&Pending> {
        let known = self.by_name.get(self.pending.get(&clientid)?)?;
        known.pending.as_ref()
    }

    /// Takes the pending record with this client ID out, with its name.
    pub(super) fn take_pending(&mut self, clientid: u64) -> Option<(Vec<u8>, Pending)> {
        let name = self.pending.remove(&clientid)?;
        let pending = self.by_name.get_mut(&name)?.pending.take()?;
        self.drop_unused(&name);
        Some((name, pending))
    }

    /// A confirmed client is gone. A pending record with its ID goes along:
    /// confirmed later, it would bring back an ID that was EXPIRED.
    pub(super) fn remove_client(&mut self, clientid: u64, name: &[u8], verifier: [u8; 8]) {
        for moved in [false, true] {
            self.by_start.remove(&(verifier, moved, clientid));
        }
        if let Some(known) = self.by_name.get_mut(name) {
            known.clients.retain(|id| *id != clientid);
        }
        self.take_pending(clientid);
        self.drop_unused(name);
    }

    pub(super) fn drop_unused(&mut self, name: &[u8]) {
        let known = self.by_name.get(name);
        if known.is_some_and(|k| k.clients.is_empty() && k.pending.is_none()) {
            self.by_name.remove(name);
        }
    }

    /// Names with nothing but a pending record.
    pub(super) fn unconfirmed(&self) -> usize {
        let new = |name: &&Vec<u8>| self.by_name[*name].clients.is_empty();
        self.pending.values().filter(new).count()
    }
}

/// Number of state buckets. Must be a power of two.
pub(super) const NUM_BUCKETS: usize = 64;

/// The clients whose IDs hash to this bucket. Whoever has it locked can rely
/// on their opens and locks: they change only with this lock held.
pub(super) struct Bucket {
    pub(super) clients: HashMap<u64, ClientRecord>,
}

impl Bucket {
    pub(super) fn new() -> Self {
        Bucket {
            clients: HashMap::new(),
        }
    }
}

impl StateManager {
    /// Remove a client and all its state (helper for apply).
    pub(super) fn remove_client(&self, clientid: u64) {
        let mut names = self.names.lock().unwrap();
        let mut b = self.bucket(clientid);
        let held = Self::take_out(&mut names, &mut b, clientid);
        drop((b, names));
        self.sweep(clientid, held);
    }

    /// Removes a confirmed client from `names` and from `b`, its bucket. From
    /// here on nothing that it holds counts. Its opens and locks are still in the
    /// tables, and the caller takes them out with [`Self::sweep`] when it has
    /// released both mutexes: there may be a million.
    pub(super) fn take_out(names: &mut Names, b: &mut Bucket, clientid: u64) -> Held {
        let Some(c) = b.clients.remove(&clientid) else {
            return Held::default();
        };
        names.remove_client(clientid, &c.name, c.verifier);
        c.held
    }

    /// Takes what a client held out of the tables of opens and locks. An OPEN or
    /// LOCK that one of them is in the way of may take it out first, see
    /// `give_way` and `lock_gives_way`.
    pub(super) fn sweep(&self, clientid: u64, held: Held) {
        let opens = held.opens.iter().map(|(_, other)| *other);
        debug_assert_eq!(
            held.busy as usize,
            held.owners.values().filter(|o| o.busy).count()
        );
        let closed = held.owners.values().filter_map(Owner::closed);
        for other in opens.chain(closed) {
            let b = self.bucket(clientid);
            // It may have come back with the same IDs, by a move or a log.
            let client = b.clients.get(&clientid);
            if client.is_none_or(|c| self.opens.named_in(&c.held, &other).is_none()) {
                self.opens.forget(&other);
            }
        }
        for (_, other) in &held.locks {
            let b = self.bucket(clientid);
            let client = b.clients.get(&clientid);
            if client.is_none_or(|c| !self.locks.is_in(&c.held, other)) {
                self.locks.forget(other);
            }
        }
    }

    pub(super) fn has_state(b: &Bucket, clientid: u64) -> bool {
        let some = |c: &ClientRecord| !c.held.opens.is_empty() || !c.held.locks.is_empty();
        b.clients.get(&clientid).is_some_and(some)
    }

    /// The lease of a confirmed client. Called without a bucket locked.
    pub(super) fn lease_of(&self, clientid: u64) -> Option<Arc<Lease>> {
        let b = self.bucket(clientid);
        b.clients.get(&clientid).map(|c| Arc::clone(&c.lease))
    }

    /// This client ID, and those that came by a move and share its lease, see
    /// [`Lease`]. None: no confirmed client has it. Called without any lock.
    pub(super) fn ids_of(&self, clientid: u64) -> Option<Vec<u64>> {
        let names = self.names.lock().unwrap();
        let (verifier, lease) = {
            let b = self.bucket(clientid);
            let c = b.clients.get(&clientid)?;
            (c.verifier, Arc::clone(&c.lease))
        };
        let shares = |id: &u64| self.lease_of(*id).is_some_and(|l| Arc::ptr_eq(&l, &lease));
        let moved = names.with_start(&verifier, true);
        let mut ids = vec![clientid];
        ids.extend(moved.filter(|id| *id != clientid && shares(id)));
        Some(ids)
    }

    /// Whether this is a confirmed client here.
    pub fn knows(&self, clientid: u64) -> bool {
        self.bucket(clientid).clients.contains_key(&clientid)
    }

    pub(super) fn bucket(&self, clientid: u64) -> MutexGuard<'_, Bucket> {
        self.buckets[Self::bucket_idx(clientid)].lock().unwrap()
    }

    /// A panic while the state was changed: everybody else who needs it gets
    /// one too. Not in a drop, where it would end the process.
    pub(super) fn is_broken(&self) -> bool {
        std::thread::panicking() && self.buckets.iter().any(Mutex::is_poisoned)
    }

    /// Bucket index for a clientid. The low 32 bits are counted up, so the
    /// low 6 bits distribute uniformly.
    #[inline]
    pub(super) fn bucket_idx(clientid: u64) -> usize {
        (clientid as usize) & (NUM_BUCKETS - 1)
    }

    /// Reap expired clients across all buckets. (Primarily for tests; the
    /// per-op paths reap lazily per bucket.)
    pub fn reap_expired(&self) {
        self.reap_all();
    }

    /// Reap expired clients in one bucket (and their opens/locks). Returns
    /// whether there were any. Called with no lock held.
    pub(super) fn reap_bucket(&self, idx: usize) -> bool {
        // Nearly always nobody has expired: the lock of all names is not
        // needed to see that.
        if self.expired(&self.buckets[idx].lock().unwrap()).is_empty() {
            return false;
        }
        let mut names = self.names.lock().unwrap();
        let mut b = self.buckets[idx].lock().unwrap();
        let expired = self.expired(&b);
        let mut gone = Vec::with_capacity(expired.len());
        for &clientid in &expired {
            gone.push((clientid, Self::take_out(&mut names, &mut b, clientid)));
            // Nobody waits for this record: lost in a crash, the client is
            // back until its lease ends again. What others get because it is
            // gone is in later records.
            let _ = self.log_append(StateLogRecord::ClientExpired { clientid });
        }
        drop((b, names));
        for (clientid, held) in gone {
            self.sweep(clientid, held);
        }
        !expired.is_empty()
    }

    fn expired(&self, b: &Bucket) -> Vec<u64> {
        let now = Instant::now();
        let is_over = |c: &ClientRecord| {
            let gone = |end| self.health.lease_end(end, now, self.lease()) < now;
            c.held.busy == 0 && c.lease.over(now).is_some_and(gone)
        };
        let over = b.clients.iter().filter(|(_, c)| is_over(c));
        over.map(|(id, _)| *id).collect()
    }

    /// Reap expired clients across all buckets, and the registrations that
    /// nobody confirmed for a lease. SETCLIENTID must not find either.
    pub(super) fn reap_all(&self) {
        for idx in 0..NUM_BUCKETS {
            self.reap_bucket(idx);
        }
        let mut names = self.names.lock().unwrap();
        let now = Instant::now();
        let is_over = |id: &u64| names.pending(*id).is_some_and(|p| p.expires < now);
        let over: Vec<u64> = names.pending.keys().copied().filter(is_over).collect();
        for id in over {
            names.take_pending(id);
        }
    }

    /// The client is known and confirmed. Like RENEW, a request that names
    /// it renews its lease, also late.
    pub(super) fn check_client(&self, clientid: u64) -> Result<(), NfsError> {
        self.renew(clientid).map_err(NfsError::Status)
    }

    /// The client is still known when something is stored for it. Nobody
    /// would ever remove what is stored for one that was reaped meanwhile.
    pub(super) fn still_known(
        bucket: &mut Bucket,
        clientid: u64,
    ) -> Result<&mut ClientRecord, NfsError> {
        let client = bucket.clients.get_mut(&clientid);
        client.ok_or(NfsError::Status(NFS4ERR_EXPIRED))
    }

    /// SETCLIENTID (RFC 7530 §16.33.5) by user `principal`: returns the client
    /// ID and the verifier for the CONFIRM. Until that comes, nothing changes
    /// for a confirmed client of this name.
    ///
    /// At the admission-control cap, a NEW name gets `Err(NFS4ERR_DELAY)`; a
    /// known client may always come back. `Err(NFS4ERR_CLID_INUSE)`: the name
    /// belongs to another user, who has files open.
    pub fn setclientid(
        &self,
        verifier: [u8; 8],
        name: Vec<u8>,
        principal: u32,
    ) -> Result<(u64, [u8; 8]), u32> {
        self.reap_all();
        let mut names = self.names.lock().unwrap();
        let mut same = None;
        match names.by_name.get(&name).map(|known| known.clients.first()) {
            Some(Some(&id)) => {
                let b = self.bucket(id);
                let c = &b.clients[&id];
                if !c.is_of_another(principal) {
                    // The same start of the client: it keeps its ID. After a
                    // new start it gets another, so that what the earlier one
                    // still sends cannot be taken for its own.
                    same = (c.verifier == verifier).then_some(id);
                } else if Self::has_state(&b, id) {
                    return Err(NFS4ERR_CLID_INUSE);
                }
            }
            Some(None) => {}
            None => {
                let max = self.max_clients();
                if max > 0 && self.count(&names) >= max {
                    return Err(NFS4ERR_DELAY);
                }
            }
        }
        let clientid = same.unwrap_or_else(|| self.new_clientid(&names));
        let confirm = random().to_ne_bytes();
        let pending = Pending {
            clientid,
            verifier,
            confirm,
            principal,
            expires: Instant::now() + self.lease(),
        };
        names.set_pending(name, pending);
        Ok((clientid, confirm))
    }

    pub(super) fn new_clientid(&self, names: &Names) -> u64 {
        loop {
            let id = ((self.boot_gen as u64) << 32) | self.client_seq.take() as u64;
            let b = self.bucket(id);
            if !b.clients.contains_key(&id) && names.pending(id).is_none() {
                return id;
            }
        }
    }

    /// SETCLIENTID_CONFIRM (RFC 7530 §16.34.5) with the verifier that
    /// SETCLIENTID returned. Here, and nowhere else, a client that started
    /// again loses what its earlier start held.
    pub fn confirm(&self, clientid: u64, confirm: [u8; 8], principal: u32) -> Result<(), u32> {
        let mut names = self.names.lock().unwrap();
        match names.pending(clientid) {
            Some(p) if p.confirm == confirm => {
                if p.principal != principal {
                    return Err(NFS4ERR_CLID_INUSE);
                }
            }
            _ => {
                // The repetition of one that worked.
                let mut b = self.bucket(clientid);
                let c = b.clients.get_mut(&clientid);
                let c = c.filter(|c| c.confirm == Some(confirm));
                let c = c.ok_or(NFS4ERR_STALE_CLIENTID)?;
                if c.is_of_another(principal) {
                    return Err(NFS4ERR_CLID_INUSE);
                }
                c.lease.renew(self.lease());
                drop((b, names));
                self.logged_so_far().wait();
                return Ok(());
            }
        }
        let (name, pending) = names.take_pending(clientid).expect("found above");
        let verifier = pending.verifier;
        let clients = match names.by_name.get(&name) {
            Some(known) => known.clients.clone(),
            None => Vec::new(),
        };
        let mut removed = Vec::new();
        if !clients.contains(&clientid) {
            for id in clients {
                let mut b = self.bucket(id);
                let c = &b.clients[&id];
                let of_another = c.is_of_another(principal);
                // Only the first can be: nothing was removed yet.
                if of_another && Self::has_state(&b, id) {
                    return Err(NFS4ERR_CLID_INUSE);
                }
                if of_another || c.verifier != verifier {
                    removed.push((id, Self::take_out(&mut names, &mut b, id)));
                    // The record of the new client comes later in the log.
                    let _ = self.log_append(StateLogRecord::ClientExpired { clientid: id });
                }
            }
            let known = names.by_name.entry(name.clone()).or_default();
            known.clients.insert(0, clientid);
        }
        // What it has open may have come here before itself.
        let other = names.same_start(&verifier, true);
        let other = other.and_then(|id| self.lease_of(id));
        names.add_start(&verifier, false, clientid);
        let mut b = self.bucket(clientid);
        // The same start of the client keeps what it holds.
        let (lease, held) = match b.clients.remove(&clientid) {
            Some(known) => {
                known.lease.renew(self.lease());
                (known.lease, known.held)
            }
            None => {
                let lease = other.unwrap_or_else(|| Lease::new(self.lease()));
                lease.renew(self.lease());
                (lease, Held::default())
            }
        };
        let client = ClientRecord {
            verifier,
            name: name.clone(),
            confirm: Some(confirm),
            principal: Some(principal),
            lease,
            held,
        };
        b.clients.insert(clientid, client);
        let logged = self.log_append(StateLogRecord::ClientConfirmed {
            clientid,
            verifier,
            name,
        });
        drop((b, names));
        for (id, held) in removed {
            self.sweep(id, held);
        }
        logged.wait();
        Ok(())
    }

    /// RENEW: renew the lease of a confirmed client.
    ///
    /// Also when the lease is over: as long as the client is known, nobody
    /// else got its locks from this server. Its RENEW may have waited behind
    /// slow commits on the same connection.
    pub fn renew(&self, clientid: u64) -> Result<(), u32> {
        let idx = Self::bucket_idx(clientid);
        let known = {
            let b = self.buckets[idx].lock().unwrap();
            let client = b.clients.get(&clientid);
            client.map(|c| c.lease.renew(self.lease())).is_some()
        };
        self.reap_bucket(idx); // the others in it
        if known {
            Ok(())
        } else {
            Err(self.missing_client(clientid))
        }
    }

    /// The client that this state ID belongs to sent a request (RFC 7530 §9.5):
    /// its lease is renewed now and when the result is dropped, and does not end
    /// between. None for a special state ID, and for one that nobody here has.
    /// Unlike RENEW it removes nobody: that looks at other clients too.
    pub fn use_state(&self, stateid: &StateId) -> Option<InUse> {
        if is_special(stateid) {
            return None;
        }
        let other = &stateid.other;
        let of_lock = || self.locks.client_of(other);
        self.use_client(self.opens.client_of(other).or_else(of_lock)?)
    }

    /// The same for a client ID.
    pub fn use_client(&self, clientid: u64) -> Option<InUse> {
        let b = self.bucket(clientid);
        Some(
            b.clients
                .get(&clientid)?
                .lease
                .begin(clientid, self.lease()),
        )
    }

    /// For tests: how many requests of this client run or wait.
    #[doc(hidden)]
    pub fn uses_of(&self, clientid: u64) -> u32 {
        let b = self.bucket(clientid);
        let uses = |c: &ClientRecord| c.lease.0.lock().unwrap().uses;
        b.clients.get(&clientid).map_or(0, uses)
    }

    /// For tests: the lease of this client is over now.
    #[doc(hidden)]
    pub fn end_lease(&self, clientid: u64) {
        let b = self.bucket(clientid);
        let mut term = b.clients[&clientid].lease.0.lock().unwrap();
        term.end = Instant::now() - Duration::from_secs(1);
    }

    /// Check if a client has any state (for testing).
    pub fn client_has_state(&self, clientid: u64) -> bool {
        let b = self.bucket(clientid);
        Self::has_state(&b, clientid)
    }

    /// Number of clients, also those that only asked for an ID so far (for
    /// tests/metrics).
    pub fn client_count(&self) -> usize {
        self.count(&self.names.lock().unwrap())
    }

    pub(super) fn count(&self, names: &Names) -> usize {
        let clients = |b: &Mutex<Bucket>| b.lock().unwrap().clients.len();
        self.buckets.iter().map(clients).sum::<usize>() + names.unconfirmed()
    }

    /// Set the admission-control cap (§4.1 step 5). 0 = unlimited.
    pub fn set_max_clients(&self, max: usize) {
        self.max_clients
            .store(max, std::sync::atomic::Ordering::Relaxed);
    }

    /// The admission-control cap (0 = unlimited).
    pub fn max_clients(&self) -> usize {
        self.max_clients.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// True if the server is at its client cap (admission control).
    pub fn at_client_cap(&self) -> bool {
        let max = self.max_clients();
        max > 0 && self.client_count() >= max
    }
}
