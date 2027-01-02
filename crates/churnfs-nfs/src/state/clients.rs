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
    pub lease_expiry: Instant,
    pub(super) held: Held,
}

impl ClientRecord {
    pub(super) fn is_of_another(&self, principal: u32) -> bool {
        self.principal.is_some_and(|p| p != principal)
    }
}

/// How many owners without an open a client keeps: the next step of one is
/// then told from a repetition of its last one.
const IDLE_OWNERS: usize = 128;

/// The open owners of a client, and which opens and locks it has.
#[derive(Debug, Default)]
pub(super) struct Held {
    by_name: HashMap<Arc<[u8]>, u32>,
    pub(super) owners: HashMap<u32, Owner>,
    next_owner: u32,
    /// With the number of their owner. The opens themselves are in
    /// [`Opens`](super::opens::Opens).
    pub(super) opens: BTreeSet<(u32, Other)>,
    /// The owners without an open, the one that is so for longest first.
    idle: VecDeque<u32>,
    /// How many owners have a step under way. The client is not removed
    /// meanwhile because its lease ended.
    pub(super) busy: u32,
    /// The lock owners that have a lock.
    pub(super) locks: HashMap<Arc<[u8]>, LockOwner>,
}

#[derive(Debug, Default)]
pub(super) struct LockOwner {
    /// Of its last step, whatever file that was for.
    pub(super) seqid: u32,
    /// The files where it has a lock. The locks themselves are in
    /// [`Locks`](super::locks::Locks).
    pub(super) files: HashMap<FileKey, Other>,
}

/// An open owner. Its numbers count the steps of all its opens, see
/// [`super::steps`].
#[derive(Debug)]
pub(super) struct Owner {
    pub(super) name: Arc<[u8]>,
    /// Of its last step.
    pub(super) seqid: u32,
    opens: u32,
    pub(super) last: Last,
    /// It came by a log or a move and has made no step here yet. Steps that
    /// failed, and some others, are not in a log.
    pub(super) loose: bool,
    /// A step is under way.
    pub(super) busy: bool,
    /// No step of it has succeeded yet.
    pub(super) fresh: bool,
}

impl Held {
    pub(super) fn find(&self, name: &[u8]) -> Option<u32> {
        self.by_name.get(name).copied()
    }

    /// The number of the owner with this name, which may be new.
    pub(super) fn find_or_add(&mut self, name: &[u8]) -> u32 {
        if let Some(no) = self.find(name) {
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
            name: Arc::clone(&name),
            seqid: 0,
            opens: 0,
            last: Last::Failed,
            loose: false,
            busy: false,
            fresh: true,
        };
        self.by_name.insert(name, no);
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
        (owner.loose, owner.fresh) = (true, false);
    }

    /// Forgets an owner that no client was told anything about.
    pub(super) fn forget_unused(&mut self, no: u32) {
        let unused = |o: &Owner| o.fresh && !o.busy && o.opens == 0;
        if self.owners.get(&no).is_some_and(unused) {
            self.forget_owner(no);
        }
    }

    fn forget_owner(&mut self, no: u32) -> Option<Owner> {
        let owner = self.owners.remove(&no)?;
        self.by_name.remove(&owner.name);
        Some(owner)
    }

    /// The owner has a new open.
    pub(super) fn add(&mut self, no: u32, other: Other) {
        self.opens.insert((no, other));
        let owner = self.owner_mut(no);
        owner.opens += 1;
        if owner.opens == 1 {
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
        owner.opens -= 1;
        if owner.opens > 0 {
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

    /// The lock of this lock owner in this file.
    pub(super) fn lock_id(&self, owner: &[u8], file: &FileKey) -> Option<Other> {
        self.locks.get(owner)?.files.get(file).copied()
    }

    /// A step of a lock owner, which may be new, after which it has this lock.
    /// Returns its name.
    pub(super) fn add_lock(
        &mut self,
        owner: &[u8],
        seqid: u32,
        file: FileKey,
        other: Other,
    ) -> Arc<[u8]> {
        let name = match self.locks.get_key_value(owner) {
            Some((name, _)) => Arc::clone(name),
            None => owner.into(),
        };
        let owner = self.locks.entry(Arc::clone(&name)).or_default();
        owner.seqid = seqid;
        owner.files.insert(file, other);
        name
    }

    /// A step of a lock owner, after which it has no lock in the file `gone`.
    pub(super) fn end_lock_step(&mut self, owner: &[u8], seqid: u32, gone: Option<FileKey>) {
        let at = self.locks.get_mut(owner).expect("it has a lock");
        at.seqid = seqid;
        if let Some(file) = gone {
            at.files.remove(&file);
        }
        if at.files.is_empty() {
            self.locks.remove(owner);
        }
    }

    /// All locks, with their files.
    pub(super) fn all_locks(&self) -> impl Iterator<Item = (&FileKey, &Other)> {
        self.locks.values().flat_map(|owner| &owner.files)
    }
}

#[cfg(test)]
impl StateManager {
    /// What a client holds agrees with the tables of opens. Returns how many
    /// opens it has, and how many closed ones are kept for a repetition.
    pub(super) fn check_held(&self, clientid: u64, held: &Held) -> (usize, usize) {
        let mut opens: HashMap<u32, u32> = HashMap::new();
        for (no, other) in &held.opens {
            let o = self.open_record_in(held, other).expect("no such open");
            assert_eq!((o.clientid, held.find(&o.owner)), (clientid, Some(*no)));
            *opens.entry(*no).or_default() += 1;
        }
        assert_eq!(held.by_name.len(), held.owners.len());
        assert!(held.idle.len() <= IDLE_OWNERS);
        for (no, owner) in &held.owners {
            assert_eq!(held.find(&owner.name), Some(*no));
            assert_eq!(opens.get(no).copied().unwrap_or(0), owner.opens);
            let idle = held.idle.iter().filter(|idle| *idle == no).count();
            assert_eq!(idle, (owner.opens == 0 && !owner.fresh) as usize);
            assert!(!owner.fresh || owner.busy || owner.opens > 0);
        }
        let busy = held.owners.values().filter(|o| o.busy).count();
        assert_eq!(held.busy as usize, busy);
        let closed = held.owners.values().filter_map(Owner::closed);
        for (file, other) in held.all_locks() {
            assert!(self.locks.is_in(held, other), "no such lock");
            let records = self.lock_records(held, *file, *other);
            assert!(!records.is_empty() && records[0].clientid == clientid);
        }
        assert!(held.locks.values().all(|owner| !owner.files.is_empty()));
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
}

impl Names {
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
    pub(super) fn remove_client(&mut self, clientid: u64, name: &[u8]) {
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
        names.remove_client(clientid, &c.name);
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
        for (_, other) in held.all_locks() {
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
            c.held.busy == 0
                && c.lease_expiry < now
                && self.health.lease_end(c.lease_expiry, now, self.lease()) < now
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

    pub(super) fn renew_lease_in(&self, bucket: &mut Bucket, clientid: u64) {
        if let Some(c) = bucket.clients.get_mut(&clientid) {
            c.lease_expiry = Instant::now() + self.lease();
        }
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
        let lease_expiry = Instant::now() + self.lease();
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
                c.lease_expiry = lease_expiry;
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
        let mut b = self.bucket(clientid);
        // The same start of the client keeps what it holds.
        let known = b.clients.remove(&clientid);
        let client = ClientRecord {
            verifier,
            name: name.clone(),
            confirm: Some(confirm),
            principal: Some(principal),
            lease_expiry,
            held: known.map(|c| c.held).unwrap_or_default(),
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
            let mut b = self.buckets[idx].lock().unwrap();
            self.renew_lease_in(&mut b, clientid);
            b.clients.contains_key(&clientid)
        };
        self.reap_bucket(idx); // the others in it
        if known {
            Ok(())
        } else {
            Err(self.missing_client(clientid))
        }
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
