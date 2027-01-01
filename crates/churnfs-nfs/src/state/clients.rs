//! Clients: SETCLIENTID and its CONFIRM, leases and their end.

use super::*;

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
}

impl ClientRecord {
    pub(super) fn is_of_another(&self, principal: u32) -> bool {
        self.principal.is_some_and(|p| p != principal)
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

/// Number of state buckets. Must be a power of two. Every per-client map
/// is keyed (in part) by clientid, so any operation on a single client's
/// state touches exactly one bucket and needs only that bucket's lock.
pub(super) const NUM_BUCKETS: usize = 64;

/// Per-bucket state: all client/open/lock records for the clientids that
/// hash to this bucket.
pub(super) struct Bucket {
    pub(super) clients: HashMap<u64, ClientRecord>,
    pub(super) opens: HashMap<(u64, Vec<u8>), OpenRecord>,
    pub(super) locks: HashMap<(u64, Vec<u8>), LockRecord>,
}

impl Bucket {
    pub(super) fn new() -> Self {
        Bucket {
            clients: HashMap::new(),
            opens: HashMap::new(),
            locks: HashMap::new(),
        }
    }
}

impl StateManager {
    /// Remove a client and all its state (helper for apply).
    pub(super) fn remove_client(&self, clientid: u64) {
        let idx = Self::bucket_idx(clientid);
        let mut names = self.names.lock().unwrap();
        let mut b = self.buckets[idx].lock().unwrap();
        Self::forget(&mut names, &mut b, clientid);
    }

    /// Removes a confirmed client with all it holds from `names` and from `b`,
    /// its bucket.
    pub(super) fn forget(names: &mut Names, b: &mut Bucket, clientid: u64) {
        Self::drop_state(b, clientid);
        if let Some(c) = b.clients.remove(&clientid) {
            names.remove_client(clientid, &c.name);
        }
    }

    pub(super) fn has_state(b: &Bucket, clientid: u64) -> bool {
        b.opens.keys().any(|(cid, _)| *cid == clientid)
            || b.locks.keys().any(|(cid, _)| *cid == clientid)
    }

    pub(super) fn drop_state(b: &mut Bucket, clientid: u64) {
        b.opens.retain(|(cid, _), _| *cid != clientid);
        b.locks.retain(|(cid, _), _| *cid != clientid);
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
    /// whether there were any. Lock ordering: names -> bucket.
    pub(super) fn reap_bucket(&self, idx: usize) -> bool {
        let mut names = self.names.lock().unwrap();
        let mut b = self.buckets[idx].lock().unwrap();
        let now = Instant::now();
        let expired: Vec<u64> = b
            .clients
            .iter()
            .filter(|(_, c)| {
                c.lease_expiry < now
                    && self.health.lease_end(c.lease_expiry, now, self.lease()) < now
            })
            .map(|(id, _)| *id)
            .collect();
        for id in &expired {
            Self::forget(&mut names, &mut b, *id);
        }
        // Log expiries after releasing bucket/names locks.
        drop(b);
        drop(names);
        let any = !expired.is_empty();
        for id in expired {
            self.log_append(StateLogRecord::ClientExpired { clientid: id });
        }
        any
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
    pub(super) fn still_known(bucket: &Bucket, clientid: u64) -> Result<(), NfsError> {
        match bucket.clients.contains_key(&clientid) {
            true => Ok(()),
            false => Err(NfsError::Status(NFS4ERR_EXPIRED)),
        }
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
                let b = self.buckets[Self::bucket_idx(id)].lock().unwrap();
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
            let b = self.buckets[Self::bucket_idx(id)].lock().unwrap();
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
                let mut b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
                let c = b.clients.get_mut(&clientid);
                let c = c.filter(|c| c.confirm == Some(confirm));
                let c = c.ok_or(NFS4ERR_STALE_CLIENTID)?;
                if c.is_of_another(principal) {
                    return Err(NFS4ERR_CLID_INUSE);
                }
                c.lease_expiry = lease_expiry;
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
                let mut b = self.buckets[Self::bucket_idx(id)].lock().unwrap();
                let c = &b.clients[&id];
                let of_another = c.is_of_another(principal);
                // Only the first can be: nothing was removed yet.
                if of_another && Self::has_state(&b, id) {
                    return Err(NFS4ERR_CLID_INUSE);
                }
                if of_another || c.verifier != verifier {
                    Self::forget(&mut names, &mut b, id);
                    removed.push(id);
                }
            }
            let known = names.by_name.entry(name.clone()).or_default();
            known.clients.insert(0, clientid);
        }
        let client = ClientRecord {
            verifier,
            name: name.clone(),
            confirm: Some(confirm),
            principal: Some(principal),
            lease_expiry,
        };
        let mut b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
        b.clients.insert(clientid, client);
        drop(b);
        drop(names);
        for clientid in removed {
            self.log_append(StateLogRecord::ClientExpired { clientid });
        }
        self.log_append(StateLogRecord::ClientConfirmed {
            clientid,
            verifier,
            name,
        });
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
        let b = self.buckets[Self::bucket_idx(clientid)].lock().unwrap();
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
