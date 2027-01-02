//! Replies that wait. A reply to a change is sent once the change is durable,
//! if the client asked for that, and once the node knows that it still has the
//! volume. Until then the connection takes the next request, and the
//! [`Settler`] keeps the finished reply. docs/architecture.md has the rules
//! ("Replies that wait").

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use churnfs_core::engine::TxgCoord;
use churnfs_core::health::{Hold, StoreHealth};
use churnfs_core::txg::Synced;

use super::conn::encode_reply;
use super::lock_recover;
use super::outbox::{Outbox, Place};
use crate::drc::Claim;
use crate::metrics::Metrics;
use crate::nfs4::{OpResult, NFS4ERR_DELAY, NFS4ERR_IO, NFS4_OK};
use crate::slot::VolumeSlot;
use crate::state::{InUse, Opened, StateManager};

/// How often a wait looks whether it still has a purpose.
const SLICE: Duration = Duration::from_secs(1);
/// How often it looks whether the node knows again that it has the volume.
const OWNER_SLICE: Duration = Duration::from_millis(100);

/// An operation whose data is in the `Fs` and that is good once it is durable.
/// Or several changes of names and attributes, one after the other.
pub(super) struct Ticket {
    pub(super) slot: Arc<VolumeSlot>,
    /// The coordinator of the `Fs` that has the data.
    pub(super) coord: Arc<TxgCoord>,
    pub(super) id: u64,
    /// The log of this node may answer instead of the commit, once it has this
    /// change.
    pub(super) log: Option<u64>,
    /// Nothing in the compound had changed before this operation, and no
    /// other one has joined it.
    pub(super) only: bool,
    /// Of `Session::sync_names`: another such operation may join it.
    pub(super) names: bool,
    /// What OPENs in it did. If the commit fails for good, no client is told
    /// of that.
    pub(super) opened: Vec<(Arc<StateManager>, Opened)>,
    /// Its number, its place in the results, and when it began: of the first
    /// one, if others joined it. Not known to the operation itself, see
    /// `Session::run_each`.
    pub(super) opnum: u32,
    pub(super) at: usize,
    pub(super) start: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Fate {
    Durable,
    /// It is on the disk of this node, and the next start here would find it.
    /// Another node that takes the volume over might not, so the reply is good
    /// only while the volume is ours.
    Logged,
    Open,
    /// It does not become durable here, and the operation has this error.
    Lost(u32),
}

impl Ticket {
    pub(super) fn fate(&self) -> Fate {
        // First: what was committed before the volume went away is durable.
        let gone = self.slot.gone();
        match self.coord.wait_for(self.id, Duration::ZERO) {
            Synced::Yes => Fate::Durable,
            // Another node has the volume, or will soon: it has another write
            // verifier, so the client sends its data again.
            _ if gone => Fate::Lost(NFS4ERR_DELAY),
            // No owner of the volume would repeat what the log has.
            Synced::Closed(_) => Fate::Lost(NFS4ERR_IO),
            _ if self.is_logged() && self.slot.log_confirms() => Fate::Logged,
            Synced::NotYet => Fate::Open,
            // The background thread hit a persistent error (disk failure):
            // report it, don't hang.
            Synced::Failed(_) => Fate::Lost(NFS4ERR_IO),
        }
    }

    fn is_logged(&self) -> bool {
        self.log.is_some_and(|seq| self.coord.logged_to() >= seq)
    }

    /// Wait for `later` too, a later ticket for the same `Fs`.
    pub(super) fn join(&mut self, later: Ticket) {
        debug_assert!(Arc::ptr_eq(&self.coord, &later.coord));
        // Txgs become durable in their order, and so do the changes in the log.
        // An older ID says that all was on its way before.
        if later.id >= self.id {
            (self.id, self.log) = (later.id, later.log);
        }
        self.only = false;
        self.opened.extend(later.opened);
    }

    /// The one way to act on a fate: asks `decide` for it, and takes the opens
    /// back if the operation has an error by that, because its client does not
    /// know what it opened and would never close it. A planned move does not
    /// copy the opens in between ([`VolumeSlot::settling`]).
    fn decided<T>(&self, decide: impl FnOnce() -> T, failed: impl FnOnce(&T) -> bool) -> T {
        let _settling = (!self.opened.is_empty()).then(|| self.slot.settling());
        let decision = decide();
        if failed(&decision) {
            for (state, opened) in &self.opened {
                state.take_back(opened);
            }
        }
        decision
    }

    /// Wait on this thread until the fate is known, or for a while. If it is
    /// lost, its opens are taken back.
    pub(super) fn wait(&self) -> Fate {
        self.sleep();
        self.decided(|| self.fate(), |fate| matches!(fate, Fate::Lost(_)))
    }

    /// The wait alone: until the log or a commit has answered, or for a while.
    fn sleep(&self) {
        self.ask_if_slow();
        match self.log.filter(|_| !self.is_logged()) {
            Some(seq) => {
                let slice = SLICE.min(self.slot.local.limits.slow);
                self.coord.wait_for_either(self.id, seq, slice);
            }
            None => {
                self.coord.wait_for(self.id, SLICE);
            }
        }
    }

    /// The ticket may have asked for no commit, because the log was to answer. If
    /// the disk hangs or the answer got lost, a commit has to.
    fn ask_if_slow(&self) {
        if self.log.is_some() && self.start.elapsed() >= self.slot.local.limits.slow {
            self.coord.ask(self.id);
        }
    }

    /// Count the reply by what confirmed it.
    pub(super) fn count(&self, by_log: bool) {
        // An image has neither.
        if self.slot.volume().is_some() {
            self.slot.local.count(by_log);
        }
    }
}

/// What a compound that changed something still depends on.
pub(super) struct Unsettled {
    pub(super) ticket: Option<Ticket>,
    /// The volumes it used.
    pub(super) used: Vec<Arc<VolumeSlot>>,
    /// It changed opens or locks, or asked for them. They are not in the commits of
    /// a volume.
    pub(super) locks: bool,
    since: Instant,
    hold: Option<Hold>,
    /// Of `Session::in_use`: the client waits too, so its lease does not end.
    _in_use: Vec<InUse>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Verdict {
    /// For the commit.
    Wait,
    /// Until the node knows whether it has the volume.
    WaitForOwner,
    /// Send the results. Some: the operation with the ticket failed with this
    /// error, and what came after it does not count.
    Send(Option<u32>),
    /// Nothing that counts was done: NFS4ERR_DELAY for the first operation,
    /// and the client sends the request again.
    Delay,
    /// What was done may be lost: close the connection without a reply.
    Close,
}

impl Unsettled {
    pub(super) fn new(
        ticket: Option<Ticket>,
        used: Vec<Arc<VolumeSlot>>,
        locks: bool,
        in_use: Vec<InUse>,
    ) -> Self {
        Unsettled {
            ticket,
            used,
            locks,
            since: Instant::now(),
            hold: None,
            _in_use: in_use,
        }
    }

    /// May the results be sent? The one place that decides it. Asked only
    /// after the change was made, and again each time it said to wait: so a
    /// stop or a lost volume that the change came too late for is seen.
    /// `give_up`: the server stops, or nobody needs the answer. If the operation
    /// with the ticket has failed, its opens are taken back.
    pub(super) fn verdict(&self, give_up: bool) -> Verdict {
        let decide = || self.decide(give_up);
        let failed = |v: &Verdict| matches!(v, Verdict::Send(Some(_)) | Verdict::Delay);
        match &self.ticket {
            Some(t) => t.decided(decide, failed),
            None => decide(),
        }
    }

    fn decide(&self, give_up: bool) -> Verdict {
        let wait = |why| if give_up { Verdict::Close } else { why };
        let (mut durable, mut cut) = (None, None);
        if let Some(t) = &self.ticket {
            match t.fate() {
                Fate::Open => return wait(Verdict::Wait),
                Fate::Durable => durable = Some(&t.slot),
                Fate::Logged => {}
                Fate::Lost(NFS4ERR_DELAY) if t.only => return Verdict::Delay,
                // The error may come from an old state.
                Fate::Lost(_) if t.only && self.used.iter().any(|s| !s.serving()) => {
                    return Verdict::Delay
                }
                Fate::Lost(status) if t.only => return Verdict::Send(Some(status)),
                Fate::Lost(status) => cut = Some(status),
            }
        }
        // What is durable is so for the next owner too. The opens and locks
        // are not.
        let settled =
            |s: &Arc<VolumeSlot>| !self.locks && durable.is_some_and(|d| Arc::ptr_eq(d, s));
        for slot in self.used.iter().filter(|s| !settled(s)) {
            // The change is not lost yet. In a planned move this is false from
            // `begin_handoff` on. That is safe because both callers have
            // committed everything before that, under the same write lock.
            if slot.unconfirmed() {
                return wait(Verdict::WaitForOwner);
            }
            let fenced = slot.volume().is_some_and(|v| v.is_fenced());
            // In a planned move a change of the volume is in the last commit,
            // or `Fs::check_writable` refused it. Opens and locks are copied
            // for the new owner once the gate is closed: what came later is
            // not in there.
            // Nor is what came after the last commit of a server that stops.
            if fenced || slot.stopping() || (self.locks && !slot.serving()) {
                return Verdict::Close;
            }
        }
        Verdict::Send(cut)
    }

    /// While the store does not answer, all clients keep their leases. A commit
    /// that is only slow must not keep those of clients that are gone: it keeps
    /// that of its own client, see `_in_use`.
    fn keep_leases(&mut self, why: Verdict, health: &Arc<StoreHealth>) {
        let away = match (&self.ticket, why) {
            (Some(t), Verdict::Wait) => t.slot.store_is_away(),
            _ => self.since.elapsed() > SLICE,
        };
        if away {
            self.hold.get_or_insert_with(|| health.hold());
        }
    }

    /// Wait on this thread. Returns no verdict to wait.
    pub(super) fn wait(
        &mut self,
        health: &Arc<StoreHealth>,
        give_up: impl Fn() -> bool,
    ) -> Verdict {
        loop {
            let verdict = self.verdict(give_up());
            match (verdict, &self.ticket) {
                (Verdict::Wait, Some(t)) => t.sleep(),
                (Verdict::Wait | Verdict::WaitForOwner, _) => std::thread::sleep(OWNER_SLICE),
                _ => return verdict,
            }
            self.keep_leases(verdict, health);
        }
    }

    /// The operation with the ticket failed: the results end with it.
    pub(super) fn cut(&self, status: u32, results: &mut Vec<OpResult>) {
        let t = self.ticket.as_ref().expect("its error is the reason");
        results.truncate(t.at);
        results.push(OpResult::err(t.opnum, status));
    }

    /// Count the operation with the ticket, which ends only now.
    pub(super) fn record(&self, metrics: &Metrics, verdict: Verdict) {
        if let Some(t) = &self.ticket {
            let failed = verdict != Verdict::Send(None);
            metrics.record(t.opnum, t.start.elapsed(), failed);
            if !failed {
                t.count(t.fate() != Fate::Durable);
            }
        }
    }
}

/// A finished reply that waits. It owns all it needs: the session that made
/// it runs other requests by now, and its connection may be closed.
pub(super) struct Reply {
    pub(super) what: Unsettled,
    pub(super) results: Vec<OpResult>,
    pub(super) xid: u32,
    pub(super) tag: Vec<u8>,
    /// A client that comes back finds the first call as long as this lives.
    pub(super) claim: Option<Claim>,
}

impl Reply {
    /// About the bytes it keeps in memory.
    pub(super) fn bytes(&self) -> usize {
        let results = self.results.iter().map(|r| r.body.len() + 32);
        size_of::<Entry>() + self.tag.len() + results.sum::<usize>()
    }

    /// The reply with its record mark, which the cache remembers from now on.
    /// None: close the connection. `verdict` is not one to wait.
    pub(super) fn end(mut self, verdict: Verdict, metrics: &Metrics) -> Option<Arc<[u8]>> {
        self.what.record(metrics, verdict);
        match verdict {
            Verdict::Send(cut) => {
                if let Some(status) = cut {
                    self.what.cut(status, &mut self.results);
                }
                let reply = encode_reply(self.xid, &self.tag, &self.results);
                // Before the reply is sent, since it may get lost.
                if let Some(claim) = self.claim {
                    claim.finish(Arc::clone(&reply));
                }
                Some(reply)
            }
            Verdict::Delay => {
                let first = OpResult::err(self.results[0].opnum, NFS4ERR_DELAY);
                debug_assert_eq!(self.results[0].status, NFS4_OK);
                // Forgotten before it is sent: the repeated request has to run.
                self.claim = None;
                Some(encode_reply(self.xid, &self.tag, &[first]))
            }
            Verdict::Wait | Verdict::WaitForOwner | Verdict::Close => None,
        }
    }
}

/// A reply that waits at the settler.
struct Entry {
    reply: Reply,
    outbox: Arc<Outbox>,
    place: Place,
}

/// Threads that settle the waiting replies of all connections. Started by the
/// first one.
#[derive(Default)]
pub(super) struct Settler(Mutex<Threads>);

#[derive(Default)]
struct Threads {
    desks: Option<Desks>,
    joins: Vec<JoinHandle<()>>,
    stopped: bool,
}

/// What the threads are given, one for each. At least one.
#[derive(Clone)]
pub(super) struct Desks(Arc<[Desk]>);

struct Desk {
    inbox: Mutex<Inbox>,
    /// A byte in it wakes the thread.
    bell: UnixStream,
}

#[derive(Default)]
struct Inbox {
    new: Vec<Entry>,
    /// Coordinators that decided something.
    decided: HashSet<usize>,
    /// Connections whose client did not take all.
    unsent: Vec<Arc<Outbox>>,
    /// The bell was rung since the thread last looked.
    rung: bool,
    stop: bool,
}

impl Settler {
    /// The threads. None: there are none, because the server has stopped or
    /// the system gives none.
    pub(super) fn desks(&self, health: &Arc<StoreHealth>, metrics: &Arc<Metrics>) -> Option<Desks> {
        let mut threads = lock_recover(&self.0);
        if threads.stopped {
            return None;
        }
        if threads.desks.is_none() {
            let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
            let (mut desks, mut bells) = (Vec::new(), Vec::new());
            for _ in 0..cpus.min(4) {
                let Ok((bell, heard)) = UnixStream::pair() else {
                    break;
                };
                if bell.set_nonblocking(true).is_err() || heard.set_nonblocking(true).is_err() {
                    break;
                }
                let inbox = Mutex::default();
                desks.push(Desk { inbox, bell });
                bells.push(heard);
            }
            if desks.is_empty() {
                return None;
            }
            let desks = Desks(desks.into());
            for (i, bell) in bells.into_iter().enumerate() {
                let worker = Worker {
                    desks: desks.clone(),
                    me: i,
                    bell,
                    health: Arc::clone(health),
                    metrics: Arc::clone(metrics),
                    commits: HashMap::new(),
                    owners: Vec::new(),
                    unsent: HashMap::new(),
                };
                let thread = std::thread::Builder::new().name("settler".into());
                match thread.spawn(move || worker.run()) {
                    Ok(join) => threads.joins.push(join),
                    // All or none: the connections are spread over them.
                    Err(_) => {
                        desks.stop();
                        threads.joins.clear();
                        return None;
                    }
                }
            }
            threads.desks = Some(desks);
        }
        threads.desks.clone()
    }

    /// The server stops: what still waits gets no reply, and its connection
    /// is closed. Returns once nothing is left. Later replies wait on the
    /// thread of their connection.
    pub(super) fn stop(&self) {
        let (desks, joins) = {
            let mut threads = lock_recover(&self.0);
            threads.stopped = true;
            let joins = std::mem::take(&mut threads.joins);
            (threads.desks.take(), joins)
        };
        if let Some(desks) = desks {
            desks.stop();
        }
        for j in joins {
            let _ = j.join();
        }
    }
}

impl Drop for Settler {
    fn drop(&mut self) {
        if let Some(desks) = lock_recover(&self.0).desks.take() {
            desks.stop();
        }
    }
}

impl Desks {
    fn of(&self, outbox: &Outbox) -> &Desk {
        &self.0[outbox.number % self.0.len()]
    }

    fn stop(&self) {
        for desk in self.0.iter() {
            desk.put(|inbox| inbox.stop = true);
        }
    }

    /// Let `reply` wait. Gives it back if the threads have stopped.
    pub(super) fn add(
        &self,
        reply: Reply,
        outbox: &Arc<Outbox>,
        place: Place,
    ) -> Result<(), Box<Reply>> {
        // Set before the worker looks at the entry. What is decided before
        // that it sees itself, and everything later calls the hook.
        if let Some(t) = &reply.what.ticket {
            let (desks, key) = (self.clone(), key(&t.coord));
            t.coord.on_settle(move || desks.decided(key));
        }
        let entry = Entry {
            reply,
            outbox: Arc::clone(outbox),
            place,
        };
        let back = self.of(outbox).put(|inbox| {
            if inbox.stop {
                return Some(entry);
            }
            inbox.new.push(entry);
            None
        });
        back.map_or(Ok(()), |e| Err(Box::new(e.reply)))
    }

    /// Send `reply` without waiting, for a connection whose thread does
    /// something else.
    pub(super) fn send(&self, outbox: &Arc<Outbox>, reply: Arc<[u8]>, place: Place) {
        if outbox.offer(reply, place) {
            let stopped = self.of(outbox).put(|inbox| {
                inbox.unsent.push(Arc::clone(outbox));
                inbox.stop
            });
            if stopped {
                outbox.close();
            }
        }
    }

    /// Called under the lock of an `Fs`, so it only leaves a note.
    fn decided(&self, key: usize) {
        for desk in self.0.iter() {
            desk.put(|inbox| {
                inbox.decided.insert(key);
            });
        }
    }
}

/// Tells coordinators apart. Entries keep theirs alive, so no other one has
/// the same address meanwhile.
fn key(coord: &Arc<TxgCoord>) -> usize {
    Arc::as_ptr(coord) as usize
}

impl Desk {
    fn put<T>(&self, f: impl FnOnce(&mut Inbox) -> T) -> T {
        let mut inbox = lock_recover(&self.inbox);
        let done = f(&mut inbox);
        if !std::mem::replace(&mut inbox.rung, true) {
            // It cannot be full, there is at most one byte or two.
            let _ = (&self.bell).write(&[1]);
        }
        done
    }
}

/// One thread of the settler. It must never block: many clients wait for it.
struct Worker {
    desks: Desks,
    me: usize,
    bell: UnixStream,
    health: Arc<StoreHealth>,
    metrics: Arc<Metrics>,
    /// What waits for a commit, by coordinator and ticket.
    commits: HashMap<usize, BTreeMap<u64, Vec<Entry>>>,
    /// What waits until the node knows whether it has the volume.
    owners: Vec<Entry>,
    /// Connections whose client does not take its replies, by address.
    unsent: HashMap<usize, Arc<Outbox>>,
}

impl Worker {
    fn run(mut self) {
        let mut looked = Instant::now();
        loop {
            self.sleep();
            let inbox = {
                let mut inbox = lock_recover(&self.desks.0[self.me].inbox);
                let stop = inbox.stop;
                let next = Inbox {
                    stop,
                    ..Inbox::default()
                };
                std::mem::replace(&mut *inbox, next)
            };
            for o in inbox.unsent {
                self.watch(o);
            }
            if inbox.stop {
                let waiting = std::mem::take(&mut self.commits);
                let waiting = waiting
                    .into_values()
                    .flat_map(|c| c.into_values().flatten());
                let all: Vec<Entry> = waiting
                    .chain(std::mem::take(&mut self.owners))
                    .chain(inbox.new)
                    .collect();
                all.into_iter().for_each(|e| self.settle(e, true));
                self.unsent.values().for_each(|o| o.close());
                return;
            }
            for e in inbox.new {
                self.settle(e, false);
            }
            for key in inbox.decided {
                self.decided(key);
            }
            for e in std::mem::take(&mut self.owners) {
                self.settle(e, false);
            }
            // No commit ended, but the store or the volume may have gone.
            if looked.elapsed() >= SLICE {
                looked = Instant::now();
                self.look_at_all();
                self.unsent.retain(|_, o| !o.close_if_in_the_way());
            }
        }
    }

    /// Wait for the bell, for a client that takes more, and for the time to
    /// look again. Sends what the clients take.
    fn sleep(&mut self) {
        let limit = if !self.owners.is_empty() {
            OWNER_SLICE.as_millis() as libc::c_int
        } else if !self.commits.is_empty() || !self.unsent.is_empty() {
            SLICE.as_millis() as libc::c_int
        } else {
            -1
        };
        let pollfd = |fd, events| libc::pollfd {
            fd,
            events,
            revents: 0,
        };
        let mut fds = vec![pollfd(self.bell.as_raw_fd(), libc::POLLIN)];
        // The streams stay open until the poll is over.
        let mut unsent = Vec::new();
        self.unsent.retain(|_, o| match o.stream() {
            Some(s) => {
                fds.push(pollfd(s.as_raw_fd(), libc::POLLOUT));
                unsent.push((Arc::clone(o), s));
                true
            }
            None => false,
        });
        // SAFETY: as many valid pollfds as given. On an error, all `revents`
        // are zero, and the next round tries again.
        unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, limit) };
        // Before the inbox is looked at, so that no later ring is lost.
        let _ = (&self.bell).read(&mut [0; 16]);
        for ((o, _), fd) in unsent.into_iter().zip(&fds[1..]) {
            if fd.revents != 0 {
                self.unsent.remove(&(Arc::as_ptr(&o) as usize));
                if o.resume() {
                    self.watch(o);
                }
            }
        }
    }

    fn watch(&mut self, outbox: Arc<Outbox>) {
        self.unsent.insert(Arc::as_ptr(&outbox) as usize, outbox);
    }

    /// The tickets of a coordinator up to the first one that is still open.
    fn decided(&mut self, key: usize) {
        while let Some(tickets) = self.commits.get_mut(&key) {
            let Some(first) = tickets.first_entry() else {
                self.commits.remove(&key);
                return;
            };
            let ticket = first
                .get()
                .first()
                .and_then(|e| e.reply.what.ticket.as_ref());
            if ticket.is_some_and(|t| t.fate() == Fate::Open) {
                return;
            }
            for e in first.remove() {
                self.settle(e, false);
            }
        }
    }

    fn look_at_all(&mut self) {
        let (health, metrics) = (&self.health, &self.metrics);
        for entries in self.commits.values_mut().flat_map(|c| c.values_mut()) {
            entries.retain_mut(|e| {
                e.reply.what.keep_leases(Verdict::Wait, health);
                if let Some(t) = &e.reply.what.ticket {
                    t.ask_if_slow();
                }
                !e.is_useless(metrics)
            });
        }
        let keys: Vec<usize> = self.commits.keys().copied().collect();
        keys.into_iter().for_each(|k| self.decided(k));
    }

    /// Send the reply, or keep it. A panic costs its connection only.
    fn settle(&mut self, e: Entry, stop: bool) {
        let outbox = Arc::clone(&e.outbox);
        if catch_unwind(AssertUnwindSafe(|| self.try_settle(e, stop))).is_err() {
            outbox.close();
        }
    }

    fn try_settle(&mut self, mut e: Entry, stop: bool) {
        if e.is_useless(&self.metrics) {
            return;
        }
        let verdict = e.reply.what.verdict(stop || self.health.stopping());
        match (verdict, &e.reply.what.ticket) {
            (Verdict::Wait, Some(t)) => {
                let (key, id) = (key(&t.coord), t.id);
                e.reply.what.keep_leases(verdict, &self.health);
                let tickets = self.commits.entry(key).or_default();
                tickets.entry(id).or_default().push(e);
            }
            (Verdict::Wait | Verdict::WaitForOwner, _) => {
                e.reply.what.keep_leases(verdict, &self.health);
                self.owners.push(e);
            }
            _ => match e.reply.end(verdict, &self.metrics) {
                Some(reply) => {
                    if e.outbox.offer(reply, e.place) {
                        self.watch(e.outbox);
                    }
                }
                None => e.outbox.close(),
            },
        }
    }
}

impl Entry {
    /// The client is gone, and would not find the reply if it came back.
    fn is_useless(&self, metrics: &Metrics) -> bool {
        let useless = self.reply.claim.is_none() && self.outbox.is_closed();
        if useless {
            self.reply.what.record(metrics, Verdict::Close);
        }
        useless
    }
}

#[cfg(test)]
mod tests {
    use super::super::budget::STALL;
    use super::super::outbox::{pair, Room};
    use super::*;
    use crate::state::{Claim, OpenAnswer, OpenArgs};

    /// From the look at the commit to the end of its open, a planned move has
    /// to wait.
    #[test]
    fn a_failed_open_is_taken_back_before_a_move() {
        let fs = crate::cluster::placeholder_fs();
        let (id, coord) = (fs.mark_txg_dirty(), fs.txg());
        let slot = Arc::new(VolumeSlot::new(fs, None, Arc::default(), Arc::default()));
        let state = Arc::new(StateManager::new());
        let (client, confirm) = state.setclientid([1; 8], b"c".to_vec(), 0).unwrap();
        state.confirm(client, confirm, 0).unwrap();
        let args = OpenArgs {
            client,
            owner: b"o",
            file: slot.key(1),
            access: 3,
            deny: 0,
            claim: Claim::Created,
        };
        let open = state.reserve(None, args).unwrap();
        let opened = open.confirm(None, OpenAnswer::default()).unwrap();
        let mut ticket = Ticket {
            slot: Arc::clone(&slot),
            coord: Arc::clone(&coord),
            id,
            log: None,
            only: true,
            names: true,
            opened: Vec::new(),
            opnum: 0,
            at: 0,
            start: Instant::now(),
        };
        assert!(!ticket.decided(|| slot.is_settling(), |_| false));
        ticket.opened.push((Arc::clone(&state), opened));
        assert!(ticket.decided(|| slot.is_settling(), |_| false));
        assert!(!slot.is_settling() && state.has_opens(&slot.uuid()));
        coord.set_error("broken".into());
        let still_there = ticket.decided(|| state.has_opens(&slot.uuid()), |there| *there);
        assert!(still_there && !state.has_opens(&slot.uuid()));
        assert_eq!(ticket.wait(), Fate::Lost(NFS4ERR_IO));
    }

    /// A client that takes none of its replies keeps them waiting, until
    /// others need the room.
    #[test]
    fn a_client_that_does_not_read_makes_room() {
        const LEN: usize = 1 << 20;
        let (_client, stuck) = pair();
        let (_other, other) = pair();
        let (settler, all) = (Settler::default(), Arc::new(Room::default()));
        let desks = settler.desks(&Arc::default(), &Metrics::new()).unwrap();
        // More than the buffers of a connection take.
        for _ in 0..16 {
            let place = stuck.place(&all, LEN).unwrap();
            desks.send(&stuck, vec![1; LEN].into(), place);
        }
        std::thread::sleep(STALL + 2 * SLICE);
        assert!(stuck.waiting() && !stuck.is_closed());
        let held: Vec<_> = std::iter::from_fn(|| other.place(&all, LEN)).collect();
        assert!(held.len() >= 48);
        let begin = Instant::now();
        while !stuck.is_closed() || stuck.waiting() {
            assert!(
                begin.elapsed() < Duration::from_secs(60),
                "it is not closed"
            );
            std::thread::sleep(OWNER_SLICE);
        }
        assert!(!other.is_closed());
        assert!(other.place(&all, LEN).is_some());
    }
}
