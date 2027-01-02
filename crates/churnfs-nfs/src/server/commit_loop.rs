//! Durability: the background sync cycle and COMMIT.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError, TxgCoord};
use churnfs_core::health::{Pauses, StoreHealth};
use churnfs_core::wanted::Wanted;

use super::waiting::{Fate, Ticket};
use super::{fs_to_nfs, Session, CHANGES};
use crate::nfs4::{
    AnyFileHandle, Compound, Op, OpResult, NFS4ERR_DELAY, NFS4ERR_IO, OPEN4_CREATE, OP_COMMIT,
};
use crate::slot::{Rest, VolumeSlot};
use crate::throttle::Limit;
use crate::xdr::Writer;

/// A sync interval for tests that commit themselves: the background thread
/// does nothing, also if a client waits. (With `u64::MAX` client requests
/// commit directly.)
pub const PARKED: u64 = u64::MAX - 1;

/// A sync interval for tests: the background thread commits if a client waits for
/// that, and never because a change is old or the volume rests, also if the log of
/// this node confirms changes. Two other reasons stay: a snapshot is being deleted,
/// and the log has given up, so that its mark has to go.
pub const ON_DEMAND: u64 = u64::MAX - 2;

/// The background sync thread of `slot`. It commits as soon as a client
/// waits for that, and else once per interval, or sooner if the log of this node
/// confirms changes: see [`VolumeSlot::interval`]. It holds a Weak, so it exits
/// when the slot is dropped. Required: FILE_SYNC4 waits on the txg condvar,
/// which never fires without this thread. A volume at rest gets a last commit
/// that clears the mark of the log (docs/local-log-design.md, section 4).
pub(super) fn start_sync_thread(slot: &Arc<VolumeSlot>, health: &Arc<StoreHealth>) {
    // To notice a dropped slot, a stop, a new interval and a replaced `Fs`.
    const SLICE: Duration = Duration::from_secs(1);
    let weak = Arc::downgrade(slot);
    let health = Arc::clone(health);
    std::thread::spawn(move || {
        let mut pace = Pace::default();
        let mut since = Instant::now();
        let mut rest = Rest::default();
        loop {
            // Waits without the slot, so that it can be dropped.
            let (interval, coord, working, idle) = {
                let Some(slot) = weak.upgrade().filter(|s| !s.stopping()) else {
                    return;
                };
                let interval = slot.interval();
                let fs = slot.fs.read().ok();
                let working = fs.as_ref().is_some_and(|f| f.has_snapshot_work());
                let idle = fs.as_ref().is_some_and(|f| slot.mark_is_idle(f, &mut rest));
                (interval, fs.map(|f| f.txg()), working, idle)
            };
            if interval >= PARKED {
                std::thread::sleep(Duration::from_millis(100));
                since = Instant::now();
                continue;
            }
            if idle && weak.upgrade().is_some_and(|s| s.clear_mark(&mut rest)) {
                if !sync_cycle(&weak, &health, &mut pace) {
                    return;
                }
                since = Instant::now();
                continue;
            }
            let mut interval = Duration::from_millis(interval);
            if working {
                interval = interval.min(pace.took.max(Pace::WORK));
            }
            let slice = interval.saturating_sub(since.elapsed()).min(SLICE);
            let wanted = match &coord {
                Some(c) => c.wait_wanted(slice),
                None => {
                    // The lock is poisoned; the cycle says so.
                    std::thread::sleep(slice);
                    false
                }
            };
            if wanted {
                let begin = Instant::now();
                std::thread::sleep(pace.gather(begin, interval, 1));
                // The first one is mostly alone when it wakes this thread.
                let tickets = coord.as_ref().map_or(1, |c| c.tickets());
                let pause = pace.gather(begin, interval, tickets);
                std::thread::sleep(pause.saturating_sub(begin.elapsed()));
            } else if since.elapsed() < interval {
                continue;
            }
            if !sync_cycle(&weak, &health, &mut pace) {
                return;
            }
            since = Instant::now();
        }
    });
}

/// How long the background thread lets tickets gather once there is one.
/// After a commit all its clients come back at nearly the same time; the
/// first one must not get a commit of its own.
#[derive(Default)]
struct Pace {
    /// The last commit: when it began, and how long it took.
    began: Option<Instant>,
    took: Duration,
    /// It ended with an error that the clients were told.
    failed: bool,
}

impl Pace {
    /// Commits begin at least this far apart if several clients wait.
    const APART: Duration = Duration::from_millis(10);
    /// For one that waits alone, since a client that makes one change after
    /// the other has a commit for each.
    const ALONE: Duration = Duration::from_millis(1);
    /// While a snapshot is being deleted the next commit begins so long after
    /// the last one, or as long as that one took: half of the time is left.
    const WORK: Duration = Duration::from_millis(100);
    /// No busy loop on a broken disk.
    const AFTER_ERROR: Duration = Duration::from_millis(100);

    fn gather(&self, now: Instant, interval: Duration, tickets: u64) -> Duration {
        let pause = match self.failed {
            true => Self::AFTER_ERROR,
            false if tickets <= 1 => Self::ALONE,
            false => {
                let next = self.began.map_or(now, |b| b + Self::APART);
                (self.took / 8)
                    .clamp(Self::ALONE, Self::APART)
                    .max(next.saturating_duration_since(now))
            }
        };
        pause.min(interval)
    }
}

/// Commit, or report why that is not possible. While the store does not
/// answer, the commit is repeated without limit and nobody gets an error.
/// Returns false if there is nothing left to commit for.
fn sync_cycle(weak: &Weak<VolumeSlot>, health: &Arc<StoreHealth>, pace: &mut Pace) -> bool {
    let mut tries = 0;
    let mut pauses = Pauses::default();
    let mut hold = None;
    loop {
        let Some(slot) = weak.upgrade() else {
            return false;
        };
        // The last commit takes in everything.
        if slot.stopping() {
            return false;
        }
        slot.commit_begins();
        let began = Instant::now();
        let result = background_commit(&slot);
        *pace = Pace {
            began: Some(began),
            took: began.elapsed(),
            failed: false,
        };
        let outage = matches!(&result, Err(e) if e.is_outage());
        slot.commit_ended(outage);
        let Err(e) = result else {
            slot.set_failing(false);
            return true;
        };
        if matches!(e, FsError::Fenced) || (outage && slot.gone()) {
            // Another node has the volume: no later commit can succeed.
            if let Ok(f) = slot.fs.read() {
                f.txg().fail(format!("{e:?}"));
            }
            return false;
        }
        if outage {
            hold.get_or_insert_with(|| health.hold());
            let volume = slot.volume().cloned();
            drop(slot);
            pauses.sleep(|| {
                health.stopping()
                    || weak.strong_count() == 0
                    || volume.as_ref().is_some_and(|v| v.is_fenced())
            });
            if health.stopping() {
                return false;
            }
            continue;
        }
        // T9: deterministic injected faults are not retried: retrying a
        // one-shot fault would silently succeed and defeat the test's
        // error-mapping check. Real errors (EIO) still retry, up to 3 times.
        tries += 1;
        let injected = matches!(e, FsError::InjectedFault(_));
        if !injected {
            std::thread::sleep(Duration::from_millis(100));
        }
        if injected || tries == 3 {
            // A page of the segment table. What the commit needs of a block
            // was reported by the read of it.
            let lost = e.missing_object().filter(|m| m.block.is_none());
            if let Some(m) = lost.filter(|_| !slot.gone()) {
                health.lost(m);
            }
            slot.set_failing(true);
            if let Ok(f) = slot.fs.read() {
                f.txg().set_error(format!("{e:?}"));
            }
            pace.failed = true;
            return true;
        }
    }
}

/// What belongs to the next commit and may need the store, without the lock
/// on the `Fs` while it waits for that: where the blocks go that only
/// snapshots have, and one batch of the deletion of a snapshot. Writers wait
/// for one batch at most. If what the batch needs cannot be read, the deletion
/// stops ([`churnfs_core::engine::Fs::stop_snapshot_work`]), and the commit
/// goes on without it.
fn before_stage(slot: &VolumeSlot) -> Result<(), FsError> {
    let poisoned = || FsError::Invalid("lock poisoned".to_string());
    let mut wanted = Wanted::default();
    for _ in 0..CHANGES {
        let fs = slot.fs.read().map_err(|_| poisoned())?;
        wanted.without_store(|| fs.read_for_stage());
        drop(fs);
        if wanted.is_empty() {
            break;
        }
        wanted.fetch()?;
    }
    if !slot.fs.read().map_err(|_| poisoned())?.has_snapshot_work() {
        return Ok(());
    }
    let mut wanted = Wanted::default();
    for _ in 0..CHANGES {
        let mut fs = slot.fs.write().map_err(|_| poisoned())?;
        match fs.try_change(&mut wanted, |fs| fs.snapshot_work()) {
            Some(Ok(_)) => return Ok(()),
            Some(Err(e)) => return fs.stop_snapshot_work(e),
            None => drop(fs),
        }
        if let Err(e) = wanted.fetch() {
            let mut fs = slot.fs.write().map_err(|_| poisoned())?;
            return fs.stop_snapshot_work(e.into());
        }
    }
    // Somebody else changes the lists all the time. The next commit tries
    // again.
    Ok(())
}

/// One cycle of the background sync thread. Staging holds the read lock, so
/// it takes in whole operations only. The upload of an object volume holds
/// no lock: requests go on, and what they change joins the next commit. An
/// image needs its `Fs` for the write phase, so there writers wait. A commit
/// left in flight by an error is written again, unchanged, by the next call.
fn background_commit(slot: &VolumeSlot) -> Result<(), FsError> {
    let poisoned = || FsError::Invalid("lock poisoned".to_string());
    before_stage(slot)?;
    let (prepared, handle) = {
        let f = slot.fs.read().map_err(|_| poisoned())?;
        let Some(p) = f.prepare_sync()? else {
            return Ok(());
        };
        let handle = f.commit_handle(&p);
        if handle.is_none() {
            f.write_sync(&p)?;
        }
        (p, handle)
    };
    if let Some(h) = handle {
        h.write()?;
    }
    // A direct commit() may have written and finished this commit meanwhile;
    // write() and finish_sync then do nothing.
    let mut fs = slot.fs.write().map_err(|_| poisoned())?;
    fs.finish_sync(prepared)?;
    Ok(())
}

/// Does `op` change names or attributes? Then [`Session::sync_names`] is its
/// last step.
pub(super) fn changes_names(op: &Op) -> bool {
    match op {
        Op::Open { opentype, .. } => *opentype == OPEN4_CREATE,
        Op::Create { .. }
        | Op::Remove(_)
        | Op::Rename { .. }
        | Op::Link(_)
        | Op::SetAttr { .. } => true,
        _ => false,
    }
}

/// The error for a change if `slot` has more uncommitted changes in memory
/// than it may. NFS4ERR_DELAY while the commits are slow or the store does not
/// answer. NFS4ERR_IO if they fail: the client would try again for ever.
pub(super) fn over_limit(slot: &VolumeSlot) -> Option<u32> {
    let full = {
        let fs = slot.fs.read().unwrap();
        fs.dirty_bytes() > fs.dirty_backpressure_threshold()
    };
    // Of a volume that may be another node's by now, nothing is known.
    let fails = || slot.commits_fail() && slot.serving();
    full.then(|| if fails() { NFS4ERR_IO } else { NFS4ERR_DELAY })
}

impl Session {
    /// The error for a compound with metadata changes, while its volume has
    /// more uncommitted changes in memory than it may ([`over_limit`]): nothing
    /// else would stop the clients. Asked before the first operation, because
    /// an OPEN that is refused later still counts for its owner's sequence
    /// number. (A WRITE asks for itself.)
    pub(super) fn hold_back(&mut self, compound: &Compound) -> Option<OpResult> {
        let changes = |op: &Op| changes_names(op) || matches!(op, Op::LayoutCommit { .. });
        if !compound.ops.iter().any(changes) {
            return None;
        }
        let slots = &self.shared.slots;
        let (mut delay, mut fail) = (false, false);
        let mut see = |status| match status {
            Some(NFS4ERR_DELAY) => delay = true,
            Some(_) => fail = true,
            None => {}
        };
        for op in &compound.ops {
            match op {
                Op::PutFh(AnyFileHandle::Live(h)) => {
                    see(slots.get(&h.fs_uuid).and_then(|s| over_limit(&s)));
                }
                // From a root filehandle it can get into any volume, in a
                // cluster also into one that is not open yet. The error of one
                // of them is not for the others; a change of that one gets it
                // from the commit it waits for.
                Op::PutRootFh | Op::PutFh(AnyFileHandle::Ns(_)) => match &slots.all()[..] {
                    [only] if self.shared.cluster.is_none() => see(over_limit(only)),
                    all => (all.iter().map(|s| over_limit(s)))
                        .filter(|status| *status != Some(NFS4ERR_IO))
                        .for_each(&mut see),
                },
                _ => {}
            }
        }
        if !delay && !fail {
            return None;
        }
        self.shared.throttle.refuse(Limit::Uncommitted);
        if delay {
            self.refused = true;
            return Some(OpResult::err(compound.ops.first()?.number(), NFS4ERR_DELAY));
        }
        // An error for SEQUENCE would be one of the session.
        let mut ops = compound.ops.iter();
        let first = ops.find(|op| !matches!(op, Op::Sequence { .. }))?;
        Some(OpResult::err(first.number(), NFS4ERR_IO))
    }

    /// Make everything written so far durable (FILE_SYNC WRITE, COMMIT).
    /// Client ops never stage a commit themselves. They mark the txg dirty
    /// and wait for the background thread, which coalesces many callers
    /// onto one physical commit.
    ///
    /// The ticket is taken after the caller's data is in the `Fs`. Staging
    /// closes the open txg, so a ticket is acknowledged only by a commit
    /// that was staged after it was taken. One taken during an upload waits
    /// for the next commit, even if this one holds its data.
    ///
    /// On a connection that takes other requests meanwhile, Ok only says that
    /// the ticket is in `pending`: the results must not be sent before it is
    /// settled. Else this waits, as [`Self::settle`] says.
    pub(super) fn sync_open_txg(&mut self) -> Result<(), u32> {
        // Ticket and coordinator from the same Fs; never wait holding the Fs
        // lock.
        // Background sync disabled (tests): flush and commit directly.
        if self.commits_itself() {
            // A read-only server has no background thread to wait for.
            let writable = self.fs().check_writable();
            writable.map_err(fs_to_nfs)?;
            self.fs().mark_txg_dirty();
            return self.commit_here();
        }
        self.slot().attach_log();
        let (id, coord, log) = {
            let fs = self.fs();
            fs.check_writable().map_err(fs_to_nfs)?;
            match self.slot().may_log(&fs) {
                Some(seq) => (self.ticket(&fs, Some(seq)), fs.txg(), Some(seq)),
                None => (fs.mark_txg_dirty(), fs.txg(), None),
            }
        };
        self.wait_later(id, coord, log, false);
        match self.may_go_on() {
            true => Ok(()),
            false => self.settle(),
        }
    }

    /// The last step of every operation that changes names or attributes, also
    /// if it found that nothing was left to change: what its reply shows must
    /// be durable before it is sent. A COMMIT does not help the client here,
    /// because it asks for the data of a file.
    ///
    /// Leaves a ticket in `pending` and never waits for it, so that the next
    /// such operation in the compound shares its commit. No lock is held when
    /// this returns. The state of a volume that is not served any more is
    /// not asked for here: a change that was made in time is in its last
    /// commit, and the ticket knows whether it is.
    pub(super) fn sync_names(&mut self) -> Result<(), u32> {
        if !self.shared.metadata_sync.load(Ordering::Relaxed) {
            return Ok(());
        }
        let itself = self.commits_itself();
        if itself && self.fs().ticket_for_state().is_some() {
            return self.commit_here();
        }
        self.slot().attach_log();
        let (id, coord, log) = {
            let fs = self.fs();
            let log = self.slot().may_log(&fs);
            (self.ticket(&fs, log), fs.txg(), log)
        };
        self.wait_later(id, coord, log, true);
        Ok(())
    }

    /// A ticket for what `fs` shows, or 0 if that is durable already. If the log
    /// will probably answer, with change `log`, the ticket asks for no commit
    /// before its time. The lock of `fs` is held, so the two belong together.
    fn ticket(&self, fs: &Fs, log: Option<u64>) -> u64 {
        let slot = self.slot();
        let stored = || slot.volume().and_then(|v| Some(v.log()?.stored_to()));
        let barrier = || slot.volume().map_or(0, |v| v.last_barrier());
        let answers = || slot.log_confirms() && !slot.local.disk_hangs();
        let quiet = log.is_some() && answers() && Some(barrier()) <= stored();
        let id = match quiet {
            true => fs.quiet_ticket_for_state(),
            false => fs.ticket_for_state(),
        };
        id.unwrap_or(0)
    }

    /// Is there no background thread that commits (tests)?
    fn commits_itself(&self) -> bool {
        self.slot().txg_interval_ms.load(Ordering::Relaxed) == u64::MAX
    }

    /// `log`: the change that settles the ticket too, once the log has it.
    fn wait_later(&mut self, id: u64, coord: Arc<TxgCoord>, log: Option<u64>, names: bool) {
        let slot = self.slot();
        let volume = slot.volume().and_then(|v| v.log());
        if let (Some(seq), Some(v), true) = (log, volume, id > 0) {
            slot.local.expect(v, &coord, id, seq);
        }
        self.pending = Some(Ticket {
            slot: Arc::clone(self.slot()),
            coord,
            id,
            log,
            only: !self.changed,
            names,
            opened: Vec::new(),
            opnum: 0,
            at: 0,
            start: Instant::now(),
        });
    }

    /// Wait on this thread for the ticket in `pending`. While the store does
    /// not answer, the commit goes on, so the answer comes with the end of the
    /// outage. The client keeps its lease meanwhile; a commit that is only
    /// slow must not keep the leases of clients that are gone. If the wait has
    /// no purpose any more, `close` is set.
    pub(super) fn settle(&mut self) -> Result<(), u32> {
        let Some(ticket) = self.pending.take() else {
            return Ok(());
        };
        let mut hold = None;
        if ticket.fate() == Fate::Open {
            self.shared.metrics.waited_inline();
        }
        loop {
            match ticket.wait() {
                Fate::Durable => {
                    ticket.count(false);
                    self.settled = true;
                    return Ok(());
                }
                // Another owner of the volume may not have it: that is asked at
                // the end of the compound, whatever else becomes durable.
                Fate::Logged => {
                    ticket.count(true);
                    self.ask_owner = true;
                    return Ok(());
                }
                Fate::Lost(status) => {
                    self.kept_out = status == NFS4ERR_DELAY;
                    return Err(status);
                }
                Fate::Open => {}
            }
            if ticket.slot.store_is_away() {
                let health = self.shared.state.health();
                hold.get_or_insert_with(|| health.hold());
            }
            if self.nobody_waits() {
                self.close = true;
                return Err(NFS4ERR_DELAY);
            }
        }
    }

    fn commit_here(&mut self) -> Result<(), u32> {
        let mut hold = None;
        loop {
            let done = self.fs_mut().commit();
            match done {
                Ok(()) => {
                    self.settled = true;
                    return Ok(());
                }
                Err(e) if e.is_outage() => {}
                Err(e) => return Err(fs_to_nfs(e)),
            }
            std::thread::sleep(Duration::from_millis(100));
            if self.slot().gone() {
                self.kept_out = true;
                return Err(NFS4ERR_DELAY);
            }
            let health = self.shared.state.health();
            hold.get_or_insert_with(|| health.hold());
            if self.nobody_waits() {
                self.close = true;
                return Err(NFS4ERR_DELAY);
            }
        }
    }

    pub(super) fn op_commit(&mut self, _offset: u64, _count: u32) -> OpResult {
        // The filehandle says which volume to commit.
        if let Err(r) = self.current(OP_COMMIT) {
            return r;
        }
        if let Err(s) = self.sync_open_txg() {
            return OpResult::err(OP_COMMIT, s);
        }
        let mut w = Writer::new();
        // R2: write verifier.
        w.opaque_fixed(&self.slot().verifier());
        OpResult::ok(OP_COMMIT, w.into_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::placeholder_fs;
    use crate::slot::Slots;
    use churnfs_core::txg::Synced;
    use churnfs_object::MemObjectDevice;
    use std::sync::atomic::AtomicU64;

    const MS: Duration = Duration::from_millis(1);
    const HOUR: u64 = 3_600_000;

    #[test]
    fn tickets_gather_for_a_part_of_a_commit() {
        let now = Instant::now();
        let second = MS * 1000;
        let pace = |ago: u32, took: u32, failed| Pace {
            began: Some(now - MS * ago),
            took: MS * took,
            failed,
        };
        // The first commit.
        assert_eq!(Pace::default().gather(now, second, 2), MS);
        // A slow one: an eighth of it, at most 10 ms.
        assert_eq!(pace(40, 40, false).gather(now, second, 2), MS * 5);
        assert_eq!(pace(900, 900, false).gather(now, second, 2), MS * 10);
        // A fast one: commits begin 10 ms apart.
        assert_eq!(pace(2, 1, false).gather(now, second, 2), MS * 8);
        assert_eq!(pace(20, 1, false).gather(now, second, 2), MS);
        // One client alone waits for nobody.
        assert_eq!(pace(2, 1, false).gather(now, second, 1), MS);
        assert_eq!(pace(900, 900, false).gather(now, second, 0), MS);
        // After an error, and never longer than the interval.
        assert_eq!(pace(500, 400, true).gather(now, second, 2), MS * 100);
        assert_eq!(pace(500, 400, true).gather(now, second, 1), MS * 100);
        assert_eq!(pace(500, 400, true).gather(now, MS * 2, 2), MS * 2);
        assert_eq!(pace(1, 1, false).gather(now, MS * 2, 2), MS * 2);
    }

    /// A slot with a background thread; the thread also holds `health`.
    fn start(fs: Fs, interval: u64) -> (Arc<VolumeSlot>, Arc<StoreHealth>) {
        let slot = VolumeSlot::new(fs, None, Arc::new(AtomicU64::new(interval)), Arc::default());
        let (slot, health) = (Arc::new(slot), Arc::default());
        start_sync_thread(&slot, &health);
        assert_eq!(Arc::strong_count(&health), 2);
        (slot, health)
    }

    fn ends(health: &Arc<StoreHealth>) {
        let begin = Instant::now();
        while Arc::strong_count(health) > 1 {
            assert!(begin.elapsed() < MS * 3000, "the thread still runs");
            std::thread::sleep(MS);
        }
    }

    fn ticket(slot: &VolumeSlot) -> Synced {
        let (id, coord) = {
            let fs = slot.fs.read().unwrap();
            (fs.mark_txg_dirty(), fs.txg())
        };
        coord.wait_for(id, MS * 5000)
    }

    /// While it waits for an hour, the thread notices everything else.
    #[test]
    fn the_wait_for_work_ends_with_its_slot() {
        let (slot, health) = start(placeholder_fs(), HOUR);
        assert_eq!(ticket(&slot), Synced::Yes);
        drop(slot);
        ends(&health);

        let (slot, health) = start(placeholder_fs(), HOUR);
        let slots = Slots::default();
        assert!(slots.insert(Arc::clone(&slot)).is_ok());
        slots.stop();
        ends(&health);
        // Nobody commits for it any more.
        assert_eq!(slot.fs.read().unwrap().sync_count(), 0);
    }

    /// The coordinator belongs to the `Fs`, and a reload brings another one.
    #[test]
    fn a_ticket_of_a_replaced_fs_is_answered() {
        let dev = Arc::new(MemObjectDevice::new(1024));
        let old = Fs::format_on(Arc::clone(&dev) as _, 1024).unwrap();
        let (slot, _health) = start(old, HOUR);
        assert_eq!(ticket(&slot), Synced::Yes);
        assert!(slot.swap_fs(Fs::open_on(dev).unwrap()).is_ok());
        assert_eq!(ticket(&slot), Synced::Yes);
    }

    #[test]
    fn a_parked_thread_leaves_tickets_alone() {
        let (slot, _health) = start(placeholder_fs(), PARKED);
        let coord = slot.fs.read().unwrap().txg();
        let id = slot.fs.read().unwrap().mark_txg_dirty();
        assert_eq!(coord.wait_for(id, MS * 300), Synced::NotYet);
        // Whoever plays its role can answer them.
        slot.fs.write().unwrap().commit().unwrap();
        assert_eq!(coord.wait_for(id, MS), Synced::Yes);
        // It comes back with another interval.
        slot.txg_interval_ms.store(HOUR, Ordering::Relaxed);
        assert_eq!(ticket(&slot), Synced::Yes);
    }

    /// By the clock it would commit what nobody waits for.
    #[test]
    fn a_thread_on_demand_commits_for_tickets() {
        let (slot, _health) = start(placeholder_fs(), ON_DEMAND);
        assert_eq!(slot.interval(), ON_DEMAND);
        assert_eq!(ticket(&slot), Synced::Yes);
        assert_eq!(ticket(&slot), Synced::Yes);
    }

    /// A disk that always fails: everyone who waits gets the error, and the
    /// thread does not try without a pause.
    #[test]
    fn a_broken_disk_makes_no_busy_loop() {
        let mut fs = placeholder_fs();
        let mut faults = churnfs_core::block::FaultInjector::new();
        faults.fail_sync = true;
        fs.set_device_faults(faults);
        let (slot, _health) = start(fs, HOUR);
        let begin = Instant::now();
        for _ in 0..2 {
            assert!(matches!(ticket(&slot), Synced::Failed(_)));
        }
        // Each time three tries with 100 ms behind them, and 100 ms between.
        assert!(begin.elapsed() >= MS * 700, "{:?}", begin.elapsed());
        let mut fs = slot.fs.write().unwrap();
        fs.set_device_faults(churnfs_core::block::FaultInjector::new());
        drop(fs);
        assert_eq!(ticket(&slot), Synced::Yes);
    }
}
