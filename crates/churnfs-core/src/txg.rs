//! Transaction group state shared by the engine and the threads that wait
//! for durability. It has its own module so that the loom models
//! (tests/t4_loom.rs) run this type and not a copy of it.

#[cfg(loom)]
use loom::sync::{Condvar, Mutex, MutexGuard};
#[cfg(not(loom))]
use std::sync::{Condvar, Mutex, MutexGuard};

use std::sync::Arc;
use std::time::{Duration, Instant};

/// Transaction group coordination (ZFS-style txg).
///
/// Changes collect in the open txg. Staging a commit closes it and opens the
/// next one; at most one closed txg exists at a time, and it is published
/// when its commit is durable. [`TxgCoord::wait`] blocks until a txg is
/// durable, coalescing many concurrent FILE_SYNC4 writes onto one fsync.
///
/// `synced < current` always: the open txg is never acknowledged. `Fs`
/// closes and finishes a txg only while it holds its commit-in-flight lock,
/// so `syncing` is set exactly while a commit is in flight.
///
/// The lock is a leaf: no method calls out while holding it. The hidden
/// public methods are for `Fs` and the loom models only.
#[derive(Debug)]
pub struct TxgCoord {
    state: Mutex<TxgInner>,
    cv: Condvar,
    /// For the committer, which waits for [`TxgInner::wanted`]. Apart from
    /// `cv`, so that a ticket does not wake everyone who waits for a commit.
    work: Condvar,
}

#[derive(Debug)]
struct TxgInner {
    /// The txg currently accepting writes.
    current: u64,
    /// The highest txg made durable.
    synced: u64,
    /// The open txg needs a commit even if the next flush finds nothing: a
    /// ticket was taken, or an earlier stage failed after its flush.
    dirty: bool,
    /// A ticket was taken that no closed txg covers, and whoever holds it
    /// was not told of an error since. Implies `dirty`.
    wanted: bool,
    /// The tickets taken since the last close.
    tickets: u64,
    /// If sync failed, the error. Waiters wake with this error.
    /// Cleared on the next successful sync.
    error: Option<String>,
    /// E2: the closed txg of the commit in flight, if there is one.
    syncing: Option<u64>,
    /// Nothing more will be staged or written (see [`TxgCoord::fail`]):
    /// `error` stays set.
    failed: bool,
    /// See [`TxgCoord::logged`].
    logged: u64,
    /// See [`TxgCoord::on_settle`].
    hook: Option<Hook>,
}

#[derive(Clone)]
struct Hook(Arc<dyn Fn() + Send + Sync>);

impl std::fmt::Debug for Hook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hook")
    }
}

/// What [`TxgCoord::wait_for`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Synced {
    /// The txg is durable.
    Yes,
    /// The time is over and nothing is decided.
    NotYet,
    /// A sync failed; a later one may work.
    Failed(String),
    /// It never becomes durable (see [`TxgCoord::fail`]).
    Closed(String),
}

impl TxgInner {
    /// What is known about txg `id` now.
    fn outcome(&self, id: u64) -> Synced {
        if self.synced >= id {
            return Synced::Yes;
        }
        match self.error.clone() {
            None => Synced::NotYet,
            Some(e) if self.failed => Synced::Closed(e),
            Some(e) => Synced::Failed(e),
        }
    }

    fn clear_error(&mut self) {
        if !self.failed {
            self.error = None;
        }
    }
}

impl TxgCoord {
    #[doc(hidden)]
    pub fn new() -> Self {
        TxgCoord {
            state: Mutex::new(TxgInner {
                current: 1,
                synced: 0,
                dirty: false,
                wanted: false,
                tickets: 0,
                error: None,
                syncing: None,
                failed: false,
                logged: 0,
                hook: None,
            }),
            cv: Condvar::new(),
            work: Condvar::new(),
        }
    }

    /// Block until txg `id` is durable. Returns Err if sync failed.
    pub fn wait(&self, id: u64) -> Result<(), String> {
        let mut s = self.state.lock().unwrap();
        while s.synced < id {
            if let Some(e) = s.error.clone() {
                return Err(e);
            }
            s = self.cv.wait(s).unwrap();
        }
        Ok(())
    }

    /// Call `f` after everything that can decide the fate of a ticket, for
    /// those who do not wait but look ([`Self::wait_for`] with no time). Who
    /// looks once more after this returned misses nothing. `f` is called
    /// without the lock of this type, but maybe under the one of the `Fs`. Only
    /// the first one is ever called.
    pub fn on_settle(&self, f: impl Fn() + Send + Sync + 'static) {
        let mut s = self.state.lock().unwrap();
        if s.hook.is_none() {
            s.hook = Some(Hook(Arc::new(f)));
        }
    }

    /// Let go of the lock, and tell everyone who waits for a ticket.
    fn settled(&self, s: MutexGuard<'_, TxgInner>) {
        let hook = s.hook.clone();
        drop(s);
        self.cv.notify_all();
        if let Some(Hook(f)) = hook {
            f();
        }
    }

    /// Wait until txg `id` is durable or a sync failed, but at most `slice`,
    /// so that the caller can look whether its wait still has a purpose.
    pub fn wait_for(&self, id: u64, slice: Duration) -> Synced {
        let end = Instant::now() + slice;
        let mut s = self.state.lock().unwrap();
        loop {
            let now = s.outcome(id);
            let left = end.saturating_duration_since(Instant::now());
            if now != Synced::NotYet || left.is_zero() {
                return now;
            }
            s = Self::sleep(&self.cv, s, left);
        }
    }

    /// Wait until the fate of txg `id` is known, or change `seq` is safe in the
    /// log of the node, but at most `slice`.
    pub fn wait_for_either(&self, id: u64, seq: u64, slice: Duration) {
        let end = Instant::now() + slice;
        let mut s = self.state.lock().unwrap();
        while s.outcome(id) == Synced::NotYet && s.logged < seq {
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            s = Self::sleep(&self.cv, s, left);
        }
    }

    /// Every change up to `seq` is safe in the log of the node, or in the
    /// bucket. That alone confirms nothing: who waits for a ticket looks at
    /// the rest. Takes no lock but the one of this type and what the hook takes.
    pub fn logged(&self, seq: u64) {
        let mut s = self.state.lock().unwrap();
        if seq > s.logged {
            s.logged = seq;
            self.settled(s);
        }
    }

    /// The highest change that [`Self::logged`] was told of.
    pub fn logged_to(&self) -> u64 {
        self.state.lock().unwrap().logged
    }

    /// For the committer: does somebody wait for a commit that has not
    /// begun? Waits for that, but at most `slice`. True until the next
    /// [`Self::close`] or error.
    pub fn wait_wanted(&self, slice: Duration) -> bool {
        // None: later than the clock can say.
        let end = Instant::now().checked_add(slice);
        let mut s = self.state.lock().unwrap();
        loop {
            let left = end.map_or(slice, |e| e.saturating_duration_since(Instant::now()));
            if s.wanted || left.is_zero() {
                return s.wanted;
            }
            s = Self::sleep(&self.work, s, left);
        }
    }

    #[cfg(not(loom))]
    fn sleep<'a>(
        cv: &Condvar,
        s: MutexGuard<'a, TxgInner>,
        left: Duration,
    ) -> MutexGuard<'a, TxgInner> {
        cv.wait_timeout(s, left).unwrap().0
    }

    /// loom has no time: its models show that no wake-up is missed, so the
    /// time-out is never needed for that.
    #[cfg(loom)]
    fn sleep<'a>(
        cv: &Condvar,
        s: MutexGuard<'a, TxgInner>,
        _: Duration,
    ) -> MutexGuard<'a, TxgInner> {
        cv.wait(s).unwrap()
    }

    /// The open txg's id. It rises whenever a commit is staged or a waiter
    /// takes a ticket (see [`Fs::mark_txg_dirty`]).
    ///
    /// [`Fs::mark_txg_dirty`]: crate::engine::Fs::mark_txg_dirty
    pub fn current(&self) -> u64 {
        self.state.lock().unwrap().current
    }

    /// Record a sync error and wake all waiters. They get the error, unless
    /// a later ticket clears it first; that one asks for a commit again.
    pub fn set_error(&self, e: String) {
        let mut s = self.state.lock().unwrap();
        s.error = Some(e);
        s.wanted = false;
        self.settled(s);
    }

    /// Record an error that no later commit can clear, and wake all
    /// waiters. Only a txg that is already written can still be finished.
    #[doc(hidden)]
    pub fn fail(&self, e: String) {
        let mut s = self.state.lock().unwrap();
        s.error = Some(e);
        s.failed = true;
        s.wanted = false;
        self.settled(s);
    }

    /// The error given to [`TxgCoord::fail`], if there was one.
    pub(crate) fn failure(&self) -> Option<String> {
        let s = self.state.lock().unwrap();
        s.error.clone().filter(|_| s.failed)
    }

    /// Clear a previous error (on successful sync).
    pub(crate) fn clear_error(&self) {
        self.state.lock().unwrap().clear_error();
    }

    /// Mark the open txg dirty and return a fresh id to wait for. Wakes the
    /// committer.
    #[doc(hidden)]
    pub fn mark_dirty(&self) -> u64 {
        self.take_ticket(true)
    }

    /// The same for somebody whom the log of the node will probably answer: the
    /// next commit by the clock is soon enough. [`Self::ask`] if it is not.
    #[doc(hidden)]
    pub fn mark_quiet(&self) -> u64 {
        self.take_ticket(false)
    }

    fn take_ticket(&self, wake: bool) -> u64 {
        let mut t = self.state.lock().unwrap();
        t.dirty = true;
        t.tickets += 1;
        // Somebody may still wait who was not told of the error that this one
        // clears below.
        if wake || t.error.is_some() && !t.failed {
            t.wanted = true;
            self.work.notify_all();
        }
        // T9: new transaction, old errors are stale. A persistent failure
        // will set the error again on the next background attempt.
        t.clear_error();
        // Allocate a fresh txg id for this dirty mark. The id must not have
        // been acknowledged as synced by an earlier empty cycle: otherwise
        // wait() would return immediately and the new data would never reach
        // disk (FILE_SYNC returning OK for non-durable data).
        t.current += 1;
        t.current
    }

    /// Somebody needs txg `id` from a commit after all. Wakes the committer, unless
    /// that commit has begun. Clears no error, so that everyone hears of it.
    pub fn ask(&self, id: u64) {
        let mut t = self.state.lock().unwrap();
        if t.failed || id <= t.synced || t.syncing.is_some_and(|s| s >= id) {
            return;
        }
        t.dirty = true;
        t.wanted = true;
        self.work.notify_all();
    }

    #[doc(hidden)]
    pub fn is_dirty(&self) -> bool {
        self.state.lock().unwrap().dirty
    }

    /// How many tickets wait for a commit that has not begun.
    pub fn tickets(&self) -> u64 {
        self.state.lock().unwrap().tickets
    }

    /// The last try to commit failed, and nobody asked for another one since.
    pub(crate) fn has_error(&self) -> bool {
        self.state.lock().unwrap().error.is_some()
    }

    /// A stage failed. The trees may be clean by now, so the next one must
    /// not take that for an empty txg.
    #[doc(hidden)]
    pub fn stage_failed(&self) {
        self.state.lock().unwrap().dirty = true;
    }

    /// Close the open txg, whose changes are all staged, and return its id.
    /// New writes and tickets join the next one.
    #[doc(hidden)]
    pub fn close(&self) -> u64 {
        let mut t = self.state.lock().unwrap();
        assert!(t.syncing.is_none(), "a commit is already in flight");
        let closed = t.current;
        t.syncing = Some(closed);
        t.current += 1;
        t.dirty = false;
        t.wanted = false;
        t.tickets = 0;
        closed
    }

    /// Close and acknowledge the open txg, which has nothing to commit.
    /// Returns false, changing nothing, if it needs a commit after all (a
    /// ticket was taken since the caller looked).
    #[doc(hidden)]
    pub fn close_empty(&self) -> bool {
        let mut t = self.state.lock().unwrap();
        assert!(t.syncing.is_none(), "a commit is already in flight");
        if t.dirty {
            return false;
        }
        t.synced = t.current;
        t.current += 1;
        self.settled(t);
        true
    }

    /// Publish the closed txg `txg` as durable and wake all waiters. Leaves
    /// `dirty` alone: it is about the open txg, which is not in this commit.
    #[doc(hidden)]
    pub fn finish(&self, txg: u64) {
        let mut t = self.state.lock().unwrap();
        assert_eq!(t.syncing, Some(txg), "not the txg in flight");
        t.synced = txg;
        t.syncing = None;
        t.clear_error();
        self.settled(t);
    }

    /// Is no commit under way, and does nobody wait for one? For tests.
    #[doc(hidden)]
    pub fn rests(&self) -> bool {
        let t = self.state.lock().unwrap();
        !t.wanted && t.syncing.is_none()
    }

    /// The highest durable txg.
    #[doc(hidden)]
    pub fn synced(&self) -> u64 {
        self.state.lock().unwrap().synced
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn tickets_are_counted_until_the_close() {
        let txg = TxgCoord::new();
        assert_eq!(txg.tickets(), 0);
        txg.mark_dirty();
        txg.mark_dirty();
        assert_eq!(txg.tickets(), 2);
        // The next try still has to serve them.
        txg.set_error("io".into());
        assert_eq!(txg.tickets(), 2);
        let t = txg.close();
        assert_eq!(txg.tickets(), 0);
        txg.mark_dirty();
        txg.finish(t);
        assert_eq!(txg.tickets(), 1);
    }

    #[test]
    fn a_wait_ends_with_its_slice() {
        let txg = TxgCoord::new();
        let short = Duration::from_millis(5);
        let id = txg.mark_dirty();
        assert_eq!(txg.wait_for(id, short), Synced::NotYet);
        txg.set_error("io".into());
        assert_eq!(txg.wait_for(id, short), Synced::Failed("io".into()));

        // A later commit clears the error.
        let t = txg.close();
        txg.finish(t);
        assert_eq!(txg.wait_for(id, short), Synced::Yes);

        // Nothing clears this one, but what is durable stays so.
        let id2 = txg.mark_dirty();
        txg.fail("gone".into());
        assert_eq!(txg.wait_for(id2, short), Synced::Closed("gone".into()));
        assert_eq!(txg.wait_for(id, short), Synced::Yes);

        // It wakes up at once.
        let txg = TxgCoord::new();
        let id = txg.mark_dirty();
        std::thread::scope(|s| {
            let waiter = s.spawn(|| txg.wait_for(id, Duration::from_secs(60)));
            let t = txg.close();
            txg.finish(t);
            assert_eq!(waiter.join().unwrap(), Synced::Yes);
        });
    }
    /// A quiet ticket needs a commit, but asks for none.
    #[test]
    fn a_quiet_ticket_waits_for_the_clock() {
        let txg = TxgCoord::new();
        let id = txg.mark_quiet();
        assert!(!txg.wait_wanted(Duration::ZERO));
        assert!(txg.is_dirty() && !txg.close_empty() && txg.tickets() == 1);
        txg.ask(id);
        assert!(txg.wait_wanted(Duration::ZERO));
        let t = txg.close();
        assert!(t >= id);
        // The commit under way has it, and then it is done.
        txg.ask(id);
        assert!(!txg.wait_wanted(Duration::ZERO) && !txg.is_dirty());
        txg.finish(t);
        txg.ask(id);
        assert!(!txg.wait_wanted(Duration::ZERO) && !txg.is_dirty());

        // Who waited for the commit that failed must not be forgotten.
        let first = txg.mark_dirty();
        txg.set_error("io".into());
        assert!(!txg.wait_wanted(Duration::ZERO));
        txg.ask(first);
        assert_eq!(
            txg.wait_for(first, Duration::ZERO),
            Synced::Failed("io".into())
        );
        txg.set_error("io".into());
        txg.mark_quiet();
        assert!(txg.wait_wanted(Duration::ZERO));

        txg.fail("gone".into());
        txg.ask(first);
        txg.mark_quiet();
        assert!(!txg.wait_wanted(Duration::ZERO));
    }

    #[test]
    fn the_log_only_goes_up() {
        let txg = TxgCoord::new();
        let id = txg.mark_quiet();
        let calls = Arc::new(Mutex::new(0));
        let c = Arc::clone(&calls);
        txg.on_settle(move || *c.lock().unwrap() += 1);
        txg.logged(5);
        txg.logged(3);
        txg.logged(5);
        assert_eq!((txg.logged_to(), *calls.lock().unwrap()), (5, 1));
        // It says nothing about the commit.
        assert_eq!(txg.wait_for(id, Duration::ZERO), Synced::NotYet);
        txg.wait_for_either(id, 5, Duration::from_secs(600));
        txg.wait_for_either(id, 6, Duration::from_millis(5));
        let t = txg.close();
        txg.finish(t);
        txg.wait_for_either(id, 6, Duration::from_secs(600));
    }
}
