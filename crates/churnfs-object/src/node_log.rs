//! The log of this node ([`crate::local_log`]) as its volumes see it: who gives
//! it their changes, and when a manifest has the mark that it may hold more.
//! Why, is in `docs/local-log-design.md`, sections 3 and 4. No server opens a
//! log yet.

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use churnfs_core::engine::ChangeLog;

use crate::local_log::{LocalLog, LogId, Outcome, VolumeId};
use crate::manifest::{LogMark, Manifest};
use crate::volume::Stamp;

/// The log of this process, for all of its volumes.
pub struct NodeLog {
    log: Arc<LocalLog>,
}

impl NodeLog {
    /// For tests. A server gets one from its session (3.36b).
    pub fn of(log: Arc<LocalLog>) -> Arc<NodeLog> {
        Arc::new(NodeLog { log })
    }

    /// The log, once it may confirm changes. None: serve without it, and ask
    /// again later.
    pub fn ready(&self) -> Option<Arc<LocalLog>> {
        Some(Arc::clone(&self.log))
    }

    /// Why there is no log. None: there is one, or it is not read yet.
    pub fn why_not(&self) -> Option<String> {
        None
    }
}

/// Gives the changes of one volume, in one epoch, to the log of the node.
pub struct VolumeLog {
    log: Arc<LocalLog>,
    volume: VolumeId,
    epoch: u64,
    /// The newest change that the bucket has.
    stored: AtomicU64,
    barrier: AtomicU64,
    unsaved: Mutex<Unsaved>,
}

/// Changes that no commit has stored yet, by the time of the oldest one: those
/// of the open txg, and those of the commit that is under way.
#[derive(Default)]
struct Unsaved {
    first: Option<Stamp>,
    staged: Option<Stamp>,
    bytes: u64,
    staged_bytes: u64,
}

impl VolumeLog {
    pub fn new(log: Arc<LocalLog>, volume: VolumeId, epoch: u64) -> Arc<VolumeLog> {
        Arc::new(VolumeLog {
            log,
            volume,
            epoch,
            stored: AtomicU64::new(0),
            barrier: AtomicU64::new(0),
            unsaved: Mutex::default(),
        })
    }

    /// What the log calls this volume.
    pub fn key(&self) -> (VolumeId, u64) {
        (self.volume, self.epoch)
    }

    /// Ask the log to make every change up to `seq` safe: see [`LocalLog::want`].
    pub fn want(&self, seq: u64) -> Option<Outcome> {
        self.log.want(self.volume, self.epoch, seq)
    }

    /// The bucket has every change up to here.
    pub fn stored_to(&self) -> u64 {
        self.stored.load(SeqCst)
    }

    /// Is it certain that the oldest change that is not in the bucket was made
    /// less than `d` ago? Also if there is none.
    pub fn younger_than(&self, d: Duration) -> bool {
        let u = self.unsaved();
        u.staged.or(u.first).is_none_or(|at| at.is_within(d))
    }

    /// For the metrics: how long the oldest change has waited for the bucket, and
    /// the bytes of all records that wait.
    pub fn waiting(&self) -> (Duration, u64) {
        let u = self.unsaved();
        let age = u.staged.or(u.first).map_or(Duration::ZERO, |at| at.age());
        (age, u.bytes + u.staged_bytes)
    }

    /// Every change so far is in the commit that is being staged. If that fails
    /// and is done again, the changes are as old as before.
    pub(crate) fn staged(&self) {
        let mut u = self.unsaved();
        let first = u.first.take();
        u.staged = u.staged.or(first);
        u.staged_bytes += std::mem::take(&mut u.bytes);
    }

    fn changed(&self, bytes: usize) {
        let mut u = self.unsaved();
        u.first.get_or_insert_with(Stamp::now);
        u.bytes += bytes as u64;
    }

    fn unsaved(&self) -> MutexGuard<'_, Unsaved> {
        self.unsaved.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A commit of `epoch` with every change up to `seq` is known to be stored.
    pub fn stored(&self, epoch: u64, seq: u64) {
        self.stored.store(seq, SeqCst);
        {
            let mut u = self.unsaved();
            (u.staged, u.staged_bytes) = (None, 0);
        }
        self.log.committed(self.volume, epoch, seq);
    }

    /// The last change that the log did not get, or 0. Nothing from it on is
    /// confirmed by the log before a commit has it.
    pub fn last_barrier(&self) -> u64 {
        self.barrier.load(SeqCst)
    }
}

impl ChangeLog for VolumeLog {
    fn record(&self, seq: u64, head: &[u8], data: &[u8]) {
        self.changed(head.len() + data.len());
        let stored = self.stored.load(SeqCst);
        // If it refuses, whoever asks for this change hears of it.
        let _ = (self.log).append(self.volume, self.epoch, seq, stored, head, data);
    }

    fn barrier(&self, seq: u64) {
        self.changed(0);
        self.barrier.store(seq, SeqCst);
    }
}

/// Which commits set the mark, and whether the log may confirm changes. Sends
/// no requests, so that the model test can drive it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub(crate) struct MarkState {
    /// The log that gets the changes.
    log: Option<LogId>,
    /// The mark is to be cleared, by the first commit that has this change.
    clear: Option<u64>,
    /// Every manifest that may be the newest has our mark with our epoch.
    safe: bool,
}

impl MarkState {
    pub fn new(log: LogId) -> MarkState {
        MarkState {
            log: Some(log),
            ..MarkState::default()
        }
    }

    pub fn holds(&self) -> bool {
        let safe = self.safe || wrong(Wrong::MarkTooLate);
        self.log.is_some() && self.clear.is_none() && safe
    }

    /// `last`: the last change so far.
    pub fn unmark(&mut self, last: Option<u64>) {
        self.clear = last;
    }

    pub fn mark_again(&mut self) {
        self.clear = None;
    }

    /// Is the mark to be cleared?
    pub fn clears(&self) -> bool {
        self.clear.is_some()
    }

    /// Decides whether `next`, which is complete but for that, gets the mark:
    /// once for each commit, before it is sent. It has every change up to `seq`
    /// and was staged at `secs`.
    pub fn plan(&mut self, next: &mut Manifest, seq: Option<u64>, secs: u64) {
        // A change that is not in this commit may have been confirmed before it
        // was decided to clear the mark.
        let keeps = |seq| match wrong(Wrong::ClearTooEarly) {
            true => self.clear.is_none(),
            false => self.clear.is_none_or(|at| seq < at),
        };
        // Without a change in this epoch nothing can have been confirmed, and
        // nobody would clear the mark again.
        let changed = |seq: &u64| *seq > 0 || wrong(Wrong::MarkWithoutChange);
        next.log = match (self.log, seq.filter(changed)) {
            // Nothing comes after the last commit before a move.
            _ if next.successor.is_some() => None,
            (Some(log), Some(seq)) if keeps(seq) => Some(LogMark {
                log,
                epoch: next.epoch,
                seq,
                change: next.change_counter,
                time: secs,
            }),
            _ => None,
        };
        // Before it is sent: nobody may ever learn that it was stored.
        if next.log.is_none() && !wrong(Wrong::UnsafeTooLate) {
            self.safe = false;
        }
        if next.log.is_some() && wrong(Wrong::SafeWhenSent) {
            self.safe = true;
        }
    }

    /// The commit that was planned last is known to be stored.
    pub fn stored(&mut self, marked: bool) {
        if marked {
            self.safe = true;
        } else if wrong(Wrong::UnsafeTooLate) {
            self.safe = false;
        }
    }
}

/// Rules that the model (`mark_model.rs`) breaks one at a time, to see that it
/// would notice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wrong {
    /// The log confirms before a commit with the mark is stored.
    MarkTooLate,
    /// It confirms once such a commit was planned.
    SafeWhenSent,
    /// The next commit clears the mark, whatever changes it has.
    ClearTooEarly,
    /// The log confirms until the commit without the mark is known to be stored.
    UnsafeTooLate,
    /// A mark in an epoch without a change.
    MarkWithoutChange,
    /// A takeover says nothing of a loss.
    NoLoss,
    /// A node takes a volume over without its own log.
    LoseOwn,
    /// The time in the mark is that of the plan, after the upload.
    #[cfg(test)]
    TimeOfThePlan,
}

#[cfg(not(test))]
pub(crate) fn wrong(_: Wrong) -> bool {
    false
}

#[cfg(test)]
thread_local! {
    pub(crate) static WRONG: std::cell::Cell<Option<Wrong>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn wrong(rule: Wrong) -> bool {
    WRONG.get() == Some(rule)
}
