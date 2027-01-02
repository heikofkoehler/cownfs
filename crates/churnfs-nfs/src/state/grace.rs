//! Grace periods (RFC 7530 §8.4), one for each volume: after its server
//! started again or another node took it over, clients reclaim what they had
//! open and locked, and nothing new is given out. What the other volumes of the
//! process do is not affected.
//!
//! Only a volume in its grace period has an entry here. A period ends by taking
//! the entry out, once and for good. So what was decided with the file locked
//! stays true: if somebody got a new lock there, no later reclaim is granted.
//!
//! There is no thread and no timer. Whoever asks for a volume ends its period
//! if it is over, and [`StateManager::end_grace_periods`] does that for those
//! that nobody asks for. It looks only at what is due.

use super::*;
use std::collections::BTreeSet;
use std::sync::atomic::AtomicUsize;
use std::sync::RwLock;

type Volume = [u8; 16];

/// Called once when a complete grace period is over, perhaps with parts of the
/// state and the filesystem locked: it must lock neither.
pub type Ended = Box<dyn FnOnce() + Send + Sync>;

/// What a client asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Asks {
    /// An open or a lock that it did not have before.
    New,
    ReclaimOpen,
    ReclaimLock,
}

struct Period {
    until: Instant,
    length: Duration,
    /// The takeover may have lost changes: locks are not given back.
    refuse_locks: bool,
    /// Since when the volume is being moved.
    frozen: Option<Instant>,
    /// See [`StateManager::grace_is_own`].
    own: bool,
    ended: Option<Ended>,
}

#[derive(Default)]
struct Table {
    by_volume: HashMap<Volume, Period>,
    /// Without those that are frozen.
    by_end: BTreeSet<(Instant, Volume)>,
    /// How many of them are [`Period::own`].
    own: usize,
}

impl Table {
    fn take(&mut self, volume: &Volume) -> Option<Period> {
        let period = self.by_volume.remove(volume)?;
        self.by_end.remove(&(period.until, *volume));
        self.own -= usize::from(period.own);
        Some(period)
    }
}

#[derive(Default)]
pub(super) struct Graces {
    /// How many entries there are. Mostly none, and then nobody locks the table.
    count: AtomicUsize,
    /// [`Table::own`].
    own: AtomicUsize,
    table: RwLock<Table>,
    /// For a test: the periods that [`StateManager::end_grace_periods`] looked at.
    #[cfg(test)]
    pub(super) looked: AtomicUsize,
    /// For a test: runs once between the first look of an OPEN or LOCK at the
    /// grace period and the lock on its file.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    pub(super) between: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Graces {
    fn change<R>(&self, f: impl FnOnce(&mut Table) -> R) -> R {
        let mut table = self.table.write().unwrap();
        let done = f(&mut table);
        if table.by_volume.is_empty() {
            // It had room for all volumes of the node if they came together.
            table.by_volume = HashMap::new();
        }
        self.count.store(table.by_volume.len(), Ordering::SeqCst);
        self.own.store(table.own, Ordering::SeqCst);
        done
    }

    fn is_empty(&self) -> bool {
        self.count.load(Ordering::SeqCst) == 0
    }

    /// For how many volumes the table has memory.
    #[cfg(test)]
    pub(super) fn room(&self) -> usize {
        self.table.read().unwrap().by_volume.capacity()
    }

    #[cfg(test)]
    pub(super) fn pause(&self) {
        let hook = self.between.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

impl StateManager {
    /// Begin the grace period of a volume, in place of the one that it may have.
    /// Before requests can reach the volume. `refuse_locks`: opens are given
    /// back in it and locks are not.
    pub fn begin_grace(
        &self,
        volume: &Volume,
        length: Duration,
        refuse_locks: bool,
        ended: Option<Ended>,
    ) {
        if length.is_zero() {
            self.forget_grace(volume);
            if let Some(ended) = ended {
                ended();
            }
            return;
        }
        let until = Instant::now() + length;
        self.graces.change(|table| {
            table.take(volume);
            table.by_end.insert((until, *volume));
            let period = Period {
                until,
                length,
                refuse_locks,
                frozen: None,
                own: false,
                ended,
            };
            table.by_volume.insert(*volume, period);
        });
    }

    /// This server had the volume before too. So a client that it does not know any
    /// more may have something to reclaim here, until the period ends.
    pub fn grace_is_own(&self, volume: &Volume) {
        self.graces.change(|table| {
            let Some(period) = table.by_volume.get_mut(volume) else {
                return;
            };
            if !std::mem::replace(&mut period.own, true) {
                table.own += 1;
            }
        });
    }

    /// Is there a period that [`Self::grace_is_own`] was said of?
    pub fn any_own_grace(&self) -> bool {
        self.graces.own.load(Ordering::SeqCst) > 0
    }

    pub fn in_grace(&self, volume: &Volume) -> bool {
        self.grace_of(volume).is_some()
    }

    /// Whether locks are refused in the grace period. None: the volume is not
    /// in one.
    fn grace_of(&self, volume: &Volume) -> Option<bool> {
        if self.graces.is_empty() {
            return None;
        }
        let now = Instant::now();
        let refuse_locks = {
            let table = self.graces.table.read().unwrap();
            let period = table.by_volume.get(volume)?;
            if period.frozen.is_some() || period.until > now {
                return Some(period.refuse_locks);
            }
            period.refuse_locks
        };
        let over = self.graces.change(|table| {
            if !table.by_volume.contains_key(volume) {
                return Some(None);
            }
            self.end_if_due(table, volume, now)
        });
        match over {
            Some(ended) => {
                if let Some(ended) = ended {
                    ended();
                }
                None
            }
            None => Some(refuse_locks),
        }
    }

    /// Takes a period out if it is over, and returns what to call then. Like a
    /// lease it does not end while the store does not answer, nor for its whole
    /// length after that: the clients could not reclaim. See also
    /// [`Self::keep_out`].
    fn end_if_due(
        &self,
        table: &mut Table,
        volume: &Volume,
        now: Instant,
    ) -> Option<Option<Ended>> {
        let period = table.by_volume.get_mut(volume)?;
        let end = self.health.grace_end(period.until, now, period.length);
        if period.frozen.is_some() {
            return None;
        }
        if end > now {
            table.by_end.remove(&(period.until, *volume));
            table.by_end.insert((end, *volume));
            period.until = end;
            return None;
        }
        table.take(volume).map(|period| period.ended)
    }

    /// A client was kept out of this volume, which is not served now. It keeps
    /// its lease, and if the volume is in its grace period, that lasts for its
    /// whole length from now on.
    pub fn keep_out(&self, volume: &Volume) {
        self.health.keep_out();
        // One that is over is not taken up again.
        if !self.in_grace(volume) {
            return;
        }
        self.graces.change(|table| {
            let Some(period) = table.by_volume.get_mut(volume) else {
                return;
            };
            // That of a frozen one is made longer when it goes on.
            let end = Instant::now() + period.length;
            if period.frozen.is_none() && end > period.until {
                table.by_end.remove(&(period.until, *volume));
                table.by_end.insert((end, *volume));
                period.until = end;
            }
        });
    }

    /// May a client get this now?
    pub(super) fn check_grace(&self, volume: &Volume, what: Asks) -> Result<(), NfsError> {
        let status = match (what, self.grace_of(volume)) {
            (Asks::New, Some(_)) => NFS4ERR_GRACE,
            (Asks::ReclaimOpen | Asks::ReclaimLock, None) => NFS4ERR_NO_GRACE,
            // Not NO_GRACE: until the period ends, that holds up all files that
            // the client has on this server.
            (Asks::ReclaimLock, Some(true)) => NFS4ERR_RECLAIM_BAD,
            _ => return Ok(()),
        };
        Err(NfsError::Status(status))
    }

    /// Ends the periods that are over, so that what follows from it does not
    /// wait for a request. Costs what there is to end.
    pub fn end_grace_periods(&self) {
        let now = Instant::now();
        while !self.graces.is_empty() {
            // One at a time: requests wait for the table.
            let over = self.graces.change(|table| {
                let (until, volume) = *table.by_end.first()?;
                #[cfg(test)]
                self.graces.looked.fetch_add(1, Ordering::Relaxed);
                (until <= now).then(|| self.end_if_due(table, &volume, now))
            });
            match over {
                None => return,
                Some(ended) => {
                    if let Some(ended) = ended.flatten() {
                        ended();
                    }
                }
            }
        }
    }

    /// When [`Self::end_grace_periods`] has something to do next. It can be
    /// later in the end, but not earlier.
    pub fn next_grace_end(&self) -> Option<Instant> {
        let table = self.graces.table.read().unwrap();
        table.by_end.first().map(|(until, _)| *until)
    }

    /// Ends the period of a volume now, as if its time was over. Only if nobody
    /// has anything to reclaim any more, since it also says that a loss is over.
    /// Returns whether there was one. Not while the volume is being moved.
    pub fn end_grace(&self, volume: &Volume) -> bool {
        let period = self.graces.change(|table| {
            let period = table.by_volume.get(volume)?;
            period.frozen.is_none().then(|| table.take(volume))?
        });
        let Some(period) = period else {
            return false;
        };
        if let Some(ended) = period.ended {
            ended();
        }
        true
    }

    /// The volume is about to move: from here on its period does not end.
    /// Returns whether it is in one, which the next owner must know.
    pub fn freeze_grace(&self, volume: &Volume) -> bool {
        if !self.in_grace(volume) {
            return false;
        }
        self.graces.change(|table| {
            let Some(period) = table.by_volume.get_mut(volume) else {
                return false;
            };
            table.by_end.remove(&(period.until, *volume));
            period.frozen.get_or_insert_with(Instant::now);
            true
        })
    }

    /// The volume stays after all. Its clients could not reclaim meanwhile, so
    /// the period is longer by that time.
    pub fn thaw_grace(&self, volume: &Volume) {
        self.graces.change(|table| {
            let Some(period) = table.by_volume.get_mut(volume) else {
                return;
            };
            if let Some(since) = period.frozen.take() {
                period.until += since.elapsed();
                table.by_end.insert((period.until, *volume));
            }
        });
    }

    /// As if the period of this volume had been until then.
    #[cfg(test)]
    pub(super) fn set_grace_end(&self, volume: &Volume, until: Instant) {
        self.graces.change(|table| {
            let period = table.by_volume.get_mut(volume).expect("a period");
            table.by_end.remove(&(period.until, *volume));
            period.until = until;
            if period.frozen.is_none() {
                table.by_end.insert((until, *volume));
            }
        });
    }

    /// The volume is gone from here. Its grace period was not complete.
    pub(super) fn forget_grace(&self, volume: &Volume) {
        if !self.graces.is_empty() {
            self.graces.change(|table| table.take(volume));
        }
    }

    /// Nobody has anything open or locked in this volume, and nobody may still
    /// reclaim. Asked once no request reaches it any more.
    pub fn at_rest(&self, volume: &Volume) -> bool {
        !self.in_grace(volume) && !self.has_opens(volume) && !self.has_locks(volume)
    }
}
