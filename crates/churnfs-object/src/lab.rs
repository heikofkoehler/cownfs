//! What a test of the whole server may change in this crate: the clock by which
//! nodes judge sessions, and single rules that it switches off to see that it
//! would notice ([`Rule`]). Only with the feature `sparse-mem`, which only
//! dev-dependencies turn on; without it the clock is the real one and no rule can
//! be off.
//!
//! Both are of the whole process, because the threads of a server have to see them.
//! So every test of a binary that has one with a [`Lab`] needs a [`Lab`].

use std::time::{Instant, SystemTime};

#[cfg(any(test, feature = "sparse-mem"))]
pub use simulated::{off, Lab};

/// Rules that a test of the whole server switches off one at a time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rule {
    /// The log of a node confirms only after a commit with its mark is stored.
    Mark,
    /// A replay is stored before the log confirms again.
    Epoch,
    /// What the log cannot take ends with a commit, before it goes on.
    Barrier,
    /// A log that lost something gets a new ID.
    NewId,
    /// Only the owner of a volume says that a change is durable.
    Lease,
    /// A takeover skips the numbers that the owner before may have used.
    Numbers,
}

/// Is `rule` switched off?
#[cfg(not(any(test, feature = "sparse-mem")))]
pub const fn off(_: Rule) -> bool {
    false
}

/// Now, by the clocks of this process or by those of a [`Lab`].
#[cfg(not(any(test, feature = "sparse-mem")))]
#[inline]
pub(crate) fn clocks() -> (Instant, SystemTime) {
    (Instant::now(), SystemTime::now())
}

#[cfg(any(test, feature = "sparse-mem"))]
pub(crate) fn clocks() -> (Instant, SystemTime) {
    simulated::clocks().unwrap_or_else(|| (Instant::now(), SystemTime::now()))
}

#[cfg(any(test, feature = "sparse-mem"))]
mod simulated {
    use std::sync::atomic::{AtomicU8, Ordering::SeqCst};
    use std::sync::{Mutex, MutexGuard};
    use std::time::{Duration, Instant, SystemTime};

    use super::Rule;

    /// Where the clocks stood when the [`Lab`] began, and the time since then.
    static CLOCKS: Mutex<Option<(Instant, SystemTime, Duration)>> = Mutex::new(None);
    /// 0: none.
    static OFF: AtomicU8 = AtomicU8::new(0);
    static ONE: Mutex<()> = Mutex::new(());

    /// A test that failed leaves nothing half done here.
    fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
        m.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// See [`super::off`].
    pub fn off(rule: Rule) -> bool {
        OFF.load(SeqCst) == rule as u8 + 1
    }

    pub(super) fn clocks() -> Option<(Instant, SystemTime)> {
        let clocks = *lock(&CLOCKS);
        clocks.map(|(at, wall, since)| (at + since, wall + since))
    }

    /// As long as this lives, time passes only when the test says so. There is one
    /// at a time: [`Self::enter`] waits for the one before.
    pub struct Lab {
        _one: MutexGuard<'static, ()>,
    }

    impl Lab {
        pub fn enter() -> Lab {
            let one = lock(&ONE);
            *lock(&CLOCKS) = Some((Instant::now(), SystemTime::now(), Duration::ZERO));
            Lab { _one: one }
        }

        /// Both clocks go on by `d`.
        pub fn pass(&self, d: Duration) {
            if let Some((_, _, since)) = &mut *lock(&CLOCKS) {
                *since += d;
            }
        }

        /// The time since [`Self::enter`].
        pub fn now(&self) -> Duration {
            lock(&CLOCKS).map_or(Duration::ZERO, |(_, _, since)| since)
        }

        /// Only this rule is off from now on, or none.
        pub fn switch_off(&self, rule: Option<Rule>) {
            OFF.store(rule.map_or(0, |r| r as u8 + 1), SeqCst);
        }
    }

    impl Drop for Lab {
        fn drop(&mut self) {
            self.switch_off(None);
            *lock(&CLOCKS) = None;
        }
    }
}
