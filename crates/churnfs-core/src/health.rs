//! When the object store does not answer: which errors mean that, and who
//! waits for it. An outage must not become an error for an application, and
//! nobody may lose a lock because of it. `docs/architecture.md` has the rule.

use std::cell::Cell;
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use crate::block::{BlockDevice, FaultInjector, RecordedOp};
use crate::volume::VolumeSink;
use crate::{wanted, Block};

/// Marks an error as an outage: the store gave no answer, or one that says
/// nothing about the data. The same request can succeed later. Only the code
/// that talks to a store makes it.
#[derive(Debug)]
struct Unavailable(String);

impl std::fmt::Display for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Unavailable {}

/// An error that says the store is not available.
pub fn unavailable(kind: io::ErrorKind, msg: impl Into<String>) -> io::Error {
    io::Error::new(kind, Unavailable(msg.into()))
}

/// Was `e`, or the error that led to it, made by [`unavailable`]?
pub fn is_outage(e: &io::Error) -> bool {
    let mut next = e.get_ref().map(|e| e as &(dyn std::error::Error + 'static));
    while let Some(e) = next {
        if e.is::<Unavailable>() {
            return true;
        }
        next = match e.downcast_ref::<io::Error>() {
            // Its source() leaves out the error it was made from.
            Some(e) => e.get_ref().map(|e| e as _),
            None => e.source(),
        };
    }
    false
}

/// First and longest pause between two tries during an outage.
const PAUSES: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(5));

/// Pauses between tries: 100 ms, then twice as long each time, up to 5 s.
pub struct Pauses(Duration);

impl Default for Pauses {
    fn default() -> Self {
        Self(PAUSES.0)
    }
}

impl Pauses {
    /// Sleep for the next pause, but no longer than until `stop` says so.
    pub fn sleep(&mut self, stop: impl Fn() -> bool) {
        let end = Instant::now() + self.0;
        self.0 = (self.0 * 2).min(PAUSES.1);
        while !stop() {
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            std::thread::sleep(left.min(PAUSES.0));
        }
    }
}

/// Who waits for the store now. One for all volumes of a server process: a
/// client has one lease for all of them.
#[derive(Default)]
pub struct StoreHealth {
    waits: Mutex<Waits>,
    stopping: AtomicBool,
}

#[derive(Default)]
struct Waits {
    now: usize,
    /// When a client was last kept waiting.
    last: Option<Instant>,
}

/// One wait for the store, until it is dropped.
pub struct Hold(Arc<StoreHealth>);

impl Drop for Hold {
    fn drop(&mut self) {
        let mut w = self.0.waits.lock().unwrap();
        w.last = Some(Instant::now());
        w.now -= 1;
    }
}

impl StoreHealth {
    /// Somebody waits for the store until the result is dropped.
    pub fn hold(self: &Arc<Self>) -> Hold {
        self.waits.lock().unwrap().now += 1;
        Hold(Arc::clone(self))
    }

    /// A request was refused because of the store.
    pub fn touch(&self) {
        self.waits.lock().unwrap().last = Some(Instant::now());
    }

    /// Number of waits that go on now.
    pub fn waits(&self) -> usize {
        self.waits.lock().unwrap().now
    }

    /// When a client lease that would end at `expiry` really ends: not while
    /// somebody waits for the store, nor for one more `lease` after that. A
    /// client may not have been able to renew it.
    pub fn lease_end(&self, expiry: Instant, now: Instant, lease: Duration) -> Instant {
        let w = self.waits.lock().unwrap();
        match w.last {
            _ if w.now > 0 => expiry.max(now + lease),
            Some(last) => expiry.max(last + lease),
            None => expiry,
        }
    }

    /// The server stops: end all waits.
    pub fn stop(&self) {
        self.stopping.store(true, SeqCst);
    }

    pub fn stopping(&self) -> bool {
        self.stopping.load(SeqCst)
    }
}

thread_local! {
    static PATIENT: Cell<usize> = const { Cell::new(0) };
}

/// While `f` runs, reads of an object volume by this thread wait until the
/// store answers instead of failing.
pub fn patiently<T>(f: impl FnOnce() -> T) -> T {
    struct Leave;
    impl Drop for Leave {
        fn drop(&mut self) {
            PATIENT.with(|p| p.set(p.get() - 1));
        }
    }
    PATIENT.with(|p| p.set(p.get() + 1));
    let _leave = Leave;
    f()
}

/// Is this thread inside [`patiently`]?
pub(crate) fn is_patient() -> bool {
    PATIENT.with(|p| p.get()) > 0
}

/// The device of an object volume, which waits out an outage for callers
/// inside [`patiently`]. Others get the error. Inside
/// [`crate::wanted::Wanted::without_store`] it does not ask the store at all.
pub(crate) struct PatientDevice {
    me: Weak<Self>,
    dev: Arc<dyn BlockDevice>,
    /// None if the volume is open read-only.
    sink: Option<Arc<dyn VolumeSink>>,
    health: Mutex<Arc<StoreHealth>>,
}

impl PatientDevice {
    pub(crate) fn new(dev: Arc<dyn BlockDevice>, sink: Option<Arc<dyn VolumeSink>>) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            dev,
            sink,
            health: Mutex::default(),
        })
    }

    pub(crate) fn shared(&self) -> Arc<Self> {
        self.me.upgrade().expect("somebody reads from it")
    }

    pub(crate) fn set_health(&self, health: Arc<StoreHealth>) {
        *self.health.lock().unwrap() = health;
    }

    pub(crate) fn health(&self) -> Arc<StoreHealth> {
        Arc::clone(&self.health.lock().unwrap())
    }

    /// Is it pointless to wait for the store?
    pub(crate) fn given_up(&self) -> bool {
        self.sink.as_ref().is_some_and(|s| s.gone()) || self.health().stopping()
    }

    fn wait_for(&self, mut read: impl FnMut() -> io::Result<()>) -> io::Result<()> {
        let mut pauses = Pauses::default();
        let mut hold = None;
        loop {
            let e = match read() {
                Err(e) if is_outage(&e) => e,
                done => return done,
            };
            let health = self.health();
            health.touch();
            if !is_patient() || self.given_up() {
                return Err(e);
            }
            hold.get_or_insert_with(|| health.hold());
            pauses.sleep(|| self.given_up());
        }
    }
}

impl BlockDevice for PatientDevice {
    fn block_count(&self) -> u64 {
        self.dev.block_count()
    }
    fn read_block(&self, n: u64, buf: &mut Block) -> io::Result<()> {
        self.read_blocks(n, buf)
    }
    fn read_blocks(&self, start: u64, buf: &mut [u8]) -> io::Result<()> {
        match wanted::read(self, start, buf) {
            Some(done) => done,
            None => self.wait_for(|| self.dev.read_blocks(start, buf)),
        }
    }
    fn read_cached(
        &self,
        start: u64,
        buf: &mut [u8],
        missing: &mut Vec<Range<u64>>,
    ) -> io::Result<()> {
        self.dev.read_cached(start, buf, missing)
    }
    fn write_block(&self, n: u64, buf: &Block) -> io::Result<()> {
        self.dev.write_block(n, buf)
    }
    fn write_many(&self, blocks: &[(u64, Block)]) -> io::Result<()> {
        self.dev.write_many(blocks)
    }
    fn sync(&self) -> io::Result<()> {
        self.dev.sync()
    }
    fn committed_live(&self, visit: &mut dyn FnMut(u64, &[u64; 8])) -> io::Result<Option<u64>> {
        let mut generation = None;
        self.wait_for(|| {
            generation = self.dev.committed_live(visit)?;
            Ok(())
        })?;
        Ok(generation)
    }
    fn lock_exclusive(&self) -> io::Result<()> {
        self.dev.lock_exclusive()
    }
    fn unlock(&self) -> io::Result<()> {
        self.dev.unlock()
    }
    fn set_faults(&self, faults: FaultInjector) {
        self.dev.set_faults(faults)
    }
    fn clear_faults(&self) {
        self.dev.clear_faults()
    }
    fn arm_recorder(&self) {
        self.dev.arm_recorder()
    }
    fn recorder_handle(&self) -> Option<Arc<Mutex<Vec<RecordedOp>>>> {
        self.dev.recorder_handle()
    }
    fn take_recording(&self) -> Vec<RecordedOp> {
        self.dev.take_recording()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::FsError;
    use crate::store::StoreError;

    #[test]
    fn an_outage_is_found_below_other_errors() {
        let e = unavailable(io::ErrorKind::TimedOut, "no answer");
        assert_eq!(
            (e.kind(), e.to_string()),
            (io::ErrorKind::TimedOut, "no answer".into())
        );
        assert!(is_outage(&e));
        let e = io::Error::other(io::Error::other(e));
        assert!(is_outage(&e));
        let e = FsError::Store(StoreError::Io(e));
        assert!(e.is_outage());
        assert!(is_outage(&io::Error::other(e)));

        for e in [
            io::Error::from(io::ErrorKind::TimedOut),
            io::Error::from_raw_os_error(libc::EIO),
            io::Error::other("no answer"),
        ] {
            assert!(!is_outage(&e), "{e}");
            assert!(!FsError::Store(StoreError::Io(e)).is_outage());
        }
        assert!(!FsError::Fenced.is_outage());
    }

    #[test]
    fn a_lease_ends_one_lease_after_the_last_wait() {
        let health = Arc::new(StoreHealth::default());
        let lease = Duration::from_secs(90);
        let now = Instant::now() + Duration::from_secs(1000);
        let past = now - Duration::from_secs(1);
        // Without an outage nothing changes.
        assert_eq!(health.lease_end(past, now, lease), past);

        let (a, b) = (health.hold(), health.hold());
        assert_eq!(health.waits(), 2);
        drop(a);
        assert_eq!(health.lease_end(past, now, lease), now + lease);
        drop(b);
        assert_eq!(health.waits(), 0);
        // `now` is long after the waits.
        assert_eq!(health.lease_end(past, now, lease), past);
        let soon = Instant::now();
        assert!(health.lease_end(soon, soon, lease) >= soon + lease - Duration::from_secs(1));
        // It never gets shorter.
        let late = soon + lease * 5;
        assert_eq!(health.lease_end(late, soon, lease), late);
        health.touch();
        assert!(health.lease_end(soon, soon, lease) >= soon + lease);
    }

    /// Fails its first reads.
    struct Down(Mutex<usize>);

    impl BlockDevice for Down {
        fn block_count(&self) -> u64 {
            1
        }
        fn read_block(&self, _: u64, _: &mut Block) -> io::Result<()> {
            let mut left = self.0.lock().unwrap();
            if *left == 0 {
                return Ok(());
            }
            *left -= 1;
            Err(unavailable(io::ErrorKind::Other, "down"))
        }
        fn write_block(&self, _: u64, _: &Block) -> io::Result<()> {
            Ok(())
        }
        fn sync(&self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn only_patient_callers_wait() {
        let dev = PatientDevice::new(Arc::new(Down(Mutex::new(3))), None);
        let mut buf = [0; crate::BLOCK_SIZE];
        assert!(is_outage(&dev.read_block(0, &mut buf).unwrap_err()));
        patiently(|| dev.read_block(0, &mut buf)).unwrap();
        dev.read_block(0, &mut buf).unwrap();

        // Also after a panic inside.
        let dev = PatientDevice::new(Arc::new(Down(Mutex::new(usize::MAX))), None);
        let _ = std::panic::catch_unwind(|| patiently(|| panic!("inside")));
        dev.read_block(0, &mut buf).unwrap_err();

        // The end of the server ends the wait.
        let health = Arc::new(StoreHealth::default());
        dev.set_health(Arc::clone(&health));
        std::thread::scope(|s| {
            let waiter = s.spawn(|| patiently(|| dev.read_block(0, &mut [0; crate::BLOCK_SIZE])));
            while health.waits() == 0 {
                std::thread::yield_now();
            }
            health.stop();
            assert!(is_outage(&waiter.join().unwrap().unwrap_err()));
        });
        assert_eq!(health.waits(), 0);
    }
}
