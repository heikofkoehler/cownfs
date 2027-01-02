//! When the object store does not answer: which errors mean that, and who
//! waits for it. An outage must not become an error for an application, and
//! nobody may lose a lock because of it. `docs/architecture.md` has the rule.
//!
//! If the store does answer, and says that it does not have an object, nobody
//! waits: that is a [`MissingObject`], and an error for whoever needs it.

use std::cell::Cell;
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use crate::block::{BlockDevice, Committed, FaultInjector, RecordedOp};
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

/// The first `T` in `e` or the errors that led to it.
fn find<T: std::error::Error + 'static>(e: &io::Error) -> Option<&T> {
    let mut next = e.get_ref().map(|e| e as &(dyn std::error::Error + 'static));
    while let Some(e) = next {
        if let Some(found) = e.downcast_ref::<T>() {
            return Some(found);
        }
        next = match e.downcast_ref::<io::Error>() {
            // Its source() leaves out the error it was made from.
            Some(e) => e.get_ref().map(|e| e as _),
            None => e.source(),
        };
    }
    None
}

/// Was `e`, or the error that led to it, made by [`unavailable`]?
pub fn is_outage(e: &io::Error) -> bool {
    find::<Unavailable>(e).is_some()
}

/// The store answers that it does not have an object that a volume needs.
/// Waiting does not help, so this is no outage. Only the code that talks to a
/// store makes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingObject {
    /// The volume that reads.
    pub volume: Arc<str>,
    /// `s3://<bucket>/<key>`, or the key if the bucket has no name.
    pub object: Arc<str>,
    /// The block that somebody wanted. None for a page of the segment table
    /// that was read for itself.
    pub block: Option<u64>,
}

impl std::fmt::Display for MissingObject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "volume {}: {} is missing", self.volume, self.object)?;
        match self.block {
            Some(n) => write!(f, ", block {n} needs it"),
            None => Ok(()),
        }
    }
}

impl std::error::Error for MissingObject {}

/// The error for `m`.
pub fn missing(m: MissingObject) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, m)
}

/// The object that is missing, if `e` or the error that led to it was made by
/// [`missing`].
pub fn missing_object(e: &io::Error) -> Option<&MissingObject> {
    find(e)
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
    /// Reads that failed because of a [`MissingObject`].
    missing_reads: AtomicU64,
    /// Write a log line about them.
    log_missing: AtomicBool,
    missing_log: Mutex<MissingLog>,
}

/// Which missing objects the log names: each once in [`MissingLog::WINDOW`],
/// and only so many. A file with many blocks in one of them, or many lost
/// objects, must not flood it.
#[derive(Default)]
struct MissingLog {
    since: Option<Instant>,
    named: Vec<Arc<str>>,
    /// The line that there are more was written.
    more: bool,
}

impl MissingLog {
    const WINDOW: Duration = Duration::from_secs(60);
    const MOST: usize = 20;

    /// The line to write about `m`, if any. There is no timer: the first call
    /// after the window begins a new one.
    fn line(&mut self, m: &MissingObject, now: Instant) -> Option<String> {
        let over = |since| now.saturating_duration_since(since) >= Self::WINDOW;
        if self.since.is_none_or(over) {
            *self = Self {
                since: Some(now),
                ..Self::default()
            };
        }
        if self.named.contains(&m.object) {
            return None;
        }
        if self.named.len() < Self::MOST {
            self.named.push(Arc::clone(&m.object));
            return Some(m.to_string());
        }
        let first = !std::mem::replace(&mut self.more, true);
        first.then(|| "more objects are missing, see churnfs_missing_object_reads_total".into())
    }
}

#[derive(Default)]
struct Waits {
    now: usize,
    /// When a client was last kept waiting.
    last: Option<Instant>,
    /// When a client was last kept out of a volume.
    kept_out: Option<Instant>,
}

impl Waits {
    /// The end of what lasts `length` after `last`, or longer.
    fn end(&self, last: Option<Instant>, end: Instant, now: Instant, length: Duration) -> Instant {
        match last {
            _ if self.now > 0 => end.max(now + length),
            Some(last) => end.max(last + length),
            None => end,
        }
    }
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

    /// A request was refused because its volume is not served now. The client
    /// may not be able to renew its lease, but the other volumes go on.
    pub fn keep_out(&self) {
        self.waits.lock().unwrap().kept_out = Some(Instant::now());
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
        w.end(w.last.max(w.kept_out), expiry, now, lease)
    }

    /// The same for the grace period of a volume, for which it does not matter
    /// who is kept out of the others.
    pub fn grace_end(&self, expiry: Instant, now: Instant, length: Duration) -> Instant {
        let w = self.waits.lock().unwrap();
        w.end(w.last, expiry, now, length)
    }

    /// Write missing objects to the log. A server does; a tool has a report
    /// of its own.
    pub fn log_missing(&self) {
        self.log_missing.store(true, SeqCst);
    }

    /// Something failed because of `m`: count it, and name it in the log.
    pub fn lost(&self, m: &MissingObject) {
        self.missing_reads.fetch_add(1, SeqCst);
        if self.log_missing.load(SeqCst) {
            let line = self.missing_log.lock().unwrap().line(m, Instant::now());
            if let Some(line) = line {
                eprintln!("{line}");
            }
        }
    }

    /// Number of reads that failed because an object is missing.
    pub fn missing_reads(&self) -> u64 {
        self.missing_reads.load(SeqCst)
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
    /// Inside [`reading_ahead`].
    static AHEAD: Cell<bool> = const { Cell::new(false) };
}

/// Run `f`, in which this thread reads more than somebody asked for. If an
/// object is missing, that is no loss yet, and not reported.
pub(crate) fn reading_ahead<T>(f: impl FnOnce() -> T) -> T {
    /// Also after a panic.
    struct Leave(bool);
    impl Drop for Leave {
        fn drop(&mut self) {
            AHEAD.set(self.0);
        }
    }
    let _leave = Leave(AHEAD.replace(true));
    f()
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

impl PatientDevice {
    /// Read from the device below, for a caller that decides itself what a
    /// missing object means.
    pub(crate) fn fetch(&self, start: u64, buf: &mut [u8]) -> io::Result<()> {
        self.wait_for(|| self.dev.read_blocks(start, buf))
    }
}

impl BlockDevice for PatientDevice {
    fn block_count(&self) -> u64 {
        self.dev.block_count()
    }
    fn read_block(&self, n: u64, buf: &mut Block) -> io::Result<()> {
        self.read_blocks(n, buf)
    }
    /// Reports a missing object, since here somebody needs it. Not if another
    /// node has the volume, which may have deleted it. What a commit reads of
    /// the segment table does not come this way: whoever runs the commit
    /// reports that.
    fn read_blocks(&self, start: u64, buf: &mut [u8]) -> io::Result<()> {
        let done = match wanted::read(self, start, buf) {
            Some(done) => done,
            None => self.fetch(start, buf),
        };
        if let Some(m) = done.as_ref().err().and_then(missing_object) {
            if !AHEAD.get() && !self.given_up() {
                self.health().lost(m);
            }
        }
        done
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
    fn committed_live(
        &self,
        visit: &mut dyn FnMut(u64, &[u64; 8]),
    ) -> io::Result<Option<Committed>> {
        let mut committed = None;
        self.wait_for(|| {
            committed = self.dev.committed_live(visit)?;
            Ok(())
        })?;
        Ok(committed)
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

    fn lost(object: &str) -> MissingObject {
        MissingObject {
            volume: "v".into(),
            object: object.into(),
            block: Some(7),
        }
    }

    #[test]
    fn a_missing_object_is_found_below_other_errors() {
        let e = missing(lost("s3://b/k"));
        let text = "volume v: s3://b/k is missing, block 7 needs it";
        assert_eq!(
            (e.kind(), e.to_string()),
            (io::ErrorKind::InvalidData, text.into())
        );
        let e = io::Error::other(io::Error::other(e));
        assert_eq!(missing_object(&e), Some(&lost("s3://b/k")));
        assert!(!is_outage(&e));
        let e = FsError::Store(StoreError::Io(e));
        assert!(!e.is_outage());
        assert_eq!(
            missing_object(&io::Error::other(e)),
            Some(&lost("s3://b/k"))
        );
        assert!(missing_object(&io::ErrorKind::NotFound.into()).is_none());
        let page = MissingObject {
            block: None,
            ..lost("k")
        };
        assert_eq!(page.to_string(), "volume v: k is missing");
    }

    #[test]
    fn the_log_names_a_missing_object_once_a_minute() {
        let mut log = MissingLog::default();
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let first = log.line(&lost("0"), at(0)).unwrap();
        assert_eq!(first, lost("0").to_string());
        assert_eq!(log.line(&lost("0"), at(59)), None);
        // Many others: a few are named, and then the metric.
        let lines: Vec<String> = (1..1000)
            .filter_map(|i| log.line(&lost(&i.to_string()), at(59)))
            .collect();
        assert_eq!(lines.len(), MissingLog::MOST);
        assert!(lines[MissingLog::MOST - 1].starts_with("more objects are missing"));
        assert_eq!(log.named.len(), MissingLog::MOST);
        assert_eq!(log.line(&lost("0"), at(60)), Some(first));

        let health = StoreHealth::default();
        (0..3).for_each(|_| health.lost(&lost("0")));
        assert_eq!(health.missing_reads(), 3);
    }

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
        // Who is kept out of a volume keeps its lease. Grace periods end.
        let health = Arc::new(StoreHealth::default());
        let soon = Instant::now();
        health.keep_out();
        assert!(health.lease_end(soon, soon, lease) >= soon + lease);
        assert_eq!(health.grace_end(soon, soon, lease), soon);
        health.touch();
        assert!(health.grace_end(soon, soon, lease) >= soon + lease);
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
