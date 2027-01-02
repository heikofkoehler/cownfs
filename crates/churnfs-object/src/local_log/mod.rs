//! The log of a node on its own disk: one file after the other with the
//! changes of all its volumes, so that many replies share one sync.
//!
//! Why it is built like this is in `docs/local-log-design.md`, the layout of its files
//! in `docs/storage-layout.md`.
//!
//! It knows volumes, epochs, `seq` and bytes, not what the bytes mean. Each
//! volume counts its changes: `seq` goes up by one with each, within an epoch.
//! A change that the log does not get leaves a gap, and nothing behind a gap is
//! ever reported as safe, until the bucket has the changes up to there.
//!
//! **What "safe" rests on.** [`Outcome::SafeTo`] is sent after the frame with
//! the records was written and its file synced. The file had its full length,
//! filled with zeros, and its name before that, both synced. Nothing is ever
//! written after a failed write or sync, and nothing behind a frame that may be
//! torn. `recover.rs` says how the end of the log is told from damage.
//!
//! **Threads.** One writer for the process, and a helper that lives only while
//! it fills a new segment. One mutex guards all bookkeeping. It is held to copy
//! a record or to take a batch, never during a write, a sync or a call of
//! [`LogNotify`], so callers may hold the lock of their volume.

use std::io;
use std::path::Path;
use std::sync::{mpsc, Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::Duration;

mod disk;
mod frame;
#[cfg(any(test, feature = "sparse-mem"))]
pub mod fuzz;
mod recover;
#[cfg(any(test, feature = "sparse-mem"))]
pub mod sim;
mod state;
#[cfg(test)]
mod tests;
mod writer;

pub use disk::{AlignedBuf, Disk, DiskFile, LockIdentity};
use frame::{IdFile, Ids};
pub use recover::{Found, Recovered, Verdict};
use state::{State, Stop};

/// Random, made with the directory and again after damage. It is also a secret:
/// without it nobody can write something into a file that looks like a frame.
pub type LogId = [u8; 16];
/// The uuid of a volume.
pub type VolumeId = [u8; 16];

/// A place in the log: the end of a frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Place {
    pub segno: u64,
    pub pos: u32,
}

/// What the last beat of this node's session said about its log. The caller
/// gets it from the session object.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LastBeat {
    pub log: LogId,
    /// Where the last synced frame ended.
    pub synced: Place,
    /// The checksum of that frame: two copies of a directory can reach the same
    /// place with different ones.
    pub crc: u32,
}

#[derive(Clone, Debug)]
pub struct LogOptions {
    /// Most bytes of segments. At least 256 MiB are used.
    pub size: u64,
    /// Allow a disk that may be gone with the machine or the container.
    pub may_vanish: bool,
}

impl Default for LogOptions {
    fn default() -> Self {
        LogOptions {
            size: 8 << 30,
            may_vanish: false,
        }
    }
}

#[derive(Debug)]
pub enum OpenError {
    /// Another process has this log.
    Locked,
    /// The directory may be gone after a restart, or cannot be synced.
    NoDiskThatLasts(String),
    /// The log was written by another build and still has records. Stop that
    /// build cleanly first.
    OtherVersion {
        found: u16,
    },
    /// Damaged at every one of several thousand starts.
    TooOftenDamaged,
    Io(io::Error),
}

impl From<io::Error> for OpenError {
    fn from(e: io::Error) -> Self {
        OpenError::Io(e)
    }
}

impl std::fmt::Display for OpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OpenError::Locked => write!(f, "another process uses this directory"),
            OpenError::NoDiskThatLasts(why) => {
                write!(
                    f,
                    "the directory may not outlast the machine or the container: {why}"
                )
            }
            OpenError::OtherVersion { found } => write!(
                f,
                "the log has version {found} and records that may be needed, this build writes \
                 version {}: stop the old build cleanly first",
                frame::VERSION
            ),
            OpenError::TooOftenDamaged => write!(f, "the log was damaged at each of many starts"),
            OpenError::Io(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for OpenError {}

/// What became of the records of one volume.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Every change of the epoch up to this one survives a power cut, on this
    /// disk or in the bucket.
    SafeTo(u64),
    /// The log will not confirm what was asked for. The change is not lost:
    /// the bucket has to confirm it.
    Refused(Why),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Why {
    /// A change before this one, or this one, is not in the log.
    Gap,
    /// The log has its full size, the disk is full, or too much waits in memory.
    Full,
    /// A write or a sync failed, or the log is closed. It stays so until the
    /// next start.
    GivenUp,
    /// The volume has a newer epoch.
    OldEpoch,
    /// The record is longer than 4 MiB.
    TooLarge,
}

/// Hears what became of records. There is one for the process, not one for each
/// volume.
pub trait LogNotify: Send + Sync {
    /// Called from the writer thread without a lock. It must not wait, since
    /// all volumes wait for this thread, and must not panic.
    fn logged(&self, volume: VolumeId, epoch: u64, what: Outcome);
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogStatus {
    /// Files of the log, and how many of them hold something that is needed.
    pub segments: usize,
    pub needed: usize,
    /// The most files that it may have.
    pub most: usize,
    pub bytes_on_disk: u64,
    /// Since the start.
    pub records: u64,
    pub frames: u64,
    pub syncs: u64,
    /// For writing and syncing those frames.
    pub sync_time: Duration,
    pub bytes_written: u64,
    /// Records that are in memory only.
    pub bytes_waiting: usize,
    /// Volumes with something in the log or on its way there.
    pub volumes: usize,
    /// Why the log confirms nothing at the moment.
    pub not_used: Option<String>,
}

/// Limits. Only tests have others than [`Sizes::real`].
#[derive(Clone, Copy, Debug)]
struct Sizes {
    segment: u32,
    /// Largest frame with everything in it.
    frame: usize,
    /// Of a frame for one volume while others wait.
    share: usize,
    record: usize,
    /// Records of a volume that nobody waits for are written from here on.
    idle: usize,
    /// All records in memory.
    waiting: usize,
    /// Notes in one frame.
    notes: usize,
    /// Most files, and below how many none is deleted.
    files: usize,
    keep: usize,
}

impl Sizes {
    fn real(log: u64) -> Sizes {
        const MIB: usize = 1 << 20;
        let segment = 64 * MIB as u32;
        Sizes {
            segment,
            frame: 8 * MIB,
            share: MIB,
            record: 4 * MIB,
            idle: MIB,
            waiting: 64 * MIB,
            notes: MIB / frame::NOTE,
            files: (log / u64::from(segment)).clamp(4, 1 << 20) as usize,
            keep: 4,
        }
    }
}

/// The locked directory. The lock is held until this, or the [`LocalLog`] made
/// from it, is gone.
pub struct LogDir {
    disk: Arc<dyn Disk>,
    identity: LockIdentity,
    ids: Ids,
    /// The file `id` was made just now, so nobody has used this ID.
    fresh: bool,
    sizes: Sizes,
    may_vanish: bool,
}

/// See [`LogDir::held`].
pub struct LogLock {
    _disk: Arc<dyn Disk>,
}

impl LogDir {
    /// Locks the directory, and makes it if there is none. Reads no segment, so
    /// the caller can go on with its session before the log is read.
    pub fn lock(dir: &Path, options: &LogOptions) -> Result<LogDir, OpenError> {
        let real = disk::RealDisk::lock(dir, options.may_vanish)?;
        let (ids, fresh) = Self::read_ids(&real, || real.sync_parents())?;
        Ok(LogDir {
            identity: real.identity(ids.ids[0])?,
            disk: Arc::new(real),
            ids,
            fresh,
            sizes: Sizes::real(options.size),
            may_vanish: options.may_vanish,
        })
    }

    /// On a disk of a test. The segments are small: each start fills one.
    #[cfg(any(test, feature = "sparse-mem"))]
    pub fn on(disk: Arc<dyn Disk>, options: &LogOptions) -> Result<LogDir, OpenError> {
        const KIB: usize = 1 << 10;
        let segment = 2048 * KIB as u32;
        let sizes = Sizes {
            segment,
            frame: 512 * KIB,
            share: 128 * KIB,
            record: 256 * KIB,
            idle: 128 * KIB,
            files: (options.size / u64::from(segment)).clamp(4, 1 << 20) as usize,
            ..Sizes::real(options.size)
        };
        let mut dir = Self::with_sizes(disk, sizes)?;
        dir.may_vanish = options.may_vanish;
        Ok(dir)
    }

    #[cfg(any(test, feature = "sparse-mem"))]
    fn with_sizes(disk: Arc<dyn Disk>, sizes: Sizes) -> Result<LogDir, OpenError> {
        let (ids, fresh) = Self::read_ids(&*disk, || Ok(()))?;
        let identity = LockIdentity {
            log: ids.ids[0],
            boot: "test".into(),
            dev: 0,
            ino: 0,
        };
        Ok(LogDir {
            disk,
            identity,
            ids,
            fresh,
            sizes,
            may_vanish: false,
        })
    }

    /// As if the machine had been started again, or were another one.
    #[cfg(any(test, feature = "sparse-mem"))]
    pub fn on_boot(mut self, boot: &str) -> LogDir {
        self.identity.boot = boot.into();
        self
    }

    /// Reads the file `id`, and writes one if there is none that can be read.
    fn read_ids(
        disk: &dyn Disk,
        new_dir: impl FnOnce() -> io::Result<()>,
    ) -> Result<(Ids, bool), OpenError> {
        let found = match disk.open(ID) {
            Ok(file) => {
                let mut buf = AlignedBuf::new(frame::padded(frame::MAX_ID_FILE + 1));
                // A sector that cannot be read is damage like any other.
                let n = file.read_past_cache(0, &mut buf).unwrap_or(0);
                Some(Ids::decode(&buf[..n]))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        let new = disk::random_id()?;
        let unused = Some(Place::default());
        let ids = match found {
            Some(IdFile::Ids(ids)) => return Ok((ids, false)),
            Some(IdFile::OtherVersion {
                found,
                empty: false,
            }) => return Err(OpenError::OtherVersion { found }),
            Some(IdFile::OtherVersion { empty: true, .. }) => Ids {
                closed: unused,
                ids: vec![new],
                past: Vec::new(),
            },
            None if !disk.list()?.iter().any(|n| segment_of(n).is_some()) => Ids {
                closed: unused,
                ids: vec![new],
                past: Vec::new(),
            },
            // The file was there before the first segment was.
            None | Some(IdFile::Damaged) => Ids {
                closed: None,
                ids: vec![new, frame::UNKNOWN],
                past: Vec::new(),
            },
        };
        new_dir()?;
        write_ids(disk, &ids)?;
        Ok((ids, true))
    }

    /// See [`LogOptions::may_vanish`].
    pub fn may_vanish(&self) -> bool {
        self.may_vanish
    }

    pub fn identity(&self) -> &LockIdentity {
        &self.identity
    }

    /// The lock, for as long as this lives, whatever becomes of the log.
    pub fn held(&self) -> LogLock {
        LogLock {
            _disk: Arc::clone(&self.disk),
        }
    }

    /// Is or was `id` the ID of this log? If the file `id` was damaged, this reads
    /// the start of each segment.
    pub fn has(&self, id: &LogId) -> io::Result<bool> {
        recover::has(self, id)
    }

    /// Reads the log and starts its writer. `last` is the last beat of the
    /// session that used this log, if there is one. This can take a minute if the log
    /// is full and the disk slow.
    ///
    /// The log has a new ID afterwards if records may be missing
    /// ([`Verdict`]): the session has to be told.
    pub fn recover(
        self,
        last: Option<LastBeat>,
        notify: Arc<dyn LogNotify>,
    ) -> Result<(LocalLog, Recovered), OpenError> {
        let (mut writer, recovered) = recover::recover(self, last, notify)?;
        let core = writer.core.clone();
        writer.prepare();
        let thread = std::thread::Builder::new()
            .name("local-log".into())
            .spawn(move || writer.run())?;
        Ok((
            LocalLog {
                core,
                thread: Mutex::new(Some(thread)),
            },
            recovered,
        ))
    }
}

const ID: &str = "id";
const ID_NEW: &str = "id.new";
const SPARE: &str = "spare";

fn segment_name(segno: u64) -> String {
    format!("log-{segno:016x}")
}

/// The number in the name of a segment. Numbers that no log reaches are not ours.
fn segment_of(name: &str) -> Option<u64> {
    let segno = u64::from_str_radix(name.strip_prefix("log-")?, 16).ok()?;
    (segno < 1 << 62 && segment_name(segno) == name).then_some(segno)
}

/// Does `dir` have a log? This changes nothing. False if it cannot be read.
pub fn is_there(dir: &Path) -> bool {
    let is_ours = |name: &str| name == ID || segment_of(name).is_some();
    std::fs::read_dir(dir).is_ok_and(|mut files| {
        files.any(|f| f.is_ok_and(|f| f.file_name().to_str().is_some_and(is_ours)))
    })
}

/// Replaces the file `id`. A crash leaves the old or the new one.
fn write_ids(disk: &dyn Disk, ids: &Ids) -> io::Result<()> {
    remove_if_there(disk, ID_NEW)?;
    let file = disk.create(ID_NEW)?;
    file.write_at(0, &ids.encode())?;
    file.sync()?;
    disk.rename(ID_NEW, ID)?;
    disk.sync_dir()
}

fn remove_if_there(disk: &dyn Disk, name: &str) -> io::Result<()> {
    match disk.remove(name) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// The running log. Dropping it is like a crash, [`LocalLog::close`] is a clean
/// end.
pub struct LocalLog {
    core: Arc<Core>,
    thread: Mutex<Option<JoinHandle<io::Result<()>>>>,
}

impl LocalLog {
    /// Goes into the mark of each manifest and into the session.
    pub fn id(&self) -> LogId {
        self.core.state().id
    }

    /// Takes change `seq` of a volume. Its record is `head` and then `data`,
    /// which are copied; this never waits for the disk. So it can be called under the lock of the volume, which is
    /// what gives the records their order.
    ///
    /// `stored` is the newest `seq` of this epoch of which the caller knows that
    /// it is in the bucket, or the one before the first change of the epoch.
    /// The log keeps nothing for a volume that has all its changes in the
    /// bucket, so it cannot know by itself whether there was a change before
    /// this one that it did not get.
    ///
    /// An error is no fault. It means that the log does not have the change,
    /// and refuses this and all later ones until `stored` or [`committed`]
    /// (Self::committed) covers it.
    pub fn append(
        &self,
        volume: VolumeId,
        epoch: u64,
        seq: u64,
        stored: u64,
        head: &[u8],
        data: &[u8],
    ) -> Result<(), Why> {
        self.core
            .with(|st| st.append(&volume, epoch, seq, stored, [head, data]))
    }

    /// Somebody waits for change `seq`. The answer is returned if it is known.
    /// With `None` it comes through [`LogNotify`]: one or more `SafeTo` until one
    /// reaches `seq`, or one `Refused`, which ends all waiting for this volume.
    #[must_use = "with an answer here none comes later"]
    pub fn want(&self, volume: VolumeId, epoch: u64, seq: u64) -> Option<Outcome> {
        let now = self.core.disk.now();
        self.core.with(|st| st.want(&volume, epoch, seq, now))
    }

    /// The bucket has all changes of this epoch up to `up_to`, and nothing of an
    /// earlier epoch is needed any more. Their records are dropped.
    ///
    /// Never call this for a takeover manifest: changes that were replayed are
    /// not in it, and the log may be the only place that has them.
    pub fn committed(&self, volume: VolumeId, epoch: u64, up_to: u64) {
        self.core.with(|st| st.cover(&volume, epoch, up_to));
    }

    /// None of the records that recovery has found for this volume is needed any
    /// more: they may not be replayed, or were put somewhere else. Those that
    /// this process has written stay.
    ///
    /// This drops the records of **all** epochs that were found, so decide for
    /// the volume, by its newest manifest, and never for one [`Found`]: after a
    /// second crash there can be records of two epochs, and the newer ones say
    /// nothing about the older ones, which may be needed.
    pub fn release(&self, volume: VolumeId) {
        self.core.with(|st| {
            let Some(v) = st.volumes.get(&volume) else {
                return;
            };
            if let Some(epoch) = v.recovered {
                st.cover(&volume, epoch, u64::MAX);
            }
        });
    }

    /// Writes the first frame since the start. It has a random number, so from
    /// then on no other copy of this directory has the same frames, and a beat may
    /// name this log. False: there is no space now, ask again later. This waits
    /// for the disk.
    pub fn start_frame(&self) -> io::Result<bool> {
        let number = disk::random_id()?;
        let now = self.core.disk.now();
        let mut st = self.core.state();
        if !st.started && st.out.is_none() {
            if st.is_full(now) {
                return Ok(false);
            }
            (st.start, st.full, st.work) = (Some(number), None, true);
            self.core.wake.notify_one();
        }
        while !st.started && st.full.is_none() {
            if let Some(why) = &st.out {
                return Err(io::Error::other(why.clone()));
            }
            st = self.core.tried.wait(st).unwrap();
        }
        Ok(st.started)
    }

    /// What the next beat says of this log: ask before the beat is sent, since it
    /// must not say more than is on the disk. None before the
    /// [first frame](Self::start_frame). The segment of this place stays until
    /// [`beat_stored`](Self::beat_stored) is called for a later one.
    pub fn place_for_beat(&self) -> Option<LastBeat> {
        let mut st = self.core.state();
        if !st.started {
            return None;
        }
        let beat = LastBeat {
            log: st.id,
            synced: st.synced,
            crc: st.crc,
        };
        st.named.insert(beat.synced.segno);
        Some(beat)
    }

    /// A beat with `place` is known to be stored, so no earlier one is the last
    /// one any more.
    pub fn beat_stored(&self, place: &LastBeat) {
        self.core.with(|st| {
            let later = st.named.split_off(&place.synced.segno);
            if !st.named.is_empty() {
                st.try_again();
            }
            st.named = later;
        });
    }

    /// Was `id` the ID of this log before this start? It says so for an ID with
    /// which something was written. The answer does not change.
    pub fn had(&self, id: &LogId) -> bool {
        self.core.state().had.contains(id)
    }

    /// The volumes with records that are not known to be in the bucket, and the
    /// oldest segment that each needs. The one that holds the most comes first.
    pub fn held(&self) -> Vec<(VolumeId, u64)> {
        let st = self.core.state();
        let oldest = |v: &state::Volume| v.pins.iter().map(|p| p.segno).min();
        let needs = |v: &state::Volume| !v.pins.is_empty() || v.waiting() > 0 || v.writing;
        let volumes = st.volumes.iter().filter(|(_, v)| needs(v));
        let mut held: Vec<(VolumeId, u64)> = volumes
            .map(|(id, v)| (*id, oldest(v).unwrap_or(st.segno)))
            .collect();
        held.sort_unstable_by_key(|(id, segno)| (*segno, *id));
        held
    }

    /// What is left of the records that recovery has found.
    pub fn old_records(&self) -> Vec<Found> {
        recover::old_records(&self.core.state())
    }

    /// The place up to which everything is synced. Right after a start it is the
    /// end that was found.
    pub fn synced(&self) -> Place {
        self.core.state().synced
    }

    /// As [`place_for_beat`](Self::place_for_beat), but also without a first
    /// frame, and nothing is kept for it.
    #[cfg(any(test, feature = "sparse-mem"))]
    pub fn end_for_test(&self) -> LastBeat {
        let st = self.core.state();
        LastBeat {
            log: st.id,
            synced: st.synced,
            crc: st.crc,
        }
    }

    /// Has the writer done all it can, and told everybody of it? Also if it has given
    /// up, or has no space.
    #[cfg(any(test, feature = "sparse-mem"))]
    pub fn rests(&self) -> bool {
        let st = self.core.state();
        // One that confirms nothing more owes nobody an answer.
        st.rests && (!st.work || st.out.is_some())
    }

    /// For how long the disk has been busy with what somebody waits for.
    pub fn sync_running(&self) -> Option<Duration> {
        let since = self.core.state().busy?;
        Some(self.core.disk.now().saturating_sub(since))
    }

    pub fn status(&self) -> LogStatus {
        let st = self.core.state();
        LogStatus {
            needed: st.need.len(),
            most: self.core.sizes.files,
            bytes_waiting: st.waiting,
            volumes: st.volumes.len(),
            not_used: st
                .out
                .clone()
                .or_else(|| st.full.as_ref().map(|f| f.why.clone())),
            ..st.status.clone()
        }
    }

    /// The same for one volume.
    pub fn old_records_of(&self, volume: &VolumeId) -> Vec<Found> {
        recover::old_records_of(&self.core.state(), volume)
    }

    /// Why the log confirms nothing until the next start: its disk has failed, or it
    /// is closed.
    pub fn given_up(&self) -> Option<String> {
        self.core.state().out.clone()
    }

    /// Hands over the records that recovery has found, in order, from `from_seq`
    /// on and up to the first gap, or until `each` returns false. Returns the
    /// last `seq` that `each` got.
    pub fn read(
        &self,
        volume: VolumeId,
        log: LogId,
        epoch: u64,
        from_seq: u64,
        each: &mut dyn FnMut(u64, &[u8]) -> bool,
    ) -> Result<Option<u64>, ReadError> {
        recover::read(&self.core, volume, log, epoch, from_seq, each)
    }

    /// Writes what somebody waits for and ends the writer. If no volume needs a
    /// record any more, the log says so, and a build with another format can
    /// take the directory. The lock is free once this is dropped.
    pub fn close(&self) -> io::Result<()> {
        self.end(Stop::Close)
    }

    /// The same, but it waits at most `limit`, since the disk may hang. Nothing that
    /// was confirmed is lost by that.
    pub fn close_within(self: &Arc<Self>, limit: Duration) -> io::Result<()> {
        let (log, (done, closed)) = (Arc::clone(self), mpsc::channel());
        let close = move || {
            let result = log.close();
            // The caller may be the last who has the lock.
            drop(log);
            let _ = done.send(result);
        };
        std::thread::Builder::new()
            .name("log-close".into())
            .spawn(close)?;
        let hangs = || io::Error::new(io::ErrorKind::TimedOut, "its disk does not answer");
        closed.recv_timeout(limit).unwrap_or_else(|_| Err(hangs()))
    }

    fn end(&self, how: Stop) -> io::Result<()> {
        let Some(thread) = self.thread.lock().unwrap().take() else {
            return Ok(());
        };
        self.core.state().stop = how;
        self.core.wake.notify_one();
        thread
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("the log thread panicked")))
    }
}

impl Drop for LocalLog {
    fn drop(&mut self) {
        let _ = self.end(Stop::Now);
    }
}

/// Why [`LocalLog::read`] cannot say what the log has.
#[derive(Debug)]
pub enum ReadError {
    /// The records were released in this run, or a commit has them, so nobody can read
    /// them any more.
    Released,
    /// This process has written records of this epoch itself. They are not among
    /// those that recovery has found.
    WrittenHere,
    /// The disk does not give back any more what it gave at the start.
    Disk(io::Error),
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadError::Released => write!(f, "the log has released these records"),
            ReadError::WrittenHere => write!(f, "these records were written since the start"),
            ReadError::Disk(e) => write!(f, "reading the log: {e}"),
        }
    }
}

impl From<io::Error> for ReadError {
    fn from(e: io::Error) -> Self {
        ReadError::Disk(e)
    }
}

/// Shared by the callers and the writer.
struct Core {
    /// Holds the lock on the directory: so it is held until the writer and its
    /// helper are gone, whatever becomes of the [`LocalLog`].
    disk: Arc<dyn Disk>,
    notify: Arc<dyn LogNotify>,
    sizes: Sizes,
    state: Mutex<State>,
    wake: Condvar,
    /// The writer has done what it can, or has ended.
    tried: Condvar,
}

impl Core {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Changes the state, and wakes the writer if that made work for it.
    fn with<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        let mut st = self.state();
        let before = st.work;
        let r = f(&mut st);
        let wake = st.work && !before;
        drop(st);
        if wake {
            self.wake.notify_one();
        }
        r
    }
}

/// Rules that tests switch off one at a time, to see that they would notice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wrong {
    /// Records are reported although the name of their file is not safe.
    NoDirSync,
    /// The zeros of a new segment, and so its length, are not synced.
    ZerosNotSynced,
    /// The writer goes on after a failed sync.
    WriteOn,
    /// A segment is used again before a synced frame says that it may be.
    ReuseEarly,
    /// After a start the writer goes on behind a torn frame.
    SameSegment,
    /// Earlier log IDs are forgotten while their segments are still needed.
    IdFirst,
    /// Nobody looks for frames behind an invalid one.
    NoSearch,
    /// The place of the last beat is enough, whatever frame is there.
    NoChecksum,
    /// The segment that the last beat names is used again.
    ReuseNamed,
}

#[cfg(not(test))]
fn wrong(_: Wrong) -> bool {
    false
}

#[cfg(test)]
thread_local! {
    static WRONG: std::cell::Cell<Option<Wrong>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn wrong(rule: Wrong) -> bool {
    WRONG.get() == Some(rule)
}
