//! Volume slots: what the server keeps per served volume.
//!
//! Every mode (image, read-only image, object volume, cluster node) serves
//! its volume through a [`VolumeSlot`]. A request finds the slot by the
//! volume uuid in its filehandle and keeps the `Arc` until the COMPOUND
//! ends, so that filesystem, gate and write verifier always come from the
//! same volume. A node without a volume has no slot, and a cluster node may have
//! several ([`Slots::max`]).
//!
//! Lock order: the table of [`Slots`] is a leaf, never held while a slot is
//! used; then [`VolumeSlot::large_change`], then one `VolumeSlot::fs`, then
//! what is inside the `Fs`. Nobody locks the `fs` of two slots. A planned move
//! waits for [`VolumeSlot::settling`] with `fs` locked, and takes that for a
//! moment only.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard};
use std::time::{Duration, Instant};

use churnfs_core::engine::Fs;
use churnfs_object::ObjectVolume;

use crate::local_log::LocalReplies;
use crate::server::ON_DEMAND;

/// A file in any volume: inode numbers repeat between volumes, and between the
/// live files of one and its snapshots. Sorted by volume first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FileKey {
    pub volume: [u8; 16],
    /// 0: a live file.
    pub snap: u32,
    pub ino: u64,
}

impl FileKey {
    /// A file that is in no snapshot.
    pub fn live(volume: [u8; 16], ino: u64) -> FileKey {
        FileKey {
            volume,
            snap: 0,
            ino,
        }
    }
}

/// One served volume. It lives as long as anyone holds the `Arc`; new
/// requests reach it only while it is in [`Slots`]. Made by
/// [`Shared::make_slot`](crate::server::Shared::make_slot).
pub struct VolumeSlot {
    /// Never changes; `fs` always has this uuid.
    uuid: [u8; 16],
    pub fs: RwLock<Fs>,
    /// Write verifier (RFC 7530 §16.8.3), returned by WRITE and COMMIT.
    /// Random per slot: a client that sees another one sends its UNSTABLE
    /// writes again.
    verifier: [u8; 8],
    /// None: an image, a read-only server or a test.
    volume: Option<Arc<ObjectVolume>>,
    /// The gate was closed by hand (a move, or the volume is gone).
    closed: AtomicBool,
    /// See [`Self::begin_stop`].
    stopping: AtomicBool,
    /// Txg sync interval, shared by all slots of the process.
    pub(crate) txg_interval_ms: Arc<AtomicU64>,
    /// The commit that the background thread tries now.
    commit: Mutex<CommitTry>,
    /// See [`Self::large_change`].
    pub(crate) large: Mutex<()>,
    /// The log of this node. It may confirm changes of this volume.
    pub(crate) local: Arc<LocalReplies>,
    /// It did not take them, and is not asked again.
    pub(crate) no_log: AtomicBool,
    /// See [`Self::settling`].
    settling: RwLock<()>,
}

/// The last change that the thread of a volume has seen, and when.
pub(crate) struct Rest {
    last: u64,
    since: Instant,
}

impl Default for Rest {
    fn default() -> Rest {
        Rest {
            last: 0,
            since: Instant::now(),
        }
    }
}

/// A commit that takes longer than this is taken for an outage, although no
/// request has failed yet. Clients renew their lease of 90 s after 60 s. So
/// the lease of one whose RENEW waits has 30 s left. A RENEW can wait behind a
/// request that changes something after a synced WRITE, and so spans two
/// commits: the one that runs and the next.
const OVERDUE: Duration = Duration::from_secs(10);

#[derive(Default)]
struct CommitTry {
    since: Option<Instant>,
    /// The store did not answer the last time.
    outage: bool,
    /// The last tries failed, and not for an outage.
    failing: bool,
}

impl VolumeSlot {
    pub(crate) fn new(
        fs: Fs,
        volume: Option<Arc<ObjectVolume>>,
        txg_interval_ms: Arc<AtomicU64>,
        local: Arc<LocalReplies>,
    ) -> Self {
        let mut verifier = [0u8; 8];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut verifier))
            .expect("/dev/urandom readable");
        VolumeSlot {
            uuid: fs.uuid(),
            fs: RwLock::new(fs),
            verifier,
            volume,
            closed: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            txg_interval_ms,
            commit: Mutex::default(),
            large: Mutex::default(),
            local,
            no_log: AtomicBool::new(false),
            settling: RwLock::default(),
        }
    }

    /// Give the changes to the log of this node, if it is ready only now.
    pub(crate) fn attach_log(&self) {
        let Some(v) = self.volume.as_ref().filter(|v| v.log().is_none()) else {
            return;
        };
        if self.no_log.load(Ordering::SeqCst) || !self.local.in_use() || self.stopping() {
            return;
        }
        if let Ok(mut fs) = self.fs.write() {
            if !self.local.attach(&mut fs, v) {
                self.no_log.store(true, Ordering::SeqCst);
            }
        }
    }

    /// The change that the log must have to confirm what `fs` shows now. None:
    /// only a commit can do that. `fs` is the one of this slot, and locked.
    pub(crate) fn may_log(&self, fs: &Fs) -> Option<u64> {
        let v = self.volume.as_ref()?;
        let log = v.log()?;
        if self.stopping() || !self.local.in_use() {
            return None;
        }
        let seq = fs.logged_state()?;
        // The volume was at rest. Under the lock, so that the last commit, which
        // takes the mark away for good, is not before this.
        if v.mark_clears() && seq > log.stored_to() {
            v.mark_again();
        }
        Some(seq)
    }

    /// May a reply go out for a change that the log has? Not that the volume is
    /// still ours: that is asked last ([`Self::unconfirmed`]).
    #[doc(hidden)]
    pub fn log_confirms(&self) -> bool {
        let young = |v: &Arc<ObjectVolume>| {
            let log = v.log();
            log.is_some_and(|log| log.younger_than(self.local.limits.unsaved))
        };
        !self.stopping() && (self.volume.as_ref()).is_some_and(|v| v.mark_holds() && young(v))
    }

    /// Commits begin so many ms apart. A client that was answered by the log asks for
    /// none and may be quiet afterwards. So nothing may wait longer for the bucket
    /// than the log confirms changes, whatever the interval of the server is.
    pub(crate) fn interval(&self) -> u64 {
        let interval = self.txg_interval_ms.load(Ordering::Relaxed);
        let log = self.volume.as_ref().and_then(|v| v.log());
        // Above are the values that tests give the thread.
        if log.is_none() || interval >= ON_DEMAND {
            return interval;
        }
        interval.min(self.local.limits.unsaved.as_millis() as u64)
    }

    /// Is a mark to be cleared, because nothing was changed for a while or the
    /// log confirms nothing more? `rest`: of the thread that asks this again and
    /// again.
    pub(crate) fn mark_is_idle(&self, fs: &Fs, rest: &mut Rest) -> bool {
        let Some(v) = self.volume.as_ref().filter(|v| v.log().is_some()) else {
            return false;
        };
        let last = fs.last_seq().unwrap_or(0);
        if last != rest.last {
            *rest = Rest {
                last,
                since: Instant::now(),
            };
        }
        let quiet = || v.is_marked() && rest.since.elapsed() >= self.local.limits.quiet;
        !v.mark_clears() && (self.local.has_given_up() || quiet())
    }

    /// Clear the mark with the next commit, if it is still idle. True: there is
    /// one to clear.
    pub(crate) fn clear_mark(&self, rest: &mut Rest) -> bool {
        let (Some(v), Ok(fs)) = (self.volume.as_ref(), self.fs.write()) else {
            return false;
        };
        if !self.mark_is_idle(&fs, rest) || self.stopping() {
            return false;
        }
        v.unmark(&fs);
        v.is_marked()
    }

    /// For a change that fetches very many blocks: only one at a time in each
    /// volume has them in memory. Never ask for this with the lock of `fs`.
    pub(crate) fn large_change(&self) -> MutexGuard<'_, ()> {
        self.large.lock().unwrap()
    }

    /// Hold this from the moment when it is known whether the commit of an OPEN
    /// has failed until its open is taken back. Whoever holds it waits neither
    /// for `fs` nor for a commit.
    pub(crate) fn settling(&self) -> RwLockReadGuard<'_, ()> {
        self.settling.read().unwrap_or_else(|e| e.into_inner())
    }

    #[cfg(test)]
    pub(crate) fn is_settling(&self) -> bool {
        self.settling.try_write().is_err()
    }

    /// Returns once no open is about to be taken back. From then on none will
    /// be, if all commits are made and the lock on `fs` keeps others out.
    pub(crate) fn wait_settled(&self) {
        drop(self.settling.write());
    }

    pub fn uuid(&self) -> [u8; 16] {
        self.uuid
    }

    pub fn verifier(&self) -> [u8; 8] {
        self.verifier
    }

    pub fn volume(&self) -> Option<&Arc<ObjectVolume>> {
        self.volume.as_ref()
    }

    /// The key of this volume's live file `ino`.
    pub fn key(&self, ino: u64) -> FileKey {
        FileKey::live(self.uuid, ino)
    }

    /// May requests for this volume be answered now? False while an object
    /// volume cannot confirm that it is still owned here (stale-read bound).
    /// Clients get NFS4ERR_DELAY meanwhile. False too once the server stops.
    pub fn serving(&self) -> bool {
        !self.closed.load(Ordering::SeqCst)
            && !self.stopping()
            && self.volume.as_ref().is_none_or(|v| v.serving())
    }

    /// The last commit comes next, so no change may be confirmed any more
    /// unless it is durable. Unlike [`Self::close_gate`], this is never taken
    /// back. A request changes the volume under the lock of `fs` and looks at
    /// this afterwards. If it is not set by then, the last commit, which takes
    /// the lock later, contains the change.
    fn begin_stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
    }

    pub(crate) fn stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    /// See [`ObjectVolume::unconfirmed`]. Also if the gate is closed: that
    /// happens when the session of the node is over, perhaps before the volume
    /// is marked as fenced.
    pub(crate) fn unconfirmed(&self) -> bool {
        self.volume.as_ref().is_some_and(|v| v.unconfirmed())
    }

    /// Will nothing be committed here any more, because another node has the
    /// volume or gets it?
    pub(crate) fn gone(&self) -> bool {
        let gone = |v: &Arc<ObjectVolume>| v.is_fenced() || v.handed_off();
        self.volume.as_ref().is_some_and(gone)
    }

    pub(crate) fn commit_begins(&self) {
        self.commit.lock().unwrap().since = Some(Instant::now());
    }

    pub(crate) fn commit_ended(&self, outage: bool) {
        let mut c = self.commit.lock().unwrap();
        (c.since, c.outage) = (None, outage);
        c.failing &= !outage;
    }

    /// The background thread gave up on a commit, or made one.
    pub(crate) fn set_failing(&self, failing: bool) {
        self.commit.lock().unwrap().failing = failing;
    }

    /// Do the commits of this volume fail although the store answers? Then it
    /// may help nobody to wait for the next one.
    pub fn commits_fail(&self) -> bool {
        let failing = self.commit.lock().unwrap().failing;
        failing && !self.store_is_away()
    }

    /// Does the store not answer the commits of this volume?
    pub(crate) fn store_is_away(&self) -> bool {
        let c = self.commit.lock().unwrap();
        c.outage || c.since.is_some_and(|t| t.elapsed() > OVERDUE)
    }

    pub fn close_gate(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }

    /// Take back [`Self::close_gate`]. The object volume still has its say.
    pub fn open_gate(&self) {
        self.closed.store(false, Ordering::SeqCst);
    }

    /// Swap in a newer generation of the same volume (replica, reload).
    /// Gives `new` back if it is another volume.
    pub fn swap_fs(&self, new: Fs) -> Result<(), Fs> {
        if new.uuid() != self.uuid {
            return Err(new);
        }
        self.fs.write().unwrap().replace_with(new);
        Ok(())
    }
}

/// The volumes this process serves, by uuid: one, or in a cluster as many as the
/// operator allows.
pub struct Slots {
    table: RwLock<Table>,
    max: AtomicUsize,
}

impl Default for Slots {
    fn default() -> Slots {
        Slots {
            table: RwLock::default(),
            max: AtomicUsize::new(1),
        }
    }
}

#[derive(Default)]
struct Table {
    by_uuid: HashMap<[u8; 16], Arc<VolumeSlot>>,
    /// See [`Slots::stop`].
    stopped: bool,
}

impl Slots {
    pub fn get(&self, uuid: &[u8; 16]) -> Option<Arc<VolumeSlot>> {
        self.table.read().unwrap().by_uuid.get(uuid).cloned()
    }

    /// How many volumes fit.
    pub fn max(&self) -> usize {
        self.max.load(Ordering::Relaxed)
    }

    pub(crate) fn set_max(&self, n: usize) {
        self.max.store(n, Ordering::Relaxed);
    }

    pub fn len(&self) -> usize {
        self.table.read().unwrap().by_uuid.len()
    }

    pub fn all(&self) -> Vec<Arc<VolumeSlot>> {
        let table = self.table.read().unwrap();
        table.by_uuid.values().cloned().collect()
    }

    /// Does this process serve nothing?
    pub fn is_empty(&self) -> bool {
        self.table.read().unwrap().by_uuid.is_empty()
    }

    /// The server stops: begin that in every slot, and take no new one.
    /// Returns the slots, which stay in the table.
    pub fn stop(&self) -> Vec<Arc<VolumeSlot>> {
        let mut table = self.table.write().unwrap();
        table.stopped = true;
        table.by_uuid.values().for_each(|s| s.begin_stop());
        table.by_uuid.values().cloned().collect()
    }

    /// Serve `slot`. Gives it back if there is no room ([`Self::max`]), if its
    /// volume is there already, and after [`Self::stop`].
    pub fn insert(&self, slot: Arc<VolumeSlot>) -> Result<(), Arc<VolumeSlot>> {
        let mut table = self.table.write().unwrap();
        let there = table.by_uuid.contains_key(&slot.uuid);
        if table.stopped || there || table.by_uuid.len() >= self.max() {
            return Err(slot);
        }
        table.by_uuid.insert(slot.uuid, slot);
        Ok(())
    }

    /// No new request reaches the slot after this. Those that hold it
    /// finish; close its gate first to stop them at their next operation.
    pub fn remove(&self, uuid: &[u8; 16]) -> Option<Arc<VolumeSlot>> {
        self.table.write().unwrap().by_uuid.remove(uuid)
    }

    /// [`Self::insert`] without the limit.
    #[cfg(test)]
    pub(crate) fn insert_another(&self, slot: Arc<VolumeSlot>) {
        let mut table = self.table.write().unwrap();
        table.by_uuid.insert(slot.uuid, slot);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::placeholder_fs;
    use churnfs_object::keys::test_id;

    fn new_slot() -> VolumeSlot {
        VolumeSlot::new(placeholder_fs(), None, Arc::default(), Arc::default())
    }

    fn slot() -> Arc<VolumeSlot> {
        Arc::new(new_slot())
    }

    #[test]
    fn the_table_holds_one_slot() {
        let slots = Slots::default();
        assert!(slots.is_empty() && slots.all().is_empty());
        let (a, b) = (slot(), slot());
        assert_ne!(a.uuid(), b.uuid());
        assert!(slots.insert(Arc::clone(&a)).is_ok());
        let back = slots.insert(Arc::clone(&b)).err().expect("a second slot");
        assert!(Arc::ptr_eq(&back, &b));
        assert!(Arc::ptr_eq(&slots.get(&a.uuid()).unwrap(), &a));
        assert!(slots.get(&b.uuid()).is_none());
        assert_eq!(slots.all().len(), 1);
        assert!(slots.remove(&b.uuid()).is_none());
        assert!(Arc::ptr_eq(&slots.remove(&a.uuid()).unwrap(), &a));
        assert!(slots.is_empty() && slots.get(&a.uuid()).is_none());
        assert!(slots.insert(b).is_ok());
    }

    #[test]
    fn the_table_holds_as_many_as_it_may() {
        let slots = Slots::default();
        slots.set_max(2);
        let (a, b, c) = (slot(), slot(), slot());
        assert!(slots.insert(Arc::clone(&a)).is_ok());
        // Another slot of the same volume.
        let uuid = a.uuid();
        let twin = Arc::new(VolumeSlot { uuid, ..new_slot() });
        let back = slots.insert(Arc::clone(&twin)).err().expect("a twin");
        assert!(Arc::ptr_eq(&back, &twin));
        assert!(Arc::ptr_eq(&slots.get(&uuid).unwrap(), &a));
        assert!(slots.insert(b).is_ok());
        let back = slots.insert(Arc::clone(&c)).err().expect("a third slot");
        assert!(Arc::ptr_eq(&back, &c));
        assert_eq!((slots.len(), slots.max()), (2, 2));
        slots.remove(&uuid);
        assert!(slots.insert(c).is_ok());
    }

    #[test]
    fn gate_and_verifier() {
        let (a, b) = (slot(), slot());
        assert!(a.serving());
        a.close_gate();
        assert!(!a.serving() && b.serving());
        a.open_gate();
        assert!(a.serving());
        assert_ne!(a.verifier(), b.verifier());
        assert_ne!(a.verifier(), [0; 8]);
        assert_ne!(a.key(7), b.key(7));
        assert_eq!(a.key(7), a.key(7));
    }

    #[test]
    fn a_stop_is_never_taken_back() {
        let slots = Slots::default();
        let (a, b) = (slot(), slot());
        assert!(slots.insert(Arc::clone(&a)).is_ok());
        let stopped = slots.stop();
        assert!(stopped.len() == 1 && Arc::ptr_eq(&stopped[0], &a));
        assert!(!a.serving());
        // As after a move that failed.
        a.close_gate();
        a.open_gate();
        assert!(!a.serving());
        // Nor does a takeover that ends late put a volume in.
        slots.remove(&a.uuid());
        let back = slots.insert(Arc::clone(&b)).err().expect("no slot");
        assert!(Arc::ptr_eq(&back, &b) && slots.all().is_empty());
    }

    /// Neither a slow commit nor a pause between two is an outage.
    #[test]
    fn a_commit_that_hangs_is_an_outage() {
        let s = slot();
        assert!(!s.store_is_away());
        s.commit_begins();
        assert!(!s.store_is_away());
        let begin = |ago| s.commit.lock().unwrap().since = Instant::now().checked_sub(ago);
        begin(OVERDUE / 2);
        assert!(!s.store_is_away());
        begin(OVERDUE * 2);
        assert!(s.store_is_away());
        s.commit_ended(true);
        assert!(s.store_is_away());
        // Still so while the next try runs.
        s.commit_begins();
        assert!(s.store_is_away());
        s.commit_ended(false);
        assert!(!s.store_is_away());
    }

    #[test]
    fn commits_that_fail_are_no_outage() {
        let s = slot();
        s.commit_begins();
        s.commit_ended(false);
        // It is tried again at once.
        assert!(!s.commits_fail());
        s.set_failing(true);
        assert!(s.commits_fail() && !s.store_is_away());
        // Still so during the next tries, unless one hangs.
        s.commit_begins();
        assert!(s.commits_fail());
        s.commit.lock().unwrap().since = Instant::now().checked_sub(OVERDUE * 2);
        assert!(!s.commits_fail());
        s.commit_ended(false);
        assert!(s.commits_fail());
        s.commit_ended(true);
        assert!(!s.commits_fail() && s.store_is_away());
        s.commit_ended(false);
        assert!(!s.commits_fail());
        s.set_failing(true);
        s.set_failing(false);
        assert!(!s.commits_fail());
    }

    /// An object volume closes the gate too, and opening it by hand does
    /// not overrule that.
    #[test]
    fn the_object_volume_has_its_say() {
        let bucket: Arc<dyn churnfs_object::Bucket> =
            Arc::new(churnfs_object::MemObjectStore::new());
        let (fs, sink) =
            churnfs_object::create_volume(bucket, "r", test_id("v"), "n1", 1024).unwrap();
        let s = VolumeSlot::new(fs, Some(Arc::clone(&sink)), Arc::default(), Arc::default());
        assert!(s.serving());
        sink.begin_handoff("n2").unwrap();
        assert!(!s.serving());
        s.close_gate();
        s.open_gate();
        assert!(!s.serving());
        assert!(sink.cancel_handoff());
        assert!(s.serving());
    }

    #[test]
    fn swap_takes_only_the_same_volume() {
        let s = slot();
        let gen = |s: &VolumeSlot| s.fs.read().unwrap().generation();
        let before = gen(&s);
        let mut other = placeholder_fs();
        other.create(1, b"f", 0o644, 0, 0).unwrap();
        other.commit().unwrap();
        let uuid = other.uuid();
        let back = s.swap_fs(other).err().expect("another volume");
        assert_eq!(back.uuid(), uuid);
        assert_eq!(s.fs.read().unwrap().uuid(), s.uuid());
        assert_eq!(gen(&s), before);

        // The newer generation of a volume goes in.
        let dev = Arc::new(churnfs_object::MemObjectDevice::new(1024));
        let old = Fs::format_on(Arc::clone(&dev) as _, 1024).unwrap();
        let s = VolumeSlot::new(old, None, Arc::default(), Arc::default());
        let before = gen(&s);
        let mut new = Fs::open_on(dev).unwrap();
        new.create(1, b"f", 0o644, 0, 0).unwrap();
        new.commit().unwrap();
        assert!(s.swap_fs(new).is_ok());
        assert!(gen(&s) > before);
    }
}
