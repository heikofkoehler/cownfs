//! Replies from the log of this node: which changes it may confirm, and who
//! hears of it. docs/architecture.md has the rules ("What a reply stands
//! for"), docs/local-log-design.md the reasons.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::Duration;

use churnfs_core::engine::{Fs, FsError, TxgCoord};
use churnfs_object::local_log::{LocalLog, LogNotify, LogStatus, Outcome, VolumeId, Why};
use churnfs_object::{NodeLog, ObjectVolume, VolumeLog};

/// What a reply to a synced change stands for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Durability {
    /// The change is on the disk of this node. Another node that takes the
    /// volume over may lose the last seconds.
    Local,
    /// The change is in the bucket.
    #[default]
    S3,
}

/// How often [`LocalReplies::watch`] looks whether the log is ready, and whether
/// its disk has failed.
const LOOK: Duration = Duration::from_secs(1);

/// Only tests have others than the default.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// The log confirms nothing for a volume whose oldest change has waited so
    /// long for the bucket. So a takeover loses no more than that. Commits begin
    /// at most so far apart, if there are changes.
    pub unsaved: Duration,
    /// Who has waited so long for the log asks for a commit too.
    pub slow: Duration,
    /// A volume without a change for so long gets a manifest without the mark,
    /// and then a takeover knows that nothing is lost.
    pub quiet: Duration,
}

impl Default for Limits {
    fn default() -> Limits {
        Limits {
            unsaved: Duration::from_secs(10),
            slow: Duration::from_secs(1),
            quiet: Duration::from_secs(60),
        }
    }
}

/// Why the log refused, for the metrics: the place in [`LocalReplies::refused`].
const WHY: [&str; 5] = ["gap", "full", "given_up", "old_epoch", "too_large"];

fn number(why: Why) -> usize {
    match why {
        Why::Gap => 0,
        Why::Full => 1,
        Why::GivenUp => 2,
        Why::OldEpoch => 3,
        Why::TooLarge => 4,
    }
}

/// The log of this node as its volumes use it for replies. There is one for
/// the process, also at the level `s3` and before there is a log.
pub struct LocalReplies {
    level: Durability,
    pub(crate) limits: Limits,
    node: OnceLock<(Arc<NodeLog>, String)>,
    /// Why there is no log, and whether that is what was asked for.
    why_not: Mutex<Option<(String, bool)>>,
    /// The log said that it confirms nothing more.
    given_up: AtomicBool,
    /// Tells [`Self::watch`] of that.
    bell: Mutex<Option<mpsc::Sender<()>>>,
    /// Volumes with somebody who waits for the log, by ID and epoch. None of
    /// the many others has an entry. Nothing is called while this is locked.
    seats: Mutex<HashMap<(VolumeId, u64), Seat>>,
    by_log: AtomicU64,
    by_bucket: AtomicU64,
    refused: [AtomicU64; WHY.len()],
}

/// The highest change and ticket that somebody waits for.
struct Seat {
    coord: Weak<TxgCoord>,
    seq: u64,
    id: u64,
}

impl Seat {
    /// A commit has to answer.
    fn ask(&self) {
        if let Some(coord) = self.coord.upgrade() {
            coord.ask(self.id);
        }
    }
}

impl Default for LocalReplies {
    fn default() -> LocalReplies {
        LocalReplies {
            level: Durability::S3,
            limits: Limits::default(),
            node: OnceLock::new(),
            why_not: Mutex::default(),
            given_up: AtomicBool::new(false),
            bell: Mutex::default(),
            seats: Mutex::default(),
            by_log: AtomicU64::new(0),
            by_bucket: AtomicU64::new(0),
            refused: Default::default(),
        }
    }
}

impl LocalReplies {
    /// Made before the log, which needs it to tell what became of changes.
    pub fn new(level: Durability, limits: Limits) -> Arc<LocalReplies> {
        Arc::new(LocalReplies {
            level,
            limits,
            ..LocalReplies::default()
        })
    }

    pub fn level(&self) -> Durability {
        self.level
    }

    /// Changes may be confirmed by `log`, which is in `dir`, from the moment when
    /// it is ready. The caller promises that the next start of this node repeats
    /// what the log has. Once.
    pub fn use_log(&self, log: Arc<NodeLog>, dir: &str) {
        let _ = self.node.set((log, dir.to_string()));
    }

    /// There will be no log, and why: a text that goes on after "because".
    /// `asked`: nobody wanted one.
    pub fn no_log(&self, why: &str, asked: bool) {
        *self.why_not() = Some((why.to_string(), asked));
    }

    fn why_not(&self) -> MutexGuard<'_, Option<(String, bool)>> {
        self.why_not.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Why there will never be a log. None: there is one, or it may still come.
    fn never(&self) -> Option<(String, bool)> {
        let told = self.why_not().clone();
        told.or_else(|| Some((self.node.get()?.0.why_not()?, false)))
    }

    /// Give `say` the level that holds ([`Self::describe`]) once it is known, and
    /// again when it changes. While it can change, one thread waits for that, for
    /// the whole process. Call it once.
    pub fn watch(self: &Arc<Self>, say: impl Fn(&str) + Send + 'static) {
        let (bell, rings) = mpsc::channel();
        *self.bell() = Some(bell);
        let mut told = None;
        let mut look = move |local: &LocalReplies| {
            let used = local.in_use_for_now();
            // Without a disk that only hangs: it could come and go every second.
            let text = used.map(|_| local.level_text(false));
            if text.is_some() && text != told {
                say(text.as_deref().unwrap_or_default());
                told = text;
            }
            used
        };
        let mut used = look(self);
        let weak = Arc::downgrade(self);
        // What is not used now never will be.
        if used == Some(false) {
            return;
        }
        std::thread::spawn(move || {
            while used != Some(false) {
                // The bell rings if the log refuses a change for that. Nothing tells
                // when it is ready, or has failed while nobody waited.
                if rings.recv_timeout(LOOK) == Err(mpsc::RecvTimeoutError::Disconnected) {
                    return;
                }
                let Some(local) = weak.upgrade() else {
                    return;
                };
                local.look_at_disk();
                used = look(&local);
            }
        });
    }

    /// Is the log in use? None: not yet, but it may still come. Once false it
    /// stays so.
    fn in_use_for_now(&self) -> Option<bool> {
        if self.in_use() {
            return Some(true);
        }
        let never = self.level == Durability::S3 || self.has_given_up() || self.never().is_some();
        never.then_some(false)
    }

    fn bell(&self) -> MutexGuard<'_, Option<mpsc::Sender<()>>> {
        self.bell.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Also one that may not confirm anything.
    fn opened(&self) -> Option<Arc<LocalLog>> {
        self.node.get()?.0.current()
    }

    /// The log, if it may confirm changes now.
    fn log(&self) -> Option<Arc<LocalLog>> {
        if self.level == Durability::S3 || self.has_given_up() {
            return None;
        }
        self.node.get()?.0.ready()
    }

    /// Has the log given up? It tells only who asks it for a change. Not after
    /// [`Self::ends`]: then it is closed.
    fn look_at_disk(&self) {
        let asks = !self.has_given_up() && self.bell().is_some();
        if asks && self.opened().is_some_and(|log| log.given_up().is_some()) {
            self.give_up();
        }
    }

    pub fn in_use(&self) -> bool {
        self.log().is_some()
    }

    pub(crate) fn has_given_up(&self) -> bool {
        self.given_up.load(SeqCst)
    }

    /// Give the changes of `fs`, which is `v`, to the log, if that is in use and
    /// does not have them yet. False: that failed, and the volume stays as it is.
    pub(crate) fn attach(&self, fs: &mut Fs, v: &ObjectVolume) -> bool {
        let Some(log) = self.log().filter(|_| v.log().is_none()) else {
            return true;
        };
        let e = match v.attach_log(fs, log) {
            // It may be about to move, and that may fail: ask again then.
            Ok(()) | Err(FsError::Fenced) => return true,
            Err(e) => e,
        };
        let why = format!("{e}");
        let volume = v.vol_id().to_string();
        let fields = [("volume", &*volume), ("why", &*why)];
        crate::log::warn("the changes of the volume do not go to the log", &fields);
        false
    }

    /// Somebody waits for ticket `id` of `coord`, which change `seq` of `v` can
    /// settle too. Call it without the lock of the `Fs`.
    pub(crate) fn expect(&self, v: &VolumeLog, coord: &Arc<TxgCoord>, id: u64, seq: u64) {
        if seq <= coord.logged_to() {
            return;
        }
        // The log forgets a volume that has everything in the bucket.
        if seq <= v.stored_to() {
            return coord.logged(seq);
        }
        let key = v.key();
        {
            let mut seats = self.seats();
            let seat = seats.entry(key).or_insert_with(|| Seat {
                coord: Arc::downgrade(coord),
                seq,
                id,
            });
            (seat.seq, seat.id) = (seat.seq.max(seq), seat.id.max(id));
        }
        // The seat first, or the answer could come before it.
        match v.want(seq) {
            None => {}
            Some(Outcome::SafeTo(n)) => {
                // Somebody else may have got the same answer and taken the seat.
                coord.logged(n);
                self.safe(key, n);
            }
            Some(Outcome::Refused(why)) => {
                self.refuse(key, why);
                coord.ask(id);
            }
        }
    }

    fn safe(&self, key: (VolumeId, u64), n: u64) {
        let coord = {
            let mut seats = self.seats();
            let Some(seat) = seats.get(&key) else {
                return;
            };
            let coord = Weak::clone(&seat.coord);
            if n >= seat.seq {
                seats.remove(&key);
                shrink(&mut seats);
            }
            coord
        };
        if let Some(coord) = coord.upgrade() {
            coord.logged(n);
        }
    }

    fn refuse(&self, key: (VolumeId, u64), why: Why) {
        self.refused[number(why)].fetch_add(1, Relaxed);
        if why == Why::GivenUp {
            return self.give_up();
        }
        let seat = {
            let mut seats = self.seats();
            let seat = seats.remove(&key);
            shrink(&mut seats);
            seat
        };
        seat.iter().for_each(Seat::ask);
    }

    /// The log confirms nothing more, so nobody gets an answer from it.
    fn give_up(&self) {
        let all = {
            let mut seats = self.seats();
            self.given_up.store(true, SeqCst);
            std::mem::take(&mut *seats)
        };
        all.values().for_each(Seat::ask);
        // Taken, since the log can fail only once.
        if let Some(bell) = self.bell().take() {
            let _ = bell.send(());
        }
    }

    fn seats(&self) -> MutexGuard<'_, HashMap<(VolumeId, u64), Seat>> {
        self.seats.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// For how many volumes somebody waits for the log.
    pub fn waiting(&self) -> usize {
        self.seats().len()
    }

    /// A reply to a change of a volume in a bucket is sent: because the log has
    /// the change, or the bucket.
    pub(crate) fn count(&self, by_log: bool) {
        let n = if by_log {
            &self.by_log
        } else {
            &self.by_bucket
        };
        n.fetch_add(1, Relaxed);
    }

    /// Replies confirmed by the log, and by the bucket.
    pub fn confirmed(&self) -> [u64; 2] {
        [&self.by_log, &self.by_bucket].map(|n| n.load(Relaxed))
    }

    /// How often the log refused, by reason.
    pub fn refused(&self) -> [(&'static str, u64); WHY.len()] {
        std::array::from_fn(|i| (WHY[i], self.refused[i].load(Relaxed)))
    }

    /// The numbers of the log, also of one that has given up, and for how long its
    /// disk has been busy.
    pub fn status(&self) -> Option<(LogStatus, Duration)> {
        let log = self.opened()?;
        Some((log.status(), log.sync_running().unwrap_or_default()))
    }

    /// The server stops, and closes the log. That it is not used any more then is
    /// no news.
    pub fn ends(&self) {
        *self.bell() = None;
    }

    /// Write what is left, and end the log. False if that failed or takes longer
    /// than `limit`, because the disk hangs. Nothing is lost by that. Not before
    /// [`churnfs_object::NodeLease::stop_clean`], which does it itself.
    pub fn close(&self, limit: Duration) -> bool {
        self.ends();
        let closed = self.opened().map_or(Ok(()), |log| log.close_within(limit));
        if let Err(e) = &closed {
            eprintln!("shutdown: the log was not closed: {e}");
        }
        closed.is_ok()
    }

    /// Has the log kept somebody waiting for so long that changes ask for a commit at
    /// once? It may still answer first.
    pub(crate) fn disk_hangs(&self) -> bool {
        let running = self.log().and_then(|log| log.sync_running());
        running.is_some_and(|time| time >= self.limits.slow)
    }

    /// Why changes wait for the bucket although they should not. None: they do not,
    /// or that is what was asked for.
    pub fn trouble(&self) -> Option<String> {
        match self.without_log() {
            Some((why, asked)) => (!asked).then(|| format!("the local log is not in use: {why}")),
            None => (self.disk_hangs()).then(|| "the disk of the local log does not answer".into()),
        }
    }

    fn without_log(&self) -> Option<(String, bool)> {
        if self.level == Durability::S3 {
            return None;
        }
        self.look_at_disk();
        if self.in_use() {
            return None;
        }
        if self.has_given_up() {
            let status = self.status().and_then(|(s, _)| s.not_used);
            let why = status.unwrap_or_else(|| "the log has given up".into());
            return Some((why, false));
        }
        let not_yet = || ("the log is not ready yet".into(), false);
        Some(self.never().unwrap_or_else(not_yet))
    }

    /// The level that holds, and whether the disk of the log hangs.
    pub fn describe(&self) -> String {
        self.level_text(self.disk_hangs())
    }

    fn level_text(&self, hangs: bool) -> String {
        match (self.without_log(), self.level, self.node.get()) {
            (Some((why, _)), ..) => format!("s3, because {why}: changes wait for the bucket"),
            (None, Durability::Local, Some((_, dir))) => {
                let but = match hangs {
                    true => ", but its disk does not answer: changes wait for the bucket",
                    false => "",
                };
                format!("local, log in {dir}{but}")
            }
            _ => "s3, as asked".into(),
        }
    }
}

/// Many volumes can wait at once, and seldom do.
fn shrink(seats: &mut HashMap<(VolumeId, u64), Seat>) {
    if seats.capacity() > 1024 && seats.len() < seats.capacity() / 8 {
        seats.shrink_to(seats.len() * 2);
    }
}

impl LogNotify for LocalReplies {
    /// On the thread that writes the log, which must not wait.
    fn logged(&self, volume: VolumeId, epoch: u64, what: Outcome) {
        match what {
            Outcome::SafeTo(n) => self.safe((volume, epoch), n),
            Outcome::Refused(why) => self.refuse((volume, epoch), why),
        }
    }
}
