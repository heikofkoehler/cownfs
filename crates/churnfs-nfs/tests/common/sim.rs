//! A whole server, its store, its disk and its clock in one process, and one
//! client that makes one change after the other. What goes wrong, and when, comes
//! from a seed or from the test: [`Sim::act`] does one step, [`Sim::run`] random
//! ones, and both judge what is there afterwards. Three things are checked:
//!
//! - [`History`]: whoever opens the volume has one of the states that there were,
//!   and not an older one than the level of durability allows;
//! - [`Once`]: no number that a client may have seen stands for something else
//!   later, and no object of the store is made twice with different content;
//! - a process that is not the owner of the volume confirms nothing.
//!
//! [`crate::nodes::Ledger`] is for many clients at once in real time. Here there is
//! one request at a time, and time stands still but for [`Act::Pass`].
//!
//! # What a seed repeats
//!
//! Without a log of a node the same seed gives the same trace. With one the log
//! writes in a thread of its own. Which of its calls is the last one before a crash
//! ([`At::Disk`]), or the one that fails ([`Act::DiskFails`]), and what of it was
//! done by then, is almost always the same. If not, the steps after it may be others.
//! So it is if a manifest is lost while the log hangs: then it depends on speed whether
//! the next step sees the reply. After an outage of the store only the number of commits
//! differs.
//! IDs and times are others in each run: no step may depend on them.
//!
//! # What is not in here
//!
//! The cluster controller, grace periods, the real waiting for a silent owner,
//! housekeeping, more than one volume, and the times of files, which are real.
#![allow(dead_code)]

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Mutex, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use churnfs_core::engine::{Fs, FsError, Inode, FTYPE_DIR, FTYPE_FILE, FTYPE_SYMLINK, ROOT_INO};
use churnfs_core::txg::Synced;
use churnfs_nfs::cluster::placeholder_fs;
use churnfs_nfs::nfs4::{FATTR4_MODE, FATTR4_SIZE, FILE_SYNC4, NFS4_OK, UNSTABLE4};
use churnfs_nfs::server::{serve_concurrent_until, Shared, ON_DEMAND};
use churnfs_nfs::slot::VolumeSlot;
use churnfs_object::keys::test_id;
use churnfs_object::lab::Lab;
use churnfs_object::liveness::{break_session, read_session, Free, SessionObject};
use churnfs_object::local_log::sim::{Copy, Rng, SimDisk, Trouble};
use churnfs_object::{
    acquire_volume, create_volume, open_volume_read_only, Bucket, GcPolicy, LivenessPolicy, Loss,
    Manifest, ManifestLog, MemObjectStore, NodeLease, ObjectVolume, VolumeKeys,
};

use crate::common::{av_u32, av_u64, bind_free, establish_client_verifier, NfsClient, Ops, Reply};
use crate::nodes::{hash, Creates, Fate, Level, Line, Spoiled, ROOT, UNSAVED};

/// Nothing takes this long unless it hangs.
const LIMIT: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);
const HOUR: Duration = Duration::from_secs(3600);
/// For a request that waits for the store before it has changed anything, or for a
/// reply that the log may still give. Of real time.
const PATIENCE: Duration = Duration::from_secs(5);
/// So many looks, 1 ms apart, find that the log does not answer a request.
const LOOKS: u32 = 20;
/// The server does not open a volume without the log that its mark names.
const NO_LOG: &str = "and that log cannot be used";
const VOLUME: &str = "v";
const NAMES: u64 = 8;
const DIRS: u64 = 3;
const BLOCK: u64 = 4096;
const BLOCKS: u64 = 12;

// -- what there is to do -----------------------------------------------------

pub struct Options {
    pub seed: u64,
    pub nodes: usize,
    pub level: Level,
    /// Of [`Sim::run`].
    pub steps: usize,
    /// The size of the volume. The client never needs as many as there are by default.
    pub blocks: u64,
}

impl Options {
    pub fn new(seed: u64) -> Options {
        Options {
            seed,
            nodes: 2,
            level: Level::S3,
            steps: 60,
            blocks: 1 << 16,
        }
    }
}

/// One step. It takes place at the node that has the volume, and what it is done to
/// comes from the seed: something that exists, if there is anything.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Act {
    // One request of the client each.
    Create,
    Mkdir,
    Symlink,
    Link,
    Write {
        stable: u32,
    },
    CommitFile,
    Truncate,
    Chmod,
    Rename,
    Unlink,
    Rmdir,
    // Beside the server, in its `Fs`. No log can take these.
    Snapshot,
    DropSnapshot,
    /// Everything that there is.
    Commit,
    /// The thread of the server makes a commit by itself. It may be held
    /// ([`Act::Hold`]), and then requests can come while it is under way.
    CommitSoon,
    /// The mark is to be cleared by the next commit, as of a volume at rest.
    Unmark,
    /// The syncs of the owner's log do not end any more.
    Hang,
    /// All syncs go on.
    GoOn,
    /// Time passes, and every node that reaches the store beats.
    Pass(Duration),
    /// The process dies, and with `power` the machine too. If `at` is not now, it
    /// happens in the next request or opening, or after it if that does less.
    Crash {
        power: bool,
        at: At,
    },
    /// A call of the disk fails, or finds no space, and the process goes on. Counted
    /// as [`At::Disk`]; if there are fewer calls, it is a later one.
    DiskFails {
        at: u64,
        full: bool,
    },
    /// The node does not reach the store any more.
    Cut,
    /// All nodes reach it again.
    Heal,
    /// The dead process starts again on its disk. `proof`: nobody waits for its old
    /// session, because the disk proves that the process is dead.
    Start {
        proof: bool,
    },
    /// Another node takes the volume over, after the time that it has to wait.
    TakeOver,
    /// A planned move to another node.
    Move,
    /// A clean stop.
    Stop,
    /// Keep a copy of the disk.
    Copy,
    /// The disk is the copy again. Like the next two only of a dead process.
    PutBack,
    /// One bit of a file is another one, where something was written.
    Flip,
    /// The machine was started again.
    OtherBoot,
    /// The next manifest is under way until [`Act::LetGo`], also if its process
    /// dies. Only one of a request: steps that commit by themselves take this back.
    /// If nobody has the volume, it is the first one of the next owner. Does nothing
    /// if one is under way.
    Hold,
    /// The same for the next upload of data or pages. A commit has chosen its changes
    /// then, and its manifest is not built yet.
    HoldData,
    /// That of a dead process first, then that of the owner, then that of a former
    /// one.
    LetGo(Fate),
    /// A new change at a process that had the volume before the one that has it now.
    /// It must not be confirmed.
    AskFormer,
}

/// When a crash happens. Both numbers are counted from the begin of the next
/// request, or of the next opening of the volume if that comes first.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum At {
    Now,
    /// At this call of the disk that changes something. For [`Act::Start`] counted
    /// from the start of the process, so that it can be in the recovery of the log.
    Disk(u64),
    /// At this request to the store, which still has this fate.
    Store(u64, Fate),
}

/// How a process gets its session, and its log if it has one.
pub trait Start {
    fn lease(
        &self,
        line: Arc<dyn Bucket>,
        node: &str,
        disk: &SimDisk,
        boot: &str,
        policy: LivenessPolicy,
    ) -> io::Result<Started>;

    /// Before the volume gets its slot.
    fn prepare(&self, _: &mut Shared, _: &Started) {}

    /// Can a process that starts on the same disk go on without waiting for the
    /// session of the one before?
    fn proves(&self) -> bool {
        false
    }

    /// The end of the session of a process that has committed everything.
    fn stop(&self, started: &Started) {
        let _ = started.lease.stop();
    }
}

pub struct Started {
    pub lease: Arc<NodeLease>,
    /// As long as this is set, no sync of the log ends.
    pub hangs: Arc<AtomicBool>,
    /// Has the log nothing to do? Also if it has given up.
    pub quiet: Box<dyn Fn() -> bool + Send>,
    /// Does nothing of the process use the disk any more? Asked after everything
    /// else of it was dropped, so it must not keep anything alive.
    pub gone: Box<dyn Fn() -> bool + Send>,
    /// What has to live as long as the process.
    pub more: Box<dyn Any + Send>,
}

/// A node without a log.
pub struct Plain;

impl Start for Plain {
    fn lease(
        &self,
        line: Arc<dyn Bucket>,
        node: &str,
        _: &SimDisk,
        _: &str,
        policy: LivenessPolicy,
    ) -> io::Result<Started> {
        Ok(Started {
            lease: NodeLease::start(line, ROOT, node, policy)?,
            hangs: Arc::default(),
            quiet: Box::new(|| true),
            gone: Box::new(|| true),
            more: Box::new(()),
        })
    }
}

// -- what there is to see ----------------------------------------------------

/// Everything that a client can see of a volume at one moment, but for access
/// times.
#[derive(Clone, Debug, Default)]
pub struct Look {
    pub all: u64,
    /// By inode: the change attribute, and a hash of attributes and content.
    pub files: BTreeMap<u64, (u64, u64)>,
    /// A hash of each snapshot.
    pub snaps: BTreeMap<u64, u64>,
    pub names: Vec<Name>,
}

/// Names are for the client, which needs something to do its changes to.
impl PartialEq for Look {
    fn eq(&self, other: &Look) -> bool {
        (self.all, &self.files, &self.snaps) == (other.all, &other.files, &other.snaps)
    }
}

#[derive(Clone, Debug, Hash)]
pub struct Name {
    dir: u64,
    name: Vec<u8>,
    ino: u64,
    kind: u8,
}

type Entries = Vec<(Vec<u8>, u64, u8)>;

/// The same for a live volume and for a snapshot of it.
fn walk(
    list: impl Fn(u64) -> Result<Entries, FsError>,
    attrs: impl Fn(u64) -> Result<Inode, FsError>,
    data: impl Fn(u64, &Inode) -> Result<Vec<u8>, FsError>,
) -> Result<Look, FsError> {
    let mut look = Look::default();
    let mut dirs = vec![ROOT_INO];
    let see = |look: &mut Look, ino: u64, content: u64| -> Result<(), FsError> {
        let i = attrs(ino)?;
        let attrs = (i.mode, i.uid, i.gid, i.nlink, i.size, i.mtime, i.ctime);
        let all = hash((attrs, i.gen, i.ftype, i.parent, i.change, i.flags, content));
        look.files.insert(ino, (i.change, all));
        Ok(())
    };
    while let Some(dir) = dirs.pop() {
        let entries = list(dir)?;
        see(&mut look, dir, hash(&entries))?;
        for (name, ino, kind) in entries {
            if kind == FTYPE_DIR {
                dirs.push(ino);
            } else {
                let content = data(ino, &attrs(ino)?)?;
                see(&mut look, ino, hash(&content))?;
            }
            look.names.push(Name {
                dir,
                name,
                ino,
                kind,
            });
        }
    }
    look.all = hash((&look.names, &look.files));
    Ok(look)
}

impl Look {
    pub fn at(fs: &Fs) -> Result<Look, FsError> {
        let data = |ino, i: &Inode| match i.ftype {
            FTYPE_SYMLINK => fs.readlink(ino),
            // Without reading ahead, which the next reads would depend on.
            _ => fs.read_ahead(ino, 0, i.size as usize, 0),
        };
        let mut look = walk(|d| fs.readdir(d), |i| fs.getattr(i), data)?;
        for (id, name) in fs.snapshot_list()? {
            let data = |ino, i: &Inode| match i.ftype {
                FTYPE_FILE => fs.snapshot_read(id, ino, 0, i.size as usize),
                _ => Ok(Vec::new()),
            };
            let (list, attrs) = (
                |d| fs.snapshot_readdir(id, d),
                |i| fs.snapshot_getattr(id, i),
            );
            let all = walk(list, attrs, data)?.all;
            look.snaps.insert(id, hash((name, all)));
        }
        Ok(look)
    }

    fn of(&self, kind: u8) -> Vec<&Name> {
        self.names.iter().filter(|n| n.kind == kind).collect()
    }
}

// -- what may be there afterwards --------------------------------------------

pub struct State {
    pub look: Look,
    /// The step that made it.
    pub by: u64,
    /// When the client was told that it will stay: the first time, which says how old
    /// it is, and the last time.
    pub confirmed: Option<(Moment, Moment)>,
    pub node: String,
}

/// By [`Lab::now`], and in seconds by the real clock, which the time in a manifest is
/// from.
pub type Moment = (Duration, u64);

/// A state, for a reply that comes when it may be gone: its place and its `by`.
pub type Made = (usize, u64);

/// What the one who opened the volume had of the process before.
#[derive(Clone, Debug, PartialEq)]
pub enum From {
    /// All that was confirmed.
    Kept,
    /// Only the store, or a damaged log. What was confirmed for the first time at
    /// `beat` or later, by [`Lab::now`], may be missing without a word: the log is
    /// damaged, and no beat of the owner has named it.
    Lost { beat: Option<Duration> },
}

impl State {
    fn confirm(&mut self, now: Moment) {
        let first = self.confirmed.map_or(now, |(first, _)| first);
        self.confirmed = Some((first, now));
    }
}

/// All states that the volume was in, in order.
#[derive(Default)]
pub struct History {
    pub states: Vec<State>,
    /// Those that a crash took back. They must not come back.
    pub gone: Vec<State>,
    /// The place in `states` that each commit has.
    pub stored: BTreeMap<u64, usize>,
    /// What the volume said at the last opening. It keeps that after the loss, so the
    /// same again is no word about another one.
    loss: Option<Loss>,
}

const NOT_THE_OWNER: &str = "confirmed by a process that is not the owner";

impl History {
    /// The volume looks so after step `by`. Returns the place of the state.
    pub fn push(&mut self, look: Look, by: u64, node: &str) -> usize {
        if self.states.last().is_none_or(|s| s.look != look) {
            self.states.push(State {
                look,
                by,
                confirmed: None,
                node: node.to_string(),
            });
        }
        self.states.len() - 1
    }

    /// The client was told that the newest state is durable. `serving`: by the
    /// owner of the volume.
    pub fn confirm(&mut self, now: Moment, serving: bool) -> Result<(), String> {
        if !serving {
            return Err(NOT_THE_OWNER.into());
        }
        self.states.last_mut().expect("a state").confirm(now);
        Ok(())
    }

    pub fn newest(&self) -> Made {
        let last = self.states.last().expect("a state");
        (self.states.len() - 1, last.by)
    }

    /// A process that had the volume before says that `made` is durable. That is true
    /// if it is in the store, because then every later owner has it.
    pub fn confirm_late(&mut self, now: Moment, made: Made) -> Result<(), String> {
        let (place, by) = made;
        let stored = self.stored.values().last().is_some_and(|s| *s >= place);
        let state = self.states.get_mut(place).filter(|s| stored && s.by == by);
        state.ok_or(NOT_THE_OWNER)?.confirm(now);
        Ok(())
    }

    fn last_confirmed(&self) -> Option<usize> {
        self.states.iter().rposition(|s| s.confirmed.is_some())
    }

    /// The newest of the states that look so. None of them: an error.
    fn find(&self, look: &Look, generation: u64) -> Result<usize, String> {
        if let Some(i) = self.states.iter().rposition(|s| s.look == *look) {
            return Ok(i);
        }
        Err(match self.gone.iter().rfind(|s| s.look == *look) {
            Some(s) => format!(
                "generation {generation} is a state of step {} again, which was lost",
                s.by
            ),
            None => {
                let last = self.states.last().map(|s| &s.look);
                format!("generation {generation} is no state that there was; {look:?}, the last one is {last:?}")
            }
        })
    }

    /// A commit has this.
    pub fn stored(&mut self, generation: u64, look: &Look) -> Result<usize, String> {
        let i = self.find(look, generation)?;
        if let Some(before) = self.stored.values().last().filter(|b| **b > i) {
            return Err(format!(
                "generation {generation} has state {i}, and the one before has {before}"
            ));
        }
        self.stored.insert(generation, i);
        Ok(i)
    }

    /// Somebody opened the volume, it looks so, and says this about a loss. Later
    /// states are gone.
    pub fn opened(
        &mut self,
        look: &Look,
        generation: u64,
        from: &From,
        loss: Option<Loss>,
    ) -> Result<usize, String> {
        // It is the same one when its grace period is over.
        let loss = loss.map(|l| Loss { open: false, ..l });
        let said = loss.as_ref().filter(|_| loss != self.loss).cloned();
        self.loss = loss;
        let i = self.find(look, generation)?;
        let stored = self.stored.values().last().copied().unwrap_or(0);
        if i < stored {
            return Err(format!(
                "state {i} was opened, and state {stored} is in the store"
            ));
        }
        let last = self.last_confirmed();
        match (from, last) {
            (From::Kept, Some(last)) if i < last => {
                return Err(format!(
                    "state {i} was opened, and state {last} was confirmed"
                ));
            }
            (From::Lost { beat }, Some(last)) => {
                let (_, (end, _)) = self.states[last].confirmed.expect("the last confirmed one");
                let after = self.states.iter().enumerate().skip(i + 1);
                for (n, ((at, secs), _)) in after.filter_map(|(n, s)| Some((n, s.confirmed?))) {
                    let Some(loss) = &said else {
                        if beat.is_some_and(|beat| at >= beat) {
                            continue;
                        }
                        return Err(format!(
                            "state {n} was confirmed, and is lost without a word"
                        ));
                    };
                    if secs < loss.kept {
                        return Err(format!(
                            "state {n} was confirmed before {loss:?}, and is lost"
                        ));
                    }
                    if at + UNSAVED < end {
                        let ago = end - at;
                        return Err(format!(
                            "state {n} is lost, confirmed {ago:?} before the last one"
                        ));
                    }
                }
            }
            _ => {}
        }
        self.gone.extend(self.states.drain(i + 1..));
        Ok(i)
    }
}

/// What a client may take for the name of something.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// An inode number, which is in file handles. Stands for the step that made it.
    File(u64),
    /// Inode and change attribute. Stands for attributes and content.
    Content(u64, u64),
    /// The number of a snapshot. Stands for its content.
    Snapshot(u64),
}

#[derive(Default)]
pub struct Once(BTreeMap<Kind, u64>);

impl Once {
    pub fn saw(&mut self, kind: Kind, value: u64) -> Result<(), String> {
        match *self.0.entry(kind).or_insert(value) {
            before if before == value => Ok(()),
            _ => Err(format!("{kind:?} was seen before and was something else")),
        }
    }

    /// `new`: the inodes that step `by` made.
    fn look(&mut self, look: &Look, new: &[u64], by: u64) -> Result<(), String> {
        for ino in new {
            self.saw(Kind::File(*ino), by)?;
        }
        for (ino, (change, all)) in &look.files {
            self.saw(Kind::Content(*ino, *change), *all)?;
        }
        for (id, all) in &look.snaps {
            self.saw(Kind::Snapshot(*id), *all)?;
        }
        Ok(())
    }
}

// -- machines and processes --------------------------------------------------

struct Machine {
    name: String,
    disk: SimDisk,
    boots: u64,
    /// It was started again since its last process.
    rebooted: bool,
    /// Of its last process.
    session: u64,
    /// When that has surely beaten last, by [`Lab::now`].
    beat: Duration,
    copy: Option<Copy>,
    /// The disk is not as the process left it.
    damaged: bool,
    /// How often that happened since it last had the volume.
    spoiled: u32,
    proc: Option<Proc>,
}

impl Machine {
    fn has_failed(&self) -> bool {
        self.disk.stopped() || self.proc.as_ref().is_some_and(Proc::is_cut)
    }

    /// Without the store the process would try again until that is back. If the
    /// machine dies meanwhile, it gives up.
    fn open(&self, bucket: &Arc<dyn Bucket>) -> Result<(Fs, Arc<ObjectVolume>, Free), FsError> {
        let p = self.proc.as_ref().expect("it runs");
        let lease = &p.started.lease;
        std::thread::scope(|s| {
            let opens =
                s.spawn(move || acquire_volume(bucket, ROOT, test_id(VOLUME), lease, |_| {}));
            until("end of the opening", || {
                if self.has_failed() && !lease.is_stopped() {
                    p.line.give_up();
                    let _ = lease.stop();
                }
                opens.is_finished()
            });
            opens.join().expect("the opening")
        })
    }
}

/// A process of the server.
struct Proc {
    line: Arc<Line>,
    started: Started,
    serving: Option<Serving>,
}

struct Serving {
    shared: Shared,
    slot: Arc<VolumeSlot>,
    volume: Arc<ObjectVolume>,
    stop: Arc<AtomicBool>,
    thread: JoinHandle<()>,
    addr: SocketAddr,
    client: Option<NfsClient>,
    client_id: u64,
    /// A request without a reply so far.
    asked: Option<Asked>,
}

type Answer = (NfsClient, Option<(u32, Vec<Reply>)>);

struct Asked {
    answer: mpsc::Receiver<Answer>,
    /// The reply promises that the newest state stays.
    confirms: bool,
    /// What that was after the request, if the process had the volume then.
    made: Option<Made>,
}

/// What a dead process still has under way.
struct Held {
    line: Arc<Line>,
    volume: Option<Weak<ObjectVolume>>,
}

pub fn until(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + LIMIT;
    while !done() {
        assert!(Instant::now() < end, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn policy() -> LivenessPolicy {
    LivenessPolicy {
        interval: Duration::from_millis(50),
        stale_after: 10 * SECOND,
        margin: 5 * SECOND,
    }
}

impl Proc {
    fn is_cut(&self) -> bool {
        self.line.is_cut()
    }

    fn serving(&self) -> &Serving {
        self.serving.as_ref().expect("it has the volume")
    }

    fn hangs(&self) -> bool {
        self.started.hangs.load(SeqCst)
    }

    /// The log has nothing to do, or cannot do it.
    fn log_rests(&self) -> bool {
        self.hangs() || (self.started.quiet)()
    }

    /// By the rules of the server: may the log confirm what the volume shows now? If
    /// so, a reply is on its way. None: the volume is being changed.
    fn log_answers(&self) -> Option<bool> {
        let slot = &self.serving().slot;
        let fs = slot.fs.try_read().ok()?;
        let logged = (fs.logged_state()).is_some_and(|seq| fs.txg().logged_to() >= seq);
        Some(logged && slot.log_confirms() && self.serving().volume.serving())
    }

    /// Ends the process as a crash does, and waits until nothing of it is left but a
    /// request that is held. `clean`: it stops, and ends its session with that.
    fn die(self, clean: Option<&dyn Start>) -> Option<Held> {
        if clean.is_none() {
            self.line.cut();
        }
        let Proc {
            line,
            started,
            serving,
        } = self;
        started.hangs.store(false, SeqCst);
        let volume = serving.map(|s| {
            drop(s.client);
            s.stop.store(true, SeqCst);
            until("end of the server", || s.thread.is_finished());
            s.thread.join().expect("the server");
            s.shared.slots.remove(&s.slot.uuid());
            if clean.is_some() {
                // The server does not wait for it, see `last_commit_limit`.
                until("the last commit", || Arc::strong_count(&s.slot) == 1);
            }
            Arc::downgrade(&s.volume)
        });
        if let Some(start) = clean {
            start.stop(&started);
            line.cut();
        }
        let Started {
            lease,
            quiet,
            gone,
            more,
            ..
        } = started;
        drop((quiet, more));
        let lease = {
            let weak = Arc::downgrade(&lease);
            drop(lease);
            weak
        };
        until("end of the beats", || lease.strong_count() == 0);
        // Asked again and again: its last commit may come only now.
        until("end of the volume", || {
            line.is_held() || volume.as_ref().is_none_or(|v| v.strong_count() == 0)
        });
        until("end of the log", || line.is_held() || gone());
        let held = line.is_held();
        held.then_some(Held { line, volume })
    }
}

/// See the top of this file.
pub struct Sim {
    lab: Lab,
    rng: Rng,
    options: Options,
    start: Box<dyn Start>,
    store: Arc<MemObjectStore>,
    creates: Arc<Mutex<Creates>>,
    /// Manifests of `creates` that were judged.
    seen: usize,
    uuid: [u8; 16],
    machines: Vec<Machine>,
    /// The machine that has the volume, or had it last.
    owner: usize,
    /// It stopped cleanly.
    clean: bool,
    pub history: History,
    pub once: Once,
    armed: Option<(bool, At)>,
    /// The disk counts already for [`Self::armed`].
    counts: bool,
    fails: Option<(u64, Trouble)>,
    /// Something did not end, and may still run.
    hung: bool,
    /// [`Act::Hold`] or [`Act::HoldData`] for the next owner.
    hold_next: Option<Act>,
    /// The last crash happened in the operation, and not after it.
    fired: bool,
    held: Option<Held>,
    step: u64,
    /// In [`Self::run`].
    runs: bool,
    trace: Vec<String>,
}

type Done = Result<(), String>;

impl Sim {
    pub fn new(options: Options, start: impl Start + 'static) -> Sim {
        let lab = Lab::enter();
        let store = Arc::new(MemObjectStore::new());
        let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
        let id = test_id(VOLUME);
        let (fs, _) = create_volume(bucket, ROOT, id, "mkfs", options.blocks).expect("a volume");
        let (look, uuid) = (Look::at(&fs).expect("a look"), fs.uuid());
        drop(fs);
        let machine = |i: usize| Machine {
            name: format!("n{}", i + 1),
            disk: SimDisk::new(options.seed ^ (i as u64) << 32),
            boots: 0,
            rebooted: false,
            session: 0,
            beat: Duration::ZERO,
            copy: None,
            damaged: false,
            spoiled: 0,
            proc: None,
        };
        let mut sim = Sim {
            rng: Rng::new(options.seed),
            start: Box::new(start),
            store,
            creates: Arc::default(),
            seen: 0,
            uuid,
            machines: (0..options.nodes).map(machine).collect(),
            owner: 0,
            clean: true,
            history: History::default(),
            once: Once::default(),
            armed: None,
            counts: false,
            fails: None,
            hung: false,
            hold_next: None,
            fired: false,
            held: None,
            step: 0,
            runs: false,
            trace: Vec::new(),
            options,
            lab,
        };
        sim.history.push(look, 0, "mkfs");
        for i in 0..sim.machines.len() {
            sim.launch(i).expect("a process");
        }
        sim.take(0, &From::Kept).expect("the first owner");
        sim
    }

    pub fn lab(&self) -> &Lab {
        &self.lab
    }

    /// The disk of the node that has the volume.
    pub fn disk(&self) -> &SimDisk {
        &self.machines[self.owner].disk
    }

    /// What the owner serves, for a test that needs more than there is an [`Act`] for,
    /// like a commit that clears the mark of the log. Of a change that it makes there
    /// the checks do not know.
    pub fn slot(&self) -> &Arc<VolumeSlot> {
        &self.proc().serving().slot
    }

    pub fn volume(&self) -> &Arc<ObjectVolume> {
        &self.proc().serving().volume
    }

    /// Did the last [`Act::Crash`] with a place happen there?
    pub fn fired(&self) -> bool {
        self.fired
    }

    fn proc(&self) -> &Proc {
        self.machines[self.owner].proc.as_ref().expect("it runs")
    }

    fn proc_mut(&mut self) -> &mut Proc {
        self.machines[self.owner].proc.as_mut().expect("it runs")
    }

    fn is_dead(&self) -> bool {
        self.machines[self.owner].proc.is_none()
    }

    fn look(&self) -> &Look {
        &self.history.states.last().expect("a state").look
    }

    fn manifest(&self) -> Manifest {
        let keys = VolumeKeys::new(ROOT, test_id(VOLUME)).unwrap();
        let log = ManifestLog::in_bucket(Arc::clone(&self.store) as _, &keys);
        log.head(0).unwrap().expect("a manifest")
    }

    // -- steps --

    /// Is this step possible now? For orders that a test makes up.
    pub fn can(&self, act: Act) -> bool {
        let held = |p: &Proc| p.line.is_held();
        let p = self.machines[self.owner].proc.as_ref();
        let asked = p.is_some_and(|p| p.serving().asked.is_some());
        match act {
            Act::Start { proof } => p.is_none() && (!proof || self.can_prove()),
            Act::TakeOver => p.is_none_or(Proc::is_cut),
            Act::PutBack => p.is_none() && self.machines[self.owner].copy.is_some(),
            Act::Flip | Act::OtherBoot => p.is_none(),
            Act::LetGo(_) => {
                let mut procs = self.machines.iter().filter_map(|m| m.proc.as_ref());
                self.held.is_some() || procs.any(held)
            }
            Act::Hold | Act::HoldData | Act::Copy | Act::Pass(_) | Act::Heal | Act::GoOn => true,
            Act::Crash { .. } => p.is_some(),
            Act::Cut => p.is_some_and(|p| !p.is_cut()),
            Act::Move | Act::Stop | Act::Commit | Act::Snapshot | Act::DropSnapshot => {
                !asked && p.is_some_and(|p| !p.is_cut() && !held(p))
            }
            _ => p.is_some() && !asked,
        }
    }

    /// Do one step, and judge what there is then.
    pub fn act(&mut self, act: Act) -> Result<(), String> {
        self.step += 1;
        let detail = self.trace.len();
        self.trace.push(format!("{} {act:?}", self.step));
        let done = self.take_arrived().and_then(|()| self.do_it(act));
        let done = done.and_then(|()| self.wait_for_commits());
        if let Err(e) = done.and_then(|()| self.judge_store()) {
            self.trace[detail].push_str(" FAILED");
            return Err(format!("{e}\n  {}", self.last_steps()));
        }
        Ok(())
    }

    fn last_steps(&self) -> String {
        let from = self.trace.len().saturating_sub(30);
        let last = self.trace[from..].join("\n  ");
        format!("seed {}, step {}:\n  {last}", self.options.seed, self.step)
    }

    /// What a step has left to the threads of the servers is part of it, or the next
    /// one would depend on their speed: a request that is repeated, and a commit that
    /// a client has asked for although the log could answer it.
    fn wait_for_commits(&self) -> Done {
        for p in self.machines.iter().filter_map(|m| m.proc.as_ref()) {
            let Some(s) = p.serving.as_ref() else {
                continue;
            };
            let fs = s.slot.fs.read();
            let coord = fs.map_err(|_| "a request crashed in a change")?.txg();
            until("end of the commits", || {
                let stays = p.line.is_held() || p.is_cut() || !s.volume.serving();
                coord.rests() || stays || s.slot.commits_fail()
            });
        }
        Ok(())
    }

    /// What may wait for the store, on a thread of its own. An error if it does not
    /// end.
    fn limited<T: Send + 'static>(
        &mut self,
        what: &str,
        run: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, String> {
        let (tx, done) = mpsc::channel();
        std::thread::spawn(move || tx.send(run()));
        done.recv_timeout(LIMIT).map_err(|e| {
            self.hung = e == mpsc::RecvTimeoutError::Timeout;
            match self.hung {
                true => format!("{what} does not end"),
                false => format!("{what} has crashed"),
            }
        })
    }

    fn note(&mut self, what: &str) {
        let line = self.trace.last_mut().expect("a step");
        line.push(' ');
        line.push_str(what);
    }

    fn do_it(&mut self, act: Act) -> Done {
        // The server also commits if it has no space, and nobody waits for that. So a
        // manifest may be held since the step was chosen.
        let held = self.runs
            && match act {
                Act::Snapshot => self.proc().line.is_held(),
                Act::Commit | Act::DropSnapshot | Act::Move | Act::Stop => {
                    self.proc().line.hold_none().is_err()
                }
                _ => false,
            };
        if held {
            self.note("-> a manifest is held");
            return Ok(());
        }
        match act {
            Act::Snapshot | Act::DropSnapshot | Act::Commit => self.beside(act),
            Act::CommitSoon => self.commit_soon(),
            Act::Unmark => {
                let s = self.proc().serving();
                let fs = s.slot.fs.write();
                let fs = fs.map_err(|_| "a request crashed in a change")?;
                s.volume.unmark(&fs);
                Ok(())
            }
            Act::Hang => {
                self.proc().started.hangs.store(true, SeqCst);
                Ok(())
            }
            Act::GoOn => self.go_on(),
            Act::Pass(d) => {
                self.pass(d);
                Ok(())
            }
            Act::Crash { power, at: At::Now } => self.crash(power),
            Act::Crash { power, at } => {
                self.armed = Some((power, at));
                Ok(())
            }
            Act::DiskFails { at, full } => {
                let what = if full { Trouble::Full } else { Trouble::Fails };
                self.fails = Some((at, what));
                Ok(())
            }
            Act::Cut => {
                self.proc().line.cut();
                Ok(())
            }
            Act::Heal => self.heal(),
            Act::Start { proof } => {
                assert!(self.is_dead(), "it runs");
                assert!(!proof || self.can_prove(), "nothing proves that");
                if !proof {
                    self.break_owner(None);
                    self.break_last(self.owner);
                }
                let from = self.left_by_owner(false);
                if let Some((_, At::Disk(n))) = self.armed {
                    self.disk().trouble(n, Trouble::Stops);
                    self.counts = true;
                }
                self.launch(self.owner)?;
                match self.armed {
                    Some((power, _)) if self.disk().stopped() => {
                        self.dies_while_it_opens(self.owner, power, &from)
                    }
                    _ => self.take(self.owner, &from),
                }
            }
            Act::TakeOver => {
                let other = self.other();
                let owner = &self.machines[self.owner];
                assert!(
                    owner.proc.as_ref().is_none_or(|p| p.is_cut()),
                    "it is alive"
                );
                self.ready(other)?;
                self.break_owner(Some(other));
                let from = self.left_by_owner(true);
                self.take(other, &from)
            }
            Act::Move => self.hand_over(),
            Act::Stop => {
                self.commit_all()?;
                let m = &mut self.machines[self.owner];
                let p = m.proc.take().expect("it runs");
                self.held = p.die(Some(&*self.start));
                m.disk.process_dies();
                self.clean = true;
                Ok(())
            }
            Act::Copy => {
                let m = &mut self.machines[self.owner];
                m.copy = Some(m.disk.copy());
                Ok(())
            }
            Act::PutBack => {
                assert!(self.is_dead(), "it runs");
                let m = &mut self.machines[self.owner];
                if let Some(copy) = &m.copy {
                    m.disk.put_back(copy);
                    // It may have been made before the log got the ID of the mark.
                    (m.damaged, m.spoiled) = (true, 2);
                }
                Ok(())
            }
            Act::Flip => {
                assert!(self.is_dead(), "it runs");
                let m = &mut self.machines[self.owner];
                // The place must not depend on what was written: IDs and times are
                // others in each run.
                let written = |f: String| {
                    let content = m.disk.content(&f)?;
                    let used = content.iter().rposition(|b| *b != 0)? + 1;
                    Some((f, used.next_multiple_of(4096).min(content.len())))
                };
                let files: Vec<_> = m.disk.names().into_iter().filter_map(written).collect();
                if !files.is_empty() {
                    let (file, used) = &files[self.rng.below(files.len() as u64) as usize];
                    let at = self.rng.below(*used as u64) as usize;
                    m.disk.flip(file, at, 1 << self.rng.below(8));
                    m.damaged = true;
                    m.spoiled += 1;
                    self.note(&format!("{file}: {at}"));
                }
                Ok(())
            }
            Act::OtherBoot => {
                assert!(self.is_dead(), "it runs");
                let m = &mut self.machines[self.owner];
                (m.boots, m.rebooted) = (m.boots + 1, true);
                Ok(())
            }
            Act::Hold | Act::HoldData if self.is_dead() => {
                self.hold_next = Some(act);
                Ok(())
            }
            Act::Hold | Act::HoldData => {
                self.hold(self.owner, act);
                Ok(())
            }
            Act::LetGo(fate) => self.let_go(fate),
            Act::AskFormer => self.ask_former(),
            op => self.operation(op),
        }
    }

    /// The next manifest of the process on machine `i` waits, or its next data.
    fn hold(&self, i: usize, what: Act) {
        let keys = VolumeKeys::new(ROOT, test_id(VOLUME)).unwrap();
        let p = self.machines[i].proc.as_ref().expect("it runs");
        match what {
            Act::HoldData => p.line.hold_in(&keys.data_dirs()),
            _ => p.line.hold(&keys.manifest_dir()),
        }
    }

    /// Can a process that starts where the last one died prove that it is dead?
    fn can_prove(&self) -> bool {
        self.start.proves() && !self.machines[self.owner].rebooted
    }

    /// Another machine than that of the owner.
    fn other(&mut self) -> usize {
        let n = self.machines.len() as u64;
        (self.owner + 1 + self.rng.below(n - 1) as usize) % n as usize
    }

    /// What is left of what the owner had confirmed. `without_disk`: who opens the
    /// volume next does not have its log.
    fn left_by_owner(&self, without_disk: bool) -> From {
        let m = &self.machines[self.owner];
        let lacks = without_disk || m.damaged;
        match self.options.level {
            Level::Local { .. } if lacks && !self.clean => From::Lost {
                beat: (!without_disk).then_some(m.beat),
            },
            _ => From::Kept,
        }
    }

    /// Start a process on machine `i`.
    fn launch(&mut self, i: usize) -> Done {
        let (store, creates) = (Arc::clone(&self.store), Arc::clone(&self.creates));
        let m = &mut self.machines[i];
        assert!(m.proc.is_none(), "{} runs", m.name);
        let line = Arc::new(Line::new(
            &m.name,
            store,
            Arc::<Spoiled>::default(),
            creates,
        ));
        let (bucket, boot) = (Arc::clone(&line) as _, format!("boot{}", m.boots));
        let started = (self.start).lease(bucket, &m.name, &m.disk, &boot, policy());
        (m.damaged, m.rebooted) = (false, false);
        let started = started.map_err(|e| format!("{} does not start: {e}", m.name))?;
        m.session = started.lease.session();
        m.proc = Some(Proc {
            line,
            started,
            serving: None,
        });
        Ok(())
    }

    /// Machine `i` has a process that can take the volume.
    fn ready(&mut self, i: usize) -> Done {
        let m = &mut self.machines[i];
        // One that had the volume before is of no use: its session may be over.
        if m.proc
            .as_ref()
            .is_some_and(|p| p.is_cut() || p.serving.is_some())
        {
            let p = m.proc.take().expect("just seen");
            if p.line.is_held() {
                // Somebody else has the volume, so this may not change anything.
                p.line.let_go(Fate::Stored);
            }
            p.die(None);
            m.disk.process_dies();
        }
        if m.proc.is_some() {
            return Ok(());
        }
        self.break_last(i);
        self.launch(i)
    }

    fn pass(&mut self, d: Duration) {
        for _ in 0..d.as_secs() {
            self.lab.pass(SECOND);
            for m in &mut self.machines {
                m.disk.pass(SECOND);
                if let Some(p) = m.proc.as_ref().filter(|p| !p.is_cut()) {
                    p.started.lease.round();
                    m.beat = self.lab.now();
                }
            }
        }
        // As its thread does once a minute.
        let procs = self.machines.iter().filter_map(|m| m.proc.as_ref());
        for p in procs.filter(|p| !p.is_cut()) {
            p.started.lease.judge_records_now();
        }
    }

    /// For whoever wants the volume.
    fn break_owner(&mut self, taker: Option<usize>) {
        let last = self.manifest();
        self.wait_and_break(&last.owner, last.session, taker);
    }

    /// For a new process of machine `i`: the last one may have died before it had the
    /// volume.
    fn break_last(&mut self, i: usize) {
        let m = &self.machines[i];
        self.wait_and_break(&m.name.clone(), m.session, None);
    }

    /// Wait until the session of a process that is gone has been silent for long
    /// enough, and break it.
    fn wait_and_break(&mut self, node: &str, session: u64, taker: Option<usize>) {
        let bucket = &*self.store;
        let found = || read_session(bucket, ROOT, node, session).expect("the store in memory");
        let is_over = |o: &Option<(Option<_>, _)>| match o {
            None => true,
            Some((o, _)) => o
                .as_ref()
                .is_some_and(|o: &SessionObject| o.state.is_final()),
        };
        if session == 0 || is_over(&found()) {
            return;
        }
        self.pass(policy().takeover_wait());
        let taker = taker.and_then(|i| self.machines[i].proc.as_ref());
        let by = taker.map_or(("tool", 1), |p| {
            (p.started.lease.node(), p.started.lease.session())
        });
        let bucket = &*self.store;
        let (object, version) = read_session(bucket, ROOT, node, session)
            .expect("the store in memory")
            .expect("just seen");
        let watched = (object.as_ref(), &version);
        break_session(bucket, ROOT, node, session, watched, by).expect("a broken session");
    }

    /// The process of machine `i` opens the volume and serves it.
    fn take(&mut self, i: usize, from: &From) -> Done {
        let fails = self.arm(i);
        let p = self.machines[i].proc.as_ref().expect("it runs");
        let bucket = Arc::clone(&p.line) as Arc<dyn Bucket>;
        let opened = self.machines[i].open(&bucket);
        drop(bucket);
        let (fs, volume, _) = match (opened, self.armed) {
            (Ok(opened), _) => opened,
            (Err(_), Some((power, _))) if self.machines[i].has_failed() => {
                return self.dies_while_it_opens(i, power, from);
            }
            // It may give up if its disk fails.
            (Err(_), None) if fails => return self.dies_while_it_opens(i, false, from),
            // The ID of a log is in its file `id` and in its frames. If both are
            // gone, or this is an older copy, a person has to decide.
            (Err(e), _) if self.machines[i].spoiled > 1 && e.to_string().contains(NO_LOG) => {
                self.note("refused");
                return self.dies_while_it_opens(i, false, from);
            }
            (Err(e), _) => return Err(format!("the volume cannot be opened: {e}")),
        };
        volume.set_gc_policy(GcPolicy {
            min_delay: HOUR,
            settle_delay: HOUR,
            orphan_scan_interval: HOUR,
            idle_commit_interval: HOUR,
            compact_live_percent: 0,
            merge_objects: u64::MAX,
            merge_after: HOUR,
            ..GcPolicy::default()
        });
        let look = p.line.aside(|| Look::at(&fs));
        let look = look.map_err(|e| format!("it cannot be read: {e}"))?;
        let (m, loss) = (volume.last_manifest(), volume.loss());
        let found = self.history.opened(&look, m.generation, from, loss)?;
        self.once.look(&look, &[], self.step)?;
        let name = self.machines[i].name.clone();
        if !self.trace.is_empty() {
            self.note(&format!("-> {name} has state {found}"));
        }
        (self.owner, self.clean) = (i, false);
        self.machines[i].spoiled = 0;

        let mut shared = Shared::new(placeholder_fs());
        shared.slots.remove(&shared.slot().uuid());
        shared.set_txg_interval_ms(ON_DEMAND);
        // A crash does not wait for anything, and a clean stop commits before.
        shared.drain_limit = Duration::from_millis(10);
        shared.last_commit_limit = Duration::ZERO;
        if let Some(what) = self.hold_next.take() {
            self.hold(i, what);
        }
        let p = self.machines[i].proc.as_mut().expect("it runs");
        self.start.prepare(&mut shared, &p.started);
        let slot = shared.make_slot(fs, Some(Arc::clone(&volume)));
        assert!(shared.slots.insert(Arc::clone(&slot)).is_ok());
        shared.exit_grace_period();
        let listener = bind_free();
        let addr = listener.local_addr().expect("its address");
        let (stop, served) = (Arc::new(AtomicBool::new(false)), shared.clone());
        let stops = Arc::clone(&stop);
        let thread = std::thread::spawn(move || {
            // It says that nothing was committed in the end.
            let _ = serve_concurrent_until(listener, served, stops);
        });
        let (mut client, mut client_id) = (None, 0);
        if self.armed.is_none() {
            let c = client.insert(NfsClient::connect(&addr));
            c.set_reply_timeout(2 * LIMIT);
            client_id = establish_client_verifier(c, &self.step.to_be_bytes(), b"sim");
        }
        p.serving = Some(Serving {
            shared,
            slot,
            volume,
            stop,
            thread,
            addr,
            client,
            client_id,
            asked: None,
        });
        match self.armed {
            Some((power, _)) => self.ends(power),
            None => Ok(()),
        }
    }

    /// What waits for a place begins to count. Returns whether the disk may fail.
    fn arm(&mut self, i: usize) -> bool {
        let m = &self.machines[i];
        let counts = std::mem::take(&mut self.counts);
        // The disk has one trouble at a time.
        let fails = self.fails.take_if(|_| !counts);
        if let Some((n, what)) = fails {
            m.disk.trouble(n, what);
        }
        match self.armed {
            None => {}
            Some((_, At::Now)) => unreachable!("done at once"),
            Some((_, At::Disk(_))) if counts => {}
            Some((_, At::Disk(n))) => m.disk.trouble(n, Trouble::Stops),
            Some((_, At::Store(n, fate))) => {
                m.proc.as_ref().expect("it runs").line.cut_after(n, fate);
            }
        }
        fails.is_some()
    }

    /// The crash that has waited for a place, if it did not come before.
    fn ends(&mut self, power: bool) -> Done {
        self.fired = self.machines[self.owner].has_failed();
        if self.fired {
            self.note("(here)");
        }
        self.crash(power)
    }

    /// Nobody has seen the volume, but it may have a new owner.
    fn dies_while_it_opens(&mut self, i: usize, power: bool, from: &From) -> Done {
        (self.armed, self.fired, self.hold_next) = (None, true, None);
        self.counts = false;
        self.note("(here)");
        self.kill(i, power);
        if self.manifest().owner == self.machines[i].name {
            self.owner = i;
            // What it lacked is still missing.
            self.machines[i].damaged = matches!(from, From::Lost { .. });
        }
        Ok(())
    }

    /// The process of the owner dies. What it had in memory is pushed first: some of
    /// it may be stored.
    fn crash(&mut self, power: bool) -> Done {
        self.armed = None;
        self.proc().line.cut();
        self.see()?;
        self.held = self.kill(self.owner, power);
        Ok(())
    }

    fn kill(&mut self, i: usize, power: bool) -> Option<Held> {
        let m = &mut self.machines[i];
        if !m.disk.stopped() {
            m.disk.trouble(0, Trouble::Stops);
        }
        let p = m.proc.take().expect("it runs");
        p.started.hangs.store(false, SeqCst);
        // Nothing of it uses the disk when that goes on for the next process.
        until("end of the last sync", || p.log_rests());
        let held = p.die(None);
        match power {
            true => {
                m.disk.power_cut();
                (m.boots, m.rebooted) = (m.boots + 1, true);
            }
            false => m.disk.process_dies(),
        }
        held
    }

    fn heal(&mut self) -> Done {
        for i in 0..self.machines.len() {
            let Some(p) = &self.machines[i].proc else {
                continue;
            };
            if p.is_cut() {
                p.line.heal();
                p.started.lease.round();
                self.late_reply(i)?;
            }
        }
        Ok(())
    }

    /// The replies that come by that are judged, also of a node that had the volume.
    fn go_on(&mut self) -> Done {
        for i in 0..self.machines.len() {
            let Some(p) = &self.machines[i].proc else {
                continue;
            };
            if !p.started.hangs.swap(false, SeqCst) {
                continue;
            }
            until("work of the log", || p.log_rests());
            let asked = |s: &Serving| s.asked.is_some();
            if p.serving.as_ref().is_some_and(asked) {
                // Without the store only the log can answer.
                if !p.is_cut() || p.log_answers() == Some(true) {
                    self.late_reply(i)?;
                }
            }
        }
        Ok(())
    }

    fn let_go(&mut self, fate: Fate) -> Done {
        if let Some(Held { line, volume }) = self.held.take() {
            line.let_go(fate);
            until("end of the held request", || {
                volume.as_ref().is_none_or(|v| v.strong_count() == 0)
            });
            return Ok(());
        }
        let held = |i: &usize| {
            let p = self.machines[*i].proc.as_ref();
            p.is_some_and(|p| p.line.is_held())
        };
        let Some(i) = [self.owner]
            .into_iter()
            .chain(0..self.machines.len())
            .find(held)
        else {
            return self.proc().line.hold_none();
        };
        let p = self.machines[i].proc.as_ref().expect("just seen");
        p.line.let_go(fate);
        if p.is_cut() {
            return Ok(());
        }
        self.late_reply(i)
    }

    /// A confirmation that came since the last step is judged by the time and the
    /// owner of that step. Nothing else is taken yet: whether it has come may depend
    /// on the speed of the machine, and the trace must not.
    fn take_arrived(&mut self) -> Done {
        for i in 0..self.machines.len() {
            let p = self.machines[i].proc.as_mut();
            let Some(s) = p.and_then(|p| p.serving.as_mut()) else {
                continue;
            };
            let Some(Ok((client, reply))) = s.asked.as_ref().map(|a| a.answer.try_recv()) else {
                continue;
            };
            let asked = s.asked.take().expect("just seen");
            let ok = reply.as_ref().is_some_and(|(status, _)| *status == NFS4_OK);
            if ok && asked.confirms {
                if i == self.owner {
                    self.see()?;
                }
                self.reply(i, client, reply, true, asked.made)?;
                continue;
            }
            let (tx, answer) = mpsc::channel();
            let _ = tx.send((client, reply));
            s.asked = Some(Asked { answer, ..asked });
        }
        Ok(())
    }

    /// The reply that the client of machine `i` still waits for, or the end of its
    /// connection. It goes on waiting if the next manifest is held.
    fn late_reply(&mut self, i: usize) -> Done {
        let p = self.machines[i].proc.as_ref().expect("it runs");
        let asked = p.serving.as_ref().and_then(|s| s.asked.as_ref());
        let Some(asked) = asked.filter(|_| !p.hangs()) else {
            return Ok(());
        };
        let fs = p.serving().slot.fs.read();
        let coord = fs.map_err(|_| "a request crashed in a change")?.txg();
        let (end, mut looks) = (Instant::now() + LIMIT, 0);
        let (client, reply) = loop {
            match asked.answer.recv_timeout(Duration::from_millis(1)) {
                Ok(answer) => break answer,
                Err(_) if p.line.is_held() => return Ok(()),
                Err(_) if Instant::now() > end => return Err("no reply after the trouble".into()),
                Err(_) if self.options.level == Level::S3 || p.is_cut() => {}
                // A commit will answer.
                Err(_) if !coord.rests() => looks = 0,
                Err(_) if p.log_rests() && p.log_answers() == Some(false) => looks += 1,
                Err(_) => {}
            }
            if looks == LOOKS {
                // Time has passed, so the log may not answer any more. The server
                // would have made a commit by the clock.
                p.serving().slot.fs.read().unwrap().mark_txg_dirty();
            }
        };
        let p = self.machines[i].proc.as_mut().expect("it runs");
        let s = p.serving.as_mut().expect("it was asked");
        let Asked { confirms, made, .. } = s.asked.take().expect("just seen");
        if i == self.owner {
            // It may have waited for the store before it did anything.
            self.see()?;
        }
        self.reply(i, client, reply, confirms, made)
    }

    /// The client got `reply` from machine `i`. `made` is as in [`Asked`].
    fn reply(
        &mut self,
        i: usize,
        client: NfsClient,
        reply: Option<(u32, Vec<Reply>)>,
        confirms: bool,
        made: Option<Made>,
    ) -> Done {
        let serving = self.machines[i]
            .proc
            .as_mut()
            .and_then(|p| p.serving.as_mut());
        serving.expect("it was asked").client = reply.is_some().then_some(client);
        let status = reply.map(|(status, _)| status);
        self.note(&match status {
            Some(NFS4_OK) => "-> ok".to_string(),
            Some(status) => format!("-> {status}"),
            None => "-> closed".to_string(),
        });
        match status == Some(NFS4_OK) && confirms {
            true => self.confirm(i, made),
            false => Ok(()),
        }
    }

    fn confirm(&mut self, i: usize, made: Option<Made>) -> Done {
        let m = &self.machines[i];
        let session = m.proc.as_ref().expect("it runs").started.lease.session();
        let last = self.manifest();
        let serving = (&last.owner, last.session) == (&m.name, session) && last.successor.is_none();
        let secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let now = (self.lab.now(), secs.as_secs());
        let place = match made.filter(|_| !serving) {
            Some(made) => {
                self.history.confirm_late(now, made)?;
                // And the request has changed nothing since.
                if self.look_at(i)? != self.history.states[made.0].look {
                    return Err("confirmed by a former owner, and it has something else".into());
                }
                made.0
            }
            None => {
                self.history.confirm(now, serving)?;
                self.history.newest().0
            }
        };
        self.note(&format!("confirmed {place}"));
        Ok(())
    }

    /// What the process of machine `i` has in memory now.
    fn look_at(&self, i: usize) -> Result<Look, String> {
        let p = self.machines[i].proc.as_ref().expect("it runs");
        let fs = p.serving().slot.fs.read();
        let fs = fs.map_err(|_| "a request crashed in a change")?;
        let look = p.line.aside(|| Look::at(&fs));
        look.map_err(|e| format!("it cannot be read: {e}"))
    }

    /// Push what the owner has in memory now.
    fn see(&mut self) -> Done {
        let look = self.look_at(self.owner)?;
        let old: BTreeSet<u64> = self.look().files.keys().copied().collect();
        let new: Vec<u64> = (look.files.keys().copied())
            .filter(|ino| !old.contains(ino))
            .collect();
        self.once.look(&look, &new, self.step)?;
        let name = self.machines[self.owner].name.clone();
        self.history.push(look, self.step, &name);
        Ok(())
    }

    /// Every manifest that was stored since the last time has a state that there
    /// was, and no object was made twice.
    fn judge_store(&mut self) -> Done {
        let (new, remade) = {
            let creates = self.creates.lock().unwrap();
            (creates.stored[self.seen..].to_vec(), creates.remade.clone())
        };
        self.seen += new.len();
        if !remade.is_empty() {
            return Err(format!("made twice with different content: {remade:?}"));
        }
        for m in new {
            let store = Arc::clone(&self.store) as Arc<dyn Bucket>;
            let fs = open_volume_read_only(store, ROOT, m.vol, Some(m.generation));
            let look = fs.and_then(|(fs, _)| Look::at(&fs));
            let look = look.map_err(|e| format!("generation {}: {e}", m.generation))?;
            let place = self.history.stored(m.generation, &look)?;
            self.note(&format!("[{}: {place}]", m.generation));
        }
        Ok(())
    }

    // -- changes --

    /// One request of the client.
    fn operation(&mut self, act: Act) -> Done {
        let (ops, confirms) = self.request(act);
        self.arm(self.owner);
        let answer = self.ask(self.owner, ops)?;
        // Also without a reply: it may be done.
        self.see()?;
        match answer {
            Ok((client, reply)) => self.reply(self.owner, client, reply, confirms, None)?,
            Err(answer) => {
                self.note("-> no reply");
                let asked = Asked {
                    answer,
                    confirms,
                    made: Some(self.history.newest()),
                };
                self.proc_mut().serving.as_mut().unwrap().asked = Some(asked);
            }
        }
        let Some((power, _)) = self.armed else {
            if !self.proc().line.is_held() {
                self.proc().serving().volume.wait_gc();
            }
            return Ok(());
        };
        self.ends(power)
    }

    /// Send a request to the process of machine `i`. The answer, or if none can come
    /// for now, where it would.
    #[allow(clippy::type_complexity)]
    fn ask(
        &mut self,
        i: usize,
        ops: Ops,
    ) -> Result<Result<Answer, mpsc::Receiver<Answer>>, String> {
        let m = &mut self.machines[i];
        let p = m.proc.as_mut().expect("it runs");
        until("work of the log", || p.log_rests());
        let s = p.serving.as_mut().expect("it was the owner");
        assert!(s.asked.is_none(), "one request at a time");
        let mut client = match s.client.take() {
            Some(c) => c,
            None => NfsClient::try_connect(&s.addr).map_err(|e| format!("no connection: {e}"))?,
        };
        client.set_reply_timeout(2 * LIMIT);
        let (tx, answer) = mpsc::channel();
        std::thread::spawn(move || {
            let reply = client.try_call(b"sim", ops);
            let _ = tx.send((client, reply));
        });
        // Goes up if somebody waits for a change.
        let coord = s.slot.fs.read().map_err(|_| "a request crashed")?.txg();
        let before = coord.current();
        let p = &*p;
        let end = Instant::now() + LIMIT;
        let (mut patience, mut looks) = (None, 0);
        loop {
            match answer.recv_timeout(Duration::from_millis(1)) {
                Ok(a) => return Ok(Ok(a)),
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err("the client has crashed".into())
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
            // A machine that stops sends nothing.
            if m.disk.stopped() && !p.line.is_cut() {
                p.line.cut();
            }
            let away = || p.line.is_cut() && p.serving().shared.state.health().waits() > 0;
            if p.line.is_held() || p.hangs() || away() {
                if self.options.level == Level::S3 {
                    return Ok(Err(answer));
                }
                // The log may still answer.
                let asked = coord.current() != before && p.log_rests();
                match asked && p.log_answers() == Some(false) {
                    true => looks += 1,
                    false => looks = 0,
                }
                let patience = *patience.get_or_insert_with(|| Instant::now() + PATIENCE);
                if looks >= LOOKS || Instant::now() > patience {
                    return Ok(Err(answer));
                }
            }
            if Instant::now() > end {
                return Err("no reply, and nothing is wrong".into());
            }
        }
    }

    /// A GETATTR of the root to the process of the owner, or to the one before.
    /// Returns its status.
    pub fn reads(&mut self, former: bool) -> Result<Option<u32>, String> {
        let i = if former { self.former() } else { self.owner };
        let mut ops = Ops::new();
        ops.putfh(&self.uuid, ROOT_INO);
        ops.getattr(&[FATTR4_SIZE]);
        let Ok((client, reply)) = self.ask(i, ops)? else {
            return Err("a read waits for the store".into());
        };
        let p = self.machines[i].proc.as_mut().expect("it runs");
        p.serving.as_mut().expect("asked").client = reply.is_some().then_some(client);
        Ok(reply.map(|(status, _)| status))
    }

    fn former(&self) -> usize {
        let had = |m: &Machine| m.proc.as_ref().is_some_and(|p| p.serving.is_some());
        let mut all =
            (0..self.machines.len()).filter(|i| *i != self.owner && had(&self.machines[*i]));
        all.next().expect("a former owner that is alive")
    }

    fn ask_former(&mut self) -> Done {
        let i = self.former();
        let p = self.machines[i].proc.as_ref().expect("it runs");
        if p.serving().asked.is_some() {
            return Ok(());
        }
        let mut ops = Ops::new();
        ops.putfh(&self.uuid, ROOT_INO);
        ops.setattr(&[(FATTR4_MODE, av_u32(0o700))]);
        match self.ask(i, ops)? {
            Ok((client, reply)) => self.reply(i, client, reply, true, None),
            Err(answer) => {
                self.note("-> no reply");
                let p = self.machines[i].proc.as_mut().expect("it runs");
                let asked = Asked {
                    answer,
                    confirms: true,
                    made: None,
                };
                p.serving.as_mut().expect("asked").asked = Some(asked);
                Ok(())
            }
        }
    }

    /// An entry of this kind that there is. In [`Self::run`] one time in 20 something
    /// that there is not.
    fn pick(&mut self, kind: u8) -> Option<Name> {
        let there: Vec<Name> = self.look().of(kind).into_iter().cloned().collect();
        let miss = self.rng.one_in(20) && self.runs;
        let n = self.rng.below(there.len() as u64) as usize;
        there.get(n).filter(|_| !miss).cloned()
    }

    fn dir(&mut self) -> u64 {
        match self.rng.one_in(2) {
            true => self.pick(FTYPE_DIR).map_or(ROOT_INO, |d| d.ino),
            false => ROOT_INO,
        }
    }

    fn name(&mut self) -> Vec<u8> {
        format!("f{}", self.rng.below(NAMES)).into_bytes()
    }

    /// The request for `act`. Does its reply promise that the change stays?
    fn request(&mut self, act: Act) -> (Ops, bool) {
        let mut ops = Ops::new();
        let uuid = self.uuid;
        // No file has this number.
        let file = self.pick(FTYPE_FILE);
        let ino = file.as_ref().map_or(1 << 40, |f| f.ino);
        let (dir, old) = match file {
            Some(f) => (f.dir, f.name),
            None => (ROOT_INO, b"none".to_vec()),
        };
        let to = (self.dir(), self.name());
        match act {
            Act::Create => {
                let id = self.proc().serving().client_id;
                let owner = format!("open{}", self.step);
                ops.putfh(&uuid, to.0);
                ops.open_create(id, owner.as_bytes(), 3, &to.1, 0o644);
            }
            Act::Mkdir => {
                ops.putfh(&uuid, ROOT_INO);
                ops.create_dir(format!("d{}", self.rng.below(DIRS)).as_bytes(), 0o755);
            }
            Act::Symlink => {
                ops.putfh(&uuid, to.0);
                ops.create_symlink(&to.1, format!("to{}", self.step).as_bytes());
            }
            Act::Link => {
                ops.putfh(&uuid, ino);
                ops.savefh();
                ops.putfh(&uuid, to.0);
                ops.link(&to.1);
            }
            Act::Write { stable } => {
                // Mostly whole blocks, sometimes a part that begins in the middle.
                let at = self.rng.below(BLOCKS) * BLOCK + self.rng.below(2) * 100;
                let most = BLOCKS * BLOCK - at;
                let len = [BLOCK, 2 * BLOCK, 700][self.rng.below(3) as usize].min(most);
                let data: Vec<u8> = (0..len.div_ceil(8))
                    .flat_map(|i| hash((self.step, i)).to_be_bytes())
                    .collect();
                ops.putfh(&uuid, ino);
                ops.write(at, stable, &data[..len as usize]);
            }
            Act::CommitFile => {
                ops.putfh(&uuid, ino);
                ops.commit();
            }
            Act::Truncate => {
                let size = self.rng.below(BLOCKS * BLOCK);
                ops.putfh(&uuid, ino);
                ops.setattr(&[(FATTR4_SIZE, av_u64(size))]);
            }
            Act::Chmod => {
                let mode = 0o600 + self.rng.below(8) as u32;
                ops.putfh(&uuid, ino);
                ops.setattr(&[(FATTR4_MODE, av_u32(mode))]);
            }
            Act::Rename => {
                ops.putfh(&uuid, dir);
                ops.savefh();
                ops.putfh(&uuid, to.0);
                ops.rename(&old, &to.1);
            }
            Act::Unlink => {
                ops.putfh(&uuid, dir);
                ops.remove(&old);
            }
            Act::Rmdir => {
                let name = self.pick(FTYPE_DIR).map_or(b"none".to_vec(), |d| d.name);
                ops.putfh(&uuid, ROOT_INO);
                ops.remove(&name);
            }
            act => unreachable!("{act:?} is no request"),
        }
        (ops, act != Act::Write { stable: UNSTABLE4 })
    }

    /// What an operator does, and a commit of everything.
    fn beside(&mut self, act: Act) -> Done {
        let p = self.proc();
        if p.serving().asked.is_some() || p.line.is_held() {
            return Err("a commit is under way".into());
        }
        if act != Act::Snapshot {
            p.line.hold_none()?;
        }
        if act == Act::Commit {
            let done = self.commit()?;
            self.note(if done { "-> ok" } else { "-> failed" });
            return match done {
                true => self.confirm(self.owner, None),
                false => Ok(()),
            };
        }
        let snaps: Vec<u64> = self.look().snaps.keys().copied().collect();
        let (name, n) = (
            format!("s{}", self.step),
            self.rng.below(snaps.len() as u64),
        );
        let slot = Arc::clone(&self.proc().serving().slot);
        let mut fs = slot
            .fs
            .write()
            .map_err(|_| "a request crashed in a change")?;
        let done = match (act, snaps.get(n as usize)) {
            (Act::Snapshot, _) => fs.snapshot_create(name.as_bytes()).map(drop),
            (_, Some(id)) => fs.snapshot_delete(*id),
            (_, None) => Ok(()),
        };
        drop(fs);
        self.note(if done.is_ok() { "-> ok" } else { "-> failed" });
        self.see()?;
        // The thread of the server would go on with it by the real clock.
        while act == Act::DropSnapshot && slot.fs.read().unwrap().has_snapshot_work() {
            if !self.commit()? {
                break;
            }
        }
        Ok(())
    }

    fn commit(&mut self) -> Result<bool, String> {
        let s = self.proc().serving();
        let (slot, volume) = (Arc::clone(&s.slot), Arc::clone(&s.volume));
        self.limited("a commit", move || {
            let done = slot.fs.write().unwrap().commit();
            volume.wait_gc();
            done.is_ok()
        })
    }

    fn commit_soon(&mut self) -> Done {
        let p = self.proc();
        let (id, coord) = {
            let fs = p.serving().slot.fs.read();
            let fs = fs.map_err(|_| "a request crashed in a change")?;
            (fs.mark_txg_dirty(), fs.txg())
        };
        until("a commit of the server", || {
            let away = p.line.is_cut() && p.serving().shared.state.health().waits() > 0;
            p.line.is_held() || away || coord.wait_for(id, Duration::ZERO) != Synced::NotYet
        });
        if !p.line.is_held() && !p.is_cut() {
            p.serving().volume.wait_gc();
        }
        Ok(())
    }

    /// For a clean end.
    fn commit_all(&mut self) -> Done {
        self.proc().line.hold_none()?;
        self.late_reply(self.owner)?;
        match self.commit()? {
            true => Ok(()),
            false => Err("the last commit failed".into()),
        }
    }

    /// As the agent of a cluster does a planned move.
    fn hand_over(&mut self) -> Done {
        let other = self.other();
        self.ready(other)?;
        self.commit_all()?;
        let to = self.machines[other].name.clone();
        let p = self.proc_mut();
        let s = p.serving.take().expect("it has the volume");
        s.slot.close_gate();
        let (slot, volume) = (Arc::clone(&s.slot), Arc::clone(&s.volume));
        self.limited("the last commit", move || {
            let mut fs = slot.fs.write().unwrap();
            volume.begin_handoff(&to).map_err(|e| e.to_string())?;
            fs.commit().map_err(|e| e.to_string())
        })??;
        assert!(s.volume.handed_off());
        s.stop.store(true, SeqCst);
        drop(s.client);
        until("end of the server", || s.thread.is_finished());
        s.thread.join().expect("the server");
        s.shared.slots.remove(&s.slot.uuid());
        self.take(other, &From::Kept)
    }

    // -- random steps --

    /// Random steps, as many as [`Options::steps`] says.
    pub fn run(&mut self) -> Result<(), String> {
        self.runs = true;
        for _ in 0..self.options.steps {
            let act = self.choose();
            self.act(act)?;
        }
        self.runs = false;
        Ok(())
    }

    /// What has happened so far, one line for each step.
    pub fn trace(&self) -> &[String] {
        &self.trace
    }

    fn choose(&mut self) -> Act {
        let fates = [Fate::Lost, Fate::Stored];
        let fate = fates[self.rng.below(2) as usize];
        let proves = self.start.proves();
        if self.is_dead() {
            return match self.rng.below(20) {
                _ if self.held.is_some() && self.rng.one_in(2) => Act::LetGo(fate),
                // While the volume is opened, or right after.
                _ if self.armed.is_none() && self.rng.one_in(4) => self.choose_crash(fate),
                0..=8 => Act::TakeOver,
                9 if proves => Act::Flip,
                10 if proves => Act::PutBack,
                11 if proves => Act::OtherBoot,
                _ => Act::Start {
                    proof: self.can_prove() && self.rng.one_in(2),
                },
            };
        }
        let p = self.proc();
        let hangs = p.hangs();
        let asked = p.serving().asked.is_some();
        // The log may answer meanwhile.
        let (held, cut) = (p.line.is_held(), p.is_cut());
        if proves && !asked && held && self.rng.one_in(2) {
            return self.choose_request();
        }
        if asked || held {
            let time = Act::Pass(SECOND * (1 + self.rng.below(9) as u32));
            return match self.rng.below(7) {
                0 => Act::Crash {
                    power: self.rng.one_in(2),
                    at: At::Now,
                },
                1 if cut => Act::TakeOver,
                1 => Act::Cut,
                2 if held || hangs => time,
                3 if held && proves && !asked => Act::Unmark,
                _ if held => Act::LetGo(fate),
                _ if hangs => Act::GoOn,
                _ => Act::Heal,
            };
        }
        let former = (self.machines.iter().enumerate())
            .any(|(i, m)| i != self.owner && m.proc.as_ref().is_some_and(|p| p.serving.is_some()));
        let held = self.machines.iter().any(|m| {
            let p = m.proc.as_ref();
            p.is_some_and(|p| p.line.is_held())
        });
        let pass = |rng: &mut Rng, most| Act::Pass(SECOND * (1 + rng.below(most) as u32));
        if self.armed.is_some() {
            return self.choose_request();
        }
        match self.rng.below(100) {
            0..=3 if former => Act::AskFormer,
            4..=6 if held => Act::LetGo(fate),
            4..=9 if former => Act::Heal,
            0..=5 => pass(&mut self.rng, 9),
            6 => pass(&mut self.rng, 20),
            n if cut => match n {
                7..=30 => Act::Heal,
                31..=40 => Act::TakeOver,
                _ => self.choose_request(),
            },
            7..=14 => self.choose_crash(fate),
            15..=17 => Act::Cut,
            18..=19 => Act::Hold,
            20 => Act::HoldData,
            21..=22 => Act::Move,
            23 => Act::Stop,
            24..=28 => Act::Commit,
            29..=31 => Act::Snapshot,
            32..=33 => Act::DropSnapshot,
            34..=35 if proves => Act::Copy,
            36..=38 if proves => Act::DiskFails {
                at: self.rng.below(6),
                full: self.rng.one_in(2),
            },
            39 if proves => Act::Unmark,
            40 if proves => Act::Hang,
            41..=43 if proves => Act::CommitSoon,
            _ => self.choose_request(),
        }
    }

    /// At once only if something runs.
    fn choose_crash(&mut self, fate: Fate) -> Act {
        let at = match self.rng.below(4) {
            0 if !self.is_dead() => At::Now,
            1 if self.start.proves() && self.is_dead() => At::Disk(self.rng.below(12)),
            1 if self.start.proves() => At::Disk(self.rng.below(6)),
            _ => At::Store(self.rng.below(6), fate),
        };
        Act::Crash {
            power: self.rng.one_in(2),
            at,
        }
    }

    fn choose_request(&mut self) -> Act {
        let n = self.rng.below(20);
        let (files, dirs) = (self.look().of(FTYPE_FILE), self.look().of(FTYPE_DIR));
        match n {
            _ if files.is_empty() => Act::Create,
            18 if dirs.is_empty() => Act::Mkdir,
            0..=3 => Act::Create,
            4 => Act::Mkdir,
            5 => Act::Symlink,
            6 => Act::Link,
            7..=9 => Act::Write { stable: FILE_SYNC4 },
            10..=12 => Act::Write { stable: UNSTABLE4 },
            13..=14 => Act::CommitFile,
            15 => Act::Truncate,
            16 => Act::Chmod,
            17 => Act::Rename,
            18 => Act::Rmdir,
            _ => Act::Unlink,
        }
    }

    // -- the end --

    /// Everybody dies, and the volume in the store is judged. Returns what happened,
    /// one line for each step.
    pub fn end(mut self) -> Result<Vec<String>, String> {
        if !self.is_dead() {
            let power = false;
            self.act(Act::Crash { power, at: At::Now })?;
        }
        if self.held.is_some() {
            self.act(Act::LetGo(Fate::Lost))?;
        }
        self.trace.push("end".into());
        let store = Arc::clone(&self.store) as Arc<dyn Bucket>;
        let opened = open_volume_read_only(store, ROOT, test_id(VOLUME), None);
        let (fs, m) = opened.map_err(|e| format!("the volume cannot be opened: {e}"))?;
        fs.check()
            .map_err(|e| format!("the volume is damaged: {e}"))?;
        let look = Look::at(&fs).map_err(|e| e.to_string())?;
        let found = match self.options.level {
            Level::S3 => self
                .history
                .opened(&look, m.generation, &From::Kept, None)?,
            // What is missing is in the log of the owner.
            Level::Local { .. } => self.history.find(&look, m.generation)?,
        };
        self.note(&format!("with state {found}"));
        Ok(std::mem::take(&mut self.trace))
    }
}

impl Drop for Sim {
    /// Also after an error: nothing goes on in the background.
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}", self.last_steps());
        }
        if let Some(h) = self.held.take() {
            h.line.let_go(Fate::Lost);
        }
        for p in self.machines.iter_mut().filter_map(|m| m.proc.take()) {
            p.line.cut();
            if p.line.is_held() {
                p.line.let_go(Fate::Lost);
            }
            if self.hung || std::thread::panicking() {
                // What hangs must not hang here too.
                if let Some(s) = &p.serving {
                    s.stop.store(true, SeqCst);
                }
                continue;
            }
            p.die(None);
        }
    }
}

/// A number in the environment.
pub fn number(name: &str) -> Option<u64> {
    let text = std::env::var(name).ok()?;
    let number = text.parse();
    Some(number.unwrap_or_else(|_| panic!("{name} is no number: {text}")))
}

/// Run seeds from 1 on, `short` of them. A failure names its seed.
/// `CHURNFS_SIM_RUNS`: so many instead. `CHURNFS_SIM_SEED`: begin there, with one
/// unless the others say more. `CHURNFS_SIM_SECS`: go on until so much time is over.
pub fn seeds(short: u64, run: impl Fn(u64) -> Result<(), String>) {
    let first = number("CHURNFS_SIM_SEED");
    let end = number("CHURNFS_SIM_SECS").map(|s| Instant::now() + Duration::from_secs(s));
    let runs = number("CHURNFS_SIM_RUNS").unwrap_or(if first.is_some() { 1 } else { short });
    let first = first.unwrap_or(1);
    let mut seed = first;
    while end.map_or(seed - first < runs, |end| Instant::now() < end) {
        match catch_unwind(AssertUnwindSafe(|| run(seed))) {
            Ok(Ok(())) => {}
            Ok(Err(e)) => panic!("CHURNFS_SIM_SEED={seed}: {e}"),
            Err(_) => panic!("CHURNFS_SIM_SEED={seed}: a panic, see above"),
        }
        seed += 1;
    }
    println!("sim: {} seeds from {first} checked", seed - first);
}
