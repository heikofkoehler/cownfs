//! Every order of the steps of one volume, one node and its log: changes that the
//! log confirms, crashes, clean stops, starts that go on with the session or begin
//! one, recovery with its verdict, the replay, takeover manifests that arrive late,
//! the pass over the old records, directories that are emptied, copied, put back
//! and damaged, and another node that takes the volume without the log.
//!
//! What a manifest, a mark and a session say is decided by the real code:
//! [`MarkState`], [`MarkFate::of`], [`may_need`], [`Manifest::take`], `validate`,
//! `check_follows`, [`SessionObject::ended_clean`] and [`SessionObject::carried`].
//! The log itself is a few rules here, those of `local_log/recover.rs`.
//!
//! Left out, because other models have it: the time of a loss and a mark that is
//! cleared while a commit is under way (`mark_model.rs`), and who may serve at one
//! time (`liveness/model.rs`). So only one process of the node lives at a time. Of
//! a directory in use nobody makes a copy: no rule can keep what it confirms then.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::rc::Rc;

use crate::keys::test_id;
use crate::liveness::{why_free, Free, SessionObject, SessionState};
use crate::local_log::{LastBeat, LogId, Place};
use crate::manifest::{Manifest, MarkFate, Numbers, TakeOver};
use crate::node_log::{may_need, Holds, MarkState, Wrong, WRONG};

/// The node with the log, and the other one.
const US: &str = "n1";
const OTHER: &str = "n2";

/// Changes of the volume, one bit for each.
type Set = u8;

/// An ID of the log: that of the directory, or the number of the run that made it.
type Id = u8;
const UNKNOWN: Id = 0;

fn log_id(id: Id) -> LogId {
    [id; 16]
}

/// Rules of the log and of the start that are broken one at a time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Bug {
    /// The takeover manifest has the mark with its own epoch.
    MarkMoved,
    /// The first commit after a replay keeps the mark of the owner before.
    FirstCommitKeepsMark,
    /// The log is told that the takeover manifest has everything.
    DropAtTakeover,
    /// `synced` is taken from the directory and not from the session.
    AskTheDirectory,
    /// A beat names a frame that is not written yet.
    SyncedTooSoon,
    /// Who breaks a session drops its `synced`.
    BreakForgets,
    /// A build of part a does not repeat `synced`.
    PartAForgets,
    /// `synced` is repeated after a clean end, whatever the directory.
    RepeatAlways,
    /// `synced` is dropped if the directory does not have it, also after a crash.
    RepeatNever,
    /// The IDs from before damage are forgotten.
    NoPast,
    /// They are taken from the file, which has only the unknown one.
    PastFromFile,
    /// The ID that a log had before a clean end is forgotten.
    NewForgets,
    /// Old records of an open volume are left to the hook of the new ones.
    LeftToHook,
    /// After damage the log keeps its ID.
    SameId,
    /// A log that was closed cleanly keeps its ID.
    NewIsWhole,
    /// A session that goes on with an earlier one ends clean.
    ContinuedIsClean,
    /// A process says that it has stopped, whatever the log still has.
    StopAlways,
    /// The older records of a volume are released because there are newer ones.
    ReleaseOlder,
    /// The frame of the last beat is found by its place alone.
    NoChecksum,
    /// The log confirms changes before it has written a frame of its own.
    NoStartFrame,
    /// It confirms them before a beat has named that frame.
    ReadyTooSoon,
    /// A directory is used although the last beat names another one.
    AnyDirectory,
    /// A hand-off does not ask whether the volume is open here.
    GiveOpen,
}

thread_local! {
    static BUG: std::cell::Cell<Option<Bug>> = const { std::cell::Cell::new(None) };
}

fn bug(b: Bug) -> bool {
    BUG.get() == Some(b)
}

/// How often something may happen.
#[derive(Clone, Copy, Debug, Hash)]
struct Limits {
    /// Starts of a process of the node, with the first one.
    starts: u8,
    changes: usize,
    /// Directories. The second one is empty.
    dirs: usize,
    /// One is copied over the other.
    copies: u8,
    /// The first process has stopped, and its directory was copied already.
    twins: bool,
    /// Records are damaged.
    damages: u8,
    /// The file `id` is damaged.
    ids: u8,
    /// The machine starts again.
    boots: u8,
    /// A build of part a runs for a while.
    part_a: u8,
    /// The object of a session that ended clean is deleted.
    deletes: u8,
    /// The objects of all sessions are.
    months: u8,
    /// Clean stops.
    stops: u8,
    /// Starts without a log.
    blind: u8,
    /// The other node takes the volume.
    takes: u8,
    /// An opening does not get the answer for its takeover manifest.
    retries: u8,
    /// The volume is given away.
    gives: u8,
}

const NONE: Limits = Limits {
    starts: 3,
    changes: 2,
    dirs: 1,
    copies: 0,
    twins: false,
    damages: 0,
    ids: 0,
    boots: 0,
    part_a: 0,
    deletes: 0,
    months: 0,
    stops: 9,
    blind: 9,
    takes: 0,
    retries: 0,
    gives: 0,
};

/// A manifest, and the changes that it has.
#[derive(Clone)]
struct Stored(Rc<Manifest>, Set);

impl Hash for Stored {
    fn hash<H: Hasher>(&self, h: &mut H) {
        let m = &self.0;
        let loss = m.loss.as_ref().map(|l| l.open);
        (m.generation, m.epoch, &m.owner, m.session).hash(h);
        (&m.successor, m.log, loss, self.1).hash(h);
    }
}

/// A frame: where it ends, and the run that wrote it, which stands for its
/// checksum.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Frame {
    at: u8,
    run: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Beat {
    log: Id,
    frame: Frame,
}

impl Beat {
    fn real(self) -> LastBeat {
        LastBeat {
            log: log_id(self.log),
            synced: Place {
                segno: 1,
                pos: u32::from(self.frame.at),
            },
            crc: u32::from(self.frame.run),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Session {
    ours: bool,
    state: u8,
    run: bool,
    unclean: bool,
    synced: Option<Beat>,
    /// The start of the machine, and the directory.
    lock: Option<(u8, usize)>,
}

const LIVE: u8 = 0;
const STOPPED: u8 = 1;
const BROKEN: u8 = 2;

impl Session {
    fn real(&self) -> SessionObject {
        let state = match self.state {
            LIVE => SessionState::Live,
            STOPPED => SessionState::Stopped,
            _ => SessionState::Broken,
        };
        SessionObject {
            run: self.run.then_some(1),
            unclean: self.unclean,
            synced: self.synced.map(Beat::real),
            ..SessionObject::new(US, 1, 1, state)
        }
    }

    fn carried(&self, has: bool) -> Option<Beat> {
        let kept = self.real().carried(|_| Ok(has)).unwrap();
        if bug(Bug::RepeatAlways) {
            return self.synced;
        }
        if bug(Bug::RepeatNever) && !has {
            return None;
        }
        kept.and(self.synced)
    }
}

/// A record of one change.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Rec {
    id: Id,
    run: u8,
    epoch: u64,
    seq: u64,
    change: usize,
    /// What the volume had before it.
    on: Set,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Dir {
    /// The present ID, and those from before damage.
    ids: Vec<Id>,
    past: Vec<Id>,
    /// Nobody has used it yet.
    fresh: bool,
    closed: bool,
    frames: Vec<Frame>,
    recs: Vec<Rec>,
    /// The next start will see that.
    damaged: bool,
    /// What it had, and can still know, with which something was written.
    was: Vec<Id>,
}

impl Dir {
    fn new(id: Id) -> Dir {
        Dir {
            ids: vec![id],
            past: Vec::new(),
            fresh: true,
            closed: true,
            frames: Vec::new(),
            recs: Vec::new(),
            damaged: false,
            was: Vec::new(),
        }
    }

    /// What recovery knows, from the file and, if that is damaged, from the frames.
    fn known(&self) -> Vec<Id> {
        let mut known = self.ids.clone();
        if known.contains(&UNKNOWN) {
            known.retain(|id| *id != UNKNOWN);
            known.extend(&self.was);
        }
        known
    }

    fn has(&self, id: Id) -> bool {
        self.past.contains(&id) || self.known().contains(&id)
    }

    fn retire(&mut self, old: &[Id]) {
        let mut past: Vec<Id> = Vec::new();
        for id in old.iter().chain(&self.past) {
            if *id != UNKNOWN && *id != self.ids[0] && !past.contains(id) {
                past.push(*id);
            }
        }
        past.sort_unstable();
        self.past = past;
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
enum Phase {
    /// The log is not read yet.
    Begun,
    Read,
    /// The start frame is on the disk.
    Started,
    Ready,
}

#[derive(Clone, Hash)]
struct Proc {
    run: u8,
    session: usize,
    continued: bool,
    /// None: it has no log.
    dir: Option<usize>,
    /// What the session before it has named.
    last: Option<Beat>,
    phase: Phase,
    /// IDs that the log had before.
    had: Vec<Id>,
    /// Recovery had to give the log a new ID, and the old segments are there.
    earlier: Vec<Id>,
    /// The old records are released, which the next frame says.
    released: bool,
    /// Changes of this epoch up to this one need not be kept.
    stored: Option<(u64, u64)>,
    /// The process before had the volume, or this one failed to open it.
    left: bool,
    vol: Vol,
    /// A hand-off has seen this generation.
    gives: Option<u64>,
}

#[derive(Clone, Hash)]
enum Vol {
    Closed,
    /// The takeover manifest was sent. It is to be given away then.
    Opening(Stored, MarkState, bool),
    Open(Open),
}

#[derive(Clone, Hash)]
struct Open {
    epoch: u64,
    has: Set,
    seq: u64,
    mark: MarkState,
    /// The mark of the owner before, until it is replayed.
    replay: Option<(Id, u64, u64, bool)>,
    /// The log gets the changes.
    logs: bool,
    /// Changes that it got and has not written.
    waiting: Vec<Rec>,
    /// Planned and sent, with the newest change in it.
    pending: Option<(Stored, u64)>,
    gives: bool,
}

#[derive(Clone, Hash)]
struct World {
    newest: Stored,
    /// Sent by a process that is gone.
    late: Option<Stored>,
    /// Session `i` has the number `i + 1`. None: deleted.
    sessions: Vec<Option<Session>>,
    /// The one that the claim names.
    claim: usize,
    dirs: Vec<Dir>,
    boot: u8,
    runs: u8,
    proc: Option<Proc>,
    /// Epoch and number of each change.
    made: Vec<(u64, u64)>,
    confirmed: Set,
    /// How often each may still happen.
    left: Limits,
    /// A session has ended clean while the volume had a mark, and then its object was
    /// deleted or a build of part a ran. So nobody knows any more that the mark is
    /// spent, or that the log is whole, and a loss is reported that is none.
    excused: bool,
    /// The log of some directory has what is not in the bucket, or the process before
    /// was on its way to use one.
    needs_dir: bool,
    /// Something was damaged, and a directory was copied.
    damaged: bool,
    copied: bool,
}

#[derive(Default, Debug)]
struct Seen {
    states: usize,
    confirmed: bool,
    replayed: bool,
    continued: bool,
    lost: bool,
    refused: bool,
    spent: bool,
    released: bool,
    given: bool,
}

type Steps = Vec<(&'static str, World)>;

impl World {
    fn new(limits: Limits) -> World {
        let first = Manifest::genesis(test_id("v"), US, 1 << 20);
        let mut w = World {
            newest: Stored(Rc::new(first), 0),
            late: None,
            sessions: Vec::new(),
            claim: 0,
            dirs: (0..limits.dirs).map(|i| Dir::new(100 + i as Id)).collect(),
            boot: 0,
            runs: 0,
            proc: None,
            made: Vec::new(),
            confirmed: 0,
            left: limits,
            excused: false,
            needs_dir: false,
            damaged: false,
            copied: false,
        };
        // The first process, up to the moment when its log may confirm changes.
        w.begin(Some(0), false).unwrap();
        w.recover();
        w.start_frame();
        w.beat();
        if limits.twins {
            w.stop();
            w.dirs[1] = w.dirs[0].clone();
            w.copied = true;
        }
        w
    }

    fn me(&self) -> &Proc {
        self.proc.as_ref().unwrap()
    }

    fn dir(&mut self) -> Option<(&mut Proc, &mut Dir)> {
        let p = self.proc.as_mut().unwrap();
        let dir = p.dir?;
        Some((p, &mut self.dirs[dir]))
    }

    /// A process of the node starts, with this directory or without one.
    fn begin(&mut self, dir: Option<usize>, boots: bool) -> Result<(), String> {
        self.boot += u8::from(boots);
        self.runs += 1;
        let run = self.runs;
        self.left.starts -= 1;
        let lock = dir.map(|d| (self.boot, d));
        let mut p = Proc {
            run,
            session: self.claim,
            continued: false,
            dir,
            last: None,
            phase: Phase::Begun,
            had: Vec::new(),
            earlier: Vec::new(),
            released: false,
            stored: None,
            left: false,
            vol: Vol::Closed,
            gives: None,
        };
        let before = self.sessions.get(self.claim).cloned().flatten();
        let mut next = Session {
            ours: true,
            state: LIVE,
            run: true,
            unclean: false,
            synced: None,
            lock,
        };
        match before {
            Some(s) if s.state == LIVE && lock.is_some() && s.lock == lock => {
                (p.continued, p.last) = (true, s.synced);
                let m = &self.newest.0;
                p.left = m.session == self.claim as u64 + 1;
                next.synced = s.synced;
                self.sessions[self.claim] = Some(next);
            }
            s => {
                if s.is_some() {
                    self.break_session(self.claim);
                    let s = self.sessions[self.claim].as_ref().unwrap();
                    let has = s
                        .synced
                        .zip(dir)
                        .is_some_and(|(b, d)| self.dirs[d].has(b.log));
                    p.last = s.carried(has);
                }
                next.synced = p.last;
                self.claim = self.sessions.len();
                p.session = self.claim;
                self.sessions.push(Some(next));
            }
        }
        if bug(Bug::AskTheDirectory) {
            let last = dir.and_then(|d| {
                let d = &self.dirs[d];
                Some(Beat {
                    log: d.ids[0],
                    frame: *d.frames.last()?,
                })
            });
            p.last = last.or(p.last);
        }
        if let (Some(last), Some(d)) = (p.last, dir) {
            if !self.dirs[d].has(last.log) && !bug(Bug::AnyDirectory) {
                if self.dirs[d].was.contains(&last.log) {
                    return Err("the right directory is not used".into());
                }
                if !self.needs_dir {
                    return Err("nobody needs another directory, and this one is not used".into());
                }
                p.dir = None;
            }
        }
        self.needs_dir |= p.last.is_some() && p.dir.is_some();
        let unclean = p.continued || (p.last.is_some() && p.dir.is_none());
        self.sessions[p.session].as_mut().unwrap().unclean = unclean;
        self.proc = Some(p);
        Ok(())
    }

    fn break_session(&mut self, i: usize) {
        if let Some(s) = &mut self.sessions[i] {
            if s.state == LIVE {
                s.state = BROKEN;
                if bug(Bug::BreakForgets) {
                    s.synced = None;
                }
            }
        }
    }

    fn recover(&mut self) {
        let Some((p, d)) = self.dir() else { return };
        p.phase = Phase::Read;
        let known = d.known();
        let expected = p.last.filter(|last| last.log == d.ids[0]);
        let is_there = expected.is_some_and(|last| {
            let same = |f: &&Frame| match bug(Bug::NoChecksum) {
                true => f.at == last.frame.at,
                false => **f == last.frame,
            };
            d.frames.iter().find(same).is_some()
        });
        let fresh = std::mem::replace(&mut d.fresh, false);
        let damaged = d.damaged || d.ids.len() > 1 || d.ids[0] == UNKNOWN;
        if !damaged && expected.is_some() && is_there {
            // It is whole.
        } else if !damaged && expected.is_none() && d.closed {
            // It is new.
            if !fresh && !bug(Bug::NewIsWhole) {
                let old = std::mem::replace(&mut d.ids, vec![p.run]);
                if !d.frames.is_empty() && !bug(Bug::NewForgets) {
                    d.retire(&old);
                }
                d.frames.clear();
                p.had = d.past.clone();
            }
        } else {
            if !bug(Bug::SameId) {
                d.ids.insert(0, p.run);
            }
            d.closed = false;
            p.earlier = match bug(Bug::PastFromFile) {
                true => d.ids.clone(),
                false => known.clone(),
            };
            let mut all = d.clone();
            all.retire(&known);
            p.had = all.past;
        }
        if p.had.is_empty() {
            p.had = d.past.clone();
        }
        if bug(Bug::NoStartFrame) {
            p.phase = Phase::Started;
        }
    }

    /// Write a frame: what is waiting, and what nobody needs any more.
    fn write(&mut self) {
        let named: Vec<Frame> = {
            let sessions = self.sessions.iter().flatten().filter_map(|s| s.synced);
            let last = self.proc.iter().filter_map(|p| p.last);
            sessions.chain(last).map(|b| b.frame).collect()
        };
        let Some((p, d)) = self.dir() else { return };
        // Frames that nobody can ask for are as if they had never been.
        while d.frames.last().is_some_and(|f| !named.contains(f)) {
            d.frames.pop();
        }
        let at = d.frames.last().map_or(0, |f| f.at) + 1;
        d.frames.push(Frame { at, run: p.run });
        (d.closed, d.damaged) = (false, d.damaged);
        if !d.was.contains(&d.ids[0]) {
            d.was.push(d.ids[0]);
        }
        if let Vol::Open(o) = &mut p.vol {
            d.recs.append(&mut o.waiting);
        }
        if p.released {
            d.recs.retain(|r| r.run == p.run);
        }
        if let Some((epoch, seq)) = p.stored {
            d.recs.retain(|r| r.epoch != epoch || r.seq > seq);
        }
        let old = d.recs.iter().any(|r| r.run != p.run);
        if !p.earlier.is_empty() && !old {
            d.ids.truncate(1);
            d.damaged = false;
            if !bug(Bug::NoPast) {
                d.retire(&p.earlier);
            }
            p.earlier.clear();
        }
    }

    fn start_frame(&mut self) {
        self.write();
        let p = self.proc.as_mut().unwrap();
        p.phase = match bug(Bug::ReadyTooSoon) {
            true => Phase::Ready,
            false => Phase::Started,
        };
    }

    /// The place for a beat.
    fn place(&self) -> Option<Beat> {
        let p = self.me();
        let d = &self.dirs[p.dir?];
        let own = p.phase >= Phase::Started;
        let frame = d.frames.last().filter(|_| own)?;
        Some(Beat {
            log: d.ids[0],
            frame: Frame {
                at: frame.at + u8::from(bug(Bug::SyncedTooSoon)),
                run: frame.run,
            },
        })
    }

    fn beat(&mut self) {
        let place = self.place();
        let p = self.proc.as_mut().unwrap();
        self.sessions[p.session].as_mut().unwrap().synced = place.or(p.last);
        if place.is_some() {
            p.phase = Phase::Ready;
            self.needs_dir = true;
        }
    }

    fn holds(&self, id: &LogId) -> Holds {
        let p = self.me();
        let Some(d) = p.dir.map(|d| &self.dirs[d]) else {
            return Holds::No;
        };
        match id[0] {
            id if id == d.ids[0] => Holds::Sound,
            id if p.had.contains(&id) => Holds::Damaged,
            _ => Holds::No,
        }
    }

    /// The records from before this process.
    fn has_old(&self) -> bool {
        let p = self.me();
        p.phase >= Phase::Read
            && p.dir
                .is_some_and(|d| self.dirs[d].recs.iter().any(|r| r.run != p.run))
    }

    /// May the volume in the newest manifest be taken, and why?
    fn free(&self, node: &str) -> Option<Free> {
        let m = &self.newest.0;
        let ours = self.proc.as_ref().map(|p| p.session as u64 + 1);
        if (&*m.owner, Some(m.session)) == (US, ours) && node == US {
            return Some(Free::Ours);
        }
        if let Some(to) = &m.successor {
            return (to == node).then_some(Free::Successor);
        }
        if m.session == 0 {
            return Some(Free::NoSession);
        }
        let object = self.sessions[m.session as usize - 1].as_ref();
        let object = object.map(Session::real);
        why_free(object.as_ref().map(Some))
    }

    fn take(&self, node: &str, session: usize, fate: MarkFate) -> Result<Stored, String> {
        let head = &self.newest.0;
        let how = TakeOver {
            owner: node,
            session: session as u64 + 1,
            numbers: Numbers::Skip,
            mark: fate,
        };
        let mut next = head.take(&how).map_err(|e| e.to_string())?;
        // Not the clock of this machine, or no state would come twice.
        next.change_counter = head.change_counter + 100;
        if let (Some(mark), true) = (&mut next.log, bug(Bug::MarkMoved)) {
            (mark.epoch, mark.change) = (next.epoch, next.change_counter);
        } else {
            next.check_follows(head)?;
        }
        next.validate()?;
        Ok(Stored(Rc::new(next), self.newest.1))
    }

    /// Every state that one step leads to.
    fn steps(&self, seen: &mut Seen) -> Result<Steps, String> {
        let mut out = Vec::new();
        let mut step = |what, change: &dyn Fn(&mut World)| {
            let mut w = self.clone();
            change(&mut w);
            out.push((what, w));
        };
        if self.late.is_some() {
            step("it arrives late", &|w| w.newest = w.late.take().unwrap());
        }
        let Some(p) = &self.proc else {
            self.without_process(&mut out, seen)?;
            return Ok(out);
        };
        step("crash", &|w| w.crash());
        let idle = match &p.vol {
            Vol::Closed => true,
            Vol::Opening(..) => false,
            // Its last commit has everything.
            Vol::Open(o) => {
                o.pending.is_none()
                    && o.replay.is_none()
                    && !o.mark.wants_commit()
                    && o.has == self.newest.1
            }
        };
        if idle && self.left.stops > 0 {
            step("clean stop", &|w| {
                w.left.stops -= 1;
                w.stop()
            });
        }
        match p.phase {
            Phase::Begun if p.dir.is_some() => step("the log is read", &|w| w.recover()),
            Phase::Read => step("start frame", &|w| w.start_frame()),
            _ => {}
        }
        let s = self.sessions[p.session].as_ref().unwrap();
        if p.dir.is_some() && self.place().or(p.last) != s.synced || p.phase == Phase::Started {
            step("beat", &|w| w.beat());
        }
        let releases = p.released && self.has_old();
        let drops = p.stored.is_some_and(|(epoch, seq)| {
            let recs = &self.dirs[p.dir.unwrap()].recs;
            recs.iter().any(|r| r.epoch == epoch && r.seq <= seq)
        });
        let waits = matches!(&p.vol, Vol::Open(o) if !o.waiting.is_empty());
        if p.phase >= Phase::Started && (releases || drops || waits) {
            step("the log writes", &|w| w.write());
        }
        if self.has_old() && !p.released && !matches!(p.vol, Vol::Opening(..)) {
            let mut w = self.clone();
            w.pass();
            seen.released |= w.me().released;
            w.check_pass()?;
            if w.me().released || bug(Bug::ReleaseOlder) {
                out.push(("pass over the records", w));
            }
        }
        match &p.vol {
            Vol::Closed => self.opens(&mut out, seen)?,
            Vol::Opening(m, ..) => {
                let mut step = |what, change: &dyn Fn(&mut World)| {
                    let mut w = self.clone();
                    change(&mut w);
                    out.push((what, w));
                };
                let is_next = m.0.generation == self.newest.0.generation + 1;
                match is_next {
                    true => step("taken", &|w| w.taken()),
                    false => step("too late", &|w| {
                        let p = w.proc.as_mut().unwrap();
                        (p.vol, p.left) = (Vol::Closed, true);
                    }),
                }
                if self.left.retries > 0 && is_next {
                    step("no answer", &|w| {
                        w.left.retries -= 1;
                        w.late = Some(m.clone());
                        let p = w.proc.as_mut().unwrap();
                        (p.vol, p.left) = (Vol::Closed, true);
                    });
                }
            }
            Vol::Open(o) => self.serves(o, &mut out, seen)?,
        }
        // A hand-off reads the newest manifest, and goes on later.
        let m = &self.newest.0;
        let names_us = self.free(US) == Some(Free::Ours) && m.successor.is_none();
        let may = (p.left && matches!(p.vol, Vol::Closed)) || bug(Bug::GiveOpen);
        if self.left.gives > 0 && p.gives.is_none() && names_us && may {
            let mut w = self.clone();
            w.left.gives -= 1;
            w.proc.as_mut().unwrap().gives = Some(m.generation);
            out.push(("a hand-off looks", w));
        }
        Ok(out)
    }

    fn crash(&mut self) {
        let p = self.proc.take().unwrap();
        let sent = match p.vol {
            Vol::Opening(m, ..) => Some(m),
            Vol::Open(o) => o.pending.map(|(m, _)| m),
            Vol::Closed => None,
        };
        self.late = sent.or(self.late.take());
    }

    /// Every volume that is open has its last change in the bucket.
    fn stop(&mut self) {
        if self.has_old() && !self.me().released {
            self.pass();
        }
        let releases = self.me().released && self.has_old();
        let p = self.proc.as_ref().unwrap();
        let (continued, read) = (p.continued, p.phase >= Phase::Read);
        let mut held = false;
        if read {
            let waits = matches!(&p.vol, Vol::Open(o) if !o.waiting.is_empty());
            if p.phase >= Phase::Started && (releases || waits || p.stored.is_some())
                || !p.earlier.is_empty()
            {
                self.write();
            }
            let place = self.place();
            let (p, d) = self.dir().unwrap();
            held = d.recs.iter().any(|r| r.run == p.run || !p.released);
            if !held && d.ids.len() == 1 {
                // It notes its end.
                d.closed = true;
            }
            let (last, session) = (p.last, p.session);
            self.sessions[session].as_mut().unwrap().synced = place.or(last);
        }
        let p = self.proc.take().unwrap();
        if held && !bug(Bug::StopAlways) {
            return;
        }
        let repeats = p.last.is_some() && p.dir.is_none();
        let s = self.sessions[p.session].as_mut().unwrap();
        s.state = STOPPED;
        s.unclean = (continued && !bug(Bug::ContinuedIsClean)) || repeats;
        self.needs_dir &= !s.real().ended_clean();
    }

    /// One pass over the records from before this process.
    fn pass(&mut self) {
        let p = self.me();
        let releases = match &p.vol {
            Vol::Open(_) if bug(Bug::LeftToHook) => false,
            Vol::Open(o) => !o.mark.needs_old_records(),
            Vol::Opening(..) => false,
            Vol::Closed => !may_need(&self.newest.0, |id| self.holds(id)),
        };
        self.proc.as_mut().unwrap().released |= releases;
        if bug(Bug::ReleaseOlder) {
            let (_, d) = self.dir().unwrap();
            let newest = d.recs.iter().map(|r| r.epoch).max();
            d.recs.retain(|r| Some(r.epoch) == newest);
        }
    }

    fn check_pass(&self) -> Result<(), String> {
        let p = self.me();
        let Vol::Open(o) = &p.vol else { return Ok(()) };
        if !o.mark.needs_old_records() && !p.released {
            return Err("old records stay, and nobody will drop them".into());
        }
        Ok(())
    }

    /// The process takes the volume over, for itself or to give it away.
    fn opens(&self, out: &mut Steps, seen: &mut Seen) -> Result<(), String> {
        let p = self.me();
        let head = &self.newest.0;
        let Some(why) = self.free(US) else {
            return Ok(());
        };
        let gives = match p.gives {
            None => false,
            Some(gen) if gen == head.generation => true,
            Some(_) => {
                let mut w = self.clone();
                w.proc.as_mut().unwrap().gives = None;
                out.push(("the hand-off is too late", w));
                false
            }
        };
        let mut waits = false;
        let holds = |id: &LogId| {
            waits = p.phase == Phase::Begun && p.dir.is_some();
            self.holds(id)
        };
        let fate = MarkFate::of(head, why, US, holds);
        if waits {
            return Ok(());
        }
        let Some(mut fate) = fate else {
            seen.refused = true;
            let mark = head.log.unwrap();
            let had = |d: usize| self.dirs[d].was.contains(&mark.log[0]);
            if p.dir.is_some_and(had) {
                return Err("closed, although its log was in this directory".into());
            }
            return Ok(());
        };
        if fate == MarkFate::Lost && head.owner == US {
            return Err("a node gives up what is in its own log".into());
        }
        // Somebody has released the records, and a manifest that came late wants
        // them.
        let released = p.released && self.has_old();
        if fate == MarkFate::Keep && released {
            fate = MarkFate::KeepAndLost;
        }
        let never = !self.damaged && !self.copied && !released && !self.excused;
        if fate == MarkFate::KeepAndLost && never {
            return Err("a loss, and nothing is missing".into());
        }
        seen.spent |= fate == MarkFate::Spent;
        seen.lost |= matches!(fate, MarkFate::Lost | MarkFate::KeepAndLost);
        let next = self.take(US, p.session, fate)?;
        let mut mark = MarkState::default();
        if next.0.log.is_some() {
            mark.needs_replay();
        }
        let mut w = self.clone();
        let me = w.proc.as_mut().unwrap();
        me.vol = Vol::Opening(next.clone(), mark, false);
        // It is on the list of a beat before.
        me.left = true;
        out.push(("takes it", w.clone()));
        if gives {
            let me = w.proc.as_mut().unwrap();
            (me.vol, me.gives) = (Vol::Opening(next, mark, true), None);
            out.push(("takes it to give it away", w));
        }
        Ok(())
    }

    fn taken(&mut self) {
        let p = self.proc.as_mut().unwrap();
        let Vol::Opening(m, mark, gives) = std::mem::replace(&mut p.vol, Vol::Closed) else {
            unreachable!()
        };
        p.left = false;
        if bug(Bug::DropAtTakeover) {
            p.released = true;
        }
        let replay = m.0.log.map(|l| {
            let lost = m.0.loss.as_ref().is_some_and(|l| l.open);
            (l.log[0], l.epoch, l.seq, lost)
        });
        p.vol = Vol::Open(Open {
            epoch: m.0.epoch,
            has: m.1,
            seq: 0,
            mark,
            replay,
            logs: false,
            waiting: Vec::new(),
            pending: None,
            gives,
        });
        self.newest = m;
    }

    /// What can happen to a volume that is open.
    fn serves(&self, o: &Open, out: &mut Steps, seen: &mut Seen) -> Result<(), String> {
        let p = self.me();
        let with = |change: &dyn Fn(&mut Proc, &mut Open)| {
            let mut w = self.clone();
            let p = w.proc.as_mut().unwrap();
            let Vol::Open(mut o) = std::mem::replace(&mut p.vol, Vol::Closed) else {
                unreachable!()
            };
            change(p, &mut o);
            p.vol = Vol::Open(o);
            w
        };
        if let Some(gen) = p.gives {
            if gen == self.newest.0.generation {
                return Err("a process takes a volume from itself".into());
            }
            let w = with(&|p, _| p.gives = None);
            out.push(("the hand-off is too late", w));
        }
        if let Some((id, epoch, seq, lost)) = o.replay {
            let has = self.replays(o.has, (id, epoch, seq), lost)?;
            seen.replayed |= has != o.has;
            let w = with(&|_, o| {
                (o.has, o.replay) = (has, None);
                o.mark.replayed();
            });
            out.push(("replay", w));
        } else {
            if !o.logs && p.phase == Phase::Ready && o.pending.is_none() && !o.gives {
                let id = log_id(self.dirs[p.dir.unwrap()].ids[0]);
                let w = with(&|_, o| {
                    o.mark.set_log(id);
                    o.logs = true;
                });
                out.push(("the log gets the changes", w));
            }
            if self.left.changes > 0 && !o.gives {
                let change = self.made.len();
                let mut w = with(&|p, o| {
                    o.seq += 1;
                    if o.logs {
                        o.waiting.push(Rec {
                            id: self.dirs[p.dir.unwrap()].ids[0],
                            run: p.run,
                            epoch: o.epoch,
                            seq: o.seq,
                            change,
                            on: o.has,
                        });
                    }
                    o.has |= 1 << change;
                });
                w.left.changes -= 1;
                w.made.push((o.epoch, o.seq + 1));
                out.push(("change", w));
            }
        }
        if let Some((m, seq)) = &o.pending {
            let (m, seq) = (m.clone(), *seq);
            if m.0.generation == self.newest.0.generation + 1 {
                let needed = o.mark.needs_old_records();
                let mut w = with(&|p, o| {
                    o.pending = None;
                    o.mark.stored(m.0.log.is_some());
                    if needed && (o.logs || !bug(Bug::LeftToHook)) {
                        p.released = true;
                    }
                    if o.logs {
                        p.stored = Some((o.epoch, seq));
                    }
                });
                if m.0.successor.is_some() {
                    seen.given = true;
                    w.proc.as_mut().unwrap().vol = Vol::Closed;
                }
                w.newest = m;
                out.push(("stored", w));
            }
        } else if o.mark.may_commit()
            && (o.has != self.newest.1 || o.mark.wants_commit() || o.gives || o.replay.is_some())
        {
            let prev = &self.newest.0;
            let mut next = prev.next();
            next.change_counter += u64::from((o.has & !self.newest.1).count_ones());
            next.successor = o.gives.then(|| OTHER.to_string());
            let mut mark = o.mark;
            mark.plan(&mut next, Some(o.seq), 1);
            if bug(Bug::FirstCommitKeepsMark) && o.mark.needs_old_records() {
                next.log = prev.log;
            } else {
                next.check_follows(prev)?;
            }
            next.validate()?;
            let m = Stored(Rc::new(next), o.has);
            let w = with(&|_, o| {
                o.pending = Some((m.clone(), o.seq));
                o.mark = mark;
            });
            out.push(("commit", w));
        }
        Ok(())
    }

    /// The changes after a replay of what follows `from` in the log.
    fn replays(&self, has: Set, from: (Id, u64, u64), lost: bool) -> Result<Set, String> {
        let (id, epoch, seq) = from;
        let p = self.me();
        let recs = &self.dirs[p.dir.unwrap()].recs;
        let mut recs: Vec<&Rec> = recs
            .iter()
            .filter(|r| (r.id, r.epoch) == (id, epoch) && r.seq > seq)
            .collect();
        recs.sort_by_key(|r| r.seq);
        let mut all = has;
        for (i, r) in recs.iter().enumerate() {
            if r.seq != seq + 1 + i as u64 {
                match lost {
                    true => break,
                    false => return Err("the log has a gap, and says that it is whole".into()),
                }
            }
            if all & 1 << r.change != 0 {
                return Err("a change is replayed twice".into());
            }
            if r.on != all {
                return Err("a change does not fit".into());
            }
            all |= 1 << r.change;
        }
        Ok(all)
    }

    /// What people, the store and the other node do while no process runs.
    fn without_process(&self, out: &mut Steps, seen: &mut Seen) -> Result<(), String> {
        let mut limited = |what, of: fn(&mut Limits) -> &mut u8, change: &dyn Fn(&mut World)| {
            let mut w = self.clone();
            let left = of(&mut w.left);
            if *left > 0 {
                *left -= 1;
                change(&mut w);
                out.push((what, w));
            }
        };
        let mut copies = Vec::new();
        for to in 0..self.dirs.len() {
            // Nobody can save a change whose only record is overwritten.
            let mut w = self.clone();
            if self.left.copies > 0 {
                w.left.copies -= 1;
                w.dirs[to] = w.dirs[1 - to].clone();
                w.copied = true;
                if w.check().is_ok() {
                    copies.push(("a copy", w));
                }
            }
        }
        let first = &self.dirs[0];
        for from in 0..first.recs.len() {
            limited("damage", |l| &mut l.damages, &|w| {
                w.dirs[0].recs.truncate(from);
                (w.dirs[0].damaged, w.damaged) = (true, true);
            });
        }
        if !first.fresh {
            limited("the file `id` is damaged", |l| &mut l.ids, &|w| {
                let d = &mut w.dirs[0];
                d.was.retain(|id| {
                    d.recs.iter().any(|r| r.id == *id) || d.ids[0] == *id && !d.frames.is_empty()
                });
                (d.ids, d.past, d.closed) = (vec![UNKNOWN], Vec::new(), false);
                w.damaged = true;
            });
        }
        let claimed = self.sessions[self.claim].as_ref();
        limited("a build of part a", |l| &mut l.part_a, &|w| {
            w.break_session(w.claim);
            let before = w.sessions[w.claim].clone();
            let clean = before.as_ref().is_some_and(|s| s.real().ended_clean());
            w.excused |= clean && w.newest.0.log.is_some();
            let carried = before.and_then(|s| s.carried(false));
            w.claim = w.sessions.len();
            w.sessions.push(Some(Session {
                ours: true,
                state: LIVE,
                run: false,
                unclean: true,
                synced: carried.filter(|_| !bug(Bug::PartAForgets)),
                lock: None,
            }));
        });
        limited("a month passes", |l| &mut l.months, &|w| {
            w.sessions.iter_mut().for_each(|s| *s = None);
            (w.late, w.excused) = (None, true);
        });
        out.append(&mut copies);
        if claimed.is_some_and(|s| s.ours && s.lock.is_none() && s.state == LIVE && !s.run) {
            let mut w = self.clone();
            w.sessions[self.claim].as_mut().unwrap().state = STOPPED;
            out.push(("part a stops", w));
        }
        for (i, s) in self.sessions.iter().enumerate() {
            let Some(s) = s else { continue };
            let mut deleted = |what, of: fn(&mut Limits) -> &mut u8| {
                let mut w = self.clone();
                let left = of(&mut w.left);
                if *left > 0 {
                    *left -= 1;
                    w.sessions[i] = None;
                    w.excused |= w.newest.0.log.is_some();
                    out.push((what, w));
                }
            };
            if s.real().ended_clean() {
                deleted("an hour passes", |l| &mut l.deletes);
            }
        }
        if self.left.takes > 0 {
            self.other_takes(out, seen)?;
        }
        if self.left.starts > 0 {
            let blind = (self.left.blind > 0).then_some(None);
            for dir in (0..self.dirs.len()).map(Some).chain(blind) {
                let mut w = self.clone();
                w.left.blind -= u8::from(dir.is_none());
                w.begin(dir, false)?;
                seen.continued |= w.me().continued;
                let what = ["start with the first", "start with the second"];
                let what = dir.map_or("start without a log", |d| what[d]);
                out.push((what, w));
                if self.left.boots > 0 && dir.is_some() {
                    let mut w = self.clone();
                    w.left.boots -= 1;
                    w.begin(dir, true)?;
                    out.push(("start of the machine", w));
                }
            }
        }
        Ok(())
    }

    /// The other node takes the volume, which it can while nobody beats, and stops.
    fn other_takes(&self, out: &mut Steps, seen: &mut Seen) -> Result<(), String> {
        let mut w = self.clone();
        w.left.takes -= 1;
        let session = self.newest.0.session as usize;
        if session > 0 && self.newest.0.successor.is_none() {
            w.break_session(session - 1);
        }
        let Some(why) = w.free(OTHER) else {
            return Ok(());
        };
        let head = &self.newest.0;
        let fate = MarkFate::of(head, why, OTHER, |_| Holds::No);
        let fate = fate.ok_or("closed for another node")?;
        seen.spent |= fate == MarkFate::Spent;
        seen.lost |= fate == MarkFate::Lost;
        w.sessions.push(Some(Session {
            ours: false,
            state: STOPPED,
            run: true,
            unclean: false,
            synced: None,
            lock: None,
        }));
        w.newest = w.take(OTHER, w.sessions.len() - 1, fate)?;
        out.push(("the other node takes it", w));
        Ok(())
    }

    /// Nobody confirms a change later than it could, since that changes nothing.
    fn confirm(&mut self, seen: &mut Seen) {
        let Some(p) = &self.proc else { return };
        let Vol::Open(o) = &p.vol else { return };
        if !o.logs || !o.mark.holds() || p.phase != Phase::Ready {
            return;
        }
        for r in &self.dirs[p.dir.unwrap()].recs {
            if r.epoch == o.epoch {
                self.confirmed |= 1 << r.change;
                seen.confirmed = true;
            }
        }
    }

    fn tidy(&mut self) {
        let next = self.newest.0.generation + 1;
        self.late.take_if(|m| m.0.generation != next);
    }

    fn check(&self) -> Result<(), String> {
        let Stored(newest, has) = &self.newest;
        let is_open = newest.loss.as_ref().is_some_and(|l| l.open);
        for (i, (epoch, seq)) in self.made.iter().enumerate() {
            if self.confirmed & 1 << i == 0 || has & 1 << i != 0 || is_open {
                continue;
            }
            let behind = newest
                .log
                .is_some_and(|m| m.epoch == *epoch && m.seq < *seq);
            let is_there = |d: &Dir| {
                let mark = newest.log.unwrap();
                d.recs
                    .iter()
                    .any(|r| r.change == i && log_id(r.id) == mark.log)
            };
            // After damage the next opening has to say it.
            if !behind || !(self.damaged || self.dirs.iter().any(is_there)) {
                return Err("a confirmed change is gone without a word".into());
            }
        }
        Ok(())
    }
}

/// Visits every state. An error has the steps that lead to it.
fn explore(limits: Limits) -> Result<Seen, String> {
    let mut seen = Seen::default();
    let mut known = HashSet::new();
    // How each state was reached first.
    let mut from: Vec<(u32, &'static str)> = vec![(0, "start")];
    let mut open = VecDeque::from([(0, World::new(limits))]);
    let path = |from: &[(u32, &'static str)], mut i: u32| {
        let mut steps = Vec::new();
        while i > 0 {
            steps.push(from[i as usize].1);
            i = from[i as usize].0;
        }
        steps.reverse();
        steps.join(", ")
    };
    while let Some((i, w)) = open.pop_front() {
        let steps = w
            .steps(&mut seen)
            .map_err(|e| format!("{e}: {}", path(&from, i)))?;
        for (what, mut next) in steps {
            next.tidy();
            next.confirm(&mut seen);
            let mut h = DefaultHasher::new();
            next.hash(&mut h);
            if !known.insert(h.finish()) {
                continue;
            }
            from.push((i, what));
            let at = from.len() as u32 - 1;
            next.check()
                .map_err(|e| format!("{e}: {}", path(&from, at)))?;
            open.push_back((at, next));
        }
    }
    seen.states = known.len();
    Ok(seen)
}

/// As [`explore`], with one rule broken.
fn explore_with(b: Option<Bug>, rule: Option<Wrong>, limits: Limits) -> Result<Seen, String> {
    BUG.set(b);
    WRONG.set(rule);
    let t = std::time::Instant::now();
    let found = explore(limits);
    println!("{b:?} {rule:?} {:?}: {found:?}", t.elapsed());
    found
}

const DAMAGE: Limits = Limits { damages: 1, ..NONE };
const IDS: Limits = Limits { ids: 1, ..NONE };
const DELETES: Limits = Limits { deletes: 1, ..NONE };
const MONTHS: Limits = Limits { months: 1, ..NONE };
const BOOTS: Limits = Limits { boots: 1, ..NONE };
const PART_A: Limits = Limits { part_a: 1, ..NONE };
const TAKES: Limits = Limits { takes: 1, ..NONE };
const RETRIES: Limits = Limits { retries: 1, ..NONE };
const GIVES: Limits = Limits {
    gives: 1,
    takes: 1,
    ..NONE
};
const TWO: Limits = Limits { dirs: 2, ..NONE };
const COPY: Limits = Limits { copies: 1, ..TWO };

/// Only the process dies, and the log is always there.
const KILLED: Limits = Limits {
    stops: 0,
    blind: 0,
    ..NONE
};

/// With one clean stop at most, and always with a log.
const fn less(limits: Limits) -> Limits {
    Limits {
        stops: 1,
        blind: 0,
        ..limits
    }
}

fn nothing_is_lost(all: &[Limits]) {
    std::thread::scope(|s| {
        for limits in all {
            s.spawn(|| explore_with(None, None, *limits).unwrap());
        }
    });
}

#[test]
fn nothing_is_lost_without_a_word() {
    let seen = explore(NONE).unwrap();
    assert!(seen.confirmed && seen.replayed && seen.continued && seen.spent);
    assert!(seen.lost && seen.refused && seen.released);
    nothing_is_lost(&[DAMAGE, IDS, DELETES, MONTHS, TAKES, TWO]);
    let once = |limits| Limits {
        starts: 2,
        ..limits
    };
    nothing_is_lost(&[BOOTS, once(PART_A), RETRIES, once(GIVES), COPY].map(less));
}

/// Some minutes, even with `--release`, and some GB of memory.
#[test]
#[ignore = "takes minutes"]
fn more_of_every_replay() {
    nothing_is_lost(&[BOOTS, PART_A, RETRIES, GIVES, COPY]);
    nothing_is_lost(&[
        Limits { starts: 4, ..NONE },
        Limits { changes: 3, ..NONE },
        less(Limits { damages: 1, ..COPY }),
        less(Limits { takes: 1, ..COPY }),
    ]);
    // It is hidden by this rule that a mark of before is not spent.
    let late = Limits {
        retries: 1,
        ..BOOTS
    };
    explore_with(Some(Bug::StopAlways), None, late).unwrap();
}

/// Each rule is needed: without it the model finds what goes wrong.
#[test]
fn each_rule_of_the_replay_is_needed() {
    let gone = "a confirmed change is gone without a word";
    let untrue = "a loss, and nothing is missing";
    let not_used = "the right directory is not used";
    let late = Limits {
        stops: 1,
        blind: 0,
        boots: 1,
        retries: 1,
        ..NONE
    };
    let mut broken: Vec<(Option<Bug>, Option<Wrong>, Limits, &str)> = [
        (Bug::MarkMoved, NONE, gone),
        (Bug::FirstCommitKeepsMark, NONE, gone),
        (Bug::DropAtTakeover, NONE, gone),
        (Bug::AskTheDirectory, Limits { stops: 0, ..COPY }, gone),
        (Bug::SyncedTooSoon, NONE, untrue),
        (Bug::BreakForgets, BOOTS, untrue),
        (Bug::PartAForgets, PART_A, untrue),
        (Bug::RepeatAlways, TWO, "nobody needs another directory"),
        (Bug::RepeatNever, TWO, untrue),
        (Bug::NoPast, DAMAGE, not_used),
        (Bug::PastFromFile, IDS, not_used),
        (
            Bug::NewForgets,
            DELETES,
            "closed, although its log was in this directory",
        ),
        (Bug::LeftToHook, NONE, "old records stay"),
        (Bug::SameId, DAMAGE, gone),
        (
            Bug::NewIsWhole,
            Limits {
                months: 1,
                stops: 1,
                blind: 0,
                twins: true,
                ..TWO
            },
            gone,
        ),
        (Bug::ContinuedIsClean, DAMAGE, gone),
        (
            Bug::ReleaseOlder,
            Limits {
                changes: 3,
                ..KILLED
            },
            gone,
        ),
        (
            Bug::NoChecksum,
            Limits {
                starts: 4,
                stops: 0,
                blind: 0,
                twins: true,
                ..TWO
            },
            gone,
        ),
        (Bug::NoStartFrame, less(COPY), gone),
        (Bug::ReadyTooSoon, less(COPY), untrue),
        (Bug::AnyDirectory, TWO, untrue),
        (Bug::GiveOpen, GIVES, "a process takes a volume from itself"),
    ]
    .map(|(b, limits, what)| (Some(b), None, limits, what))
    .into();
    broken.extend(
        [
            (Wrong::CommitBeforeReplay, NONE, gone),
            (Wrong::DropOldOfOpen, NONE, gone),
            (Wrong::ConfirmBeforeStored, NONE, gone),
            (Wrong::DamagedIsSound, DAMAGE, gone),
            (
                Wrong::LoseOwn,
                NONE,
                "a node gives up what is in its own log",
            ),
            (Wrong::NoLoss, DAMAGE, gone),
        ]
        .map(|(rule, limits, what)| (None, Some(rule), limits, what)),
    );
    // The first one hides the second.
    let refused = "a takeover with Spent";
    broken.push((Some(Bug::StopAlways), Some(Wrong::SpendKept), late, refused));
    std::thread::scope(|s| {
        for (b, rule, limits, what) in broken {
            s.spawn(move || {
                let found = explore_with(b, rule, limits);
                let e = found.expect_err(&format!("{b:?} {rule:?} was not found"));
                assert!(e.contains(what), "{b:?} {rule:?}: {e}");
            });
        }
    });
}
