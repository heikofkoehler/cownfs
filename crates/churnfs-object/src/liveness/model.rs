//! Every order in which an owner, two takers and the store can act, in small
//! steps of a clock of their own. The decisions are those of the real code:
//! [`Beats`], [`Watch`], [`judge`] and [`holds_at`].
//!
//! P owns the volume. Its beats are requests that reach the store at any later
//! time or never, and whose answers arrive at any later time or never. P may
//! also commit and stop cleanly. Q and R want the volume: they read the newest
//! manifest, then the session it names, and send a break or a takeover
//! manifest, which reaches the store at any later time or never. Each of them
//! can stand still for any time, or forever, which is the same as to die: that
//! is no step, since time passes and nothing else has to happen.
//!
//! Q does not want the volume from R. So nobody breaks the session of the last
//! taker, and its beats are not looked at: it always is confirmed.
//!
//! N is the next process of P's node. It reads the session of P, and goes on
//! with it if its lock proves that P is dead. Then it serves the volume, whose
//! manifest names its session. P can be dead, and its beats still be on their
//! way; or it lives beside another directory or on another machine, and may
//! stand still there. It can also be set back to an earlier state with its
//! memory, like a machine that is restored while it runs.
//!
//! Checked in every state:
//!
//! - once an owner has served, no earlier one serves. So no read is older than
//!   a write that a later owner has acknowledged;
//! - a session is broken only if no beat of it was stored for `W`;
//! - if P is dead, a taker that goes on serves soon;
//! - no two processes that live have one session;
//! - a beat replaces only one that its process knows, and never the end of a
//!   session.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};

use super::*;

/// One step of the clock.
const TICK: Duration = Duration::from_secs(1);
const T: u32 = 3;
const W: u32 = 4;

const P: usize = 0;
const NAMES: [&str; 3] = ["p", "q", "r"];

/// Which process began the beats of a session: its `run`.
const RUN_OF_P: u64 = 1;
const RUN_OF_N: u64 = 2;

/// Where P is, as the lock of N tells.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Place {
    /// It had the lock that N has now.
    Here,
    /// On a machine that was started at another time, or in another directory of
    /// this one: with a lock of its own.
    OtherBoot,
    OtherDirectory,
}

/// What is wrong with the code, to show that the model would find it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bug {
    None,
    /// A beat confirms as of when its answer arrives.
    ConfirmAtAnswer,
    /// A beat that is found later confirms as of then.
    ConfirmFoundNow,
    /// A taker waits for less than `T`.
    ShortWait,
    /// A break does not say which version it replaces.
    BlindBreak,
    /// A taker does not wait for the break.
    LiveIsFree,
    /// The owner says `stopped` and serves on until it has the answer.
    StoppedFirst,
    /// N has the lock of a directory, and takes that for a proof.
    NoBootId,
    NoInode,
    /// N goes on with a session that was silent for `W`, without a proof.
    GoOnAfterWait,
    /// A beat that is found is known by its number.
    FoundByNumber,
    /// Each live object with the own `run` counts as known.
    FoundByRun,
    /// N does not say which version it replaces.
    GoOnBlindly,
    /// N goes on with a session that has ended.
    GoOnWithEnded,
    /// The first beat of N confirms as of its answer.
    GoOnAtAnswer,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Object {
    version: u32,
    seq: u64,
    run: u64,
    word: u64,
    state: SessionState,
    /// For the check of 2.
    stored_at: u32,
}

/// A write on its way to the store.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Write {
    Beat {
        expected: u32,
        /// Of P or N.
        run: u64,
        word: u64,
        stops: bool,
    },
    Break {
        of: usize,
        expected: u32,
    },
    /// The takeover manifest that follows generation `after`.
    Manifest {
        by: usize,
        after: usize,
    },
}

/// A beat of P or N that has no answer yet, or whose answer was not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Request {
    Sent,
    Stored(u32),
    Refused,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Process {
    beats: Beats,
    at: Option<Stamp>,
    over: bool,
    /// The generation at which it took the volume, if it thinks it has it.
    since: Option<usize>,
    /// When it last beat.
    beat_at: u32,
}

/// A taker: the manifest it has read, and what it watches.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Taker {
    head: Option<usize>,
    of: usize,
    watch: Watch,
    looked_at: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct World {
    now: u32,
    sessions: Vec<Object>,
    processes: Vec<Process>,
    takers: Vec<Taker>,
    /// Who wrote each generation.
    log: Vec<usize>,
    net: Vec<Write>,
    /// How many beats there were: each word has the number of its own.
    words: u64,
    place: Place,
    /// P is gone. Unlike one that stands still it has given up its lock.
    dead: bool,
    /// What P was when its machine was saved. It can be set back to that once.
    saved: Option<Process>,
    set_back: bool,
    next: Next,
    /// P's own view of the log and of its request.
    committed: usize,
    request: Option<Request>,
    stopping: bool,
    /// The latest owner that has served, by the generation it took.
    served: usize,
}

/// What N does. Its `Process` is the last one of the list.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Next {
    /// It has not looked yet, or looks again and watches.
    Looks(Watch),
    /// It has read this version with this number, and will replace it.
    Sends(u32, u64),
    Waits(Request),
    Has,
    /// It begins a session of its own, as Q does, or ends.
    Gone,
}

/// How much is tried.
#[derive(Clone, Copy)]
struct Limits {
    /// Where P is if there is an N.
    next: Option<Place>,
    /// P's machine can be saved and set back.
    restore: bool,
    processes: usize,
    /// P's requests without an answer, one after the other.
    lost: usize,
    /// Writes under way at once.
    net: usize,
    /// P may also commit and stop.
    more: bool,
    /// P's beats take time. Otherwise each is one step, like those of Q.
    slow: bool,
}

struct Model {
    bug: Bug,
    limits: Limits,
    start: Stamp,
}

fn version(n: u32) -> ETag {
    ETag::new(n.to_string())
}

/// A word that no other beat has, with the number of the beat in it.
fn word_of(seq: u64, n: u64) -> u64 {
    n << 16 | seq
}

fn number_of(word: u64) -> u64 {
    word & 0xffff
}

/// The lock of a process that is there, as one sees it that is [`Place::Here`].
fn lock_of(place: Place) -> LockFile {
    LockFile {
        boot: if place == Place::OtherBoot { "b" } else { "a" }.into(),
        dev: 1,
        ino: if place == Place::OtherDirectory { 2 } else { 1 },
    }
}

fn number(v: Option<&ETag>) -> u32 {
    v.expect("always set").as_str().parse().unwrap()
}

impl Model {
    fn stamp(&self, now: u32) -> Stamp {
        self.start.plus(TICK * now)
    }

    /// The policy of a taker.
    fn policy(&self) -> LivenessPolicy {
        let wait = match self.bug {
            Bug::ShortWait => T - 1,
            _ => W,
        };
        LivenessPolicy {
            interval: TICK,
            stale_after: TICK * T,
            margin: Duration::ZERO,
        }
        .waiting(TICK * wait)
    }

    fn first(&self) -> World {
        let n = self.limits.processes;
        let process = |i: usize| {
            let mut beats = Beats::default();
            beats.begin(self.stamp(0), word_of(1, i as u64));
            let at = beats.stored(version(1));
            if i == n {
                // N has begun nothing yet.
                return Process {
                    beats: Beats::default(),
                    at: None,
                    over: false,
                    since: None,
                    beat_at: u32::MAX,
                };
            }
            Process {
                beats,
                at,
                over: false,
                since: (i == P).then_some(0),
                beat_at: 0,
            }
        };
        let object = |i: usize| Object {
            version: 1,
            seq: 1,
            run: RUN_OF_P,
            word: word_of(1, i as u64),
            state: SessionState::Live,
            stored_at: 0,
        };
        let taker = Taker {
            head: None,
            of: P,
            watch: self.watch(0),
            looked_at: u32::MAX,
        };
        World {
            now: 0,
            sessions: (0..n).map(object).collect(),
            processes: (0..n + usize::from(self.limits.next.is_some()))
                .map(process)
                .collect(),
            takers: vec![taker; n],
            log: vec![P],
            net: Vec::new(),
            words: n as u64,
            place: self.limits.next.unwrap_or(Place::Here),
            dead: false,
            saved: None,
            set_back: false,
            next: Next::Looks(self.watch(0)),
            committed: 0,
            request: None,
            stopping: false,
            served: 0,
        }
    }

    fn watch(&self, now: u32) -> Watch {
        Watch {
            until: self.stamp(now).instant(),
            ..Watch::default()
        }
    }

    fn read(&self, w: &World, of: usize) -> Option<FoundSession> {
        let o = &w.sessions[of];
        let object = SessionObject {
            run: Some(o.run),
            beat: Some(o.word),
            lock: Some(lock_of(w.place)),
            ..SessionObject::new(NAMES[of], of as u64 + 1, o.seq, o.state)
        };
        Some((Some(object), version(o.version)))
    }

    /// The same as the process `i` sees it, with what is wrong with its eyes.
    fn read_own(&self, w: &World, i: usize) -> Option<FoundSession> {
        let mut found = self.read(w, self.session_of(i));
        let beats = &w.processes[i].beats;
        let object = found.as_mut()?.0.as_mut()?;
        let run = if i == self.n() { RUN_OF_N } else { RUN_OF_P };
        let known = match self.bug {
            Bug::FoundByNumber => (beats.unresolved.iter())
                .map(|(word, _)| *word)
                .find(|word| number_of(*word) == object.seq),
            Bug::FoundByRun if object.run == Some(run) => beats.stored,
            _ => None,
        };
        object.beat = known.or(object.beat);
        found
    }

    /// The place of N in the list of processes.
    fn n(&self) -> usize {
        self.limits.processes
    }

    fn session_of(&self, process: usize) -> usize {
        if process == self.n() {
            P
        } else {
            process
        }
    }

    /// A new word for the beat after number `seq`.
    fn word(w: &mut World, seq: u64) -> u64 {
        w.words += 1;
        word_of(seq + 1, w.words)
    }

    /// `If-Match`. Returns the new version.
    fn replace(
        &self,
        w: &mut World,
        of: usize,
        expected: Option<u32>,
        (run, word): (u64, u64),
        state: SessionState,
    ) -> Option<u32> {
        let now = w.now;
        let o = &mut w.sessions[of];
        if expected.is_some_and(|v| v != o.version) {
            return None;
        }
        *o = Object {
            version: o.version + 1,
            seq: number_of(word),
            run,
            word,
            state,
            stored_at: now,
        };
        Some(o.version)
    }

    fn serves(&self, w: &World, i: usize) -> bool {
        let p = &w.processes[i];
        let now = self.stamp(w.now);
        if i == P && w.dead {
            return false;
        }
        let last = i == self.limits.processes - 1;
        let at = if last { Some(now) } else { p.at };
        p.since.is_some() && holds_at(at, p.over, &now, TICK * T)
    }

    fn confirm(p: &mut Process, t0: Option<Stamp>) {
        if let Some(t0) = t0 {
            if p.at.is_none_or(|at| at.is_before(&t0)) {
                p.at = Some(t0);
            }
        }
    }

    /// The process finds something else than it expected in its object.
    fn read_back(&self, w: &mut World, i: usize) {
        let found = self.read_own(w, i);
        let now = self.stamp(w.now);
        let p = &mut w.processes[i];
        match p.beats.found(found) {
            Found::Beat(t0) => {
                let late = self.bug == Bug::ConfirmFoundNow;
                Self::confirm(p, Some(if late { now } else { t0 }));
            }
            Found::Same => {}
            Found::Stopped | Found::Over => p.over = true,
        }
    }

    /// The store gets a write.
    fn store(&self, w: &mut World, write: Write) -> Result<(), String> {
        match write {
            Write::Beat {
                expected,
                run,
                word,
                stops,
            } => {
                let state = match stops {
                    true => SessionState::Stopped,
                    false => SessionState::Live,
                };
                let blind = run == RUN_OF_N && self.bug == Bug::GoOnBlindly;
                let expected = (!blind).then_some(expected);
                let before = w.sessions[P].clone();
                let stored = self.replace(w, P, expected, (run, word), state);
                if stored.is_some() && before.state.is_final() {
                    return Err("a session goes on after its end".into());
                }
                let answer = stored.map_or(Request::Refused, Request::Stored);
                // Only the newest request can still be waited for.
                let newest = |i: usize| w.processes[i].beats.unresolved.back();
                let waits = |i: usize| newest(i).is_some_and(|(newest, _)| *newest == word);
                if run == RUN_OF_P && w.request == Some(Request::Sent) && waits(P) {
                    if stored.is_some() {
                        self.knows(w, P, before.word)?;
                    }
                    w.request = Some(answer);
                } else if run == RUN_OF_N && waits(self.n()) {
                    if w.next == Next::Waits(Request::Sent) {
                        w.next = Next::Waits(answer);
                    }
                }
            }
            Write::Break { of, expected } => {
                let last = w.sessions[of].stored_at;
                let blind = self.bug == Bug::BlindBreak;
                let expected = (!blind).then_some(expected);
                let broken = self.replace(w, of, expected, (0, 0), SessionState::Broken);
                let soon = broken.is_some() && w.now - last < W;
                // With a bug, look for what comes of it.
                if soon && self.bug == Bug::None {
                    return Err(format!("{} beat at {last} and was broken", NAMES[of]));
                }
            }
            Write::Manifest { by, after } => {
                if w.log.len() == after + 1 {
                    w.log.push(by);
                    w.processes[by].since = Some(after + 1);
                }
            }
        }
        Ok(())
    }

    /// The process `i` has replaced a beat with this word.
    fn knows(&self, w: &World, i: usize, word: u64) -> Result<(), String> {
        let beats = &w.processes[i].beats;
        let known = beats.unresolved.iter().any(|(w, _)| *w == word);
        match known || beats.stored == Some(word) {
            true => Ok(()),
            false => Err(format!(
                "{} goes on after a beat it does not know",
                self.name(i)
            )),
        }
    }

    fn name(&self, process: usize) -> &'static str {
        if process == self.n() {
            "n"
        } else {
            NAMES[process]
        }
    }

    fn send(&self, w: &mut World, write: Write) {
        if !w.net.contains(&write) {
            w.net.push(write);
            w.net.sort_unstable();
        }
    }

    /// A taker reads the session that the manifest it has read names.
    fn look(&self, w: &mut World, i: usize) {
        let taker = &mut w.takers[i];
        let Some(head) = taker.head.take() else {
            return;
        };
        taker.looked_at = w.now;
        let of = self.session_of(w.log[head]);
        if of > i {
            return;
        }
        if taker.of != of {
            taker.of = of;
            taker.watch = self.watch(w.now);
        }
        let found = self.read(w, of);
        let now = self.stamp(w.now).instant();
        let taker = &mut w.takers[i];
        let verdict = match of == i {
            true => Verdict::Free(Free::Ours),
            false => judge(&mut taker.watch, found.as_ref(), (now, now), &self.policy()),
        };
        let manifest = Write::Manifest { by: i, after: head };
        match verdict {
            Verdict::Free(_) => self.send(w, manifest),
            Verdict::Due if self.bug == Bug::LiveIsFree => self.send(w, manifest),
            Verdict::Due => {
                let expected = number(taker.watch.version());
                // It looks again at once.
                taker.looked_at = u32::MAX;
                self.send(w, Write::Break { of, expected });
            }
            Verdict::Wait if self.bug == Bug::LiveIsFree => self.send(w, manifest),
            Verdict::Wait => {}
        }
    }

    /// A beat that is answered at once.
    fn beat(&self, w: &mut World, i: usize) {
        let word = Self::word(w, w.processes[i].beats.seq);
        w.processes[i].beat_at = w.now;
        let p = &mut w.processes[i];
        let last = number(p.beats.last.as_ref());
        p.beats.begin(self.stamp(w.now), word);
        let run = if i == self.n() { RUN_OF_N } else { RUN_OF_P };
        let of = self.session_of(i);
        match self.replace(w, of, Some(last), (run, word), SessionState::Live) {
            Some(v) => {
                let p = &mut w.processes[i];
                let t0 = p.beats.stored(version(v));
                Self::confirm(p, t0);
            }
            None => self.read_back(w, i),
        }
    }

    /// Every state that one step leads to.
    fn steps(&self, w: &World) -> Result<Vec<World>, String> {
        let mut out = Vec::new();
        let mut step = |f: &dyn Fn(&mut World)| {
            let mut next = w.clone();
            f(&mut next);
            out.push(next);
        };
        step(&|w| w.now += 1);
        let room = w.net.len() < self.limits.net;
        let p = &w.processes[P];
        let begins = w.request.is_none() && !p.over && !w.stopping && room && self.limits.slow;
        let begins = begins && !w.dead;
        if begins && p.beat_at < w.now {
            step(&|w| self.begin(w, false));
        }
        if begins && self.limits.more {
            step(&|w| self.begin(w, true));
        }
        if self.limits.more && p.since.is_some() && w.log.len() < 3 && !w.dead {
            step(&|w| {
                if w.log.len() == w.committed + 1 {
                    w.committed = w.log.len();
                    w.log.push(P);
                } else {
                    // Fenced.
                    w.processes[P].since = None;
                }
            });
        }
        if w.request.is_some() && p.beats.unresolved.len() <= self.limits.lost {
            step(&|w| w.request = None);
        }
        if !matches!(w.request, None | Some(Request::Sent)) {
            step(&|w| self.answered(w));
        }
        if self.limits.next.is_some() {
            if !w.dead {
                step(&|w| (w.dead, w.request) = (true, None));
            }
            self.steps_of_n(w, room, &mut step);
        }
        if self.limits.restore && w.request.is_none() && !p.over {
            if w.saved.is_none() {
                step(&|w| w.saved = Some(w.processes[P].clone()));
            } else if !w.set_back {
                step(&|w| {
                    w.processes[P] = w.saved.clone().expect("looked");
                    w.set_back = true;
                });
            }
        }
        for i in 0..self.limits.processes {
            let p = &w.processes[i];
            let in_one_step = if i == P {
                !self.limits.slow
            } else {
                i < self.limits.processes - 1
            };
            if in_one_step && p.beat_at < w.now && !p.over {
                step(&|w| self.beat(w, i));
            }
            if i != P && p.since.is_none() && !p.over && room {
                match w.takers[i].head {
                    None if w.takers[i].looked_at != w.now => {
                        step(&|w| w.takers[i].head = Some(w.log.len() - 1));
                    }
                    None => {}
                    Some(_) => step(&|w| self.look(w, i)),
                }
            }
        }
        for n in 0..w.net.len() {
            let mut next = w.clone();
            let write = next.net.remove(n);
            self.store(&mut next, write)?;
            out.push(next);
        }
        Ok(out)
    }

    /// What N can do next.
    fn steps_of_n(&self, w: &World, room: bool, step: &mut dyn FnMut(&dyn Fn(&mut World))) {
        let n = self.n();
        let p = &w.processes[n];
        match &w.next {
            // It gets the lock if P is gone, or had another one.
            Next::Looks(_) if w.dead || w.place != Place::Here => {
                if p.beat_at != w.now {
                    step(&|w| self.look_of_n(w));
                }
            }
            Next::Sends(expected, seq) if room => step(&|w| {
                let word = Self::word(w, *seq);
                let p = &mut w.processes[n];
                // As `go_on` does.
                (p.beats.last, p.beats.seq) = (Some(version(*expected)), *seq);
                p.beats.begin(self.stamp(w.now), word);
                p.beat_at = w.now;
                w.next = Next::Waits(Request::Sent);
                let beat = Write::Beat {
                    expected: *expected,
                    run: RUN_OF_N,
                    word,
                    stops: false,
                };
                self.send(w, beat);
            }),
            Next::Waits(answer) => {
                // An error, whatever became of the beat.
                if p.beats.unresolved.len() <= 1 {
                    step(&|w| self.tried_by_n(w));
                }
                match *answer {
                    Request::Sent => {}
                    Request::Refused => step(&|w| self.tried_by_n(w)),
                    Request::Stored(v) => step(&|w| {
                        let now = self.stamp(w.now);
                        let p = &mut w.processes[n];
                        let t0 = p.beats.stored(version(v));
                        let late = self.bug == Bug::GoOnAtAnswer;
                        Self::confirm(p, if late { Some(now) } else { t0 });
                        w.next = Next::Has;
                    }),
                }
            }
            Next::Has if !p.over => {
                if p.beat_at != w.now {
                    step(&|w| self.beat(w, n));
                }
                // Its session has the volume already.
                let head = w.log.len() - 1;
                let ours = self.session_of(w.log[head]) == P;
                let manifest = Write::Manifest { by: n, after: head };
                if p.since.is_none() && ours && room && !w.net.contains(&manifest) {
                    step(&|w| self.send(w, manifest.clone()));
                }
            }
            _ => {}
        }
    }

    /// N reads the session that the claim names.
    fn look_of_n(&self, w: &mut World) {
        let found = self.read(w, P);
        w.processes[self.n()].beat_at = w.now;
        let (Some(object), version) = found.clone().expect("never deleted") else {
            unreachable!()
        };
        let mut ours = lock_of(Place::Here);
        let theirs = object.lock.clone().expect("P has one");
        match self.bug {
            Bug::NoBootId => ours.boot = theirs.boot,
            Bug::NoInode => (ours.dev, ours.ino) = (theirs.dev, theirs.ino),
            _ => {}
        }
        let mut judged = object.clone();
        if self.bug == Bug::GoOnWithEnded {
            judged.state = SessionState::Live;
        }
        let Next::Looks(watch) = &mut w.next else {
            unreachable!()
        };
        let now = self.start.plus(TICK * w.now).instant();
        let verdict = judge(watch, found.as_ref(), (now, now), &self.policy());
        let waited = self.bug == Bug::GoOnAfterWait && verdict == Verdict::Due;
        if proves_dead(&judged, &ours) || waited {
            w.next = Next::Sends(number(Some(&version)), object.seq);
        } else if self.bug != Bug::GoOnAfterWait || object.state.is_final() {
            w.next = Next::Gone;
        }
    }

    /// The first beat of N was refused, or had no answer.
    fn tried_by_n(&self, w: &mut World) {
        let found = self.read_own(w, self.n());
        let p = &mut w.processes[self.n()];
        w.next = match tried(&mut p.beats, found, Some(RUN_OF_P)) {
            Tried::Ours(t0) => {
                Self::confirm(p, Some(t0));
                Next::Has
            }
            Tried::Again(object, version) => Next::Sends(number(Some(&version)), object.seq),
            Tried::Ended | Tried::InUse => Next::Gone,
        };
    }

    /// P sends a beat, or the last one.
    fn begin(&self, w: &mut World, stops: bool) {
        let word = Self::word(w, w.processes[P].beats.seq);
        w.stopping = stops;
        let p = &mut w.processes[P];
        p.beat_at = w.now;
        if stops && self.bug != Bug::StoppedFirst {
            p.over = true;
        }
        let last = number(p.beats.last.as_ref());
        p.beats.begin(self.stamp(w.now), word);
        w.request = Some(Request::Sent);
        let expected = last;
        self.send(
            w,
            Write::Beat {
                expected,
                run: RUN_OF_P,
                word,
                stops,
            },
        );
    }

    /// P reads the answer to its request.
    fn answered(&self, w: &mut World) {
        let now = self.stamp(w.now);
        match w.request.take() {
            Some(Request::Stored(v)) => {
                let p = &mut w.processes[P];
                let t0 = p.beats.stored(version(v));
                let late = self.bug == Bug::ConfirmAtAnswer;
                Self::confirm(p, if late { Some(now) } else { t0 });
                p.over |= w.stopping;
            }
            Some(Request::Refused) => self.read_back(w, P),
            _ => unreachable!(),
        }
    }

    fn check(&self, w: &mut World) -> Result<(), String> {
        // With these bugs, look for what comes of it.
        let shown = [Bug::NoBootId, Bug::NoInode].contains(&self.bug);
        if w.next == Next::Has && !w.dead && !shown {
            return Err("p and n live and have one session".into());
        }
        for i in 0..w.processes.len() {
            if !self.serves(w, i) {
                continue;
            }
            let since = w.processes[i].since.expect("it serves");
            if since < w.served {
                let (earlier, later) = (self.name(i), self.name(w.log[w.served]));
                return Err(format!("{earlier} serves after {later} has served"));
            }
            w.served = since;
        }
        Ok(())
    }

    /// From here on all but the last taker are dead, and that one does what it
    /// should. It must serve soon, whatever has happened.
    fn ends_well(&self, w: &World) -> Result<(), String> {
        let last = self.limits.processes - 1;
        let mut w = w.clone();
        // Breaking two sessions, one after the other, and the time in which the
        // taker may have stood still.
        for _ in 0..3 * W + 4 {
            while !w.net.is_empty() {
                let write = w.net.remove(0);
                self.store(&mut w, write)?;
            }
            if self.serves(&w, last) {
                return Ok(());
            }
            for _ in 0..3 {
                if w.processes[last].since.is_none() {
                    w.takers[last].head = Some(w.log.len() - 1);
                    self.look(&mut w, last);
                    while !w.net.is_empty() {
                        let write = w.net.remove(0);
                        self.store(&mut w, write)?;
                    }
                }
            }
            w.now += 1;
        }
        Err("nobody took over".into())
    }

    /// What matters of `w` for what can happen next: how long ago something
    /// was, and no longer than it makes a difference; and of a version whether
    /// it is the current one, since no other comes back. So there is no end to
    /// the time that is looked at.
    fn key(&self, w: &World) -> u64 {
        let old = T.max(W) + 1;
        let ago = |t: u32| w.now.saturating_sub(t).min(old);
        let now = self.stamp(w.now).instant();
        let since = |t: Instant| (now.saturating_duration_since(t).as_secs() as u32).min(old);
        let current = |of: usize, v: u32| w.sessions[of].version == v;
        let mut h = DefaultHasher::new();
        // Which beat of a process it is, as far as that one knows.
        let known = |p: &Process, word: u64| {
            let at = p.beats.unresolved.iter().position(|(w, _)| *w == word);
            (at, p.beats.stored == Some(word))
        };
        let back = |p: &Process, seq: u64| p.beats.seq.wrapping_sub(seq).clamp(0, 8);
        let about = |p: &Process, of: usize, h: &mut DefaultHasher| {
            (p.over, p.since, p.beat_at == w.now).hash(h);
            p.at.map(|t| since(t.instant())).hash(h);
            let last = p.beats.last.as_ref();
            last.map(|v| current(of, number(Some(v)))).hash(h);
            for (word, t0) in &p.beats.unresolved {
                (back(p, number_of(*word)), since(t0.instant())).hash(h);
            }
        };
        for (i, p) in w.processes.iter().enumerate() {
            let of = self.session_of(i);
            let o = &w.sessions[of];
            (
                o.state,
                ago(o.stored_at),
                o.run,
                back(p, o.seq),
                known(p, o.word),
            )
                .hash(&mut h);
            about(p, of, &mut h);
        }
        if let Some(p) = w.saved.as_ref().filter(|_| !w.set_back) {
            (
                known(p, w.sessions[P].word),
                back(&w.processes[P], p.beats.seq),
            )
                .hash(&mut h);
            about(p, P, &mut h);
        }
        (w.dead, w.saved.is_some(), w.set_back).hash(&mut h);
        match &w.next {
            Next::Looks(watch) => {
                let seen = watch.version().map(|v| current(P, number(Some(v))));
                let silent = (watch.silent.as_secs() as u32).min(old);
                (0, seen, silent, since(watch.until), watch.excused).hash(&mut h);
            }
            Next::Sends(v, seq) => {
                let ahead = w.sessions[P].seq.wrapping_sub(*seq);
                (1, current(P, *v), ahead).hash(&mut h);
            }
            Next::Waits(Request::Stored(v)) => (2, current(P, *v)).hash(&mut h),
            Next::Waits(Request::Sent) => 3.hash(&mut h),
            Next::Waits(Request::Refused) => 4.hash(&mut h),
            Next::Has => 5.hash(&mut h),
            Next::Gone => 6.hash(&mut h),
        }
        for t in &w.takers[1..] {
            let silent = (t.watch.silent.as_secs() as u32).min(old);
            let seen = t.watch.version().map(|v| current(t.of, number(Some(v))));
            (t.head, t.looked_at == w.now, t.of, seen).hash(&mut h);
            (silent, since(t.watch.until), t.watch.excused).hash(&mut h);
        }
        for write in &w.net {
            match write {
                Write::Beat {
                    expected,
                    run,
                    word,
                    stops,
                } => {
                    (0, current(P, *expected), run, stops).hash(&mut h);
                    let n = (self.limits.next).map(|_| &w.processes[self.n()]);
                    for p in [Some(&w.processes[P]), n].into_iter().flatten() {
                        (back(p, number_of(*word)), known(p, *word)).hash(&mut h);
                    }
                }
                Write::Break { of, expected } => (1, of, current(*of, *expected)).hash(&mut h),
                Write::Manifest { by, after } => (2, by, after).hash(&mut h),
            }
        }
        match w.request {
            Some(Request::Stored(v)) => (3, current(P, v)).hash(&mut h),
            Some(Request::Sent) => 4.hash(&mut h),
            Some(Request::Refused) => 5.hash(&mut h),
            None => 6.hash(&mut h),
        }
        (&w.log, w.committed, w.stopping, w.served).hash(&mut h);
        h.finish()
    }

    /// Forget what has no effect any more when it arrives: nobody waits for the
    /// answer, and the store refuses it.
    fn tidy(&self, w: &mut World) {
        if self.bug == Bug::BlindBreak {
            return;
        }
        let (log, blind) = (w.log.len(), self.bug == Bug::GoOnBlindly);
        let newest = |i: usize| w.processes.get(i)?.beats.unresolved.back().map(|b| b.0);
        let waits = [
            newest(P).filter(|_| w.request == Some(Request::Sent)),
            newest(self.n()).filter(|_| blind || w.next == Next::Waits(Request::Sent)),
        ];
        let sessions = &w.sessions;
        w.net.retain(|write| match write {
            Write::Beat { expected, word, .. } => {
                sessions[P].version == *expected || waits.contains(&Some(*word))
            }
            Write::Break { of, expected } => sessions[*of].version == *expected,
            Write::Manifest { after, .. } => log == after + 1,
        });
    }

    /// Look at everything that can happen. Returns the number of states.
    fn run(&self) -> Result<usize, String> {
        let mut seen = HashSet::new();
        let mut open = vec![self.first()];
        while let Some(mut w) = open.pop() {
            self.tidy(&mut w);
            self.check(&mut w).map_err(|e| format!("{e}: {w:#?}"))?;
            if !seen.insert(self.key(&w)) {
                continue;
            }
            if self.bug == Bug::None && seen.len().is_multiple_of(16) {
                self.ends_well(&w).map_err(|e| format!("{e}: {w:#?}"))?;
            }
            open.extend(self.steps(&w)?);
        }
        Ok(seen.len())
    }
}

impl LivenessPolicy {
    /// The same, with another `W`.
    fn waiting(self, wait: Duration) -> Self {
        Self {
            margin: wait.saturating_sub(self.stale_after),
            stale_after: wait.min(self.stale_after),
            ..self
        }
    }
}

fn run(bug: Bug, limits: Limits) -> Result<usize, String> {
    let start = Stamp::now();
    Model { bug, limits, start }.run()
}

/// P and Q, with everything P can do.
const ONE_TAKER: Limits = Limits {
    next: None,
    restore: false,
    processes: 2,
    lost: 1,
    net: 2,
    more: true,
    slow: true,
};

/// R wants the volume too, also from Q, which took it from P and died.
const TWO_TAKERS: Limits = Limits {
    next: None,
    restore: false,
    processes: 3,
    lost: 0,
    net: 1,
    more: false,
    slow: false,
};

/// N comes after P, and Q wants the volume.
const NEXT: Limits = Limits {
    next: Some(Place::Here),
    lost: 0,
    more: false,
    ..ONE_TAKER
};

/// P can be set back to an earlier state.
const SET_BACK: Limits = Limits {
    restore: true,
    lost: 0,
    more: false,
    ..ONE_TAKER
};

fn beside(place: Place) -> Limits {
    Limits {
        next: Some(place),
        ..NEXT
    }
}

#[test]
fn a_process_goes_on_with_the_session_of_a_dead_one() {
    for place in [Place::Here, Place::OtherBoot, Place::OtherDirectory] {
        let states = run(Bug::None, beside(place)).unwrap();
        println!("{place:?}: {states} states");
    }
}

#[test]
fn a_process_that_was_set_back_is_over() {
    let states = run(Bug::None, SET_BACK).unwrap();
    println!("{states} states");
}

/// The rules for a process that goes on with a session, each broken once.
#[test]
fn bugs_of_the_next_process_are_found() {
    let two = "p and n live and have one session";
    let ends = "a session goes on after its end";
    for (bug, limits, what) in [
        (
            Bug::NoBootId,
            beside(Place::OtherBoot),
            "p serves after n has served",
        ),
        (
            Bug::NoInode,
            beside(Place::OtherDirectory),
            "p serves after n has served",
        ),
        (Bug::GoOnAfterWait, beside(Place::OtherBoot), two),
        (Bug::FoundByNumber, NEXT, "n serves after q has served"),
        (Bug::GoOnBlindly, NEXT, ends),
        (Bug::GoOnWithEnded, NEXT, ends),
        (Bug::GoOnAtAnswer, NEXT, "n serves after q has served"),
        (
            Bug::FoundByRun,
            SET_BACK,
            "p goes on after a beat it does not know",
        ),
    ] {
        let found = run(bug, limits).expect_err(&format!("{bug:?} not found"));
        let first = found.lines().next().unwrap();
        assert!(first.contains(what), "{bug:?}: {first}");
    }
}

#[test]
fn one_taker() {
    let states = run(Bug::None, ONE_TAKER).unwrap();
    println!("{states} states");
}

#[test]
fn two_takers() {
    let states = run(Bug::None, TWO_TAKERS).unwrap();
    println!("{states} states");
}

/// Some minutes, even with `--release`.
#[test]
#[ignore = "takes minutes"]
fn more_of_everything() {
    let one = Limits {
        lost: 2,
        ..ONE_TAKER
    };
    let two = |lost, net, slow| Limits {
        lost,
        net,
        slow,
        ..TWO_TAKERS
    };
    for limits in [one, two(0, 2, false), two(1, 1, true), two(0, 2, true)] {
        let states = run(Bug::None, limits).unwrap();
        println!("{states} states");
    }
}

/// The model finds each of these.
#[test]
fn bugs_are_found() {
    for bug in [
        Bug::ConfirmAtAnswer,
        Bug::ConfirmFoundNow,
        Bug::ShortWait,
        Bug::BlindBreak,
        Bug::LiveIsFree,
        Bug::StoppedFirst,
    ] {
        let found = run(bug, ONE_TAKER).expect_err(&format!("{bug:?} not found"));
        let first = found.lines().next().unwrap();
        assert!(
            first.contains("p serves after q has served"),
            "{bug:?}: {first}"
        );
    }
}
