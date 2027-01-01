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
//! Checked in every state:
//!
//! - once an owner has served, no earlier one serves. So no read is older than
//!   a write that a later owner has acknowledged;
//! - a session is broken only if no beat of it was stored for `W`;
//! - if P is dead, a taker that goes on serves soon.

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
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Object {
    version: u32,
    seq: u64,
    state: SessionState,
    /// For the check of 2.
    stored_at: u32,
}

/// A write on its way to the store.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Write {
    Beat {
        expected: u32,
        seq: u64,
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

/// P's request that has no answer yet, or whose answer P has not read.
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
    /// P's own view of the log and of its request.
    committed: usize,
    request: Option<Request>,
    stopping: bool,
    /// The latest owner that has served, by the generation it took.
    served: usize,
}

/// How much is tried.
#[derive(Clone, Copy)]
struct Limits {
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

fn version(n: u32) -> Version {
    Version::Raw(n.to_be_bytes().into())
}

fn number(v: Option<&Version>) -> u32 {
    match v {
        Some(Version::Raw(raw)) => u32::from_be_bytes(raw[..].try_into().unwrap()),
        _ => unreachable!("always set"),
    }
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
            beats.begin(self.stamp(0));
            let at = beats.stored(version(1));
            Process {
                beats,
                at,
                over: false,
                since: (i == P).then_some(0),
                beat_at: 0,
            }
        };
        let object = Object {
            version: 1,
            seq: 1,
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
            sessions: vec![object; n],
            processes: (0..n).map(process).collect(),
            takers: vec![taker; n],
            log: vec![P],
            net: Vec::new(),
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
            node: NAMES[of].into(),
            session: of as u64 + 1,
            seq: o.seq,
            state: o.state,
            volumes: Vec::new(),
            by: None,
        };
        Some((Some(object), version(o.version)))
    }

    /// `If-Match`. Returns the new version.
    fn replace(
        &self,
        w: &mut World,
        of: usize,
        expected: Option<u32>,
        seq: u64,
        state: SessionState,
    ) -> Option<u32> {
        let now = w.now;
        let o = &mut w.sessions[of];
        if expected.is_some_and(|v| v != o.version) {
            return None;
        }
        *o = Object {
            version: o.version + 1,
            seq,
            state,
            stored_at: now,
        };
        Some(o.version)
    }

    fn serves(&self, w: &World, i: usize) -> bool {
        let p = &w.processes[i];
        let now = self.stamp(w.now);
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
        let found = self.read(w, i);
        let now = self.stamp(w.now);
        let p = &mut w.processes[i];
        match p.beats.found(found) {
            Found::Beat(t0) => {
                let late = self.bug == Bug::ConfirmFoundNow;
                Self::confirm(p, Some(if late { now } else { t0 }));
            }
            Found::Same | Found::Forgotten => {}
            Found::Stopped | Found::Over => p.over = true,
        }
    }

    /// The store gets a write.
    fn store(&self, w: &mut World, write: Write) -> Result<(), String> {
        match write {
            Write::Beat {
                expected,
                seq,
                stops,
            } => {
                let state = match stops {
                    true => SessionState::Stopped,
                    false => SessionState::Live,
                };
                let stored = self.replace(w, P, Some(expected), seq, state);
                // Only the newest request can still be waited for.
                if w.request == Some(Request::Sent) && w.processes[P].beats.seq == seq {
                    w.request = Some(stored.map_or(Request::Refused, Request::Stored));
                }
            }
            Write::Break { of, expected } => {
                let last = w.sessions[of].stored_at;
                let blind = self.bug == Bug::BlindBreak;
                let expected = (!blind).then_some(expected);
                let broken = self.replace(w, of, expected, 0, SessionState::Broken);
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
        let of = w.log[head];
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
            false => judge(&mut taker.watch, found, (now, now), false, &self.policy()),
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
        w.processes[i].beat_at = w.now;
        let p = &mut w.processes[i];
        let last = number(p.beats.last.as_ref());
        let seq = p.beats.begin(self.stamp(w.now));
        match self.replace(w, i, Some(last), seq, SessionState::Live) {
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
        if begins && p.beat_at < w.now {
            step(&|w| self.begin(w, false));
        }
        if begins && self.limits.more {
            step(&|w| self.begin(w, true));
        }
        if self.limits.more && p.since.is_some() && w.log.len() < 3 {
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

    /// P sends a beat, or the last one.
    fn begin(&self, w: &mut World, stops: bool) {
        w.stopping = stops;
        let p = &mut w.processes[P];
        p.beat_at = w.now;
        if stops && self.bug != Bug::StoppedFirst {
            p.over = true;
        }
        let last = number(p.beats.last.as_ref());
        let seq = p.beats.begin(self.stamp(w.now));
        w.request = Some(Request::Sent);
        let expected = last;
        self.send(
            w,
            Write::Beat {
                expected,
                seq,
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
        for i in 0..self.limits.processes {
            if !self.serves(w, i) {
                continue;
            }
            let since = w.processes[i].since.expect("it serves");
            if since < w.served {
                let later = NAMES[w.log[w.served]];
                return Err(format!("{} serves after {later} has served", NAMES[i]));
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
        for (i, (o, p)) in w.sessions.iter().zip(&w.processes).enumerate() {
            let back = |seq: u64| p.beats.seq.saturating_sub(seq).min(8);
            (o.state, ago(o.stored_at), back(o.seq)).hash(&mut h);
            (p.over, p.since, p.beat_at == w.now).hash(&mut h);
            p.at.map(|t| since(t.instant())).hash(&mut h);
            current(i, number(p.beats.last.as_ref())).hash(&mut h);
            for (seq, t0) in &p.beats.unresolved {
                (back(*seq), since(t0.instant())).hash(&mut h);
            }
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
                    seq,
                    stops,
                } => {
                    let back = w.processes[P].beats.seq - seq;
                    (0, current(P, *expected), back, stops).hash(&mut h);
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
        let (log, newest) = (w.log.len(), w.processes[P].beats.seq);
        let waits = w.request == Some(Request::Sent);
        let sessions = &w.sessions;
        w.net.retain(|write| match write {
            Write::Beat { expected, seq, .. } => {
                sessions[P].version == *expected || (waits && *seq == newest)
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
    processes: 2,
    lost: 1,
    net: 2,
    more: true,
    slow: true,
};

/// R wants the volume too, also from Q, which took it from P and died.
const TWO_TAKERS: Limits = Limits {
    processes: 3,
    lost: 0,
    net: 1,
    more: false,
    slow: false,
};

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
