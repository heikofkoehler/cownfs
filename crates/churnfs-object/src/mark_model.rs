//! Every order of the steps of a volume whose changes are confirmed by the log
//! of its node: changes, commits whose answer may be lost, clearing the mark,
//! crashes, and takeovers by a node that cannot replay the log.
//!
//! In each state every confirmed change is in the newest manifest, or behind its
//! mark in the log that it names, or the newest manifest has a loss that covers
//! it. What decides about that is the real code: [`MarkState`],
//! [`MarkFate::of`], [`Manifest::take`], `validate` and `check_follows`.
//!
//! The replay is in `replay_model.rs`.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::rc::Rc;

use crate::keys::VolumeId;
use crate::liveness::Free;
use crate::manifest::{Manifest, MarkFate, Numbers, TakeOver};
use crate::node_log::{wrong, Holds, MarkState, Wrong, WRONG};

const NODES: [&str; 2] = ["n1", "n2"];
/// How many changes each epoch makes at most, and how many epochs there are.
const CHANGES: [u64; 3] = [3, 1, 0];
/// Of all epochs together, without the takeovers.
const COMMITS: u8 = 3;
const UNMARKS: u8 = 1;

/// Changes, one bit for each, see [`bit`].
type Set = u8;

fn bit(epoch: usize, seq: u64) -> usize {
    let before: u64 = CHANGES[..epoch].iter().sum();
    (before + seq - 1) as usize
}

const ALL: usize = 4;

/// A commit as it was staged, and then its manifest.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Staged {
    has: Set,
    seq: u64,
    secs: u64,
}

/// A manifest, and the changes that it has.
#[derive(Clone)]
struct Stored(Rc<Manifest>, Set);

impl Hash for Stored {
    fn hash<H: Hasher>(&self, h: &mut H) {
        let (m, has) = (&self.0, self.1);
        let loss = m.loss.as_ref().map(|l| (l.open, l.kept, l.epoch, l.seq));
        (
            m.generation,
            m.change_counter,
            &m.successor,
            m.log,
            loss,
            has,
        )
            .hash(h);
    }
}

#[derive(Clone, Hash)]
struct World {
    /// Goes on with each stage and each plan, so that no two of them, and no
    /// confirmation between them, have the same time.
    now: u64,
    newest: Stored,
    /// Which node has each epoch, from 0 on. The last one is the present.
    owners: Vec<usize>,
    /// The process of the last epoch runs.
    runs: bool,
    /// A planned move has begun.
    moves: bool,
    /// What the process has in memory, and its last change.
    has: Set,
    seq: u64,
    mark: MarkState,
    staged: Option<Staged>,
    /// Planned, and not known to be stored. It may be, and may arrive late.
    pending: Option<Stored>,
    /// Synced in the log of the node that made them.
    logged: Set,
    /// When each change was confirmed from the log, or 0.
    confirmed: [u64; ALL],
    commits: u8,
    unmarks: u8,
}

#[derive(Default, Debug)]
struct Seen {
    states: usize,
    confirmed: bool,
    lost: bool,
    lost_twice: bool,
    refused: bool,
    cleared: bool,
    marked_again: bool,
    moved: bool,
}

impl World {
    fn new() -> World {
        let first = Manifest::genesis(VolumeId([1; 16]), NODES[0], 1 << 20);
        World {
            now: 1,
            newest: Stored(Rc::new(first), 0),
            owners: vec![0],
            runs: true,
            moves: false,
            has: 0,
            seq: 0,
            mark: MarkState::new(log_of(0)),
            staged: None,
            pending: None,
            logged: 0,
            confirmed: [0; ALL],
            commits: 0,
            unmarks: 0,
        }
    }

    fn epoch(&self) -> usize {
        self.owners.len() - 1
    }

    /// Is the pending manifest in the log?
    fn is_stored(&self) -> bool {
        let p = self.pending.as_ref();
        p.is_some_and(|p| Rc::ptr_eq(&p.0, &self.newest.0))
    }

    /// Every state that one step leads to.
    fn steps(&self, seen: &mut Seen) -> Result<Vec<(&'static str, World)>, String> {
        let mut out = Vec::new();
        let mut step = |what, change: &dyn Fn(&mut World)| {
            let mut w = self.clone();
            change(&mut w);
            out.push((what, w));
        };
        // Nobody else has written meanwhile, so it can arrive, whether its
        // process still runs or not.
        if self.pending.is_some() && !self.is_stored() {
            step("stored, without an answer", &|w| {
                w.newest = w.pending.clone().unwrap()
            });
        }
        if !self.runs {
            self.takeovers(&mut out, seen)?;
            return Ok(out);
        }
        step("crash", &|w| {
            (w.runs, w.moves, w.staged) = (false, false, None);
            w.mark = MarkState::default();
        });
        let epoch = self.epoch();
        if self.seq < CHANGES[epoch] && !self.moves {
            step("change", &|w| {
                w.seq += 1;
                w.has |= 1 << bit(epoch, w.seq);
            });
        }
        for seq in 1..=self.seq {
            let i = bit(epoch, seq);
            if self.logged & 1 << i == 0 {
                step("the log has it", &|w| w.logged |= 1 << i);
                break;
            }
            if self.confirmed[i] == 0 && self.mark.holds() && !self.moves {
                seen.confirmed = true;
                step("confirm", &|w| w.confirmed[i] = w.now);
            }
        }
        if let Some(c) = &self.staged {
            let next = self.plan(c)?;
            step("plan", &|w| {
                let (stored, mark) = next.clone();
                (w.mark, w.pending, w.staged) = (mark, Some(stored), None);
                w.now += 1;
            });
        } else if let Some(Stored(m, _)) = &self.pending {
            // The first try, or a later one that finds what was sent before.
            step("stored, and answered", &|w| {
                let p = w.pending.take().unwrap();
                w.mark.stored(p.0.log.is_some());
                w.runs = p.0.successor.is_none();
                w.newest = p;
            });
            seen.cleared |= self.mark.clears() && m.log.is_none();
            seen.moved |= m.successor.is_some();
        } else {
            if self.commits < COMMITS {
                step("stage", &|w| {
                    w.staged = Some(Staged {
                        has: w.has,
                        seq: w.seq,
                        secs: w.now,
                    });
                    w.now += 1;
                    w.commits += 1;
                });
            }
            // After a commit with everything, under the lock for changes.
            if !self.moves && self.newest.1 == self.has {
                step("begin a move", &|w| w.moves = true);
            }
        }
        if self.mark.clears() {
            seen.marked_again = true;
            step("mark again", &|w| w.mark.mark_again());
        } else if self.unmarks < UNMARKS {
            step("clear the mark", &|w| {
                w.mark.unmark(Some(w.seq));
                w.unmarks += 1;
            });
        }
        Ok(out)
    }

    /// The manifest of a commit, and the state of the mark after that.
    fn plan(&self, c: &Staged) -> Result<(Stored, MarkState), String> {
        let prev = &self.newest.0;
        let mut next = prev.next();
        next.change_counter += u64::from((c.has & !self.newest.1).count_ones());
        next.successor = self.moves.then(|| "n3".to_string());
        // A plan is later than whatever was confirmed before it.
        let secs = match wrong(Wrong::TimeOfThePlan) {
            true => self.now + 1,
            false => c.secs,
        };
        let mut mark = self.mark;
        mark.plan(&mut next, Some(c.seq), secs);
        next.validate()?;
        next.check_follows(prev)?;
        Ok((Stored(Rc::new(next), c.has), mark))
    }

    /// Each node takes the volume, without the log of the owner before.
    fn takeovers(
        &self,
        out: &mut Vec<(&'static str, World)>,
        seen: &mut Seen,
    ) -> Result<(), String> {
        if self.owners.len() == CHANGES.len() {
            return Ok(());
        }
        let head = &self.newest.0;
        for (i, node) in NODES.iter().enumerate() {
            let Some(mark) = MarkFate::of(head, Free::Broken, node, |_| Holds::No) else {
                seen.refused = true;
                continue;
            };
            let how = TakeOver {
                owner: node,
                session: 0,
                numbers: Numbers::Skip,
                mark,
            };
            let mut next = head.take(&how).map_err(|e| e.to_string())?;
            // Not the clock of this machine, or no state would come twice.
            next.change_counter = head.change_counter + 100;
            next.validate()?;
            next.check_follows(head)?;
            if let Some(mark) = &head.log {
                if mark.log == log_of(i) && next.loss != head.loss {
                    return Err("a node gives up what is in its own log".into());
                }
                seen.lost = true;
                seen.lost_twice |= head.loss.is_some();
            }
            let mut w = self.clone();
            (w.newest, w.pending) = (Stored(Rc::new(next), self.newest.1), None);
            (w.has, w.seq, w.runs) = (self.newest.1, 0, true);
            w.owners.push(i);
            w.mark = MarkState::new(log_of(i));
            out.push(("takeover", w));
        }
        Ok(())
    }

    fn check(&self) -> Result<(), String> {
        let Stored(newest, has) = &self.newest;
        if newest.log.is_some_and(|m| m.seq == 0) {
            return Err("a mark, and no change".into());
        }
        for epoch in 0..self.owners.len() {
            for seq in 1..=CHANGES[epoch] {
                let i = bit(epoch, seq);
                let at = self.confirmed[i];
                if at == 0 || has & 1 << i != 0 {
                    continue;
                }
                let behind = newest.log.is_some_and(|m| {
                    let its_log = m.log == log_of(self.owners[epoch]);
                    its_log && m.epoch == epoch as u64 + 1 && seq > m.seq
                });
                let open = newest.loss.as_ref().filter(|l| l.open);
                if (behind && self.logged & 1 << i != 0) || open.is_some_and(|l| l.kept <= at) {
                    continue;
                }
                return Err(match open {
                    None => "a confirmed change is gone without a word".into(),
                    Some(_) => {
                        "a confirmed change is gone, and the loss is said to be later".into()
                    }
                });
            }
        }
        Ok(())
    }
}

fn log_of(node: usize) -> [u8; 16] {
    [node as u8 + 1; 16]
}

/// Visits every state. An error has the steps that lead to it.
fn explore() -> Result<Seen, String> {
    let mut seen = Seen::default();
    let mut known = HashSet::new();
    // How each state was reached first.
    let mut from: Vec<(usize, &'static str)> = vec![(0, "start")];
    let mut open = VecDeque::from([(0, World::new())]);
    let path = |from: &[(usize, &'static str)], mut i: usize| {
        let mut steps = Vec::new();
        while i > 0 {
            steps.push(from[i].1);
            i = from[i].0;
        }
        steps.reverse();
        steps.join(", ")
    };
    while let Some((i, w)) = open.pop_front() {
        let steps = w
            .steps(&mut seen)
            .map_err(|e| format!("{e}: {}", path(&from, i)))?;
        for (what, next) in steps {
            let mut h = DefaultHasher::new();
            next.hash(&mut h);
            if !known.insert(h.finish()) {
                continue;
            }
            from.push((i, what));
            let at = from.len() - 1;
            next.check()
                .map_err(|e| format!("{e}: {}", path(&from, at)))?;
            open.push_back((at, next));
        }
    }
    seen.states = known.len();
    Ok(seen)
}

#[test]
fn what_was_confirmed_is_there_or_said_to_be_lost() {
    let seen = explore().unwrap();
    println!("{seen:?}");
    assert!(seen.confirmed && seen.lost && seen.lost_twice && seen.refused);
    assert!(seen.cleared && seen.marked_again && seen.moved);
}

/// Each rule is needed: without it the model finds what goes wrong.
#[test]
fn each_rule_of_the_mark_is_needed() {
    let gone = "a confirmed change is gone without a word";
    for (rule, what) in [
        (Wrong::MarkTooLate, gone),
        (Wrong::SafeWhenSent, gone),
        (Wrong::ClearTooEarly, gone),
        (Wrong::UnsafeTooLate, gone),
        (Wrong::NoLoss, gone),
        (Wrong::TimeOfThePlan, "the loss is said to be later"),
        (Wrong::MarkWithoutChange, "a mark, and no change"),
        (Wrong::LoseOwn, "a node gives up what is in its own log"),
    ] {
        WRONG.set(Some(rule));
        let found = explore();
        WRONG.set(None);
        let e = found.expect_err(&format!("{rule:?} was not found"));
        println!("{rule:?}: {e}");
        assert!(e.contains(what), "{rule:?}: {e}");
    }
}
