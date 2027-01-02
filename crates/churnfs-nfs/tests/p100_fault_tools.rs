//! P100: the tools for the fault tests of both levels of durability (item 3.39),
//! used where only the store makes a change durable. The checks for the log of a
//! node are shown with states that are made up; item 3.39b has the real ones.
//!
//! Every test here has a [`Sim`], so they run one after the other.

#[path = "common/mod.rs"]
mod common;
#[path = "common/nodes.rs"]
mod nodes;
#[path = "common/sim.rs"]
mod sim;

use std::time::Duration;

use churnfs_nfs::nfs4::{FILE_SYNC4, NFS4ERR_DELAY, NFS4ERR_NOSPC, NFS4_OK, UNSTABLE4};
use churnfs_object::lab::Rule;
use churnfs_object::local_log::LogId;
use churnfs_object::Loss;
use nodes::Fate;
use sim::{seeds, Act, At, From, History, Kind, Look, Once, Options, Plain, Sim};

/// Fewer blocks than the client can fill.
const FEW: u64 = 48;
const SECOND: Duration = Duration::from_secs(1);
const WRITE: Act = Act::Write { stable: FILE_SYNC4 };
const CRASH: Act = Act::Crash {
    power: false,
    at: At::Now,
};

fn sim(seed: u64) -> Sim {
    Sim::new(Options::new(seed), Plain)
}

fn acts(sim: &mut Sim, acts: &[Act]) -> Result<(), String> {
    acts.iter().try_for_each(|a| sim.act(*a))
}

fn random(seed: u64) -> Result<Vec<String>, String> {
    let mut sim = sim(seed);
    sim.run()?;
    sim.end()
}

#[test]
fn a_seed_repeats_its_trace() {
    let first = random(1).unwrap();
    assert_eq!(random(1).unwrap(), first);
    assert_ne!(random(2).unwrap(), first);
}

/// Crashes at every kind of moment, outages, takeovers, moves, clean stops and late
/// manifests.
#[test]
fn nothing_confirmed_is_lost_at_s3() {
    seeds(30, |seed| {
        let (a, b) = (random(seed)?, random(seed)?);
        if a == b {
            Ok(())
        } else {
            Err(format!("not the same: {a:#?} {b:#?}"))
        }
    });
}

/// A commit, and the opening of a volume, that end at their first, second, ...
/// request to the store, which arrives or not.
#[test]
fn every_request_can_be_the_last() {
    let commit = |crash, next| vec![Act::Create, WRITE, crash, WRITE, next, WRITE];
    let opening = |crash, next| vec![Act::Create, WRITE, CRASH, crash, next, next, WRITE];
    let orders: [&dyn Fn(Act, Act) -> Vec<Act>; 2] = [&commit, &opening];
    for (order, fate) in orders
        .iter()
        .flat_map(|o| [(o, Fate::Lost), (o, Fate::Stored)])
    {
        let mut requests = 0;
        for n in 0.. {
            let mut sim = sim(n);
            let at = At::Store(n, fate);
            let crash = Act::Crash { power: true, at };
            let next = match n % 2 {
                0 => Act::TakeOver,
                _ => Act::Start { proof: false },
            };
            acts(&mut sim, &order(crash, next)).unwrap();
            let fired = sim.fired();
            sim.end().unwrap();
            if !fired {
                break;
            }
            requests = n + 1;
            assert!(requests < 50, "one that never ends");
        }
        // The data and the manifest, or the old and the new manifest.
        assert!(requests >= 2, "{requests}");
    }
}

/// The test does not wait for the 10 s, and the clock of the machine does not count.
#[test]
fn a_cut_node_loses_its_lease_without_waiting() {
    let mut sim = sim(1);
    acts(&mut sim, &[Act::Create, WRITE, Act::Cut]).unwrap();
    sim.act(Act::Pass(9 * SECOND)).unwrap();
    assert_eq!(sim.reads(false), Ok(Some(NFS4_OK)));
    sim.act(Act::Pass(SECOND)).unwrap();
    assert_eq!(sim.reads(false), Ok(Some(NFS4ERR_DELAY)));
    sim.act(Act::TakeOver).unwrap();
    assert_eq!(sim.reads(false), Ok(Some(NFS4_OK)));
    assert_eq!(sim.reads(true), Ok(Some(NFS4ERR_DELAY)));
    // It reaches the store again, and learns what has happened.
    acts(
        &mut sim,
        &[Act::Heal, Act::AskFormer, WRITE, Act::AskFormer],
    )
    .unwrap();
    assert_ne!(sim.reads(true), Ok(Some(NFS4_OK)));
    sim.end().unwrap();
}

/// What the owner gave out and never stored must not come from the next one again.
#[test]
fn numbers_without_a_step_are_found() {
    let unstable = Act::Write { stable: UNSTABLE4 };
    // Some writes, because one may use up more than one number.
    let writes = [unstable; 3];
    let content = [
        &[Act::Create],
        &writes[..],
        &[CRASH, Act::TakeOver],
        &writes,
    ]
    .concat();
    // A create that is not stored has no reply, but others may have seen the file.
    let file = vec![Act::Cut, Act::Create, CRASH, Act::TakeOver, Act::Create];
    let snapshot = vec![Act::Snapshot, CRASH, Act::TakeOver, Act::Snapshot];
    for (order, what) in [
        (content, "Content("),
        (file, "File("),
        (snapshot, "Snapshot("),
    ] {
        let mut sim = sim(1);
        acts(&mut sim, &order).unwrap();
        sim.end().unwrap();
        let mut sim = self::sim(1);
        sim.lab().switch_off(Some(Rule::Numbers));
        let done = acts(&mut sim, &order);
        let wrong = done.expect_err(&format!("{what} {:#?}", sim.trace()));
        let first = wrong.lines().next().unwrap();
        assert!(
            first.contains(what) && first.contains("seen before"),
            "{wrong}"
        );
    }
}

/// A manifest of a dead process arrives before or after another node has taken the
/// volume over.
#[test]
fn a_late_manifest_is_judged() {
    let arrives = Act::LetGo(Fate::Stored);
    let begin = [Act::Create, WRITE, Act::Hold, WRITE, CRASH];
    let mut sim = sim(1);
    acts(&mut sim, &begin).unwrap();
    acts(&mut sim, &[Act::TakeOver, arrives, WRITE]).unwrap();
    // Too late: the second write is lost, which was not confirmed.
    assert_eq!(sim.history.gone.len(), 1);
    sim.end().unwrap();

    let mut sim = self::sim(1);
    acts(&mut sim, &begin).unwrap();
    acts(&mut sim, &[arrives, Act::TakeOver, WRITE]).unwrap();
    assert!(sim.history.gone.is_empty());
    sim.end().unwrap();
}

/// The manifest arrives, its answer does not, and the process learns only after the
/// takeover that its change is durable. It may say so, because the next owner has it.
#[test]
fn a_former_owner_may_confirm_late() {
    let begin = [Act::Create, Act::Hold, WRITE, Act::Cut];
    let arrives = Act::LetGo(Fate::Stored);
    for seed in 1..=5 {
        let mut sim = sim(seed);
        acts(&mut sim, &begin).unwrap();
        acts(&mut sim, &[arrives, Act::TakeOver, WRITE]).unwrap();
        assert!(sim.history.states[2].confirmed.is_none());
        sim.act(Act::Heal).unwrap();
        let state = &sim.history.states[2];
        assert!(state.confirmed.is_some(), "{:#?}", sim.trace());
        sim.end().unwrap();

        // It comes after the one of the next owner: the change is lost.
        let mut sim = self::sim(seed);
        acts(&mut sim, &begin).unwrap();
        acts(&mut sim, &[Act::TakeOver, WRITE, arrives, Act::Heal]).unwrap();
        assert_eq!(sim.history.gone.len(), 1);
        sim.end().unwrap();
    }
}

/// A test cannot lose a request that is held, and a commit that waits for it is an
/// error and no test that hangs.
#[test]
fn a_held_request_stays_held() {
    let mut sim = sim(1);
    acts(&mut sim, &[Act::Create, Act::Hold, WRITE, Act::Hold]).unwrap();
    let e = sim.act(Act::Commit).unwrap_err();
    assert!(e.starts_with("a commit is under way"), "{e}");
    acts(&mut sim, &[Act::LetGo(Fate::Stored), WRITE, Act::Commit]).unwrap();
    sim.end().unwrap();
}

/// Requests that find no space change nothing, before a crash and after it.
#[test]
fn a_full_volume_is_judged_too() {
    let mut refused = 0;
    for seed in 1..=3 {
        let options = Options {
            blocks: FEW,
            ..Options::new(seed)
        };
        let mut sim = Sim::new(options, Plain);
        sim.run().unwrap();
        let no_space = format!("-> {NFS4ERR_NOSPC}");
        let trace = sim.end().unwrap();
        refused += trace.iter().filter(|l| l.contains(&no_space)).count();
    }
    assert!(refused > 0, "it was never full");
}

// -- the checks themselves ---------------------------------------------------

fn look(n: u64) -> Look {
    Look {
        all: n,
        ..Look::default()
    }
}

/// The states 0 to `n`, each confirmed at ten times its number, and the first one
/// stored as generation 1.
fn history(n: u64) -> History {
    let mut h = History::default();
    for i in 0..=n {
        h.push(look(i), i, "n1");
        h.confirm((10 * i as u32 * SECOND, 10 * i), true).unwrap();
    }
    h.stored(1, &look(0)).unwrap();
    h
}

const LOST: From = From::Lost { beat: None };

fn loss(kept: u64) -> Option<Loss> {
    Some(Loss {
        open: true,
        at: 0,
        kept,
        log: LogId::default(),
        epoch: 0,
        seq: 0,
        node: "n1".into(),
    })
}

/// `opened` is right for the first state, and wrong for the second one.
fn tells(
    h: impl Fn() -> History,
    (from, loss): (&From, Option<Loss>),
    right: u64,
    wrong: u64,
    why: &str,
) {
    let opened = |n| h().opened(&look(n), 9, from, loss.clone());
    opened(right).unwrap();
    let e = opened(wrong).unwrap_err();
    assert!(e.contains(why), "{e}");
}

#[test]
fn the_history_finds_what_is_wrong() {
    let kept = (&From::Kept, None);
    // A state that never was, and one that a crash took back.
    tells(|| history(3), kept.clone(), 3, 7, "no state that there was");
    let taken_back = || {
        let mut h = history(3);
        h.opened(&look(2), 9, &LOST, loss(0)).unwrap();
        h
    };
    tells(taken_back, kept.clone(), 2, 3, "which was lost");

    // With the log of the owner nothing that was confirmed is missing. What was not
    // confirmed may be there.
    tells(|| history(3), kept, 3, 2, "was confirmed");
    let mut h = history(3);
    h.push(look(4), 4, "n1");
    assert_eq!(h.opened(&look(4), 9, &From::Kept, None), Ok(4));

    // Without it the newest commit is there, and what is missing since was confirmed
    // in the last 10 s and after the time in the manifest.
    let stored = || {
        let mut h = history(3);
        h.stored(2, &look(2)).unwrap();
        h
    };
    tells(stored, (&LOST, loss(0)), 2, 1, "is in the store");
    tells(|| history(3), (&LOST, loss(0)), 2, 0, "before the last one");
    tells(stored, (&LOST, loss(31)), 3, 2, "was confirmed before");
    assert_eq!(stored().opened(&look(2), 9, &LOST, loss(30)), Ok(2));
    tells(stored, (&LOST, None), 3, 2, "without a word");
    // A damaged log cannot know what no beat has named.
    let damaged = |beat| From::Lost {
        beat: Some(beat * SECOND),
    };
    assert_eq!(stored().opened(&look(2), 9, &damaged(30), None), Ok(2));
    tells(stored, (&damaged(31), None), 3, 2, "without a word");

    // Two states that look alike: the later one counts.
    let mut h = history(3);
    h.push(look(1), 4, "n1");
    h.confirm((40 * SECOND, 40), true).unwrap();
    assert_eq!(h.opened(&look(1), 9, &From::Kept, None), Ok(4));

    // A commit goes back.
    let e = stored().stored(3, &look(1)).unwrap_err();
    assert!(e.contains("the one before"), "{e}");
    assert_eq!(stored().stored(3, &look(3)), Ok(3));
}

/// A state is as old as its first confirmation.
#[test]
fn a_second_confirmation_does_not_make_a_change_younger() {
    // State 1 at 10 s, and again at `secs`.
    let again = |secs: u64| {
        move || {
            let mut h = history(1);
            h.confirm((secs as u32 * SECOND, secs), true).unwrap();
            h
        }
    };
    let taken = (&LOST, loss(0));
    assert_eq!(again(20)().opened(&look(0), 9, &LOST, loss(0)), Ok(0));
    tells(again(21), taken.clone(), 1, 0, "before the last one");
    let more = || {
        let mut h = history(1);
        h.push(look(2), 2, "n1");
        for secs in [21, 30] {
            h.confirm((secs as u32 * SECOND, secs), true).unwrap();
        }
        h
    };
    tells(more, taken, 1, 0, "before the last one");
    // The beat, and the time in the manifest, came between the two.
    let damaged = From::Lost {
        beat: Some(15 * SECOND),
    };
    tells(again(16), (&damaged, None), 1, 0, "without a word");
    tells(again(16), (&LOST, loss(15)), 1, 0, "was confirmed before");
}

/// A manifest keeps what it says about a loss, and that is no word about the next one.
#[test]
fn each_loss_needs_its_own_word() {
    let second = || {
        let mut h = history(3);
        assert_eq!(h.opened(&look(2), 9, &LOST, loss(0)), Ok(2));
        h.push(look(4), 4, "n2");
        h.confirm((31 * SECOND, 31), true).unwrap();
        h
    };
    tells(second, (&LOST, loss(0)), 4, 2, "without a word");
    // Its grace period is over.
    let over = loss(0).map(|l| Loss { open: false, ..l });
    tells(second, (&LOST, over), 4, 2, "without a word");
    assert_eq!(second().opened(&look(2), 9, &LOST, loss(25)), Ok(2));
}

/// Only the owner confirms, and who was the owner only what is in the store.
#[test]
fn a_former_owner_confirms_what_the_next_one_has() {
    assert!(history(3).confirm((SECOND, 1), false).is_err());
    let now = (40 * SECOND, 40);
    let mut h = history(3);
    let made = h.newest();
    assert_eq!(made, (3, 3));
    assert!(h.confirm_late(now, made).is_err());
    h.stored(2, &look(3)).unwrap();
    h.confirm_late(now, made).unwrap();
    // Another state has its place now.
    let mut h = history(3);
    h.opened(&look(2), 9, &LOST, loss(0)).unwrap();
    h.push(look(5), 5, "n2");
    h.stored(2, &look(5)).unwrap();
    assert!(h.confirm_late(now, made).is_err());
    h.confirm_late(now, h.newest()).unwrap();
}

#[test]
fn a_number_stands_for_one_thing() {
    let mut once = Once::default();
    for kind in [Kind::File(7), Kind::Content(7, 1), Kind::Snapshot(7)] {
        once.saw(kind, 1).unwrap();
        once.saw(kind, 1).unwrap();
        assert!(once.saw(kind, 2).is_err());
    }
}
