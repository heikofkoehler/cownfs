//! P101: the log of a node keeps its promise (item 3.39): tests A to D of
//! docs/local-log-design.md, section 10, over a whole server on a simulated disk,
//! store and clock. Each rule of the design is switched off once, and has to be
//! missed.
//!
//! Every test here has a [`Sim`], so they run one after the other. To repeat a
//! random one, see [`seeds`].

#[path = "common/mod.rs"]
mod common;
#[path = "common/logged.rs"]
mod logged;
#[path = "common/nodes.rs"]
mod nodes;
#[path = "common/sim.rs"]
mod sim;

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

use churnfs_nfs::local_log::Limits;
use churnfs_nfs::nfs4::{FILE_SYNC4, NFS4ERR_NOSPC, UNSTABLE4};
use churnfs_object::lab::Rule;
use logged::Logged;
use nodes::{Fate, Level};
use sim::{number, seeds, Act, At, Options, Sim};

const SECOND: Duration = Duration::from_secs(1);
const WRITE: Act = Act::Write { stable: FILE_SYNC4 };
const UNSTABLE: Act = Act::Write { stable: UNSTABLE4 };
const CRASH: Act = Act::Crash {
    power: false,
    at: At::Now,
};
/// On the same disk, which proves that the process before is dead.
const START: Act = Act::Start { proof: true };
const WAIT_AND_START: Act = Act::Start { proof: false };
const LOST: Act = Act::LetGo(Fate::Lost);
const ARRIVES: Act = Act::LetGo(Fate::Stored);

fn options(seed: u64) -> Options {
    Options {
        level: Level::Local { taken: true },
        ..Options::new(seed)
    }
}

fn sim(seed: u64) -> Sim {
    Sim::new(options(seed), Logged::default())
}

fn acts(sim: &mut Sim, acts: &[Act]) -> Result<(), String> {
    acts.iter().try_for_each(|a| sim.act(*a))
}

/// These steps and the end.
fn order(seed: u64, steps: &[Act]) -> Result<(), String> {
    let mut sim = sim(seed);
    acts(&mut sim, steps)?;
    sim.end().map(drop)
}

/// The same in one piece.
fn all(parts: &[&[Act]]) -> Vec<Act> {
    parts.concat()
}

/// Is the newest state confirmed?
fn confirmed(sim: &Sim) -> bool {
    sim.history.states.last().unwrap().confirmed.is_some()
}

// -- each rule ---------------------------------------------------------------

/// Runs `steps` with a rule on or off, or with another limit than the 10 s. Also
/// returns how many replies the log has confirmed.
fn with(
    seed: u64,
    off: Option<Rule>,
    unsaved: Option<Duration>,
    steps: &[Act],
) -> (Result<(), String>, u64) {
    let mut start = Logged::default();
    start.limits = Limits {
        unsaved: unsaved.unwrap_or(start.limits.unsaved),
        ..start.limits
    };
    let by_log: Arc<AtomicU64> = Arc::clone(&start.by_log);
    let mut sim = Sim::new(options(seed), start);
    sim.lab().switch_off(off);
    let mut step = |act| match sim.can(act) {
        // The manifest that is to be lost was not needed for a reply.
        false if off == Some(Rule::Epoch) && act == LOST => Ok(()),
        _ => sim.act(act),
    };
    let done = match steps.iter().try_for_each(|act| step(*act)) {
        Ok(()) => sim.end().map(drop),
        // Here its processes end.
        Err(e) => {
            drop(sim);
            Err(e)
        }
    };
    (done, by_log.load(SeqCst))
}

#[test]
fn each_rule_is_found_when_it_is_off() {
    let pass = |secs: u32| Act::Pass(secs * SECOND);
    let begin = [Act::Create, WRITE];
    let replayed = [&begin[..], &[WRITE, CRASH, Act::Hold, START, WRITE]].concat();
    let epoch = all(&[&replayed, &[CRASH, LOST, START]]);
    let new_id = [Act::Commit, Act::Copy, WRITE, pass(1), CRASH];
    let writes = [UNSTABLE; 3];
    let content = all(&[&begin, &writes, &[CRASH, Act::TakeOver], &writes]);
    let file = [Act::Cut, Act::Create, CRASH, Act::TakeOver, Act::Create];
    let snapshot = [Act::Snapshot, CRASH, Act::TakeOver, Act::Snapshot];
    let old = [WRITE, pass(4)];
    let age = [&old[..], &old, &old, &[WRITE, CRASH, Act::TakeOver]].concat();
    let after = |more: &[Act]| all(&[&begin, more]);
    let orders: Vec<(Option<Rule>, Vec<Act>, &[&str])> = vec![
        (Some(Rule::Mark), after(&[CRASH, START]), &["was confirmed"]),
        (Some(Rule::Epoch), epoch, &["was confirmed"]),
        (
            Some(Rule::Barrier),
            after(&[Act::Commit, Act::Snapshot, WRITE, CRASH, START]),
            &["which has later ones", "was confirmed"],
        ),
        (
            Some(Rule::NewId),
            after(&all(&[&new_id, &[Act::PutBack, START]])),
            &["is lost without a word"],
        ),
        (
            Some(Rule::Lease),
            after(&[Act::Commit, Act::Cut, Act::TakeOver, Act::AskFormer]),
            &["a process that is not the owner"],
        ),
        (Some(Rule::Numbers), content, &["Content("]),
        (Some(Rule::Numbers), after(&file), &["File("]),
        (Some(Rule::Numbers), after(&snapshot), &["Snapshot("]),
        // The 10 s.
        (None, after(&age), &["before the last one"]),
    ];
    for (rule, steps, texts) in orders {
        let (done, by_log) = with(1, None, None, &steps);
        done.unwrap_or_else(|e| panic!("{rule:?}: {e}"));
        assert!(by_log > 0, "{rule:?}: the log has confirmed nothing");
        let unsaved = rule.is_none().then_some(3600 * SECOND);
        let (done, by_log) = with(1, rule, unsaved, &steps);
        let e = done.expect_err(&format!("{rule:?} was not missed"));
        assert!(by_log > 0, "{rule:?}: the log has confirmed nothing");
        let first = e.lines().next().unwrap();
        assert!(texts.iter().any(|t| first.contains(t)), "{rule:?}: {e}");
    }
}

/// The seed says where the bit falls. Most places do no harm, or only in the file
/// `id`, so this goes on until the rule is missed. None of the first 28 seeds does it.
#[test]
fn a_damaged_log_needs_a_new_id() {
    let pass = Act::Pass(SECOND);
    let steps = [
        Act::Create,
        WRITE,
        Act::Commit,
        WRITE,
        pass,
        CRASH,
        Act::Flip,
        START,
    ];
    for seed in 25..=300 {
        with(seed, None, None, &steps).0.unwrap();
        if let Err(e) = with(seed, Some(Rule::NewId), None, &steps).0 {
            if e.contains("is lost without a word") {
                return;
            }
            // Without the file `id` the log does not know its ID, and that is said.
            assert!(e.contains("the volume cannot be opened"), "{e}");
        }
    }
    panic!("never missed");
}

// -- test A: one earlier state -----------------------------------------------

fn random(options: Options) -> Result<Vec<String>, String> {
    let mut sim = Sim::new(options, Logged::default());
    sim.run()?;
    sim.end()
}

/// Crashes at every kind of moment, damaged and old logs, disks that fail or hang,
/// outages, takeovers, moves, clean stops and late manifests.
#[test]
fn random_orders() {
    seeds(8, |seed| random(options(seed)).map(drop));
}

#[test]
#[ignore = "as long as CHURNFS_SIM_SECS says"]
fn random_orders_nightly() {
    seeds(100, |seed| {
        // Every fourth one with fewer blocks than the client can fill.
        let blocks = if seed % 4 == 0 { FEW } else { 1 << 16 };
        random(Options {
            blocks,
            ..options(seed)
        })
        .map(drop)
    });
}

const FEW: u64 = 48;

/// Requests that find no space, and deletes before a crash.
#[test]
fn a_full_volume() {
    let mut refused = 0;
    for seed in 1..=4 {
        let options = Options {
            blocks: FEW,
            ..options(seed)
        };
        let no_space = format!("-> {NFS4ERR_NOSPC}");
        let trace = random(options).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        refused += trace.iter().filter(|l| l.contains(&no_space)).count();
    }
    assert!(refused > 0, "it was never full");
}

/// `steps` for each place from the first on, until the crash does not happen there
/// any more. Returns how many places there were.
fn at_every(place: impl Fn(u64) -> At, power: bool, steps: impl Fn(Act, Act) -> Vec<Act>) -> u64 {
    for n in 0..200 {
        let at = place(n);
        let next = match (n % 3, power) {
            (0, _) => Act::TakeOver,
            (_, true) => WAIT_AND_START,
            (_, false) => START,
        };
        let mut sim = sim(n);
        let done = acts(&mut sim, &steps(Act::Crash { power, at }, next));
        let fired = sim.fired();
        done.and_then(|()| sim.end())
            .unwrap_or_else(|e| panic!("{at:?}: {e}"));
        if !fired {
            return n;
        }
    }
    panic!("one that never ends");
}

/// A change that the log confirms.
fn change(crash: Act, next: Act) -> Vec<Act> {
    vec![Act::Create, WRITE, crash, WRITE, next, WRITE]
}

/// A start with something to replay.
fn replay(crash: Act, next: Act) -> Vec<Act> {
    vec![Act::Create, WRITE, WRITE, CRASH, crash, START, next, WRITE]
}

#[test]
fn every_disk_call_can_be_the_last() {
    for power in [false, true] {
        let calls = at_every(At::Disk, power, change);
        assert!(calls >= 2, "{calls}");
        // From the lock on the log to the opening of the volume.
        let calls = at_every(At::Disk, power, replay);
        assert!(calls >= 2, "{calls}");
    }
}

#[test]
fn every_request_can_be_the_last() {
    for fate in [Fate::Lost, Fate::Stored] {
        let requests = at_every(|n| At::Store(n, fate), false, replay);
        assert!(requests >= 2, "{requests}");
    }
}

/// The same records are replayed again and again, and then there are new ones.
#[test]
fn three_crashes_in_a_replay() {
    for fate in [Fate::Lost, Fate::Stored] {
        let steps = |crash, _| {
            let begin = [Act::Create, WRITE, WRITE, CRASH];
            let again = [crash, START, crash, START];
            all(&[&begin, &again, &[START, WRITE, CRASH, START]])
        };
        let requests = at_every(|n| At::Store(n, fate), false, steps);
        assert!(requests >= 2, "{requests}");
    }
}

/// A change that the log does not get, and records behind it.
#[test]
fn a_barrier_with_records_behind_it() {
    let begin = [Act::Create, WRITE, Act::Snapshot];
    let again = [UNSTABLE, CRASH, START, WRITE, CRASH, START];
    order(1, &all(&[&begin, &again])).unwrap();
    order(1, &all(&[&begin, &[WRITE, CRASH, START]])).unwrap();
    order(1, &all(&[&begin, &[WRITE, CRASH, Act::TakeOver]])).unwrap();
}

/// A process that goes on after a slow commit, with changes at each moment of it.
/// Random orders have these too rarely.
#[test]
fn a_slow_commit() {
    let wait = Act::Pass(4 * SECOND);
    let begin = [Act::Create, WRITE];
    let soon = |hold| [Act::Commit, WRITE, hold, Act::CommitSoon];
    let (manifest, data) = (soon(Act::Hold), soon(Act::HoldData));
    let crash = [CRASH, START];
    let later = [wait, WRITE, wait, WRITE];
    let orders: [(&str, &[&[Act]]); 8] = [
        (
            "one frame has records that nobody waits for",
            &[&[WRITE, UNSTABLE, UNSTABLE, WRITE], &crash],
        ),
        (
            "a change while the manifest is under way",
            &[&[Act::Hold, Act::CommitSoon, WRITE, ARRIVES, WRITE], &crash],
        ),
        (
            "a commit that takes more than 10 s, and is lost",
            &[
                &manifest,
                &later,
                &[wait, WRITE, CRASH, LOST, Act::TakeOver],
            ],
        ),
        (
            "the changes since a commit are as old as they are",
            &[
                &manifest,
                &later,
                &[ARRIVES],
                &later,
                &[CRASH, Act::TakeOver],
            ],
        ),
        (
            "a change before the manifest is built",
            &[&data, &[WRITE, ARRIVES, WRITE], &crash],
        ),
        (
            "and then the mark is to be cleared",
            &[&data, &[WRITE, Act::Unmark, ARRIVES], &crash],
        ),
        (
            "the same with a takeover",
            &[&data, &[WRITE, Act::Unmark, ARRIVES, CRASH, Act::TakeOver]],
        ),
        (
            "old records are needed until their replay is stored",
            &[
                &[WRITE, CRASH, Act::Hold, START, Act::Pass(SECOND), WRITE],
                &[CRASH, LOST, START],
            ],
        ),
    ];
    for (what, parts) in orders {
        let (done, by_log) = with(1, None, None, &all(&[&begin, &all(parts)]));
        done.unwrap_or_else(|e| panic!("{what}: {e}"));
        assert!(by_log > 0, "{what}: the log has confirmed nothing");
    }
}

#[test]
fn a_cleared_mark() {
    let begin = [Act::Create, WRITE, WRITE];
    // A takeover says that changes may be lost only if there is a mark.
    for (clears, marked) in [(&[Act::Unmark][..], false), (&[], true)] {
        let mut sim = sim(1);
        let steps = all(&[&begin, clears, &[Act::Commit, CRASH, Act::TakeOver]]);
        acts(&mut sim, &steps).unwrap();
        assert_eq!(sim.volume().loss().is_some(), marked);
        sim.end().unwrap();
    }
    // The next change has to wait for a mark again.
    order(
        1,
        &all(&[&begin, &[Act::Unmark, Act::Commit, WRITE, CRASH, START]]),
    )
    .unwrap();
    // The commit that clears it is under way, and is late or lost. Changes come
    // before and after it was sent.
    let under_way = [Act::Unmark, Act::Hold, Act::CommitSoon, WRITE];
    let taken_back = [Act::Unmark, WRITE, Act::Hold, Act::CommitSoon, WRITE];
    for (steps, by_log) in [(&under_way[..], false), (&taken_back, true)] {
        for fate in [LOST, ARRIVES] {
            for next in [START, Act::TakeOver] {
                for late in [false, true] {
                    let mut sim = sim(1);
                    acts(&mut sim, &all(&[&begin, steps])).unwrap();
                    assert_eq!(confirmed(&sim), by_log, "{:#?}", sim.trace());
                    let then = if late { [next, fate] } else { [fate, next] };
                    acts(&mut sim, &all(&[&[CRASH], &then, &[WRITE]])).unwrap();
                    sim.end().unwrap();
                }
            }
        }
    }
}

/// Without its log a server goes on, and the bucket confirms.
#[test]
fn a_failed_disk_goes_on_with_commits() {
    for (at, full) in (0..6).flat_map(|at| [(at, false), (at, true)]) {
        for next in [START, Act::TakeOver] {
            let mut sim = sim(at);
            let fails = Act::DiskFails { at, full };
            acts(&mut sim, &[Act::Create, WRITE, fails, WRITE]).unwrap();
            assert!(confirmed(&sim), "{:#?}", sim.trace());
            acts(&mut sim, &[WRITE, WRITE, WRITE]).unwrap();
            assert!(confirmed(&sim), "{:#?}", sim.trace());
            acts(&mut sim, &[CRASH, next, WRITE]).unwrap();
            sim.end().unwrap();
        }
    }
}

// -- test C: no foreign log is replayed --------------------------------------

const ALPHABET: [Act; 13] = [
    CRASH,
    Act::Crash {
        power: true,
        at: At::Now,
    },
    START,
    WAIT_AND_START,
    Act::TakeOver,
    Act::Move,
    Act::Stop,
    Act::Copy,
    Act::PutBack,
    Act::Hold,
    ARRIVES,
    LOST,
    Act::Cut,
];

/// Each of `steps` that is possible then, with a change after each.
fn with_changes(seed: u64, steps: &[Act]) -> Result<(), String> {
    let mut sim = sim(seed);
    let mut step = |act| match sim.can(act) {
        true => sim.act(act),
        false => Ok(()),
    };
    for act in [Act::Create, WRITE, Act::Commit, WRITE] {
        step(act)?;
    }
    for act in steps {
        step(*act)?;
        step(WRITE)?;
    }
    // If it is dead.
    step(START)?;
    step(WAIT_AND_START)?;
    step(WRITE)?;
    sim.end().map(drop)
}

/// Every `each`th order of so many steps, from number `first` on. Returns how many
/// there were.
fn orders(length: u32, first: u64, each: usize) -> u64 {
    let n = ALPHABET.len() as u64;
    let numbers = (first..n.pow(length)).step_by(each);
    let count = numbers.clone().count() as u64;
    for number in numbers {
        let digit = |i| ALPHABET[(number / n.pow(i) % n) as usize];
        let steps: Vec<Act> = (0..length).map(digit).collect();
        with_changes(number, &steps).unwrap_or_else(|e| panic!("{steps:?}: {e}"));
    }
    count
}

#[test]
fn no_foreign_log_is_replayed() {
    // Odd, so that each step comes at each place.
    orders(3, 0, 31);
}

#[test]
#[ignore = "takes many minutes"]
fn every_order_nightly() {
    // A seventh of the longer ones, and the others in the next nights.
    let night = number("CHURNFS_SIM_SEED").unwrap_or(0);
    let count = orders(3, 0, 1) + orders(4, night % 7, 7);
    println!("sim: {count} orders checked");
    assert!(count > 1000);
}

/// Those to read first when something breaks.
#[test]
fn known_ways_to_a_foreign_log() {
    let (take, back) = (Act::TakeOver, Act::Move);
    for (what, steps) in [
        (
            "the volume comes back to its old log",
            &[CRASH, take, back, CRASH, START][..],
        ),
        (
            "a copy is put back after another node had the volume",
            &[Act::Copy, CRASH, take, back, CRASH, Act::PutBack, START],
        ),
        (
            "a copy from before a clean stop",
            &[Act::Copy, Act::Stop, Act::PutBack, START, CRASH, START],
        ),
        (
            "a manifest of the dead process after the takeover",
            &[Act::Hold, Act::CommitSoon, CRASH, take, ARRIVES],
        ),
        (
            "and before it",
            &[Act::Hold, Act::CommitSoon, CRASH, ARRIVES, take],
        ),
        (
            "and around a start on the same disk",
            &[
                Act::Hold,
                Act::CommitSoon,
                CRASH,
                START,
                ARRIVES,
                CRASH,
                START,
            ],
        ),
    ] {
        with_changes(1, steps).unwrap_or_else(|e| panic!("{what}: {e}"));
    }
}

// -- test D: replies ---------------------------------------------------------

/// The disk hangs between a change and its reply, and meanwhile time passes, the
/// node is cut off, or another one takes the volume.
#[test]
fn a_reply_is_never_sent_after_the_lease() {
    let pass = |secs: u32| Act::Pass(secs * SECOND);
    let begin = [Act::Create, WRITE, Act::Commit, Act::Hang, WRITE];
    for (meanwhile, answers) in [
        (&[][..], true),
        (&[pass(3)], true),
        (&[Act::Cut, pass(3)], true),
        (&[Act::Cut, pass(20)], false),
        (&[Act::Cut, Act::TakeOver], false),
    ] {
        let mut sim = sim(1);
        acts(&mut sim, &begin).unwrap();
        let place = sim.history.states.len() - 1;
        let is_confirmed = |sim: &Sim| {
            let state = sim.history.states.get(place);
            state.is_some_and(|s| s.confirmed.is_some())
        };
        assert!(!is_confirmed(&sim), "{:#?}", sim.trace());
        acts(&mut sim, meanwhile).unwrap();
        assert!(!is_confirmed(&sim), "{:#?}", sim.trace());
        sim.act(Act::GoOn).unwrap();
        assert_eq!(is_confirmed(&sim), answers, "{:#?}", sim.trace());
        sim.act(Act::Heal).unwrap();
        let taken = meanwhile.contains(&Act::TakeOver);
        assert_eq!(is_confirmed(&sim), !taken, "{:#?}", sim.trace());
        acts(&mut sim, &[WRITE, CRASH, START]).unwrap();
        sim.end().unwrap();
    }
    // That takes 15 s, after which the 10 s alone would be enough.
    let hour = Some(3600 * SECOND);
    let steps = all(&[&begin, &[Act::Cut, Act::TakeOver, Act::GoOn]]);
    with(1, None, hour, &steps).0.unwrap();
    let e = with(1, Some(Rule::Lease), hour, &steps).0.unwrap_err();
    assert!(e.contains("a process that is not the owner"), "{e}");
}

// -- the tools ---------------------------------------------------------------

/// Nothing of a process keeps its log alive, or the next one could not lock it.
#[test]
fn a_process_with_a_log_ends() {
    let mut sim = sim(1);
    sim.act(Act::Create).unwrap();
    for _ in 0..20 {
        acts(&mut sim, &[WRITE, CRASH, START]).unwrap();
    }
    sim.end().unwrap();
}

/// A commit that no step asked for would move the places of crashes, and store what
/// an order expects to lose.
#[test]
#[ignore = "waits longer than the 10 s"]
fn no_commit_by_the_clock_nightly() {
    let mut sim = sim(1);
    acts(&mut sim, &[Act::Create, WRITE, WRITE]).unwrap();
    let generation = sim.volume().last_manifest().generation;
    std::thread::sleep(12 * SECOND);
    assert_eq!(sim.volume().last_manifest().generation, generation);
    sim.end().unwrap();
}
