//! Tests with the simulated disk run the writer step by step on the thread of
//! the test, so a seed repeats a run exactly.

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::frame::{self, Head, IdFile, Ids, HEAD};
use super::fuzz::{sample, sample_record, PAST_ID, ROUNDS, SAMPLE_ID, SMALL};
use super::sim::{Rng, SimDisk, Trouble};
use super::state::Stop;
use super::writer::Writer;
use super::*;

#[derive(Default)]
struct Heard(Mutex<Vec<(VolumeId, u64, Outcome)>>);

impl Heard {
    fn take(&self) -> Vec<(VolumeId, u64, Outcome)> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

impl LogNotify for Heard {
    fn logged(&self, volume: VolumeId, epoch: u64, what: Outcome) {
        self.0.lock().unwrap().push((volume, epoch, what));
    }
}

/// A log whose writer runs when the test says so.
struct Stepped {
    log: LocalLog,
    writer: Writer,
    heard: Arc<Heard>,
    found: Recovered,
}

impl Stepped {
    fn start(disk: &SimDisk, sizes: Sizes, last: Option<LastBeat>) -> Result<Stepped, OpenError> {
        Stepped::of(LogDir::with_sizes(Arc::new(disk.clone()), sizes)?, last)
    }

    fn of(dir: LogDir, last: Option<LastBeat>) -> Result<Stepped, OpenError> {
        let heard = Arc::new(Heard::default());
        let (mut writer, found) = recover::recover(dir, last, heard.clone())?;
        writer.prepare();
        let log = LocalLog {
            core: writer.core.clone(),
            thread: Mutex::new(None),
        };
        Ok(Stepped {
            log,
            writer,
            heard,
            found,
        })
    }

    fn beat(&self) -> Option<LastBeat> {
        Some(self.log.end_for_test())
    }

    /// The first frame, and what the beat says then. None: there is no space, or
    /// the disk failed.
    fn first_beat(&mut self) -> Option<LastBeat> {
        {
            let mut st = self.log.core.state();
            (st.start, st.full) = (Some(disk::random_id().unwrap()), None);
        }
        self.writer.work();
        self.log.place_for_beat()
    }

    fn close(mut self) -> io::Result<()> {
        self.log.core.state().stop = Stop::Close;
        self.writer.work();
        self.writer.finish(Stop::Close)
    }

    /// Appends change `seq`, waits for it, and returns what became of it.
    fn write(&mut self, v: u8, epoch: u64, seq: u64, stored: u64, record: &[u8]) -> Outcome {
        if let Err(why) = self.log.append(volume(v), epoch, seq, stored, record, b"") {
            assert!(
                self.log.want(volume(v), epoch, seq).is_some(),
                "nothing would ever answer"
            );
            return Outcome::Refused(why);
        }
        if let Some(known) = self.log.want(volume(v), epoch, seq) {
            return known;
        }
        self.writer.work();
        let heard = self.heard.take();
        heard
            .iter()
            .rev()
            .find(|(w, _, _)| *w == volume(v))
            .expect("an answer")
            .2
    }

    fn records(&self, v: u8, log: LogId, epoch: u64, from: u64) -> Vec<(u64, Vec<u8>)> {
        let mut got = Vec::new();
        let last = self
            .log
            .read(volume(v), log, epoch, from, &mut |seq, r| {
                got.push((seq, r.to_vec()));
                true
            })
            .unwrap();
        assert_eq!(last, got.last().map(|(seq, _)| *seq));
        got
    }
}

fn volume(n: u8) -> VolumeId {
    let mut v = [0xee; 16];
    v[0] = n;
    v
}

// ---- Random runs with crashes ----

#[derive(Default, Clone)]
struct ModelVolume {
    epoch: u64,
    next: u64,
    stored: u64,
    /// Reported as safe.
    confirmed: u64,
    /// Confirmed in earlier epochs and not stored: epoch, after which, up to.
    owed: Vec<(u64, u64, u64)>,
    /// Recovery has found records, and nothing has covered them yet.
    not_done: bool,
}

struct Model {
    disk: SimDisk,
    rng: Rng,
    volumes: Vec<ModelVolume>,
    /// Everything that the log took.
    taken: BTreeMap<(u8, u64, u64), Vec<u8>>,
    beat: Option<LastBeat>,
    /// No log got a new ID since then that no beat has named.
    named: bool,
    /// Who waits, for which epoch and change.
    waits: BTreeMap<u8, (u64, u64)>,
    /// The last start has found damage.
    damaged: bool,
    /// Something was changed on the disk, and no start was sound since then.
    spoiled: bool,
    checked: u64,
}

impl Model {
    fn hear(&mut self, log: &Stepped) {
        for (v, epoch, what) in log.heard.take() {
            self.learn(v[0], epoch, what);
        }
    }

    fn learn(&mut self, n: u8, epoch: u64, what: Outcome) {
        if let Some((e, seq)) = self.waits.get(&n).copied() {
            let done = match what {
                Outcome::SafeTo(safe) => safe >= seq,
                Outcome::Refused(_) => true,
            };
            if e == epoch && done {
                self.waits.remove(&n);
            }
        }
        let Outcome::SafeTo(seq) = what else { return };
        let v = &mut self.volumes[usize::from(n)];
        let base = if v.epoch == epoch {
            let base = v.stored;
            v.confirmed = v.confirmed.max(seq);
            base
        } else {
            return;
        };
        for s in base + 1..=seq {
            assert!(
                self.taken.contains_key(&(n, epoch, s)),
                "{n}: {seq} is safe, {s} is a gap"
            );
        }
    }

    /// Starts on what a crash or a clean end has left, and compares.
    fn start(&mut self) -> Option<Stepped> {
        let mut log = match Stepped::start(&self.disk, SMALL, self.beat) {
            Ok(log) => log,
            Err(OpenError::Io(_)) => return None,
            Err(e) => panic!("{e}"),
        };
        let verdict = log.found.verdict.clone();
        let sound = matches!(verdict, Verdict::Whole | Verdict::New);
        if !self.disk.a_sync_has_failed() && !self.spoiled && self.named {
            assert!(sound, "nothing was wrong with the disk: {verdict:?}");
        }
        // A false alarm, and like a true one it lasts until all volumes are done.
        self.spoiled |= !sound && !self.named;
        self.named &= verdict == Verdict::Whole;
        if self.damaged && self.volumes.iter().any(|v| v.not_done) {
            assert!(!sound, "damage is forgotten before all volumes are done");
        }
        if self.disk.stopped() {
            return None;
        }
        for (n, v) in self.volumes.iter_mut().enumerate() {
            if v.confirmed > v.stored {
                v.owed.push((v.epoch, v.stored, v.confirmed));
            }
            let found = |epoch| {
                log.found
                    .volumes
                    .iter()
                    .find(move |f| f.volume[0] == n as u8 && f.epoch == epoch)
            };
            v.owed.retain(|(epoch, after, up_to)| {
                let last = found(*epoch)
                    .and_then(|f| {
                        log.records(n as u8, f.log, *epoch, after + 1)
                            .last()
                            .cloned()
                    })
                    .map_or(0, |(seq, _)| seq);
                // A spoiled log may lack something, but then it says so.
                let lost = last < *up_to;
                if !self.spoiled || sound {
                    assert!(!lost, "{n} has {last} of {epoch}, {up_to} was confirmed");
                }
                self.checked += 1;
                !lost
            });
            (v.epoch, v.next, v.stored, v.confirmed) = (v.epoch + 1, 1, 0, 0);
            v.not_done = log.found.volumes.iter().any(|f| f.volume[0] == n as u8);
        }
        for f in &log.found.volumes {
            let n = f.volume[0];
            for (seq, record) in log.records(n, f.log, f.epoch, f.first_seq) {
                assert!(
                    self.taken.get(&(n, f.epoch, seq)) == Some(&record),
                    "a wrong record"
                );
            }
        }
        self.damaged = !sound;
        self.spoiled &= !sound;
        // Nothing is confirmed before a beat has named a frame of this start.
        let first = log.first_beat().or_else(|| {
            // The log is full. What is in it is replayed, and stored.
            for (n, v) in self.volumes.iter_mut().enumerate() {
                v.owed.clear();
                v.not_done = false;
                log.log.release(volume(n as u8));
            }
            log.first_beat()
        });
        self.beat = Some(first?);
        self.named = true;
        log.log.beat_stored(&self.beat.unwrap());
        Some(log)
    }

    fn change(&mut self, log: &mut Stepped) {
        let n = self.rng.below(self.volumes.len() as u64) as u8;
        let v = self.volumes[usize::from(n)].clone();
        match self.rng.below(20) {
            0..=9 => {
                let seq = v.next;
                self.volumes[usize::from(n)].next += 1;
                if self.rng.one_in(60) {
                    return; // a change that the log does not get
                }
                let len = match self.rng.below(8) {
                    0 => 0,
                    1 => self.rng.below(4200),
                    _ => self.rng.below(300),
                };
                let record: Vec<u8> = (0..len).map(|_| self.rng.next() as u8).collect();
                if log
                    .log
                    .append(volume(n), v.epoch, seq, v.stored, &record, b"")
                    .is_ok()
                {
                    self.taken.insert((n, v.epoch, seq), record);
                }
            }
            10..=13 if v.next > 1 => {
                let seq = v.next - 1 - self.rng.below(3).min(v.next - 2);
                if let Some(what) = log.log.want(volume(n), v.epoch, seq) {
                    if seq > v.stored {
                        self.learn(n, v.epoch, what);
                    }
                } else {
                    let wait = self.waits.entry(n).or_insert((v.epoch, seq));
                    wait.1 = wait.1.max(seq);
                }
            }
            14..=15 => {
                // A commit has everything of some moment since the last one.
                let up_to = v.stored + self.rng.below(v.next - v.stored);
                let m = &mut self.volumes[usize::from(n)];
                m.stored = up_to;
                m.owed.clear();
                m.not_done = false;
                log.log.committed(volume(n), v.epoch, up_to);
            }
            16 => {
                // It may not arrive, or the answer may not.
                let beat = log.log.place_for_beat();
                if !self.rng.one_in(4) {
                    self.beat = beat;
                    if !self.rng.one_in(3) {
                        log.log.beat_stored(&beat.unwrap());
                    }
                }
            }
            17 if v.not_done && self.rng.one_in(4) => {
                let m = &mut self.volumes[usize::from(n)];
                m.owed.clear();
                m.not_done = false;
                log.log.release(volume(n));
            }
            _ => {
                log.writer.step();
            }
        }
        self.hear(log);
    }

    /// Damages a file or takes it away.
    fn spoil(&mut self) {
        let names = self.disk.names();
        let name = &names[self.rng.below(names.len() as u64) as usize];
        let size = self.disk.content(name).unwrap().len() as u64;
        if size == 0 || self.rng.one_in(4) {
            self.disk.set_content(name, None);
        } else {
            let part = if self.rng.one_in(2) {
                size
            } else {
                size.min(200)
            };
            self.disk
                .flip(name, self.rng.below(part) as usize, 1 << self.rng.below(8));
        }
        self.spoiled = true;
    }

    fn run(seed: u64, runs: usize, print: bool) -> u64 {
        let disk = SimDisk::new(seed);
        let mut rng = Rng::new(seed ^ 0xabcd);
        disk.cache_shines_through(rng.one_in(3));
        if print {
            disk.print_calls();
        }
        let mut m = Model {
            disk,
            volumes: vec![ModelVolume::default(); 1 + rng.below(4) as usize],
            rng,
            taken: BTreeMap::new(),
            beat: None,
            named: true,
            waits: BTreeMap::new(),
            damaged: false,
            spoiled: false,
            checked: 0,
        };
        for _ in 0..runs {
            match m.rng.below(8) {
                0 => m.disk.trouble(m.rng.below(80), Trouble::Fails),
                1 => m.disk.trouble(m.rng.below(80), Trouble::Full),
                2..=6 => m.disk.trouble(m.rng.below(80), Trouble::Stops),
                _ => {}
            }
            let mut spoil = false;
            if let Some(mut log) = m.start() {
                for _ in 0..m.rng.below(200) {
                    m.change(&mut log);
                    if m.disk.stopped() {
                        break;
                    }
                }
                if m.rng.one_in(4) {
                    log.writer.work();
                    m.hear(&log);
                    assert!(m.waits.is_empty(), "no answer: {:?}", m.waits);
                }
                m.waits.clear();
                // The session knows of everything: what is lost now must be noticed.
                spoil = m.rng.one_in(10);
                if spoil {
                    m.beat = log.log.place_for_beat();
                }
                if !spoil && !m.disk.stopped() && m.rng.one_in(4) {
                    let heard = log.heard.clone();
                    let _ = log.close();
                    for (v, epoch, what) in heard.take() {
                        m.learn(v[0], epoch, what);
                    }
                }
            }
            if m.rng.one_in(3) {
                m.disk.process_dies();
            } else {
                m.disk.power_cut();
            }
            if spoil {
                m.spoil();
            }
        }
        m.start().expect("nothing goes wrong at the end");
        m.checked
    }
}

/// Runs seeds on all cores. Returns the first that fails, with its message.
fn first_failure(seeds: std::ops::Range<u64>, f: impl Fn(u64) + Sync) -> Option<(u64, String)> {
    let next = std::sync::atomic::AtomicU64::new(seeds.start);
    let failed = Mutex::new(None::<(u64, String)>);
    let rule = WRONG.get();
    let cores = std::thread::available_parallelism()
        .map_or(4, |n| n.get())
        .min(8);
    std::thread::scope(|s| {
        for _ in 0..cores {
            s.spawn(|| {
                WRONG.set(rule);
                loop {
                    let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if seed >= seeds.end || failed.lock().unwrap().is_some() {
                        return;
                    }
                    if let Err(e) = catch_unwind(AssertUnwindSafe(|| f(seed))) {
                        let why = e
                            .downcast_ref::<String>()
                            .cloned()
                            .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                            .unwrap_or_default();
                        failed.lock().unwrap().get_or_insert((seed, why));
                    }
                }
            });
        }
    });
    failed.into_inner().unwrap()
}

/// Everything that was reported as safe is found again after crashes in any
/// order, and a disk that keeps what it has synced never looks damaged. Where
/// something was damaged, the log says so if anything is missing.
///
/// `CHURNFS_LOG_SEED` repeats one run and prints it, `CHURNFS_LOG_SEEDS` sets
/// how many there are.
#[test]
fn what_was_confirmed_survives() {
    if let Ok(seed) = std::env::var("CHURNFS_LOG_SEED") {
        Model::run(seed.parse().unwrap(), 12, true);
        return;
    }
    let seeds = std::env::var("CHURNFS_LOG_SEEDS").map_or(600, |n| n.parse().unwrap());
    let checked = std::sync::atomic::AtomicU64::new(0);
    let failed = first_failure(0..seeds, |seed| {
        checked.fetch_add(
            Model::run(seed, 12, false),
            std::sync::atomic::Ordering::Relaxed,
        );
    });
    assert_eq!(failed, None, "CHURNFS_LOG_SEED repeats it");
    let checked = checked.into_inner();
    assert!(
        checked > 500,
        "only {checked} volumes had something to lose"
    );
}

/// The same runs find it when a rule is broken.
#[test]
fn each_rule_is_needed() {
    for rule in [
        Wrong::NoDirSync,
        Wrong::ZerosNotSynced,
        Wrong::WriteOn,
        Wrong::ReuseEarly,
        Wrong::SameSegment,
        Wrong::IdFirst,
        Wrong::ReuseNamed,
    ] {
        WRONG.set(Some(rule));
        let failed = first_failure(0..20_000, |seed| {
            Model::run(seed, 12, false);
        });
        WRONG.set(None);
        let (seed, why) = failed.unwrap_or_else(|| panic!("nobody notices {rule:?}"));
        println!("{rule:?}: seed {seed}: {why}");
    }
}

// ---- Damage ----

/// Recovers from the sample after `change`, with the last beat at `beat`, and
/// says what is wrong with the result.
fn after(change: impl Fn(&SimDisk), last: LastBeat) -> Result<Verdict, String> {
    let (copy, beats) = sample();
    let [.., before, end] = &beats[..] else {
        panic!()
    };
    let (before, end, beat) = (before.synced, end.synced, last.synced);
    let disk = SimDisk::new(1);
    disk.put_back(copy);
    change(&disk);
    let log = Stepped::start(&disk, SMALL, Some(last)).map_err(|e| e.to_string())?;
    let mut got: Vec<(u8, u64, u64)> = Vec::new();
    let mut wrong = None;
    fuzz::read_all(&log.log, &log.found, &mut |v, epoch, seq, record| {
        got.push((v[0], epoch, seq));
        if record != sample_record(v[0], epoch, seq) {
            wrong = Some(format!("{} {epoch} {seq} is wrong", v[0]));
        }
    });
    if let Some(wrong) = wrong {
        return Err(wrong);
    }
    let verdict = log.found.verdict.clone();
    if matches!(verdict, Verdict::Damaged { .. } | Verdict::OldCopy { .. }) {
        return Ok(verdict);
    }
    // Everything is there, or only the last frame is missing and nobody knows
    // that it was synced.
    let needed = |rounds: u64| {
        let one = (1..=4)
            .map(|seq| (1, 1, seq))
            .chain((1..=rounds - 4).map(|seq| (1, 2, seq)));
        one.chain((4..=rounds).map(|seq| (2, 1, seq)))
            .collect::<Vec<_>>()
    };
    got.retain(|(v, _, _)| *v != 3);
    let all = got == needed(ROUNDS) && log.writer.end == end;
    let last_torn = got == needed(ROUNDS - 1) && log.writer.end == before && beat <= before;
    if all || last_torn {
        Ok(verdict)
    } else {
        Err(format!("{verdict:?}, but there is {got:?}"))
    }
}

/// Every byte of every file changed, one at a time.
fn change_each_byte(beat: LastBeat) -> Option<(u64, String)> {
    let files = [
        "id",
        "log-0000000000000001",
        "log-0000000000000002",
        "log-0000000000000003",
    ];
    let size = u64::from(SMALL.segment);
    let before = SimDisk::new(1);
    before.put_back(&sample().0);
    let contents = files.map(|f| before.content(f).unwrap());
    first_failure(0..size * files.len() as u64, |n| {
        let (file, pos) = (files[(n / size) as usize], (n % size) as usize);
        // Of the zeros behind a frame a few are enough.
        let content = &contents[(n / size) as usize];
        let block = content.get(pos..(pos + 1).next_multiple_of(4096).min(content.len()));
        if pos % 16 != 0 && block.is_none_or(|b| b.iter().all(|b| *b == 0)) {
            return;
        }
        let change = |disk: &SimDisk| {
            if pos < disk.content(file).unwrap().len() {
                disk.flip(file, pos, 1 << (n % 8));
            }
        };
        if let Err(e) = after(change, beat) {
            panic!("byte {pos} of {file}: {e}");
        }
    })
}

#[test]
fn a_changed_byte_is_never_a_clean_end() {
    let [.., second, _, before, end] = sample().1[..] else {
        panic!()
    };
    assert_eq!(second.synced.segno, 2);
    assert_eq!(after(|_| {}, end), Ok(Verdict::Whole));
    assert_eq!(change_each_byte(end), None);
    assert_eq!(change_each_byte(before), None);
    // Without a look behind the invalid frame its loss looks like the end.
    WRONG.set(Some(Wrong::NoSearch));
    let failed = change_each_byte(second);
    WRONG.set(None);
    assert!(failed.is_some());
}

#[test]
fn a_log_that_was_cut_or_mixed_up_is_noticed() {
    let (copy, beats) = sample();
    let (before, end) = (&beats[beats.len() - 2], beats.last().unwrap());
    let name = segment_name;
    for segno in 1..=3 {
        for len in (0..SMALL.segment as usize).step_by(sim::SECTOR) {
            for beat in [*before, *end] {
                let cut = |disk: &SimDisk| {
                    let mut content = disk.content(&name(segno)).unwrap();
                    content.truncate(len);
                    disk.set_content(&name(segno), Some(content));
                };
                let verdict = after(cut, beat).unwrap();
                assert!(
                    matches!(verdict, Verdict::Damaged { .. }),
                    "{segno} {len}: {verdict:?}"
                );
            }
        }
    }
    let sound = |v: &Verdict| matches!(v, Verdict::Whole | Verdict::New);
    for segno in 1..=3 {
        let verdict = after(|disk| disk.set_content(&name(segno), None), *end).unwrap();
        assert!(!sound(&verdict), "without {segno}");
        let other = segno % 3 + 1;
        let swap = |disk: &SimDisk| {
            let (a, b) = (disk.content(&name(segno)), disk.content(&name(other)));
            disk.set_content(&name(segno), b);
            disk.set_content(&name(other), a);
        };
        // Also if the last beat was long ago.
        for beat in [beats[0], *end] {
            assert!(
                !sound(&after(swap, beat).unwrap()),
                "{segno} and {other} swapped"
            );
        }
    }
    let gone = |disk: &SimDisk| (1..=3).for_each(|n| disk.set_content(&name(n), None));
    let expected = Some(end.synced);
    assert_eq!(
        after(gone, *end),
        Ok(Verdict::OldCopy {
            ends: Place::default(),
            expected
        })
    );
    // Without the file `id` the frames tell which log it was.
    let verdict = after(|disk| disk.set_content("id", None), *end).unwrap();
    assert!(matches!(verdict, Verdict::Damaged { .. }));
    let disk = SimDisk::new(1);
    disk.put_back(copy);
    disk.set_content("id", None);
    let log = Stepped::start(&disk, SMALL, None).unwrap();
    assert!(log
        .found
        .volumes
        .iter()
        .any(|f| f.volume == [1; 16] && f.log == SAMPLE_ID));
}

/// An earlier state of one file, of `id`, or of the whole directory.
#[test]
fn an_old_copy_is_noticed() {
    let disk = SimDisk::new(3);
    let mut log = Stepped::start(&disk, SMALL, None).unwrap();
    assert_eq!(log.found.verdict, Verdict::New);
    let born = disk.copy();
    let mut copies = Vec::new();
    for seq in 1..=10 {
        assert_eq!(
            log.write(1, 1, seq, 0, &[seq as u8; 100]),
            Outcome::SafeTo(seq)
        );
        copies.push(disk.copy());
    }
    let (now, beat) = (disk.copy(), log.beat());
    drop(log);
    let verdict = |disk: &SimDisk, beat| Stepped::start(disk, SMALL, beat).unwrap().found.verdict;
    for copy in &copies[..9] {
        disk.put_back(copy);
        assert!(matches!(
            verdict(&disk, beat),
            Verdict::OldCopy {
                expected: Some(_),
                ..
            }
        ));
        // The session is gone, or has another log.
        disk.put_back(copy);
        assert!(matches!(
            verdict(&disk, None),
            Verdict::OldCopy { expected: None, .. }
        ));
        disk.put_back(copy);
        let other = Some(LastBeat {
            log: [1; 16],
            synced: Place::default(),
            crc: 0,
        });
        assert!(matches!(
            verdict(&disk, other),
            Verdict::OldCopy { expected: None, .. }
        ));
    }
    // From before the first record. Without a beat nobody can know that there
    // were records; but the log gets a new ID, so no mark fits it.
    disk.put_back(&born);
    assert!(matches!(verdict(&disk, beat), Verdict::OldCopy { .. }));
    disk.put_back(&born);
    let log = Stepped::start(&disk, SMALL, None).unwrap();
    assert_eq!(log.found.verdict, Verdict::New);
    assert_ne!(log.log.id(), beat.unwrap().log);
    drop(log);
    // The same if the log had got another ID after the copy was made.
    disk.put_back(&born);
    let newer = LastBeat {
        log: [1; 16],
        synced: Place { segno: 3, pos: 0 },
        crc: 0,
    };
    let log = Stepped::start(&disk, SMALL, Some(newer)).unwrap();
    assert_eq!(log.found.verdict, Verdict::New);
    assert!(![beat.unwrap().log, newer.log].contains(&log.log.id()));
    drop(log);
    // One file.
    for copy in &copies[..9] {
        for name in [
            "log-0000000000000001",
            "log-0000000000000002",
            "log-0000000000000003",
        ] {
            disk.put_back(copy);
            let Some(old) = disk.content(name) else {
                continue;
            };
            disk.put_back(&now);
            let same = disk.content(name).unwrap() == old;
            disk.set_content(name, Some(old));
            assert_eq!(verdict(&disk, beat) == Verdict::Whole, same, "{name}");
        }
    }
    // `id` from when nothing was written yet.
    disk.put_back(&born);
    let old = disk.content("id");
    disk.put_back(&now);
    disk.set_content("id", old);
    let log = Stepped::start(&disk, SMALL, beat).unwrap();
    assert!(matches!(log.found.verdict, Verdict::Damaged { .. }));
    assert_eq!(log.found.volumes[0].last_seq, 10);
}

/// Two copies of a directory, both used, with frames of the same length. Only the
/// checksum in the beat tells which one confirmed something. The first frame is
/// enough for that.
#[test]
fn of_two_copies_only_the_one_of_the_last_beat_is_whole() {
    let disks = [SimDisk::new(3), SimDisk::new(4)];
    let mut log = Stepped::start(&disks[0], SMALL, None).unwrap();
    log.first_beat().unwrap();
    assert_eq!(log.write(1, 1, 1, 0, b"x"), Outcome::SafeTo(1));
    let beat = log.log.place_for_beat();
    drop(log);
    disks[1].put_back(&disks[0].copy());
    let beats = [0, 1].map(|n| {
        let mut log = Stepped::start(&disks[n], SMALL, beat).unwrap();
        assert_eq!(log.found.verdict, Verdict::Whole, "nobody can know yet");
        assert_eq!(log.log.place_for_beat(), None);
        log.first_beat()
    });
    assert_eq!(beats[0].unwrap().synced, beats[1].unwrap().synced);
    let whole = |n: usize, beat| {
        let disk = SimDisk::new(5);
        disk.put_back(&disks[n].copy());
        Stepped::start(&disk, SMALL, beat).unwrap().found.verdict == Verdict::Whole
    };
    for n in [0, 1] {
        assert!(whole(n, beats[n]) && !whole(1 - n, beats[n]));
        WRONG.set(Some(Wrong::NoChecksum));
        assert!(whole(1 - n, beats[n]), "the place is the same");
        WRONG.set(None);
    }
}

/// Within one beat the log can use every segment again, but not the one that the
/// last beat names.
#[test]
fn the_frame_of_the_last_beat_stays() {
    for rule in [None, Some(Wrong::ReuseNamed)] {
        let disk = SimDisk::new(3);
        let mut log = Stepped::start(&disk, SMALL, None).unwrap();
        let mut beat = log.first_beat();
        WRONG.set(rule);
        for seq in 1..=100 {
            assert_eq!(
                log.write(1, 1, seq, seq - 1, &[1; 3000]),
                Outcome::SafeTo(seq)
            );
            log.log.committed(volume(1), 1, seq);
            if seq == 20 {
                // Two beats without an answer, then one that is known.
                log.log.place_for_beat();
                assert_eq!(log.write(1, 1, 21, 20, &[1; 3000]), Outcome::SafeTo(21));
                log.log.committed(volume(1), 1, 21);
                beat = log.log.place_for_beat();
                log.log.beat_stored(&beat.unwrap());
                assert!(log.log.core.state().named.len() == 1);
            }
        }
        assert!(log.log.status().segments <= SMALL.keep + 1);
        drop(log);
        let log = Stepped::start(&disk, SMALL, beat).unwrap();
        WRONG.set(None);
        assert_eq!(log.found.verdict == Verdict::Whole, rule.is_none());
    }
}

/// Each start takes a new segment. A full log must still be able to say that the
/// others are free.
#[test]
fn a_full_log_can_be_started_again_and_again() {
    let disk = SimDisk::new(3);
    let mut log = Stepped::start(&disk, SMALL, None).unwrap();
    let mut beat = log.first_beat();
    let mut seq = 1;
    while log.write(1, 1, seq, 0, &[1; 3000]) == Outcome::SafeTo(seq) {
        seq += 1;
        beat = log.log.place_for_beat();
    }
    drop(log);
    for _ in 0..3 {
        // The power goes while the next segment is made.
        disk.pass(Duration::from_secs(1));
        let mut log = Stepped::start(&disk, SMALL, beat).unwrap();
        assert_eq!(log.found.verdict, Verdict::Whole);
        assert_eq!(log.first_beat(), None);
        assert!(log.log.status().not_used.unwrap().contains("full size"));
        log.log.release(volume(1));
        disk.trouble(3, Trouble::Stops);
        assert_eq!(log.first_beat(), None);
        drop(log);
        disk.power_cut();
    }
    let mut log = Stepped::start(&disk, SMALL, beat).unwrap();
    assert_eq!(log.found.volumes.len(), 1);
    log.log.release(volume(1));
    assert!(log.first_beat().is_some());
}

/// The first frame was refused, and a commit makes space before
/// [`LocalLog::start_frame`] has looked. Nothing else wakes the writer then.
#[test]
fn the_first_frame_is_tried_again_once_there_is_space() {
    let disk = SimDisk::new(3);
    let mut log = Stepped::start(&disk, SMALL, None).unwrap();
    let mut beat = log.first_beat();
    let mut seq = 1;
    while log.write(1, 1, seq, 0, &[1; 3000]) == Outcome::SafeTo(seq) {
        seq += 1;
        beat = log.log.place_for_beat();
    }
    drop(log);
    disk.pass(Duration::from_secs(1));
    let mut log = Stepped::start(&disk, SMALL, beat).unwrap();
    assert_eq!(log.first_beat(), None);
    log.log.committed(volume(1), 2, 0);
    assert!(log.log.core.state().work, "the writer sleeps");
    log.writer.work();
    assert!(log.log.place_for_beat().is_some());
}

/// What the caller asks before and after it reads the log.
#[test]
fn a_directory_knows_its_ids() {
    let disk = SimDisk::new(3);
    disk.put_back(&sample().0);
    let has = |id: &LogId| {
        let dir = LogDir::with_sizes(Arc::new(disk.clone()), SMALL).unwrap();
        dir.has(id).unwrap()
    };
    assert!(has(&SAMPLE_ID) && has(&PAST_ID) && !has(&[1; 16]));
    assert!(!has(&frame::UNKNOWN));
    // With a damaged file the segments tell, as long as one has the ID.
    disk.flip("id", 40, 1);
    disk.flip("log-0000000000000001", 40, 1);
    assert!(has(&SAMPLE_ID) && !has(&PAST_ID) && !has(&[1; 16]));
    let mut log = Stepped::start(&disk, SMALL, sample_beat()).unwrap();
    assert!(matches!(log.found.verdict, Verdict::Damaged { .. }));
    assert!(log.log.had(&SAMPLE_ID) && !log.log.had(&log.log.id()));
    assert_eq!(log.log.old_records(), log.found.volumes);
    let held = log.log.held();
    assert_eq!(
        held.iter().map(|(v, _)| v[0]).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    log.log.release([1; 16]);
    assert!(log.log.old_records().iter().all(|f| f.volume != [1; 16]));
    log.log.release([2; 16]);
    log.log.release([3; 16]);
    assert_eq!((log.log.held(), log.log.old_records()), (vec![], vec![]));
    // The same answer once the earlier IDs are past.
    assert!(log.first_beat().is_some());
    assert_eq!(ids_on(&disk).ids.len(), 1);
    assert!(log.log.had(&SAMPLE_ID));
    drop(log);
    for name in disk.names().iter().filter(|n| n.starts_with("log-")) {
        disk.set_content(name, None);
    }
    assert!(has(&SAMPLE_ID) && !has(&PAST_ID));
}

#[test]
fn a_damaged_log_has_a_new_id_until_all_volumes_are_done() {
    let disk = SimDisk::new(3);
    disk.put_back(&sample().0);
    disk.flip("log-0000000000000002", 100, 1);
    let calls = disk.writes();
    let log = Stepped::start(&disk, SMALL, None).unwrap();
    assert!(matches!(log.found.verdict, Verdict::Damaged { .. }));
    let first = log.log.id();
    assert_ne!(first, SAMPLE_ID);
    assert!(log.found.volumes.iter().all(|f| f.log == SAMPLE_ID));
    assert!(disk.writes() > calls);
    let on_disk = || ids_on(&disk);
    assert_eq!(on_disk().ids, [first, SAMPLE_ID]);
    assert_eq!(on_disk().closed, None);

    // The second start finds nothing new, and knows all the same.
    let beat = log.beat();
    drop(log);
    disk.power_cut();
    let mut log = Stepped::start(&disk, SMALL, beat).unwrap();
    assert!(matches!(log.found.verdict, Verdict::Damaged { .. }));
    let second = log.log.id();
    assert_eq!(on_disk().ids, [second, first, SAMPLE_ID]);
    // New records do not change that, as long as one volume is not done.
    assert_eq!(log.write(4, 1, 1, 0, b"new"), Outcome::SafeTo(1));
    log.log.committed([1; 16], 3, 0);
    log.writer.work();
    assert_eq!(on_disk().ids.len(), 3);
    for f in log.found.volumes.clone() {
        log.log.release(f.volume);
    }
    // A full disk is no reason to write one frame after the other.
    disk.set_full(true);
    log.writer.work();
    assert_eq!(on_disk().ids.len(), 3);
    disk.set_full(false);
    disk.pass(Duration::from_secs(1));
    assert_eq!(log.write(4, 1, 2, 0, b"more"), Outcome::SafeTo(2));
    assert_eq!(on_disk().ids, [second]);
    assert_eq!(on_disk().past, [first, SAMPLE_ID, PAST_ID]);
    let beat = log.beat();
    drop(log);
    disk.power_cut();
    let log = Stepped::start(&disk, SMALL, beat).unwrap();
    assert_eq!(log.found.verdict, Verdict::Whole);
    assert_eq!(log.log.id(), second);
    assert_eq!(log.found.volumes.len(), 1, "{:?}", log.found);
    let both = [(1, b"new".to_vec()), (2, b"more".to_vec())];
    assert_eq!(log.records(4, second, 1, 1), both);
}

fn ids_on(disk: &SimDisk) -> Ids {
    match Ids::decode(&disk.content("id").unwrap()) {
        IdFile::Ids(ids) => ids,
        other => panic!("{other:?}"),
    }
}

/// Both lists, each with up to 4096 IDs, and every flipped bit of a short one.
#[test]
fn the_file_id_has_two_lists() {
    let more = |n: usize, mark: u8| -> Vec<LogId> {
        let id = |i: usize| {
            let mut id = [mark; 16];
            id[..4].copy_from_slice(&(i as u32).to_le_bytes());
            id
        };
        (0..n).map(id).collect()
    };
    let read = |raw: &[u8]| match Ids::decode(raw) {
        IdFile::Ids(ids) => Some(ids),
        _ => None,
    };
    for (n, past) in [(1, 0), (1, 1), (3, 2), (4096, 0), (1, 4096), (4096, 4096)] {
        let ids = Ids {
            closed: (n == 1).then_some(Place {
                segno: 7,
                pos: 8192,
            }),
            ids: more(n, 1),
            past: more(past, 2),
        };
        let raw = ids.encode();
        assert_eq!(raw.len(), 32 + 16 * (n + past) + 4);
        assert!(raw.len() <= frame::MAX_ID_FILE);
        assert_eq!(read(&raw), Some(ids));
    }
    let good = Ids {
        closed: None,
        ids: more(2, 1),
        past: more(2, 2),
    };
    let raw = good.encode();
    for bit in 0..8 * raw.len() {
        let mut bad = raw.clone();
        bad[bit / 8] ^= 1 << (bit % 8);
        assert_eq!(read(&bad), None, "bit {bit}");
    }
    assert!((0..raw.len()).all(|n| read(&raw[..n]).is_none()));
    let with = |at: usize, new: &[u8]| {
        let mut file = raw.clone();
        file[at..at + new.len()].copy_from_slice(new);
        let end = file.len() - 4;
        let crc = frame::crc32c(&file[..end]);
        file[end..].copy_from_slice(&crc.to_le_bytes());
        read(&file)
    };
    assert_eq!(with(28, &[2]), Some(good));
    for n in [0, 1, 3, 4, 5, 255] {
        assert_eq!(with(28, &[n]), None, "{n} past IDs");
    }
    assert_eq!(with(32 + 16 * 3, &[0; 16]), None, "no ID");
    // The oldest ones go.
    let mut full = Ids {
        closed: None,
        ids: more(1, 1),
        past: more(4096, 2),
    };
    let old = [[9; 16], full.ids[0], frame::UNKNOWN, full.past[5], [9; 16]];
    full.retire(&old);
    assert_eq!(full.past.len(), 4096);
    assert_eq!(full.past[..3], [[9; 16], more(6, 2)[5], more(1, 2)[0]]);
    assert_eq!(full.past.last(), more(4095, 2).last());
}

fn sample_beat() -> Option<LastBeat> {
    sample().1.last().copied()
}

/// The damage leaves no record at all, so that the first frame ends the list
/// of the earlier IDs. A volume can still have the mark of the old one.
#[test]
fn an_id_without_records_is_not_forgotten() {
    for (id_too, known) in [(false, vec![SAMPLE_ID, PAST_ID]), (true, vec![SAMPLE_ID])] {
        let disk = SimDisk::new(3);
        disk.put_back(&sample().0);
        if id_too {
            // The ID can only come from the segments then.
            disk.flip("id", 40, 1);
        } else {
            for name in disk.names().iter().filter(|n| n.starts_with("log-")) {
                let len = disk.content(name).unwrap().len();
                disk.set_content(name, Some(vec![0; len]));
            }
        }
        let mut log = Stepped::start(&disk, SMALL, sample_beat()).unwrap();
        assert!(matches!(
            log.found.verdict,
            Verdict::Damaged { .. } | Verdict::OldCopy { .. }
        ));
        assert_eq!(log.found.volumes.is_empty(), !id_too);
        for f in &log.found.volumes {
            log.log.release(f.volume);
        }
        assert_eq!(log.write(9, 1, 1, 0, b"x"), Outcome::SafeTo(1));
        let id = log.log.id();
        assert_eq!(ids_on(&disk).ids, [id]);
        let past = ids_on(&disk).past;
        assert!(!past.contains(&frame::UNKNOWN));
        assert!(known.iter().all(|old| past.contains(old)), "{past:?}");

        // A clean end and the next start keep it, and it is no damage.
        log.log.committed(volume(9), 1, 1);
        let beat = log.beat();
        log.close().unwrap();
        assert_eq!(ids_on(&disk).past, past);
        let mut log = Stepped::start(&disk, SMALL, beat).unwrap();
        assert_eq!(log.found.verdict, Verdict::Whole);
        assert_eq!(log.write(9, 1, 2, 1, b"x"), Outcome::SafeTo(2));
        assert_eq!((ids_on(&disk).closed, ids_on(&disk).past), (None, past));
    }
}

#[test]
fn a_new_id_keeps_the_one_it_replaces_if_that_was_used() {
    let disk = SimDisk::new(3);
    let log = Stepped::start(&disk, SMALL, None).unwrap();
    let unused = log.log.id();
    drop(log);
    let mut log = Stepped::start(&disk, SMALL, None).unwrap();
    let used = log.log.id();
    assert_ne!(used, unused);
    assert_eq!(
        ids_on(&disk).past,
        Vec::<LogId>::new(),
        "no mark can have it"
    );
    assert_eq!(log.write(1, 1, 1, 0, b"x"), Outcome::SafeTo(1));
    log.log.committed(volume(1), 1, 1);
    log.close().unwrap();
    let log = Stepped::start(&disk, SMALL, None).unwrap();
    assert_eq!(log.found.verdict, Verdict::New);
    assert_eq!(ids_on(&disk).past, [used]);
}

/// Its segments are free, and a part of them may be overwritten already.
#[test]
fn a_past_id_makes_no_frame_valid() {
    let disk = SimDisk::new(3);
    disk.put_back(&sample().0);
    let of_past = Ids {
        closed: None,
        ids: vec![[1; 16]],
        past: vec![SAMPLE_ID],
    };
    disk.set_content("id", Some(of_past.encode()));
    let log = Stepped::start(&disk, SMALL, None).unwrap();
    let nothing = Verdict::OldCopy {
        ends: Place::default(),
        expected: None,
    };
    assert_eq!((log.found.verdict, log.found.volumes), (nothing, vec![]));
    assert!(log.log.had(&SAMPLE_ID) && log.log.had(&[1; 16]));
}

/// The space of old records is written again and again. Nothing of them is
/// ever read as new, however much the new segment has.
#[test]
fn a_used_segment_hides_its_old_frames() {
    for frames in 0..9 {
        let disk = SimDisk::new(3);
        let mut log = Stepped::start(&disk, SMALL, None).unwrap();
        let rounds = 21 + frames;
        for seq in 1..=rounds {
            assert_eq!(
                log.write(1, 1, seq, seq - 1, &[1; 3000]),
                Outcome::SafeTo(seq)
            );
            log.log.committed(volume(1), 1, seq - 1);
        }
        assert!(log.log.synced().segno > 5);
        assert!(
            log.log.status().segments <= SMALL.keep,
            "{:?}",
            log.log.status()
        );
        let beat = log.beat();
        drop(log);
        disk.power_cut();
        let log = Stepped::start(&disk, SMALL, beat).unwrap();
        assert_eq!(log.found.verdict, Verdict::Whole);
        // The note of the last commit was not written any more.
        let [f] = &log.found.volumes[..] else {
            panic!("{:?}", log.found)
        };
        assert_eq!((f.first_seq, f.last_seq), (rounds - 1, rounds));
        // A commit without any later frame: the segment is free, the name stays.
        log.log.committed(volume(1), 2, 0);
        assert_eq!(log.log.status().volumes, 0);
    }
}

/// What a client writes into a file lies in the log at places where recovery
/// looks for frames.
#[test]
fn a_client_cannot_make_a_frame() {
    for (id, noticed) in [([1; 16], false), (SAMPLE_ID, true)] {
        let disk = SimDisk::new(3);
        disk.set_content(
            "id",
            Some(
                Ids {
                    closed: Some(Place::default()),
                    ids: vec![SAMPLE_ID],
                    past: Vec::new(),
                }
                .encode(),
            ),
        );
        let mut dir = LogDir::with_sizes(Arc::new(disk.clone()), SMALL).unwrap();
        dir.fresh = true;
        let mut log = Stepped::of(dir, None).unwrap();
        // A complete frame for the place at which it will be.
        let at = Place {
            segno: 1,
            pos: 4096,
        };
        let mut inner = Vec::new();
        frame::encode(
            &mut inner,
            &Head {
                log: id,
                at,
                prev: at,
                oldest: 1,
            },
            &[],
            std::iter::empty(),
        );
        let mut record = vec![0; 4096 - HEAD - frame::GROUP - frame::LEN];
        record.extend_from_slice(&inner[..HEAD]);
        let sizes = Sizes {
            record: 8 << 10,
            ..SMALL
        };
        log.log.core.state().sizes = sizes;
        assert_eq!(log.write(1, 1, 1, 0, &record), Outcome::SafeTo(1));
        drop(log);
        // The frame around it was torn.
        disk.flip("log-0000000000000001", 200, 1);
        let log = Stepped::start(&disk, SMALL, None).unwrap();
        assert_eq!(
            matches!(log.found.verdict, Verdict::Damaged { .. }),
            noticed,
            "{:?}",
            log.found
        );
        assert_eq!(log.found.volumes, []);
    }
}

#[test]
fn another_version_is_refused_while_it_has_records() {
    let with = |version: u16, closed: Option<Place>| {
        let mut file = Ids {
            closed,
            ids: vec![SAMPLE_ID],
            past: Vec::new(),
        }
        .encode();
        file[8..10].copy_from_slice(&version.to_le_bytes());
        // Another version may have more in this file.
        let at = file.len() - 4;
        let crc = frame::crc32c(&file[..at]);
        file[at..].copy_from_slice(&crc.to_le_bytes());
        file
    };
    let disk = SimDisk::new(3);
    disk.put_back(&sample().0);
    disk.set_content("id", Some(with(2, None)));
    let e = Stepped::start(&disk, SMALL, None).err().unwrap();
    assert!(matches!(e, OpenError::OtherVersion { found: 2 }), "{e}");
    assert!(e.to_string().contains("stop the old build cleanly"), "{e}");
    assert_eq!(
        disk.content("id").unwrap(),
        with(2, None),
        "nothing was touched"
    );

    disk.set_content("id", Some(with(2, Some(Place { segno: 9, pos: 9 }))));
    let mut log = Stepped::start(&disk, SMALL, None).unwrap();
    assert_eq!(log.found.verdict, Verdict::New);
    assert_eq!(log.found.volumes, []);
    assert_ne!(log.log.id(), SAMPLE_ID);
    assert_eq!(log.write(1, 1, 1, 0, b"x"), Outcome::SafeTo(1));
}

/// The input of the fuzz target, for a short time and without its help.
#[test]
fn recovery_takes_anything() {
    let failed = first_failure(0..4000, |seed| {
        let mut rng = Rng::new(seed);
        let len = if rng.one_in(2) {
            rng.below(80)
        } else {
            rng.below(40_000)
        };
        let mut data: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
        // Mostly zeros with a few numbers, where a frame has its counts.
        for at in (1..data.len()).step_by(4096) {
            let head = &mut data[at..];
            let Some(head) = head.get_mut(..200) else {
                break;
            };
            head[0] |= 1;
            for field in (44..200).step_by(4) {
                let small = [rng.below(4) as u8, 0, 0, 0];
                if rng.one_in(3) {
                    head[field..field + 4].copy_from_slice(&small);
                }
            }
        }
        fuzz::fuzz(&data);
    });
    assert_eq!(failed, None);
}

// ---- The writer ----

#[test]
fn nothing_behind_a_gap_is_confirmed() {
    let disk = SimDisk::new(3);
    let mut log = Stepped::start(&disk, SMALL, None).unwrap();
    assert_eq!(log.write(1, 1, 1, 0, b"1"), Outcome::SafeTo(1));
    assert_eq!(log.write(1, 1, 2, 0, b"2"), Outcome::SafeTo(2));
    // 3 is a change that has no record.
    assert_eq!(log.write(1, 1, 4, 0, b"4"), Outcome::Refused(Why::Gap));
    assert_eq!(
        log.log.want(volume(1), 1, 3),
        Some(Outcome::Refused(Why::Gap))
    );
    assert_eq!(log.log.want(volume(1), 1, 2), Some(Outcome::SafeTo(2)));
    log.log.committed(volume(1), 1, 3);
    assert_eq!(
        log.write(1, 1, 5, 3, b"5"),
        Outcome::Refused(Why::Gap),
        "4 is missing"
    );
    log.log.committed(volume(1), 1, 4);
    assert_eq!(log.write(1, 1, 5, 4, b"5"), Outcome::SafeTo(5));
    log.log.committed(volume(1), 1, 5);
    assert_eq!(log.log.status().volumes, 0);
    // The log has forgotten the volume, and the gap is noticed all the same.
    assert_eq!(log.write(1, 1, 7, 5, b"7"), Outcome::Refused(Why::Gap));
    // The caller knows first that the bucket has it.
    assert_eq!(log.write(1, 1, 8, 7, b"8"), Outcome::SafeTo(8));
    assert_eq!(log.write(1, 1, 10, 9, b"10"), Outcome::SafeTo(10));
    let beat = log.beat();
    drop(log);
    let log = Stepped::start(&disk, SMALL, beat).unwrap();
    let id = log.log.id();
    assert_eq!(log.records(1, id, 1, 10), [(10, b"10".to_vec())]);
    assert_eq!(
        log.records(1, id, 1, 8),
        [(8, b"8".to_vec())],
        "stops at the gap"
    );
    assert_eq!(log.records(1, id, 1, 9), []);
}

#[test]
fn a_new_epoch_ends_the_old_one() {
    let disk = SimDisk::new(3);
    let mut log = Stepped::start(&disk, SMALL, None).unwrap();
    assert_eq!(log.write(1, 3, 1, 0, b"old"), Outcome::SafeTo(1));
    log.log
        .append(volume(1), 3, 2, 0, b"never written", b"")
        .unwrap();
    assert_eq!(log.log.want(volume(1), 3, 2), None);
    log.log.append(volume(1), 5, 1, 0, b"new", b"").unwrap();
    assert_eq!(
        log.log.append(volume(1), 3, 3, 0, b"", b""),
        Err(Why::OldEpoch)
    );
    assert_eq!(
        log.log.want(volume(1), 3, 2),
        Some(Outcome::Refused(Why::OldEpoch))
    );
    assert_eq!(log.log.want(volume(1), 5, 1), None);
    log.writer.work();
    assert_eq!(
        log.heard.take(),
        [
            (volume(1), 3, Outcome::Refused(Why::OldEpoch)),
            (volume(1), 5, Outcome::SafeTo(1))
        ]
    );
    // Both epochs stay until a commit of the new one.
    let (id, beat) = (log.log.id(), log.beat());
    let mut log = {
        drop(log);
        Stepped::start(&disk, SMALL, beat).unwrap()
    };
    assert_eq!(log.records(1, id, 3, 1), [(1, b"old".to_vec())]);
    assert_eq!(log.records(1, id, 5, 1), [(1, b"new".to_vec())]);
    assert_eq!(
        log.log.append(volume(1), 5, 2, 0, b"", b""),
        Err(Why::OldEpoch),
        "another process"
    );
    assert_eq!(log.write(1, 6, 1, 0, b"newest"), Outcome::SafeTo(1));
    log.log.committed(volume(1), 5, 1);
    let covered = log.log.read(volume(1), id, 5, 1, &mut |_, _| true);
    assert!(matches!(covered, Err(ReadError::Released)), "{covered:?}");
    assert_eq!(
        log.write(2, 1, 1, 0, b"takes the note along"),
        Outcome::SafeTo(1)
    );
    let beat = log.beat();
    drop(log);
    let log = Stepped::start(&disk, SMALL, beat).unwrap();
    assert_eq!(log.found.volumes.len(), 2);
    assert_eq!(
        (log.found.volumes[0].epoch, log.found.volumes[0].last_seq),
        (6, 1)
    );
}

#[test]
fn after_a_failure_nothing_is_written() {
    // The calls of a frame are its write and its sync.
    for (at, what) in [(0, "write"), (1, "sync")] {
        let disk = SimDisk::new(3);
        let mut log = Stepped::start(&disk, SMALL, None).unwrap();
        assert_eq!(log.write(9, 1, 1, 0, b"before"), Outcome::SafeTo(1));
        for v in 1..=3 {
            log.log.append(volume(v), 1, 1, 0, b"x", b"").unwrap();
            assert_eq!(log.log.want(volume(v), 1, 1), None);
        }
        disk.trouble(at, Trouble::Fails);
        log.writer.step();
        let mut heard = log.heard.take();
        heard.sort_by_key(|(v, _, _)| *v);
        let refused = Outcome::Refused(Why::GivenUp);
        assert_eq!(heard, [1, 2, 3].map(|v| (volume(v), 1, refused)), "{what}");
        let writes = disk.writes();
        assert_eq!(
            log.log.append(volume(1), 1, 2, 0, b"x", b""),
            Err(Why::GivenUp)
        );
        assert_eq!(
            log.log.append(volume(5), 1, 1, 0, b"x", b""),
            Err(Why::GivenUp)
        );
        assert_eq!(log.log.want(volume(1), 1, 1), Some(refused));
        log.writer.work();
        assert_eq!(disk.writes(), writes, "{what}");
        let status = log.log.status();
        assert!(status.not_used.unwrap().contains("failed"), "{what}");
        assert_eq!((status.bytes_waiting, status.volumes), (0, 0));
        assert!(log.close().is_err(), "the log is not closed cleanly");
    }
}

#[test]
fn a_full_log_goes_on_when_the_bucket_has_caught_up() {
    let disk = SimDisk::new(3);
    let mut log = Stepped::start(&disk, SMALL, None).unwrap();
    let mut seq = 0;
    let full = loop {
        seq += 1;
        match log.write(1, 1, seq, 0, &[1; 3000]) {
            Outcome::SafeTo(n) => assert_eq!(n, seq),
            other => break other,
        }
    };
    assert_eq!(full, Outcome::Refused(Why::Full));
    assert_eq!(seq, 4 * SMALL.files as u64 + 1);
    assert_eq!(log.log.status().segments, SMALL.files);
    assert!(log.log.status().not_used.unwrap().contains("full size"));
    // The record waits in memory. Another volume is refused at once.
    assert_eq!(log.write(2, 1, 1, 0, b"x"), Outcome::Refused(Why::Full));
    log.log.committed(volume(1), 1, 4);
    assert_eq!(log.log.want(volume(1), 1, seq), None);
    log.writer.work();
    assert_eq!(log.heard.take(), [(volume(1), 1, Outcome::SafeTo(seq))]);
    // One file more was needed to say that another one is free.
    assert!(log.log.status().segments <= SMALL.files + 1);
    assert_eq!(log.log.status().not_used, None);
    // Everything that is in memory counts.
    let mut waiting = 0;
    let why = loop {
        waiting += 1;
        if let Err(why) = log
            .log
            .append(volume(100 + waiting), 1, 1, 0, &[1; 2900], b"")
        {
            break why;
        }
    };
    assert_eq!(why, Why::Full);
    assert!(log.log.status().bytes_waiting <= SMALL.waiting);
    assert_eq!(
        log.log.append(volume(3), 1, 1, 0, &[1; 5000], b""),
        Err(Why::TooLarge)
    );
    log.log.committed(volume(1), 1, seq);
    (1..waiting).for_each(|v| log.log.committed(volume(100 + v), 1, 1));
    log.log.committed(volume(2), 1, 1);
    log.writer.work();
    assert_eq!(
        (log.log.status().bytes_waiting, log.log.status().volumes),
        (0, 0)
    );
    assert_eq!(log.write(2, 1, 2, 1, b"x"), Outcome::SafeTo(2));
    assert_eq!(log.log.status().segments, SMALL.keep, "the log shrinks");
}

#[test]
fn a_full_disk_is_tried_again() {
    // There is space for a first segment, or not even for the file `id`.
    for first in [1, 2] {
        let disk = SimDisk::new(3);
        let mut log = Stepped::start(&disk, SMALL, None).unwrap();
        let mut seq = 1;
        if first == 2 {
            assert_eq!(log.write(1, 1, seq, 0, &[1; 3000]), Outcome::SafeTo(seq));
            seq += 1;
        }
        disk.set_full(true);
        while log.write(1, 1, seq, 0, &[1; 3000]) == Outcome::SafeTo(seq) {
            seq += 1;
        }
        let why = log.log.status().not_used.unwrap();
        assert!(why.contains("no space"), "{why}");
        assert_eq!(log.log.sync_running(), None, "the disk has answered");
        let calls = disk.calls();
        assert_eq!(
            log.log.want(volume(1), 1, seq),
            Some(Outcome::Refused(Why::Full))
        );
        assert_eq!(disk.calls(), calls, "not for each one who asks");
        disk.set_full(false);
        disk.pass(Duration::from_secs(1));
        assert_eq!(log.log.want(volume(1), 1, seq), None);
        log.writer.work();
        assert_eq!(log.heard.take(), [(volume(1), 1, Outcome::SafeTo(seq))]);
    }
}

#[test]
fn a_clean_end_needs_no_replay() {
    let disk = SimDisk::new(3);
    let mut log = Stepped::start(&disk, SMALL, None).unwrap();
    let id = log.log.id();
    for seq in 1..=6 {
        assert_eq!(log.write(1, 1, seq, 0, &[1; 3000]), Outcome::SafeTo(seq));
    }
    log.log.committed(volume(1), 1, 6);
    let beat = log.beat();
    log.close().unwrap();
    let closed = disk.copy();
    disk.power_cut();
    let mut log = Stepped::start(&disk, SMALL, beat).unwrap();
    assert_eq!(log.found.verdict, Verdict::Whole);
    assert_eq!(log.found.volumes, [], "although no note was written");
    assert_eq!((log.log.id(), log.log.synced()), (id, beat.unwrap().synced));
    // Used again, and not closed: now there is something to replay.
    assert_eq!(log.write(1, 2, 1, 0, b"x"), Outcome::SafeTo(1));
    let later = log.beat();
    drop(log);
    let log = Stepped::start(&disk, SMALL, later).unwrap();
    assert_eq!(
        (log.found.verdict, log.found.volumes.len()),
        (Verdict::Whole, 1)
    );
    drop(log.log);
    // The session is gone: a new ID costs nothing, since nothing was left.
    disk.put_back(&closed);
    let log = Stepped::start(&disk, SMALL, None).unwrap();
    assert_eq!(
        (&log.found.verdict, log.found.volumes.len()),
        (&Verdict::New, 0)
    );
    assert_ne!(log.log.id(), id);
    // The copy of the clean state is older than the last beat.
    disk.put_back(&closed);
    let verdict = Stepped::start(&disk, SMALL, later).unwrap().found.verdict;
    assert!(matches!(verdict, Verdict::OldCopy { .. }), "{verdict:?}");
    // With a record that is not in the bucket the end is not a clean one.
    let disk = SimDisk::new(3);
    let mut log = Stepped::start(&disk, SMALL, None).unwrap();
    assert_eq!(log.write(1, 1, 1, 0, b"x"), Outcome::SafeTo(1));
    let beat = log.beat();
    log.close().unwrap();
    assert_eq!(
        Stepped::start(&disk, SMALL, beat)
            .unwrap()
            .found
            .volumes
            .len(),
        1
    );
}

// ---- Cost ----

/// Each of `small` volumes has one client that makes changes of 200 bytes, one
/// after the other, and `large` ones write 1 MiB each time. Returns the frames,
/// the bytes for each, and how many frames a small change waited at most.
fn closed_loop(small: u32, large: u32, frames: u64) -> (u64, u64, u64) {
    let disk = SimDisk::new(3);
    let mut log = Stepped::start(&disk, Sizes::real(1 << 30), None).unwrap();
    let id = |n: u32| {
        let mut v = [0; 16];
        v[..4].copy_from_slice(&n.to_le_bytes());
        v
    };
    let change = |log: &Stepped, n: u32, seq: u64| {
        let record = vec![1; if n < small { 200 } else { 1 << 20 }];
        log.log
            .append(id(n), 1, seq, seq - 1, &record, b"")
            .unwrap();
        assert_eq!(log.log.want(id(n), 1, seq), None);
    };
    let mut since = vec![0; (small + large) as usize];
    (0..small + large).for_each(|n| change(&log, n, 1));
    let mut longest = 0;
    let start = (log.log.core.disk.now(), log.log.status());
    while log.log.status().frames < frames {
        log.writer.step();
        let frame = log.log.status().frames;
        for (v, _, what) in log.heard.take() {
            let n = u32::from_le_bytes(v[..4].try_into().unwrap());
            let Outcome::SafeTo(seq) = what else {
                panic!("{what:?}")
            };
            if n < small {
                longest = longest.max(frame - since[n as usize]);
            }
            since[n as usize] = frame;
            log.log.committed(v, 1, seq);
            change(&log, n, seq + 1);
        }
    }
    let (end, status) = (log.log.core.disk.now(), log.log.status());
    let took = (end - start.0).as_millis() as u64;
    let written = status.bytes_written - start.1.bytes_written;
    println!("{small} small and {large} large: {frames} frames in {took} ms, {written} bytes");
    (took, written / frames, longest)
}

#[test]
fn many_volumes_need_no_more_syncs_than_few() {
    let (few, few_bytes, _) = closed_loop(25, 0, 200);
    let (many, many_bytes, _) = closed_loop(2500, 0, 200);
    assert!(
        many.abs_diff(few) * 10 < few,
        "{few} ms for 200 frames, {many} ms"
    );
    assert!(
        few_bytes <= 8 << 10 && many_bytes < 2500 * 300,
        "{few_bytes} {many_bytes}"
    );
    // A large change does not hold up the small ones, nor do six.
    for large in [1, 6] {
        let (_, _, longest) = closed_loop(25, large, 100);
        assert!(
            longest <= 2,
            "{large}: a small change waited for {longest} frames"
        );
    }
}

#[test]
fn volumes_at_rest_cost_nothing() {
    let disk = SimDisk::new(3);
    let mut log = Stepped::start(&disk, Sizes::real(1 << 30), None).unwrap();
    assert!(std::mem::size_of::<state::Volume>() <= 200);
    let id = |n: u32| {
        let mut v = [0; 16];
        v[..4].copy_from_slice(&n.to_le_bytes());
        v
    };
    const VOLUMES: u32 = 250_000;
    for n in 0..VOLUMES {
        log.log.append(id(n), 1, 1, 0, &[1; 100], b"").unwrap();
        assert_eq!(log.log.want(id(n), 1, 1), None);
    }
    log.writer.work();
    assert_eq!(log.heard.take().len(), VOLUMES as usize);
    assert_eq!(log.log.status().volumes, VOLUMES as usize);
    assert!(log.log.status().frames < 10, "{:?}", log.log.status());
    for n in 0..VOLUMES {
        log.log.committed(id(n), 1, 1);
    }
    {
        let st = log.log.core.state();
        assert_eq!(
            (st.volumes.len(), st.need.len(), st.queue.len(), st.waiting),
            (0, 0, 0, 0)
        );
        assert!(st.volumes.capacity() <= 2048, "{}", st.volumes.capacity());
        assert_eq!(st.notes.len(), VOLUMES as usize);
    }
    // The notes go along with the next frames, and without them no frame is made.
    let syncs = disk.syncs();
    log.writer.work();
    assert_eq!(disk.syncs(), syncs);
    for seq in 1..=8 {
        log.log.append(id(0), 2, seq, 0, b"x", b"").unwrap();
        assert_eq!(log.log.want(id(0), 2, seq), None);
        log.writer.work();
    }
    assert_eq!(log.log.core.state().notes.len(), 0);
}

// ---- With threads and with a real disk ----

/// Hears for each volume how far it is safe. 0: the log has refused it.
#[derive(Default)]
struct Waiters(Mutex<BTreeMap<VolumeId, u64>>, std::sync::Condvar);

impl LogNotify for Waiters {
    fn logged(&self, volume: VolumeId, _: u64, what: Outcome) {
        let safe = if let Outcome::SafeTo(seq) = what {
            seq
        } else {
            0
        };
        self.0.lock().unwrap().insert(volume, safe);
        self.1.notify_all();
    }
}

/// `threads` clients of a volume each, and a commit after every third change
/// if there are any. Returns the log. With commits no client gets more than a
/// few changes ahead: one that stands still keeps the oldest segment, and the
/// log then rightly refuses the others once it has its full size.
fn with_threads(dir: LogDir, threads: u8, changes: u64, commits: bool) -> LocalLog {
    let waiters = Arc::new(Waiters::default());
    let (log, found) = dir.recover(None, waiters.clone()).unwrap();
    assert_eq!(found.verdict, Verdict::New);
    let done: Vec<AtomicU64> = (0..threads).map(|_| AtomicU64::new(0)).collect();
    std::thread::scope(|s| {
        for v in 0..threads {
            let (log, waiters, done) = (&log, &waiters, &done);
            s.spawn(move || {
                let mut stored = 0;
                for seq in 1..=changes {
                    log.append(volume(v), 1, seq, stored, &[v; 300], b"")
                        .unwrap();
                    match log.want(volume(v), 1, seq) {
                        Some(known) => assert_eq!(known, Outcome::SafeTo(seq)),
                        None => {
                            let safe = waiters.0.lock().unwrap();
                            let late = |safe: &mut BTreeMap<VolumeId, u64>| {
                                safe.get(&volume(v))
                                    .is_none_or(|safe| (1..seq).contains(safe))
                            };
                            let safe = waiters.1.wait_while(safe, late).unwrap();
                            assert_ne!(safe[&volume(v)], 0, "{:?}", log.status());
                        }
                    }
                    if commits && seq % 3 == 0 {
                        stored = seq - 1;
                        log.committed(volume(v), 1, stored);
                        done[v as usize].store(seq, SeqCst);
                        let begin = std::time::Instant::now();
                        while done.iter().any(|d| d.load(SeqCst) + 3 < seq) {
                            assert!(begin.elapsed().as_secs() < 60, "a client is stuck");
                            std::thread::sleep(std::time::Duration::from_millis(1));
                        }
                    }
                }
            });
        }
    });
    log
}

/// Many threads and little space, so that segments are used again.
#[test]
fn many_threads_share_the_log() {
    let disk = SimDisk::new(3);
    let sizes = Sizes {
        waiting: 1 << 20,
        files: 64,
        ..SMALL
    };
    let dir = LogDir::with_sizes(Arc::new(disk.clone()), sizes).unwrap();
    let log = with_threads(dir, 16, 600, true);
    let last = Some(log.end_for_test());
    assert!(log.synced().segno > 20, "{:?}", log.status());
    drop(log);
    disk.power_cut();
    let log = Stepped::start(&disk, sizes, last).unwrap();
    assert_eq!(log.found.verdict, Verdict::Whole);
    assert_eq!(log.found.volumes.len(), 16);
    assert!(log.found.volumes.iter().all(|f| f.last_seq == 600));
}

/// Tests of a whole server wait for it, and then look what was confirmed.
#[test]
fn a_log_says_when_it_rests() {
    let rests = |log: &LocalLog| {
        let begin = std::time::Instant::now();
        while !log.rests() {
            assert!(begin.elapsed().as_secs() < 60, "{:?}", log.status());
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    let asks = |log: &LocalLog, seq| {
        log.append(volume(1), 1, seq, 0, b"x", b"").unwrap();
        log.want(volume(1), 1, seq)
    };
    let disk = SimDisk::new(3);
    let dir = LogDir::with_sizes(Arc::new(disk.clone()), SMALL).unwrap();
    let heard = Arc::new(Heard::default());
    let (log, _) = dir.recover(None, heard.clone()).unwrap();
    rests(&log);
    // The disk has the change, but the answer hangs.
    let told = heard.0.lock().unwrap();
    let before = log.synced();
    assert_eq!(asks(&log, 1), None);
    while log.synced() == before {
        assert!(!log.rests());
        std::thread::yield_now();
    }
    assert!(!log.rests());
    drop(told);
    rests(&log);
    assert_eq!(heard.take(), [(volume(1), 1, Outcome::SafeTo(1))]);
    // There is no space, and then there is some.
    disk.set_full(true);
    let mut seq = 2;
    while asks(&log, seq).is_none() {
        rests(&log);
        let last = heard.take().pop().expect("an answer").2;
        if last == Outcome::Refused(Why::Full) {
            break;
        }
        assert_eq!(last, Outcome::SafeTo(seq));
        seq += 1;
    }
    disk.set_full(false);
    disk.pass(Duration::from_secs(1));
    assert_eq!(log.want(volume(1), 1, seq), None);
    rests(&log);
    assert_eq!(heard.take(), [(volume(1), 1, Outcome::SafeTo(seq))]);
    // It gives up.
    disk.trouble(0, Trouble::Fails);
    assert_eq!(asks(&log, seq + 1), None);
    rests(&log);
    let refused = Outcome::Refused(Why::GivenUp);
    assert_eq!(heard.take(), [(volume(1), 1, refused)]);
    // Its writer has ended.
    assert!(log.close().is_err());
    assert!(log.rests());
}

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(name: &str) -> TempDir {
        let dir = std::env::temp_dir().join(format!("churnfs-log-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// On the disk of this machine, wherever its directory for temporary files is.
fn options() -> LogOptions {
    LogOptions {
        size: 256 << 20,
        may_vanish: true,
    }
}

/// For a test that starts a process, until that runs its own program, and for one
/// that needs a lock to be free as soon as the log is gone: before its own program
/// the process has a copy of every open file, and keeps a lock.
fn no_other_starts() -> std::sync::MutexGuard<'static, ()> {
    static STARTS: Mutex<()> = Mutex::new(());
    STARTS.lock().unwrap_or_else(|e| e.into_inner())
}

#[test]
fn the_log_on_a_real_disk() {
    use std::os::unix::fs::PermissionsExt;
    let _alone = no_other_starts();
    let dir = TempDir::new("real");
    let log = with_threads(LogDir::lock(&dir.0, &options()).unwrap(), 8, 20, false);
    let status = log.status();
    assert!(status.frames <= 160, "{status:?}");
    let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&dir.0), 0o700);
    for entry in std::fs::read_dir(&dir.0).unwrap() {
        assert_eq!(mode(&entry.unwrap().path()), 0o600);
    }
    let last = Some(log.end_for_test());
    drop(log);

    let dir_locked = LogDir::lock(&dir.0, &options()).unwrap();
    assert_eq!(dir_locked.identity().log, last.unwrap().log);
    assert!(
        dir_locked.identity().boot.len() >= 32,
        "{:?}",
        dir_locked.identity()
    );
    let (log, found) = dir_locked
        .recover(last, Arc::new(Heard::default()))
        .unwrap();
    assert_eq!((found.verdict, found.volumes.len()), (Verdict::Whole, 8));
    for f in &found.volumes {
        assert_eq!((f.first_seq, f.last_seq), (1, 20));
        let right = &mut |_, r: &[u8]| r == vec![f.volume[0]; 300];
        assert_eq!(log.read(f.volume, f.log, 1, 1, right).unwrap(), Some(20));
        // Nobody needs them any more, or a commit of the next epoch has them.
        match f.volume[0] % 2 {
            0 => log.release(f.volume),
            _ => log.committed(f.volume, 2, 0),
        }
        // Whoever comes too late is told so, and does not take it for an empty log.
        let late = log.read(f.volume, f.log, 1, 1, &mut |_, _| panic!("a record"));
        assert!(matches!(late, Err(ReadError::Released)), "{late:?}");
    }
    log.close().unwrap();
    assert_eq!(log.append(volume(1), 9, 1, 0, b"", b""), Err(Why::GivenUp));
}

/// Started again as another process by the tests below.
#[test]
#[ignore = "helper of the tests of the lock"]
fn another_process() {
    let Ok(dir) = std::env::var("CHURNFS_LOG_DIR") else {
        return;
    };
    match LogDir::lock(Path::new(&dir), &options()) {
        Ok(_held) => {
            println!("has the lock");
            std::thread::sleep(Duration::from_secs(60));
        }
        Err(e) => println!("refused: {e:?}"),
    }
}

/// Starts it, and returns it with its first answer.
fn start_process(dir: &Path) -> (std::process::Child, String) {
    use std::io::BufRead;
    let _alone = no_other_starts();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "local_log::tests::another_process",
            "--ignored",
            "--nocapture",
        ])
        .env("CHURNFS_LOG_DIR", dir)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let out = std::io::BufReader::new(child.stdout.take().unwrap());
    let said = |l: &String| l.contains("has the lock") || l.contains("refused");
    let answer = out
        .lines()
        .map_while(Result::ok)
        .find(said)
        .expect("an answer");
    (child, answer)
}

#[test]
fn only_one_process_has_the_log() {
    let dir = TempDir::new("lock");
    let held = LogDir::lock(&dir.0, &options()).unwrap();
    let locked = || matches!(LogDir::lock(&dir.0, &options()), Err(OpenError::Locked));
    assert!(locked(), "the same process");
    let (mut child, answer) = start_process(&dir.0);
    assert!(answer.contains("Locked"), "{answer}");
    child.wait().unwrap();
    // Nor if somebody has removed the file, or put another one there.
    std::fs::remove_file(dir.0.join("lock")).unwrap();
    assert!(locked());
    std::fs::write(dir.0.join("lock"), b"").unwrap();
    assert!(locked());

    // A program that is started meanwhile does not keep the lock.
    let alone = no_other_starts();
    let mut program = std::process::Command::new("sleep")
        .arg("60")
        .spawn()
        .unwrap();
    drop(held);
    // It had a copy for a moment, between its making and its own program.
    let again = (0..100).find_map(|_| {
        std::thread::sleep(Duration::from_millis(50));
        LogDir::lock(&dir.0, &options()).ok()
    });
    let runs = program.try_wait().unwrap().is_none();
    program.kill().unwrap();
    program.wait().unwrap();
    drop(alone);
    assert!(runs && again.is_some());
    drop(again);

    // The lock ends with the process that holds it, however that ends.
    let (mut child, answer) = start_process(&dir.0);
    assert!(answer.contains("has the lock"), "{answer}");
    assert!(locked());
    child.kill().unwrap();
    child.wait().unwrap();
    LogDir::lock(&dir.0, &options()).unwrap();
}

/// The lock is held until the last thread that could write is gone.
#[test]
fn the_lock_outlives_the_writer() {
    let _alone = no_other_starts();
    let dir = TempDir::new("drop");
    for _ in 0..5 {
        let log = LogDir::lock(&dir.0, &options()).unwrap();
        let (log, _) = log.recover(None, Arc::new(Heard::default())).unwrap();
        log.append(volume(1), 1, 1, 0, b"x", b"").unwrap();
        let _ = log.want(volume(1), 1, 1);
        drop(log);
    }
}

/// Prints how long a sync takes: `cargo test --release -p churnfs-object --lib
/// time_of_a_sync -- --ignored --nocapture`.
#[test]
#[ignore = "measures the disk"]
fn time_of_a_sync() {
    let dir = TempDir::new("time");
    let _held = LogDir::lock(
        &dir.0,
        &LogOptions {
            may_vanish: false,
            ..options()
        },
    )
    .unwrap();
    let file = std::fs::File::create_new(dir.0.join("log-time")).unwrap();
    use std::os::unix::fs::FileExt;
    file.write_all_at(&vec![0; 64 << 20], 0).unwrap();
    file.sync_data().unwrap();
    for (size, times) in [(4 << 10, 200), (64 << 10, 200), (8 << 20, 20)] {
        let data = vec![1; size];
        let mut took: Vec<Duration> = (0..times)
            .map(|i| {
                let start = std::time::Instant::now();
                file.write_all_at(&data, (i % 8 * size) as u64).unwrap();
                file.sync_data().unwrap();
                start.elapsed()
            })
            .collect();
        took.sort();
        println!(
            "{size} bytes: median {:?}, 90% {:?}",
            took[times / 2],
            took[times * 9 / 10]
        );
    }
}

/// Prints how long a start takes with 800 MiB of log, without the time of a disk:
/// `cargo test --release -p churnfs-object --lib time_of_a_start -- --ignored
/// --nocapture`.
#[test]
#[ignore = "measures the processor, and needs 3 GiB of memory"]
fn time_of_a_start() {
    // Small records, and ones as a client that writes at full speed makes them.
    for (volumes, records, size) in [(2500, 2, 200), (8, 16, 64 << 10)] {
        let disk = SimDisk::new(3);
        let sizes = Sizes::real(1 << 30);
        let mut log = Stepped::start(&disk, sizes, None).unwrap();
        let record = vec![1; size];
        let id = |n: u32| {
            let mut v = [0; 16];
            v[..4].copy_from_slice(&n.to_le_bytes());
            v
        };
        let mut seq = 0;
        while log.log.status().bytes_written < 800 << 20 {
            for _ in 0..records {
                seq += 1;
                for n in 0..volumes {
                    log.log.append(id(n), 1, seq, 0, &record, b"").unwrap();
                }
            }
            for n in 0..volumes {
                let _ = log.log.want(id(n), 1, seq);
            }
            log.writer.work();
        }
        let (beat, status) = (log.beat(), log.log.status());
        drop(log);
        let start = std::time::Instant::now();
        let log = Stepped::start(&disk, sizes, beat).unwrap();
        let took = start.elapsed();
        assert_eq!(log.found.verdict, Verdict::Whole);
        assert_eq!(log.found.volumes.len(), volumes as usize);
        let st = log.log.core.state();
        let spans: usize = st.volumes.values().map(|v| v.spans.len()).sum();
        println!(
            "{} bytes in {} frames: {took:?}, {spans} groups of {} bytes each",
            status.bytes_written,
            status.frames,
            std::mem::size_of::<state::Span>(),
        );
    }
}

/// A directory in memory is refused, unless the caller knows better.
#[cfg(target_os = "linux")]
#[test]
fn a_disk_in_memory_is_refused() {
    let dir = TempDir(format!("/dev/shm/churnfs-log-{}", std::process::id()).into());
    match LogDir::lock(&dir.0, &LogOptions::default()) {
        Err(OpenError::NoDiskThatLasts(why)) => assert!(why.contains("tmpfs"), "{why}"),
        other => panic!("{:?}", other.err()),
    }
    drop(LogDir::lock(&dir.0, &options()).unwrap());
}
