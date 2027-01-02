//! A commit of an object volume hands over what changed in the space map,
//! all of it and once. The faults of a store are in
//! churnfs-object/tests/commit_delta.rs.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use churnfs_core::block::{BlockDevice, Committed};
use churnfs_core::engine::{FaultPoint, Fs, FsError, ROOT_INO};
use churnfs_core::space::{BumpSpace, SpaceDelta};
use churnfs_core::volume::{SinkError, VolumeCommit, VolumeSink, VolumeState};
use churnfs_core::{Block, BLOCK_SIZE};

const SEG: u64 = 512;
const SIZE: u64 = 1 << 40;

/// Bits of the live blocks of every segment.
type Live = BTreeMap<u64, [u64; 8]>;

#[derive(Default)]
struct Disk {
    blocks: Mutex<HashMap<u64, Block>>,
    log: Arc<Log>,
}

impl BlockDevice for Disk {
    fn block_count(&self) -> u64 {
        1 << 50
    }
    fn read_block(&self, n: u64, buf: &mut Block) -> io::Result<()> {
        let blocks = self.blocks.lock().unwrap();
        *buf = blocks.get(&n).copied().unwrap_or([0; BLOCK_SIZE]);
        Ok(())
    }
    fn write_block(&self, n: u64, buf: &Block) -> io::Result<()> {
        self.blocks.lock().unwrap().insert(n, *buf);
        Ok(())
    }
    fn sync(&self) -> io::Result<()> {
        Ok(())
    }
    fn committed_live(
        &self,
        visit: &mut dyn FnMut(u64, &[u64; 8]),
    ) -> io::Result<Option<Committed>> {
        let live = self.log.live.lock().unwrap();
        live.iter().for_each(|(&s, l)| visit(s, l));
        Ok(self.log.last_generation().map(|generation| Committed {
            generation,
            ..Committed::default()
        }))
    }
}

/// Keeps the commits, and the live blocks that they add up to: the table of
/// the volume, in memory.
#[derive(Default)]
struct Log {
    commits: Mutex<Vec<VolumeCommit>>,
    live: Mutex<Live>,
    refuse_seal: AtomicBool,
    /// If not 0: in how many pieces a commit may free blocks. The engine frees
    /// in more than the commit before had as freed in any case.
    room: AtomicUsize,
}

impl VolumeSink for Log {
    fn seal_below(&self, boundary: u64) -> io::Result<()> {
        assert_eq!(boundary % SEG, 0);
        match self.refuse_seal.swap(false, SeqCst) {
            true => Err(io::Error::other("no seal")),
            false => Ok(()),
        }
    }

    fn commit(&self, c: &VolumeCommit) -> Result<(), SinkError> {
        let mut live = self.live.lock().unwrap();
        for a in &c.delta.added {
            let blocks = first(a.held as u64);
            assert!(live.insert(a.segno, blocks).is_none(), "{a:?} twice");
        }
        for b in c.delta.freed.iter().cloned().flatten() {
            let word = &mut live.get_mut(&(b / SEG)).unwrap()[(b % SEG / 64) as usize];
            assert!(*word >> (b % 64) & 1 == 1, "{b} is freed twice");
            *word ^= 1 << (b % 64);
        }
        live.retain(|_, l| *l != [0; 8]);
        self.commits.lock().unwrap().push(c.clone());
        Ok(())
    }

    fn wants_commit(&self, deferred_pending: bool) -> bool {
        deferred_pending && self.room.load(SeqCst) > 0
    }

    fn room(&self, _: usize) -> usize {
        match self.room.load(SeqCst) {
            0 => 28_672,
            n => n,
        }
    }
}

impl Log {
    fn last(&self) -> VolumeCommit {
        self.commits.lock().unwrap().last().unwrap().clone()
    }

    fn last_generation(&self) -> Option<u64> {
        let commits = self.commits.lock().unwrap();
        commits.last().map(|c| c.meta.generation)
    }

    fn blocks(&self) -> u64 {
        let live = self.live.lock().unwrap();
        let count = |l: &[u64; 8]| l.iter().map(|w| w.count_ones() as u64).sum::<u64>();
        live.values().map(count).sum()
    }
}

/// The first `n` blocks of a segment.
fn first(n: u64) -> [u64; 8] {
    std::array::from_fn(|w| match n.saturating_sub(w as u64 * 64) {
        0 => 0,
        n => u64::MAX >> (64 - n.min(64)),
    })
}

fn volume() -> (Arc<Disk>, Arc<Log>, Fs) {
    let log = Arc::new(Log::default());
    let disk = Arc::new(Disk {
        log: log.clone(),
        ..Default::default()
    });
    let fs = Fs::format_volume(disk.clone(), log.clone(), [1; 16], SEG, SIZE).unwrap();
    (disk, log, fs)
}

/// Stage and write a commit. At every point the blocks in use are those of
/// all commits, plus what the allocator has not handed over.
fn commit(fs: &mut Fs, log: &Log) {
    let p = fs.prepare_sync().unwrap().unwrap();
    let space = fs.volume_space().unwrap();
    fs.check().unwrap();
    fs.write_sync(&p).unwrap();
    fs.check().unwrap();
    assert_eq!(log.blocks(), space.in_use());
    assert_eq!(log.last().totals, space.totals());
    fs.finish_sync(p).unwrap();
    fs.check().unwrap();
}

/// The size of a commit follows the change, not the volume.
#[test]
fn a_small_change_of_a_huge_volume_is_a_small_commit() {
    let (disk, log, mut fs) = volume();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(f, 0, &[1; 4 * BLOCK_SIZE]).unwrap();
    commit(&mut fs, &log);
    drop(fs);

    // As if a million segments had been written after that.
    let last = log.last();
    let from = last.totals.next_block / SEG;
    let more = (from..from + 1_000_000).map(|s| (s, first(1 + s % SEG)));
    log.live.lock().unwrap().extend(more);
    let next = (from + 1_000_000) * SEG;
    let state = VolumeState {
        meta: last.meta,
        space: BumpSpace::restore(SEG, SIZE, next, log.blocks()).unwrap(),
    };
    let mut fs = Fs::open_volume(disk, Some(log.clone()), &state).unwrap();
    for i in 0..5 {
        fs.write(f, 0, &[i; BLOCK_SIZE]).unwrap();
        fs.commit().unwrap();
        let VolumeCommit { delta, .. } = log.last();
        assert_eq!(delta.added.len(), 1, "{delta:?}");
        assert!(delta.added[0].held < 10, "{delta:?}");
        assert!(delta.freed.len() < 10, "{delta:?}");
    }
    assert!(log.live.lock().unwrap().len() > 1_000_000);
}

/// The next stage has all of it, with what came in between.
#[test]
fn a_failed_stage_keeps_the_change() {
    let (_, log, mut fs) = volume();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    for round in 0..12u8 {
        fs.write(f, 0, &vec![round; 600 * BLOCK_SIZE]).unwrap();
        match round % 4 {
            0 => log.refuse_seal.store(true, SeqCst),
            1 => fs.set_fault_point(FaultPoint::AfterFlush),
            2 => fs.set_fault_point(FaultPoint::AfterBitmap),
            _ => {}
        }
        if round % 4 < 3 {
            assert!(fs.commit_async().is_err());
            fs.write(f, 0, &[!round; BLOCK_SIZE]).unwrap();
        }
        commit(&mut fs, &log);
    }
    fs.check().unwrap();
}

/// A new owner releases what the last manifest had deferred, once.
#[test]
fn a_volume_opens_from_the_sum_of_its_commits() {
    let (disk, log, mut fs) = volume();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    for i in 0..4u8 {
        fs.write(f, 0, &vec![i; 700 * BLOCK_SIZE]).unwrap();
        commit(&mut fs, &log);
    }
    let last = log.last();
    assert!(last.meta.deferred_free.iter().all(|q| !q.is_empty()));
    drop(fs);
    let state = |deferred: Option<u64>| {
        let mut meta = last.meta.clone();
        meta.deferred_free[1].extend(deferred.map(|b| b..b + 1));
        let next = last.totals.next_block;
        let space = BumpSpace::restore(SEG, SIZE, next, log.blocks()).unwrap();
        VolumeState { meta, space }
    };
    // A block that is listed twice would be released twice.
    let twice = last.meta.deferred_free[0][0].start;
    let r = Fs::open_volume(disk.clone(), Some(log.clone()), &state(Some(twice)));
    assert!(matches!(r, Err(FsError::Store(_))));

    let mut fs = Fs::open_volume(disk, Some(log.clone()), &state(None)).unwrap();
    fs.check().unwrap();
    fs.write(f, 0, b"x").unwrap();
    // It has the deferred frees of the last owner too.
    commit(&mut fs, &log);
    let freed: u64 = log.last().delta.freed.iter().map(|r| r.end - r.start).sum();
    let deferred = last
        .meta
        .deferred_free
        .iter()
        .flatten()
        .cloned()
        .flatten()
        .count();
    assert_eq!(freed, deferred as u64);
    fs.check().unwrap();
}

/// With room for few pieces the queue grows long. Every block that is freed
/// is released once, the oldest first, and after the second commit without it;
/// also if commits fail. A new owner does not know which ones are older, and
/// need not wait: no earlier owner goes on.
#[test]
fn a_long_queue_is_released_in_order() {
    for (room, reopen) in [(1, false), (3, false), (1, true), (3, true)] {
        let (disk, log, mut fs) = volume();
        log.room.store(room, SeqCst);
        let files: Vec<u64> = (0..3)
            .map(|i| fs.create(ROOT_INO, &[b'a' + i], 0o644, 0, 0).unwrap())
            .collect();
        for name in [b"x", b"y"] {
            scattered(&mut fs, name, 150);
        }
        let mut longest = 0;
        for round in 0..90u64 {
            match round {
                15 => fs.unlink(ROOT_INO, b"x").unwrap(),
                37 => fs.unlink(ROOT_INO, b"y").unwrap(),
                _ => {}
            }
            let (f, at) = (files[(round % 3) as usize], round * 7 % 40);
            let data = vec![round as u8; (1 + round as usize % 9) * BLOCK_SIZE];
            if round < 60 {
                fs.write(f, at * BLOCK_SIZE as u64, &data).unwrap();
            }
            match round % 10 {
                3 => log.refuse_seal.store(true, SeqCst),
                6 => fs.set_fault_point(FaultPoint::AfterBitmap),
                9 if reopen => {
                    drop(fs);
                    let last = log.last();
                    let next = last.totals.next_block;
                    let space = BumpSpace::restore(SEG, SIZE, next, log.blocks()).unwrap();
                    let meta = last.meta;
                    let state = VolumeState { meta, space };
                    fs = Fs::open_volume(disk.clone(), Some(log.clone()), &state).unwrap();
                    fs.check().unwrap();
                    continue;
                }
                _ => {}
            }
            if let Some(p) = fs.prepare_sync().ok().flatten() {
                // Freed now, but the commit under way still has it.
                if round < 60 {
                    fs.write(f, at * BLOCK_SIZE as u64, &[!data[0]; BLOCK_SIZE])
                        .unwrap();
                }
                fs.write_sync(&p).unwrap();
                fs.finish_sync(p).unwrap();
            }
            fs.check().unwrap();
            longest = longest.max(fs.deferred_queue_depth().1);
        }
        for i in 0.. {
            if fs.deferred_queue_depth() == (0, 0) {
                break;
            }
            assert!(i < 2000, "the queue does not end");
            fs.commit().unwrap();
        }
        fs.commit().unwrap();
        fs.check().unwrap();
        assert!(longest > 60, "{longest}");

        // By block, the generation that had it as freed first.
        let mut since: BTreeMap<u64, u64> = BTreeMap::new();
        let mut waiting: BTreeMap<u64, u64> = BTreeMap::new();
        let (mut oldest, mut freed_last) = (0, 0);
        let pieces = |l: &[std::ops::Range<u64>]| {
            let of = |r: &std::ops::Range<u64>| (r.end - 1) / SEG - r.start / SEG + 1;
            l.iter().map(of).sum::<u64>()
        };
        for c in log.commits.lock().unwrap().iter() {
            let gen = c.meta.generation;
            let mut before: BTreeMap<u64, u64> = BTreeMap::new();
            for r in &c.delta.freed {
                for b in r.clone() {
                    let first = waiting
                        .remove(&b)
                        .expect("released once, after it was freed");
                    let wait = if reopen { 1 } else { 2 };
                    assert!(
                        first + wait <= gen,
                        "{b}: freed in {first}, released in {gen}"
                    );
                    *before.entry(first).or_default() += 1;
                }
            }
            // More than the commit before freed, or the queue could only grow.
            let (released, most) = (pieces(&c.delta.freed), (room as u64).max(freed_last + 1));
            assert!(released <= most, "{released} pieces, {most} allowed");
            freed_last = pieces(&c.meta.deferred_free[0]);
            if let Some((&first, _)) = before.first_key_value() {
                assert!(reopen || first >= oldest, "{first} after {oldest}");
                oldest = *before.last_key_value().unwrap().0;
            }
            let [newer, older] = &c.meta.deferred_free;
            for b in newer.iter().cloned().flatten() {
                assert_eq!(since.insert(b, gen), None, "{b} is freed twice");
                waiting.insert(b, gen);
            }
            let listed: u64 = newer.iter().chain(older).map(|r| r.end - r.start).sum();
            let known = |b: u64| waiting.contains_key(&b);
            assert!(older.iter().cloned().flatten().all(known));
            assert_eq!(listed, waiting.len() as u64);
        }
        assert_eq!(waiting, BTreeMap::new());
        assert!(since.len() > 300, "{}", since.len());
    }
}

/// A file whose `n` blocks are `n` pieces: between them are those of another.
fn scattered(fs: &mut Fs, name: &[u8], n: u64) -> u64 {
    let other = [name, b"-other"].concat();
    let files = [name, &other].map(|name| fs.create(ROOT_INO, name, 0o644, 0, 0).unwrap());
    for at in (0..n).map(|i| i * BLOCK_SIZE as u64) {
        for f in files {
            fs.write(f, at, &[1; BLOCK_SIZE]).unwrap();
        }
    }
    files[0]
}

/// Each commit frees blocks in far more pieces than the sink has room for.
/// The queue does not grow, and what a large deletion left in it gets less.
#[test]
fn a_steady_load_does_not_pile_up() {
    let (_, log, mut fs) = volume();
    log.room.store(1, SeqCst);
    let f = scattered(&mut fs, b"f", 200);
    scattered(&mut fs, b"g", 200);
    commit(&mut fs, &log);
    let mut waits = Vec::new();
    for round in 0..200u64 {
        for i in 0..40 {
            let at = (round * 40 + i).pow(3) % 199;
            fs.write(f, at * BLOCK_SIZE as u64, &[round as u8; BLOCK_SIZE])
                .unwrap();
        }
        if round == 20 {
            fs.unlink(ROOT_INO, b"g").unwrap();
        }
        commit(&mut fs, &log);
        waits.push(fs.deferred_queue_depth().1);
    }
    let most = |rounds: std::ops::Range<usize>| *waits[rounds].iter().max().unwrap();
    assert!(most(0..20) < 100, "{waits:?}");
    assert!((200..400).contains(&most(20..50)), "{waits:?}");
    assert!(most(190..200) < 150, "{waits:?}");
}

/// The stage finds a block that waits twice, and then hands over nothing.
#[test]
fn a_block_that_waits_twice_stops_commits() {
    let (disk, log, mut fs) = volume();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    for i in 0..4u8 {
        fs.write(f, 0, &vec![i; 700 * BLOCK_SIZE]).unwrap();
        commit(&mut fs, &log);
    }
    drop(fs);
    let last = log.last();
    let space = BumpSpace::restore(SEG, SIZE, last.totals.next_block, log.blocks()).unwrap();
    let mut meta = last.meta;
    let twice = meta.deferred_free[0][0].start;
    meta.deferred_free[0].insert(0, twice..twice + 1);
    log.room.store(1, SeqCst);
    let state = VolumeState { meta, space };
    let mut fs = Fs::open_volume(disk, Some(log.clone()), &state).unwrap();
    let n = log.commits.lock().unwrap().len();
    for i in 0..3 {
        fs.write(f, 0, &[i; BLOCK_SIZE]).unwrap();
        let changes = fs.volume_space().unwrap().changes().1;
        let e = fs.commit().unwrap_err();
        let said = format!("block {twice} was freed twice");
        assert!(matches!(&e, FsError::Corrupt(m) if *m == said), "{e}");
        let now = fs.volume_space().unwrap().changes().1;
        assert!(now.added.len() >= changes.added.len());
        assert_eq!(now.freed, changes.freed);
    }
    assert_eq!(log.commits.lock().unwrap().len(), n);
}

/// One block that is live but not recorded, and another one the other way
/// round, in the same segment: the numbers agree.
#[test]
fn a_check_compares_block_by_block() {
    let (_, log, mut fs) = volume();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    for i in 0..4u8 {
        fs.write(f, 0, &[i; 9 * BLOCK_SIZE]).unwrap();
        commit(&mut fs, &log);
    }
    let sound = log.live.lock().unwrap().clone();
    for (segno, live) in &sound {
        let mut wrong = *live;
        let (used, free) = (live[0].trailing_zeros(), (!live[0]).trailing_zeros());
        wrong[0] ^= 1 << used | 1 << free;
        log.live.lock().unwrap().insert(*segno, wrong);
        let e = format!("{:?}", fs.check().unwrap_err());
        // Found when it is freed again, or by the comparison.
        let differs = format!("block {} ", segno * SEG + used.min(free) as u64);
        assert!(e.contains(&differs), "{e}");
        log.live.lock().unwrap().insert(*segno, *live);
    }
    fs.check().unwrap();
}

/// A check during a commit is right before and after the manifest is there,
/// and if more commits end while it runs.
#[test]
fn a_check_knows_the_commit_in_flight() {
    let (_, log, mut fs) = volume();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    for i in 0..6u8 {
        fs.write(f, 0, &vec![i; 600 * BLOCK_SIZE]).unwrap();
        let p = fs.prepare_sync().unwrap().unwrap();
        // More goes on meanwhile, and joins the next commit.
        fs.write(f, i as u64 * 7 * BLOCK_SIZE as u64, &[!i; BLOCK_SIZE])
            .unwrap();
        fs.check().unwrap();
        fs.write_sync(&p).unwrap();
        fs.check().unwrap();
        fs.finish_sync(p).unwrap();
        fs.check().unwrap();
    }
    assert_ne!(
        fs.volume_space().unwrap().changes().1,
        SpaceDelta::default()
    );
    assert_eq!(log.last_generation(), Some(fs.generation()));
}
