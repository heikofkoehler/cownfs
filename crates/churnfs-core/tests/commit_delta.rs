//! A commit of an object volume hands over what changed in the space map,
//! all of it and once. The faults of a store are in
//! churnfs-object/tests/commit_delta.rs.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use churnfs_core::block::BlockDevice;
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
    fn committed_live(&self, visit: &mut dyn FnMut(u64, &[u64; 8])) -> io::Result<Option<u64>> {
        let live = self.log.live.lock().unwrap();
        live.iter().for_each(|(&s, l)| visit(s, l));
        Ok(self.log.last_generation())
    }
}

/// Keeps the commits, and the live blocks that they add up to: the table of
/// the volume, in memory.
#[derive(Default)]
struct Log {
    commits: Mutex<Vec<VolumeCommit>>,
    live: Mutex<Live>,
    refuse_seal: AtomicBool,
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
        meta.deferred_free[1].extend(deferred);
        let next = last.totals.next_block;
        let space = BumpSpace::restore(SEG, SIZE, next, log.blocks()).unwrap();
        VolumeState { meta, space }
    };
    // A block that is listed twice would be released twice.
    let twice = last.meta.deferred_free[0][0];
    let r = Fs::open_volume(disk.clone(), Some(log.clone()), &state(Some(twice)));
    assert!(matches!(r, Err(FsError::Store(_))));

    let mut fs = Fs::open_volume(disk, Some(log.clone()), &state(None)).unwrap();
    fs.check().unwrap();
    fs.write(f, 0, b"x").unwrap();
    // It has the deferred frees of the last owner too.
    commit(&mut fs, &log);
    let freed: u64 = log.last().delta.freed.iter().map(|r| r.end - r.start).sum();
    let deferred = last.meta.deferred_free.iter().flatten().count();
    assert_eq!(freed, deferred as u64);
    fs.check().unwrap();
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
