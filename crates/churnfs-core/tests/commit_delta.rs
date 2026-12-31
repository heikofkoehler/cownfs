//! A commit of an object volume hands over what changed in the space map,
//! all of it and once. The faults of a store are in
//! churnfs-object/tests/commit_delta.rs.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use churnfs_core::block::BlockDevice;
use churnfs_core::engine::{FaultPoint, Fs, FsError, ROOT_INO};
use churnfs_core::space::BumpSpace;
use churnfs_core::volume::{SinkError, VolumeCommit, VolumeSink, VolumeState};
use churnfs_core::{Block, BLOCK_SIZE};

const SEG: u64 = 512;
const SIZE: u64 = 1 << 40;

#[derive(Default)]
struct Disk(Mutex<HashMap<u64, Block>>);

impl BlockDevice for Disk {
    fn block_count(&self) -> u64 {
        1 << 50
    }
    fn read_block(&self, n: u64, buf: &mut Block) -> io::Result<()> {
        let blocks = self.0.lock().unwrap();
        *buf = blocks.get(&n).copied().unwrap_or([0; BLOCK_SIZE]);
        Ok(())
    }
    fn write_block(&self, n: u64, buf: &Block) -> io::Result<()> {
        self.0.lock().unwrap().insert(n, *buf);
        Ok(())
    }
    fn sync(&self) -> io::Result<()> {
        Ok(())
    }
}

/// Keeps the commits, and the live counts that they add up to.
#[derive(Default)]
struct Log {
    commits: Mutex<Vec<VolumeCommit>>,
    live: Mutex<BTreeMap<u64, u32>>,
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
            assert!(live.insert(a.segno, a.held).is_none(), "{a:?} twice");
        }
        for b in c.delta.freed.iter().cloned().flatten() {
            *live.get_mut(&(b / SEG)).unwrap() -= 1;
        }
        live.retain(|_, n| *n > 0);
        self.commits.lock().unwrap().push(c.clone());
        Ok(())
    }
}

impl Log {
    fn last(&self) -> VolumeCommit {
        self.commits.lock().unwrap().last().unwrap().clone()
    }

    fn live(&self) -> Vec<(u64, u32)> {
        let live = self.live.lock().unwrap();
        live.iter().map(|(&s, &n)| (s, n)).collect()
    }
}

fn volume() -> (Arc<Disk>, Arc<Log>, Fs) {
    let (disk, log) = (Arc::new(Disk::default()), Arc::new(Log::default()));
    let fs = Fs::format_volume(disk.clone(), log.clone(), [1; 16], SEG, SIZE).unwrap();
    (disk, log, fs)
}

/// Stage and write a commit. The map in memory was the sum of all commits
/// when it was staged.
fn commit(fs: &mut Fs, log: &Log) {
    let p = fs.prepare_sync().unwrap().unwrap();
    let space = fs.volume_space().unwrap();
    fs.write_sync(&p).unwrap();
    assert_eq!(log.live(), space.seg_live());
    assert_eq!(log.last().totals, space.totals());
    fs.finish_sync(p).unwrap();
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
    let mut live = log.live();
    let first = last.totals.next_block / SEG;
    live.extend((first..first + 1_000_000).map(|s| (s, 1 + (s % SEG) as u32)));
    let next = (first + 1_000_000) * SEG;
    let state = VolumeState {
        meta: last.meta,
        space: BumpSpace::restore(SEG, SIZE, next, &live).unwrap(),
    };
    *log.live.lock().unwrap() = live.into_iter().collect();
    let mut fs = Fs::open_volume(disk, Some(log.clone()), &state).unwrap();
    for i in 0..5 {
        fs.write(f, 0, &[i; BLOCK_SIZE]).unwrap();
        fs.commit().unwrap();
        let VolumeCommit { delta, .. } = log.last();
        assert_eq!(delta.added.len(), 1, "{delta:?}");
        assert!(delta.added[0].held < 10, "{delta:?}");
        assert!(delta.freed.len() < 10, "{delta:?}");
    }
    assert!(log.live().len() > 1_000_000);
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
        let space = BumpSpace::restore(SEG, SIZE, last.totals.next_block, &log.live()).unwrap();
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
