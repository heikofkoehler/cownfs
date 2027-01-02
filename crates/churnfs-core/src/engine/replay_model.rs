//! Records and their replay, against the first run. A volume changes at random
//! with a log, and commits at random moments. Then, from the state of each
//! commit, the records that followed it are repeated, and after each one all
//! that the trees hold must be what it was the first time: names, data, every
//! attribute, inode numbers and change values.

use std::collections::{BTreeMap, HashMap};
use std::hint::black_box;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};

use super::record::{ChangeLog, LogPosition, Op, Record};
use super::tests::{fill, give_back, test_volume, with_key, CLOCK};
use super::*;
use crate::siphash::Hashes;
use crate::volume::{SinkError, VolumeCommit, VolumeSink, VolumeState, CHANGE_STEP};

const B: usize = BLOCK_SIZE;
const SEGMENT: u64 = 16;
/// Blocks of a volume that is often full.
const SMALL: u64 = 64;

/// The blocks and commits of a volume, all that there ever were. One with a
/// `base` reads what it does not have from there, as a next owner does.
#[derive(Default)]
struct Store {
    base: Option<Arc<Store>>,
    blocks: Mutex<HashMap<u64, crate::Block>>,
    commits: Mutex<Vec<VolumeCommit>>,
}

impl BlockDevice for Store {
    fn block_count(&self) -> u64 {
        u64::MAX
    }
    fn read_block(&self, n: u64, buf: &mut crate::Block) -> io::Result<()> {
        if let Some(block) = self.blocks.lock().unwrap().get(&n) {
            *buf = *block;
            return Ok(());
        }
        let base = self.base.as_ref();
        base.ok_or_else(|| io::Error::other(format!("block {n} was never written")))?
            .read_block(n, buf)
    }
    fn write_block(&self, n: u64, buf: &crate::Block) -> io::Result<()> {
        self.blocks.lock().unwrap().insert(n, *buf);
        Ok(())
    }
    fn sync(&self) -> io::Result<()> {
        Ok(())
    }
}

impl VolumeSink for Store {
    fn seal_below(&self, _: u64) -> io::Result<()> {
        Ok(())
    }
    fn commit(&self, c: &VolumeCommit) -> Result<(), SinkError> {
        self.commits.lock().unwrap().push(c.clone());
        Ok(())
    }
}

impl Store {
    fn last(&self) -> VolumeCommit {
        self.commits.lock().unwrap().last().unwrap().clone()
    }

    /// The next owner at commit `c`. `skip`: as [`Fs::open_volume`] gets it
    /// after a takeover.
    fn open(self: &Arc<Self>, c: &VolumeCommit, skip: bool) -> (Fs, Arc<Store>) {
        let t = c.totals;
        let space =
            crate::space::BumpSpace::restore(SEGMENT, t.logical_size, t.next_block, t.in_use);
        let mut state = VolumeState {
            meta: c.meta.clone(),
            space: space.unwrap(),
        };
        if skip {
            state.meta.change_counter += CHANGE_STEP;
            state.meta.next_inode += INODE_STEP;
            state.meta.next_snap += SNAP_STEP;
        }
        let own = Arc::new(Store {
            base: Some(self.clone()),
            ..Default::default()
        });
        let fs = Fs::open_volume(own.clone(), Some(own.clone()), &state).unwrap();
        (fs, own)
    }
}

/// None: a barrier.
type Entry = (u64, Option<Vec<u8>>);

#[derive(Default)]
pub(super) struct Log(Mutex<Vec<Entry>>);

impl ChangeLog for Log {
    fn record(&self, seq: u64, head: &[u8], data: &[u8]) {
        let record = [head, data].concat();
        self.0.lock().unwrap().push((seq, Some(record)));
    }
    fn barrier(&self, seq: u64) {
        self.0.lock().unwrap().push((seq, None));
    }
}

impl Log {
    /// What came since the last call.
    fn take(&self) -> Vec<Entry> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

/// All that a client can see, and what the volume counts.
#[derive(PartialEq, Debug)]
struct Dump {
    inodes: Vec<(u64, Inode)>,
    /// With its directory, and where it is in there.
    names: Vec<(u64, Listed)>,
    data: Vec<((u64, u64), u32)>,
    usage: BTreeMap<u32, u64>,
    change_counter: u64,
    next_inode: u64,
}

fn all_names(fs: &Fs) -> Vec<(u64, Listed)> {
    let mut names = Vec::new();
    let mut add = |dir, e: &Listed, _: &[Vec<u8>]| {
        names.push((dir, e.clone()));
        Ok(())
    };
    fs.each_name(&fs.dirs, &mut add).unwrap();
    names
}

fn dump(fs: &Fs) -> Dump {
    let data = fs
        .extents
        .to_sorted_vec()
        .unwrap()
        .into_iter()
        .flat_map(|(k, e)| {
            let each = (k.off..).zip(e.blocks()).zip(e.sums().to_vec());
            each.map(move |((off, blk), sum)| ((k.ino, off), blk, sum))
        })
        .map(|(at, blk, stored)| {
            let mut block = [0; B];
            fs.read_block(blk, &mut block).unwrap();
            let sum = crate::checksum::checksum32(&block);
            assert_eq!(sum, stored);
            (at, sum)
        });
    Dump {
        inodes: fs.inodes.to_sorted_vec().unwrap(),
        names: all_names(fs),
        data: data.collect(),
        usage: fs.quota_usage.iter().map(|(u, b)| (*u, *b)).collect(),
        change_counter: fs.change_counter(),
        next_inode: fs.next_inode,
    }
}

fn new_volume(blocks: u64) -> (Arc<Store>, Arc<Log>, Fs) {
    new_volume_with(blocks, 1)
}

/// `key`: of the hash of names.
fn new_volume_with(blocks: u64, key: u8) -> (Arc<Store>, Arc<Log>, Fs) {
    let store = Arc::new(Store::default());
    let fs = Fs::format_volume(store.clone(), store.clone(), [1; 16], SEGMENT, blocks).unwrap();
    let mut fs = with_key(fs, key);
    assert_eq!(store.last().seq, None);
    let log = Arc::new(Log::default());
    fs.set_change_log(log.clone()).unwrap();
    fs.mark_txg_dirty();
    fs.commit().unwrap();
    assert_eq!(store.last().seq, Some(0));
    (store, log, fs)
}

fn position(c: &VolumeCommit) -> LogPosition {
    LogPosition {
        seq: c.seq.expect("a commit with a log"),
        change: c.meta.change_counter,
    }
}

/// Ordinary refusals are part of the game.
fn ordinary<T>(r: Result<T, FsError>) -> Option<T> {
    match r {
        Ok(v) => Some(v),
        Err(
            FsError::NotFound
            | FsError::AlreadyExists
            | FsError::NotDir
            | FsError::NotFile
            | FsError::NotEmpty
            | FsError::NoSpace
            | FsError::QuotaExceeded
            | FsError::Invalid(_)
            | FsError::Later(_),
        ) => None,
        Err(e) => panic!("{e}"),
    }
}

fn rng(seed: u64) -> impl FnMut(u64) -> u64 {
    let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    move |n| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 8) % n
    }
}

fn some_attrs(rnd: &mut impl FnMut(u64) -> u64, size: bool) -> SetAttrs {
    let mut some = |n: u64| (rnd(3) == 0).then(|| rnd(n));
    SetAttrs {
        mode: some(0o7777).map(|m| m as u32),
        uid: some(3).map(|u| u as u32),
        gid: some(3).map(|g| g as u32),
        size: some(12 * B as u64).filter(|_| size),
        atime: some(1 << 40),
        mtime: some(1 << 40),
    }
}

/// One step of a client, or of the server itself.
fn step(fs: &mut Fs, rnd: &mut impl FnMut(u64) -> u64, barriers: bool) {
    let dirs = [ROOT_INO, ROOT_INO, ROOT_INO + 1, ROOT_INO + 2];
    let inodes = fs.next_inode;
    let any = |rnd: &mut dyn FnMut(u64) -> u64| ROOT_INO + 1 + rnd(inodes);
    // Most steps mean something that is there.
    let name = |rnd: &mut dyn FnMut(u64) -> u64| {
        let n = rnd(8);
        // Of two records, of four, and of as many as there can be.
        let long = [0, 0, 0, 0, 0, 45, 199, 254][n as usize];
        (
            dirs[rnd(4) as usize],
            format!("{n}{}", "x".repeat(long)).into_bytes(),
        )
    };
    let found = |fs: &Fs, rnd: &mut dyn FnMut(u64) -> u64| {
        let named: Vec<_> = (all_names(fs).into_iter())
            .filter(|(_, e)| !e.name.starts_with(b".") && e.typ == FTYPE_FILE)
            .collect();
        match named.is_empty() || rnd(20) == 0 {
            true => (any(rnd), name(rnd)),
            false => {
                let (dir, e) = &named[rnd(named.len() as u64) as usize];
                (e.ino, (*dir, e.name.clone()))
            }
        }
    };
    let (uid, gid) = (rnd(3) as u32, rnd(3) as u32);
    let mode = rnd(0o1000) as u32;
    let what = rnd(if barriers { 64 } else { 58 });
    match what {
        0..=5 => {
            let ((d, n), attrs) = (name(rnd), some_attrs(rnd, true));
            ordinary(fs.create_with(d, &n, mode, uid, gid, &attrs));
        }
        6 | 7 => {
            let (d, n) = name(rnd);
            ordinary(fs.mkdir(d, &n, mode, uid, gid));
        }
        8 | 9 => {
            let ((d, n), len) = (name(rnd), rnd(2 * B as u64) as usize);
            ordinary(fs.symlink(d, &n, &vec![b't'; len], uid, gid));
        }
        10 | 11 => {
            let (ino, _) = found(fs, rnd);
            let (d, n) = name(rnd);
            // The server has looked at the directory, the engine does not.
            if fs.getattr(d).is_ok_and(|d| d.ftype == FTYPE_DIR) {
                ordinary(fs.link(ino, d, &n));
            }
        }
        12..=15 => {
            let (_, (d, n)) = found(fs, rnd);
            ordinary(fs.unlink(d, &n));
        }
        16 | 17 => {
            let (d, n) = name(rnd);
            ordinary(fs.rmdir(d, &n));
        }
        18..=23 => {
            let (_, (d, n)) = if rnd(4) == 0 {
                (0, name(rnd))
            } else {
                found(fs, rnd)
            };
            let (to, new) = name(rnd);
            ordinary(fs.rename(d, &n, to, &new));
        }
        24..=40 => {
            let (ino, _) = found(fs, rnd);
            let at = rnd(12 * B as u64) / [1, B as u64][rnd(2) as usize]
                * [1, B as u64][rnd(2) as usize];
            let len = [0, 1, 100, B, 3 * B, 6 * B + 7][rnd(6) as usize];
            let mode = (rnd(4) == 0).then_some(mode);
            ordinary(fs.write_as(ino, at, &vec![rnd(255) as u8 + 1; len], mode));
        }
        41..=45 => {
            let (ino, _) = found(fs, rnd);
            ordinary(fs.truncate(ino, rnd(12 * B as u64)));
        }
        46..=52 => {
            let (ino, _) = found(fs, rnd);
            ordinary(fs.setattr(ino, &some_attrs(rnd, true)));
        }
        53..=55 => drop(fs.snapshot_work().unwrap()),
        56 => fs.set_quota(uid, rnd(60)).unwrap(),
        57 => fs.mark_txg_dirty().clone_into(&mut 0),
        58 | 59 => {
            let (ino, _) = found(fs, rnd);
            ordinary(fs.setxattr(ino, b"user.a", &vec![7; rnd(100) as usize]));
        }
        60 => {
            let (ino, _) = found(fs, rnd);
            ordinary(fs.removexattr(ino, b"user.a"));
        }
        61 | 62 => drop(ordinary(fs.snapshot_create(b"s"))),
        _ => {
            let snaps = fs.snapshot_list().unwrap();
            if !snaps.is_empty() {
                let (id, _) = snaps[rnd(snaps.len() as u64) as usize];
                fs.snapshot_delete(id).unwrap();
            }
        }
    }
}

/// What the first run left.
#[derive(Default)]
struct History {
    entries: Vec<Entry>,
    /// After each change.
    dumps: HashMap<u64, Dump>,
}

impl History {
    /// What changed since the last look.
    fn note(&mut self, fs: &Fs, log: &Log) {
        let new = log.take();
        for (seq, _) in &new {
            assert_eq!(
                *seq,
                self.entries.len() as u64 + 1,
                "each has the next number"
            );
            self.entries.push((*seq, None));
        }
        let at = self.entries.len() - new.len();
        self.entries.splice(at.., new);
        self.dumps.insert(self.entries.len() as u64, dump(fs));
    }

    /// The records from after `seq` up to the next barrier.
    fn after(&self, seq: u64) -> impl Iterator<Item = (u64, &[u8])> {
        let rest = self.entries[seq as usize..].iter();
        rest.map_while(|(seq, record)| Some((*seq, record.as_deref()?)))
    }
}

/// Repeat all that followed each commit. Returns how many records that were, and
/// how often the blocks in use went beyond the size of the volume.
fn replay_all(store: &Arc<Store>, h: &History, rnd: &mut impl FnMut(u64) -> u64) -> [u64; 2] {
    let (mut all, mut beyond) = (0, 0);
    let commits = store.commits.lock().unwrap().clone();
    for c in commits.iter().filter(|c| c.seq.is_some()) {
        let (from, skip) = (position(c), rnd(2) == 0);
        let ctx = |seq| format!("change {seq}, from generation {}", c.meta.generation);
        let (mut fs, own) = store.open(c, skip);
        assert!(h.dumps[&from.seq].change_counter == from.change);
        // No limit refuses what is acknowledged.
        (0..3).for_each(|uid| fs.set_quota(uid, 1).unwrap());
        fs.begin_replay(from).unwrap();
        let (mut last, mut done) = (from.seq, 0);
        for (seq, record) in h.after(from.seq) {
            fs.replay(seq, record).unwrap();
            (last, done) = (seq, done + 1);
            if rnd(4) == 0 {
                let mut now = dump(&fs);
                // What no record has is as the open left it.
                now.next_inode = h.dumps[&seq].next_inode;
                assert_eq!(now, h.dumps[&seq], "{}", ctx(seq));
            }
        }
        assert_eq!(fs.end_replay().unwrap(), done, "{}", ctx(last));
        all += done;
        beyond += (fs.volume_space().unwrap().in_use() > c.totals.logical_size) as u64;
        let (want, now) = (&h.dumps[&last], dump(&fs));
        assert!(now.next_inode >= want.next_inode && now.change_counter >= want.change_counter);
        if skip {
            assert_eq!(now.next_inode, c.meta.next_inode + INODE_STEP);
        }
        let now = Dump {
            change_counter: want.change_counter,
            next_inode: want.next_inode,
            ..now
        };
        assert_eq!(now, *want, "{}", ctx(last));
        (0..3).for_each(|uid| fs.set_quota(uid, 0).unwrap());
        // It is a volume like any other, also for the owner after this one.
        fs.mark_txg_dirty();
        fs.commit().unwrap();
        if rnd(4) == 0 {
            fs.check().unwrap();
            let (again, _) = own.open(&own.commits.lock().unwrap().last().unwrap().clone(), false);
            assert_eq!(dump(&again).inodes, want.inodes);
            step(&mut fs, rnd, true);
            fs.commit().unwrap();
            fs.check().unwrap();
        }
    }
    [all, beyond]
}

/// Returns the number of records, of barriers, what [`replay_all`] does, and how
/// many extents had several blocks.
fn random_steps(seed: u64, steps: usize, blocks: u64, barriers: bool) -> [u64; 5] {
    let mut rnd = rng(seed);
    CLOCK.set(Some(1_000_000 + seed));
    // Half of them with names that collide.
    let _few = Hashes::only((seed % 2 == 1).then_some(2));
    let (store, log, mut fs) = new_volume_with(blocks, (seed % 255) as u8 + 1);
    let mut h = History::default();
    h.note(&fs, &log);
    // Numbers of their own, so that the steps of a seed stay what they are.
    let (mut join, mut joined) = (rng(!seed), 0);
    for _ in 0..steps {
        step(&mut fs, &mut rnd, barriers);
        if join(4) == 0 {
            // A replay may put the blocks in other extents, and no client
            // sees that. So no log knows of this.
            fs.log_others();
            joined += ordinary(fs.join_extents(join(RUN) + 1)).unwrap_or(0);
            fs.keep_from_log();
        }
        h.note(&fs, &log);
        // A commit is staged, and written some changes later.
        match rnd(12) {
            0 | 1 => drop(fs.prepare_sync().unwrap()),
            2 | 3 => {
                if let Some(p) = fs.prepare_sync().unwrap() {
                    fs.write_sync(&p).unwrap();
                    fs.finish_sync(p).unwrap();
                }
            }
            4 if rnd(4) == 0 => fs.commit().unwrap(),
            _ => {}
        }
        h.note(&fs, &log);
    }
    fs.commit().unwrap();
    fs.check().unwrap();
    let [repeated, beyond] = replay_all(&store, &h, &mut rnd);
    CLOCK.set(None);
    let records = h.entries.iter().filter(|(_, r)| r.is_some()).count() as u64;
    let others = h.entries.len() as u64 - records;
    [records, others, repeated, beyond, joined]
}

/// Returns the sums over the seeds.
fn seeds(
    first: u64,
    steps: usize,
    blocks: u64,
    barriers: bool,
    more: impl Fn(u64) -> bool + Sync,
) -> [u64; 4] {
    let (more, sums) = (&more, &[const { AtomicU64::new(0) }; 5]);
    std::thread::scope(|s| {
        for from in first..first + 4 {
            s.spawn(move || {
                for seed in (from..).step_by(4).take_while(|seed| more(*seed)) {
                    let run = || random_steps(seed, steps, blocks, barriers);
                    match std::panic::catch_unwind(run) {
                        Ok(n) => (0..5).for_each(|i| _ = sums[i].fetch_add(n[i], SeqCst)),
                        Err(e) => {
                            eprintln!("seed {seed}, {steps} steps, {blocks} blocks, {barriers}");
                            std::panic::resume_unwind(e);
                        }
                    }
                }
            });
        }
    });
    let sums = sums.each_ref().map(|n| n.load(SeqCst));
    let [records, others, repeated, beyond, joined] = sums;
    println!(
        "{blocks} blocks: {records} records, {others} barriers, {repeated} repeated, \
         {beyond} times beyond the size, {joined} joined"
    );
    assert!(joined > 10);
    [records, others, repeated, beyond]
}

#[test]
fn a_replay_from_every_commit_ends_the_same() {
    let [records, barriers, repeated, _] = seeds(0, 200, 1 << 20, true, |seed| seed < 40);
    assert!(records > 1000 && barriers > 100 && repeated > records);
    // Without barriers each commit is followed by more records.
    let [records, _, repeated, _] = seeds(100, 200, 1 << 20, false, |seed| seed < 120);
    assert!(repeated > 5 * records);
}

/// Writes that end halfway are barriers. Those that fitted, because a commit
/// had made room, fit in a replay that makes no commit.
#[test]
fn a_replay_on_a_full_volume_ends_the_same() {
    let [_, barriers, _, beyond] = seeds(200, 200, SMALL, false, |seed| seed < 240);
    assert!(barriers > 10 && beyond > 10);
}

/// New random seeds for CHURNFS_REPLAY_SECS seconds (default 60), or only the
/// one in CHURNFS_REPLAY_SEED.
#[test]
#[ignore = "nightly"]
fn a_replay_from_every_commit_ends_the_same_nightly() {
    use std::hash::{BuildHasher, Hasher};
    let env = |name| std::env::var(name).ok().map(|s| s.parse::<u64>().unwrap());
    let one = env("CHURNFS_REPLAY_SEED");
    let limit = Duration::from_secs(env("CHURNFS_REPLAY_SECS").unwrap_or(60)) / 3;
    let first = std::hash::RandomState::new().build_hasher().finish() >> 32;
    for (blocks, barriers) in [(1 << 20, true), (1 << 20, false), (SMALL, false)] {
        if let Some(seed) = one {
            random_steps(seed, 300, blocks, barriers);
            continue;
        }
        let begin = Instant::now();
        let [records, _, repeated, _] =
            seeds(first, 300, blocks, barriers, |_| begin.elapsed() < limit);
        println!("replay model: {records} records, {repeated} repeated");
        assert!(repeated > records);
    }
}

// -- single rules ------------------------------------------------------------

/// Names with one hash get the same numbers again, also if the lower ones were
/// free for a while, and after a crash at any point.
#[test]
fn a_replay_finds_the_same_place_for_each_name() {
    let _one = Hashes::only(Some(1));
    let (store, log, mut fs) = new_volume(1 << 20);
    let mut h = History::default();
    let long = [b'l'; 255];
    fs.create(ROOT_INO, b"a", 0o644, 0, 0).unwrap();
    fs.create(ROOT_INO, b"b", 0o644, 0, 0).unwrap();
    fs.create(ROOT_INO, b"c", 0o644, 0, 0).unwrap();
    fs.unlink(ROOT_INO, b"b").unwrap();
    h.note(&fs, &log);
    fs.commit().unwrap();
    let c = store.last();
    let steps: [fn(&mut Fs) -> Result<(), FsError>; 7] = [
        |fs| fs.unlink(ROOT_INO, b"a"),
        |fs| fs.create(ROOT_INO, b"new", 0o644, 0, 0).map(drop),
        |fs| fs.rename(ROOT_INO, b"c", ROOT_INO, b"d"),
        |fs| fs.mkdir(ROOT_INO, b"dir", 0o755, 0, 0).map(drop),
        |fs| fs.rename(ROOT_INO, b"new", ROOT_INO, &[b'l'; 255]),
        |fs| fs.symlink(ROOT_INO, b"s", b"to", 0, 0).map(drop),
        |fs| fs.rename(ROOT_INO, b"s", ROOT_INO, b"d"),
    ];
    for step in steps {
        step(&mut fs).unwrap();
        h.note(&fs, &log);
    }
    let number = |name: &[u8]| {
        let found = all_names(&fs).into_iter().find(|(_, e)| e.name == name);
        found.unwrap().1.cookie - 256
    };
    let numbers = [&b"d"[..], &long, b"dir"].map(number);
    assert_eq!(numbers, [1, 3, 2]);
    let from = position(&c);
    for crash in 0..=steps.len() {
        let (mut next, _) = store.open(&c, true);
        next.begin_replay(from).unwrap();
        for (seq, record) in h.after(from.seq).take(crash) {
            next.replay(seq, record).unwrap();
            assert_eq!(dump(&next).names, h.dumps[&seq].names, "change {seq}");
        }
        assert_eq!(next.end_replay().unwrap(), crash as u64);
        next.check().unwrap();
    }
}

fn decoded(entry: &Entry) -> Record<'_> {
    Record::decode(entry.1.as_ref().expect("a record")).unwrap()
}

/// The space of a large file that was just deleted comes back with later
/// commits only. The first run had them, a replay makes none.
#[test]
fn a_replay_needs_no_free_space() {
    let (store, log, mut fs) = new_volume(600);
    let large = fs.create(ROOT_INO, b"large", 0o644, 0, 0).unwrap();
    fs.write(large, 0, &vec![1; 500 * B]).unwrap();
    fs.commit().unwrap();
    let from = store.last();
    log.take();
    for round in 0..3u8 {
        fs.unlink(ROOT_INO, b"large").unwrap();
        for _ in 0..3 {
            fs.mark_txg_dirty();
            fs.commit().unwrap();
        }
        let large = fs.create(ROOT_INO, b"large", 0o644, 0, 0).unwrap();
        fs.write(large, 0, &vec![round; 500 * B]).unwrap();
    }
    let want = dump(&fs);
    let (mut next, _) = store.open(&from, false);
    next.begin_replay(position(&from)).unwrap();
    for (seq, record) in log.take() {
        next.replay(seq, &record.unwrap()).unwrap();
    }
    assert_eq!(next.end_replay().unwrap(), 9);
    assert!(next.volume_space().unwrap().in_use() > 1500);
    assert_eq!(dump(&next), want);
    // After that the size counts again.
    let other = next.create(ROOT_INO, b"other", 0o644, 0, 0);
    assert!(matches!(other, Err(FsError::NoSpace)), "{other:?}");
    for _ in 0..4 {
        next.mark_txg_dirty();
        next.commit().unwrap();
    }
    next.create(ROOT_INO, b"other", 0o644, 0, 0).unwrap();
    next.check().unwrap();
}

/// What fails halfway, and is no damage, cannot be repeated.
#[test]
fn a_change_that_ends_halfway_is_a_barrier() {
    // A write that runs out of space keeps the blocks it has overwritten.
    let (_, log, mut fs) = new_volume(2000);
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, &[1; 8 * B]).unwrap();
    fs.commit().unwrap();
    log.take();
    let taken = fill(&fs, 60);
    let before = fs.getattr(ino).unwrap();
    let full = fs.write(ino, 0, &[2; 100 * B]);
    assert!(matches!(full, Err(FsError::NoSpace)), "{full:?}");
    assert!(fs.getattr(ino).unwrap().change > before.change);
    assert_eq!(log.take(), [(3, None)]);
    give_back(&fs, taken);
    fs.write(ino, 0, &[3; B]).unwrap();
    let next = log.take();
    assert!(next[0].0 == 4 && matches!(decoded(&next[0]).op, Op::Write { .. }));

    // A SETATTR can cut a file and then find the quota of the new owner full.
    fs.set_quota(7, 2).unwrap();
    let attrs = SetAttrs {
        size: Some(4 * B as u64),
        uid: Some(7),
        ..Default::default()
    };
    let refused = fs.setattr(ino, &attrs);
    assert!(matches!(refused, Err(FsError::QuotaExceeded)));
    assert_eq!(fs.getattr(ino).unwrap().size, 4 * B as u64);
    assert_eq!(log.take(), [(5, None)]);
    fs.truncate(ino, 0).unwrap();
    let next = log.take();
    assert!(next[0].0 == 6 && matches!(decoded(&next[0]).op, Op::Truncate { .. }));
}

/// A commit, a deletion of a snapshot at work, and an operation that changes
/// nothing are not in the log.
#[test]
fn what_no_client_can_see_is_not_logged() {
    let (_, log, mut fs) = new_volume(1 << 20);
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.link(ino, ROOT_INO, b"g").unwrap();
    fs.write(ino, 0, &[1; 20 * B]).unwrap();
    let id = fs.snapshot_create(b"s").unwrap();
    fs.write(ino, 0, &[2; 20 * B]).unwrap();
    fs.snapshot_delete(id).unwrap();
    let kinds: Vec<bool> = log.take().iter().map(|(_, r)| r.is_some()).collect();
    assert_eq!(kinds, [true, true, true, false, true, false]);

    // The stage puts what the overwrite let go on a list, and the work frees it.
    while fs.has_snapshot_work() {
        fs.snapshot_work().unwrap();
        fs.commit().unwrap();
    }
    fs.write(ino, 0, b"").unwrap();
    fs.rename(ROOT_INO, b"f", ROOT_INO, b"f").unwrap();
    fs.rename(ROOT_INO, b"f", ROOT_INO, b"g").unwrap();
    assert!(!fs.removexattr(ino, b"user.a").unwrap());
    assert!(fs.unlink(ROOT_INO, b"none").is_err());
    assert!(fs.create(ROOT_INO, b"f", 0o644, 0, 0).is_err());
    fs.set_quota(5, 1).unwrap();
    assert!(fs.symlink(ROOT_INO, b"l", &[b'x'; 3 * B], 5, 0).is_err());
    let landed = fs.change_landed;
    fs.debug_set_change_landed(0);
    let later = fs.create(ROOT_INO, b"new", 0o644, 0, 0);
    assert!(matches!(later, Err(FsError::Later(_))));
    fs.debug_set_change_landed(landed);
    for _ in 0..3 {
        fs.mark_txg_dirty();
        fs.commit().unwrap();
    }
    assert_eq!(log.take(), []);
    fs.create(ROOT_INO, b"new", 0o644, 0, 0).unwrap();
    assert_eq!(log.take().len(), 1);
}

/// A change that does not go through [`Fs::run_change`] is found by the next
/// one, as is one that somebody adds without a thought of the log.
#[test]
fn a_change_beside_the_log_is_a_barrier() {
    let (_, log, mut fs) = new_volume(1 << 20);
    fs.debug_use_numbers(10).unwrap();
    fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let inode = fs.getattr(ROOT_INO).unwrap();
    fs.debug_put_inode(99, inode).unwrap();
    assert!(fs.unlink(ROOT_INO, b"none").is_err());
    fs.change(|fs| {
        fs.next_change();
        Ok(())
    })
    .unwrap();
    fs.create(ROOT_INO, b"g", 0o644, 0, 0).unwrap();
    let logged = log.take();
    let kinds: Vec<bool> = logged.iter().map(|(_, r)| r.is_some()).collect();
    assert_eq!(kinds, [false, true, false, false, true]);
    assert!(logged.iter().map(|(seq, _)| *seq).eq(1..=5));
}

/// The log may answer for the state only if it knows all of it.
#[test]
fn the_log_has_the_state_or_does_not() {
    let (_, log, mut fs) = new_volume(1 << 20);
    assert_eq!(fs.logged_state(), None);
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    assert_eq!(fs.logged_state(), Some(1));
    fs.commit().unwrap();
    fs.link(ino, ROOT_INO, b"g").unwrap();
    assert!(fs.unlink(ROOT_INO, b"none").is_err());
    assert_eq!(fs.logged_state(), Some(2));
    // Beside the log, until the next change brings the barrier.
    let inode = fs.getattr(ROOT_INO).unwrap();
    fs.debug_put_inode(99, inode).unwrap();
    assert_eq!(fs.logged_state(), None);
    fs.create(ROOT_INO, b"h", 0o644, 0, 0).unwrap();
    assert_eq!(fs.logged_state(), Some(4));
    assert_eq!(log.take().len(), 4);
    assert_eq!(test_volume(1 << 20).logged_state(), None);
}

/// A change reads the clock once: a second that passes in the middle of it is
/// in no attribute.
#[test]
fn a_change_has_one_time() {
    let mut fs = test_volume(1 << 20);
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, &[1; 3 * B]).unwrap();
    CLOCK.set(Some(fs.timestamp_high_water() + 1000));
    let attrs = SetAttrs {
        size: Some(100),
        mode: Some(0o600),
        ..Default::default()
    };
    fs.setattr(ino, &attrs).unwrap();
    let inode = fs.getattr(ino).unwrap();
    assert_eq!(inode.mtime, inode.ctime);
    let link = fs.symlink(ROOT_INO, b"l", b"target", 0, 0).unwrap();
    let (link, dir) = (fs.getattr(link).unwrap(), fs.getattr(ROOT_INO).unwrap());
    assert_eq!([link.atime, link.mtime, link.ctime], [dir.mtime; 3]);
    assert!(dir.mtime > inode.mtime);
    CLOCK.set(None);
}

/// A volume with a few records after its last commit.
fn some_records() -> (Arc<Store>, VolumeCommit, Vec<Vec<u8>>) {
    let (store, log, mut fs) = new_volume(1 << 20);
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    log.take();
    fs.write(f, 10, &[1; 5000]).unwrap();
    fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
    fs.create(ROOT_INO, b"g", 0o644, 0, 0).unwrap();
    fs.rename(ROOT_INO, b"f", ROOT_INO + 2, b"f").unwrap();
    let records = log.take().into_iter().map(|(_, r)| r.unwrap());
    (store.clone(), store.last(), records.collect())
}

/// Each number in the head that is another one, and a record that is missing,
/// doubled or at another place, ends the replay for good.
#[test]
fn a_record_that_does_not_fit_ends_the_replay() {
    let (store, c, records) = some_records();
    let n = records.len();
    let first = position(&c).seq + 1;
    let numbered = |records: &[Vec<u8>]| -> Vec<Entry> {
        (first..).zip(records.iter().cloned().map(Some)).collect()
    };
    let try_all = |entries: Vec<Entry>| {
        let (mut fs, own) = store.open(&c, true);
        fs.begin_replay(position(&c)).unwrap();
        let mut each = (entries.iter()).map(|(s, r)| fs.replay(*s, r.as_ref().unwrap()));
        let e = each.find_map(|r| r.err())?;
        let refused = |r: Result<(), FsError>| assert!(matches!(r, Err(FsError::HalfApplied(_))));
        refused(fs.replay(first, &records[0]));
        refused(fs.end_replay().map(drop));
        refused(fs.commit());
        refused(fs.create(ROOT_INO, b"x", 0o644, 0, 0).map(drop));
        assert!(own.commits.lock().unwrap().is_empty());
        Some(e)
    };
    assert!(try_all(numbered(&records)).is_none());

    for i in 0..n {
        // Version, kind, what is not used, and the four numbers. The time of a
        // record is only known not to be before the one of the last.
        for (at, by) in [
            (0, 1),
            (1, 32),
            (2, 1),
            (7, 1),
            (16, 1),
            (24, 1),
            (32, 1),
            (8, 0xff),
        ] {
            let mut records = records.clone();
            records[i][at] = records[i][at].wrapping_add(by);
            if at == 8 {
                records[i][8..16].fill(0); // before the commit
            }
            let e = try_all(numbered(&records));
            let e = e.unwrap_or_else(|| panic!("record {i}, byte {at}"));
            match at {
                0 | 1 => assert!(matches!(e, FsError::IncompatibleFeature(_)), "{e}"),
                _ => assert!(matches!(e, FsError::Corrupt(_)), "{e}"),
            }
        }
        // Lost, with and without a gap in the numbers.
        let mut lost = numbered(&records);
        if i + 1 < n {
            lost.remove(i);
            assert!(try_all(lost).is_some());
            let mut lost = records.clone();
            lost.remove(i);
            assert!(try_all(numbered(&lost)).is_some());
            let mut swapped = records.clone();
            swapped.swap(i, i + 1);
            assert!(try_all(numbered(&swapped)).is_some());
        }
        let mut twice = records.clone();
        twice.insert(i, records[i].clone());
        assert!(try_all(numbered(&twice)).is_some());
        let mut twice = numbered(&records);
        twice.insert(i, twice[i].clone());
        assert!(try_all(twice).is_some());
    }
    // One that the operation refuses now: the name is not there.
    let mut other = records.clone();
    let at = other[3].len() - 1;
    other[3][at - 3] = b'z'; // the old name
    assert!(matches!(
        try_all(numbered(&other)),
        Some(FsError::Corrupt(_))
    ));
}

/// Nothing else may change the volume in the middle, and no commit be made.
#[test]
fn a_replay_has_the_volume_alone() {
    let (store, c, records) = some_records();
    let at = position(&c);
    let (mut fs, own) = store.open(&c, true);
    let invalid = |r: Result<(), FsError>| assert!(matches!(r, Err(FsError::Invalid(_))), "{r:?}");
    invalid(fs.replay(at.seq + 1, &records[0]));
    invalid(fs.end_replay().map(drop));
    invalid(fs.begin_replay(LogPosition {
        change: u64::MAX,
        ..at
    }));
    fs.begin_replay(at).unwrap();
    for (seq, record) in (at.seq + 1..).zip(&records) {
        fs.replay(seq, record).unwrap();
        fs.mark_txg_dirty();
        invalid(fs.commit());
        invalid(fs.commit_async().map(drop));
        invalid(fs.create(ROOT_INO, b"x", 0o644, 0, 0).map(drop));
        invalid(fs.snapshot_create(b"s").map(drop));
        invalid(fs.begin_replay(at));
        invalid(fs.set_change_log(Arc::new(Log::default())));
    }
    assert!(own.commits.lock().unwrap().is_empty());
    assert_eq!(fs.end_replay().unwrap(), records.len() as u64);
    assert!(
        fs.ticket_for_state().is_some(),
        "there is something to commit"
    );
    fs.set_change_log(Arc::new(Log::default())).unwrap();
    fs.commit().unwrap();
    assert_eq!(own.last().seq, Some(0));
    fs.create(ROOT_INO, b"x", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    assert_eq!(own.last().seq, Some(1));
    let (mut next, _) = own.open(&own.last(), true);
    next.create(ROOT_INO, b"y", 0o644, 0, 0).unwrap();
    invalid(next.begin_replay(position(&own.last())));
    // Nothing to repeat is fine, and no reason for a commit.
    let (mut next, _) = own.open(&own.last(), true);
    next.begin_replay(position(&own.last())).unwrap();
    assert_eq!(next.end_replay().unwrap(), 0);
    assert!(next.ticket_for_state().is_none());

    let (mut image, path) = super::tests::test_fs(512);
    invalid(image.set_change_log(Arc::new(Log::default())));
    invalid(image.begin_replay(at));
    drop(image);
    _ = std::fs::remove_file(path);
    let (_, _) = (own, store);
}

// -- cost --------------------------------------------------------------------

/// Takes each record and keeps nothing.
struct Count(AtomicU64);

impl ChangeLog for Count {
    fn record(&self, _: u64, head: &[u8], data: &[u8]) {
        self.0.fetch_add((head.len() + data.len()) as u64, SeqCst);
    }
    fn barrier(&self, _: u64) {}
}

/// Copies it, as the log of a node does.
struct Keep(Mutex<Vec<u8>>);

impl ChangeLog for Keep {
    fn record(&self, _: u64, head: &[u8], data: &[u8]) {
        let mut buf = self.0.lock().unwrap();
        if buf.len() > 4 << 20 {
            buf.clear();
        }
        buf.extend_from_slice(head);
        buf.extend_from_slice(data);
    }
    fn barrier(&self, _: u64) {}
}

/// Not a check but a measurement, by hand:
///
/// ```text
/// cargo test --release -p churnfs-core --lib what_a_log_costs -- --ignored --nocapture
/// ```
#[test]
#[ignore = "a measurement"]
fn what_a_log_costs() {
    const N: usize = 20_000;
    let names: Vec<Vec<u8>> = (0..N)
        .map(|i| format!("file-{i:08}").into_bytes())
        .collect();
    let (small, large) = (vec![7; B], vec![7; 1 << 20]);
    println!("ns for each, the median of 9 runs: create, write 4 KiB, write 1 MiB, unlink");
    let logs: [(&str, fn() -> Option<Arc<dyn ChangeLog>>); 3] = [
        ("no log", || None),
        ("counts", || Some(Arc::new(Count(AtomicU64::new(0))))),
        ("copies", || {
            Some(Arc::new(Keep(Mutex::new(Vec::with_capacity(6 << 20)))))
        }),
    ];
    let mut runs: [Vec<[u128; 4]>; 3] = Default::default();
    for _ in 0..9 {
        for (runs, (_, log)) in runs.iter_mut().zip(&logs) {
            let mut fs = test_volume(1 << 30);
            if let Some(log) = log() {
                fs.set_change_log(log).unwrap();
            }
            let fs = &mut fs;
            let time = |n: usize, f: &mut dyn FnMut(usize)| {
                let t = Instant::now();
                (0..n).for_each(f);
                t.elapsed().as_nanos() / n as u128
            };
            let mut first = 0;
            let create = time(N, &mut |i| {
                first = fs.create(ROOT_INO, &names[i], 0o644, 0, 0).unwrap();
            });
            let small = time(N, &mut |i| fs.write(first, (i * B) as u64, &small).unwrap());
            let large = time(200, &mut |_| fs.write(first, 0, black_box(&large)).unwrap());
            let unlink = time(N - 1, &mut |i| fs.unlink(ROOT_INO, &names[i]).unwrap());
            runs.push([create, small, large, unlink]);
        }
    }
    for (runs, (name, _)) in runs.iter().zip(&logs) {
        let median = |i: usize| {
            let mut all: Vec<u128> = runs.iter().map(|r| r[i]).collect();
            all.sort();
            all[all.len() / 2]
        };
        println!("{name}: {:?}", [0, 1, 2, 3].map(median));
    }
}
