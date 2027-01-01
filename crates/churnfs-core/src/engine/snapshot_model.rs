//! Snapshots of an object volume against a model that keeps whole copies:
//! every block that a snapshot needs stays as it was, and every other one is
//! freed. The volume here is one in memory that forgets a freed block at once
//! and refuses a write to a sealed one. Owners that replace each other,
//! compaction and garbage collection are in `churnfs-object`,
//! `tests/snapshot_boundary.rs`.

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{BuildHasher, Hasher};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::snapshots::{SnapInfo, WRONG_LIMIT};
use super::*;
use crate::space::{BumpSpace, SpaceTotals};
use crate::volume::{SinkError, VolumeCommit, VolumeMeta, VolumeSink, VolumeState};

const SEGMENT: u64 = 16;
const SIZE: u64 = 1 << 20;
const B: usize = BLOCK_SIZE;

#[derive(Default)]
struct Stored {
    /// Written and not uploaded: a crash loses them.
    buffered: HashMap<u64, crate::Block>,
    blocks: HashMap<u64, crate::Block>,
    sealed: u64,
    /// Of the last commit, as is the rest.
    live: BTreeSet<u64>,
    last: Option<(VolumeMeta, SpaceTotals)>,
    /// What happens to the next commit.
    next: Answer,
}

#[derive(Default, Clone, Copy, PartialEq)]
enum Answer {
    #[default]
    Good,
    /// It is not stored.
    Fails,
    /// It is stored, and the owner does not learn it.
    Lost,
}

#[derive(Default)]
struct Store(Mutex<Stored>);

impl BlockDevice for Store {
    fn block_count(&self) -> u64 {
        u64::MAX
    }
    fn read_block(&self, n: u64, buf: &mut crate::Block) -> io::Result<()> {
        let s = self.0.lock().unwrap();
        let block = s.buffered.get(&n).or_else(|| s.blocks.get(&n));
        *buf = *block.ok_or_else(|| io::Error::other(format!("block {n} is gone")))?;
        Ok(())
    }
    fn write_block(&self, n: u64, buf: &crate::Block) -> io::Result<()> {
        let mut s = self.0.lock().unwrap();
        assert!(n >= s.sealed, "block {n} is written, and sealed");
        s.buffered.insert(n, *buf);
        Ok(())
    }
    fn sync(&self) -> io::Result<()> {
        let s = &mut *self.0.lock().unwrap();
        let sealed = s.sealed;
        s.blocks
            .extend(s.buffered.iter().filter(|(n, _)| **n < sealed));
        s.buffered.retain(|n, _| *n >= sealed);
        Ok(())
    }
    fn committed_live(&self, visit: &mut dyn FnMut(u64, &[u64; 8])) -> io::Result<Option<u64>> {
        let s = self.0.lock().unwrap();
        let mut segments: BTreeMap<u64, [u64; 8]> = BTreeMap::new();
        for b in &s.live {
            segments.entry(b / SEGMENT).or_default()[0] |= 1 << (b % SEGMENT);
        }
        segments
            .iter()
            .for_each(|(segno, live)| visit(*segno, live));
        Ok(s.last.as_ref().map(|(meta, _)| meta.generation))
    }
}

impl VolumeSink for Store {
    fn seal_below(&self, boundary: u64) -> io::Result<()> {
        let mut s = self.0.lock().unwrap();
        s.sealed = s.sealed.max(boundary);
        Ok(())
    }
    fn commit(&self, c: &VolumeCommit) -> Result<(), SinkError> {
        let s = &mut *self.0.lock().unwrap();
        let failed = || Err(SinkError::Io(io::Error::other("no answer")));
        if s.last.as_ref().is_some_and(|(last, _)| *last == c.meta) {
            return Ok(()); // sent again
        }
        let answer = std::mem::take(&mut s.next);
        if answer == Answer::Fails {
            return failed();
        }
        for a in &c.delta.added {
            for b in (0..a.held as u64).map(|i| a.segno * SEGMENT + i) {
                assert!(s.live.insert(b), "block {b} is given out twice");
            }
        }
        for b in c.delta.freed.iter().cloned().flatten() {
            assert!(s.live.remove(&b), "block {b} is freed twice");
            s.blocks.remove(&b);
        }
        assert_eq!(s.live.len() as u64, c.totals.in_use);
        s.last = Some((c.meta.clone(), c.totals));
        match answer {
            Answer::Lost => failed(),
            _ => Ok(()),
        }
    }
}

impl Store {
    /// As after a crash: a new owner opens what the last commit says.
    fn open(self: &Arc<Self>) -> Fs {
        let state = {
            let s = &mut *self.0.lock().unwrap();
            let (meta, t) = s.last.clone().expect("a commit");
            s.buffered.clear();
            s.sealed = t.next_block;
            s.blocks.retain(|n, _| *n < t.next_block);
            s.next = Answer::Good;
            let space = BumpSpace::restore(SEGMENT, t.logical_size, t.next_block, t.in_use);
            let space = space.unwrap();
            VolumeState { meta, space }
        };
        Fs::open_volume(self.clone(), Some(self.clone()), &state).unwrap()
    }

    fn generation(&self) -> u64 {
        let s = self.0.lock().unwrap();
        s.last.as_ref().expect("a commit").0.generation
    }
}

fn volume() -> (Arc<Store>, Fs) {
    let store = Arc::new(Store::default());
    let fs = Fs::format_volume(store.clone(), store.clone(), [1; 16], SEGMENT, SIZE).unwrap();
    (store, fs)
}

type Files = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone)]
struct Copy {
    files: Files,
    info: SnapInfo,
    closing: bool,
}

/// Everything a volume holds.
#[derive(Clone, Default)]
struct World {
    files: Files,
    snaps: BTreeMap<u64, Copy>,
}

/// What a snapshot made now would say of itself, found by looking at it all.
fn counted(fs: &Fs, boundary: u64) -> SnapInfo {
    let nodes = [
        fs.inodes.reachable_node_count(),
        fs.dirs.reachable_node_count(),
        fs.extents.reachable_node_count(),
    ];
    let mut usage: BTreeMap<u32, u64> = BTreeMap::new();
    for (_, inode) in fs.inodes.to_sorted_vec().unwrap() {
        if inode.ftype == FTYPE_FILE {
            *usage.entry(inode.uid).or_default() += Fs::blocks_for_size(inode.size);
        }
    }
    usage.retain(|_, blocks| *blocks > 0);
    SnapInfo {
        boundary,
        closing: false,
        nodes: nodes.map(|n| n as u64),
        data_blocks: fs.extents.to_sorted_vec().unwrap().len() as u64,
        next_inode: fs.next_inode,
        change_counter: fs.change_counter(),
        time_high_water: fs.timestamp_high_water(),
        usage: usage.into_iter().collect(),
    }
}

/// How the rule is made wrong, to see that the model finds it.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Rule {
    Right,
    /// The boundary of the snapshot before the newest one.
    Previous,
    /// Blocks that no commit has yet are never pinned.
    NotOfThisCommit,
}

struct Model {
    store: Arc<Store>,
    fs: Fs,
    now: World,
    /// What each commit holds.
    staged: HashMap<u64, World>,
    rule: Rule,
    /// Where the blocks begin that no commit has.
    uncommitted: u64,
}

impl Model {
    fn new(rule: Rule) -> Self {
        let (store, fs) = volume();
        let mut m = Model {
            store,
            fs,
            now: World::default(),
            staged: HashMap::new(),
            rule,
            uncommitted: 0,
        };
        m.staged(m.fs.generation());
        m
    }

    fn staged(&mut self, generation: u64) {
        self.staged.insert(generation, self.now.clone());
        self.uncommitted = self.fs.volume_space().unwrap().next_block();
    }

    fn set_rule(&self) {
        WRONG_LIMIT.set(match self.rule {
            Rule::Right => u64::MAX,
            Rule::NotOfThisCommit => self.uncommitted,
            Rule::Previous => {
                let before = self.now.snaps.values().rev().nth(1);
                before.map_or(0, |s| s.info.boundary)
            }
        });
    }

    fn in_flight(&self) -> bool {
        self.fs.commit_parts.inflight.lock().unwrap().is_some()
    }

    /// Put a commit in flight, if there is none and something to commit.
    fn stage(&mut self) {
        if !self.in_flight() && self.fs.prepare_sync().unwrap().is_some() {
            self.staged(self.fs.generation() + 1);
        }
    }

    /// Write the commit that is in flight. False if that fails.
    fn finish(&mut self) -> bool {
        let Some(p) = self.fs.prepare_sync().unwrap() else {
            return true;
        };
        if self.fs.write_sync(&p).is_err() {
            return false;
        }
        self.fs.finish_sync(p).unwrap()
    }

    fn commit(&mut self) {
        // One in flight may be older than the last changes.
        if self.in_flight() {
            assert!(self.finish());
        }
        self.stage();
        assert!(self.finish());
    }

    fn crash(&mut self) {
        // The old one first: it must not write any more.
        self.fs = self.store.open();
        let last = self.store.generation();
        self.staged.retain(|generation, _| *generation <= last);
        self.now = self.staged[&last].clone();
        self.uncommitted = self.fs.volume_space().unwrap().next_block();
    }

    fn snapshot(&mut self) -> u64 {
        let space = self.fs.volume_space().unwrap();
        let info = counted(&self.fs, space.next_block().next_multiple_of(SEGMENT));
        let id = self.fs.snapshot_create(b"s").unwrap();
        let files = self.now.files.clone();
        let copy = Copy {
            files,
            info,
            closing: false,
        };
        self.now.snaps.insert(id, copy);
        id
    }

    fn delete(&mut self, id: u64) {
        self.fs.snapshot_delete(id).unwrap();
        self.now.snaps.remove(&id).unwrap();
    }

    fn ino(&self, name: &[u8]) -> u64 {
        self.fs.lookup(ROOT_INO, name).unwrap().unwrap().0
    }

    fn write(&mut self, name: &[u8], at: usize, data: &[u8]) {
        if !self.now.files.contains_key(name) {
            let uid = name[0] as u32 % 3;
            self.fs.create(ROOT_INO, name, 0o644, uid, 0).unwrap();
        }
        let ino = self.ino(name);
        self.fs.write(ino, at as u64, data).unwrap();
        let file = self.now.files.entry(name.to_vec()).or_default();
        file.resize(file.len().max(at + data.len()), 0);
        file[at..at + data.len()].copy_from_slice(data);
    }

    fn truncate(&mut self, name: &[u8], size: usize) {
        self.fs.truncate(self.ino(name), size as u64).unwrap();
        self.now.files.get_mut(name).unwrap().resize(size, 0);
    }

    fn remove(&mut self, name: &[u8]) {
        self.fs.unlink(ROOT_INO, name).unwrap();
        self.now.files.remove(name).unwrap();
    }

    fn rename(&mut self, from: &[u8], to: &[u8]) {
        self.fs.rename(ROOT_INO, from, ROOT_INO, to).unwrap();
        let file = self.now.files.remove(from).unwrap();
        self.now.files.insert(to.to_vec(), file);
    }

    fn check_live(&self) {
        let names = self.fs.readdir(ROOT_INO).unwrap();
        let names: BTreeSet<Vec<u8>> = names.into_iter().map(|(name, ..)| name).collect();
        assert!(names.iter().eq(self.now.files.keys()));
        for (name, want) in &self.now.files {
            let got = self.fs.read(self.ino(name), 0, want.len() + 1).unwrap();
            assert!(got == *want, "{}", String::from_utf8_lossy(name));
        }
    }

    fn check_snapshot(&self, id: u64) {
        let (fs, copy) = (&self.fs, &self.now.snaps[&id]);
        let names = fs.snapshot_readdir(id, ROOT_INO).unwrap();
        let names: BTreeSet<Vec<u8>> = names.into_iter().map(|(name, ..)| name).collect();
        assert!(names.iter().eq(copy.files.keys()));
        for (name, want) in &copy.files {
            let (ino, _) = fs.snapshot_lookup(id, ROOT_INO, name).unwrap().unwrap();
            let got = fs.snapshot_read(id, ino, 0, want.len() + 1).unwrap();
            let name = String::from_utf8_lossy(name);
            assert!(got == *want, "{name} in snapshot {id}");
        }
        let info = SnapInfo {
            closing: copy.closing,
            ..copy.info.clone()
        };
        assert_eq!(fs.snapshot_info(id).unwrap(), info);
    }

    fn check_all(&self) {
        self.check_live();
        for id in self.now.snaps.keys() {
            self.check_snapshot(*id);
        }
        let listed = self.fs.snapshot_list().unwrap();
        let listed: Vec<u64> = listed.into_iter().map(|(id, _)| id).collect();
        let open = self.now.snaps.iter().filter(|(_, s)| !s.closing);
        assert!(open.map(|(id, _)| id).eq(&listed));
        self.fs.check().unwrap();
    }

    /// Without snapshots only the live trees have blocks.
    fn delete_all(&mut self) {
        for id in self.now.snaps.keys().copied().collect::<Vec<_>>() {
            self.delete(id);
        }
        for _ in 0..4 {
            self.fs.mark_txg_dirty();
            self.commit();
        }
        self.check_all();
        let live = self.fs.reachable_block_set().unwrap();
        let stored = self.store.0.lock().unwrap();
        // The last commit freed blocks of the one before.
        let waiting = self.fs.deferred_queue_depth();
        assert_eq!(stored.live.len(), live.len() + waiting.0 + waiting.1);
        assert_eq!(waiting, (0, 0));
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        WRONG_LIMIT.set(u64::MAX);
    }
}

fn random_steps(seed: u64, steps: usize, rule: Rule) {
    let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut rnd = move |n: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 8) as usize % n
    };
    let mut m = Model::new(rule);
    for step in 0..steps {
        m.set_rule();
        let names: Vec<Vec<u8>> = m.now.files.keys().cloned().collect();
        let old = (!names.is_empty()).then(|| names[rnd(names.len().max(1))].clone());
        let name = format!("{}", (b'a' + rnd(6) as u8) as char).into_bytes();
        let snaps: Vec<u64> = m.now.snaps.keys().copied().collect();
        let mut all = false;
        match (rnd(32), old) {
            (0..=10, _) => {
                let at = rnd(14 * B) / [1, B][rnd(2)] * [1, B][rnd(2)] % (14 * B);
                let len = [1, 100, B, 3 * B, 6 * B + 7][rnd(5)];
                let fill = (step + 1) as u8;
                m.write(&name, at, &vec![fill; len]);
            }
            (11 | 12, Some(name)) => {
                let size = rnd(m.now.files[&name].len() + 2 * B);
                m.truncate(&name, size);
            }
            (13, Some(name)) => m.remove(&name),
            (14, Some(from)) if from != name => m.rename(&from, &name),
            (15..=18, _) if snaps.len() < 7 => drop(m.snapshot()),
            (19..=21, _) if !snaps.is_empty() => m.delete(snaps[rnd(snaps.len())]),
            (22, _) if !snaps.is_empty() => {
                let id = snaps[rnd(snaps.len())];
                m.fs.debug_set_snapshot_closing(id).unwrap();
                m.now.snaps.get_mut(&id).unwrap().closing = true;
            }
            (23 | 24, _) => m.stage(),
            (25, _) => drop(m.finish()),
            (26 | 27, _) => {
                m.stage();
                m.store.0.lock().unwrap().next = [Answer::Fails, Answer::Lost][rnd(2)];
                m.finish();
                m.store.0.lock().unwrap().next = Answer::Good;
            }
            (28, _) => {
                m.crash();
                all = true;
            }
            _ => {
                m.commit();
                all = true;
            }
        }
        if m.in_flight() {
            // It was staged by `finish`, if not before.
            let next = m.fs.generation() + 1;
            if !m.staged.contains_key(&next) {
                m.staged(next);
            }
        } else if !m.staged.contains_key(&m.fs.generation()) {
            m.staged(m.fs.generation());
        }
        if all {
            m.check_all();
        } else {
            m.check_live();
            if let Some(id) = m.now.snaps.keys().nth(rnd(8)) {
                m.check_snapshot(*id);
            }
        }
    }
    m.commit();
    m.check_all();
    m.delete_all();
    m.crash();
    m.check_all();
}

/// Run the seeds for which `more` is true. Returns their number.
fn seeds(first: u64, steps: usize, more: impl Fn(u64) -> bool + Sync) -> u64 {
    let (more, run) = (&more, &AtomicU64::new(0));
    std::thread::scope(|s| {
        for from in first..first + 4 {
            s.spawn(move || {
                for seed in (from..).step_by(4).take_while(|seed| more(*seed)) {
                    run.fetch_add(1, SeqCst);
                    let run = || random_steps(seed, steps, Rule::Right);
                    if let Err(e) = std::panic::catch_unwind(run) {
                        eprintln!("seed {seed}, {steps} steps");
                        std::panic::resume_unwind(e);
                    }
                }
            });
        }
    });
    run.load(SeqCst)
}

#[test]
fn random_orders_against_whole_copies() {
    seeds(0, 100, |seed| seed < 200);
}

/// New random seeds for CHURNFS_SNAPSHOT_SECS seconds (default 60), or only the
/// one in CHURNFS_SNAPSHOT_SEED.
#[test]
#[ignore = "nightly"]
fn random_orders_against_whole_copies_nightly() {
    let env = |name| Some(std::env::var(name).ok()?.parse::<u64>().expect(name));
    if let Some(seed) = env("CHURNFS_SNAPSHOT_SEED") {
        return random_steps(seed, 300, Rule::Right);
    }
    let limit = Duration::from_secs(env("CHURNFS_SNAPSHOT_SECS").unwrap_or(60));
    let first = RandomState::new().build_hasher().finish() >> 32;
    println!("snapshot model: seeds from {first}");
    let begin = Instant::now();
    let n = seeds(first, 300, |_| begin.elapsed() < limit);
    println!("snapshot model: {n} seeds of the engine checked");
}

/// Otherwise the test above would say little.
#[test]
fn the_model_finds_a_wrong_rule() {
    for rule in [Rule::Previous, Rule::NotOfThisCommit] {
        let fails = |seed: &u64| {
            let run = || random_steps(*seed, 100, rule);
            std::panic::catch_unwind(run).is_err()
        };
        let found = (0..20).filter(fails).count();
        println!("{rule:?}: found by {found} of 20 seeds");
        assert!(found > 0, "{rule:?}");
    }
}
