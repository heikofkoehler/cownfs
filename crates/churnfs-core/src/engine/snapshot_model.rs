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

use super::dead_lists::{LIMITS, T_DEAD};
use super::forks::tests::fork;
use super::snapshots::{SnapInfo, SNAPS_END, WRONG, WRONG_LIMIT};
use super::*;
use crate::block::Committed;
use crate::space::{BumpSpace, SpaceTotals};
use crate::volume::{SinkError, SnapHead, VolumeCommit, VolumeMeta, VolumeSink, VolumeState};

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
    /// What a branch still uses of its parent, all below `own_from`.
    inherited: HashMap<u64, crate::Block>,
    own_from: u64,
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
pub(super) struct Store(Mutex<Stored>);

impl BlockDevice for Store {
    fn block_count(&self) -> u64 {
        u64::MAX
    }
    fn read_block(&self, n: u64, buf: &mut crate::Block) -> io::Result<()> {
        let s = self.0.lock().unwrap();
        let block = s.buffered.get(&n).or_else(|| s.blocks.get(&n));
        let block = block.or_else(|| s.inherited.get(&n));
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
    fn committed_live(
        &self,
        visit: &mut dyn FnMut(u64, &[u64; 8]),
    ) -> io::Result<Option<Committed>> {
        let s = self.0.lock().unwrap();
        let mut segments: BTreeMap<u64, [u64; 8]> = BTreeMap::new();
        for b in &s.live {
            segments.entry(b / SEGMENT).or_default()[0] |= 1 << (b % SEGMENT);
        }
        segments
            .iter()
            .for_each(|(segno, live)| visit(*segno, live));
        Ok(s.last.as_ref().map(|(meta, _)| Committed {
            generation: meta.generation,
            own_from: s.own_from,
            inherited: s.inherited.len() as u64,
        }))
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
            let used = s.live.remove(&b) || s.inherited.remove(&b).is_some();
            assert!(used, "block {b} is freed twice");
            s.blocks.remove(&b);
        }
        assert_eq!((s.live.len() + s.inherited.len()) as u64, c.totals.in_use);
        s.last = Some((c.meta.clone(), c.totals));
        match answer {
            Answer::Lost => failed(),
            _ => Ok(()),
        }
    }
}

impl Store {
    /// As after a crash: a new owner opens what the last commit says.
    pub(super) fn open(self: &Arc<Self>) -> Fs {
        let state = self.state();
        Fs::open_volume(self.clone(), Some(self.clone()), &state).unwrap()
    }

    /// What the trees of the last commit say of the snapshots. An open takes
    /// it from beside them.
    pub(super) fn snap_head_of_trees(self: &Arc<Self>) -> SnapHead {
        let (mut meta, t) = self.last();
        meta.snaps = SnapHead {
            work: true, // look
            ..Default::default()
        };
        let space = BumpSpace::restore(SEGMENT, t.logical_size, t.next_block, t.in_use);
        let space = space.unwrap();
        let fs = Fs::open_volume(self.clone(), None, &VolumeState { meta, space }).unwrap();
        let Newest { id, boundary } = fs.newest_before(SNAPS_END).unwrap();
        let records = super::snapshots::snap_records(&fs.snaps).unwrap();
        let forks = |(id, _): &(u64, _)| fs.stored_info(*id).unwrap().forks as u64;
        SnapHead {
            newest: id,
            boundary,
            work: !fs.closing.is_empty(),
            forks: records.iter().map(forks).sum(),
        }
    }

    pub(super) fn last(&self) -> (VolumeMeta, SpaceTotals) {
        self.0.lock().unwrap().last.clone().expect("a commit")
    }

    pub(super) fn state(&self) -> VolumeState {
        let s = &mut *self.0.lock().unwrap();
        let (meta, t) = s.last.clone().expect("a commit");
        s.buffered.clear();
        s.sealed = t.next_block;
        s.blocks.retain(|n, _| *n < t.next_block);
        s.next = Answer::Good;
        let space = BumpSpace::restore(SEGMENT, t.logical_size, t.next_block, t.in_use);
        let space = space.unwrap();
        VolumeState { meta, space }
    }

    fn generation(&self) -> u64 {
        let s = self.0.lock().unwrap();
        s.last.as_ref().expect("a commit").0.generation
    }
}

pub(super) fn volume() -> (Arc<Store>, Fs) {
    let store = Arc::new(Store::default());
    let fs = Fs::format_volume(store.clone(), store.clone(), [1; 16], SEGMENT, SIZE).unwrap();
    (store, fs)
}

/// The first commit of a branch of snapshot `id`. Of its parent it has the
/// blocks of the snapshot and no others.
fn branch_of(parent: &Fs, id: u64, size: u64) -> Arc<Store> {
    let start = parent.snapshot_start(id).unwrap();
    let (inodes, dirs, extents) = parent.snap_trees(id).unwrap();
    let nodes = [inodes.verify(), dirs.verify(), extents.verify()];
    let nodes = nodes.into_iter().flat_map(|ids| ids.unwrap());
    let extents = extents.to_sorted_vec().unwrap();
    let data = extents.iter().flat_map(|(_, e)| e.blocks());
    let read = |n| {
        let mut block = [0; B];
        parent.dev.read_block(n, &mut block).unwrap();
        (n, block)
    };
    let inherited: HashMap<_, _> = nodes.map(|id| id.idx).chain(data).map(read).collect();
    let info = start.info;
    let counted = info.nodes.iter().sum::<u64>() + info.data_blocks;
    assert_eq!(counted, inherited.len() as u64);
    assert!(inherited.keys().all(|b| *b < info.boundary));
    let [inodes, dirs, extents] = start.roots;
    let meta = VolumeMeta {
        generation: 1,
        uuid: [2; 16],
        name_key: parent.sb.name_key,
        roots: vec![
            (crate::volume::tree::INODES, inodes),
            (crate::volume::tree::DIRS, dirs),
            (crate::volume::tree::EXTENTS, extents),
            (crate::volume::tree::SNAPS, RootState::default()),
        ],
        next_inode: info.next_inode,
        next_snap: 1,
        deferred_free: Default::default(),
        ts_high_water_secs: info.time_high_water,
        change_counter: info.change_counter,
        quota_usage: info.usage,
        snaps: SnapHead::default(),
    };
    let totals = SpaceTotals {
        logical_size: size,
        next_block: info.boundary,
        in_use: counted,
    };
    Arc::new(Store(Mutex::new(Stored {
        inherited,
        own_from: info.boundary,
        sealed: info.boundary,
        last: Some((meta, totals)),
        ..Stored::default()
    })))
}

type Files = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone)]
struct Copy {
    files: Files,
    info: SnapInfo,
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
        data_blocks: (fs.extents.to_sorted_vec().unwrap().iter())
            .map(|(_, ext)| ext.len())
            .sum(),
        next_inode: fs.next_inode,
        change_counter: fs.change_counter(),
        time_high_water: fs.timestamp_high_water(),
        // The first that it takes.
        branches_change: fs.change_counter(),
        origin: Default::default(),
        forks: 0,
        markers: 0,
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
    /// One of these.
    Other(Wrong),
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
    /// As they were.
    limits: (usize, u64),
}

impl Model {
    /// A batch of a deletion takes so many rows, and frees so many blocks.
    fn new(rule: Rule, rows: usize, blocks: u64) -> Self {
        let (store, fs) = volume();
        let mut m = Model {
            store,
            fs,
            now: World::default(),
            staged: HashMap::new(),
            rule,
            uncommitted: 0,
            limits: LIMITS.replace((rows, blocks)),
        };
        m.staged(m.fs.generation());
        m
    }

    fn staged(&mut self, generation: u64) {
        self.staged.insert(generation, self.now.clone());
        self.uncommitted = self.fs.volume_space().unwrap().next_block();
    }

    fn set_rule(&self) {
        WRONG.set(match self.rule {
            Rule::Other(wrong) => Some(wrong),
            _ => None,
        });
        WRONG_LIMIT.set(match self.rule {
            Rule::Right | Rule::Other(_) => u64::MAX,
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

    /// Go on in a branch of snapshot `id`, which a commit has. Returns the
    /// volume that it is of.
    fn become_branch(&mut self, id: u64) -> (Arc<Store>, Fs) {
        let store = branch_of(&self.fs, id, SIZE);
        let parent = std::mem::replace(&mut self.store, store);
        let fs = std::mem::replace(&mut self.fs, self.store.open());
        self.now = World {
            files: self.now.snaps[&id].files.clone(),
            snaps: BTreeMap::new(),
        };
        self.staged.clear();
        self.staged(self.fs.generation());
        (parent, fs)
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
        if self.rule == Rule::Right {
            let stored = self.store.last().0.snaps;
            assert_eq!(stored, self.store.snap_head_of_trees());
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

    /// Commit until no deletion is left and no block waits to be freed.
    fn commit_all(&mut self) {
        loop {
            let more = self.fs.snapshot_work().unwrap();
            self.fs.mark_txg_dirty();
            self.commit();
            let waiting = self.fs.deferred_queue_depth();
            if !more && waiting == (0, 0) {
                break;
            }
        }
        // That commit released the last ones, and this one stores it.
        self.fs.mark_txg_dirty();
        self.commit();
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
        let mut info = counted(&self.fs, space.next_block().next_multiple_of(SEGMENT));
        let id = self.fs.snapshot_create(b"s").unwrap();
        // A change begins with a look at the clock.
        info.time_high_water = self.fs.timestamp_high_water();
        let files = self.now.files.clone();
        let copy = Copy { files, info };
        self.now.snaps.insert(id, copy);
        id
    }

    fn delete(&mut self, id: u64) {
        self.fs.snapshot_delete(id).unwrap();
        self.now.snaps.remove(&id).unwrap();
        // It is gone at once.
        let gone = self.fs.snapshot_lookup(id, ROOT_INO, b"a");
        assert!(matches!(gone, Err(FsError::NotFound)));
        let again = self.fs.snapshot_delete(id);
        assert!(matches!(again, Err(FsError::NotFound)));
    }

    /// What item V3.6 will do: the volume is what snapshot `id` has, and the
    /// younger ones are gone. That needs only the dead lists and the numbers
    /// of the blocks, as few as `batch` in one commit, and may crash anywhere.
    fn go_back(&mut self, id: u64, batch: usize) {
        self.commit_all();
        let fs = &mut self.fs;
        let info = fs.snapshot_info(id).unwrap();
        let (inodes, dirs, extents) = fs.snap_trees(id).unwrap();
        fs.inodes = inodes.counted(info.nodes[0]);
        fs.dirs = dirs.counted(info.nodes[1]);
        fs.extents = extents.counted(info.nodes[2]);
        fs.file_blocks = info.data_blocks;
        fs.quota_usage = info.usage.iter().copied().collect();
        let copy = self.now.snaps[&id].clone();
        self.now.files = copy.files;
        for younger in self.now.snaps.split_off(&(id + 1)).into_keys() {
            fs.remove_records(younger).unwrap();
        }
        // The blocks on its list are in use again. Those on the lists of the
        // younger ones are so too, or were given out after the snapshot.
        let row = |snap, n| DeadKey {
            snap,
            gen: n,
            from: n,
        };
        let dead = fs.dead.get_mut().unwrap().as_mut().unwrap();
        let (first, last) = (row(id, 0), row(u64::MAX, u64::MAX));
        dead.remove_range(&first, &last, |_| ()).unwrap();
        let boundary = info.boundary;
        fs.set_newest(Newest { id, boundary });
        // The books on the snapshots are younger too, and stay.
        let books = |fs: &Fs| -> BTreeSet<u64> {
            let dead = fs.dead.lock().unwrap();
            let dead = dead.as_ref().unwrap().verify().unwrap();
            let snaps = fs.snaps.verify().unwrap();
            snaps.iter().chain(&dead).map(|id| id.idx).collect()
        };
        let (mut from, end) = (boundary, fs.volume_space().unwrap().next_block());
        loop {
            self.commit();
            self.crash();
            let (keep, fs) = (books(&self.fs), &mut self.fs);
            let mut sh = fs.shared.lock().unwrap();
            let mut waiting: BTreeSet<u64> = sh.pending_free.iter().flatten().copied().collect();
            // The open has released these, and no commit has that yet.
            let (_, released) = sh.space.bump().unwrap().changes();
            waiting.extend(released.freed.into_iter().flatten());
            let live = self.store.0.lock().unwrap().live.clone();
            let free = |b: &&u64| !keep.contains(b) && !waiting.contains(b);
            let free = live.range(from..end).filter(free).take(batch);
            let free: Vec<u64> = free.copied().collect();
            let Some(last) = free.last() else { break };
            from = last + 1;
            sh.pending_free[0].extend(free);
            drop(sh);
            fs.mark_txg_dirty();
        }
        self.commit_all();
        self.check_all();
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
        assert_eq!(fs.snapshot_info(id).unwrap(), copy.info);
    }

    fn check_all(&self) {
        self.check_live();
        for id in self.now.snaps.keys() {
            self.check_snapshot(*id);
        }
        let listed = self.fs.snapshot_list().unwrap();
        let listed: Vec<u64> = listed.into_iter().map(|(id, _)| id).collect();
        assert!(self.now.snaps.keys().eq(&listed));
        self.fs.check().unwrap();
    }

    /// Without snapshots only the live trees have blocks.
    fn delete_all(&mut self) {
        for id in self.now.snaps.keys().copied().collect::<Vec<_>>() {
            self.delete(id);
        }
        self.commit_all();
        self.check_all();
        let live = self.fs.reachable_block_set().unwrap();
        let stored = self.store.0.lock().unwrap();
        // The last commit freed blocks of the one before.
        let waiting = self.fs.deferred_queue_depth();
        let in_use = stored.live.len() + stored.inherited.len();
        assert_eq!(in_use, live.len() + waiting.0 + waiting.1);
        assert_eq!(waiting, (0, 0));
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        WRONG_LIMIT.set(u64::MAX);
        WRONG.set(None);
        LIMITS.set(self.limits);
    }
}

/// Joins neighbouring blocks now and then.
struct Extents(u64);

impl Extents {
    fn new(seed: u64) -> Self {
        Extents(seed)
    }

    fn some(&mut self, fs: &mut Fs) {
        let n = (self.0).wrapping_mul(6364136223846793005);
        self.0 = n.wrapping_add(1442695040888963407);
        if self.0 >> 61 == 0 {
            fs.debug_join_extents((self.0 >> 32) % RUN + 1).unwrap();
        }
    }
}

/// Less than `n` each time.
pub(super) fn random(seed: u64) -> impl FnMut(usize) -> usize {
    let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    move |n: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 8) as usize % n
    }
}

fn random_steps(seed: u64, steps: usize, rule: Rule) {
    let mut rnd = random(seed);
    let (rows, blocks) = ([1, 3, 20][rnd(3)], [2, 9, 100][rnd(3)]);
    let mut m = Model::new(rule, rows, blocks);
    random_steps_of(&mut m, seed, steps, &mut rnd);
    end(&mut m);
}

/// The same in a branch of a volume with such a history, and in a branch of
/// that one.
fn random_steps_in_a_branch(seed: u64, steps: usize) {
    let mut rnd = random(seed);
    let (rows, blocks) = ([1, 3, 20][rnd(3)], [2, 9, 100][rnd(3)]);
    let mut m = Model::new(Rule::Right, rows, blocks);
    for i in 0..2 {
        random_steps_of(&mut m, seed + i, steps, &mut rnd);
        // Some were never in a commit before the snapshot is.
        if rnd(2) > 0 {
            m.write(b"a", rnd(9 * B), &vec![9; 3 * B]);
        }
        let id = m.snapshot();
        m.commit();
        m.commit();
        m.become_branch(id);
        m.check_all();
        m.crash();
    }
    random_steps_of(&mut m, seed, steps, &mut rnd);
    end(&mut m);
}

fn random_steps_of(m: &mut Model, seed: u64, steps: usize, rnd: &mut impl FnMut(usize) -> usize) {
    let rule = m.rule;
    // Extents of several blocks, with numbers of their own, so that the steps
    // of a seed stay what they are.
    let mut join = Extents::new(seed);
    for step in 0..steps {
        m.set_rule();
        let names: Vec<Vec<u8>> = m.now.files.keys().cloned().collect();
        let old = (!names.is_empty()).then(|| names[rnd(names.len().max(1))].clone());
        let name = format!("{}", (b'a' + rnd(6) as u8) as char).into_bytes();
        let snaps: Vec<u64> = m.now.snaps.keys().copied().collect();
        let mut all = false;
        join.some(&mut m.fs);
        match (rnd(42), old) {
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
                // Several at once, in any order.
                for id in snaps.iter().cycle().skip(rnd(7)).take(snaps.len()) {
                    if rnd(3) > 0 {
                        m.delete(*id);
                    }
                }
            }
            (29..=34, _) => drop(m.fs.snapshot_work().unwrap()),
            (35, _) => names.iter().for_each(|name| m.remove(name)),
            (36, _) if snaps.len() < 6 => {
                m.snapshot();
                m.snapshot();
            }
            // What is removed here goes on one list, and the boundary of the
            // snapshot before is in the middle of it.
            (38 | 39, _) if snaps.len() < 5 => {
                // The trees of the snapshots are changed already, so the next
                // one takes no block in front of the data of `z`.
                m.snapshot();
                m.write(b"y", 0, &[1; B]);
                m.write(b"z", 0, &[2; B]);
                // The last segment gets full, and its blocks are all data.
                let left = m.fs.volume_space().unwrap().left_for_data();
                m.write(b"y", B, &vec![2; (left + SEGMENT) as usize * B]);
                m.snapshot();
                m.write(b"z", 0, &[3; 5 * B]);
                m.snapshot();
                m.remove(b"y");
                m.remove(b"z");
            }
            (37, _) if !snaps.is_empty() && rnd(4) == 0 && rule == Rule::Right => {
                m.go_back(snaps[rnd(snaps.len())], [1, 10, 1000][rnd(3)]);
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
}

fn end(m: &mut Model) {
    m.commit();
    m.check_all();
    m.delete_all();
    m.crash();
    m.check_all();
}

/// Run the seeds for which `more` is true. Returns their number.
fn seeds(first: u64, steps: usize, more: impl Fn(u64) -> bool + Sync, of: fn(u64, usize)) -> u64 {
    let (more, run) = (&more, &AtomicU64::new(0));
    std::thread::scope(|s| {
        for from in first..first + 4 {
            s.spawn(move || {
                for seed in (from..).step_by(4).take_while(|seed| more(*seed)) {
                    run.fetch_add(1, SeqCst);
                    let run = || of(seed, steps);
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
    let of = |seed, steps| random_steps(seed, steps, Rule::Right);
    seeds(0, 100, |seed| seed < 200, of);
}

#[test]
fn random_orders_in_a_branch() {
    seeds(0, 50, |seed| seed < 120, random_steps_in_a_branch);
}

/// A branch has no tree of snapshots, and each open makes one. The first
/// commit stores it, and nothing else is ever committed without a change.
#[test]
fn an_opened_branch_commits_its_empty_tree_once() {
    let mut m = Model::new(Rule::Right, 10, 10);
    m.write(b"a", 0, &[1; 20 * B]);
    m.write(b"b", 0, &[2; 3 * B]);
    let id = m.snapshot();
    m.commit();
    m.become_branch(id);
    let first = m.store.last();
    for _ in 0..3 {
        m.crash();
        m.check_all();
        assert_eq!(m.store.last(), first);
        // Whoever looks for volumes with something to commit finds it.
        assert_eq!(m.fs.dirty_bytes(), B as u64);
        assert!(m.fs.txg().is_dirty() && m.fs.ticket_for_state().is_some());
    }

    // Without a sink nothing is stored.
    let read_only = Fs::open_volume(m.store.clone(), None, &m.store.state()).unwrap();
    assert!(read_only.snapshot_list().unwrap().is_empty());
    assert!(!read_only.txg().is_dirty());
    let (a, _) = read_only.lookup(ROOT_INO, b"a").unwrap().unwrap();
    assert_eq!(read_only.read(a, 0, 20 * B).unwrap(), [1; 20 * B]);
    read_only.check().unwrap();

    // Also if nothing fits into the volume any more.
    m.store
        .0
        .lock()
        .unwrap()
        .last
        .as_mut()
        .unwrap()
        .1
        .logical_size = 1;
    m.crash();
    let full = m.fs.write(a, 0, &[3; B]);
    assert!(matches!(full, Err(FsError::NoSpace)), "{full:?}");
    m.crash();
    for expected in [2, 2, 2] {
        while m.fs.prepare_sync().unwrap().is_some() {
            m.staged(m.fs.generation() + 1);
            assert!(m.finish());
        }
        assert_eq!(m.store.generation(), expected);
        m.check_all();
        m.crash();
        assert!(!m.fs.txg().is_dirty() && m.fs.ticket_for_state().is_none());
        assert_eq!(m.fs.dirty_bytes(), 0);
    }
    let (meta, totals) = m.store.last();
    let snaps = meta.root(crate::volume::tree::SNAPS).unwrap();
    assert_eq!((snaps.len, snaps.live_nodes), (0, 1));
    let own_from = m.store.0.lock().unwrap().own_from;
    assert_eq!(totals.next_block, own_from + SEGMENT);

    // The other trees of a volume have a root.
    for tree in 0..3 {
        let mut state = m.store.state();
        state.meta.roots[tree].1 = RootState::default();
        let refused = Fs::open_volume(m.store.clone(), None, &state).err();
        let refused = refused.expect("refused").to_string();
        assert!(refused.contains("has no root of tree"), "{refused}");
    }
}

/// New random seeds for CHURNFS_SNAPSHOT_SECS seconds (default 60), or only the
/// one in CHURNFS_SNAPSHOT_SEED.
#[test]
#[ignore = "nightly"]
fn random_orders_against_whole_copies_nightly() {
    let env = |name| Some(std::env::var(name).ok()?.parse::<u64>().expect(name));
    if let Some(seed) = env("CHURNFS_SNAPSHOT_SEED") {
        return match seed % 8 {
            0..4 => random_steps(seed, 300, Rule::Right),
            _ => random_steps_in_a_branch(seed, 100),
        };
    }
    let limit = Duration::from_secs(env("CHURNFS_SNAPSHOT_SECS").unwrap_or(60));
    let first = RandomState::new().build_hasher().finish() >> 32;
    println!("snapshot model: seeds from {first}");
    let begin = Instant::now();
    let of = |seed, steps| match seed % 8 {
        0..4 => random_steps(seed, steps, Rule::Right),
        _ => random_steps_in_a_branch(seed, steps / 3),
    };
    let n = seeds(first, 300, |_| begin.elapsed() < limit, of);
    println!("snapshot model: {n} seeds of the engine checked");
}

/// Otherwise the test above would say little.
#[test]
fn the_model_finds_a_wrong_rule() {
    let others = [
        Wrong::NextNewer,
        Wrong::Closing,
        Wrong::Oldest,
        Wrong::NotCut,
        Wrong::FiledLate,
        Wrong::ForgetsDirty,
        Wrong::ForgetsLeft,
        Wrong::InPlace,
    ];
    let others = others.map(Rule::Other);
    for rule in [Rule::Previous, Rule::NotOfThisCommit]
        .into_iter()
        .chain(others)
    {
        let fails = |seed: &u64| {
            let run = || random_steps(*seed, 100, rule);
            std::panic::catch_unwind(run).is_err()
        };
        let found = (0..20).filter(fails).count();
        println!("{rule:?}: found by {found} of 20 seeds");
        assert!(found > 0, "{rule:?}");
    }
}

/// A crash after each commit of the deletion of a snapshot. Whoever goes on
/// ends with what a volume has that never had the snapshot.
#[test]
fn a_deletion_survives_a_crash_at_every_commit() {
    const ROWS: usize = 50;
    const FREE: u64 = 64;
    let run = |snapshot: bool| {
        let mut m = Model::new(Rule::Right, ROWS, FREE);
        let data = vec![1; 3 * ROWS * 2 * B];
        m.write(b"scattered", 0, &data);
        m.write(b"large", 0, &vec![2; (3 * FREE + 7) as usize * B]);
        m.commit();
        let id = snapshot.then(|| m.snapshot());
        for i in 0..3 * ROWS {
            m.write(b"scattered", 2 * i * B, &[3; B]);
        }
        m.remove(b"large");
        m.commit();
        (m, id)
    };
    let space = |m: &mut Model| {
        m.commit_all();
        m.crash();
        m.commit_all();
        m.check_all();
        let live = m.fs.reachable_block_set().unwrap();
        assert_eq!(m.store.0.lock().unwrap().live.len(), live.len());
        live.len()
    };
    let without = space(&mut run(false).0);
    let (mut m, id) = run(true);
    m.delete(id.unwrap());
    m.commit();
    let mut commits = 0;
    while m.fs.has_snapshot_work() {
        m.crash();
        m.fs.snapshot_work().unwrap();
        // Lost, and done again.
        m.crash();
        assert!(m.fs.has_snapshot_work());
        m.fs.snapshot_work().unwrap();
        m.commit();
        m.check_all();
        commits += 1;
    }
    assert!(commits >= 6, "{commits} commits");
    // And the empty tree of the dead lists.
    assert_eq!(space(&mut m), without + 1);
}

/// The newest snapshot is deleted, and the next owner does not finish that
/// before it changes the volume: what it lets go is the older one's.
#[test]
fn an_open_knows_the_newest_snapshot_that_stays() {
    let mut m = Model::new(Rule::Right, 10, 10);
    m.write(b"a", 0, &[1; 3 * B]);
    let older = m.snapshot();
    m.write(b"a", B, &[2; B]);
    let newer = m.snapshot();
    m.commit();
    m.delete(newer);
    m.commit();
    m.crash();
    assert_eq!(m.fs.shared.lock().unwrap().newest.id, older);
    assert_eq!(m.fs.closing, [newer]);
    let listed = |fs: &Fs| -> u64 {
        let dead = fs.dead.lock().unwrap();
        let rows = dead.as_ref().unwrap().to_sorted_vec().unwrap();
        let rows = rows.iter().filter(|(k, _)| k.snap == older);
        rows.map(|(k, end)| end - k.from).sum()
    };
    let before = listed(&m.fs);
    m.write(b"a", 0, &[3; B]);
    m.commit();
    assert!(listed(&m.fs) > before);
    m.check_all();
    m.delete_all();
}

/// If a commit says something else than the trees, the check finds it: the
/// blocks of a snapshot would be given out again.
#[test]
fn a_wrong_answer_about_the_snapshots_is_found() {
    let mut m = Model::new(Rule::Right, 10, 10);
    m.write(b"a", 0, &[1; 3 * B]);
    let first = m.snapshot();
    m.write(b"a", 0, &[2; B]);
    m.snapshot();
    m.write(b"a", B, &[3; B]);
    let last = m.snapshot();
    m.commit();
    m.delete(last);
    m.commit();
    let state = m.store.state();
    let check = |snaps| {
        let mut state = state.clone();
        state.meta.snaps = snaps;
        Fs::open_volume(m.store.clone(), None, &state)?.check()
    };
    let right = state.meta.snaps;
    assert!(right.work && right.newest > first);
    check(right).unwrap();
    let boundary = m.now.snaps[&first].info.boundary;
    for wrong in [
        SnapHead {
            newest: 0,
            boundary: 0,
            ..right
        },
        SnapHead {
            newest: first,
            boundary,
            ..right
        },
        SnapHead { boundary, ..right },
        SnapHead {
            work: false,
            ..right
        },
        SnapHead { forks: 1, ..right },
    ] {
        assert!(check(wrong).is_err(), "{wrong:?}");
    }
}

/// What is on the lists is the next commit's: no step of a client waits for
/// them, and a volume without snapshots has none.
#[test]
fn there_are_no_lists_without_snapshots() {
    let mut m = Model::new(Rule::Right, 10, 10);
    m.write(b"a", 0, &[1; 20 * B]);
    m.commit();
    m.write(b"a", 0, &[2; 9 * B]);
    m.remove(b"a");
    m.commit();
    assert!(m.fs.dead.lock().unwrap().is_none());
    let roots = |m: &Model| {
        let stored = m.store.0.lock().unwrap();
        stored.last.as_ref().unwrap().0.roots.len()
    };
    assert_eq!(roots(&m), 4);
    m.snapshot();
    m.commit();
    assert_eq!(roots(&m), 5);
    assert!(2 * T_DEAD - 1 <= crate::store::max_keys_per_node(24, 8));
}

/// The numbers of snapshots wait for a commit, as those of files do.
#[test]
fn snapshot_numbers_wait_for_a_commit() {
    let (store, mut fs) = volume();
    let names = |fs: &Fs| fs.snapshot_list().unwrap().len() as u64;
    for _ in 0..crate::volume::SNAP_STEP {
        fs.snapshot_create(b"s").unwrap();
    }
    let changes = fs.change_count();
    for _ in 0..2 {
        let full = fs.snapshot_create(b"s");
        assert!(matches!(full, Err(FsError::Later(_))), "{full:?}");
    }
    assert_eq!(fs.change_count(), changes);
    assert!(fs.ticket_for_state().is_some(), "a commit was asked for");
    fs.commit().unwrap();
    fs.snapshot_create(b"s").unwrap();
    fs.commit().unwrap();
    assert_eq!(names(&fs), crate::volume::SNAP_STEP + 1);
    drop(fs);
    assert_eq!(names(&store.open()), crate::volume::SNAP_STEP + 1);
}

/// The change value of `.branches/<snapshot>` rises from one snapshot to the
/// next, and the next owner finds it with everything else.
#[test]
fn what_is_known_of_a_snapshot_is_stored() {
    let (store, mut fs) = volume();
    let origin = |n: u8| SnapOrigin {
        by: MadeBy::Mkdir,
        uid: n as u32,
        call: [n; 16],
        made: 100 + n as u64,
        expiry: 200,
    };
    let mut last = 0;
    for n in 1..=10 {
        let name = [b'a' + n];
        let made = fs.snapshot_make(&name, &origin(n)).unwrap();
        let info = fs.snapshot_info(made.id).unwrap();
        assert_eq!(info.origin, origin(n));
        assert!(info.branches_change > last);
        last = info.branches_change;
    }
    for n in 1..=2 {
        fs.fork_add(3, &fork(&[n], n.into())).unwrap();
    }
    fs.commit().unwrap();
    let all = |fs: &Fs| (1..=10).map(|id| fs.snapshot_info(id).unwrap()).collect();
    let before: Vec<SnapInfo> = all(&fs);
    let page = fs.snapshot_page(0, 100).unwrap();
    drop(fs);
    let mut fs = store.open();
    assert_eq!(all(&fs), before);
    assert_eq!(fs.snapshot_page(0, 100).unwrap(), page);
    assert_eq!((page.len(), page[2].forks, fs.fork_count()), (10, 2, 2));
    assert!(!fs.snapshot_make(b"b", &origin(1)).unwrap().new);
    fs.check().unwrap();
}

/// Whoever does not know the work that is left must not change the volume.
#[test]
fn unknown_work_refuses_a_writer() {
    let mut m = Model::new(Rule::Right, 10, 10);
    m.snapshot();
    let row = DeadKey {
        snap: 1 << 63 | 2 << 56,
        gen: 1,
        from: 0,
    };
    let fs = &mut m.fs;
    let dead = fs.dead.get_mut().unwrap().as_mut().unwrap();
    dead.insert(row, 0).unwrap();
    fs.mark_txg_dirty();
    m.rule = Rule::NotOfThisCommit; // the engine does not know the row
    m.commit();
    let mut state = m.store.state();
    state.meta.snaps.work = true; // as who wrote it would say
    let open = |sink| Fs::open_volume(m.store.clone(), sink, &state);
    let refused = open(Some(m.store.clone()));
    let refused = refused.err().expect("refused").to_string();
    assert!(refused.contains("unfinished work of kind 0x2"), "{refused}");
    assert_eq!(open(None).unwrap().snapshot_list().unwrap().len(), 1);
    // And one with snapshots from before there were lists.
    let mut old = state.clone();
    old.meta.roots.pop();
    let sink = Some(m.store.clone() as Arc<dyn VolumeSink>);
    let refused = Fs::open_volume(m.store.clone(), sink, &old).err();
    let refused = refused.expect("refused").to_string();
    assert!(refused.contains("made by an older test build"), "{refused}");
}
