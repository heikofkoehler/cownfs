//! The changes of the space map that the commits of a volume hand over add
//! up to its live blocks, whatever goes wrong on the way: a stage, an
//! upload, a manifest, its reply, or the owner. Each block is freed once.
//!
//! The same changes also go through a second segment table, which has checks
//! of its own.

mod table_common;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use churnfs_core::engine::{FaultPoint, Fs, FsError, PreparedCommit, ROOT_INO};
use churnfs_core::volume::{VolumeCommit, INODE_STEP, SNAP_STEP};
use churnfs_object::keys::test_id;
use churnfs_object::segtable::{
    Change, Entry, Live, Location, ObjectName, Page, PageRef, PageSource, Stamp, TableError,
    TableRoot, MERGE_BYTES,
};
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, BucketOp, Fault, FaultBucket,
    GcPolicy, Manifest, MemObjectStore, ObjectVolume, VolumeKeys,
};
use table_common::{live_blocks, Table};

const SEG: u64 = 512;
const BLOCK: u64 = 4096;

/// Splitmix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Change something. What it does depends only on `op` and on the files.
fn apply(fs: &mut Fs, op: u64) {
    let mut rng = Rng(op);
    let name = format!("f{}", rng.below(12));
    let found = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
    let snaps = fs.snapshot_list().unwrap();
    match (rng.below(20), found) {
        (0..=1, Some(_)) => fs.unlink(ROOT_INO, name.as_bytes()).unwrap(),
        (2..=3, Some((f, _))) => fs.truncate(f, rng.below(800 * BLOCK)).unwrap(),
        (4, _) if snaps.len() < 3 => drop(fs.snapshot_create(format!("{op}").as_bytes()).unwrap()),
        (5, _) if !snaps.is_empty() => {
            let i = rng.below(snaps.len() as u64) as usize;
            fs.snapshot_delete(snaps[i].0).unwrap();
        }
        (_, found) => {
            let f = match found {
                Some((f, _)) => f,
                None => fs.create(ROOT_INO, name.as_bytes(), 0o644, 7, 7).unwrap(),
            };
            let most = if rng.below(8) == 0 { 700 } else { 6 };
            let data = vec![op as u8 | 1; (1 + rng.below(most * BLOCK)) as usize];
            fs.write(f, rng.below(800 * BLOCK), &data).unwrap();
        }
    }
}

#[derive(Default)]
struct Pages(HashMap<ObjectName, Vec<u8>>);

impl PageSource for Pages {
    fn page(&self, r: &PageRef) -> Result<Arc<Page>, TableError> {
        Ok(Arc::new(Page::decode(&self.0[&r.name], r)?))
    }
}

fn keys() -> VolumeKeys {
    VolumeKeys::new("r", test_id("v")).unwrap()
}

/// What the changes add up to.
struct Model {
    store: Arc<dyn Bucket>,
    gen: u64,
    live: BTreeSet<u64>,
    table: TableRoot,
    pages: Pages,
}

impl Model {
    /// The first commit is made before a test sees it. It frees nothing.
    fn new(store: Arc<dyn Bucket>, first: &Manifest) -> Self {
        assert_eq!((first.generation, first.next_block), (1, SEG));
        let mut me = Model {
            store,
            gen: 1,
            live: BTreeSet::new(),
            table: TableRoot::new(SEG as u16, 0),
            pages: Pages::default(),
        };
        me.add(0, first.blocks_in_use as u32, 1);
        me.compare(first);
        me
    }

    fn add(&mut self, segno: u64, held: u32, epoch: u64) {
        for b in segno * SEG..segno * SEG + held as u64 {
            assert!(self.live.insert(b), "block {b} added twice");
        }
        let entry = Entry {
            held: held as u16,
            live: Live::first(held as u16),
            at: Location::Own {
                epoch: epoch as u32,
            },
            dead: None,
        };
        self.table.record(Change::Add { segno, entry }).unwrap();
    }

    /// `c` is in the log, as manifest `m`.
    fn commit(&mut self, c: &VolumeCommit, m: &Manifest) {
        assert_eq!(c.meta.generation, self.gen + 1);
        for a in &c.delta.added {
            self.add(a.segno, a.held, m.epoch);
        }
        for r in &c.delta.freed {
            for b in r.clone() {
                assert!(self.live.remove(&b), "block {b} freed but not live");
            }
            let (block, len) = (r.start, r.end - r.start);
            self.table.record(Change::Free { block, len }).unwrap();
        }
        assert_eq!(c.totals.in_use, self.live.len() as u64);
        assert_eq!(c.totals.next_block, m.next_block);
        self.gen += 1;
        self.compare(m);
    }

    fn counts(&self) -> Vec<(u64, u32)> {
        let mut n = BTreeMap::new();
        for b in &self.live {
            *n.entry(b / SEG).or_insert(0) += 1;
        }
        n.into_iter().collect()
    }

    fn compare(&self, m: &Manifest) {
        assert_eq!(m.generation, self.gen);
        assert_eq!(live_blocks(self.store.clone(), &keys(), m), self.live);
        assert_eq!(m.blocks_in_use, self.live.len() as u64);
        assert_eq!(self.table.live_blocks(), self.live.len() as u64);
    }

    /// Move the changes into pages, where a second free is noticed too.
    fn merge(&mut self) {
        let at = Stamp {
            epoch: 1,
            gen: self.gen,
            secs: 0,
            n: 0,
        };
        let merged = self.table.merge_to(&self.pages, at, 0, 100 * MERGE_BYTES);
        let merged = merged.unwrap();
        self.pages.0.extend(merged.pages);
        self.table = merged.root;
        assert_eq!(self.table.segment_sums().live, self.live.len() as u64);
        for (segno, n) in self.counts() {
            let e = self.table.get(&self.pages, segno).unwrap().unwrap();
            assert_eq!(e.live.count() as u32, n, "segment {segno}");
        }
    }
}

/// What happens to one commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Trouble {
    Nothing,
    /// Staging fails here.
    Stage(FaultPoint),
    /// The upload of a segment fails, or its reply is lost.
    Segment(usize, Fault),
    /// The manifest is not created, or the reply is lost.
    Manifest(Fault),
    /// The write phase stops here, before or after the manifest.
    Write(FaultPoint),
    /// The handle is dropped and nothing sent.
    Dropped,
    /// Another node takes over when the commit is staged; when its segments
    /// are stored; when its manifest is, but nobody was told; when it is
    /// written and not finished.
    TakenStaged,
    TakenUploaded,
    TakenLostReply,
    TakenWritten,
}

use Trouble::*;

const TROUBLES: [Trouble; 17] = [
    Nothing,
    Stage(FaultPoint::AfterFlush),
    Stage(FaultPoint::AfterBitmap),
    Segment(1, Fault::Before),
    Segment(2, Fault::Before),
    Segment(1, Fault::After),
    Manifest(Fault::Before),
    Manifest(Fault::After),
    Write(FaultPoint::AfterSync),
    Write(FaultPoint::AfterSlotWrite),
    Dropped,
    TakenStaged,
    TakenUploaded,
    TakenLostReply,
    TakenWritten,
    Nothing,
    Nothing,
];

struct Run {
    net: Arc<FaultBucket>,
    fs: Fs,
    vol: Arc<ObjectVolume>,
    policy: GcPolicy,
    ops: Rng,
    /// Since the last commit was staged, and in the one staged.
    open: Vec<u64>,
    staged: Vec<u64>,
    model: Model,
    takeovers: usize,
    /// Uploads that failed at a segment, and commits with a moved segment.
    failed_uploads: usize,
    moved: usize,
}

impl Run {
    fn new(seed: u64) -> Self {
        let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
        let (fs, vol) = create_volume(net.clone(), "r", test_id("v"), "n0", 1 << 24).unwrap();
        // With odd seeds, objects are deleted and segments moved meanwhile.
        let policy = match seed % 2 {
            0 => GcPolicy::default(),
            _ => GcPolicy {
                compact_live_percent: 60,
                compact_after: 0,
                merge_objects: 8,
                ..GcPolicy::eager()
            },
        };
        vol.set_gc_policy(policy.clone());
        Run {
            model: Model::new(net.clone(), &vol.last_manifest()),
            net,
            fs,
            vol,
            policy,
            ops: Rng(seed),
            open: Vec::new(),
            staged: Vec::new(),
            takeovers: 0,
            failed_uploads: 0,
            moved: 0,
        }
    }

    fn change(&mut self, n: usize) {
        for _ in 0..n {
            let op = self.ops.next();
            apply(&mut self.fs, op);
            self.open.push(op);
        }
    }

    fn stage(&mut self) -> Arc<PreparedCommit> {
        // There is something to commit in any case.
        self.fs.mark_txg_dirty();
        self.fs.snapshot_work().unwrap();
        let p = self.fs.prepare_sync().unwrap().unwrap();
        self.staged = std::mem::take(&mut self.open);
        p
    }

    /// Nothing is staged a second time, and nothing changed in the commit.
    fn in_flight(&self, p: &Arc<PreparedCommit>) {
        let again = self.fs.prepare_sync().unwrap().unwrap();
        assert!(Arc::ptr_eq(&again, p));
    }

    fn write(&self, p: &Arc<PreparedCommit>) -> Result<(), FsError> {
        self.fs.commit_handle(p).unwrap().write()
    }

    fn head(&self) -> Manifest {
        let bucket = Arc::clone(&self.net) as Arc<dyn Bucket>;
        let (fs, m) = open_volume_read_only(bucket, "r", test_id("v"), None).unwrap();
        fs.check().unwrap();
        m
    }

    /// One commit, with one trouble, and `n` changes at each step.
    fn cycle(&mut self, trouble: Trouble, n: usize) {
        self.change(n);
        if let Stage(point) = trouble {
            self.fs.set_fault_point(point);
            assert!(self.fs.prepare_sync().is_err());
            self.change(n);
        }
        let p = self.stage();
        let c = p.volume_commit().unwrap().clone();
        self.change(n);
        // Background work must not use up a fault.
        self.vol.wait_gc();
        let fail = |create, read, key, n, fault| {
            self.net.fail_nth(create, key, n, fault);
            if fault == Fault::After {
                // Nor can it look what became of the create.
                self.net.fail_nth(read, key, 1, Fault::Before);
            }
        };
        let segment = |n, fault| {
            let (create, read) = (BucketOp::SegmentCreate, BucketOp::SegmentRead);
            fail(create, read, "", n, fault)
        };
        let manifest = |fault| fail(BucketOp::PutCreate, BucketOp::Get, "/manifest/", 1, fault);
        match trouble {
            Segment(n, fault) => segment(n, fault),
            Manifest(fault) => manifest(fault),
            TakenUploaded => self.fs.set_fault_point(FaultPoint::AfterSync),
            TakenLostReply => manifest(Fault::After),
            Write(point) => self.fs.set_fault_point(point),
            Dropped => drop(self.fs.commit_handle(&p)),
            _ => {}
        }
        if trouble != TakenStaged {
            let failed = self.write(&p).is_err();
            let must = !matches!(
                trouble,
                Nothing | Stage(_) | Segment(..) | Dropped | TakenWritten
            );
            assert!(failed || !must, "{trouble:?}");
            if failed {
                self.in_flight(&p);
                self.failed_uploads += matches!(trouble, Segment(..)) as usize;
            }
        }
        self.net.heal();
        if matches!(
            trouble,
            TakenStaged | TakenUploaded | TakenLostReply | TakenWritten
        ) {
            let stored = matches!(trouble, TakenLostReply | TakenWritten);
            return self.take_over(&p, &c, stored);
        }
        self.change(n);
        self.write(&p).unwrap();
        let m = self.vol.last_manifest();
        let table = Table::read(self.net.as_ref(), &keys(), &m);
        self.moved += !table.moved().is_empty() as usize;
        self.model.commit(&c, &m);
        assert!(self.fs.finish_sync(p).unwrap());
        self.staged.clear();
    }

    /// Another node opens the volume. What was not `stored` is done again.
    fn take_over(&mut self, p: &Arc<PreparedCommit>, c: &VolumeCommit, stored: bool) {
        if stored {
            self.model.commit(c, &self.head());
        } else {
            self.model.compare(&self.head());
        }
        self.takeovers += 1;
        let node = format!("n{}", self.takeovers);
        let (fs, vol) = open_volume(self.net.clone(), "r", test_id("v"), &node).unwrap();
        vol.set_gc_policy(self.policy.clone());
        // The takeover itself changes no block.
        self.model.gen += 1;
        self.model.compare(&vol.last_manifest());

        // The node before is not heard any more.
        if stored {
            // It may finish what it has written, but commits nothing else.
            let _ = self.write(p);
            let _ = self.fs.finish_sync(Arc::clone(p));
            self.fs.mark_txg_dirty();
            assert!(self.fs.commit().is_err());
        } else {
            assert!(matches!(self.write(p), Err(FsError::Fenced)));
            assert!(matches!(self.fs.commit(), Err(FsError::Fenced)));
        }
        self.vol.wait_gc();
        self.model.compare(&vol.last_manifest());
        (self.fs, self.vol) = (fs, vol);

        let staged = std::mem::take(&mut self.staged);
        let open = std::mem::take(&mut self.open);
        let lost = if stored { vec![] } else { staged };
        for op in lost.into_iter().chain(open) {
            apply(&mut self.fs, op);
            self.open.push(op);
        }
    }

    /// Commit until nothing is deferred. Then the manifest and the files
    /// depend only on the changes that were made.
    fn end(mut self) -> (Manifest, Vec<(String, u64, Vec<u8>)>) {
        while self.fs.has_snapshot_work() {
            self.cycle(Nothing, 0);
        }
        for _ in 0..4 {
            self.cycle(Nothing, 0);
        }
        self.model.merge();
        self.fs.check().unwrap();
        self.vol.wait_gc();
        let m = self.head();
        assert!(m.deferred_free.iter().all(Vec::is_empty));
        let mut files = Vec::new();
        for (name, ino, _) in self.fs.readdir(ROOT_INO).unwrap() {
            let size = self.fs.getattr(ino).unwrap().size as usize;
            let name = String::from_utf8(name).unwrap();
            if name.starts_with('f') {
                files.push((name, ino, self.fs.read(ino, 0, size).unwrap()));
            }
        }
        (m, files)
    }
}

/// Runs with trouble end with the same volume as a run without.
#[test]
fn the_changes_add_up_whatever_goes_wrong() {
    for seed in 0..4 {
        let run = |trouble: bool| {
            let mut run = Run::new(seed);
            let mut rng = Rng(!seed);
            for i in 0..3 * TROUBLES.len() {
                let n = 1 + rng.below(4) as usize;
                // Each three times.
                let next = TROUBLES[(i * 7 + seed as usize) % TROUBLES.len()];
                if trouble {
                    run.cycle(next, n);
                } else {
                    // As many changes as in the other run.
                    let steps = if matches!(next, Stage(_)) { 4 } else { 3 };
                    let taken = matches!(
                        next,
                        TakenStaged | TakenUploaded | TakenLostReply | TakenWritten
                    );
                    run.change((steps - 1 - taken as usize) * n);
                    run.cycle(Nothing, 0);
                    run.change(n);
                }
                if i % 8 == 0 {
                    run.model.merge();
                    run.head();
                }
            }
            assert_eq!(run.takeovers, if trouble { 12 } else { 0 });
            assert_eq!(run.failed_uploads > 3, trouble, "{}", run.failed_uploads);
            assert!(run.moved > 0 || seed % 2 == 0);
            run.end()
        };
        let (mut a, mut files_a) = run(true);
        let (b, files_b) = run(false);
        // Each of the takeovers skips numbers.
        files_a.iter_mut().for_each(|f| f.1 %= INODE_STEP);
        a.next_inode -= 12 * INODE_STEP;
        a.next_snap -= 12 * SNAP_STEP;
        assert_eq!(files_a, files_b, "seed {seed}");
        let tree = |r: &churnfs_object::manifest::TreeRoot| (r.len, r.live_nodes);
        // An extent ends where a commit began a new segment, so the nodes of
        // that tree depend on the commits. Its length is the blocks of files.
        let roots = |m: &Manifest| {
            let r = &m.roots;
            ([&r.inodes, &r.dirs, &r.snaps].map(tree), r.extents.len)
        };
        assert_eq!(roots(&a), roots(&b), "seed {seed}");
        // So do the dead lists: they have a row for each run of blocks that a
        // commit let go.
        let blocks = |m: &Manifest| {
            let nodes = m.roots.extents.live_nodes + m.roots.more[0].1.live_nodes;
            m.blocks_in_use - nodes
        };
        assert_eq!(blocks(&a), blocks(&b), "seed {seed}");
        assert_eq!(a.quota_usage, b.quota_usage, "seed {seed}");
        assert_eq!(
            (a.next_inode, a.next_snap, a.logical_size_blocks),
            (b.next_inode, b.next_snap, b.logical_size_blocks)
        );
    }
}
