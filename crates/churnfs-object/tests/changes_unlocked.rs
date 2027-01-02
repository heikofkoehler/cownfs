//! Changes that fetch without the lock of the filesystem ("Reads and the lock"
//! in docs/architecture.md): none asks the store under the lock, one that has
//! to start again leaves nothing behind, and what it does in the end fits what
//! others did in between. The loop of the server is in `change`.

mod common;

use std::cell::Cell;
use std::collections::HashMap;
use std::fmt::Debug;
use std::io;
use std::sync::{Arc, Mutex};

use churnfs_core::engine::{
    ChangeLog, ForkMade, Fs, FsError, Made, MadeBy, NewFork, Record, SetAttrs, SnapEntry,
    SnapOrigin, FTYPE_DIR, FTYPE_FILE, ROOT_INO,
};
use churnfs_core::health::missing_object;
use churnfs_core::wanted::Wanted;
use churnfs_object::keys::test_id;
use churnfs_object::{
    create_volume, open_volume, BucketOp, Fault, FaultBucket, GcPolicy, MemObjectStore,
    ObjectVolume,
};

const BLOCK: u64 = 4096;

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 8) % n
    }
}

/// As the server does it. `between` runs without the lock, before each fetch.
/// None: a fetch failed, and the request is given up. Returns the number of
/// fetches too.
fn change<T>(
    fs: &mut Fs,
    net: &FaultBucket,
    f: impl Fn(&mut Fs) -> Result<T, FsError>,
    mut between: impl FnMut(&mut Fs),
) -> (Option<Result<T, FsError>>, usize) {
    let mut wanted = Wanted::default();
    for fetches in 0..128 {
        let reads = || net.calls(BucketOp::Get) + net.calls(BucketOp::GetRange);
        let before = reads();
        let done = fs.try_change(&mut wanted, &f);
        let asked = reads() - before;
        assert_eq!(asked, 0, "asked the store under the lock");
        if let Some(r) = done {
            assert_eq!(wanted.late(), 0);
            return (Some(r), fetches);
        }
        between(fs);
        if wanted.fetch().is_err() {
            return (None, fetches);
        }
    }
    panic!("no end after 128 fetches");
}

/// One request. Names are looked up in the same step, as the server does.
#[derive(Debug, Clone)]
enum Op {
    Create(u64, u64, Option<u64>),
    Mkdir(u64, u64),
    Symlink(u64, u64, usize),
    Link((u64, u64), (u64, u64)),
    Remove(u64, u64),
    Rename((u64, u64), (u64, u64)),
    Write((u64, u64), u64, usize, Option<u32>),
    Resize((u64, u64), u64, Option<u32>),
    Chmod((u64, u64), u32),
}

fn random_op(rng: &mut Rng) -> Op {
    let mut entry = || (rng.below(5), rng.below(40));
    let (from, to) = (entry(), entry());
    // Most offsets are far apart, so that the extents fill several levels.
    let block = match rng.below(3) {
        0 => rng.below(30),
        _ => rng.below(1 << 20),
    };
    let offset = block * BLOCK + [0, 0, 9, 4000][rng.below(4) as usize];
    let mode = (rng.below(3) == 0).then(|| rng.below(0o1000) as u32);
    match rng.below(40) {
        0..=3 => Op::Create(from.0, from.1, mode.map(|m| m as u64 * 999)),
        4 | 5 => Op::Mkdir(from.0, from.1),
        6 => Op::Symlink(from.0, from.1, 1 + rng.below(9000) as usize),
        7 | 8 => Op::Link(from, to),
        9..=11 => Op::Remove(from.0, from.1),
        12..=15 => Op::Rename(from, to),
        16..=33 => {
            let blocks = [1, 1, 3, 40][rng.below(4) as usize] * BLOCK as usize;
            let len = blocks - [0, 0, 100][rng.below(3) as usize];
            Op::Write(from, offset, len, mode)
        }
        34..=36 => Op::Resize(from, offset, mode),
        _ => Op::Chmod(from, rng.below(0o1000) as u32),
    }
}

/// The directories are the root and those with the names 1 to 4 in it. As in
/// the server, something else with such a name is refused.
fn dir(fs: &Fs, d: u64) -> Result<u64, FsError> {
    if d == 0 {
        return Ok(ROOT_INO);
    }
    match fs.lookup(ROOT_INO, format!("n{d}").as_bytes())? {
        Some((ino, FTYPE_DIR)) => Ok(ino),
        Some(_) => Err(FsError::NotDir),
        None => Err(FsError::NotFound),
    }
}

fn apply(fs: &mut Fs, op: &Op) -> Result<u64, FsError> {
    // Long names, so that the directories fill several levels: of three
    // records and of as many as there can be.
    let name = |n: u64| match n {
        1..=4 => format!("n{n}").into_bytes(),
        _ => format!("n{n:x<0$}", [104, 254][n as usize % 2]).into_bytes(),
    };
    let find = |fs: &Fs, (d, n): (u64, u64)| {
        let found = fs.lookup(dir(fs, d)?, &name(n))?;
        found.ok_or(FsError::NotFound)
    };
    match op {
        Op::Create(d, n, size) => {
            let attrs = SetAttrs {
                size: *size,
                mtime: size.map(|s| s / 2),
                ..Default::default()
            };
            fs.create_with(dir(fs, *d)?, &name(*n), 0o644, *n as u32 % 3, 0, &attrs)
        }
        Op::Mkdir(d, n) => fs.mkdir(dir(fs, *d)?, &name(*n), 0o755, 1, 0),
        Op::Symlink(d, n, len) => fs.symlink(dir(fs, *d)?, &name(*n), &vec![b't'; *len], 2, 0),
        Op::Link(from, (d, n)) => {
            let ino = find(fs, *from)?.0;
            fs.link(ino, dir(fs, *d)?, &name(*n)).map(|()| ino)
        }
        Op::Remove(d, n) => {
            let (ino, typ) = find(fs, (*d, *n))?;
            match typ {
                FTYPE_DIR => fs.rmdir(dir(fs, *d)?, &name(*n)),
                _ => fs.unlink(dir(fs, *d)?, &name(*n)),
            }
            .map(|()| ino)
        }
        Op::Rename((sd, sn), (dd, dn)) => fs
            .rename(dir(fs, *sd)?, &name(*sn), dir(fs, *dd)?, &name(*dn))
            .map(|()| 0),
        Op::Write(f, offset, len, mode) => {
            let ino = find(fs, *f)?.0;
            let data = vec![(*offset / BLOCK) as u8 | 1; *len];
            fs.write_as(ino, *offset, &data, *mode).map(|()| ino)
        }
        Op::Resize(f, size, mode) => {
            let attrs = SetAttrs {
                size: Some(*size),
                mode: *mode,
                ..Default::default()
            };
            let ino = find(fs, *f)?.0;
            fs.setattr(ino, &attrs).map(|()| ino)
        }
        Op::Chmod(f, mode) => {
            let attrs = SetAttrs {
                mode: Some(*mode),
                uid: Some(*mode % 3),
                ..Default::default()
            };
            let ino = find(fs, *f)?.0;
            fs.setattr(ino, &attrs).map(|()| ino)
        }
    }
}

/// Name, inode, size, owner and links, number of blocks, checksum of the data.
type Entry = (Vec<u8>, u64, u64, (u32, u32, u32, u32, u64), usize, u32);

/// All that a client can see, but the times.
fn all(fs: &Fs) -> Vec<Entry> {
    let mut out = Vec::new();
    let mut dirs = vec![ROOT_INO];
    while let Some(d) = dirs.pop() {
        for (name, ino, typ) in fs.readdir(d).unwrap() {
            let i = fs.getattr(ino).unwrap();
            let blocks = match typ {
                FTYPE_FILE => fs.debug_extent_blocks(ino).unwrap(),
                _ => Vec::new(),
            };
            // The start and the end; the rest is mostly holes.
            let ends = [0, i.size.saturating_sub(100_000)];
            let data = ends.map(|at| match typ {
                FTYPE_FILE => fs.read(ino, at, 100_000).unwrap(),
                _ => Vec::new(),
            });
            let sum = churnfs_core::checksum::checksum32(&data.concat());
            let owner = (i.mode, i.uid, i.gid, i.nlink, i.parent);
            out.push((name, ino, i.size, owner, blocks.len(), sum));
            if typ == FTYPE_DIR {
                dirs.push(ino);
            }
        }
    }
    out
}

/// The changes in the order of their numbers: the new inode, how many change
/// values, and a checksum of the operation. None: a barrier.
#[derive(Default)]
struct Log(Mutex<Vec<Option<(u64, u64, u32)>>>);

impl Log {
    fn push(&self, seq: u64, what: Option<(u64, u64, u32)>) {
        let mut all = self.0.lock().unwrap();
        all.push(what);
        assert_eq!(seq, all.len() as u64);
    }
}

impl ChangeLog for Log {
    fn record(&self, seq: u64, head: &[u8], data: &[u8]) {
        let record = [head, data].concat();
        let r = Record::decode(&record).unwrap();
        let op = churnfs_core::checksum::checksum32(format!("{:?}", r.op).as_bytes());
        self.push(seq, Some((r.ino, r.next - r.first, op)));
    }
    fn barrier(&self, seq: u64) {
        self.push(seq, None);
    }
}

/// A new volume, still empty.
fn new_volume(blocks: u64) -> MemObjectStore {
    let store = Arc::new(MemObjectStore::new());
    drop(create_volume(store.clone(), "r", test_id("v"), "n1", blocks).unwrap());
    common::copy_of(&store)
}

fn volume(store: MemObjectStore) -> (Fs, Arc<FaultBucket>, Arc<ObjectVolume>) {
    let net = Arc::new(FaultBucket::new(Arc::new(store)));
    let (mut fs, sink) = open_volume(net.clone(), "r", test_id("v"), "n1").unwrap();
    for uid in 0..3 {
        fs.set_quota(uid, 1 << 21).unwrap();
    }
    // Trees of several levels: many names, and files of many extents.
    for d in 1..=4 {
        apply(&mut fs, &Op::Mkdir(0, d)).unwrap();
    }
    for (d, n) in (0..5).flat_map(|d| (5..30).map(move |n| (d, n))) {
        apply(&mut fs, &Op::Create(d, n, None)).unwrap();
    }
    for i in 0..4000 {
        let file = (i % 5, 5 + i % 3);
        let write = Op::Write(file, (i * 7919 % 4001) * 3 * BLOCK, 10, None);
        apply(&mut fs, &write).unwrap();
    }
    // And some of several blocks, in front of the others.
    for i in 0..40 {
        let file = (i % 5, 5 + i % 3);
        let write = Op::Write(file, i * 30 * BLOCK, 20 * BLOCK as usize, None);
        apply(&mut fs, &write).unwrap();
    }
    assert!(fs.debug_join_extents(4).unwrap() > 100);
    fs.commit().unwrap();
    sink.wait_gc();
    (fs, net, sink)
}

/// The same requests to a volume of which nothing stays in memory, without
/// waiting under the lock, and to one as before. Between two tries others may
/// change things, and some requests are given up. Each change is in the log
/// once, however often it began. Returns the most fetches of one request, and
/// how many were refused for lack of space.
fn model(seed: u64, blocks: u64, steps: usize) -> (usize, usize) {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    // Copies of one, so that both have the same key for the hash of names, and
    // the same trees.
    let new = new_volume(blocks);
    let (mut cold, net, sink) = volume(common::copy_of(&new));
    let (mut warm, _net, warm_sink) = volume(new);
    let logs = [(); 2].map(|()| Arc::new(Log::default()));
    cold.set_change_log(logs[0].clone()).unwrap();
    warm.set_change_log(logs[1].clone()).unwrap();
    cold.set_node_cache_cap(1);
    sink.device().set_cache_segments(0);
    let (mut most, mut refused, mut failed) = (0, 0, 0);
    for step in 0..steps {
        let op = match blocks < 1 << 20 && rng.below(6) == 0 {
            // Fill it up again.
            true => Op::Write((0, 5), rng.below(1 << 30), 150 * BLOCK as usize, None),
            false => random_op(&mut rng),
        };
        let ctx = |op: &Op| format!("seed {seed}, step {step}, {op:?}");
        if step % 3 == 0 {
            // Commits with several short segments, which go into a pack.
            cold.debug_close_segment();
            warm.debug_close_segment();
        }
        if rng.below(4) == 0 {
            let nth = 1 + rng.below(20) as usize;
            net.fail_nth(BucketOp::SegmentRead, "", nth, Fault::Broken);
        }
        let mut given_up = 0;
        let (got, fetches) = change(
            &mut cold,
            &net,
            |fs| apply(fs, &op),
            |fs| {
                if rng.below(4) > 0 {
                    return;
                }
                // Another request is served first.
                let other = random_op(&mut rng);
                let (got, _) = change(fs, &net, |fs| apply(fs, &other), |_| ());
                // One that is given up has changed nothing.
                given_up += got.is_none() as usize;
                let want = got.as_ref().map(|_| apply(&mut warm, &other));
                assert_eq!(format!("{got:?}"), format!("{want:?}"), "{}", ctx(&other));
            },
        );
        net.heal();
        failed += given_up + got.is_none() as usize;
        let want = got.as_ref().map(|_| apply(&mut warm, &op));
        assert_eq!(format!("{got:?}"), format!("{want:?}"), "{}", ctx(&op));
        let [log, other] = logs.each_ref().map(|l| l.0.lock().unwrap());
        assert!(*log == *other, "{}", ctx(&op));
        drop((log, other));
        most = most.max(fetches);
        refused += matches!(got, Some(Err(FsError::NoSpace))) as usize;
        match rng.below(40) {
            0..=9 => {
                for (fs, sink) in [(&mut cold, &sink), (&mut warm, &warm_sink)] {
                    fs.commit().unwrap();
                    sink.wait_gc();
                }
            }
            10 => {
                let snaps = cold.snapshot_list().unwrap();
                assert_eq!(warm.snapshot_list().unwrap(), snaps);
                if let [(id, _), _, ..] = snaps[..] {
                    cold.snapshot_delete(id).unwrap();
                    warm.snapshot_delete(id).unwrap();
                } else {
                    let create = |fs: &mut Fs| fs.snapshot_create(b"s");
                    let (got, _) = change(&mut cold, &net, create, |_| ());
                    let want = Some(create(&mut warm));
                    assert_eq!(format!("{got:?}"), format!("{want:?}"));
                }
            }
            _ => {}
        }
    }
    assert_eq!(cold.free_block_count(), warm.free_block_count());
    assert!(all(&cold) == all(&warm), "seed {seed}");
    cold.check().unwrap();
    warm.check().unwrap();
    let extents = |fs: &Fs| -> usize { all(fs).iter().map(|f| f.4).sum() };
    let packs = sink.stats().packs;
    let logged = logs[0].0.lock().unwrap().len();
    assert!(logged > steps / 10, "{logged} changes");
    eprintln!(
        "seed {seed}: {most} fetches, {refused} refused, {failed} given up, {} extents, {packs} packs",
        extents(&cold)
    );
    // How many there are depends on which request the random faults hit, and
    // on the random key for names.
    assert!(failed > 5, "{failed} given up");
    assert!(packs > 3, "{packs} packs");
    (most, refused)
}

fn models(seeds: std::ops::Range<u64>, blocks: u64, steps: usize) -> Vec<(usize, usize)> {
    std::thread::scope(|s| {
        let run = |seed| s.spawn(move || model(seed, blocks, steps));
        let all: Vec<_> = seeds.map(run).collect();
        all.into_iter().map(|m| m.join().unwrap()).collect()
    })
}

#[test]
fn no_change_asks_the_store_under_the_lock() {
    for (most, _) in models(0..4, 1 << 20, 500) {
        assert!((4..=40).contains(&most), "{most} fetches");
    }
}

/// The store does not have the object of one block that a change needs,
/// whichever it is. The change fails before its first step, nothing else does,
/// and the next one works.
#[test]
fn a_missing_object_stops_a_change_before_its_first_step() {
    let (mut fs, net, sink) = volume(new_volume(1 << 20));
    sink.set_gc_policy(GcPolicy {
        compact_live_percent: 0,
        ..sink.gc_policy()
    });
    sink.device().set_cache_segments(0);
    let mut rng = Rng(5);
    // How often each kind of change went wrong, and how often not.
    let mut kinds: HashMap<String, (usize, usize)> = HashMap::new();
    for step in 0..400 {
        let op = random_op(&mut rng);
        let name = format!("{op:?}");
        let (lost, done) = kinds
            .entry(name.split('(').next().unwrap().into())
            .or_default();
        for nth in 1.. {
            fs.set_node_cache_cap(1);
            let (gets, free) = (net.calls(BucketOp::SegmentRead), fs.free_block_count());
            net.fail_nth(BucketOp::SegmentRead, "", nth, Fault::Missing);
            let (got, _) = change(&mut fs, &net, |fs| apply(fs, &op), |_| ());
            let hit = net.calls(BucketOp::SegmentRead) - gets >= nth as u64;
            net.heal();
            match got.expect("a fetch fails only if the store does not answer") {
                Err(e @ FsError::Store(_)) => {
                    let e = io::Error::other(e);
                    assert!(hit && missing_object(&e).is_some(), "{op:?}: {e}");
                    assert_eq!(fs.free_block_count(), free, "{op:?}");
                    *lost += 1;
                }
                Err(FsError::HalfApplied(e)) => panic!("{op:?} was half done: {e}"),
                // No such name and the like.
                r => {
                    assert!(!hit, "{op:?} did without block {nth}");
                    *done += r.is_ok() as usize;
                    break;
                }
            }
        }
        if step % 10 == 0 {
            fs.commit().unwrap();
        }
    }
    eprintln!("{kinds:?}");
    assert_eq!(kinds.len(), 9);
    assert!(kinds.values().all(|(lost, done)| *lost > 0 && *done > 0));
    fs.commit().unwrap();
    fs.check().unwrap();
}

/// A write that runs out of space halfway cleans up after itself.
#[test]
fn a_full_disk_asks_no_store_under_the_lock() {
    // How many are refused in one volume depends on its random key for names.
    let refused: usize = models(10..14, 5500, 300).iter().map(|m| m.1).sum();
    assert!(refused > 5, "{refused} refused");
}

/// A write that makes one extent of several old ones takes entries out of the
/// tree, and so may need the neighbours of its nodes. Here every node has as few
/// entries as it may have.
#[test]
fn writes_that_join_extents_read_before_their_first_step() {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let blocks = 12_000;
    fs.debug_longest_extent(1);
    for off in (1..blocks).step_by(200) {
        fs.write(ino, off * BLOCK, &[1; 200 * BLOCK as usize])
            .unwrap();
    }
    fs.commit().unwrap();
    sink.wait_gc();
    drop((fs, sink));
    let (mut fs, sink) = open_volume(net.clone(), "r", test_id("v"), "n1").unwrap();
    sink.device().set_cache_segments(0);
    let mut rng = Rng(7);
    // Two files in turn, so that no extent can go on. In this tree the nodes
    // above the leaves end at the multiples of 1,764 blocks, so the extent just
    // before the second write is in another one than those that it replaces.
    let other = fs.create(ROOT_INO, b"g", 0o644, 0, 0).unwrap();
    for off in (1..=6).map(|k| k * 1764) {
        for (ino, off, n) in [(ino, off, 1), (other, off, 1), (ino, off + 1, 3)] {
            fs.set_node_cache_cap(1);
            let data = vec![2; (n * BLOCK) as usize];
            let write = |fs: &mut Fs| fs.write(ino, off * BLOCK, &data);
            change(&mut fs, &net, write, |_| ()).0.unwrap().unwrap();
        }
    }
    fs.commit().unwrap();
    for round in 0..300u64 {
        let off = rng.below(blocks - 40);
        // At once, or a few blocks in order.
        let (writes, n) = [(1, 1 + rng.below(40)), (8, 1), (4, 3)][rng.below(3) as usize];
        for i in 0..writes {
            fs.set_node_cache_cap(1);
            let data = vec![round as u8; (n * BLOCK) as usize];
            let write = |fs: &mut Fs| fs.write(ino, (off + i * n) * BLOCK, &data);
            change(&mut fs, &net, write, |_| ()).0.unwrap().unwrap();
        }
        if round % 4 == 0 {
            fs.commit().unwrap();
        }
    }
    sink.wait_gc();
    fs.check().unwrap();
}

/// Nothing reads the extent trees of the snapshots: an overwrite fetches no
/// more than without them, and a snapshot only a path of their own tree.
#[test]
fn many_snapshots_need_few_fetches() {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let write = |fs: &mut Fs, i: u64| fs.write(ino, 2 * i * BLOCK, &[1; BLOCK as usize]);
    for i in 0..4000 {
        write(&mut fs, i).unwrap();
    }
    for n in 0..300 {
        fs.snapshot_create(format!("s{n}").as_bytes()).unwrap();
        write(&mut fs, n * 13).unwrap();
        if n % 50 == 49 {
            // For the next snapshot numbers.
            fs.commit().unwrap();
        }
    }
    fs.commit().unwrap();
    sink.wait_gc();
    drop((fs, sink));
    let (mut fs, sink) = open_volume(net.clone(), "r", test_id("v"), "n1").unwrap();
    sink.wait_gc();
    sink.device().set_cache_segments(0);
    fs.set_node_cache_cap(1);
    let (done, fetches) = change(&mut fs, &net, |fs| write(fs, 7), |_| ());
    done.unwrap().unwrap();
    assert!(fetches <= 5, "{fetches} fetches");
    let create = |fs: &mut Fs| fs.snapshot_create(b"new");
    let (done, fetches) = change(&mut fs, &net, create, |_| ());
    done.unwrap().unwrap();
    assert!((1..=3).contains(&fetches), "{fetches} fetches");
    // Each snapshot is found by its own records.
    assert_eq!(fs.snapshot_list().unwrap().len(), 301);
}

/// A fork for the call and the uuid `n`.
fn fork(name: &[u8], n: u64) -> NewFork<'_> {
    NewFork {
        name,
        uuid: (n as u128).to_be_bytes(),
        by: MadeBy::Admin,
        call: n,
        ..Default::default()
    }
}

/// The calls for snapshots, with a tree of snapshots that is not in memory: each
/// says beforehand all that it reads. If one block of that is lost, whichever it
/// is, nothing was changed.
#[test]
fn calls_for_snapshots_read_before_their_first_step() {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap();
    let admin = |call: u16| {
        let mut id = [1; 16];
        id[..2].copy_from_slice(&call.to_le_bytes());
        SnapOrigin {
            by: MadeBy::Admin,
            call: id,
            ..Default::default()
        }
    };
    for n in 0..400u16 {
        let name = format!("s{n}");
        fs.snapshot_make(name.as_bytes(), &admin(n)).unwrap();
        if n % 50 == 49 {
            fs.commit().unwrap();
        }
    }
    // Names in several nodes. Of 20,000 some are next to each other.
    let mut keys: Vec<u64> = (1..20_000)
        .map(|n| {
            let name = format!("f{n}");
            fs.fork_add(200, &fork(name.as_bytes(), n)).unwrap().key
        })
        .collect();
    keys.sort();
    let next = |w: &&[u64]| w[0] + 1 == w[1];
    let together: Vec<[u64; 2]> = (keys.windows(2).filter(next))
        .map(|w| [w[0], w[1]])
        .collect();
    let alone = keys.windows(3).find(|w| w[0] + 1 < w[1] && w[1] + 1 < w[2]);
    let (alone, [first, second]) = (alone.unwrap()[1], together[together.len() / 2]);
    let uuid = |key| fs.fork_entry(key).unwrap().unwrap().uuid;
    let uuids = [alone, first, second].map(uuid);
    fs.commit().unwrap();
    sink.wait_gc();
    drop((fs, sink));
    let (mut fs, sink) = open_volume(net.clone(), "r", test_id("v"), "n1").unwrap();
    sink.wait_gc();
    sink.device().set_cache_segments(0);
    type Call<'a> = &'a dyn Fn(&mut Fs) -> Result<String, FsError>;
    let show = |m: Made| format!("{} {}", m.id, m.new);
    let added = |m: ForkMade| m.new.to_string();
    let remove = |fs: &mut Fs, key, i: usize| fs.fork_remove(key, &uuids[i]).map(|d| d.to_string());
    // How many names were added. Each has the number of those before it.
    let names = Cell::new(0);
    let add = |fs: &mut Fs, n: u64| {
        let name = format!("new{n}");
        fs.fork_add(200, &fork(name.as_bytes(), 30_000 + n))
            .map(added)
    };
    let calls: [(Call, Result<&str, &str>); 13] = [
        (
            &|fs| fs.snapshot_make(b"new", &admin(999)).map(show),
            Ok("465 true"),
        ),
        (
            &|fs| fs.snapshot_make(b"s9", &admin(9)).map(show),
            Ok("10 false"),
        ),
        (
            &|fs| fs.snapshot_make(b"s9", &admin(8)).map(show),
            Err("AlreadyExists"),
        ),
        (&|fs| add(fs, names.get()), Ok("true")),
        (&|fs| add(fs, names.get() - 1), Ok("false")),
        (
            &|fs| fs.fork_add(200, &fork(b"f7", 30_000)).map(added),
            Err("AlreadyExists"),
        ),
        // One goes, one becomes a free slot, and the last one goes with that.
        (&|fs| remove(fs, alone, 0), Ok("true")),
        (&|fs| remove(fs, first, 1), Ok("true")),
        (&|fs| remove(fs, second, 2), Ok("true")),
        (&|fs| remove(fs, second, 2), Ok("false")),
        (
            &|fs| fs.snapshot_drop(200).map(|d| d.to_string()),
            Err("NotEmpty"),
        ),
        (
            &|fs| fs.snapshot_drop(300).map(|d| d.to_string()),
            Ok("true"),
        ),
        (
            &|fs| fs.snapshot_drop(300).map(|d| d.to_string()),
            Ok("false"),
        ),
    ];
    let mut lost = 0;
    for (i, (call, want)) in calls.iter().enumerate() {
        for nth in 1.. {
            fs.set_node_cache_cap(1);
            let state = |fs: &Fs| (fs.change_counter(), fs.free_block_count());
            let (gets, before) = (net.calls(BucketOp::SegmentRead), state(&fs));
            net.fail_nth(BucketOp::SegmentRead, "", nth, Fault::Missing);
            let (got, fetches) = change(&mut fs, &net, |fs| call(fs), |_| ());
            let hit = net.calls(BucketOp::SegmentRead) - gets >= nth as u64;
            net.heal();
            match got.expect("a fetch fails only if the store does not answer") {
                Err(e @ FsError::Store(_)) => {
                    assert!(hit && missing_object(&io::Error::other(e)).is_some());
                    assert_eq!(state(&fs), before, "call {i}, block {nth}");
                    lost += 1;
                }
                r => {
                    // A search for a name also asks for the leaf that comes next,
                    // and often does not need it.
                    let searches = (3..6).contains(&i);
                    assert!(!hit || searches, "call {i} did without block {nth}: {r:?}");
                    let r = r.map_err(|e| format!("{e:?}"));
                    assert_eq!(r.as_deref().map_err(|e| &**e), *want, "call {i}");
                    // The levels of the tree, and then the records.
                    assert!(fetches <= 8, "call {i}: {fetches} fetches");
                    names.set(names.get() + u64::from(i == 3));
                    if !hit {
                        break;
                    }
                }
            }
        }
    }
    assert!(lost > 20, "{lost}");
    // A page of a list asks for all its records at once.
    fs.commit().unwrap();
    sink.wait_gc();
    fs.set_node_cache_cap(1);
    let (page, fetches) = change(&mut fs, &net, |fs| fs.snapshot_page(0, 1000), |_| ());
    let page = page.unwrap().unwrap();
    assert_eq!(page.len(), 400);
    let all = 19_999 - 3 + names.get() as u32;
    let forks = |e: &SnapEntry| if e.id == 200 { all } else { 0 };
    assert!(page.iter().all(|e| e.forks == forks(e)));
    assert!((1..=8).contains(&fetches), "{fetches} fetches");
    sink.device().set_cache_segments(8);
    fs.set_node_cache_cap(10_000);
    fs.check().unwrap();
}
