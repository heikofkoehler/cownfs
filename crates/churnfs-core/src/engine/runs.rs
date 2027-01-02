//! Extents of several blocks: which of them writes make, what reads, writes
//! and truncates do with them, and what `check` finds. Where a test needs them
//! at certain places, it joins blocks with [`Fs::debug_join_extents`].

use std::collections::{BTreeMap, BTreeSet};

use super::tests::{fill, give_back, test_volume, with_key, MemDevice};
use super::*;

const B: usize = BLOCK_SIZE;

/// An image or a volume, in memory.
fn new_fs(volume: bool, blocks: u64) -> (Fs, Arc<MemDevice>) {
    let dev = Arc::new(MemDevice::default());
    let fs = match volume {
        true => test_volume(blocks),
        false => with_key(Fs::format_on(dev.clone(), blocks).unwrap(), 1),
    };
    (fs, dev)
}

/// What the file block `off` holds at first.
fn content(off: u64) -> Vec<u8> {
    (0..B).map(|i| (off as usize * 31 + i) as u8 | 1).collect()
}

/// The extents of a file: first block in the file, and how many.
fn extents(fs: &Fs, ino: u64) -> Vec<(u64, u64)> {
    let all = fs.extents.to_sorted_vec().unwrap().into_iter();
    let all = all.filter(|(at, _)| at.ino == ino);
    all.map(|(at, ext)| (at.off, ext.len())).collect()
}

/// Where the file blocks of a file are.
fn places(fs: &Fs, ino: u64) -> BTreeMap<u64, u64> {
    let all = fs.extents.to_sorted_vec().unwrap().into_iter();
    let all = all.filter(|(at, _)| at.ino == ino);
    all.flat_map(|(at, ext)| (at.off..).zip(ext.blocks()))
        .collect()
}

/// A file with these extents in a new filesystem. Everything else is a hole.
fn file_of(fs: &mut Fs, runs: &[(u64, u64)]) -> (u64, Vec<u8>) {
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    // The first node of the tree, or it gets between the first blocks.
    fs.write(ino, 0, &[1]).unwrap();
    fs.truncate(ino, 0).unwrap();
    let mut want = Vec::new();
    for &(off, len) in runs {
        want.resize(off as usize * B, 0);
        let data: Vec<u8> = (off..off + len).flat_map(content).collect();
        fs.write(ino, want.len() as u64, &data).unwrap();
        want.extend(data);
    }
    fs.debug_join_extents(RUN).unwrap();
    assert_eq!(extents(fs, ino), runs);
    (ino, want)
}

/// How old the extents are that a test changes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Age {
    Open,
    Committed,
    /// In the open commit, and a snapshot has them.
    Pinned,
    Both,
}

impl Age {
    const ALL: [Age; 4] = [Age::Open, Age::Committed, Age::Pinned, Age::Both];

    /// Returns the snapshot.
    fn make(self, fs: &mut Fs) -> Option<u64> {
        if matches!(self, Age::Committed | Age::Both) {
            fs.commit().unwrap();
        }
        matches!(self, Age::Pinned | Age::Both).then(|| fs.snapshot_create(b"s").unwrap())
    }
}

/// All runs in a window: where they begin in it, and their length.
fn all_runs() -> impl Iterator<Item = (u64, u64)> {
    (0..RUN).flat_map(|at| (1..=RUN - at).map(move |len| (at, len)))
}

/// Every place of a run in its window, and every write to that window with
/// edges at and in the middle of blocks.
#[test]
fn every_write_to_every_run() {
    for (volume, age) in [false, true]
        .iter()
        .flat_map(|v| Age::ALL.map(|age| (*v, age)))
    {
        for (at, len) in all_runs() {
            for (from, to) in (0..8).flat_map(|a| (a + 1..=8).map(move |b| (a, b))) {
                let ctx =
                    format!("volume {volume}, {age:?}, run {at}+{len}, write {from}..{to} halves");
                // With neighbours in the windows before and behind.
                let runs = [(3, 1), (RUN + at, len), (2 * RUN, 1)];
                let (mut fs, _) = new_fs(volume, 512);
                let (ino, old) = file_of(&mut fs, &runs);
                let snap = age.make(&mut fs);
                let (had, count) = (places(&fs, ino), fs.file_blocks);

                let (from, to) = ((8 + from) * B / 2, (8 + to) * B / 2);
                let mut want = old.clone();
                want[from..to].fill(0xee);
                fs.write(ino, from as u64, &want[from..to].to_vec())
                    .unwrap();

                assert!(
                    fs.read(ino, 0, want.len() + 1).unwrap() == want,
                    "{ctx}: content"
                );
                for (from, to) in [(from, to), (from + 1, to + B), (from - B / 2, from + 1)] {
                    let to = to.min(want.len());
                    let got = fs.read(ino, from as u64, to - from).unwrap();
                    assert!(got == want[from..to], "{ctx}: read {from}..{to}");
                }
                // The blocks that it wrote moved, unless they were new.
                let written = (from / B) as u64..to.div_ceil(B) as u64;
                let now = places(&fs, ino);
                let keys: BTreeSet<u64> = had.keys().copied().chain(written.clone()).collect();
                assert!(
                    now.keys().eq(&keys),
                    "{ctx}: {now:?} has holes in other places"
                );
                for (off, blk) in &had {
                    let moved = written.contains(off) && age != Age::Open;
                    assert_eq!(now[off] != *blk, moved, "{ctx}: block {off}");
                }
                let new = (now.len() - had.len()) as u64;
                assert_eq!(fs.file_blocks, count + new, "{ctx}");
                if let Some(id) = snap {
                    let got = fs.snapshot_read(id, ino, 0, old.len() + 1).unwrap();
                    assert!(got == old, "{ctx}: the snapshot");
                }
                fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
                fs.unlink(ROOT_INO, b"f").unwrap();
                assert_eq!(fs.file_blocks, 0, "{ctx}");
            }
        }
    }
}

/// Every place of a run, and a truncate to, just below and just above every
/// block border. What comes back when the file grows is zero.
#[test]
fn every_truncate_of_every_run() {
    for (volume, age) in [false, true]
        .iter()
        .flat_map(|v| Age::ALL.map(|age| (*v, age)))
    {
        for (at, len) in all_runs() {
            let borders = (RUN as usize..=2 * RUN as usize).map(|off| off * B);
            for size in borders.flat_map(|n| [n - 1, n, n + 1]) {
                let ctx = format!("volume {volume}, {age:?}, run {at}+{len}, to {size} bytes");
                let runs = [(3, 1), (RUN + at, len), (2 * RUN, 2)];
                let (mut fs, _) = new_fs(volume, 512);
                let (ino, old) = file_of(&mut fs, &runs);
                let snap = age.make(&mut fs);
                let had = places(&fs, ino);

                fs.truncate(ino, size as u64).unwrap();
                fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
                let mut want = old[..size].to_vec();
                assert!(fs.read(ino, 0, old.len()).unwrap() == want, "{ctx}");
                let now = places(&fs, ino);
                let kept = had.keys().filter(|off| **off < size.div_ceil(B) as u64);
                assert!(now.keys().eq(kept), "{ctx}: {now:?}");
                for (off, blk) in now {
                    let moved = off == (size / B) as u64; // the one that it ends in
                    assert_eq!(had[&off] != blk, moved, "{ctx}: block {off}");
                }

                // Once more larger, by a truncate and by a write.
                fs.truncate(ino, old.len() as u64).unwrap();
                want.resize(old.len(), 0);
                assert!(fs.read(ino, 0, old.len() + 1).unwrap() == want, "{ctx}");
                fs.write(ino, old.len() as u64, b"end").unwrap();
                want.extend(b"end");
                assert!(fs.read(ino, 0, want.len() + 1).unwrap() == want, "{ctx}");
                if let Some(id) = snap {
                    let got = fs.snapshot_read(id, ino, 0, old.len() + 1).unwrap();
                    assert!(got == old, "{ctx}: the snapshot");
                }
                fs.check().unwrap_or_else(|e| panic!("{ctx}, larger: {e}"));
                fs.unlink(ROOT_INO, b"f").unwrap();
                assert_eq!(fs.file_blocks, 0, "{ctx}");
            }
        }
    }
}

/// Notes the blocks that are read.
#[derive(Default)]
struct Reads(MemDevice, Mutex<BTreeSet<u64>>);

impl BlockDevice for Reads {
    fn block_count(&self) -> u64 {
        self.0.block_count()
    }
    fn read_block(&self, n: u64, buf: &mut crate::Block) -> io::Result<()> {
        self.1.lock().unwrap().insert(n);
        self.0.read_block(n, buf)
    }
    fn write_block(&self, n: u64, buf: &crate::Block) -> io::Result<()> {
        self.0.write_block(n, buf)
    }
    fn sync(&self) -> io::Result<()> {
        self.0.sync()
    }
}

/// An extent that begins before the first block, or goes on behind the last,
/// costs no node more than the keys of these blocks. Only a write that makes one
/// extent of several may need the neighbour of a node that gets too short.
#[test]
fn reads_and_writes_need_only_the_nodes_of_their_blocks() {
    for (most, longest) in [(1, 1), (RUN, RUN), (1, RUN)] {
        let dev = Arc::new(Reads::default());
        let mut fs = with_key(Fs::format_on(dev.clone(), 1 << 14).unwrap(), 1);
        fs.debug_longest_extent(most);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        let blocks = 1000 * most;
        let data = vec![1; blocks as usize * B];
        fs.write(ino, 0, &data).unwrap();
        fs.debug_join_extents(most).unwrap();
        fs.debug_longest_extent(longest);
        fs.commit().unwrap();
        fs.ensure_pinned().unwrap();
        let all = fs.extents.verify().unwrap();
        let all: BTreeSet<u64> = all.iter().map(|id| id.idx).collect();
        assert!(all.len() > 10);
        let nodes = |f: &dyn Fn()| {
            fs.set_node_cache_cap(1); // and no clean one stays
            dev.1.lock().unwrap().clear();
            f();
            &*dev.1.lock().unwrap() & &all
        };
        let mut joins = 0;
        for off in 0..blocks - 1 {
            for n in 1..=2 {
                let ctx = format!("{n} blocks at {off}, up to {most} each");
                let key = |off| ExtentKey { ino, off };
                let want = nodes(&|| {
                    fs.extents.range(&key(off), &key(off + n - 1)).unwrap();
                });
                let read = nodes(&|| {
                    fs.read(ino, off * B as u64, n as usize * B).unwrap();
                });
                assert_eq!(read, want, "{ctx}");
                let plan = || fs.plan_write(ino, (off, off + n - 1), data.len() as u64);
                let write = nodes(&|| fs.extents.foresee(&plan().unwrap().1).unwrap());
                let (_, steps) = plan().unwrap();
                if steps.iter().any(|s| matches!(s, Step::Join(..))) {
                    assert!(write.is_superset(&want), "{ctx}");
                    assert!(write.len() <= want.len() + 1, "{ctx}");
                    joins += 1;
                } else {
                    assert_eq!(write, want, "{ctx}");
                }
            }
        }
        // Two blocks in one window, three times in each.
        assert_eq!(joins, if most < longest { blocks * 3 / 4 } else { 0 });
    }
}

/// A filesystem where the next eight data blocks follow each other, with the
/// empty files `f` and `g`.
fn ready(volume: bool) -> (Fs, [u64; 2]) {
    let (mut fs, _) = new_fs(volume, 1 << 14);
    let files = [&b"f"[..], b"g", b"h"].map(|name| {
        let ino = fs.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &[1]).unwrap();
        ino
    });
    let [f, g, h] = files;
    fs.truncate(f, 0).unwrap();
    fs.truncate(g, 0).unwrap();
    fs.commit().unwrap();
    // Copies the tree nodes that the next writes change. Four of the eight
    // blocks that go beside the nodes are used up, so that a window of a file
    // is beside them or not.
    fs.write(h, 0, &[2; RUN as usize * B]).unwrap();
    fs.truncate(f, 1).unwrap();
    fs.truncate(g, 1).unwrap();
    (fs, [f, g])
}

/// Which extents writes of whole blocks make, in the order given.
#[test]
fn writes_make_extents_of_several_blocks() {
    let whole: Vec<(u64, u64)> = (0..4).map(|w| (w * RUN, RUN)).collect();
    for volume in [false, true] {
        let write = |fs: &mut Fs, ino, off: u64, n: u64| {
            fs.write(ino, off * B as u64, &vec![off as u8; n as usize * B])
                .unwrap()
        };
        let (mut fs, [f, _]) = ready(volume);
        write(&mut fs, f, 0, 16);
        assert_eq!(extents(&fs, f), whole, "volume {volume}, at once");
        fs.check().unwrap();

        // In small writes the extent before grows, in one commit.
        for n in [1, 2, 3] {
            let (mut fs, [f, _]) = ready(volume);
            let parts = (0..16).step_by(n as usize);
            parts.for_each(|off| write(&mut fs, f, off, n.min(16 - off)));
            assert_eq!(extents(&fs, f), whole, "volume {volume}, {n} at a time");
            fs.check().unwrap();
        }

        // Two files in turn, with one block and with a whole window each.
        for n in [1, RUN] {
            let (mut fs, files) = ready(volume);
            for off in (0..16).step_by(n as usize) {
                files.iter().for_each(|ino| write(&mut fs, *ino, off, n));
            }
            let want: Vec<_> = (0..16 / n).map(|i| (i * n, n)).collect();
            for ino in files {
                assert_eq!(extents(&fs, ino), want, "volume {volume}, {n} in turn");
            }
            fs.check().unwrap();
        }

        // A commit and a snapshot begin new segments. In an image the next
        // block may be free, and then the extent grows.
        for snapshot in [false, true] {
            let (mut fs, [f, _]) = ready(volume);
            write(&mut fs, f, 0, 2);
            match snapshot {
                true => drop(fs.snapshot_create(b"s").unwrap()),
                false => fs.commit().unwrap(),
            }
            write(&mut fs, f, 2, 2);
            if volume {
                assert_eq!(extents(&fs, f), [(0, 2), (2, 2)], "snapshot {snapshot}");
            }
            fs.check().unwrap();
        }
    }
}

/// All ways to have extents and holes in one window.
fn all_windows() -> Vec<Vec<(u64, u64)>> {
    let mut all = vec![vec![]];
    for off in 0..RUN {
        let goes_on = |runs: &Vec<(u64, u64)>| runs.last().is_some_and(|(at, n)| at + n == off);
        let longer = all.iter().filter(|runs| goes_on(runs)).cloned();
        let longer = longer.map(|mut runs| {
            runs.last_mut().unwrap().1 += 1;
            runs
        });
        let longer: Vec<_> = longer.collect();
        let begun = all.iter().cloned().map(|mut runs| {
            runs.push((off, 1));
            runs
        });
        let begun: Vec<_> = begun.collect();
        all.extend(longer.into_iter().chain(begun));
    }
    all
}

/// Every write of whole blocks to a window with every set of extents. What it
/// moves becomes one extent, and the others keep what they have.
#[test]
fn every_overwrite_of_several_extents() {
    let windows = all_windows();
    assert_eq!(windows.len(), 34);
    for (volume, age) in [false, true]
        .iter()
        .flat_map(|v| Age::ALL.map(|age| (*v, age)))
    {
        for runs in &windows {
            for (from, n) in all_runs() {
                let ctx = format!("volume {volume}, {age:?}, {runs:?}, write {from}+{n}");
                let (mut fs, [ino, _]) = ready(volume);
                // With neighbours in the windows before and behind. From the
                // last to the first, so that none goes on with the one before.
                let all: Vec<_> = runs.iter().map(|(at, n)| (RUN + at, *n)).collect();
                let all = [vec![(3, 1)], all, vec![(2 * RUN, 1)]].concat();
                for &(off, n) in all.iter().rev() {
                    let data: Vec<u8> = (off..off + n).flat_map(content).collect();
                    fs.write(ino, off * B as u64, &data).unwrap();
                }
                assert_eq!(extents(&fs, ino), all, "{ctx}");
                let old = fs.read(ino, 0, 20 * B).unwrap();
                let snap = age.make(&mut fs);
                let (had, count) = (places(&fs, ino), fs.file_blocks);

                let written = RUN + from..RUN + from + n;
                let mut want = old.clone();
                let bytes = written.start as usize * B..written.end as usize * B;
                want[bytes.clone()].fill(0xee);
                fs.write(ino, bytes.start as u64, &want[bytes]).unwrap();
                assert!(fs.read(ino, 0, 20 * B).unwrap() == want, "{ctx}: content");

                let (now, parts) = (places(&fs, ino), extents(&fs, ino));
                let keys: BTreeSet<u64> = had.keys().copied().chain(written.clone()).collect();
                assert!(now.keys().eq(&keys), "{ctx}: {now:?}");
                for (off, blk) in &had {
                    let moved = written.contains(off) && age != Age::Open;
                    assert_eq!(now[off] != *blk, moved, "{ctx}: block {off}");
                }
                assert_eq!(fs.file_blocks, count + (now.len() - had.len()) as u64);
                // The free blocks of an image need not follow each other.
                if age != Age::Open && volume {
                    let rest = all.iter().flat_map(|&(at, n)| {
                        let front = at..written.start.min(at + n);
                        let behind = written.end.max(at)..at + n;
                        [front, behind].map(|r| (r.start, r.end.saturating_sub(r.start)))
                    });
                    let rest = rest.filter(|(_, n)| *n > 0);
                    let want: BTreeSet<_> = rest.chain([(written.start, n)]).collect();
                    assert!(parts.iter().eq(&want), "{ctx}: {parts:?}");
                }
                if let Some(id) = snap {
                    let got = fs.snapshot_read(id, ino, 0, 20 * B).unwrap();
                    assert!(got == old, "{ctx}: the snapshot");
                }
                fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
            }
        }
    }
}

/// An extent ends with its segment, also if the next number is free and begins
/// the next one.
#[test]
fn a_segment_ends_inside_a_window() {
    let left = |fs: &Fs| {
        let shared = fs.shared.lock().unwrap();
        shared.space.bump().unwrap().left_for_data()
    };
    for at_once in [false, true] {
        for k in 1..RUN {
            let (mut fs, [f, g]) = ready(true);
            fs.write(g, 0, &[1; 20 * B]).unwrap();
            let mut off = 20;
            while left(&fs) > k {
                fs.write(g, off * B as u64, &[1; B]).unwrap();
                off += 1;
            }
            let n = if at_once { RUN } else { 1 };
            for off in (0..RUN).step_by(n as usize) {
                fs.write(f, off * B as u64, &vec![2; n as usize * B])
                    .unwrap();
            }
            let blocks = places(&fs, f);
            assert_eq!((blocks[&(k - 1)] + 1) % 512, 0);
            assert_eq!(blocks[&k], blocks[&(k - 1)] + 1, "nothing is between them");
            assert_eq!(
                extents(&fs, f),
                [(0, k), (k, RUN - k)],
                "at once: {at_once}"
            );
            fs.check().unwrap();
            fs.commit().unwrap();
            fs.check().unwrap();
        }
    }
}

/// A volume whose writes make extents of up to `longest` blocks.
fn volume_of(longest: u64) -> Fs {
    let (mut fs, _) = new_fs(true, 1 << 30);
    fs.debug_longest_extent(longest);
    fs
}

/// A file of `blocks` blocks, written in order.
fn in_order(fs: &mut Fs, blocks: u64, per_write: u64, per_commit: u64) -> u64 {
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let data = vec![1; per_write as usize * B];
    for off in (0..blocks).step_by(per_write as usize) {
        fs.write(ino, off * B as u64, &data).unwrap();
        if (off + per_write) % per_commit == 0 {
            fs.commit().unwrap();
        }
    }
    ino
}

/// `n` more random overwrites of one block in that file, 1,000 per commit.
fn overwrite(fs: &mut Fs, ino: u64, blocks: u64, n: u64, x: &mut u64) {
    for i in 1..=n {
        *x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let off = (*x >> 30) % blocks;
        fs.write(ino, off * B as u64, &[2; B]).unwrap();
        if i % 1000 == 0 {
            fs.commit().unwrap();
        }
    }
}

/// Files of one block, or with `mixed` four of ten with 2 to 16. 1,000 in each
/// directory and commit.
fn small_files(fs: &mut Fs, files: u64, mixed: bool) {
    let (mut x, mut dir) = (1u64, ROOT_INO);
    for i in 0..files {
        if i % 1000 == 0 {
            let name = format!("d{i}");
            dir = fs.mkdir(ROOT_INO, name.as_bytes(), 0o755, 0, 0).unwrap();
        }
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let blocks = match mixed && (x >> 40) % 10 >= 6 {
            true => 2 + (x >> 50) % 15,
            false => 1,
        };
        let ino = fs.create(dir, format!("{i}").as_bytes(), 0o644, 0, 0);
        fs.write(ino.unwrap(), 0, &vec![1; blocks as usize * B])
            .unwrap();
        if i % 1000 == 999 {
            fs.commit().unwrap();
        }
    }
}

/// The reason for all this. The rule of plan item 5.10: volumes written in
/// order need at least 2.5 times fewer nodes, and the others at most 5% more.
#[test]
fn nodes_of_the_extent_tree() {
    const BLOCKS: u64 = 1 << 14;
    let nodes = |make: &dyn Fn(&mut Fs)| {
        [1, RUN].map(|longest| {
            let mut fs = volume_of(longest);
            make(&mut fs);
            fs.check().unwrap();
            fs.extents.nodes().unwrap()
        })
    };
    let [old, new] = nodes(&|fs| {
        in_order(fs, BLOCKS, 16, 256);
    });
    assert!(2 * old >= 5 * new, "in order: {old}, now {new}");
    let [old, new] = nodes(&|fs| small_files(fs, 20_000, false));
    assert!(100 * new <= 105 * old, "files of a block: {old}, now {new}");
    let [old, new] = nodes(&|fs| {
        let ino = in_order(fs, BLOCKS, 16, 256);
        overwrite(fs, ino, BLOCKS, 2 * BLOCKS, &mut 1);
    });
    assert!(100 * new <= 105 * old, "overwritten: {old}, now {new}");
}

/// Not a check but a measurement, for docs/benchmark.md.
#[test]
#[ignore = "a measurement, takes minutes"]
fn measure_the_extent_tree() {
    const BLOCKS: u64 = 1 << 18; // 1 GiB
    let show = |longest: u64, what: &str, fs: &Fs, t: std::time::Instant, ops: u64| {
        let us = t.elapsed().as_secs_f64() * 1e6 / ops as f64;
        let (nodes, blocks) = (fs.extents.nodes().unwrap(), fs.file_blocks);
        let bytes = (nodes * B as u64) as f64 / blocks as f64;
        println!(
            "up to {longest}: {what}: {nodes} nodes, {bytes:.1} bytes per block, {us:.1} us each"
        );
    };
    let now = std::time::Instant::now;
    for longest in [1, RUN] {
        let show = |what: &str, fs: &Fs, t, ops| show(longest, what, fs, t, ops);
        for (what, per_write, per_commit) in [
            ("in order, 64 KiB, commits of 64 KiB", 16, 16),
            ("in order, 64 KiB, commits of 64 MiB", 16, 1 << 14),
            ("in order, 4 KiB, commits of 4 MiB", 1, 1 << 10),
        ] {
            let (mut fs, t) = (volume_of(longest), now());
            in_order(&mut fs, BLOCKS, per_write, per_commit);
            show(what, &fs, t, BLOCKS / per_write);
        }
        for (what, mixed) in [("files of one block", false), ("mixed files", true)] {
            let (mut fs, t) = (volume_of(longest), now());
            small_files(&mut fs, 120_000, mixed);
            show(what, &fs, t, 120_000);
        }
        let (mut fs, t) = (volume_of(longest), now());
        let ino = in_order(&mut fs, BLOCKS, 256, 1 << 14);
        show("in order, 1 MiB, commits of 64 MiB", &fs, t, BLOCKS / 256);
        let (mut done, mut x) = (0, 1);
        for percent in [10, 50, 100, 200, 400, 800] {
            let (n, t) = (BLOCKS * percent / 100 - done, now());
            overwrite(&mut fs, ino, BLOCKS, n, &mut x);
            done += n;
            let what = format!("then random overwrites of {percent}%");
            show(&what, &fs, t, n);
        }
        fs.commit().unwrap();
        let t = now();
        for off in (0..BLOCKS).step_by(256) {
            let data = vec![3; 256 * B];
            fs.write(ino, off * B as u64, &data).unwrap();
        }
        show("then all once more, 1 MiB", &fs, t, BLOCKS / 256);
    }
}

/// Each kind of change that a piece of a write makes in the tree, with 0, 1, 2,
/// ... free blocks: it is done, or every block is where it was and the new ones
/// are free. A whole write does not get here, since data leaves enough blocks
/// for the tree.
#[test]
fn a_piece_without_space_changes_no_block() {
    /// What the window has, and the file blocks that are written there. The
    /// last says if they follow the block before them.
    type Case = (&'static [(u64, u64)], (u64, u64), bool);
    const CASES: [Case; 7] = [
        (&[], (0, 4), false),
        (&[(0, 2)], (2, 2), true),
        (&[(0, 4)], (1, 2), false),
        (&[(0, 1), (1, 1), (2, 2)], (0, 3), false),
        (&[(0, 2), (2, 2)], (1, 2), false),
        (&[(0, 1), (1, 1), (2, 1), (3, 1)], (0, 4), false),
        (&[(0, 1), (1, 1), (2, 1), (3, 1)], (1, 3), true),
    ];
    /// The window, and how many entries the file has before the piece. The last
    /// leaf of the last one is full, so one entry more splits it.
    const PLACES: [(u64, usize); 3] = [(0, 90), (15, 90), (30, 124)];
    let (mut refused, mut most) = ([0; 7], [0; 3]);
    for (volume, c) in [false, true]
        .iter()
        .flat_map(|v| (0..7).map(move |c| (*v, c)))
    {
        let (old, (from, n), follows) = CASES[c];
        if volume && follows {
            continue; // only in the open commit, where the leaf may change in place
        }
        for (place, free) in (0..3).flat_map(|p| (0..7).map(move |free| (p, free))) {
            let (at, entries) = (PLACES[place].0 * RUN, PLACES[place].1);
            let ctx = format!("volume {volume}, case {c}, window at {at}, {free} free");
            let (mut fs, [ino, _]) = ready(volume);
            fs.truncate(ino, 50 * RUN * B as u64).unwrap();
            fs.debug_longest_extent(1);
            let others = (0..).filter(|off| window(*off) != at && off % RUN < 3);
            for off in others.take(entries - old.len()) {
                fs.write(ino, off * B as u64, &[1; B]).unwrap();
            }
            fs.debug_longest_extent(RUN);
            for &(off, n) in old.iter().rev() {
                let data = vec![1; n as usize * B];
                fs.write(ino, (at + off) * B as u64, &data).unwrap();
            }
            let have = extents(&fs, ino).into_iter();
            let have = have.filter(|(off, _)| window(*off) == at);
            assert!(have.eq(old.iter().map(|(off, n)| (at + off, *n))), "{ctx}");
            assert_eq!(fs.extents.height().unwrap(), 2);
            fs.commit().unwrap();
            fs.ensure_pinned().unwrap();
            let (had, count) = (places(&fs, ino), fs.file_blocks);

            // In an image all from block 9,000 on are free.
            let hint = match follows {
                true => had[&(at + from - 1)] + 1,
                false => 9_000,
            };
            let run = fs.alloc_data(n, Some(hint)).unwrap();
            assert_eq!(run.end - run.start, n, "{ctx}");
            assert!(volume || run.start == hint, "{ctx}");
            for blk in run.clone() {
                fs.write_block(blk, &[5; B]).unwrap();
            }
            let sums = vec![crate::checksum::checksum32(&[5; B]); n as usize];
            let taken = fill(&fs, free);
            let key = ExtentKey {
                ino,
                off: at + from,
            };
            let r = fs.point_run(&key, Extent::run(run.start, &sums));
            let (now, parts) = (places(&fs, ino), extents(&fs, ino));
            match r {
                Ok(()) => {
                    let mut moved = had.clone();
                    moved.extend((key.off..).zip(run));
                    assert_eq!(now, moved, "{ctx}");
                    let first = key.off - follows as u64;
                    let one = |&(at, len): &(u64, u64)| at <= first && at + len >= key.off + n;
                    assert!(parts.iter().any(one), "{ctx}: {parts:?}");
                    assert_eq!(fs.file_blocks, now.len() as u64 + 4, "{ctx}");
                }
                Err(FsError::NoSpace) => {
                    assert!(free < 6, "{ctx}: no space");
                    assert_eq!((now, fs.file_blocks), (had, count), "{ctx}");
                    refused[c] += 1;
                    most[place] = most[place].max(free);
                }
                Err(e) => panic!("{ctx}: {e}"),
            }
            give_back(&fs, taken);
            fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
            fs.commit().unwrap();
            fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
        }
    }
    assert!(refused.iter().all(|n| *n > 0), "{refused:?}");
    assert!(most[2] > most[0], "no leaf was split: {most:?}");
}

/// Whole writes that make one extent of several, when about as many blocks are
/// free as data must leave. What a refused one has done is the front of it.
#[test]
fn no_write_on_a_full_disk_leaves_a_block_that_nothing_refers_to() {
    let (mut done, mut refused, mut halfway) = (0, 0, 0);
    for (volume, committed) in [(false, false), (false, true), (true, false), (true, true)] {
        for (from, to) in [(0, 4), (1, 3), (0, 9), (3, 6), (2, 20)] {
            for more in (0..32).step_by(2) {
                let ctx = format!(
                    "volume {volume}, committed {committed}, {from}..{to}, {more} more blocks"
                );
                let (mut fs, [ino, _]) = ready(volume);
                fs.debug_longest_extent(1);
                fs.write(ino, 0, &[3; 90 * B]).unwrap();
                fs.debug_longest_extent(RUN);
                if committed {
                    fs.commit().unwrap();
                } else {
                    fs.snapshot_create(b"s").unwrap();
                }
                // In the open commit, so this one stays where it is.
                fs.write(ino, 5 * B as u64, &[3; B]).unwrap();
                let taken = fill(&fs, fs.tree_reserve().unwrap() + more);
                let data = vec![4; (to - from) * B];
                let r = fs.write(ino, (from * B) as u64, &data);
                fs.check_writable().unwrap();
                give_back(&fs, taken);
                let got = fs.read(ino, 0, 90 * B).unwrap();
                let new = got.iter().filter(|b| **b == 4).count();
                match r {
                    Ok(()) => {
                        assert_eq!(new, data.len(), "{ctx}");
                        done += 1;
                    }
                    Err(FsError::NoSpace) => {
                        assert!(new < data.len() && new % B == 0, "{ctx}");
                        halfway += (new > 0) as u64;
                        refused += 1;
                    }
                    Err(e) => panic!("{ctx}: {e}"),
                }
                assert!(got[from * B..][..new].iter().all(|b| *b == 4), "{ctx}");
                fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
                fs.commit().unwrap();
                fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
            }
        }
    }
    let all = format!("{done} done, {refused} refused, {halfway} of them halfway");
    assert!(done > 50 && refused > 50 && halfway > 20, "{all}");
}

/// A snapshot keeps the one block that was overwritten, and the others stay
/// shared. A second write changes the new block in place.
#[test]
fn a_snapshot_keeps_only_the_block_that_was_overwritten() {
    let (mut fs, _) = new_fs(true, 1 << 16);
    let (ino, _) = file_of(&mut fs, &[(0, RUN)]);
    fs.commit().unwrap();
    fs.snapshot_create(b"s").unwrap();
    fs.commit().unwrap();
    let had = places(&fs, ino);
    fs.write(ino, 2 * B as u64, &[7; B]).unwrap();
    let left = fs.shared.lock().unwrap().left.clone();
    let data: Vec<u64> = (left.into_iter().map(|(_, blk)| blk))
        .filter(|blk| had.values().any(|have| have == blk))
        .collect();
    assert_eq!(data, [had[&2]]);
    fs.commit().unwrap();
    fs.check().unwrap(); // and it is on the list of the snapshot
    assert_eq!(extents(&fs, ino), [(0, 2), (2, 1), (3, 1)]);

    fs.write(ino, B as u64, &[8; B]).unwrap();
    let once = places(&fs, ino);
    fs.write(ino, B as u64, &[9; B]).unwrap();
    assert_eq!(places(&fs, ino), once);
    fs.check().unwrap();
}

/// Each block of a run has its own checksum.
#[test]
fn damage_in_one_block_leaves_the_others_readable() {
    for volume in [false, true] {
        for bad in 0..RUN {
            let (mut fs, _) = new_fs(volume, 1 << 16);
            let (ino, want) = file_of(&mut fs, &[(0, RUN)]);
            fs.commit().unwrap();
            let blk = places(&fs, ino)[&bad];
            fs.write_block(blk, &[3; B]).unwrap();
            for off in 0..RUN {
                let got = fs.read(ino, off * B as u64, B);
                match off == bad {
                    true => assert!(matches!(got, Err(FsError::Corrupt(_))), "{got:?}"),
                    false => assert!(got.unwrap() == want[off as usize * B..][..B]),
                }
            }
            assert!(fs.read(ino, 0, want.len()).is_err());
        }
    }
}

/// Overwrite one block of a run with 0, 1, 2, ... free blocks, in a tree
/// whose only node is full or nearly so: then either it is done, or every
/// block is where it was.
#[test]
fn a_split_without_space_changes_no_block() {
    let full = 2 * T_EXTENT as u64 - 1;
    let mut halfway = BTreeSet::new();
    for (volume, entries, i) in [false, true]
        .iter()
        .flat_map(|v| (full - 2..=full).map(move |n| (*v, n)))
        .flat_map(|(v, n)| (0..RUN).map(move |i| (v, n, i)))
    {
        for free in 0..12 {
            let ctx = format!("volume {volume}, {entries} entries, block {i}, {free} free");
            let (mut fs, _) = new_fs(volume, 1 << 12);
            let mut runs = vec![(0, RUN)];
            runs.extend((1..entries).map(|n| (n * RUN, 1)));
            let (ino, want) = file_of(&mut fs, &runs);
            assert_eq!(fs.extents.height().unwrap(), 1);
            fs.commit().unwrap();
            fs.ensure_pinned().unwrap();
            let (had, old) = (places(&fs, ino), extents(&fs, ino));

            let taken = fill(&fs, free + 1);
            let blk = fs.alloc_block().unwrap();
            fs.write_block(blk, &[5; B]).unwrap();
            let key = ExtentKey { ino, off: i };
            let old_one = files::extent_at(&fs.extents, &key).unwrap();
            let r = fs.point_extent(key, blk, &[5; B], old_one);
            let now = places(&fs, ino);
            match r {
                Ok(()) => {
                    let mut moved = had.clone();
                    moved.insert(i, blk);
                    assert_eq!(now, moved, "{ctx}");
                }
                Err(FsError::NoSpace) => {
                    assert!(free < 6, "{ctx}: no space");
                    assert_eq!(now, had, "{ctx}");
                    let same = extents(&fs, ino) == old;
                    halfway.insert((same, fs.extents.len() as u64 - entries));
                    let got = fs.read(ino, 0, want.len()).unwrap();
                    assert!(got == want, "{ctx}");
                }
                Err(e) => panic!("{ctx}: {e}"),
            }
            assert_eq!(fs.file_blocks, had.len() as u64);
            give_back(&fs, taken);
            fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
            fs.commit().unwrap();
            fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
        }
    }
    // It ended at once, and between the two halves.
    assert_eq!(halfway, [(false, 1), (true, 0)].into());
}

/// Cut a run and remove what is behind it with 0, 1, 2, ... free blocks, in a
/// tree of two levels: all of it, or nothing. Where a small rest of a node is
/// left, the removal needs its neighbour too, after the cut.
#[test]
fn a_cut_without_space_changes_nothing() {
    for (volume, n) in [false, true]
        .iter()
        .flat_map(|v| (1..200).step_by(6).map(move |n| (*v, n)))
    {
        for free in 0.. {
            let ctx = format!("volume {volume}, run {n}, {free} free");
            let (mut fs, _) = new_fs(volume, 1 << 12);
            let runs: Vec<_> = (0..200).map(|n| (n * RUN, 1 + n % 2)).collect();
            let (ino, _) = file_of(&mut fs, &runs);
            assert_eq!(fs.extents.height().unwrap(), 2);
            fs.commit().unwrap();
            fs.ensure_pinned().unwrap();
            let (old, count) = (extents(&fs, ino), fs.file_blocks);

            let taken = fill(&fs, free);
            let r = fs.remove_extents_from(ino, n * RUN + 1);
            give_back(&fs, taken);
            match r {
                Ok(()) => {
                    let mut want = runs[..=n as usize].to_vec();
                    want[n as usize].1 = 1;
                    assert_eq!(extents(&fs, ino), want, "{ctx}");
                    break;
                }
                Err(FsError::NoSpace) => {
                    assert_eq!(extents(&fs, ino), old, "{ctx}");
                    assert_eq!(fs.file_blocks, count, "{ctx}");
                }
                Err(e) => panic!("{ctx}: {e}"),
            }
            fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
        }
    }
}

/// Whether a block may change in place is asked for each block of a run, since
/// a run may have blocks of two commits.
#[test]
fn only_the_new_blocks_of_a_run_change_in_place() {
    for volume in [false, true] {
        for other in 0..RUN {
            let (mut fs, _) = new_fs(volume, 1 << 16);
            let (ino, _) = file_of(&mut fs, &[(0, RUN)]);
            let had = places(&fs, ino);
            // As if the commit before this one had it.
            fs.txg_allocated.lock().unwrap().remove(&had[&other]);
            for off in 0..RUN {
                fs.write(ino, off * B as u64, &[7; B]).unwrap();
                let moved = places(&fs, ino)[&off] != had[&off];
                assert_eq!(moved, off == other, "volume {volume}, {off}, {other}");
            }
        }
    }
}

/// The same with whole writes and truncates on a disk with little space.
#[test]
fn a_write_to_a_run_on_a_full_disk() {
    for volume in [false, true] {
        let (mut done, mut refused) = (0, 0);
        for free in 0..60 {
            let (mut fs, _) = new_fs(volume, 1 << 12);
            let mut runs = vec![(0, RUN)];
            runs.extend((1..83).map(|n| (n * RUN, 1)));
            let (ino, mut want) = file_of(&mut fs, &runs);
            fs.commit().unwrap();
            let taken = fill(&fs, free);
            let had = places(&fs, ino);
            match fs.write(ino, B as u64, &[5; 2 * B]) {
                Ok(()) => {
                    want[B..3 * B].fill(5);
                    done += 1;
                }
                // A part of it may be there.
                Err(FsError::NoSpace) if places(&fs, ino) != had => {
                    want[B..2 * B].fill(5);
                }
                Err(FsError::NoSpace) => refused += 1,
                Err(e) => panic!("{free} free: {e}"),
            }
            assert!(fs.read(ino, 0, want.len() + 1).unwrap() == want);
            give_back(&fs, taken);
            fs.check()
                .unwrap_or_else(|e| panic!("volume {volume}, {free} free: {e}"));
        }
        assert!(done > 0 && refused > 0, "{done} done, {refused} refused");
    }
}

/// Nothing that an extent keeps is given back, and what nothing keeps is.
#[test]
fn reclaiming_an_image_frees_no_block_of_a_run() {
    let (mut fs, _) = new_fs(false, 4096);
    let (ino, want) = file_of(&mut fs, &[(0, RUN), (RUN, 3)]);
    fs.snapshot_create(b"s").unwrap();
    fs.write(ino, B as u64, &[1; B]).unwrap();
    fs.commit().unwrap();
    fs.commit().unwrap();
    assert_eq!(fs.reclaim_unreachable().unwrap(), 0);
    fs.debug_set_bitmap_bit(4000);
    assert_eq!(fs.reclaim_unreachable().unwrap(), 1);
    fs.check().unwrap();
    let (id, _) = fs.snapshot_list().unwrap()[0];
    assert!(fs.snapshot_read(id, ino, 0, want.len()).unwrap() == want);
}

/// Each rule of the format, broken by a direct change of the trees.
#[test]
fn check_finds_extents_that_break_a_rule() {
    type Break = fn(&mut Fs, u64);
    fn change(fs: &mut Fs, ino: u64, off: u64, f: impl Fn(Extent) -> Extent) {
        let at = ExtentKey { ino, off };
        let old = fs.extents.get(&at).unwrap().unwrap();
        fs.extents.replace(&at, f(old)).unwrap();
    }
    let cases: [(&str, bool, Break); 9] = [
        ("two extents have block 1", false, |fs, ino| {
            let blk = fs.alloc_block().unwrap();
            let at = ExtentKey { ino, off: 1 };
            fs.extents.insert(at, Extent::one(blk, 0)).unwrap();
            fs.file_blocks += 1;
        }),
        (
            "the extent at 9 crosses a multiple of 4",
            false,
            |fs, ino| {
                // That of 4 blocks moves by one.
                let at = |off| ExtentKey { ino, off };
                let ext = fs.extents.remove(&at(8)).unwrap().unwrap();
                fs.extents.insert(at(9), ext).unwrap();
            },
        ),
        ("is in two segments", true, |fs, ino| {
            change(fs, ino, 0, |ext| {
                let border = ext.blocks().end.next_multiple_of(512);
                Extent::run(border - 1, ext.sums())
            });
        }),
        ("block at 11 beyond its size 45055", false, |fs, ino| {
            let mut inode = fs.getattr(ino).unwrap();
            inode.size = 11 * B as u64 - 1;
            fs.inodes.replace(&ino, inode).unwrap();
        }),
        (
            "the extent at 8 has a checksum for no block",
            false,
            |fs, ino| {
                change(fs, ino, 8, |ext| {
                    let mut short = ext.part(0..3);
                    short.sums[3] = 1;
                    short
                });
                fs.file_blocks -= 1;
            },
        ),
        ("the files have 11 data blocks, not 12", false, |fs, _| {
            fs.file_blocks += 1
        }),
        (
            "has 11 data blocks, and its record says 10",
            false,
            |fs, _| {
                let id = fs.snapshot_create(b"s").unwrap();
                let (at, mut rec) = snapshots::snap_records(&fs.snaps).unwrap().remove(0);
                assert_eq!(at, id);
                rec.lens[2] -= 1;
                fs.snaps.replace(&id, rec).unwrap();
            },
        ),
        ("and its record says", true, |fs, _| {
            // The snapshot itself has the right number.
            fs.file_blocks -= 1;
            let id = fs.snapshot_create(b"s").unwrap();
            fs.file_blocks += 1;
            let (_, mut rec) = snapshots::snap_records(&fs.snaps).unwrap().remove(0);
            rec.lens[2] += 1;
            fs.snaps.replace(&id, rec).unwrap();
        }),
        ("missing, but has 12 blocks", false, |fs, ino| {
            fs.unlink(ROOT_INO, b"f").unwrap();
            let sums = [0; RUN as usize];
            for off in [0, RUN, 2 * RUN] {
                let blk = fs.alloc_block().unwrap();
                let at = ExtentKey { ino, off };
                fs.extents.insert(at, Extent::run(blk, &sums)).unwrap();
            }
        }),
    ];
    for (want, only_volume, f) in cases {
        for volume in [false, true] {
            if only_volume && !volume {
                continue;
            }
            let (mut fs, _) = new_fs(volume, 1 << 16);
            let (ino, _) = file_of(&mut fs, &[(0, RUN), (RUN, 3), (2 * RUN, RUN)]);
            fs.commit().unwrap();
            fs.check().unwrap();
            f(&mut fs, ino);
            let e = fs.check().unwrap_err().to_string();
            assert!(e.contains(want), "volume {volume}: {e:?} is not {want:?}");
        }
    }
}

/// Joining changes nothing but the extents, and makes as few as the format
/// allows.
#[test]
fn joining_changes_only_the_extents() {
    for volume in [false, true] {
        let (mut fs, _) = new_fs(volume, 1 << 13);
        fs.debug_longest_extent(1);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(ino, B as u64, &vec![1; 2000 * B]).unwrap();
        fs.write(ino, 3000 * B as u64, &[1; 100]).unwrap();
        fs.commit().unwrap();
        let (had, inode) = (places(&fs, ino), fs.getattr(ino).unwrap());
        for most in 1..=RUN {
            let several = fs.debug_join_extents(most).unwrap();
            let all = extents(&fs, ino);
            assert!(all.iter().all(|(_, len)| *len <= most));
            assert_eq!(
                all.iter().filter(|(_, len)| *len > 1).count() as u64,
                several
            );
            assert_eq!(places(&fs, ino), had);
            assert_eq!(fs.getattr(ino).unwrap(), inode);
            assert_eq!(fs.file_blocks, 2001);
            fs.check().unwrap();
        }
        // With the new tree nodes between the blocks it is a few more than 501.
        let n = extents(&fs, ino).len();
        assert!(n < 600, "{n} extents");
        // Without space it does nothing.
        let (mut fs, _) = new_fs(volume, 1 << 13);
        fs.debug_longest_extent(1);
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, &vec![1; 1000 * B]).unwrap();
        fs.commit().unwrap();
        for free in 0..100 {
            let taken = fill(&fs, free);
            let changes = fs.change_count();
            let r = fs.debug_join_extents(RUN);
            give_back(&fs, taken);
            match r {
                Ok(n) => {
                    assert!(n > 200 && free > 10);
                    break;
                }
                Err(FsError::NoSpace) => assert_eq!(fs.change_count(), changes),
                Err(e) => panic!("{e}"),
            }
        }
        fs.check().unwrap();
        assert!(extents(&fs, ino).len() < 300);
    }
}

type Files = BTreeMap<Vec<u8>, Vec<u8>>;

fn files(fs: &Fs, snap: Option<u64>) -> Files {
    let names = match snap {
        Some(id) => fs.snapshot_readdir(id, ROOT_INO).unwrap(),
        None => fs.readdir(ROOT_INO).unwrap(),
    };
    let data = |ino| match snap {
        Some(id) => fs.snapshot_read(id, ino, 0, 1 << 20).unwrap(),
        None => fs.read(ino, 0, 1 << 20).unwrap(),
    };
    let each = names.into_iter().map(|(name, ino, _)| (name, data(ino)));
    each.collect()
}

/// Random changes with joins of any length between them, against plain copies.
/// Volumes that crash are in `snapshot_model`.
#[test]
fn random_changes_with_joins_against_plain_copies() {
    std::thread::scope(|s| {
        for volume in [false, true] {
            for first in 0..3 {
                s.spawn(move || {
                    for seed in (first..30).step_by(3) {
                        random_changes(volume, seed);
                    }
                });
            }
        }
    });
}

fn random_changes(volume: bool, seed: u64) {
    let mut x = (seed + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut rnd = move |n: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 8) as usize % n
    };
    let (mut fs, dev) = new_fs(volume, 1 << 14);
    fs.commit().unwrap();
    // Now and as of the last commit, each with the snapshots.
    let mut now: (Files, BTreeMap<u64, Files>) = Default::default();
    let mut committed = now.clone();
    let mut several = 0;
    for step in 0..250 {
        let ctx = format!("volume {volume}, seed {seed}, step {step}");
        let name = vec![b'a' + rnd(5) as u8];
        let ino = fs.lookup(ROOT_INO, &name).unwrap().map(|(ino, _)| ino);
        match (rnd(30), ino) {
            (0..=9, _) => {
                let create = |fs: &mut Fs| fs.create(ROOT_INO, &name, 0o644, 0, 0).unwrap();
                let ino = ino.unwrap_or_else(|| create(&mut fs));
                let at = rnd(20 * B) / [1, B][rnd(2)] * [1, B][rnd(2)] % (20 * B);
                let data = vec![step as u8 | 1; [1, 100, B, 3 * B, 9 * B + 7][rnd(5)]];
                fs.write(ino, at as u64, &data).unwrap();
                let file = now.0.entry(name).or_default();
                file.resize(file.len().max(at + data.len()), 0);
                file[at..at + data.len()].copy_from_slice(&data);
            }
            (10..=13, Some(ino)) => {
                let file = now.0.get_mut(&name).unwrap();
                let size = rnd(file.len() + 2 * B) / [1, B][rnd(2)] * [1, B][rnd(2)] % (24 * B);
                fs.truncate(ino, size as u64).unwrap();
                file.resize(size, 0);
            }
            (14, Some(_)) => {
                fs.unlink(ROOT_INO, &name).unwrap();
                now.0.remove(&name);
            }
            (15, Some(_)) => {
                let to = vec![b'a' + rnd(5) as u8];
                fs.rename(ROOT_INO, &name, ROOT_INO, &to).unwrap();
                let file = now.0.remove(&name).unwrap();
                now.0.insert(to, file);
            }
            (16 | 17, _) if now.1.len() < 4 => {
                let id = fs.snapshot_create(b"s").unwrap();
                now.1.insert(id, now.0.clone());
            }
            (18, _) if !now.1.is_empty() => {
                let id = *now.1.keys().nth(rnd(now.1.len())).unwrap();
                fs.snapshot_delete(id).unwrap();
                now.1.remove(&id);
            }
            (19..=22, _) => {
                fs.commit().unwrap();
                committed = now.clone();
                fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
                for (id, want) in &now.1 {
                    assert!(files(&fs, Some(*id)) == *want, "{ctx}: snapshot {id}");
                }
            }
            (23, _) if !volume => {
                // A crash.
                drop(fs);
                fs = Fs::open_on(dev.clone()).unwrap();
                now = committed.clone();
                fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
            }
            _ => {
                several += fs.debug_join_extents(rnd(RUN as usize) as u64 + 1).unwrap();
                fs.debug_longest_extent([1, 2, 3, RUN, RUN, RUN][rnd(6)]);
            }
        }
        assert!(files(&fs, None) == now.0, "{ctx}");
        let blocks: u64 = (now.0.keys())
            .map(|name| fs.lookup(ROOT_INO, name).unwrap().unwrap().0)
            .map(|ino| places(&fs, ino).len() as u64)
            .sum();
        assert_eq!(fs.file_blocks, blocks, "{ctx}");
    }
    assert!(several > 0);
    fs.check().unwrap();
}

/// What is stored, byte for byte. To change one of these, raise
/// `superblock::VERSION` and `MANIFEST_VERSION`.
#[test]
fn the_bytes_of_keys_and_extents() {
    fn bytes<T: BlockCodec + PartialEq + std::fmt::Debug>(v: T) -> Vec<u8> {
        let mut raw = vec![0xaa; T::SIZE];
        v.encode(&mut raw);
        assert_eq!(T::decode(&raw), v);
        raw
    }
    let key = ExtentKey {
        ino: 0x0102_0304_0506_0708,
        off: 0x0a0b_0c0d_0e,
    };
    assert_eq!(
        bytes(key),
        [8, 7, 6, 5, 4, 3, 2, 1, 0x0e, 0x0d, 0x0c, 0x0b, 0x0a]
    );
    let mut one = vec![6, 5, 4, 3, 2, 1, 0x00, 0xd, 0xc, 0xb, 0xa];
    one.resize(23, 0);
    assert_eq!(bytes(Extent::one(0x0102_0304_0506, 0x0a0b_0c0d)), one);
    let sums = [0x0403_0201, 0x0807_0605, 0x0c0b_0a09, 0x100f_0e0d];
    let mut four = vec![6, 5, 4, 3, 2, 1, 0xc0];
    four.extend(1..=16);
    assert_eq!(bytes(Extent::run(0x0102_0304_0506, &sums)), four);
    let most = Extent::run((1 << 54) - 1, &sums[..2]);
    assert_eq!(bytes(most)[..7], [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f]);
}

/// Damaged bytes are for the checksum of the node and for `check` to find.
#[test]
fn any_bytes_are_an_extent() {
    let mut x = 1u64;
    for round in 0..20_000 {
        let mut raw = [0u8; 23];
        for b in &mut raw {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            *b = match round % 3 {
                0 => 0xff,
                _ => (x >> 56) as u8,
            };
        }
        raw[6] ^= (round % 5) as u8 * 0x33;
        let ext = Extent::decode(&raw);
        let len = ext.len();
        assert!((1..=RUN).contains(&len));
        assert_eq!(ext.blocks().count() as u64, len);
        assert_eq!(ext.sums().len() as u64, len);
        for (a, b) in (0..len).flat_map(|a| (a + 1..=len).map(move |b| (a, b))) {
            assert_eq!(ext.part(a..b).len(), b - a);
            assert_eq!(ext.part(a..b).sums(), &ext.sums()[a as usize..b as usize]);
        }
        assert_eq!(ext.with_sum(len - 1, 9).sums()[len as usize - 1], 9);
        let mut again = [0; 23];
        ext.encode(&mut again);
        assert_eq!(again, raw);
    }
}
