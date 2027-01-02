//! Changes on a full disk: each one does everything or nothing, and takes no
//! more than it asks for. That a full disk can be emptied is tested from
//! outside, in `tests/full_disk.rs`.

use super::tests::{fill, give_back, test_volume, with_key, MemDevice};
use super::*;
use crate::siphash::Hashes;

type Op = fn(&mut Fs) -> Result<(), FsError>;

fn ino(fs: &Fs, name: &[u8]) -> u64 {
    fs.lookup(ROOT_INO, name).unwrap().unwrap().0
}

fn mode(mode: u32, size: Option<u64>) -> SetAttrs {
    SetAttrs {
        mode: Some(mode),
        size,
        ..Default::default()
    }
}

/// Files with many extents that the changes below use, one each.
const LARGE: [&[u8]; 7] = [b"l0", b"l1", b"l2", b"l3", b"l4", b"l5", b"l6"];
const MIDDLE: u64 = BLOCK_SIZE as u64 / 2;
const LONG: [[u8; 255]; 3] = [[b'x'; 255], [b'y'; 255], [b'z'; 255]];

/// A place in the middle of a large file, and there in the middle of a run.
fn middle(fs: &Fs, ino: u64) -> Result<u64, FsError> {
    let half = fs.getattr(ino)?.size / BLOCK_SIZE as u64 / 2;
    Ok((half / RUN * RUN + half.min(2)) * BLOCK_SIZE as u64)
}

/// Changes of the files that [`build`] makes, with what each one asks for.
#[rustfmt::skip]
const OPS: [(&str, Change, Op); 33] = [
    ("unlink", Change::Unlink, |fs| fs.unlink(ROOT_INO, LARGE[0])),
    ("truncate to 0", Change::Truncate, |fs| fs.truncate(ino(fs, LARGE[1]), 0)),
    ("truncate into the first block", Change::Truncate, |fs| fs.truncate(ino(fs, LARGE[2]), MIDDLE)),
    ("truncate into a block", Change::Truncate, |fs| {
        let ino = ino(fs, LARGE[3]);
        fs.truncate(ino, middle(fs, ino)? + MIDDLE)
    }),
    ("truncate to whole blocks", Change::Truncate, |fs| {
        let ino = ino(fs, LARGE[4]);
        fs.truncate(ino, middle(fs, ino)?)
    }),
    ("size and mode", Change::Truncate, |fs| fs.setattr(ino(fs, LARGE[5]), &mode(0o600, Some(MIDDLE)))),
    ("rename over a file", Change::RenameOver, |fs| fs.rename(ROOT_INO, b"small", ROOT_INO, LARGE[6])),
    ("unlink one of two", Change::Unlink, |fs| fs.unlink(ROOT_INO, b"two")),
    ("rename over one of two", Change::RenameOver, |fs| fs.rename(ROOT_INO, b"one", ROOT_INO, b"four")),
    ("rmdir", Change::Rmdir, |fs| fs.rmdir(ROOT_INO, b"empty")),
    ("rename over a directory", Change::RenameOver, |fs| fs.rename(ROOT_INO, b"dir", ROOT_INO, b"empty2")),
    ("grow", Change::Setattr, |fs| fs.truncate(ino(fs, b"f"), 1 << 40)),
    ("chmod", Change::Setattr, |fs| fs.setattr(ino(fs, b"f"), &mode(0o640, None))),
    ("create", Change::Names, |fs| fs.create(ROOT_INO, b"new1", 0o644, 0, 0).map(drop)),
    ("mkdir", Change::Names, |fs| fs.mkdir(ROOT_INO, b"new2", 0o755, 0, 0).map(drop)),
    ("link", Change::Names, |fs| fs.link(ino(fs, b"f"), ROOT_INO, b"new3")),
    ("rename", Change::Names, |fs| fs.rename(ROOT_INO, b"f", ROOT_INO, b"new4")),
    ("move a directory", Change::Names, |fs| fs.rename(ROOT_INO, b"d2", ino(fs, b"d3"), b"new5")),
    ("create with a long name", Change::Names, |fs| fs.create(ROOT_INO, &LONG[0], 0o644, 0, 0).map(drop)),
    ("rename to a long name", Change::Names, |fs| fs.rename(ROOT_INO, b"new1", ROOT_INO, &LONG[1])),
    ("rename a long name", Change::Names, |fs| fs.rename(ROOT_INO, &LONG[0], ROOT_INO, &LONG[2])),
    ("rename over a long name", Change::RenameOver, |fs| fs.rename(ROOT_INO, &LONG[1], ROOT_INO, &LONG[2])),
    ("unlink a long name", Change::Unlink, |fs| fs.unlink(ROOT_INO, &LONG[2])),
    ("symlink", Change::Symlink(1), |fs| fs.symlink(ROOT_INO, b"new6", b"t", 0, 0).map(drop)),
    ("long symlink", Change::Symlink(1), |fs| fs.symlink(ROOT_INO, b"new7", &[b't'; 1000], 0, 0).map(drop)),
    ("symlink of two blocks", Change::Symlink(2), |fs| fs.symlink(ROOT_INO, b"new8", &[b't'; 5000], 0, 0).map(drop)),
    ("larger attribute", Change::Xattrs(Some(1), 4), |fs| fs.setxattr(ino(fs, b"g"), b"a", &[1; 13_000])),
    ("much larger attribute", Change::Xattrs(Some(4), 20), |fs| fs.setxattr(ino(fs, b"g"), b"b", &[1; 65_000])),
    ("smaller attribute", Change::Xattrs(Some(20), 16), |fs| fs.setxattr(ino(fs, b"g"), b"a", b"1")),
    ("remove an attribute", Change::Xattrs(Some(16), 1), |fs| fs.removexattr(ino(fs, b"g"), b"b").map(drop)),
    ("new snapshot", Change::SnapshotCreate(0), |fs| fs.snapshot_create(b"new").map(drop)),
    ("new snapshot with an ID", Change::SnapshotCreate(0), |fs| {
        let origin = SnapOrigin { by: MadeBy::Admin, call: [1; 16], ..Default::default() };
        fs.snapshot_make(b"named", &origin).map(drop)
    }),
    ("delete a snapshot", Change::SnapshotDelete, |fs| {
        let (id, _) = fs.snapshot_list()?[0];
        fs.snapshot_delete(id)
    }),
];

/// Everything there is, and what is free.
fn all(fs: &Fs) -> impl PartialEq {
    let sh = fs.shared.lock().unwrap();
    let space = (sh.space.free_count(), sh.pending_free.clone());
    drop(sh);
    let trees = (
        fs.inodes.to_sorted_vec().unwrap(),
        fs.dirs.to_sorted_vec().unwrap(),
        fs.extents.to_sorted_vec().unwrap(),
        fs.snaps.to_sorted_vec().unwrap(),
        fs.closing.clone(),
    );
    let next = (fs.next_inode, fs.next_snap, fs.change_counter());
    let other = (fs.quota_usage.clone(), fs.xattrs.clone());
    (space, trees, next, other, fs.change_count())
}

/// The files that [`OPS`] use, the large ones with `extents` blocks, each an
/// extent or `joined`.
fn build(fs: &mut Fs, extents: u64, snapshots: u32, joined: bool) {
    const B: u64 = BLOCK_SIZE as u64;
    fs.debug_longest_extent(if joined { RUN } else { 1 });
    let create = |fs: &mut Fs, name: &[u8]| fs.create(ROOT_INO, name, 0o644, 7, 0).unwrap();
    for name in LARGE {
        let ino = create(fs, name);
        // From the end, so that the tree nodes are half full; and holes.
        let step = 256.min(extents);
        for i in (0..extents.div_ceil(step)).rev() {
            let blocks = step.min(extents - i * step);
            let data = vec![0; (blocks * B) as usize];
            fs.write(ino, i * (step + 3) * B, &data).unwrap();
        }
    }
    if joined {
        fs.debug_join_extents(RUN).unwrap();
    }
    for i in 0..300 {
        create(fs, format!("file{i}").as_bytes());
    }
    for name in [&b"small"[..], b"f", b"g", b"two", b"three"] {
        let ino = create(fs, name);
        fs.write(ino, 0, &[1; 100]).unwrap();
    }
    fs.link(ino(fs, b"two"), ROOT_INO, b"one").unwrap();
    fs.link(ino(fs, b"three"), ROOT_INO, b"four").unwrap();
    for name in [&b"empty"[..], b"empty2", b"dir", b"d2", b"d3"] {
        fs.mkdir(ROOT_INO, name, 0o755, 7, 0).unwrap();
    }
    fs.setxattr(ino(fs, b"g"), b"a", b"v").unwrap();
    for i in 0..snapshots {
        fs.setattr(ino(fs, b"small"), &mode(i, None)).unwrap();
        fs.snapshot_create(format!("s{i}").as_bytes()).unwrap();
    }
    fs.commit().unwrap();
}

/// What must still fit after a change, for trees of the heights that they have
/// then: after one that adds something any delete, and after that a delete of
/// a snapshot.
fn still_needed(change: Change, h: Heights) -> u64 {
    let snapshot = Change::SnapshotDelete.blocks(h);
    match change {
        Change::SnapshotDelete => 0,
        Change::Unlink | Change::Rmdir | Change::Truncate | Change::Setattr => snapshot,
        Change::Xattrs(Some(old), new) if new <= old => snapshot,
        _ => {
            let deletes = [Change::Unlink, Change::Rmdir, Change::Truncate];
            snapshot + deletes.map(|c| c.blocks(h)).into_iter().max().unwrap()
        }
    }
}

/// The companion records of a snapshot made now, for a few users.
fn companions(fs: &Fs) -> u64 {
    let users = fs.quota_usage.values().filter(|&&n| n > 0).count() as u64;
    fs.is_volume() as u64 * (1 + users.div_ceil(10))
}

/// Do each of [`OPS`] with 0, 1, 2, ... free blocks until it works.
fn sweep(volume: bool, extents: u64, snapshots: u32, committed: bool, joined: bool) {
    // Room for the trees too.
    let blocks = (LARGE.len() as u64 + 1) * extents + 6_000;
    let dev = Arc::new(MemDevice::default());
    let mut fs = match volume {
        true => test_volume(blocks),
        false => with_key(Fs::format_on(dev.clone(), blocks).unwrap(), 1),
    };
    build(&mut fs, extents, snapshots, joined);
    let mut most = (0, "");
    for (name, change, op) in OPS {
        let change = match change {
            Change::SnapshotCreate(_) => Change::SnapshotCreate(companions(&fs)),
            other => other,
        };
        if change == Change::SnapshotDelete && snapshots == 0 {
            fs.snapshot_create(b"s").unwrap();
        }
        let ctx = format!(
            "{name}, volume {volume}, {extents} extents, {snapshots} snapshots, \
             committed {committed}, joined {joined}"
        );
        if committed {
            fs.commit().unwrap();
        }
        fs.ensure_pinned().unwrap();
        fs.ensure_xattrs().unwrap();
        let h = fs.heights().unwrap();
        let asks = match change {
            // It takes what it needs beyond the size of the volume.
            Change::SnapshotDelete if volume => 0,
            _ => change.blocks(h) + change.leaves(h),
        };
        let rest = fill(&fs, asks + 1);
        let (before, changes) = (all(&fs), fs.change_count());
        for free in 0..=asks {
            let taken = fill(&fs, free);
            let r = op(&mut fs);
            let left = fs.free_block_count();
            let took = free - left;
            give_back(&fs, taken);
            fs.check_writable()
                .unwrap_or_else(|e| panic!("{ctx}, {free} free: {e}"));
            match r {
                Ok(()) => {
                    assert_eq!(free, asks, "{ctx}");
                    assert!(took <= change.blocks(h), "{ctx}: took {took}");
                    // Now the disk is as full as it gets.
                    let h = fs.heights().unwrap();
                    let need = still_needed(change, h);
                    assert!(left >= need, "{ctx}: left {left} of {need}");
                    most = most.max((took, name));
                }
                Err(FsError::NoSpace) => {
                    assert!(free < asks, "{ctx}: refused with {free} free");
                    assert_eq!(fs.change_count(), changes, "{ctx}, {free} free");
                    if free + 1 == asks {
                        assert!(all(&fs) == before, "{ctx}: half done");
                    }
                }
                Err(e) => panic!("{ctx}, {free} free: {e}"),
            }
        }
        give_back(&fs, rest);
        fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
        if !volume && committed {
            fs.commit().unwrap();
            drop(fs);
            fs = Fs::open_on(dev.clone()).unwrap();
            fs.check()
                .unwrap_or_else(|e| panic!("{ctx}, reopened: {e}"));
        }
    }
    assert!(most.0 > 0);
}

/// Small and large trees, and none, few and many snapshots. The nightly test
/// below does the rest.
fn small_sweep(volume: bool) {
    for (extents, snapshots) in [(1, 0), (1, 40), (5_000, 0), (5_000, 3)] {
        sweep(volume, extents, snapshots, true, false);
    }
    sweep(volume, 100, 3, false, false);
    sweep(volume, 100, 3, false, true);
    sweep(volume, 5_000, 1, true, true);
}

#[test]
fn without_space_nothing_changes_in_an_image() {
    small_sweep(false);
}

#[test]
fn without_space_nothing_changes_in_a_volume() {
    small_sweep(true);
}

#[test]
#[ignore = "takes minutes in a debug build; runs nightly"]
fn without_space_nothing_changes_nightly() {
    std::thread::scope(|s| {
        for volume in [false, true] {
            for snapshots in [0, 1, 3, 40] {
                s.spawn(move || {
                    for extents in [1, 100, 5_000] {
                        sweep(volume, extents, snapshots, true, false);
                        sweep(volume, extents, snapshots, true, true);
                    }
                });
            }
            s.spawn(move || {
                for joined in [false, true] {
                    sweep(volume, 100, 0, false, joined);
                    sweep(volume, 100, 3, false, joined);
                }
            });
            s.spawn(move || sweep(volume, 100_000, volume as u32, true, false));
            s.spawn(move || sweep(volume, 100_000, volume as u32, true, true));
        }
    });
}

/// No change allocates more than it asks for, whatever the trees look like:
/// thousands of changes in trees of several levels, which are new, committed
/// or shared with snapshots.
#[test]
fn no_change_takes_more_than_it_asks_for() {
    for seed in 1..=6u64 {
        // Names that collide, too.
        let _few = Hashes::only((seed > 4).then_some(8));
        let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut rnd = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 8) % n
        };
        let mut fs = with_key(test_volume(1 << 30), seed as u8);
        // Half of them with an extent for each block: that makes three levels.
        fs.debug_longest_extent([RUN, 1][seed as usize % 2]);
        // Of one record up to five.
        let name = |n: u64| {
            let len = [3, 46, 255, 200, 255][n as usize % 5];
            format!("{n:0>len$}").into_bytes()
        };
        let mut tight = std::collections::BTreeMap::new();
        for step in 0..6_000 {
            if seed % 2 == 0 && step % 50 == 49 {
                fs.debug_join_extents(step / 50 % RUN + 1).unwrap();
            }
            let (a, b) = (rnd(900), rnd(900));
            let (old, new) = (name(a), name(b));
            let find = |fs: &Fs, name: &[u8]| fs.lookup(ROOT_INO, name).unwrap();
            let (from, to) = (find(&fs, &old), find(&fs, &new));
            let h = fs.heights().unwrap();
            let free = fs.free_block_count();
            let xattr_blocks = |fs: &Fs| {
                let ino = find(fs, XATTR_FILE)?.0;
                Some(fs.getattr(ino).unwrap().size.div_ceil(4096))
            };
            let had = xattr_blocks(&fs);
            let snaps = fs.snapshot_list().unwrap();
            let (change, r) = match (rnd(40), from) {
                (0..=11, None) => {
                    let r = fs.create(ROOT_INO, &old, 0o644, 0, 0);
                    (Change::Names, r.map(drop))
                }
                (12..=15, None) => {
                    let r = fs.mkdir(ROOT_INO, &old, 0o755, 0, 0);
                    (Change::Names, r.map(drop))
                }
                (16..=18, None) => {
                    let blocks = rnd(130) + 1;
                    let target = vec![b't'; blocks as usize * 4096];
                    let r = fs.symlink(ROOT_INO, &old, &target, 0, 0);
                    (Change::Symlink(blocks), r.map(drop))
                }
                (0..=9, Some((ino, FTYPE_FILE))) => {
                    // Not one of these changes: it makes the extent tree.
                    let offset = rnd(1 << 30);
                    fs.write(ino, offset, &vec![1; rnd(300_000) as usize])
                        .unwrap();
                    continue;
                }
                (10..=13, Some((_, FTYPE_DIR))) => (Change::Rmdir, fs.rmdir(ROOT_INO, &old)),
                (10..=13, Some(_)) => (Change::Unlink, fs.unlink(ROOT_INO, &old)),
                (14..=20, Some((ino, FTYPE_FILE))) => {
                    let size = fs.getattr(ino).unwrap().size;
                    let r = fs.truncate(ino, rnd(size + 1));
                    (Change::Truncate, r)
                }
                (21..=25, Some((ino, _))) => {
                    let r = fs.setattr(ino, &mode(step as u32, None));
                    (Change::Setattr, r)
                }
                (26..=32, Some((_, typ))) if a != b => {
                    let change = match to {
                        Some((_, t)) if (t == FTYPE_DIR) != (typ == FTYPE_DIR) => continue,
                        Some(_) => Change::RenameOver,
                        None => Change::Names,
                    };
                    (change, fs.rename(ROOT_INO, &old, ROOT_INO, &new))
                }
                (33, Some((ino, _))) => {
                    let value = vec![1; rnd(65_536) as usize];
                    let r = fs.setxattr(ino, b"a", &value);
                    (Change::Xattrs(had, xattr_blocks(&fs).unwrap()), r)
                }
                (34, Some(_)) if snaps.len() < 35 => {
                    let change = Change::SnapshotCreate(companions(&fs));
                    (change, fs.snapshot_create(b"s").map(drop))
                }
                (35, Some(_)) if !snaps.is_empty() => {
                    let (id, _) = snaps[rnd(snaps.len() as u64) as usize];
                    (Change::SnapshotDelete, fs.snapshot_delete(id))
                }
                (36..=39, _) => {
                    fs.commit().unwrap();
                    continue;
                }
                _ => continue,
            };
            r.unwrap_or_else(|e| panic!("step {step}, {change:?}: {e}"));
            let (took, asks) = (free - fs.free_block_count(), change.blocks(h));
            assert!(took <= asks, "step {step}, {change:?}: {took} > {asks}");
            let kind = format!("{change:?}");
            let kind = kind.split('(').next().unwrap().to_owned();
            let slack = tight.entry(kind).or_insert(u64::MAX);
            *slack = (asks - took).min(*slack);
        }
        let h = fs.heights().unwrap();
        println!(
            "inodes {}, dirs {}, extents {}",
            h.inodes, h.dirs, h.extents
        );
        println!("asked for and not used, at least: {tight:?}");
        assert_eq!(tight.len(), 10, "{tight:?}");
        // Joined, they fill fewer levels.
        assert!(h.dirs >= 3 && h.inodes >= 2 && h.extents >= 2 + seed % 2);
        fs.check().unwrap();
    }
}

/// The truncate that needs all that it asks for: it ends inside the last
/// extent, whose block there goes into the only leaf, and that is full.
#[test]
fn a_truncate_that_splits_a_full_leaf() {
    const B: u64 = BLOCK_SIZE as u64;
    let full = 2 * T_EXTENT as u64 - 1;
    for volume in [false, true] {
        let build = || {
            let mut fs = match volume {
                true => test_volume(4096),
                false => with_key(
                    Fs::format_on(Arc::new(MemDevice::default()), 4096).unwrap(),
                    1,
                ),
            };
            let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
            let last = (full - 1) * RUN * B;
            // The first node of the tree, or it gets between these blocks.
            fs.write(ino, 0, &[1]).unwrap();
            fs.write(ino, last, &[1; RUN as usize * BLOCK_SIZE])
                .unwrap();
            assert_eq!(fs.debug_join_extents(RUN).unwrap(), 1);
            for i in 1..full - 1 {
                fs.write(ino, i * RUN * B, &[1]).unwrap();
            }
            fs.commit().unwrap();
            fs.ensure_pinned().unwrap();
            assert_eq!(fs.extents.to_sorted_vec().unwrap().len() as u64, full);
            (fs, ino, last + B + MIDDLE)
        };
        let (fs, ..) = build();
        let h = fs.heights().unwrap();
        assert_eq!(h.extents, 1);
        let (needs, asks) = (
            Change::Truncate.blocks(h),
            Change::Truncate.blocks(h) + Change::Truncate.leaves(h),
        );
        for free in [asks - 1, asks] {
            let (mut fs, ino, size) = build();
            let taken = fill(&fs, free);
            let r = fs.truncate(ino, size);
            if free < asks {
                assert!(matches!(r, Err(FsError::NoSpace)));
            } else {
                r.unwrap();
                assert_eq!(free - fs.free_block_count(), needs);
            }
            give_back(&fs, taken);
            fs.check().unwrap();
        }
    }
}

/// Above [`SHORT`] nothing is counted, so nothing may need more than that.
#[test]
fn no_tree_is_so_high_that_a_change_needs_more_than_short() {
    // Every node but the root has at least T children, and there are at most
    // 2^50 blocks to hold nodes or data.
    let highest = |t: usize| (1..).find(|&h| (t as u64).pow(h) > 1 << 50).unwrap() as u64 + 1;
    let h = Heights {
        inodes: highest(T_INODE),
        dirs: highest(T_DIR),
        extents: highest(T_EXTENT),
        snaps: highest(T_SNAP),
        dead: highest(dead_lists::T_DEAD),
        companions: true,
    };
    let write = 6 * h.extents + h.inodes + 2;
    let mut most = write + Change::Names.blocks(h) + Change::Names.leaves(h);
    for (_, change, _) in OPS {
        let data = match change {
            Change::Symlink(n) | Change::Xattrs(_, n) => n,
            _ => 0,
        };
        most = most.max(change.blocks(h) + change.leaves(h) - 2 * data);
    }
    let missing = Change::Xattrs(None, 0);
    most = most.max(missing.blocks(h) + missing.leaves(h));
    assert!(most <= SHORT, "{most}");
}
