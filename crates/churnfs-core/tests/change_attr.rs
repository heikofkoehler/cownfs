//! The change attribute (item 3.19): every change of a file or directory
//! gives it a value that was never used before, and nothing else does. Also
//! the inode flags, which share its part of the record.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex};

use churnfs_core::block::BlockDevice;
use churnfs_core::checksum::checksum;
use churnfs_core::engine::{Fs, FsError, Inode, SetAttrs, INODE_FROZEN, ROOT_INO};
use churnfs_core::store::BlockCodec;
use churnfs_core::volume::{SinkError, VolumeCommit, VolumeSink, CHANGE_STEP};
use churnfs_core::{Block, BLOCK_SIZE};

/// A disk in memory. A copy of it is what a crash leaves.
#[derive(Default)]
struct Disk {
    blocks: Mutex<HashMap<u64, Block>>,
}

impl Disk {
    fn copy(&self) -> Arc<Self> {
        Arc::new(Disk {
            blocks: Mutex::new(self.blocks.lock().unwrap().clone()),
        })
    }
}

impl BlockDevice for Disk {
    fn block_count(&self) -> u64 {
        16384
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
}

fn image() -> (Arc<Disk>, Fs) {
    let disk = Arc::new(Disk::default());
    let fs = Fs::format_on(disk.clone(), 16384).unwrap();
    (disk, fs)
}

/// The commits of a volume that goes nowhere.
#[derive(Default)]
struct Log(Mutex<Vec<VolumeCommit>>);

impl VolumeSink for Log {
    fn seal_below(&self, _: u64) -> io::Result<()> {
        Ok(())
    }
    fn commit(&self, c: &VolumeCommit) -> Result<(), SinkError> {
        self.0.lock().unwrap().push(c.clone());
        Ok(())
    }
}

fn volume() -> (Arc<Log>, Fs) {
    let log = Arc::new(Log::default());
    let dev = Arc::new(Disk::default());
    let fs = Fs::format_volume(dev, log.clone(), [1; 16], 512, 1 << 20).unwrap();
    (log, fs)
}

fn change(fs: &Fs, ino: u64) -> u64 {
    fs.getattr(ino).unwrap().change
}

#[test]
fn every_write_moves_the_value() {
    let (disk, mut fs) = image();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let mut last = change(&fs, f);
    for i in 0..1000u32 {
        fs.write(f, 0, &i.to_le_bytes()).unwrap();
        let now = change(&fs, f);
        assert!(now > last, "write {i}: {now} after {last}");
        last = now;
        if i % 100 == 0 {
            fs.commit().unwrap();
            assert_eq!(change(&fs, f), last, "a commit changes nothing");
        }
    }
    fs.commit().unwrap();
    drop(fs);
    let mut fs = Fs::open_on(disk).unwrap();
    assert_eq!(change(&fs, f), last);
    fs.write(f, 0, b"x").unwrap();
    assert!(change(&fs, f) > last);
}

/// Which files and directories each operation changes, and which not.
#[test]
fn operations_move_what_they_change() {
    let (_, mut fs) = image();
    let root = ROOT_INO;
    let d = fs.mkdir(root, b"d", 0o755, 0, 0).unwrap();
    let e = fs.mkdir(root, b"e", 0o755, 0, 0).unwrap();
    let sub = fs.mkdir(d, b"sub", 0o755, 0, 0).unwrap();
    fs.mkdir(d, b"gone", 0o755, 0, 0).unwrap();
    let f = fs.create(d, b"f", 0o644, 0, 0).unwrap();
    let two = fs.create(d, b"two", 0o644, 0, 0).unwrap();
    let g = fs.create(e, b"g", 0o644, 0, 0).unwrap();
    fs.write(f, 0, &[1; 9000]).unwrap();
    let all = [root, d, e, sub, f, two, g];

    type Op<'a> = Box<dyn Fn(&mut Fs) -> Result<(), FsError> + 'a>;
    let size = |size| SetAttrs {
        size: Some(size),
        ..Default::default()
    };
    let mode = SetAttrs {
        mode: Some(0o600),
        ..Default::default()
    };
    #[rustfmt::skip]
    let steps: Vec<(&str, Op, Vec<u64>)> = vec![
        ("write", Box::new(|fs| fs.write(f, 0, b"x")), vec![f]),
        ("write the same", Box::new(|fs| fs.write(f, 0, b"x")), vec![f]),
        ("write nothing", Box::new(|fs| fs.write(f, 0, b"")), vec![]),
        ("truncate", Box::new(|fs| fs.truncate(f, 100)), vec![f]),
        ("grow", Box::new(|fs| fs.truncate(f, 10_000)), vec![f]),
        ("set size", Box::new(|fs| fs.setattr(f, &size(3))), vec![f]),
        ("set mode", Box::new(|fs| fs.setattr(f, &mode)), vec![f]),
        ("set mode of a directory", Box::new(|fs| fs.setattr(d, &mode)), vec![d]),
        ("create", Box::new(|fs| fs.create(d, b"new", 0o644, 0, 0).map(drop)), vec![d]),
        ("create again", Box::new(|fs| fs.create(d, b"new", 0o644, 0, 0).map(drop)), vec![]),
        ("mkdir", Box::new(|fs| fs.mkdir(d, b"newdir", 0o755, 0, 0).map(drop)), vec![d]),
        ("symlink", Box::new(|fs| fs.symlink(d, b"link", b"t", 0, 0).map(drop)), vec![d]),
        ("unlink", Box::new(|fs| fs.unlink(d, b"new")), vec![d]),
        ("rmdir", Box::new(|fs| fs.rmdir(d, b"gone")), vec![d]),
        ("link", Box::new(|fs| fs.link(two, e, b"other")), vec![two, e]),
        ("unlink one of two", Box::new(|fs| fs.unlink(e, b"other")), vec![two, e]),
        ("rename", Box::new(|fs| fs.rename(d, b"f", d, b"f2")), vec![f, d]),
        ("rename onto itself", Box::new(|fs| fs.rename(d, b"f2", d, b"f2")), vec![]),
        ("rename nothing", Box::new(|fs| fs.rename(d, b"none", e, b"f")), vec![]),
        ("move", Box::new(|fs| fs.rename(d, b"f2", e, b"f")), vec![f, d, e]),
        ("move a directory", Box::new(|fs| fs.rename(d, b"sub", e, b"sub")), vec![sub, d, e]),
        ("link again", Box::new(|fs| fs.link(two, root, b"other")), vec![two, root]),
        ("rename over one of two", Box::new(|fs| fs.rename(e, b"g", root, b"other")), vec![g, two, e, root]),
        ("read", Box::new(|fs| fs.read(f, 0, 9).map(drop)), vec![]),
        ("list", Box::new(|fs| fs.readdir(d).map(drop)), vec![]),
        ("snapshot", Box::new(|fs| fs.snapshot_create(b"s").map(drop)), vec![]),
        ("commit", Box::new(|fs| fs.commit()), vec![]),
        ("delete the snapshot", Box::new(|fs| fs.snapshot_delete(1)), vec![]),
    ];
    let mut highest = 0;
    for (name, op, moves) in steps {
        let old = all.map(|ino| fs.getattr(ino).unwrap());
        let snaps = fs.snapshots_change();
        // Some of them fail, which must change nothing either.
        let r = op(&mut fs);
        for (ino, old) in all.iter().zip(old) {
            let new = fs.getattr(*ino).unwrap();
            if moves.contains(ino) {
                assert!(new.change > highest, "{name}: inode {ino}, {r:?}");
                assert!(new.change > old.change, "{name}: inode {ino}, {r:?}");
            } else {
                assert_eq!(new, old, "{name}: inode {ino}");
            }
        }
        assert_eq!(
            fs.snapshots_change() != snaps,
            name.contains("snapshot"),
            "{name}"
        );
        highest = fs.change_counter() - 1;
        for ino in all {
            assert!(change(&fs, ino) <= highest);
        }
    }
    fs.check().unwrap();
}

/// What a client can learn about an inode, without the change value.
fn content(fs: &Fs, snap: Option<u64>, ino: u64) -> Option<(u64, u64)> {
    let inode = match snap {
        Some(s) => fs.snapshot_getattr(s, ino),
        None => fs.getattr(ino),
    };
    let inode = match inode {
        Err(FsError::NotFound) => return None,
        r => r.unwrap(),
    };
    let data = match (inode.ftype, snap) {
        (churnfs_core::engine::FTYPE_DIR, None) => format!("{:?}", fs.readdir(ino).unwrap()),
        (churnfs_core::engine::FTYPE_DIR, Some(s)) => {
            format!("{:?}", fs.snapshot_readdir(s, ino).unwrap())
        }
        (_, None) => format!("{:?}", fs.read(ino, 0, 1 << 20).unwrap()),
        (_, Some(s)) => format!("{:?}", fs.snapshot_read(s, ino, 0, 1 << 20).unwrap()),
    };
    let value = inode.change;
    let known = Inode { change: 0, ..inode };
    Some((value, checksum(format!("{known:?} {data}").as_bytes())))
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }
}

/// Random changes, commits, crashes and snapshots: whenever an inode has a
/// value it had before, it is as it was then.
#[test]
fn a_value_stands_for_one_content() {
    for seed in 1..=4u64 {
        let (mut disk, mut fs) = image();
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let mut seen: HashMap<(u64, u64), u64> = HashMap::new();
        let mut dirs = vec![ROOT_INO];
        for i in 0..3 {
            let name = [b'd', b'0' + i];
            dirs.push(fs.mkdir(ROOT_INO, &name, 0o755, 0, 0).unwrap());
        }
        fs.commit().unwrap();
        // What a crash leaves.
        let mut committed = disk.copy();
        for step in 0..800 {
            let dir = dirs[rng.below(4) as usize];
            let to = dirs[rng.below(4) as usize];
            let name = [b'a' + rng.below(12) as u8];
            let new = [b'a' + rng.below(12) as u8];
            let found = fs.lookup(dir, &name).ok().flatten().map(|f| f.0);
            // Failures are fine; they must not break the rule either.
            let _ = match (rng.below(20), found) {
                (0..=4, None) => fs.create(dir, &name, 0o644, 0, 0).map(drop),
                (0..=6, Some(f)) => {
                    let data = vec![rng.below(256) as u8; rng.below(9000) as usize];
                    fs.write(f, rng.below(9000), &data)
                }
                (7..=8, Some(f)) => fs.truncate(f, rng.below(12_000)),
                (9..=10, _) => fs.unlink(dir, &name),
                (11..=12, _) => fs.rename(dir, &name, to, &new),
                (13, Some(f)) => fs.link(f, to, &new),
                (14, Some(f)) => {
                    let mode = SetAttrs {
                        mode: Some(rng.below(0o777) as u32),
                        ..Default::default()
                    };
                    fs.setattr(f, &mode)
                }
                (15, _) => fs.snapshot_create(b"s").map(drop),
                (16, _) => match fs.snapshot_list().unwrap().first() {
                    Some((id, _)) if rng.below(2) == 0 => fs.snapshot_delete(*id),
                    _ => Ok(()),
                },
                (17, _) => {
                    let r = fs.commit();
                    committed = disk.copy();
                    r
                }
                (18, _) if rng.below(4) == 0 => {
                    // Crash: what came after the last commit is gone, but
                    // clients have seen it.
                    disk = committed.copy();
                    fs = Fs::open_on(disk.clone()).unwrap();
                    Ok(())
                }
                _ => Ok(()),
            };
            let mut views = vec![None];
            if step % 20 == 0 {
                let snaps = fs.snapshot_list().unwrap();
                views.extend(snaps.iter().map(|(id, _)| Some(*id)));
            }
            for snap in views {
                for ino in 1..200 {
                    let Some((value, sum)) = content(&fs, snap, ino) else {
                        continue;
                    };
                    let old = *seen.entry((ino, value)).or_insert(sum);
                    assert_eq!(
                        old, sum,
                        "seed {seed}, step {step}, {snap:?}: inode {ino} changed under {value}"
                    );
                }
            }
        }
        fs.commit().unwrap();
        fs.check().unwrap();
        assert!(seen.len() > 200, "{}", seen.len());
    }
}

#[test]
fn place_in_the_record() {
    let (_, mut fs) = image();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let mut inode = fs.getattr(f).unwrap();
    assert_eq!(inode.flags, 0);
    inode.change = 0x1122_3344_5566_7788;
    inode.flags = 0x8000_0001;
    let mut raw = [0u8; 128];
    inode.encode(&mut raw);
    assert_eq!(raw[72..80], 0x1122_3344_5566_7788u64.to_le_bytes());
    assert_eq!(raw[80..84], 0x8000_0001u32.to_le_bytes());
    assert_eq!(raw[57..64], [0; 7]);
    assert_eq!(raw[84..], [0; 44]);
    assert_eq!(Inode::decode(&raw), inode, "unknown flags are kept");
}

/// A newer version may give an inode a flag that this one cannot honour.
#[test]
fn unknown_flags_stop_all_writing() {
    for flag in [INODE_FROZEN, 2, 1 << 31] {
        let (disk, mut fs) = image();
        let d = fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
        let f = fs.create(d, b"f", 0o644, 0, 0).unwrap();
        fs.write(f, 0, b"data").unwrap();
        let empty = fs.mkdir(ROOT_INO, b"empty", 0o755, 0, 0).unwrap();
        for ino in [d, f, empty] {
            let mut inode = fs.getattr(ino).unwrap();
            inode.flags = flag;
            fs.debug_put_inode(ino, inode).unwrap();
        }
        fs.create(ROOT_INO, b"plain", 0o644, 0, 0).unwrap();
        fs.mkdir(ROOT_INO, b"plain d", 0o755, 0, 0).unwrap();
        fs.commit().unwrap();
        // Not damage, but worth saying.
        let foreign = fs.check().unwrap().foreign_inodes;
        assert_eq!(foreign.into_iter().collect::<Vec<_>>(), [d, f, empty]);
        drop(fs);

        type Op = fn(&mut Fs, u64, u64) -> Result<(), FsError>;
        #[rustfmt::skip]
        let ops: [(&str, Op); 14] = [
            ("write", |fs, _, f| fs.write(f, 0, b"x")),
            ("truncate", |fs, _, f| fs.truncate(f, 0)),
            ("setattr", |fs, _, f| fs.setattr(f, &SetAttrs { mode: Some(0), size: Some(1), ..Default::default() })),
            ("setxattr", |fs, _, f| fs.setxattr(f, b"n", b"v")),
            ("create", |fs, d, _| fs.create(d, b"n", 0o644, 0, 0).map(drop)),
            ("symlink", |fs, d, _| fs.symlink(d, b"n", b"t", 0, 0).map(drop)),
            ("unlink", |fs, d, _| fs.unlink(d, b"f")),
            ("link to", |fs, _, f| fs.link(f, ROOT_INO, b"n")),
            ("link in", |fs, d, _| {
                let plain = fs.lookup(ROOT_INO, b"plain")?.unwrap().0;
                fs.link(plain, d, b"n")
            }),
            ("rmdir", |fs, _, _| fs.rmdir(ROOT_INO, b"empty")),
            ("rename out", |fs, d, _| fs.rename(d, b"f", ROOT_INO, b"n")),
            ("rename in", |fs, d, _| fs.rename(ROOT_INO, b"plain", d, b"n")),
            ("rename the directory", |fs, _, _| fs.rename(ROOT_INO, b"d", ROOT_INO, b"n")),
            ("rename over", |fs, _, _| fs.rename(ROOT_INO, b"plain d", ROOT_INO, b"empty")),
        ];
        for (name, op) in ops {
            let mut fs = Fs::open_on(disk.copy()).unwrap();
            // Before it meets the flag it can write.
            fs.create(ROOT_INO, b"before", 0o644, 0, 0).unwrap();
            let roots = fs.roots();
            let e = op(&mut fs, d, f).unwrap_err();
            assert!(
                matches!(e, FsError::IncompatibleFeature(_)),
                "{name}: {e:?}"
            );
            assert_eq!(fs.roots(), roots, "{name} changed something");
            assert_eq!(fs.read(f, 0, 9).unwrap(), b"data");
            for r in [
                fs.create(ROOT_INO, b"later", 0o644, 0, 0).map(drop),
                fs.commit(),
            ] {
                assert!(matches!(r, Err(FsError::ReadOnly)), "{name}: {r:?}");
            }
        }
    }
}

/// The next owner starts a step above the last manifest, so this one must
/// not go further.
#[test]
fn values_stay_within_a_step_of_the_log() {
    let (log, mut fs) = volume();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    let last = |log: &Log| log.0.lock().unwrap().last().unwrap().meta.clone();
    assert_eq!(last(&log).change_counter, fs.change_counter());
    assert!(change(&fs, f) < fs.change_counter());

    fs.write(f, 0, b"one").unwrap();
    // As if a billion changes had been made since the commit.
    fs.debug_set_change_landed(fs.change_counter() - CHANGE_STEP + 1000);
    let before = fs.getattr(f).unwrap();
    let e = fs.write(f, 0, b"two").unwrap_err();
    assert!(matches!(e, FsError::Store(_)), "{e:?}");
    assert_eq!(fs.getattr(f).unwrap(), before);
    assert_eq!(fs.read(f, 0, 9).unwrap(), b"one");
    // Nothing is half applied: a commit makes room.
    fs.commit().unwrap();
    fs.write(f, 0, b"two").unwrap();

    // Values issued while a commit is written are not lost.
    let p = fs.prepare_sync().unwrap().unwrap();
    fs.write(f, 0, b"3").unwrap();
    let during = change(&fs, f);
    fs.write_sync(&p).unwrap();
    fs.finish_sync(p).unwrap();
    assert!(last(&log).change_counter <= during);
    fs.write(f, 0, b"4").unwrap();
    assert!(change(&fs, f) > during);
}

#[test]
fn check_finds_what_must_not_be() {
    let (_, mut fs) = volume();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(f, 0, &[1; 3 * BLOCK_SIZE]).unwrap();
    fs.commit().unwrap();
    fs.check().unwrap();
    let good = fs.getattr(f).unwrap();
    let mut finds = |bad: Inode, what: &str| {
        fs.debug_put_inode(f, bad).unwrap();
        let e = fs.check().unwrap_err().to_string();
        assert!(e.contains(&format!("inode {f}: {what}")), "{e}");
        // Also in a snapshot.
        let s = fs.snapshot_create(b"s").unwrap();
        fs.debug_put_inode(f, good.clone()).unwrap();
        let e = fs.check().unwrap_err().to_string();
        assert!(e.contains("snapshot") && e.contains(what), "{e}");
        fs.snapshot_delete(s).unwrap();
        fs.check().unwrap();
    };
    let size = 2 * BLOCK_SIZE as u64;
    finds(
        Inode {
            size,
            ..good.clone()
        },
        "block at 2 beyond its size 8192",
    );
    finds(
        Inode {
            change: u64::MAX,
            ..good.clone()
        },
        "change value",
    );
}
