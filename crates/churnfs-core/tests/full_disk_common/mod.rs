//! Shared by the full_disk tests of churnfs-core (images) and churnfs-object
//! (volumes): a full disk refuses changes, loses nothing, and can always be
//! emptied again.
#![allow(dead_code)]

use churnfs_core::engine::{Fs, FsError, SetAttrs, FTYPE_DIR, ROOT_INO};
use churnfs_core::BLOCK_SIZE;

/// Closes a filesystem and opens what it committed.
pub type Reopen = Box<dyn FnMut(Fs) -> Fs>;

const BLK: u64 = BLOCK_SIZE as u64;

/// Commit until all that was freed can be used again.
fn commits(fs: &mut Fs) {
    while fs.snapshot_work().unwrap() {
        fs.commit().unwrap();
    }
    for _ in 0..3 {
        fs.mark_txg_dirty();
        fs.commit().unwrap();
    }
}

/// Whether it worked. The only error it may end with is `NoSpace`.
fn done<T>(r: Result<T, FsError>) -> bool {
    match r {
        Ok(_) => true,
        Err(FsError::NoSpace) => false,
        Err(e) => panic!("{e}"),
    }
}

/// Call `op` with 0, 1, 2, ... until the disk is full also after commits.
fn until_full(fs: &mut Fs, mut op: impl FnMut(&mut Fs, u64) -> Result<(), FsError>) {
    let mut i = 0;
    for _ in 0..4 {
        loop {
            let r = op(fs, i);
            if matches!(r, Err(FsError::Later(_))) {
                // The numbers of snapshots wait for a commit.
                fs.commit().unwrap();
                continue;
            }
            if !done(r) {
                break;
            }
            i += 1;
            assert!(i < 1_000_000, "never full");
        }
        commits(fs);
    }
}

fn create(fs: &mut Fs, name: &str) -> Result<u64, FsError> {
    fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0)
}

/// Fill the disk with data of the file `ino`, up to the last block that data
/// may have.
fn fill_with_data(fs: &mut Fs, ino: u64) {
    let mut end = 0;
    for len in [64 * BLK, BLK] {
        until_full(fs, |fs, _| {
            fs.write(ino, end, &vec![9; len as usize])?;
            end += len;
            Ok(())
        });
    }
}

/// Fill the disk with files that have no data. They need long names, or
/// there would be a great many.
fn fill_with_names(fs: &mut Fs) {
    until_full(fs, |fs, i| {
        create(fs, &format!("{i:06}{}", "n".repeat(200))).map(drop)
    });
}

/// A disk of 64 MiB, full, with a file of 24 MiB that has 3,072 extents.
/// Returns the number of the file and the data blocks of the other one,
/// "data".
fn full_with_large_file(fs: &mut Fs) -> (u64, u64) {
    assert_eq!(fs.block_count(), 64 << 8);
    let ino = create(fs, "large").unwrap();
    // From the end: the tree nodes are half full.
    for i in (0..3072).rev() {
        fs.write(ino, i * 2 * BLK, &[i as u8; BLOCK_SIZE]).unwrap();
    }
    create(fs, "small").unwrap();
    let data = create(fs, "data").unwrap();
    fill_with_data(fs, data);
    fill_with_names(fs);
    (ino, fs.check().unwrap().data_blocks - 3072)
}

fn is_whole(fs: &Fs, ino: u64) -> bool {
    let size = fs.getattr(ino).unwrap().size;
    let block = |i: u64| fs.read(ino, i * 2 * BLK, BLOCK_SIZE).unwrap();
    size == 6143 * BLK && (0..3072).all(|i| block(i) == [i as u8; BLOCK_SIZE])
}

/// Take away the large file with `op`. While that is refused everything is
/// still there; `room` may then make some. In the end all blocks of the file
/// are free.
fn large_file_goes(
    mut fs: Fs,
    mut reopen: Reopen,
    op: fn(&mut Fs) -> Result<(), FsError>,
    room: fn(&mut Fs),
) -> Fs {
    let (ino, others) = full_with_large_file(&mut fs);
    let mut tries = 0;
    while !done(op(&mut fs)) {
        let found = fs.lookup(ROOT_INO, b"large").unwrap();
        assert_eq!(
            found.map(|f| f.0),
            Some(ino),
            "NoSpace, but the name is gone"
        );
        assert!(fs.lookup(ROOT_INO, b"small").unwrap().is_some());
        assert!(is_whole(&fs, ino), "NoSpace, but data is gone");
        tries += 1;
        assert!(tries < 5, "no way to delete");
        room(&mut fs);
        commits(&mut fs);
    }
    commits(&mut fs);
    assert_eq!(fs.check().unwrap().data_blocks, others);
    assert!(fs.free_block_count() > 3072);
    let fs = reopen(fs);
    assert_eq!(fs.check().unwrap().data_blocks, others);
    fs
}

pub fn a_deleted_file_gives_all_its_blocks_back(fs: Fs, reopen: Reopen) {
    let fs = large_file_goes(fs, reopen, |fs| fs.unlink(ROOT_INO, b"large"), |_| ());
    assert!(fs.lookup(ROOT_INO, b"large").unwrap().is_none());
}

pub fn a_rename_replaces_a_large_file_or_leaves_both(fs: Fs, reopen: Reopen) {
    let rename = |fs: &mut Fs| fs.rename(ROOT_INO, b"small", ROOT_INO, b"large");
    // Like any change of names it leaves the last blocks to deletes. The
    // files without data hold those that it needs.
    let room = |fs: &mut Fs| {
        for (name, ..) in fs.readdir(ROOT_INO).unwrap() {
            if name.starts_with(b"0") {
                fs.unlink(ROOT_INO, &name).unwrap();
            }
        }
    };
    let fs = large_file_goes(fs, reopen, rename, room);
    let (ino, _) = fs.lookup(ROOT_INO, b"large").unwrap().unwrap();
    assert_eq!(fs.getattr(ino).unwrap().size, 0);
    assert!(fs.lookup(ROOT_INO, b"small").unwrap().is_none());
}

/// What fills the disk.
#[derive(Clone, Copy, Debug)]
pub enum Full {
    Data,
    Names,
    Snapshots,
    Attributes,
    All,
}

pub const KINDS: [Full; 5] = [
    Full::Data,
    Full::Names,
    Full::Snapshots,
    Full::Attributes,
    Full::All,
];

fn fill_with(fs: &mut Fs, kind: Full) {
    let f = create(fs, "f").unwrap();
    let data = create(fs, "data").unwrap();
    // Files of many tree nodes, for the end.
    let mut many = Vec::new();
    for i in 0..if matches!(kind, Full::Snapshots | Full::All) {
        400
    } else {
        0
    } {
        many.push(create(fs, &format!("m{i}")).unwrap());
    }
    let snapshots = |fs: &mut Fs, most: u64| {
        until_full(fs, |fs, i| {
            if i >= most {
                return Err(FsError::NoSpace);
            }
            // Each snapshot keeps some blocks of its own.
            fs.write(f, i % 7 * BLK, &[i as u8; 100])?;
            fs.snapshot_create(format!("s{i}").as_bytes())?;
            fs.commit().map(drop)
        });
        // Then to the last block, without new data.
        until_full(fs, |fs, i| {
            if i >= most {
                return Err(FsError::NoSpace);
            }
            fs.snapshot_create(format!("t{i}").as_bytes()).map(drop)
        });
    };
    let attributes = |fs: &mut Fs| {
        for len in [20_000, 1000, 10] {
            until_full(fs, |fs, i| {
                fs.setxattr(f, format!("{len}-{i}").as_bytes(), &vec![1; len])
            });
        }
    };
    match kind {
        Full::Data => fill_with_data(fs, data),
        Full::Names => fill_with_names(fs),
        Full::Snapshots => snapshots(fs, u64::MAX),
        Full::Attributes => attributes(fs),
        Full::All => {
            snapshots(fs, 41);
            fill_with_data(fs, data);
            attributes(fs);
            fill_with_names(fs);
        }
    }
    // Small changes, down to the last block that they get.
    until_full(fs, |fs, i| {
        if i >= 100 {
            return Err(FsError::NoSpace);
        }
        let size = 10 + i;
        fs.truncate(f, size)
    });
    // Each tree node that a snapshot shares is copied, and none comes back.
    let attrs = SetAttrs {
        mode: Some(0o600),
        ..Default::default()
    };
    let mut refused = 0;
    for ino in many {
        if !done(fs.setattr(ino, &attrs)) {
            refused += 1;
            commits(fs);
        }
    }
    println!("{kind:?}: {refused} of the small changes refused");
}

/// Try everything that makes space, each with a few commits.
fn delete_everything(fs: &mut Fs, snapshots_first: bool, ctx: &str) {
    let gets_through = |fs: &mut Fs, op: &dyn Fn(&mut Fs) -> Result<(), FsError>| {
        (0..4).any(|_| {
            let ok = done(op(fs));
            if !ok {
                commits(fs);
            }
            ok
        })
    };
    let names = |fs: &mut Fs| {
        for (name, _, typ) in fs.readdir(ROOT_INO).unwrap() {
            if name.starts_with(b".") {
                continue;
            }
            assert_ne!(typ, FTYPE_DIR);
            // While snapshots hold all blocks this may be refused.
            gets_through(fs, &|fs| fs.unlink(ROOT_INO, &name));
        }
    };
    if !snapshots_first {
        names(fs);
    }
    for (id, name) in fs.snapshot_list().unwrap() {
        let ok = gets_through(fs, &|fs| fs.snapshot_delete(id));
        assert!(ok, "{ctx}: snapshot {name:?} cannot be deleted");
    }
    names(fs);
    let left = fs.readdir(ROOT_INO).unwrap();
    let left = left.iter().filter(|(n, ..)| !n.starts_with(b".")).count();
    assert_eq!(left, 0, "{ctx}: files that cannot be deleted");
}

/// However a disk was filled, it can be emptied, and then takes as much as
/// before.
pub fn a_full_disk_can_be_emptied(
    kind: Full,
    make: &mut dyn FnMut(u64) -> (Fs, Reopen),
    sizes: &[u64],
) {
    for &blocks in sizes {
        for snapshots_first in [false, true] {
            let ctx = format!("{kind:?}, {blocks} blocks, snapshots first: {snapshots_first}");
            let (mut fs, mut reopen) = make(blocks);
            commits(&mut fs);
            let free = fs.free_block_count();
            fill_with(&mut fs, kind);
            fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
            fs = reopen(fs);
            delete_everything(&mut fs, snapshots_first, &ctx);
            commits(&mut fs);
            // Rewrites the file of the attributes: nothing is left.
            let f = create(&mut fs, "f").unwrap();
            fs.setxattr(f, b"a", b"v").unwrap();
            fs.unlink(ROOT_INO, b"f").unwrap();
            commits(&mut fs);
            let report = fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
            assert!(
                report.data_blocks <= 1,
                "{ctx}: {} left",
                report.data_blocks
            );
            // The file of the attributes takes one block, and a volume keeps
            // some more until later commits.
            assert!(fs.free_block_count() + 8 >= free, "{ctx}");
            fs = reopen(fs);
            fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
        }
    }
}

/// A symlink whose target does not fit is refused, and has no name.
pub fn a_symlink_fits_or_does_not_exist(mut fs: Fs, _: Reopen) {
    let data = create(&mut fs, "data").unwrap();
    fill_with_data(&mut fs, data);
    let mut refused = 0;
    until_full(&mut fs, |fs, i| {
        let name = format!("link{i}");
        let r = fs.symlink(ROOT_INO, name.as_bytes(), &[b't'; 1000], 0, 0);
        if r.is_err() {
            refused += 1;
            let entry = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
            assert_eq!(entry, None, "a refused symlink has a name");
        }
        r.map(drop)
    });
    assert!(refused > 0);
    fs.check().unwrap();
}

/// An attribute that does not fit is refused, and none of the others is lost.
pub fn a_refused_attribute_costs_no_other(mut fs: Fs, mut reopen: Reopen) {
    let f = create(&mut fs, "f").unwrap();
    let data = create(&mut fs, "data").unwrap();
    fs.setxattr(f, b"first", b"one").unwrap();
    fs.setxattr(f, b"second", &[2; 9000]).unwrap();
    fill_with_data(&mut fs, data);
    fill_with_names(&mut fs);
    let check = |fs: &mut Fs, what: &str| {
        let mut names = fs.listxattrs(f).unwrap();
        names.sort();
        assert_eq!(names, [&b"first"[..], b"second"], "{what}");
        let first = fs.getxattr(f, b"first").unwrap();
        assert_eq!(first.as_deref(), Some(&b"one"[..]), "{what}");
        let second = fs.getxattr(f, b"second").unwrap();
        assert_eq!(second, Some(vec![2; 9000]), "{what}");
    };
    for name in [&b"large"[..], b"second"] {
        let r = fs.setxattr(f, name, &[3; 65_536]);
        assert!(!done(r), "an attribute of 16 blocks fits on a full disk");
        commits(&mut fs);
        fs = reopen(fs);
        check(&mut fs, "after a reopen");
    }
    fs.check().unwrap();
}

/// The attributes of a deleted file are gone, also when the file that holds
/// them was not written since; and its next change drops them there.
pub fn attributes_of_a_deleted_file_stay_away(mut fs: Fs, mut reopen: Reopen) {
    let f = create(&mut fs, "f").unwrap();
    let g = create(&mut fs, "g").unwrap();
    let h = create(&mut fs, "h").unwrap();
    for ino in [f, g, h] {
        fs.setxattr(ino, b"a", &[7; 5000]).unwrap();
    }
    fs.commit().unwrap();
    // Without loading the attributes first.
    fs = reopen(fs);
    fs.unlink(ROOT_INO, b"f").unwrap();
    fs.rename(ROOT_INO, b"h", ROOT_INO, b"g").unwrap();
    fs.commit().unwrap();
    fs = reopen(fs);
    for gone in [f, g] {
        assert!(!fs.listxattrs(gone).is_ok_and(|names| !names.is_empty()));
    }
    assert_eq!(fs.getxattr(h, b"a").unwrap(), Some(vec![7; 5000]));
    fs.setxattr(h, b"b", b"").unwrap();
    let (file, _) = fs.lookup(ROOT_INO, b".xattrs").unwrap().unwrap();
    // Two entries, of one file.
    let size = fs.getattr(file).unwrap().size;
    assert_eq!(size, 2 * (8 + 4 + 1 + 4) + 5000);
    fs.commit().unwrap();
    fs = reopen(fs);
    fs.check().unwrap();
    assert_eq!(fs.listxattrs(h).unwrap().len(), 2);
}
