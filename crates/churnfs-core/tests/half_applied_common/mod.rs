//! Shared by the half_applied tests of churnfs-core (images) and
//! churnfs-object (volumes): run a change with every single storage call
//! failing in turn. Whatever happens, a commit must leave the old or the
//! new state, never a mix.
#![allow(dead_code)]

use churnfs_core::engine::{Fs, FsError, SetAttrs, ROOT_INO};
use churnfs_core::wanted::Wanted;

/// A stored filesystem made by [`populate`], and the faults of its store.
pub trait Rig {
    /// A writable open of a fresh copy, with nothing cached.
    fn open(&mut self) -> Fs;
    /// Fail the `n`th storage call from now on, once.
    fn arm(&self, n: usize);
    /// Storage calls since [`Rig::arm`].
    fn calls(&self) -> usize;
    /// Open what is stored now, as after a crash of the last [`Rig::open`].
    fn reopen(&self) -> Fs;
}

/// The files [`populate`] makes, as `(directory, name)`.
pub const VICTIM: (&[u8], &[u8]) = (b"b", b"f050");
pub const LINKED: (&[u8], &[u8]) = (b"a", b"linked");
pub const BIG: (&[u8], &[u8]) = (b"a", b"big");

pub fn dir(fs: &Fs, name: &[u8]) -> Result<u64, FsError> {
    Ok(fs.lookup(ROOT_INO, name)?.ok_or(FsError::NotFound)?.0)
}

pub fn ino(fs: &Fs, (d, n): (&[u8], &[u8])) -> Result<u64, FsError> {
    Ok(fs.lookup(dir(fs, d)?, n)?.ok_or(FsError::NotFound)?.0)
}

/// Trees of several levels; hard links, xattrs, directories, a snapshot
/// that shares some blocks with the live files.
pub fn populate(fs: &mut Fs) {
    for d in [b"a", b"b"] {
        let dino = fs.mkdir(ROOT_INO, d, 0o755, 0, 0).unwrap();
        for i in 0..100u32 {
            let name = format!("f{i:03}");
            let f = fs
                .create(dino, name.as_bytes(), 0o644, 1000 + i % 2, 5)
                .unwrap();
            let blocks = if i % 10 == 0 { 3 } else { 1 };
            fs.write(f, 0, &vec![i as u8 + d[0]; blocks * 4096 - 100])
                .unwrap();
            if i % 10 == 9 {
                // Small segments: a volume reads and checks whole ones.
                fs.commit().unwrap();
            }
        }
    }
    let (a, b) = (dir(fs, b"a").unwrap(), dir(fs, b"b").unwrap());
    let big = fs.create(a, b"big", 0o600, 1000, 5).unwrap();
    for blk in (0..200).step_by(20) {
        fs.write(big, blk * 4096, &vec![7; 20 * 4096]).unwrap();
        fs.commit().unwrap();
    }
    let linked = fs.create(a, b"linked", 0o600, 1001, 5).unwrap();
    fs.write(linked, 0, b"two names").unwrap();
    fs.link(linked, b, b"other").unwrap();
    fs.mkdir(b, b"empty", 0o700, 1000, 5).unwrap();
    fs.mkdir(b, b"empty2", 0o700, 1001, 5).unwrap();
    let full = fs.mkdir(a, b"full", 0o700, 1000, 5).unwrap();
    fs.create(full, b"x", 0o600, 1000, 5).unwrap();
    let victim = ino(fs, VICTIM).unwrap();
    fs.setxattr(victim, b"user.k", b"victim").unwrap();
    fs.setxattr(linked, b"user.k", &[9; 5000]).unwrap();
    fs.snapshot_create(b"s1").unwrap();
    fs.commit().unwrap();
    // Unshare some of the trees and data from the snapshot.
    fs.write(big, 50 * 4096, &vec![8; 60 * 4096]).unwrap();
    fs.write(linked, 0, b"2").unwrap();
    fs.commit().unwrap();
}

/// Quotas live in memory only; every open sets them.
pub fn set_quotas(fs: &mut Fs) {
    for uid in [1000, 1001, 2000] {
        fs.set_quota(uid, 5000).unwrap();
    }
}

/// Everything a client can see, except inode numbers and times.
pub fn walk(fs: &mut Fs) -> Vec<String> {
    fn files(
        fs: &mut Fs,
        snap: Option<u64>,
        dir: u64,
        path: &str,
        out: &mut Vec<String>,
    ) -> Result<(), FsError> {
        let entries = match snap {
            Some(s) => fs.snapshot_readdir(s, dir)?,
            None => fs.readdir(dir)?,
        };
        for (name, ino, typ) in entries {
            let i = match snap {
                Some(s) => fs.snapshot_getattr(s, ino)?,
                None => fs.getattr(ino)?,
            };
            let path = format!("{path}/{}", String::from_utf8_lossy(&name));
            let data = match (typ, snap) {
                (churnfs_core::engine::FTYPE_DIR, _) => Vec::new(),
                (_, Some(s)) => fs.snapshot_read(s, ino, 0, i.size as usize)?,
                (_, None) => fs.read(ino, 0, i.size as usize)?,
            };
            let mut xattrs = Vec::new();
            if snap.is_none() {
                for n in fs.listxattrs(ino)? {
                    let v = fs.getxattr(ino, &n)?;
                    xattrs.push((n, v));
                }
                xattrs.sort();
            }
            let sum = churnfs_core::checksum::checksum32(&data);
            out.push(format!(
                "{snap:?} {path} {typ} {}/{} {:o} {}:{} n{} s{} {sum:08x} {}",
                i.ftype,
                data.len(),
                i.mode,
                i.uid,
                i.gid,
                i.nlink,
                i.size,
                churnfs_core::checksum::checksum32(format!("{xattrs:?}").as_bytes()),
            ));
            if typ == churnfs_core::engine::FTYPE_DIR {
                files(fs, snap, ino, &path, out)?;
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    files(fs, None, ROOT_INO, "", &mut out).expect("walk");
    let snaps = fs.snapshot_list().unwrap();
    for (id, name) in &snaps {
        out.push(format!("snapshot {id} {name:?}"));
        files(fs, Some(*id), ROOT_INO, "", &mut out).expect("walk snapshot");
    }
    for uid in [0, 1000, 1001, 2000] {
        out.push(format!("usage {uid} {}", fs.quota_usage(uid)));
    }
    out
}

/// By name, so that the tests also build on code without this error.
pub fn is_half_applied(e: &FsError) -> bool {
    format!("{e:?}").starts_with("HalfApplied")
}

/// What the failures of one sweep led to.
#[derive(Debug, Default)]
pub struct Seen {
    /// Nothing had changed; the filesystem went on.
    pub harmless: usize,
    /// Refused every later change and commit.
    pub failed: usize,
    /// The change succeeded all the same.
    pub succeeded: usize,
}

pub type Op = fn(&mut Fs) -> Result<(), FsError>;

fn stored(rig: &dyn Rig, ctx: &str) -> Vec<String> {
    let mut fs = rig.reopen();
    fs.check().unwrap_or_else(|e| panic!("{ctx}: check: {e:?}"));
    walk(&mut fs)
}

#[track_caller]
fn same(got: &[String], want: &[String], ctx: &str) {
    if got != want {
        let extra: Vec<_> = got.iter().filter(|l| !want.contains(l)).collect();
        let missing: Vec<_> = want.iter().filter(|l| !got.contains(l)).collect();
        panic!("{ctx}\n  unexpected: {extra:#?}\n  missing: {missing:#?}");
    }
}

/// Run `op` with its 1st, 2nd, ... storage call failing, until one run
/// makes fewer calls than that.
pub fn sweep(rig: &mut dyn Rig, name: &str, op: impl Fn(&mut Fs) -> Result<(), FsError>) -> Seen {
    sweep_some(rig, name, op, |n| n + 1)
}

/// The same for an operation of very many calls: after the call `n` the
/// next one to fail is `next(n)`.
fn sweep_some(
    rig: &mut dyn Rig,
    name: &str,
    op: impl Fn(&mut Fs) -> Result<(), FsError>,
    next: fn(usize) -> usize,
) -> Seen {
    drop(rig.open());
    let old = stored(rig, name);
    let mut fs = rig.open();
    op(&mut fs).unwrap_or_else(|e| panic!("{name} without a fault: {e:?}"));
    fs.commit().unwrap();
    drop(fs);
    let new = stored(rig, name);
    assert_ne!(old, new, "{name} changes nothing");

    let mut seen = Seen::default();
    for n in std::iter::successors(Some(1), |n| Some(next(*n))) {
        let ctx = format!("{name}, call {n} failing");
        let mut fs = rig.open();
        rig.arm(n);
        let r = op(&mut fs);
        if rig.calls() < n {
            r.unwrap_or_else(|e| panic!("{ctx}: {e:?} without a fault"));
            break;
        }
        match (r, fs.commit()) {
            (Ok(()), c) => {
                c.unwrap_or_else(|e| panic!("{ctx}: commit: {e:?}"));
                same(
                    &stored(rig, &ctx),
                    &new,
                    &format!("{ctx}: not the new state"),
                );
                seen.succeeded += 1;
            }
            (Err(_), Ok(())) => {
                same(&stored(rig, &ctx), &old, &format!("{ctx}: committed a mix"));
                op(&mut fs).unwrap_or_else(|e| panic!("{ctx}: retry: {e:?}"));
                fs.commit().unwrap();
                same(&stored(rig, &ctx), &new, &format!("{ctx}: retry"));
                seen.harmless += 1;
            }
            (Err(first), Err(e)) => {
                assert!(is_half_applied(&e), "{ctx}: commit: {e:?}");
                assert!(!is_half_applied(&first), "{ctx}: the cause is lost");
                let e = fs.create(ROOT_INO, b"later", 0o600, 0, 0).unwrap_err();
                assert!(is_half_applied(&e), "{ctx}: later change: {e:?}");
                assert!(is_half_applied(&fs.commit_async().unwrap_err()), "{ctx}");
                drop(fs);
                same(
                    &stored(rig, &ctx),
                    &old,
                    &format!("{ctx}: not the old state"),
                );
                seen.failed += 1;
            }
        }
    }
    eprintln!("{name}: {seen:?}");
    seen
}

/// A file whose extents fill many tree nodes.
pub fn populate_many_extents(fs: &mut Fs) {
    let f = fs.create(ROOT_INO, b"steps", 0o644, 1000, 5).unwrap();
    for i in 0..1100 {
        fs.write(f, i * 2 * 4096, &[i as u8; 10]).unwrap();
        if i % 100 == 99 {
            // Small segments: a volume reads and checks whole ones.
            fs.commit().unwrap();
        }
    }
}

/// Sweep one of [`MANY_EXTENTS`] on a filesystem of [`populate_many_extents`].
/// These make many calls: from the 30th on, every fifth fails.
/// `run` does the change.
pub fn sweep_many_extents(
    rig: &mut dyn Rig,
    i: usize,
    run: fn(&mut Fs, Op) -> Result<(), FsError>,
) -> Seen {
    let (name, op) = MANY_EXTENTS[i];
    let next = |n| if n < 30 { n + 1 } else { n + 5 };
    sweep_some(rig, name, |fs| run(fs, op), next)
}

pub const MANY_EXTENTS: &[(&str, Op)] = &[
    ("unlink of many extents", |fs| fs.unlink(ROOT_INO, b"steps")),
    ("truncate of many extents", |fs| {
        let f = dir(fs, b"steps")?;
        fs.truncate(f, 5)
    }),
];

/// A file whose extents have up to four blocks each, in several tree nodes.
pub fn populate_runs(fs: &mut Fs) {
    let f = fs.create(ROOT_INO, b"runs", 0o644, 1000, 5).unwrap();
    for i in 0..150 {
        // With a hole after every seven blocks.
        fs.write(f, i * 8 * 4096, &vec![i as u8; 7 * 4096]).unwrap();
        if i % 15 == 14 {
            fs.commit().unwrap();
        }
    }
    assert!(fs.debug_join_extents(4).unwrap() > 200);
    fs.commit().unwrap();
}

/// What takes an extent of [`populate_runs`] apart.
pub const RUN_OPS: &[(&str, Op)] = &[
    ("truncate into a run", |fs| {
        let f = dir(fs, b"runs")?;
        fs.truncate(f, 601 * 4096 + 5)
    }),
    ("truncate to a border in a run", |fs| {
        let f = dir(fs, b"runs")?;
        fs.truncate(f, 602 * 4096)
    }),
    ("overwrite in a run", |fs| {
        let f = dir(fs, b"runs")?;
        fs.write(f, 601 * 4096 + 5, &[1; 100])
    }),
    ("overwrite over the end of two runs", |fs| {
        let f = dir(fs, b"runs")?;
        fs.write(f, 603 * 4096 + 5, &[1; 2 * 4096])
    }),
];

pub fn rename_over_file(fs: &mut Fs) -> Result<(), FsError> {
    let (a, b) = (dir(fs, b"a")?, dir(fs, b"b")?);
    fs.rename(a, b"f010", b, VICTIM.1)
}

/// Every kind of change but the rename above.
pub const OPS: &[(&str, Op)] = &[
    ("rename over an empty directory", |fs| {
        let b = dir(fs, b"b")?;
        fs.rename(b, b"empty", b, b"empty2")
    }),
    ("rename a directory to another parent", |fs| {
        let (a, b) = (dir(fs, b"a")?, dir(fs, b"b")?);
        fs.rename(a, b"full", b, b"moved")
    }),
    ("rename over a file with a second link", |fs| {
        let (a, b) = (dir(fs, b"a")?, dir(fs, b"b")?);
        fs.rename(a, b"f020", b, b"other")
    }),
    ("create", |fs| {
        let a = dir(fs, b"a")?;
        fs.create(a, b"new", 0o600, 1000, 5).map(drop)
    }),
    ("mkdir", |fs| {
        let a = dir(fs, b"a")?;
        fs.mkdir(a, b"new", 0o700, 1000, 5).map(drop)
    }),
    ("symlink", |fs| {
        let a = dir(fs, b"a")?;
        fs.symlink(a, b"new", b"a/target", 1000, 5).map(drop)
    }),
    ("link", |fs| {
        let (f, b) = (ino(fs, (b"a", b"f030"))?, dir(fs, b"b")?);
        fs.link(f, b, b"new")
    }),
    ("unlink", |fs| {
        let b = dir(fs, b"b")?;
        fs.unlink(b, VICTIM.1)
    }),
    ("unlink a file of many blocks", |fs| {
        let a = dir(fs, b"a")?;
        fs.unlink(a, BIG.1)
    }),
    ("rmdir", |fs| {
        let b = dir(fs, b"b")?;
        fs.rmdir(b, b"empty")
    }),
    ("overwrite", |fs| {
        let f = ino(fs, BIG)?;
        fs.write(f, 45 * 4096 + 9, &[1; 3 * 4096])
    }),
    ("extend", |fs| {
        let f = ino(fs, VICTIM)?;
        fs.write(f, 5 * 4096, &[1; 5000])
    }),
    ("truncate", |fs| {
        let f = ino(fs, BIG)?;
        fs.truncate(f, 190 * 4096 + 5)
    }),
    ("setattr size and mode", |fs| {
        let f = ino(fs, (b"a", b"f030"))?;
        let attrs = SetAttrs {
            size: Some(4100),
            mode: Some(0o400),
            ..Default::default()
        };
        fs.setattr(f, &attrs)
    }),
    ("setattr uid", |fs| {
        let f = ino(fs, (b"a", b"f030"))?;
        let attrs = SetAttrs {
            uid: Some(2000),
            ..Default::default()
        };
        fs.setattr(f, &attrs)
    }),
    ("setxattr", |fs| {
        let f = ino(fs, (b"a", b"f030"))?;
        fs.setxattr(f, b"user.n", b"v")
    }),
    ("removexattr", |fs| {
        let f = ino(fs, LINKED)?;
        fs.removexattr(f, b"user.k").map(drop)
    }),
    ("snapshot_create", |fs| fs.snapshot_create(b"s2").map(drop)),
    ("snapshot_delete", |fs| fs.snapshot_delete(1)),
];

/// As the server does it: no change waits for the store under the lock.
pub fn unlocked(fs: &mut Fs, op: Op) -> Result<(), FsError> {
    let mut wanted = Wanted::default();
    for _ in 0..64 {
        if let Some(r) = fs.try_change(&mut wanted, op) {
            assert_eq!(wanted.late(), 0, "waited under the lock");
            return r;
        }
        wanted
            .fetch()
            .map_err(|e| FsError::Store(churnfs_core::store::StoreError::Io(e)))?;
    }
    panic!("no end after 64 fetches");
}

/// The [`OPS`] on files and directories.
pub fn file_ops() -> impl Iterator<Item = &'static (&'static str, Op)> {
    let other = [
        "setxattr",
        "removexattr",
        "snapshot_create",
        "snapshot_delete",
    ];
    OPS.iter().filter(move |(name, _)| !other.contains(name))
}

/// The [`OPS`] with an index of `part` modulo `parts`: the tests split
/// them to run in parallel.
pub fn part(part: usize, parts: usize) -> impl Iterator<Item = &'static (&'static str, Op)> {
    OPS.iter().skip(part).step_by(parts)
}
