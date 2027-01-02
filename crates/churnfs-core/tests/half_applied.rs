//! Storage errors in the middle of a change on an image: see the shared
//! module. Also what the failed state does to commits, waiters and the
//! server's hook, and which errors must not cause it.

#[path = "half_applied_common/mod.rs"]
mod common;

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use churnfs_core::block::BlockDevice;
use churnfs_core::engine::{Fs, FsError, SetAttrs, ROOT_INO};
use churnfs_core::{Block, BLOCK_SIZE};
use common::{is_half_applied, Op, Rig, Seen};

/// An in-memory disk that can fail its nth read or write.
struct Disk {
    blocks: Mutex<Vec<Block>>,
    /// Calls until the failing one (0: none armed), and calls so far.
    fail_read: AtomicUsize,
    fail_write: AtomicUsize,
    reads: AtomicUsize,
    writes: AtomicUsize,
}

impl Disk {
    fn new(blocks: Vec<Block>) -> Arc<Self> {
        Arc::new(Disk {
            blocks: Mutex::new(blocks),
            fail_read: AtomicUsize::new(0),
            fail_write: AtomicUsize::new(0),
            reads: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
        })
    }

    fn empty(n: usize) -> Arc<Self> {
        Self::new(vec![[0; BLOCK_SIZE]; n])
    }

    fn copy(&self) -> Arc<Self> {
        Self::new(self.blocks.lock().unwrap().clone())
    }

    fn call(count: &AtomicUsize, fail: &AtomicUsize) -> std::io::Result<()> {
        count.fetch_add(1, SeqCst);
        let left = fail.load(SeqCst);
        fail.store(left.saturating_sub(1), SeqCst);
        if left == 1 {
            return Err(std::io::Error::other("injected failure"));
        }
        Ok(())
    }
}

impl BlockDevice for Disk {
    fn block_count(&self) -> u64 {
        self.blocks.lock().unwrap().len() as u64
    }
    fn read_block(&self, n: u64, buf: &mut Block) -> std::io::Result<()> {
        Self::call(&self.reads, &self.fail_read)?;
        *buf = self.blocks.lock().unwrap()[n as usize];
        Ok(())
    }
    fn write_block(&self, n: u64, buf: &Block) -> std::io::Result<()> {
        Self::call(&self.writes, &self.fail_write)?;
        self.blocks.lock().unwrap()[n as usize] = *buf;
        Ok(())
    }
    fn sync(&self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Image {
    base: Arc<Disk>,
    disk: Arc<Disk>,
    fail_writes: bool,
}

impl Image {
    fn new(fail_writes: bool) -> Self {
        Self::with(fail_writes, common::populate)
    }

    fn with(fail_writes: bool, populate: fn(&mut Fs)) -> Self {
        let base = Disk::empty(4096);
        let mut fs = Fs::format_on(base.clone(), 4096).unwrap();
        populate(&mut fs);
        Image {
            disk: base.clone(),
            base,
            fail_writes,
        }
    }
}

impl Rig for Image {
    fn open(&mut self) -> Fs {
        self.disk = self.base.copy();
        let mut fs = Fs::open_on(self.disk.clone()).unwrap();
        common::set_quotas(&mut fs);
        fs.set_node_cache_cap(1);
        fs
    }

    fn arm(&self, n: usize) {
        self.disk.reads.store(0, SeqCst);
        self.disk.writes.store(0, SeqCst);
        if self.fail_writes {
            self.disk.fail_write.store(n, SeqCst);
        } else {
            self.disk.fail_read.store(n, SeqCst);
        }
    }

    fn calls(&self) -> usize {
        if self.fail_writes {
            self.disk.writes.load(SeqCst)
        } else {
            self.disk.reads.load(SeqCst)
        }
    }

    fn reopen(&self) -> Fs {
        Fs::open_on(self.disk.copy()).unwrap()
    }
}

fn check(name: &str, seen: Seen) {
    assert!(seen.harmless > 0, "{name}: {seen:?}");
    assert!(seen.failed > 0, "{name}: {seen:?}");
}

#[test]
fn rename_over_a_file_with_every_read_failing() {
    let seen = common::sweep(&mut Image::new(false), "rename", common::rename_over_file);
    check("rename", seen);
}

fn sweep_part(part: usize) {
    let mut img = Image::new(false);
    for (name, op) in common::part(part, 3) {
        check(name, common::sweep(&mut img, name, *op));
    }
}

#[test]
fn every_change_with_every_read_failing_0() {
    sweep_part(0);
}

#[test]
fn every_change_with_every_read_failing_1() {
    sweep_part(1);
}

#[test]
fn every_change_with_every_read_failing_2() {
    sweep_part(2);
}

/// Only file data is written before the commit.
#[test]
fn every_change_with_every_write_failing() {
    let mut img = Image::new(true);
    // The second write goes to the blocks of the first, in place.
    let twice: Op = |fs| {
        let f = common::ino(fs, common::BIG)?;
        fs.write(f, 4096, &[1; 5000])?;
        fs.write(f, 5000, &[2; 100])
    };
    for (name, op) in common::OPS.iter().chain([&("write twice", twice)]) {
        let writes = [
            "overwrite",
            "extend",
            "truncate",
            "setattr size and mode",
            "symlink",
            "setxattr",
            "removexattr",
            "write twice",
        ];
        if writes.contains(name) {
            let seen = common::sweep(&mut img, name, *op);
            assert!(seen.failed > 0 && seen.harmless == 0, "{name}: {seen:?}");
        }
    }
}

/// A file whose extents fill many tree nodes.
#[test]
fn unlink_of_many_extents_with_reads_failing() {
    let mut img = Image::with(false, common::populate_many_extents);
    check(
        "unlink",
        common::sweep_many_extents(&mut img, 0, |fs, op| op(fs)),
    );
}

#[test]
fn truncate_of_many_extents_with_reads_and_writes_failing() {
    let mut img = Image::with(false, common::populate_many_extents);
    check(
        "truncate",
        common::sweep_many_extents(&mut img, 1, |fs, op| op(fs)),
    );
    // The only write is the new last block.
    let mut img = Image::with(true, common::populate_many_extents);
    let seen = common::sweep_many_extents(&mut img, 1, |fs, op| op(fs));
    assert!(seen.failed == 1 && seen.harmless == 0, "{seen:?}");
}

#[test]
fn changes_that_take_a_run_apart_with_reads_and_writes_failing() {
    for (name, op) in common::RUN_OPS {
        let mut img = Image::with(false, common::populate_runs);
        let seen = common::sweep(&mut img, name, *op);
        assert!(seen.harmless > 0, "{name}: {seen:?}");
        let mut img = Image::with(true, common::populate_runs);
        let seen = common::sweep(&mut img, name, *op);
        // The last one writes three blocks, a truncate to a border none.
        let writes = match *name {
            "truncate to a border in a run" => 0,
            "overwrite over the end of two runs" => 3,
            _ => 1,
        };
        assert_eq!((seen.failed, seen.harmless), (writes, 0), "{name}");
    }
}

/// A formatted image with the committed file "f" holding "old".
fn small() -> (Arc<Disk>, Fs, u64) {
    let disk = Disk::empty(1024);
    let mut fs = Fs::format_on(disk.clone(), 1024).unwrap();
    let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(f, 0, b"old").unwrap();
    fs.commit().unwrap();
    (disk, fs, f)
}

/// Make a change fail halfway: a new block is allocated, then its write
/// fails.
fn trip(disk: &Disk, fs: &mut Fs, f: u64) {
    disk.fail_write.store(1, SeqCst);
    let e = fs.truncate(f, 1).unwrap_err();
    assert!(matches!(e, FsError::Store(_)), "{e:?}");
    assert!(is_half_applied(&fs.check_writable().unwrap_err()));
}

#[test]
fn ordinary_errors_do_not_trip() {
    let (_disk, mut fs, f) = small();
    let d = fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
    fs.create(d, b"x", 0o644, 0, 0).unwrap();
    fs.set_quota(7, 2).unwrap();
    let mine = fs.create(ROOT_INO, b"mine", 0o644, 7, 0).unwrap();
    fs.write(f, 0, &[1; 5 * 4096]).unwrap();
    let chown = SetAttrs {
        uid: Some(7),
        ..Default::default()
    };
    let before = common::walk(&mut fs);
    let errors: Vec<Result<(), FsError>> = vec![
        fs.unlink(ROOT_INO, b"none"),
        fs.rmdir(ROOT_INO, b"none"),
        fs.rename(ROOT_INO, b"none", ROOT_INO, b"f"),
        fs.create(ROOT_INO, b"f", 0o644, 0, 0).map(drop),
        fs.link(f, ROOT_INO, b"d"),
        fs.rmdir(ROOT_INO, b"d"),
        fs.rmdir(ROOT_INO, b"f"),
        fs.unlink(ROOT_INO, b"d"),
        fs.rename(ROOT_INO, b"d", d, b"itself"),
        fs.mkdir(ROOT_INO, b"a/b", 0o755, 0, 0).map(drop),
        fs.write(d, 0, b"x"),
        fs.truncate(999, 0),
        fs.setxattr(f, b"", b"v"),
        fs.snapshot_create(b"").map(drop),
        fs.snapshot_delete(9),
        fs.write(mine, 0, &[1; 5 * 4096]),
        fs.setattr(f, &chown),
        fs.symlink(ROOT_INO, b"s", b"t", 7, 0).map(drop),
    ];
    for (i, r) in errors.iter().enumerate() {
        assert!(r.is_err(), "case {i}");
        fs.check_writable()
            .unwrap_or_else(|e| panic!("case {i}, {r:?}: {e:?}"));
    }
    assert_eq!(common::walk(&mut fs), before);
    fs.commit().unwrap();

    // Fill the image, first with data, then with files.
    let mut off = 0;
    let e = loop {
        match fs.write(f, off, &[2; 4096]) {
            Ok(()) => off += 4096,
            Err(e) => break e,
        }
    };
    assert!(matches!(e, FsError::NoSpace), "{e:?}");
    let e = (0..)
        .find_map(|i| {
            let name = format!("n{i}");
            fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).err()
        })
        .unwrap();
    assert!(
        matches!(
            e,
            FsError::NoSpace | FsError::Store(churnfs_core::store::StoreError::NoSpace)
        ),
        "{e:?}"
    );
    fs.check_writable().unwrap();
    fs.commit().unwrap();
}

/// The commit in flight was staged before the change that fails, so it can
/// be finished once it is written. Later tickets get an error, at once and
/// for good.
#[test]
fn failure_wakes_waiters() {
    let (disk, mut fs, f) = small();
    fs.write(f, 0, b"new").unwrap();
    let first = fs.mark_txg_dirty();
    let p = fs.prepare_sync().unwrap().unwrap();
    fs.write_sync(&p).unwrap();
    let second = fs.mark_txg_dirty();
    let wait = |id| {
        let (tx, rx) = mpsc::channel();
        let txg = fs.txg();
        std::thread::spawn(move || tx.send(txg.wait(id)));
        rx
    };
    let (rx1, rx2) = (wait(first), wait(second));
    let limit = Duration::from_secs(5);
    assert!(rx2.recv_timeout(Duration::from_millis(50)).is_err());
    trip(&disk, &mut fs, f);
    assert!(rx2.recv_timeout(limit).unwrap().is_err());

    assert!(fs.finish_sync(p).unwrap());
    // A waiter may have seen the failure before the finish; a new one
    // finds the txg durable.
    let _ = rx1.recv_timeout(limit).unwrap();
    fs.txg().wait(first).unwrap();
    let third = fs.mark_txg_dirty();
    for id in [second, third] {
        assert!(wait_soon(&fs, id, limit).is_err());
    }
    let fs = Fs::open_on(disk.copy()).unwrap();
    assert_eq!(fs.read(f, 0, 9).unwrap(), b"new");
}

fn wait_soon(fs: &Fs, id: u64, limit: Duration) -> Result<(), String> {
    let (tx, rx) = mpsc::channel();
    let txg = fs.txg();
    std::thread::spawn(move || tx.send(txg.wait(id)));
    rx.recv_timeout(limit).expect("the waiter hangs")
}

#[test]
fn unwritten_commit_is_not_retried_after_a_failure() {
    let (disk, mut fs, f) = small();
    fs.write(f, 0, b"new").unwrap();
    let ticket = fs.mark_txg_dirty();
    let p = fs.prepare_sync().unwrap().unwrap();
    disk.fail_write.store(1, SeqCst);
    assert!(matches!(fs.write_sync(&p), Err(FsError::Store(_))));
    trip(&disk, &mut fs, f);
    assert!(is_half_applied(&fs.write_sync(&p).unwrap_err()));
    assert!(is_half_applied(&fs.prepare_sync().err().unwrap()));
    assert!(is_half_applied(&fs.commit().unwrap_err()));
    assert!(fs.finish_sync(p).is_err());
    assert!(wait_soon(&fs, ticket, Duration::from_secs(5)).is_err());
    let fs = Fs::open_on(disk.copy()).unwrap();
    fs.check().unwrap();
    assert_eq!(fs.read(f, 0, 9).unwrap(), b"old");
}

/// The server exits in the hook. It must run once, also when a change
/// inside a change fails, and stay when the filesystem is replaced.
#[test]
fn hook_runs_once_and_survives_a_replacement() {
    let (_, mut fs, _) = small();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let c = calls.clone();
    fs.set_on_failed(Arc::new(move |e: &str| {
        c.lock().unwrap().push(e.to_string())
    }));
    let (disk, new, f) = small();
    fs.replace_with(new);
    assert!(calls.lock().unwrap().is_empty());

    disk.fail_write.store(1, SeqCst);
    let attrs = SetAttrs {
        size: Some(1),
        ..Default::default()
    };
    assert!(fs.setattr(f, &attrs).is_err());
    assert!(is_half_applied(&fs.setattr(f, &attrs).unwrap_err()));
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0].contains("injected failure"), "{calls:?}");
}
