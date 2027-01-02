//! The changes of a volume in the log of a node (`local_log`), and repeated by
//! the next owner of the volume, which takes it over in the bucket. The server
//! does this from item 3.36 on; here the test is the server.

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, Mutex};

use churnfs_core::engine::{
    ChangeLog, Fs, FsError, Inode, LogPosition, SetAttrs, FTYPE_DIR, FTYPE_SYMLINK, ROOT_INO,
};
use churnfs_object::keys::test_id;
use churnfs_object::local_log::sim::SimDisk;
use churnfs_object::local_log::{
    LastBeat, LocalLog, LogDir, LogNotify, LogOptions, Outcome, Recovered, Verdict, VolumeId,
};
use churnfs_object::{create_volume, open_volume, MemObjectStore};

/// What [`LogNotify`] says, to the one who waits.
struct Heard(Mutex<Sender<Outcome>>);

impl LogNotify for Heard {
    fn logged(&self, _: VolumeId, _: u64, what: Outcome) {
        _ = self.0.lock().unwrap().send(what);
    }
}

/// Between the engine and the log.
struct VolumeLog {
    log: Arc<LocalLog>,
    volume: VolumeId,
    epoch: u64,
    /// The newest change that the bucket has.
    stored: AtomicU64,
    last: AtomicU64,
}

impl ChangeLog for VolumeLog {
    fn record(&self, seq: u64, head: &[u8], data: &[u8]) {
        let record = [head, data].concat();
        let (stored, volume) = (self.stored.load(SeqCst), self.volume);
        // Refused after a barrier, until the next commit.
        _ = self.log.append(volume, self.epoch, seq, stored, &record);
        self.last.store(seq, SeqCst);
    }
    fn barrier(&self, seq: u64) {
        self.last.store(seq, SeqCst);
    }
}

fn start(disk: &SimDisk, last: Option<LastBeat>, heard: Sender<Outcome>) -> (LocalLog, Recovered) {
    let options = LogOptions {
        size: 256 << 20,
        may_vanish: true,
    };
    let dir = LogDir::on(Arc::new(disk.clone()), &options).unwrap();
    dir.recover(last, Arc::new(Heard(Mutex::new(heard))))
        .unwrap()
}

/// Every name with all attributes and the content.
fn all(fs: &Fs) -> Vec<(u64, Vec<u8>, Inode, Vec<u8>)> {
    let mut out = Vec::new();
    let mut dirs = vec![ROOT_INO];
    while let Some(d) = dirs.pop() {
        for (name, ino, typ) in fs.readdir(d).unwrap() {
            let inode = fs.getattr(ino).unwrap();
            let data = match typ {
                FTYPE_DIR => Vec::new(),
                FTYPE_SYMLINK => fs.readlink(ino).unwrap(),
                _ => fs.read(ino, 0, inode.size as usize).unwrap(),
            };
            if typ == FTYPE_DIR && ino != d && ino != fs.getattr(d).unwrap().parent {
                dirs.push(ino);
            }
            out.push((d, name, inode, data));
        }
    }
    out
}

fn change(fs: &mut Fs, mut rnd: impl FnMut(u64) -> u64) -> Result<(), FsError> {
    let name = |n: u64| format!("n{n}").into_bytes();
    let (a, b) = (name(rnd(12)), name(rnd(12)));
    let found = fs.lookup(ROOT_INO, &a)?;
    let attrs = SetAttrs {
        size: Some(rnd(30_000)),
        mtime: Some(rnd(1000)),
        uid: Some(7),
        ..Default::default()
    };
    match (rnd(12), found) {
        (0, _) => fs.mkdir(ROOT_INO, &a, 0o755, 1, 2).map(drop),
        (1, _) => fs.symlink(ROOT_INO, &a, b"target", 1, 2).map(drop),
        (_, None) => fs.create_with(ROOT_INO, &a, 0o644, 1, 2, &attrs).map(drop),
        (_, Some((_, FTYPE_DIR))) => fs.rmdir(ROOT_INO, &a),
        (2, _) => fs.unlink(ROOT_INO, &a),
        (3, _) => fs.rename(ROOT_INO, &a, ROOT_INO, &b),
        (4, Some((ino, _))) => fs.link(ino, ROOT_INO, &b),
        (5, Some((ino, _))) => fs.setattr(ino, &attrs),
        (_, Some((ino, _))) => {
            let data = vec![rnd(255) as u8; 1 + rnd(20_000) as usize];
            fs.write_as(ino, rnd(30_000), &data, Some(0o600))
        }
    }
}

/// A node changes a volume, commits now and then, and dies. The next owner
/// opens it at the last commit, with other numbers for what it will make, and
/// repeats the rest from the log. It may die in the middle of that too.
fn nodes_die(seed: u64) {
    let mut x = (seed + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut rnd = move |n: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 8) % n
    };
    let net = Arc::new(MemObjectStore::new());
    let disk = SimDisk::new(seed);
    let (heard, mut answers) = channel();
    let (log, found) = start(&disk, None, heard);
    assert_eq!(found.verdict, Verdict::New);
    let mut log = Arc::new(log);
    let (mut fs, _sink) = create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 20).unwrap();
    let volume = fs.uuid();
    let mut repeated = 0;
    for epoch in 1..=4 {
        let hook = Arc::new(VolumeLog {
            log: log.clone(),
            volume,
            epoch,
            stored: AtomicU64::new(0),
            last: AtomicU64::new(0),
        });
        fs.set_change_log(hook.clone()).unwrap();
        let mut from = LogPosition {
            seq: 0,
            change: fs.change_counter(),
        };
        for step in 0..60 {
            _ = change(&mut fs, &mut rnd);
            let barrier = rnd(20) == 0;
            if barrier {
                fs.setxattr(ROOT_INO, b"user.a", &[step]).unwrap();
                _ = change(&mut fs, &mut rnd);
            }
            if barrier || rnd(20) == 0 {
                fs.commit().unwrap();
                from = LogPosition {
                    seq: hook.last.load(SeqCst),
                    change: fs.change_counter(),
                };
                hook.stored.store(from.seq, SeqCst);
                log.committed(volume, epoch, from.seq);
            }
        }
        // Those that the bucket does not have are safe on the disk, then the
        // power goes.
        let last = hook.last.load(SeqCst);
        if last > from.seq {
            let mut known = log.want(volume, epoch, last);
            while known != Some(Outcome::SafeTo(last)) {
                assert!(!matches!(known, Some(Outcome::Refused(_))), "{known:?}");
                known = Some(answers.recv().unwrap());
            }
        }
        let want = all(&fs);
        let beat = LastBeat {
            log: log.id(),
            synced: log.synced(),
        };
        drop((fs, hook, log));
        disk.power_cut();

        let (heard, new) = channel();
        answers = new;
        let (new, found) = start(&disk, Some(beat), heard);
        assert_eq!(found.verdict, Verdict::Whole);
        log = Arc::new(new);
        let replay = |fs: &mut Fs, most: u64| {
            fs.begin_replay(from).unwrap();
            let mut n = 0;
            // There may still be some of the epoch before.
            if let Some(f) = found.volumes.iter().find(|f| f.epoch == epoch) {
                let mut each = |seq, record: &[u8]| {
                    fs.replay(seq, record).unwrap();
                    n += 1;
                    n < most
                };
                log.read(volume, f.log, f.epoch, from.seq + 1, &mut each)
                    .unwrap();
            }
            n
        };
        let after = last - from.seq;
        if after > 1 {
            let (mut dies, _sink) = open_volume(net.clone(), "r", test_id("v"), "n2").unwrap();
            replay(&mut dies, 1 + rnd(after - 1));
        }
        let (mut next, _sink) = open_volume(net.clone(), "r", test_id("v"), "n3").unwrap();
        assert!(next.change_counter() > from.change + (1 << 29));
        assert_eq!(replay(&mut next, u64::MAX), after);
        assert_eq!(next.end_replay().unwrap(), after);
        repeated += after;
        assert!(all(&next) == want, "seed {seed}, epoch {epoch}");
        next.mark_txg_dirty();
        next.commit().unwrap();
        next.check().unwrap();
        log.release(volume);
        fs = next;
    }
    assert!(repeated > 10, "seed {seed}: {repeated}");
}

#[test]
fn the_next_owner_has_every_change_from_the_log() {
    // One is enough: the simulated disk takes 600 MB of memory.
    nodes_die(0);
}
