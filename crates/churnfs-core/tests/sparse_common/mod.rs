//! Shared by the sparse_files tests of churnfs-core (images) and
//! churnfs-object (volumes): deleting and shrinking files takes time for
//! the blocks they have, not for their size, and frees exactly those.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::time::Duration;

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_core::{Block, BLOCK_SIZE};

/// The largest file, written out here: the tests must also build on code
/// without the limit.
pub const PIB: u64 = 1 << 50;
pub const BLK: u64 = BLOCK_SIZE as u64;

/// Closes a filesystem and opens what it committed.
pub type Reopen = Box<dyn FnMut(Fs) -> Fs + Send>;

/// Run `f` in a thread and fail if it takes longer than a minute. A
/// loop over all blocks of a 1 PiB file would take days.
pub fn in_time<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    let (tx, rx) = channel();
    let t = std::thread::spawn(move || {
        let r = f();
        let _ = tx.send(());
        r
    });
    if let Err(RecvTimeoutError::Timeout) = rx.recv_timeout(Duration::from_secs(60)) {
        panic!("not done after a minute");
    }
    t.join().unwrap_or_else(|e| std::panic::resume_unwind(e))
}

/// Data blocks in use, after a full check.
fn data_blocks(fs: &Fs) -> u64 {
    fs.check().unwrap().data_blocks
}

/// Where block `i` of `n` (from 1) goes in a file of `size` bytes.
fn place(size: u64, n: u64, i: u64) -> u64 {
    (size / BLK * i / n - 1) * BLK
}

/// Write `n` blocks spread over the first `size` bytes, the last at the end.
fn spread(fs: &mut Fs, ino: u64, size: u64, n: u64) {
    for i in 1..=n {
        let data = [i as u8; BLOCK_SIZE];
        fs.write(ino, place(size, n, i), &data).unwrap();
    }
}

/// Get rid of the blocks of a 1 PiB file in every way there is.
pub fn huge_file_goes_quickly(mut fs: Fs, mut reopen: Reopen) {
    let ways: [(&str, fn(&mut Fs, u64)); 3] = [
        ("unlink", |fs, _| fs.unlink(ROOT_INO, b"big").unwrap()),
        ("truncate", |fs, ino| fs.truncate(ino, 0).unwrap()),
        ("rename over", |fs, _| {
            fs.create(ROOT_INO, b"new", 0o644, 0, 0).unwrap();
            fs.rename(ROOT_INO, b"new", ROOT_INO, b"big").unwrap();
        }),
    ];
    for (name, way) in ways {
        let ino = fs.create(ROOT_INO, b"big", 0o644, 7, 0).unwrap();
        fs.commit().unwrap();
        fs = reopen(fs);
        let free = fs.free_block_count();
        spread(&mut fs, ino, PIB, 10);
        assert_eq!(fs.getattr(ino).unwrap().size, PIB);
        fs.commit().unwrap();
        fs = reopen(fs);
        assert_eq!(data_blocks(&fs), 10, "{name}");
        assert!(fs.free_block_count() < free, "{name}");

        way(&mut fs, ino);
        fs.commit().unwrap();
        assert_eq!(data_blocks(&fs), 0, "{name}");
        fs = reopen(fs);
        assert_eq!(data_blocks(&fs), 0, "{name}");
        assert_eq!(fs.free_block_count(), free, "{name}");
        assert!(fs.quota_usage(7) <= 1, "{name}");
        if name != "unlink" {
            fs.unlink(ROOT_INO, b"big").unwrap();
        }
    }
}

/// Extents are removed in steps of 1,024: files just around one and two
/// steps, deleted and cut in the middle.
pub fn steps_leave_nothing_behind(mut fs: Fs, mut reopen: Reopen) {
    let keep = fs.create(ROOT_INO, b"keep", 0o644, 0, 0).unwrap();
    for n in [1023, 1024, 1025, 2048, 2100] {
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        // The files with the next lower and higher number must not suffer.
        let after = fs.create(ROOT_INO, b"after", 0o644, 0, 0).unwrap();
        for i in [keep, after] {
            fs.write(i, 0, &[9; 3 * BLOCK_SIZE]).unwrap();
        }
        // Every third block, so that no two are neighbours.
        for i in 0..n {
            let data = (i as u32).to_le_bytes();
            fs.write(ino, i * 3 * BLK, &data).unwrap();
        }
        fs.commit().unwrap();
        assert_eq!(data_blocks(&fs), n + 6);
        // Cut inside block 6: blocks 0, 3 and 6 stay.
        fs.truncate(ino, 6 * BLK + 2).unwrap();
        fs.commit().unwrap();
        assert_eq!(data_blocks(&fs), 3 + 6, "{n}");
        fs.truncate(ino, n * 3 * BLK).unwrap();
        for i in 0..n {
            let want = if i < 3 { i as u8 } else { 0 };
            let got = fs.read(ino, i * 3 * BLK, 4).unwrap();
            assert_eq!(got, [want, 0, 0, 0], "{n}: {i}");
        }
        for i in 0..n {
            fs.write(ino, i * 3 * BLK, &[1]).unwrap();
        }
        fs.unlink(ROOT_INO, b"f").unwrap();
        for i in [keep, after] {
            assert_eq!(fs.read(i, 0, 1 << 20).unwrap(), [9; 3 * BLOCK_SIZE]);
        }
        fs.unlink(ROOT_INO, b"after").unwrap();
        fs.commit().unwrap();
        fs = reopen(fs);
        assert_eq!(data_blocks(&fs), 3, "{n}");
    }
}

/// A snapshot keeps the blocks of a deleted file, and gives them back.
pub fn snapshot_keeps_the_blocks(mut fs: Fs, mut reopen: Reopen) {
    fs.commit().unwrap();
    fs = reopen(fs);
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    spread(&mut fs, ino, PIB, 1500);
    fs.commit().unwrap();
    let snap = fs.snapshot_create(b"s").unwrap();
    // One block that is not in the snapshot.
    fs.write(ino, 5 * BLK, b"later").unwrap();
    fs.commit().unwrap();
    let free = fs.free_block_count();
    fs.unlink(ROOT_INO, b"f").unwrap();
    fs.commit().unwrap();
    fs = reopen(fs);
    assert!(fs.free_block_count() < free + 1000);
    for i in 1..=1500 {
        let at = place(PIB, 1500, i);
        let got = fs.snapshot_read(snap, ino, at, BLOCK_SIZE).unwrap();
        assert_eq!(got, [i as u8; BLOCK_SIZE], "{i}");
    }
    assert_eq!(fs.snapshot_read(snap, ino, 5 * BLK, 5).unwrap(), [0; 5]);
    let far = fs.snapshot_read(snap, ino, u64::MAX, 5).unwrap();
    assert!(far.is_empty());
    fs.snapshot_delete(snap).unwrap();
    fs.commit().unwrap();
    fs = reopen(fs);
    assert_eq!(data_blocks(&fs), 0);
    assert!(fs.free_block_count() > free + 1400);
}

/// A file of the model: its size and the blocks written.
#[derive(Clone, Default)]
struct File {
    ino: u64,
    size: u64,
    blocks: BTreeMap<u64, Box<Block>>,
}

impl File {
    fn write(&mut self, offset: u64, data: &[u8]) {
        for (i, b) in data.iter().enumerate() {
            let at = offset + i as u64;
            let blk = self.blocks.entry(at / BLK);
            blk.or_insert_with(|| Box::new([0; BLOCK_SIZE]))[(at % BLK) as usize] = *b;
        }
        self.size = self.size.max(offset + data.len() as u64);
    }

    fn truncate(&mut self, size: u64) {
        if size < self.size {
            self.blocks.split_off(&size.div_ceil(BLK));
            if let Some(b) = self.blocks.get_mut(&(size / BLK)) {
                b[(size % BLK) as usize..].fill(0);
            }
        }
        self.size = size;
    }

    fn read(&self, offset: u64, len: usize) -> Vec<u8> {
        let end = self.size.min(offset.saturating_add(len as u64));
        (offset..end)
            .map(|at| {
                let b = self.blocks.get(&(at / BLK));
                b.map_or(0, |b| b[(at % BLK) as usize])
            })
            .collect()
    }
}

/// Random writes, truncates, reads, deletes and snapshots on sparse files
/// of up to 1 PiB, compared with a model.
pub fn random_steps_match_a_model(mut fs: Fs, mut reopen: Reopen, steps: usize) {
    type Files = BTreeMap<u8, File>;
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let mut rnd = move |n: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 8) % n
    };
    // Few places far apart, so that steps meet each other.
    let places = [0, 1 << 30, 1 << 45, PIB - 40 * BLK];
    let mut files = Files::new();
    let mut snaps: Vec<(u64, Files)> = Vec::new();
    let mut committed = (files.clone(), snaps.clone());

    fn compare(fs: &Fs, snap: Option<u64>, files: &Files, blocks_only: bool) {
        for f in files.values() {
            let read = |offset, len| match snap {
                Some(s) => fs.snapshot_read(s, f.ino, offset, len).unwrap(),
                None => fs.read(f.ino, offset, len).unwrap(),
            };
            for (blk, data) in &f.blocks {
                let len = (f.size - blk * BLK).min(BLK) as usize;
                assert_eq!(read(blk * BLK, BLOCK_SIZE), data[..len], "{blk}");
            }
            assert!(blocks_only || read(f.size, 1).is_empty());
        }
    }

    for step in 0..steps {
        let name = rnd(5) as u8;
        let place = places[rnd(4) as usize] + rnd(40 * BLK);
        match rnd(100) {
            0..=44 => {
                let f = files.entry(name).or_insert_with(|| File {
                    ino: fs.create(ROOT_INO, &[b'a' + name], 0o644, 0, 0).unwrap(),
                    ..Default::default()
                });
                let len = rnd(3 * BLK).min(PIB - place) as usize;
                let data: Vec<u8> = (0..len).map(|i| (i + step) as u8 | 1).collect();
                fs.write(f.ino, place, &data).unwrap();
                if len > 0 {
                    f.write(place, &data);
                }
            }
            45..=64 => {
                if let Some(f) = files.get_mut(&name) {
                    fs.truncate(f.ino, place).unwrap();
                    f.truncate(place);
                }
            }
            65..=84 => {
                if let Some(f) = files.get(&name) {
                    let got = fs.read(f.ino, place, 9000).unwrap();
                    assert_eq!(got, f.read(place, 9000), "step {step}");
                    assert_eq!(fs.getattr(f.ino).unwrap().size, f.size);
                }
            }
            85..=89 => {
                if files.remove(&name).is_some() {
                    fs.unlink(ROOT_INO, &[b'a' + name]).unwrap();
                }
            }
            90..=91 if snaps.len() < 3 => {
                let id = fs.snapshot_create(format!("s{step}").as_bytes()).unwrap();
                snaps.push((id, files.clone()));
            }
            92..=93 if !snaps.is_empty() => {
                let (id, old) = snaps.swap_remove(rnd(snaps.len() as u64) as usize);
                compare(&fs, Some(id), &old, true);
                fs.snapshot_delete(id).unwrap();
            }
            94..=98 => {
                fs.commit().unwrap();
                committed = (files.clone(), snaps.clone());
            }
            99 => {
                // Without a commit: what came after the last one is lost.
                fs = reopen(fs);
                (files, snaps) = committed.clone();
                compare(&fs, None, &files, false);
            }
            _ => {}
        }
    }
    fs.commit().unwrap();
    fs = reopen(fs);
    let blocks: usize = files.values().map(|f| f.blocks.len()).sum();
    assert_eq!(data_blocks(&fs), blocks as u64);
    compare(&fs, None, &files, false);
    for (id, old) in &snaps {
        compare(&fs, Some(*id), old, false);
    }
    for (id, _) in snaps {
        fs.snapshot_delete(id).unwrap();
    }
    for name in files.keys() {
        fs.unlink(ROOT_INO, &[b'a' + name]).unwrap();
    }
    fs.commit().unwrap();
    assert_eq!(data_blocks(&reopen(fs)), 0);
}

/// Both ends of the largest file. By name, so that the tests also build on
/// code without this error.
pub fn limit(mut fs: Fs) {
    let is_too_big = |r: Result<(), FsError>| format!("{:?}", r.unwrap_err()) == "FileTooBig";
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    assert!(is_too_big(fs.write(ino, PIB - 1, b"ab")));
    assert!(is_too_big(fs.truncate(ino, PIB + 1)));
    assert!(is_too_big(fs.write(ino, u64::MAX - 10, &[1; 100])));
    assert_eq!(fs.getattr(ino).unwrap().size, 0);
    fs.write(ino, PIB - 1, b"a").unwrap();
    fs.commit().unwrap();
    assert_eq!(fs.read(ino, PIB - 2, 9).unwrap(), b"\0a");
    assert_eq!(data_blocks(&fs), 1);
}
