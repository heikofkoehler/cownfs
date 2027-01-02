//! P98: the deletion of a snapshot on a server: it goes on in the background,
//! batch after batch, and stops nobody (docs/architecture.md, "Deleting a
//! snapshot").

#[path = "common/mod.rs"]
mod common;

#[path = "common/cold.rs"]
mod cold;

use std::time::{Duration, Instant, UNIX_EPOCH};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_core::wanted::Wanted;
use churnfs_nfs::nfs4::{FILE_SYNC4, NFS4ERR_NOENT};
use churnfs_nfs::slot::VolumeSlot;
use churnfs_nfs::snapshot_sched::{SchedEvent, SnapshotPolicy};
use churnfs_object::segment::{decode_segment, encode_segment};
use churnfs_object::{Bucket, BucketOp, Fault};
use cold::{Rig, TIMEOUT};

const BLOCK: usize = 4096;
/// More than a batch takes.
const ROWS: u64 = 5000;

/// A file of which the snapshot "big" has every second block alone.
fn scattered(fs: &mut Fs) {
    let ino = fs.create(ROOT_INO, b"big", 0o644, 0, 0).unwrap();
    for i in 0..2 * ROWS / 100 {
        let at = i * 100 * BLOCK as u64;
        fs.write(ino, at, &[1; 100 * BLOCK]).unwrap();
    }
    fs.snapshot_create(b"big").unwrap();
    fs.commit().unwrap();
    for i in 0..ROWS {
        // All over the file.
        let at = i * 2477 % ROWS * 2 * BLOCK as u64;
        fs.write(ino, at, &[2; 10]).unwrap();
    }
    fs.commit().unwrap();
}

fn id_of(fs: &Fs, name: &[u8]) -> Option<u64> {
    let all = fs.snapshot_list().unwrap();
    all.iter().find(|(_, n)| n == name).map(|(id, _)| *id)
}

/// `then` runs before the background thread can begin with the deletion.
fn delete(slot: &VolumeSlot, id: u64, then: impl FnOnce()) {
    let mut wanted = Wanted::default();
    loop {
        let mut fs = slot.fs.write().unwrap();
        if let Some(done) = fs.try_change(&mut wanted, |fs| fs.snapshot_delete(id)) {
            done.unwrap();
            return then();
        }
        drop(fs);
        wanted.fetch().unwrap();
    }
}

fn wait_for_the_end(r: &Rig) {
    let slot = r.srv.shared.slot();
    let begin = Instant::now();
    while slot.fs.read().unwrap().has_snapshot_work() {
        assert!(begin.elapsed() < TIMEOUT, "the deletion does not end");
        std::thread::sleep(Duration::from_millis(20));
    }
    slot.fs.read().unwrap().check().unwrap();
}

/// Each GET takes long. Others work on cached files while a batch waits for
/// one, and nobody has to ask for the commits.
#[test]
fn a_deletion_stops_nobody() {
    let r = Rig::with(scattered);
    let slot = r.srv.shared.slot();
    let id = id_of(&slot.fs.read().unwrap(), b"big").unwrap();
    let blocks = slot.fs.read().unwrap().free_block_count();
    delete(&slot, id, || r.slow());
    // Gone at once, for a client too.
    assert_eq!(id_of(&slot.fs.read().unwrap(), b"big"), None);
    let gone = slot.fs.read().unwrap().snapshot_lookup(id, ROOT_INO, b"f");
    assert!(matches!(gone, Err(FsError::NotFound)));
    let mut ops = r.at(ROOT_INO);
    ops.lookup(b".snapshots");
    ops.lookup(b"big");
    assert_eq!(r.client().call(b"lookup", ops).0, NFS4ERR_NOENT);

    r.wait_for_get(r.gets());
    r.nobody_waits("batch");
    assert!(slot.fs.read().unwrap().has_snapshot_work(), "was not slow");
    r.net.heal();
    wait_for_the_end(&r);
    // Two commits give back the space of the last batch.
    let begin = Instant::now();
    while slot.fs.read().unwrap().free_block_count() < blocks + ROWS {
        assert!(begin.elapsed() < TIMEOUT, "space is kept");
        slot.fs.read().unwrap().mark_txg_dirty();
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The lists cannot be read, and that is no outage. The deletion stops, and
/// what clients write is committed as before.
#[test]
fn a_broken_deletion_stops_nobody() {
    let r = Rig::with(scattered);
    let slot = r.srv.shared.slot();
    let id = id_of(&slot.fs.read().unwrap(), b"big").unwrap();
    let gets = r.gets();
    delete(&slot, id, || {
        for n in 1..=1000 {
            r.net.fail_nth(BucketOp::Get, "", n, Fault::Broken);
            r.net.fail_nth(BucketOp::GetRange, "", n, Fault::Broken);
        }
    });
    let mut c = r.client();
    let mut last = slot.fs.read().unwrap().generation();
    for i in 0..3 {
        let mut ops = r.at(r.warm);
        ops.write(0, FILE_SYNC4, &[i; BLOCK]);
        c.check_ok(b"write", ops);
        let now = slot.fs.read().unwrap().generation();
        assert!(now > last, "generation {now} after {last}");
        last = now;
    }
    assert!(r.gets() > gets, "no GET failed");
    assert!(!slot.fs.read().unwrap().has_snapshot_work());
    // Nothing of it was done by half.
    r.net.heal();
    slot.fs.read().unwrap().check().unwrap();
}

/// The store lost the lists, or they are damaged in a way that only shows when
/// a node is used. The deletion stops as above, and the commits go on.
#[test]
fn a_deletion_without_its_lists_stops_nobody() {
    for lost in [true, false] {
        let r = Rig::with(scattered);
        let slot = r.srv.shared.slot();
        let id = id_of(&slot.fs.read().unwrap(), b"big").unwrap();
        let mut before = Vec::new();
        delete(&slot, id, || {
            for key in r.net.list_after("r/vol/v", None).unwrap() {
                let segno = key.split("/seg/00000001/").nth(1);
                let segno = segno.and_then(|s| u64::from_str_radix(s, 16).ok());
                if segno.is_none() && !(lost && key.contains("/pack/")) {
                    continue;
                }
                let raw = r.net.get(&key).unwrap().unwrap();
                r.net.delete(&key).unwrap();
                if let (false, Some(segno)) = (lost, segno) {
                    // A right segment with wrong blocks.
                    let mut blocks = decode_segment(&raw, segno, Some(1)).unwrap();
                    blocks
                        .iter_mut()
                        .skip(2000)
                        .step_by(BLOCK)
                        .for_each(|b| *b ^= 1);
                    let bad = encode_segment(segno, 1, &blocks);
                    r.net.put_create(&key, bad).unwrap();
                }
                before.push((key, raw));
            }
        });
        assert!(!before.is_empty());
        let mut c = r.client();
        for i in 0..3 {
            let mut ops = r.at(r.warm);
            ops.write(0, FILE_SYNC4, &[i; BLOCK]);
            c.check_ok(b"write", ops);
        }
        assert!(!slot.fs.read().unwrap().has_snapshot_work(), "lost: {lost}");
        for (key, raw) in before {
            r.net.put(&key, raw).unwrap();
        }
        slot.fs.read().unwrap().check().unwrap();
    }
}

/// The scheduler waits for the commit with the change, not for the end of the
/// deletion.
#[test]
fn the_scheduler_deletes() {
    let r = Rig::with(scattered);
    let slot = r.srv.shared.slot();
    let policy = SnapshotPolicy::parse("hourly:1").unwrap();
    let hour = |n: u64| UNIX_EPOCH + Duration::from_secs(1_800_000_000 + n * 3600);
    let first = policy.run_on(&slot, hour(0)).unwrap();
    let [SchedEvent::Created { id, name, .. }] = &first[..] else {
        panic!("{first:?}");
    };
    scattered_again(&mut slot.fs.write().unwrap());
    let second = policy.run_on(&slot, hour(1)).unwrap();
    assert!(
        matches!(&second[..], [SchedEvent::Created { .. }, SchedEvent::Pruned { id: gone, .. }] if gone == id),
        "{second:?}"
    );
    assert_eq!(id_of(&slot.fs.read().unwrap(), name.as_bytes()), None);
    wait_for_the_end(&r);
    let all = slot.fs.read().unwrap().snapshot_list().unwrap();
    assert!(all.iter().all(|(other, _)| other != id));
    assert_eq!(all.len(), 3);
}

fn scattered_again(fs: &mut Fs) {
    let (ino, _) = fs.lookup(ROOT_INO, b"big").unwrap().unwrap();
    for i in 0..ROWS {
        fs.write(ino, i * 2 * BLOCK as u64, &[3; 10]).unwrap();
    }
}
