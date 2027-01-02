//! No number of a file or a snapshot is given out twice, in whatever way the
//! owners of a volume begin and end.

use std::ops::Range;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_core::volume::{INODE_STEP, SNAP_STEP};

use crate::keys::test_id;
use crate::manifest::{WrongSkip, WRONG_SKIP};
use crate::volume::{create_volume, open_volume, ObjectVolume};
use crate::{BucketOp, Fault, FaultBucket, MemObjectStore};

type Owner = (Fs, Arc<ObjectVolume>);

struct World {
    net: Arc<FaultBucket>,
    rng: u64,
    /// The node, and the process that serves now.
    node: u64,
    owner: Option<Owner>,
    /// Lost the volume and do not know it yet, or handed it off.
    former: Vec<Owner>,
    files: Vec<Range<u64>>,
    snaps: Vec<Range<u64>>,
    /// Names, and how often what happened.
    made: u64,
    seen: [u64; STEPS + 1],
}

const STEPS: usize = 10;

/// Note that the numbers in `new` were given out, by whomever.
fn note(given: &mut Vec<Range<u64>>, new: Range<u64>) {
    if let Some(old) = (given.iter()).find(|g| g.start < new.end && new.start < g.end) {
        panic!("{new:?} was given out before, in {old:?}");
    }
    given.push(new);
}

impl World {
    fn new(seed: u64) -> World {
        let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
        let owner = create_volume(net.clone(), "r", test_id("v"), "n0", 1 << 16).unwrap();
        World {
            net,
            rng: seed * 2 + 1,
            node: 0,
            owner: Some(owner),
            former: Vec::new(),
            files: Vec::new(),
            snaps: Vec::new(),
            made: 0,
            seen: [0; STEPS + 1],
        }
    }

    fn below(&mut self, n: u64) -> u64 {
        self.rng =
            (self.rng.wrapping_mul(0x5851_f42d_4c95_7f2d)).wrapping_add(0x1405_7b7e_f767_814f);
        (self.rng >> 33) % n
    }

    /// Give out numbers in the process `fs`: one file, a snapshot, or many
    /// files at once, up to the last number that it may give out.
    fn give_out(&mut self, fs: &mut Fs) {
        self.made += 1;
        let name = format!("f{}", self.made);
        let most = [INODE_STEP / 3, 2 * INODE_STEP][self.below(2) as usize];
        let got = match self.below(4) {
            0 | 1 => (fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0)).map(|n| n..n + 1),
            2 => fs.debug_use_numbers(1 + self.below(most)),
            _ => {
                for _ in 0..1 + self.below(SNAP_STEP) {
                    match fs.snapshot_create(name.as_bytes()) {
                        Ok(id) => note(&mut self.snaps, id..id + 1),
                        Err(FsError::Later(_)) => self.seen[STEPS] += 1,
                        Err(FsError::Fenced) => {}
                        Err(e) => panic!("{e}"),
                    }
                }
                return;
            }
        };
        match got {
            Ok(new) => note(&mut self.files, new),
            Err(FsError::Later(_)) => self.seen[0] += 1,
            Err(FsError::Fenced) => {}
            Err(e) => panic!("{e}"),
        }
    }

    /// Before a commit, or the takeover by another owner: its manifest is
    /// lost, arrives without an answer, or nothing goes wrong.
    fn fault(&mut self) {
        let fault = match self.below(3) {
            0 => Fault::Broken,
            1 => Fault::After,
            _ => return,
        };
        self.net
            .fail_nth(BucketOp::PutCreate, "/manifest/", 1, fault);
    }

    /// `node` takes the volume over, at the first or a later attempt.
    fn take_over(&mut self, node: u64) {
        self.fault();
        self.node = node;
        for _ in 0..3 {
            let got = open_volume(self.net.clone(), "r", test_id("v"), &format!("n{node}"));
            self.net.heal();
            if let Ok(owner) = got {
                self.owner = Some(owner);
                return;
            }
        }
        panic!("no takeover");
    }

    fn step(&mut self) {
        let Some((mut fs, sink)) = self.owner.take() else {
            let node = [self.node, self.below(3)][self.below(2) as usize];
            self.seen[1] += u64::from(node == self.node);
            return self.take_over(node);
        };
        let what = 1 + self.below(STEPS as u64 - 1) as usize;
        match what {
            // The commit fails, and may or may not be tried again later.
            2 => {
                self.fault();
                let _ = fs.commit();
                self.net.heal();
            }
            3 => fs.commit().unwrap(),
            // It dies, with or without a commit before.
            4 => {
                self.seen[what] += 1;
                return;
            }
            // Another one takes over while it still believes to be the owner.
            5 => {
                self.former.push((fs, sink));
                let node = self.node + 1;
                self.take_over(node % 3);
                self.seen[what] += 1;
                return;
            }
            // A planned move, which may fail and be called off.
            6 if fs.commit().is_ok() => {
                sink.begin_handoff("other").unwrap();
                self.fault();
                let moved = fs.commit().is_ok();
                self.net.heal();
                if moved || !sink.cancel_handoff() {
                    self.seen[what] += 1;
                    self.former.push((fs, sink));
                    return;
                }
            }
            _ => self.give_out(&mut fs),
        }
        self.seen[what] += 1;
        self.owner = Some((fs, sink));
        // The former owners go on until they learn of it.
        for (mut fs, sink) in std::mem::take(&mut self.former) {
            self.give_out(&mut fs);
            if self.below(4) > 0 {
                self.former.push((fs, sink));
            }
        }
    }
}

fn run(seeds: u64, steps: usize) -> [u64; STEPS + 1] {
    let mut seen = [0; STEPS + 1];
    for seed in 0..seeds {
        let mut w = World::new(seed);
        (0..steps).for_each(|_| w.step());
        (seen.iter_mut().zip(w.seen)).for_each(|(a, b)| *a += b);
    }
    seen
}

#[test]
fn no_number_is_given_out_twice() {
    let seen = run(30, 120);
    assert!(seen.iter().all(|n| *n > 10), "{seen:?}");
}

#[test]
fn the_model_finds_a_wrong_rule() {
    for wrong in [WrongSkip::Nothing, WrongSkip::NotForTheSameNode] {
        WRONG_SKIP.set(wrong);
        let found = catch_unwind(AssertUnwindSafe(|| run(30, 120)));
        WRONG_SKIP.set(WrongSkip::No);
        let why = *found.expect_err("not found").downcast::<String>().unwrap();
        assert!(why.contains("was given out before"), "{wrong:?}: {why}");
    }
}
