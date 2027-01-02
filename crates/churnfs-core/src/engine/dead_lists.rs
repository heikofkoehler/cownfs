//! Dead lists of an object volume, and the deletion of its snapshots.
//! `docs/architecture.md`, "Deleting a snapshot", says why no block is freed
//! that somebody needs, and none is kept for ever; `docs/storage-layout.md`
//! has the rows.
//!
//! A block that leaves the live tree is freed at once if no snapshot has it.
//! Otherwise it goes on the list of the newest snapshot that does, in the
//! commit that takes it out of the live tree. So the list of a snapshot is
//! what it has and nobody younger. When the snapshot goes, its older
//! neighbour has what is below its boundary and gets that part of the list;
//! the rest is free. The trees of the snapshot are not read.

use std::collections::{HashMap, HashSet};

use super::record::Logged;
use super::snapshots::{wrong, Newest, Wrong};
use super::{Ahead, Fs, FsError};
use crate::btree::{BTree, Step};
use crate::store::{BlockArena, BlockCodec};
use crate::wanted::is_noting;

/// Ordered by its fields. The value of a row is the end: it stands for the
/// blocks `from..end`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DeadKey {
    /// The newest snapshot that has the blocks. With [`WORK`]: unfinished
    /// work, and of which kind.
    pub snap: u64,
    /// The commit that took them out of the live tree.
    pub gen: u64,
    pub from: u64,
}

impl BlockCodec for DeadKey {
    const SIZE: usize = 24;
    fn encode(&self, out: &mut [u8]) {
        for (out, n) in out
            .chunks_exact_mut(8)
            .zip([self.snap, self.gen, self.from])
        {
            out.copy_from_slice(&n.to_le_bytes());
        }
    }
    fn decode(raw: &[u8]) -> Self {
        let n = |i: usize| u64::from_le_bytes(raw[i * 8..i * 8 + 8].try_into().unwrap());
        DeadKey {
            snap: n(0),
            gen: n(1),
            from: n(2),
        }
    }
}

pub const T_DEAD: usize = 42;
pub type DeadTree = BTree<DeadKey, u64, BlockArena<DeadKey, u64>, T_DEAD>;

/// A row with this bit is unfinished work, so all work is at the right edge.
const WORK: u64 = 1 << 63;
/// Snapshot `gen` is being deleted. The next byte up to [`WORK`] is the kind;
/// 2 is reserved for the way back to a snapshot.
const DELETE: u64 = WORK | 1 << 56;

/// One batch takes so many rows at most, and frees so many blocks: it runs
/// under the lock of the volume.
const WORK_ENTRIES: usize = 4096;
const WORK_BLOCKS: u64 = 1 << 18;

#[cfg(not(test))]
const fn limits() -> (usize, u64) {
    (WORK_ENTRIES, WORK_BLOCKS)
}

#[cfg(test)]
pub(super) fn limits() -> (usize, u64) {
    LIMITS.get()
}

// Smaller batches for this thread.
#[cfg(test)]
thread_local! {
    pub(super) static LIMITS: std::cell::Cell<(usize, u64)> =
        const { std::cell::Cell::new((WORK_ENTRIES, WORK_BLOCKS)) };
}

fn work_row(id: u64) -> DeadKey {
    DeadKey {
        snap: DELETE,
        gen: id,
        from: 0,
    }
}

/// From the first possible row of the list of `snap` to the last one.
fn list_of(snap: u64) -> (DeadKey, DeadKey) {
    let row = |n| DeadKey {
        snap,
        gen: n,
        from: n,
    };
    (row(0), row(u64::MAX))
}

/// What one batch does.
#[derive(Default)]
struct Batch {
    /// The first and the last row that it takes, and how many they are.
    taken: Option<(DeadKey, DeadKey)>,
    rows: usize,
    /// Rows for the list of the neighbour, and what is left of the last one.
    put: Vec<(DeadKey, u64)>,
    /// `from..end` each.
    free: Vec<(u64, u64)>,
    /// That was all.
    last: bool,
}

impl Batch {
    /// Of `rows`, the first ones of a list, whose blocks below the boundary
    /// of `older` are on its list next.
    fn of(rows: &[(DeadKey, u64)], older: Newest) -> Self {
        let mut b = Batch::default();
        let (most, mut room) = limits();
        let mut cut_off = false;
        for &(key, end) in rows {
            if room == 0 || cut_off {
                break;
            }
            b.taken = Some((b.taken.map_or(key, |(first, _)| first), key));
            b.rows += 1;
            let mut cut = older.boundary.clamp(key.from, end);
            if wrong(Wrong::NotCut) && cut > key.from {
                cut = end;
            }
            if key.from < cut {
                let snap = older.id;
                b.put.push((DeadKey { snap, ..key }, cut));
            }
            let to = end.min(cut + room);
            if cut < to {
                b.free.push((cut, to));
                room -= to - cut;
            }
            if to < end {
                b.put.push((DeadKey { from: to, ..key }, end));
                cut_off = true;
            }
        }
        b.last = b.rows == rows.len() && rows.len() < most && !cut_off;
        b
    }

    fn steps(&self) -> Vec<Step<DeadKey, u64>> {
        let taken = self.taken.map(|(a, b)| Step::RemoveRange(a, b));
        let put = self.put.iter().map(|(key, _)| Step::Put(*key));
        taken.into_iter().chain(put).collect()
    }
}

impl Fs {
    /// Put the blocks that left the live tree since the last stage on the
    /// lists, in the commit that takes them out of it. They leave
    /// `Shared::left` only when they are there, so after an error the next
    /// stage goes on with the rest. Takes blocks beyond the size of the
    /// volume, so it never finds it full.
    pub(super) fn file_left(&self) -> Result<(), FsError> {
        let left = {
            let left = &mut self.shared.lock().unwrap().left;
            if left.is_empty() || wrong(Wrong::FiledLate) && self.sb.generation % 2 == 0 {
                return Ok(());
            }
            left.sort();
            left.clone()
        };
        let gen = self.sb.generation + 1;
        let mut rows: Vec<(DeadKey, u64)> = Vec::new();
        for (snap, b) in left {
            match rows.last_mut() {
                Some((key, end)) if key.snap == snap && b < *end => {
                    return Err(FsError::Corrupt(format!("block {b} was let go twice")));
                }
                Some((key, end)) if key.snap == snap && b == *end => *end += 1,
                _ => rows.push((DeadKey { snap, gen, from: b }, b + 1)),
            }
        }
        let mut dead = self.dead.lock().unwrap();
        let dead = dead.as_mut().ok_or_else(no_tree)?;
        let (mut filed, mut result) = (0, Ok(()));
        for (key, end) in rows {
            if let Err(e) = dead.insert(key, end) {
                result = Err(e.into());
                break;
            }
            filed += (end - key.from) as usize;
        }
        self.shared.lock().unwrap().left.drain(..filed);
        result
    }

    /// Read the way to the rows that [`Self::file_left`] will add, so that it
    /// finds it in memory. Call this inside [`crate::wanted::Wanted::without_store`].
    /// What goes wrong here is for the stage to say.
    pub fn read_for_stage(&self) {
        let mut snaps: Vec<u64> = {
            let left = &self.shared.lock().unwrap().left;
            left.iter().map(|(snap, _)| *snap).collect()
        };
        snaps.dedup();
        let gen = self.sb.generation + 1;
        if let Some(dead) = self.dead.lock().unwrap().as_ref() {
            for snap in snaps {
                let _ = dead.get(&DeadKey { snap, gen, from: 0 });
            }
        }
    }

    /// Is there a deletion of a snapshot to go on with? Each commit does one
    /// batch of it ([`Self::snapshot_work`]).
    pub fn has_snapshot_work(&self) -> bool {
        !self.closing.is_empty() && !self.deletion_stopped && self.check_writable().is_ok()
    }

    /// Go on with the deletion of a snapshot: one batch, which is part of the
    /// next commit. True if more is left.
    ///
    /// Call it with `&mut Fs` for a batch only, and let others have the `Fs`
    /// in between. It can run inside [`Fs::try_change`].
    pub fn snapshot_work(&mut self) -> Result<bool, FsError> {
        if !self.has_snapshot_work() {
            return Ok(false);
        }
        // Each batch is for a commit of its own. Without this they would pile
        // up while the store does not answer.
        if self.commit_parts.inflight.lock().unwrap().is_some() {
            return Ok(true);
        }
        // The next commits free only so much. (A block in the queue costs
        // memory.)
        let (newer, older) = self.deferred_queue_depth();
        if (newer + older) as u64 > 2 * limits().1 {
            return Ok(true);
        }
        let done = self.run_change(Logged::Invisible, |()| 0, Self::do_snapshot_work);
        self.keep_nodes(false);
        match done {
            Ok(()) => Ok(!self.closing.is_empty()),
            Err(e) if is_noting() => Err(e),
            Err(e) => self.stop_snapshot_work(e).map(|()| false),
        }
    }

    /// A batch failed with `e`, in [`Self::snapshot_work`] or while its blocks
    /// were fetched. The next commit is for the data of the clients: it goes on
    /// without the deletion, which waits for the next open. Gives `e` back if
    /// that commit cannot succeed either: the store does not answer, or nothing
    /// may be changed any more, for example because the batch was half done.
    pub fn stop_snapshot_work(&mut self, e: FsError) -> Result<(), FsError> {
        if e.is_outage() || self.check_writable().is_err() {
            return Err(e);
        }
        if let (Some(id), false) = (self.closing.first(), self.deletion_stopped) {
            eprintln!("snapshot {id} cannot be deleted before the volume is opened again: {e}");
            self.deletion_stopped = true;
        }
        Ok(())
    }

    fn do_snapshot_work(&mut self) -> Result<(), FsError> {
        let id = self.closing[0];
        let (first, last) = list_of(id);
        let (older, rows) = {
            let dead = self.dead.get_mut().unwrap();
            let rows = (dead.as_ref().ok_or_else(no_tree)?).first_in(&first, &last, limits().0);
            (self.newest_before(id), rows)
        };
        let (mut older, rows) = (older?, rows?);
        if let Some(other) = self.wrong_neighbour(id)? {
            older = other;
        }
        let mut batch = Batch::of(&rows, older);
        // What the live tree let go after the last stage is not filed yet. The
        // next stage does that, so the snapshot must still be there.
        batch.last &= {
            let left = &self.shared.lock().unwrap().left;
            wrong(Wrong::ForgetsLeft) || !left.iter().any(|(snap, _)| *snap == id)
        };
        let mut ahead = Ahead {
            dead: batch.steps(),
            ..Default::default()
        };
        if batch.last {
            ahead.dead.push(Step::Remove(work_row(id)));
            ahead.snaps = Self::record_steps(id);
        }
        if !is_noting() {
            // All reads come before the first change here too.
            self.read_steps(&ahead)?;
        }
        self.foresee(ahead)?;

        let dead = self.dead.get_mut().unwrap().as_mut().expect("read above");
        if let Some((first, last)) = batch.taken {
            dead.remove_range(&first, &last, |_| ())?;
        }
        for (key, end) in batch.put {
            if dead.insert(key, end)?.is_some() {
                return Err(FsError::Corrupt(format!("two rows of dead blocks {key:?}")));
            }
        }
        if batch.last {
            dead.remove(&work_row(id))?;
            self.remove_records(id)?;
            self.closing.remove(0);
        }
        self.changes += 1;
        let free = batch.free.iter().flat_map(|&(from, to)| from..to);
        self.shared.lock().unwrap().pending_free[0].extend(free);
        Ok(())
    }

    /// The step that begins the deletion of `id`, and the step itself.
    pub(super) fn work_step(id: u64) -> Step<DeadKey, u64> {
        Step::Put(work_row(id))
    }

    pub(super) fn add_work(&mut self, id: u64) -> Result<(), FsError> {
        let dead = self.dead.get_mut().unwrap().as_mut();
        dead.ok_or_else(no_tree)?.insert(work_row(id), 0)?;
        self.closing.push(id);
        Ok(())
    }

    /// The tree of the lists, if there is none yet.
    pub(super) fn make_lists(&mut self) -> Result<(), FsError> {
        let dead = self.dead.get_mut().unwrap();
        if dead.is_none() {
            let arena = BlockArena::new(self.shared.clone(), T_DEAD).apart_from_snapshots();
            let (arena, root) = arena.with_root()?;
            *dead = Some(DeadTree::open(arena, root, 0).counted(1));
        }
        Ok(())
    }

    /// The snapshots whose deletion is not finished, from the rows at the
    /// right edge of the tree.
    pub(super) fn open_work(&self, writable: bool) -> Result<Vec<u64>, FsError> {
        let dead = self.dead.lock().unwrap();
        let Some(dead) = dead.as_ref() else {
            return Ok(Vec::new());
        };
        if dead.is_empty() || dead.max_key()?.is_none_or(|k| k.snap & WORK == 0) {
            return Ok(Vec::new());
        }
        let (first, last) = (list_of(WORK).0, list_of(u64::MAX).1);
        let mut closing = Vec::new();
        for (key, _) in dead.range(&first, &last)? {
            match key.snap {
                DELETE => closing.push(key.gen),
                // Whoever goes on with the volume must finish this first.
                other if writable => {
                    let what = format!("unfinished work of kind {:#x}", other >> 56 & 0x7f);
                    return Err(FsError::IncompatibleFeature(what));
                }
                _ => {}
            }
        }
        Ok(closing)
    }

    /// Blocks that are in use although no tree reaches them: those of the
    /// snapshots that are being deleted, and those that go on a list with the
    /// next stage.
    pub(super) fn dead_blocks(&self) -> Result<HashSet<u64>, FsError> {
        let mut blocks: HashSet<u64> = HashSet::new();
        if let Some(dead) = self.dead.lock().unwrap().as_ref() {
            for &id in &self.closing {
                let (first, last) = list_of(id);
                for (key, end) in dead.range(&first, &last)? {
                    blocks.extend(key.from..end);
                }
            }
        }
        let left = &self.shared.lock().unwrap().left;
        blocks.extend(left.iter().map(|(_, b)| *b));
        Ok(blocks)
    }

    /// For [`Fs::check`]. The list of a snapshot has exactly those of its
    /// blocks that neither the live trees nor a younger snapshot has. `live`
    /// are the blocks of the live trees, `newest` says of the other ones which
    /// snapshot is the newest that has them, and `boundaries` has all
    /// snapshots, also those that are being deleted.
    pub(super) fn check_lists(
        &self,
        live: &HashSet<u64>,
        newest: &HashMap<u64, u64>,
        boundaries: &HashMap<u64, u64>,
    ) -> Result<(), FsError> {
        let bad = |what: String| Err(FsError::Invalid(format!("dead lists: {what}")));
        let rows = match self.dead.lock().unwrap().as_ref() {
            Some(dead) => dead.to_sorted_vec()?,
            None => Vec::new(),
        };
        let (work, rows): (Vec<_>, Vec<_>) = rows.into_iter().partition(|(k, _)| k.snap >= WORK);
        let mut closing = self.closing.clone();
        closing.sort();
        if !work
            .iter()
            .copied()
            .eq(closing.iter().map(|id| (work_row(*id), 0)))
        {
            return bad(format!("{work:?} is not the work for {closing:?}"));
        }
        let left = self.shared.lock().unwrap().left.clone();
        let left = left.into_iter().map(|(snap, b)| (snap, b, b + 1));
        let mut listed = HashSet::new();
        for (snap, from, end) in (rows.iter().map(|(k, end)| (k.snap, k.from, *end))).chain(left) {
            let Some(&boundary) = boundaries.get(&snap) else {
                return bad(format!("{from}..{end} of {snap}, which does not exist"));
            };
            if from >= end || end > boundary {
                return bad(format!(
                    "{from}..{end} of {snap}, whose boundary is {boundary}"
                ));
            }
            for b in from..end {
                if !listed.insert(b) {
                    return bad(format!("block {b} is listed twice"));
                }
                let has = newest.get(&b).copied();
                let right = match closing.contains(&snap) {
                    true => has.is_none_or(|s| s < snap),
                    false => has == Some(snap),
                };
                if live.contains(&b) || !right {
                    let live = live.contains(&b);
                    return bad(format!(
                        "block {b} is on the list of {snap}, and {has:?} has it, live: {live}"
                    ));
                }
            }
        }
        for (b, snap) in newest {
            if !live.contains(b) && !listed.contains(b) {
                return bad(format!("only snapshot {snap} has block {b}, and no list"));
            }
        }
        Ok(())
    }
}

fn no_tree() -> FsError {
    FsError::Corrupt("the volume has a snapshot and no dead lists".into())
}
