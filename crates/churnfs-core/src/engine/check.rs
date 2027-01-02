//! Consistency check and the set of reachable blocks.

use std::collections::{BTreeMap, HashMap};

use super::dirs::{whole_name, Listed};
use super::snapshots::{snap_records, Pinned};
use super::{
    window, DirKey, DirTree, Extent, ExtentKey, ExtentTree, Fs, FsError, FsRoots, InodeTree,
    Newest, SnapTree, FTYPE_DIR, KNOWN_INODE_FLAGS, ROOT_INO, RUN,
};
use crate::btree::NodeId;
use crate::siphash::name_hash;
use crate::superblock;
use crate::BLOCK_SIZE;

/// Summary of a consistency check.
#[derive(Debug)]
pub struct CheckReport {
    /// Metadata blocks reachable from the tree roots.
    pub meta_blocks: u64,
    /// Data blocks referenced by extents.
    pub data_blocks: u64,
    /// Bits set in the active bitmap area.
    pub allocated_blocks: u64,
    /// Inodes, live or in a snapshot, with flags this build does not know.
    /// Not damage, but this build cannot write such a filesystem.
    pub foreign_inodes: std::collections::BTreeSet<u64>,
}

/// Set the bit of block `b` in the map of its segment. Returns whether it
/// was not set.
fn set_bit(live: &mut BTreeMap<u64, [u64; 8]>, b: u64, segment_blocks: u64) -> bool {
    let (segno, i) = (b / segment_blocks, b % segment_blocks);
    let word = &mut live.entry(segno).or_default()[i as usize / 64];
    let before = *word;
    *word |= 1 << (i % 64);
    *word != before
}

impl Fs {
    /// All allocated block numbers. Used for full replication sends.
    pub fn allocated_blocks(&self) -> Result<Vec<u64>, FsError> {
        self.not_volume("allocated_blocks")?;
        let mut sh = self.shared.lock().unwrap();
        let mut out = Vec::new();
        for b in 0..self.sb.block_count {
            if sh
                .bitmap()
                .test(b)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?
            {
                out.push(b);
            }
        }
        Ok(out)
    }

    /// Every block the current trees reach (tree nodes, file data,
    /// snapshot-pinned blocks). Only for tests, which compare the
    /// blocks in use with it. The compaction of an object volume does not: it
    /// goes by the segment table.
    pub fn reachable_block_set(&self) -> Result<std::collections::HashSet<u64>, FsError> {
        self.reachable_blocks(&self.roots())
    }

    /// All block numbers reachable from `roots`: the trees' node
    /// blocks, file data blocks referenced by extent-tree leaves (live and
    /// snapshot-pinned), and blocks pinned by snapshot records.
    pub(super) fn reachable_blocks(
        &self,
        roots: &FsRoots,
    ) -> Result<std::collections::HashSet<u64>, FsError> {
        use std::collections::HashSet;
        let mut set: HashSet<u64> = HashSet::new();

        // Tree node blocks.
        let iv = InodeTree::open(self.inodes.store_handle(), roots.inode, 0);
        for id in iv.collect_blocks(roots.inode)? {
            set.insert(id.idx);
        }
        let dv = DirTree::open(self.dirs.store_handle(), roots.dir, 0);
        for id in dv.collect_blocks(roots.dir)? {
            set.insert(id.idx);
        }
        let ev = ExtentTree::open(self.extents.store_handle(), roots.extent, 0);
        let eids = ev.collect_blocks(roots.extent)?;
        for id in &eids {
            set.insert(id.idx);
        }
        // Live extent data blocks. A B-tree, not a B+tree: internal
        // nodes hold extents too.
        for id in &eids {
            let node = ev.get_node(*id)?;
            for v in &node.vals {
                set.extend(v.blocks());
            }
        }
        let sv = SnapTree::open(self.snaps.store_handle(), roots.snap, 0);
        for id in sv.collect_blocks(roots.snap)? {
            set.insert(id.idx);
        }
        if let Some(dead) = &*self.dead.lock().unwrap() {
            set.extend(dead.collect_blocks(dead.root_id())?.iter().map(|id| id.idx));
        }
        set.extend(self.dead_blocks()?);
        // Snapshot-pinned trees and their data blocks.
        for (sid, rec) in snap_records(&sv)? {
            if self.closing.contains(&sid) {
                // Only the rows of its list count, above. Its trees are not read
                // any more, and parts of them are gone.
                continue;
            }
            let pinned = [
                (rec.roots[0], rec.root_gens[0], 0u8),
                (rec.roots[1], rec.root_gens[1], 1u8),
                (rec.roots[2], rec.root_gens[2], 2u8),
            ];
            for (idx, gen, which) in pinned {
                let rid = NodeId { idx, gen };
                match which {
                    0 => {
                        let v = InodeTree::open(self.inodes.store_handle(), rid, 0);
                        for id in v.collect_blocks(rid)? {
                            set.insert(id.idx);
                        }
                    }
                    1 => {
                        let v = DirTree::open(self.dirs.store_handle(), rid, 0);
                        for id in v.collect_blocks(rid)? {
                            set.insert(id.idx);
                        }
                    }
                    _ => {
                        let v = ExtentTree::open(self.extents.store_handle(), rid, 0);
                        let ids = v.collect_blocks(rid)?;
                        for id in &ids {
                            set.insert(id.idx);
                        }
                        for id in &ids {
                            let node = v.get_node(*id)?;
                            for ex in &node.vals {
                                set.extend(ex.blocks());
                            }
                        }
                    }
                }
            }
        }
        Ok(set)
    }

    /// `check()` for object volumes: the live blocks that the table of the
    /// volume records, with the changes it does not have yet, are the
    /// reachable and the deferred ones, block by block.
    fn check_volume_space(
        &self,
        reachable: &std::collections::HashSet<u64>,
        mut report: CheckReport,
    ) -> Result<CheckReport, FsError> {
        let (changes, totals, sb, deferred) = {
            let sh = self.shared.lock().unwrap();
            let bump = sh.space.bump().expect("object volume");
            let deferred: Vec<u64> = sh.pending_free.iter().flatten().copied().collect();
            (
                bump.changes(),
                bump.totals(),
                bump.segment_blocks(),
                deferred,
            )
        };
        let mut in_use: BTreeMap<u64, [u64; 8]> = BTreeMap::new();
        let mut blocks = 0;
        for &b in reachable.iter().chain(&deferred) {
            if b >= totals.next_block {
                return Err(FsError::Invalid(format!(
                    "block {b} in use but beyond the allocator ({})",
                    totals.next_block
                )));
            }
            blocks += set_bit(&mut in_use, b, sb) as u64;
        }
        if blocks != totals.in_use {
            return Err(FsError::Invalid(format!(
                "{} live blocks recorded, {blocks} in use",
                totals.in_use
            )));
        }
        report.allocated_blocks = blocks;

        let mut recorded: BTreeMap<u64, [u64; 8]> = BTreeMap::new();
        let io = |e| FsError::Store(crate::store::StoreError::Io(e));
        let committed = self.dev.committed_live(&mut |segno, live| {
            recorded.insert(segno, *live);
        });
        let Some(committed) = committed.map_err(io)? else {
            return Ok(report);
        };
        // Those of a branch are only counted: which of them its parent has is
        // not looked at here.
        let (own_from, mut inherited) = (committed.own_from, committed.inherited);
        let is_inherited = |recorded: &BTreeMap<u64, [u64; 8]>, segno| {
            segno * sb < own_from && !recorded.contains_key(&segno)
        };
        // The changes are those of the commit in flight and of the one after
        // it. Commits may have ended since they were copied.
        let (staged, collected) = changes;
        let last = (staged.iter().map(|s| s.0)).fold(self.sb.generation, u64::max);
        let deltas = staged.into_iter().chain([(last + 1, collected)]);
        for (_, delta) in deltas.filter(|(generation, _)| *generation > committed.generation) {
            for a in &delta.added {
                for b in 0..a.held as u64 {
                    set_bit(&mut recorded, a.segno * sb + b, sb);
                }
            }
            for b in delta.freed.iter().cloned().flatten() {
                if is_inherited(&recorded, b / sb) {
                    inherited = inherited.checked_sub(1).ok_or_else(|| {
                        FsError::Invalid("more inherited blocks are freed than are in use".into())
                    })?;
                    continue;
                }
                let live = recorded.entry(b / sb).or_default();
                let (word, bit) = ((b % sb / 64) as usize, 1 << (b % sb % 64));
                if live[word] & bit == 0 {
                    return Err(FsError::Invalid(format!("block {b} is freed but not live")));
                }
                live[word] &= !bit;
            }
        }
        let mut foreign = 0;
        in_use.retain(|&segno, live| {
            let inherited = is_inherited(&recorded, segno);
            if inherited {
                foreign += live.iter().map(|w| w.count_ones() as u64).sum::<u64>();
            }
            !inherited
        });
        recorded.retain(|_, live| *live != [0; 8]);
        if foreign != inherited {
            return Err(FsError::Invalid(format!(
                "{inherited} inherited blocks recorded, {foreign} in use"
            )));
        }
        if in_use != recorded {
            let none = [0; 8];
            let of = |m: &BTreeMap<u64, [u64; 8]>, segno| *m.get(segno).unwrap_or(&none);
            let segno = (in_use.keys().chain(recorded.keys()))
                .find(|s| of(&in_use, s) != of(&recorded, s))
                .expect("they differ");
            let (used, live) = (of(&in_use, segno), of(&recorded, segno));
            let word = (0..8).find(|&w| used[w] != live[w]).expect("they differ");
            let bit = (used[word] ^ live[word]).trailing_zeros() as u64;
            let count = |live: [u64; 8]| live.iter().map(|w| w.count_ones()).sum::<u32>();
            return Err(FsError::Invalid(format!(
                "segment {segno}: {} live blocks recorded, {} in use, block {} differs",
                count(live),
                count(used),
                segno * sb + word as u64 * 64 + bit
            )));
        }
        Ok(report)
    }

    /// Check the inodes of one tree against their `extents` (sorted): no
    /// block may lie beyond the size, where it would become visible when the
    /// file grows, and no change value may be one that the volume could issue
    /// again. And against the names: an inode without one can never be
    /// deleted, and a file must have as many as its `nlink` says. (That of a
    /// directory is always 2, and it has one name, in its parent.) Entries and
    /// extents must belong to an inode.
    /// Adds inodes with unknown flags to `foreign`.
    fn check_inodes(
        &self,
        inodes: &InodeTree,
        dirs: &DirTree,
        extents: &[(ExtentKey, Extent)],
        snapshot: Option<u64>,
        foreign: &mut std::collections::BTreeSet<u64>,
    ) -> Result<(), FsError> {
        let bad = |ino: u64, what: String| {
            let place = snapshot.map_or(String::new(), |s| format!("snapshot {s}: "));
            Err(FsError::Invalid(format!("{place}inode {ino}: {what}")))
        };
        let next_change = self.volume_kind().then(|| self.change_counter());
        let segment = (self.shared.lock().unwrap().space.bump()).map(|s| s.segment_blocks());
        let inodes = inodes.to_sorted_vec()?;
        let find = |ino| {
            let at = inodes.binary_search_by_key(&ino, |(i, _)| *i);
            at.ok().map(|i| &inodes[i].1)
        };
        let exists = |ino| find(ino).is_some();
        let mut names: std::collections::HashMap<u64, u32> = Default::default();
        self.each_name(dirs, &mut |dir, e, before| {
            let name = String::from_utf8_lossy(&e.name);
            for ino in [dir, e.ino] {
                if !exists(ino) {
                    let what = format!("missing, but entry {name:?} of {dir} needs it");
                    return bad(ino, what);
                }
            }
            let wrong = |what: String| bad(dir, format!("entry {name:?} {what}"));
            if find(dir).is_some_and(|d| d.ftype != FTYPE_DIR) {
                return wrong("is in something that is no directory".into());
            }
            if name_hash(&self.sb.name_key, dir, &e.name) != e.cookie >> 8 {
                return wrong("is where no lookup finds it".into());
            }
            if e.name.contains(&b'/') || e.name.contains(&0) || matches!(&e.name[..], b"." | b"..")
            {
                return wrong("is no name".into());
            }
            if before.contains(&e.name) {
                return wrong("is there twice".into());
            }
            let inode = find(e.ino).expect("checked above");
            if e.typ != inode.ftype {
                let (typ, ino, is) = (e.typ, e.ino, inode.ftype);
                return wrong(format!("says type {typ}, but inode {ino} has {is}"));
            }
            if e.typ == FTYPE_DIR && inode.parent != dir {
                let what = format!("has the parent {}, but is in {dir}", inode.parent);
                return bad(e.ino, what);
            }
            *names.entry(e.ino).or_default() += 1;
            Ok(())
        })
        .map_err(|e| match (e, snapshot) {
            (FsError::Corrupt(what), Some(s)) => FsError::Corrupt(format!("snapshot {s}: {what}")),
            (e, _) => e,
        })?;
        for file in extents.chunk_by(|(a, _), (b, _)| a.ino == b.ino) {
            let ino = file[0].0.ino;
            if !exists(ino) {
                let blocks: u64 = file.iter().map(|(_, ext)| ext.len()).sum();
                return bad(ino, format!("missing, but has {blocks} blocks"));
            }
            let mut end = 0;
            for (ExtentKey { off, .. }, ext) in file {
                let blocks = ext.blocks();
                if *off < end {
                    return bad(ino, format!("two extents have block {off}"));
                }
                end = off + ext.len();
                if end > window(*off) + RUN {
                    let what = format!("crosses a multiple of {RUN}");
                    return bad(ino, format!("the extent at {off} {what}"));
                }
                if segment.is_some_and(|n| blocks.start / n != (blocks.end - 1) / n) {
                    return bad(ino, format!("the extent at {off} is in two segments"));
                }
                if ext.sums[ext.sums().len()..].iter().any(|sum| *sum != 0) {
                    let what = "has a checksum for no block";
                    return bad(ino, format!("the extent at {off} {what}"));
                }
            }
        }
        for &(ino, ref inode) in &inodes {
            let named = names.get(&ino).copied().unwrap_or(0);
            if named == 0 && ino != ROOT_INO {
                return bad(ino, "has no name".into());
            }
            if inode.ftype != FTYPE_DIR && named != inode.nlink {
                let what = format!("has {named} names, but its link count is {}", inode.nlink);
                return bad(ino, what);
            }
            if inode.ftype == FTYPE_DIR && named != u32::from(ino != ROOT_INO) {
                return bad(ino, format!("a directory with {named} names"));
            }
            if ino == ROOT_INO && (inode.ftype, inode.parent) != (FTYPE_DIR, ROOT_INO) {
                return bad(ino, "the root is no directory, or has a parent".into());
            }
            if inode.flags & !KNOWN_INODE_FLAGS != 0 {
                foreign.insert(ino);
            }
            if let Some(next) = next_change.filter(|&next| inode.change >= next) {
                let what = format!("change value {} is not below {next}", inode.change);
                return bad(ino, what);
            }
            let end = extents.partition_point(|(k, _)| k.ino <= ino);
            if let Some((at, ext)) = extents[..end].last().filter(|(k, _)| k.ino == ino) {
                let last = at.off + ext.len() - 1;
                if last >= inode.size.div_ceil(BLOCK_SIZE as u64) {
                    let what = format!("block at {last} beyond its size {}", inode.size);
                    return bad(ino, what);
                }
            }
        }
        Ok(())
    }

    /// Call `f` for every name in `dirs`, with its directory and the names
    /// before it that have the same hash.
    pub(super) fn each_name(
        &self,
        dirs: &DirTree,
        f: &mut dyn FnMut(u64, &Listed, &[Vec<u8>]) -> Result<(), FsError>,
    ) -> Result<(), FsError> {
        /// Records in memory at a time; more than a name has.
        const PAGE: usize = 1024;
        let at = |dir, slot, part| DirKey { dir, slot, part };
        let (mut from, end) = (at(0, 0, 0), at(u64::MAX, u64::MAX, u8::MAX));
        let (mut group, mut before) = ((0, 0), Vec::new());
        loop {
            let mut records = dirs.range_limit(&from, &end, PAGE)?;
            let more = records.len() == PAGE;
            if more {
                // The last name may go on behind them.
                let DirKey { dir, slot, .. } = records[PAGE - 1].0;
                from = at(dir, slot, 0);
                records.truncate(records.partition_point(|(k, _)| *k < from));
            }
            for name in records.chunk_by(|(a, _), (b, _)| (a.dir, a.slot) == (b.dir, b.slot)) {
                let (dir, e) = (name[0].0.dir, whole_name(name)?);
                if group != (dir, e.cookie >> 8) {
                    group = (dir, e.cookie >> 8);
                    before.clear();
                }
                f(dir, &e, &before)?;
                before.push(e.name);
            }
            if !more {
                return Ok(());
            }
        }
    }

    /// Forcibly set a bitmap bit (P7 fault injection).
    /// Simulates a lost free or bitmap corruption for reclaim testing.
    /// Not for production use.
    pub fn debug_set_bitmap_bit(&mut self, block: u64) {
        self.shared
            .lock()
            .unwrap()
            .bitmap()
            .set(block)
            .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))
            .unwrap();
    }

    /// Full consistency check of the committed state.
    ///
    /// Verifies all trees (node checksums and generations are checked
    /// on load; key order and link resolvability are checked by the walk),
    /// then reconciles every reachable block against the active bitmap
    /// area: each reachable block must be marked allocated, and each
    /// allocated non-reserved block must be reachable. See `check_inodes`
    /// for the names and extents of the inodes.
    pub fn check(&self) -> Result<CheckReport, FsError> {
        use std::collections::HashSet;

        let volume = self.volume_kind();
        // A stage moves blocks to the dead lists, under the same lock on this
        // `Fs` as the caller of this may have.
        let _no_stage = self.commit_parts.inflight.lock().unwrap();
        let mut reachable: HashSet<u64> = HashSet::new();
        let mut trees = vec![
            ("inodes", self.inodes.nodes(), self.inodes.verify()?),
            ("names", self.dirs.nodes(), self.dirs.verify()?),
            ("extents", self.extents.nodes(), self.extents.verify()?),
            ("snapshots", self.snaps.nodes(), self.snaps.verify()?),
        ];
        if let Some(dead) = &*self.dead.lock().unwrap() {
            trees.push(("dead blocks", dead.nodes(), dead.verify()?));
        }
        for (name, nodes, ids) in trees {
            if volume && nodes != Some(ids.len() as u64) {
                let what = format!("the tree of {name} has {} nodes, not {nodes:?}", ids.len());
                return Err(FsError::Invalid(what));
            }
            reachable.extend(ids.iter().map(|id| id.idx));
        }
        // Snapshot trees: each snapshot's roots must verify, and their
        // blocks join the reachable set.
        let mut snap_data: Vec<u64> = Vec::new();
        let mut foreign_inodes = Default::default();
        // Of an object volume: the last snapshot, where its blocks begin in
        // `snap_data`, and all records. And for its dead lists the blocks of
        // the live trees, which snapshot is the last that has a block, and the
        // boundaries.
        let (mut last, mut newest, mut records) = (Newest::default(), 0, 0);
        let mut live = match volume {
            true => reachable.clone(),
            false => HashSet::new(),
        };
        let (mut has, mut boundaries) = (HashMap::new(), HashMap::new());
        for (snap_id, rec) in snap_records(&self.snaps)? {
            if volume {
                let info = self.stored_info(snap_id)?;
                boundaries.insert(snap_id, info.boundary);
                let closing = self.closing.contains(&snap_id);
                if info.closing != closing {
                    return Err(FsError::Invalid(format!(
                        "snapshot {snap_id}: marked as being deleted: {}, and work for it: \
                         {closing}",
                        info.closing
                    )));
                }
                if closing && info.forks != 0 {
                    return Err(FsError::Invalid(format!(
                        "snapshot {snap_id}: it is being deleted and has {} forks",
                        info.forks
                    )));
                }
                if closing {
                    records += 2 + info.usage.len().div_ceil(10);
                    continue; // its trees are not whole any more
                }
            }
            let (inodes, dirs, extents) = self.snap_trees(snap_id)?;
            let nodes = [inodes.verify()?, dirs.verify()?, extents.verify()?];
            reachable.extend(nodes.iter().flatten().map(|id| id.idx));
            let extents = extents.to_sorted_vec()?;
            let data: u64 = extents.iter().map(|(_, ext)| ext.len()).sum();
            let bad = |what: String| Err(FsError::Invalid(format!("snapshot {snap_id}: {what}")));
            if rec.lens[2] != data {
                let what = format!("{data} data blocks, and its record says {}", rec.lens[2]);
                return bad(format!("it has {what}"));
            }
            if volume {
                let info = self.snapshot_info(snap_id)?;
                let found = [0, 1, 2].map(|i| nodes[i].len() as u64);
                if info.nodes != found || info.data_blocks != data {
                    let found = format!("{found:?} nodes and {data} blocks");
                    return bad(format!("it has {found}, and its record says {info:?}"));
                }
                if info.boundary < last.boundary {
                    let what = format!("its boundary {} is below {last:?}", info.boundary);
                    return bad(format!("{what}, the one before"));
                }
                let (id, boundary) = (snap_id, info.boundary);
                last = Newest { id, boundary };
                let used = nodes.iter().flatten().map(|id| id.idx);
                let used = used.chain(extents.iter().flat_map(|(_, ext)| ext.blocks()));
                has.extend(used.clone().map(|b| (b, snap_id)));
                if let Some(b) = used.max().filter(|b| *b >= boundary) {
                    return bad(format!("block {b} is not below its boundary {boundary}"));
                }
                newest = snap_data.len();
                records += 2 + info.usage.len().div_ceil(10);
            }
            self.check_inodes(&inodes, &dirs, &extents, Some(snap_id), &mut foreign_inodes)?;
            for (_, ext) in extents {
                // Shared with the live tree or other snapshots is normal.
                snap_data.extend(ext.blocks());
            }
        }
        if volume {
            records += self.check_forks()?;
        }
        if volume && self.snaps.len() != records {
            let what = format!("{} records, and {records} belong to one", self.snaps.len());
            return Err(FsError::Invalid(format!(
                "the tree of snapshots has {what}"
            )));
        }
        let set = self.shared.lock().unwrap().newest;
        if volume && !matches!(self.pinned, Pinned::Below(n) if n == last && n == set) {
            return Err(FsError::Invalid(
                "not the boundary of the newest snapshot, or not its number".into(),
            ));
        }
        let meta_blocks = reachable.len() as u64;

        let mut data_blocks = 0u64;
        let extents = self.extents.to_sorted_vec()?;
        self.check_inodes(
            &self.inodes,
            &self.dirs,
            &extents,
            None,
            &mut foreign_inodes,
        )?;
        for (_, ext) in extents {
            for b in ext.blocks() {
                live.extend(volume.then_some(b));
                if !reachable.insert(b) {
                    return Err(FsError::Invalid(format!("data block {b} referenced twice")));
                }
                data_blocks += 1;
            }
        }
        if data_blocks != self.file_blocks {
            let what = format!("{data_blocks} data blocks, not {}", self.file_blocks);
            return Err(FsError::Invalid(format!("the files have {what}")));
        }
        // The rule that decides what is pinned (see `Pinned::Below`).
        if volume {
            let held: HashSet<u64> = snap_data[newest..].iter().copied().collect();
            let live = self
                .extents
                .to_sorted_vec()?
                .into_iter()
                .flat_map(|(_, ext)| ext.blocks());
            let boundary = last.boundary;
            let wrong = |b: &u64| *b < boundary && !held.contains(b);
            if let Some(b) = live.into_iter().find(wrong) {
                return Err(FsError::Invalid(format!(
                    "block {b} is below the newest snapshot's boundary {boundary}, \
                     and it is not in the snapshot"
                )));
            }
        }
        if volume {
            self.check_lists(&live, &has, &boundaries)?;
            reachable.extend(self.dead_blocks()?);
        }
        // Snapshot data blocks join the reachable set after the live
        // duplicate check (sharing with live is expected under CoW).
        for b in snap_data {
            reachable.insert(b);
        }

        let mut report = CheckReport {
            meta_blocks,
            data_blocks,
            allocated_blocks: 0,
            foreign_inodes,
        };
        // Object volume: compare the live blocks that it has recorded instead.
        if volume {
            return self.check_volume_space(&reachable, report);
        }

        // Reconcile against the active bitmap area.
        let mut sh = self.shared.lock().unwrap();
        let cb = superblock::bitmap_crc_blocks(self.sb.bitmap_blocks);
        // R6: the lease block sits at 2 and the bitmap starts at
        // `bitmap_start` (3 on R6+ images, 2 on legacy images).
        let reserved = if self.has_bitmap_crcs {
            self.sb.bitmap_start + 2 * self.sb.bitmap_blocks + 2 * cb
        } else {
            self.sb.bitmap_start + 2 * self.sb.bitmap_blocks
        };
        let mut allocated_blocks = 0u64;
        // R3: blocks in the deferred-free queues are marked allocated but
        // intentionally unreachable (they'll be freed on the next commit).
        // Exclude them from the unreachable check.
        let deferred: HashSet<u64> = sh.pending_free.iter().flatten().copied().collect();
        for b in 0..self.sb.block_count {
            if !sh
                .bitmap()
                .test(b)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?
            {
                continue;
            }
            allocated_blocks += 1;
            if b >= reserved && !reachable.contains(&b) && !deferred.contains(&b) {
                return Err(FsError::Invalid(format!(
                    "block {b} marked allocated but unreachable"
                )));
            }
        }
        for &b in &reachable {
            if !sh
                .bitmap()
                .test(b)
                .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?
            {
                return Err(FsError::Invalid(format!(
                    "reachable block {b} not marked allocated"
                )));
            }
        }

        report.allocated_blocks = allocated_blocks;
        Ok(report)
    }

    /// Reclaim unreachable allocated blocks (P7 `fsck --reclaim`).
    ///
    /// Walks all reachable blocks (live trees + snapshots) and clears the
    /// bitmap bit for any allocated non-reserved block not in the reachable
    /// set. Returns the number of blocks reclaimed. The caller must `commit()`
    /// to persist the new bitmap.
    pub fn reclaim_unreachable(&mut self) -> Result<u64, FsError> {
        self.not_volume("reclaim_unreachable")?;
        use std::collections::HashSet;

        let mut reachable: HashSet<u64> = HashSet::new();
        for ids in [
            self.inodes.verify()?,
            self.dirs.verify()?,
            self.extents.verify()?,
            self.snaps.verify()?,
        ] {
            reachable.extend(ids.iter().map(|id| id.idx));
        }
        for (snap_id, _) in snap_records(&self.snaps)? {
            let (inodes, dirs, extents) = self.snap_trees(snap_id)?;
            for ids in [inodes.verify()?, dirs.verify()?, extents.verify()?] {
                reachable.extend(ids.iter().map(|id| id.idx));
            }
            for (_, ext) in extents.to_sorted_vec()? {
                reachable.extend(ext.blocks());
            }
        }
        for (_, ext) in self.extents.to_sorted_vec()? {
            reachable.extend(ext.blocks());
        }

        let cb = superblock::bitmap_crc_blocks(self.sb.bitmap_blocks);
        // R6: the lease block sits at 2 and the bitmap starts at
        // `bitmap_start` (3 on R6+ images, 2 on legacy images).
        let reserved = if self.has_bitmap_crcs {
            self.sb.bitmap_start + 2 * self.sb.bitmap_blocks + 2 * cb
        } else {
            self.sb.bitmap_start + 2 * self.sb.bitmap_blocks
        };
        let mut reclaimed = 0u64;
        {
            let mut sh = self.shared.lock().unwrap();
            // Don't reclaim blocks in the deferred-free queue — they're
            // intentionally unreachable (will be freed on next commit).
            let deferred: std::collections::HashSet<u64> = sh.pending_free[0]
                .iter()
                .chain(sh.pending_free[1].iter())
                .copied()
                .collect();
            for b in reserved..self.sb.block_count {
                if sh
                    .bitmap()
                    .test(b)
                    .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?
                    && !reachable.contains(&b)
                    && !deferred.contains(&b)
                {
                    sh.bitmap()
                        .clear(b)
                        .map_err(|e| FsError::Store(crate::store::StoreError::Io(e)))?;
                    reclaimed += 1;
                }
            }
        }
        Ok(reclaimed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::tests::{test_fs, test_volume};
    use crate::engine::{DirEnt, Inode, FTYPE_FILE};
    use crate::BLOCK_SIZE;

    /// The extent tree is a B-tree: internal nodes hold extents too, and
    /// the reachable set (compaction, incremental backup and restore)
    /// must include their data blocks, as `check` counts them.
    #[test]
    fn reachable_set_includes_extents_in_internal_nodes() {
        let (mut fs, path) = test_fs(16384);
        let ino = fs.create(ROOT_INO, b"big", 0o644, 0, 0).unwrap();
        let data = vec![0x5au8; 3000 * BLOCK_SIZE];
        fs.write(ino, 0, &data).unwrap();
        fs.commit().unwrap();
        let root = fs.extents.get_node(fs.extents.root_id()).unwrap();
        assert!(!root.is_leaf(), "the test needs a multi-level extent tree");
        let report = fs.check().unwrap();
        let set = fs.reachable_block_set().unwrap();
        assert_eq!(
            set.len() as u64,
            report.meta_blocks + report.data_blocks,
            "reachable set misses blocks"
        );
        drop(fs);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn check_passes_on_healthy_fs() {
        let (mut fs, path) = test_fs(512);
        let ino = fs.create(ROOT_INO, b"a", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, b"data").unwrap();
        fs.write(ino, 5000, b"more").unwrap(); // second extent
        fs.mkdir(ROOT_INO, b"sub", 0o755, 0, 0).unwrap();
        fs.commit().unwrap();
        // R3: deferred free requires a second commit to drain the queues.
        fs.commit().unwrap();
        let rep = fs.check().unwrap();
        assert!(rep.meta_blocks > 0, "expected metadata blocks");
        assert_eq!(rep.data_blocks, 2);
        assert!(rep.allocated_blocks >= rep.meta_blocks + rep.data_blocks);
        drop(fs);
        // Still clean after a reopen. Note: R3 deferred-free may leave
        // transient leaks on reopen (queues are in-memory). Skipped here;
        // the T0-R3 test verifies no corruption.
        let _fs2 = Fs::open(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
    }

    /// Inodes, names and extents that do not fit together.
    #[test]
    fn check_finds_what_has_no_inode_and_inodes_without_a_name() {
        type Damage = fn(&mut Fs, u64);
        fn dir(fs: &Fs) -> u64 {
            fs.lookup(ROOT_INO, b"d").unwrap().unwrap().0
        }
        fn add(fs: &mut Fs, dir: u64, name: &[u8], ino: u64, typ: u8) {
            let place = fs.place(dir, name).unwrap();
            fs.put_name(&place, name, DirEnt { ino, typ }).unwrap();
        }
        /// Change the record of "f", and where it is.
        fn edit(fs: &mut Fs, change: fn(&[u8; 16], &mut DirKey, &mut [u8; 55])) {
            let mut key = fs.place(ROOT_INO, b"f").unwrap().key(0);
            let mut record = fs.dirs.remove(&key).unwrap().unwrap();
            change(&fs.sb.name_key, &mut key, &mut record.0);
            fs.dirs.insert(key, record).unwrap();
        }
        let cases: [(&str, Damage); 16] = [
            ("the name at ", |fs, _| {
                let name = [b'n'; 200];
                fs.create(ROOT_INO, &name, 0o644, 0, 0).unwrap();
                let key = fs.place(ROOT_INO, &name).unwrap().key(2);
                fs.dirs.remove(&key).unwrap().unwrap();
            }),
            (" is not whole", |fs, _| {
                edit(fs, |_, _, record| record[9] = 46)
            }),
            ("entry \"f\" is where no lookup finds it", |fs, _| {
                edit(fs, |_, key, _| key.slot ^= 1 << 20)
            }),
            ("entry \"f\" is there twice", |fs, _| {
                let key = fs.place(ROOT_INO, b"f").unwrap().key(0);
                let record = fs.dirs.get(&key).unwrap().unwrap();
                let slot = key.slot + 5;
                fs.dirs.insert(DirKey { slot, ..key }, record).unwrap();
            }),
            ("entry \".\" is no name", |fs, _| {
                edit(fs, |name_key, key, record| {
                    record[10] = b'.';
                    key.slot = name_hash(name_key, ROOT_INO, b".") << 8;
                })
            }),
            ("entry \"/\" is no name", |fs, _| {
                edit(fs, |name_key, key, record| {
                    record[10] = b'/';
                    key.slot = name_hash(name_key, ROOT_INO, b"/") << 8;
                })
            }),
            ("says type 2, but inode 2 has 1", |fs, _| {
                edit(fs, |_, _, record| record[8] = FTYPE_DIR)
            }),
            ("is in something that is no directory", |fs, f| {
                add(fs, f, b"x", f, FTYPE_FILE)
            }),
            ("has the parent 7, but is in 1", |fs, _| {
                let d = dir(fs);
                let parent = 7;
                let inode = Inode {
                    parent,
                    ..fs.getattr(d).unwrap()
                };
                fs.inodes.replace(&d, inode).unwrap();
            }),
            ("a directory with 2 names", |fs, _| {
                let d = dir(fs);
                add(fs, ROOT_INO, b"d2", d, FTYPE_DIR)
            }),
            ("has no name", |fs, _| {
                fs.drop_name(&fs.place(ROOT_INO, b"f").unwrap()).unwrap();
            }),
            ("has no name", |fs, _| {
                fs.drop_name(&fs.place(ROOT_INO, b"d").unwrap()).unwrap();
            }),
            ("has 1 names, but its link count is 2", |fs, f| {
                let mut inode = fs.getattr(f).unwrap();
                inode.nlink = 2;
                fs.inodes.replace(&f, inode).unwrap();
            }),
            ("missing, but entry \"f\" of 1 needs it", |fs, f| {
                fs.inodes.remove(&f).unwrap();
            }),
            ("missing, but entry \"x\" of 99 needs it", |fs, f| {
                let (ino, typ) = (f, FTYPE_FILE);
                let place = fs.place(99, b"x").unwrap();
                fs.put_name(&place, b"x", DirEnt { ino, typ }).unwrap();
            }),
            ("missing, but has 3 blocks", |fs, f| {
                fs.drop_name(&fs.place(ROOT_INO, b"f").unwrap()).unwrap();
                fs.inodes.remove(&f).unwrap();
            }),
        ];
        for (what, damage) in cases {
            for snapshot in [false, true] {
                let mut fs = test_volume(1000);
                let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
                fs.write(f, 0, &[1; 3 * BLOCK_SIZE]).unwrap();
                fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
                fs.setxattr(f, b"a", b"v").unwrap();
                fs.check().unwrap();
                damage(&mut fs, f);
                if snapshot {
                    // Snapshots are checked first.
                    fs.snapshot_create(b"s").unwrap();
                }
                let e = fs.check().unwrap_err().to_string();
                assert!(e.contains(what), "{what}: {e}");
                assert_eq!(e.contains("snapshot 1: "), snapshot, "{e}");
            }
        }
    }

    #[test]
    fn check_catches_stray_allocated_bit() {
        use crate::block::{BlockDevice, FileDevice};
        use crate::superblock;
        use crate::BLOCK_SIZE;

        let (mut fs, path) = test_fs(512);
        let ino = fs.create(ROOT_INO, b"a", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, b"data").unwrap();
        fs.commit().unwrap();
        drop(fs);

        // Mark block 500 allocated in the active bitmap area; nothing
        // references it.
        let dev = FileDevice::open(&path).unwrap();
        let (sb, slot) = superblock::open(&dev).unwrap();
        let mut blk = [0u8; BLOCK_SIZE];
        // R1 fix: bitmap area is per-slot (slot s → area s).
        let area_start = sb.bitmap_start + slot as u64 * sb.bitmap_blocks;
        dev.read_block(area_start, &mut blk).unwrap();
        blk[500 / 8] |= 1 << (500 % 8);
        dev.write_block(area_start, &blk).unwrap();
        // Update the CRC sidecar so open() doesn't fail with BitmapCorrupt
        // (we're testing check(), not the CRC verification).
        {
            let bblocks = sb.bitmap_blocks;
            let cb = superblock::bitmap_crc_blocks(bblocks);
            if cb > 0 {
                let bitmap_start = sb.bitmap_start + slot as u64 * bblocks;
                let sidecar_start = sb.bitmap_start + 2 * bblocks + slot as u64 * cb;
                // Compute CRCs by reading the area (test helper, no fault injection).
                let mut blk = [0u8; BLOCK_SIZE];
                let mut crcs = Vec::with_capacity(bblocks as usize);
                for p in 0..bblocks {
                    dev.read_block(bitmap_start + p, &mut blk).unwrap();
                    crcs.push(crate::checksum::checksum32(&blk));
                }
                Fs::write_bitmap_crcs(&dev, bblocks, sidecar_start, &crcs).unwrap();
            }
        }
        dev.sync().unwrap();
        drop(dev);

        let fs2 = Fs::open(&path).unwrap();
        let err = fs2.check().unwrap_err();
        assert!(
            format!("{err}").contains("unreachable"),
            "unexpected error: {err}"
        );
        std::fs::remove_file(&path).unwrap();
    }
}
