//! The compaction of one volume: what [`crate::gc`], "Compaction", says.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::io::{self, ErrorKind};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, Weak};

use churnfs_core::engine::FsError;
use churnfs_core::BLOCK_SIZE;

use super::{compact_hook, io_err, ObjectVolume, SelfPin};
use crate::bucket::CreateError;
use crate::gc::{
    is_deferred, never_stored, GcPolicy, Step, MAX_CREDIT, PAGES_PER_PASS, QUEUED_PACKS,
    SEGMENTS_PER_PACK,
};
use crate::manifest::Manifest;
use crate::segment::{at_once, decode_held, encode_sparse, moved_bytes, segment_bytes, PackPart};
use crate::segment::{encode_index, segments_of_pack, INDEX_READ, UPLOAD_CONCURRENCY};
use crate::segtable::{
    Change, Entry, Found, Live, Location, Object, ObjectName, PackEntry, TableError, TableRoot,
    Within, ENTRY_WEIGHT, LIST_HARD, LIST_SOFT, SMALL_PACK,
};

/// Bytes of old objects in memory at once.
const READ_BYTES: u64 = 8 << 20;
/// A pack up to this size is read whole: the bytes that nobody needs cost less
/// than a second request.
const SMALL_READ: u64 = 512 << 10;

/// A pack that is stored and waits for a commit.
#[derive(Debug)]
pub(super) struct Compaction {
    pub name: ObjectName,
    pub len: u64,
    pub parts: Vec<Part>,
}

/// One segment in it.
#[derive(Debug)]
pub(super) struct Part {
    pub segno: u64,
    /// Where the table had the segment. The commit points it at the pack.
    pub old: Location,
    /// The blocks that the pack has of it.
    pub holds: Live,
    pub offset: u64,
    pub len: u32,
}

/// What a volume remembers of its compaction, a few numbers if it has nothing
/// to do.
pub(super) struct State {
    /// Packs that wait for a commit. Each is here or in `to_retire`, or in
    /// neither once the table has it.
    pub queue: Mutex<Vec<Arc<Compaction>>>,
    /// Bytes freed and written that were in no page of the table when a pass
    /// last looked.
    changed: AtomicU64,
    /// Bytes that may be written, at most [`MAX_CREDIT`].
    credit: Mutex<u64>,
    /// Where the searches go on: sparse segments, sparse packs, small
    /// segments, small packs.
    from: Mutex<[u64; 4]>,
    /// [`TableRoot::merged_at`] of the table of which a pass has seen all.
    seen: AtomicU64,
    /// The last pass ended at a limit and found work: there is more.
    more: AtomicBool,
    /// It failed. The next housekeeping tries again.
    failed: AtomicBool,
    /// A pass is wanted, and one runs in the background. Changed only under
    /// the lock of [`QUEUE`]: a volume is in it if it is wanted and none runs.
    asked: AtomicBool,
    busy: AtomicBool,
    /// Packs named so far, for a new name each time.
    names: AtomicU32,
    /// Held by a running pass: two would share the pin and could move the same
    /// segment twice.
    running: Mutex<()>,
}

impl State {
    pub fn new() -> Self {
        Self {
            queue: Mutex::default(),
            changed: AtomicU64::new(0),
            credit: Mutex::new(MAX_CREDIT),
            from: Mutex::default(),
            seen: AtomicU64::new(u64::MAX),
            more: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            asked: AtomicBool::new(false),
            busy: AtomicBool::new(false),
            names: AtomicU32::new(ObjectName::COMPACTION),
            running: Mutex::default(),
        }
    }

    /// Look at everything again.
    pub fn look_again(&self) {
        self.seen.store(u64::MAX, SeqCst);
    }

    /// A commit released `freed` bytes and wrote `written` new ones.
    pub fn committed(&self, freed: u64, written: u64) {
        self.changed.fetch_add(freed + written, SeqCst);
        let mut credit = self.credit.lock().unwrap();
        *credit = (*credit + freed + 2 * written).min(MAX_CREDIT);
    }

    #[cfg(test)]
    pub fn set_credit(&self, bytes: u64) {
        *self.credit.lock().unwrap() = bytes;
    }

    fn pay(&self, bytes: u64) {
        let mut credit = self.credit.lock().unwrap();
        *credit = credit.saturating_sub(bytes);
    }

    /// The lowest generation that a pack in the queue was made from, but for
    /// those that `taken` has.
    pub fn oldest_waiting(&self, taken: &HashSet<ObjectName>) -> Option<u64> {
        let queue = self.queue.lock().unwrap();
        let waiting = queue.iter().filter(|c| !taken.contains(&c.name));
        waiting.map(|c| c.name.gen).min()
    }

    /// Does nothing run or wait to run?
    pub fn at_rest(&self) -> bool {
        let _same_moment = QUEUE.lock().unwrap();
        !self.asked.load(SeqCst) && !self.busy.load(SeqCst)
    }
}

/// The volumes that wait for a pass, and how many threads work them off. There
/// is none if nothing waits.
static QUEUE: Mutex<Queue> = Mutex::new(Queue {
    threads: 0,
    waiting: VecDeque::new(),
});

struct Queue {
    threads: usize,
    waiting: VecDeque<Weak<ObjectVolume>>,
}

/// Passes at once in the process. Each has up to 16 MiB of objects in memory.
/// How much they get done is in docs/garbage-collection.md, "Compaction". The
/// budget of item 4.15 is to replace this number.
const THREADS: usize = 2;

/// How many volumes of this process wait for a pass.
pub fn compactions_waiting() -> usize {
    QUEUE.lock().unwrap().waiting.len()
}

fn work_off() {
    let mut q = QUEUE.lock().unwrap();
    while let Some(next) = q.waiting.pop_front() {
        let Some(v) = next.upgrade() else {
            continue;
        };
        let state = &v.gc.compact;
        state.busy.store(true, SeqCst);
        state.asked.store(false, SeqCst);
        drop(q);
        // The thread works for others too.
        let _ = catch_unwind(AssertUnwindSafe(|| v.pass_in_background()));
        q = QUEUE.lock().unwrap();
        if state.asked.load(SeqCst) {
            q.waiting.push_back(next);
        }
        state.busy.store(false, SeqCst);
        drop(q);
        // Perhaps nobody else has the volume any more.
        drop(v);
        q = QUEUE.lock().unwrap();
    }
    q.threads -= 1;
}

impl ObjectVolume {
    /// Called after a commit.
    pub(super) fn compact_if_due(self: &Arc<Self>) {
        let (policy, state) = (self.gc_policy(), &self.gc.compact);
        if policy.compact_live_percent == 0 || self.is_fenced() || self.handed_off() {
            return;
        }
        let head = self.head();
        let table = &head.manifest.table;
        let due = || {
            state.changed.load(SeqCst) >= policy.compact_after
                || table.small() >= policy.merge_objects
        };
        let news = table.merged_at() != state.seen.load(SeqCst);
        if state.more.load(SeqCst) || (news && due()) {
            self.ask_for_pass();
        }
    }

    /// Called by the housekeeping.
    pub(super) fn compact_after_failure(self: &Arc<Self>) {
        if self.gc.compact.failed.swap(false, SeqCst) {
            self.ask_for_pass();
        }
    }

    fn ask_for_pass(self: &Arc<Self>) {
        let (mut q, state) = (QUEUE.lock().unwrap(), &self.gc.compact);
        if state.asked.swap(true, SeqCst) || state.busy.load(SeqCst) {
            return;
        }
        q.waiting.push_back(Arc::downgrade(self));
        if q.threads < THREADS {
            q.threads += 1;
            std::thread::spawn(work_off);
        }
    }

    fn pass_in_background(self: &Arc<Self>) {
        if self.is_fenced() || self.handed_off() {
            return;
        }
        let state = &self.gc.compact;
        match self.compact() {
            // Several packs for a commit that freed much. The others have
            // their turn between two of them.
            Ok(n) => {
                let room = state.queue.lock().unwrap().len() < QUEUED_PACKS;
                if n > 0 && room && state.more.load(SeqCst) {
                    self.ask_for_pass();
                }
            }
            Err(e) => {
                state.failed.store(true, SeqCst);
                self.gc.failed(self.vol, Step::Compact, &e);
            }
        }
    }

    /// One pass of the compaction (see [`crate::gc`], "Compaction"), whether
    /// it is due or not. Returns how many segments wait in a pack for the next
    /// commit because of it.
    pub fn compact(&self) -> Result<usize, FsError> {
        let Ok(_running) = self.gc.compact.running.try_lock() else {
            return Ok(0);
        };
        if !*self.created.lock().unwrap() {
            return Ok(0);
        }
        self.gc.compact.more.store(false, SeqCst);
        // Before the head: what a commit adds meanwhile is counted again.
        self.gc.compact.changed.store(0, SeqCst);
        // First the pin, then the head: a commit that did not see the pin
        // then ended before the pass, or it follows the generation chosen.
        let (head, _pin) = loop {
            let gen = self.head().manifest.generation;
            let pin = SelfPin::new(&self.gc, gen);
            compact_hook();
            let head = self.head();
            if head.manifest.generation == gen {
                break (head, pin);
            }
        };
        self.compact_at(&head.manifest).map_err(io_err)
    }

    /// Compact as if generation `gen` were the last committed one: the
    /// view a pass has when a commit lands while it runs (tests).
    #[doc(hidden)]
    pub fn compact_as_of(&self, gen: u64) -> Result<usize, FsError> {
        let _running = self.gc.compact.running.lock().unwrap();
        let m = self
            .log
            .get(gen)
            .map_err(io_err)?
            .ok_or(FsError::NotFound)?;
        let _pin = SelfPin::new(&self.gc, gen);
        self.gc.compact.look_again();
        self.compact_at(&m).map_err(io_err)
    }

    /// Call with `m` pinned, see [`SelfPin`].
    fn compact_at(&self, m: &Manifest) -> io::Result<usize> {
        let (policy, state) = (self.gc_policy(), &self.gc.compact);
        // No search finds what waits to be put into a page.
        let (added, freed) = m.table.waiting_blocks();
        state
            .changed
            .fetch_add((added + freed) * BLOCK_SIZE as u64, SeqCst);
        let merged_at = m.table.merged_at();
        if policy.compact_live_percent == 0 || state.seen.load(SeqCst) == merged_at {
            return Ok(0);
        }
        if state.queue.lock().unwrap().len() >= QUEUED_PACKS {
            // The commit that takes one goes on.
            state.more.store(true, SeqCst);
            return Ok(0);
        }
        let mut pass = Pass::new(self, m, &policy)?;
        pass.sparse_segments()?;
        pass.sparse_packs()?;
        pass.small_objects()?;
        let Pass {
            mut out,
            parts,
            stranded,
            full,
            all_seen,
            bad,
            ..
        } = pass;
        if let Some(first) = bad.first() {
            let what = format!("{} objects are left alone: {first}", bad.len());
            self.gc.failed(self.vol, Step::Compact, &what);
        }
        if all_seen {
            state.seen.store(merged_at, SeqCst);
        }
        // The next owner does it. What this one uploaded now, nobody would
        // look for after the settling time.
        if parts.is_empty() || self.is_fenced() || self.handed_off() {
            return Ok(0);
        }
        state.more.store(full, SeqCst);
        let index = encode_index(m.epoch, parts.iter().map(|p| (p.segno, p.len)));
        out.extend_from_slice(&index);
        let name = ObjectName {
            epoch: m.epoch as u32,
            gen: m.generation,
            n: state.names.fetch_add(1, SeqCst),
        };
        let pack = Compaction {
            name,
            len: out.len() as u64,
            parts,
        };
        let stored = self.store_pack(&self.keys.pack(&name), out);
        // Every way out of here leaves the pack in the queue or in `to_retire`
        // if the object may exist and is ours.
        match stored {
            Ok(true) => {
                state.pay(pack.len);
                // The little that is left in those packs is for a later pass.
                state.changed.fetch_add(stranded, SeqCst);
                let n = pack.parts.len();
                state.queue.lock().unwrap().push(Arc::new(pack));
                Ok(n)
            }
            Ok(false) => {
                state.look_again();
                Ok(0)
            }
            Err(e) => {
                let mut retire = self.gc.to_retire.lock().unwrap();
                retire.push(Object::Pack(name));
                state.look_again();
                Err(e)
            }
        }
    }

    /// Returns whether the object is there and is ours. After an error it may
    /// be.
    fn store_pack(&self, key: &str, object: Vec<u8>) -> io::Result<bool> {
        match self.bucket.put_create(key, object.clone()) {
            Ok(()) => Ok(true),
            // A repeated request of our own, whose reply was lost, or another
            // process with this node ID and epoch wrote it. At most one of the
            // two can commit; leave it alone.
            Err(CreateError::Exists) => Ok(self.bucket.get(key)?.as_ref() == Some(&object)),
            Err(CreateError::Io(e)) => Err(e),
        }
    }

    /// Let `table` have the packs in `waiting` for the commit of `gen`, in
    /// their order, as far as its list of changes has room. Returns the names of
    /// those that this settles.
    pub(super) fn take_packs(
        &self,
        table: &mut TableRoot,
        waiting: &[Arc<Compaction>],
        (gen, secs): (u64, u64),
    ) -> io::Result<HashSet<ObjectName>> {
        let mut taken = HashSet::new();
        // A list that a steady load keeps full has room for one pack all the
        // same, or nothing would be compacted any more.
        let mut most = LIST_HARD;
        for pack in waiting {
            let mut moves = Vec::new();
            for p in &pack.parts {
                if self.may_move(table, p)? {
                    moves.push(p);
                }
            }
            let Compaction { name, len, .. } = **pack;
            if moves.is_empty() {
                table.retire(Object::Pack(name), gen, secs)?;
                taken.insert(name);
                continue;
            }
            if table.weight() + (moves.len() as u64 + 1) * ENTRY_WEIGHT > most {
                break;
            }
            most = LIST_HARD - LIST_SOFT;
            let no = table.next_pack();
            table.record(Change::Pack { no, name, len })?;
            for p in moves {
                let at = Location::Pack {
                    no,
                    name,
                    offset: p.offset,
                    len: p.len,
                };
                let (segno, held) = (p.segno, p.holds.count());
                table.record(Change::Move { segno, at, held })?;
            }
            taken.insert(name);
        }
        Ok(taken)
    }

    /// Is the segment still where it was read from, and has the pack all that
    /// is live of it?
    fn may_move(&self, table: &TableRoot, p: &Part) -> io::Result<bool> {
        if !table.can_move(p.segno) {
            return Ok(false);
        }
        let Some(e) = table.get(self.dev.as_ref(), p.segno)? else {
            return Ok(false);
        };
        Ok(e.at == p.old && !e.live.is_none() && e.live.is_part_of(&p.holds))
    }

    /// Is the pack `name` of the compaction of an earlier epoch in use, as far
    /// as `table` knows? If its object cannot tell, it counts as in use.
    pub(super) fn is_pack_in_use(&self, table: &TableRoot, name: &ObjectName) -> io::Result<bool> {
        let key = self.keys.pack(name);
        let Some(raw) = self.bucket.get(&key)? else {
            return Ok(true);
        };
        let parts = match segments_of_pack(&raw, raw.len() as u64, name.epoch as u64) {
            Ok(parts) => parts,
            Err(e) => {
                let what = format!("{key} is left alone: {e}");
                self.gc.failed(self.vol, Step::Orphans, &what);
                return Ok(true);
            }
        };
        for p in parts {
            let at = table.locate(self.dev.as_ref(), p.segno)?;
            if matches!(at, Some(Location::Pack { name: n, .. }) if n == *name) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// An object to read, or a part of one.
struct Read {
    key: String,
    /// (offset, length)
    range: Option<(u64, u64)>,
    bytes: u64,
    /// Segments with their bytes in what is read. None: all of it.
    parts: Vec<(u64, Entry, Option<(u64, u64)>)>,
}

/// How many of the next reads, of so many bytes each, are made at once.
fn batch(reads: impl Iterator<Item = u64>) -> usize {
    let mut bytes = 0;
    let n = (reads.take(UPLOAD_CONCURRENCY))
        .take_while(|read| {
            bytes += read;
            bytes <= READ_BYTES
        })
        .count();
    n.max(1)
}

/// How much of the end of a pack is read to move what is left in it.
fn first_read(p: &PackEntry) -> u64 {
    match p.len <= SMALL_READ || p.live_bytes * 2 > p.len {
        true => p.len,
        false => p.len.min(INDEX_READ),
    }
}

/// Sparse segments to move, and packs to move with all that is in them.
#[derive(Default)]
struct Choice {
    segments: Vec<(u64, Entry)>,
    packs: BTreeMap<u64, PackEntry>,
    bytes: u64,
    /// The first for which there is no room.
    stop: Option<u64>,
}

/// A pass while it fills one pack.
struct Pass<'a> {
    v: &'a ObjectVolume,
    m: &'a Manifest,
    policy: &'a GcPolicy,
    /// The new object.
    out: Vec<u8>,
    parts: Vec<Part>,
    /// Bytes that `out` may have, and that are paid for.
    room: u64,
    credit: u64,
    /// Segments that are in a pack already, this one or one in the queue, and
    /// the packs that they leave.
    taken: HashSet<u64>,
    left: HashSet<u64>,
    /// See [`TableRoot::waiting_in_packs`].
    waiting: BTreeMap<u64, (u32, u64)>,
    /// Bytes that are garbage in old packs from now on.
    stranded: u64,
    /// There is more to do for which this pack has no room.
    full: bool,
    /// There was no limit but the credit.
    all_seen: bool,
    /// What could not be moved.
    bad: Vec<String>,
}

impl<'a> Pass<'a> {
    fn new(v: &'a ObjectVolume, m: &'a Manifest, policy: &'a GcPolicy) -> io::Result<Self> {
        let (mut taken, mut left) = (HashSet::new(), HashSet::new());
        for p in (v.gc.compact.queue.lock().unwrap().iter()).flat_map(|c| &c.parts) {
            taken.insert(p.segno);
            if let Location::Pack { no, .. } = p.old {
                left.insert(no);
            }
        }
        Ok(Self {
            v,
            m,
            policy,
            out: Vec::new(),
            parts: Vec::new(),
            room: policy.compact_pack_bytes,
            credit: *v.gc.compact.credit.lock().unwrap(),
            taken,
            left,
            waiting: m.table.waiting_in_packs(v.dev.as_ref())?,
            stranded: 0,
            full: false,
            all_seen: true,
            bad: Vec::new(),
        })
    }

    /// Thousandths up to which a segment or a pack is rewritten.
    fn at_most(&self) -> u16 {
        self.policy.compact_live_percent.min(100) as u16 * 10
    }

    /// Entries for which there is room in the pack.
    fn slots(&self) -> usize {
        SEGMENTS_PER_PACK - self.parts.len().min(SEGMENTS_PER_PACK)
    }

    /// Is there room for `segments` more with `bytes`, after `chosen` bytes?
    fn fits(&mut self, chosen: u64, bytes: u64, segments: usize) -> bool {
        let all = self.out.len() as u64 + chosen + bytes;
        let fits = all <= self.room && segments <= self.slots();
        self.full |= !fits;
        fits && all <= self.credit
    }

    /// What search number `which` finds from where it ended the last time,
    /// once round.
    fn search<T>(
        &mut self,
        which: usize,
        entries: usize,
        next: impl Fn(u64, Within) -> Result<Found<T>, TableError>,
    ) -> io::Result<Vec<(u64, T)>> {
        if entries == 0 {
            self.all_seen = false;
            return Ok(Vec::new());
        }
        let from = self.v.gc.compact.from.lock().unwrap()[which];
        let pages = PAGES_PER_PASS;
        let first = next(from, Within { entries, pages })?;
        let (mut found, mut go_on) = (first.found, first.next);
        if go_on.is_none() && from > 0 {
            let within = Within {
                entries: entries - found.len(),
                pages: pages - first.pages,
            };
            go_on = Some(0);
            if within.entries > 0 && within.pages > 0 {
                let rest = next(0, within)?;
                found.extend(rest.found.into_iter().take_while(|f| f.0 < from));
                go_on = rest.next.filter(|&next| next < from);
            }
        }
        self.all_seen &= go_on.is_none();
        self.go_on_at(which, go_on.unwrap_or(0));
        Ok(found)
    }

    fn go_on_at(&self, which: usize, no: u64) {
        self.v.gc.compact.from.lock().unwrap()[which] = no;
    }

    /// There was no room for number `no` of search `which`.
    fn stop_at(&mut self, which: usize, no: u64) {
        self.go_on_at(which, no);
        self.all_seen &= !self.full;
    }

    fn sparse_segments(&mut self) -> io::Result<()> {
        let (table, src, most) = (&self.m.table, self.v.dev.as_ref(), self.at_most());
        let found = self.search(0, self.slots(), |from, within| {
            table.next_sparse(src, from, most, within)
        })?;
        // The rest of a small pack of a commit goes along if it is due too, or
        // if that makes a pack which is not small. Else it would need a request
        // of its own soon.
        let due = table.small() >= self.policy.merge_objects.max(2);
        let mut choice = self.choose_sparse(&found, true)?;
        if !due && choice.bytes < SMALL_PACK && !choice.packs.is_empty() {
            self.full = false;
            choice = self.choose_sparse(&found, false)?;
        }
        if let Some(segno) = choice.stop {
            self.stop_at(0, segno);
        }
        self.move_segments(choice.segments)?;
        self.move_packs(choice.packs.into_iter().collect())
    }

    /// What of `found` there is room for, with all of the small packs if
    /// `whole`.
    fn choose_sparse(&mut self, found: &[(u64, Entry)], whole: bool) -> io::Result<Choice> {
        let mut c = Choice::default();
        let mut slots = 0;
        for &(segno, e) in found {
            if self.taken.contains(&segno) {
                continue;
            }
            let alone = moved_bytes(e.live.count() as u64);
            // What of it stays behind if it moves with its pack.
            let garbage = match e.at {
                Location::Pack { len, .. } => (len as u64).saturating_sub(alone),
                Location::Own { .. } => 0,
            };
            let pack = match e.at {
                Location::Pack { no, .. } if c.packs.contains_key(&no) => {
                    c.bytes = c.bytes.saturating_sub(garbage);
                    continue;
                }
                Location::Pack { no, name, .. } if whole && !name.of_compaction() => {
                    let p = (self.m.table).get_pack(self.v.dev.as_ref(), no)?;
                    p.and_then(|p| self.what_is_left(no, p))
                        .filter(|p| p.is_small(self.m.segment_blocks as u16))
                        .map(|p| (no, p))
                }
                _ => None,
            };
            let (more, count) = match &pack {
                Some((_, p)) => (p.live_bytes.saturating_sub(garbage), p.segments as usize),
                None => (alone, 1),
            };
            if !self.fits(c.bytes, more, slots + count) {
                c.stop = Some(segno);
                break;
            }
            (c.bytes, slots) = (c.bytes + more, slots + count);
            match pack {
                Some((no, p)) => drop(c.packs.insert(no, p)),
                None => c.segments.push((segno, e)),
            }
        }
        Ok(c)
    }

    /// A pack with the segments that can be moved out of it now. None if it is
    /// not worth a look, since there are none or a pass just had it.
    fn what_is_left(&self, no: u64, mut p: PackEntry) -> Option<PackEntry> {
        let (segments, bytes) = self.waiting.get(&no).copied().unwrap_or_default();
        p.segments = p.segments.saturating_sub(segments);
        p.live_bytes = p.live_bytes.saturating_sub(bytes);
        (p.segments > 0 && !self.left.contains(&no)).then_some(p)
    }

    fn sparse_packs(&mut self) -> io::Result<()> {
        if self.full {
            self.all_seen = false;
            return Ok(());
        }
        let (table, src, most) = (&self.m.table, self.v.dev.as_ref(), self.at_most());
        let found = self.search(1, SEGMENTS_PER_PACK, |from, within| {
            table.next_sparse_packs(src, from, most, within)
        })?;
        let (mut chosen, mut bytes, mut slots) = (Vec::new(), 0, 0);
        for (no, p) in found {
            let Some(p) = self.what_is_left(no, p) else {
                continue;
            };
            let count = p.segments as usize;
            if !self.fits(bytes, p.live_bytes, slots + count) {
                self.stop_at(1, no);
                break;
            }
            (bytes, slots) = (bytes + p.live_bytes, slots + count);
            chosen.push((no, p));
        }
        self.move_packs(chosen)
    }

    /// Put small objects together, the smallest first, if there are enough.
    fn small_objects(&mut self) -> io::Result<()> {
        enum Small {
            Segment(Entry),
            Pack(PackEntry),
        }
        let enough = self.policy.merge_objects.max(2);
        let (table, src) = (&self.m.table, self.v.dev.as_ref());
        if table.small() < enough {
            return Ok(());
        }
        if self.full {
            self.all_seen = false;
            return Ok(());
        }
        let packs = self.search(3, SEGMENTS_PER_PACK, |from, within| {
            table.next_small_packs(src, from, within)
        })?;
        let segments = self.search(2, self.slots(), |from, within| {
            table.next_small(src, from, within)
        })?;
        let mut all: Vec<(u64, u64, Small)> = Vec::new();
        for (no, p) in packs {
            if let Some(p) = self.what_is_left(no, p) {
                all.push((p.live_bytes, no, Small::Pack(p)));
            }
        }
        let free = |f: &(u64, Entry)| !self.taken.contains(&f.0);
        for (segno, e) in segments.into_iter().filter(free) {
            all.push((moved_bytes(e.live.count() as u64), segno, Small::Segment(e)));
        }
        all.sort_by_key(|s| (s.0, s.1));
        // A volume with many that are far apart must not wait for ever.
        let enough = match self.all_seen {
            true => enough as usize,
            false => (enough as usize).div_ceil(2).max(2),
        };
        if all.len() < enough {
            return Ok(());
        }
        let (mut segments, mut packs, mut bytes, mut slots) = (Vec::new(), Vec::new(), 0, 0);
        for (more, no, small) in all {
            let count = match &small {
                Small::Segment(_) => 1,
                Small::Pack(p) => p.segments as usize,
            };
            if !self.fits(bytes, more, slots + count) {
                break;
            }
            (bytes, slots) = (bytes + more, slots + count);
            match small {
                Small::Segment(e) => segments.push((no, e)),
                Small::Pack(p) => packs.push((no, p)),
            }
        }
        // With little credit: one that pays for a few would be followed by
        // others that pay for the same bytes again.
        let chosen = segments.len() + packs.len();
        if chosen < 2 || (!self.full && chosen < enough.div_ceil(2)) {
            return Ok(());
        }
        self.all_seen &= !self.full;
        self.move_segments(segments)?;
        self.move_packs(packs)
    }

    /// Read the segments in `chosen` and put them into the new pack.
    fn move_segments(&mut self, chosen: Vec<(u64, Entry)>) -> io::Result<()> {
        let reads = self.reads(chosen)?;
        let mut rest = &reads[..];
        while !rest.is_empty() {
            let (now, later) = rest.split_at(batch(rest.iter().map(|r| r.bytes)));
            let bucket = &self.v.bucket;
            let objects = at_once(now, |r| match r.range {
                Some((offset, len)) => bucket.get_range(&r.key, offset, len),
                None => bucket.get(&r.key),
            });
            for (r, raw) in now.iter().zip(objects) {
                let raw = raw?;
                if raw.is_none() {
                    let unused = |(no, e, _): &(u64, Entry, _)| never_stored(self.m, *no, e);
                    if !r.parts.iter().all(unused) {
                        self.missing(&r.key);
                    }
                    continue;
                }
                for (segno, e, at) in &r.parts {
                    self.stranded += at.map_or(0, |(_, len)| len);
                    let part = raw.as_ref().and_then(|raw| match *at {
                        Some((offset, len)) => raw.get(offset as usize..(offset + len) as usize),
                        None => Some(&raw[..]),
                    });
                    self.add(*segno, e, part);
                }
            }
            rest = later;
        }
        Ok(())
    }

    /// The requests for these segments. Those that touch each other in a pack
    /// are one, and a pack of which more than half is wanted is read whole.
    fn reads(&self, chosen: Vec<(u64, Entry)>) -> io::Result<Vec<Read>> {
        let mut reads = Vec::new();
        let mut packed: BTreeMap<u64, Vec<(u64, u64, u64, Entry)>> = BTreeMap::new();
        for (segno, e) in chosen {
            match e.at {
                Location::Own { .. } => reads.push(Read {
                    key: self.v.keys.location(segno, &e.at),
                    range: None,
                    bytes: segment_bytes(e.held as u64),
                    parts: vec![(segno, e, None)],
                }),
                Location::Pack {
                    no, offset, len, ..
                } => {
                    let parts = packed.entry(no).or_default();
                    parts.push((offset, len as u64, segno, e));
                }
            }
        }
        for (no, mut parts) in packed {
            parts.sort_by_key(|p| p.0);
            let wanted: u64 = parts.iter().map(|p| p.1).sum();
            let pack = self.m.table.get_pack(self.v.dev.as_ref(), no)?;
            let whole = pack.filter(|p| wanted * 2 > p.len).map(|p| p.len);
            let mut last: Option<Read> = None;
            for (offset, len, segno, e) in parts {
                let end = |r: &Read| r.range.map_or(0, |(from, len)| from + len);
                let joins =
                    |r: &Read| whole.is_some() || (end(r) == offset && r.bytes + len <= READ_BYTES);
                if !last.as_ref().is_some_and(joins) {
                    reads.extend(last.take());
                    let (from, bytes) = whole.map_or((offset, len), |len| (0, len));
                    last = Some(Read {
                        key: self.v.keys.location(segno, &e.at),
                        range: Some((from, bytes)),
                        bytes,
                        parts: Vec::new(),
                    });
                } else if let (Some(r), None) = (&mut last, whole) {
                    r.bytes += len;
                    r.range = r.range.map(|(from, old)| (from, old + len));
                }
                let r = last.as_mut().expect("set above");
                let from = r.range.map_or(0, |r| r.0);
                r.parts.push((segno, e, Some((offset - from, len))));
            }
            reads.extend(last);
        }
        Ok(reads)
    }

    /// Put all segments that these packs still have into the new one. Which ones
    /// they are, the table does not say; the index of a pack does.
    fn move_packs(&mut self, packs: Vec<(u64, PackEntry)>) -> io::Result<()> {
        let mut chosen = Vec::new();
        let mut rest = &packs[..];
        while !rest.is_empty() {
            let (now, later) = rest.split_at(batch(rest.iter().map(|(_, p)| first_read(p))));
            rest = later;
            let keys = &self.v.keys;
            let ends = at_once(now, |(_, p)| {
                let len = first_read(p);
                (self.v.bucket).get_range(&keys.pack(&p.name), p.len - len, len)
            });
            for ((no, p), end) in now.iter().zip(ends) {
                self.left.insert(*no);
                let key = self.v.keys.pack(&p.name);
                let end = match end {
                    Ok(Some(end)) => end,
                    Ok(None) => {
                        self.missing(&key);
                        continue;
                    }
                    // It is shorter than the table says. That is no outage.
                    Err(e)
                        if [ErrorKind::InvalidInput, ErrorKind::UnexpectedEof]
                            .contains(&e.kind()) =>
                    {
                        self.bad.push(format!("{key}: {e}"));
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                let parts = match segments_of_pack(&end, p.len, p.name.epoch as u64) {
                    Ok(parts) => self.still_there(*no, p, parts)?,
                    Err(e) => {
                        self.bad.push(format!("{key}: {e}"));
                        continue;
                    }
                };
                if first_read(p) < p.len {
                    chosen.extend(parts.into_iter().map(|(part, e)| (part.segno, e)));
                    continue;
                }
                for (part, e) in parts {
                    let at = part.offset as usize;
                    self.add(part.segno, &e, end.get(at..at + part.len as usize));
                }
            }
        }
        // Nothing stays in these packs, so nothing becomes garbage there.
        let stranded = self.stranded;
        self.move_segments(chosen)?;
        self.stranded = stranded;
        Ok(())
    }

    /// Those of `parts` that the table has in pack `no`.
    fn still_there(
        &self,
        no: u64,
        p: &PackEntry,
        parts: Vec<PackPart>,
    ) -> io::Result<Vec<(PackPart, Entry)>> {
        let table = &self.m.table;
        let mut found = Vec::new();
        for part in parts {
            let segno = part.segno;
            if self.taken.contains(&segno) || !table.can_move(segno) {
                continue;
            }
            let Some(e) = table.get(self.v.dev.as_ref(), segno)? else {
                continue;
            };
            // It may have been moved out before.
            let here = Location::Pack {
                no,
                name: p.name,
                offset: part.offset,
                len: part.len,
            };
            if e.at == here && !e.live.is_none() {
                found.push((part, e));
            }
        }
        Ok(found)
    }

    /// The object `key` is not there. What the table has in it stays as it is.
    fn missing(&mut self, key: &str) {
        let object = self.v.dev.object_name(key);
        self.bad.push(format!("{object} is missing"));
    }

    /// Append segment `segno` to the new pack, with its live blocks alone.
    /// `raw` is its old object.
    fn add(&mut self, segno: u64, e: &Entry, raw: Option<&[u8]>) {
        let epoch = match e.at {
            Location::Own { epoch } => epoch,
            Location::Pack { name, .. } => name.epoch,
        };
        let short = || io::Error::new(io::ErrorKind::InvalidData, "the object is too short");
        let found = raw.ok_or_else(short);
        let (payload, held) = match found.and_then(|raw| decode_held(raw, segno, epoch as u64)) {
            Ok(found) => found,
            Err(e) => return self.bad.push(format!("segment {segno:#x}: {e}")),
        };
        if !e.live.is_part_of(&held) {
            // Blocks at the end may have been freed before they were written.
            // They are in the table until they are released.
            let first = segno * self.m.segment_blocks as u64;
            let absent = e.live.blocks().filter(|&i| !held.has(i));
            if !absent
                .into_iter()
                .all(|i| is_deferred(self.m, first + i as u64))
            {
                let what = "the object lacks live blocks";
                self.bad.push(format!("segment {segno:#x}: {what}"));
            }
            return;
        }
        let present: Vec<u32> = e.live.blocks().map(|i| i as u32).collect();
        let high = present.last().map_or(0, |i| *i as usize + 1);
        let payload = &payload[..high * BLOCK_SIZE];
        let object = encode_sparse(segno, self.m.epoch, payload, &present);
        self.parts.push(Part {
            segno,
            old: e.at,
            holds: e.live,
            offset: self.out.len() as u64,
            len: object.len() as u32,
        });
        self.out.extend_from_slice(&object);
        self.taken.insert(segno);
    }
}
