//! The names of the forks of a snapshot. Each is a record in the tree of the
//! snapshots, in a slot that its hash gives. `docs/architecture.md`, "Branches of
//! a snapshot", says how they are found and removed, and `docs/storage-layout.md`
//! has the records.
//!
//! An entry is a name and what was asked for with it. Whether its volume exists
//! yet is not said here: the object store decides that.

use std::collections::{HashMap, HashSet};

use super::snapshots::{companion, damaged, snap_records, wrong, SNAPS_END};
use super::{
    check_snapshot_name, Ahead, Change, Fs, FsError, MadeBy, SnapInfo, SnapRecord, SnapStart,
    Wrong, SHORT,
};
use crate::btree::Step;
use crate::siphash::name_hash;
use crate::store::BlockCodec;
use crate::wanted::is_noting;
use crate::BLOCK_SIZE;

/// Keys with this bit, and without the one of the companion records, are
/// entries. Below it are the number of the snapshot and the slot.
pub const ENTRY_BIT: u64 = 1 << 62;
pub const SLOT_BITS: u32 = 23;

const SLOTS: u64 = 1 << SLOT_BITS;
/// Records that one step of a search reads.
const BATCH: usize = 8;

/// The key of slot `slot` of snapshot `snap`.
pub fn entry_key(snap: u64, slot: u64) -> u64 {
    ENTRY_BIT | snap << SLOT_BITS | slot
}

/// The snapshot of an entry, None if this is the key of something else.
fn snap_of(key: u64) -> Option<u64> {
    let entry = (ENTRY_BIT..ENTRY_BIT << 1).contains(&key);
    entry.then_some((key & !ENTRY_BIT) >> SLOT_BITS)
}

fn slot_of(key: u64) -> u64 {
    key & (SLOTS - 1)
}

// So many slots for this thread. A tree must keep what it was made with.
#[cfg(test)]
thread_local! {
    pub(super) static FEW_SLOTS: std::cell::Cell<u64> = const { std::cell::Cell::new(SLOTS) };
}

/// The slots of a snapshot, a power of two.
fn slots() -> u64 {
    #[cfg(test)]
    return FEW_SLOTS.get();
    #[cfg(not(test))]
    SLOTS
}

/// How the volume of a fork confirms writes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum ForkLevel {
    /// As its node does by default.
    #[default]
    NotSaid = 0,
    Local = 1,
    S3 = 2,
}

/// When a fork may be removed without being asked for, in minutes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ForkExpiry {
    #[default]
    Never,
    /// Since 1970.
    At(u32),
    /// Without use.
    Unused(u32),
}

/// Part of the limits of the tree of volumes that a fork may use on its own.
/// Nothing sets it yet, and it is kept as it is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Allowance {
    pub mib: u32,
    pub names: u32,
    /// The number of the last message that made it less.
    pub less: u32,
}

/// What [`Fs::fork_add`] is asked for. The uuid and the time come from the
/// caller, since a change may run several times.
#[derive(Clone, Copy, Debug, Default)]
pub struct NewFork<'a> {
    pub name: &'a [u8],
    /// Of its volume.
    pub uuid: [u8; 16],
    pub by: MadeBy,
    /// The user who asked for it with mkdir, otherwise 0.
    pub uid: u32,
    /// A hash of the call, by which it is known if it comes again. 0: none.
    pub call: u64,
    /// Seconds since 1970. 0: not said.
    pub made: u64,
    /// 0: the size of the parent.
    pub size_mib: u32,
    pub level: ForkLevel,
    pub expiry: ForkExpiry,
}

/// The entry of a fork: what its maker asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkEntry {
    pub name: Vec<u8>,
    pub uuid: [u8; 16],
    pub by: MadeBy,
    pub uid: u32,
    pub call: u64,
    pub made: u64,
    pub size_mib: u32,
    pub level: ForkLevel,
    pub expiry: ForkExpiry,
    pub allowance: Allowance,
}

/// What [`Fs::fork_add`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkMade {
    pub key: u64,
    pub uuid: [u8; 16],
    /// False: an earlier run of the same call made it.
    pub new: bool,
}

/// The size that a fork of this snapshot needs at least, in a parent of
/// `parent_blocks`: with less room nothing could ever be deleted from it.
pub fn least_fork_blocks(info: &SnapInfo, parent_blocks: u64) -> u64 {
    let inherited = info.nodes.iter().sum::<u64>() + info.data_blocks;
    inherited.saturating_add(SHORT).min(parent_blocks)
}

const VERSION: u8 = 1;
/// The entry that was here is gone, and a name behind it is found through here.
const MARKER: u8 = 1;
const BY_SHIFT: u8 = 1;
const LEVEL_SHIFT: u8 = 3;
/// The expiry is a time without use.
const UNUSED: u8 = 1 << 5;
const KNOWN_FLAGS: u8 = (1 << 6) - 1;
const NAME: std::ops::Range<usize> = 4..68;
const UUID: std::ops::Range<usize> = 68..84;
const MAX_MADE: u64 = (1 << 40) - 1;

fn marker() -> SnapRecord {
    let mut raw = [0; SnapRecord::SIZE];
    raw[..2].copy_from_slice(&[VERSION, MARKER]);
    SnapRecord::decode(&raw)
}

impl ForkEntry {
    /// May there be such an entry?
    fn of(new: &NewFork) -> Result<Self, FsError> {
        check_snapshot_name(new.name)?;
        let wrong = if new.uuid == [0; 16] {
            "a fork needs a uuid"
        } else if new.by == MadeBy::Schedule {
            "a schedule makes no forks"
        } else if new.uid != 0 && new.by != MadeBy::Mkdir {
            "only mkdir has a user"
        } else if new.made > MAX_MADE {
            "the time is too late"
        } else if matches!(new.expiry, ForkExpiry::At(0) | ForkExpiry::Unused(0)) {
            "a fork cannot expire after no time"
        } else {
            return Ok(ForkEntry {
                name: new.name.to_vec(),
                uuid: new.uuid,
                by: new.by,
                uid: new.uid,
                call: new.call,
                made: new.made,
                size_mib: new.size_mib,
                level: new.level,
                expiry: new.expiry,
                allowance: Allowance::default(),
            });
        };
        Err(FsError::Invalid(wrong.into()))
    }

    fn to_record(&self) -> SnapRecord {
        let (unused, expiry) = match self.expiry {
            ForkExpiry::Never => (0, 0),
            ForkExpiry::At(minutes) => (0, minutes),
            ForkExpiry::Unused(minutes) => (UNUSED, minutes),
        };
        let mut raw = [0; SnapRecord::SIZE];
        raw[0] = VERSION;
        raw[1] = (self.by as u8) << BY_SHIFT | (self.level as u8) << LEVEL_SHIFT | unused;
        raw[3] = self.name.len() as u8;
        raw[NAME][..self.name.len()].copy_from_slice(&self.name);
        raw[UUID].copy_from_slice(&self.uuid);
        raw[84..92].copy_from_slice(&self.call.to_le_bytes());
        raw[92..97].copy_from_slice(&self.made.to_le_bytes()[..5]);
        let Allowance { mib, names, less } = self.allowance;
        let numbers = [self.uid, self.size_mib, expiry, mib, names, less];
        for (out, n) in raw[97..121].chunks_exact_mut(4).zip(numbers) {
            out.copy_from_slice(&n.to_le_bytes());
        }
        SnapRecord::decode(&raw)
    }

    /// What is stored at `key`. None: a marker.
    fn from_record(key: u64, rec: &SnapRecord) -> Result<Option<Self>, FsError> {
        let (snap, slot) = (snap_of(key).expect("an entry"), slot_of(key));
        let mut raw = [0; SnapRecord::SIZE];
        rec.encode(&mut raw);
        let newer = |what: String| {
            let what = format!("snapshot {snap}: slot {slot} of its forks has {what}");
            Err(FsError::IncompatibleFeature(what))
        };
        let bad = |what| Err(damaged(snap, &format!("slot {slot} of its forks: {what}")));
        let flags = raw[1];
        if raw[0] != VERSION || raw[2] != 0 || flags & !KNOWN_FLAGS != 0 {
            let flags = u16::from_le_bytes([raw[1], raw[2]]);
            return newer(format!("version {}, flags {flags:#x}", raw[0]));
        }
        if flags & MARKER != 0 {
            return match *rec == marker() {
                true => Ok(None),
                false => bad("a free one with content"),
            };
        }
        let by = match MadeBy::from_stored(flags >> BY_SHIFT & 3) {
            Some(by) if by != MadeBy::Schedule => by,
            _ => return newer("an unknown maker".into()),
        };
        let level = match flags >> LEVEL_SHIFT & 3 {
            0 => ForkLevel::NotSaid,
            1 => ForkLevel::Local,
            2 => ForkLevel::S3,
            n => return newer(format!("the unknown level {n}")),
        };
        let u32_at = |o: usize| u32::from_le_bytes(raw[o..o + 4].try_into().unwrap());
        let expiry = match (u32_at(105), flags & UNUSED != 0) {
            (0, false) => ForkExpiry::Never,
            (0, true) => return bad("an expiry after no time"),
            (minutes, false) => ForkExpiry::At(minutes),
            (minutes, true) => ForkExpiry::Unused(minutes),
        };
        let len = raw[3] as usize;
        let name = &raw[NAME][..len.min(64)];
        let rest = raw[NAME][name.len()..].iter().chain(&raw[121..]);
        if len > 64 || check_snapshot_name(name).is_err() {
            return bad("its name");
        }
        if rest.into_iter().any(|&b| b != 0) {
            return bad("no zeros where they should be");
        }
        let mut made = [0; 8];
        made[..5].copy_from_slice(&raw[92..97]);
        let entry = ForkEntry {
            name: name.to_vec(),
            uuid: raw[UUID].try_into().unwrap(),
            by,
            uid: u32_at(97),
            call: u64::from_le_bytes(raw[84..92].try_into().unwrap()),
            made: u64::from_le_bytes(made),
            size_mib: u32_at(101),
            level,
            expiry,
            allowance: Allowance {
                mib: u32_at(109),
                names: u32_at(113),
                less: u32_at(117),
            },
        };
        if entry.uuid == [0; 16] {
            return bad("no uuid");
        }
        if entry.uid != 0 && by != MadeBy::Mkdir {
            return bad("a user, and mkdir did not make it");
        }
        Ok(Some(entry))
    }
}

/// What a search for a name finds.
enum Found {
    Here(u64, ForkEntry),
    /// The first marker on the way, and the empty slot at its end.
    Free {
        marker: Option<u64>,
        empty: u64,
    },
}

impl Fs {
    /// The slot where the search for `name` begins.
    fn first_slot(&self, snap: u64, name: &[u8]) -> u64 {
        name_hash(&self.sb.name_key, (1 << 63) + snap, name) & (slots() - 1)
    }

    /// Look for `name` from its slot on, up to the first empty one. Behind the
    /// last slot comes the first.
    fn find_fork(&self, snap: u64, name: &[u8]) -> Result<Found, FsError> {
        let (mut slot, mut marker) = (self.first_slot(snap, name), None);
        let last = entry_key(snap, slots() - 1);
        let mut seen = 0;
        while seen < slots() {
            let here = entry_key(snap, slot);
            let batch = self.snaps.first_in(&here, &last, BATCH)?;
            for (key, rec) in (here..).zip(&batch).take_while(|(k, r)| *k == r.0) {
                match ForkEntry::from_record(key, &rec.1)? {
                    Some(entry) if entry.name == name => return Ok(Found::Here(key, entry)),
                    Some(_) => {}
                    None => marker = marker.or(Some(key)),
                }
                if marker.is_some() && wrong(Wrong::FirstMarker) {
                    let empty = entry_key(snap, slot);
                    return Ok(Found::Free { marker, empty });
                }
                slot += 1;
                seen += 1;
            }
            match slot == slots() && !wrong(Wrong::NoWrap) {
                true => slot = 0,
                false if slot - slot_of(here) < BATCH as u64 => {
                    let empty = entry_key(snap, slot);
                    return Ok(Found::Free { marker, empty });
                }
                false => {}
            }
        }
        Err(damaged(snap, "no slot for its forks is empty"))
    }

    /// Enter the fork `new` of snapshot `snap`. Its volume is made later, at its
    /// first use, and there is no answer that says more than that there is a name.
    ///
    /// If there is an entry with this name, of the same maker and with the same
    /// hash of the call, which is not 0, it is the one that was asked for. That
    /// comes before every limit.
    pub fn fork_add(&mut self, snap: u64, new: &NewFork) -> Result<ForkMade, FsError> {
        let done = self.change(|fs| fs.do_fork_add(snap, new));
        self.keep_nodes(false);
        done
    }

    fn do_fork_add(&mut self, snap: u64, new: &NewFork) -> Result<ForkMade, FsError> {
        self.not_image()?;
        let entry = ForkEntry::of(new)?;
        let (rec, head) = (self.snap_record(snap), self.companion_of(snap));
        let found = match rec {
            Err(FsError::NotFound) => Err(FsError::NotFound),
            _ => self.find_fork(snap, new.name),
        };
        rec?;
        let (mut info, parts) = head?;
        let (marker, empty) = match found? {
            Found::Free { marker, empty } => (marker, empty),
            Found::Here(key, has) => {
                let same = (has.by, has.call) == (new.by, new.call) && new.call != 0;
                return match same {
                    true => Ok(ForkMade {
                        key,
                        uuid: has.uuid,
                        new: false,
                    }),
                    false => Err(FsError::AlreadyExists),
                };
            }
        };
        let size = (self.shared.lock().unwrap().space.bump()).map(|s| s.logical_size());
        let least = least_fork_blocks(&info, size.expect("an object volume"));
        let blocks = new.size_mib as u64 * ((1 << 20) / BLOCK_SIZE as u64);
        if new.size_mib != 0 && blocks < least {
            let what = format!("a fork of this snapshot needs at least {least} blocks");
            return Err(FsError::Invalid(format!("{what}, not {blocks}")));
        }
        // With more, a search would have to look at many slots.
        let used = info.forks as u64 + info.markers as u64;
        if marker.is_none() && used >= slots() / 4 {
            return Err(FsError::QuotaExceeded);
        }
        info.markers = info
            .markers
            .checked_sub(marker.is_some() as u32)
            .ok_or_else(|| damaged(snap, "it has more free slots than it says"))?;
        self.check_space(Change::ForkAdd)?;
        let (key, first) = (marker.unwrap_or(empty), companion(snap, 0));
        self.foresee_forks(vec![Step::Put(key), Step::Put(first)])?;
        self.snaps.insert(key, entry.to_record())?;
        if !wrong(Wrong::NotCounted) {
            info.forks += 1;
        }
        info.branches_change = self.next_change();
        self.snaps.replace(&first, info.to_first(parts))?;
        self.forks_total += 1;
        self.snapshots_changed();
        Ok(ForkMade {
            key,
            uuid: new.uuid,
            new: true,
        })
    }

    /// Take away the entry at `key`, if it is that of volume `uuid`. False: it is
    /// gone.
    ///
    /// This decides nothing. The caller has made sure in the object store that the
    /// volume never comes into being, or that it is gone (V4.6).
    ///
    /// It takes no space that could be missing (see `BumpSpace::alloc_beyond`).
    pub fn fork_remove(&mut self, key: u64, uuid: &[u8; 16]) -> Result<bool, FsError> {
        let done = self.change(|fs| fs.do_fork_remove(key, uuid));
        self.keep_nodes(false);
        done
    }

    fn do_fork_remove(&mut self, key: u64, uuid: &[u8; 16]) -> Result<bool, FsError> {
        self.not_image()?;
        let Some(snap) = snap_of(key) else {
            return Ok(false);
        };
        let slot = slot_of(key);
        let next = entry_key(snap, (slot + 1) % slots());
        let (here, next) = (self.fork_entry(key), self.snaps.get(&next));
        let head = self.companion_of(snap);
        if !here?.is_some_and(|entry| entry.uuid == *uuid) {
            return Ok(false);
        }
        let (mut info, parts) = head?;
        let (first, last) = (entry_key(snap, 0), entry_key(snap, slots() - 1));
        // A marker, or what goes.
        let (marker, ranges) = match next? {
            Some(_) if !wrong(Wrong::NoMarker) => (true, Vec::new()),
            _ => {
                // The markers directly before it lead nowhere any more.
                let mut from = slot;
                while !wrong(Wrong::MarkersStay) {
                    let before = (from + slots() - 1) % slots();
                    let found = self.snaps.get(&entry_key(snap, before))?;
                    if before == slot || found != Some(marker()) {
                        break;
                    }
                    from = before;
                    info.markers = info
                        .markers
                        .checked_sub(1)
                        .ok_or_else(|| damaged(snap, "it has more free slots than it says"))?;
                }
                let from = entry_key(snap, from);
                match from <= key {
                    true => (false, vec![(from, key)]),
                    false => (false, vec![(from, last), (first, key)]),
                }
            }
        };
        info.forks = info
            .forks
            .checked_sub(1)
            .ok_or_else(|| damaged(snap, "it has more forks than it says"))?;
        let removals = ranges.iter().map(|(lo, hi)| Step::RemoveRange(*lo, *hi));
        let mut steps: Vec<_> = removals.collect();
        steps.extend(marker.then_some(Step::Put(key)));
        steps.push(Step::Put(companion(snap, 0)));
        self.foresee_forks(steps)?;
        for (lo, hi) in ranges {
            self.snaps.remove_range(&lo, &hi, |_| ())?;
        }
        if marker {
            self.snaps.replace(&key, self::marker())?;
            info.markers += !wrong(Wrong::NotCounted) as u32;
        }
        info.branches_change = self.next_change();
        self.snaps
            .replace(&companion(snap, 0), info.to_first(parts))?;
        self.forks_total = self.forks_total.saturating_sub(1);
        self.snapshots_changed();
        Ok(true)
    }

    /// [`Fs::foresee`] for these steps, also for a caller that does not fetch
    /// ahead: an error must come before the first change.
    fn foresee_forks(&self, snaps: Vec<Step<u64, SnapRecord>>) -> Result<(), FsError> {
        let ahead = Ahead {
            snaps,
            ..Default::default()
        };
        if !is_noting() {
            self.read_steps(&ahead)?;
        }
        self.foresee(ahead)
    }

    /// The entry at `key`, None if there is none.
    pub fn fork_entry(&self, key: u64) -> Result<Option<ForkEntry>, FsError> {
        self.not_image()?;
        let found = match snap_of(key) {
            Some(_) => self.snaps.get(&key)?,
            None => None,
        };
        found.map_or(Ok(None), |rec| ForkEntry::from_record(key, &rec))
    }

    /// The fork of snapshot `snap` with this name, and its key.
    pub fn fork_named(&self, snap: u64, name: &[u8]) -> Result<Option<(u64, ForkEntry)>, FsError> {
        self.not_image()?;
        check_snapshot_name(name)?;
        let rec = self.snap_record(snap);
        if matches!(rec, Err(FsError::NotFound)) {
            return Err(FsError::NotFound);
        }
        let found = self.find_fork(snap, name);
        rec?;
        Ok(match found? {
            Found::Here(key, entry) => Some((key, entry)),
            Found::Free { .. } => None,
        })
    }

    /// The first `limit` forks of snapshot `snap` with keys above `after`, in the
    /// order of their keys. Fewer: there are no more.
    pub fn fork_page(
        &self,
        snap: u64,
        after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<(u64, ForkEntry)>, FsError> {
        self.not_image()?;
        self.snap_record(snap)?;
        let (first, last) = (entry_key(snap, 0), entry_key(snap, SLOTS - 1));
        let mut from = after.map_or(first, |key| key.saturating_add(1).max(first));
        let mut page = Vec::new();
        while page.len() < limit && from <= last {
            let want = limit - page.len();
            let found = self.snaps.first_in(&from, &last, want)?;
            for (key, rec) in &found {
                let entry = ForkEntry::from_record(*key, rec)?;
                page.extend(entry.map(|entry| (*key, entry)));
            }
            match found.last() {
                Some((key, _)) if found.len() == want => from = key + 1,
                _ => break,
            }
        }
        Ok(page)
    }

    /// The names of all snapshots of this volume, used or not.
    pub fn fork_count(&self) -> u64 {
        self.forks_total
    }

    /// What the volume `uuid`, which has its entry at `key`, starts from. None:
    /// it has none there.
    pub fn fork_start(
        &self,
        key: u64,
        uuid: &[u8; 16],
    ) -> Result<Option<(ForkEntry, SnapStart)>, FsError> {
        let entry = self.fork_entry(key);
        // Side by side, for a caller that fetches what is missing.
        let start = snap_of(key).map(|snap| self.snapshot_start(snap));
        match (entry?, start) {
            (Some(entry), Some(start)) if entry.uuid == *uuid => Ok(Some((entry, start?))),
            _ => Ok(None),
        }
    }

    /// The part of [`Fs::check`] for the entries. Returns how many records they
    /// are.
    pub(super) fn check_forks(&self) -> Result<usize, FsError> {
        let end = (ENTRY_BIT << 1) - 1;
        let records = self.snaps.range(&SNAPS_END, &end)?;
        let mut of_snap: HashMap<u64, Vec<(u64, Option<ForkEntry>)>> = HashMap::new();
        for (key, rec) in &records {
            let entry = ForkEntry::from_record(*key, rec)?;
            let snap = snap_of(*key).expect("in the range");
            of_snap
                .entry(snap)
                .or_default()
                .push((slot_of(*key), entry));
        }
        let (mut uuids, mut total) = (HashSet::new(), 0);
        for (snap, _) in snap_records(&self.snaps)? {
            let has = of_snap.remove(&snap).unwrap_or_default();
            let bad = |what: String| Err(FsError::Invalid(format!("snapshot {snap}: {what}")));
            let info = self.stored_info(snap)?;
            if info.closing && !has.is_empty() {
                return bad(format!("it is being deleted and has {} entries", has.len()));
            }
            let used: HashSet<u64> = has.iter().map(|(slot, _)| *slot).collect();
            let after = |slot: u64| (slot + 1) % slots();
            let (mut names, mut markers) = (HashSet::new(), 0);
            for (slot, entry) in &has {
                if *slot >= slots() {
                    return bad(format!("it has no slot {slot}"));
                }
                let Some(entry) = entry else {
                    markers += 1;
                    if !used.contains(&after(*slot)) {
                        return bad(format!("slot {slot} is free, and nothing is behind it"));
                    }
                    continue;
                };
                let name = String::from_utf8_lossy(&entry.name);
                if !names.insert(&entry.name) {
                    return bad(format!("it has two forks with the name {name:?}"));
                }
                if !uuids.insert(entry.uuid) {
                    return bad(format!("another fork has the uuid of {name:?}"));
                }
                let mut way = self.first_slot(snap, &entry.name);
                while way != *slot {
                    if !used.contains(&way) {
                        return bad(format!("nobody finds its fork {name:?} in slot {slot}"));
                    }
                    way = after(way);
                }
            }
            if (names.len(), markers) != (info.forks as usize, info.markers as usize) {
                return bad(format!(
                    "it has {} forks and {markers} free slots, and its record says {} and {}",
                    names.len(),
                    info.forks,
                    info.markers
                ));
            }
            total += names.len() as u64;
        }
        if let Some(snap) = of_snap.keys().min() {
            let what = format!("there are forks of snapshot {snap}, which does not exist");
            return Err(FsError::Invalid(what));
        }
        if total != self.forks_total {
            let what = format!("there are {total} forks, and not {}", self.forks_total);
            return Err(FsError::Invalid(what));
        }
        Ok(records.len())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::BTreeMap;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::sync::Arc;

    use super::super::snapshot_model::{random, volume, Store};
    use super::super::snapshots::WRONG;
    use super::super::tests::{fill, give_back, test_volume, with_key};
    use super::*;
    use crate::block::BlockDevice;
    use crate::siphash::Hashes;
    use crate::wanted::Wanted;

    /// A fork that an admin asks for. `n` is the number of its uuid and of the
    /// call.
    pub(in crate::engine) fn fork(name: &[u8], n: u64) -> NewFork<'_> {
        NewFork {
            name,
            uuid: (1 << 100 | n as u128).to_be_bytes(),
            by: MadeBy::Admin,
            call: n,
            made: 1_000,
            ..Default::default()
        }
    }

    /// Until this is dropped, a snapshot has so few slots in this thread, and
    /// maybe one of the rules is wrong.
    struct Few;

    impl Few {
        fn slots(n: u64, wrong: Option<Wrong>) -> Self {
            FEW_SLOTS.set(n);
            WRONG.set(wrong);
            Few
        }
    }

    impl Drop for Few {
        fn drop(&mut self) {
            FEW_SLOTS.set(SLOTS);
            WRONG.set(None);
        }
    }

    /// Of a volume, what a call that does nothing must not change.
    fn untouched(fs: &Fs) -> impl PartialEq {
        let snaps = fs.snaps.to_sorted_vec().unwrap();
        let now = (fs.change_counter(), fs.change_count(), fs.fork_count());
        (now, fs.free_block_count(), snaps)
    }

    /// The names of each snapshot, with their keys.
    type Names = BTreeMap<u64, BTreeMap<Vec<u8>, (u64, ForkEntry)>>;

    /// What a run came across.
    #[derive(Debug, Default, Clone, Copy)]
    struct Reached {
        /// Names that begin at the same slot.
        shared: usize,
        /// Those that are behind the last one.
        wrapped: usize,
        /// Free slots that were used again.
        reused: usize,
        /// Free slots that went with the last name.
        cleared: usize,
        /// Names that were refused, since there were too many.
        full: usize,
    }

    const FEW: u64 = 64;

    fn random_names(seed: u64, steps: usize, wrong: Option<Wrong>) -> Reached {
        let _few = Few::slots(FEW, wrong);
        let mut rnd = random(seed);
        let (store, fs) = volume();
        let mut fs = with_key(fs, seed as u8 + 1);
        let (mut now, mut reached, mut n) = (Names::new(), Reached::default(), 0);
        for _ in 0..3 {
            now.insert(fs.snapshot_create(b"s").unwrap(), BTreeMap::new());
        }
        fs.commit().unwrap();
        let mut stored = now.clone();
        for _ in 0..steps {
            n += 1;
            let snaps: Vec<u64> = now.keys().copied().collect();
            let snap = snaps[rnd(snaps.len())];
            let names = now.get_mut(&snap).unwrap();
            let before = fs.snapshot_info(snap).unwrap();
            let remove = |fs: &mut Fs, key, uuid: &[u8; 16]| {
                assert!(!fs.fork_remove(key, &[0xee; 16]).unwrap());
                assert!(fs.fork_remove(key, uuid).unwrap());
                assert!(!fs.fork_remove(key, uuid).unwrap());
            };
            match rnd(20) {
                0..=9 => {
                    let name = match rnd(2) {
                        0 => format!("fork-{}", rnd(30)).into_bytes(),
                        // One of those that begin at the last slots.
                        _ => {
                            let all = (30..).map(|i| format!("fork-{i}").into_bytes());
                            let end = |name: &Vec<u8>| fs.first_slot(snap, name) >= FEW - 3;
                            all.filter(end).nth(rnd(5)).unwrap()
                        }
                    };
                    let new = fork(&name, n);
                    let used = before.forks as u64 + before.markers as u64;
                    match (fs.fork_add(snap, &new), names.get(&name)) {
                        (Err(FsError::AlreadyExists), Some((key, has))) => {
                            let same = NewFork {
                                call: has.call,
                                ..new
                            };
                            let again = fs.fork_add(snap, &same).unwrap();
                            assert_eq!((again.key, again.uuid, again.new), (*key, has.uuid, false));
                        }
                        (Err(FsError::QuotaExceeded), None) => {
                            assert!(used >= FEW / 4);
                            reached.full += 1;
                        }
                        (Ok(made), None) => {
                            assert!(made.new && made.uuid == new.uuid);
                            let first = fs.first_slot(snap, &name);
                            let begin = |name: &Vec<u8>| fs.first_slot(snap, name) == first;
                            reached.shared += names.keys().any(begin) as usize;
                            reached.wrapped += (slot_of(made.key) < first) as usize;
                            let after = fs.snapshot_info(snap).unwrap();
                            assert!(after.branches_change > before.branches_change);
                            reached.reused += (after.markers < before.markers) as usize;
                            names.insert(name.clone(), (made.key, ForkEntry::of(&new).unwrap()));
                        }
                        other => panic!("{other:?}"),
                    }
                }
                10..=12 if !names.is_empty() => {
                    let name = names.keys().nth(rnd(names.len())).unwrap().clone();
                    let (key, has) = names.remove(&name).unwrap();
                    remove(&mut fs, key, &has.uuid);
                    let after = fs.snapshot_info(snap).unwrap();
                    assert!(after.branches_change > before.branches_change);
                }
                13 if rnd(4) == 0 => {
                    let mut all: Vec<_> = std::mem::take(names).into_values().collect();
                    while !all.is_empty() {
                        let (key, has) = all.swap_remove(rnd(all.len()));
                        let last = all.is_empty();
                        let free = fs.snapshot_info(snap).unwrap().markers as usize;
                        reached.cleared += if last { free } else { 0 };
                        remove(&mut fs, key, &has.uuid);
                    }
                    assert_eq!(fs.snapshot_info(snap).unwrap().markers, 0);
                }
                14 => {
                    fs = store.open();
                    now = stored.clone();
                }
                15 => match names.is_empty() {
                    false => {
                        let r = fs.snapshot_delete(snap);
                        assert!(matches!(r, Err(FsError::NotEmpty)), "{r:?}");
                    }
                    true => {
                        fs.snapshot_delete(snap).unwrap();
                        now.remove(&snap);
                        now.insert(fs.snapshot_create(b"s").unwrap(), BTreeMap::new());
                    }
                },
                16 | 17 => {
                    while fs.snapshot_work().unwrap() {
                        fs.commit().unwrap();
                    }
                    fs.commit().unwrap();
                    assert_eq!(store.last().0.snaps, store.snap_head_of_trees());
                    stored = now.clone();
                }
                _ => {
                    for i in 0..30 {
                        let name = format!("fork-{i}").into_bytes();
                        let found = fs.fork_named(snap, &name).unwrap();
                        assert_eq!(found.as_ref(), names.get(&name));
                    }
                    let want: BTreeMap<_, _> = names.values().cloned().collect();
                    let (limit, mut after, mut all) = (1 + rnd(5), None, Vec::new());
                    loop {
                        let page = fs.fork_page(snap, after, limit).unwrap();
                        assert!(page.len() <= limit);
                        all.extend(page.iter().cloned());
                        match page.last() {
                            Some((key, _)) if page.len() == limit => after = Some(*key),
                            _ => break,
                        }
                    }
                    assert!(all.iter().map(|(k, e)| (k, e)).eq(&want));
                }
            }
            fs.check().unwrap();
            let count: usize = now.values().map(BTreeMap::len).sum();
            assert_eq!(fs.fork_count(), count as u64);
            for (snap, names) in &now {
                assert_eq!(fs.snapshot_info(*snap).unwrap().forks, names.len() as u32);
                for (key, entry) in names.values() {
                    assert_eq!(fs.fork_entry(*key).unwrap().as_ref(), Some(entry));
                }
            }
        }
        // Nothing is left of them.
        for (snap, names) in &now {
            for (key, entry) in names.values() {
                assert!(fs.fork_remove(*key, &entry.uuid).unwrap());
            }
            fs.snapshot_delete(*snap).unwrap();
        }
        while fs.snapshot_work().unwrap() {
            fs.commit().unwrap();
        }
        fs.commit().unwrap();
        assert!(fs.snaps.is_empty());
        fs.check().unwrap();
        reached
    }

    #[test]
    fn random_names_against_a_map() {
        let mut all = Reached::default();
        for seed in 0..40 {
            let r = random_names(seed, 300, None);
            all.shared += r.shared;
            all.wrapped += r.wrapped;
            all.reused += r.reused;
            all.cleared += r.cleared;
            all.full += r.full;
        }
        println!("{all:?}");
        let Reached {
            shared,
            wrapped,
            reused,
            cleared,
            full,
        } = all;
        assert!([shared, wrapped, reused, cleared, full]
            .iter()
            .all(|n| *n > 10));
    }

    /// Otherwise the test above would say little.
    #[test]
    fn the_model_finds_a_wrong_rule() {
        for wrong in [
            Wrong::NoMarker,
            Wrong::MarkersStay,
            Wrong::FirstMarker,
            Wrong::NoWrap,
            Wrong::NotCounted,
        ] {
            let fails = |seed: &u64| {
                let run = || random_names(*seed, 100, Some(wrong));
                catch_unwind(AssertUnwindSafe(run)).is_err()
            };
            let found = (0..20).filter(fails).count();
            println!("{wrong:?}: found by {found} of 20 seeds");
            assert!(found > 0, "{wrong:?}");
        }
    }

    /// The names are behind the records of all snapshots, and no search for a
    /// snapshot finds one.
    #[test]
    fn who_looks_for_snapshots_finds_no_forks() {
        let (store, mut fs) = volume();
        let ids = [1, 2, 3].map(|_| fs.snapshot_create(b"s").unwrap());
        let mut keys = Vec::new();
        for (n, snap) in ids.iter().enumerate().take(2) {
            for i in 0..5 {
                let n = (n * 5 + i) as u64 + 1;
                let made = fs.fork_add(*snap, &fork(format!("{i}").as_bytes(), n));
                keys.push(made.unwrap().key);
            }
        }
        fs.commit().unwrap();
        let newest = |fs: &Fs| {
            let set = fs.shared.lock().unwrap().newest;
            assert_eq!(fs.newest_before(SNAPS_END).unwrap(), set);
            assert_eq!(fs.newest_before(SNAPS_END - 1).unwrap(), set);
            set.id
        };
        let all = |fs: &Fs| {
            let records = snap_records(&fs.snaps).unwrap();
            let listed = fs.snapshot_list().unwrap();
            let page = fs.snapshot_page(0, 100).unwrap();
            let forks: Vec<u32> = page.iter().map(|e| e.forks).collect();
            let listed: Vec<u64> = listed.into_iter().map(|s| s.0).collect();
            assert!(page.iter().map(|e| e.id).eq(listed.iter().copied()));
            (records.len(), listed, forks)
        };
        assert_eq!(all(&fs), (3, vec![1, 2, 3], vec![5, 5, 0]));
        for key in &keys {
            let found = [
                fs.snap_record(*key).map(drop),
                fs.snapshot_info(*key).map(drop),
                fs.snapshot_start(*key).map(drop),
                fs.snapshot_delete(*key),
                fs.snapshot_page(*key, 9)
                    .map(|page| assert!(page.is_empty())),
            ];
            for r in &found[..4] {
                assert!(matches!(r, Err(FsError::NotFound)), "{r:?}");
            }
            assert!(found[4].is_ok());
        }
        assert_eq!(newest(&fs), 3);
        fs.snapshot_delete(3).unwrap();
        assert_eq!(newest(&fs), 2);
        assert_eq!(all(&fs), (3, vec![1, 2], vec![5, 5]));
        fs.commit().unwrap();
        let fs = store.open();
        assert_eq!(newest(&fs), 2);
        assert_eq!((fs.fork_count(), all(&fs).1), (10, vec![1, 2]));
        fs.check().unwrap();
    }

    /// The last name takes all free slots with it, and then the snapshot can go.
    #[test]
    fn nothing_is_left_of_a_snapshot_with_forks() {
        let mut fs = test_volume(1000);
        let one = Hashes::only(Some(1));
        let id = fs.snapshot_create(b"s").unwrap();
        let names = [b"a", b"b", b"c", b"d"];
        let add = |fs: &mut Fs, i: usize| {
            let made = fs.fork_add(id, &fork(names[i], i as u64 + 1));
            made.unwrap()
        };
        let made = [0, 1, 2, 3].map(|i| add(&mut fs, i));
        assert!(made.windows(2).all(|m| m[0].key + 1 == m[1].key));
        let counts = |fs: &Fs| {
            let info = fs.snapshot_info(id).unwrap();
            (info.forks, info.markers, fs.fork_count())
        };
        for (i, want) in [(1, (3, 1, 3)), (0, (2, 2, 2)), (2, (1, 3, 1))] {
            assert!(fs.fork_remove(made[i].key, &made[i].uuid).unwrap());
            assert_eq!(counts(&fs), want);
            let refused = fs.snapshot_delete(id);
            assert!(matches!(refused, Err(FsError::NotEmpty)), "{refused:?}");
            fs.check().unwrap();
        }
        // The first one is used again, and nothing is behind the last one.
        assert_eq!(add(&mut fs, 1).key, made[0].key);
        assert_eq!(counts(&fs), (2, 2, 2));
        assert!(fs.fork_remove(made[3].key, &made[3].uuid).unwrap());
        assert_eq!(counts(&fs), (1, 0, 1));
        assert!(fs.fork_remove(made[0].key, &made[1].uuid).unwrap());
        assert_eq!(counts(&fs), (0, 0, 0));
        fs.snapshot_delete(id).unwrap();
        fs.commit().unwrap();
        while fs.snapshot_work().unwrap() {
            fs.commit().unwrap();
        }
        assert!(fs.snaps.is_empty());
        fs.check().unwrap();
        drop(one);
    }

    #[test]
    fn the_same_call_makes_one_fork() {
        let _few = Few::slots(FEW, None);
        let mut fs = test_volume(5000);
        let id = fs.snapshot_create(b"s").unwrap();
        let mkdir = NewFork {
            by: MadeBy::Mkdir,
            uid: 7,
            ..fork(b"a", 1)
        };
        let first = fs.fork_add(id, &mkdir).unwrap();
        assert!(first.new);
        let none = NewFork {
            call: 0,
            ..fork(b"none", 2)
        };
        fs.fork_add(id, &none).unwrap();
        for full in [false, true] {
            if full {
                let name = |n: u64| format!("more-{n}").into_bytes();
                for n in 3..=FEW / 4 {
                    fs.fork_add(id, &fork(&name(n), n)).unwrap();
                }
                let more = fs.fork_add(id, &fork(b"new", 99));
                assert!(matches!(more, Err(FsError::QuotaExceeded)), "{more:?}");
            }
            let before = untouched(&fs);
            let again = NewFork {
                uuid: [9; 16],
                made: 2_000,
                ..mkdir
            };
            let want = ForkMade {
                new: false,
                ..first
            };
            assert_eq!(fs.fork_add(id, &again).unwrap(), want);
            let (by, uid) = (MadeBy::Admin, 0);
            for other in [
                NewFork { call: 5, ..mkdir },
                NewFork { call: 0, ..mkdir },
                NewFork { by, uid, ..mkdir },
                none,
            ] {
                let r = fs.fork_add(id, &other);
                assert!(matches!(r, Err(FsError::AlreadyExists)), "{r:?}");
            }
            assert!(untouched(&fs) == before);
        }
        fs.check().unwrap();
    }

    #[test]
    fn what_cannot_be_forked() {
        let mut fs = test_volume(5000);
        let id = fs.snapshot_create(b"s").unwrap();
        let going = fs.snapshot_create(b"t").unwrap();
        fs.snapshot_delete(going).unwrap();
        fs.commit().unwrap();
        let before = untouched(&fs);
        for snap in [0, going, going + 1, 1 << 39, 1 << 62, u64::MAX] {
            let r = fs.fork_add(snap, &fork(b"f", 1));
            assert!(matches!(r, Err(FsError::NotFound)), "{snap}: {r:?}");
            for r in [
                fs.fork_named(snap, b"f").map(drop),
                fs.fork_page(snap, None, 9).map(drop),
            ] {
                assert!(matches!(r, Err(FsError::NotFound)), "{snap}: {r:?}");
            }
        }
        for name in [&b""[..], b".", b"..", b"a/b", b"a\0", &[b'x'; 65], b"\xff"] {
            let r = fs.fork_add(id, &fork(name, 1));
            assert!(matches!(r, Err(FsError::BadName)), "{name:?}: {r:?}");
        }
        let good = fork(b"f", 1);
        let (by, uid) = (MadeBy::Schedule, 1);
        let at = |expiry| NewFork { expiry, ..good };
        for bad in [
            NewFork { by, ..good },
            NewFork { uid, ..good },
            NewFork {
                uuid: [0; 16],
                ..good
            },
            NewFork {
                made: MAX_MADE + 1,
                ..good
            },
            at(ForkExpiry::At(0)),
            at(ForkExpiry::Unused(0)),
            // The snapshot has 3 nodes, and with what a deletion needs that is
            // more than 4 MiB.
            NewFork {
                size_mib: 4,
                ..good
            },
        ] {
            let r = fs.fork_add(id, &bad);
            assert!(matches!(r, Err(FsError::Invalid(_))), "{bad:?}: {r:?}");
        }
        assert!(untouched(&fs) == before);
        let size_mib = 5;
        fs.fork_add(id, &NewFork { size_mib, ..good }).unwrap();
        for key in [0, 1, entry_key(id, 0) | 1 << 63, 1 << 63, u64::MAX] {
            assert_eq!(fs.fork_entry(key).unwrap(), None);
            assert!(!fs.fork_remove(key, &good.uuid).unwrap());
            assert!(fs.fork_start(key, &good.uuid).unwrap().is_none());
        }
    }

    /// A small parent gives its own size, as with [`least_fork_blocks`].
    #[test]
    fn the_least_size_of_a_fork() {
        let mut fs = test_volume(700);
        let id = fs.snapshot_create(b"s").unwrap();
        let info = fs.snapshot_info(id).unwrap();
        assert_eq!(least_fork_blocks(&info, 1 << 30), 3 + SHORT);
        assert_eq!(least_fork_blocks(&info, 700), 700);
        let sized = |size_mib| NewFork {
            size_mib,
            ..fork(b"f", 1)
        };
        assert!(fs.fork_add(id, &sized(2)).is_err());
        fs.fork_add(id, &sized(3)).unwrap();
    }

    /// The largest value in every field.
    fn largest() -> ForkEntry {
        ForkEntry {
            name: vec![b'x'; 64],
            uuid: [0xff; 16],
            by: MadeBy::Mkdir,
            uid: u32::MAX,
            call: u64::MAX,
            made: MAX_MADE,
            size_mib: u32::MAX,
            level: ForkLevel::S3,
            expiry: ForkExpiry::Unused(u32::MAX),
            allowance: Allowance {
                mib: u32::MAX,
                names: u32::MAX,
                less: u32::MAX,
            },
        }
    }

    fn with(rec: &SnapRecord, at: usize, byte: u8) -> SnapRecord {
        let mut raw = [0; SnapRecord::SIZE];
        rec.encode(&mut raw);
        raw[at] = byte;
        SnapRecord::decode(&raw)
    }

    #[test]
    fn entries_round_trip() {
        let key = entry_key(5, 6);
        let read = |rec: &SnapRecord| ForkEntry::from_record(key, rec);
        let least = ForkEntry::of(&fork(b"a", 1)).unwrap();
        let numbered = ForkEntry {
            name: b"name".to_vec(),
            uuid: std::array::from_fn(|i| i as u8),
            uid: 1,
            call: 2,
            made: 3,
            size_mib: 4,
            expiry: ForkExpiry::At(5),
            level: ForkLevel::Local,
            allowance: Allowance {
                mib: 6,
                names: 7,
                less: 8,
            },
            ..largest()
        };
        for entry in [least, numbered.clone(), largest()] {
            assert_eq!(read(&entry.to_record()).unwrap(), Some(entry));
        }
        assert_eq!(read(&marker()).unwrap(), None);
        // The places do not move: they are in docs/storage-layout.md.
        let mut raw = [0; SnapRecord::SIZE];
        numbered.to_record().encode(&mut raw);
        let mut want = [0; 124];
        want[..8].copy_from_slice(&[1, 3 << 1 | 1 << 3, 0, 4, b'n', b'a', b'm', b'e']);
        want[68..84].copy_from_slice(&numbered.uuid);
        for (at, n) in [
            (84, 2),
            (92, 3),
            (97, 1),
            (101, 4),
            (105, 5),
            (109, 6),
            (113, 7),
            (117, 8),
        ] {
            want[at] = n;
        }
        assert_eq!(raw, want);
    }

    #[test]
    fn other_entries_are_refused() {
        let read = |rec: &SnapRecord| ForkEntry::from_record(entry_key(5, 6), rec).unwrap_err();
        let good = ForkEntry {
            name: b"name".to_vec(),
            ..largest()
        };
        let rec = good.to_record();
        // Something newer: a version, a flag, a maker, a level.
        let newer = [(0, 0), (0, 2), (0, 255), (1, 1 << 6), (1, 1 << 7), (2, 1)];
        let newer = newer.iter().chain(&[(2, 0x80), (1, 1 << 1), (1, 3 << 3)]);
        for (at, byte) in newer {
            for rec in [&rec, &marker()] {
                if *rec == marker() && [1 << 1, 3 << 3].contains(byte) {
                    continue; // no marker any more, and the name is none
                }
                let e = read(&with(rec, *at, *byte));
                assert!(matches!(e, FsError::IncompatibleFeature(_)), "{at}: {e:?}");
            }
        }
        let mut bad = vec![
            // A length of 0, one that is too long, and one that is too short.
            with(&rec, 3, 0),
            with(&rec, 3, 65),
            with(&rec, 3, 3),
            with(&rec, 4, b'/'),
            // A user, and an admin made it.
            with(&rec, 1, 2 << 1),
            // An expiry without use, after no time.
            ForkEntry {
                expiry: ForkExpiry::Unused(0),
                ..good.clone()
            }
            .to_record(),
            ForkEntry {
                uuid: [0; 16],
                ..good.clone()
            }
            .to_record(),
        ];
        // The places that are not used.
        bad.extend((8..68).chain(121..124).map(|at| with(&rec, at, 1)));
        // A free slot that has something.
        bad.extend((3..124).map(|at| with(&marker(), at, 1)));
        bad.push(with(&marker(), 1, MARKER | 2 << 1));
        for (i, rec) in bad.iter().enumerate() {
            let e = read(rec);
            assert!(matches!(e, FsError::Corrupt(_)), "{i}: {e:?}");
        }
    }

    /// Without space a name changes nothing, and one can always be taken away.
    #[test]
    fn a_full_volume() {
        let mut fs = test_volume(10_000);
        for i in 0..200 {
            fs.snapshot_create(format!("s{i}").as_bytes()).unwrap();
            if i % 50 == 0 {
                fs.commit().unwrap(); // for more numbers
            }
        }
        let id = 100;
        let mut made = Vec::new();
        for n in 1..=100u64 {
            let name = format!("f{n}");
            made.push(fs.fork_add(id, &fork(name.as_bytes(), n)).unwrap());
        }
        fs.commit().unwrap();
        let mut refused = 0;
        let used = loop {
            let taken = fill(&fs, refused);
            let before = untouched(&fs);
            let r = fs.fork_add(id, &fork(b"new", 1000));
            let free = fs.free_block_count();
            if r.is_ok() {
                give_back(&fs, taken);
                break refused - free;
            }
            assert!(matches!(r, Err(FsError::NoSpace)), "{refused}: {r:?}");
            assert!(fs.failed.is_none() && untouched(&fs) == before);
            give_back(&fs, taken);
            refused += 1;
        };
        let h = fs.heights().unwrap();
        assert!(refused > 10 && used <= Change::ForkAdd.blocks(h), "{used}");
        // Each of them, with a commit now and then, which also finds no space.
        fs.commit().unwrap();
        let taken = fill(&fs, 0);
        for (i, made) in made.iter().enumerate() {
            assert!(fs.fork_remove(made.key, &made.uuid).unwrap());
            if i % 10 == 0 {
                fs.commit().unwrap();
            }
        }
        give_back(&fs, taken);
        assert_eq!(fs.fork_count(), 1);
        fs.commit().unwrap();
    }

    /// Each kind of damage that would hide a name, or keep a snapshot for ever.
    #[test]
    fn a_check_finds_damaged_names() {
        let _few = Few::slots(FEW, None);
        let _one = Hashes::only(Some(1));
        // Three names one behind another, and the second one is gone.
        let build = || {
            let mut fs = test_volume(5000);
            let id = fs.snapshot_create(b"s").unwrap();
            let other = fs.snapshot_create(b"t").unwrap();
            let made = [b"a", b"b", b"c"].map(|name| {
                let n = name[0] as u64;
                fs.fork_add(id, &fork(name, n)).unwrap()
            });
            fs.fork_add(other, &fork(b"a", 1)).unwrap();
            fs.fork_remove(made[1].key, &made[1].uuid).unwrap();
            fs.check().unwrap();
            (fs, made.map(|m| m.key))
        };
        let entry = |name: &[u8], n| ForkEntry::of(&fork(name, n)).unwrap().to_record();
        let count = |fs: &mut Fs, change: &dyn Fn(&mut SnapInfo)| {
            let (mut info, parts) = fs.companion_of(1).unwrap();
            change(&mut info);
            fs.snaps
                .insert(companion(1, 0), info.to_first(parts))
                .unwrap();
        };
        type Damage<'a> = &'a dyn Fn(&mut Fs, [u64; 3]);
        let cases: [(&str, Damage); 13] = [
            ("slot 64", &|fs, _| {
                fs.snaps.insert(entry_key(1, 64), entry(b"x", 50)).unwrap();
            }),
            ("of snapshot 9", &|fs, _| {
                fs.snaps.insert(entry_key(9, 1), entry(b"x", 50)).unwrap();
            }),
            ("two forks with the name", &|fs, [_, b, _]| {
                fs.snaps.insert(b, entry(b"a", 50)).unwrap();
            }),
            ("has the uuid of", &|fs, [_, b, _]| {
                fs.snaps.insert(b, entry(b"x", b'a' as u64)).unwrap();
            }),
            // Also if it is in another snapshot.
            ("has the uuid of", &|fs, [a, ..]| {
                fs.snaps.insert(a, entry(b"a", 1)).unwrap();
            }),
            ("nobody finds", &|fs, [_, b, _]| {
                fs.snaps.remove(&b).unwrap();
            }),
            ("nothing is behind", &|fs, [.., c]| {
                fs.snaps.insert(c, marker()).unwrap();
            }),
            ("and its record says 3 and 1", &|fs, _| {
                count(fs, &|i| i.forks = 3)
            }),
            ("and its record says 1 and 1", &|fs, _| {
                count(fs, &|i| i.forks = 1)
            }),
            ("and its record says 2 and 0", &|fs, _| {
                count(fs, &|i| i.markers = 0)
            }),
            ("and its record says 2 and 2", &|fs, _| {
                count(fs, &|i| i.markers = 2)
            }),
            ("there are 3 forks, and not 4", &|fs, _| fs.forks_total = 4),
            ("slot 1 of its forks: no zeros", &|fs, [a, ..]| {
                let rec = fs.snaps.get(&a).unwrap().unwrap();
                fs.snaps.insert(a, with(&rec, 121, 1)).unwrap();
            }),
        ];
        for (want, damage) in cases {
            let (mut fs, keys) = build();
            damage(&mut fs, keys);
            let e = fs.check().unwrap_err().to_string();
            assert!(e.contains(want), "{want}: {e}");
        }
        // One of a snapshot that is being deleted.
        let (mut fs, _) = build();
        let id = fs.snapshot_create(b"u").unwrap();
        fs.snapshot_delete(id).unwrap();
        fs.check().unwrap();
        fs.snaps.insert(entry_key(id, 1), entry(b"x", 50)).unwrap();
        let e = fs.check().unwrap_err().to_string();
        assert!(e.contains("being deleted and has 1 entries"), "{e}");
    }

    /// A snapshot whose slots are all taken is damage, and no endless search.
    #[test]
    fn a_search_ends() {
        let _few = Few::slots(8, None);
        let mut fs = test_volume(5000);
        let id = fs.snapshot_create(b"s").unwrap();
        for slot in 0..8 {
            fs.snaps.insert(entry_key(id, slot), marker()).unwrap();
        }
        for r in [
            fs.fork_named(id, b"a").map(drop),
            fs.fork_add(id, &fork(b"a", 1)).map(drop),
        ] {
            assert!(matches!(r, Err(FsError::Corrupt(_))), "{r:?}");
        }
    }

    /// Counts the blocks that are read.
    struct Counted(Arc<Store>, AtomicUsize);

    impl BlockDevice for Counted {
        fn block_count(&self) -> u64 {
            self.0.block_count()
        }
        fn read_block(&self, n: u64, buf: &mut crate::Block) -> std::io::Result<()> {
            self.1.fetch_add(1, Relaxed);
            self.0.read_block(n, buf)
        }
        fn write_block(&self, n: u64, buf: &crate::Block) -> std::io::Result<()> {
            self.0.write_block(n, buf)
        }
        fn sync(&self) -> std::io::Result<()> {
            self.0.sync()
        }
        fn read_cached(
            &self,
            n: u64,
            _: &mut [u8],
            missing: &mut Vec<std::ops::Range<u64>>,
        ) -> std::io::Result<()> {
            missing.push(n..n + 1);
            Ok(())
        }
    }

    /// How often the search for one of so many names waits for the store, if
    /// nothing is in memory, and how many nodes it reads.
    fn reads_of_a_search(names: u64) -> (usize, usize) {
        let (store, mut fs) = volume();
        let id = fs.snapshot_create(b"s").unwrap();
        for n in 1..=names {
            let name = format!("fork-{n}");
            fs.fork_add(id, &fork(name.as_bytes(), n)).unwrap();
            if n % 10_000 == 0 {
                fs.commit().unwrap();
            }
        }
        fs.commit().unwrap();
        drop(fs);
        let dev = Arc::new(Counted(store.clone(), AtomicUsize::new(0)));
        let mut most = (0, 0);
        for i in 0..20 {
            let fs = Fs::open_volume(dev.clone(), None, &store.state()).unwrap();
            assert_eq!(fs.fork_count(), names);
            dev.1.store(0, Relaxed);
            // Some are not there.
            let n = i * names / 10 + 1;
            let name = format!("fork-{n}");
            let (mut wanted, mut rounds) = (Wanted::default(), 0);
            let found = loop {
                let found = wanted.without_store(|| fs.fork_named(id, name.as_bytes()));
                if wanted.is_empty() {
                    break found.unwrap();
                }
                wanted.fetch().unwrap();
                rounds += 1;
            };
            assert_eq!(found.is_some(), n <= names);
            most = (most.0.max(rounds), most.1.max(dev.1.load(Relaxed)));
        }
        println!("{names} names: at most {} rounds, {} nodes", most.0, most.1);
        most
    }

    /// Two more levels of the tree, and the path to the record of the snapshot
    /// beside the one to the name.
    fn few_reads(few: u64, many: u64) {
        let (few, many) = (reads_of_a_search(few), reads_of_a_search(many));
        assert!(few.0 <= 4 && many.0 <= few.0 + 2, "{few:?} and {many:?}");
        assert!(many.1 <= 3 * many.0, "{many:?}");
    }

    #[test]
    fn a_search_reads_few_nodes() {
        few_reads(1_000, 50_000);
    }

    #[test]
    #[ignore = "nightly"]
    fn a_search_reads_few_nodes_nightly() {
        few_reads(1_000, 2_000_000);
    }
}
