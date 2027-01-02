//! Reading a log after a start: where it ends, whether something is missing,
//! and where the records are that may still be needed.
//!
//! **The end.** A frame is valid if its checksum is right and it says that it
//! belongs to this log and exactly here. Normally only one frame can be
//! invalid, the one that was being written, and nothing of it was confirmed. It is accepted as the
//! end of the log only if nothing contradicts that:
//!
//! - No valid frame follows in the segment. The writer never writes behind a
//!   torn frame or a failed sync.
//! - Each segment begins with a frame that says where the one before it ended,
//!   back to the oldest segment that the newest frame calls needed.
//! - The frame that the last beat of the session names is there, with its
//!   checksum, and the end is not before the one that a clean close has noted.
//!
//! So every change to a frame with a valid one behind it is found, and so is a
//! file that is missing, was cut, or was replaced by an earlier copy of itself.
//! What is left is a disk that loses the last frames after it has synced them, in
//! the seconds since the last beat.
//!
//! **From the cache.** After a failed sync the system may show a frame that the
//! disk does not have. `O_DIRECT` reads the disk. macOS has no such promise, so a
//! frame that was never confirmed may be taken for a good one there. That is
//! harmless: its records are the next changes of their volumes, and they are
//! stored in the bucket before the log confirms anything new. If the frame is
//! gone at the next start, the segment behind it names an end that is not there,
//! and the log counts as damaged: a false alarm, not a silent loss.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io;
use std::sync::{Arc, Condvar, Mutex};

use super::disk::{random_id, AlignedBuf};
use super::frame::{self, Frame, Ids, ALIGN, UNKNOWN};
use super::state::{Pin, Span, State, Stop, Volume};
use super::writer::{renew, Writer};
use super::{segment_name, segment_of, write_ids, wrong, Core, Disk, DiskFile, LastBeat, LogDir};
use super::{
    LogId, LogNotify, LogStatus, OpenError, Place, ReadError, Sizes, VolumeId, Wrong, ID_NEW, SPARE,
};
use crate::lab::{off, Rule};

/// What a log holds after a start.
#[derive(Debug)]
pub struct Recovered {
    pub verdict: Verdict,
    /// Volumes with records that no note covers, in the order of their IDs.
    pub volumes: Vec<Found>,
}

/// Whether the log has everything that it has confirmed. Only `Whole` says so.
/// With any other verdict it has a new ID, and each volume whose mark names
/// another one may have lost changes, also if its records look complete. So
/// always compare the marks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// The log is empty or was closed cleanly, and no beat names it. Mostly it
    /// was made just now, or nobody needs anything of it. But it can also be a copy
    /// from such a moment, and what was confirmed after that is gone.
    New,
    Whole,
    /// Something is missing or was changed at `place`.
    Damaged {
        place: Place,
        why: String,
    },
    /// The log ends at `ends`, but the last beat was at `expected`, or there is
    /// no last beat to compare with.
    OldCopy {
        ends: Place,
        expected: Option<Place>,
    },
}

impl std::fmt::Display for Verdict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = |p: &Place| format!("{} in segment {}", p.pos, p.segno);
        match self {
            Verdict::New => write!(f, "it is new"),
            Verdict::Whole => write!(f, "nothing is missing"),
            Verdict::Damaged { place, why } => write!(f, "damaged at {}: {why}", text(place)),
            Verdict::OldCopy { ends, expected } => {
                write!(f, "it ends at {}", text(ends))?;
                match expected {
                    Some(p) => write!(f, " and lacks what was synced up to {}", text(p)),
                    None => write!(f, ", and nothing says that this is the end"),
                }
            }
        }
    }
}

/// Records of one volume from one epoch. There may be gaps between the first
/// and the last one: [`LocalLog::read`](super::LocalLog::read) stops there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    pub volume: VolumeId,
    /// The ID that the log had when the records were written.
    pub log: LogId,
    pub epoch: u64,
    pub first_seq: u64,
    pub last_seq: u64,
    pub bytes: u64,
}

/// A part of a segment in memory that moves forward with the reader.
struct Window<'a> {
    file: &'a dyn DiskFile,
    /// Length of the file, at most of a segment.
    len: u64,
    buf: &'a mut AlignedBuf,
    start: u64,
    filled: usize,
    /// First place that could not be read. It counts as zeros.
    unreadable: Option<u64>,
}

impl Window<'_> {
    /// The bytes from `pos` on, `n` of them or up to the end of the file. Both
    /// are multiples of 4 KiB, and `n` is at most half of the buffer.
    fn get(&mut self, pos: u64, n: usize) -> &mut [u8] {
        let n = n.min((self.len - pos) as usize);
        let end = self.start + self.filled as u64;
        if pos < self.start || pos + n as u64 > end {
            let kept = if (self.start..end).contains(&pos) {
                let from = (pos - self.start) as usize;
                self.buf.copy_within(from..self.filled, 0);
                self.filled - from
            } else {
                0
            };
            self.start = pos;
            let want = (self.buf.len() - kept).min((self.len - pos) as usize - kept);
            self.read(pos + kept as u64, kept, want);
            self.filled = kept + want;
        }
        let from = (pos - self.start) as usize;
        &mut self.buf[from..from + n]
    }

    fn read(&mut self, pos: u64, at: usize, want: usize) {
        // The last piece may end with the file, inside a block.
        let space = want.next_multiple_of(ALIGN);
        let to = &mut self.buf[at..at + space];
        if self.file.read_past_cache(pos, to).is_ok_and(|n| n >= want) {
            return;
        }
        // Save what can be read around a bad place.
        for (i, block) in to.chunks_mut(ALIGN).enumerate() {
            let need = ALIGN.min(want - i * ALIGN);
            let here = pos + (i * ALIGN) as u64;
            if !self
                .file
                .read_past_cache(here, block)
                .is_ok_and(|n| n >= need)
            {
                block.fill(0);
                self.unreadable.get_or_insert(here);
            }
        }
    }
}

#[derive(Default)]
struct Scanned {
    /// The last valid frame, also one behind a hole, and where it ends.
    last: Option<frame::Head>,
    end: Place,
    /// The checksum of that frame.
    crc: u32,
    /// What the frame at the start of the segment says of the one before it.
    prev: Option<Place>,
    /// An invalid place with a valid frame behind it.
    hole: Option<Place>,
    /// The frame at the start is valid, but of another segment.
    moved: Option<u64>,
    unreadable: Option<Place>,
}

/// Reads the segment `segno` and shows each valid frame with its place.
fn scan(
    file: &dyn DiskFile,
    buf: &mut AlignedBuf,
    sizes: &Sizes,
    segno: u64,
    ids: &[LogId],
    each: &mut dyn FnMut(u32, u32, &Frame),
) -> io::Result<Scanned> {
    let len = file.len()?.min(u64::from(sizes.segment));
    let mut window = Window {
        file,
        len,
        buf,
        start: 0,
        filled: 0,
        unreadable: None,
    };
    let mut found = Scanned::default();
    let mut invalid = None;
    let mut pos = 0;
    while pos < len {
        let here = Place {
            segno,
            pos: pos as u32,
        };
        let size = frame::length(window.get(pos, ALIGN), ids, sizes.frame);
        let valid = size.and_then(|n| {
            let frame = frame::decode(window.get(pos, frame::padded(n)), n)?;
            if pos == 0 && frame.head.at.segno != segno {
                found.moved = Some(frame.head.at.segno);
            }
            let right = frame.head.at == here && (pos == 0 || frame.head.prev == here);
            right.then_some((frame, frame::padded(n)))
        });
        let Some((frame, size)) = valid else {
            invalid.get_or_insert(here);
            if wrong(Wrong::NoSearch) {
                break;
            }
            pos += ALIGN as u64;
            continue;
        };
        each(here.pos, here.pos + size as u32, &frame);
        found.hole = found.hole.or(invalid);
        if pos == 0 {
            found.prev = Some(frame.head.prev);
        }
        (found.last, found.crc) = (Some(frame.head), frame.crc);
        pos += size as u64;
        found.end = Place {
            segno,
            pos: pos as u32,
        };
    }
    found.unreadable = window.unreadable.map(|pos| Place {
        segno,
        pos: pos as u32,
    });
    Ok(found)
}

/// What is known of one volume while the log is read.
#[derive(Default)]
struct Indexed {
    spans: Vec<Span>,
    covered: (u64, u64),
}

pub(super) fn recover(
    dir: LogDir,
    last: Option<LastBeat>,
    notify: Arc<dyn LogNotify>,
) -> Result<(Writer, Recovered), OpenError> {
    let LogDir {
        disk,
        mut ids,
        fresh,
        sizes,
        ..
    } = dir;
    super::remove_if_there(&*disk, SPARE)?;
    super::remove_if_there(&*disk, ID_NEW)?;
    let files = open_segments(&*disk)?;
    // After a crash of the process alone, the end of the log may be in memory
    // only. Nothing may rest on it before it is on the disk.
    for file in files.values() {
        file.sync()?;
    }
    disk.sync_dir()?;

    let mut buf = AlignedBuf::new(2 * frame::padded(sizes.frame));
    let known = known_ids(&ids, &files, &mut buf, &sizes)?;

    // The newest frame says which segments are needed.
    let (mut oldest, mut end, mut crc) = (0, Place::default(), 0);
    for (segno, file) in files.iter().rev() {
        let s = scan(&**file, &mut buf, &sizes, *segno, &known, &mut |_, _, _| {})?;
        if let Some(head) = s.last {
            (oldest, end, crc) = (head.oldest.min(*segno), s.end, s.crc);
            break;
        }
    }

    // The frame that the last beat names, in a segment that may be free by now.
    let expected = last.filter(|beat| beat.log == ids.ids[0]);
    let mut is_there = false;
    let mut look_for = |segno: u64, end: u32, frame: &Frame| {
        is_there |= expected.is_some_and(|beat| {
            let right = frame.head.log == beat.log && frame.crc == beat.crc;
            beat.synced == Place { segno, pos: end } && (right || wrong(Wrong::NoChecksum))
        });
    };

    let mut damage: Option<(Place, String)> = None;
    let mut index: HashMap<VolumeId, Indexed> = HashMap::new();
    let (mut used, mut free) = (BTreeSet::new(), VecDeque::new());
    let mut before: Option<Place> = None;
    for (segno, file) in &files {
        if *segno < oldest {
            free.push_back(*segno);
            if expected.is_some_and(|beat| beat.synced.segno == *segno) {
                let mut each = |_, end, frame: &Frame| look_for(*segno, end, frame);
                scan(&**file, &mut buf, &sizes, *segno, &known, &mut each)?;
            }
            continue;
        }
        let mut each = |pos, end, frame: &Frame| {
            look_for(*segno, end, frame);
            add(&mut index, *segno, pos, frame, &known);
        };
        let s = scan(&**file, &mut buf, &sizes, *segno, &known, &mut each)?;
        let start = Place {
            segno: *segno,
            pos: 0,
        };
        let mut wrong_at = |place: Place, why: String| {
            damage.get_or_insert((place, why));
        };
        if let Some(place) = s.unreadable {
            wrong_at(place, "the disk cannot read it".into());
        }
        if file.len()? != u64::from(sizes.segment) {
            wrong_at(start, "the segment does not have its full length".into());
        }
        if let Some(other) = s.moved.filter(|other| *other >= oldest) {
            wrong_at(start, format!("the file has segment {other}"));
        }
        if let Some(place) = s.hole {
            wrong_at(place, "invalid, but frames follow".into());
        }
        if s.last.is_none() {
            // Made for a first frame that was never finished.
            free.push_back(*segno);
            continue;
        }
        match before {
            None if *segno != oldest => wrong_at(
                Place {
                    segno: oldest,
                    pos: 0,
                },
                "the segment is missing".into(),
            ),
            Some(place) if s.prev.is_some_and(|prev| prev != place) => {
                wrong_at(place, "the next segment says that the log goes on".into())
            }
            _ => {}
        }
        before = Some(s.end);
        used.insert(*segno);
    }

    let expected = expected.map(|beat| beat.synced);
    let clean = ids.closed == Some(end);
    let verdict = if let Some((place, why)) = damage {
        Verdict::Damaged { place, why }
    } else if ids.ids.len() > 1 {
        let why = "an earlier start has found damage, and not all volumes were done".into();
        Verdict::Damaged { place: end, why }
    } else if ids.closed.is_some() && !clean {
        Verdict::Damaged {
            place: end,
            why: "the file `id` is older than the log".into(),
        }
    } else if expected.is_some() && !is_there {
        Verdict::OldCopy {
            ends: end,
            expected,
        }
    } else if expected.is_some() {
        Verdict::Whole
    } else if clean {
        // Nobody needs anything of it, or it is a copy from a time when that was
        // so. In the second case the marks of the volumes show it: they have
        // another ID than the log will have.
        Verdict::New
    } else {
        Verdict::OldCopy {
            ends: end,
            expected: None,
        }
    };
    if clean {
        index.clear();
    }

    let last_segno = files
        .keys()
        .next_back()
        .copied()
        .unwrap_or(0)
        .max(end.segno);
    let mut earlier = 0;
    let verdict = match off(Rule::NewId) {
        true if verdict != Verdict::New => Verdict::Whole,
        _ => verdict,
    };
    match verdict {
        Verdict::Whole => {}
        Verdict::New => {
            if !fresh {
                // No mark has an ID with which nothing was written. If one has it
                // all the same, this is a copy from before the first record, and
                // the log that confirmed something is somewhere else.
                let unused = ids.closed == Some(Place::default());
                let old = std::mem::replace(
                    &mut ids,
                    Ids {
                        closed: Some(Place::default()),
                        ids: vec![random_id()?],
                        past: Vec::new(),
                    },
                );
                ids.past = old.past;
                if !unused {
                    ids.retire(&old.ids);
                }
                write_ids(&*disk, &ids)?;
                free.extend(std::mem::take(&mut used));
                (end, oldest) = (Place::default(), 0);
            }
        }
        Verdict::Damaged { .. } | Verdict::OldCopy { .. } => {
            if !renew(&mut ids, random_id()?) {
                return Err(OpenError::TooOftenDamaged);
            }
            ids.closed = None;
            // Before anything is written with the new ID, and before anybody hears
            // of it: from now on each start knows that something may be missing.
            write_ids(&*disk, &ids)?;
            // The next segment has a higher number, also without any file.
            earlier = last_segno.max(1);
        }
    }
    let last_segno = last_segno.max(earlier);
    // As `tidy` will put them into the file.
    let mut all = ids.clone();
    if earlier > 0 {
        all.retire(&known);
    }
    let had = all.past;

    let whole = verdict == Verdict::Whole;
    let state = State {
        id: ids.ids[0],
        sizes,
        volumes: HashMap::new(),
        queue: VecDeque::new(),
        notes: BTreeMap::new(),
        need: BTreeMap::new(),
        waiting: 0,
        answers: Vec::new(),
        work: false,
        #[cfg(any(test, feature = "sparse-mem"))]
        rests: false,
        stop: Stop::No,
        out: None,
        full: None,
        synced: if whole { end } else { Place::default() },
        crc: if whole { crc } else { 0 },
        start: None,
        started: false,
        // Until a beat names a frame of this start, the next one needs the same.
        named: expected
            .filter(|_| whole)
            .map(|p| p.segno)
            .into_iter()
            .collect(),
        oldest,
        segno: last_segno + 1,
        earlier,
        busy: None,
        found_ids: known,
        had,
        released: HashSet::new(),
        status: LogStatus::default(),
    };
    let (state, volumes) = take_index(state, index);
    let core = Core {
        disk,
        notify,
        sizes,
        state: Mutex::new(state),
        wake: Condvar::new(),
        tried: Condvar::new(),
    };
    let mut writer = Writer {
        core: Arc::new(core),
        ids,
        file: None,
        at: Place::default(),
        end,
        last_segno,
        used,
        free,
        spare: false,
        making: None,
        frame: Vec::new(),
    };
    if wrong(Wrong::SameSegment) && end.pos > 0 && end.pos + (ALIGN as u32) < sizes.segment {
        writer.file = Some(writer.core.disk.open(&segment_name(end.segno))?);
        writer.at = Place {
            segno: end.segno,
            pos: end.pos + ALIGN as u32,
        };
        writer.core.state().segno = end.segno;
    }
    {
        // With earlier IDs and nothing to replay, the old segments can go at once.
        let mut st = writer.core.state();
        st.work = st.earlier_done();
        writer.count_files(&mut st);
    }
    Ok((writer, Recovered { verdict, volumes }))
}

fn open_segments(disk: &dyn Disk) -> io::Result<BTreeMap<u64, Box<dyn DiskFile>>> {
    let names = disk.list()?;
    let numbers = names.iter().filter_map(|n| segment_of(n));
    numbers
        .map(|segno| Ok((segno, disk.open(&segment_name(segno))?)))
        .collect()
}

/// See [`LogDir::has`].
pub(super) fn has(dir: &LogDir, id: &LogId) -> io::Result<bool> {
    if *id == UNKNOWN || dir.ids.ids.contains(id) || dir.ids.past.contains(id) {
        return Ok(*id != UNKNOWN);
    }
    if !dir.ids.ids.contains(&UNKNOWN) {
        return Ok(false);
    }
    let files = open_segments(&*dir.disk)?;
    let mut buf = AlignedBuf::new(2 * frame::padded(dir.sizes.frame));
    Ok(known_ids(&dir.ids, &files, &mut buf, &dir.sizes)?.contains(id))
}

/// The log IDs that frames may have. If the file `id` was damaged, the frames
/// at the start of the segments tell: a client's data is never there.
fn known_ids(
    ids: &Ids,
    files: &BTreeMap<u64, Box<dyn DiskFile>>,
    buf: &mut AlignedBuf,
    sizes: &Sizes,
) -> io::Result<Vec<LogId>> {
    let mut known = ids.ids.clone();
    if !known.contains(&UNKNOWN) {
        return Ok(known);
    }
    known.retain(|id| *id != UNKNOWN);
    for file in files.values() {
        let len = file.len()?.min(u64::from(sizes.segment));
        let mut window = Window {
            file: &**file,
            len,
            buf,
            start: 0,
            filled: 0,
            unreadable: None,
        };
        let Some(id) = frame::id_of(window.get(0, ALIGN)) else {
            continue;
        };
        if known.contains(&id) || known.len() >= frame::MAX_IDS {
            continue;
        }
        let valid = frame::length(window.get(0, ALIGN), &[id], sizes.frame)
            .is_some_and(|n| frame::decode(window.get(0, frame::padded(n)), n).is_some());
        if valid {
            known.push(id);
        }
    }
    Ok(known)
}

/// Takes the notes and the records of a frame into the index. Notes are never
/// written before the records that they cover, so the index stays as small as
/// what is still needed.
fn add(index: &mut HashMap<VolumeId, Indexed>, segno: u64, pos: u32, frame: &Frame, ids: &[LogId]) {
    for note in frame.notes() {
        let Some(v) = index.get_mut(&note.volume) else {
            continue;
        };
        v.covered = v.covered.max((note.epoch, note.up_to));
        v.spans.retain(|s| s.last() > v.covered);
        if v.spans.is_empty() {
            index.remove(&note.volume);
        }
    }
    let log = ids.iter().position(|id| *id == frame.head.log).unwrap_or(0) as u16;
    for (at, group) in frame.groups() {
        let span = Span {
            segno,
            epoch: group.epoch,
            first_seq: group.first_seq,
            at: pos + at as u32,
            bytes: group.bytes.len() as u32,
            count: group.count,
            crc: frame::crc32c(group.bytes),
            log,
        };
        let v = index.entry(group.volume).or_default();
        if span.last() > v.covered {
            v.spans.push(span);
        }
    }
}

/// Makes the entries of the volumes, which hold the segments, and the list for
/// the caller.
fn take_index(mut st: State, index: HashMap<VolumeId, Indexed>) -> (State, Vec<Found>) {
    let mut found = Vec::new();
    for (volume, Indexed { mut spans, covered }) in index {
        spans.sort_by_key(|s| (s.epoch, s.log, s.first_seq));
        let mut pins: BTreeMap<(u64, u64), u64> = BTreeMap::new();
        for s in &spans {
            let last = pins.entry((s.epoch, s.segno)).or_default();
            *last = (*last).max(s.last().1);
        }
        found.extend(found_in(volume, &spans, covered, &st.found_ids));
        let (epoch, last_seq) = spans.iter().map(Span::last).max().unwrap();
        let pins: Vec<Pin> = pins
            .into_iter()
            .map(|((epoch, segno), last_seq)| Pin {
                epoch,
                segno,
                last_seq,
            })
            .collect();
        for pin in &pins {
            *st.need.entry(pin.segno).or_default() += 1;
        }
        let next = last_seq.saturating_add(1);
        let recovered = Some(epoch);
        st.volumes.insert(
            volume,
            Volume {
                epoch,
                first: next,
                next,
                covered,
                pins,
                recovered,
                spans,
                ..Volume::default()
            },
        );
    }
    found.sort_by_key(|f| (f.volume, f.epoch, f.first_seq));
    (st, found)
}

fn found_in(volume: VolumeId, spans: &[Span], covered: (u64, u64), ids: &[LogId]) -> Vec<Found> {
    let parts = spans.chunk_by(|a, b| (a.epoch, a.log) == (b.epoch, b.log));
    let found = parts.map(|same| {
        let epoch = same[0].epoch;
        let needed = if covered.0 == epoch { covered.1 + 1 } else { 1 };
        Found {
            volume,
            log: ids[usize::from(same[0].log)],
            epoch,
            first_seq: same[0].first_seq.max(needed),
            last_seq: same.iter().map(|s| s.last().1).max().unwrap(),
            bytes: same.iter().map(|s| u64::from(s.bytes)).sum(),
        }
    });
    found.collect()
}

/// See [`LocalLog::old_records`](super::LocalLog::old_records).
pub(super) fn old_records(st: &State) -> Vec<Found> {
    let old = st.volumes.iter().filter(|(_, v)| !v.spans.is_empty());
    let mut found: Vec<Found> = old
        .flat_map(|(id, v)| found_in(*id, &v.spans, v.covered, &st.found_ids))
        .collect();
    found.sort_by_key(|f| (f.volume, f.epoch, f.first_seq));
    found
}

pub(super) fn old_records_of(st: &State, volume: &VolumeId) -> Vec<Found> {
    let v = st.volumes.get(volume).filter(|v| !v.spans.is_empty());
    v.map_or(Vec::new(), |v| {
        found_in(*volume, &v.spans, v.covered, &st.found_ids)
    })
}

/// See [`LocalLog::read`](super::LocalLog::read).
pub(super) fn read(
    core: &Core,
    volume: VolumeId,
    log: LogId,
    epoch: u64,
    from_seq: u64,
    each: &mut dyn FnMut(u64, &[u8]) -> bool,
) -> Result<Option<u64>, ReadError> {
    let spans: Vec<Span> = {
        let st = core.state();
        if st.released.contains(&(volume, epoch)) {
            return Err(ReadError::Released);
        }
        let here = |v: &Volume| v.epoch == epoch && v.recovered.is_none_or(|old| old < epoch);
        if st.volumes.get(&volume).is_some_and(here) {
            return Err(ReadError::WrittenHere);
        }
        let ours = |s: &&Span| s.epoch == epoch && st.found_ids[usize::from(s.log)] == log;
        st.volumes.get(&volume).map_or(Vec::new(), |v| {
            v.spans.iter().filter(ours).copied().collect()
        })
    };
    let (mut next, mut given) = (from_seq, None);
    let mut file: Option<(u64, Box<dyn DiskFile>)> = None;
    let mut buf = AlignedBuf::new(0);
    for s in spans {
        if s.last().1 < next {
            continue;
        }
        if s.first_seq > next {
            break;
        }
        let file = match &mut file {
            Some((segno, file)) if *segno == s.segno => file,
            other => {
                &mut other
                    .insert((s.segno, core.disk.open(&segment_name(s.segno))?))
                    .1
            }
        };
        let skip = s.at as usize % ALIGN;
        let size = (skip + s.bytes as usize).next_multiple_of(ALIGN);
        if buf.len() < size {
            buf = AlignedBuf::new(size);
        }
        let n = file.read_past_cache(u64::from(s.at) - skip as u64, &mut buf[..size])?;
        let bytes = &buf[skip..skip + s.bytes as usize];
        if n < skip + bytes.len() || frame::crc32c(bytes) != s.crc {
            let why = format!(
                "segment {} has changed at {} since the start",
                s.segno, s.at
            );
            return Err(io::Error::new(io::ErrorKind::InvalidData, why).into());
        }
        for (i, record) in frame::records(bytes).enumerate() {
            let seq = s.first_seq + i as u64;
            if seq < next {
                continue;
            }
            (next, given) = (seq + 1, Some(seq));
            if !each(seq, record) {
                return Ok(given);
            }
        }
    }
    Ok(given)
}
