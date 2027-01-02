//! What the log keeps in memory: which volumes have records that are not in the
//! bucket, where those are, and who waits for them. No call of a disk is here.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::time::Duration;

use super::frame::{self, Note, GROUP, HEAD, LEN, NOTE};
use super::{LogId, LogStatus, Outcome, Place, Sizes, VolumeId, Why};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stop {
    No,
    /// As after a crash.
    Now,
    Close,
}

/// One volume has records up to `last_seq` of `epoch` in segment `segno`.
pub(super) struct Pin {
    pub epoch: u64,
    pub segno: u64,
    pub last_seq: u64,
}

/// Records that recovery has found: a group of a frame.
#[derive(Clone, Copy)]
pub(super) struct Span {
    pub segno: u64,
    pub epoch: u64,
    pub first_seq: u64,
    /// Where the bytes of the group are in the segment.
    pub at: u32,
    pub bytes: u32,
    pub count: u32,
    /// Of the bytes. The frame is not checked as a whole again.
    pub crc: u32,
    /// Which of the log IDs wrote it: an index into [`State::found_ids`].
    pub log: u16,
}

impl Span {
    pub fn last(&self) -> (u64, u64) {
        (self.epoch, self.first_seq + u64::from(self.count) - 1)
    }
}

/// A volume with something in the log or on its way there. All others have no
/// entry.
#[derive(Default)]
pub(super) struct Volume {
    pub epoch: u64,
    /// `seq` of the first record in `buf`, or the next one if it is empty.
    pub first: u64,
    pub next: u64,
    /// Records with their lengths, from `start` on.
    pub buf: Vec<u8>,
    pub start: usize,
    /// First `seq` of this epoch in the frame that is being written. 0: none.
    pub flight: u64,
    /// The frame that is being written has records of this volume, of any epoch.
    pub writing: bool,
    /// Somebody waits for this `seq`. 0: nobody.
    pub wanted: u64,
    /// Is in [`State::queue`].
    pub queued: bool,
    /// Epoch and `seq` up to which the bucket has everything.
    pub covered: (u64, u64),
    pub pins: Vec<Pin>,
    /// The newest epoch that recovery found. It gets no more records.
    pub recovered: Option<u64>,
    pub spans: Vec<Span>,
}

impl Volume {
    pub fn waiting(&self) -> usize {
        self.buf.len() - self.start
    }

    /// Everything up to here is safe.
    pub fn safe(&self) -> u64 {
        (if self.flight > 0 {
            self.flight
        } else {
            self.first
        }) - 1
    }

    /// Drops `n` records, which are `bytes` long, from the front of the buffer.
    pub fn drop_front(&mut self, bytes: usize, n: u64) {
        self.start += bytes;
        self.first += n;
        if self.start == self.buf.len() {
            (self.buf, self.start) = (Vec::new(), 0);
        } else if self.start > self.buf.len() / 2 {
            self.buf.drain(..self.start);
            self.start = 0;
        }
    }

    /// Length and number of the records from the front that fit into `most`
    /// bytes. The first one may be longer, up to `left`.
    pub fn cut(&self, most: usize, left: usize) -> (usize, u64) {
        if self.waiting() <= most {
            return (self.waiting(), self.next - self.first);
        }
        let (mut bytes, mut n) = (0, 0);
        for r in frame::records(&self.buf[self.start..]) {
            let more = bytes + LEN + r.len();
            if more > if n == 0 { left } else { most } {
                break;
            }
            (bytes, n) = (more, n + 1);
        }
        (bytes, n)
    }
}

pub(super) struct Full {
    pub since: Duration,
    pub why: String,
}

pub(super) struct State {
    pub id: LogId,
    pub sizes: Sizes,
    pub volumes: HashMap<VolumeId, Volume>,
    /// Volumes that have records to be written: somebody waits, or there are many.
    pub queue: VecDeque<VolumeId>,
    /// To be written with the next frame, the newest one for each volume.
    pub notes: BTreeMap<VolumeId, (u64, u64)>,
    /// How many volumes need each segment. Segments that nobody needs are not in it.
    pub need: BTreeMap<u64, usize>,
    /// Bytes in all buffers.
    pub waiting: usize,
    /// For volumes whose waiting was ended by somebody else than the writer.
    pub answers: Vec<(VolumeId, u64, Outcome)>,
    /// The writer has something to do.
    pub work: bool,
    /// See [`super::LocalLog::rests`].
    #[cfg(any(test, feature = "sparse-mem"))]
    pub rests: bool,
    pub stop: Stop,
    /// Why the log is given up.
    pub out: Option<String>,
    pub full: Option<Full>,
    pub synced: Place,
    /// The checksum of the frame that ends at `synced`.
    pub crc: u32,
    /// The next frame has a note for this volume, which is none: a random number.
    /// So it is unlike any frame of another copy of this directory.
    pub start: Option<VolumeId>,
    /// Such a frame is synced, so a beat may name this log.
    pub started: bool,
    /// Segments with a frame that a beat names, which may be the last one. They
    /// stay as they are, also if nobody needs them.
    pub named: BTreeSet<u64>,
    /// What the newest synced frame says: no segment below is needed.
    pub oldest: u64,
    /// Where the next frame goes.
    pub segno: u64,
    /// Segments up to here have earlier log IDs. 0: there are none.
    pub earlier: u64,
    /// Since when the disk works on what somebody waits for.
    pub busy: Option<Duration>,
    /// Log IDs that recovery knew: the one before this start, then the earlier
    /// ones, also if they came from the segments.
    pub found_ids: Vec<LogId>,
    /// Every ID that this directory had before this start, but for one with which
    /// nothing was written. It does not change.
    pub had: Vec<LogId>,
    /// Volumes and epochs whose records were found and then dropped, in part or all.
    pub released: HashSet<(VolumeId, u64)>,
    pub status: LogStatus,
}

/// Records that the writer has taken out of a buffer.
pub(super) struct Taken {
    pub volume: VolumeId,
    pub epoch: u64,
    pub first_seq: u64,
    pub count: u64,
    pub bytes: Vec<u8>,
}

/// What goes into the next frame, and how long that is.
pub(super) struct Plan {
    /// Number and length of records for the front of the queue, in its order.
    pub parts: Vec<(usize, u64)>,
    pub notes: usize,
    pub len: usize,
}

impl State {
    /// Nothing in a real server, where nobody asks.
    pub fn set_rests(&mut self, _rests: bool) {
        #[cfg(any(test, feature = "sparse-mem"))]
        (self.rests = _rests);
    }

    /// The lowest segment that is needed, if the next frame were written now.
    pub fn lowest(&self) -> u64 {
        self.need
            .keys()
            .next()
            .map_or(self.segno, |n| *n.min(&self.segno))
    }

    /// There was no space a moment ago. Tried again once something became free,
    /// and after a second, since others use the disk too.
    pub fn is_full(&self, now: Duration) -> bool {
        self.full
            .as_ref()
            .is_some_and(|f| now < f.since + Duration::from_secs(1))
    }

    pub fn answer(&mut self, volume: &VolumeId, epoch: u64, what: Outcome) {
        self.answers.push((*volume, epoch, what));
        self.work = true;
    }

    pub fn append(
        &mut self,
        volume: &VolumeId,
        epoch: u64,
        seq: u64,
        stored: u64,
        record: [&[u8]; 2],
    ) -> Result<(), Why> {
        let len = record[0].len() + record[1].len();
        if self.out.is_some() {
            return Err(Why::GivenUp);
        }
        if len > self.sizes.record {
            return Err(Why::TooLarge);
        }
        if self.waiting + LEN + len > self.sizes.waiting {
            return Err(Why::Full);
        }
        // Nothing is missing before this change, whatever the log has.
        let joins = seq > 0 && seq - 1 <= stored;
        match self.volumes.get(volume) {
            None if !joins => return Err(Why::Gap),
            None => {
                let new = Volume {
                    epoch,
                    first: seq,
                    next: seq,
                    ..Volume::default()
                };
                self.volumes.insert(*volume, new);
            }
            Some(v) if epoch < v.epoch || v.recovered == Some(epoch) => return Err(Why::OldEpoch),
            Some(v) if epoch > v.epoch => self.begin(
                volume,
                epoch,
                if joins { seq } else { stored.saturating_add(1) },
            ),
            Some(_) => {}
        }
        let v = self.volumes.get_mut(volume).unwrap();
        if seq != v.next {
            if seq < v.next || !joins {
                self.forget_if_done(volume);
                return Err(Why::Gap);
            }
            // The changes that the log did not get are in the bucket by now, and
            // so are those before them.
            self.waiting -= v.waiting();
            (v.buf, v.start) = (Vec::new(), 0);
            (v.first, v.next) = (seq, seq);
            if v.wanted > 0 && v.flight == 0 {
                v.wanted = 0;
                self.answer(volume, epoch, Outcome::SafeTo(seq - 1));
            }
        }
        let v = self.volumes.get_mut(volume).unwrap();
        v.buf.extend_from_slice(&(len as u32).to_le_bytes());
        record.iter().for_each(|part| v.buf.extend_from_slice(part));
        v.next += 1;
        self.status.records += 1;
        self.waiting += LEN + len;
        if v.waiting() >= self.sizes.idle {
            self.enqueue(volume);
        }
        Ok(())
    }

    pub fn enqueue(&mut self, volume: &VolumeId) {
        let v = self.volumes.get_mut(volume).unwrap();
        if !v.queued {
            v.queued = true;
            self.queue.push_back(*volume);
            self.work = true;
        }
    }

    /// The volume has a new epoch. Records of the old one that are not written
    /// yet are of no use: who waits for them is told so. Those in the log stay.
    pub fn begin(&mut self, volume: &VolumeId, epoch: u64, next: u64) {
        let v = self.volumes.get_mut(volume).unwrap();
        self.waiting -= v.waiting();
        let old = std::mem::replace(&mut v.epoch, epoch);
        (v.buf, v.start) = (Vec::new(), 0);
        (v.first, v.next, v.flight) = (next, next, 0);
        if std::mem::take(&mut v.wanted) > 0 {
            self.answer(volume, old, Outcome::Refused(Why::OldEpoch));
        }
    }

    pub fn want(
        &mut self,
        volume: &VolumeId,
        epoch: u64,
        seq: u64,
        now: Duration,
    ) -> Option<Outcome> {
        if self.out.is_some() {
            return Some(Outcome::Refused(Why::GivenUp));
        }
        let full = self.is_full(now);
        let Some(v) = self.volumes.get_mut(volume) else {
            return Some(Outcome::Refused(Why::Gap));
        };
        if epoch < v.epoch || v.recovered == Some(epoch) {
            return Some(Outcome::Refused(Why::OldEpoch));
        }
        if epoch > v.epoch || seq >= v.next {
            return Some(Outcome::Refused(Why::Gap));
        }
        if seq <= v.safe() {
            return Some(Outcome::SafeTo(v.safe()));
        }
        if full {
            return Some(Outcome::Refused(Why::Full));
        }
        v.wanted = v.wanted.max(seq);
        if seq >= v.first {
            self.enqueue(volume);
        }
        None
    }

    /// Nothing up to `up_to` of this epoch, and nothing of an earlier one, needs
    /// the log.
    pub fn cover(&mut self, volume: &VolumeId, epoch: u64, up_to: u64) {
        let covered = (epoch, up_to);
        let Some(v) = self.volumes.get_mut(volume).filter(|v| covered > v.covered) else {
            return;
        };
        v.covered = covered;
        if !v.pins.is_empty() || v.writing {
            self.notes.insert(*volume, covered);
        }
        let need = &mut self.need;
        v.pins.retain(|p| {
            let keep = (p.epoch, p.last_seq) > covered;
            if !keep {
                let n = need.get_mut(&p.segno).unwrap();
                *n -= 1;
                if *n == 0 {
                    need.remove(&p.segno);
                }
            }
            keep
        });
        let released = &mut self.released;
        v.spans.retain(|s| {
            let keep = s.last() > covered;
            if !keep {
                released.insert((*volume, s.epoch));
            }
            keep
        });
        if epoch > v.epoch {
            self.begin(volume, epoch, up_to.saturating_add(1));
        } else if epoch == v.epoch {
            let (mut bytes, mut n) = (0, 0);
            if up_to >= v.next {
                (bytes, n) = (v.waiting(), v.next - v.first);
            } else {
                let most = (up_to + 1).saturating_sub(v.first);
                for r in frame::records(&v.buf[v.start..]).take(most as usize) {
                    (bytes, n) = (bytes + LEN + r.len(), n + 1);
                }
            }
            v.drop_front(bytes, n);
            self.waiting -= bytes;
            if up_to >= v.next {
                (v.first, v.next) = (up_to.saturating_add(1), up_to.saturating_add(1));
            }
            if v.wanted > 0 && v.wanted <= up_to {
                v.wanted = 0;
                self.answer(volume, epoch, Outcome::SafeTo(up_to));
            }
        }
        self.forget_if_done(volume);
        if self.lowest() > self.oldest {
            self.try_again();
        }
        self.work |= self.earlier_done();
    }

    /// There may be space now. Whoever waits for the first frame sees no more that it
    /// was refused, so the writer has to try it again.
    pub fn try_again(&mut self) {
        self.full = None;
        self.work |= self.start.is_some();
    }

    /// No volume needs a record from before the present log ID.
    pub fn earlier_done(&self) -> bool {
        self.earlier > 0 && self.lowest() > self.earlier && self.out.is_none()
    }

    /// Volumes at rest have no entry.
    pub fn forget_if_done(&mut self, volume: &VolumeId) {
        let Some(v) = self.volumes.get(volume) else {
            return;
        };
        // One in the queue stays until the writer finds it there: an entry made
        // anew would be queued twice.
        if v.pins.is_empty() && v.waiting() == 0 && !v.writing && !v.queued {
            self.volumes.remove(volume);
            shrink(&mut self.volumes);
        }
    }

    /// Chooses from the front of the queue until the frame is full. Each volume
    /// gets its share, or everything if no other waits.
    pub fn plan(&self) -> Plan {
        let notes = self.notes.len().min(self.sizes.notes);
        let mut len = HEAD + (notes + usize::from(self.start.is_some())) * NOTE;
        let mut parts = Vec::new();
        for id in &self.queue {
            let v = &self.volumes[id];
            if v.waiting() == 0 {
                // Dropped since it was put into the queue.
                parts.push((0, 0));
                continue;
            }
            let Some(left) = (self.sizes.frame - len).checked_sub(GROUP) else {
                break;
            };
            let share = if self.queue.len() == 1 {
                left
            } else {
                left.min(self.sizes.share)
            };
            let (bytes, n) = v.cut(share, left);
            if n == 0 {
                break;
            }
            len += GROUP + bytes;
            parts.push((bytes, n));
        }
        Plan { parts, notes, len }
    }

    /// Takes out what `plan` has chosen. Volumes with more go to the end of the
    /// queue.
    pub fn take(&mut self, plan: &Plan) -> (Vec<Taken>, Vec<Note>) {
        let mut taken = Vec::new();
        for (bytes, n) in &plan.parts {
            let id = self.queue.pop_front().unwrap();
            let v = self.volumes.get_mut(&id).unwrap();
            v.queued = false;
            if *n > 0 {
                let (epoch, first_seq) = (v.epoch, v.first);
                let all = *bytes == v.waiting() && v.start == 0;
                let records = if all {
                    (v.first, v.start) = (v.next, 0);
                    std::mem::take(&mut v.buf)
                } else {
                    let records = v.buf[v.start..v.start + bytes].to_vec();
                    v.drop_front(*bytes, *n);
                    records
                };
                (v.flight, v.writing) = (first_seq, true);
                self.waiting -= bytes;
                taken.push(Taken {
                    volume: id,
                    epoch,
                    first_seq,
                    count: *n,
                    bytes: records,
                });
            }
            if v.waiting() > 0 && (v.wanted >= v.first || v.waiting() >= self.sizes.idle) {
                self.enqueue(&id);
            } else {
                self.forget_if_done(&id);
            }
        }
        let notes = (0..plan.notes)
            .map_while(|_| self.notes.pop_first())
            .map(|(volume, (epoch, up_to))| Note {
                volume,
                epoch,
                up_to,
            })
            .collect();
        (taken, notes)
    }

    /// The frame with these records is synced; it is in segment `segno`.
    pub fn written(&mut self, taken: &[Taken], segno: u64) -> Vec<(VolumeId, u64, Outcome)> {
        let mut answers = Vec::new();
        for t in taken {
            // It has stayed because of `writing`.
            let v = self.volumes.get_mut(&t.volume).unwrap();
            v.writing = false;
            let last_seq = t.first_seq + t.count - 1;
            if (t.epoch, last_seq) > v.covered {
                match v.pins.last_mut() {
                    Some(p) if (p.epoch, p.segno) == (t.epoch, segno) => p.last_seq = last_seq,
                    _ => {
                        v.pins.push(Pin {
                            epoch: t.epoch,
                            segno,
                            last_seq,
                        });
                        *self.need.entry(segno).or_default() += 1;
                    }
                }
            }
            if v.epoch == t.epoch {
                v.flight = 0;
                if v.wanted > 0 {
                    answers.push((t.volume, t.epoch, Outcome::SafeTo(v.safe())));
                    if v.wanted <= v.safe() {
                        v.wanted = 0;
                    }
                }
            }
            self.forget_if_done(&t.volume);
        }
        answers
    }

    /// Ends the waiting of everybody, or of those in the queue only.
    pub fn refuse(&mut self, all: bool, why: Why) -> Vec<(VolumeId, u64, Outcome)> {
        let queue = std::mem::take(&mut self.queue);
        let ids: Vec<VolumeId> = if all {
            self.volumes.keys().copied().collect()
        } else {
            queue.into()
        };
        let mut answers = Vec::new();
        for id in ids {
            let Some(v) = self.volumes.get_mut(&id) else {
                continue;
            };
            v.queued = false;
            if std::mem::take(&mut v.wanted) > 0 {
                answers.push((id, v.epoch, Outcome::Refused(why)));
            }
            self.forget_if_done(&id);
        }
        answers
    }

    /// Nothing is written any more until the next start. What recovery has found
    /// can still be read.
    pub fn give_up(&mut self, why: String) -> Vec<(VolumeId, u64, Outcome)> {
        self.out = Some(why);
        self.busy = None;
        let answers = self.refuse(true, Why::GivenUp);
        self.volumes.retain(|_, v| {
            (v.buf, v.start, v.writing, v.flight) = (Vec::new(), 0, false, 0);
            !v.spans.is_empty()
        });
        shrink(&mut self.volumes);
        (self.waiting, self.notes) = (0, BTreeMap::new());
        answers
    }
}

/// Gives memory back after many volumes were busy at once.
fn shrink<V>(map: &mut HashMap<VolumeId, V>) {
    if map.capacity() > 1024 && map.len() < map.capacity() / 8 {
        map.shrink_to(map.len() * 2);
    }
}
