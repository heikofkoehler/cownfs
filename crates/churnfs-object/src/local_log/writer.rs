//! The thread that writes the log: one frame at a time, one sync for each.

use std::collections::{BTreeSet, VecDeque};
use std::io;
use std::sync::mpsc::{sync_channel, Receiver};
use std::sync::Arc;

use super::frame::{self, Group, Head, Ids, Note, MAX_IDS};
use super::state::{Full, Plan, State, Stop, Taken};
use super::{segment_name, write_ids, Core, Disk, DiskFile, LogId, Outcome, Place, VolumeId, Why};
use super::{Wrong, ID, SPARE};

pub(super) struct Writer {
    pub core: Arc<Core>,
    /// What the file `id` says.
    pub ids: Ids,
    /// The segment that is being written. After a start there is none.
    pub file: Option<Box<dyn DiskFile>>,
    /// Where the next frame goes, if there is a `file`.
    pub at: Place,
    /// Where the last frame ended, also one from before the start.
    pub end: Place,
    /// No file and no frame has a higher number.
    pub last_segno: u64,
    /// Segments from the lowest one that the newest synced frame calls needed.
    pub used: BTreeSet<u64>,
    /// Files that nobody needs, by the number in their name.
    pub free: VecDeque<u64>,
    /// The file `spare` is ready to be used.
    pub spare: bool,
    /// The helper is making it.
    pub making: Option<Receiver<io::Result<()>>>,
    /// Kept between frames.
    pub frame: Vec<u8>,
}

impl Writer {
    pub fn run(mut self) -> io::Result<()> {
        let _ends = Ends(self.core.clone());
        loop {
            while self.step() {}
            let mut st = self.core.state();
            self.core.tried.notify_all();
            st.set_rests(true);
            while !st.work && st.stop == Stop::No {
                st = self.core.wake.wait(st).unwrap();
            }
            st.set_rests(false);
            if st.stop != Stop::No && !st.work {
                let how = st.stop;
                drop(st);
                return self.finish(how);
            }
            st.work = false;
        }
    }

    /// Writes one frame, or does whatever has to come before it. False: nothing
    /// is to be done.
    pub fn step(&mut self) -> bool {
        let mut st = self.core.state();
        if !st.answers.is_empty() {
            let answers = std::mem::take(&mut st.answers);
            drop(st);
            self.tell(answers);
            return true;
        }
        if st.out.is_some() || st.stop == Stop::Now {
            return false;
        }
        let plan = st.plan();
        // After damage a frame without records tells the next start that the old
        // segments are not needed.
        let now = self.core.disk.now();
        let nothing = plan.parts.iter().all(|(_, n)| *n == 0);
        let asked = st.start.is_some() || st.earlier_done();
        if nothing && (!asked || st.is_full(now)) {
            // Only takes volumes out of the queue that have nothing any more.
            st.take(&Plan { notes: 0, ..plan });
            return false;
        }
        let room = self.core.sizes.segment as usize - self.at.pos as usize;
        if self.file.is_none() || frame::padded(plan.len) > room {
            if st.is_full(now) {
                let some = !st.queue.is_empty();
                let answers = st.refuse(false, Why::Full);
                drop(st);
                self.tell(answers);
                return some;
            }
            st.busy.get_or_insert(now);
            let lowest = st.lowest();
            let can_free = lowest > st.oldest;
            drop(st);
            if super::wrong(Wrong::ReuseEarly) {
                let needed = self.used.split_off(&lowest);
                self.free.extend(std::mem::replace(&mut self.used, needed));
            }
            let next = self.next_segment(can_free);
            // There may be no frame after this: no space, or nobody needs one now.
            self.core.state().busy = None;
            match next {
                Ok(None) => {}
                Ok(Some(why)) => self.core.state().full = Some(Full { since: now, why }),
                Err(e) => self.give_up(&e),
            }
            return true;
        }
        st.busy.get_or_insert(now);
        let oldest = st.lowest();
        let start = st.start.take();
        let (taken, mut notes) = st.take(&plan);
        notes.extend(start.map(|volume| Note {
            volume,
            epoch: 0,
            up_to: 0,
        }));
        let log = st.id;
        drop(st);
        let head = Head {
            log,
            at: self.at,
            prev: self.end,
            oldest,
        };
        match self.write(&head, &taken, &notes) {
            Ok(()) => {}
            Err(_) if super::wrong(Wrong::WriteOn) => {
                // The volumes stay marked as being written: nobody gets an answer
                // for this frame, but for the next ones.
                self.at.pos += self.frame.len() as u32;
                self.end = self.at;
                let mut st = self.core.state();
                taken
                    .iter()
                    .for_each(|t| st.volumes.get_mut(&t.volume).unwrap().writing = false);
                return true;
            }
            Err(e) => {
                self.give_up(&e);
                return true;
            }
        }
        self.at.pos += self.frame.len() as u32;
        self.end = self.at;

        let mut st = self.core.state();
        let answers = st.written(&taken, self.at.segno);
        (st.synced, st.crc) = (self.end, frame::crc_of(&self.frame));
        st.started |= start.is_some();
        st.oldest = oldest;
        st.busy = None;
        st.status.frames += 1;
        st.status.syncs += 1;
        st.status.sync_time += self.core.disk.now().saturating_sub(now);
        st.status.bytes_written += self.frame.len() as u64;
        drop(st);
        self.tell(answers);
        if let Err(e) = self.tidy(oldest) {
            self.give_up(&e);
        }
        true
    }

    fn tell(&self, answers: Vec<(VolumeId, u64, Outcome)>) {
        for (volume, epoch, what) in answers {
            self.core.notify.logged(volume, epoch, what);
        }
    }

    /// Only after this returned without an error is anything in the frame safe.
    fn write(&mut self, head: &Head, taken: &[Taken], notes: &[Note]) -> io::Result<()> {
        let groups = taken.iter().map(|t| Group {
            volume: t.volume,
            epoch: t.epoch,
            first_seq: t.first_seq,
            count: t.count as u32,
            bytes: &t.bytes,
        });
        frame::encode(&mut self.frame, head, notes, groups);
        let file = self.file.as_ref().expect("a segment was chosen");
        file.write_at(u64::from(self.at.pos), &self.frame)?;
        file.sync()
    }

    /// The disk does not say what it has after a failed write or sync. A frame
    /// written behind it could be safe while this one is not, and a reader would
    /// find a hole. So nothing is written any more.
    fn give_up(&mut self, e: &io::Error) {
        let answers = self
            .core
            .state()
            .give_up(format!("the disk of the log failed: {e}"));
        self.tell(answers);
    }

    /// Opens the segment for the next frames. It has its full length, and its
    /// name is safe, before anything is written to it: so a later sync of the
    /// file is enough. `Some`: there is no space, and why.
    fn next_segment(&mut self, can_free: bool) -> io::Result<Option<String>> {
        let disk = self.core.disk.clone();
        let size = u64::from(self.core.sizes.segment);
        let segno = self.last_segno + 1;
        let name = segment_name(segno);
        if let Some(end) = self.ids.closed.take() {
            // From the first frame on there is something that may be needed.
            match write_ids(&*disk, &self.ids) {
                Ok(()) => {}
                Err(e) if no_space(&e) => {
                    self.ids.closed = Some(end);
                    return Ok(Some(format!("no space for the file `{ID}`: {e}")));
                }
                Err(e) => return Err(e),
            }
        }
        // Also if there is a file left: with one more after each start, the log could
        // not even say any more that others are free. Those that a beat names count.
        // One more than allowed if that makes others free: what is not needed is known
        // only once a frame says so.
        let most = self.core.sizes.files + usize::from(can_free);
        let named = match can_free {
            true => 0,
            false => self.free.iter().filter(|n| self.is_named(**n)).count(),
        };
        if self.used.len() + named >= most {
            return Ok(Some("the log has its full size".into()));
        }
        loop {
            let from = if let Some(old) = self.take_free(false) {
                segment_name(old)
            } else if self.has_spare()? {
                self.spare = false;
                SPARE.to_owned()
            } else {
                match make_spare(&*disk, size) {
                    Ok(()) => SPARE.to_owned(),
                    Err(e) if no_space(&e) => {
                        return Ok(Some(format!("no space for a new segment: {e}")))
                    }
                    Err(e) => return Err(e),
                }
            };
            if disk.open(&from)?.len()? != size {
                // Left by another build, or damaged.
                disk.remove(&from)?;
                continue;
            }
            disk.rename(&from, &name)?;
            if !super::wrong(Wrong::NoDirSync) {
                disk.sync_dir()?;
            }
            break;
        }
        self.file = Some(disk.open(&name)?);
        self.last_segno = segno;
        self.at = Place { segno, pos: 0 };
        self.used.insert(segno);
        let mut st = self.core.state();
        st.segno = segno;
        st.full = None;
        st.status.syncs += 1;
        self.count_files(&mut st);
        Ok(None)
    }

    fn is_named(&self, segno: u64) -> bool {
        self.core.state().named.contains(&segno) && !super::wrong(Wrong::ReuseNamed)
    }

    /// A file that nobody needs, and that no beat names.
    fn take_free(&mut self, newest: bool) -> Option<u64> {
        let may = |segno: &u64| !self.is_named(*segno);
        let at = match newest {
            true => self.free.iter().rposition(may),
            false => self.free.iter().position(may),
        };
        self.free.remove(at?)
    }

    /// Takes over what the helper has made, and waits for it if it is at work.
    fn has_spare(&mut self) -> io::Result<bool> {
        if let Some(making) = self.making.take() {
            match making.recv() {
                Ok(Ok(())) => self.spare = true,
                // Tried again when there is no other way.
                Ok(Err(e)) if no_space(&e) => {}
                Ok(Err(e)) => return Err(e),
                Err(_) => return Err(io::Error::other("the helper of the log panicked")),
            }
        }
        Ok(self.spare)
    }

    /// After a frame that says `oldest` is synced: files below are free, earlier
    /// log IDs are past if all of their segments are free, and the log shrinks or
    /// gets a spare file.
    fn tidy(&mut self, oldest: u64) -> io::Result<()> {
        let needed = self.used.split_off(&oldest);
        self.free.extend(std::mem::replace(&mut self.used, needed));
        let earlier = self.core.state().earlier;
        if earlier > 0 && (oldest > earlier || super::wrong(Wrong::IdFirst)) {
            let mut only = Ids {
                closed: None,
                ids: vec![self.ids.ids[0]],
                past: self.ids.past.clone(),
            };
            // Not what the file says: it may have been damaged, and recovery has
            // the IDs from the segments then.
            only.retire(&self.core.state().found_ids);
            match write_ids(&*self.core.disk, &only) {
                Ok(()) => {
                    self.ids = only;
                    let mut st = self.core.state();
                    (st.earlier, st.full) = (0, None);
                }
                // Tried again after the next frame. Until then each start goes
                // on to report damage.
                Err(e) if no_space(&e) => {
                    let why = format!("no space for the file `{ID}`: {e}");
                    let since = self.core.disk.now();
                    self.core.state().full = Some(Full { since, why });
                }
                Err(e) => return Err(e),
            }
        }
        let keep = self.core.sizes.keep.max(2 * self.used.len());
        while self.used.len() + self.free.len() > keep {
            let Some(segno) = self.take_free(true) else {
                break;
            };
            // If it stays, or comes back after a power cut, the next start finds
            // it below the oldest one.
            let _ = self.core.disk.remove(&segment_name(segno));
        }
        self.prepare();
        self.count_files(&mut self.core.state());
        Ok(())
    }

    /// Lets the helper make a segment before it is needed.
    pub fn prepare(&mut self) {
        let sizes = &self.core.sizes;
        let soon = self.file.is_none() || self.at.pos > sizes.segment / 2;
        let free = self.free.iter().any(|n| !self.is_named(*n));
        let have = self.spare || self.making.is_some() || free;
        if !soon || have || self.used.len() + self.free.len() >= sizes.files {
            return;
        }
        let (tell, making) = sync_channel(1);
        let (disk, size) = (self.core.disk.clone(), u64::from(sizes.segment));
        self.core.disk.beside(Box::new(move || {
            let made = make_spare(&*disk, size);
            // Before the answer, so that the lock on the directory is not held
            // any longer than the writer.
            drop(disk);
            let _ = tell.send(made);
        }));
        self.making = Some(making);
    }

    pub fn count_files(&self, st: &mut State) {
        st.status.segments = self.used.len() + self.free.len();
        st.status.bytes_on_disk = st.status.segments as u64 * u64::from(self.core.sizes.segment);
    }

    /// The writer ends. After a clean end the file `id` says whether a record is
    /// left that some volume needs.
    pub fn finish(mut self, how: Stop) -> io::Result<()> {
        if let Some(making) = self.making.take() {
            let _ = making.recv();
        }
        let (out, done) = {
            let mut st = self.core.state();
            let out = st.out.clone();
            st.out.get_or_insert_with(|| "the log is closed".into());
            (out, st.volumes.is_empty())
        };
        if how == Stop::Now {
            return Ok(());
        }
        if let Some(why) = out {
            return Err(io::Error::other(why));
        }
        if done && self.ids.closed.is_none() && self.ids.ids.len() == 1 {
            self.ids.closed = Some(self.end);
            write_ids(&*self.core.disk, &self.ids)?;
        }
        Ok(())
    }
}

/// Nobody waits for the thread any more. If it panics, the log says that it is
/// given up.
struct Ends(Arc<Core>);

impl Drop for Ends {
    fn drop(&mut self) {
        let mut st = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        if std::thread::panicking() {
            st.out
                .get_or_insert_with(|| "the log thread panicked".into());
        }
        st.set_rests(true);
        drop(st);
        self.0.tried.notify_all();
    }
}

fn no_space(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    )
}

/// Makes the file `spare`, filled with zeros and synced. So later writes change
/// neither its length nor where its blocks are.
fn make_spare(disk: &dyn Disk, size: u64) -> io::Result<()> {
    super::remove_if_there(disk, SPARE)?;
    let fill = || {
        let file = disk.create(SPARE)?;
        let zeros = vec![0; size.min(1 << 20) as usize];
        for pos in (0..size).step_by(zeros.len()) {
            let n = zeros.len().min((size - pos) as usize);
            file.write_at(pos, &zeros[..n])?;
        }
        if super::wrong(Wrong::ZerosNotSynced) {
            return Ok(());
        }
        file.sync()
    };
    fill().inspect_err(|_| {
        let _ = disk.remove(SPARE);
    })
}

/// A new log ID in front of the earlier ones.
pub(super) fn renew(ids: &mut Ids, new: LogId) -> bool {
    ids.ids.insert(0, new);
    ids.ids.len() <= MAX_IDS
}

/// For tests without threads: as long as the writer has something to do.
#[cfg(test)]
impl Writer {
    pub fn work(&mut self) {
        while self.step() {}
        self.core.state().work = false;
    }
}
