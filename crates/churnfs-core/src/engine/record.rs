//! What a change looks like in the log of the node, and how it is repeated.
//!
//! A change that gives the same result when it runs again is an [`Op`]. Its
//! [`Record`] has the arguments and what the first run decided: the time, the
//! first change value and the number of a new inode. All else that a change
//! reads is in the trees, or no client sees the difference: where blocks are,
//! which snapshot has them, and how much space and quota is left. So from a
//! state with the same content, [`Fs::replay`] ends with the same names, data
//! and attributes, down to the change values.
//!
//! Why that holds from every commit: nothing changes an `Fs` while a commit is
//! staged, so the commit with `seq` s holds exactly the changes up to s. The
//! next record is the one that came next, and so on.
//!
//! Everything else that a client can see is a barrier ([`ChangeLog::barrier`]).
//! The rules are in section 2 of `docs/local-log-design.md`, the bytes in
//! `docs/storage-layout.md`.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;

use super::{ExtentKey, Fs, FsError, SetAttrs, FTYPE_DIR, FTYPE_FILE, ROOT_INO};
use crate::health::patiently;
use crate::store::StoreError;
use crate::wanted::Wanted;
use crate::BLOCK_SIZE;

/// A change that can be repeated. A new one needs a case in [`Fs::apply`], in
/// [`Record::encode_head`] and in [`Record::decode`]; the limits that it checks
/// belong to the version of the record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op<'a> {
    Create {
        parent: u64,
        name: &'a [u8],
        mode: u32,
        uid: u32,
        gid: u32,
        attrs: SetAttrs,
    },
    Mkdir {
        parent: u64,
        name: &'a [u8],
        mode: u32,
        uid: u32,
        gid: u32,
    },
    Symlink {
        parent: u64,
        name: &'a [u8],
        target: &'a [u8],
        uid: u32,
        gid: u32,
    },
    Link {
        target: u64,
        parent: u64,
        name: &'a [u8],
    },
    Unlink {
        parent: u64,
        name: &'a [u8],
    },
    Rmdir {
        parent: u64,
        name: &'a [u8],
    },
    Rename {
        from: u64,
        old: &'a [u8],
        to: u64,
        new: &'a [u8],
    },
    Write {
        ino: u64,
        offset: u64,
        mode: Option<u32>,
        data: &'a [u8],
    },
    Truncate {
        ino: u64,
        size: u64,
    },
    Setattr {
        ino: u64,
        attrs: SetAttrs,
    },
}

/// What a change means for a log. There is no default: who adds a change must
/// choose.
pub(super) enum Logged<'a> {
    Record(&'a Op<'a>),
    /// It cannot be repeated.
    Barrier,
    /// No client can see it, and it happens again by itself.
    Invisible,
}

/// Where the changes of a volume go, see [`Fs::set_change_log`]. Each has the
/// next number, `seq`. Neither call can fail: a log that cannot take a record
/// has a gap, and sees it by the number.
pub trait ChangeLog: Send + Sync {
    /// Change `seq`; the record is `head` and then `data`. Called with the lock
    /// of the filesystem held: copy and return.
    fn record(&self, seq: u64, head: &[u8], data: &[u8]);

    /// Change `seq` has no record. Nothing from it on may be confirmed by a log
    /// before a commit has it.
    fn barrier(&self, seq: u64);
}

/// The log of an `Fs`.
pub(super) struct LogState {
    log: Arc<dyn ChangeLog>,
    /// Of the last change.
    seq: u64,
    /// What the `Fs` was after it.
    mark: LogMark,
}

/// Tells whether something changed that a client can see.
#[derive(Clone, Copy, PartialEq)]
pub(super) struct LogMark {
    changes: u64,
    change_counter: u64,
    next_inode: u64,
}

/// What a log has of a change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record<'a> {
    /// When, in seconds.
    pub time: u64,
    /// Its first change value, and the next one after it.
    pub first: u64,
    pub next: u64,
    /// The number of the new inode, or 0.
    pub ino: u64,
    pub op: Op<'a>,
}

/// The state that a replay starts from, as its commit has it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogPosition {
    /// [`crate::volume::VolumeCommit::seq`].
    pub seq: u64,
    /// The change counter in that commit, before a new owner skipped any.
    pub change: u64,
}

/// A replay that is under way.
pub(super) struct Replaying {
    /// Of the last record, as is `next_inode`.
    seq: u64,
    /// The next one must begin here.
    change: u64,
    /// The number that the next new inode must have. None: no record has made
    /// one, and the position does not say.
    next_inode: Option<u64>,
    /// How many.
    done: u64,
    /// What the `Fs` would have given out next without the replay.
    opened_change: u64,
    opened_inode: u64,
}

const VERSION: u8 = 1;

const CREATE: u8 = 1;
const MKDIR: u8 = 2;
const SYMLINK: u8 = 3;
const LINK: u8 = 4;
const UNLINK: u8 = 5;
const RMDIR: u8 = 6;
const RENAME: u8 = 7;
const WRITE: u8 = 8;
const TRUNCATE: u8 = 9;
const SETATTR: u8 = 10;

const A_MODE: u8 = 1;
const A_UID: u8 = 2;
const A_GID: u8 = 4;
const A_SIZE: u8 = 8;
const A_ATIME: u8 = 16;
const A_MTIME: u8 = 32;

impl Op<'_> {
    /// What of it is not in the head of the record.
    fn data(&self) -> &[u8] {
        match self {
            Op::Write { data, .. } => data,
            _ => &[],
        }
    }

    fn makes_inode(&self) -> bool {
        matches!(
            self,
            Op::Create { .. } | Op::Mkdir { .. } | Op::Symlink { .. }
        )
    }
}

impl<'a> Record<'a> {
    /// Everything but the data of a write, which follows it. Names are at most
    /// 255 bytes long: the operation took them.
    pub fn encode_head(&self) -> Vec<u8> {
        let mut w = W(Vec::with_capacity(128));
        let kind = match self.op {
            Op::Create { .. } => CREATE,
            Op::Mkdir { .. } => MKDIR,
            Op::Symlink { .. } => SYMLINK,
            Op::Link { .. } => LINK,
            Op::Unlink { .. } => UNLINK,
            Op::Rmdir { .. } => RMDIR,
            Op::Rename { .. } => RENAME,
            Op::Write { .. } => WRITE,
            Op::Truncate { .. } => TRUNCATE,
            Op::Setattr { .. } => SETATTR,
        };
        w.0.extend([VERSION, kind, 0, 0, 0, 0, 0, 0]);
        w.u64s(&[self.time, self.first, self.next, self.ino]);
        match &self.op {
            Op::Create {
                parent,
                name,
                mode,
                uid,
                gid,
                attrs,
            } => {
                w.u64s(&[*parent]);
                w.u32s(&[*mode, *uid, *gid]);
                w.attrs(attrs);
                w.name(name);
            }
            Op::Mkdir {
                parent,
                name,
                mode,
                uid,
                gid,
            } => {
                w.u64s(&[*parent]);
                w.u32s(&[*mode, *uid, *gid]);
                w.name(name);
            }
            Op::Symlink {
                parent,
                name,
                target,
                uid,
                gid,
            } => {
                w.u64s(&[*parent]);
                w.u32s(&[*uid, *gid]);
                w.name(name);
                w.0.extend_from_slice(target);
            }
            Op::Link {
                target,
                parent,
                name,
            } => {
                w.u64s(&[*target, *parent]);
                w.name(name);
            }
            Op::Unlink { parent, name } | Op::Rmdir { parent, name } => {
                w.u64s(&[*parent]);
                w.name(name);
            }
            Op::Rename { from, old, to, new } => {
                w.u64s(&[*from, *to]);
                w.name(old);
                w.name(new);
            }
            Op::Write {
                ino, offset, mode, ..
            } => {
                w.u64s(&[*ino, *offset]);
                w.0.push(mode.is_some() as u8);
                w.u32s(&[mode.unwrap_or(0)]);
            }
            Op::Truncate { ino, size } => w.u64s(&[*ino, *size]),
            Op::Setattr { ino, attrs } => {
                w.u64s(&[*ino]);
                w.attrs(attrs);
            }
        }
        w.0
    }

    pub fn decode(raw: &'a [u8]) -> Result<Self, FsError> {
        let mut r = R(raw);
        let [version, kind] = r.bytes()?;
        if version != VERSION {
            return Err(FsError::IncompatibleFeature(format!(
                "a record of version {version} in the log"
            )));
        }
        if r.bytes::<6>()? != [0; 6] {
            return Err(damaged("bytes that are not used are not zero"));
        }
        let (time, first, next, ino) = (r.u64()?, r.u64()?, r.u64()?, r.u64()?);
        let op = match kind {
            CREATE => {
                let (parent, mode, uid, gid) = (r.u64()?, r.u32()?, r.u32()?, r.u32()?);
                let (attrs, name) = (r.attrs()?, r.name()?);
                Op::Create {
                    parent,
                    name,
                    mode,
                    uid,
                    gid,
                    attrs,
                }
            }
            MKDIR => {
                let (parent, mode, uid, gid) = (r.u64()?, r.u32()?, r.u32()?, r.u32()?);
                Op::Mkdir {
                    parent,
                    name: r.name()?,
                    mode,
                    uid,
                    gid,
                }
            }
            SYMLINK => Op::Symlink {
                parent: r.u64()?,
                uid: r.u32()?,
                gid: r.u32()?,
                name: r.name()?,
                target: r.rest(),
            },
            LINK => Op::Link {
                target: r.u64()?,
                parent: r.u64()?,
                name: r.name()?,
            },
            UNLINK => Op::Unlink {
                parent: r.u64()?,
                name: r.name()?,
            },
            RMDIR => Op::Rmdir {
                parent: r.u64()?,
                name: r.name()?,
            },
            RENAME => Op::Rename {
                from: r.u64()?,
                to: r.u64()?,
                old: r.name()?,
                new: r.name()?,
            },
            WRITE => {
                let (ino, offset, set) = (r.u64()?, r.u64()?, r.bytes::<1>()?);
                let mode = match (set[0], r.u32()?) {
                    (0, 0) => None,
                    (1, mode) => Some(mode),
                    _ => return Err(damaged("neither a mode nor none")),
                };
                Op::Write {
                    ino,
                    offset,
                    mode,
                    data: r.rest(),
                }
            }
            TRUNCATE => Op::Truncate {
                ino: r.u64()?,
                size: r.u64()?,
            },
            SETATTR => Op::Setattr {
                ino: r.u64()?,
                attrs: r.attrs()?,
            },
            other => {
                return Err(FsError::IncompatibleFeature(format!(
                    "a record of kind {other} in the log"
                )))
            }
        };
        if !r.0.is_empty() {
            return Err(damaged("there is more than the record"));
        }
        Ok(Record {
            time,
            first,
            next,
            ino,
            op,
        })
    }
}

fn damaged(what: &str) -> FsError {
    FsError::Corrupt(format!("a record in the log: {what}"))
}

struct W(Vec<u8>);

impl W {
    fn u64s(&mut self, values: &[u64]) {
        for v in values {
            self.0.extend_from_slice(&v.to_le_bytes());
        }
    }
    fn u32s(&mut self, values: &[u32]) {
        for v in values {
            self.0.extend_from_slice(&v.to_le_bytes());
        }
    }
    fn name(&mut self, name: &[u8]) {
        self.0.extend_from_slice(&(name.len() as u16).to_le_bytes());
        self.0.extend_from_slice(name);
    }
    /// A byte that says which there are, then those.
    fn attrs(&mut self, a: &SetAttrs) {
        // All fields by name: a new one must not be forgotten.
        let SetAttrs {
            mode,
            uid,
            gid,
            size,
            atime,
            mtime,
        } = a;
        let at = self.0.len();
        self.0.push(0);
        for (bit, v) in [(A_MODE, mode), (A_UID, uid), (A_GID, gid)] {
            if let Some(v) = v {
                self.0[at] |= bit;
                self.u32s(&[*v]);
            }
        }
        for (bit, v) in [(A_SIZE, size), (A_ATIME, atime), (A_MTIME, mtime)] {
            if let Some(v) = v {
                self.0[at] |= bit;
                self.u64s(&[*v]);
            }
        }
    }
}

struct R<'a>(&'a [u8]);

impl<'a> R<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], FsError> {
        if self.0.len() < n {
            return Err(damaged("it is too short"));
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }
    fn bytes<const N: usize>(&mut self) -> Result<[u8; N], FsError> {
        Ok(self.take(N)?.try_into().unwrap())
    }
    fn u32(&mut self) -> Result<u32, FsError> {
        Ok(u32::from_le_bytes(self.bytes()?))
    }
    fn u64(&mut self) -> Result<u64, FsError> {
        Ok(u64::from_le_bytes(self.bytes()?))
    }
    fn name(&mut self) -> Result<&'a [u8], FsError> {
        let len = u16::from_le_bytes(self.bytes()?);
        self.take(len as usize)
    }
    fn rest(&mut self) -> &'a [u8] {
        std::mem::take(&mut self.0)
    }
    fn attrs(&mut self) -> Result<SetAttrs, FsError> {
        let [set] = self.bytes()?;
        if set & !(A_MODE | A_UID | A_GID | A_SIZE | A_ATIME | A_MTIME) != 0 {
            return Err(damaged("unknown attributes"));
        }
        let mut small = |bit| (set & bit != 0).then(|| self.u32()).transpose();
        let (mode, uid, gid) = (small(A_MODE)?, small(A_UID)?, small(A_GID)?);
        let mut large = |bit| (set & bit != 0).then(|| self.u64()).transpose();
        Ok(SetAttrs {
            mode,
            uid,
            gid,
            size: large(A_SIZE)?,
            atime: large(A_ATIME)?,
            mtime: large(A_MTIME)?,
        })
    }
}

impl Fs {
    /// Run `op`, the first time and in a replay. Returns the number of the new
    /// inode, or 0.
    pub(super) fn apply(&mut self, op: &Op) -> Result<u64, FsError> {
        match *op {
            Op::Create {
                parent,
                name,
                mode,
                uid,
                gid,
                ref attrs,
            } => self.mknode(parent, name, FTYPE_FILE, mode, uid, gid, attrs),
            Op::Mkdir {
                parent,
                name,
                mode,
                uid,
                gid,
            } => {
                let attrs = SetAttrs::default();
                self.mknode(parent, name, FTYPE_DIR, mode, uid, gid, &attrs)
            }
            Op::Symlink {
                parent,
                name,
                target,
                uid,
                gid,
            } => self.do_symlink(parent, name, target, uid, gid),
            Op::Link {
                target,
                parent,
                name,
            } => self.do_link(target, parent, name).map(|()| 0),
            Op::Unlink { parent, name } => self.do_unlink(parent, name).map(|()| 0),
            Op::Rmdir { parent, name } => self.do_rmdir(parent, name).map(|()| 0),
            Op::Rename { from, old, to, new } => self.do_rename(from, old, to, new).map(|()| 0),
            Op::Write {
                ino,
                offset,
                mode,
                data,
            } => self.do_write(ino, offset, data, mode).map(|()| 0),
            Op::Truncate { ino, size } => self.do_truncate(ino, size).map(|()| 0),
            Op::Setattr { ino, ref attrs } => self.do_setattr(ino, attrs).map(|()| 0),
        }
    }

    /// Give every change from here on to `log`, beginning with `seq` 1. Only for
    /// an object volume that may be changed. Commits say in
    /// [`crate::volume::VolumeCommit::seq`] up to which change they have all.
    pub fn set_change_log(&mut self, log: Arc<dyn ChangeLog>) -> Result<(), FsError> {
        self.check_writable()?;
        if self.volume.is_none() {
            return Err(FsError::Invalid("an image has no log of changes".into()));
        }
        let mark = self.log_mark();
        self.log = Some(Box::new(LogState { log, seq: 0, mark }));
        Ok(())
    }

    /// The number of the last change that went to the log, which a commit staged
    /// now has. None: there is no log.
    pub fn last_seq(&self) -> Option<u64> {
        self.log.as_ref().map(|l| l.seq)
    }

    /// The change that the log must have for all that this `Fs` shows. None: only
    /// a commit can say that it is durable, because there is no log, no change
    /// went there yet, or something was changed beside it.
    pub fn logged_state(&self) -> Option<u64> {
        let l = self.log.as_ref()?;
        (l.seq > 0 && l.mark == self.log_mark()).then_some(l.seq)
    }

    /// Not with the tree of the dead lists: a stage adds to that, and no client
    /// sees it.
    fn log_mark(&self) -> LogMark {
        LogMark {
            changes: self.changes_but_dead(),
            change_counter: self.change_counter(),
            next_inode: self.next_inode,
        }
    }

    /// What changed since the last change is in no log (tests).
    #[cfg(test)]
    pub(super) fn keep_from_log(&mut self) {
        let mark = self.log_mark();
        self.log.as_mut().expect("a log").mark = mark;
    }

    /// Before a change: whatever changed since the last one did so without
    /// [`Fs::run_change`], and nobody can repeat it.
    pub(super) fn log_others(&mut self) {
        if self.log.is_none() {
            return; // it costs nothing then, and images have none
        }
        let mark = self.log_mark();
        if let Some(l) = self.log.as_mut().filter(|l| l.mark != mark) {
            l.seq += 1;
            l.log.barrier(l.seq);
            l.mark = mark;
        }
    }

    /// After a change that did not fail halfway, and made `ino`. None: it
    /// returned an error, and may have changed something all the same.
    pub(super) fn log_change(&mut self, what: Logged, ino: Option<u64>) {
        if self.log.is_none() {
            return;
        }
        let (mark, time) = (self.log_mark(), self.op_time);
        let Some(l) = self.log.as_mut().filter(|l| l.mark != mark) else {
            return; // also of an operation that only found what is missing
        };
        let before = std::mem::replace(&mut l.mark, mark);
        let (first, next) = (before.change_counter, mark.change_counter);
        // Changes that a client can see have a change value.
        let seen = next != first || mark.next_inode != before.next_inode;
        if matches!(what, Logged::Invisible) && !seen {
            return;
        }
        l.seq += 1;
        match (what, ino) {
            (Logged::Record(op), Some(ino)) if next != first => {
                let op = op.clone();
                let record = Record {
                    time,
                    first,
                    next,
                    ino,
                    op,
                };
                l.log.record(l.seq, &record.encode_head(), record.op.data());
            }
            _ => l.log.barrier(l.seq),
        }
    }

    /// Get ready to repeat the changes that came after the commit `from`, which
    /// this `Fs` was just opened at, by the same owner or the next one. Until
    /// [`Self::end_replay`] nothing else can be changed, and no commit made: one
    /// in between would say that it has more or less than it does.
    pub fn begin_replay(&mut self, from: LogPosition) -> Result<(), FsError> {
        self.check_writable()?;
        let invalid = |what: &str| Err(FsError::Invalid(format!("no replay: {what}")));
        if self.volume.is_none() {
            return invalid("an image has no log of changes");
        }
        if self.log.is_some() || self.change_count() != 0 {
            return invalid("the volume was changed since it was opened");
        }
        if from.change > self.change_counter() {
            return invalid("the volume is older than the commit to begin at");
        }
        self.replaying = Some(Box::new(Replaying {
            seq: from.seq,
            change: from.change,
            next_inode: None,
            done: 0,
            opened_change: self.change_counter(),
            opened_inode: self.next_inode,
        }));
        // What was free the first time may still wait for a commit.
        self.space_has_no_end(true);
        Ok(())
    }

    /// Repeat change `seq` from its record. If anything is not as it was the
    /// first time, the volume must not be served: this returns an error, and
    /// nothing can be changed or committed any more. It waits for the store, so
    /// not in [`Fs::try_change`]. After an error of the store, open the volume
    /// again and start over.
    pub fn replay(&mut self, seq: u64, raw: &[u8]) -> Result<(), FsError> {
        if let Some(e) = &self.failed {
            return Err(FsError::HalfApplied(e.clone()));
        }
        if self.replaying.is_none() {
            return Err(FsError::Invalid("no replay has begun".into()));
        }
        let done = self.repeat(seq, raw);
        if let Err(e) = &done {
            self.fail(format!("replay of change {seq}: {e}"));
        }
        done
    }

    /// Read into the caches what these records, each with its number, are going to need,
    /// several blocks at a time. [`Self::replay`] reads one after the other. What is
    /// missing after this, or cannot be read now, is left to that.
    pub fn read_for_replay(&self, records: &[(u64, Vec<u8>)]) {
        let mut wanted = Wanted::default();
        while !wanted.is_large() {
            wanted.without_store(|| {
                for rec in records
                    .iter()
                    .filter_map(|(_, raw)| Record::decode(raw).ok())
                {
                    self.read_what_it_needs(&rec.op);
                }
            });
            if wanted.is_empty() || wanted.fetch().is_err() {
                return;
            }
        }
    }

    /// Read most of what `op` needs. What misses a block goes on with the next one.
    fn read_what_it_needs(&self, op: &Op) {
        let entry = |dir: u64, name: &[u8]| {
            let _ = self.getattr(dir);
            let _ = self.place(dir, name);
            if let Ok(Some((ino, _))) = self.lookup(dir, name) {
                let _ = self.getattr(ino);
            }
        };
        match *op {
            Op::Create { parent, name, .. }
            | Op::Mkdir { parent, name, .. }
            | Op::Symlink { parent, name, .. }
            | Op::Unlink { parent, name }
            | Op::Rmdir { parent, name } => entry(parent, name),
            Op::Link {
                target,
                parent,
                name,
            } => {
                let _ = self.getattr(target);
                entry(parent, name);
            }
            Op::Rename { from, old, to, new } => {
                entry(from, old);
                entry(to, new);
            }
            Op::Truncate { ino, .. } | Op::Setattr { ino, .. } => {
                let _ = self.getattr(ino);
            }
            Op::Write {
                ino, offset, data, ..
            } => {
                let _ = self.getattr(ino);
                let size = BLOCK_SIZE as u64;
                let end = offset.saturating_add(data.len() as u64);
                let key = |at: u64| ExtentKey {
                    ino,
                    off: at / size,
                };
                let _ = self.extents.range(&key(offset), &key(end));
                // The rest of a block that is written in part.
                for at in [offset, end].into_iter().filter(|at| at % size != 0) {
                    let _ = self.read_ahead(ino, at, 1, 0);
                }
            }
        }
    }

    fn repeat(&mut self, seq: u64, raw: &[u8]) -> Result<(), FsError> {
        let differs = |what: String| Err(FsError::Corrupt(format!("change {seq}: {what}")));
        let r = self.replaying.as_ref().expect("the caller has looked");
        if seq != r.seq + 1 {
            return differs(format!("it comes after {}", r.seq));
        }
        let rec = Record::decode(raw)?;
        if rec.first != r.change || rec.next <= rec.first {
            let values = format!("{} to {}", rec.first, rec.next);
            return differs(format!("change values {values} after {}", r.change));
        }
        let time = self.timestamp_high_water();
        if rec.time < time {
            return differs(format!("time {} after {time}", rec.time));
        }
        if rec.op.makes_inode() {
            let fits = match r.next_inode {
                Some(next) => rec.ino == next,
                None => (ROOT_INO + 1..=r.opened_inode).contains(&rec.ino),
            };
            if !fits || patiently(|| self.inodes.get(&rec.ino))?.is_some() {
                return differs(format!("new inode {}", rec.ino));
            }
            self.next_inode = rec.ino;
        } else if rec.ino != 0 {
            return differs(format!("it makes no inode {}", rec.ino));
        }
        self.change_counter.store(rec.first, Relaxed);
        self.ts_hwm.fetch_max(rec.time, Relaxed);
        self.op_time = rec.time;
        let ino = self.run_change(Logged::Record(&rec.op), |ino| *ino, |fs| fs.apply(&rec.op));
        let ino = match ino {
            Ok(ino) => ino,
            // It says nothing about the record.
            Err(e @ FsError::Store(StoreError::Io(_))) => return Err(e),
            Err(e) => return differs(format!("it fails now: {e}")),
        };
        let next = self.change_counter();
        if (ino, next) != (rec.ino, rec.next) {
            let now = format!("inode {ino} and change value {next}");
            return differs(format!("{now}, not {} and {}", rec.ino, rec.next));
        }
        let r = self.replaying.as_mut().expect("as above");
        (r.seq, r.change) = (seq, rec.next);
        if rec.op.makes_inode() {
            r.next_inode = Some(rec.ino + 1);
        }
        r.done += 1;
        Ok(())
    }

    /// There are no more records. Returns how many there were. The next commit
    /// has them all; before it is stored, a crash just needs the same replay
    /// again.
    pub fn end_replay(&mut self) -> Result<u64, FsError> {
        if let Some(e) = &self.failed {
            return Err(FsError::HalfApplied(e.clone()));
        }
        let Some(r) = self.replaying.take() else {
            return Err(FsError::Invalid("no replay has begun".into()));
        };
        self.change_counter.fetch_max(r.opened_change, Relaxed);
        self.next_inode = self.next_inode.max(r.opened_inode);
        self.space_has_no_end(false);
        if r.done > 0 {
            self.mark_txg_dirty();
        }
        Ok(r.done)
    }

    fn space_has_no_end(&self, yes: bool) {
        let mut shared = self.shared.lock().unwrap();
        let space = shared.space.bump_mut().expect("an object volume");
        space.set_unlimited(yes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One of each kind, with every optional part.
    fn one_of_each() -> Vec<Op<'static>> {
        let attrs = SetAttrs {
            mode: Some(0o640),
            uid: Some(1),
            gid: Some(2),
            size: Some(3),
            atime: Some(4),
            mtime: Some(5),
        };
        vec![
            Op::Create {
                parent: 1,
                name: b"f",
                mode: 0o644,
                uid: 6,
                gid: 7,
                attrs: attrs.clone(),
            },
            Op::Mkdir {
                parent: 1,
                name: b"d",
                mode: 0o755,
                uid: 6,
                gid: 7,
            },
            Op::Symlink {
                parent: 1,
                name: b"l",
                target: b"to",
                uid: 6,
                gid: 7,
            },
            Op::Link {
                target: 9,
                parent: 1,
                name: b"h",
            },
            Op::Unlink {
                parent: 1,
                name: b"f",
            },
            Op::Rmdir {
                parent: 1,
                name: b"d",
            },
            Op::Rename {
                from: 1,
                old: b"ab",
                to: 2,
                new: b"c",
            },
            Op::Write {
                ino: 9,
                offset: 10,
                mode: Some(0o600),
                data: b"data",
            },
            Op::Truncate { ino: 9, size: 10 },
            Op::Setattr { ino: 9, attrs },
        ]
    }

    fn encode(op: Op) -> Vec<u8> {
        let record = Record {
            time: 0x11,
            first: 0x22,
            next: 0x33,
            ino: 0x44,
            op,
        };
        [&record.encode_head(), record.op.data()].concat()
    }

    /// The bytes on the disk (docs/storage-layout.md). A change of them needs
    /// another version.
    #[test]
    fn the_bytes_of_a_record_stay() {
        fn hex(raw: &[u8]) -> String {
            raw.iter().map(|b| format!("{b:02x}")).collect()
        }
        let attrs = "3fa0010000010000000200000003000000000000000400000000000000\
                     0500000000000000";
        let args = [
            format!("0100000000000000a40100000600000007000000{attrs}010066"),
            "0100000000000000ed0100000600000007000000010064".into(),
            "0100000000000000060000000700000001006c746f".into(),
            "09000000000000000100000000000000010068".into(),
            "0100000000000000010066".into(),
            "0100000000000000010064".into(),
            "0100000000000000020000000000000002006162010063".into(),
            "09000000000000000a00000000000000018001000064617461".into(),
            "09000000000000000a00000000000000".into(),
            format!("0900000000000000{attrs}"),
        ];
        for ((op, args), kind) in one_of_each().into_iter().zip(args).zip(1..) {
            let head = format!(
                "01{kind:02x}00000000000011000000000000002200000000000000\
                 33000000000000004400000000000000"
            );
            assert_eq!(hex(&encode(op)), head + &args, "kind {kind}");
        }
    }

    #[test]
    fn a_record_says_what_it_was_made_of() {
        let long = [b'x'; 255];
        let mut ops = one_of_each();
        ops.extend([
            Op::Setattr {
                ino: 9,
                attrs: SetAttrs::default(),
            },
            Op::Setattr {
                ino: 9,
                attrs: SetAttrs {
                    gid: Some(0),
                    atime: Some(0),
                    ..Default::default()
                },
            },
            Op::Rename {
                from: 1,
                old: &long,
                to: 1,
                new: &long,
            },
            Op::Write {
                ino: 9,
                offset: 0,
                mode: None,
                data: &long,
            },
        ]);
        for op in ops {
            let raw = encode(op.clone());
            let r = Record::decode(&raw).unwrap();
            assert_eq!((r.time, r.first, r.next, r.ino), (0x11, 0x22, 0x33, 0x44));
            assert_eq!(r.op, op);
        }
    }

    /// A part of a record, or one with more behind it, is an error and no other
    /// record. The data of a write and a target end where the record does: the
    /// log knows its length.
    #[test]
    fn a_damaged_record_is_refused() {
        let corrupt = |raw: &[u8]| matches!(Record::decode(raw), Err(FsError::Corrupt(_)));
        let other =
            |raw: &[u8]| matches!(Record::decode(raw), Err(FsError::IncompatibleFeature(_)));
        for op in one_of_each() {
            let raw = encode(op.clone());
            let rest = match op {
                Op::Write { data, .. } => data.len(),
                Op::Symlink { target, .. } => target.len(),
                _ => 0,
            };
            for len in 0..raw.len() - rest {
                assert!(corrupt(&raw[..len]), "{len} bytes of {op:?}");
            }
            if rest == 0 {
                assert!(corrupt(&[&raw[..], &[0]].concat()), "{op:?}");
            }
            let with = |at: usize, v: u8| {
                let mut raw = raw.clone();
                raw[at] = v;
                raw
            };
            for version in [0, 2, 255] {
                assert!(other(&with(0, version)), "{op:?}");
            }
            for kind in [0, 11, 255] {
                assert!(other(&with(1, kind)), "{op:?}");
            }
            assert!((2..8).all(|at| corrupt(&with(at, 1))), "{op:?}");
            // Any byte with any value: an error or a record, never a panic.
            for at in 0..raw.len() {
                (0..=255).for_each(|v| _ = Record::decode(&with(at, v)));
            }
        }
        let unknown = encode(Op::Setattr {
            ino: 9,
            attrs: SetAttrs::default(),
        });
        assert!([64, 128].iter().all(|bit| {
            let end = unknown.len() - 1;
            corrupt(&[&unknown[..end], &[*bit]].concat())
        }));
        // Neither a mode nor none.
        for (set, mode) in [(2, 0), (0, 1)] {
            let mut raw = encode(Op::Write {
                ino: 9,
                offset: 0,
                mode: None,
                data: b"",
            });
            (raw[56], raw[57]) = (set, mode);
            assert!(corrupt(&raw));
        }
    }
}
