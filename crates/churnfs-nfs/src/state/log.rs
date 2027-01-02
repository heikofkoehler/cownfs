//! The log of state changes: its records, and what a standby reads of it.

use super::*;
use crate::state_wal::{StateWal, WalQueue, WalWriter};

/// State mutation log record (v40-state-partitioning §4.3, step 4).
/// Every state *mutation* appends one of these to the in-memory log;
/// a standby tails the log and applies the records to stay warm.
/// Lease renewals are deliberately not logged.
///
/// Three formats hold these records: the move blob, the file of `--state-wal`
/// and the stream to a standby. Each says [`STATE_VERSION`].
#[derive(Debug, Clone)]
pub enum StateLogRecord {
    ClientConfirmed {
        clientid: u64,
        verifier: [u8; 8],
        name: Vec<u8>,
    },
    ClientExpired {
        clientid: u64,
    },
    Open {
        clientid: u64,
        owner: Vec<u8>,
        file: FileKey,
        modes: Modes,
        stateid: StateId,
        /// Of the last step of the owner.
        seqid: u32,
        /// If that step was the OPEN of this file.
        answer: Option<OpenAnswer>,
    },
    /// The locks that name this open end too. Also of an open that was taken
    /// back: `seqid`, the number of the last step of the owner, is then not ahead
    /// of the one before.
    Close {
        stateid: StateId,
        seqid: u32,
    },
    /// With the state ID after the step.
    OpenDowngrade {
        stateid: StateId,
        share_access: u32,
        share_deny: u32,
        seqid: u32,
    },
    /// The owner has this range too now, with this type: its earlier ranges in
    /// the file stay but for what the new one covers. Length 0, only in an
    /// export: it has this lock and no range.
    Lock(LockRecord),
    /// This range is unlocked, whatever the owner had locked of it. The lock
    /// stays, also without a range. With the state ID after the step.
    Unlock {
        stateid: StateId,
        offset: u64,
        length: u64,
        seqid: u32,
    },
    /// The client does not use this lock owner any more: it is not known, and has
    /// no lock.
    ReleaseOwner {
        clientid: u64,
        owner: Vec<u8>,
    },
}

/// Maximum log records retained in memory. A standby that falls more than
/// this far behind must resync (not implemented in v1; it errors).
pub(super) const MAX_LOG_RECORDS: usize = 1_000_000;

/// Version of the encoded records. 1 did not name the volume of a file, 2
/// neither the modes of each OPEN nor its answer, in 3 a lock owner had one
/// range, in 4 a lock went with its last range and stayed after CLOSE, 5 had the
/// snapshot of a file in the high half of its number, and 6 did not say that a
/// lock owner was released.
pub const STATE_VERSION: u8 = 7;

impl StateLogRecord {
    /// Discriminant for the wire format.
    fn tag(&self) -> u8 {
        match self {
            StateLogRecord::ClientConfirmed { .. } => 1,
            StateLogRecord::ClientExpired { .. } => 2,
            StateLogRecord::Open { .. } => 3,
            StateLogRecord::Close { .. } => 4,
            StateLogRecord::OpenDowngrade { .. } => 5,
            StateLogRecord::Lock { .. } => 6,
            StateLogRecord::Unlock { .. } => 7,
            StateLogRecord::ReleaseOwner { .. } => 8,
        }
    }

    /// The file that an open or a lock is for. The other records name what an
    /// earlier one has introduced.
    pub(crate) fn file(&self) -> Option<&FileKey> {
        match self {
            StateLogRecord::Open { file, .. } => Some(file),
            StateLogRecord::Lock(lock) => Some(&lock.file),
            _ => None,
        }
    }

    /// Encode to a byte vector, see docs/storage-layout.md. A change of the
    /// format needs a new [`STATE_VERSION`].
    pub fn encode(&self) -> Vec<u8> {
        fn u64b(out: &mut Vec<u8>, v: u64) {
            out.extend_from_slice(&v.to_be_bytes());
        }
        fn u32b(out: &mut Vec<u8>, v: u32) {
            out.extend_from_slice(&v.to_be_bytes());
        }
        fn bytes(out: &mut Vec<u8>, b: &[u8]) {
            u32b(out, b.len() as u32);
            out.extend_from_slice(b);
        }
        fn sid(out: &mut Vec<u8>, s: &StateId) {
            out.extend_from_slice(&s.seqid.to_be_bytes());
            out.extend_from_slice(&s.other);
        }
        fn file(out: &mut Vec<u8>, f: &FileKey) {
            out.extend_from_slice(&f.volume);
            u32b(out, f.snap);
            u64b(out, f.ino);
        }
        let mut out = Vec::new();
        out.push(self.tag());
        match self {
            StateLogRecord::ClientConfirmed {
                clientid,
                verifier,
                name,
            } => {
                u64b(&mut out, *clientid);
                out.extend_from_slice(verifier);
                bytes(&mut out, name);
            }
            StateLogRecord::ClientExpired { clientid } => {
                u64b(&mut out, *clientid);
            }
            StateLogRecord::Open {
                clientid,
                owner,
                file: f,
                modes,
                stateid,
                seqid,
                answer,
            } => {
                u64b(&mut out, *clientid);
                bytes(&mut out, owner);
                file(&mut out, f);
                out.extend_from_slice(&modes.0.to_be_bytes());
                sid(&mut out, stateid);
                u32b(&mut out, *seqid);
                out.push(answer.is_some() as u8);
                if let Some(a) = answer {
                    u64b(&mut out, a.request);
                    u64b(&mut out, a.before);
                    u64b(&mut out, a.after);
                    out.push(a.atomic as u8);
                    a.attrset.iter().for_each(|w| u32b(&mut out, *w));
                    u32b(&mut out, a.snap);
                    u64b(&mut out, a.ino);
                    out.push(a.synced as u8);
                }
            }
            StateLogRecord::Close { stateid, seqid } => {
                sid(&mut out, stateid);
                u32b(&mut out, *seqid);
            }
            StateLogRecord::OpenDowngrade {
                stateid,
                share_access,
                share_deny,
                seqid,
            } => {
                sid(&mut out, stateid);
                u32b(&mut out, *share_access);
                u32b(&mut out, *share_deny);
                u32b(&mut out, *seqid);
            }
            StateLogRecord::Lock(lock) => {
                u64b(&mut out, lock.clientid);
                bytes(&mut out, &lock.owner);
                file(&mut out, &lock.file);
                u64b(&mut out, lock.offset);
                u64b(&mut out, lock.length);
                u32b(&mut out, lock.locktype);
                sid(&mut out, &lock.stateid);
                u32b(&mut out, lock.seqid);
                out.extend_from_slice(&lock.open);
            }
            StateLogRecord::Unlock {
                stateid,
                offset,
                length,
                seqid,
            } => {
                sid(&mut out, stateid);
                u64b(&mut out, *offset);
                u64b(&mut out, *length);
                u32b(&mut out, *seqid);
            }
            StateLogRecord::ReleaseOwner { clientid, owner } => {
                u64b(&mut out, *clientid);
                bytes(&mut out, owner);
            }
        }
        out
    }

    /// Decode from a byte slice. Returns (record, bytes_consumed).
    pub fn decode(buf: &[u8]) -> Option<(Self, usize)> {
        if buf.is_empty() {
            return None;
        }
        let tag = buf[0];
        let mut pos = 1usize;
        let u64b = |buf: &[u8], pos: &mut usize| -> Option<u64> {
            if buf.len() < *pos + 8 {
                return None;
            }
            let v = u64::from_be_bytes(buf[*pos..*pos + 8].try_into().ok()?);
            *pos += 8;
            Some(v)
        };
        let u32b = |buf: &[u8], pos: &mut usize| -> Option<u32> {
            if buf.len() < *pos + 4 {
                return None;
            }
            let v = u32::from_be_bytes(buf[*pos..*pos + 4].try_into().ok()?);
            *pos += 4;
            Some(v)
        };
        let bytes = |buf: &[u8], pos: &mut usize| -> Option<Vec<u8>> {
            let len = u32b(buf, pos)? as usize;
            if buf.len() < *pos + len {
                return None;
            }
            let v = buf[*pos..*pos + len].to_vec();
            *pos += len;
            Some(v)
        };
        let sid = |buf: &[u8], pos: &mut usize| -> Option<StateId> {
            let seqid = u32b(buf, pos)?;
            if buf.len() < *pos + 12 {
                return None;
            }
            let mut other = [0u8; 12];
            other.copy_from_slice(&buf[*pos..*pos + 12]);
            *pos += 12;
            Some(StateId { seqid, other })
        };
        let file = |buf: &[u8], pos: &mut usize| -> Option<FileKey> {
            let volume = buf.get(*pos..*pos + 16)?.try_into().ok()?;
            *pos += 16;
            let snap = u32b(buf, pos)?;
            let ino = u64b(buf, pos)?;
            Some(FileKey { volume, snap, ino })
        };
        let flag = |buf: &[u8], pos: &mut usize| -> Option<bool> {
            let v = match buf.get(*pos)? {
                0 => false,
                1 => true,
                _ => return None,
            };
            *pos += 1;
            Some(v)
        };
        let rec = match tag {
            1 => {
                let clientid = u64b(buf, &mut pos)?;
                if buf.len() < pos + 8 {
                    return None;
                }
                let mut verifier = [0u8; 8];
                verifier.copy_from_slice(&buf[pos..pos + 8]);
                pos += 8;
                let name = bytes(buf, &mut pos)?;
                StateLogRecord::ClientConfirmed {
                    clientid,
                    verifier,
                    name,
                }
            }
            2 => {
                let clientid = u64b(buf, &mut pos)?;
                StateLogRecord::ClientExpired { clientid }
            }
            3 => {
                let clientid = u64b(buf, &mut pos)?;
                let owner = bytes(buf, &mut pos)?;
                let file = file(buf, &mut pos)?;
                let modes = buf.get(pos..pos + 2)?.try_into().ok()?;
                let modes = Modes(u16::from_be_bytes(modes));
                pos += 2;
                let stateid = sid(buf, &mut pos)?;
                let seqid = u32b(buf, &mut pos)?;
                let answer = match flag(buf, &mut pos)? {
                    false => None,
                    true => Some(OpenAnswer {
                        request: u64b(buf, &mut pos)?,
                        before: u64b(buf, &mut pos)?,
                        after: u64b(buf, &mut pos)?,
                        atomic: flag(buf, &mut pos)?,
                        attrset: [u32b(buf, &mut pos)?, u32b(buf, &mut pos)?],
                        snap: u32b(buf, &mut pos)?,
                        ino: u64b(buf, &mut pos)?,
                        synced: flag(buf, &mut pos)?,
                    }),
                };
                StateLogRecord::Open {
                    clientid,
                    owner,
                    file,
                    modes,
                    stateid,
                    seqid,
                    answer,
                }
            }
            4 => {
                let stateid = sid(buf, &mut pos)?;
                let seqid = u32b(buf, &mut pos)?;
                StateLogRecord::Close { stateid, seqid }
            }
            5 => {
                let stateid = sid(buf, &mut pos)?;
                let share_access = u32b(buf, &mut pos)?;
                let share_deny = u32b(buf, &mut pos)?;
                let seqid = u32b(buf, &mut pos)?;
                StateLogRecord::OpenDowngrade {
                    stateid,
                    share_access,
                    share_deny,
                    seqid,
                }
            }
            6 => {
                let clientid = u64b(buf, &mut pos)?;
                let owner = bytes(buf, &mut pos)?;
                let file = file(buf, &mut pos)?;
                let offset = u64b(buf, &mut pos)?;
                let length = u64b(buf, &mut pos)?;
                let locktype = u32b(buf, &mut pos)?;
                let stateid = sid(buf, &mut pos)?;
                let seqid = u32b(buf, &mut pos)?;
                let open = buf.get(pos..pos + 12)?.try_into().ok()?;
                pos += 12;
                StateLogRecord::Lock(LockRecord {
                    clientid,
                    owner,
                    file,
                    offset,
                    length,
                    locktype,
                    stateid,
                    seqid,
                    open,
                })
            }
            7 => {
                let stateid = sid(buf, &mut pos)?;
                let offset = u64b(buf, &mut pos)?;
                let length = u64b(buf, &mut pos)?;
                let seqid = u32b(buf, &mut pos)?;
                StateLogRecord::Unlock {
                    stateid,
                    offset,
                    length,
                    seqid,
                }
            }
            8 => {
                let clientid = u64b(buf, &mut pos)?;
                let owner = bytes(buf, &mut pos)?;
                StateLogRecord::ReleaseOwner { clientid, owner }
            }
            _ => return None,
        };
        Some((rec, pos))
    }
}

/// In-memory state mutation log.
pub(super) struct StateLog {
    /// (sequence number, record), in order. Sequence numbers start at 1.
    /// Without gaps, and empty until `keep`.
    pub(super) records: std::collections::VecDeque<(u64, StateLogRecord)>,
    pub(super) next_seq: u64,
    /// See [`StateManager::keep_log`].
    pub(super) keep: bool,
    /// See [`StateManager::set_wal`].
    wal: Option<WalWriter>,
}

/// A change that is in the log.
#[must_use]
pub(super) struct Logged(Option<(Arc<WalQueue>, u64)>);

impl Logged {
    /// Returns once the change is in the file of `--state-wal`, if there is
    /// one. Called with no lock held and before a client hears of the change.
    pub(super) fn wait(self) {
        if let Some((wal, seq)) = self.0 {
            wal.wait(seq);
        }
    }
}

impl StateLog {
    pub(super) fn new() -> Self {
        StateLog {
            records: std::collections::VecDeque::new(),
            next_seq: 1,
            keep: false,
            wal: None,
        }
    }

    pub(super) fn append(&mut self, record: StateLogRecord) -> Logged {
        let seq = self.next_seq;
        self.next_seq += 1;
        let wal = self.wal.as_ref().map(|w| {
            w.queue().push(seq, &record);
            (Arc::clone(w.queue()), seq)
        });
        if self.keep {
            self.records.push_back((seq, record));
            while self.records.len() > MAX_LOG_RECORDS {
                self.records.pop_front();
            }
        }
        Logged(wal)
    }

    /// The newest change.
    fn newest(&self) -> Logged {
        let seq = self.next_seq - 1;
        Logged(self.wal.as_ref().map(|w| (Arc::clone(w.queue()), seq)))
    }

    /// Oldest retained sequence number, or next_seq if empty.
    pub(super) fn oldest_seq(&self) -> u64 {
        self.records
            .front()
            .map(|(s, _)| *s)
            .unwrap_or(self.next_seq)
    }
}

impl StateManager {
    /// Appends a change to the state log, which the standby tails and
    /// `--state-wal` stores. Called with the locks held that made the change.
    /// What a client is told waits for the result, after they are released.
    pub(super) fn log_append(&self, record: StateLogRecord) -> Logged {
        self.log.lock().unwrap().append(record)
    }

    /// For the answer to a request that comes again: what the first one changed
    /// is in the log, but perhaps not stored yet.
    pub(super) fn logged_so_far(&self) -> Logged {
        self.log.lock().unwrap().newest()
    }

    #[cfg(test)]
    pub(crate) fn wal_syncs(&self) -> u64 {
        let log = self.log.lock().unwrap();
        log.wal.as_ref().map_or(0, |w| w.queue().syncs())
    }

    /// Keep the records of the state log from now on, for a standby to tail.
    /// Without this they are only counted. A standby that asks for an older
    /// one is told that it is too far behind.
    pub fn keep_log(&self) {
        self.log.lock().unwrap().keep = true;
    }

    /// Read log records with seq >= `from_seq`. Returns (records, oldest_seq).
    /// If `from_seq` is older than the oldest retained record, returns an
    /// error (the tailer has fallen too far behind).
    pub fn log_since(&self, from_seq: u64) -> Result<(Vec<(u64, StateLogRecord)>, u64), NfsError> {
        let log = self.log.lock().unwrap();
        let oldest = log.oldest_seq();
        if from_seq < oldest {
            return Err(NfsError::Status(NFS4ERR_INVAL));
        }
        // A tail server asks every few milliseconds: do not look at them all.
        let start = (from_seq - oldest).min(log.records.len() as u64) as usize;
        let out: Vec<_> = log.records.range(start..).cloned().collect();
        Ok((out, oldest))
    }

    /// Current log sequence number (next to be assigned).
    pub fn log_next_seq(&self) -> u64 {
        self.log.lock().unwrap().next_seq
    }

    /// Oldest retained log sequence number (for the tail server).
    pub fn log_oldest_seq(&self) -> u64 {
        self.log.lock().unwrap().oldest_seq()
    }

    /// Attach a persistent state WAL (§4.4 step 6): every change from here on
    /// goes there too. Starts the one thread that writes it.
    pub fn set_wal(&self, wal: StateWal) {
        self.log.lock().unwrap().wal = Some(WalWriter::start(wal));
    }
}
