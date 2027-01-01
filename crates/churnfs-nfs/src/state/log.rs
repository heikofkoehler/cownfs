//! The log of state changes: its records, and what a standby reads of it.

use super::*;

/// State mutation log record (v40-state-partitioning §4.3, step 4).
/// Every state *mutation* appends one of these to the in-memory log;
/// a standby tails the log and applies the records to stay warm.
/// Lease renewals are deliberately not logged.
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
        share_access: u32,
        share_deny: u32,
        stateid: StateId,
        seqid: u32,
    },
    Close {
        stateid: StateId,
    },
    OpenDowngrade {
        stateid: StateId,
        share_access: u32,
        share_deny: u32,
        seqid: u32,
    },
    Lock {
        clientid: u64,
        owner: Vec<u8>,
        file: FileKey,
        offset: u64,
        length: u64,
        locktype: u32,
        stateid: StateId,
        seqid: u32,
    },
    Unlock {
        stateid: StateId,
        offset: u64,
        length: u64,
        seqid: u32,
    },
}

/// Maximum log records retained in memory. A standby that falls more than
/// this far behind must resync (not implemented in v1; it errors).
pub(super) const MAX_LOG_RECORDS: usize = 1_000_000;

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
        }
    }

    /// Encode to a byte vector (simple binary format for the tail stream).
    /// A file is only its inode number: the format does not name the volume
    /// yet, which is right only while a process serves one.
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
                file,
                share_access,
                share_deny,
                stateid,
                seqid,
            } => {
                u64b(&mut out, *clientid);
                bytes(&mut out, owner);
                u64b(&mut out, file.ino);
                u32b(&mut out, *share_access);
                u32b(&mut out, *share_deny);
                sid(&mut out, stateid);
                u32b(&mut out, *seqid);
            }
            StateLogRecord::Close { stateid } => {
                sid(&mut out, stateid);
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
            StateLogRecord::Lock {
                clientid,
                owner,
                file,
                offset,
                length,
                locktype,
                stateid,
                seqid,
            } => {
                u64b(&mut out, *clientid);
                bytes(&mut out, owner);
                u64b(&mut out, file.ino);
                u64b(&mut out, *offset);
                u64b(&mut out, *length);
                u32b(&mut out, *locktype);
                sid(&mut out, stateid);
                u32b(&mut out, *seqid);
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
        }
        out
    }

    /// Decode from a byte slice. `volume`: the volume the files are in.
    /// Returns (record, bytes_consumed).
    pub fn decode(buf: &[u8], volume: [u8; 16]) -> Option<(Self, usize)> {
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
                let file = FileKey {
                    volume,
                    ino: u64b(buf, &mut pos)?,
                };
                let share_access = u32b(buf, &mut pos)?;
                let share_deny = u32b(buf, &mut pos)?;
                let stateid = sid(buf, &mut pos)?;
                let seqid = u32b(buf, &mut pos)?;
                StateLogRecord::Open {
                    clientid,
                    owner,
                    file,
                    share_access,
                    share_deny,
                    stateid,
                    seqid,
                }
            }
            4 => {
                let stateid = sid(buf, &mut pos)?;
                StateLogRecord::Close { stateid }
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
                let file = FileKey {
                    volume,
                    ino: u64b(buf, &mut pos)?,
                };
                let offset = u64b(buf, &mut pos)?;
                let length = u64b(buf, &mut pos)?;
                let locktype = u32b(buf, &mut pos)?;
                let stateid = sid(buf, &mut pos)?;
                let seqid = u32b(buf, &mut pos)?;
                StateLogRecord::Lock {
                    clientid,
                    owner,
                    file,
                    offset,
                    length,
                    locktype,
                    stateid,
                    seqid,
                }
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
}

impl StateLog {
    pub(super) fn new() -> Self {
        StateLog {
            records: std::collections::VecDeque::new(),
            next_seq: 1,
            keep: false,
        }
    }

    /// Append a record, returning its sequence number.
    pub(super) fn append(&mut self, record: &StateLogRecord) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        if !self.keep {
            return seq;
        }
        self.records.push_back((seq, record.clone()));
        while self.records.len() > MAX_LOG_RECORDS {
            self.records.pop_front();
        }
        seq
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
    /// Append a mutation record to the state log. Returns the sequence number.
    /// Called by the primary on every state mutation; the standby tails these.
    /// If a persistent WAL is attached (§4.4 step 6), the record is also
    /// fsynced to the WAL before returning.
    pub(super) fn log_append(&self, record: StateLogRecord) -> u64 {
        let seq = self.log.lock().unwrap().append(&record);
        if let Some(wal) = self.wal.lock().unwrap().as_mut() {
            if let Err(e) = wal.append(seq, &record) {
                eprintln!("state WAL append failed: {e}");
            }
        }
        seq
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

    /// Attach a persistent state WAL (§4.4 step 6). From this point, every
    /// log_append is also fsynced to the WAL.
    pub fn set_wal(&self, wal: crate::state_wal::StateWal) {
        *self.wal.lock().unwrap() = Some(wal);
    }
}
