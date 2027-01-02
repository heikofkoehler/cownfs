//! Persistent state WAL (v40-state-partitioning §4.4, step 6).
//!
//! The in-memory state mutation log (§4.3) is also appended to a
//! write-ahead log file. On restart *without* a standby, the server
//! replays the WAL through [`StateManager::apply_record`] instead of
//! forcing clients through reclaim: the storm becomes a local disk read.
//!
//! File format (all integers big-endian):
//! - Header (24 bytes): magic `b"CWAL"` (4) + [`STATE_VERSION`] (1) +
//!   `u32 server_id` + `u32 boot_gen` + 11 reserved bytes. The two numbers
//!   say which process began the file, nothing else: the records hold the
//!   whole IDs, and a process that replays them issues its own.
//! - Then, repeatedly: `u64 seq` + `u32 len` + `len` bytes (encoded
//!   [`StateLogRecord`]) + `u32` CRC32C of all before it.
//!
//! One thread writes the file. It takes all records that wait, in the order
//! of the log, and syncs them together; a request waits for the sync of its
//! record before it is answered. So at a crash only the end of the file can be
//! torn, and nobody was told of what is there.

use crate::state::{StateLogRecord, StateManager, STATE_VERSION};
use churnfs_core::checksum::checksum32;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};

const WAL_MAGIC: &[u8; 4] = b"CWAL";
const WAL_HEADER_LEN: usize = 24;

fn invalid(what: String) -> std::io::Error {
    std::io::Error::new(ErrorKind::InvalidData, what)
}

/// Persistent write-ahead log for state mutations.
pub struct StateWal {
    file: File,
}

/// What [`StateWal::replay`] found.
#[derive(Debug, PartialEq, Eq)]
pub struct Replayed {
    pub records: usize,
    /// Bytes at the end that are no whole record. They are cut off.
    pub torn: u64,
}

impl StateWal {
    /// Open (or create) the WAL at `path`. Returns the (server_id, boot_gen)
    /// from the header, or None if the file has no header yet. The file is as
    /// it was if this fails, for example because of another version.
    pub fn open(path: &Path) -> std::io::Result<(Self, Option<(u32, u32)>)> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        if file.metadata()?.len() < WAL_HEADER_LEN as u64 {
            // New WAL: the caller writes the header, see write_header().
            return Ok((Self { file }, None));
        }
        let mut hdr = [0u8; WAL_HEADER_LEN];
        file.read_exact(&mut hdr)?;
        if &hdr[0..4] != WAL_MAGIC {
            return Err(invalid("not a state WAL".into()));
        }
        if hdr[4] != STATE_VERSION {
            return Err(invalid(format!(
                "open state of version {}, this build reads {STATE_VERSION}: \
                 delete the file or start the build that wrote it",
                hdr[4]
            )));
        }
        let server_id = u32::from_be_bytes(hdr[5..9].try_into().unwrap());
        let boot_gen = u32::from_be_bytes(hdr[9..13].try_into().unwrap());
        Ok((Self { file }, Some((server_id, boot_gen))))
    }

    /// Take up the WAL when a server starts, before the first request: replay
    /// it, or begin it if it is new. `existing`: [`Self::open`] found a header.
    ///
    /// `lost`: the volume may have lost changes that clients were told of, and no
    /// grace period is complete since. Then an old WAL is emptied. With a lock
    /// from it a client would go on in a file that went back in time, and it
    /// would never ask for the lock again, so nobody could refuse it. Without
    /// the WAL all clients reclaim, and get their opens back but not their locks.
    pub fn begin(
        &mut self,
        state: &StateManager,
        existing: bool,
        lost: bool,
    ) -> std::io::Result<Option<Replayed>> {
        if existing && !lost {
            return self.replay(state).map(Some);
        }
        self.write_header(state.server_id(), state.boot_gen())?;
        Ok(None)
    }

    /// Write the header (for a new WAL). Must be called before any record is
    /// written if the WAL was newly created.
    pub fn write_header(&mut self, server_id: u32, boot_gen: u32) -> std::io::Result<()> {
        let mut hdr = [0u8; WAL_HEADER_LEN];
        hdr[0..4].copy_from_slice(WAL_MAGIC);
        hdr[4] = STATE_VERSION;
        hdr[5..9].copy_from_slice(&server_id.to_be_bytes());
        hdr[9..13].copy_from_slice(&boot_gen.to_be_bytes());
        self.file.set_len(0)?;
        self.file.seek(SeekFrom::Start(0))?;
        self.file.write_all(&hdr)?;
        self.file.sync_all()
    }

    /// Replay a WAL that has a header into `state`. What follows the last
    /// whole record is cut off, so that new records come right after it.
    pub fn replay(&mut self, state: &StateManager) -> std::io::Result<Replayed> {
        let len = self.file.metadata()?.len();
        let mut good = WAL_HEADER_LEN as u64;
        self.file.seek(SeekFrom::Start(good))?;
        let mut from = BufReader::new(&self.file);
        let mut records = 0;
        while let Some(frame) = read_frame(&mut from, len - good)? {
            let body = &frame[FRAME_HEAD..frame.len() - 4];
            match StateLogRecord::decode(body) {
                Some((record, used)) if used == body.len() => state.apply_record(&record),
                _ => return Err(invalid(format!("no state record at byte {good}"))),
            }
            records += 1;
            good += frame.len() as u64;
        }
        drop(from);
        let torn = len - good;
        if torn > 0 {
            self.file.set_len(good)?;
            self.file.sync_all()?;
        }
        self.file.seek(SeekFrom::Start(good))?;
        Ok(Replayed { records, torn })
    }
}

/// Number and length of a record.
const FRAME_HEAD: usize = 12;

fn write_frame(out: &mut Vec<u8>, seq: u64, record: &StateLogRecord) {
    let start = out.len();
    let body = record.encode();
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    let sum = checksum32(&out[start..]);
    out.extend_from_slice(&sum.to_be_bytes());
}

/// The next record with all around it, of `left` bytes. None if they do not
/// begin with a whole one.
fn read_frame(from: &mut impl Read, left: u64) -> std::io::Result<Option<Vec<u8>>> {
    if left < FRAME_HEAD as u64 {
        return Ok(None);
    }
    let mut frame = vec![0; FRAME_HEAD];
    from.read_exact(&mut frame)?;
    let len = u32::from_be_bytes(frame[8..].try_into().unwrap()) as u64 + 4;
    if left - (FRAME_HEAD as u64) < len {
        return Ok(None);
    }
    frame.resize(FRAME_HEAD + len as usize, 0);
    from.read_exact(&mut frame[FRAME_HEAD..])?;
    let (content, sum) = frame.split_at(frame.len() - 4);
    Ok((checksum32(content).to_be_bytes() == *sum).then_some(frame))
}

/// Records on their way to the file. Its lock is taken last and never held
/// while the file is written.
pub(crate) struct WalQueue {
    queue: Mutex<Queue>,
    /// For the writer: there is something to do.
    work: Condvar,
    /// For the requests: more is stored.
    stored: Condvar,
}

#[derive(Default)]
struct Queue {
    frames: Vec<u8>,
    /// The newest record in `frames`, or before if that is empty.
    newest: u64,
    /// All up to this one are in the file.
    stored: u64,
    /// The writer has ended after an error.
    failed: bool,
    closed: bool,
    #[cfg(test)]
    syncs: u64,
}

impl WalQueue {
    /// Called in the order of `seq`.
    pub(crate) fn push(&self, seq: u64, record: &StateLogRecord) {
        let mut q = self.queue.lock().unwrap();
        if !q.failed {
            write_frame(&mut q.frames, seq, record);
            q.newest = seq;
            self.work.notify_one();
        }
    }

    /// Returns once the record `seq` is in the file, or the WAL has failed: a
    /// server without it goes on like one that never had it.
    pub(crate) fn wait(&self, seq: u64) {
        let waits = |q: &mut Queue| !q.failed && q.stored < seq;
        let q = self.queue.lock().unwrap();
        drop(self.stored.wait_while(q, waits).unwrap());
    }

    fn write(&self, mut file: File) {
        loop {
            let idle = |q: &mut Queue| q.frames.is_empty() && !q.closed;
            let q = self.queue.lock().unwrap();
            let mut q = self.work.wait_while(q, idle).unwrap();
            if q.frames.is_empty() {
                return;
            }
            let (frames, newest) = (std::mem::take(&mut q.frames), q.newest);
            drop(q);
            let written = file.write_all(&frames).and_then(|()| file.sync_all());
            if written.is_err() {
                // From here on the file misses changes. Replayed, it would
                // bring back what is closed and take the IDs of later opens
                // for expired. Empty, it makes the clients reclaim.
                let emptied = file.set_len(0).and_then(|()| file.sync_all());
                let then = match emptied {
                    Ok(()) => "after a restart clients reclaim what they hold",
                    Err(_) => "delete the file before the next start",
                };
                let e = written.as_ref().unwrap_err();
                eprintln!("state WAL write failed: {e}; it is not used any more, {then}");
            }
            let mut q = self.queue.lock().unwrap();
            #[cfg(test)]
            {
                q.syncs += 1;
            }
            q.failed = written.is_err();
            if q.failed {
                q.frames = Vec::new();
            } else {
                q.stored = newest;
            }
            self.stored.notify_all();
            if q.failed {
                return;
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn syncs(&self) -> u64 {
        self.queue.lock().unwrap().syncs
    }
}

/// The thread that writes the WAL. Dropped, it stores what still waits.
pub(crate) struct WalWriter {
    queue: Arc<WalQueue>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl WalWriter {
    pub(crate) fn start(wal: StateWal) -> Self {
        let queue = Arc::new(WalQueue {
            queue: Mutex::default(),
            work: Condvar::new(),
            stored: Condvar::new(),
        });
        let writes = Arc::clone(&queue);
        let thread = std::thread::spawn(move || writes.write(wal.file));
        WalWriter {
            queue,
            thread: Some(thread),
        }
    }

    pub(crate) fn queue(&self) -> &Arc<WalQueue> {
        &self.queue
    }
}

impl Drop for WalWriter {
    fn drop(&mut self) {
        self.queue.queue.lock().unwrap().closed = true;
        self.queue.work.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nfs4::{StateId, WRITE_LT};
    use crate::slot::FileKey;
    use crate::state::{LockArgs, Locker};
    use std::path::PathBuf;

    fn path(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("wal-{name}-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path
    }

    fn file(volume: u8, ino: u64) -> FileKey {
        let volume = [volume; 16];
        FileKey::live(volume, ino)
    }

    /// A server that writes the WAL at `path`, with a client.
    fn server(path: &Path) -> (StateManager, u64) {
        let (mut wal, existing) = StateWal::open(path).unwrap();
        assert_eq!(existing, None);
        let sm = StateManager::new();
        wal.write_header(sm.server_id(), sm.boot_gen()).unwrap();
        sm.set_wal(wal);
        let (cid, confirm) = sm.setclientid([1; 8], b"c".to_vec(), 0).unwrap();
        sm.confirm(cid, confirm, 0).unwrap();
        (sm, cid)
    }

    fn open(sm: &StateManager, cid: u64, n: u32, f: FileKey) -> StateId {
        let o = sm.open(n, cid, b"o".to_vec(), f, 3, 0, false);
        o.unwrap().stateid
    }

    fn replay(path: &Path) -> (StateManager, StateWal, Replayed) {
        let (mut wal, existing) = StateWal::open(path).unwrap();
        assert!(existing.is_some());
        let sm = StateManager::new();
        let got = wal.replay(&sm).unwrap();
        (sm, wal, got)
    }

    /// Two volumes in one file. Cut anywhere in the last record, all before it
    /// is there, and what the next process writes comes after that.
    #[test]
    fn a_torn_end_is_cut_off() {
        let path = path("torn");
        let (sm, cid) = server(&path);
        open(&sm, cid, 1, file(7, 1));
        open(&sm, cid, 2, file(8, 1));
        let before = std::fs::metadata(&path).unwrap().len();
        let last = open(&sm, cid, 3, file(8, 2));
        drop(sm);
        let all = std::fs::read(&path).unwrap();
        for len in before..=all.len() as u64 {
            std::fs::write(&path, &all[..len as usize]).unwrap();
            let (sm, wal, got) = replay(&path);
            let whole = len == all.len() as u64;
            let torn = if whole { 0 } else { len - before };
            let records = 3 + whole as usize;
            assert_eq!(got, Replayed { records, torn });
            assert_eq!(sm.opens_of(&[7; 16]).len(), 1);
            assert_eq!(sm.opens_of(&[8; 16]).len(), 1 + whole as usize);
            sm.set_wal(wal);
            open(&sm, cid, 4, file(9, 1));
            drop(sm);
            let (sm, _, got) = replay(&path);
            assert_eq!((got.records, got.torn), (records + 1, 0));
            assert_eq!(sm.opens_of(&[9; 16]).len(), 1);
            assert_eq!(sm.find_open(&last).is_some(), whole);
        }
        // A changed byte, as in a page that was not stored.
        let mut bad = all.clone();
        bad[before as usize + 20] ^= 1;
        std::fs::write(&path, &bad).unwrap();
        assert_eq!(replay(&path).2.records, 3);
        let _ = std::fs::remove_file(&path);
    }

    /// A release is in the file when the client hears of it. If its record is cut,
    /// the lock without a range is back and all else is as it was.
    #[test]
    fn a_release_is_stored() {
        let path = path("release");
        let (sm, cid) = server(&path);
        let lock = |ino| {
            let f = file(7, ino);
            let open = open(&sm, cid, ino as u32, f);
            let locker = Locker::New {
                open: &open,
                client: None,
                owner: &[ino as u8],
                seqid: 0,
            };
            let args = LockArgs {
                locker,
                file: f,
                locktype: WRITE_LT,
                offset: 0,
                length: 9,
                reclaim: false,
            };
            sm.lock(None, args).unwrap()
        };
        let (held, idle) = (lock(1), lock(2));
        sm.unlock(None, &idle, 0, 9).unwrap();
        let before = std::fs::metadata(&path).unwrap().len();
        sm.release_owner(cid, &[2]).unwrap();
        let all = std::fs::read(&path).unwrap();
        drop(sm);
        assert!(all.len() as u64 > before);
        for len in before..=all.len() as u64 {
            std::fs::write(&path, &all[..len as usize]).unwrap();
            let (sm, _, got) = replay(&path);
            let whole = len == all.len() as u64;
            assert_eq!(got.records, 6 + whole as usize);
            let locks = sm.locks_of(&[7; 16]).into_iter();
            let mut locks: Vec<_> = locks.map(|l| (l.stateid.other, l.length)).collect();
            locks.sort_by_key(|(_, length)| *length);
            assert_eq!(locks.pop(), Some((held.other, 9)));
            let left = (!whole).then_some((idle.other, 0));
            assert_eq!(locks, Vec::from_iter(left));
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn another_version_is_refused_and_left_alone() {
        let path = path("version");
        let mut old = b"CWAL\x01\0\0\0\x07\0\0\0\x08".to_vec();
        old.resize(60, 3);
        std::fs::write(&path, &old).unwrap();
        let e = StateWal::open(&path).err().unwrap().to_string();
        assert_eq!(
            e,
            "open state of version 1, this build reads 7: \
             delete the file or start the build that wrote it"
        );
        assert_eq!(std::fs::read(&path).unwrap(), old);
        std::fs::write(&path, [9; 60]).unwrap();
        let e = StateWal::open(&path).err().unwrap().to_string();
        assert_eq!(e, "not a state WAL");
        let _ = std::fs::remove_file(&path);
    }

    /// After a loss nothing of the WAL is used, and it stays away: the start after
    /// the next one must not bring it back.
    #[test]
    fn a_loss_empties_the_wal() {
        let path = path("loss");
        let (sm, cid) = server(&path);
        let old = open(&sm, cid, 1, file(7, 1));
        drop(sm);
        let start = |lost| {
            let (mut wal, existing) = StateWal::open(&path).unwrap();
            let sm = StateManager::new();
            let got = wal.begin(&sm, existing.is_some(), lost).unwrap();
            sm.set_wal(wal);
            (sm, got.map(|got| got.records))
        };
        let (sm, got) = start(false);
        assert!(got == Some(2) && sm.find_open(&old).is_some());
        drop(sm);
        let (sm, got) = start(true);
        assert!(got.is_none() && sm.find_open(&old).is_none());
        assert_eq!(sm.client_count(), 0);
        let (cid, confirm) = sm.setclientid([2; 8], b"c".to_vec(), 0).unwrap();
        sm.confirm(cid, confirm, 0).unwrap();
        let new = open(&sm, cid, 1, file(7, 2));
        drop(sm);
        let (sm, got) = start(false);
        assert!(got == Some(2) && sm.find_open(&new).is_some());
        assert!(sm.find_open(&old).is_none());
        drop(sm);
        let _ = std::fs::remove_file(&path);
    }

    /// Requests that wait at the same time share a sync, and each finds its
    /// record in the file when it returns.
    #[test]
    fn requests_share_a_sync() {
        let path = path("group");
        let (sm, cid) = server(&path);
        let first = sm.wal_syncs();
        let sm = Arc::new(sm);
        let threads: Vec<_> = (0..100u32)
            .map(|t| {
                let (sm, path) = (Arc::clone(&sm), path.clone());
                std::thread::spawn(move || {
                    for i in 0..5u64 {
                        let f = file(t as u8, i);
                        let owner = t.to_be_bytes().to_vec();
                        let o = sm.open(i as u32, cid, owner, f, 3, 0, false).unwrap();
                        let stored = std::fs::read(&path).unwrap();
                        let other = o.stateid.other;
                        assert!(stored.windows(12).any(|w| w == other));
                    }
                })
            })
            .collect();
        threads.into_iter().for_each(|t| t.join().unwrap());
        let syncs = sm.wal_syncs() - first;
        println!("{syncs} syncs for 500 records");
        assert!(syncs < 400, "{syncs} syncs for 500 records");
        drop(sm);
        assert_eq!(replay(&path).2.records, 501);
        let _ = std::fs::remove_file(&path);
    }

    /// A write fails: the server goes on without the WAL, and does not make its
    /// requests wait.
    #[test]
    fn a_failed_write_ends_the_wal() {
        let path = path("failed");
        std::fs::write(&path, b"").unwrap();
        let sm = StateManager::new();
        // Not open for writing.
        sm.set_wal(StateWal {
            file: File::open(&path).unwrap(),
        });
        let (cid, confirm) = sm.setclientid([1; 8], b"c".to_vec(), 0).unwrap();
        sm.confirm(cid, confirm, 0).unwrap();
        let id = open(&sm, cid, 1, file(1, 1));
        sm.close(&id, 2).unwrap();
        assert_eq!(sm.wal_syncs(), 1);
        let _ = std::fs::remove_file(&path);
    }
}
