//! A disk for the local log of a test. It is in memory and keeps no zeros, so
//! many tests can have one. The test decides when a sync of the log ends, and
//! how. (`local_log::sim` has a disk that forgets what was not synced; it takes
//! 600 MB.)
#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{Error, ErrorKind, Result};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use churnfs_object::local_log::{Disk, DiskFile, LocalLog, LogDir, LogNotify, LogOptions};

const PAGE: usize = 4096;

#[derive(Default)]
struct Content {
    len: u64,
    pages: BTreeMap<u64, [u8; PAGE]>,
}

#[derive(Default)]
struct State {
    files: HashMap<String, Arc<Mutex<Content>>>,
    held: bool,
    /// Syncs of segments that have begun, and that have ended.
    begun: u64,
    ended: u64,
    broken: bool,
    full: bool,
    panics: bool,
}

#[derive(Clone)]
pub struct LogDisk {
    inner: Arc<(Mutex<State>, Condvar)>,
    started: Instant,
}

impl LogDisk {
    pub fn new() -> LogDisk {
        LogDisk {
            inner: Arc::default(),
            started: Instant::now(),
        }
    }

    /// The log on it, which tells `notify`.
    pub fn log(&self, notify: Arc<dyn LogNotify>) -> Arc<LocalLog> {
        let options = LogOptions {
            size: 256 << 20,
            may_vanish: true,
        };
        let dir = LogDir::on(Arc::new(self.clone()), &options).unwrap();
        Arc::new(dir.recover(None, notify).unwrap().0)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.inner.0.lock().unwrap()
    }

    fn set(&self, f: impl FnOnce(&mut State)) {
        f(&mut self.state());
        self.inner.1.notify_all();
    }

    /// From now on no sync of the log ends.
    pub fn hold(&self) {
        self.set(|s| s.held = true);
    }

    pub fn let_go(&self) {
        self.set(|s| s.held = false);
    }

    /// The next sync fails, and all later ones.
    pub fn break_down(&self) {
        self.set(|s| s.broken = true);
    }

    /// The thread that writes the log dies in its next sync.
    pub fn panic(&self) {
        self.set(|s| s.panics = true);
    }

    /// No space for new segments.
    pub fn set_full(&self, full: bool) {
        self.set(|s| s.full = full);
    }

    /// Syncs that have begun, and that have ended.
    pub fn syncs(&self) -> (u64, u64) {
        let s = self.state();
        (s.begun, s.ended)
    }

    fn file(&self, name: &str) -> Result<Arc<Mutex<Content>>> {
        let file = self.state().files.get(name).cloned();
        file.ok_or_else(|| Error::from(ErrorKind::NotFound))
    }

    fn handle(&self, name: &str, content: Arc<Mutex<Content>>) -> Box<dyn DiskFile> {
        Box::new(Handle {
            disk: self.clone(),
            content,
            // By another name it is not in use yet.
            segment: name.starts_with("log-"),
        })
    }
}

impl Disk for LogDisk {
    fn list(&self) -> Result<Vec<String>> {
        Ok(self.state().files.keys().cloned().collect())
    }

    fn open(&self, name: &str) -> Result<Box<dyn DiskFile>> {
        Ok(self.handle(name, self.file(name)?))
    }

    fn create(&self, name: &str) -> Result<Box<dyn DiskFile>> {
        let content = Arc::default();
        {
            let mut s = self.state();
            if s.full {
                return Err(ErrorKind::StorageFull.into());
            }
            if s.files.contains_key(name) {
                return Err(ErrorKind::AlreadyExists.into());
            }
            s.files.insert(name.to_string(), Arc::clone(&content));
        }
        Ok(self.handle(name, content))
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        let mut s = self.state();
        let file = s.files.remove(from).ok_or(ErrorKind::NotFound)?;
        s.files.insert(to.to_string(), file);
        Ok(())
    }

    fn remove(&self, name: &str) -> Result<()> {
        let gone = self.state().files.remove(name);
        gone.map(drop).ok_or(ErrorKind::NotFound.into())
    }

    fn sync_dir(&self) -> Result<()> {
        Ok(())
    }

    fn now(&self) -> Duration {
        self.started.elapsed()
    }

    fn beside(&self, job: Box<dyn FnOnce() + Send>) {
        std::thread::spawn(job);
    }
}

struct Handle {
    disk: LogDisk,
    content: Arc<Mutex<Content>>,
    segment: bool,
}

impl DiskFile for Handle {
    fn len(&self) -> Result<u64> {
        Ok(self.content.lock().unwrap().len)
    }

    fn read_past_cache(&self, pos: u64, buf: &mut [u8]) -> Result<usize> {
        let c = self.content.lock().unwrap();
        let n = buf.len().min(c.len.saturating_sub(pos) as usize);
        buf[..n].fill(0);
        for (at, page) in c.pages.range(pos / PAGE as u64..) {
            let Some(from) = (at * PAGE as u64).checked_sub(pos).map(|f| f as usize) else {
                continue;
            };
            if from >= n {
                break;
            }
            let end = n.min(from + PAGE);
            buf[from..end].copy_from_slice(&page[..end - from]);
        }
        Ok(n)
    }

    fn write_at(&self, pos: u64, data: &[u8]) -> Result<()> {
        assert_eq!(pos % PAGE as u64, 0);
        let mut c = self.content.lock().unwrap();
        for (i, part) in data.chunks(PAGE).enumerate() {
            let at = pos / PAGE as u64 + i as u64;
            // Not byte by byte: a build for tests needs 130 ms for a segment then.
            if *part == [0; PAGE][..part.len()] && !c.pages.contains_key(&at) {
                continue;
            }
            c.pages.entry(at).or_insert([0; PAGE])[..part.len()].copy_from_slice(part);
        }
        c.len = c.len.max(pos + data.len() as u64);
        Ok(())
    }

    fn sync(&self) -> Result<()> {
        if !self.segment {
            return Ok(());
        }
        let (lock, changed) = &*self.disk.inner;
        let mut s = lock.lock().unwrap();
        s.begun += 1;
        while s.held && !s.panics {
            s = changed.wait(s).unwrap();
        }
        if s.panics {
            drop(s);
            panic!("the disk of the test ends this thread");
        }
        s.ended += 1;
        match s.broken {
            true => Err(Error::other("the disk of the test is broken")),
            false => Ok(()),
        }
    }
}
