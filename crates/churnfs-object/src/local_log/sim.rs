//! A simulated disk for tests: it keeps apart what was synced and what was not,
//! for each sector of data, the length and the names of files.
//!
//! [`SimDisk::power_cut`] keeps what was synced and any part of the rest, and
//! [`SimDisk::process_dies`] keeps everything that the system had in memory. A
//! call can fail, or be the one at which the machine stops. After a failed sync
//! the system shows data that the disk does not have and never will, as Linux
//! does. Reads past the cache then show the disk, or still the memory as on
//! macOS ([`SimDisk::cache_shines_through`]).
//!
//! Only for tests: the module exists with the feature `sparse-mem`, which only
//! dev-dependencies and the fuzz targets turn on.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::{Disk, DiskFile};

/// What a disk writes in one piece.
pub const SECTOR: usize = 512;

/// A small generator of random numbers, so that a seed repeats a run.
#[derive(Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed)
    }
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    /// A number below `n`.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    pub fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

#[derive(Clone, Default)]
struct Inode {
    /// What programs see.
    memory: Vec<u8>,
    disk: Vec<u8>,
    /// Sectors that a sync has to write.
    dirty: BTreeSet<usize>,
    /// The length has to be written.
    resized: bool,
}

#[derive(Clone)]
enum NameChange {
    Create(String, usize),
    /// Names the file too: what reaches the disk is the new name of this file,
    /// not of whatever had the old one.
    Rename(String, String, usize),
    Remove(String),
}

fn apply(names: &mut BTreeMap<String, usize>, change: &NameChange) {
    match change {
        NameChange::Create(name, inode) => {
            names.insert(name.clone(), *inode);
        }
        NameChange::Rename(from, to, inode) => {
            if names.get(from) == Some(inode) {
                names.remove(from);
            }
            names.insert(to.clone(), *inode);
        }
        NameChange::Remove(name) => {
            names.remove(name);
        }
    }
}

/// What goes wrong at a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trouble {
    /// The call fails. A write or sync has done a part of its work.
    Fails,
    /// There is no space. Only for calls that need some.
    Full,
    /// The machine or the process stops before, during or after the call. All
    /// later calls fail until [`SimDisk::power_cut`] or
    /// [`SimDisk::process_dies`].
    Stops,
}

/// A whole disk at one moment, to put it back later.
#[derive(Clone)]
pub struct Copy {
    inodes: Vec<Inode>,
    names: BTreeMap<String, usize>,
}

struct Inner {
    inodes: Vec<Inode>,
    names: BTreeMap<String, usize>,
    disk_names: BTreeMap<String, usize>,
    /// Changes of names that no sync of the directory has covered.
    pending: Vec<NameChange>,
    rng: Rng,
    now: Duration,
    sync_takes: Duration,
    calls: u64,
    writes: u64,
    syncs: u64,
    trouble: Option<(u64, Trouble)>,
    stopped: bool,
    /// Space for new files is gone.
    full: bool,
    shines_through: bool,
    /// A sync has failed since the disk was made.
    sync_failed: bool,
    log: bool,
}

#[derive(Clone)]
pub struct SimDisk(Arc<Mutex<Inner>>);

enum Now {
    Work,
    /// Do a part of it, then fail.
    Part(io::Error),
}

impl Inner {
    /// Counts a call and says what happens to it.
    fn call(&mut self, what: &str, changes: bool) -> io::Result<Now> {
        if self.stopped {
            return Err(io::Error::other("the machine has stopped"));
        }
        if self.log {
            eprintln!("disk call {}: {what}", self.calls);
        }
        let here = self.calls;
        self.calls += u64::from(changes);
        match self.trouble {
            Some((at, trouble)) if changes && at == here => {
                self.trouble = None;
                Ok(Now::Part(match trouble {
                    Trouble::Fails => io::Error::from_raw_os_error(libc::EIO),
                    Trouble::Full => io::Error::from_raw_os_error(libc::ENOSPC),
                    Trouble::Stops => {
                        self.stopped = true;
                        io::Error::other("the machine stops")
                    }
                }))
            }
            _ => Ok(Now::Work),
        }
    }

    fn name(&mut self, change: NameChange, what: &str) -> io::Result<()> {
        let now = self.call(what, true)?;
        // A call that fails may have been done all the same.
        if matches!(now, Now::Work) || self.rng.one_in(2) {
            apply(&mut self.names, &change);
            self.pending.push(change);
        }
        match now {
            Now::Work => Ok(()),
            Now::Part(e) => Err(e),
        }
    }

    fn find(&self, name: &str) -> io::Result<usize> {
        self.names
            .get(name)
            .copied()
            .ok_or_else(|| io::Error::from_raw_os_error(libc::ENOENT))
    }
}

impl Inode {
    /// Writes sector `n` to the disk, which may make the file longer there.
    fn flush(&mut self, n: usize) {
        let from = n * SECTOR;
        let to = (from + SECTOR).min(self.memory.len());
        if self.disk.len() < to {
            self.disk.resize(to, 0);
        }
        self.disk[from..to].copy_from_slice(&self.memory[from..to]);
    }
}

impl SimDisk {
    pub fn new(seed: u64) -> SimDisk {
        SimDisk(Arc::new(Mutex::new(Inner {
            inodes: Vec::new(),
            names: BTreeMap::new(),
            disk_names: BTreeMap::new(),
            pending: Vec::new(),
            rng: Rng::new(seed),
            now: Duration::ZERO,
            sync_takes: Duration::from_millis(3),
            calls: 0,
            writes: 0,
            syncs: 0,
            trouble: None,
            stopped: false,
            full: false,
            shines_through: false,
            sync_failed: false,
            log: false,
        })))
    }

    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.0.lock().unwrap()
    }

    /// Reads past the cache show what is in memory, also after a failed sync.
    pub fn cache_shines_through(&self, yes: bool) {
        self.inner().shines_through = yes;
    }

    /// Trouble at call number `at`, counted from now on. Only calls that change
    /// or sync something count.
    pub fn trouble(&self, at: u64, what: Trouble) {
        let mut d = self.inner();
        d.trouble = Some((d.calls + at, what));
    }

    pub fn set_full(&self, full: bool) {
        self.inner().full = full;
    }

    pub fn print_calls(&self) {
        self.inner().log = true;
    }

    pub fn calls(&self) -> u64 {
        self.inner().calls
    }
    pub fn writes(&self) -> u64 {
        self.inner().writes
    }
    pub fn syncs(&self) -> u64 {
        self.inner().syncs
    }
    pub fn stopped(&self) -> bool {
        self.inner().stopped
    }
    pub fn a_sync_has_failed(&self) -> bool {
        self.inner().sync_failed
    }
    pub fn pass(&self, time: Duration) {
        self.inner().now += time;
    }

    /// The machine loses power and starts again. What was synced is there, and
    /// of everything else any part.
    pub fn power_cut(&self) {
        let d = &mut *self.inner();
        let mut names = d.disk_names.clone();
        for change in std::mem::take(&mut d.pending) {
            if d.rng.one_in(2) {
                apply(&mut names, &change);
            }
        }
        // All, none or some: an even mix hides the two ends.
        let mood = d.rng.below(4);
        for inode in &mut d.inodes {
            for n in std::mem::take(&mut inode.dirty) {
                if n * SECTOR < inode.memory.len() && (mood == 0 || mood > 1 && d.rng.one_in(2)) {
                    inode.flush(n);
                }
            }
            if inode.resized && d.rng.one_in(2) {
                inode.disk.resize(inode.memory.len(), 0);
            }
            inode.resized = false;
            inode.memory = inode.disk.clone();
        }
        (d.disk_names, d.names) = (names.clone(), names);
        (d.stopped, d.trouble) = (false, None);
    }

    /// Only the process dies. The system keeps what it has in memory.
    pub fn process_dies(&self) {
        let mut d = self.inner();
        (d.stopped, d.trouble) = (false, None);
    }

    /// What the disk has, as a backup or a snapshot of the machine keeps it.
    pub fn copy(&self) -> Copy {
        let d = self.inner();
        Copy {
            inodes: d.inodes.clone(),
            names: d.names.clone(),
        }
    }

    pub fn put_back(&self, copy: &Copy) {
        let mut d = self.inner();
        (d.inodes, d.names, d.disk_names) =
            (copy.inodes.clone(), copy.names.clone(), copy.names.clone());
        d.pending.clear();
    }

    pub fn names(&self) -> Vec<String> {
        self.inner().names.keys().cloned().collect()
    }

    /// The content of a file, for tests that change it.
    pub fn content(&self, name: &str) -> Option<Vec<u8>> {
        let d = self.inner();
        d.names.get(name).map(|i| d.inodes[*i].memory.clone())
    }

    /// Puts a file there as if it had always been there. `None` removes it.
    pub fn set_content(&self, name: &str, content: Option<Vec<u8>>) {
        let d = &mut *self.inner();
        match content {
            Some(c) => {
                d.inodes.push(Inode {
                    memory: c.clone(),
                    disk: c,
                    ..Inode::default()
                });
                let inode = d.inodes.len() - 1;
                d.names.insert(name.into(), inode);
                d.disk_names.insert(name.into(), inode);
            }
            None => {
                d.names.remove(name);
                d.disk_names.remove(name);
            }
        }
    }

    /// Changes one byte of a file, on the disk and in memory.
    pub fn flip(&self, name: &str, pos: usize, mask: u8) {
        let d = &mut *self.inner();
        let inode = &mut d.inodes[d.names[name]];
        inode.memory[pos] ^= mask;
        // The disk may not have all of it yet.
        inode.disk.get_mut(pos).into_iter().for_each(|b| *b ^= mask);
    }
}

struct SimFile {
    disk: SimDisk,
    inode: usize,
}

impl Disk for SimDisk {
    fn list(&self) -> io::Result<Vec<String>> {
        let mut d = self.inner();
        d.call("list", false)?;
        Ok(d.names.keys().cloned().collect())
    }

    fn open(&self, name: &str) -> io::Result<Box<dyn DiskFile>> {
        let mut d = self.inner();
        d.call("open", false)?;
        let inode = d.find(name)?;
        Ok(Box::new(SimFile {
            disk: self.clone(),
            inode,
        }))
    }

    fn create(&self, name: &str) -> io::Result<Box<dyn DiskFile>> {
        let mut d = self.inner();
        if d.names.contains_key(name) {
            return Err(io::Error::from_raw_os_error(libc::EEXIST));
        }
        d.inodes.push(Inode::default());
        let inode = d.inodes.len() - 1;
        d.name(
            NameChange::Create(name.into(), inode),
            &format!("create {name}"),
        )?;
        Ok(Box::new(SimFile {
            disk: self.clone(),
            inode,
        }))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let mut d = self.inner();
        let inode = d.find(from)?;
        let change = NameChange::Rename(from.into(), to.into(), inode);
        d.name(change, &format!("rename {from} to {to}"))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let mut d = self.inner();
        d.find(name)?;
        d.name(NameChange::Remove(name.into()), &format!("remove {name}"))
    }

    fn sync_dir(&self) -> io::Result<()> {
        let d = &mut *self.inner();
        match d.call("sync the directory", true)? {
            Now::Work => {
                for change in std::mem::take(&mut d.pending) {
                    apply(&mut d.disk_names, &change);
                }
                d.syncs += 1;
                d.now += d.sync_takes;
                Ok(())
            }
            // All stay pending: the order of names is the business of `power_cut`.
            Now::Part(e) => {
                d.sync_failed |= !d.stopped;
                Err(e)
            }
        }
    }

    fn now(&self) -> Duration {
        self.inner().now
    }

    /// At once, so that a run can be repeated.
    fn beside(&self, job: Box<dyn FnOnce() + Send>) {
        job();
    }
}

impl DiskFile for SimFile {
    fn len(&self) -> io::Result<u64> {
        Ok(self.disk.inner().inodes[self.inode].memory.len() as u64)
    }

    fn read_past_cache(&self, pos: u64, buf: &mut [u8]) -> io::Result<usize> {
        assert!(
            pos % 4096 == 0 && buf.len() % 4096 == 0,
            "O_DIRECT would refuse this"
        );
        assert!(
            buf.as_ptr() as usize % 4096 == 0,
            "O_DIRECT would refuse this"
        );
        let mut d = self.disk.inner();
        d.call("read", false)?;
        let shines = d.shines_through;
        let inode = &d.inodes[self.inode];
        let pos = pos as usize;
        let n = buf.len().min(inode.memory.len().saturating_sub(pos));
        buf[..n].copy_from_slice(&inode.memory[pos..pos + n]);
        if !shines {
            for (i, to) in buf[..n].chunks_mut(SECTOR).enumerate() {
                // The system writes what is dirty before it reads past it.
                if !inode.dirty.contains(&(pos / SECTOR + i)) {
                    let from = (pos + i * SECTOR).min(inode.disk.len());
                    let has = (inode.disk.len() - from).min(to.len());
                    to[..has].copy_from_slice(&inode.disk[from..from + has]);
                    to[has..].fill(0);
                }
            }
        }
        Ok(n)
    }

    fn write_at(&self, pos: u64, data: &[u8]) -> io::Result<()> {
        let d = &mut *self.disk.inner();
        let pos = pos as usize;
        let grows = pos + data.len() > d.inodes[self.inode].memory.len();
        let now = d.call(&format!("write {} at {pos}", data.len()), true)?;
        if grows && d.full {
            return Err(io::Error::from_raw_os_error(libc::ENOSPC));
        }
        d.writes += 1;
        // A part of a write may have happened, from the front.
        let n = match now {
            Now::Work => data.len(),
            Now::Part(_) => d.rng.below(data.len() as u64 + 1) as usize,
        };
        let inode = &mut d.inodes[self.inode];
        if pos + n > inode.memory.len() {
            inode.memory.resize(pos + n, 0);
            inode.resized = true;
        }
        inode.memory[pos..pos + n].copy_from_slice(&data[..n]);
        if n > 0 {
            inode.dirty.extend(pos / SECTOR..(pos + n).div_ceil(SECTOR));
        }
        match now {
            Now::Work => Ok(()),
            Now::Part(e) => Err(e),
        }
    }

    fn sync(&self) -> io::Result<()> {
        let d = &mut *self.disk.inner();
        let now = d.call("sync", true)?;
        let inode = &mut d.inodes[self.inode];
        match now {
            Now::Work => {
                let dirty = std::mem::take(&mut inode.dirty);
                let sectors = inode.memory.len().div_ceil(SECTOR);
                // All of it: a new segment of the log, and tests make many of those.
                if dirty.len() == sectors && dirty.last() == sectors.checked_sub(1).as_ref() {
                    inode.disk.clone_from(&inode.memory);
                } else {
                    for n in dirty {
                        if n * SECTOR < inode.memory.len() {
                            inode.flush(n);
                        }
                    }
                }
                inode.disk.resize(inode.memory.len(), 0);
                inode.resized = false;
                d.syncs += 1;
                d.now += d.sync_takes;
                Ok(())
            }
            Now::Part(e) if d.stopped => Err(e),
            // Some of it got there. The rest counts as written all the same, and
            // no later sync writes it.
            Now::Part(e) => {
                for n in std::mem::take(&mut inode.dirty) {
                    if d.rng.one_in(2) && n * SECTOR < inode.memory.len() {
                        inode.flush(n);
                    }
                }
                d.sync_failed = true;
                Err(e)
            }
        }
    }
}
