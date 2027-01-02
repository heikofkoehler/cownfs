//! The directory of the log: what the log asks of a disk, and the real one.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use super::frame::ALIGN;
use super::OpenError;

/// One directory, its clock and its helper thread. Tests have a disk that
/// loses what was not synced (`sim.rs`).
pub trait Disk: Send + Sync {
    /// Names of all files.
    fn list(&self) -> io::Result<Vec<String>>;
    fn open(&self, name: &str) -> io::Result<Box<dyn DiskFile>>;
    /// A new, empty file. Fails if the name is taken.
    fn create(&self, name: &str) -> io::Result<Box<dyn DiskFile>>;
    /// Replaces `to` if it exists.
    fn rename(&self, from: &str, to: &str) -> io::Result<()>;
    fn remove(&self, name: &str) -> io::Result<()>;
    /// After this the names are safe: what was made, renamed and removed.
    fn sync_dir(&self) -> io::Result<()>;
    /// Time since some fixed moment.
    fn now(&self) -> Duration;
    /// Runs `job` beside the caller, or at once if that is not possible.
    fn beside(&self, job: Box<dyn FnOnce() + Send>);
}

pub trait DiskFile: Send + Sync {
    fn len(&self) -> io::Result<u64>;
    /// Reads what the disk has, not what the system remembers, as far as the
    /// system lets us. Start of `buf`, its length and `pos` are multiples of
    /// 4 KiB ([`AlignedBuf`]). Returns less than asked for only at the end of
    /// the file.
    fn read_past_cache(&self, pos: u64, buf: &mut [u8]) -> io::Result<usize>;
    fn write_at(&self, pos: u64, data: &[u8]) -> io::Result<()>;
    /// After this the data and the length of the file survive a power cut.
    fn sync(&self) -> io::Result<()>;
}

/// Memory that starts at a multiple of 4 KiB, as `O_DIRECT` wants it.
pub struct AlignedBuf {
    memory: Vec<u8>,
    start: usize,
    len: usize,
}

impl AlignedBuf {
    pub fn new(len: usize) -> AlignedBuf {
        let memory = vec![0; len + ALIGN];
        let start = memory.as_ptr().align_offset(ALIGN);
        AlignedBuf { memory, start, len }
    }
}

impl std::ops::Deref for AlignedBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.memory[self.start..self.start + self.len]
    }
}

impl std::ops::DerefMut for AlignedBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.memory[self.start..self.start + self.len]
    }
}

/// What tells another process on this machine that it holds the lock on the
/// same file, and so that the process before it has ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LockIdentity {
    /// The log as it was before [`super::LogDir::recover`], which may give it a new ID.
    pub log: super::LogId,
    /// Changes with each start of the machine.
    pub boot: String,
    pub dev: u64,
    pub ino: u64,
}

const LOCK: &str = "lock";

/// The directory on the disk of this machine. It holds the lock until the last
/// user of it is gone, so as long as anybody could still write.
pub(super) struct RealDisk {
    path: PathBuf,
    started: Instant,
    dir: File,
    lock: File,
}

impl RealDisk {
    /// Makes the directory if needed and locks it.
    pub fn lock(path: &Path, may_vanish: bool) -> Result<RealDisk, OpenError> {
        // Only the last part is ours to make private. An existing directory
        // stays as it is; the files in it can be read by their owner only.
        if !path.is_dir() {
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(path)?;
        }
        let dir = File::open(path)?;
        if !may_vanish {
            lasting(&dir).map_err(OpenError::NoDiskThatLasts)?;
        }
        // The directory is locked as well as the file, so that somebody who
        // deletes or replaces the file `lock` does not let a second process in.
        flock(&dir)?;
        let lock = loop {
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(path.join(LOCK))?;
            flock(&lock)?;
            let (ours, named) = (lock.metadata()?, fs::metadata(path.join(LOCK)));
            match named {
                Ok(n) if (n.dev(), n.ino()) == (ours.dev(), ours.ino()) => break lock,
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        };
        // macOS has filesystems that cannot make the drive write its cache.
        // `sync` has no fallback, so this finds them before anything rests on it.
        lock.sync_all()
            .and_then(|()| dir.sync_all())
            .map_err(|e| match e.raw_os_error() {
                Some(libc::ENOTSUP | libc::ENOTTY | libc::EINVAL) => {
                    OpenError::NoDiskThatLasts(format!("the filesystem cannot sync: {e}"))
                }
                _ => e.into(),
            })?;
        Ok(RealDisk {
            path: path.to_owned(),
            started: Instant::now(),
            dir,
            lock,
        })
    }

    /// Syncs the directories above, so that the name of this one is safe. Done
    /// before the file `id` is made: whoever finds `id` need not do it again.
    pub fn sync_parents(&self) -> io::Result<()> {
        let path = self.path.canonicalize()?;
        for dir in path.ancestors().skip(1) {
            match File::open(dir).and_then(|d| d.sync_all()) {
                // Not ours: it was there before, or we could not have made
                // anything in it.
                Err(e) if matches!(e.raw_os_error(), Some(libc::EACCES | libc::EROFS)) => {}
                // Filesystems above a mount need not know how to sync a
                // directory.
                Err(e) if matches!(e.raw_os_error(), Some(libc::EINVAL | libc::ENOTSUP)) => {}
                other => other?,
            }
        }
        Ok(())
    }

    pub fn identity(&self, log: super::LogId) -> io::Result<LockIdentity> {
        let m = self.lock.metadata()?;
        Ok(LockIdentity {
            log,
            boot: boot_id()?,
            dev: m.dev(),
            ino: m.ino(),
        })
    }
}

/// Takes the lock without waiting. The system gives it up when the last copy of
/// the descriptor is closed: when this process ends. A program that this one
/// starts does not keep a copy, because std opens files with `O_CLOEXEC`.
fn flock(f: &File) -> Result<(), OpenError> {
    // SAFETY: a plain call with a descriptor that is open.
    if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(());
    }
    let e = io::Error::last_os_error();
    Err(if e.kind() == io::ErrorKind::WouldBlock {
        OpenError::Locked
    } else {
        e.into()
    })
}

fn statfs(f: &File) -> io::Result<libc::statfs> {
    // SAFETY: all zeros is a valid value, and the call fills it in.
    let mut s: libc::statfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstatfs(f.as_raw_fd(), &mut s) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(s)
}

/// Refuses filesystems that are gone with the machine or the container, and
/// those over a network, where neither the lock nor a sync can be relied on.
#[cfg(target_os = "linux")]
fn lasting(dir: &File) -> Result<(), String> {
    const REFUSED: [(u32, &str); 13] = [
        (0x0102_1994, "tmpfs"),
        (0x8584_58f6, "ramfs"),
        (0x794c_7630, "overlay"),
        (0x6175_6673, "aufs"),
        (0x6969, "nfs"),
        (0x517b, "smb"),
        (0xff53_4d42, "cifs"),
        (0xfe53_4d42, "smb2"),
        (0x0102_1997, "9p"),
        (0x00c3_6400, "ceph"),
        (0x5346_414f, "afs"),
        (0x7375_7245, "coda"),
        (0x6573_5546, "fuse"),
    ];
    // The type has 64, 32 or unsigned bits, depending on the platform. All
    // these numbers fit into 32.
    let kind = statfs(dir).map_err(|e| e.to_string())?.f_type as u32;
    match REFUSED.iter().find(|(k, _)| *k == kind) {
        Some((_, name)) => Err(format!("it is on {name}")),
        None => Ok(()),
    }
}

#[cfg(target_os = "macos")]
fn lasting(dir: &File) -> Result<(), String> {
    const REFUSED: [&str; 8] = [
        "tmpfs", "nfs", "smbfs", "afpfs", "webdav", "ftp", "autofs", "fuse",
    ];
    let s = statfs(dir).map_err(|e| e.to_string())?;
    let name: Vec<u8> = s
        .f_fstypename
        .iter()
        .take_while(|c| **c != 0)
        .map(|c| *c as u8)
        .collect();
    let name = String::from_utf8_lossy(&name);
    // macfuse, osxfuse and others.
    match REFUSED
        .iter()
        .any(|r| name == *r || (*r == "fuse" && name.contains(r)))
    {
        true => Err(format!("it is on {name}")),
        false => Ok(()),
    }
}

#[cfg(target_os = "linux")]
fn boot_id() -> io::Result<String> {
    Ok(fs::read_to_string("/proc/sys/kernel/random/boot_id")?
        .trim()
        .to_owned())
}

#[cfg(target_os = "macos")]
fn boot_id() -> io::Result<String> {
    let mut buf = [0u8; 64];
    let mut len = buf.len();
    // SAFETY: the name ends with 0, and `len` is the size of `buf`.
    let r = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            buf.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if r != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(String::from_utf8_lossy(&buf[..len])
        .trim_end_matches('\0')
        .to_owned())
}

struct RealFile {
    file: File,
    /// Reads go past the page cache. Linux only; the system may refuse it.
    direct: Option<File>,
}

impl RealDisk {
    fn wrap(&self, name: &str, file: File) -> io::Result<Box<dyn DiskFile>> {
        #[cfg(target_os = "linux")]
        let direct = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECT)
            .open(self.path.join(name))
        {
            Ok(f) => Some(f),
            Err(e) if e.raw_os_error() == Some(libc::EINVAL) => None,
            Err(e) => return Err(e),
        };
        #[cfg(not(target_os = "linux"))]
        let direct = {
            let _ = name;
            // SAFETY: a plain call with a descriptor that is open. What is in
            // the cache already may still be read from there (see `recover.rs`
            // for why that is harmless), so a failure changes nothing.
            #[cfg(target_os = "macos")]
            unsafe {
                libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1)
            };
            None
        };
        Ok(Box::new(RealFile { file, direct }))
    }
}

impl Disk for RealDisk {
    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(&self.path)? {
            // Names that are not UTF-8 are not ours.
            names.extend(entry?.file_name().into_string());
        }
        Ok(names)
    }

    fn open(&self, name: &str) -> io::Result<Box<dyn DiskFile>> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.path.join(name))?;
        self.wrap(name, file)
    }

    fn create(&self, name: &str) -> io::Result<Box<dyn DiskFile>> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(self.path.join(name))?;
        self.wrap(name, file)
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        fs::rename(self.path.join(from), self.path.join(to))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        fs::remove_file(self.path.join(name))
    }

    fn sync_dir(&self) -> io::Result<()> {
        self.dir.sync_all()
    }

    fn now(&self) -> Duration {
        self.started.elapsed()
    }

    fn beside(&self, job: Box<dyn FnOnce() + Send>) {
        // The closure is lost if the thread cannot be started, so it is kept in
        // reach until it runs.
        let job = std::sync::Arc::new(std::sync::Mutex::new(Some(job)));
        let run = {
            let job = job.clone();
            move || {
                let job = job.lock().unwrap().take();
                job.into_iter().for_each(|job| job());
            }
        };
        let named = std::thread::Builder::new().name("log-space".into());
        if named.spawn(run.clone()).is_err() {
            run();
        }
    }
}

impl DiskFile for RealFile {
    fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn read_past_cache(&self, pos: u64, buf: &mut [u8]) -> io::Result<usize> {
        let file = self.direct.as_ref().unwrap_or(&self.file);
        let mut done = 0;
        while done < buf.len() {
            match file.read_at(&mut buf[done..], pos + done as u64) {
                Ok(0) => break,
                Ok(n) => {
                    done += n;
                    // `O_DIRECT` cannot go on from the middle of a block, which
                    // only the end of the file leads to.
                    if self.direct.is_some() && n % ALIGN != 0 {
                        break;
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(done)
    }

    fn write_at(&self, pos: u64, data: &[u8]) -> io::Result<()> {
        self.file.write_all_at(data, pos)
    }

    /// std calls `fdatasync` on Linux and `F_FULLFSYNC` on macOS, where a plain
    /// `fsync` leaves the data in the cache of the drive.
    fn sync(&self) -> io::Result<()> {
        #[cfg(debug_assertions)]
        hang();
        self.file.sync_data()
    }
}

/// For tests of the whole program, which cannot make a real disk hang: no sync ends
/// as long as the file that CHURNFS_TEST_LOG_HANGS names is there. Not in a release.
#[cfg(debug_assertions)]
fn hang() {
    static WHILE: std::sync::OnceLock<Option<PathBuf>> = std::sync::OnceLock::new();
    let file = WHILE.get_or_init(|| std::env::var_os("CHURNFS_TEST_LOG_HANGS").map(Into::into));
    while file.as_ref().is_some_and(|f| f.exists()) {
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// 16 random bytes.
pub(super) fn random_id() -> io::Result<super::LogId> {
    let mut id = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut id)?;
    Ok(id)
}
