//! A node with a log for [`crate::sim`]: on a simulated disk, whose syncs can hang.
#![allow(dead_code)]

use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Weak};
use std::time::Duration;

use churnfs_nfs::local_log::{Durability, Limits, LocalReplies};
use churnfs_nfs::server::Shared;
use churnfs_object::local_log::sim::SimDisk;
use churnfs_object::local_log::{Disk, DiskFile, LogDir, LogNotify, LogOptions, Outcome, VolumeId};
use churnfs_object::{AcceptLoss, Bucket, LivenessPolicy, NodeLease};

use crate::nodes::ROOT;
use crate::sim::{until, Start, Started};

const HOUR: Duration = Duration::from_secs(3600);

/// Starts processes whose log confirms changes.
pub struct Logged {
    /// `unsaved` goes by the clock of the test, the other two by the real one.
    pub limits: Limits,
    /// Replies that the log has confirmed, of processes that have ended.
    pub by_log: Arc<AtomicU64>,
}

impl Default for Logged {
    fn default() -> Logged {
        Logged {
            limits: Limits {
                slow: HOUR,
                quiet: HOUR,
                ..Limits::default()
            },
            by_log: Arc::default(),
        }
    }
}

/// Hands on what the log says. Weak: the log would else keep its listener, which
/// keeps the log, and the process would never end.
struct Tell(Weak<LocalReplies>);

impl LogNotify for Tell {
    fn logged(&self, volume: VolumeId, epoch: u64, what: Outcome) {
        if let Some(replies) = self.0.upgrade() {
            replies.logged(volume, epoch, what);
        }
    }
}

struct Replies {
    replies: Arc<LocalReplies>,
    by_log: Arc<AtomicU64>,
}

impl Drop for Replies {
    fn drop(&mut self) {
        self.by_log.fetch_add(self.replies.confirmed()[0], SeqCst);
    }
}

impl Start for Logged {
    fn lease(
        &self,
        line: Arc<dyn Bucket>,
        node: &str,
        disk: &SimDisk,
        boot: &str,
        policy: LivenessPolicy,
    ) -> io::Result<Started> {
        let hangs = Arc::new(AtomicBool::new(false));
        let gate: Arc<dyn Disk> = Arc::new(Gate {
            disk: disk.clone(),
            hangs: Arc::clone(&hangs),
        });
        let used = Arc::downgrade(&gate);
        let options = LogOptions {
            size: 64 << 20,
            may_vanish: false,
        };
        let dir = LogDir::on(gate, &options).map(|dir| dir.on_boot(boot));
        let dir = dir.map_err(|e| e.to_string());
        let replies = LocalReplies::new(Durability::Local, self.limits);
        let tell = Arc::new(Tell(Arc::downgrade(&replies)));
        let (accept, only) = (AcceptLoss::default(), None);
        let started = NodeLease::start_with_log(line, ROOT, node, policy, dir, tell, only, accept)?;
        let log = started.log;
        replies.use_log(Arc::clone(&log), "a disk in memory");
        // It is read in a thread of its own.
        until("the log", || {
            let not_used = log.current().and_then(|l| l.status().not_used);
            let over = log.why_not().or(not_used).is_some();
            over || log.ready().is_some() || disk.stopped()
        });
        Ok(Started {
            lease: started.lease,
            hangs,
            quiet: Box::new(move || log.current().is_none_or(|l| l.rests())),
            gone: Box::new(move || used.strong_count() == 0),
            more: Box::new(Replies {
                replies,
                by_log: Arc::clone(&self.by_log),
            }),
        })
    }

    fn prepare(&self, shared: &mut Shared, started: &Started) {
        let more = started.more.downcast_ref::<Replies>();
        shared.set_local_replies(Arc::clone(&more.expect("made above").replies));
    }

    fn proves(&self) -> bool {
        true
    }

    fn stop(&self, started: &Started) {
        let _ = started.lease.stop_clean();
    }
}

/// The disk of a node. While `hangs` is set, no sync of a file ends.
struct Gate {
    disk: SimDisk,
    hangs: Arc<AtomicBool>,
}

struct GateFile {
    file: Box<dyn DiskFile>,
    hangs: Arc<AtomicBool>,
}

impl Gate {
    fn file(&self, file: Box<dyn DiskFile>) -> Box<dyn DiskFile> {
        let hangs = Arc::clone(&self.hangs);
        Box::new(GateFile { file, hangs })
    }
}

impl Disk for Gate {
    fn list(&self) -> io::Result<Vec<String>> {
        self.disk.list()
    }

    fn open(&self, name: &str) -> io::Result<Box<dyn DiskFile>> {
        Ok(self.file(self.disk.open(name)?))
    }

    fn create(&self, name: &str) -> io::Result<Box<dyn DiskFile>> {
        Ok(self.file(self.disk.create(name)?))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        self.disk.rename(from, to)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.disk.remove(name)
    }

    fn sync_dir(&self) -> io::Result<()> {
        self.disk.sync_dir()
    }

    fn now(&self) -> Duration {
        self.disk.now()
    }

    fn beside(&self, job: Box<dyn FnOnce() + Send>) {
        self.disk.beside(job);
    }
}

impl DiskFile for GateFile {
    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }

    fn read_past_cache(&self, pos: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.file.read_past_cache(pos, buf)
    }

    fn write_at(&self, pos: u64, data: &[u8]) -> io::Result<()> {
        self.file.write_at(pos, data)
    }

    fn sync(&self) -> io::Result<()> {
        while self.hangs.load(SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.file.sync()
    }
}
