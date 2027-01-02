//! What a process does with the log and the session that it has from the one
//! before: volumes that name its session and that nobody has open, volumes that it
//! must not open, and records that nobody will replay. See
//! `docs/local-log-design.md`, sections 3 to 5.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::{FsError, Record};

use super::{hex_id, io_err, no_longer, Failed, Free, NodeLease, Waiter, Want};
use crate::gc::now_secs;
use crate::keys::VolumeKeys;
use crate::local_log::{Found, LocalLog, VolumeId};
use crate::manifest::{utc, LogMark, Manifest, ManifestLog};
use crate::namespace::NsTable;
use crate::node_log::{may_need, Holds};
use crate::volume::ObjectVolume;
use crate::Bucket;

/// How often the last commit of a volume that is given away is tried.
const LAST_COMMIT_TRIES: usize = 3;

/// How often old records are judged again.
const JUDGE_AGAIN: Duration = Duration::from_secs(60);

/// Records of a volume that nobody knows are dropped once it was unknown for so
/// long in this process, and they are so old.
const UNKNOWN_FOR: Duration = Duration::from_secs(3600);
const UNKNOWN_AGE_SECS: u64 = 7 * 86_400;

/// Why a volume stays closed on this node, although it is free.
#[derive(Debug, Clone)]
pub struct Refusal {
    pub why: String,
    /// What the node has said about it. It must not change from one try to the
    /// next, since only something new is reported.
    said: String,
    mark: LogMark,
    /// A record does not fit. Another try would find the same.
    record: bool,
    /// The newest manifest names our session, so nobody else can open it as long
    /// as we run.
    ours: bool,
}

#[derive(Default)]
pub(super) struct Refused {
    volumes: BTreeMap<String, Refusal>,
    /// The one with the whole text.
    first: Option<String>,
    /// How many there were.
    count: u64,
}

impl Refused {
    pub(super) fn opened(&mut self, vol: &str) {
        self.volumes.remove(vol);
    }

    fn add(&mut self, vol: &str, refusal: Refusal) -> String {
        let said = refusal.said.clone();
        self.count += u64::from(!self.volumes.contains_key(vol));
        self.volumes.insert(vol.to_string(), refusal);
        said
    }
}

/// What the process does about records that the log has from before its start.
#[derive(Default)]
pub(super) struct OldRecords {
    /// Where the volumes are.
    bucket: Mutex<Option<Arc<dyn Bucket>>>,
    /// The newest junction table, read after the log was locked.
    table: Mutex<Option<Arc<NsTable>>>,
    /// The name of each volume that was looked up, and since when one is unknown.
    names: Mutex<Names>,
    /// Somebody wants the next pass now.
    now: Mutex<bool>,
    wake: Condvar,
    dropped: AtomicU64,
    unknown: AtomicUsize,
}

#[derive(Default)]
struct Names {
    /// By name. None: there is no such volume.
    uuids: HashMap<String, Option<VolumeId>>,
    unknown: HashMap<VolumeId, Instant>,
}

/// An operator looks at the first few.
const MAX_HOLDERS: usize = 16;

/// What became of a volume that the process before had.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Given {
    /// Its newest manifest names the other node.
    Away,
    /// Nobody wants it, and the log has nothing of it. It stays as it is.
    Stays,
    /// It is not of this session, and never will be.
    NotOurs,
    /// It is not of this session, but a takeover manifest may still arrive.
    NotYet,
    /// Somebody has opened it, or it is assigned otherwise.
    NoMore,
}

impl NodeLease {
    /// The newest manifest of `vol` names this session, or may soon, and nobody has
    /// it open.
    pub(super) fn leaves(&self, vol: &str) {
        let mut list = self.list.lock().unwrap();
        list.intended.remove(vol);
        list.left.insert(vol.to_string(), Instant::now());
        list.left_changes += 1;
    }

    /// Goes up whenever a volume comes to [`Self::left`] or goes.
    pub fn left_changes(&self) -> u64 {
        self.list.lock().unwrap().left_changes
    }

    fn is_left(&self, vol: &str) -> bool {
        self.list.lock().unwrap().left.contains_key(vol)
    }

    /// `vol` names another session, or a successor. Until a takeover manifest that
    /// was under way at the start cannot arrive any more, it stays on the list.
    fn settle(&self, vol: &str) -> Given {
        let mut list = self.list.lock().unwrap();
        let since = list.left.get(vol).copied();
        let wait = self.policy.takeover_wait() * 4;
        match since {
            Some(since) if since.elapsed() < wait => Given::NotYet,
            _ => {
                list.left.remove(vol);
                list.left_changes += 1;
                drop(list);
                self.refused.lock().unwrap().opened(vol);
                Given::NotOurs
            }
        }
    }

    /// For a volume of [`Self::left`] that is assigned to node `to`, or to nobody:
    /// replay what the log has of it, and give it away, or store it. It waits for no
    /// other node. `still` says whether it is assigned like that now. A volume that
    /// this process has open is never touched.
    pub fn give_left(
        &self,
        bucket: &Arc<dyn Bucket>,
        vol: &str,
        to: Option<&str>,
        still: &dyn Fn() -> bool,
    ) -> Result<Given, FsError> {
        let still = || self.is_left(vol) && still();
        if !still() {
            return Ok(Given::NoMore);
        }
        let want = Want::default();
        let mut waiter = Waiter::new(bucket, &self.root, vol, &want, self)?;
        let given = self.give(&mut waiter, to, &still);
        match given {
            // The records are gone, or given up: once more without them.
            Ok(Given::NotYet) if waiter.gone.is_some() => self.give(&mut waiter, to, &still),
            given => given,
        }
    }

    fn give(
        &self,
        waiter: &mut Waiter,
        to: Option<&str>,
        still: &dyn Fn() -> bool,
    ) -> Result<Given, FsError> {
        let vol = waiter.vol;
        let head = match waiter.head() {
            Ok(head) => head,
            // It was deleted.
            Err(FsError::NotFound) => return Ok(self.settle(vol)),
            Err(e) => return Err(e),
        };
        let ours = (head.owner.as_str(), head.session) == (self.node(), self.session());
        if !ours || head.successor.is_some() {
            return Ok(self.settle(vol));
        }
        if to.is_none() {
            let log = self.log.wait_recovered();
            if log.map_or(true, |log| log.old_records_of(&head.uuid).is_empty()) {
                return Ok(Given::Stays);
            }
        }
        if !waiter.can_open(head.generation)? {
            return Ok(Given::NotYet);
        }
        let opened = waiter.open((head.generation, head.uuid), Free::Ours, still);
        let (mut fs, sink, _lock) = match opened {
            Ok(opened) => opened,
            Err(_) if !still() => return Ok(Given::NoMore),
            Err(Failed::Again | Failed::Because(FsError::Fenced)) => return Ok(Given::NotYet),
            Err(Failed::Because(e)) => return Err(e),
        };
        if let Some(to) = to {
            sink.begin_handoff(to).map_err(io_err)?;
        }
        let mut done = fs.commit();
        for _ in 1..LAST_COMMIT_TRIES {
            if done.is_ok() || sink.is_fenced() {
                break;
            }
            waiter.pause();
            done = fs.commit();
        }
        done?;
        if to.is_none() {
            return Ok(Given::Stays);
        }
        if !sink.handed_off() {
            return Err(io_err(no_longer(vol)));
        }
        let mut list = self.list.lock().unwrap();
        list.left.remove(vol);
        list.left_changes += 1;
        Ok(Given::Away)
    }

    /// `vol` was found not to fit its records with this very mark.
    pub(super) fn does_not_fit(&self, vol: &str, mark: &LogMark) -> Option<String> {
        let refused = self.refused.lock().unwrap();
        let known = refused.volumes.get(vol)?;
        (known.record && known.mark == *mark).then(|| known.said.clone())
    }

    /// The newest changes of the volume in `head` are only in a log of this node that
    /// cannot be used, which is `why`. What to say about that.
    pub(super) fn refuse(&self, head: &Manifest, mark: &LogMark, why: String) -> String {
        let vol = head.volume_id.as_str();
        let mut refused = self.refused.lock().unwrap();
        let first = refused.first.get_or_insert_with(|| vol.to_string()).clone();
        let said = if first == vol {
            format!(
                "volume {vol}: this node confirmed changes after {} that are only in its log {}, \
                 and that log cannot be used: {why}. Either\n\
                 - mount or repair the disk and start again: nothing is lost;\n\
                 - start with --accept-log-loss: those changes are lost;\n\
                 - stop this node, and another one takes the volumes: those changes are lost.",
                utc(mark.time),
                hex_id(&mark.log),
            )
        } else {
            format!("volume {vol}: closed for the same reason as {first}")
        };
        let refusal = Refusal {
            why,
            said,
            mark: *mark,
            record: false,
            ours: self.is_ours(head),
        };
        refused.add(vol, refusal)
    }

    /// The log of this node has a record of the volume in `head` that cannot be
    /// replayed, which is `why`.
    pub(super) fn refuse_record(&self, head: &Manifest, mark: &LogMark, why: String) -> String {
        let vol = head.volume_id.as_str();
        let said = format!(
            "volume {vol}: {why}. The volume stays closed on this node, and its changes after {} \
             stay in the log. To lose that change and those after it, start with \
             --accept-log-loss={vol}",
            utc(mark.time)
        );
        let refusal = Refusal {
            why,
            said,
            mark: *mark,
            record: true,
            ours: self.is_ours(head),
        };
        self.refused.lock().unwrap().add(vol, refusal)
    }

    fn is_ours(&self, head: &Manifest) -> bool {
        (head.owner.as_str(), head.session) == (self.node(), self.session())
    }

    /// Has the operator agreed to lose changes of this volume?
    pub(super) fn accepts(&self, vol: &str, uuid: &VolumeId) -> bool {
        self.accept.all || self.accept.names(vol, uuid)
    }

    /// How many volumes were taken over with a loss.
    pub fn losses(&self) -> u64 {
        self.losses.load(SeqCst)
    }

    /// How many changes were replayed, of all volumes.
    pub fn replayed(&self) -> u64 {
        self.replayed.load(SeqCst)
    }

    /// The volumes that this process does not open, and why.
    pub fn refused(&self) -> Vec<(String, Refusal)> {
        let refused = self.refused.lock().unwrap();
        let volumes = refused.volumes.iter();
        volumes.map(|(v, r)| (v.clone(), r.clone())).collect()
    }

    /// How many there were since the start.
    pub fn refused_total(&self) -> u64 {
        self.refused.lock().unwrap().count
    }

    /// This node is not to open any volume that `wanted` does not name.
    pub fn forget_refused(&self, wanted: impl Fn(&str) -> bool) {
        let mut refused = self.refused.lock().unwrap();
        // Nobody else can open those that name our session.
        refused.volumes.retain(|vol, r| r.ours || wanted(vol));
    }

    /// Volumes of this session that stay closed.
    pub(super) fn refused_ours(&self) -> Vec<String> {
        let refused = self.refused.lock().unwrap();
        let ours = refused.volumes.iter().filter(|(_, r)| r.ours);
        ours.map(|(v, _)| v.clone()).collect()
    }

    /// Drop what the log has from before this start and nobody will replay: now,
    /// once a minute, and whenever [`Self::judge_records_soon`] says so. In a thread
    /// that ends when there is nothing of that left. `bucket` is the one with the
    /// volumes.
    pub fn judge_records(self: &Arc<Self>, bucket: Arc<dyn Bucket>) -> std::io::Result<()> {
        *self.old.bucket.lock().unwrap() = Some(bucket);
        if self.log.why_not().is_some() {
            return Ok(());
        }
        let (weak, log) = (Arc::downgrade(self), Arc::clone(&self.log));
        let judge = move || {
            if log.wait_recovered().is_err() {
                return;
            }
            while let Some(me) = weak.upgrade().filter(|me| !me.is_stopped()) {
                if me.judge_records_now() == 0 {
                    return;
                }
                let old = Arc::clone(&me.old);
                drop(me);
                // A short wait, so that the end of the lease is noticed.
                let end = Instant::now() + JUDGE_AGAIN;
                let mut now = old.now.lock().unwrap();
                while !*now && Instant::now() < end && weak.strong_count() > 0 {
                    now = old
                        .wake
                        .wait_timeout(now, Duration::from_secs(1))
                        .unwrap()
                        .0;
                }
                *now = false;
            }
        };
        let thread = std::thread::Builder::new().name("old-records".into());
        thread.spawn(judge).map(drop)
    }

    /// Other volumes are assigned to this node than before.
    pub fn judge_records_soon(&self) {
        *self.old.now.lock().unwrap() = true;
        self.old.wake.notify_all();
    }

    /// The newest junction table of the cluster, which has the names of volumes. The
    /// log knows only their UUIDs.
    pub fn set_names(&self, table: Arc<NsTable>) {
        *self.old.table.lock().unwrap() = Some(table);
    }

    /// One pass over the records from before this start. Returns how many volumes
    /// still have some.
    pub fn judge_records_now(&self) -> usize {
        self.judge_records_at(now_secs(), Duration::ZERO)
    }

    /// For tests: as if it were `now`, and `passed` more had passed since the start.
    #[doc(hidden)]
    pub fn judge_records_at(&self, now: u64, passed: Duration) -> usize {
        let Some(log) = self.log.current() else {
            return 0;
        };
        let found = log.old_records();
        let mut open = Open::new(self);
        let (mut left, mut unknown) = (0, 0);
        for records in found.chunk_by(|a, b| a.volume == b.volume) {
            let volume = records[0].volume;
            // Somebody who opens it now needs them, or the next pass sees.
            let Some(_lock) = self.log.try_lock_volume(volume) else {
                left += 1;
                continue;
            };
            if let Some(needs) = open.needs_old_records(volume) {
                match needs {
                    true => left += 1,
                    // Nothing is missing: a commit has them, or the takeover has
                    // said what was lost.
                    false => log.release(volume),
                }
                continue;
            }
            match self.judge(&log, volume, records, now, passed) {
                Judged::Needed => left += 1,
                Judged::Unknown => (left, unknown) = (left + 1, unknown + 1),
                Judged::Over(vol) => self.release(&log, &vol, records),
            }
        }
        self.old.unknown.store(unknown, SeqCst);
        left
    }

    /// Judge the records of a volume that is not open here.
    fn judge(
        &self,
        log: &LocalLog,
        volume: VolumeId,
        records: &[Found],
        now: u64,
        passed: Duration,
    ) -> Judged {
        let name = match self.name_of(&volume) {
            Ok(Some(name)) => {
                self.old.names.lock().unwrap().unknown.remove(&volume);
                name
            }
            Ok(None) => return self.judge_unknown(log, volume, records, now, passed),
            Err(_) => return Judged::Needed,
        };
        match self.newest(&name) {
            Ok(Some(m)) if m.uuid == volume => match may_need(&m, |id| Holds::of(log, id)) {
                true => Judged::Needed,
                false => Judged::Over(format!("volume {name}")),
            },
            // It was deleted, and perhaps made again.
            Ok(_) => {
                self.old.names.lock().unwrap().uuids.remove(&name);
                self.judge_unknown(log, volume, records, now, passed)
            }
            // Asked again with the next pass.
            Err(_) => Judged::Needed,
        }
    }

    /// Nobody can find the newest manifest. In a cluster the junction table is the
    /// list of all volumes, so one that is not in it is gone, sooner or later.
    fn judge_unknown(
        &self,
        log: &LocalLog,
        volume: VolumeId,
        records: &[Found],
        now: u64,
        passed: Duration,
    ) -> Judged {
        let since = {
            let mut names = self.old.names.lock().unwrap();
            *names.unknown.entry(volume).or_insert_with(|| {
                let id = hex_id(&volume);
                let hint = match self.accept.all {
                    true => format!(
                        ". --accept-log-loss={id} would drop them, the form without a name does \
                         not"
                    ),
                    false => String::new(),
                };
                eprintln!(
                    "node {}: its log has changes of volume {id}, and nobody knows its name{hint}",
                    self.node,
                );
                Instant::now()
            })
        };
        let is_listed = self.old.table.lock().unwrap().is_some();
        let long_ago = |time: u64| time.saturating_add(UNKNOWN_AGE_SECS) < now;
        let over = is_listed
            && since.elapsed() + passed >= UNKNOWN_FOR
            && time_of_last(log, records).is_some_and(long_ago);
        // Without the table it may be a volume that is only not known yet.
        let given_up = (is_listed || self.only.is_some()) && self.accept.has_uuid(&volume);
        if over || given_up {
            return Judged::Over(format!("volume {}, which nobody knows", hex_id(&volume)));
        }
        Judged::Unknown
    }

    fn release(&self, log: &LocalLog, vol: &str, records: &[Found]) {
        let (first, last) = (&records[0], records.last().expect("there are some"));
        let n: u64 = records.iter().map(|f| f.last_seq + 1 - f.first_seq).sum();
        let bytes: u64 = records.iter().map(|f| f.bytes).sum();
        let time = time_of_last(log, records).map_or("unknown".into(), utc);
        eprintln!(
            "{vol}: dropped {n} changes from the log of this node that nobody can use any more: \
             from change {} of epoch {} to change {} of epoch {}, {bytes} bytes, the last one of \
             {time}",
            first.first_seq, first.epoch, last.last_seq, last.epoch
        );
        self.old.dropped.fetch_add(n, SeqCst);
        log.release(records[0].volume);
    }

    /// How many changes were dropped from the log because nobody can use them, and
    /// how many volumes have some there and no name.
    pub fn old_records(&self) -> (u64, usize) {
        let (dropped, unknown) = (&self.old.dropped, &self.old.unknown);
        (dropped.load(SeqCst), unknown.load(SeqCst))
    }

    /// Has nobody found a name for `volume`?
    pub(super) fn is_unknown(&self, volume: &VolumeId) -> bool {
        (self.old.names.lock().unwrap().unknown).contains_key(volume)
    }

    fn newest(&self, vol: &str) -> std::io::Result<Option<Manifest>> {
        let bucket = self.old.bucket.lock().unwrap().clone();
        let bucket = bucket.unwrap_or_else(|| Arc::clone(&self.bucket));
        ManifestLog::in_bucket(bucket, &VolumeKeys::new(&self.root, vol)?).head(0)
    }

    /// The name of a volume in the bucket: from the junction table, or from the
    /// list of those that the process before had. An error if that cannot be said
    /// now.
    fn name_of(&self, volume: &VolumeId) -> std::io::Result<Option<String>> {
        let table = self.old.table.lock().unwrap().clone();
        let junction = table.as_ref().and_then(|t| t.by_uuid(volume));
        if let Some(j) = junction {
            return Ok(Some(j.volume.clone()));
        }
        let listed = |vol: &String| table.as_ref().is_some_and(|t| t.by_volume(vol).is_some());
        let only = self.only.iter().cloned();
        for vol in only.chain(self.left()).filter(|v| !listed(v)) {
            let known = self.old.names.lock().unwrap().uuids.get(&vol).copied();
            let uuid = match known {
                Some(uuid) => uuid,
                None => {
                    let uuid = self.newest(&vol)?.map(|m| m.uuid);
                    let mut names = self.old.names.lock().unwrap();
                    names.uuids.insert(vol.clone(), uuid);
                    uuid
                }
            };
            if uuid.as_ref() == Some(volume) {
                return Ok(Some(vol));
            }
        }
        Ok(None)
    }

    /// If more than half of the log is in use: the first volumes among those that keep
    /// its oldest segment, by name.
    pub fn holders(&self) -> Vec<String> {
        let Some(log) = self.log.current() else {
            return Vec::new();
        };
        let status = log.status();
        if status.needed * 2 <= status.most {
            return Vec::new();
        }
        let mut held = log.held();
        let oldest = held.first().map(|h| h.1);
        held.retain(|h| Some(h.1) == oldest);
        held.truncate(MAX_HOLDERS);
        self.named(&held)
    }

    /// Why the log of this node is not used, or not now.
    pub fn log_not_used(&self) -> Option<String> {
        let log = self.log.current();
        (self.log.why_not()).or_else(|| log.and_then(|log| log.status().not_used))
    }

    /// For an operator: each volume of `held` by its name, if it has one.
    pub(super) fn named(&self, held: &[(VolumeId, u64)]) -> Vec<String> {
        let name = |v| self.name_of(v).ok().flatten().unwrap_or_else(|| hex_id(v));
        held.iter().map(|(v, _)| name(v)).collect()
    }
}

enum Judged {
    /// Or nobody can tell now.
    Needed,
    Unknown,
    /// Nobody can use them. What to call the volume.
    Over(String),
}

/// When the last of `records` was made, by the clock of this node.
fn time_of_last(log: &LocalLog, records: &[Found]) -> Option<u64> {
    let f = records.last()?;
    let mut time = None;
    let mut each = |_: u64, raw: &[u8]| {
        time = Record::decode(raw).ok().map(|r| r.time);
        true
    };
    let read = log.read(f.volume, f.log, f.epoch, f.last_seq, &mut each);
    read.ok()?;
    time
}

/// The volumes that this process has open.
struct Open<'a> {
    lease: &'a NodeLease,
    volumes: HashMap<VolumeId, Vec<Arc<ObjectVolume>>>,
    /// [`NodeLease::opened`] when they were counted.
    opened: u64,
}

impl<'a> Open<'a> {
    fn new(lease: &'a NodeLease) -> Self {
        let mut open = Open {
            lease,
            volumes: HashMap::new(),
            opened: 0,
        };
        open.count();
        open
    }

    fn count(&mut self) {
        self.opened = self.lease.opened.load(SeqCst);
        self.volumes.clear();
        let volumes: Vec<Arc<ObjectVolume>> = {
            let volumes = self.lease.volumes.lock().unwrap();
            volumes.iter().filter_map(|v| v.upgrade()).collect()
        };
        for v in volumes.into_iter().filter(|v| !v.is_fenced()) {
            let uuid = v.last_manifest().uuid;
            self.volumes.entry(uuid).or_default().push(v);
        }
    }

    /// None: it is not open. Ask under its lock, without which nobody opens it.
    fn needs_old_records(&mut self, volume: VolumeId) -> Option<bool> {
        if self.opened != self.lease.opened.load(SeqCst) {
            self.count();
        }
        let open = self.volumes.get(&volume)?;
        let mut open = open.iter().filter(|v| !v.is_fenced()).peekable();
        open.peek()?;
        Some(open.any(|v| v.needs_old_records()))
    }
}
