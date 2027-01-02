//! What a process does with the log and the session that it has from the one
//! before: volumes that name its session and that nobody has open, volumes that it
//! must not open, and records that nobody will replay. See
//! `docs/local-log-design.md`, sections 3 to 5.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::{FsError, Record};

use super::{hex_id, io_err, is_temporary, no_longer, Failed, Free, NodeLease, Waiter, Want};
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
    names: Mutex<Names>,
    /// Somebody wants the next pass now.
    now: Mutex<bool>,
    wake: Condvar,
    dropped: AtomicU64,
    unknown: AtomicUsize,
}

/// What is known of volumes that no junction table has, and of old records.
#[derive(Default)]
struct Names {
    /// What the bucket said of each name. None: there is no such volume.
    uuids: HashMap<String, Option<VolumeId>>,
    /// The same the other way round.
    names: HashMap<VolumeId, String>,
    /// Nobody has found a name for these.
    unknown: HashMap<VolumeId, Instant>,
    /// The newest manifest names our session and needs the records. So only this process
    /// can change that, with a commit that drops them: nobody asks again.
    needed: HashSet<VolumeId>,
}

/// How many names are looked up at the same time.
const NAMES_AT_ONCE: usize = 16;

/// The longest time for the last pass, at the stop. By then there are no beats, so it
/// is also never longer than a third of the time after which others may break the
/// session.
const LAST_PASS: Duration = Duration::from_secs(5);

/// One pass over the records from before the start.
struct Pass {
    now: u64,
    /// Since the start, more than it was.
    passed: Duration,
    /// Where the manifests are read.
    bucket: Arc<dyn Bucket>,
    /// No request begins after that. What is not judged by then counts as needed.
    end: Option<Instant>,
}

impl Pass {
    fn is_over(&self) -> bool {
        self.end.is_some_and(|end| Instant::now() >= end)
    }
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
    ///
    /// In a cluster it begins with the first junction table ([`Self::set_names`]).
    /// Without that each volume of [`Self::left`] would be asked for its UUID.
    pub fn judge_records(self: &Arc<Self>, bucket: Arc<dyn Bucket>) -> std::io::Result<()> {
        *self.old.bucket.lock().unwrap() = Some(bucket);
        if self.log.why_not().is_some() {
            return Ok(());
        }
        let (weak, log) = (Arc::downgrade(self), Arc::clone(&self.log));
        let judge = move || {
            let Ok(log) = log.wait_recovered() else {
                return;
            };
            while let Some(me) = weak.upgrade().filter(|me| !me.is_stopped()) {
                let old = Arc::clone(&me.old);
                let has_names = me.only.is_some() || old.table.lock().unwrap().is_some();
                let is_done = match has_names {
                    true => me.judge_records_now() == 0,
                    false => log.old_records().is_empty(),
                };
                if is_done {
                    return;
                }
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
        let before = self.old.table.lock().unwrap().replace(table);
        if before.is_none() {
            self.judge_records_soon();
        }
    }

    /// One pass over the records from before this start. Returns how many volumes
    /// still have some.
    pub fn judge_records_now(&self) -> usize {
        self.judge_records_at(now_secs(), Duration::ZERO)
    }

    /// For tests: as if it were `now`, and `passed` more had passed since the start.
    #[doc(hidden)]
    pub fn judge_records_at(&self, now: u64, passed: Duration) -> usize {
        let bucket = self.old.bucket.lock().unwrap().clone();
        self.judge_all(&Pass {
            now,
            passed,
            bucket: bucket.unwrap_or_else(|| Arc::clone(&self.bucket)),
            end: None,
        })
    }

    /// The last pass, when the process stops. It reads through the bucket of the beats:
    /// with a store that does not answer, no request there takes long.
    pub(super) fn judge_last_records(&self) {
        let most = LAST_PASS.min(self.policy.stale_after / 3);
        self.judge_all(&Pass {
            now: now_secs(),
            passed: Duration::ZERO,
            bucket: Arc::clone(&self.bucket),
            end: Some(Instant::now() + most),
        });
    }

    fn judge_all(&self, pass: &Pass) -> usize {
        let Some(log) = self.log.current() else {
            return 0;
        };
        let found = log.old_records();
        // Before any volume is locked, since whoever opens one waits for its lock.
        let all_named = self.find_names(&found, pass);
        let (mut left, mut unknown) = (0, 0);
        for records in found.chunk_by(|a, b| a.volume == b.volume) {
            let volume = records[0].volume;
            // Somebody who opens it now needs them, or the next pass sees.
            let Some(_lock) = self.log.try_lock_volume(volume) else {
                left += 1;
                continue;
            };
            if let Some(needs) = self.open_needs_old_records(&volume) {
                match needs {
                    true => left += 1,
                    // Nothing is missing: a commit has them, or the takeover has
                    // said what was lost.
                    false => log.release(volume),
                }
                continue;
            }
            match self.judge(&log, volume, records, pass, all_named) {
                Judged::Needed => left += 1,
                Judged::Unknown => (left, unknown) = (left + 1, unknown + 1),
                Judged::Over(vol) => self.release(&log, &vol, records),
            }
        }
        self.old.unknown.store(unknown, SeqCst);
        left
    }

    /// None: this process does not have it open. Ask under its lock, without which
    /// nobody opens it.
    fn open_needs_old_records(&self, volume: &VolumeId) -> Option<bool> {
        let open = self.open_as(volume);
        (!open.is_empty()).then(|| open.iter().any(|v| v.needs_old_records()))
    }

    fn open_as(&self, volume: &VolumeId) -> Vec<Arc<ObjectVolume>> {
        let volumes = self.volumes.lock().unwrap();
        let open = volumes.get(volume).into_iter().flatten();
        let open = open.filter_map(|v| v.upgrade());
        open.filter(|v| !v.is_fenced()).collect()
    }

    /// Judge the records of a volume that is not open here.
    fn judge(
        &self,
        log: &LocalLog,
        volume: VolumeId,
        records: &[Found],
        pass: &Pass,
        all_named: bool,
    ) -> Judged {
        if self.old.names.lock().unwrap().needed.contains(&volume) {
            return Judged::Needed;
        }
        let Some(name) = self.name_of(&volume) else {
            return match all_named {
                true => self.judge_unknown(log, volume, records, pass),
                false => Judged::Needed,
            };
        };
        self.old.names.lock().unwrap().unknown.remove(&volume);
        if pass.is_over() {
            return Judged::Needed;
        }
        match self.newest(&pass.bucket, &name) {
            Ok(Some(m)) if m.uuid == volume => match may_need(&m, |id| Holds::of(log, id)) {
                true => {
                    if self.is_ours(&m) {
                        self.old.names.lock().unwrap().needed.insert(volume);
                    }
                    Judged::Needed
                }
                false => Judged::Over(format!("volume {name}")),
            },
            // It was deleted, and perhaps made again.
            Ok(_) => {
                let mut names = self.old.names.lock().unwrap();
                names.names.remove(&volume);
                names.uuids.remove(&name);
                drop(names);
                self.judge_unknown(log, volume, records, pass)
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
        pass: &Pass,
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
        let long_ago = |time: u64| time.saturating_add(UNKNOWN_AGE_SECS) < pass.now;
        let over = is_listed
            && since.elapsed() + pass.passed >= UNKNOWN_FOR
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

    fn newest(&self, bucket: &Arc<dyn Bucket>, vol: &str) -> std::io::Result<Option<Manifest>> {
        ManifestLog::in_bucket(Arc::clone(bucket), &VolumeKeys::new(&self.root, vol)?).head(0)
    }

    /// The name of a volume, as far as it is known here. Sends no request.
    fn name_of(&self, volume: &VolumeId) -> Option<String> {
        if let Some(v) = self.open_as(volume).first() {
            return Some(v.vol_id().to_string());
        }
        let table = self.old.table.lock().unwrap().clone();
        if let Some(j) = table.as_ref().and_then(|t| t.by_uuid(volume)) {
            return Some(j.volume.clone());
        }
        self.old.names.lock().unwrap().names.get(volume).cloned()
    }

    /// If a volume of `found` has no name: ask the bucket for the UUIDs of those that
    /// the process before had and that no junction table has, each once. False: that
    /// was not possible for all of them, so nobody can say that a name is missing.
    fn find_names(&self, found: &[Found], pass: &Pass) -> bool {
        if found.iter().all(|f| self.name_of(&f.volume).is_some()) {
            return true;
        }
        let table = self.old.table.lock().unwrap().clone();
        let listed = |vol: &String| table.as_ref().is_some_and(|t| t.by_volume(vol).is_some());
        let mut ask: Vec<String> = self.only.iter().cloned().chain(self.left()).collect();
        ask.retain(|vol| !listed(vol));
        {
            let names = self.old.names.lock().unwrap();
            ask.retain(|vol| !names.uuids.contains_key(vol));
        }
        let (next, all, goes_on) = (
            AtomicUsize::new(0),
            AtomicBool::new(true),
            AtomicBool::new(true),
        );
        let look = || {
            while let Some(vol) = ask.get(next.fetch_add(1, SeqCst)) {
                if pass.is_over() || !goes_on.load(SeqCst) {
                    return all.store(false, SeqCst);
                }
                match self.newest(&pass.bucket, vol) {
                    Ok(m) => {
                        let uuid = m.map(|m| m.uuid);
                        let mut names = self.old.names.lock().unwrap();
                        names.uuids.insert(vol.clone(), uuid);
                        uuid.map(|uuid| names.names.insert(uuid, vol.clone()));
                    }
                    Err(e) => {
                        all.store(false, SeqCst);
                        // One that cannot be read says nothing about the others.
                        goes_on.fetch_and(!is_temporary(&e), SeqCst);
                    }
                }
            }
        };
        std::thread::scope(|s| {
            for _ in 1..ask.len().min(NAMES_AT_ONCE) {
                // Without more threads it takes longer.
                let _ = std::thread::Builder::new().spawn_scoped(s, look);
            }
            look();
        });
        all.into_inner()
    }

    /// If more than half of the log is in use: the first volumes among those that keep
    /// its oldest segment, by name. Sends no request: this is asked for when the store
    /// is slow or away.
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

    /// For an operator: each volume of `held` by its name, if that is known here.
    pub(super) fn named(&self, held: &[(VolumeId, u64)]) -> Vec<String> {
        let name = |v| self.name_of(v).unwrap_or_else(|| hex_id(v));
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
