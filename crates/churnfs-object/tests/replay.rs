//! A volume whose last changes were confirmed by the log of its node, and then the
//! process is gone: who opens the volume again, with what, and what is said of it.
//! No client gets an answer from the log before item 3.37, so the test is the
//! server: a change counts as confirmed by the same three questions.

mod common;
mod ownership_common;

use std::collections::BTreeMap;
use std::io::BufRead;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use churnfs_core::engine::{Fs, FsError, Op, Record, ROOT_INO};
use churnfs_object::keys::test_id;
use churnfs_object::liveness::{
    acquire_volume, acquire_volume_unless, break_session, force_volume, read_session, AcceptLoss,
    Begun, Break, Free, Given, LivenessPolicy, NodeLease, SessionState, Started,
};
use churnfs_object::local_log::sim::{Rng, SimDisk};
use churnfs_object::local_log::{
    Disk, DiskFile, LocalLog, LogDir, LogNotify, LogOptions, Outcome, VolumeId,
};
use churnfs_object::namespace::{NamespaceLog, NsTable};
use churnfs_object::{
    create_volume, open_volume_read_only, Bucket, BucketOp, CreateError, ETag, Fault, FaultBucket,
    Manifest, ManifestLog, MemObjectStore, ObjectVolume, VolumeKeys,
};
use common::cut::Cut;
use common::dir_bucket::DirBucket;
use ownership_common::{session_of, Gate, HOUR};

const LONG: Duration = Duration::from_secs(60);

struct Silent;

impl LogNotify for Silent {
    fn logged(&self, _: VolumeId, _: u64, _: Outcome) {}
}

/// Nobody is silent for long enough, and a try follows soon after the last one.
fn steady() -> LivenessPolicy {
    LivenessPolicy {
        interval: Duration::from_millis(20),
        stale_after: HOUR,
        margin: HOUR,
    }
}

/// Whoever has no proof waits for a second.
fn quick() -> LivenessPolicy {
    LivenessPolicy {
        interval: Duration::from_millis(50),
        stale_after: Duration::from_millis(700),
        margin: Duration::from_millis(300),
    }
}

fn mem() -> Arc<dyn Bucket> {
    Arc::new(MemObjectStore::new())
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + LONG;
    while !done() {
        assert!(Instant::now() < end, "no {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Another directory than the one of the process before.
fn other_dir(disk: &SimDisk) -> Result<LogDir, String> {
    dir_on(disk).map(|dir| dir.on_boot("other"))
}

fn dir_on(disk: &SimDisk) -> Result<LogDir, String> {
    dir_that_may_vanish(disk, false)
}

fn dir_that_may_vanish(disk: &SimDisk, may_vanish: bool) -> Result<LogDir, String> {
    let options = LogOptions {
        size: 64 << 20,
        may_vanish,
    };
    LogDir::on(Arc::new(disk.clone()), &options).map_err(|e| e.to_string())
}

/// The volumes that there are, and what was confirmed of each: the file and its
/// content.
type Ledger = BTreeMap<String, Vec<u8>>;

fn volume(store: &Arc<dyn Bucket>, vol: &str) -> VolumeId {
    let (fs, _) = create_volume(store.clone(), "r", test_id(vol), "mkfs", 1 << 20).unwrap();
    fs.uuid()
}

fn newest(store: &Arc<dyn Bucket>, vol: &str) -> Manifest {
    let keys = VolumeKeys::new("r", test_id(vol)).unwrap();
    let log = ManifestLog::in_bucket(store.clone(), &keys);
    log.head(0).unwrap().unwrap()
}

/// One process of a node, with the volumes that it has open. Dropping it is a
/// crash.
struct Proc {
    store: Arc<dyn Bucket>,
    /// Always there.
    it: Option<Started>,
    open: BTreeMap<String, (Fs, Arc<ObjectVolume>)>,
}

/// Threads of a killed process are gone at once. Here they have to be waited for, or
/// two processes would use one disk. The beats end first: one without the volumes would
/// tell the next process that there are none.
impl Drop for Proc {
    fn drop(&mut self) {
        let it = self.it.take().unwrap();
        if std::thread::panicking() {
            return;
        }
        until("end of the recovery", || {
            it.log.current().is_some() || it.log.why_not().is_some()
        });
        let log = it.log.current().map(|log| Arc::downgrade(&log));
        let lease = Arc::downgrade(&it.lease);
        drop(it);
        until("end of the beats", || lease.strong_count() == 0);
        self.open.clear();
        until("end of the log", || {
            log.as_ref().is_none_or(|l| l.strong_count() == 0)
        });
    }
}

impl Proc {
    fn start(store: &Arc<dyn Bucket>, node: &str, disk: &SimDisk) -> Proc {
        Proc::with(store, node, dir_on(disk), steady())
    }

    fn with(
        store: &Arc<dyn Bucket>,
        node: &str,
        dir: Result<LogDir, String>,
        policy: LivenessPolicy,
    ) -> Proc {
        Proc::accepting(store, node, dir, policy, AcceptLoss::default())
    }

    fn accepting(
        store: &Arc<dyn Bucket>,
        node: &str,
        dir: Result<LogDir, String>,
        policy: LivenessPolicy,
        accept: AcceptLoss,
    ) -> Proc {
        let (notify, s) = (Arc::new(Silent), store.clone());
        let it = NodeLease::start_with_log(s, "r", node, policy, dir, notify, None, accept);
        Proc {
            store: store.clone(),
            it: Some(it.unwrap()),
            open: BTreeMap::new(),
        }
    }

    fn it(&self) -> &Started {
        self.it.as_ref().unwrap()
    }

    fn lease(&self) -> &Arc<NodeLease> {
        &self.it().lease
    }

    fn log(&self) -> Arc<LocalLog> {
        until("log that is ready", || self.it().log.ready().is_some());
        self.it().log.ready().unwrap()
    }

    fn try_open(&mut self, vol: &str) -> Result<Free, FsError> {
        let (fs, sink, why) =
            acquire_volume(&self.store, "r", test_id(vol), &self.it().lease, |_| {})?;
        self.open.insert(vol.into(), (fs, sink));
        Ok(why)
    }

    /// Open `vol`, and give its changes to the log.
    fn serve(&mut self, vol: &str) -> Free {
        let why = self.try_open(vol).unwrap();
        self.attach(vol);
        why
    }

    fn attach(&mut self, vol: &str) {
        let log = self.log();
        let (fs, sink) = self.open.get_mut(vol).unwrap();
        sink.attach_log(fs, log).unwrap();
    }

    fn sink(&self, vol: &str) -> &Arc<ObjectVolume> {
        &self.open[vol].1
    }

    fn create(&mut self, vol: &str, name: &str, data: &[u8]) {
        let fs = &mut self.open.get_mut(vol).unwrap().0;
        let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 1, 2).unwrap();
        fs.write(ino, 0, data).unwrap();
    }

    fn commit(&mut self, vol: &str) {
        self.open.get_mut(vol).unwrap().0.commit().unwrap();
    }

    /// Is every change up to now confirmed by the log?
    fn is_confirmed(&self, vol: &str) -> bool {
        let (fs, sink) = &self.open[vol];
        let (m, seq) = (sink.last_manifest(), fs.last_seq().unwrap());
        let log = self.log();
        until("answer of the log", || {
            log.want(m.uuid, m.epoch, seq).is_some()
        });
        let safe = log.want(m.uuid, m.epoch, seq);
        matches!(safe, Some(Outcome::SafeTo(at)) if at >= seq)
            && sink.mark_holds()
            && sink.serving()
    }

    /// Make a file that only the log has, and that a client was told of.
    fn confirm(&mut self, vol: &str, name: &str, ledger: &mut Ledger) {
        let data = vec![name.len() as u8; 100 + 37 * name.len()];
        self.create(vol, name, &data);
        assert!(self.is_confirmed(vol), "{name} was not confirmed");
        ledger.insert(name.into(), data);
    }

    /// Serve a volume whose commits have the mark.
    fn serve_marked(&mut self, vol: &str, ledger: &mut Ledger) -> Free {
        let why = self.serve(vol);
        let name = format!("first of epoch {}", self.sink(vol).last_manifest().epoch);
        self.create(vol, &name, b"x");
        self.commit(vol);
        ledger.insert(name, b"x".to_vec());
        why
    }

    fn lacks(&self, vol: &str, ledger: &Ledger) -> Vec<String> {
        lacks(&self.open[vol].0, ledger)
    }
}

/// As another node that finds the session silent.
fn break_it(store: &Arc<dyn Bucket>, lease: &NodeLease) {
    let (node, session) = (lease.node(), lease.session());
    until("end of the session", || {
        let (object, version) = read_session(&**store, "r", node, session).unwrap().unwrap();
        let watched = (object.as_ref(), &version);
        let end = break_session(&**store, "r", node, session, watched, ("x", 1)).unwrap();
        // It may have beaten just now.
        end != Break::Changed
    });
}

/// As `--accept-log-loss`, for these volumes or for all.
fn accept(volumes: &[&str]) -> AcceptLoss {
    let volumes: Vec<String> = volumes.iter().map(|v| test_id(v).to_string()).collect();
    AcceptLoss {
        all: volumes.is_empty(),
        volumes,
    }
}

/// The junctions of a cluster, each with its volume.
fn junctions(store: &Arc<dyn Bucket>, volumes: &[(&str, &str)]) -> Arc<NsTable> {
    let ns = NamespaceLog::new(store.clone(), "r").unwrap();
    for (name, vol) in volumes {
        ns.add(store, "r", name, test_id(vol)).unwrap();
    }
    ns.table().unwrap()
}

fn hex(uuid: &VolumeId) -> String {
    uuid.iter().map(|b| format!("{b:02x}")).collect()
}

fn delete_volume(store: &Arc<dyn Bucket>, vol: &str) {
    let prefix = format!("r/vol/{}", test_id(vol));
    let keys = store.list_after(&prefix, None).unwrap();
    assert!(!keys.is_empty());
    for key in keys {
        store.delete(&key).unwrap();
    }
}

/// What of `ledger` is not in `fs`.
fn lacks(fs: &Fs, ledger: &Ledger) -> Vec<String> {
    let there = |(name, data): &(&String, &Vec<u8>)| {
        let found = fs.lookup(ROOT_INO, name.as_bytes()).unwrap();
        found.is_some_and(|(ino, _)| fs.read(ino, 0, 1 << 20).unwrap() == **data)
    };
    let gone = ledger.iter().filter(|f| !there(f));
    gone.map(|(name, _)| name.clone()).collect()
}

fn refused(r: Result<Free, FsError>) -> String {
    match r {
        Ok(_) => panic!("it was opened"),
        Err(e) => e.to_string(),
    }
}

/// The same node has the changes again, without a word. The first commit has them,
/// and after that the log and the manifest are as if nothing had been.
#[test]
fn what_was_confirmed_is_replayed() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let uuid = volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    for i in 0..10 {
        p.confirm("v", &format!("f{i}"), &mut ledger);
    }
    drop(p);

    let mut p = Proc::start(&store, "n", &disk);
    assert_eq!(p.it().how, Begun::Continued);
    // Two changes for each file.
    assert_eq!(p.try_open("v").unwrap(), Free::Ours);
    let sink = p.sink("v").clone();
    assert_eq!((sink.replayed(), sink.loss()), (20, None));
    assert!(p.lacks("v", &ledger).is_empty());
    assert!(newest(&store, "v").log.is_some() && sink.needs_old_records());
    let log = p.log();
    assert_eq!(log.old_records_of(&uuid).len(), 1);
    // Without a hook, as if the log had no space for its first frame.
    p.commit("v");
    assert!(newest(&store, "v").log.is_none() && !sink.needs_old_records());
    assert!(log.old_records_of(&uuid).is_empty() && log.held().is_empty());
    // There is nothing more to say.
    let generation = newest(&store, "v").generation;
    p.commit("v");
    assert_eq!(newest(&store, "v").generation, generation);
    drop((sink, log, p));

    let mut p = Proc::start(&store, "n", &disk);
    p.serve("v");
    assert_eq!(p.sink("v").replayed(), 0);
    assert!(p.lacks("v", &ledger).is_empty());
}

/// A mark with nothing behind it: one commit takes it away, although nothing has
/// changed.
#[test]
fn a_mark_without_records_needs_one_commit() {
    let (store, disk) = (mem(), SimDisk::new(1));
    volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    drop(p);
    let mut p = Proc::start(&store, "n", &disk);
    p.try_open("v").unwrap();
    assert_eq!(p.sink("v").replayed(), 0);
    let before = newest(&store, "v");
    assert!(before.log.is_some());
    for _ in 0..3 {
        p.commit("v");
    }
    let after = newest(&store, "v");
    assert!(after.log.is_none() && after.loss.is_none());
    assert_eq!(after.generation, before.generation + 1);
    assert!(p.lacks("v", &ledger).is_empty());
}

/// After a replay the log gets new changes, and the process dies before the first
/// commit. The records of both epochs are in the log, and only the older ones were
/// confirmed. A pass that decided by the newer ones would drop both.
#[test]
fn a_second_crash_before_the_first_commit() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let uuid = volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    for i in 0..5 {
        p.confirm("v", &format!("f{i}"), &mut ledger);
    }
    drop(p);
    for round in 0..3 {
        let mut p = Proc::start(&store, "n", &disk);
        let log = p.log();
        // Before the volume is open, and while it is.
        assert_eq!(p.lease().judge_records_now(), 1);
        assert_eq!(log.old_records_of(&uuid).len(), 1 + round);
        p.serve("v");
        assert_eq!(p.lease().judge_records_now(), 1);
        assert_eq!(log.old_records_of(&uuid).len(), 1 + round);
        assert!(p.lacks("v", &ledger).is_empty(), "round {round}");
        // So many that the log writes them without being asked.
        p.create("v", &format!("lost {round}"), &vec![7; 200 << 10]);
        let (fs, sink) = &p.open["v"];
        assert!(!sink.mark_holds());
        let (m, seq) = (sink.last_manifest(), fs.last_seq().unwrap());
        until("frame", || log.want(m.uuid, m.epoch, seq).is_some());
    }
    let mut p = Proc::start(&store, "n", &disk);
    p.serve("v");
    assert!(p.lacks("v", &ledger).is_empty());
    assert!(p.sink("v").loss().is_none());
    p.commit("v");
    assert!(p.log().old_records_of(&uuid).is_empty());
}

/// A store in which no key may be created twice with different bytes. After each of
/// the next `failures` takeovers it has no data to read, until the next try, which looks
/// at the manifests first.
#[derive(Default)]
struct Strict {
    inner: MemObjectStore,
    tried: Mutex<BTreeMap<String, Vec<u8>>>,
    failures: Mutex<u32>,
    away: Mutex<bool>,
}

impl Strict {
    fn read(&self, key: &str) -> std::io::Result<()> {
        let data = ["/seg/", "/pack/", "/cpack/"]
            .iter()
            .any(|d| key.contains(d));
        match data && *self.away.lock().unwrap() {
            true => Err(std::io::Error::other("the store is away")),
            false => Ok(()),
        }
    }
}

impl Bucket for Strict {
    fn get(&self, key: &str) -> std::io::Result<Option<Vec<u8>>> {
        if key.contains("/manifest/") {
            *self.away.lock().unwrap() = false;
        }
        self.read(key)?;
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, at: u64, len: u64) -> std::io::Result<Option<Vec<u8>>> {
        self.read(key)?;
        self.inner.get_range(key, at, len)
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        // Two nodes may want the same manifest.
        if !key.contains("/manifest/") {
            let mut tried = self.tried.lock().unwrap();
            let before = tried.entry(key.into()).or_insert_with(|| data.clone());
            assert!(*before == data, "{key} was made twice, with other bytes");
        }
        let made = self.inner.put_create_etag(key, data)?;
        if key.contains("/manifest/") {
            let mut left = self.failures.lock().unwrap();
            *self.away.lock().unwrap() = *left > 0;
            *left = left.saturating_sub(1);
        }
        Ok(made)
    }
    churnfs_object::pass_on!(
        inner: list_after head list_meta get_if_changed put_etag put_if_match delete
    );
}

/// The process is killed after each request of an opening and of its first commit,
/// twice in a row.
#[test]
fn killed_at_each_request_of_an_opening() {
    for left in 0.. {
        let strict: Arc<dyn Bucket> = Arc::new(Strict::default());
        let cut = Cut::new(&strict, u64::MAX);
        let (store, disk): (Arc<dyn Bucket>, _) = (cut.clone(), SimDisk::new(left));
        volume(&store, "v");
        let mut ledger = Ledger::new();
        let mut p = Proc::start(&store, "n", &disk);
        p.serve_marked("v", &mut ledger);
        for i in 0..4 {
            p.confirm("v", &format!("f{i}"), &mut ledger);
        }
        drop(p);
        let mut all = false;
        for _ in 0..2 {
            let p = Proc::start(&store, "n", &disk);
            p.log();
            let lease = p.lease();
            let over = AtomicBool::new(false);
            cut.set_left(left);
            std::thread::scope(|s| {
                s.spawn(|| {
                    until("death", || cut.left() == 0 || over.load(Ordering::SeqCst));
                    // Otherwise it would ask for the fate of its manifest for ever.
                    let _ = lease.stop();
                });
                let got = acquire_volume(&store, "r", test_id("v"), lease, |_| {});
                all = got.is_ok_and(|(mut fs, _, _)| fs.commit().is_ok());
                over.store(true, Ordering::SeqCst);
            });
            cut.set_left(u64::MAX);
        }
        let mut p = Proc::start(&store, "n", &disk);
        p.serve("v");
        assert!(p.lacks("v", &ledger).is_empty(), "killed after {left}");
        assert_eq!(p.sink("v").loss(), None, "killed after {left}");
        if all {
            assert!(left > 8, "only {left} requests");
            break;
        }
    }
}

/// The bucket fails in the replay, several times. Each try has an epoch of its own,
/// so no key is made twice with other bytes.
#[test]
fn the_bucket_fails_in_the_replay() {
    let strict = Arc::new(Strict::default());
    let (store, disk): (Arc<dyn Bucket>, _) = (strict.clone(), SimDisk::new(1));
    volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve("v");
    // Files with data, whose blocks the replay has to read.
    for i in 0..5 {
        p.create("v", &format!("old{i}"), &vec![i; 9000]);
    }
    p.commit("v");
    for i in 0..5u8 {
        let (fs, name) = (&mut p.open.get_mut("v").unwrap().0, format!("old{i}"));
        let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().unwrap();
        fs.write(ino, 100, b"new").unwrap();
        let mut data = vec![i; 9000];
        data[100..103].copy_from_slice(b"new");
        ledger.insert(name, data);
    }
    assert!(p.is_confirmed("v"));
    drop(p);

    let before = newest(&store, "v");
    *strict.failures.lock().unwrap() = 5;
    let mut p = Proc::start(&store, "n", &disk);
    p.serve("v");
    assert_eq!(*strict.failures.lock().unwrap(), 0);
    assert_eq!(newest(&store, "v").epoch, before.epoch + 6);
    assert!(p.lacks("v", &ledger).is_empty());
    assert_eq!(p.sink("v").loss(), None);
    p.commit("v");
    let (fs, _) = open_volume_read_only(store.clone(), "r", test_id("v"), None).unwrap();
    assert!(lacks(&fs, &ledger).is_empty());
}

/// Put a record into the log behind everything that `vol` has, as if the volume had
/// made it.
fn append_raw(p: &Proc, vol: &str, raw: &[u8]) {
    let (fs, sink) = &p.open[vol];
    let (m, seq) = (sink.last_manifest(), fs.last_seq().unwrap() + 1);
    p.log().append(m.uuid, m.epoch, seq, 0, raw, &[]).unwrap();
    until("record", || {
        p.log().want(m.uuid, m.epoch, seq) == Some(Outcome::SafeTo(seq))
    });
}

/// A record that does not fit the volume, or that this build does not know: the
/// volume stays closed, its records stay, and there is one takeover manifest for
/// that and not one for each try. Another volume of the node goes on.
#[test]
fn a_record_that_does_not_fit() {
    for newer in [false, true] {
        let (store, disk) = (mem(), SimDisk::new(1));
        let uuid = volume(&store, "v");
        volume(&store, "w");
        let (mut v, mut w) = (Ledger::new(), Ledger::new());
        let mut p = Proc::start(&store, "n", &disk);
        p.serve_marked("v", &mut v);
        p.serve_marked("w", &mut w);
        p.confirm("v", "f", &mut v);
        p.confirm("w", "f", &mut w);
        let change = p.open["v"].0.change_counter();
        let record = Record {
            time: p.open["v"].0.timestamp_high_water(),
            first: change,
            next: change + 1,
            ino: 0,
            op: Op::Unlink {
                parent: ROOT_INO,
                name: b"nobody",
            },
        };
        let mut raw = record.encode_head();
        raw[0] += u8::from(newer);
        append_raw(&p, "v", &raw);
        drop(p);

        let mut p = Proc::start(&store, "n", &disk);
        let before = newest(&store, "v").generation;
        let said = refused(p.try_open("v"));
        let what = match newer {
            true => "is of a newer build, so start that one",
            false => "does not fit the volume",
        };
        assert!(
            said.contains(&format!("volume {}: change ", test_id("v"))) && said.contains(what),
            "{said}"
        );
        for _ in 0..3 {
            assert_eq!(refused(p.try_open("v")), said);
        }
        assert_eq!(newest(&store, "v").generation, before + 1);
        assert_eq!(p.lease().left(), [test_id("v"), test_id("w")]);
        // Nobody drops it, and nobody gives it away.
        assert_eq!(p.lease().judge_records_now(), 2);
        assert_eq!(p.log().old_records_of(&uuid).len(), 1);
        let gives = p
            .lease()
            .give_left(&store, test_id("v"), Some("m"), &|| true);
        assert_eq!(gives.unwrap_err().to_string(), said);
        p.serve("w");
        assert!(p.lacks("w", &w).is_empty());
        p.commit("w");
        // Others find the session silent, and this node finds it again.
        p.lease().stop_clean().unwrap();
        let object = session_of(&store, "r", p.lease());
        assert_eq!(object.state, SessionState::Live);
        // Another node has to lose it.
        drop(p);
        let m = NodeLease::start(store.clone(), "r", "m", steady()).unwrap();
        let e = force_volume(&store, "r", test_id("v"), &m, false)
            .err()
            .unwrap();
        assert!(
            e.to_string().contains("the log of node n may hold changes"),
            "{e}"
        );
        assert_eq!(newest(&store, "v").generation, before + 1);
        let (fs, sink) = force_volume(&store, "r", test_id("v"), &m, true).unwrap();
        assert!(sink.loss().unwrap().open);
        assert_eq!(lacks(&fs, &v), ["f"]);
    }
}

/// A change is missing in the log, and later ones are there. Nobody can say that the
/// one that is missing was not confirmed, so the volume stays closed.
#[test]
fn a_change_that_is_missing_before_others() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let uuid = volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    let (log, last) = (p.log(), p.open["v"].0.last_seq().unwrap());
    let epoch = p.sink("v").last_manifest().epoch;
    // As if the bucket had everything before it.
    log.append(uuid, epoch, last + 2, last + 1, b"later", &[])
        .unwrap();
    until("record", || {
        log.want(uuid, epoch, last + 2) == Some(Outcome::SafeTo(last + 2))
    });
    drop((log, p));

    let mut p = Proc::start(&store, "n", &disk);
    let said = refused(p.try_open("v"));
    let what = format!(
        "change {} is missing in the log of this node, which has later ones",
        last + 1
    );
    assert!(said.contains(&what), "{said}");
    assert_eq!(p.lease().judge_records_now(), 1);
    assert!(!p.log().old_records_of(&uuid).is_empty());
    drop(p);
    let mut p = Proc::accepting(&store, "n", dir_on(&disk), steady(), accept(&["v"]));
    p.try_open("v").unwrap();
    assert!(p.lacks("v", &ledger).is_empty());
    assert!(p.sink("v").loss().unwrap().open);
}

/// The operator gives up a record that nobody can replay: what comes before it is
/// there, and the loss is said. Also if the volume is then given to another node.
#[test]
fn a_record_that_is_given_up() {
    for (by_junction, given) in [(false, false), (true, false), (false, true)] {
        let (store, disk) = (mem(), SimDisk::new(1));
        let uuid = volume(&store, "v");
        volume(&store, "w");
        let (mut v, mut w) = (Ledger::new(), Ledger::new());
        let mut p = Proc::start(&store, "n", &disk);
        p.serve_marked("v", &mut v);
        p.serve_marked("w", &mut w);
        p.confirm("v", "f", &mut v);
        append_raw(&p, "v", b"nobody can read this");
        drop(p);
        let before = newest(&store, "v").epoch;

        let table = junctions(&store, &[("home", "v"), ("other", "w")]);
        // Of another volume it says nothing.
        let other = accept(&["w"]);
        let mut p = Proc::accepting(&store, "n", dir_on(&disk), steady(), other);
        let said = refused(p.try_open("v"));
        let option = format!("start with --accept-log-loss={}", hex(&uuid));
        assert!(said.contains(&option), "{said}");
        drop(p);
        let mut it = accept(&["v"]);
        if by_junction {
            it.volumes = vec!["home".into()];
        }
        let mut p = Proc::accepting(&store, "n", dir_on(&disk), steady(), it);
        p.lease().set_names(table);
        if given {
            let done = p
                .lease()
                .give_left(&store, test_id("v"), Some("m"), &|| true);
            assert_eq!(done.unwrap(), Given::Away);
        } else {
            p.try_open("v").unwrap();
            assert!(p.lacks("v", &v).is_empty());
            // One epoch for the try in each start, and one for the loss.
            assert_eq!(p.sink("v").last_manifest().epoch, before + 3);
            p.commit("v");
        }
        let m = newest(&store, "v");
        assert!(
            m.log.is_none() && m.loss.as_ref().is_some_and(|l| l.open),
            "{m:?}"
        );
        assert!(p.log().old_records_of(&uuid).is_empty());
        assert_eq!(p.lease().losses(), 1);
        let (fs, _) = open_volume_read_only(store.clone(), "r", test_id("v"), None).unwrap();
        assert!(lacks(&fs, &v).is_empty());
        p.serve("w");
        assert_eq!(p.sink("w").loss(), None);
    }
}

/// Damage the newest segment that has records, from the place where the log was at
/// `from` on.
fn damage(disk: &SimDisk, from: churnfs_object::local_log::Place) {
    let name = format!("log-{:016x}", from.segno);
    let names = disk.names();
    let name = names.iter().find(|n| **n == name).unwrap_or_else(|| {
        panic!("no {name} in {names:?}");
    });
    let mut content = disk.content(name).unwrap();
    content[from.pos as usize..].fill(0x5a);
    disk.set_content(name, Some(content));
}

/// The log was damaged: what it has is replayed, and the loss is said. Also if the
/// volume is opened only in the next start but one, and if nothing of it is left.
#[test]
fn a_damaged_log_says_what_it_lacks() {
    for (nothing_left, later) in [(false, false), (false, true), (true, false), (true, true)] {
        let (store, disk) = (mem(), SimDisk::new(1));
        volume(&store, "v");
        let (mut kept, mut lost) = (Ledger::new(), Ledger::new());
        let mut p = Proc::start(&store, "n", &disk);
        p.serve_marked("v", &mut kept);
        if !nothing_left {
            p.confirm("v", "before", &mut kept);
        }
        let at = p.log().synced();
        p.confirm("v", "behind", &mut lost);
        // Only what a beat has said is missed. The rest is as if it had never been.
        p.lease().round();
        drop(p);
        damage(&disk, at);
        if later {
            // It writes its first frames, and is killed before it opens the volume.
            drop(Proc::start(&store, "n", &disk).log());
        }
        let mut p = Proc::start(&store, "n", &disk);
        let marked = newest(&store, "v").log.unwrap();
        p.serve("v");
        let loss = p.sink("v").loss().expect("a loss");
        assert!(loss.open && loss.node == "n" && loss.kept == marked.time);
        assert!(p.lacks("v", &kept).is_empty(), "{nothing_left} {later}");
        assert_eq!(p.lacks("v", &lost), ["behind"]);
        p.commit("v");
        drop(p);
        // It is said once.
        let at = loss.at;
        let mut p = Proc::start(&store, "n", &disk);
        p.serve("v");
        assert_eq!(p.sink("v").loss().unwrap().at, at);
    }
}

/// The disk is not mounted, and somebody starts the server on an empty directory,
/// or without one. It does not give up its own changes.
#[test]
fn an_own_log_that_is_away_is_waited_for() {
    let (store, disk) = (mem(), SimDisk::new(1));
    for v in ["v", "w", "plain"] {
        volume(&store, v);
    }
    let (mut v, mut w) = (Ledger::new(), Ledger::new());
    let mut p = Proc::with(&store, "n", dir_on(&disk), quick());
    p.serve_marked("v", &mut v);
    p.serve_marked("w", &mut w);
    let old = disk.copy();
    p.confirm("v", "f", &mut v);
    p.confirm("w", "f", &mut w);
    p.lease().round();
    drop(p);
    let before = (newest(&store, "v"), newest(&store, "w"));
    let empty = SimDisk::new(2);
    // It is found to be old, and has no space for the new ID that it needs.
    let full = SimDisk::new(3);
    full.put_back(&old);
    full.set_full(true);
    for (file, dir) in [
        ("f", other_dir(&empty)),
        ("g", Err("no such disk".to_string())),
        ("h", other_dir(&full)),
    ] {
        let why = dir.as_ref().err().cloned();
        let mut p = Proc::with(&store, "n", dir, quick());
        assert_eq!(p.it().how, Begun::AfterWait);
        let said = refused(p.try_open("v"));
        let why = why.unwrap_or_else(|| match file {
            "f" => "it is not the log that this node used last".into(),
            _ => "No space left on device".into(),
        });
        let time = "this node confirmed changes after 2";
        assert!(said.contains(time) && said.contains(&why), "{said}");
        assert_eq!(refused(p.try_open("v")), said);
        let second = refused(p.try_open("w"));
        let (v, w) = (test_id("v"), test_id("w"));
        let closed = format!("volume {w}: closed for the same reason as {v}");
        assert!(second.ends_with(&closed));
        assert_eq!(p.lease().refused().len(), 2);
        // All others are served, without the log.
        p.try_open("plain").unwrap();
        p.create("plain", file, b"x");
        p.commit("plain");
        assert!(p.it().log.ready().is_none());
    }
    // A build that knows nothing of the log, in between.
    drop(NodeLease::start(store.clone(), "r", "n", quick()).unwrap());
    assert_eq!((newest(&store, "v"), newest(&store, "w")), before);

    let mut p = Proc::with(&store, "n", dir_on(&disk), quick());
    for (vol, ledger) in [("v", &v), ("w", &w)] {
        p.serve(vol);
        assert_eq!(p.sink(vol).loss(), None);
        assert!(p.lacks(vol, ledger).is_empty());
    }
}

/// Another node was faster. It says what may be lost, and the records here are of no
/// use any more.
#[test]
fn another_node_was_faster() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let uuid = volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::with(&store, "n", dir_on(&disk), quick());
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    drop(p);
    let mut m = Proc::with(&store, "m", dir_on(&SimDisk::new(2)), quick());
    assert_eq!(m.serve("v"), Free::Broken);
    assert!(m.sink("v").loss().unwrap().open);
    assert_eq!(m.lacks("v", &ledger), ["f"]);

    let p = Proc::with(&store, "n", dir_on(&disk), quick());
    let log = p.log();
    assert_eq!(log.old_records_of(&uuid).len(), 1);
    // The session has ended, so the volume is not on the list of this process.
    assert!(p.lease().left().is_empty());
    assert_eq!(p.lease().judge_records_now(), 0);
    assert_eq!(p.lease().old_records(), (2, 0));
    assert!(log.old_records().is_empty() && log.held().is_empty());
}

/// The records are judged while the manifest names an earlier session of this node.
/// Another node can take the volume then, so the answer of this pass is not for good.
#[test]
fn another_node_is_faster_after_a_pass() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let uuid = volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    break_it(&store, p.lease());
    drop(p);
    let p = Proc::start(&store, "n", &disk);
    let (log, marked) = (p.log(), newest(&store, "v"));
    assert_ne!(marked.session, p.lease().session());
    assert_eq!(marked.log.unwrap().log, log.id());
    assert_eq!(p.lease().judge_records_now(), 1);

    let mut m = Proc::start(&store, "m", &SimDisk::new(2));
    assert_eq!(m.serve("v"), Free::Broken);
    assert!(m.sink("v").loss().unwrap().open);
    assert_eq!(p.lease().judge_records_now(), 0);
    assert!(log.old_records_of(&uuid).is_empty());
    assert_eq!(p.lease().old_records(), (2, 0));
}

/// The takeover manifest of a process is still under way when the process says that it
/// has stopped. It names a session that has stopped cleanly, and keeps the mark of the
/// crash before that.
#[test]
fn a_takeover_arrives_after_the_end() {
    for here in [true, false] {
        let (store, disk) = (mem(), SimDisk::new(1));
        volume(&store, "v");
        let mut ledger = Ledger::new();
        let mut p = Proc::start(&store, "n", &disk);
        p.serve_marked("v", &mut ledger);
        p.confirm("v", "f", &mut ledger);
        drop(p);
        let gate = Gate::new(store.clone());
        let held: Arc<dyn Bucket> = gate.clone();
        // Another node ends the session, and takes nothing. So this node begins one
        // that could end clean.
        {
            let p = Proc::start(&store, "n", &disk);
            break_it(&store, p.lease());
        }
        let p = Proc::start(&store, "n", &disk);
        assert_eq!(p.it().how, Begun::AfterStop);
        p.log();
        gate.hold(|op, key| op == BucketOp::PutCreate && key.contains("/manifest/"));
        let lease = p.lease().clone();
        let opens = std::thread::spawn(move || {
            let stop = || true;
            let r = acquire_volume_unless(&held, "r", test_id("v"), &lease, |_| {}, stop);
            assert!(!matches!(r, Ok(Some(_))));
        });
        let call = gate.next(LONG).expect("a takeover manifest");
        // First the end: otherwise the next try may be faster, and succeed.
        p.lease().stop_clean().unwrap();
        gate.fail(&call);
        gate.open();
        opens.join().unwrap();
        drop(p);
        gate.deliver(&call);
        let m = newest(&store, "v");
        assert!(m.log.unwrap().epoch < m.epoch);
        let node = if here { "n" } else { "m" };
        let other = SimDisk::new(2);
        let disk = if here { &disk } else { &other };
        let mut p = Proc::start(&store, node, disk);
        if here {
            p.serve("v");
            assert!(p.lacks("v", &ledger).is_empty());
            assert_eq!(p.sink("v").loss(), None);
        } else {
            let (fs, sink) = force_volume(&store, "r", test_id("v"), p.lease(), true).unwrap();
            assert!(sink.loss().unwrap().open);
            assert_eq!(lacks(&fs, &ledger), ["f"]);
        }
    }
}

/// Records that the last process has released already, and then a late manifest
/// brings their mark. Nobody can replay them, so it is a loss, and not nothing.
#[test]
fn records_that_were_released_are_not_missed_silently() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let uuid = volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    drop(p);
    let mut p = Proc::start(&store, "n", &disk);
    p.log().release(uuid);
    p.serve("v");
    assert!(p.sink("v").loss().unwrap().open);
    assert_eq!(p.lacks("v", &ledger), ["f"]);
}

/// The log is full at the start, so it cannot write, and nobody gives it changes.
/// The replay makes it free again.
#[test]
fn a_full_log_is_freed_by_the_replay() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let uuid = volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    drop(p);
    disk.set_full(true);
    let gate = Gate::new(store.clone());
    let held: Arc<dyn Bucket> = gate.clone();
    let mut p = Proc::start(&store, "n", &disk);
    p.store = held;
    p.try_open("v").unwrap();
    assert!(p.lacks("v", &ledger).is_empty());
    assert!(p.it().log.ready().is_none());
    // The first commit is under way: a pass drops nothing.
    gate.hold(|op, key| op == BucketOp::PutCreate && key.contains("/manifest/"));
    let log = p.it().log.current().unwrap();
    let (mut fs, sink) = p.open.remove("v").unwrap();
    std::thread::scope(|s| {
        let commits = s.spawn(move || fs.commit().unwrap());
        let call = gate.next(LONG).unwrap();
        assert_eq!(p.lease().judge_records_now(), 1);
        assert_eq!(log.old_records_of(&uuid).len(), 1);
        gate.open();
        drop(call);
        commits.join().unwrap();
    });
    assert!(log.old_records_of(&uuid).is_empty() && !sink.needs_old_records());
    disk.set_full(false);
    until("space", || {
        disk.pass(Duration::from_secs(1));
        p.it().log.ready().is_some()
    });
}

/// The manifest says that nothing is missing, and the log has old records all the
/// same: the process was killed before the log had heard of the last commit. The
/// volume is opened before the log is read, and nobody changes it.
#[test]
fn old_records_of_a_volume_at_rest_go() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let uuid = volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    {
        let (fs, sink) = p.open.get_mut("v").unwrap();
        sink.unmark(fs);
        fs.commit().unwrap();
        assert!(sink.last_manifest().log.is_none());
    }
    drop(p);
    let mut p = Proc::start(&store, "n", &disk);
    p.try_open("v").unwrap();
    let (log, generation) = (p.log(), newest(&store, "v").generation);
    assert_eq!(log.old_records_of(&uuid).len(), 1);
    assert_eq!(p.lease().judge_records_now(), 0);
    assert!(log.old_records_of(&uuid).is_empty());
    // Nothing was missing, so nothing was said.
    assert_eq!(p.lease().old_records(), (0, 0));
    assert_eq!(newest(&store, "v").generation, generation);
    drop((log, p));
    // The same, and the process stops at once.
    let mut p = Proc::start(&store, "n", &disk);
    p.try_open("v").unwrap();
    p.log();
    p.lease().stop_clean().unwrap();
    let object = session_of(&store, "r", p.lease());
    assert_eq!(object.state, SessionState::Stopped);
}

/// A volume of the process before that is at rest goes to another node, with what the
/// log has of it, and nobody waits for the session to end.
#[test]
fn a_volume_that_nobody_opened_is_given_away() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let uuid = volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    drop(p);
    let p = Proc::start(&store, "n", &disk);
    assert_eq!(p.lease().left(), [test_id("v")]);
    // Nobody wants it: it is stored, so that it holds no place in the log.
    let gives = |to, still: &dyn Fn() -> bool| {
        p.lease()
            .give_left(&store, test_id("v"), to, still)
            .unwrap()
    };
    assert_eq!(gives(None, &|| false), Given::NoMore);
    assert_eq!(gives(None, &|| true), Given::Stays);
    let stored = newest(&store, "v");
    assert!(stored.log.is_none() && p.log().old_records_of(&uuid).is_empty());
    assert_eq!(gives(None, &|| true), Given::Stays);
    assert_eq!(newest(&store, "v"), stored);
    assert_eq!(p.lease().left(), [test_id("v")]);

    assert_eq!(gives(Some("m"), &|| true), Given::Away);
    assert_eq!(newest(&store, "v").successor.as_deref(), Some("m"));
    assert!(p.lease().left().is_empty());
    let mut m = Proc::start(&store, "m", &SimDisk::new(2));
    assert_eq!(m.serve("v"), Free::Successor);
    assert!(m.lacks("v", &ledger).is_empty());
    assert_eq!(m.sink("v").loss(), None);
}

/// While a volume is being given away it is assigned to this node again, which opens
/// it and confirms changes. The other thread goes on with what it has read before,
/// and must not take the volume from its own process.
#[test]
fn a_hand_off_leaves_an_open_volume_alone() {
    for to in [Some("m"), None] {
        let (store, disk) = (mem(), SimDisk::new(1));
        volume(&store, "v");
        let mut ledger = Ledger::new();
        let mut p = Proc::start(&store, "n", &disk);
        p.serve_marked("v", &mut ledger);
        p.confirm("v", "f", &mut ledger);
        drop(p);
        let mut p = Proc::start(&store, "n", &disk);
        p.log();
        let gate = Gate::new(store.clone());
        let held: Arc<dyn Bucket> = gate.clone();
        // Its first look at the newest manifest.
        gate.hold(|op, key| op == BucketOp::Get && key.contains("/manifest/"));
        let lease = p.lease().clone();
        let gives = std::thread::spawn(move || lease.give_left(&held, test_id("v"), to, &|| true));
        let call = gate.next(LONG).unwrap();
        gate.serve(&call);
        p.serve("v");
        p.create("v", "second", b"x");
        p.commit("v");
        ledger.insert("second".into(), b"x".to_vec());
        p.confirm("v", "third", &mut ledger);
        let before = newest(&store, "v");
        gate.open();
        let given = gives.join().unwrap();
        assert!(
            matches!(given, Ok(Given::NoMore | Given::NotYet | Given::Stays)),
            "{given:?}"
        );
        assert_eq!(newest(&store, "v"), before);
        assert!(!p.sink("v").is_fenced());
        drop(p);
        let mut p = Proc::start(&store, "n", &disk);
        p.serve("v");
        assert!(p.lacks("v", &ledger).is_empty());
        assert_eq!(p.sink("v").loss(), None);
    }
}

fn is_of_a_manifest(op: BucketOp, key: &str) -> bool {
    matches!(op, BucketOp::Get | BucketOp::PutCreate) && key.contains("/manifest/")
}

/// The other order: while a volume is being opened it is assigned to another node, or
/// to nobody, and another thread gives it away or stores it. The opening waits at each
/// of its requests for a manifest. The takeover manifests of both have the same bytes,
/// so the later one could take that of the other for its own. Without records there is
/// no replay that would notice.
#[test]
fn a_hand_off_overtakes_an_opening() {
    for (to, records) in [(Some("m"), 5), (None, 5), (Some("m"), 0)] {
        let mut overtaken = 0;
        for held_at in 1.. {
            let (store, disk) = (mem(), SimDisk::new(1));
            volume(&store, "v");
            let mut ledger = Ledger::new();
            let mut p = Proc::start(&store, "n", &disk);
            if records > 0 {
                p.serve_marked("v", &mut ledger);
            } else {
                p.try_open("v").unwrap();
                p.log();
            }
            for i in 0..records {
                p.confirm("v", &format!("f{i}"), &mut ledger);
            }
            drop(p);
            let p = Proc::start(&store, "n", &disk);
            p.log();
            let mut m = Proc::start(&store, "m", &SimDisk::new(2));
            let gate = Gate::new(store.clone());
            let held: Arc<dyn Bucket> = gate.clone();
            let calls = AtomicU64::new(0);
            gate.hold(move |op, key| {
                is_of_a_manifest(op, key) && calls.fetch_add(1, Ordering::SeqCst) + 1 == held_at
            });
            let lease = p.lease().clone();
            let opens = std::thread::spawn(move || {
                // Not while another node has it.
                let stop = || to.is_some();
                acquire_volume_unless(&held, "r", test_id("v"), &lease, |_| {}, stop).unwrap()
            });
            let mut call = None;
            until("request or end", || {
                call = gate.next(Duration::from_millis(1));
                call.is_some() || opens.is_finished()
            });
            let (lease, direct) = (p.lease().clone(), store.clone());
            let gives =
                std::thread::spawn(move || lease.give_left(&direct, test_id("v"), to, &|| true));
            // If the opening has the lock of the volume, this one waits for it.
            let end = Instant::now() + Duration::from_secs(1);
            while !gives.is_finished() && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(1));
            }
            let was_first = gives.is_finished() && call.is_some();
            if call.as_ref().is_some_and(|c| c.op == BucketOp::PutCreate) {
                assert!(!was_first, "two threads have the lock of one volume");
            }
            if was_first && to.is_some() {
                assert_eq!(m.serve("v"), Free::Successor);
            }
            gate.open();
            let (opened, given) = (opens.join().unwrap(), gives.join().unwrap().unwrap());
            let case = format!("{to:?}, held at {held_at}: {given:?}");
            if was_first {
                overtaken += 1;
                let right = to.map_or(Given::Stays, |_| Given::Away);
                assert_eq!(given, right, "{case}");
            }
            let newest = newest(&store, "v");
            match opened {
                // Another node has it, with everything.
                None => {
                    assert_eq!((given, newest.owner.as_str()), (Given::Away, "m"), "{case}");
                    assert!(m.sink("v").serving() && m.sink("v").loss().is_none());
                    assert!(m.lacks("v", &ledger).is_empty(), "{case}");
                }
                Some((mut fs, sink, _)) => {
                    assert!(!was_first || to.is_none(), "two nodes serve: {case}");
                    assert!(lacks(&fs, &ledger).is_empty(), "{case}");
                    assert_eq!(sink.loss(), None, "{case}");
                    assert_eq!(sink.last_manifest(), newest, "{case}");
                    fs.create(ROOT_INO, b"more", 0o644, 1, 2).unwrap();
                    fs.commit().unwrap();
                }
            }
            if call.is_none() {
                assert!(held_at > 5, "only {held_at} requests");
                break;
            }
        }
        assert!(overtaken > 0);
    }
}

/// Two threads open one volume, and the second one is ready while the first one has only
/// looked. That one must not take the takeover manifest of the other for its own: both
/// would write with one epoch.
#[test]
fn two_openings_have_an_epoch_each() {
    let (store, disk) = (mem(), SimDisk::new(1));
    volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    drop(p);
    let p = Proc::start(&store, "n", &disk);
    let gate = Gate::new(store.clone());
    let held: Arc<dyn Bucket> = gate.clone();
    gate.hold(is_of_a_manifest);
    let lease = p.lease().clone();
    let opens =
        std::thread::spawn(move || acquire_volume(&held, "r", test_id("v"), &lease, |_| {}));
    let call = gate.next(LONG).unwrap();
    gate.serve(&call);
    let (mut fs, sink, _) = acquire_volume(&store, "r", test_id("v"), p.lease(), |_| {}).unwrap();
    gate.open();
    let (mut later, it, _) = opens.join().unwrap().unwrap();
    assert!(it.last_manifest().epoch > sink.last_manifest().epoch);
    for fs in [&mut fs, &mut later] {
        assert!(lacks(fs, &ledger).is_empty());
        fs.create(ROOT_INO, b"more", 0o644, 1, 2).unwrap();
    }
    assert!(matches!(fs.commit(), Err(FsError::Fenced)));
    later.commit().unwrap();
    assert_eq!(it.last_manifest(), newest(&store, "v"));
}

/// The same without a plan: both begin at about the same time. Whoever comes first, one
/// node has the volume in the end, with everything.
#[test]
fn an_opening_and_a_hand_off_at_any_time() {
    let seeds = std::env::var("CHURNFS_REPLAY_SEEDS").map_or(50, |n| n.parse().unwrap());
    for seed in 0..seeds {
        let mut rng = Rng::new(seed);
        let (store, disk) = (mem(), SimDisk::new(seed));
        volume(&store, "v");
        let mut ledger = Ledger::new();
        let mut p = Proc::start(&store, "n", &disk);
        p.serve_marked("v", &mut ledger);
        p.confirm("v", "f", &mut ledger);
        drop(p);
        let p = Proc::start(&store, "n", &disk);
        if rng.one_in(2) {
            p.log();
        }
        let to = [Some("m"), None][rng.below(2) as usize];
        let waits = [rng.below(300), rng.below(300)].map(Duration::from_micros);
        let (opened, given) = std::thread::scope(|s| {
            let gives = s.spawn(|| {
                std::thread::sleep(waits[0]);
                p.lease()
                    .give_left(&store, test_id("v"), to, &|| true)
                    .unwrap()
            });
            std::thread::sleep(waits[1]);
            let opened = acquire_volume(&store, "r", test_id("v"), p.lease(), |_| {}).unwrap();
            (opened, gives.join().unwrap())
        });
        // Nobody else was there to take it.
        let (mut fs, sink, _) = opened;
        let case = format!("seed {seed}: {to:?} {given:?}");
        assert!(lacks(&fs, &ledger).is_empty(), "{case}");
        assert_eq!(sink.loss(), None, "{case}");
        fs.create(ROOT_INO, b"more", 0o644, 1, 2).unwrap();
        fs.commit().unwrap();
        assert_eq!(sink.last_manifest(), newest(&store, "v"), "{case}");
    }
}

/// A volume that the process before had belongs to another node by now. Its takeover
/// manifest may still be on its way, so it stays on the list for four takeover waits.
#[test]
fn a_volume_of_another_node_stays_on_the_list_for_a_while() {
    for stale in [HOUR, Duration::from_millis(100)] {
        let policy = LivenessPolicy {
            interval: HOUR,
            stale_after: stale,
            margin: Duration::ZERO,
        };
        let (store, disk) = (mem(), SimDisk::new(1));
        volume(&store, "v");
        let mut m = Proc::start(&store, "m", &SimDisk::new(2));
        let mut p = Proc::with(&store, "n", dir_on(&disk), policy.clone());
        p.log(); // no more beats but that of the takeover
        p.try_open("v").unwrap();
        let (mut fs, sink) = p.open.remove("v").unwrap();
        sink.begin_handoff("m").unwrap();
        fs.commit().unwrap();
        assert_eq!(m.serve("v"), Free::Successor);
        // Its last beat was before that.
        drop((fs, sink, p));
        let taken = newest(&store, "v");
        let before = Instant::now();
        let p = Proc::with(&store, "n", dir_on(&disk), policy.clone());
        assert_eq!(p.it().how, Begun::Continued);
        assert_eq!(p.lease().left(), [test_id("v")]);
        let gives = || {
            p.lease()
                .give_left(&store, test_id("v"), Some("m"), &|| true)
        };
        if stale == HOUR {
            assert_eq!(gives().unwrap(), Given::NotYet);
            assert_eq!(p.lease().left(), [test_id("v")]);
        } else {
            until("end of the wait", || gives().unwrap() == Given::NotOurs);
            assert!(before.elapsed() >= policy.takeover_wait() * 4);
            assert!(p.lease().left().is_empty());
        }
        assert_eq!(newest(&store, "v"), taken);
    }
}

/// A volume on the list that another node has taken: nothing is done for it, and it
/// leaves the list after a while.
#[test]
fn a_volume_that_was_never_ours_is_left_alone() {
    let (store, disk) = (mem(), SimDisk::new(1));
    volume(&store, "v");
    let mut m = Proc::start(&store, "m", &SimDisk::new(2));
    m.serve("v");
    let before = newest(&store, "v");
    let p = Proc::with(&store, "n", dir_on(&disk), quick());
    p.log();
    // It waits for the other node with the volume on its list, and is killed.
    let gate = Gate::new(store.clone());
    let held: Arc<dyn Bucket> = gate.clone();
    gate.hold(|op, key| op == BucketOp::PutCreate && key.contains("/manifest/"));
    let lease = p.lease().clone();
    let (fs, sink) = m.open.remove("v").unwrap();
    let mut fs = fs;
    fs.commit().unwrap();
    sink.begin_handoff("n").unwrap();
    fs.commit().unwrap();
    let opens = std::thread::spawn(move || {
        acquire_volume(&held, "r", test_id("v"), &lease, |_| {}).is_ok()
    });
    let call = gate.next(LONG).unwrap();
    assert!(session_of(&store, "r", p.lease()).volumes == [test_id("v").to_string()]);
    let x = NodeLease::start(store.clone(), "r", "x", steady()).unwrap();
    // The successor does not come, and an operator gives the volume to another one.
    force_volume(&store, "r", test_id("v"), &x, false).unwrap();
    let taken = newest(&store, "v");
    assert!(taken.epoch > before.epoch && taken.owner == "x");
    let _ = p.lease().stop();
    gate.fail(&call);
    gate.open();
    assert!(!opens.join().unwrap());
    drop(p);
    // It said `stopped`, so make it a crash.
    let live = {
        let p = Proc::with(&store, "n", dir_on(&disk), quick());
        p.log();
        p.lease().session()
    };
    assert!(read_session(&*store, "r", "n", live).unwrap().is_some());
    let p = Proc::with(&store, "n", dir_on(&disk), quick());
    for vol in p.lease().left() {
        let given = p.lease().give_left(&store, vol, Some("m"), &|| true);
        assert!(matches!(given, Ok(Given::NotYet | Given::NotOurs)));
    }
    assert_eq!(newest(&store, "v"), taken);
}

/// Processes of a node change a volume, commit now and then, and are killed at any
/// moment, sometimes with the power. Everything that was confirmed is there, and no
/// loss is said, since the disk is the same.
#[test]
fn nothing_confirmed_is_lost_on_the_same_node() {
    let seeds = std::env::var("CHURNFS_REPLAY_SEEDS").map_or(50, |n| n.parse().unwrap());
    for seed in 0..seeds {
        let mut rng = Rng::new(seed);
        let (store, disk) = (mem(), SimDisk::new(seed));
        volume(&store, "v");
        let mut ledger = Ledger::new();
        let mut names = 0;
        for round in 0..6 {
            let mut p = Proc::start(&store, "n", &disk);
            assert_eq!(p.it().how == Begun::Continued, round > 0, "seed {seed}");
            p.log();
            if rng.one_in(3) {
                p.lease().judge_records_now();
            }
            p.serve("v");
            let lacks = p.lacks("v", &ledger);
            assert!(lacks.is_empty(), "seed {seed} round {round}: {lacks:?}");
            assert_eq!(p.sink("v").loss(), None, "seed {seed} round {round}");
            let mut open = BTreeMap::new();
            for _ in 0..rng.below(12) {
                names += 1;
                let (name, data) = (format!("f{names}"), vec![names as u8; 5000]);
                p.create("v", &name, &data);
                open.insert(name, data);
                match rng.below(6) {
                    0 => {
                        p.commit("v");
                        ledger.append(&mut open);
                    }
                    1 => {
                        let (fs, sink) = p.open.get_mut("v").unwrap();
                        sink.unmark(fs);
                        if rng.one_in(2) {
                            fs.commit().unwrap();
                            ledger.append(&mut open);
                        }
                        sink.mark_again();
                    }
                    2 => drop(p.lease().judge_records_now()),
                    _ if p.sink("v").mark_holds() && p.is_confirmed("v") => {
                        ledger.append(&mut open)
                    }
                    _ => {}
                }
            }
            drop(p);
            // Without the power the boot is another one, so only the process dies.
            disk.process_dies();
        }
    }
}

/// The volume of some records is not in the bucket. They are dropped after a week,
/// and only if this process has looked for an hour and there is a list of all volumes.
#[test]
fn records_of_a_volume_that_is_gone() {
    let (store, disk) = (mem(), SimDisk::new(1));
    volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::with(&store, "n", dir_on(&disk), quick());
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    drop(p);
    delete_volume(&store, "v");
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let (now, day) = (now.as_secs(), 86_400);
    let hour = Duration::from_secs(3600);
    let p = Proc::with(&store, "n", dir_on(&disk), quick());
    p.log();
    assert_eq!(p.lease().judge_records_at(now + 9 * day, hour), 1);
    p.lease().set_names(junctions(&store, &[]));
    assert_eq!(p.lease().judge_records_at(now + 6 * day, hour), 1);
    assert_eq!(p.lease().judge_records_at(now + 9 * day, hour / 2), 1);
    assert_eq!(p.lease().old_records(), (0, 1));
    // The node may stop, but does not say that nothing is missing.
    p.lease().stop_clean().unwrap();
    let object = session_of(&store, "r", p.lease());
    assert_eq!(object.state, SessionState::Stopped);
    assert!(object.unclean);
    drop(p);
    let p = Proc::with(&store, "n", dir_on(&disk), quick());
    p.lease().set_names(junctions(&store, &[]));
    let log = p.log();
    assert_eq!(p.lease().judge_records_at(now + 9 * day, hour), 0);
    assert!(log.held().is_empty());
}

/// The same volume, and the operator gives it up by its UUID. The form for all volumes
/// does not do it.
#[test]
fn records_of_a_volume_that_is_gone_go_by_uuid() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let uuid = volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    drop(p);
    delete_volume(&store, "v");
    let dashes = format!("{}-{}", &hex(&uuid)[..8], &hex(&uuid)[8..].to_uppercase());
    for (volumes, left) in [(vec![], 1), (vec!["v".to_string()], 1), (vec![dashes], 0)] {
        let it = AcceptLoss {
            all: volumes.is_empty(),
            volumes: volumes.clone(),
        };
        let p = Proc::accepting(&store, "n", dir_on(&disk), steady(), it);
        let log = p.log();
        // Without the list of all volumes nobody can say that it is gone.
        assert_eq!(p.lease().judge_records_now(), 1);
        p.lease().set_names(junctions(&store, &[]));
        assert_eq!(p.lease().judge_records_now(), left, "{volumes:?}");
        assert_eq!(log.held().is_empty(), left == 0);
    }
}

/// The log of this node is gone for good, and the operator says so, for all volumes
/// or for one. Only the first makes the node use the directory that is there.
#[test]
fn a_log_that_is_given_up() {
    for (one, may_vanish) in [(false, false), (true, false), (false, true)] {
        let (store, disk) = (mem(), SimDisk::new(1));
        volume(&store, "v");
        volume(&store, "w");
        let (mut v, mut w) = (Ledger::new(), Ledger::new());
        let mut p = Proc::start(&store, "n", &disk);
        p.serve_marked("v", &mut v);
        p.serve_marked("w", &mut w);
        p.confirm("v", "f", &mut v);
        p.lease().round();
        break_it(&store, p.lease());
        drop(p);

        let new = SimDisk::new(2);
        let it = match (one, may_vanish) {
            (_, true) => AcceptLoss::default(),
            (true, _) => accept(&["v"]),
            _ => accept(&[]),
        };
        // A directory that cannot be locked may come back.
        if may_vanish {
            let none = Err("no such disk".to_string());
            let mut p = Proc::accepting(&store, "n", none, steady(), it.clone());
            assert!(refused(p.try_open("v")).contains("no such disk"));
            break_it(&store, p.lease());
        }
        let dir = dir_that_may_vanish(&new, may_vanish);
        let mut p = Proc::accepting(&store, "n", dir, steady(), it);
        p.try_open("v").unwrap();
        assert_eq!(p.lacks("v", &v), ["f"]);
        assert!(p.sink("v").loss().unwrap().open);
        assert_eq!(p.lease().losses(), 1);
        if one {
            assert!(refused(p.try_open("w")).contains("it is not the log that this node used"));
            assert!(p.it().log.why_not().is_some());
            continue;
        }
        p.attach("v");
        v.remove("f");
        p.create("v", "g", b"g");
        p.commit("v");
        v.insert("g".into(), b"g".to_vec());
        p.confirm("v", "h", &mut v);
        p.lease().round();
        drop(p);
        // For one start. The new directory is the log of this node now.
        let mut p = Proc::start(&store, "n", &new);
        assert_eq!(p.it().how, Begun::Continued);
        p.serve("v");
        assert!(p.lacks("v", &v).is_empty());
        assert_eq!(p.lease().losses(), 0);
        // What was not opened in that start needs the word once more.
        let said = refused(p.try_open("w"));
        assert!(said.contains("the log here is another one"), "{said}");
    }
}

/// Nothing is given up that is there, whatever the operator says.
#[test]
fn a_log_that_is_there_is_used() {
    let (store, disk) = (mem(), SimDisk::new(1));
    volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    p.lease().round();
    drop(p);
    let it = accept(&[]);
    let mut p = Proc::accepting(&store, "n", dir_on(&disk), steady(), it);
    p.serve("v");
    assert!(p.lacks("v", &ledger).is_empty());
    assert_eq!((p.lease().losses(), p.sink("v").loss()), (0, None));
}

/// After a clean stop the disk may be a new one. The process is killed before it has
/// named that in a beat, and the next one uses it all the same.
#[test]
fn a_new_disk_after_a_clean_stop() {
    let (store, disk) = (mem(), SimDisk::new(1));
    volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    let (fs, sink) = &p.open["v"];
    sink.unmark(fs);
    p.commit("v");
    p.open.clear();
    p.lease().stop_clean().unwrap();
    let object = session_of(&store, "r", p.lease());
    assert!(object.state == SessionState::Stopped && !object.unclean);
    drop(p);
    let new = SimDisk::new(2);
    for _ in 0..2 {
        // It is killed as soon as the log is read.
        drop(Proc::with(&store, "n", dir_on(&new), quick()));
    }
    let mut p = Proc::with(&store, "n", dir_on(&new), quick());
    p.serve("v");
    assert!(p.lacks("v", &ledger).is_empty());
    assert_eq!(p.sink("v").loss(), None);
}

/// A disk that gives back no segment until it is told to.
struct SlowDisk {
    inner: SimDisk,
    held: Mutex<bool>,
    changed: Condvar,
}

impl SlowDisk {
    fn let_go(&self) {
        *self.held.lock().unwrap() = false;
        self.changed.notify_all();
    }
}

impl Disk for SlowDisk {
    fn list(&self) -> std::io::Result<Vec<String>> {
        self.inner.list()
    }
    fn open(&self, name: &str) -> std::io::Result<Box<dyn DiskFile>> {
        if name.starts_with("log-") {
            let held = self.held.lock().unwrap();
            drop(self.changed.wait_while(held, |held| *held).unwrap());
        }
        self.inner.open(name)
    }
    fn create(&self, name: &str) -> std::io::Result<Box<dyn DiskFile>> {
        self.inner.create(name)
    }
    fn rename(&self, from: &str, to: &str) -> std::io::Result<()> {
        self.inner.rename(from, to)
    }
    fn remove(&self, name: &str) -> std::io::Result<()> {
        self.inner.remove(name)
    }
    fn sync_dir(&self) -> std::io::Result<()> {
        self.inner.sync_dir()
    }
    fn now(&self) -> Duration {
        self.inner.now()
    }
    fn beside(&self, job: Box<dyn FnOnce() + Send>) {
        self.inner.beside(job)
    }
}

/// The server is stopped while it still reads its log. Nobody knows what that has, so
/// the next start must not take another directory for it.
#[test]
fn a_stop_while_the_log_is_read() {
    for reboot in [true, false] {
        let (store, disk) = (mem(), SimDisk::new(1));
        volume(&store, "v");
        let mut ledger = Ledger::new();
        let mut p = Proc::with(&store, "n", dir_on(&disk), quick());
        p.serve_marked("v", &mut ledger);
        p.confirm("v", "f", &mut ledger);
        drop(p);

        let slow = Arc::new(SlowDisk {
            inner: disk.clone(),
            held: Mutex::new(true),
            changed: Condvar::new(),
        });
        let options = LogOptions {
            size: 64 << 20,
            may_vanish: false,
        };
        let dir = LogDir::on(slow.clone(), &options).unwrap();
        let dir = if reboot { dir.on_boot("third") } else { dir };
        let p = Proc::with(&store, "n", Ok(dir), quick());
        let how = match reboot {
            true => Begun::AfterWait,
            false => Begun::Continued,
        };
        assert_eq!(p.it().how, how);
        p.lease().stop_clean().unwrap();
        let object = session_of(&store, "r", p.lease());
        assert_eq!(object.state, SessionState::Live);
        assert!(object.synced.is_some());
        slow.let_go();
        drop(p);

        // The disk is not mounted.
        let mut p = Proc::with(&store, "n", other_dir(&SimDisk::new(2)), quick());
        assert_eq!(p.it().how, Begun::AfterWait);
        let said = refused(p.try_open("v"));
        assert!(said.contains("it is not the log that this node used last"));
        p.lease().stop_clean().unwrap();
        drop(p);
        let mut p = Proc::with(&store, "n", dir_on(&disk), quick());
        p.serve("v");
        assert!(p.lacks("v", &ledger).is_empty());
        assert_eq!(p.sink("v").loss(), None);
    }
}

/// A node that stops while it reads a log for the first time has nothing to keep.
#[test]
fn a_stop_while_a_new_log_is_read() {
    let (store, disk) = (mem(), SimDisk::new(1));
    drop(Proc::start(&store, "x", &disk).log());
    let slow = Arc::new(SlowDisk {
        inner: disk,
        held: Mutex::new(true),
        changed: Condvar::new(),
    });
    let dir = LogDir::on(slow.clone(), &LogOptions::default()).unwrap();
    let p = Proc::with(&store, "n", Ok(dir), quick());
    p.lease().stop_clean().unwrap();
    let object = session_of(&store, "r", p.lease());
    assert!(object.state == SessionState::Stopped && object.unclean);
    slow.let_go();
}

/// A node with many volumes is killed, and each has records.
fn many(store: &Arc<dyn Bucket>, disk: &SimDisk, n: usize, policy: LivenessPolicy) -> Vec<String> {
    let names: Vec<String> = (0..n).map(|i| format!("a{i:03}")).collect();
    let mut p = Proc::with(store, "n", dir_on(disk), policy);
    for vol in &names {
        volume(store, vol);
        p.serve_marked(vol, &mut Ledger::new());
        p.confirm(vol, "f", &mut Ledger::new());
    }
    names
}

const READS: [BucketOp; 4] = [
    BucketOp::Get,
    BucketOp::GetRange,
    BucketOp::Head,
    BucketOp::List,
];

/// A pass over the old records of many volumes. Whoever opens another volume meanwhile
/// does not wait for it, and the next pass asks nothing.
#[test]
fn a_pass_over_many_volumes() {
    let (inner, disk) = (mem(), SimDisk::new(1));
    let names = many(&inner, &disk, 40, steady());
    let faults = Arc::new(FaultBucket::new(inner));
    let gate = Gate::new(faults.clone());
    let store: Arc<dyn Bucket> = gate.clone();
    let mut p = Proc::start(&store, "n", &disk);
    p.log();
    let reads = || READS.iter().map(|op| faults.calls(*op)).sum::<u64>();
    let before = reads();
    let (last, others) = names.split_last().unwrap();
    gate.hold(|op, key| op == BucketOp::Get && key.contains("/manifest/"));
    let lease = p.lease().clone();
    let pass = std::thread::spawn(move || lease.judge_records_now());
    let call = gate.next(LONG).expect("a manifest that the pass reads");
    assert!(call.key.contains(&test_id(&others[0]).to_string()));
    // The one that is held stays held.
    gate.hold(|_, _| false);
    p.try_open(last).unwrap();
    assert!(!pass.is_finished());
    gate.open();
    assert_eq!(pass.join().unwrap(), 40);
    // A LIST and a GET for each volume, and the opening.
    let asked = reads() - before;
    assert!(asked <= 2 * 40 + 20, "{asked} requests");
    let before = reads();
    assert_eq!(p.lease().judge_records_now(), 40);
    assert_eq!(reads(), before);
}

/// The last pass has no beats beside it, so it ends after a while. What it has not
/// judged may be needed.
#[test]
fn a_stop_does_not_wait_for_all_volumes() {
    let (inner, disk) = (mem(), SimDisk::new(1));
    let policy = LivenessPolicy {
        interval: Duration::from_millis(50),
        stale_after: Duration::from_secs(3),
        margin: HOUR,
    };
    // More than it can ask for in a second with such a store.
    many(&inner, &disk, 60, policy.clone());
    let faults = Arc::new(FaultBucket::new(inner));
    let store: Arc<dyn Bucket> = faults.clone();
    let p = Proc::with(&store, "n", dir_on(&disk), policy);
    p.log();
    let reads = || faults.calls(BucketOp::Get) + faults.calls(BucketOp::List);
    faults.set_delay(BucketOp::Get, Duration::from_millis(300));
    faults.set_delay(BucketOp::List, Duration::from_millis(300));
    let before = reads();
    p.lease().stop_clean().unwrap();
    // One volume after the other, with two requests each.
    assert!(reads() - before <= 2 * 3, "{}", reads() - before);
    let object = session_of(&store, "r", p.lease());
    assert_eq!(
        (object.state, object.volumes.len()),
        (SessionState::Live, 60)
    );
}

/// The last pass cannot read the newest manifest of a volume. That is not the answer
/// that there is none: the volume may need its records, so the session stays `live`.
#[test]
fn a_stop_that_cannot_judge_keeps_the_session() {
    for op in [BucketOp::List, BucketOp::Get] {
        let (inner, disk) = (mem(), SimDisk::new(1));
        let names = many(&inner, &disk, 1, steady());
        let faults = Arc::new(FaultBucket::new(inner));
        let store: Arc<dyn Bucket> = faults.clone();
        let p = Proc::start(&store, "n", &disk);
        p.log();
        let vol = test_id(&names[0]).to_string();
        faults.fail_nth(op, &vol, 1, Fault::Broken);
        p.lease().stop_clean().unwrap();
        let object = session_of(&store, "r", p.lease());
        assert_eq!(object.state, SessionState::Live, "{op:?}");
        assert_eq!(object.volumes, [vol]);
        assert_eq!(p.lease().old_records(), (0, 0));
    }
}

/// Who holds the log is asked for when the store is away, so the answer comes from
/// memory.
#[test]
fn who_holds_the_log_while_the_store_is_away() {
    let (beats, disk) = (mem(), SimDisk::new(1));
    let options = LogOptions {
        size: 16 << 20,
        may_vanish: false,
    };
    let dir = || LogDir::on(Arc::new(disk.clone()), &options).map_err(|e| e.to_string());
    volume(&beats, "v");
    volume(&beats, "w");
    let (mut ledger, mut other) = (Ledger::new(), Ledger::new());
    let mut p = Proc::with(&beats, "n", dir(), steady());
    p.serve_marked("v", &mut ledger);
    p.serve_marked("w", &mut other);
    p.confirm("v", "f", &mut ledger);
    p.confirm("w", "f", &mut other);
    drop(p);
    let faults = Arc::new(FaultBucket::new(beats.clone()));
    let mut p = Proc::with(&beats, "n", dir(), steady());
    p.store = faults.clone();
    p.lease().judge_records(faults.clone()).unwrap();
    p.try_open("v").unwrap();
    p.attach("v");
    assert!(p.lease().holders().is_empty());
    let log = p.log();
    let is_half_full = || log.status().needed * 2 > log.status().most;
    for i in 0.. {
        if is_half_full() {
            break;
        }
        p.create("v", &format!("big{i}"), &vec![7; 200 << 10]);
        let (m, seq) = (p.sink("v").last_manifest(), p.open["v"].0.last_seq());
        until("frame", || {
            log.want(m.uuid, m.epoch, seq.unwrap()).is_some()
        });
    }
    faults.set_down(true);
    let reads = || READS.iter().map(|op| faults.calls(*op)).sum::<u64>();
    let before = reads();
    for _ in 0..3 {
        assert_eq!(p.lease().holders(), [test_id("v"), test_id("w")]);
    }
    assert_eq!(reads(), before);
}

/// An operator takes a volume by force, on the node that has its log: nothing is
/// lost, and nobody has to agree to a loss.
#[test]
fn force_on_the_node_with_the_log() {
    let (store, disk) = (mem(), SimDisk::new(1));
    volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    p.confirm("v", "f", &mut ledger);
    drop(p);
    let p = Proc::start(&store, "n", &disk);
    let (mut fs, sink) = force_volume(&store, "r", test_id("v"), p.lease(), false).unwrap();
    assert_eq!((sink.replayed(), sink.loss()), (2, None));
    assert!(lacks(&fs, &ledger).is_empty());
    fs.commit().unwrap();
}

/// Once it is told to, a read of data waits for a second one, for a while: some come
/// alone in every opening.
#[derive(Default)]
struct InPairs {
    inner: MemObjectStore,
    wait: AtomicBool,
    reading: Mutex<u32>,
    came: Condvar,
    together: AtomicBool,
}

impl InPairs {
    fn read<T>(&self, key: &str, read: impl FnOnce() -> T) -> T {
        if !key.contains("/seg/") || !self.wait.load(Ordering::SeqCst) {
            return read();
        }
        let mut reading = self.reading.lock().unwrap();
        *reading += 1;
        if *reading > 1 {
            self.together.store(true, Ordering::SeqCst);
            self.came.notify_all();
        }
        let alone = |_: &mut u32| !self.together.load(Ordering::SeqCst);
        let most = Duration::from_secs(1);
        let (mut reading, _) = self.came.wait_timeout_while(reading, most, alone).unwrap();
        *reading -= 1;
        drop(reading);
        read()
    }
}

impl Bucket for InPairs {
    fn get(&self, key: &str) -> std::io::Result<Option<Vec<u8>>> {
        self.read(key, || self.inner.get(key))
    }
    fn get_range(&self, key: &str, at: u64, len: u64) -> std::io::Result<Option<Vec<u8>>> {
        self.read(key, || self.inner.get_range(key, at, len))
    }
    churnfs_object::pass_on!(
        inner: put_create_etag list_after head list_meta get_if_changed put_etag put_if_match
        delete
    );
}

/// The replay does not wait for one read after the other.
#[test]
fn a_replay_reads_side_by_side() {
    let pairs = Arc::new(InPairs::default());
    let (store, disk): (Arc<dyn Bucket>, _) = (pairs.clone(), SimDisk::new(1));
    volume(&store, "v");
    let mut p = Proc::start(&store, "n", &disk);
    p.serve("v");
    for i in 0..6 {
        p.create("v", &format!("old{i}"), &vec![i; 9000]);
        p.commit("v"); // each in a segment of its own
    }
    let fs = &mut p.open.get_mut("v").unwrap().0;
    for i in 0..6 {
        let name = format!("old{i}");
        let (ino, _) = fs.lookup(ROOT_INO, name.as_bytes()).unwrap().unwrap();
        fs.write(ino, 100, b"new").unwrap();
    }
    assert!(p.is_confirmed("v"));
    drop(p);

    let mut p = Proc::start(&store, "n", &disk);
    p.log();
    pairs.wait.store(true, Ordering::SeqCst);
    p.try_open("v").unwrap();
    assert_eq!(p.sink("v").replayed(), 6);
    assert!(pairs.together.load(Ordering::SeqCst));
}

/// How long an opening takes with 10 s of work in the log, nothing in the cache and
/// 20 ms for each request. Only printed: it measures the machine.
#[test]
#[ignore = "a measurement"]
fn time_of_an_opening() {
    for (what, size) in [("whole blocks", 4096), ("parts of blocks", 100)] {
        let faults = Arc::new(FaultBucket::new(mem()));
        let (store, disk): (Arc<dyn Bucket>, _) = (faults.clone(), SimDisk::new(1));
        volume(&store, "v");
        let mut p = Proc::start(&store, "n", &disk);
        p.serve("v");
        let (fs, _) = p.open.get_mut("v").unwrap();
        let mut files = Vec::new();
        for d in 0..400 {
            let dir = format!("d{d}");
            let dir = fs.mkdir(ROOT_INO, dir.as_bytes(), 0o755, 1, 2).unwrap();
            for f in 0..100 {
                let name = format!("f{f}");
                let ino = fs.create(dir, name.as_bytes(), 0o644, 1, 2).unwrap();
                fs.write(ino, 0, &[7; 4096]).unwrap();
                files.push((dir, ino));
            }
            fs.commit().unwrap();
        }
        // 1,000 files each second, anywhere: one in four is new.
        let mut rng = Rng::new(1);
        for n in 0..10_000 {
            let (dir, ino) = files[rng.below(files.len() as u64) as usize];
            let ino = match n % 4 {
                0 => {
                    let name = format!("new{n}");
                    fs.create(dir, name.as_bytes(), 0o644, 1, 2).unwrap()
                }
                _ => ino,
            };
            fs.write(ino, 0, &vec![n as u8; size]).unwrap();
        }
        assert!(p.is_confirmed("v"));
        drop(p);
        let mut p = Proc::start(&store, "n", &disk);
        p.log();
        for op in [BucketOp::Get, BucketOp::GetRange, BucketOp::PutCreate] {
            faults.set_delay(op, Duration::from_millis(20));
        }
        let gets = |f: &FaultBucket| f.calls(BucketOp::Get) + f.calls(BucketOp::GetRange);
        let (before, start) = (gets(&faults), Instant::now());
        p.try_open("v").unwrap();
        println!(
            "{what}: {} changes in {:?}, with {} reads from the store",
            p.sink("v").replayed(),
            start.elapsed(),
            gets(&faults) - before
        );
    }
}

/// No volume of a node that comes back may cost more than a few requests.
#[test]
fn requests_of_an_opening_with_replay() {
    let faults = Arc::new(FaultBucket::new(mem()));
    let (store, disk): (Arc<dyn Bucket>, _) = (faults.clone(), SimDisk::new(1));
    volume(&store, "v");
    let mut ledger = Ledger::new();
    let mut p = Proc::start(&store, "n", &disk);
    p.serve_marked("v", &mut ledger);
    for i in 0..100 {
        p.confirm("v", &format!("f{i}"), &mut ledger);
    }
    drop(p);
    let mut p = Proc::start(&store, "n", &disk);
    p.log();
    let all = |faults: &FaultBucket| {
        let ops = [
            BucketOp::Get,
            BucketOp::GetRange,
            BucketOp::Head,
            BucketOp::List,
            BucketOp::PutCreate,
        ];
        // No beats.
        ops.iter().map(|op| faults.calls(*op)).sum::<u64>()
    };
    let before = all(&faults);
    p.try_open("v").unwrap();
    let opened = all(&faults) - before;
    p.commit("v");
    let requests = all(&faults) - before;
    assert!(opened <= 9 && requests <= 12, "{opened}, {requests}");
    // At rest: nothing.
    p.lease().judge_records_now();
    p.commit("v");
    assert_eq!(all(&faults) - before, requests);
}

/// Started as another process by the test below: says each name that was confirmed,
/// until it is killed.
#[test]
#[ignore = "helper of the test with real processes"]
fn another_process() {
    let Ok(dir) = std::env::var("CHURNFS_TEST_DIR") else {
        return;
    };
    let mut p = process_in(Path::new(&dir));
    p.serve("v");
    p.create("v", &format!("first of {}", std::process::id()), b"x");
    p.commit("v");
    for i in 0.. {
        let name = format!("{}-{i}", std::process::id());
        p.confirm("v", &name, &mut Ledger::new());
        println!("says {name}");
        if i % 50 == 49 {
            p.commit("v");
        }
    }
}

fn process_in(dir: &Path) -> Proc {
    let store: Arc<dyn Bucket> = Arc::new(DirBucket::new(&dir.join("bucket")));
    let options = LogOptions {
        size: 256 << 20,
        may_vanish: false,
    };
    let log = LogDir::lock(&dir.join("log"), &options).map_err(|e| e.to_string());
    Proc::with(&store, "n", log, steady())
}

/// kill -9 at any time, and the next process has everything that was confirmed.
#[test]
fn a_killed_process_has_lost_nothing() {
    let dir = std::env::temp_dir().join(format!("churnfs-replay-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let store: Arc<dyn Bucket> = Arc::new(DirBucket::new(&dir.join("bucket")));
    volume(&store, "v");
    let mut ledger = Ledger::new();
    for round in 1..=3 {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "another_process", "--ignored", "--nocapture"])
            .env("CHURNFS_TEST_DIR", &dir)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let out = std::io::BufReader::new(child.stdout.take().unwrap());
        let mut lines = out.lines().map_while(Result::ok).filter_map(|l| {
            let (_, name) = l.split_once("says ")?;
            Some(name.to_string())
        });
        let mut said: Vec<String> = lines.by_ref().take(23 * round).collect();
        assert_eq!(said.len(), 23 * round);
        // SIGKILL. What it has said before that is still in the pipe.
        child.kill().unwrap();
        child.wait().unwrap();
        said.extend(lines);
        ledger.extend(said.into_iter().map(|name| {
            let data = vec![name.len() as u8; 100 + 37 * name.len()];
            (name, data)
        }));
    }
    let mut p = process_in(&dir);
    assert_eq!(p.it().how, Begun::Continued);
    p.serve("v");
    assert!(p.sink("v").replayed() > 0);
    assert_eq!(p.lacks("v", &ledger), Vec::<String>::new());
    assert_eq!(p.sink("v").loss(), None);
    drop(p);
    std::fs::remove_dir_all(&dir).unwrap();
}
