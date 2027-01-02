//! A node that starts again goes on with its session if the process before is
//! surely dead, and with its log if that is the right one. What a taker may
//! conclude from a session is in `liveness.rs`.

mod common;
mod ownership_common;

use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_object::liveness::{
    acquire_volume, break_session, read_claim, read_session, Begun, Free, LivenessPolicy,
    NodeLease, SessionObject, SessionState, Started,
};
use churnfs_object::local_log::sim::SimDisk;
use churnfs_object::local_log::{
    LocalLog, LogDir, LogNotify, LogOptions, OpenError, Outcome, VolumeId,
};
use churnfs_object::{create_volume, Bucket, BucketOp, CreateError, ETag, Fetched, MemObjectStore};
use churnfs_object::{ObjectMeta, ReplaceError};
use common::dir_bucket::DirBucket;
use ownership_common::{session_key, session_of, Gate, HOUR};

const LONG: Duration = Duration::from_secs(60);

struct Silent;

impl LogNotify for Silent {
    fn logged(&self, _: VolumeId, _: u64, _: Outcome) {}
}

fn options() -> LogOptions {
    LogOptions {
        size: 256 << 20,
        may_vanish: true,
    }
}

/// Nobody is silent for long enough here, however slow the machine is, and a test
/// runs the rounds.
fn patient() -> LivenessPolicy {
    LivenessPolicy {
        interval: HOUR,
        stale_after: HOUR,
        margin: HOUR,
    }
}

/// Whoever has no proof waits for two seconds.
fn quick() -> LivenessPolicy {
    LivenessPolicy {
        interval: Duration::from_millis(100),
        stale_after: Duration::from_secs(1),
        margin: Duration::from_secs(1),
    }
}

fn dir_on(disk: &SimDisk) -> Result<LogDir, String> {
    LogDir::on(Arc::new(disk.clone()), &options()).map_err(|e| e.to_string())
}

fn start(
    store: &Arc<dyn Bucket>,
    policy: LivenessPolicy,
    log: Result<LogDir, String>,
) -> std::io::Result<Started> {
    NodeLease::start_with_log(store.clone(), "r", "n", policy, log, Arc::new(Silent))
}

fn mem() -> Arc<dyn Bucket> {
    Arc::new(MemObjectStore::new())
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + LONG;
    while !done() {
        assert!(Instant::now() < end, "no {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn ready(s: &Started) -> Arc<LocalLog> {
    until("log that is ready", || s.log.ready().is_some());
    s.log.ready().unwrap()
}

/// Something that only the log has.
fn write(log: &LocalLog, volume: VolumeId, seq: u64) {
    log.append(volume, 1, seq, 0, &[7; 100], &[]).unwrap();
    until("synced change", || {
        log.want(volume, 1, seq) == Some(Outcome::SafeTo(seq))
    });
}

/// With everything as it was, a start goes on where the last one was.
#[test]
fn the_next_process_goes_on_with_the_session() {
    let (store, disk) = (mem(), SimDisk::new(1));
    create_volume(store.clone(), "r", "v", "mkfs", 1 << 20).unwrap();
    let first = start(&store, patient(), dir_on(&disk)).unwrap();
    assert_eq!((first.how, first.left.len()), (Begun::New, 0));
    let log = ready(&first);
    let (_, sink, _) = acquire_volume(&store, "r", "v", &first.lease, |_| {}).unwrap();
    write(&log, [1; 16], 1);
    first.lease.round();
    let (id, session) = (log.id(), first.lease.session());
    let before = session_of(&store, "r", &first.lease);
    assert_eq!(before.synced.unwrap().log, id);
    assert!(!before.unclean && before.volumes == ["v"]);
    drop((log, first, sink));

    for _ in 0..3 {
        let next = start(&store, patient(), dir_on(&disk)).unwrap();
        assert_eq!(next.how, Begun::Continued);
        assert_eq!(next.left, ["v"]);
        assert_eq!(next.lease.session(), session);
        // The same ID: nothing is missing.
        assert_eq!(ready(&next).id(), id);
        let now = session_of(&store, "r", &next.lease);
        assert!(now.unclean && now.run != before.run && now.seq > before.seq);
        assert_eq!(now.state, SessionState::Live);
        assert_eq!(now.volumes, ["v"]);
        assert_ne!(now.synced, before.synced);
        let (_, sink, why) = acquire_volume(&store, "r", "v", &next.lease, |_| {}).unwrap();
        assert_eq!(why, Free::Ours);
        assert!(sink.serving() && next.lease.left().is_empty());
    }
}

/// Each of these starts has a lock too, and it proves nothing.
#[test]
fn without_the_proof_the_session_ends_first() {
    type Changes = fn(&Arc<dyn Bucket>, &SimDisk, &SessionObject) -> Result<LogDir, String>;
    let cases: [(&str, Changes); 3] = [
        ("another boot", |_, disk, _| {
            dir_on(disk).map(|dir| dir.on_boot("other"))
        }),
        ("no directory", |_, _, _| Err("no such disk".into())),
        ("a session of an older build", |store, disk, o| {
            let key = format!("r/cluster/session/n/{:016x}", o.session);
            let old = SessionObject {
                run: None,
                ..o.clone()
            };
            store.put(&key, old.encode()).unwrap();
            dir_on(disk)
        }),
    ];
    std::thread::scope(|s| {
        for (what, change) in cases {
            s.spawn(move || {
                let (store, disk) = (mem(), SimDisk::new(1));
                let first = start(&store, quick(), dir_on(&disk)).unwrap();
                let id = ready(&first).id();
                let old = session_of(&store, "r", &first.lease);
                drop(first);
                let dir = change(&store, &disk, &session_of_n(&store, old.session));
                let began = Instant::now();
                let next = start(&store, quick(), dir).unwrap();
                // At most one interval of it was before.
                assert!(began.elapsed() >= Duration::from_millis(1800), "{what}");
                assert_eq!(next.how, Begun::AfterWait, "{what}");
                assert_ne!(next.lease.session(), old.session);
                let ended = session_of_n(&store, old.session);
                assert_eq!(ended.state, SessionState::Broken, "{what}");
                // It still tells how far the log was.
                assert_eq!(ended.synced.unwrap().log, id);
                match next.log.why_not() {
                    Some(why) => {
                        assert!(what == "no directory" && why.contains("no such disk"));
                        let now = session_of(&store, "r", &next.lease);
                        assert!(now.synced == ended.synced && now.unclean);
                    }
                    None => assert_eq!(ready(&next).id(), id, "{what}"),
                }
            });
        }
    });
}

fn session_of_n(store: &Arc<dyn Bucket>, session: u64) -> SessionObject {
    let found = read_session(store.as_ref(), "r", "n", session).unwrap();
    found.unwrap().0.unwrap()
}

/// The last beat of a dead process is on its way while the next one starts. In
/// each order the next one has the session, and does not take that beat for one of
/// its own.
#[test]
fn a_late_beat_of_the_dead_process() {
    for before_call in 0..4 {
        let (store, disk) = (mem(), SimDisk::new(1));
        let gate = Gate::new(store.clone());
        let p_store: Arc<dyn Bucket> = gate.clone();
        let first = start(&p_store, patient(), dir_on(&disk)).unwrap();
        let log = ready(&first);
        write(&log, [1; 16], 1);
        let (id, session) = (log.id(), first.lease.session());
        let lease = first.lease.clone();
        drop((log, first));
        gate.hold(|op, _| op == BucketOp::PutIfMatch);
        let late = std::thread::scope(|s| {
            let round = s.spawn(|| lease.round());
            let late = gate.next(LONG).unwrap();
            gate.fail(&late);
            round.join().unwrap();
            late
        });
        gate.open();
        // It is the one that says how far the log is now.
        let synced = SessionObject::decode(late.data()).unwrap().synced;
        drop(lease);

        let n_gate = Gate::new(store.clone());
        let n_store: Arc<dyn Bucket> = n_gate.clone();
        // The claim, the object, and the request that takes it.
        n_gate.hold(|_, key| key.contains("/nodes/") || key.contains("/session/"));
        let next = std::thread::scope(|s| {
            let begins = s.spawn(|| start(&n_store, patient(), dir_on(&disk)).unwrap());
            for n in 0..3 {
                let call = n_gate.next(LONG).unwrap();
                let op = [BucketOp::Get, BucketOp::Get, BucketOp::PutIfMatch][n];
                assert_eq!(call.op, op);
                if n == before_call {
                    gate.deliver(&late);
                }
                n_gate.pass(&call);
            }
            n_gate.open();
            begins.join().unwrap()
        });
        if before_call == 3 {
            gate.deliver(&late);
        }
        assert_eq!(next.how, Begun::Continued);
        assert_eq!(next.lease.session(), session);
        assert_eq!(ready(&next).id(), id, "late beat before call {before_call}");
        next.lease.round();
        assert!(!next.lease.is_replaced());
        let now = session_of_n(&store, session);
        assert_ne!(now.synced, synced);
        assert!(now.unclean && now.state == SessionState::Live);
    }
}

/// The request that takes the session has no answer, or the answer is an error.
#[test]
fn the_request_that_goes_on_is_lost() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum What {
        /// It was stored, and the next look finds it.
        Answer,
        /// It was not, and arrives while the next one is under way.
        ComesLate,
        /// Another node ends the session meanwhile.
        Broken,
        Deleted,
        /// A process with a lock of its own has it.
        Taken,
    }
    use What::*;
    for what in [Answer, ComesLate, Broken, Deleted, Taken] {
        let (store, disk) = (mem(), SimDisk::new(1));
        let first = start(&store, patient(), dir_on(&disk)).unwrap();
        let log = ready(&first);
        write(&log, [1; 16], 1);
        first.lease.round();
        let (id, session) = (log.id(), first.lease.session());
        let key = session_key("r", &first.lease);
        drop((log, first));

        let gate = Gate::new(store.clone());
        let n_store: Arc<dyn Bucket> = gate.clone();
        gate.hold(|op, _| op == BucketOp::PutIfMatch);
        let next = std::thread::scope(|s| {
            let begins = s.spawn(|| start(&n_store, patient(), dir_on(&disk)));
            let call = gate.next(LONG).unwrap();
            match what {
                Answer => gate.serve(&call),
                ComesLate => {}
                Broken => {
                    let (o, version) = read_session(store.as_ref(), "r", "n", session)
                        .unwrap()
                        .unwrap();
                    let watched = (o.as_ref(), &version);
                    break_session(store.as_ref(), "r", "n", session, watched, ("b", 1)).unwrap();
                }
                Deleted => store.delete(&key).unwrap(),
                Taken => {
                    let other = SessionObject {
                        run: Some(77),
                        ..session_of_n(&store, session)
                    };
                    store.put(&key, other.encode()).unwrap();
                }
            }
            gate.fail(&call);
            if what == ComesLate {
                let second = gate.next(LONG).unwrap();
                gate.deliver(&call);
                gate.pass(&second);
            }
            gate.open();
            begins.join().unwrap()
        });
        if what == Taken {
            let e = next.err().expect("two processes in one session");
            assert!(e.to_string().contains("in use"), "{e}");
            continue;
        }
        let next = next.unwrap();
        let now = session_of(&store, "r", &next.lease);
        assert_eq!(now.state, SessionState::Live);
        next.lease.round();
        assert!(!next.lease.is_replaced());
        match what {
            Broken | Deleted => {
                assert_ne!(next.lease.session(), session);
                assert_eq!(next.how, Begun::AfterStop);
            }
            _ => {
                assert_eq!(next.how, Begun::Continued);
                assert_eq!(next.lease.session(), session);
            }
        }
        // Without the object nobody can say that the log is whole.
        assert_eq!(ready(&next).id() == id, what != Deleted, "{what:?}");
    }
}

/// Every request after the first `left` fails.
struct Cut {
    inner: Arc<dyn Bucket>,
    left: Mutex<u64>,
}

impl Cut {
    fn next(&self) -> std::io::Result<&dyn Bucket> {
        let mut left = self.left.lock().unwrap();
        if *left == 0 {
            return Err(std::io::Error::other("this process is dead"));
        }
        *left -= 1;
        Ok(self.inner.as_ref())
    }
}

impl Bucket for Cut {
    fn get(&self, key: &str) -> std::io::Result<Option<Vec<u8>>> {
        self.next()?.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> std::io::Result<Option<Vec<u8>>> {
        self.next()?.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> std::io::Result<Vec<String>> {
        self.next()?.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> std::io::Result<()> {
        self.next()?.delete(key)
    }
    fn head(&self, key: &str) -> std::io::Result<Option<ObjectMeta>> {
        self.next()?.head(key)
    }
    fn list_meta(
        &self,
        dir: &str,
        after: Option<&str>,
    ) -> std::io::Result<Vec<(String, ObjectMeta)>> {
        self.next()?.list_meta(dir, after)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> std::io::Result<Fetched> {
        self.next()?.get_if_changed(key, known)
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.next()?.put_create_etag(key, data)
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> std::io::Result<ETag> {
        self.next()?.put_etag(key, data)
    }
    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        let inner = self.next().map_err(ReplaceError::Io)?;
        inner.put_if_match(key, data, expected)
    }
}

/// A start that is killed after any number of its requests: the next one still
/// finds out that the log is whole.
#[test]
fn a_start_can_be_killed_at_each_request() {
    let attempt = |left: u64, boot: &str| {
        let (store, disk) = (mem(), SimDisk::new(1));
        let first = start(&store, quick(), dir_on(&disk)).unwrap();
        let log = ready(&first);
        write(&log, [1; 16], 1);
        first.lease.round();
        let id = log.id();
        drop((log, first));
        let cut = Arc::new(Cut {
            inner: store.clone(),
            left: Mutex::new(left),
        });
        let killed_store: Arc<dyn Bucket> = cut.clone();
        let dir = dir_on(&disk).map(|dir| dir.on_boot(boot));
        // It gives up after `T`, or serves nothing.
        let killed = start(&killed_store, quick(), dir);
        if let Ok(killed) = &killed {
            until("recovery", || killed.log.current().is_some());
            until("death", || *cut.left.lock().unwrap() == 0);
        }
        drop(killed);
        let dir = dir_on(&disk).map(|dir| dir.on_boot(boot));
        let next = start(&store, quick(), dir).unwrap();
        let log = ready(&next);
        assert_eq!(log.id(), id, "killed after {left} requests on {boot}");
        assert_eq!(log.old_records().len(), 1);
        let (claim, _) = read_claim(store.as_ref(), "r", "n").unwrap().unwrap();
        assert_eq!(claim.unwrap().session, next.lease.session());
    };
    std::thread::scope(|s| {
        for (boot, most) in [("test", 8), ("other", 24)] {
            for left in 0..most {
                s.spawn(move || attempt(left, boot));
            }
        }
    });
}

/// The disk with the log was not mounted. The empty directory there is left alone,
/// and the log is whole as soon as the disk is back.
#[test]
fn a_wrong_directory_is_not_used() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let first = start(&store, patient(), dir_on(&disk)).unwrap();
    let log = ready(&first);
    write(&log, [1; 16], 1);
    first.lease.round();
    let (id, synced) = (log.id(), session_of(&store, "r", &first.lease).synced);
    drop((log, first));

    let empty = SimDisk::new(2);
    let wrong = start(&store, patient(), dir_on(&empty)).unwrap();
    // The lock of a simulated disk is always the same.
    assert_eq!(wrong.how, Begun::Continued);
    let why = wrong.log.why_not().unwrap();
    assert!(
        why.contains("not the log that this node used last"),
        "{why}"
    );
    for _ in 0..3 {
        wrong.lease.round();
        let now = session_of(&store, "r", &wrong.lease);
        assert!(now.synced == synced && now.unclean);
    }
    assert!(!empty.names().iter().any(|n| n.starts_with("log-")));
    drop(wrong);
    let none = start(&store, quick(), Err("no permission".into()));
    assert!(none.is_ok(), "{:?}", none.err());
    drop(none);

    let next = start(&store, quick(), dir_on(&disk)).unwrap();
    assert_eq!(ready(&next).id(), id);
}

/// After a clean stop nothing of the log is needed, so the disk can be replaced.
#[test]
fn a_disk_can_be_replaced_after_a_clean_stop() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let first = start(&store, patient(), dir_on(&disk)).unwrap();
    ready(&first);
    first.lease.stop_clean().unwrap();
    let object = session_of(&store, "r", &first.lease);
    assert!(object.ended_clean() && object.synced.is_some());
    drop(first);
    let new = SimDisk::new(2);
    let second = start(&store, patient(), dir_on(&new)).unwrap();
    assert_eq!(second.how, Begun::AfterStop);
    let id = ready(&second).id();
    drop(second);
    let third = start(&store, patient(), dir_on(&new)).unwrap();
    assert_eq!(ready(&third).id(), id);
}

/// The last word of a session says no more than is true.
#[test]
fn the_last_word() {
    let (store, disk) = (mem(), SimDisk::new(1));
    let one = start(&store, patient(), dir_on(&disk)).unwrap();
    let log = ready(&one);
    write(&log, [1; 16], 1);
    // The log has a change that nobody has committed.
    one.lease.stop_clean().unwrap();
    assert_eq!(
        session_of(&store, "r", &one.lease).state,
        SessionState::Live
    );
    drop((log, one));
    let two = start(&store, patient(), dir_on(&disk)).unwrap();
    assert_eq!(two.how, Begun::Continued);
    ready(&two).release([1; 16]);
    two.lease.stop_clean().unwrap();
    // It went on with a session whose volumes it did not all open.
    let end = session_of(&store, "r", &two.lease);
    assert!(end.state == SessionState::Stopped && end.unclean);
    drop(two);
    let three = start(&store, patient(), dir_on(&disk)).unwrap();
    assert_eq!(three.how, Begun::AfterStop);
    ready(&three);
    three.lease.stop().unwrap();
    assert!(!session_of(&store, "r", &three.lease).ended_clean());
    drop(three);
    // Without its log a session repeats what it knows, and is never clean.
    let four = start(&store, patient(), Err("no such disk".into())).unwrap();
    four.lease.stop_clean().unwrap();
    assert!(!session_of(&store, "r", &four.lease).ended_clean());
}

/// A server of one volume does not go on with a session that has another one:
/// nobody else could take that.
#[test]
fn a_server_of_one_volume_ends_a_session_with_others() {
    let (store, disk) = (mem(), SimDisk::new(1));
    for v in ["v", "w"] {
        create_volume(store.clone(), "r", v, "mkfs", 1 << 20).unwrap();
    }
    let only = |v: &str| {
        let (dir, notify) = (dir_on(&disk), Arc::new(Silent));
        NodeLease::start_with_log_for(store.clone(), "r", "n", patient(), dir, notify, v).unwrap()
    };
    let first = only("v");
    let id = ready(&first).id();
    drop(acquire_volume(&store, "r", "v", &first.lease, |_| {}).unwrap());
    let session = first.lease.session();
    drop(first);
    let same = only("v");
    assert_eq!(
        (same.how, same.lease.session()),
        (Begun::Continued, session)
    );
    ready(&same);
    drop(same);
    let other = only("w");
    assert_ne!(other.lease.session(), session);
    assert_eq!(session_of_n(&store, session).state, SessionState::Broken);
    assert!(other.left.is_empty());
    assert_eq!(ready(&other).id(), id);
    let b = NodeLease::start(store.clone(), "r", "b", patient()).unwrap();
    let (_, _, why) = acquire_volume(&store, "r", "v", &b, |_| {}).unwrap();
    assert_eq!(why, Free::Broken);
}

/// Started as another process by the test below: serves volume `v` until it is
/// killed.
#[test]
#[ignore = "helper of the test with real processes"]
fn another_process() {
    let Ok(dir) = std::env::var("CHURNFS_TEST_DIR") else {
        return;
    };
    let dir = Path::new(&dir);
    let store: Arc<dyn Bucket> = Arc::new(DirBucket::new(&dir.join("bucket")));
    let log = std::env::var("CHURNFS_TEST_LOG").ok();
    let log = match &log {
        None => Err("none was given".to_string()),
        Some(log) => match LogDir::lock(&dir.join(log), &options()) {
            Ok(found) => match std::env::var("CHURNFS_TEST_BOOT") {
                Ok(boot) => Ok(found.on_boot(&boot)),
                Err(_) => Ok(found),
            },
            Err(OpenError::Locked) => return println!("says locked"),
            Err(e) => panic!("{e}"),
        },
    };
    let secs = |name| Duration::from_secs(std::env::var(name).unwrap().parse().unwrap());
    let policy = LivenessPolicy {
        interval: Duration::from_millis(100),
        stale_after: secs("CHURNFS_TEST_STALE"),
        margin: Duration::from_secs(1),
    };
    let s = start(&store, policy, log).unwrap();
    let (mut fs, _sink, _) = acquire_volume(&store, "r", "v", &s.lease, |_| {}).unwrap();
    let name = format!("by{}", std::process::id());
    fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    until("log", || {
        s.log.ready().is_some() || s.log.why_not().is_some()
    });
    println!("says {:?} {:016x}", s.how, s.lease.session());
    std::thread::sleep(Duration::from_secs(600));
}

/// Its first answer, and the process, which is killed in the end.
struct Process(Child, String);

impl Process {
    fn start(dir: &Path, stale: u64, log: Option<&str>, boot: Option<&str>) -> Self {
        let mut c = Command::new(std::env::current_exe().unwrap());
        c.args(["--exact", "another_process", "--ignored", "--nocapture"])
            .env("CHURNFS_TEST_DIR", dir)
            .env("CHURNFS_TEST_STALE", stale.to_string())
            .stdout(Stdio::piped());
        log.map(|log| c.env("CHURNFS_TEST_LOG", log));
        boot.map(|boot| c.env("CHURNFS_TEST_BOOT", boot));
        let mut child = c.spawn().unwrap();
        let out = std::io::BufReader::new(child.stdout.take().unwrap());
        let answer = out.lines().map_while(Result::ok).find_map(|l| {
            let (_, said) = l.split_once("says ")?;
            Some(said.to_string())
        });
        Process(child, answer.expect("an answer"))
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // SIGKILL.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let name = format!("churnfs-sessions-{name}-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
}

/// kill -9 and a start. With the proof the next process serves although nobody
/// may take the session for ten minutes.
#[test]
fn a_killed_process_is_followed_at_once() {
    let dir = TempDir::new("kill");
    let store: Arc<dyn Bucket> = Arc::new(DirBucket::new(&dir.0.join("bucket")));
    create_volume(store.clone(), "r", "v", "mkfs", 1 << 20).unwrap();
    let first = Process::start(&dir.0, 600, Some("log"), None);
    let (how, session) = first.1.split_once(' ').unwrap();
    assert_eq!(how, "New");
    let number = u64::from_str_radix(session, 16).unwrap();

    // A second one on the same directory ends, and changes nothing.
    let all = |store: &Arc<dyn Bucket>| store.list_after("r/vol", None).unwrap();
    let before = all(&store);
    let second = Process::start(&dir.0, 600, Some("log"), None);
    assert_eq!(second.1, "locked");
    let (claim, _) = read_claim(store.as_ref(), "r", "n").unwrap().unwrap();
    assert_eq!(claim.unwrap().session, number);
    assert_eq!(all(&store), before);

    let want = format!("Continued {session}");
    drop(first);
    for _ in 0..2 {
        let next = Process::start(&dir.0, 600, Some("log"), None);
        assert_eq!(next.1, want);
        assert_eq!(session_of_n(&store, number).state, SessionState::Live);
    }
}

#[test]
fn without_the_proof_a_killed_process_is_waited_for() {
    std::thread::scope(|s| {
        for case in ["copy", "boot", "none"] {
            s.spawn(move || {
                let dir = TempDir::new(case);
                let store: Arc<dyn Bucket> = Arc::new(DirBucket::new(&dir.0.join("bucket")));
                create_volume(store.clone(), "r", "v", "mkfs", 1 << 20).unwrap();
                let first = Process::start(&dir.0, 1, Some("log"), None);
                let session = first.1.split_once(' ').unwrap().1.to_string();
                drop(first);
                copy_dir(&dir.0.join("log"), &dir.0.join("copy"));
                let began = Instant::now();
                let next = match case {
                    "copy" => Process::start(&dir.0, 1, Some("copy"), None),
                    "boot" => Process::start(&dir.0, 1, Some("log"), Some("b-2")),
                    _ => Process::start(&dir.0, 1, None, None),
                };
                assert!(began.elapsed() >= Duration::from_secs(2), "{case}");
                let (how, now) = next.1.split_once(' ').unwrap();
                assert_eq!(how, "AfterWait", "{case}");
                assert_ne!(now, session);
                let old = session_of_n(&store, u64::from_str_radix(&session, 16).unwrap());
                assert_eq!(old.state, SessionState::Broken);
            });
        }
    });
}
