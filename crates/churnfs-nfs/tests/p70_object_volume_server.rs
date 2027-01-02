//! Plan step 1e: the binaries on an object volume (`s3://` URI).
//!
//! mkfs creates the volume, churnfs-server takes it over and serves it,
//! a second server taking the same volume over fences the first (its
//! next commit fails and the process exits 3), the new owner serves
//! everything the old one committed, and fsck checks the volume.
//!
//! Needs an S3-compatible store: `CHURNFS_MINIO_ENDPOINT` (default
//! `http://127.0.0.1:9000`, bucket `churnfs-test`, minioadmin creds).
//! Skipped when none answers, unless `CHURNFS_MINIO_REQUIRED` is set.

#[path = "common/mod.rs"]
mod common;

use common::free_port;

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{NFS4ERR_RECLAIM_BAD, NFS4ERR_STALE_STATEID, WRITE_LT};
use churnfs_object::{
    acquire_volume, open_volume, Bucket, LivenessPolicy, NodeLease, S3Bucket, VolumeId, VolumeKeys,
    VolumeUri,
};
use common::{create_file, establish_client, NfsClient, Ops, Reply};

const FILE_SYNC4: u32 = 2;

fn endpoint() -> String {
    std::env::var("CHURNFS_MINIO_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:9000".into())
}

fn bucket() -> String {
    std::env::var("CHURNFS_MINIO_BUCKET").unwrap_or_else(|_| "churnfs-test".into())
}

fn workspace_bin(name: &str) -> std::path::PathBuf {
    let exe = std::env::current_exe().expect("current test exe");
    let file = format!("{name}{}", std::env::consts::EXE_SUFFIX);
    exe.ancestors()
        .skip(1)
        .map(|d| d.join(&file))
        .find(|p| p.is_file())
        .unwrap_or_else(|| panic!("{file} not found; run `cargo build --workspace --bins` first"))
}

fn with_env(mut cmd: Command) -> Command {
    cmd.env("AWS_ENDPOINT_URL", endpoint())
        .env("AWS_ACCESS_KEY_ID", "minioadmin")
        .env("AWS_SECRET_ACCESS_KEY", "minioadmin")
        .env("AWS_REGION", "us-east-1");
    cmd
}

fn run(bin: &str, args: &[&str]) -> Output {
    let mut cmd = with_env(Command::new(workspace_bin(bin)));
    cmd.args(args).output().expect("run binary")
}

/// Is there a store to test against? Probes with mkfs itself.
fn store_available(uri: &str) -> bool {
    let out = run("churnfs-mkfs", &["--size", "256M", uri]);
    if out.status.success() {
        return true;
    }
    let why = String::from_utf8_lossy(&out.stderr).to_string();
    if std::env::var("CHURNFS_MINIO_REQUIRED").is_ok() {
        panic!("object store required but mkfs failed: {why}");
    }
    eprintln!("skipping: no object store at {} ({why})", endpoint());
    false
}

struct Server {
    child: Child,
    addr: SocketAddr,
}

impl Server {
    fn start(uri: &str, node: &str) -> Self {
        Self::start_with(uri, node, &[])
    }

    fn start_with(uri: &str, node: &str, extra: &[&str]) -> Self {
        let mut s = Self::spawn(uri, node, extra);
        assert!(s.wait_listening(30), "server {node} did not start");
        s
    }

    /// Start without waiting for it to listen (a taker may wait first).
    fn spawn(uri: &str, node: &str, extra: &[&str]) -> Self {
        Self::spawn_at(&endpoint(), uri, node, extra)
    }

    /// [`Self::spawn`], with the store at `store`.
    fn spawn_at(store: &str, uri: &str, node: &str, extra: &[&str]) -> Self {
        let port = free_port();
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let mut cmd = with_env(Command::new(env!("CARGO_BIN_EXE_churnfs-server")));
        if !extra.contains(&"--grace-period-secs") {
            cmd.args(["--grace-period-secs", "0"]);
        }
        let child = cmd
            .env("AWS_ENDPOINT_URL", store)
            .args(["--node-id", node])
            .args(extra)
            .arg(uri)
            .arg(addr.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn churnfs-server");
        Server { child, addr }
    }

    /// Wait up to `secs` for it to accept connections.
    fn wait_listening(&mut self, secs: u64) -> bool {
        let start = Instant::now();
        while TcpStream::connect(self.addr).is_err() {
            if let Ok(Some(st)) = self.child.try_wait() {
                panic!("server exited during startup: {st}");
            }
            if start.elapsed() >= Duration::from_secs(secs) {
                return false;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        true
    }

    fn terminate(&mut self) {
        let _ = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .output();
    }

    /// Wait up to `secs` for the process to exit; its exit code.
    fn wait_exit(&mut self, secs: u64) -> Option<i32> {
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(secs) {
            if let Some(st) = self.child.try_wait().unwrap() {
                return st.code();
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        None
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The volume's uuid (filehandles carry it).
fn root_uuid(c: &mut NfsClient) -> [u8; 16] {
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.getfh();
    match &c.check_ok(b"root", ops)[1] {
        Reply::Fh(fh) => fh.fs_uuid,
        r => panic!("getfh: {r:?}"),
    }
}

fn write_file(c: &mut NfsClient, uuid: &[u8; 16], name: &[u8], data: &[u8]) -> u64 {
    let cid = establish_client(c, name);
    let ino = create_file(c, uuid, cid, ROOT_INO, name, 0o644);
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.write(0, FILE_SYNC4, data);
    c.check_ok(b"write", ops);
    ino
}

fn lookup_ino(c: &mut NfsClient, uuid: &[u8; 16], name: &[u8]) -> u64 {
    let mut ops = Ops::new();
    ops.putfh(uuid, ROOT_INO);
    ops.lookup(name);
    ops.getfh();
    match &c.check_ok(b"lookup", ops)[2] {
        Reply::Fh(fh) => fh.inode,
        r => panic!("lookup: {r:?}"),
    }
}

fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

#[test]
fn server_on_object_volume_is_fenced_by_takeover() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let uri = format!("s3://{}/p70-{}-{nanos}/vol1", bucket(), std::process::id());
    if !store_available(&uri) {
        return;
    }
    let again = run("churnfs-mkfs", &[&uri]);
    assert!(
        !again.status.success(),
        "mkfs must refuse an existing volume"
    );

    // Node a serves the volume and commits a file.
    let mut a = Server::start_with(&uri, "node-a", FAST);
    let mut ca = NfsClient::connect(&a.addr);
    let uuid = root_uuid(&mut ca);
    let data_a = pattern(1, 300_000);
    let ino_a = write_file(&mut ca, &uuid, b"from-a", &data_a);
    assert_eq!(ca.read_all(&uuid, ino_a, data_a.len() as u64), data_a);

    // A second process as node-a: it is refused, and also one that is stopped
    // while it still waits leaves the first one alone.
    let mut second = Server::spawn(&uri, "node-a", FAST);
    assert_eq!(second.wait_exit(20), Some(1), "two processes run as node-a");
    let mut second = Server::spawn(&uri, "node-a", FAST);
    std::thread::sleep(Duration::from_millis(300));
    second.terminate();
    second.child.wait().unwrap();
    std::thread::sleep(Duration::from_secs(3));
    assert!(matches!(a.child.try_wait(), Ok(None)), "node-a has stopped");
    assert_eq!(ca.read_all(&uuid, ino_a, data_a.len() as u64), data_a);

    // Restart of a after a crash: once the first process has surely ended, the
    // next one takes the volume over and keeps the data. This one is told the
    // uuid and not the name.
    drop(ca);
    drop(a);
    let id = VolumeId(uuid).to_string();
    let by_uuid = format!("{}/{id}", uri.rsplit_once('/').unwrap().0);
    a = Server::start_with(&by_uuid, "node-a", FAST);
    let mut ca = NfsClient::connect(&a.addr);
    assert_eq!(root_uuid(&mut ca), uuid, "uuid is the volume's");
    let ino = lookup_ino(&mut ca, &uuid, b"from-a");
    assert_eq!(ca.read_all(&uuid, ino, data_a.len() as u64), data_a);

    // Node b is forced in while a still runs (no waiting for a's
    // session to end).
    let b = Server::start_with(&uri, "node-b", &["--force-takeover"]);

    // a's next commit loses the generation: the write fails and the
    // process exits 3 (fenced) instead of serving stale state.
    // The connection may drop mid-reply, so the client runs on its own
    // thread and its outcome is ignored.
    let late = std::thread::spawn(move || {
        let cid = establish_client(&mut ca, b"late");
        let mut ops = Ops::new();
        ops.putfh(&uuid, ROOT_INO);
        ops.open_create(cid, b"owner", 3, b"late-from-a", 0o644);
        ca.call(b"late", ops)
    });
    let code = a.wait_exit(20);
    assert_eq!(code, Some(3), "fenced server must exit 3");
    let _ = late.join();

    // b serves what a committed, and accepts new writes.
    let mut cb = NfsClient::connect(&b.addr);
    assert_eq!(root_uuid(&mut cb), uuid);
    let ino = lookup_ino(&mut cb, &uuid, b"from-a");
    assert_eq!(cb.read_all(&uuid, ino, data_a.len() as u64), data_a);
    let data_b = pattern(2, 100_000);
    let ino_b = write_file(&mut cb, &uuid, b"from-b", &data_b);
    assert_eq!(cb.read_all(&uuid, ino_b, data_b.len() as u64), data_b);
    drop(cb);
    drop(b);

    // fsck reads the newest generation without taking ownership.
    let out = run("churnfs-fsck", &[&uri]);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.starts_with(&format!("volume: {uri} is {id}\n")));
    let same = run("churnfs-fsck", &[&by_uuid]);
    let same = String::from_utf8_lossy(&same.stdout).replace(&by_uuid, &uri);
    assert_eq!(same, text);
    assert!(out.status.success(), "fsck failed:\n{text}");
    assert!(text.contains("owner=node-b"), "{text}");
    assert!(text.contains("trees OK"), "{text}");
}

#[test]
fn fsck_deletes_what_an_earlier_owner_left() {
    let vol = format!("orphans-{}", std::process::id());
    let uri = format!("s3://{}/p70/{vol}", bucket());
    for bad in [
        &["--delay-secs", "1", &uri][..],
        &["--delete-orphans", "--delay-secs", "x", &uri],
        &["--delete-orphans", "--generation", "1", &uri],
        &["--orphans", "/no/such/image"],
    ] {
        assert_eq!(run("churnfs-fsck", bad).status.code(), Some(2), "{bad:?}");
    }
    if !store_available(&uri) {
        return;
    }
    let store: std::sync::Arc<dyn Bucket> = std::sync::Arc::new(
        S3Bucket::connect(
            &endpoint(),
            &bucket(),
            "us-east-1",
            "minioadmin",
            "minioadmin",
        )
        .unwrap(),
    );
    // mkfs was the first owner.
    let found = churnfs_object::names::look_up(store.as_ref(), "p70", &vol).unwrap();
    let id = found.expect("mkfs gave it the name");
    drop(open_volume(store.clone(), "p70", id, "n2").unwrap());
    let keys = VolumeKeys::new("p70", id).unwrap();
    let (old, new) = (keys.segment(1, 0x999), keys.segment(2, 0x999));
    for k in [&old, &new] {
        store.put_create(k, vec![7; 100]).unwrap();
    }
    let fsck = |args: &[&str], code| {
        let out = run("churnfs-fsck", &[args, &[&uri]].concat());
        let text = String::from_utf8_lossy(&out.stdout).to_string();
        assert_eq!(out.status.code(), Some(code), "{text}");
        text
    };
    let text = fsck(&[], 0);
    assert!(text.contains("unreferenced=2\n"), "{text}");
    assert!(text.contains("\ntable: pages="), "{text}");
    let text = fsck(&["--orphans"], 0);
    for k in [&old, &new] {
        assert!(text.contains(&format!("unreferenced: {k}\n")), "{text}");
    }
    let text = fsck(&["--delete-orphans", "--delay-secs", "0"], 0);
    assert!(text.contains(&format!("deleting {old}\ndeleted 1 orphans\n")));
    assert!(store.get(&old).unwrap().is_none() && store.get(&new).unwrap().is_some());

    // A damaged volume is left as it is.
    store.put_create(&old, vec![7; 100]).unwrap();
    let log = churnfs_object::ManifestLog::in_bucket(store.clone(), &keys);
    let m = log.head(0).unwrap().unwrap();
    let dev = churnfs_object::SegmentDevice::read_only(store.clone(), keys.clone(), &m).unwrap();
    let mut live = None;
    let mut each = |segno, _: &churnfs_object::segtable::Entry| live = Some(segno);
    m.table.live_maps(&dev, &mut each).unwrap();
    let place = m.table.locate(&dev, live.unwrap()).unwrap().unwrap();
    let lost = keys.location(live.unwrap(), &place);
    store.delete(&lost).unwrap();
    let text = fsck(&["--delete-orphans", "--delay-secs", "0"], 1);
    let named = format!("missing: s3://{}/{lost}\n", bucket());
    assert_eq!(text.matches(&named).count(), 1, "{text}");
    assert!(!text.contains("deleting"), "{text}");
    assert!(store.get(&old).unwrap().is_some());
}

/// A `--read-only` server on a volume is a read replica: it serves the
/// newest generation, follows the owner's commits, and pins what it
/// serves (its pin goes away with it).
#[test]
fn read_replica_server_follows_the_owner() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let uri = format!("s3://{}/p70r-{}-{nanos}/vol1", bucket(), std::process::id());
    if !store_available(&uri) {
        return;
    }
    let owner = Server::start(&uri, "owner");
    let mut co = NfsClient::connect(&owner.addr);
    let uuid = root_uuid(&mut co);
    let one = pattern(3, 80_000);
    write_file(&mut co, &uuid, b"one", &one);

    let replica = Server::start_with(&uri, "replica-1", &["--read-only"]);
    let mut cr = NfsClient::connect(&replica.addr);
    let ino = lookup_ino(&mut cr, &uuid, b"one");
    assert_eq!(cr.read_all(&uuid, ino, one.len() as u64), one);

    let two = pattern(4, 50_000);
    write_file(&mut co, &uuid, b"two", &two);
    let start = Instant::now();
    let ino = loop {
        let mut ops = Ops::new();
        ops.putfh(&uuid, ROOT_INO);
        ops.lookup(b"two");
        ops.getfh();
        if let (0, res) = cr.call(b"lookup", ops) {
            match &res[2] {
                Reply::Fh(fh) => break fh.inode,
                r => panic!("lookup: {r:?}"),
            }
        }
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "replica never caught up"
        );
        std::thread::sleep(Duration::from_millis(200));
    };
    assert_eq!(cr.read_all(&uuid, ino, two.len() as u64), two);
}

/// The last changes of a volume are only in the log of a node. Nobody takes it by
/// force, and the node itself does not open it without that log, unless the operator
/// gives them up.
#[test]
fn a_log_is_given_up_only_if_told() {
    let vol = format!("log-{}", std::process::id());
    let uri = format!("s3://{}/p70/{vol}", bucket());
    if !store_available(&uri) {
        return;
    }
    let (at, key) = (endpoint(), "minioadmin");
    let store = S3Bucket::connect(&at, &bucket(), "us-east-1", key, key).unwrap();
    let store: Arc<dyn Bucket> = Arc::new(store);
    let id = VolumeUri::parse(&uri).unwrap().volume;
    let id = churnfs_object::names::resolve(store.as_ref(), "p70", &id).unwrap();
    let keys = VolumeKeys::new("p70", id).unwrap();
    let log = churnfs_object::ManifestLog::in_bucket(store.clone(), &keys);
    let newest = || log.head(0).unwrap().unwrap();
    // No server writes a log yet: this is what one would leave.
    let owner = |node: &str| {
        let policy = LivenessPolicy {
            interval: Duration::from_millis(200),
            stale_after: Duration::from_millis(1500),
            margin: Duration::from_millis(500),
        };
        let lease = NodeLease::start(store.clone(), "p70", node, policy).unwrap();
        let (mut fs, sink, _) = acquire_volume(&store, "p70", id, &lease, |_| {}).unwrap();
        sink.debug_set_mark(&mut fs, [7; 16]).unwrap();
        fs.create(ROOT_INO, node.as_bytes(), 0o644, 0, 0).unwrap();
        fs.commit().unwrap();
        lease
    };
    let refused = |node: &str, extra: &[&str], why: &str| {
        let args = [&["--node-id", node], extra, &[&uri, "127.0.0.1:0"]].concat();
        let out = run("churnfs-server", &args);
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{extra:?}: {err}");
        assert!(err.contains(why), "{extra:?}: {err}");
    };
    let fsck = |what: &str| {
        let out = run("churnfs-fsck", &[&uri]);
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success() && text.contains(what), "{text}");
    };

    let (a, before) = (owner("node-a"), newest());
    assert!(before.log.is_some());
    let force = "--force-takeover";
    let other = "--accept-log-loss=other";
    // Nobody has used their node IDs before, so they need not wait.
    for (node, extra) in [("node-x", &[force][..]), ("node-y", &[force, other])] {
        refused(node, extra, "give --accept-log-loss too, and lose them");
    }
    // Nothing has happened to the owner.
    a.round();
    assert!(!a.is_stopped() && newest() == before);
    fsck("\nlog: the log 07070707070707070707070707070707 of node node-a may hold changes after");
    let one = format!("--accept-log-loss={vol}");
    let b = Server::start_with(&uri, "node-b", &[force, &one]);
    fsck("\nloss: taken over at ");
    drop((a, b));

    drop(owner("node-c"));
    let before = newest();
    for extra in [&[][..], &[other]] {
        let extra = [FAST, extra].concat();
        let why = "start with --accept-log-loss: those changes";
        refused("node-c", &extra, why);
    }
    assert!(newest() == before);
    let one = format!("--accept-log-loss={id}");
    let extra = [FAST, &[&one]].concat();
    let _c = Server::start_with(&uri, "node-c", &extra);
    let m = newest();
    assert_eq!((m.owner.as_str(), m.log), ("node-c", None));
    assert!(m.loss.is_some_and(|l| l.open && l.node == "node-c"));
}

/// Fast liveness for tests: T = 1.5 s, margin 0.5 s.
const FAST: &[&str] = &[
    "--heartbeat-ms",
    "200",
    "--stale-ms",
    "1500",
    "--stale-margin-ms",
    "500",
];

/// Plan step 3a: a second node started on an owned volume waits while
/// the owner's session changes, takes over once the owner is killed
/// and its session stood still for T + margin, and serves everything
/// the owner committed.
#[test]
fn standby_takes_over_after_the_owner_dies() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let uri = format!("s3://{}/p70c-{}-{nanos}/vol1", bucket(), std::process::id());
    if !store_available(&uri) {
        return;
    }
    let mut a = Server::start_with(&uri, "node-a", FAST);
    let mut ca = NfsClient::connect(&a.addr);
    let uuid = root_uuid(&mut ca);
    let data = pattern(5, 120_000);
    write_file(&mut ca, &uuid, b"before", &data);

    let mut b = Server::spawn(&uri, "node-b", FAST);
    assert!(
        !b.wait_listening(6),
        "b took the volume over while a was alive"
    );
    let killed = Instant::now();
    let _ = a.child.kill();
    let _ = a.child.wait();
    assert!(b.wait_listening(20), "b never took over");
    assert!(
        killed.elapsed() >= Duration::from_millis(1500),
        "b did not wait for T"
    );
    let mut cb = NfsClient::connect(&b.addr);
    let ino = lookup_ino(&mut cb, &uuid, b"before");
    assert_eq!(cb.read_all(&uuid, ino, data.len() as u64), data);
    // The commit shows that b served. Without one c could not tell whether
    // b had waited for a, and would wait itself.
    write_file(&mut cb, &uuid, b"after", &data);

    // A clean stop: b's last beat lets c in at once. A client that
    // stays connected does not delay it.
    b.terminate();
    assert_eq!(b.wait_exit(5), Some(0), "clean stop");
    drop(cb);
    // Whoever waits for a silent owner would need two minutes with this.
    const SLOW: &[&str] = &["--stale-ms", "120000"];
    let c = Server::start_with(&uri, "node-c", SLOW);
    let mut cc = NfsClient::connect(&c.addr);
    let ino = lookup_ino(&mut cc, &uuid, b"before");
    assert_eq!(cc.read_all(&uuid, ino, data.len() as u64), data);
}

/// A server with `--state-wal` starts again, and its volume may have lost changes
/// that clients were told of. Then a lock from the WAL is worth nothing: the
/// client reclaims, and gets its open back but not the lock. No server of this
/// version writes the mark of a log that says so, so the test does.
#[test]
fn a_lock_in_the_wal_does_not_outlive_a_loss() {
    let root = format!("p70w-{}", std::process::id());
    let uri = format!("s3://{}/{root}/vol1", bucket());
    if !store_available(&uri) {
        return;
    }
    let wal = std::env::temp_dir().join(format!("{root}.wal"));
    let _ = std::fs::remove_file(&wal);
    let flags = [FAST, &["--state-wal", wal.to_str().unwrap()]].concat();
    let stop = |mut s: Server| {
        let _ = s.child.kill();
        let _ = s.child.wait();
    };
    let lock = |open: &[u8; 16], uuid: &[u8; 16], ino, client, reclaim| {
        let mut ops = Ops::new();
        ops.putfh(uuid, ino);
        ops.lock_new_reclaim(2, client, WRITE_LT, 0, 10, open, b"l", reclaim);
        ops
    };
    let unlock = |c: &mut NfsClient, n, id: &[u8; 16], at| {
        let mut ops = Ops::new();
        ops.locku(WRITE_LT, n, id, at, 1);
        c.call(b"locku", ops).1.pop().unwrap()
    };

    let a = Server::start_with(&uri, "node-a", &flags);
    let mut c = NfsClient::connect(&a.addr);
    let uuid = root_uuid(&mut c);
    let ino = write_file(&mut c, &uuid, b"f", b"data");
    let client = establish_client(&mut c, b"w");
    let mut ops = Ops::new();
    ops.putfh(&uuid, ROOT_INO);
    ops.open_step(1, client, b"o", 3, 0, 0, &[], 0, b"f");
    let Reply::Open { stateid: open } = c.check_ok(b"open", ops)[1] else {
        panic!("no open")
    };
    let locked = c.check_ok(b"lock", lock(&open, &uuid, ino, client, false));
    let Reply::Lock { stateid: locked } = locked[1] else {
        panic!("no lock")
    };
    stop(a);

    // Without a loss the lock goes on.
    let b = Server::start_with(&uri, "node-b", &flags);
    let mut c = NfsClient::connect(&b.addr);
    let Reply::Lock { stateid: locked } = unlock(&mut c, 1, &locked, 9) else {
        panic!("the lock is gone")
    };
    stop(b);

    let store = S3Bucket::connect(
        &endpoint(),
        &bucket(),
        "us-east-1",
        "minioadmin",
        "minioadmin",
    );
    let store: Arc<dyn Bucket> = Arc::new(store.unwrap());
    let keys = VolumeKeys::new(&root, VolumeId(uuid)).unwrap();
    let log = churnfs_object::ManifestLog::in_bucket(store, &keys);
    let head = log.head(0).unwrap().unwrap();
    let mut marked = head.next();
    marked.log = Some(churnfs_object::manifest::LogMark {
        log: [7; 16],
        epoch: head.epoch,
        seq: 1,
        change: head.change_counter,
        time: 1_700_000_000,
    });
    log.commit(&head, &marked).unwrap();

    let in_grace = [&flags[..], &["--grace-period-secs", "3600"]].concat();
    let d = Server::start_with(&uri, "node-c", &in_grace);
    assert!(log.head(0).unwrap().unwrap().loss.unwrap().open);
    let mut c = NfsClient::connect(&d.addr);
    let status = |reply: Reply| match reply {
        Reply::Err(status) => status,
        r => panic!("{r:?}"),
    };
    let got = status(unlock(&mut c, 2, &locked, 5));
    assert_eq!(got, NFS4ERR_STALE_STATEID);
    let client = establish_client(&mut c, b"w");
    let mut ops = Ops::new();
    ops.putfh(&uuid, ino);
    ops.open_reclaim(client, b"o", 3);
    let Reply::Open { stateid: open } = c.check_ok(b"reclaim", ops)[1] else {
        panic!("no open")
    };
    let mut reclaim = c.call(b"lock", lock(&open, &uuid, ino, client, true)).1;
    assert_eq!(status(reclaim.pop().unwrap()), NFS4ERR_RECLAIM_BAD);
    drop(c);
    stop(d);
    let _ = std::fs::remove_file(&wal);
}

/// Passes connections on to the store, until it is cut.
struct Way {
    addr: SocketAddr,
    cut: Arc<AtomicBool>,
}

impl Way {
    fn to_the_store() -> Way {
        let store = endpoint().trim_start_matches("http://").to_string();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let cut = Arc::new(AtomicBool::new(false));
        let is_cut = Arc::clone(&cut);
        std::thread::spawn(move || {
            for from in listener.incoming().flatten() {
                let Ok(to) = TcpStream::connect(&store) else {
                    continue;
                };
                for (mut from, mut to) in [
                    (from.try_clone().unwrap(), to.try_clone().unwrap()),
                    (to, from),
                ] {
                    let is_cut = Arc::clone(&is_cut);
                    std::thread::spawn(move || {
                        let mut buf = [0; 65536];
                        while let Ok(n @ 1..) = from.read(&mut buf) {
                            if is_cut.load(SeqCst) || to.write_all(&buf[..n]).is_err() {
                                break;
                            }
                        }
                        let _ = from.shutdown(Shutdown::Both);
                        let _ = to.shutdown(Shutdown::Both);
                    });
                }
            }
        });
        Way { addr, cut }
    }
}

/// The store is away when the server stops, so its last commit fails. It says
/// so, and other nodes must not take it for one that stopped cleanly.
#[test]
fn a_failed_last_commit_is_not_a_clean_stop() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = format!("p70f-{}-{nanos}", std::process::id());
    let uri = format!("s3://{}/{root}/vol1", bucket());
    if !store_available(&uri) {
        return;
    }
    let way = Way::to_the_store();
    let extra = [FAST, &["--txg-interval-ms", "3600000"]].concat();
    let store = format!("http://{}", way.addr);
    let mut a = Server::spawn_at(&store, &uri, "node-a", &extra);
    assert!(a.wait_listening(30), "node-a did not start");
    let mut c = NfsClient::connect(&a.addr);
    let uuid = root_uuid(&mut c);
    let mut ops = Ops::new();
    ops.putfh(&uuid, ROOT_INO);
    ops.create_dir(b"lost", 0o755);
    c.check_ok(b"mkdir", ops);

    way.cut.store(true, SeqCst);
    a.terminate();
    // The last commit is tried for 30 s.
    assert_eq!(a.wait_exit(45), Some(1), "a lost change is no clean stop");
    let store = S3Bucket::connect(
        &endpoint(),
        &bucket(),
        "us-east-1",
        "minioadmin",
        "minioadmin",
    )
    .unwrap();
    use churnfs_object::liveness::{read_claim, read_session, SessionState};
    let claim = read_claim(&store, &root, "node-a").unwrap();
    let session = claim.expect("a claim").0.unwrap().session;
    let object = read_session(&store, &root, "node-a", session).unwrap();
    let state = object.expect("a session").0.unwrap().state;
    assert_eq!(state, SessionState::Live, "node-a said that it stopped");
    let start = Instant::now();
    let mut b = Server::spawn(&uri, "node-b", FAST);
    assert!(b.wait_listening(20), "b never took over");
    assert!(
        start.elapsed() >= Duration::from_millis(1500),
        "b did not wait for T"
    );
}

/// POST to the admin endpoint; (status line, body).
fn admin_post(addr: &str, path: &str) -> String {
    admin_request(addr, "POST", path)
}

fn admin_request(addr: &str, method: &str, path: &str) -> String {
    use std::io::{Read, Write};
    let mut s = TcpStream::connect(addr).expect("admin endpoint");
    s.write_all(
        format!("{method} {path} HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n").as_bytes(),
    )
    .unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    out
}

/// Plan step 3b: a planned move through the admin endpoint. The owner
/// commits a last manifest naming its successor and exits 0; the
/// successor, waiting as a standby, takes over without waiting T.
#[test]
fn planned_move_to_a_standby() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let uri = format!("s3://{}/p70m-{}-{nanos}/vol1", bucket(), std::process::id());
    if !store_available(&uri) {
        return;
    }
    // Long T: a takeover that waited for it would not fit the test.
    let slow = [
        "--heartbeat-ms",
        "200",
        "--stale-ms",
        "30000",
        "--stale-margin-ms",
        "5000",
    ];
    let admin = format!("127.0.0.1:{}", free_port());
    let mut args_a: Vec<&str> = slow.to_vec();
    args_a.extend(["--admin-addr", &admin, "--segment-cache-mib", "64"]);
    let mut a = Server::start_with(&uri, "node-a", &args_a);
    let mut ca = NfsClient::connect(&a.addr);
    let uuid = root_uuid(&mut ca);
    let data = pattern(6, 90_000);
    let ino = write_file(&mut ca, &uuid, b"moved", &data);
    let mut ops = Ops::new();
    ops.putfh(&uuid, ino);
    ops.commit();
    ca.check_ok(b"commit", ops);

    // The binary counts the requests of both its connections to the store.
    let text = admin_request(&admin, "GET", "/metrics");
    let sum = |series: &str, label: &str| -> f64 {
        let lines = text.lines();
        let found = lines.filter(|l| l.starts_with(&format!("{series}{{")) && l.contains(label));
        found
            .map(|l| l.rsplit_once(' ').unwrap().1.parse::<f64>().unwrap())
            .sum()
    };
    let of_volume = format!("volume=\"{}\"", VolumeId(uuid));
    let of_volume = of_volume.as_str();
    assert!(
        sum("churnfs_volume_commits_total", of_volume) >= 1.0,
        "{text}"
    );
    for (series, label) in [
        ("churnfs_volume_serving", of_volume),
        ("churnfs_volume_seconds_since_confirmed", of_volume),
        ("churnfs_s3_calls_total", "kind=\"manifest\""),
        ("churnfs_s3_calls_total", "kind=\"heartbeat\""),
        ("churnfs_s3_calls_total", "handle=\"liveness\""),
        ("churnfs_s3_calls_total", "handle=\"data\""),
        (
            "churnfs_s3_bytes_total",
            "direction=\"up\",kind=\"segment\"",
        ),
    ] {
        assert!(sum(series, label) > 0.0, "{series} {label}\n{text}");
    }
    let budget = "\nchurnfs_segment_cache_budget_bytes 67108864\n";
    assert!(text.contains(budget), "{text}");

    let mut b = Server::spawn(&uri, "node-b", &slow);
    assert!(!b.wait_listening(2), "b took over from a live owner");

    // Not to an invalid node id; then to b.
    assert!(admin_post(&admin, "/handoff?to=../x").starts_with("HTTP/1.1 409"));
    let reply = admin_post(&admin, "/handoff?to=node-b");
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    let moved = Instant::now();
    assert_eq!(a.wait_exit(10), Some(0), "owner exits after the handoff");
    assert!(b.wait_listening(10), "successor never took over");
    assert!(
        moved.elapsed() < Duration::from_secs(10),
        "successor waited for T"
    );
    let mut cb = NfsClient::connect(&b.addr);
    let ino = lookup_ino(&mut cb, &uuid, b"moved");
    assert_eq!(cb.read_all(&uuid, ino, data.len() as u64), data);
}

/// Snapshots through the tool and the admin port. The owner is killed right
/// after an answer: the next one has the snapshot, and the same call finds it.
#[test]
fn snapshots_by_a_call() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let uri = format!("s3://{}/p70s-{}-{nanos}/vol1", bucket(), std::process::id());
    if !store_available(&uri) {
        return;
    }
    let tool = |args: &[&str]| {
        let out = run("churnfs-snapshot", args);
        let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        let (said, err) = (text(&out.stdout), text(&out.stderr));
        assert!(out.status.success(), "{args:?}: {said}{err}");
        said
    };
    let ports = [free_port(), free_port()].map(|p| format!("127.0.0.1:{p}"));
    let with = |i: usize| [FAST, &["--admin-addr", ports[i].as_str()]].concat();
    let mut a = Server::start_with(&uri, "node-a", &with(0));
    let mut c = NfsClient::connect(&a.addr);
    let uuid = root_uuid(&mut c);
    let data = pattern(8, 50_000);
    write_file(&mut c, &uuid, b"f", &data);
    drop(c);
    let id = "00112233445566778899aabbccddeeff";
    let create = |port: &str| tool(&["create", "--admin", port, "--id", id, "kept"]);
    let made = create(&ports[0]);
    let _ = a.child.kill();
    let _ = a.child.wait();

    let b = Server::start_with(&uri, "node-b", &with(1));
    assert_eq!(create(&ports[1]), made);
    let volume = VolumeId(uuid).to_string();
    let list = tool(&["list", "--admin", &ports[1], &volume]);
    assert_eq!(list.lines().count(), 2, "{list}");
    let number = list.lines().nth(1).unwrap().split('\t').next().unwrap();
    assert!(made.ends_with(&format!(" {number}\n")), "{made}{list}");
    let mut c = NfsClient::connect(&b.addr);
    let mut ops = Ops::new();
    ops.putfh(&uuid, ROOT_INO);
    for part in [".snapshots", "kept", "f"] {
        ops.lookup(part.as_bytes());
    }
    ops.read(0, 50_000);
    match c.check_ok(b"read", ops).pop() {
        Some(Reply::Read { data: found, .. }) => assert!(found == data),
        r => panic!("{r:?}"),
    }
    for want in ["deleted.", "deleted before."] {
        let said = tool(&["delete", "--admin", &ports[1], number]);
        assert!(said.contains(want), "{said}");
    }
}
