//! Plan step 1e: the binaries on an object volume (`s3://` URI).
//!
//! mkfs creates the volume, cownfs-server takes it over and serves it,
//! a second server taking the same volume over fences the first (its
//! next commit fails and the process exits 3), the new owner serves
//! everything the old one committed, and fsck checks the volume.
//!
//! Needs an S3-compatible store: `COWNFS_MINIO_ENDPOINT` (default
//! `http://127.0.0.1:9000`, bucket `cownfs-test`, minioadmin creds).
//! Skipped when none answers, unless `COWNFS_MINIO_REQUIRED` is set.

#[path = "common/mod.rs"]
mod common;

use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::{create_file, establish_client, NfsClient, Ops, Reply};
use cownfs_core::engine::ROOT_INO;

const FILE_SYNC4: u32 = 2;

fn endpoint() -> String {
    std::env::var("COWNFS_MINIO_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:9000".into())
}

fn bucket() -> String {
    std::env::var("COWNFS_MINIO_BUCKET").unwrap_or_else(|_| "cownfs-test".into())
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
    let out = run("cownfs-mkfs", &["--size", "256M", uri]);
    if out.status.success() {
        return true;
    }
    let why = String::from_utf8_lossy(&out.stderr).to_string();
    if std::env::var("COWNFS_MINIO_REQUIRED").is_ok() {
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
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let mut cmd = with_env(Command::new(env!("CARGO_BIN_EXE_cownfs-server")));
        let child = cmd
            .args(["--node-id", node, "--grace-period-secs", "0"])
            .args(extra)
            .arg(uri)
            .arg(addr.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn cownfs-server");
        let mut s = Server { child, addr };
        let start = Instant::now();
        while TcpStream::connect(addr).is_err() {
            if let Ok(Some(st)) = s.child.try_wait() {
                panic!("server {node} exited during startup: {st}");
            }
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "server {node} did not start"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        s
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
    let again = run("cownfs-mkfs", &[&uri]);
    assert!(
        !again.status.success(),
        "mkfs must refuse an existing volume"
    );

    // Node a serves the volume and commits a file.
    let mut a = Server::start(&uri, "node-a");
    let mut ca = NfsClient::connect(&a.addr);
    let uuid = root_uuid(&mut ca);
    let data_a = pattern(1, 300_000);
    let ino_a = write_file(&mut ca, &uuid, b"from-a", &data_a);
    assert_eq!(ca.read_all(&uuid, ino_a, data_a.len() as u64), data_a);

    // Restart of a: a takeover by the same node keeps the data.
    drop(ca);
    drop(a);
    a = Server::start(&uri, "node-a");
    let mut ca = NfsClient::connect(&a.addr);
    assert_eq!(root_uuid(&mut ca), uuid, "uuid is the volume's");
    let ino = lookup_ino(&mut ca, &uuid, b"from-a");
    assert_eq!(ca.read_all(&uuid, ino, data_a.len() as u64), data_a);

    // Node b takes the volume over while a still runs.
    let b = Server::start(&uri, "node-b");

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
    let out = run("cownfs-fsck", &[&uri]);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "fsck failed:\n{text}");
    assert!(text.contains("owner=node-b"), "{text}");
    assert!(text.contains("trees OK"), "{text}");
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
