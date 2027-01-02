//! P72: an NFS COMMIT that arrives while the background commit is between
//! its phases must not be acknowledged before its data is durable.
//!
//! COMMIT used to stage a commit itself. The background commit's
//! finish_sync then cleared the dirty mark of the staged data, the next
//! cycle found nothing to do, and the client got OK for data that no
//! superblock or manifest contained.
//!
//! Every test runs on a file image and on an in-memory object volume, and
//! checks what a crash would leave: it reopens the storage while the server
//! still runs, because a clean shutdown commits and could hide a loss.

#[path = "common/mod.rs"]
mod common;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Barrier};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4::{FILE_SYNC4, UNSTABLE4};
use churnfs_nfs::server::PARKED;
use churnfs_object::keys::test_id;
use churnfs_object::{create_volume, open_volume_read_only, Bucket, GcPolicy, MemObjectStore};
use common::{NfsClient, Ops, TestServer};

const TIMEOUT: Duration = Duration::from_secs(10);

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// Where the served filesystem lives.
enum Storage {
    Image(PathBuf),
    Volume(Arc<MemObjectStore>),
}

fn remove_image(path: &Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(format!("{}.lock", path.display()));
}

impl Storage {
    fn image() -> (Storage, Fs) {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("churnfs-p72-{}-{n}.img", std::process::id()));
        remove_image(&path);
        let fs = Fs::format(&path, 4096).unwrap();
        (Storage::Image(path), fs)
    }

    fn volume() -> (Storage, Fs) {
        let store = Arc::new(MemObjectStore::new());
        let bucket = Arc::clone(&store) as Arc<dyn Bucket>;
        let (fs, sink) = create_volume(bucket, "r", test_id("v"), "n1", 1 << 16).unwrap();
        // An idle GC commit could rescue data that a COMMIT lost.
        sink.set_gc_policy(GcPolicy {
            idle_commit_interval: Duration::from_secs(3600),
            ..sink.gc_policy()
        });
        (Storage::Volume(store), fs)
    }

    /// Check that a crash now would leave `files` (inode, content).
    fn assert_durable(&self, files: &[(u64, &[u8])]) {
        match self {
            Storage::Image(path) => {
                let copy = path.with_extension("copy");
                std::fs::copy(path, &copy).unwrap();
                let fs = Fs::open(&copy).unwrap();
                assert_content(&fs, files);
                fs.check().unwrap();
                drop(fs);
                remove_image(&copy);
            }
            Storage::Volume(store) => {
                let bucket = Arc::clone(store) as Arc<dyn Bucket>;
                let (fs, _) = open_volume_read_only(bucket, "r", test_id("v"), None).unwrap();
                assert_content(&fs, files);
            }
        }
    }
}

impl Drop for Storage {
    fn drop(&mut self) {
        if let Storage::Image(path) = self {
            remove_image(path);
            remove_image(&path.with_extension("copy"));
        }
    }
}

fn assert_content(fs: &Fs, files: &[(u64, &[u8])]) {
    for (ino, want) in files {
        let got = fs.read(*ino, 0, want.len()).unwrap();
        assert!(
            got == *want,
            "inode {ino}: acknowledged data is not durable: want {:?}, got {:?}",
            String::from_utf8_lossy(want),
            String::from_utf8_lossy(&got)
        );
    }
}

/// Serve `fs` with `n` empty, committed files; returns their inodes.
fn serve(mut fs: Fs, n: usize) -> (TestServer, Vec<u64>) {
    let inos = (0..n)
        .map(|i| {
            let name = format!("f{i}");
            fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap()
        })
        .collect();
    fs.commit().unwrap();
    (common::spawn_server_with(fs), inos)
}

fn sync_count(srv: &TestServer) -> u64 {
    srv.shared.slot().fs.read().unwrap().sync_count()
}

/// Stop the background sync thread so the test can play its role.
fn park(srv: &TestServer) {
    srv.shared.set_txg_interval_ms(PARKED);
    let before = sync_count(srv);
    srv.shared.slot().fs.read().unwrap().mark_txg_dirty();
    // A cycle that ends after the store above is the thread's last one. No
    // cycle within 2 s: the thread had already seen it.
    let start = Instant::now();
    while sync_count(srv) == before && start.elapsed() < Duration::from_secs(2) {
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn write(c: &mut NfsClient, uuid: &[u8; 16], ino: u64, stable: u32, data: &[u8]) {
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.write(0, stable, data);
    c.check_ok(b"write", ops);
}

/// PUTFH + COMMIT; returns the overall status.
fn commit(c: &mut NfsClient, uuid: &[u8; 16], ino: u64) -> u32 {
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.commit();
    c.call(b"commit", ops).0
}

fn commit_during_background_commit((storage, fs): (Storage, Fs)) {
    let (srv, inos) = serve(fs, 2);
    let (a, b) = (inos[0], inos[1]);
    let (addr, uuid) = (srv.addr, srv.uuid);
    park(&srv);
    let slot = srv.shared.slot();
    let fs = &slot.fs;
    let coord = fs.read().unwrap().txg();
    let count = sync_count(&srv);

    // The background commit of "a" has staged and prepared.
    let mut c = NfsClient::connect(&addr);
    write(&mut c, &uuid, a, UNSTABLE4, b"data of a");
    fs.read().unwrap().commit_async().unwrap();
    let prepared = fs.write().unwrap().prepare_sync().unwrap().unwrap();

    // Now "b" is written and committed by a client.
    write(&mut c, &uuid, b, UNSTABLE4, b"data of b");
    let before = coord.current();
    let (tx, rx) = mpsc::channel();
    let committer = std::thread::spawn(move || {
        let mut c = NfsClient::connect(&addr);
        let _ = tx.send(commit(&mut c, &uuid, b));
    });
    // The txg id rises once COMMIT holds its ticket (or, in the old code,
    // has staged). Only then may the background commit finish.
    let start = Instant::now();
    while coord.current() == before {
        assert!(start.elapsed() < TIMEOUT, "COMMIT did not reach the txg");
        std::thread::sleep(Duration::from_millis(1));
    }

    fs.read().unwrap().write_sync(&prepared).unwrap();
    fs.write().unwrap().finish_sync(prepared).unwrap();
    assert!(
        rx.try_recv().is_err(),
        "COMMIT answered before any commit contained its data"
    );
    assert_eq!(sync_count(&srv), count + 1, "stray background commit");

    // One more background cycle must be enough to answer the COMMIT.
    fs.read().unwrap().commit_async().unwrap();
    let prepared = fs.write().unwrap().prepare_sync().unwrap();
    if let Some(p) = prepared {
        fs.read().unwrap().write_sync(&p).unwrap();
        fs.write().unwrap().finish_sync(p).unwrap();
    }
    assert_eq!(rx.recv_timeout(TIMEOUT), Ok(0), "COMMIT status");
    storage.assert_durable(&[(a, b"data of a"), (b, b"data of b")]);
    committer.join().unwrap();
}

#[test]
fn commit_during_background_commit_is_durable_image() {
    commit_during_background_commit(Storage::image());
}

#[test]
fn commit_during_background_commit_is_durable_volume() {
    commit_during_background_commit(Storage::volume());
}

/// Stress: COMMITs that arrive together all succeed and are durable.
fn parallel_commits((storage, fs): (Storage, Fs)) {
    const THREADS: usize = 4;
    const ROUNDS: usize = 100;
    let content = |t: usize, round: usize| format!("thread {t} round {round:03}");

    let (srv, inos) = serve(fs, THREADS);
    srv.shared.set_txg_interval_ms(5);
    let (addr, uuid) = (srv.addr, srv.uuid);
    let barrier = Barrier::new(THREADS);
    let failed: Vec<String> = std::thread::scope(|s| {
        let workers: Vec<_> = inos
            .iter()
            .enumerate()
            .map(|(t, &ino)| {
                let barrier = &barrier;
                s.spawn(move || {
                    let mut c = NfsClient::connect(&addr);
                    let mut failed = Vec::new();
                    for round in 0..ROUNDS {
                        let data = content(t, round);
                        write(&mut c, &uuid, ino, UNSTABLE4, data.as_bytes());
                        barrier.wait();
                        let status = commit(&mut c, &uuid, ino);
                        if status != 0 {
                            failed.push(format!("{data}: {status}"));
                        }
                    }
                    failed
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect()
    });
    assert!(failed.is_empty(), "COMMITs failed: {failed:?}");

    // Every COMMIT is answered, so this cycle has no client data left to
    // save; it only keeps the image still while it is copied.
    park(&srv);
    let last: Vec<String> = (0..THREADS).map(|t| content(t, ROUNDS - 1)).collect();
    let files: Vec<(u64, &[u8])> = inos
        .iter()
        .zip(&last)
        .map(|(&ino, data)| (ino, data.as_bytes()))
        .collect();
    storage.assert_durable(&files);
}

#[test]
fn parallel_commits_all_succeed_image() {
    parallel_commits(Storage::image());
}

#[test]
fn parallel_commits_all_succeed_volume() {
    parallel_commits(Storage::volume());
}

/// COMMITs over the wire while another thread commits directly, as the
/// snapshot scheduler, LAYOUTCOMMIT and a handoff do.
fn commits_with_direct_commits((storage, fs): (Storage, Fs)) {
    const ROUNDS: usize = 100;
    let content = |round: usize| format!("round {round:03}");

    let (srv, inos) = serve(fs, 1);
    let ino = inos[0];
    srv.shared.set_txg_interval_ms(1);
    let done = AtomicBool::new(false);
    let (failed, direct) = std::thread::scope(|s| {
        let direct = s.spawn(|| {
            let mut failed = Vec::new();
            while !done.load(Ordering::Relaxed) {
                if let Err(e) = srv.shared.slot().fs.write().unwrap().commit() {
                    failed.push(format!("{e:?}"));
                }
                std::thread::sleep(Duration::from_micros(200));
            }
            failed
        });
        let mut c = NfsClient::connect(&srv.addr);
        let mut failed = Vec::new();
        for round in 0..ROUNDS {
            write(&mut c, &srv.uuid, ino, UNSTABLE4, content(round).as_bytes());
            let status = commit(&mut c, &srv.uuid, ino);
            if status != 0 {
                failed.push(format!("round {round}: {status}"));
                break;
            }
        }
        done.store(true, Ordering::Relaxed);
        (failed, direct.join().unwrap())
    });
    assert!(failed.is_empty(), "COMMITs failed: {failed:?}");
    assert!(direct.is_empty(), "direct commits failed: {direct:?}");
    park(&srv);
    storage.assert_durable(&[(ino, content(ROUNDS - 1).as_bytes())]);
}

#[test]
fn commits_with_direct_commits_image() {
    commits_with_direct_commits(Storage::image());
}

#[test]
fn commits_with_direct_commits_volume() {
    commits_with_direct_commits(Storage::volume());
}

/// With background sync disabled, FILE_SYNC WRITE and COMMIT commit
/// directly.
fn disabled_background_sync((storage, fs): (Storage, Fs)) {
    let (srv, inos) = serve(fs, 2);
    let (a, b) = (inos[0], inos[1]);
    park(&srv);
    srv.shared.set_txg_interval_ms(u64::MAX);

    let mut c = NfsClient::connect(&srv.addr);
    write(&mut c, &srv.uuid, a, FILE_SYNC4, b"data of a");
    storage.assert_durable(&[(a, b"data of a")]);

    write(&mut c, &srv.uuid, b, UNSTABLE4, b"data of b");
    assert_eq!(commit(&mut c, &srv.uuid, b), 0);
    storage.assert_durable(&[(a, b"data of a"), (b, b"data of b")]);

    // A COMMIT with nothing new still commits; the result must be sound.
    assert_eq!(commit(&mut c, &srv.uuid, b), 0);
    storage.assert_durable(&[(a, b"data of a"), (b, b"data of b")]);
}

#[test]
fn disabled_background_sync_is_durable_image() {
    disabled_background_sync(Storage::image());
}

#[test]
fn disabled_background_sync_is_durable_volume() {
    disabled_background_sync(Storage::volume());
}

/// A read-only server has no background thread: COMMIT must fail at once
/// rather than wait for a commit that never comes.
#[test]
fn commit_on_read_only_server_is_rofs() {
    let srv = common::spawn_read_only_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    assert_eq!(commit(&mut c, &srv.uuid, ROOT_INO), 30);
}
