//! P92: a commit begins as soon as a client waits for one (item 3.24), and
//! still takes in everyone who waits. Changes that nobody waits for are
//! committed once per interval, and an idle volume sends nothing.

#[path = "common/mod.rs"]
mod common;

use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4::{FILE_SYNC4, UNSTABLE4};
use churnfs_object::keys::test_id;
use churnfs_object::{create_volume, BucketOp, FaultBucket, GcPolicy, MemObjectStore};
use common::{NfsClient, Ops, TestServer};

const MS: Duration = Duration::from_millis(1);
const CALLS: [BucketOp; 9] = [
    BucketOp::PutCreate,
    BucketOp::Put,
    BucketOp::PutIfMatch,
    BucketOp::Get,
    BucketOp::GetRange,
    BucketOp::Head,
    BucketOp::List,
    BucketOp::Delete,
    BucketOp::DeleteMany,
];

fn put(uuid: &[u8; 16], ino: u64, stable: u32, data: &[u8]) -> Ops {
    let mut ops = Ops::new();
    ops.putfh(uuid, ino);
    ops.write(0, stable, data);
    ops
}

/// A volume with `n` files over a store that can be slow.
struct Rig {
    net: Arc<FaultBucket>,
    srv: TestServer,
    inos: Vec<u64>,
}

impl Rig {
    fn new(n: usize, interval_ms: u64) -> Rig {
        let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
        let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 18).unwrap();
        // No commits for the housekeeping of the volume.
        sink.set_gc_policy(GcPolicy {
            idle_commit_interval: Duration::from_secs(3600),
            orphan_scan_interval: Duration::from_secs(3600),
            compact_live_percent: 0,
            ..sink.gc_policy()
        });
        let file = |i| {
            let name = format!("f{i}");
            fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap()
        };
        let inos = (0..n).map(file).collect();
        fs.commit().unwrap();
        sink.wait_gc();
        let srv = common::spawn_server_with(fs);
        srv.shared.set_txg_interval_ms(interval_ms);
        // Until the thread has seen it.
        std::thread::sleep(MS * 250);
        Rig { net, srv, inos }
    }

    fn generation(&self) -> u64 {
        self.srv.shared.slot().fs.read().unwrap().generation()
    }

    fn calls(&self) -> [u64; 9] {
        CALLS.map(|op| self.net.calls(op))
    }

    fn put(&self, i: usize, stable: u32, data: &[u8]) -> Ops {
        put(&self.srv.uuid, self.inos[i], stable, data)
    }

    /// `clients` write with FILE_SYNC, one after the other, for `time`.
    /// Returns how long each write took, in order of length.
    fn load(&self, clients: usize, time: Duration) -> Vec<Duration> {
        let begin = Barrier::new(clients);
        let mut all: Vec<Duration> = std::thread::scope(|s| {
            let threads: Vec<_> = (0..clients)
                .map(|i| {
                    let begin = &begin;
                    let (addr, uuid, ino) = (self.srv.addr, self.srv.uuid, self.inos[i]);
                    s.spawn(move || {
                        let mut c = NfsClient::connect(&addr);
                        begin.wait();
                        let (start, mut took) = (Instant::now(), Vec::new());
                        while start.elapsed() < time {
                            let one = Instant::now();
                            c.check_ok(b"write", put(&uuid, ino, FILE_SYNC4, b"some data"));
                            took.push(one.elapsed());
                        }
                        took
                    })
                })
                .collect();
            threads
                .into_iter()
                .flat_map(|t| t.join().unwrap())
                .collect()
        });
        all.sort();
        all
    }
}

/// With an interval of an hour nobody would get an answer without that. A commit
/// loop that only looks once a second would need about that long for the second
/// commit of each round, so one quick round shows that it is woken, also on a
/// slow machine.
#[test]
fn a_waiting_client_starts_the_commit() {
    let r = Rig::new(1, 3_600_000);
    let mut c = NfsClient::connect(&r.srv.addr);
    let mut fastest = Duration::MAX;
    for _ in 0..10 {
        let begin = Instant::now();
        c.check_ok(b"write", r.put(0, FILE_SYNC4, b"synced"));
        c.check_ok(b"write", r.put(0, UNSTABLE4, b"unstable"));
        let mut ops = Ops::new();
        ops.putfh(&r.srv.uuid, r.inos[0]);
        ops.commit();
        c.check_ok(b"commit", ops);
        fastest = fastest.min(begin.elapsed());
    }
    assert!(fastest < MS * 700, "{fastest:?}");
}

/// Changes that nobody waits for are committed once per interval, and with
/// nothing to do no request leaves the server.
#[test]
fn nobody_waits() {
    let r = Rig::new(1, 300);
    let mut c = NfsClient::connect(&r.srv.addr);
    let begin = (r.generation(), Instant::now());
    while begin.1.elapsed() < MS * 2000 {
        c.check_ok(b"write", r.put(0, UNSTABLE4, b"unstable"));
        std::thread::sleep(MS * 10);
    }
    let commits = r.generation() - begin.0;
    let most = begin.1.elapsed().as_millis() as u64 / 300 + 1;
    assert!(
        (1..=most).contains(&commits),
        "{commits} commits, expected {most}"
    );

    // What the deleted blocks still cause.
    std::thread::sleep(MS * 1500);
    let rest = (r.generation(), r.calls());
    std::thread::sleep(MS * 3000);
    assert_eq!((r.generation(), r.calls()), rest);
}

/// All who wait during a commit share the next one, also right after a
/// commit, when the first client comes back before the others.
#[test]
fn a_commit_takes_in_everyone_who_waits() {
    const CLIENTS: usize = 32;
    let r = Rig::new(CLIENTS, 100);
    r.net.set_delay(BucketOp::PutCreate, MS * 50);
    let (before, begin) = (r.generation(), Instant::now());
    let writes = r.load(CLIENTS, MS * 3000).len();
    let commits = r.generation() - before;
    // A commit is a segment and then a manifest: 100 ms.
    let most = begin.elapsed().as_millis() as u64 / 100 + 2;
    println!("{writes} writes in {commits} commits");
    assert!(commits <= most, "{commits} commits, expected {most}");
    // All 32, unless the machine is slow. One commit each would give about 1.
    assert!(writes as u64 >= commits * 8, "{writes} in {commits}");
}

/// A fast store does not get a commit for each write of a busy client.
#[test]
fn commits_begin_10_ms_apart() {
    let r = Rig::new(4, 100);
    let (before, begin) = (r.generation(), Instant::now());
    r.load(4, MS * 2000);
    let commits = r.generation() - before;
    let most = begin.elapsed().as_millis() as u64 / 10 + 2;
    assert!(commits <= most, "{commits} commits, expected {most}");
}

/// On a full disk freed blocks come back with the next commits. A client
/// that tries again must not need many intervals.
#[test]
fn a_full_disk_asks_for_a_commit() {
    let srv = common::spawn_concurrent_server(600);
    srv.shared.set_txg_interval_ms(3_600_000);
    std::thread::sleep(MS * 250);
    let slot = srv.shared.slot();
    let fill = |name: &[u8], limit: Duration| {
        let create = |fs: &mut Fs| fs.create(ROOT_INO, name, 0o644, 0, 0);
        let ino = create(&mut slot.fs.write().unwrap()).unwrap();
        let (mut blocks, begin) = (0, Instant::now());
        loop {
            let r = slot
                .fs
                .write()
                .unwrap()
                .write(ino, blocks * 4096, &[1; 4096]);
            match r {
                Ok(_) => blocks += 1,
                Err(_) if begin.elapsed() > limit => return blocks,
                Err(_) => std::thread::sleep(MS * 5),
            }
        }
    };
    // Nothing is freed here, so nothing comes back.
    let all = fill(b"big", Duration::ZERO);
    assert!(all > 100, "{all}");
    slot.fs.write().unwrap().unlink(ROOT_INO, b"big").unwrap();
    let again = fill(b"again", MS * 1000);
    assert!(again > all * 9 / 10, "{again} of {all} blocks");
}

/// Prints a table: latency of a synced write, commits and requests.
#[test]
#[ignore = "a measurement; CHURNFS_MEASURE_SECS per line, default 5"]
fn measure() {
    let secs = std::env::var("CHURNFS_MEASURE_SECS").map_or(5, |s| s.parse().unwrap());
    println!(
        "delay clients  median     p99  writes/s commits/s writes/commit  PUT/write other/write"
    );
    for delay in [0, 20, 50, 100] {
        for clients in [1, 8, 64] {
            let r = Rig::new(clients, 100);
            for op in CALLS {
                r.net.set_delay(op, MS * delay);
            }
            let (gen, calls, begin) = (r.generation(), r.calls(), Instant::now());
            let took = r.load(clients, Duration::from_secs(secs));
            let (commits, secs) = (r.generation() - gen, begin.elapsed().as_secs_f64());
            let calls: Vec<u64> = r.calls().iter().zip(calls).map(|(a, b)| a - b).collect();
            let n = took.len() as f64;
            let ms = |part: f64| took[((n - 1.0) * part) as usize].as_secs_f64() * 1000.0;
            println!(
                "{delay:5} {clients:7} {:7.1} {:7.1} {:9.1} {:9.1} {:13.1} {:10.2} {:11.2}",
                ms(0.5),
                ms(0.99),
                n / secs,
                commits as f64 / secs,
                n / commits as f64,
                calls[0] as f64 / n,
                calls[1..].iter().sum::<u64>() as f64 / n,
            );
        }
    }
}
