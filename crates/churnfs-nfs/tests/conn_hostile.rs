//! Clients that want memory of the server and then do nothing: the memory has
//! a bound, and others are served (docs/architecture.md, "Memory of a
//! connection").

#[path = "common/mod.rs"]
mod common;
#[path = "common/heap.rs"]
mod heap;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{FILE_SYNC4, NFS4ERR_RESOURCE, NFS4_OK, UNSTABLE4};
use churnfs_nfs::server::{serve_concurrent_until, Shared};
use churnfs_object::{create_volume, BucketOp, FaultBucket, MemObjectStore};
use common::{NfsClient, Ops, Reply, TestServer};

const MB: usize = 1 << 20;
/// Of one address: its share of 32 MiB, and what its requests need for a
/// moment.
const BOUND: usize = 48 * MB;
/// Nothing takes this long unless it hangs.
const LIMIT: Duration = Duration::from_secs(120);

/// One test at a time: they share the counter of the heap.
static ALONE: Mutex<()> = Mutex::new(());

fn alone() -> MutexGuard<'static, ()> {
    ALONE.lock().unwrap_or_else(|e| e.into_inner())
}

/// A server of a file of 1 MiB.
fn serve() -> (TestServer, u64) {
    let srv = common::spawn_concurrent_server(1 << 15);
    let slot = srv.shared.slot();
    let mut fs = slot.fs.write().unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap();
    fs.write(ino, 0, &vec![7; MB]).unwrap();
    fs.commit().unwrap();
    drop(fs);
    (srv, ino)
}

fn at(srv: &TestServer, ino: u64) -> Ops {
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ino);
    ops
}

fn number(srv: &TestServer, name: &str) -> u64 {
    let s = &srv.shared;
    let text = s.metrics.render(&s.connections, &s.throttle);
    let line = |l: &str| l.strip_prefix(name)?.trim().parse().ok();
    text.lines().find_map(line).unwrap_or(0)
}

/// A client that behaves writes and reads 1 MiB.
fn is_served(srv: &TestServer, ino: u64) {
    let mut c = NfsClient::connect(&srv.addr);
    c.set_reply_timeout(LIMIT);
    let begin = Instant::now();
    let mut ops = at(srv, ino);
    ops.write(0, UNSTABLE4, &vec![8; MB]);
    c.check_ok(b"write", ops);
    let mut ops = at(srv, ino);
    ops.read(0, MB as u32);
    match &c.check_ok(b"read", ops)[1] {
        Reply::Read { data, .. } => assert_eq!(data.len(), MB),
        r => panic!("{r:?}"),
    }
    println!("another client was served in {:?}", begin.elapsed());
}

/// The head of a large request, and all but its last byte as far as the server
/// takes it.
#[test]
fn unfinished_requests_are_bounded() {
    const SIZE: usize = 8 * MB;
    let _alone = alone();
    let (srv, ino) = serve();
    let conns: Vec<TcpStream> = heap::connect(&srv.addr, 12);
    let nothing = vec![0; 64 * 1024];
    heap::most();
    let before = heap::live();
    std::thread::scope(|s| {
        for mut c in &conns {
            let nothing = &nothing;
            s.spawn(move || {
                c.write_all(&(SIZE as u32 | 1 << 31).to_be_bytes()).unwrap();
                let mut left = SIZE - 1;
                while left > 0 {
                    match c.write(&nothing[..left.min(nothing.len())]) {
                        Ok(n) => left -= n,
                        // It was closed to make room.
                        Err(_) => return,
                    }
                }
            });
        }
        // Until the first ones have all they can get.
        let full = || heap::live() > before + 31 * MB;
        assert!(heap::until(LIMIT, full), "{} bytes", heap::live() - before);
        is_served(&srv, ino);
        // Who still waits need not any more.
        for c in &conns {
            let _ = c.shutdown(std::net::Shutdown::Both);
        }
    });
    let most = heap::most() - before;
    println!("12 requests of 8 MiB took {} KiB", most >> 10);
    assert!(most < BOUND, "{most} bytes");
    assert!(number(&srv, "churnfs_connections_stalled_total") > 0);
}

/// Each asks for 16 MiB and reads nothing.
#[test]
fn replies_nobody_reads_are_bounded() {
    let _alone = alone();
    let (srv, ino) = serve();
    let conns = heap::connect(&srv.addr, 16);
    let mut ops = at(&srv, ino);
    (0..16).for_each(|_| ops.read(0, MB as u32));
    let mut call = heap::call(ops);
    let before = heap::live();
    conns.iter().for_each(|c| heap::send(c, &mut call));
    // Each request has run as far as it gets.
    let reads = || number(&srv, "churnfs_op_total{op=\"READ\"}");
    assert!(
        heap::until(LIMIT, || reads() >= 16 * 3),
        "{} READs",
        reads()
    );
    std::thread::sleep(Duration::from_secs(1));
    let held = || heap::live().saturating_sub(before);
    let bounded = heap::until(LIMIT / 4, || held() < BOUND);
    println!("16 replies nobody reads take {} KiB", held() >> 10);
    assert!(bounded, "{} bytes", held());
    is_served(&srv, ino);
}

/// Less would be fewer bytes than a client may ask for at once, and more could
/// be memory for 60 READs of 1 MiB each.
#[test]
fn a_compound_returns_two_mebibytes() {
    let _alone = alone();
    let (srv, ino) = serve();
    let mut c = NfsClient::connect(&srv.addr);
    let mut ops = at(&srv, ino);
    (0..3).for_each(|_| ops.read(0, MB as u32));
    let (status, replies) = c.call(b"reads", ops);
    for r in &replies[1..3] {
        assert!(matches!(r, Reply::Read { eof: true, data } if data.len() == MB));
    }
    assert_eq!(
        (status, replies[3].status()),
        (NFS4ERR_RESOURCE, NFS4ERR_RESOURCE)
    );
    // What is left for the last one is a part of the file.
    let mut ops = at(&srv, ino);
    ops.read(4096, MB as u32);
    ops.read(0, MB as u32);
    ops.read(0, MB as u32);
    let replies = c.check_ok(b"reads", ops);
    assert!(matches!(&replies[3], Reply::Read { eof: false, data } if data.len() == 4096));
}

/// Nobody waits for memory, so a client may take its time.
#[test]
fn a_slow_client_is_left_alone() {
    let _alone = alone();
    let (srv, ino) = serve();
    let c = heap::connect(&srv.addr, 1).remove(0);
    let mut ops = at(&srv, ino);
    ops.write(0, UNSTABLE4, &vec![9; MB]);
    let mut call = heap::call(ops);
    let (first, second) = call.split_at_mut(MB / 2);
    heap::send(&c, first);
    std::thread::sleep(Duration::from_secs(7));
    (&c).write_all(second).unwrap();
    assert_eq!(heap::receive(&c, &mut Vec::new()), NFS4_OK);
    assert_eq!(number(&srv, "churnfs_connections_stalled_total"), 0);
}

/// A connection waits for memory for one request and for the commit of an
/// earlier one, and the server stops. The change is confirmed.
#[test]
fn a_stop_while_waiting_for_memory() {
    let _alone = alone();
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", "v", "n1", 1 << 15).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap();
    fs.commit().unwrap();
    sink.wait_gc();
    let uuid = fs.uuid();
    let shared = Shared::new_volume(fs, sink);
    let (connections, limit) = (Arc::clone(&shared.connections), shared.drain_limit);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let server = {
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || serve_concurrent_until(listener, shared, stop))
    };

    let conns = heap::connect(&addr, 5);
    let (waits, holders) = conns.split_last().unwrap();
    let mut head = (8 * MB as u32 | 1 << 31).to_be_bytes().to_vec();
    head.resize(100_000, 0);
    holders.iter().for_each(|mut c| c.write_all(&head).unwrap());
    let all = || connections.memory()[0] == 32 * MB;
    assert!(heap::until(LIMIT, all), "{:?}", connections.memory());

    // Each of the two objects of a commit takes so long.
    net.set_delay(BucketOp::PutCreate, Duration::from_millis(1500));
    let mut ops = Ops::new();
    ops.putfh(&uuid, ino);
    ops.write(0, FILE_SYNC4, b"data");
    heap::send(waits, &mut heap::call(ops));
    assert!(heap::until(LIMIT, || connections.waiting() == 1));
    let mut waits = waits;
    waits.write_all(&head).unwrap();
    // It has no sign for it that it waits now. If it does not yet, it is
    // stopped all the same.
    std::thread::sleep(Duration::from_millis(300));
    let begin = Instant::now();
    stop.store(true, SeqCst);
    assert_eq!(heap::receive(waits, &mut Vec::new()), NFS4_OK);
    let mut rest = Vec::new();
    let _ = waits.read_to_end(&mut rest);
    assert!(rest.is_empty(), "the second request has a reply");
    server.join().unwrap().unwrap();
    assert!(begin.elapsed() < limit, "{:?}", begin.elapsed());
    assert_eq!(connections.memory(), [0, 0]);
}
