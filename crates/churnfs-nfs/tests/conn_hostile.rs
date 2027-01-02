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
use churnfs_nfs::nfs4::{
    FILE_SYNC4, NFS4ERR_BADXDR, NFS4ERR_DENIED, NFS4ERR_RESOURCE, NFS4ERR_SEQ_FALSE_RETRY, NFS4_OK,
    UNSTABLE4, WRITE_LT,
};
use churnfs_nfs::server::{serve_concurrent_until, Shared};
use churnfs_object::keys::test_id;
use churnfs_object::{create_volume, BucketOp, FaultBucket, MemObjectStore};
use common::{establish_client, NfsClient, Ops, Reply, TestServer};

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

/// For a server of a volume in a bucket, with a file of 1 MiB.
fn in_a_bucket() -> (Arc<FaultBucket>, Shared, [u8; 16], u64) {
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 15).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap();
    fs.write(ino, 0, &vec![7; MB]).unwrap();
    fs.commit().unwrap();
    sink.wait_gc();
    let uuid = fs.uuid();
    (net, Shared::new_volume(fs, sink), uuid, ino)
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

/// The system keeps little for a client that does not read.
fn receive_little(c: &TcpStream) {
    let size = 16 * 1024i32;
    let (of, len) = ((&raw const size).cast(), size_of::<i32>() as u32);
    // SAFETY: `size` outlives the call, which only reads it.
    let done = unsafe {
        use std::os::fd::AsRawFd;
        libc::setsockopt(c.as_raw_fd(), libc::SOL_SOCKET, libc::SO_RCVBUF, of, len)
    };
    assert_eq!(done, 0);
}

/// Each repeats a call that waits for its commit, which then takes much more
/// room than before, and sends a large request meanwhile. It reads nothing, so
/// that one never begins. (On Linux the buffers of the connection may take so
/// much that it does.)
#[test]
fn a_request_behind_unread_replies_makes_room() {
    const SIZE: usize = 8 * MB;
    let _alone = alone();
    let (net, shared, uuid, ino) = in_a_bucket();
    let srv = common::spawn_shared(shared, uuid);
    let conns = heap::connect(&srv.addr, 4);
    let connections = &srv.shared.connections;
    net.set_delay(BucketOp::PutCreate, Duration::from_secs(3));
    let mut ops = at(&srv, ino);
    ops.write(0, FILE_SYNC4, b"data");
    ops.read(0, 520_000);
    let mut call = heap::call(ops);
    for mut c in &conns {
        receive_little(c);
        heap::send(c, &mut call);
        (0..11).for_each(|_| c.write_all(&call).unwrap());
    }
    assert!(heap::until(LIMIT, || connections.waiting() == 4 * 12));
    let mut request = (SIZE as u32 | 1 << 31).to_be_bytes().to_vec();
    request.resize(4 + SIZE, 0);
    let (most, last) = request.split_at(SIZE);
    std::thread::scope(|s| {
        for mut c in &conns {
            s.spawn(move || c.write_all(most).unwrap());
        }
    });
    // The replies are decided, and go as far as the buffers take them.
    net.heal();
    let (mut before, mut same) = (0, 0);
    let rests = || {
        let waiting = connections.waiting();
        same = if waiting == before { same + 1 } else { 0 };
        before = waiting;
        waiting < 4 * 12 && same > 200
    };
    assert!(heap::until(LIMIT, rests));
    println!("{} replies wait", connections.waiting());
    for mut c in &conns {
        let _ = c.write_all(last);
    }
    is_served(&srv, ino);
    println!("closed: {}", connections.stalled());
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

/// A refused LOCK returns the owner of the other lock. That cannot be long, so
/// the replies need no memory of their own.
#[test]
fn a_refused_lock_has_a_small_reply() {
    const LONGEST: usize = 1024;
    let _alone = alone();
    let (srv, ino) = serve();
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"holder");
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.open_nocreate(id, b"opener", 3, b"f");
    let open = match &c.check_ok(b"open", ops)[1] {
        Reply::Open { stateid, .. } => *stateid,
        r => panic!("{r:?}"),
    };
    // A request that cannot be read is no step of the open owner.
    let mut lock = |seqid: u32, owner: &[u8]| {
        let mut ops = at(&srv, ino);
        ops.lock_new(seqid, id, WRITE_LT, 0, 10, &open, owner);
        c.call(b"lock", ops).0
    };
    let before = heap::live();
    assert_eq!(lock(2, &vec![1; 8 * MB - 1000]), NFS4ERR_BADXDR);
    assert_eq!(lock(2, &[1; LONGEST + 1]), NFS4ERR_BADXDR);
    assert_eq!(lock(2, &[1; LONGEST]), NFS4_OK);
    assert_eq!(lock(3, &[2; LONGEST]), NFS4ERR_DENIED);
    // The same limit for the other names that the server keeps.
    let long = [3; LONGEST + 1];
    let mut ops = Ops::new();
    ops.setclientid(&[0; 8], &long);
    assert_eq!(c.call(b"client", ops).0, NFS4ERR_BADXDR);
    let mut ops = Ops::new();
    ops.exchange_id(&[0; 8], &long);
    assert_eq!(c.call(b"client", ops).0, NFS4ERR_BADXDR);
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.open_nocreate(id, &long, 3, b"f");
    assert_eq!(c.call(b"open", ops).0, NFS4ERR_BADXDR);
    assert!(heap::live() < before + MB);
}

/// A session of NFSv4.1 with `slots` slots.
fn session(c: &mut NfsClient, slots: u32) -> [u8; 16] {
    let mut ops = Ops::new();
    ops.exchange_id(&[1; 8], b"sessions");
    let id = match c.check_ok(b"client", ops)[0] {
        Reply::ClientId(id) => id,
        ref r => panic!("{r:?}"),
    };
    let mut ops = Ops::new();
    ops.create_session(id, 1, slots);
    match c.check_ok(b"session", ops)[0] {
        Reply::Session(id) => id,
        ref r => panic!("{r:?}"),
    }
}

/// Requests of NFSv4.1 wait for their commit while they run. They take no
/// memory for large replies meanwhile, or 16 of them would stop a SEQUENCE,
/// which renews the lease.
#[test]
fn a_slow_commit_takes_no_memory_for_replies() {
    const WRITERS: u32 = 20;
    let _alone = alone();
    let (net, shared, uuid, ino) = in_a_bucket();
    let srv = common::spawn_shared(shared, uuid);
    let mut c = NfsClient::connect(&srv.addr);
    c.set_reply_timeout(LIMIT);
    let id = session(&mut c, WRITERS + 1);
    let conns = heap::connect(&srv.addr, WRITERS as usize);

    net.set_delay(BucketOp::PutCreate, Duration::from_secs(3));
    for (slot, conn) in conns.iter().enumerate() {
        let mut ops = Ops::new();
        ops.sequence(&id, 1, slot as u32, true);
        ops.putfh(&uuid, ino);
        ops.write(slot as u64 * 4, FILE_SYNC4, b"data");
        heap::send(conn, &mut heap::call(ops));
    }
    let no_memory = || assert_eq!(srv.shared.connections.memory(), [0, 0]);
    let waits = || {
        no_memory();
        number(&srv, "churnfs_replies_waited_inline_total") >= WRITERS as u64
    };
    assert!(heap::until(LIMIT, waits));
    let mut ops = Ops::new();
    ops.sequence(&id, 1, WRITERS, false);
    c.check_ok(b"renew", ops);
    no_memory();
    for conn in &conns {
        assert_eq!(heap::receive(conn, &mut Vec::new()), NFS4_OK);
    }
}

/// A repeated request of an NFSv4.1 session gets its large reply again. One
/// that asks for less has no memory for that, and is not the same request.
#[test]
fn a_repeated_sequence_gets_what_it_asked_for() {
    let _alone = alone();
    let (srv, ino) = serve();
    let mut c = NfsClient::connect(&srv.addr);
    let id = session(&mut c, 1);
    let mut call = |reads: usize| {
        let mut ops = Ops::new();
        ops.sequence(&id, 1, 0, true);
        ops.putfh(&srv.uuid, ino);
        (0..reads).for_each(|_| ops.read(0, MB as u32));
        c.call(b"reads", ops)
    };
    for _ in 0..2 {
        let (status, replies) = call(2);
        assert_eq!((status, replies.len()), (NFS4_OK, 4));
        for r in &replies[2..] {
            assert!(matches!(r, Reply::Read { data, .. } if data.len() == MB));
        }
    }
    for reads in [0, 1] {
        let (status, replies) = call(reads);
        assert_eq!((status, replies.len()), (NFS4ERR_SEQ_FALSE_RETRY, 1));
    }
    assert_eq!(call(2).0, NFS4_OK);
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
    let (net, shared, uuid, ino) = in_a_bucket();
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
