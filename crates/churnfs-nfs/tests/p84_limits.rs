//! The configurable limits as a client sees them: rates per client address
//! and per file, writers per file, connections, and the reply cache.
//!
//! A rate far below one per second makes these tests independent of time:
//! the bucket holds one request and does not fill again while they run.

#[path = "common/mod.rs"]
mod common;

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{
    FATTR4_SIZE, FATTR4_TYPE, NFS4ERR_DELAY, NFS4ERR_NOENT, NFS4_OK, UNSTABLE4,
};
use churnfs_nfs::state::StateManager;
use churnfs_nfs::throttle::{Throttle, ThrottleConfig};
use common::{
    create_file, establish_client, free_port, spawn_concurrent_server, spawn_tuned_server,
    NfsClient, Ops, Reply, TestServer,
};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

const MIB: f64 = 1024.0 * 1024.0;
const LIMIT: Duration = Duration::from_secs(20);

fn throttled_server(config: ThrottleConfig) -> TestServer {
    spawn_tuned_server(4096, |shared| {
        shared.throttle = Arc::new(Throttle::new(config));
    })
}

fn getattr(c: &mut NfsClient) -> u32 {
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.getattr(&[FATTR4_SIZE]);
    c.call(b"getattr", ops).0
}

fn create_dir(srv: &TestServer, name: &[u8]) -> Ops {
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ROOT_INO);
    ops.create_dir(name, 0o755);
    ops
}

fn write(c: &mut NfsClient, srv: &TestServer, ino: u64, offset: u64, data: &[u8]) -> u32 {
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ino);
    ops.write(offset, UNSTABLE4, data);
    c.call(b"write", ops).0
}

/// Call `f` until it returns NFS4_OK; everything else must be DELAY.
fn until_ok(mut f: impl FnMut() -> u32) {
    let start = Instant::now();
    loop {
        match f() {
            NFS4_OK => return,
            status => assert_eq!(status, NFS4ERR_DELAY),
        }
        assert!(start.elapsed() < LIMIT, "DELAY without end");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn nothing_is_limited_by_default() {
    let srv = spawn_concurrent_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    for i in 0..5000 {
        assert_eq!(getattr(&mut c), NFS4_OK, "request {i}");
    }
}

/// DELAY comes before the first operation, so the client may repeat the
/// whole compound.
#[test]
fn a_throttled_compound_runs_nothing() {
    let srv = throttled_server(ThrottleConfig {
        client_ops_per_sec: 10.0,
        ..Default::default()
    });
    let mut c = NfsClient::connect(&srv.addr);
    let refused = (0..10_000)
        .find_map(|i| {
            let name = format!("d{i}").into_bytes();
            let (status, res) = c.call(b"create", create_dir(&srv, &name));
            (status != NFS4_OK).then_some((name, res))
        })
        .expect("never throttled");
    let (name, res) = refused;
    assert!(matches!(res[..], [Reply::Err(NFS4ERR_DELAY)]), "{res:?}");

    let lookup = |c: &mut NfsClient| {
        let mut ops = Ops::new();
        ops.putfh(&srv.uuid, ROOT_INO);
        ops.lookup(&name);
        c.call(b"lookup", ops).0
    };
    until_ok(|| match lookup(&mut c) {
        NFS4ERR_NOENT => NFS4_OK,
        NFS4_OK => panic!("the refused CREATE ran"),
        status => status,
    });
    until_ok(|| c.call(b"create", create_dir(&srv, &name)).0);
}

#[test]
fn connections_of_one_address_share_a_budget() {
    let srv = throttled_server(ThrottleConfig {
        client_ops_per_sec: 0.01,
        ..Default::default()
    });
    let mut a = NfsClient::connect(&srv.addr);
    assert_eq!(getattr(&mut a), NFS4_OK);
    assert_eq!(getattr(&mut a), NFS4ERR_DELAY);
    let mut b = NfsClient::connect(&srv.addr);
    assert_eq!(getattr(&mut b), NFS4ERR_DELAY);
    // Nor does a new connection bring a new budget.
    drop((a, b));
    std::thread::sleep(Duration::from_millis(200));
    let mut c = NfsClient::connect(&srv.addr);
    assert_eq!(getattr(&mut c), NFS4ERR_DELAY);
}

/// A WRITE larger than one second's worth passes and leaves a debt that the
/// next one waits for. It is not refused for ever.
#[test]
fn a_large_write_passes_a_small_rate() {
    for per_file in [false, true] {
        let mut config = ThrottleConfig::default();
        *(match per_file {
            false => &mut config.client_bytes_per_sec,
            true => &mut config.file_bytes_per_sec,
        }) = MIB;
        let srv = throttled_server(config);
        let mut c = NfsClient::connect(&srv.addr);
        let id = establish_client(&mut c, b"large");
        let ino = create_file(&mut c, &srv.uuid, id, ROOT_INO, b"f", 0o644);
        let data = vec![7u8; 2 * MIB as usize];
        until_ok(|| write(&mut c, &srv, ino, 0, &data));
        // A second one has to wait, unless this machine is very slow.
        let refused = (0..100).any(|_| write(&mut c, &srv, ino, 0, &data) != NFS4_OK);
        assert!(refused, "no limit");
        until_ok(|| write(&mut c, &srv, ino, 0, &data));
    }
}

/// The Linux client takes any error on RENEW for a lost lease.
#[test]
fn renew_is_never_throttled() {
    let srv = throttled_server(ThrottleConfig {
        client_ops_per_sec: 10.0,
        ..Default::default()
    });
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"renew");
    for _ in 0..20 {
        while getattr(&mut c) != NFS4ERR_DELAY {}
        let mut ops = Ops::new();
        ops.renew(id);
        assert_eq!(c.call(b"renew", ops).0, NFS4_OK);
    }
}

/// One writer too many is told to try again. NFS4ERR_RESOURCE would reach
/// the application as an I/O error.
#[test]
fn a_writer_too_many_gets_delay() {
    let srv = throttled_server(ThrottleConfig {
        file_max_writers: 1,
        ..Default::default()
    });
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"writers");
    let ino = create_file(&mut c, &srv.uuid, id, ROOT_INO, b"f", 0o644);

    // Nobody can change the volume while this is held, so whichever WRITE
    // comes first keeps its place.
    let slot = srv.shared.slot();
    let held = slot.fs.read().unwrap();
    let (tx, rx) = mpsc::channel();
    let writers: Vec<_> = (0..2)
        .map(|i| {
            let (tx, addr, uuid) = (tx.clone(), srv.addr, srv.uuid);
            std::thread::spawn(move || {
                let mut c = NfsClient::connect(&addr);
                let mut ops = Ops::new();
                ops.putfh(&uuid, ino);
                ops.write(i, UNSTABLE4, b"x");
                tx.send(c.call(b"write", ops).0).unwrap();
            })
        })
        .collect();
    let second = rx.recv_timeout(Duration::from_secs(10));
    drop(held);
    assert_eq!(second, Ok(NFS4ERR_DELAY));
    assert_eq!(rx.recv_timeout(LIMIT), Ok(NFS4_OK));
    for w in writers {
        w.join().unwrap();
    }

    // The place is free again, also after a WRITE that failed.
    assert_eq!(write(&mut c, &srv, ino, 0, b"y"), NFS4_OK);
    for _ in 0..3 {
        let status = write(&mut c, &srv, ino, u64::MAX - 8, b"y");
        assert!(status != NFS4_OK && status != NFS4ERR_DELAY, "{status}");
    }
    assert_eq!(write(&mut c, &srv, ino, 0, b"y"), NFS4_OK);
}

// -- the reply cache ---------------------------------------------------------

/// A repeated READ is run again; the cache need not hold its data.
#[test]
fn a_repeated_read_returns_new_data() {
    let srv = spawn_concurrent_server(4096);
    let (mut a, mut b) = (NfsClient::connect(&srv.addr), NfsClient::connect(&srv.addr));
    let id = establish_client(&mut a, b"reads");
    let ino = create_file(&mut a, &srv.uuid, id, ROOT_INO, b"f", 0o644);
    let read = |c: &mut NfsClient| {
        let mut ops = Ops::new();
        ops.putfh(&srv.uuid, ino);
        ops.read(0, 3);
        match &c.call_with_xid(b"read", ops.finish(), 77).1[1] {
            Reply::Read { data, .. } => data.clone(),
            r => panic!("{r:?}"),
        }
    };
    assert_eq!(write(&mut b, &srv, ino, 0, b"old"), NFS4_OK);
    assert_eq!(read(&mut a), b"old");
    assert_eq!(write(&mut b, &srv, ino, 0, b"new"), NFS4_OK);
    assert_eq!(read(&mut a), b"new");
}

/// Reads do not push out the reply that matters.
#[test]
fn reads_leave_the_reply_of_a_create_in_the_cache() {
    let srv = spawn_concurrent_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let create = |c: &mut NfsClient| {
        c.call_with_xid(b"create", create_dir(&srv, b"d").finish(), 77)
            .0
    };
    assert_eq!(create(&mut c), NFS4_OK);
    for _ in 0..40 {
        assert_eq!(getattr(&mut c), NFS4_OK);
    }
    assert_eq!(create(&mut c), NFS4_OK, "the CREATE ran twice");
}

/// A refused request is not in the cache: it did not run.
#[test]
fn a_throttled_request_can_be_repeated_as_it_is() {
    let srv = throttled_server(ThrottleConfig {
        client_ops_per_sec: 10.0,
        ..Default::default()
    });
    let mut c = NfsClient::connect(&srv.addr);
    while getattr(&mut c) != NFS4ERR_DELAY {}
    let create = create_dir(&srv, b"d").finish();
    until_ok(|| c.call_with_xid(b"create", create.clone(), 77).0);
}

// -- the state log -----------------------------------------------------------

/// A standby that is connected gets a change when it happens, not when it
/// connects again after its own timeout.
#[test]
fn a_connected_standby_gets_new_records_at_once() {
    let state = Arc::new(StateManager::with_server_id(42));
    let addr = format!("127.0.0.1:{}", free_port());
    let (served, at) = (Arc::clone(&state), addr.clone());
    std::thread::spawn(move || churnfs_nfs::state_log::serve_tail(&at, served));
    let start = Instant::now();
    let mut standby = loop {
        match TcpStream::connect(&addr) {
            Ok(s) => break s,
            Err(e) => assert!(start.elapsed() < LIMIT, "{e}"),
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    standby
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    standby.write_all(b"CWTL\x06").unwrap();
    standby.write_all(&1u64.to_be_bytes()).unwrap();
    // Status, tag and version.
    let mut head = [0u8; 9];
    standby.read_exact(&mut head).unwrap();
    assert_eq!(&head, b"\x01CWTL\x06\0\0\0");

    for seq in 1..=3u64 {
        std::thread::sleep(Duration::from_millis(100));
        let name = seq.to_be_bytes();
        let (id, confirm) = state.setclientid(name, name.to_vec(), 0).unwrap();
        state.confirm(id, confirm, 0).unwrap();
        let changed = Instant::now();
        let mut head = [0u8; 12];
        standby.read_exact(&mut head).expect("no record");
        assert!(changed.elapsed() < Duration::from_secs(2));
        assert_eq!(head[..8], seq.to_be_bytes());
        let len = u32::from_be_bytes(head[8..].try_into().unwrap());
        standby.read_exact(&mut vec![0; len as usize]).unwrap();
    }
}

// -- connections -------------------------------------------------------------

/// Whether the server closes this connection without being asked anything.
fn is_closed(mut s: TcpStream) -> bool {
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    match s.read(&mut [0; 1]) {
        Ok(n) => n == 0,
        Err(e) => e.kind() == std::io::ErrorKind::ConnectionReset,
    }
}

#[test]
fn connections_over_the_limit_are_closed_and_counted() {
    let srv = spawn_tuned_server(4096, |shared| shared.max_connections = 2);
    let mut a = NfsClient::connect(&srv.addr);
    let mut b = NfsClient::connect(&srv.addr);
    assert_eq!((getattr(&mut a), getattr(&mut b)), (NFS4_OK, NFS4_OK));

    assert!(is_closed(TcpStream::connect(srv.addr).unwrap()));
    let metrics = || {
        srv.shared
            .metrics
            .render(&srv.shared.connections, &srv.shared.throttle)
    };
    let text = metrics();
    assert!(text.contains("\nchurnfs_connections 2\n"), "{text}");
    assert!(
        text.contains("\nchurnfs_connections_refused_total 1\n"),
        "{text}"
    );
    assert_eq!((getattr(&mut a), getattr(&mut b)), (NFS4_OK, NFS4_OK));

    drop(a);
    let start = Instant::now();
    while srv.shared.connections.active() > 1 {
        assert!(start.elapsed() < LIMIT, "the place is still taken");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(getattr(&mut NfsClient::connect(&srv.addr)), NFS4_OK);
}

/// Every limit counts what it refuses.
#[test]
fn refused_requests_are_counted() {
    let srv = throttled_server(ThrottleConfig {
        client_ops_per_sec: 0.01,
        ..Default::default()
    });
    let mut c = NfsClient::connect(&srv.addr);
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.getattr(&[FATTR4_TYPE]);
    c.check_ok(b"first", ops);
    for _ in 0..3 {
        assert_eq!(getattr(&mut c), NFS4ERR_DELAY);
    }
    let text = srv
        .shared
        .metrics
        .render(&srv.shared.connections, &srv.shared.throttle);
    for line in [
        "churnfs_throttled_total{limit=\"client_ops\"} 3",
        "churnfs_throttled_total{limit=\"client_bytes\"} 0",
        "churnfs_throttled_total{limit=\"file_bytes\"} 0",
        "churnfs_throttled_total{limit=\"file_writers\"} 0",
    ] {
        assert!(text.contains(line), "{line}: {text}");
    }
}
