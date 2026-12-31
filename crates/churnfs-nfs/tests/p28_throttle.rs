//! Throttling: rate limits per client address and per file.

use churnfs_nfs::slot::FileKey;
use churnfs_nfs::throttle::{Limit, Throttle, ThrottleConfig};
use std::net::IpAddr;

fn key(ino: u64) -> FileKey {
    FileKey {
        volume: [9; 16],
        ino,
    }
}

fn ip(s: &str) -> IpAddr {
    s.parse().unwrap()
}

/// Rates so low that nothing is refilled while a test runs, with buckets
/// that hold exactly one request.
const ONE: f64 = 0.001;

#[test]
fn nothing_is_limited_by_default() {
    let t = Throttle::new(ThrottleConfig::default());
    let guards: Vec<_> = (0..10_000)
        .map(|_| {
            t.admit(ip("10.0.0.1"), 1 << 30).unwrap();
            t.admit_file(key(1), 1 << 30).ok().unwrap()
        })
        .collect();
    drop(guards);
    assert!(t.throttled().iter().all(|(_, n)| *n == 0));
}

#[test]
fn client_op_rate_limit() {
    let t = Throttle::new(ThrottleConfig {
        client_ops_per_sec: 10.0,
        ..Default::default()
    });
    let passed = (0..1000)
        .take_while(|_| t.admit(ip("10.0.0.1"), 0).is_ok())
        .count();
    // The bucket holds 10. A slow machine may refill a few.
    assert!((10..1000).contains(&passed), "{passed}");
    // Another client has its own bucket.
    assert_eq!(t.admit(ip("10.0.0.2"), 0), Ok(()));
}

/// The same IPv4 client over an IPv4 and a dual-stack socket.
#[test]
fn a_mapped_address_is_the_same_client() {
    let t = Throttle::new(ThrottleConfig {
        client_ops_per_sec: ONE,
        ..Default::default()
    });
    assert_eq!(t.admit(ip("10.0.0.1"), 0), Ok(()));
    assert_eq!(t.admit(ip("::ffff:10.0.0.1"), 0), Err(Limit::ClientOps));
}

/// A compound is charged to both limits of the client or to neither.
#[test]
fn client_limits_are_charged_together() {
    let t = Throttle::new(ThrottleConfig {
        client_ops_per_sec: 3.0,
        client_bytes_per_sec: ONE,
        ..Default::default()
    });
    let c = ip("10.0.0.1");
    assert_eq!(t.admit(c, 1), Ok(()));
    // These cost no operation ...
    for _ in 0..100 {
        assert_eq!(t.admit(c, 1), Err(Limit::ClientBytes));
    }
    // ... so two are left. What writes nothing needs no bytes.
    assert_eq!(t.admit(c, 0), Ok(()));
    assert_eq!(t.admit(c, 0), Ok(()));

    let t = Throttle::new(ThrottleConfig {
        client_ops_per_sec: ONE,
        client_bytes_per_sec: ONE,
        ..Default::default()
    });
    assert_eq!(t.admit(c, 0), Ok(()));
    assert_eq!(t.admit(c, 1), Err(Limit::ClientOps));
    assert_eq!(t.throttled()[0], ("client_ops", 1));
}

#[test]
fn file_writer_limit() {
    let t = Throttle::new(ThrottleConfig {
        file_max_writers: 2,
        ..Default::default()
    });
    let admit = |ino| t.admit_file(key(ino), 1);
    let one = admit(42).ok().unwrap();
    let _two = admit(42).ok().unwrap();
    assert_eq!(admit(42).err(), Some(Limit::FileWriters));
    // Another file has its own limit.
    let _other = admit(43).ok().unwrap();

    drop(one);
    let _again = admit(42).ok().unwrap();
    assert_eq!(admit(42).err(), Some(Limit::FileWriters));
}

/// A panic does not lose the place of a writer.
#[test]
fn a_panic_frees_the_place() {
    let t = Throttle::new(ThrottleConfig {
        file_max_writers: 1,
        ..Default::default()
    });
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _w = t.admit_file(key(1), 1).ok().unwrap();
        panic!("on purpose");
    }));
    assert!(res.is_err());
    assert!(t.admit_file(key(1), 1).is_ok());
}

/// A WRITE is charged and gets a place, or neither.
#[test]
fn file_limits_go_together() {
    let t = Throttle::new(ThrottleConfig {
        file_bytes_per_sec: 1000.0,
        file_max_writers: 1,
        ..Default::default()
    });
    let w = t.admit_file(key(1), 1).ok().unwrap();
    for _ in 0..100 {
        assert_eq!(t.admit_file(key(1), 900).err(), Some(Limit::FileWriters));
    }
    drop(w);
    // None of those took any bytes.
    let w = t.admit_file(key(1), 900).ok().unwrap();
    drop(w);

    let t = Throttle::new(ThrottleConfig {
        file_bytes_per_sec: ONE,
        file_max_writers: 1,
        ..Default::default()
    });
    drop(t.admit_file(key(1), 1).ok().unwrap());
    // Refused for its bytes, it leaves no writer behind.
    for _ in 0..3 {
        assert_eq!(t.admit_file(key(1), 1).err(), Some(Limit::FileBytes));
    }
}

/// The same inode number in two volumes is two files.
#[test]
fn volumes_have_their_own_limits() {
    let (x, y) = (
        key(7),
        FileKey {
            volume: [8; 16],
            ino: 7,
        },
    );
    let t = Throttle::new(ThrottleConfig {
        file_bytes_per_sec: ONE,
        file_max_writers: 1,
        ..Default::default()
    });
    let _x = t.admit_file(x, 1).ok().unwrap();
    let in_y = t.admit_file(y, 1).ok().unwrap();
    drop(in_y);
    assert_eq!(
        t.admit_file(x, 1).err(),
        Some(Limit::FileWriters),
        "the writer of the other volume left"
    );
}

/// `sweep` forgets who has a full budget, and nobody else.
#[test]
fn a_sweep_brings_no_new_budget() {
    let t = Throttle::new(ThrottleConfig {
        client_ops_per_sec: ONE,
        client_bytes_per_sec: ONE,
        file_bytes_per_sec: ONE,
        ..Default::default()
    });
    let c = ip("10.0.0.1");
    assert_eq!(t.admit(c, 1), Ok(()));
    drop(t.admit_file(key(1), 1).ok().unwrap());
    t.sweep();
    assert_eq!(t.admit(c, 0), Err(Limit::ClientOps));
    assert_eq!(t.admit_file(key(1), 1).err(), Some(Limit::FileBytes));
}
