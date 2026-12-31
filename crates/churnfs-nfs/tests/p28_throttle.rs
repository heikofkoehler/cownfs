//! Throttling: per-client and per-file rate limits.

use churnfs_nfs::slot::FileKey;
use churnfs_nfs::throttle::{Throttle, ThrottleConfig};

fn key(ino: u64) -> FileKey {
    FileKey {
        volume: [9; 16],
        ino,
    }
}

#[test]
fn client_op_rate_limit() {
    let config = ThrottleConfig {
        client_ops_per_sec: 10.0,
        ..Default::default()
    };
    let t = Throttle::new(config);

    // Burst of 10 should succeed (bucket starts full).
    for _ in 0..10 {
        assert!(t.check_client_op("client1"));
    }
    // 11th should fail (no tokens left).
    assert!(!t.check_client_op("client1"));

    // Different client has its own bucket.
    assert!(t.check_client_op("client2"));
}

/// A COMPOUND is charged all at once: admitted whole or not at all.
#[test]
fn client_compound_charged_all_or_nothing() {
    let t = Throttle::new(ThrottleConfig {
        client_ops_per_sec: 10.0,
        ..Default::default()
    });
    assert!(t.check_client_ops("c", 4)); // 6 left
    assert!(t.check_client_ops("c", 4)); // 2 left
    assert!(!t.check_client_ops("c", 4)); // not enough: nothing charged
    assert!(t.check_client_ops("c", 2)); // the remaining 2 are still there
    assert!(!t.check_client_op("c"));

    // A compound larger than the bucket still runs once the bucket is full.
    let t = Throttle::new(ThrottleConfig {
        client_ops_per_sec: 10.0,
        ..Default::default()
    });
    assert!(t.check_client_ops("big", 50));
    assert!(!t.check_client_op("big"));
}

#[test]
fn client_byte_rate_limit() {
    let config = ThrottleConfig {
        client_bytes_per_sec: 1000.0,
        ..Default::default()
    };
    let t = Throttle::new(config);

    // 1000 bytes should succeed.
    assert!(t.check_client_bytes("c1", 1000));
    // Another 1000 should fail (bucket empty).
    assert!(!t.check_client_bytes("c1", 1000));
}

#[test]
fn file_writer_limit() {
    let config = ThrottleConfig {
        file_max_writers: 2,
        ..Default::default()
    };
    let t = Throttle::new(config);

    // Two writers OK.
    assert!(t.acquire_writer(key(42)));
    assert!(t.acquire_writer(key(42)));
    // Third fails.
    assert!(!t.acquire_writer(key(42)));

    // Release one, now OK.
    t.release_writer(key(42));
    assert!(t.acquire_writer(key(42)));

    // Different file has its own limit.
    assert!(t.acquire_writer(key(43)));
}

#[test]
fn file_byte_rate_limit() {
    let config = ThrottleConfig {
        file_bytes_per_sec: 500.0,
        ..Default::default()
    };
    let t = Throttle::new(config);

    assert!(t.check_file_bytes(key(1), 500));
    assert!(!t.check_file_bytes(key(1), 500));
    // Different file OK.
    assert!(t.check_file_bytes(key(2), 500));
}

/// The same inode number in two volumes is two files.
#[test]
fn volumes_have_their_own_limits() {
    let t = Throttle::new(ThrottleConfig {
        file_bytes_per_sec: 1000.0,
        file_max_writers: 1,
        ..Default::default()
    });
    let (x, y) = (
        key(7),
        FileKey {
            volume: [8; 16],
            ino: 7,
        },
    );
    assert!(t.acquire_writer(x));
    assert!(!t.acquire_writer(x));
    assert!(t.acquire_writer(y));
    t.release_writer(y);
    assert!(!t.acquire_writer(x), "the writer of the other volume left");
    assert!(t.check_file_bytes(x, 1000));
    assert!(!t.check_file_bytes(x, 1000));
    assert!(t.check_file_bytes(y, 1000));
}
