//! Ports for test servers that are told their port on the command line.

use std::net::TcpListener;
use std::sync::atomic::{AtomicU32, Ordering};

/// A port nothing listens on, with the metrics port 1000 above it free too.
///
/// Binding port 0 and releasing it is a race: another test can get the same
/// port before the server binds it, and then talks to the wrong server.
/// These ports are below the range the system picks from (Linux from 32768,
/// macOS from 49152), and a process gets each one only once. The process id
/// sets the start, so that test programs running side by side rarely meet.
pub fn free_port() -> u16 {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let start = std::process::id().wrapping_mul(101);
    for _ in 0..10_000 {
        let n = start.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed)) % 10_000;
        // 10000-10999, 12000-12999, ...: the thousands between are for metrics.
        let port = (10_000 + n / 1000 * 2000 + n % 1000) as u16;
        let free = |p| TcpListener::bind(("127.0.0.1", p)).is_ok();
        if free(port) && free(port + 1000) {
            return port;
        }
    }
    panic!("no free test port");
}
