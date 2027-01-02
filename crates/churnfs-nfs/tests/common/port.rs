//! Ports for test servers.

use std::collections::VecDeque;
use std::fs::{create_dir_all, File};
use std::io::ErrorKind;
use std::net::TcpStream;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Mutex;

/// A long test would take all ports if it kept each one, and all its files.
const KEPT: usize = 50;

/// A port nothing listens on, with the metrics port 1000 above it free too.
///
/// Binding port 0 and releasing it is a race: another test can get the same
/// port before the server binds it, and then talks to the wrong server.
/// These ports are below the range the system picks from (Linux from 32768,
/// macOS from 49152), and a process gets each one again only after all others. It
/// holds the lock of a file for each of the last [`KEPT`], so that no other test
/// program gets the same one: a server may bind its port only seconds later.
///
/// The probe connects instead of binding. A process that another test starts
/// at that moment holds a copy of every open socket until its exec, so a port
/// bound here could still be taken when the caller binds it.
pub fn free_port() -> u16 {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    static HELD: Mutex<VecDeque<File>> = Mutex::new(VecDeque::new());
    // Not below TMPDIR, which differs between test runs.
    let locks = std::path::Path::new("/tmp/churnfs-test-ports");
    create_dir_all(locks).unwrap();
    let start = std::process::id().wrapping_mul(101);
    for _ in 0..10_000 {
        let n = start.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed)) % 10_000;
        // 10000-10999, 12000-12999, ...: the thousands between are for metrics.
        let port = (10_000 + n / 1000 * 2000 + n % 1000) as u16;
        let free = |p| {
            TcpStream::connect(("127.0.0.1", p))
                .is_err_and(|e| e.kind() == ErrorKind::ConnectionRefused)
        };
        let file = File::create(locks.join(port.to_string())).unwrap();
        if file.try_lock().is_ok() && free(port) && free(port + 1000) {
            let mut held = HELD.lock().unwrap();
            held.push_back(file);
            if held.len() > KEPT {
                held.pop_front();
            }
            return port;
        }
    }
    panic!("no free test port");
}
