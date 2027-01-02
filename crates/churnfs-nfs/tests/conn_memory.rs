//! What a connection costs in memory after it has sent and received large
//! requests (docs/architecture.md, "Memory of a connection").
//!
//! ```text
//! cargo test --release -p churnfs-nfs --test conn_memory -- \
//!     --include-ignored --nocapture --test-threads 1
//! ```

#[path = "common/mod.rs"]
mod common;
#[path = "common/heap.rs"]
mod heap;

use std::net::TcpStream;
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{NFS4_OK, UNSTABLE4};
use churnfs_nfs::server::{limit_heaps, raise_open_files};
use common::{establish_client, NfsClient, Ops, TestServer};

const MB: usize = 1 << 20;

/// A server of one file, which has a block for each byte that is written.
fn serve() -> (TestServer, u64) {
    let srv = common::spawn_tuned_server(1 << 16, |s| s.max_connections = 0);
    let slot = srv.shared.slot();
    let mut fs = slot.fs.write().unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap();
    drop(fs);
    (srv, ino)
}

fn write(srv: &TestServer, ino: u64) -> Vec<u8> {
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ino);
    ops.write(0, UNSTABLE4, &vec![7; MB]);
    heap::call(ops)
}

fn read(srv: &TestServer, ino: u64) -> Vec<u8> {
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ino);
    ops.read(0, MB as u32);
    heap::call(ops)
}

/// Each connection writes 1 MiB and reads it, `threads` of them at a time.
fn use_once(srv: &TestServer, ino: u64, conns: &[TcpStream], threads: usize) {
    let (write, read) = (&write(srv, ino), &read(srv, ino));
    std::thread::scope(|s| {
        for some in conns.chunks(conns.len().div_ceil(threads)) {
            s.spawn(move || {
                let (mut write, mut read) = (write.clone(), read.clone());
                let mut buf = Vec::with_capacity(MB + 1000);
                for c in some {
                    assert_eq!(heap::ask(c, &mut write, &mut buf), NFS4_OK);
                    assert_eq!(heap::ask(c, &mut read, &mut buf), NFS4_OK);
                    assert!(buf.len() > MB);
                }
            });
        }
    });
}

/// 300 connections more, each of which has written and read 1 MiB, take no
/// more than their sessions.
#[test]
fn large_requests_leave_nothing_behind() {
    const MORE: usize = 300;
    const EACH: usize = 16 * 1024;
    // Before any other test here makes heaps that stay.
    limit_heaps();
    // Both ends are in this process.
    let files = raise_open_files().unwrap_or(1 << 20);
    assert!(files > 1000, "only {files} open files");
    let (srv, ino) = serve();
    // Twice: the first ones fill the caches too.
    let [_few, _some] = [(); 2].map(|()| {
        let conns = heap::connect(&srv.addr, 50);
        use_once(&srv, ino, &conns, 2);
        conns
    });
    // What is in use for a moment only, such as data that is not committed.
    let rests = || {
        let mut least = heap::live();
        heap::until(Duration::from_secs(2), || {
            least = least.min(heap::live());
            false
        });
        least
    };
    let before = rests();
    let _many = {
        let conns = heap::connect(&srv.addr, MORE);
        use_once(&srv, ino, &conns, 2);
        conns
    };
    let each = || heap::live().saturating_sub(before) / MORE;
    let small = heap::until(Duration::from_secs(60), || each() < EACH);
    println!(
        "{} bytes of the heap for each of {MORE} connections",
        each()
    );
    assert!(small, "{} bytes for a connection", each());
}

/// Bytes of the process that are in memory, without files and with the tables
/// of its pages.
#[cfg(target_os = "linux")]
fn resident() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let field = |name: &str| {
        let line = status.lines().find(|l| l.starts_with(name)).unwrap();
        let kb = line.split_whitespace().nth(1).unwrap();
        kb.parse::<usize>().unwrap() * 1024
    };
    field("RssAnon:") + field("VmPTE:")
}

#[cfg(target_os = "macos")]
fn resident() -> usize {
    // SAFETY: plain data, and as large as this version of the call says.
    unsafe {
        let mut info: libc::rusage_info_v2 = std::mem::zeroed();
        let to = (&raw mut info).cast();
        let got = libc::proc_pid_rusage(libc::getpid(), libc::RUSAGE_INFO_V2, to);
        assert_eq!(got, 0);
        info.ri_phys_footprint as usize
    }
}

/// The stack of a thread in the kernel. macOS does not say what it takes.
const KERNEL_STACK: usize = if cfg!(target_os = "linux") {
    16 * 1024
} else {
    0
};

/// What the kernel counts for the whole container, with both ends of each
/// connection.
fn container() -> String {
    std::fs::read_to_string("/sys/fs/cgroup/memory.current").map_or("unknown".into(), |s| {
        format!("{} MiB", s.trim().parse::<usize>().unwrap_or(0) >> 20)
    })
}

/// The memory maps of this process, of which Linux allows only so many.
fn maps() -> usize {
    std::fs::read_to_string("/proc/self/maps").map_or(0, |s| s.lines().count())
}

/// `wanted`, or as many as this system has threads for.
fn threads_for(wanted: usize) -> usize {
    #[cfg(target_os = "macos")]
    {
        let (mut most, mut size) = (0i32, size_of::<i32>());
        let to = (&raw mut most).cast();
        // SAFETY: `most` and `size` outlive the call, and fit together.
        let got = unsafe {
            let name = c"kern.num_taskthreads".as_ptr();
            libc::sysctlbyname(name, to, &mut size, std::ptr::null_mut(), 0)
        };
        if got == 0 {
            return wanted.min(most as usize - 200);
        }
    }
    wanted
}

/// A number for a run by hand, from the environment.
fn number(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

/// Both ends of `n` connections are in this process.
fn open_files_for(n: usize) {
    let files = raise_open_files().unwrap_or(1 << 20) as usize;
    assert!(
        files > 2 * n + 1000,
        "{n} connections, but only {files} open files"
    );
}

#[test]
#[ignore = "20 GB over loopback, and a thread for each of 10,000 connections; nightly"]
fn ten_thousand_connections() {
    const WARM: usize = 100;
    limit_heaps();
    let n = threads_for(number("CONNECTIONS", 10_000));
    open_files_for(n + WARM);
    let (srv, ino) = serve();
    let warm = heap::connect(&srv.addr, WARM);
    for _ in 0..5 {
        use_once(&srv, ino, &warm, 16);
    }
    std::thread::sleep(Duration::from_secs(2));
    let (before, all_before, maps_before) = (resident(), container(), maps());

    let begin = Instant::now();
    let conns = heap::connect(&srv.addr, n);
    let connected = begin.elapsed();
    let each = || resident().saturating_sub(before) / n + KERNEL_STACK;
    println!("{n} connections in {connected:?}: {} bytes each", each());
    let begin = Instant::now();
    use_once(&srv, ino, &conns, 16);
    let took = begin.elapsed();
    let small = heap::until(Duration::from_secs(60), || each() < 100_000);
    std::thread::sleep(Duration::from_secs(2));
    println!(
        "after 1 MiB written and read by each in {took:?}: {} bytes each; the container \
         {all_before} before, {} now",
        each(),
        container()
    );
    assert!(small && each() < 100_000, "{} bytes each", each());
    // `connections_for_maps` counts on 4 for each, and a few for the heaps.
    let maps = maps().saturating_sub(maps_before);
    println!("{:.3} memory maps each", maps as f64 / n as f64);
    assert!(maps <= 4 * n + 1000, "{maps} memory maps");

    // Each connection is that of another client. They register only now, so
    // that no lease ends while the others send.
    let lease = Duration::from_secs(90);
    srv.shared.state.set_lease(lease);
    let mut clients: Vec<(NfsClient, u64)> =
        conns.into_iter().map(|c| (NfsClient::over(c), 0)).collect();
    let mut round = |what: &str, each: fn(usize, &mut NfsClient, &mut u64)| {
        let (begin, part) = (Instant::now(), n.div_ceil(16));
        std::thread::scope(|s| {
            for (i, some) in clients.chunks_mut(part).enumerate() {
                s.spawn(move || {
                    for (k, (c, id)) in some.iter_mut().enumerate() {
                        each(i * part + k, c, id);
                    }
                });
            }
        });
        let took = begin.elapsed();
        println!("{what} on each connection: {took:?}");
        assert!(took < lease / 2, "{what} took {took:?}");
    };
    round("SETCLIENTID and its CONFIRM", |i, c, id| {
        *id = establish_client(c, format!("client {i}").as_bytes());
    });
    for _ in 0..2 {
        round("RENEW", |_, c, id| {
            let mut ops = Ops::new();
            ops.renew(*id);
            c.check_ok(b"renew", ops);
        });
    }
}

/// What 4 busy connections do alone, and beside many that do nothing. Compare
/// with another build by running both in turns.
#[test]
#[ignore = "prints numbers"]
fn busy_connections() {
    limit_heaps();
    let idle = threads_for(number("IDLE", 10_000));
    open_files_for(idle + 100);
    let (srv, ino) = serve();
    let (busy, rounds) = (number("BUSY", 4), number("ROUNDS", 5));
    let conns = heap::connect(&srv.addr, busy);
    // All connections together: so many calls.
    let run = |call: &[u8], calls: usize| {
        let begin = Instant::now();
        std::thread::scope(|s| {
            for c in &conns {
                let mut call = call.to_vec();
                s.spawn(move || {
                    let mut buf = Vec::new();
                    for _ in 0..calls / busy {
                        assert_eq!(heap::ask(c, &mut call, &mut buf), NFS4_OK);
                    }
                });
            }
        });
        begin.elapsed().as_secs_f64()
    };
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, ino);
    ops.getattr(&[1]);
    let calls = [
        ("WRITE of 2 GiB", write(&srv, ino), 2048),
        ("READ of 4 GiB", read(&srv, ino), 4096),
        ("80,000 GETATTR", heap::call(ops), 80_000),
    ];
    let measure = |beside: usize| {
        let mut all: [Vec<f64>; 3] = Default::default();
        for _ in 0..rounds {
            for ((_, call, n), times) in calls.iter().zip(&mut all) {
                times.push(run(call, *n));
            }
        }
        for ((what, ..), times) in calls.iter().zip(&mut all) {
            times.sort_by(f64::total_cmp);
            println!("{busy} busy and {beside} idle: {what} in {times:.2?} s");
        }
    };
    measure(0);
    if idle > 0 {
        let _idle = heap::connect(&srv.addr, idle);
        measure(idle);
    }
}
