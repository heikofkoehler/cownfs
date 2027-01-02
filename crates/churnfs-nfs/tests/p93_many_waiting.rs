//! P93: what replies that wait cost. A file of its own, since it counts the
//! threads and descriptors of the process.

#[path = "common/mod.rs"]
mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{FILE_SYNC4, NFS4_OK};
use churnfs_nfs::server::{raise_open_files, Shared};
use churnfs_object::keys::test_id;
use churnfs_object::{create_volume, FaultBucket, MemObjectStore};
use common::{NfsClient, Ops};

/// Descriptors and threads of this process.
fn used() -> (usize, usize) {
    let count = |dir: &str| std::fs::read_dir(dir).unwrap().count();
    #[cfg(target_os = "linux")]
    let threads = count("/proc/self/task");
    #[cfg(target_os = "macos")]
    let threads = {
        // SAFETY: plain data, and as large as the call is told.
        unsafe {
            let mut info: libc::proc_taskinfo = std::mem::zeroed();
            let size = size_of::<libc::proc_taskinfo>() as i32;
            let to = (&raw mut info).cast();
            let pid = libc::getpid();
            let got = libc::proc_pidinfo(pid, libc::PROC_PIDTASKINFO, 0, to, size);
            assert_eq!(got, size);
            info.pti_threadnum as usize
        }
    };
    (count("/dev/fd"), threads)
}

/// Each connection has its thread already. What waits adds no more than those
/// that settle it.
#[test]
fn waiting_costs_no_threads() {
    const EACH: usize = 8;
    // Both ends are in this process.
    let files = raise_open_files().unwrap_or(1 << 20) as usize;
    let connections = 2000.min(files.saturating_sub(300) / 2);
    let net = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    let (mut fs, sink) = create_volume(net.clone(), "r", test_id("v"), "n1", 1 << 18).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o666, 0, 0).unwrap();
    fs.commit().unwrap();
    sink.wait_gc();
    let uuid = fs.uuid();
    let srv = common::spawn_shared(Shared::new_volume(fs, sink), uuid);
    let mut clients: Vec<NfsClient> = Vec::new();
    while clients.len() < connections {
        // Several at a time, but not more than a listener keeps.
        let new = clients.len();
        for _ in new..connections.min(new + 50) {
            let c = NfsClient::connect(&srv.addr);
            c.set_reply_timeout(Duration::from_secs(60));
            clients.push(c);
        }
        clients[new..].iter_mut().for_each(|c| c.rpc_null());
    }
    let before = used();
    // The commits go on once all wait.
    net.set_down(true);
    let begin = Instant::now();
    let waiting = || srv.shared.connections.waiting();
    // Some clients at a time: 2,000 threads that want the lock of one
    // filesystem at once can keep a machine busy for minutes.
    for (group, some) in clients.chunks_mut(50).enumerate() {
        for (i, c) in some.iter_mut().enumerate() {
            for n in 0..EACH {
                let mut ops = Ops::new();
                ops.putfh(&uuid, ino);
                let at = ((group * 50 + i) * EACH + n) as u64;
                ops.write(at * 8, FILE_SYNC4, &at.to_be_bytes());
                c.send_raw(b"write", 0, ops.finish());
            }
        }
        while waiting() < (group * 50 + some.len()) * EACH {
            assert!(begin.elapsed() < Duration::from_secs(60), "{}", waiting());
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let after = used();
    println!("{connections} connections: {before:?}, {after:?} descriptors and threads");
    println!("all wait after {:?}", begin.elapsed());
    net.set_down(false);
    let begin = Instant::now();
    for c in &mut clients {
        for _ in 0..EACH {
            assert_eq!(c.receive_any().expect("closed").1, NFS4_OK);
        }
    }
    println!("all replies after {:?}", begin.elapsed());
    assert!(after.0 <= before.0 + 8, "{before:?} {after:?}");
    assert!(after.1 <= before.1 + 4, "{before:?} {after:?}");
}
