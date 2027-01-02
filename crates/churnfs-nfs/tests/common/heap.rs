//! Counts the live heap of a test program, in which the server runs too, and
//! sends requests without a buffer for each connection.

#![allow(dead_code)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

use churnfs_nfs::nfs4::NFS4ERR_DELAY;
use churnfs_nfs::rpc;
use churnfs_nfs::xdr::Writer;

use crate::common::Ops;

struct Counting;

static NOW: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

// SAFETY: all work is done by `System`.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let now = NOW.fetch_add(l.size(), Relaxed) + l.size();
        MOST.fetch_max(now, Relaxed);
        System.alloc(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        NOW.fetch_sub(l.size(), Relaxed);
        System.dealloc(p, l)
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// Bytes allocated now.
pub fn live() -> usize {
    NOW.load(Relaxed)
}

/// The most that was allocated at a time since the last call.
pub fn most() -> usize {
    MOST.swap(live(), Relaxed)
}

/// Wait for a state that comes by itself, at most `limit`.
pub fn until(limit: Duration, mut done: impl FnMut() -> bool) -> bool {
    let begin = Instant::now();
    while !done() {
        if begin.elapsed() > limit {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    true
}

/// A COMPOUND of root with its record mark. [`send`] sets the xid.
pub fn call(ops: Ops) -> Vec<u8> {
    let mut w = Writer::new();
    for v in [0, 0, 2, rpc::NFS_PROGRAM, rpc::NFS_VERSION] {
        w.u32(v);
    }
    w.u32(rpc::PROC_COMPOUND);
    w.u32(1); // AUTH_SYS
    w.opaque(&[0; 20]);
    w.opaque_fixed(&[0; 8]); // no verifier
    w.string(b"heap");
    w.u32(0); // minor version
    w.raw(&ops.finish());
    rpc::frame_record(&w.into_bytes())
}

/// Send `call` as a new one.
pub fn send(mut to: &TcpStream, call: &mut [u8]) {
    static XID: AtomicU32 = AtomicU32::new(1);
    call[4..8].copy_from_slice(&XID.fetch_add(1, Relaxed).to_be_bytes());
    to.write_all(call).expect("send a request");
}

/// Read a reply into `buf`. Returns the status of the COMPOUND.
pub fn receive(mut from: &TcpStream, buf: &mut Vec<u8>) -> u32 {
    let mut mark = [0; 4];
    from.read_exact(&mut mark).expect("a reply");
    buf.resize((u32::from_be_bytes(mark) & 0x7fff_ffff) as usize, 0);
    from.read_exact(buf).expect("the rest of a reply");
    // Behind the header of the reply.
    u32::from_be_bytes(buf[24..28].try_into().unwrap())
}

/// Send `call` until the server does not ask for more time.
pub fn ask(c: &TcpStream, call: &mut [u8], buf: &mut Vec<u8>) -> u32 {
    loop {
        send(c, call);
        match receive(c, buf) {
            NFS4ERR_DELAY => std::thread::sleep(Duration::from_millis(20)),
            status => return status,
        }
    }
}

/// So many connections that the server serves.
pub fn connect(addr: &SocketAddr, n: usize) -> Vec<TcpStream> {
    let mut nothing = Ops::new();
    nothing.putrootfh();
    let (mut call, mut buf) = (call(nothing), Vec::new());
    let mut all: Vec<TcpStream> = Vec::with_capacity(n);
    while all.len() < n {
        // Several at a time, but not more than a listener keeps.
        let new = all.len();
        for _ in new..n.min(new + 50) {
            let c = TcpStream::connect(addr).expect("connect");
            c.set_read_timeout(Some(Duration::from_secs(300))).unwrap();
            all.push(c);
        }
        for c in &all[new..] {
            assert_eq!(ask(c, &mut call, &mut buf), 0);
        }
    }
    all
}
