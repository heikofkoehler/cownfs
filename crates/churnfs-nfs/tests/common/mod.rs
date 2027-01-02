//! Shared userspace NFSv4 test client for the churnfs integration tests.
//!
//! Each test binary includes this module with:
//!
//! ```ignore
//! #[path = "common/mod.rs"]
//! mod common;
//! ```
//!
//! and then:
//!
//! ```ignore
//! let srv = common::spawn_server(4096);          // temp image + server on a free port
//! let mut c = common::NfsClient::connect(&srv.addr);
//! let mut ops = common::Ops::new();
//! ops.putfh(&srv.uuid, ROOT_INO);
//! ops.getattr(&[FATTR4_TYPE]);
//! let replies = c.check_ok(b"tag", ops);          // asserts every op returned NFS4_OK
//! ```
//!
//! The server under test is single-threaded (one connection at a time), so
//! each test uses exactly one `NfsClient` per spawned server.

#![allow(dead_code, unused_imports)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::mem::ManuallyDrop;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use churnfs_core::engine::Fs;
use churnfs_nfs::nfs4::{self, AttrMask, FileHandle};
use churnfs_nfs::rpc::{self, RecordReader};
use churnfs_nfs::server::Shared;
use churnfs_nfs::xdr::{Reader, Writer};

// -- test server -----------------------------------------------------------

static IMG_COUNTER: AtomicU64 = AtomicU64::new(0);

/// How long dropping a `TestServer` waits for its serving threads to stop
/// and for the filesystem to close.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// A formatted image served on a free localhost port.
///
/// Dropping it stops the serving threads and waits until the filesystem is
/// closed, so the image's exclusive-open lock is released and the test can
/// reopen the image right away. Drop clients before the server: a
/// connection that stays open delays shutdown (bounded by a timeout).
pub struct TestServer {
    pub addr: SocketAddr,
    pub uuid: [u8; 16],
    /// `ManuallyDrop` so `Drop` can hand it to `Shared::close`.
    pub shared: ManuallyDrop<Shared>,
    img: Option<PathBuf>,
    stop: Arc<AtomicBool>,
    /// One receiver per serving thread; each thread sends when it exits.
    done: Vec<mpsc::Receiver<()>>,
}

impl TestServer {
    /// Arm a deterministic fault point on the running server (T9/P7).
    /// The fault fires once on the next commit_async, then disarms.
    pub fn arm_fault(&self, point: churnfs_core::engine::FaultPoint) {
        self.shared
            .slot()
            .fs
            .write()
            .expect("fs lock")
            .set_fault_point(point);
    }

    /// Start serving `shared` on `listener` with the thread-per-connection
    /// server.
    fn concurrent(
        listener: TcpListener,
        uuid: [u8; 16],
        shared: Shared,
        img: Option<PathBuf>,
    ) -> TestServer {
        let addr = listener.local_addr().expect("listener local addr");
        let mut srv = TestServer {
            addr,
            uuid,
            shared: ManuallyDrop::new(shared),
            img,
            stop: Arc::new(AtomicBool::new(false)),
            done: Vec::new(),
        };
        let (shared, stop) = (Shared::clone(&srv.shared), Arc::clone(&srv.stop));
        srv.spawn(move || {
            let _ = churnfs_nfs::server::serve_concurrent_until(listener, shared, stop);
        });
        srv
    }

    /// Run `f` on a serving thread that signals when it exits.
    fn spawn(&mut self, f: impl FnOnce() + Send + 'static) {
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            f();
            let _ = tx.send(());
        });
        self.done.push(rx);
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let deadline = std::time::Instant::now() + SHUTDOWN_TIMEOUT;
        let mut stopped = true;
        for rx in &self.done {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            // Err(Disconnected) means the thread already exited (or panicked).
            if let Err(mpsc::RecvTimeoutError::Timeout) = rx.recv_timeout(left) {
                stopped = false;
            }
        }
        // SAFETY: `shared` is never used again after this point.
        let shared = unsafe { ManuallyDrop::take(&mut self.shared) };
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let closed = stopped && shared.close(left);
        if !closed && !std::thread::panicking() {
            eprintln!(
                "warning: test server on {} did not shut down within {SHUTDOWN_TIMEOUT:?}; \
                 its image stays open (is a client still connected?)",
                self.addr
            );
        }
        if let Some(img) = &self.img {
            let _ = std::fs::remove_file(img);
        }
    }
}

/// Format a fresh temp image with `blocks` blocks and return its path and
/// uuid. The image is closed on return.
fn fresh_image(blocks: u64) -> (PathBuf, [u8; 16]) {
    let n = IMG_COUNTER.fetch_add(1, Ordering::SeqCst);
    let img = std::env::temp_dir().join(format!("churnfs-it-{}-{n}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);
    let mut fs = format_image(&img, blocks);
    fs.commit().expect("commit fresh image");
    let uuid = close_image(fs, &img);
    (img, uuid)
}

/// Open an image for writing. A test that starts a program while another one
/// closes its image can keep that image locked for a moment: the new process
/// holds a copy of the open file until it runs the program. So wait a little.
pub fn open_image(img: &std::path::Path) -> Fs {
    when_unlocked(|| Fs::open(img)).expect("open test image")
}

/// Format an image, with the same patience: an image before it at the same path
/// can have left its lock for a moment.
pub fn format_image(img: &std::path::Path, blocks: u64) -> Fs {
    when_unlocked(|| Fs::format(img, blocks)).expect("format test image")
}

fn when_unlocked(
    mut open: impl FnMut() -> Result<Fs, churnfs_core::engine::FsError>,
) -> Result<Fs, churnfs_core::engine::FsError> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match open() {
            Err(churnfs_core::engine::FsError::Locked(_))
                if std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            fs => return fs,
        }
    }
}

/// Metrics port for a server on `port`, which came from [`free_port`].
pub fn metrics_port(port: u16) -> u16 {
    port + 1000
}

pub fn bind_free() -> TcpListener {
    // Another process may take the port first: try a few.
    (0..10)
        .find_map(|_| TcpListener::bind(("127.0.0.1", free_port())).ok())
        .expect("bind test listener")
}

/// Format a fresh image and serve it on a free port. The listener is bound
/// before the serving thread spawns, so `NfsClient::connect` cannot race the
/// bind. The image file is removed when the server is dropped.
pub fn spawn_server(blocks: u64) -> TestServer {
    spawn_server_with_referrals(blocks, std::path::Path::new("/dev/null"))
}

/// Spawn a server with a referral table loaded from `conf`.
/// If `conf` does not exist or is empty, referrals are disabled.
/// Serves one connection at a time, with a metrics endpoint on port+1000.
/// Note: Shared::new auto-starts the txg sync thread (FILE_SYNC4 needs it).
pub fn spawn_server_with_referrals(blocks: u64, conf: &std::path::Path) -> TestServer {
    let (img, uuid) = fresh_image(blocks);
    let table = churnfs_nfs::referrals::ReferralTable::load(conf).unwrap_or_default();

    let listener = bind_free();
    let addr = listener.local_addr().expect("listener local addr");
    // Metrics on port+1000.
    let metrics_addr = format!("127.0.0.1:{}", metrics_port(addr.port()));
    // Create Shared here so tests can arm faults / tweak config (T9, P9).
    let fs = open_image(&img);
    let shared = Shared::new(fs).with_referrals(table);
    let mut srv = TestServer {
        addr,
        uuid,
        shared: ManuallyDrop::new(shared),
        img: Some(img),
        stop: Arc::new(AtomicBool::new(false)),
        done: Vec::new(),
    };
    let (shared, stop) = (Shared::clone(&srv.shared), Arc::clone(&srv.stop));
    srv.spawn(move || {
        let _ = churnfs_nfs::server::serve_metrics_until(&metrics_addr, &shared, &stop);
    });
    let (shared, stop) = (Shared::clone(&srv.shared), Arc::clone(&srv.stop));
    srv.spawn(move || {
        let _ = churnfs_nfs::server::serve_listener_until(listener, &shared, &stop);
    });
    srv
}

/// Spawn a server on a free port that serves connections concurrently
/// (one thread per connection, shared filesystem and NFSv4 state).
/// The image file is removed when the server is dropped.
pub fn spawn_concurrent_server(blocks: u64) -> TestServer {
    spawn_concurrent_server_inner(blocks, false)
}

/// Same as spawn_concurrent_server but the server rejects mutating ops
/// with NFS4ERR_ROFS.
pub fn spawn_read_only_server(blocks: u64) -> TestServer {
    spawn_concurrent_server_inner(blocks, true)
}

fn spawn_concurrent_server_inner(blocks: u64, read_only: bool) -> TestServer {
    let (img, uuid) = fresh_image(blocks);
    // Create Shared here so tests can arm faults / tweak config (T9, P9).
    let shared = if read_only {
        let fs = Fs::open_read_only(&img).expect("open test image read-only");
        Shared::new_read_only(fs, Some(img.clone()))
    } else {
        Shared::new(open_image(&img))
    };
    TestServer::concurrent(bind_free(), uuid, shared, Some(img))
}

/// Same as spawn_concurrent_server, after `tune` has changed the settings
/// that must be in place before serving (e.g. limits).
pub fn spawn_tuned_server(blocks: u64, tune: impl FnOnce(&mut Shared)) -> TestServer {
    let (img, uuid) = fresh_image(blocks);
    let mut shared = Shared::new(open_image(&img));
    tune(&mut shared);
    TestServer::concurrent(bind_free(), uuid, shared, Some(img))
}

/// Serve an existing image file read-write on a free port. The image is
/// NOT removed on drop (caller owns it).
pub fn spawn_server_on(img: &std::path::Path) -> TestServer {
    let fs = open_image(img);
    let uuid = fs.uuid();
    TestServer::concurrent(bind_free(), uuid, Shared::new(fs), None)
}

/// Serve an already open filesystem (e.g. an object volume).
pub fn spawn_server_with(fs: Fs) -> TestServer {
    let uuid = fs.uuid();
    TestServer::concurrent(bind_free(), uuid, Shared::new(fs), None)
}

/// Serve `shared`, whose volume has this uuid.
pub fn spawn_shared(shared: Shared, uuid: [u8; 16]) -> TestServer {
    TestServer::concurrent(bind_free(), uuid, shared, None)
}

/// Serve an existing image file with per-UID quotas set.
/// Quotas are (uid, max_blocks) pairs.
pub fn spawn_server_with_quotas(img: &std::path::Path, quotas: &[(u32, u64)]) -> TestServer {
    let mut fs = open_image(img);
    let uuid = fs.uuid();
    for (uid, blocks) in quotas {
        fs.set_quota(*uid, *blocks).expect("set quota");
    }
    TestServer::concurrent(bind_free(), uuid, Shared::new(fs), None)
}

/// Serve an existing image file read-only on a free port. Takes no
/// exclusive-open lock, so the caller may hold or reopen the image while
/// it is served. The image is NOT removed on drop (caller owns it).
pub fn spawn_read_only_server_on(img: &std::path::Path) -> TestServer {
    let fs = Fs::open_read_only(img).expect("open test image read-only");
    let uuid = fs.uuid();
    let shared = Shared::new_read_only(fs, Some(img.to_path_buf()));
    TestServer::concurrent(bind_free(), uuid, shared, None)
}

/// Spawn a server with pNFS layouts enabled (ds_addr configured).
/// Returns the server and the DS address it was given.
pub fn spawn_layout_server(blocks: u64, ds_addr: &str) -> TestServer {
    let (img, uuid) = fresh_image(blocks);
    let fs = open_image(&img);
    let shared = Shared::new(fs).with_ds_addr(ds_addr.to_string());
    TestServer::concurrent(bind_free(), uuid, shared, Some(img))
}

// -- replies ---------------------------------------------------------------

/// One directory entry from READDIR.
#[derive(Debug)]
pub struct Dirent {
    pub cookie: u64,
    pub name: Vec<u8>,
    /// Decoded (attrnum, raw XDR value) pairs.
    pub attrs: Vec<(u32, Vec<u8>)>,
}

/// Typed per-op reply.
#[derive(Debug)]
pub enum Reply {
    Ok,
    Err(u32),
    Fh(FileHandle),
    /// Decoded (attrnum, raw XDR value) pairs.
    Attrs(Vec<(u32, Vec<u8>)>),
    Dir {
        entries: Vec<Dirent>,
        eof: bool,
    },
    Read {
        eof: bool,
        data: Vec<u8>,
    },
    Written {
        count: u32,
        committed: u32,
    },
    Open {
        stateid: [u8; 16],
    },
    Lock {
        stateid: [u8; 16],
    },
    /// LOCK4denied of LOCK or LOCKT: the conflicting lock (status NFS4ERR_DENIED).
    LockDenied {
        offset: u64,
        length: u64,
        locktype: u32,
        clientid: u64,
        owner: Vec<u8>,
    },
    ClientId(u64),
    /// SETCLIENTID: what the CONFIRM has to name.
    NewClient {
        id: u64,
        confirm: [u8; 8],
    },
    Session([u8; 16]),
    Layout {
        first_block_id: u64,
        nblocks: u64,
        ds_addr: String,
    },
    Access {
        supported: u32,
        granted: u32,
    },
    Secinfo(Vec<u32>),
    Link(Vec<u8>),
}

impl Reply {
    /// The op's NFS status, or NFS4_OK for a successful typed reply.
    pub fn status(&self) -> u32 {
        match self {
            Reply::Err(s) => *s,
            Reply::LockDenied { .. } => nfs4::NFS4ERR_DENIED,
            _ => nfs4::NFS4_OK,
        }
    }

    pub fn expect_ok(&self) -> &Reply {
        assert_eq!(self.status(), nfs4::NFS4_OK, "op failed: {self:?}");
        self
    }
}

// -- attribute helpers -----------------------------------------------------

fn find_attr(attrs: &[(u32, Vec<u8>)], attr: u32) -> &[u8] {
    attrs
        .iter()
        .find(|(a, _)| *a == attr)
        .map(|(_, v)| v.as_slice())
        .unwrap_or_else(|| panic!("attr {attr} not present in {attrs:?}"))
}

pub fn has_attr(attrs: &[(u32, Vec<u8>)], attr: u32) -> bool {
    attrs.iter().any(|(a, _)| *a == attr)
}

/// Raw XDR attr value bytes (framing included for opaque/string attrs).
pub fn attr_raw(attrs: &[(u32, Vec<u8>)], attr: u32) -> &[u8] {
    find_attr(attrs, attr)
}

/// Raw XDR u32 attr value.
pub fn attr_u32(attrs: &[(u32, Vec<u8>)], attr: u32) -> u32 {
    let b = find_attr(attrs, attr);
    assert_eq!(b.len(), 4, "attr {attr} is not a u32");
    u32::from_be_bytes(b.try_into().unwrap())
}

/// Raw XDR u64 attr value.
pub fn attr_u64(attrs: &[(u32, Vec<u8>)], attr: u32) -> u64 {
    let b = find_attr(attrs, attr);
    assert_eq!(b.len(), 8, "attr {attr} is not a u64");
    u64::from_be_bytes(b.try_into().unwrap())
}

/// XDR string attr value (length prefix stripped).
pub fn attr_string(attrs: &[(u32, Vec<u8>)], attr: u32) -> String {
    let b = find_attr(attrs, attr);
    let mut r = Reader::new(b);
    String::from_utf8(r.string().expect("attr string").to_vec()).expect("attr utf8")
}

/// nfstime4 attr value: (seconds, nanoseconds).
pub fn attr_time(attrs: &[(u32, Vec<u8>)], attr: u32) -> (i64, u32) {
    let b = find_attr(attrs, attr);
    assert_eq!(b.len(), 12, "attr {attr} is not an nfstime4");
    (
        i64::from_be_bytes(b[..8].try_into().unwrap()),
        u32::from_be_bytes(b[8..12].try_into().unwrap()),
    )
}

/// Encode a u32 fattr value.
pub fn av_u32(v: u32) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(v);
    w.into_bytes()
}

/// Encode a u64 fattr value.
pub fn av_u64(v: u64) -> Vec<u8> {
    let mut w = Writer::new();
    w.u64(v);
    w.into_bytes()
}

/// Encode an XDR-string fattr value.
pub fn av_string(s: &[u8]) -> Vec<u8> {
    let mut w = Writer::new();
    w.string(s);
    w.into_bytes()
}

/// Encode an nfstime4 fattr value (whole seconds).
pub fn av_time(secs: i64) -> Vec<u8> {
    let mut w = Writer::new();
    w.i64(secs);
    w.u32(0);
    w.into_bytes()
}

// -- op builder ------------------------------------------------------------

/// How many OPENs [`Ops`] has made for an owner of a client.
fn next_open(clientid: u64, owner: &[u8]) -> u32 {
    static OPENS: Mutex<BTreeMap<(u64, Vec<u8>), u32>> = Mutex::new(BTreeMap::new());
    let mut opens = OPENS.lock().unwrap();
    let n = opens.entry((clientid, owner.to_vec())).or_default();
    *n += 1;
    *n
}

/// Builds the op list of a COMPOUND. Method names mirror the NFSv4 ops;
/// argument order follows this server's (simplified) wire format.
pub struct Ops {
    w: Writer,
    n: u32,
}

impl Ops {
    pub fn new() -> Self {
        Ops {
            w: Writer::new(),
            n: 0,
        }
    }

    fn op(&mut self) {
        self.n += 1;
    }

    pub fn putfh(&mut self, uuid: &[u8; 16], ino: u64) {
        self.w.u32(nfs4::OP_PUTFH);
        FileHandle {
            fs_uuid: *uuid,
            inode: ino,
            gen: 0,
        }
        .encode(&mut self.w);
        self.op();
    }

    /// PUTFH with caller-supplied opaque bytes (e.g. a bad-magic handle).
    /// `fh` must already be the full `opaque<>` encoding.
    pub fn putfh_raw(&mut self, fh: &[u8]) {
        self.w.u32(nfs4::OP_PUTFH);
        self.w.raw(fh);
        self.op();
    }

    pub fn putrootfh(&mut self) {
        self.w.u32(nfs4::OP_PUTROOTFH);
        self.op();
    }

    pub fn getfh(&mut self) {
        self.w.u32(nfs4::OP_GETFH);
        self.op();
    }

    pub fn lookup(&mut self, name: &[u8]) {
        self.w.u32(nfs4::OP_LOOKUP);
        self.w.string(name);
        self.op();
    }

    pub fn lookupp(&mut self) {
        self.w.u32(nfs4::OP_LOOKUPP);
        self.op();
    }

    fn attr_mask(&mut self, attrs: &[u32]) {
        let mut words = vec![0u32; 2];
        for a in attrs {
            let wi = (*a / 32) as usize;
            if wi >= words.len() {
                words.resize(wi + 1, 0);
            }
            words[wi] |= 1 << (*a % 32);
        }
        AttrMask { words }.encode(&mut self.w);
    }

    pub fn getattr(&mut self, attrs: &[u32]) {
        self.w.u32(nfs4::OP_GETATTR);
        self.attr_mask(attrs);
        self.op();
    }

    pub fn readdir(&mut self, cookie: u64, maxcount: u32, attrs: &[u32]) {
        self.w.u32(nfs4::OP_READDIR);
        self.w.u64(cookie);
        self.w.raw(&[0u8; 8]); // cookieverf
        self.w.u32(0); // dircount (no hint)
        self.w.u32(maxcount);
        self.attr_mask(attrs);
        self.op();
    }

    pub fn read(&mut self, offset: u64, count: u32) {
        self.read_as(&[0; 16], offset, count);
    }

    /// READ with this state ID.
    pub fn read_as(&mut self, stateid: &[u8; 16], offset: u64, count: u32) {
        self.w.u32(nfs4::OP_READ);
        self.w.raw(stateid);
        self.w.u64(offset);
        self.w.u32(count);
        self.op();
    }

    pub fn readlink(&mut self) {
        self.w.u32(nfs4::OP_READLINK);
        self.op();
    }

    pub fn access(&mut self, bits: u32) {
        self.w.u32(nfs4::OP_ACCESS);
        self.w.u32(bits);
        self.op();
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open(
        &mut self,
        clientid: u64,
        owner: &[u8],
        flags: u32,
        opentype: u32,
        createmode: u32,
        createattrs: &[(u32, Vec<u8>)],
        claim: u32,
        filename: &[u8],
    ) {
        self.open_step(
            next_open(clientid, owner),
            clientid,
            owner,
            flags,
            opentype,
            createmode,
            createattrs,
            claim,
            filename,
        );
    }

    /// [`Self::open`] with the sequence number of the owner. There it is 1, 2,
    /// 3 and so on, which is right for an owner that makes no other steps.
    #[allow(clippy::too_many_arguments)]
    pub fn open_step(
        &mut self,
        seqid: u32,
        clientid: u64,
        owner: &[u8],
        flags: u32,
        opentype: u32,
        createmode: u32,
        createattrs: &[(u32, Vec<u8>)],
        claim: u32,
        filename: &[u8],
    ) {
        // RFC 7530 §16.16: seqid, share_access, share_deny, then
        // open_owner4 { clientid, owner }. `flags` packs share_access in
        // the low 2 bits and share_deny in bits[5:4].
        self.w.u32(nfs4::OP_OPEN);
        self.w.u32(seqid);
        self.w.u32(flags & 0x3); // share_access
        self.w.u32((flags >> 4) & 0x3); // share_deny
        self.w.u64(clientid);
        self.w.opaque(owner);
        self.w.u32(opentype);
        if opentype == nfs4::OPEN4_CREATE {
            self.w.u32(createmode);
            self.fattr(createattrs);
        }
        self.w.u32(claim);
        if claim == 0 {
            self.w.string(filename); // CLAIM_NULL
        } else if claim == 1 {
            self.w.u32(0); // CLAIM_PREVIOUS: open_delegation_type4 = OPEN_DELEGATE_NONE
        }
        self.op();
    }

    /// OPEN+CREATE (UNCHECKED4) with a mode attr; flags = share_access (low 2
    /// bits) | share_deny << 4, e.g. 3 = read+write access, no deny.
    pub fn open_create(&mut self, clientid: u64, owner: &[u8], flags: u32, name: &[u8], mode: u32) {
        self.open(
            clientid,
            owner,
            flags,
            nfs4::OPEN4_CREATE,
            nfs4::UNCHECKED4,
            &[(nfs4::FATTR4_MODE, av_u32(mode))],
            0,
            name,
        );
    }

    pub fn open_nocreate(&mut self, clientid: u64, owner: &[u8], flags: u32, name: &[u8]) {
        self.open(
            clientid,
            owner,
            flags,
            nfs4::OPEN4_NOCREATE,
            0,
            &[],
            0,
            name,
        );
    }

    /// OPEN with CLAIM_PREVIOUS (RFC 7530 §8.4 reclaim). The current FH must
    /// already be the file; no filename is sent.
    pub fn open_reclaim(&mut self, clientid: u64, owner: &[u8], flags: u32) {
        self.open(
            clientid,
            owner,
            flags,
            nfs4::OPEN4_NOCREATE,
            0,
            &[],
            1, // CLAIM_PREVIOUS
            b"",
        );
    }

    /// OPEN+CREATE with EXCLUSIVE4 mode and an 8-byte verifier (RFC 7530 §16.16).
    pub fn open_exclusive(
        &mut self,
        clientid: u64,
        owner: &[u8],
        flags: u32,
        name: &[u8],
        verifier: &[u8; 8],
    ) {
        self.w.u32(nfs4::OP_OPEN);
        self.w.u32(next_open(clientid, owner)); // seqid
        self.w.u32(flags & 0x3); // share_access
        self.w.u32((flags >> 4) & 0x3); // share_deny
        self.w.u64(clientid);
        self.w.opaque(owner);
        self.w.u32(nfs4::OPEN4_CREATE);
        self.w.u32(nfs4::EXCLUSIVE4);
        self.w.raw(verifier); // 8-byte verifier
        self.w.u32(0); // CLAIM_NULL
        self.w.string(name);
        self.op();
    }

    /// Encode an fattr4: bitmap words + values. Values MUST be written in
    /// ascending attribute-number order (RFC 7530 15.1.2), so the caller's
    /// pairs are sorted; callers may pass them in any order.
    fn fattr(&mut self, attrs: &[(u32, Vec<u8>)]) {
        let mut sorted: Vec<&(u32, Vec<u8>)> = attrs.iter().collect();
        sorted.sort_by_key(|(a, _)| *a);
        self.attr_mask(&sorted.iter().map(|(a, _)| *a).collect::<Vec<_>>());
        let mut av = Writer::new();
        for (_, v) in sorted {
            av.raw(v);
        }
        self.w.opaque(&av.into_bytes());
    }

    pub fn create_dir(&mut self, name: &[u8], mode: u32) {
        self.w.u32(nfs4::OP_CREATE);
        self.w.u32(nfs4::NF4DIR);
        self.w.string(name);
        self.fattr(&[(nfs4::FATTR4_MODE, av_u32(mode))]);
        self.op();
    }

    pub fn create_symlink(&mut self, name: &[u8], target: &[u8]) {
        self.create_symlink_attrs(name, target, &[]);
    }

    pub fn create_symlink_attrs(&mut self, name: &[u8], target: &[u8], attrs: &[(u32, Vec<u8>)]) {
        self.w.u32(nfs4::OP_CREATE);
        self.w.u32(nfs4::NF4LNK);
        self.w.string(target);
        self.w.string(name);
        self.fattr(attrs);
        self.op();
    }

    /// CREATE with a caller-chosen file type. `linkdata` is only written for
    /// NF4LNK (symlink target).
    pub fn create_raw(&mut self, ftype: u32, linkdata: Option<&[u8]>, name: &[u8]) {
        self.w.u32(nfs4::OP_CREATE);
        self.w.u32(ftype);
        if ftype == nfs4::NF4LNK {
            self.w.string(linkdata.unwrap_or(b""));
        }
        self.w.string(name);
        self.fattr(&[]);
        self.op();
    }

    /// CREATE (non-symlink) with caller-chosen createattrs.
    pub fn create_raw_attrs(&mut self, ftype: u32, name: &[u8], attrs: &[(u32, Vec<u8>)]) {
        self.w.u32(nfs4::OP_CREATE);
        self.w.u32(ftype);
        self.w.string(name);
        self.fattr(attrs);
        self.op();
    }

    pub fn remove(&mut self, name: &[u8]) {
        self.w.u32(nfs4::OP_REMOVE);
        self.w.string(name);
        self.op();
    }

    pub fn secinfo(&mut self, name: &[u8]) {
        self.w.u32(nfs4::OP_SECINFO);
        self.w.string(name);
        self.op();
    }

    /// NFSv4.1 EXCHANGE_ID (simplified: no state_protect arms).
    pub fn exchange_id(&mut self, verifier: &[u8; 8], owner: &[u8]) {
        self.w.u32(nfs4::OP_EXCHANGE_ID);
        self.w.opaque_fixed(verifier);
        self.w.opaque(owner);
        self.w.u32(0); // flags
        self.w.u32(0); // state_protect: SP4_NONE
        self.op();
    }

    /// NFSv4.1 CREATE_SESSION (simplified channel attrs).
    pub fn create_session(&mut self, clientid: u64, sequence: u32, max_slots: u32) {
        self.w.u32(nfs4::OP_CREATE_SESSION);
        self.w.u64(clientid);
        self.w.u32(sequence);
        self.w.u32(0); // flags
                       // fore_chan_attrs
        self.w.u32(0); // headerpadsize
        self.w.u32(1024 * 1024); // maxreq_sz
        self.w.u32(1024 * 1024); // maxresp_sz
        self.w.u32(64 * 1024); // maxresp_cached
        self.w.u32(16); // maxops
        self.w.u32(max_slots); // maxreqs
                               // back_chan_attrs (same shape, ignored)
        for _ in 0..6 {
            self.w.u32(0);
        }
        self.w.u32(0); // cb_program
        self.op();
    }

    /// NFSv4.1 SEQUENCE. Must be the first op in the compound.
    pub fn sequence(
        &mut self,
        sessionid: &[u8; 16],
        sequenceid: u32,
        slotid: u32,
        cachethis: bool,
    ) {
        self.w.u32(nfs4::OP_SEQUENCE);
        self.w.opaque_fixed(sessionid);
        self.w.u32(sequenceid);
        self.w.u32(slotid);
        self.w.u32(0); // highest_slotid
        self.w.u32(cachethis as u32);
        self.op();
    }

    pub fn destroy_session(&mut self, sessionid: &[u8; 16]) {
        self.w.u32(nfs4::OP_DESTROY_SESSION);
        self.w.opaque_fixed(sessionid);
        self.op();
    }

    /// pNFS LAYOUTGET for [offset, offset+length).
    pub fn layoutget(&mut self, offset: u64, length: u64) {
        self.w.u32(nfs4::OP_LAYOUTGET);
        self.w.u32(nfs4::LAYOUT4_NFSV4_1_FILES);
        self.w.u32(2); // iomode RW
        self.w.u64(offset);
        self.w.u64(length);
        self.w.u64(length); // minlength
        self.w.opaque_fixed(&[0u8; 16]); // stateid (unused in v1)
        self.w.u32(65536); // maxcount
        self.op();
    }

    /// pNFS LAYOUTCOMMIT with (block_id, checksum) pairs in offset order.
    pub fn layoutcommit(
        &mut self,
        offset: u64,
        length: u64,
        blocks: &[(u64, u64)],
        new_size: Option<u64>,
    ) {
        self.w.u32(nfs4::OP_LAYOUTCOMMIT);
        self.w.u64(offset);
        self.w.u64(length);
        self.w.u32(0); // reclaim = false
        self.w.opaque_fixed(&[0u8; 16]); // stateid
        match new_size {
            Some(sz) => {
                self.w.u32(1);
                self.w.u64(sz);
            }
            None => self.w.u32(0),
        }
        // layoutupdate: layouttype + opaque body.
        self.w.u32(nfs4::LAYOUT4_NFSV4_1_FILES);
        let mut body = churnfs_nfs::xdr::Writer::new();
        body.u32(blocks.len() as u32);
        for (bid, sum) in blocks {
            body.u64(*bid);
            body.u64(*sum);
        }
        self.w.opaque(&body.into_bytes());
        self.op();
    }

    pub fn layoutreturn(&mut self, offset: u64, length: u64) {
        self.w.u32(nfs4::OP_LAYOUTRETURN);
        self.w.u32(0); // reclaim = false
        self.w.u32(nfs4::LAYOUT4_NFSV4_1_FILES);
        self.w.u32(2); // iomode RW
        self.w.u64(offset);
        self.w.u64(length);
        self.op();
    }

    pub fn rename(&mut self, old: &[u8], new: &[u8]) {
        self.w.u32(nfs4::OP_RENAME);
        self.w.string(old);
        self.w.string(new);
        self.op();
    }

    pub fn link(&mut self, name: &[u8]) {
        self.w.u32(nfs4::OP_LINK);
        self.w.string(name);
        self.op();
    }

    pub fn savefh(&mut self) {
        self.w.u32(nfs4::OP_SAVEFH);
        self.op();
    }

    pub fn restorefh(&mut self) {
        self.w.u32(nfs4::OP_RESTOREFH);
        self.op();
    }

    pub fn setattr(&mut self, attrs: &[(u32, Vec<u8>)]) {
        self.setattr_as(&[0; 16], attrs);
    }

    /// SETATTR with this state ID.
    pub fn setattr_as(&mut self, stateid: &[u8; 16], attrs: &[(u32, Vec<u8>)]) {
        self.w.u32(nfs4::OP_SETATTR);
        self.w.raw(stateid);
        self.fattr(attrs);
        self.op();
    }

    pub fn write(&mut self, offset: u64, stable: u32, data: &[u8]) {
        self.write_as(&[0; 16], offset, stable, data);
    }

    /// WRITE with this state ID.
    pub fn write_as(&mut self, stateid: &[u8; 16], offset: u64, stable: u32, data: &[u8]) {
        self.w.u32(nfs4::OP_WRITE);
        self.w.raw(stateid);
        self.w.u64(offset);
        self.w.u32(stable);
        self.w.opaque(data);
        self.op();
    }

    pub fn commit(&mut self) {
        self.w.u32(nfs4::OP_COMMIT);
        self.w.u64(0);
        self.w.u32(0);
        self.op();
    }

    pub fn setclientid(&mut self, verifier: &[u8; 8], name: &[u8]) {
        self.w.u32(nfs4::OP_SETCLIENTID);
        self.w.opaque_fixed(verifier);
        self.w.opaque(name);
        self.w.u32(0); // callback prog
        self.w.string(b"tcp");
        self.w.string(b"127.0.0.1");
        self.w.u32(0); // callback_ident
        self.op();
    }

    pub fn confirm(&mut self, clientid: u64, verifier: &[u8; 8]) {
        self.w.u32(nfs4::OP_SETCLIENTID_CONFIRM);
        self.w.u64(clientid);
        self.w.opaque_fixed(verifier);
        self.op();
    }

    pub fn close(&mut self, seqid: u32, stateid: &[u8; 16]) {
        self.w.u32(nfs4::OP_CLOSE);
        self.w.u32(seqid);
        self.w.raw(stateid);
        self.op();
    }

    pub fn open_downgrade(
        &mut self,
        stateid: &[u8; 16],
        seqid: u32,
        share_access: u32,
        share_deny: u32,
    ) {
        self.w.u32(nfs4::OP_OPEN_DOWNGRADE);
        self.w.raw(stateid);
        self.w.u32(seqid);
        self.w.u32(share_access);
        self.w.u32(share_deny);
        self.op();
    }

    /// LOCK with a new lock owner (lock_owner4 form): a step of the open owner
    /// with the number `open_seqid`.
    #[allow(clippy::too_many_arguments)]
    pub fn lock_new(
        &mut self,
        open_seqid: u32,
        clientid: u64,
        locktype: u32,
        offset: u64,
        length: u64,
        open_stateid: &[u8; 16],
        owner: &[u8],
    ) {
        self.lock_new_reclaim(
            open_seqid,
            clientid,
            locktype,
            offset,
            length,
            open_stateid,
            owner,
            false,
        );
    }

    /// The first LOCK or LOCKU with the lock `stateid` of an owner that began with
    /// [`Self::lock_new`].
    pub fn lock_more(&mut self, locktype: u32, offset: u64, length: u64, stateid: &[u8; 16]) {
        self.lock_owned(1, locktype, offset, length, stateid, false);
    }

    /// LOCK of an owner that holds the lock `stateid` already: a step of this
    /// owner with the number `seqid`.
    pub fn lock_owned(
        &mut self,
        seqid: u32,
        locktype: u32,
        offset: u64,
        length: u64,
        stateid: &[u8; 16],
        reclaim: bool,
    ) {
        self.w.u32(nfs4::OP_LOCK);
        self.w.u32(locktype);
        self.w.bool(reclaim);
        self.w.u64(offset);
        self.w.u64(length);
        self.w.bool(false); // new lock owner
        self.w.raw(stateid);
        self.w.u32(seqid);
        self.op();
    }

    /// New-lock-owner LOCK with an explicit reclaim flag (RFC 7530 §8.4).
    #[allow(clippy::too_many_arguments)]
    pub fn lock_new_reclaim(
        &mut self,
        open_seqid: u32,
        clientid: u64,
        locktype: u32,
        offset: u64,
        length: u64,
        open_stateid: &[u8; 16],
        owner: &[u8],
        reclaim: bool,
    ) {
        self.w.u32(nfs4::OP_LOCK);
        self.w.u32(locktype);
        self.w.bool(reclaim);
        self.w.u64(offset);
        self.w.u64(length);
        self.w.bool(true); // new lock owner
        self.w.u32(open_seqid);
        self.w.raw(open_stateid);
        self.w.u32(0); // lock seqid
        self.w.u64(clientid); // lock_owner clientid
        self.w.opaque(owner);
        self.op();
    }

    pub fn locku(
        &mut self,
        locktype: u32,
        seqid: u32,
        stateid: &[u8; 16],
        offset: u64,
        length: u64,
    ) {
        self.w.u32(nfs4::OP_LOCKU);
        self.w.u32(locktype);
        self.w.u32(seqid);
        self.w.raw(stateid);
        self.w.u64(offset);
        self.w.u64(length);
        self.op();
    }

    pub fn lockt(&mut self, locktype: u32, offset: u64, length: u64, clientid: u64, owner: &[u8]) {
        self.w.u32(nfs4::OP_LOCKT);
        self.w.u32(locktype);
        self.w.u64(offset);
        self.w.u64(length);
        self.w.u64(clientid);
        self.w.opaque(owner);
        self.op();
    }

    pub fn release_lockowner(&mut self, clientid: u64, owner: &[u8]) {
        self.w.u32(nfs4::OP_RELEASE_LOCKOWNER);
        self.w.u64(clientid);
        self.w.opaque(owner);
        self.op();
    }

    pub fn renew(&mut self, clientid: u64) {
        self.w.u32(nfs4::OP_RENEW);
        self.w.u64(clientid);
        self.op();
    }

    /// An op number the server does not implement (no body).
    pub fn bogus_op(&mut self, opnum: u32) {
        self.w.u32(opnum);
        self.op();
    }

    /// Op count + encoded ops (the COMPOUND body after tag/minorversion).
    pub fn finish(self) -> Vec<u8> {
        let mut out = Writer::new();
        out.u32(self.n);
        out.raw(&self.w.into_bytes());
        out.into_bytes()
    }
}

// -- client ----------------------------------------------------------------

/// Minimal blocking NFSv4 client over one TCP connection.
pub struct NfsClient {
    stream: TcpStream,
    rr: RecordReader,
    xid: u32,
    /// AUTH_SYS uid, gid and supplementary groups; None sends AUTH_NONE.
    cred: Option<(u32, u32, Vec<u32>)>,
    /// Every change_info4 of the last compound, in order.
    pub changes: Vec<ChangeInfo>,
    /// The verifier in the last reply to a WRITE or COMMIT.
    pub verifier: [u8; 8],
}

/// A change_info4: the directory's change value before and after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeInfo {
    pub atomic: bool,
    pub before: u64,
    pub after: u64,
}

impl ChangeInfo {
    fn read(r: &mut Reader) -> Self {
        ChangeInfo {
            atomic: r.bool().expect("atomic"),
            before: r.u64().expect("before"),
            after: r.u64().expect("after"),
        }
    }
}

/// Where the xids of the next connection start. Each has its own: the same
/// request with the same xid would be a repeated one.
static NEXT_XID: AtomicU32 = AtomicU32::new(0x4000);

impl NfsClient {
    pub fn connect(addr: &SocketAddr) -> Self {
        Self::try_connect(addr).expect("connect to test server")
    }

    /// An error if nobody listens there.
    pub fn try_connect(addr: &SocketAddr) -> std::io::Result<Self> {
        let stream = TcpStream::connect(addr)?;
        stream
            .set_read_timeout(Some(Duration::from_secs(15)))
            .expect("set read timeout");
        Ok(Self::over(stream))
    }

    /// Go on with a connection on which no reply is under way.
    pub fn over(stream: TcpStream) -> Self {
        NfsClient {
            stream,
            rr: RecordReader::new(),
            xid: NEXT_XID.fetch_add(1 << 16, Ordering::Relaxed),
            cred: Some((0, 0, vec![])),
            changes: Vec::new(),
            verifier: [0; 8],
        }
    }

    /// Send the following calls as this user (the default is root).
    pub fn set_cred(&mut self, uid: u32, gid: u32, groups: &[u32]) {
        self.cred = Some((uid, gid, groups.to_vec()));
    }

    /// Send the following calls with AUTH_NONE.
    pub fn set_auth_none(&mut self) {
        self.cred = None;
    }

    fn write_cred(&self, w: &mut Writer) {
        let mut body = Writer::new();
        if let Some((uid, gid, groups)) = &self.cred {
            body.u32(0); // stamp
            body.string(b"test");
            body.u32(*uid);
            body.u32(*gid);
            body.u32(groups.len() as u32);
            for g in groups {
                body.u32(*g);
            }
        }
        w.u32(self.cred.is_some() as u32); // AUTH_SYS = 1, AUTH_NONE = 0
        w.opaque(&body.into_bytes());
    }

    /// Send a COMPOUND with an explicit RPC xid (R5: for retransmit tests).
    /// Returns the overall status plus one reply per executed op.
    /// Does NOT advance the client's xid counter.
    pub fn call_with_xid(&mut self, tag: &[u8], ops: Vec<u8>, xid: u32) -> (u32, Vec<Reply>) {
        let mut w = Writer::new();
        w.u32(xid);
        w.u32(0); // CALL
        w.u32(2); // RPC version
        w.u32(rpc::NFS_PROGRAM);
        w.u32(rpc::NFS_VERSION);
        w.u32(rpc::PROC_COMPOUND);
        self.write_cred(&mut w);
        // AUTH_NONE verifier.
        w.u32(0);
        w.u32(0);
        w.string(tag);
        w.u32(0); // minorversion
        w.raw(&ops);
        self.stream
            .write_all(&rpc::frame_record(&w.into_bytes()))
            .expect("write compound");
        let record = self.read_record();
        self.changes.clear();
        Self::decode(&record, xid, &mut self.changes, &mut self.verifier)
    }

    /// Send a COMPOUND with an explicit minor version. Returns the overall
    /// status plus one reply per executed op.
    pub fn call_raw(&mut self, tag: &[u8], minor: u32, ops: Vec<u8>) -> (u32, Vec<Reply>) {
        self.send_raw(tag, minor, ops);
        self.receive().expect("server closed connection mid-reply")
    }

    /// Like `call`, or `None` if the server closes the connection instead.
    pub fn try_call(&mut self, tag: &[u8], ops: Ops) -> Option<(u32, Vec<Reply>)> {
        // It may have closed it before this request.
        self.try_send(tag, 0, ops.finish(), self.xid + 1).ok()?;
        self.receive()
    }

    /// Send a COMPOUND without waiting for the reply.
    pub fn send_raw(&mut self, tag: &[u8], minor: u32, ops: Vec<u8>) {
        self.send(tag, minor, ops);
    }

    /// The same. Returns the xid, for [`Self::receive_any`].
    pub fn send(&mut self, tag: &[u8], minor: u32, ops: Vec<u8>) -> u32 {
        self.send_with_xid(tag, minor, ops, self.xid + 1);
        self.xid
    }

    /// The same with this xid, to repeat a request of another connection.
    pub fn send_with_xid(&mut self, tag: &[u8], minor: u32, ops: Vec<u8>, xid: u32) {
        self.try_send(tag, minor, ops, xid).expect("write compound");
    }

    fn try_send(&mut self, tag: &[u8], minor: u32, ops: Vec<u8>, xid: u32) -> std::io::Result<()> {
        self.xid = xid;
        let mut w = Writer::new();
        w.u32(xid);
        w.u32(0); // CALL
        w.u32(2); // RPC version
        w.u32(rpc::NFS_PROGRAM);
        w.u32(rpc::NFS_VERSION);
        w.u32(rpc::PROC_COMPOUND);
        self.write_cred(&mut w);
        // AUTH_NONE verifier.
        w.u32(0);
        w.u32(0);
        w.string(tag);
        w.u32(minor);
        w.raw(&ops);
        self.stream.write_all(&rpc::frame_record(&w.into_bytes()))
    }

    /// The reply to the last `send_raw`; `None` if the server closed the
    /// connection.
    pub fn receive(&mut self) -> Option<(u32, Vec<Reply>)> {
        let record = self.try_read_record()?;
        self.changes.clear();
        Some(Self::decode(
            &record,
            self.xid,
            &mut self.changes,
            &mut self.verifier,
        ))
    }

    /// The next reply, whatever it answers, with its xid.
    pub fn receive_any(&mut self) -> Option<(u32, u32, Vec<Reply>)> {
        let record = self.try_read_record()?;
        self.changes.clear();
        let xid = Reader::new(&record).u32().expect("xid");
        let (status, replies) = Self::decode(&record, xid, &mut self.changes, &mut self.verifier);
        Some((xid, status, replies))
    }

    pub fn set_reply_timeout(&self, limit: Duration) {
        self.stream
            .set_read_timeout(Some(limit))
            .expect("set read timeout");
    }

    /// Read one full RPC record, tolerating TCP fragmentation.
    fn read_record(&mut self) -> Vec<u8> {
        self.try_read_record()
            .expect("server closed connection mid-reply")
    }

    fn try_read_record(&mut self) -> Option<Vec<u8>> {
        let mut buf = [0u8; 256 * 1024];
        loop {
            // Several replies may have come at once.
            if let Some(record) = self.rr.next_record().expect("record decode") {
                return Some(record);
            }
            let n = match self.stream.read(&mut buf) {
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => 0,
                n => n.expect("read rpc reply"),
            };
            if n == 0 {
                return None;
            }
            self.rr.feed(&buf[..n]);
        }
    }

    /// Send a COMPOUND (minorversion 0). Returns overall status + replies.
    pub fn call(&mut self, tag: &[u8], ops: Ops) -> (u32, Vec<Reply>) {
        self.call_raw(tag, 0, ops.finish())
    }

    /// Like `call`, but asserts the overall status and every op is NFS4_OK.
    pub fn check_ok(&mut self, tag: &[u8], ops: Ops) -> Vec<Reply> {
        let (overall, res) = self.call(tag, ops);
        assert_eq!(
            overall,
            nfs4::NFS4_OK,
            "compound {} failed: {res:?}",
            String::from_utf8_lossy(tag)
        );
        for r in &res {
            r.expect_ok();
        }
        res
    }

    /// RPC NULL probe: the server must answer with a well-formed SUCCESS.
    pub fn rpc_null(&mut self) {
        self.xid += 1;
        let xid = self.xid;
        let mut w = Writer::new();
        w.u32(xid);
        w.u32(0);
        w.u32(2);
        w.u32(rpc::NFS_PROGRAM);
        w.u32(rpc::NFS_VERSION);
        w.u32(rpc::PROC_NULL);
        w.u32(0); // AUTH_NONE
        w.u32(0);
        w.u32(0); // verifier
        w.u32(0);
        self.stream
            .write_all(&rpc::frame_record(&w.into_bytes()))
            .expect("write null");
        let record = self.read_record();
        let mut r = Reader::new(&record);
        assert_eq!(r.u32().expect("xid"), xid);
        assert_eq!(r.u32().expect("reply"), 1);
        assert_eq!(r.u32().expect("accepted"), 0);
        assert_eq!(r.u32().expect("verifier flavor"), 0);
        let _ = r.opaque().expect("verifier body");
        assert_eq!(r.u32().expect("accept_stat"), 0);
    }

    fn decode(
        record: &[u8],
        xid: u32,
        changes: &mut Vec<ChangeInfo>,
        verifier: &mut [u8; 8],
    ) -> (u32, Vec<Reply>) {
        let mut r = Reader::new(record);
        assert_eq!(r.u32().expect("xid"), xid);
        assert_eq!(r.u32().expect("REPLY"), 1);
        assert_eq!(r.u32().expect("MSG_ACCEPTED"), 0);
        assert_eq!(r.u32().expect("verifier flavor"), 0);
        let _ = r.opaque().expect("verifier body");
        assert_eq!(r.u32().expect("SUCCESS"), 0);
        let overall = r.u32().expect("overall status");
        let _ = r.string().expect("tag");
        let n = r.u32().expect("op count") as usize;
        // Never pre-allocate from a wire count: a corrupt length must not
        // turn into a multi-gigabyte allocation.
        let mut out = Vec::new();
        for _ in 0..n {
            let opnum = r.u32().expect("opnum");
            let status = r.u32().expect("status");
            let locks = [nfs4::OP_LOCK, nfs4::OP_LOCKT].contains(&opnum);
            if locks && status == nfs4::NFS4ERR_DENIED {
                out.push(Reply::LockDenied {
                    offset: r.u64().expect("denied offset"),
                    length: r.u64().expect("denied length"),
                    locktype: r.u32().expect("denied locktype"),
                    clientid: r.u64().expect("denied clientid"),
                    owner: r.opaque().expect("denied owner").to_vec(),
                });
                continue;
            }
            if opnum == nfs4::OP_SETCLIENTID && status == nfs4::NFS4ERR_CLID_INUSE {
                // clientaddr4 of the other client.
                assert_eq!(r.string().expect("netid"), b"tcp");
                r.string().expect("address");
            }
            if status != nfs4::NFS4_OK {
                out.push(Reply::Err(status));
                continue;
            }
            out.push(match opnum {
                nfs4::OP_GETFH => Reply::Fh(FileHandle::decode(&mut r).expect("fh")),
                nfs4::OP_GETATTR => Reply::Attrs(nfs4::parse_fattr(&mut r).expect("getattr attrs")),
                nfs4::OP_READDIR => {
                    let _ = r.u64().expect("cookieverf");
                    let mut entries = Vec::new();
                    while r.bool().expect("value_follows") {
                        let cookie = r.u64().expect("cookie");
                        let name = r.opaque().expect("name").to_vec();
                        let attrs = nfs4::parse_fattr(&mut r).expect("entry attrs");
                        entries.push(Dirent {
                            cookie,
                            name,
                            attrs,
                        });
                    }
                    let eof = r.bool().expect("eof");
                    Reply::Dir { entries, eof }
                }
                nfs4::OP_READ => {
                    let eof = r.bool().expect("eof");
                    let data = r.opaque().expect("data").to_vec();
                    Reply::Read { eof, data }
                }
                nfs4::OP_READLINK => Reply::Link(r.opaque().expect("target").to_vec()),
                nfs4::OP_WRITE => {
                    let count = r.u32().expect("count");
                    let committed = r.u32().expect("committed");
                    verifier.copy_from_slice(r.opaque_fixed(8).expect("verifier"));
                    Reply::Written { count, committed }
                }
                nfs4::OP_COMMIT => {
                    // RFC 7530 §16.8.2: COMMIT4resok { verifier4 commit_verifier; }
                    verifier.copy_from_slice(r.opaque_fixed(8).expect("commit verifier"));
                    Reply::Ok
                }
                nfs4::OP_ACCESS => {
                    let supported = r.u32().expect("supported");
                    let granted = r.u32().expect("granted");
                    Reply::Access { supported, granted }
                }
                nfs4::OP_OPEN => {
                    let sid = r.opaque_fixed(16).expect("stateid");
                    let mut stateid = [0u8; 16];
                    stateid.copy_from_slice(sid);
                    // OPEN4resok: change_info4(bool + u64 + u64), rflags,
                    // attrset bitmap, delegation type.
                    changes.push(ChangeInfo::read(&mut r));
                    let _ = r.u32().expect("rflags");
                    let nattr = r.u32().expect("attrset len") as usize;
                    for _ in 0..nattr {
                        let _ = r.u32().expect("attrset word");
                    }
                    let _ = r.u32().expect("delegation");
                    Reply::Open { stateid }
                }
                nfs4::OP_LOCK | nfs4::OP_LOCKU => {
                    let sid = r.opaque_fixed(16).expect("stateid");
                    let mut stateid = [0u8; 16];
                    stateid.copy_from_slice(sid);
                    Reply::Lock { stateid }
                }
                nfs4::OP_OPEN_DOWNGRADE => {
                    let sid = r.opaque_fixed(16).expect("stateid");
                    let mut stateid = [0u8; 16];
                    stateid.copy_from_slice(sid);
                    Reply::Open { stateid }
                }
                nfs4::OP_SETCLIENTID => {
                    let id = r.u64().expect("clientid");
                    let confirm = r.opaque_fixed(8).expect("verifier");
                    let confirm = confirm.try_into().unwrap();
                    Reply::NewClient { id, confirm }
                }
                nfs4::OP_EXCHANGE_ID => {
                    let clientid = r.u64().expect("clientid");
                    // Skip sequenceid, flags, server_owner, server_scope.
                    let _ = r.u32().expect("seq");
                    let _ = r.u32().expect("flags");
                    let _ = r.opaque_fixed(8).expect("server verifier");
                    let _ = r.opaque().expect("server owner");
                    let _ = r.opaque().expect("server scope");
                    Reply::ClientId(clientid)
                }
                nfs4::OP_CREATE_SESSION => {
                    let sid = r.opaque_fixed(16).expect("sessionid");
                    let mut sessionid = [0u8; 16];
                    sessionid.copy_from_slice(sid);
                    Reply::Session(sessionid)
                }
                nfs4::OP_SEQUENCE => {
                    let _ = r.opaque_fixed(16).expect("sessionid");
                    let _ = r.u32().expect("sequenceid");
                    let _ = r.u32().expect("slotid");
                    let _ = r.u32().expect("highest");
                    let _ = r.u32().expect("target highest");
                    let _ = r.u32().expect("flags");
                    Reply::Ok
                }
                nfs4::OP_LAYOUTGET => {
                    let _roc = r.u32().expect("return_on_close");
                    let _ = r.opaque_fixed(16).expect("stateid");
                    let n = r.u32().expect("layout count");
                    assert_eq!(n, 1, "v1 returns one layout");
                    let lt = r.u32().expect("layouttype");
                    assert_eq!(lt, nfs4::LAYOUT4_NFSV4_1_FILES);
                    let _ = r.u64().expect("offset");
                    let _ = r.u64().expect("length");
                    let _ = r.u32().expect("iomode");
                    let body = r.opaque().expect("body").to_vec();
                    let mut br = Reader::new(&body);
                    let _ = br.opaque_fixed(16).expect("deviceid");
                    let _ = br.u32().expect("util");
                    let _ = br.u32().expect("stripe index");
                    let _ = br.u64().expect("pattern offset");
                    let _ = br.u32().expect("stripe indices");
                    let nblocks = br.u32().expect("nblocks") as u64;
                    let first = br.u64().expect("first block id");
                    let ds_bytes = r.opaque().expect("ds_addr");
                    let ds_addr = String::from_utf8_lossy(ds_bytes).into_owned();
                    Reply::Layout {
                        first_block_id: first,
                        nblocks,
                        ds_addr,
                    }
                }
                nfs4::OP_LAYOUTCOMMIT => Reply::Ok,
                nfs4::OP_LAYOUTRETURN => Reply::Ok,
                nfs4::OP_CREATE => {
                    // change_info4: atomic + before + after + attrset.
                    changes.push(ChangeInfo::read(&mut r));
                    let nattr = r.u32().expect("attrset len") as usize;
                    for _ in 0..nattr {
                        let _ = r.u32().expect("attrset word");
                    }
                    Reply::Ok
                }
                // SETATTR4res: attrsset bitmap4.
                nfs4::OP_SETATTR => {
                    let n = r.u32().expect("attrsset len") as usize;
                    for _ in 0..n {
                        let _ = r.u32().expect("attrsset word");
                    }
                    Reply::Ok
                }
                nfs4::OP_SECINFO => {
                    let n = r.u32().expect("secinfo count") as usize;
                    let mut flavors = Vec::with_capacity(n);
                    for _ in 0..n {
                        let flavor = r.u32().expect("flavor");
                        // secinfo4 is a discriminated union (RFC 7530 §16.31.3):
                        // only RPCSEC_GSS (6) carries flavor_info; AUTH_SYS (1)
                        // and AUTH_NONE (0) take the void arm.
                        if flavor == 6 {
                            let _ = r.opaque().expect("gss flavor_info");
                        }
                        flavors.push(flavor);
                    }
                    Reply::Secinfo(flavors)
                }
                // RENAME4resok: two change_info4 (bool + u64 + u64 each).
                nfs4::OP_RENAME => {
                    for _ in 0..2 {
                        changes.push(ChangeInfo::read(&mut r));
                    }
                    Reply::Ok
                }
                // REMOVE4resok: one change_info4.
                nfs4::OP_REMOVE => {
                    changes.push(ChangeInfo::read(&mut r));
                    Reply::Ok
                }
                // LINK4resok: one change_info4.
                nfs4::OP_LINK => {
                    changes.push(ChangeInfo::read(&mut r));
                    Reply::Ok
                }
                _ => Reply::Ok,
            });
        }
        (overall, out)
    }

    // -- convenience flows -------------------------------------------------

    /// PUTFH(dir) + LOOKUP(name) + GETFH. Ok(handle) or the LOOKUP status.
    pub fn lookup_fh(
        &mut self,
        uuid: &[u8; 16],
        dir_ino: u64,
        name: &[u8],
    ) -> Result<FileHandle, u32> {
        let mut ops = Ops::new();
        ops.putfh(uuid, dir_ino);
        ops.lookup(name);
        ops.getfh();
        let (_, res) = self.call(b"lookup_fh", ops);
        match res.as_slice() {
            [_, _, Reply::Fh(fh)] => Ok(fh.clone()),
            [_, Reply::Err(st)] => Err(*st),
            [Reply::Err(st), ..] => Err(*st),
            _ => panic!("unexpected lookup_fh reply: {res:?}"),
        }
    }

    /// PUTFH(ino) + GETATTR. Ok(attrs) or the GETATTR status.
    pub fn getattr(
        &mut self,
        uuid: &[u8; 16],
        ino: u64,
        attrs: &[u32],
    ) -> Result<Vec<(u32, Vec<u8>)>, u32> {
        let mut ops = Ops::new();
        ops.putfh(uuid, ino);
        ops.getattr(attrs);
        let (_, res) = self.call(b"getattr", ops);
        match res.as_slice() {
            [_, Reply::Attrs(a)] => Ok(a.clone()),
            [_, Reply::Err(st)] => Err(*st),
            [Reply::Err(st), ..] => Err(*st),
            _ => panic!("unexpected getattr reply: {res:?}"),
        }
    }

    /// Full READDIR walk using cookies (works regardless of maxcount
    /// truncation). Returns all entries except "." and "..".
    pub fn readdir_all(
        &mut self,
        uuid: &[u8; 16],
        ino: u64,
        maxcount: u32,
        attrs: &[u32],
    ) -> Vec<Dirent> {
        let mut out = Vec::new();
        let mut cookie = 0u64;
        loop {
            let mut ops = Ops::new();
            ops.putfh(uuid, ino);
            ops.readdir(cookie, maxcount, attrs);
            let res = self.check_ok(b"readdir_all", ops);
            let entries = match &res[1] {
                Reply::Dir { entries, .. } => entries,
                r => panic!("unexpected readdir reply: {r:?}"),
            };
            if entries.is_empty() {
                break;
            }
            cookie = entries.last().unwrap().cookie;
            out.extend(entries.iter().filter_map(|e| {
                if e.name == b"." || e.name == b".." {
                    None
                } else {
                    Some(Dirent {
                        cookie: e.cookie,
                        name: e.name.clone(),
                        attrs: e.attrs.clone(),
                    })
                }
            }));
        }
        out
    }

    /// Read `size` bytes from the start of a file.
    pub fn read_all(&mut self, uuid: &[u8; 16], ino: u64, size: u64) -> Vec<u8> {
        let mut out = Vec::new();
        let mut off = 0u64;
        while off < size {
            let mut ops = Ops::new();
            ops.putfh(uuid, ino);
            ops.read(off, 65536);
            let res = self.check_ok(b"read_all", ops);
            match &res[1] {
                Reply::Read { data, .. } => {
                    if data.is_empty() {
                        break;
                    }
                    off += data.len() as u64;
                    out.extend_from_slice(data);
                }
                r => panic!("unexpected read reply: {r:?}"),
            }
        }
        out
    }
}

/// Register + confirm an NFSv4 client; returns its clientid.
pub fn establish_client(c: &mut NfsClient, name: &[u8]) -> u64 {
    establish_client_verifier(c, &[0xA1, 0xA2, 0xA3, 0xA4, 0xA5, 0xA6, 0xA7, 0xA8], name)
}

pub fn establish_client_verifier(c: &mut NfsClient, verifier: &[u8; 8], name: &[u8]) -> u64 {
    let (id, confirm) = register_client(c, verifier, name);
    let mut ops = Ops::new();
    ops.confirm(id, &confirm);
    c.check_ok(b"confirm", ops);
    id
}

/// SETCLIENTID alone: returns the clientid and what confirms it.
pub fn register_client(c: &mut NfsClient, verifier: &[u8; 8], name: &[u8]) -> (u64, [u8; 8]) {
    let mut ops = Ops::new();
    ops.setclientid(verifier, name);
    match c.check_ok(b"setclientid", ops)[0] {
        Reply::NewClient { id, confirm } => (id, confirm),
        ref r => panic!("setclientid failed: {r:?}"),
    }
}

/// OPEN+CREATE a file under `dir_ino`; returns the new file's inode.
pub fn create_file(
    c: &mut NfsClient,
    uuid: &[u8; 16],
    clientid: u64,
    dir_ino: u64,
    name: &[u8],
    mode: u32,
) -> u64 {
    let mut ops = Ops::new();
    ops.putfh(uuid, dir_ino);
    ops.open_create(clientid, b"owner", 3, name, mode);
    ops.getfh();
    let res = c.check_ok(b"create_file", ops);
    match &res[2] {
        Reply::Fh(fh) => fh.inode,
        r => panic!("create_file: unexpected reply {r:?}"),
    }
}

/// [`create_file`], and the file is closed again: nobody has it open.
pub fn make_file(c: &mut NfsClient, uuid: &[u8; 16], clientid: u64, name: &[u8], mode: u32) -> u64 {
    let maker = [b"maker of ", name].concat();
    let mut ops = Ops::new();
    ops.putfh(uuid, churnfs_core::engine::ROOT_INO);
    ops.open_create(clientid, &maker, 3, name, mode);
    ops.getfh();
    let res = c.check_ok(b"make_file", ops);
    let (Reply::Open { stateid }, Reply::Fh(fh)) = (&res[1], &res[2]) else {
        panic!("make_file: {res:?}");
    };
    let mut ops = Ops::new();
    ops.close(2, stateid);
    c.check_ok(b"make_file", ops);
    fh.inode
}

pub mod cluster;
#[path = "../../../churnfs-core/tests/common/image.rs"]
mod image;
mod port;
pub use image::{close_image, forget_lock};
pub use port::free_port;
