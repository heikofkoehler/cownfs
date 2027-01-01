//! Connections: listeners, admission by export rule, the duplicate request
//! cache and the RPC framing around each COMPOUND.

use std::collections::VecDeque;
use std::io::{ErrorKind, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use churnfs_core::engine::FsError;
use churnfs_core::health::Pauses;

use super::{ServerError, Session, Shared};
use crate::exports::{self, ExportRule};
use crate::nfs4::{
    encode_compound, Compound, NfsError, Op, NFS4ERR_BADXDR, NFS4ERR_MINOR_VERS_MISMATCH,
    NFS4ERR_RESOURCE, NFS4_OK,
};
use crate::perm::Cred;
use crate::rpc::{self, Call, RecordReader, RpcError};
use crate::slot::VolumeSlot;

/// Limits of the duplicate request cache of one connection: replies, their
/// bytes, and for how many later COMPOUNDs a reply is kept. The last one is
/// there because xids wrap around: on a connection that hardly changes
/// anything, a reply must not wait for a new request with its xid.
const DRC_ENTRIES: usize = 32;
const DRC_BYTES: usize = 256 * 1024;
const DRC_AGE: u64 = 1 << 16;

/// The duplicate request cache of one connection: the replies to its last
/// COMPOUNDs that [`must_cache`].
#[derive(Default)]
pub(super) struct ReplyCache {
    /// Oldest first.
    entries: VecDeque<CachedReply>,
    /// Bytes of all replies.
    bytes: usize,
    /// COMPOUNDs so far.
    calls: u64,
}

struct CachedReply {
    xid: u32,
    cred: Cred,
    /// With the record mark.
    reply: Vec<u8>,
    /// `calls` when it was put here.
    at: u64,
}

impl ReplyCache {
    /// The reply to an earlier COMPOUND with this xid. The same xid from
    /// another caller is another call.
    fn get(&mut self, xid: u32, cred: &Cred) -> Option<Vec<u8>> {
        self.calls += 1;
        while self
            .entries
            .front()
            .is_some_and(|e| self.calls - e.at > DRC_AGE)
        {
            self.evict();
        }
        self.entries
            .iter()
            .find(|e| e.xid == xid && e.cred == *cred)
            .map(|e| e.reply.clone())
    }

    /// The newest reply always stays, however large: it is the one a client
    /// is most likely to ask for again.
    fn put(&mut self, xid: u32, cred: Cred, reply: Vec<u8>) {
        self.bytes += reply.len();
        self.entries.push_back(CachedReply {
            xid,
            cred,
            reply,
            at: self.calls,
        });
        while self.entries.len() > 1 && (self.entries.len() > DRC_ENTRIES || self.bytes > DRC_BYTES)
        {
            self.evict();
        }
    }

    fn evict(&mut self) {
        if let Some(e) = self.entries.pop_front() {
            self.bytes -= e.reply.len();
        }
    }
}

/// Whether a repeated `c` must get the first reply again. Not if it changes
/// nothing: running it once more gives what a new request would get.
fn must_cache(c: &Compound) -> bool {
    !c.ops.iter().all(only_reads)
}

/// Does `op` change nothing, so that it may run again? (RENEW only extends
/// the lease again.) An operation that is not listed may.
pub(super) fn only_reads(op: &Op) -> bool {
    matches!(
        op,
        Op::PutFh(_)
            | Op::PutRootFh
            | Op::GetFh
            | Op::GetAttr(_)
            | Op::Access { .. }
            | Op::Lookup(_)
            | Op::LookupP
            | Op::Read { .. }
            | Op::ReadDir { .. }
            | Op::ReadLink
            | Op::SaveFh
            | Op::RestoreFh
            | Op::Secinfo(_)
            | Op::Renew { .. }
            | Op::Illegal
            | Op::Bad { .. }
    )
}

/// Default of [`Shared::max_connections`].
pub const DEFAULT_MAX_CONNECTIONS: usize = 4096;

/// Open files kept back for the store, the admin port and local files.
const RESERVED_FILES: u64 = 256;

/// Raise this process's limit on open files as far as it is allowed to.
/// Returns the limit then, None if there is none or it is unknown.
pub fn raise_open_files() -> Option<u64> {
    let read = || {
        let mut l = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `l` outlives the call, which only writes to it.
        (unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) } == 0).then_some(l)
    };
    let mut l = read()?;
    if l.rlim_cur < l.rlim_max {
        l.rlim_cur = l.rlim_max;
        // Refused by some systems if the hard limit is "none": then the soft
        // one stays.
        // SAFETY: the call only reads `l`.
        unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &l) };
        l = read()?;
    }
    (l.rlim_cur != libc::RLIM_INFINITY).then_some(l.rlim_cur)
}

/// How many connections to serve if `wanted` are asked for (0: any number)
/// and the process may have `files` open. Each connection takes one. If they
/// ran out, the server could not reach its store any more, or answer
/// `/healthz`.
pub fn connections_that_fit(wanted: usize, files: u64) -> usize {
    let room = files - RESERVED_FILES.min(files / 2);
    let room = usize::try_from(room).unwrap_or(usize::MAX).max(1);
    match wanted {
        0 => room,
        n => n.min(room),
    }
}

/// The connections of a server, for its limit, the metrics and the stop.
pub struct ConnStats {
    active: AtomicUsize,
    refused: AtomicU64,
    /// See [`Self::drain`].
    draining: AtomicBool,
    /// [`Self::drain`] shuts down the first end. Every connection that waits
    /// for a request also waits for the second one.
    wake: (UnixStream, UnixStream),
}

impl Default for ConnStats {
    fn default() -> Self {
        ConnStats {
            active: AtomicUsize::new(0),
            refused: AtomicU64::new(0),
            draining: AtomicBool::new(false),
            wake: UnixStream::pair().expect("two descriptors"),
        }
    }
}

impl ConnStats {
    /// Open connections.
    pub fn active(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    /// Connections closed at once because of the limit, or because no thread
    /// could be started.
    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }

    /// Count one more connection, unless there are `max` (0: no limit).
    fn enter(self: &Arc<Self>, max: usize) -> Option<ConnPlace> {
        let before = self.active.fetch_add(1, Ordering::Relaxed);
        let place = ConnPlace(Arc::clone(self));
        (max == 0 || before < max).then_some(place)
    }

    /// End all connections, for good: those that wait for a request at once,
    /// the others when they have sent the reply to the one they run. The
    /// sockets are left alone here: a shut down one would look to
    /// [`peer_gone`] as if the client had closed it.
    fn drain(&self) {
        self.draining.store(true, Ordering::SeqCst);
        let _ = self.wake.0.shutdown(Shutdown::Both);
    }

    fn draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// Wait until `stream` has something to read, or its end. False: the
    /// server stops, and what comes now is not run any more.
    fn wait(&self, stream: &TcpStream, limit: Option<Duration>) -> std::io::Result<bool> {
        let limit = limit.map_or(-1, |d| d.as_millis().try_into().unwrap_or(libc::c_int::MAX));
        let fd = |fd| libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        loop {
            let mut fds = [fd(stream.as_raw_fd()), fd(self.wake.1.as_raw_fd())];
            // SAFETY: two valid pollfds.
            match unsafe { libc::poll(fds.as_mut_ptr(), 2, limit) } {
                0 => return Err(ErrorKind::TimedOut.into()),
                n if n > 0 => return Ok(!self.draining()),
                _ => {
                    let e = std::io::Error::last_os_error();
                    if e.kind() != ErrorKind::Interrupted {
                        return Err(e);
                    }
                }
            }
        }
    }
}

/// A connection's place. Dropping it frees the place, also when the thread
/// of the connection panics.
struct ConnPlace(Arc<ConnStats>);

impl Drop for ConnPlace {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Lets one line a minute into the log.
#[derive(Default)]
struct LogRate {
    last: Option<Instant>,
    /// Events since the last line.
    since: u64,
}

impl LogRate {
    /// Count an event. Some(events since the last line): log one now.
    fn event(&mut self, now: Instant) -> Option<u64> {
        self.since += 1;
        if self
            .last
            .is_some_and(|t| now.saturating_duration_since(t) < Duration::from_secs(60))
        {
            return None;
        }
        self.last = Some(now);
        Some(std::mem::take(&mut self.since))
    }
}

/// The export rule for a new connection. None: the client may not connect.
fn admit(stream: &TcpStream, shared: &Shared) -> Option<ExportRule> {
    if shared.exports.is_empty() {
        return Some(ExportRule::everyone());
    }
    let peer = stream.peer_addr().ok()?.ip();
    let rule = exports::find(&shared.exports, peer);
    if rule.is_none() {
        let client = peer.to_canonical().to_string();
        crate::log::warn("no export rule for this client", &[("client", &client)]);
    }
    rule
}

/// Serve one TCP connection to completion (client close or fatal error).
fn serve_connection(
    stream: TcpStream,
    shared: &Shared,
    export: ExportRule,
) -> Result<(), ServerError> {
    let mut stream = stream;
    let (client_addr, client_ip) = match stream.peer_addr() {
        Ok(a) => (a.to_string(), a.ip()),
        Err(_) => ("unknown".to_string(), IpAddr::from(Ipv4Addr::UNSPECIFIED)),
    };
    let mut rr = RecordReader::new();
    let mut session = Session::new(shared, client_addr, client_ip, export);
    session.peer = Some(stream.as_raw_fd());
    let mut buf = [0u8; 64 * 1024];
    let debug_rpc = std::env::var("CHURNFS_DEBUG_RPC").is_ok();
    let idle_limit = stream.read_timeout()?;
    loop {
        if !shared.connections.wait(&stream, idle_limit)? {
            hang_up(&mut stream);
            return Ok(());
        }
        let n = stream.read(&mut buf)?;
        if n == 0 {
            return Ok(());
        }
        rr.feed(&buf[..n]);
        while let Some(record) = rr.next_record()? {
            // P0: read-only servers reload if the primary wrote a new generation.
            // Throttled to max once per 5s inside maybe_reload().
            shared.maybe_reload();
            if debug_rpc {
                eprintln!("RPC> {} bytes: {}", record.len(), hex(&record));
            }
            let reply = handle_record(&record, &mut session, debug_rpc);
            if debug_rpc {
                eprintln!("RPC< {} bytes: {}", reply.len(), hex(&reply));
            }
            if session.close {
                return Ok(());
            }
            stream.write_all(&reply)?;
            if shared.connections.draining() {
                hang_up(&mut stream);
                return Ok(());
            }
        }
    }
}

/// End a connection that may have requests under way, which are not run. They
/// are read all the same: closing a socket with unread data resets the
/// connection, and that can destroy the last reply on its way.
fn hang_up(stream: &mut TcpStream) {
    let _ = stream.shutdown(Shutdown::Write);
    let end = Instant::now() + Duration::from_secs(1);
    let mut buf = [0u8; 64 * 1024];
    loop {
        let left = end.saturating_duration_since(Instant::now());
        if left.is_zero() || stream.set_read_timeout(Some(left)).is_err() {
            return;
        }
        match stream.read(&mut buf) {
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

/// Has the client closed the connection `fd`, or is it broken? Does not wait.
pub(super) fn peer_gone(fd: RawFd) -> bool {
    #[cfg(target_os = "linux")]
    const CLOSED: libc::c_short = libc::POLLHUP | libc::POLLERR | libc::POLLRDHUP;
    #[cfg(not(target_os = "linux"))]
    const CLOSED: libc::c_short = libc::POLLHUP | libc::POLLERR;
    let mut p = libc::pollfd {
        fd,
        events: CLOSED,
        revents: 0,
    };
    // SAFETY: one valid pollfd, and a time-out of zero.
    if unsafe { libc::poll(&mut p, 1, 0) } > 0 && p.revents & CLOSED != 0 {
        return true;
    }
    if cfg!(target_os = "linux") {
        return false;
    }
    // Others do not report the end of the stream like that.
    let mut byte = 0u8;
    let flags = libc::MSG_PEEK | libc::MSG_DONTWAIT;
    // SAFETY: the buffer has the length given.
    unsafe { libc::recv(fd, (&mut byte as *mut u8).cast(), 1, flags) == 0 }
}

fn hex(b: &[u8]) -> String {
    const H: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for &x in b {
        s.push(H[(x >> 4) as usize] as char);
        s.push(H[(x & 15) as usize] as char);
    }
    s
}

pub(crate) fn op_name(op: u32) -> &'static str {
    use crate::nfs4::*;
    match op {
        OP_ACCESS => "ACCESS",
        OP_CLOSE => "CLOSE",
        OP_COMMIT => "COMMIT",
        OP_CREATE => "CREATE",
        OP_GETATTR => "GETATTR",
        OP_GETFH => "GETFH",
        OP_LINK => "LINK",
        OP_LOCK => "LOCK",
        OP_LOCKU => "LOCKU",
        OP_LOOKUP => "LOOKUP",
        OP_LOOKUPP => "LOOKUPP",
        OP_OPEN => "OPEN",
        OP_PUTFH => "PUTFH",
        OP_PUTROOTFH => "PUTROOTFH",
        OP_READ => "READ",
        OP_READDIR => "READDIR",
        OP_READLINK => "READLINK",
        OP_REMOVE => "REMOVE",
        OP_SECINFO => "SECINFO",
        OP_ILLEGAL => "ILLEGAL",
        OP_RENAME => "RENAME",
        OP_RENEW => "RENEW",
        OP_RESTOREFH => "RESTOREFH",
        OP_SAVEFH => "SAVEFH",
        OP_SETATTR => "SETATTR",
        OP_SETCLIENTID => "SETCLIENTID",
        OP_SETCLIENTID_CONFIRM => "SETCLIENTID_CONFIRM",
        OP_EXCHANGE_ID => "EXCHANGE_ID",
        OP_CREATE_SESSION => "CREATE_SESSION",
        OP_DESTROY_SESSION => "DESTROY_SESSION",
        OP_SEQUENCE => "SEQUENCE",
        OP_DESTROY_CLIENTID => "DESTROY_CLIENTID",
        OP_LAYOUTGET => "LAYOUTGET",
        OP_LAYOUTCOMMIT => "LAYOUTCOMMIT",
        OP_LAYOUTRETURN => "LAYOUTRETURN",
        OP_WRITE => "WRITE",
        OP_DELEGPURGE => "DELEGPURGE",
        OP_DELEGRETURN => "DELEGRETURN",
        OP_LOCKT => "LOCKT",
        OP_NVERIFY => "NVERIFY",
        OP_OPENATTR => "OPENATTR",
        OP_OPEN_CONFIRM => "OPEN_CONFIRM",
        OP_PUTPUBFH => "PUTPUBFH",
        OP_VERIFY => "VERIFY",
        OP_RELEASE_LOCKOWNER => "RELEASE_LOCKOWNER",
        _ => "UNKNOWN",
    }
}

fn handle_record(record: &[u8], session: &mut Session, debug_rpc: bool) -> Vec<u8> {
    let call = match Call::decode(record) {
        Ok(c) => c,
        Err(RpcError::BadProgram) => {
            // Best-effort xid extraction for the reject.
            let xid = u32::from_be_bytes(record[..4].try_into().unwrap_or([0; 4]));
            return rpc::frame_record(&rpc::encode_reject(xid, 1)); // PROG_UNAVAIL
        }
        Err(_) => return Vec::new(), // drop malformed records silently
    };
    // One connection can carry calls of many users.
    session.cred = Cred {
        uid: call.auth.uid,
        gid: call.auth.gid,
        groups: call.auth.gids,
    };
    session.export.squash(&mut session.cred);
    let mut params = call.params;
    let mut cache = false;
    let results = match call.proc {
        crate::rpc::PROC_NULL => rpc::encode_reply(call.xid, &[]),
        crate::rpc::PROC_COMPOUND => {
            // R5: duplicate request cache. A retransmitted RPC carries the
            // same xid; return the cached reply instead of re-executing
            // (non-idempotent ops like CREATE/REMOVE must not run twice).
            if let Some(cached) = session.drc.get(call.xid, &session.cred) {
                return cached;
            }
            // Goes back to the client even if the rest cannot be read.
            let tag = params.clone().string().unwrap_or_default();
            let (overall, payload) = match Compound::decode(&mut params) {
                Ok(c) => {
                    let res = session.run(&c);
                    // If nothing ran, the reply would only push out others.
                    cache = !session.refused && !session.close && must_cache(&c);
                    let overall = res
                        .iter()
                        .find(|r| r.status != NFS4_OK)
                        .map(|r| r.status)
                        .unwrap_or(NFS4_OK);
                    // Human-readable op log: tag [OP→status OP→status …]
                    if debug_rpc {
                        let ops: Vec<String> = res
                            .iter()
                            .map(|r| {
                                let name = op_name(r.opnum);
                                if r.status == NFS4_OK {
                                    name.to_string()
                                } else {
                                    format!("{name}→{}", r.status)
                                }
                            })
                            .collect();
                        let tag = String::from_utf8_lossy(c.tag).trim().to_string();
                        eprintln!("OPS [{}] {}", tag, ops.join(" "));
                    }
                    (overall, encode_compound(c.tag, overall, &res))
                }
                Err(e) => {
                    if debug_rpc {
                        eprintln!("OPS [?] decode error: {e:?}");
                    }
                    let status = match e {
                        NfsError::BadMinor => NFS4ERR_MINOR_VERS_MISMATCH,
                        NfsError::TooManyOps => NFS4ERR_RESOURCE,
                        _ => NFS4ERR_BADXDR,
                    };
                    (status, encode_compound(tag, status, &[]))
                }
            };
            let _ = overall;
            rpc::encode_reply(call.xid, &payload)
        }

        _ => rpc::encode_reply(call.xid, &[]),
    };
    let framed = rpc::frame_record(&results);
    // R5: cache the framed COMPOUND reply for duplicate detection.
    if cache {
        let cred = session.cred.clone();
        session.drc.put(call.xid, cred, framed.clone());
    }
    framed
}

/// Whether accepting works again after this error: the client was gone
/// already, or the process or the system is short of descriptors or memory
/// for the moment.
fn accept_again(e: &std::io::Error) -> bool {
    const ENFILE: i32 = 23;
    const EMFILE: i32 = 24;
    const ENOMEM: i32 = 12;
    const ENOBUFS: i32 = if cfg!(target_os = "linux") { 105 } else { 55 };
    matches!(
        e.kind(),
        ErrorKind::ConnectionAborted | ErrorKind::Interrupted
    ) || matches!(e.raw_os_error(), Some(ENFILE | EMFILE | ENOMEM | ENOBUFS))
}

/// Accept connections on `listener` until `stop` is set, passing each
/// accepted stream (switched back to blocking) to `handle`. The listener is
/// polled non-blocking, so `stop` is noticed within ~10 ms.
pub(super) fn accept_until(
    listener: &TcpListener,
    stop: &std::sync::atomic::AtomicBool,
    mut handle: impl FnMut(TcpStream),
) -> Result<(), ServerError> {
    listener.set_nonblocking(true).map_err(ServerError::Io)?;
    let mut errors = LogRate::default();
    while !stop.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((s, _)) => {
                // Accepted sockets inherit non-blocking from the listener.
                let _ = s.set_nonblocking(false);
                handle(s);
            }
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(ref e) if accept_again(e) => {
                if let Some(n) = errors.event(Instant::now()) {
                    let (error, n) = (e.to_string(), n.to_string());
                    let fields = [("error", &*error), ("since_last_line", &*n)];
                    crate::log::warn("cannot accept a connection, trying again", &fields);
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => return Err(ServerError::Io(e)),
        }
    }
    Ok(())
}

/// Run the server on an already-bound `listener` (e.g. port 0 for an
/// ephemeral port in tests), serving one connection at a time. Returns
/// when the listener errors.
pub fn serve_listener(listener: TcpListener, shared: &Shared) -> Result<(), ServerError> {
    serve_listener_until(listener, shared, &std::sync::atomic::AtomicBool::new(false))
}

/// [`serve_listener`] that also returns once `stop` is set (checked
/// between connections), releasing its use of `shared`.
pub fn serve_listener_until(
    listener: TcpListener,
    shared: &Shared,
    stop: &std::sync::atomic::AtomicBool,
) -> Result<(), ServerError> {
    accept_until(&listener, stop, |s| {
        if let Some(export) = admit(&s, shared) {
            let _ = serve_connection(s, shared, export);
            shared.throttle.sweep();
        }
    })
}

/// Run the server on an already-bound `listener`, spawning one thread per
/// connection. Filesystem and NFSv4 state are shared across connections.
/// Handles SIGTERM/SIGINT gracefully: stops accepting, ends the connections,
/// commits, then returns ([`Shared::drain_limit`],
/// [`Shared::last_commit_limit`]). After an error, changes may be lost.
pub fn serve_concurrent(listener: TcpListener, shared: Shared) -> Result<(), ServerError> {
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    serve_concurrent_until(listener, shared, stop)
}

/// [`serve_concurrent`] that also shuts down (drain, commit, return) once
/// `stop` is set, e.g. by an embedding application or a test harness.
/// On return, this function and its connection threads hold no `Shared`
/// clone. The stop is one of `shared` and all its clones, for good: another
/// server on one of them serves no volume any more.
pub fn serve_concurrent_until(
    listener: TcpListener,
    shared: Shared,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> Result<(), ServerError> {
    let shutdown = stop;

    // Signal handler.
    unsafe {
        let shutdown_sig = shutdown.clone();
        signal_hook::low_level::register(signal_hook::consts::SIGTERM, move || {
            shutdown_sig.store(true, Ordering::Relaxed);
        })
        .unwrap();
        let shutdown_sig = shutdown.clone();
        signal_hook::low_level::register(signal_hook::consts::SIGINT, move || {
            shutdown_sig.store(true, Ordering::Relaxed);
        })
        .unwrap();
    }

    let loopback = listener
        .local_addr()
        .is_ok_and(|a| a.ip().to_canonical().is_loopback());
    for line in exports::startup_lines(&shared.exports, loopback) {
        eprintln!("{line}");
    }

    let mut refusals = LogRate::default();
    let accepted = accept_until(&listener, &shutdown, |s| {
        // A refused client gets no thread and does not count.
        let Some(export) = admit(&s, &shared) else {
            return;
        };
        let max = shared.max_connections;
        let why = match shared.connections.enter(max) {
            None => format!("the limit is {max}"),
            Some(place) => {
                let shared = shared.clone();
                let serve = move || {
                    // Dropped in reverse: a free place means that this
                    // thread is done with `shared`.
                    let _place = place;
                    let shared = shared;
                    // Set read timeout: idle connections are closed.
                    let _ = s.set_read_timeout(Some(Duration::from_secs(300)));
                    let _ = serve_connection(s, &shared, export);
                    shared.throttle.sweep();
                };
                match std::thread::Builder::new().spawn(serve) {
                    Ok(_) => return,
                    Err(e) => format!("no thread: {e}"),
                }
            }
        };
        // The stream is dropped, which closes the connection.
        shared.connections.refused.fetch_add(1, Ordering::Relaxed);
        if let Some(n) = refusals.event(Instant::now()) {
            let n = n.to_string();
            let fields = [("why", &*why), ("since_last_line", &*n)];
            crate::log::warn("connection refused", &fields);
        }
    });
    match &accepted {
        Ok(()) => eprintln!("shutdown requested, draining..."),
        // What was confirmed must be stored all the same.
        Err(e) => eprintln!("cannot accept connections any more: {e:?}; draining..."),
    }
    if let Some(f) = &shared.on_stop {
        f();
    }

    shared.connections.drain();
    let start = Instant::now();
    while shared.connections.active() > 0 {
        if start.elapsed() > shared.drain_limit {
            eprintln!("shutdown: timeout waiting for connections");
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    // Before the last commit: a request that still runs may change something
    // after it, and must not confirm that (`Session::check_owner`).
    let slots = shared.slots.stop();
    // What still waits for the store gives up, and lets go of its locks.
    shared.state.health().stop();
    // Commit before exiting (a read-only server has nothing to commit).
    if !shared.read_only.load(Ordering::Relaxed) {
        let end = Instant::now() + shared.last_commit_limit;
        // All at once: a volume that hangs must not take the time of others.
        let commits: Vec<_> = slots
            .into_iter()
            .map(|slot| start_last_commit(slot, end))
            .collect();
        let ends = commits.iter().map(|c| end_last_commit(c, end));
        ends.fold(Ok(()), Result::and)?;
    }
    accepted?;
    eprintln!("shutdown complete");
    Ok(())
}

/// Try the last commit of a volume until `end`, in a thread: a call to the
/// store can take longer than there is time.
fn start_last_commit(slot: Arc<VolumeSlot>, end: Instant) -> mpsc::Receiver<Result<(), FsError>> {
    let (done, committed) = mpsc::channel();
    std::thread::spawn(move || {
        let mut pauses = Pauses::default();
        let result = loop {
            let Ok(mut fs) = slot.fs.write() else {
                break Err(std::io::Error::other("a request crashed in a change").into());
            };
            let result = fs.commit();
            drop(fs);
            match &result {
                Err(e) if e.is_outage() && Instant::now() < end => {
                    pauses.sleep(|| Instant::now() >= end)
                }
                _ => break result,
            }
        };
        // The caller may count the users of the slot.
        drop(slot);
        let _ = done.send(result);
    });
    committed
}

/// The result of [`start_last_commit`]. If the store does not answer until
/// `end`, what is not committed is lost.
fn end_last_commit(
    committed: &mpsc::Receiver<Result<(), FsError>>,
    end: Instant,
) -> Result<(), ServerError> {
    let left = end.saturating_duration_since(Instant::now());
    let why = match committed.recv_timeout(left) {
        Ok(Ok(())) => {
            eprintln!("shutdown: committed");
            return Ok(());
        }
        // Another node has the volume: nothing is left to do here.
        Ok(Err(FsError::Fenced)) => {
            eprintln!("shutdown: commit failed: another node has the volume");
            return Ok(());
        }
        Ok(Err(e)) => format!("{e}"),
        Err(_) => "the store does not answer".to_string(),
    };
    eprintln!("shutdown: commit failed: {why}; what was not committed is lost");
    Err(ServerError::Io(std::io::Error::other(why)))
}

/// Run the server on `addr` (e.g. "127.0.0.1:2049"), one thread per
/// connection. Returns when the listener errors.
pub fn serve(addr: &str, shared: Shared) -> Result<(), ServerError> {
    serve_concurrent(TcpListener::bind(addr)?, shared)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Error;

    fn put(cache: &mut ReplyCache, xid: u32, len: usize) {
        assert_eq!(cache.get(xid, &Cred::nobody()), None);
        cache.put(xid, Cred::nobody(), vec![xid as u8; len]);
    }

    fn has(cache: &ReplyCache) -> Vec<u32> {
        let bytes: usize = cache.entries.iter().map(|e| e.reply.len()).sum();
        assert_eq!(bytes, cache.bytes);
        cache.entries.iter().map(|e| e.xid).collect()
    }

    #[test]
    fn the_reply_cache_is_bounded() {
        let mut c = ReplyCache::default();
        for xid in 0..40 {
            put(&mut c, xid, 100);
        }
        assert_eq!(has(&c), (8..40).collect::<Vec<_>>());

        // Three of 100 KiB are too much.
        for xid in 40..43 {
            put(&mut c, xid, 100 * 1024);
        }
        assert_eq!(has(&c), [41, 42]);
        // The newest stays, even if it is too large by itself.
        put(&mut c, 43, 2 * DRC_BYTES);
        assert_eq!(has(&c), [43]);
        let reply = c.get(43, &Cred::nobody());
        assert_eq!(reply.map(|r| r.len()), Some(2 * DRC_BYTES));
        put(&mut c, 44, 1);
        assert_eq!(has(&c), [44]);
    }

    /// Another caller, and a request so much later that the xids may have
    /// started again, are other requests.
    #[test]
    fn a_reply_is_for_the_same_request() {
        let mut c = ReplyCache::default();
        put(&mut c, 1, 10);
        let root = Cred {
            uid: 0,
            gid: 0,
            groups: Vec::new(),
        };
        assert_eq!(c.get(1, &root), None);
        for _ in 0..DRC_AGE - 1 {
            c.get(2, &root);
        }
        assert_eq!(has(&c), [1]);
        assert_eq!(c.get(1, &Cred::nobody()), None);
        assert!(has(&c).is_empty());
    }

    #[test]
    fn what_changes_something_is_cached() {
        let fh = || Op::PutRootFh;
        let compound = |ops| Compound { tag: b"", ops };
        let read = Op::Read {
            offset: 0,
            count: 1,
        };
        assert!(!must_cache(&compound(vec![fh(), read, Op::GetFh])));
        assert!(!must_cache(&compound(vec![Op::Renew { clientid: 1 }])));
        assert!(must_cache(&compound(vec![fh(), Op::Remove(vec![b'x'])])));
        let commit = Op::Commit {
            offset: 0,
            count: 0,
        };
        assert!(must_cache(&compound(vec![fh(), commit])));
    }

    #[test]
    fn a_panic_gives_the_place_back() {
        let stats = Arc::new(ConnStats::default());
        let place = stats.enter(1).unwrap();
        assert!(stats.enter(1).is_none());
        assert_eq!(stats.active(), 1);
        let thread = std::thread::spawn(move || {
            let _place = place;
            panic!("on purpose");
        });
        assert!(thread.join().is_err());
        assert_eq!(stats.active(), 0);
        assert!(stats.enter(1).is_some());

        let many: Vec<_> = (0..100).map(|_| stats.enter(0).unwrap()).collect();
        assert_eq!(stats.active(), 100);
        drop(many);
        assert_eq!(stats.active(), 0);
    }

    #[test]
    fn a_shortage_does_not_end_the_server() {
        let os = Error::from_raw_os_error;
        for code in [23, 24, 12] {
            assert!(accept_again(&os(code)), "{}", os(code));
        }
        // ENOBUFS and ECONNABORTED have other numbers on each system.
        let (nobufs, aborted) = if cfg!(target_os = "linux") {
            (105, 103)
        } else {
            (55, 53)
        };
        assert!(accept_again(&os(nobufs)), "{}", os(nobufs));
        assert!(accept_again(&os(aborted)), "{}", os(aborted));
        assert!(accept_again(&ErrorKind::Interrupted.into()));
        // EBADF and EINVAL: the listener itself is broken.
        assert!(!accept_again(&os(9)));
        assert!(!accept_again(&os(22)));
    }

    #[test]
    fn one_line_a_minute() {
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut rate = LogRate::default();
        assert_eq!(rate.event(at(0)), Some(1));
        assert_eq!(rate.event(at(1)), None);
        assert_eq!(rate.event(at(59)), None);
        assert_eq!(rate.event(at(60)), Some(3));
        assert_eq!(rate.event(at(61)), None);
    }
}
