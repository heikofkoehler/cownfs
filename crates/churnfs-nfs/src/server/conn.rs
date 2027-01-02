//! Connections: listeners, admission by export rule, and around each COMPOUND
//! the RPC framing and the duplicate request cache.

use std::io::{self, ErrorKind, Read};
use std::net::{IpAddr, Ipv4Addr, Shutdown, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, OnceLock};
use std::time::{Duration, Instant};

use churnfs_core::engine::FsError;
use churnfs_core::health::Pauses;
use churnfs_object::ObjectVolume;

use super::budget::{Budget, Permit, Side};
use super::outbox::{Outbox, Room, MAX_REPLY};
use super::waiting::Reply;
use super::{ServerError, Session, Shared};
use crate::drc::{Claimed, Follow};
use crate::exports::{self, ExportRule};
use crate::nfs4::{
    encode_compound, Compound, NfsError, Op, OpResult, NFS4ERR_BADXDR, NFS4ERR_MINOR_VERS_MISMATCH,
    NFS4ERR_RESOURCE, NFS4ERR_SEQ_FALSE_RETRY, NFS4_OK, OP_READ, OP_READDIR, OP_READLINK,
    OP_SEQUENCE,
};
use crate::perm::Cred;
use crate::rpc::{self, Call, RecordReader, RpcError, SMALL};
use crate::slot::VolumeSlot;

/// Whether a repeated `c` must get the first reply again. Not if it changes
/// nothing: running it once more gives what a new request would get. Nor if it
/// only commits: that is always right to do again, and an old reply could
/// confirm data that came later.
fn must_cache(c: &Compound) -> bool {
    let again = |op: &Op| only_reads(op) || matches!(op, Op::Commit { .. });
    !c.ops.iter().all(again)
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
            | Op::LockT { .. }
            | Op::Illegal
            | Op::Bad { .. }
    )
}

/// Default of [`Shared::max_connections`].
pub const DEFAULT_MAX_CONNECTIONS: usize = 20_000;

/// Keep the memory that glibc holds back small, for the whole process. Call
/// this first in `main`.
///
/// It keeps freed memory in up to 8 heaps for each CPU, several MB in each
/// once large requests went through: hundreds of MB with 18 CPUs. Now it is
/// about 10 MB in each of at most 32, and up to 20 MB with object volumes.
/// The thresholds are needed too. Without them glibc takes them from the
/// largest block that was ever freed, and can shrink and grow a heap again for
/// each request.
pub fn limit_heaps() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let cpus = std::thread::available_parallelism().map_or(4, |n| n.get());
        // SAFETY: these calls only set numbers of the allocator.
        unsafe {
            libc::mallopt(libc::M_ARENA_MAX, cpus.clamp(4, 32) as libc::c_int);
            libc::mallopt(libc::M_MMAP_THRESHOLD, 4 << 20);
            libc::mallopt(libc::M_TRIM_THRESHOLD, 8 << 20);
        }
    }
}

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

/// How many connections fit if the process may have `files` open. Each takes
/// one. If they ran out, the server could not reach its store any more, or
/// answer `/healthz`.
pub fn connections_for_files(files: u64) -> usize {
    let room = files - RESERVED_FILES.min(files / 2);
    usize::try_from(room).unwrap_or(usize::MAX).max(1)
}

/// Memory maps of a connection on Linux: its thread has a stack and a small
/// one for signals, and each of them a guard page.
const MAPS_EACH: u64 = 4;
/// Maps kept back for the heaps, large buffers, libraries and about 1,000
/// other threads.
const RESERVED_MAPS: u64 = 4096;

/// How many memory maps this process may have. None: any number.
pub fn memory_maps() -> Option<u64> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let set = std::fs::read_to_string("/proc/sys/vm/max_map_count").ok();
    // The default of the kernel.
    Some(set.and_then(|n| n.trim().parse().ok()).unwrap_or(65_530))
}

/// How many connections fit into `maps` memory maps. If they ran out, the
/// next thread could start but not get its stack for signals, and that aborts
/// the process.
pub fn connections_for_maps(maps: u64) -> usize {
    let room = (maps - RESERVED_MAPS.min(maps / 2)) / MAPS_EACH;
    usize::try_from(room).unwrap_or(usize::MAX).max(1)
}

/// The connections of a server, for its limit, the metrics and the stop.
pub struct ConnStats {
    active: AtomicUsize,
    refused: AtomicU64,
    /// The replies that wait, of all connections.
    waiting: Arc<Room>,
    /// The memory of large requests, and of large replies that do not wait.
    requests: Arc<Budget>,
    replies: Arc<Budget>,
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
            waiting: Arc::default(),
            requests: Arc::default(),
            replies: Arc::default(),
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

    /// Replies that wait for a commit, for the ownership of a volume or for
    /// a client that does not take them.
    pub fn waiting(&self) -> usize {
        self.waiting.replies()
    }

    /// Memory given to large requests, and to large replies.
    pub fn memory(&self) -> [usize; 2] {
        [self.requests.used(), self.replies.used()]
    }

    /// Connections closed because they held memory that others waited for,
    /// and their clients neither sent nor read.
    pub fn stalled(&self) -> u64 {
        self.requests.stalled() + self.replies.stalled() + self.waiting.stalled()
    }

    /// Count one more connection, unless there are `max` (0: no limit).
    fn enter(self: &Arc<Self>, max: usize) -> Option<ConnPlace> {
        let before = self.active.fetch_add(1, Ordering::Relaxed);
        let place = ConnPlace(Arc::clone(self));
        (max == 0 || before < max).then_some(place)
    }

    /// End all connections, for good: each once it has sent the reply to the
    /// request it runs and those that wait. The sockets are left alone here: a
    /// shut down one would look to [`peer_gone`] as if the client had closed
    /// it.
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
pub(super) struct LogRate {
    last: Option<Instant>,
    /// Events since the last line.
    since: u64,
}

impl LogRate {
    /// Count an event. Some(events since the last line): log one now.
    pub(super) fn event(&mut self, now: Instant) -> Option<u64> {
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

/// Closes the connection, also after a panic: nobody else would read from it
/// any more, and a reply that waits must not keep it open.
struct Closing(Arc<Outbox>);

impl Drop for Closing {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Read once from `stream`, to the end of `into`, which has room for `most`
/// bytes.
fn read_some(stream: &TcpStream, into: &mut Vec<u8>, most: usize) -> io::Result<usize> {
    let room = into.spare_capacity_mut();
    let (to, most) = (room.as_mut_ptr(), most.min(room.len()));
    // SAFETY: `to` has room for `most` bytes, and the call only writes there.
    let n = unsafe { libc::recv(stream.as_raw_fd(), to.cast(), most, 0) };
    let n = usize::try_from(n).map_err(|_| io::Error::last_os_error())?;
    // SAFETY: the call has written the next `n` bytes.
    unsafe { into.set_len(into.len() + n) };
    Ok(n)
}

/// Serve one TCP connection to completion (client close or fatal error).
fn serve_connection(
    stream: TcpStream,
    shared: &Shared,
    export: ExportRule,
) -> Result<(), ServerError> {
    let (client_addr, client_ip) = match stream.peer_addr() {
        Ok(a) => (a.to_string(), a.ip()),
        Err(_) => ("unknown".to_string(), IpAddr::from(Ipv4Addr::UNSPECIFIED)),
    };
    let idle_limit = stream.read_timeout()?;
    // Whoever settles a reply sends it, and must not wait for the client. This
    // thread waits in poll(), before it reads and when it cannot send.
    stream.set_nonblocking(true)?;
    let (fd, stream) = (stream.as_raw_fd(), Arc::new(stream));
    let outbox = Arc::new(Outbox::new(Arc::clone(&stream)));
    let _closing = Closing(Arc::clone(&outbox));
    // The memory of a large request that is not complete. It goes back when `rr`
    // has freed the bytes, so it is above it here: the last one is dropped first.
    let mut held: Option<Permit> = None;
    let mut rr = RecordReader::new();
    let mut session = Session::new(shared, client_addr, client_ip, export);
    session.peer = Some(fd);
    session.server_ip = stream.local_addr().ok().map(|a| a.ip());
    let connections = &shared.connections;
    // Nobody needs what this connection waits for.
    let gone = || connections.draining() || peer_gone(fd) || outbox.is_closed();
    let finish = || {
        outbox.wait_empty(shared.drain_limit, || peer_gone(fd));
        hang_up(&stream);
    };
    loop {
        // Nothing large stays while the client does nothing.
        rr.rest();
        match connections.wait(&stream, idle_limit) {
            Ok(true) => {}
            Ok(false) => {
                finish();
                return Ok(());
            }
            // Not idle: the client waits.
            Err(e) if e.kind() == ErrorKind::TimedOut && outbox.waiting() => continue,
            Err(e) => return Err(e.into()),
        }
        if rr.is_large() && held.is_none() {
            // First this, so that no memory is held meanwhile.
            if !outbox.wait_for_room(|| peer_gone(fd)) {
                return Ok(());
            }
            let wants = rr.wants();
            held = (connections.requests).acquire(client_ip, wants, &outbox, Side::Receive, gone);
            if held.is_none() {
                if connections.draining() {
                    finish();
                }
                return Ok(());
            }
        }
        let n = match rr.fill(|into, most| read_some(&stream, into, most)) {
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {
                continue
            }
            n => n?,
        };
        if n == 0 {
            return Ok(());
        }
        if let Some(held) = &mut held {
            held.moved(n);
        }
        while let Some(record) = rr.next_record()? {
            // Both are bound anew for the order in which they are dropped: first
            // `record`, then `held`. So the bytes are freed before others may have
            // the memory.
            let (mut held, record) = (held.take(), record);
            // There was room before the memory was taken, but replies can
            // grow: see `follow`.
            if let Some(held) = &mut held {
                held.must_read();
            }
            if !outbox.wait_for_room(|| peer_gone(fd)) {
                return Ok(());
            }
            if let Some(held) = &held {
                held.servers_turn();
            }
            if connections.draining() {
                finish();
                return Ok(());
            }
            // P0: read-only servers reload if the primary wrote a new generation.
            // Throttled to max once per 5s inside maybe_reload().
            shared.maybe_reload();
            if debug_rpc() {
                eprintln!("RPC> {} bytes: {}", record.len(), hex(&record));
            }
            match handle_record(held, record, &mut session, &outbox, gone) {
                Handled::Done(reply, memory) => outbox.send(reply, memory)?,
                Handled::Later => {}
                Handled::NotRun => {
                    if connections.draining() {
                        finish();
                    }
                    return Ok(());
                }
                Handled::Close => return Ok(()),
            }
            if connections.draining() {
                finish();
                return Ok(());
            }
        }
    }
}

/// End a connection that may have requests under way, which are not run. They
/// are read all the same: closing a socket with unread data resets the
/// connection, and that can destroy the last reply on its way.
fn hang_up(stream: &TcpStream) {
    let _ = stream.shutdown(Shutdown::Write);
    let end = Instant::now() + Duration::from_secs(1);
    // Not on the stack, which every connection would have to pay for.
    let mut buf = vec![0u8; SMALL];
    loop {
        let left = end.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        let mut p = libc::pollfd {
            fd: stream.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid pollfd.
        unsafe { libc::poll(&mut p, 1, left.as_millis() as libc::c_int + 1) };
        match (&*stream).read(&mut buf) {
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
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

/// Print every request and reply?
fn debug_rpc() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var("CHURNFS_DEBUG_RPC").is_ok())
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

/// What became of a request.
enum Handled {
    /// Send this, with its record mark. Nothing if it is empty. And the
    /// memory it takes, if it is large.
    Done(Arc<[u8]>, Option<Permit>),
    /// Somebody else sends the reply, or closes the connection.
    Later,
    /// It did not begin: the server stops, or the client is gone. What came
    /// before it may still be sent.
    NotRun,
    Close,
}

impl Handled {
    /// `memory` is what was taken for the largest reply there could be.
    fn done(reply: Arc<[u8]>, memory: Option<Permit>) -> Handled {
        let mut memory = memory.filter(|_| reply.len() > SMALL);
        if let Some(m) = &mut memory {
            m.keep(reply.len());
        }
        Handled::Done(reply, memory)
    }

    fn small(reply: Arc<[u8]>) -> Handled {
        Handled::Done(reply, None)
    }
}

/// The most that the data in the reply to `ops` may take, besides what fits
/// into a small reply. More is not read: see [`Session::room`].
fn reply_room(ops: &[Op]) -> usize {
    let most = |op: &Op| match op {
        Op::Read { count: n, .. } | Op::ReadDir { maxcount: n, .. } => (*n).min(1 << 20) as usize,
        _ => 0,
    };
    ops.iter().map(most).sum::<usize>().min(MAX_REPLY)
}

/// Do `results` have more data than a request with this [`reply_room`] can
/// get? Then they are those of another request: see [`handle_record`].
fn is_of_another(results: &[OpResult], room: usize) -> bool {
    let data = |r: &&OpResult| matches!(r.opnum, OP_READ | OP_READDIR | OP_READLINK);
    let bytes: usize = results.iter().filter(data).map(|r| r.body.len()).sum();
    // The results have a few bytes besides the data.
    bytes > room.max(SMALL) + SMALL
}

/// The reply to a COMPOUND, with its record mark.
pub(super) fn encode_reply(xid: u32, tag: &[u8], results: &[OpResult]) -> Arc<[u8]> {
    let failed = results.iter().find(|r| r.status != NFS4_OK);
    let overall = failed.map_or(NFS4_OK, |r| r.status);
    // Human-readable op log: tag [OP→status OP→status …]
    if debug_rpc() {
        let ops: Vec<String> = results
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
        let tag = String::from_utf8_lossy(tag).trim().to_string();
        eprintln!("OPS [{}] {}", tag, ops.join(" "));
    }
    framed(xid, &encode_compound(tag, overall, results))
}

fn framed(xid: u32, results: &[u8]) -> Arc<[u8]> {
    record(&rpc::encode_reply(xid, results))
}

fn record(reply: &[u8]) -> Arc<[u8]> {
    let record = rpc::frame_shared(reply);
    if debug_rpc() {
        eprintln!("RPC< {} bytes: {}", record.len(), hex(&record));
    }
    record
}

/// Run the request in `raw`. `held` is its memory, if it is large, and comes
/// before it, so that it is dropped after it. Who waits for the memory of the
/// reply stops once `gone` says so.
fn handle_record(
    held: Option<Permit>,
    raw: Vec<u8>,
    session: &mut Session,
    outbox: &Arc<Outbox>,
    gone: impl Fn() -> bool,
) -> Handled {
    let call = match Call::decode(&raw) {
        Ok(c) => c,
        Err(RpcError::BadProgram) => {
            // Best-effort xid extraction for the reject.
            let xid = u32::from_be_bytes(raw[..4].try_into().unwrap_or([0; 4]));
            return Handled::small(record(&rpc::encode_reject(xid, 1))); // PROG_UNAVAIL
        }
        // drop malformed records silently
        Err(_) => return Handled::small(Arc::default()),
    };
    // One connection can carry calls of many users.
    session.cred = Cred {
        uid: call.auth.uid,
        gid: call.auth.gid,
        groups: call.auth.gids,
    };
    session.export.squash(&mut session.cred);
    let xid = call.xid;
    if call.proc != rpc::PROC_COMPOUND {
        return Handled::small(framed(xid, &[]));
    }
    let mut params = call.params;
    // Goes back to the client even if the rest cannot be read.
    let tag = params.clone().string().unwrap_or_default().to_vec();
    let drc = &session.shared.drc;
    let decoded = Compound::decode(&mut params).map(|c| {
        let id = must_cache(&c).then(|| drc.id(xid, call.cred, call.rest));
        (c.ops, id)
    });
    // The operations have their own copy of the data.
    drop(raw);

    let room = decoded.as_ref().map_or(0, |(ops, _)| reply_room(ops));
    session.room.set(room.max(SMALL));
    let mut memory = None;
    if room + tag.len() > SMALL {
        let replies = &session.shared.connections.replies;
        let (ip, most) = (session.client_ip, room + tag.len());
        memory = replies.acquire(ip, most, outbox, Side::Send, gone);
        match &memory {
            Some(m) => m.servers_turn(),
            None => return Handled::NotRun,
        }
    }
    let (ops, id) = match decoded {
        Ok(c) => c,
        Err(e) => {
            if debug_rpc() {
                eprintln!("OPS [?] decode error: {e:?}");
            }
            let status = match e {
                NfsError::BadMinor => NFS4ERR_MINOR_VERS_MISMATCH,
                NfsError::TooManyOps => NFS4ERR_RESOURCE,
                _ => NFS4ERR_BADXDR,
            };
            let reply = framed(xid, &encode_compound(&tag, status, &[]));
            return Handled::done(reply, memory);
        }
    };
    if let Some(id) = id {
        match session.shared.drc.claim(session.client_ip, id) {
            Claimed::Run(claim) => session.claim = Some(claim),
            Claimed::Reply(reply) => return Handled::done(reply, memory),
            Claimed::Running(first) => {
                drop((ops, held));
                return follow(first, session, outbox, memory);
            }
        }
    }
    let mut results = session.run(&Compound { tag: &tag, ops });
    // A slot of an NFSv4.1 session gives its last reply to whatever has the
    // same number. A client that repeats its request asks for as much as
    // before; any other would get more than there is memory for.
    if is_of_another(&results, room) {
        results = vec![OpResult::err(OP_SEQUENCE, NFS4ERR_SEQ_FALSE_RETRY)];
    }
    // Before this waits for a commit or for the client.
    drop(held);
    let claim = session.claim.take();
    if let Some(what) = session.unsettled.take() {
        let reply = Reply {
            what,
            results,
            xid,
            tag,
            claim,
        };
        return wait_off_connection(reply, session, outbox, memory);
    }
    // One that says that nothing ran, or that is not sent, is forgotten: then
    // a repeated request has to run.
    if session.close {
        return Handled::Close;
    }
    let reply = encode_reply(xid, &tag, &results);
    // Before the reply is sent, since it may get lost.
    if let Some(claim) = claim.filter(|_| !session.refused) {
        claim.finish(Arc::clone(&reply));
    }
    Handled::done(reply, memory)
}

/// Leave a finished reply to the settler, so that this connection can take the
/// next request. If that has no room or no threads, wait here.
fn wait_off_connection(
    reply: Reply,
    session: &mut Session,
    outbox: &Arc<Outbox>,
    memory: Option<Permit>,
) -> Handled {
    let shared = &session.shared;
    let (health, metrics) = (shared.state.health(), &shared.metrics);
    let desks = shared.settler.desks(health, metrics);
    let place = outbox.place(&shared.connections.waiting, reply.bytes());
    let mut reply = match (desks, place) {
        // Its bytes count there from now on, so `memory` goes back.
        (Some(desks), Some(place)) => match desks.add(reply, outbox, place) {
            Ok(()) => return Handled::Later,
            Err(reply) => *reply,
        },
        _ => reply,
    };
    metrics.waited_inline();
    // For `nobody_waits`, and back.
    session.claim = reply.claim.take();
    let verdict = reply.what.wait(health, || session.nobody_waits());
    reply.claim = session.claim.take();
    match reply.end(verdict, metrics) {
        Some(reply) => Handled::done(reply, memory),
        None => Handled::Close,
    }
}

/// A repeated request whose first one still runs, or waits: it gets the same
/// reply. If there is none, or no room for it, the connection is closed, so
/// that the client sends the request once more: then it runs, or gets the
/// reply from the cache.
fn follow(
    first: Follow,
    session: &Session,
    outbox: &Arc<Outbox>,
    memory: Option<Permit>,
) -> Handled {
    let shared = &session.shared;
    let desks = shared.settler.desks(shared.state.health(), &shared.metrics);
    // How long the reply will be is not known yet.
    let place = outbox.place(&shared.connections.waiting, 0);
    if let (Some(desks), Some(mut place)) = (desks, place) {
        let outbox = Arc::clone(outbox);
        first.then(move |reply| match reply {
            // The cache may forget it before this client has taken it.
            Some(reply) if place.add(reply.len()) => desks.send(&outbox, reply, place),
            _ => outbox.close(),
        });
        return Handled::Later;
    }
    shared.metrics.waited_inline();
    let (tell, end) = mpsc::channel();
    first.then(move |reply| {
        let _ = tell.send(reply);
    });
    loop {
        match end.recv_timeout(Duration::from_secs(1)) {
            Ok(Some(reply)) => return Handled::done(reply, memory),
            Err(mpsc::RecvTimeoutError::Timeout) if !session.hung_up() => {}
            _ => return Handled::Close,
        }
    }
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
    // What still waits for the store gives up, and lets go of its locks. So do
    // the replies that wait.
    shared.state.health().stop();
    shared.settler.stop();
    // Commit before exiting (a read-only server has nothing to commit).
    if !shared.read_only.load(Ordering::Relaxed) {
        let end = Instant::now() + shared.last_commit_limit;
        // All at once: a volume that hangs must not take the time of others.
        let commits: Vec<_> = slots
            .into_iter()
            .map(|slot| {
                // Also at the level `s3`: what was replayed and not committed yet.
                let has_some = |v: &Arc<ObjectVolume>| v.log().is_some() || v.needs_old_records();
                let logged = slot.volume().is_some_and(has_some);
                (start_last_commit(slot, end), logged)
            })
            .collect();
        let ends = (commits.iter()).map(|(c, logged)| end_last_commit(c, *logged, end));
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
            // The newest manifest shall say that nothing is missing, also if
            // the log is all that it has to say.
            if let Some(v) = slot.volume() {
                v.unmark(&fs);
            }
            let result = fs.numbers_are_stored();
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
/// `end`, what is not committed is lost, unless it is in the log of this node
/// (`logged`).
fn end_last_commit(
    committed: &mpsc::Receiver<Result<(), FsError>>,
    logged: bool,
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
    let rest = match logged {
        true => {
            "the changes that clients were told of are in the log of this node, and come back \
             if it starts again with the same log directory"
        }
        false => "what was not committed is lost",
    };
    eprintln!("shutdown: commit failed: {why}; {rest}");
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
    use crate::nfs4::StateId;
    use std::io::Error;

    #[test]
    fn what_changes_something_is_cached() {
        let fh = || Op::PutRootFh;
        let compound = |ops| Compound { tag: b"", ops };
        let stateid = || StateId {
            seqid: 0,
            other: [0; 12],
        };
        let read = Op::Read {
            stateid: stateid(),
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
        let write = Op::Write {
            stateid: stateid(),
            offset: 0,
            stable: 0,
            data: Vec::new(),
        };
        assert!(!must_cache(&compound(vec![fh(), commit.clone()])));
        assert!(must_cache(&compound(vec![fh(), write, commit])));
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
