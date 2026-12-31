//! Connections: listeners, admission by export rule, the duplicate request
//! cache and the RPC framing around each COMPOUND.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;

use super::{ServerError, Session, Shared};
use crate::exports::{self, ExportRule};
use crate::nfs4::{
    encode_compound, Compound, NfsError, NFS4ERR_BADXDR, NFS4ERR_NOTSUPP, NFS4ERR_SERVERFAULT,
    NFS4_OK,
};
use crate::perm::Cred;
use crate::rpc::{self, Call, RecordReader, RpcError};

/// Maximum entries in the per-connection duplicate request cache.
const DRC_CAPACITY: usize = 32;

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
    let client_addr = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    let mut rr = RecordReader::new();
    let mut session = Session::new(shared, client_addr, export);
    let mut buf = [0u8; 64 * 1024];
    let debug_rpc = std::env::var("CHURNFS_DEBUG_RPC").is_ok();
    loop {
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
            stream.write_all(&reply)?;
        }
    }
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

pub(super) fn op_name(op: u32) -> &'static str {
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
    let results = match call.proc {
        crate::rpc::PROC_NULL => rpc::encode_reply(call.xid, &[]),
        crate::rpc::PROC_COMPOUND => {
            // R5: duplicate request cache. A retransmitted RPC carries the
            // same xid; return the cached reply instead of re-executing
            // (non-idempotent ops like CREATE/REMOVE must not run twice).
            // The same xid from another caller is another call.
            let same =
                |(xid, cred, _): &&(u32, Cred, Vec<u8>)| *xid == call.xid && *cred == session.cred;
            if let Some((_, _, cached)) = session.drc.iter().find(same) {
                return cached.clone();
            }
            let (overall, payload) = match Compound::decode(&mut params) {
                Ok(c) => {
                    let res = session.run(&c);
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
                Err(NfsError::BadOp(n)) => {
                    if debug_rpc {
                        eprintln!("OPS [?] decode error: BadOp({n})");
                    }
                    (NFS4ERR_NOTSUPP, encode_compound(b"", NFS4ERR_NOTSUPP, &[]))
                }
                Err(NfsError::Xdr(e)) => {
                    if debug_rpc {
                        eprintln!("OPS [?] decode error: Xdr({e:?})");
                    }
                    (NFS4ERR_BADXDR, encode_compound(b"", NFS4ERR_BADXDR, &[]))
                }
                Err(e) => {
                    if debug_rpc {
                        eprintln!("OPS [?] decode error: {e:?}");
                    }
                    (
                        NFS4ERR_SERVERFAULT,
                        encode_compound(b"", NFS4ERR_SERVERFAULT, &[]),
                    )
                }
            };
            let _ = overall;
            rpc::encode_reply(call.xid, &payload)
        }

        _ => rpc::encode_reply(call.xid, &[]),
    };
    let framed = rpc::frame_record(&results);
    // R5: cache the framed COMPOUND reply for duplicate detection.
    if call.proc == crate::rpc::PROC_COMPOUND {
        if session.drc.len() >= DRC_CAPACITY {
            session.drc.pop_front();
        }
        let cred = session.cred.clone();
        session.drc.push_back((call.xid, cred, framed.clone()));
    }
    framed
}

/// Accept connections on `listener` until `stop` is set, passing each
/// accepted stream (switched back to blocking) to `handle`. The listener is
/// polled non-blocking, so `stop` is noticed within ~10 ms.
pub(super) fn accept_until(
    listener: &TcpListener,
    stop: &std::sync::atomic::AtomicBool,
    mut handle: impl FnMut(TcpStream),
) -> Result<(), ServerError> {
    use std::sync::atomic::Ordering;
    listener.set_nonblocking(true).map_err(ServerError::Io)?;
    while !stop.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((s, _)) => {
                // Accepted sockets inherit non-blocking from the listener.
                let _ = s.set_nonblocking(false);
                handle(s);
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(std::time::Duration::from_millis(10));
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
        }
    })
}

/// Run the server on an already-bound `listener`, spawning one thread per
/// connection. Filesystem and NFSv4 state are shared across connections.
/// Handles SIGTERM/SIGINT gracefully: stops accepting, drains connections
/// (30s timeout), commits, then returns.
pub fn serve_concurrent(listener: TcpListener, shared: Shared) -> Result<(), ServerError> {
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    serve_concurrent_until(listener, shared, stop)
}

/// [`serve_concurrent`] that also shuts down (drain, commit, return) once
/// `stop` is set, e.g. by an embedding application or a test harness.
/// On return, this function and its connection threads hold no `Shared`
/// clone.
pub fn serve_concurrent_until(
    listener: TcpListener,
    shared: Shared,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> Result<(), ServerError> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let active = std::sync::Arc::new(AtomicUsize::new(0));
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

    accept_until(&listener, &shutdown, |s| {
        // A refused client gets no thread and does not count.
        let Some(export) = admit(&s, &shared) else {
            return;
        };
        // Connection limit: refuse if too many active.
        if active.load(Ordering::Relaxed) >= 1000 {
            eprintln!("connection limit reached, refusing");
            return;
        }
        let shared = shared.clone();
        let active = active.clone();
        active.fetch_add(1, Ordering::Relaxed);
        std::thread::spawn(move || {
            // Set read timeout: idle connections are closed.
            let _ = s.set_read_timeout(Some(std::time::Duration::from_secs(300)));
            let _ = serve_connection(s, &shared, export);
            active.fetch_sub(1, Ordering::Relaxed);
        });
    })?;
    eprintln!("shutdown requested, draining...");

    // Drain active connections (30s timeout).
    let start = std::time::Instant::now();
    while active.load(Ordering::Relaxed) > 0 {
        if start.elapsed().as_secs() > 30 {
            eprintln!("shutdown: timeout waiting for connections");
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }

    // Commit before exiting (a read-only server has nothing to commit).
    if !shared.read_only.load(Ordering::Relaxed) {
        for slot in shared.slots.all() {
            if let Ok(mut fs) = slot.fs.write() {
                if let Err(e) = fs.commit() {
                    eprintln!("shutdown: commit failed: {e:?}");
                } else {
                    eprintln!("shutdown: committed");
                }
            }
        }
    }
    eprintln!("shutdown complete");
    Ok(())
}

/// Run the server on `addr` (e.g. "127.0.0.1:2049"), one thread per
/// connection. Returns when the listener errors.
pub fn serve(addr: &str, shared: Shared) -> Result<(), ServerError> {
    serve_concurrent(TcpListener::bind(addr)?, shared)
}
