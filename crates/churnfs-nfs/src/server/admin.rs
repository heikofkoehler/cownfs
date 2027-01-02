//! The admin port: metrics, health, status, volume moves and snapshots.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;

use churnfs_object::manifest::utc;

use super::conn::accept_until;
use super::{ServerError, Shared};
use crate::admin_client::{FORWARDED, NOT_HERE};

/// Serve metrics/health HTTP endpoint on the given address.
/// Runs in the calling thread (spawn it for background).
pub fn serve_metrics(addr: &str, shared: &Shared) -> Result<(), ServerError> {
    serve_metrics_until(addr, shared, &std::sync::atomic::AtomicBool::new(false))
}

/// [`serve_metrics`] that also returns once `stop` is set.
pub fn serve_metrics_until(
    addr: &str,
    shared: &Shared,
    stop: &std::sync::atomic::AtomicBool,
) -> Result<(), ServerError> {
    let listener = std::net::TcpListener::bind(addr).map_err(ServerError::Io)?;
    let local = listener.local_addr().map_err(ServerError::Io)?;
    // Judged by the address the port is bound to, not by the caller's: a
    // proxy or port forward makes a remote caller look local.
    let loopback = local.ip().to_canonical().is_loopback();
    eprintln!("metrics on http://{local}/metrics");
    if !loopback && shared.admin_token.is_none() {
        eprintln!(
            "admin: POST is refused on {local}: not a loopback address and no --admin-token-file"
        );
    }
    // Each connection has its own thread, so an idle one holds up nobody.
    // The scope ends them all before this function returns.
    let slots = Arc::new(());
    std::thread::scope(|scope| {
        accept_until(&listener, stop, |s| {
            let slot = Arc::clone(&slots);
            if Arc::strong_count(&slots) > ADMIN_MAX_CONNS + 1 {
                return;
            }
            // If no thread can be started, the connection is closed.
            let _ = std::thread::Builder::new().spawn_scoped(scope, move || {
                let _slot = slot;
                handle_metrics_request(s, shared, loopback);
            });
        })
    })
}

/// Admin port limits: connections at a time, request size, and the time a
/// client has to send its request (and to take each part of the answer).
const ADMIN_MAX_CONNS: usize = 64;
const ADMIN_MAX_REQUEST: usize = 8192;
const ADMIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Read a request up to the end of its headers or of the stream. None:
/// too slow, too large or failed; the connection is closed unanswered.
fn read_admin_request(s: &mut TcpStream) -> Option<String> {
    let deadline = std::time::Instant::now() + ADMIN_TIMEOUT;
    let mut req = Vec::new();
    let mut buf = [0u8; 1024];
    while !req.windows(4).any(|w| w == b"\r\n\r\n") {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() || req.len() >= ADMIN_MAX_REQUEST {
            return None;
        }
        s.set_read_timeout(Some(left)).ok()?;
        match s.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => req.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return None,
        }
    }
    Some(String::from_utf8_lossy(&req).into_owned())
}

/// The value of the first header of `req` with this name.
fn header<'a>(req: &'a str, name: &str) -> Option<&'a str> {
    req.split("\r\n")
        .skip(1)
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.split_once(':'))
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.trim())
}

/// Whether the first Authorization header of `req` is `Bearer <token>`.
fn has_token(req: &str, token: &str) -> bool {
    let given = header(req, "authorization")
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map_or("", |(_, given)| given.trim());
    // Look at every byte, so the time taken does not tell how many match.
    given.len() == token.len()
        && given
            .bytes()
            .zip(token.bytes())
            .fold(0, |diff, (a, b)| diff | (a ^ b))
            == 0
}

/// Those of a call for snapshots, its own or another node's.
fn status_line(status: u16) -> &'static str {
    match status {
        200 => "200 OK",
        400 => "400 Bad Request",
        404 => "404 Not Found",
        409 => "409 Conflict",
        NOT_HERE => "421 Misdirected Request",
        500 => "500 Internal Server Error",
        503 => "503 Service Unavailable",
        507 => "507 Insufficient Storage",
        _ => "502 Bad Gateway",
    }
}

/// Answer one metrics/health/admin HTTP request. A POST needs the admin
/// token if there is one, and a loopback address otherwise.
fn handle_metrics_request(mut s: TcpStream, shared: &Shared, loopback: bool) {
    let _ = s.set_write_timeout(Some(ADMIN_TIMEOUT));
    let Some(req) = read_admin_request(&mut s) else {
        return;
    };
    let post = req.starts_with("POST ");
    let token = shared.admin_token.as_deref();
    let mut extra = "";
    let (status, ctype, body) = if post && token.is_some_and(|t| !has_token(&req, t)) {
        extra = "WWW-Authenticate: Bearer\r\n";
        (
            "401 Unauthorized",
            "text/plain",
            "admin token needed\n".to_string(),
        )
    } else if post && token.is_none() && !loopback {
        let why = "POST needs a loopback address or --admin-token-file\n";
        ("403 Forbidden", "text/plain", why.to_string())
    } else if req.starts_with("GET /metrics") {
        let mut text = shared.metrics.render(&shared.connections, &shared.throttle);
        crate::metrics::render_waits(shared.state.health(), &mut text);
        crate::metrics::render_drc(&shared.drc, &mut text);
        if shared.uses_a_bucket() {
            crate::metrics::render_local(&shared.local, &mut text);
        }
        churnfs_object::StoreStats::global().render(&mut text);
        crate::metrics::render_compactions(&mut text);
        if let Some(cache) = churnfs_object::process_cache() {
            cache.render(&mut text);
        }
        if let Some(lease) = shared.lease.as_ref().and_then(|l| l.upgrade()) {
            crate::metrics::render_log(&lease, &mut text);
        }
        crate::metrics::render_volumes(&shared.slots.all(), &mut text);
        ("200 OK", "text/plain", text)
    } else if req.starts_with("GET /status") {
        ("200 OK", "text/plain", render_status(shared))
    } else if req.starts_with("GET /healthz") {
        // Always ok: without the log the server is slower, and not wrong.
        let text = match shared.local.trouble() {
            None => "ok\n".to_string(),
            Some(why) => format!("ok\n{why}\n"),
        };
        ("200 OK", "text/plain", text)
    } else if let (Some(rest), Some(handoff)) =
        (req.strip_prefix("POST /handoff?to="), &shared.admin_handoff)
    {
        let to = rest.split([' ', '&', '\r', '\n']).next().unwrap_or("");
        match handoff(to) {
            Ok(msg) => ("200 OK", "text/plain", format!("{msg}\n")),
            Err(e) => ("409 Conflict", "text/plain", format!("{e}\n")),
        }
    } else if let (Some(rest), Some(mv)) = (req.strip_prefix("POST /move?"), &shared.admin_move) {
        let query = rest.split([' ', '\r', '\n']).next().unwrap_or("");
        let param = |k: &str| {
            query
                .split('&')
                .find_map(|kv| kv.strip_prefix(k).and_then(|v| v.strip_prefix('=')))
                .unwrap_or("")
        };
        match mv(param("volume"), param("to")) {
            Ok(msg) => ("200 OK", "text/plain", format!("{msg}\n")),
            Err(e) => ("409 Conflict", "text/plain", format!("{e}\n")),
        }
    } else if let Some(rest) = req.strip_prefix("POST /snapshot/") {
        let target = rest.split([' ', '\r', '\n']).next().unwrap_or("");
        let forwarded = header(&req, FORWARDED).is_some();
        let (status, text) = super::snapshots::handle(target, forwarded, shared);
        (status_line(status), "text/plain", text)
    } else {
        ("404 Not Found", "text/plain", "not found\n".to_string())
    };
    let _ = s.write_all(
        format!(
            "HTTP/1.1 {status}\r\n{extra}Content-Type: {ctype}\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    );
}

/// Render operational diagnostics (P7): filesystem generation, space,
/// deferred-free queue depth, and commit counts. Plain `key value` text
/// for curl/jq-friendly inspection; /metrics stays Prometheus-formatted.
/// A cluster node says instead how many volumes it serves, and may serve.
fn render_status(shared: &Shared) -> String {
    let mut out = String::new();
    if shared.cluster.is_some() {
        let (open, max) = (shared.slots.len(), shared.slots.max());
        out.push_str(&format!("churnfs_volumes {open}\n"));
        out.push_str(&format!("churnfs_max_volumes {max}\n"));
    }
    let slot = shared.single();
    match slot.as_ref().map(|s| s.fs.read()) {
        None => {}
        Some(Ok(fs)) => {
            let (q0, q1) = fs.deferred_queue_depth();
            out.push_str(&format!("churnfs_generation {}\n", fs.generation()));
            out.push_str(&format!("churnfs_block_count {}\n", fs.block_count()));
            out.push_str(&format!("churnfs_free_blocks {}\n", fs.free_block_count()));
            out.push_str(&format!("churnfs_deferred_q0 {q0}\n"));
            out.push_str(&format!("churnfs_deferred_q1 {q1}\n"));
            out.push_str(&format!("churnfs_sync_count {}\n", fs.sync_count()));
        }
        Some(Err(_)) => out.push_str("churnfs_fs_lock_poisoned 1\n"),
    }
    out.push_str(&format!(
        "churnfs_read_only {}\n",
        shared.read_only.load(std::sync::atomic::Ordering::Relaxed) as u8
    ));
    if shared.uses_a_bucket() {
        out.push_str(&format!("churnfs_durability {}\n", shared.local.describe()));
    }
    render_losses(shared, &mut out);
    out
}

/// What of the volumes here may be lost, and what the log of this node is waiting
/// for. A line for each, and none if there is nothing to say.
fn render_losses(shared: &Shared, out: &mut String) {
    let slots = shared.slots.all();
    let mut lines: Vec<String> = (slots.iter())
        .filter_map(|slot| {
            let volume = slot.volume()?;
            let loss = volume.loss()?;
            let (at, kept) = (utc(loss.at), utc(loss.kept));
            Some(format!(
                "loss {}: at \"{at}\", kept \"{kept}\", node {}, open {}\n",
                volume.vol_id(),
                loss.node,
                u8::from(loss.open)
            ))
        })
        .collect();
    lines.sort_unstable();
    out.extend(lines);
    let Some(lease) = shared.lease.as_ref().and_then(|l| l.upgrade()) else {
        return;
    };
    for (vol, refusal) in lease.refused() {
        out.push_str(&format!("refused {vol}: {}\n", refusal.why));
    }
    if let Some(why) = lease.log_not_used() {
        out.push_str(&format!("log_not_used {why}\n"));
    }
    let holders: Vec<String> = lease.holders().iter().map(|v| v.to_string()).collect();
    if !holders.is_empty() {
        out.push_str(&format!("log_oldest_segment {}\n", holders.join(" ")));
    }
}
