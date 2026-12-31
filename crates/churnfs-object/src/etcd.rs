//! A [`CasLog`] in etcd, for stores without conditional create
//! (`docs/shared-object-design.md`, "Where metadata lives"; plan phase 5).
//!
//! Data objects stay in the object store, write-once under unique
//! names; only the logs (a volume's manifest log, the cluster's
//! namespace and controller logs) move to etcd. Entry `gen` of a log at
//! `dir` is the etcd key `<prefix>/<dir>/<gen:020>`, created with a
//! transaction that succeeds only if the key's create revision is 0.
//!
//! The client speaks etcd's JSON gateway (`POST /v3/kv/...`) over plain
//! HTTP/1.1, so it needs no gRPC stack. Which logs use etcd is a process
//! setting: [`open_log`] returns an etcd log when `CHURNFS_ETCD` names an
//! endpoint (`http://host:2379`), else an [`ObjectCasLog`].

use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use serde_json::{json, Value};

use crate::bucket::Bucket;
use crate::caslog::{CasError, CasLog, ObjectCasLog};
use crate::keys::gen_name;

/// etcd's default request size limit is 1.5 MiB; stay well below it.
pub const MAX_ENTRY: usize = 1024 * 1024;

/// The key prefix without `CHURNFS_ETCD_PREFIX`.
pub const DEFAULT_PREFIX: &str = "churnfs";

/// The default prefix when the project was called cownfs. Logs written
/// then are still there.
pub const OLD_DEFAULT_PREFIX: &str = "cownfs";

/// Connection settings for an etcd cluster (one endpoint is enough:
/// any member forwards to the leader).
#[derive(Clone, Debug)]
pub struct EtcdConfig {
    /// `host:port` of an etcd member.
    pub addr: String,
    /// Key prefix for every log (default `churnfs`), so several clusters
    /// can share one etcd.
    pub prefix: String,
    /// Where logs from before the rename may be: set only if `prefix` is
    /// the default and nobody chose it.
    pub old_prefix: Option<String>,
    pub timeout: Duration,
}

impl EtcdConfig {
    /// From an endpoint such as `http://etcd:2379` or `etcd:2379`.
    pub fn from_endpoint(endpoint: &str, prefix: &str) -> io::Result<Self> {
        let addr = endpoint
            .strip_prefix("http://")
            .unwrap_or(endpoint)
            .trim_end_matches('/');
        if endpoint.starts_with("https://") || addr.is_empty() || addr.contains('/') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("etcd endpoint {endpoint:?}: expected http://host:port"),
            ));
        }
        Ok(Self {
            addr: addr.to_string(),
            prefix: prefix.trim_matches('/').to_string(),
            old_prefix: None,
            timeout: Duration::from_secs(10),
        })
    }

    /// `CHURNFS_ETCD` (and `CHURNFS_ETCD_PREFIX`), if set.
    pub fn from_env() -> io::Result<Option<Self>> {
        match std::env::var("CHURNFS_ETCD") {
            Ok(e) if !e.is_empty() => {
                let prefix = std::env::var("CHURNFS_ETCD_PREFIX").ok();
                let mut cfg = Self::from_endpoint(&e, prefix.as_deref().unwrap_or(DEFAULT_PREFIX))?;
                if prefix.is_none() {
                    cfg.old_prefix = Some(OLD_DEFAULT_PREFIX.into());
                }
                Ok(Some(cfg))
            }
            _ => Ok(None),
        }
    }

    /// Refuse (an error) if there are logs from before the rename under
    /// `dir` (`""`: anywhere) and none under this prefix: starting with
    /// empty logs would look like an empty cluster, and a new volume would
    /// overwrite the old one's segments. Without an `old_prefix` nothing is
    /// asked.
    pub fn refuse_old_logs(&self, dir: &str) -> io::Result<()> {
        let Some(old) = &self.old_prefix else {
            return Ok(());
        };
        let under = |prefix: &str| match dir {
            "" => format!("{prefix}/"),
            _ => format!("{prefix}/{dir}/"),
        };
        let (old_dir, new_dir) = (under(old), under(&self.prefix));
        if self.holds_keys(&old_dir)? && !self.holds_keys(&new_dir)? {
            return Err(io::Error::other(format!(
                "etcd {} holds logs under {old_dir} and none under {new_dir}: the \
                 default prefix was {old} before the project was renamed. Set \
                 CHURNFS_ETCD_PREFIX={old} to use these logs, or \
                 CHURNFS_ETCD_PREFIX={} if this is a new cluster",
                self.addr, self.prefix
            )));
        }
        Ok(())
    }

    /// True if any key starts with `start`.
    fn holds_keys(&self, start: &str) -> io::Result<bool> {
        let v = self.call(
            "/v3/kv/range",
            &json!({
                "key": b64(start.as_bytes()),
                "range_end": b64(&prefix_end(start.as_bytes())),
                "limit": "1",
                "keys_only": true,
            }),
        )?;
        Ok(v["kvs"].as_array().is_some_and(|a| !a.is_empty()))
    }

    /// POST a JSON body to `path` of the gateway; the reply's JSON.
    fn call(&self, path: &str, body: &Value) -> io::Result<Value> {
        self.call_unnamed(path, body)
            .map_err(|e| io::Error::new(e.kind(), format!("etcd {}: {e}", self.addr)))
    }

    fn call_unnamed(&self, path: &str, body: &Value) -> io::Result<Value> {
        let addr = self
            .addr
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::other("no address"))?;
        let mut s = TcpStream::connect_timeout(&addr, self.timeout)?;
        s.set_read_timeout(Some(self.timeout))?;
        s.set_write_timeout(Some(self.timeout))?;
        let body = body.to_string();
        write!(
            s,
            "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            self.addr,
            body.len()
        )?;
        let mut raw = Vec::new();
        s.read_to_end(&mut raw)?;
        let (status, payload) = parse_http(&raw)?;
        let v: Value = serde_json::from_slice(&payload)
            .map_err(|e| io::Error::other(format!("{path}: bad reply: {e}")))?;
        if status != 200 {
            return Err(io::Error::other(format!("{path}: HTTP {status}: {v}")));
        }
        Ok(v)
    }
}

/// Status and body of an HTTP/1.1 response (Content-Length, chunked or
/// read-to-close).
fn parse_http(raw: &[u8]) -> io::Result<(u16, Vec<u8>)> {
    let bad = |m: &str| io::Error::other(format!("etcd: malformed HTTP reply: {m}"));
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| bad("no header end"))?;
    let head = std::str::from_utf8(&raw[..split]).map_err(|_| bad("header not UTF-8"))?;
    let mut body = raw[split + 4..].to_vec();
    let mut lines = head.split("\r\n");
    let status: u16 = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse().ok())
        .ok_or_else(|| bad("status line"))?;
    let mut chunked = false;
    for l in lines {
        let (k, v) = l.split_once(':').unwrap_or((l, ""));
        if k.eq_ignore_ascii_case("transfer-encoding") && v.trim().eq_ignore_ascii_case("chunked") {
            chunked = true;
        } else if k.eq_ignore_ascii_case("content-length") {
            let n: usize = v.trim().parse().map_err(|_| bad("content-length"))?;
            body.truncate(n);
        }
    }
    if chunked {
        let mut out = Vec::new();
        let mut rest = &body[..];
        loop {
            let eol = rest
                .windows(2)
                .position(|w| w == b"\r\n")
                .ok_or_else(|| bad("chunk size"))?;
            let size_str = std::str::from_utf8(&rest[..eol]).map_err(|_| bad("chunk size"))?;
            let size = usize::from_str_radix(size_str.split(';').next().unwrap().trim(), 16)
                .map_err(|_| bad("chunk size"))?;
            rest = &rest[eol + 2..];
            if size == 0 {
                break;
            }
            if rest.len() < size + 2 {
                return Err(bad("short chunk"));
            }
            out.extend_from_slice(&rest[..size]);
            rest = &rest[size + 2..];
        }
        body = out;
    }
    Ok((status, body))
}

fn b64(b: &[u8]) -> String {
    B64.encode(b)
}

fn unb64(v: &Value) -> io::Result<Vec<u8>> {
    let s = v.as_str().unwrap_or("");
    B64.decode(s)
        .map_err(|e| io::Error::other(format!("etcd: bad base64: {e}")))
}

/// The key after every key with prefix `p` (etcd's `range_end` idiom).
fn prefix_end(p: &[u8]) -> Vec<u8> {
    let mut e = p.to_vec();
    while let Some(last) = e.pop() {
        if last < 0xff {
            e.push(last + 1);
            return e;
        }
    }
    vec![0]
}

/// A [`CasLog`] whose entries are etcd keys.
pub struct EtcdCasLog {
    cfg: EtcdConfig,
    dir: String,
    /// `<prefix>/<dir>/`
    base: String,
}

impl EtcdCasLog {
    pub fn new(cfg: EtcdConfig, dir: &str) -> Self {
        let dir = dir.trim_matches('/').to_string();
        let base = format!("{}/{dir}/", cfg.prefix);
        Self { cfg, dir, base }
    }

    fn key(&self, gen: u64) -> String {
        format!("{}{}", self.base, gen_name(gen))
    }

    fn gen_of(&self, key: &[u8]) -> Option<u64> {
        let k = std::str::from_utf8(key).ok()?;
        crate::keys::parse_gen_name(k.strip_prefix(&self.base)?)
    }

    /// Range `[key(from), end of the log)`, newest first if `newest`.
    fn range(
        &self,
        from: u64,
        limit: Option<u64>,
        newest: bool,
    ) -> io::Result<Vec<(u64, Vec<u8>)>> {
        let mut req = json!({
            "key": b64(self.key(from).as_bytes()),
            "range_end": b64(&prefix_end(self.base.as_bytes())),
        });
        if let Some(l) = limit {
            req["limit"] = json!(l.to_string());
        }
        if newest {
            req["sort_order"] = json!("DESCEND");
            req["sort_target"] = json!("KEY");
        }
        let v = self.cfg.call("/v3/kv/range", &req)?;
        let mut out = Vec::new();
        for kv in v["kvs"].as_array().into_iter().flatten() {
            let key = unb64(&kv["key"])?;
            if let Some(g) = self.gen_of(&key) {
                out.push((g, unb64(&kv["value"])?));
            }
        }
        Ok(out)
    }
}

impl CasLog for EtcdCasLog {
    fn append(&self, gen: u64, bytes: &[u8]) -> Result<(), CasError> {
        if bytes.len() > MAX_ENTRY {
            return Err(CasError::Io(io::Error::other(format!(
                "{}: entry of {} bytes exceeds the etcd limit of {MAX_ENTRY}",
                self.key(gen),
                bytes.len()
            ))));
        }
        let key = b64(self.key(gen).as_bytes());
        let txn = json!({
            "compare": [{
                "key": key, "target": "CREATE", "result": "EQUAL", "create_revision": "0"
            }],
            "success": [{ "request_put": { "key": key, "value": b64(bytes) } }],
            "failure": [{ "request_range": { "key": key } }],
        });
        let v = match self.cfg.call("/v3/kv/txn", &txn) {
            Ok(v) => v,
            Err(e) => {
                // The outcome is unknown: our own bytes there mean our
                // put took effect and the reply was lost.
                return match self.get(gen) {
                    Ok(Some(existing)) if existing == bytes => Ok(()),
                    Ok(Some(_)) => Err(CasError::Exists),
                    _ => Err(CasError::Io(e)),
                };
            }
        };
        if v["succeeded"].as_bool() == Some(true) {
            return Ok(());
        }
        let existing = v["responses"][0]["response_range"]["kvs"][0]["value"].clone();
        if unb64(&existing)? == bytes {
            Ok(())
        } else {
            Err(CasError::Exists)
        }
    }

    fn head(&self, from: u64) -> io::Result<Option<(u64, Vec<u8>)>> {
        let head = self.range(from, Some(1), true)?.into_iter().next();
        if head.is_none() && from == 0 {
            // Every log is created after a look at its head, so no log
            // gets a second beginning, whichever volume it belongs to.
            self.cfg.refuse_old_logs(&self.dir)?;
        }
        Ok(head)
    }

    fn get(&self, gen: u64) -> io::Result<Option<Vec<u8>>> {
        let v = self.cfg.call(
            "/v3/kv/range",
            &json!({ "key": b64(self.key(gen).as_bytes()) }),
        )?;
        match v["kvs"].as_array().and_then(|a| a.first()) {
            Some(kv) => unb64(&kv["value"]).map(Some),
            None => Ok(None),
        }
    }

    fn generations(&self, from: u64) -> io::Result<Vec<u64>> {
        let req = json!({
            "key": b64(self.key(from).as_bytes()),
            "range_end": b64(&prefix_end(self.base.as_bytes())),
            "keys_only": true,
        });
        let v = self.cfg.call("/v3/kv/range", &req)?;
        let mut out: Vec<u64> = Vec::new();
        for kv in v["kvs"].as_array().into_iter().flatten() {
            if let Some(g) = self.gen_of(&unb64(&kv["key"])?) {
                out.push(g);
            }
        }
        out.sort_unstable();
        Ok(out)
    }

    fn trim_below(&self, gen: u64) -> io::Result<u64> {
        if gen == 0 {
            return Ok(0);
        }
        // One range delete is atomic, so what remains is a suffix.
        let v = self.cfg.call(
            "/v3/kv/deleterange",
            &json!({
                "key": b64(self.key(0).as_bytes()),
                "range_end": b64(self.key(gen).as_bytes()),
            }),
        )?;
        Ok(v["deleted"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .or_else(|| v["deleted"].as_u64())
            .unwrap_or(0))
    }
}

static OVERRIDE: RwLock<Option<Option<EtcdConfig>>> = RwLock::new(None);
static FROM_ENV: OnceLock<Option<EtcdConfig>> = OnceLock::new();

/// Make [`open_log`] use etcd (`Some`) or the object store (`None`) in
/// this process, whatever `CHURNFS_ETCD` says.
pub fn set_log_backend(cfg: Option<EtcdConfig>) {
    *OVERRIDE.write().unwrap() = Some(cfg);
}

/// The etcd settings [`open_log`] uses, if any.
pub fn log_backend() -> Option<EtcdConfig> {
    if let Some(o) = OVERRIDE.read().unwrap().as_ref() {
        return o.clone();
    }
    FROM_ENV
        .get_or_init(|| match EtcdConfig::from_env() {
            Ok(c) => c,
            Err(e) => {
                eprintln!("CHURNFS_ETCD ignored: {e}");
                None
            }
        })
        .clone()
}

/// [`EtcdConfig::refuse_old_logs`] for the logs a program is about to
/// open: fail before anything is written. Nothing without etcd.
pub fn refuse_old_logs(dirs: &[&str]) -> io::Result<()> {
    if let Some(cfg) = log_backend() {
        for dir in dirs {
            cfg.refuse_old_logs(dir)?;
        }
    }
    Ok(())
}

/// The log at `dir`: in etcd if this process uses etcd, else objects
/// under `dir` in `bucket`.
pub fn open_log(bucket: Arc<dyn Bucket>, dir: &str) -> Box<dyn CasLog> {
    open_log_within(bucket, dir, None)
}

/// [`open_log`] with another limit for each step (connect, send, receive)
/// of a call to etcd. For objects the limits of `bucket` hold.
pub fn open_log_within(
    bucket: Arc<dyn Bucket>,
    dir: &str,
    timeout: Option<Duration>,
) -> Box<dyn CasLog> {
    match log_backend() {
        Some(mut cfg) => {
            if let Some(t) = timeout {
                cfg.timeout = t;
            }
            Box::new(EtcdCasLog::new(cfg, dir))
        }
        None => Box::new(ObjectCasLog::new(bucket, dir)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_bodies() {
        let r = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}junk";
        assert_eq!(parse_http(r).unwrap(), (200, b"{}".to_vec()));
        let r = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\n{\"a\r\n4\r\n\":1}\r\n0\r\n\r\n";
        assert_eq!(parse_http(r).unwrap(), (200, b"{\"a\":1}".to_vec()));
    }

    #[test]
    fn keys_and_ranges() {
        let cfg = EtcdConfig::from_endpoint("http://etcd:2379", "/churnfs/").unwrap();
        assert_eq!(cfg.addr, "etcd:2379");
        let log = EtcdCasLog::new(cfg, "r/vol/v/manifest");
        let k = log.key(7);
        assert!(k.starts_with("churnfs/r/vol/v/manifest/"));
        assert_eq!(log.gen_of(k.as_bytes()), Some(7));
        assert_eq!(log.gen_of(b"churnfs/r/other/00000000000000000007"), None);
        assert_eq!(prefix_end(b"a/"), b"a0".to_vec());
        assert!(EtcdConfig::from_endpoint("https://x:1", "p").is_err());
    }
}
