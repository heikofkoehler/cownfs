//! S3-compatible object stores, via the `object_store` crate.
//!
//! [`S3Bucket`] is the [`Bucket`](crate::Bucket) of object volumes.
//!
//! [`S3ObjectDevice`] is the earlier prototype, for tests: a
//! [`BlockDevice`] with one object per 4 KiB block at
//! `<prefix>/blocks/<n:020>`. The engine is synchronous, so a small Tokio
//! runtime bridges the async client: every `write_block` awaits its
//! PUT before returning, which is what makes the commit protocol's
//! ordering (data PUTs complete before the slot PUT) hold. A missing
//! object reads as a zero block (sparse).
//!
//! `write_many` issues its PUTs concurrently; single-block writes are
//! sequential. Fault injection and the operation recorder mirror
//! [`FileDevice`] / [`MemObjectDevice`].

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::block::{BlockDevice, FaultInjector, RecordedOp};
use churnfs_core::health::unavailable;
use churnfs_core::{Block, BLOCK_SIZE};
use futures::future::join_all;
use futures::{stream, StreamExt, TryStreamExt};
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, S3ConditionalPut};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use object_store::path::Path as ObjPath;
use object_store::{
    ClientOptions, GetOptions, ObjectStore, PutMode, PutOptions, PutPayload, PutResult,
    RetryConfig, UpdateVersion,
};
use tokio::runtime::Runtime;

use crate::bucket::copy_error;
use crate::volume::once_a_minute;
use crate::{block_key, CreateError, ETag, Fetched, ObjectMeta, ReplaceError};

/// A [`BlockDevice`] backed by an S3-compatible bucket.
pub struct S3ObjectDevice {
    blocks: u64,
    prefix: String,
    store: Arc<dyn ObjectStore>,
    rt: Runtime,
    faults: Mutex<Option<FaultInjector>>,
    reorder_buf: Mutex<Vec<(u64, Block)>>,
    recorder: Mutex<Option<Arc<Mutex<Vec<RecordedOp>>>>>,
}

/// A write prepared by [`S3ObjectDevice::prepare`]: either a PUT to
/// execute or a reorder-buffered write (already stashed).
enum Prepared {
    Put(ObjPath, Vec<u8>),
    Buffered,
}

impl S3ObjectDevice {
    /// Connect to an S3-compatible endpoint (MinIO, GCS via its S3
    /// interop API, AWS). `endpoint` is e.g. `http://127.0.0.1:9000`
    /// for a local MinIO. HTTP is allowed (needed for local MinIO).
    /// The bucket must already exist.
    pub fn connect(
        endpoint: &str,
        bucket: &str,
        prefix: &str,
        region: &str,
        access_key: &str,
        secret_key: &str,
        blocks: u64,
    ) -> io::Result<Self> {
        let store = AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_bucket_name(bucket)
            .with_region(region)
            .with_access_key_id(access_key)
            .with_secret_access_key(secret_key)
            .with_allow_http(true)
            .build()
            .map_err(io::Error::other)?;
        Ok(Self::from_store(Arc::new(store), prefix, blocks))
    }

    /// Build over an already-constructed store (tests, custom config).
    pub fn from_store(store: Arc<dyn ObjectStore>, prefix: &str, blocks: u64) -> Self {
        Self {
            blocks,
            prefix: prefix.to_string(),
            store,
            rt: Runtime::new().expect("tokio runtime for object store"),
            faults: Mutex::new(None),
            reorder_buf: Mutex::new(Vec::new()),
            recorder: Mutex::new(None),
        }
    }

    /// A fresh device handle over the same store and prefix — models a
    /// second process opening the same bucket.
    pub fn reopen(&self) -> Self {
        Self::from_store(Arc::clone(&self.store), &self.prefix, self.blocks)
    }

    fn key(&self, n: u64) -> ObjPath {
        ObjPath::from(block_key(&self.prefix, n))
    }

    /// Bounds-check, record, and apply fault injection to one write.
    /// Returns the PUT to execute, or Buffered for reorder mode.
    fn prepare(&self, n: u64, buf: &Block) -> io::Result<Prepared> {
        if n >= self.blocks {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "block number out of range",
            ));
        }
        if let Some(rec) = self.recorder.lock().unwrap().clone() {
            rec.lock().unwrap().push(RecordedOp::Write {
                block: n,
                data: *buf,
            });
        }
        let mut faults = self.faults.lock().unwrap();
        match faults.as_mut() {
            None => Ok(Prepared::Put(self.key(n), buf.to_vec())),
            Some(f) if f.reorder_writes => {
                self.reorder_buf.lock().unwrap().push((n, *buf));
                Ok(Prepared::Buffered)
            }
            Some(f) => {
                if let Some(torn_bytes) = f.torn_write_bytes {
                    let nb = torn_bytes.min(BLOCK_SIZE);
                    Ok(Prepared::Put(self.key(n), buf[..nb].to_vec()))
                } else if f.bit_flip_prob > 0.0 {
                    let mut data = *buf;
                    // Same deterministic PRNG as FileDevice.
                    let seed = n.wrapping_mul(0x9e3779b97f4a7c15);
                    let r = ((seed >> 33) as f64) / (u64::MAX as f64);
                    if r < f.bit_flip_prob {
                        let bit = (seed % (BLOCK_SIZE as u64 * 8)) as usize;
                        data[bit / 8] ^= 1 << (bit % 8);
                    }
                    Ok(Prepared::Put(self.key(n), data.to_vec()))
                } else {
                    Ok(Prepared::Put(self.key(n), buf.to_vec()))
                }
            }
        }
    }

    fn put_one(&self, path: ObjPath, data: Vec<u8>) -> io::Result<()> {
        self.rt
            .block_on(self.store.put(&path, PutPayload::from(data)))
            .map_err(io::Error::other)?;
        Ok(())
    }
}

impl BlockDevice for S3ObjectDevice {
    fn block_count(&self) -> u64 {
        self.blocks
    }

    fn read_block(&self, n: u64, buf: &mut Block) -> io::Result<()> {
        if self
            .faults
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|f| f.fail_reads)
        {
            return Err(io::Error::other("injected EIO on read"));
        }
        if n >= self.blocks {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "block number out of range",
            ));
        }
        buf.fill(0);
        match self.rt.block_on(self.store.get(&self.key(n))) {
            Ok(res) => {
                let bytes = self.rt.block_on(res.bytes()).map_err(io::Error::other)?;
                let len = bytes.len().min(BLOCK_SIZE);
                buf[..len].copy_from_slice(&bytes[..len]);
                Ok(())
            }
            // Missing object = sparse zero block.
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(io::Error::other(e)),
        }
    }

    fn write_block(&self, n: u64, buf: &Block) -> io::Result<()> {
        match self.prepare(n, buf)? {
            Prepared::Put(path, data) => self.put_one(path, data),
            Prepared::Buffered => Ok(()),
        }
    }

    fn write_many(&self, blocks: &[(u64, Block)]) -> io::Result<()> {
        let mut puts = Vec::with_capacity(blocks.len());
        for (n, buf) in blocks {
            if let Prepared::Put(path, data) = self.prepare(*n, buf)? {
                puts.push((path, data));
            }
        }
        if !puts.is_empty() {
            let store = Arc::clone(&self.store);
            let futs = puts.into_iter().map(|(path, data)| {
                let store = Arc::clone(&store);
                async move { store.put(&path, PutPayload::from(data)).await }
            });
            let results = self.rt.block_on(join_all(futs));
            for r in results {
                r.map_err(io::Error::other)?;
            }
        }
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        let (fail_sync, latency_ms, reorder) = {
            let faults = self.faults.lock().unwrap();
            match faults.as_ref() {
                Some(f) => (f.fail_sync, f.sync_latency_ms, f.reorder_writes),
                None => (false, None, false),
            }
        };
        if fail_sync {
            return Err(io::Error::other("injected EIO on sync"));
        }
        if let Some(ms) = latency_ms {
            std::thread::sleep(std::time::Duration::from_millis(ms));
        }
        if reorder {
            let buffered = std::mem::take(&mut *self.reorder_buf.lock().unwrap());
            // Reverse order: superblock (written last) lands first.
            for (n, buf) in buffered.into_iter().rev() {
                self.put_one(self.key(n), buf.to_vec())?;
            }
        }
        // PUTs are durable on acknowledgment; nothing else to flush.
        if let Some(rec) = self.recorder.lock().unwrap().clone() {
            rec.lock().unwrap().push(RecordedOp::Sync);
        }
        Ok(())
    }

    fn set_faults(&self, faults: FaultInjector) {
        *self.faults.lock().unwrap() = Some(faults);
    }

    fn clear_faults(&self) {
        *self.faults.lock().unwrap() = None;
    }

    fn arm_recorder(&self) {
        *self.recorder.lock().unwrap() = Some(Arc::new(Mutex::new(Vec::new())));
    }

    fn recorder_handle(&self) -> Option<Arc<Mutex<Vec<RecordedOp>>>> {
        self.recorder.lock().unwrap().clone()
    }

    fn take_recording(&self) -> Vec<RecordedOp> {
        match self.recorder.lock().unwrap().take() {
            Some(arc) => Arc::try_unwrap(arc)
                .map(|m| m.into_inner().unwrap())
                .unwrap_or_else(|arc| arc.lock().unwrap().clone()),
            None => Vec::new(),
        }
    }
}

/// A [`crate::Bucket`] on an S3-compatible store via `object_store`.
/// Conditional create is `If-None-Match: *` (`PutMode::Create`),
/// conditional replace is `If-Match: <etag>` (`PutMode::Update`).
pub struct S3Bucket {
    store: Arc<dyn ObjectStore>,
    /// For messages. None after [`S3Bucket::from_store`].
    name: Option<String>,
    rt: Runtime,
    /// See [`Limits::call_timeout`].
    call_timeout: Option<Duration>,
    /// See [`Limits::read_timeout`].
    read_timeout: Duration,
    /// When refused credentials, and other trouble, were last reported.
    noted: Mutex<[Option<Instant>; 2]>,
}

/// How long an [`S3Bucket`] tries. The defaults suit data. Heartbeats and
/// leases need an answer within their own timing: give them a handle of
/// their own with a `call_timeout`.
///
/// A write that ran out of time may still take effect, even later.
#[derive(Debug, Clone)]
pub struct Limits {
    /// To open a connection.
    pub connect_timeout: Duration,
    /// For one request, from connecting to the last byte of the reply. A
    /// read is then repeated; so is a write that is safe to send twice.
    pub attempt_timeout: Duration,
    /// No repeat of a request starts later than this.
    pub retry_timeout: Duration,
    /// Repeats of one request.
    pub max_retries: usize,
    /// For a whole call with all repeats, pauses, pages of a listing and the
    /// fetching of role credentials. After it the call fails with
    /// `TimedOut`. For `delete_many` it holds per 1,000 keys.
    pub call_timeout: Option<Duration>,
    /// As `call_timeout`, for reads of one object. A request of a client
    /// waits for it, so it must be far below the lease of the clients (90 s).
    pub read_timeout: Duration,
}

impl Default for Limits {
    /// Mostly the S3 client's own defaults. A call that fails after them is
    /// repeated by the caller, who can see meanwhile whether it still has a
    /// purpose, so it fails sooner than theirs.
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            attempt_timeout: Duration::from_secs(30),
            retry_timeout: Duration::from_secs(60),
            max_retries: RetryConfig::default().max_retries,
            call_timeout: None,
            read_timeout: Duration::from_secs(30),
        }
    }
}

impl Limits {
    /// The defaults, or what `CHURNFS_S3_ATTEMPT_SECS`, `_RETRY_SECS` and
    /// `_READ_SECS` say.
    pub(crate) fn from_vars(var: impl Fn(&str) -> Option<String>) -> io::Result<Self> {
        let mut limits = Self::default();
        for (name, limit, max) in [
            ("CHURNFS_S3_ATTEMPT_SECS", &mut limits.attempt_timeout, 600),
            ("CHURNFS_S3_RETRY_SECS", &mut limits.retry_timeout, 600),
            // See `read_timeout`.
            ("CHURNFS_S3_READ_SECS", &mut limits.read_timeout, 60),
        ] {
            let Some(v) = var(name).filter(|v| !v.is_empty()) else {
                continue;
            };
            *limit = match v.parse() {
                Ok(secs) if (1..=max).contains(&secs) => Duration::from_secs(secs),
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("{name} must be a number of seconds from 1 to {max}, not '{v}'"),
                    ))
                }
            };
        }
        Ok(limits)
    }
}

/// Pauses between the attempts of a create that S3 answers with 409.
const CONFLICT_PAUSES_MS: [u64; 4] = [50, 100, 200, 400];

/// The most keys S3 takes in one batch delete.
const DELETE_BATCH: usize = 1000;

/// Whether a refused create got a 409 (S3's ConditionalRequestConflict: a
/// concurrent request is under way, try again) and not a 412 (the object
/// exists). `object_store` returns `AlreadyExists` for both. For a 412 it
/// wraps its own error, for a 409 the bare HTTP error.
fn is_conflict(e: &object_store::Error) -> bool {
    matches!(e, object_store::Error::AlreadyExists { source, .. }
        if !source.is::<object_store::Error>())
}

/// Whether a delete failed only because there is no such object. For one
/// key of a batch the client passes the store's code on as text only.
fn is_missing(e: &object_store::Error) -> bool {
    matches!(e, object_store::Error::NotFound { .. })
        || e.to_string().ends_with("(code: NoSuchKey)")
}

/// Whether the store refused a batch delete as such, and not for now or for
/// the credentials. It may still take the keys one at a time. The client
/// passes the status on as text only.
fn is_refused(e: &object_store::Error) -> bool {
    let e = e.to_string();
    let status = e.split("non-2xx status code: ").nth(1);
    let status = status.and_then(|s| s.get(..3)?.parse::<u16>().ok());
    let passes = [
        "ExpiredToken",
        "InvalidToken",
        "RequestTimeout",
        "NoSuchBucket",
    ]
    .iter()
    .any(|code| e.contains(&format!("<Code>{code}</Code>")));
    !passes && matches!(status, Some(400 | 404..=407 | 409..=428 | 430..=499 | 501))
}

/// The code that [`CheckedClient`] gives a key without an answer.
const NO_ANSWER: &str = "NoAnswer";

/// Makes HTTP clients that check the replies to batch deletes: the client of
/// `object_store` reports a key as deleted unless the reply names it as
/// failed. A key that the reply does not name at all gets an error here.
#[derive(Debug)]
struct CheckDeletes;

impl HttpConnector for CheckDeletes {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let client = ReqwestConnector::default().connect(options)?;
        Ok(HttpClient::new(CheckedClient(client)))
    }
}

/// See [`CheckDeletes`].
#[derive(Debug)]
struct CheckedClient(HttpClient);

impl CheckedClient {
    async fn send(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let batch = req.method().as_str() == "POST" && req.uri().query() == Some("delete");
        let asked = req.body().as_bytes().filter(|_| batch).cloned();
        let reply = self.0.execute(req).await?;
        let asked = match &asked {
            Some(asked) if reply.status().as_u16() == 200 => asked,
            _ => return Ok(reply),
        };
        let (head, body) = reply.into_parts();
        let body = body.bytes().await?;
        let more = match (std::str::from_utf8(asked), std::str::from_utf8(&body)) {
            (Ok(asked), Ok(body)) => name_every_key(asked, body),
            // The client refuses it.
            _ => None,
        };
        let body = more.map_or(body.into(), |more| more.into());
        Ok(HttpResponse::from_parts(head, body))
    }
}

impl HttpService for CheckedClient {
    // What `async_trait` makes of an `async fn`.
    fn call<'a, 'b>(
        &'a self,
        req: HttpRequest,
    ) -> Pin<Box<dyn Future<Output = Result<HttpResponse, HttpError>> + Send + 'b>>
    where
        'a: 'b,
        Self: 'b,
    {
        Box::pin(self.send(req))
    }
}

/// `reply` to the batch delete `asked` with an error for each key that it
/// does not name. None: it names all, or it is not such a reply.
fn name_every_key(asked: &str, reply: &str) -> Option<String> {
    const END: &str = "</DeleteResult>";
    let named: HashSet<String> = xml_keys(reply).map(unescape).collect();
    let missing = xml_keys(asked).filter(|key| !named.contains(&unescape(key)));
    let errors: String = missing
        .map(|key| {
            format!(
                "<Error><Key>{key}</Key><Code>{NO_ANSWER}</Code>\
                 <Message>the reply does not name this key</Message></Error>"
            )
        })
        .collect();
    if errors.is_empty() {
        return None;
    }
    if let Some(at) = reply.rfind(END) {
        return Some([&reply[..at], &errors, &reply[at..]].concat());
    }
    let empty = reply.trim_end().strip_suffix("/>")?;
    (empty.contains("<DeleteResult")).then(|| [empty, ">", &errors, END].concat())
}

/// The content of all `<Key>` elements, as it is written there.
fn xml_keys(xml: &str) -> impl Iterator<Item = &str> {
    let keys = xml.split("<Key>").skip(1);
    keys.filter_map(|k| Some(k.split_once("</Key>")?.0))
}

/// Stores write the same key in different ways, such as `&apos;` and `&#39;`.
fn unescape(text: &str) -> String {
    let mut parts = text.split('&');
    let mut out = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let (name, rest) = part.split_once(';').unwrap_or((part, ""));
        let number = |n: &str| match n.strip_prefix(['x', 'X']) {
            Some(hex) => u32::from_str_radix(hex, 16).ok(),
            None => n.parse().ok(),
        };
        let c = match name {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            _ => (name.strip_prefix('#').and_then(number)).and_then(char::from_u32),
        };
        match c {
            Some(c) => {
                out.push(c);
                out.push_str(rest);
            }
            None => out.extend(["&", part]),
        }
    }
    out
}

fn etag(tag: Option<String>, key: &str) -> io::Result<ETag> {
    tag.map(ETag::new)
        .ok_or_else(|| io::Error::other(format!("{key}: the store sent no ETag")))
}

/// Whether a read failed because the object is shorter than it should be.
/// That is damage, not an outage. The client passes this on as text only.
fn is_short(e: &object_store::Error) -> bool {
    let object_store::Error::Generic { source, .. } = e else {
        return false;
    };
    // The reply to a range that begins behind the end, or was cut there.
    source.to_string().starts_with("Requested ")
        || source.source().is_some_and(|s| {
            let s = s.to_string();
            s.starts_with("Server returned non-2xx status code: 416 ")
        })
}

impl S3Bucket {
    /// Connect to an S3-compatible endpoint. Same parameters as
    /// [`S3ObjectDevice::connect`].
    pub fn connect(
        endpoint: &str,
        bucket: &str,
        region: &str,
        access_key: &str,
        secret_key: &str,
    ) -> io::Result<Self> {
        Self::from_builder(
            AmazonS3Builder::new()
                .with_endpoint(endpoint)
                .with_bucket_name(bucket)
                .with_region(region)
                .with_access_key_id(access_key)
                .with_secret_access_key(secret_key)
                .with_allow_http(true),
        )
    }

    /// Connect with the settings of `builder` (credentials, retries).
    /// Conditional writes are enabled whatever it says, and it uses an HTTP
    /// client that checks the replies to batch deletes.
    pub fn from_builder(builder: AmazonS3Builder) -> io::Result<Self> {
        let name = builder.get_config_value(&AmazonS3ConfigKey::Bucket);
        let store = builder
            .with_http_connector(CheckDeletes)
            // Create => `If-None-Match: *`, Update => `If-Match: <etag>`.
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()
            .map_err(io::Error::other)?;
        Ok(Self {
            name,
            ..Self::from_store(Arc::new(store))
        })
    }

    /// [`S3Bucket::from_builder`] with `limits` instead of the client and
    /// retry options of `builder`. Allows plain HTTP.
    pub fn with_limits(builder: AmazonS3Builder, limits: &Limits) -> io::Result<Self> {
        let client = ClientOptions::new()
            .with_allow_http(true)
            .with_connect_timeout(limits.connect_timeout)
            .with_timeout(limits.attempt_timeout);
        let retry = RetryConfig {
            max_retries: limits.max_retries,
            retry_timeout: limits.retry_timeout,
            ..Default::default()
        };
        let mut b = Self::from_builder(builder.with_client_options(client).with_retry(retry))?;
        if limits.call_timeout.is_some() {
            b.call_timeout = limits.call_timeout;
        }
        b.read_timeout = limits.read_timeout;
        Ok(b)
    }

    /// Wrap an already-built S3 client. It must support `PutMode::Create`
    /// and `PutMode::Update`. Not for the other stores of `object_store`:
    /// their "already exists" would be taken for a 409. A key that the reply
    /// to a batch delete does not name counts as deleted here.
    pub fn from_store(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            name: None,
            rt: Runtime::new().expect("tokio runtime for object store"),
            call_timeout: None,
            read_timeout: Limits::default().read_timeout,
            noted: Mutex::default(),
        }
    }

    /// Wait for `call`, at most for `call_timeout`. The error is that the
    /// time ran out; what the call was doing may still take effect.
    fn run<T>(&self, call: impl Future<Output = T>) -> io::Result<T> {
        match self.call_timeout {
            Some(limit) => self.run_within(limit, call),
            None => Ok(self.rt.block_on(call)),
        }
    }

    fn run_within<T>(&self, limit: Duration, call: impl Future<Output = T>) -> io::Result<T> {
        self.rt
            .block_on(async { tokio::time::timeout(limit, call).await })
            .map_err(|_| {
                let e = unavailable(
                    io::ErrorKind::TimedOut,
                    format!("s3: no result within {limit:?}"),
                );
                self.note(&e, false);
                e
            })
    }

    /// Run one GET; a missing object is `None`. It does not wait for the end
    /// of an outage: callers have their own timing, and a change that must
    /// not fail halfway repeats it (`churnfs_core::health::patiently`).
    fn read<T>(&self, get: impl Future<Output = object_store::Result<T>>) -> io::Result<Option<T>> {
        let limit = self.call_timeout.unwrap_or(Duration::MAX);
        match self.run_within(limit.min(self.read_timeout), get)? {
            Ok(v) => Ok(Some(v)),
            // Without the bucket nothing is known about its objects.
            Err(e @ object_store::Error::NotFound { .. })
                if e.to_string().contains("<Code>NoSuchBucket</Code>") =>
            {
                Err(self.error(e))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(self.error(e)),
        }
    }

    /// The error of a call that failed with `e`. All but the few that are
    /// answers about the object or the request itself are outages: the client
    /// does not pass on the status of most replies, and an outage too many
    /// only makes somebody wait. `NotFound` is one: callers for which it is
    /// an answer do not get here.
    fn error(&self, e: object_store::Error) -> io::Error {
        use object_store::Error::*;
        let denied = match &e {
            NotSupported { .. }
            | NotImplemented
            | InvalidPath { .. }
            | JoinError { .. }
            | UnknownConfigurationKey { .. }
            | Precondition { .. }
            | NotModified { .. } => return io::Error::other(e),
            _ if is_short(&e) => return io::Error::new(io::ErrorKind::UnexpectedEof, e),
            PermissionDenied { .. } | Unauthenticated { .. } => true,
            // S3 answers these with 400.
            _ => ["ExpiredToken", "InvalidToken"]
                .iter()
                .any(|code| e.to_string().contains(&format!("<Code>{code}</Code>"))),
        };
        let e = unavailable(io::ErrorKind::Other, e.to_string());
        self.note(&e, denied);
        e
    }

    /// Say that the store does not work, once a minute. The handle for
    /// heartbeats leaves that to its user, but not refused credentials.
    fn note(&self, e: &io::Error, denied: bool) {
        if !denied && self.call_timeout.is_some() {
            return;
        }
        if once_a_minute(&mut self.noted.lock().unwrap()[denied as usize]) {
            match denied {
                true => eprintln!("s3: the store refuses the credentials: {e}"),
                false => eprintln!("s3: the store does not answer: {e}"),
            }
        }
    }

    /// The PUT behind `put_create` and `put_create_etag`.
    fn create(&self, key: &str, data: Vec<u8>) -> Result<PutResult, CreateError> {
        self.run(self.create_async(key, data))?
    }

    async fn create_async(&self, key: &str, data: Vec<u8>) -> Result<PutResult, CreateError> {
        let path = ObjPath::from(key);
        let payload = PutPayload::from(data);
        let mut pauses = CONFLICT_PAUSES_MS.iter();
        loop {
            let opts = PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            };
            match self.store.put_opts(&path, payload.clone(), opts).await {
                Ok(r) => return Ok(r),
                // Says nothing about whether the object exists.
                Err(e) if is_conflict(&e) => match pauses.next() {
                    Some(&ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                    None => {
                        return Err(CreateError::Io(unavailable(
                            io::ErrorKind::Other,
                            format!("create of {key} kept getting 409 Conflict: {e}"),
                        )))
                    }
                },
                Err(object_store::Error::AlreadyExists { .. })
                | Err(object_store::Error::Precondition { .. }) => return Err(CreateError::Exists),
                Err(e) => return Err(CreateError::Io(self.error(e))),
            }
        }
    }

    /// The objects of a listing in key order.
    fn list(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<object_store::ObjectMeta>> {
        let prefix = ObjPath::from(dir);
        let prefix = if dir.is_empty() { None } else { Some(&prefix) };
        let stream = match after {
            Some(a) => self.store.list_with_offset(prefix, &ObjPath::from(a)),
            None => self.store.list(prefix),
        };
        let mut objects = self
            .run(stream.try_collect::<Vec<_>>())?
            .map_err(|e| self.error(e))?;
        // S3 lists in key order already; sorting keeps the contract
        // independent of the store.
        objects.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
        Ok(objects)
    }
}

impl crate::Bucket for S3Bucket {
    fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.create(key, data).map(drop)
    }

    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let path = ObjPath::from(key);
        let bytes = self.read(async { self.store.get(&path).await?.bytes().await })?;
        Ok(bytes.map(|b| b.to_vec()))
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        let end = start
            .checked_add(len)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range overflows"))?;
        let path = ObjPath::from(key);
        match self.read(self.store.get_range(&path, start..end))? {
            Some(bytes) if bytes.len() as u64 != len => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("range {start}+{len} of {key}: got {} bytes", bytes.len()),
            )),
            bytes => Ok(bytes.map(|b| b.to_vec())),
        }
    }

    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        let objects = self.list(dir, after)?;
        Ok(objects.iter().map(|o| o.location.to_string()).collect())
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        if trace_deletes() {
            eprintln!("trace: delete {key}");
        }
        match self.run(self.store.delete(&ObjPath::from(key)))? {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(self.error(e)),
        }
    }

    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.run(self.store.put(&ObjPath::from(key), PutPayload::from(data)))?
            .map(|_| ())
            .map_err(|e| self.error(e))
    }

    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        match self.run(self.store.head(&ObjPath::from(key)))? {
            Ok(meta) => Ok(Some(ObjectMeta {
                etag: etag(meta.e_tag, key)?,
                size: meta.size,
            })),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(self.error(e)),
        }
    }

    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        self.list(dir, after)?
            .into_iter()
            .map(|o| {
                let key = o.location.to_string();
                let etag = etag(o.e_tag, &key)?;
                Ok((key, ObjectMeta { etag, size: o.size }))
            })
            .collect()
    }

    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        let opts = GetOptions {
            if_none_match: known.map(|t| t.as_str().to_string()),
            ..Default::default()
        };
        let got = self.read(async {
            let got = async {
                let r = self.store.get_opts(&ObjPath::from(key), opts).await?;
                let tag = r.meta.e_tag.clone();
                Ok((r.bytes().await?, tag))
            };
            match got.await {
                Err(object_store::Error::NotModified { .. }) if known.is_some() => Ok(None),
                got => got.map(Some),
            }
        })?;
        Ok(match got {
            Some(Some((data, tag))) => Fetched::Object {
                data: data.to_vec(),
                etag: etag(tag, key)?,
            },
            Some(None) => Fetched::Unchanged,
            None => Fetched::Missing,
        })
    }

    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        Ok(etag(self.create(key, data)?.e_tag, key)?)
    }

    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        let put = self
            .run(self.store.put(&ObjPath::from(key), PutPayload::from(data)))?
            .map_err(|e| self.error(e))?;
        etag(put.e_tag, key)
    }

    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        let opts = PutOptions {
            mode: PutMode::Update(UpdateVersion {
                e_tag: Some(expected.as_str().to_string()),
                version: None,
            }),
            ..Default::default()
        };
        match self.run(
            self.store
                .put_opts(&ObjPath::from(key), PutPayload::from(data), opts),
        )? {
            Ok(r) => Ok(etag(r.e_tag, key)?),
            Err(object_store::Error::Precondition { .. })
            | Err(object_store::Error::NotFound { .. }) => Err(ReplaceError::Stale),
            // The client repeats a 409 itself; `AlreadyExists` means that
            // it gave up. The object may still be the expected one.
            Err(e @ object_store::Error::AlreadyExists { .. }) => {
                Err(ReplaceError::Io(unavailable(
                    io::ErrorKind::Other,
                    format!("replace of {key} kept getting 409 Conflict: {e}"),
                )))
            }
            Err(e) => Err(ReplaceError::Io(self.error(e))),
        }
    }

    /// One DeleteObjects request per 1,000 keys, one after the other. Only a
    /// key that the reply names as deleted is `Ok`, see [`CheckDeletes`]. If
    /// the store does not take such requests at all, or its reply says
    /// nothing about a key, the error is not an outage.
    fn delete_many(&self, keys: &[String]) -> Vec<io::Result<()>> {
        let mut results = Vec::with_capacity(keys.len());
        for batch in keys.chunks(DELETE_BATCH) {
            if trace_deletes() {
                for key in batch {
                    eprintln!("trace: delete {key}");
                }
            }
            let paths: Vec<_> = batch
                .iter()
                .map(|key| Ok(ObjPath::from(key.as_str())))
                .collect();
            // The client panics if the reply names a key as failed that was
            // not in the request.
            let sent = catch_unwind(AssertUnwindSafe(|| {
                self.run(
                    self.store
                        .delete_stream(stream::iter(paths).boxed())
                        .collect::<Vec<_>>(),
                )
            }));
            let answers = match sent {
                Ok(Ok(answers)) if answers.len() == batch.len() => Ok(answers),
                // The request as a whole failed, which is one single error.
                Ok(Ok(answers)) => Err(match answers.into_iter().find_map(Result::err) {
                    Some(e) if is_refused(&e) => io::Error::other(e),
                    Some(e) => self.error(e),
                    None => io::Error::other("batch delete: answers are missing"),
                }),
                Ok(Err(e)) => Err(e),
                Err(_) => Err(io::Error::other(
                    "batch delete: the reply names a key not asked for",
                )),
            };
            let answers = match answers {
                Ok(answers) => answers,
                Err(why) => {
                    results.extend(batch.iter().map(|_| Err(copy_error(&why))));
                    continue;
                }
            };
            let silent = format!("(code: {NO_ANSWER})");
            let error = |e: object_store::Error| match e.to_string().ends_with(&silent) {
                true => io::Error::other(e),
                false => self.error(e),
            };
            // By key: for a key given twice only one answer has the error.
            let failed: HashMap<&String, io::Error> = batch
                .iter()
                .zip(answers)
                .filter_map(|(key, r)| Some((key, error(r.err().filter(|e| !is_missing(e))?))))
                .collect();
            results.extend(batch.iter().map(|key| match failed.get(key) {
                Some(why) => Err(copy_error(why)),
                None => Ok(()),
            }));
        }
        results
    }
}

/// `CHURNFS_TRACE_DELETES=1` logs every object deleted (debugging GC).
fn trace_deletes() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("CHURNFS_TRACE_DELETES").is_some_and(|v| v == "1"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Bucket;
    use churnfs_core::health::is_outage;
    use object_store::{BackoffConfig, RetryConfig};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const SEGMENT: &str = "r/vol/v/seg/00000001/0000000000000000";
    /// Requests the client sends for one call before it gives up.
    const CLIENT_TRIES: usize = 11;

    /// A request as the stub server saw it.
    #[derive(Debug, Clone)]
    struct Request {
        /// Method and path.
        line: String,
        /// In lower case, as `name: value`.
        headers: Vec<String>,
        body: String,
    }

    /// A stub store. `answer` gets each request and its number, from 0, and
    /// returns the status line (with headers, if any) and the body.
    fn stub(
        answer: impl Fn(usize, &Request) -> (String, String) + Send + 'static,
    ) -> (String, Arc<Mutex<Vec<Request>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen: Arc<Mutex<Vec<Request>>> = Arc::default();
        let log = Arc::clone(&seen);
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let mut conn = conn.unwrap();
                let mut input = BufReader::new(&conn);
                let mut lines = Vec::new();
                loop {
                    let mut line = String::new();
                    input.read_line(&mut line).unwrap();
                    match line.trim_end() {
                        "" => break,
                        l => lines.push(l.to_string()),
                    }
                }
                if lines.is_empty() {
                    continue;
                }
                let headers: Vec<String> =
                    lines[1..].iter().map(|l| l.to_ascii_lowercase()).collect();
                let len = headers
                    .iter()
                    .find_map(|h| h.strip_prefix("content-length: "))
                    .map_or(0, |n| n.parse().unwrap());
                let mut body = vec![0; len];
                input.read_exact(&mut body).unwrap();
                let request = Request {
                    line: lines[0].trim_end_matches(" HTTP/1.1").to_string(),
                    headers,
                    body: String::from_utf8_lossy(&body).into_owned(),
                };
                let n = {
                    let mut log = log.lock().unwrap();
                    log.push(request.clone());
                    log.len() - 1
                };
                let (status, body) = answer(n, &request);
                let _ = write!(
                    conn,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nETag: \"e\"\r\n\
                     Last-Modified: Thu, 01 Jan 2026 00:00:00 GMT\r\n\
                     Connection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        (url, seen)
    }

    /// A server whose every object is "hello". It answers the first
    /// `failures` requests with 503. Returns its URL and a request counter.
    fn flaky_server(failures: usize) -> (String, Arc<AtomicUsize>) {
        let requests = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&requests);
        let (url, _) = stub(move |_, r| {
            let range = r.headers.iter().any(|h| h == "range: bytes=1-3");
            let (status, body) = if count.fetch_add(1, Ordering::SeqCst) < failures {
                ("503 Slow Down", "")
            } else if range {
                ("206 Partial Content\r\nContent-Range: bytes 1-3/5", "ell")
            } else {
                ("200 OK", "hello")
            };
            (status.to_string(), body.to_string())
        });
        (url, requests)
    }

    /// A server that answers with these status lines (and bodies) in turn;
    /// the last one repeats.
    fn scripted(
        replies: &'static [(&'static str, &'static str)],
    ) -> (String, Arc<Mutex<Vec<Request>>>) {
        stub(move |n, _| {
            let (status, body) = replies[n.min(replies.len() - 1)];
            (status.to_string(), body.to_string())
        })
    }

    const CONFLICT: (&str, &str) = (
        "409 Conflict",
        "<Error><Code>ConditionalRequestConflict</Code></Error>",
    );
    const REFUSED: (&str, &str) = (
        "412 Precondition Failed",
        "<Error><Code>PreconditionFailed</Code></Error>",
    );
    const SLOW_DOWN: (&str, &str) = ("503 Slow Down", "<Error><Code>SlowDown</Code></Error>");

    fn connect(url: &str) -> S3Bucket {
        S3Bucket::connect(url, "b", "us-east-1", "test", "test").unwrap()
    }

    /// Like [`connect`], but the client repeats a request only twice and
    /// hardly waits.
    fn connect_impatient(url: &str) -> S3Bucket {
        let retry = RetryConfig {
            backoff: BackoffConfig {
                init_backoff: Duration::from_millis(1),
                max_backoff: Duration::from_millis(5),
                base: 2.0,
            },
            max_retries: 2,
            ..Default::default()
        };
        S3Bucket::from_builder(
            AmazonS3Builder::new()
                .with_endpoint(url)
                .with_bucket_name("b")
                .with_access_key_id("test")
                .with_secret_access_key("test")
                .with_allow_http(true)
                .with_retry(retry),
        )
        .unwrap()
    }

    #[test]
    fn create_repeats_a_409() {
        let (url, seen) = scripted(&[CONFLICT, ("200 OK", "")]);
        connect(&url).put_create("k", vec![1]).unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        for r in &*seen {
            assert_eq!(r.line, "PUT /b/k");
            assert!(r.headers.iter().any(|h| h == "if-none-match: *"), "{r:?}");
            assert_eq!(r.body, "\u{1}");
        }
    }

    #[test]
    fn create_never_takes_a_409_for_an_existing_object() {
        let (url, seen) = scripted(&[CONFLICT]);
        let start = Instant::now();
        let r = connect(&url).put_create("k", vec![1]);
        assert!(matches!(&r, Err(CreateError::Io(_))), "{r:?}");
        assert_eq!(seen.lock().unwrap().len(), CONFLICT_PAUSES_MS.len() + 1);
        assert!(start.elapsed() < Duration::from_secs(30));

        // 409 first, then the other writer has won.
        let (url, seen) = scripted(&[CONFLICT, REFUSED]);
        let r = connect(&url).put_create_etag("k", vec![1]);
        assert!(matches!(r, Err(CreateError::Exists)), "{r:?}");
        assert_eq!(seen.lock().unwrap().len(), 2);
    }

    #[test]
    fn create_reports_a_412_at_once() {
        let (url, seen) = scripted(&[REFUSED]);
        let r = connect(&url).put_create("k", vec![1]);
        assert!(matches!(r, Err(CreateError::Exists)), "{r:?}");
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    /// The first attempt took effect, but was answered with 503. The
    /// client's repeat is refused, and only reading back tells the truth.
    #[test]
    fn a_create_refused_after_a_503_may_be_our_own() {
        use crate::CasLog;
        let (url, _) = scripted(&[SLOW_DOWN, REFUSED]);
        let r = connect(&url).put_create("k", vec![1]);
        assert!(matches!(r, Err(CreateError::Exists)), "{r:?}");

        let (url, seen) = scripted(&[SLOW_DOWN, REFUSED, ("200 OK", "mine")]);
        let log = CasLog::new(Arc::new(connect(&url)), "log");
        log.append(1, b"mine").unwrap();
        assert_eq!(seen.lock().unwrap().len(), 3);
    }

    #[test]
    fn replace_sends_the_etag_and_maps_the_refusals() {
        let v1 = ETag::new("\"v1\"".into());
        let (url, seen) = scripted(&[("200 OK", "")]);
        let new = connect(&url).put_if_match("k", vec![1], &v1).unwrap();
        assert_eq!(new.as_str(), "\"e\"");
        let headers = seen.lock().unwrap()[0].headers.clone();
        assert!(headers.iter().any(|h| h == "if-match: \"v1\""));

        for refusal in [&[REFUSED], &[("404 Not Found", "")]] {
            let (url, seen) = scripted(refusal);
            let r = connect(&url).put_if_match("k", vec![1], &v1);
            assert!(matches!(r, Err(ReplaceError::Stale)), "{r:?}");
            assert_eq!(seen.lock().unwrap().len(), 1);
        }
    }

    #[test]
    fn replace_never_takes_a_409_for_a_stale_version() {
        let v1 = ETag::new("\"v1\"".into());
        let (url, seen) = scripted(&[CONFLICT]);
        let r = connect_impatient(&url).put_if_match("k", vec![1], &v1);
        assert!(matches!(&r, Err(ReplaceError::Io(_))), "{r:?}");
        assert_eq!(seen.lock().unwrap().len(), 3);
        // The client repeats a 409 by itself.
        let (url, _) = scripted(&[CONFLICT, ("200 OK", "")]);
        let r = connect_impatient(&url).put_if_match("k", vec![1], &v1);
        assert!(r.is_ok(), "{r:?}");
    }

    fn keys(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("k{i}")).collect()
    }

    const DELETE_REPLY: &str = "<DeleteResult>\
        <Deleted><Key>k0</Key></Deleted>\
        <Error><Key>k1</Key><Code>AccessDenied</Code><Message>no</Message></Error>\
        <Error><Key>k2</Key><Code>NoSuchKey</Code><Message>gone</Message></Error>\
        </DeleteResult>";

    /// The reply of a store that deleted every key it was asked for.
    fn all_deleted(r: &Request) -> String {
        let deleted = xml_keys(&r.body).map(|k| format!("<Deleted><Key>{k}</Key></Deleted>"));
        format!(
            "<DeleteResult>{}</DeleteResult>",
            deleted.collect::<String>()
        )
    }

    /// Silence about a key is no proof that it is gone.
    #[test]
    fn a_key_without_an_answer_is_not_deleted() {
        let partly = "<?xml version=\"1.0\"?>\n<DeleteResult xmlns=\"x\">\n\
            <Deleted><VersionId>7</VersionId><Key>k0</Key></Deleted>\
            <Deleted><Key>k2</Key></Deleted></DeleteResult>\n";
        for (reply, want) in [
            (partly, [true, false, true]),
            ("<DeleteResult></DeleteResult>", [false; 3]),
            ("<DeleteResult/>", [false; 3]),
            (
                "<?xml version=\"1.0\"?><DeleteResult xmlns=\"x\" />\n",
                [false; 3],
            ),
        ] {
            let (url, _) = stub(move |_, _| ("200 OK".into(), reply.into()));
            let r = connect(&url).delete_many(&keys(3));
            let ok: Vec<bool> = r.iter().map(|r| r.is_ok()).collect();
            assert_eq!(ok, want, "{reply}: {r:?}");
            for e in r.into_iter().filter_map(Result::err) {
                assert!(e.to_string().contains("k") && !is_outage(&e), "{e}");
            }
        }
        // The store writes the key in another way.
        let same = "<DeleteResult><Deleted><Key>a&#39;&#x26;b</Key></Deleted></DeleteResult>";
        let (url, _) = stub(move |_, _| ("200 OK".into(), same.into()));
        connect(&url)
            .delete_many(&["a'&b".into()])
            .remove(0)
            .unwrap();
        assert_eq!(unescape("&apos;&amp;&lt;&gt;&quot;&x;y&"), "'&<>\"&x;y&");
    }

    /// The check at the start does not wait for a store that refuses the
    /// request, although a running server would.
    #[test]
    fn a_store_without_conditional_writes_is_refused_at_once() {
        // Where the client knows a status, it has words of its own for it.
        for (method, status, text) in [
            ("PUT", "501 Not Implemented", "501 Not Implemented"),
            ("PUT", "400 Bad Request", "400 Bad Request"),
            ("PUT", "403 Forbidden", "lacked the necessary privileges"),
            ("PUT", "401 Unauthorized", "lacked valid authentication"),
            ("GET", "403 Forbidden", "403 Forbidden"),
            ("GET", "401 Unauthorized", "401 Unauthorized"),
        ] {
            let (url, seen) = stub(move |_, request| match request.line.starts_with(method) {
                true => (status.into(), String::new()),
                false => ("200 OK".into(), "<ListBucketResult/>".into()),
            });
            let bucket = connect_impatient(&url);
            let patience = Duration::from_secs(3600);
            let e = crate::check_conditional_writes(&bucket, "r", patience).unwrap_err();
            let e = e.to_string();
            assert!(e.contains(text) && !e.contains("so conditional"), "{e}");
            let seen = seen.lock().unwrap();
            let mut asked: Vec<_> = seen.iter().map(|r| r.line.clone()).collect();
            asked.retain(|line| line.starts_with(method));
            asked.dedup();
            assert_eq!(asked.len(), 1, "{status}");
        }
        // The stub sends the headers below with every reply, so without an
        // ETag only from here.
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let bucket = connect_impatient(&format!("http://{}", l.local_addr().unwrap()));
        std::thread::spawn(move || {
            for conn in l.incoming() {
                let mut conn = conn.unwrap();
                let _ = conn.read(&mut [0; 4096]);
                let _ = conn.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 19\r\nConnection: close\r\n\r\n\
                      <ListBucketResult/>",
                );
            }
        });
        let patience = Duration::from_secs(3600);
        let e = crate::check_conditional_writes(&bucket, "r", patience).unwrap_err();
        let e = e.to_string();
        assert!(e.contains("ETag") && !e.contains("so conditional"), "{e}");
    }

    /// S3 answers a request that came too slowly with 400. That passes.
    #[test]
    fn a_slow_request_is_no_refusal_of_the_check() {
        let (url, seen) = stub(|_, request| match request.line.starts_with("PUT") {
            true => (
                "400 Bad Request".into(),
                "<Error><Code>RequestTimeout</Code></Error>".into(),
            ),
            false => ("200 OK".into(), "<ListBucketResult/>".into()),
        });
        let bucket = connect_impatient(&url);
        let patience = Duration::from_millis(2500);
        let e = crate::check_conditional_writes(&bucket, "r", patience).unwrap_err();
        assert!(e.to_string().contains("so conditional"), "{e}");
        let seen = seen.lock().unwrap();
        assert!(seen.iter().filter(|r| r.line.starts_with("PUT")).count() > 1);
    }

    /// A store that does not take the request may still delete one at a time.
    #[test]
    fn a_refused_batch_is_no_outage() {
        for (status, body, refused) in [
            ("400 Bad Request", "", true),
            ("405 Method Not Allowed", "", true),
            ("501 Not Implemented", "", true),
            (
                "400 Bad Request",
                "<Error><Code>ExpiredToken</Code></Error>",
                false,
            ),
            ("403 Forbidden", "", false),
            (
                "404 Not Found",
                "<Error><Code>NoSuchBucket</Code></Error>",
                false,
            ),
            ("429 Too Many Requests", "", false),
            ("503 Slow Down", "", false),
        ] {
            let (url, _) = stub(move |_, _| (status.into(), body.into()));
            for r in connect_impatient(&url).delete_many(&keys(2)) {
                let e = r.unwrap_err();
                assert_eq!(!is_outage(&e), refused, "{status} {body}: {e}");
            }
        }
    }

    #[test]
    fn delete_many_answers_per_key() {
        let (url, seen) = scripted(&[("200 OK", DELETE_REPLY)]);
        let b = connect(&url);
        let r = b.delete_many(&keys(3));
        assert_eq!(r.len(), 3);
        assert!(r[0].is_ok() && r[2].is_ok(), "{r:?}");
        let why = r[1].as_ref().unwrap_err().to_string();
        assert!(why.contains("AccessDenied"), "{why}");
        assert_eq!(seen.lock().unwrap()[0].line, "POST /b?delete");

        // Both answers of a key that is given twice are errors.
        let twice = ["k0", "k1", "k2", "k1"].map(String::from);
        let ok: Vec<bool> = b.delete_many(&twice).iter().map(|r| r.is_ok()).collect();
        assert_eq!(ok, [true, false, true, false]);
    }

    #[test]
    fn delete_many_fails_every_key_with_the_request() {
        for reply in [
            &[("500 Internal Server Error", "")],
            &[("400 Bad Request", "")],
            &[("200 OK", "not xml")],
        ] {
            let (url, _) = scripted(reply);
            for n in [1, 3] {
                let r = connect_impatient(&url).delete_many(&keys(n));
                assert_eq!(r.len(), n);
                assert!(r.iter().all(|r| r.is_err()), "{reply:?}: {r:?}");
            }
        }
    }

    #[test]
    fn delete_many_sends_a_thousand_keys_at_a_time() {
        // The second request fails; the others are not affected.
        let (url, seen) = stub(|n, r| match n {
            1 => ("400 Bad Request".into(), String::new()),
            _ => ("200 OK".into(), all_deleted(r)),
        });
        let b = connect(&url);
        assert!(b.delete_many(&[]).is_empty());
        assert!(seen.lock().unwrap().is_empty());
        let r = b.delete_many(&keys(2500));
        let sizes: Vec<usize> = seen
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.body.matches("<Key>").count())
            .collect();
        assert_eq!(sizes, [1000, 1000, 500]);
        assert_eq!(r.len(), 2500);
        for (i, r) in r.iter().enumerate() {
            assert_eq!(r.is_err(), (1000..2000).contains(&i), "{i}: {r:?}");
        }
    }

    /// The reply names a key that is not in the request, or an empty one:
    /// the client panics on both.
    #[test]
    fn delete_many_survives_a_reply_about_other_keys() {
        const FAILED: &str = "<Code>AccessDenied</Code><Message>no</Message>";
        for key in ["other", ""] {
            let body =
                format!("<DeleteResult><Error><Key>{key}</Key>{FAILED}</Error></DeleteResult>");
            let (url, _) = stub(move |n, r| match n {
                0 => ("200 OK".into(), body.clone()),
                _ => ("200 OK".into(), all_deleted(r)),
            });
            let b = connect(&url);
            let r = b.delete_many(&keys(3));
            assert_eq!(r.len(), 3);
            assert!(r.iter().all(|r| r.is_err()), "{key:?}: {r:?}");
            // The handle still works.
            assert!(b.delete_many(&keys(3)).iter().all(|r| r.is_ok()));
        }
    }

    const CALL_TIMEOUT: Duration = Duration::from_millis(500);

    fn call_timeout() -> Limits {
        Limits {
            call_timeout: Some(CALL_TIMEOUT),
            ..Limits::default()
        }
    }

    fn connect_limited(url: &str, limits: Limits) -> S3Bucket {
        let builder = AmazonS3Builder::new()
            .with_endpoint(url)
            .with_bucket_name("b")
            .with_access_key_id("test")
            .with_secret_access_key("test");
        S3Bucket::with_limits(builder, &limits).unwrap()
    }

    /// Every call against the store at `url` with a `call_timeout` fails
    /// soon after it.
    fn assert_gives_up(url: &str) {
        let b = connect_limited(url, call_timeout());
        let v1 = ETag::new("\"v1\"".into());
        type Call<'a> = (&'static str, Box<dyn Fn() -> Option<String> + 'a>);
        fn why<T, E: ToString>(r: Result<T, E>) -> Option<String> {
            r.err().map(|e| e.to_string())
        }
        let calls: [Call; 13] = [
            ("get", Box::new(|| why(b.get("k")))),
            ("get segment", Box::new(|| why(b.get(SEGMENT)))),
            ("get_range", Box::new(|| why(b.get_range(SEGMENT, 1, 3)))),
            (
                "get_if_changed",
                Box::new(|| why(b.get_if_changed("k", None))),
            ),
            ("head", Box::new(|| why(b.head("k")))),
            ("list_after", Box::new(|| why(b.list_after("d", None)))),
            ("list_meta", Box::new(|| why(b.list_meta("d", None)))),
            ("put", Box::new(|| why(b.put("k", vec![1])))),
            ("put_etag", Box::new(|| why(b.put_etag("k", vec![1])))),
            (
                "put_create",
                Box::new(|| match b.put_create("k", vec![1]) {
                    Err(CreateError::Io(e)) => Some(e.to_string()),
                    other => panic!("{other:?}"),
                }),
            ),
            (
                "put_if_match",
                Box::new(|| match b.put_if_match("k", vec![1], &v1) {
                    Err(ReplaceError::Io(e)) => Some(e.to_string()),
                    other => panic!("{other:?}"),
                }),
            ),
            ("delete", Box::new(|| why(b.delete("k")))),
            (
                "delete_many",
                Box::new(|| why(b.delete_many(&keys(2)).remove(1))),
            ),
        ];
        for (name, call) in &calls {
            let start = Instant::now();
            let e = call().unwrap_or_else(|| panic!("{name} succeeded"));
            let took = start.elapsed();
            assert!(took < Duration::from_secs(5), "{name} took {took:?}: {e}");
        }
        let e = b.get("k").unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut, "{e}");
    }

    #[test]
    fn short_limits_give_up_on_a_hanging_store() {
        // Takes connections, but never answers.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        assert_gives_up(&format!("http://{}", listener.local_addr().unwrap()));
    }

    #[test]
    fn short_limits_give_up_on_a_busy_store() {
        assert_gives_up(&scripted(&[SLOW_DOWN]).0);
    }

    #[test]
    fn short_limits_give_up_on_a_409() {
        let (url, _) = scripted(&[CONFLICT]);
        let b = connect_limited(&url, call_timeout());
        let start = Instant::now();
        // Never "exists" or "stale".
        let late = |e: &io::Error| e.kind() == io::ErrorKind::TimedOut;
        let r = b.put_create("k", vec![1]);
        assert!(matches!(&r, Err(CreateError::Io(e)) if late(e)), "{r:?}");
        let r = b.put_if_match("k", vec![1], &ETag::new("\"v1\"".into()));
        assert!(matches!(&r, Err(ReplaceError::Io(e)) if late(e)), "{r:?}");
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn default_limits_are_those_of_the_client() {
        use object_store::ClientConfigKey;
        let theirs = AmazonS3Builder::new();
        let ours = Limits::default();
        for (key, limit) in [
            (ClientConfigKey::Timeout, ours.attempt_timeout),
            (ClientConfigKey::ConnectTimeout, ours.connect_timeout),
        ] {
            let default = theirs.get_config_value(&AmazonS3ConfigKey::Client(key));
            assert_eq!(default.unwrap(), format!("{limit:?}"));
        }
    }

    /// `max_retries` and `attempt_timeout` reach the client.
    #[test]
    fn limits_of_a_single_request() {
        let one_try = Limits {
            max_retries: 0,
            attempt_timeout: Duration::from_millis(300),
            ..Limits::default()
        };
        let b = |url: &str| connect_limited(url, one_try.clone());
        let (url, seen) = scripted(&[SLOW_DOWN]);
        b(&url).put("k", vec![1]).unwrap_err();
        assert_eq!(seen.lock().unwrap().len(), 1);
        let hanging = TcpListener::bind("127.0.0.1:0").unwrap();
        let start = Instant::now();
        b(&format!("http://{}", hanging.local_addr().unwrap()))
            .get("k")
            .unwrap_err();
        // The default is 30 s.
        assert!(start.elapsed() < Duration::from_secs(20));
    }

    /// The error of a GET of a segment, of a create of one, and of a listing.
    fn errors(b: &S3Bucket) -> [io::Error; 3] {
        let Err(CreateError::Io(create)) = b.put_create(SEGMENT, vec![1]) else {
            panic!("the create did not fail as expected");
        };
        [
            b.get(SEGMENT).unwrap_err(),
            create,
            b.list_after("d", None).unwrap_err(),
        ]
    }

    #[test]
    fn no_answer_is_an_outage() {
        for reply in [
            &[("403 Forbidden", "<Error><Code>AccessDenied</Code></Error>")],
            &[("401 Unauthorized", "")],
            &[(
                "400 Bad Request",
                "<Error><Code>ExpiredToken</Code></Error>",
            )],
            &[("400 Bad Request", "")],
            &[("408 Request Timeout", "")],
            &[("429 Too Many Requests", "")],
            &[("500 Internal Server Error", "")],
            &[SLOW_DOWN],
            &[("307 Temporary Redirect", "")],
            &[("404 Not Found", "<Error><Code>NoSuchBucket</Code></Error>")],
        ] {
            let b = connect_impatient(&scripted(reply).0);
            for e in errors(&b) {
                assert!(is_outage(&e), "{reply:?}: {e}");
            }
        }
        // A create that keeps getting 409.
        let r = connect(&scripted(&[CONFLICT]).0).put_create("k", vec![1]);
        assert!(
            matches!(&r, Err(CreateError::Io(e)) if is_outage(e)),
            "{r:?}"
        );
        let v1 = ETag::new("\"v1\"".into());
        let r = connect_impatient(&scripted(&[CONFLICT]).0).put_if_match("k", vec![1], &v1);
        assert!(
            matches!(&r, Err(ReplaceError::Io(e)) if is_outage(e)),
            "{r:?}"
        );
        // All keys of a batch, or the ones the reply names.
        let r = connect_impatient(&scripted(&[SLOW_DOWN]).0).delete_many(&keys(2));
        assert!(
            r.iter().all(|r| is_outage(r.as_ref().unwrap_err())),
            "{r:?}"
        );
        let r = connect(&scripted(&[("200 OK", DELETE_REPLY)]).0).delete_many(&keys(3));
        assert!(is_outage(r[1].as_ref().unwrap_err()), "{r:?}");
    }

    #[test]
    fn a_broken_connection_is_an_outage() {
        // Nobody listens.
        let closed = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            format!("http://{}", l.local_addr().unwrap())
        };
        // Closes the connection: at once, or in the middle of the body.
        let cut = |reply: &'static [u8]| {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}", l.local_addr().unwrap());
            std::thread::spawn(move || {
                for conn in l.incoming() {
                    let mut conn = conn.unwrap();
                    let _ = conn.read(&mut [0; 4096]);
                    let _ = conn.write_all(reply);
                }
            });
            url
        };
        let hanging = TcpListener::bind("127.0.0.1:0").unwrap();
        let hanging_url = format!("http://{}", hanging.local_addr().unwrap());
        let tls = scripted(&[("200 OK", "")]).0.replace("http:", "https:");
        for url in [
            closed.as_str(),
            &cut(b""),
            &cut(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nETag: \"e\"\r\n\
                  Last-Modified: Thu, 01 Jan 2026 00:00:00 GMT\r\n\r\nhello"),
            "http://no-such-host.invalid:1",
            &tls,
            &hanging_url,
        ] {
            let short = Limits {
                attempt_timeout: Duration::from_millis(300),
                max_retries: 1,
                ..Limits::default()
            };
            let e = connect_limited(url, short).get(SEGMENT).unwrap_err();
            assert!(is_outage(&e), "{url}: {e}");
        }
    }

    #[test]
    fn answers_are_not_outages() {
        // No object: that is known.
        let missing = &[("404 Not Found", "<Error><Code>NoSuchKey</Code></Error>")];
        let b = connect(&scripted(missing).0);
        assert_eq!(b.get(SEGMENT).unwrap(), None);
        assert_eq!(b.get_range(SEGMENT, 1, 3).unwrap(), None);
        assert!(matches!(b.get_if_changed("k", None), Ok(Fetched::Missing)));
        // Without a body the bucket may be missing too. A create cannot fail
        // for a missing object.
        let r = b.put_create(SEGMENT, vec![1]);
        assert!(
            matches!(&r, Err(CreateError::Io(e)) if is_outage(e)),
            "{r:?}"
        );

        // The object is shorter than it should be: damage.
        for (status, body) in [
            (
                "416 Range Not Satisfiable",
                "<Error><Code>InvalidRange</Code></Error>",
            ),
            ("206 Partial Content\r\nContent-Range: bytes 1-2/3", "el"),
        ] {
            let (url, seen) = stub(move |_, _| (status.into(), body.into()));
            let e = connect(&url).get_range(SEGMENT, 1, 3).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof, "{status}: {e}");
            assert!(!is_outage(&e), "{status}: {e}");
            assert_eq!(seen.lock().unwrap().len(), 1);
        }
    }

    /// The client repeats a request by itself, but the caller decides how
    /// long to wait for the end of an outage.
    #[test]
    fn reads_give_up_after_the_client_retries() {
        for key in [SEGMENT, "r/vol/v/manifest/1"] {
            let (url, requests) = flaky_server(CLIENT_TRIES - 1);
            assert_eq!(connect(&url).get(key).unwrap(), Some(b"hello".to_vec()));
            assert_eq!(requests.load(Ordering::SeqCst), CLIENT_TRIES);
            let (url, requests) = flaky_server(usize::MAX);
            assert!(is_outage(&connect(&url).get(key).unwrap_err()));
            assert_eq!(requests.load(Ordering::SeqCst), CLIENT_TRIES);
        }
        let (url, _) = flaky_server(1);
        let got = connect(&url).get_range(SEGMENT, 1, 3).unwrap();
        assert_eq!(got, Some(b"ell".to_vec()));
    }

    /// All repeats of one read together have a limit; writes do not.
    #[test]
    fn a_read_ends_in_time() {
        let limits = || Limits {
            read_timeout: Duration::from_millis(300),
            ..Limits::default()
        };
        let hanging = TcpListener::bind("127.0.0.1:0").unwrap();
        let hanging = format!("http://{}", hanging.local_addr().unwrap());
        let busy = scripted(&[SLOW_DOWN]).0;
        for url in [&hanging, &busy] {
            let b = connect_limited(url, limits());
            let start = Instant::now();
            for e in [
                b.get(SEGMENT).unwrap_err(),
                b.get_range(SEGMENT, 1, 3).unwrap_err(),
                b.get_if_changed("k", None).err().expect("an error"),
            ] {
                assert_eq!(e.kind(), io::ErrorKind::TimedOut, "{e}");
                assert!(is_outage(&e), "{e}");
            }
            assert!(start.elapsed() < Duration::from_secs(5));
        }
        let (url, _) = scripted(&[SLOW_DOWN, SLOW_DOWN, SLOW_DOWN, ("200 OK", "")]);
        connect_limited(&url, limits()).put("k", vec![1]).unwrap();
    }

    #[test]
    fn limits_from_the_environment() {
        let limits = |vars: &[(&str, &str)]| {
            Limits::from_vars(|k| {
                let v = vars.iter().find(|(name, _)| *name == k)?;
                Some(v.1.to_string())
            })
        };
        let l = limits(&[("CHURNFS_S3_READ_SECS", "7"), ("CHURNFS_S3_RETRY_SECS", "")]).unwrap();
        assert_eq!(l.read_timeout, Duration::from_secs(7));
        assert_eq!(l.retry_timeout, Limits::default().retry_timeout);
        for bad in ["0", "61", "x", "-1"] {
            let e = limits(&[("CHURNFS_S3_READ_SECS", bad)]).unwrap_err();
            assert!(e.to_string().contains("CHURNFS_S3_READ_SECS"), "{e}");
        }
        let l = limits(&[
            ("CHURNFS_S3_ATTEMPT_SECS", "61"),
            ("CHURNFS_S3_RETRY_SECS", "9"),
        ]);
        let l = l.unwrap();
        assert_eq!(l.attempt_timeout, Duration::from_secs(61));
        assert_eq!(l.retry_timeout, Duration::from_secs(9));
    }
}
