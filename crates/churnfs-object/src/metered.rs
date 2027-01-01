//! A [`Bucket`] wrapper that counts the calls to the store, for `/metrics`
//! (`docs/metrics.md`).
//!
//! [`crate::uri`] puts it around every connection it makes. One call here is
//! one call of the [`Bucket`] trait: what the S3 client repeats, and the
//! pages of a long listing, are part of that call and of its time.
//!
//! The numbers are fixed arrays of atomics, found by index, so counting
//! takes no lock and no memory. The labels are the fixed lists below: never
//! a key, a node or the text of an error.

use std::fmt::Write;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use crate::bucket::{Bucket, CreateError, ETag, Fetched, ObjectMeta, ReplaceError};
use crate::keys::{CPACK_DIR, PACK_DIR, PAGE_DIR, SEG_DIR};

/// Which connection a call used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Handle {
    /// Data, logs and everything else.
    Data,
    /// The lease of the process and those of others, with short time limits.
    Liveness,
}

/// The method. Those that also return an ETag count as the plain ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Call {
    PutCreate,
    Put,
    PutIfMatch,
    Get,
    GetRange,
    Head,
    List,
    Delete,
    DeleteMany,
}

/// What the key names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Manifest,
    Segment,
    Page,
    Pack,
    /// A pack that the compaction made.
    CompactedPack,
    Pin,
    State,
    Heartbeat,
    Members,
    Namespace,
    Control,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Also a read or delete of an object that does not exist.
    Ok,
    /// A conditional write that found another object there.
    Refused,
    Error,
}

/// The label values, in the order of the enums.
pub const HANDLES: [&str; 2] = ["data", "liveness"];
pub const CALLS: [&str; 9] = [
    "put_create",
    "put",
    "put_if_match",
    "get",
    "get_range",
    "head",
    "list",
    "delete",
    "delete_many",
];
pub const KINDS: [&str; 12] = [
    "manifest",
    "segment",
    "page",
    "pack",
    "compacted_pack",
    "pin",
    "state",
    "heartbeat",
    "members",
    "namespace",
    "control",
    "other",
];
pub const OUTCOMES: [&str; 3] = ["ok", "refused", "error"];
const DIRECTIONS: [&str; 2] = ["up", "down"];

/// Upper bounds of the latency buckets, in milliseconds. One more bucket
/// holds what took longer.
pub const LE_MS: [u64; 10] = [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 10000];

type Counts<const N: usize> = [AtomicU64; N];

/// Numbers of the calls to a store since the start of the process.
#[derive(Default)]
pub struct StoreStats {
    calls: [[[Counts<3>; 12]; 9]; 2],
    /// Up, then down.
    bytes: [Counts<12>; 2],
    /// Calls per latency bucket, each call in one.
    took: [[Counts<11>; 9]; 2],
    micros: [Counts<9>; 2],
}

impl StoreStats {
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    /// The numbers of this process, over all its connections.
    pub fn global() -> &'static Arc<Self> {
        static GLOBAL: OnceLock<Arc<StoreStats>> = OnceLock::new();
        GLOBAL.get_or_init(Self::new)
    }

    #[allow(clippy::too_many_arguments)]
    fn record(&self, h: Handle, c: Call, k: Kind, o: Outcome, up: u64, down: u64, took: Duration) {
        let (h, c, k) = (h as usize, c as usize, k as usize);
        self.calls[h][c][k][o as usize].fetch_add(1, Relaxed);
        for (sum, n) in self.bytes.iter().zip([up, down]) {
            if n > 0 {
                sum[k].fetch_add(n, Relaxed);
            }
        }
        let micros = took.as_micros() as u64;
        let slot = LE_MS.partition_point(|ms| ms * 1000 < micros);
        self.took[h][c][slot].fetch_add(1, Relaxed);
        self.micros[h][c].fetch_add(micros, Relaxed);
    }

    pub fn calls(&self, h: Handle, c: Call, k: Kind, o: Outcome) -> u64 {
        self.calls[h as usize][c as usize][k as usize][o as usize].load(Relaxed)
    }

    /// Append the numbers in the Prometheus text format. Series that are
    /// still zero are left out.
    pub fn render(&self, out: &mut String) {
        // Writing to a String does not fail.
        let _ = self.write(out);
    }

    fn write(&self, out: &mut String) -> std::fmt::Result {
        out.push_str("# HELP churnfs_s3_calls_total Calls to the object store\n");
        out.push_str("# TYPE churnfs_s3_calls_total counter\n");
        for (h, ops) in HANDLES.iter().zip(&self.calls) {
            for (c, kinds) in CALLS.iter().zip(ops) {
                for (k, results) in KINDS.iter().zip(kinds) {
                    for (o, n) in OUTCOMES.iter().zip(results) {
                        let n = n.load(Relaxed);
                        if n > 0 {
                            writeln!(
                                out,
                                "churnfs_s3_calls_total{{handle=\"{h}\",op=\"{c}\",\
                                 kind=\"{k}\",result=\"{o}\"}} {n}"
                            )?;
                        }
                    }
                }
            }
        }
        out.push_str(
            "# HELP churnfs_s3_bytes_total Object content sent to and read from the store\n",
        );
        out.push_str("# TYPE churnfs_s3_bytes_total counter\n");
        for (d, kinds) in DIRECTIONS.iter().zip(&self.bytes) {
            for (k, n) in KINDS.iter().zip(kinds) {
                let n = n.load(Relaxed);
                if n > 0 {
                    writeln!(
                        out,
                        "churnfs_s3_bytes_total{{direction=\"{d}\",kind=\"{k}\"}} {n}"
                    )?;
                }
            }
        }
        out.push_str("# HELP churnfs_s3_call_seconds Time of a call to the object store\n");
        out.push_str("# TYPE churnfs_s3_call_seconds histogram\n");
        for (h, (ops, sums)) in HANDLES.iter().zip(self.took.iter().zip(&self.micros)) {
            for (c, (slots, micros)) in CALLS.iter().zip(ops.iter().zip(sums)) {
                let slots = slots.each_ref().map(|n| n.load(Relaxed));
                let total: u64 = slots.iter().sum();
                if total == 0 {
                    continue;
                }
                let labels = format!("handle=\"{h}\",op=\"{c}\"");
                let mut below = 0;
                for (ms, n) in LE_MS.iter().zip(slots) {
                    below += n;
                    let le = *ms as f64 / 1000.0;
                    writeln!(
                        out,
                        "churnfs_s3_call_seconds_bucket{{{labels},le=\"{le}\"}} {below}"
                    )?;
                }
                writeln!(
                    out,
                    "churnfs_s3_call_seconds_bucket{{{labels},le=\"+Inf\"}} {total}"
                )?;
                let secs = micros.load(Relaxed) as f64 / 1e6;
                writeln!(out, "churnfs_s3_call_seconds_sum{{{labels}}} {secs}")?;
                writeln!(out, "churnfs_s3_call_seconds_count{{{labels}}} {total}")?;
            }
        }
        Ok(())
    }
}

/// What a key or a directory of the layout in [`crate::keys`] names. The
/// last place that fits counts: the root and the ids may be words of the
/// layout themselves.
fn kind_of(key: &str) -> Kind {
    let mut kind = Kind::Other;
    let mut rest = key;
    while let Some((name, below)) = rest.split_once('/') {
        rest = below;
        let found = match name {
            "vol" => below.split('/').nth(1).and_then(|dir| match dir {
                "manifest" => Some(Kind::Manifest),
                SEG_DIR => Some(Kind::Segment),
                PAGE_DIR => Some(Kind::Page),
                PACK_DIR => Some(Kind::Pack),
                CPACK_DIR => Some(Kind::CompactedPack),
                "pins" => Some(Kind::Pin),
                "state" => Some(Kind::State),
                _ => None,
            }),
            "cluster" => match below.split('/').next() {
                Some("nodes" | "session") => Some(Kind::Heartbeat),
                Some("members") => Some(Kind::Members),
                Some("ns") => Some(Kind::Namespace),
                Some("ctl") => Some(Kind::Control),
                _ => None,
            },
            _ => None,
        };
        kind = found.unwrap_or(kind);
    }
    kind
}

/// How a failed call counts. None: the store does not offer the call, and
/// nothing was sent.
trait Failure {
    fn outcome(&self) -> Option<Outcome>;
}

impl Failure for io::Error {
    fn outcome(&self) -> Option<Outcome> {
        (self.kind() != io::ErrorKind::Unsupported).then_some(Outcome::Error)
    }
}

impl Failure for CreateError {
    fn outcome(&self) -> Option<Outcome> {
        match self {
            CreateError::Exists => Some(Outcome::Refused),
            CreateError::Io(e) => e.outcome(),
        }
    }
}

impl Failure for ReplaceError {
    fn outcome(&self) -> Option<Outcome> {
        match self {
            ReplaceError::Stale => Some(Outcome::Refused),
            ReplaceError::Io(e) => e.outcome(),
        }
    }
}

/// A [`Bucket`] that counts its calls in a [`StoreStats`] and passes them on.
pub struct MeteredBucket {
    inner: Arc<dyn Bucket>,
    stats: Arc<StoreStats>,
    handle: Handle,
}

impl MeteredBucket {
    pub fn new(inner: Arc<dyn Bucket>, stats: Arc<StoreStats>, handle: Handle) -> Self {
        Self {
            inner,
            stats,
            handle,
        }
    }

    /// Run and count one call that sends `up` bytes; `down` says how many
    /// its reply has.
    fn count<T, E: Failure>(
        &self,
        call: Call,
        key: &str,
        up: usize,
        run: impl FnOnce(&dyn Bucket) -> Result<T, E>,
        down: impl FnOnce(&T) -> usize,
    ) -> Result<T, E> {
        let start = Instant::now();
        let res = run(self.inner.as_ref());
        let took = start.elapsed();
        let (outcome, down) = match &res {
            Ok(v) => (Some(Outcome::Ok), down(v)),
            Err(e) => (e.outcome(), 0),
        };
        if let Some(o) = outcome {
            let (up, down) = (up as u64, down as u64);
            self.stats
                .record(self.handle, call, kind_of(key), o, up, down, took);
        }
        res
    }
}

fn nothing<T>(_: &T) -> usize {
    0
}

fn length(data: &Option<Vec<u8>>) -> usize {
    data.as_ref().map_or(0, Vec::len)
}

/// Every method of the trait is here and calls the same one of `inner`. One
/// that is left out would take the default of the trait: no conditional
/// writes, or a request per key.
impl Bucket for MeteredBucket {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        let up = data.len();
        self.count(
            Call::PutCreate,
            key,
            up,
            |b| b.put_create(key, data),
            nothing,
        )
    }

    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.count(Call::Get, key, 0, |b| b.get(key), length)
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.count(
            Call::GetRange,
            key,
            0,
            |b| b.get_range(key, start, len),
            length,
        )
    }

    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.count(Call::List, dir, 0, |b| b.list_after(dir, after), nothing)
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        self.count(Call::Delete, key, 0, |b| b.delete(key), nothing)
    }

    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        let up = data.len();
        self.count(Call::Put, key, up, |b| b.put(key, data), nothing)
    }

    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.count(Call::Head, key, 0, |b| b.head(key), nothing)
    }

    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        self.count(Call::List, dir, 0, |b| b.list_meta(dir, after), nothing)
    }

    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.count(
            Call::Get,
            key,
            0,
            |b| b.get_if_changed(key, known),
            |got| match got {
                Fetched::Object { data, .. } => data.len(),
                Fetched::Missing | Fetched::Unchanged => 0,
            },
        )
    }

    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        let up = data.len();
        self.count(
            Call::PutCreate,
            key,
            up,
            |b| b.put_create_etag(key, data),
            nothing,
        )
    }

    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        let up = data.len();
        self.count(Call::Put, key, up, |b| b.put_etag(key, data), nothing)
    }

    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        let up = data.len();
        self.count(
            Call::PutIfMatch,
            key,
            up,
            |b| b.put_if_match(key, data, expected),
            nothing,
        )
    }

    /// One call, filed under its first key. An error if any key failed.
    fn delete_many(&self, keys: &[String]) -> Vec<io::Result<()>> {
        let Some(first) = keys.first() else {
            return self.inner.delete_many(keys);
        };
        let start = Instant::now();
        let results = self.inner.delete_many(keys);
        let outcome = match results.iter().any(Result::is_err) {
            true => Outcome::Error,
            false => Outcome::Ok,
        };
        let (kind, took) = (kind_of(first), start.elapsed());
        self.stats
            .record(self.handle, Call::DeleteMany, kind, outcome, 0, 0, took);
        results
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BucketOp, ClusterKeys, Fault, FaultBucket, MemObjectStore, VolumeKeys};

    #[test]
    fn every_key_of_the_layout_has_its_kind() {
        // Also with ids and roots that are words of the layout.
        for root in ["", "r", "vol/manifest", "cluster/nodes", "vol/x/seg"] {
            for vol in ["v", "nodes", "cluster", "vol", "seg"] {
                let k = VolumeKeys::new(root, vol).unwrap();
                for (key, kind) in [
                    (k.manifest_dir(), Kind::Manifest),
                    (k.manifest(7), Kind::Manifest),
                    (k.seg_root(), Kind::Segment),
                    (k.seg_dir(1), Kind::Segment),
                    (k.segment(1, 2), Kind::Segment),
                    (format!("{}/{PAGE_DIR}/00000001/1-2", k.base()), Kind::Page),
                    (k.pack_root(), Kind::Pack),
                    (format!("{}/{PACK_DIR}/00000001/1-2", k.base()), Kind::Pack),
                    (k.cpack_root(), Kind::CompactedPack),
                    (k.cpack_dir(1), Kind::CompactedPack),
                    (
                        format!("{}/{CPACK_DIR}/00000001/1-2", k.base()),
                        Kind::CompactedPack,
                    ),
                    (k.pins_dir(), Kind::Pin),
                    (k.pin("node").unwrap(), Kind::Pin),
                    (k.pin("vol").unwrap(), Kind::Pin),
                    (k.handoff_state(7), Kind::State),
                    (format!("{}/new/1", k.base()), Kind::Other),
                ] {
                    // A place in the root that fits is not overruled by an
                    // unknown one.
                    if kind != Kind::Other || !root.contains('/') {
                        assert_eq!(kind_of(&key), kind, "{key}");
                    }
                }
            }
            let k = ClusterKeys::new(root).unwrap();
            for (key, kind) in [
                (k.sessions_dir(), Kind::Heartbeat),
                (k.session("vol", 1).unwrap(), Kind::Heartbeat),
                (k.node("n1").unwrap(), Kind::Heartbeat),
                (k.node("vol").unwrap(), Kind::Heartbeat),
                (k.node("cluster").unwrap(), Kind::Heartbeat),
                (k.members(), Kind::Members),
                (k.ns_dir(), Kind::Namespace),
                (format!("{}/1", k.ns_dir()), Kind::Namespace),
                (k.ctl_dir(), Kind::Control),
                (format!("{}/1", k.ctl_dir()), Kind::Control),
            ] {
                assert_eq!(kind_of(&key), kind, "{key}");
            }
        }
        for key in ["", "vol", "cluster", "vol/v", "vol/", "blocks/00001", "a/b"] {
            assert_eq!(kind_of(key), Kind::Other, "{key}");
        }
    }

    const KEY: &str = "r/vol/v/manifest/1";

    /// Over a store that can be made to fail, which counts too.
    fn setup() -> (Arc<FaultBucket>, Arc<StoreStats>, MeteredBucket) {
        let faults = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
        let stats = StoreStats::new();
        let b = MeteredBucket::new(faults.clone(), stats.clone(), Handle::Data);
        (faults, stats, b)
    }

    /// Each method reaches the same method of the store, and counts there.
    #[test]
    fn every_method_is_passed_on() {
        let (inner, stats, b) = setup();
        let made = b.put_create_etag(KEY, vec![1; 10]).unwrap();
        b.put_create("r/vol/v/seg/00000001/0", vec![0; 7]).unwrap();
        let second = b.put_etag(KEY, vec![2; 20]).unwrap();
        b.put(KEY, vec![3; 30]).unwrap();
        let third = b.head(KEY).unwrap().unwrap().etag;
        assert!(made != second && second != third);
        b.put_if_match(KEY, vec![4; 40], &third).unwrap();
        assert_eq!(b.get(KEY).unwrap(), Some(vec![4; 40]));
        assert_eq!(b.get_range(KEY, 1, 5).unwrap(), Some(vec![4; 5]));
        let got = b.get_if_changed(KEY, None).unwrap();
        assert!(matches!(got, Fetched::Object { data, .. } if data == [4; 40]));
        let dir = "r/vol/v/manifest";
        assert_eq!(b.list_after(dir, None).unwrap(), [KEY]);
        assert_eq!(b.list_meta(dir, None).unwrap().len(), 1);
        b.delete(KEY).unwrap();
        // The answer to a missing object is no error.
        assert_eq!(b.get(KEY).unwrap(), None);
        // A batch stays one call, and one without keys is none.
        let keys: Vec<String> = (0..5).map(|i| format!("r/vol/v/seg/1/{i}")).collect();
        assert!(b.delete_many(&keys).iter().all(Result::is_ok));
        assert!(b.delete_many(&[]).is_empty());

        let ok = |c, k| stats.calls(Handle::Data, c, k, Outcome::Ok);
        for (op, call, n) in [
            (BucketOp::PutCreate, Call::PutCreate, 1),
            (BucketOp::Put, Call::Put, 2),
            (BucketOp::PutIfMatch, Call::PutIfMatch, 1),
            (BucketOp::Get, Call::Get, 3),
            (BucketOp::GetRange, Call::GetRange, 1),
            (BucketOp::Head, Call::Head, 1),
            (BucketOp::List, Call::List, 2),
            (BucketOp::Delete, Call::Delete, 1),
        ] {
            assert_eq!(ok(call, Kind::Manifest), n, "{call:?}");
            let segments = ok(call, Kind::Segment);
            assert_eq!(inner.calls(op), n + segments, "{op:?}");
        }
        assert_eq!(ok(Call::PutCreate, Kind::Segment), 1);
        assert_eq!(ok(Call::DeleteMany, Kind::Segment), 1);

        let mut text = String::new();
        stats.render(&mut text);
        for line in [
            "churnfs_s3_calls_total{handle=\"data\",op=\"put\",kind=\"manifest\",result=\"ok\"} 2",
            "churnfs_s3_bytes_total{direction=\"up\",kind=\"manifest\"} 100",
            "churnfs_s3_bytes_total{direction=\"up\",kind=\"segment\"} 7",
            "churnfs_s3_bytes_total{direction=\"down\",kind=\"manifest\"} 85",
            "churnfs_s3_call_seconds_bucket{handle=\"data\",op=\"get\",le=\"+Inf\"} 3",
            "churnfs_s3_call_seconds_count{handle=\"data\",op=\"get\"} 3",
        ] {
            assert!(text.lines().any(|l| l == line), "{line}\n{text}");
        }
        assert!(!text.contains("liveness"), "{text}");
        let zero = |l: &str| l.contains("_total{") && l.ends_with(" 0");
        assert!(!text.lines().any(zero), "{text}");
    }

    /// A store with only the required methods.
    struct Plain(MemObjectStore);

    impl Bucket for Plain {
        fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
            self.0.put_create(key, data)
        }
        fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
            self.0.get(key)
        }
        fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
            self.0.get_range(key, start, len)
        }
        fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
            self.0.list_after(dir, after)
        }
        fn delete(&self, key: &str) -> io::Result<()> {
            self.0.delete(key)
        }
        fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
            self.0.put(key, data)
        }
    }

    #[test]
    fn outcomes() {
        let (inner, stats, b) = setup();
        let n = |c, o| stats.calls(Handle::Data, c, Kind::Manifest, o);
        let tag = b.put_create_etag(KEY, vec![1]).unwrap();
        assert!(matches!(
            b.put_create(KEY, vec![2]),
            Err(CreateError::Exists)
        ));
        b.put(KEY, vec![3]).unwrap();
        assert!(matches!(
            b.put_if_match(KEY, vec![4], &tag),
            Err(ReplaceError::Stale)
        ));
        assert_eq!(n(Call::PutCreate, Outcome::Refused), 1);
        assert_eq!(n(Call::PutIfMatch, Outcome::Refused), 1);

        inner.fail_nth(BucketOp::DeleteMany, "", 1, Fault::After);
        let keys = [KEY.to_string(), "r/x".to_string()];
        assert!(b.delete_many(&keys).iter().all(Result::is_err));
        inner.set_down(true);
        assert!(b.get(KEY).is_err());
        assert!(b.put_create(KEY, vec![5]).is_err());
        assert!(b.put_if_match(KEY, vec![5], &tag).is_err());
        for c in [
            Call::DeleteMany,
            Call::Get,
            Call::PutCreate,
            Call::PutIfMatch,
        ] {
            assert_eq!(n(c, Outcome::Error), 1, "{c:?}");
        }

        // What the store does not offer was not sent.
        let stats = StoreStats::new();
        let old = Arc::new(Plain(MemObjectStore::new()));
        let b = MeteredBucket::new(old, stats.clone(), Handle::Liveness);
        assert!(b.head(KEY).is_err() && b.put_etag(KEY, vec![1]).is_err());
        assert!(b.put_if_match(KEY, vec![1], &tag).is_err());
        assert!(b.put_create_etag(KEY, vec![1]).is_err());
        let mut calls = stats.calls.iter().flatten().flatten().flatten();
        assert!(calls.all(|n| n.load(Relaxed) == 0));
    }

    #[test]
    fn no_call_is_lost_between_threads() {
        let (_, stats, b) = setup();
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| {
                    for _ in 0..10_000 {
                        b.head(KEY).unwrap();
                    }
                });
            }
        });
        let n = stats.calls(Handle::Data, Call::Head, Kind::Manifest, Outcome::Ok);
        assert_eq!(n, 80_000);
    }

    #[test]
    fn a_time_is_in_the_bucket_that_holds_it() {
        let stats = StoreStats::new();
        for ms in [0, 5, 6, 80, 10_000, 10_001] {
            stats.record(
                Handle::Liveness,
                Call::Get,
                Kind::Other,
                Outcome::Ok,
                0,
                0,
                Duration::from_millis(ms),
            );
        }
        let mut text = String::new();
        stats.render(&mut text);
        let labels = "handle=\"liveness\",op=\"get\"";
        for (le, n) in [("0.005", 2), ("0.01", 3), ("0.05", 3), ("0.1", 4)]
            .into_iter()
            .chain([("2.5", 4), ("10", 5), ("+Inf", 6)])
        {
            let line = format!("churnfs_s3_call_seconds_bucket{{{labels},le=\"{le}\"}} {n}\n");
            assert!(text.contains(&line), "{line}{text}");
        }
        let sum = format!("churnfs_s3_call_seconds_sum{{{labels}}} 20.092\n");
        assert!(text.contains(&sum), "{text}");
    }
}
