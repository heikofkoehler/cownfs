//! Metrics and health endpoints.

#[path = "common/mod.rs"]
mod common;

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::server::{serve_metrics_until, Shared};
use churnfs_object::keys::test_id;
use churnfs_object::metered::{Handle, CALLS, HANDLES, KINDS, OUTCOMES};
use churnfs_object::{
    create_volume, BucketOp, FaultBucket, GcPolicy, MemObjectStore, MeteredBucket, StoreStats,
};
use common::*;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn http_get(addr: &str, path: &str) -> (String, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n");
    stream.write_all(req.as_bytes()).unwrap();

    // The server closes the connection after its answer.
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).unwrap();
    let resp = String::from_utf8_lossy(&buf).to_string();
    let parts: Vec<&str> = resp.splitn(2, "\r\n\r\n").collect();
    let headers = parts.get(0).unwrap_or(&"").to_string();
    let body = parts.get(1).unwrap_or(&"").to_string();
    (headers, body)
}

#[test]
fn healthz_returns_ok() {
    let server = spawn_server(256);
    // Metrics are on port+1000.
    let metrics_addr = format!("127.0.0.1:{}", common::metrics_port(server.addr.port()));
    // Give the metrics thread time to start.
    std::thread::sleep(Duration::from_millis(100));

    let (headers, body) = http_get(&metrics_addr, "/healthz");
    assert!(headers.contains("200 OK"), "headers: {headers}");
    assert_eq!(body.trim(), "ok");
}

#[test]
fn metrics_returns_prometheus() {
    let server = spawn_server(256);
    let metrics_addr = format!("127.0.0.1:{}", common::metrics_port(server.addr.port()));
    std::thread::sleep(Duration::from_millis(100));

    let (headers, body) = http_get(&metrics_addr, "/metrics");
    assert!(headers.contains("200 OK"), "headers: {headers}");
    // Should contain Prometheus-format metrics.
    assert!(
        body.contains("churnfs_op_total") || body.contains("churnfs_uptime_seconds"),
        "body: {body}"
    );
}

type Labels = BTreeMap<String, String>;

/// Every sample of a text in the Prometheus format, by series. Checks the
/// format: each metric is announced once, before its samples, which stand
/// together, and no series comes twice.
fn parse(text: &str) -> BTreeMap<(String, Labels), f64> {
    let (mut samples, mut seen) = (BTreeMap::new(), BTreeSet::new());
    let (mut metric, mut histogram) = (String::new(), false);
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, help) = rest.split_once(' ').expect(line);
            assert!(!help.is_empty() && seen.insert(name.to_string()), "{line}");
            let next = lines.next().unwrap_or_default();
            let kind = next.strip_prefix(&format!("# TYPE {name} ")).expect(next);
            assert!(["counter", "gauge", "histogram"].contains(&kind), "{next}");
            (metric, histogram) = (name.to_string(), kind == "histogram");
            continue;
        }
        let (series, value) = line.rsplit_once(' ').expect(line);
        let (name, labels) = match series.split_once('{') {
            None => (series, Labels::new()),
            Some((name, rest)) => {
                let labels = rest.strip_suffix('}').expect(line).split(',').map(|l| {
                    let (k, v) = l.split_once('=').expect(line);
                    let v = v.strip_prefix('"').and_then(|v| v.strip_suffix('"'));
                    (k.to_string(), v.expect(line).to_string())
                });
                (name, labels.collect())
            }
        };
        let of = match histogram {
            true => ["_bucket", "_sum", "_count"]
                .iter()
                .find_map(|end| name.strip_suffix(end))
                .expect(line),
            false => name,
        };
        assert_eq!(of, metric, "{line}");
        let value: f64 = value.parse().expect(line);
        let twice = samples.insert((name.to_string(), labels), value);
        assert!(twice.is_none(), "{line}");
    }
    samples
}

/// Every label value is one of a fixed list, or the one volume there is.
fn check_labels(samples: &BTreeMap<(String, Labels), f64>) {
    for (name, labels) in samples.keys() {
        for (label, value) in labels {
            let v = value.as_str();
            let known = match label.as_str() {
                // Of NFS and of the store.
                "op" if name.starts_with("churnfs_op_") => {
                    v.bytes().all(|b| b.is_ascii_uppercase() || b == b'_')
                }
                "op" => CALLS.contains(&v),
                "handle" => HANDLES.contains(&v),
                "kind" if name == "churnfs_drc_replies_total" => ["done", "running"].contains(&v),
                "kind" if name == "churnfs_request_memory_bytes" => {
                    ["requests", "replies"].contains(&v)
                }
                "kind" => KINDS.contains(&v),
                "result" => OUTCOMES.contains(&v),
                "direction" => ["up", "down"].contains(&v),
                "le" => v == "+Inf" || v.parse::<f64>().is_ok(),
                "step" => churnfs_object::gc::STEPS.contains(&v),
                "limit" => [
                    "client_ops",
                    "client_bytes",
                    "file_bytes",
                    "file_writers",
                    "uncommitted",
                ]
                .contains(&v),
                "by" => ["log", "bucket"].contains(&v),
                "state" => ["used", "free"].contains(&v),
                "volume" => v == test_id("v").to_string(),
                _ => false,
            };
            assert!(known, "{name}: {label}={value}");
        }
    }
}

/// Operation numbers come from the client: whatever it sends, the series
/// are those of the operations we know.
#[test]
fn unknown_operations_add_no_series() {
    let server = spawn_server(256);
    let mut c = NfsClient::connect(&server.addr);
    let mut ops = Ops::new();
    ops.putrootfh();
    ops.getattr(&[1]);
    c.check_ok(b"known", ops);
    for opnum in [40, 63, 64, 77, 999_999, u32::MAX] {
        let mut ops = Ops::new();
        ops.bogus_op(opnum);
        c.call(b"bogus", ops);
    }
    // Two operations without a name share a series.
    for opnum in [40, 63, u32::MAX] {
        server.shared.metrics.record(opnum, Duration::ZERO, true);
    }

    let addr = format!("127.0.0.1:{}", common::metrics_port(server.addr.port()));
    let samples = parse(&http_get(&addr, "/metrics").1);
    check_labels(&samples);
    let ops: BTreeSet<&str> = samples
        .keys()
        .filter(|(name, _)| name == "churnfs_op_total")
        .map(|(_, labels)| labels["op"].as_str())
        .collect();
    assert_eq!(
        ops,
        BTreeSet::from(["GETATTR", "ILLEGAL", "PUTROOTFH", "UNKNOWN"])
    );
    let value = |name: &str, op: &str| {
        let labels = Labels::from([("op".to_string(), op.to_string())]);
        samples[&(name.to_string(), labels)]
    };
    assert_eq!(value("churnfs_op_total", "GETATTR"), 1.0);
    assert_eq!(value("churnfs_op_errors", "GETATTR"), 0.0);
    assert_eq!(value("churnfs_op_errors", "UNKNOWN"), 2.0);
}

/// The numbers of an object volume. They are there during an outage of the
/// store and while a commit holds the filesystem, and gone with the volume.
#[test]
fn an_object_volume_shows_its_numbers() {
    let store = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    // As the server does, before it opens a volume.
    churnfs_object::set_process_cache(1 << 20);
    // As `uri::connect` does.
    let stats = Arc::clone(StoreStats::global());
    let bucket = Arc::new(MeteredBucket::new(store.clone(), stats, Handle::Data));
    let (mut fs, sink) = create_volume(bucket, "r", test_id("v"), "n1", 1 << 18).unwrap();
    // No commits but those of the test.
    sink.set_gc_policy(GcPolicy {
        idle_commit_interval: Duration::from_secs(3600),
        orphan_scan_interval: Duration::from_secs(3600),
        ..sink.gc_policy()
    });
    sink.wait_gc();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.write(ino, 0, &[7; 5000]).unwrap();
    fs.commit().unwrap();

    let uuid = fs.uuid();
    let shared = Shared::new_volume(fs, Arc::clone(&sink));
    let addr = format!("127.0.0.1:{}", free_port());
    let stop = Arc::new(AtomicBool::new(false));
    let admin = {
        let (addr, shared, stop) = (addr.clone(), shared.clone(), Arc::clone(&stop));
        std::thread::spawn(move || serve_metrics_until(&addr, &shared, &stop).unwrap())
    };
    let start = Instant::now();
    while TcpStream::connect(&addr).is_err() {
        assert!(start.elapsed() < Duration::from_secs(10), "no admin port");
        std::thread::sleep(Duration::from_millis(5));
    }
    let scrape = || {
        let samples = parse(&http_get(&addr, "/metrics").1);
        check_labels(&samples);
        samples
    };
    fn value(samples: &BTreeMap<(String, Labels), f64>, name: &str, labels: &[&str]) -> f64 {
        let has = |l: &Labels| labels.iter().all(|v| l.values().any(|x| x == v));
        let found = samples.iter().filter(|((n, l), _)| n == name && has(l));
        found.map(|(_, v)| v).sum()
    }

    let before = scrape();
    let id = test_id("v").to_string();
    let volume = |name: &str| value(&before, &format!("churnfs_volume_{name}"), &[&id]);
    let m = sink.last_manifest();
    assert_eq!(volume("generation"), m.generation as f64);
    assert_eq!(volume("commits_total"), 2.0);
    assert_eq!(volume("commit_errors_total"), 0.0);
    assert_eq!(volume("manifest_bytes"), m.encode().len() as f64);
    let segments = m.next_block / m.segment_blocks as u64;
    assert_eq!(volume("live_segments"), segments as f64);
    assert_eq!(volume("table_changes"), m.table.load() as f64);
    assert!(volume("table_changes") >= segments as f64);
    assert_eq!(volume("uploads_pending"), 0.0);
    assert_eq!(volume("serving"), 1.0);
    let puts = ["put_create", "manifest", "ok"];
    assert_eq!(value(&before, "churnfs_s3_calls_total", &puts), 2.0);
    assert!(value(&before, "churnfs_s3_bytes_total", &["up", "segment"]) > 5000.0);
    assert!(value(&before, "churnfs_s3_call_seconds_count", &["put_create"]) >= 4.0);
    // The uploaded segments are in the cache of the process.
    let cache = |name: &str| value(&before, &format!("churnfs_segment_cache_{name}"), &[]);
    assert!(cache("bytes") > 5000.0);
    assert_eq!(cache("budget_bytes"), 1048576.0);
    for name in ["hits", "misses", "joined", "evictions"] {
        let name = format!("churnfs_segment_cache_{name}_total");
        assert!(
            before.contains_key(&(name.clone(), Labels::new())),
            "{name}"
        );
    }
    assert_eq!(value(&before, "churnfs_compactions_waiting", &[]), 0.0);
    // Served without a bound on stale reads: no such number.
    let confirmed = "churnfs_volume_seconds_since_confirmed";
    assert!(before.keys().all(|(name, _)| name != confirmed));

    // The store is gone, a commit fails, and somebody holds the filesystem.
    store.set_down(true);
    sink.set_stale_bound(Some(Duration::from_secs(1)));
    let calls = |s: &BTreeMap<_, _>| value(s, "churnfs_s3_calls_total", &["data"]);
    {
        let slot = shared.slot();
        let mut fs = slot.fs.write().unwrap();
        fs.write(ino, 0, &[8; 5000]).unwrap();
        assert!(fs.commit().is_err());
        let sent = store.calls(BucketOp::PutCreate);
        let start = Instant::now();
        let now = scrape();
        assert!(start.elapsed() < Duration::from_secs(5));
        assert_eq!(calls(&scrape()), calls(&now), "a scrape sent a request");
        assert_eq!(store.calls(BucketOp::PutCreate), sent);
        let volume = |name: &str| value(&now, &format!("churnfs_volume_{name}"), &[&id]);
        // The upload failed, before the manifest was tried.
        assert_eq!(volume("commit_errors_total"), 1.0);
        assert_eq!(volume("commits_total"), 2.0);
        assert!(volume("uploads_pending") >= 1.0);
        assert!(volume("buffered_bytes") >= 5000.0);
        assert_eq!(volume("serving"), 0.0);
        assert!(now.keys().any(|(name, _)| name == confirmed));
        assert!(value(&now, "churnfs_s3_calls_total", &["segment", "error"]) >= 1.0);
        store.set_down(false);
        fs.commit().unwrap();
    }
    assert_eq!(
        value(&scrape(), "churnfs_volume_commits_total", &[&id]),
        3.0
    );

    // Released: its series go, the counts of the store stay.
    let slot = shared.slots.remove(&uuid).unwrap();
    let after = scrape();
    let of_volume = |(name, labels): &(String, Labels)| {
        name.starts_with("churnfs_volume_") || labels.contains_key("volume")
    };
    assert!(before.keys().any(of_volume) && !after.keys().any(of_volume));
    assert!(calls(&after) >= calls(&before));
    assert!(shared.slots.insert(slot).is_ok());
    stop.store(true, Ordering::SeqCst);
    admin.join().unwrap();
}
