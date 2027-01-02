//! Metrics: operation counters, and the numbers of the served volumes.
//!
//! Exposed via a Prometheus-compatible text endpoint. `docs/metrics.md` says
//! what each number is for. The calls to the object store are counted in
//! [`churnfs_object::metered`].

use crate::drc::ReplyCache;
use crate::local_log::LocalReplies;
use crate::server::{op_name, ConnStats};
use crate::slot::VolumeSlot;
use crate::throttle::Throttle;
use churnfs_core::health::StoreHealth;
use churnfs_object::{gc, NodeLease, VolumeId, VolumeStats};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Operation numbers below this have a slot of their own; the others, such
/// as ILLEGAL, share the last one.
const OP_SLOTS: usize = 64;

/// Per-operation metrics.
#[derive(Default)]
struct OpMetrics {
    count: AtomicU64,
    errors: AtomicU64,
    total_micros: AtomicU64,
}

/// Global metrics registry.
pub struct Metrics {
    /// By operation number, so that counting takes no lock.
    ops: [OpMetrics; OP_SLOTS + 1],
    reads_again: AtomicU64,
    reads_under_lock: AtomicU64,
    changes_again: AtomicU64,
    changes_under_lock: AtomicU64,
    waited_inline: AtomicU64,
    start: Instant,
}

impl Metrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            ops: std::array::from_fn(|_| OpMetrics::default()),
            reads_again: AtomicU64::new(0),
            reads_under_lock: AtomicU64::new(0),
            changes_again: AtomicU64::new(0),
            changes_under_lock: AtomicU64::new(0),
            waited_inline: AtomicU64::new(0),
            start: Instant::now(),
        })
    }

    /// Record an operation completion.
    pub fn record(&self, opnum: u32, duration: Duration, is_error: bool) {
        let m = &self.ops[(opnum as usize).min(OP_SLOTS)];
        m.count.fetch_add(1, Relaxed);
        if is_error {
            m.errors.fetch_add(1, Relaxed);
        }
        m.total_micros
            .fetch_add(duration.as_micros() as u64, Relaxed);
    }

    /// A request let go of the volume's lock to get blocks from the store.
    pub fn read_again(&self) {
        self.reads_again.fetch_add(1, Relaxed);
    }

    /// A request did that too often and waits for the store under the lock.
    pub fn read_under_lock(&self) {
        self.reads_under_lock.fetch_add(1, Relaxed);
    }

    /// As [`Self::read_again`], for a request that changes something.
    pub fn change_again(&self) {
        self.changes_again.fetch_add(1, Relaxed);
    }

    /// As [`Self::read_under_lock`], for a request that changes something.
    pub fn change_under_lock(&self) {
        self.changes_under_lock.fetch_add(1, Relaxed);
    }

    /// A request waited on the thread of its connection, which took no other
    /// one meanwhile.
    pub fn waited_inline(&self) {
        self.waited_inline.fetch_add(1, Relaxed);
    }

    /// Count, errors and microseconds of each operation seen, by name:
    /// several numbers have no name of their own.
    fn by_name(&self) -> Vec<(&'static str, [u64; 3])> {
        let mut ops: Vec<(&str, [u64; 3])> = Vec::new();
        for (i, m) in self.ops.iter().enumerate() {
            let seen = [&m.count, &m.errors, &m.total_micros].map(|n| n.load(Relaxed));
            if seen[0] == 0 {
                continue;
            }
            let name = match i {
                OP_SLOTS => op_name(crate::nfs4::OP_ILLEGAL),
                _ => op_name(i as u32),
            };
            match ops.iter_mut().find(|(n, _)| *n == name) {
                Some((_, sum)) => sum.iter_mut().zip(seen).for_each(|(s, n)| *s += n),
                None => ops.push((name, seen)),
            }
        }
        ops
    }

    /// Render as Prometheus text format.
    pub fn render(&self, connections: &ConnStats, throttle: &Throttle) -> String {
        let mut out = String::new();
        let ops = self.by_name();
        for (i, (name, help)) in [
            ("churnfs_op_total", "Total NFS operations"),
            ("churnfs_op_errors", "Total failed operations"),
            ("churnfs_op_latency_us", "Total latency microseconds"),
        ]
        .into_iter()
        .enumerate()
        {
            head(&mut out, name, "counter", help);
            for (op, seen) in &ops {
                out.push_str(&format!("{name}{{op=\"{op}\"}} {}\n", seen[i]));
            }
        }
        for (name, help, n) in [
            (
                "churnfs_reads_again_total",
                "Times a request got blocks from the store and started again",
                &self.reads_again,
            ),
            (
                "churnfs_reads_under_lock_total",
                "Requests that waited for the store under the lock of the volume",
                &self.reads_under_lock,
            ),
            (
                "churnfs_changes_again_total",
                "Times a change got blocks from the store and started again",
                &self.changes_again,
            ),
            (
                "churnfs_changes_under_lock_total",
                "Changes that waited for the store under the lock of the volume",
                &self.changes_under_lock,
            ),
            (
                "churnfs_replies_waited_inline_total",
                "Requests that waited for a commit and kept their connection",
                &self.waited_inline,
            ),
        ] {
            head(&mut out, name, "counter", help);
            out.push_str(&format!("{name} {}\n", n.load(Relaxed)));
        }
        head(&mut out, "churnfs_uptime_seconds", "gauge", "Server uptime");
        out.push_str(&format!(
            "churnfs_uptime_seconds {}\n",
            self.start.elapsed().as_secs()
        ));
        head(
            &mut out,
            "churnfs_connections",
            "gauge",
            "Open NFS connections",
        );
        out.push_str(&format!("churnfs_connections {}\n", connections.active()));
        let name = "churnfs_replies_waiting";
        let help = "Finished replies that wait to be sent";
        head(&mut out, name, "gauge", help);
        out.push_str(&format!("{name} {}\n", connections.waiting()));
        head(
            &mut out,
            "churnfs_connections_refused_total",
            "counter",
            "NFS connections closed at once, over the limit or without a thread",
        );
        out.push_str(&format!(
            "churnfs_connections_refused_total {}\n",
            connections.refused()
        ));
        let name = "churnfs_connections_stalled_total";
        let help = "Connections closed because they held memory others needed and did nothing";
        head(&mut out, name, "counter", help);
        out.push_str(&format!("{name} {}\n", connections.stalled()));
        let name = "churnfs_request_memory_bytes";
        let help = "Memory given to requests and replies of more than 16 KiB";
        head(&mut out, name, "gauge", help);
        for (kind, n) in ["requests", "replies"].iter().zip(connections.memory()) {
            out.push_str(&format!("{name}{{kind=\"{kind}\"}} {n}\n"));
        }
        head(
            &mut out,
            "churnfs_throttled_total",
            "counter",
            "Requests a limit refused, or that found too many changes uncommitted",
        );
        for (limit, n) in throttle.throttled() {
            out.push_str(&format!(
                "churnfs_throttled_total{{limit=\"{limit}\"}} {n}\n"
            ));
        }
        out
    }
}

/// The waits for the object store, and what it turned out not to have.
pub fn render_waits(health: &StoreHealth, out: &mut String) {
    let name = "churnfs_store_waiting";
    head(
        out,
        name,
        "gauge",
        "Commits and requests that wait because the store does not answer",
    );
    out.push_str(&format!("{name} {}\n", health.waits()));
    let name = "churnfs_missing_object_reads_total";
    let help = "Reads and commits that failed because an object of a volume is not in the store";
    head(out, name, "counter", help);
    out.push_str(&format!("{name} {}\n", health.missing_reads()));
}

/// The log of this node, and what it could not save. Sums of all volumes.
pub fn render_log(lease: &NodeLease, out: &mut String) {
    let (dropped, unknown) = lease.old_records();
    for (name, help, n) in [
        (
            "churnfs_volume_losses_total",
            "Volumes taken over although the last changes of the owner before may be lost",
            lease.losses(),
        ),
        (
            "churnfs_log_replays_refused_total",
            "Volumes not opened because their last changes are in a log that cannot be used",
            lease.refused_total(),
        ),
        (
            "churnfs_log_replayed_records_total",
            "Changes repeated from the log of this node",
            lease.replayed(),
        ),
        (
            "churnfs_log_records_dropped_total",
            "Changes dropped from the log of this node because nobody can use them",
            dropped,
        ),
    ] {
        head(out, name, "counter", help);
        out.push_str(&format!("{name} {n}\n"));
    }
    let name = "churnfs_log_volumes_unknown";
    let help = "Volumes with changes in the log of this node that are not in the bucket";
    head(out, name, "gauge", help);
    out.push_str(&format!("{name} {unknown}\n"));
}

/// The compaction of all volumes, which share a few threads.
pub fn render_compactions(out: &mut String) {
    let name = "churnfs_compactions_waiting";
    head(out, name, "gauge", "Volumes that wait for a compaction");
    let n = churnfs_object::volume::compactions_waiting();
    out.push_str(&format!("{name} {n}\n"));
}

/// The duplicate request cache.
pub fn render_drc(drc: &ReplyCache, out: &mut String) {
    let n = drc.numbers();
    let name = "churnfs_drc_replies_total";
    let help = "Repeated requests that got the reply of the first one";
    head(out, name, "counter", help);
    for (kind, n) in [("done", n.done), ("running", n.running)] {
        out.push_str(&format!("{name}{{kind=\"{kind}\"}} {n}\n"));
    }
    let name = "churnfs_drc_evicted_total";
    let help = "Remembered replies dropped because of a limit in bytes";
    head(out, name, "counter", help);
    out.push_str(&format!("{name} {}\n", n.evicted));
    let name = "churnfs_drc_bytes";
    head(out, name, "gauge", "Memory of the remembered replies");
    out.push_str(&format!("{name} {}\n", n.bytes));
}

/// What confirmed the changes of clients, and the log of this node, if there is
/// one.
pub fn render_local(local: &LocalReplies, out: &mut String) {
    let name = "churnfs_log_in_use";
    let help = "1 while the local log may confirm changes";
    head(out, name, "gauge", help);
    out.push_str(&format!("{name} {}\n", local.in_use() as u8));
    let name = "churnfs_replies_confirmed_total";
    let help = "Replies to changes, by what had the change first";
    head(out, name, "counter", help);
    for (by, n) in ["log", "bucket"].iter().zip(local.confirmed()) {
        out.push_str(&format!("{name}{{by=\"{by}\"}} {n}\n"));
    }
    let Some((log, running)) = local.status() else {
        return;
    };
    let name = "churnfs_log_refused_total";
    let help = "Times the local log could not confirm what a client waited for";
    head(out, name, "counter", help);
    for (why, n) in local.refused() {
        out.push_str(&format!("{name}{{why=\"{why}\"}} {n}\n"));
    }
    let name = "churnfs_log_bytes";
    let help = "The files of the local log, and its changes that are in memory only";
    head(out, name, "gauge", help);
    for (kind, n) in [
        ("disk", log.bytes_on_disk),
        ("waiting", log.bytes_waiting as u64),
    ] {
        out.push_str(&format!("{name}{{kind=\"{kind}\"}} {n}\n"));
    }
    for (name, kind, help, value) in [
        (
            "churnfs_log_syncs_total",
            "counter",
            "Syncs of the local log",
            log.syncs as f64,
        ),
        (
            "churnfs_log_sync_seconds_total",
            "counter",
            "Time of these syncs, with the writes before them",
            log.sync_time.as_secs_f64(),
        ),
        (
            "churnfs_log_changes_total",
            "counter",
            "Changes written to the local log",
            log.records as f64,
        ),
        (
            "churnfs_log_sync_running_seconds",
            "gauge",
            "How long the sync that runs now has taken",
            running.as_secs_f64(),
        ),
        (
            "churnfs_log_segments",
            "gauge",
            "Files of the local log with changes that are not in the bucket",
            log.needed as f64,
        ),
    ] {
        head(out, name, kind, help);
        out.push_str(&format!("{name} {value}\n"));
    }
}

fn head(out: &mut String, name: &str, kind: &str, help: &str) {
    out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
}

/// A metric with one value per volume: name, type, help and value (None: the
/// volume has no such number).
type PerVolume = (
    &'static str,
    &'static str,
    &'static str,
    fn(&VolumeStats) -> Option<f64>,
);

const PER_VOLUME: [PerVolume; 19] = [
    (
        "churnfs_volume_generation",
        "gauge",
        "Last generation this node committed",
        |s| Some(s.generation as f64),
    ),
    (
        "churnfs_volume_commits_total",
        "counter",
        "Commits since this node took the volume over",
        |s| Some(s.commits as f64),
    ),
    (
        "churnfs_volume_commit_errors_total",
        "counter",
        "Attempts to commit that failed",
        |s| Some(s.commit_errors as f64),
    ),
    (
        "churnfs_volume_manifest_bytes",
        "gauge",
        "Size of the last manifest",
        |s| Some(s.manifest_bytes as f64),
    ),
    (
        "churnfs_volume_live_segments",
        "gauge",
        "Segments that are not known to be dead",
        |s| Some(s.live_segments as f64),
    ),
    (
        "churnfs_volume_table_changes",
        "gauge",
        "Changes that wait for a page of the segment table",
        |s| Some(s.table_changes as f64),
    ),
    (
        "churnfs_volume_dead_segments",
        "gauge",
        "Segments without live blocks that wait for the delay or a reader",
        |s| Some(s.dead_segments as f64),
    ),
    (
        "churnfs_volume_packs",
        "gauge",
        "Objects with several segments that are not known to be dead",
        |s| Some(s.packs as f64),
    ),
    (
        "churnfs_volume_dead_packs",
        "gauge",
        "Packs without live segments that wait for the delay or a reader",
        |s| Some(s.dead_packs as f64),
    ),
    (
        "churnfs_volume_deletes_pending",
        "gauge",
        "Replaced objects that wait for the delay or a reader",
        |s| Some(s.deletes_pending as f64),
    ),
    (
        "churnfs_volume_uploads_pending",
        "gauge",
        "Closed segments not yet uploaded",
        |s| Some(s.uploads_pending as f64),
    ),
    (
        "churnfs_volume_buffered_bytes",
        "gauge",
        "Memory of the segments not yet uploaded",
        |s| Some(s.buffered_bytes as f64),
    ),
    (
        "churnfs_volume_seconds_since_commit",
        "gauge",
        "Age of the last commit",
        |s| Some(s.since_commit.as_secs_f64()),
    ),
    (
        "churnfs_volume_seconds_since_confirmed",
        "gauge",
        "Time since this node last confirmed that it owns the volume",
        |s| s.since_confirmed.map(|d| d.as_secs_f64()),
    ),
    (
        "churnfs_volume_serving",
        "gauge",
        "1 while requests for the volume are answered",
        |s| Some(s.serving as u8 as f64),
    ),
    (
        "churnfs_volume_unsaved_seconds",
        "gauge",
        "Age of the oldest change that only the local log has",
        |s| Some(s.unsaved_for.as_secs_f64()),
    ),
    (
        "churnfs_volume_unsaved_bytes",
        "gauge",
        "Size of the changes that only the local log has",
        |s| Some(s.unsaved_bytes as f64),
    ),
    (
        "churnfs_gc_runs_total",
        "counter",
        "Housekeeping passes",
        |s| Some(s.gc_runs as f64),
    ),
    // One value per step, see below.
    (
        "churnfs_gc_errors_total",
        "counter",
        "Failed steps of the garbage collection",
        |_| None,
    ),
];

/// Append the numbers of the owned object volumes among `slots`. Takes no
/// lock of a filesystem and sends no request, so it answers during an outage
/// of the store.
pub fn render_volumes(slots: &[Arc<VolumeSlot>], out: &mut String) {
    let mut volumes: Vec<(VolumeId, VolumeStats)> = slots
        .iter()
        .filter_map(|slot| {
            let v = slot.volume()?;
            let stats = VolumeStats {
                serving: slot.serving(),
                ..v.stats()
            };
            Some((v.vol_id(), stats))
        })
        .collect();
    if volumes.is_empty() {
        return;
    }
    volumes.sort_by_key(|(id, _)| *id);
    for (name, kind, help, value) in PER_VOLUME {
        head(out, name, kind, help);
        for (id, s) in &volumes {
            if let Some(v) = value(s) {
                out.push_str(&format!("{name}{{volume=\"{id}\"}} {v}\n"));
            }
        }
    }
    for (id, s) in &volumes {
        for (step, n) in gc::STEPS.iter().zip(s.gc_errors) {
            out.push_str(&format!(
                "churnfs_gc_errors_total{{volume=\"{id}\",step=\"{step}\"}} {n}\n"
            ));
        }
    }
}
