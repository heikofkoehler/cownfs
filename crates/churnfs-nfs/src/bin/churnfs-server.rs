//! churnfs NFSv4.0 server: serves an image file over TCP (default 127.0.0.1:2049).
//!
//! The image may instead be an object volume, `s3://bucket/[root/]volume`
//! (credentials from the AWS_* environment variables). The server takes
//! the volume over as `--node-id` (default: the hostname) once it is
//! free (its owner stopped, or showed no sign of life for the
//! stale-read bound plus a margin), answers only while it can confirm it
//! still owns the volume, and exits 3 once another node took it over (it
//! is fenced). Two processes must not run under one node id on one root:
//! the second does not start, and after a crash the next one waits as long
//! as for another owner. `--force-takeover` skips the wait for the owner
//! of the volume, but not that one. `--accept-log-loss` gives up changes that
//! are only in a local log that is gone.
use std::env;
use std::path::PathBuf;
use std::sync::Arc;

use churnfs_core::engine::Fs;
use churnfs_nfs::cli::{self, Options};
use churnfs_nfs::exports::ExportRule;
use churnfs_nfs::local_log::{Durability, LocalReplies};
use churnfs_nfs::server;
use churnfs_nfs::throttle::{Throttle, ThrottleConfig};
use churnfs_object::liveness::CLOSE_LIMIT;
use churnfs_object::local_log::{LogDir, LogOptions, OpenError};
use churnfs_object::NodeLog;

/// The flags --cluster mode uses. Every other flag is refused there, so a
/// flag added later stays refused until it is wired into `run_cluster` and
/// listed here.
const CLUSTER_FLAGS: &[&str] = &[
    "--accept-log-loss",
    "--cluster",
    "--node-id",
    "--server-id",
    "--log-level",
    "--heartbeat-ms",
    "--stale-ms",
    "--stale-margin-ms",
    "--gc-delay-secs",
    "--grace-period-secs",
    "--txg-interval-ms",
    "--durability",
    "--log-dir",
    "--log-size",
    "--log-dir-may-vanish",
    "--admin-addr",
    "--admin-token-file",
    "--export",
    "--client-ops-per-sec",
    "--client-mib-per-sec",
    "--file-mib-per-sec",
    "--file-max-writers",
    "--max-connections",
    "--max-volumes",
    "--segment-cache-mib",
];

const SWITCHES: &[&str] = &[
    "--accept-log-loss",
    "--cluster",
    "--force-takeover",
    "--log-dir-may-vanish",
    "--promote-on-primary-loss",
    "--read-only",
];

/// The flags that take a value.
const VALUED: &[&str] = &[
    "--admin-addr",
    "--admin-token-file",
    "--client-mib-per-sec",
    "--client-ops-per-sec",
    "--ds-addr",
    "--durability",
    "--export",
    "--file-max-writers",
    "--file-mib-per-sec",
    "--gc-delay-secs",
    "--grace-period-secs",
    "--heartbeat-ms",
    "--lease-ttl",
    "--log-dir",
    "--log-level",
    "--log-size",
    "--max-clients",
    "--max-connections",
    "--max-volumes",
    "--metadata-sync",
    "--node-id",
    "--overflow-addr",
    "--quota",
    "--referrals",
    "--segment-cache-mib",
    "--server-id",
    "--snapshot-policy",
    "--stale-margin-ms",
    "--stale-ms",
    "--state-log-addr",
    "--state-wal",
    "--tail-state",
    "--txg-interval-ms",
];

/// Of these every value counts.
const REPEATED: &[&str] = &["--accept-log-loss", "--export", "--quota"];

/// Of these the last value counts: the server image begins with one.
const LAST_WINS: &[&str] = &["--log-dir"];

/// What is about the local log, which only the owner of a volume in a bucket has.
const LOG_FLAGS: &[&str] = &[
    "--durability",
    "--log-dir",
    "--log-size",
    "--log-dir-may-vanish",
];

const USAGE: &str = "usage: churnfs-server [--read-only] [--ds-addr <addr>] [--referrals <file>] [--node-id <id>] [--server-id <u32>] [--log-level <level>] [--lease-ttl <secs>] [--snapshot-policy <spec>] [--txg-interval-ms <ms>] [--durability local|s3] [--log-dir <dir>|none] [--log-size <n>] [--log-dir-may-vanish] [--metadata-sync on|off] [--grace-period-secs <s>] [--state-log-addr <addr>] [--tail-state <addr>] [--promote-on-primary-loss] [--max-clients <n>] [--overflow-addr <addr>] [--state-wal <path>] [--quota <uid>:<blocks>]... [--gc-delay-secs <s>] [--heartbeat-ms <ms>] [--stale-ms <ms>] [--stale-margin-ms <ms>] [--force-takeover] [--accept-log-loss[=<volume|uuid>]]... [--admin-addr <addr>] [--admin-token-file <path>] [--export <addr>/<len>[:ro|rw][,root_squash|no_root_squash]]... [--client-ops-per-sec <n>] [--client-mib-per-sec <n>] [--file-mib-per-sec <n>] [--file-max-writers <n>] [--max-connections <n>] [--segment-cache-mib <n>] [--max-volumes <n>] [--cluster] <image|s3://bucket/[root/]volume|s3://bucket/root (--cluster)> [addr]
limits: 0 means none, the default except for --max-connections (20000). --client-ops-per-sec counts COMPOUNDs, not the operations in them; the MiB limits count written bytes; a client is an IP address
--durability: what fsync and changes of names and attributes wait for, with a volume in a bucket. local (default): the log on the disk of this server; if another node takes the volume over, the last seconds are lost. s3: the bucket; a takeover loses nothing
--log-dir: where that log is, on a disk that lasts (default /var/lib/churnfs/<node id>); none: no log, so s3; the last one given counts. --log-size: default 8G, at least 256M
--metadata-sync off: for image files: answer changes of names and attributes before they are stored; a crash can take back those of the last moments (default on)
--segment-cache-mib: memory for cached segments of all object volumes together (default 512; 0 keeps none)
--max-volumes: with --cluster: how many volumes this node may serve, 1 to 1000 (default 1); give all nodes the same value
--accept-log-loss: open volumes although changes that clients were told of are only in a local log that is gone, and lose those; for this start, and all volumes or the named ones";

fn main() {
    server::limit_heaps();
    let args: Vec<String> = env::args().collect();
    cli::help(&args[1..], USAGE);
    if args.len() < 2 {
        eprintln!("{USAGE}");
        std::process::exit(2);
    }
    // Everything wrong is collected and ends the start below, before the volume
    // is opened: nobody gets a default where a value was meant.
    let mut opts = Options::parse(&args[1..], VALUED, SWITCHES, REPEATED, LAST_WINS);
    let read_only = opts.has("--read-only");
    let ds_addr = opts.address("--ds-addr");
    let referrals_file = opts.value("--referrals");
    let node_id = opts.text("--node-id");
    // Server id in the stateids this server issues
    // (docs/v40-state-partitioning.md §4.2). Explicit --server-id wins;
    // otherwise derive one from --node-id (FNV-1a hash, folded to 32 bits);
    // otherwise 0, for a random one.
    fn fnv1a_64(s: &str) -> u64 {
        let mut h: u64 = 0xcbf29ce484222325;
        for b in s.bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    }
    let in_u32 = format!("a number from 0 to {}", u32::MAX);
    let server_id_given = opts.has("--server-id");
    let server_id: u32 = opts
        .read("--server-id", &in_u32, |v| v.parse().ok())
        .or_else(|| {
            node_id
                .as_ref()
                .map(|n| ((fnv1a_64(n) ^ (fnv1a_64(n) >> 32)) as u32).max(1))
        })
        .unwrap_or(0);
    opts.read("--log-level", "error, warn, info or debug", |v| {
        churnfs_nfs::log::set_level(v).then_some(())
    });
    let lease_ttl: u64 = opts.number_in("--lease-ttl", 1..=YEAR).unwrap_or(30);
    let snapshot_policy = opts.value("--snapshot-policy");
    let txg_interval_ms: u64 = opts
        .number_in("--txg-interval-ms", 1..=DAY * 1000)
        .unwrap_or(100);
    let log = parse_log(&mut opts);
    // --metadata-sync on|off: whether changes of names and attributes in an
    // image are durable before the reply. Nobody shall believe they are by a typo.
    let on_or_off = |v: &str| match v {
        "on" => Some(true),
        "off" => Some(false),
        _ => None,
    };
    let metadata_sync = opts
        .read("--metadata-sync", "on or off", on_or_off)
        .unwrap_or(true);
    // Grace period after (re)start (RFC 7530 §8.4): reclaim accepted, new
    // state establishment gets NFS4ERR_GRACE. Default 90s (the NFS lease
    // duration). 0 disables it (reclaim impossible; clients re-establish
    // fresh) — only for single-writer dev/test setups.
    let grace_period_secs: u64 = opts.number_in("--grace-period-secs", 0..=DAY).unwrap_or(90);
    // --state-log-addr <addr>: serve the state mutation log for standby
    // tailing (§4.3 step 4). Primary side.
    let state_log_addr = opts.address("--state-log-addr");
    // --tail-state <addr>: tail the primary's state log (standby side).
    let tail_state = opts.address("--tail-state");
    // --promote-on-primary-loss: standby auto-promotes when the primary
    // is lost (tail connection breaks repeatedly).
    let promote_on_loss = opts.has("--promote-on-primary-loss");
    if promote_on_loss {
        eprintln!(
            "warning: --promote-on-primary-loss is experimental and can lose data: it may \
             promote while the primary is alive (docs/v40-state-partitioning.md, section 4.3)"
        );
    }
    // --max-clients <n>: admission control (§4.1 step 5). At the cap, new
    // SETCLIENTID gets NFS4ERR_DELAY. 0 (default) = unlimited.
    let max_clients: usize = opts.number("--max-clients").unwrap_or(0);
    // --overflow-addr <addr>: when at the client cap, redirect fresh mounts
    // (LOOKUP on root) to this server via NFS4ERR_MOVED.
    let overflow_addr = opts.read(
        "--overflow-addr",
        "like 10.0.0.2, n2:2049 or [fd00::2]:2049",
        |v| {
            let (host, port) = churnfs_nfs::referrals::host_port(v)?;
            Some(churnfs_nfs::referrals::location(&host, port))
        },
    );
    // --state-wal <path>: persistent state WAL (§4.4 step 6). Mutations are
    // fsynced to the WAL; on restart the WAL is replayed instead of
    // forcing clients through reclaim.
    let state_wal_path = opts.value("--state-wal");
    // --quota uid:blocks (repeatable).
    let mut quota_specs: Vec<(u32, u64)> = Vec::new();
    let mut bad_quotas = Vec::new();
    for v in opts.values("--quota") {
        let quota = v
            .split_once(':')
            .and_then(|(u, b)| Some((u.parse().ok()?, b.parse().ok()?)));
        match quota {
            Some(q) => quota_specs.push(q),
            None => bad_quotas.push(format!("--quota: '{v}' is not <uid>:<blocks>")),
        }
    }
    opts.errors.append(&mut bad_quotas);
    // --gc-delay-secs <s>: object volumes only; GC delays (default 60s
    // for segments, 600s for manifests) and the time until changes move
    // to the pages of the segment table (default 30s). For tests.
    let gc_delay_secs: Option<u64> = opts.number_in("--gc-delay-secs", 0..=YEAR);
    // Object volumes: heartbeat interval, stale-read bound T and the
    // takeover margin (defaults 2000 / 10000 / 5000 ms), and
    // --force-takeover to end the session of the current owner without
    // waiting (operators, fencing tests).
    let liveness = {
        let mut p = churnfs_object::LivenessPolicy::default();
        for (flag, least, time) in [
            ("--heartbeat-ms", 10, &mut p.interval),
            ("--stale-ms", 100, &mut p.stale_after),
            ("--stale-margin-ms", 0, &mut p.margin),
        ] {
            if let Some(ms) = opts.number_in(flag, least..=DAY * 1000) {
                *time = std::time::Duration::from_millis(ms);
            }
        }
        // Else the owner stops serving when one beat is late.
        if p.interval > p.stale_after / 2 {
            opts.errors.push(format!(
                "--heartbeat-ms ({}) must be at most half of --stale-ms ({})",
                p.interval.as_millis(),
                p.stale_after.as_millis()
            ));
        }
        p
    };
    let force_takeover = opts.has("--force-takeover");
    let accept_loss = churnfs_object::AcceptLoss {
        all: opts.is_bare("--accept-log-loss"),
        volumes: opts.values("--accept-log-loss").map(String::from).collect(),
    };
    // --admin-addr <addr>: metrics/health/admin HTTP (default: the NFS
    // port + 1000 on 127.0.0.1).
    let admin_arg = opts.address("--admin-addr");
    // --admin-token-file <path>: every POST on the admin port needs the
    // bearer token in this file.
    let admin_token_file = opts.value("--admin-token-file");
    // --export <rule> (repeatable, in order).
    let exports = parse_exports(&opts).unwrap_or_else(|e| {
        opts.errors.push(format!("--export: {e}"));
        Vec::new()
    });
    let mut limits = parse_limits(&mut opts);
    let cluster = opts.has("--cluster");
    // --max-volumes <n>: each beat of the session lists all of them, so more than
    // this needs another list.
    let max_volumes: u64 = opts.number_in("--max-volumes", 1..=1000).unwrap_or(1);
    // An unknown flag must not be taken for the image path, and cluster
    // mode must not ignore a flag it does not use.
    let mut errors = std::mem::take(&mut opts.errors);
    let flags = opts.rest.iter().filter(|a| a.starts_with('-'));
    errors.extend(flags.map(|a| format!("unknown flag {a}")));
    if cluster {
        // The next check says more about --metadata-sync.
        let known = |name: &&str| CLUSTER_FLAGS.contains(name) || *name == "--metadata-sync";
        let unused = opts.names().filter(|name| !known(name));
        errors.extend(unused.map(|name| format!("{name} is not supported with --cluster")));
    }
    if !cluster && opts.has("--max-volumes") {
        errors.push("--max-volumes: only with --cluster".into());
    }
    if let Some(volume) = opts.rest.first() {
        let bucket = cluster || churnfs_object::VolumeUri::is_volume_uri(volume);
        errors.extend(wrong_durability(&opts, bucket, read_only));
    }
    // Other nodes send clients to the address the id resolves to.
    if errors.is_empty() && cluster && node_id.is_none() {
        errors.push("--cluster needs --node-id".into());
    }
    let positional = &opts.rest;
    if errors.is_empty() {
        errors.extend(
            positional
                .iter()
                .skip(2)
                .map(|a| format!("'{a}' is one argument too many")),
        );
    }
    if errors.is_empty() && positional.is_empty() {
        errors.push("no image or volume given".into());
    }
    if !errors.is_empty() {
        for e in &errors {
            eprintln!("error: {e}");
        }
        eprintln!("churnfs-server --help lists the flags");
        std::process::exit(2);
    }
    let admin_token = admin_token_file.map(|path| {
        churnfs_nfs::admin_client::read_token(&path).unwrap_or_else(|e| {
            eprintln!("error: --admin-token-file: {e}");
            std::process::exit(2);
        })
    });
    // Before the volume is opened: a supervisor that starts the server again
    // and again would take the volume over each time.
    let snapshot_policy = snapshot_policy.map(|spec| {
        let policy = churnfs_nfs::snapshot_sched::SnapshotPolicy::parse(&spec);
        let policy = policy.unwrap_or_else(|e| {
            eprintln!("error: --snapshot-policy: {e}");
            std::process::exit(2);
        });
        (spec, policy)
    });
    let referrals = referrals_file.map(|f| {
        let table = churnfs_nfs::referrals::ReferralTable::load(std::path::Path::new(&f));
        let table = table.unwrap_or_else(|e| {
            eprintln!("error: --referrals: {f}: {e}");
            std::process::exit(2);
        });
        eprintln!("loaded referrals from {f}");
        table
    });
    let addr = positional
        .get(1)
        .cloned()
        .unwrap_or_else(|| "127.0.0.1:2049".into());
    check_listen_addr(&addr);
    for warning in limits.fit(server::raise_open_files(), server::memory_maps()) {
        eprintln!("{warning}");
    }
    eprintln!("{limits}");
    if cluster || churnfs_object::VolumeUri::is_volume_uri(&positional[0]) {
        // Before the first volume is opened.
        churnfs_object::set_process_cache(limits.segment_cache);
    }
    if let (true, Some(node_id)) = (cluster, &node_id) {
        // Plan phase 4: a node of the cluster at s3://bucket/root.
        run_cluster(&ClusterArgs {
            uri: positional[0].clone(),
            addr,
            node: node_id.clone(),
            liveness,
            gc_delay_secs,
            accept_loss,
            grace_period_secs,
            txg_interval_ms,
            max_volumes: max_volumes as usize,
            log,
            admin_addr: admin_arg,
            admin_token,
            exports,
            limits,
            // Only an explicit --server-id: see run_cluster.
            server_id: if server_id_given { server_id } else { 0 },
        });
    }
    // Before the volume is opened: a file of another version ends the server,
    // which would look like a crash to the next owner.
    let state_wal = state_wal_path.map(|path| {
        let (wal, existing) = churnfs_nfs::state_wal::StateWal::open(std::path::Path::new(&path))
            .unwrap_or_else(|e| state_wal_error(&path, &e));
        (path, wal, existing)
    });
    let image = std::path::Path::new(&positional[0]);
    let volume_uri = if churnfs_object::VolumeUri::is_volume_uri(&positional[0]) {
        Some(
            churnfs_object::VolumeUri::parse(&positional[0]).unwrap_or_else(|e| {
                eprintln!("error: {e}");
                std::process::exit(2);
            }),
        )
    } else {
        None
    };
    // A read-only server takes no exclusive lock, so it can serve an image
    // that a primary or replication receiver holds open for writing.
    let (local, log_dir) = match volume_uri.is_some() && !read_only {
        true => open_log(&log, &node_id.clone().unwrap_or_else(default_node)),
        false => (Default::default(), Err("nobody asked for one".into())),
    };
    let mut replica = None;
    let mut owned = None;
    let mut fs = match &volume_uri {
        Some(uri) => {
            let (fs, r, o) = open_object_volume(
                uri,
                read_only,
                node_id.as_deref(),
                gc_delay_secs,
                &liveness,
                force_takeover,
                accept_loss,
                (log_dir, Arc::clone(&local)),
            );
            replica = r;
            owned = o;
            fs
        }
        None => if read_only {
            Fs::open_read_only(image)
        } else {
            Fs::open(image)
        }
        .unwrap_or_else(|e| {
            eprintln!("error: open {}: {e}", positional[0]);
            std::process::exit(1);
        }),
    };
    if let Some((_, lease)) = &owned {
        let node = node_id.clone().unwrap_or_else(default_node);
        begin_replies(&local, lease.log(), &log, &node);
    }

    // Per-UID block quotas (write limits; meaningless when read-only).
    if read_only && !quota_specs.is_empty() {
        eprintln!("warning: --quota ignored in read-only mode");
    }
    for (uid, blocks) in quota_specs.iter().filter(|_| !read_only) {
        fs.set_quota(*uid, *blocks).unwrap();
        eprintln!("quota: uid {uid} limited to {blocks} blocks");
    }

    // Leader lease: acquire on startup if --node-id is given (and not read-only).
    // The lease prevents split-brain: two primaries cannot both hold it.
    // Object volumes need no lease: the manifest log fences a replaced
    // owner (its next commit fails, and the watchdog below exits).
    let lease_node = node_id.clone().filter(|_| volume_uri.is_none());
    if let Some(ref nid) = lease_node {
        if read_only {
            eprintln!("warning: --node-id ignored in read-only mode");
        } else {
            match fs.lease_acquire(nid, lease_ttl) {
                Ok(true) => eprintln!("acquired write lease as '{nid}' (ttl {lease_ttl}s)"),
                Ok(false) => {
                    eprintln!("error: write lease held by another node; refusing to start");
                    std::process::exit(1);
                }
                Err(e) => {
                    eprintln!("error acquiring lease: {e:?}");
                    std::process::exit(1);
                }
            }
            // Background renewal. If we lose the lease, fence ourselves.
            let image_path = positional[0].clone();
            let nid_clone = nid.clone();
            std::thread::spawn(move || {
                let renew_interval = std::time::Duration::from_secs((lease_ttl / 3).max(1));
                loop {
                    std::thread::sleep(renew_interval);
                    // Read-only: the serving Fs holds the exclusive-open
                    // lock, so a plain Fs::open would collide with it.
                    // Lease renewal works on a read-only handle.
                    let mut fs = match Fs::open_read_only(std::path::Path::new(&image_path)) {
                        Ok(fs) => fs,
                        Err(e) => {
                            eprintln!("lease renew: failed to open image: {e:?}; fencing");
                            std::process::exit(1);
                        }
                    };
                    match fs.lease_renew(&nid_clone, lease_ttl) {
                        Ok(true) => {}
                        Ok(false) => {
                            eprintln!("lease lost to another node; fencing (exiting)");
                            std::process::exit(1);
                        }
                        Err(e) => {
                            eprintln!("lease renew failed: {e:?}; fencing");
                            std::process::exit(1);
                        }
                    }
                }
            });
        }
    }

    // From here on clients get file handles.
    if let Err(e) = fs.numbers_go_out() {
        eprintln!("error: commit to {}: {e}", positional[0]);
        std::process::exit(1);
    }

    eprintln!(
        "serving {} on {addr}{}{}",
        positional[0],
        if read_only { " (read-only)" } else { "" },
        ds_addr
            .as_ref()
            .map(|a| format!(" (ds: {a})"))
            .unwrap_or_default(),
    );
    let shared = if read_only {
        // Reload-on-change watches an image file; a read-only object
        // volume serves the generation it opened.
        let path = volume_uri
            .is_none()
            .then(|| std::path::PathBuf::from(&positional[0]));
        server::Shared::new_read_only(fs, path)
    } else if let Some((sink, _)) = &owned {
        // The volume says when ownership is unconfirmed; everything gets
        // DELAY then (stale-read bound).
        server::Shared::new_volume_with(fs, sink.clone(), Arc::clone(&local))
    } else {
        server::Shared::new(fs)
    };
    exit_on_half_applied(&shared);
    if let Some(replica) = replica {
        // A read replica follows the manifest log: it swaps in each new
        // generation the owner commits, then moves its pin.
        let follow_shared = shared.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_secs(1));
            match replica.refresh(|new_fs| follow_shared.follow(new_fs)) {
                Ok(Some(g)) => eprintln!("replica: now at generation {g}"),
                Ok(None) => {}
                Err(e) => eprintln!("replica: refresh failed: {e}"),
            }
        });
    }
    if volume_uri.is_some() && !read_only {
        // A fenced owner must stop serving: another node owns the volume
        // and anything this one still answered from memory may be stale.
        // One that handed the volume off is done, whether the request or a
        // retry in the background made the last commit.
        let fenced_slot = shared.slot();
        let (watched, state) = (owned.clone(), shared.state.clone());
        let log = Arc::clone(&local);
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_millis(200));
            state.end_grace_periods();
            if let Some((sink, lease)) = &watched {
                if sink.handed_off() {
                    eprintln!("the volume was handed off; exiting");
                    // Let the reply to the handoff request go out first.
                    std::thread::sleep(std::time::Duration::from_millis(200));
                    log.close(CLOSE_LIMIT);
                    let _ = lease.stop();
                    std::process::exit(0);
                }
            }
            let fenced = watched.as_ref().is_some_and(|(s, _)| s.is_fenced())
                || match fenced_slot.fs.try_read() {
                    Ok(f) => f.is_fenced(),
                    // A change may hold it for as long as the store does not
                    // answer.
                    Err(std::sync::TryLockError::WouldBlock) => false,
                    Err(std::sync::TryLockError::Poisoned(_)) => true,
                };
            if fenced {
                eprintln!("fenced: another node took the volume or ended our session; exiting");
                std::process::exit(3);
            }
        });
    }
    shared.set_server_id(server_id);
    eprintln!("server-id {} (qualifies stateids)", shared.server_id());
    if max_clients > 0 {
        shared.state.set_max_clients(max_clients);
        eprintln!("admission control: max {max_clients} clients");
    }
    let mut shared = shared;
    if let Some((sink, _)) = &owned {
        // Planned move: commit, stop serving, commit a last manifest
        // naming the successor (writers excluded), then stop cleanly. The
        // first commit completes one left by a failed upload, which must
        // not name the successor: nothing can follow the one that does.
        // The watchdog above exits once the last commit is made.
        let sink = sink.clone();
        let slot = shared.slot();
        shared.admin_handoff = Some(std::sync::Arc::new(move |to: &str| {
            let mut fs = slot
                .fs
                .write()
                .map_err(|_| "filesystem lock poisoned".to_string())?;
            let committed = fs.commit();
            if sink.handed_off() {
                // It was the last commit of an earlier request.
                let to = sink.last_manifest().successor.unwrap_or_default();
                return Ok(format!("already handed off to {to}"));
            }
            committed.map_err(|e| format!("commit before the handoff failed: {e:?}"))?;
            sink.begin_handoff(to).map_err(|e| e.to_string())?;
            if let Err(e) = fs.commit() {
                return Err(if sink.cancel_handoff() {
                    format!("handoff commit failed: {e:?}")
                } else {
                    format!(
                        "handoff commit failed: {e:?}; its outcome is unknown: \
                         no longer serving the volume, retrying the commit"
                    )
                });
            }
            let gen = sink.last_manifest().generation;
            eprintln!("handed the volume off to '{to}' at generation {gen}");
            Ok(format!("handed off to {to} at generation {gen}"))
        }));
    }
    if let Some(addr) = overflow_addr {
        shared.set_overflow_addr(addr.clone());
        eprintln!("admission control overflow -> {addr}");
    }
    // Changes that clients had been told of may be gone, and since then no
    // grace period is complete.
    let loss = (owned.as_ref()).is_some_and(|(sink, _)| sink.loss().is_some_and(|l| l.open));
    // Persistent state WAL (§4.4 step 6), for image files. If the WAL exists,
    // replay it: its IDs stay valid beside those this process issues. Otherwise
    // begin it.
    if let Some((path, mut wal, existing)) = state_wal {
        let replayed = wal.begin(&shared.state, existing.is_some());
        match replayed.unwrap_or_else(|e| state_wal_error(&path, &e)) {
            Some(got) => {
                eprintln!("state WAL replayed: {} records", got.records);
                if got.torn > 0 {
                    eprintln!("state WAL: {} bytes at its end were torn", got.torn);
                }
            }
            None => eprintln!("state WAL initialized at {path}"),
        }
        shared.state.set_wal(wal);
    }
    // RFC 7530 §8.4: every (re)start enters the grace period so clients can
    // reclaim pre-restart state. 0 disables it (tests/development).
    let grace = std::time::Duration::from_secs(grace_period_secs);
    match &owned {
        Some((sink, _)) => shared.begin_grace_of(sink, grace, loss),
        None => shared.enter_grace_period_for(grace),
    }
    if grace.is_zero() {
        eprintln!("grace period disabled");
    } else {
        eprintln!("grace period {grace_period_secs}s");
    }
    let shared = match ds_addr {
        Some(a) => shared.with_ds_addr(a),
        None => shared,
    };
    let mut shared = match referrals {
        Some(table) => shared.with_referrals(table),
        None => shared,
    };

    shared.exports = std::sync::Arc::new(exports);
    limits.set(&mut shared);
    let lease = owned.as_ref().map(|(_, lease)| lease);
    shared.lease = lease.map(std::sync::Arc::downgrade);

    // Metrics/health/admin HTTP endpoint.
    shared.admin_token = admin_token;
    if let Some(m) = admin_addr(admin_arg.as_deref(), &addr) {
        spawn_admin(m, shared.clone());
    }

    // State mutation log tail server (primary side, §4.3 step 4).
    if let Some(log_addr) = state_log_addr {
        let log_state = shared.state.clone();
        // Before the first client can change any state.
        log_state.keep_log();
        eprintln!("state log tail server on {log_addr}");
        std::thread::spawn(move || {
            if let Err(e) = churnfs_nfs::state_log::serve_tail(&log_addr, log_state) {
                eprintln!("state log server error: {e}");
            }
        });
    }

    // State log tail client (standby side, §4.3 step 4).
    if let Some(primary) = tail_state {
        let tail_state = shared.state.clone();
        let promote_shared = shared.clone();
        eprintln!("tailing state log from {primary}");
        std::thread::spawn(move || {
            churnfs_nfs::state_log::tail_forever(&primary, tail_state, 1, move || {
                if promote_on_loss {
                    eprintln!("promoting to primary!");
                    if let Err(e) = promote_shared.promote() {
                        eprintln!("promotion failed: {e}");
                    } else {
                        eprintln!("promoted: now serving as primary");
                    }
                } else {
                    eprintln!("primary lost; not promoting (--promote-on-primary-loss not set)");
                }
            });
        });
    }

    // Transaction group sync interval. Shared::new already started the
    // background sync thread; just tune its interval. A standby uses it
    // once it is promoted.
    shared.set_txg_interval_ms(txg_interval_ms);
    shared.set_metadata_sync(metadata_sync);
    if !read_only {
        eprintln!("txg sync every {txg_interval_ms}ms");
        if !metadata_sync {
            eprintln!(
                "warning: --metadata-sync off: a crash can take back changes of names and \
                 attributes that clients were told of"
            );
        }
    }

    // Telescoping snapshot scheduler (NetApp-style). Ticks once a minute;
    // creates timestamped snapshots per tier and prunes beyond keep counts.
    if let Some((spec, policy)) = snapshot_policy {
        if read_only {
            eprintln!("warning: --snapshot-policy ignored in read-only mode");
        } else {
            eprintln!("snapshot scheduler: {spec}");
            let slot = shared.slot();
            std::thread::spawn(move || {
                let tick = std::time::Duration::from_secs(60);
                loop {
                    std::thread::sleep(tick);
                    let now = std::time::SystemTime::now();
                    let events = match policy.run_on(&slot, now) {
                        Ok(ev) => ev,
                        Err(e) => {
                            eprintln!("snapshot scheduler: error: {e}");
                            continue;
                        }
                    };
                    for ev in &events {
                        match ev {
                            churnfs_nfs::snapshot_sched::SchedEvent::Created {
                                name, id, ..
                            } => {
                                eprintln!("snapshot scheduler: created {name} (id {id})")
                            }
                            churnfs_nfs::snapshot_sched::SchedEvent::Pruned {
                                name, id, ..
                            } => {
                                eprintln!("snapshot scheduler: pruned {name} (id {id})")
                            }
                            churnfs_nfs::snapshot_sched::SchedEvent::SkippedCollision {
                                name,
                                ..
                            } => {
                                eprintln!("snapshot scheduler: name collision, skipped {name}")
                            }
                        }
                    }
                }
            });
        }
    }

    if let Err(e) = server::serve(&addr, shared) {
        // What the bucket did not get is at least in the log.
        local.close(CLOSE_LIMIT);
        eprintln!("server error: {e:?}");
        std::process::exit(1);
    }
    local.ends();
    // Stopped serving and committed: takers need not wait for us.
    if let Some((_, lease)) = owned {
        last_beat(&lease);
    }
}

/// Tell other nodes that this one has stopped, so that they need not wait.
/// Only after a last commit that succeeded.
fn last_beat(lease: &churnfs_object::NodeLease) {
    match lease.stop_clean() {
        Ok(()) => eprintln!("session: stopped"),
        Err(e) => eprintln!("session: the last beat failed: {e}"),
    }
}

/// End the process if the store does not honour conditional writes, or does
/// not answer for so long that no owner could go on.
fn check_store(
    bucket: &dyn churnfs_object::Bucket,
    uri: &churnfs_object::VolumeUri,
    liveness: &churnfs_object::LivenessPolicy,
) {
    let patience = liveness.stale_after;
    churnfs_object::check_conditional_writes(bucket, &uri.root, patience).unwrap_or_else(|e| {
        eprintln!("error: s3://{}/{}: {e}", uri.bucket, uri.root);
        std::process::exit(1);
    });
}

type Owned = (
    std::sync::Arc<churnfs_object::ObjectVolume>,
    std::sync::Arc<churnfs_object::NodeLease>,
);

/// Open an object volume: take it over as `node_id` (default: the
/// hostname), or open its newest generation read-only.
fn open_object_volume(
    uri: &churnfs_object::VolumeUri,
    read_only: bool,
    node_id: Option<&str>,
    gc_delay_secs: Option<u64>,
    liveness: &churnfs_object::LivenessPolicy,
    force_takeover: bool,
    accept_loss: churnfs_object::AcceptLoss,
    (log, notify): (Result<LogDir, String>, Arc<LocalReplies>),
) -> (
    Fs,
    Option<std::sync::Arc<churnfs_object::ReadReplica>>,
    Option<Owned>,
) {
    let bucket = churnfs_object::uri::connect(uri).unwrap_or_else(|e| {
        eprintln!("error: connect {uri}: {e}");
        std::process::exit(1);
    });
    let node = node_id.map(str::to_string).unwrap_or_else(default_node);
    // Only once: what the name leads to later is another volume.
    let find = || {
        churnfs_object::names::resolve(bucket.as_ref(), &uri.root, &uri.volume).unwrap_or_else(
            |e| {
                eprintln!("error: open {uri}: {e}");
                std::process::exit(1);
            },
        )
    };
    if read_only {
        let volume = find();
        // A read replica: pins what it serves, follows the log.
        return match churnfs_object::open_replica(bucket.clone(), &uri.root, volume, &node) {
            Ok((fs, r)) => {
                eprintln!(
                    "replica '{node}' of {uri} (volume {volume}) at generation {}",
                    r.generation()
                );
                (fs, Some(r), None)
            }
            Err(e) => {
                eprintln!("error: open {uri}: {e}");
                std::process::exit(1);
            }
        };
    }
    // Begin a session, then wait until the volume is free: the session of its
    // owner has ended, or it names us.
    let (lease, volume) = churnfs_object::uri::connect_with(uri, &liveness.limits())
        .and_then(|b| {
            check_store(b.as_ref(), uri, liveness);
            let volume = find();
            let (policy, only) = (liveness.clone(), Some(volume));
            let accept = accept_loss.of_one(&uri.volume.to_string(), volume);
            let started = churnfs_object::NodeLease::start_with_log(
                b, &uri.root, &node, policy, log, notify, only, accept,
            )?;
            started.lease.judge_records(Arc::clone(&bucket))?;
            Ok((started.lease, volume))
        })
        .unwrap_or_else(|e| {
            eprintln!("error: session of '{node}' in {uri}: {e}");
            std::process::exit(1);
        });
    let acquired = if force_takeover {
        churnfs_object::force_volume(&bucket, &uri.root, volume, &lease, false)
            .map(|(fs, sink)| (fs, sink, "forced"))
    } else {
        churnfs_object::acquire_volume(&bucket, &uri.root, volume, &lease, |m| eprintln!("{m}"))
            .map(|(fs, sink, why)| (fs, sink, why.reason()))
    };
    match acquired {
        Ok((fs, sink, why)) => {
            let m = sink.last_manifest();
            eprintln!(
                "took over {uri} as '{node}' ({why}): generation {} epoch {} (volume {volume})",
                m.generation, m.epoch
            );
            if sink.needs_old_records() {
                let n = sink.replayed();
                eprintln!("volume {volume}: replayed {n} changes from the log of this node");
            }
            if let Some(secs) = gc_delay_secs {
                // Tests: one knob for every GC delay and interval.
                let d = std::time::Duration::from_secs(secs);
                sink.set_gc_policy(churnfs_object::GcPolicy {
                    min_delay: d,
                    settle_delay: d,
                    orphan_scan_interval: d,
                    manifest_min_age: d,
                    merge_after: d,
                    ..churnfs_object::GcPolicy::default()
                });
                eprintln!("gc delay {secs}s");
            }
            sink.start_gc_thread();
            (fs, None, Some((sink, lease)))
        }
        Err(e) => {
            eprintln!("error: take over {uri}: {e}");
            std::process::exit(1);
        }
    }
}

fn state_wal_error(path: &str, e: &std::io::Error) -> ! {
    eprintln!("error: state WAL {path}: {e}");
    std::process::exit(1)
}

/// Exit when a change fails halfway, before anyone reads the half-applied
/// state: the next start reopens the last committed state. This is a crash,
/// not a clean stop, so the session is not stopped either. It holds for
/// volumes and generations that come later too.
fn exit_on_half_applied(shared: &server::Shared) {
    shared.set_on_half_applied(std::sync::Arc::new(|e: &str| {
        // Not eprintln!, which panics if stderr is closed.
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr(),
            "fatal: a change failed halfway ({e}); exiting to reopen the last committed state. \
             If this repeats or a block is corrupt, restarting does not help: \
             run churnfs-fsck and restore, or serve with --read-only"
        );
        std::process::exit(4);
    }));
}

/// This node's id when `--node-id` is not given: the hostname, or "churnfs"
/// on a host without one.
fn default_node() -> String {
    node_name(
        std::fs::read_to_string("/etc/hostname").ok(),
        std::env::var("HOSTNAME").ok(),
    )
}

/// The name in /etc/hostname, else the one in $HOSTNAME.
fn node_name(file: Option<String>, env: Option<String>) -> String {
    [file, env]
        .into_iter()
        .flatten()
        .map(|name| name.trim().to_string())
        .find(|name| !name.is_empty())
        .unwrap_or_else(|| "churnfs".to_string())
}

/// End the process if the server cannot listen on `addr`: with 2 if it is no
/// address with a port, with 1 if its name does not resolve now.
fn check_listen_addr(addr: &str) {
    use std::net::ToSocketAddrs;
    if let Err(e) = addr.to_socket_addrs() {
        eprintln!("error: cannot listen on '{addr}', which should be like 0.0.0.0:2049: {e}");
        let wrong = e.kind() == std::io::ErrorKind::InvalidInput;
        std::process::exit(if wrong { 2 } else { 1 });
    }
}

/// Where the metrics/health/admin endpoint listens: `explicit`
/// (--admin-addr), else the port of the NFS address `nfs` + 1000, on
/// loopback whatever the NFS host is. None above port 64535 (ephemeral test
/// ports): no endpoint then.
fn admin_addr(explicit: Option<&str>, nfs: &str) -> Option<String> {
    if let Some(a) = explicit {
        return Some(a.to_string());
    }
    let port: u16 = nfs.rsplit(':').next()?.parse().unwrap_or(2049);
    port.checked_add(1000).map(|p| format!("127.0.0.1:{p}"))
}

/// Serve the metrics/health/admin endpoint in a thread. NFS is served even
/// if it fails.
fn spawn_admin(addr: String, shared: server::Shared) {
    std::thread::spawn(move || {
        if let Err(e) = server::serve_metrics(&addr, &shared) {
            eprintln!("admin port {addr}: {e:?}");
        }
    });
}

/// The address of the admin port of another node, which is set up like this one,
/// whose admin port is `ours`.
fn admin_of(host: &str, ours: &str) -> String {
    let port = ours.rsplit(':').next().unwrap_or_default();
    match host.contains(':') {
        true => format!("[{host}]:{port}"),
        false => format!("{host}:{port}"),
    }
}

/// The `--export` rules in order. A bad one is an error, never skipped: it
/// would let in the wrong clients.
fn parse_exports(opts: &Options) -> Result<Vec<ExportRule>, String> {
    opts.values("--export").map(ExportRule::parse).collect()
}

/// The limits on clients, where 0 means none, and on the segment cache.
#[derive(Debug, Clone, PartialEq)]
struct Limits {
    throttle: ThrottleConfig,
    max_connections: usize,
    /// Bytes. Here 0 means that nothing is cached.
    segment_cache: u64,
}

impl Limits {
    /// Lower the number of connections to what `files` open files and `maps`
    /// memory maps allow (None: any number). Returns a warning for each of
    /// them that allows fewer than were asked for.
    fn fit(&mut self, files: Option<u64>, maps: Option<u64>) -> Vec<String> {
        let wanted = self.max_connections;
        let files = files.map(|n| {
            let why = format!(
                "this process may open only {n} files, and it has raised its limit as far as it \
                 may (see ulimit -Hn, or LimitNOFILE in systemd)"
            );
            (server::connections_for_files(n), why)
        });
        let maps = maps.map(|n| {
            let why = format!(
                "this process may have only {n} memory maps, and each connection takes 4 (see \
                 sysctl vm.max_map_count)"
            );
            (server::connections_for_maps(n), why)
        });
        let mut warnings = Vec::new();
        for (room, why) in files.into_iter().chain(maps) {
            if wanted > room {
                warnings.push(format!(
                    "warning: at most {room} connections instead of {wanted}: {why}"
                ));
            }
            self.max_connections = match self.max_connections {
                0 => room,
                n => n.min(room),
            };
        }
        warnings
    }

    /// Use these in `shared`. Call it before serving.
    fn set(&self, shared: &mut server::Shared) {
        shared.throttle = std::sync::Arc::new(Throttle::new(self.throttle.clone()));
        shared.max_connections = self.max_connections;
    }
}

impl std::fmt::Display for Limits {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let show = |n: f64| match n > 0.0 {
            true => n.to_string(),
            false => "off".to_string(),
        };
        let t = &self.throttle;
        write!(
            f,
            "limits: client-ops/s {}, client-MiB/s {}, file-MiB/s {}, writers per file {}, \
             connections {}",
            show(t.client_ops_per_sec),
            show(t.client_bytes_per_sec / MIB),
            show(t.file_bytes_per_sec / MIB),
            show(t.file_max_writers as f64),
            show(self.max_connections as f64),
        )
    }
}

const DAY: u64 = 24 * 60 * 60;
const YEAR: u64 = 365 * DAY;
const MIB: f64 = 1024.0 * 1024.0;

/// The limits on the command line. A bad value is an error in `opts`: the
/// server must not start with another limit than the operator meant.
fn parse_limits(opts: &mut Options) -> Limits {
    const FROM_0: &str = "a number from 0 up";
    let mut rate = |flag: &str, unit: f64| {
        let read = |v: &str| {
            let n = v.parse::<f64>().ok()? * unit;
            (n.is_finite() && n >= 0.0).then_some(n)
        };
        opts.read(flag, FROM_0, read)
    };
    let mut throttle = ThrottleConfig::default();
    if let Some(n) = rate("--client-ops-per-sec", 1.0) {
        throttle.client_ops_per_sec = n;
    }
    if let Some(n) = rate("--client-mib-per-sec", MIB) {
        throttle.client_bytes_per_sec = n;
    }
    if let Some(n) = rate("--file-mib-per-sec", MIB) {
        throttle.file_bytes_per_sec = n;
    }
    if let Some(n) = opts.number("--file-max-writers") {
        throttle.file_max_writers = n;
    }
    let bytes = |v: &str| v.parse::<u64>().ok()?.checked_mul(1 << 20);
    Limits {
        throttle,
        max_connections: opts
            .number("--max-connections")
            .unwrap_or(server::DEFAULT_MAX_CONNECTIONS),
        segment_cache: opts
            .read("--segment-cache-mib", FROM_0, bytes)
            .unwrap_or(512 << 20),
    }
}

struct ClusterArgs {
    uri: String,
    addr: String,
    node: String,
    liveness: churnfs_object::LivenessPolicy,
    gc_delay_secs: Option<u64>,
    accept_loss: churnfs_object::AcceptLoss,
    grace_period_secs: u64,
    txg_interval_ms: u64,
    max_volumes: usize,
    log: LogArgs,
    admin_addr: Option<String>,
    admin_token: Option<String>,
    exports: Vec<ExportRule>,
    limits: Limits,
    server_id: u32,
}

/// What the command line says about the local log.
struct LogArgs {
    level: Durability,
    /// `--log-dir`, if it is given.
    dir: Option<String>,
    options: LogOptions,
}

fn parse_log(opts: &mut Options) -> LogArgs {
    let level = opts.read("--durability", "local or s3", |v| match v {
        "local" => Some(Durability::Local),
        "s3" => Some(Durability::S3),
        _ => None,
    });
    let size = opts.size("--log-size", 256 << 20);
    LogArgs {
        level: level.unwrap_or(Durability::Local),
        dir: opts.text("--log-dir"),
        options: LogOptions {
            size: size.unwrap_or(LogOptions::default().size),
            may_vanish: opts.has("--log-dir-may-vanish"),
        },
    }
}

/// The options about durability that this volume cannot have.
fn wrong_durability(opts: &Options, bucket: bool, read_only: bool) -> Vec<String> {
    let mut wrong = Vec::new();
    if bucket && opts.has("--metadata-sync") {
        wrong.push(
            "--metadata-sync: only for an image file; a volume in a bucket has --durability".into(),
        );
    }
    // With --cluster it is refused like every option that is not for a cluster.
    if bucket && opts.has("--state-wal") && !opts.has("--cluster") {
        wrong.push(
            "--state-wal: only for an image file: another node may have had the volume \
             meanwhile and given its locks to others"
                .into(),
        );
    }
    let why = match (bucket, read_only) {
        (false, _) => "only for a volume in a bucket",
        (true, true) => "not with --read-only, which confirms no changes",
        (true, false) => return wrong,
    };
    // The server image always begins with --log-dir none.
    let none = |flag: &str| flag == "--log-dir" && opts.value(flag).as_deref() == Some("none");
    let given = LOG_FLAGS.iter().filter(|f| opts.has(f) && !none(f));
    wrong.extend(given.map(|flag| format!("{flag}: {why}")));
    wrong
}

/// The directory for the log of `node`. An error says why there is none, and
/// whether that is what was asked for.
fn log_dir(given: Option<&str>, node: &str) -> Result<PathBuf, (String, bool)> {
    match given {
        Some("none") => Err(("of --log-dir none".into(), true)),
        Some(dir) => Ok(dir.into()),
        None => match churnfs_object::keys::validate_id("node id", node) {
            Ok(()) => Ok(PathBuf::from("/var/lib/churnfs").join(node)),
            Err(e) => Err((format!("there is no default for --log-dir: {e}"), false)),
        },
    }
}

/// Before the session of this node begins: what answers clients, and the directory
/// of the log, locked, or why there is none. Exits if the directory is there but is
/// not ours to use.
fn open_log(args: &LogArgs, node: &str) -> (Arc<LocalReplies>, Result<LogDir, String>) {
    let local = LocalReplies::new(args.level, Default::default());
    let dir = match log_dir(args.dir.as_deref(), node) {
        Ok(dir) => dir,
        Err((why, asked)) => {
            local.no_log(&why, asked);
            return (local, Err(format!("there is none, because {why}")));
        }
    };
    // A start before may have left changes in it that only it has.
    if args.level == Durability::S3 && !churnfs_object::local_log::is_there(&dir) {
        return (
            local,
            Err("there is none, because of --durability s3".into()),
        );
    }
    match LogDir::lock(&dir, &args.options) {
        Ok(locked) => (local, Ok(locked)),
        Err(e @ (OpenError::Locked | OpenError::OtherVersion { .. })) => {
            eprintln!("error: the directory {} of the log: {e}", dir.display());
            std::process::exit(1);
        }
        Err(e) => {
            let why = format!("the directory {} cannot be used: {e}", dir.display());
            local.no_log(&why, false);
            (local, Err(why))
        }
    }
}

/// Once the session has begun, whose log is `log`: print what a reply stands for, as
/// soon as that is known. Only this may call `LocalReplies::use_log`: a log that the
/// next start does not repeat must confirm nothing.
fn begin_replies(local: &Arc<LocalReplies>, log: &Arc<NodeLog>, args: &LogArgs, node: &str) {
    if let Ok(dir) = log_dir(args.dir.as_deref(), node) {
        local.use_log(Arc::clone(log), &dir.display().to_string());
    }
    local.watch(|level| eprintln!("durability: {level}"));
}

/// Whether the server gets an IPv6 address if it listens on `addr`.
fn is_ipv6(addr: &str) -> bool {
    use std::net::ToSocketAddrs;
    let first = addr.to_socket_addrs().ok().and_then(|mut l| l.next());
    first.is_some_and(|a| a.is_ipv6())
}

/// Serve as a node of the cluster at `s3://bucket/root` (plan phase 4):
/// the namespace root, plus the volumes the controller assigns to this
/// node. Exits 0 after handing a volume off (planned move) and 3 when
/// fenced; a supervisor restarts it as a fresh node. Until item 4.14 that
/// ends its other volumes too, like any stop: with a last commit.
fn run_cluster(a: &ClusterArgs) -> ! {
    use std::sync::atomic::{AtomicBool, AtomicI32, Ordering::SeqCst};
    use std::sync::OnceLock;
    let parsed = churnfs_object::VolumeUri::parse(&format!("{}/_", a.uri.trim_end_matches('/')))
        .unwrap_or_else(|e| {
            eprintln!("error: --cluster {}: {e}", a.uri);
            std::process::exit(2);
        });
    let connected = |bucket: std::io::Result<Arc<dyn churnfs_object::Bucket>>| {
        bucket.unwrap_or_else(|e| {
            eprintln!("error: connect {}: {e}", a.uri);
            std::process::exit(1);
        })
    };
    let bucket = connected(churnfs_object::uri::connect(&parsed));
    let limits = a.liveness.limits();
    let liveness_bucket = connected(churnfs_object::uri::connect_with(&parsed, &limits));
    let node = a.node.clone();
    let gc = a.gc_delay_secs.map(|secs| {
        let d = std::time::Duration::from_secs(secs);
        churnfs_object::GcPolicy {
            min_delay: d,
            settle_delay: d,
            orphan_scan_interval: d,
            manifest_min_age: d,
            merge_after: d,
            ..churnfs_object::GcPolicy::default()
        }
    });
    // Clients reach another node by its address on the clients' network; its
    // node id resolves to it here (fs_locations carries no port: 2049).
    // Empty if it does not resolve now. IPv6 only if this node listens on
    // it: the nodes of a cluster are set up alike.
    let ipv6 = is_ipv6(&a.addr);
    let address_of = Arc::new(move |n: &str| {
        use std::net::ToSocketAddrs;
        let found: Vec<_> = (n, 2049)
            .to_socket_addrs()
            .map(Iterator::collect)
            .unwrap_or_default();
        found
            .iter()
            .find(|s| s.is_ipv4())
            .or(found.first().filter(|_| ipv6))
            .map(|s| s.ip().to_string())
            .unwrap_or_default()
    });
    let ours = address_of(&node);
    if ours.is_empty() {
        eprintln!("error: node id {node} does not resolve to an address");
        std::process::exit(1);
    }
    let is_loopback = |ip: &str| {
        ip.parse()
            .is_ok_and(|ip: std::net::IpAddr| ip.is_loopback())
    };
    let listens_on = a.addr.rsplit_once(':').map_or("", |(host, _)| host);
    if is_loopback(&ours) && !is_loopback(listens_on.trim_matches(['[', ']'])) {
        eprintln!(
            "warning: node id {node} resolves to {ours}, a loopback address: if other hosts \
             resolve it like that too, clients they refer to this node do not get here"
        );
    }
    check_store(liveness_bucket.as_ref(), &parsed, &a.liveness);
    let cfg = churnfs_nfs::cluster::ClusterConfig {
        bucket,
        liveness_bucket: Some(liveness_bucket),
        root: parsed.root.clone(),
        node: node.clone(),
        liveness: a.liveness.clone(),
        gc,
        grace: std::time::Duration::from_secs(a.grace_period_secs),
        address_of,
    };
    let (local, log_dir) = open_log(&a.log, &node);
    let mut shared = server::Shared::new(churnfs_nfs::cluster::placeholder_fs());
    shared.set_local_replies(Arc::clone(&local));
    shared.set_max_volumes(a.max_volumes);
    exit_on_half_applied(&shared);
    shared.exports = Arc::new(a.exports.clone());
    a.limits.set(&mut shared);
    // 0 keeps the random one that the state manager has drawn.
    shared.set_server_id(a.server_id);
    let agent_cell: Arc<OnceLock<Arc<churnfs_nfs::cluster::ClusterAgent>>> =
        Arc::new(OnceLock::new());
    let cell = Arc::clone(&agent_cell);
    let id = node.clone();
    let accept = a.accept_loss.clone();
    let log = Arc::clone(&local);
    let (stop, code) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicI32::new(0)),
    );
    // To end with `exit` by a normal stop, if there are other volumes: what they
    // have not stored yet must not be lost. False: none is open.
    let stops = {
        let (stop, code, slots) = (stop.clone(), code.clone(), shared.slots.clone());
        move |exit| {
            // None comes any more either.
            if slots.is_empty() && slots.stop().is_empty() {
                return false;
            }
            code.fetch_max(exit, SeqCst);
            stop.store(true, SeqCst);
            true
        }
    };
    let events = move |ev| {
        use churnfs_nfs::cluster::AgentEvent;
        match ev {
            AgentEvent::Acquired { volume, name, why } => {
                eprintln!("serving volume {volume} at /{name} ({why})")
            }
            AgentEvent::Note(m) => eprintln!("{m}"),
            AgentEvent::Released { volume, to } => {
                eprintln!("handed volume {volume} off to '{to}'; exiting");
                if stops(0) {
                    return;
                }
                let (cell, log) = (Arc::clone(&cell), Arc::clone(&log));
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_millis(200));
                    // As after a signal: a volume that is not open yet may have its
                    // last changes in the log alone. Then the session stays.
                    log.ends();
                    if let Some(agent) = cell.get() {
                        last_beat(agent.lease());
                    }
                    std::process::exit(0);
                });
            }
            AgentEvent::Fenced { volume } => {
                eprintln!("fenced: another node took volume {volume} over; exiting");
                if !stops(3) {
                    std::process::exit(3);
                }
            }
            AgentEvent::Replaced => {
                eprintln!("another process ended the session of node {id}; exiting");
                std::process::exit(3);
            }
        }
    };
    use churnfs_nfs::cluster::ClusterAgent;
    let notify = Arc::clone(&local);
    let agent = ClusterAgent::with_log(cfg, log_dir, notify, accept, &mut shared, events)
        .unwrap_or_else(|e| {
            eprintln!("error: join cluster {} as '{node}': {e}", a.uri);
            std::process::exit(1);
        });
    let _ = agent_cell.set(Arc::clone(&agent));
    begin_replies(&local, agent.lease().log(), &a.log, &node);
    eprintln!(
        "cluster {} node '{node}': serving the namespace on {}",
        a.uri, a.addr
    );
    shared.set_txg_interval_ms(a.txg_interval_ms);
    shared.admin_token = a.admin_token.clone();
    if let Some(m) = admin_addr(a.admin_addr.as_deref(), &a.addr) {
        let ours = m.clone();
        shared.admin_at = Some(Arc::new(move |host: &str| admin_of(host, &ours)));
        spawn_admin(m, shared.clone());
    }
    agent.spawn();
    let served = std::net::TcpListener::bind(&a.addr)
        .map_err(server::ServerError::from)
        .and_then(|listener| server::serve_concurrent_until(listener, shared, stop));
    if let Err(e) = served {
        // What the bucket did not get is at least in the log.
        local.close(CLOSE_LIMIT);
        eprintln!("server error: {e:?}");
        std::process::exit(1);
    }
    local.ends();
    last_beat(agent.lease());
    std::process::exit(code.load(SeqCst));
}

#[cfg(test)]
mod tests {
    use super::{admin_addr, default_node, is_ipv6, node_name, parse_exports, parse_limits};
    use super::{log_dir, parse_log, wrong_durability, Durability};
    use super::{Options, LAST_WINS, REPEATED, SWITCHES, USAGE, VALUED};

    fn options(args: &str) -> Options {
        let args: Vec<String> = args.split(' ').map(String::from).collect();
        Options::parse(&args, VALUED, SWITCHES, REPEATED, LAST_WINS)
    }

    #[test]
    fn the_usage_names_every_flag() {
        for flag in VALUED {
            assert!(USAGE.contains(&format!("[{flag} ")), "{flag}");
        }
        for flag in SWITCHES {
            let with_value = USAGE.contains(&format!("[{flag}[="));
            assert!(USAGE.contains(&format!("[{flag}]")) || with_value, "{flag}");
        }
        for flag in super::CLUSTER_FLAGS.iter().chain(super::LOG_FLAGS) {
            assert!(VALUED.contains(flag) || SWITCHES.contains(flag), "{flag}");
        }
        let brackets = USAGE.matches("[--").count();
        assert_eq!(brackets, VALUED.len() + SWITCHES.len());
    }

    #[test]
    fn durability_is_local_unless_given() {
        let log = |args: &str| {
            let mut opts = options(args);
            let log = parse_log(&mut opts);
            assert!(opts.errors.is_empty(), "{args}: {:?}", opts.errors);
            let (o, dir) = (log.options, log.dir);
            (log.level, dir, o.size >> 20, o.may_vanish)
        };
        assert_eq!(log("s3://b/v"), (Durability::Local, None, 8192, false));
        let all = "--durability s3 --log-dir none --log-dir /a --log-size 1G --log-dir-may-vanish";
        let want = (Durability::S3, Some("/a".to_string()), 1024, true);
        assert_eq!(log(all), want);
        for args in ["--durability S3", "--log-size 255M", "--log-size 8GB"] {
            let mut opts = options(args);
            parse_log(&mut opts);
            assert_eq!(opts.errors.len(), 1, "{args}");
        }
    }

    #[test]
    fn the_log_has_a_directory_of_its_own() {
        let dir = |given, node| log_dir(given, node).map(|d| d.display().to_string());
        assert_eq!(dir(None, "n1").unwrap(), "/var/lib/churnfs/n1");
        assert_eq!(dir(Some("/a"), "n1").unwrap(), "/a");
        assert!(dir(Some("none"), "n1").unwrap_err().1);
        for node in ["../x", "a/b", ""] {
            assert!(!dir(None, node).unwrap_err().1, "{node}");
        }
    }

    #[test]
    fn only_the_owner_of_a_volume_in_a_bucket_has_a_log() {
        let wrong = |args: &str, bucket, read_only| {
            let wrong = wrong_durability(&options(args), bucket, read_only);
            let flag = |w: &String| w.split(':').next().unwrap().to_string();
            wrong.iter().map(flag).collect::<Vec<_>>().join(" ")
        };
        let all = "--durability s3 --log-dir /a --log-size 1G --log-dir-may-vanish";
        let flags = "--durability --log-dir --log-size --log-dir-may-vanish";
        assert_eq!(wrong(all, true, false), "");
        assert_eq!(wrong(all, true, true), flags);
        assert_eq!(wrong(all, false, false), flags);
        // The server image begins with it, whatever it serves.
        for (bucket, read_only) in [(true, true), (true, false), (false, false), (false, true)] {
            assert_eq!(wrong("--log-dir none", bucket, read_only), "");
        }
        assert_eq!(
            wrong("--log-dir none --log-dir /a", false, false),
            "--log-dir"
        );
        assert_eq!(wrong("--metadata-sync off", false, false), "");
        assert_eq!(wrong("--metadata-sync off", true, false), "--metadata-sync");
    }

    /// Also on a host without a name.
    #[test]
    fn default_node_id_is_a_valid_id() {
        churnfs_object::keys::validate_id("node id", &default_node()).unwrap();
        let name = |file: Option<&str>, env: Option<&str>| {
            node_name(file.map(str::to_string), env.map(str::to_string))
        };
        assert_eq!(name(Some("a\n"), Some("b")), "a");
        assert_eq!(name(None, Some(" b\n")), "b");
        assert_eq!(name(Some("\n"), Some("b")), "b");
        assert_eq!(name(Some(""), Some("")), "churnfs");
        assert_eq!(name(None, None), "churnfs");
    }

    #[test]
    fn ipv6_is_found_in_every_form_of_an_address() {
        for (addr, want) in [
            ("[::]:2049", true),
            (":::2049", true),
            ("0.0.0.0:2049", false),
            ("192.0.2.1:2049", false),
            ("nonsense", false),
        ] {
            assert_eq!(is_ipv6(addr), want, "{addr}");
        }
    }

    #[test]
    fn admin_addr_is_loopback_unless_given() {
        let explicit = Some("0.0.0.0:9000");
        assert_eq!(
            admin_addr(explicit, "127.0.0.1:2049").as_deref(),
            Some("0.0.0.0:9000")
        );
        for nfs in ["0.0.0.0:2049", "[::]:2049", "192.0.2.1:2049"] {
            assert_eq!(admin_addr(None, nfs).as_deref(), Some("127.0.0.1:3049"));
        }
        assert_eq!(admin_addr(None, "0.0.0.0:65000"), None);
        for ours in ["0.0.0.0:3049", "[::]:3049"] {
            assert_eq!(super::admin_of("192.0.2.1", ours), "192.0.2.1:3049");
            assert_eq!(super::admin_of("2001:db8::1", ours), "[2001:db8::1]:3049");
        }
    }

    #[test]
    fn limits_are_shown_as_given() {
        let parse = |args: &str| {
            let mut opts = options(args);
            let limits = parse_limits(&mut opts).to_string();
            assert!(opts.errors.is_empty(), "{:?}", opts.errors);
            limits
        };
        assert_eq!(
            parse("img"),
            "limits: client-ops/s off, client-MiB/s off, file-MiB/s off, \
             writers per file off, connections 20000"
        );
        assert_eq!(
            parse(
                "--client-ops-per-sec 500 --client-mib-per-sec 0.5 img \
                 --file-mib-per-sec 20 --file-max-writers 3 --max-connections 0"
            ),
            "limits: client-ops/s 500, client-MiB/s 0.5, file-MiB/s 20, \
             writers per file 3, connections off"
        );
    }

    #[test]
    fn connections_fit_into_the_open_files() {
        let fit = |wanted: usize, files: u64| {
            let mut l = parse_limits(&mut options(&format!("--max-connections {wanted}")));
            let warnings = l.fit(Some(files), None);
            if let [w] = &warnings[..] {
                let begin = format!(
                    "warning: at most {} connections instead of {wanted}: this process may open \
                     only {files} files, and it has raised its limit as far as it may",
                    l.max_connections
                );
                assert!(w.starts_with(&begin), "{w}");
            }
            (l.max_connections, !warnings.is_empty())
        };
        assert_eq!(fit(20_000, 1 << 20), (20_000, false));
        assert_eq!(fit(20_000, 20_256), (20_000, false));
        assert_eq!(fit(20_000, 20_255), (19_999, true));
        assert_eq!(fit(20_000, 1024), (768, true));
        assert_eq!(fit(20_000, 256), (128, true));
        assert_eq!(fit(100, 1024), (100, false));
        // No limit was asked for: what there is room for.
        assert_eq!(fit(0, 1024), (768, false));
        // 0 would mean no limit.
        assert_eq!(fit(20_000, 0), (1, true));
    }

    #[test]
    fn connections_fit_into_the_memory_maps() {
        let fit = |wanted: usize, files: Option<u64>, maps: u64| {
            let mut l = parse_limits(&mut options(&format!("--max-connections {wanted}")));
            let warnings = l.fit(files, Some(maps));
            for w in &warnings {
                assert!(w.contains(&format!("instead of {wanted}: ")), "{w}");
            }
            let about_maps = |w: &String| w.contains("sysctl vm.max_map_count");
            let maps = warnings.last().is_some_and(about_maps);
            (l.max_connections, warnings.len(), maps)
        };
        // The default of Linux, and what the README names.
        assert_eq!(fit(20_000, None, 65_530), (15_358, 1, true));
        assert_eq!(fit(20_000, Some(1 << 20), 262_144), (20_000, 0, false));
        assert_eq!(fit(20_000, None, 84_096), (20_000, 0, false));
        assert_eq!(fit(20_000, None, 84_095), (19_999, 1, true));
        // The lower limit counts, and both are named.
        assert_eq!(fit(20_000, Some(1024), 65_530), (768, 2, true));
        assert_eq!(fit(20_000, Some(16_256), 65_530), (15_358, 2, true));
        assert_eq!(fit(10_000, None, 65_530), (10_000, 0, false));
        assert_eq!(fit(0, None, 65_530), (15_358, 0, false));
        assert_eq!(fit(20_000, None, 0), (1, 1, true));
        assert_eq!(
            churnfs_nfs::server::memory_maps().is_some(),
            cfg!(target_os = "linux")
        );
    }

    #[test]
    fn exports_keep_their_order_and_never_skip_a_bad_rule() {
        let parse = |args: &str| {
            parse_exports(&options(args))
                .map(|r| r.iter().map(|r| r.to_string()).collect::<Vec<_>>())
        };
        assert_eq!(parse("img"), Ok(vec![]));
        assert_eq!(
            parse("--export 10.0.0.5/32 img --export 10.0.0.0/24:ro,root_squash"),
            Ok(vec![
                "10.0.0.5/32:rw,no_root_squash".into(),
                "10.0.0.0/24:ro,root_squash".into()
            ])
        );
        assert!(parse("--export 10.0.0.0/24 --export 10.0.0.5 img").is_err());
    }
}
