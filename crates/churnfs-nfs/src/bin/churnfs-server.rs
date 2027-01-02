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
//! of the volume, but not that one.
use std::env;

use churnfs_core::engine::Fs;
use churnfs_nfs::cli;
use churnfs_nfs::exports::ExportRule;
use churnfs_nfs::server;
use churnfs_nfs::throttle::{Throttle, ThrottleConfig};

/// The flags --cluster mode uses. Every other flag is refused there, so a
/// flag added later stays refused until it is wired into `run_cluster` and
/// listed here.
const CLUSTER_FLAGS: &[&str] = &[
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
    "--metadata-sync",
    "--admin-addr",
    "--admin-token-file",
    "--export",
    "--client-ops-per-sec",
    "--client-mib-per-sec",
    "--file-mib-per-sec",
    "--file-max-writers",
    "--max-connections",
    "--segment-cache-mib",
];

/// The flags of [`parse_limits`]. Each takes a value.
const LIMIT_FLAGS: &[&str] = &[
    "--client-ops-per-sec",
    "--client-mib-per-sec",
    "--file-mib-per-sec",
    "--file-max-writers",
    "--max-connections",
    "--segment-cache-mib",
];

const USAGE: &str = "usage: churnfs-server [--read-only] [--ds-addr <addr>] [--referrals <file>] [--node-id <id>] [--server-id <u32>] [--log-level <level>] [--lease-ttl <secs>] [--snapshot-policy <spec>] [--txg-interval-ms <ms>] [--metadata-sync on|off] [--grace-period-secs <s>] [--state-log-addr <addr>] [--tail-state <addr>] [--promote-on-primary-loss] [--max-clients <n>] [--overflow-addr <addr>] [--state-wal <path>] [--quota <uid>:<blocks>]... [--gc-delay-secs <s>] [--heartbeat-ms <ms>] [--stale-ms <ms>] [--stale-margin-ms <ms>] [--force-takeover] [--admin-addr <addr>] [--admin-token-file <path>] [--export <addr>/<len>[:ro|rw][,root_squash|no_root_squash]]... [--client-ops-per-sec <n>] [--client-mib-per-sec <n>] [--file-mib-per-sec <n>] [--file-max-writers <n>] [--max-connections <n>] [--segment-cache-mib <n>] [--cluster] <image|s3://bucket/[root/]volume|s3://bucket/root (--cluster)> [addr]
limits: 0 means none, the default except for --max-connections (20000). --client-ops-per-sec counts COMPOUNDs, not the operations in them; the MiB limits count written bytes; a client is an IP address
--metadata-sync off: answer changes of names and attributes before they are stored; a crash can take back those of the last moments (default on)
--segment-cache-mib: memory for cached segments of all object volumes together (default 512; 0 keeps none)";

fn main() {
    server::limit_heaps();
    let args: Vec<String> = env::args().collect();
    cli::help(&args[1..], USAGE);
    if args.len() < 2 {
        eprintln!("{USAGE}");
        std::process::exit(2);
    }
    let read_only = args.iter().any(|a| a == "--read-only");
    let ds_addr = args
        .iter()
        .position(|a| a == "--ds-addr")
        .and_then(|i| args.get(i + 1))
        .cloned();
    let referrals_file = args
        .iter()
        .position(|a| a == "--referrals")
        .and_then(|i| args.get(i + 1))
        .cloned();
    let node_id = args
        .iter()
        .position(|a| a == "--node-id")
        .and_then(|i| args.get(i + 1))
        .cloned();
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
    let server_id_arg = args
        .iter()
        .position(|a| a == "--server-id")
        .map(|i| args.get(i + 1).cloned().unwrap_or_default());
    let server_id: u32 = server_id_arg
        .as_deref()
        .map(|s| {
            s.parse().unwrap_or_else(|_| {
                eprintln!("error: --server-id needs a number from 0 to {}", u32::MAX);
                std::process::exit(2);
            })
        })
        .or_else(|| {
            node_id
                .as_ref()
                .map(|n| ((fnv1a_64(n) ^ (fnv1a_64(n) >> 32)) as u32).max(1))
        })
        .unwrap_or(0);
    let log_level_arg = args
        .iter()
        .position(|a| a == "--log-level")
        .and_then(|i| args.get(i + 1))
        .cloned();
    churnfs_nfs::log::set_level(log_level_arg.as_deref().unwrap_or("info"));
    let lease_ttl: u64 = args
        .iter()
        .position(|a| a == "--lease-ttl")
        .and_then(|i| args.get(i + 1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(30);
    let snapshot_policy = args
        .iter()
        .position(|a| a == "--snapshot-policy")
        .and_then(|i| args.get(i + 1))
        .cloned();
    let txg_interval_ms: u64 = args
        .iter()
        .position(|a| a == "--txg-interval-ms")
        .and_then(|i| args.get(i + 1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);
    let txg_interval_arg = args
        .iter()
        .position(|a| a == "--txg-interval-ms")
        .and_then(|i| args.get(i + 1))
        .cloned();
    // --metadata-sync on|off: whether changes of names and attributes are
    // durable before the reply. Nobody shall believe they are by a typo.
    let metadata_sync_arg = args
        .iter()
        .position(|a| a == "--metadata-sync")
        .map(|i| args.get(i + 1).cloned().unwrap_or_default());
    let metadata_sync = match metadata_sync_arg.as_deref() {
        None | Some("on") => true,
        Some("off") => false,
        Some(v) => {
            eprintln!("error: --metadata-sync: '{v}' is neither on nor off");
            std::process::exit(2);
        }
    };
    // Grace period after (re)start (RFC 7530 §8.4): reclaim accepted, new
    // state establishment gets NFS4ERR_GRACE. Default 90s (the NFS lease
    // duration). 0 disables it (reclaim impossible; clients re-establish
    // fresh) — only for single-writer dev/test setups.
    let grace_period_secs: u64 = args
        .iter()
        .position(|a| a == "--grace-period-secs")
        .and_then(|i| args.get(i + 1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(90);
    let grace_period_arg = args
        .iter()
        .position(|a| a == "--grace-period-secs")
        .and_then(|i| args.get(i + 1))
        .cloned();
    // --state-log-addr <addr>: serve the state mutation log for standby
    // tailing (§4.3 step 4). Primary side.
    let state_log_addr = args
        .iter()
        .position(|a| a == "--state-log-addr")
        .and_then(|i| args.get(i + 1))
        .cloned();
    // --tail-state <addr>: tail the primary's state log (standby side).
    let tail_state = args
        .iter()
        .position(|a| a == "--tail-state")
        .and_then(|i| args.get(i + 1))
        .cloned();
    // --promote-on-primary-loss: standby auto-promotes when the primary
    // is lost (tail connection breaks repeatedly).
    let promote_on_loss = args.iter().any(|a| a == "--promote-on-primary-loss");
    if promote_on_loss {
        eprintln!(
            "warning: --promote-on-primary-loss is experimental and can lose data: it may \
             promote while the primary is alive (docs/v40-state-partitioning.md, section 4.3)"
        );
    }
    // --max-clients <n>: admission control (§4.1 step 5). At the cap, new
    // SETCLIENTID gets NFS4ERR_DELAY. 0 (default) = unlimited.
    let max_clients_arg: Option<String> = args
        .iter()
        .position(|a| a == "--max-clients")
        .and_then(|i| args.get(i + 1))
        .cloned();
    let max_clients: usize = max_clients_arg
        .as_deref()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    // --overflow-addr <addr>: when at the client cap, redirect fresh mounts
    // (LOOKUP on root) to this server via NFS4ERR_MOVED.
    let overflow_addr: Option<String> = args
        .iter()
        .position(|a| a == "--overflow-addr")
        .and_then(|i| args.get(i + 1))
        .cloned();
    // --state-wal <path>: persistent state WAL (§4.4 step 6). Mutations are
    // fsynced to the WAL; on restart the WAL is replayed instead of
    // forcing clients through reclaim.
    let state_wal_path: Option<String> = args
        .iter()
        .position(|a| a == "--state-wal")
        .and_then(|i| args.get(i + 1))
        .cloned();
    // --quota uid:blocks (repeatable).
    let quota_args: Vec<String> = args
        .iter()
        .enumerate()
        .filter(|(_, a)| *a == "--quota")
        .filter_map(|(i, _)| args.get(i + 1).cloned())
        .collect();
    let quota_specs: Vec<(u32, u64)> = quota_args
        .iter()
        .filter_map(|s| {
            let (u, b) = s.split_once(':')?;
            Some((u.parse().ok()?, b.parse().ok()?))
        })
        .collect();
    // --gc-delay-secs <s>: object volumes only; GC delays (default 60s
    // for segments, 600s for manifests) and the time until changes move
    // to the pages of the segment table (default 30s). For tests.
    let gc_delay_arg = args
        .iter()
        .position(|a| a == "--gc-delay-secs")
        .and_then(|i| args.get(i + 1))
        .cloned();
    let gc_delay_secs: Option<u64> = gc_delay_arg.as_deref().and_then(|s| s.parse().ok());
    // Object volumes: heartbeat interval, stale-read bound T and the
    // takeover margin (defaults 2000 / 10000 / 5000 ms), and
    // --force-takeover to end the session of the current owner without
    // waiting (operators, fencing tests).
    let ms_arg = |name: &str| -> Option<String> {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let heartbeat_arg = ms_arg("--heartbeat-ms");
    let stale_arg = ms_arg("--stale-ms");
    let margin_arg = ms_arg("--stale-margin-ms");
    let liveness = {
        let mut p = churnfs_object::LivenessPolicy::default();
        let ms = |a: &Option<String>| {
            a.as_deref()
                .and_then(|s| s.parse().ok())
                .map(std::time::Duration::from_millis)
        };
        if let Some(d) = ms(&heartbeat_arg) {
            p.interval = d;
        }
        if let Some(d) = ms(&stale_arg) {
            p.stale_after = d;
        }
        if let Some(d) = ms(&margin_arg) {
            p.margin = d;
        }
        p
    };
    let force_takeover = args.iter().any(|a| a == "--force-takeover");
    // --admin-addr <addr>: metrics/health/admin HTTP (default: the NFS
    // port + 1000 on 127.0.0.1).
    let admin_arg = ms_arg("--admin-addr");
    // --admin-token-file <path>: every POST on the admin port needs the
    // bearer token in this file.
    let admin_token_file = ms_arg("--admin-token-file");
    // --export <rule> (repeatable, in order).
    let exports = parse_exports(&args).unwrap_or_else(|e| {
        eprintln!("error: --export: {e}");
        std::process::exit(2);
    });
    let mut limits = parse_limits(&args).unwrap_or_else(|e| {
        eprintln!("error: {e}");
        std::process::exit(2);
    });
    let positional: Vec<&String> = args[1..]
        .iter()
        .filter(|a| {
            *a != "--read-only"
                && *a != "--ds-addr"
                && *a != "--referrals"
                && *a != "--node-id"
                && *a != "--server-id"
                && *a != "--lease-ttl"
                && *a != "--log-level"
                && *a != "--snapshot-policy"
                && *a != "--txg-interval-ms"
                && *a != "--metadata-sync"
                && *a != "--grace-period-secs"
                && *a != "--state-log-addr"
                && *a != "--tail-state"
                && *a != "--promote-on-primary-loss"
                && *a != "--max-clients"
                && *a != "--overflow-addr"
                && *a != "--state-wal"
                && *a != "--quota"
                && *a != "--gc-delay-secs"
                && *a != "--heartbeat-ms"
                && *a != "--stale-ms"
                && *a != "--stale-margin-ms"
                && *a != "--force-takeover"
                && *a != "--admin-addr"
                && *a != "--admin-token-file"
                && *a != "--export"
                && *a != "--cluster"
                && !LIMIT_FLAGS.contains(&a.as_str())
        })
        .collect();
    // Remove the option values from positionals.
    let positional: Vec<&String> = positional
        .into_iter()
        .filter(|a| {
            Some(*a) != ds_addr.as_ref()
                && Some(*a) != referrals_file.as_ref()
                && Some(*a) != node_id.as_ref()
                && Some(*a) != log_level_arg.as_ref()
                && Some(*a)
                    != args
                        .iter()
                        .position(|a| a == "--lease-ttl")
                        .and_then(|i| args.get(i + 1))
                && Some(*a) != snapshot_policy.as_ref()
                && Some(*a) != txg_interval_arg.as_ref()
                && Some(*a) != metadata_sync_arg.as_ref()
                && Some(*a) != server_id_arg.as_ref()
                && Some(*a) != grace_period_arg.as_ref()
                && Some(*a) != state_log_addr.as_ref()
                && Some(*a) != tail_state.as_ref()
                && Some(*a) != max_clients_arg.as_ref()
                && Some(*a) != overflow_addr.as_ref()
                && Some(*a) != state_wal_path.as_ref()
                && Some(*a) != gc_delay_arg.as_ref()
                && Some(*a) != heartbeat_arg.as_ref()
                && Some(*a) != stale_arg.as_ref()
                && Some(*a) != margin_arg.as_ref()
                && Some(*a) != admin_arg.as_ref()
                && Some(*a) != admin_token_file.as_ref()
                && !quota_args.iter().any(|q| *a == q)
                && !export_args(&args).any(|e| Some(*a) == e)
                && !limit_args(&args).any(|(_, v)| Some(*a) == v)
        })
        .collect();
    let cluster = args.iter().any(|a| a == "--cluster");
    // An unknown flag must not be taken for the image path, and cluster
    // mode must not ignore a flag it does not use.
    let mut bad_flags: Vec<String> = positional
        .iter()
        .filter(|a| a.starts_with('-'))
        .map(|a| format!("unknown flag {a}"))
        .collect();
    if bad_flags.is_empty() && cluster {
        bad_flags = args[1..]
            .iter()
            .filter(|a| a.starts_with("--") && !CLUSTER_FLAGS.contains(&a.as_str()))
            .map(|a| format!("{a} is not supported with --cluster"))
            .collect();
    }
    // Other nodes send clients to the address the id resolves to.
    if bad_flags.is_empty() && cluster && node_id.is_none() {
        bad_flags.push("--cluster needs --node-id".into());
    }
    if bad_flags.is_empty() && positional.is_empty() {
        bad_flags.push("no image or volume given".into());
    }
    if !bad_flags.is_empty() {
        for e in &bad_flags {
            eprintln!("error: {e}");
        }
        eprintln!("churnfs-server --help lists the flags");
        std::process::exit(2);
    }
    let admin_token = args.iter().any(|a| a == "--admin-token-file").then(|| {
        read_admin_token(admin_token_file.as_deref()).unwrap_or_else(|e| {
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
        .cloned()
        .unwrap_or_else(|| "127.0.0.1:2049".into());
    check_listen_addr(&addr);
    for warning in limits.fit(server::raise_open_files(), server::memory_maps()) {
        eprintln!("{warning}");
    }
    eprintln!("{limits}");
    if cluster || churnfs_object::VolumeUri::is_volume_uri(positional[0]) {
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
            grace_period_secs,
            txg_interval_ms,
            metadata_sync,
            admin_addr: admin_arg,
            admin_token,
            exports,
            limits,
            // Only an explicit --server-id: see run_cluster.
            server_id: if server_id_arg.is_some() {
                server_id
            } else {
                0
            },
        });
    }
    // Before the volume is opened: a file of another version ends the server,
    // which would look like a crash to the next owner.
    let state_wal = state_wal_path.map(|path| {
        let (wal, existing) = churnfs_nfs::state_wal::StateWal::open(std::path::Path::new(&path))
            .unwrap_or_else(|e| state_wal_error(&path, &e));
        (path, wal, existing)
    });
    let image = std::path::Path::new(positional[0]);
    let volume_uri = if churnfs_object::VolumeUri::is_volume_uri(positional[0]) {
        Some(
            churnfs_object::VolumeUri::parse(positional[0]).unwrap_or_else(|e| {
                eprintln!("error: {e}");
                std::process::exit(2);
            }),
        )
    } else {
        None
    };
    // A read-only server takes no exclusive lock, so it can serve an image
    // that a primary or replication receiver holds open for writing.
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
        server::Shared::new_volume(fs, sink.clone())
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
        let watched = owned.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_millis(200));
            if let Some((sink, lease)) = &watched {
                if sink.handed_off() {
                    eprintln!("the volume was handed off; exiting");
                    // Let the reply to the handoff request go out first.
                    std::thread::sleep(std::time::Duration::from_millis(200));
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
    // Persistent state WAL (§4.4 step 6). If the WAL exists, replay it: its
    // IDs stay valid beside those this process issues. Otherwise write a
    // fresh header.
    if let Some((path, mut wal, existing)) = state_wal {
        let ready = match existing {
            Some(_) => wal.replay(&shared.state).map(|got| {
                eprintln!("state WAL replayed: {} records", got.records);
                if got.torn > 0 {
                    eprintln!("state WAL: {} bytes at its end were torn", got.torn);
                }
            }),
            None => wal
                .write_header(shared.state.server_id(), shared.state.boot_gen())
                .map(|()| eprintln!("state WAL initialized at {path}")),
        };
        ready.unwrap_or_else(|e| state_wal_error(&path, &e));
        shared.state.set_wal(wal);
    }
    // RFC 7530 §8.4: every (re)start enters the grace period so clients can
    // reclaim pre-restart state. 0 disables it (tests/development).
    if grace_period_secs == 0 {
        eprintln!("grace period disabled");
    } else {
        shared.enter_grace_period_for(std::time::Duration::from_secs(grace_period_secs));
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
        warn_metadata_sync(metadata_sync);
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
        eprintln!("server error: {e:?}");
        std::process::exit(1);
    }
    // Stopped serving and committed: takers need not wait for us.
    if let Some((_, lease)) = owned {
        last_beat(&lease);
    }
}

/// Tell other nodes that this one has stopped, so that they need not wait.
/// Only after a last commit that succeeded.
fn last_beat(lease: &churnfs_object::NodeLease) {
    match lease.stop() {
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
    if read_only {
        // A read replica: pins what it serves, follows the log.
        return match churnfs_object::open_replica(bucket, &uri.root, &uri.volume, &node) {
            Ok((fs, r)) => {
                eprintln!("replica '{node}' of {uri} at generation {}", r.generation());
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
    let lease = churnfs_object::uri::connect_with(uri, &liveness.limits())
        .and_then(|b| {
            check_store(b.as_ref(), uri, liveness);
            churnfs_object::NodeLease::start(b, &uri.root, &node, liveness.clone())
        })
        .unwrap_or_else(|e| {
            eprintln!("error: session of '{node}' in {uri}: {e}");
            std::process::exit(1);
        });
    let acquired = if force_takeover {
        churnfs_object::force_volume(&bucket, &uri.root, &uri.volume, &lease)
            .map(|(fs, sink)| (fs, sink, "forced"))
    } else {
        churnfs_object::acquire_volume(&bucket, &uri.root, &uri.volume, &lease, |m| {
            eprintln!("{m}")
        })
        .map(|(fs, sink, why)| (fs, sink, why.reason()))
    };
    match acquired {
        Ok((fs, sink, why)) => {
            let m = sink.last_manifest();
            eprintln!(
                "took over {uri} as '{node}' ({why}): generation {} epoch {}",
                m.generation, m.epoch
            );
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

/// The admin token in the file at `path` (None: the flag has no value).
/// Errors never show the token.
fn read_admin_token(path: Option<&str>) -> Result<String, String> {
    let path = path.ok_or("needs a path")?;
    let text = std::fs::read_to_string(path).map_err(|e| format!("cannot read {path}: {e}"))?;
    let token = text.trim();
    if token.is_empty() {
        return Err(format!("{path} holds no token"));
    }
    if !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(format!(
            "the token in {path} may hold only printable ASCII characters and no spaces"
        ));
    }
    Ok(token.to_string())
}

/// The value after each `--export`, in order (None: there is none).
fn export_args(args: &[String]) -> impl Iterator<Item = Option<&String>> {
    args.iter()
        .enumerate()
        .filter(|(_, a)| *a == "--export")
        .map(|(i, _)| args.get(i + 1))
}

/// The `--export` rules in order. A bad one is an error, never skipped: it
/// would let in the wrong clients.
fn parse_exports(args: &[String]) -> Result<Vec<ExportRule>, String> {
    export_args(args)
        .map(|a| ExportRule::parse(a.ok_or("needs a rule, e.g. 10.0.0.0/24:rw,root_squash")?))
        .collect()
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

const MIB: f64 = 1024.0 * 1024.0;

/// Each limit flag with the value after it, in order (None: there is none).
fn limit_args(args: &[String]) -> impl Iterator<Item = (&String, Option<&String>)> {
    args.iter()
        .enumerate()
        .filter(|(_, a)| LIMIT_FLAGS.contains(&a.as_str()))
        .map(|(i, a)| (a, args.get(i + 1)))
}

/// The limits on the command line. A bad value is an error: the server must
/// not start with another limit than the operator meant.
fn parse_limits(args: &[String]) -> Result<Limits, String> {
    fn rate(v: &str, unit: f64) -> Option<f64> {
        let n = v.parse::<f64>().ok()? * unit;
        (n.is_finite() && n >= 0.0).then_some(n)
    }
    let mut limits = Limits {
        throttle: ThrottleConfig::default(),
        max_connections: server::DEFAULT_MAX_CONNECTIONS,
        segment_cache: 512 << 20,
    };
    let t = &mut limits.throttle;
    for (flag, value) in limit_args(args) {
        let v = value.ok_or_else(|| format!("{flag} needs a number"))?;
        let done = match flag.as_str() {
            "--client-ops-per-sec" => rate(v, 1.0).map(|n| t.client_ops_per_sec = n),
            "--client-mib-per-sec" => rate(v, MIB).map(|n| t.client_bytes_per_sec = n),
            "--file-mib-per-sec" => rate(v, MIB).map(|n| t.file_bytes_per_sec = n),
            "--segment-cache-mib" => {
                let bytes = v.parse::<u64>().ok().and_then(|n| n.checked_mul(1 << 20));
                bytes.map(|n| limits.segment_cache = n)
            }
            "--file-max-writers" => v.parse().ok().map(|n| t.file_max_writers = n),
            _ => v.parse().ok().map(|n| limits.max_connections = n),
        };
        done.ok_or_else(|| format!("{flag}: '{v}' is not a number from 0 up"))?;
    }
    Ok(limits)
}

struct ClusterArgs {
    uri: String,
    addr: String,
    node: String,
    liveness: churnfs_object::LivenessPolicy,
    gc_delay_secs: Option<u64>,
    grace_period_secs: u64,
    txg_interval_ms: u64,
    metadata_sync: bool,
    admin_addr: Option<String>,
    admin_token: Option<String>,
    exports: Vec<ExportRule>,
    limits: Limits,
    server_id: u32,
}

fn warn_metadata_sync(on: bool) {
    if !on {
        eprintln!(
            "warning: --metadata-sync off: a crash can take back changes of names and attributes \
             that clients were told of"
        );
    }
}

/// Whether the server gets an IPv6 address if it listens on `addr`.
fn is_ipv6(addr: &str) -> bool {
    use std::net::ToSocketAddrs;
    let first = addr.to_socket_addrs().ok().and_then(|mut l| l.next());
    first.is_some_and(|a| a.is_ipv6())
}

/// Serve as a node of the cluster at `s3://bucket/root` (plan phase 4):
/// the namespace root, plus the volume the controller assigns to this
/// node. Exits 0 after handing its volume off (planned move) and 3 when
/// fenced; a supervisor restarts it as a fresh node.
fn run_cluster(a: &ClusterArgs) -> ! {
    use std::sync::{Arc, OnceLock};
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
    let mut shared = server::Shared::new(churnfs_nfs::cluster::placeholder_fs());
    exit_on_half_applied(&shared);
    shared.exports = Arc::new(a.exports.clone());
    a.limits.set(&mut shared);
    // 0 keeps the random one that the state manager has drawn.
    shared.set_server_id(a.server_id);
    let agent_cell: Arc<OnceLock<Arc<churnfs_nfs::cluster::ClusterAgent>>> =
        Arc::new(OnceLock::new());
    let cell = Arc::clone(&agent_cell);
    let id = node.clone();
    let agent = churnfs_nfs::cluster::ClusterAgent::new(cfg, &mut shared, move |ev| {
        use churnfs_nfs::cluster::AgentEvent;
        match ev {
            AgentEvent::Acquired { volume, name, why } => {
                eprintln!("serving volume {volume} at /{name} ({why})")
            }
            AgentEvent::Note(m) => eprintln!("{m}"),
            AgentEvent::Released { volume, to } => {
                eprintln!("handed volume {volume} off to '{to}'; exiting");
                let cell = Arc::clone(&cell);
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_millis(200));
                    if let Some(agent) = cell.get() {
                        let _ = agent.lease().stop();
                    }
                    std::process::exit(0);
                });
            }
            AgentEvent::Fenced { volume } => {
                eprintln!("fenced: another node took volume {volume} over; exiting");
                std::process::exit(3);
            }
            AgentEvent::Replaced => {
                eprintln!("another process ended the session of node {id}; exiting");
                std::process::exit(3);
            }
        }
    })
    .unwrap_or_else(|e| {
        eprintln!("error: join cluster {} as '{node}': {e}", a.uri);
        std::process::exit(1);
    });
    let _ = agent_cell.set(Arc::clone(&agent));
    eprintln!(
        "cluster {} node '{node}': serving the namespace on {}",
        a.uri, a.addr
    );
    shared.set_txg_interval_ms(a.txg_interval_ms);
    shared.set_metadata_sync(a.metadata_sync);
    warn_metadata_sync(a.metadata_sync);
    shared.admin_token = a.admin_token.clone();
    if let Some(m) = admin_addr(a.admin_addr.as_deref(), &a.addr) {
        spawn_admin(m, shared.clone());
    }
    agent.spawn();
    if let Err(e) = server::serve(&a.addr, shared) {
        eprintln!("server error: {e:?}");
        std::process::exit(1);
    }
    last_beat(agent.lease());
    std::process::exit(0);
}

#[cfg(test)]
mod tests {
    use super::{admin_addr, default_node, is_ipv6, node_name, parse_exports, parse_limits};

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
    }

    #[test]
    fn limits_are_shown_as_given() {
        let parse = |args: &str| {
            let args: Vec<String> = args.split(' ').map(String::from).collect();
            parse_limits(&args).map(|l| l.to_string())
        };
        assert_eq!(
            parse("churnfs-server img").unwrap(),
            "limits: client-ops/s off, client-MiB/s off, file-MiB/s off, \
             writers per file off, connections 20000"
        );
        assert_eq!(
            parse(
                "churnfs-server --client-ops-per-sec 500 --client-mib-per-sec 0.5 img \
                 --file-mib-per-sec 20 --file-max-writers 3 --max-connections 0"
            )
            .unwrap(),
            "limits: client-ops/s 500, client-MiB/s 0.5, file-MiB/s 20, \
             writers per file 3, connections off"
        );
    }

    #[test]
    fn connections_fit_into_the_open_files() {
        let fit = |wanted: usize, files: u64| {
            let args = ["x", "--max-connections", &wanted.to_string()].map(String::from);
            let mut l = parse_limits(&args).unwrap();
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
            let args = ["x", "--max-connections", &wanted.to_string()].map(String::from);
            let mut l = parse_limits(&args).unwrap();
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
            let args: Vec<String> = args.split(' ').map(String::from).collect();
            parse_exports(&args).map(|r| r.iter().map(|r| r.to_string()).collect::<Vec<_>>())
        };
        assert_eq!(parse("churnfs-server img"), Ok(vec![]));
        assert_eq!(
            parse("churnfs-server --export 10.0.0.5/32 img --export 10.0.0.0/24:ro,root_squash"),
            Ok(vec![
                "10.0.0.5/32:rw,no_root_squash".into(),
                "10.0.0.0/24:ro,root_squash".into()
            ])
        );
        for bad in [
            "churnfs-server img --export",
            "churnfs-server --export --read-only img",
            "churnfs-server --export 10.0.0.0/24 --export 10.0.0.5 img",
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }
}
