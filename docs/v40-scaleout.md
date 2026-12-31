# Scale-out with NFSv4.0 only (no pNFS)

Date: 2026-10-02, last checked against the code on 2026-12-31.

This document is about **image files**. Volumes on object storage scale out
with `churnfs-server --cluster`, which does the referrals, the placement and the
takeover by itself: see [architecture.md](architecture.md) and the
[README](../README.md#cluster-namespace). Use that for anything new.

You don't need v4.1/pNFS to scale out. NFSv4.0 has three mechanisms
that compose into a full scale-out story. All three are implemented.

## 1. Read replicas (DONE)

`churnfs-replicate send/receive` copies block-level diffs to a replica.
The replica serves with `--read-only`. `churnfs-replicate drive` repeats `send`
at an interval. `send` opens the image itself, so the primary must be stopped
while it runs. Read about the known faults in
[v40-state-partitioning.md](v40-state-partitioning.md#43-state-change-log-the-failover-story)
before you rely on a replica.

- Scales **reads** linearly: N replicas = N× read throughput.
- Replication is async (eventual consistency). Fine for read-heavy
  workloads, caches, static assets.
- Crash-safe as of the superblock-last ordering fix.

**Use when:** Read-heavy, tolerance for replication lag.

## 2. Subtree sharding (DONE, manual)

`churnfs-shard` does static longest-prefix routing: `/shard0/...` goes
to server A, `/shard1/...` to server B. Each shard is an independent
churnfs image.

- Scales **writes** and **capacity**: each shard is independent.
- Today it's manual: the client mounts each shard separately
  (`mount serverA:/shard0 /mnt/a`, etc.).
- Cross-shard rename = EXDEV (expected, like separate filesystems).

**Use when:** You can partition the namespace by top-level directory
and don't mind multiple mounts.

## 3. Referrals: transparent sharding (DONE)

Transparent sharding via RFC 7530 §6.4 `fs_locations` (FATTR4_FS_LOCATIONS).

### How it works

1. The **referral server** holds a directory (e.g., `/data`) that is
   actually owned by another server.
2. When the client does LOOKUP(`/data`), the referral server returns
   `NFS4ERR_MOVED`. The client then asks for the attribute `fs_locations`,
   which lists the real servers (`shard2.example.com:/`).
3. The client **transparently** connects to the new server and
   goes on there. The application never sees this.

It's like an HTTP 302 redirect, but for NFS. The client handles it.

### What was implemented

- **FATTR4_FS_LOCATIONS** (attr 24): `fs_location4` list — hostname
  and path for each shard. A port other than 2049 is added to the hostname
  as `host:port`; whether kernel clients accept that is not tested, so let the
  shards listen on 2049. (`crates/churnfs-nfs/src/nfs4.rs`)
- **NFS4ERR_MOVED** (error 10019): Returned from LOOKUP when the
  directory is a referral. (`crates/churnfs-nfs/src/server/ops_names.rs`)
- **Referral config**: `crates/churnfs-nfs/src/referrals.rs`. Text file
  format: `<inode> <server>[:port] <path>` per line.
- **Server flag**: `churnfs-server --referrals <file>`.
- **Tests**: `p24_referrals` (MOVED + fs_locations encoding) and `p66_cluster`
  (a referral server and its shards), both with our own client. The Linux kernel
  client follows referrals in the e2e suite, but there in cluster mode.

### Architecture with referrals

```
                    ┌─────────────┐
                    │  Referral   │
                    │  Server     │  (holds namespace skeleton)
                    │  (v4.0)     │
                    └──────┬──────┘
                           │ LOOKUP /data → MOVED + fs_locations
              ┌────────────┼────────────┐
              ▼            ▼            ▼
        ┌─────────┐  ┌─────────┐  ┌─────────┐
        │ Shard 0 │  │ Shard 1 │  │ Shard 2 │
        │ own img │  │ own img │  │ own img │
        └─────────┘  └─────────┘  └─────────┘
```

The client mounts only the referral server. All shard navigation
is transparent.

### vs. pNFS

| | v4.0 Referrals | v4.1 pNFS |
|---|---|---|
| Granularity | Directory subtree | File byte-range |
| Client support | All v4.0 clients | Needs pNFS client |
| Implementation | fs_locations + MOVED | Layouts + DS + backchannel |
| Write scaling | Yes (per-shard) | Yes (striped) |
| Single-file bandwidth | No (one server) | Yes (parallel DS) |

Referrals don't stripe a single file across servers (that's what
pNFS layouts do). But for most workloads — home dirs, project dirs,
per-user shards — directory-granularity sharding is sufficient.

## Recommendation

**Use referrals (mechanism 3)** if the data has to stay on image files. They
give you transparent scale-out with **zero client changes** and
**no v4.1**. The pNFS work stays experimental.

Combined with read replicas, you get:
- **Read scale**: Replicas per shard
- **Write scale**: Shards via referrals
- **Capacity scale**: Shards are independent images

That's a complete scale-out story on v4.0 alone.

## Deployment guide

### Single shard with read replicas

```bash
# 1. On the primary host: create the image
churnfs-mkfs --size 1G /data/primary.img

# 2. On the replica host: create an image of the same size, then wait for a transfer
churnfs-mkfs --size 1G /data/replica.img
churnfs-replicate receive /data/replica.img 0.0.0.0:2050

# 3. On the primary host, while no server runs on the image
churnfs-replicate send /data/primary.img replica-host:2050

# 4. Start the servers
churnfs-server /data/primary.img 0.0.0.0:2049               # primary host
churnfs-server --read-only /data/replica.img 0.0.0.0:2049   # replica host
```

To bring the replica up to date, stop both servers and repeat steps 2 (only
`receive`), 3 and 4. `receive` takes one transfer and exits, so it has to be
started again before each `send`, and before each round of `drive`. While the
primary server runs, `send` and `drive` fail, because the image is locked.

### Sharded namespace with referrals

```bash
# Shard servers (each independent)
churnfs-mkfs /data/shard0.img && churnfs-server /data/shard0.img 10.0.0.10:2049 &
churnfs-mkfs /data/shard1.img && churnfs-server /data/shard1.img 10.0.0.11:2049 &

# Referral server (namespace skeleton)
churnfs-mkfs /data/referral.img
churnfs-server /data/referral.img 10.0.0.1:2049 &
# Create the shard mountpoints, get their inodes:
#   mkdir /mnt/shard0; mkdir /mnt/shard1  (over NFS)
#   stat -c %i /mnt/shard0 /mnt/shard1

# referrals.conf (the path is the one on the shard server):
# <shard0-ino> 10.0.0.10 /
# <shard1-ino> 10.0.0.11 /

# Restart referral server with config:
churnfs-server --referrals referrals.conf /data/referral.img 10.0.0.1:2049
```

Client mounts only `10.0.0.1:/`. LOOKUP on `/shard0` returns MOVED;
the client follows to `10.0.0.10:/` transparently.

### Combined: sharded + replicated

Each shard gets its own replicas. One inode can have several lines in
`referrals.conf`; all of them go into `fs_locations`, and the client
picks one. List replicas only for data that nobody writes: a client that is sent
to a replica cannot write, and reads older data.

```
Referral server → Shard 0 → Replica 0a, 0b
                → Shard 1 → Replica 1a, 1b
```

## Tooling

- `churnfs-shard`: Static sharding CLI (route, list, init, check).
- `churnfs-replicate`: Block-level replication (send/receive/drive).
- `churnfs-server --referrals`: Referral server mode.
- `churnfs-cluster init --shards N --replicas M --base-dir DIR [--ports BASE]`:
  Makes the images and `referrals.conf` for a setup on one host and prints the
  commands that start the servers. It has nothing to do with
  `churnfs-server --cluster`.
