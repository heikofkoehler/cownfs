# cownfs

A from-scratch userspace copy-on-write filesystem in the spirit of ZFS and Btrfs,
written in Rust and exported directly over NFSv4.0. One self-contained server
binary, mountable from any operating system with a standard NFS client — no
kernel modules, no FUSE, no NFS-Ganesha.

**Status: working prototype, not production.**

---

## Architecture

```mermaid
flowchart TD
    Clients["NFS clients<br/>Linux and macOS kernel clients"]
    NFS["cownfs-nfs<br/>RPC/XDR, NFSv4.0 COMPOUND, opens, locks, leases, referrals"]
    Engine["cownfs-core<br/>transactions, CoW B-trees, snapshots, allocator, checksums"]
    File[("File backend<br/>image file or raw block device<br/>superblock commit")]
    Object[("Object backend<br/>S3-compatible bucket<br/>2 MiB segments + manifest log")]

    Clients -->|"TCP :2049"| NFS
    NFS --> Engine
    Engine -->|"image path"| File
    Engine -->|"s3:// URI"| Object
```

- **Engine (`cownfs-core`)**: every write allocates new 4 KiB blocks and copies
  the tree path up to the root. There is no journal. CRC32C checksums are
  stored in parent pointers and verified on every read. A snapshot is a copy
  of the tree roots.
- **Server (`cownfs-nfs`)**: hand-written ONC RPC/XDR and NFSv4.0, including
  client ids, open owners, byte-range locks and leases. Referrals
  (`NFS4ERR_MOVED` + `fs_locations`) shard a namespace across servers.
  Prometheus metrics and `/healthz` are served on 127.0.0.1, on the NFS
  port + 1000 (`--admin-addr` changes it).
- **Storage**: the trees are the same on both backends. What differs is where
  blocks go, how space is allocated, and what makes a commit durable.

---

## Storage backends

`cownfs-mkfs`, `cownfs-server` and `cownfs-fsck` take either an image path or
an `s3://bucket/[root/]volume` URI.

| | File | Object |
|---|---|---|
| Backing store | Image file or raw block device | S3-compatible bucket |
| Blocks | Written in place at block × 4 KiB | Packed into write-once segments of up to 512 blocks (2 MiB) |
| Allocator | Bitmap; freed blocks are reused | Append-only block numbers; per-segment live counts |
| Commit point | Superblock written to the alternate of two slots | Manifest `gen+1` created with a conditional PUT |
| Durability | `fsync` before the superblock write | Segment uploads acknowledged before the manifest |
| Single writer | `<image>.lock` + leader lease | The manifest log: losing a create fences the writer |
| Space reclamation | Deferred free back to the bitmap | Dead segments deleted by GC |
| Capacity | Image size | Logical size set at mkfs |
| Tools | mkfs, fsck, backup, replicate, snapshot | mkfs, fsck |

### File backend

The filesystem lives in one image file or on a raw block device.

- **Commit**: data and tree blocks are written, synced, then the superblock
  slot is written and synced. A crash at any point leaves the previous
  generation intact.
- **Exclusive open**: a non-blocking `flock` on `<image>.lock` stops a second
  writer on the same host. `fsck` and `mkfs` respect it.
- **Leader lease**: with `--node-id` and `--lease-ttl`, a lease block on the
  image fences a stale primary when the image is on shared storage.
- **Replicas**: `--read-only` servers serve the same image and pick up new
  generations; `cownfs-replicate` copies snapshot diffs to another image.

```sh
cownfs-mkfs --size 1G /tmp/cow.img
cownfs-server /tmp/cow.img 127.0.0.1:2049
```

### Object backend

A volume is a set of objects under one prefix. Everything that holds
filesystem state is write-once.

```text
<root>/vol/<volume>/manifest/<generation>     one per commit
<root>/vol/<volume>/seg/<epoch>/<segment>     up to 512 blocks of 4 KiB
<root>/vol/<volume>/pins/<node>               lowest generation a reader uses
<root>/cluster/nodes/<node>                   heartbeat
```

Only pins and heartbeats are overwritten; they hold no filesystem state.

- **Segments**: block `n` lives in segment `n / 512`. Writes are buffered in
  memory; a commit seals the open segments and uploads them, 16 at a time.
  Reads fetch whole segments into an LRU cache (256 segments by default).
- **Commit**: after the segments are uploaded, the server creates the next
  manifest with `If-None-Match: *`. The manifest holds the tree roots, the
  allocator state and the GC lists, so it is the whole commit.
- **Ownership and fencing**: opening a volume for writing commits a manifest
  with a new epoch. If another server created the generation first, the
  writer is fenced: every later operation fails and `cownfs-server` exits
  with status 3. A restart is a takeover by the same node.
- **Standby and takeover**: each node writes a heartbeat every 2 s. The
  owner serves only within `T` (10 s) of its last successful liveness check
  and answers `NFS4ERR_DELAY` otherwise. A second server on the same volume
  waits as a standby until the owner's heartbeat has been still for
  `T` + 5 s, then takes over. `--force-takeover` skips the wait.
- **Planned move**: `POST /handoff?to=<node>` on the admin port names a
  successor in the next manifest; that node takes over without waiting and
  the old owner exits 0. From another machine this needs a token, as shown
  under "Cluster namespace".
- **Read replicas**: `--read-only` on an `s3://` volume follows the owner's
  commits about once a second. A replica pins the generation it reads, and
  GC keeps every segment and manifest a live pin needs.
- **Garbage collection**: a segment with no live blocks is recorded in the
  manifest, then deleted after two more generations and a delay (60 s by
  default). The deletion list survives a change of owner. Segments left by a
  killed commit and old manifests are swept in the background.
- **Compaction**: a sealed segment with at most 25% of its blocks live is
  rewritten as a sparse copy. Block numbers do not change; the manifest's
  override table points at the copy and GC deletes the original.
- **Timestamps**: a high-water mark in the manifest keeps `mtime`, `ctime`
  and the NFS change attribute from going backwards across owners.

```sh
export AWS_ENDPOINT_URL=http://127.0.0.1:9000   # unset for AWS
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...

cownfs-mkfs --size 1T s3://my-bucket/prod/vol1
cownfs-server --node-id node1 s3://my-bucket/prod/vol1 0.0.0.0:2049
cownfs-server --node-id node2 s3://my-bucket/prod/vol1 0.0.0.0:2049   # standby
cownfs-server --read-only s3://my-bucket/prod/vol1 0.0.0.0:2050       # replica
cownfs-fsck s3://my-bucket/prod/vol1
```

### Cluster namespace

`--cluster` serves many object volumes as one namespace from a set of
nodes. Each volume is made with `cownfs-mkfs --junction NAME`, which puts it
at `/NAME` in the shared root.

- **Shared root**: every node serves the root. A volume the node does not
  own is a referral (`NFS4ERR_MOVED` with `fs_locations`), which the Linux
  client follows to the owner. While a volume has no owner, LOOKUP answers
  `NFS4ERR_DELAY`.
- **Placement**: one node at a time acts as controller, fenced
  through the controller log, and assigns each volume to a live node. Heartbeats list the volumes a node holds, so
  a whole-cluster restart in any order comes back.
- **Planned move**: `POST /move?volume=<v>&to=<node>` on any node's admin
  port, from the node itself or with a token. The old owner hands the volume
  and its NFS opens and locks to the new one, which serves without a grace
  period (about 2 s).
- **Logs in etcd**: with `COWNFS_ETCD=http://host:2379` the manifest,
  namespace and controller logs live in etcd under `COWNFS_ETCD_PREFIX`
  (default `cownfs`). `COWNFS_S3_CONDITIONAL=0` then writes segments
  without conditional PUTs, for stores that lack `If-None-Match`; it
  needs `COWNFS_ETCD`.
- **Split**: `cownfs-mkfs NEWVOL --split-from VOL --path DIR --junction NAME`
  copies `DIR` of a volume into a new volume at `/NAME`. It is a copy, so
  the two volumes share no segments.
- **Flags**: a cluster node refuses flags it does not support, such as
  `--snapshot-policy`, `--quota` and `--max-clients`, and exits with status 2.
  Give every node the same `--export` rules.

```sh
cownfs-mkfs --size 1T s3://my-bucket/ns/vol1 --junction a
cownfs-mkfs --size 1T s3://my-bucket/ns/vol2 --junction b
cownfs-server --cluster --node-id n1 s3://my-bucket/ns 0.0.0.0:2049
cownfs-server --cluster --node-id n2 s3://my-bucket/ns 0.0.0.0:2049
curl -X POST 'http://127.0.0.1:3049/move?volume=vol2&to=n2'   # on any node
cownfs-mkfs s3://my-bucket/ns/vol3 --split-from vol1 --path /proj --junction c
```

To move volumes from another machine, give the admin port a reachable
address and a token. The file holds the token alone; make it readable only
for the server's user (mode 0600). The server reads it at the start.

```sh
cownfs-server --cluster --node-id n1 --admin-addr 0.0.0.0:3049 \
    --admin-token-file /etc/cownfs/admin.token s3://my-bucket/ns 0.0.0.0:2049
curl -X POST -H "Authorization: Bearer $(cat /etc/cownfs/admin.token)" \
    'http://n1:3049/move?volume=vol2&to=n2'
```

Design and phases: [docs/shared-object-design.md](docs/shared-object-design.md),
[docs/shared-object-plan.md](docs/shared-object-plan.md).

The store must support conditional create, read-after-write listing and range
GET. `crates/cownfs-object/tests/conformance.rs` checks these; RustFS 1.0.7
passes.

Not implemented yet:

- **Several volumes per node**: with `--cluster` a node serves at most one
  volume, so run one node per volume plus a spare.
- **Failover without `--cluster`**: a standby has its own address, so clients
  must be pointed at the new owner after a takeover.
- **Other tools**: backup, replicate and offline snapshot management are
  file-only.

The design is in [docs/shared-object-design.md](docs/shared-object-design.md)
and the phase plan in [docs/shared-object-plan.md](docs/shared-object-plan.md).
The earlier prototype that stored one object per block
([docs/object-storage.md](docs/object-storage.md)) remains in the crate as
`S3ObjectDevice` for tests; no binary uses it.

---

## Quick start

Prerequisite: a Rust toolchain ([rustup.rs](https://rustup.rs)).

```sh
git clone https://github.com/heikofkoehler/cownfs.git
cd cownfs
cargo build --release

./target/release/cownfs-mkfs --size 1G /tmp/cow.img
./target/release/cownfs-server /tmp/cow.img 127.0.0.1:2049 &
```

Mount on Linux:

```sh
sudo mkdir -p /mnt/cow
sudo mount -t nfs -o vers=4.0,port=2049 127.0.0.1:/ /mnt/cow
```

Mount on macOS (use `vers=4` if `vers=4.0` is rejected):

```sh
sudo mkdir -p /Volumes/cow
sudo mount -t nfs -o vers=4.0,tcp,port=2049,resvport 127.0.0.1:/ /Volumes/cow
```

Check and maintain an image (server stopped):

```sh
./target/release/cownfs-fsck /tmp/cow.img             # verify consistency
./target/release/cownfs-fsck --reclaim /tmp/cow.img   # also reclaim leaked blocks
./target/release/cownfs-replicate /tmp/cow.img /tmp/replica.img
```

---

## Testing

```sh
cargo test --workspace
```

`p4_parallel_reads_scale` needs 16 cores and fails on smaller hosts by design.
The object backend's store tests skip when no S3-compatible store is reachable
at `COWNFS_MINIO_ENDPOINT`; set `COWNFS_MINIO_REQUIRED=1` to make them
mandatory. The etcd tests likewise skip without `COWNFS_ETCD_TEST`
(`http://host:2379`), and `COWNFS_ETCD_REQUIRED=1` makes them mandatory. CI
runs both against RustFS and etcd on every pull request.

### Compose e2e suite (real kernel NFS clients)

`e2e/` runs cownfs in a container and mounts it from privileged Linux
containers using the kernel NFSv4.0 client. This works on macOS too
(OrbStack / Docker Desktop), with no host mount privileges needed.

```sh
e2e/run.sh            # server on an image file + two kernel clients
e2e/run.sh --object   # also a server on a RustFS bucket, and the store tests
e2e/run.sh --cluster  # also three nodes on one volume: crash, partitions, move
e2e/run.sh --namespace         # also a cluster namespace of two volumes
e2e/run.sh --namespace --etcd  # the same with every log in etcd
e2e/run.sh --keep     # leave the stack up; server on localhost:22049
```

`--cluster-only` and `--namespace-only` skip the image-file steps.

It covers POSIX smoke tests (rename, links, truncate, 2000-entry readdir,
64 MiB read-back after remount), two concurrent writers with cross-client
verification, `fio` with crc32c verification, data surviving a server
restart, and an offline `cownfs-fsck` at the end.

With `--object` the same suites run against a server on a bucket, followed by
space reclamation (segments are deleted after a 96 MiB file is removed),
`kill -9` of the owner mid-write, and a takeover in which the old owner is
fenced and the new one serves all committed data. A read replica is checked
against a tree written on the owner.

`e2e/run.sh --cluster` runs three nodes on one volume: `kill -9` of the owner
under a write ledger (every acknowledged fsync survives), a paused owner, a
partition from the store, a partition from the clients only (no takeover) and
a planned move.

`e2e/run.sh --namespace` runs three nodes serving two volumes at `/a` and
`/b`: referrals followed by the kernel client, a planned move under a write
ledger with the NFS state handed over, a whole-cluster restart in reverse
order, and a split of `/a/proj` into a third volume at `/c`. With `--etcd`
the logs live in etcd and the bucket holds only segments.

For manual testing, `e2e/client-shell.sh [server]` opens a shell in a
kernel NFS client container with the server mounted.

Services, client modes and the step list are described in
[e2e/README.md](e2e/README.md).

Nightly CI also runs fuzzing, loom models, a kill-9 chaos test and the Compose
e2e profiles.

---

## Server options

```sh
# Primary with leader lease fencing
cownfs-server --node-id primary1 --lease-ttl 30 /data/cow.img 0.0.0.0:2049

# Who may connect: root on one admin host, squashed on the others, the rest is
# disconnected. The first match counts; without --export everyone may connect
cownfs-server --export 10.0.0.5/32:rw,no_root_squash \
    --export 10.0.0.0/24:rw,root_squash /data/cow.img 0.0.0.0:2049

# Object volume; a fenced server exits with status 3
cownfs-server --node-id node1 s3://my-bucket/prod/vol1 0.0.0.0:2049

# Standby timings (defaults) and the admin port for planned moves
cownfs-server --node-id node2 --heartbeat-ms 2000 --stale-ms 10000 \
    --stale-margin-ms 5000 --admin-addr 127.0.0.1:3049 s3://my-bucket/prod/vol1
curl -X POST 'http://127.0.0.1:3049/handoff?to=node2'   # on the owner

# Read-only replica
cownfs-server --read-only /data/replica.img 0.0.0.0:2050

# Referral server for sharding a namespace across servers
cownfs-server --referrals /etc/cownfs/referrals.conf /data/namespace.img 0.0.0.0:2049

# Scheduled snapshots: 24 hourly, 7 daily, 4 weekly; browse at .snapshots/
cownfs-server --snapshot-policy hourly:24,daily:7,weekly:4 /data/cow.img 0.0.0.0:2049

# Metrics and health: 127.0.0.1, NFS port + 1000. To read them from another
# machine, start the server with --admin-addr, e.g. 0.0.0.0:3049
curl http://127.0.0.1:3049/metrics
curl http://127.0.0.1:3049/healthz

# Exit status 4: a storage error in the middle of a change. Nothing of that
# change was committed; restart the server to reopen the last committed state.
# If the error names a corrupt block, or status 4 repeats, restarting does not
# help: clients resend the change and the server exits again. Keep the
# supervisor from restarting it, run cownfs-fsck and restore from a backup;
# until then, serve with --read-only

# Offline full backup
cownfs-backup create /data/cow.img /backups/cow.bak
```

---

## Known gaps

- **Authentication**: `AUTH_SYS` only; no Kerberos. `--export` limits clients
  by address, which is no proof of identity; without it every host may connect
  and its root is root. Traffic is cleartext; use WireGuard, IPsec or stunnel
  on untrusted networks. See
  [docs/security-decisions.md](docs/security-decisions.md#export-rules).
- **Permissions**: mode bits are checked for reads only. Any client that can
  connect can still change every file, and any client can claim to be root.
  Files that earlier versions created belong to root until you `chown` them;
  do that before users need them. See
  [docs/security-decisions.md](docs/security-decisions.md#permission-checks).
- **Features**: no ACLs or delegations. Quotas are per-UID accounting keyed by
  the client-asserted UID, not a security boundary.
- **Object backend**: NFS opens and locks survive a planned move in
  cluster mode but not a crash takeover. The `/move` and `/handoff` admin endpoints work
  on loopback, or with a token (`--admin-token-file`) that travels in clear
  text; keep the admin port on a private network.
- **Scale-out**: referrals are the supported path
  ([docs/v40-scaleout.md](docs/v40-scaleout.md)); pNFS and NFSv4.1 sessions
  are experimental.
- **Performance gate**: `commit_p99` rose about 25% with the bitmap CRCs; the
  baseline was updated to accept it on 2026-10-04
  ([docs/perf-baseline.txt](docs/perf-baseline.txt)).
- **Unverified at scale**: 8× parallel read scaling (needs 16 cores) and
  10M-inode mount time. The image-file engine passed a 2,000,000-operation
  soak on two machines (63.5 min on Linux, about 11 h on a Mac;
  [issue #3](https://github.com/heikofkoehler/cownfs/issues/3)). No long soak
  has run on object volumes or through mounted clients.

---

## Performance

Release build on a virtual disk, file backend
([docs/benchmark.md](docs/benchmark.md)):

- Sequential write: about 80 MiB/s
- File creation: about 24,000 files/s
- Snapshot create or delete: about 7 µs
- Commit: about 24 ms, so 4 KiB `FILE_SYNC` writes run at about 40 IOPS

---

## Repository layout

- [`crates/cownfs-core/`](crates/cownfs-core/) — block device trait and file
  backend, superblocks, bitmap, CoW B-tree, filesystem engine.
- [`crates/cownfs-object/`](crates/cownfs-object/) — object backend: bucket
  primitives, manifest log, segment device, volumes, GC, compaction, reader
  pins, replicas, heartbeats.
- [`crates/cownfs-nfs/`](crates/cownfs-nfs/) — RPC/XDR, NFSv4.0 server, and the
  binaries `cownfs-server`, `cownfs-backup`, `cownfs-replicate`,
  `cownfs-snapshot`, `cownfs-shard`, `cownfs-cluster`, `cownfs-ds`
  (experimental pNFS data server).
- [`crates/cownfs-mkfs/`](crates/cownfs-mkfs/), [`crates/cownfs-fsck/`](crates/cownfs-fsck/),
  [`crates/cownfs-bench/`](crates/cownfs-bench/) — formatter, checker and
  reclaimer, benchmarks.
- [`e2e/`](e2e/) — Compose suite with kernel NFS clients.
- [`docs/`](docs/) — design and operations notes. Start with
  [architecture-plan.md](docs/architecture-plan.md) (original image-file design
  and on-disk format),
  [shared-object-design.md](docs/shared-object-design.md),
  [garbage-collection.md](docs/garbage-collection.md),
  [snapshot-schedules.md](docs/snapshot-schedules.md) and
  [federation-readiness-plan.md](docs/federation-readiness-plan.md).

---

## License

[MIT](LICENSE)
