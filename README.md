<p align="center">
  <a href="https://heikofkoehler.github.io/churnfs/"><img src="site/churny.svg" width="200" height="200" alt="Churny, the ChurnFS mascot: a smiling butter churn"></a>
</p>

<h1 align="center">ChurnFS</h1>

<p align="center"><strong>Millions of volumes, one namespace.</strong></p>

ChurnFS is being built to hold millions of NFS volumes, and one day billions, in
a single directory tree, and to snapshot or branch any of them in under a
second. The data sits in an S3 bucket, and you mount it with the NFS client you
already have.

Give everything its own volume: one per user, per project, per build. Each is a
complete copy-on-write filesystem with its own snapshots, commits and owner, in
the spirit of ZFS and Btrfs. The server is one binary, written from scratch in
Rust and speaking NFSv4.0: no kernel module, no FUSE, no NFS-Ganesha. For a
single server, a volume can also live in a local image file.

**Status: working prototype, for test data only.** The large numbers are the
goal, not a measurement:

| | Goal | Today |
|---|---|---|
| Volumes | Millions, then billions, in one namespace | One volume per node |
| Namespace | Every volume reachable from any node | Works, with one level of names under the root |
| Snapshots | Under a second for any volume | They work, but creating one takes longer the more data the volume holds. Not available in a cluster yet |
| Branches | Under a second, sharing unchanged blocks | Not built. You can split a directory into a new volume, which copies its data |

[Website](https://heikofkoehler.github.io/churnfs/) ·
[Quick start](#quick-start) ·
[Architecture](docs/architecture.md) ·
[All documents](docs/README.md) ·
[Known gaps](#known-gaps)

---

## Architecture

**Today.** One server binary holds an NFSv4.0 server on top of a copy-on-write
engine. A volume lives in an image file or in an S3-compatible bucket. A cluster
of servers presents the volumes of one bucket as a single global namespace. Each
node owns at most one volume, and every node reads the list of all volumes, so
this does not reach millions.

**Next.** The design for that is accepted, but none of it works yet:

- **Volumes open on demand.** A node serves thousands of volumes and closes the
  ones nobody uses. A closed volume is only objects in the bucket and causes no
  requests.
- **The namespace is made of volumes.** A volume appears as a directory entry in
  another volume, at any depth, instead of in one table that every node reads.
- **One lease per node** replaces the ownership check per volume, and the node
  that is asked for a free volume opens it.
- **Snapshots take one commit**, whatever the size of the volume. **A branch** is
  a new volume that starts from a snapshot and shares its segments.

How the parts work together today, with diagrams:
[docs/architecture.md](docs/architecture.md). How a file is stored, in an image
and in a bucket: [docs/storage-layout.md](docs/storage-layout.md). The design for
millions of volumes:
[docs/volume-scale-design.md](docs/volume-scale-design.md). **The plan**, with all
milestones and waves and what is done: [docs/plan.md](docs/plan.md).

---

## Storage backends

`churnfs-mkfs`, `churnfs-server` and `churnfs-fsck` take either an image path or
an `s3://bucket/[root/]volume` URI.

| | File | Object |
|---|---|---|
| Backing store | Image file | S3-compatible bucket |
| Blocks | Written in place at block × 4 KiB | Packed into write-once segments of up to 512 blocks (2 MiB) |
| Allocator | Bitmap; freed blocks are reused | Append-only block numbers; per-segment live counts |
| Commit point | Superblock written to the alternate of two slots | Manifest `gen+1` created with a conditional PUT |
| Durability | `fsync` before the superblock write | Segment uploads acknowledged before the manifest |
| Single writer | `<image>.lock` + leader lease | The manifest log: losing a create fences the writer |
| Space reclamation | Deferred free back to the bitmap | Dead segments deleted by GC |
| Capacity | Image size | Logical size set at mkfs |
| Tools | mkfs, fsck, backup, replicate, snapshot, xattr | mkfs, fsck |

Which bytes are stored where is described in
[docs/storage-layout.md](docs/storage-layout.md).

### File backend

The filesystem lives in one image file. Raw block devices are not supported.

- **Commit**: data and tree blocks are written, synced, then the superblock
  slot is written and synced. A crash at any point leaves the previous
  generation intact.
- **Exclusive open**: a non-blocking `flock` on `<image>.lock` stops a second
  writer on the same host. `fsck` and `mkfs` respect it.
- **Leader lease**: with `--node-id` and `--lease-ttl`, a lease block on the
  image fences a stale primary when the image is on shared storage.
- **Replicas**: `--read-only` servers serve the same image and pick up new
  generations; `churnfs-replicate` copies what changed since its last transfer
  to another image. Automatic promotion of such a replica
  (`--promote-on-primary-loss`) is [experimental](docs/v40-state-partitioning.md)
  and can lose data.

```sh
churnfs-mkfs --size 1G /tmp/churn.img
churnfs-server /tmp/churn.img 127.0.0.1:2049
```

### Object backend

A volume is a set of objects under one prefix. Everything that holds
filesystem state is write-once.

```text
<root>/vol/<volume>/manifest/<generation>     one per commit
<root>/vol/<volume>/seg/<epoch>/<segment>     up to 512 blocks of 4 KiB
<root>/vol/<volume>/copy/<epoch>/<gen>-<segment>-<n>   compacted copy
<root>/vol/<volume>/pins/<node>               lowest generation a reader uses
<root>/vol/<volume>/state/<generation>        NFS opens and locks during a planned move
<root>/cluster/ns/<n>                         names of the volumes in the namespace
<root>/cluster/ctl/<n>                        which node serves which volume
<root>/cluster/nodes/<node>                   heartbeat
<root>/cluster/members                        live nodes
```

Only pins, heartbeats and the table of nodes are overwritten; they hold no
filesystem state.

- **Segments**: block `n` lives in segment `n / 512`. Writes are buffered in
  memory; a commit seals the open segments and uploads them, 16 at a time.
  Reads fetch whole segments into an LRU cache (256 segments by default).
- **Commit**: after the segments are uploaded, the server creates the next
  manifest with `If-None-Match: *`. The manifest holds the tree roots, the
  allocator state and the GC lists, so it is the whole commit.
- **Ownership and fencing**: opening a volume for writing commits a manifest
  with a new epoch. If another server created the generation first, the
  writer is fenced: every later operation fails and `churnfs-server` exits
  with status 3. The manifest names the owner's node ID and its process.
- **One process per node ID**: `--node-id` is the hostname by default. A second
  process with the ID of a running one, on the same bucket and root, exits with
  status 1. So give each server its own ID if several run on one host. After a
  crash the node's next process waits `T` + 5 s (see below) before it serves,
  because it cannot tell a dead process from a paused one. After a clean stop
  it does not wait, unless the stopped process ran for less than that.
- **Standby and takeover**: each node writes a heartbeat every 2 s. The
  owner serves only within `T` (10 s) of its last successful liveness check
  and answers `NFS4ERR_DELAY` otherwise. A second server on the same volume
  waits as a standby until the owner's heartbeat has been still for
  `T` + 5 s, then takes over. If it hears of the owner again during the
  takeover, it waits as long once more before it serves. A standby keeps
  waiting while the store fails. `--force-takeover` skips the wait for the
  owner of the volume, but not the wait for an earlier process with the same
  node ID: a node that crashed is not back sooner with it.
- **Planned move**: `POST /handoff?to=<node>` on the admin port names a
  successor in the next manifest; that node takes over without waiting and
  the old owner exits 0. From another machine this needs a token, as shown
  under "Cluster namespace".
- **Read replicas**: `--read-only` on an `s3://` volume follows the owner's
  commits about once a second. A replica pins the generation it reads, and
  GC keeps every segment and manifest a live pin needs.
- **Garbage collection**: a segment with no live blocks is recorded in the
  manifest, then deleted after two more generations and a delay (60 s by
  default). The deletion list survives a change of owner. Objects that a killed
  commit left are looked for twice, that delay and 30 minutes after the
  takeover, by whoever owns the volume then. Old manifests are trimmed in the background. An
  idle volume sends no requests for any of this.
- **Compaction**: a sealed segment with at most 25% of its blocks live is
  rewritten as a sparse copy, if that saves at least 256 KiB. Block numbers do not change; the manifest's
  override table points at the copy and GC deletes the original.
- **Timestamps**: a high-water mark in the manifest keeps `mtime` and `ctime`
  from going backwards across owners. The NFS change attribute comes from a
  counter in the manifest and never takes a value twice.

```sh
export AWS_ENDPOINT_URL=http://127.0.0.1:9000   # unset for AWS
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...

churnfs-mkfs --size 1T s3://my-bucket/prod/vol1
churnfs-server --node-id node1 s3://my-bucket/prod/vol1 0.0.0.0:2049
churnfs-server --node-id node2 s3://my-bucket/prod/vol1 0.0.0.0:2049   # standby
churnfs-server --read-only s3://my-bucket/prod/vol1 0.0.0.0:2050       # replica
churnfs-fsck s3://my-bucket/prod/vol1
churnfs-fsck --delete-orphans s3://my-bucket/prod/vol1  # also delete leftovers
```

The tools take the first credentials they find, and log which kind:

1. `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. For temporary keys also
   set `AWS_SESSION_TOKEN`. These are not refreshed: before they expire,
   restart the server with new ones.
2. A web identity: `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`.
3. A container role: `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, or
   `AWS_CONTAINER_CREDENTIALS_FULL_URI` with
   `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`.
4. The role of the EC2 instance, only with `CHURNFS_S3_INSTANCE_ROLE=1`.

The keys of a role are refreshed while the server runs, starting 5 minutes
before they expire. If the role service fails during these 5 minutes, requests
to the store fail too, although the old keys are still valid. A cluster node
may then lose its volume to another node.

### Cluster namespace

`--cluster` serves many object volumes as one namespace from a set of
nodes. Each volume is made with `churnfs-mkfs --junction NAME`, which puts it
at `/NAME` in the shared root.

- **Shared root**: every node serves the root. A volume the node does not
  own is a referral (`NFS4ERR_MOVED` with `fs_locations`), which the Linux
  client follows to the owner. While a volume has no owner, LOOKUP answers
  `NFS4ERR_DELAY`.
- **Placement**: one node at a time acts as controller, fenced
  through the controller log, and assigns each volume to a live node. Heartbeats list the volumes a node holds, so
  a whole-cluster restart in any order comes back. The requests of an idle node
  do not grow with the number of nodes or volumes; only the controller reads
  every heartbeat.
- **Planned move**: `POST /move?volume=<v>&to=<node>` on any node's admin
  port, from the node itself or with a token. The old owner hands the volume
  and its NFS opens and locks to the new one, which serves without a grace
  period (about 2 s).
- **Logs in etcd**: with `CHURNFS_ETCD=http://host:2379` the manifest,
  namespace and controller logs live in etcd under `CHURNFS_ETCD_PREFIX`
  (default `churnfs`). `CHURNFS_S3_CONDITIONAL=0` then writes segments
  without conditional PUTs, for stores that lack `If-None-Match` or `If-Match`;
  it needs `CHURNFS_ETCD`. Two processes with one node ID are then found less
  reliably, and a node that restarts waits longer, also after a clean stop.
- **Split**: `churnfs-mkfs NEWVOL --split-from VOL --path DIR --junction NAME`
  copies `DIR` of a volume into a new volume at `/NAME`. It is a copy, so
  the two volumes share no segments.
- **Node IDs**: `--node-id` is required, and must be a name. It has to resolve
  on every other node to an address that clients can reach, because the node
  that refers a client looks it up. A node whose own ID does not resolve on
  itself exits with status 1. If another process takes over its ID, a node exits
  with status 3.
- **Flags**: a cluster node refuses flags it does not support, such as
  `--snapshot-policy`, `--quota` and `--max-clients`, and exits with status 2.
  Give every node the same `--export` rules and limits.

```sh
churnfs-mkfs --size 1T s3://my-bucket/ns/vol1 --junction a
churnfs-mkfs --size 1T s3://my-bucket/ns/vol2 --junction b
# n1 and n2 are names that nodes and clients can resolve
churnfs-server --cluster --node-id n1 s3://my-bucket/ns 0.0.0.0:2049
churnfs-server --cluster --node-id n2 s3://my-bucket/ns 0.0.0.0:2049
curl -X POST 'http://127.0.0.1:3049/move?volume=vol2&to=n2'   # on any node
churnfs-mkfs s3://my-bucket/ns/vol3 --split-from vol1 --path /proj --junction c
```

To move volumes from another machine, give the admin port a reachable
address and a token. The file holds the token alone; make it readable only
for the server's user (mode 0600). The server reads it at the start.

```sh
churnfs-server --cluster --node-id n1 --admin-addr 0.0.0.0:3049 \
    --admin-token-file /etc/churnfs/admin.token s3://my-bucket/ns 0.0.0.0:2049
curl -X POST -H "Authorization: Bearer $(cat /etc/churnfs/admin.token)" \
    'http://n1:3049/move?volume=vol2&to=n2'
```

Design and phases: [docs/shared-object-design.md](docs/shared-object-design.md),
[docs/shared-object-plan.md](docs/shared-object-plan.md).

The store must support conditional create and replace, read-after-write listing
and range GET. `crates/churnfs-object/tests/conformance.rs` checks these, and
also HEAD, conditional GET and batch delete. RustFS 1.0.7 passes.

Not implemented yet:

- **Several volumes per node**: with `--cluster` a node serves at most one
  volume, so run one node per volume plus a spare.
- **Failover without `--cluster`**: a standby has its own address, so clients
  must be pointed at the new owner after a takeover.
- **Other tools**: backup, replicate, offline snapshot management and
  `churnfs-xattr` work on image files only.

The design is in [docs/shared-object-design.md](docs/shared-object-design.md)
and the phase plan in [docs/shared-object-plan.md](docs/shared-object-plan.md).
The earlier prototype that stored one object per block
([docs/object-storage.md](docs/object-storage.md)) remains in the crate as
`S3ObjectDevice` for tests; no binary uses it.

---

## Quick start

Prerequisite: a Rust toolchain ([rustup.rs](https://rustup.rs)).

```sh
git clone https://github.com/heikofkoehler/churnfs.git
cd churnfs
cargo build --release

./target/release/churnfs-mkfs --size 1G /tmp/churn.img
./target/release/churnfs-server /tmp/churn.img 127.0.0.1:2049 &
```

Mount on Linux:

```sh
sudo mkdir -p /mnt/churn
sudo mount -t nfs -o vers=4.0,port=2049 127.0.0.1:/ /mnt/churn
```

Mount on macOS (use `vers=4` if `vers=4.0` is rejected):

```sh
sudo mkdir -p /Volumes/churn
sudo mount -t nfs -o vers=4.0,tcp,port=2049,resvport 127.0.0.1:/ /Volumes/churn
```

Check and maintain an image (server stopped):

```sh
./target/release/churnfs-fsck /tmp/churn.img             # verify consistency
./target/release/churnfs-fsck --reclaim /tmp/churn.img   # also reclaim leaked blocks
```

Copy it to a replica image of the same size. `receive` runs on the replica's
host, takes one transfer and exits; start it again before the next `send`:

```sh
./target/release/churnfs-mkfs --size 1G /tmp/replica.img
./target/release/churnfs-replicate receive /tmp/replica.img 127.0.0.1:2050 &
./target/release/churnfs-replicate send /tmp/churn.img 127.0.0.1:2050
```

If a transfer breaks off, do not use the replica until a later `send` has
finished. Delete `/tmp/churn.img.repl` first, which forces a full copy, if that
`send` fails with `diff:` or if the replica was written to. If the primary is
lost, the replica may be damaged: `churnfs-fsck` checks its structure, but not
the contents of files.
[More limits](docs/v40-state-partitioning.md).

---

## Testing

```sh
cargo build --workspace --bins   # some tests start the programs of other crates
cargo test --workspace
```

`p4_parallel_reads_scale` needs 16 cores and fails on smaller hosts by design.
The object backend's store tests skip when no S3-compatible store is reachable
at `CHURNFS_MINIO_ENDPOINT`; set `CHURNFS_MINIO_REQUIRED=1` to make them
mandatory. The etcd tests likewise skip without `CHURNFS_ETCD_TEST`
(`http://host:2379`), and `CHURNFS_ETCD_REQUIRED=1` makes them mandatory. CI
runs both against RustFS and etcd on every pull request.

### Compose e2e suite (real kernel NFS clients)

`e2e/` runs churnfs in a container and mounts it from privileged Linux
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
restart, and an offline `churnfs-fsck` at the end.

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

Nightly CI also runs fuzzing, loom models, a kill-9 chaos test, a check with
random faults that no acknowledged change is lost, and the Compose e2e profiles.

---

## Server options

```sh
# Primary with leader lease fencing
churnfs-server --node-id primary1 --lease-ttl 30 /data/churn.img 0.0.0.0:2049

# Who may connect: root on one admin host, squashed on the others, the rest is
# disconnected. The first match counts; without --export everyone may connect
churnfs-server --export 10.0.0.5/32:rw,no_root_squash \
    --export 10.0.0.0/24:rw,root_squash /data/churn.img 0.0.0.0:2049

# Object volume; a fenced server exits with status 3
churnfs-server --node-id node1 s3://my-bucket/prod/vol1 0.0.0.0:2049

# Standby timings (defaults) and the admin port for planned moves
churnfs-server --node-id node2 --heartbeat-ms 2000 --stale-ms 10000 \
    --stale-margin-ms 5000 --admin-addr 127.0.0.1:3049 s3://my-bucket/prod/vol1
curl -X POST 'http://127.0.0.1:3049/handoff?to=node2'   # on the owner

# Read-only replica
churnfs-server --read-only /data/replica.img 0.0.0.0:2050

# Referral server for sharding a namespace across servers
churnfs-server --referrals /etc/churnfs/referrals.conf /data/namespace.img 0.0.0.0:2049

# Scheduled snapshots: 24 hourly, 7 daily, 4 weekly; browse at .snapshots/
churnfs-server --snapshot-policy hourly:24,daily:7,weekly:4 /data/churn.img 0.0.0.0:2049

# Limits: 500 requests (COMPOUNDs) and 200 written MiB per second for each client
# address, 100 written MiB per second and 8 writers for each file. 0 means no
# limit and is the default. A client over a limit is told to try again later.
# At most 4096 connections are served unless --max-connections says otherwise.
# Each needs an open file, and 256 more are kept for the store: the server raises
# its limit (ulimit -n) as far as it may, and serves fewer if that is not enough
churnfs-server --client-ops-per-sec 500 --client-mib-per-sec 200 \
    --file-mib-per-sec 100 --file-max-writers 8 --max-connections 10000 \
    /data/churn.img 0.0.0.0:2049

# Metrics and health: 127.0.0.1, NFS port + 1000. To read them from another
# machine, start the server with --admin-addr, e.g. 0.0.0.0:3049
curl http://127.0.0.1:3049/metrics
curl http://127.0.0.1:3049/healthz

# Exit status 4: a storage error in the middle of a change. Nothing of that
# change was committed; restart the server to reopen the last committed state.
# If the error names a corrupt block, or status 4 repeats, restarting does not
# help: clients resend the change and the server exits again. Keep the
# supervisor from restarting it, run churnfs-fsck and restore from a backup;
# until then, serve with --read-only

# Offline full backup
churnfs-backup create /data/churn.img /backups/churn.bak
```

---

## Known gaps

- **Authentication**: `AUTH_SYS` only; no Kerberos. `--export` limits clients
  by address, which is no proof of identity; without it every host may connect
  and its root is root. Traffic is cleartext; use
  WireGuard, IPsec or stunnel on untrusted networks. See
  [docs/security-decisions.md](docs/security-decisions.md).
- **Permissions**: owners and mode bits are checked, but the server believes
  the UID a client sends, so they do not stop a hostile client. See
  [docs/security-decisions.md](docs/security-decisions.md#permission-checks).
- **Features**: no ACLs or delegations. Quotas are per-UID accounting keyed by
  the client-asserted UID, not a security boundary.
- **Object backend**: NFS opens and locks survive a planned move in
  cluster mode but not a crash takeover. The `/move` and `/handoff` admin endpoints work
  on loopback, or with a token (`--admin-token-file`) that travels in clear
  text; keep the admin port on a private network.
- **Scale-out**: NFSv4.0 referrals are the supported path, either through a
  cluster ([docs/architecture.md](docs/architecture.md#global-namespace)) or a
  static file ([docs/v40-scaleout.md](docs/v40-scaleout.md)); pNFS and NFSv4.1
  sessions are experimental.
- **Performance gate**: `commit_p99` rose about 25% with the bitmap CRCs; the
  baseline was updated to accept it on 2026-10-04
  ([docs/perf-baseline.txt](docs/perf-baseline.txt)).
- **Not tested**: a real AWS S3 bucket (the store tests run on RustFS), and macOS
  clients in automated tests.
- **Unverified at scale**: 8× parallel read scaling (needs 16 cores) and
  10M-inode mount time. The image-file engine passed a 2,000,000-operation
  soak on two machines (63.5 min on Linux, about 11 h on a Mac;
  [issue #3](https://github.com/heikofkoehler/churnfs/issues/3)). No long soak
  has run on object volumes or through mounted clients.

---

## Performance

Release build on a virtual disk, file backend
([docs/benchmark.md](docs/benchmark.md)):

- Sequential write: about 80 MiB/s
- File creation: about 24,000 files/s
- Snapshot create and delete: about 7 µs on a volume with five 4 KiB files.
  The time grows with the amount of data, because creating a snapshot walks all
  extents and marks their blocks; it has not been measured on a large volume
- Commit: about 24 ms, so 4 KiB `FILE_SYNC` writes run at about 40 IOPS

---

## Repository layout

```text
crates/
  churnfs-core/     the filesystem, without network and object store
  churnfs-object/   volumes in a bucket, and what the nodes of a cluster share there
  churnfs-nfs/      the NFS server, and most of the programs
  churnfs-mkfs/     program that creates an image or a volume
  churnfs-fsck/     program that checks one, and frees leaked space
  churnfs-bench/    benchmarks of the engine and over NFS
e2e/                tests with kernel NFS clients in containers
fuzz/               fuzz targets for the decoders (a workspace of its own)
scripts/            perf-gate.sh: compares a benchmark run with docs/perf-baseline.txt
site/               the website
docs/               documents; docs/README.md lists them
.github/workflows/  pull request checks, nightly tests, e2e tests, website
test-macos-create.sh  by hand: serves a new image and mounts it on macOS
```

The tests of a crate are in its `tests/` directory.

**[`churnfs-core`](crates/churnfs-core/src/)**

| Module | What it does |
|---|---|
| `engine/` | The filesystem (`Fs`): files, directories, snapshots, commits, check |
| `btree`, `store` | Copy-on-write B-tree, and its nodes as blocks with a cache |
| `block` | Reads and writes 4 KiB blocks; the image file |
| `superblock`, `bitmap`, `lease`, `checksum` | What an image stores beside trees and data |
| `space` | Hands out block numbers: from the bitmap in an image, counting up in an object volume |
| `txg` | Groups changes into commits |
| `volume` | What the engine expects of an object volume |

**[`churnfs-object`](crates/churnfs-object/src/)**

| Module | What it does |
|---|---|
| `bucket`, `s3` | The operations a store must have, and S3 |
| `uri`, `keys` | `s3://` addresses, and the names of all objects |
| `volume`, `segment`, `manifest` | An object volume: open, commit, read; its segments and manifests |
| `caslog`, `etcd` | Logs in which each entry is written once, in the bucket or in etcd |
| `gc`, `pins`, `replica` | Deleting and compacting segments, what readers still need, read-only volumes |
| `liveness`, `namespace` | Heartbeats and takeover; names of the volumes, placement on nodes |
| `split` | Copies a directory into a new volume |
| `segtable` | Paged segment table, not used yet |
| `metered` | Counts requests to the store for `/metrics` |
| `mem`, `sparse_mem`, `fault` | Stores for tests |

**[`churnfs-nfs`](crates/churnfs-nfs/src/)**

| Module | What it does |
|---|---|
| `rpc`, `xdr`, `nfs4` | The protocol: messages, encoding, constants |
| `server/` | Connections, the NFS operations, the commit loop, the admin port |
| `state`, `state_log`, `state_wal` | Opens, locks and leases of clients; how a standby or a restarted server gets them (experimental) |
| `perm`, `exports`, `throttle` | Permission checks, `--export` rules, limits |
| `slot`, `cluster`, `ns_exec`, `referrals` | A served volume; a node of a cluster; the shared root; referrals from a file |
| `snapshot_sched`, `metrics`, `log` | Scheduled snapshots, `/metrics`, log lines |
| `sessions`, `layouts` | NFSv4.1 and pNFS, experimental |

| Program | What it does |
|---|---|
| `churnfs-mkfs`, `churnfs-fsck` | Create and check images and object volumes |
| `churnfs-server` | The NFS server, alone or as a node of a cluster (`--cluster`) |
| `churnfs-snapshot`, `churnfs-backup`, `churnfs-xattr` | Snapshots, backups and extended attributes of an image that is not being served |
| `churnfs-replicate` | Copies the changes of an image to another image |
| `churnfs-shard` | Images for a [static split of the namespace](docs/sharding.md) |
| `churnfs-cluster` | Prepares shard images and a referral file for a static set of servers. Not used with `--cluster` |
| `churnfs-ds` | pNFS data server, experimental |

---

## License

[Apache License 2.0](LICENSE)

Copyright 2026 Heiko Koehler
