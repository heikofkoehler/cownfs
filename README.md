<p align="center">
  <a href="https://heikofkoehler.github.io/churnfs/"><img src="site/churny.svg" width="200" height="200" alt="Churny, the ChurnFS mascot: a smiling butter churn"></a>
</p>

<h1 align="center">ChurnFS</h1>

<p align="center"><strong>Branch your filesystem like you branch your code</strong><br>
Your data stays in your S3 bucket. Mount it with the NFS client you already have.</p>

ChurnFS is being built to hold millions of NFS volumes, and one day billions, in
a single directory tree, and to snapshot or branch any of them in under a
second.

Give everything its own volume: one per user, per project, per build. Each is a
complete copy-on-write filesystem with its own snapshots, commits and owner, in
the spirit of ZFS and Btrfs. The server is one binary, written from scratch in
Rust and speaking NFSv4.0: no kernel module, no FUSE, no NFS-Ganesha. For a
single server, a volume can also live in a local image file.

**Status: working prototype, for test data only.** The large numbers are the
goal, not a measurement:

| | Goal | Today |
|---|---|---|
| Volumes | Millions, then billions, in one namespace | One volume per node, with an option up to 1,000. All of them are always open |
| Namespace | Every volume reachable from any node | Works, with one level of names under the root |
| Snapshots | Under a second for any volume | On object storage creating one is a single commit, whatever the size, and deleting one costs what changed since the one before. In a cluster by [a call](#snapshots-of-a-served-volume) to any node; schedules not yet |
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
node owns one volume, or as many as [`--max-volumes`](#cluster-namespace) allows, and every
node reads the list of all volumes, so this does not reach millions.

**fsync returns from the local disk.** A change is confirmed once it is in a log on the
disk of its server, and goes to the bucket in the background. A server that crashes and
is back on its disk within about 15 seconds loses nothing. If another node takes over, for
example while a machine reboots, [the last moments are lost](#what-fsync-promises). A
server that must not lose them waits for the bucket instead.

**Next.** The design for that is accepted, but none of it works yet:

- **Volumes open on demand.** A node holds hundreds of thousands of volumes
  open, most of them at rest, and closes the ones nobody uses. A closed volume is
  only objects in the bucket and causes no requests.
- **The namespace is made of volumes.** A volume appears as a directory entry in
  another volume, at any depth, instead of in one table that every node reads.
- **One lease per node** replaces the ownership check per volume.
- **A host uses a few nodes.** A free volume opens on one of a few home nodes of the
  host that asks for it, so that a host with many volumes does not need a connection
  to every node.
- **Snapshots take one commit**, whatever the size of the volume. **A branch** is
  a new volume that starts from a snapshot and shares its segments.

How the parts work together today, with diagrams:
[docs/architecture.md](docs/architecture.md). How a file is stored, in an image
and in a bucket: [docs/storage-layout.md](docs/storage-layout.md). The design for
millions of volumes:
[docs/volume-scale-design.md](docs/volume-scale-design.md). **The plan**, with all
milestones, the order of work and what is done: [docs/plan.md](docs/plan.md).

---

## Storage backends

`churnfs-mkfs`, `churnfs-server` and `churnfs-fsck` take either an image path or
an `s3://bucket/[root/]volume` URI. The last part is the name of the volume or its
uuid, which `churnfs-mkfs` prints. A new volume needs a name and gets a random uuid.

| | File | Object |
|---|---|---|
| Backing store | Image file | S3-compatible bucket |
| Blocks | Written in place at block × 4 KiB | Packed into write-once segments of up to 512 blocks (2 MiB) |
| Allocator | Bitmap; freed blocks are reused | Append-only block numbers; the live blocks of each segment in a paged table |
| Commit point | Superblock written to the alternate of two slots | Manifest `gen+1` created with a conditional PUT |
| A commit is durable | `fsync` before the superblock write | Segment uploads acknowledged before the manifest |
| A client hears of it | After the commit | After the commit, or once the change is in the [log on the server's disk](#what-fsync-promises) |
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

A volume is a set of objects under one prefix. Objects that hold filesystem state
are written once and never changed: segments of up to 512 blocks, and one manifest
per commit. The [architecture](docs/architecture.md) explains how servers share a
bucket, [storage-layout.md](docs/storage-layout.md#the-object-volume) lists every
object. What to know when running it:

- **Memory**: written data waits in memory for the next commit, at most 256 MiB per
  volume. Reads fetch whole segments into one cache for all volumes of the server
  process, limited by `--segment-cache-mib` (default 512; 0 keeps nothing).
- **Commits** are made every `--txg-interval-ms` (default 100), and
  [as soon as a client waits](docs/architecture.md#storage-backends) for one. At the level
  `local` a client waits for the log instead, so a longer interval saves requests. But
  once a volume uses the log, which begins with the first change that a client waits for, a
  change waits about 10 s at most, whatever the interval is, if the store answers. At `s3`
  clients that sync, or change names or attributes, get a commit each time, as often as the
  store can take one.
- **Changes of names and attributes** are durable before the client gets its reply, as
  after an `fsync`. So a program that makes files one after the other waits for a sync of
  the log each time, or at `s3` for
  [one commit each](docs/benchmark.md#files-made-with-durable-replies).
- **Ownership and fencing**: one server at a time may write a volume. If another
  one takes it over, the first is fenced: every later operation fails and
  `churnfs-server` exits with status 3.
- **One process per node ID**: `--node-id` is the hostname by default. A second
  process with the ID of a running one, on the same bucket and root, exits with
  status 1. So give each server its own ID if several run on one host. After a
  crash the node's next process waits `T` + 5 s (see below) before it serves,
  because it cannot tell a dead process from a paused one. It does not wait after a
  clean stop, or on the same machine with the [log](#what-fsync-promises) of the process
  before: the lock on that directory proves that it is dead.
- **Standby and takeover**: each node writes a sign of life every 2 s, one for
  all its volumes. It serves only within `T` (10 s) of the last one that
  succeeded and answers `NFS4ERR_DELAY` otherwise. A second server on the same
  volume waits as a standby until the owner has been silent for `T` + 5 s, then
  takes over. A standby keeps waiting while the store fails.
  `--force-takeover` skips the wait for the owner of the volume
  ([what it risks](docs/architecture.md#who-owns-a-volume)), but not the wait for
  an earlier process with the same node ID: a node that crashed is not back
  sooner with it.
  `--accept-log-loss`, or `--accept-log-loss=<volume or uuid>`, opens volumes
  whose last changes are only in a local log that is gone, and loses those
  changes ([when it is needed](docs/architecture.md#a-server-without-its-log)).
  Remove it again after that start.
- **Planned move**: `POST /handoff?to=<node>` on the admin port names a
  successor in the next manifest; that node takes over without waiting and
  the old owner exits 0. From another machine this needs a token, as shown
  under "Cluster namespace".
- **Read replicas**: `--read-only` on an `s3://` volume follows the owner's
  commits about once a second. A replica pins the generation it reads, and
  GC keeps every segment and manifest a live pin needs.
- **Space** comes back by itself, by default after about 90 s: the owner deletes
  segments without live blocks and puts the blocks of sparse and small ones together. The
  rules, and what `--gc-delay-secs` sets, are in
  [garbage collection](docs/garbage-collection.md#7-object-volumes).

#### What fsync promises

`--durability` says what a client may rely on once `fsync` or a change of a name or an
attribute has returned. It is one level for all volumes of a server:

- **`local`, the default: the change is on the disk of the server.** Nothing is lost if the
  server crashes, or its machine, and is back on the same disk before another node has the
  volume. **If another node takes the volume over, what was not in the bucket yet is
  lost**: normally the last second or less, never more than about the last 10. The disk
  counts as lost with the machine. What is lost was confirmed to clients, also by
  `fsync`. The volume then is as it was at one moment shortly before, with nothing missing
  in between.
- **`s3`: the change is in the bucket.** A takeover loses nothing. Each `fsync` takes as long
  as a few requests to the store.

[What a reply stands for](docs/architecture.md#what-a-reply-stands-for) has the details,
also which replies wait for the bucket at `local`.

| Option | Default | |
|---|---|---|
| `--durability local\|s3` | `local` | To change it, stop the server cleanly and start it with the other value |
| `--log-dir <dir>\|none` | `/var/lib/churnfs/<node id>` | The directory of the log, for one server only: a second one ends with status 1. `none`: no log, so `s3`. If it is given more than once, the last one counts |
| `--log-size <n>` | `8G` | The most that the log takes, at least `256M`. If that or the disk is full, clients wait for the bucket |
| `--log-dir-may-vanish` | | Use a directory also if it may be gone after a restart (tmpfs, the inside of a container). For tests |

- **The last line `durability:` in the log of the server** says which level holds, and why.
  It is printed once that is known after the start, and again if the log fails later, within
  a second and also while no client waits. A
  server that cannot use the directory runs at `s3`, which is safe and slower. `/healthz`
  and `/status` say so too.
- **Give it a disk that lasts.** The server refuses what it knows to vanish. It cannot tell
  an anonymous volume of Docker or an `emptyDir` of Kubernetes from a disk. Therefore the
  [server image](deploy/README.md) starts with `--log-dir none`.
- **The log holds the contents of files**, [not encrypted](docs/security-decisions.md#the-local-log).
- **A server that lost its disk** refuses the volumes that changed last, since it cannot tell
  a lost disk from one that is not mounted. Let another node take them, or start it once with
  [`--accept-log-loss`](docs/architecture.md#a-server-without-its-log).
- **An update changes the level by itself.** Before this option every server waited for the
  bucket. One that can write to `/var/lib/churnfs` now runs at `local`. Give it
  `--durability s3` if a takeover must not lose anything.
- **Stop all servers of a bucket before an update**, and start them all with the new build
  ([Upgrade](deploy/README.md#upgrade)). An older one does not know what a log is.

`--metadata-sync off` is for image files only: changes of names and attributes are then
confirmed before they are stored, and a crash can take back those of the last
`--txg-interval-ms`. Data that was written with `fsync` stays safe.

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

If the bucket does not answer, clients wait and get no errors; the rules are in
[architecture.md](docs/architecture.md#when-the-store-does-not-answer). Mount
with `hard`, the default: a `soft` mount gives up by itself. These limits, in
seconds, decide when a request for data has failed and is made anew. The signs of
life of a node have shorter ones of their own:

| Variable | Default | Limit for |
|---|---|---|
| `CHURNFS_S3_ATTEMPT_SECS` | 30 | one try of a request (1 to 600) |
| `CHURNFS_S3_RETRY_SECS` | 60 | all tries of a request (1 to 600) |
| `CHURNFS_S3_READ_SECS` | 30 | a read with its tries (1 to 60): how long an NFS client waits for `NFS4ERR_DELAY` |

### Cluster namespace

`--cluster` serves many object volumes as one namespace from a set of
nodes. Each volume is made with `churnfs-mkfs --cluster s3://BUCKET/ROOT/NAME`, which
puts it at `/NAME` in the shared root. `churnfs-fsck` needs `--cluster` too for such a
name. Without it a name is that of a volume outside the cluster; a uuid works with and
without.

Do not leave a server without `--cluster` running on the root of a cluster: the controller
takes it for a node and may assign a volume to it, which then nobody serves. Keep volumes of
a server alone under another root.

- **Shared root**: mount any node. It refers the client to the node that owns a
  volume, and the Linux client follows by itself.
- **Placement**: one node at a time acts as controller and assigns each volume to a
  live node. How this works, and what happens when a node crashes, is in
  [docs/architecture.md](docs/architecture.md#global-namespace).
- **Volumes per node**: `--max-volumes <n>`, 1 to 1,000, is how many a node may serve.
  The default is 1: then run one node per volume, plus a spare. Give all nodes the same
  value, because the controller goes by its own. To change it, restart all nodes one after
  another without a long pause. Until the last one has the new value, a volume can be
  served by nobody although another node has room, and the node that lacks the room says so
  in its log. The surviving nodes need room for the volumes of a node that crashes: a volume
  for which there is none is served by nobody.
  If a node hands a volume over or loses one, the server still ends. It stores what its
  other volumes have and starts again under its supervisor. Their clients wait for some
  seconds, and other nodes that have room take these volumes.
- **Planned move**: `POST /handoff?to=<node>` on the admin port names a
  successor in the next manifest; that node takes over without waiting and
  the old owner exits 0. From another machine this needs a token, as shown
  under "Cluster namespace".
- **Read replicas**: `--read-only` on an `s3://` volume follows the owner's
  commits about once a second. A replica pins the generation it reads, and
  GC keeps every segment and manifest a live pin needs.
- **Space** comes back by itself, by default after about 90 s: the owner deletes
  segments without live blocks and puts the blocks of sparse and small ones together. The
  rules, and what `--gc-delay-secs` sets, are in
  [garbage collection](docs/garbage-collection.md#7-object-volumes).

#### What fsync promises

`--durability` says what a client may rely on once `fsync` or a change of a name or an
attribute has returned. It is one level for all volumes of a server:

- **`local`, the default: the change is on the disk of the server.** Nothing is lost if the
  server crashes, or its machine, and is back on the same disk before another node has the
  volume. **If another node takes the volume over, what was not in the bucket yet is
  lost**: normally the last second or less, never more than about the last 10. The disk
  counts as lost with the machine. What is lost was confirmed to clients, also by
  `fsync`. The volume then is as it was at one moment shortly before, with nothing missing
  in between.
- **`s3`: the change is in the bucket.** A takeover loses nothing. Each `fsync` takes as long
  as a few requests to the store.

[What a reply stands for](docs/architecture.md#what-a-reply-stands-for) has the details,
also which replies wait for the bucket at `local`.

| Option | Default | |
|---|---|---|
| `--durability local\|s3` | `local` | To change it, stop the server cleanly and start it with the other value |
| `--log-dir <dir>\|none` | `/var/lib/churnfs/<node id>` | The directory of the log, for one server only: a second one ends with status 1. `none`: no log, so `s3`. If it is given more than once, the last one counts |
| `--log-size <n>` | `8G` | The most that the log takes, at least `256M`. If that or the disk is full, clients wait for the bucket |
| `--log-dir-may-vanish` | | Use a directory also if it may be gone after a restart (tmpfs, the inside of a container). For tests |

- **The last line `durability:` in the log of the server** says which level holds, and why.
  It is printed once that is known after the start, and again if the log fails later, within
  a second and also while no client waits. A
  server that cannot use the directory runs at `s3`, which is safe and slower. `/healthz`
  and `/status` say so too.
- **Give it a disk that lasts.** The server refuses what it knows to vanish. It cannot tell
  an anonymous volume of Docker or an `emptyDir` of Kubernetes from a disk. Therefore the
  [server image](deploy/README.md) starts with `--log-dir none`.
- **The log holds the contents of files**, [not encrypted](docs/security-decisions.md#the-local-log).
- **A server that lost its disk** refuses the volumes that changed last, since it cannot tell
  a lost disk from one that is not mounted. Let another node take them, or start it once with
  [`--accept-log-loss`](docs/architecture.md#a-server-without-its-log).
- **An update changes the level by itself.** Before this option every server waited for the
  bucket. One that can write to `/var/lib/churnfs` now runs at `local`. Give it
  `--durability s3` if a takeover must not lose anything.
- **Stop all servers of a bucket before an update**, and start them all with the new build
  ([Upgrade](deploy/README.md#upgrade)). An older one does not know what a log is.

`--metadata-sync off` is for image files only: changes of names and attributes are then
confirmed before they are stored, and a crash can take back those of the last
`--txg-interval-ms`. Data that was written with `fsync` stays safe.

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

If the bucket does not answer, clients wait and get no errors; the rules are in
[architecture.md](docs/architecture.md#when-the-store-does-not-answer). Mount
with `hard`, the default: a `soft` mount gives up by itself. These limits, in
seconds, decide when a request for data has failed and is made anew. The signs of
life of a node have shorter ones of their own:

| Variable | Default | Limit for |
|---|---|---|
| `CHURNFS_S3_ATTEMPT_SECS` | 30 | one try of a request (1 to 600) |
| `CHURNFS_S3_RETRY_SECS` | 60 | all tries of a request (1 to 600) |
| `CHURNFS_S3_READ_SECS` | 30 | a read with its tries (1 to 60): how long an NFS client waits for `NFS4ERR_DELAY` |

### Cluster namespace

`--cluster` serves many object volumes as one namespace from a set of
nodes. Each volume is made with `churnfs-mkfs --cluster s3://BUCKET/ROOT/NAME`, which
puts it at `/NAME` in the shared root. `churnfs-fsck` needs `--cluster` too for such a
name. Without it a name is that of a volume outside the cluster; a uuid works with and
without.

Do not leave a server without `--cluster` running on the root of a cluster: the controller
takes it for a node and may assign a volume to it, which then nobody serves. Keep volumes of
a server alone under another root.

- **Shared root**: mount any node. It refers the client to the node that owns a
  volume, and the Linux client follows by itself.
- **Placement**: one node at a time acts as controller and assigns each volume to a
  live node. How this works, and what happens when a node crashes, is in
  [docs/architecture.md](docs/architecture.md#global-namespace).
- **Volumes per node**: `--max-volumes <n>`, 1 to 1,000, is how many a node may serve.
  The default is 1: then run one node per volume, plus a spare. Give all nodes the same
  value, because the controller goes by its own. To change it, restart all nodes one after
  another without a long pause. Until the last one has the new value, some volumes can be
  served by nobody, also if there is room elsewhere, and the node that lacks the room says so
  in its log. The surviving nodes need room for the
  volumes of a node that crashes: a volume for which there is none is served by nobody.
  If a node hands a volume over or loses one, the server still ends. It stores what its
  other volumes have and starts again under its supervisor. Their clients wait for some
  seconds, and other nodes that have room take these volumes.
- **Planned move**: `POST /move?volume=<v>&to=<node>` on any node's admin
  port, where `<v>` is a name in the shared root or a uuid, from the node itself or with a token. The old owner hands the volume
  and its NFS opens and locks to the new one, which serves without a grace
  period (about 2 s), unless the one of the old owner was not over. Do it while the
  clients of the volume are quiet: it can
  [crash the kernel of a busy Linux client](docs/architecture.md#what-a-move-can-do-to-a-linux-client).
  With `--max-volumes` above 1 the clients of **all** volumes of the old owner have to be
  quiet, because its other volumes can go to other nodes too. And a node that is full takes
  no other volume: move one away first.
- **Split**: `churnfs-mkfs --cluster s3://BUCKET/ROOT/NEW --split-from VOL --path DIR`
  copies `DIR` of the volume at `/VOL` into a new volume at `/NEW`. It is a copy, so
  the two volumes share no segments. `DIR` stays where it is, and what is written
  there after the last commit before the copy is not in the new volume. Stop
  writing first, and remove `DIR` yourself afterwards.
- **Node IDs**: `--node-id` is required, and must be a name. It has to resolve
  on every other node to an address that clients can reach, because the node
  that refers a client looks it up. A node whose own ID does not resolve on
  itself exits with status 1. If another process takes over its ID, a node exits
  with status 3.
- **Flags**: a cluster node refuses flags it does not support, such as
  `--snapshot-policy`, `--quota` and `--max-clients`, and exits with status 2.
  So does every server if a value is wrong or missing, or if a flag other than
  `--export`, `--quota` and `--log-dir` is given twice.
  Give every node the same `--export` rules and limits.

```sh
churnfs-mkfs --size 1T --cluster s3://my-bucket/ns/a    # appears as /a
churnfs-mkfs --size 1T --cluster s3://my-bucket/ns/b
# n1 and n2 are names that nodes and clients can resolve
churnfs-server --cluster --node-id n1 s3://my-bucket/ns 0.0.0.0:2049
churnfs-server --cluster --node-id n2 s3://my-bucket/ns 0.0.0.0:2049
curl -X POST 'http://127.0.0.1:3049/move?volume=b&to=n2'   # on any node
churnfs-mkfs --size 1T --cluster s3://my-bucket/ns/c --split-from a --path /proj
churnfs-fsck --cluster s3://my-bucket/ns/a
```

To move volumes from another machine, give the admin port a reachable
address and a token. The file holds the token alone; make it readable only
for the server's user (mode 0600). The server reads it at the start.

```sh
churnfs-server --cluster --node-id n1 --admin-addr 0.0.0.0:3049 \
    --admin-token-file /etc/churnfs/admin.token s3://my-bucket/ns 0.0.0.0:2049
curl -X POST -H "Authorization: Bearer $(cat /etc/churnfs/admin.token)" \
    'http://n1:3049/move?volume=b&to=n2'
```

### Snapshots of a served volume

Any node makes, lists and deletes snapshots of every volume, and so does a server alone
for its own. Clients find them in `.snapshots`. All nodes need the same admin port and the same
token, and must reach each other there.

```sh
churnfs-snapshot create --admin n1:3049 --token-file /etc/churnfs/admin.token b before-upgrade
churnfs-snapshot list --admin n1:3049 --token-file /etc/churnfs/admin.token b
churnfs-snapshot delete --admin n1:3049 --token-file /etc/churnfs/admin.token b 17
```

The volume is a name in the shared root or a uuid; leave it out for a server without
`--cluster`. The tool repeats a call for two minutes if there is no clear answer, and that never makes a
second snapshot ([why](docs/architecture.md#snapshots-by-a-call)). It prints the ID of the call first:
if it gives up, run it again with `--id`. These are the calls behind it, with values
written as in a URL (`%20` for a space):

| `POST` | Answer |
|---|---|
| `/snapshot/create?volume=b&name=<name>&id=<32 hex digits>` | `snapshot 17`, and `new 1`, or `new 0` if the same call made it before. The ID must be a new random one for each snapshot |
| `/snapshot/delete?volume=b&snapshot=17` | `deleted 1`, or `deleted 0` if it was gone. 409 if it has forks |
| `/snapshot/list?volume=b[&after=<number>][&limit=<1 to 1000>]` | A line per snapshot: number, name, `schedule`, `admin`, `mkdir` or `-`, user ID, time made, expiry, forks, with tabs between them. `more <number>` at the end: go on with `after` |

503 means that the same call should be sent again. A name has up to 64 bytes, and does not
begin with `hourly-`, `daily-`, `weekly-` or `monthly-`, which belong to the
[schedule](docs/snapshot-schedules.md).

### What the store must do

The store must support conditional create and replace, read-after-write listing
and range GET. `crates/churnfs-object/tests/conformance.rs` checks these, and
also HEAD, conditional GET and batch delete. RustFS 1.0.7 passes. `churnfs-mkfs` and
every server that writes test the conditional calls when they start, and refuse a
store that ignores them ([how](docs/architecture.md#the-check-of-the-store)). The
credentials must allow to list, read, write and delete objects.

Not implemented yet:

- **Many volumes per node**: with `--cluster` a node serves one volume, or up to
  1,000 with `--max-volumes`, and ends when it loses or hands over one of them.
- **Failover without `--cluster`**: a standby has its own address, so clients
  must be pointed at the new owner after a takeover.
- **Other tools**: backup, replicate, snapshots of a volume that no server serves, and
  `churnfs-xattr` work on image files only.

The reasons behind the design are in
[docs/shared-object-design.md](docs/shared-object-design.md).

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

Stop the server on the source image before `send`. **If a transfer breaks off, do
not use the replica until a later `send` has finished**: it may be damaged without
a sign. Read the [known faults](docs/scaleout.md#known-faults) before you rely on a
replica.

### Run it as a service

[deploy/](deploy/README.md) has an image of the server to build, an example for Docker
Compose with two servers and a RustFS, and a systemd unit. Its README says how to use
them, what signals and exit codes mean, and where the credentials go.

```sh
docker build -f deploy/Dockerfile -t churnfs-deploy-server .   # not published anywhere
docker run --rm churnfs-deploy-server --help
```

---

## Testing

```sh
cargo build --workspace --bins   # some tests start the programs of other crates
cargo test --workspace
```

Tests that need an S3-compatible store are skipped when none is reachable;
CI runs them on every pull request. How to run them, and the nightly tests (fuzzing,
loom, kill -9, random faults), is in
[e2e/README.md](e2e/README.md#tests-without-the-compose-suite).

### Compose e2e suite (real kernel NFS clients)

`e2e/` runs ChurnFS in containers and mounts it with the kernel NFSv4.0 client of
privileged Linux containers. This works on macOS too (OrbStack, Docker Desktop or
Colima), with no host mount privileges needed.

```sh
e2e/run.sh            # server on an image file + two kernel clients
e2e/run.sh --object   # also a server on a RustFS bucket, and the store tests
e2e/run.sh --cluster  # also three nodes on one volume: crash, partitions, move
e2e/run.sh --namespace  # also a cluster namespace of two volumes
e2e/run.sh --keep     # leave the stack up; server on localhost:22049
```

`--cluster-only` and `--namespace-only` skip the image-file steps.

The steps cover smoke tests, writers on two clients, `fio` with checked data,
restarts, crashes with `kill -9`, partitions, takeover, planned moves and a check of
the volume at the end. Services, client modes and every step are in
[e2e/README.md](e2e/README.md). For manual testing, `e2e/client-shell.sh [server]`
opens a shell in a client container with the server mounted.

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
# At most 20000 connections are served unless --max-connections says otherwise.
# Each needs an open file, and 256 more are kept for the store: the server raises
# its limit (ulimit -n) as far as it may, and serves fewer with a warning if that is
# not enough (ulimit -Hn, LimitNOFILE in systemd). Each also needs a thread: see the
# limit of processes of the container and TasksMax in systemd. Without a thread a
# connection is closed. On Linux each thread takes four memory maps, and the server
# would crash without them. So it serves no more than vm.max_map_count has room for:
# 15358 with the usual 65530, and it warns. For 20000 set vm.max_map_count=262144
churnfs-server --client-ops-per-sec 500 --client-mib-per-sec 200 \
    --file-mib-per-sec 100 --file-max-writers 8 --max-connections 10000 \
    /data/churn.img 0.0.0.0:2049

# Object volumes: 2 GiB of memory for the segments read last, for all volumes of
# the process together
churnfs-server --segment-cache-mib 2048 s3://my-bucket/prod/vol1 0.0.0.0:2049

# Metrics and health: 127.0.0.1, NFS port + 1000. To read them from another
# machine, start the server with --admin-addr, e.g. 0.0.0.0:3049
curl http://127.0.0.1:3049/metrics
curl http://127.0.0.1:3049/healthz

# Exit status 4: a storage error in the middle of a change. Nothing of that
# change was committed; restart the server to reopen the last committed state.
# If the error names a corrupt block or a missing object, or status 4 repeats,
# restarting does not help: clients resend the change and the server exits again.
# Keep the supervisor from restarting it, as the unit in deploy/ does, run
# churnfs-fsck and restore from a backup; until then, serve with --read-only

# Offline full backup
churnfs-backup create /data/churn.img /backups/churn.bak
```

---

## Known gaps

- **Authentication**: `AUTH_SYS` only; no Kerberos. `--export` limits clients
  by address, which is no proof of identity; without it every host may connect
  and its root is root. Traffic is cleartext; use
  WireGuard, IPsec or stunnel on untrusted networks. See
  [docs/security-decisions.md](docs/security-decisions.md). Planned, not built: a
  key per host, TLS, and rights per volume ([docs/access-design.md](docs/access-design.md)).
- **Permissions**: owners and mode bits are checked, but the server believes
  the UID a client sends, so they do not stop a hostile client. See
  [docs/security-decisions.md](docs/security-decisions.md#permission-checks).
- **Features**: no ACLs or delegations. Quotas are per-UID accounting keyed by
  the client-asserted UID, not a security boundary.
- **Object backend**: NFS opens and locks survive a planned move in
  cluster mode but not a crash takeover. The `/move`, `/handoff` and `/snapshot` admin endpoints work
  on loopback, or with a token (`--admin-token-file`) that travels in clear
  text; keep the admin port on a private network.
- **Scale-out**: NFSv4.0 referrals are the supported path, either through a
  cluster ([docs/architecture.md](docs/architecture.md#global-namespace)) or a
  static file ([docs/scaleout.md](docs/scaleout.md)); pNFS and NFSv4.1
  sessions are experimental.
- **Performance gate**: `commit_p99` rose about 25% with the bitmap checksums. The
  baseline still has the raised value, against the owner's decision of 2026-10-05
  ([unplanned work](docs/plan.md#unplanned-work)).
- **Not tested**: a real AWS S3 bucket (the store tests run on RustFS), and macOS
  clients in automated tests.
- **Unverified at scale**: 8× parallel read scaling (needs 16 cores) and
  10M-inode mount time. The image-file engine passed a 2,000,000-operation
  [soak](docs/benchmark.md#long-runs) on two machines. No long soak has run on
  object volumes or through mounted clients.

---

## Performance

Release build on a virtual disk, file backend
([docs/benchmark.md](docs/benchmark.md)):

- Sequential write: about 80 MiB/s
- File creation: about 24,000 files/s
- Snapshot create and delete: about 7 µs in an image with five 4 KiB files.
  The time grows with the amount of data, because creating a snapshot of an image
  walks all extents and marks their blocks; it has not been measured on a large one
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
deploy/             server image, example for Docker Compose, systemd unit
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
| `caslog` | Logs in the bucket in which each entry is written once |
| `gc`, `pins`, `replica` | Deleting and compacting segments, what readers still need, read-only volumes |
| `liveness`, `namespace` | The lease of a node, and takeover; names of the volumes, placement on nodes |
| `split` | Copies a directory into a new volume |
| `store_check` | Tests at the start whether the store honours conditional writes |
| `segtable` | Table of the segments in pages: where they are, what is live, what may be deleted |
| `local_log` | A log on the node's own disk, so that many changes share one sync. Nothing uses it yet |
| `metered` | Counts requests to the store for `/metrics` |
| `mem`, `sparse_mem`, `fault` | Stores for tests |

**[`churnfs-nfs`](crates/churnfs-nfs/src/)**

| Module | What it does |
|---|---|
| `rpc`, `xdr`, `nfs4` | The protocol: messages, encoding, constants |
| `server/` | Connections, the NFS operations, the commit loop, the admin port |
| `state`, `state_log`, `state_wal` | Opens, locks and leases of clients; how a standby or a restarted server gets them (experimental) |
| `perm`, `exports`, `throttle` | Permission checks, `--export` rules, limits |
| `admin_client` | Calls on the admin port, by other nodes and `churnfs-snapshot` |
| `slot`, `cluster`, `ns_exec`, `referrals` | A served volume; a node of a cluster; the shared root; referrals from a file |
| `snapshot_sched`, `metrics`, `log` | Scheduled snapshots, `/metrics`, log lines |
| `sessions`, `layouts` | NFSv4.1 and pNFS, experimental |

| Program | What it does |
|---|---|
| `churnfs-mkfs`, `churnfs-fsck` | Create and check images and object volumes |
| `churnfs-server` | The NFS server, alone or as a node of a cluster (`--cluster`) |
| `churnfs-snapshot` | Snapshots of an image that is not being served, and [of a volume that is](#snapshots-of-a-served-volume) |
| `churnfs-backup`, `churnfs-xattr` | Backups and extended attributes of an image that is not being served |
| `churnfs-replicate` | Copies the changes of an image to another image |
| `churnfs-shard` | Images for a [static split of the namespace](docs/scaleout.md#shards) |
| `churnfs-cluster` | Prepares shard images and a referral file for a static set of servers. Not used with `--cluster` |
| `churnfs-ds` | pNFS data server, experimental |

---

## License

[Apache License 2.0](LICENSE)

Copyright 2026 Heiko Koehler
