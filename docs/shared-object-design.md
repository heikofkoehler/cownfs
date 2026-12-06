# Shared Object Storage Design: Write-Once Objects, Multi-Node, Global Namespace

Date: 2026-12-05. Status: proposal — nothing here is implemented.
Builds on the prototype in [object-storage.md](object-storage.md).

## Goals

1. A truly non-overwriting filesystem on object storage: no object is
   ever modified after it is created.
2. Many servers share one bucket safely. Each volume has exactly one
   writer at a time; readers never see a torn or half-deleted state.
3. One global NFS namespace. Clients mount any node and are routed to
   the right one by NFSv4.0 referrals.
4. No coordination service on the data path, so the metadata choice
   does not cap the size of the cluster.

## Non-goals

- Multiple concurrent writers to one volume.
- Cross-volume rename or hard links (clients get `EXDEV`, as with
  shards today).
- NFSv4.1 / pNFS.

## Summary

Every object is write-once. A single primitive — "create this object
only if it does not exist" (`If-None-Match: *` on S3; `PutMode::Create`
in the `object_store` crate) — serves as commit, lock and fencing.

A **volume** is one cownfs filesystem (today's shard). Each volume has
a write-once log of manifests. Creating manifest `gen+1` is the commit.
Exactly one creator can win a generation, so a writer that has been
replaced finds out at its next commit, from the store itself.

File metadata stays in the copy-on-write B-trees inside the volume.
Cluster metadata (namespace map, liveness) is tiny and lives in the
same bucket, using the same primitive. etcd is optional.

## Object layout

```
<root>/vol/<vol-id>/manifest/<gen:020>          write-once; the commit point
<root>/vol/<vol-id>/seg/<epoch:08x>/<segno:016x> write-once; segment of 4 KiB blocks
<root>/vol/<vol-id>/pins/<node-id>              reader pin (generation in use)
<root>/cluster/ns/<gen:020>                     write-once; namespace map
<root>/cluster/ctl/<gen:020>                    write-once; controller election + placement
<root>/cluster/nodes/<node-id>                  heartbeat
```

The heartbeat and pin objects are the only ones that are overwritten.
They carry no filesystem state; losing one costs availability, never
correctness. (They can be made write-once too, as numbered objects, at
the cost of extra cleanup.)

## Volume format

### Segments and block addresses

- A segment is a fixed number of 4 KiB blocks (512 blocks = 2 MiB is
  the starting point; tune against PUT cost and read latency).
- Block numbers are append-only and never reused. Block `n` lives in
  segment `n / 512` at offset `n % 512`. No block → segment index is
  needed, and tree pointers stay plain `u64` block numbers.
- The allocator becomes a bump pointer. The free-space bitmap, both
  bitmap areas and `persist_bitmap_full` go away.
- The segment key includes the writer's epoch. A replaced writer that
  is still uploading can never collide with the new owner's segments.
  The manifest holds a short range table (`first segno → epoch`) so a
  reader can derive any segment's key.
- Reads use range GETs plus a local segment cache (memory, optionally
  disk). Metadata and file data go to separate segments, because their
  lifetimes differ and metadata is read far more often.

### Manifest

The manifest replaces the dual superblock slots and the lease block.
Each one is self-contained, so only the newest is needed to open a
volume:

- generation, ownership epoch, owner node id
- tree roots (inodes, directories, extents, snapshots)
- next block number; segment epoch range table
- per-segment live-block counts (or the root of a tree holding them)
- segment override table (see Compaction)
- deferred-free queue and GC intent
- optional `successor` node id (see Planned moves)

Finding the head: LIST `manifest/` starting after the last known
generation. S3 listing is strongly consistent.

### Commit

1. Upload new segments (parallel PUTs, bounded concurrency, each with
   create-if-absent; see Fault model).
2. Create `manifest/<gen+1>` with create-if-absent.
3. On success the transaction group is durable. On "already exists",
   the node has been replaced: stop serving the volume, drop dirty
   state, return errors to clients.

`flush_io → write_many` is the existing hook for step 1. A crash
between 1 and 2 leaves unreferenced segments, which GC removes.

Cost: two round trips per commit. Group commit per transaction group
(`--txg-interval-ms`) amortizes it. On standard S3 expect 50–100 ms
for a synchronous write; S3 Express One Zone brings that to
single-digit milliseconds.

## Ownership and fencing

- **Takeover**: a node creates `manifest/<gen+1>` that names itself as
  owner with `epoch+1` and the same tree roots. If it loses the race,
  someone else (the old owner or another taker) won, and it backs off.
  A node restarting after a crash does the same for its own volumes
  (see Crash handling).
- **Fencing**: the previous owner's next commit fails at step 2. Safety
  needs no clocks and no lock service.
- **Stale reads**: a replaced owner can serve cached reads until it
  notices. To bound this, an owner stops serving a volume if it has not
  confirmed it still holds the log head within a time limit `T`, and a
  taker waits `T` plus a margin after the old owner's heartbeat stops
  before taking over. This depends on clock rate, not on synchronized
  clocks: each side measures elapsed time on its own monotonic clock.
- **Planned moves**: the old owner flushes, then writes a final
  manifest with `successor` set. The successor takes over immediately,
  with no wait.

This replaces the `flock` + lease-block protocol (R6) for object-backed
volumes. File-backed images keep the existing mechanism.

## Readers and garbage collection

Readers never conflict with the writer: a reader opens manifest N and
sees a frozen, consistent tree. Reader/writer locking is not needed.
The only hazard is GC deleting an object a reader still needs.

- **Pins**: a reader (read replica, backup, fsck, replicate) writes
  `pins/<node-id>` with the generation it is using and refreshes it. A
  pin whose node heartbeat has stopped expires.
- **GC rule**: the owner deletes a segment only when all of these hold:
  it has no live blocks in a committed manifest; no snapshot references
  it (already covered by tree refcounts); no pin is at or below the
  generation where it died; and a minimum delay has passed. The
  existing two-generation deferred-free window (R3) carries over.
- **Crash safety**: the owner records the deletion list in a manifest
  before deleting, then deletes; a restart resumes the list.
- **Replaced owners**: a delete is not protected by a conditional
  write, so a replaced owner might still be deleting. That is safe:
  block numbers are never reused, so anything dead in a committed
  manifest stays dead in every later one.
- **Orphans**: segments uploaded but never committed. The owner lists
  `seg/<older epochs>/` above the committed high-water mark and deletes
  them after the delay.
- **Read replicas** follow the manifest log. This is the existing
  read-only mode (R7), with "reload the superblock" replaced by "list
  for a newer manifest".

### Compaction

A segment that is mostly dead wastes space but cannot simply have its
live blocks moved: snapshots share blocks, and moving a block would
mean rewriting every tree that points to it.

Instead, block numbers stay stable. The owner rewrites the segment as
a smaller sparse object (a header listing which block offsets are
present, then only the live blocks) under a new key, and records
`segno → new key` in the manifest's override table. Tree pointers and
snapshots are untouched. The old object is deleted through the normal
GC rule.

## Global namespace and routing

- **Namespace map**: `cluster/ns/<gen>` is a write-once log of the
  junction table (path → volume id). It is small and changes rarely.
  Nodes poll it. It replaces the static `--referrals` file and the
  `cownfs-shard` map file.
- **Routing**: every node serves the namespace root and all junctions.
  A LOOKUP that crosses a junction returns `NFS4ERR_MOVED`, and
  `fs_locations` names the owner — the existing `referrals.rs` path.
  Clients can mount any node (DNS round-robin or a virtual IP).
- **Owner lookup**: the volume's manifest head is authoritative. Nodes
  cache volume → owner as a hint. A stale hint sends the client to a
  node that knows it is not the owner and refers again, so routing
  corrects itself.
- **Filehandles** must carry the volume id, so any node can recognize
  a handle for a volume it does not own and answer `NFS4ERR_MOVED`.
  Open question: what the current handle encodes has not been checked.
- **Controller**: one node holds the controller role, elected through
  `cluster/ctl/` with the same create-if-absent rule. It watches node
  heartbeats, assigns volumes to nodes and triggers takeovers. The
  controller only decides placement; a wrong or duplicated decision
  cannot break safety, because the manifest log arbitrates.
- **Failover and NFS state**: NFSv4.0 opens and locks are lost when an
  owner dies. The new owner runs a grace period for that volume and
  clients reclaim. Later, the state log (`state_wal.rs`,
  `state_log.rs`) could be stored in the volume to make planned moves
  transparent.

## Crash handling

One rule covers every case: the newest manifest that was successfully
created is the truth, and anything it does not reference is garbage.
Nothing is repaired or replayed.

### Volume owner crashes

1. **Detection.** The node's heartbeat object stops changing. The
   controller notices after `T` plus a margin, measured on its own
   monotonic clock.
2. **Reassignment.** The controller assigns each of the dead node's
   volumes to a live node.
3. **Takeover.** The new owner reads the newest manifest and creates
   the next one, naming itself with `epoch+1`. The volume is exactly
   as of the last commit.
4. **Client recovery.** The new owner runs a grace period for the
   volume so clients can reclaim opens and locks. The old address is
   dead, so clients need another node's address (from `fs_locations`
   or DNS) and are referred from there.

What survives:

- **Committed data.** Anything acknowledged as `FILE_SYNC` or by NFS
  COMMIT is in a manifest.
- **Uncommitted writes are lost.** Clients detect this through the
  changed write verifier (R2) and resend.
- **Crash during commit.** Segments were uploaded but the manifest was
  not created: the commit never happened. The segments are orphans
  under the old epoch and the new owner's GC deletes them.
- **Crash during GC.** The deletion list is in a manifest, so the new
  owner resumes it.

### The owner is slow or partitioned, not dead

The controller cannot tell this from a crash and does the same thing.
If the old owner comes back and tries to commit, its create fails
because that generation exists, and it stops serving the volume.
Before that point it has already stopped serving reads, because it
could not confirm ownership within `T`.

### The same node restarts

A restarted node must take a new epoch for every volume, including
ones whose newest manifest still names it as owner. Its crashed
incarnation may have uploaded segments above the committed high-water
mark under the old epoch; reusing that epoch would reuse those keys.
So "resume" and "takeover" are the same operation: create the next
manifest with `epoch+1`.

If the node restarts before the controller has reassigned its
volumes, it reclaims them this way without waiting for `T`: no other
node can hold them, and the conditional create settles any race with
a takeover that is already under way. This assumes a node id belongs
to at most one running process; starting two servers with the same
id must be prevented (for example by a host-local lock).

### Other roles

- **Controller.** Volumes keep being served; the controller is not on
  the data path. Failover and rebalancing pause until another node
  wins the next entry in `cluster/ctl/`.
- **Reader** (replica, backup, fsck). Its pin expires once its
  heartbeat stops, and GC proceeds.
- **Node serving only referrals.** No state is lost; clients use
  another node.

### Whole-cluster restart

No controller and no owners are alive. The first node up wins the
controller log and assigns volumes as nodes register heartbeats. Each
assigned node takes a new epoch as above. No waiting for `T` is
needed for a volume whose last owner has itself re-registered with a
new incarnation; otherwise the normal wait applies.

### Timing

The outage a client sees after an owner crash is roughly
`T` + margin + takeover + NFS grace period.

| Parameter | Starting value | Notes |
|---|---|---|
| Heartbeat interval | 2 s | One PUT per node per interval |
| `T` (ownership confirmation limit) | 10 s | Owner stops serving past this |
| Margin | 5 s | Covers clock-rate drift and request latency |
| Takeover | about 1 s | One LIST, one GET, one conditional PUT, cache warm-up |
| Grace period | existing `--grace-period-secs` | Usually the largest term |

These are starting values to be measured, not recommendations. A
planned move skips `T` and the margin entirely.

### Not covered

- Client behavior during failover is untested (see Limits and risks).
- Loss or corruption of objects by the store itself. Parent-stored
  checksums detect it; recovery would come from replication or backup.

## Fault model

The design tolerates **crash and partition faults by honest nodes**:
nodes that crash, stall, lose connectivity or act on stale
information, but run correct code. It does not defend against a buggy
or malicious node that holds bucket credentials.

A node does not have to cooperate, or even know it was replaced, to
be stopped from committing. That part is enforced by the store.

### Enforced by the store, no cooperation needed

- **Commits.** A stale node's commit is rejected because the
  generation it tries to create already exists.
- **Stray segment uploads.** A fenced node can keep uploading. The
  segments land under its old epoch, nothing references them, and the
  current owner's GC deletes them after the delay.
- **Late deletes.** A stale node finishing a deletion pass is
  harmless: block numbers are never reused, so anything dead in its
  last committed manifest stays dead.
- **Controller mistakes.** Two nodes assigned the same volume race on
  the conditional create; exactly one wins.

### Relies on the node running correct code

- **Stale reads.** A replaced owner stops serving reads because its
  own timer says so. A node whose clock stalls or drifts badly could
  serve old data past `T`.
- **Write-once.** Segment keys avoid collisions by naming. Without the
  hardening below, nothing stops a faulty node from overwriting or
  deleting any object; deletes are never conditional.
- **Manifest contents.** The store checks only that the generation is
  new. It does not check that the writer was assigned the volume or
  that the tree roots are valid. A buggy node can win a generation and
  commit a bad tree.
- **Unique node ids.** Two processes sharing a node id break the
  restart shortcut in Crash handling.

### Hardening

Adopted as part of the design, because they are cheap:

1. **Conditional create on every upload**, segments included, so an
   overwrite fails even from a faulty node. Where the store allows it,
   a bucket policy requires the condition (S3 supports this), so the
   rule does not depend on the client code. A retried upload that
   finds its own segment already present (the first attempt succeeded
   but the reply was lost) verifies the checksum and treats it as
   success.
2. **Split credentials.** Serving nodes have no delete permission. A
   separate GC role, run by the owner under different credentials or
   as a separate process, does all deleting.

Optional, for deployments that want more:

3. **Versioning or Object Lock** on the manifest prefix, so a bad
   commit or a wrongful delete can be rolled back.
4. **Validation on takeover.** A new owner runs a bounded check of the
   manifest it inherits (roots readable, checksums match, epoch and
   generation consistent) before serving.

### Out of scope

Protection against a malicious node. That would need signed manifests
and per-volume credentials issued at assignment time, so that the
store or the readers can reject a commit from a node that was not
assigned the volume.

## Where metadata lives

Two kinds of metadata scale very differently:

- **File metadata** (inodes, directories, extents) stays in the
  volume's B-trees, inside segments. Only the owner writes it. It never
  passes through a coordination service.
- **Cluster metadata** (namespace map, owners, liveness) grows with
  the number of volumes and nodes, not files.

| Option | Scale limit | Verdict |
|---|---|---|
| Object store conditional writes only | No central bottleneck; heartbeat cost grows with nodes, not volumes | Recommended |
| etcd for cluster metadata, commits in the object store | Fine to roughly 100k volumes; extra dependency; faster failure detection through watches | Optional add-on |
| etcd for every volume's commit pointer | Every commit in the cluster goes through one Raft group (a few thousand writes per second in total) | Only if the store lacks conditional writes |
| All file metadata in a database (JuiceFS / CephFS style) | The database is the ceiling; discards the CoW engine | A different product |

Both logs sit behind one small trait, so the backing can change
without touching the engine:

```rust
trait CasLog {
    /// Create entry `gen` if absent. Err(Exists) means another writer won.
    fn append(&self, gen: u64, bytes: &[u8]) -> Result<(), CasError>;
    /// Newest entry at or after `from`.
    fn head(&self, from: u64) -> io::Result<(u64, Vec<u8>)>;
}
```

The object-store implementation comes first. An etcd implementation
covers stores without conditional writes: data objects stay write-once
with unique names, and only the commit pointer moves to etcd.

Requirement: the store must support conditional create. S3, GCS, Azure
Blob, R2 and MinIO do.

## Limits and risks

- **One volume is capped by one node.** Scaling out means more
  volumes. Splitting a hot volume needs segments shared between
  volumes, which complicates GC; it is a later project.
- **Linux client migration.** The NFSv4.0 client's handling of
  `NFS4ERR_MOVED` on an already-mounted filesystem has historically
  been fragile. Initial referrals at a junction are well supported;
  moving a mounted volume is the risk. Test it in
  `p67_linux_client.rs` before building failover on it.
- **Synchronous write latency** (see Commit).
- **Cost of idle volumes.** Liveness is per node, so idle volumes
  cost nothing to keep owned. Confirming log-head ownership for stale-
  read bounding is a LIST per volume per interval; batch it under one
  prefix listing or relax it for idle volumes.
- **Format change.** Removing the bitmap and superblock slots is a new
  on-disk format for object-backed volumes. File images keep the
  current format; the two diverge below the tree layer.

## Engine changes

| Today | Proposed |
|---|---|
| Dual superblock slots, overwritten | Write-once manifest log |
| Lease block + `flock` | Epoch and owner in the manifest |
| Bitmap allocator, two bitmap areas | Bump allocator; per-segment live counts |
| One object per block | Segments, range GETs, segment cache |
| Static referral file, shard map | Namespace log in the bucket |
| Path-only binaries | `s3://bucket/root/vol-id` URIs |

## Phasing

0. **Store conformance**: verify that the test store (RustFS) and the
   target store implement conditional create, consistent listing and
   range GET (see End-to-end testing).
1. **Volume format**: segment device, bump allocator, manifest log
   with conditional create. Single node. Tests: the existing e2e
   scenario; crash enumeration over PUT boundaries; two writers racing
   on `MemObjectStore` and MinIO, exactly one wins every generation.
2. **GC and pins**: segment deletion, orphan cleanup, read replicas
   following the log, compaction.
3. **Multi-node**: heartbeats, takeover, stale-read bound, planned
   moves. Chaos test: kill and partition owners under load, verify the
   ledger as in T7.
4. **Global namespace**: namespace log, volume id in filehandles,
   referrals from any node, controller and placement, per-volume grace.
   Linux client tests for referral and migration.
5. **Optional**: etcd `CasLog`; state log in the volume; volume split.

Each phase has matching suites in End-to-end testing.

## End-to-end testing

The Compose suite in `e2e/` is the test bed. It already runs RustFS, an
S3-compatible store, under the `object` profile, next to the cownfs
server and two Linux kernel NFS clients. RustFS is the reference store
for these tests: MinIO's community server is archived (see
[object-storage.md](object-storage.md)), and RustFS runs as a single
container with no account or network dependency.

### Prerequisite: store conformance

The design depends on three store behaviors. A conformance test runs
first and gates everything else:

1. **Conditional create**: of N concurrent PUTs with `If-None-Match: *`
   to one key, exactly one succeeds and the rest get a precondition
   failure.
2. **Consistent listing**: a LIST starting after key K returns an
   object as soon as its PUT is acknowledged.
3. **Range GET** returns exactly the requested bytes.

Whether RustFS implements conditional create correctly under
concurrency has not been verified. If it does not, the options are to
test with the etcd `CasLog` in front of RustFS, or to pick another
store for e2e. Decide this before phase 1.

The RustFS image is pinned to a version, not `latest`, so a store
upgrade cannot silently change test results.

### Topology

```
rustfs  +  rustfs-init (creates the bucket)
node-1, node-2, node-3     cownfs-server, all on the same bucket
client-a, client-b         privileged containers, kernel NFSv4.0 client
```

- Each node has its own hostname on the Compose network, so the
  addresses in `fs_locations` resolve from the clients.
- Faults are injected from the runner with Docker itself:
  `kill -s KILL` (crash), `pause` / `unpause` (a stalled node that
  later resumes with stale state), and `network disconnect` (partition
  from the store, the clients, or both).
- `e2e/run.sh --cluster` runs these suites; `--object` keeps running
  the existing single-process object test.

### Suites

| Suite | Phase | What it proves |
|---|---|---|
| Store conformance | 0 | The three behaviors above |
| Single node on a bucket | 1 | The existing smoke, concurrent-writer, `fio`, restart and fsck steps pass with the server on a bucket instead of an image file |
| Commit race | 1 | Two servers started on one volume: exactly one wins each generation, the other stops serving |
| Space reclamation | 2 | After deleting files and snapshots, the object count returns to a bound; orphans from a killed commit disappear after the delay; a pinned reader keeps its segments |
| Owner crash | 3 | `kill -9` the owner under write load: another node takes over, clients continue, every write acknowledged as `FILE_SYNC` is present (ledger check, as in T7) |
| Stalled owner | 3 | `pause` the owner, let another node take over, `unpause`: the old owner's next commit is rejected, it stops serving, and no client read returns data older than the takeover |
| Partition | 3 | Disconnect the owner from the store only: it stops serving within `T`; disconnect it from clients only: no takeover happens |
| Referral | 4 | A client mounts node-1 and walks into a volume owned by node-2 |
| Planned move | 4 | Move a mounted volume between nodes during I/O; records what the Linux client does on `NFS4ERR_MOVED` |
| Whole-cluster restart | 4 | Stop all nodes, start them in a different order: all volumes come back with new epochs and intact data |

### Invariants checked after every suite

- **fsck** of each volume, read from the bucket, is clean.
- **Write-once audit**: no key was written twice. With bucket
  versioning on, every key has exactly one version; if RustFS
  versioning is not usable, the audit reads the store's request log
  instead.
- **One manifest per generation**, with epochs that never decrease.
- **No leftover garbage**: no unreferenced segment older than the GC
  delay.

### What this does not cover

- A single-container RustFS has no realistic latency and never fails
  partially. Slow-store and store-error cases are covered below the
  NFS layer by fault injection on `MemObjectDevice`.
- Behavior on the production store. Run the conformance test and the
  single-node suite against the real target (for example AWS S3)
  before relying on it.
- The macOS NFS client; the Compose clients are Linux only.

### CI

The conformance and single-node suites run on pull requests once phase
1 lands. The multi-node suites start as nightly jobs, since they need
privileged containers and take minutes, and move to pull requests when
they are stable.
