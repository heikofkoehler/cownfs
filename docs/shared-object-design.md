# Shared Object Storage Design: Write-Once Objects, Multi-Node, Global Namespace

Date: 2026-12-05. Status: all phases merged, see
[shared-object-plan.md](shared-object-plan.md). The text says "planned" or
"not built" where a part is missing: split credentials, a check of the
volume at takeover, a cache on disk, reads of parts of a segment, and some
test suites. What comes next is in
[federation-readiness-plan.md](federation-readiness-plan.md) and
[volume-scale-design.md](volume-scale-design.md).
How to use object volumes: [README](../README.md#object-backend). It follows a
prototype with one object per block, [object-storage.md](object-storage.md).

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
  shards of image files).
- NFSv4.1 / pNFS.

## Summary

Every object is write-once. A single primitive — "create this object
only if it does not exist" (`If-None-Match: *` on S3; `PutMode::Create`
in the `object_store` crate) — serves as commit, lock and fencing.

A **volume** is one churnfs filesystem. Each volume has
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
<root>/vol/<vol-id>/copy/<epoch:08x>/<gen:016x>-<segno:016x>-<n:08x>
                                                write-once; compacted copy of a segment
<root>/vol/<vol-id>/state/<gen:020>             NFS state of a planned move; deleted once read
<root>/vol/<vol-id>/pins/<node-id>              reader pin (generation in use)
<root>/cluster/ns/<gen:020>                     write-once; namespace map
<root>/cluster/ctl/<gen:020>                    write-once; controller election + placement
<root>/cluster/nodes/<node-id>                  heartbeat
<root>/cluster/members                          live nodes, written by the controller
```

The names `page/` and `pack/` below a volume are reserved for the paged
segment table and for small commits packed together. Nothing writes them yet.

The heartbeats, the pins and the table of nodes are the only objects that are
overwritten.
They carry no filesystem state; losing one costs availability, never
correctness. (They can be made write-once too, as numbered objects, at
the cost of extra cleanup.)

## Volume format

The exact bytes of every object are in [storage-layout.md](storage-layout.md).

### Segments and block addresses

- A segment is a fixed number of 4 KiB blocks: 512 blocks = 2 MiB. The
  number is in the manifest.
- Block numbers are append-only and never reused. Block `n` lives in
  segment `n / 512` at offset `n % 512`. No block → segment index is
  needed, and tree pointers stay plain `u64` block numbers.
- The allocator is a bump pointer. An object volume has no free-space
  bitmap; image files keep theirs.
- The segment key includes the writer's epoch. A replaced writer that
  is still uploading can never collide with the new owner's segments.
  The manifest holds a short range table (`first segno → epoch`) so a
  reader can derive any segment's key.
- A read that misses the cache fetches the whole segment. The cache is in
  memory and holds 256 segments. Metadata and file data share segments.
- Planned: reads of parts of a segment with range GETs (item 5.4 of the
  [work items](federation-work-items.md)), and separate segments for
  metadata and file data, because their lifetimes differ and metadata is
  read far more often (item 5.6).

### Manifest

The manifest replaces the dual superblock slots and the lease block.
Each one is self-contained, so only the newest is needed to open a
volume:

- generation, ownership epoch, owner node id and the session of its process
- name of the volume and its uuid
- tree roots (inodes, directories, extents, snapshots)
- next inode, snapshot and block number; segment epoch range table
- live-block count of every segment that has live blocks
- segment override table (see Compaction)
- deferred-free queue, dead segments and GC intent
- the older epochs that may have left orphans
- timestamp high-water mark and change counter (see POSIX semantics)
- logical size limit, blocks in use and quota usage, for `statvfs` and quotas
- optional `successor` node id (see Planned moves under
  [Ownership and fencing](#ownership-and-fencing))

The lists per segment make the manifest grow with the volume. A paged table
of segments is to replace them ([volume-scale-design.md](volume-scale-design.md),
section 7). Its module, `segtable.rs`, exists but is not used yet.

Finding the head: LIST `manifest/` starting after the last known
generation. S3 listing is strongly consistent. An owner does not list any more
once it knows the head: it asks for the next generation by name.

### Commit

1. Upload new segments (parallel PUTs, bounded concurrency, each with
   create-if-absent; see Fault model).
2. Create `manifest/<gen+1>` with create-if-absent.
3. On success the transaction group is durable. On "already exists",
   the node has been replaced: stop serving the volume, drop dirty
   state, return errors to clients.

A crash between 1 and 2 leaves unreferenced segments, which GC removes.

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

- **Pins**: a read replica writes
  `pins/<node-id>` with the generation it is using and refreshes it. A
  pin carries the time when it ends, 5 minutes ahead. A reader renews it
  long before; the pin of a crashed reader runs out. `churnfs-fsck` writes no
  pin. Backup and replication tools for object volumes do not exist yet.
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
- **Orphans**: segments and copies uploaded but never committed. The
  manifest lists the older epochs that may have left some, each with its
  committed high-water mark: a segment number, and a generation for the
  copies. The owner lists only what is above it, once after the delay and
  once 30 minutes after the epoch ended, for uploads that were still under
  way; then the next commit drops the epoch. The entry says when the epoch
  ended and whether it was searched once, so short ownerships do not start
  the searches again. At most 64 epochs are listed. An owner deletes its own
  abandoned copies through the deletion list. What is left or arrives later
  is found by `churnfs-fsck --delete-orphans`, which lists the whole volume.
- **Read replicas** follow the manifest log. This is the existing
  read-only mode (R7), with "reload the superblock" replaced by "list
  for a newer manifest".

### Compaction

A segment that is mostly dead wastes space but cannot simply have its
live blocks moved: snapshots share blocks, and moving a block would
mean rewriting every tree that points to it.

Instead, block numbers stay stable. The owner rewrites the segment as
a smaller sparse object (a header listing which block offsets are
present, then only the live blocks) under a new key, which is never used
again, and records
`segno → new key` in the manifest's override table. Tree pointers and
snapshots are untouched. The old object is deleted through the normal
GC rule.

## Global namespace and routing

- **Namespace map**: `cluster/ns/<gen>` is a write-once log of the
  junction table (path → volume id). It is small and changes rarely.
  Nodes poll it. It takes the place of the static `--referrals` file and the
  `churnfs-shard` map file, which remain for shards of image files.
- **Routing**: every node serves the namespace root and all junctions.
  A LOOKUP that crosses a junction returns `NFS4ERR_MOVED`, and
  `fs_locations` names the owner — the existing `referrals.rs` path.
  Clients can mount any node (DNS round-robin or a virtual IP).
- **Owner lookup**: the volume's manifest head is authoritative. A node
  reads it when a client asks for the volume, remembers the owner for a
  few seconds as a hint, and refers clients to it if it is in the table of
  live nodes, `cluster/members`. It looks up the address of the owner's name
  itself, since a name can lead elsewhere on another machine.
  A stale hint sends the client to a node that knows it is not the owner
  and refers again, so routing corrects itself.
- **Filehandles** must carry the volume id, so any node can recognize
  a handle for a volume it does not own and answer `NFS4ERR_MOVED`.
  The handle already carries it: `[magic][volume uuid][inode][gen]`;
  the namespace root has a handle of its own (see the plan, phase 4).
- **Controller**: one node holds the controller role, elected through
  `cluster/ctl/` with the same create-if-absent rule. It watches node
  heartbeats, writes the table of live nodes, assigns volumes to nodes
  and triggers takeovers. The other nodes watch only its heartbeat. The
  controller only decides placement; a wrong or duplicated decision
  cannot break safety, because the manifest log arbitrates.
- **Failover and NFS state**: NFSv4.0 opens and locks are lost when an
  owner dies. The new owner runs a grace period for that volume and
  clients reclaim. A planned move stores the NFS state in the volume
  for the successor, so clients keep their opens and locks and no
  grace period runs (plan 5b).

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
process may have uploaded segments above the committed high-water
mark under the old epoch; reusing that epoch would reuse those keys.
So "resume" and "takeover" are the same operation: create the next
manifest with `epoch+1`.

The new process cannot know that the old one is dead: it may be paused,
or run on another host under the same id. So the manifest and the
heartbeat name the process (a random session), and the new process waits
like any other taker: it replaces the heartbeat, with `If-Match`, only
once that says `stopped` or has not changed for `T` plus the margin.
After that the old process has stopped serving and can never confirm
itself again, so its volumes are free at once. If the heartbeat keeps
changing, the id is in use and the new process does not start.

### Other roles

- **Controller.** Volumes keep being served; the controller is not on
  the data path. Failover and rebalancing pause until another node
  wins the next entry in `cluster/ctl/`.
- **Read replica.** Its pin runs out after 5 minutes, and GC proceeds.
- **Node serving only referrals.** No state is lost; clients use
  another node.

### Whole-cluster restart

No controller and no owners are alive. The first node up wins the
controller log and assigns volumes as nodes register heartbeats. Each
assigned node takes a new epoch as above. No waiting for `T` is
needed for a volume whose last owner stopped cleanly. A node that
crashed waits before it registers again, and its volumes are then free
at once; otherwise the normal wait applies.

### Timing

The outage a client sees after an owner crash is roughly
`T` + margin + takeover + NFS grace period.

| Parameter | Default | Flag | Notes |
|---|---|---|---|
| Heartbeat interval | 2 s | `--heartbeat-ms` | One PUT per node per interval |
| `T` (ownership confirmation limit) | 10 s | `--stale-ms` | Owner stops serving past this |
| Margin | 5 s | `--stale-margin-ms` | Covers clock-rate drift and request latency |
| Takeover | about 1 s expected | | One LIST, one GET, one conditional PUT, cache warm-up |
| Grace period | 90 s | `--grace-period-secs` | The largest term |

The defaults are starting values, not measured ones. A
planned move skips `T` and the margin entirely.

### Not covered

- The Linux client is tested through crashes and planned moves in the
  nightly e2e suite, the macOS client is not (see Limits and risks).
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
- **Unique node ids.** The store refuses the heartbeats of all but one
  process of a node id. That the others then stop serving is up to their
  own timers, as for any replaced owner. A copy of a running virtual
  machine has the same session: both copies take the heartbeats of the
  other for their own.

### Hardening

Part of the design, because they are cheap:

1. **Conditional create on every upload**, segments included, so an
   overwrite fails even from a faulty node. Where the store allows it,
   a bucket policy requires the condition (S3 supports this), so the
   rule does not depend on the client code. A retried upload that
   finds its own segment already present (the first attempt succeeded
   but the reply was lost) verifies the checksum and treats it as
   success.
2. **Split credentials** (not implemented yet). Serving nodes have no
   delete permission. A separate GC role, run by the owner under
   different credentials or as a separate process, does all deleting.

Optional, for deployments that want more:

3. **Versioning or Object Lock** on the manifest prefix, so a bad
   commit or a wrongful delete can be rolled back.
4. **Validation on takeover** (planned, item 3.26 of the
   [work items](federation-work-items.md)). A new owner runs a bounded
   check of the manifest it inherits (roots readable, checksums match, epoch
   and generation consistent) before serving. Today it only checks that the
   manifest itself can be decoded.

### Out of scope

Protection against a malicious node. That would need signed manifests
and per-volume credentials issued at assignment time, so that the
store or the readers can reject a commit from a node that was not
assigned the volume.

## POSIX semantics

The design changes where blocks are stored and who owns a volume, not
how files and directories behave. Inside one volume, behavior should
equal the file backend's. The differences are at volume boundaries
and during failover. How compliant the current engine is has not been
measured here; this section covers only what the object design adds
or removes.

### Unchanged inside a volume

- **Namespace operations.** Rename, link, unlink and truncate stay
  atomic; they commit as one manifest instead of one superblock write.
- **Read-after-write.** One owner serves all reads and writes of a
  volume, so clients see a single consistent state.
- **`fsync` and `O_SYNC`.** The reply waits for the manifest to be
  created. Correct, but each sync costs a commit (see Commit).
- **Unlinked-but-open files.** The NFS client renames the file; the
  rename is committed in the tree and survives failover.
- **Existing NFS limits** are unaffected: close-to-open caching between
  clients, no ACLs, `AUTH_SYS` only.

### Volume boundaries

- **Rename and hard link across volumes fail with `EXDEV`.** POSIX
  allows this between filesystems, and each volume is one. `mv` falls
  back to copy and delete, which is not atomic.
- **Inode numbers are unique only per volume.** Each volume reports
  its own filesystem id, so `(st_dev, st_ino)` stays unique.
- **Junctions.** Renaming or removing a junction directory is refused
  over NFS; the namespace changes only through the namespace log.

### Failover

- **Opens and byte-range locks are lost when an owner crashes.**
  Clients reclaim them in the grace period, as after any NFS server
  reboot. A client that misses the grace period loses its lock.
- **Lock grants are not fenced by the store.** A replaced owner could
  grant a lock until its timer stops it. Safety rests on the takeover
  wait being longer than `T` (see Fault model).
- **I/O stalls during the outage.** Hard mounts block; soft mounts
  return `EIO` to applications.

### Rules the design adds

1. **Timestamps never decrease across owners.** Each manifest carries
   the highest timestamp the volume has issued. An owner assigns
   `max(clock, high-water mark)`. Without this, a new owner with a
   slower clock would issue `mtime`/`ctime` values in the past, which
   breaks tools such as `make`.
2. **The NFS change attribute never takes a value twice.** Otherwise
   clients keep stale caches. The volume has one counter, and every
   inode that a change touches gets the next number. Each manifest
   carries the next number to give out. An operation stores the new
   numbers before its first other change: if it stops halfway because the
   volume is full, clients still see that something changed.
   An owner can crash after it gave out numbers that no manifest knows,
   so its successor starts at `max(counter + 2^30, clock in
   nanoseconds)`, and no owner gives out more than 2^30 numbers beyond
   its last commit: then changes fail until one lands.
   The clock per change does not work: two changes can fall in one tick,
   and it can be set back. A counter that continues from the last
   manifest does not either: it repeats the numbers lost in a crash. The
   step alone covers any number of crashes. The clock on top covers a
   volume that was rolled back to an older manifest.
3. **Read replicas serve only read-only mounts and snapshots.** They
   lag the owner, so they would break read-after-write between
   clients. They never appear in `fs_locations` for a writable volume.
4. **Free space is synthesized.** An append-only block space on a
   bucket has no natural "disk full". Each volume has a configured
   logical size; `statvfs` reports that size minus live blocks, and
   `ENOSPC` is returned when live blocks reach it. Per-UID quotas work
   as today. Space held only by snapshots or by garbage awaiting
   collection counts against the bucket, not against the volume's
   free space as clients see it.
   Making a file smaller takes new tree nodes first. On a full volume it
   can end with `ENOSPC` after a part: the file is then shorter, but not
   as short as asked for. Each commit gives back what is gone, so a
   client that tries again gets further.
   Create, link, rmdir and a rename that replaces no file need all their
   tree nodes up front: `ENOSPC` means that nothing changed. A delete of
   a file, or a rename over one, can still stop halfway (item 3.31 of
   the [work items](federation-work-items.md)).

5. **Whoever introduces an inode flag also keeps old builds from
   writing.** The commit that first sets a new flag also writes a
   write-critical manifest section (tag bit `0x4000`), or an `ro_compat`
   bit for an image. An old build then opens the volume read-only. The
   check of the flags in each inode is only the second line of defence: a
   build that is about to change an inode with a flag it does not know
   refuses that change and every later change and commit.

### Verification

The `users` mode of the e2e suite runs the same operations on ext4 and on
churnfs through a kernel client, on an image file and on object volumes, and
compares the results. The test `p87_change_attr.rs` checks the change
attribute. A complete POSIX test suite such as pjdfstest is planned (item 4.3
of the [work items](federation-work-items.md)).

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

The logs of the volumes and of the cluster sit behind one small trait, so the
backing can change without touching the engine. Its main part (`caslog.rs`;
the rest reads single entries and trims old ones):

```rust
trait CasLog {
    /// Create entry `gen` if absent. Err(Exists) means another writer won.
    fn append(&self, gen: u64, bytes: &[u8]) -> Result<(), CasError>;
    /// Newest entry at or after `from`, or None if there is none.
    fn head(&self, from: u64) -> io::Result<Option<(u64, Vec<u8>)>>;
}
```

There are two implementations: one in the object store, and one in etcd for
stores without conditional create. With etcd the data objects stay write-once
with unique names, and only the logs move to etcd.

Requirement: the store must support conditional create (or etcd takes its
place), and conditional replace for heartbeats. The tests run on RustFS.
Other stores, AWS S3 among them, are not tested yet.

## Limits and risks

- **One volume is capped by one node.** Scaling out means more
  volumes. The split that exists copies a directory into a new volume
  (plan 5c). It is to be replaced by branches: a branch shares the segments
  of its volume, so nothing is copied (planned, see
  [volume-scale-design.md](volume-scale-design.md)).
- **One volume per node.** A cluster node serves at most one volume today.
  Many volumes per node are planned
  ([federation-readiness-plan.md](federation-readiness-plan.md)).
- **Client migration.** The NFSv4.0 client's handling of
  `NFS4ERR_MOVED` on an already-mounted filesystem has historically
  been fragile. The e2e suite moves a mounted volume under write load with
  the Linux kernel client. macOS clients are not tested automatically.
- **Synchronous write latency** (see Commit).
- **Cost of idle volumes.** The owner confirms that it still holds the head
  of the log with two HEAD requests per volume and heartbeat interval. So the
  cost of a node grows with its volumes. Item 3.26 of the
  [work items](federation-work-items.md) removes these requests.
- **Two formats.** Object volumes have no bitmap and no superblock slots.
  Image files keep both; the two formats differ below the tree layer.

## What differs from image files

| Image file | Object volume |
|---|---|
| Dual superblock slots, overwritten | Write-once manifest log |
| Lease block + `flock` | Epoch, owner and session in the manifest |
| Bitmap allocator, two bitmap areas | Bump allocator; per-segment live counts |
| Blocks at fixed places in one file | Segments of 512 blocks, segment cache |
| Static referral file, shard map | Namespace log in the bucket |
| Named by a path | Named by a URI, `s3://bucket/root/vol-id` |

## Phasing

All phases are merged. The [plan](shared-object-plan.md) has their steps and
what was built differently.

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
5. **Optional**: etcd `CasLog`; NFS state handed over in a planned move;
   volume split by copying.

Each phase has matching suites in End-to-end testing.

## End-to-end testing

The Compose suite in `e2e/` is the test bed ([README](../e2e/README.md)). It
runs RustFS, an S3-compatible store, next to the churnfs
servers and two Linux kernel NFS clients. RustFS is the reference store
for these tests: MinIO's community server is archived (see
[object-storage.md](object-storage.md)), and RustFS runs as a single
container with no account or network dependency.

### Prerequisite: store conformance

The design depends on four store behaviors. A conformance test runs
first and gates everything else:

1. **Conditional create**: of N concurrent PUTs with `If-None-Match: *`
   to one key, exactly one succeeds and the rest get a precondition
   failure.
2. **Consistent listing**: a LIST starting after key K returns an
   object as soon as its PUT is acknowledged.
3. **Range GET** returns exactly the requested bytes.
4. **Conditional replace**: a PUT with `If-Match` succeeds only if the
   object still has that ETag. Heartbeats need it.

`crates/churnfs-object/tests/conformance.rs` checks these through the
`object_store` crate, the same client the engine uses:

| Test | What it checks |
|---|---|
| `create_is_refused_when_object_exists` | A second create fails with "already exists"; the body is unchanged |
| `concurrent_create_has_exactly_one_winner` | 32 writers create one key at once with 256 KiB bodies, 20 rounds: one success per round, every other writer is refused, the stored body is the winner's |
| `listing_sees_acknowledged_puts_in_order` | After each of 100 PUTs, a listing that starts after the previous key returns exactly the new key; the full listing is complete and sorted |
| `range_get_returns_requested_bytes` | 4 KiB ranges at the start, middle and end of a 1 MiB object |
| `update_requires_current_version` | Compare-and-swap on the ETag |

More tests check the calls of the `Bucket` trait, on the in-memory store and
on S3:

| Test | What it checks |
|---|---|
| `etags_agree_between_calls` | Create, overwrite, HEAD and GET return the same ETag; a GET with the known ETag returns "unchanged" |
| `listed_etags_agree_with_other_calls` | A listing returns the same ETags and sizes as PUT and HEAD, and only a replaced object's ETag changes |
| `list_meta_reads_every_page` | A listing with ETags of 1,100 objects is complete |
| `replace_requires_the_current_version` | A replace (`If-Match`) with an old ETag or on a missing object is refused and changes nothing |
| `concurrent_replace_has_exactly_one_winner` | 8 writers replace one version at once: one success, the stored body is the winner's |
| `equal_content_brings_an_old_etag_back` | Equal bytes have equal ETags, so every replace must write different content |
| `generated_content_is_stored_exactly` | Blocks of generated content are stored byte for byte, and a difference of one bit gives another ETag |
| `delete_many_deletes_all_and_only_the_given_keys` | Batch delete of 1,100 keys, 50 of which never existed |

`e2e/run.sh --object` runs it against RustFS before the engine test.
Under plain `cargo test` it skips when no store is reachable; set
`CHURNFS_MINIO_REQUIRED=1` to make it mandatory.

They run against `rustfs/rustfs:1.0.7`, a single node, in the pull request
checks and in the nightly e2e run. An earlier manual run with
`curl` gave the same result with 48 concurrent 2 MiB creates over 40
rounds. This covers one RustFS version on one node; it says nothing
about a multi-node RustFS deployment. If a store fails the test of the
conditional create, the fallback is the etcd `CasLog` in front of it.

The RustFS image is pinned to a version, not `latest`, so a store
upgrade cannot silently change test results.

### Topology

```
rustfs  +  rustfs-init (creates the bucket)
toxiproxy                  between the nodes and rustfs; slows the store down
node-1, node-2, node-3     three churnfs-servers on one volume
ns-1, ns-2, ns-3           three churnfs-servers with --cluster on a namespace
client-a, client-b         privileged containers, kernel NFSv4.0 client
```

- Each node has its own hostname on the Compose network, so the
  addresses in `fs_locations` resolve from the clients.
- Faults are injected from the runner with Docker itself:
  `kill -s KILL` (crash), `pause` / `unpause` (a stalled node that
  later resumes with stale state), and `network disconnect` (partition
  from the store, the clients, or both).
- `e2e/run.sh --object` runs the steps with one server on a bucket,
  `--cluster` those with three nodes on one volume, and `--namespace` those
  with a namespace of several volumes.

### Suites

The POSIX suite is not built as described; the `users` mode covers a part of
it. The commit race is the test `p72_commit_race.rs`, not a step of `e2e/`.
All other suites exist.

| Suite | Phase | What it proves |
|---|---|---|
| Store conformance | 0 | The four behaviors above |
| Single node on a bucket | 1 | The existing smoke, concurrent-writer, `fio`, restart and fsck steps pass with the server on a bucket instead of an image file |
| Commit race | 1 | Two servers started on one volume: exactly one wins each generation, the other stops serving |
| Space reclamation | 2 | After deleting files and snapshots, the object count returns to a bound; orphans from a killed commit disappear after the delay; a pinned reader keeps its segments |
| Owner crash | 3 | `kill -9` the owner under write load: another node takes over, clients continue, every write acknowledged as `FILE_SYNC` is present (ledger check, as in T7) |
| Stalled owner | 3 | `pause` the owner, let another node take over, `unpause`: the old owner's next commit is rejected, it stops serving, and no client read returns data older than the takeover |
| Partition | 3 | Disconnect the owner from the store only: it stops serving within `T`; disconnect it from clients only: no takeover happens |
| POSIX | 1, 3 | A POSIX test suite (for example pjdfstest) through the kernel client gives the same results on the file backend and on a bucket; timestamps and the change attribute never decrease across a takeover |
| Referral | 4 | A client mounts node-1 and walks into a volume owned by node-2 |
| Planned move | 4 | Move a mounted volume between nodes during I/O; records what the Linux client does on `NFS4ERR_MOVED` |
| Whole-cluster restart | 4 | Stop all nodes, start them in a different order: all volumes come back with new epochs and intact data |

### Invariants checked at the end of a run

- **fsck** of each volume, read from the bucket, is clean.
- **One manifest per generation**, with epochs that never decrease.
- **No leftover garbage**: no unreferenced segment older than the GC
  delay (the object and cluster runs).
- **Write-once audit** (planned, item 3.28 of the
  [work items](federation-work-items.md)): no key was written twice. With
  bucket versioning on, every key has exactly one version; if RustFS
  versioning is not usable, the audit reads the store's request log
  instead.

### What this does not cover

- A single-container RustFS never fails partially. One step of the cluster
  run delays every answer of the store by 80 ms; store errors are covered
  below the NFS layer by fault injection on the in-memory store.
- Behavior on the production store. Run the conformance test and the
  single-node suite against the real target (for example AWS S3)
  before relying on it.
- The macOS NFS client; the Compose clients are Linux only.

### CI

The store tests of `churnfs-object` and the server test
`p70_object_volume_server.rs` run on pull requests against RustFS (job "Object
store (RustFS)" in `.github/workflows/pr.yml`). Everything that needs a kernel
client, so also the single-node steps, runs every night
(`.github/workflows/e2e.yml`): these jobs need privileged containers and take
minutes. They are to move to pull requests when they are stable.
