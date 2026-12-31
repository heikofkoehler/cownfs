# Shared Object Storage Design: Write-Once Objects, Multi-Node, Global Namespace

Date: 2026-12-05. Status: built. This document holds the **reasons and rules** of
object volumes and the cluster. The text says "planned" or "not built" where a part
is missing: split credentials, a check of the volume at takeover, a cache on disk
and reads of parts of a segment.

| Question | Document |
|---|---|
| How do I use it? | [README](../README.md#object-backend) |
| How do the parts work together today? | [architecture.md](architecture.md) |
| Which objects are there, and what is in them? | [storage-layout.md](storage-layout.md#the-object-volume) |
| How is space freed? | [garbage-collection.md](garbage-collection.md#7-object-volumes) |
| How is it tested with kernel clients? | [e2e](../e2e/README.md) |
| What comes next? | [plan.md](plan.md), [volume-scale-design.md](volume-scale-design.md) |
| How was it built? | [history.md](history.md#phases-of-the-object-volumes) |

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

The keys of all objects are listed in
[storage-layout.md](storage-layout.md#keys-of-a-volume). Two rules matter here:

- Everything that holds filesystem state is **write-once**: manifests, segments,
  compacted copies, and the logs of the namespace and the controller.
- Only four kinds of objects can be overwritten: the heartbeats, the pins, the table
  of nodes, and the NFS state that is handed over in a planned move (`state/<gen>`,
  when a failed move is tried again). They carry no filesystem state; losing one
  costs availability, never correctness. Without the handed-over state, clients
  reclaim their opens and locks in a grace period. (These objects can be made
  write-once too, with a number in the name, at the cost of extra cleanup.)

## Volume format

### Segments and block addresses

- A segment is a fixed number of 4 KiB blocks: 512 blocks = 2 MiB. The
  number is in the manifest.
- Block numbers are append-only and never reused. Block `n` lives in
  segment `n / 512` at offset `n % 512`. No block → segment index is
  needed, and tree pointers stay plain `u64` block numbers.
- The allocator is a bump pointer. An object volume has no free-space
  bitmap; image files keep theirs.
- A commit closes its last segment, however few blocks it holds, and the next
  one starts at the next multiple of 512. Going on with an open segment would
  mean uploading it again, and no key is written twice. Numbers are plentiful:
  the limit is 2^50 blocks.
- The segment key includes the writer's epoch. A replaced writer that
  is still uploading can never collide with the new owner's segments.
  The manifest holds a short range table (`first segno → epoch`) so a
  reader can derive any segment's key.
- A read that misses the cache fetches the whole segment. The cache is in
  memory ([architecture](architecture.md#storage-backends)). Metadata and file
  data share segments.
- Planned: reads of parts of a segment with range GETs (item 5.4 of the
  [plan](plan-items.md)), and separate segments for
  metadata and file data, because their lifetimes differ and metadata is
  read far more often (item 5.6).

### Manifest

The manifest replaces the dual superblock slots and the lease block. Each one
holds all there is to know about the volume, so only the newest is needed to open
it. Its sections are listed in [storage-layout.md](storage-layout.md#the-manifest).

The lists per segment make the manifest grow with the volume. A table in pages is to
replace them ([volume-scale-design.md](volume-scale-design.md), section 7). Its
module, `segtable.rs`, exists but is not used yet.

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
  `pins/<node-id>` with the generation it is using. A pin carries the
  time when it ends. A reader renews it long before; the pin of a crashed
  reader runs out. `churnfs-fsck` writes no pin. Backup
  and replication tools for object volumes do not exist yet.
- **GC rule**: the owner deletes a segment only when all of these hold:
  it has no live blocks in a committed manifest; no snapshot references
  it (already covered by tree refcounts); no pin is at or below the
  generation where it died; and a minimum delay has passed. The
  existing two-generation deferred-free window (R3) carries over. The
  values are in [garbage-collection.md](garbage-collection.md#7-object-volumes).
- **Crash safety**: the owner records the deletion list in a manifest
  before deleting, then deletes; a restart resumes the list.
- **Replaced owners**: a delete is not protected by a conditional
  write, so a replaced owner might still be deleting. That is safe:
  block numbers are never reused, so anything dead in a committed
  manifest stays dead in every later one.
- **Orphans**: segments and copies uploaded but never committed. No commit
  can name them any more once a new owner has taken over, so the new owner may
  delete them. The manifest lists the older epochs that may have left some,
  each with the point up to which its uploads are accounted for, and with the
  time it ended. So a search lists only a small part of the volume, and
  short ownerships do not start it again.
- **Read replicas** follow the manifest log. This is the existing
  read-only mode (R7), with "reload the superblock" replaced by "list
  for a newer manifest".

### Compaction

A segment that is mostly dead wastes space but cannot simply have its
live blocks moved: snapshots share blocks, and moving a block would
mean rewriting every tree that points to it. The numbers that are used today are in
[garbage-collection.md](garbage-collection.md#7-object-volumes).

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
  A LOOKUP of a junction succeeds; the next operation on a volume that
  another node owns returns `NFS4ERR_MOVED`, and `fs_locations` names the
  owner. Clients can mount any node (DNS round-robin or a virtual IP).
- **Owner lookup**: the volume's manifest head is authoritative. A node
  reads it when a client asks for the volume, remembers the owner for a
  few seconds as a hint, and refers clients to it if it is in the table of
  live nodes, `cluster/members`. It looks up the address of the owner's name
  itself, since a name can lead elsewhere on another machine.
  A stale hint sends the client to a node that knows it is not the owner
  and refers again, so routing corrects itself.
- **What the Linux client needs** to follow a referral, found by trying: LOOKUP
  of the junction succeeds; a GETATTR that asks for all its attributes and
  `fs_locations` gets only those that an absent filesystem has, not an error;
  the root path in `fs_locations` names the junction (`/a`); and while no owner is
  known, `NFS4ERR_DELAY` comes as the answer to LOOKUP, because the client does
  not repeat that GETATTR.
- **Filehandles** must carry the volume id, so any node can recognize
  a handle for a volume it does not own and answer `NFS4ERR_MOVED`.
  The handle already carries it: `[magic][volume uuid][inode][gen]`;
  the namespace root has a handle of its own.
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
  grace period runs.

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
   the next one, naming itself with `epoch+1`. It creates exactly the
   generation after the one it examined, never "the newest plus one": else it
   could take the volume from an owner that has just committed. The volume is
   exactly as of the last commit.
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
- **Read replica.** Its pin runs out, and GC proceeds.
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
`T` + margin + takeover + NFS grace period. The values and their flags are in
[architecture.md](architecture.md#timing). A planned move skips `T` and the
margin entirely.

### Not covered

- The Linux client is tested through crashes and planned moves in the
  nightly e2e suite, the macOS client is not (see Limits and risks).
- Loss or corruption of objects by the store itself.
  [Checksums](storage-layout.md#checksums) detect corruption; recovery would
  come from replication or backup.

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
   [plan](plan-items.md)). A new owner runs a bounded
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
   tree nodes up front: `ENOSPC` means that nothing changed. All but
   rmdir ask for more than they need, so that an rmdir still fits after
   them and a volume full of names can be emptied. A delete of
   a file, or a rename over one, can still stop halfway (item 3.31 of
   the [plan](plan-items.md)).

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
of the [plan](plan-items.md)).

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
  (`churnfs-mkfs --split-from`). It is to be replaced by branches: a branch shares the segments
  of its volume, so nothing is copied (planned, see
  [volume-scale-design.md](volume-scale-design.md)).
- **One volume per node.** A cluster node serves at most one volume today.
  Many volumes per node are planned ([plan.md](plan.md)).
- **Client migration.** The NFSv4.0 client's handling of
  `NFS4ERR_MOVED` on an already-mounted filesystem has historically
  been fragile. The e2e suite moves a mounted volume under write load with
  the Linux kernel client. macOS clients are not tested automatically.
- **Synchronous write latency** (see Commit).
- **Cost of idle volumes.** The owner confirms that it still holds the head
  of the log with two HEAD requests per volume and heartbeat interval. So the
  cost of a node grows with its volumes. Item 3.26 of the
  [plan](plan-items.md) removes these requests.
- **Two formats.** Object volumes have no bitmap and no superblock slots.
  Image files keep both; the two formats differ below the tree layer.

## Tests

The suites that run servers, a store and kernel clients are described in
[e2e](../e2e/README.md), which also says how to run the store tests alone. The race of
two servers for each commit is the test `p72_commit_race.rs`.

### Prerequisite: store conformance

The design depends on four store behaviors:

1. **Conditional create**: of N concurrent PUTs with `If-None-Match: *`
   to one key, exactly one succeeds and the rest get a precondition
   failure.
2. **Consistent listing**: a LIST starting after key K returns an
   object as soon as its PUT is acknowledged.
3. **Range GET** returns exactly the requested bytes.
4. **Conditional replace**: a PUT with `If-Match` succeeds only if the
   object still has that ETag. Heartbeats need it.

`crates/churnfs-object/tests/conformance.rs` checks them, through the same client
that the engine uses, and also that all calls agree on the ETag, that long listings
are complete, and that a batch delete deletes only what it was given. One thing to
know from it: equal bytes have equal ETags, so every replace must write
different content.

It runs against `rustfs/rustfs:1.0.7`, a single node, on every pull request and
every night. The version is pinned, so that an upgrade of the store cannot change
test results unnoticed. The pull request checks also run a server on a bucket
(`p70_object_volume_server.rs`). If a store fails the test of the conditional
create, etcd can hold the logs instead.

### What the tests do not cover

- A store on several nodes, or one that fails in part. A single RustFS container
  does neither. One step of the cluster run delays every answer of the store by
  80 ms; errors of the store are injected below the NFS layer, on the store in
  memory.
- The store used in production. Run the conformance test and the suite for a
  single node against the real target (for example AWS S3) before relying on it.
- The macOS NFS client: the Compose clients are Linux only.
