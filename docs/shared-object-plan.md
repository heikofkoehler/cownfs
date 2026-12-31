# Shared object storage — implementation phases

Date: 2026-12-05. Status: done. All phases (1a–5c) are merged.

Plan for [shared-object-design.md](shared-object-design.md). Each item below
was one reviewable PR. Design phase 1 ("volume format") was too large for one
PR, so it is split into 1a–1e.

This is a record of the work. The items say what was planned, and "done as"
says what was built then. Where a later change made that text wrong, a note
starting with "Since then" says so. The current state is in the design, in
[architecture.md](architecture.md) and in
[garbage-collection.md](garbage-collection.md). The work that follows is in
[federation-readiness-plan.md](federation-readiness-plan.md).

## What the code looked like before phase 1

- Data blocks are written to the device at `write()` time and may be
  rewritten **in place** while they are in `txg_allocated` (same txg).
  B-tree nodes go out at `flush_all()` via `write_many`.
- The P1 three-phase commit (`prepare_sync` / `write_sync` /
  `finish_sync`) runs `dev.sync()` **without** the Fs write lock, so
  writes of txg N+1 can reach the device while txg N is being synced.
- The bitmap allocator is wired through alloc, free, deferred-free
  rotation, `check()`, snapshot pinning, `free_blocks` and both bitmap
  areas. Replacing it is the biggest engine change.
- `MemObjectStore` has no conditional create, list or delete.

## Two design points settled up front (they shape 1b and 1d)

1. **Partial segments.** A commit seals the open segments: the bump
   pointer jumps to the next 512-block boundary, and the segment object
   holds only the blocks up to the seal (segment objects are variable
   length, ≤ 2 MiB). Block numbers are 64-bit and append-only, so the
   skipped numbers cost nothing. Alternative (re-uploading a growing
   segment under a new key) breaks write-once naming.
2. **Seal point = `commit_async`.** The engine tells the device "seal
   everything below block X" under the write lock; `sync()` uploads only
   sealed segments. Blocks written by txg N+1 during N's sync land in
   new, unsealed segments, so in-place rewrites within a txg stay
   legal. The device rejects any write to a block in an uploaded
   segment (a loud bug check, never expected).

## Design phase 1 — volume format (single node)

**1a. Store primitives + manifest log** (no engine changes) — done
- `churnfs-object`: an internal `ObjectStore`-style abstraction with
  `put_create` (create-if-absent), `get`, `get_range`, `list_after`,
  `delete`; implemented for `MemObjectStore` (gaining conditional
  create, ordered listing, delete, fault/latency hooks) and for S3 via
  `object_store` (`PutMode::Create`, `list_with_offset`).
- Key layout module (`vol/<id>/manifest/<gen:020>`,
  `seg/<epoch:08x>/<segno:016x>`, `pins/`, `cluster/…`).
- `CasLog` trait as in the doc (`append`, `head`) + object-store impl.
- `Manifest` struct + versioned, checksummed codec with every field the
  doc lists (generation, epoch, owner, roots, next block, epoch range
  table, live counts, override table, deferred-free/GC intent,
  timestamp HWM, change counter, logical size, blocks in use,
  successor). Fields for later phases are encoded but unused.
- Tests: codec roundtrip + corruption rejected; head-finding; two (and
  N) writers racing on one gen — exactly one wins every generation, on
  `MemObjectStore` and on RustFS (skips without a store, like
  conformance). `e2e/run.sh --object` runs them.

**1b. Segment device** — done
- `SegmentDevice: BlockDevice` over the store + an epoch:
  block n → segment n/512; writes buffer in memory; `seal(below)` +
  `sync()` upload sealed segments with create-if-absent and bounded
  concurrency; a retried upload that finds its own object verifies the
  checksum and counts as success; reads via range GET with an LRU
  segment cache; segment key derived from the epoch range table.
- Same fault injection / recorder hooks as the other devices.
- Tests at device level (mem + RustFS): roundtrip, seal/upload,
  rewrite-after-upload rejected, retry idempotency, cache.
- Built differently: a cache miss fetches the whole segment, not a range.
  Range reads are item 5.4 of the
  [work items](federation-work-items.md).

**1c. Allocator abstraction (refactor, no behavior change)** — done
- Pull the bitmap allocator behind an `Allocator` trait in
  `churnfs-core` (alloc, alloc_hint, deferred free, rotate on commit,
  free count, check support). File images keep today's format and pass
  the whole existing suite unchanged.
- Done as `churnfs_core::space`: `SpaceMap` is the bitmap of an image or
  the bump allocator of an object volume.

**1d. Object volumes in the engine** — done
- Bump allocator (separate metadata and data segment streams, per-
  segment live counts, logical-size `ENOSPC`, synthesized `statvfs`).
- `Fs::format_volume` / `Fs::open_volume(store, vol_id, node_id)`:
  open = read head, create gen+1 with epoch+1 (resume == takeover);
  commit = seal + upload + `CasLog::append`; `Exists` → fenced: drop
  dirty state, every later op returns an error.
- Timestamp high-water mark and change counter persisted in the
  manifest (POSIX rules 1–2). `check()` for object volumes.
- No flock / lease block for object volumes; file images untouched.
- Tests: the existing object e2e scenario on the new format; crash
  enumeration over PUT boundaries (generalize `crash_enum` to object
  ops); two `Fs` racing on one volume — exactly one wins each gen, the
  loser is fenced; restart takes a new epoch and never reuses keys.
- Built differently: there is one stream of segments, which metadata and
  data share. Separate ones are item 5.6 of the
  [work items](federation-work-items.md).

**1e. Binaries + e2e on a bucket** — done
- `s3://bucket/root/vol-id` URIs in churnfs-server, mkfs, fsck (creds
  from env); server option to serve an object volume.
- e2e: "single node on a bucket" (smoke, concurrent writers, fio,
  restart, fsck with the server on RustFS) and "commit race" (two
  servers on one volume). Pin the RustFS image version. CI runs
  conformance + single-node on PRs.
- Done as: `churnfs_object::uri` (`VolumeUri`, `connect` from `AWS_*`
  env). The server takes the volume over as `--node-id` (default the
  hostname); a fenced server exits with status 3. CI's "Object store
  (RustFS)" job runs the object tests and `p70_object_volume_server`
  (mkfs, two server processes on one volume, fsck) without kernel
  mounts; `e2e/run.sh --object` runs the kernel-client suites against a
  server on a bucket and the takeover race.

## Later design phases

- **2 GC and pins**: 2a deletion list in manifest + segment GC + orphan
  cleanup; 2b pins + read replicas following the log; 2c compaction
  (sparse segments + override table). e2e "space reclamation".
  - 2a done as `churnfs_object::gc`. Manifests carry `dead_segments`
    (segno, generation and time of death); a dead segment moves to the
    `gc_intent` deletion list after `min_generations` (≥ 2) and
    `min_delay`, is deleted after that manifest commits, and leaves the
    list in a later commit only once its delete succeeded, so a new
    owner resumes it. Orphans: older-epoch segments the epoch map does
    not use, deleted once seen for the delay; newer epochs are never
    touched. Old manifests are trimmed lowest first behind
    `keep_manifests` and `manifest_min_age`; an owner that has not
    committed for half that age verifies its previous generation still
    exists after each create, so a stalled owner cannot reuse a trimmed
    generation. An idle volume commits (rate-limited) while GC work is
    due. fsck audits segment objects against the manifest. The server
    runs the sweeps in a background thread (`--gc-delay-secs` for tests).
    Since then (item 3.14): the orphan search lists only the end of each
    older epoch, twice after it ended; see `churnfs_object::gc`.
  - 2b done as `churnfs_object::pins` and `churnfs_object::replica`. A
    reader writes `pins/<node>` (`Bucket::put`, the one overwritten
    object kind) naming the lowest generation it reads, with an expiry
    (default 5 min, renewed at a third). The owner keeps a segment that
    died after the lowest live pin and never trims a manifest at or
    above it; a malformed pin protects everything. A `ReadReplica`
    pins, opens the head read-only, and on refresh opens the newer
    generation, swaps it in, then moves its pin. `churnfs-server
    --read-only s3://…` is a replica that follows the log every second.
    Pins still expire by time, not by heartbeat.
  - 2c done as `ObjectVolume::compact`. A sealed segment with at most
    `compact_live_percent` (default 25) of its blocks live, and with at
    least 64 blocks to win, is rewritten
    as a sparse copy `copy/<epoch>/<gen>-<segno>-<n>` (`cowsps01` trailer,
    presence bitmap, crc over body and trailer) holding the blocks
    reachable at the last generation; block numbers do not change. The
    next commit points the override table at the copy, records how many
    blocks it holds (`compacted`: a copy is compacted again only once
    enough of those died) and retires the old object (`retired`), which
    GC deletes under the same generation, delay and pin rules as a dead
    segment. The owner pins its own generation while it walks the
    trees. A copy written but never committed is an orphan for the next
    owner. Copies are made only when the walk and the live count agree;
    this caught `reachable_blocks` missing extents stored in internal
    extent-tree nodes (also used by incremental backup and restore),
    fixed here. Compactions run one at a time, and a copy queued twice
    (read the manifest while a commit applied it) is dropped without
    being deleted: the cluster e2e lost live copies that way.
- **3 Multi-node**: 3a heartbeats + stale-read bound `T`; 3b takeover +
  planned moves; 3c `--cluster` e2e (3 nodes, kill/pause/partition,
  ledger check).
  - 3a done as `churnfs_object::liveness`. Each node overwrites
    `cluster/nodes/<node>` every interval (`cowhb1 <node> <session>
    <seq> live|stopped`). A liveness round starts at `t0`, beats, and then
    checks that no newer generation of each owned volume exists (and that
    its own still does, so trimming cannot hide one); only if the beat
    succeeded do those volumes count as confirmed at `t0`. An owner
    answers only within `T` of its last confirmation (`NFS4ERR_DELAY`
    otherwise) and exits 3 once a round or commit finds it was replaced.
    A taker waits until the owner's heartbeat has not changed for
    `T + margin` on its own clock, then takes over from exactly the
    generation it examined (`open_volume_at`), so losing a race means
    waiting for the winner. No wait for
    an owner that stopped cleanly (final `stopped` beat), or one that
    never beat (mkfs). `churnfs-server` on an owned volume is therefore
    a standby until the volume is free; `--force-takeover` skips the
    wait for its owner; `--heartbeat-ms`, `--stale-ms`, `--stale-margin-ms` (defaults
    2 s, 10 s, 5 s). Since then: the round first checked and then beat;
    item 3.6 turned that around, and a taker reads the heartbeat again after
    its takeover. Since item 3.11 of the
    [work items](federation-work-items.md) a heartbeat replaces only the one
    the process wrote before (`If-Match`), so a node ID has one process, and
    a restart after a crash waits like any other taker.
  - 3b done as `ObjectVolume::begin_handoff`. `POST /handoff?to=<node>`
    on the admin port (`--admin-addr`, default 127.0.0.1 and the NFS
    port + 1000) stops
    serving, and the next commit names the successor in the manifest;
    the owner then beats `stopped` and exits 0. The named successor
    takes over without waiting (`Free::Successor`); any other node
    still waits `T + margin`. A failed handoff commit is undone
    (`cancel_handoff`) and the owner serves again.
  - 3c done as `e2e/run.sh --cluster` (`--cluster-only` skips the
    single-node suites): three nodes on one bucket, the store reachable
    only on its own network. Owner `kill -9` under a write ledger (every
    acknowledged fsync survives the takeover, which takes at least
    `T + margin`), a paused owner (replaced, answers nothing stale after
    resuming, exits 3), a partition from the store (stops serving within
    `T`, fenced on return), a partition from the clients only (no
    takeover), a planned move (no wait), then fsck: no missing segment,
    contiguous log, epochs never decrease. `CHURNFS_TRACE_DELETES=1`
    logs every object a node deletes.
- **4 Global namespace**: 4a volume id in filehandles + `NFS4ERR_MOVED`
  from any node; 4b namespace log + controller/placement; 4c per-volume
  grace; referral / planned-move / whole-cluster-restart e2e.
  - 4a: filehandles already carried the volume uuid (`[magic][fs
    uuid][inode][gen]`). In cluster mode (`churnfs-server --cluster
    s3://bucket/root`) every node serves one synthetic root (handle
    magic `CWNS` + a namespace id derived from the cluster root, the
    same on every node) listing a junction per volume. The junction of
    the volume a node owns leads into it (LOOKUPP from its root leads
    back). Any other junction, and any handle of a volume the node does
    not serve, is an absent filesystem (RFC 7530 §8.4.3): LOOKUP and
    PUTFH succeed, GETATTR of `fsid`/`fs_locations`/`mounted_on_fileid`
    answers the owner and `/<junction>`, every other op returns
    `NFS4ERR_MOVED`. That is the sequence the Linux client follows. The
    root is read-only. `FATTR4_FS_LOCATIONS` was 32 (mimetype); it is
    24, encoded in attribute order. `NFS4ERR_MOVED` was 87; it is
    10019 (Linux mapped 87 to EREMOTEIO). What the Linux client needs
    to follow a referral: `fl_root` naming the junction (`/a`), a
    GETATTR that asks for its whole attribute set plus `fs_locations`
    answered with just the absent-filesystem attributes (as knfsd
    does), and `NFS4ERR_DELAY` on LOOKUP, not on that GETATTR, while
    no owner is known (the client retries only the former).
  - 4b as `churnfs_object::namespace` and `churnfs_nfs::cluster`.
    `cluster/ns/<gen>` holds the junction table (`churnfs-mkfs
    --junction NAME`), `cluster/ctl/<gen>` the controller's decisions.
    Every node runs a round each heartbeat; only the
    controller (or a node replacing a dead one) appends. Placement:
    at most one volume per node; keep assignments to live nodes, else
    prefer the volume's current owner, else the first free live node.
    A node's agent takes over the volume assigned to it (waiting like a
    standby, giving up if it is reassigned meanwhile), swaps it in for
    a placeholder, and hands it off when it is assigned elsewhere
    (`POST /move?volume=V&to=N` on any node's admin port). A node that
    handed off or was fenced exits and restarts fresh. Referrals name
    the manifest's owner (or successor) if it is a live node,
    resolved to an address; otherwise clients get `NFS4ERR_DELAY`.
    Since then: only the controller reads all heartbeats, and it writes the
    live nodes to the table `cluster/members`, which the others read. A
    manifest is read for a referral only when a client asks, and by the
    controller only for a volume to be placed. A served volume sits in a slot
    of its own, and a takeover runs in its own thread.
  - 4c: the grace period starts when a node takes a volume over, and
    the stale-read bound applies to the volume only (the root is
    always served). Whole-cluster restart needs nothing extra: the
    controller log keeps assignments, a node that owned a volume takes
    it back as a restart, others wait `T + margin`. Heartbeats list the
    volumes the process holds: a live owner whose heartbeat does not
    list the volume (it restarted and was placed elsewhere) frees it at
    once; without this the new assignee waited forever for a heartbeat
    that never stops. Safe because a volume is served only after a
    liveness round confirmed its head, which fences a node that had not
    listed it yet. A taker lists the volume from before its takeover
    commit, so a second taker never reads the new manifest beside a
    heartbeat that does not list it (it would take the volume straight
    back).
  - Tests: `p71_cluster_namespace` (in-process nodes on a memory bucket:
    root listing, own junction, referral, foreign handles, planned move
    without waiting, whole-cluster restart) and `e2e/run.sh
    --namespace` (three nodes, the Linux client walking referrals, a
    move under a write ledger, restart in another order, fsck).
- **5 Optional**: etcd `CasLog`, state log in the volume, volume split.
  - 5a: `churnfs_object::etcd`. `EtcdCasLog` keeps entry `gen` of a log
    at `dir` as the etcd key `<prefix>/<dir>/<gen:020>`, created by a
    transaction comparing its create revision with 0; it speaks etcd's
    JSON gateway over HTTP/1.1, so no gRPC stack. `CHURNFS_ETCD=http://
    host:2379` (and `CHURNFS_ETCD_PREFIX`, default `churnfs`) puts every
    log of the process there: manifests, namespace, controller. Data
    objects stay in the store; with `CHURNFS_S3_CONDITIONAL=0` (only
    allowed together with etcd) the store needs no conditional writes:
    segments are created by check-then-put, safe because only the
    owner of an epoch writes its segment names. Entries are capped at
    1 MiB (etcd's request limit is 1.5 MiB). A volume made with etcd
    is not found without it. Tests: `tests/etcd.rs` (with an etcd) and
    `e2e/run.sh --namespace-only --etcd`.
  - 5b: a planned move hands the NFS state over in the volume. The
    owner stops serving the volume (clients get `NFS4ERR_DELAY`), writes
    every confirmed client, open and lock (`StateManager::
    export_records`) to `vol/<id>/state/<gen>`, `gen` being the
    generation of the manifest naming the successor, then commits that
    manifest. The successor imports the records before it serves and
    runs no grace period: clientids and stateids stay valid (each
    cluster process has a random server id, so imported ids never
    collide with its own). Without the object (a crash takeover, or the
    put failed) clients reclaim in a grace period as before. Not
    covered: a CLOSE or LOCK already past the serving check when the
    owner stops serving may miss the export. Tests: `p71` (RENEW and
    CLOSE on the new owner with the old ids), state unit tests, and
    the namespace e2e checks the successor took the state.
  - 5c: `churnfs_object::split`, `churnfs-mkfs s3://.../NEW --split-from
    VOL --path DIR [--junction NAME]`. A split copies: it reads VOL at
    its newest committed generation (the owner keeps serving) and
    writes DIR's tree (directories, files, symlinks, hard links, modes,
    owners, times) into the new volume, whose root DIR becomes; the
    junction makes the controller place it. Volumes never share
    segments, so GC stays per volume; the cost is the copy and the
    space. The source directory stays; switching clients over and
    removing it is the operator's step. Writes after the source's last
    commit are not in the copy. Tests: `tests/split.rs` and the
    namespace e2e (split `/a/proj` to `/c`, read through a referral,
    fsck). It stays until item V4.10 replaces it: volumes will be divided
    by branching, which copies nothing.
