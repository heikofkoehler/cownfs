# Volumes by the million: scale, snapshots and branches

Date: 2026-12-30. Status: accepted by the owner on the same day (decisions 9 to 15
of the [plan](plan.md#owner-decisions)). Changed on 2027-01-01 for hundreds of
thousands of volumes per node and for home nodes (decisions 17 and 18), for replies
from a log on the node's disk (decision 20, [local log design](local-log-design.md)), and for
checkpoints and forks with `mkdir` (decision 21, section 6). Of the steps in
[section 9](#9-what-each-step-proves), V1.1, V1.2, V1.3 and V1.5 are merged.
Everything else is planned: closed volumes, snapshots in cluster mode, branches and
namespace volumes do not exist yet.

This document holds the reasons, and what each step has to prove. The order of work
and its state are in the plan, notes for the implementer in
[plan-items.md](plan-items.md).

The core idea of ChurnFS is one global namespace holding millions, later
billions, of NFS volumes, where taking a snapshot of a volume or branching it
takes less than a second. Today a node serves one volume, every node reads every
junction, and snapshots are refused in cluster mode. This document says how to
get from here to there.

**How to read it.**

- The parts called "Today" describe commit `794dc33`, and so do all file and line
  numbers. Later the large files were split (`engine.rs` into `engine/`,
  `server.rs` into `server/`). A paragraph that starts with **Since then** says
  what has changed.
- Figures marked *est.* are arithmetic or judgement, not measurements. Nothing
  was run for this document.
- "Plan" means [plan.md](plan.md), and numbers such as 3.8 are its items. How this
  design changed the plan is told in git (section 10 of this file at `f11c9ce`).

## 1. Summary

| Topic | Today | Recommendation |
|---|---|---|
| Volumes per node | One, always open, checked every 2 s | Hundreds of thousands open at the same time (decision 17), most of them at rest. A volume nobody uses closes, and is then only objects in the bucket |
| Ownership check | Per volume | Per node: one heartbeat, written with compare-and-swap, covers all open volumes |
| Namespace | One flat text object read by every node | The namespace is made of ChurnFS volumes. A junction is a directory entry, at any depth |
| Placement | A controller assigns every volume, one log for all | A volume opens on one of a few home nodes of the host that asks for it. The controller watches nodes, not volumes |
| Snapshots | Refused in cluster mode; cost grows with the volume | One commit, whatever the size; managed per volume through the cluster |
| Branches | None; a split copies the data | A new volume that starts from a snapshot and shares its segments. Only the volume that wrote a segment may delete it |
| Idle cost | Grew with nodes × volumes; now fixed per node, plus 2 requests per open volume | Fixed per node, zero per closed volume |

Three rules carry the design:

1. **Nothing may loop over the volumes of a node, and no volume has a thread or a
   timer.** Work per volume happens because someone uses that volume or because it
   left work behind.
2. **No object lists all volumes.** What must be found by name is in the
   namespace, what must be found by ID is under the volume's own key.
3. **Only a volume's owner deletes the volume's segments.** Sharing never needs a
   counter that two owners update.

### Targets

Goals to test for, not results. The plan has more, with the way each one is
measured ([scale targets](plan.md#scale-targets)): requests of an idle node, first
access to a closed volume, snapshots, branches and large volumes.

| Quantity | Target |
|---|---|
| Volumes in one namespace | 1 million on RustFS, 1 billion in a simulated store |
| Background requests per node | The same for 0 and 250,000 open idle volumes, and for 1,000 and 1 million volumes in the cluster |
| Open volumes per node | 250,000, of which 2,500 are busy: at most 16 KB for each one at rest (9 KB measured without its threads), and a fixed budget for the busy ones. All figures: [density](plan.md#density) |
| Takeover after a node crash | Each volume when next asked for, no loop over all of them |

## 2. Many volumes per node

### Today

- A node "owns at most one volume": `crates/churnfs-nfs/src/cluster.rs:4`, one
  `owned` field (`:119`). Assigning a second volume frees the first
  (`Control::reassign`, `crates/churnfs-object/src/namespace.rs:293-300`).
- The server has one filesystem (`Shared.fs`,
  `crates/churnfs-nfs/src/server.rs:146`), one write verifier (`:184`) and one
  grace period (`state.rs:437`). Opens and locks are keyed by inode number alone
  (`state.rs:45`, `:57`), and so are the throttles per file
  (`throttle.rs:81-83`). Two volumes with the same inode number would share
  locks.
- Losing or handing over the volume ends the process
  (`bin/churnfs-server.rs:991-1005`).
- An open volume costs, even when idle:
  - 2 GET per 2 s for the ownership check (`ObjectVolume::check_head`,
    `crates/churnfs-object/src/volume.rs:356`, called from
    `liveness.rs:265-291`); one of them downloads the whole manifest;
  - a thread that lists every segment and every pin each minute (`volume.rs:624`,
    `:439`, `:589`; interval in `gc.rs:71`);
  - a segment cache of up to 512 MiB (`segment.rs:80`, 256 × 2 MiB) and up to
    10,000 nodes for each of four trees (`churnfs-core/src/store.rs:371`).
- A volume never closes. There is no state between "owned" and "gone".

**Since then:** opens, locks and throttles are keyed by volume uuid and inode,
and a served volume sits in a slot of its own (`slot.rs`, item 4.12). The
ownership check is two HEAD requests, without the manifest (3.6). An idle volume
lists nothing (3.14). All volumes of a process share one segment cache (3.12). A
node can have [up to 1,000 volumes](architecture.md#several-volumes-on-a-node) (4.13).

### States of a volume

```
          first access                    no use for an hour
 closed ───────────────▶ opening ──▶ open ───────────────────▶ closing ─┐
   ▲                                  │ node dies                       │
   │                                  ▼                                 │
   │                        owned by a dead session                     │
   └──────────── "released" manifest ◀──────────────────────────────────┘
```

A closed volume is not known to any node. A volume whose owner died stays as it
is, at no cost, until someone asks for it.

An open volume is **busy** or **at rest**. After 5 minutes without a request it
gives up its trees and caches and keeps its manifest, its owner and the opens and
locks of its clients (V2.8). That leaves about 9 KB. Going back needs no request
(one GET if the manifest was too large to keep) and under 0.1 ms, and then 1 to 3
GETs for the first file.

### Ownership check: options

| Option | Requests per round | Judgement |
|---|---|---|
| A. Per volume, made cheaper (plan item 3.6) | 2 per open volume | 10,000 open volumes need 10,000 requests/s. Good up to a few hundred |
| B. One ownership log per node, all its volumes in it | 1 | A volume then changes logs when it moves; two places say who owns it |
| **C. One lease per node; the volume's manifest names the lease** | 1 per node | Constant. The manifest log stays the only truth on ownership |

**Recommended: C.**

- A process start creates a **session**: a random ID and its own object
  `cluster/session/<node>/<session>`. It replaces the heartbeat object. It no
  longer lists volumes (until item 4.16 it does, for the controller).
- The owner rewrites it every 2 s with a **conditional PUT** (`If-Match` on the
  version it wrote before). The `Bucket` trait has this call since item 3.2.
- A beat that started at `t0` and succeeded confirms **all** volumes of the node
  as of `t0`. They may serve reads until `t0 + T`, as today.
- To take volumes from a node, someone must first **break** its session: watch
  the object stand still for `T + margin`, then replace it with "broken" by
  `If-Match` on exactly the version that was watched. Either the owner's next
  beat or the break succeeds, never both. An owner whose beat is refused stops
  serving everything and starts a new session.
- The takeover manifest records the session. A volume is free if its newest
  manifest says "released" or names this node as successor (a planned move), or
  if the session it names is broken, stopped or missing. Nobody needs a list of
  who holds what, and a node that restarted cannot be confused with its earlier
  process. Session objects are deleted only after they are broken or stopped, and
  `If-Match` on a missing object fails, so a paused owner cannot revive one.
- If a beat's answer is lost, the owner reads the object back. It sends the next
  beat only after it knows the result of this one. Every beat has a new sequence
  number, so no two versions have equal contents and equal ETags.

**What this does not change:** writes are fenced by the manifest log as today. A
commit after a takeover loses the conditional create, whatever the session says.
The session only bounds stale *reads*.

> **Found while reading, and closed by item 3.6: a short window for stale
> reads.** An owner that was paused longer than `T + margin` resumes. It checks
> the manifest head, and the head is still its own. A taker has just read the
> heartbeat for the last time and now creates the takeover manifest. Then the
> owner's heartbeat PUT succeeds, and the owner counts itself confirmed from
> before the takeover. It could serve old data until its next round, about 2 s,
> while the new owner accepted writes. Writes were not at risk. Two changes closed
> it: the owner checks the head *after* its beat succeeded, and the taker reads
> the heartbeat once more *after* its takeover manifest and, if it changed, waits
> a full `T + margin` before serving. The session lease (item 3.26) closes it
> without either.

### Opening and closing

**Open on demand.** The first request for a closed volume answers `NFS4ERR_DELAY`
and starts the open in the background, because requests on one connection run one
after the other (`serve_connection`, `server.rs:3011`). The client retries by
itself. Opening needs: find the head (LIST + GET), one PUT for the takeover, and
the tree roots (up to 4 GET), est. 0.1-0.5 s. A volume last held by another
session needs that session's object too, and the wait if it is not yet broken.

**Close when idle.** A volume closes when it has had no request for an hour (at rest
it costs only memory, while closing and opening it costs about 10 requests),
no client holds an open or a lock on it, and nothing is dirty. The owner first
**stops serving** it, then commits a last manifest with the flag **released**.
After that any node may take the volume at once, without looking at a session.

If the answer to that PUT is lost, the owner does not know whether the volume is
still its own, and its session would not tell it. So the volume stays stopped,
and the owner sends the identical manifest again until the result is known, as
`cancel_handoff` (`volume.rs:306`) does today. Only then may it serve again.

When the node reaches its limit of open volumes, it closes the volume unused for
longest that meets the same conditions. If there is none, it answers
`NFS4ERR_DELAY` or refers the client to the next node in the ranking of its host
(section 4).

Clients keep their filehandles across a close. A handle names the volume, inode
and generation, and none of these change.

**Listing must not open anything.** `ls` on a directory of a million volumes may
not open a million volumes. READDIR answers a junction from the junction alone,
with the volume's `fsid` and `NFS4ERR_MOVED` as `rdattr_error`, as it already
does for volumes of other nodes (`ns_exec.rs:470`). Linux does not follow a
junction for a plain `stat` or `ls -l`, only when a path goes through it
([F3](plan-items.md#answers-of-411a)). `find /` does open every volume it
walks into, also with `-xdev`; the limit and the idle close keep that bounded.

### What the server has to change

- A table from volume uuid to a **slot** (filesystem, gate, verifier, grace
  period). Every request finds its slot by the uuid in the filehandle. These are
  plan items 4.12 and 4.13.
- NFS state, throttles, handover and grace keyed by (volume, inode): items 4.4,
  4.10 and 4.12. The reworked `state.rs` must use this key from the start.
- Losing one volume drops one slot, not the process: item 4.14.
- One segment cache, one node cache, one upload pool and one background
  scheduler per process, each with a budget: items 3.12 and 4.15. The segment
  cache is keyed by the volume that *wrote* the segment, so that a thousand
  branches of one image share one cached copy.

Without the life cycle (open on demand, close, released), "several volumes per
node" would mean a fixed set.

### 250,000 open volumes

Measured on 2027-01-01 with up to 250,000 small volumes in one process, on an
in-memory store. The targets, and today's values, are in the
[plan](plan.md#density).

- **Memory is not the obstacle.** An idle open volume takes 9 KB. The busy 1% decide
  how much a node needs: one that reads 5,000 files keeps 8 MB. Hence one budget for
  all volumes (4.15), and memory that is given back at rest (V2.8).
- **Two threads per volume are.** 4,000 idle volumes keep 7.5 cores busy. Commits and
  cleaning go to a fixed number of threads and a queue (4.19).
- **So are lists and loops over all volumes.** The list in the session object would
  have 8 MB and be written every 2 s. `/metrics` would have 370 MB. Items 4.16
  and 4.21 remove them. (Every change that started at the root looked at every volume,
  which took 105 ms, until 4.13.)
- **A stop must not touch each volume.** The session that says `stopped` frees them
  all with one PUT. A "released" manifest is only for a volume that closes while its
  node goes on. With the local log a stop also commits the volumes that changed in the
  last minute.
- **A crash concerns many.** Opening a volume elsewhere takes about 9 requests, so
  2 million for all. Only volumes that are asked for are opened, a node limits how
  many it opens at once, and those with a waiting client come first. One watcher per
  silent session serves all volumes that wait for it (V2.2).

### Garbage of closed volumes

A closed volume can leave garbage: dead segments whose delay has not passed, or
uploads of a crashed owner.

- On close, an owner with unfinished work writes a small marker
  `cluster/due/<day>/<volume>`. A volume without unfinished work writes none. A clean
  stop closes no volume; the node writes one object per day,
  `cluster/due/<day>/<node>-<session>`, with the list of its volumes that have some.
- Once a day the controller lists the days that are due and hands the volumes to
  nodes with room. They open the volume, clean up and close it.
- The search for orphaned uploads runs once for each epoch that did not end cleanly,
  30 to 90 minutes after its end, whoever owns the volume then (4.19). Item 3.14
  limits it to the keys above the last committed segment.
- Garbage of a volume whose owner crashed and which nobody opens again stays
  until then. The controller writes no marker for it, because it does not know
  which volumes the session held. A slow audit (one LIST page per second walks a
  billion keys in 12 days) finds these. It costs money, not correctness.

## 3. The namespace

### Today

- One object holds a line of text per volume (`Namespace`,
  `crates/churnfs-object/src/namespace.rs:58`), about 60-100 bytes. Every change
  rewrites it all (`update`, `:154`); every node reads all of it.
- An entry has no hard limit, but a million volumes make an object of about 80 MB,
  rewritten per change and read by every node.
- The log is never trimmed: only `volume.rs:597` calls `trim_below`. Finding the
  newest entry lists the whole log (`caslog.rs:135`). Every node does this in
  every round, for the control log too, so an idle cluster pays more with every
  change ever made.
- One level of names: a junction is `/<name>` (`ns_exec.rs:136`).
- Lookups scan the list (`ns_exec.rs:117`). READDIR copies the whole table for
  each call, and a cookie is a position in the list (`ns_exec.rs:470`), so an
  added name shifts the listing.

**Since then:** the controller trims both logs to the newest 100 entries and at
least one day, and a node asks for the next entry by name and lists only at the
start (item 3.4). The table itself, its scan and its cookies are unchanged until
item 3.15.

### Options

| Option | For | Against |
|---|---|---|
| A. Split the log by hash into N shards | Small step | Every node still holds every name; a listing merges N shards; one level |
| B. One object per name (`cluster/ns/<dir>/<name>`) | Creating and finding a name costs one request at any size | A listing returns names only, so each entry needs a GET for its volume; no atomic rename; no owners or modes; no snapshot of the namespace |
| **C. Namespace volumes: a junction is a directory entry in a ChurnFS volume** | Any depth, paged listing, atomic rename, owners and modes, snapshots, one format to check and back up | Readers on every node must follow the volume; new inode type |
| D. External database | Known to scale | A second system to run, back up and keep consistent with the bucket |

**Recommended: C.** AFS showed that mount points inside volumes scale to a
global namespace. We already have the B-tree, the commit log, fencing and
read-only replicas. Options A and B would rebuild parts of a filesystem beside
the filesystem.

### Design

- **Junction**: a new inode type that holds the uuid of the target volume. An
  inode record is 128 bytes, of which 57-63 and 84-127 are unused; 88-103 are
  meant for the uuid (`churnfs-core/src/engine/mod.rs`).
- **The root is a volume.** Directories in it are ordinary directories. A
  junction may lead to a data volume or to another **namespace volume**, so
  `/org/team/project/branch` can cross as many as needed.
- **Size.** A junction takes about 130 bytes in the
  [directory tree](benchmark.md#directories), and about 300 with its inode (est.).
  One namespace volume can hold a million junctions in 0.3 GB of tree, read by page. A
  billion volumes are then about 1,000 namespace volumes. How to divide them is
  the administrator's choice; nothing in the format fixes it.
- **Changes go to the owner.** Over NFS, namespace volumes are read-only. Create,
  branch, rename and remove are admin calls that any node accepts and forwards to
  the owner of that namespace volume. Changes that arrive together share a
  commit, so thousands of new volumes per second need about ten commits (est.).
  Clients do not create volumes here with `mkdir`; a fork is made in its parent
  (section 6).
- **Every node serves reads from a replica.** A node follows a namespace volume
  only while its clients use it, with one GET per interval for the next
  generation. Today `replica.rs:98` opens a new filesystem for each generation
  and loses all caches; it must keep them (item 7.3). This is safe because block
  numbers are never reused.
- **Freshness.** A replica may be 2 s behind. Before it answers "no such name" it
  checks for a newer generation once, so that a volume just created through node
  A is found through node B. Many misses at once share one check.
- **"Not found" must mean "no newer".** The next generation is also missing if it
  was written and trimmed while the replica was cut off. Manifests are kept for
  at least 10 minutes, so the answer counts only if the replica's last successful
  check is less than 5 minutes old by its own clock. Otherwise it lists the log.
  The same holds wherever a node remembers the newest manifest of a volume.
- **No reader pins.** Pins from every node would be written all the time. A
  namespace volume keeps replaced objects for 10 minutes instead, and a replica
  that could not refresh for 5 minutes stops answering.
- **Finding a volume from a filehandle.** The volume ID becomes the hex form of
  its uuid, so the uuid in a handle leads to `vol/<uuid>/` without a table. IDs
  chosen by hand (`keys.rs:20`) disappear; names live in the namespace. Random
  IDs also spread the load over S3's key prefixes.
  **Since then** (V5.1) this is so. A volume outside a cluster has its name in an
  object `names/<name>`, and `mkfs` makes the volume before the name.
- **The path in a referral.** `fs_locations` needs the path of the volume. The
  manifest stores its *home*: the namespace volume and inode of its junction. The
  path is found by walking up the parents. A rename keeps the inode and needs no
  change to the volume. A fork without a junction has no home and needs none: the
  referral to it leads to its uuid. From memory, Linux checks that the path in the referral
  is a prefix of its own; step V5.5 tests this with nested junctions.

**Cycles and duplicates.** A volume has one home, so the namespace is a tree. The
admin call refuses a second junction to the same volume. Creating a volume writes
the volume first and the junction second. A crash in between leaves a volume
without a name, which the audit lists; never a name without a volume.

**Until then**, the plan's items 3.4 (trim, no LIST per round) and 3.15 (index,
stable cookie) carry the present table to about 10,000 volumes. They are worth
doing; the format in 3.15 need not be extended for growth.

## 4. Controller and placement

### Today

- The controller's log holds one map from volume to node (`Control`,
  `namespace.rs:206`), rewritten as a whole.
- `place` (`namespace.rs:314`) gives each node one volume and searches lists, so
  its work is volumes × nodes. Volumes beyond the number of nodes are not served.
- `controller_step` (`:400`) reads the manifest head of every volume in every
  round, one after the other. At 20 ms per request, 1,000 volumes take about 40 s
  per round instead of 2 s (est.).
- Every node reads every heartbeat (`:363`), and `publish_owners`
  (`cluster.rs:276`) reads the head and the owner's heartbeat of every volume
  twice per round (`:271`, `:273`).

**Since then** (item 3.8): only the controller reads all heartbeats, and it writes
the table `cluster/members`. `publish_owners` is gone: a node reads the manifest
of a volume when a client asks for it. The controller reads a manifest only for a
volume it has to place. Since item 4.13 a node may have several volumes, and the work of a
decision is the number of nodes plus that of the volumes.

### Options

| Option | State | Judgement |
|---|---|---|
| A. Split the assignment log by hash; one controller per shard | One entry per volume, also for closed ones | Large state for volumes nobody uses |
| B. Compute the node from the uuid (consistent hashing) | None | A node joining or leaving moves many volumes; ignores load; still needs exceptions |
| **C. The node that is asked opens the volume, or has a home node of the host open it** | None per volume | Fits closed volumes; load follows the clients; needs a rule for full nodes |

**Recommended: C.**

1. A client reaches a volume through some node. That node reads the volume's
   newest manifest, or uses what it remembers from a short time ago.
2. The volume has a live owner: answer with a referral to it.
3. It is free: this node chooses one of the home nodes of the client's host (below).
   If that is this node, it opens the volume here.
4. Otherwise it tells that node to open the volume, answers `NFS4ERR_DELAY`
   meanwhile, and refers the client once the volume has its owner. So nodes that see
   different tables cannot send a client in circles. A `mount` command follows a single
   referral only ([R1](plan-items.md#answers-of-411a)).
5. It belongs to a session that is not broken yet: `NFS4ERR_DELAY`.

Two nodes may try to open the same volume. The conditional create of the takeover
manifest picks one, as today; the other refers its client to the winner.

A request with a filehandle of a free volume comes from a client that has it mounted
here. This node then opens it, home node or not, unless it is full or
draining.

**Home nodes.** Any node can serve any volume, but a host that runs the NFS client
and uses thousands of volumes should not need a connection to every node
(decision 18). With `H` hosts and `N` nodes that would be `H × N` connections and as
many client records.

- Every node ranks the live nodes for a host by a hash of the host's address and the
  node ID. The first three are the host's home nodes, and its volumes open there. A
  node then has about `3 × H / N` connections, for example 300 instead of 10,000
  with 10,000 hosts and 100 nodes. Nothing is stored per host, and a node that comes
  or goes changes the set of few hosts.
- Of the three, a hash of the volume picks one among those that are not clearly fuller
  than the emptiest. If all three are full, the next one in the ranking follows.
- A host with a third of all volumes or more fills its three nodes more than the
  others. That is the price of few connections.
- After a crash a host loses about a third of its volumes, and they open on its other
  home nodes. Each host has a different set, so the load of a dead node spreads over
  many others. Fixed groups of nodes would put all of it on the rest of one group.
- **A volume follows its host** (4.22). When a container moves, its volumes are still
  open on a home node of the old host. If nobody else uses them, the owner gives them
  up, and a home node of the new host opens them. Otherwise the full mesh would come
  back slowly.
- A volume that several hosts write has one owner, so some of them need a connection
  outside their home nodes. Hosts that share much can be put into a group with common
  home nodes. Hosts behind one NAT address look like one host and need such a group
  too. For a common image, give each host a branch of its own, or read-only
  replicas (7.6).

Rejected: every node passes requests on to the owner. The host would need one
connection, but each request two hops, and the nodes would form the full mesh.

**What is left for the controller** is all proportional to nodes:

- One LIST of the sessions per round and 1,000 nodes. The listing returns ETags,
  so a changed ETag is a beat. The contents (address, load) are read once every
  30 s per session, not every round.
- Breaking sessions that stand still.
- One small object `cluster/members`: node, session, load, draining or
  not. Nodes read it once per round with a conditional GET. It replaces the owner
  map.
- Operator wishes: drain a node, move a volume, keep a volume on certain nodes.
  Only these exceptions are stored.
- Handing out the due work of section 2.

`cluster/members` names the controller, and every node also reads the
controller's session once per round. If it stands still, another node takes over
through the control log as today. Volumes stay served meanwhile; only breaking
other dead sessions waits.

**After a crash** nothing is reassigned. The dead node's session is broken after
about 15 s, and each volume opens when it is next asked for, on a home node of the
host that asks.

**Addresses.** A mounted client calls the address it knows. An address per volume
that moves with it (decision 8, item 6.5) means millions of addresses. An address
**per node** that a surviving node takes over is enough here, because the
survivor can open the volumes its new clients ask for, or refer them. The number
of addresses is then the number of nodes. The Linux 4.0 client
follows a referral for a mounted volume, with limits
([R2, R3, R6](plan-items.md#answers-of-411a)); item 6.7 tests the takeover.

**Not included:** automatic balancing of busy volumes. Idle ones move by
themselves, because they close. A planned move (`/move`) stays for the rest.

## 5. Snapshots in constant time, in cluster mode

### Today

- The server refuses `--snapshot-policy` with `--cluster`
  (`bin/churnfs-server.rs:19-33`, `:305-318`). `churnfs-snapshot` opens a path
  only (`bin/churnfs-snapshot.rs:25`), so on an object volume a snapshot cannot
  be made, listed or deleted by hand either.
- Snapshots are not O(1). `do_snapshot_create`
  (`churnfs-core/src/engine.rs:4046`) copies the whole
  extent tree, one entry per 4 KiB block, into a sorted list, under the
  filesystem lock. 1 TiB has 268 million entries. The 7 µs in
  [benchmark.md](benchmark.md) were measured on a small image.
- Deleting walks everything again (`:4107`, `:4146`). Opening a volume with
  snapshots walks all tree nodes (`:1374-1376`), which would make opening on
  demand impossible.

### Options

| Option | Judgement |
|---|---|
| A. Keep the lists, build them in the background | Memory still grows with the volume; open stays slow |
| B. Reference count per block, on disk | Every overwrite updates counts; a snapshot must touch all |
| **C. Decide by block number, with dead lists** (as ZFS does by birth time) | Constant create; delete follows what changed |

**Recommended: C, for object volumes only.** It is what items 5.1-5.3 propose. It
works because object volumes hand out block numbers in rising order and never
reuse one (`BumpSpace`, `space.rs:89`). Image files reuse numbers and keep
today's method.

- A snapshot records its **boundary**: the next free block number. The commit
  already closes the open segment (`stage_volume`, `engine.rs:1955`), so the
  boundary is the start of a segment.
- When the live tree frees a block, it compares the number with the boundary of
  the newest snapshot. Lower: the snapshot still needs it, so it goes on that
  snapshot's dead list. Higher: it is free.
- The same rule covers tree nodes, so no counters need rebuilding at open.
- So the list of a snapshot holds the blocks it needs and its successor does not.
  Deleting a snapshot goes through its own list only: blocks at or above the
  boundary of the previous snapshot are free, the rest move to the **previous**
  snapshot's list. This runs in steps of bounded size, each its own commit. (ZFS
  hands the rest to the *next* snapshot, which is right only with its way of filing
  freed blocks. The two choices must match, or a block that a snapshot needs is freed.)

A snapshot is then one record and one commit. The commit first has to upload what
clients have written and not yet committed. That upload must not hold the
filesystem lock (item 3.10, merged), and the amount of dirty data must be bounded
(4.15), or the snapshot is not under a second on a busy volume.

### Snapshots through the cluster

- **Calls**: create, list, delete on any node's admin port, with the token of
  `/move`, forwarded to the owner. A free volume is opened for it. Each call
  carries an ID chosen by the caller, so a retry does not make a second snapshot.
- **Policy**: stored in the volume, with a default for the cluster. Not a server
  flag, since a node holds volumes with different policies.
- **Scheduler**: works on open volumes only and skips a volume that did not
  change since its last snapshot. Today it does not (`snapshot_sched.rs`).
- **Closed volumes are never opened for a schedule.** Nothing changes while a
  volume is closed, so nothing is lost. When it is opened and a snapshot was due
  meanwhile, that snapshot is made before the first write and carries the due
  time in its name. Expired snapshots are deleted then as well.

## 6. Branches

A branch, or fork, is a new volume with its own uuid, owner, epochs and log. Its name is
under its parent, `.branches/<snapshot>/<name>`, and it can get a junction as well. It
starts with the contents of a snapshot of its parent and shares the parent's
segments. It is writable, and can have snapshots and branches of its own.

### Today

`crates/churnfs-object/src/split.rs:7`: "Volumes never share segments". A split
copies all data. The segment device derives the key of a segment from its own
volume (`EpochRange`, `manifest.rs:86`). A missing object is an
[error that names it](architecture.md#when-an-object-is-missing).

### Who may delete a shared segment: options

| Option | Judgement |
|---|---|
| A. A counter per segment, updated by all volumes that use it | A branch of 1 TiB updates 500,000 counters. Two owners write one record, so fencing one of them is not enough. A lost update deletes data |
| B. Central garbage collection: mark all volumes, delete the rest | Correct only if no volume is missed; cost follows all volumes. Useful as an audit |
| C. Copy the parent's segments into the branch | Not under a second; S3 has no cheap link |
| **D. The branch holds a snapshot of the parent; the parent keeps every segment the snapshot needs** | One entry per branch, in the parent. All deleting stays with one owner |

**Recommended: D**, as ZFS clones do. The rules:

- **R1.** A segment under `vol/P/` is deleted by the owner of P and nobody else.
- **R2.** A branch refers only to parent blocks that its origin snapshot holds.
- **R3.** A snapshot with a fork entry (below) cannot be removed, whether the fork was
  ever used or not.
- **R4.** A volume never puts a key outside its own prefix into a list of
  deletions.

The answer to "who may delete it" is therefore: the parent's owner, once no
snapshot of the parent holds the segment, and a snapshot with a branch keeps
holding it.

### Shared segments

Let S be a snapshot of P with boundary `B0`.

- S refers only to blocks below `B0`. The branch keeps these numbers and starts
  handing out its own at `B0`. No number means two things, no tree has to be
  rewritten.
- The branch's manifest gets a **lineage**: blocks below `B0` are in volume P,
  the rest in the branch. A branch of a branch has two entries, and so on; each
  range names its volume directly, so reading never goes through a chain. The
  branch in the middle keeps its hold on P for as long as it has branches itself,
  so its own branches need a hold only on it.
- Blocks of S count as live in P. P's garbage collection needs no new rule and
  does not have to know that branches exist, except when it removes a snapshot.
- When the branch overwrites an inherited block, it only lowers its count of
  inherited bytes. It never tells P.

### Compaction

P may compact a segment that branches read. The blocks of S are live in P, so
they are in the new pack, at the same numbers. Only the place of the segment changes.

- The branch does not store keys of inherited segments. It looks them up in the
  segment table of P's newest manifest and remembers them.
- P keeps a replaced object for the usual delay. If the branch later gets "not
  found", it reads P's newest manifest again and retries. If the segment is still
  missing, that is an **error that names the object**, never zeros.
- A branch compacts only its own segments: its search starts at its first own number.
- This works with the paged table and the packs of items 3.16-3.18 and 5.4-5.5:
  the lookup reads one page of P's table. A pack stays while one of its segments
  is live.

### Pins

A pin of a reader holds back deletion in the volume it reads. Today one old pin
holds back every segment that dies after it, even those written later
(`plan_commit`, `gc.rs:158-162`). With the block number rule a pin needs to hold
only segments below its boundary. A reader of a branch pins only the branch: S is
held for as long as the branch exists.

### Fencing

Nothing is shared between two owners that both write it:

- The branch has its own manifest log and epochs. A takeover of P does not affect
  its branches, and the other way round.
- P may be closed, or its node dead. Branches read its newest manifest and its
  segments from the bucket and never need its owner.
- Two owners meet only when a fork is first used and when it is removed. One object,
  created once, decides between them (below).

### Recording a fork

A fork begins as an **entry in the snapshot tree of its parent P**: one record with the
name, a random uuid, who made it and when, a hash of the call, what the fork may use of the limits
of its tree, and the size, level and expiry if the call gave them. Nothing else exists until the fork is used.

- P's owner writes entries in ordinary commits. So names share commits and the
  [local log](local-log-design.md), and P's manifest fences them.
- Entries are beside the snapshots, not in them: no snapshot contains them, no fork inherits
  them, a rollback leaves them.
- **The entry is the hold on the snapshot.** Only P's owner removes snapshots, and it sees its
  own entries, also those that are not stored yet.
- The key has bit 62, the number of the snapshot (39 bits) and a slot (23 bits). The slot
  comes from a hash of the name with a secret key of the volume, and the next free one is
  taken if it is in use. So a name is found with one short range, and a directory is one
  range. A snapshot can have 2 million names, a quarter of its slots.

**This needs P's owner; using the fork does not.** An earlier version of this design gave each
branch an object under P, written by whoever made the branch, so that no step needed P's owner.
It is dropped. mkdir arrives at P's owner anyway, since the directory is in P. The objects cost
a PUT for each name, a LIST for each listing, a second protocol for those that were abandoned,
and they could not be in the log. One owner can record thousands of names in a commit.

The limit for one image is not the owner's speed but connections: each host that runs mkdir in
the image must have it mounted. If many hosts fork one image, give each host, or each group of
hosts, a fork of it, and fork that one. It opens on a home node of the host, so the image's own
node sees one name per host. One call of V4.11 makes them.

### First use of a fork

A fork becomes real when somebody first opens it. A home node H of the host that asks does it.
The path that leads the client there names the fork U, its parent P and the key of the entry. An
entry counts only if it has the uuid U, since slots are used again.

1. U has a log: open it like any volume, and skip the rest. If its newest manifest is number 1,
   first read P's newest manifest: without the entry, answer "no such file".
2. Look for the entry in what H remembers of P, then in P's newest manifest in the bucket. H
   never takes the word of P's owner for it. If the entry is not there, H asks P's owner, which
   commits if it has one, and reads again. If P was released, its newest manifest is the last
   word. If nobody has P open, or its owner is dead, H has P opened like any volume that is asked
   for (4.16), and the new owner answers. Until then the client waits. A name that was only in the
   log of a dead node is then lost, and the answer is "no such file".
3. If the entry has an expiry, write the due marker of U (V4.12) and wait for it. Then create the
   **decision object** `vol/P/forks/<key>-<U>` with the content `used`. If it is there with
   `used`, go on. If it says `dropped`, the name is being removed: tell P's owner to finish that,
   and answer "no such file".
4. Create manifest 1 of U: the roots of the snapshot, the lineage with the key of the entry, an
   empty list of snapshots, next block number `B0`, settings, and H's session. If there is one
   already, begin again at step 1.
5. When step 4 has its answer, do two things side by side: list U's log, and read P's newest
   manifest again. If the log has anything but H's manifest 1, begin again at step 1. If the entry
   is gone, serve nothing and answer "no such file".
6. Serve. From here on U is a volume like any other.

Steps 3 and 4 are conditional creates, so of two nodes one wins each. Forks of P that wait at the
same moment share the reads of P in steps 2 and 5. But a read counts for step 5 of a fork only if
it began after that fork's step 4 had its answer. One that was under way, or the copy that the
process keeps (V4.4), does not count.

| Case | Requests, one after the other | Est. at 20 to 50 ms each |
|---|---|---|
| First fork of P on a node | 1 to look for U's log, 5 for P's manifest and the entry, 1 decision, 1 manifest, 2 to read P again, 2 for the roots = 12 | 0.25 to 0.6 s |
| The next ones there | 1, 1 decision, 1 manifest, 2 = 5 | 0.1 to 0.25 s |
| The entry has an expiry | + 1 | + 0.02 to 0.05 s |
| The entry is not in the bucket yet | + 3, one commit of P for all that wait | + 0.06 to 0.15 s |

`requests_of_a_first_use` in object/tests/forks.rs counts them. With a small, freshly written tree
there are 9 for the first fork and 4 for one that H knows already, since P has not
committed between steps 2 and 5. Not in the table:

- The pages of P's segment table on the way to those nodes, which a node reads once: 2 more for the
  first fork at 1 GiB, and 4 at 1 TiB. So the size of the volume plays this part.
- A name that P has committed since H last read it: 7 to 9 with up to 1,000 names, up to 11 with
  20,000. Step 2 then reads P's manifest and what is new of the tree.
- The session object of H, which must name U before manifest 1 does. That is a write beside the
  one for the decision object, and all who wait share it.

The number of names counts too: the 5 requests for the entry are
for up to three levels of the snapshot tree (several thousand names), and a million names have two
levels more. If P has committed since H last read it, each level that changed on the way to the
entry costs one more read in step 5. All first uses that wait share the upper levels.

**Why step 5 lists the log.** A living fork trims its log, and after ten minutes number 1 is free
again. So a node that stalled before step 4 can create a second manifest 1, and the create does not
show it. The listing does. It needs no clock, and since it runs beside the read of P, no more time.

| Other way | Why not |
|---|---|
| Look at the clock, and list only after more than half of the ten minutes | One request less, but correct only if nobody changes that time |
| The decision object names the node that may create manifest 1 | The next node must take it over with a conditional replace, and H must read it after step 4. That is as many requests, and a second rule |

### Removing forks, snapshots and volumes

**P's owner removes an entry** in this order:

1. Create the decision object with `dropped`. If the outcome is unknown, the entry stays and the
   create is repeated.
2. It was created: U can never become real. Drop the entry.
3. It says `used`: remove U as a volume. First a due marker for U (V2.6), then a "deleted"
   manifest as the newest one in U's log. If the log was empty, that is number 1, and the log is
   listed again afterwards, as in step 5 of the first use: if it has anything else, go on with that.
   Once no reader pin of U is left, its segments go, and then the entry.
4. Once a manifest of P without the entry is in the bucket, delete the decision object. At level
   `local` the record in the log is not enough for that. What is left of U's log goes a day after
   that manifest, never before, the lowest number first. The marker of U leads there.

What can go wrong:

| Case | Result |
|---|---|
| A name is lost in a failover at level `local` | It was never in the bucket, so nobody can have used it, and no volume with its uuid exists |
| H sleeps before step 3 of the first use, and the name is removed meanwhile | H finds `dropped`, or creates the object and manifest 1 and finds no entry in step 5 |
| H sleeps before step 4, or the remover after it found U's log empty. Meanwhile another node makes U, and U trims its log | The late manifest 1 is stored, but the listing shows newer ones. H begins again at step 1, and the remover goes on with the log that it found |
| H sleeps before step 4 until U is removed and its log is gone | The entry went a day before the log, so step 5 finds none |
| H dies between steps 4 and 5 | **Whoever opens a fork whose newest manifest is number 1 first looks for the entry**, and refuses if it is gone, or if P is gone |
| A manifest 1 that came too late stays behind | In a living fork the next trimming takes it away. Until then `churnfs-fsck` reports it as a leftover, not as a gap |
| H dies after step 3 | The object says `used`, and U has no log. The next use goes on. If nobody comes, the due marker leads there, or `rmdir` |
| The remover has lost P without knowing it | `dropped` is there and the entry too. The next use tells P's present owner, which drops the entry |
| A crash between two steps | The next use, or the next try to remove, goes on with what it finds |

The search for orphans (4.19) also covers `vol/P/forks/`. It lists first, **then** reads P's newest
manifest from the bucket, and deletes only what has no entry in that one. What the owner remembers
does not count, since it may have lost P. This is enough: an entry is in the bucket before its
object is made, and a uuid never comes back. Volumes that have manifest 1 only and no entry are
found by the audit (7.2).

**Why an object of its own decides.** The obvious choice is manifest 1 of U: a remover creates it
with the content "abandoned", and one wins.

| | Manifest 1 decides | An object below U | **An object below P** |
|---|---|---|---|
| Requests of a first use | 11, then 4; a check after manifest 1 | 12, then 5 | 12, then 5 |
| In the commit path | Manifest 1 must stay for the life of U, so the log has a gap. Today a commit after a sleep, trimming, the search for the owner and `churnfs-fsck` rely on a log without one. The manifest needs the states "abandoned" and "not confirmed yet" | Nothing | Nothing |
| Which forks of P were used? | A request for each, or a flag that P must be told | A request for each | One listing for 1,000, in the order of the entries |
| Left over from removed names | Belongs to no volume | Belongs to no volume | Is below P, and P's owner sees it |

The last column costs one request more, and leaves one rule for volumes, in the table above. It is
the one object that a node writes below another volume. Only P's owner deletes it.

**Removing a snapshot** is refused while it has entries. Otherwise it is committed as *closing*, is
no longer visible, takes no new names, and its space follows in steps (5.2).

**Removing a volume.** One with forks is refused, and the answer says how many there are
([decision 13](plan.md#owner-decisions)). So it keeps its name, and its forks keep their path. No
fork is ever deleted because its parent is. Who wants the parent gone removes its forks first, or
detaches them. The rest follows from that and is our judgement:

- A volume with forks does not expire before they are gone.
- The same holds for a fork with forks of its own, by `rmdir`, by an admin call and by expiry.
- A name that was never used counts as a fork, until it is removed or expires.

Without forks, a due marker comes first; for a volume that is not closing it does nothing. Then the
owner commits the *closing* mark, in one step with the look at its entries, also those that are only
in the log. From then on it takes no new names. The junction goes, if it has one. Then comes the "deleted" manifest. The segments go once no reader pin
is left, then the entry in its parent, and the last manifest a day after the parent's manifest
without the entry is in the bucket.

**Making a branch independent** ("detach") copies every inherited segment that the branch or one of
its snapshots still uses under its own prefix, in the background, at the same block numbers, and
commits the new locations. The entry goes only when no reader pin from before that commit is left
and the usual delay has passed, since an older reader still reads from the parent. Here P's owner
leaves out steps 1 to 3 of the order above: it drops the entry and keeps U. Step 4 follows for the
decision object only, not for U's log. The name under
`.branches` goes with it, so the branch needs a name in the namespace before. Detaching is refused
while the branch has branches of its own, because those refer to the first parent as well, and it
blocks new ones with the *closing* mark.

**Swapping a branch with its parent** is one rename in the namespace, once both have a name there.

### Checkpoints and forks through the mount

Decision 21. An agent needs no admin access:

```
mkdir .snapshots/before-test           # a checkpoint, in the bucket when mkdir returns
mkdir .branches/before-test/agent-7    # a fork of it
```

What is said here about the Linux client was tried with version 6.8 and a fake server
([answers of 4.11a](plan-items.md#answers-of-411a)).

**Names.** `.snapshots` can be used in every directory, as today; mkdir works only in the one of the
volume's root, since a checkpoint is always one of the whole volume. `.branches` exists only in the
root. It has a directory for each snapshot, and that one has the forks. Neither shows up in
listings. A real entry called `.snapshots`, or `.branches` in the root, cannot be made or be the
target of a rename. One that is there already can still be removed or renamed away.

**Errors:**

| Case | Error |
|---|---|
| The name is there; it is checked first, for `mkdir -p` | EXIST |
| The export is read-only; a file, link or rename in these directories | ROFS |
| No write right on the volume's root | ACCESS |
| mkdir in `.branches` itself, or in `.snapshots` of a subdirectory; switched off for the volume | PERM |
| At the limit of checkpoints, or of the forks of the tree; more than 16 generations | DQUOT |
| Too many checkpoints in a second | DELAY |
| Over 64 bytes | NAMETOOLONG |
| A checkpoint with a prefix of the schedules (`daily-`), which the schedule would delete | INVAL |
| rmdir of a checkpoint with forks, or of a fork with forks of its own | NOTEMPTY |

**mkdir of a fork** answers with a handle that stays in P, and with the attributes of the snapshot's
root, but the fsid of the fork. Linux makes the directory an automount point and opens nothing. The
answer is never MOVED, or Linux would begin to move the mount of P.

**The handle goes on answering.** The host that made the fork keeps this handle. Once the attributes
are old, 30 s by default, it asks for them again with it, before `stat`, `ls` of the fork and `ls -l`
of the directory above. GETATTR then gives the same attributes as mkdir did, also when the fork is in
use on another node. MOVED would be an I/O error for the program, and Linux would begin to move the
mount of P ([F9](plan-items.md#answers-of-411a)). So only the **name** is a referral. The handle names
P, the key and the uuid of the entry. Nothing has to be remembered for it: whoever owns P finds the
entry in its tree, after a restart and after a move of P. A node that no longer has P answers MOVED,
as for every handle in P; there the mount of P does have to move. If the entry is gone, or has another
uuid, the answer is STALE, and Linux then looks the name up again. `chmod` of a fork that is not open
sends SETATTR with this handle to the owner of P. V4.7 has to answer it: MOVED is an I/O error there
too (both seen on Linux 7.0).

**Looking a fork up** by its name always answers MOVED, also if this node serves it. Linux then asks for the
location, even for a plain `stat`; so neither makes the fork real. The location is a home node of the
host, or the last owner that P's node knows. Its path is `/.volumes/<U>.<P>.<key>`, which every node
can resolve, and its root is `/`. A path through P would lead back to P's owner, and Linux gives up
after two referrals in a row, in a `mount` command after one
([R1](plan-items.md#answers-of-411a)). So the node that the client is sent to serves the
fork or holds the request, and never refers it on. **Opening that path is the first use.** `mkdir -m`
and `install -d` do it, and recursive tools on `.branches` do it for every fork
([F3](plan-items.md#answers-of-411a)). The rules for clients apply to it as to any path.

**Waiting.** The client is not told DELAY, since Linux repeats that after 0.1 s, then 0.2 s, and so
on up to 15 s. The request is put aside, the connection goes on, and the whole compound runs again
once the volume is served. Nothing in it changed anything.

**Listing** reads P's tree only. Linux takes no handle from it, so `ls` costs nothing for a fork, and
`ls -l` two round trips to P's node for each.

**The same call twice.** The record of a checkpoint and a fork entry hold a hash of the client's
address, the number of the call, its credential and its content. The same call, sent again to the next
owner, then succeeds. Linux gives a call a new number after DELAY
([L1](plan-items.md#answers-of-411a)). So a CREATE that
arrives while the volume is being opened is put aside too.

**Names from other hosts.** When another host adds a name beside a fork that is entered here, Linux
unmounts the fork once and mounts it again at the next access by path
([F5](plan-items.md#answers-of-411a)). The change value of the directory in the answer
cannot prevent that.

**mkdir after mkdir.** Linux holds the parent directory until the reply is there. So one host makes
the forks of a checkpoint one after the other, whatever it is mounted with. At level `local`, 1,000
take as long as 1,000 round trips and syncs of the log; at `s3` about 45 s at 20 ms per request
(est.). V4.11 makes them in one commit.

**Rights and limits.** Who may write in the root of a volume may do all this. With AUTH_SYS that is
whoever the client says. So isolation rests on the mounts: who reaches the port can also open a fork
whose uuid they know. Rights per volume are planned ([access design](access-design.md)). What a program without good will can do is bounded:

- Checkpoints made with mkdir: 100 per volume, and one per second with 10 at once. rmdir removes
  these, and no others.
- Forks: the two limits of their tree (below).
- A fork may grow to the size of its parent unless the settings say less.
- rmdir of a fork that was used deletes a whole volume, and says PERM unless the volume allows it.

Forks are on without a setting ([decision 22](plan.md#owner-decisions)).

**Rejected forms:**

| Form | Why not |
|---|---|
| A numbered set, `run7@50` | One mkdir for all, and the smallest record. But names shall say which subagent has which fork |
| mkdir that makes the whole volume at once | 5 to 12 requests for each, one fork after the other |
| A junction in the namespace | A second owner and a second commit for each name, and it shows up on other nodes only after up to 2 s |
| A junction in a real directory of P | Snapshots would contain it, forks would inherit their siblings, a rollback would lose it |

### Limits for a whole tree

Decision 25. A **tree** is a volume that is not a fork, with all its forks and their forks. An
operator sets two limits on that first volume, on the admin port: bytes, and number of forks.

**What counts as bytes:** every block that a file or a checkpoint of any volume in the tree still
needs, once, however many forks share it. Trees of names and extents are made of blocks too. Garbage
that waits for its deletion does not count, nor does a second copy that compaction makes, nor
manifests and tables. So the bucket holds more than the limit says, at worst about four times as
much, since a segment is cleaned only when a quarter of it or less is in use. To that comes what was
overwritten or deleted during the GC delay, or while a reader has a pin. A block counts in the
volume that wrote it. So nobody has to find out who shares what. **What counts as a fork:** every
entry, used or not, whoever made it.

The size of a volume stays as it is: a limit for one volume, which counts what it has inherited too.

| Way | Judgement |
|---|---|
| A. Count at the first volume | A request for each change of each fork, all to one node |
| B. One record for the tree in the bucket, changed in portions | One object that all owners replace, one after the other: 1,000 at once take about a minute (est.). To give back what a removed fork had, it must list who holds what, so it grows with the forks. In its favour: the parent's owner is not needed |
| **C. Each volume holds an allowance, which it borrows from its parent in portions** | Two owners, one call. The record of what a fork holds is in its entry, which is there anyway |

**Recommended: C.** Every volume has an **allowance** of bytes and of names, for itself and all
below it. That of the first volume is the limit. Each owner looks at its own numbers only:

> What a volume uses itself, plus what it has handed to its forks, is never more than its
> allowance. That holds for bytes and for names.

If that holds in every volume, and no fork has more than its parent has handed to it, the sum over
the tree is never above the limit. So data and new names never exceed the limit, not even for a
moment. Two exceptions: a limit that is lowered (below), and the tree blocks that a deletion or a
rename writes anew before its commit frees the old ones, at most what the
changes of one commit write anew.

**Portions.** The sizes are first values, to be measured in V4.15.

- **The first portion comes with the entry**, so a fork that writes little never asks anybody, and
  a first use costs no request more. It is 16 MiB, or a quarter of the limit of bytes divided by the
  limit of forks if that is less, in whole MiB, and never less than 1. So the command refuses limits
  with less than 4 MiB for each allowed fork, and names that nobody uses hold at most a quarter of
  the bytes. Only if a limit was lowered or the tree is nearly full can an entry hold none; the fork
  then asks with its first change.
- "What a volume uses" means its own blocks and what it has handed out. So one that only has forks
  asks for enough for them.
- A volume asks its parent for more **before** it runs out: when less than an eighth of what it uses
  is left, or half a first portion. It asks for as much as it uses, but at least one first
  portion and up to four, and later for a quarter of what it uses. The parent gives at most an eighth of what it has left, so
  that portions get smaller towards the end, but at least 1 MiB, and never the blocks that its own
  trees need. Growing to 1 TiB takes about 50 calls.
- Names: none at first, since most forks are never forked. Then 4, then as many as are in use. Each
  brings its first portion of bytes with it.
- It gives back what it does not need: when more is unused than it uses, plus one first portion. Then
  it keeps a quarter of what it uses, but at least one first portion, so that it does not ask again at
  once. A commit that frees blocks sees that; no timer looks for it. Closing, moving and stopping give
  nothing back. For names the same holds, with 4 in place of a first portion. The first portions that
  came with names not used yet do not count as unused here. They go back together with those names, in
  the same "less".
- When an entry goes, everything that the fork had is back in the parent, in the same commit.

**Who writes first.** A fork must never hold more than its parent has recorded. Two things are
stored: in the entry what was handed out, in the fork's manifest what it holds, both as totals.

| | First | Then |
|---|---|---|
| More | The parent commits the new total into the entry. **It answers only when that is in the bucket**, also at level `local` | The fork uses it, and stores its new total with its next commit |
| Less | The fork keeps to the smaller total **from the moment it decides**, and commits it with the next number. It makes no call with that number before the commit is known to be in the bucket | It tells its parent, which lowers the entry and **answers when that is in the bucket**. The fork stores with a later commit that the parent knows |

Each call has the uuid of the fork, what it holds, what it wants, and the number of its last "less".
With a higher number than in the entry, the parent first sets the entry to what the fork holds. With
the same number it only raises the entry. A call with a smaller number is ignored. So calls may come
twice, late or in the wrong order.

An answer carries the number of its call, and the fork ignores one with another number than its
present one. Otherwise a late "more" would undo a "less". Every answer that gives or confirms
something, also to a repeated call, waits until a manifest with that entry is in the bucket, not only
in the memory of the parent. "Later" and "full" come at once and confirm nothing: after them the fork
does not note that its parent knows of its last "less". In a request for several volumes the quick
answers may wait for the others.

| Case | Result |
|---|---|
| The parent crashes before its commit | It never answered. The fork asks again |
| The parent crashes after it lowered an entry in memory | It has not answered, so the fork tells it again |
| The answer is lost | The fork asks again. If the entry is in the bucket already, that takes no commit |
| The fork crashes after the answer | Its manifest has the smaller total, the entry the larger one. That is safe. The difference is used with the next call, and is back at the latest when the entry goes |
| The fork restarts and replays its log | Replay never refuses. If it uses more than its manifest allows, it asks at once, and the parent has recorded it already |
| The fork crashes between its commit and the call | Its next owner sees that the parent has not been told, and tells it |
| An old "more" or "less" arrives late | Its number is too small, or the entry is as high already. At worst the entry stays too high, which is safe |
| The parent is taken over | Every answer that it gave is in its manifest |
| The entry is gone | "No such fork": the fork has been removed |

What the parent hands out needs no record in the local log and is no barrier: if it is lost, nobody
has used it.

**If the parent has too little** it gives what it has and asks its own parent. Nobody waits in a
chain of calls: the answer is "so much", "later" or "full". Only the first volume says "full", or a
parent whose limit for each fork is reached (below). The call is repeated after 0.1 s, then after
twice as long each time, up to 15 s. One queue per node holds the volumes that ask. The node sends
what they want from one owner together, up to 1,000 in a request, and has one such request under way
for each owner. So 1,000 forks do not need 1,000 connections to the admin port, which takes 64. Calls
that arrive at a parent together share a commit.

**If the parent's owner is away**, the fork goes on with what it has. Then its writes wait, as for
any volume that is being opened; they do not fail. A parent without an owner is opened, which takes
about 10 requests.

**What a client sees.**

| | |
|---|---|
| The tree is full | DQUOT, "Disk quota exceeded", for a write or a new fork. Reading, deleting and renaming go on: as today, data stops while there are blocks left for the trees. They also go on in a volume that is over its allowance, for example after a limit was lowered |
| The volume has reached its size | NOSPC, "No space left on device", as today. So the error tells which limit it is |
| More is on its way | The request is put aside, then DELAY |
| `df` | The size of the volume, and as available the smaller of what is left of it and of the tree. What the tree has left is known from the last answer of the parent, so it can be old. `df` causes no request |

After "full" a volume asks again with the next write, but at most once in 10 s.

**What can be lost to portions.** A volume holds at most about as much unused as it uses, usually an
eighth to a quarter. Names that nobody has used hold up to a quarter of the limit. So the tree can be
full for one fork while others have a part that they do not use. In a bad case, with most names
unused and much deleted just before, only about a third of the limit is really in use (est.).
Nobody takes that part away from the others. It comes back when they delete, are
removed or expire. An operator sees on the first volume how much is used there, how much is handed
out and how much is left. What the forks really use is not known without asking them all.

**The operator changes a limit.** A higher one counts from the next call on. A lower one removes
nothing: if more is handed out already, the first volume gives nothing more until enough has come
back. Until then forks can use up what they hold, so the tree can grow to what was handed out before.

**Together with other steps.**

- A fork of a fork: the fork is a parent like any other, with the allowance that it has.
- Detach: the call gives the new tree its limits, otherwise the defaults hold. They must be large
  enough for the copied blocks. The commit that makes the branch independent also makes its limits
  its allowance. What it had from the old tree goes back with its entry.
- Rollback: the allowance and what was handed out do not go back. The freed blocks are given back as
  after any deletion.
- Removal and expiry: with the entry. The bytes of a removed fork are free for the tree when its
  entry goes.

**Cost.** 1,000 forks that grow at the same time make one request from each node that has some of
them, and a few commits of the parent. A million forks that stay below half their first portion make
none. In memory and in the manifest
it is about 40 bytes per volume.

**Everything made from one image is one tree.** So its limits hold for all workspaces together, and
one of them without good will can take what the others need. Images for each group of users keep them
apart, or the next limit.

**A smaller limit for each fork.** An operator can set on a volume how much each of its forks may hold
at most, in bytes and in names, with everything below it. The owner of the volume keeps to it when it
hands out, so the fork needs no field and no check. On an image it bounds each host or workspace, on
the fork of a host each workspace there. It holds for forks that an agent makes with mkdir as well. A
fork at this limit gets the same error as in a full tree. This is our addition to decision 25.

**If nothing is set** ([decision 22](plan.md#owner-decisions)), a tree may have 10,000 forks, and ten
times the size of the first volume in bytes, but at least 40 GiB. The 40 GiB are our addition: with
less, 10,000 forks would not get their first portions. Workspaces of an image and their forks all
count, so 100 forks would be reached on the first day, while the entries of 10,000 take about 1.5 MB.
Without a limit of bytes, 10,000 forks could grow to 10,000 times the size. Ten times follows what
somebody chose as the size of the volume, which a fixed number would not, and leaves each fork 16 MiB
at once from a volume of 64 GiB on.

**Before the freeze** come the fields: the limits in the settings, the allowance in the manifest, in
the entry and in the log record of a name. The calls and the rules for portions follow in V4.15.

### Check and backup

- `churnfs-fsck` must follow the lineage: each inherited block has to be live in
  the parent's table. A branch whose parent has no entry for it is an error. An entry
  with a decision object `used` whose branch has no log is a warning: a first use may have stopped
  there.
- Backup (item 5.13) copies one volume. For a branch it must either copy the
  inherited segments as well or refuse. Refuse first.

## 7. Large volumes

A volume must open and commit at a cost that does not follow its size, or opening
on demand fails for exactly the volumes that matter. The paged segment table (items
3.16 to 3.18 and 3.30) does this. This design adds one requirement: a
location in the table must be able to name another volume, or the lineage of
section 6 must sit beside the table. Item 3.16 settled it: the lineage sits beside
the table. A branch starts with an empty table; numbers below its first own
segment that have no entry are looked up through the lineage. An inherited
segment that was copied gets an entry under its old number, and the entry wins.

Opening often adds a second one. Each opening that writes starts a new epoch and
adds a range to the manifest (`takeover`, `manifest.rs:229`). A volume opened ten
times a day collects thousands in a year. A range without live or dead segments
must be dropped, or the epoch kept in the table entry as 3.16 plans.

## 8. What it costs

Prices are assumed list prices of S3 in us-east-1 and must be checked before
anyone relies on them: $0.005 per 1,000 PUT or LIST, $0.0004 per 1,000 GET,
DELETE free, $0.023 per GB and month. Everything here is counted from the code or
the design, not measured. A month has 30 days.

### Today

| What | Requests | Cost |
|---|---|---|
| 3 idle volumes on 4 nodes | about 44 PUT/LIST and 75 GET per 2 s | about $325 a month |
| 1,000 idle volumes, one per node | about 1 million LIST/s | not possible |
| One heartbeat | 1 PUT per 2 s | $6.50 a month |
| One more open idle volume, on its owner alone | 2 GET per 2 s, 2-3 LIST per minute | about $1.50-1.70 a month |
| One volume under constant writing | 10 commits/s with 2 PUT each | about $260 a month |

The last row holds while no client waits for a commit. Since item 3.24 synced writes can
cause more of them ([V2.7](plan-items.md#v27-commit-interval-per-volume-s)). At level `local`
(decision 20, planned) a client that waits is answered from the log and causes none.

The first two rows are what grows as nodes × volumes: each node reads the head
and the heartbeat of each volume twice per round (section 4).

**Since then** this growth is gone. `scale_cluster.rs` counts 24 requests per
round for 3 idle volumes on 4 nodes: 5 per node, none per volume and one per
node for the controller. The prices above were not worked out again.

### Proposed

| What | Requests | Cost |
|---|---|---|
| Closed volume | 0 | Storage only |
| Open idle volume | 0 | Memory only |
| Node | 1 PUT, 3 GET per 2 s (members, root namespace, controller's session) | about $8 a month |
| Each further namespace volume a node follows | 1 GET per 2 s | about $0.50 a month |
| Controller | 1 LIST per 2 s and 1,000 nodes, 1 GET per node and 30 s, 1 PUT when the members change | about $6.50 a month |
| Open and close once | 3 PUT/LIST, about 6 GET | about $0.00002 |
| 1 million volumes, each opened 10 times a day | | about $170 a day |
| Snapshot | 2 PUT | $0.00001 |
| Name of a fork | a share of a commit | |
| More allowance for a fork | a share of a commit of its parent | |
| First use of a fork, when its parent is known | 2 PUT, 3 with an expiry, 3 LIST, 1 GET | $0.00003 |
| Volume under constant writing, one commit per second | 2 PUT/s | about $26 a month |

**Active volumes are then the larger part.** A commit costs at least one segment
and one manifest. Recommendations:

- Commit at once when a client waits for it (`FILE_SYNC`, COMMIT, metadata).
  Otherwise once per second, not every 100 ms. The price is up to a second of
  unstable writes that the client has to resend after a crash, which NFS allows.
- Put small commits inside the manifest, one PUT instead of two. This is in the
  plan's backlog, and here it halves the cost of small volumes.
- **Do not** put the data of several volumes into one shared object. It would
  save PUTs, but break R1.

## 9. What each step proves

Every step below is done when its condition holds. Conditions are tests that run in
the PR checks, unless they name RustFS or the kernel client; those run nightly.
"Counted" means counted by a store wrapper, not timed. The number in brackets is the
item of the plan that a step is part of; the others are items of their own. **F**
marks a step that changes a stored format.

The list of volumes in the session, a part of V1.3, stays until 4.16.

### Phase 1. An idle volume costs nothing

| Step | Done when |
|---|---|
| V1.1 Count requests per node and per volume in tests (3.3, merged) | A test asserts today's counts for 3 and 6 volumes on 4 nodes. Later steps lower these numbers in the same test |
| V1.2 Conditional replace in the store interface (3.2, merged) | Conformance on RustFS: a stale version is refused, a missing object is refused, of two writers one wins; a lost answer is resolved by reading back |
| V1.3 Session in the takeover manifest; heartbeats without a list of volumes **F** (3.11, merged) | The heartbeat has the same size with 1 and 1,000 volumes. A volume of an earlier process of the same node is not taken before that session stopped or stood still for `T + margin` |
| V1.4 Session lease: conditional beat, break, no check per volume (3.26, done) | A test runs all orders of beat, break, takeover, read and write for one owner and one taker: no read is older than an acknowledged write of the new owner (`liveness/model.rs`; with real calls `no_order_of_a_beat_and_a_takeover_lets_both_serve`). A round makes the same number of requests with 1 and 1,000 open volumes (`requests_of_a_round_do_not_grow_with_the_volumes`) |
| V1.5 Members table, owner looked up when needed; `publish_owners` and the owner map go (3.8, merged) | Counted requests per round of a node that is not the controller are equal for 3 and 100,000 volumes and for 3 and 50 nodes. The controller still reads per volume to place them, until V2.4 |

### Phase 2. Open when used, close when not

| Step | Done when |
|---|---|
| V2.1 "Released" manifest on a clean close **F** | Another node opens the volume without waiting and without reading a session. A crash at every PUT of the close leaves a volume that can be opened, with all acknowledged data |
| V2.2 Open on demand | A node opens a volume assigned to it when it is first asked for, and none before. A first access makes at most 9 requests. A slow open does not delay another volume on the same connection |
| V2.3 Close when idle, and at the limit | One node with a limit of 1,000 open volumes serves a file from each of 10,000 closed ones. After they closed, it makes no request for them and its memory is within 10% of the start. A volume with an open file or a lock stays open. A lost answer to the "released" PUT never leaves two nodes serving. A kernel client with an old handle continues without an error |
| V2.4 Placement by request, limits, drain (4.16) | Simulator: 250,000 volumes of 100 equal hosts, all asked for through one node, end up spread over 10 nodes, none with more than 25% above the average, and each host uses 3 nodes. 1,000 volumes that change hosts do not change that (4.22). The session object has the same size with 1 and 100,000 volumes. After a node is killed only volumes that are asked for are opened. A drained node ends with none. The controller makes one LIST per round and no request per volume |
| V2.5 Listing never opens a volume | `ls -l` with a kernel client on 1,000 junctions opens none; reading a file behind one opens one |
| V2.6 Due markers and cleaning of closed volumes | Garbage of a closed volume is gone after its due day. A volume without garbage gets no request in 30 simulated days. A crash in between leaves the marker |
| V2.7 Commit interval per volume | A constant writer without COMMIT makes at most 2 PUT/s; a waiting client is not delayed by the interval |
| V2.8 Free the memory of a volume at rest | After 10,000 volumes were used, memory is back within 20% of what it was before. A client with an open file and a lock continues without an error |
| V2.9 Level per volume, `local` or `s3` | Two volumes of different levels on one node each keep the promise in the [local log design](local-log-design.md#1-the-promise) through kills, restarts and takeovers. After a volume was set to `s3`, nothing confirmed is lost |

### Phase 3. Snapshots

| Step | Done when |
|---|---|
| V3.1 Create by block number **F** (5.1, done) | Creating uploads the same bytes in the same number of requests with 1,000 and 10 million extents |
| V3.2 Dead lists and deletion in steps **F** (5.2, done) | After 10,000 random operations with snapshots, the live map equals full reachability. Deletion resumes after a crash at every commit |
| V3.3 Tree nodes by the same rule (5.3, done) | Opening makes the same number of requests with 0 and 100 snapshots, at 1 and 100 GiB |
| V3.4 Create, list and delete through the cluster **F** | Called on a node that does not own the volume, a snapshot appears in `.snapshots` of a mounted client. A repeated call with the same ID makes no second one, also after a takeover |
| V3.5 Policy per volume, catch-up at open **F** (5.20) | Simulated clock: a volume closed for 30 days gets no request; when opened, the due snapshot exists before the first write; an unchanged volume gets no new snapshot |
| V3.6 Roll back to a snapshot | The switch is one commit, whatever was written since; the space follows in batches. After random operations with rollbacks the live map equals full reachability. No old handle or cached page stands for other content |
| V3.7 Checkpoint by mkdir | A kernel client makes one and reads it. After a kill at every request, each checkpoint that was answered is complete. The same call again succeeds, another one with the same name gets "File exists" |

### Phase 4. Branches

| Step | Done when |
|---|---|
| V4.1 Snapshot record with boundary, counts, next inode, usage and closing mark **F** (5.1, done) | A volume opened read-only at a snapshot reports the same counts and usage as when it was taken, without a walk |
| V4.2 A missing segment is an error that names the object | Reading a volume with one deleted segment gives an I/O error and logs the key; a hole still reads as zeros |
| V4.3 Lineage in the manifest **F** | A manifest of a branch reads the parent's data and writes its own. A build without lineage refuses it. No write or delete goes to the parent's prefix, but for the decision object of V4.5 (checked by the store wrapper) |
| V4.4 Follow the parent's compaction | The parent compacts every segment and deletes the old objects while a branch reads all files: no error, contents equal |
| V4.5 Fork entry, first use **F** | 2 million names in one snapshot: a name is found with at most 2 more node reads than among 1,000, but for names with the same slot. At most 12 requests in sequence for the first fork on a node and 5 for the next, one more with an expiry, with up to 1,000 names and a parent that does not change; at most one more for each further or changed level of the snapshot tree. Equal at 1 GiB and 1 TiB (large-volume store), but for the pages of the parent's segment table, which the first fork on a node reads: 2 and 4 more. A crash at every request leaves a name that works when it is used again. 1,000 first uses at the same time all work |
| V4.6 Removing forks, snapshots, volumes **F** | All orders of first use, removal of the name, removal of the snapshot and takeover of the parent: the fork works or the name is gone, and no segment that a fork uses is deleted. Also with a creator that slept for two days, a creator and a remover that stall while another node makes the fork and trims its log, and a remover that had lost the volume. A volume with a fork is refused, with the number |
| V4.7 Forks are found and opened; command and admin call | `ls`, `ls -l` and `stat` with a kernel client on 1,000 names open none. On RustFS with 20 ms added delay, 100 forks of a mounted 50 GB volume under write load: each can be read in under 1 s. 64 first uses on one connection do not delay a read on it |
| V4.8 Check with lineage, and kill tests | `churnfs-fsck` finds a removed inherited segment and a missing fork entry. 20 seeded kill runs with branches, compaction and snapshot deletion lose nothing |
| V4.9 Detach | After a detach the parent can be deleted and the branch still passes a full read, also for a reader pinned before the detach. A crash at every PUT leaves it attached or detached |
| V4.10 Divide a volume: freeze a directory, branch, name the branch, remove the other half on each side | Under a constant writer, with a crash and a move at every step, every acknowledged write is in exactly one of the two volumes. Without a crash, writes to the directory pause for under 5 s |
| V4.11 Checkpoint and fork in one call | The checkpoint and 1,000 names are one commit. With 20 ms of added delay 99% of 10 forks of a busy volume can be read within 1 s of the call. A crash at every request and a retry with the same ID give one checkpoint and one fork for each name |
| V4.12 Expiry | Simulated clock: an unused volume is gone at most a day after its time, and one in use stays. No request for a volume before its day. A parent of 100,000 used forks looks for unused names with one request for 1,000 of them |
| V4.13 Fork by mkdir **F** | 1,000 names within the [target](plan.md#agent-sandboxes). After a takeover that lost names, no volume with one of their uuids exists. The names of a volume stop at the limit of its tree |
| V4.15 Limits for a whole tree | With random forks of forks, writes, deletions, closings, crashes at every step, takeovers at both levels, and calls and answers that are lost, late or repeated, data and names of all volumes together never pass a limit, and when all forks are gone the first volume has everything back. Files can be deleted in a volume that is over its allowance. 1,000 forks that grow at the same time all get more. A fork below half its first portion causes no request to another volume |
| V4.14 Admin tokens for some volumes and calls | A token for a volume works for the forks of its forks and for no other volume. Each call is tested with a token that lacks it |

### Phase 5. The namespace

| Step | Done when |
|---|---|
| V5.1 Volume ID is the uuid **F** | A filehandle of a volume that the node never saw leads to it, with one LIST and no table |
| V5.2 Junction as an inode type, home in the manifest **F** | Create, rename and remove a junction in the engine; an old build refuses to write the volume; fsck knows the type |
| V5.3 Every node follows namespace volumes and keeps its caches (7.3) | A new generation that changes one name costs at most 3 requests on a replica of a million names. A name created through one node is found at once through another. A replica cut off for 5 minutes stops answering, and one cut off past the trimming finds the newest generation |
| V5.4 Create, rename, remove as admin calls to the owner | 1,000 volumes created at once through 4 nodes need fewer than 100 namespace commits. A crash leaves no name without a volume |
| V5.5 Nested namespace volumes and referral paths | A kernel client reads `/a/b/c/file` through three volumes on three nodes, before and after a rename of `b` |
| V5.6 Move from the old table, then remove it | A stored cluster in the old form opens in the new one with the same names and handles |
| V5.7 A directory of a million junctions | It is listed completely while names are added and removed. The work per entry is the same at 1,000 and 1 million |

### Phase 6. Proof

| Step | Done when |
|---|---|
| V6.1 Cluster simulation: 50 nodes, 1 million volumes, 250,000 open, 100,000 of them on one node | Requests per node equal those with 1,000 volumes. 25,000 volumes of a killed node, asked for at once, are served within 30 s |
| V6.2 One million real volumes on RustFS | Branched from one image; 1,000 chosen at random are opened, written, snapshotted and closed. One node holds 250,000 open for an hour while 1% are used. A full check is clean |
| V6.3 A billion names in a generated store | Finding a volume by path makes at most 2 more requests than with a million |
| V6.4 Counted requests against section 8 | Each row of "Proposed" is within 20% of the count, or the table is corrected |
| V6.5 Agent sandboxes | 1,000 sandboxes from one image on RustFS meet the [targets](plan.md#agent-sandboxes) |

**All F steps must merge before the format freeze** (item 5.19). After it, real data
exists, and each of them needs a migration. All but V3.1, V3.2 and V4.3 are small as
formats go. If the trial cannot wait for the code, the fields should at least be
reserved, with the "refuse to read" and "refuse to write" tags that the manifest
already has.

When steps land, these documents must change with them:
[architecture.md](architecture.md), [storage-layout.md](storage-layout.md),
[shared-object-design.md](shared-object-design.md) (volumes never share segments,
heartbeats, assignment), [garbage-collection.md](garbage-collection.md) (counts and
pinned blocks, for object volumes) and
[snapshot-schedules.md](snapshot-schedules.md).

## 10. Risks and open points

**Highest risk: a segment that a branch needs is deleted.** The protection is R1
to R4, the decision object of section 6, a missing segment being an error, and a
check that follows the lineage. Step V4.6 enumerates all orders before branches
can be used, and V4.8 kills nodes at random.

**One node lease for all volumes.** A single failed beat affects all volumes of a
node, where today each has its own check. With `T` of 10 s and a beat every 2 s,
about four beats in a row have to fail. The lease needs its own store handle with
short time limits, as item 3.6 plans.

**Many clients after a crash.** A survivor that takes over an address gets all
the dead node's clients at once. The limit and the referrals spread them, and a
4.0 client follows a referral for a volume it has already mounted. But nodes
that refer mounted volumes of one host in a circle can hang it
([proposal 3](plan-items.md#what-411a-changes)).

**Not verified:**

- Conditional replace on AWS S3. RustFS passes the tests: a stale version and a
  missing object are refused, and of several writers one wins.
- The Linux client against churnfs itself, and other kernels than 6.8 and 7.0. What 4.11a tried
  was a fake server.
- All times and costs marked est., and the prices.
- How 250,000 open volumes behave on Linux and with a real store. The measurement
  ran on macOS and in memory. V6.2 does it on RustFS, whose single disk says little
  about how S3 takes the requests after a crash.

**Left out on purpose:** merging a branch back into its parent, moving data
between regions, limits for several trees together, creating empty volumes with `mkdir`,
and balancing of busy volumes.
