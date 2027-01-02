# The plan: millions of NFS volumes on S3

The one plan for ChurnFS. It covers what stands between the core that works in
the lab and a trial with real data, then reliance on failover, then production
with millions of volumes. The reasons for volumes by the million, snapshots and
branches are in the [volume scale design](volume-scale-design.md), those for replies from
a log on the server's disk in the [local log design](local-log-design.md), and who may use
which volume in the [access design](access-design.md); notes for whoever
implements an item are in [plan-items.md](plan-items.md). What was built before this
plan, and earlier plans, are in [history.md](history.md).

**State on 2027-01-02:** M0 and M2 are reached. The code of M1 is merged, and its
gate still needs four green nights. Waves 1 to 12 are merged, and of later waves also 3.28a,
3.37, 3.39a, 3.40, 4.8 to 4.10, 4.11a, 4.20, 4.23, 5.6, 5.9, V3.4, V4.3 and V5.1. So `local` is
the default level. Being built or reviewed: 3.39b, 4.19, 5.10 and V4.5. The work runs in [lanes](#lanes).

## The plan at a glance

### Milestones

The milestones overlap in the work, but their gates pass in order. The full gates
are [below](#milestones-in-detail).

| | Goal | Gate, in short | Waves | State |
|---|---|---|---|---|
| **M0** | Stop the known data loss, make CI honest | Each e2e profile is green three nights in a row | before 1 | Reached on 2027-01-01 |
| **M1** | Commit engine correct | Seven nights with random faults lose nothing | before 1 | Merged. 3 of 7 nights |
| **M2** | Users are separated | The permission matrix matches ext4 | before 1 | Reached |
| **M3** | Correct on S3, with bounded cost | Kills and takeovers lose nothing that the [level of the volume](local-log-design.md#1-the-promise) promises to keep; the cost of a commit and of a node does not grow with the volume or the cluster | 1–15 | Waves 1–12 merged, 13 running |
| **M4** | Client state is right, and a volume is open only while it is used | One node holds 250,000 open volumes, 1% of them busy, and serves files from closed ones | 2, 6–21 | Items 4.1 to 4.10, 4.11a, 4.12, 4.18 and 4.20 merged |
| **M5** | Snapshots and branches, format measured and frozen, then the trial | The scale gate, a restore and 20 crash runs pass on the final format | 9–23 | Items 5.1 to 5.7, 5.16, 5.17, 5.23, V3.4, V4.2 and V5.1 merged |
| **M6** | Rely on failover | A mounted client resumes without an error in 20 of 20 crashes at level `s3` and 20 of 20 moves; at `local` a crash loses no more than promised | 22–25 | Open |
| **M7** | Millions of volumes, production | A 72-hour soak loses nothing that was promised; one million volumes exist on RustFS; a host without a right gets nothing | 24–31 | Open |

### All waves

Up to wave 10 a wave was a round of work: the next one started when the one before it was
merged. Since 2027-01-02 the work runs in [lanes](#lanes), and the number of a wave means two
things only:

- **Priority.** The item with the longest chain behind it goes first ([rules](#lanes)). If
  chains are equally long, the one with the lowest wave does.
- **The gates.** A gate passes only when all items up to its wave are merged.

The column *State* names single items where a wave is not done as a whole, for example
"running: 5.16" or "merged: V4.2". An item that is not named there is open. Some items have two
parts, **a** and **b**, such as 3.36a and 3.36b. Each part is built, reviewed and merged by itself.

Item numbers are only labels. The first digit of a number is its milestone. Items named V are
steps of the volume scale design; the column *Part of* counts them too. Items 3.33 to 3.39 and
V2.9 build the local log, and items named K access by key. **F** marks steps of the two designs
that change a stored format.

| Wave | State | Part of | Items |
|---|---|---|---|
| 1 | merged | M3 | 3.1 Split engine.rs and server.rs; 3.2 Store interface; 3.3 Test rig and simulator; 3.4 Newest log entry, trimming |
| 2 | merged | M3, M4 | 4.12 Volume slots 1 of 2; 3.5 Delete by extents, bounded maps; 3.6 Ownership check and late heartbeats; 3.29 Test store for very large volumes |
| 3 | merged | M3 | 3.7 Limits and reply cache; 3.8 Table of nodes, owner on demand; 3.10 No lock during upload; 3.14 Housekeeping cost and key layout |
| 4 | merged | M3 | 3.9 Metrics; 3.11 Node identity, session in the manifest **F**; 3.16 Segment table 1 of 3; 3.19 Change attribute and flags |
| 5 | merged | M3 | 3.12 Segment cache; 3.13 Outage rule; 3.15 Junction table; 3.30 Commit state as a delta; 3.31 Deletes and renames on a full disk; 3.32 Image tools and checks |
| 6 | merged | M3, M4 | 3.17 Segment table 2 of 3; 3.20 Clean stop; 4.1 Unknown operations; 4.3 pynfs and pjdfstest baselines |
| 7 | merged | M3, M4 | 3.18 Segment table 3 of 3; 3.21 Reads without the lock; 3.23 Shared reply cache; 3.24 Commit when a client waits; 4.18 RENAME and OPEN that destroy data |
| 8 | merged | M3, M4 | 3.22 Changes without store reads under the lock; 3.25 Waiting request frees its connection; 3.26 One lease per node, takeover checks; 4.2 Stale client IDs |
| 9 | merged | M3, M5 | 3.27 Durable metadata; 5.1 Snapshots 1 of 3 **F**; 5.4 Packs 1 of 2; 5.17 In-process crash tests |
| 10 | merged | M3, M4, M5 | 3.33 Numbers skip ahead at a takeover; 3.34 Local log 1 of 5: the file; 4.4 Open state 1 of 2; 5.2 Snapshots 2 of 3 **F**; 5.5 Compaction from the live map |
| 11 | merged | M3, M4, M5 | 3.35 Local log 2 of 5: records and replay; 4.5 Open state 2 of 2; 4.6 Lock range table; 5.3 Snapshots 3 of 3; 5.23 Remove etcd |
| 12 | merged | M3, M4, M5 | 3.36a Local log 3 of 5: mark and loss **F**; 3.36b Local log 3 of 5: restart and replay; 4.7 Lock operations; 5.7 Directory records; 5.16 Server image and systemd; V4.2 Missing segment is an error |
| 13 | merged: 3.28a, 3.37, 3.39a, 3.40, 4.10, 4.23, 5.6, V5.1 | M3, M4, M5 | 3.37 Local log 4 of 5: replies from the log, `local` is the default; 4.10 Grace, verifier and state per volume; V2.1 Released manifest **F**; 5.6 Metadata and data segments; V5.1 Volume ID is the uuid **F**; 3.28a M3 measurement: tools; 3.39a Fault tests: tools; 3.40 Memory when reading back; 4.23 No I/O error when all nodes start again |
| 14 | merged: 4.9, 5.9; **running**: 3.39b, 4.19 | M3, M4, M5; **gate of M3** | 3.39b Fault tests of the two levels; 3.28b M3 measurement; 4.19 No thread, timer or loop per volume; 4.9 Lease renewal; 5.9 Extents 1 of 2 |
| 15 | merged: V4.3; **running**: 5.10 | M3, M4, M5 | 3.38 Local log 5 of 5: many volumes; 4.13 Volume slots 2 of 2; V2.7 Commit interval; 5.10 Extents 2 of 2; V4.3 Lineage **F** |
| 16 | merged: 4.8, 4.11a | M4, M5 | 4.14 Lose one volume, keep the process; 4.8 LOCKT, RELEASE_LOCKOWNER; 5.11 Large deletes in batches; V4.4 Follow the parent's compaction; V5.2 Junction inode **F**; 4.11a Questions to the Linux client |
| 17 | **running**: V4.5 | M4, M5 | 4.15 Process-wide budgets; V2.2 Open on demand; 4.11b Kernel tests: locks, referrals, mkdir; 5.12 Streaming check; V4.5 Fork entry and first use **F** |
| 18 | open | M4, M5 | V2.3 Close when idle; 4.21 Stop, metrics, log without a loop over volumes; 5.8 READDIR by hash; 5.13 Backup and verify; 5.18 Runbook, fsck names objects; V2.6a Due markers: format and handing out |
| 19 | merged: V3.4 | M4, M5 | V2.8 Free the memory of volumes at rest; V2.6b Due markers: at a close and a stop; V3.4 Snapshots through the cluster **F**; V2.5 Listing opens nothing; 5.14 Restore |
| 20 | 4.20 merged | M4, M5 | V4.6 Removing forks, snapshots and volumes **F**; 5.20 Settings per volume **F**; 4.16 Placement by request, home nodes; 4.20 10,000 connections; V3.7 Checkpoint by mkdir |
| 21 | open | M4, M5; **gate of M4** | V4.8 Check with lineage, kill tests; 5.15 Fuzz decoders; 4.22 A volume follows its host; V2.9 Level per volume; 4.17 Density and cluster scale test |
| 22 | open | M5, M6 | 5.22a Scale gate: one volume; 5.22b Scale gate: many volumes and forks; 5.21 Kernel crash tests, several volumes; V4.7 Forks are found and opened, branch command; 6.2 Conflicting reclaims; 6.3 Check move target |
| 23 | open | M5, M6; **gate of M5** | 5.19 Format freeze; 6.1 Readiness check; 6.4 Expired state IDs; 6.5 Address per node; V4.13 Fork by mkdir **F** |
| 24 | open | M6, M7 | 6.6 Which clients held state; 6.7 Hard-mounted client tests; 7.3 Namespace replicas keep caches; V4.15 Limits for a whole tree; K1 TLS on the NFS port |
| 25 | open | M6, M7; **gate of M6** | 6.8 Slow store and nightly kills; 6.9 Kill tests on an aged volume; 7.1 State across a clean restart; V5.4 Namespace changes as admin calls; K2 Hosts and their keys |
| 26 | open | M7 | V5.5 Nested namespace volumes; V4.11 Checkpoint and fork in one call; V4.12 Expiry; V4.9 Detach; 7.7 Benchmark trends |
| 27 | open | M7 | V5.6 Move from the old table; V5.7 A million junctions; V3.6 Roll back to a snapshot; 7.8 Kernel matrix; K3 Rights on a volume tree |
| 28 | open | M7 | 7.2 Retire a node, audit; V6.1 Simulation with 1 million volumes, 250,000 open; V6.3 A billion names; V6.5 Agent sandboxes from end to end; V4.14 Admin tokens for some volumes and calls |
| 29 | open | M7 | 7.6 Replicas in a cluster; V6.2 One million volumes on RustFS; K4 State belongs to a host; K5 Range of user IDs; K6 TLS for the admin port and between nodes |
| 30 | open | M7 | V4.10 Divide a volume with a branch; V6.4 Requests against the cost table; K7 Change and withdraw rights while mounted; K8 Forks with rights of their own, strangers, failover of the tunnel |
| 31 | open | M7; **gate of M7** | 7.9 Cluster soak; 7.10 Published limits |

The stored format may change without migration until the freeze in wave 23,
because only test data exists. All thirteen **F** items (thirteen steps of the volume scale
design and the mark of the local log) come before it, and so does the work they rest
on. In wave 23 V4.13 merges before 5.19. The junction table is the one exception: the trial uses it, and V5.6 moves its few
lines into the new namespace later.

If V4.7 or V4.13 is late, the freeze need not wait for them: the record of V4.13 is only in
the local log, which is empty after the clean stop that an upgrade needs. The gate of M5
does wait.

The gate of M3 moved from wave 10 to 14 (2027-01-01), behind the local log: it measures
small files, and would otherwise judge a default that is replaced right after it. It does not
need item 3.38 (wave 15), which matters only once a node serves several volumes.

Checkpoints and forks with `mkdir` (decision 21) come as early as their work allows: V3.7 by
wave 20, V4.13 by wave 23. Expiry (V4.12) changed places with the rollback (V3.6), since
agents that cannot clean up reach their limits. The limits for a whole tree (decision 25) are
in force from V4.15 on, in wave 24; their fields come before the freeze. Until then a volume
limits only its own forks, and a fork cannot be forked. V4.11 comes two waves later: it changes
the same files as V4.15, and both in one wave would hold up the gate of M6.

Access by key (decision 26) comes after the trial has begun, in waves 24 to 30, in places that
were free. No other item moves, and nothing of it is stored before the freeze: 4.16, 5.19 and
V4.7 only make sure that an old build refuses what it cannot enforce. Until K7 and K8 are merged
and the cluster is `closed`, only hosts that the operator trusts may reach the port.

The separate volume split (once 7.4, 7.5 and 7.11) is dropped (owner,
2026-12-30). A volume is divided by branching it and removing the other half on
each side, without a long copy. V4.10 covers what branches alone do not: the short
write stop while the names change.

### Lanes

The owner decided that items run side by side in lanes, and that the next work overlaps with
the test and merge of the present one ([decision 27](#owner-decisions)). The rules below are
how we do it.

**When an item may start.** All of this must hold:

- Everything it needs (the tables below) is merged, or has passed both reviews. In the second case
  its branch starts from the reviewed ones, merged together, and takes over what still changes
  there. It never merges before them.
- No running item changes the same files. An item runs until it is merged. Once it has passed both
  reviews, the next one in [the table of files](#the-same-files) may start from its branch. If the
  first one in that table cannot start yet, a later one may go before it, unless an item of the
  longest chain would then have to wait for it. Two items that share only a few lines of a file may
  run together. The one that merges second adapts.
- There is room on the machine. **Three or four items are built at the same time**, all lanes
  together. This is a limit of load and disk: each item has a build directory of its own and runs
  all test suites, and tests that measure time mislead when more runs beside them. If more items
  are ready, the one with the longest chain behind it goes first (see
  [below](#what-limits-the-speed)).

If the next item of a lane has to wait, the one behind it may go first. Design may begin earlier,
as soon as the formats and interfaces that it builds on are settled.

**Both reviews** are one of function and correctness, and one of architecture and everything that is
not function: cost, memory, operation, tests. Both are done by agents that did not write the code.
What they find is repaired and checked again. Only then has the item passed.

**How results merge.** One branch and one pull request for one finished item, or for a few that
belong together. Nothing is left out: both reviews of each item, all suites, and the e2e and
nightly runs on the branch. After a merge the next branch takes in `main` and is tested again
before it merges.

**If a fault is found late** in an item on which another is being built, it is repaired in the
branch of that item, and the other one takes the repair over. If the repair changes a format, an
interface or a rule that the other one uses, work on the other one stops until the repair has
passed both reviews. Its own reviews then look at these places again.

**Gates and the freeze.**

- The gates pass in order. A gate is measured on one commit of `main` that has all items up to its
  wave. Items of later waves may be in it. 3.28b and 4.17 are built and merged when what they need
  is there. Their final run belongs to the gate. 5.22b needs the tests of 4.17, not the gate of M4.
- Everything that changes what is stored merges before 5.19. That is more than the items marked
  **F**: also 3.35, 3.38, 4.5, 4.6, 4.10, 4.16, 5.3, 5.6, 5.7, 5.9, 5.10, 5.11, 5.13 and V2.6.
- Nothing of waves 24 to 31 merges before 5.19. These items get their lanes when the freeze is
  near.

**The Test job on GitHub** is split into five jobs that run side by side: 7 to 8 minutes instead of
26 to 31. That is part of decision 27 and has no item number (pull request 102).

#### The items of each lane

All 67 items of waves 11 to 23, each one once, 6 of them in two parts. The first two lanes are the
NFS side, the next three the storage engine, the last one is packaging and tooling.

- *Needs* says what an item builds on, and so when it can start. Only items that are not merged yet
  are named; an item that is merged itself says so. What is needed through another item in the
  same row is left out. The reasons are in the [notes](plan-items.md).
- **"merges after 3.39b"** is less: the item can be built beside 3.39b, but 3.39b merges first. It
  then takes in `main` and is tested again, as always. Whoever needs the item also waits until
  3.39b has passed both reviews, and starts from both.
- *Gate* is the first one that waits for the item.

**Clients**: opens, locks, leases, connections

| Item | Needs | Gate |
|---|---|---|
| 4.5 Open state 2 of 2 | merged | M3 |
| 4.6 Lock range table | merged | M3 |
| 4.7 Lock operations | merged | M3 |
| 4.9 Lease renewal | merged | M3 |
| 4.10 Grace period per volume | merged | M3 |
| 4.8 LOCKT, RELEASE_LOCKOWNER | merged | M4 |
| 4.11a Questions to the Linux client: fake server and today's referrals | merged | M4 |
| 4.11b Kernel tests, the rest | – | M4 |
| 4.20 10,000 connections | merged | M4 |
| 6.2 Conflicting reclaims | – | M5 |
| 6.4 Expired state IDs | – | M5 |

**Volumes**: many per node, opened, closed and placed

| Item | Needs | Gate |
|---|---|---|
| 4.13 Volume slots 2 of 2 | –; merges after 4.19 | M4 |
| 4.14 Lose one volume | 4.13, 4.19 | M4 |
| V2.2 Open on demand | 4.14 | M4 |
| V2.6a Due markers: format, handing out | V2.2 | M4 |
| V2.3 Close when idle | 4.15, V2.1, V2.2 | M4 |
| V2.6b Due markers: at a close and a stop | V2.3, V2.6a | M4 |
| V2.5 Listing opens nothing | V2.2 | M4 |
| V2.8 Free the memory at rest | V2.3 | M4 |
| 4.16 Placement, home nodes | 4.15, V2.2 | M4 |
| 4.22 A volume follows its host | 4.16, V2.3 | M4 |
| 6.3 Check move target | 4.16 | M5 |
| 6.5 Address per node | 4.16 | M5 |

**Log and commits**

| Item | Needs | Gate |
|---|---|---|
| 3.35 Local log 2 of 5 | merged | M3 |
| 3.36a Local log 3 of 5: mark and loss **F** | merged | M3 |
| 3.36b Local log 3 of 5: restart and replay | merged | M3 |
| 3.37 Local log 4 of 5 | merged | M3 |
| 3.39a Fault tests: tools | merged | M3 |
| 3.39b Fault tests of the two levels | – | M3 |
| 3.40 Memory when reading back | merged | M3 |
| 4.23 No I/O error when all nodes start again | merged; what is left is in 6.5 | M3 |
| 4.19 No thread per volume | –; merges after 3.39b | M3 |
| 3.28a M3 measurement: tools | merged | M3 |
| 3.28b M3 measurement | 3.39b, 4.19 | M3 |
| 3.38 Local log 5 of 5 | – | M4 |
| V2.7 Commit interval | – | M4 |
| 4.15 Budgets | 4.19 | M4 |
| 4.21 Stop, metrics, log | 4.19 | M4 |
| V2.9 Level per volume | 5.20 | M4 |

**Files and directories**: the trees of a volume

| Item | Needs | Gate |
|---|---|---|
| 5.3 Snapshots 3 of 3 | merged | M3 |
| 5.7 Directory records | merged | M3 |
| 5.6 Metadata and data segments | merged | M3 |
| 5.9 Extents 1 of 2 | merged | M3 |
| 5.10 Extents 2 of 2 | – | M4 |
| V5.2 Junction inode **F** | – | M4 |
| 5.11 Large deletes in batches | – | M4 |
| 5.12 Streaming check | 5.10, 5.11 | M4 |
| 5.8 READDIR by hash | – | M4 |

**Bucket, snapshots and forks**

| Item | Needs | Gate |
|---|---|---|
| 5.23 Remove etcd | merged | M3 |
| V4.2 Missing segment is an error | merged | M3 |
| V5.1 Volume ID is the uuid **F** | merged | M3 |
| V2.1 Released manifest **F** | – | M3 |
| V3.4 Snapshots through the cluster **F** | merged | M4 |
| V4.3 Lineage **F** | merged | M4 |
| V4.4 Follow the parent's compaction | – | M4 |
| V4.5 Fork entry and first use **F** | – | M4 |
| V3.7 Checkpoint by mkdir | – | M4 |
| V4.6 Removing forks and volumes **F** | V2.6a, V4.5 | M4 |
| 5.20 Settings per volume **F** | V2.2, V4.5 | M4 |
| V4.8 Check with lineage | 5.12, V4.4, V4.6 | M4 |
| V4.7 Forks are found and opened | 4.16, V4.4, V4.6 | M5 |
| V4.13 Fork by mkdir **F** | 5.20, V3.7, V4.7 | M5 |

**Packaging, tools and proof**

| Item | Needs | Gate |
|---|---|---|
| 5.16 Server image and systemd | merged | M3 |
| 5.13 Backup and verify | – | M4 |
| 5.18 Runbook, fsck names objects | 3.38 | M4 |
| 5.14 Restore | 5.13, V4.5 | M4 |
| 5.15 Fuzz decoders | 4.16, 5.20, V4.6 | M4 |
| 4.17 Scale test | 3.38, 4.21, 4.22, V2.7, V2.8, V4.5 | M4 |
| 5.21 Kernel crash tests | 3.38, 4.16, V2.9 | M5 |
| 5.22a Scale gate: one volume | 4.19, 5.8, 5.12, 5.13, V5.2 | M5 |
| 5.22b Scale gate: many volumes, forks | 4.17, 5.20, 5.22a, V4.8 | M5 |
| 6.1 Readiness check | 4.14, 4.21 | M5 |
| 5.19 Format freeze | 5.14, 5.15, 5.22b, V2.6b, V4.13 | M5 |

- V3.4 goes before V4.5 although its wave is later, because it decides the fields of a snapshot that
  forks use.
- 5.22a runs as soon as it can, also before the gate of M4. It decides whether 5.10 stays,
  and a miss can change the format.

#### The same files

Who goes first where several items change the same files. A number without a letter stands for both
parts, a before b.

| Files | Order |
|---|---|
| core/engine/dirs.rs | 3.35, 5.7, V5.2, 5.8 |
| core/engine/{files,commit}.rs | 3.35, 5.6, 5.9, 5.10, 5.11 |
| core/engine/mod.rs | 5.3, 3.35, 5.7, 5.9, V5.2, 5.11, V2.8 |
| core/engine/{snapshots,dead_lists}.rs | 5.3, 3.35, 5.9, V3.4, V4.3, V4.5, V4.6, V4.13 |
| core/engine/check.rs, fsck | 5.23, V4.2, 5.7, 5.9, V5.2, 5.11, 5.12, 5.18, V4.8 |
| core/{store,space}.rs | 5.3, 3.35, 5.6, V4.3, 4.15 |
| core/wanted.rs | 3.35, V4.2, 5.11 |
| object/manifest.rs | 5.3, 3.35, 5.23, 3.36, 4.19, V2.1, V4.3, V4.6, 5.20 |
| object/volume.rs | 3.35, 5.23, 3.36, 4.19, V2.1, V4.3, V4.4, 4.15, V4.6, V2.3, V2.8, V2.6b |
| object/segment.rs, object/volume/compact.rs | V4.2, 5.6, V4.3, V4.4, 4.15 |
| object/gc.rs | V4.2, 4.19, 5.18, V2.6a, V4.6, V2.6b |
| object/liveness.rs | 5.23, 3.36, 4.19, V2.1, V2.2, 4.21, 4.16 |
| object/{keys,namespace}.rs | 5.23, V4.2, V5.1, V4.5, V2.6a, 4.16, 6.5 |
| object/local_log/, nfs/local_log.rs | 3.35, 3.36, 3.37, 3.38, V2.9 |
| server/{commit_loop,waiting}.rs | 4.5, V4.2, 3.37, 4.19, V2.7, V2.9 |
| nfs/state/, server/ops_open.rs | 4.5, 4.6, 4.7, 4.9, 4.10, 4.8, 6.2, 6.4 |
| nfs/{cluster,slot,ns_exec}.rs | 4.5, 4.23, 3.36, 4.10, 4.13, 4.14, V2.2, V2.6a, 4.16, V2.3, 4.22, V2.6b, 6.3, 6.5 |
| server/admin.rs | V3.4, 4.13, 4.21, 4.16, 4.22, V4.7, 6.1 |
| server/conn.rs | 4.20, 3.40, 4.21, V4.7 |
| object/segcache.rs | 3.40, 4.15 |
| server/{mod,exec,ops_names}.rs | 4.5, V4.2, 4.13, V3.7, V4.7, V4.13 |
| server/readdir.rs | V4.2, 5.8, V4.7 |
| deploy/, pr.yml | 5.23, 5.16, 3.37 |

- 4.7 and 4.9 change different files in nfs/state/, so they can run together.
- V2.1 changes in cluster.rs only the lines that start the grace period, as 4.10 does. 5.11 removes
  `large_change` from slot.rs and server/mod.rs. 3.36 changes a few lines of fsck. V4.7 also
  changes waiting.rs, 4.19 a little of nfs/local_log.rs, and V2.6a a little of volume.rs. Whoever
  merges second adapts.
- 5.7 and V5.2 each add a section to the manifest. 4.8, V2.5, V2.8, V3.4, 5.20 and V4.7 change only
  a little in the three files of nfs/. They merge when they are ready.
- The binary of the server, metrics.rs, nightly.yml, e2e and the helpers of the tests are changed by
  nearly every item, mostly by a few lines.

#### What limits the speed

The longest chains by what the items need, counted from wave 11. 3.35, 3.36a, 3.37 and 4.10
are merged. Each step can start when the one before it has passed its reviews:

| To | Chain | Steps |
|---|---|---|
| Gate of M3 | 3.35, 3.36a, 3.37, 4.19, 3.28b | 5 |
| Freeze (5.19) | 3.35, 3.36a, 4.10, 4.13, 4.14, V2.2, 4.16, 4.22, 4.17, 5.22b, 5.19 | 11 |
| Trial | The same, then the runs of the gate of M5 and the owner's start | 11 and the gate |

- To the gate of M3, 3.39b is as long as 4.19. To the freeze there are several chains of 11: one
  over 3.37 and 4.19 instead of 4.10 and 4.13, and one that goes on after V2.2 with V2.6a, V4.6,
  V4.7 and V4.13. So it does not help to leave V4.7 and V4.13 out of the freeze when they are late.
- **The files make it longer.** With the order in the table of files the chain to the freeze has 14
  steps, because many items change volume.rs, manifest.rs or cluster.rs. The chain to the gate of M3
  stays at 5.
- **Up to the freeze the machine limits more than the chain.** There are 67 items in waves 11 to
  23. If all were equally large, four at a time would need at least 17 turns, and three at least
  22. Up to the gate of M3 too: 22 items are 6 turns, and the chain has 5 steps. So the
  items of the chain always get a place first.

## Rules

- Until M5 is reached, ChurnFS holds **test data only**.
- Every bug fix comes with a test shown to fail on the old code.
- Every test runs automatically, in the PR checks or nightly.
- One behaviour has one owner: where two designs overlapped, one was dropped.
- **Order of priorities** (owner, 2026-12-30): no data loss and correctness,
  then scalability, then speed. The cost per node must not grow with the
  cluster, and the cost per commit must not grow with the volume.
- **"No data loss" means the promise of the volume's level** (owner, 2027-01-01,
  decision 20). At `s3` no confirmed change is ever lost. At `local`, the default, none is
  lost by a crash and restart on the same disk; after a takeover the volume is at one
  earlier state that it really had. Anything else is a fault at both levels: a mix of
  states, a loss that nobody is told of, a handle that leads to another file.
- **Each test says at which level it runs.** "Every acknowledged change is there" after a
  takeover is a test at `s3`. The same test at `local` restarts on the same disk, or
  compares with an earlier state.
- **An open volume costs memory only** (owner, 2027-01-01: hundreds of thousands of
  volumes per node). No thread, timer, request, metric, log line or fixed buffer
  for each open volume, and no loop over all of them, neither in a request nor in a
  round. Work is queued when a volume has some.
- A scale test compares two sizes and checks the ratio, so that it does not
  depend on the speed of the machine.

## Owner decisions

On 2026-12-28 the owner left the open questions to the implementer's judgement.
Decisions 1 and 3-9 therefore follow the recommendations; the owner can change
any of them. On 2026-12-30 the owner chose RustFS in place of AWS for all tests,
so decision 2 no longer blocks anything, and asked for scalability first, which
settles decision 9. The owner answered decisions 10 to 14, which come from the
volume scale design, on the same day, decision 16 on 2026-12-31, and on 2027-01-01
decisions 17 to 26 and a new answer to 13. Decision 27 is from 2027-01-02. Question 28 is open; it needs an answer before 5.19.

| # | Question | Recommendation | Blocks |
|---|---|---|---|
| 1 | What does the trial run on? | S3 volumes only (no image files), logs in the bucket, no etcd | M1 scope |
| 2 | Where are the S3 suites run? | On RustFS, with 80 ms of injected delay and a local stub for error codes RustFS does not return. A run on AWS is needed only before using AWS | Nothing |
| 3 | Do create, rename and delete wait for S3 before replying? | Yes at level `s3`. At `local`, the default, they wait for the log on the server's disk (decision 20) | M3 |
| 4 | What do clients see while S3 is down? | They wait, as with a hard NFS mount. At `local` only after about 10 seconds | M3 |
| 5 | Is trusting the user ID a client sends (AUTH_SYS) acceptable? | Yes for machines you administer on a private network. For others: a key per host, rights per volume tree and limited user IDs (decision 26). No Kerberos | M2 |
| 6 | Is client root treated as root? | Keep today's default, but the trial configuration maps root to an unprivileged user | M2 |
| 7 | How much data loss and recovery time is acceptable? | Nightly backup to a second bucket, a restore drill first, and another copy of the data elsewhere. For a failover: decision 20 | M5 |
| 8 | Must mounted clients survive a node crash? | Not promised in the trial. Later an address per node that a surviving node takes over; an address per volume does not work for millions of volumes | M6 |
| 9 | Does one server need to serve several volumes? | Yes. A node opens the volumes it is asked for, up to a limit of open volumes. The default stays 1 until the scale test (4.17) has passed. How many then: decision 17 | M4 |
| 10 | Do the format steps of the volume scale design land before the format freeze? | **Yes** (owner, 2026-12-30). The trial starts later, and its data never needs a migration for them | M5 |
| 11 | Is the namespace made of volumes, or a separate table? | **Volumes** (owner, 2026-12-30). A junction is a directory entry; V5.2 stores it | M5 |
| 12 | May a snapshot schedule skip closed volumes and catch up when they open? | Yes. The contents are the same, only the time of creation differs | M5 |
| 13 | What happens on deleting a volume that has branches? | **It is refused, and the answer says how many there are** (owner, 2027-01-01): "I'm fine with rejecting the delete of the parent. That way we can keep the name." No fork is ever deleted because its parent is: "A deleted parent doesn't delete branches." Before, such a volume was to be hidden. How: [design](volume-scale-design.md#removing-forks-snapshots-and-volumes) | M5 |
| 14 | Up to one second between commits when no client waits? | Yes. It lowers the cost of a volume under constant writing by a factor of ten. At `local` it is also about what a failover loses | M4 |
| 15 | Is a separate volume split needed? | **No** (owner, 2026-12-30). Volumes are divided with branches | M7 |
| 16 | May the logs still live in etcd? | **No** (owner, 2026-12-31). Both S3 and RustFS support logs in the bucket. etcd is removed completely before the format freeze, without a transition (5.23) | M5 |
| 17 | How many volumes does one node serve? | **Hundreds of thousands** (owner, 2027-01-01; before, the plan said 64). Taken as volumes that are open at the same time, since a closed one belongs to no node: 250,000, of which 1% are busy. Memory limits the busy ones, not a count | M4 |
| 18 | Does a client host use all nodes? | **No, a small subset** (owner, 2027-01-01). Any node can serve any volume, but a host has a few home nodes, three by default, and its volumes open there (4.16, 4.22). Volumes that hosts share stay with one owner, so these may need a connection more | M4 |
| 19 | May a volume be less durable, to be faster? | **Yes, per volume** (owner, 2027-01-01), for agent sandboxes. Which levels, and which is the default: decision 20 | M5 |
| 20 | When is a change confirmed? | **Once it is in a log on the server's own disk** (owner, 2027-01-01). This level, `local`, is the default everywhere, also in a cluster: "We have to accept the loss on failover." S3 is more durable than any local disk, and a volume that wants that for each fsync chooses the level `s3` and pays with latency. Snapshots and planned moves are in the bucket at both levels when they are answered; for forks see decision 21. What each level promises: [local log design](local-log-design.md#1-the-promise) | M3, M5 |
| 21 | How does an agent make checkpoints and forks? | **With mkdir in the volume, without admin access** (owner, 2027-01-01). `mkdir .snapshots/<snapshot>` is answered once the checkpoint is in the bucket. `mkdir .branches/<snapshot>/<name>` records the name of a fork, with the durability of the volume. The fork becomes a volume of its own when it is first used, and from then on its name is safe in the bucket. Names, not numbers, so that it is clear which subagent has which fork. Several mkdirs are not all or nothing. A checkpoint with forks cannot be deleted. How: [design](volume-scale-design.md#checkpoints-and-forks-through-the-mount) | M5 |
| 22 | Are forks with mkdir possible before an operator allows them? | **Yes, with defaults** (owner, 2027-01-01). If nothing is set, a tree (decision 25) may have 10,000 forks and ten times the size of its first volume in bytes. Our additions: at least 40 GiB, since each fork needs a first portion, and 100 checkpoints for a volume. Otherwise mkdir fails for every agent until an operator acts. Reasons for the numbers: [design](volume-scale-design.md#limits-for-a-whole-tree) | M5 |
| 23 | After a takeover that may have lost changes, does a program get its file locks back? | **No** (owner, 2027-01-01): "Yes, refuse the reclaim in that case". Such a program, for example a database, gets an error and must open the file again, instead of writing on top of older data. In every other case clients reclaim their locks in the grace period as usual: after a restart on the same disk, after a move, and at level `s3` (4.10) | M4 |
| 24 | At which level does the server image run without a directory for the log? | **At `s3`, until it is given one** (owner, 2027-01-01: "Yes, use S3"). A container cannot tell whether its directory lasts. The example deployment gives one (5.16, 3.37) | M3, M5 |
| 25 | What limits the forks of a volume? | **Two limits that the operator sets** (owner, 2027-01-01): "The max total number of forks should be configurable by the operator. We need 2 limits: 1/ max number of bytes per volume tree 2/ max number of forks inside a tree". A tree is a volume with all its forks and their forks. Our reading of bytes: what files and checkpoints still need, shared data once. The bucket can hold up to about four times as much until it is cleaned. Our addition: an operator can also limit what each fork of a volume may hold with everything below it, so that one runaway workspace does not use up the tree. How: [design](volume-scale-design.md#limits-for-a-whole-tree) | M5, M7 |
| 26 | How does a client prove that it may use a volume? | **With a key for each host** (owner, 2027-01-01): "go with TLS client certificates, WireGuard as the fallback", "go with one key per host" and "go with both, rights per volume tree and limiting user IDs". What the owner agreed to with these words: the host mounts the volumes, and sandboxes never see the key. A key gets read-only or read-write access to certain trees, and forks inherit that. The server limits which user IDs a host may claim. No Kerberos: "to heavy weight and centralized". When: "Yes, after the trial". Our proposals: the limit is a range, and an ID outside it is refused, not mapped; the nearest volume above that has a list decides; volumes without a list stay open until the operator closes the cluster; a right that is withdrawn is gone on all nodes normally after 5 s, at most after about 20 s. How: [access design](access-design.md) | M7 |
| 27 | Must a round of work be merged before the next one starts? | **No** (owner, 2027-01-02). Asked whether to "work in parallel lanes, overlap the rounds and split the GitHub test job", he said "Yes, tell the main session to do all three". As it was put to him: the lanes are the NFS side, the storage engine, and packaging and tooling; a lane starts its next item once what that needs is ready; the next work is designed and built while the present one is tested and merged. Real dependencies keep their order. No item is dropped or moved for it, no machine is rented, and there are no fewer reviews. The rules and the order [in the lanes](#lanes) are ours | Nothing |
| 28 | May a listing give the files of a large directory in random order, also for their data? | **Open.** Since 5.7 `ls -l`, `rm -r` or a copy of a directory that is larger than the cache reads inodes and data in random places ([figures](benchmark.md#directories)). The other way is a second record for each name, in the order of creation, for listings only, as btrfs has: more bytes for each name and more work for each create, rename and remove. Recommendation: keep one record, and decide with the figures of 5.22a, after 5.6 and 5.8 have made it cheaper. After the freeze a second record needs a migration | M5 |

## Milestones in detail

M0 to M2 were done before the waves; their items have no numbers and are listed
here. The items of M3 to M7 are in the tables of waves and lanes above, and with notes in
[plan-items.md](plan-items.md). Sizes are relative: S, M, L.

The plan started from an audit of the code at `408ec9b` on 2026-12-28. Unless a
problem is marked *reproduced*, it was found by reading code.

### M0. Stop the known data loss, make CI honest

Reached: all items are merged, and the nightly run of
[e2e.yml](../.github/workflows/e2e.yml) passed on 2026-12-30, 12-31 and 2027-01-01.
One of its profiles, `namespace-etcd`, went away with etcd in item 5.23.

| Item | Size |
|---|---|
| **COMMIT must not stage a commit itself.** It can overlap the background commit, and the client then gets OK for data in no manifest (*reproduced at engine level*). Mark the transaction dirty and wait, as FILE_SYNC writes do (`server.rs` `op_commit`) | S |
| **Correct `NFS4ERR_GRACE`.** It is 10032 in `nfs4.rs`; RFC 7530 says 10013. Clients cannot recognise the grace period after a restart. Assert every error code as a literal number | S |
| **Blocking locks must exclude each other**, with a proper "denied" reply | S |
| **Run the Compose e2e profiles in CI.** First check that the runner has an NFSv4.0 client | M |
| **No green jobs that test nothing**: the nightly loom job runs 0 tests, and etcd tests pass when skipped | S |
| **`mkfs --size 1T`** fails (*reproduced*) though the README uses it. Correct the README and the security doc | S |
| **`--cluster` rejects flags it ignores today** (snapshots, quota, max clients) | S |

**Done when:** the COMMIT and error-code tests fail on `408ec9b` and pass on
main; two clients can never both hold an exclusive lock; each e2e profile is
green three nights in a row, with at least one step using a real grace period.

### M1. Commit engine correct

The COMMIT fix closes the main path. The commit state itself still allows
overlaps: 13 small tests written during planning all fail on `408ec9b`. They
cover lost data, spurious errors, a healthy owner fencing itself and, on image
files, corruption after a crash.

All items are merged. Of the gate, the seven nights are open. Only nights count in
which [nightly.yml](../.github/workflows/nightly.yml) ran the acknowledgement check
and passed: three so far, 2026-12-31 (the first with that check), 2027-01-01 and 2027-01-02.

| Item | Size |
|---|---|
| Move the transaction state into its own file and point the loom models at it | S |
| Fault-injection test helper for the store: delay, failure of the nth call, short read | S |
| **At most one commit in flight.** *Stage* captures roots, space map and free queues together; *write* is retried unchanged; *finish* acts only on the commit in flight. A failed stage is remembered, never acknowledged | L |
| Count deferred frees and dirty bytes correctly across a commit | S |
| A handoff commits first, then names the successor | S |
| **Never commit a half-applied change.** A rename whose S3 read fails midway stays half-done in memory and is then committed | S/M |
| After an unknown PUT result, resend the identical manifest, so an owner does not fence itself | S |
| Check acknowledgements under real concurrency, nightly | M |

**Done when:** all 13 tests pass in the PR checks; the acknowledgement check
runs seven nights with random faults and loses nothing; a rename with every
possible single read failure leaves the old or the new state, never a mix.

Nights before the local log count: they test level `s3` and the commit engine, which
both levels use. Since 3.37 a night runs both levels, and counts if each keeps its
promise.

### M2. Users are separated

All items are merged.

| Item | Size |
|---|---|
| Refuse rename and link across volumes | S |
| Admin port on loopback by default; token for `/move` and `/handoff`; timeouts | S |
| New files belong to the caller | M |
| Permission checks on reads (ACCESS, LOOKUP, READDIR, OPEN, READ) | M |
| Permission checks on changes (create, remove, rename, link, write, SETATTR, sticky bit) | M |
| Client allow-list, read-only clients, root squash | M |
| Kernel-client test suite with several users | M |

Two rules the review added: an execute-only program must still open, and an
owner may "change" a file's owner to the value it already has.

**Done when:** the owner/group/other/root matrix passes in the PR checks and
matches ext4, and a client outside the allow-list is disconnected.

The matrix (p76, p78, p79, p80) runs in the PR checks (job "Tests (nfs)"). The
comparison with ext4 through the Linux client, and the export rules with real
clients, run nightly (modes `users` and `exports` in [e2e](../e2e/README.md)).

### M3. Correct on S3, with bounded cost

Items: 3.1 to 3.39.

**Gate (wave 14).** On RustFS with 80 ms injected delay, the store and
single-node suites pass three times in a row and no segment, page or manifest
key is written twice. The acknowledged-change check covers create, open with
create, remove, rename, link and setattr, over 20 consecutive seeds with kills and
takeovers at each level. At `s3` nothing is lost. At `local` nothing is lost when the
server starts again on its disk, and after a takeover the volume equals one earlier state
whose loss was confirmed within 10 s; no log is replayed over another owner's work, and no
handle leads to another file. A two-minute outage causes no application
error, no lost lock and nothing applied twice. Unpacking 80,000 small files
completes at `local` with one client and with 64, and at `s3` with 64, and is measured ([3.28](plan-items.md#328-m3-measurement-on-rustfs-s)). Requests per node and round are the same for 3 and
1,000 volumes in the cluster, for 1 and 100 volumes owned, and for 3 and 50
nodes, apart from the controller's one request per node. With 500,000 live segments a
one-file commit uploads under 200 KB. Open needs the same number of requests at
1,000 and 5 million segments. A taker that is not the controller waits once.

### M4. Client state is right, and a volume is open only while it is used

Items: 4.1 to 4.22, V2.1 to V2.3, V2.5 to V2.9.

**Gate (wave 21).** With a kernel client, two open files, two ranges in one
file, F_GETLK and SQLite writers from two clients work, and a two-minute stream
keeps its lock. Every known pynfs and pjdfstest failure is explained. OPEN plus
CLOSE with one million other opens takes at most twice the time without them. One
process holds 250,000 open volumes on the in-memory store and 10,000 on RustFS, 1%
of them busy, within the limits [below](#density): at rest they cause no request
and no thread, and a request takes as long as with one volume. Fencing one leaves
the others serving; a crash takeover of one never returns GRACE on another. With a
limit of 1,000 open volumes a node serves a file from each of 10,000 closed ones,
and once they have closed again it makes no request for them. A host with thousands
of volumes uses only its home nodes and the node it mounted
through.

### M5. Snapshots and branches, format measured and frozen, then the trial

Items: 5.1 to 5.23, V3.4, V3.7, V4.2 to V4.8, V4.13, V5.1, V5.2.

5.17 found one fault and repaired it, *reproduced*: a node that had just started
told clients that the volumes of the cluster do not exist (NOENT, STALE, an empty
root), until it had read the junctions.

**Gate (wave 23).** Go only if M3 and M4 are done and no open bug loses or
exposes data; 5.22 passed; a restore from a second store matches every
checksum; the crash suite passes 20 consecutive seeded runs in which each volume keeps the
promise of its level, with both levels on each node;
the streaming check is clean on aged volumes with snapshots and branches; the
stored volumes open. Every **F** step is merged. No order of first using a fork,
removing its name or its snapshot, compacting the parent and crashing deletes a segment that a
fork uses. An agent makes checkpoints and forks with mkdir from a container.

**Trial limits:** at most 100 GiB and one million files per volume, and at most
8 open volumes per node set by --max-volumes (far below decision 17 on purpose: the
kernel crash tests of 5.21 run with few volumes), but never above what 3.28, 4.17, 5.21
and 5.22 really ran on RustFS; one spare node, so the others can take over a
failed node's volumes within the limit; S3 volumes only; private network; root
squash on; a second copy elsewhere; clients may need to remount after a crash; a volume whose last seconds
matter is set to `s3`, and everybody who uses another one has been told what a takeover
loses;
no branches of volumes with real data, since backup refuses them (5.13).
Raise the limits later from the soak results. Starting real data is the owner's
step.

### M6. Rely on failover

Items: 6.1 to 6.9.

**Gate (wave 25).** A mounted client with an open file and a lock resumes
without an application error in 20 of 20 crashes and 20 of 20 moves, within 135
s at default settings. For the crashes the volume is at `s3`, or at `local` and at rest for two
minutes. In 20 more crashes the volume is at `local` and busy. With a takeover it is at one
earlier state, its holders of locks get an error, and the loss is reported and within the
limit. With a restart on the same disk nothing is lost, and nobody takes the volume over. No
conflicting lock is granted. When clients
ask for 25,000 volumes of a dead node at once, 10 survivors serve them within 30 s
in the simulator (45 s if the controller dies too). Delay below the ownership limit causes no takeover in one
hour.

### M7. Millions of volumes, production

Items: 7.1 to 7.3, 7.6 to 7.10, K1 to K8, V3.6, V4.9 to V4.12, V4.14, V4.15, V5.4 to V5.7, V6.1 to V6.5.

**Gate (wave 31).** A 72-hour soak on RustFS with a crash at least hourly, half
of the volumes at each level, loses nothing that was promised, fsck is clean on every volume and memory grows under 5% between hours
12 and 72. Dividing a volume under a constant writer, with a crash and a move
of the volume at every step, loses nothing at `s3`, and at `local` nothing when the node
comes back on its disk; without a crash it pauses writes to
the moved directory for under 5 s. One
million volumes, branched from one image, exist on RustFS, and 1,000 of them
chosen at random open, take writes and snapshots, and close. One node holds 250,000
of them open for an hour while 1% are used. A branch of a
mounted volume appears in under 1 s with 20 ms of added delay. A host without a right gets nothing from
a closed cluster, also with forged handles, and a key that is withdrawn stops working on all
nodes within 20 s, also while one of them cannot read the store. Limits
are published, each marked measured, simulated or untested on AWS. Someone
other than the author has done an upgrade, a restore and a node replacement, and has added a host,
changed its key and withdrawn it, from the runbook (needs the owner).

## Scale targets

These are goals to test for, not results.

### Where they are measured

- Simulator: many nodes in one process on the in-memory store, with counted calls and injected delay. A short form runs in the PR checks.
- Large-volume store (3.29): in memory, keeps metadata in full and generates data blocks. For table, open, delete and check tests.
- RustFS in Colima: real server processes, kernel clients, Toxiproxy for delay. The running VM has 18 CPUs, 16 GiB of memory and a 200 GiB disk. Do not resize it; use a separate Colima profile if more is needed.
- Local HTTP stub: error codes that RustFS does not return.

### Cluster

| Target | In memory | RustFS and Colima |
|---|---|---|
| Idle requests per node and round: at most 6, however many volumes are open (5 since 3.26). The controller adds one per node, and from 4.16 on one LIST per 1,000 nodes and one GET per node every 30 s | simulator, 3 and 50 nodes, 3, 1,000 and 250,000 volumes; counts per node equal | 4 nodes, 40 volumes; compare /metrics with the RustFS request log |
| A closed volume causes no request | simulator, 30 simulated days | 10,000 closed volumes, RustFS request log |
| First access to a closed volume: at most 9 requests, plus 2 per volume a branch inherits from | in-memory store, counted | time with a kernel client |
| 250,000 open volumes on 10 nodes, 100,000 of them on one; a round under 2 s | simulator, 20 ms per call | no |
| 25,000 volumes of a dead node, all asked for at once, served in 30 s by 10 survivors; 45 s if the controller dies too. Requests and CPU per volume do not depend on how many the dead node had | simulator, default timings, 20 ms per call, taker not the controller; the ratio at 1,000 and 250,000 without delay | 1,000 volumes on 3 survivors |
| All 250,000 volumes of a dead node asked for at once: served in 5 minutes, those with a waiting client first, at most 3,500 PUT and LIST per second in the cluster | simulator, 20 ms per call | no |
| Draining a node with 100,000 open volumes, 1,000 of them busy and 10% with open files: empty in 10 minutes. At most 2 requests on the old owner for a volume without opens, 12 in all with opens; no volume stops for more than 5 s. *Does not hold for volumes that hosts have mounted: each takes a connection ([proposal](plan-items.md#what-411a-changes))* | simulator, 20 ms per call | 1,000 volumes |
| A host with 10,000 volumes of its own uses 3 nodes and the one it mounted through, also after volumes moved between hosts, and one more after a crash, a drain or a rolling restart. 10,000 hosts on 100 nodes, which mount through addresses spread over all nodes: at most 500 connections per node instead of 10,000. *Plus one for each volume that moved while it was mounted ([R3](plan-items.md#answers-of-411a))* | simulator | 4 nodes, 3 kernel clients with 100 volumes each, 2 home nodes |
| Fencing one volume does not interrupt the others | simulator | kill, pause and cut steps |
| A node that was killed and starts again on its disk within 10 s keeps its volumes: those with records in the log are served 10 s after the start (2,500 of them), and no other node takes one | simulator, 20 ms per call, 250,000 volumes owned | kill and start under load (4.17, 5.21) |

### Density

One node with 250,000 open volumes, 2,500 of them busy (decision 17). Busy means one
read per second and one small write with COMMIT every 10 s: 250 commits and about 500
PUT per second in all, roughly $6,500 a month (estimate). "Today" was
measured on 2027-01-01 (macOS, release build, in-memory store), with the threads of
the volumes switched off where there are more than 4,000.

| Target | Today | Item |
|---|---|---|
| An open volume at rest takes at most 16 KB: 250,000 in 4 GiB | 9 KB, without its threads | 4.19 |
| One that was used is back at 16 KB a few minutes later | keeps up to 8 MB after reading 5,000 files | V2.8 |
| The busy ones share a fixed budget, 8 GiB by default | no common limit: up to 256 MB of unsaved data and 40,000 tree nodes each | 4.15 |
| Number of threads does not depend on the number of volumes | 2 per volume. 4,000 idle volumes keep 7.5 cores busy; macOS refuses 10,000 | 4.19 |
| No request at rest. After a takeover from a broken session at most 8 per volume, spread over an hour, plus the deletes; after a clean end none, unless garbage is due | 16 to 28 per volume in the first half hour | 4.19 |
| No step of a request or of a round takes longer with 250,000 volumes than with 1 | 105 ms for each change that starts at the root; the beat grows to 8 MB and must be sent every 2 s | 4.13, 4.16 |
| `/metrics` has the same size with any number of volumes | 370 MB | 4.21 |
| A clean stop sends requests only for volumes with unsaved data or with the mark of the local log (changed in the last minute). 10,000 of them take under 30 s at 80 ms per request (estimate) | so already, but it starts a thread for each volume, and one failed commit makes it look like a crash for all | 4.21, V2.1 |
| One million open files, 500 bytes each; 10,000 connections, 100 KB each | 250 bytes, and an OPEN costs the same with them; 65 KB on Linux after 1 MiB in each direction | 4.4, 4.20 |

In the PR checks: 10,000 volumes on the in-memory store, counted threads, requests
and bytes, in under a minute. Nightly: 250,000. On RustFS: 10,000 in 4.17, 50,000
in 5.22 and 250,000 in V6.2, there with a server limited to 10 GiB and a budget of
4 GiB for the busy volumes.

### Replies from the local log

Level `local`, items 3.33 to 3.39. The figures and how they were chosen are in the
[local log design](local-log-design.md#9-to-be-measured); all are estimates until 3.28,
V2.7 and 4.17 measure them.

| Target | In memory | RustFS and Colima |
|---|---|---|
| A change is answered after one sync of the disk, whatever the delay of the bucket | simulated disk and delay | 0 and 80 ms, one client and 64 |
| Busy volumes share syncs: 2,500 that write at once need no more per second than 25 | simulated disk | one server, after 4.13 |
| The log holds at most twice what is not in the bucket, and 256 MiB, also while one volume cannot upload | simulated disk | Toxiproxy delay |

### Snapshots, branches and the namespace

| Target | In memory | RustFS and Colima |
|---|---|---|
| Creating a snapshot: same bytes and requests at 1,000 and 10 million extents | large-volume store | time on the filled volume |
| First use of a fork: at most 12 requests one after the other for the first fork of a parent on a node, 5 for the next ones (up to 1,000 names, parent unchanged; one more with an expiry, and for each further or changed level of its snapshot tree), equal at 1 GiB and 1 TiB | large-volume store | 100 forks of a mounted 50 GB volume, each under 1 s with 20 ms of added delay |
| 1 million volumes on 50 nodes, 250,000 open: requests per node as with 1,000 volumes | simulator | 1 million real volumes, branched from one image |
| 1 billion names: a path is found with at most 2 more requests than with 1 million | generated store | no |

### Agent sandboxes

A host runs many sandboxes, each with a workspace on a volume of its own, most of
them idle ([agent-sandboxes.md](agent-sandboxes.md)). Measured in V6.5, with 20 ms of
added delay per request.

| Target | Item |
|---|---|
| Checkpoint and fork of a busy sandbox into 10: 99% of the forks can be read through the mount within 1 s of the call. Into 100: within 3 s, if 32 processes open them at the same time | V4.11 |
| Checkpoint with mkdir of a volume with little unsaved data: 99% within 0.5 s | V3.7 |
| 1,000 names of forks with mkdir from one host at level `local`: at most 1.5 times as long as 1,000 round trips and syncs of the log one after the other, measured in the same run. That is about 1.5 s where both together take 1 ms. In a volume that is a fork itself, at most 10 calls to its parent more | V4.13, V4.15 |
| First use of a fork: 99% within 1 s, from three hosts with 32 at the same time each. 1,000 at once from one host: within 3 s | V4.7 |
| One client unpacks 40,000 small files in under 5 minutes, at level `local` on a disk that syncs in 1 ms. At `s3` it takes about 1.8 hours (from 3.27) | 3.37 |
| Roll back to the last checkpoint in under 1 s, whatever was written since | V3.6 |
| 1,000 sandboxes of three hosts: each host talks to its home nodes and the node it mounted through | 4.16, 4.22 |
| Data and names of all volumes of a tree together never pass its limits; what deletions write anew may, for the length of a commit. A fork that stays below half its first portion (8 MiB of 16) causes no request to another volume; one that grows to 1 TiB, about 50 calls to its parent | V4.15 |
| Expired sandboxes without forks are out of the namespace within a day, and their objects are gone within three. Each generation of forks adds up to a day | V4.12 |

### One volume

All rows run again in 5.22a. A row that a later change of the format touches runs once more in 5.22b.

| Target | In memory | RustFS and Colima |
|---|---|---|
| One-file commit uploads under 200 KB with 500,000 live segments (1 TiB) and under 500 KB with 5 million (10 TiB) | synthetic segment table | 50-100 GB fill if disk allows; table and manifest bytes from metrics |
| CPU and memory per commit equal at 1,000 and 5 million segments | synthetic segment table | no |
| Table bytes per changed block when a commit overwrites 1,000 random blocks: at most 0.7 KB at 1 TiB and 3.2 KB at 10 TiB (model in 3.16; 2.0 and 4.3 KB on a volume that was overwritten at random many times) | synthetic segment table | fio random write |
| Open and takeover: same number of requests at any size, with and without snapshots | large-volume store, 1 and 100 GiB; synthetic table, 1,000 and 5 million segments | time a takeover on the filled volume |
| Manifest size stays flat over 10,000 commits with a reader pin | in-memory store | commit loop on RustFS |
| 40,000 one-file commits end in under 1,000 objects | in-memory store: about 735, each night (5.5) | list the bucket after the 80,000-file unpack |
| 10 million files; one million names listed with work proportional to their number | large-volume store, count node reads | one million files through the project's client; 100,000 names through a kernel client while another deletes |
| `ls -l` and `rm -r` of one directory with one million files that were made in the order of their names: no target yet, the figures are for question 28 | `listing_cost`, count segments fetched per file | the same through a kernel client |
| Deleting a 100 GiB file never delays others by more than 1 s; a sparse 1 PiB file goes in under 1 s | large-volume store | sparse and 20 GB files |
| Extent node bytes: sequential at least 2.5 times fewer; small files and random overwrites at most 5% more | large-volume store | no |
| Check of 100 million blocks in under 500 MB of memory; fewer blocks if building takes too long | large-volume store | filled volume |
| Second backup after a one-file change: same number of requests at 1 and 100 GiB | large-volume store | two RustFS instances |

### Clients

| Target | In memory | RustFS and Colima |
|---|---|---|
| 10,000 connections per node (4.20), and again with TLS (K1, [figures](access-design.md#12-figures)) | the project's own client over loopback | a few kernel clients plus the project's client in containers |
| OPEN and CLOSE with one million other opens, in one volume or in 250,000, at most twice as slow as with none | in-memory store | no |
| With 100 ms per PUT and 64 connections, the commit rate stays flat and changes per commit grow | in-memory store with delay | Toxiproxy delay |
| One host with 32 parallel fsync writers shares commits | in-memory store with delay | kernel client with fio |
| A cold read with a 2 s store delay holds up others by at most 300 ms | in-memory store with delay | Toxiproxy |

### Node

- One node alone: under 4 GiB with 10,000 open volumes, 100 of them under load, and budgets set for that. For 250,000 see [density](#density).
- Four-node and soak runs: budgets set for 1.5-2 GiB per node, enforced by Compose. Memory growth under 5% between hours 12 and 72.

### Conditions

- Throttles are off in all measurements.
- A run fails if any container was killed for memory.

## Backlog, with what brings an item back

- Event-loop server: a node needs more than about 10,000 connections, which 4.20 reaches with a thread each, or 4.17 finds that a cold read in one volume holds up the other volumes of the same client for more than 300 ms.
- One-PUT commits: V6.4 shows that small commits dominate the cost.
- Local disk cache, parallel execution on one connection: a measured speed need.
- Merging a branch into its parent, creating empty volumes with mkdir, balancing of busy volumes: a user asks for them.
- A limit for several trees together, or for the whole cluster: an operator runs many trees and cannot bound the bucket by adding up their limits.
- Taking unused allowance back from the other forks when a tree is full: V4.15 measures that much of it stays unused.
- Extended attributes in the trees: when NFS clients can set them. Until then the limit is documented.
- Delegations: a client that makes many files at level `s3`, or on a slow disk, is too slow. With a write delegation the Linux client need not send a COMMIT when it closes a file. It needs calls from the server to the client.
- A copy of the local log on a second node before the reply: a user wants both fast replies and no loss at a failover. It costs a network round trip, and the two nodes must agree who may replay.
- The local log for image files: somebody needs many small files on a single server without a bucket.
- Opens and locks in the local log, so that a crash and restart needs no grace period: 7.1 shows that the grace period matters after crashes too.
- A taker that waits longer for an owner with records in its log (an option, off): clusters that lose power as a whole lose too much.
- A tail that may not be replayed opened as a branch, to look at what was lost: somebody needed the files of a lost tail.
- A driver for Kubernetes (CSI) that makes, forks and removes volumes: a user wants to run ChurnFS there. It would use the calls of V4.11 and V4.12, with a token of V4.14.
- Certificates of the operator's own CA, known by name, with lists of withdrawn ones: hosts come and go too fast to register each key.
- User IDs mapped for a host, first "all its users are one": a machine whose users cannot have IDs of the cluster, such as a laptop.
- A root that is root only over files in the range of its host: hosts that each need root share a tree that they may write.
- A right `fork`, to read a volume and make forks with mkdir that only the own host can use: giving each host a fork of the image (K8) is too much work. Moving such a fork to another host needs an answer first.
- TLS in the kernel (kTLS): K1 misses its numbers.
- The table of hosts in parts, so that a change does not rewrite it all: more than about 10,000 hosts change in a day.
- Reclaim for S3 volumes, separate delete credentials, OPEN_CONFIRM, VERIFY, NVERIFY, fatal fsync errors on image files: no trigger yet.

## Unplanned work

Known and open, but in no item and no wave. Most of it was left over by
[earlier plans](history.md). Nobody has decided when, or whether, it is done.

**Faults and warnings**

- `churnfs-replicate` and the automatic promotion of a standby can lose data
  ([scaleout.md](scaleout.md#known-faults),
  [v40-state-partitioning.md](v40-state-partitioning.md#43-state-change-log-the-failover-story)).
  Both concern image files only. The documents warn; the code is not repaired.
- The faults that pynfs and pjdfstest found and no item covers: the lines with `open`
  in `pynfs-expected.txt` and `pjdfstest-expected.txt`
  ([e2e/README.md](../e2e/README.md#conformance-runs)).
- REMOVE of a file, or RENAME over it, deletes its data at once, although another
  client has it open: what that client reads or writes next fails (NOENT, and CLOSE is
  STALE, pynfs RNM21). A client hides this from its own programs by renaming the file
  first. A repair needs the orphan list of 5.11 and the open files of 4.4.
- Without `--cluster` a server takes its volume over before it binds its port. If the port
  is taken, or the address is not one of the machine, it exits with status 1, and each
  restart by a supervisor is a takeover, which
  [skips 2²⁰ file numbers](architecture.md#who-owns-a-volume). To bind first is no repair:
  a standby on the same host and port may wait today while the owner serves.

**Image files**

- Creating a snapshot reads the whole extent tree. Items 5.1 to 5.3 change that for
  object volumes only (5.1 and 5.2 are built: neither creation nor deletion depends on the size there).
- Overwriting blocks in place that no snapshot shares. The owner approved it on
  2026-10-05 for blocks at least two commits old; it is not built. It needs a log
  to be safe in a crash
  ([security-decisions.md](security-decisions.md#5-deferred-a3-full-in-place-overwrite)).
- Quotas count the file size, so holes count and blocks that only a snapshot keeps
  do not. This holds for object volumes too.

**Many clients**

- Handing the state over before an upgrade, and putting off clients when too many
  reclaim at once
  ([v40-state-partitioning.md](v40-state-partitioning.md#44-reclaim-for-when-it-still-happens)).
- The server looks for new connections every 10 ms instead of waiting for them.

**Speed**

- A READ copies the data several times on its way into the reply.
- Data read ahead goes into the page cache only, so it does not save system calls
  ([benchmark.md](benchmark.md#reading-ahead)).
- `fio` over a mounted volume was never run to measure
  ([how to](benchmark.md#fio-over-a-mount)).
- Parallel reads on 16 cores: the goal is 8 times the speed of one reader. The
  measurement exists (`p4_parallel_reads_scale`, by hand only), but no machine with
  16 cores has run it. CI checks that 16 reads are in the device at once.

**Tests and CI**

- `scripts/perf-gate.sh` is run by hand only. The owner decided on 2026-10-05 not to
  raise its reference values, but `commit_p99` still has the value that was raised by
  25% the day before, when the bitmap got its checksums. The owner has to say which
  one holds.
- No clippy, Miri, ThreadSanitizer, `cargo-deny` or `cargo-audit` in CI, and no
  `fsx`, `fsstress` or xfstests through a kernel client.
- The corpus of the present fuzz targets is not kept from night to night (item 5.15
  does it for the new ones).
- Not tested: macOS clients in automated tests; how a kernel client behaves under
  `--client-ops-per-sec` and the other limits; a client that does not read its replies
  during a stop; that the audit log reaches stderr; reading and writing one file at the same
  time; a snapshot of an empty file; reading a snapshot with damaged data; the NFS
  error for every engine error; opening an image with 10 million inodes in time.
- Many test files are named by the phase that made them (`p42_…`), not by topic.

## What only the owner can do

Starting real data in M5, publishing an image to a registry, the runbook
exercise by another person, keeping the Mac awake for the 72-hour soak, and any
AWS run.

## Main risks

### Unproven without AWS

- Latency, its spread and throughput, and so the real number of durable operations per second.
- Conditional create under real contention, including 409 answers, and throttling with 503. The stub shows only that the code reacts correctly.
- Request limits per key prefix, and actual cost.
- IAM roles, token refresh, bucket policies, versioning with lifecycle rules.
- Partial failures and consistency of a distributed store. The RustFS here is one container on one disk.
- If the target becomes AWS, run the store suites, one outage test and a cost check there first. The trial can run on RustFS, but its durability is then that of one disk.

### Main technical risks

1. Segment table (3.16-3.18, 3.30) and packs (5.4, 5.5) change commit and garbage collection, where a mistake deletes live data. Since 5.5 the compaction does not compare the live count with the trees any more. What [replaces it](garbage-collection.md#compaction): an error on every double release, no deletion from unmerged pages, the replaced object kept for its full delay, a comparison with full reachability in tests, nightly runs and the soak, and a clean streaming check before the trial. A block freed wrongly just once is found only by the last two, so they are gates.
2. Snapshots by block number (5.1-5.3) are correct only if numbers are never reused and a snapshot closes all open segments. A test compares the result with full reachability after random operations.
3. Volume slots (4.12-4.16). With 250,000 volumes in a process, a crash or a wrong exit takes all of them away until other nodes have opened them. Exiting the process clears all old state today; that safety goes away. Mitigation: exit if a slot cannot be torn down in time, a new verifier and epoch per acquisition, and a default of 1 until the scale test passes.
4. One lease per node (3.26) covers all its volumes. It rests on the conditional replace of the store: either the owner's beat or the break of its session succeeds, never both. If that fails, two owners can serve reads for a short time. A test runs all orders. A failed beat affects every volume of the node, which can be 250,000. Processes from before and after 3.26 must not run together: stop all, then start ([storage-layout.md](storage-layout.md#sessions-and-claims)).
5. A moved client that the target already knows under another ID (4.10). The Linux 4.0 client uses another name there, and never renews its old ID there, only at the source if it has another volume on it ([R7](plan-items.md#answers-of-411a)). How it takes two IDs with one lease is not known. If it fails, such a move uses a grace period instead of handed-over state.
6. The trial waits for about twenty format pull requests, the work under them, and a scale gate. The freeze moved from wave 17 to 23 for branches and closed volumes (decision 10). The gain is that real data never needs a migration for them. If the trial becomes urgent, 5.6 and 5.9/5.10 could wait, at the price of a migration later.
7. Random overwrites on volumes near 10 TiB write 3 to 4 KB of table per changed block, in about 740 to 1,120 small objects per commit of 1,000 blocks, by the model in 3.16. This is accepted, since speed is second.
8. The controller is the only watcher of all sessions. If it dies together with another node, detection of the second takes up to 15 s longer.
9. Dividing a volume does not carry locks over, and clients must reopen files at the new path. Space is freed only once the branch is detached. Both are limits of the first version, not faults.
10. Branches (V4.3-V4.7) let a volume read segments that another one owns. A wrong order between the first use of a fork and the removal of its name or snapshot deletes data that the fork needs. The rules are in section 6 of the volume scale design; V4.6 tests all orders and V4.8 kills nodes at random, both before the freeze.
11. Closed volumes (V2.1-V2.3) have no owner. A lost answer to the "released" manifest must keep the volume stopped until the result is known, or two nodes serve it.
12. Density (decision 17). When a node with 250,000 volumes dies, other nodes send about 9 requests for each one that is asked for, 2 million in all, at perhaps $4 (estimate). S3 slows down a bucket whose load rises that fast; RustFS cannot show this. The nodes therefore limit how many volumes they open at once, and those that clients wait for come first. Smaller nodes lose less at a time: the limit per node can be set.
13. Several items build on today's two threads per volume until 4.19 replaces them. An item that merges before 4.19 must not add a new thread or timer per volume.
14. Home nodes (decision 18) know a host by its address. Hosts behind NAT, or that share many volumes, need a configured group. The Linux client drops a connection that it no longer needs, and follows a referral for a volume it has mounted, but each volume that moves in this way has a connection of its own ([R2 to R4](plan-items.md#answers-of-411a)). So two targets of the [cluster](#cluster) do not hold for mounted volumes.
15. The local log (3.33-3.39) is a second way to confirm a change and a second way to recover. A record that replays differently, or a log that is replayed over the work of another owner, damages a volume without an error. What guards against it: one rule for replay, which reads only the manifest; a comparison of every replayed change with its record; kinds without a record wait for the bucket; and the tests of 3.39 before the gate of M3.
16. With level `local` a takeover by mistake loses confirmed data, where it cost only time before (decision 20). Long pauses of a virtual machine or a laptop are the likely cause. The crash tests count takeovers that nobody wanted, and 6.8 measures them.
17. Whoever reads only "fsync returned" expects more than `local` gives after a failover. The README, the runbook (5.18) and the output of the command that makes a volume must say it.
18. Checkpoints and forks with mkdir rest on how the Linux client treats a directory with another fsid, and referrals. Version 6.8 does what the design needs ([F1 to F9](plan-items.md#answers-of-411a)), against a fake server, on one condition: the handle that mkdir returned always answers with attributes, never MOVED. Otherwise a host gets I/O errors for a fork that it made half a minute before, and a test that uses the fork at once does not show it. Other kernels may not; `e2e/client-questions.sh` asks them. Recursive tools open every fork, and a name from another host unmounts a fork once.
19. The limits of a tree (V4.15) rest on two manifests: no fork may hold more than its parent has recorded. A mistake in the order breaks the limit without an error, or loses a part of it for good. What guards against it: one order for more and one for less, a simulation that compares the sum after every step, and the check by `churnfs-fsck`.
20. TLS for NFS is young in the Linux client (K1). A failed handshake is an error for programs, also on a hard mount, and some versions of ktls-utils do not work with certificates of clients. 7.8 lists the pairs that work. With 6.8 a mount and a referral keep TLS and certificate. But a handshake that the server ends can hang a mounted host until `umount -f` ([T3](plan-items.md#answers-of-411a)), so K1 and K7 must refuse a host in the answer, never in the handshake. A connection that breaks at that moment stays a risk.
21. WireGuard is the way out for clients without TLS, but has no failover until a test in K8 shows one. Such clients mount again after a crash.
22. Rights (K3) are inherited through several manifests, and a node keeps what it has read. A mistake in the order of reading and withdrawing leaves an old right in force without an error. What guards against it: a record that is entered before the read, reads that are repeated, a node that stops serving when it cannot follow, and tests that hold an opening at each step (K3, K7).
23. In an `open` cluster a list protects only its own tree. Somebody who registers hosts and sets lists may think that all is closed. The server says so at each start, `report` shows what is still open, and the runbook leads to `closed` (K7). Between K3 and K8 parts are missing: the notes of K3 say which, and the commands say it too.
24. Two mounted volumes of one host that change places between two nodes can hang the host, and new mounts of these nodes with it ([R6](plan-items.md#answers-of-411a)); so can a circle over three nodes (seen on 7.0). For two nodes `umount -f` ends it on Linux 6.8; on 7.0 it does not, and probably only a restart of the host does. Drains, 4.22 and the takeover of an address (6.5) could cause it. A rule is [proposed](plan-items.md#what-411a-changes); after a crash it cannot always be kept. Decide it before 4.22 is built, and test it in 6.7.
25. A move can crash the kernel of a Linux client that is busy with the volume: about one move in 15 under load, Linux 6.8 ([what is known](architecture.md#what-a-move-can-do-to-a-linux-client)). No answer of a server that we tried prevents it. Until an address moves with the volumes (6.5), 4.16, 4.22 and a drain must leave a volume in use where it is if they can, and operators move volumes while their clients are quiet. A failover cannot wait.

### Process risks

- The server binary and the p71 test helpers are shared spots; rebase those pull requests one after another.
- One Colima VM with 16 GiB serves all agents. Run kernel suites one at a time, or their timings mislead.
- A 72-hour soak on a laptop fails if it sleeps. It may need another machine.
- One node serves several volumes by default only after the scale test in wave 21, because client state must be per volume first. Until then the cluster needs one node per volume.
- Most items up to the freeze that are about volumes change `cluster.rs`, `slot.rs` or `object/volume.rs`. They follow one another in the order of the [table of files](#the-same-files).

### Not verified

- Survey figures were spot-checked in the code, not measured. Its prices and latencies are assumptions.
- Whether RustFS supports versioning as needed. The write-once audit of 3.28 needs it, or the request log instead.
- How the Linux client treats churnfs itself where 4.11a used a fake server: junctions (V2.5), nested namespace volumes (V5.5), moves and crashes (6.7).

Checked since then:

- `nconnect` works with NFSv4.0: Linux 6.8.0 opened four connections with `nconnect=4` and used all of them (3.3).
- RustFS has the store calls the plan needs: HEAD with a stable ETag, conditional GET, conditional replace, also of a missing object, and batch delete (3.2).
- A volume with 100 million extents was built in the test store in 19 minutes with 5.3 GB of memory (3.29).
