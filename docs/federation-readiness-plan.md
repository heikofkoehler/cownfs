# Federated NFS on S3: readiness plan

Date: 2026-12-28; M3 to M7 reworked on 2026-12-30, and again that day for the
[volume scale design](volume-scale-design.md). Status: the code of M0, M1
and M2 is merged; M0 and M1 still need their green nights. Waves 1
to 4 of M3 are merged; next is wave 5.
Code state audited: `408ec9b`.

The shared-object phases ([shared-object-plan.md](shared-object-plan.md)) are
merged and the core works in the lab. This plan covers what stands between that
and a trial with real data, then reliance on failover, then production.

It comes from an audit of the code on 2026-12-28. Unless a problem is marked
*reproduced*, it was found by reading code. Each item is one pull request.
Sizes are relative: S, M, L.

Items named V come from the volume scale design, which explains them and says when
each is done. Where that design changed an older item, the item kept its number
and names the V step it includes. **F** marks the steps of that design that change
a stored format.

## Rules

- Until M5 is reached, churnfs holds **test data only**.
- Every bug fix comes with a test shown to fail on the old code.
- Every test runs automatically, in the PR checks or nightly.
- One behaviour has one owner: where two designs overlapped, one was dropped.
- **Order of priorities** (owner, 2026-12-30): no data loss and correctness,
  then scalability, then speed. The cost per node must not grow with the
  cluster, and the cost per commit must not grow with the volume.
- A scale test compares two sizes and checks the ratio, so that it does not
  depend on the speed of the machine.

## Owner decisions

On 2026-12-28 the owner left the open questions to the implementer's judgement.
Decisions 1 and 3-9 therefore follow the recommendations; the owner can change
any of them. On 2026-12-30 the owner chose RustFS in place of AWS for all tests,
so decision 2 no longer blocks anything, and asked for scalability first, which
settles decision 9. The owner answered decisions 10 to 14, which come from the
volume scale design, on the same day.

| # | Question | Recommendation | Blocks |
|---|---|---|---|
| 1 | What does the trial run on? | S3 volumes only (no image files), logs in the bucket, no etcd | M1 scope |
| 2 | Where are the S3 suites run? | On RustFS, with 80 ms of injected delay and a local stub for error codes RustFS does not return. A run on AWS is needed only before using AWS | Nothing |
| 3 | Do create, rename and delete wait for S3 before replying? | Yes, with an opt-out. It limits a client to roughly 10–20 such operations per second (estimate) | M3 |
| 4 | What do clients see while S3 is down? | They wait, as with a hard NFS mount | M3 |
| 5 | Is trusting the user ID a client sends (AUTH_SYS) acceptable? | Yes for machines you administer on a private network. Otherwise Kerberos is a separate project | M2 |
| 6 | Is client root treated as root? | Keep today's default, but the trial configuration maps root to an unprivileged user | M2 |
| 7 | How much data loss and recovery time is acceptable? | Nightly backup to a second bucket, a restore drill first, and another copy of the data elsewhere | M5 |
| 8 | Must mounted clients survive a node crash? | Not promised in the trial. Later an address per node that a surviving node takes over; an address per volume does not work for millions of volumes | M6 |
| 9 | Does one server need to serve several volumes? | Yes. A node opens the volumes it is asked for, up to a limit of open volumes. The default stays 1 until the scale test has passed, then 64 | M4 |
| 10 | Do the format steps of the volume scale design land before the format freeze? | **Yes** (owner, 2026-12-30). The trial starts later, and its data never needs a migration for them | M5 |
| 11 | Is the namespace made of volumes, or a separate table? | **Volumes** (owner, 2026-12-30). A junction is a directory entry; V5.2 stores it | M5 |
| 12 | May a snapshot schedule skip closed volumes and catch up when they open? | Yes. The contents are the same, only the time of creation differs | M5 |
| 13 | What happens on deleting a volume that has branches? | It is hidden, and its space stays in use until the last branch is gone or detached | M5 |
| 14 | Up to one second between commits when no client waits? | Yes. It lowers the cost of a volume under constant writing by a factor of ten | M7 |
| 15 | Is a separate volume split needed? | **No** (owner, 2026-12-30). Volumes are divided with branches | M7 |

## Milestones

The milestones overlap in the work, but their gates pass in order. The waves
further down give the order of work; item numbers are only labels.

### M0. Stop the known data loss, make CI honest

All items are merged. Of the gate, the three green nights are open.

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

All items are merged. Of the gate, the seven nights are open.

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

The matrix (p76, p78, p79, p80) runs in the Test job of the PR checks. The
comparison with ext4 through the Linux client, and the export rules with real
clients, run nightly (modes `users` and `exports` in [e2e](../e2e/README.md)).

### M3. Correct on S3, with bounded cost

Merged items are marked; the others are open.

| Item | Size |
|---|---|
| 3.1 Split engine.rs and server.rs by topic, no behaviour change (merged) | M |
| 3.2 Store interface: credentials, HEAD, conditional GET, conditional replace, batch delete (with V1.2) (merged) | M |
| 3.3 Test rig: slow store in Compose, an in-process cluster simulator, request counts (with V1.1) (merged) | M |
| 3.4 Find the newest log entry without listing; trim the namespace and control logs (merged) | S |
| 3.5 Delete and truncate by existing extents; maximum file size; bounded maps (merged) | M |
| 3.6 Ownership check: small, with its own time limits, and safe against late heartbeats (merged) | M |
| 3.7 Configurable limits and a bounded reply cache (merged) | S |
| 3.8 Table of nodes, owner looked up when needed: idle cost per node stays constant (is V1.5) (merged) | M |
| 3.9 Metrics for S3, commits, ownership and garbage collection (merged) | M |
| 3.10 Do not hold the filesystem lock during an upload (merged) | S |
| 3.11 Node identity: one process per ID, its session in the manifest, a name that resolves **F** (is V1.3) (merged) | M |
| 3.12 Segment cache limited by bytes and shared by the process | M |
| 3.13 One outage rule | M |
| 3.14 Housekeeping cost follows the work, not the stored bytes (merged) | S |
| 3.15 Junction table: read on change, indexed, stable cookie, extensible format | S |
| 3.16 Paged segment table (1 of 3): format, model and pure table code (merged) | M |
| 3.17 Paged segment table (2 of 3): use it in commits, open and replicas | M |
| 3.18 Paged segment table (3 of 3): dead segments, freed blocks and batch deletes | M |
| 3.19 Change attribute that moves on every change; flags word in the inode (merged) | M |
| 3.20 Clean stop without the 30 s wait | S |
| 3.21 No store reads under the filesystem lock (1 of 2): reads | M |
| 3.22 No store reads under the filesystem lock (2 of 2): changes | M |
| 3.23 Remember replies across reconnects | M |
| 3.24 Commit as soon as a client waits | S |
| 3.25 A waiting request does not block its connection | M |
| 3.26 Takeover through one lease per node: check the volume first, wait once (is V1.4) | L |
| 3.27 Metadata changes are durable before the reply | M |
| 3.28 M3 measurement on RustFS | S |
| 3.29 Test store for very large volumes (merged) | M |
| 3.30 Commit state carries a delta | M |
| 3.31 Deletes and renames on a full disk change everything or nothing | M |

**Gate (wave 10).** On RustFS with 80 ms injected delay, the store and
single-node suites pass three times in a row and no segment, page or manifest
key is written twice. The acknowledged-change check covers create, open with
create, remove, rename, link and setattr, and loses nothing over 20 consecutive
seeds with kills and takeovers. A two-minute outage causes no application
error, no lost lock and nothing applied twice. Unpacking 80,000 small files
completes and is measured. Requests per node and round are the same for 3 and
1,000 volumes in the cluster, for 1 and 100 volumes owned, and for 3 and 50
nodes, apart from the controller's one request per node. With 500,000 live segments a
one-file commit uploads under 200 KB. Open needs the same number of requests at
1,000 and 5 million segments. A taker that is not the controller waits once.

### M4. Client state is right, and a volume is open only while it is used

| Item | Size |
|---|---|
| 4.1 Correct errors for unknown operations | S |
| 4.2 Stale client IDs after a restart; IDs never reused | S |
| 4.3 pynfs and pjdfstest baselines, image file against bucket | M |
| 4.4 Open state (1 of 2): records and indexes | M |
| 4.5 Open state (2 of 2): order of checks and sequence step | M |
| 4.6 Lock state (1 of 2): range table | M |
| 4.7 Lock state (2 of 2): operations and reclaim | M |
| 4.8 LOCKT and RELEASE_LOCKOWNER | S |
| 4.9 Reads and writes renew the lease | M |
| 4.10 Grace period, write verifier and moved state per volume | M |
| 4.11 Kernel-client lock tests | S |
| 4.12 Volume slots (1 of 2): one slot type for all modes. Runs in wave 2 (merged) | M |
| 4.13 Volume slots (2 of 2): serve several | M |
| 4.14 Losing or moving one volume does not end the process | M |
| 4.15 Process-wide budgets for cache, dirty data, uploads and background work | M |
| 4.16 Placement by request, limits, drain (is V2.4) | M |
| 4.17 Scale test of the cluster | S |
| V2.1 "Released" manifest on a clean close **F** | S |
| V2.2 Open on demand | M |
| V2.3 Close when idle, and at the limit | M |
| V2.5 Listing never opens a volume | S |
| V2.6 Due markers and cleaning of closed volumes | M |

**Gate (wave 21).** With a kernel client, two open files, two ranges in one
file, F_GETLK and SQLite writers from two clients work, and a two-minute stream
keeps its lock. Every known pynfs and pjdfstest failure is explained. OPEN plus
CLOSE with 100,000 other opens takes at most twice the time without them. One
process serves 64 open volumes on RustFS; fencing one leaves the others serving;
a crash takeover of one never returns GRACE on another. A node with that limit
serves a file from each of 1,000 closed volumes, and once they have closed again
it makes no request for them.

### M5. Snapshots and branches, format measured and frozen, then the trial

| Item | Size |
|---|---|
| 5.1 Snapshots (1 of 3): decide by block number whether a block is pinned **F** (is V3.1, with V4.1) | M |
| 5.2 Snapshots (2 of 3): dead lists and deletion **F** (is V3.2) | M |
| 5.3 Snapshots (3 of 3): same rule for tree nodes; constant-time open (is V3.3) | M |
| 5.4 Packed segments (1 of 2): read path and small commits | M |
| 5.5 Packed segments (2 of 2): compaction from the live map | M |
| 5.6 Separate segments for metadata and data | M |
| 5.7 Directory records with a name hash | M |
| 5.8 READDIR continues by name hash | S |
| 5.9 Extents of several blocks (1 of 2): all readers accept them | M |
| 5.10 Extents of several blocks (2 of 2): writers create them | M |
| 5.11 Large deletes in batches | M |
| 5.12 Streaming check | M |
| 5.13 Backup and verify | M |
| 5.14 Restore | M |
| 5.15 Fuzz the object decoders | S |
| 5.16 Server image and systemd unit | M |
| 5.17 Crash tests with several volumes in the cluster, in process | S |
| 5.18 Versioning runbook; fsck names lost objects | S |
| 5.19 Format freeze, upgrade rule and stored test volumes | S |
| 5.20 Snapshot policy per volume, catch-up at open **F** (is V3.5) | S |
| 5.21 Kernel-client crash tests with several volumes per node | M |
| 5.22 Scale gate on the final format | M |
| V3.4 Create, list and delete snapshots through the cluster | M |
| V4.2 A missing segment is an error that names the object | S |
| V4.3 Branches: lineage in the manifest **F** | M |
| V4.4 Branches: follow the parent's compaction | M |
| V4.5 Branches: create one from a snapshot | M |
| V4.6 Branches: closing, child records, settling, removing volumes **F** | M |
| V4.8 Branches: check with lineage, and kill tests | M |
| V5.1 The volume ID is the uuid **F** | S |
| V5.2 Junction as an inode type, home in the manifest **F** | S |

**Gate (wave 23).** Go only if M3 and M4 are done and no open bug loses or
exposes data; 5.22 passed; a restore from a second store matches every
checksum; the crash suite passes 20 consecutive seeded runs with nothing lost;
the streaming check is clean on aged volumes with snapshots and branches; the
stored volumes open. Every **F** step is merged. No order of creating a branch,
deleting its snapshot, compacting the parent and crashing deletes a segment that a
branch uses.

**Trial limits:** at most 100 GiB and one million files per volume, and at most
8 open volumes per node set by --max-volumes, but never above what 3.28, 4.17, 5.21
and 5.22 really ran on RustFS; one spare node, so the others can take over a
failed node's volumes within the limit; S3 volumes only; private network; root
squash on; a second copy elsewhere; clients may need to remount after a crash;
no branches of volumes with real data, since backup refuses them (5.13).
Raise the limits later from the soak results. Starting real data is the owner's
step.

### M6. Rely on failover

| Item | Size |
|---|---|
| 6.1 Readiness check that tells the truth | S |
| 6.2 Refuse conflicting lock reclaims | M |
| 6.3 Check the target of a move | S |
| 6.4 Refuse I/O with an expired state ID | M |
| 6.5 Address per node that a survivor takes over | M |
| 6.6 Record which clients held state | M |
| 6.7 Hard-mounted client through moves and crashes | M |
| 6.8 Slow store and nightly kills with kernel clients | M |
| 6.9 Kill tests on an aged volume | M |

**Gate (wave 25).** A mounted client with an open file and a lock resumes
without an application error in 20 of 20 crashes and 20 of 20 moves, within 135
s at default settings. No conflicting lock is granted. When clients
ask for all 64 volumes of a dead node at once, 10 survivors serve them within 30 s
in the simulator (45 s if the controller dies too). Delay below the ownership limit causes no takeover in one
hour.

### M7. Millions of volumes, production

| Item | Size |
|---|---|
| 7.1 Opens and locks kept across a clean restart | M |
| 7.2 Retiring a node, removing broken volumes, slow audit | M |
| 7.3 Every node follows namespace volumes; replicas keep their caches (is V5.3) | M |
| 7.6 Read-only replicas in a cluster | M |
| 7.7 Benchmark trends | M |
| 7.8 Client kernel matrix | S |
| 7.9 Cluster soak | M |
| 7.10 Published limits and architecture update | S |
| V2.7 Commit interval per volume | S |
| V4.7 Branch command and admin call; branch of a live volume | S |
| V4.9 Detach a branch | M |
| V4.10 Divide a volume with a branch | M |
| V5.4 Create, rename and remove volumes as admin calls to the owner | M |
| V5.5 Nested namespace volumes and referral paths | M |
| V5.6 Move from the old junction table, then remove it | S |
| V5.7 A directory of a million junctions | S |
| V6.1 Cluster simulation: 50 nodes, 1 million volumes, 1% open | M |
| V6.2 One million real volumes on RustFS | M |
| V6.3 A billion names in a generated store | S |
| V6.4 Counted requests against the cost table | S |

**Gate (wave 31).** A 72-hour soak on RustFS with a crash at least hourly loses
nothing, fsck is clean on every volume and memory grows under 5% between hours
12 and 72. Dividing a volume under a constant writer, with a crash and a move
of the volume at every step, loses nothing; without a crash it pauses writes to
the moved directory for under 5 s. One
million volumes, branched from one image, exist on RustFS, and 1,000 of them
chosen at random open, take writes and snapshots, and close. A branch of a
mounted volume appears in under 1 s with 20 ms of added delay. Limits
are published, each marked measured, simulated or untested on AWS. Someone
other than the author has done an upgrade, a restore and a node replacement
from the runbook (needs the owner).

## Order of work

One wave is two to five pull requests that touch different files. The next wave
starts when the one before it is merged. Waves 1 to 4 are merged, wave 5 is next.

| Wave | Pull requests |
|---|---|
| 1 (merged) | 3.1 Split engine.rs and server.rs; 3.2 Store interface; 3.3 Test rig and simulator; 3.4 Newest log entry, trimming |
| 2 (merged) | 4.12 Volume slots 1 of 2; 3.5 Delete by extents, bounded maps; 3.6 Ownership check and late heartbeats; 3.29 Test store for very large volumes |
| 3 (merged) | 3.7 Limits and reply cache; 3.8 Table of nodes, owner on demand; 3.10 No lock during upload; 3.14 Housekeeping cost and key layout |
| 4 (merged) | 3.9 Metrics; 3.11 Node identity, session in the manifest **F**; 3.16 Segment table 1 of 3; 3.19 Change attribute and flags |
| 5 | 3.12 Segment cache; 3.13 Outage rule; 3.15 Junction table; 3.30 Commit state as a delta; 3.31 Deletes and renames on a full disk |
| 6 | 3.17 Segment table 2 of 3; 3.20 Clean stop; 4.1 Unknown operations; 4.3 pynfs and pjdfstest baselines |
| 7 | 3.18 Segment table 3 of 3; 3.21 Reads without the lock; 3.23 Shared reply cache; 3.24 Commit when a client waits |
| 8 | 3.22 Changes without store reads under the lock; 3.25 Waiting request frees its connection; 3.26 One lease per node, takeover checks; 4.2 Stale client IDs |
| 9 | 3.27 Durable metadata; 5.1 Snapshots 1 of 3 **F**; 5.4 Packs 1 of 2; 5.17 In-process crash tests |
| 10 | 3.28 M3 measurement; 4.4 Open state 1 of 2; 5.2 Snapshots 2 of 3 **F**; 5.5 Compaction from the live map |
| 11 | 4.5 Open state 2 of 2; 4.6 Lock range table; 5.3 Snapshots 3 of 3; V4.2 Missing segment is an error |
| 12 | 4.7 Lock operations; 5.7 Directory records; V2.1 Released manifest **F**; 5.16 Server image and systemd |
| 13 | 4.10 Grace, verifier and state per volume; 5.6 Metadata and data segments; 5.8 READDIR by hash; V5.1 Volume ID is the uuid **F** |
| 14 | 4.13 Volume slots 2 of 2; 4.9 Lease renewal; 5.9 Extents 1 of 2; V4.3 Lineage **F** |
| 15 | 4.14 Lose one volume, keep the process; 4.8 LOCKT, RELEASE_LOCKOWNER; 5.10 Extents 2 of 2; V4.4 Follow the parent's compaction |
| 16 | 4.15 Process-wide budgets; 5.11 Large deletes in batches; V5.2 Junction inode **F**; V4.5 Create a branch |
| 17 | V2.2 Open on demand; 5.12 Streaming check; 5.13 Backup and verify; 4.11 Kernel lock tests |
| 18 | V2.3 Close when idle; 5.14 Restore; 5.18 Runbook, fsck names objects |
| 19 | V2.6 Due markers; V3.4 Snapshots through the cluster; V2.5 Listing opens nothing |
| 20 | V4.6 Closing, child records, removal **F**; 5.20 Snapshot policy per volume **F**; 4.16 Placement by request |
| 21 | V4.8 Check with lineage, kill tests; 5.15 Fuzz decoders; 4.17 Cluster scale test; 6.3 Check move target |
| 22 | 5.22 Scale gate on the final format; 5.21 Kernel crash tests, several volumes; 6.1 Readiness check; 6.2 Conflicting reclaims |
| 23 | 5.19 Format freeze; 6.4 Expired state IDs; 6.5 Address per node |
| 24 | 6.6 Which clients held state; 6.7 Hard-mounted client tests; 7.3 Namespace replicas keep caches; V2.7 Commit interval |
| 25 | 6.8 Slow store and nightly kills; 6.9 Kill tests on an aged volume; 7.1 State across a clean restart; V5.4 Namespace changes as admin calls |
| 26 | V5.5 Nested namespace volumes; V4.7 Branch command; V4.9 Detach; 7.7 Benchmark trends |
| 27 | V5.6 Move from the old table; V5.7 A million junctions; 7.8 Kernel matrix |
| 28 | 7.2 Retire a node, audit; V6.1 Simulation with 1 million volumes; V6.3 A billion names |
| 29 | 7.6 Replicas in a cluster; V6.2 One million volumes on RustFS |
| 30 | V4.10 Divide a volume with a branch; V6.4 Requests against the cost table |
| 31 | 7.9 Cluster soak; 7.10 Published limits |

The on-disk format may change without migration until the freeze in wave 23,
because only test data exists. All nine **F** items (ten steps of the design)
come before it, and so does the work they rest on. The junction table is the one
exception: the trial uses it, and V5.6 moves its few lines into the new namespace
later.

The separate volume split (once 7.4, 7.5 and 7.11) is dropped (owner,
2026-12-30). A volume is divided by branching it and removing the other half on
each side, without a long copy. V4.10 covers what branches alone do not: the short
write stop while the names change.

Details of every item, with the files it touches and the corrections from the
reviews, are in [federation-work-items.md](federation-work-items.md).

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
| Idle requests per node and round: at most 6, however many volumes are open (from 3.26). The controller adds one per node, and from 4.16 on one LIST per 1,000 nodes and one GET per node every 30 s | simulator, 3 and 50 nodes, 3 and 1,000 volumes; counts per node equal | 4 nodes, 40 volumes; compare /metrics with the RustFS request log |
| A closed volume causes no request | simulator, 30 simulated days | 1,000 closed volumes, RustFS request log |
| First access to a closed volume: at most 9 requests, plus 2 per volume a branch inherits from | in-memory store, counted | time with a kernel client |
| 1,000 volumes on 50 nodes, up to 64 per node; a round under 2 s | simulator, 20 ms per call | no |
| 64 volumes of a dead node, all asked for at once, served in 30 s by 10 survivors; 45 s if the controller dies too | simulator, default timings, taker not the controller | 20 volumes on 3 survivors |
| Fencing one volume does not interrupt the others | simulator | kill, pause and cut steps |

### Snapshots, branches and the namespace

| Target | In memory | RustFS and Colima |
|---|---|---|
| Creating a snapshot: same bytes and requests at 1,000 and 10 million extents | large-volume store | time on the filled volume |
| Branch from a snapshot: at most 8 requests one after the other, equal at 1 GiB and 1 TiB | large-volume store | 100 branches of a mounted 50 GB volume, each under 1 s with 20 ms of added delay |
| 1 million volumes on 50 nodes, 1% open: requests per node as with 1,000 volumes | simulator | 1 million real volumes, branched from one image |
| 1 billion names: a path is found with at most 2 more requests than with 1 million | generated store | no |

### One volume

All rows run again in 5.22 on the final format.

| Target | In memory | RustFS and Colima |
|---|---|---|
| One-file commit uploads under 200 KB with 500,000 live segments (1 TiB) and under 500 KB with 5 million (10 TiB) | synthetic segment table | 50-100 GB fill if disk allows; table and manifest bytes from metrics |
| CPU and memory per commit equal at 1,000 and 5 million segments | synthetic segment table | no |
| Table bytes per changed block when a commit overwrites 1,000 random blocks: at most 0.7 KB at 1 TiB and 3.2 KB at 10 TiB (model in 3.16; 2.0 and 4.3 KB on a volume that was overwritten at random many times) | synthetic segment table | fio random write |
| Open and takeover: same number of requests at any size, with and without snapshots | large-volume store, 1 and 100 GiB; synthetic table, 1,000 and 5 million segments | time a takeover on the filled volume |
| Manifest size stays flat over 10,000 commits with a reader pin | in-memory store | commit loop on RustFS |
| 40,000 one-file commits end in under 1,000 objects | in-memory store | list the bucket after the 80,000-file unpack |
| 10 million files; one million names listed with work proportional to their number | large-volume store, count node reads | one million files through the project's client; 100,000 names through a kernel client while another deletes |
| Deleting a 100 GiB file never delays others by more than 1 s; a sparse 1 PiB file goes in under 1 s | large-volume store | sparse and 20 GB files |
| Extent node bytes: sequential at least 2.5 times fewer; small files and random overwrites at most 5% more | large-volume store | no |
| Check of 100 million blocks in under 500 MB of memory; fewer blocks if building takes too long | large-volume store | filled volume |
| Second backup after a one-file change: same number of requests at 1 and 100 GiB | large-volume store | two RustFS instances |

### Clients

| Target | In memory | RustFS and Colima |
|---|---|---|
| 2,000 connections per node | the project's own client over loopback | a few kernel clients plus the project's client in containers |
| OPEN and CLOSE with 100,000 other opens at most twice as slow as with none | in-memory store | no |
| With 100 ms per PUT and 64 connections, the commit rate stays flat and changes per commit grow | in-memory store with delay | Toxiproxy delay |
| One host with 32 parallel fsync writers shares commits | in-memory store with delay | kernel client with fio |
| A cold read with a 2 s store delay holds up others by at most 300 ms | in-memory store with delay | Toxiproxy |

### Node

- One node alone: under 4 GiB with 64 volumes under load and the default budgets.
- Four-node and soak runs: budgets set for 1.5-2 GiB per node, enforced by Compose. Memory growth under 5% between hours 12 and 72.

### Rules

- Each scale test compares two sizes and checks the ratio, so it does not depend on machine speed.
- Each test must be shown to fail on the code before its fix.
- Throttles are off in all measurements.
- A run fails if any container was killed for memory.

## Backlog, with what brings an item back

- Event-loop server: a node needs more than about 2,000 connections.
- One-PUT commits: V6.4 shows that small commits dominate the cost.
- Local disk cache, parallel execution on one connection: a measured speed need.
- Merging a branch into its parent, quotas across volumes, creating volumes with mkdir, balancing of busy volumes: a user asks for them.
- Extended attributes in the trees: when NFS clients can set them. Until then the limit is documented.
- Reclaim and rollback for S3 volumes, separate delete credentials, OPEN_CONFIRM, VERIFY, NVERIFY, fatal fsync errors on image files: no trigger yet.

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

1. Segment table (3.16-3.18, 3.30) and packs (5.4, 5.5) change commit and garbage collection, where a mistake deletes live data. The present compaction check walks the trees and compares with the live count; the new compaction loses that independent check. What replaces it: an error on every double release, no deletion from unmerged pages, the replaced object kept for its full delay, a comparison with full reachability in tests, nightly runs and the soak, and a clean streaming check before the trial. A block freed wrongly just once is found only by the last two, so they are gates.
2. Snapshots by block number (5.1-5.3) are correct only if numbers are never reused and a snapshot closes all open segments. A test compares the result with full reachability after random operations.
3. Volume slots (4.12-4.16). Exiting the process clears all old state today; that safety goes away. Mitigation: exit if a slot cannot be torn down in time, a new verifier and epoch per acquisition, and a default of 1 until the scale test passes.
4. One lease per node (3.26) covers all its volumes. It rests on the conditional replace of the store: either the owner's beat or the break of its session succeeds, never both. If that fails, two owners can serve reads for a short time. A test runs all orders. A failed beat now affects every volume of the node. Until 3.26, the two extra reads of 3.6 close the known gap.
5. A moved client that the target already knows under another ID (4.10). How the Linux 4.0 client behaves is not known here. If it fails, such a move uses a grace period instead of handed-over state.
6. The trial waits for about sixteen format pull requests, the work under them, and a scale gate. The freeze moved from wave 17 to 23 for branches and closed volumes (decision 10). The gain is that real data never needs a migration for them. If the trial becomes urgent, 5.6 and 5.9/5.10 could wait, at the price of a migration later.
7. Random overwrites on volumes near 10 TiB write 3 to 4 KB of table per changed block, in about 740 to 1,120 small objects per commit of 1,000 blocks, by the model in 3.16. This is accepted, since speed is second.
8. The controller is the only watcher of all heartbeats. If it dies together with another node, detection of the second takes up to 15 s longer.
9. Dividing a volume does not carry locks over, and clients must reopen files at the new path. Space is freed only once the branch is detached. Both are limits of the first version, not faults.
10. Branches (V4.3-V4.6) let a volume read segments that another one owns. A wrong order between creating a branch and deleting its snapshot deletes data that a branch needs. The rules are in section 6 of the volume scale design; V4.6 tests all orders and V4.8 kills nodes at random, both before the freeze.
11. Closed volumes (V2.1-V2.3) have no owner. A lost answer to the "released" manifest must keep the volume stopped until the result is known, or two nodes serve it.

### Process risks

- Parallel waves depend on the file split in 3.1 and the slot type in 4.12. Both are merged.
- The server binary and the p71 test helpers are shared spots; rebase those pull requests one after another.
- One Colima VM with 16 GiB serves all agents. Run kernel suites one at a time, or their timings mislead.
- A 72-hour soak on a laptop fails if it sleeps. It may need another machine.
- One node serves several volumes by default only after the scale test in wave 21, because client state must be per volume first. Until then the cluster needs one node per volume.
- Waves 14 to 20 change `cluster.rs`, `slot.rs` and `object/volume.rs` almost every time. Merge one pull request after another there.

### Not verified

- Survey figures were spot-checked in the code, not measured. Its prices and latencies are assumptions.
- Whether RustFS supports versioning as needed. The write-once audit of 3.28 needs it, or the request log instead.
- How the Linux client treats a plain stat of a junction, and nested referrals; V2.5 and V5.5 check it.

Checked since then:

- `nconnect` works with NFSv4.0: Linux 6.8.0 opened four connections with `nconnect=4` and used all of them (3.3).
- RustFS has the store calls the plan needs: HEAD with a stable ETag, conditional GET, conditional replace, also of a missing object, and batch delete (3.2).
- A volume with 100 million extents was built in the test store in 19 minutes with 5.3 GB of memory (3.29).
