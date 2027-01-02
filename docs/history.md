# History

Plans and records of finished work that are no longer in this directory: what each
one was, what came of it, and the decisions that still hold. What is true today is
in the other [documents](README.md); what comes next is in the [plan](plan.md).

The full text of each is in git:

```sh
git show f11c9ce:docs/<name>
```

## Documents

| Document | What it was | Outcome |
|---|---|---|
| `architecture-plan.md` | The first design: a copy-on-write filesystem in an image file, served over NFSv4.0. Phases P0 to P7 | Built, with [differences](#the-first-design). The checks with pynfs came later, with item 4.3 of the plan |
| `object-storage.md` | Prototype of 2026-11-11: an image kept in a bucket, one object per 4 KiB block | Replaced by object volumes. Its code, `MemObjectDevice` and `S3ObjectDevice`, serves tests only |
| `shared-object-plan.md` | How object volumes and the cluster were to be built, [phases 1a to 5c](#phases-of-the-object-volumes) | All merged. The reasons are in [shared-object-design.md](shared-object-design.md) |
| `horizontal-scaling-plan.md` | Several servers for image files: replicas, shards, referrals, pNFS | Replicas, shards and referrals are built ([scaleout.md](scaleout.md)); pNFS is given up |
| `performance-resiliency-scale-plan.md` | Plan of 2026-10-03 for speed, crash safety and size | Replaced a day later by the next one |
| `prs-plan-v2.md` | The same, after a review that found two ways to lose data | [Mostly built](#performance-resiliency-and-scale) |
| `production-readiness-plan.md` | List of 2026-10-03 of what was missing for production | Built, except Kerberos, encryption, ACLs and delegations ([security-decisions.md](security-decisions.md)), and a performance check in CI |
| `ci-plan.md` | Which tests run in the pull request checks and at night | Built. How to run them by hand is in [e2e/README.md](../e2e/README.md#tests-without-the-compose-suite) |
| `test-gaps.md` | List of missing tests, 2026-10-02 | The important ones exist; the rest is under [unplanned work](plan.md#unplanned-work) |
| `a6-c4-deferred.md` | Why async I/O and moving data between shards were put off | [Still holds](#async-io), except that a cluster moves volumes |
| `c1-paged-bitmap-deferred.md` | Why loading the bitmap in pages was put off | Built soon after: at most 64 pages (256 KiB) of it are in memory. Before, an image of 100 TiB would have needed 3.35 GiB |
| `phase4-deferred.md` | Why there is no metadata cluster with a consensus protocol | [Still holds](#no-metadata-cluster-with-a-consensus-protocol) |
| `p7-soak-results.md` | Benchmark and long runs of October 2026 | Results are in [benchmark.md](benchmark.md) |
| `readahead-strace.md` | Reading ahead: how it was built and measured | In [benchmark.md](benchmark.md#reading-ahead) |

Three more documents were merged into others: `v40-scaleout.md` and `sharding.md`
into [scaleout.md](scaleout.md), `fio-guide.md` into [benchmark.md](benchmark.md).
`federation-readiness-plan.md` is now [plan.md](plan.md), and
`federation-work-items.md` is [plan-items.md](plan-items.md).

## Decisions that still hold

### Rust

The storage format and the NFS server parse bytes from the network and share blocks
between many owners. Mistakes there destroy data without a sign. Rust rules out most
of them at compile time, and this counted for more than a faster start. C++20 was the
second choice, to be looked at again only if Rust turned out to be a measured
obstacle. C, Go and Zig were turned down for lack of help with ownership, for garbage
collection in the storage path, and for a young toolchain.

### Async I/O

The server uses one thread per connection. 100 clients with 10 requests each were
done in 386 ms, without a sign of collapse. An event loop would make the server more
complex for no measured gain. It comes back when a node needs more than about 2,000
connections ([backlog](plan.md#backlog-with-what-brings-an-item-back)).

### Moving data between shards

Shards of image files are not balanced or moved while they are in use. It would need
a referral table that can change at run time, a check of the new shard before the
switch, and a way to deal with writes during the move. No installation needed it. In
a cluster on a bucket a volume changes its node without a copy (`POST /move`), and a
volume is to be divided with a branch (item V4.10), so this is not planned for image
files either.

### No metadata cluster with a consensus protocol

No consensus protocol such as Raft runs between ChurnFS nodes. It is the hardest part
of such systems, about as much work as everything else together, and it is not
needed: each volume has one owner, decided by who writes the next entry of the
volume's manifest log. More metadata writes per second come from more volumes. It
would be worth another look only if all of these hold:

1. The metadata writes of one volume saturate one server, measured and not estimated.
2. The data cannot be divided into more volumes.
3. The workload needs one consistent state across all of it.

### No pNFS

Referrals spread directories over servers with NFSv4.0 alone. pNFS would add parallel
access to a single file, which nobody asked for. The code stays as an experiment
([nfsv41-compliance.md](nfsv41-compliance.md)).

### Image files

- **Not strictly copy-on-write** (owner, 2026-10-05): a block that no snapshot shares
  and that is at least two commits old may be overwritten in place. Not built, see
  [unplanned work](plan.md#unplanned-work).
- **No migration** between versions of the image format. An image of an older version
  is created again. The tool `churnfs-migrate` was planned and never written.
- **For each fix, a test that fails first**, one commit per item (owner, 2026-10-05).
  This became a [rule](plan.md#rules) of the plan.

## The first design

What was built differently from `architecture-plan.md`:

| Topic | Planned | Built |
|---|---|---|
| Checksum of a tree node | In the pointer of the parent | In the node's own header |
| Checksum type | Chosen in the superblock | Always CRC32C |
| B-tree | Entries of variable size, only in leaves | Entries of a fixed size, also in inner nodes |
| Backing store | Image file or block device | Image file, later also a bucket |
| Bitmap | Copy-on-write | Two areas at fixed places, used in turn |
| Extents | Runs of blocks later | One block each at first, up to four since items 5.9 and 5.10 |
| State after a restart | Open question | Grace period with reclaim |
| Connections | Pool of workers | One thread per connection |

## Phases of the object volumes

Comments in the code that say "plan step 1d" or "plan phase 5b" mean these:

| Phase | What it added |
|---|---|
| 1a | Conditional create, listing and range GET in the store; manifest and its log |
| 1b | Segment device |
| 1c | Allocator behind one interface: bitmap, or counting up |
| 1d | Object volumes in the engine |
| 1e | `s3://` addresses in the programs; e2e tests on a bucket |
| 2a, 2b, 2c | Garbage collection; reader pins and read replicas; compaction |
| 3a, 3b, 3c | Heartbeats and the limit for stale reads; takeover and planned moves; e2e tests with three nodes |
| 4a, 4b, 4c | Shared root with referrals; junction table and controller; grace period per volume |
| 5a, 5b, 5c | Logs in etcd; NFS state handed over in a move; split of a volume by copying |

Some of it works differently since: see items 3.4, 3.6, 3.8, 3.11, 3.14 and 4.12 in
[plan-items.md](plan-items.md).

Two mistakes found on the way are worth knowing. Entries kept in inner nodes of the
extent tree were missed by the walk over reachable blocks, which backup and restore
also used. And a segment queued twice for compaction lost its live copy; since then
compactions run one at a time, and a doubled one is dropped without deleting.

## Performance, resiliency and scale

Comments in the code and names of tests use the item names of `prs-plan-v2.md`:

| Items | State |
|---|---|
| R1 bitmap areas | Built, more simply: each superblock slot has a bitmap area of its own, and a commit writes all of it. This made format version 4; an image of version 3 cannot be opened. The bitmap that stored only changes (A1 of the first version, P6) is gone, because it could lose allocations in a crash |
| R2 write verifier, R3 deferred frees, R5 reply cache, R6 lease in its own block, R7 feature flags | Built |
| R4 no panics | A stale node is an error, not a panic. If a thread panics while it holds a lock, the lock is recovered and the server goes on, instead of ending |
| R8 quota by blocks, R9 accept loop | Quota: not built. Refused connections are counted; the loop still polls |
| P1 commit outside the lock, P2 COMMIT in groups, P3 free-block counter, P9 limit on uncommitted data | Built |
| P4 parallel reads | Built; 8 times the speed with 16 readers was never measured |
| P5 runs of blocks, S1 snapshots by age of a block, S6 hashed names | P5 built by items 5.9 and 5.10; for object volumes: 5.1 to 5.3, 5.7 and 5.8 |
| P7 overwrite in place, P8 fewer copies in READ | Not built |
| S3 fast open, S4 paged bitmap | Built |
| S5 attributes in a tree, S7 event loop | In the backlog |
| S8 moving a shard | Not for image files |
| T0 to T4, T7, T9 | Built: crash states, model tests, fuzzing, loom, kill test with a ledger, faults over NFS |
| T5, T6 | Linux client in `e2e/`; pynfs in `e2e/conformance.sh` (item 4.3), benchmark trends are item 7.7 |
| T8, T10 | CI in part; tests still named by phase |
