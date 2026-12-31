# Documents

Start with [architecture.md](architecture.md) (how it works today) and
[storage-layout.md](storage-layout.md) (what is stored). How to build and run
ChurnFS is in the [main README](../README.md).

## How it works

| Document | What is in it |
|---|---|
| [architecture.md](architecture.md) | Server, storage backends and cluster as they work today, with the limits |
| [storage-layout.md](storage-layout.md) | How a file is stored: trees, image file, objects in the bucket, what a write and a commit write |
| [shared-object-design.md](shared-object-design.md) | Design of object volumes and the cluster, with its fault model and the reasons |
| [garbage-collection.md](garbage-collection.md) | How the space of deleted and overwritten data is freed |
| [snapshot-schedules.md](snapshot-schedules.md) | Automatic snapshots, how long they are kept, and `.snapshots` |
| [security-decisions.md](security-decisions.md) | What the server protects against and what not: permissions, export rules, admin port |
| [v40-state-partitioning.md](v40-state-partitioning.md) | How the state of NFS clients is kept, and a design for many more clients (built in part) |
| [nfsv41-compliance.md](nfsv41-compliance.md) | What works and what is missing in the experimental NFSv4.1 support |

## Running it

| Document | What is in it |
|---|---|
| [metrics.md](metrics.md) | Every number that `/metrics` returns |
| [v40-scaleout.md](v40-scaleout.md) | Read replicas, sharding and referrals with NFSv4.0 |
| [sharding.md](sharding.md) | How to split a namespace over several image files |
| [benchmark.md](benchmark.md) | How to run the engine benchmarks, with results |
| [perf-baseline.txt](perf-baseline.txt) | Reference numbers that `scripts/perf-gate.sh` compares with |
| [fio-guide.md](fio-guide.md) | How to run fio over an NFS mount |

The tests with kernel NFS clients are described in [e2e](../e2e/README.md).

## Plans

| Document | What is in it |
|---|---|
| [federation-readiness-plan.md](federation-readiness-plan.md) | **The current plan**: milestones M0 to M7, order of work, scale targets, risks |
| [federation-work-items.md](federation-work-items.md) | Notes for whoever implements an item of that plan |
| [volume-scale-design.md](volume-scale-design.md) | Accepted design for millions of volumes, with snapshots and branches in under a second |

## Records of past work

Kept for history. What they say about the code may be out of date.

| Document | What is in it |
|---|---|
| [architecture-plan.md](architecture-plan.md) | The original design of the engine on an image file |
| [object-storage.md](object-storage.md) | The first prototype on object storage, with one object per block |
| [shared-object-plan.md](shared-object-plan.md) | How object volumes and the cluster were built, by phase; all merged |
| [readahead-strace.md](readahead-strace.md) | Reading ahead: how it was built and measured |
| [p7-soak-results.md](p7-soak-results.md) | Results of a benchmark and a long run |
| [c1-paged-bitmap-deferred.md](c1-paged-bitmap-deferred.md) | Why loading the bitmap by page was put off at first |
| [a6-c4-deferred.md](a6-c4-deferred.md) | Why async I/O and moving data between shards were put off |
| [phase4-deferred.md](phase4-deferred.md) | Why there is no metadata cluster with a consensus protocol |
| [horizontal-scaling-plan.md](horizontal-scaling-plan.md) | Earlier plan for several servers, superseded |
| [production-readiness-plan.md](production-readiness-plan.md) | Earlier readiness plan, superseded |
| [performance-resiliency-scale-plan.md](performance-resiliency-scale-plan.md) | Earlier performance plan, superseded by the next one |
| [prs-plan-v2.md](prs-plan-v2.md) | Second version of it, superseded |
| [ci-plan.md](ci-plan.md) | Earlier plan for the automatic tests, superseded |
| [test-gaps.md](test-gaps.md) | Earlier list of missing tests, superseded |
