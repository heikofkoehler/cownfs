# Documents

Start with [architecture.md](architecture.md) (how it works today) and
[storage-layout.md](storage-layout.md) (what is stored). How to build and run
ChurnFS is in the [main README](../README.md).

Each fact has one home; the other documents link to it.

## How it works

| Document | What is in it |
|---|---|
| [architecture.md](architecture.md) | Server, storage backends and cluster as they work today, with the rules they keep, timings and limits |
| [slides/architecture](slides/architecture/) | The architecture as 15 slides with notes, shown on the [website](https://heikofkoehler.github.io/churnfs/architecture/). After a change to a slide, run `build.py`: it writes `site/architecture/index.html` |
| [storage-layout.md](storage-layout.md) | How a file is stored: trees, image file, every object in the bucket, what a write and a commit write |
| [garbage-collection.md](garbage-collection.md) | How the space of deleted and overwritten data is freed |
| [shared-object-design.md](shared-object-design.md) | The reasons behind object volumes and the cluster: fault model, crash handling, POSIX rules |
| [v40-state-partitioning.md](v40-state-partitioning.md) | How the state of NFS clients is kept, and a design for many more clients (built in part) |
| [nfsv41-compliance.md](nfsv41-compliance.md) | What works and what is missing in the experimental NFSv4.1 support |

## Running it

| Document | What is in it |
|---|---|
| [deploy](../deploy/README.md) | The server as a service: image, example for Docker Compose, systemd unit; signals, exit codes, credentials |
| [snapshot-schedules.md](snapshot-schedules.md) | Automatic snapshots, how long they are kept, and `.snapshots` |
| [security-decisions.md](security-decisions.md) | What the server protects against and what not: permissions, export rules, admin port |
| [agent-sandboxes.md](agent-sandboxes.md) | Workspaces for many agent sandboxes: how to mount, checkpoint and fork. Mostly planned |
| [metrics.md](metrics.md) | Every number that `/metrics` returns |
| [scaleout.md](scaleout.md) | Several servers for image files: read replicas, shards, referrals, and their known faults |
| [benchmark.md](benchmark.md) | Benchmarks and long runs: results, and how to repeat them |
| [perf-baseline.txt](perf-baseline.txt) | Reference numbers that `scripts/perf-gate.sh` compares with |

The tests with kernel NFS clients, and all others that need more than `cargo test`,
are described in [e2e](../e2e/README.md).

## What comes next

| Document | What is in it |
|---|---|
| [plan.md](plan.md) | **The plan**: milestones M0 to M7, all waves with their state, the lanes in which the items are built, owner decisions, scale targets, unplanned work, risks |
| [plan-items.md](plan-items.md) | Notes for whoever implements an item of the plan |
| [volume-scale-design.md](volume-scale-design.md) | Accepted design for millions of volumes, with snapshots and branches in under a second: the reasons, and what each step has to prove |
| [local-log-design.md](local-log-design.md) | Design for fast replies, of which only the log file is built: fsync returns once the change is in a log on the server's disk. What survives which failure, and why |
| [access-design.md](access-design.md) | Design for access by key, not built yet: one key per host, rights per volume tree, limited user IDs. What it protects and what not |

## What came before

| Document | What is in it |
|---|---|
| [history.md](history.md) | Earlier plans and records, what came of them, and decisions that still hold. Their full text is in git |
