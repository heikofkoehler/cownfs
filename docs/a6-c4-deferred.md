# A6/C4: Async I/O and Shard Rebalance — Deferred

> **Record** of two decisions from 2026-10-03. A6 still holds: the server uses
> one thread per connection. C4 is out of date, see the note there. Current
> plan: [federation-readiness-plan.md](federation-readiness-plan.md); its
> backlog names what brings an event-loop server back (a node needs more than
> about 2,000 connections).

## A6: Async I/O — Not Warranted

**Measurement (C3):** 100 concurrent clients × 10 getattrs completed in
386ms. Thread-per-connection handles this load without collapse.

**Trigger for A6:** If 1000+ concurrent clients show p99 latency
degradation, or if thread stack memory (8MB × 1000 = 8GB virtual)
becomes a problem. Not currently observed.

**Recommendation:** Defer until real need. The current model is simple,
correct, and fast enough.

## C4: Shard Rebalance — Deferred (Design Notes)

> The notes below are about image files behind a static referral table, where
> nothing has changed. In a cluster on a bucket (`--cluster`) a volume moves
> between nodes without a copy, with `POST /move` on the admin port; see
> [architecture.md](architecture.md#placement-and-failover). There will be no
> online split: a volume is to be divided by making a branch of it
> ([volume-scale-design.md](volume-scale-design.md#6-branches), not built yet).

**Goal:** Online shard split/move for the referral-based sharding
(Phases 1-3 complete per
[horizontal-scaling-plan.md](horizontal-scaling-plan.md)).

**Design sketch:**
1. Snapshot the shard to move.
2. `churnfs-backup create` the snapshot (full) or use incremental.
3. Restore to the new node.
4. Update the referral table to point to the new node.
5. Delete the source shard (after verifying the new one serves).

**Why deferred:** Requires:
- Online referral table updates (currently static config).
- Verification that the new shard is consistent before cutover.
- Handling of in-flight writes during migration.
- Multi-day distributed systems work.

**Recommendation:** Defer until a real multi-TB deployment needs
rebalancing. The current static sharding works for the use case.
