# NFSv4.0 State Partitioning for 100M+ Clients

**Status:** Built: bucketed state, server-qualified ids, grace period, state
log and WAL, admission control (see §7). Failover to a standby is experimental.
Not built: drain for rolling upgrades, ordering and jitter during reclaim.
**Date:** 2026-10-06, last checked against the code on 2026-12-31.
**Scope:** How `churnfs-server`'s NFSv4.0 client/open/lock state scales from
~1K clients per server to a 100M-client fleet. Companion to
[scaleout.md](scaleout.md) (data path) — this doc is the state path.

## 1. What there was before

All state of the clients was in one table in memory behind one lock, and numbers for
clients and state started at 1 again with each start of the server. That was correct
for one server and a few thousand clients.

## 2. Why that didn't scale

- **Memory**: about 100 bytes per client and 200 per open or lock. One million
  clients with 10 opens each need about 2 GB, ten million with 50 about 100 GB.
- **One lock** for every OPEN, CLOSE, LOCK, LOCKU, RENEW and SETCLIENTID.
- **A restart lost everything**, without a grace period: all clients came back at the
  same moment, and share reservations and locks were dropped without a word.
- **Reused numbers**: a standby could give out a client ID that the primary had
  given to someone else.

Today the state is in 64 buckets, numbers name the server and its start, clients
reclaim in a grace period, and opens and locks are filed by volume and inode. The
state is still in memory, unless a WAL or a standby keeps a copy.

## 3. Partitioning decision: state follows the shard

**Decision: partition v4.0 state by data shard.** The server that owns the
files owns the state that governs them.

Why not the alternatives:

- **By client (consistent hash to a state tier):** every stateful op gains
  a network hop, and share-reservation / lock-conflict checks still need
  the data server to agree — you've built a distributed transaction on the
  data path to avoid one.
- **By file (lock state hashed independently of open state):** open state
  (per client) and lock state (per file) land in different places; reclaim
  becomes a scatter-gather across the fleet.

The key insight: NFSv4.0 state is only meaningful relative to the files it
governs. Share reservations and byte-range locks are coherence problems
among contenders *for the same file*. Colocating the decider with the data
gives single-node atomicity for every stateful op — no distributed
transactions, no consensus, no 2PC anywhere on the data path.

Consequences, all acceptable:

- A client touching N shards holds N clientids (one per shard server).
  This is already how referrals work today.
- Failover is per-shard, matching the per-shard data failover.
- There is never cross-shard state, because cross-shard mutation doesn't
  exist (`XDEV`).

## 4. Within a shard

### 4.1 Shard the StateManager itself

Built: the single mutex is split into 64 buckets by `hash(clientid)`:
per-bucket `Mutex` guarding that bucket's clients/opens/locks. The check for
conflicting opens and locks still looks at all buckets, under a lock of its own.
Expired leases are removed as requests come in: an operation cleans the bucket of
its client, SETCLIENTID cleans all of them.

Memory is bounded by **admission control**: `--max-clients` caps the clients per
server (default 0 = no limit). At the cap, the server returns `NFS4ERR_DELAY`
for new SETCLIENTID and, with `--overflow-addr`, refers fresh mounts
(`fs_locations`) to another server. Scale by adding
shards — the same answer as the data path.

### 4.2 Server-qualified IDs (failover without aliasing)

- **Boot generation:** 32 random bits, new for each process. It is never taken
  over from another process, so what makes IDs unique does not depend on options.
- **clientid:** high 32 bits = boot generation, low 32 bits = local counter that
  starts at a random number.
- **stateid `other`:** 4 bytes server id, 4 boot generation, 4 counter, which
  starts at a random number too. The server id comes from `--server-id`, else from a
  hash of `--node-id`, else it is random, as always with `--cluster`.
- A process that gets state from another one (the log of §4.3, the WAL of §4.4, a
  planned move) keeps the IDs in it and issues new ones of its own.

An ID from a dead primary fails clean with `STALE_CLIENTID` or `STALE_STATEID`
instead of aliasing a new holder's state. What a client sees is in
[architecture.md](architecture.md#server-churnfs-nfs).

No protocol change: both fields are opaque bytes on the wire. This is a
prerequisite for any failover story.

### 4.3 State change log (the failover story)

Every state *mutation* — client confirm, open, close, open-downgrade,
lock, locku — appends a small ordered record (tens of bytes: op type,
clientid, owner, file, range, stateid) to an in-memory log with
sequence numbers. The log is kept only with `--state-log-addr`, and holds the
newest million records. Lease *renewals* are deliberately not logged (they're
derivable from liveness; logging them would be write amplification for
zero benefit).

The shard standby tails the log over a dedicated TCP stream (`--tail-state`).
The design is that on primary failure the standby
promotes with warm state: it takes over the virtual IP / updates DNS and
serves immediately. Only the unreplicated tail falls back to
client reclaim — and reclaim remains implemented anyway because the spec
requires it. Moving the address is left to the operator; churnfs does not do it.

**Automatic promotion is experimental; do not use it for data you need.**
Found on 2026-12-31 by test and by reading the code. With
`--promote-on-primary-loss`:

- If the primary logs no state change in the first 2 minutes or so after the
  standby starts, the standby promotes itself after about 150 s or a little
  later, even if clients have mounted since. If it logs one earlier, the thread
  that watches the primary dies about 30 s after the log next falls quiet, and
  the standby never takes over.
- It also promotes after about 4 s if the primary is stopped or restarted
  (`churnfs-replicate send` needs it stopped), or if the primary logged more
  than a million state changes before the standby started.
- Primary and standby then both accept writes. On a shared image the open lock
  prevents that only if both run on the same host. The promoted standby takes
  no lease, so `--node-id` does not protect either. If the lock refuses it,
  the standby stops watching: promotion is tried once.

`churnfs-replicate` has faults of its own, whether or not the flag is set: see
[scaleout.md](scaleout.md#known-faults).

Failover for real data is the cluster on object volumes
([architecture.md](architecture.md)).

Cost: one small sequential append per state mutation. State mutations are
orders of magnitude rarer than data I/O, so this is noise.

### 4.4 Reclaim, for when it still happens

Reclaim is the fallback (spec-required; also the path when no standby
exists). Make it survivable:

- **Bounded grace window** (RFC 7530 §8.4, built): after a start the server
  accepts reclaims of OPEN and LOCK for `--grace-period-secs` (default 90). New
  opens and locks get `NFS4ERR_GRACE` until then, and a reclaim after it gets
  `NFS4ERR_NO_GRACE`.
- **Server-side shedding, not collapsing** (not built): when the reclaim queue
  exceeds a threshold, return `DELAY` rather than melting. Clients already back
  off on `DELAY`.
- **Persistent state WAL** (built, optional): `--state-wal <path>` appends the
  §4.3 log to a file of its own. On restart *without* a standby,
  the server replays the WAL instead of asking clients to reclaim: the storm
  becomes a local disk read. This is the answer for single-server deployments
  that want a fast restart.

### 4.5 Lock manager

Stays local to the shard. Byte-range conflict detection only matters among
contenders for the same file, and all of those rendezvous at the shard
that owns the file — no distributed lock manager, ever. This is the
payoff of partition-by-shard. Lock records ride the same change log as
opens (§4.3), so failover preserves them.

### 4.6 Lease renewals at fleet scale

90s lease × 100M clients ≈ 1.1M renewals/sec fleet-wide at perfect pacing
— but renewals are per shard server, so per-server it's
(clients-per-server)/90. At a 200K client cap that's ~2.2K/s of tiny RPCs:
noise. Keep 90s (RFC's suggestion); consider 5 min later to halve it.
Renewal doubles as the failure detector, so don't extend it past the
point where dead-client state lingers too long.

## 5. Failure modes

These are the goals of the design. The first is only as good as the experimental
promotion of §4.3, and the drain in the third is not built.

1. **Shard primary dies.** Standby with tailed log promotes, takes the
   service address, serves with warm state. Sub-second unlogged tail →
   affected clients reclaim (bounded, per §4.4).
2. **Network partition.** Lease expiry reaps the partitioned clients'
   state on the primary; the per-image fencing epoch (already implemented)
   prevents split-brain writes; on heal, clients re-establish with fresh
   server-qualified ids — no aliasing.
3. **Rolling upgrade.** Drain: stop accepting new state, flush the state
   log to the standby, hand over the address. No reclaim storm by design.
   This is only possible *because* of §4.3 — without it, every deploy is
   a fleet-wide reconnect event.
4. **Referral tier failure.** Referral servers hold almost no state
   (namespace skeleton + shard map). Anycast + client-side `fs_locations`
   caching makes this survivable; a dead referral server just shifts new
   mounts elsewhere.

## 6. What NOT to do

- **No separate state tier.** A hop plus consensus on the data path to
  solve a problem that colocation solves for free.
- **No cross-shard locks.** The operations that would need them are
  already `XDEV`.
- **No per-renewal persistence.** Write amplification with no benefit.
- **No global clientid allocator.** Clientids are per-server in v4.0;
  keep them that way — the boot generation gives all the uniqueness
  failover needs.

## 7. What is built

| Step | State | Tests |
|---|---|---|
| IDs that name the server process (§4.2) | Built | `p94_stale_clients`, `p63_failover` |
| Buckets (§4.1) | Built. Order of locks: names, then bucket; conflict check, then bucket; never the other way | |
| Grace period and reclaim (§4.4) | Built: `--grace-period-secs` | `p62_grace_reclaim`, and the grace step of the [e2e suite](../e2e/README.md) |
| Log of state changes and a standby that follows it (§4.3) | Built, but promotion is experimental: `--state-log-addr`, `--tail-state`, `--promote-on-primary-loss` | `p63_failover` |
| Limit on clients (§4.1) | Built: `--max-clients`, `--overflow-addr`. A client the server knows may always come back | `p64_admission` |
| WAL (§4.4) | Built: `--state-wal`. Every change is synced to the file; the IDs in it stay valid after a restart | `p65_wal`, `p94_stale_clients` |

The state of the server is reworked again in M4 of the
[plan](plan.md) (items 4.4 to 4.10).

## 8. Open questions

1. Is the replicated state log (§4.3) worth its complexity, or is a
   well-managed reclaim (§4.4: bounded grace + DELAY shedding) acceptable
   given per-shard client caps? The log is the only path to
   storm-free rolling upgrades.
2. Target clients per shard server (drives shard count for 100M)?
3. Lease duration: keep 90s or extend toward 5 min?
