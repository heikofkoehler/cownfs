# NFSv4.0 State Partitioning for 100M+ Clients

**Status:** Built: bucketed state, server-qualified ids, grace period, state
log and WAL, admission control (see §7). Failover to a standby is experimental.
Not built: drain for rolling upgrades, ordering and jitter during reclaim.
**Date:** 2026-10-06, last checked against the code on 2026-12-31.
**Scope:** How `churnfs-server`'s NFSv4.0 client/open/lock state scales from
~1K clients per server to a 100M-client fleet. Companion to
`docs/horizontal-scaling-plan.md` (data path) — this doc is the state path.

## 1. The state model before this work

Sections 1 and 2 describe the starting point. What exists now is in §4 and §7.

`crates/churnfs-nfs/src/state.rs` had a single `StateManager` behind one
`Arc<Mutex<…>>` per server process, all in memory:

- `clients: HashMap<u64, ClientRecord>` — verifier, name, confirmed flag,
  lease expiry (90s lease).
- `opens: HashMap<(clientid, owner), OpenRecord>` — file ino, stateid,
  share access/deny, seqid.
- `locks: HashMap<(clientid, owner), LockRecord>` — file ino, byte range,
  lock type, seqid.
- `clientid` / stateid counter: local monotonic `u64`s, restart at 1.
- Lease expiry reaps all of a client's state. No persistence, no grace
  period, no reclaim handling — a restart loses everything and clients
  get `STALE_CLIENTID`.

This was correct for a single server and a few thousand clients. It fails
at fleet scale in four ways (§2).

**Now:** state is in 64 buckets; IDs name the server and its start; after a
restart there is a grace period in which clients reclaim; opens and locks are
filed by volume uuid and inode. State is still in memory, unless a WAL or a
standby keeps a copy.

## 2. Why that didn't scale

**Memory.** Roughly 100 B per client + 200 B per open + 200 B per lock.
1M clients × 10 opens ≈ 2 GB per server — survivable. 10M × 50 ≈ 100 GB —
not. Memory grows with clients × state, unbounded per server.

**Lock contention.** Every stateful op (OPEN, CLOSE, LOCK, LOCKU, RENEW,
SETCLIENTID) takes the single global state mutex. At tens of thousands of
stateful ops/sec the mutex serializes the very path S7 is trying to
parallelize.

**Restart = total amnesia.** All state is lost. Every client must
re-establish from scratch simultaneously — a reclaim storm with no
server-side grace handling. Worse, share reservations and byte-range locks
are silently dropped, which is a correctness hole, not just a
performance cliff.

**ID aliasing on failover.** Clientids restart at 1 on every boot. If a
client fails over from primary A to standby B, B can reissue a clientid
(and stateids) that A had already handed out — the new holder's state can
alias the old holder's in-flight operations.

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

- **clientid:** high 32 bits = server id, low 32 bits
  = local counter. A standby never reissues a live id. The server id comes from
  `--server-id`, else from a hash of `--node-id`, else it is 0. It is not stored
  in the image; give each shard its own. With `--cluster` each process draws a
  random one.
- **stateid `other`:** embed server id + boot generation (12 bytes are
  plenty: 4 server id, 4 boot gen, 4 counter). A stateid from a dead
  primary fails clean with `STALE_STATEID` instead of aliasing a new
  holder's state.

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

With `churnfs-replicate`, whether or not the flag is set:

- `receive` overwrites a standby that was promoted or written to, without a
  warning.
- If a `send` breaks off, the copy can open cleanly although its free-block
  map and some blocks are from the newer generation. Old files may already be
  unreadable, and new writes damage more.
- An incremental `send` leaves out blocks that only a snapshot uses, if the
  snapshot was taken after the previous `send` and the files changed since.
  That snapshot is broken on the copy.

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
  keep them that way — the server-id prefix gives all the uniqueness
  failover needs.

## 7. Migration path (sequenced, each shippable independently)

1. **Server-qualified clientids/stateids** (§4.2). Small, no protocol
   change, kills the aliasing hazard. Shippable alone.
   ✅ DONE (commit f6c6a22): `clientid = (server_id << 32) | seq`,
   `stateid.other = [server_id:4][boot_gen:4][seq:4]`, `--server-id` flag
   (else FNV-1a of `--node-id`, else 0 = legacy layout).
2. **Bucketed StateManager** (§4.1). Removes the mutex bottleneck; no
   behavior change. Shippable alone.
   ✅ DONE: 64 buckets by `hash(clientid)`, per-bucket locks, lock-free
   atomic id sequences, global name→clientid index, cross-bucket
   share/lock conflict checks serialized by a dedicated conflict lock so
   detection stays exact. Outer `Mutex<StateManager>` removed;
   `find_open` returns owned records. Lock ordering: names -> bucket,
   conflict -> bucket (never reversed).
3. **Grace period + reclaim per RFC** (§4.4, minus WAL). Required before any
   failover story. ✅ DONE: `--grace-period-secs`. Tests: p62_grace_reclaim, and
   the grace step of the e2e suite with the Linux client.
4. **State change log + standby tailing** (§4.3). Failover without
   reclaim storms. Depends on 1–3. DONE, but promotion is experimental, see the
   warning in §4.3: `--state-log-addr`, `--tail-state`,
   `--promote-on-primary-loss`. Tests: p63_failover.
5. **Admission control + client migration** (§4.1). Caps per-server
   state; the 100M-client story only closes here. DONE (2026-10-06):
   `--max-clients` (0=unlimited); new SETCLIENTID at cap → NFS4ERR_DELAY;
   known-client re-establishment always allowed; `--overflow-addr` redirects
   fresh mounts (LOOKUP on root → NFS4ERR_MOVED, fs_locations advertises
   the overflow target). Tests: p64_admission + 2 unit tests.
6. **Optional: persistent state WAL** (§4.4). Fast restart without a
   standby. DONE (2026-10-06): `--state-wal <path>`; every log_append is
   fsynced to the WAL (header: magic+server_id+boot_gen, then seq+len+record);
   on restart the server adopts the WAL's identity and replays via
   apply_record instead of forcing reclaim. Tests: p65_wal (kill -9,
   restart, same clientid + old stateid CLOSE works), WAL roundtrip unit
   test.

The state of the server is reworked again in M4 of the
[readiness plan](federation-readiness-plan.md) (items 4.2 and 4.4 to 4.10).

## 8. Open questions

1. Is the replicated state log (§4.3) worth its complexity, or is a
   well-managed reclaim (§4.4: bounded grace + DELAY shedding) acceptable
   given per-shard client caps? The log is the only path to
   storm-free rolling upgrades.
2. Target clients per shard server (drives shard count for 100M)?
3. Lease duration: keep 90s or extend toward 5 min?
