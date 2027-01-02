# NFSv4.0 State Partitioning for 100M+ Clients

**Status:** Built: bucketed state, server-qualified ids, grace period, state
log and WAL, admission control (see §7). Failover to a standby is experimental.
Not built: drain for rolling upgrades, ordering and jitter during reclaim.
**Date:** 2026-10-06, last checked against the code on 2027-01-01.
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

Today the state is in many small tables, numbers name the server and its start, clients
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

Built. Each table is split into 64 parts with a lock each:

- **Clients, by client ID.** With a client are its open owners, its lock owners, and the
  lists of its opens and locks, so that they go when its lease ends. The lease is an
  object of its own, which records of one client can share (§4.6).
- **Opens, by volume, then by file.** OPEN compares share modes with the other opens of
  the same file, also with those of other owners of the same client. All opens of a
  volume are found without a look at others, and a volume or file without opens has
  no entry.
- **Byte-range locks, in the same way.** There is one entry for each lock owner and file,
  with all ranges that the owner has locked there, in order and apart
  ([state/locks.rs](../crates/churnfs-nfs/src/state/locks.rs)). A LOCK adds its range and
  replaces the type where it covers an older one, and a LOCKU cuts its range out. The
  entry stays when its last range is gone, since the client may lock again with the same
  state ID, and goes with its open.
- **State IDs.** CLOSE, OPEN_DOWNGRADE and the first LOCK of an owner in a file find the
  open by its ID, its next LOCKs and LOCKU the lock. All ranges of a lock owner in a file
  have one state ID.

**LOCKT** (`test_lock`) says what a LOCK of the same owner would get, with the same
conflict: also `GRACE` in a grace period, since others may still reclaim, and a client
that has expired is removed if it is in the way. It leaves nothing behind. Own locks are
those with the name of the owner and the lease of the client: a lock that came by a move is
under the other client ID of its host (§4.6). It needs no open and does not look at the
mode of the file, so whoever has the filehandle can ask who has a lock. If the volume
leaves the node while the request runs, there is no reply, as for a LOCK.

**RELEASE_LOCKOWNER** (`release_owner`) takes a lock owner out with all its locks if none
has a range, else it gets `LOCKS_HELD` and nothing changes. It names no file, so it is for
all volumes of the server. An owner that is not known is released already: Linux sends this
after the CLOSE too. While a step of the owner runs, it gets `DELAY`.

A million opens in 250,000 volumes by 1,000 clients take 250 bytes each. An OPEN then
takes 1 µs, a CLOSE or a look at an open less than 0.5 µs (measured 2027-01-01, M-series
Mac, release build, without the network and the filesystem). Opens of one file are
looked through one by one: 2 µs for an OPEN with 1,000 others of the same file,
0.2 ms with 100,000. A LOCK takes 1.1 µs with its step and looks only at the locks of its
file, a LOCKU 0.8 µs, and the CLOSE of a file with a lock 1.6 µs. A LOCKT takes 0.1 µs in a file
with one lock, and a RELEASE_LOCKOWNER 1 µs (measured 2027-01-02). An owner with a lock in
one file takes about 600 bytes. A READ or WRITE takes 0.1 µs to renew the lease, with a
million opens as with few. A client takes 900 bytes.

Many clients make some requests slower, since these look for expired leases.
SETCLIENTID looks at all clients: 0.25 ms with 20,000 of them. RENEW, OPEN and LOCK look
at the 64th part that their client is in, which is locked meanwhile, also for a READ or
WRITE: with 20,000 clients that makes an OPEN 4 µs and a LOCK or RENEW 3 µs. It grows with
the number of clients; [item 6.5](plan-items.md#65-address-per-node-that-a-survivor-takes-over-m)
has the numbers for more and the remedy.

Expired leases are removed as requests come in: an operation cleans the part of
its client, SETCLIENTID cleans all of them, and an OPEN or LOCK that an expired client is
in the way of cleans that one. The opens and locks of a removed client leave the tables one by
one, so that a client with a million of them stops nobody; until then they count for
nothing.

**Numbers of an owner.** The steps of an open owner are OPEN, CLOSE, OPEN_DOWNGRADE and
LOCK with a new lock owner. Those of a lock owner are LOCK with the state ID of its lock,
and LOCKU. Each owner has one sequence number, whatever file its steps are for
(RFC 7530 §9.1.7), and it is looked at before anything else. The table of rules is at
the top of [state/steps.rs](../crates/churnfs-nfs/src/state/steps.rs). In short: the
next number runs, the last one with the same request gets the first answer again, and
every other number gets `BAD_SEQID` and changes nothing.

- **After an error both the same number and the next one run.** By the RFC some errors
  count and some do not, clients do not agree on the list, and one error can come from
  a place where the client counts nothing. A step that failed has changed nothing, so
  it may run again, and no client is left with a number that the server refuses.
- **A repeated OPEN** gets the state ID, the change numbers and the attributes of the
  first, and its GETFH the same file. If the first still waits for its commit, the
  second waits too.
- **One step at a time.** While one runs, another of the same owner gets `DELAY` on the
  first operation of its compound, which counts nowhere. If something was changed
  before it in the compound, the connection is closed instead. So two OPENs of one
  owner in an NFSv4.1 session, which has no such numbers, can meet a `DELAY` too.
- **An owner that came by a log or a move** may begin with any number that is ahead. Its
  last OPEN and OPEN_DOWNGRADE are known. Its last LOCK or LOCKU is not: if it comes
  again, it runs again, which changes the same range in the same way, and its state ID is
  one step further than in the first answer. It may name the state ID of before the first
  one, as nothing else may. Nor is its last CLOSE known: that one gets `EXPIRED` if it
  comes again after a move.
- A client keeps its 128 newest owners without an open, so that a repeated last CLOSE is
  known; that of an older one gets `EXPIRED`.

**A lock and its open.** The first LOCK of an owner in a file names an open of this client
and this file, with which the lock goes from then on.

- The open must have the mode: reading for a read lock, writing for a write lock, else
  `OPENMODE`. An OPEN_DOWNGRADE leaves the locks that there are.
- **CLOSE frees its locks.** RFC 7530 allows that or an error, and Linux does nothing
  useful with the error. The record of the CLOSE is in the log before anybody else can
  get the bytes.
- A reclaim has the same two forms. The client reclaims its open first and names that:
  a lock without an open is refused.
- A client may name an owner as a new one that the server still knows. Its numbers then
  begin again with that LOCK, and its ranges stay: Linux forgets an owner with its last
  lock, and uses the name again.

**What one client can make the server keep** is limited by constants in state/locks.rs and
state/clients.rs: 131,072 ranges in all its files and 16,384 of one owner in one file. A
LOCK, or a LOCKU in the middle of a range, that would make more gets `RESOURCE`, which
Linux gives to the program; `DELAY` would make it wait for ever. What makes no more ranges
always works. Of its locks without a range the newest 1,024 stay, for a client that does
not release its owners, and the state ID of an older one is `EXPIRED`, as is that of a
released owner. The memory of ranges goes with them: what a lock keeps is at most
four times what its ranges need. The worst case is a client whose every range has an owner
of its own: 90 MB, or 220 MB if each of the names has 1,024 bytes (measured like the
numbers above). Opens are not limited and come on top.

**An OPEN enters its open before it changes the file**: it is reserved together with the
check of the share modes, before the file is emptied, and under the lock of the volume.
Other OPENs see it from then on. If the OPEN fails after that, or the commit it waits
for does, it is taken back, and the client has the open of before with the same state
ID. An own open with DENY conflicts as well (RFC 7530 §9.9).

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
  planned move) keeps the IDs in it and issues new ones of its own. After a move it
  keeps the generations of state IDs **per volume**, the newest 16 of them: those of an
  older one get `STALE_STATEID` or, from a client it knows, `EXPIRED`.

An ID from a dead primary fails clean with `STALE_CLIENTID` or `STALE_STATEID`
instead of aliasing a new holder's state. What a client sees is in
[architecture.md](architecture.md#server-churnfs-nfs).

No protocol change: both fields are opaque bytes on the wire. This is a
prerequisite for any failover story.

### 4.3 State change log (the failover story)

Every state *mutation* — client confirm, open, close, open-downgrade,
lock, locku, release of a lock owner — appends a small ordered record (about 100
bytes: op type, clientid, owner, volume and file, range, stateid, number of the owner) to an
in-memory log with sequence numbers. The log is kept only with `--state-log-addr`, and holds the
newest million records. Lease *renewals* are deliberately not logged (they're
derivable from liveness; logging them would be write amplification for
zero benefit).

The shard standby tails the log over a dedicated TCP stream (`--tail-state`).
Both sides name the version of the records first (7 today). If they differ, each says
so once, and the standby stops to follow and is not promoted: it has no state
that clients could rely on. Update the standby before the primary, and start it
again after the primary. A standby of version 1 sees only a primary with nothing
to say, and connects again every 20 s.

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
  `NFS4ERR_NO_GRACE`. Each volume has a period of its own, and only while it runs
  ([state/grace.rs](../crates/churnfs-nfs/src/state/grace.rs)). The period is looked at
  again under the lock of the file, so no reclaim can come after a new lock. What
  follows from a move is in
  [architecture.md](architecture.md#when-a-volume-changes-its-owner).
- **Server-side shedding, not collapsing** (not built): when the reclaim queue
  exceeds a threshold, return `DELAY` rather than melting. Clients already back
  off on `DELAY`.
- **Persistent state WAL** (built, optional): `--state-wal <path>` appends the
  §4.3 log to a file of its own. On restart *without* a standby,
  the server replays the WAL instead of asking clients to reclaim: the storm
  becomes a local disk read. This is the answer for single-server deployments
  that want a fast restart. One thread writes the file and syncs all records that wait
  together; a request is answered when its record is stored. After a crash, a torn end
  of the file is cut off. If a write fails, the server says so once, empties the file
  and goes on without it, so that clients reclaim after the next start. A file of
  another version stops the start with a message. If the volume [may have lost
  changes](architecture.md#when-a-volume-changes-its-owner), the server empties the file
  instead of replaying it: a client would go on with its old lock and never ask for it
  again. The file is never compacted:
  delete it while the server is stopped if it gets too large, and clients reclaim.

### 4.5 Lock manager

Stays local to the shard. Byte-range conflict detection only matters among
contenders for the same file, and all of those rendezvous at the shard
that owns the file — no distributed lock manager, ever. This is the
payoff of partition-by-shard. Lock records ride the same change log as
opens (§4.3), so failover preserves them: a replay does the same with a range as the
server did.

### 4.6 Lease renewals

**Which requests renew.** RENEW, and as RFC 7530 §9.5 says every operation that names an
open or a lock by its state ID (READ, WRITE, SETATTR, CLOSE, OPEN_DOWNGRADE, LOCK, LOCKU),
and OPEN, LOCKT and RELEASE_LOCKOWNER by their client ID. Also if the operation then
fails: the client is alive. So a client that only reads or writes needs no RENEW.

- The lease is renewed when the operation begins, and again when the reply of the request
  may be sent. **Between the two it does not end**, however long the request waits for
  the store or for a commit ([state/clients.rs](../crates/churnfs-nfs/src/state/clients.rs),
  `InUse`). If the client closes its connection meanwhile, that holds until the commit ends.
- After a move, a host can have two IDs at the new owner: the one that came along with the
  volume, and its own. If both have the same verifier, they share one lease: a renewal or
  a request with either ID keeps what the host has under both. IDs of which neither came
  by a move are never put together.
- A late one counts like a late RENEW: as long as the client is known, nobody else got
  its locks.
- The special state IDs (all bits 0 or 1) name no client and renew nothing. Nor does an ID
  that is not known here: of another start, of an expired client, or made up.
- READ, WRITE and SETATTR look at the state ID for the lease only. They refuse none, and
  do not compare its number, its file or the mode of its open ([item
  6.4](plan-items.md#64-refuse-io-with-an-expired-state-id-m)).
- GETATTR, LOOKUP, COMMIT and others without a state ID or client ID renew nothing, nor
  does a request that was refused before it began.

A renewal by state ID takes the small table with this ID, the part of the table with this
client, and the lease itself. Unlike RENEW it looks at no other client.

**At fleet scale.** 90s lease × 100M clients ≈ 1.1M renewals/sec fleet-wide at perfect
pacing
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
| Tables (§4.1) | Built. The order of locks is at the top of [state/mod.rs](../crates/churnfs-nfs/src/state/mod.rs) | `p97_open_state`, `p100_lockt`, `open_state_scale` |
| Grace period and reclaim (§4.4) | Built: `--grace-period-secs` | `p62_grace_reclaim`, and the grace step of the [e2e suite](../e2e/README.md) |
| Leases (§4.6) | Built | `p11_state`, `p88_outage`, `p99_use_renews` |
| Log of state changes and a standby that follows it (§4.3) | Built, but promotion is experimental: `--state-log-addr`, `--tail-state`, `--promote-on-primary-loss` | `p63_failover` |
| Limit on clients (§4.1) | Built: `--max-clients`, `--overflow-addr`. A client the server knows may always come back | `p64_admission` |
| WAL (§4.4) | Built: `--state-wal`. Every change is synced to the file, many with one sync; the IDs in it stay valid after a restart | `p65_wal`, `p94_stale_clients` |

## 8. Open questions

1. Is the replicated state log (§4.3) worth its complexity, or is a
   well-managed reclaim (§4.4: bounded grace + DELAY shedding) acceptable
   given per-shard client caps? The log is the only path to
   storm-free rolling upgrades.
2. Target clients per shard server (drives shard count for 100M)?
3. Lease duration: keep 90s or extend toward 5 min?
