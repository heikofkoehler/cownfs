# Federated NFS on S3: readiness plan

Date: 2026-12-28. Status: work started on M0. Decisions 1 and 3-9
follow the recommendations below; decision 2 (AWS account) is open and blocks M3.
Code state audited: `408ec9b`.

The shared-object phases ([shared-object-plan.md](shared-object-plan.md)) are
merged and the core works in the lab. This plan covers what stands between that
and a trial with real data, then reliance on failover, then production.

It comes from an audit of the code on 2026-12-28. Unless a problem is marked
*reproduced*, it was found by reading code. Each item is one pull request.
Sizes are relative: S, M, L.

## Rules

- Until M5 is reached, churnfs holds **test data only**.
- Every bug fix comes with a test shown to fail on the old code.
- Every test runs automatically, in the PR checks or nightly.
- One behaviour has one owner: where two designs overlapped, one was dropped.

## Owner decisions

On 2026-12-28 the owner left the open questions to the implementer's judgement.
Decisions 1 and 3-9 therefore follow the recommendations; the owner can change
any of them. Decision 2 (AWS account) is still open and blocks M3.

| # | Question | Recommendation | Blocks |
|---|---|---|---|
| 1 | What does the trial run on? | S3 volumes only (no image files), logs in the bucket, no etcd | M1 scope |
| 2 | Who provides an AWS account, a test bucket and a spending limit? | A dedicated test bucket, manual approval per run, a small monthly cap | M3 |
| 3 | Do create, rename and delete wait for S3 before replying? | Yes, with an opt-out. It limits a client to roughly 10–20 such operations per second (estimate) | M3 |
| 4 | What do clients see while S3 is down? | They wait, as with a hard NFS mount | M3 |
| 5 | Is trusting the user ID a client sends (AUTH_SYS) acceptable? | Yes for machines you administer on a private network. Otherwise Kerberos is a separate project | M2 |
| 6 | Is client root treated as root? | Keep today's default, but the trial configuration maps root to an unprivileged user | M2 |
| 7 | How much data loss and recovery time is acceptable? | Nightly backup to a second bucket, a restore drill first, and another copy of the data elsewhere | M5 |
| 8 | Where will it run, and must mounted clients survive a node crash? | Not promised in the trial. Later, give each volume an address that moves with it | M6 |
| 9 | Does one server need to serve several volumes? | Decide after the trial, from the real number of volumes | Backlog |

## Milestones

M2 can run alongside M1, and M4 alongside M3. Everything else is in order.

### M0. Stop the known data loss, make CI honest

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

### M3. Correct and usable on real S3

| Item | Size |
|---|---|
| S3 credentials: session tokens and IAM roles | S |
| Run the store and single-node suites on real AWS; first measurements | S/M |
| Metrics for S3, commits, ownership and garbage collection | M |
| Make the fixed throttles configurable | S |
| Stop compacting small segments for no gain | S |
| Find the newest log entry without listing the whole log | S |
| Do not hold the filesystem lock during an upload | S |
| **One outage rule:** reads answer "try later"; writes, commits and metadata changes wait until committed or fenced; leases do not expire meanwhile. A read inside a change must wait too: if it fails, the server exits (status 4). Today it waits 60 s | M |
| Change attribute that moves on every change (today: whole seconds) | M |
| Remember replies across reconnects, so a resent rename does not fail falsely | M |
| Commit as soon as a client waits | S |
| **Metadata changes are durable before the reply** | M |

The last item comes last on purpose: it multiplies commits, and the ones above
absorb that. A lock wait must not be held during the S3 commit.

**Done when:** the suites pass on AWS on three days with no segment or manifest
key written twice; a two-minute injected outage causes no application error, no
lost lock and nothing applied twice; unpacking about 80,000 small files is
measured. If the manifest passes 1 MB there, do "smaller manifests" (M7) before M5.

### M4. Linux client state is right

| Item | Size |
|---|---|
| Correct errors for unknown operations (today the whole request fails) | S |
| READLINK. Done early: the M2 client suite needs it. READ of a symlink must still become an error | S |
| After a restart, tell clients their state is stale; never reuse client IDs; keep a live client valid until its new ID is confirmed | S |
| Open state: one record per file, sequence number per owner | L |
| Lock state: several ranges per owner; reclaim works for each of them | L |
| LOCKT and RELEASE_LOCKOWNER | S |
| Reads and writes renew the lease | M |
| pynfs and pjdfstest baselines, image file against bucket, nightly | S + M |
| Kernel-client lock tests | S |

All of these edit `state.rs`, so they merge one after another.

**Done when:** with a kernel client, two open files, two ranges in one file,
`F_GETLK` and SQLite writers on two machines all work; a two-minute stream with
a lock held keeps the lock; every known pynfs or pjdfstest failure is explained.

### M5. Trial with real data

| Item | Size |
|---|---|
| Clean stop without the 30 s wait for idle clients | S |
| Refuse two processes with one node ID; check on every heartbeat write | S |
| Check that a volume opens before taking it over | S |
| Refuse to start if the node's own name does not resolve | S |
| Scheduled snapshots in cluster mode | S |
| Compaction with bounded memory | S |
| **Backup, verify and restore for S3 volumes** (two pull requests). A backup target belongs to one volume | L |
| Bucket versioning runbook; fsck names lost objects | S |
| Server image and systemd unit | M |
| Upgrade rule (stop all, upgrade, start) and a test opening data from the previous release | S |
| Crash tests with several volumes: in process, then with kernel clients | S + M |
| Fuzz the object-format decoders | S |

**Go only if:** M0–M4 are done and no open bug loses or exposes data; a restore
from a second bucket matches every checksum; the crash suite is green 20 nights
in a row with nothing lost.

**Trial limits:** S3 volumes only; one volume per node plus a spare; about
100 GiB and an agreed file count per volume; private network; root squash on; a
second copy of the data elsewhere; mounted clients may need to remount after a
node crash.

### M6. Rely on failover

- S3 time limits that fit the ownership window (M). A late heartbeat must not
  make a node look as if it had given up its volume.
- Wait only once on a crash takeover (S); never refer clients to a dead node (S);
  check the target of a move (S).
- One bad volume does not stop failover for the others (M).
- Refuse conflicting lock reclaims (M); refuse I/O with an expired state ID (M).
- Truthful readiness check (S).
- An address per volume that moves with it (M, decision 8). The old node must
  release it as soon as it stops serving.
- Kernel-client tests: a hard mount with an open file and lock through moves and
  crashes, a slow store, nightly kills (M + S + M + M).

**Done when:** a mounted client with an open file and a lock resumes without an
application error in 20 of 20 crashes and 20 of 20 moves, within 135 s at the
default settings, and no conflicting lock is ever granted.

### M7. Production

Namespace admin tool (M), retiring a node (S), less background S3 traffic (M),
opens and locks kept across a clean restart (M), cheaper orphan scans (S),
smaller manifests (M), benchmark trends (M), cluster soak (M), client kernel
matrix (S).

**Done when:** a 72-hour soak on real S3 with a crash at least hourly loses
nothing, supported limits are published from measurements, and someone other
than the author has done an upgrade, a restore and a node replacement from the
runbook.

### Backlog: only when a need is shown

Several volumes per node (L in total), parallel requests per connection (try the
`nconnect` mount option first), paged segment table, range reads, reclaim and
rollback for S3 volumes, separate delete credentials, OPEN_CONFIRM, VERIFY and
NVERIFY, fatal fsync errors on image files (needed first if images ever hold
real data), the etcd entry size limit.

## Main risks

- **The commit engine (M1)** is the most sensitive code, and its tests missed
  these bugs before. That is why the new checks run under real concurrency.
- **Durable metadata may be too slow on S3.** M3 measures it before the trial.
- **The CI runner may lack an NFSv4.0 client.** M0 checks that first; the
  fallback is a VM on the runner.
- **AWS access** (decision 2) blocks M3 and everything after it.
