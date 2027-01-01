# The local log: fast replies, S3 by choice

Date: 2027-01-01. Status: accepted in principle by the owner on the same day
([decision 20](plan.md#owner-decisions)). **Nothing of it is built.** Items 3.33 to 3.39
and V2.9 of the [plan](plan.md) build it; notes for each are in
[plan-items.md](plan-items.md). "Today" is the code on the branch of item 3.27, read on
that day. Figures marked *est.* are estimates.

## 1. The promise

Each volume has a **level**. `local` is the default, also in a cluster. `s3` is a choice.

- **`local`**: a change is confirmed once it is in a log on the disk of the server. About
  a second later it is in the bucket.
- **`s3`**: a change is confirmed once it is in the bucket, as since item 3.27.

"Change" means what fsync, a synced write, or a change of a name or attribute has
confirmed. Unsynced writes are never promised, as with any NFS server.

| What happens | `local` | `s3` |
|---|---|---|
| The server process crashes and starts again on its disk | Nothing is lost | Nothing is lost |
| The machine loses power and comes back before another node has opened the volume | Nothing is lost | Nothing is lost |
| Another node takes the volume over after a crash | **The last moments are lost**: usually a second or two of work, never more than 10 seconds of it | Nothing is lost |
| The node is paused or cut off, and another one takes over | The same loss | Nothing is lost |
| The disk of the server is lost | As for a takeover | Nothing is lost |
| Clean stop (if the bucket answers), planned move, idle close | Nothing is lost | Nothing is lost |
| The bucket does not answer | Clients wait after about 10 s (section 5) | Clients wait |
| The bucket is lost | The volume is lost. The log holds only the last moments | The volume is lost |

What is lost is always the end. The volume is then exactly as it was at one earlier
moment, all files together. A database whose files are all in one volume finds them as
after a power cut.

**What a client can see after a loss:**

- A file made in the lost moments is gone, although fsync had succeeded. Its handle is
  `STALE` and never leads to another file.
- A deleted file is back, a rename is undone, a file has its earlier content.
- **A program that runs on does not learn of it.** If it goes on writing behind the end
  that it remembers, the file gets a hole of zeros. So restart programs that wrote to
  the volume. Holders of locks get an error instead (section 5).
- The admin port says that a takeover may have lost changes, and up to which time they
  were kept.

Use `s3` for data that cannot be made again and has no other copy.

## 2. What is logged

| | A. The operations | B. Changed tree nodes and blocks | C. Small commits of the volume on the disk |
|---|---|---|---|
| Create a file, alone (est.) | 200 bytes, written as 4 KiB; 1 sync | 6 to 9 nodes, 24 to 36 KiB; 1 sync | as B and a manifest, 0.4 to several 100 KiB; 2 syncs |
| Replay | runs the operations again | copies blocks | opens the newest local commit |
| Against it | replay must give the same result | nodes change in place until a commit, so each sync would flush whole paths | a commit closes a segment, so each fsync would leave one to upload, and the order of commits in the bucket would depend on local ones |

**Recommended: A**, like the intent log of ZFS. It is the smallest, and it leaves the
commit to the bucket as it is. A small file costs one client three syncs (OPEN with
CREATE, COMMIT, SETATTR) and about 16 KiB of log (est.). With many clients they share
both.

**Records.** Every change goes through `Fs::change`. It gets a record: the kind, the
arguments, and what the first run decided:

- the time it used, in place of the clock;
- the first change value, and the next one after it;
- the number of the new inode.

Replay runs the same function with these values instead of new ones, and compares the
next change value at the end. Permissions, locks and share modes were checked before, and
are not in the record. Opens and locks are not logged: clients reclaim them in the grace
period, as after any restart.

**Rules for replay:**

1. *It starts from the state of a manifest*, and that manifest says which record comes
   next. So each record runs exactly once.
2. *It ignores quotas and free space.* They were checked the first time. Blocks that were
   free then may still wait for a commit now, so the check could fail on a full volume.
3. *Block numbers need not be the same.* No client sees them, and the new epoch gives new
   segment keys.
4. *Work without visible content has no record*: releasing blocks, compaction, the
   batches of a large delete (5.11). It runs again by itself.
5. *A change without a record is a **barrier***. The log only gets a line that says so, and
   replay ends there. Whatever comes after it is confirmed only once a commit with it is
   in the bucket. Snapshots, extended attributes and everything new are barriers until
   somebody writes a record for them. So a forgotten kind makes the server slower, never
   wrong.
6. *If the result differs, stop.* The volume is not served, its records stay, and the log
   says why. An operator may accept the loss.

**Data of writes is in the log too**, also of large ones and of unsynced ones. Uploading it
first would make an fsync as slow as the bucket, and leaving it out would break "the end
is lost, nothing else". The price is one more local write for each byte. Data that nobody
waits for is written once a volume has 1 MiB of it, so that a COMMIT finds little left to
do.

**Order.** A record is put into the buffer of its volume under the write lock of the
filesystem, so the order of records is the order of changes. Each has the next number of
its volume, `seq`. A reply waits until all records up to the newest one are on the disk.
So whatever a client saw in the volume before is safe with its own change, as in 3.27.
There is no order between volumes.

The lock is held for the copy into the buffer, never for a write or a sync.

**The commit to the bucket** stays as it is. Staging holds the read lock, so no change is
half in it. It notes `seq` of that moment, and the manifest stores it. Once that is stored,
the records up to there are not needed, and those not written yet are dropped. Changes
during an upload go on into the log.

**A reply is confirmed by whichever comes first**, the log or a commit in the bucket. So
every trouble with the log has the same answer: wait for the bucket. That is slower and
never weaker.

## 3. One log per node

A node with 250,000 volumes has one log, because a disk can do a few thousand syncs per
second at best. One thread writes it.

**Writing.** The thread takes the buffers of volumes with a waiting client, writes them as
one **frame**, syncs, and tells all who waited. What arrives meanwhile goes into the next
frame. There is no pause to gather more. Only one frame is under way at a time. A frame
has at most 8 MiB, and 1 MiB per volume while others wait, so a large write does not hold
up small ones for long. Volumes without a waiter cost nothing: they are in no list.

**Files**, in the directory `--log-dir`, mode 0700, since the log holds file data: `id` with
the **log ID** (16 random bytes, made with the directory); `lock`, held with `flock` as long
as the process lives; segments `log-<n>` of 64 MiB, where `n` rises and never comes back;
and `tail-<volume>-<epoch>` with the records of one volume (below).

A frame has a tag, the segment number, its place, its length and a CRC32C, and starts at a
multiple of 4 KiB. In it, records are grouped by volume: uuid, epoch, first `seq`. The first
frame of a segment also says where the last valid frame before it ended. Segments are
filled with zeros when they are made and used again later, so that a sync need not write
file sizes or block maps. The segment number in the checksum tells old content from new.

**Trimming.** In memory there is, for each volume with records that are not in the bucket,
the oldest segment that it needs. A segment that nobody needs is used again. After a
commit a note "volume, up to `seq`" goes along with the next frame, without a sync of its
own. A volume commits about once a second, so segments are free after seconds.

**A slow volume does not pin the log.** If the records of one volume are what keeps the
oldest segment and the log is half full, they are copied into a file of its own, `tail-…`.
After that the segments are free. An outage of the whole bucket does not get there: then
all volumes wait (section 5).

**After a restart** the process reads the segments in order. It syncs what it has read, since
after a crash of the process alone that may only be in the page cache. Then it writes into
a new segment, never behind a torn frame. Its index has one entry for each volume with
records that no note covers, not for each open volume.

- *Torn end:* an invalid frame with nothing valid behind it, or where the next segment says
  that the log ended. Its sync never ended, so it was not confirmed. It is dropped.
- *Damage:* any other invalid frame, or a missing segment. Confirmed records may be gone.
  Each volume is replayed up to its first gap; one that needs records behind it is handled
  as in rule 6.

**Limits and failures:**

| Case | What happens |
|---|---|
| The log reaches `--log-size` (default 8 GiB, at most a tenth of the disk), or the disk is full | Replies wait for the bucket until segments are free |
| A write or a sync fails | The log is given up until the next start: after a failed sync nobody knows what is on the disk. All volumes with the mark (section 4) commit without it, and replies wait for the bucket. `/healthz` and a metric say so |
| A sync takes longer than 1 s | The volumes that wait commit to the bucket as well |

**Sync.** Linux: `fdatasync`. macOS: `F_FULLFSYNC`, because `fsync` there leaves data in
the cache of the drive. Measured on 2027-01-01 on the internal SSD of a MacBook Pro
(M5 Max, in other use, medians of 300 overwrites each, 40 for 8 MiB): `F_FULLFSYNC` 3.1 ms
with 4 KiB, 3.0 ms with 64 KiB, 5.0 ms with 8 MiB; `fsync` 0.02 ms; `F_BARRIERFSYNC`
0.17 ms, which keeps the order but may lose the end. Linux was not measured.

**No disk that lasts.** The default directory is `/var/lib/churnfs/<node id>`. The server
refuses a directory for the log on tmpfs, on a network filesystem (`flock` and sync are not
reliable there) and on the overlay of a container (gone with the container), unless
`--log-dir-may-vanish` is given. Without a usable directory it starts all the same, and
serves every volume as `s3`. It says so at the start, in a metric and on the admin port.
So a missing volume mount makes a container slow, not unsafe.

## 4. Who may replay

**The mark.** The manifest gets a section `log`: log ID, the epoch since which the volume
has been using it, `seq`, and the time of the commit. It means: *this log may hold more*.
A manifest without it is the whole truth.

1. **A change is confirmed by the log only if every manifest that may be the newest has the
   mark of this log.** So the first change after a rest waits for a commit that sets the
   mark (about two requests). The ones after it do not.
2. After a minute without a change, a commit clears the mark: one more PUT for each time of
   work. While it is under way, changes wait for the commit after it.
3. A volume at rest, a closed one and one that was only read have no mark. So a crash
   concerns only volumes that changed in the last minute, and everybody can see which.

**The one rule for replay:** a record is replayed if the newest manifest has the mark with
the ID of this log, the record's epoch is not below the one in the mark, and its `seq` is
the next one. Every other record is not.

- *Another owner:* its takeover manifest has no mark, or its own. The old log never fits
  again, also if the volume comes back later: the mark then has a newer epoch.
- *A rollback (V3.6):* its commit says that the log is used up to the newest `seq`.
- *The same owner again:* the takeover manifest keeps the mark as it is, because replay has
  not been stored yet. A second crash replays the records of both epochs, in the order of
  `seq`.

**Is it the same node with the same disk?** A node that restarts today waits 15 s, because
it cannot tell a dead process from a paused one ([liveness.rs](../crates/churnfs-object/src/liveness.rs)).
With the log it can. The session object gets two more words:

- `lock`: the log ID, the boot ID of the machine (Linux `boot_id`, macOS
  `kern.bootsessionuuid`), and device and inode of the file `lock`;
- `run`: a random number for each process.

A process that holds the lock on a file with the same identity, in the same boot, knows
that the process before it is gone: the system gives a lock up only when its holder has
ended. A copied directory has another inode, a moved disk another boot ID. Then there is no
proof, and the process waits.

**It continues the session** instead of ending it: it replaces the version it has read
(`If-Match`) by its own first beat. Nobody else ever sees the session end, so nobody can
take the volumes meanwhile. That makes no request per volume. Without the proof it
watches the session for 15 s first, as today, and then continues it in the same way, which
is as safe as breaking it. A process that finds another `run` in its session has lost it.
If another node has broken the session by then, the new process begins a new one.

Late requests of the dead process do no harm: a beat names a version that is gone, a
manifest loses or wins its place as in any takeover, and segments have the old epoch.

**Then, for each volume in the index:** read the newest manifest, apply the rule, take the
volume over from exactly this generation (new epoch), replay, serve. These volumes come
first, all at once within the limit of openings, without waiting for a client. All others
open when they are used. Served again after about 1 to 3 s (est.), and then the grace
period, as after any start.

**If the records may not be replayed**, because another node had the volume, they go to
`tail-…`, and a line in the log and a metric say so. Such files stay for 7 days, up to
1 GiB in all. A tool lists the operations in them. Nothing applies them by itself.

Never run a copy of a machine that was made while a node ran on it: both have the same
identity. The runbook (5.18) says so.

## 5. Failover

The new owner continues from the newest manifest. It does not look for the log.

**What must skip ahead.** The old owner may have shown numbers that no manifest knows. This
is so at level `s3` too: other clients see a change before it is stored.

| | Today | With the log |
|---|---|---|
| Change attribute | Skips 2³⁰ at each takeover (`CHANGE_STEP`), and no more than that are used without a commit | Enough. Values in records lie below the skip |
| Inode number. It is also the generation in the handle | **No skip: a fault.** The next owner gives a lost file's number, and so its handle, to another file | Skip 2²⁰ after an owner that did not end cleanly. No more new files than that without a commit: further ones get `DELAY` |
| Snapshot number, 32 bits in the handle | No skip, and a snapshot can be seen before it is stored | Skip 64, with the same limit |
| Block numbers | Repeated, but each epoch has its own keys, and caches use the key | Enough. Segments of the lost end are orphans, and the search after an epoch finds them |
| Time stamps | Never before the newest one in the manifest | Enough: clients compare the change attribute |
| Write verifier | New for each start and takeover | Enough: clients send unsynced writes again. What was confirmed is not sent again |
| Cached pages | | A file that went back has its earlier change value, which stood for just this content. A client compares for "different", which is from memory and needs a kernel test (6.7) |
| Remembered replies | Not carried over | As today: a repeated REMOVE can get `NOENT` |

The step for inodes is the same after a restart on the same node. Replay uses the numbers
in the records; new files start above the skip.

**Locks.** Whoever holds a lock believes that what it wrote is there. After a takeover that
may have lost changes, the new owner refuses to give locks back (`NFS4ERR_NO_GRACE`). Linux
then fails reads and writes under such a lock with an error (from memory, to be tested in
4.11). Opens are given back, because refusing them does not stop a client: it opens the
file again by name.

**How much can be lost?** What was confirmed and is not in the bucket:

- Usually the time between two commits and one upload: 1 to 2 s.
- If uploads are slow, more. So a volume whose oldest unsaved change is older than 10 s
  confirms nothing from the log any more: its replies wait for the bucket. What is lost was
  then confirmed within 10 s, however long the trouble lasts.
- A node that cannot reach the bucket stops serving 10 s after its last good beat (`T`), as
  today. It cannot go on with its log while the bucket is away, because it cannot know
  whether another one has taken over.

**A failover by mistake does lose confirmed data now.** A node that is paused or cut off for
15 s loses its volumes, and what it confirmed last. At `s3` that costs time only. What
keeps it rare and small:

1. A reply from the log is sent only while the node knows that it has the volume. Today
   the check of a reply skips this for everything that is durable
   (`Unsettled::verdict`); that holds only for a commit in the bucket.
2. Uploads about once a second, and the limit of 10 s above.
3. A crashed process is back before the 15 s are over, and nobody takes its volumes.
4. Once volumes open on request (4.16), only those that a client asks for are taken.

**Should a taker wait longer?** It could: the mark tells it that changes may be lost. It
does not, because a busy volume would then be away longer after each real crash, and the
owner accepted the loss. The backlog has such a wait, for clusters that lose power as a
whole.

**The new owner says what happened.** Its takeover manifest gets a section `loss` if the
one before had the mark of another log: when, from which node, and up to which time changes
were kept. It stays until the next loss or until an operator clears it. The admin port
shows it, a metric counts it. It says "may have lost": only the old log knows whether
there was more.

## 6. What needs the bucket before it is answered

| Action | Needs the bucket? |
|---|---|
| fsync, names, attributes | No, at `local` |
| Snapshot, checkpoint | **Yes.** The answer means that the snapshot and everything confirmed before it are in the bucket |
| Name of a fork | No, at `local` (V4.13). Until it has a record it is a barrier. A name that a takeover loses was never used |
| First use of a fork | **Yes**, its name must be in the bucket: another node opens it and sees the bucket only. If the name is not there yet, the owner commits. The first change in the fork waits for the mark |
| Rollback | **Yes**, one commit; the gate is closed until it is stored |
| Planned move, a volume that follows its host | **Yes**: the last commit, without the mark |
| Idle close ("released") | **Yes**, without the mark |
| Clean stop | **Yes**: one commit for each volume with the mark, a few at a time. Volumes at rest need none. `stopped` may be said although some failed: their manifests still have the mark, and their records stay in the log for this node's return |
| Giving up the memory of a volume at rest (V2.8) | Only without the mark, so nothing is in the log alone |
| Change of the level | **Yes**, see below |
| Backup, read-only replicas, `churnfs-fsck` | They read the bucket, and so may lack the last second. For a backup with everything that was confirmed, make a snapshot first. fsck says if the mark is set |
| Names of volumes (V5.4) | **Yes.** Volumes that hold the namespace are always `s3`: a lost removal would leave a name without a volume |

**Changing the level.** To `s3`: the setting and everything before it are stored first, then
the call is answered, and from then on each reply waits for the bucket. To `local`: the
manifest with the mark is stored first. So a crash at any point finds a volume whose
manifest says what was promised.

**`--metadata-sync off`** (3.27) goes away for volumes in a bucket: a third, weaker promise
that no setting names. It stays for image files.

## 7. Image files

An image is on the local disk already, and its commit is a few syncs of that disk. So a
confirmed change survives a crash of the process and of the machine, as at `local`, and is
lost with the disk. There is no level to choose, and the log is not used: replay would need
space that a full image does not have.

## 8. Rejected

- **Blocks or local commits in the log:** section 2.
- **One log per volume:** 250,000 files, and syncs that cannot be shared.
- **Log only what was synced, as ZFS does:** files would come back from different moments.
- **Ask the old node for its records at a takeover:** if it answered, there would be no
  takeover.
- **Use `--state-wal`:** it logs opens and locks for image files, syncs each record alone,
  has no checksums and skips what it cannot read.
- **A shared disk or a log service:** a second store to run, which is what removing etcd ends.
- **A copy on a second node before the reply:** would close most of the gap for one network
  round trip. In the backlog, as the owner accepted the loss.

## 9. To be measured

First targets, all *est.* Item 3.28 measures them and names the disk.

| What | Target |
|---|---|
| One client unpacks 40,000 files of 4 KiB, where a sync of the disk takes at most 1 ms | under 5 minutes, at any delay of the bucket. On the Mac above, three syncs of 3.1 ms per file already take 6 minutes |
| 64 clients unpack | at least 1,677 files/s, what 3.27 measured with a bucket without delay |
| One small change alone | the time of a sync and 0.5 ms |
| Small changes beside a client that writes at full speed | at most the time of two frames of 8 MiB |
| Age of the oldest unsaved change, 20 ms per request | under 2 s in 99% of samples |
| Requests to the bucket of one constant writer | at most 2 PUT/s, as without clients that wait |
| Restart with 2,500 volumes in the log, 20 ms per request | all served 10 s after the start of the process |
| Log on the disk | at most twice what is not in the bucket, and 256 MiB |
| 250,000 open volumes, 1% busy | the same syncs per second as with 2,500 volumes |

Also `fdatasync` on the disks of the trial, in the VM of Colima and on cloud disks.

## 10. Tests that would find a wrong design

Each rule below is switched off once in the tests, which must then fail.

**A. One earlier state.** Random operations run on a volume and on a simple model that keeps
every state. The disk of the log is simulated: a crash keeps what was synced and any part of
the rest. The process, the machine or the disk fails at every write, sync and request.

- Restart on the same disk: the volume equals the model at one moment, not before the last
  confirmed change. Names, contents, attributes, inode numbers and change values are
  compared.
- Takeover: it equals the model at the moment of the last stored commit, and the lost
  changes were confirmed within 10 s.
- A second and a third crash during replay. A full volume with deletes before the crash. A
  barrier between two changes. A change of the level, a rollback, a clearing of the mark.

**B. Nothing stands for two things.** A ledger over all owners and runs notes every pair that
a client could have seen: handle and file, handle with change value and content, snapshot
handle and snapshot, object key and content. No pair may come twice with something else. It
must fail with a step of 0.

**C. No foreign log is replayed.** All orders of: crash, restart, takeover by another node,
return of the volume by a planned move, second crash, copy of the log directory, and a late
manifest or beat of the dead process. The model of sessions
([model.rs](../crates/churnfs-object/src/liveness/model.rs)) gets "continue with proof" and
"continue after 15 s", and must still show that no two processes serve.

**D. Replies.** A node is paused and cut off at each step between a change and its reply. A
reply is never sent after the lease is over. The acknowledgement check (p75) runs at both
levels and judges each kind of failure by the table in section 1.

**E. The file.** Each byte of a log is changed or cut; recovery finds the torn end or reports
damage, and never takes a wrong record. Old content of a used segment is never read as new.
The decoder is fuzzed (5.15).

**F. With kernel clients** (5.21, 6.7): kill and restart, power cut of the VM, a takeover with
loss while programs write, append and hold locks. This shows what programs really see, and
corrects section 1 if it is otherwise.
