# The local log: fast replies, S3 by choice

Date: 2027-01-01. Status: the owner decided the promise on the same day
([decision 20](plan.md#owner-decisions)): `local` is the default, and the loss at a
failover is accepted. How it is built is a proposal that was reviewed, not decided.
**Built:** the file (3.34: section 3 without the `tail-…` files), records and replay in the
engine (3.35: section 2), the mark, the restart and the takeover (3.36: sections 4 and 5), and
the replies (3.37: [how they work](architecture.md#replies-from-the-log)), and the
[tests of section 10](plan-items.md#339-fault-tests-of-the-two-levels-m) (3.39).
Items 3.38 and V2.9 of the [plan](plan.md) build the rest; notes for each are in
[plan-items.md](plan-items.md). "Today" is the code on the branch of item 3.27, read on that
day. Figures marked *est.* are estimates.

## 1. The promise

Each volume has a **level**. `local` is the default, also in a cluster. `s3` is a choice.

- **`local`**: a change is confirmed once it is in a log on the disk of the server. About
  a second later it is in the bucket.
- **`s3`**: a change is confirmed once it is in the bucket, as item 3.27 builds it (wave 9).

"Change" means what fsync, a synced write, or a change of a name or attribute has
confirmed. Unsynced writes are never promised, as with any NFS server.

| What happens | `local` | `s3` |
|---|---|---|
| The process crashes, or the machine loses power, and it is back on its disk before another node has opened the volume | Nothing is lost | Nothing is lost |
| Another node takes the volume over after a crash | **The last moments are lost**: usually a second or two of work, never more than 10 seconds of it | Nothing is lost |
| The node is paused or cut off, and another one takes over | The same loss | Nothing is lost |
| The disk of the server is lost, and another node takes the volume over | The same loss | Nothing is lost |
| The server starts again without the log that it had: the disk is gone, not mounted or read-only | The volumes that changed last stay closed until the disk is back, another node takes them, or the operator starts the server with `--accept-log-loss`. In the last two cases the same loss | Nothing is lost |
| The log is damaged or an old copy | What it has is used. What it lacks is lost, and the server says so | Nothing is lost |
| Clean stop (if the bucket takes the last changes within 30 s), planned move, idle close | Nothing is lost | Nothing is lost |
| The bucket does not answer | Clients wait after about 10 s (section 5) | Clients wait |
| The bucket is lost | The volume is lost. The log holds only the last moments | The volume is lost |

A server never gives up its own changes by itself, since it cannot tell a lost disk from one
that is not mounted yet. It does not use a new directory in its place either, and serves at
`s3` until then. So a server whose disk is really gone needs the option once. What the option
covers is in [architecture.md](architecture.md#a-server-without-its-log).

In a cluster other nodes may take over after 15 s. A process is back sooner, a machine that
reboots usually is not. So count a reboot without a clean stop as a takeover.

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
commit to the bucket as it is. A small file that GNU tar unpacks on Linux costs one client
[four syncs](benchmark.md#volumes-in-a-bucket) (OPEN with CREATE, SETATTR, WRITE, SETATTR)
and about 20 KiB of log (est.). With many clients they share both.

**Records.** Every change goes through one function of the engine, `Fs::run_change`. A kind
that can be repeated is an `Op` (core/engine/record.rs). It gets a record: the kind, the
arguments, and what the first run decided:

- the time it used, in place of the clock. A change reads the clock once, and replay
  raises the highest time issued to it;
- the first change value, and the next one after it;
- the number of the new inode.

Replay runs the same function with these values instead of new ones, and compares the
next change value at the end. Each record must begin with the change value at which the one
before it ended. The first one begins at the change counter of the commit that the replay
starts from, not at that of the takeover manifest, which has skipped some. What is new
after a takeover gets the skipped numbers all the same: replay goes back to those of the
records and, at its end, forward again. New inode numbers follow each other in the same way.
Permissions, locks and share modes were checked before, and
are not in the record. Opens and locks are not logged: clients reclaim them in the grace
period, as after any restart.

**Rules for replay:**

1. *It starts from the state of a manifest*, and that manifest says which record comes
   next. So each record runs exactly once. Until the replay has ended, no commit may be
   made and nothing else changed: such a commit would say that it has more or less than it
   does. A crash in the middle just starts the same replay again.
2. *It ignores quotas and free space.* They were checked the first time. Blocks that were
   free then may still wait for a commit now, so the check could fail on a full volume.
   Until those are released, a volume may use more than its size.
3. *Block numbers need not be the same.* No client sees them, and the new epoch gives new
   segment keys.
4. *Work without visible content has no record*: releasing blocks, compaction, the
   batches of a large delete (5.11). It runs again by itself.
5. *A change without a record is a **barrier***. It takes the next `seq` and nothing is
   written, so the log has a gap, and replay ends there. Whatever comes after it is confirmed
   only once a commit with it is in the bucket. What happened decides, not the kind: if the
   change counters of the engine moved and there is no record, it is a barrier. So are
   snapshots and extended attributes until somebody writes a record for them, an operation
   that failed but left something changed, such as a write that ran out of space halfway,
   and a change that somebody makes beside `Fs::run_change`, which the next change finds. So
   a forgotten kind makes the server slower, never wrong. An operation that changed nothing
   is not in the log at all.
6. *If the result differs, stop.* The volume is not served, its records stay, and the
   server says why. An operator may accept the loss.

**Data of writes is in the log too**, also of large ones and of unsynced ones. Uploading it
first would make an fsync as slow as the bucket, and leaving it out would break "the end
is lost, nothing else". The price is one more local write for each byte. Data that nobody
waits for is written once a volume has 1 MiB of it, so that a COMMIT finds little left to
do. On a slow disk the log can limit large writes, which 3.28 measures. If it does, such
data can stay in the buffer longer: a commit drops it from there.

**Order.** A record is put into the buffer of its volume under the write lock of the
filesystem, so the order of records is the order of changes. Each has the next number of
its volume, `seq`, which never goes back within an epoch. A reply waits until all records
up to the newest one are on the disk. So whatever a client saw in the volume before is
safe with its own change, as in 3.27. There is no order between volumes.

The lock is held for the copy into the buffer, never for a write or a sync.

**The commit to the bucket** stays as it is. Staging holds the read lock, so no change is
half in it. It notes `seq` of that moment (`VolumeCommit::seq`), and the manifest stores it
(3.36). Once that is stored,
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
up small ones for long. Volumes without a waiter cost nothing: they are in no list. Records
that nobody can wait for yet stay in memory, at most 64 MiB for the node. Above that the
bucket confirms.

**A gap.** The log does not get every change: it may be full, or a change is a barrier. It
confirms nothing behind such a gap until the bucket has the changes before it. Nothing is
kept for a volume whose changes are all in the bucket, so the log cannot see by itself that
a change is missing. The caller therefore says with each record up to which `seq` the
bucket has everything. Without that, the first change after a barrier could be confirmed
and then not be replayed.

**Files**, in the directory `--log-dir`, mode 0700, since the log holds file data: `id` with
the **log ID** (16 random bytes, made with the directory); `lock`, held with `flock` as long
as the process lives; segments `log-<n>` of 64 MiB, where `n` rises and never comes back;
`spare`, the next segment while it is made; and `tail-<volume>-<epoch>` with the records of
one volume (below). The directory itself is locked too: a removed `lock` file would
otherwise let a second process in.

A frame starts at a multiple of 4 KiB. It says to which log it belongs (the ID), where it is,
where the valid frame before it ended, and which segment was the oldest one still needed.
Its records are grouped by volume, and a CRC32C covers everything. The layout is in
[storage-layout.md](storage-layout.md#the-local-log). The ID is a secret of the directory,
so file data that a client chose can never pass for a frame. The segment number tells old
content from new.

Segments are filled with zeros when they are made and used again later, so that a sync need
not write file sizes or block maps. **A segment has its full length and its name, both
synced, before the first frame is written to it.** From then on a sync of the file is
enough. A `tail-…` file is synced in the same way before what it replaces is free.

**Trimming.** In memory there is, for each volume with records that are not in the bucket,
the oldest segment that it needs. Segments become free from the low end only, and only
after a **synced** frame names a higher one as the oldest. Otherwise a power cut could
leave a log whose newest frame calls for a segment that is already overwritten. After a
commit a note "volume, epoch, up to `seq`" goes along with the next frame, without a sync
of its own. It covers that epoch up to `seq` and all earlier epochs. A takeover manifest
gets no note, because the replay is not in it. A volume commits about once a second, so
segments are free after seconds. The segment that the last stored beat names (section 4) is
not used again before a later beat is stored.

**A slow volume does not pin the log.** If the records of one volume are what keeps the
oldest segment and the log is half full, they are copied into a file of its own, `tail-…`.
After that the segments are free. An outage of the whole bucket does not get there: then
all volumes wait (section 5).

**After a restart** the process takes the lock, continues its session (section 4), and only
then reads the log. Reading 8 GiB can take longer than the 15 s after which others may take
the volumes. It syncs the segments and then reads them past the page cache (`O_DIRECT`; on
macOS `F_NOCACHE`). After a crash of the process alone a frame may be in memory only, and
after a failed sync the system can show a frame that the disk does not have (from memory).
Then it writes into a new segment, never behind a torn frame.

`F_NOCACHE` may still return what is in the cache. That does no harm. Such a frame was
never confirmed, and its records are the next changes of their volumes. They are stored in
the bucket before the log confirms anything new. If the frame is gone at the next start, the
segment behind it names an end that is not there, and the log counts as damaged.

It reads the log once. The index holds the places of the records that no note covers, so
each volume reads only its own. Volumes without such records cost nothing.

- *Torn end:* an invalid frame with nothing valid behind it, or where the next segment says
  that the log ended. Normally its sync never ended, so it was not confirmed. It is
  dropped. One case looks the same: the disk lost or damaged a frame that was synced after
  the last beat. Then up to about 2 s of changes are lost without a report. That takes a
  disk that breaks its promise and a crash in the same moment.
- *Damage:* any other invalid frame, a missing segment, one with another length, a part that
  cannot be read, or a file `id` that is missing or damaged. Behind an invalid frame every
  4 KiB are searched for a valid one. The chain of ends finds the rest.
- *Old copy:* the log does not have the frame that the last beat of the session names
  (section 4), at that place and with that checksum. The machine was set back, the disk lost
  synced data, or this is a copy of the directory that went another way. If that
  beat is gone or names another log, this is assumed, unless the log is empty or was closed
  cleanly.
- *New:* it is empty or was closed cleanly, and that beat is gone or names another log. It
  gets a new ID all the same. Nearly always nothing is missing. But it can be a copy from
  before the first record, or from after a clean stop, and then confirmed changes are gone.
  Only the marks of the volumes show that, as with an old copy. The ID that is replaced
  goes into `past` (below) too, if anything was ever written with it.

**A clean end.** If no volume needs a record when the server stops, the file `id` says so and
names the place where the log ended. The word is taken back before the next frame is
written. If the log ends elsewhere than `id` says, one of them is an old copy.

**Another format.** The file `id` has the version of the log and decides. A start with another
version is refused while the log may hold records: "stop the old build cleanly first". A
version in a frame does not decide, since a damaged byte must not look like another build.

**A damaged log or an old copy gets a new log ID first.** Confirmed records may be gone,
and a volume that lacks only its last ones shows no gap. With the new ID, every volume that
has the mark of the old one counts as one that may have lost changes (section 5), also if
it is opened a week later. What can be read is still replayed in this run, each volume up
to its first gap.

The file `id` keeps the earlier IDs, and is synced with them before the new one is used. As
long as it has any, a further start treats the log as damaged, whatever it finds, and
replays by all of these IDs. Once no volume needs a record from before the new ID (its
replay is stored, or its records were moved to a `tail-…` file or dropped), a frame is synced
that names a segment of the new ID as the oldest. Then `id` is written with the new ID
alone, and the earlier ones go into a second list, `past`. Records are not looked for by
these, and a start does not count as damaged because of them. They only say that this
directory was that log. So a volume that still has the mark of one is opened with a loss,
and not refused as if its disk were missing.

The old segments need not be deleted: no start looks below the oldest one. A volume
whose replay was refused does not hold this up: its records are moved as well. If the file
`id` was damaged, the earlier IDs are taken from the segments.

**Limits and failures:**

| Case | What happens |
|---|---|
| The log reaches `--log-size` (default 8 GiB; at most a tenth of the disk is not built yet, see [3.38](plan-items.md#338-local-log-5-of-5-many-volumes-m)), or the disk is full | Replies wait for the bucket until segments are free. A frame goes into blocks that the segment has already. On a filesystem that copies at each write (btrfs, APFS with snapshots) it can lack space too, and then the next row applies |
| The write or the sync of a frame fails | The log is given up until the next start: after a failed sync nobody knows what is on the disk. All volumes with the mark (section 4) commit without it, and replies wait for the bucket. A metric, `/status` and the text of `/healthz` say so. Its status stays 200: the node serves correctly, only slower, and a restart does not repair a disk |
| A sync takes longer than 1 s | The volumes that wait commit to the bucket as well |

**Sync.** Linux: `fdatasync`. macOS: `F_FULLFSYNC`, because `fsync` there leaves data in
the cache of the drive. Measured on 2027-01-01 on the internal SSD of a MacBook Pro
(M5 Max, in other use, medians of 300 overwrites each, 40 for 8 MiB): `F_FULLFSYNC` 3.1 ms
with 4 KiB, 3.0 ms with 64 KiB, 5.0 ms with 8 MiB; `fsync` 0.02 ms; `F_BARRIERFSYNC`
0.17 ms, which keeps the order but may lose the end. The log as built, with each write:
3.1, 3.1 and 6.0 ms. In the VM of Colima on the same machine `fdatasync` took 0.08 ms with
4 KiB. That is too fast for a disk, so this VM probably does not pass the sync on. No other
Linux was measured.

**No disk that lasts.** The default directory is `/var/lib/churnfs/<node id>`. The server
refuses a directory for the log on tmpfs, on a network filesystem (`flock` and sync are not
reliable there) and on the overlay of a container (gone with the container), unless
`--log-dir-may-vanish` is given. Whoever gives it has agreed that a start finds another
directory: it then counts as `--accept-log-loss` for all volumes, unless the directory cannot be
locked or read. Without a usable directory it starts all the same, and
serves every volume as `s3`. It says so at the start, in a metric and on the admin port.
Only if another process has the directory, or a newer version wrote it, the server ends.

The check cannot see every directory that vanishes: an anonymous volume of Docker and an
`emptyDir` of Kubernetes look like a disk. So the server image (5.16, 3.37) gets no default
directory, and whoever gives `--log-dir` there says that it lasts. An `emptyDir` survives
a restart of the container; a deleted pod counts as a lost disk.

## 4. Who may replay

**The mark.** The manifest gets a section `log`: log ID, the epoch whose records count,
`seq` and the change counter of the commit, and the time when it was staged. It means:
*this log may hold more*. A manifest without it is the whole truth.

1. **A change is confirmed by the log only if every manifest that may be the newest has
   the mark of this log with the present epoch.** So the first change after a rest waits
   for a commit that sets the mark (about two requests). The ones after it do not.
2. After a minute without a change, a commit clears the mark: one more PUT for each time of
   work. From the moment this is decided the log confirms nothing. Only a commit that has
   every change up to that moment may leave out the mark. One that was staged before keeps
   it, or a change that was confirmed since would be lost without a word.
3. A volume at rest, a closed one and one that was only read have no mark: a commit sets it
   only if the epoch has a change. So a crash concerns only volumes that changed in the last
   minute, and everybody can see which.

**The one rule for replay:** a record is replayed if the newest manifest has the mark with
the ID of this log and the epoch of this record, and its `seq` is the next one. Every other
record is not. The only exception: as long as the file `id` keeps earlier IDs, records are
replayed by these too. Each volume with the mark of an earlier ID gets a section `loss`,
whatever is found.

Records are dropped for a whole volume at once, and only if the mark of its newest manifest
names no ID that this log has or had. After a second crash the log can have records of two
epochs, and the newer ones say nothing about the older ones. If the volume is open here, its
records from before the takeover are dropped once a commit has the replay, or at once if the
takeover manifest has no mark.

- *Another owner:* its takeover manifest has no mark, or its own. The old log never fits
  again, also if the volume comes back later: the mark then has a newer epoch.
- *A rollback (V3.6):* its commit says that the log is used up to the newest `seq`.
- *The same owner again:* the takeover manifest has a new epoch but keeps the mark as it is,
  because the replay has not been stored yet. The first commit after the replay sets the
  mark to the new epoch, and until it is stored the log confirms nothing (point 1). So a
  second crash replays the same records again, and what two processes wrote is never mixed.
  Without this, records behind a barrier, which were never confirmed, could follow
  confirmed ones of the next process.

**Is it the same node with the same disk?** A node that restarts today waits 15 s, because
it cannot tell a dead process from a paused one
([liveness.rs](../crates/churnfs-object/src/liveness.rs)). With the log it can. The
session object gets five more words:

- `lock`: the boot ID of the machine (Linux `boot_id`, macOS `kern.bootsessionuuid`), and
  device and inode of the file `lock`;
- `run`: a random number for each process;
- `beat`: a random number for each beat. By it a process knows its own beats. If it finds
  another one, its session is over: another process has it, or this machine was set back or
  copied;
- `synced`: the last synced frame of the log: log ID, place and checksum. Until a new process
  has checked the log, its beats repeat what it found. Then it writes a frame of its own with
  random content, and it confirms nothing from the log before a beat has named that frame.
  So another copy of the directory is always found out;
- `unclean`: volumes of this session may have been left with changes that no manifest has.

Whoever breaks a session keeps these words, except `beat`. A process that does not use a log
repeats `synced` of the session before it, and says `unclean`. So a start without the disk,
or with a build that cannot use the log, does not make a whole log look old. Only after
`stopped` without `unclean` the word counts no more for another directory: the disk may be a
new one.

A process that holds the lock on a file with the same identity, in the same boot, knows
that the process before it is gone: the system gives a lock up only when its holder has
ended. A copied directory has another inode, a moved disk another boot ID. Then there is no
proof, and the process waits.

**It continues the session** instead of ending it: it replaces the version it has read
(`If-Match`) by its own first beat. Nobody else ever sees the session end, so nobody can
take the volumes meanwhile. That makes no request per volume. A process that finds another
`run` in its session has lost it.

Without the proof it waits 15 s, breaks the session and begins a new one. It must not
continue it: two processes in one session could both own the same epoch, if the first one
was only paused. Nor does it ever continue a session that has ended by then, `stopped` or
`broken`. Nothing is lost by that. The mark names the log and not the session, so the log is
replayed all the same, unless another node was faster.

A continued session says `unclean` from its first beat on and never takes that back. The
process before it crashed, and the new one does not know all volumes which that one had
changed. So a later `stopped` frees the volumes at once, but takers treat them as after a
crash: a mark counts as a loss. The next start after a clean stop has a new session without
the word.

Late requests of the dead process do no harm: a beat names a version that is gone, a
manifest loses or wins its place as in any takeover, and segments have the old epoch.

**Then, for each volume in the index:** read the newest manifest, apply the rule, take the
volume over from exactly this generation (new epoch), replay, serve. These volumes come
first, all at once within the limit of openings, without waiting for a client. All others
open when they are used. Served again after about 1 to 3 s (est.), and then the grace
period, as after any start.

If the bucket fails during a replay, the volume is taken over again, so with a new epoch: the
keys of segments have the epoch, and a second replay may cut them differently. Two threads of
one process never take one volume over at the same time: there is a lock for each volume, and
the look at the newest manifest comes after it. Their manifests would have the same bytes, and
the bucket could not tell them apart. The first commit after a replay is made also if there was
no record, since it drops the old mark.

A volume that the process before had may be assigned to another node by now. To that one the
session is alive, so it would wait for ever. So this node takes the volume over, replays and
stores what the log has, and names the other one as successor. It serves it to nobody
meanwhile.

**If the records may not be replayed**, because another node had the volume, they go to
`tail-…`, and a line in the log and a metric say so. Until 3.38 makes these files, the records
are dropped. Such files stay for 7 days, up to
1 GiB in all. A tool lists the operations in them. Nothing applies them by itself.

Never run a copy of a machine beside the original: both have the same identity. The
runbook (5.18) says so.

## 5. Failover

The new owner continues from the newest manifest. It does not look for the log.

**What must skip ahead.** The old owner may have shown numbers that no manifest knows. This
is so at level `s3` too: other clients see a change before it is stored. So a missing mark
does not prove that nothing must be skipped.

| | Today | With the log |
|---|---|---|
| Change attribute | Skips 2³⁰ at each takeover (`CHANGE_STEP`), and no more than that are used without a commit | Enough. Values in records lie below the skip |
| Inode number. It is also the generation in the handle | Skips 2²⁰ (`INODE_STEP`), unless the newest manifest names a successor. No more new files than that without a commit: further ones get `DELAY` | Enough. Also no skip after a released manifest (V2.1) |
| Snapshot number, 32 bits in the handle | Skips 64 (`SNAP_STEP`) | Enough |
| Block numbers | Repeated, but each epoch has its own keys, and caches use the key | Enough. Segments of the lost end are orphans, and the search after an epoch finds them |
| Time stamps | Never before the newest one in the manifest | Enough: clients compare the change attribute |
| Write verifier | New for each start and takeover | Enough: clients send unsynced writes again. What was confirmed is not sent again |
| Cached pages | | A file that went back has its earlier change value, which stood for just this content. A client compares for "different", which is from memory and needs a kernel test (6.7) |
| Remembered replies | Not carried over | As today: a repeated REMOVE can get `NOENT` |

The step for inodes is the same after a restart on the same node. Replay uses the numbers
in the records; new files start above the skip.

**Locks.** Whoever holds a lock believes that what it wrote is there. After a takeover that
may have lost changes, the new owner refuses to give locks back
([decision 23](plan.md#owner-decisions)). So does every owner after it, until one of
them has completed a grace period. Linux then fails reads and writes under such a lock with
an error, until the program closes the file. The code is `NFS4ERR_RECLAIM_BAD`: after
`NFS4ERR_NO_GRACE` all other files of the host wait for the end of the grace period
([L2](plan-items.md#answers-of-411a)). Opens are given back, because refusing them does not stop a client: it opens the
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

**The owner says what happened.** Its takeover manifest gets a section `loss` if the one
before had a mark and this owner has no sound log with that ID: it is the log of another
node, or it was damaged or old (section 3), or an operator has accepted the loss. Not if the
session of the owner before says `stopped` and not `unclean` **and** has set the mark itself,
in the epoch of its manifest: then everything is in the bucket. A mark that it only kept from
the owner before it says that a replay was not stored. If an operator accepts a
difference (rule 6), the next commit has the section. It says when, from which node, and up
to which time changes were kept. Its word `open` is cleared by one commit when the
first complete grace period has ended, also if nothing else has changed. A release or a
move after that moment clears it in its own commit. Until then locks
are refused, and another loss keeps the earlier time. The section stays until the next loss or until an operator clears it. The admin port
shows it, a metric counts it. It says "may have lost": only the old log knows whether there
was more.

## 6. What needs the bucket before it is answered

| Action | Needs the bucket? |
|---|---|
| fsync, names, attributes | No, at `local` |
| Snapshot, checkpoint | **Yes.** The answer means that the snapshot and everything confirmed before it are in the bucket |
| Name of a fork | No, at `local` (V4.13). Until it has a record it is a barrier. A name that a takeover loses was never used. Removing one needs the decision object in the bucket first, then a record of its own in the log |
| First use of a fork | **Yes**, its name must be in the bucket: another node opens it and sees the bucket only. If the name is not there yet, the owner commits. The first change in the fork waits for the mark |
| Allowance that a fork gets from its parent (V4.15) | **Yes**, in the parent's manifest, before the fork hears of it. It has no record and is no barrier: if it is lost, nobody has used it |
| Rollback | **Yes**, one commit; the gate is closed until it is stored |
| Planned move, a volume that follows its host | **Yes**: the last commit, without the mark |
| Idle close ("released") | **Yes**, without the mark |
| Clean stop | **Yes**, within the 30 s of 4.21: first the volumes with changes that are not in the bucket, then those that only have the mark, as many at once as openings (256 at first). Volumes at rest need none. `stopped` is said only if the log was read and has no record that a volume may still need. Otherwise the session just ends: this node continues it if it is back within 15 s, and after that others take the volumes as after a crash. Volumes that were not opened since a crash do not prevent `stopped`, but the session then says `unclean`. A mark that could not be cleared does not prevent it either. After `stopped` without `unclean` it means nothing any more, if the session has set it itself |
| Giving up the memory of a volume at rest (V2.8) | Only without the mark, so nothing is in the log alone |
| Change of the level, and of the limits of a tree | **Yes**, for the level see below |
| Backup, read-only replicas, `churnfs-fsck` | They read the bucket, and so may lack the last second. For a backup with everything that was confirmed, make a snapshot first. fsck says if the mark is set |
| Names of volumes (V5.4) | **Yes.** Volumes that hold the namespace are always `s3`: a lost removal would leave a name without a volume |

**Changing the level.** To `s3`: first the log stops confirming replies of this volume. Then
one commit stores the setting with everything before it and without the mark. Then the call
is answered. If that commit fails, the volume goes on waiting for the bucket. To `local`:
the manifest with the setting and the mark is stored first, and only then does the log
confirm replies. So a crash at any point finds a manifest that says what was promised.

**`--metadata-sync off`** (3.27) is refused for volumes in a bucket: it would be a third,
weaker promise that no setting names. It stays for image files.

## 7. Image files

An image is on the local disk already, and its commit is a few syncs of that disk. So a
confirmed change survives a crash of the process and of the machine, as at `local`, and is
lost with the disk. There is no level to choose, and the log is not used: replay would need
space that a full image does not have.

So an image does not get faster. One client unpacks 18 files per second into an image
(measured for 3.27 on a Mac), which is 37 minutes for 40,000. Whoever makes many small files
uses a volume in a bucket.

## 8. Rejected

- **Blocks or local commits in the log:** section 2.
- **One log per volume:** 250,000 files, and syncs that cannot be shared.
- **Log only what was synced, as ZFS does:** files would come back from different moments.
- **Ask the old node for its records at a takeover:** if it answered, there would be no
  takeover.
- **Use `--state-wal`:** it logs opens and locks for image files, not what is written to
  files, and it is never compacted.
- **A shared disk or a log service:** a second store to run besides the bucket.
- **A copy on a second node before the reply:** would close most of the gap for one network
  round trip. In the backlog, as the owner accepted the loss.

## 9. To be measured

First targets, all *est.* Item 3.28 measures the rows for one volume and names the disk. The
requests of a constant writer are measured with V2.7, the rows for 2,500 and 250,000 volumes
and the restart with a full log in 4.17.

| What | Target |
|---|---|
| One client unpacks 40,000 files of 4 KiB, where a sync of the disk takes at most 1 ms | under 5 minutes, at any delay of the bucket. On the Mac above, four syncs of 3.1 ms per file already take 8 minutes |
| 64 clients unpack | at least 1,677 files/s, what 3.27 measured with a bucket without delay |
| One small change alone | the time of a sync and 0.5 ms |
| Small changes beside a client that writes at full speed | at most the time of two frames of 8 MiB |
| One client writes 10 GB and syncs once | at least 80% of the speed at `s3` on the same machine. Also measured on a disk with 125 MB/s, without a target |
| Age of the oldest unsaved change, 20 ms per request | under 2 s in 99% of samples |
| Requests to the bucket of one constant writer | at most 2 PUT/s, as without clients that wait |
| Restart with 2,500 volumes in the log, 20 ms per request | all served 10 s after the start of the process |
| Restart with a full log (8 GiB) on a disk with 125 MB/s | the session goes on within 2 s, no volume is lost to another node, all are served within 3 minutes |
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
- A second and a third crash during replay. A crash with a barrier and records behind it,
  a restart, one confirmed change, a second crash. An operation that fails halfway. A full
  volume with deletes before the crash. A barrier between two changes. A change of the
  level, a rollback, a clearing of the mark.

**B. Nothing stands for two things.** A ledger over all owners and runs notes every pair that
a client could have seen: handle and file, handle with change value and content, snapshot
handle and snapshot, object key and content. No pair may come twice with something else. It
must fail with a step of 0.

**C. No foreign log is replayed.** All orders of: crash, restart, takeover by another node,
return of the volume by a planned move, second crash, copy of the log directory, a log
directory set back to an earlier state, a session that had said `stopped`, and a late
manifest or beat of the dead process. The model of sessions
([model.rs](../crates/churnfs-object/src/liveness/model.rs)) gets "continue with proof"
and, without the proof, "break after 15 s and begin a new session", and must still show
that no two processes serve. It must fail if a session is continued without the proof.

**D. Replies.** A node is paused and cut off at each step between a change and its reply. A
reply is never sent after the lease is over. The acknowledgement check (p75) runs at both
levels and judges each kind of failure by the table in section 1.

**E. The file.** Each byte of a log is changed or cut; recovery finds the torn end or
reports damage, and never takes a wrong record. If the damaged frame held the last records
of a volume and lies before the place that the last beat named, that volume reports a loss.
After a damaged log was replayed and stored, a second restart reports none. A failed sync followed by a crash of the process
and a power cut leaves no gap before a confirmed record. A power cut comes between the
making or renaming of a file and the sync of the directory. Old content of a used segment
is never read as new. The decoder is fuzzed (5.15).

**F. With kernel clients** (5.21, 6.7): kill and restart, power cut of the VM, a takeover with
loss while programs write, append and hold locks. This shows what programs really see, and
corrects section 1 if it is otherwise.
