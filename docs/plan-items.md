# Notes on the items of the plan

Notes for whoever implements an item of the [plan](plan.md), milestones M3 to M7:
why it is needed, which files it touches, what the reviews corrected. The order,
the state and the gates are in the plan and not repeated here, and so is what each item
[needs](plan.md#the-items-of-each-lane) and who goes first
[in the same files](plan.md#the-same-files). "After 3.11" in a note gives a reason, not the whole
list. The notes come
from a reading of the code at `f390419` on 2026-12-30; check them against
current code first. S, M and L are relative sizes.

"Merged" below a heading means that the item is in `main`. Its text stays as it
was written before the work, so "today" there is the code before the item. Where
an item that is not merged says "today", check whether a merged one changed it.

Items named V come from the [volume scale design](volume-scale-design.md), called
"the design" here. Its [section 9](volume-scale-design.md#9-what-each-step-proves)
says when each one is done. **F** marks steps of that design that change a stored
format. Items that include a V step must meet its exit condition as well, except
where a note says otherwise.

Six items are built in two parts, a and b: 3.28, 3.36, 3.39, 4.11, 5.22 and V2.6. Both are under one
heading, which says what belongs to which.

"The log design" is the [local log design](local-log-design.md). Notes marked *Local log*
say what the levels `local` and `s3` (decision 20) change for an item.

Items named K build access by key (decision 26), and "the access design" is
[access-design.md](access-design.md). Notes marked *Access* say what it changes for an item.

## M3. Correct on S3, with bounded cost

### 3.1 Split engine.rs and server.rs by topic, no behaviour change (M)

*Merged.*

Most later items touch these two files (5,703 and 3,514 lines). Without the split, waves cannot run side by side.

core/engine/{mod,commit,files,dirs,snapshots,check}.rs; nfs/server/{mod,conn,exec,commit_loop,ops_read,ops_write,ops_open,ops_names,readdir,admin}.rs. Moves only. All other file names in this plan assume this split.

### 3.2 Store interface: credentials, HEAD, conditional GET, conditional replace, batch delete (M)

*Merged.*

Cheap ownership checks, the lease per node and mass deletes need these calls.

object/{bucket,s3,mem,fault,uri}.rs, tests/conformance.rs. Design storage-ops 2 for session tokens and roles. PUT and HEAD return the ETag, which 3.6 needs. Each call gets a conformance test on RustFS; if RustFS lacks one, provide a fallback (GET, or single deletes). A local HTTP stub covers 409 on conditional create, 503 SlowDown, the security-token header and role credentials. With V1.2: a conditional replace (If-Match) in the Bucket trait. A stale version and a missing object are both refused; after a lost answer the caller reads the object back. 3.26 rests on this.

### 3.3 Test rig: slow store in Compose and an in-process cluster simulator (M)

*Merged.*

Replaces the AWS runs. Every scale target needs counted requests and injected delay.

e2e/compose.yaml, e2e/run.sh, new object/tests/scale_common and nfs/tests/scale_cluster.rs. Pinned Toxiproxy in front of RustFS (testing 12). The simulator runs many ClusterAgents on MemObjectStore behind FaultBucket. First step: check whether nconnect opens more than one connection on 4.0 (the Colima kernel mounts NFSv4.0; the e2e suite runs there). Compose sets a memory limit per container, and a run fails if any container was killed for memory. With V1.1: a test asserts the requests per node and per volume of today's code. Later items lower the numbers in the same test.

### 3.4 Find the newest log entry without listing; trim the namespace and control logs (S)

*Merged.*

Both logs grow forever and every node lists them each round.

object/{caslog,etcd,namespace}.rs. Remember the last generation and GET the next until missing. LIST only at start or when the remembered entry is gone. The controller keeps the newest 100 entries and at least one day. After an append that stalled, check that the previous entry still exists, as the volume log does.

### 3.5 Delete and truncate by existing extents; maximum file size; bounded maps (M)

*Merged.*

A sparse 1 PiB file can block a volume for days. Two maps grow for the life of the server.

core/engine/{files,dirs}.rs, core/store.rs, object/manifest.rs. Iterate extents by range, set a maximum file size, section() returns an error above u32. rmdir reads at most a few entries. binary_search in is_pinned as a stop-gap until 5.1. Skip last_gen on object volumes; limit the readahead map to 10,000 inodes.

### 3.6 Ownership check: small, with its own time limits, and safe against late heartbeats (M)

*Merged.*

An idle 1 TiB volume downloads about 3 MB/s by the survey's estimate. Short limits also make late heartbeats more likely, so the protection must land here.

object/{volume,liveness}.rs. NotHeld needs two heartbeats of the same incarnation with increasing sequence numbers, neither listing the volume; wait_free accepts one today. GET of generation+1 plus HEAD of the current one. The HEAD must return the ETag of the manifest this node wrote; if it differs or is missing, fall back to GET and the epoch check. Do not hold `last` during the manifest PUT. Liveness gets its own store handle with short limits (storage-ops 10). A waiting standby retries store errors.

Close the window for stale reads that section 2 of the design describes, with both of these: the owner checks the head after its heartbeat succeeded, and confirms as of the time before that heartbeat; the taker reads the heartbeat once more after its takeover manifest and, if it changed, waits a full T+margin before it serves. One of the two alone is not enough.

Tests: the order of events in the design, shown to fail on the old code; replay an older heartbeat after a takeover; our generation trimmed and then recreated by a stalled node; 503 on the liveness handle only. Do not make the check per volume parallel: 3.26 removes it before a node owns more than one volume.

From 3.2: open the liveness handle with `uri::connect_with` and set `call_timeout`, the only limit that covers a whole call with its repeats. A write that ran out of time can still arrive later.

### 3.7 Configurable limits and a bounded reply cache (S)

*Merged.*

Fixed limits would be what every test measures. 1,000 streaming connections can pin 32 GiB.

nfs/throttle.rs, server/conn.rs, binary flags. Charge per compound, key by client IP, 0 means unlimited, per-file limits off by default. The connection limit is a flag that also works with --cluster, with a metric and a log line. Do not cache replies of read-only compounds. Drop buckets when a connection closes. Keep the state log only when a standby address is set.

### 3.8 Table of nodes, owner looked up when needed: idle cost per node stays constant (M)

*Merged.*

Is V1.5. Background traffic is nodes times volumes today, the first limit a growing cluster hits.

nfs/cluster.rs, object/{namespace,liveness}.rs. Only the controller reads all heartbeats, in parallel. It writes one object, cluster/members (node, session, load, draining, name of the controller), only when it changes; nodes read it with a conditional GET. There is no map from volume to node: a node that is asked for a volume reads its newest manifest, looks up the address of an owner that is in cluster/members, and remembers the answer for a short time. publish_owners and the owner map go. A remembered generation proves nothing once it may have been trimmed: if the last successful check is older than half the time manifests are kept, list the log again.

Also here: errors handled per volume, no referral to a node that is not in the table, one takeover does not block the controller. A manifest head is read by the controller only for a volume that needs placing or is claimed twice; for this, heartbeats keep the list of held volumes until 4.16. A taker that is not the controller still waits a second time until 3.26. Tests: counted requests as in V1.5, a stale table, a new controller.

### 3.9 Metrics for S3, commits, ownership and garbage collection (M)

*Merged.*

Every later gate reads these numbers.

nfs/metrics.rs, new object/metered.rs, object/{uri,volume}.rs. Storage-ops 7. Add requests per round, manifest and table bytes, commits per second, changes per commit, connections, throttled replies. Labels stay bounded; per-volume series only for owned volumes.

From 3.7: `/metrics` already shows connections, refused connections and throttled requests per limit.

### 3.10 Do not hold the filesystem lock during an upload (S)

*Merged.*

Group commit cannot form batches while the lock is held.

core/engine/commit.rs, server/commit_loop.rs. Durability 3; storage-ops 15 stays dropped. Test: with 100 ms per PUT and 64 connections, the commit rate stays flat while changes per commit grow.

### 3.11 Node identity: one process per ID, its session in the manifest, a name that resolves **F** (M)

*Merged.*

Correctness. A duplicate node can break the stale-read bound.

object/{liveness,manifest}.rs, binary. The incarnation check sits inside beat(), so round, set_acquiring and stop all use it. After the first heartbeat, wait one interval and check again. Record the incarnation in the takeover manifest. A 'stopped' heartbeat skips the wait only if its incarnation is the one in the newest manifest, so a late one from an earlier process frees nothing. Require --node-id in cluster mode; refuse to start if it does not resolve. Is V1.3 **F**: the incarnation is called session, and a volume is freed by the session its manifest names, not by the node's name. The list of held volumes stays in the heartbeat until 4.16, so that part of V1.3's exit condition is tested there.

### 3.12 Segment cache limited by bytes and shared by the process (M)

*Merged.*

Ten small commits per second replace the whole read cache in 26 seconds by the survey's estimate.

object/segment.rs. One budget and one flag per process from the start, so several volumes share it. One download for concurrent misses. Evict only changed segments in set_map. Replace the full-map LRU scan.

### 3.13 One outage rule (M)

*Merged.*

Correctness. An S3 outage must not cause application errors or lost locks.

server/{commit_loop,ops_read,ops_write}.rs, core/txg.rs, object/s3.rs, state.rs (lease extension). Reads answer DELAY; writes, commits and metadata changes wait until committed or fenced; leases do not expire meanwhile. Corrupt data stays an I/O error. Set the data request limits here (storage-ops 10).

The rule as built is in [architecture.md](architecture.md#when-the-store-does-not-answer).

### 3.14 Housekeeping cost follows the work, not the stored bytes (S)

*Merged.*

Every segment object is listed each minute, even when idle.

object/{volume,gc,keys}.rs. Fixes the key layout that 3.17 and 5.4 use: segments, packs of the compaction, table pages and packs of commits each have their own prefix per epoch, and all but segments sort by generation. After a takeover, and again after the settling time, list only the part of each older epoch above its last committed segment or generation; the manifest records both. A living owner deletes its own abandoned uploads. fsck offers a full orphan scan on demand for leftovers of a crash in between. No trim, pin or compaction pass without a commit or waiting work. Random spread on timers. Includes 'stop compacting small segments for no gain'. Test: crash after each kind of upload and before the manifest, take over, object gone after the settling time; 3.17, 5.4 and 5.5 extend it.

From 3.2: a key that the reply to a batch delete leaves out is returned as deleted. Only the orphan scan finds it again.

### 3.15 Junction table: read on change, indexed, stable cookie, extensible format (S)

*Merged.*

Linear scans hurt from several hundred volumes. A listing can skip names.

nfs/ns_exec.rs, nfs/cluster.rs, object/namespace.rs. Maps by name and uuid, a stored number of 3 or more per junction as cookie. Decoders of the junction table, control log and heartbeat skip unknown optional fields. Do not extend this format for growth: V5.4 and V5.6 replace the table.

From 3.8: address look-ups are no longer part of a round. Every node still parses all junctions in every round, which was not measured at 100,000.

### 3.16 Paged segment table (1 of 3): format, model and pure table code (M)

*Merged.*

Every commit rewrites about 6.3 MB at 1 TiB today. This format decides the limit of a volume.

New object/segtable.rs, not wired in. Start with a small model run that chooses page size (candidates 64, 128, 512 entries) and change-list size; record the table bytes per changed block at 1 and 10 TiB. Segment entry: number, live blocks (all, list or 512-bit map), location with epoch (own object, compacted copy, or pack with offset and length), dead state. Pack record: ID, number of segments that refer to it, live bytes, dead state, updated in the same commit as the entries. Index pages above the table pages hold live blocks, dead segments and the sparsest segment per page, so cleanup finds work without reading all pages. The manifest holds the root, totals and a bounded change list. A freed block is a blind entry in that list; its page is read only when the list is merged or a location is needed. Rule: deletion and compaction use merged pages only, and merging a release of a block that is already free is an error that stops commits. Tests: model with packs included, a double release, bit flips. A location must leave room for a segment that belongs to another volume, or the lineage of V4.3 must fit beside the table; decide it here.

### 3.17 Paged segment table (2 of 3): use it in commits, open and replicas (M)

*Merged.*

Commit and open cost then follow the change, not the volume.

object/{manifest,volume,gc,segment,replica}.rs, core/{space,volume}.rs, core/engine/commit.rs, fsck. This item owns all of these files in its wave. Open reads the manifest only. Pages load on demand into a cache with a byte budget. Changed pages upload with the segments, before the manifest. Superseded pages follow the retired-object rule. Old manifests are refused with a clear message. Rerun the crash-at-every-PUT, GC and pin suites. Test: requests at open, and CPU and memory per commit, are equal at 1,000 and 5 million segments.

From 3.14: the manifest records for each older epoch the last generation it committed (`last_gen`), so table pages above it belong to no commit.

From 3.16: `Stamp::n` must go on after the pages of a failed try of the same generation, or two pages get one name. `PageSource::pages` should fetch side by side: a commit that merges reads about as many pages as it writes, 10 to 20 for a small one.

From 3.30: a commit has what `TableRoot::record` takes. Each entry of `added` is a `Change::Add` with `Live::first(held)` and the epoch of the owner, each range of `freed` a `Change::Free`, in this order. The test `commit_delta.rs` does so. `change_live` in object/volume.rs is what the table replaces; the counts in `BumpSpace` go too, and with them the check there for a segment without live blocks.

### 3.18 Paged segment table (3 of 3): dead segments, freed blocks and batch deletes (M)

*Merged.*

Deleting 1 TiB would otherwise upload hundreds of GB of manifests.

object/{gc,volume,manifest}.rs, core/engine/commit.rs. Dead state in the table, freed blocks as ranges. Each manifest lists only what its own commit retired. An object retired at generation R is deleted when all older manifests are gone and the delay and reader pins allow it, and manifest R is trimmed only after that; otherwise ten commits per second would grow the retired list without limit. DeleteObjects with a few requests in parallel. When idle, merge waiting changes with at most one commit every 30 s. Test: 10,000 commits with a reader pin leave the manifest size flat.

From 3.16: the retired list spills into pages of the table itself, so a manifest need not be kept until its own list is worked off. The merge puts a moved segment's old object on that list. Hold a deletion back while `TableRoot::load` is high. A busy volume needs no extra merges for changes on old pages: a quarter of each merge goes to the pages in turn. Until such a page is merged, a wrong release there is not found.

From 3.17: there is no deletion intent any more. The collector works from the table of the last commit. Measured on the table alone with 5 million segments, for one commit that frees a block in each of very many old segments: with 30,000 such segments one merge writes 751 pages and needs 9 MB of memory; with 100,000 it is 29,263 pages (15 MB) and 316 MB; with 400,000 it is 73,042 pages (38 MB), 792 MB and 1.6 s of CPU, before any upload.

As built: `VolumeSink::room` bounds the pieces (runs of blocks within one segment) that one commit frees, so that a large deletion does not fill the list of waiting changes up to `LIST_HARD`; what has no room waits in the second queue of freed blocks. But each commit frees at least as many pieces as the one before queued, and 4,096 more. So while one owner works, this queue, counted in pieces, is never longer than the largest commit made it, whatever the load. Each open can add what the last commit freed, because both queues are then joined; every commit after the first one of an owner makes the queue shorter again while it is longer than that. It grows only over many owners in a row that each end after a few commits, if the last commit of each freed more than an open releases (28,672 pieces less the table changes that wait, at least 4,096). Above `LIST_HARD` the merge then takes as many pages as it needs, as it did before this limit: about 230 per commit for 10,000 random blocks each in a volume of 200 GiB. Manifests are still deleted one by one: a stalled owner concludes from its last generation still being there that nobody took the next one. Left for 5.11: the numbers of freed blocks are in memory one by one (8 bytes each) and are sorted when a commit is staged, under the lock that lets reads through; and their ranges are in every manifest until they are released, not in pages.

### 3.19 Change attribute that moves on every change; flags word in the inode (M)

*Merged.*

Correctness. Clients keep stale data when two changes fall in one second.

core/engine/{files,dirs}.rs, server/{ops_names,ops_open,ops_read}.rs. PS-08. Before and after values under one write guard, before any durable wait. While the inode format is open, add a flags word and reserve the 'frozen' bit for V4.10. A build that meets a flag it does not know refuses to write the volume. V5.2 uses the flags word's rule that an old build refuses to write.

From 3.5: a write that runs out of space leaves blocks beyond the file size. Deleting the file now frees them, but if the file grows first, their content becomes visible. The failed write must remove them.

### 3.20 Clean stop without the 30 s wait (S)

*Merged.*

Every later cluster test restarts nodes.

server/{mod,conn}.rs, cluster.rs, binary. The connection loop also checks the stop flag. After the drain, close the gate, commit, then write the stopped heartbeat only if the commit succeeded. Test with a client that streams requests through SIGTERM.

### 3.21 No store reads under the filesystem lock (1 of 2): reads (M)

*Merged.*

One cold read plus one waiting writer stops the whole volume.

core/{wanted,health,btree}.rs, object/segment.rs, server/{mod,ops_read,ops_names,readdir,exec}.rs. How it works: [architecture.md](architecture.md#reads-and-the-lock). Test: with a 2 s GET delay, nobody else waits for the cold read (p91).

From 3.17: a read of a cached block takes the lock of the segment cache, which all volumes share, once, and a second time for about one in 16 table pages on its way (`RecentPages` in segment.rs). Measured with `SegmentDevice::read_block` on random blocks of 5,000 small segments, all cached, release build: about 1.5 million reads per second with one thread and 740,000 with 8 together, against 2.1 million and 920,000 with the list of all segments in memory. In volumes with more than some 10,000 segments the lowest page is often not among the recent ones, which costs one more use of the lock.

### 3.22 No store reads under the filesystem lock (2 of 2): changes (M)

*Merged.*

Random writes beyond the cached metadata fell to roughly 20 per second at 50 ms per GET (estimated).

core/{wanted,btree,store}.rs, core/engine/{mod,commit,files,dirs}.rs, server/{mod,ops_write,ops_names,ops_open}.rs, slot.rs. How it works: [architecture.md](architecture.md#reads-and-the-lock). Tests: with 2 s GETs or during an outage, nobody else waits for a cold change (p92); random operations on two volumes, one of them cold, with failing reads, a full disk and others that change things between two runs (`changes_unlocked.rs`).

`Fs::foresee` runs the steps of an operation on a `Trial` of each tree, which reads what the operation will read and allocates nothing. An operation that gets another step on a tree needs it in its list too; the tests then find a read after the first step. Extended attributes and snapshots have no such list, and no NFS request needs one.

Left open: a block costs its whole segment (up to 2 MiB) until 5.4, and the memory of all fetches together has no limit until 4.15.

### 3.23 Remember replies across reconnects (M)

*Merged.*

Correctness. A resent rename must not fail falsely once replies wait for S3.

New nfs/drc.rs, server/conn.rs. Key: client address without port, xid, and a checksum over the whole RPC call including its credentials, so no user can get another user's reply. In-progress state. Limits in bytes per client and in total. Not carried to another node; document that. Repeat the existing two-user test across two connections.

From 3.13: a request that ended with `Session::close` or `refused` must not be remembered.

### 3.24 Commit as soon as a client waits (S)

*Merged.*

Removes up to 100 ms per durable operation.

core/txg.rs, server/commit_loop.rs. Durability 5. Only after 3.10, otherwise batches shrink to one change.

From 3.13: the pauses of `sync_cycle` during an outage stay as they are; only the sleep before it becomes a wait for work.

### 3.25 A waiting request does not block its connection (M)

*Merged.*

If a Linux host uses one connection, one wait for S3 stopped the whole host, lease renewal included.

The rules as built are in [architecture.md](architecture.md#replies-that-wait). Tests: nfs/tests/p93_*.rs.

Left open:

- A READ, or a change that reads, still keeps its connection while the store does not answer. So does a request that waits for the filesystem lock, during a long commit of a move that failed, or while the snapshot scheduler deletes a snapshot; those take no `Hold`. A RENEW behind them waits too. It still counts if it comes after the end of the lease, unless a request of another client has removed the state meanwhile: one that needs its locks, a SETCLIENTID, or any from a client in the same of the 64 buckets.
- Each connection still has a thread. 2,000 connections with 8 waiting replies each used 4 threads and 8 descriptors more than without, and 64 MB more memory (debug build, macOS).
- On Linux, 2,000 connections that change one volume at the same moment compete for the lock of its `Fs`, and nearly all the time goes to waking threads: 16,000 unsynced writes took 0.3 s, but 5 to 9 s in the first round (18 cores, release build). Older than this item; with 1,000 connections it is rare.

From 3.3: Linux 6.8.0 opens four connections with `vers=4.0,nconnect=4` and sends requests on all of them ([e2e](../e2e/README.md#observations)). Clients that mount without it still use one.

### 3.26 Takeover through one lease per node: check the volume first, wait once (L)

*Merged.*

Is V1.4. How it works: [architecture.md](architecture.md#who-a-node-is); why it is safe: the text at the top of object/liveness.rs.

What later items build on:

- 4.13: the lease covers any number of volumes already; `NodeLease::add_volume` sends no request. A test has 1,000 volumes on one lease.
- 4.14: a process whose session was broken still exits. It could begin a new session instead.
- 4.16: the session still lists its volumes, and the controller reads each live session in every round.
- With role credentials a second store handle fetches its own keys. If the role service fails in the last 5 minutes before they expire, beats stop although the old keys still work.

### 3.27 Metadata changes are durable before the reply (M)

*Merged.*

Correctness. A crash could undo acknowledged creates and renames.

The rules as built are in [architecture.md](architecture.md#what-a-reply-stands-for). Tests: nfs/tests/p96_durable_names.rs, p75_ack_check.rs, core/tests/state_ticket.rs, and the e2e ledger with renamed and deleted names.

Left open:

- One client that makes files one after the other is as slow as the commits. The local log changes that (3.37).
- An OPEN with CREATE of a file that was stored long ago waits for a commit if anybody has changes that are not durable, such as unsynced data of another client. To wait for that file only, `Fs::ticket_for_state` would have to know for each inode and name in which commit it last changed.
- A change that is sent again to the next owner after a crash can fail although it was made; see 6.6.
- NFSv4.1 sessions still wait on the thread of their connection.
- After an error of a broken disk, an OPEN that joined an open of the same owner leaves the state ID one step further than the client knows. That matters once 6.4 refuses old ones.

*Local log*: what this item builds is the level `s3`, and the way to wait that `local` uses too. 3.37 lets the same ticket be settled by the log. So a reply asks only "is this ticket settled?" and never looks at a commit itself. `--metadata-sync off` is for image files only since 3.37.

### 3.28 M3 measurement on RustFS (S)

Replaces the AWS gate and gives the baseline for 5.22. Its final run comes last before the gate of M3, after all items up to wave 14.

- **3.28a**, the tools (*merged*): the measurement of the disk, the job that unpacks, and the runs at `s3`, which is what every volume does today. Needs nothing.
- **3.28b**: the runs at `local`, the outage, the audit and the final run. After 3.39b, 3.40 and 4.19.

e2e only, docs/benchmark.md. 80,000 small files at 0 and 80 ms per request; two-minute outage; suites three times in a row; write-once audit through bucket versioning if RustFS supports it, else its request log.

From 3.27: at `s3`, and today at the only level there is, unpacking takes [four commits per file](benchmark.md#volumes-in-a-bucket), one after the other. With 20 files one client made 1.4 files/s at 80 ms, so 80,000 files take about 16 hours, and the e2e job ends after 45 minutes. So at `s3` measure all 80,000 files with 64 unpackers at once, 16 to 18 minutes at 80 ms (calculated from 640 and 1,280 files), and one unpacker with 1,000 files, about 12 minutes. Write the level next to each number, since 5.22 compares with them. Each unpacker needs a part of the files and a user of its own, since a client sends the OPENs of one user one after the other.

At 0 ms the time of RustFS for a PUT decides: 5 ms would be 53 minutes for all files with one client. On a busy Mac it was 1 to 1.5 ms over 20 files, which would be about 25 minutes. Try 1,000 files first.

Write down the number of live segments and of objects after the unpack too (`churnfs_volume_live_segments`, or the `segments:` line of fsck). Each change of a name now has its own commit and so its own small object; 5.5 merges them.

*Local log*: the unpack runs at `local` with one client and with 64, at 0 and 80 ms, and at `s3` with 64. First measure the disk: median and p99 of `fdatasync` for 4 KiB, 64 KiB and 8 MiB in the VM of Colima, and write it beside every figure. Then the rows for one volume in [section 9](local-log-design.md#9-to-be-measured) of the log design, except the requests of a constant writer, which need V2.7. If one client misses 5 minutes for 40,000 files on a disk that syncs in 1 ms, find out which of the four waits per file is more than one sync.

As built (3.28a): `e2e/measure.sh`, described in [benchmark.md](benchmark.md#volumes-in-a-bucket). No real figures yet; the full run needs a quiet machine. How 3.28b plugs in:

- *Level*: the constant `LEVEL` in measure.sh becomes an option. At `local` the server gets the options of 3.37 and a log directory on the volume `disk`, the one that was measured, and the table a column for the syncs of the log.
- *Outage*: a second toxic on the same proxy while `unpack` runs. Use the soft mount that is there. It gives up 60 s after the connection is gone, but waits as long as the server lives: with a store that was silent for 150 s (toxic `timeout`, 4 unpackers, Linux 6.8.0-117, 2027-01-01) no tar reported an error, and the run went on and passed. Give `--stall` more than the outage, since without a commit for 120 s the tool ends the run. Bring the store back before the client unmounts.
- *Write-once audit*: RustFS 1.0.7 has versioning (tried on 2027-01-01). Two PUTs of one key show as two versions in `GET ?versions`, a PUT refused by `If-None-Match` as none, and a delete leaves the version and adds a marker. So switch it on in `rustfs-init`, and at the end no key of a segment, page, pack or manifest may have two `Version` entries. The request log is not needed.
- *Objects after the unpack*: the tool counts when the server has stopped, and the GC delay is not over then. 'Under 1,000 objects' needs a second count after the delay.
- *Final run*: `e2e/measure.sh` as it is, then with the new options. Use `--warm` too, and compare the memory it prints with the limit of [3.40](#340-memory-of-a-server-that-reads-back-what-it-stored-s).

### 3.29 Test store for very large volumes (M)

*Merged.*

The in-memory store keeps every byte and the block size is fixed at 4 KiB, so a 100 GiB volume does not fit in memory.

New object/sparse_mem.rs, for tests only. Lossless: zero blocks cost nothing, blocks made by its generator are kept as a seed, every other block is kept in full, equal ones once. Passes the conformance tests with generated data.

Measured in a release build: a volume with 100 million extents takes 19 minutes and 5.3 GB of memory, one with 10 million 2 minutes and 2 GB. Build time and manifest size grow in step with the extents, so tests use the small sizes and compare ratios.

### 3.30 Commit state carries a delta (M)

*Merged.*

Each commit copies the live counts of the whole volume, so paging only the upload would leave CPU and memory growing with it.

core/{space,volume}.rs, core/engine/commit.rs, and the conversion in object/volume.rs. The engine hands over segments added and blocks freed, not a copy of the space map. A retry compares deltas. Totals are kept apart. The fixed list of four tree roots becomes a versioned list with a reserved entry for the dead-list tree of 5.2. Behaviour stays the same; the old manifest is still written from a full map inside the object crate until 3.17.

### 3.31 Deletes and renames on a full disk change everything or nothing (M)

*Merged.*

Correctness. A delete that runs out of space loses blocks for good, and a rename loses the file it was to replace.

core/btree.rs, core/engine/{dirs,files}.rs. Today a delete needs a new tree node for every few dozen blocks of the file. If they run out, REMOVE returns NoSpace, but the name is gone, and what is left of the file has no name: 1,764 blocks of a 24 MB file on a 64 MB image stay in use for good, and check() does not report them. A rename over a large file loses the target and keeps the source name. Wanted: NoSpace means that nothing changed, and on a full disk a delete always gets through after a commit.

Examine first: a range delete in the B-tree. It drops whole inner nodes and copies only the two paths at the boundaries, so a delete of any size needs O(height) new nodes, and also less time (5.11 builds on that). Then the check before the first change that 3.19 gave create, mkdir, link, rmdir and rename also works here. That check counts the worst case from the tree heights, and whatever adds a name also leaves what an rmdir needs; it does not cover the blocks of a replaced file.

Also here, all on a full volume: setxattr empties the file of stored attributes before it writes the new content, and loses them all if that does not fit. A symlink whose target does not fit leaves an empty symlink. Creates use up the reserve that is kept for truncates and deletes. They leave enough for an rmdir, so a disk full of names can be emptied, but a truncate or the delete of a large file can need more. With snapshots a full disk can still get stuck for good: unlink and setattr go down to a single free block, and from 28 snapshots on, deleting one needs more (reproduced with 41 snapshots on an image, and with 61 also on a volume). With fewer, by reading the code: one more snapshot and a chmod take the last block too. So unlink, setattr and creating a snapshot must refuse before they take what a snapshot delete needs, about two nodes per level of the snapshot tree. churnfs-mkfs accepts volumes from 64 KiB, but below 148 KiB they take no data; raise the smallest size. Tests: each operation with 0 to 30 free blocks and with files of 1 to 100,000 extents, on an image and on a volume, without a snapshot, with one, with a few and with 40 or more; check() learns to find inodes without a name.

### 3.32 Image tools refuse what they cannot use (S)

*Merged.*

Correctness. `churnfs-replicate receive` overwrites any file of the right size, and a new image is lost if its first superblock slot is damaged before the first commit.

nfs/bin/*, mkfs, fsck, bench, core/superblock.rs, core/engine/{mod,commit}.rs. A receiver takes changes only for a copy of the same primary, and nothing at all for a file that is no image. mkfs writes the bitmap and its checksums for both slots. An image of another format version is reported as such, and a slot whose bitmap checksums have lost their tag counts as damaged. Every program has `--help` and refuses arguments it does not know before it touches a file. The faults of `churnfs-replicate` that lose data ([scaleout.md](scaleout.md#known-faults)) stay.

### 3.33 Numbers skip ahead at a takeover (S)

*Merged.*

Correctness, at every level. Two files could have the same handle: an owner gives out inode number N, another client sees the file, the owner dies before the commit, and the next owner gives N to another file. `gen` is the number itself, so the old handle leads to the new file. A test in nfs/tests/p95_cluster_crashes.rs showed it, also for the number of a snapshot.

object/manifest.rs, core/engine/{mod,dirs}.rs. How it works: [architecture.md](architecture.md#who-owns-a-volume). 5.2 adds the limit for snapshots, because that is in snapshots.rs. Small steps on purpose: programs of 32 bits fail with a file ID above 2^32, and a snapshot number has 32 bits in the handle.

What is left: nothing is skipped only if the newest manifest is known to have every number. Three things prove that: it names a successor (built), it is a released one (V2.1), or the session of its owner says `stopped` and not `unclean` (since 3.36b; 4.21 can use it). Today `stopped` alone is no proof, since a server says it also after a last commit that failed. The mark of the local log is none either: a volume at `s3` has none. The condition is `Numbers` in the `TakeOver` that `Manifest::take` gets; until V2.1 everybody passes `Skip`.

### 3.34 Local log (1 of 5): the file (M)

*Merged.*

One log per node that confirms changes of all its volumes with few syncs.

New object/local_log/, with its fuzz target. [Sections 3](local-log-design.md#3-one-log-per-node) and 4 of the log design: directory and its syncs, ID (3.36a added the list `past` of IDs that it had before), lock (not inherited by child processes), segments, frames, one writer thread, torn end, damage and old copy with a new ID, recovery past the page cache into an index by volume, notes with the epoch, sync per system, limits. Its interface knows volumes, epochs, `seq` and bytes, not what the bytes mean. The thread gets its work from a queue of volumes with a waiter. `append` copies and returns; a callback says "safe up to `seq`" or "the log cannot do it". Disk and clock are behind a trait, so that tests can lose what was not synced (names of files too), tear a write at any sector, fail any call, and show after a failed sync data that the disk does not have.

A frame carries a version. A log of another version with records in it is an error at the start that says "stop the old build cleanly first". After the freeze (5.19) the old version must be read.

Tests: E of the log design; 2,500 writers need no more syncs per second than 25; the log never writes behind a failed sync.

*What the next items use* (details are at the functions in object/local_log/mod.rs):

| Item | Calls |
|---|---|
| 3.35 | `append(volume, epoch, seq, stored, head, data)` under the lock of the volume. `stored` is the newest `seq` that is in the bucket. A barrier takes a `seq` and is not given to the log: the gap refuses everything behind it until `stored` or `committed` is past it. A record has at most 4 MiB |
| 3.37 | `want` for a waiting client: an answer, or `None` and then `LogNotify::logged` from the thread of the log, which must not block. `SafeTo` says only that the disk has it: mark, lease, barrier and the 10 s are for the caller to check. `sync_running` for the limit of 1 s, `synced` for the beat, `status` for metrics, `close` at a clean stop |
| 3.38 | `held()` says which volumes hold the oldest segment. `read` gives only what recovery has found, and refuses an epoch of which this process has written records (`WrittenHere`). Those have to be read from the segments. Files named `tail-…` are left alone |

### 3.35 Local log (2 of 5): records and replay in the engine (M)

*Merged.*

core/engine/{commit,files,dirs}.rs, new core/engine/record.rs. In engine/mod.rs only `now()` and the fields of `Fs`, because 5.3 changed that file at the same time. After 3.33. [Section 2](local-log-design.md#2-what-is-logged) of the log design. `Fs::change` makes a record under the lock that it holds anyway, and gives it to a hook; without a hook it costs nothing. What happened decides, not the result alone. If the operation succeeded, it makes a record. If it returned an error, but `change_count` or the change counter moved and the `Fs` has not failed, it makes a barrier. Two cases of today: a write that runs out of space keeps the blocks it has overwritten (`end_partial_write`), and a SETATTR of size and owner can truncate and then fail on the quota (`do_setattr`). One change reads the clock once; `do_setattr` and `do_truncate` read it twice today. `Fs::replay(record)` runs the same functions with the time, the change value and the inode number from the record, without checks of quota and space, and returns an error if the next change value differs, or if the first one is not the last one of the record before. `stage_volume` returns `seq` of the state it took. A change without a record is a barrier, and that is the default for a new kind: the match over the kinds must not have a case that catches all and logs nothing.

Settings that change the result of a replay must be in the manifest or in the record: later 5.7 (collision numbers follow from the state and the order, so they are safe). The longest extent (5.10) is no such setting: a replay may put the same blocks in other extents, and no client sees that.

*As built* (core/engine/record.rs; the rules are in section 2 of the design):

| What happens | In the log |
|---|---|
| create, mkdir, symlink, link, unlink, rmdir, rename, write, truncate, setattr that succeed | one record for each call of the engine. A request that makes two calls has two, in their order |
| The same, but nothing changes: an error before the first step, `FsError::Later`, a rename onto itself or another name of the same file, an empty write; a run that `try_change` or `foresee` gives up, because blocks are missing | nothing |
| A write that runs out of space halfway, a SETATTR that cuts the file and then finds the quota full | barrier |
| setxattr, removexattr, a snapshot made, a deletion begun | barrier |
| The work of such a deletion (`snapshot_work`), a stage that writes dead lists, a release of blocks | nothing. It happens again by itself |
| A storage error halfway | nothing: the `Fs` is dead |
| A change beside `run_change` | barrier, found by the next change |
| `set_quota` | nothing: it is in memory only |

A new kind in `Op` does not compile without its run, its bytes and its kind number; the decoder has to be added by hand, and `the_bytes_of_a_record_stay` is the place to begin. Every other change goes through `Fs::change`, which is a barrier.

Tests: random operations with records, then replay onto the state of every earlier commit gives the same tree of files, attributes, inode numbers and change values; the same on a full volume, and with deletes of large files just before; a record with one changed value is refused; both operations that fail halfway, each followed by a change that succeeds.

### 3.36 Local log (3 of 5): mark, restart and takeover **F** (M)

*Merged*, in two parts.

object/{manifest,volume,liveness,node_log}.rs, liveness/left.rs, nfs/cluster.rs. [Section 4](local-log-design.md#4-who-may-replay) of the log design, and the parts of section 5 on loss.

- **3.36a**: the sections `log` and `loss` of the manifest, the words of the session object, the list `past` in the file `id` of the log, and setting and clearing the mark.
- **3.36b**: continuing the session with the lock as proof, the replay at an opening, volumes of the process before that are assigned to another node now, dropping records that nobody can use, and [what an operator does](architecture.md#a-server-without-its-log) if the log is gone.

Two models try every order of the steps. object/liveness/model.rs has the session: it fails if one is continued without the proof, or with only a part of it. object/replay_model.rs has the log, the directories and the marks over several starts, and fails if any one of 27 rules is broken. Both have a larger run, which is a nightly job (`log-models`).

*What the next items use:*

| Item | What | It says |
|---|---|---|
| 4.14 | `acquire_volume` | It replays what the log has. `replayed()` of the volume says how many changes |
| V2.1 | `TakeOver` with `Numbers` and `MarkFate`, `Manifest::take` | How a takeover goes on with the numbers and the mark. Nobody uses `Numbers::Known` yet |
| 4.10 | `loss()`, `end_loss()` | The loss of the newest manifest, `open` from the takeover manifest on. After `end_loss` one commit closes it. For tests without a log there is `debug_set_mark` |

What is left for others:

- A start needs one segment. So a log that is small, and full, stops to confirm after a few crashes without a commit in between. The volumes are then served at `s3`, and the first commits free it.
- An opening with 10 s of work in the log (10,000 files written anywhere among 40,000), nothing in the cache and 20 ms for each request took 3.3 s on a Mac that was busy, and 11.7 s before the replay read 8 blocks at a time. The test `time_of_an_opening` prints it. 3.28b measures it with a real store.
- `seq` and the change values do not show an altered time or name in a record. The checksum of the frame does.
- The list of volumes in the session stays until 4.16.

From 4.11a: a program sees no error when its file went back, only the older content ([L3](#answers-of-411a)). A mkdir without a reply comes again after the restart ([L1](#answers-of-411a)). For the refusal of locks, and a client host that can crash, see 4.10.

### 3.37 Local log (4 of 5): replies from the log, `local` is the default (M)

*Merged.*

From here on a small file costs syncs of the local disk instead of requests to the bucket.

nfs/local_log.rs, server/{commit_loop,waiting}.rs, slot.rs, txg.rs, the binary. How it works is in [architecture.md](architecture.md#replies-from-the-log), the options are in the [README](../README.md#what-fsync-promises), the numbers in [metrics.md](metrics.md#replies-and-the-local-log).

As built, for those who go on here:

- A `Ticket` is settled by the txg or by `logged(seq)` of the same `TxgCoord`. `Fate::Logged` is not `Fate::Durable`: `Unsettled::verdict` skips the question for the owner only for what is in the bucket. `Session::ask_owner` keeps that question for a compound that goes on after a reply of the log.
- `seq` and the ticket are read under the same lock (`Fs::logged_state`, `Fs::quiet_ticket_for_state`). A quiet ticket marks the txg as used and wakes nobody. `TxgCoord::ask` makes it a loud one later. The models are T4.15 to T4.17 in core/tests/t4_loom.rs.
- `LocalReplies` is the only `LogNotify`. It has an entry for a volume only while somebody waits. `use_log` may be called in one place only, `begin_replies` of the binary: whoever calls it promises that the next start replays the log. `LocalReplies::default` is the level `s3`, so a test without more words runs at `s3`.
- The thread of the volume looks at its mark when it looks for work: after a minute without a change, or once the log has given up, it commits without the mark.
- Tests: nfs/tests/p99_log_replies.rs on a disk in memory that can hang, fail or be full (tests/common/log_disk.rs).

Where the log of a server comes from:

- `open_log` of the binary runs before the session. It makes the `LocalReplies` and locks the directory. The directory, or the reason why there is none, goes to `NodeLease::start_with_log`, with the `LocalReplies` as `notify`. At `--durability s3` it takes the directory only if there is a log in it, which is then replayed and not used.
- `begin_replies` gives the `NodeLog` of the session to `use_log`, before the first volume is served. The log can be ready later. Each volume takes it when it is opened (`make_slot`), or else with its next change that a client waits for.
- `NodeLease::stop_clean` closes the log, after it has judged the last records and before the session says `stopped`. So nothing else may close it before.
- `LocalReplies::watch` prints the level, and asks the log once a second whether its disk has failed: the log itself tells only who waits. It is one thread for the process.
- A debug build has a switch for tests of the whole program: no sync of the log ends while the file exists that `CHURNFS_TEST_LOG_HANGS` names.
- Tests with a real directory are in nfs/tests/p70_object_volume_server.rs, and those of a cluster in p99_log_replay.rs.

Accepted: a process that is paused for more than 5 s between the last look at its lease and the write to the socket can confirm a change that the new owner never saw. The other limits are under V2.7, V2.9, 3.38, 4.19 and 4.21.

### 3.38 Local log (5 of 5): many volumes (M)

object/local_log.rs, nfs/local_log.rs, new binary churnfs-log. After 3.36b and 3.37; before a node serves several volumes by default (4.17). One volume that cannot upload must not stop the others or fill the disk: move its records to a file of its own when they hold the oldest segment and the log is half full. The same code keeps records that may not be replayed (7 days, 1 GiB); today `judge_records` in object/liveness/left.rs drops them. Those of a volume that is not in the bucket go into such a file at once: today they hold their segments for 7 days. `churnfs-log` lists the volumes, positions and operations of a log that no process holds; it changes nothing. A fair share of each frame for each volume.

Tests: 1,000 volumes of which one never uploads; a restart while records are being moved; a takeover by another node, return of the old one, and its records are listed and not applied; the size of the log stays within its limit for an hour of simulated time.

*From 3.37*: nothing limits the log to a tenth of the disk, as the [design](local-log-design.md#3-one-log-per-node) says; only `--log-size` counts, also with its default of 8 GiB on a small disk. And one volume whose uploads fail holds its records until the log is full, and then the clients of all volumes wait for the bucket.

*From 3.36*: `judge_all` reads one manifest after the other, a LIST and a GET each. With 100,000 volumes and 30 ms per request that is more than an hour (calculated). Read several at a time.

*From 3.34*: a start keeps 48 bytes for each group that no note covers. A full log of small records (400 bytes for each volume and frame) has about 19 million of them, close to 1 GB (est., from a start with 800 MiB). Measure it with many volumes that cannot upload, and join groups of one volume if it matters.

### 3.39 Fault tests of the two levels (M)

Shows that the log keeps its promise before it is the default for anything that matters.

core, object and nfs tests, nightly.yml, e2e. Merges before 3.28b and 4.19, which is built beside it.

- **3.39a**, the tools *(merged)*: the `Ledger` of 5.17 (nfs/tests/common/nodes.rs) gets a history of states and a parameter for the level; a simulated server (nfs/tests/common/sim.rs) and its clock (object/lab.rs). After 3.35.
- **3.39b**, the tests *(merged)*: nfs/tests/p101_local_faults.rs over the tools, with a log on a simulated disk (nfs/tests/common/logged.rs). After 3.36b and 3.37.

Tests A, B and C of the [log design](local-log-design.md#10-tests-that-would-find-a-wrong-design) over the whole server in one process, with a simulated disk, store and clock. Seeds can be repeated. A short run in the PR checks, a long one each night. Each rule is switched off once, and the test must find it: the mark, the epoch, the barrier, the new ID after damage, the check of the lease, the skip of the numbers, the 10 s. In e2e: `kill -9` and start on the same disk under load, 20 times, nothing lost and no takeover; the same with the disk removed; a pause of 20 s.

As built in 3.39a:

- `Ledger` is for many clients in real time. Each confirmed write begins a state of its block. With `Level::Local { taken: true }` a check accepts an earlier one if everything lost since was confirmed within 10 s before the last confirmation, and if nothing is there that was sent after a lost write was confirmed.
- `Sim` is one client with one request at a time; the clock stands still unless a step moves it. `act` does one step, `run` random ones from a seed. A state is as old as its first confirmation, and a loss counts as reported only if the manifest says something new. `CHURNFS_SIM_SEED=n` repeats one, `CHURNFS_SIM_RUNS=n` does so many. nfs/tests/p100_fault_tools.rs shows each kind of step at `s3`.
- `Lab::switch_off` switches one `Rule` off. Each test of a rule is also in p101.

As built in 3.39b:

- The rules are switched off where the product decides, each with one call of `lab::off`, which is a constant `false` in a real server. `Sim` never has a copy of a rule. The 10 s are switched off with `Limits.unsaved`. They also refuse a reply after an outage that is longer than the lease, so an order that is to show `Lease` switches them off in both runs.
- `ON_DEMAND` is a sync interval for tests: the server commits for a client that waits, and never because a change is old or the volume rests. It still commits while a snapshot is being deleted, and to clear the mark of a log that has given up. Whoever changes the reasons for a commit keeps that, or the places at which a crash comes move.
- `Act::Hold` stops the next manifest, `Act::HoldData` the next upload of a commit, before its manifest is built. Each step ends when the commits that it has caused have ended (`TxgCoord::rests`, for tests only), unless one is held.
- `a_slow_commit` has the orders that random steps reach too rarely: a process that goes on after a slow commit, with changes at each moment of it.
- `LocalLog::rests` says that the writer has done all it can and has told everybody, also after a failure. `Logged` waits for it, and `Gate` lets the syncs of a disk hang (`Act::Hang`, `Act::GoOn`).
- `Sim::ask` gives up on a reply if the server itself says that the log may not answer. What comes later is judged when it comes.
- An opening is refused if the file `id` of a log and the frames with its ID are both damaged, or if an older copy of the log has another ID. Nothing is lost then, and a person decides. `Sim` accepts that only after two damages or after `PutBack`.
- An opening that replays a log waits for the store as long as it takes, also when the session of its process has ended (`PatientDevice` knows neither). That does no harm: a commit of it is refused if another node has the volume meanwhile. A simulated process could not end, so `Line::give_up` then gives it an error that is no outage.
- Test C takes every 31st order of three steps in the PR checks. At night it takes all of them, and a seventh of those of four steps, another one each night. `CHURNFS_SIM_SECS=n` goes on with new seeds for that long.
- In e2e: 20 kills under one ledger, a lost disk, and a pause after which another node has the volume ([e2e/README.md](../e2e/README.md)).

Not in these tests:

- An operation that fails halfway, which ends the process like a crash; a change of the level (V2.9), a rollback (V3.6), and two volumes that share a log (4.19).
- A process that stands still for more than 5 s between the last look at its lease and the sending of a reply can confirm a change that is lost; no test holds a reply there.
- Two requests at once. A reply that waits is looked at again only when something settles, so a log that confirms too early can stay hidden behind the one request.
- A log that fills a segment, or has its full size. Whether a segment is used again too early, or although a beat names it, is tested in object/local_log/tests.rs.
- A process that gets a volume back which it had before: 4.13.
- A start whose volume is not opened at once while its old records are judged. object/tests/replay.rs tests that they stay.
- The write verifier, without which clients would not send lost unsynced writes again: `r2_boot_verifier_changes_on_restart`.

Limits of `Sim`: with a log, a seed repeats the steps and the place of a damage, but not surely the call of the disk at which a crash or an error comes, nor what follows a lost manifest while the log hangs (1 of 500 seeds). Not in it: the controller, grace periods and reclaims, the real waiting for a silent owner, housekeeping, times of files, a clock that is set back, and a kernel client. It has one volume; 4.19 needs more.

### 3.40 Memory of a server that reads back what it stored (S)

*Merged.*

A server with 1.5 GiB was killed for memory, although its segment cache is limited to 512 MiB. Found by 3.28a, when 64 users read back 80,000 files of 4 KiB right after they wrote them.

object/{blocks,segcache,segment}.rs. How it works: [architecture.md](architecture.md#memory-of-segments). Test: nfs/tests/segment_memory.rs, in one process: the cache is replaced twelve times by segments of other sizes, half of the small entries stay in use, and volumes write up to 256 MiB of unsaved data. Each time the process may take the limits plus 30%. Without `/proc` it checks no memory.

What the memory was, by `mallinfo2`, `malloc_info`, `smaps_rollup` and `memory.stat` in that run on bb645ca:

| | Before the read-back | At its end |
|---|---|---|
| Anonymous memory of the process | 697 MB | 1,477 MB |
| Heap in use (512 of it is the cache) | 571 to 579 MB | 557 MB |
| Free memory that glibc keeps | 119 to 127 MB | 946 MB |
| Page cache, kernel | 0, 3 MB | 0, 5 MB |

The commit thread had filled the cache, all from one heap. The read-back took its memory from the heaps of other threads, and the first one kept its 516 MB, all free. Unsaved data had the same fault: five bursts of 128 MiB from changing threads left 612 MB with nothing in use. It also counted twice during an upload.

Before and after:

| | bb645ca | 3.40 |
|---|---|---|
| Peak of the container in `e2e/measure.sh --unpack 64:80000:0 --warm` | 1,558 MB | 726, 716 and 727 MB in three runs, fsck clean |
| segment_memory.rs, limit 256 MiB: at most 333 allowed | 456 MiB after the first replacement, where it fails | 309 to 320 MiB |
| The same with 256 MiB of unsaved data: at most 665 allowed | not reached | 584 to 632 MiB |
| WRITE of 1 MiB through `Fs` | 2.32 to 2.68 ms | 2.46 to 2.51 ms |
| Its commit, for each MiB, into memory | 0.34 to 0.68 ms | 0.29 to 0.42 ms |
| READ of 1 MiB through `Fs` | 4.16 to 4.23 ms | 4.15 to 4.24 ms |
| Cached read at the device: 1 MiB, 4 KiB | 18 to 20 us, 0.63 to 0.81 us | 23 to 25 us, 0.62 to 0.68 us |
| `write_block` alone | 0.2 to 0.3 us | 0.5 to 0.6 us |
| [conn_memory.rs](../crates/churnfs-nfs/tests/conn_memory.rs) (4.20): each of 10,000 connections | 71 and 72 KB | 70 and 71 KB |

The times are the best of several rounds, in four runs in turns on a busy machine with 18 CPUs (Linux, release build).

Not chosen, measured with a cache of 128 MiB whose content changes ten times: a lower mmap threshold still takes 1.95 times the budget for a mix of sizes, and gives each large request a mapping of its own. `malloc_trim` after every 32 MiB takes 1.25 times, but 1.55 if half of the entries of one block stay in use. With the pool it is 1.26 and 1.0. A mapping for each entry can need more maps than Linux allows.

## M4. Client state is right, and a volume is open only while it is used

### 4.1 Correct errors for unknown operations (S)

*Merged.*

One unknown operation fails the whole request today.

nfs/nfs4.rs, server/exec.rs. PS-06. READ of a symlink becomes an error.

From 3.5, both only with a data server: LAYOUTCOMMIT with more blocks than its length covers underflows while it holds the filesystem lock, and LAYOUTGET near 2^64 makes a layout whose end overflows. Check both ranges first.

### 4.2 Stale client IDs after a restart; IDs never reused (S)

*Merged.*

Without it, clients do not reclaim their locks after a crash.

nfs/state.rs. PS-15 with the review fix: a pending record beside the confirmed one until CONFIRM.

### 4.3 pynfs and pjdfstest baselines, image file against bucket (M)

*Merged.*

Size the gaps before the state rewrite.

e2e only. Expected-failure lists with a reason and an owning item. Nightly. Described in [e2e/README.md](../e2e/README.md#conformance-runs).

An item that repairs something removes its lines from the lists. The lines with `open` belong to no item yet, see [Unplanned work](plan.md#unplanned-work).

### 4.4 Open state (1 of 2): records and indexes (M)

*Merged.*

Every OPEN looked at all opens under one lock, and an owner could have one file open only.

nfs/state/{mod,clients,opens,log}.rs, nfs/state_{log,wal}.rs, cluster.rs. How it works is in [v40-state-partitioning.md](v40-state-partitioning.md#41-shard-the-statemanager-itself). Records of opens are found by state ID, by volume and file, and by client; one sequence number for each owner. `has_opens(volume)` and `opens_of(volume)` are for 4.10, 4.14 and V2.3. The state log, `--state-wal` and the state a move hands over have version 2. Nightly: a million opens in 250,000 volumes.

### 4.5 Open state (2 of 2): order of checks and sequence step (M)

*Merged.*

A refused OPEN could change the file, and the numbers of an open owner were hardly checked.

nfs/state/{steps,opens,clients,log}.rs, server/{ops_open,ops_names,exec,waiting}.rs. How it works: [v40-state-partitioning.md](v40-state-partitioning.md#41-shard-the-statemanager-itself). The records of the state have version 3. CREATE, OPEN with create, LINK and RENAME refuse the name `.snapshots` in every live directory, and `.branches` in the root of a volume, with EXIST.

### 4.6 Lock state (1 of 2): range table (M)

*Merged.*

An owner could have one range only, and LOCK looked at the locks of all clients.

nfs/state/{locks,table,clients,log}.rs. PS-11. How it works: [v40-state-partitioning.md](v40-state-partitioning.md#41-shard-the-statemanager-itself). The records of the state had version 4 then (5 since 4.7). A replay does the same with a range as the operation. `locks_of(volume)` is for 4.10, 4.14 and V2.3.

### 4.7 Lock state (2 of 2): operations and reclaim (M)

*Merged.*

An owner that has a lock already could not name it in a LOCK or in a reclaim.

nfs/state/{locks,clients,steps,opens}.rs, server/{exec,ops_open}.rs. How it works, with the limits: [v40-state-partitioning.md](v40-state-partitioning.md#41-shard-the-statemanager-itself). Lock owners are owners like open owners (`Kind`), with the rules of state/steps.rs. The records have the same fields as in 4.6, and version 5, since three of them mean something else: a Lock of length 0 is a lock without a range (only in an export), an Unlock never ends a lock, and a Close ends the locks that name its open. That an idle lock was dropped is not logged: whoever applies the records has the same limit.

Known limits: a CLOSE that comes again after a move or a restart gets `EXPIRED`; LOCKU looks at no filehandle (LKU5 of pynfs); in NFSv4.1 a state ID with the number 0, which means the current one, is not understood. A client at the limit of ranges gets `RESOURCE` and its program an I/O error, and the server shows that nowhere, so an operator cannot find the cause: 4.21 adds a counter.

From 4.23: with the Linux client fcntl locks do not work at all. The reply to OPEN has no flags (`encode_open_response` in server/ops_open.rs), and without `OPEN4_RESULT_LOCKTYPE_POSIX` (4) Linux answers ENOLCK itself and sends no LOCK. With that flag locks worked in a trial, and outlived a drain and a move. 4.11b tests it.

### 4.8 LOCKT and RELEASE_LOCKOWNER (S)

*Merged.*

SQLite uses F_GETLK, and lock owners pile up otherwise.

nfs/nfs4.rs, state/{locks,clients,log}.rs, server/{exec,conn,ops_open}.rs, ns_exec.rs. How it works: [v40-state-partitioning.md](v40-state-partitioning.md#41-shard-the-statemanager-itself). The records have version 7, with one for a release: without it, whoever follows or replays the log kept these locks as idle ones, which pushed older ones out of its 1,024 places that the server still had.

An operation that depends on opens or locks belongs into `uses_locks` (server/exec.rs), also if it only reads them. Else its answer is sent after the volume has gone to another node, if an earlier change of the request is stored.

Known limits:

- After a move, a LOCK that names an open made with the client ID of this server, and an owner whose lock came under the old ID, is refused by that own lock. LOCKT says OK there. No client is known that does this.
- A release between the export of a move and its end is not known to the next owner, which keeps that lock without a range until the file is closed.
- A server drops its oldest idle lock a moment after the LOCKU that made one too many. If a CLOSE of the same client comes between the two, which are a sync apart with `--state-wal`, the server keeps a lock that whoever follows the log has dropped. So it was since 4.7; a release does not have this.
- A release takes the lock of all client names for a moment, which LOCK, LOCKU and I/O do not. If that ever shows, a lease can list its client IDs instead.
- Who knows a client ID and the name of an owner can release it if it has no range, as anybody can send RENEW or OPEN with a client ID. Client keys are the remedy.

### 4.9 Reads and writes renew the lease (M)

*Merged.*

A client that only streams could lose its locks.

nfs/nfs4.rs, state/clients.rs, server/{exec,waiting}.rs. PS-13. How it works: [v40-state-partitioning.md](v40-state-partitioning.md#46-lease-renewals). `Session::keep_client` is the one place that decides which client a request keeps, and `InUse` keeps it. What READ, WRITE and SETATTR do not check is in 6.4. After a move the two IDs of a host share a lease (4.10).

### 4.10 Grace period, write verifier and moved state per volume (M)

*Merged.*

One takeover blocked opens on the other volumes of the node, and a move inside a grace period lost locks.

nfs/state/{grace,mod,opens,locks,clients,log,table}.rs, nfs/{cluster,slot,layouts}.rs, server/{exec,waiting,ops_open}.rs. What clients see: [architecture.md](architecture.md#when-a-volume-changes-its-owner). What a move stores: [storage-layout.md](storage-layout.md#keys-of-a-volume).

- **Grace periods** are in one table (state/grace.rs) with an entry only for a volume that is in its period. Each ends once, by the removal of its entry, and then runs a hook: `end_loss` after a takeover that may have lost changes. Who asks for a volume ends a period that is due, and `end_grace_periods` ends the others; it is called in each round of the cluster agent and by the watchdog of a single server.
- **OPEN and LOCK look twice**: early, and again under the lock of the part of the table that has the file. Before, a late reclaim could come after the new lock of another client.
- **A move** waits until no open is being taken back (`VolumeSlot::wait_settled`), because such an open would have no client at the next owner. Any code that decides what becomes of a reply that waits has to do so through `Ticket::decided`. A move that is given up marks the volume as changed, so the next try has a generation, and so a key, of its own.
- **Two IDs, one lease**: by the verifier of the client, never by its name alone, and only for records that came by a move, not for those of a log.
- The state names a file by volume, snapshot and inode. Its records have version 6 (7 since 4.8).

Known limits: if the last step of an owner was a CLOSE, the next owner does not know it, and a repetition gets `EXPIRED`. A CREATE that comes again after a move can get EXIST ([L1](#answers-of-411a), V3.7). The state that a move stored before it was given up stays in the bucket only if its deletion fails. Of the generations of IDs that came with a volume, the newest 16 are known.

Two records share a lease from the moment the second one is known: `apply` does it for a record that came by a move, `confirm` for a client that registers later. Set no lease in another way than by `renew` or `Lease::new`, and never replace that of a known record: requests that run count on it.

From 4.23: the OK to a RENEW in a question for a new place, and `LEASE_MOVED`, make Linux take its lease for renewed. So it may hear only 60 s later that this node has started again, and must still find the grace period open (90 s by default).

Also seen there, before and after 4.23: after a move, and once the client has closed all its files, its next OPEN gets BAD_SEQID. Linux logs "returned a bad sequence-id error", takes a new open owner and goes on; no program notices. Probably the number of an owner whose last step was a CLOSE is lost, as noted above from 4.4.

### 4.11 Kernel-client tests: locks, referrals, mkdir (M)

The project's own client shares the server's assumptions.

- **4.11a**, the questions to the Linux client, asked with a fake server. *Merged.* The workflow asks each night; `DIFFERENT` or `NEW` in its output belongs here and into the checks.
- **4.11b**: the tests of locks, of a stream and of a refused reclaim. After 3.37, 4.8, 4.9 and 4.10. Also whether Linux follows a referral for a filehandle whose path it never walked, which V5.1 answers with the path `/<uuid>`.

e2e/client. Two files, two ranges, F_GETLK, SQLite from two clients, a stream longer than the lease.

Not asked yet, for 4.11b. From 4.5: which number do Linux and macOS send after each error of OPEN, CLOSE, OPEN_DOWNGRADE and LOCK, and after a reply that ends before the operation? The server accepts both possible ones, so a test should only find that no owner gets BAD_SEQID, also after DELAY, GRACE and a lost connection. From memory, not tried: Linux counts every error but those in the list of RFC 7530 §9.1.7, and starts a new owner after BAD_SEQID for an OPEN, but gives up on a CLOSE; macOS also does not count OLD_STATEID. And which modes does macOS name in OPEN_DOWNGRADE? Modes that were never opened together get INVAL now (§16.19).

#### Answers of 4.11a

`e2e/client-questions.sh` asks them again, `--only R1` one of them ([how](../e2e/README.md#questions-to-the-linux-client)). These are from Linux 6.8.0-117 on arm64 (Ubuntu 24.04), on soft 4.0 mounts with `timeo=30,retrans=2` unless another kind is named, with coreutils 9.7, rsync 3.5.0, ktls-utils 1.0.0 and nfs-common 2.8.3. Other kernels may differ. The server is a small fake one, so they say what the client does, not what churnfs does. F9, the second volume of R7, the other mounts of R6 and the crash of L2 were seen by hand in a review, in another VM, with the same fake server; the script has the first two as checks since then. On 2027-01-02 the workflow asked Linux 7.0.0-1020-azure and 7.0.0-1018-aws on x86_64, all but `--long` ([run](https://github.com/heikofkoehler/churnfs/actions/runs/53253901116)): R6 is worse there, a first entry takes two requests less (F8), and all else is the same. The crash of L2 was not looked for on 7.0, and two tries of T3 without a hang say nothing.

*Forks by mkdir:*

- **F1** CREATE may answer with a handle in the volume of the parent and the fsid of the fork, if `mounted_on_fileid` is there. mkdir opens nothing. The first `ls x/` or `cd x` looks the name up, gets MOVED, asks for the location, connects and mounts. This holds right after mkdir; for later see F9.
- **F2** A location with the root `/` and a path that has nothing to do with that of the client works, from a mounted volume and in a `mount` command with the whole path.
- **F3** With attributes that are fresh, or a server that does what F9 says, these do not open a fork `x`: `stat`, `ls -ld x`, `test -d`, a repeated `mkdir -p x`, `ls` and `ls -l` of the directory above it. These do: `ls x`, `du`, `find`, `tar`, `cp -a`, and also `install -d x` and `mkdir -m 700 x`. On `.branches`, `ls -lR`, `find`, `du -s`, `cp -a` and `rsync -a` each open **every** fork; `find -xdev` and `du -x` do too.
- **F4** `rsync -a` of a fork that was never opened fails once with "Too many levels of symbolic links". The second try works.
- **F5** Another host adds a name beside a fork that is entered here. At the next use of the fork by its path, where `stat` is enough, the client drops the directory and unmounts the fork. Relative paths, open files and a bind mount go on. The next access by path mounts it again, but `pwd` in a program that stayed inside fails until it does `cd` to the path. It happened once per fork made and entered through that mount: two more names changed nothing. `atomic` = 0 in the answer does not prevent it.
- **F6** `rmdir` of an entered fork on the same host is EBUSY, and the server is not asked. After an unmount, or if it was never entered, REMOVE is sent.
- **F7** A program in a container opens a fork too: without capabilities, in a user namespace, in a network namespace without an interface. The mount shows up outside only with shared propagation. An opened fork can be given on with a bind mount, and a bind mount of one that was never opened opens it.
- **F8** A first entry takes 3 requests at the node of the parent, and 27 at a new node for the fork, or 21 if the host is connected to it.
- **F9** **The handle that CREATE returned must go on answering GETATTR with attributes, never MOVED.** The host that made the fork keeps this handle, and once the attributes are old (30 s by default) it asks for them with PUTFH and GETATTR: before `stat`, `ls x`, and for each fork in `ls -l` of the directory above. If that gets MOVED, the program gets EIO, `ls -l` prints question marks, and the client begins to move the mount of the **parent** ("migration recovery failed" in its log). It was the same 30 s later. Only `cat x/hello` worked, since it looks the name up. If the handle gives the attributes of F1, `stat`, `ls`, `ls -l` and `cat` work after 40 and 70 s, and the fork is mounted. Forks that another host made have no such handle and are not affected. If the handle is STALE, `stat` and `ls` work all the same: the client looks the name up again. `chmod x` of a fork that is not open sends SETATTR with this handle to the node of the parent; with MOVED as the answer it was EIO. So V4.7 needs an answer for it. Both were asked on 7.0 only.

*Referrals and moves:*

- **R1** From a mounted volume two referrals in a row work, and the third is "Too many levels of symbolic links". In a `mount` command with the whole path only **one** works. That counts for each step of a path: forks inside forks, four deep, work both ways.
- **R2** The client follows a referral for a volume that it has mounted, with and without open files. It asks for the location, and goes on at the target with the same handles. If the target answers EXPIRED for its opens, it opens the files again by name. `/proc/mounts` keeps the old name of the server. DELAY only delays it.
- **R3** Each **mounted** volume that moves gets a connection of its own to the target, until it is unmounted: four volumes, five connections. Volumes that are entered by a referral share one.
- **R4** A connection closes at once when the last mount of its node goes. The kernel unmounts a fork that nobody uses: seen after 1,045 s, with the usual `nfs_mountpoint_timeout` of 500 s. That is one run of the prototype; `--long` has not completed yet.
- **R5** If the target does not answer, a soft mount gives EIO after about 10 s. Once it answers, the same open file works.
- **R6** **Two volumes that change places can hang the host.** Volume 1 moves from A to B, volume 2 from B to A, and both are used at the same moment: both programs hang, also on a soft mount, with and without open files, until `umount -f`. Half a second apart both work. While it lasts, a new `mount` of one of these nodes on this host hangs too, and it did not end by itself within 200 s. The threads of the client for A and B seem to wait for each other (a reading of their stacks). A circle over three nodes, from A to B, B to C and C to A, hangs all three programs (7.0). **On 7.0 `umount -f` frees nobody**: a minute later a program still hung in both cases, and in one run its container had not ended after 20 minutes. Take it that such a host must be restarted.
- **R7** After a move the client registers at the target under a name that contains the address of the target, so it differs from its name at the source. The target gets RENEW only for the new client ID, never for the old one. The source goes on getting it for the old one as long as the host has another volume there, which is the usual case with home nodes; after its last volume it gets none.

*Repeated calls, locks and lost files:*

- **L1** A CREATE that got DELAY comes again with a **new** number, after 0.1, 0.2 and 0.4 s. One that got no reply comes again on the new connection with the **same** number.
- **L2** The reclaim of a lock is refused with NO_GRACE: reads and writes of the holder give EIO, and it can close the file and lock it again. But the client then opens that file by name, gets GRACE and repeats that, and **all other files of the host on that server wait** until the grace period ends. With RECLAIM_BAD or RECLAIM_CONFLICT the holder gets the same, and nobody else waits. RFC 7530 allows both for LOCK. And during that repetition a `umount -f` **can crash the host** if it has unsaved data: an Oops in `iput_final` (6.8), in 8 of 9 tries. Without unsaved data it did not, in 3.
- **L3** An open file that is gone is ESTALE, and ENOENT by name. A shorter one shows its shorter size and content, without an error.
- **L4** A volume moves to a node that does not know a lock. EXPIRED or BAD_STATEID: EIO for the locked file, and others go on. STALE_STATEID while RENEW succeeds: the client repeats the request without a pause, and did not stop within 80 s.

*TLS* (`xprtsec=mtls`):

- **T1** A 4.0 mount works. A referral keeps TLS and shows the same certificate. The client names no protocol (ALPN). A mount without TLS stays so over a referral.
- **T2** `mount` without tlshd says "No such process". A referral to a node whose certificate has an unknown CA or another address, or that has no TLS, is "Permission denied". Where the server ends the handshake, the error depends on the moment: EACCES, ECONNRESET, EIO, EINVAL or ETIMEDOUT, after 1 to 10 tries.
- **T3** A mounted host that gets ACCESS as an answer sees "Permission denied", on a hard mount too, and the same open file works as soon as it is allowed again. The write that failed is lost. A mounted host that is refused **in the handshake** gets "Permission denied" as a rule, and goes on once it is accepted. But in 6 of 46 tries **it hung**, on soft and hard mounts: the client does not connect again, a kernel thread stays busy, and a server that accepts it again does not help. Killing the program does not end it. `umount -f` does, sometimes only when repeated.

#### What 4.11a changes

Proposals for the items named. No decision of the owner changes.

1. **4.16, 4.17, V4.7** (R1): a node to which a client was referred must serve the volume or hold the request back. It may not refer it on, or `mount` with a whole path fails. What is left is a volume that moves between the referral and the mount; the command then works when repeated.
2. **4.16, 4.20, 4.22, 6.5** (R3): a host has one connection per node, **and one for each volume that moved while it was mounted**. So move a mounted volume only for a drain, for a failure, and in small numbers for 4.22. **Two [targets](plan.md#cluster) do not hold for mounted volumes**, the drain of 100,000 and the 500 connections per node. In a cluster of four, 100,000 mounted volumes of a drained node become about 33,000 connections on each of the others, above the limit of 20,000 that 4.20 sets; each step of a rolling restart adds more, and they stay until the unmount. All 250,000 would be 16 GB in the cluster. Smallest change: a node accepts volumes that were mounted elsewhere only up to half of its limit for connections, and a drain stops there and says how many are left. Once 6.5 is there, a drain hands over the address of the node with its volumes, so that no client needs a referral. A closed volume counts too if a host has it mounted: its next use is such a move.
3. **4.16, 4.22, 6.5** (R6): the moves that a host has not followed yet may not form a circle, over any number of nodes. Between two nodes that means one direction only. Three nodes hang as two do, and on 7.0 nothing that was tried ends it. A pause is not enough, because a volume may be used for the first time hours later. Where a node cannot know it, the volume stays. After a crash this cannot be kept, so a risk remains. 4.22 needs a decision on this before it is built.
4. **3.36, 4.10** (L2): refuse the reclaim of a lock with RECLAIM_BAD, not NO_GRACE: other files of the host go on, and it does not get into the state in which a forced unmount can crash it. Decision 23 stays.
5. **4.10, 6.4, 6.5** (L4): never answer STALE_STATEID to a client whose client ID this node knows, but EXPIRED. `StateTable::missing_state` says STALE today for the state of any start that is neither its own nor came by a move.
6. **4.9, 4.10, 6.5** (R7): state that came by a move must live on by the use of the volume or by the new client ID, and the source must drop it at the move, since the old client ID may be renewed there for ever. How the node finds that two names are one client is for 4.10.
7. **V4.7, V4.13** (F3, F5): recursive tools on `.branches` make every fork real, which the limits of a tree must carry. Agents keep a bind mount or a relative path.
8. **3.36, V3.7, V4.13** (L1): after a crash a mkdir comes again with its old number. A new process that does not know the reply answers "File exists", so the repeated call must be recognised by what is stored.
9. **K1, K7** (T3): refuse a host with ACCESS, never in the handshake, as [planned](access-design.md#2-hosts-and-keys). A signature that is wrong must end the handshake all the same; that is no host of ours.
10. **V4.5, V4.7, V4.13** (F9): the handle from CREATE answers GETATTR with attributes, for as long as the entry exists. It names the parent, the key and the uuid of the entry, so that every owner of the parent can answer it from the tree, after a restart or a move too. [How](volume-scale-design.md#checkpoints-and-forks-through-the-mount).

### 4.12 Volume slots (1 of 2): one slot type for all modes. Runs in wave 2 (M)

*Merged.*

About 20 later items would otherwise be written against one global filesystem, gate and verifier, and then reworked.

server/{mod,exec,commit_loop}.rs, new nfs/slot.rs, cluster.rs, state.rs (key type only). Directly after 3.1, no behaviour change. Slot: uuid, Fs, gate, verifier, ObjectVolume. Session keeps the slot of its current and saved filehandle; Session::fs() uses it. FileKey is volume uuid plus inode. All modes have exactly one slot for now. No handler locks two slots.

### 4.13 Volume slots (2 of 2): serve several (M)

*Merged.*

The namespace layer picks the slot at PUTFH and at a junction.

nfs/{slot,cluster,ns_exec}.rs, server/{mod,exec,commit_loop}.rs, object/{namespace,liveness}.rs, binary. How it works is in [architecture.md](architecture.md#several-volumes-on-a-node). Behind `--max-volumes`, 1 by default and 1,000 at most, because each beat lists all volumes (about 37 KB then, est.). Tests: `cluster/many.rs`, and steps with several volumes for each node in `p71`, `p95`, `p99_log_replay`, `scale_cluster` and `p70`. What a round costs at rest has not changed: 5 requests, and the number of nodes more for the controller.

Decided here:

- No request looks at all volumes. How much a volume has unsaved is asked at its junction (`Session::hold_back`, `ns_root_op`).
- Takeovers run in threads that end with them, 256 at most, so a node at rest has none. They are not in the queue of 4.19, since a takeover can wait 15 s for its owner.
- A fenced volume enters itself in a list of the lease (`NodeLease::take_lost`), so that no round looks at all of them.
- A node that comes back after a crash gives a volume away only after three rounds, unless a move is marked. Until then the controller sees that the volume is there, and corrects itself.
- `--state-wal` is refused for a volume in a bucket.

What is left is under 4.14, 4.15, 4.16, 4.21 and 6.7.

A wait for the store makes the grace periods of all volumes longer, since it says nothing of the volume. A closed gate does so only for its own (`StateManager::keep_out`).

### 4.14 Losing or moving one volume does not end the process (M)

One bad volume must not take the others down.

nfs/{cluster,slot}.rs, binary. Close the gate, drop Fs, state, threads and cache, update the heartbeat. A half-applied change reopens the volume under a new epoch and verifier. Exit the process if the teardown exceeds its time limit.

From 4.5: an owner can have opens in several volumes, and its last step may be in the one that goes. Whoever drops the opens of a volume has to set `Owner::loose`, so that the owner can go on with any number ahead.

Density (decision 17): an exit now takes away up to 250,000 volumes, so it is the last resort, and the reason goes into the log and a metric. `StoreHealth` is one per process: a single volume that waits for the store keeps the leases of all clients alive. Keep those of clients that have an open or a lock in the volume, or a request that waits for it (their RENEW may wait behind that request).

From 4.13: until this item a move, a fenced volume and a half-applied change stop all volumes of the node. In the first two cases the binary stops cleanly (`stops` in `run_cluster`), so nothing is lost. But the session then says `stopped`, and the controller gives the others to any nodes with room in its next round, mostly before this node is back. So they scatter, each with a grace period and the danger for busy clients, and nothing brings them back. `ClusterAgent::has_lost` already takes one volume out and leaves the others; it only has to go on then.

Also from 4.13, from the code only: a server without `--cluster` still ends with `NodeLease::stop` after a handoff. If its log has changes of another volume, which a server with the same node ID had before a crash, the next owner of that one takes them for lost. Let it end as `run_cluster` does, with `last_beat`.

From 4.23: a node exits after it handed its volume over, and a client's question for the new place can be lost with it. The client had sent it on an open connection, got no answer and no end of the connection, and asked again after 60 s (`timeo`). A read waited 57 s then, without an error (once in six runs of a move by hand, Linux 6.8). It goes when a node stays up after a move; a stop or a crash keeps it.

From 4.10: once the process goes on after a move, node A can hand a volume to B, B crashes, and A takes it back. Every state ID that A itself has issued for the volume then gets `EXPIRED` in the grace period, also on a new connection, and RENEW is answered with OK while the lease at A lives. So nobody reclaims, and all locks of the volume are lost although nobody else can have them. That is safe, but with two or three nodes it is the usual way back. A possible repair: while a volume is in a grace period that began with a crash, answer `STALE_STATEID` for state IDs of its earlier time here (`missing_state`), unless the client is known on this connection.

Also from 4.10: a record of a client that came by a move stays when the volume leaves again, as long as the host renews its own ID: about 900 bytes, and it counts for `--max-clients`. `drop_volume` can remove one that holds nothing any more, if it came by a move (`confirm: None`) and no request of it runs.

*Local log*: a half-applied change reopens the volume from the newest manifest and this node's own log, by the rule of 3.36. Records of this run have to be read for that, which `LocalLog::read` refuses today (`WrittenHere`). The half-applied change has no record, since a record is made only at its end, so nothing confirmed is lost. Everything confirmed before it must be on the disk first: write the buffer of the volume, then drop the `Fs`. If the replay differs (rule 6), this volume stays closed and the others go on.

From 3.36: a takeover can succeed and the volume cannot be served all the same (`ClusterAgent::acquire` after `acquire_volume_unless`: another volume still has the slot). `add_volume` has taken it off `NodeLease::left` by then. Its manifest names this living session, and no beat names the volume. If it is then assigned to another node, that one waits until this process ends. So whoever drops an open volume without a handoff has to put it on that list again (`NodeLease::leaves`), once its `Fs` and its threads are gone.

From 4.10: `forget_state` in cluster.rs drops the state of a volume when its gate is closed. A request that holds the slot can still add an open after that, and with a process that goes on it would stay. Call `StateManager::drop_volume` again when the last holder of the slot is gone. It sets `loose` and may be repeated. A volume that is opened again needs a new slot, since the slot has the write verifier.

From 3.39b: in `Sim` (nfs/tests/common/sim.rs) a process never gets a volume back which it had before: `Sim::ready` ends it first. Once a process goes on after a move, that is an ordinary move there and back, with the log of the process still there. Let it live then, and test it.

### 4.15 Process-wide budgets for cache, dirty data, uploads and background work (M)

Each volume may take about 670 MiB today. With 250,000 open volumes the busy 1% decide how much memory a node needs, not the idle ones.

core/store.rs, object/{segment,segcache,volume}.rs. After 4.19, which has the one scheduler. One budget for tree nodes and table pages of all volumes (today 10,000 nodes in each of four arenas per volume), one limit for unsaved bytes (today 256 MiB per volume) with a smaller one per volume, so that one writer cannot stop the others, and one upload pool with a fair share per volume (today 16 threads each). The segment cache has one lock for the whole process; split it.

Done when: 2,500 volumes that write and read at the same time stay within the budget, 1,000 and 2,500 need the same memory, and a small write to one volume is not slower than twice its time alone while another fills the budget. Counting memory must be exact enough for that: compare the count with what the allocator says.

The budget is 8 GiB by default. Tests set it lower: 4 GiB on RustFS in Colima, 2 GiB on the GitHub runner.

From 4.20: the memory of large requests and of large replies has two budgets of a fixed size, 256 MiB each and 32 MiB for one address (server/budget.rs). Take their sizes from the budget of the process, but keep them apart: with one for both, a request can wait for its own reply.

*Local log*: the limit for unsaved bytes also bounds the log, so keep it below `--log-size` with room for frames. The buffers of records count towards the same budget, and a block that is in the cache and in a buffer counts twice. A volume that reaches its share waits for its upload, not for the log. Uploads go first to the volumes with the oldest unsaved change, since that is what a failover loses.

From 5.5: the compaction of a node runs in two threads (`THREADS` in object/volume/compact.rs), whatever the store and the load are. The budget for background work replaces this number. 250 commits per second make 250 small objects per second, also since 5.6. [Measured](garbage-collection.md#compaction), two passes manage 770 commits of one block with 20 ms per request and 390 with 50 ms, 630 and 320 of 16 blocks (fsyncs of 64 KiB), and only 200 and 150 of 100 blocks. So two are hardly enough on a slow store, and too few for larger commits. Each pass needs 16 MiB, so the number follows from the delay and the memory: keep `churnfs_compactions_waiting` near 0. Or let a pass read more objects at a time than now.

From 3.36: a replay holds up to 8 MB of records, and the blocks that `read_for_replay` fetches for them, up to 128 MiB for one batch. Nothing limits that over all openings. With 256 at once, which 4.13 allows, it can be several GB after a crash, so it counts towards the budget, and an opening waits for its share before it replays.

From 3.40: [cached and unsaved segments](architecture.md#memory-of-segments) take what is in use and at most 16 MiB more (`blocks::memory`). What is left to count or to limit:
- Downloads: up to 8 for each request, each with its object and its blocks. Uploads: two copies of each object, 16 at a time for each volume.
- Table pages that left the cache: up to 16 MiB until the heaps are tidied. The time of `malloc_trim` grows with the heaps of all volumes: 6 to 12 ms with 0.1 GB, 37 to 93 ms with 1 GB, 60 to 400 ms with 4 GB, which is the target for 250,000 volumes at rest. Other threads waited up to about 30 ms for a `malloc` meanwhile, 14 ms without it. (A C program with heaps full of small pieces, glibc 2.36, 18 CPUs, so only the order of magnitude counts.) A READ that loads a page waits for it, or the commit thread after the manifest is stored. That breaks the [target](plan.md#density) that no step takes longer with more volumes. So first take it out of requests and commits, or make it rarer as the heaps grow.
- Tree nodes are in the heaps and have the fault that segments had, when many volumes close or other threads use them. Count what is freed, and tidy the heaps as `Gone` in segcache.rs does, but only after the change above.
- The heaps of `limit_heaps`, at most 32: the 10 MB for each CPU were measured with image files. With many uploads and downloads of segments they kept 12 to 20 MiB for each: 218 to 369 MiB with 18 CPUs, with the store in the same process. Each of them puts buffers of 2 MiB into the heap of its thread, and a small piece that stays above keeps the heap from shrinking. Measure it on a real server, or tidy the heaps after such bursts too. With a small budget on a large machine they alone are more than 30% of it.
- An entry of the cache takes about 250 bytes besides its data (estimated), and `ENTRY_COST` counts 128. With segments of one block that is 3%.
- The pool has one lock, taken once for each block that is written and once for each segment that is read from the store or freed. Split it together with that of the cache if it shows.
- On a system with pages of more than 4 KiB, free blocks go back only in whole pages, so more can stay than the 16 MiB.

From 5.6: a volume with uncommitted changes can have two open segments, one for tree nodes and one for file data, so two buffers instead of one. Each takes what was written, at most 2 MiB, and `buffered_bytes` counts that.

### 4.16 Placement by request, home nodes, limits, drain (L)

Is V2.4. A dead node's volumes spread over the survivors, and the controller has no work per volume.

object/namespace.rs, nfs/{cluster,ns_exec}.rs, server/admin.rs. After V2.2, V3.4, 4.11a (what the Linux client does with referrals) and 4.15, whose limit for unsaved bytes says when a node is full. A client is referred only to a node that already has the volume. The exception is a fork that was never used: the client goes to a home node, which opens it (V4.7). The node that is asked at a junction for a free volume chooses one of the home nodes of the client's host (below). If that is another node, it tells that node to open the volume (with the call of V3.4), answers DELAY, and refers the client once the manifest names the new owner. The node that is told does not look at its own table: it opens the volume, or says that it is full or draining, and then the next one is asked. So nodes that see different versions of `cluster/members` cannot send a client in circles; they only choose differently for a few seconds. In a `mount` command Linux follows a single referral ([R1](#answers-of-411a)), so the node named in one may not refer the client on.

A request with a filehandle of a free volume is different: it comes from a client that has the volume mounted here. This node opens it, home node or not, unless it is full or draining. Then it lets a home node open it and refers the client there, as at a junction. Linux follows such a referral ([R2](#answers-of-411a)), with a connection of its own for each volume ([R3](#answers-of-411a)). But the moves that a host has not followed yet must not form a circle, since that can hang it ([R6](#answers-of-411a)). How many such volumes a node accepts, and what a drain does then, is [proposal 2](#what-411a-changes).

--max-volumes now counts open volumes. The conditional create of the takeover manifest decides between two nodes. The map from volume to node in the control log goes; only drains, moves and volumes tied to certain nodes are stored. Heartbeats stop listing volumes. The controller finds beats with one LIST per 1,000 nodes, by ETag, and reads address and load of each session every 30 s. No automatic rebalancing. The default stays 1 until 4.17 passes, then 10,000. It is never above what ran on RustFS: 50,000 after 5.22 and 250,000 after V6.2 (decision 17); the simulator alone does not raise it. It is less if the memory limit of the process is too small. All nodes must run the new version first. This changes stored objects of the cluster (session, control log), so it must merge before 5.19.

Home nodes (decision 18): a host that uses thousands of volumes must not end up with a connection to every node. Each node ranks the nodes of `cluster/members` for a host by a hash of the host and the node ID (rendezvous hashing), and the first three (an option) are its home nodes. So all nodes get the same answer, nothing is stored per host, and a new or lost node changes the set of few hosts. The host is the source address of its connection, or the group that an address range belongs to: for hosts that share many volumes, and for hosts behind one NAT address. Groups are lines in the control log (`cluster/ctl`), written by an admin command; a node that does not know such a line must keep it. The exception is a line that begins with `!`: a node that does not know it serves nothing and says why, so that later rules cannot be passed by on an old node (K3). Today `Control::decode` refuses every line that it does not know. Of the home nodes, those with at most 10% plus 100 open volumes more than the emptiest one are candidates, by the numbers in `cluster/members`, and a hash of the volume's uuid picks one of them. So a burst does not all go to one node while the table is up to 30 s old. Draining nodes are left out. A node is full at --max-volumes, or when unsaved data has been above 80% of its limit for a minute; a full cache does not count, since a cache is always full in the end. The node publishes this in its session. Only when all three are full does the next one in the ranking follow. Never refer to the least loaded node of the whole cluster: that spreads the volumes of each host over all nodes.

A volume with a live owner stays where it is, and the client is referred there, also if that is not a home node. 4.22 brings such volumes back.

A node that comes back after a crash finds the volumes that it had in `vols=`, and gives those away that are assigned to others (`NodeLease::left`, thread `hand-off` in nfs/cluster.rs). Without that list the node that wants a volume has to ask the owner named in the manifest. Each takeover also writes its volume there before the manifest (`intend`): one beat more, shared by all that wait.

Density (decision 17): `vols=` in the session object is 8 MB with 250,000 volumes. It is sent every 2 s, in a PUT that may take 2 s, and after a clean stop every taker reads it again for each volume. So no node may hold more than about 1,000 volumes before this item. A taker reads the session of a dead node once, and remembers that it has ended, which is final. The controller reads no list of volumes either (`namespace.rs`). A node remembers where 10,000 volumes of other nodes are (`ns_exec.rs`); with a million volumes in use that is too few: give it a limit in bytes.

From 4.13: the limit has to be the same on all nodes, since the controller places by its own (`Controller::set_max_volumes`). If one has a smaller limit, the volumes beyond it are served by nobody, and the node says so once per decision. That is also so while the limit is raised with a rolling restart, until the last node has the new one; with the limits in the sessions it ends. The controller looks at 1,024 manifests in a round (`LOOKS` in object/namespace.rs) in the order of the names, and does not know for which volume a client waits. Nobody serves what has no place. The queue for takeovers (`Takeovers` in nfs/cluster.rs) is filled from the decision; with this item a request fills it.

From 4.23: the lines `m <volume>` of the control log go with the map: a volume with a live owner stays there by itself. So does one whose node comes back with its log, if that has room and nobody moves the volume (`Giving` in nfs/cluster.rs): it waits three rounds for the controller to see that, and a controller that needs longer causes a move all the same, which can crash the kernel of a busy client. Without the map there is nothing to wait for. For each mounted volume that leaves a node, each connection that uses it causes two look-ups there, whatever the number of requests on it, and connections that ask at the same time share them. A look-up is a LIST and two GETs. At most 32 run at once (`MAX_LOOKUPS` in ns_exec.rs), about 500 a second at 20 ms per request, and clients beyond that wait. Raise it if a drain of many volumes needs it. A node that was killed is named as the owner until its session is broken; see 6.5.

Also from 4.23: every move of a mounted volume can crash the kernel of a busy Linux client ([what is known](architecture.md#what-a-move-can-do-to-a-linux-client)). So do not move a volume that clients use if it can stay, not even for a drain: wait until they are quiet, or let 6.5 take the address along.

*Local log*: a drain ends with no volume that has a mark. The load that a node publishes counts unsaved data, not the size of the log. A node that was killed may be back on its disk within seconds, with its session continued (3.36); so nobody is told to open its volumes before the session is broken, as today. The owner named in the manifest may not answer "full" or "draining" for a volume that it does not have open (3.36): nobody else can free it. It then takes the volume over and gives it up in one commit, without opening it to clients, and names the node that asked. That commit skips the numbers like any takeover (3.33), and says that a grace period is due, as for a volume that is moved during one (4.10). So it is not a "released" manifest in the sense of V2.1. Test: a lock, a crash, the session goes on, another node gets the volume: the lock can be reclaimed, and the handle of a lost file is STALE. If the volume has records in the log, it replays them first.

From V5.1: the uuids in `vols=` of a session and in the lines of the control log are text of 32 digits each. Both go here. The controller takes every session under `cluster/session/` for a node of the cluster, also that of a server without `--cluster`, and gives it a volume that it never serves, without a word in the log. Only sessions of cluster nodes may be placed on: say so in the session, for example by a field `key=value`, which earlier builds skip. Then the warnings in README.md and architecture.md go. Test: such a server beside one node, and every volume is served or reported.

From 4.10: a move of a mounted volume takes the state along under the old client ID. If the host is not registered at the target, or not with the same verifier, and does not use the volume for a whole lease, that state ends: nothing tells the host to look (`NFS4ERR_LEASE_MOVED` is not built). 6.7 measures it.

### 4.17 Scale test of a node and of the cluster (M)

Shows that the M4 targets hold together, and decides the default of `--max-volumes`.

nfs/tests/{density,scale_cluster}.rs, e2e. The [density table](plan.md#density) in full: one process with 250,000 open volumes and one million opens on the in-memory store, 1% of the volumes busy, compared with 1,000; then a stop, a kill and a takeover by 10 nodes. Ten simulated nodes with 250,000 open volumes, 100,000 of them on one. Home nodes: 10,000 hosts on 100 nodes, and 100 hosts with 2,500 volumes each on ten, before and after a crash, a drain and 1,000 volumes that move to other hosts. Also with hosts of very different size: if the largest has 20% of all volumes, no node is more than 25% above the average on ten nodes. A host with more than that puts a third of its volumes on each of its home nodes; 7.10 says so. Also with nodes that see different versions of the table: no client is referred more than once in each step of a path ([R1](#answers-of-411a)). The simulator counts a connection of its own for each volume that moves while it is mounted ([R3](#answers-of-411a)), until the unmount: with all volumes mounted and with none, in the drain and in a rolling restart. V6.1 repeats it with a million volumes. In Colima: one node with 10,000 small volumes, branches of one image (V4.5), at a 4 GiB limit, then four nodes with 1,000 volumes each at 1.5 GiB. `.branches` and the command come only with V4.7, so a test tool makes the entries and the volumes with the functions of V4.5 and writes their uuids into the junction table. Constant writers are measured as well: how many a node carries is a result, not a target. So is the time a cold read in one volume holds up the other volumes of the same client, which share its connection. Its final run comes last before the gate of M4, after all items up to wave 21.

Until V5.6 all names are in one table, so the test writes it once for all volumes. Creating this many volumes one by one is no target before V5.4. If a target is missed, the default of `--max-volumes` is what was reached, and the plan says so.

*Local log*: the run has one log for all volumes. Measure syncs per second and bytes of log at 2,500 busy volumes, and a kill and start with records of 2,500 volumes: all served within 10 s, no volume taken by another node. Also a start with a full log of 8 GiB on a disk limited to 125 MB/s (section 9 of the log design).

From 5.5: with the 250 commits per second of the busy volumes, on a store with 20 and with 50 ms per request, `churnfs_compactions_waiting` must not keep growing, nor the number of objects (the arithmetic is in 4.15).

### 4.18 RENAME and OPEN must not destroy what they meet (S)

*Merged.*

Correctness. Three requests that the server must refuse, or carry out in part, lose data when a client does not check first. Found by 4.3.

core/engine/dirs.rs, server/ops_open.rs. `do_rename` does not compare the types of the two names: a directory renamed over a file removes the file, and a file renamed over an empty directory removes the directory. RFC 7530 wants EXIST in both cases, and nothing changed. Check before the first change; the engine's other callers then have the check too. OPEN with UNCHECKED4 on a file that exists sets any size it is given and so cuts the file; only size 0 counts there, every other attribute is ignored. Tests: both renames live and after a commit, with the target still readable through its old handle; OPEN with sizes 0, below and above the present one. Then remove RNM12, RNM14 and OPEN2 from `pynfs-expected.txt`.

### 4.19 No thread, timer or loop per volume (M)

A node is to hold 250,000 open volumes (decision 17). Each has two threads today: 4,000 idle volumes keep 7.5 cores busy, and macOS refuses the threads of 10,000.

server/commit_loop.rs, object/{volume,gc,manifest,liveness}.rs. Merges before 4.13, since it also works with one volume. It is built beside 3.39b, which merges first: 3.39b finds what goes wrong here, and 4.10 brings one more reason to enter the queue. A small, fixed number of threads serves all volumes. A volume enters a queue when it has something to do: the first change after a commit, a waiting client, garbage that becomes due, a commit or a move whose outcome is unknown. It enters the queue before the change is answered, under the lock of the filesystem. Without that nobody looks at it. Opening a branch whose manifest has no tree of snapshots is a reason too: that makes a node to store, and `Fs::open_volume` marks the filesystem as dirty for it (V4.3). Otherwise a fork that is only read would keep that node, and never rest or close. A volume whose store call hangs takes one of the threads, so commits need more threads than can hang at once, or calls that do not block one; say which, and test it with many hanging volumes. The number of commits that can run at once must be at least commits per second times the length of a commit: 25 for the busy volumes of the density table at 50 ms per PUT, and 250 if each commits once a second. What the commit loop promises must not change: a commit begins when a client waits (3.24), one commit at a time per volume, errors reach the clients that wait, a stop makes the last commit. This is safety-critical code.

Also per volume:

- After a takeover a volume makes a commit after 30 s, although nobody changed it (`wants_commit`): 250,000 of them in half a minute. That commit has a purpose: only a merged table shows which segments are dead, and they are deleted two generations later. So make it if the waiting list frees at least one segment's worth of blocks, or if garbage lacks only generations. What is only bookkeeping (a smaller list, a search that was done) waits for the next change. Test: unlink a large file, crash, take over, no further change; the objects go.
- It looks for orphans two or three times. Each time it lists the pages and, since 5.4, the packs of every old epoch. With the commit that makes 16 to 28 requests for each volume, 4 to 7 million in half an hour (calculated). One search must list both. Look once per epoch, at a random time 30 to 90 minutes after its end, not before `settle_delay`. This goes by the entries in `old_epochs`, not by the last session: an entry stays until its search is done, whoever owns the volume meanwhile. A takeover adds no entry if the owner ended cleanly and left nothing uploaded and uncommitted; today it always adds one, and after 64 the oldest is dropped without a search. A broken session, or one whose object is gone, always adds one. A stop therefore counts copies of a compaction and failed uploads as unsaved data. A volume that closes before its search writes a due marker (V2.6).
- From 5.2: a volume that deletes a snapshot commits again 0.1 s after the last commit, or after as long as that one took, until it is done. Nothing limits how many volumes of a node do so at once. Give these commits a share of the threads, behind those that a client waits for.

From 4.20: `RESERVED_MAPS` in server/conn.rs keeps memory maps for about 1,000 threads besides those of the connections. Until this item, more than about 500 open volumes, with two threads each, can take more than the usual `vm.max_map_count` of Linux allows, and the process aborts. Check the number against the threads that stay.

Brings the density test (nfs/tests/density.rs): 10,000 open volumes in the PR checks, 250,000 nightly; threads, requests in 10 minutes at rest (simulated time if possible) and bytes per volume, compared with 100. A server holds one volume until 4.13, so the test fills the table through a hidden function (`insert_another` is for unit tests only today). Later items extend it.

*Local log*: the log has one thread per node, which does not count against this item. At `local` a waiting client is answered by the log and starts no commit, so most commits follow the interval. New reasons to enter the queue: the first change after the mark was cleared (at once), the oldest unsaved change is 1 s old, the mark is to be cleared after a minute, the word `open` of a loss is to be cleared (4.10), the log cannot answer. Keep the volumes in the order of these times instead of a timer for each. Uploads that hang must not hold up the log.

From 3.37, what the thread of a volume does for the log and the queue has to take over: it clears the mark a minute after the last change, and at once when the log has failed. And while the log is in use, a change waits at most `Limits::unsaved` (10 s) for its commit, also with a longer interval and if no client asks for anything more (`VolumeSlot::interval`).
From 3.39b: with the interval `server::ON_DEMAND` a volume never commits by age or rest, also not for the new reasons above: the change after a cleared mark, the age of 1 s, the minute at rest. Three reasons stay: a client that waits, a snapshot that is being deleted, and a log that has given up, whose mark has to go. nfs/tests/p101_local_faults.rs depends on the first part; it does not test the last two reasons. Its `Sim` takes a commit as ended when `TxgCoord::rests` says so. Give `Sim` a second volume in the same log: one that cannot upload beside one that is replayed, a takeover of one of the two, and a clean stop with records of the other.
From 4.10: `next_grace_end` says when the next grace period ends, over all volumes, in one step. The hook of a period (`Ended`) is where the reason "the word `open` is to be cleared" enters the queue.

### 4.20 10,000 connections (S)

*Merged.* How it works: [Memory of a connection](architecture.md#memory-of-a-connection). 65 KB of the process for each of 10,000 connections on Linux after 1 MiB in each direction, and 20,000 are served by default.

All volumes that a host uses on a node share one connection, except those that moved while it had them mounted ([R3](#answers-of-411a)), and a host uses few nodes (decision 18): 10,000 hosts with three home nodes each are 300 connections per node in a cluster of 100, and about 100 more from hosts that only mounted through it, if they mount by a name that leads to all nodes. In a cluster of four they are 7,500 to 10,000. The limit was 4,096, and the plan had 2,000. These numbers hold only without mounted volumes that moved: a drain of 100,000 of them in a cluster of four adds about 33,000 to each of the others, more than the limit ([proposal 2](#what-411a-changes)).

nfs/server/{conn,budget,outbox}.rs, nfs/rpc.rs. Each connection keeps its thread: it took 85 KB each, of which 64 KB were a buffer on the stack, and after a request of 1 MiB it kept 2 MB until it closed, which was 12 to 21 GB for 10,000. The default limit is 20,000, since a node that takes over an address (6.5) gets the clients of two nodes. If each volume has a host of its own, connections are the limit, at about 10,000 volumes per node; 7.10 publishes that. Test: 10,000 connections that each sent 1 MiB once, in under 100 KB each, also on Linux; a RENEW on each within the lease. An event loop stays in the backlog.

Left:

- One address can still take all places, and fill memory with client records, opens, lock owners (of up to 1,024 bytes each) and NFSv4.1 sessions, whose cached replies are not counted: K8.
- Clients behind one address (NAT) share its 32 MiB and its turn. A hostile one among them delays the large requests of the others by about 5 s for each four of its connections.
- A hostile client with many addresses (an IPv6 network) can hold all of this memory by moving just over 50 KB/s on each of 32 connections. Each then holds 8 MiB for up to 160 s, and others wait for their turn as long: K8.
- During an outage a WRITE that must read a block first keeps its request memory until the store answers. 256 MiB of them stop the other large WRITEs of the node.
- With the usual `vm.max_map_count` of 65,530 a Linux node serves 15,358 connections.
- macOS: with thousands of idle connections small requests get much slower (80,000 GETATTRs took 19 s instead of 1 s beside 8,000), probably because every thread polls the same descriptor for the stop. Linux does not have it.

### 4.21 Stop, metrics and log without a loop over the volumes (S)

What 4.19 leaves: a stop starts a thread for each volume, and `/metrics` has 370 MB with 250,000 (decision 17).

server/{conn,admin}.rs, nfs/metrics.rs, object/liveness.rs, binary, docs/metrics.md, docs/storage-layout.md. After 4.19.

- `conn.rs` starts a thread for each volume at a stop, and a refused thread is a panic. Commit only volumes with unsaved data, with a limited number at once. The 30 s limit stays; say in the log how many volumes were left. `NodeLease::stop_clean` needs up to 5 s of them to judge old records, after the last beat (`LAST_PASS` in object/liveness/left.rs).
- Today one failed last commit keeps the session from saying `stopped`, so that all 250,000 volumes look like after a crash. Say `stopped` also then, once no volume is served and no commit is sent any more: nothing that was confirmed as durable is lost, and the conditional create of a takeover settles a manifest that arrives late. The session then also says `unclean`, and takers search for orphans as after a crash. Exit with an error all the same.
- 23 series per volume in `/metrics`, two of them from 5.4 (`churnfs_volume_packs` and `churnfs_volume_dead_packs`) and two from 3.37 (`churnfs_volume_unsaved_seconds` and `churnfs_volume_unsaved_bytes`): over 370 MB. Keep sums and the busiest few volumes; details of one volume come from the admin port on request.
- A line in the log for each volume in an outage, a takeover or a last commit: one line with a number and some examples.
- From 4.7: a counter for LOCK and LOCKU that a limit of ranges refused (`check_limits` in state/locks.rs), with the limit as its only label: of one owner in a file, or of a client. Without it nobody sees why programs get I/O errors.

*Local log*: the second point holds at `s3` only. At `local` a volume with confirmed changes that are only in the log prevents `stopped`: the next owner would lose them, while this node may be back in seconds. Order and number at once are in [section 6](local-log-design.md#6-what-needs-the-bucket-before-it-is-answered) of the log design. If the session says `unclean` (3.36), because volumes were left so or because it was continued after a crash, takers skip numbers (3.33) for every volume of that session, with or without a mark. From 3.37: a volume that is not done within the 30 s of a stop keeps its mark, and its next owner reports a loss that was none. Metrics of the log are sums and the oldest age; the admin port names the volumes that are behind.

From V5.1: the label `volume` is the uuid, and no series says which name belongs to it.

### 4.22 A volume follows its host (M)

Without it, a host slowly gets connections to all nodes: each time a container moves to another host, its volumes are still open on a home node of the old one (decision 18).

nfs/{cluster,ns_exec,slot}.rs, server/admin.rs, binary. After 4.16, V2.1 and V3.4. The node that is asked at a junction for a volume whose live owner is not a home node of the host, whether it is a home node itself or not, asks that owner to give it up to a home node that it names. The owner first closes the gate and lets the running requests end. It agrees if all of this holds:

- no client has an open or a lock, and the grace period is over;
- nothing is unsaved, as in V2.8;
- no other host has used the volume for 10 seconds;
- the volume did not come to it in this way in the last 10 minutes. This keeps a volume that two hosts share from going back and forth.

Then it closes the volume with a "released" manifest that names the new node. Otherwise it opens the gate again. The client gets DELAY meanwhile, and its connection does not wait for the answer. If the 10 seconds are the only reason against it, which is usual when a container restarts on another host, the client gets DELAY until they are over or the other host uses the volume again.

In every other case, also without an answer within a second, the client is referred to the owner as before, and stays there until it mounts the volume again. After a crash of the old host that is so until its lease has ended. Moving such a volume later, with its opens, needs a client that follows a referral for a mounted volume, which Linux does ([R2](#answers-of-411a)), and a rule against volumes that change places or move in a circle, which can hang the host ([R6](#answers-of-411a)). That rule is to be decided before this item is built. Count these cases in a metric. A limit per node on such moves.

Also an admin command that prints the home nodes of a host: a host that mounts through one of them needs no further connection.

Tests: 1,000 volumes change hosts and the hosts still use only their home nodes; a container that starts on another host 5 and 15 seconds after it stopped; two hosts use one volume in turn and it does not move back and forth; a volume in its grace period is not given up; an OPEN at the same moment is not lost; the owner dies, or its answer is lost, in between. With a kernel client: the old host still has the volume mounted, and uses it again. If it gets an error instead of following the referral, 4.22 stays off by default until that is solved.

*Local log*: "nothing is unsaved" means in the bucket and without the mark. A change that only the log has counts as unsaved. So the owner first commits, which takes two requests, and then gives the volume up. A container that stops and starts elsewhere within a second finds everything it had confirmed.

From 4.10: `StateManager::at_rest(volume)` is the first rule: no open, no lock, no grace period. Ask after the gate is closed and the running requests have ended.

### 4.23 No I/O error when all nodes start again (S)

*Merged in part; stays open until 6.5.* The server now gives every answer that the client needs, and no mount failed in the tests below. But a mount still fails if the new owner is killed just after the move (6.5), and a move can [crash the kernel of the client](architecture.md#what-a-move-can-do-to-a-linux-client). Only an address that moves with the volume prevents both. `deploy/check.sh` stops both nodes of the example and starts them again under a mounted client. On 2027-01-02 the next `open` of a file failed once with "Input/output error" ([run](https://github.com/heikofkoehler/churnfs/actions/runs/53248803177) on 778f371), on a hard mount, which should wait. The check ended there, so nobody read the file again. There were two causes, found with the real servers and the client of Linux 6.8:

1. **The client gave up**, and that was so for every move, drain and crash after which the old owner came back, not only when all nodes start. The old owner is a new process and answered the client's question for the new place with STALE_CLIENTID. Linux takes that, or an answer without a place, for the end of the move, and every later MOVED of the mount is an I/O error. Nodes could also send a client in a circle, which hung its mount for good, and a client that was idle lost its open files.
2. **The volume moved though its owner was back.** The node that started first did not see the owner's new session yet and assigned the volume to itself. The owner then handed it over, since a decision of the controller looked like the move of an operator.

How it works now is in the architecture: [clients](architecture.md#clients-of-a-volume-that-has-moved) and [placement](architecture.md#placement-and-failover). Tests: `p100_moved_clients.rs`, and a step of `deploy/check.sh` that restarts one node after the other with files open. What stays is noted under 4.10, 4.13, 4.16, 6.5 and 6.6, and for locks under 4.7.

Measured with Linux 6.8, two clients with five programs each and one idle client, in a VM of its own. The volume moves to and fro, or its owner is restarted:

| | Actions | Mounts lost | Crashes of the client's kernel |
| --- | --- | --- | --- |
| Moves, before the second address | 40 | 12 | 3 |
| Moves | 89 | 0 | 5 |
| Restarts of the owner | 21 | 0 | 1 |

In the moves of the second row the clients had the root of both nodes mounted; 58 moves without that, on earlier builds of this change, lost no mount either and gave four crashes. To answer all requests that Linux can repeat at the new node with LEASE_MOVED, and not only LOOKUP, does not work: programs then hung for more than 200 s in two of seven moves. To repeat the moves: `MOVES=30 deploy/check.sh` in a VM, never on a machine that is used for something else. With 20 it ended in such a crash at the 18th, and no call of a program had failed before.

From 4.10: in the log of the run, n1 handed the volume over inside its own grace period. The next owner then skipped the grace period and knew none of the opens that had not been reclaimed. That is repaired: it runs a full one now. Whether it was the cause of the error is not known.

### V2.1 "Released" manifest on a clean close **F** (S)

The next owner need not wait or look at a session.

object/{manifest,volume,liveness}.rs. Also the start of the grace period in nfs/cluster.rs. After 3.11, and after 3.36a, since the release clears the mark; the test with the old node needs 3.36b, which is merged. Stop serving the volume first, then commit the manifest. After a lost answer the volume stays stopped and the identical manifest is sent again until the result is known, as cancel_handoff does. Only for a volume that closes while its node goes on. A clean stop of the node (3.20) writes none for a volume without unsaved data: the session that says `stopped` frees all at once, with one PUT instead of 250,000. Test lost answers as well as crashes.

A released manifest may name a successor (4.22). That is only a hint: any node may take the volume at once, so that nothing is stuck if the named node dies. A released volume had no open and no lock, and its grace period was over. So the next owner runs no grace period, nor does the first owner of a volume that is still in its first epoch, as mkfs or the creation of a branch wrote it, and whose manifest names no session (V4.11 writes one that does). Today each would get one, and the first OPEN after every idle close would wait for it. `Free::NoSession` alone is not enough: it also comes up when a tool wrote the newest manifest after a planned move that nobody took, or after the older manifests were trimmed. Then a grace period is needed. `owner_of` must stop at a released manifest as it does at one with a successor; otherwise a tool's manifest on top of it makes the next owner wait for a node that is alive. Test it. After `stopped` one is needed until 7.1. Test: an OPEN that creates a file right after the open of a released volume.

From 3.36a and 5.7: tag 22 is free for the section of a released manifest. `validate` refuses a mark beside a successor, and `MarkState::plan` leaves it out there: let both do the same for a released manifest. Its takeover is a `TakeOver` with `Numbers::Known` and `MarkFate::NoMark`.

*Local log*: a released manifest has no mark. If the volume had one, the release commit is also the one that clears it. Test: a crash between the last change and the release; the volume is opened by its old node with the log, and by another one without, which then reports a loss.

From 4.10: the decision is the line `needs` in `acquire`. Until this item a released or a new volume gets a grace period at its first takeover.

### V2.2 Open on demand (M)

A volume costs nothing until someone uses it.

nfs/{slot,cluster,ns_exec}.rs, object/liveness.rs. After 4.13 and 4.14. The first request answers DELAY and the open runs in the background. Until 4.16 a node opens only volumes assigned to it.

From 3.26: the check before a takeover opens the volume, and the takeover opens it again. Up to the first lookup that makes 11 requests for a small volume and 16 for one with 20,000 files (`requests_of_a_takeover`). One of them is the beat that names the volume first, which goes with 4.16. The target is 9. So take over with what the check has read (manifest, table pages, tree nodes), if the generation is still the same.

Density (decision 17): the number of volumes that a node opens at the same time has a limit, and one that waits for a silent owner must not use up a place. After a crash clients ask for many at once. Each client gets a fair share of the places, so that a `find` over all volumes does not hold up others.

A node watches a silent session once, not once per volume: one watcher per session, and all volumes of that owner wait for it, without a thread and without requests. Today each waiting takeover reads the manifest and the session every second, which for 25,000 volumes is a million requests until the session is broken. Afterwards each volume reads its manifest once more.

*Local log*: after a restart the volumes with records in the log open first and without being asked, because their clients wait. They count towards the limit of openings but go before the others. One without records opens when it is used.

From V5.1: a filehandle of a volume that is not in the table of junctions is answered with a referral to its owner; nobody opens the volume for it. At most 8 of these look-ups run at once (`MAX_STRANGERS` in ns_exec.rs), since anybody can invent a handle. An opening that such a handle starts needs a limit too. Forks are never in the table (V4.7).

### V2.3 Close when idle, and at the limit (M)

Without it, "several volumes per node" means a fixed set.

nfs/{slot,cluster}.rs, object/volume.rs. After V2.1, V2.2 and 4.15. Idle for an hour (an option), no open or lock, nothing dirty, and its grace period is over. Close the gate first, let the requests that hold the volume end, and only then look for opens, locks and unsaved data; if there are any, open the gate again. Otherwise an OPEN that was just granted is lost. At rest a volume costs 9 KB, but closing and opening it costs about 10 requests, so the time is long; its memory is freed much earlier (V2.8). Find the volumes that are due without a look at all of them, for example with a list in the order of the last use. At the limit, close the volume unused for longest that meets the same conditions. Handles stay valid.

*Local log*: "nothing dirty" includes that the mark is gone, which it is a minute after the last change.

From 4.10: `StateManager::at_rest`, as in 4.22.

### V2.5 Listing never opens a volume (S)

`ls` on a directory with a million volumes may not open them.

nfs/ns_exec.rs, e2e. After V2.2. Mostly a kernel-client test. What opens a volume and what does not is in [F3](#answers-of-411a): `ls`, `ls -l` and `stat` do not, recursive tools do.

### V2.7 Commit interval per volume (S)

A volume under constant writing costs about $260 a month at ten commits per second (estimate).

server/commit_loop.rs. After 3.24 and 3.37, which gives the interval its meaning at `local`. Up to one second when no client waits (decision 14). Before the gate of M4, because 2,500 busy volumes that commit ten times a second would make 50,000 PUTs per second.

From 3.24: the interval counts only for changes that nobody waits for. But it also limits how long waiting clients gather for a commit, which an interval below 10 ms cuts short. The cost above holds only while no client waits: with synced writes the length of a commit and the gap of 10 ms are the only limits on the rate. Measured with one client in a loop: 86 commits per second on a store without delay, about 18 at 20 ms per request, which is about $470 a month.

From 3.37: at `local` the interval is still 100 ms, so a busy volume makes up to ten commits a second. Once the log is in use, commits begin at most 10 s apart whatever the interval is (`VolumeSlot::interval`). A disk of the log that hangs while it removes old segments or writes its file `id` is not seen by `sync_running` (`Writer::tidy` in object/local_log/writer.rs): `/healthz` says nothing, and each change waits for the shorter of 1 s and the interval. With an interval of 1 s, count that time as busy too.

*Local log*: at level `local` this interval is the usual loss of a failover, so it is a choice between loss and cost, and no longer limits the speed of a client. One second by default, as an option for the node; not below 100 ms. Counted from the oldest unsaved change, not from the end of the last commit, so a slow upload does not add to it. One syncing client then causes about one commit per second instead of 18, about $26 a month instead of $470 (estimate). Measure it: at most 2 PUT per second for one client that syncs all the time.

### V2.8 Free the memory of a volume at rest (S)

Without it, a node that reads 5,000 files in each of its volumes keeps 8 MB for each.

nfs/slot.rs, core/engine/mod.rs, object/volume.rs. After 4.15 and V2.3. A volume without a request for 5 minutes and without unsaved data gives up its filesystem (trees, caches, pages of the table), and keeps its manifest, its ownership and the opens and locks of its clients. So it works for volumes with open files too, which V2.3 cannot close. The next request opens the filesystem again from the manifest: no request to the store and under 0.1 ms, then 1 to 3 GETs for the first file. A filesystem that is used must not be dropped under a request, and a change must not be made in one that was given up.

"Without unsaved data" means all of these, checked under the write lock of the filesystem: no dirty node or byte, no open ticket, no commit in flight, no manifest whose outcome is unknown, no move under way, and the filesystem has not failed. Otherwise unstable writes are lost while the write verifier stays the same, so that no client sends them again. What is not in the manifest is set again on reopening, in one place for `make_slot` and for this: quotas, limit for unsaved bytes, hook for half-applied changes, health.

About 9 KB are left of a small volume at rest. The manifest can be larger: it holds up to 32,768 changes of the segment table. If it takes more than 8 KB in memory, drop it too and keep only its number and ETag; going back then costs one GET.

From V4.3: the tables of the volumes that a branch reads from count too (`Origin` in object/lineage.rs). A process keeps one for each such volume, as it was when it was read, as long as a branch of it is open: 140 KB with 4,096 waiting changes and 1.1 MB with 32,768 (measured in the review of V4.3, the root alone). All branches of one volume share it, but those of many volumes, or a chain of 16, have many. Drop one when no branch of that volume is busy, or when it takes more than 8 KB. Going back costs one LIST and one GET for each of these volumes. The test below includes branches of different volumes.

Tests: a lost answer to the last manifest, then rest, then a COMMIT; a quota that still holds after a rest; an open file and a lock that survive it. Done when: after 10,000 volumes have been used, each with 4,096 changes in its table, resident memory on Linux is back within 20% of what it was before.

*Local log*: one more condition: the manifest has no mark. Then nothing is in the log alone, and the filesystem can be made again from the manifest without a replay. The commit that clears the mark runs after a minute, so this item's 5 minutes need no work of their own.

### V2.6 Due markers and cleaning of closed volumes (M)

A closed volume can leave garbage behind.

object/{gc,volume,keys}.rs, nfs/cluster.rs. Extends 3.14.

- **V2.6a**: the format of the marker in both forms below, writing one, and the daily handing out, with the opening and cleaning of the volume. After V2.2. V4.6 needs only this part. Until V2.3 is merged, a volume that was opened for this stays open.
- **V2.6b**: the markers that a close and the stop of a node write. After V2.3.

On close, an owner with unfinished work writes cluster/due/<day>/<volume>. The controller hands out due volumes once a day.

Density (decision 17): a clean stop closes no volume, so before `stopped` the node writes one object per day, `cluster/due/<day>/<node>-<session>`, that lists its volumes with unfinished work, not one object for each. Both forms must exist before the freeze (5.19).

*Local log*: a mark is no reason for a due marker. Records of a crashed node are of use to that node only.

### V2.9 Level per volume (S)

Some volumes need `s3` while the node's default is `local` (decision 20).

server/{commit_loop,waiting}.rs, nfs/local_log.rs. After 3.37, where the level is one for the process, and 5.20, which stores the level and brings the command. The earlier plan had three levels here, `full`, `fsync` and `checkpoint`. They are gone: `full` is `s3`, and `local` is as fast as `checkpoint` was to be, without giving up fsync on the same disk. What remains is that each volume follows its own setting instead of the option of the process.

The change of the level at run time, in the order of [section 6](local-log-design.md#6-what-needs-the-bucket-before-it-is-answered) of the log design: to `s3`, stop confirming from the log, then store the setting with everything before it and without the mark, then answer; to `local`, store the setting and the mark, then confirm from the log. An unknown value counts as `s3`. A volume without a setting follows the option of its node, so all nodes of a cluster should have the same. The admin port shows the level asked for and the one in effect, which differ on a node without a log. The namespace volumes of V5.4 are always `s3`.

Tests: a step of `Sim` ([3.39](#339-fault-tests-of-the-two-levels-m)) that changes the level, in random orders and with a crash at each request of it; p75 with two volumes of different levels on one node; a change of the level at every point of a constant writer with a takeover after it: after "now `s3`" nothing confirmed is lost.

## M5. Snapshots and branches, format measured and frozen, then the trial

### 5.1 Snapshots (1 of 3): decide by block number whether a block is pinned **F** (M)

*Merged.*

With one snapshot of 1 TiB, each freed block scans about 2 GB of memory.

core/engine/{snapshots,files}.rs. Object volumes only: block numbers are never reused, so a live block below the newest snapshot's boundary is pinned. Creating a snapshot closes open segments and records the boundary. Leaves deletion as it is. Is V3.1 with V4.1, **F**. The snapshot record also stores the boundary, live counts, next inode number, usage and a closing mark, since a branch starts from them without a walk.

As built: the rule and why it is right are in [architecture.md](architecture.md#snapshots-of-an-object-volume), the companion records in [storage-layout.md](storage-layout.md#companion-records). Manifests have version 2; volumes of version 1 are refused and not converted. Notes for what comes next:

- `Fs::snapshot_info` returns all that a branch starts from.
- Each B-tree counts its nodes (`BTree::nodes`), so the manifest holds those of the live trees alone. Since 5.2 nobody counts the nodes that only snapshots have.
- Two snapshots in one commit can leave a segment with one block between them, since the record of the first is written after its boundary.
- Tests: core/engine/snapshot_model.rs compares random orders with whole copies and full reachability, and shows that it finds two wrong rules; object/tests/snapshot_boundary.rs does it with new owners, compaction and GC. Both also run nightly with new seeds; `CHURNFS_SNAPSHOT_SEED` repeats one.

### 5.2 Snapshots (2 of 3): dead lists and deletion **F** (M)

*Merged.*

Deletion cost follows what changed, not the volume.

core/engine/{snapshots,mod}.rs, core/volume.rs (`TREES`). Merges after 3.33, which changes engine/mod.rs too and brings the skip. No more than 64 snapshots are made without a stored commit, then DELAY: a takeover skips 64 numbers (3.33). A tree keyed by snapshot and block range, in the root that 3.30 reserved, so no object-crate file changes. A block freed by the live tree goes on the list of the newest snapshot. Deleting a snapshot goes through its own list only: it frees blocks born after the previous snapshot and hands the rest to the **previous** one, not the next, in batches across commits, resumed after a crash. Model test against full reachability. Is V3.2, **F**. The neighbour must match where freed blocks are filed; the other choice frees blocks that a snapshot needs. The model test must fail on it.

For V3.6 (roll back to a snapshot): the list of the newest snapshot must be separable, so that it can be dropped as a whole. The tree must also be able to hold an unfinished release of what was written after a boundary, without the nodes of the trees of snapshots and dead lists, because V3.6 comes after the freeze. Cover both in the model test.

From 3.30: the root is tree 5, `tree::DEAD` in core/volume.rs. Adding it to `TREES` makes a build maintain it, and such a volume is read-only for every older build. The engine must open a volume that has no such root yet.

As built: how it works and why it is right is in [architecture.md](architecture.md#deleting-a-snapshot), the rows in [storage-layout.md](storage-layout.md#dead-lists), the code in core/engine/dead_lists.rs. The key has the generation between snapshot and block. Notes for what comes next:

- `Newest::fate` (engine/snapshots.rs) is the one place that decides whether a block that leaves the live volume is free or goes on a list, for data and tree nodes. `Batch::of` decides the same for the rows of a deleted snapshot. Both are the same in a branch.
- V3.6: the list of a snapshot is the prefix of its number, so it can be dropped as a whole. What lies above the boundary is released by work of kind 2, which finds the nodes of the two trees that stay by walking them; they are small. The model does a rollback this way (`go_back` in snapshot_model.rs).
- V4.3 to V4.6: rows have plain block numbers. A fork starts with no tree 5. An inherited block may be on a list of the fork, and is freed like any other. Only the commit (`change_live` in object/volume.rs) tells them apart, by the first own block: it lowers the count of inherited blocks. Searches for snapshots end below 2⁶², since V4.5 puts its entries above.
- V4.6: the closing mark hides a snapshot, and a row of work removes it. Whoever keeps one because of its forks refuses before `begin_deletion`.
- A volume with snapshots from a build before this one is refused for writing.
- 4.19: each volume that deletes takes up to half the time of its commits. Nothing limits how many do so on a node.
- Tests: snapshot_model.rs compares random orders with full reachability after each commit, and shows that it finds the wrong neighbour and eight other wrong rules, each with a switch; a deletion is also crashed at every commit.

### 5.3 Snapshots (3 of 3): same rule for tree nodes; constant-time open (M)

*Merged.*

Failover with a snapshot walks the whole volume today.

core/{store,btree}.rs, core/engine/mod.rs. No reference counts on object volumes. A node is changed in place only if it is new in the open transaction and above the newest boundary. Test: open needs a constant number of GETs. Is V3.3. Opening on demand (V2.2) needs it.

As built: dead lists needed the rule for tree nodes too, so 5.2 took the counts and the walk away. What was left were two or three GETs for the newest snapshot and the rows of work; both answers are in the manifest now ([section 18](storage-layout.md#the-manifest)). Notes for what comes next:

- `stage_volume` stores `Shared::newest` and whether `Fs::closing` is empty. Whoever changes the newest snapshot (V3.6) calls `set_newest` in the same change, and whoever adds another kind of work (5.11, V3.6) must count it in `SnapHead::work`, or no open looks for its rows.
- `BlockArena::counts` is None in a volume. `BlockArena::live` is for images only; `BTree::nodes` is for both.
- Test: object/tests/open_cost.rs, with 1 and 100 MiB in each pull request and 1 and 100 GiB by hand.

### 5.4 Packed segments (1 of 2): read path and small commits (M)

*Merged.* What a pack is: [storage-layout.md](storage-layout.md#segments); how it is chosen and deleted: the text at the top of object/segment.rs and object/gc.rs.

Each small commit leaves an object of its own today.

object/{segment,volume,gc}.rs. Reads use range GET with the pack offset. All short segments of one commit go into one object. Deletion rule: a pack is retired only by the commit that brings its reference count (3.16) to zero, with that generation and time, and then follows the delay, minimum generations and reader pins. Dead-segment and compaction code never puts a pack key into a deletion intent. Until 5.5 the old compaction skips packed segments. fsck recomputes the counts. Tests: one of several packed segments dies; one is compacted; a reader pinned to an older generation still reads the pack; crash after a pack upload. A pack stays while one of its segments is live, so branches that read it are safe.

From 3.16: a pack takes segments only until it is merged, so record it and all its segments in one commit. A copy that leaves out dead blocks must hold its own map of the blocks it has; the table has only their number.

As built: a commit never adds to the pack of an earlier one, so there is at least one object per commit. Merging them is 5.5. Which segments go into a pack was changed by 5.6.

For tests: a fault, a delay or a count that is meant for segment data, whatever object has it, goes on `BucketOp::SegmentRead` or `SegmentCreate` of `FaultBucket`, not on keys with `/seg/`. `Fs::debug_close_segment` makes a commit with a pack.

### 5.5 Packed segments (2 of 2): compaction from the live map (M)

*Merged.* What it does, costs and relies on: [garbage-collection.md](garbage-collection.md#compaction); the arguments: the text at the top of object/gc.rs; the code: object/volume/compact.rs.

Left for others:

- *4.15, 4.17*: how much the compaction of a node gets done is fixed by its two threads.
- *4.19*: a housekeeping pass only repeats a compaction that failed. Passes start after a commit and run in at most two threads for the process, none at rest.
- *5.21*: the soak runs `churnfs-fsck`, which compares the live map with the trees. Tests call `common::live_map::assert_live_map` before they compact.
- A volume that is overwritten at random for long ends with about 7 table entries per 2 MiB of live data (calculated), since segment numbers stay.
- What the compaction has saved up for writing (at most 64 MiB) is not stored: each owner starts with all of it.
- A moved segment is read from the store again, although its old place was in the cache.

### 5.6 Separate segments for metadata and data (M)

*Merged.* What is stored: [storage-layout.md](storage-layout.md#segments); why: the texts at the top of core/space.rs and object/segment.rs.

Check, takeover warm-up and tree walks then read little but metadata.

core/space.rs, core/engine/{commit,files}.rs, core/store.rs. Two open segments from one counter. Commit and snapshot close both, so the manifest keeps one pointer. After 5.4, or small commits would need two objects.

As built. Notes for what comes next:

- A commit makes no more objects than before: as many as its blocks fill segments, rounded up. object/tests/split_segments.rs counts this, and what a walk over the trees reads.
- A walk gains most in volumes with large commits. With tiny commits it gains nothing: their few data blocks are beside the tree nodes, and the compaction does not sort them either.
- A commit with more than 8 data blocks and less than a full segment makes three entries (two segments and a pack) in the list of changes that wait, instead of one. So the list is full sooner, and the manifests are longer: with 2,000 commits of 16 blocks each, 239 pages of the table were written instead of 41, and 25 MiB of manifests instead of 14. 4.15 and the measurements of M4 meet this.
- *5.10*: fewer extent nodes make node segments shorter. The 8 data blocks that go beside them (`FEW` in space.rs) are a number of the writer, not of the format. An extent has up to 4 blocks (5.9), and 8 is a multiple of 4. The blocks of an extent go beside the nodes only as a whole, so this border cuts none.
- *5.12*: no stored field says which segments have tree nodes. Take the places of the blocks from the trees. A check could also compare the index of each pack with the table; no check reads it yet. A segment without an object is no damage if `never_stored` (object/gc.rs) says so; the same goes for 5.13, V4.3 and V4.4.
- *V4.3, V4.4*: a pack keeps its index when segments in it die or move, so the index never decides what is in use. In a branch it may name numbers of the parent.
- *Compaction*: with random overwrites the requests per GB of garbage are as many as before. The object of a small commit is read once, as before, also if it is a pack: a pass takes small packs as a whole (`choose_sparse` in object/volume/compact.rs). If few objects are small and a pass has less than 4 MiB for its pack, only the sparse segment moves, and the rest needs a second request later. With a table that is merged at each commit (`merge_after` 0, not the default) the compaction so wrote 30% more with commits of 100 blocks.

From 5.7: a listing with attributes and `rm -r` of a large directory visit the inodes in random order, and each miss fetches a whole segment ([figures](benchmark.md#directories)). With metadata in segments of its own, the inode tree of a million files (about 0.3 GB, calculated) should fit into the cache. Measured after 5.6: with the default cache the attributes cost about half as many requests, reading the data some more, and a small cache gains little. Each request still fetches a whole segment of nodes for one of them.

### 5.7 Directory records with a name hash (M)

*Merged.* The [record](storage-layout.md#the-directory-record), [how names are found and listed](architecture.md#names-in-a-directory), the [sizes and times](benchmark.md#directories); the code: core/engine/dirs.rs. The cookie of READDIR is the place of the entry already here, not only in 5.8: entries are no longer in the order of their names, so the old cookie, a position, would have skipped more than before.

Why it is so:

- *SipHash-2-4* of our own, 50 lines: clients see cookies, so a hash without a secret key, or a weak one, could be attacked. The hasher of the standard library is either deprecated or not promised to stay the same.
- *63 bits*: Linux keeps the cookie in a signed offset, and refuses a seek to a negative one. Linux and macOS both make up `.` and `..` with the cookies 1 and 2.
- *The directory is in the hash*: a name has another place in each directory, and V4.5 can use numbers that are no inodes.
- *No other version of the manifest*: one without the key is refused by its missing section.

Known limits: files of a large directory are in random order for whoever follows a listing; the remedies are under 5.6 and 5.8, and [question 28](plan.md#owner-decisions) asks whether that is enough. Names of more than 210 bytes take as much room as before, or half as much more if they are not made in order. Many creates in one huge directory change a place each, so a commit writes more than before if the names are ascending ([measured](benchmark.md#directories)). The tests cannot choose the key of a volume outside of the engine, so the shape of its trees differs from run to run; tests that compare two volumes copy one (`common::copy_of`). The key cannot be changed. Whoever can read the bucket or the image can read the key; it protects speed, not data.

### 5.8 READDIR continues by name hash (S)

Listing one million names is quadratic, and entries can be skipped when others change the directory.

server/readdir.rs, core/engine/dirs.rs. 5.7 did the larger part: the cookie is the place of the entry, and a page starts there. One page of names and attributes is read under one lock. What is left:

- Tests with the kernel client: `seekdir` and `telldir` with cookies above 2³² and near 2⁶³, also in a 32-bit program; `rm -rf` and `find -delete` on 100,000 files while a second host lists them; no "readdir loop" in the kernel log; a listing across a move and a failover.
- One million names over NFS, with the same work for each page.
- Read no inode if the client asks only for what the directory record has (the number and the type of the file). `read_page` reads the inode of every entry today, so a plain `ls` of a large directory pays for random reads too ([figures](benchmark.md#directories)). And set a limit of segments fetched per page.
- macOS keeps cookies as unsigned 64 bits. A `seekdir` there was not tried.

### 5.9 Extents of several blocks (1 of 2): all readers accept them (M)

*Merged.* What is stored, and its rules: [storage-layout.md](storage-layout.md#extents). The code: `Extent` in core/engine/mod.rs; `extent_at`, `split_extent` and `remove_extents_from` in core/engine/files.rs.

Everything that reads or changes a file accepts extents of several blocks. Before 5.10 nothing but tests wrote them, and 1 TiB needed 268 million.

Why it is so:

- *Entries of up to 4 blocks that stand alone*, instead of runs of 16 with more entries behind them: one key finds a block, and nothing has to keep several entries together. A file of one block costs what it cost before. The room comes from the padding of the child pointers, 3 bytes of the offset and 2 bits of the block number, so a node still has up to 83 keys. Eight blocks would need entries of 64 bytes, and a third more nodes for small files.
- *A window of 4 blocks*: a lookup is one step down the tree, and a write touches the neighbours in its window only.
- *One checksum per block*: a read or an overwrite of one block needs no other.
- *Data blocks instead of entries* in the superblock, the manifest and the records of snapshots: `Fs::file_blocks`. check() compares them.

Notes for what comes next:

- Calls for tests: `Fs::debug_join_extents(most)` joins what is already written. It stays useful after 5.10, because it makes extents of every length at any place. The tests are in core/engine/runs.rs; the models of snapshots, replays and a full disk, the sweeps with failing reads and the backup tests join too.
- `foresee` lists the blocks of a write, and a read scans them, not their windows. The entry before a key is on the way to the key, and so is the place behind it, so a split needs no more. With windows a few percent of the small reads and writes would fetch one more leaf. The writer of 5.10 needs no window either: what it may join ends just before its first block.
- Taking it out again: [5.10](#510-extents-of-several-blocks-2-of-2-writers-create-them-m) alone by its writer. 5.9 too: the two codecs, `CHILD_SIZE`, `extent_at` and the versions, before the freeze.

Known limits: a delete reads every leaf of the extent tree until 5.11. Volumes and images of the version before are refused.

### 5.10 Extents of several blocks (2 of 2): writers create them (M)

*Merged*, and [5.22a](#522-scale-gate-on-the-final-format-m) decides whether it stays. What a write makes: [storage-layout.md](storage-layout.md#what-a-write-and-a-commit-store); figures: [benchmark.md](benchmark.md#extents). The code: `plan_write`, `write_blocks` and `point_run` in core/engine/files.rs, `BTree::replace_range`, and `alloc_run` in core/space.rs.

About 4 times fewer entries for sequential files.

The rule: keep 5.10 only if sequential volumes need at least 2.5 times fewer bytes of extent nodes, and volumes of small files and with random overwrites at most 5% more; otherwise remove it before the freeze. 5.9 may stay then, because it costs no stored byte. With a volume in memory it is met: 4.0 times fewer, as many with files of one block, and never more with random overwrites (`nodes_of_the_extent_tree` in core/engine/runs.rs checks it at a small size).

Why it is so:

- *One piece, one change of the tree*: the blocks of a window that need a new place are allocated first, in a row, then the tree changes once, then the content is written. `replace_range` allocates all its nodes before the first change. Single inserts and removals would need steps back, and a removal takes space too, so these could fail on a full disk and leave blocks that nothing refers to.
- *A block that may change in place stays in place*, also if all of its window is written: a new place would waste one that is uploaded.
- *Only the extent directly before is made longer*, and only if the numbers follow each other. In a volume they rise, so none can follow on the other side. Nothing copies blocks to make longer extents.
- *At the end of a segment* the shorter extent is taken, and the rest is a piece of its own.
- *Kept back on a full disk* (`tree_reserve`): one block more per level of the extent tree, since a piece may take three nodes per level.

Notes for what comes next:

- Tests: `Fs::debug_longest_extent(1)` lets writes make one extent per block, as before 5.10. That is also how 5.22a compares, and how a test gets a tree of three levels. It is no option and not stored.
- Taking it out: revert the two commits with the writer and its figures; `replace_range`, `Step::Join` and `alloc_run` have no other user yet. As a first step let `Fs::longest` begin at 1. Volumes that were written meanwhile stay readable because of 5.9.
- `Step::Join` stands for the fewest entries there can be after the change, one, so the look-ahead finds all neighbours. If a segment ends in the middle of a large write, the tree gets one entry more than that, and a later window of the same write might need another neighbour. Then it is read under the lock and counted as late. No test met it.

Known limits: nothing joins extents that random overwrites took apart, but a write over the whole window. An image takes consecutive blocks only where they happen to be free. Nothing was measured on a store, or with more than 1 GiB.

### 5.11 Large deletes in batches (M)

Deleting a 100 GiB file blocks the volume for minutes today.

core/engine/{files,commit}.rs. The unlink has its record as today (3.35), and the batches are `Logged::Invisible`: they may change no change value and no inode. Move the inode to an orphan list in one commit, free at most 64,000 blocks per commit, resume after a crash. Agree with the open-file rules of 4.4. Space is reported free only when it is.

From 3.31: `BTree::remove_range` changes only a few tree nodes, but reads every node that it drops, and its caller keeps the numbers of all freed blocks in memory. Clients still get NFS4ERR_NOSPC while freed blocks wait for the second commit. Files that lost their name before 3.31 are reported by check() and not repaired: `churnfs-fsck --reclaim` does not free their blocks, since the extent tree still refers to them.

From 3.18: a commit frees at least as many pieces as the one before queued, so at 64,000 scattered blocks per commit nothing piles up, and no commit frees more than about 68,000 pieces. Until this item limits what a commit queues, a second large deletion right after a first one frees the first in a single commit. The limit counts pieces and not pages of the segment table, although the pages are what a merge costs: a file of 100 GiB whose blocks alternate with live ones has 13 million pieces and takes some 460 commits with about 13 MB of ranges each on average, 6 GB in all (calculated). Better limit the pages that are touched, or keep the ranges out of the manifest.

From 3.22: with batches of limited size a delete never needs more blocks than one request may fetch. Then `MAX_BLOCKS` in wanted.rs, `Wanted::is_full` and the lock for large changes in slot.rs (`large_change`) go away.

From V4.2: a change that finds out only after its first step that a tree node is missing still ends the process with exit status 4, as it does for a damaged one. That can happen to a delete with more blocks than one request may fetch, after 128 rounds, and for a block that was not foreseen. With batches the first case goes away.

From 5.9: a batch may end inside an extent. Count blocks, not entries, and end at the end of an entry; `remove_extents_from` can cut only at the front of what goes. `Fs::file_blocks` falls with each batch.

From 5.10: files written in order have up to 4 times fewer leaves to read. `BTree::replace_range` removes a range and puts up to three entries there in one step, for instance the rest of an extent that a batch ends in.

*Local log*: the record is the unlink. The batches are internal work without a record and run again after a replay from the orphan list.

### 5.12 Streaming check (M)

fsck needs about 14 GB of memory per TiB today, and every crash test and restore runs it.

core/engine/check.rs, fsck. One walk, a 512-bit map per segment (34 MB per TiB), compared with the segment table and pack counts. Read only the headers of old manifests.

From 5.9: all blocks of an extent are in one segment, so one map gets its bits at once. Compare `file_blocks`, and the data blocks of each snapshot, as the walk goes. Until then check() holds all extents in memory.

### 5.13 Backup and verify (M)

There is no second copy of an S3 volume today, and a nightly copy must cost what changed.

New object/backup.rs, backup binary. Storage-ops 9, also copying table pages and packs. The destination is bound to one volume uuid by conditional create and records the last complete generation. The next run compares the source table with the destination's copy of the last one, skips pages with the same key, and copies only new objects. Existing objects are checked by size and checksum only when resuming an interrupted run and in the separate verify command. Parallel copy with a renewed pin; manifest last. Test: a second backup after a one-file change uses the same number of requests at 1 GiB and at 100 GiB equivalent. Refuse to back up a branch: its inherited segments are under the parent's prefix. Copying them can come later.

From 3.16: `TableRoot::differing_pages` names the pages to copy, but not those of the retired list. The manifest of the copy must have the root from `TableRoot::for_copy`, or commits on the restored volume stop when that list grows. Deleting an object that the copy never had must be no error.

*Local log*: a backup copies a manifest, so it has what was in the bucket, and lacks the last second of a busy volume at `local`. A backup that is to hold everything confirmed so far starts with a snapshot through the owner (V3.4; if that is not merged yet, the document says so). The copy has no mark and no section `loss`, because its history is another one.

### 5.14 Restore (M)

The go decision depends on a tested restore.

object/backup.rs, binary. Into an empty prefix under a new uuid. Test between two RustFS instances, since one bucket on one disk is no backup.

From 4.23: the `change` of the root directory is the generation of the junction table. If that comes back from a backup, the same number can return with other junctions, and a client that has seen it keeps the old names. So say in the manual: mount again after a restore.

*Local log*: a restored volume has a new uuid and no mark, so no log on any node fits it.

From 5.7: it keeps the `name_key` of the original, although its uuid is new. With another key no name is found, and only `churnfs-fsck` shows it. The test looks files up by name.

Fork entries (V4.5) in the restored volume lead to the forks of the original. So the restore takes them out before the volume is used, in batches, and touches neither those forks nor their decision objects. Test: a restored volume with entries, and the forks of the original still work.

### 5.15 Fuzz the object decoders (S)

New formats arrive in 3.16 to 5.11.

fuzz/, nightly.yml. Manifest, table pages, packs, cluster logs, members and sessions, moved state. Keep the corpus.

*Local log*: the frames and records of 3.34 and 3.35 belong to the corpus. They come from the local disk, but a damaged one must not do harm.

From 5.9: `decode_node_bytes` in core/store.rs reads nodes as those of the extent tree too. The corpus needs some with extents of 1 to 4 blocks.

### 5.16 Server image and systemd unit (M)

*Merged.*

The trial needs a supervised, repeatable install.

deploy/, pr.yml. Storage-ops 13. Publishing an image to a registry waits for the owner.

As built: how to run it, and what signals and exit codes mean, is in [deploy/README.md](../deploy/README.md). `deploy/check.sh` is the test, on GitHub and in a virtual machine of its own. `nfs/tests/deploy_files.rs` ties the stop time of both files (90 s) to the limits in the code: 30 s for requests, 30 s for the last commit, 8 s to judge what is left in the log, 5 s to close it, 16 s for the last beat. tini is process 1 of the image, because the server has no handler for a signal before it serves. The image has every program but `churnfs-ds`, by a pattern. No program has `--version`; the image has a label with the revision, if the build is given one. Notes for what comes next:

- 3.37 (done): the log of a server is in `StateDirectory=churnfs/%i` of the unit, which is the default path of `--log-dir`, and in one named volume for each server in the example. The `ENTRYPOINT` ends with `--log-dir none`; of this option alone the last value counts (`last_wins` of `Options::parse`), and any other one given twice is an error. deploy_files.rs adds up the limits of a stop. The sum is over 88 s, so a new step needs a longer stop time in both files: add it there.
- 3.36: the unit lets the server read `boot_id`. Do not add `ProcSubset=pid`, which hides it.
- 3.38: `churnfs-log` gets into the image by itself.
- 4.14, 4.21: status 4 ends a node with all its volumes, and the unit keeps it down. Docker restarts it, since it cannot tell codes apart. Change the unit and the table in deploy/README.md together with the code. The new order of a stop in 4.21 belongs in the sum of deploy_files.rs as well.
- 5.19: deploy/README.md says under "Upgrade" that no two versions may run side by side.
- K1 and K2: the private key of a node goes into `/etc/churnfs`, beside the env file. Only root can read that one; the key has to be readable for the server's user.

### 5.17 Crash tests with several volumes in the cluster, in process (S)

*Merged.*

Failover must be tested before one node serves several volumes.

nfs/tests/p71 helpers. Crash, controller crash, unreadable manifest, non-zero grace.

As built: nfs/tests/p95_cluster_crashes.rs, on the helpers in tests/common/nodes.rs. A `Rig` is a cluster that runs by itself on a store in memory. `kill`, `cut`, `heal` and `start` act on a node, `spoiled` on objects, and `Line::hold` stops a node at the create of a manifest. `write_all` starts clients that write into every volume; `Ledger::check` ends the test and compares what was confirmed with what clients and the store have. New crash tests should use them:

- 4.14: `RigOptions::volumes_per_node` is the limit of each node. `owners`, `serving` and `until_taken` work per volume, and `Rig::spares` means nodes without any volume. `stop_cleanly` does what the binary does after a move; then `start` the node again. `assert_unhurt` takes a lost volume for a lost lease; 4.14 has to tell them apart.
- 6.x: `Rig::connect` finds the owner as a client does. Locks and reclaims are in `grace_after_a_takeover`.
- Wait with `Rig::until`, never for a fixed time. Prove that what the test is about happened, and with `Others::went_on` that the other volumes were served meanwhile.

With `GcPolicy::eager`, which the rig uses, an owner reads its last manifest after every commit and gives the volume up if it is gone. By default it does so only after a commit that took over 5 minutes.

*Local log*: these are tests of `s3`, and say so. `RigOptions::level` says what `Ledger` accepts after a crash ([3.39](#339-fault-tests-of-the-two-levels-m)). With `RigOptions::logs` each node has a log and answers from it, so set the level too.

### 5.18 Versioning runbook; fsck names lost objects (S)

An operator cannot act on a segment number.

docs/object-operations.md, fsck, object/gc.rs. The AWS policy examples are marked untested.

*Local log*: the runbook says in plain words what a takeover loses at `local`, how to see that it may have (`loss` in the admin port), what to do then (restart the programs, or go back to a checkpoint), when to choose `s3`, that the disk of the log should have protection against power loss, that a node is best started again on its disk within 15 s, how to read a tail that was kept, that a log of a machine set back to an earlier state loses changes, the three ways out if the log is gone ([architecture.md](architecture.md#a-server-without-its-log)), that a build is replaced and `--log-dir` is changed only after a clean stop, and after a crash only after one more start and stop, and that a copy of a running machine must never run.

### 5.19 Format freeze, upgrade rule and stored test volumes (S)

After this, a format change needs a migration.

Tests and docs. Merges only after 5.22 passes, and after 5.14 and 5.15, since a restore and the fuzzing can still find a fault in a format. Before it, decide whether a commit stores the last reply of each client (6.6), since that is a format. Decide also whether tree leaves become larger (core/store.rs): a leaf of the directory tree has 16 unused bytes per entry (5.7), and a full leaf of the extent tree uses 2,988 of 4,064 bytes (5.9): with up to 112 entries in a leaf it would need about a quarter fewer nodes again (calculated). Inner nodes have room for one more inode and name too since 5.9, so T could be 14 and 24 (core/engine/mod.rs). And [question 28](plan.md#owner-decisions), the order of listings, needs its answer: a second key for it would be a format too. Stop all, upgrade, start. A stored volume, logs and heartbeat of the frozen version must open in every later build. No format item may merge after this without migration code. No **F** step may be missing (owner, 2026-12-30). The stored volumes include a released one, one released with a successor, one with snapshots, one with a level and an expiry, one with the mark of a log together with that log directory, one that reports a loss, and one with a junction inode. For forks: a parent with one name that was never used, one that is used, one that is being removed, and a slot that became free; the used fork; a checkpoint made by mkdir; a volume with all settings of 5.20; a parent and a fork with allowances that a test tool wrote; and a log with the record of a new name.

*Access* (K3): rights on volumes come after the freeze, as a section of the manifest of their own that a build which does not know it must refuse (`TAG_READ_CRITICAL`). So no field for them is stored now. Three tests make sure that this works later: a volume with an unknown section of that kind is not served; nor is a fork whose parent or grandparent has one (V4.7); an unknown line with `!` in the control log stops a node from serving (4.16). New sections, kinds of records and objects may come after the freeze without migration code, if stored data without them keeps its meaning.

### 5.20 Settings per volume: snapshot policy, durability, expiry **F** (M)

Is V3.5. Safe only after 5.1 to 5.3, and after V2.2 and V3.4.

nfs/snapshot_sched.rs, nfs/slot.rs, object/manifest.rs, binary. The policy is stored in the volume, with a default for the cluster, instead of a server flag. With 250,000 open volumes the scheduler keeps a queue by due time. A volume enters it with the first change after its last snapshot, or when its oldest snapshot expires; an unchanged one is not in it. The scheduler works on open volumes only, while their gate is open, with spread start times, and skips a volume that did not change. A closed volume is never opened for it; a snapshot that was due is made at the next open, before the first write.

The same place in the volume holds two more settings, so that they come before the freeze (5.19): the level, `local` or `s3` (V2.9) and an expiry of the volume (V4.12). The record of a snapshot gets an expiry too. And for what is made with mkdir ([design](volume-scale-design.md#checkpoints-and-forks-through-the-mount)): the number and the expiry of checkpoints made with mkdir, the size and the expiry of new forks, and whether rmdir may remove a used fork. A volume that is not a fork also has the two limits of its [tree](volume-scale-design.md#limits-for-a-whole-tree), bytes and forks (decision 25). On a fork the command refuses them and names the volume that has them. Any volume can have a third setting, also only on the admin port: the most bytes and names that each of its forks may hold, with everything below it. None by default. It is not passed on. All settings are in one section of the manifest (object/manifest.rs), so that they can be read without opening the volume. A build that does not know a setting keeps it. A fork takes size, level and the settings for mkdir from its parent, and the expiry that the parent has for forks; not the parent's own expiry, or its schedule. V4.11 can give another size, level and expiry. Beside them the manifest has the first day on which an unused name expires, and the allowance: bytes and names that the volume holds, those that it has handed out, the names in use, the first portion of the tree, the number of its last "less" and the last one that its parent knows. This item stores, shows and changes them by command; V2.9, V4.13, V4.12 and V4.15 act on them. Merges after V4.6, which changes the same file. Until V2.9 a volume set to `s3`, or to a level that the build does not know, is served at `s3` whatever the option of the node says: that much belongs to this item, so that a setting never promises more than the server keeps. Until V4.13 the command refuses a limit of forks, and until V4.15 one of bytes and the one for each fork, and says why. Until V4.12 no volume is removed.

*Local log*: a scheduled snapshot is a barrier: for the length of one commit, replies of that volume wait for the bucket. With a snapshot every minute on many busy volumes that shows in the latency; measure it here, and give snapshots a record of their own if it is more than 1% of the replies.

*Access*: rights are not among these settings, because a build that does not know a setting keeps it and goes on. They get a section that an old build refuses (5.19).

### 5.21 Kernel-client crash tests with several volumes per node (M)

The trial gate.

e2e. Testing 5: kill, pause, cut from the store, kill the controller, with two or more volumes on the killed node.

*Local log*: every kill runs in three forms: start again on the same disk within 10 s (nothing lost at either level, no takeover), start again after the takeover (nothing replayed, the tail is listed), and no return. Volumes of both levels on each node. Add a power cut of the VM, which alone shows that the sync is real. A cut from the store for 12 s and for 20 s. The ledger judges each volume by its level.

### 5.22 Scale gate on the final format (M)

The draft measured only before most format changes. A bad page or record size found later would need a migration.

- **5.22a**: the table for one volume, at level `local` too. After 4.19, 5.8, 5.12, 5.13 and V5.2. Run it as soon as these are merged. It decides whether [5.10](#510-extents-of-several-blocks-2-of-2-writers-create-them-m) stays; 5.9 alone costs no stored byte. To compare, `Fs::debug_longest_extent(1)` writes as before 5.10, but only a test can call it. Its figures for `ls -l` and `rm -r` of a large directory go to the owner with question 28.
- **5.22b**: the density run, creating and opening a branch, aged volumes with branches, and each row of 5.22a that a later change of the format touches. After 4.17, 5.20 and V4.8, which checks volumes with branches. Also 100,000 empty volumes: whether RustFS takes that many directories under `vol/`, and how S3 spreads them, is not measured (V5.1).

object and core scale tests, e2e, docs/benchmark.md. The whole 'one volume' target table: synthetic 1 and 10 TiB tables, 10 million files, a 50-100 GB fill and one million files on RustFS, takeover with a snapshot, and the 80,000-file unpack compared with 3.28, at the same level and with the same number of clients; the one million files need many clients at once too. A clean streaming check on aged volumes with snapshots. A miss is fixed before 5.19. Also: creating a snapshot and a branch at two sizes, and opening a branch. And the density run of 4.17 with 50,000 open volumes on RustFS, so that a surprise comes before the freeze.

*Local log*: the unpack is compared at the level and with the number of clients of 3.28. The takeover of a filled volume runs at `local` under load and reports its loss.

From 5.2: also delete a snapshot whose blocks were overwritten one by one at random. A commit frees only 16 MiB of it (4,096 rows), so 1 TiB takes 65,536 commits, which is hours (calculated, not measured). Decide here whether that is enough.

### 5.23 Remove etcd (M)

*Merged.*

Decided by the owner on 2026-12-31: both S3 and RustFS support logs in the bucket, and a second home for the logs is one more format to freeze and to test. It went completely, without a transition: no deprecated option, and no tool that moves a volume out of etcd. Only test data existed.

- `CasLog` (caslog.rs) is one type for the three kinds of logs, without a choice of backend. `CHURNFS_S3_CONDITIONAL=0` and the fallbacks for stores without ETag or `If-Match` went too. The calls of the `Bucket` trait that return an ETag are required: a wrapper in a test passes on what it does not change with `pass_on!`.
- Each program that opens a bucket refuses `CHURNFS_ETCD` and `CHURNFS_S3_CONDITIONAL=0` (uri.rs). tests/no_etcd.rs keeps etcd out of everything but that refusal, its tests and the documents history.md, plan.md and plan-items.md.
- [The check of the store](architecture.md#the-check-of-the-store) runs once per process (store_check.rs). It is not repeated for a volume that is opened later in the same bucket. A server that serves volumes of several buckets has to call it for each.

### V3.4 Create, list and delete snapshots through the cluster **F** (M)

*Merged.*

On an object volume a snapshot cannot be made or deleted by hand today: churnfs-snapshot opens a path only.

nfs/server/admin.rs, nfs/slot.rs, core/engine/snapshots.rs, snapshot binary. After 5.1 and 5.2. Any node accepts the call, with the token of /move, and forwards it to the owner. The caller chooses an ID, so a retry makes no second snapshot.

The snapshot gets in the free bytes of its first companion record (5.1): who made it (schedule, admin, mkdir), the user ID, a hash of the call or of the caller's ID, an expiry, the number of its forks, and the change value of its directory below `.branches`. All of it now, because V3.7 and V4.5 need it and the format freezes.

*Local log*: the call is answered when the commit with the snapshot is in the bucket, at both levels. Everything confirmed before the call is in it. While that commit is under way, later changes of the volume wait for it (a barrier), so a client sees one reply that is slower. Test: call, answer, kill the owner and its disk; the snapshot is there and complete.

As built: [how a call works and its limits](architecture.md#snapshots-by-a-call), [the record](storage-layout.md#companion-records). Notes for what comes next:

- `stored` in server/snapshots.rs asks for the commit with the last change of the snapshots (`Fs::ticket_for_snapshots`). That means the bucket at every level, and the log never answers it: `a_snapshot_is_there_without_the_log` in nfs/tests/p99_log_replies.rs.
- V3.7: `Fs::snapshot_make` inside `Session::change`, with `MadeBy::Mkdir`, the user ID and the hash of the call as the ID. Then the reply waits as others do, for the bucket, with `Fs::ticket_for_snapshots`. `snapshot_make` finds a snapshot with the same ID however old it is, and the hash counts for ten minutes: if `new` is false, read `origin.made` with `snapshot_info` in the same closure, and answer EXIST after that time. `is_scheduled` (snapshot_sched.rs) has the names that only the schedule may use. To look a name up reads the records of all snapshots; the limit of 100 checkpoints keeps that small.
- Whatever changes the record of a snapshot calls `snapshots_changed`, as the calls for forks do, or an answer does not wait for the change. A snapshot with forks is refused by `begin_deletion`, and the schedule steps over it.
- V4.12 and 5.20: the record has an expiry, and the call refuses the parameter `expiry` until something acts on it.
- 4.16: a closed volume gets 503, since no node serves it. The call has to open it.
- K6: TLS goes into admin_client.rs.
- Tests: nfs/tests/p100_cluster_snapshots.rs.

### V3.7 Checkpoint by mkdir (M)

An agent in a sandbox cannot use the admin port, but it can run `mkdir .snapshots/before-test` (decision 21).

server/{mod,ops_names}.rs, e2e. After V3.4 and 4.5. Names, errors and rights are in the [design](volume-scale-design.md#checkpoints-and-forks-through-the-mount). CREATE calls the function of V3.4, and the reply waits for the bucket at both levels, without holding up its connection. The change value of the directory goes with the reply, before and after. rmdir removes a checkpoint that mkdir made, and no other. Until V4.13 the limits are fixed: 100 checkpoints, one per second, 10 at once, counted without a timer.

The hash of the call must not use the random key of the reply cache (`drc.rs`), which is lost with the process: Linux repeats a call without a reply with the same number ([L1](#answers-of-411a)). It counts for ten minutes. Until V4.7 a CREATE that gets DELAY after a failover may end with "File exists" for its own checkpoint.

Also repairs `check_fh`: it loads the list of all snapshots for every handle into one. Look the record up instead.

Tests: a kernel client makes, reads and removes one; `mkdir -p`; a name that was looked up before it existed; every error; a kill at each request of the commit, then the same call again; a checkpoint of a busy volume does not delay a read on the same connection.

### V4.2 A missing segment is an error that names the object (S)

*Merged.* What happens then: [architecture.md](architecture.md#when-an-object-is-missing).

The segment device returns zeros for a missing object today. The checksum then fails and hides the cause. Branches make this case possible in normal operation.

object/segment.rs. A hole still reads as zeros.

From 3.21: a request fetches blocks without the lock (`Session::look`), so a block can be freed and its segment deleted before it is fetched. That gives zeros today, which nobody uses. Once it is an error, the request must not end with it, but run again first and fail only if it still wants the same block.

### V4.3 Branches: lineage in the manifest **F** (M)

*Merged.*

A branch reads its parent's segments and never writes or deletes them.

object/{manifest,volume,segment}.rs, core/{space,volume}.rs. After 3.17, 5.1, 5.3, 5.4 and V4.2, and after V5.1, since the lineage names volumes by their uuid. Blocks below the snapshot's boundary are in the parent, the rest in the branch; each range names its volume, so a branch of a branch reads without a chain. The format must also allow an inherited number to be located in the branch itself, which V4.9 needs, and the entry of the direct parent has the key of the fork entry (V4.5). Freeing an inherited block only lowers a counter. That counter starts with the nodes and data blocks of the snapshot's record (5.1), is in the manifest, and falls when the last use in the branch ends, its own snapshots included. After a detach it is 0, although the numbers are still below the boundary. All blocks of an extent are in one segment (5.9), so one look at its first block says whether it is inherited, but the counter falls by the number of blocks that go. The length of the extent tree of a branch is the data blocks of the record. The segment cache is keyed by the volume that wrote the segment. Read-critical tag, so an old build refuses it.

As built: the format is in [storage-layout.md](storage-layout.md#the-lineage-of-a-branch), how it works in [architecture.md](architecture.md#branches-of-a-snapshot), the code in object/lineage.rs and `SegmentDevice::location`. `Manifest::branch_of` makes manifest 1. Notes for what comes next:

- V4.4: a server refuses a branch (`not_a_branch` in object/volume.rs, called by `open_volume_with`, by the search for the owner in liveness.rs, and by replica.rs). Tests and tools open one with session 0. Until then a server must not call `first_use` either, which does not refuse.
- V4.4: `Origin::newest_after(ticket)` reads the newest manifest by a read that began after the one with that number, and shares it. That is the second look: take `begun()` first, then look at what is remembered.
- V3.6 (rollback): the count of inherited blocks never rises. What a rollback brings back was held by a snapshot, so it was never taken off.
- V4.15: what a fork uses itself is `blocks_in_use` less `inherited`.
- Tests: object/tests/branches.rs, and both tests with random orders also run in a branch, each night with new seeds.

### V4.4 Branches: follow the parent's compaction (M)

The parent moves segments, the branch must find them.

object/{lineage,segment,volume}.rs. After V4.3 and 5.5. The branch looks up inherited segments in the table of the parent's newest manifest. On "not found" it reads that manifest again and retries once; then it is an error.

Since 5.5: `TableRoot::locate` on that table gives the object, the offset and the length of a segment (`Location`), also after several moves. No other index is needed, since segment numbers never change. The parent compacts by its own table, so its live map must count what its branches use (V4.3). A branch must not compact inherited segments: its searches start at its first own number.

A process keeps one copy of a parent's manifest and table pages for all its branches, not one per branch. Test: the first read in 100 branches of one snapshot on one node makes the requests to the parent's prefix only once.

From V4.3: that copy and the test are there (`Origin`, `many_branches_read_the_parent_once`). It is read again only for a later snapshot. This item adds the second look to `Origin`, also shared by all who miss something at the same time, and then takes out `not_a_branch` and its three calls. In tests/snapshot_boundary.rs the parent deletes nothing while its branch is read; let it compact and collect garbage then.

From V4.2, for V4.3 to V4.6:

- There is one error for a missing object and one test for it, `missing_object` in core/health.rs. It names the volume that reads (here the fork), the object with its full key, which shows the parent, and the block.
- `SegmentDevice::with_view` is the only place where "not found" leads to a second look. This item extends it: after a miss of an object of the parent, read the parent's newest manifest, look again if it is newer, and only then return the error.
- [Why a second miss means loss](architecture.md#reads-and-the-lock) holds for a fork only with that step, because the parent's compaction does not give the fork a new table. So V4.3 must not serve forks without this item, or must keep the parent's objects until it is there.
- Nothing is logged or counted before the second look and the second run of the request (`PatientDevice::read_blocks`; for a page that a commit misses, `sync_cycle`).
- A hole still reads as zeros. Below the first own segment of a fork there are none: a segment that no table has is an error, and so is a block that is not live in the table that has its segment (V4.3).
- Both of these are `InvalidData` and not a missing object (`SegmentDevice::inherited_lost`), so `with_view` does not take them for "not found". This item and V4.9 must make them lead to the second look too: an older copy of the table may be the reason.
- V4.8 can print `SegmentAudit::missing_objects`.

### V4.5 Branches: fork entry and first use **F** (L)

*Merged.*

A name that costs one record, and becomes a volume when somebody uses it.

New object/branch.rs, object/keys.rs, core/engine/snapshots.rs. After V4.3, 3.35, 5.7 (secret key for the hash of names), V3.4 (the record of a snapshot has the number of its forks) and 4.11a: the design stands, if the handle from CREATE never answers MOVED ([F1, F2, F9](#answers-of-411a)). The [entry](volume-scale-design.md#recording-a-fork) and the [first use](volume-scale-design.md#first-use-of-a-fork) are in the design. The order of its steps carries the safety; do not make them parallel. A volume with entries has a tag that older builds refuse.

- Fields of an entry, 124 bytes: version and flags 3, name 65, uuid 16, hash of the call 8, time 5, user ID 4, size and expiry 8, allowance 12, reserved 3. The time has whole seconds. The [allowance](volume-scale-design.md#limits-for-a-whole-tree) is bytes in MiB 4, names 4, and the number of the last "less" 4. It stays zero until V4.13.
- Everything that looks for snapshots must end below bit 62: `snap_records`, `snap_record`, `newest_boundary`, and the search for the newest one in `snapshot_delete`. Test each with entries present.
- Slots: the search wraps at the end of the snapshot's range. A slot that becomes free leaves a marker if the next one is in use; otherwise the markers directly before it go too. A new name takes a marker's slot only after the search has reached an empty one. Names and markers fill at most a quarter.
- The engine has "add" and "remove" for entries. Until V4.13 they have no record in the local log and are a barrier.

Tests: names with the same slot, added and removed in random order, against a model; the last slot of a snapshot; two nodes at the same first use; a crash at every request.

From V4.3: `Fs::begin_replay` refuses a branch that has made no commit of its own, since opening it makes the empty tree of snapshots, which counts as a change. So the first manifest of a fork must have no mark of a log, or the takeover stores that tree first.

From 5.7: the first manifest of a fork copies `name_key` of its parent, or no name in the inherited directories is found. The engine refuses a key of zeros, but a wrong one shows only in `churnfs-fsck`. The slots of entries use `siphash::name_hash` with a scope that is no inode, such as 2⁶³ plus the number of the snapshot.

*Local log*: a fork starts from a snapshot and an entry in the bucket, so it never needs the log of its parent's owner. It takes over neither mark nor `loss` from the parent. Its level comes from the call, otherwise from the parent; if the parent has none, from the node.

From V4.3: `Manifest::branch_of` makes manifest 1 and copies `name_key`. It takes the key of the entry (`entry_key` with the real slot) and the session of its owner, so this item can write it with a takeover in the same request, without a second manifest. It refuses a size that leaves no room to delete anything, unless that is the size of the parent: the call must say so. The first commit after the first use costs one segment and one manifest, also for a fork that is only read, since it stores the empty tree of snapshots; the [request table](volume-scale-design.md#first-use-of-a-fork) does not have them, and nobody waits for them. Until the entry is there nothing keeps the snapshot of a branch.

As built: the format is in [storage-layout.md](storage-layout.md#fork-entries), how it works in [architecture.md](architecture.md#branches-of-a-snapshot), the code in core/engine/forks.rs and object/branch.rs. Notes for what comes next:

- V4.4: `Waiter::gives_up` in liveness.rs takes a volume off the list of the session without the lock of that volume. Today no server waits for a fork. Once one does, it can take away the mark that a first use of the same fork in another thread has just set; after a crash the next process would not know the fork. So give up under `lock_volume`, or take away only a mark of one's own.
- V4.6: `Fs::fork_remove` only takes the entry away. Whoever calls it has the decision object in the bucket first: `decide` in object/branch.rs, with `Decision::Dropped`. Nothing deletes these objects yet. A first use that finds no entry in step 5 leaves manifest 1, and maybe a decision object made anew; the searches of 4.19 and 7.2 find them. Such a fork also stays on the session's list of volumes that nobody has open (`NodeLease::left`), and so in every beat, until the process ends: `give_left` answers `Stays` and the agent does not look again. Whoever removes its log takes it off that list too (`settle` in liveness/left.rs). A read-only open at manifest 1 (`open_volume_read_only`, replica.rs, `churnfs-fsck`) does not look for the entry: decide that here.
- V4.7: `first_use` takes a closure for the call to the owner of the parent. It holds the lock of the volume in this process meanwhile, so give the call a time limit, and answer `Asked::Later` after it. After `LastWord` it reads the parent once more, since a commit may have come between. `FirstUse::Dropped` means that the owner should be told. How many run at once is for the caller to limit.
- V4.12: `first_use` refuses an entry with an expiry. The due marker goes in before the decision object, and then that refusal goes.
- 5.20: `first_use` refuses an entry with a level or an allowance, until manifest 1 can store them.
- V4.13: `fork_add` finds its slot by the tree alone, so a replay finds the same one. It checks the size and the quarter of the slots, and no other limit: that of names, and that a fork has no forks, are for the caller. The same call has the same maker and hash, however old the entry is.
- Tests: names against a model in core/engine/forks.rs, each night with 2 million; object/tests/forks.rs. tests/common/forks.rs makes a fork in the usual way.

### V4.6 Branches: removing forks, snapshots and volumes **F** (M)

A wrong order here deletes data that a branch needs.

object/{branch,gc,manifest,volume}.rs. After V4.5 and V2.6a. The [order](volume-scale-design.md#removing-forks-snapshots-and-volumes) is in the design. A "deleted" manifest carries a read-critical tag. Whoever opens a branch whose newest manifest is number 1 checks the entry first. The search for orphans of 4.19 covers `forks/`, in the order that the design gives. Test all orders, with a creator that slept for two days; a creator and a remover that stall for 11 minutes while another node makes the fork and trims its log, with their sessions alive; an unknown outcome of the decision object; and a remover that had lost the volume.

A volume with forks cannot be removed, and the answer says how many there are (decision 13). The same holds for a fork with forks of its own. Names that were never used count. Test the race with mkdir, also with a name that is only in the log: either the name is refused or the removal.

From V5.1: who removes a volume takes its name away first (`names::release`, or the junction), then writes the "deleted" manifest. The other order would leave a name that leads to nothing. No command removes or renames a volume yet.

### V4.7 Forks are found and opened; command and admin call (L)

Without it nobody can reach a fork.

server/{admin,conn,exec,mod,ops_names,readdir,waiting}.rs, nfs/{ns_exec,slot}.rs, binary. After V4.6, V3.4, V2.2 and 4.16. Not in cluster.rs, which 6.3 changes at about the same time. `.branches`, the referral and its path are in the [design](volume-scale-design.md#checkpoints-and-forks-through-the-mount).

- A request that needs a volume which is being opened is put aside, and runs again from its first operation once the volume is served. So its connection goes on. That holds for the first use, and for a CREATE that arrives during an opening. It counts towards the 64 replies that may wait per connection. Beyond that, and after 5 s, the answer is DELAY. Everything in the compound before it must be reading.
- The location is the last owner that the node knows, otherwise a home node. A referral and the answer to mkdir carry the fsid of the fork and a `mounted_on_fileid` of its own (the key of the entry): Linux tells directories without a handle apart only by that ([F1](#answers-of-411a)).
- GETATTR with the handle that mkdir returned answers the same attributes as mkdir did, never MOVED, also after a restart, after a move of the parent and once the fork is used. Only the name is a referral ([F9](#answers-of-411a)). Without the entry, or with another uuid in it, it is STALE. Test: a fork made here, `stat`, `ls -l` of the directory above and `ls` of the fork after the attributes are old (`actimeo=1`), each also after a restart of the parent's node.
- The node that a client was referred to for a fork may not refer it on, or a `mount` command with the whole path fails ([R1](#answers-of-411a)).
- Recursive tools on `.branches` open every fork ([F3](#answers-of-411a)).
- A node that finds the decision object `dropped`, or no entry, tells the owner of the parent.
- `..` at the root of a fork is NOENT. `.volumes` is refused as the name of a volume.
- The command and the admin call add a name through the owner of the parent; of a live volume they make a snapshot first. Names of forks are not in the junction table.
- More than 16 ancestors are refused, and the error names V4.9 (detach): each ancestor costs 2 more requests at the first access and keeps its space while a descendant lives. The manifests of the ancestors are read in parallel.
- If the manifest of an ancestor has a section that this build does not know and must (`TAG_READ_CRITICAL`), the fork is not served either, also at its first use. Otherwise a build without rights would serve forks whose ancestor has a list (K3). Also when that is found later, by following the parent's compaction (V4.4).

Tests with a kernel client: a fork that lives on another node than its home, also in a `mount` command with the whole path; listing opens nothing; a first use while the owner of the parent is down, with the entry in the bucket and without (without: the parent is taken over, then "no such file"); the same with a parent that is closed; 64 first uses on one connection and a read.

*Local log*: a fork of a live volume contains everything that was confirmed before the call, since its snapshot waits for the bucket (V3.4). A first use needs the entry in the bucket: the owner commits once for all that wait.

From V5.1: until `/.volumes/...` is there, the path in the referral of a volume without a junction is `/<uuid>`, which no LOOKUP finds. Forks have no junction, so each handle of one counts as that of an unknown volume and shares 8 look-ups at once with invented handles (`MAX_STRANGERS` in ns_exec.rs). After a restart of a node with many forks in use, clients beyond that get DELAY. Replace the limit here, for example by one on look-ups that found no volume, or by a share per client.

### V4.8 Branches: check with lineage, and kill tests (M)

fsck, core/engine/check.rs, object tests, nightly.yml. After V4.6 and 5.12. Before the freeze, because a mistake in the lineage found later would need a migration. The check of a branch reads its one entry in the parent. The check of a parent compares its entries with one listing of `forks/`; to look into each fork as well costs a request for each, and needs an option.

From V4.3: the check of a branch compares only the number of inherited blocks with the trees. To do: each inherited block must be live in the table of the volume that has it. A commit refuses a block that it frees twice by the table, but an inherited one is in no table: freed by two commits, it lowers the count twice, and only the check finds that. The check of a parent knows nothing of its branches yet.

### V4.13 Fork by mkdir **F** (M)

`mkdir .branches/before-test/agent-7` gives agent 7 a writable volume that starts at that checkpoint (decision 21).

server/{mod,ops_names}.rs, core/engine/{snapshots,record}.rs, e2e. After V3.7, V4.7, 5.20 and 3.35. Merges before 5.19, because of the log record. CREATE adds an entry and nothing else; what it answers is in the [design](volume-scale-design.md#checkpoints-and-forks-through-the-mount).

- The entry gets a record in the local log, with its uuid and its slot: a new `Op` in core/engine/record.rs, kind 11. So at `local` mkdir waits for the log only. A build that meets a kind of record it does not know refuses the volume and keeps the records.
- The limits of 5.20 apply, for checkpoints too. An owner counts only its own names. A limit that is lowered removes nothing; new names get DQUOT. Replay counts, but never refuses.
- The first portion of bytes goes into the entry, its record and manifest 1, so that V4.15 changes no format. Until V4.15 nobody checks the bytes of a tree, and a fork of a fork is refused, with DQUOT for mkdir and an error for the command of V4.7. Tests that need one switch that off.
- Without a setting a volume may have 100 checkpoints and its tree 10,000 forks (decision 22).
- rmdir of a fork that was never used removes it (V4.6). That needs the decision object in the bucket first, then a record of its own in the log. One that was used is PERM until V4.12.
- The change value of the directory is stored with the snapshot (V3.4), so that opening the parent again does not move it.
- What the handle that CREATE returns answers later is in V4.7. A test with a kernel client that uses a fork at once does not show a mistake there: wait until the attributes are old.
- A name that another host adds unmounts a fork once ([F5](#answers-of-411a)), and a mkdir without a reply comes again with the same number ([L1](#answers-of-411a)).

Tests: 1,000 mkdirs from one kernel client at both levels, and 100 from each of three hosts at once; first use on another host than the one that made the name; mkdir, a kill of the owner before the commit, mkdir again: no volume with the first uuid exists; rmdir against the first use; a name in a fork is refused; replay at the limit.

### V5.1 The volume ID is the uuid **F** (S)

*Merged.*

A filehandle then leads to its volume without a table.

object/{keys,namespace,uri}.rs, mkfs. Names live in the junction table only, so commands take a name or a uuid. Existing test volumes are made anew.

### V5.2 Junction as an inode type, home in the manifest **F** (S)

core/engine/{mod,dirs,check}.rs, object/manifest.rs, fsck. After 3.19, 5.7 (the new directory records) and V5.1 (a volume is named by its uuid). The uuid of the target sits in unused bytes of the inode record. The home (namespace volume and inode of the junction) goes into the manifest for fs_locations. A fork without a junction has none. Only the format and the engine; V5.4 uses it. The type byte of a directory record (5.7) needs a new value, and fsck compares it with the inode.

## M6. Rely on failover

### 6.1 Readiness check that tells the truth (S)

A supervisor and an operator need to see a node that stopped serving.

server/admin.rs. Storage-ops 12. The reply has numbers and some examples, not a line for each of 250,000 volumes. The node is not ready if its lease, the store or its queues fail, or if more than 1% of its volumes, and at least one of them, are not served; the document says not to restart on that. A single unserved volume is a metric, and the admin port answers for a volume by name.

*Local log*: a node without a working log is ready, since it serves at `s3`, but slow. It says so as a warning with its own metric. The reply also has the age of the oldest unsaved change of the node and the number of volumes that may have lost changes at a takeover.

### 6.2 Refuse conflicting lock reclaims (M)

Two clients can both be granted an exclusive lock in the grace period.

nfs/state/{opens,locks}.rs. Uses the per-file index, so a reclaim is not a scan.

*Local log*: a volume that may have lost changes refuses every reclaim of a lock (4.10), so there is no conflict to look for.

From 4.7: `StateManager::lock` finds the conflict of a reclaim already and passes over it by one condition (`reclaim`).

From 4.10: `end_grace(volume)` ends a period early and counts as a complete one, so it also closes a loss. Call it only when every client that held something is back.

### 6.3 Check the target of a move (S)

A typo hands a volume to a node that does not exist.

nfs/cluster.rs. The target must be live and below its volume limit; checked again just before the hand-off.

### 6.4 Refuse I/O with an expired state ID (M)

A client that lost its lock can still overwrite the new holder's data.

nfs/state/*, server/{ops_read,ops_write}.rs. PS-14. Keep a bounded record of removed clients to tell EXPIRED from BAD_STATEID. Ships in count-only mode first and is switched on in 6.7.

From 4.2: CLOSE, LOCKU, OPEN_DOWNGRADE and LOCK already tell a state ID of another start (STALE) from one whose state is gone here (EXPIRED). CLOSE and OPEN_DOWNGRADE refuse an old sequence number with OLD_STATEID since 4.4; READ, WRITE and SETATTR do not look at it.

From 4.7: each lock names its open (`Lock::open`), and `Opens::for_lock` gives the modes of that, so the state ID of a lock leads to the modes too.

From 4.8: the state ID of a lock whose owner was released is EXPIRED, like that of an idle lock that was dropped.

From 4.9: `Op::Read`, `Op::Write` and `Op::SetAttr` have the state ID. They renew the lease by it and check nothing: not whether it is known (EXPIRED, STALE_STATEID or BAD_STATEID), nor its number (OLD_STATEID), its file, or the mode of its open (OPENMODE). Nor do they look at the special IDs in a grace period. To count first: `use_state` says None in `Session::keep_client` for a special ID and for one that nobody has here.

From 4.18, both reproduced: SETATTR with size 0 and a made-up state ID empties the file, and WRITE and SETATTR of the size ignore the DENY_WRITE of another client.

From 4.11a: what EXPIRED, BAD_STATEID and STALE_STATEID do to a program is in [L4](#answers-of-411a).

From 4.10: `missing_state` takes the volume, which READ, WRITE and SETATTR have from their filehandle.

### 6.5 Address per node that a survivor takes over (M)

A mounted client otherwise keeps calling a dead address. An address per volume, as planned before, means millions of addresses.

nfs/cluster.rs, object/namespace.rs, example hook. Each node has an address of its own. After its session is broken, a surviving node takes the address over and opens the volumes its new clients ask for, or refers them to others. The server listens on all addresses. Giving up an address starts when the node stops serving, uses no store call, and must finish within the margin or the process exits. After a pause, check the session and release before answering.

Density (decisions 17 and 18): the survivor may already be near its limits for volumes and connections. It opens what its new clients ask for by filehandle, and refers them only at a junction, or when it is full or draining. Test with two nodes that are both 80% full. Linux follows a referral for a volume it has mounted ([R2](#answers-of-411a)), with one connection for each ([R3](#answers-of-411a)). Two things to avoid: survivors that refer volumes of one host in a circle ([R6](#answers-of-411a)), and STALE_STATEID to a client that is known here ([L4](#answers-of-411a)).

From 4.20: test that thousands of clients connect to the survivor at once. The queue of the listener is short; macOS reset connections beyond about 128 at a time.

From 4.23: a client that is sent to a node that has just died waits there until that node answers again, for good if it never does. If the volume comes back to the first node meanwhile, the mount hangs (seen with Linux 6.8). Only an address that is taken over ends this. That is so too if the killed node is up again after seconds. And if its machine refuses the connection, as it does while the new process waits up to 15 s for its old session, the mount gives I/O errors for good (error 6 in the kernel log; seen each time in three tries). Until this item, a node could open a connection to the new owner before it names it, and answer DELAY if that fails; then the nodes must reach each other on the NFS port. Test it: the owner is killed, and a client follows a referral to it in the 15 s before its session is broken.

Also from 4.23: this item is the only cure for the [crash of the client's kernel](architecture.md#what-a-move-can-do-to-a-linux-client), since a client whose address stays does not move. It may also be what crashed the VM that our containers share, earlier. So test moves only in a VM of their own: `MOVES=30 deploy/check.sh`, several clients with several programs, and look for `Oops` in the kernel log as well as for `migration`. A planned move then has to take the address along too, which the text above plans only for a dead node. With IPv6 a mount is also lost if the client has requests on their way, because a node has no second address to name (`Session::own_place`).

Also from 4.23: when a directory changes, Linux looks up the volumes mounted in it again, and detaches the mount of each one that this node has begun or stopped to serve since the last time, because a referral has no filehandle ([what it does](architecture.md#what-a-move-can-do-to-a-linux-client)). For the root that happens only when a junction comes or goes, but for a directory of a volume (V5.2) or `.branches` ([F5](#answers-of-411a)) with every new name. So the answer to a LOOKUP must depend on the address and not on the process: a volume that belongs to another address than the one the client has come to is a referral, also if this node serves both. Then it changes only when a volume gets another address. Test with `deploy/check.sh`, which compares the mounts.

From 4.9: thousands of clients that register at once cost time that grows with the square of their number, because each SETCLIENTID looks at the leases of all clients, and RENEW, OPEN and LOCK at those of one of the 64 buckets. This was so before 4.9, which made each look several times slower. Measured on Linux with 4 CPUs on a busy machine: 0.5 ms for a SETCLIENTID with 20,000 clients, so 5 s of CPU until all are registered, or 10 s if they come to a node that has as many already, and 1.3 to 2.1 ms with 50,000. With 200,000, in another run, 8 to 10 ms, and 0.12 to 0.17 ms for an OPEN. Remedy: each bucket remembers the earliest end of a lease that its last scan saw, and is not scanned again before that; in a trial a SETCLIENTID then took 7 µs with any number of clients. The remembered time must be set back when a client is added, when a record gets the `Lease` of another one (4.10), and when a test shortens or ends leases (`set_lease`, `end_lease`). The trial did not do all of that, and `a_use_of_either_id_keeps_both` failed. `many_clients` in `open_state_scale` prints the times.

*Local log*: the survivor serves the volumes without the lost node's log, so this is the case in which `local` loses. If the dead node starts again within 15 s it keeps its session, its volumes and its address; the survivor must not take the address before the session is broken. Test both.

### 6.6 Record which clients held state (M)

Ends the grace period early for volumes nobody used, which matters when one node returns many volumes.

New nfs/state/clients_log.rs, object/keys.rs. One small object per volume, many clients per PUT; a client's first open waits for its batch. Refuses reclaims from unlisted clients. A session says whether its process writes such records. If it does, and there is no record of any epoch, nobody held state, so that a volume without opens costs no request. For that, an owner that starts a grace period, or gets state by a move, writes a record with the clients it knows of and the mark "grace not over" or "state unknown" before it serves, and if there was no record, before its takeover manifest, with a conditional create (a record left by a node that lost the takeover only costs a full grace period), and replaces or deletes it when the grace period ends. A record with such a mark, or one of an epoch before the previous owner's, means a full grace period; clients that it names may reclaim, and nobody is refused if the state was unknown. An unreadable record, or a session that does not say it, means unknown: full grace period and no refusals. End early only if a record written under the previous owner's epoch is empty and has no mark, or if there is no record in the sense above. Test two crashes in a row, the second during the grace period. Test: upgrade from the frozen format with a client that holds a lock.

From 3.27: a commit could also store the last reply of each client (4.0) or session slot (4.1) to a change that must not run twice. The next owner would then answer a repeated REMOVE or RENAME as the first one did, instead of `NOENT`. It belongs to the format, so decide before 5.19.

From 4.23: a clean stop has the same effect as a crash for requests that were done but not answered: the client sends them again to the next owner. A stop could send the answers of finished requests first and only then close the connections. That needs no format.

*Local log*: this record is for other nodes, so a client's first open waits for the bucket at both levels. Count what that costs a sandbox: one wait for each volume and client, not for each file.

From 4.10: a client that was away for a complete grace period can still reclaim in the one after the next crash, although others had its locks meanwhile (RFC 7530 §8.6.3). This record ends that.

### 6.7 Hard-mounted client through moves and crashes (M)

Nobody knows yet what a mounted Linux client does here.

e2e. Testing 6 and 7: open file, lock and appends across a planned move, a crash with return and a crash without. Includes one client using two volumes of one node, then moving one; a survivor that takes over the address of a dead node; a referral for a volume the client has already mounted; and a move to a node that already knows the client. If the kernel client rejects two IDs with one lease (4.10), that move uses a grace period instead. Also two volumes of one host that change places, and three that move in a circle over three nodes ([R6](#answers-of-411a)), and a move to a node that does not answer ([R5](#answers-of-411a)).

*Local log*: also with a takeover that loses changes: a writer that appends, a reader with cached pages and names of files that went back, a holder of a lock, a program in a directory that is gone. Write down what each one sees and correct [section 1](local-log-design.md#1-the-promise) and the table of section 5 of the log design. One point there is from memory: that a client takes a change value that went back for a change.

From 4.10, each from memory or from the code only: whether Linux sends the same verifier to two nodes, which is what joins its two IDs, or 0xff to drop its state; if not, set `grace_due` for the move of a mounted volume. Whether it goes on with both IDs at one node. After a move it may open a file again under the new ID while the open that came along stays, and its own older lock could then stand against it.

From 4.13, two cases in which a client loses what it could have kept. It is registered at a node and had a file open in a volume of another one, which crashed: its state ID is unknown here, and it gets `EXPIRED` instead of `STALE_STATEID`, which would make Linux repeat without an end ([L4](#answers-of-411a)). So it reclaims nothing in that volume, and its program gets an I/O error for a file it had locked. And a node starts again and has a volume back in which a client that only renews had files, while another volume of that client went elsewhere: it hears `STALE_CLIENTID` at once (`Session::sends_away`), and loses the files in the second one. Measure both.

### 6.8 Slow store and nightly kills with kernel clients (M)

False takeovers appear only with delay.

e2e. Testing 12: 80 ms with jitter, delay above the limit, resets, 2 MB/s.

*Local log*: with a slow store the distance between log and bucket grows. Measure age and size of it at 80 ms with jitter, at 1 s and at 5 s per request, and that replies change to waiting after 10 s and back again. Count takeovers that nobody wanted: each one loses confirmed data now.

### 6.9 Kill tests on an aged volume (M)

No long-running test reuses one volume.

object and nfs tests, nightly.yml. Testing 13 with compaction, packs, snapshots, large deletes and two or more volumes per process. Compares the live map with full reachability before each compaction round.

*Local log*: half of the volumes at `local`, half of the kills with a start on the same disk.

## M7. Millions of volumes, production

### 7.1 Opens and locks kept across a clean restart (M)

A rolling restart of nodes with many volumes would otherwise put all of them in grace.

nfs/cluster.rs, nfs/slot.rs. Delete the stored state if the hand-off commit fails.

Density (decision 17): not one object and one commit for each volume. The node writes the state of all its volumes into a few objects under its session, sorted by volume and with an index, and names them in the session object as an additional word, which older readers skip. Then it writes `stopped`. 1.2 million records are about 95 MB. A taker reads only the part of its volume. If the state is missing, or the volume was still in its grace period, a grace period follows as before.

*Local log*: this covers the planned restart. A crash still needs a grace period, although no change is lost. Opens in the log would remove it; that is in the backlog. `stopped` comes after the last commits, and the state files are in the bucket, not in the log, because another node may read them.

From 4.10: `VolumeState` has what the state of one volume is, with the word that its grace period was not over. Today a clean stop stores none, so the next owner runs a grace period.

### 7.2 Retiring a node, removing broken volumes, slow audit (M)

Broken volumes and old node IDs cannot be removed safely today.

New binary, object/namespace.rs, act() in cluster.rs. Nodes, forget, and removing a volume that does not open. Adding, renaming and removing volumes is V5.4. Forget refuses while a session of the node is not broken. The audit walks all volume prefixes slowly and lists volumes without a name and garbage of crashed owners. It also finds forks that were made and have no entry: their log has manifest 1 only, which the listing shows. Only for these it reads the manifest and the entry in the parent, and removes the fork if the entry or the parent is gone and the manifest is older than a day. It also deletes `forks/` objects below a volume that no longer exists. So it makes no request per volume beyond the listing.

From V5.1: `mkfs` makes a volume first and then its name, so a crash or a lost race leaves a volume without one. The audit compares `vol/` with `names/`, the junction table and the forks, and waits long enough for a create or a split that still runs (a split of a large tree takes hours). A directory below `vol/` that is no uuid is from an earlier version.

### 7.3 Every node follows namespace volumes; replicas keep their caches (M)

Each refresh throws away all cached data today.

object/{replica,segment}.rs, core/store.rs. Change only the segment map; write-once data stays valid. Load only changed table pages. Is V5.3. Also: a node follows a namespace volume only while its clients use it, checks once for a newer generation before it answers "no such name", writes no pins, and stops answering after 5 minutes without a successful check. If the last one is older than that, a missing next generation proves nothing, so list the log.

### 7.6 Read-only replicas in a cluster (M)

Lets many nodes serve reads of one volume.

nfs/{cluster,ns_exec,slot}.rs. A read-only slot under its own name, such as /b.ro, with several addresses in fs_locations. Never listed for the writable path.

*Access*: a replica has a record for its own volume and for its lineage, like an owner, so that changed rights reach it ([section 6](access-design.md#6-the-check) of the access design). Test: withdraw a right while the host reads from a replica; until K7 the replica is opened again for that.

### 7.7 Benchmark trends (M)

Notices regressions; speed is second priority, so it only reports at first.

e2e, bench crate. RustFS with 0 and 80 ms. Median of seven runs.

### 7.8 Client kernel matrix (S)

4.0 support is a build option in newer kernels.

e2e.yml. Runner images of different versions, plus the Colima kernel.

*Access*: also with `xprtsec=mtls`, for each pair of kernel (6.5 or newer) and ktls-utils that a supported distribution has. The server checks that the certificate really arrives. The document lists the pairs that work, and those that do not. One pair is known: [T1](#answers-of-411a). `e2e/client-questions.sh` asks each kernel the rest.

### 7.9 Cluster soak (M)

Shows that memory, objects and state stay bounded over days.

e2e/soak.sh. Three nodes at 1.5-2 GiB each with 3,000 volumes each, most of them at rest, some opening and closing all the time; two mounted clients; a kill, pause or move every hour. Samples memory, threads, objects, table and manifest size. Compares the live map with reachability. Fails if a container was killed for memory.

*Local log*: half of the volumes at each level. Of the kills, a third start again on the same disk, a third later and a third not at all. The size of the log, the age of the oldest unsaved change and the number of reported losses are samples of the soak; each reported loss must fit to a takeover, and each takeover under load at `local` must have one.

*Access*: one of the two clients mounts with TLS, and its key is changed once a day. The cluster is `closed`. A third host without a right tries all the time, and never gets anything.

### 7.10 Published limits and architecture update (S)

Users need measured limits, and what was only simulated must be marked.

docs/architecture.md, README, runbook.

*Local log*: publish the loss that was measured in takeovers (median and worst, in seconds) beside the time that a takeover takes.

*Access*: publish connections, memory and speed with TLS, and the time until a withdrawn right is gone on all nodes.

### V3.6 Roll a volume back to a snapshot (M)

An agent that went wrong returns to its last checkpoint without a new mount.

core/engine/snapshots.rs, nfs/{slot,server/admin}.rs, snapshot binary. After 5.3, V3.4 and V4.6. Object volumes only. One commit: the roots of the snapshot for inodes, names and extents become the live trees, with its counts (also `Fs::file_blocks`, from `data_blocks`) and usage, and its dead list is dropped. What the three old live trees used above the boundary is dead. The trees of snapshots and of dead lists do not go back: their nodes also lie above the boundary and stay live, even the record of this snapshot. Blocks that already wait as freed must not be freed again. The dead blocks are released in later commits of limited size (5.11), and go on after a crash. The next block, inode and snapshot numbers, the change counter and the allowance (V4.15) do **not** go back, or a handle or a cached page of a client could stand for another content. Later snapshots must go first: refuse if there are any, or remove them if the caller says so; one with a fork cannot go, also if that was never used, and then the caller forks the older checkpoint instead. Blocks of open segments above the boundary are dropped with it. This is the least necessary of the sandbox items, since a fork does the same under a new path.

Opens and locks refer to files that may be gone. Close the gate first and let the running requests end. Refuse during the grace period. Refuse if there are any opens or locks, or drop them if the caller says so. Keep the write verifier: a new one makes clients send their unstable writes of the abandoned state again, into the files as they were rolled back. Pages that a client has not sent yet arrive later all the same, so the processes must be stopped before a rollback that drops opens. Clients keep cached names and pages for some seconds; the kernel test shows what they see, and the documentation says to drop the caches or to mount again.

Tests: the model of 5.2 with rollbacks against full reachability; a crash at every request; a client with an old handle gets the old content or STALE, never another file.

*Local log*: the rollback is a barrier (it goes through `Fs::change`), and one commit, and the gate opens only when it is stored. Its manifest says that the log is used up to the newest `seq`; otherwise a crash right after it would replay the abandoned changes onto the checkpoint. That is the most dangerous case of this item: test a crash at every step with records on both sides of the rollback, with a step of `Sim` ([3.39](#339-fault-tests-of-the-two-levels-m)). The dead blocks are released as internal work without records.

### V4.15 Limits for a whole tree (L)

An operator limits the bytes and the number of forks of a volume with everything made from it (decision 25).

New nfs/allowance.rs, core/engine/{mod,files,snapshots}.rs, server/{admin,ops_names,ops_read}.rs, nfs/slot.rs, fsck. After V4.13. The [design](volume-scale-design.md#limits-for-a-whole-tree) has the portions, the order of the two commits and the errors. Not in the trial, which has no forks of volumes with real data.

- There is a second bound beside the size of the volume: own blocks and what was handed out, against the allowance. It is checked where the size is checked before a change begins (`check_space`, `alloc_data`), **never in the allocator**, so that no change that has begun and no commit can fail on it. `alloc_data` takes up to 4 blocks at once: near the allowance it takes fewer, as it does when few blocks are free, so that data that still fits is not refused. It holds for what makes the tree larger: data, new files, directories, links, symbolic links and attributes, a checkpoint, a new fork, and what is handed out. It does **not** hold for deleting, truncating to less, renaming, changing times and rights, removing a checkpoint or an entry, recording a "less", or for replay and compaction. Those look at the size only. The check says which bound was met, so that the error is right. Data stops early enough to delete, as today.
- "More" and "less" are calls between nodes like that of V3.4. Every answer that gives or confirms something waits for the bucket, whatever the level. Calls that wait are in one queue per node; a node has one request under way for each owner, for up to 1,000 volumes.
- A volume from before this item may use more than it holds. It asks first, and then counts as one whose limit was lowered.
- No entry gets more than the setting of its parent for each fork. A lowered one takes nothing back.
- The admin port shows for each volume what it uses, what its own objects take in the bucket, what it handed out and what is left; for the first volume also the limits; and on request the ten forks that hold most, from the entries, read in batches. A full tree writes a line to the log of the server, at most one an hour, and a metric counts such trees.
- `churnfs-fsck` compares the sum of the entries with the manifest, and with an option each fork with its entry: first the fork's manifest, then the parent's, or a "more" in between looks like an error.
- The default for bytes is ten times the size of the first volume, but at least 40 GiB (decision 22). The command refuses limits with less than 4 MiB for each allowed fork.

Tests: a simulation with random forks of forks, writes, deletions, closings and removals, crashes at every step, takeovers at both levels, and calls and answers that are lost, late, repeated or in the wrong order; among them a "less" that arrives with a "more" and is answered with "full", and the parent crashes before its commit. After each step data and names are within the limits, and no manifest in the bucket holds more than the entry of its fork. When all forks are gone, everything is back. Each rule switched off once, and the simulation must find it. Also a limit lowered below the use and raised again; a parent that is away; `rm`, and `rmdir` of a checkpoint and of a fork, in a volume that is far over its allowance, with the parent away; `df`; a million forks that stay below half their first portion, without one call; 1,000 that grow at the same time, with the requests and the commits of the parent counted; one workspace that writes and forks without end under a limit for each fork, and the others go on; how much is unused when a tree says that it is full.

*Local log*: a changed limit is answered when it is in the bucket. What is handed out is no record and no barrier. Replay may end above the allowance; the volume then asks before it gives anything back.

### V4.11 Checkpoint and fork in one call (M)

mkdir makes forks one after the other, at level `s3` about 20 per second, and needs a mount. An orchestrator wants a checkpoint and its forks at once.

nfs/server/admin.rs, nfs/slot.rs, binary. After V4.7, V4.13, V4.15, V2.2 and 4.16. The caller names the volume, the checkpoint and up to 1,000 new names. The owner makes the snapshot and the entries in one commit (for the local log a barrier, as every snapshot), the same entries as with mkdir (V4.13), and they appear under `.branches/<snapshot>`. For all of them the caller may give a level, an expiry and a size, which are in the entry and go into manifest 1. The size is the limit that a volume has already (`logical_size_blocks`), so a runaway sandbox gets NOSPC instead of filling the bucket. These names count towards the limits of the tree like any others; if the volume holds too few, its owner first asks its parent for all that are missing, and the whole call is refused only if the tree has too few left. The caller may also hand bytes and names to each fork, which saves calls for more later.

With a host for a name, as an address or a group, a home node of it (decision 18) uses the fork at once and keeps it open, so the first access finds it served. These run side by side, within the node's limit for openings. The answer lists each fork with its uuid, address and state; some may not be open yet.

An ID chosen by the caller makes a retry return the same checkpoint and names: its hash is in the records (V3.4, V4.5). The call also removes names that were never used, many side by side.

Tests: a crash of the owner, of a home node and of the node that was asked, at every request; a takeover of a fork in its first epoch runs a grace period if it names a session; two calls with the same ID; 1,000 names used at once from three hosts.

*Local log*: the call is answered when the checkpoint and the names are in the bucket, at both levels. Manifest 1 has no mark, so the first change in each fork waits for one commit, and a fork that nobody has changed can never be reported as one with a loss.

*Access*: from K8 on a fork for which the call names a host or a group also gets a list of rights for it.

### V4.12 Checkpoints, forks and volumes that expire (M)

Sandboxes are left behind by the thousand, and nobody deletes them.

object/{branch,gc,keys}.rs, nfs/{cluster,snapshot_sched}.rs, server/{admin,ops_names}.rs. After 5.20, V2.6, V4.6, V4.13 and V5.4. Merges after V4.9, which changes branch.rs too, and V4.11, which changes server/admin.rs. A volume can expire at a time, or after a time without use; a snapshot at a time. Nothing loops over volumes: when the setting is made, a marker goes to `cluster/due/<day>/<volume>` (V2.6). A fork gets its marker before its decision object (V4.5), so every fork that may become real has one. Whoever handles that marker and finds no log of the fork asks the owner of the parent to remove the name in the usual order. On that day a node opens the volume, looks at the setting and the last use, and removes it by the rules of V4.6 or writes the next marker. So it goes up to a day late. If the volume has an owner, the owner does this. Last use is stored when the volume closes, and opening it for this check does not count as use. If the last owner did not close it (a crash, or a clean stop of the node), the last use is not known: then the whole time starts again at this check. One that is in use does not expire. V2.6 uses the same key for unfinished work, so whoever handles a marker does both, and writes the next marker before it deletes this one. The default is never. Removal writes one line to the log with the name, the ID and the reason.

A checkpoint with forks stays until they are gone. So does a volume, and it keeps its name until then (decision 13). It gets no new marker meanwhile: before the commit that drops the last entry, the owner writes one. Each generation adds up to a day.

Names that were never used expire too. The manifest of the parent has the first day on which one does, and its due marker leads there. On that day, not before, the owner goes through the entries in batches, beside one listing of `forks/`, which is in the same order. The size of an object tells `used` (4 bytes) from `dropped` (7 bytes), which is finished at once. When a used fork expires, whoever removes it asks the owner of the parent to drop the entry, and deletes the fork's own marker last. rmdir of a used fork does the same, if the volume allows it and the fork has no forks.

Tests: simulated clock; an expired volume that is in use stays; a crash at every step leaves the volume or its removal, and the marker; 100,000 used forks and one unused name that expires, with the requests counted; a first use that stops after each request, and the name still expires; an expired parent whose last fork goes.

### V4.9 Detach a branch (M)

Lets the parent go while the branch stays.

object/branch.rs. After V4.6 and V5.4: its name under `.branches` goes with the entry, so the branch needs one in the namespace first. The entry goes only when no reader pin from before the detach is left and the delay has passed. As V4.3 laid it out: a copy goes into the own table under its old number, and the same commit lowers the count of inherited blocks by the live ones of that segment. Once the count is 0, a later commit empties the list of volumes and the entry. From the first copy on `change_live` must ask the table whether a freed block below the first own segment was copied, and the manifest must stay writable (`decode` makes such a volume read-only today). The check that live and inherited blocks are together the blocks in use, at each commit (`change_live`) and in `Manifest::validate`, is skipped once the table has a segment below the first own one, since freed inherited blocks that wait in the table make its number wrong. It is the only one at each commit, and `lowest` never rises again. So bring it back here, at the latest when the list of volumes is empty and no such block waits. Segments that the branch's own snapshots use are copied too. Here the owner of the parent drops the entry without removing the fork, and then deletes the decision object. The branch becomes a tree of its own: the call gives its limits (V4.15), and is refused if they are too small for the copied blocks.

*Access*: from K3 on a fork that has a list of rights, or inherits one, cannot be detached. K8 copies the list and allows it.

### V4.10 Divide a volume with a branch (M)

Replaces the separate volume split. A branch gives the second volume at once; what is missing is a switch that loses no write.

core/engine/{files,dirs}.rs, server/{ops_write,ops_open,ops_names}.rs, object/branch.rs, admin call. After V4.7, V4.9 and V5.4. To give a directory a volume of its own: set the 'frozen' inode flag of 3.19 on it through a commit; branch the volume; give the branch a name in the namespace (V5.4); then clear the flag and remove everything else in the branch, and remove the directory in the old volume, in batches (5.11). Every owner enforces the flag on the whole directory tree, with DELAY until the new name exists and a read-only error after it, so it survives a crash or move of the volume. The step reached is recorded in the volume, and another run continues there. Undo is allowed only while the new name does not exist.

What the compaction of the source moves meanwhile needs nothing here: the branch finds it as in V4.4.

Rules: hard links that cross the directory boundary refuse the call before it starts and cannot be created during it; open files keep reading, their writes wait, and are refused after the switch; locks are not carried over, so the runbook tells clients to reopen. The space of the removed halves is free only after V4.9. Remove `churnfs-mkfs --split-from`, which copies, once this works.

Test: under a constant writer, crash the tool, crash the source and move it at each step; every acknowledged write is in exactly one of the two volumes.

*Local log*: the steps that switch the names are commits in the bucket at both levels. Run the test at `s3`, and at `local` with the source starting again on its disk.

### V4.14 Admin tokens for some volumes and calls (M)

The one admin token may do everything to every volume. An orchestrator that only makes checkpoints and forks should not hold it.

server/admin.rs, binary, docs/security-decisions.md. After V4.11, V4.12 and V5.4, so that all calls exist. A file `--admin-tokens`, read again on a signal, has one line per token: a name, the SHA-256 of the token, the calls it may make, and the volumes, by a prefix of the name or by uuid. The limits of a tree can be changed only with a token for its first volume. A volume stands for itself and for its forks: the node looks at the lineage in the manifest, which names at most 16 ancestors. A call is checked where it arrives, so the file must be the same on all nodes. Nodes use a secret of their own among each other and pass on the name of the token, for the log. The single token of today goes on and may do everything. Nothing is stored in the bucket.

Tests: every call with a token that lacks it, and one for another volume; a fork of a fork; the answer does not tell whether a volume exists; a token that was taken out stops working after the signal.

*Access*: setting rights (K3) and changing hosts (K2) are calls of their own. A token for a tree may set rights only in that tree. Only one for the whole cluster may change hosts, or the option for volumes without a list. From K6 on a certificate replaces the secret of the nodes.

### V5.4 Create, rename and remove volumes as admin calls to the owner (M)

nfs/server/admin.rs, object/namespace.rs, core/engine/dirs.rs, mkfs. After V5.2 and 7.3. Namespace volumes are read-only over NFS. Changes that arrive together share a commit. The volume is written before its name. A fork can get a name here too; the one under `.branches` stays. Removing a volume with forks is refused (V4.6).

*Local log*: namespace volumes are always `s3`. An answered removal or creation that is lost at a takeover would leave a name without a volume, or a volume without a name.

From V5.1: no command gives a name to a volume that has none, for example after `mkfs` lost the last answer and the name was not stored, and none brings a volume of a server alone into a cluster. A server alone that is started with the uuid of a cluster volume waits for it as a standby, without a warning.

From 3.36: `--accept-log-loss=<junction>` looks the name up at each opening (`accepts_one` in object/liveness/left.rs). Once a name can lead to another volume, that one would be opened with a loss that nobody accepted. Before this item, turn the names into uuids at the first junction table and keep those, and print a line for a name that is neither a junction nor a uuid.

### V5.5 Nested namespace volumes and referral paths (M)

nfs/ns_exec.rs, e2e. After V5.4. The path in fs_locations comes from the home of V5.2. The kernel client decides whether the paths are right.

### V5.6 Move from the old junction table, then remove it (S)

object/namespace.rs, admin tool. After V5.5. This is the one migration the trial cluster needs. It writes names only, no volume data. Keep the last old table until the operator removes it.

From V5.1: the uuids in the table stay, and so do `vol/` and `names/`. The limit of 8 look-ups at once for volumes that are not in the table (`MAX_STRANGERS` in ns_exec.rs) needs another measure once there is no table, if V2.2 or V4.7 has not replaced it.

### V5.7 A directory of a million junctions (S)

server/readdir.rs, tests. After 7.3 and 5.8. A million names of up to 45 bytes take about 132 MB in the directory tree, and the inodes come on top (5.7).

### V6.1 Cluster simulation: 50 nodes, 1 million volumes, 250,000 open (M)

nfs/tests/scale_cluster.rs. After 4.16 and V5.5. Extends 4.17. 100,000 of the open volumes are on one node, and 25,000 of them, asked for at once after it was killed, are served within 30 s.

### V6.2 One million real volumes on RustFS (M)

e2e. After V4.11 and V5.7. All are branches of one image, made with calls of V4.11, so the disk holds little data but several million small objects. The image first gets a limit of two million forks and of 8 TiB (V4.15). Check first how RustFS and the 200 GiB disk take 100,000. Then one node holds 250,000 of them open for an hour while 1% are used (decision 17). That is the only run of the full density against a real store, so its numbers go into 7.10 and into the default of --max-volumes. The server gets 10 GiB of the VM's 16 and a budget of 4 GiB for busy volumes. If RustFS needs more than the rest, use a larger Colima profile; that means stopping the present one, where the owner has other containers, so ask first.

### V6.3 A billion names in a generated store (S)

object tests. After V5.7. Tree nodes are generated from their block number, as in 3.29.

### V6.5 Agent sandboxes from end to end (M)

Shows that checkpoint, fork, placement and expiry work together for the use they were made for.

e2e, docs/agent-sandboxes.md, docs/benchmark.md. After V2.9, V3.6, V4.11, V4.12, V4.13 and V4.15. On RustFS with 20 ms of added delay and a kernel client: 1,000 sandboxes as branches of one image, mounted on three client hosts and given to processes in containers, 1% of them busy. Measured: unpacking a project of 40,000 files in one sandbox; checkpoint and fork of a busy sandbox into 10 and 100, from the call to the first file read through the mount, by the call and with mkdir in a container that has only the root of its workspace; 1,000 names with mkdir, compared with 1,000 round trips and syncs of the log one after the other, in the same run; rollback; the number of NFS nodes that each host talks to; memory of client and server. Each case is repeated 20 times. Also 5,000 idle workspaces mounted on one host: memory of the client, time to start one more container, and how long a cold read in one sandbox holds up the others. A program that makes checkpoints and forks without end, in forks of forks too, and one that writes without end stop at the limits of the tree, and their host stays usable. Then everything expires and the bucket is back at its size, but for the image.

*Local log*: the workspaces are at `local`. Measure also a crash of a node under load: how many sandboxes went back, by how many seconds, and that each one can return to its last checkpoint. Say which disk the nodes have.

### V6.4 Counted requests against the cost table (S)

Tests, volume-scale-design.md. After V6.1 and V6.2. Corrects section 8 of the design where a count differs by more than 20%.

### K1 TLS on the NFS port (M)

Without it a host cannot prove who it is, and everything travels in clear text.

nfs/rpc.rs, new nfs/server/tls.rs, nfs/server/{conn,outbox}.rs, binary, docs/security-decisions.md. After 4.20 and 6.5. Is [section 8](access-design.md#8-tls-in-the-server) of the access design. `--tls-cert` and `--tls-key` switch it on, and both files are read again on a signal. `--require-tls` refuses clear text except from loopback. Today a call with the flavor AUTH_TLS is dropped without an answer (`RpcError::BadAuth`). Without a certificate the server must answer that it does not know this flavor, so that the client gives up at once.

From 4.11a: a handshake that the server ends can hang a mounted client for good ([T3](#answers-of-411a)). So end one only for a wrong signature or for its time limit, and refuse a host in the answer to its requests. Repeat that test with this server and with newer kernels.

Write the check of the client's certificate by hand, since rustls wants a CA: it checks the signature of the handshake with the key in the certificate, and nothing else. `peer_gone` looks at the raw socket, where a closing client now leaves a message before the end; that must count as gone. From 4.20: `read_some` in server/conn.rs is the only place that reads requests, and `budget::ready` looks at the raw socket, to see whether the server or the client is late. Both must count data that TLS has already taken from the socket, or a client that has sent everything is closed. The buffers of TLS count towards the 100 KB. Until K4 a machine must mount everything the same way, with TLS or without, or Linux puts both on one connection; the document says so.

Merges before 6.7 is run and the gate of M6 is measured, and both rest on it: without a certificate nothing may change, in code path and in speed. The gate of M6 is measured without TLS and promises nothing for it.

Tests: a 6.8 client mounts with `tls` and with `mtls`, follows a referral to another node and enters a fork; a server whose name is not in its certificate; a registered certificate with another private key; clear bytes between the answer and the handshake; AUTH_TLS as the second call, and inside TLS; a client that stops in the handshake; a node that is killed or stopped in it; tlshd not running; more than 2^24 replies on one connection, also with a reply that waits; an address taken over by another node; 10,000 connections, with memory, processor time and the time until all are back. If a connection needs more than 100 KB, or a core does less than 1 GB/s, TLS in the kernel (kTLS) becomes an item.

### K2 Hosts and their keys (M)

One key per host, and WireGuard for clients without TLS (owner, decision 26).

New nfs/hosts.rs, object/hosts.rs, nfs/server/admin_hosts.rs and the tool `churnfs-key`; nfs/server/conn.rs; one call in the round of nfs/cluster.rs and one line in object/namespace.rs; binary. After K1, 4.16 and 6.5. Merges after 7.1, which changes cluster.rs too, and V5.4, which changes namespace.rs. Sections [2](access-design.md#2-hosts-and-keys), [3](access-design.md#3-the-table-of-hosts) and [7](access-design.md#7-wireguard-the-fallback) of the access design. Without a table of hosts nothing changes. The gate of M6 does not wait for this item.

- The calls are `host add`, `host change`, `host remove` and `host list`. `host add` refuses a line without `ids` or without `root`. This item stores both; K5 enforces them, and until then the command says so.
- The node publishes its tunnel address in its session. A referral names the address of the kind that the client came in on.
- The server refuses to start with a table of hosts together with the data server for pNFS, which gives any block to anybody.
- `--require-tls` (K1) lets the tunnel through as well.
- `/status` shows the days left of the server's certificate, and which names of `cluster/members` it lacks.

Tests: a fingerprint is removed while its connection is busy; a second key, files replaced, the first removed, without a mount; one file with key and certificate replaced by a rename during handshakes; a name used again is another host; a table that cannot be read, at the start and later; 10,000 hosts, and 1,000 changes at once make few versions; an address of the tunnel that comes in on another interface; both listeners on port 2049; the interface made again.

### K3 Rights on a volume tree (L)

Rights per tree, which forks inherit (owner, decision 26).

New nfs/rights.rs, nfs/{slot,ns_exec}.rs, nfs/server/{mod,exec,ops_read,ops_write,ops_open,ops_names,admin,admin_hosts}.rs, object/{manifest,namespace}.rs, binary. After K2, V4.7, 4.22 and V3.6. Merges after V3.6, which changes slot.rs too, and V5.6, which changes namespace.rs. Sections [4](access-design.md#4-rights) and [6](access-design.md#6-the-check) of the access design.

- The list is a new section with `TAG_READ_CRITICAL`. The command refuses the first list of a cluster, and `closed`, until every live node says in its session that it enforces them.
- The section has a version and already the mark "not announced" of K7. A kind of entry or right that the build does not know makes it refuse the volume. So later items change nothing that is stored.
- An operation asks for the right where it asks `writable()` today. `check_fh` must not look up an inode or a snapshot before the check. `enter_ns` needs the check too; it does not go through `set_fh`.
- The option `open`, `report` or `closed` is a line with `!` in the control log. A single server reads it from the file `--hosts`.
- A fork that has a list, or inherits one, cannot be detached (V4.9) until K8. That is looked at again, from the bucket, just before the detach gives up the lineage.
- Home nodes (4.16) go by the number of the host, or by its field `home`, instead of its address.
- Who comes in through `anyone` is nobody from this item on, with the squash that is there already. The mark `noroot` counts as unknown until K5, and the command refuses it. It says with each list that `ids` and `root` of hosts are not enforced before K5.
- Until K7 a list, **also the first one**, holds at once only on the owner of its volume. Each opening of a fork reads the manifests above it anew and puts them into the shared records, which never go back to an older generation. So on other nodes the change holds from the next such opening on, for all forks there, and that can take days. To be sure, restart the other nodes one after the other. What works at once everywhere, except on a node that cannot read the control log or the table: removing a host or a key from the table, and `closed`. The command says so and names the nodes.
- Until K4 a host without a right can still end opens, locks and client records of others, because state IDs can be guessed and do not belong to a host. It cannot read or write. The command that sets `closed`, and the document, say so.

From V5.1: anybody who reaches the port can send filehandles with invented uuids. Each costs one LIST, at most 8 at a time per node.

Tests: forged handles for another tree, a sibling and an ancestor; `/.volumes` with the uuid of a foreign fork and a parent of one's own, used and unused; a stranger causes no opening, no write and no question to an owner; a fork of a fork; a list on a fork; 10,000 open forks and a list that is set on and removed from a volume in the middle changes one record; an old build in the cluster refuses the fork of a volume with a list; a fork without a right, opened through a kernel client; every operation on a barred handle; `closed` with the old junction table and with a namespace volume; `report` names every host and tree that `closed` then refuses; a caller through `anyone` who claims to be root; an entry below `anyone` is refused, and a host that loses its group is nobody; rmdir of a used fork by a host with `rw` on the parent and no right on the fork; a volume above is detached before anybody has a list, then the old parent gets one; an entry of an unknown kind; 250,000 open volumes that inherit one list; the price of a request against the benchmark.

### K4 State belongs to a host (M)

Otherwise a host can use or end the opens and locks of another, and a mount with TLS can end up on a clear connection.

nfs/state.rs and nfs/state/*, nfs/drc.rs, nfs/server/exec.rs. After K2, 6.6 and 7.1. The rule is at the end of [section 8](access-design.md#8-tls-in-the-server) of the access design. Today a client record belongs to a name and the user ID after squashing, so a change of `root` would lock a host out (`CLID_INUSE`). From here on it is the host, and for a caller without one the user ID as sent.

- A record with a host is a new kind of record, in moved state, in the files of 7.1 and in those of 6.6. One without a host fits any host, but only for the grace period or the move in which it is read.
- When an unknown key is registered, the records of its fingerprint belong to the host, and its files stay open.
- The hash of a mkdir (V3.7, V4.13) uses the number of the host, and without one the address.

Tests: a state ID, a client ID and a RENEW of another host; a host without a right that guesses state IDs, on a barred handle; a reclaim of another host's lock; every pair of clear, `tls`, `mtls` with an unknown key, `mtls` and tunnel from one machine; a host with open files is registered, and its `root` is changed; moved state from before this item; the crashes and moves of 6.7 again with `mtls`.

### K5 The range of user IDs (M)

A host may claim only its own user IDs (owner, decision 26).

nfs/{hosts,perm}.rs, nfs/server/{conn,mod}.rs, core/engine for a change of the owner, docs/agent-sandboxes.md. After K2 and K3. The cases are the table in [section 5](access-design.md#5-user-ids) of the access design. The range and `root` are applied once per call, beside `squash`; `noroot` when a volume is entered, since one request can touch two volumes. A caller outside the range is marked in the same way as a barred handle. The one difference is GETATTR, which works. At level `local` nothing changes: rights are checked before a record is made.

Tests: each row of that table, also through a kernel client; `tar` and a package manager in the three kinds of containers of [agent-sandboxes.md](agent-sandboxes.md#keys-and-rights); a file with mode 0707 whose group was left out; a range made smaller while files are open and locked; a caller through `anyone` who claims to be root; two hosts with different ranges and one common group.

### K6 TLS for the admin port and between nodes (M)

Tokens, and the secret of the nodes from V4.14, would travel in clear text.

nfs/server/admin.rs, the client of V3.4, docs/security-decisions.md. After K1, K2 and V4.14. Both use the CA of `churnfs-key`. Nodes show each other a certificate for nodes, which replaces the secret. TLS between nodes can be switched on one node at a time; a node that has it still accepts the secret until a setting says no. Loopback without TLS stays.

Tests: a certificate of another CA; the key of a host used as a node; each order of switching on three nodes, with moves meanwhile; the certificate read again during a call.

### K7 Change and withdraw rights while mounted (M)

A key that was lost must stop working soon, on all nodes, without a restart.

nfs/{cluster,rights,hosts}.rs, nfs/state.rs and nfs/state/*, nfs/server/admin_hosts.rs, nfs/log.rs, e2e, the runbook of 5.18. After K3, K4 and K5. Is [section 9](access-design.md#9-changes-while-mounted) of the access design.

- The audit log gets host and volume in each line. New lines, limited in number per minute: an unknown fingerprint, a refused access, a user ID outside the range, each change of hosts and rights with the name of the token.
- The runbook has: the first host, one more, a new key, a lost key, a lost key of the CA, a new node. And the way from open to closed, in this order: upgrade all nodes; certificate; hosts; mount each host again with TLS, since a mount cannot change; rights on the first volume of each tree; `report` for as long as the rarest job takes; `closed`.

Tests: withdraw with an open file, a lock and unsaved data, at both levels; close and unlock afterwards, and no lock is left when the right comes back; `rw` to `ro` and back; a host removed from the table; each during a takeover; a volume that is being opened meanwhile, held at every step; a node that writes its session but cannot read the control log, or a new table of hosts, answers DELAY after 10 s; one that cannot read one manifest answers DELAY only for the volumes below it; a node that was away for more than a minute marks all its records; the command ends after 20 s and names the node that is missing; 1,000 changed volumes with 200 ms per request do not stop a node; the owner killed between its commit and the control log; another host takes the lock; the mount works again without being made anew.

### K8 Forks with rights of their own, strangers, failover of the tunnel (M)

What is missing before hosts that the operator does not trust can use a cluster.

nfs/server/{admin,conn}.rs, object/branch.rs, nfs/state.rs and nfs/state/*, the example hook of 6.5, e2e. After K7, V4.9 and V4.11. Merges after K7 and before V4.10, which changes branch.rs and the admin calls too.

- A fork for which V4.11 names a host or a group gets a list with only that one, `rw`. The home node writes it into manifest 1, or in the next commit if the fork exists already, and reports the fork as ready only after that.
- Detaching (V4.9) copies the list and is announced, as [section 4](access-design.md#4-rights) of the access design says. Forks that have a list, or inherit one, can be detached from here on.
- The limits for strangers in [section 6](access-design.md#6-the-check).
- From 4.20: a limit for what one address has in client records, opens, lock owners, and sessions with their cached replies.
- The survivor of 6.5 brings up the tunnel of the dead node ([section 7](access-design.md#7-wireguard-the-fallback)).

Tests: two nodes open a new fork at the same moment, and nobody but the named host ever writes; a detach while the list changes, and one without any list, after which the old parent gets one while the fork is open on another node; strangers that use up their share of connections, of client records and of reads, while a known host mounts and works; a client behind WireGuard keeps its mount when its node is killed and another one takes over address and tunnel.
