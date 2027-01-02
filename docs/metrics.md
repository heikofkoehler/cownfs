# Metrics

`GET /metrics` on the admin port (127.0.0.1, NFS port + 1000, or
`--admin-addr`) returns the numbers of one server process in the Prometheus
text format. Reading them sends no request to the object store and does not
wait for a filesystem, so it also works during an outage. Series that are still
zero are left out for NFS operations and store calls. All counters start at
zero with the process, those of a volume when the node takes the volume over.

## Object store

`uri.rs` wraps every connection to the bucket in a counter
(`crates/churnfs-object/src/metered.rs`).

| Name | Type | Labels | For |
|---|---|---|---|
| `churnfs_s3_calls_total` | counter | `handle`, `op`, `kind`, `result` | requests per round, requests for manifests and table pages; items 3.28, 4.17, 5.22 |
| `churnfs_s3_bytes_total` | counter | `direction`, `kind` | manifest and table bytes per commit; 3.17, 5.13, 5.22 |
| `churnfs_s3_call_seconds` | histogram | `handle`, `op`, `le` | a slow store; 3.28 |

- `handle`: `liveness` is the connection for the beats of the node and for what it
  reads of other sessions, which never repeats a request; `data` is everything else.
- `op`: `put_create`, `put`, `put_if_match`, `get`, `get_range`, `head`,
  `list`, `delete`, `delete_many`.
- `kind`: what the key names: `manifest`, `segment`, `page`, `pack`,
  `compacted_pack`, `pin`, `state`, `heartbeat`, `members`, `namespace`, `control`, `other`.
  `heartbeat` is a [session or a claim](storage-layout.md#sessions-and-claims).
  `page` is the [segment table](storage-layout.md#the-segment-table), and `pack` an
  object with [several segments that are not full](storage-layout.md#segments).
  `compacted_pack` is one that the [compaction](garbage-collection.md#compaction) made.
- `result`: `refused` is a conditional write that found another object. That is
  a normal answer. A read of a missing object is `ok`.
- `direction`: `up` is object content sent, also by calls that were refused or
  failed; `down` is object content received. Keys, headers and listings are not
  in it.

What is not in these numbers:

- One call can be more than one request: a listing takes one per 1,000 keys, a
  `delete_many` one per 1,000 keys.
- Requests that the S3 client repeats, for example after `503 SlowDown`, show only
  as a longer call or, in the end, as an error.

## Segment cache

One cache for all object volumes of the process
([architecture](architecture.md#storage-backends)). A server on an image file has
none.

| Name | Type | For |
|---|---|---|
| `churnfs_segment_cache_hits_total` | counter | reads from a cached segment. A read of several blocks counts once for each segment it touches. Pages of the segment table count too, but most uses of a page do not ask the cache |
| `churnfs_segment_cache_misses_total` | counter | downloads started, also those that failed |
| `churnfs_segment_cache_joined_total` | counter | misses that waited for the download of another read |
| `churnfs_segment_cache_evictions_total` | counter | segments removed to stay in the budget. If it rises as fast as the misses, the budget (`--segment-cache-mib`) is too small for what is read |
| `churnfs_segment_cache_bytes`, `churnfs_segment_cache_budget_bytes` | gauge | memory in use, and what it may use |
| `churnfs_segment_memory_bytes` | gauge | [memory of segments](architecture.md#memory-of-segments), by `state`. `used`: cached ones and those that are not uploaded yet, of all volumes; `free`: kept for the next ones, at most 16 MiB |

## Volumes

One series per object volume this node owns; its label `volume` is the uuid. They end when the volume is moved
away. Image files and read replicas have none. Which name a uuid has is in the log of the node: `serving volume <uuid>
at /<name>`, or `took over <uri> ... (volume <uuid>)` on a single server. For a volume that no
node gets, it is in the log of the controller: `volume <uuid> at /<name>: not placed`.

| Name | Type | For |
|---|---|---|
| `churnfs_volume_generation` | gauge | progress of a volume |
| `churnfs_volume_commits_total` | counter | commits per second; 3.28 |
| `churnfs_volume_commit_errors_total` | counter | attempts that failed at the upload or at the manifest: alert |
| `churnfs_volume_manifest_bytes` | gauge | the manifest must stay small |
| `churnfs_volume_live_segments` | gauge | size of the volume; 5.5 |
| `churnfs_volume_table_changes` | gauge | changes of the segment table that are in the manifest and in no page yet. Normal is up to about 4,096. If it stays near 32,768, blocks are freed in so many places that every commit has to write many pages |
| `churnfs_volume_dead_segments` | gauge | segments without live blocks that wait for the GC delay or a reader's pin. Those of the last 30 s are not in it yet, and those whose object is deleted are not in it any more |
| `churnfs_volume_packs` | gauge | [packs](storage-layout.md#segments) of the volume, without the dead ones |
| `churnfs_volume_dead_packs` | gauge | the same as `churnfs_volume_dead_segments` for packs |
| `churnfs_volume_deletes_pending` | gauge | replaced objects (table pages, and what compaction replaced) that are not deleted yet: space that does not come back |
| `churnfs_volume_uploads_pending`, `churnfs_volume_buffered_bytes` | gauge | what waits in memory during an outage. The bytes count the blocks that were written, not whole segments; 3.28 |
| `churnfs_volume_seconds_since_commit` | gauge | an idle volume, or one that cannot commit (compare the errors) |
| `churnfs_volume_seconds_since_confirmed` | gauge | time since the node last confirmed that it owns the volume. At `--stale-ms` (default 10 s) it stops serving; 4.17. Missing without that limit |
| `churnfs_volume_serving` | gauge | 1 while requests are answered, 0 while clients are told to wait |
| `churnfs_volume_unsaved_seconds`, `churnfs_volume_unsaved_bytes` | gauge | age of the oldest change that is in the local log and not in the bucket, and the size of all of them: what a takeover by another node would lose now. 0 if there is none. What a start has replayed from the log is not counted; a commit with it begins at once. From 10 s on the log confirms nothing more |
| `churnfs_gc_runs_total` | counter | housekeeping passes |
| `churnfs_gc_errors_total` | counter | failed steps, by `step`: `orphans`, `trim`, `pins`, `compact`, `delete` (one for each round of up to 8,000 objects, also if many of them fail). Each is tried again, and printed at most once a minute |

## Replies and the local log

What confirmed the changes of clients, and the [log](architecture.md#replies-from-the-log)
that does it at the level `local`. The numbers of the log are missing if there is none, or if
it is still being read after a start.

| Name | Type | Labels | For |
|---|---|---|---|
| `churnfs_log_in_use` | gauge | | 1 if the log may confirm changes, else 0: then everything waits for the bucket. 0 at the level `local`: look at `/status` for the reason |
| `churnfs_replies_confirmed_total` | counter | `by` | replies to changes of volumes in a bucket, confirmed by the `log` or by the `bucket`. At `local` many by the bucket mean: volumes that are changed once a minute or less, or a log that is slow or full |
| `churnfs_log_refused_total` | counter | `why` | times the log could not confirm what a client waited for. `gap`: a change before it is not in the log, normal after setxattr and snapshots. `full`: the bucket does not take what is in the log. `given_up`: the disk failed. `old_epoch`, `too_large`: never in normal use |
| `churnfs_log_syncs_total`, `churnfs_log_sync_seconds_total` | counter | | syncs of the log, and their time with the write before each. Their quotient is the time of one sync, and the least that a client waits |
| `churnfs_log_changes_total` | counter | | changes written to the log. Divided by the syncs: how many share one |
| `churnfs_log_sync_running_seconds` | gauge | | how long the sync that runs now has taken. Above 1 for long: the disk hangs |
| `churnfs_log_bytes` | gauge | `kind` | `disk`: size of the files. `waiting`: changes that are in memory only |
| `churnfs_log_segments` | gauge | | files of 64 MiB that hold something the bucket does not have yet. Near `--log-size`: soon the log refuses |

`GET /status` has the level and the reason in one line, `churnfs_durability`. `GET /healthz`
always answers 200 and `ok`, since the server serves correctly. It has a second line if the
level is `local` and the log is not in use, except with `--log-dir none`. All three notice a
disk that has failed within a second, also if no client waits for the log. While the disk
has not answered for 1 s, `/status` and `/healthz` say that too. The line `durability:` in
the log of the server does not, since a slow disk would fill it.

## Server

| Name | Type | Labels | For |
|---|---|---|---|
| `churnfs_op_total`, `churnfs_op_errors`, `churnfs_op_latency_us` | counter | `op` | NFS operations, failed ones, and their time in microseconds, which includes the wait for a commit. Requests refused before their first operation (limits per client, changes held back) are not in them. A WRITE refused by a limit per file, or because too much is uncommitted, counts as failed |
| `churnfs_connections` | gauge | | open NFS connections |
| `churnfs_connections_refused_total` | counter | | connections over the limit |
| `churnfs_request_memory_bytes` | gauge | `kind` | memory given to `requests` and to `replies` of more than 16 KiB, at most 256 MiB each ([how](architecture.md#memory-of-a-connection)). Near that for long: large requests wait for each other |
| `churnfs_connections_stalled_total` | counter | | connections closed because they held such memory, or replies that wait, while others needed it, and their client neither sent nor read. Rises: a hostile client, or a very slow link |
| `churnfs_drc_replies_total` | counter | `kind` | repeated requests that got [the reply of the first one](architecture.md#server-churnfs-nfs): `done`, or `running` if it still ran or waited. Clients that lose their connections |
| `churnfs_drc_bytes` | gauge | | memory of the remembered replies, at most about 64 MiB |
| `churnfs_drc_evicted_total` | counter | | remembered replies dropped because of a limit in bytes. Busy clients always cause some |
| `churnfs_throttled_total` | counter | `limit` | requests that a limit refused. `uncommitted`: too many changes of the volume wait for a commit, because the store is slow or does not answer, or the commits fail |
| `churnfs_store_waiting` | gauge | | commits that are repeated because the store does not answer, and requests that wait for it. Above 0: [an outage](architecture.md#when-the-store-does-not-answer), and leases do not end |
| `churnfs_missing_object_reads_total` | counter | | reads and commits that failed because [an object of a volume is not in the store](architecture.md#when-an-object-is-missing). The log names the object. Not in it, but also in the log: a volume that cannot be opened for that reason, and the housekeeping, which counts in `churnfs_gc_errors_total` |
| `churnfs_reads_again_total` | counter | | rounds in which a request let go of the lock of its volume to read from the store, and then started again ([why](architecture.md#reads-and-the-lock)). Much higher than the number of requests that miss the cache: they compete with changes |
| `churnfs_reads_under_lock_total` | counter | | requests that gave up on that after 64 rounds and waited for the store under the lock, which stops the volume. Normally 0 |
| `churnfs_changes_again_total` | counter | | the same rounds for requests that change something |
| `churnfs_changes_under_lock_total` | counter | | changes that waited for the store under the lock: after 128 rounds, when they needed more than 32,768 blocks (a very large delete), or because a block was not foreseen. Normally 0 |
| `churnfs_replies_waiting` | gauge | | finished replies that [wait](architecture.md#replies-that-wait) for a commit, for the ownership of a volume or for a client that does not read. High for long: the store is slow |
| `churnfs_replies_waited_inline_total` | counter | | requests that waited for one of these and kept their connection meanwhile, because of a limit, an NFSv4.1 session or a second change in the same compound. If it rises fast, clients with one connection wait behind them |
| `churnfs_compactions_waiting` | gauge | | volumes that have work for the [compaction](garbage-collection.md#compaction) and wait for their turn. High for long: the node makes garbage and small objects faster than it puts them together, and the number of objects grows |
| `churnfs_uptime_seconds` | gauge | | restarts |

### The local log

What a log of this node could not save, and what it did. Sums of all volumes. A server on an
image file, and one that only reads, has none of these.

| Name | Type | For |
|---|---|---|
| `churnfs_volume_losses_total` | counter | volumes that this node took over although changes that the owner before had confirmed [may be lost](local-log-design.md#5-failover). Alert: programs that wrote to them have to be restarted |
| `churnfs_log_replays_refused_total` | counter | volumes that this node did not open, because [their last changes are in a log that it cannot use](architecture.md#a-server-without-its-log). Alert: a person has to decide |
| `churnfs_log_replayed_records_total` | counter | changes that were repeated from the log |
| `churnfs_log_records_dropped_total` | counter | changes dropped from the log because nobody can use them: another node has the volume, or it is gone. The log of the server has a line for each volume |
| `churnfs_log_volumes_unknown` | gauge | volumes with changes in the log that are not in the bucket any more. They hold space there until `--accept-log-loss=<uuid>`, in a cluster for a week at most. A server of one volume has no list of all volumes, so it never drops them by itself |

Labels never hold a key, a client, a node or the text of an error, so the number
of series is bounded: at most 648 for `churnfs_s3_calls_total` (about 40 in
practice), 234 for the histogram and 23 per volume.

## Status

`GET /status` has lines for people. Besides the numbers of the volume, which a node of a
cluster leaves out:

| Line | When |
|---|---|
| `churnfs_volumes <n>`, `churnfs_max_volumes <n>` | in a cluster: how many volumes are open here, and how many may be |
| `loss <volume>: at "<time>", kept "<time>", node <node>, open <0 or 1>` | for each open volume whose manifest says so: when it was taken over, before when everything is kept by the clock of the node that had confirmed it, and 1 until a grace period has ended |
| `refused <volume>: <why>` | for each volume that is not opened because of a log |
| `log_not_used <why>` | the log is full, has failed or is closed, or there is none. At the level `s3` too |
| `log_oldest_segment <volume> ...` | more than half of the log is in use: up to 16 of the volumes that keep its oldest part, with the UUID of one whose name this process does not know |

## Formulas

Requests per round of an idle node, without the uploads of commits. A node
writes its session once per round:

```promql
sum by (instance) (
  increase(churnfs_s3_calls_total{kind!~"manifest|segment|page|pack|compacted_pack"}[10m])
  or increase(churnfs_s3_calls_total{kind="manifest",op!="put_create"}[10m]) )
/ sum by (instance) (
  increase(churnfs_s3_calls_total{kind="heartbeat",op=~"put|put_if_match",result="ok"}[10m]) )
```

On a node in use the reading and trimming of manifests and the pins of readers
are in it too.

Commits per second, and manifest bytes per commit:

```promql
rate(churnfs_volume_commits_total[5m])
sum by (instance) (increase(churnfs_s3_bytes_total{direction="up",kind="manifest"}[1h]))
/ sum by (instance) (increase(churnfs_volume_commits_total[1h]))
```

Changes per commit, over all volumes of a node. OPEN counts whether or not it
creates a file, and snapshots made by the scheduler are not in it:

```promql
( sum by (instance) (increase(churnfs_op_total{op=~"WRITE|CREATE|OPEN|REMOVE|RENAME|LINK|SETATTR"}[1h]))
  - sum by (instance) (increase(churnfs_op_errors{op=~"WRITE|CREATE|OPEN|REMOVE|RENAME|LINK|SETATTR"}[1h])) )
/ sum by (instance) (increase(churnfs_volume_commits_total[1h]))
```

## Alerts

1. `churnfs_volume_seconds_since_confirmed` is above half of `--stale-ms`: soon
   the volume is not served any more.
2. `churnfs_store_waiting` is above 0, or `churnfs_volume_commit_errors_total`
   keeps rising, for a minute: clients wait for the confirmation of their writes.
3. More than 5% of `churnfs_s3_calls_total` have `result="error"` for 5 minutes.
4. `churnfs_volume_losses_total` or `churnfs_log_replays_refused_total` rises.
5. `churnfs_volume_dead_segments` or `churnfs_volume_deletes_pending` grows for
   an hour while `churnfs_gc_errors_total` rises: space does not come back.
6. `churnfs_connections_refused_total` or `churnfs_throttled_total` rises: a
   limit is too low, or a client does too much. For `limit="uncommitted"` look
   at the store.
7. `churnfs_log_in_use` is 0 on a server that should run at the level `local`: it is slower
   than it has to be, and its disk may be broken.
8. `churnfs_missing_object_reads_total` rises at all: an object of a volume is
   lost. `churnfs-fsck` lists all that are missing, but only the first one if that is a
   page of the segment table.
