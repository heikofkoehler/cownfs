# Benchmarks and long runs

What was measured, on which machine, and how to repeat it. Everything here is about
**image files**, except [one table](#files-made-with-durable-replies), one line on
[directories](#directories) and the [extents](#extents). For [volumes in a bucket](#volumes-in-a-bucket) there is a
tool, but no figures of a quiet machine yet. Numbers belong to the code of their date. Take
them as orders of magnitude.

## How to run

```
cargo run --release -p churnfs-bench --bin churnfs-bench          # full run
cargo run --release -p churnfs-bench --bin churnfs-bench -- --quick
CHURNFS_BENCH_DIR=/path/to/disk ./target/release/churnfs-bench
CHURNFS_LOADGEN_DIR=/path/to/disk cargo run --release -p churnfs-bench --bin nfs_loadgen
```

`CHURNFS_BENCH_DIR` selects where bench images live (default: temp dir).
`nfs_loadgen` runs sequential and random jobs over NFS on loopback, with a 1 GiB
file, in the current directory or in `CHURNFS_LOADGEN_DIR`. Use an existing directory
with room for that file.
`scripts/perf-gate.sh` compares a quick run with
[perf-baseline.txt](perf-baseline.txt) and fails if a p99 is more than 20% higher or
the IOPS of synchronous writes are more than 20% lower. Run it by hand: no CI
workflow does.

## Results of 2026-09-29

Machine: 2× AMD EPYC 9D25, 8 GiB RAM, Linux 7.0.0-38-generic. Release build. Two
configurations were measured: images on tmpfs (isolates engine/CPU cost — no disk in
the path) and on a btrfs virtual disk (realistic).

### Engine (direct `Fs` API)

| Benchmark | tmpfs (median of 3) | btrfs disk |
|---|---|---|
| seq_write, 32 MiB, 64 KiB writes, commit/4 MiB | ~620 MiB/s (329–651) | 80 MiB/s |
| rand_write, 8192× 4 KiB over 64 MiB, commit/1024 | ~95k IOPS (28k–119k) | ~16k IOPS |
| seq_read, 32 MiB, 64 KiB reads | ~1.3–2.8 GiB/s (page cache) | 2.7 GiB/s (page cache) |
| rand_read, 8192× 4 KiB over 64 MiB | ~480k IOPS (page cache) | ~440k IOPS (page cache) |
| create, 20k files in one dir, commit/2000 | ~60k files/s (21k–61k) | ~24k files/s |
| readdir, 20k entries | ~2.1M entries/s | ~1.1M entries/s |
| commit latency, 128 B dirty (mean / p50 / p99) | 105µs / 42µs / 385µs | 24ms / 23ms / 70ms |
| sync_write, 4 KiB write + commit each | ~3.4k IOPS (3.0k–6.2k) | 40 IOPS |
| snapshot create+delete, five 4 KiB files | 3.7µs/op | 7µs/op |

### NFS (real server, loopback TCP)

| Benchmark | tmpfs | btrfs disk |
|---|---|---|
| WRITE round trip, 4 KiB FILE_SYNC (mean / p50 / p99) | 860µs / 580µs / 1.8ms | 27.5ms / 25.8ms / 71ms |
| READ round trip, 4 KiB (mean) | 22–35µs | 25µs |
| COMMIT round trip, clean (mean) | 32–51µs | 24ms |
| WRITE throughput, 32 KiB FILE_SYNC | 17–50 MiB/s | 1.1 MiB/s |

### What the numbers say

- **Commit cost dominates on real disk.** A commit (flush dirty blocks,
  persist bitmap, fsync, flip superblock) costs ~24ms on this VM's disk,
  vs ~8–10ms for a raw 4 KiB write+fsync baseline measured with
  `dd`-style probing. Every FILE_SYNC NFS write pays one commit, hence
  ~1.1 MiB/s for 32 KiB FILE_SYNC writes and 40 IOPS for 4 KiB
  write+commit at the engine level. UNSTABLE writes (no per-op commit)
  were not benchmarked; they would be far faster.
- **Reads are page-cache reads.** Both tmpfs and disk runs serve reads
  from the Linux page cache (images were just written). Cold-cache read
  numbers would be lower and were not measured.
- **tmpfs variance is high** (e.g. rand_write 28k–119k IOPS across
  runs): this VM's storage and scheduling are noisy. Treat all figures
  as order-of-magnitude, not datasheet values.
- **The snapshot number holds only for a tiny image.** It was measured with
  five 4 KiB files. In an image file `snapshot_create` reads the whole extent tree
  and marks every data block as pinned, so the time grows with the amount of data.
  It has not been measured on a large image.
- **NFS transport overhead is small** relative to commit cost: a clean
  COMMIT round trip is ~25µs on tmpfs; on disk the 24ms is the commit
  itself, not the wire.

## Results of 2026-10-02

Release build, on a development host that the record does not describe, without a
kernel mount.

| Engine benchmark | Result |
|---|---|
| seq_write, 32 MiB, 64 KiB writes, commit/4 MiB | 84.7 MiB/s |
| rand_write, 8192× 4 KiB over 64 MiB, commit/1024 | 24,529 IOPS |
| seq_read, 32 MiB, 64 KiB reads | 2,145 MiB/s |
| rand_read, 8192× 4 KiB over 64 MiB | 384,693 IOPS |
| create, 20k files in one dir, commit/2000 | 22,542 files/s |
| readdir, 20k entries | 1,199,422 entries/s |
| commit latency, 128 B dirty (mean / p50 / p99) | 181 µs / 88 µs / 1.68 ms |
| sync_write, 500× 4 KiB write + commit (mean / p50 / p99) | 741 µs / 194 µs / 5.97 ms, 1,349 IOPS |
| snapshot create+delete, 20 times | 4.0 µs/op |

| Over NFS on loopback | Result |
|---|---|
| WRITE round trip, 4 KiB FILE_SYNC (mean / p50 / p99) | 2.29 ms / 2.26 ms / 8.65 ms |
| READ round trip, 4 KiB (mean / p50 / p99) | 58 µs / 23 µs / 1.14 ms |
| COMMIT round trip (mean / p50 / p99) | 183 µs / 158 µs / 875 µs |
| WRITE throughput, 32 KiB FILE_SYNC | 8.7 MiB/s |

**Connections:** 100 clients at the same time, 10 GETATTR each, were done in 386 ms
(`p51_conn_scale`, 2026-10-03).

## Reading ahead

The engine reads ahead when a file is read in order: 64 KiB at first, twice as much
with each read, up to 1 MiB. It remembers this for the 10,000 files read last. What it
reads goes into the page cache of the operating system, so it helps image files when
the disk is slow or the client pauses between reads. An object volume keeps whole
segments in a cache of its own instead.

It does not save system calls. Measured on 2026-10-03 with a file of 10 MB, read in
4 KiB pieces (`strace -c` on `crates/churnfs-core/examples/readahead_bench.rs`, 2,560
reads):

| | pread64 calls | Time in them |
|---|---|---|
| without | 2,700 | 3.6 ms |
| with | 17,341 | 19.0 ms |

Each read still makes its own calls, and looks up the extents of what it reads ahead.
Fewer calls would need a buffer in the engine that is emptied by writes; that is not
planned.

## Files made with durable replies

The reply to a change of a name or an attribute waits for a commit
([why](architecture.md#what-a-reply-stands-for)). Measured on 2027-01-01 on a Mac mini
that was busy with other work, release build, NFS on loopback, 2 s per line:

```
CHURNFS_MEASURE_SECS=2 cargo test --release -p churnfs-nfs --test p96_durable_names measure -- --ignored --nocapture
```

*Make*: OPEN with CREATE and CLOSE. *Tar*: also 4 KiB of data with a COMMIT, and a
SETATTR, so three commits for each file. The bucket is in memory and each request to it
takes the time in the first column. *Off* is `--metadata-sync off`, which a server now
takes for image files only. A bucket was measured at the level `s3`. `local` is not
measured yet (item 3.28b in [plan-items.md](plan-items.md)).

| Store | Clients | Make: files/s (off) | Tar: files/s (off) | Make: commits/s | Make: requests/s |
|---|---|---|---|---|---|
| Image file | 1 | 52 (9,990) | 18 (48) | 52 | - |
| | 64 | 1,995 (27,027) | 741 (2,095) | 31 | - |
| | 1,000 | 9,415 (25,726) | 4,666 (6,922) | 17 | - |
| Bucket, 0 ms | 1 | 535 (12,520) | 185 (466) | 535 | 1,079 |
| | 64 | 5,297 (39,240) | 1,677 (5,159) | 83 | 166 |
| | 1,000 | 14,662 (30,018) | 7,404 (8,236) | 37 | 98 |
| Bucket, 20 ms | 1 | 19 (15,920) | 6.1 (18) | 19 | 39 |
| | 64 | 968 (39,526) | 338 (933) | 15 | 30 |
| | 1,000 | 5,761 (24,206) | 2,575 (5,792) | 8.7 | 23 |
| Bucket, 100 ms | 1 | 4.7 (10,574) | 1.6 (4.7) | 4.7 | 9.4 |
| | 64 | 282 (41,843) | 94 (279) | 4.4 | 8.8 |
| | 1,000 | 2,534 (33,023) | 790 (1,860) | 4.0 | 8.8 |

So 10,000 files that one client makes one after the other take about 190 s on this
disk, and 19 s, 520 s and 2,130 s in a bucket with 0, 20 and 100 ms; 64 clients need 5 s,
and 2 s, 10 s and 35 s.

## Directories

What the [directory records](storage-layout.md#the-directory-record) of item 5.7 changed,
2027-01-02, release build on an Apple M5 Max that was busy with other work at the time. So
the sizes are exact, and the times are only good for a comparison: one that differs by less
than a factor of two says nothing. The disk is a table in memory. Before / after:

| Files | Name, order of creation | Nodes | Bytes per name | Blocks per commit | Create | Lookup | List, per entry |
|---|---|---|---|---|---|---|---|
| 1,000,000 in one directory | 15 bytes, ascending | 166,664 / 32,208 | 683 / 132 | 335 / 1,834 | 7 / 197 µs | 24 / 16 µs | 1.7 / 0.5 µs |
| the same | 15, random | 114,465 / 32,265 | 469 / 132 | 3,387 / 1,839 | 213 / 116 µs | 13 / 11 µs | 1.2 / 0.7 µs |
| 10 in each of 100,000 | 15, one for each directory in turn | 126,187 / 39,472 | 470 / 147 | 1,345 / 610 | 23 / 10 µs | 25 / 14 µs | 1.2 / 0.5 µs |
| the same | 15, random | 145,356 / 35,024 | 541 / 130 | 4,666 / 3,513 | 266 / 154 µs | 23 / 13 µs | 3.5 / 0.4 µs |
| 100,000 in one directory | 60, random | 11,203 / 6,470 | 459 / 265 | 2,056 / 1,340 | 28 / 15 µs | 3.5 / 1.0 µs | 0.6 / 0.2 µs |
| the same | 250, random | 11,203 / 16,570 | 459 / 679 | 2,056 / 1,721 | 27 / 48 µs | 3.6 / 6.8 µs | 0.6 / 1.6 µs |

- Each commit has 1,000 creates. Its blocks are those of the last tenth, with the nodes of
  the inode tree and 64 blocks of the free-block map. Create includes the commit.
- **Worse than before**: names that are made in ascending order in one huge directory,
  since they now go to places all over it, and names of more than 210 bytes that are not.
- Renaming and removing 20,000 of the files took about as long as before. They were taken
  in an order without a pattern, which hides the largest cost, the next table.
- An object volume of 100,000 files had the same bytes per name as an image (459 / 133).

**In the order of a listing.** `ls -l`, `rm -r` and a program that reads all files take them
in the order in which READDIR gives the names. Before, that was the order of the names, and
files that were made in this order lie side by side. Now it is random for the inodes, the
extents and the data. Counted for one directory whose files were made in the order of their
names, with a commit for each 1,000 changes, before / after. Small directories are not
affected.

An object volume with 200,000 files of 4 KiB, opened again. Each request fetches a segment of
up to 2 MiB. The third figure is from after 5.6, with tree nodes and data in segments of
their own (one run):

| Step | Segments fetched, cache of 512 MiB (the default) | Cache of 64 MiB | New blocks |
|---|---|---|---|
| all names | 601 / 177 / 121 | 595 / 2,960 / 1,458 | 0 |
| then the attributes of the first 10,000 | 32 / 5,293 / 2,784 | 32 / 5,551 / 5,354 | 0 |
| then their data | 1 / 7,159 / 8,614 | 1 / 11,341 / 11,644 | 0 |
| then removing 5,000 of them | 3 / 1,959 / 1,154 | 1 / 1,504 / 1,356 | 2,560 / 18,432 (16,384 with 64 MiB) |

An image of 16 GiB with 1,000,000 empty files, blocks for each file:

| Step | Read | Written, without the free-block map |
|---|---|---|
| create | 0.39 / 10.56 | 0.27 / 1.46 |
| all names | 0.17 / 0.03 | 0 |
| attributes of the first 50,000 | 0.08 / 1.26 | 0 |
| removing them | 0.56 / 24.82 | 0.02 / 2.51 |

Repeat them with
`cargo test --release -p churnfs-core --test dir_scale -- --ignored --nocapture` and
`cargo test --release -p churnfs-object --test listing_cost -- --ignored --nocapture`.

## Extents

What writing [extents](storage-layout.md#extents) of up to 4 blocks (item 5.10) changed,
2027-01-02: an object volume in memory, release build on a Mac that was busy with other work,
one run. The sizes are exact, and the times are only good for a comparison. Before: the same
code with one block per extent (`Fs::debug_longest_extent(1)`), which gives the sizes that were
measured before 5.10. Before / after:

| Volume | Nodes of the extent tree | Bytes per block of data | Time per write, with its commits |
|---|---|---|---|
| 1 GiB in order, 64 KiB per write, commits of 64 KiB | 6,393 / 1,598 | 99.9 / 25.0 | 238 / 193 µs |
| the same, commits of 64 MiB | 6,393 / 1,598 | 99.9 / 25.0 | 177 / 147 µs |
| 1 GiB in order, 4 KiB per write, commits of 4 MiB | 6,393 / 1,604 | 99.9 / 25.1 | 11 / 10 µs |
| 120,000 files of one block | 2,926 / 2,926 | 99.9 / 99.9 | 15 / 14 µs per file |
| 120,000 files, four of ten with 2 to 16 blocks | 12,272 / 4,809 | 99.9 / 39.1 | 53 / 45 µs per file |
| 1 GiB in order, 1 MiB per write, commits of 64 MiB | 6,393 / 1,598 | 99.9 / 25.0 | 2.7 / 2.4 ms |
| then random overwrites of 4 KiB, 1,000 per commit: 10% of its blocks | 6,393 / 1,600 | 99.9 / 25.0 | 22 / 19 µs |
| 50% | 6,393 / 3,195 | 99.9 / 49.9 | 28 / 22 µs |
| 100% | 6,393 / 3,456 | 99.9 / 54.0 | 23 / 21 µs |
| 200% | 6,393 / 4,415 | 99.9 / 69.0 | 29 / 26 µs |
| 800% | 6,393 / 4,574 | 99.9 / 71.5 | 31 / 28 µs |
| then all of it once more, 1 MiB per write | 6,393 / 1,528 | 99.9 / 23.9 | 3.1 / 3.0 ms |

- Random overwrites take extents apart, and only a later write over the whole place puts them
  together again. The tree never gets larger than with one block per extent.
- So 1 TiB written in order has about 6.7 GB of these nodes instead of 27 GB (calculated).
- Small writes that are each followed by a commit gain nothing in an object volume: each commit
  begins a new segment.

Repeat it with
`cargo test --release -p churnfs-core --lib measure_the_extent_tree -- --ignored --nocapture`.

## Volumes in a bucket

`e2e/measure.sh` measures a server with a volume on RustFS through the Linux kernel client:
how fast a disk syncs, and how long it takes to unpack many small files with GNU tar. Every
run has a new volume. Afterwards `churnfs-fsck` checks it, and all files are read back from
the bucket and compared. **No figures are recorded yet**: they need a quiet machine.

```sh
caffeinate -i e2e/measure.sh 2>&1 | tee measure.log   # all of it, about 45 minutes (calculated)
e2e/measure.sh --quick                                # small sizes, about 1.5 minutes
e2e/measure.sh --unpack 1:80000:0                     # one client, all files: half an hour to an hour
e2e/measure.sh --unpack 64:80000:0 --warm             # also read back from the running server
```

It ends with two tables to paste in here. The [e2e README](../e2e/README.md#measurements)
has the other options, and the workflow that runs it on GitHub.

**The disk.** Each size is written over and over into a file that is already full, with one
`fdatasync` per write, as the [local log](local-log-design.md) does. `MEASURE_DISK=/a/directory`
measures another disk than the one of Docker. It must be a directory that Docker shares with its
containers, or the run fails. In the VM of Colima 4 KiB take about 0.1 ms. No
disk is that fast, so the VM probably does not pass the sync on, and a target for a disk that
syncs in 1 ms cannot be shown there.

**The unpack.** Files of 4 KiB, 100 in a directory. Each unpacker is a user of its own with
its own directory, and all share one mount and one connection. The columns:

| Column | Meaning |
|---|---|
| Level | When a change is confirmed ([the levels](local-log-design.md#1-the-promise)). Today always `s3`. `not verified`: the check or the comparison failed |
| Delay | How much later each answer of the store arrives (toxiproxy). 0 ms goes through it too |
| Files | Of all unpackers together |
| ms per file of one unpacker | How long one unpacker needs for a file |
| Calls per file | Operations of NFS. Each OPEN, WRITE and SETATTR here waits for a commit |
| Mean PUT | From the request of the server to the answer, with the delay |
| Requests, Sent | To the bucket during the unpack, also those of compaction and cleanup |
| Objects (waiting for deletion) | Segments, packs, table pages and manifests after the server has stopped. The GC delay is not over by then, so replaced objects are still there |
| Server memory | The peak of its container up to the end of the unpack, which may use 1.5 GiB |
| Load of host, VM | Before and after. On Linux both are the same. Stuck kernel threads count in the VM's |

GNU tar on Linux needs **four commits per file**, not the three of *Tar* above: it opens
with `O_EXCL`, and after such an OPEN the client sends a SETATTR of its own. So one
unpacker needs about 0.7 s per file at 80 ms.

## Long runs

`p7_soak` creates, writes, renames and deletes files and snapshots in an image and
checks it at the end. It drives the engine directly, not through a mount.

| Date | Operations | Machine | Duration | Result |
|---|---|---|---|---|
| 2026-10-03 | 10,000 | Linux | 11.3 s | Passed: 96 files, 1,692 snapshots, check clean |
| October 2026 | 2,000,000 | Linux | 63.5 min | Passed |
| 2026-10-12 | 2,000,000 | Mac mini, debug build | 39,608 s (about 11 h) | Passed: 1,487 files, 326 snapshots, check clean |

The runs of two million used an image of 256 MiB
([issue #3](https://github.com/heikofkoehler/churnfs/issues/3)). A run of 100 million
was started on 2026-10-02; no result was recorded. No long run was made on object
volumes or a cluster yet (item 7.9 of the [plan](plan.md)).

```sh
CHURNFS_SOAK_ITERS=2000000 cargo test --release -p churnfs-core --test p7_soak
```

## fio over a mount

Not run to measure yet. The `fio` step of the [e2e suite](../e2e/README.md) only
checks data. To measure, mount a volume, install fio (`brew install fio`,
`apt install fio`) and save this as `churnfs-fio.job`, with the directory of your
mount:

```ini
[global]
directory=/Volumes/churn/fio-test
direct=1
ioengine=sync
group_reporting=1
runtime=60

[randread-4k]
rw=randread
bs=4k
size=256m
iodepth=1
numjobs=4

[randwrite-4k]
rw=randwrite
bs=4k
size=256m
iodepth=1
numjobs=4

[seqread-1m]
rw=read
bs=1m
size=1g
iodepth=16
numjobs=1

[seqwrite-1m]
rw=write
bs=1m
size=1g
iodepth=16
numjobs=1
```

```sh
mkdir -p /Volumes/churn/fio-test
fio churnfs-fio.job --output-format=json --output=churnfs-fio-results.json
```

Add the results to this document: date, commit, fio version, IOPS and bandwidth of
each job.

## Stress test

`cargo test -p churnfs-core --test stress` (`CHURNFS_STRESS_ITERS`, default 20000).

`crates/churnfs-core/tests/stress.rs`: 20k randomized ops (create,
overlapping random writes, truncate, rename, unlink, hard link, mkdir,
snapshot create/delete) against a byte-exact in-memory shadow model.
Commits at random 1–20 op intervals; the image is reopened and `check()`ed
every 5000 ops. Snapshot isolation is probed: after snapshotting, the
live file is fully overwritten and `snapshot_read` must return the
pre-snapshot bytes. Final gate: every surviving file verified
byte-for-byte (lookup → size → full read) and `check()` clean. Passes.

**The stress test caught a real bug on its first full run** (fixed in
`store.rs` and the engine): after reopening an image that contains
snapshots, the arena live-node seed counted only blocks reachable from
the *live* tree roots. Blocks referenced exclusively by a snapshot
(a root the live tree CoW-cloned away from after the snapshot) are
allocated but uncounted, so the first `snapshot_delete` releasing such a
block underflowed `alloc_count` (`subtract with overflow` in
`free_block`). The seed now walks the union of live roots and every
snapshot record's pinned roots (`BlockArena::reachable_multi`).
