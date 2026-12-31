# churnfs #3 — P7 Hardening: Benchmark & Soak Results

> **Record** of runs from 2026-10-02 to 2026-10-12, all on image files. The
> numbers belong to the code of that time. Another set, from 2026-09-29, is in
> [benchmark.md](benchmark.md). Not done yet: a long soak on object volumes, and
> one of a cluster (item 7.9 of
> [federation-readiness-plan.md](federation-readiness-plan.md)).

Date: 2026-10-02
Build: release

## Engine benchmarks (local, release)

```
seq_write      84.7 MiB/s   (32.0 MiB in 377.60ms, 64 KiB writes, commit/4MiB)
rand_write      24529 IOPS    (8192 x 4 KiB random writes over 64 MiB, commit/1024, 333.97ms)
seq_read     2145.2 MiB/s   (32.0 MiB in 14.92ms, 64 KiB reads)
rand_read      384693 IOPS    (8192 x 4 KiB random reads over 64 MiB, 21.29ms)
create          22542 files/s (20000 creates in one dir, commit/2000, 887.25ms)
readdir       1199422 entries/s (20000 entries in 16.67ms)
commit       mean  180.7µs  p50   87.6µs  p99   1.68ms   (200 commits, 128 B dirty each)
sync_write       1349 IOPS    mean  741.1µs  p50  194.3µs  p99   5.97ms   (500 x 4 KiB write+commit, 370.56ms)
snapshot        4.0µs mean/op (20 create+delete cycles)
```

## NFS loopback benchmarks (release)

```
nfs_write_rt mean   2.29ms  p50   2.26ms  p99   8.65ms   (500 x 4 KiB FILE_SYNC WRITE round trips)
nfs_read_rt  mean   57.7µs  p50   22.9µs  p99   1.14ms   (500 x 4 KiB READ round trips)
nfs_commit_rt mean  182.7µs  p50  158.1µs  p99  875.0µs   (200 COMMIT round trips)
nfs_write_bw    8.7 MiB/s   (8.0 MiB in 923.59ms, 32 KiB FILE_SYNC WRITEs)
```

Note: fio over NFS requires a kernel NFS mount, which was unavailable on the
dev host. The nfs_* loopback numbers above are the userspace-client
equivalent for context.

## Soak test

`p7_soak` with CHURNFS_SOAK_ITERS=100000000 (100M, ~3 hours at 10k iters/sec).
Workload: create/write/rename/delete/snapshot mix. Verifies the image is
clean after the run.

Status: started 2026-10-02; no result of this 100M run was recorded. For the
long soak that did finish, see
[2M-operation soak, two machines](#2m-operation-soak-two-machines-issue-3).

## 2026-10-03: 10K validation soak (post A1-A4, B1-B3)

- **Iters:** 10,000 (CHURNFS_SOAK_ITERS=10000)
- **Duration:** 11.29s
- **Result:** PASS — 96 files, 1692 snapshots, check clean.
- **Notes:** Validates delta bitmap (removed since), allocation cursor, in-place
  overwrite, vectored reads, txg error propagation, and fault
  injection harness. The longer run is in the next section.

## 2M-operation soak, two machines (issue #3)

`p7_soak` with `CHURNFS_SOAK_ITERS=2000000` on a 256 MiB image file, recorded in
[issue #3](https://github.com/heikofkoehler/churnfs/issues/3):

| Machine | Duration | Result |
|---|---|---|
| Linux | 63.5 min | PASS |
| Mac mini (2026-10-12) | 39,608 s (about 11 h) | PASS: 1,487 files, 326 live snapshots, final check clean |

The Mac run used the debug test binary. Both ran on an image file, not on a
bucket, and drove the engine directly, not through an NFS mount.

## fio over NFS

See [fio-guide.md](fio-guide.md) for the job file and procedure. Requires a
mounted NFS filesystem. The benchmark has not been run yet. The end-to-end
tests (`e2e/run.sh`) run `fio` over a kernel mount only to verify data, not to
measure.
