# fio over NFS — churnfs performance baseline

This documents how to run fio against a churnfs NFS mount for the D2
performance workstream. Run it on a machine that has the volume mounted; the
examples use a Mac with `/Volumes/churn`.

Two related programs: `cargo run --release -p churnfs-bench --bin nfs_loadgen`
generates a similar load without a kernel mount, and the `fio` mode of the
[e2e suite](../e2e/README.md) checks data, not speed.

## Prerequisites

- churnfs-server running and mounted via NFSv4.0.
- fio installed (`brew install fio` on Mac, `apt install fio` on Linux).

## Job file: churnfs-fio.job

```ini
[global]
directory=/Volumes/churn/fio-test
direct=1
ioengine=sync
group_reporting=1

[randread-4k]
rw=randread
bs=4k
size=256m
iodepth=1
numjobs=4
runtime=60

[randwrite-4k]
rw=randwrite
bs=4k
size=256m
iodepth=1
numjobs=4
runtime=60

[seqread-1m]
rw=read
bs=1m
size=1g
iodepth=16
numjobs=1
runtime=60

[seqwrite-1m]
rw=write
bs=1m
size=1g
iodepth=16
numjobs=1
runtime=60
```

## Running

```sh
mkdir -p /Volumes/churn/fio-test
fio churnfs-fio.job --output-format=json --output=churnfs-fio-results.json
```

## Recording results

Append the summary to [p7-soak-results.md](p7-soak-results.md) with:
- Date and churnfs commit hash.
- fio version and job file.
- IOPS and bandwidth for each job.
- Comparison with previous runs.
