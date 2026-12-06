# cownfs

A from-scratch userspace copy-on-write filesystem in the spirit of ZFS and Btrfs,
written in Rust and exported directly over NFSv4.0. One self-contained server
binary, mountable from any operating system with a standard NFS client — no
kernel modules, no FUSE, no NFS-Ganesha.

**Status: working prototype, not production.**

---

## Architecture

```mermaid
flowchart TD
    Clients["NFS clients<br/>Linux and macOS kernel clients"]
    NFS["cownfs-nfs<br/>RPC/XDR, NFSv4.0 COMPOUND, opens, locks, leases, referrals"]
    Engine["cownfs-core<br/>transactions, CoW B-trees, snapshots, allocator, checksums"]
    Dev{{"BlockDevice trait<br/>4 KiB blocks"}}
    File[("File backend<br/>image file or raw block device")]
    Object[("Object backend<br/>S3-compatible bucket (prototype)")]

    Clients -->|"TCP :2049"| NFS
    NFS --> Engine
    Engine --> Dev
    Dev --> File
    Dev --> Object
```

- **Engine (`cownfs-core`)**: every write allocates new 4 KiB blocks and copies
  the tree path up to the root. There is no journal: a transaction is durable
  once the next superblock generation is written to the alternate of two slots.
  CRC32C checksums are stored in parent pointers and verified on every read.
  A snapshot is a copy of the tree roots.
- **Server (`cownfs-nfs`)**: hand-written ONC RPC/XDR and NFSv4.0, including
  client ids, open owners, byte-range locks and leases. Referrals
  (`NFS4ERR_MOVED` + `fs_locations`) shard a namespace across servers.
  Prometheus metrics and `/healthz` are served on the NFS port + 1000.
- **Storage**: the engine talks only to the `BlockDevice` trait, so the same
  on-disk format runs on either backend below.

---

## Storage backends

| | File | Object |
|---|---|---|
| Backing store | Image file or raw block device | S3-compatible bucket |
| Status | Default; used by every binary | Prototype; library only |
| Implementation | `FileDevice` in `cownfs-core` | `S3ObjectDevice` in `cownfs-object` |
| Block I/O | Positional read/write | One object per 4 KiB block, GET/PUT |
| Durability | `fsync` before the superblock write | PUT acknowledgment |
| Single-writer protection | `<image>.lock` + leader lease | None yet; caller must ensure it |
| Tools (mkfs, fsck, backup, replicate) | Yes | Not wired up |

### File backend

The filesystem lives in one image file or on a raw block device.

- **Commit**: data and tree blocks are written, synced, then the superblock
  slot is written and synced. A crash at any point leaves the previous
  generation intact.
- **Exclusive open**: a non-blocking `flock` on `<image>.lock` stops a second
  writer on the same host. `fsck` and `mkfs` respect it.
- **Leader lease**: with `--node-id` and `--lease-ttl`, a lease block on the
  image fences a stale primary when the image is on shared storage.
- **Replicas**: `--read-only` servers serve the same image and pick up new
  generations; `cownfs-replicate` copies snapshot diffs to another image.

```sh
cownfs-mkfs --size 1G /tmp/cow.img
cownfs-server /tmp/cow.img 127.0.0.1:2049
```

### Object backend (prototype)

The same format, stored as objects: block `n` is the object
`<prefix>/blocks/<n, zero-padded to 20 digits>`. An image formatted on one
backend has the same layout as on the other.

- **Commit**: a PUT is atomic, so the superblock write cannot be torn. Data
  PUTs are awaited before the superblock PUT; `sync` is a no-op.
- **Sparse**: a missing object reads as a zero block.
- **Devices**: `S3ObjectDevice` (via the `object_store` crate; tested against
  MinIO and RustFS) and `MemObjectDevice`, an in-memory fake with fault
  injection for tests.

It is reachable only through the library today:

```rust
let dev = Arc::new(S3ObjectDevice::connect(
    endpoint, bucket, prefix, region, access_key, secret_key, blocks)?);
let fs = Fs::format_on(dev, blocks)?;   // later: Fs::open_on(dev)
```

Current limits:

- The server and tools accept only file paths, not bucket URIs.
- One object per block does not scale: a 1 TiB filesystem is 268M objects, and
  every cache miss is a network round trip.
- Objects of freed blocks are never deleted.
- Each commit rewrites the whole bitmap area.
- Nothing stops two servers from writing to the same prefix.

See [docs/object-storage.md](docs/object-storage.md) for details and
[docs/shared-object-design.md](docs/shared-object-design.md) for the proposed
next step: write-once objects, segment packing, safe sharing between servers
and a global namespace.

---

## Quick start

Prerequisite: a Rust toolchain ([rustup.rs](https://rustup.rs)).

```sh
git clone https://github.com/heikofkoehler/cownfs.git
cd cownfs
cargo build --release

./target/release/cownfs-mkfs --size 1G /tmp/cow.img
./target/release/cownfs-server /tmp/cow.img 127.0.0.1:2049 &
```

Mount on Linux:

```sh
sudo mkdir -p /mnt/cow
sudo mount -t nfs -o vers=4.0,port=2049 127.0.0.1:/ /mnt/cow
```

Mount on macOS (use `vers=4` if `vers=4.0` is rejected):

```sh
sudo mkdir -p /Volumes/cow
sudo mount -t nfs -o vers=4.0,tcp,port=2049,resvport 127.0.0.1:/ /Volumes/cow
```

Check and maintain an image (server stopped):

```sh
./target/release/cownfs-fsck /tmp/cow.img             # verify consistency
./target/release/cownfs-fsck --reclaim /tmp/cow.img   # also reclaim leaked blocks
./target/release/cownfs-replicate /tmp/cow.img /tmp/replica.img
```

---

## Testing

```sh
cargo test --workspace
```

`p4_parallel_reads_scale` needs 16 cores and fails on smaller hosts by design.
The object backend's store tests (engine e2e and store conformance) skip when
no S3-compatible store is reachable; set `COWNFS_MINIO_REQUIRED=1` to make them
mandatory.

### Compose e2e suite (real kernel NFS clients)

`e2e/` runs cownfs in a container and mounts it from privileged Linux
containers using the kernel NFSv4.0 client. This works on macOS too
(OrbStack / Docker Desktop), with no host mount privileges needed.

```sh
e2e/run.sh            # server + two kernel clients
e2e/run.sh --object   # also store conformance + object e2e against RustFS (S3)
e2e/run.sh --keep     # leave the stack up; server on localhost:22049
```

It covers POSIX smoke tests (rename, links, truncate, 2000-entry readdir,
64 MiB read-back after remount), two concurrent writers with cross-client
verification, `fio` randrw with crc32c verification, data surviving a server
restart, and an offline `cownfs-fsck` of the image at the end.

Nightly CI also runs fuzzing, loom models and a kill-9 chaos test.

---

## Server options

```sh
# Primary with leader lease fencing
cownfs-server --node-id primary1 --lease-ttl 30 /data/cow.img 0.0.0.0:2049

# Read-only replica
cownfs-server --read-only /data/replica.img 0.0.0.0:2050

# Referral server for sharding a namespace across servers
cownfs-server --referrals /etc/cownfs/referrals.conf /data/namespace.img 0.0.0.0:2049

# Scheduled snapshots: 24 hourly, 7 daily, 4 weekly; browse at .snapshots/
cownfs-server --snapshot-policy hourly:24,daily:7,weekly:4 /data/cow.img 0.0.0.0:2049

# Metrics and health (NFS port + 1000)
curl http://localhost:3049/metrics
curl http://localhost:3049/healthz

# Offline full backup
cownfs-backup create /data/cow.img /backups/cow.bak
```

---

## Known gaps

- **Authentication**: `AUTH_SYS` only; no Kerberos. Traffic is cleartext; use
  WireGuard, IPsec or stunnel on untrusted networks. See
  [docs/security-decisions.md](docs/security-decisions.md).
- **Features**: no ACLs or delegations. Quotas are per-UID accounting keyed by
  the client-asserted UID, not a security boundary.
- **Scale-out**: referrals are the supported path
  ([docs/v40-scaleout.md](docs/v40-scaleout.md)); pNFS and NFSv4.1 sessions
  are experimental.
- **Performance gate**: `commit_p99` regressed about 25% against the baseline
  after the bitmap CRC work and has not been re-baselined.
- **Unverified at scale**: 8× parallel read scaling (needs 16 cores), 10M-inode
  mount time, and multi-hour soak runs.

---

## Performance

Release build on a virtual disk, file backend
([docs/benchmark.md](docs/benchmark.md)):

- Sequential write: about 80 MiB/s
- File creation: about 24,000 files/s
- Snapshot create or delete: about 7 µs
- Commit: about 24 ms, so 4 KiB `FILE_SYNC` writes run at about 40 IOPS

---

## Repository layout

- [`crates/cownfs-core/`](crates/cownfs-core/) — block device trait and file
  backend, superblocks, bitmap, CoW B-tree, filesystem engine.
- [`crates/cownfs-object/`](crates/cownfs-object/) — object storage backend.
- [`crates/cownfs-nfs/`](crates/cownfs-nfs/) — RPC/XDR, NFSv4.0 server, and the
  binaries `cownfs-server`, `cownfs-backup`, `cownfs-replicate`,
  `cownfs-snapshot`, `cownfs-shard`, `cownfs-cluster`, `cownfs-ds`
  (experimental pNFS data server).
- [`crates/cownfs-mkfs/`](crates/cownfs-mkfs/), [`crates/cownfs-fsck/`](crates/cownfs-fsck/),
  [`crates/cownfs-bench/`](crates/cownfs-bench/) — formatter, checker and
  reclaimer, benchmarks.
- [`e2e/`](e2e/) — Compose suite with kernel NFS clients.
- [`docs/`](docs/) — design and operations notes. Start with
  [architecture-plan.md](docs/architecture-plan.md) (design and on-disk format),
  [garbage-collection.md](docs/garbage-collection.md),
  [snapshot-schedules.md](docs/snapshot-schedules.md) and
  [production-readiness-plan.md](docs/production-readiness-plan.md).

---

## License

[MIT](LICENSE)
