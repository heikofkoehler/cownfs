# Object Storage Backend (Prototype)

> **History.** This describes the first prototype, with one object per 4 KiB
> block. No program uses it; it remains in `churnfs-object` for tests. What
> `s3://` volumes store today is in [storage-layout.md](storage-layout.md#the-object-volume),
> the design in [shared-object-design.md](shared-object-design.md).

Date: 2026-11-11. Status: prototype — the engine runs over object
storage end-to-end (format, write, commit, reopen, snapshot, delete)
against a fake in-memory store and real MinIO.

## What exists

- `BlockDevice` is a real trait object boundary. `Fs`,
  `NodeStore`/`BlockArena`, `Shared`, and `PagedBitmap` hold
  `Arc<dyn BlockDevice>` instead of `Arc<FileDevice>`. The trait keeps
  its four core methods (`block_count`, `read_block`, `write_block`,
  `sync`) and gains defaults for batch I/O (`read_blocks`,
  `write_many`), advisory locking (`lock_exclusive`/`unlock`, default:
  loud `Unsupported`), and the test hooks (fault injection, operation
  recorder). `FileDevice` implements all of them as before; the
  path-based `Fs::format`/`Fs::open` are thin wrappers over the new
  `Fs::format_on`/`Fs::open_on`, which take any device.
- `crates/churnfs-object`:
  - `MemObjectDevice`: fake in-memory object store. Same layout and
    durability semantics as the real device (atomic PUT, strong
    read-after-write, missing object reads as zeros), plus the same
    fault injection and recorder as `FileDevice`. The backing store
    is shared behind an `Arc`, so tests model reopen as a fresh
    device over the same store.
  - `S3ObjectDevice` (feature `s3`, on by default): real S3-compatible
    backend via the `object_store` crate, with a blocking Tokio bridge
    for the engine's synchronous API. Every `write_block` awaits its
    PUT; `write_many` issues PUTs concurrently.
- `crates/churnfs-object/tests/e2e.rs`: one scenario (format, write,
  commit, reopen, verify, snapshot read, unlink, snapshot delete,
  reopen, verify) runs against the fake store, a plain file through
  `format_on`/`open_on`, and MinIO.

## Object layout

One object per 4 KiB block at `<prefix>/blocks/<n:020>` — zero-padded
so lexicographic order matches numeric order. Superblock slots, the
lease block, and bitmap areas are ordinary blocks at their block
numbers. The on-disk format is identical to a file image: an image
formatted on object storage opens via `Fs::open` and vice versa
(verified by the e2e's shared scenario, not by a mixed-backend test).

A missing object reads as a zero block (sparse), matching a freshly
created image file.

## Why the commit protocol maps well

- PUT is atomic: the superblock slot flip is a single atomic PUT, so
  the torn-write fault class disappears for the commit point. A crash
  mid-commit leaves the old slot valid, exactly as with files.
- `sync()` is a no-op: durability is PUT acknowledgment. Ordering
  (data PUTs complete before the slot PUT) holds because
  `write_block` awaits its PUT before returning.
- The deferred-free queue's two-generation safety maps directly to
  object GC: a freed block's object must not be deleted until two
  generations past the flip. (The prototype has no GC; orphaned
  objects from crashed commits stay as harmless garbage.)

## Lease / fencing status

- The lease block is read/written through the device for device-based
  opens (`lease::read_lease_dev`/`write_lease_dev`); path-based opens
  keep the O_DIRECT fd path. Format writes the same empty lease block
  either way.
- The flock around lease acquire/renew/release is skipped for
  device-based opens (no file to flock). The unique-epoch +
  confirm-re-read protocol still fences stale holders, but two
  processes racing an acquire on the same device-backed image are NOT
  serialized. Single-writer discipline is the caller's job. (Object
  volumes solve this with conditional creates of the next manifest.)

## Running the MinIO e2e

CI runs this test on RustFS; the `object` job in
[pr.yml](../.github/workflows/pr.yml) shows how to start it and create the
bucket, and `e2e/run.sh --object` does both in containers. With MinIO:

MinIO's open-source server is archived: dl.min.io returns 410 for all
community releases. The last GitHub-published binary still works:

```
curl -sL -o minio https://github.com/minio/minio/releases/download/RELEASE.2025-09-07T16-13-09Z/minio.linux-amd64.RELEASE.2025-09-07T16-13-09Z
chmod +x minio
MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin ./minio server /tmp/minio-data --address 127.0.0.1:9000
```

Create the bucket once (`mc mb local/churnfs-test`, or any S3 client),
then:

```
CHURNFS_MINIO_REQUIRED=1 cargo test -p churnfs-object --test e2e
```

Without `CHURNFS_MINIO_REQUIRED=1`, the MinIO test skips gracefully
when MinIO is unreachable. `CHURNFS_MINIO_ENDPOINT` (default
`http://127.0.0.1:9000`) and `CHURNFS_MINIO_BUCKET` (default
`churnfs-test`) override the target. Each run uses a unique prefix, so
reruns never collide.

## Limitations

These are the limits of the prototype. The right column says what `s3://`
volumes do instead.

| Prototype | Object volumes today |
|---|---|
| **Object per block doesn't scale.** A 1 TiB filesystem is 268M objects; every cache miss is a GET | Blocks are packed into segments of up to 2 MiB, with a segment cache |
| **No object GC.** Objects of freed blocks are never deleted | Dead segments are deleted, sparse ones compacted ([garbage-collection.md](garbage-collection.md#7-object-volumes)) |
| **Bitmap write amplification.** The whole bitmap area is written at every commit: 8,192 PUTs per commit for a 1 TiB image | No bitmap: block numbers count up and are never used again |
| **No conditional-write fencing** (see Lease status above) | The next manifest is created only if it does not exist |
| **No program can use it** | mkfs, server and fsck take `s3://` URIs; backup, replicate, snapshot and xattr do not |
| **Cold-read latency.** A cold B-tree lookup is 3–4 GETs | Whole segments are read and cached |

## Engine issue found by the e2e (fixed)

GitHub issue #7: `check()` failed after `snapshot_delete` + reopen on
every backend. Refcount changes on committed nodes exist only in memory,
so the counts encoded in node blocks can be stale. They are no longer
used: shared nodes are counted when an image with snapshots is opened,
and every other node has one owner.
