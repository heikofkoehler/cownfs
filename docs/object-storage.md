# Object Storage Backend (Prototype)

Date: 2026-11-11. Status: prototype — the engine runs over object
storage end-to-end (format, write, commit, reopen, snapshot, delete)
against a fake in-memory store and real MinIO. Not production-ready:
see Limitations.

## What exists

- `BlockDevice` is now a real trait object boundary. `Fs`,
  `NodeStore`/`BlockArena`, `Shared`, and `PagedBitmap` hold
  `Arc<dyn BlockDevice>` instead of `Arc<FileDevice>`. The trait keeps
  its four core methods (`block_count`, `read_block`, `write_block`,
  `sync`) and gains defaults for batch I/O (`read_blocks`,
  `write_many`), advisory locking (`lock_exclusive`/`unlock`, default:
  loud `Unsupported`), and the test hooks (fault injection, operation
  recorder). `FileDevice` implements all of them as before; the
  path-based `Fs::format`/`Fs::open` are thin wrappers over the new
  `Fs::format_on`/`Fs::open_on`, which take any device.
- `crates/cownfs-object`:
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
- `crates/cownfs-object/tests/e2e.rs`: one scenario (format, write,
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
  generations past the flip. (GC itself is not implemented; orphaned
  objects from crashed commits are harmless garbage for now.)

## Lease / fencing status

- The lease block is read/written through the device for device-based
  opens (`lease::read_lease_dev`/`write_lease_dev`); path-based opens
  keep the O_DIRECT fd path. Format writes the same empty lease block
  either way.
- The flock around lease acquire/renew/release is skipped for
  device-based opens (no file to flock). The unique-epoch +
  confirm-re-read protocol still fences stale holders, but two
  processes racing an acquire on the same device-backed image are NOT
  serialized. Single-writer discipline is the caller's job until
  conditional-write fencing lands (S3 `If-Match` / GCS generation
  preconditions on a lease object).

## Running the MinIO e2e

MinIO's open-source server is archived: dl.min.io returns 410 for all
community releases. The last GitHub-published binary still works:

```
curl -sL -o minio https://github.com/minio/minio/releases/download/RELEASE.2025-09-07T16-13-09Z/minio.linux-amd64.RELEASE.2025-09-07T16-13-09Z
chmod +x minio
MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin ./minio server /tmp/minio-data --address 127.0.0.1:9000
```

Create the bucket once (`mc mb local/cownfs-test`, or any S3 client),
then:

```
COWNFS_MINIO_REQUIRED=1 cargo test -p cownfs-object --test e2e
```

Without `COWNFS_MINIO_REQUIRED=1`, the MinIO test skips gracefully
when MinIO is unreachable. `COWNFS_MINIO_ENDPOINT` (default
`http://127.0.0.1:9000`) and `COWNFS_MINIO_BUCKET` (default
`cownfs-test`) override the target. Each run uses a unique prefix, so
reruns never collide.

## Limitations / follow-ups

1. **Object-per-block doesn't scale.** A 1 TiB filesystem is 268M
   objects; every cache miss is a 20–50 ms GET. Production needs
   segment packing (1–4 MiB objects, range GETs, segment cache). The
   write path already batches (`flush_io` → `write_many`), so packing
   hooks in at the device layer.
2. **No object GC.** Freed blocks' objects are never deleted. The
   deferred-free queue gives the two-generation safety window; a
   background pass comparing the live set (bitmap) against listed
   objects is the straightforward design.
3. **Bitmap write amplification.** `persist_bitmap_full` writes the
   whole bitmap area every commit — 8,192 PUTs per commit for a 1 TiB
   image at object-per-block. Storing the bitmap as one object per
   slot (1 PUT per commit) is the pragmatic fix; page-granular reads
   stay for very large images.
4. **No conditional-write fencing** (see Lease status above).
5. **The NFS server, mkfs, fsck, backup, and replicate binaries are
   still path-only.** Wiring them to URIs (`s3://bucket/prefix`) is a
   follow-up; the engine pieces are in place.
6. **Cold-read latency.** The existing LRU node cache, paged bitmap,
   and readahead blunt this, but a cold btree lookup is 3–4 GETs
   (~100–200 ms). Prefetch + segment cache belong with (1).

## Known engine issue found by the e2e

GitHub issue #7: `check()` fails after `snapshot_delete` + reopen
when the snapshot pinned a deleted file's blocks. The snapshot's
extent enumeration misses the block, so it never reaches the
persisted deferred-free queue; the bit stays set and the reopened
`check()` reports it allocated-but-unreachable. Pre-existing and
backend-independent (reproduces on plain files at `51fc107`). The
e2e scenario skips `check()` after snapshot-delete + reopen until
#7 is fixed.
