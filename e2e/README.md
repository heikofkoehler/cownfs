# Compose e2e suite

This suite runs `cownfs-server` in a container and tests it with the Linux
kernel NFSv4.0 client from other containers. With `--object` it also runs a
server on an S3 bucket (RustFS) and tests takeover, fencing and garbage
collection.

It needs Docker Compose with privileged containers and a kernel that has the
NFS client: native Linux, or OrbStack / Docker Desktop on macOS. Nothing is
mounted on the host.

```sh
e2e/run.sh            # server on an image file + two kernel clients
e2e/run.sh --object   # also the object-store tests and a server on a bucket
e2e/run.sh --keep     # leave the stack up afterwards
```

The script prints a `PASS`/`FAIL` line per step and exits non-zero if any step
failed. On failure it also prints the tail of the server log. It is not part
of CI; the "Object store (RustFS)" CI job covers the object tests without
kernel mounts.

## Files

| File | Purpose |
|---|---|
| `compose.yaml` | Services, profiles, volumes and ports |
| `run.sh` | The runner: builds, starts services, runs the steps in order |
| `Dockerfile` | `builder` stage (workspace build) and `server` stage (slim runtime) |
| `server-entrypoint.sh` | Formats the image or volume on first start, then runs the server |
| `client/Dockerfile` | Debian with `nfs-common` and `fio` |
| `client/run-client.sh` | Mounts the server and runs one test mode |

## Services

```mermaid
flowchart LR
    subgraph clients["profile: client"]
        A["client-a"]
        B["client-b"]
    end
    S["cownfs<br/>image on a Docker volume"]
    subgraph object["profile: object"]
        O1["cownfs-obj<br/>node 1"]
        O2["cownfs-obj2<br/>node 2"]
        T["object-tests<br/>cargo test"]
        R[("rustfs<br/>bucket cownfs-test")]
    end

    A -->|NFSv4.0| S
    B -->|NFSv4.0| S
    A -.->|NFSv4.0| O1
    B -.->|NFSv4.0| O2
    O1 --> R
    O2 --> R
    T --> R
```

| Service | Profile | Image | Role |
|---|---|---|---|
| `cownfs` | default | `cownfs-e2e-server` | Server on `/data/cownfs.img` (volume `cownfs-data`) |
| `client-a`, `client-b` | `client` | `cownfs-e2e-client` | Privileged kernel NFS clients, started with `compose run` |
| `rustfs` | `object` | `rustfs/rustfs:1.0.7` | S3-compatible store |
| `rustfs-init` | `object` | `curlimages/curl` | Creates the bucket `cownfs-test`, then exits |
| `cownfs-obj` | `object` | `cownfs-e2e-server` | Server on `s3://cownfs-test/e2e-<run>/vol1` |
| `cownfs-obj2` | `object` | `cownfs-e2e-server` | Second node on the same volume, used only for the takeover step |
| `object-tests` | `object` | `cownfs-e2e-builder` | Runs the `cownfs-object` store tests against RustFS |

How the pieces fit:

- **Profiles** keep services out of a plain `docker compose up`. Clients and
  the object services start only when `run.sh` asks for them.
- **Health checks** poll `/healthz` on the metrics port. `run.sh` uses
  `up --wait`, so a step starts only once the server is serving.
- **The server entrypoint** runs `cownfs-mkfs` if the image file does not
  exist, or if `COWNFS_IMAGE` is an `s3://` URI and the volume does not exist.
  Arguments from `command:` are passed to `cownfs-server`.
- **Servers run with `--grace-period-secs 0`** so clients do not wait out the
  NFS grace period after each restart. The object servers also run with
  `--gc-delay-secs 2` so deletions happen within the test.
- **Clients choose a server by name.** `COWNFS_SERVER` defaults to `cownfs`;
  the object steps pass `-e COWNFS_SERVER=cownfs-obj` or `cownfs-obj2`.
- **Each run uses a new volume prefix.** `run.sh` exports `COWNFS_RUN` (a
  timestamp), and the object volume lives under `e2e-$COWNFS_RUN` in the
  bucket.
- **RustFS is pinned** because the suite depends on its conditional-create
  behavior.

## Client modes

`client/run-client.sh <mode>` mounts `<server>:/` at `/mnt/cownfs` with
`vers=4.0,proto=tcp,hard`, runs the mode and unmounts.

| Mode | What it does |
|---|---|
| `smoke` | mkdir, append, truncate, chmod, rename, symlink, hard link, unlink; 64 MiB of random data read back after a remount; 2000 files created, listed and removed |
| `write <tag>` | Writes 200 files of varying size under `/xclient/<tag>` with a SHA-256 manifest |
| `verify <tag>` | Remounts and checks `/xclient/<tag>` against its manifest |
| `fio` | 64 MiB random write, 16 KiB blocks, 2 jobs, crc32c verification |
| `fill <tag> <MiB>` | Writes one file of random data and syncs |
| `remove <tag>` | Removes what `write` or `fill` created |
| `poke <tag>` | Writes and fsyncs one file over a soft mount, giving up after 30 s |

Remounting before a read-back drops the client's page cache, so the data comes
from the server.

## What a run does

Default steps, against the server on an image file:

1. Build the images, remove volumes from earlier runs, start `cownfs`.
2. `smoke` from client-a.
3. `write` from both clients at the same time, then each client verifies the
   other's tree.
4. `fio` from client-a.
5. Restart the server; both trees are verified again.
6. Stop the server and run `cownfs-fsck` on the image.

Additional steps with `--object`:

1. **Store tests**: `object-tests` runs the `conformance`, `manifest_log`,
   `segment_device`, `volume` and `e2e` tests of `cownfs-object` with
   `COWNFS_MINIO_REQUIRED=1`.
2. **Single node on a bucket**: `smoke`, concurrent `write`, cross-verify and
   `fio` against `cownfs-obj`; then a restart (the node takes its own volume
   over with a new epoch) and a verify.
3. **Space reclamation**: `fill` 96 MiB, check that the segment count grew by
   at least 40, `remove` the file, and wait for the count to return to within
   8 of the start with nothing pending or unreferenced. Counts come from the
   `segments:` line of `cownfs-fsck s3://...`.
4. **Crash**: `kill -9` the owner 4 s into a `write`, start it again, verify
   the tree, and wait until no unreferenced segments are left.
5. **Takeover and fencing**: start `cownfs-obj2` on the same volume. `poke`
   the old owner so it attempts a commit; it must exit with status 3. Both
   trees are then verified through the new owner.
6. Stop the new owner and run `cownfs-fsck` on the volume.

## Working with the stack by hand

`--keep` leaves everything running. Ports on the host:

| Port | Service |
|---|---|
| 22049 | NFS on `cownfs` (`COWNFS_HOST_PORT`) |
| 23049 | Metrics and `/healthz` on `cownfs` (`COWNFS_METRICS_PORT`) |
| 19000 | RustFS S3 API (`RUSTFS_HOST_PORT`), keys `minioadmin` / `minioadmin` |

`COWNFS_SIZE` (default `1G`) sets the image size or the volume's logical size.

Run from `e2e/`:

```sh
docker compose --profile client run --rm client-a smoke
```

```sh
docker compose logs -f cownfs
```

```sh
docker compose --profile client --profile object down -v
```

The last command removes the containers and volumes, including the cached
Cargo build used by `object-tests`.
