# Compose e2e suite

This suite runs `churnfs-server` in a container and tests it with the Linux
kernel NFSv4.0 client from other containers. With `--object` it also runs a
server on an S3 bucket (RustFS) and tests takeover, fencing, garbage
collection and a read replica. With `--cluster` it runs three nodes on one
volume and tests crashes, partitions, a slow store and a planned move. With
`--namespace` it runs three nodes serving a namespace of two volumes and tests
referrals, a planned move with NFS state, a whole-cluster restart and a split.

It needs Docker Compose with privileged containers and a kernel that has the
NFS client: native Linux, or OrbStack / Docker Desktop on macOS. Nothing is
mounted on the host.

```sh
e2e/run.sh                 # server on an image file + two kernel clients
e2e/run.sh --object        # also the object-store tests and a server on a bucket
e2e/run.sh --cluster       # also three nodes on one volume
e2e/run.sh --cluster-only  # the cluster steps alone
e2e/run.sh --namespace     # also a namespace of two volumes on three nodes
e2e/run.sh --namespace-only   # the namespace steps alone
e2e/run.sh --keep          # leave the stack up afterwards
```

The script prints a `PASS`/`FAIL` line per step and exits non-zero if any step
failed. On failure it also prints the tail of the server log. It runs nightly
and on demand in the Compose e2e workflow (`.github/workflows/e2e.yml`); it is
not a required PR check. On pull requests the "Object store (RustFS)" CI job
covers the object tests without kernel mounts.

The servers on a bucket run at the level [`s3`](../README.md#what-fsync-promises):
`server-entrypoint.sh` gives them no directory for a log. So a write that was confirmed has
to be there after every takeover. Only `churnfs-obj` has a log, on the volume `obj-log`, and
runs at the level `local`: what it confirmed has to be there when it starts again itself.
Without its disk, or on another node, it may lack what was confirmed in the last 10 s, and
nothing in between. `churnfs-obj3` has a log too, and runs only for that.

Tests that need no kernel client are described
[at the end](#tests-without-the-compose-suite).

## Files

| File | Purpose |
|---|---|
| `compose.yaml` | Services, profiles, volumes, ports and memory limits |
| `run.sh` | The runner: builds, starts services, runs the steps in order |
| `Dockerfile` | `builder` stage (workspace build) and `server` stage (slim runtime) |
| `server-entrypoint.sh` | Formats the image or volume on first start, then runs the server |
| `client/Dockerfile` | Debian with `nfs-common` and `fio` |
| `client/run-client.sh` | Mounts the server and runs one test mode |
| `client/users-matrix.sh` | The operations of the `users` mode, for any filesystem |
| `client/users-differences.txt` | Where churnfs may differ from ext4 in the `users` mode, each with its reason |
| `client-shell.sh` | Starts a server if needed and opens a shell in a client with it mounted |
| `ns-init.sh` | Makes the namespace volumes at `/a` and `/b` |
| `conformance.sh`, `conformance/` | pynfs and pjdfstest, see [below](#conformance-runs) |
| `client-questions.sh`, `client-questions/` | What the Linux client does, asked with a fake server, see [below](#questions-to-the-linux-client) |
| `measure.sh`, `measure/`, `client/measure-client.sh` | Measurements, see [below](#measurements) |

## Services

```mermaid
flowchart LR
    subgraph clients["profile: client"]
        A["client-a"]
        B["client-b"]
    end
    S["churnfs<br/>image on a Docker volume"]
    subgraph object["profile: object"]
        O["churnfs-obj, churnfs-obj2<br/>owner and forced taker"]
        RO["churnfs-ro<br/>read replica"]
        T["object-tests<br/>cargo test"]
    end
    subgraph cluster["profile: cluster"]
        N["node-1, node-2, node-3<br/>one owner, two standbys"]
    end
    subgraph ns["profile: ns"]
        NS["ns-1, ns-2, ns-3<br/>shared root, volumes /a /b /c"]
    end
    P["toxiproxy<br/>delays on request"]
    R[("rustfs<br/>bucket churnfs-test")]

    A -->|NFSv4.0| S
    B -->|NFSv4.0| S
    clients -.->|NFSv4.0| O
    clients -.->|NFSv4.0| RO
    clients -.->|NFSv4.0| N
    O --> R
    RO --> R
    T --> R
    N -->|"store on storenet"| P
    clients -.->|"NFSv4.0, referrals"| NS
    NS -->|"store on storenet"| P
    P --> R
```

| Service | Profile | Image | Role |
|---|---|---|---|
| `churnfs` | default | `churnfs-e2e-server` | Server on `/data/churnfs.img` (volume `churnfs-data`) |
| `churnfs-grace` | `client` | `churnfs-e2e-server` | Server on a fresh image with `--grace-period-secs 20`, for the grace step |
| `churnfs-export` | `client` | `churnfs-e2e-server` | Server with `--export` rules for three client addresses, on the network `exportnet` |
| `client-x` | `client` | `churnfs-e2e-client` | Client on `exportnet`; `CHURNFS_CLIENT_ADDR` is the last byte of its address |
| `client-a`, `client-b` | `client` | `churnfs-e2e-client` | Privileged kernel NFS clients, started with `compose run` |
| `rustfs` | `object`, `cluster`, `ns` | `rustfs/rustfs:1.0.7` | S3-compatible store |
| `rustfs-init` | `object`, `cluster`, `ns` | `curlimages/curl:8.24.0` | Creates the bucket `churnfs-test`, then exits |
| `toxiproxy` | `cluster`, `ns` | `ghcr.io/shopify/toxiproxy:2.12.0` | Between the cluster and namespace nodes and RustFS; slows the store down when told to |
| `churnfs-obj` | `object` | `churnfs-e2e-server` | Server on `s3://churnfs-test/e2e-<run>/vol1`, with its log on the volume `obj-log` |
| `churnfs-obj2` | `object` | `churnfs-e2e-server` | Second node on the same volume, started with `--force-takeover --accept-log-loss` for the fencing step |
| `churnfs-ro` | `object` | `churnfs-e2e-server` | `--read-only` replica of the same volume |
| `obj-tools` | `object` | `churnfs-e2e-server` | Runs `churnfs-fsck` on the object volume; never a server |
| `object-tests` | `object` | `churnfs-e2e-builder` | Runs the `churnfs-object` store tests against RustFS |
| `node-1`, `node-2`, `node-3` | `cluster` | `churnfs-e2e-server` | Three servers on `s3://churnfs-test/cluster-<run>/vol1` |
| `cluster-tools` | `cluster` | `churnfs-e2e-server` | Runs `churnfs-fsck` on the cluster volume; never a server |
| `ns-init` | `ns` | `churnfs-e2e-server` | Runs `ns-init.sh` before the nodes start; keeps volumes that exist. Also runs the one-off tools |
| `ns-1`, `ns-2`, `ns-3` | `ns` | `churnfs-e2e-server` | `--cluster` nodes on `s3://churnfs-test/ns-<run>` |
| `oom-probe` | `client` | `debian:bookworm-slim` | Uses more memory than its limit, once per run |

How the pieces fit:

- **Profiles** keep services out of a plain `docker compose up`. Clients and
  the object services start only when `run.sh` asks for them.
- **Health checks** poll `/healthz` on the metrics port. `run.sh` uses
  `up --wait`, so a step starts only once the server is serving. The port
  listens on loopback inside each container, except on `churnfs`, where it is
  mapped to the host.
- **The server entrypoint** runs `churnfs-mkfs` if the image file does not
  exist, or if `CHURNFS_IMAGE` is an `s3://` URI and the volume does not exist.
  Arguments from `command:` are passed to `churnfs-server`.
- **Servers run with `--grace-period-secs 0`** so clients do not wait out the
  NFS grace period after each restart. The exception is `churnfs-grace`, which
  has a 20 s grace period. The object servers also run with
  `--gc-delay-secs 2` so deletions happen within the test.
- **Clients choose a server by name.** `CHURNFS_SERVER` defaults to `churnfs`;
  the object steps pass `-e CHURNFS_SERVER=churnfs-obj` or `churnfs-obj2`.
- **Each run uses a new volume prefix.** `run.sh` exports `CHURNFS_RUN` (a
  timestamp), and the object volume lives under `e2e-$CHURNFS_RUN` in the
  bucket.
- **Cluster nodes are healthy only while they own the volume.** A standby
  runs but fails its health check, so `run.sh` finds the owner by looking for
  the healthy node.
- **Cluster timings are short**: heartbeat 0.5 s, `T` = 4 s, margin 2 s, so a
  takeover after a crash takes about 6 s. A request of a heartbeat may take
  0.8 s (a fifth of `T`), so a toxic that delays the
  store by more than that stops the owner from serving.
- **Two networks.** Cluster and namespace nodes reach the store only on
  `storenet` (as `store`) and clients on `default`. `run.sh` disconnects a
  cluster node from one network to partition it from the store or from its
  clients.
- **`store` is Toxiproxy**, which passes everything on to RustFS until a toxic
  is added. Its admin port listens on loopback inside the container only:
  `docker compose --profile cluster exec toxiproxy /toxiproxy-cli toxic add
  -t latency -n slow -a latency=80 store`, and `toxic remove -n slow store`.
  The delay applies to every chunk of an answer, not to every request, so
  measure what you get. The servers with the profile `object` and the store
  tests go to RustFS directly.
- **Memory limits.** Every service has one (`mem_limit`), with no swap on top,
  see [below](#memory-limits).
- **`exportnet` has fixed addresses** (`10.213.77.0/24`), because export rules
  go by address. If the range is taken, set `CHURNFS_EXPORT_NET` to another
  prefix, for example `10.99.1`.
- **The `ledger` volume** is mounted in the clients at `/ledger`. It keeps the
  list of acknowledged writes outside the filesystem under test.
- **Namespace nodes are healthy as soon as they serve the root**, whether or
  not they own a volume. `run.sh` finds a volume's owner from the manifest
  (`churnfs-fsck`) and the node's `serving volume` log line. Namespace nodes
  restart on exit (`restart: unless-stopped`), so a node that handed a
  volume off comes back as a fresh node.
- **The node ID** of a container is its hostname. A namespace node can get
  another one with `CHURNFS_NODE_ID`; the other containers must find it under
  that name.
- **One-off tools never run as a server's service.** A `compose run`
  container answers to its service's DNS name, so `run ... node-1` would
  make `node-1` resolve to two containers, and a client or a node building
  a referral could pick the short-lived one ("Connection refused").
  `run.sh` uses `obj-tools`, `cluster-tools` and `ns-init` instead.
- **RustFS is pinned** because the suite depends on its conditional-create
  behavior.

## Client modes

`client/run-client.sh <mode>` mounts `<server>:/` at `/mnt/churnfs` with
`vers=4.0,proto=tcp,hard`, runs the mode and unmounts. `poke`, `ledger` and
`probe-stale` mount `soft`, because their server may exit mid-request and a
hard mount would hang the container.

| Mode | What it does |
|---|---|
| `smoke` | mkdir, append, truncate, chmod, rename, symlink, hard link, unlink; 64 MiB of random data read back after a remount; 2000 files created, listed and removed |
| `write <tag>` | Writes 200 files of varying size under `/xclient/<tag>` with a SHA-256 manifest |
| `verify <tag>` | Remounts and checks `/xclient/<tag>` against its manifest |
| `fio` | 64 MiB random write, 16 KiB blocks, 2 jobs, crc32c verification |
| `fill <tag> <MiB>` | Writes one file of random data and syncs |
| `remove <tag>` | Removes what `write` or `fill` created |
| `poke <tag>` | Writes and fsyncs one file, giving up after 30 s |
| `grace <tag>` | Opens a new file right after the mount: it must succeed, take at least 3 s (the server is in its grace period) and read back after a remount |
| `nconnect` | Mounts with `nconnect=4`, writes four files at the same time and compares them after a remount, reading them at the same time. Prints the kernel version and how many connections it opened; only an I/O error or wrong data fails |
| `users` | Runs about 1700 operations and checks as owner, group member, other user and root, once on an ext4 image mounted in the container and once on churnfs, with an unmount before each phase so that the server answers. Any difference that is not in `users-differences.txt` fails, and so does an entry there that no longer occurs |
| `exports <role>` | What a client may do under the `--export` rule for its address: `admin` (makes the files, so it runs first), `denied` (no rule: disconnected, no mount), `squash`, `ro` |
| `ledger <tag> <secs>` | Writes numbered records, each fsynced, and appends a record's number and SHA-256 to `/ledger/<tag>` only after its fsync returned. After each it renames one new empty file and deletes another, without an fsync, and notes each that had no error. The time of each line is in `/ledger/<tag>.at`. Ends after three failures in a row (`LEDGER_TRIES`), or if there is a file `/ledger/<tag>.end` |
| `ledger-tail <tag>` | For a server that lost its log. Of the changes in the ledger only the last ones may be missing, and the first of these was acknowledged at most 10 s before the last one (and 1 s for its reply) |
| `ledger-verify <tag>` | Checks that every record in the ledger is present with the right content, every new name is there, and no old or deleted one |
| `ns-list <name>...` | The mounted root lists exactly these names, each on its own filesystem |
| `shell [cmd...]` | Manual testing: an interactive bash in the mount, or one command; unmounts on exit |
| `probe-stale <tag>` | Fails if the server answers and `/xclient/<tag>` is missing; an error or a refused mount passes |

`CHURNFS_SUBDIR=<dir>` makes a mode work under that directory of the mount,
for example `b` to write into the volume at `/b`, through a referral if
another node owns it.

The `users` mode covers tar but not git, which is not in the client image. The
Linux client enforces the sticky bit itself, so a server without that check
still passes here; the wire test p79 (`the_sticky_bit_protects_entries`)
covers the server side.

Remounting before a read-back drops the client's page cache, so the data comes
from the server.

## What a run does

First `oom-probe` runs once, to see that a container killed for memory is
noticed. At the end of each part a step fails if any other container was.

Default steps, against the server on an image file:

1. Build the images, remove volumes from earlier runs, start `churnfs`.
2. `smoke` from client-a.
3. `write` from both clients at the same time, then each client verifies the
   other's tree.
4. `fio` from client-a, then `users` and `nconnect`.
5. Restart the server; both trees are verified again.
6. Start `churnfs-grace` and run `grace` from client-a: the kernel client must
   wait out the grace period.
7. Start `churnfs-export` and run the four `exports` roles.
8. Stop the server and run `churnfs-fsck` on the image.

Additional steps with `--object`:

1. **Store tests**: `object-tests` runs the `conformance`, `manifest_log`,
   `segment_device`, `volume`, `e2e`, `ownership` and `sparse_files` tests of
   `churnfs-object` with `CHURNFS_MINIO_REQUIRED=1`.
2. **Single node on a bucket**: `smoke`, concurrent `write`, cross-verify,
   `fio` and `users` against `churnfs-obj`; then a restart (the node takes its own volume
   over with a new epoch) and a verify.
3. **Space reclamation**: wait until no segment is pending or unreferenced,
   then `fill` 96 MiB, check that the segment count grew by
   at least 40, `remove` the file, and wait for the count to return to within
   8 of the start with nothing pending or unreferenced. Counts come from the
   `segments:` line of `churnfs-fsck s3://...`.
4. **Crash**: `kill -9` the owner 4 s into a `write`, start it again, verify the tree,
   and wait until no unreferenced segments are left. Then the same 10 s into a `ledger`: the
   server must have read its log, and `ledger-verify` must pass.

   Then what the level `local` promises:
   - 20 times `kill -9` and a start under one `ledger`. Each start must prove that the
     process before is dead, and not wait for its session to end. `ledger-verify` passes.
   - `kill -9`, and the disk of the log is emptied. The server must refuse to start and say
     why. With `--accept-log-loss` it starts, `ledger-tail` passes, and `/status` has the loss.
   - The server is paused until `churnfs-obj3` has taken the volume, and then goes on. It
     must exit with status 3, and `ledger-tail` passes. Back on the first node, nothing of
     its old log is replayed.
5. **Read replica**: start `churnfs-ro`, write a tree on the owner, and verify
   it through the replica (retried for up to 20 s).
6. **Takeover and fencing**: start `churnfs-obj2` on the same volume with
   `--force-takeover`, and with `--accept-log-loss`, because the log of the old owner may
   have changes that are not in the bucket yet. `poke` the old owner so it attempts a
   commit; it must exit with status 3. Both trees are then verified through the new owner.
7. Stop the new owner and run `churnfs-fsck` on the volume.

Steps with `--cluster`:

1. **Start**: node-1 comes up and owns the volume. node-2 and node-3 start
   and must stay standbys. A tree is written on node-1.
2. **Crash**: a `ledger` writer runs against node-1, which is killed with
   `kill -9` after 8 s. A standby must take over, no sooner than 5 s later.
   `ledger-verify` and `verify` run against the new owner. node-1 rejoins as a
   standby.
3. **Stalled owner**: the owner is paused and another node takes over. A tree
   is written on the new owner. The old owner is resumed: `probe-stale` must
   pass and it must exit with status 3.
4. **Partition from the store**: the owner is disconnected from `storenet`.
   Another node takes over, `probe-stale` must pass on the cut-off node, and
   after reconnecting it must exit with status 3.
5. **Partition from the clients**: the owner is disconnected from `default`
   for 15 s. It must stay healthy, and owner and epoch in the manifest must
   not change.
6. **Slow store**: Toxiproxy delays every answer of the store by 80 ms. A
   request from the owner must take at least 60 ms longer than before, or the
   step would prove nothing. A `ledger` writer runs for 30 s; owner and epoch
   must not change. The delay is removed and `ledger-verify` must pass.
7. **Planned move**: `POST /handoff?to=<standby>` on the owner's admin port,
   from inside its container (the port is on loopback).
   The standby must serve within 30 s and must log that it was named as the next
   owner (`planned move`), so it did not wait `T` + margin. The old owner must exit 0, and the
   trees and the ledger are verified on the new owner. `users` runs there too.
8. **Invariants**: `churnfs-fsck` must pass and report the manifest log as OK,
   and no segment may be left pending or unreferenced.

Steps with `--namespace`:

1. **Start**: `ns-init` makes the volumes at `/a` and `/b`; three nodes
   start and the controller places both volumes on different nodes.
2. **Referrals**: the free node's root lists `a` and `b`, each on its own
   filesystem. Trees are written and read through nodes that do not own the
   volume, so the kernel follows referrals. `users` runs on `/b` that way.
3. **Planned move under I/O**: a `ledger` writer runs on `/b` while
   `POST /move?volume=b&to=<free node>` with the admin token, sent inside the free
   node's container, moves it. The new owner must serve
   within 30 s, must log that it was named as the next owner and that it took over the
   NFS state with no grace period, and every acknowledged write must be there.
4. **Snapshots by a call**: the node that serves `/a` is asked for a snapshot of `/b`
   and passes the call on. The snapshot has the tree from before and not the one
   written after it. After the restart of step 5 every node lists it, and one deletes it.
5. **Whole-cluster restart**: all nodes stop and start in reverse order. Both
   volumes come back with their trees.
6. **Split**: a tree is written under `/a/proj`, then
   `churnfs-mkfs --cluster .../c --split-from a --path /proj`. The
   controller places the new volume and `/c` holds the tree; `/a/proj` is unchanged.
7. **Invariants**: `churnfs-fsck` passes on all three volumes with the log OK.

## Conformance runs

`e2e/conformance.sh` is separate from `run.sh`, with a Compose project of its
own. It runs two public test programs, each against a server on an image file
and one on an object volume on RustFS. Every one of the four combinations gets
a new volume, and `churnfs-fsck` checks it afterwards.

- **pynfs** speaks NFSv4.0 to the server itself. About 23 minutes for each
  server, because eight tests wait for a lease to run out.
- **pjdfstest** checks POSIX behaviour through the Linux kernel client, so its
  results include what that client does itself. About 3 minutes for each.

```sh
e2e/conformance.sh                       # all four combinations
e2e/conformance.sh --pjdfstest --image   # one of them
```

Both programs are fetched at a pinned commit and built in containers
(`conformance/Dockerfile`). The runs are nightly and on demand in the
Conformance workflow (`.github/workflows/conformance.yml`); they are not a PR
check. The results are in `conformance/results/`, which git ignores.

**The lists of expected failures**, `conformance/pynfs-expected.txt` and
`conformance/pjdfstest-expected.txt`, have the reason and the item of
[the plan](../docs/plan.md) for each test. A test that fails and is not listed
fails the run, and so does a listed one that passes: a change that repairs
something takes the lines out. `conformance/compare.py` describes the form and
all rules. To get a list that fits the results of a run, with `TODO` where a
reason has to be written:

```sh
cd e2e/conformance
python3 compare.py --update pjdfstest-expected.txt image < results/pjdfstest-image/results.tsv
```

A listed test hides every other fault it would find: nothing else in these runs
notices that READDIR leaves out the third name of a directory, because RDDR4,
the only test that reads a large one, is listed.

Not covered: NFSv4.1, Kerberos, delegations, reclaim after a restart, cluster
mode, a takeover during a run, and other kernels than the one it runs on.

## Questions to the Linux client

`e2e/client-questions.sh` asks the NFSv4.0 client of the running kernel what the
design rests on: forks made by mkdir, referrals, moves, lost locks, TLS. It does
not test churnfs: a small server in Python (`client-questions/fake.py`) gives the
answers that churnfs is meant to give later, or wrong ones on purpose. What Linux
6.8 and 7.0 do is in
[the notes of item 4.11](../docs/plan-items.md#answers-of-411a), with the same
ids, and each check expects just that.

```sh
e2e/client-questions.sh --may-crash    # all, a few minutes; see below for the option
e2e/client-questions.sh --only R1,T    # one question and one group
e2e/client-questions.sh --long         # also R4 with an unused fork, 20 minutes
e2e/client-questions.sh --log /tmp/q   # answers.tsv, and wire.log with every request
python3 e2e/client-questions/fake_test.py   # the fake itself, without a kernel client
```

**Another kernel:** run it there with `--may-crash`, on a machine of its own. It needs
only Docker with privileged containers. It prints the versions first. `DIFFERENT` (exit status 1) is no fault
of churnfs: look at `wire.log`, then at the items that the heading of the
question names, and write the kernel and its answer into the notes. Exit status 2
means that it could not be asked. `NEW` is an answer that nobody had seen when the
check was written: it passes, and belongs into the notes and into the check. The
workflow `.github/workflows/client-questions.yml` runs all this nightly, on demand
for some questions, and for pull requests that change these files.

**Use a machine that may crash.** Linux 6.8 crashes (`VFS: Busy inodes after
unmount`, then an Oops in `iput_final`) if a mount is taken away with `umount
-f` while the client repeats an OPEN that is answered with GRACE and has a write
that is not saved. With `panic_on_oops` the machine restarts. This is most
likely what restarted a VM on 2027-01-01, in a run with a deliberately wrong
fake server: the same run in another VM gave that Oops. So the scripts first let
the servers give answers with which the client can finish, wait for that, and
only then unmount. In three tries by hand this order did not crash. But a kernel
that hangs in a way nobody expects may still get there, so the script begins
only on a CI runner, or with `--may-crash` on a machine of its own, and not while
other containers run, unless it gets `--shared` too. Do not change the
fake server on a machine that others use.

**R6 and R8 can leave a program that hangs in the kernel** (Linux 7.0), probably until a
restart. The script gives up a minute later and ends with 2, or with `--may-hang` by the
answers it has. Nothing is asked after such a hang: so ask each of them alone, as the
workflow does, each on a runner of its own.

**If a thread stays in the kernel:** the script looks before and after for
threads called `127.7.11.<n>-manager`. If it reports one, a mount of a container
that is gone still waits for its server. Restart the machine, or the VM of Docker.

## Measurements

`e2e/measure.sh` measures how fast a disk syncs, and how long the kernel client needs to
unpack many small files into a volume on RustFS. It has a Compose project of its own and
uses no port of the host. What it measures and what the columns of its tables mean is in
[benchmark.md](../docs/benchmark.md#volumes-in-a-bucket).

```sh
e2e/measure.sh                     # everything, about 45 minutes after the build
e2e/measure.sh --quick             # small sizes, about 1.5 minutes
e2e/measure.sh --disk              # only the disk
e2e/measure.sh --unpack 4:800:80   # 4 users, 800 files in all, 80 ms of delay
e2e/measure.sh --down              # remove what a killed run left
e2e/measure/test.sh                # does it fail when it should, and clean up?
```

The tables go to stdout, everything else to stderr. It fails, with the reason in a
line that begins with `FAIL:`, if a container ends or is killed for memory, if a
file is not as it was, if `churnfs-fsck` finds something, if an unpack takes
longer than `--limit` (7,200 s), if nothing is committed for `--stall` (120 s) during
an unpack, if the server or Docker does not answer, or if a number it needs is missing.
Only one run at a time: a second one is refused.

The client mounts with `soft`, because the kernel is shared with other containers
and a hard mount without a server cannot be removed. A request fails about 60 s after
the connection is gone. While the server keeps the connection, a request waits for ever,
also when the store is silent, so `measure.sh` watches the commits itself. To clean up
after that takes about two minutes. More than 64 unpackers measure the
limit of 64 waiting replies per connection, not the store.

The Measurements workflow (`.github/workflows/measure.yml`) runs `--quick` and the
test every night, and everything when it is started by hand with the size `full`.

## Memory limits

A container that reaches its limit is killed, and the run fails: `run.sh`
follows Docker's `oom` events, which also show containers that were removed or
restarted since. It prints `killed for memory: <container>` at once, because a
client with a hard mount hangs when its server is gone. Docker sometimes loses
that event when the container ends in the same moment, so a container that ended
with `SIGKILL` counts as well, unless Docker sent the signal.

The peaks are from two runs that cover every mode (`docker stats`,
sampled every few seconds, without the file cache that can be given back), so
short peaks may be missing:

| Service | Peak | Limit |
|---|---|---|
| `object-tests` | 1105 MiB | 4 GiB |
| `churnfs-obj` | 734 MiB | 1.5 GiB |
| `rustfs` | 571 MiB | 1.5 GiB |
| `node-1..3`, `ns-1..3`, `churnfs-obj2` | 205 MiB | 1.5 GiB |
| other servers | 93 MiB | 1.5 GiB |
| clients, `toxiproxy` | 13 MiB | 512 MiB |

## Observations

- **`nconnect` with NFSv4.0**: the kernel opens as many connections as
  asked for. Linux 6.8.0 mounted with `vers=4.0,nconnect=4` had 4
  connections to the server under parallel reads and writes, and sent requests
  on all of them.

## Running it locally

### Prerequisites

- Docker with Compose 2.23.1 or newer and privileged containers. On macOS use
  OrbStack, Docker Desktop or Colima; their Linux VM has the NFS client. On
  Linux the host kernel needs `nfs` and `nfsv4` (`modprobe nfs`).
- A few GB of disk for the images and the Cargo build. The first build
  takes several minutes; later builds reuse the Docker layer cache.
- No NFS client or Rust toolchain on the host is needed.

### Run the suites

From the repository root:

```sh
e2e/run.sh                          # image-file server and two clients
e2e/run.sh --object                 # + object store tests and a server on RustFS
e2e/run.sh --cluster-only           # three nodes on one volume
e2e/run.sh --namespace-only         # namespace on three nodes
```

Flags combine: `e2e/run.sh --object --cluster --namespace` runs
everything. Only one `run.sh` may run at a time, because they share the
Compose project name `churnfs-e2e` and the host ports (another
`COMPOSE_PROJECT_NAME` gives a run its own containers, volumes and images).
Each run starts with `down -v`, so a failed earlier run leaves nothing behind
that matters.

### Manual testing in a client shell

`e2e/client-shell.sh` opens a bash in a Linux kernel NFS client container
with a server mounted at `/mnt/churnfs` (NFSv4.0, hard mount), the same way
the tests mount it. It starts the server's stack first if it is not
running. Exiting the shell unmounts and removes the client container; the
servers keep running.

```sh
e2e/client-shell.sh                  # image-file server (churnfs)
e2e/client-shell.sh churnfs-obj       # object volume on RustFS
e2e/client-shell.sh churnfs-ro        # its read-only replica
e2e/client-shell.sh node-1           # cluster volume: name the owner
e2e/client-shell.sh ns-2 b           # namespace, starting in /b (a referral if ns-2 does not own it)
e2e/client-shell.sh ns-1 -- ls -l a b   # run one command instead of a shell
e2e/client-shell.sh --down           # stop everything and remove the volumes
```

- **Two clients**: `CHURNFS_CLIENT=client-b e2e/client-shell.sh ...` in a
  second terminal, for cross-client checks.
- **Mount options**: `MOUNT_OPTS=soft,timeo=20,retrans=1` makes calls fail
  instead of hang while you kill or partition a server.
- **Cluster volume**: only the owner serves. The script says which node owns
  the volume if you name a standby.
- **A new stack** uses the volume prefix `CHURNFS_RUN=dev`; `--down` removes
  it. A stack left by `run.sh --keep` is used as it is.
- The client has `less`, `vi`, `strace` and `fio`. Server logs:
  `docker compose -f e2e/compose.yaml --profile ns logs -f ns-1`.

### Keep a stack up and use it

`--keep` leaves the containers running after the steps. The run prints its
id (`run id: ...`); Compose needs the same `CHURNFS_RUN` in later commands, or an
`up` recreates the nodes on a different prefix. Or read it back from a namespace node:

```sh
cd e2e
export CHURNFS_RUN=$(docker compose --profile ns exec ns-1 sh -c 'echo ${CHURNFS_CLUSTER##*-}')
```

Ports on the host (image-file and RustFS only; the object, cluster and
namespace nodes are reached from the client containers):

| Port | Service |
|---|---|
| 22049 | NFS on `churnfs` (`CHURNFS_HOST_PORT`) |
| 23049 | Metrics and `/healthz` on `churnfs` (`CHURNFS_METRICS_PORT`); POST is refused. The namespace nodes open this port to each other, with the token `e2e-tests`; the other servers keep it on loopback |
| 19000 | RustFS S3 API (`RUSTFS_HOST_PORT`), keys `minioadmin` / `minioadmin` |

`CHURNFS_SIZE` (default `1G`) sets the image size or the volume's logical size.

Run a client mode against any server:

```sh
docker compose --profile client run --rm client-a smoke
docker compose --profile client run --rm --no-deps -e CHURNFS_SERVER=ns-2 \
    -e CHURNFS_SUBDIR=b client-a write mytree
```

Get a shell in a client with the namespace mounted (see also
`client-shell.sh` above):

```sh
docker compose --profile client run --rm --no-deps -e CHURNFS_SERVER=ns-1 client-a shell
```

Start a namespace by hand, without `run.sh`:

```sh
cd e2e
export CHURNFS_RUN=dev
docker compose --profile client build
docker compose --profile ns up -d --wait ns-1 ns-2 ns-3
docker compose --profile ns logs -f ns-1 ns-2 ns-3     # "serving volume <uuid> at /a ..."
```

Move a volume, see who owns it, split a directory off. Run one-off tools as
`ns-init`, not as a node: a `compose run` container answers to its service's
DNS name, so other nodes could refer clients to it instead of the node.

```sh
docker compose --profile ns exec ns-1 curl -fsS -X POST -H 'Authorization: Bearer e2e-tests' \
    'http://127.0.0.1:3049/move?volume=b&to=ns-3'
docker compose --profile ns run --rm --no-deps --entrypoint churnfs-fsck ns-init \
    --cluster s3://churnfs-test/ns-$CHURNFS_RUN/b            # "manifest: ... owner=ns-3"
docker compose --profile ns run --rm --no-deps --entrypoint churnfs-mkfs ns-init \
    --cluster s3://churnfs-test/ns-$CHURNFS_RUN/c --split-from a --path /proj
```

Planned move of a single cluster volume (profile `cluster`), on the owner:

```sh
docker compose --profile cluster exec node-1 curl -fsS -X POST \
    'http://127.0.0.1:3049/handoff?to=node-2'
```

### Tear down

```sh
docker compose --profile client --profile object --profile cluster --profile ns down -v
```

This removes the containers and volumes, including the cached Cargo build
used by `object-tests`. `docker image rm churnfs-e2e-server churnfs-e2e-client
churnfs-e2e-builder` removes the images.

### When a step fails

`run.sh` prints the tail of the server and node logs. For more, rerun with
`--keep` and use `docker compose --profile ns logs ns-1` (or the profile and
service of the failing step). A node that was fenced exits with status 3;
`docker compose ps -a` shows it.

## Tests without the Compose suite

`cargo test --workspace` runs everything that needs neither a store nor a mount. These
need more:

**Store tests on RustFS.** Without a store they are skipped, unless
`..._REQUIRED=1` is set. The "Object store (RustFS)" job of
[pr.yml](../.github/workflows/pr.yml) has the full list.

```sh
docker run -d --name churnfs-rustfs -p 9000:9000 \
    -e RUSTFS_ACCESS_KEY=minioadmin -e RUSTFS_SECRET_KEY=minioadmin rustfs/rustfs:1.0.7
curl -fsS --aws-sigv4 aws:amz:us-east-1:s3 --user minioadmin:minioadmin \
    -X PUT http://127.0.0.1:9000/churnfs-test
CHURNFS_MINIO_REQUIRED=1 cargo test -p churnfs-object --test conformance --test volume
```

| Variable | Default | Meaning |
|---|---|---|
| `CHURNFS_MINIO_ENDPOINT` | `http://127.0.0.1:9000` | The store. The name is from the time when MinIO was used; its server is no longer maintained |
| `CHURNFS_MINIO_BUCKET` | `churnfs-test` | A bucket that exists. Every run uses a prefix of its own |
| `CHURNFS_MINIO_REQUIRED` | not set | `1`: fail instead of skipping when the store does not answer |

**Long tests**, which run every night ([nightly.yml](../.github/workflows/nightly.yml)):

| Test | Command |
|---|---|
| Fuzzing of seven decoders (`fuzz_rpc_frame`, `fuzz_xdr_compound`, `fuzz_decode_node`, `fuzz_superblock`, `fuzz_referral`, `fuzz_backup`, `fuzz_local_log`), one hour each. Needs nightly Rust and `cargo-fuzz` | `cargo fuzz run <target> -- -max_total_time=3600` |
| Every order of threads in the commit coordinator (loom). Without the flag the test file is empty | `RUSTFLAGS="--cfg loom" cargo test --release -p churnfs-core --test t4_loom` |
| No acknowledged change is lost under random faults, in the engine and in the server. `CHURNFS_ACK_SECS` sets the duration, `CHURNFS_ACK_SEED` repeats a run | `cargo test --release -p churnfs-object --test ack_check ack_check_nightly -- --ignored --nocapture`<br>`cargo test --release -p churnfs-nfs --test p75_ack_check ack_check_server_nightly -- --ignored --nocapture` |
| Every change on a full disk, with all tree sizes and up to 40 snapshots | `cargo test --release -p churnfs-core --lib without_space_nothing_changes_nightly -- --ignored` |
| The server is killed again and again for an hour, image files | `cargo test --release --test t7_chaos t7_chaos_nightly -- --ignored --nocapture` |

**By hand only:** the [long run](../docs/benchmark.md#long-runs) of the engine, the
[benchmarks](../docs/benchmark.md), and the measurement of parallel reads
(`p4_parallel_reads_scale`), which needs 16 cores and nothing else running to say
anything.
