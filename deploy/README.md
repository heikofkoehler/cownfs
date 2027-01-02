# Running ChurnFS as a service

What is here:

| File | What it is |
|---|---|
| [Dockerfile](Dockerfile) | The server image: `churnfs-server` and the other programs, without root |
| [compose.yaml](compose.yaml) | An example to try: two servers and a RustFS on one Linux machine |
| [churnfs@.service](churnfs@.service) | A systemd unit, for one server on each machine |
| [churnfs.env.example](churnfs.env.example) | The settings and credentials that the unit reads |
| [check.sh](check.sh) | Builds the image and checks all of the above. The PR checks run it |

No image is published: build it yourself. For test data only, as the
[main README](../README.md) says. It also has all options of the server.

## Try it with Docker Compose

Run this from the root of the repository. The first command makes a password for the
RustFS of the example. Git and the build of the image ignore the file.

```sh
(umask 077; printf 'CHURNFS_ACCESS_KEY=churnfs\nCHURNFS_SECRET_KEY=%s\n' \
    "$(openssl rand -hex 20)" > deploy/.env)
docker compose -f deploy/compose.yaml build
docker compose -f deploy/compose.yaml up -d --wait

# A volume of 10 GiB, which appears at /vol1
docker compose -f deploy/compose.yaml run --rm tools \
    churnfs-mkfs --size 10G --cluster s3://churnfs/ns/vol1

# On the same Linux machine. Either node will do, 10.213.78.12 too
sudo mkdir -p /mnt/churn
sudo mount -t nfs -o vers=4.0 10.213.78.11:/ /mnt/churn
ls /mnt/churn/vol1
```

One of the two nodes owns the volume, the other is its spare. For the first 90 s after
a node has taken the volume over, a program that opens a file waits: that is the
grace period of NFS. To move the volume to the other node, while no program is busy with
it, since that can
[crash the kernel of the client](../docs/architecture.md#what-a-move-can-do-to-a-linux-client):

```sh
docker compose -f deploy/compose.yaml exec n1 \
    curl -X POST 'http://127.0.0.1:3049/move?volume=vol1&to=n2'
```

- Only the machine that runs Docker reaches the servers: no port is published. On
  macOS that is the virtual machine, so mount from a privileged container with
  `--network host`.
- If the network 10.213.78.0/24 is taken, put the first three numbers of another one
  into `deploy/.env` as `CHURNFS_NET`.
- `docker compose -f deploy/compose.yaml down` stops all and keeps the data. With `-v`
  it deletes the bucket.

The key of the example is the root key of its RustFS. For real use, make a key that may
list, read, write and delete objects in this one bucket.

## One server on each machine, with systemd

```sh
cargo build --release
sudo install -m 0755 target/release/churnfs-server target/release/churnfs-mkfs \
    target/release/churnfs-fsck /usr/local/bin/
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin churnfs
sudo install -m 0644 deploy/churnfs@.service /etc/systemd/system/
sudo install -d -m 0755 /etc/churnfs
sudo install -m 0600 deploy/churnfs.env.example /etc/churnfs/n1.env
sudoedit /etc/churnfs/n1.env            # keys, bucket, who may mount
sudo systemctl daemon-reload

# Once for each volume, with the keys from the same file
sudo systemd-run --pipe --wait -p User=churnfs -p EnvironmentFile=/etc/churnfs/n1.env \
    /usr/local/bin/churnfs-mkfs --size 1T --cluster s3://my-bucket/ns/vol1

sudo systemctl enable --now churnfs@n1
curl http://127.0.0.1:3049/healthz      # answers once the server serves
```

- The name after the `@` is the node ID. In a cluster every machine has to
  [resolve it](../README.md#cluster-namespace), this one too, to the address that clients
  reach. Without DNS, put a line for each node into `/etc/hosts` on all of them, like
  `10.0.0.11 n1`. `getent hosts n1` must not show a loopback address such as 127.0.1.1.
- `systemctl start` returns before the server serves. After a crash it waits 15 s for the
  session of the process before it, unless it has that one's log. If `/healthz` does not answer after that,
  `journalctl -u churnfs@n1` says why.
- An image file has to be below `/var/lib/churnfs/<node ID>`, the only directory that the
  server may write to, and to belong to `churnfs`. This makes both, before the first start
  too:

  ```sh
  sudo systemd-run --pipe --wait -p User=churnfs -p StateDirectory=churnfs/n1 \
      -p StateDirectoryMode=0700 -p UMask=0077 \
      /usr/local/bin/churnfs-mkfs --size 10G /var/lib/churnfs/n1/vol.img
  ```

  For another place, name its directory with `ReadWritePaths=` in a drop-in
  (`systemctl edit churnfs@n1`).
- The unit never makes a volume. A wrong address is an error, not an empty volume.

**What the unit protects.** The server runs as a user without rights of its own and can
get none. It sees the system read-only, and nothing of the home directories, the devices
and the processes of others. It can make only the system calls that a service needs.

## The image on real machines

```sh
docker run -d --name churnfs --network host --restart unless-stopped \
    --stop-timeout 90 --read-only --cap-drop ALL --security-opt no-new-privileges \
    --env-file /etc/churnfs/n1.docker.env \
    churnfs-deploy-server --cluster --node-id n1 \
    --export 10.0.0.0/24:rw,root_squash s3://my-bucket/ns 0.0.0.0:2049
```

- `--network host`: a node sends clients to the address that the ID of the other node
  resolves to, and always to port 2049.
- Always give `--node-id`. The default is the name of the container, which is a new one
  each time.
- The file for `--env-file` has the `AWS_...` lines of
  [churnfs.env.example](churnfs.env.example). Docker takes quotes literally.
- The other programs: `docker run --rm --env-file ... --entrypoint churnfs-mkfs
  churnfs-deploy-server ...`
- The server runs as user 10049. An image file or a file with a token that you mount
  has to belong to that user.

## Stopping, and what follows an exit

| Signal | What happens |
|---|---|
| SIGTERM, SIGINT | A [clean stop](../docs/architecture.md#stopping-a-server). It may take up to 89 s if the store and the disk hang, so give it 90 s, as the unit and the example do. A server that does not serve yet, because it waits for its volume, ends at once. Nothing was confirmed then, but the next process with its node ID may wait 15 s |
| SIGKILL, SIGHUP, SIGQUIT | A crash. Nothing that was confirmed is lost if this server is back on its disk before another has the volume. Without a log it waits 15 s. Otherwise it depends on the [level](#what-is-on-the-servers-disk) |

| Status | Meaning | The unit | Docker |
|---|---|---|---|
| 0 | Stopped, or a volume was moved away | Restarts it, unless you stopped it. After a move it comes back as a spare, or with those of [its other volumes](../docs/architecture.md#several-volumes-on-a-node) that no other node has taken | The same |
| 1 | Could not start (store, keys, node ID in use or not to be resolved, port taken), or the last commit failed | Restarts it after 2 s, as often as it takes | Restarts it, with growing pauses |
| 2 | Wrong option | Leaves it `failed` | Restarts it |
| 3 | Fenced: another node has the volume | Restarts it; it comes back as after a move | Restarts it |
| 4 | A change failed halfway | Leaves it `failed` | Restarts it |
| 101, or a signal | Crash | Restarts it | Restarts it |

If a unit is `failed` with status 1 after `systemctl stop`, the last commit failed, and
the log says what that means.

**Starts that must not repeat.** Each time a server takes a volume over, or opens an image
file after an exit that was not clean, it
[uses up file numbers](../docs/architecture.md#who-owns-a-volume) for good. So stop a
server that starts again and again with one of these:

- Status 1 without `--cluster`, after the lines `serving ...` and `server error`: the port
  is taken, or the address is not one of this machine.
- Status 1 and `... is missing, block ... needs it` in the log: the volume cannot be opened
  without that object. Run `churnfs-fsck` and [put the object
  back](../docs/architecture.md#when-an-object-is-missing).
- Status 4, a fault of the store or of the volume. Docker cannot tell one status from
  another, so stop the container by hand.

**Status 4.** Nothing of the change that failed was stored. The log names the error.

1. With an image file it can be a full disk: make room.
2. Start the server once by hand (`systemctl start churnfs@n1`). After a fault that has
   passed, that is all.
3. If it ends with 4 again, stop it, and in a cluster all nodes. Find the volume in the
   log and run `churnfs-fsck` on it.

In a cluster the volume goes to another node, and the clients send the change again, so
that node may end the same way. Each node that did stays down under the unit until you
start it, and the other volumes have fewer spares until then, or none.

## Credentials

- They are in a file that only root can read, never in a command line, where every user
  of the machine sees them. So with `docker run` use `--env-file`, not `-e NAME=value`.
- Who may use Docker can read them with `docker inspect`. Such a user is root on the
  machine anyway.
- A machine or container with a role needs no keys:
  [which are found](../README.md#object-backend). The role of an EC2 instance is used
  only with `CHURNFS_S3_INSTANCE_ROLE=1`. Keys from a file are read at the
  start, so restart the server after a change.
- The admin port listens on loopback only. If you open it, it needs a
  [token](../README.md#cluster-namespace), in a file that belongs to the user of the
  server and has mode 0600.

## Upgrade

Until the format is frozen ([item 5.19](../docs/plan-items.md#519-format-freeze-upgrade-rule-and-stored-test-volumes-s)),
a new version may refuse volumes of an old one, and two versions must not run side by
side. Stop all servers, replace the programs or the image, and start all.

With the version that brought `--durability`, a server under the unit changes its level from
`s3` to `local` by itself, since its directory is there and it is the default. Put
`--durability s3` into `CHURNFS_ARGS` if a takeover must not lose anything. Before the
update remove `--metadata-sync` from there, with any value: for a volume in a bucket the
server refuses it, exits with status 2 and is not started again.

## What is on the server's disk

The log of the last changes, at the level `local`: what was confirmed to clients and is not
in the bucket yet. [What fsync promises](../README.md#what-fsync-promises) says what a
takeover by another server loses then, and how to choose `s3` instead.

| | Level | Where the log is |
|---|---|---|
| The unit | `local` | `/var/lib/churnfs/<node ID>`, up to 8 GB. `--log-size` in `CHURNFS_ARGS` changes that |
| The image by itself | `s3` | None |
| The image with a volume that lasts, as in the example | `local` | Add `-v churnfs-n1:/var/lib/churnfs` before the name of the image, and `--log-dir /var/lib/churnfs` after it |

- Each server needs a directory of its own. A second one on the same directory exits with
  status 1.
- The directory has to belong to the user of the server: 10049 in the image. A named
  volume of Docker gets that by itself, a directory of the machine does not.
- Keep the directory with the node ID. Before you delete it, or give the machine another
  disk, stop the server cleanly: then the bucket has everything.
- The last line `durability:` in the log of the server says which level it runs at. At
  `local` it can come some time after the start, when the log has been read.
