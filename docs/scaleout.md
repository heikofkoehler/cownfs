# Several servers for image files

How to spread **image files** over several servers with NFSv4.0: copies for reading,
one image per directory tree, and referrals that make them look like one namespace.
All of it is set up by hand; nothing moves or fails over by itself.

**Use this only if the data has to stay in image files.** Volumes in a bucket do the
same with `churnfs-server --cluster`, which finds the owner, places the volumes and
takes over after a crash: see [architecture.md](architecture.md#global-namespace) and
the [README](../README.md#cluster-namespace).

| Way | Scales | Limit |
|---|---|---|
| [Read replicas](#read-replicas) | reading | A replica lags behind, and the primary has to be stopped for each transfer |
| [Shards](#shards) | writing and capacity | Clients mount each shard; no rename or hard link between them (`EXDEV`) |
| [Shards with referrals](#referrals) | the same | Clients mount one server; one more server to run |

A single file is never spread over several servers. NFSv4.1 with pNFS could do that;
the code for it is an experiment that real clients cannot use
([nfsv41-compliance.md](nfsv41-compliance.md)).

## Read replicas

`churnfs-replicate` copies an image to another image of the same size, block by
block. After the first time it sends only what changed: blocks are never changed in
place after a commit, so comparing the old and the new trees gives exactly the new
blocks, and equal subtrees are skipped. The receiver verifies the checksums of tree
nodes and writes the superblock last. A transfer that breaks off can still leave a
damaged copy, see the [known faults](#known-faults).

A replica is served with `churnfs-server --read-only`. Every read sees one state of
the primary, which may be old. Changes get `NFS4ERR_ROFS`.

| Program | What it does |
|---|---|
| `churnfs-replicate send <image> <addr>` | One transfer. Opens the image itself, so **the primary server must be stopped** |
| `churnfs-replicate drive <image> <addr>` | Repeats `send` every `--interval` seconds (default 60). Fails while the primary server runs, like `send` |
| `churnfs-replicate status <image>` | Prints how far the replica is behind |
| `churnfs-replicate receive <image> <addr>` | Takes **one** transfer and exits. Start it again before each `send` and each round of `drive`. It overwrites the image, so check the path. It refuses a file that is no image, an image of another size, and changes for an image that is not a copy of this primary |

Primary and replica should run the same version of the programs.

What was sent last is remembered in a file beside the image, or in the one given with
`--state` ([storage-layout.md](storage-layout.md#files-beside-an-image)).

```bash
# 1. On the primary host: create the image
churnfs-mkfs --size 1G /data/primary.img

# 2. On the replica host: an image of the same size, then wait for a transfer
churnfs-mkfs --size 1G /data/replica.img
churnfs-replicate receive /data/replica.img 0.0.0.0:2050

# 3. On the primary host, while no server runs on the image
churnfs-replicate send /data/primary.img replica-host:2050

# 4. Start the servers
churnfs-server /data/primary.img 0.0.0.0:2049               # primary host
churnfs-server --read-only /data/replica.img 0.0.0.0:2049   # replica host
```

To bring the replica up to date, stop both servers and repeat steps 2 (only
`receive`), 3 and 4.

### Known faults

Found on 2026-12-31 by test and by reading the code. Failover for real data is the
cluster on object volumes.

- **If a transfer breaks off, do not use the replica** until a later `send` has
  finished. The copy can open cleanly although its free-block map and some blocks are
  from the newer state. Old files may already be unreadable, and new writes damage
  more. `churnfs-fsck` checks the structure of an image, but not the contents of
  files.
- **Delete `<image>.repl` on the primary first**, which forces a full copy, if that
  later `send` fails with `diff:` or if the replica was written to.
- `receive` overwrites a replica that was promoted or written to, without a warning.
- Of the two superblock slots of a replica only the newer one can be used: the
  free-block map of the other is not sent. If the newer slot is damaged, make the
  replica again.
- An incremental `send` leaves out blocks that only a snapshot uses, if the snapshot
  was taken after the previous `send` and the files changed since. That snapshot is
  broken on the copy.
- A standby that promotes itself (`--promote-on-primary-loss`) is experimental and
  can lose data: see
  [v40-state-partitioning.md](v40-state-partitioning.md#43-state-change-log-the-failover-story).

## Shards

Each shard is an image of its own with its own server. A text file, the shard map,
says which path belongs to which shard:

```
[home]
prefix = /home
addr = 127.0.0.1:2049
image = /data/shard-home.img

[data]
prefix = /data
addr = 127.0.0.1:2050
image = /data/shard-data.img
```

The longest matching prefix counts: `/data/archive` beats `/data`. No two shards may
have the same prefix.

```sh
churnfs-shard init shard-map.txt     # format missing shard images (1 GiB)
churnfs-shard list shard-map.txt     # show the map
churnfs-shard route shard-map.txt /home/user   # which shard serves a path
churnfs-shard check shard-map.txt    # TCP-probe every shard
```

`check` needs `addr` as an IP address with a port, not a host name. The servers do not
read the map. Start one per shard, and mount each:

```sh
churnfs-server /data/shard-home.img 127.0.0.1:2049 &
churnfs-server /data/shard-data.img 127.0.0.1:2050 &

mount -t nfs -o vers=4.0,port=2049 127.0.0.1:/ /mnt/home
mount -t nfs -o vers=4.0,port=2050 127.0.0.1:/ /mnt/data
```

Each shard can have read replicas of its own.

**To add a shard**: add a section to the map with a prefix that no other shard has,
run `churnfs-shard init`, start a server for it and mount it on the clients. Data that
exists does not move by itself: copy it with any tool that copies files, then delete
the source.

## Referrals

One more server, the referral server, holds the directories under which the shards
appear. Clients mount only this one. A LOOKUP of such a directory answers
`NFS4ERR_MOVED`; the client asks for the attribute `fs_locations`, connects to the
server it names and goes on there. Applications notice nothing. It is like a redirect
in HTTP, and part of NFSv4.0 (RFC 7530, 6.4).

```
             Client  (mounts the referral server)
               │
               ▼
        Referral server          LOOKUP /shard0 → MOVED + fs_locations
               │
      ┌────────┼────────┐
      ▼        ▼        ▼
   Shard 0  Shard 1  Shard 2     each with an image of its own
```

The file for `--referrals` has one line per target: `<inode> <server>[:port] <path>`.
An IPv6 address with a port is written `[fd00::2]:2049`: without brackets all of it is the address.
The inode is that of the directory on the referral server, the path is the one on the
shard server.

```bash
# Shard servers, each on its own
churnfs-mkfs /data/shard0.img && churnfs-server /data/shard0.img 10.0.0.10:2049 &
churnfs-mkfs /data/shard1.img && churnfs-server /data/shard1.img 10.0.0.11:2049 &

# Referral server
churnfs-mkfs /data/referral.img
churnfs-server /data/referral.img 10.0.0.1:2049 &
# Create the directories over NFS and get their inodes:
#   mkdir /mnt/shard0; mkdir /mnt/shard1
#   stat -c %i /mnt/shard0 /mnt/shard1

# referrals.conf:
# <shard0-ino> 10.0.0.10 /
# <shard1-ino> 10.0.0.11 /

# Restart the referral server with the file
churnfs-server --referrals referrals.conf /data/referral.img 10.0.0.1:2049
```

- **Port**: one other than 2049 is added to the host name as `host:port`. Whether
  kernel clients accept that is not tested, so let the shards listen on 2049.
- **Replicas**: one inode can have several lines. All go into `fs_locations`, and the
  client picks one. List replicas only for data that nobody writes: a client that is
  sent to a replica cannot write, and reads older data.
- **Tested** with our own client only (`p24_referrals`, `p66_cluster`). The Linux
  client follows referrals in the [e2e suite](../e2e/README.md), but there in cluster
  mode.

## All on one host

`churnfs-cluster init --shards N --replicas M --base-dir DIR [--ports BASE]` makes the
images and `referrals.conf` for a setup on one host, and prints the commands that
start the servers. It has nothing to do with `churnfs-server --cluster`.
