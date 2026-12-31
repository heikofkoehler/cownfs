# Sharding runbook (Phase 2)

Static subtree sharding splits the namespace across independent churnfs
images, each served by its own `churnfs-server`. There is no dynamic
rebalancing in v1 — the shard map is static.

This is for image files. Volumes in a bucket appear under one root by themselves
when they are served with `--cluster`, see the
[README](../README.md#cluster-namespace).

## Shard map

A text file mapping path prefixes to shards:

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

Routing is longest-prefix match. `/data/archive` beats `/data`. No two shards may
have the same prefix.

## Provisioning

```sh
churnfs-shard init shard-map.txt     # format missing shard images (1 GiB)
churnfs-shard list shard-map.txt     # show the map
churnfs-shard route shard-map.txt /home/user   # which shard serves a path
churnfs-shard check shard-map.txt    # TCP-probe every shard
```

`check` needs `addr` as an IP address with a port, not a host name.

## Serving

One server per shard:

```sh
churnfs-server /data/shard-home.img 127.0.0.1:2049 &
churnfs-server /data/shard-data.img 127.0.0.1:2050 &
```

Clients mount each shard separately:

```sh
mount -t nfs -o vers=4.0,port=2049 127.0.0.1:/ /mnt/home
mount -t nfs -o vers=4.0,port=2050 127.0.0.1:/ /mnt/data
```

## Semantics

- Cross-shard RENAME is impossible: shards are separate mounts, so the
  client gets EXDEV (the NFSv4 equivalent, NFS4ERR_XDEV) naturally.
- Each shard replicates independently with `churnfs-replicate`
  (Phase 1), while the shard's server is stopped. `receive` has to be started
  again for each transfer, see
  [v40-scaleout.md](v40-scaleout.md#single-shard-with-read-replicas).
- Read replicas (Phase 1a) work per shard: serve a replicated shard
  image with `churnfs-server --read-only`.

## Adding a shard

1. Add a `[name]` section to the map with a prefix that no other shard has.
2. `churnfs-shard init` to format the image.
3. Start a server for it and mount it on clients.
4. Existing data does not move automatically — copy it over with any
   file-level tool, then delete the source.
