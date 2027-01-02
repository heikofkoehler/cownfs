#!/usr/bin/env bash
# Format the image on first start, then serve it on 0.0.0.0:2049
# (metrics/health on 127.0.0.1:3049 unless --admin-addr). Extra args go
# straight to churnfs-server.
# CHURNFS_IMAGE may be an object volume (s3://bucket/[root/]volume): it
# is created if it does not exist yet.
# No log on the disk of the container, so a bucket is used at the level s3: the
# steps that kill a node expect every confirmed write at the next one. A
# --log-dir in the extra args counts instead (churnfs-obj).
set -euo pipefail
# Cluster mode (plan phase 4): CHURNFS_CLUSTER=s3://bucket/root; volumes
# and junctions are made beforehand (churnfs-mkfs --cluster). The node id
# must be the name under which the other containers find this one.
if [[ -n "${CHURNFS_CLUSTER:-}" ]]; then
  exec churnfs-server --log-dir none --cluster --node-id "${CHURNFS_NODE_ID:-$(hostname)}" "$@" \
    "$CHURNFS_CLUSTER" 0.0.0.0:2049
fi
IMG=${CHURNFS_IMAGE:-/data/churnfs.img}
SIZE=${CHURNFS_SIZE:-1G}
if [[ "$IMG" == s3://* ]]; then
  out=$(churnfs-mkfs --size "$SIZE" "$IMG" 2>&1) || [[ "$out" == *"already exists"* ]] \
    || { echo "$out"; exit 1; }
  echo "$out"
elif [[ ! -f "$IMG" ]]; then
  echo "formatting $IMG ($SIZE)"
  churnfs-mkfs --size "$SIZE" "$IMG"
fi
exec churnfs-server --log-dir none "$@" "$IMG" 0.0.0.0:2049
