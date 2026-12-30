#!/usr/bin/env bash
# Format the image on first start, then serve it on 0.0.0.0:2049
# (metrics/health on 127.0.0.1:3049 unless --admin-addr). Extra args go
# straight to cownfs-server.
# COWNFS_IMAGE may be an object volume (s3://bucket/[root/]volume): it
# is created if it does not exist yet.
set -euo pipefail
# Cluster mode (plan phase 4): COWNFS_CLUSTER=s3://bucket/root; volumes
# and junctions are made beforehand (cownfs-mkfs --junction).
if [[ -n "${COWNFS_CLUSTER:-}" ]]; then
  exec cownfs-server --cluster "$@" "$COWNFS_CLUSTER" 0.0.0.0:2049
fi
IMG=${COWNFS_IMAGE:-/data/cownfs.img}
SIZE=${COWNFS_SIZE:-1G}
if [[ "$IMG" == s3://* ]]; then
  out=$(cownfs-mkfs --size "$SIZE" "$IMG" 2>&1) || [[ "$out" == *"already exists"* ]] \
    || { echo "$out"; exit 1; }
  echo "$out"
elif [[ ! -f "$IMG" ]]; then
  echo "formatting $IMG ($SIZE)"
  cownfs-mkfs --size "$SIZE" "$IMG"
fi
exec cownfs-server "$@" "$IMG" 0.0.0.0:2049
