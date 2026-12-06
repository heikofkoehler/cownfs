#!/usr/bin/env bash
# Format the image on first start, then serve it on 0.0.0.0:2049
# (metrics/health on :3049). Extra args go straight to cownfs-server.
set -euo pipefail
IMG=${COWNFS_IMAGE:-/data/cownfs.img}
SIZE=${COWNFS_SIZE:-1G}
if [[ ! -f "$IMG" ]]; then
  echo "formatting $IMG ($SIZE)"
  cownfs-mkfs --size "$SIZE" "$IMG"
fi
exec cownfs-server "$@" "$IMG" 0.0.0.0:2049
