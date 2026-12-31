#!/usr/bin/env bash
# A shell in a Linux kernel NFS client container, for manual testing.
#
#   e2e/client-shell.sh [server] [subdir] [-- cmd...]
#   e2e/client-shell.sh --down          stop everything this script started
#
# server: churnfs (default, image file), churnfs-obj, churnfs-ro (object
# volume on RustFS and its read replica), node-1..3 (three nodes on one
# volume), ns-1..3 (cluster namespace with /a and /b). The server's stack
# is started if it is not running. <server>:/ is mounted (NFSv4.0, hard)
# at /mnt/churnfs and the shell starts in it, or in <subdir> of it.
# With "-- cmd...", runs cmd there instead of a shell.
#
# Env: CHURNFS_CLIENT (client-a or client-b), MOUNT_OPTS (extra mount
# options, e.g. soft), CHURNFS_RUN (volume prefix for a new stack; default
# dev), CHURNFS_ETCD + CHURNFS_S3_CONDITIONAL=0 (namespace logs in etcd).
set -euo pipefail
cd "$(dirname "$0")"

# The names from before the rename are not read any more.
old=$(compgen -e COWNFS_ || true)
[[ -z $old ]] || { echo "error: set CHURNFS_* instead of:" $old >&2; exit 2; }

DC=(docker compose -f compose.yaml)
ALL=(--profile client --profile object --profile cluster --profile ns)

if [[ "${1:-}" == --down ]]; then
  exec "${DC[@]}" "${ALL[@]}" down -v --remove-orphans
fi

SRV=churnfs
if [[ $# -gt 0 && "$1" != -- ]]; then SRV=$1; shift; fi
SUB=""
if [[ $# -gt 0 && "$1" != -- ]]; then SUB=$1; shift; fi
[[ "${1:-}" == -- ]] && shift
export CHURNFS_RUN=${CHURNFS_RUN:-dev}
CLIENT=${CHURNFS_CLIENT:-client-a}

case "$SRV" in
  # churnfs has no profile; --profile client keeps the list non-empty
  # (bash 3.2 treats an empty array as unset under set -u).
  churnfs)               prof=(--profile client)
                         start() { "${DC[@]}" up -d --wait churnfs; } ;;
  churnfs-obj|churnfs-ro) prof=(--profile object)
                         start() { "${DC[@]}" "${prof[@]}" up -d --wait churnfs-obj
                                   [[ $SRV == churnfs-ro ]] && "${DC[@]}" "${prof[@]}" up -d --wait --no-deps churnfs-ro
                                   true; } ;;
  node-[123])            prof=(--profile cluster)
                         # Only the owner is healthy: wait for node-1, then
                         # start the standbys.
                         start() { "${DC[@]}" "${prof[@]}" up -d --wait node-1
                                   "${DC[@]}" "${prof[@]}" up -d node-2 node-3; } ;;
  ns-[123])              prof=(--profile ns)
                         start() { "${DC[@]}" "${prof[@]}" up -d --wait ns-1 ns-2 ns-3; } ;;
  *) echo "unknown server '$SRV' (churnfs, churnfs-obj, churnfs-ro, node-1..3, ns-1..3)" >&2; exit 2 ;;
esac

if ! "${DC[@]}" "${prof[@]}" ps --status running --services 2>/dev/null | grep -qx "$SRV"; then
  echo "starting $SRV (CHURNFS_RUN=$CHURNFS_RUN)..." >&2
  start
fi
# On one cluster volume only the owner serves (and is healthy); a
# standby would leave the mount hanging.
if [[ $SRV == node-* ]]; then
  health() { docker inspect -f '{{.State.Health.Status}}' "$("${DC[@]}" "${prof[@]}" ps -q "$1")" 2>/dev/null; }
  if [[ "$(health "$SRV")" != healthy ]]; then
    for n in node-1 node-2 node-3; do
      [[ "$(health $n)" == healthy ]] && { echo "$SRV is a standby; the owner is $n" >&2; exit 1; }
    done
    echo "$SRV is a standby and no node owns the volume right now" >&2; exit 1
  fi
fi
# The client image must have the shell mode: rebuild it if stale (cached).
"${DC[@]}" --profile client build -q "$CLIENT" >/dev/null 2>&1 \
  || "${DC[@]}" --profile client build "$CLIENT"

args=(--profile client run --rm --no-deps -e CHURNFS_SERVER="$SRV")
[[ -n "$SUB" ]] && args+=(-e CHURNFS_SUBDIR="$SUB")
[[ -n "${MOUNT_OPTS:-}" ]] && args+=(-e MOUNT_OPTS="$MOUNT_OPTS")
[[ -t 0 ]] || args+=(-T)
exec "${DC[@]}" "${args[@]}" "$CLIENT" shell "$@"
