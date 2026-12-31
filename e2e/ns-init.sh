#!/usr/bin/env bash
# Make the namespace for the ns e2e (plan phase 4): two volumes in the
# cluster at $CHURNFS_CLUSTER, at /a and /b. Runs again whenever compose
# (re)starts a node: volumes that exist are kept as they are.
set -uo pipefail
for v in vol1:a vol2:b; do
  out=$(churnfs-mkfs --size "${CHURNFS_SIZE:-1G}" "$CHURNFS_CLUSTER/${v%%:*}" --junction "${v##*:}" 2>&1)
  rc=$?
  echo "$out"
  if [[ $rc -ne 0 && "$out" != *"already exists"* ]]; then
    exit 1
  fi
done
