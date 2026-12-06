#!/usr/bin/env bash
# Kernel NFSv4.0 client tests against a cownfs server.
#
#   run-client.sh smoke            single-client POSIX + data-integrity checks
#   run-client.sh write  <tag>     write a tree under /xclient/<tag> + manifest
#   run-client.sh verify <tag>     remount and verify /xclient/<tag> against its manifest
#   run-client.sh fio              fio random read/write with data verification
#   run-client.sh fill <tag> <MiB> write one file of random data, then sync
#   run-client.sh remove <tag>     remove what write/fill created under <tag>
#   run-client.sh poke <tag>       write one file and fsync it, give up after 30s
#                                  (makes a fenced server attempt a commit)
#
# Env: COWNFS_SERVER (default cownfs), COWNFS_PORT (2049), MOUNT_OPTS (extra).
set -uo pipefail

SERVER=${COWNFS_SERVER:-cownfs}
PORT=${COWNFS_PORT:-2049}
OPTS="vers=4.0,proto=tcp,port=${PORT},hard,timeo=50,retrans=3${MOUNT_OPTS:+,$MOUNT_OPTS}"
# poke talks to a server that may die mid-request: a hard mount would
# hang the client (and its container) forever.
[[ "${1:-}" == poke ]] && OPTS="${OPTS/hard/soft}" && OPTS="${OPTS/retrans=3/retrans=1}"
MNT=/mnt/cownfs
NAME=${CLIENT_NAME:-$(hostname)}
PASS=0; FAIL=0

log()  { echo "[$NAME] $*"; }
pass() { log "PASS  $*"; PASS=$((PASS + 1)); }
fail() { log "FAIL  $*"; FAIL=$((FAIL + 1)); }
check() { local d=$1; shift; if "$@"; then pass "$d"; else fail "$d"; fi; }

do_mount() {
  mkdir -p "$MNT"
  for i in $(seq 1 30); do
    mount -t nfs -o "$OPTS" "${SERVER}:/" "$MNT" 2>/tmp/mount.err && return 0
    sleep 1
  done
  log "mount failed: $(cat /tmp/mount.err)"; exit 2
}
do_umount() { umount "$MNT" 2>/dev/null || umount -l "$MNT" 2>/dev/null || true; }
remount() { sync; do_umount; do_mount; }
trap do_umount EXIT

finish() {
  log "summary: $PASS passed, $FAIL failed"
  [[ $FAIL -eq 0 ]]
  exit $?
}

# ---------------------------------------------------------------------------
smoke() {
  local R="$MNT/smoke-$NAME-$$"
  check "mkdir -p nested" mkdir -p "$R/a/b/c"
  check "small file write/read" bash -c "echo hello-cownfs > '$R/a/hello' && [[ \$(cat '$R/a/hello') == hello-cownfs ]]"
  check "append" bash -c "echo more >> '$R/a/hello' && [[ \$(wc -l < '$R/a/hello') -eq 2 ]]"
  check "truncate shrink" bash -c "truncate -s 5 '$R/a/hello' && [[ \$(stat -c %s '$R/a/hello') -eq 5 ]]"
  check "truncate grow (sparse)" bash -c "truncate -s 10M '$R/a/sparse' && [[ \$(stat -c %s '$R/a/sparse') -eq 10485760 ]]"
  check "chmod" bash -c "chmod 0640 '$R/a/hello' && [[ \$(stat -c %a '$R/a/hello') == 640 ]]"
  check "rename file" bash -c "mv '$R/a/hello' '$R/a/b/renamed' && [[ -f '$R/a/b/renamed' && ! -e '$R/a/hello' ]]"
  check "rename dir" bash -c "mv '$R/a/b/c' '$R/c2' && [[ -d '$R/c2' ]]"
  check "symlink" bash -c "ln -s b/renamed '$R/a/link' && [[ \$(readlink '$R/a/link') == b/renamed ]] && [[ \$(cat '$R/a/link') == hello ]]"
  check "hard link" bash -c "ln '$R/a/b/renamed' '$R/a/hard' && [[ \$(stat -c %h '$R/a/hard') -eq 2 ]]"
  check "unlink" bash -c "rm '$R/a/hard' && [[ \$(stat -c %h '$R/a/b/renamed') -eq 1 ]]"
  check "rmdir non-empty fails" bash -c "! rmdir '$R/a' 2>/dev/null"

  # 64 MiB of random data, verified after a remount (defeats the client page cache).
  dd if=/dev/urandom of=/tmp/big bs=1M count=64 status=none
  local want; want=$(sha256sum < /tmp/big)
  check "64MiB write" cp /tmp/big "$R/big"
  remount
  check "64MiB read-back after remount" bash -c "[[ \"\$(sha256sum < '$R/big')\" == '$want' ]]"

  # Large directory: create 2000 entries, list them, remove them.
  check "create 2000 files" bash -c "mkdir '$R/many' && for i in \$(seq 1 2000); do : > '$R/many/f'\$i; done"
  remount
  check "readdir 2000 entries" bash -c "[[ \$(ls -1 '$R/many' | wc -l) -eq 2000 ]]"
  check "rm -rf tree" rm -rf "$R"
  check "tree gone" bash -c "[[ ! -e '$R' ]]"
}

# ---------------------------------------------------------------------------
# Deterministic tree: N files of varying size; manifest holds sha256 sums.
write_tree() {
  local tag=$1 D="$MNT/xclient/$1"
  mkdir -p "$D"
  local n=${XCLIENT_FILES:-200}
  for i in $(seq 1 "$n"); do
    local sz=$(( (i * 7919) % 262144 + 1 ))
    head -c "$sz" /dev/urandom > "$D/file$i"
  done
  (cd "$D" && sha256sum file* > MANIFEST.sha256)
  sync
  check "wrote $n files under xclient/$tag" test -s "$D/MANIFEST.sha256"
}

verify_tree() {
  local tag=$1 D="$MNT/xclient/$1"
  remount
  check "manifest for xclient/$tag visible" test -s "$D/MANIFEST.sha256"
  check "xclient/$tag contents match manifest" bash -c "cd '$D' && sha256sum --quiet -c MANIFEST.sha256"
}

# ---------------------------------------------------------------------------
run_fio() {
  local D="$MNT/fio-$NAME"
  mkdir -p "$D"
  # Fixed block size and one pass: with variable sizes and time_based
  # looping, later passes overwrite blocks at different sizes and fio's
  # verify reports false header mismatches.
  check "fio randwrite + crc32c verify" fio --name=cownfs-verify --directory="$D" --size=64M --bs=16k \
    --rw=randwrite --ioengine=psync --numjobs=2 \
    --verify=crc32c --verify_fatal=1 --do_verify=1 --group_reporting --output=/tmp/fio.out
  tail -n 15 /tmp/fio.out
  rm -rf "$D"
}

fill() {
  mkdir -p "$MNT/fill"
  check "fill $1 with $2 MiB" bash -c "dd if=/dev/urandom of='$MNT/fill/$1' bs=1M count=$2 status=none && sync"
}

remove() {
  check "remove $1" bash -c "rm -rf '$MNT/fill/$1' '$MNT/xclient/$1' && sync"
}

# Best effort: the server may be fenced and exit mid-request.
poke() {
  local f="$MNT/poke-$1"
  timeout -k 5 30 bash -c "echo poke > '$f' && sync '$f'" 2>/dev/null
  log "poke $1 returned $? (ignored)"
  umount -l "$MNT" 2>/dev/null || true
  exit 0
}

do_mount
log "mounted ${SERVER}:/ (${OPTS})"
case "${1:-smoke}" in
  smoke)  smoke ;;
  write)  write_tree "${2:?tag}" ;;
  verify) verify_tree "${2:?tag}" ;;
  fio)    run_fio ;;
  poke)   poke "${2:?tag}" ;;
  fill)   fill "${2:?tag}" "${3:?MiB}" ;;
  remove) remove "${2:?tag}" ;;
  *) log "unknown mode $1"; exit 2 ;;
esac
finish
