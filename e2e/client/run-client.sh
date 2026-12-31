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
#   run-client.sh grace <tag>      a new open right after the mount waits out
#                                  the server's grace period and succeeds
#   run-client.sh ledger <tag> <secs>  write numbered records, each fsynced,
#                                  for <secs> or until the server is gone;
#                                  every acknowledged record goes to
#                                  /ledger/<tag> (a volume shared by runs)
#   run-client.sh ledger-verify <tag>  every acknowledged record is present
#   run-client.sh probe-stale <tag>    a server that may be stale or gone must
#                                  not answer without xclient/<tag> (written
#                                  on the new owner): errors are fine
#
#   run-client.sh ns-list <name>...  the mounted root lists exactly these
#                                  names, each a filesystem of its own
#
#   run-client.sh shell [cmd...]   manual testing: an interactive bash in
#                                  the mount (or run cmd there), unmount
#                                  on exit. See e2e/client-shell.sh.
#
# Env: COWNFS_SERVER (default cownfs), COWNFS_PORT (2049), MOUNT_OPTS (extra),
# COWNFS_SUBDIR: work under this directory of the mount (a junction of a
# cluster namespace, possibly served by another node: a referral).
set -uo pipefail

SERVER=${COWNFS_SERVER:-cownfs}
PORT=${COWNFS_PORT:-2049}
OPTS="vers=4.0,proto=tcp,port=${PORT},hard,timeo=50,retrans=3${MOUNT_OPTS:+,$MOUNT_OPTS}"
# poke talks to a server that may die mid-request: a hard mount would
# hang the client (and its container) forever.
case "${1:-}" in
  poke|ledger|probe-stale) OPTS="${OPTS/hard/soft}"; OPTS="${OPTS/timeo=50/timeo=20}"
                           OPTS="${OPTS/retrans=3/retrans=1}" ;;
esac
MNT=/mnt/cownfs
BASE="$MNT${COWNFS_SUBDIR:+/$COWNFS_SUBDIR}"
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
  local R="$BASE/smoke-$NAME-$$"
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
  check "symlink read-back after remount" bash -c "[[ \$(readlink '$R/a/link') == b/renamed ]]"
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
  local tag=$1 D="$BASE/xclient/$1"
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
  local tag=$1 D="$BASE/xclient/$1"
  remount
  check "manifest for xclient/$tag visible" test -s "$D/MANIFEST.sha256"
  check "xclient/$tag contents match manifest" bash -c "cd '$D' && sha256sum --quiet -c MANIFEST.sha256"
}

# ---------------------------------------------------------------------------
run_fio() {
  local D="$BASE/fio-$NAME"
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
  mkdir -p "$BASE/fill"
  check "fill $1 with $2 MiB" bash -c "dd if=/dev/urandom of='$BASE/fill/$1' bs=1M count=$2 status=none && sync"
}

remove() {
  check "remove $1" bash -c "rm -rf '$BASE/fill/$1' '$BASE/xclient/$1' && sync"
}

# Best effort: the server may be fenced and exit mid-request.
poke() {
  local f="$BASE/poke-$1"
  timeout -k 5 30 bash -c "echo poke > '$f' && sync '$f'" 2>/dev/null
  log "poke $1 returned $? (ignored)"
  umount -l "$MNT" 2>/dev/null || true
  exit 0
}

# The server just started with a grace period: it answers a new open with
# NFS4ERR_GRACE, and the kernel must retry until the period is over. The
# minimum time shows that the open really met it.
grace() {
  local f="$BASE/grace-$1" t0=$SECONDS took
  check "new open during grace succeeds" \
    timeout -k 5 90 bash -c "echo grace > '$f' && sync '$f'"
  took=$((SECONDS - t0))
  check "it waited for the grace period (${took}s)" test "$took" -ge 3
  remount
  check "content after remount" bash -c "[[ \"\$(cat '$f')\" == grace ]]"
}

# Records: rec-<n> holds "<tag> <n> <random>"; the ledger line is
# "<n> <sha256 of the content>", written only after fsync succeeded.
ledger() {
  local tag=$1 secs=$2 D="$BASE/ledger/$1" L="/ledger/$1" n=0 fails=0
  mkdir -p "$D" || { log "mkdir failed"; exit 1; }
  : > "$L"
  local end=$((SECONDS + secs))
  while (( SECONDS < end )); do
    n=$((n + 1))
    local body; body="$tag $n $(head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n')"
    if timeout -k 2 15 dd of="$D/rec-$n" conv=fsync status=none <<<"$body" 2>/dev/null; then
      echo "$n $(sha256sum <<<"$body" | cut -d' ' -f1)" >> "$L"
      fails=0
    else
      fails=$((fails + 1))
      (( fails >= 3 )) && break   # the server is gone
    fi
  done
  log "ledger $tag: $(wc -l < "$L") records acknowledged of $n attempted"
  umount -l "$MNT" 2>/dev/null || true
  [[ -s "$L" ]]; exit $?
}

ledger_verify() {
  local tag=$1 D="$BASE/ledger/$1" L="/ledger/$1" bad=0 n=0
  [[ -s "$L" ]] || { fail "ledger $tag is empty"; finish; }
  while read -r i sum; do
    n=$((n + 1))
    [[ "$(sha256sum < "$D/rec-$i" 2>/dev/null | cut -d' ' -f1)" == "$sum" ]] || { bad=$((bad + 1)); log "record $i lost"; }
  done < "$L"
  check "all $n acknowledged records of ledger $tag present ($bad lost)" test "$bad" -eq 0
}

# The namespace root lists exactly the given junctions, and each is the
# root of another filesystem (the kernel mounts it when walked into,
# following a referral if another node serves it).
ns_list() {
  local want got
  want=$(printf '%s\n' "$@" | sort | tr '\n' ' ')
  got=$(ls -1 "$MNT" | sort | tr '\n' ' ')
  check "root lists: $want" test "$got" == "$want"
  local root_dev; root_dev=$(stat -c %d "$MNT")
  for j in "$@"; do
    local dev; dev=$(timeout -k 5 60 stat -c %d "$MNT/$j/." 2>/tmp/stat.err) \
      || log "/$j: $(cat /tmp/stat.err)"
    check "/$j is a filesystem of its own (dev $dev, root $root_dev)" \
      test -n "$dev" -a "$dev" != "$root_dev"
  done
  log "mounts: $(grep " $MNT" /proc/mounts | awk '{print $1" "$2}' | tr '\n' ';')"
  finish
}

# Manual testing: a shell (or one command) in the mounted tree. The
# trap unmounts when it exits, so no exec.
shell_mode() {
  cd "$BASE" || exit 1
  if [[ $# -gt 0 ]]; then bash -c "$*"; exit $?; fi
  log "${SERVER}:/ mounted at $MNT ($OPTS)"
  log "cwd $BASE; exit (or Ctrl-D) unmounts and removes this container"
  PS1="[$NAME -> $SERVER \w]# " bash --norc -i
  exit 0
}

probe_stale() {
  local out
  out=$(timeout -k 5 30 stat "$BASE/xclient/$1/MANIFEST.sha256" 2>&1); local rc=$?
  log "probe: rc=$rc ${out%%$'\n'*}"
  umount -l "$MNT" 2>/dev/null || true
  # Stale means: the server answered, and without the new tree.
  if [[ $rc -ne 0 && "$out" == *"No such file"* ]]; then
    log "FAIL  stale read: the old owner answered without xclient/$1"; exit 1
  fi
  exit 0
}

if [[ "${1:-}" == probe-stale ]]; then
  # The server may refuse even the mount (gone, or not serving).
  mkdir -p "$MNT"
  if ! timeout -k 5 30 mount -t nfs -o "$OPTS" "${SERVER}:/" "$MNT" 2>/tmp/mount.err; then
    log "probe: mount refused ($(head -c 200 /tmp/mount.err)): not stale"; exit 0
  fi
  probe_stale "${2:?tag}"
fi
do_mount
log "mounted ${SERVER}:/ (${OPTS})"
case "${1:-smoke}" in
  smoke)  smoke ;;
  ns-list) shift; ns_list "$@" ;;
  write)  write_tree "${2:?tag}" ;;
  verify) verify_tree "${2:?tag}" ;;
  fio)    run_fio ;;
  poke)   poke "${2:?tag}" ;;
  fill)   fill "${2:?tag}" "${3:?MiB}" ;;
  remove) remove "${2:?tag}" ;;
  grace)  grace "${2:?tag}" ;;
  ledger) ledger "${2:?tag}" "${3:?secs}" ;;
  ledger-verify) ledger_verify "${2:?tag}" ;;
  shell)  shift; shell_mode "$@" ;;
  *) log "unknown mode $1"; exit 2 ;;
esac
finish
