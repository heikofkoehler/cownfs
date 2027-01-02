#!/usr/bin/env bash
# Kernel NFSv4.0 client tests against a churnfs server.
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
#                                  /ledger/<tag> (a volume shared by runs),
#                                  and the time to /ledger/<tag>.at; it ends
#                                  early if there is a file /ledger/<tag>.end
#   run-client.sh ledger-verify <tag>  every acknowledged record is present
#   run-client.sh ledger-tail <tag>    only the last ones are missing, of at
#                                  most 10 s
#   run-client.sh probe-stale <tag>    a server that may be stale or gone must
#                                  not answer without xclient/<tag> (written
#                                  on the new owner): errors are fine
#
#   run-client.sh users            the same operations by several users on ext4
#                                  and on churnfs give the same results
#                                  (users-matrix.sh, users-differences.txt)
#   run-client.sh nconnect         mount with nconnect=4, write and read four
#                                  files at the same time, print how many
#                                  connections the kernel opened
#   run-client.sh exports <admin|denied|squash|ro>  what a client may do under
#                                  the --export rule for its address; admin
#                                  first, the others use its files
#
#   run-client.sh ns-list <name>...  the mounted root lists exactly these
#                                  names, each a filesystem of its own
#
#   run-client.sh shell [cmd...]   manual testing: an interactive bash in
#                                  the mount (or run cmd there), unmount
#                                  on exit. See e2e/client-shell.sh.
#
# Env: CHURNFS_SERVER (default churnfs), CHURNFS_PORT (2049), MOUNT_OPTS (extra),
# LEDGER_TRIES: so many failures in a row end `ledger` (3),
# CHURNFS_SUBDIR: work under this directory of the mount (a junction of a
# cluster namespace, possibly served by another node: a referral).
set -uo pipefail

SERVER=${CHURNFS_SERVER:-churnfs}
PORT=${CHURNFS_PORT:-2049}
OPTS="vers=4.0,proto=tcp,port=${PORT},hard,timeo=50,retrans=3${MOUNT_OPTS:+,$MOUNT_OPTS}"
# poke talks to a server that may die mid-request: a hard mount would
# hang the client (and its container) forever.
case "${1:-}" in
  poke|ledger|probe-stale) OPTS="${OPTS/hard/soft}"; OPTS="${OPTS/timeo=50/timeo=20}"
                           OPTS="${OPTS/retrans=3/retrans=1}" ;;
  nconnect) OPTS="$OPTS,nconnect=4" ;;
esac
MNT=/mnt/churnfs
BASE="$MNT${CHURNFS_SUBDIR:+/$CHURNFS_SUBDIR}"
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
  check "small file write/read" bash -c "echo hello-churnfs > '$R/a/hello' && [[ \$(cat '$R/a/hello') == hello-churnfs ]]"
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
  check "listing while files are removed" list_and_remove "$R/half" 5000
  check "rm -rf of the rest" bash -c "rm -rf '$R/half' && [[ ! -e '$R/half' ]]"
  check "rm -rf tree" rm -rf "$R"
  check "tree gone" bash -c "[[ ! -e '$R' ]]"
}

# Remove every second file while the directory is listed: each one must still be
# seen, once.
list_and_remove() {
  python3 - "$1" "$2" <<'PY'
import os, sys
d, n = sys.argv[1], int(sys.argv[2])
os.mkdir(d)
for i in range(n):
    open(f"{d}/f{i:05}", "w").close()
seen = []
for e in os.scandir(d):
    seen.append(e.name)
    if int(e.name[1:]) % 2:
        os.unlink(e.path)
want = [f"f{i:05}" for i in range(n)]
if sorted(seen) != want:
    sys.exit(f"saw {len(seen)} names, {len(set(seen))} different, of {n}")
left = len(os.listdir(d))
if left != (n + 1) // 2:
    sys.exit(f"{left} files left")
PY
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
  check "fio randwrite + crc32c verify" fio --name=churnfs-verify --directory="$D" --size=64M --bs=16k \
    --rw=randwrite --ioengine=psync --numjobs=2 \
    --verify=crc32c --verify_fatal=1 --do_verify=1 --group_reporting --output=/tmp/fio.out
  tail -n 15 /tmp/fio.out
  rm -rf "$D"
}

# Connections of this container to an NFS port (2049 is 0801).
connections() {
  awk '$4 == "01" && $3 ~ /:0801$/' /proc/net/tcp /proc/net/tcp6 | wc -l
}
# Wait for the given processes; MOST is the largest number of connections
# seen meanwhile.
wait_and_count() {
  local rc=0 n p
  for p in "$@"; do
    while kill -0 "$p" 2>/dev/null; do
      n=$(connections); (( n > MOST )) && MOST=$n
      sleep 0.05
    done
    wait "$p" || rc=1
  done
  return $rc
}
# The number of connections is an observation; only an I/O error or wrong
# data fails.
nconnect() {
  local D="$BASE/nconnect-$NAME" i pids=()
  MOST=0
  mkdir -p "$D"
  for i in 1 2 3 4; do dd if=/dev/urandom of=/tmp/nc$i bs=1M count=32 status=none; done
  for i in 1 2 3 4; do dd if=/tmp/nc$i of="$D/f$i" bs=1M conv=fsync status=none & pids+=($!); done
  check "four writers" wait_and_count "${pids[@]}"
  remount
  pids=()
  for i in 1 2 3 4; do dd if="$D/f$i" bs=1M status=none | cmp - /tmp/nc$i & pids+=($!); done
  check "four readers get what was written" wait_and_count "${pids[@]}"
  log "kernel $(uname -r): nconnect=4 opened $MOST connection(s)"
  log "mount options: $(awk -v m="$MNT" '$2 == m {print $4}' /proc/mounts)"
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
# "<n> renamed" and "<n> deleted" are changes of names that returned without
# an error: old-<n> became new-<n>, and gone-<n> went. Nothing is fsynced there.
ledger() {
  local tag=$1 secs=$2 D="$BASE/ledger/$1" L="/ledger/$1" n=0 fails=0
  mkdir -p "$D" || { log "mkdir failed"; exit 1; }
  rm -f "$L.end"; : > "$L"; : > "$L.at"
  acknowledged() { echo "$*" >> "$L"; date +%s%3N >> "$L.at"; }
  local end=$((SECONDS + secs))
  while (( SECONDS < end )) && [[ ! -e "$L.end" ]]; do
    n=$((n + 1))
    local body; body="$tag $n $(head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n')"
    if timeout -k 2 15 dd of="$D/rec-$n" conv=fsync status=none <<<"$body" 2>/dev/null; then
      acknowledged "$n $(sha256sum <<<"$body" | cut -d' ' -f1)"
      fails=0
      timeout -k 2 15 bash -c 'touch "$1/old-$2" && mv "$1/old-$2" "$1/new-$2"' - "$D" "$n" 2>/dev/null \
        && acknowledged "$n renamed"
      timeout -k 2 15 bash -c 'touch "$1/gone-$2" && rm "$1/gone-$2"' - "$D" "$n" 2>/dev/null \
        && acknowledged "$n deleted"
    else
      fails=$((fails + 1))
      (( fails >= ${LEDGER_TRIES:-3} )) && break   # the server is gone
    fi
  done
  log "ledger $tag: $(wc -l < "$L") changes acknowledged, $n rounds"
  umount -l "$MNT" 2>/dev/null || true
  [[ -s "$L" ]]; exit $?
}

kept() {  # kept <directory> <n> <what the ledger says>
  case "$3" in
    renamed) [[ -e "$1/new-$2" && ! -e "$1/old-$2" ]] ;;
    deleted) [[ -d "$1" && ! -e "$1/gone-$2" ]] ;;
    *) [[ "$(sha256sum < "$1/rec-$2" 2>/dev/null | cut -d' ' -f1)" == "$3" ]] ;;
  esac
}

ledger_verify() {
  local tag=$1 D="$BASE/ledger/$1" L="/ledger/$1" bad=0 n=0
  [[ -s "$L" ]] || { fail "ledger $tag is empty"; finish; }
  while read -r i sum; do
    n=$((n + 1))
    kept "$D" "$i" "$sum" || { bad=$((bad + 1)); log "record $i lost: $sum"; }
  done < "$L"
  check "all $n acknowledged changes of ledger $tag present ($bad lost)" test "$bad" -eq 0
}

# What a takeover without the log of the owner may lose: of the changes that were
# acknowledged one after the other, only the last ones are missing, and the first of
# these was acknowledged at most 10 s before the last one (and 1 s for its reply).
ledger_tail() {
  local tag=$1 D="$BASE/ledger/$1" L="/ledger/$1" n=0 lost=0 holes=0 first="" last="" took=0
  [[ -s "$L" ]] || { fail "ledger $tag is empty"; finish; }
  while read -r i sum at; do
    n=$((n + 1)); last=$at
    if ! kept "$D" "$i" "$sum"; then
      lost=$((lost + 1)); first=${first:-$at}
    elif [[ -n "$first" && "$sum" != deleted ]]; then   # one that never came is gone too
      holes=$((holes + 1)); log "change $i is there, but not an earlier one: $sum"
    fi
  done < <(paste -d' ' "$L" "$L.at")
  [[ -z "$first" ]] || took=$((last - first))
  log "ledger $tag: $lost of $n acknowledged changes are missing, of $took ms"
  check "no change is there without all earlier ones" test "$holes" -eq 0
  check "what is missing was acknowledged within 10 s" test "$took" -le 11000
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

# ---------------------------------------------------------------------------
# A real unmount, not the lazy one of do_umount: that can leave the old mount
# and its cache alive, and the client would answer instead of the server.
fresh_mount() {
  sync
  umount "$MNT" || { fail "plain unmount of $MNT"; finish; }
  do_mount
}

# ext4 in an image file: a real one whatever the container's own disk is.
EXT4=/mnt/ext4
mount_ext4() {
  local dev; dev=$(losetup -f) || return 1
  # A device made after the container started has no node in its /dev.
  [[ -b "$dev" ]] || mknod "$dev" b 7 "${dev#/dev/loop}" || return 1
  mount -t ext4 -o "loop=$dev" /tmp/ext4.img "$EXT4"
}
fresh_ext4() {
  sync
  umount "$EXT4" && mount_ext4 || { fail "remount of $EXT4"; finish; }
}

# Compare the results on ext4 ($1) and churnfs ($2), line by line, with the
# list of known differences. A line is a key (every field but the last) and a
# result.
users_compare() {
  awk -F ' [|] ' '
    function bad(what, key, a, b) {
      printf "%s: %s | ext4: %s | churnfs: %s\n", what, key, a, b; errors++
    }
    function split_line(from, to,   i) {
      key = $1; for (i = 2; i <= to; i++) key = key " | " $i
      value = $from
    }
    FILENAME == ARGV[1] {
      if ($0 ~ /^#/ || $0 == "") next
      n = ($1 == "observe") ? 2 : 3
      if (NF != n + 3 || $NF !~ /[^ ]/) { print "malformed or without a reason: " $0; errors++; next }
      split_line(n + 1, n)
      if (key in want_a) { print "listed twice: " key; errors++ }
      want_a[key] = value; want_b[key] = $(n + 2); next
    }
    {
      split_line(NF, NF - 1)
      if (FILENAME == ARGV[2]) {
        if (key in a) { print "twice on ext4: " key; errors++ }
        a[key] = value; order[++count] = key
      } else {
        if (key in b) { print "twice on churnfs: " key; errors++ }
        b[key] = value; if (!(key in a)) order[++count] = key
      }
    }
    END {
      for (i = 1; i <= count; i++) {
        key = order[i]
        va = (key in a) ? a[key] : "(missing)"; vb = (key in b) ? b[key] : "(missing)"
        if (key in want_a) {
          seen[key] = 1
          if (va != want_a[key] || vb != want_b[key]) bad((va == vb) ? "stale entry" : "not as listed", key, va, vb)
          else known++
        } else if (va != vb) bad("unlisted", key, va, vb)
      }
      for (key in want_a) if (!(key in seen)) { print "stale entry, no such line: " key; errors++ }
      printf "users: %d results, %d known differences, %d errors\n", count, known, errors
      exit errors > 0
    }' /e2e/users-differences.txt "$1" "$2"
}

# The matrix on one side: every phase starts without anything cached.
users_side() {  # users_side <tree> <fresh mount function> <result file>
  local m=/e2e/users-matrix.sh
  $m setup "$1" || return 1
  $2; $m act "$1" > "$3" || return 1
  $2; $m observe "$1" >> "$3" || return 1
  rm -rf "$1"
}

users() {
  local W="users-$NAME-$$" t0=$SECONDS l
  export USERS_START; USERS_START=$(date +%s)
  mkdir -p "$EXT4"
  truncate -s 64M /tmp/ext4.img
  mkfs.ext4 -q -F /tmp/ext4.img && mount_ext4 || { fail "ext4 in an image file"; finish; }
  trap 'umount "$EXT4" 2>/dev/null; do_umount' EXIT
  check "the reference is ext4" test "$(awk -v m="$EXT4" '$2 == m {print $3}' /proc/mounts)" == ext4
  log "kernel $(uname -r), ext4 on $(awk -v m="$EXT4" '$2 == m {print $1}' /proc/mounts)"

  check "matrix on ext4" users_side "$EXT4/$W" fresh_ext4 /tmp/users.ext4
  local t1=$SECONDS
  check "matrix on churnfs" users_side "$BASE/$W" fresh_mount /tmp/users.churnfs
  log "matrix took $((t1 - t0))s on ext4, $((SECONDS - t1))s on churnfs"
  # A side that stopped early would only add a "(missing)" line per result.
  [[ $FAIL -eq 0 ]] || finish

  # The reference itself, so that equal nonsense on both sides fails.
  check "at least 500 results" test "$(wc -l < /tmp/users.ext4)" -ge 500
  while read -r l; do
    check "ext4: $l" grep -qF -- "$l" /tmp/users.ext4
  done <<'LINES'
file 0600 | other | read | Permission denied
file 0640 | other | read | Permission denied
file 0640 | member | read | ok
file 0077 | owner | read | Permission denied
file 0644 | root | run | Permission denied
file 0111 | other | run | ok
directory 1777 | member | unlink | Operation not permitted
observe | new/plain-owner/d/file | f 644 1001:1001
LINES
  check "churnfs gives the same results as ext4" users_compare /tmp/users.ext4 /tmp/users.churnfs
}

# ---------------------------------------------------------------------------
# Export rules. compose.yaml gives each role an address with a rule of its
# own on churnfs-export; .13 has none.
refused() {  # refused <what> <error> <cmd...>
  local what=$1 want=$2 out; shift 2
  if out=$("$@" 2>&1); then fail "$what: it worked"; return; fi
  if [[ "$out" == *": $want" ]]; then pass "$what: $want"; else fail "$what: $out"; fi
}
owner_is() { check "$1 belongs to $2" test "$(stat -c %u:%g "$BASE/$1")" == "$2"; }
as_1001() { setpriv --reuid 1001 --regid 1001 --clear-groups "$@"; }
address_is() { check "this client is $(hostname -i)" test "$(hostname -i | awk -F. '{print $4}')" == "$1"; }

exports_admin() {
  address_is 10
  check "root creates files" bash -c "umask 077 && echo secret > '$BASE/secret'"
  check "root creates directories" bash -c "mkdir -m 0777 '$BASE/pub' && mkdir -m 0755 '$BASE/rootdir'"
  check "1001 creates a file" as_1001 bash -c "echo mine > '$BASE/pub/mine'"
  check "root gives a file away" bash -c "echo x > '$BASE/pub/given' && chown 1002:2000 '$BASE/pub/given'"
  fresh_mount
  owner_is secret 0:0; owner_is pub 0:0
  owner_is pub/mine 1001:1001; owner_is pub/given 1002:2000
}

# Runs without a mount.
exports_denied() {
  address_is 13
  timeout 10 bash -c "cat < /dev/tcp/$SERVER/$PORT" > /dev/null 2>/tmp/tcp.err; local rc=$?
  check "the server hangs up (rc $rc)" test $rc -ne 124
  check "the server was reached" bash -c "! grep -q 'refused\|resolve\|unreachable\|not known' /tmp/tcp.err"
  mkdir -p "$MNT"
  timeout -k 5 60 mount -t nfs -o "$OPTS" "${SERVER}:/" "$MNT" 2>/tmp/mount.err; rc=$?
  log "mount: rc $rc $(tr '\n' ' ' < /tmp/mount.err)"
  check "the mount fails" test $rc -ne 0
  check "nothing is mounted" bash -c "! grep -q ' $MNT ' /proc/mounts"
}

exports_squash() {
  address_is 11
  check "the caller is root" test "$(id -u)" -eq 0
  check "create in pub" bash -c "echo x > '$BASE/pub/squashed'"
  refused "read a 0600 file of root" "Permission denied" cat "$BASE/secret"
  refused "create in a 0755 directory of root" "Permission denied" touch "$BASE/rootdir/x"
  refused "chown its own file" "Operation not permitted" chown 1001 "$BASE/pub/squashed"
  refused "chmod a file of 1001" "Operation not permitted" chmod 0666 "$BASE/pub/mine"
  check "1001 is not squashed" as_1001 bash -c "echo more >> '$BASE/pub/mine'"
  fresh_mount
  owner_is pub/squashed 65534:65534
  check "1001 wrote its file" test "$(tail -n 1 "$BASE/pub/mine")" == more
}

exports_ro() {
  address_is 12
  check "the client mounted read-write" bash -c "grep ' $MNT ' /proc/mounts | grep -q ' rw,'"
  local P="$BASE/pub" before e="Read-only file system"
  before=$(cd "$BASE" && find . -printf '%P %m %U:%G %s %T@\n' | sort)
  check "root reads a 0600 file of root" test "$(cat "$BASE/secret")" == secret
  refused "create" "$e" bash -c "echo x > '$P/new'"
  refused "append" "$e" bash -c "echo x >> '$P/mine'"
  refused "mkdir" "$e" mkdir "$P/dir"
  refused "chmod" "$e" chmod 0600 "$P/mine"
  refused "rename" "$e" mv -fT "$P/mine" "$P/moved"
  refused "unlink" "$e" unlink "$P/mine"
  fresh_mount
  check "the tree is unchanged" test \
    "$(cd "$BASE" && find . -printf '%P %m %U:%G %s %T@\n' | sort)" == "$before"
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
if [[ "${1:-} ${2:-}" == "exports denied" ]]; then
  OPTS="${OPTS/hard/soft}"; OPTS="${OPTS/timeo=50/timeo=20}"; OPTS="${OPTS/retrans=3/retrans=1}"
  exports_denied
  finish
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
  ledger-tail) ledger_tail "${2:?tag}" ;;
  users)  users ;;
  nconnect) nconnect ;;
  exports) case "${2:-}" in
      admin|squash|ro) "exports_$2" ;;
      *) log "unknown role ${2:-}"; exit 2 ;;
    esac ;;
  shell)  shift; shell_mode "$@" ;;
  *) log "unknown mode $1"; exit 2 ;;
esac
finish
