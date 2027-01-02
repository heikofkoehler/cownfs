#!/usr/bin/env bash
# The client side of ../measure.sh: measures the disk, or unpacks an archive
# into a mount with many users at once.
#
#   disk N4 N64 N8M      writes with fdatasync; prints rows of a table. No mount
#   hold SECS            the main process: mounts, and unmounts when it ends
#   prepare U F          the archive of F files, and a directory for each unpacker
#   unpack U SECS        U users unpack it at once; prints seconds=S
#   verify U F SECS      checksums, modes, times, sizes and owners
#   leave                ends what runs on the mount, and unmounts
set -uo pipefail

MNT=/mnt/churnfs
WORK=/work                         # not on the mount
LOG=/disk/churnfs-measure.tmp
MTIME=1700000000
# Soft: the kernel is shared with other containers, and a hard mount without a
# server cannot be removed. A request fails about 60 s after the connection is
# gone. While the server keeps it, a request waits for ever, as on a hard mount.
OPTS=vers=4.0,proto=tcp,soft,timeo=100,retrans=2

die() { echo "$*" >&2; exit 1; }
mounted() { grep -q " $MNT nfs" /proc/mounts; }
uid() { echo $((20000 + $1)); }
as() { local id; id=$(uid "$1"); shift; exec setpriv --reuid "$id" --regid "$id" --clear-groups "$@"; }

# end <program...>: kills them. Fails when none is left. One by one, since
# pkill takes no more than 15 characters.
end() {
  local name found=1
  for name in "$@"; do pkill -KILL -x "$name" && found=0; done
  return $found
}

leave() {
  local limit=$((SECONDS + 70)) alone=0
  rm -f /run/mounted
  # The programs go first. umount -f only fails the requests that wait now: a
  # program goes on, or closes its files in the kernel, and waits again. So both
  # are repeated. umount -l is the last: after it no umount -f finds the mount.
  while ((SECONDS < limit && alone < 3)); do
    pkill -KILL -f 'measure-client.sh (prepare|unpack|verify) '
    if end tar sha256sum find mkdir chown; then alone=0; else ((++alone)); fi
    ((alone == 1)) || sleep 1
    mounted && timeout -s KILL 10 umount -f "$MNT" 2>/dev/null
    ((alone)) && ! mounted && return 0
  done
  mounted && umount -l "$MNT" 2>/dev/null
  ! mounted
}

# Waits for the background jobs, one for each unpacker, and ends with the
# first failure. Their messages are in err.<unpacker>.
START=$SECONDS
wait_all() {  # wait_all <unpackers> <limit> <what>
  local i rc
  exec 3>&2 2>/dev/null            # bash itself reports each job that is killed
  for ((i = 0; i < $1; i++)); do
    wait -n && continue
    rc=$?
    if ((rc == 137 && SECONDS - START >= $2)); then
      echo "$3 was not done after the limit of $2 s" >&3
    else
      echo "$3 ended with status $rc" >&3
    fi
    cat "$WORK"/err.* | head -n 5 >&3
    end tar sha256sum find
    exit 1
  done
}

case "${1:-}" in
disk)
  trap 'rm -f "$LOG"' EXIT
  trap 'exit 1' TERM INT
  echo "filesystem=$(df --output=fstype,source /disk | awk 'NR == 2 {print $1 " on " $2}')"
  # The file is filled first, and then written over: no write changes its
  # length or its blocks, as in a segment of the local log.
  while read -r bs size n bytes name; do
    fio --name=log --filename="$LOG" --rw=write --bs="$bs" --size="$size" \
      --io_size=$((n * bytes)) --ioengine=psync --fdatasync=1 --overwrite=1 \
      --fallocate=none --output-format=json --output="$WORK.json" &
    wait $! || die "fio with $name ended with status $?"
    python3 - "$WORK.json" "$n" "$name" <<'PY' || exit 1
import json, sys
path, n, name = sys.argv[1], int(sys.argv[2]), sys.argv[3]
job = json.load(open(path))["jobs"][0]
write, sync = job["write"]["clat_ns"], job["sync"]["lat_ns"]
if job["error"] or sync["N"] < n - 1:
    sys.exit(f"fio with {name}: error {job['error']}, {sync['N']} syncs for {n} writes")
ms = lambda ns: f"{ns / 1e6:.3g} ms"
half, p99 = "50.000000", "99.000000"
# fio rounds percentiles up to the end of a bucket, the highest value not.
print(f"| {name} | {n:,} | {ms(write['percentile'][half])} | {ms(sync['percentile'][half])} "
      f"| {ms(min(sync['percentile'][p99], sync['max']))} | {ms(sync['max'])} |")
PY
    rm -f "$LOG"
  done <<SIZES
4k 64m $2 4096 4 KiB
64k 256m $3 65536 64 KiB
8m 256m $4 8388608 8 MiB
SIZES
  ;;

hold)
  trap 'leave; exit' TERM INT
  rm -f /run/mounted
  mkdir -p "$MNT" "$WORK"
  mount -t nfs -o "$OPTS" server:/ "$MNT" || die "mount failed"
  touch /run/mounted
  sleep "$2" & wait $!
  leave
  die "still there after $2 s: unmounted" ;;

prepare)
  part=$WORK/part
  mkdir -p "$part" && cd "$part" || exit 1
  for ((d = 0; d * 100 < $3; d++)); do
    n=$(($3 - d * 100)); ((n > 100)) && n=100
    dir=$(printf 'd%04d' "$d")
    mkdir "$dir" && head -c $((n * 4096)) /dev/urandom | split -b 4096 -a 2 -d - "$dir/f" \
      || die "could not make the files"
  done
  find . -type f -print0 | sort -z | xargs -0 sha256sum > "$WORK/SUMS"
  made=$(wc -l < "$WORK/SUMS")
  [[ $made -eq $3 ]] || die "made $made files, not $3"
  tar -cf "$WORK/part.tar" --sort=name --owner=0 --group=0 --mode=u=rwX,go=rX --mtime=@$MTIME . \
    || die "could not make the archive"
  rm -rf "$part"
  for ((u = 0; u < $2; u++)); do
    timeout -s KILL 300 mkdir "$MNT/u$u" && timeout -s KILL 300 chown "$(uid "$u"):$(uid "$u")" "$MNT/u$u" \
      || die "could not make directory u$u in 300 s"
  done ;;

unpack)
  mounted || die "not mounted"
  rm -f "$WORK"/err.*
  t0=$EPOCHREALTIME
  for ((u = 0; u < $2; u++)); do
    (as "$u" timeout -s KILL "$3" tar -xf "$WORK/part.tar" -C "$MNT/u$u") 2> "$WORK/err.$u" &
  done
  wait_all "$2" "$3" "an unpacker"
  awk -v a="$t0" -v b="$EPOCHREALTIME" 'BEGIN {printf "seconds=%.2f\n", b - a}' ;;

verify)
  mounted || die "not mounted"
  rm -f "$WORK"/err.*
  # As the unpackers: a client sends the OPENs of one user one after the other.
  for ((u = 0; u < $2; u++)); do
    want="$3 644 $MTIME.0000000000 4096 $(uid "$u")"
    (as "$u" timeout -s KILL "$4" bash -c '
      cd "$1" && sha256sum --quiet -c "$2" || exit 1
      have=$(find . -type f -printf "%m %T@ %s %U\n" | sort | uniq -c | sed "s/^ *//")
      [[ $have == "$3" ]] || { echo "$1 has: $have"; echo "not: $3"; exit 1; }
    ' - "$MNT/u$u" "$WORK/SUMS" "$want") > "$WORK/err.$u" 2>&1 &
  done
  wait_all "$2" "$4" "a check" ;;

leave)
  leave || die "could not unmount" ;;

*) die "unknown mode: ${1:-}" ;;
esac
