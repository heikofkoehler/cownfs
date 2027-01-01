#!/usr/bin/env bash
# Mount $CHURNFS_SERVER with the kernel's NFSv4.0 client and run every test
# file of pjdfstest there, each in a directory of its own. Leaves the output of
# each file, what it wrote to stderr and results.tsv in /results.
set -uo pipefail
LIMIT=${LIMIT:-2400}            # seconds for all files
FILE_LIMIT=${FILE_LIMIT:-300}   # seconds for one file
TESTS=/pjdfstest/tests
MNT=/mnt/churnfs
mkdir -p "$MNT" /results/tap /results/stderr
mount -t nfs -o vers=4.0,proto=tcp,hard "$CHURNFS_SERVER:/" "$MNT" || exit 1
grep " $MNT " /proc/mounts
mkdir "$MNT/pjdfstest" || exit 1

export LC_ALL=C
cd "$TESTS" || exit 1
for t in */*.t; do
  tap=/results/tap/${t//\//-}
  if [[ $SECONDS -ge $LIMIT ]]; then
    echo "stopped after $SECONDS s, before $t"
    break
  fi
  err=/results/stderr/${t//\//-}
  dir=$MNT/pjdfstest/${t//\//-}
  start=$SECONDS
  (mkdir "$dir" && cd "$dir" && exec timeout -k 10 "$FILE_LIMIT" sh "$TESTS/$t") > "$tap" 2> "$err" < /dev/null
  status=$?
  # results.py takes a line "# run: ..." as a failure of the file.
  [[ $status -eq 0 ]] || echo "# run: status $status after $((SECONDS - start)) s" >> "$tap"
  echo "$t: $(grep -c '^ok' "$tap") ok, $(grep -c '^not ok' "$tap") not ok, $((SECONDS - start)) s"
  # The mount is hard: without the server, every file would use its full time.
  if [[ $status -eq 124 || $status -eq 137 ]] \
     && ! timeout 10 bash -c "exec 3<>/dev/tcp/$CHURNFS_SERVER/2049"; then
    echo "the server does not answer, stopped"
    umount -f -l "$MNT"
    break
  fi
  timeout 60 rm -rf "$dir" 2>> "$err" || echo "# run: its directory could not be removed" >> "$tap"
done
cd /
find /results/stderr -empty -type f -delete
echo "all files: $SECONDS s"
python3 /conformance/results.py tap "$TESTS" /results/tap > /results/results.tsv
if mountpoint -q "$MNT"; then umount "$MNT"; fi
