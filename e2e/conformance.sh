#!/usr/bin/env bash
# Conformance runs: pynfs (NFSv4.0 server tests, talks to the server itself)
# and pjdfstest (POSIX, through the Linux kernel client), each against a
# server on an image file and one on an object volume on RustFS.
#
#   e2e/conformance.sh              all four combinations, one after the other
#   e2e/conformance.sh --image      only the server on an image file
#   e2e/conformance.sh --object     only the server on an object volume
#   e2e/conformance.sh --pynfs      only pynfs
#   e2e/conformance.sh --pjdfstest  only pjdfstest
#   e2e/conformance.sh --keep       leave the last server up afterwards
#   e2e/conformance.sh --write-results DIR   (default e2e/conformance/results)
#
# Every combination gets a new volume. It fails if a test fails that is not in
# conformance/<program>-expected.txt, if one in there passes or does not run,
# if the server restarted, panicked or was killed, or if fsck finds something.
#
# Needs Docker with privileged containers and an NFS-capable kernel.
set -uo pipefail

SERVERS=""; PROGRAMS=""; KEEP=0; OUT=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --image|--object) SERVERS="$SERVERS ${1#--}" ;;
    --pynfs|--pjdfstest) PROGRAMS="$PROGRAMS ${1#--}" ;;
    --keep) KEEP=1 ;;
    --write-results) [[ $# -ge 2 ]] || { echo "--write-results needs a directory"; exit 2; }
                     OUT=$2; shift ;;
    *) echo "unknown arg $1"; exit 2 ;;
  esac
  shift
done
OUT=${OUT:-$(cd "$(dirname "$0")" && pwd)/conformance/results}
mkdir -p "$OUT" && OUT=$(cd "$OUT" && pwd) || exit 1
cd "$(dirname "$0")/conformance" || exit 1

DC=(docker compose -f compose.yaml --profile image --profile object --profile client)
PROJECT=${COMPOSE_PROJECT_NAME:-churnfs-conformance}
SUMMARY=()
FAILED=0

down() { "${DC[@]}" down -v --remove-orphans >/dev/null 2>&1; }
cleanup() { [[ $KEEP -eq 1 ]] || down; }
trap cleanup EXIT

# In the image of pynfs, so that the host needs no Python.
compare() {  # compare <list> <server> < results.tsv
  "${DC[@]}" run --rm --no-deps -T --entrypoint python3 pynfs \
    /conformance/compare.py "/conformance/$1" "$2"
}

state() {  # state <container>: changes if it ended, was started again or killed
  docker inspect -f '{{.State.Status}} started={{.State.StartedAt}} restarts={{.RestartCount}} oom={{.State.OOMKilled}}' "$1"
}

run() {  # run <program> <server>
  local program=$1 server=$2 dir="$OUT/$1-$2" client="$PROJECT-$1-run" id before after rc=0 code
  problem() { echo "FAIL: $*"; rc=1; }
  export CHURNFS_RUN; CHURNFS_RUN=$(date +%s)
  export CHURNFS_SERVER=$server
  rm -rf "$dir"; mkdir -p "$dir"
  down
  "${DC[@]}" up -d --wait "$server" || { "${DC[@]}" logs --tail 40 "$server"; return 1; }
  id=$("${DC[@]}" ps -q "$server")
  before=$(state "$id")

  "${DC[@]}" run --name "$client" --no-deps -T "$program" < /dev/null || problem "$program ended with status $?"
  after=$(state "$id")
  [[ "$before" == "$after" && "$before" == "running "*" oom=false" ]] \
    || problem "the server did not run all the time: $before, then $after"
  [[ "$(docker inspect -f '{{.State.OOMKilled}}' "$client")" == false ]] || problem "$program was killed for memory"
  docker cp -q "$client:/results/." "$dir/" || problem "no results"
  docker rm -f "$client" >/dev/null

  # Volumes are checked after a clean stop.
  if [[ $KEEP -eq 0 ]]; then
    "${DC[@]}" stop -t 60 "$server" >/dev/null 2>&1
    code=$(docker inspect -f '{{.State.ExitCode}}' "$id")
    [[ "$code" == 0 ]] || problem "the server ended with status $code"
    "${DC[@]}" run --rm --no-deps -T --entrypoint bash "$server" -c 'churnfs-fsck "$CHURNFS_IMAGE"' \
      < /dev/null > "$dir/fsck.log" 2>&1 || problem "fsck, see fsck.log"
    tail -n 5 "$dir/fsck.log"
  fi
  docker logs "$id" > "$dir/server.log" 2>&1
  if grep -m 5 'panicked at' "$dir/server.log"; then problem "the server panicked"; fi

  compare "$program-expected.txt" "$server" < "$dir/results.tsv" || problem "results differ from $program-expected.txt"
  return $rc
}

echo "=== build ==="
"${DC[@]}" build || exit 1

for program in ${PROGRAMS:-pynfs pjdfstest}; do
  for server in ${SERVERS:-image object}; do
    echo; echo "=== $program, $server ==="
    start=$SECONDS
    if run "$program" "$server"; then word=PASS; else word=FAIL; FAILED=1; fi
    SUMMARY+=("$word  $program, $server ($((SECONDS - start)) s)")
  done
done

echo; echo "=== results (details in $OUT) ==="
printf '%s\n' "${SUMMARY[@]}"
exit $FAILED
