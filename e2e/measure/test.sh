#!/usr/bin/env bash
# Tests that ../measure.sh fails when it should, says why, and leaves nothing
# behind: no container, volume, network or mount. About 5 to 8 minutes
# after the build. Like ../measure.sh it runs with bash 3.2.
set -uo pipefail
cd "$(dirname "$0")" || exit 1
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-churnfs-measure}-test"
PROJECT=$COMPOSE_PROJECT_NAME
OURS=(--filter "label=com.docker.compose.project=$PROJECT")
LOG=$(mktemp) || exit 1
FAILED=0; RUN=""; ADDR=""

pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; FAILED=1; sed 's/^/      /' "$LOG" | tail -n 200; }
cleanup() {
  [[ -z "$RUN" ]] || { kill "$RUN"; wait "$RUN"; } 2>/dev/null
  ../measure.sh --down > /dev/null 2>&1
  docker image rm "$PROJECT-server" "$PROJECT-client" > /dev/null 2>&1
  rm -f "$LOG"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# within <seconds> <what> <command...>: polls. The limits are ten times what
# the steps need here, since other machines are slower.
within() {
  local end=$((SECONDS + $1)) what=$2; shift 2
  until "$@"; do
    [[ "$1" == ended ]] || ! ended || { fail "the run ended before $what"; exit 1; }
    [[ $SECONDS -lt $end ]] || { fail "waited too long until $what"; exit 1; }
    sleep 1
  done
}
container() { docker ps -q "${OURS[@]}" --filter "label=com.docker.compose.service=$1" --filter label=com.docker.compose.oneoff=False; }
server() { container server; }
commits() { docker exec "$(server)" curl -fsS http://127.0.0.1:3049/metrics 2>/dev/null | awk '/^churnfs_volume_commits_total/ {print $2}'; }
unpacking() { grep -q '^  unpacking' "$LOG" && [[ -n "$(commits)" ]]; }
more_commits() { local n; n=$(commits); [[ -n "$n" && $n -gt $((FIRST + 20)) ]]; }
ended() { ! kill -0 "$RUN" 2>/dev/null; }

begin() {  # begin <arguments>: starts a run, and returns in the middle of its unpack
  ../measure.sh "$@" > "$LOG" 2>&1 & RUN=$!
  within 1800 "the unpack starts" unpacking
  FIRST=$(commits)
  within 300 "20 more commits" more_commits
  ADDR=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$(server)")
}
finish() {  # the status of the run is in STATUS
  within 900 "the run ends" ended
  wait "$RUN"; STATUS=$?; RUN=""
}

# Looks at the mounts of every process of the kernel that Docker uses.
mounts() {
  docker run --rm --privileged --pid host --entrypoint bash "$PROJECT-client" -c \
    'cat /proc/[0-9]*/mounts 2>/dev/null | grep -F "server:/ " | grep -E "[, ]addr='"$1"'[, ]" | sort -u'
}
nothing_left() {
  local left
  left=$(docker ps -a --format '{{.Names}}' "${OURS[@]}"; docker ps -a --format '{{.Names}}' --filter "name=^$PROJECT-"
         docker volume ls -q "${OURS[@]}"; docker network ls --format '{{.Name}}' "${OURS[@]}")
  [[ -z "$ADDR" ]] || left="$left$(mounts "$ADDR")"
  [[ -z "$left" ]] || { fail "$1: left behind: $left"; return 1; }
}

check() {  # check <name> <wanted status> <wanted line>
  if [[ "$2" == not-0 && $STATUS -ne 0 || "$STATUS" == "$2" ]] && grep -Eq -- "$3" "$LOG"; then
    nothing_left "$1" && pass "$1"
  else
    fail "$1: status $STATUS and not $2, or no line with: $3"
  fi
  ADDR=""
}

../measure.sh --unpack 3:100:0 > "$LOG" 2>&1; STATUS=$?
check "files that cannot be divided" 2 'cannot be divided'
MEASURE_DISK=/nonexistent/disk ../measure.sh --disk --quick > "$LOG" 2>&1; STATUS=$?
check "a disk that does not exist" 2 'not a directory'

begin --unpack 4:800:80
[[ -n "$(mounts "$ADDR")" ]] || fail "this test does not see the mount, so it cannot say that none is left"
docker kill "$(server)" > /dev/null
finish
check "the server dies" 1 '^FAIL: server .*status 137'

# No SIGCONT: the client would reclaim its files while it unmounts.
begin --stall 30 --unpack 4:800:80
docker kill -s STOP "$(server)" > /dev/null
finish
check "the server hangs" 1 '^FAIL: the server did not answer for 30 s'

begin --stall 30 --unpack 4:800:80
docker exec "$(container toxiproxy)" /toxiproxy-cli toxic add -t timeout -n silent -a timeout=0 store > /dev/null \
  || fail "could not silence the store"
finish
check "the store hangs" 1 '^FAIL: no commit for 30 s'

begin --unpack 4:800:80
before=$(docker ps -q --no-trunc "${OURS[@]}" | sort)
SECOND=$(../measure.sh --unpack 1:20:0 2>&1); STATUS=$?
if [[ $STATUS -eq 1 && "$SECOND" == *"--down"* && "$SECOND" != *"=== build"* ]] && ! ended \
  && [[ "$(docker ps -q --no-trunc "${OURS[@]}" | sort)" == "$before" ]]; then
  pass "a second run is refused and the first goes on"
else
  fail "a second run: status $STATUS, $SECOND"
fi
kill -TERM "$RUN"
finish
check "interrupted" not-0 '^interrupted'

../measure.sh --limit 5 --unpack 1:1000:80 > "$LOG" 2>&1; STATUS=$?
check "slower than the limit" 1 '^FAIL: .*the limit of 5 s'

exit $FAILED
