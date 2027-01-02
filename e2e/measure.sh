#!/usr/bin/env bash
# Measurements with the Linux kernel client on a volume in RustFS: how fast the
# disk syncs, and how long it takes to unpack many small files.
#
#   e2e/measure.sh                 everything, about 45 minutes after the build
#   e2e/measure.sh --quick         small sizes, about 1.5 minutes after the build
#   e2e/measure.sh --disk          only the disk
#   e2e/measure.sh --unpack U:N:MS one run, may be repeated: U users at once
#                                  unpack N files in all, and the store answers
#                                  MS milliseconds late
#                  --limit SECS    for one unpack (default 7200)
#                  --stall SECS    an unpack fails after this time without a
#                                  commit (default 120)
#                  --warm          read the files back once more before the
#                                  server stops, and say how much memory the
#                                  server took
#   e2e/measure.sh --down          remove what a killed run left
#
# The tables go to stdout, all else to stderr. Exit 0: all passed; 1: something
# failed, see the lines with FAIL; 2: wrong arguments.
# MEASURE_DISK is a directory on another disk to measure. Docker must share it.
# ../docs/benchmark.md says what the columns mean.
#
# Needs Docker with privileged containers and an NFS-capable kernel. Written for
# bash 3.2, which macOS has.
set -uo pipefail
export LC_ALL=C                    # awk may write a decimal comma otherwise

# The only level there is; 3.28b makes it an option.
LEVEL=s3

usage() { echo "$*" >&2; exit 2; }

QUICK=0; DISK=0; RUNS=""; LIMIT=7200; STALL=120; DOWN=0; WARM=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --quick) QUICK=1 ;;
    --disk) DISK=1 ;;
    --down) DOWN=1 ;;
    --warm) WARM=1 ;;
    --unpack)
      [[ "${2:-}" =~ ^[1-9][0-9]*:[1-9][0-9]*:(0|[1-9][0-9]*)$ ]] || usage "--unpack needs UNPACKERS:FILES:MILLISECONDS"
      IFS=: read -r u n ms <<< "$2"
      [[ $((n % u)) -eq 0 ]] || usage "--unpack $2: $n files cannot be divided among $u unpackers"
      RUNS="$RUNS $2"; shift ;;
    --limit)
      [[ "${2:-}" =~ ^[1-9][0-9]*$ ]] || usage "--limit needs a number of seconds"
      LIMIT=$2; shift ;;
    --stall)
      [[ "${2:-}" =~ ^[1-9][0-9]*$ ]] || usage "--stall needs a number of seconds"
      STALL=$2; shift ;;
    *) usage "unknown argument: $1" ;;
  esac
  shift
done
if [[ $DISK -eq 0 && -z "$RUNS" ]]; then
  DISK=1
  if [[ $QUICK -eq 1 ]]; then RUNS="1:20:0 1:20:80 64:640:80"
  else RUNS="1:1000:0 1:1000:80 64:80000:0 64:80000:80"; fi
fi
if [[ $QUICK -eq 1 ]]; then WRITES="1000 1000 50"; else WRITES="10000 10000 500"; fi

# Absolute, since Compose would take it relative to compose.yaml.
DISK_DIR=""
if [[ -n "${MEASURE_DISK:-}" && $DOWN -eq 0 ]]; then
  [[ -d "$MEASURE_DISK" ]] || usage "MEASURE_DISK is not a directory: $MEASURE_DISK"
  DISK_DIR=$(CDPATH='' cd -- "$MEASURE_DISK" && pwd -P) || usage "MEASURE_DISK cannot be used: $MEASURE_DISK"
  export MEASURE_DISK=$DISK_DIR
fi

cd "$(dirname "$0")/measure" || exit 1
export COMPOSE_PROJECT_NAME=${COMPOSE_PROJECT_NAME:-churnfs-measure}
export CHURNFS_RUN=0
export MEASURE_HOLD=$((LIMIT + 1800))
PROJECT=$COMPOSE_PROJECT_NAME
LOCK=$PROJECT-lock
DC=(docker compose --progress quiet -f compose.yaml)
[[ -z "$DISK_DIR" ]] || DC+=(-f disk.yaml)
OURS=(--filter "label=com.docker.compose.project=$PROJECT")
TMP=$(mktemp -d) || exit 1
FAILED=0; BAD=0; LOCKED=0; PID=""; PROBE=""; DISK_TABLE=""; UNPACK_TABLE=""

say() { echo "$*" >&2; }
problem() { say "FAIL: $*"; FAILED=1; BAD=1; }

# In the background, since bash runs a trap only after the command in front
# has ended. Never in $(...): that hides PID from the trap.
bg() {
  local rc
  "$@" < /dev/null >&2 & PID=$!
  wait "$PID"; rc=$?
  PID=""
  return $rc
}
quiet() { exec "$@" 2> /dev/null; }   # for bg: a redirection of bg itself would hide the traps
client() { "${DC[@]}" exec -T client /e2e/measure-client.sh "$@"; }

# Where the kernel waits: a container ends only when all its processes have.
# Looks at every process of the kernel that Docker uses.
stuck() {
  say "the client container does not end. Processes in state D:"
  docker run --rm --privileged --pid host --entrypoint bash "$PROJECT-client" -c '
    for p in /proc/[0-9]*; do
      grep -q "^State:.D" "$p/status" 2>/dev/null || continue
      echo "$(cat "$p/comm") (${p#/proc/})"
      cat "$p/stack"
    done' < /dev/null >&2
}

# The mount goes before the server, whatever happened.
down() {
  local left
  if [[ -n "$("${DC[@]}" ps -q client 2>/dev/null)" ]]; then
    client leave < /dev/null >&2
    "${DC[@]}" stop -t 90 client > /dev/null 2>&1
    [[ -z "$("${DC[@]}" ps -q client 2>/dev/null)" ]] || stuck
  fi
  left=$(docker ps -aq "${OURS[@]}" --filter label=com.docker.compose.oneoff=True)
  # shellcheck disable=SC2086 # one word for each container
  [[ -z "$left" ]] || docker rm -f $left > /dev/null
  "${DC[@]}" down -v --remove-orphans > "$TMP/down" 2>&1
  left=$(docker ps -aq "${OURS[@]}" && docker volume ls -q "${OURS[@]}" && docker network ls -q "${OURS[@]}") \
    || { problem "could not check what is left: e2e/measure.sh --down removes it"; return; }
  [[ -z "$left" ]] || { cat "$TMP/down" >&2; problem "could not remove: $(echo $left)"; }
}

cleanup() {
  local status=$? i
  trap '' INT TERM HUP
  if [[ -n "$PID" ]]; then         # it may be starting containers
    kill "$PID" 2>/dev/null
    for i in 1 2 3 4 5 6 7 8 9 10; do kill -0 "$PID" 2>/dev/null || break; sleep 1; done
  fi
  if [[ $LOCKED -eq 1 ]]; then
    down
    docker rm -f "$LOCK" > /dev/null
  fi
  [[ -z "$PROBE" ]] || rm -f "$PROBE"
  rm -rf "$TMP"
  [[ $status -ne 0 ]] || status=$FAILED
  exit "$status"
}
trap cleanup EXIT
trap 'say "interrupted"; exit 130' INT
trap 'say "interrupted"; exit 143' TERM HUP

if [[ $DOWN -eq 1 ]]; then
  LOCKED=1                         # cleanup does it
  exit 0
fi

# state <file>: a line for each container. It changes if one of them ended, was
# started again, or had a process killed for memory. Fails only if Docker does not
# answer several times.
state() {
  local i ids
  for i in 1 2 3 4 5; do
    if ids=$("${DC[@]}" ps -aq server rustfs toxiproxy client 2> "$TMP/docker"); then
      : > "$1"
      # shellcheck disable=SC2086 # one word for each container
      [[ -z "$ids" ]] || inspect $ids > "$1" 2> "$TMP/docker" && return 0
    fi
    sleep 2 & wait $!
  done
  problem "Docker does not answer: $(cat "$TMP/docker")"
  return 1
}
inspect() {
  docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}} {{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} restarts={{.RestartCount}} started={{.State.StartedAt}}' "$@"
}

# unchanged <file>: the containers ran all the time since then.
unchanged() {
  local before=$1 name status code oom rest bad=0
  state "$TMP/now" || return 1
  cmp -s "$before" "$TMP/now" && ! grep -q 'oom=true' "$TMP/now" && return 0
  while read -r name status code oom rest; do
    grep -qxF "$name $status $code $oom $rest" "$before" && [[ $oom != oom=true ]] && continue
    bad=1
    if [[ $oom == oom=true ]]; then oom="killed for memory"; else oom="not killed for memory"; fi
    problem "$name did not run all the time: $status, ${code/=/ status }, $oom"
  done < "$TMP/now"
  [[ $bad -eq 1 ]] || problem "a container is missing: $(cat "$TMP/now")"
  return 1
}

# watched <output> <client mode...>: runs it in the client, and ends it when a
# container ends or nothing goes on. Fails then, and if the client reports a
# failure. The mount does not notice a store or a server that is silent: a
# request waits for ever as long as the connection is there.
watched() {
  local out=$1 rc count last="" asked=$SECONDS told=$SECONDS moved=$SECONDS; shift
  state "$TMP/state" || return 1
  client "$@" < /dev/null > "$out" 2> "$TMP/err" & PID=$!
  while kill -0 "$PID" 2>/dev/null; do
    sleep 2 & wait $!
    rc=0
    unchanged "$TMP/state" || rc=1
    # Without the page cache, which the kernel takes back when it needs to.
    [[ $WARM -eq 0 ]] || "${DC[@]}" exec -T server sed -n 's/^anon //p' /sys/fs/cgroup/memory.stat \
      < /dev/null >> "$TMP/anon" 2> /dev/null
    if [[ $rc -eq 0 && $((SECONDS - asked)) -ge 10 ]]; then
      asked=$SECONDS; count=""
      metrics "$TMP/count" \
        && count=$(awk '/^churnfs_volume_commits_total/ {n += $2} END {print n + 0}' "$TMP/count")
      # Only an unpack commits all the time.
      if [[ -n "$count" && ( "$1" != unpack || "$count" != "$last" ) ]]; then
        last=$count; moved=$SECONDS
      fi
      if [[ $((SECONDS - told)) -ge 60 ]]; then
        told=$SECONDS
        say "  $(date +%T) ${count:-unknown} commits"
      fi
      if [[ $((SECONDS - moved)) -ge $STALL ]]; then
        rc=1
        if [[ -n "$count" ]]; then problem "no commit for $STALL s: does the store answer?"
        else problem "the server did not answer for $STALL s"; fi
      fi
    fi
    if [[ $rc -ne 0 ]]; then
      client leave < /dev/null >&2
      kill "$PID" 2>/dev/null; wait "$PID" 2>/dev/null
      PID=""
      return 1
    fi
  done
  wait "$PID"; rc=$?
  PID=""
  unchanged "$TMP/state" || return 1
  [[ $rc -eq 0 ]] || { problem "$1: $(cat "$TMP/err")"; return 1; }
}

metrics() {  # metrics <file>. In the background for the traps, as in bg
  "${DC[@]}" exec -T server curl -fsS -m 10 http://127.0.0.1:3049/metrics \
    < /dev/null > "$1" 2> "$TMP/curl" &
  wait $!
}
delta() {  # delta <regex>: the sum of these metrics now, less that before the unpack
  awk -v re="$1" '$1 ~ re {if (FILENAME ~ /before$/) n -= $2; else n += $2} END {printf "%.6f", n}' \
    "$TMP/before" "$TMP/after"
}
highest() { sort -n "$TMP/anon" | awk '{n = $1} END {printf "%.0f", n / 1e6}'; rm -f "$TMP/anon"; }
calc() { awk "BEGIN {printf \"$1\", ($2)}"; }   # calc <format> <expression>
commas() { printf '%.0f' "$1" | awk '{while (match($0, /[0-9][0-9][0-9][0-9]+/)) {
  e = RSTART + RLENGTH - 3; $0 = substr($0, 1, e - 1) "," substr($0, e)} print}'; }
field() { sed -n "s/^$1:.* $2=\([0-9.]*\).*/\1/p" "$TMP/fsck"; }   # field <line> <name>

loads() {  # of the host and of the kernel that runs the containers
  local host vm
  host=$(uptime | sed -e 's/.*averages*: *//' -e 's/[, ].*//')
  vm=$("${DC[@]}" exec -T client cut -d ' ' -f 1 /proc/loadavg < /dev/null)
  echo "${host:--} ${vm:--}"
}

unpack() {  # unpack <unpackers> <files> <delay>
  local u=$1 n=$2 ms=$3 each=$(($2 / $1)) load0 load1 peak secs note="" id code range
  local opens writes commits puts put_s put_n put_ms sent requests kinds others memory
  BAD=0; rm -f "$TMP/anon"
  CHURNFS_RUN=$(date +%s)
  bg "${DC[@]}" up -d --wait --quiet-pull server \
    && bg "${DC[@]}" up -d --no-deps --wait client \
    || { "${DC[@]}" logs --tail 40 server client >&2; problem "the containers did not start"; return; }
  id=$("${DC[@]}" ps -q server)
  watched "$TMP/out" prepare "$u" "$each" || return
  if [[ $ms -gt 0 ]]; then
    bg "${DC[@]}" exec -T toxiproxy /toxiproxy-cli toxic add -t latency -n slow -a "latency=$ms" store \
      || { problem "could not set the delay"; return; }
  fi

  metrics "$TMP/before" || { problem "no metrics: $(cat "$TMP/curl")"; return; }
  load0=$(loads)
  say "  unpacking"
  watched "$TMP/out" unpack "$u" "$LIMIT" || { docker logs --tail 20 "$id" >&2; return; }
  secs=$(sed -n 's/^seconds=//p' "$TMP/out")
  metrics "$TMP/after" || { problem "no metrics: $(cat "$TMP/curl")"; return; }
  load1=$(loads)
  peak=$("${DC[@]}" exec -T server cat /sys/fs/cgroup/memory.peak < /dev/null 2>/dev/null)
  say "  $secs s"
  if [[ $ms -gt 0 ]]; then
    bg "${DC[@]}" exec -T toxiproxy /toxiproxy-cli toxic remove -n slow store || problem "could not remove the delay"
  fi

  # The caches of the server are full of what it just stored.
  if [[ $WARM -eq 1 ]]; then
    say "  the server took up to $(highest) MB without the page cache"
    say "  reading it back from the running server"
    watched "$TMP/out" verify "$u" "$each" $((LIMIT > 1500 ? LIMIT : 1500)) \
      || { docker logs --tail 20 "$id" >&2; return; }
    say "  the server took up to $(highest) MB without the page cache"
  fi

  # Counted after a clean stop, when nothing is deleted any more.
  client leave < /dev/null >&2 || problem "could not unmount"
  bg quiet "${DC[@]}" stop client
  bg quiet "${DC[@]}" stop server
  code=$(docker inspect -f '{{.State.ExitCode}}' "$id")
  [[ "$code" == 0 ]] || problem "the server ended with status $code when it was told to stop"
  say "  fsck"
  fsck > "$TMP/fsck" 2>&1 & PID=$!
  wait "$PID" || { cat "$TMP/fsck" >&2; problem "fsck did not pass"; }
  PID=""

  say "  reading it back"
  if bg "${DC[@]}" up -d --no-deps --no-recreate --wait server \
    && bg "${DC[@]}" up -d --no-deps --no-recreate --wait client; then
    watched "$TMP/out" verify "$u" "$each" $((LIMIT > 1500 ? LIMIT : 1500))
    client leave < /dev/null >&2 || problem "could not unmount"
  else
    problem "the containers did not start again"
  fi
  docker logs "$id" > "$TMP/server.log" 2>&1
  if grep -m 5 'panicked at' "$TMP/server.log" >&2; then problem "the server panicked"; fi
  [[ $BAD -eq 0 ]] || note=", not verified"

  # A number that is missing is a failure and not a 0 in the table: a metric
  # may have another name now.
  BAD=0
  opens=$(delta '^churnfs_op_total[{]op="OPEN"')
  commits=$(delta '^churnfs_volume_commits_total')
  puts=$(delta '^churnfs_s3_calls_total[{].*op="put(_create|_if_match)?",kind="(segment|manifest|page|pack|compacted_pack)"')
  put_s=$(delta '^churnfs_s3_call_seconds_sum[{]handle="data",op="put_create"')
  put_n=$(delta '^churnfs_s3_call_seconds_count[{]handle="data",op="put_create"')
  sent=$(delta '^churnfs_s3_bytes_total[{]direction="up"')
  [[ $(calc %d "$opens >= $n") -eq 1 ]] || problem "$(commas "$opens") OPENs counted for $n files"
  [[ $(calc %d "$commits > 0") -eq 1 ]] || problem "no commits counted"
  [[ $(calc %d "$puts > 0 && $put_n > 0") -eq 1 ]] || problem "no PUTs counted"
  [[ $(calc %d "$sent > 0") -eq 1 ]] || problem "no bytes counted"
  [[ $(calc %d "${secs:-0} > 0") -eq 1 ]] || problem "no time"
  range=$(sed -n 's/^log: generations=\([0-9]*\)\.\.\([0-9]*\) .*/\2 - \1 + 1/p' "$TMP/fsck")
  for code in "$(field segments live)" "$(field segments objects)" "$(field segments pending_gc)" \
              "$(field table pages)" "$range"; do
    [[ -n "$code" ]] || { problem "fsck does not print every number that the table needs"; break; }
  done
  [[ $BAD -eq 0 ]] || return
  put_ms=$(calc %.1f "1000 * $put_s / $put_n")
  [[ $(calc %d "$put_ms >= $ms") -eq 1 ]] \
    || { problem "mean PUT below the delay: $put_ms ms, with $ms ms"; return; }

  kinds=""; others=$(delta '^churnfs_s3_calls_total')
  for code in segment manifest page pack; do
    [[ $code != pack ]] || code='(compacted_)?pack'
    requests=$(delta "^churnfs_s3_calls_total[{].*op=\"put(_create|_if_match)?\",kind=\"$code\"")
    kinds="$kinds${kinds:+, }$(commas "$requests") ${code#*\?}"
  done
  requests="$(commas "$puts") PUT ($kinds)"
  others=$(calc %f "$others - $puts")
  for code in get delete; do
    case $code in
      get) puts=$(delta '^churnfs_s3_calls_total[{]handle="data",op="get(_range)?"') ;;
      delete) puts=$(delta '^churnfs_s3_calls_total[{]handle="data",op="delete(_many)?"') ;;
    esac
    others=$(calc %f "$others - $puts")
    [[ $code != get ]] || code=GET
    requests="$requests, $(commas "$puts") $code"
  done
  requests="$requests, $(commas "$others") other"
  writes=""
  for code in OPEN WRITE COMMIT SETATTR; do
    writes="$writes${writes:+, }$(calc %.2f "$(delta "^churnfs_op_total[{]op=\"$code\"") / $n")"
  done
  memory=-
  [[ -z "$peak" ]] || memory="$(calc %.0f "$peak / 1e6") MB"
  set -- $load0 $load1
  code="| $LEVEL$note | $ms ms | $u | $(commas "$n") | $(calc %.1f "$secs") s"
  code="$code | $(calc %.1f "$n / $secs") | $(calc %.1f "1000 * $secs * $u / $n") | $writes"
  code="$code | $(calc %.1f "$commits / $secs") | $put_ms ms | $requests | $(calc %.1f "$sent / 1e6") MB"
  code="$code | $(commas "$(field segments live)")"
  code="$code | $(commas "$(calc %d "$(field segments objects) + $(field table pages) + $range")") ($(commas "$(field segments pending_gc)"))"
  code="$code | $memory | $1 to $3, $2 to $4 |"
  say "  $code"
  UNPACK_TABLE="$UNPACK_TABLE$code"$'\n'
}
fsck() {
  exec "${DC[@]}" run --rm --no-deps -T --entrypoint bash server -c 'timeout -s KILL 1800 churnfs-fsck "$CHURNFS_IMAGE"' < /dev/null
}

disk() {
  BAD=0
  # shellcheck disable=SC2086 # three numbers
  "${DC[@]}" run --rm --no-deps -T client disk $WRITES < /dev/null > "$TMP/disk" 2> "$TMP/err" & PID=$!
  wait "$PID" || problem "disk: $(cat "$TMP/err")"
  PID=""
  [[ $(grep -c '^|' "$TMP/disk") -eq 3 || $BAD -eq 1 ]] || problem "disk: not three rows"
  DISK_TABLE=$(grep '^|' "$TMP/disk")
}

machine() {
  local cpu commit
  if [[ $(uname) == Darwin ]]; then cpu=$(sysctl -n machdep.cpu.brand_string)
  else cpu=$(lscpu | sed -n 's/^Model name: *//p' | head -n 1); fi
  commit=$(git rev-parse --short HEAD)
  [[ -z "$(git status --porcelain --untracked-files=no)" ]] || commit="$commit+changes"
  docker info -f '{{.NCPU}} {{.MemTotal}} {{.KernelVersion}} {{.Architecture}}' | {
    read -r cpus memory kernel arch
    echo "${cpu:-Unknown processor}, $cpus CPUs and $(calc %.0f "$memory / 1073741824") GB for the containers, Linux $kernel $arch, commit $commit"
  }
}

# Nothing of another run is removed unless --down asks for it.
refuse() {
  problem "$PROJECT has containers: another run, or one that was killed. e2e/measure.sh --down removes them"
  exit 1
}
[[ -z "$(docker ps -aq "${OURS[@]}"; docker ps -aq --filter "name=^$LOCK\$")" ]] || refuse

say "=== build ==="
bg docker compose -f compose.yaml build server client || { problem "the build"; exit 1; }

# A container that never starts holds the name for this run, also between two
# unpacks. Not of the project, or the first `down` would remove it.
docker create --name "$LOCK" --label com.docker.compose.project= --entrypoint true \
  "$PROJECT-client" > /dev/null || refuse
LOCKED=1

# In a VM the same path may be another directory, on another disk.
if [[ -n "$DISK_DIR" ]]; then
  PROBE=$(mktemp "$DISK_DIR/churnfs-measure.XXXXXX") || { problem "cannot write to $DISK_DIR"; exit 1; }
  bg "${DC[@]}" run --rm --no-deps -T --entrypoint test client -e "/disk/${PROBE##*/}" \
    || { problem "Docker does not share this directory with its containers: $DISK_DIR"; exit 1; }
  rm -f "$PROBE"; PROBE=""
fi

MACHINE=$(machine)
[[ $DISK -eq 0 ]] || { say; say "=== disk ==="; disk; }
for run in $RUNS; do
  IFS=: read -r u n ms <<< "$run"
  say; say "=== unpackers: $u, files: $n, delay: $ms ms ==="
  start=$SECONDS
  unpack "$u" "$n" "$ms"
  down
  say "  took $((SECONDS - start)) s"
done

if [[ -n "$DISK_TABLE" ]]; then
  cat <<TABLE
### Sync of the disk, $(date +%Y-%m-%d)

$MACHINE. $(sed -n 's/^filesystem=//p' "$TMP/disk").

| Write | Writes | Write, median | fdatasync, median | p99 | Highest |
|---|---|---|---|---|---|
$DISK_TABLE

TABLE
fi
if [[ -n "$UNPACK_TABLE" ]]; then
  cat <<TABLE
### Unpacking at level \`$LEVEL\`, $(date +%Y-%m-%d)

$MACHINE, RustFS $(sed -n 's/.*rustfs\/rustfs:\([^ ]*\).*/\1/p' compose.yaml). Files of 4 KiB, unpacked with GNU tar, each unpacker with its own user and directory.

| Level | Delay | Unpackers | Files | Time | Files/s | ms per file of one unpacker | Calls per file (OPEN, WRITE, COMMIT, SETATTR) | Commits/s | Mean PUT | Requests | Sent | Live segments | Objects (waiting for deletion) | Server memory | Load of host, VM |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
$UNPACK_TABLE
TABLE
fi
exit $FAILED
