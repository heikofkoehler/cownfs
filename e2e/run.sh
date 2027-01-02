#!/usr/bin/env bash
# Compose e2e runner: churnfs server + Linux kernel NFSv4.0 clients.
#
#   e2e/run.sh              server + kernel-client suites
#   e2e/run.sh --object     also run the object-storage tests against RustFS (S3),
#                           and the client suites against a server on an
#                           object volume, plus a takeover/fencing race
#   e2e/run.sh --cluster    three nodes on one bucket: owner crash under load
#                           (ledger check), stalled owner, partitions from the
#                           store and from clients, a slow store, planned
#                           move (plan 3c)
#   e2e/run.sh --cluster-only   the cluster tests alone
#   e2e/run.sh --namespace  three nodes serving a namespace of two volumes:
#                           referrals, a planned move under I/O, a
#                           whole-cluster restart (plan phase 4)
#   e2e/run.sh --namespace-only   the namespace tests alone
#   e2e/run.sh --keep       leave the stack up afterwards (mount from host on :22049)
#
# Every mode also fails if a container was killed for memory.
#
# Needs Docker with privileged containers and an NFS-capable kernel
# (OrbStack / Docker Desktop on macOS, or native Linux).
set -uo pipefail
cd "$(dirname "$0")"

OBJECT=0; KEEP=0; CLUSTER=0; NS=0; BASE=1
for a in "$@"; do
  case "$a" in
    --object) OBJECT=1 ;;
    --cluster) CLUSTER=1 ;;
    --cluster-only) CLUSTER=1; BASE=0 ;;
    --namespace) NS=1 ;;
    --namespace-only) NS=1; BASE=0 ;;
    --keep)   KEEP=1 ;;
    *) echo "unknown arg $a"; exit 2 ;;
  esac
done

DC=(docker compose -f compose.yaml)
PROJECT=${COMPOSE_PROJECT_NAME:-churnfs-e2e}
RESULTS=()
FAILED=0

step() {  # step <name> <cmd...>
  local name=$1; shift
  echo; echo "=== $name ==="
  if "$@"; then RESULTS+=("PASS  $name"); else RESULTS+=("FAIL  $name"); FAILED=1; fi
}
client() { "${DC[@]}" --profile client run --rm "$@"; }

# Containers killed for memory. Docker's events also show the ones that were
# removed or restarted since. Printed at once as well: a hard mount hangs when
# its server is killed, and then this is the last line of the log.
# Docker sometimes loses the oom event of a container that ends in the same
# moment. So a container that ended with SIGKILL (137) counts too, unless
# Docker sent the signal.
OOM_PROBE=$PROJECT-oom-probe
OOM_PID=""
oom_watch() {
  OOM_DIR=$(mktemp -d); OOM_LOG=$OOM_DIR/oom.log
  docker events --filter event=oom --filter event=kill --filter event=die \
    --filter "label=com.docker.compose.project=$PROJECT" \
    --format '{{.Action}} {{index .Actor.Attributes "name"}} {{or (index .Actor.Attributes "signal") "-"}} {{or (index .Actor.Attributes "exitCode") "-"}}' \
    > >(oom_filter | tee "$OOM_LOG" >&2) & OOM_PID=$!
  sleep 1
}
oom_filter() {  # <action> <container> <signal> <exit code> per line
  local action name signal code ours=" "
  while read -r action name signal code; do
    case $action in
      oom) echo "killed for memory: $name" ;;
      kill) [[ $signal == 9 ]] && ours+="$name " ;;
      die)
        [[ $code != 137 || $ours == *" $name "* ]] || echo "killed for memory: $name"
        ours=${ours// $name / } ;;
    esac
  done
}
oom_seen() {  # the watch works: a container over its limit is reported
  local i
  client --name "$OOM_PROBE" oom-probe
  for i in $(seq 1 20); do
    grep -qx "killed for memory: $OOM_PROBE" "$OOM_LOG" && return 0
    sleep 0.5
  done; echo "no event for $OOM_PROBE"; return 1
}
no_oom() {
  kill -0 "$OOM_PID" || { echo "the watch ended"; return 1; }
  sleep 1
  ! grep -vx "killed for memory: $OOM_PROBE" "$OOM_LOG"
}

SLOW=0
slow_store() {  # slow_store on|off: 80 ms on every answer of the store
  local toxic=("${DC[@]}" --profile cluster exec -T toxiproxy /toxiproxy-cli toxic)
  if [[ $1 == on ]]; then
    SLOW=1; "${toxic[@]}" add -t latency -n slow -a latency=80 store
  else
    "${toxic[@]}" remove -n slow store && SLOW=0
  fi
}

cleanup() {
  if [[ -n $OOM_PID ]]; then
    kill "$OOM_PID" 2>/dev/null; rm -f "$OOM_LOG"; rmdir "$OOM_DIR"
  fi
  if [[ $SLOW -eq 1 ]]; then slow_store off >/dev/null 2>&1 || true; fi
  if [[ $FAILED -ne 0 ]]; then
    echo; echo "=== churnfs server log (tail) ==="
    "${DC[@]}" --profile client logs --tail 80 churnfs churnfs-grace || true
    # A refused client retries many times a second; keep its warnings out.
    "${DC[@]}" --profile client logs churnfs-export | grep -v 'no export rule' | tail -n 80 || true
    if [[ $CLUSTER -eq 1 ]]; then
      echo; echo "=== cluster node logs (tail) ==="
      "${DC[@]}" --profile cluster logs --tail 40 node-1 node-2 node-3 || true
    fi
    if [[ $NS -eq 1 ]]; then
      echo; echo "=== namespace node logs (tail) ==="
      "${DC[@]}" --profile ns logs --tail 40 ns-1 ns-2 ns-3 || true
    fi
  fi
  if [[ $KEEP -eq 0 ]]; then
    "${DC[@]}" --profile cluster unpause node-1 node-2 node-3 >/dev/null 2>&1 || true
    "${DC[@]}" --profile object unpause churnfs-obj >/dev/null 2>&1 || true
    "${DC[@]}" --profile client --profile object --profile cluster --profile ns down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

echo "=== build ==="
"${DC[@]}" --profile client build || exit 1
[[ $OBJECT -eq 1 ]] && { "${DC[@]}" --profile object build || exit 1; }

# Fresh volume every run.
"${DC[@]}" --profile client --profile object --profile cluster --profile ns down -v --remove-orphans >/dev/null 2>&1
oom_watch
"${DC[@]}" up -d --wait churnfs || { FAILED=1; exit 1; }

RUN=$(date +%s)
export CHURNFS_RUN=$RUN   # object volumes live under e2e-$RUN in the bucket
echo "run id: $RUN (export CHURNFS_RUN=$RUN to use a --keep stack by hand)"

step "memory: a container over its limit is noticed" oom_seen

if [[ $BASE -eq 1 ]]; then
step "smoke (client-a)"                    client client-a smoke
step "concurrent writers (a, b)" bash -c "
  ${DC[*]} --profile client run --rm client-a write a-$RUN & pa=\$!
  ${DC[*]} --profile client run --rm client-b write b-$RUN & pb=\$!
  wait \$pa && wait \$pb"
step "cross-verify: b reads a's tree"      client client-b verify a-$RUN
step "cross-verify: a reads b's tree"      client client-a verify b-$RUN
step "fio randwrite verify (client-a)"        client client-a fio
step "users: same results as on ext4"      client client-a users
# How many connections nconnect=4 opens is printed, not required.
step "nconnect: four writers and readers"  client client-a nconnect

step "server restart" "${DC[@]}" restart churnfs
step "server healthy after restart" "${DC[@]}" up -d --wait churnfs
step "data survives restart (a's tree)"    client client-b verify a-$RUN
step "data survives restart (b's tree)"    client client-a verify b-$RUN

# Every other server runs with grace 0. This needs NFS4ERR_GRACE = 10013
# (PR #31): with 10032 the client does not recognize it and the open fails.
step "grace: server with a 20 s grace period up" "${DC[@]}" --profile client up -d --wait churnfs-grace
step "grace: a new open waits it out" \
  "${DC[@]}" --profile client run --rm --no-deps -e CHURNFS_SERVER=churnfs-grace client-a grace $RUN
step "grace: stop server" "${DC[@]}" --profile client stop churnfs-grace

# Export rules go by the client's address; admin makes the files.
xclient() {  # xclient <last byte of the address> <role>
  CHURNFS_CLIENT_ADDR=$1 "${DC[@]}" --profile client run --rm --no-deps client-x exports "$2"
}
step "exports: server with export rules up" "${DC[@]}" --profile client up -d --wait churnfs-export
step "exports: read-write client, root is root" xclient 10 admin
step "exports: a client without a rule cannot mount" xclient 13 denied
step "exports: the server logged the refusal" bash -c "
  ${DC[*]} --profile client logs --no-log-prefix churnfs-export | grep -m1 'no export rule for this client.*\\.13'"
step "exports: root is squashed"           xclient 11 squash
step "exports: read-only client"           xclient 12 ro
step "exports: stop server" "${DC[@]}" --profile client stop churnfs-export

step "stop server" "${DC[@]}" stop churnfs
step "offline fsck" "${DC[@]}" run --rm --no-deps --entrypoint churnfs-fsck churnfs /data/churnfs.img
[[ $KEEP -eq 1 ]] && "${DC[@]}" up -d --wait churnfs
step "memory: nothing was killed" no_oom
fi

if [[ $OBJECT -eq 1 ]]; then
  step "object store conformance + e2e vs RustFS" "${DC[@]}" --profile object run --rm object-tests

  # --- single node on a bucket (plan 1e) ---------------------------------
  OBJ=(-e CHURNFS_SERVER=churnfs-obj)
  oclient() { "${DC[@]}" --profile client run --rm --no-deps "${OBJ[@]}" "$@"; }
  ostate() { "${DC[@]}" --profile object ps -a --format '{{.State}} {{.ExitCode}}' churnfs-obj; }
  step "object volume server up" "${DC[@]}" --profile object up -d --wait churnfs-obj
  step "obj: smoke (client-a)"               oclient client-a smoke
  step "obj: concurrent writers (a, b)" bash -c "
    ${DC[*]} --profile client run --rm --no-deps ${OBJ[*]} client-a write oa-$RUN & pa=\$!
    ${DC[*]} --profile client run --rm --no-deps ${OBJ[*]} client-b write ob-$RUN & pb=\$!
    wait \$pa && wait \$pb"
  step "obj: cross-verify b reads a's tree"  oclient client-b verify oa-$RUN
  step "obj: fio randwrite verify"           oclient client-a fio
  step "obj: users"                          oclient client-a users
  step "obj: server restart (takeover by itself)" "${DC[@]}" --profile object restart churnfs-obj
  step "obj: healthy after restart"          "${DC[@]}" --profile object up -d --wait churnfs-obj
  step "obj: data survives restart"          oclient client-a verify ob-$RUN

  # --- space reclamation (plan 2a) -------------------------------------
  # Segment objects come back to a bound after files are deleted, and the
  # orphans of a killed commit disappear after the GC delay.
  objstat() {  # prints "<objects> <live> <pending> <unreferenced>"
    "${DC[@]}" --profile object run --rm --no-deps --entrypoint churnfs-fsck obj-tools \
      "s3://churnfs-test/e2e-$RUN/vol1" 2>/dev/null \
      | sed -n 's/^segments: objects=\([0-9]*\) live=\([0-9]*\) pending_gc=\([0-9]*\) unreferenced=\([0-9]*\)/\1 \2 \3 \4/p'
  }
  reclaimed() {  # reclaimed <max objects>: wait up to 90s for the bound
    local st
    for i in $(seq 1 30); do
      st=$(objstat); echo "segments (objects live pending unreferenced): $st"
      read -r o _ p u <<<"$st"
      [[ -n "$o" && $o -le $1 && $p -eq 0 && $u -eq 0 ]] && return 0
      sleep 3
    done; return 1
  }
  # Baseline once GC has nothing left to delete: garbage from the steps
  # above (fio's files) is otherwise deleted during the fill, and the
  # count can drop although the fill added segments.
  settled() {  # wait up to 90s for no pending or unreferenced segments
    local st o p u
    for i in $(seq 1 30); do
      st=$(objstat); read -r o _ p u <<<"$st"
      [[ -n "$o" && $p -eq 0 && $u -eq 0 ]] && { echo "$st"; return 0; }
      sleep 3
    done; echo "$st"; return 1
  }
  step "obj: no garbage pending before the fill" settled
  read -r O0 _ <<<"$(objstat)"
  echo "segments before fill: $O0"
  step "obj: fill 96 MiB"                    oclient client-a fill big-$RUN 96
  read -r O1 _ <<<"$(objstat)"
  echo "segments after fill: $O1"
  step "obj: fill added segments" test "${O1:-0}" -ge $(( ${O0:-0} + 40 ))
  step "obj: delete it"                      oclient client-a remove big-$RUN
  step "obj: segments reclaimed"             reclaimed $(( ${O0:-0} + 8 ))
  step "obj: kill -9 the owner mid-write" bash -c '
    '"${DC[*]}"' --profile client run --rm --no-deps -e CHURNFS_SERVER=churnfs-obj client-b write ok-'"$RUN"' & pw=$!
    sleep 4
    '"${DC[*]}"' --profile object kill -s KILL churnfs-obj
    '"${DC[*]}"' --profile object up -d --wait churnfs-obj
    wait $pw'
  step "obj: tree written across the crash is intact" oclient client-a verify ok-$RUN
  step "obj: no garbage left after the delay" reclaimed 100000

  # At the level local a write is confirmed by the log on the disk of the server, maybe
  # before the bucket has it. So the same server has to come back with all of them.
  step "obj: it runs with a log" bash -c "
    ${DC[*]} --profile object logs --no-log-prefix churnfs-obj | grep -x 'durability: local, log in /var/lib/churnfs'"
  SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  step "obj: kill -9 the owner under a ledger" bash -c '
    '"${DC[*]}"' --profile client run --rm --no-deps -e CHURNFS_SERVER=churnfs-obj client-a ledger local-'"$RUN"' 30 & pw=$!
    sleep 10
    '"${DC[*]}"' --profile object kill -s KILL churnfs-obj
    '"${DC[*]}"' --profile object up -d --wait churnfs-obj
    wait $pw'
  step "obj: it read its log" bash -c "
    ${DC[*]} --profile object logs --no-log-prefix --since $SINCE churnfs-obj | grep 'replayed [0-9]* changes from the log of this node'"
  step "obj: every acknowledged write survived" oclient client-b ledger-verify local-$RUN

  # --- the level local, when more than the process fails (3.39) ----------
  WRITER=$PROJECT-ledger
  ologs() { "${DC[@]}" --profile object logs --no-log-prefix --since "$1" "$2"; }
  writer() {  # writer <tag> <secs> [env]: a ledger on churnfs-obj, in the background
    "${DC[@]}" --profile client run --rm --no-deps --name "$WRITER" -e CHURNFS_SERVER=churnfs-obj \
      ${3:+-e "$3"} client-a ledger "$1" "$2" & WRITER_PID=$!
  }
  grows() {  # grows <tag>: wait until there are two more rounds of it
    local i now from=""
    for i in $(seq 1 240); do
      now=$(docker exec "$WRITER" sh -c "wc -l < /ledger/$1" 2>/dev/null)
      [[ -n "$now" ]] && { from=${from:-$now}; (( now >= from + 6 )) && return 0; }
      sleep 0.5
    done
    echo "ledger $1 does not grow: ${now:-no writer}"; return 1
  }
  exits() {  # exits <code>: wait until churnfs-obj ends with it
    local i st
    for i in $(seq 1 90); do
      st=$(ostate)
      [[ "$st" == exited* ]] && break
      sleep 1
    done
    echo "churnfs-obj: $st"; [[ "$st" == "exited $1" ]]
  }

  kills() {  # kills <tag> <n>
    local i ok=0
    writer "$1" 1200 LEDGER_TRIES=30
    for i in $(seq 1 "$2"); do
      grows "$1" && "${DC[@]}" --profile object kill -s KILL churnfs-obj \
        && "${DC[@]}" --profile object up -d --wait churnfs-obj || { ok=1; break; }
    done
    grows "$1" || ok=1
    docker exec "$WRITER" touch "/ledger/$1.end"
    wait $WRITER_PID && return $ok
  }
  proved() {  # proved <since> <n>: so many starts, each of which took its own volume back
    local lines
    lines=$(ologs "$1" churnfs-obj | grep '^took over ')
    echo "$lines"
    [[ $(wc -l <<<"$lines") -eq $2 && $(grep -c '(ours already)' <<<"$lines") -eq $2 ]] || return 1
    sed -n 's/.* epoch \([0-9]*\) .*/\1/p' <<<"$lines" \
      | awk 'NR > 1 && $1 != last + 1 { bad = 1 } { last = $1 } END { exit bad || NR == 0 }'
  }
  SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  step "obj: 20 kills under one ledger"      kills kills-$RUN 20
  step "obj: each start proved that the one before is dead" proved "$SINCE" 20
  step "obj: every acknowledged write survived 20 kills" oclient client-b ledger-verify kills-$RUN

  disk_lost() {
    writer disk-$RUN 600; grows disk-$RUN || return 1
    "${DC[@]}" --profile object kill -s KILL churnfs-obj
    wait $WRITER_PID
    "${DC[@]}" --profile object run --rm --no-deps obj-disk
  }
  step "obj: kill -9 and the disk is lost"   disk_lost
  SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  "${DC[@]}" --profile object up -d --no-deps churnfs-obj
  step "obj: the server does not start without its log" exits 1
  says_why() { ologs "$SINCE" churnfs-obj | grep 'and that log cannot be used'; }
  step "obj: it says why" says_why
  step "obj: it starts with --accept-log-loss" \
    "${DC[@]}" --profile object up -d --wait --no-deps churnfs-obj-accept
  step "obj: only the last writes are lost" \
    "${DC[@]}" --profile client run --rm --no-deps -e CHURNFS_SERVER=churnfs-obj-accept client-b ledger-tail disk-$RUN
  has_loss() {
    "${DC[@]}" --profile object exec -T churnfs-obj-accept curl -fsS http://127.0.0.1:3049/status | grep '^loss '
  }
  step "obj: /status has the loss" has_loss
  step "obj: stop it" "${DC[@]}" --profile object stop churnfs-obj-accept
  step "obj: the usual server is back" "${DC[@]}" --profile object up -d --wait churnfs-obj

  paused() {  # longer than the lease, so another node takes the volume
    writer pause-$RUN 600; grows pause-$RUN || return 1
    "${DC[@]}" --profile object pause churnfs-obj
    "${DC[@]}" --profile object up -d --wait --no-deps churnfs-obj3; local ok=$?
    "${DC[@]}" --profile object unpause churnfs-obj
    wait $WRITER_PID
    return $ok
  }
  step "obj: another node takes over from a paused one" paused
  step "obj: the paused one is fenced"       exits 3
  step "obj: only the last writes are lost (pause)" \
    "${DC[@]}" --profile client run --rm --no-deps -e CHURNFS_SERVER=churnfs-obj3 client-b ledger-tail pause-$RUN
  step "obj: stop the other node" "${DC[@]}" --profile object stop churnfs-obj3
  SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  step "obj: the first node has the volume again" "${DC[@]}" --profile object up -d --wait churnfs-obj
  no_replay() {
    local lines; lines=$(ologs "$SINCE" churnfs-obj | grep 'took over\|replayed')
    echo "$lines"; [[ "$lines" == *"took over"* && "$lines" != *replayed* ]]
  }
  step "obj: it does not replay what it had before" no_replay

  # --- read replica (plan 2b) -------------------------------------------
  step "obj: read replica up" "${DC[@]}" --profile object up -d --wait --no-deps churnfs-ro
  step "obj: write a tree on the owner"      oclient client-a write rp-$RUN
  step "obj: replica serves it" bash -c '
    for i in $(seq 1 10); do
      '"${DC[*]}"' --profile client run --rm --no-deps -e CHURNFS_SERVER=churnfs-ro client-b verify rp-'"$RUN"' && exit 0
      sleep 2
    done; exit 1'
  step "obj: stop replica" "${DC[@]}" --profile object stop churnfs-ro

  # --- commit race: a second node takes the volume over -----------------
  step "obj: second node takes over" "${DC[@]}" --profile object up -d --wait --no-deps churnfs-obj2
  step "obj: old owner commits and is fenced" bash -c '
    '"${DC[*]}"' --profile client run --rm --no-deps -e CHURNFS_SERVER=churnfs-obj client-a poke '"$RUN"'
    for i in $(seq 1 60); do
      st=$('"${DC[*]}"' --profile object ps -a --format "{{.State}} {{.ExitCode}}" churnfs-obj)
      echo "churnfs-obj: $st"
      [[ "$st" == "exited 3" ]] && exit 0
      [[ "$st" == exited* ]] && exit 1
      sleep 1
    done; exit 1'
  step "obj: new owner serves committed data" \
    "${DC[@]}" --profile client run --rm --no-deps -e CHURNFS_SERVER=churnfs-obj2 client-b verify oa-$RUN
  step "obj: new owner serves committed data (b)" \
    "${DC[@]}" --profile client run --rm --no-deps -e CHURNFS_SERVER=churnfs-obj2 client-a verify ob-$RUN
  step "obj: stop new owner" "${DC[@]}" --profile object stop churnfs-obj2
  step "obj: fsck via s3 URI" "${DC[@]}" --profile object run --rm --no-deps \
    --entrypoint churnfs-fsck obj-tools "s3://churnfs-test/e2e-$RUN/vol1"
  step "obj: memory: nothing was killed" no_oom
fi


if [[ $CLUSTER -eq 1 ]]; then
  # --- three nodes on one volume (plan 3c) --------------------------------
  # At the level s3, so that every acknowledged write is at the node that takes over.
  # Timings from compose.yaml: T = 4 s, margin 2 s, heartbeat 0.5 s.
  CDC=("${DC[@]}" --profile cluster)
  NODES=(node-1 node-2 node-3)
  NET_STORE=${PROJECT}_storenet
  NET_CLIENTS=${PROJECT}_default
  cclient() { local srv=$1; shift; "${DC[@]}" --profile client run --rm --no-deps -e CHURNFS_SERVER="$srv" "$@"; }
  health() { "${CDC[@]}" ps -a --format '{{.Health}}' "$1" 2>/dev/null; }
  nstate() { "${CDC[@]}" ps -a --format '{{.State}} {{.ExitCode}}' "$1" 2>/dev/null; }
  cid() { "${CDC[@]}" ps -aq "$1"; }
  others() { local n; for n in "${NODES[@]}"; do [[ " $* " == *" $n "* ]] || echo "$n"; done; }
  wait_owner() {  # wait_owner <secs> <candidates...>: sets OWNER to the first that serves
    local limit=$1 i n; shift
    for i in $(seq 1 $((limit * 2))); do
      for n in "$@"; do
        [[ "$(health "$n")" == healthy ]] && { OWNER=$n; echo "owner: $n"; return 0; }
      done
      sleep 0.5
    done; return 1
  }
  wait_exit() {  # wait_exit <node> <code> <secs>
    local i st
    for i in $(seq 1 "$3"); do
      st=$(nstate "$1"); [[ "$st" == exited* ]] && { echo "$1: $st"; [[ "$st" == "exited $2" ]]; return; }
      sleep 1
    done; echo "$1 still $(nstate "$1")"; return 1
  }
  standby() {  # standby <node>: running, not serving, for a while
    local i
    for i in $(seq 1 8); do
      [[ "$(nstate "$1")" == running* && "$(health "$1")" != healthy ]] || { echo "$1: $(nstate "$1") $(health "$1")"; return 1; }
      sleep 1
    done
  }
  cfsck() {
    "${CDC[@]}" run --rm --no-deps --entrypoint churnfs-fsck cluster-tools "s3://churnfs-test/cluster-$RUN/vol1" 2>/dev/null
  }
  manifest_owner() { cfsck | sed -n 's/^manifest: .* owner=\([^ ]*\) .*/\1/p'; }
  manifest_epoch() { cfsck | sed -n 's/^manifest: .* epoch=\([0-9]*\) .*/\1/p'; }

  step "cluster: node-1 owns the volume" "${CDC[@]}" up -d --wait node-1
  step "cluster: node-2, node-3 start as standbys" bash -c "
    ${CDC[*]} up -d node-2 node-3 && sleep 2"
  step "cluster: node-2 waits"               standby node-2
  step "cluster: node-3 waits"               standby node-3
  step "cluster: write a tree on node-1"     cclient node-1 client-a write c1-$RUN

  # Owner crash under load: every write the client saw acknowledged
  # (fsync returned) is on the node that takes over.
  cclient node-1 client-a ledger crash-$RUN 45 & LEDGER=$!
  sleep 8
  KILLED=$SECONDS
  step "crash: kill -9 node-1 under write load" "${CDC[@]}" kill -s KILL node-1
  step "crash: a standby takes over"         wait_owner 60 node-2 node-3
  echo "takeover after $((SECONDS - KILLED)) s (T + margin = 6 s)"
  step "crash: took T + margin at least" test $((SECONDS - KILLED)) -ge 5
  step "crash: ledger writer stopped"        wait $LEDGER
  step "crash: every acknowledged write survived" cclient "$OWNER" client-b ledger-verify crash-$RUN
  step "crash: committed tree survived"      cclient "$OWNER" client-b verify c1-$RUN
  step "crash: node-1 rejoins as a standby" bash -c "${CDC[*]} up -d node-1"
  step "crash: node-1 waits"                 standby node-1

  # Stalled owner: paused, replaced, resumed. It must not answer from
  # its stale state, and exits once it notices.
  OLD=$OWNER
  step "stall: pause the owner ($OLD)"       "${CDC[@]}" pause "$OLD"
  step "stall: another node takes over"      wait_owner 60 $(others "$OLD")
  step "stall: write a tree on the new owner" cclient "$OWNER" client-a write s-$RUN
  step "stall: resume the old owner"         "${CDC[@]}" unpause "$OLD"
  step "stall: old owner serves nothing stale" cclient "$OLD" client-b probe-stale s-$RUN
  step "stall: old owner exits 3 (fenced)"   wait_exit "$OLD" 3 30
  step "stall: new owner serves the tree"    cclient "$OWNER" client-b verify s-$RUN
  step "stall: old owner rejoins as a standby" bash -c "${CDC[*]} up -d $OLD && sleep 1"

  # Partition from the store: the owner stops serving within T, a
  # standby takes over; back on the store, the old owner is fenced.
  OLD=$OWNER
  step "store partition: cut $OLD off the store" docker network disconnect "$NET_STORE" "$(cid "$OLD")"
  step "store partition: another node takes over" wait_owner 60 $(others "$OLD")
  step "store partition: write a tree on the new owner" cclient "$OWNER" client-a write p-$RUN
  step "store partition: cut-off owner serves nothing stale" cclient "$OLD" client-b probe-stale p-$RUN
  step "store partition: reconnect $OLD"     docker network connect "$NET_STORE" "$(cid "$OLD")"
  step "store partition: old owner exits 3 (fenced)" wait_exit "$OLD" 3 30
  step "store partition: old owner rejoins as a standby" bash -c "${CDC[*]} up -d $OLD && sleep 1"

  # Partition from the clients only: heartbeats go on, nobody takes over.
  E0=$(manifest_epoch)
  step "client partition: cut $OWNER off its clients" docker network disconnect "$NET_CLIENTS" "$(cid "$OWNER")"
  sleep 15
  step "client partition: no takeover"      bash -c "[[ \$(${CDC[*]} ps -a --format '{{.Health}}' $OWNER) == healthy ]]"
  E1=$(manifest_epoch); O1=$(manifest_owner)
  echo "epoch $E0 -> $E1, owner $O1"
  step "client partition: same owner and epoch" test "$O1" == "$OWNER" -a "$E0" == "$E1"
  step "client partition: reconnect"         docker network connect "$NET_CLIENTS" "$(cid "$OWNER")"
  step "client partition: owner serves again" cclient "$OWNER" client-b verify p-$RUN

  # Slow store: commits and heartbeats take longer, well below T. Nobody
  # may take over. A delay that does nothing would prove nothing, so it is
  # measured: the best of five requests.
  store_ms() {
    "${CDC[@]}" exec -T "$OWNER" bash -c '
      for i in 1 2 3 4 5; do curl -fsS -o /dev/null -w "%{time_total}\n" http://store:9000/health || exit 1; done' \
      | sort -n | awk 'NR == 1 { printf "%d", $1 * 1000 }'
  }
  E0=$(manifest_epoch)
  M0=$(store_ms)
  step "slow store: delay every answer by 80 ms" slow_store on
  M1=$(store_ms)
  echo "one request from $OWNER: $M0 ms -> $M1 ms"
  step "slow store: the delay is there"      test -n "$M0" -a "${M1:-0}" -ge $(( ${M0:-0} + 60 ))
  step "slow store: ledger"                  cclient "$OWNER" client-a ledger slow-$RUN 30
  step "slow store: owner still serves"      bash -c "[[ \$(${CDC[*]} ps -a --format '{{.Health}}' $OWNER) == healthy ]]"
  step "slow store: remove the delay"        slow_store off
  E1=$(manifest_epoch); O1=$(manifest_owner)
  echo "epoch $E0 -> $E1, owner $O1"
  step "slow store: same owner and epoch" test -n "$E0" -a "$O1" == "$OWNER" -a "$E0" == "$E1"
  step "slow store: every acknowledged write is there" cclient "$OWNER" client-b ledger-verify slow-$RUN

  # Planned move: the owner hands off to a standby, which takes over
  # without waiting T + margin.
  OLD=$OWNER
  TO=$(others "$OLD" | head -1)
  step "move: $TO is a standby"              standby "$TO"
  MOVED=$SECONDS
  step "move: hand off $OLD -> $TO" "${CDC[@]}" exec "$OLD" curl -fsS -X POST "http://127.0.0.1:3049/handoff?to=$TO"
  step "move: $TO serves"                    wait_owner 30 "$TO"
  echo "planned move took $((SECONDS - MOVED)) s"
  # Not by the clock, see the same step with --namespace.
  step "move: $TO was named as the next owner, and did not wait" bash -c \
    "${CDC[*]} logs --no-log-prefix $TO | grep '^took over .* (planned move)'"
  step "move: old owner exits 0"             wait_exit "$OLD" 0 30
  step "move: trees moved along"             cclient "$TO" client-a verify c1-$RUN
  step "move: ledger moved along"            cclient "$TO" client-a ledger-verify crash-$RUN
  step "cluster: users"                      cclient "$TO" client-a users

  # Invariants: fsck (trees, segments, manifest log) and no garbage.
  step "cluster: fsck clean, log contiguous, epochs never decrease" bash -c "
    out=\$(${CDC[*]} run --rm --no-deps --entrypoint churnfs-fsck cluster-tools s3://churnfs-test/cluster-$RUN/vol1)
    rc=\$?; echo \"\$out\"; [[ \$rc -eq 0 ]] && grep -q '^log: .* OK' <<<\"\$out\""
  step "cluster: no garbage left after the delay" bash -c '
    for i in $(seq 1 30); do
      st=$('"${CDC[*]}"' run --rm --no-deps --entrypoint churnfs-fsck cluster-tools s3://churnfs-test/cluster-'"$RUN"'/vol1 2>/dev/null | grep ^segments:)
      echo "$st"
      [[ "$st" == *"pending_gc=0 unreferenced=0" ]] && exit 0
      sleep 3
    done; exit 1'
  step "cluster: memory: nothing was killed" no_oom
fi

if [[ $NS -eq 1 ]]; then
  # --- cluster namespace (plan phase 4) ----------------------------------
  # Two volumes at /a and /b, three nodes. Every node serves the root;
  # a junction another node serves is a referral (NFS4ERR_MOVED +
  # fs_locations) the kernel follows.
  NDC=("${DC[@]}" --profile ns)
  NSNODES=(ns-1 ns-2 ns-3)
  # One-off tools (fsck, mkfs) run as ns-init, never as a node's service
  # (likewise obj-tools and cluster-tools above):
  # a `compose run` container answers to its service's DNS name, and a
  # node resolving ns-1 for a referral could then name the tool's
  # short-lived container (the client got "Connection refused").
  nsclient() { local srv=$1; shift; "${DC[@]}" --profile client run --rm --no-deps -e CHURNFS_SERVER="$srv" "$@"; }
  nsfsck() { "${NDC[@]}" run --rm --no-deps --entrypoint churnfs-fsck ns-init --cluster "s3://churnfs-test/ns-$RUN/$1" 2>/dev/null; }
  # Who serves a volume: its manifest owner, once that node says so.
  ns_owner() {  # ns_owner <name>: prints the node serving /<name>
    local o; o=$(nsfsck "$1" | sed -n 's/^manifest: .* owner=\([^ ]*\) .*/\1/p')
    [[ " ${NSNODES[*]} " == *" $o "* ]] || return 1
    "${NDC[@]}" logs --no-log-prefix ${NSSINCE:+--since "$NSSINCE"} "$o" 2>/dev/null \
      | grep -q "serving volume [0-9a-f]* at /$1 " || return 1
    echo "$o"
  }
  wait_ns_owner() {  # wait_ns_owner <name> <secs> [not-this-node]: sets NSOWNER
    local i o
    for i in $(seq 1 "$2"); do
      o=$(ns_owner "$1") && [[ "$o" != "${3:-}" ]] && { NSOWNER=$o; echo "$1 served by $o"; return 0; }
      sleep 1
    done; return 1
  }
  ns_free() {  # a node serving neither volume
    local n; for n in "${NSNODES[@]}"; do [[ "$n" != "$1" && "$n" != "$2" ]] && { echo "$n"; return; }; done
  }

  step "ns: make /a and /b, start three nodes" "${NDC[@]}" up -d --wait ns-1 ns-2 ns-3
  step "ns: /a placed" wait_ns_owner a 60; A_OWNER=$NSOWNER
  step "ns: /b placed" wait_ns_owner b 60; B_OWNER=$NSOWNER
  FREE=$(ns_free "$A_OWNER" "$B_OWNER")
  echo "a on $A_OWNER, b on $B_OWNER, $FREE free"

  # Referrals: every node serves the root; walking into a junction
  # another node serves follows the referral.
  step "ns: root on $FREE lists a and b, each its own fs" nsclient "$FREE" client-a ns-list a b
  step "ns: write /b through $A_OWNER (referral)" \
    nsclient "$A_OWNER" -e CHURNFS_SUBDIR=b client-a write rb-$RUN
  step "ns: read /b on its owner $B_OWNER" \
    nsclient "$B_OWNER" -e CHURNFS_SUBDIR=b client-b verify rb-$RUN
  step "ns: write /a through $FREE (referral)" \
    nsclient "$FREE" -e CHURNFS_SUBDIR=a client-a write ra-$RUN
  step "ns: read /a through $B_OWNER (referral)" \
    nsclient "$B_OWNER" -e CHURNFS_SUBDIR=a client-b verify ra-$RUN
  step "ns: users on /b through $A_OWNER (referral)" \
    nsclient "$A_OWNER" -e CHURNFS_SUBDIR=b client-a users

  # Planned move during I/O: /b from its owner to the free node. What a
  # Linux 4.0 client does with the volume it has mounted is recorded,
  # not required; every acknowledged write must be on the new owner.
  nsclient "$B_OWNER" -e CHURNFS_SUBDIR=b client-a ledger mv-$RUN 25 & LEDGER=$!
  sleep 5
  MOVED=$SECONDS
  step "ns: move /b $B_OWNER -> $FREE" \
    "${NDC[@]}" exec "$FREE" curl -fsS -X POST -H "Authorization: Bearer e2e-tests" \
    "http://127.0.0.1:3049/move?volume=b&to=$FREE"
  step "ns: $FREE serves /b" wait_ns_owner b 30 "$B_OWNER"
  echo "planned move took $((SECONDS - MOVED)) s"
  # Not by the clock: the old owner commits first, which takes longer on a slow
  # machine. The new one says whether it was named, or waited T + margin.
  step "ns: $FREE was named as the next owner, and did not wait" bash -c \
    "${NDC[*]} logs --no-log-prefix $FREE | grep ' at /b (planned move)'"
  step "ns: NFS state handed over, no grace (plan 5b)" bash -c \
    "${NDC[*]} logs --no-log-prefix $FREE | grep 'state records, no grace period'"
  wait $LEDGER; echo "ledger writer exit: $? (Linux 4.0 client on a moved volume, recorded)"
  step "ns: acknowledged writes on the new owner" \
    nsclient "$FREE" -e CHURNFS_SUBDIR=b client-b ledger-verify mv-$RUN
  step "ns: /b tree moved along (through $A_OWNER)" \
    nsclient "$A_OWNER" -e CHURNFS_SUBDIR=b client-b verify rb-$RUN
  B_OWNER=$FREE

  # Snapshots of /b by calls to the node that serves /a, which passes them on.
  nssnap() {  # nssnap <node> <create|list|delete> <args...>
    local node=$1 what=$2; shift 2
    "${NDC[@]}" exec -T "$node" churnfs-snapshot "$what" --admin 127.0.0.1:3049 --token-file /admin.token "$@"
  }
  step "ns: snapshot of /b through $A_OWNER, which does not serve it" nssnap "$A_OWNER" create b before
  step "ns: write /b after the snapshot" nsclient "$B_OWNER" -e CHURNFS_SUBDIR=b client-a write after-$RUN
  step "ns: the snapshot has the tree from before" \
    nsclient "$A_OWNER" -e CHURNFS_SUBDIR=b/.snapshots/before client-b verify rb-$RUN
  step "ns: and not the one from after" \
    nsclient "$A_OWNER" --entrypoint bash client-b -c '
      mkdir -p /m && mount -t nfs4 -o vers=4.0,proto=tcp,port=2049 "$CHURNFS_SERVER:/" /m &&
      ls /m/b/xclient > /tmp/now && ls /m/b/.snapshots/before/xclient > /tmp/then &&
      cat /tmp/now && grep -q "^after-" /tmp/now && ! grep -q "^after-" /tmp/then'

  # Whole-cluster restart: stop every node, start them in another order;
  # both volumes come back with their data.
  step "ns: stop all nodes" "${NDC[@]}" stop ns-1 ns-2 ns-3
  NSSINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  step "ns: start in reverse order" bash -c "
    ${NDC[*]} start ns-3 && sleep 2 && ${NDC[*]} start ns-2 && sleep 2 && ${NDC[*]} start ns-1"
  step "ns: /a back" wait_ns_owner a 60
  step "ns: /b back" wait_ns_owner b 60
  step "ns: /a intact after restart" nsclient ns-1 -e CHURNFS_SUBDIR=a client-a verify ra-$RUN
  step "ns: /b intact after restart" nsclient ns-1 -e CHURNFS_SUBDIR=b client-b verify rb-$RUN
  nssees() { nssnap "$1" list b | awk -F'\t' '$2 == "before" { f = 1 } END { exit !f }'; }
  nslacks() { local all; all=$(nssnap "$1" list b) && ! grep before <<<"$all"; }
  for n in "${NSNODES[@]}"; do
    step "ns: $n lists the snapshot of /b" nssees "$n"
  done
  SNAP=$(nssnap ns-1 list b | awk -F'\t' '$2 == "before" { print $1 }')
  step "ns: ns-2 deletes it" nssnap ns-2 delete b "$SNAP"
  step "ns: ns-3 does not list it any more" nslacks ns-3

  # Split (plan 5c): /a/proj becomes a volume of its own at /c, placed on
  # the node that is free, and reached through a referral.
  step "ns: write /a/proj" nsclient ns-1 -e CHURNFS_SUBDIR=a/proj client-a write sp-$RUN
  sleep 3   # the owner's txg commits it; the split copies the newest commit
  step "ns: split /a/proj into a volume at /c" "${NDC[@]}" run --rm --no-deps --entrypoint churnfs-mkfs \
    ns-init --cluster "s3://churnfs-test/ns-$RUN/c" --split-from a --path /proj
  step "ns: /c placed" wait_ns_owner c 60
  step "ns: /c holds the split tree (through ns-1)" \
    nsclient ns-1 -e CHURNFS_SUBDIR=c client-b verify sp-$RUN
  step "ns: /a/proj still there" nsclient ns-1 -e CHURNFS_SUBDIR=a/proj client-b verify sp-$RUN

  for v in a b c; do
    step "ns: fsck /$v clean" bash -c "
      out=\$(${NDC[*]} run --rm --no-deps --entrypoint churnfs-fsck ns-init --cluster s3://churnfs-test/ns-$RUN/$v)
      rc=\$?; echo \"\$out\"; [[ \$rc -eq 0 ]] && grep -q '^log: .* OK' <<<\"\$out\""
  done
  step "ns: memory: nothing was killed" no_oom
fi

echo; echo "=== results ==="
printf '%s\n' "${RESULTS[@]}"
exit $FAILED
