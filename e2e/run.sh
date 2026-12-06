#!/usr/bin/env bash
# Compose e2e runner: cownfs server + Linux kernel NFSv4.0 clients.
#
#   e2e/run.sh              server + kernel-client suites
#   e2e/run.sh --object     also run the object-storage tests against RustFS (S3),
#                           and the client suites against a server on an
#                           object volume, plus a takeover/fencing race
#   e2e/run.sh --keep       leave the stack up afterwards (mount from host on :22049)
#
# Needs Docker with privileged containers and an NFS-capable kernel
# (OrbStack / Docker Desktop on macOS, or native Linux).
set -uo pipefail
cd "$(dirname "$0")"

OBJECT=0; KEEP=0
for a in "$@"; do
  case "$a" in
    --object) OBJECT=1 ;;
    --keep)   KEEP=1 ;;
    *) echo "unknown arg $a"; exit 2 ;;
  esac
done

DC=(docker compose -f compose.yaml)
RESULTS=()
FAILED=0

step() {  # step <name> <cmd...>
  local name=$1; shift
  echo; echo "=== $name ==="
  if "$@"; then RESULTS+=("PASS  $name"); else RESULTS+=("FAIL  $name"); FAILED=1; fi
}
client() { "${DC[@]}" --profile client run --rm "$@"; }

cleanup() {
  if [[ $FAILED -ne 0 ]]; then
    echo; echo "=== cownfs server log (tail) ==="
    "${DC[@]}" logs --tail 80 cownfs || true
  fi
  if [[ $KEEP -eq 0 ]]; then
    "${DC[@]}" --profile client --profile object down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

echo "=== build ==="
"${DC[@]}" --profile client build || exit 1
[[ $OBJECT -eq 1 ]] && { "${DC[@]}" --profile object build || exit 1; }

# Fresh volume every run.
"${DC[@]}" --profile client --profile object down -v --remove-orphans >/dev/null 2>&1
"${DC[@]}" up -d --wait cownfs || { FAILED=1; exit 1; }

RUN=$(date +%s)
export COWNFS_RUN=$RUN   # object volumes live under e2e-$RUN in the bucket

step "smoke (client-a)"                    client client-a smoke
step "concurrent writers (a, b)" bash -c "
  ${DC[*]} --profile client run --rm client-a write a-$RUN & pa=\$!
  ${DC[*]} --profile client run --rm client-b write b-$RUN & pb=\$!
  wait \$pa && wait \$pb"
step "cross-verify: b reads a's tree"      client client-b verify a-$RUN
step "cross-verify: a reads b's tree"      client client-a verify b-$RUN
step "fio randwrite verify (client-a)"        client client-a fio

step "server restart" "${DC[@]}" restart cownfs
step "server healthy after restart" "${DC[@]}" up -d --wait cownfs
step "data survives restart (a's tree)"    client client-b verify a-$RUN
step "data survives restart (b's tree)"    client client-a verify b-$RUN

step "stop server" "${DC[@]}" stop cownfs
step "offline fsck" "${DC[@]}" run --rm --no-deps --entrypoint cownfs-fsck cownfs /data/cownfs.img
[[ $KEEP -eq 1 ]] && "${DC[@]}" up -d --wait cownfs

if [[ $OBJECT -eq 1 ]]; then
  step "object store conformance + e2e vs RustFS" "${DC[@]}" --profile object run --rm object-tests

  # --- single node on a bucket (plan 1e) ---------------------------------
  OBJ=(-e COWNFS_SERVER=cownfs-obj)
  oclient() { "${DC[@]}" --profile client run --rm --no-deps "${OBJ[@]}" "$@"; }
  ostate() { "${DC[@]}" --profile object ps -a --format '{{.State}} {{.ExitCode}}' cownfs-obj; }
  step "object volume server up" "${DC[@]}" --profile object up -d --wait cownfs-obj
  step "obj: smoke (client-a)"               oclient client-a smoke
  step "obj: concurrent writers (a, b)" bash -c "
    ${DC[*]} --profile client run --rm --no-deps ${OBJ[*]} client-a write oa-$RUN & pa=\$!
    ${DC[*]} --profile client run --rm --no-deps ${OBJ[*]} client-b write ob-$RUN & pb=\$!
    wait \$pa && wait \$pb"
  step "obj: cross-verify b reads a's tree"  oclient client-b verify oa-$RUN
  step "obj: fio randwrite verify"           oclient client-a fio
  step "obj: server restart (takeover by itself)" "${DC[@]}" --profile object restart cownfs-obj
  step "obj: healthy after restart"          "${DC[@]}" --profile object up -d --wait cownfs-obj
  step "obj: data survives restart"          oclient client-a verify ob-$RUN

  # --- space reclamation (plan 2a) -------------------------------------
  # Segment objects come back to a bound after files are deleted, and the
  # orphans of a killed commit disappear after the GC delay.
  objstat() {  # prints "<objects> <live> <pending> <unreferenced>"
    "${DC[@]}" --profile object run --rm --no-deps --entrypoint cownfs-fsck cownfs-obj \
      "s3://cownfs-test/e2e-$RUN/vol1" 2>/dev/null \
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
  read -r O0 _ <<<"$(objstat)"
  echo "segments before fill: $O0"
  step "obj: fill 96 MiB"                    oclient client-a fill big-$RUN 96
  read -r O1 _ <<<"$(objstat)"
  echo "segments after fill: $O1"
  step "obj: fill added segments" test "${O1:-0}" -ge $(( ${O0:-0} + 40 ))
  step "obj: delete it"                      oclient client-a remove big-$RUN
  step "obj: segments reclaimed"             reclaimed $(( ${O0:-0} + 8 ))
  step "obj: kill -9 the owner mid-write" bash -c '
    '"${DC[*]}"' --profile client run --rm --no-deps -e COWNFS_SERVER=cownfs-obj client-b write ok-'"$RUN"' & pw=$!
    sleep 4
    '"${DC[*]}"' --profile object kill -s KILL cownfs-obj
    '"${DC[*]}"' --profile object up -d --wait cownfs-obj
    wait $pw'
  step "obj: tree written across the crash is intact" oclient client-a verify ok-$RUN
  step "obj: no garbage left after the delay" reclaimed 100000

  # --- read replica (plan 2b) -------------------------------------------
  step "obj: read replica up" "${DC[@]}" --profile object up -d --wait --no-deps cownfs-ro
  step "obj: write a tree on the owner"      oclient client-a write rp-$RUN
  step "obj: replica serves it" bash -c '
    for i in $(seq 1 10); do
      '"${DC[*]}"' --profile client run --rm --no-deps -e COWNFS_SERVER=cownfs-ro client-b verify rp-'"$RUN"' && exit 0
      sleep 2
    done; exit 1'
  step "obj: stop replica" "${DC[@]}" --profile object stop cownfs-ro

  # --- commit race: a second node takes the volume over -----------------
  step "obj: second node takes over" "${DC[@]}" --profile object up -d --wait --no-deps cownfs-obj2
  step "obj: old owner commits and is fenced" bash -c '
    '"${DC[*]}"' --profile client run --rm --no-deps -e COWNFS_SERVER=cownfs-obj client-a poke '"$RUN"'
    for i in $(seq 1 60); do
      st=$('"${DC[*]}"' --profile object ps -a --format "{{.State}} {{.ExitCode}}" cownfs-obj)
      echo "cownfs-obj: $st"
      [[ "$st" == "exited 3" ]] && exit 0
      [[ "$st" == exited* ]] && exit 1
      sleep 1
    done; exit 1'
  step "obj: new owner serves committed data" \
    "${DC[@]}" --profile client run --rm --no-deps -e COWNFS_SERVER=cownfs-obj2 client-b verify oa-$RUN
  step "obj: new owner serves committed data (b)" \
    "${DC[@]}" --profile client run --rm --no-deps -e COWNFS_SERVER=cownfs-obj2 client-a verify ob-$RUN
  step "obj: stop new owner" "${DC[@]}" --profile object stop cownfs-obj2
  step "obj: fsck via s3 URI" "${DC[@]}" --profile object run --rm --no-deps \
    --entrypoint cownfs-fsck cownfs-obj "s3://cownfs-test/e2e-$RUN/vol1"
fi

echo; echo "=== results ==="
printf '%s\n' "${RESULTS[@]}"
exit $FAILED
