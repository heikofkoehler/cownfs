#!/usr/bin/env bash
# Compose e2e runner: cownfs server + Linux kernel NFSv4.0 clients.
#
#   e2e/run.sh              server + kernel-client suites
#   e2e/run.sh --object     also run the object-storage e2e against RustFS (S3)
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
fi

echo; echo "=== results ==="
printf '%s\n' "${RESULTS[@]}"
exit $FAILED
