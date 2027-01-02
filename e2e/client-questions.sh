#!/usr/bin/env bash
# Asks the NFSv4.0 client of this kernel what the design rests on: how it
# treats forks made by mkdir, referrals, moves, lost state and TLS. The server
# is a small fake one (client-questions/fake.py). The answers are in
# docs/plan-items.md, "Answers of 4.11a".
#
#   e2e/client-questions.sh                 everything but --long
#   e2e/client-questions.sh --only R,L2     a group (F, R, L, T) or a question
#   e2e/client-questions.sh --no-tls        without the questions about TLS
#   e2e/client-questions.sh --long          also the one that takes 20 minutes
#   e2e/client-questions.sh --log DIR       answers.tsv and wire.log go there
#   e2e/client-questions.sh --keep-image
#   e2e/client-questions.sh --may-hang      the answers count (status 0 or 1), even if
#                                           a program then hangs in the kernel. For
#                                           R6 and R8, each alone: nothing is asked
#                                           after a hang
#   e2e/client-questions.sh --may-crash     needed everywhere but on a CI runner
#   e2e/client-questions.sh --shared        also while other containers run
#
# Exit status: 0 all as expected, 1 this kernel or a program does something
# else, 2 it could not be asked, or something was left in the kernel. 1 also if
# there is a difference and another question could not be asked.
#
# It can crash the kernel: some questions hang the client on purpose, and Linux
# 6.8 does not survive every forced unmount of such a client (e2e/README.md).
# So outside a CI runner (CI=true) it does not begin without --may-crash, and
# nowhere while other containers run, unless --shared is given too.
#
# Needs Docker with privileged containers and an NFS-capable kernel. The
# container has no network, and nothing of the host is changed, but for the
# kernel module "tls": the kernel loads it, and it is removed at the end if it
# was not there before.
set -uo pipefail

LOG=""; KEEP=0; TLS=1; SHARED=0; MAY_CRASH=0; MAY_HANG=0; ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --only) [[ $# -ge 2 ]] || { echo "--only needs groups or questions"; exit 2; }
            ARGS+=(--only "$2"); shift ;;
    --log) [[ $# -ge 2 ]] || { echo "--log needs a directory"; exit 2; }
           LOG=$2; shift ;;
    --tls) TLS=1 ;;
    --no-tls) TLS=0; ARGS+=(--no-tls) ;;
    --long) ARGS+=(--long) ;;
    --keep-image) KEEP=1 ;;
    --shared) SHARED=1 ;;
    --may-crash) MAY_CRASH=1 ;;
    --may-hang) MAY_HANG=1 ;;
    *) echo "unknown arg $1"; exit 2 ;;
  esac
  shift
done
if [[ -n $LOG ]]; then mkdir -p "$LOG" && LOG=$(cd "$LOG" && pwd) || exit 2; fi
cd "$(dirname "$0")" || exit 2

IMAGE=churnfs-client-questions
NAME=$IMAGE-$$

if [[ $MAY_CRASH -eq 0 && ${CI:-} != true ]]; then
  echo "a run can crash the kernel that Docker uses, with all its containers (e2e/README.md)"
  echo "start the workflow 'Questions to the Linux client', or give --may-crash on a machine of its own"
  exit 2
fi
running=$(docker ps --format '{{.Names}}') || { echo "Docker does not answer"; exit 2; }
if [[ $SHARED -eq 0 && -n $running ]]; then
  echo "other containers run on this kernel, which a run can crash:" $running
  echo "stop them, use another machine, or give --shared"
  exit 2
fi

# Kernel threads of the client for a server of ours. They end soon after the
# last mount, so one that stays has no server.
threads() {
  docker run --rm --name "$NAME-look" --network none --pid host --entrypoint bash "$IMAGE" -c \
    "ps -eo pid=,args= | grep -E '\[127\.7\.11\.[0-9]+-man' || true"
}
others() { docker ps --format '{{.Names}}' | grep "^$IMAGE-" | grep -v "^$NAME"; }
nothing_left() {
  local found
  for _ in {1..30}; do
    found=$(threads) || return 1
    [[ -z $found ]] && return 0
    if [[ -n $(others) ]]; then
      echo "another run is going on, so threads of the client say nothing"; return 0
    fi
    sleep 2
  done
  echo "left in the kernel by a run of this script:"
  echo "$found"
  echo "e2e/README.md, \"Questions to the Linux client\", says what to do."
  return 1
}
tls_module() { docker run --rm --name "$NAME-look" --network none --entrypoint grep "$IMAGE" -c '^tls ' /proc/modules; }

# run.sh has done all it can, and a program hangs in the kernel all the same.
given_up() {
  [[ $(docker inspect -f '{{.State.Running}}' "$NAME" 2>/dev/null) == true ]] \
    && docker logs "$NAME" 2>&1 | grep '^run.sh: still mounted' >/dev/null
}
# The status by the answers that there are.
judge() {
  awk -F'\t' '$2 == "DIFFERENT" { bad = 1 } $2 == "PASS" || $2 == "NEW" { ok = 1 }
    END { exit bad ? 1 : ok ? 0 : 2 }' "$OUT/answers.tsv"
}

# Never rm -f while it runs: that would take the servers from under the mounts.
cleanup() {
  trap '' INT TERM
  given_up && return   # Docker would wait for it for ever
  docker stop -t 400 "$NAME" >/dev/null 2>&1
  docker rm "$NAME" >/dev/null 2>&1
  [[ $KEEP -eq 1 ]] || docker rmi "$IMAGE" >/dev/null 2>&1
}
OUT=$(mktemp -d)
trap 'exit 2' INT TERM
trap 'cleanup; rm -rf "$OUT"' EXIT

if ! out=$(docker build -t "$IMAGE" client-questions 2>&1); then
  echo "$out"; echo "the image cannot be built"; exit 2
fi
nothing_left || exit 2
had_tls=$(tls_module)

docker run -d --name "$NAME" --network none --privileged --memory 512m --memory-swap 512m \
  "$IMAGE" ${ARGS[@]+"${ARGS[@]}"} >/dev/null || exit 2
docker logs -f "$NAME" 2>&1 & logs=$!
# A process that hangs in the kernel keeps the container. It gets a minute more.
minute=12
while [[ $(docker inspect -f '{{.State.Running}}' "$NAME") == true && $minute -gt 0 ]]; do
  given_up && (( minute-- ))
  sleep 5 & wait $!   # in the background, so that a signal gets through
done
docker cp -q "$NAME:/out/." "$OUT"
saved=1
[[ -z $LOG ]] || cp "$OUT"/* "$LOG" || saved=0
if given_up; then
  kill $logs 2>/dev/null
  echo "the container $NAME does not end: a program hangs in the kernel. Restart the machine."
  [[ $MAY_HANG -eq 1 ]] || exit 2
  [[ $saved -eq 1 ]] || exit 2
  judge; exit
fi
wait $logs
status=$(docker wait "$NAME")
[[ $status =~ ^[012]$ ]] || { echo "the container ended with ${status:-nothing}"; status=2; }
if [[ $MAY_HANG -eq 1 && $status -eq 2 ]]; then judge; status=$?; fi
nothing_left || [[ $MAY_HANG -eq 1 ]] || status=2
[[ $saved -eq 1 ]] || status=2
if [[ $TLS -eq 1 && $had_tls == 0 && $(tls_module) != 0 ]]; then
  docker run --rm --name "$NAME-look" --network none --privileged --entrypoint rmmod "$IMAGE" tls \
    && echo "the kernel had loaded the module tls for this run; it is removed again"
fi
exit "$status"
