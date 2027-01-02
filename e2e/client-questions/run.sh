#!/usr/bin/env bash
# PID 1 of the container of ../client-questions.sh. Runs questions.py with a
# time limit and sees to it that no mount outlives the container: the kernel is
# shared, and a mount without a server hangs in it for good.
set -uo pipefail

limit=1200
[[ " $* " == *" --long "* ]] && limit=3600
left() { awk '$3 ~ /^nfs/ { print $2 }' /proc/mounts | tac; }   # deepest first

python3 /q/questions.py "$@" &
pid=$!
trap 'echo "run.sh: told to stop"; kill -TERM $pid 2>/dev/null' TERM INT

# TERM lets questions.py unmount by itself. It must not take for ever either.
told=0
while kill -0 $pid 2>/dev/null; do
  if (( told == 0 && SECONDS > limit )); then
    echo "run.sh: out of time after $limit s"
    kill -TERM $pid; told=$SECONDS
  elif (( told > 0 && SECONDS > told + 180 )); then
    kill -KILL $pid
  fi
  sleep 1 & wait $!   # a signal ends wait, not sleep
done
wait $pid; status=$?
[[ $status -le 2 && -z $(left) ]] && exit $status

# questions.py died, and its servers with it. New ones on the same addresses
# answer what the client still asks, so that it can let go.
echo "run.sh: questions.py ended with $status, mounted: $(left | tr '\n' ' ')"
kill -KILL -1 2>/dev/null
python3 /q/fake.py --rescue 600 & rescue=$!
# Not by force while the client repeats a call: see harness.py. First the
# programs end, then it gets the time of its longest pause, 15 s.
others() {
  local p
  for p in /proc/[0-9]*; do
    p=${p#/proc/}
    [[ $p == 1 || $p == "$rescue" ]] || { [[ -e /proc/$p ]] && return 0; }
  done
  return 1
}
for _ in {1..60}; do others || break; sleep 1; done
sleep 20
for _ in 1 2 3 4 5; do
  for at in $(left); do
    timeout -k 5 20 umount -f "$at" || timeout -k 5 20 umount -l "$at"
  done
  [[ -z $(left) ]] && break
  sleep 1
done
[[ -z $(left) ]] && sleep 2 && kill -TERM $rescue
wait $rescue
echo "run.sh: still mounted: $(left | tr '\n' ' ')"
exit 2
