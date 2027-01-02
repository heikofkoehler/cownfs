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
python3 /q/fake.py --rescue 20 & rescue=$!
sleep 1
# The kernel gives up what is under way for these mounts (since 6.5). Only
# ours: /sys/fs/nfs lists those of other containers too.
for device in $(awk '/ - nfs/ { print $3 }' /proc/self/mountinfo | sort -u); do
  [[ -w /sys/fs/nfs/$device/shutdown ]] && echo 1 > "/sys/fs/nfs/$device/shutdown"
done
for _ in 1 2 3 4 5; do
  for at in $(left); do
    timeout -k 5 20 umount -f "$at" || timeout -k 5 20 umount -l "$at"
  done
  [[ -z $(left) ]] && break
  sleep 1
done
wait $rescue
echo "run.sh: still mounted: $(left | tr '\n' ' ')"
exit 2
