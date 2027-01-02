#!/usr/bin/env bash
# Check the files in this directory: build the image, run the example of
# compose.yaml and mount it with the kernel's NFS client, stop it and start it
# again, also one node at a time, then the same with the systemd unit. Nothing is
# skipped: what cannot be checked fails.
#
# Needs Docker with privileged containers and a kernel with an NFSv4.0 client.
# COMPOSE_PROJECT_NAME and CHURNFS_NET give a second run names and a subnet of its
# own. All it creates has names that begin with the project, and is removed.
#
# It moves a mounted volume, which can crash the kernel of the client
# (docs/architecture.md, "What a move can do to a Linux client"). With Docker that is
# the kernel of the machine or VM in which all its containers run. So run it on a CI
# runner or in a virtual machine of its own. MOVES=<n> moves the volume n times, not
# twice, with two busy clients, which makes a crash much more likely.
set -euo pipefail
cd "$(dirname "$0")/.."

export COMPOSE_PROJECT_NAME=${COMPOSE_PROJECT_NAME:-churnfs-deploy-check}
export CHURNFS_NET=${CHURNFS_NET:-10.213.78}
p=$COMPOSE_PROJECT_NAME
net=$CHURNFS_NET
image=$p-server
tester=$p-tester
export CHURNFS_SERVER_IMAGE=$image
# Compose prefers the shell to the file.
unset CHURNFS_ACCESS_KEY CHURNFS_SECRET_KEY
tmp=$(mktemp -d)
step=start

compose() { docker compose -f deploy/compose.yaml --env-file "$tmp/compose.env" "$@"; }
# All containers that exist now. By name: another run may have a longer project.
containers() {
  local c
  for c in rustfs-1 bucket-1 n1-1 n2-1 solo waiting client client2 systemd; do
    if docker container inspect "$p-$c" >/dev/null 2>&1; then echo "$p-$c"; fi
  done
}

clean_up() {
  local rc=$? c
  trap - EXIT
  set +e
  if [ "$rc" != 0 ]; then
    echo "FAILED: $step"
    for c in $(containers); do
      echo "--- $c: $(docker inspect -f '{{.State.Status}}, exit {{.State.ExitCode}}' "$c")"
      docker logs --tail 60 "$c" 2>&1
    done
    docker exec "$p-systemd" journalctl --no-pager -n 100
    for c in client client2; do docker exec "$p-$c" sh -c 'head -n 20 /tmp/errors-*'; done
    docker exec "$p-client" sh -c 'dmesg | grep -i nfs | tail -n 20'
  fi
  # The clients first, while their servers still answer.
  docker rm -f "$p-client" "$p-client2" "$p-systemd" >/dev/null 2>&1
  docker rm -f "$p-solo" "$p-waiting" "$p-help" >/dev/null 2>&1
  compose --profile tools down -v --remove-orphans >/dev/null 2>&1
  docker rmi -f "$tester" "$image" >/dev/null 2>&1
  rm -rf "$tmp"
  exit "$rc"
}
trap clean_up EXIT
trap 'exit 130' INT TERM

begin() { step=$1; echo "=== $1"; }
fail() { echo "error: $*"; exit 1; }
same() { [ "$2" = "$3" ] || fail "$1: '$2' instead of '$3'"; }

# until_ok <seconds> <command...>: wait until it succeeds. The limits are about
# ten times what it should take.
until_ok() {
  local end=$((SECONDS + $1))
  shift
  until "$@" >"$tmp/out" 2>&1; do
    if [ "$SECONDS" -ge "$end" ]; then
      cat "$tmp/out"
      fail "waited too long for: $*"
    fi
    sleep 1
  done
}

# A hard mount waits for ever: timeout ends the command.
client() { docker exec "$p-client" timeout -k 5 900 "$@"; }
client2() { docker exec "$p-client2" timeout -k 5 900 "$@"; }
machine() { docker exec "$p-systemd" timeout -k 5 900 "$@"; }
# write_file <where> <file>, and sum <where> <file>. Direct: what the client has
# in its cache would prove nothing.
write_file() {
  "$1" sh -c "head -c 8M /dev/urandom >/tmp/data && dd if=/tmp/data of=$2 bs=1M conv=fsync status=none"
}
sum() { "$1" sh -c "dd if=$2 bs=1M iflag=direct status=none | sha256sum"; }
written() { "$1" sh -c "sha256sum </tmp/data"; }
mount_at() {
  "$1" mkdir -p "$3"
  until_ok 300 "$1" mount -t nfs -o vers=4.0,hard "$2:/" "$3"
}
exit_code() { docker inspect -f '{{.State.ExitCode}}' "$1"; }
# Not grep -q, which ends early: that would fail the pipe.
logged() { docker logs "$1" 2>&1 | grep -F "$2" >/dev/null; }
logged_line() { docker logs "$1" 2>&1 | grep -Fx "$2" >/dev/null; }
# has_no_secret <name>: reads from stdin. The secret does not go to a command line.
has_no_secret() {
  cat >"$tmp/seen"
  [ -s "$tmp/seen" ] || fail "nothing to look at: $1"
  if grep -qF -f "$tmp/secret" "$tmp/seen"; then fail "the secret key is in: $1"; fi
}

begin "build the image"
docker build -f deploy/Dockerfile -t "$image" .
# The unit runs in a container with systemd as process 1. Without the units of
# the system that would change settings of the kernel.
docker build -t "$tester" -f - deploy <<DOCKERFILE
FROM $image
USER root
RUN apt-get update -qq \\
 && apt-get install -y -qq --no-install-recommends systemd nfs-common netbase procps \\
 && cd /lib/systemd/system/sysinit.target.wants \\
 && find . -mindepth 1 ! -name 'systemd-journald*' -delete \\
 && install -d -m 0755 /etc/churnfs
COPY churnfs@.service /etc/systemd/system/
ENTRYPOINT []
DOCKERFILE

begin "what is in the image"
user=$(docker image inspect -f '{{.Config.User}}' "$image")
case "$user" in "" | root* | 0 | 0:*) fail "the image runs as '$user'" ;; esac
if docker image inspect -f '{{json .Config}}' "$image" | grep '"Volumes":{"'; then
  fail "the image has a VOLUME"
fi
size=$(docker image inspect -f '{{.Size}}' "$image")
[ "$size" -lt 400000000 ] || fail "the image has $size bytes"
echo "user $user, $size bytes"
docker run --rm --name "$p-help" --entrypoint sh "$image" -ec '
  cd /usr/local/bin
  ls churnfs-*
  test -x churnfs-server && test -x churnfs-mkfs && test -x churnfs-fsck
  test ! -e churnfs-ds
  for program in churnfs-*; do "$program" --help >/dev/null; done'

begin "start the example"
(
  umask 077
  head -c 20 /dev/urandom | od -An -tx1 | tr -d ' \n' >"$tmp/secret"
  printf 'CHURNFS_ACCESS_KEY=churnfs\nCHURNFS_SECRET_KEY=%s\n' "$(cat "$tmp/secret")" \
    >"$tmp/compose.env"
  printf 'AWS_ACCESS_KEY_ID=churnfs\nAWS_SECRET_ACCESS_KEY=%s\n' "$(cat "$tmp/secret")" \
    >"$tmp/store.env"
  printf 'AWS_REGION=us-east-1\nAWS_ENDPOINT_URL=http://rustfs:9000\n' >>"$tmp/store.env"
)
compose up -d --no-build --wait --wait-timeout 600
made=$(compose run --rm tools churnfs-mkfs --size 1G --cluster s3://churnfs/ns/vol1)
echo "$made"
uuid=$(sed -n 's/^created volume .* uuid=\([0-9a-f]*\),.*/\1/p' <<<"$made")
[ -n "$uuid" ] || fail "churnfs-mkfs printed no uuid"
compose run --rm tools churnfs-mkfs --size 1G s3://churnfs/solo/vol

# server <name> <arguments...>: one more, as README.md says without compose.
server() {
  local name=$1
  shift
  docker run -d --name "$p-$name" --hostname "$name" --network "${p}_net" \
    --read-only --cap-drop ALL --security-opt no-new-privileges \
    --env-file "$tmp/store.env" "$image" --node-id "$name" "$@" 0.0.0.0:2049
}
docker run -d --name "$p-client" --init --privileged --network host "$tester" sleep infinity
server solo --grace-period-secs 5 s3://churnfs/solo/vol
solo=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$p-solo")

begin "where the log of a server is"
until_ok 300 logged "$p-solo" "durability: s3, because of --log-dir none"
for n in n1 n2; do
  until_ok 300 logged_line "$p-$n-1" "durability: local, log in /var/lib/churnfs"
done

begin "mount: through both nodes, so once by a referral, and a server alone"
mount_at client "$net.11" /mnt/n1
mount_at client "$net.12" /mnt/n2
mount_at client "$solo" /mnt/solo
until_ok 600 client ls /mnt/n1/vol1
write_file client /mnt/n1/vol1/file
vol1=$(written client)
same "the file through the node that wrote it" "$(sum client /mnt/n1/vol1/file)" "$vol1"
same "the file through the other node" "$(sum client /mnt/n2/vol1/file)" "$vol1"
source_of() { client awk -v at="$1" '$2 == at { print $1 }' /proc/mounts; }
owner=$(source_of /mnt/n1/vol1)
[ -n "$owner" ] || fail "/vol1 is no mount of its own"
same "server of /vol1 through the other node" "$(source_of /mnt/n2/vol1)" "$owner"
write_file client /mnt/solo/file
alone=$(written client)
same "the file of the server alone" "$(sum client /mnt/solo/file)" "$alone"

begin "a signal to a server that still waits for its volume"
server waiting "s3://churnfs/ns/$uuid"
until_ok 300 logged "$p-waiting" "waiting for its session to end"
docker stop -t 90 "$p-waiting"
same "exit code of a standby" "$(exit_code "$p-waiting")" 143

begin "the secret is in no log, layer or command line"
for c in $(containers); do
  docker logs "$c" 2>&1
  docker inspect -f '{{.Path}} {{.Args}}' "$c"
done | has_no_secret "logs and commands of the containers"
docker history --no-trunc "$image" | has_no_secret "the layers of the image"
compose top | has_no_secret "the processes"

begin "stop with a mounted client, and start again"
compose stop n1 n2
docker stop -t 90 "$p-solo"
for c in "$p-n1-1" "$p-n2-1" "$p-solo"; do
  # Docker kills with 137 if the time is not enough.
  same "exit code of $c" "$(exit_code "$c")" 0
  logged "$c" "shutdown complete" || fail "$c did not finish its stop"
done
compose start n1 n2
docker start "$p-solo"
# The same mounts. The servers are in their grace period first.
same "the file after the restart" "$(sum client /mnt/n1/vol1/file)" "$vol1"
same "the file of the server alone after the restart" "$(sum client /mnt/solo/file)" "$alone"

begin "restart one node after the other, with files open"
# Each program holds one file open and writes to it, opens one by its name each
# time, and has one open that it does not use. No call may fail: the mount is
# hard.
clients=client programs=1
if [ -n "${MOVES:-}" ]; then
  # Many requests are on their way when the volume moves.
  clients="client client2" programs="1 2 3"
  docker run -d --name "$p-client2" --init --privileged --network "${p}_net" "$tester" \
    sleep infinity
  mount_at client2 "$net.12" /mnt/n1
  mount_at client2 "$net.11" /mnt/n2
fi
for c in $clients; do
  docker exec -i "$p-$c" sh -c 'cat >/tmp/files.sh' <<'SCRIPT'
me=$1
mkdir -p "/mnt/n1/vol1/$me" && cd "/mnt/n1/vol1/$me" || exit
exec 3>used 4>idle
n=0
until [ -e /tmp/stop ]; do
  echo "$n" | dd conv=fsync status=none >&3
  echo "$n" >named
  cat named >/dev/null
  n=$((n + 1))
  echo "$n" >"/tmp/new-$me"
  mv "/tmp/new-$me" "/tmp/rounds-$me"
  sleep 0.1
done
echo end | dd conv=fsync status=none >&4
exec 3>&- 4>&-
SCRIPT
done
gave_up() { client dmesg | grep -c 'migration recovery failed' || true; }
before=$(gave_up)
for c in $clients; do
  for k in $programs; do
    docker exec -d "$p-$c" bash -c \
      "bash /tmp/files.sh $c-$k 2>/tmp/errors-$c-$k; touch /tmp/ended-$c-$k"
  done
done
rounds_are() { [ "$("$1" cat "/tmp/rounds-$2")" -ge "$3" ]; }
# In each program the round that was under way has ended, and a whole one has
# followed.
goes_on() {
  local c k
  for c in $clients; do
    for k in $programs; do
      until_ok 900 rounds_are "$c" "$c-$k" $(($("$c" cat "/tmp/rounds-$c-$k") + 2))
    done
  done
}
for c in $clients; do
  for k in $programs; do until_ok 900 rounds_are "$c" "$c-$k" 1; done
done
# The kernel takes a mount away that nobody uses for some minutes.
for c in $clients; do
  docker exec -d "$p-$c" sh -c \
    'cd /mnt/n2/vol1 || exit; until [ -e /tmp/stop ]; do sleep 1; done; cd /; touch /tmp/left'
done
# Another number: the kernel has detached the mount, and this has made a new one.
mounts() {
  local c n id
  for c in $clients; do
    for n in n1 n2; do
      "$c" stat "/mnt/$n/vol1/." >"$tmp/out"
      id=$("$c" findmnt -n -o ID "/mnt/$n/vol1") || return
      echo "$c $n $id"
    done
  done
}
mounted=$(mounts)
is_healthy() { [ "$(docker inspect -f '{{.State.Health.Status}}' "$p-$1-1")" = healthy ]; }
# The node that took the volume last.
owner() {
  for n in n1 n2; do
    docker logs -t "$p-$n-1" 2>&1 | sed -n "s/ .*serving volume [0-9a-f]* at .vol1 .*/ $n/p"
  done | sort | tail -n 1 | cut -d ' ' -f 2
}
is_owner() { [ "$(owner)" = "$1" ]; }
for n in n1 n2; do
  compose stop "$n"
  compose start "$n"
  until_ok 600 is_healthy "$n"
  goes_on
  same "the mounts after the restart of $n" "$(mounts)" "$mounted"
done
for i in $(seq "${MOVES:-2}"); do
  from=$(owner)
  if [ "$from" = n1 ]; then to=n2; else to=n1; fi
  echo "move $i: $from to $to"
  docker exec "$p-$from-1" curl -fsS -X POST "http://127.0.0.1:3049/move?volume=vol1&to=$to"
  until_ok 600 is_owner "$to"
  goes_on
  # It ends after the move, and Docker starts it again.
  until_ok 600 is_healthy "$from"
  same "the mounts after move $i" "$(mounts)" "$mounted"
done
for c in $clients; do
  "$c" touch /tmp/stop
  until_ok 300 "$c" test -e /tmp/left
  for k in $programs; do
    until_ok 900 "$c" test -e "/tmp/ended-$c-$k"
    same "errors of $c-$k" "$("$c" head -n 20 "/tmp/errors-$c-$k")" ""
    same "the file that was idle" "$(client cat "/mnt/n2/vol1/$c-$k/idle")" end
  done
done
same "moves that the kernel gave up" "$(gave_up)" "$before"

begin "check the volumes"
client umount /mnt/solo
client umount -R /mnt/n1
client umount -R /mnt/n2
if [ -n "${MOVES:-}" ]; then client2 umount -R /mnt/n1 /mnt/n2; fi
compose stop n1 n2
docker stop -t 90 "$p-solo"
compose run --rm tools churnfs-fsck --cluster s3://churnfs/ns/vol1
compose run --rm tools churnfs-fsck s3://churnfs/solo/vol

begin "the unit: start"
compose run --rm tools churnfs-mkfs --size 1G s3://churnfs/unit/vol
docker run -d --name "$p-systemd" --privileged --network "${p}_net" --env container=docker \
  --tmpfs /run --tmpfs /tmp "$tester" /lib/systemd/systemd --unit=basic.target
until_ok 300 machine systemctl is-active basic.target
machine systemd-analyze verify churnfs@u1.service >"$tmp/out" 2>&1 || true
same "systemd-analyze verify" "$(cat "$tmp/out")" ""
# put <file>: stdin into a file that only root can read.
put() { docker exec -i "$p-systemd" sh -c "umask 077; cat >$1"; }
{
  cat "$tmp/store.env"
  echo 'CHURNFS_ARGS="--grace-period-secs 5 s3://churnfs/unit/vol 127.0.0.1:2049"'
} | put /etc/churnfs/u1.env
property() { machine systemctl show -P "$2" "churnfs@$1"; }
# property_is <instance> <name> <value>
property_is() { [ "$(property "$1" "$2")" = "$3" ]; }
healthy() { machine curl -fsS http://127.0.0.1:3049/healthz; }
machine systemctl start churnfs@u1
until_ok 300 healthy
mount_at machine 127.0.0.1 /mnt/u1
write_file machine /mnt/u1/file
unit=$(written machine)

begin "the unit: what it protects"
pid=$(property u1 MainPID)
same "user of the server" "$(machine ps -o user= -p "$pid")" churnfs
same "its capabilities" "$(machine sed -n 's/^CapBnd:[^0-9a-f]*0*//p' "/proc/$pid/status")" ""
same "mode of its directory" "$(machine stat -c '%a %U' /var/lib/churnfs/u1)" "700 churnfs"
if machine setpriv --reuid churnfs --regid churnfs --clear-groups \
  cat /etc/churnfs/u1.env >/dev/null 2>&1; then
  fail "the user of the server can read the file with the keys"
fi

begin "the unit: crash, stop, start"
# Only the server. By default systemctl then also looks for other processes of the
# unit, and fails if their group is gone by then.
machine systemctl kill --kill-whom=main -s KILL churnfs@u1
until_ok 100 property_is u1 NRestarts 1
same "the file after a crash" "$(sum machine /mnt/u1/file)" "$unit"
machine systemctl stop churnfs@u1
same "result of a stop" "$(property u1 Result)" success
same "status of a stop" "$(property u1 ExecMainStatus)" 0
machine systemctl start churnfs@u1
same "the file after a stop" "$(sum machine /mnt/u1/file)" "$unit"

begin "the unit: which exit codes lead to a restart"
for code in 0 1 2 3 4; do
  put "/etc/churnfs/code-$code.env" </dev/null
  machine mkdir "/etc/systemd/system/churnfs@code-$code.service.d"
  printf '[Service]\nExecStart=\nExecStart=/bin/sh -c "exit %s"\n' "$code" \
    | put "/etc/systemd/system/churnfs@code-$code.service.d/exit.conf"
done
put /etc/churnfs/empty.env <"$tmp/store.env"
{
  cat "$tmp/store.env"
  echo 'CHURNFS_ARGS="--snapshot-policy hourly=24 s3://churnfs/unit/vol 127.0.0.1:2050"'
} | put /etc/churnfs/typo.env
machine systemctl daemon-reload
# A start that ends at once may count as failed.
machine systemctl start --no-block churnfs@{empty,typo} churnfs@code-{0,1,2,3,4}
restarted() { [ "$(property "$1" NRestarts)" -ge 2 ]; }
for code in 0 1 3; do until_ok 100 restarted "code-$code"; done
# By now these would have been restarted too.
for name in code-2 code-4 empty typo; do
  until_ok 100 property_is "$name" ActiveState failed
  same "restarts of $name" "$(property "$name" NRestarts)" 0
done
same "status without a volume" "$(property empty ExecMainStatus)" 2
same "status after a wrong option" "$(property typo ExecMainStatus)" 2

begin "the unit: the secret is in no log or command line"
machine journalctl --no-pager | has_no_secret "the journal"
machine systemctl show churnfs@u1 | has_no_secret "systemctl show"
machine ps -eww -o args | has_no_secret "ps"

begin "the unit: check the volume"
machine umount /mnt/u1
machine systemctl stop 'churnfs@*'
compose run --rm tools churnfs-fsck s3://churnfs/unit/vol

echo "all checks passed"
